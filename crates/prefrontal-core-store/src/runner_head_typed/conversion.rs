//! One-way import from the pre-v17 runner-head store. Start the driver only
//! after callers have switched to typed storage.

mod legacy;

use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;

use super::{state, transaction, HeadState};
use crate::{
    change_feed::{ChangeSubscription, ChangeWaker},
    AlfonsoCoreStore, CoreStoreError,
};

const INPUT_TABLES: &[&str] = &[
    "agent",
    "agent_identity_replica_agent",
    "agent_identity_replica_state",
    "agent_identity_cutover",
    "agent_runtime",
    "runner_head_binding",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConversionState {
    InProgress,
    Blocked,
    Converted,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RunnerHeadAdmissionError {
    Backend(CoreStoreError),
    InProgress,
    Blocked,
    ConfigurationChanged,
}

impl RunnerHeadAdmissionError {
    pub fn conversion_code(&self) -> Option<&'static str> {
        match self {
            Self::Backend(_) => None,
            Self::InProgress => Some("runner_head_conversion_in_progress"),
            Self::Blocked => Some("runner_head_conversion_blocked"),
            Self::ConfigurationChanged => Some("configuration_changed"),
        }
    }
}

impl std::fmt::Display for RunnerHeadAdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Backend(error) => error.fmt(f),
            refusal => f.write_str(refusal.conversion_code().expect("conversion refusal")),
        }
    }
}

impl std::error::Error for RunnerHeadAdmissionError {}

impl From<CoreStoreError> for RunnerHeadAdmissionError {
    fn from(error: CoreStoreError) -> Self {
        Self::Backend(error)
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ConversionPass {
    pub converted: Vec<String>,
    pub blocked: Vec<String>,
    pub discarded: Vec<String>,
    pub finalized: bool,
}

/// A caller drives this on a blocking executor: call `run_pending` once before
/// starting the refresh watcher and thereafter when the waker fires.
pub struct RunnerHeadConverter<S> {
    store: S,
    subscription: ChangeSubscription,
    pending: bool,
    finalized: bool,
}

impl<S: std::borrow::Borrow<AlfonsoCoreStore>> RunnerHeadConverter<S> {
    fn new(store: S) -> Self {
        let subscription = store.borrow().change_feed().subscribe(Some(INPUT_TABLES));
        Self {
            store,
            subscription,
            pending: true,
            finalized: false,
        }
    }

    /// Install a non-blocking callback before the first pass. It should only
    /// wake the task that calls `run_pending`, not call the store itself.
    pub fn set_waker(&self, waker: ChangeWaker) {
        self.subscription.set_waker(waker);
    }

    /// Return `None` if there is no work. A wake during a pass remains pending
    /// for the next call, and a failed pass can be retried without a new wake.
    pub fn run_pending(&mut self) -> Result<Option<ConversionPass>, CoreStoreError> {
        if self.finalized || (self.subscription.take().is_none() && !self.pending) {
            return Ok(None);
        }
        self.pending = true;
        let pass = sweep(self.store.borrow())?;
        self.pending = false;
        self.finalized = pass.finalized;
        Ok(Some(pass))
    }
}

impl AlfonsoCoreStore {
    pub fn runner_head_converter(&self) -> RunnerHeadConverter<&Self> {
        RunnerHeadConverter::new(self)
    }

    pub fn owned_runner_head_converter(
        self: &std::sync::Arc<Self>,
    ) -> RunnerHeadConverter<std::sync::Arc<Self>> {
        RunnerHeadConverter::new(self.clone())
    }

    pub fn runner_head_conversion_state(
        &self,
        agent: &str,
    ) -> Result<Option<ConversionState>, CoreStoreError> {
        self.with_read(|conn| conversion_state_conn(conn, agent))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Unseeded,
    Converting,
    Finalized,
}

fn phase(conn: &Connection) -> rusqlite::Result<Phase> {
    conn.query_row(
        "SELECT phase FROM runner_head_conversion_phase WHERE singleton=1",
        [],
        |row| match row.get_ref(0)?.as_str()? {
            "converting" => Ok(Phase::Converting),
            "finalized" => Ok(Phase::Finalized),
            _ => Err(rusqlite::Error::InvalidQuery),
        },
    )
    .optional()
    .map(|phase| phase.unwrap_or(Phase::Unseeded))
}

pub(crate) fn conversion_state_conn(
    conn: &Connection,
    agent: &str,
) -> rusqlite::Result<Option<ConversionState>> {
    conn.query_row(
        "SELECT CASE
            WHEN c.state='blocked' THEN 'blocked'
            WHEN c.state='in_progress' OR (s.agent_id IS NULL AND p.singleton IS NULL) THEN 'in_progress'
            ELSE 'converted' END
         FROM runner_head_binding b
         LEFT JOIN runner_head_conversion_phase p ON p.singleton=1
         LEFT JOIN runner_head_conversion_state c ON c.agent_id=b.agent_id
         LEFT JOIN runner_head_state s ON s.agent_id=b.agent_id WHERE b.agent_id=?1",
        [agent],
        |row| match row.get_ref(0)?.as_str()? {
            "in_progress" => Ok(ConversionState::InProgress),
            "blocked" => Ok(ConversionState::Blocked),
            "converted" => Ok(ConversionState::Converted),
            _ => Err(rusqlite::Error::InvalidQuery),
        },
    )
    .optional()
}

pub(crate) fn prepare_admission_conn(
    conn: &Connection,
    agent: &str,
    same_incarnation: Option<bool>,
) -> rusqlite::Result<Option<RunnerHeadAdmissionError>> {
    if same_incarnation.is_none() {
        return Ok(None);
    }
    match conversion_state_conn(conn, agent)? {
        Some(ConversionState::InProgress) => {
            return Ok(Some(RunnerHeadAdmissionError::InProgress));
        }
        Some(ConversionState::Blocked) if same_incarnation == Some(true) => {
            return Ok(Some(RunnerHeadAdmissionError::Blocked));
        }
        Some(ConversionState::Blocked) => clear_legacy(conn, agent)?,
        _ => (),
    }
    Ok(None)
}

fn seed(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    if store.with_read(phase)? != Phase::Unseeded {
        return Ok(());
    }
    store.with_conn(|conn| {
        let tx = transaction(conn)?;
        if phase(&tx)? == Phase::Unseeded {
            tx.execute_batch(
                "INSERT INTO runner_head_conversion_state(agent_id,state)
                 SELECT b.agent_id,'in_progress' FROM runner_head_binding b
                 WHERE NOT EXISTS(SELECT 1 FROM runner_head_state s WHERE s.agent_id=b.agent_id);
                 INSERT INTO runner_head_conversion_phase VALUES (1,'converting');",
            )?;
            tx.commit()?;
        }
        Ok(())
    })
}

fn sweep(store: &AlfonsoCoreStore) -> Result<ConversionPass, CoreStoreError> {
    if store.with_read(phase)? == Phase::Finalized {
        return Ok(ConversionPass {
            finalized: true,
            ..ConversionPass::default()
        });
    }
    seed(store)?;
    let agents = store.with_read(|conn| {
        conn.prepare(
            "SELECT c.agent_id FROM runner_head_conversion_state c
             WHERE c.state='in_progress' OR EXISTS (
                SELECT 1 FROM agent a WHERE a.agent_id=c.agent_id AND a.terminal_reason IS NOT NULL)
             ORDER BY c.agent_id",
        )?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()
    })?;
    let mut pass = ConversionPass::default();
    for id in agents {
        match convert_agent(store, &id)? {
            Published::Converted => pass.converted.push(id),
            Published::Blocked => pass.blocked.push(id),
            Published::Discarded => pass.discarded.push(id),
            Published::AlreadyHandled => (),
            Published::Retry => unreachable!("convert_agent retries stale snapshots"),
        }
    }
    pass.finalized = finalize(store)?;
    Ok(pass)
}

#[derive(Debug, PartialEq, Eq)]
enum Published {
    Converted,
    Blocked,
    Discarded,
    AlreadyHandled,
    Retry,
}

fn convert_agent(store: &AlfonsoCoreStore, agent: &str) -> Result<Published, CoreStoreError> {
    loop {
        let Some(input) = store.with_read(|conn| legacy::Input::read(conn, agent))? else {
            return Ok(Published::AlreadyHandled);
        };
        let prepared = input.prepare();
        let result = store.with_conn(|conn| publish(conn, agent, &input, &prepared))?;
        if result != Published::Retry {
            return Ok(result);
        }
    }
}

fn publish(
    conn: &Connection,
    agent: &str,
    input: &legacy::Input,
    prepared: &legacy::Prepared,
) -> rusqlite::Result<Published> {
    let tx = transaction(conn)?;
    let Some(current) = legacy::Header::read(&tx, agent)? else {
        return Ok(Published::AlreadyHandled);
    };
    if current != input.header || !input.document_unchanged(&tx, agent)? {
        return Ok(Published::Retry);
    }
    let result = match prepared {
        legacy::Prepared::Discard => {
            state::insert(&tx, agent, &HeadState::default())?;
            clear_legacy(&tx, agent)?;
            Published::Discarded
        }
        legacy::Prepared::Blocked => {
            tx.execute(
                "UPDATE runner_head_conversion_state SET state='blocked',runner_module=?2,
                     harness=?3,native_session=?4 WHERE agent_id=?1",
                params![
                    agent,
                    current.runner_module,
                    current.harness,
                    current.native_session
                ],
            )?;
            Published::Blocked
        }
        legacy::Prepared::Import(typed) => {
            typed.insert(&tx, agent)?;
            clear_legacy(&tx, agent)?;
            Published::Converted
        }
    };
    tx.commit()?;
    Ok(result)
}

pub(crate) fn clear_legacy_history_on_release(
    conn: &Connection,
    agent: &str,
) -> rusqlite::Result<()> {
    // Finalization drops the old history table. The typed journal is local to
    // the runner binding and does not need legacy cleanup.
    if phase(conn)? != Phase::Finalized {
        conn.execute(
            "DELETE FROM runner_head_refresh_history WHERE agent_id=?1",
            [agent],
        )?;
    }
    Ok(())
}

fn clear_legacy(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    let snapshots = conn
        .prepare(
            "SELECT DISTINCT snapshot_id FROM runner_head_refresh_history
         WHERE agent_id=?1 AND snapshot_id IS NOT NULL",
        )?
        .query_map([agent], |row| row.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    conn.execute(
        "UPDATE runner_head_binding SET refresh_json='{}' WHERE agent_id=?1",
        [agent],
    )?;
    conn.execute(
        "DELETE FROM runner_head_refresh_history WHERE agent_id=?1",
        [agent],
    )?;
    let mut delete = conn.prepare(
        "DELETE FROM runner_head_refresh_text WHERE snapshot_id=?1 AND NOT EXISTS (
            SELECT 1 FROM runner_head_refresh_history WHERE snapshot_id=?1)",
    )?;
    for snapshot in snapshots {
        delete.execute([snapshot])?;
    }
    conn.execute(
        "DELETE FROM runner_head_conversion_state WHERE agent_id=?1",
        [agent],
    )?;
    Ok(())
}

fn ready_to_drop(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM runner_head_conversion_state)",
        [],
        |row| row.get(0),
    )
}

fn finalize(store: &AlfonsoCoreStore) -> Result<bool, CoreStoreError> {
    match store.with_read(|conn| Ok((phase(conn)?, ready_to_drop(conn)?)))? {
        (Phase::Finalized, _) => Ok(true),
        (Phase::Converting, true) => store.with_conn(|conn| {
            let tx = transaction(conn)?;
            match phase(&tx)? {
                Phase::Finalized => return Ok(true),
                Phase::Converting if ready_to_drop(&tx)? => (),
                _ => return Ok(false),
            }
            drop_legacy(&tx)?;
            tx.commit()?;
            Ok(true)
        }),
        _ => Ok(false),
    }
}

fn drop_legacy(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "ALTER TABLE runner_head_binding DROP COLUMN refresh_json;
         DROP TABLE runner_head_refresh_history;
         DROP TABLE runner_head_refresh_text;
         UPDATE runner_head_conversion_phase SET phase='finalized' WHERE singleton=1;",
    )
}

#[cfg(test)]
mod tests;

#[cfg(any(test, feature = "test-support"))]
mod test_support;

#[cfg(feature = "test-support")]
pub mod rehearsal;
