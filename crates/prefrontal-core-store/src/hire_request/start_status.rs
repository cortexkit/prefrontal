//! Whether a hired agent's chat didn't start, and whether core goes on with
//! the hire by itself, or whether a running one is held for a module.
//! `agent.details` and the fleet view both read it here.

use rusqlite::CachedStatement;

use super::*;
use crate::ask::hire_decision::{
    active_approved_hire_in, active_edited_hire_in, approval_runner_goes_on,
};

/// Why an agent has no chat yet, or takes no turn in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CatalogHireStartStatus {
    WaitingForPersona,
    StartFailed {
        failure: HireFailure,
        /// Core tries the start again without anyone asking for it.
        retrying: bool,
    },
    /// Its persona needs a module that the person hasn't allowed in chats. Holds
    /// what [`AlfonsoCoreStore::hold_head_for_module`] saved.
    WaitsForModule(serde_json::Value),
}

/// The deferred starts that `resume_deferred_catalog_hires` goes on with.
pub(super) const DEFERRED_START_RESUMES: &str = "state='waiting'";

/// The tables this status reads that the fleet's residence read doesn't.
pub(crate) const START_STATUS_INPUTS: &[&str] = &[
    "hire_requests",
    "catalog_hire_deferred_start",
    "catalog_cutover_pending_local_hire",
    "hire_decisions",
    "ask_requests",
    "runner_head_delivery_refusals",
];

/// The agent's newest hire, when it failed to start the chat (step D) or to
/// send its first message (step E). A chat that someone started another way
/// settles a failed start.
const FAILED_DIRECT_START: &str = "SELECT h.request_key,h.reply_json FROM hire_requests h
    WHERE h.request_key=(SELECT request_key FROM hire_requests WHERE agent_id=?1
        ORDER BY created_at_ms DESC,request_key DESC LIMIT 1)
      AND h.state='failed'
      AND (h.last_completed_step='d' OR (h.last_completed_step='c'
        AND NOT EXISTS (SELECT 1 FROM runner_head_binding WHERE agent_id=?1)))
      AND EXISTS (SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)";

fn deferred_start_sql(detail: &str) -> String {
    format!(
        "SELECT state,last_error,{detail},{DEFERRED_START_RESUMES}
         FROM catalog_hire_deferred_start WHERE agent_id=?1 AND state IN ('waiting','failed')"
    )
}

fn catalog_recovery_sql() -> String {
    format!(
        "SELECT EXISTS(SELECT 1 FROM hire_requests h
         WHERE h.request_key=?1 AND {CATALOG_HIRE_RECOVERY_PENDING})"
    )
}

/// The decision a pending catalog hire is resumed under: `Some(None)` when it
/// needs none, `None` when catalog recovery leaves the hire alone.
fn catalog_hire_recovery_in(
    c: &Connection,
    key: &str,
) -> rusqlite::Result<Option<Option<HireDecision>>> {
    match key.strip_prefix("hire-ask:") {
        Some(ask) => Ok(active_approved_hire_in(c, ask)?.map(Some)),
        None => active_edited_hire_in(c, key).map(Some),
    }
}

/// Whether core runs a failed hire again by itself. Three loops of the core
/// module do that, and each has its own rule here:
/// - `resume_deferred_catalog_hires` starts the chats that wait for their
///   persona. The caller knows that rule from [`DEFERRED_START_RESUMES`],
///   because such a hire isn't recorded as failed while it is tried again.
/// - `recover_catalog_hires` resumes the hires with a catalog persona.
/// - The approval runner (`due_hire_decisions`) repeats the approved hires with
///   any other persona until the approval has an outcome.
///
/// A loop added to them needs its rule here too, or the apps tell the person
/// to retire an agent that core is still starting.
fn core_goes_on_with(c: &Connection, key: &str, reply: &HireReply) -> rusqlite::Result<bool> {
    if !reply.is_retryable() {
        return Ok(false);
    }
    let catalog_recovery: bool = c
        .prepare_cached(&catalog_recovery_sql())?
        .query_row([key], |row| row.get(0))?;
    if catalog_recovery {
        return Ok(catalog_hire_recovery_in(c, key)?.is_some());
    }
    approval_runner_goes_on(c, key)
}

/// Reads the start status of one agent after another on one connection.
pub(crate) struct StartStatusReader<'c> {
    conn: &'c Connection,
    deferred: CachedStatement<'c>,
    direct: CachedStatement<'c>,
    held: Option<CachedStatement<'c>>,
}

impl<'c> StartStatusReader<'c> {
    /// `None` for an older store, opened read-only, that has no hires yet.
    pub(crate) fn new(conn: &'c Connection, read_only: bool) -> rusqlite::Result<Option<Self>> {
        // Read-only startup skips migrations, so a table or a column can be missing.
        let mut detail = "last_error_detail";
        let mut holds = true;
        if read_only {
            let tables: i64 = conn.query_row(
                &format!(
                    "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('{}')",
                    START_STATUS_INPUTS.join("','")
                ),
                [],
                |row| row.get(0),
            )?;
            if tables != START_STATUS_INPUTS.len() as i64 {
                return Ok(None);
            }
            if !conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('catalog_hire_deferred_start') WHERE name='last_error_detail')",
                [],
                |row| row.get::<_, bool>(0),
            )? {
                detail = "NULL";
            }
            holds = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runner_head_delivery_refusals') WHERE name='module_hold')",
                [],
                |row| row.get(0),
            )?;
        }
        Ok(Some(Self {
            conn,
            deferred: conn.prepare_cached(&deferred_start_sql(detail))?,
            direct: conn.prepare_cached(FAILED_DIRECT_START)?,
            held: if holds {
                Some(conn.prepare_cached(
                    "SELECT module_hold FROM runner_head_delivery_refusals
                     WHERE agent_id=?1 AND module_hold IS NOT NULL",
                )?)
            } else {
                None
            },
        }))
    }

    pub(crate) fn read(&mut self, agent: &str) -> rusqlite::Result<Option<CatalogHireStartStatus>> {
        let deferred = self
            .deferred
            .query_row([agent], |row| {
                Ok(match row.get::<_, Option<String>>(1)? {
                    Some(code) => CatalogHireStartStatus::StartFailed {
                        failure: HireFailure {
                            code,
                            detail: row.get(2)?,
                        },
                        retrying: row.get(3)?,
                    },
                    None => CatalogHireStartStatus::WaitingForPersona,
                })
            })
            .optional()?;
        if deferred.is_some() {
            return Ok(deferred);
        }
        let failed = self
            .direct
            .query_row([agent], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .optional()?;
        let Some((key, reply)) = failed else {
            return self.held(agent);
        };
        // One unreadable reply must not hide the whole fleet.
        let Ok(reply) = serde_json::from_str::<HireReply>(&reply) else {
            return Ok(None);
        };
        let retrying = core_goes_on_with(self.conn, &key, &reply)?;
        Ok(match reply {
            HireReply::Failed { code, detail, .. } => Some(CatalogHireStartStatus::StartFailed {
                failure: HireFailure { code, detail },
                retrying,
            }),
            _ => None,
        })
    }

    fn held(&mut self, agent: &str) -> rusqlite::Result<Option<CatalogHireStartStatus>> {
        let Some(held) = &mut self.held else {
            return Ok(None);
        };
        let hold: Option<String> = held.query_row([agent], |row| row.get(0)).optional()?;
        let hold = hold.and_then(|hold| serde_json::from_str(&hold).ok());
        Ok(hold.map(CatalogHireStartStatus::WaitsForModule))
    }
}

impl AlfonsoCoreStore {
    pub fn catalog_hire_start_status(
        &self,
        agent: &str,
    ) -> Result<Option<CatalogHireStartStatus>, CoreStoreError> {
        self.with_read(|c| match StartStatusReader::new(c, self.is_read_only())? {
            Some(mut reader) => reader.read(agent),
            None => Ok(None),
        })
    }

    /// The decision to resume a pending catalog hire under: `Some(None)` when
    /// it needs none, `None` when recovery leaves the hire alone.
    pub fn catalog_hire_recovery(
        &self,
        key: &str,
    ) -> Result<Option<Option<HireDecision>>, CoreStoreError> {
        self.with_read(|c| catalog_hire_recovery_in(c, key))
    }
}

#[cfg(test)]
#[path = "start_status_tests.rs"]
mod tests;
