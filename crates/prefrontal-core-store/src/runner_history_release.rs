//! What is left to delete of a chat that switched harness with its older
//! messages left in place.
//!
//! The runner that wrote a chat's older messages keeps them in sealed parts,
//! and the chat's stored list is the only record of them. Forgetting that list
//! with the agent would leave private messages on the computer for good. So the
//! transaction that records the release of a retired agent's current session
//! also records the release of every session the chat ran in before and of every
//! part. A chat of which nothing was closed when it switched has no parts, but
//! each session it left still holds its messages.
//!
//! Three rules decide the order:
//! - A part waits until the current session is released: the runner refuses to
//!   delete a part that one of its chats still names.
//! - A session that a part holds messages of is refused `sealed_part_in_use`.
//!   It is asked again once a part of the chat is gone.
//! - A part that the stored list of another agent's chat names stays.
//!
//! A part row never expires. The runner has no other reason to delete a part.

use prefrontal_core::manager::substrate::WorkerPlacement;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use sha2::{Digest, Sha256};

use crate::runner_head::RunnerHeadBinding;
use crate::runner_session_release::{insert_placed_release_intent, reason, SEALED_PART_IN_USE};
use crate::{agent_move::json_error, AlfonsoCoreStore, CoreStoreError};

/// Names a whole part in the store of the runner that wrote it. The locator and
/// the incarnation mean something only to that store.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct HistoryPart {
    pub store: String,
    pub locator: String,
    pub incarnation: String,
}

/// One part core still has to have deleted, or had deleted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryPartRelease {
    pub part: HistoryPart,
    pub agent_id: String,
    pub request_key: String,
    pub requested_at_ms: i64,
    pub attempts: i64,
    pub next_attempt_at_ms: i64,
    pub last_error: Option<String>,
    pub finished_at_ms: Option<i64>,
    /// `released`, or `absent` when the part was already gone.
    pub outcome: Option<String>,
}

fn row_to_part(row: &rusqlite::Row<'_>) -> rusqlite::Result<HistoryPartRelease> {
    Ok(HistoryPartRelease {
        part: HistoryPart {
            store: row.get("store")?,
            locator: row.get("locator")?,
            incarnation: row.get("incarnation")?,
        },
        agent_id: row.get("agent_id")?,
        request_key: row.get("request_key")?,
        requested_at_ms: row.get("requested_at_ms")?,
        attempts: row.get("attempts")?,
        next_attempt_at_ms: row.get("next_attempt_at_ms")?,
        last_error: row.get("last_error")?,
        finished_at_ms: row.get("finished_at_ms")?,
        outcome: row.get("outcome")?,
    })
}

/// The same part always gets the same key, whoever asks for it and whenever.
fn request_key(part: &HistoryPart) -> String {
    let mut digest = Sha256::new();
    for text in [&part.store, &part.locator, &part.incarnation] {
        digest.update((text.len() as u64).to_be_bytes());
        digest.update(text);
    }
    format!("release-part:{:x}", digest.finalize())
}

/// Switches that moved a chat to another session: committed ones, and ones
/// whose agent was retired after the new chat may have started. A switch that
/// stopped before that left the chat where it was. Parts that the runner had
/// listed for such a switch are deleted together with the chat's own session.
const MOVED: &str = "(s.phase='committed'
    OR (s.history='sealed' AND s.point_of_no_return_at_ms IS NOT NULL))";

/// Record the release of everything a retired agent's chat left behind when it
/// switched harness. `current` is the harness and session of the chat's current
/// session, whose own release is recorded already. A chat that was only ever
/// copied from one harness to the next records nothing here.
pub(crate) fn record(
    tx: &Transaction<'_>,
    agent: &str,
    current: Option<(&str, &str)>,
    now: i64,
) -> rusqlite::Result<()> {
    let agents = with_merged_agents(tx, agent)?;
    let mut parts = Vec::new();
    let mut left = Vec::new();
    let mut left_in_place = false;
    for agent in &agents {
        left_in_place |= left_a_session_in_place(tx, agent)?;
        parts.extend(stored_parts(tx, agent)?);
        left.extend(left_sessions(tx, agent)?);
    }
    if !left_in_place {
        return Ok(());
    }
    if let Some((_, session)) = current {
        mark_history_session(tx, session, agent)?;
    }
    for binding in left {
        if current == Some((&binding.harness, &binding.native_session)) {
            continue;
        }
        record_session(tx, agent, &binding, reason::LEFT_SESSION, now)?;
    }
    for part in parts {
        if named_by_another_chat(tx, &part, &agents)? {
            continue;
        }
        tx.execute(
            "INSERT OR IGNORE INTO runner_history_part_release
               (store,locator,incarnation,agent_id,request_key,requested_at_ms,next_attempt_at_ms)
             VALUES(?1,?2,?3,?4,?5,?6,?6)",
            params![
                part.store,
                part.locator,
                part.incarnation,
                agent,
                request_key(&part),
                now
            ],
        )?;
    }
    Ok(())
}

/// Record the release of a session the chat was moving to when its agent was
/// retired. The runner keeps every part that this session names, so the parts
/// wait for it as for a current session.
pub(crate) fn record_started_destination(
    tx: &Transaction<'_>,
    agent: &str,
    destination: &RunnerHeadBinding,
    now: i64,
) -> rusqlite::Result<()> {
    record_session(tx, agent, destination, reason::AGENT_TERMINAL, now)
}

fn record_session(
    tx: &Transaction<'_>,
    agent: &str,
    binding: &RunnerHeadBinding,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    if binding.project_root.is_empty() {
        tracing::warn!(
            agent_id = agent,
            session_id = binding.native_session,
            "an earlier session of a retired agent was not released: its record names no folder"
        );
        return Ok(());
    }
    insert_placed_release_intent(
        tx,
        &binding.project_root,
        &binding.native_session,
        reason,
        now,
        &WorkerPlacement::new(&binding.runner_module, Some(&binding.harness)),
    )?;
    mark_history_session(tx, &binding.native_session, agent)
}

fn mark_history_session(tx: &Transaction<'_>, session: &str, agent: &str) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE runner_session_release SET history_agent_id=?2
         WHERE session_id=?1 AND run_id='' AND finished_at_ms IS NULL",
        params![session, agent],
    )?;
    Ok(())
}

/// The agent and everyone merged into it: a survivor can keep the session of an
/// agent that was merged into it, and then that agent's switches are the only
/// record of the chat's older messages.
fn with_merged_agents(c: &Connection, agent: &str) -> rusqlite::Result<Vec<String>> {
    c.prepare_cached(
        "WITH RECURSIVE same(id) AS (
           SELECT ?1 UNION SELECT a.agent_id FROM agent a JOIN same ON a.merged_into_agent_id=same.id)
         SELECT id FROM same",
    )?
    .query_map([agent], |row| row.get(0))?
    .collect()
}

fn stored_parts(c: &Connection, agent: &str) -> rusqlite::Result<Vec<HistoryPart>> {
    c.prepare_cached(&format!(
        "SELECT p.value->>'$.store', p.value->>'$.locator', p.value->>'$.incarnation'
         FROM runner_head_harness_switch s, json_each(s.sealed_json,'$.parts') p
         WHERE s.agent_id=?1 AND s.history='sealed' AND {MOVED}
         GROUP BY 1, 2, 3 ORDER BY min(p.key)"
    ))?
    .query_map([agent], |row| {
        Ok(HistoryPart {
            store: row.get(0)?,
            locator: row.get(1)?,
            incarnation: row.get(2)?,
        })
    })?
    .collect()
}

/// Whether a switch closed one of the agent's sessions without releasing it.
fn left_a_session_in_place(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.prepare_cached(&format!(
        "SELECT EXISTS(SELECT 1 FROM runner_head_harness_switch s
          WHERE s.agent_id=?1 AND s.history='sealed' AND {MOVED})"
    ))?
    .query_row([agent], |row| row.get(0))
}

fn left_sessions(c: &Connection, agent: &str) -> rusqlite::Result<Vec<RunnerHeadBinding>> {
    c.prepare_cached(&format!(
        "SELECT s.source_binding_json FROM runner_head_harness_switch s
         WHERE s.agent_id=?1 AND {MOVED} ORDER BY s.source_epoch, s.rowid"
    ))?
    .query_map([agent], |row| {
        serde_json::from_str(&row.get::<_, String>(0)?).map_err(json_error)
    })?
    .collect()
}

/// Whether the stored list of a chat that still exists names the part. An agent
/// the identity list doesn't have right now can come back, so only a recorded
/// end counts as gone, and a merged agent's chat lives as long as the survivor.
fn named_by_another_chat(
    c: &Connection,
    part: &HistoryPart,
    agents: &[String],
) -> rusqlite::Result<bool> {
    let named: Vec<String> = c
        .prepare_cached(
            "SELECT DISTINCT s.agent_id
             FROM runner_head_harness_switch s, json_each(s.sealed_json,'$.parts') p
             WHERE s.history='sealed' AND s.phase IN ('open','committed')
               AND p.value->>'$.store'=?1 AND p.value->>'$.locator'=?2
               AND p.value->>'$.incarnation'=?3",
        )?
        .query_map(params![part.store, part.locator, part.incarnation], |row| {
            row.get(0)
        })?
        .collect::<rusqlite::Result<_>>()?;
    for agent in named {
        if !agents.contains(&agent) && !chat_has_ended(c, &agent)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn chat_has_ended(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    let mut agent = agent.to_owned();
    // A survivor can be merged on. The bound only ends a loop in broken rows.
    for _ in 0..64 {
        let row: Option<(bool, Option<String>)> = c
            .prepare_cached(
                "SELECT terminal_reason IS NOT NULL, merged_into_agent_id FROM agent WHERE agent_id=?1",
            )?
            .query_row([&agent], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        match row {
            Some((true, Some(survivor))) => agent = survivor,
            Some((ended, _)) => return Ok(ended),
            None => {
                return c
                    .prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM agent_identity_terminal_receipt WHERE agent_id=?1)",
                    )?
                    .query_row([&agent], |row| row.get(0))
            }
        }
    }
    Ok(false)
}

const DUE: &str = "SELECT * FROM runner_history_part_release AS p
    WHERE p.finished_at_ms IS NULL AND p.next_attempt_at_ms<=?1
      AND NOT EXISTS (SELECT 1 FROM runner_session_release r
        WHERE r.history_agent_id=p.agent_id AND r.finished_at_ms IS NULL
          AND r.reason<>?3 AND r.last_error IS NOT ?4)
      AND NOT EXISTS (SELECT 1 FROM runner_head_harness_switch s
        WHERE s.agent_id=p.agent_id AND s.phase='open')
    ORDER BY p.next_attempt_at_ms, p.requested_at_ms, p.store, p.locator, p.incarnation LIMIT ?2";

impl AlfonsoCoreStore {
    /// Parts to ask for now. A part stays out while a session that may still
    /// use it isn't released. One that answered `sealed_part_in_use` was left
    /// already and waits for the part instead.
    pub fn due_history_part_releases(
        &self,
        now: i64,
        limit: i64,
    ) -> Result<Vec<HistoryPartRelease>, CoreStoreError> {
        self.with_read(|c| {
            let due: Vec<HistoryPartRelease> = c
                .prepare_cached(DUE)?
                .query_map(
                    params![
                        now,
                        limit.clamp(1, 500),
                        reason::LEFT_SESSION,
                        SEALED_PART_IN_USE
                    ],
                    row_to_part,
                )?
                .collect::<rusqlite::Result<_>>()?;
            let mut free = Vec::with_capacity(due.len());
            for row in due {
                let agents = with_merged_agents(c, &row.agent_id)?;
                if !named_by_another_chat(c, &row.part, &agents)? {
                    free.push(row);
                }
            }
            Ok(free)
        })
    }

    /// Every part row, oldest first (diagnostics and tests).
    pub fn list_history_part_releases(&self) -> Result<Vec<HistoryPartRelease>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare(
                "SELECT * FROM runner_history_part_release
                 ORDER BY requested_at_ms, store, locator, incarnation",
            )?
            .query_map([], row_to_part)?
            .collect()
        })
    }

    /// The part is gone. The chat's sessions that waited for a part are due
    /// again at once, whatever their retry time was.
    pub fn finish_history_part_release(
        &self,
        part: &HistoryPart,
        outcome: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let agent: Option<String> = tx
                .query_row(
                    "UPDATE runner_history_part_release
                     SET finished_at_ms=?4, outcome=?5, attempts=attempts+1
                     WHERE store=?1 AND locator=?2 AND incarnation=?3 AND finished_at_ms IS NULL
                     RETURNING agent_id",
                    params![part.store, part.locator, part.incarnation, now, outcome],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(agent) = &agent {
                tx.execute(
                    "UPDATE runner_session_release SET next_attempt_at_ms=?2
                     WHERE history_agent_id=?1 AND finished_at_ms IS NULL AND last_error=?3
                       AND next_attempt_at_ms>?2",
                    params![agent, now, SEALED_PART_IN_USE],
                )?;
            }
            tx.commit()?;
            Ok(agent.is_some())
        })
    }

    pub fn defer_history_part_release(
        &self,
        part: &HistoryPart,
        error: &str,
        next_attempt_at_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            Ok(c.execute(
                "UPDATE runner_history_part_release
                 SET attempts=attempts+1, last_error=?4, next_attempt_at_ms=?5
                 WHERE store=?1 AND locator=?2 AND incarnation=?3 AND finished_at_ms IS NULL",
                params![
                    part.store,
                    part.locator,
                    part.incarnation,
                    error,
                    next_attempt_at_ms
                ],
            )? == 1)
        })
    }
}
