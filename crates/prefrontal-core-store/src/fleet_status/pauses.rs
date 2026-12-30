//! Fonsos whose turn stands still until something outside changes, such as the
//! quota of the model's account.

use rusqlite::{params_from_iter, Connection};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::{AlfonsoCoreStore, CoreStoreError};

/// Reported in place of `runner_head_observation`, which is written at every step
/// of every chat: only a pause that begins, ends or changes concerns the fleet.
pub(crate) const PAUSE_INPUT: &str = "fonso_turn_pause";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetPause {
    /// The runner's word. New ones can come, so a reader keeps a general text.
    pub reason: String,
    pub since_ms: i64,
    /// When the runner looks again. It doesn't promise that the turn goes on then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_ms: Option<i64>,
}

/// The pauses of all Fonsos that live here, or of one.
pub(super) fn pauses_in(
    c: &Connection,
    agent: Option<&str>,
) -> rusqlite::Result<BTreeMap<String, FleetPause>> {
    let one = if agent.is_some() {
        "AND o.agent_id=?1"
    } else {
        ""
    };
    c.prepare_cached(&format!(
        "WITH paused AS (
            SELECT o.agent_id, json_extract(o.observation_json, '$.paused_run') AS pause
            FROM runner_head_observation o
            JOIN runner_head_binding b USING (agent_id)
            JOIN agent_identity_replica_agent a USING (agent_id)
            JOIN agent_residence r USING (agent_id)
            LEFT JOIN entorhinal_residence e USING (agent_id)
            WHERE b.adopted_at_ms IS NOT NULL {one}
              AND a.terminal_reason IS NULL AND r.residence_state='live'
              AND r.residence_harness=b.harness
              AND json_extract(r.residence_address_json, '$.session')=b.native_session
              AND COALESCE(e.status, '') NOT IN ('archived', 'held_elsewhere')
         )
         SELECT agent_id, json_extract(pause, '$.reason'), json_extract(pause, '$.since_ms'),
                json_extract(pause, '$.next_ms')
         FROM paused WHERE pause IS NOT NULL",
    ))?
    .query_map(params_from_iter(agent), |row| {
        Ok((
            row.get(0)?,
            FleetPause {
                reason: row.get(1)?,
                since_ms: row.get(2)?,
                next_ms: row.get(3)?,
            },
        ))
    })?
    .collect()
}

pub(crate) fn install_triggers(conn: &Connection, function: &str) -> rusqlite::Result<()> {
    let pause = |row| format!("json_extract({row}.observation_json, '$.paused_run')");
    let (old, new) = (pause("OLD"), pause("NEW"));
    let touch = format!("BEGIN SELECT {function}('{PAUSE_INPUT}'); END;");
    conn.execute_batch(&format!(
        "CREATE TEMP TRIGGER IF NOT EXISTS fonso_turn_pause_i AFTER INSERT
           ON main.runner_head_observation WHEN {new} IS NOT NULL {touch}
         CREATE TEMP TRIGGER IF NOT EXISTS fonso_turn_pause_d AFTER DELETE
           ON main.runner_head_observation WHEN {old} IS NOT NULL {touch}
         CREATE TEMP TRIGGER IF NOT EXISTS fonso_turn_pause_u AFTER UPDATE OF observation_json
           ON main.runner_head_observation WHEN {old} IS NOT {new} {touch}"
    ))
}

impl AlfonsoCoreStore {
    pub fn fonso_turn_pause(&self, agent: &str) -> Result<Option<FleetPause>, CoreStoreError> {
        self.with_read(|conn| Ok(pauses_in(conn, Some(agent))?.remove(agent)))
    }
}
