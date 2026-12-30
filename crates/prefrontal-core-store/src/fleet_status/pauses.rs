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

/// An observation that can't be read counts as no pause. Other readers skip such a row
/// too, and its next write replaces it, which the triggers must not prevent.
fn pause_sql(row: &str) -> String {
    format!(
        "iif(json_valid({row}.observation_json),
             json_extract({row}.observation_json, '$.paused_run'), NULL)"
    )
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
            SELECT o.agent_id, {pause} AS pause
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
         FROM paused WHERE json_type(pause, '$.reason')='text'
           AND json_type(pause, '$.since_ms')='integer'",
        pause = pause_sql("o"),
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
    let (old, new) = (pause_sql("OLD"), pause_sql("NEW"));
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_pause_is_read_only_from_a_readable_observation() {
        let conn = Connection::open_in_memory().unwrap();
        let sql = format!(
            "SELECT {} FROM (SELECT ?1 AS observation_json) o",
            pause_sql("o")
        );
        let pause = |text: &str| {
            conn.query_row(&sql, [text], |row| row.get::<_, Option<String>>(0))
                .unwrap()
        };
        let paused = json!({"paused_run": {"reason": "account_limit", "since_ms": 1}});
        assert!(pause(&paused.to_string()).is_some());
        for text in ["{}", "{", "", r#"{"paused_run":null}"#] {
            assert_eq!(pause(text), None, "{text}");
        }
    }
}
