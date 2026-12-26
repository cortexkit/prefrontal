//! Shrinking the panel rounds of ended consults.
//!
//! Older versions stored a copy of the panel's whole record in every member of a
//! round. The round keeps that record itself, so the copies can go once nothing
//! drives the consult any more.

use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

use crate::{AlfonsoCoreStore, CoreStoreError};

const KEPT_AFTER_END_MS: i64 = 7 * 24 * 60 * 60 * 1000;
/// A round can hold several hundred kilobytes, so one write takes only a few.
const ROUNDS_PER_STEP: i64 = 10;
/// The row of `module_config` that names the last round examined: when its consult
/// ended, the consult, and the round. A consult's end is recorded once and never
/// changes, so no step has to look at an earlier round again.
const FLOOR_KEY: &str = "ended_panel_records_floor";

// The index of ended consults gives both the start and the order of this page.
const NEXT_ENDED_ROUNDS_SQL: &str = "SELECT t.terminal_at,t.consult_id,p.round,p.panel_json
     FROM consult_terminal_tombstone t CROSS JOIN panel_round p ON p.consult_id=t.consult_id
     WHERE t.terminal_at>=?1 AND t.terminal_at<=?4
       AND (t.terminal_at,t.consult_id,p.round)>(?1,?2,?3)
     ORDER BY t.terminal_at,t.consult_id,p.round LIMIT ?5";

const STRIP_ROUND_SQL: &str = "UPDATE panel_round SET panel_json=?3
     WHERE consult_id=?1 AND round=?2 AND panel_json=?4
       AND EXISTS (SELECT 1 FROM consult c WHERE c.consult_id=?1
         AND c.phase IN ('done','failed','superseded'))";

struct EndedRound {
    ended_at: i64,
    consult_id: String,
    round: i64,
    panel_json: String,
}

impl AlfonsoCoreStore {
    /// Remove the copies from the next few rounds of consults that ended more than
    /// a week ago, in one short transaction. Returns how many rounds shrank.
    pub(super) fn strip_ended_panel_records(&self, now: i64) -> Result<usize, CoreStoreError> {
        let rounds = self.with_read(|conn| {
            let (ended_at, consult_id, round) = conn
                .query_row(
                    "SELECT value_json FROM module_config WHERE key=?1",
                    [FLOOR_KEY],
                    |row| row.get::<_, String>(0),
                )
                .optional()?
                .and_then(|raw| serde_json::from_str::<(i64, String, i64)>(&raw).ok())
                .unwrap_or((0, String::new(), -1));
            let cutoff = now.saturating_sub(KEPT_AFTER_END_MS);
            let mut page = conn.prepare(NEXT_ENDED_ROUNDS_SQL)?;
            let rows = page.query_map(
                params![ended_at, consult_id, round, cutoff, ROUNDS_PER_STEP],
                |row| {
                    Ok(EndedRound {
                        ended_at: row.get(0)?,
                        consult_id: row.get(1)?,
                        round: row.get(2)?,
                        panel_json: row.get(3)?,
                    })
                },
            )?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let Some(last) = rounds.last() else {
            return Ok(0);
        };
        let floor = json!([last.ended_at, last.consult_id, last.round]).to_string();
        let shrunk = rounds
            .iter()
            .filter_map(|round| Some((round, without_member_records(&round.panel_json)?)))
            .collect::<Vec<_>>();
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let mut changed = 0;
            for (round, panel_json) in &shrunk {
                changed += tx.execute(
                    STRIP_ROUND_SQL,
                    params![round.consult_id, round.round, panel_json, round.panel_json],
                )?;
            }
            tx.execute(
                "INSERT INTO module_config (key, value_json, updated_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(key) DO UPDATE SET value_json=?2, updated_at=?3",
                params![FLOOR_KEY, floor, now],
            )?;
            tx.commit()?;
            Ok(changed)
        })
    }
}

/// The panel without its members' copies, or `None` if it holds none.
fn without_member_records(panel_json: &str) -> Option<String> {
    if !panel_json.contains("\"panel_record\"") {
        return None;
    }
    let mut members: Vec<Value> = serde_json::from_str(panel_json).ok()?;
    let mut removed = false;
    for member in &mut members {
        if let Some(params) = member
            .get_mut("promptParams")
            .and_then(Value::as_object_mut)
        {
            removed |= params.remove("panel_record").is_some();
        }
    }
    if !removed {
        return None;
    }
    serde_json::to_string(&members).ok()
}
