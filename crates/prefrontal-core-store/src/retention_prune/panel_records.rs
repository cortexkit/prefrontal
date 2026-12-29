//! Bounded retention for the diagnostic candidate lists in ended panels.

use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::json;

use crate::{AlfonsoCoreStore, CoreStoreError};

#[path = "panel_shortfalls.rs"]
mod panel_shortfalls;
use panel_shortfalls::RoundPayload;

const ROUNDS_PER_STEP: i64 = 10;
// The old floor tracked a different operation: removing members' copies of routing records.
const FLOOR_KEY: &str = "ended_panel_shortfall_floor";

const NEXT_ENDED_ROUNDS_SQL: &str = "SELECT t.terminal_at,t.consult_id,p.round
     FROM consult_terminal_tombstone t INDEXED BY idx_consult_terminal_tombstone_retention
     CROSS JOIN panel_round p ON p.consult_id=t.consult_id
     WHERE t.terminal_at>=?1 AND t.terminal_at<=?4
       AND (t.terminal_at,t.consult_id,p.round)>(?1,?2,?3)
     ORDER BY t.terminal_at,t.consult_id,p.round LIMIT ?5";

const ELIGIBLE_SQL: &str = include_str!("panel_shortfall_eligible.sql");
const PAYLOAD_SQL: &str =
    "SELECT p.panel_json,p.runner_up_json,p.shortfall_json,p.selection_meta_json,
           c.roster_json,c.available_models_json,c.exclude_route_keys_json,c.prompt_json
     FROM panel_round p CROSS JOIN consult c USING(consult_id)
     WHERE p.consult_id=?1 AND p.round=?2";
const UPDATE_SQL: &str = "UPDATE panel_round
     SET panel_json=COALESCE(?3,panel_json),shortfall_json=COALESCE(?4,shortfall_json),
         selection_meta_json=COALESCE(?5,selection_meta_json)
     WHERE consult_id=?1 AND round=?2 AND panel_json=?6 AND runner_up_json=?7
       AND shortfall_json IS ?8 AND selection_meta_json IS ?9";

#[cfg(test)]
pub(super) fn query_plans(conn: &rusqlite::Connection) -> rusqlite::Result<Vec<String>> {
    [
        (NEXT_ENDED_ROUNDS_SQL, 5),
        (ELIGIBLE_SQL, 2),
        (PAYLOAD_SQL, 2),
        (UPDATE_SQL, 9),
    ]
    .into_iter()
    .map(|(query, count)| {
        conn.prepare(&format!("EXPLAIN QUERY PLAN {query}"))?
            .query_map(rusqlite::params_from_iter(0..count), |row| {
                row.get::<_, String>(3)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map(|steps| steps.join("\n"))
    })
    .collect()
}

type RoundKey = (i64, String, i64);

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct PanelRetention {
    pub(super) compacted: usize,
    pub(super) guarded: usize,
}

impl AlfonsoCoreStore {
    fn panel_shortfall_eligible(
        &self,
        conn: &rusqlite::Connection,
        consult_id: &str,
        cutoff: i64,
    ) -> rusqlite::Result<bool> {
        self.read_undelivered_inbox(ELIGIBLE_SQL, |sql| {
            Ok(conn
                .prepare_cached(sql)?
                .query_row(params![consult_id, cutoff], |_| Ok(()))
                .optional()?
                .is_some())
        })
    }

    pub(super) fn compact_ended_panel_shortfalls(
        &self,
        now: i64,
        cutoff: i64,
    ) -> Result<PanelRetention, CoreStoreError> {
        let (floor, rounds, guarded) = self.with_read(|conn| {
            let floor = conn
                .query_row(
                    "SELECT value_json FROM module_config WHERE key=?1",
                    [FLOOR_KEY],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            let (ended_at, consult_id, round): RoundKey = floor
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or((i64::MIN, String::new(), -1));
            let keys = conn
                .prepare_cached(NEXT_ENDED_ROUNDS_SQL)?
                .query_map(
                    params![ended_at, consult_id, round, cutoff, ROUNDS_PER_STEP],
                    |row| Ok((row.get(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?)),
                )?
                .collect::<rusqlite::Result<Vec<RoundKey>>>()?;
            let Some(last) = keys.last() else {
                return Ok((None, Vec::new(), 0));
            };
            let mut rounds = Vec::new();
            let mut guarded = 0;
            let mut payload = conn.prepare_cached(PAYLOAD_SQL)?;
            for (_, id, number) in &keys {
                if self.panel_shortfall_eligible(conn, id, cutoff)? {
                    if let Some(row) = payload
                        .query_row(params![id, number], RoundPayload::read)
                        .optional()?
                    {
                        rounds.push((id.clone(), *number, row));
                    }
                } else {
                    guarded += 1;
                }
            }
            Ok((Some((floor, json!(last).to_string())), rounds, guarded))
        })?;
        let Some((old_floor, next_floor)) = floor else {
            return Ok(PanelRetention::default());
        };

        // Parse and rewrite JSON before taking the writer. Each update checks both
        // the owner and the payload again in case either moved since the read.
        let changes: Vec<_> = rounds
            .into_iter()
            .filter_map(|(id, number, before)| {
                let after = before.compacted()?;
                Some((id, number, before, after))
            })
            .collect();
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            // A concurrent pass may already have advanced the floor.
            if tx.execute(
                "INSERT INTO module_config (key, value_json, updated_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(key) DO UPDATE SET value_json=?2, updated_at=?3
                 WHERE module_config.value_json IS ?4",
                params![FLOOR_KEY, next_floor, now, old_floor],
            )? == 0
            {
                return Ok(PanelRetention::default());
            }
            let mut result = PanelRetention {
                compacted: 0,
                guarded,
            };
            for (id, number, before, after) in changes {
                if self.panel_shortfall_eligible(&tx, &id, cutoff)? {
                    let compacted = tx.execute(
                        UPDATE_SQL,
                        params![
                            id,
                            number,
                            after.panel,
                            after.shortfall,
                            after.meta,
                            before.panel,
                            before.runner_up,
                            before.shortfall,
                            before.meta
                        ],
                    )?;
                    result.compacted += compacted;
                    result.guarded += usize::from(compacted == 0);
                } else {
                    result.guarded += 1;
                }
            }
            tx.commit()?;
            Ok(result)
        })
    }
}
