//! Bounded retention for the diagnostic candidate lists in ended panels.

use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

use crate::{AlfonsoCoreStore, CoreStoreError};

#[path = "panel_shortfalls.rs"]
mod panel_shortfalls;
use panel_shortfalls::RoundPayload;

const ROUNDS_PER_STEP: i64 = 10;
const OLD_FLOOR_KEY: &str = "ended_panel_shortfall_floor";
const FLOOR_KEY: &str = "ended_panel_shortfall_floor_v2";
const RETRY_PREFIX: &str = "ended_panel_shortfall_retry:";
const RETRY_END: &str = "ended_panel_shortfall_retry;";

const NEXT_ENDED_ROUNDS_SQL: &str = "SELECT t.terminal_at,t.consult_id,p.round
     FROM consult_terminal_tombstone t INDEXED BY idx_consult_terminal_tombstone_retention
     CROSS JOIN panel_round p ON p.consult_id=t.consult_id
     WHERE t.terminal_at>=?1 AND t.terminal_at<=?4
       AND (t.terminal_at,t.consult_id,p.round)>(?1,?2,?3)
     ORDER BY t.terminal_at,t.consult_id,p.round LIMIT ?5";

const ELIGIBLE_SQL: &str = include_str!("panel_shortfall_eligible.sql");
// Even the shortest removable diagnostic needs a model, a reason and a causes array.
const PAYLOAD_SQL: &str =
    "SELECT p.panel_json,p.runner_up_json,p.shortfall_json,p.selection_meta_json,
           c.roster_json,c.available_models_json,c.exclude_route_keys_json,c.prompt_json
      FROM panel_round p CROSS JOIN consult c USING(consult_id)
      WHERE p.consult_id=?1 AND p.round=?2
        AND MAX(octet_length(p.panel_json),COALESCE(octet_length(p.shortfall_json),0),
                COALESCE(octet_length(p.selection_meta_json),0))>=32";
// A plan that was started again or closed in part keeps its rounds for good. Trying
// those again would rewrite the same retry rows in every pass.
const MAY_COME_FREE_SQL: &str = "SELECT 1 FROM panel_round p CROSS JOIN consult c USING(consult_id)
     WHERE p.consult_id=?1 AND p.round=?2 AND c.terminal_reason IS NOT 'partial'
       AND NOT EXISTS (SELECT 1 FROM campaign successor INDEXED BY idx_campaign_refired_from
                       WHERE successor.refired_from=c.consult_id)";
// A summary marks the containing cause list as already compacted. Look for an
// unmarked list during replay before copying the panel and caller payloads out.
const REPLAY_NEEDS_PAYLOAD_SQL: &str = "SELECT EXISTS (
     WITH fields(field,value) AS (
       SELECT 0,p.panel_json UNION ALL SELECT 1,p.shortfall_json UNION ALL SELECT 2,p.selection_meta_json
     ), marks AS MATERIALIZED (
       SELECT f.field,j.parent,j.key,j.type FROM fields f
       CROSS JOIN json_tree(CASE WHEN json_valid(f.value) THEN f.value END) j
       WHERE j.key IN ('causes','candidateSummary')
     ) SELECT 1 FROM marks c WHERE c.key='causes' AND c.type='array'
       AND NOT EXISTS (SELECT 1 FROM marks s WHERE s.field=c.field AND s.parent=c.parent
                       AND s.key='candidateSummary')
   ) FROM panel_round p WHERE p.consult_id=?1 AND p.round=?2";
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

fn start() -> RoundKey {
    (i64::MIN, String::new(), -1)
}

#[derive(Deserialize, Serialize)]
struct Replay {
    after: RoundKey,
    through: RoundKey,
}

#[derive(Deserialize, Serialize)]
struct Floor {
    forward: RoundKey,
    replay: Option<Replay>,
    retry_tail: u64,
    step: u64,
}

fn read_config(conn: &rusqlite::Connection, key: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT value_json FROM module_config WHERE key=?1",
        [key],
        |row| row.get(0),
    )
    .optional()
}

fn decode<T: serde::de::DeserializeOwned>(raw: &str) -> rusqlite::Result<T> {
    serde_json::from_str(raw).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}

fn next_ended_rounds(
    conn: &rusqlite::Connection,
    after: &RoundKey,
    cutoff: i64,
    limit: i64,
) -> rusqlite::Result<Vec<RoundKey>> {
    let mut statement = conn.prepare_cached(NEXT_ENDED_ROUNDS_SQL)?;
    let rows = statement
        .query_map(params![after.0, after.1, after.2, cutoff, limit], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?
        .collect();
    rows
}

fn queue_retry(
    tx: &Transaction<'_>,
    floor: &mut Floor,
    key: &RoundKey,
    now: i64,
) -> rusqlite::Result<()> {
    floor.retry_tail += 1;
    tx.execute(
        "INSERT INTO module_config (key,value_json,updated_at) VALUES (?1,?2,?3)",
        params![
            format!("{RETRY_PREFIX}{:020}", floor.retry_tail),
            serde_json::json!(key).to_string(),
            now
        ],
    )?;
    Ok(())
}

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
        let batch = self.with_read(|conn| {
            let old = read_config(conn, FLOOR_KEY)?;
            let mut floor: Floor = if let Some(raw) = &old {
                decode(raw)?
            } else {
                let legacy: Option<RoundKey> = read_config(conn, OLD_FLOOR_KEY)?
                    .as_deref().and_then(|raw| serde_json::from_str(raw).ok());
                Floor {
                    forward: legacy.clone().unwrap_or_else(start),
                    replay: legacy.map(|through| Replay { after: start(), through }),
                    retry_tail: 0,
                    step: 0,
                }
            };
            // Older passes advanced over protected keys without recording them.
            // Replay only that range and reserve half the scan for newer rounds.
            let limit = if floor.replay.is_some() { ROUNDS_PER_STEP / 2 } else { ROUNDS_PER_STEP };
            let mut keys = next_ended_rounds(conn, &floor.forward, cutoff, limit)?;
            if let Some(last) = keys.last() {
                floor.forward = last.clone();
            }
            let forward_count = keys.len();
            let mut replay_finished = false;
            if let Some(replay) = &mut floor.replay {
                let mut older = next_ended_rounds(conn, &replay.after, cutoff.min(replay.through.0), limit)?;
                older.retain(|key| key <= &replay.through);
                replay_finished = cutoff >= replay.through.0 && older.len() < limit as usize;
                if let Some(last) = older.last() {
                    replay.after = last.clone();
                    replay_finished |= replay.after == replay.through;
                }
                keys.extend(older);
            }
            if replay_finished {
                floor.replay = None;
            }
            let retry = conn.prepare_cached(
                "SELECT key,value_json FROM module_config WHERE key>=?1 AND key<?2 ORDER BY key LIMIT ?3",
            )?.query_map(params![RETRY_PREFIX, RETRY_END, ROUNDS_PER_STEP], |row| {
                let key: String = row.get(0)?;
                let raw: String = row.get(1)?;
                Ok((key, decode::<RoundKey>(&raw)?))
            })?.collect::<rusqlite::Result<Vec<_>>>()?;
            if keys.is_empty() && retry.is_empty() && !replay_finished {
                return Ok(None);
            }
            let mut rounds = Vec::new();
            let mut guarded = Vec::new();
            let mut payload = conn.prepare_cached(PAYLOAD_SQL)?;
            let mut may_come_free = conn.prepare_cached(MAY_COME_FREE_SQL)?;
            let mut needs_replay_payload = conn.prepare_cached(REPLAY_NEEDS_PAYLOAD_SQL)?;
            for (index, key) in retry.iter().map(|(_, key)| key).chain(&keys).enumerate() {
                let (_, id, number) = key;
                if self.panel_shortfall_eligible(conn, id, cutoff)? {
                    if index >= retry.len() + forward_count && !needs_replay_payload
                        .query_row(params![id, number], |row| row.get::<_, bool>(0))
                        .optional()?.unwrap_or(false)
                    {
                        continue;
                    }
                    if let Some(row) = payload
                        .query_row(params![id, number], RoundPayload::read)
                        .optional()?
                    {
                        rounds.push((key.clone(), row));
                    }
                } else if may_come_free.query_row(params![id, number], |_| Ok(())).optional()?.is_some() {
                    guarded.push(key.clone());
                }
            }
            Ok(Some((old, floor, retry, rounds, guarded)))
        })?;
        let Some((old, mut floor, retry, rounds, guarded)) = batch else {
            return Ok(PanelRetention::default());
        };

        // Parse and rewrite JSON before taking the writer. Each update checks both
        // the owner and the payload again in case either moved since the read.
        let changes: Vec<_> = rounds
            .into_iter()
            .filter_map(|(key, before)| {
                let after = before.compacted()?;
                Some((key, before, after))
            })
            .collect();
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            // A concurrent pass may have advanced either scan or the retry queue.
            if read_config(&tx, FLOOR_KEY)? != old {
                return Ok(PanelRetention::default());
            }
            for (key, _) in retry {
                tx.execute("DELETE FROM module_config WHERE key=?1", [key])?;
            }
            let mut result = PanelRetention {
                compacted: 0,
                guarded: guarded.len(),
            };
            // Put repeat skips at the tail so a permanently protected round
            // cannot monopolize the bounded retry lane.
            for key in guarded {
                queue_retry(&tx, &mut floor, &key, now)?;
            }
            for (key, before, after) in changes {
                let (_, id, number) = &key;
                if self.panel_shortfall_eligible(&tx, id, cutoff)? {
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
                    if compacted == 1 {
                        continue;
                    }
                }
                result.guarded += 1;
                queue_retry(&tx, &mut floor, &key, now)?;
            }
            floor.step += 1;
            tx.execute(
                "INSERT INTO module_config (key,value_json,updated_at) VALUES (?1,?2,?3)
                 ON CONFLICT(key) DO UPDATE SET value_json=?2,updated_at=?3",
                params![FLOOR_KEY, serde_json::json!(floor).to_string(), now],
            )?;
            tx.commit()?;
            Ok(result)
        })
    }
}
