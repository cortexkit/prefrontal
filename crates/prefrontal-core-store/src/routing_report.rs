//! Narrow, task-retention-independent routing report facts and delivery outbox.

use rusqlite::{params, OptionalExtension, Transaction};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::atomic::Ordering;

use crate::{
    bus_outbox::{write_outbox, OutboxRow},
    AlfonsoCoreStore, CoreStoreError,
};

pub const REPORT_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;
pub const REPORT_PRUNE_ROW_LIMIT: usize = 256;
const REPORT_PRUNE_WRITE_BATCH: usize = 32;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutingReportRun {
    pub decision_id: String,
    pub run_id: String,
    pub task_id: String,
    pub end_json: Option<String>,
    pub usage_json: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutingReportDelivery {
    pub decision_id: String,
    pub run_id: String,
    pub report_kind: String,
    pub body_json: String,
    pub project_id: Option<String>,
    pub attempts: i64,
}

const DUE_SQL: &str =
    "SELECT d.decision_id,d.run_id,d.report_kind,d.body_json,p.project_id,d.attempts
    FROM routing_report_delivery d JOIN routing_report_decision p USING(decision_id)
    WHERE d.state='pending' AND d.next_attempt_ms<=?1
      AND (?3=0 OR d.bus_outbox_seq IS NULL OR NOT EXISTS (
          SELECT 1 FROM bus_outbox b WHERE b.outbox_seq=d.bus_outbox_seq
          AND b.published_at IS NULL AND b.created_at>?4))
    ORDER BY d.next_attempt_ms,d.decision_id,d.run_id,d.report_kind LIMIT ?2";

const UNTRACKED_RUNS_SQL: &str = "SELECT pair.key FROM json_each(?1) pair
    WHERE NOT EXISTS (SELECT 1 FROM routing_report_run
                       WHERE decision_id=json_extract(pair.value,'$[0]')
                         AND run_id=json_extract(pair.value,'$[1]'))
      AND EXISTS (SELECT 1 FROM routing_report_decision
                   WHERE decision_id=json_extract(pair.value,'$[0]'))";

pub(crate) fn end_conn(
    c: &rusqlite::Connection,
    decision: &str,
    run: &str,
    task: &str,
    end: &str,
    now: i64,
    wait_ms: i64,
    usage_expected: bool,
) -> rusqlite::Result<bool> {
    c.execute("UPDATE routing_report_decision SET first_ended_run=?2 WHERE decision_id=?1 AND first_ended_run IS NULL", params![decision,run])?;
    let changed = c.execute("INSERT INTO routing_report_run(decision_id,run_id,task_id,end_json,ended_at_ms,freeze_at_ms,usage_expected)
        SELECT ?1,?2,?3,?4,?5,CASE WHEN first_ended_run=?2 THEN ?6 END,?7
        FROM routing_report_decision WHERE decision_id=?1
        ON CONFLICT(decision_id,run_id) DO UPDATE SET
        end_json=COALESCE(routing_report_run.end_json,excluded.end_json),
        ended_at_ms=COALESCE(routing_report_run.ended_at_ms,excluded.ended_at_ms),
        usage_expected=MAX(routing_report_run.usage_expected,excluded.usage_expected),
        freeze_at_ms=CASE WHEN routing_report_run.end_json IS NULL THEN CASE WHEN routing_report_run.usage_json IS NULL
            THEN CASE WHEN (SELECT first_ended_run FROM routing_report_decision WHERE decision_id=?1)=?2 THEN ?6 END
            ELSE ?5 END ELSE routing_report_run.freeze_at_ms END",
        params![decision,run,task,end,now,now.saturating_add(wait_ms),usage_expected])?;
    Ok(changed != 0)
}

fn usage_conn(
    c: &rusqlite::Connection,
    decision: &str,
    run: &str,
    task: &str,
    usage: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    let changed = c.execute(
        "INSERT INTO routing_report_run(decision_id,run_id,task_id,usage_json)
        SELECT ?1,?2,?3,?4 WHERE EXISTS(SELECT 1 FROM routing_report_decision WHERE decision_id=?1)
        ON CONFLICT(decision_id,run_id) DO UPDATE SET usage_json=excluded.usage_json,
        freeze_at_ms=CASE WHEN routing_report_run.end_json IS NULL OR routing_report_run.quarantined=1 THEN NULL ELSE ?5 END
        WHERE routing_report_run.usage_json IS NULL",
        params![decision, run, task, usage, now],
    )?;
    Ok(changed != 0)
}

// After the usage wait, the delivery sweep can report the outcome without usage.
// Don't hold the decision for absent counters past the retention window. A
// finalized worker with no counters doesn't need a fabricated run end, but a
// missing owner is not evidence that the worker was finalized. Consult attempt IDs
// carry their ct_ prefix even after the attempt row has been deleted. Counters
// stranded without an end on a settled or deleted attempt are no longer useful
// once its decision ages out.
const PRUNE_SAFE: &str = "
    NOT EXISTS (SELECT 1 FROM routing_report_delivery newer
        WHERE newer.decision_id=d.decision_id
          AND (newer.state='pending' OR newer.state_changed_at_ms>=:cutoff))
    AND NOT EXISTS (SELECT 1 FROM routing_report_run r
        WHERE r.decision_id=d.decision_id
           AND (r.freeze_at_ms IS NOT NULL
                OR CASE WHEN r.end_json IS NULL THEN
                    CASE WHEN r.usage_json IS NOT NULL THEN
                        substr(r.task_id,1,3)!='ct_' OR EXISTS (
                            SELECT 1 FROM llm_attempt a WHERE a.attempt_id=r.task_id
                              AND a.state NOT IN ('replied','failed','superseded','dead','canceled'))
                        OR EXISTS (SELECT 1 FROM manager_task t WHERE t.background_task_id=r.task_id)
                    ELSE NOT EXISTS (SELECT 1 FROM manager_task t
                        WHERE t.background_task_id=r.task_id AND t.finalized_at<=:cutoff)
                    END
                ELSE r.usage_expected=1 AND r.usage_json IS NULL
                    AND (r.ended_at_ms IS NULL OR r.ended_at_ms>:cutoff)
                END))";

const PRUNE_UNDELIVERED: &str = "d.selected_at_ms<:cutoff AND NOT EXISTS (
    SELECT 1 FROM routing_report_delivery delivery WHERE delivery.decision_id=d.decision_id)";

fn prune_candidates_sql() -> String {
    format!(
        "SELECT decision_id FROM (
            SELECT DISTINCT d.decision_id FROM routing_report_delivery d
            WHERE d.state!='pending' AND d.state_changed_at_ms<:cutoff AND {PRUNE_SAFE}
            ORDER BY d.state_changed_at_ms,d.decision_id LIMIT :limit
        )
        UNION ALL
        SELECT d.decision_id FROM routing_report_decision d
        WHERE {PRUNE_UNDELIVERED} AND {PRUNE_SAFE}
        LIMIT :limit"
    )
}

fn write_route_fact(
    tx: &rusqlite::Connection,
    run: &RoutingReportRun,
    kind: &str,
    body: &str,
    now: i64,
) -> rusqlite::Result<Option<i64>> {
    if body.len() > 4096 {
        return Ok(None);
    }
    // Legacy callers can freeze opaque bodies. Only JSON reports fit the bus envelope.
    let Ok(params) = serde_json::from_str::<serde_json::Value>(body) else {
        return Ok(None);
    };
    let payload = serde_jcs::to_string(&json!({"op":"route.report","params":params}))
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    // The envelope counts toward the publisher's payload cap too.
    if payload.len() > 4096 {
        return Ok(None);
    }
    let key = serde_jcs::to_string(&json!([run.decision_id, run.run_id, kind]))
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    write_outbox(
        tx,
        &OutboxRow {
            outbox_seq: 0,
            msg_id: format!("route:{:x}", Sha256::digest(key.as_bytes())),
            family: "route_fact".into(),
            subject: None,
            object_kind: "routing_report_delivery".into(),
            object_key: key,
            object_key2: None,
            context_json: None,
            payload_json: Some(payload),
            created_at: now,
            published_at: None,
            stream_seq: None,
            attempts: 0,
            last_error: None,
        },
    )
    .map(Some)
}

impl AlfonsoCoreStore {
    pub fn set_routing_reads_route_facts_from_stream(&self, enabled: bool) {
        self.routing_reads_route_facts_from_stream
            .store(enabled, Ordering::Release);
    }

    pub fn routing_reads_route_facts_from_stream(&self) -> bool {
        self.routing_reads_route_facts_from_stream
            .load(Ordering::Acquire)
    }

    fn routing_report_prune_candidates(&self, cutoff: i64) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn|conn.prepare(&prune_candidates_sql())?
            .query_map(rusqlite::named_params!{":cutoff":cutoff,":limit":REPORT_PRUNE_ROW_LIMIT as i64},|row|row.get(0))?
            .collect())
    }

    /// Periodic maintenance only. An ended run holds the decision for missing
    /// expected usage for `REPORT_RETENTION_MS` after its end. A run without an
    /// end or counters can age out after its worker finalized. Unsent counters
    /// still prevent pruning except for unended runs of settled or deleted consult
    /// attempts. Keep decisions with a report body still to assemble or send.
    /// Decisions that never get a delivery age from their selection time.
    /// The limit counts physical rows across all three tables, not decisions.
    pub fn routing_report_prune(&self, now: i64) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(REPORT_RETENTION_MS);
        let candidates = self.routing_report_prune_candidates(cutoff)?;
        self.routing_report_prune_selected(&candidates, cutoff)
    }

    fn routing_report_prune_selected(
        &self,
        candidates: &[String],
        cutoff: i64,
    ) -> Result<usize, CoreStoreError> {
        let mut deleted = 0;
        for batch in candidates.chunks(REPORT_PRUNE_WRITE_BATCH) {
            if deleted == REPORT_PRUNE_ROW_LIMIT {
                break;
            }
            deleted += self.with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let budget = REPORT_PRUNE_ROW_LIMIT - deleted;
                let mut count = 0;
                for decision in batch {
                    if count == budget {
                        break;
                    }
                    count += Self::routing_report_prune_candidate(
                        &tx,
                        decision,
                        cutoff,
                        budget - count,
                    )?;
                }
                tx.commit()?;
                Ok(count)
            })?;
        }
        Ok(deleted)
    }

    fn routing_report_prune_candidate(
        tx: &Transaction<'_>,
        decision: &str,
        cutoff: i64,
        budget: usize,
    ) -> rusqlite::Result<usize> {
        // Facts can change after the candidate read: recheck before deleting.
        let safe: bool = tx.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM routing_report_decision d
                WHERE d.decision_id=:decision AND ({PRUNE_UNDELIVERED} OR EXISTS (
                    SELECT 1 FROM routing_report_delivery delivery WHERE delivery.decision_id=d.decision_id
                      AND delivery.state!='pending' AND delivery.state_changed_at_ms<:cutoff))
                  AND {PRUNE_SAFE})"),
            rusqlite::named_params! {":decision": decision, ":cutoff": cutoff},
            |row| row.get(0),
        )?;
        if !safe {
            return Ok(0);
        }
        // Keep one finished delivery as the age/safety anchor while a large
        // decision drains over several passes. With no delivery, the decision
        // itself carries the age and a newly pending row stops the next pass.
        let anchor: Option<i64> = tx
            .query_row(
                "SELECT rowid FROM routing_report_delivery WHERE decision_id=?1 LIMIT 1",
                [decision],
                |row| row.get(0),
            )
            .optional()?;
        let mut deleted = 0;
        if let Some(anchor) = anchor {
            deleted += tx.execute(
                "DELETE FROM routing_report_delivery WHERE rowid IN (
                    SELECT rowid FROM routing_report_delivery WHERE decision_id=?1 AND rowid!=?2 LIMIT ?3)",
                params![decision, anchor, budget as i64],
            )?;
        }
        deleted += tx.execute(
            "DELETE FROM routing_report_run WHERE rowid IN (
                SELECT rowid FROM routing_report_run WHERE decision_id=?1 LIMIT ?2)",
            params![decision, (budget - deleted) as i64],
        )?;
        if budget - deleted > usize::from(anchor.is_some()) {
            let empty: bool = tx.query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM routing_report_run WHERE decision_id=?1)
                    AND NOT EXISTS(SELECT 1 FROM routing_report_delivery WHERE decision_id=?1 AND rowid IS NOT ?2)",
                params![decision, anchor],
                |row| row.get(0),
            )?;
            if empty {
                if let Some(anchor) = anchor {
                    deleted += tx.execute(
                        "DELETE FROM routing_report_delivery WHERE rowid=?1",
                        [anchor],
                    )?;
                }
                deleted += tx.execute(
                    "DELETE FROM routing_report_decision WHERE decision_id=?1",
                    [decision],
                )?;
            }
        }
        Ok(deleted)
    }

    /// Reconcile the current decision/run pairs with the durable report bindings. A writer
    /// is needed only for a registered decision whose exact binding is missing, including
    /// when a run state survived a restart without its binding.
    pub fn routing_report_track_runs(
        &self,
        task: &str,
        pairs: &[(&str, &str)],
    ) -> Result<(), CoreStoreError> {
        if pairs.is_empty() {
            return Ok(());
        }
        let encoded =
            serde_json::to_string(pairs).map_err(|error| CoreStoreError::new(error.to_string()))?;
        let missing: Vec<u32> = self.with_read(|conn| {
            conn.prepare_cached(UNTRACKED_RUNS_SQL)?
                .query_map([encoded], |row| row.get(0))?
                .collect()
        })?;
        for index in missing {
            let (decision, run) = pairs[index as usize];
            self.routing_report_track_run(decision, run, task)?;
        }
        Ok(())
    }

    pub fn routing_report_track_run(
        &self,
        decision: &str,
        run: &str,
        task: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT INTO routing_report_run(decision_id,run_id,task_id)
            SELECT ?1,?2,?3 WHERE EXISTS(SELECT 1 FROM routing_report_decision WHERE decision_id=?1)
            ON CONFLICT(decision_id,run_id) DO NOTHING",
                params![decision, run, task],
            )
            .map(|_| ())
        })
    }

    pub fn routing_report_run_decision(
        &self,
        task: &str,
        run: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT decision_id FROM routing_report_run WHERE task_id=?1 AND run_id=?2",
                params![task, run],
                |r| r.get(0),
            )
            .optional()
        })
    }
    /// Newly admitted decisions get a durable delivery registration. Records
    /// without one keep their existing outcome-reporting calls even on a v1 connection.
    pub fn routing_report_register_decision(
        &self,
        decision: &str,
        project: Option<&str>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| c.execute("INSERT INTO routing_report_decision(decision_id,project_id,selected_at_ms) VALUES (?1,?2,?3) ON CONFLICT(decision_id) DO NOTHING", params![decision,project,now]).map(|_| ()))
    }

    pub fn routing_report_is_registered(&self, decision: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM routing_report_decision WHERE decision_id=?1)",
                [decision],
                |r| r.get(0),
            )
        })
    }

    pub fn routing_report_decision_project(
        &self,
        decision: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        if decision.is_empty() {
            return Ok(None);
        }
        self.with_read(|c| {
            c.prepare_cached("SELECT project_id FROM routing_report_decision WHERE decision_id=?1")?
                .query_row([decision], |row| row.get::<_, Option<String>>(0))
                .optional()
                .map(Option::flatten)
        })
    }

    /// `usage_expected` is true for every runner-named run. False is reserved for
    /// local records that do not name a runner run, never inferred from an ID prefix.
    pub fn routing_report_end(
        &self,
        decision: &str,
        run: &str,
        task: &str,
        end: &str,
        now: i64,
        wait_ms: i64,
        usage_expected: bool,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let changed = end_conn(&tx, decision, run, task, end, now, wait_ms, usage_expected)?;
            tx.commit()?;
            Ok(changed)
        })
    }

    pub fn routing_report_usage(
        &self,
        decision: &str,
        run: &str,
        task: &str,
        usage: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| usage_conn(c, decision, run, task, usage, now))
    }

    /// Bank the run identity and its routing counters together so recovery can
    /// find the same run after settlement or a restart. A continuation has its
    /// own send, distinct from the original send's observation and receipt.
    pub fn routing_report_observe_attempt_run(
        &self,
        attempt: &str,
        turn: (Option<&str>, &str),
        run: &str,
        provider_error: Option<&serde_json::Value>,
        usage: Option<(&str, &str)>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let (marker, send) = turn;
        let marker_path = marker.map(|marker| format!("$.{marker}"));
        let path = marker_path.as_ref().map_or_else(
            || "$.routingObservedRun".to_owned(),
            |marker| format!("{marker}.routingObservedRun"),
        );
        let observation = json!({"sendId":send,"runId":run,"provider":provider_error});
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let matched = tx.execute(
                "UPDATE llm_attempt SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),?3,json(?4))
                 WHERE attempt_id=?1 AND state IN ('sent','canceling')
                   AND ((?5 IS NULL AND send_id=?2) OR
                        (json_extract(registry_context_json,?5||'.sendId')=?2
                          AND json_extract(registry_context_json,?5||'.attemptId')=?1))",
                params![attempt,send,path,observation.to_string(),marker_path],
            )? == 1;
            if matched {
                if let Some((decision, usage)) = usage {
                    usage_conn(&tx, decision, run, attempt, usage, now)?;
                }
            }
            tx.commit()?;
            Ok(matched)
        })
    }

    pub fn routing_report_freezable(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<RoutingReportRun>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare(
                "SELECT decision_id,run_id,task_id,end_json,usage_json FROM routing_report_run
                WHERE freeze_at_ms IS NOT NULL AND freeze_at_ms<=?1
                ORDER BY freeze_at_ms,decision_id,run_id LIMIT ?2",
            )?
            .query_map(params![now, limit.min(256) as i64], |r| {
                Ok(RoutingReportRun {
                    decision_id: r.get(0)?,
                    run_id: r.get(1)?,
                    task_id: r.get(2)?,
                    end_json: r.get(3)?,
                    usage_json: r.get(4)?,
                })
            })?
            .collect()
        })
    }

    /// The first ended run supplies the decision's report without usage. A later
    /// run may freeze its own usage body without changing that first report.
    pub fn routing_report_frozen_outcome(
        &self,
        decision: &str,
        run: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| c.query_row("SELECT body_json FROM routing_report_delivery WHERE decision_id=?1 AND run_id=?2 AND report_kind='outcome'", params![decision,run], |r| r.get(0)).optional())
    }

    /// Quarantine only the facts that were decoded, leaving changed facts for a fresh read.
    pub fn routing_report_quarantine(
        &self,
        observed: &RoutingReportRun,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            c.execute("UPDATE routing_report_run SET quarantined=1,freeze_at_ms=NULL
                WHERE decision_id=?1 AND run_id=?2 AND end_json IS ?3 AND usage_json IS ?4 AND quarantined=0",
                params![observed.decision_id,observed.run_id,observed.end_json,observed.usage_json])
                .map(|count| count == 1)
        })
    }

    /// Compare the facts in the same transaction that freezes the body. If usage
    /// arrived meanwhile, leave the due marker intact for a fresh read.
    pub fn routing_report_freeze(
        &self,
        observed: &RoutingReportRun,
        kind: &str,
        body: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let matches: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM routing_report_run WHERE decision_id=?1 AND run_id=?2 AND end_json IS ?3 AND usage_json IS ?4)", params![observed.decision_id,observed.run_id,observed.end_json,observed.usage_json], |r| r.get(0))?;
            if !matches { return Ok(false); }
            let inserted = tx.execute("INSERT OR IGNORE INTO routing_report_delivery(decision_id,run_id,report_kind,body_json,state,next_attempt_ms,state_changed_at_ms)
                SELECT ?1,?2,?3,?4,'pending',?5,?5 WHERE ?3!='outcome' OR EXISTS(SELECT 1 FROM routing_report_decision WHERE decision_id=?1 AND first_ended_run=?2)", params![observed.decision_id,observed.run_id,kind,body,now])?;
            if inserted == 1 {
                if let Some(seq) = write_route_fact(&tx, observed, kind, body, now)? {
                    tx.execute("UPDATE routing_report_delivery SET bus_outbox_seq=?4 WHERE decision_id=?1 AND run_id=?2 AND report_kind=?3",
                        params![observed.decision_id,observed.run_id,kind,seq])?;
                }
            }
            tx.execute("UPDATE routing_report_run SET freeze_at_ms=NULL WHERE decision_id=?1 AND run_id=?2", params![observed.decision_id,observed.run_id])?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// Bounded indexed reads never take the store writer mutex.
    pub fn routing_report_due(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<RoutingReportDelivery>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare(DUE_SQL)?
                .query_map(
                    params![
                        now,
                        limit.min(256) as i64,
                        self.routing_reads_route_facts_from_stream(),
                        now.saturating_sub(60_000)
                    ],
                    |r| {
                        Ok(RoutingReportDelivery {
                            decision_id: r.get(0)?,
                            run_id: r.get(1)?,
                            report_kind: r.get(2)?,
                            body_json: r.get(3)?,
                            project_id: r.get(4)?,
                            attempts: r.get(5)?,
                        })
                    },
                )?
                .collect()
        })
    }

    /// Reserve one attempt before dispatch, so a crash or lost answer becomes
    /// eligible again at the next minute rather than losing the frozen body.
    pub fn routing_report_begin_attempt(
        &self,
        row: &RoutingReportDelivery,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let stream = self.routing_reads_route_facts_from_stream();
            // A report may have published while direct delivery was still enabled.
            // Settle it when the reader later advertises stream consumption.
            tx.execute("UPDATE routing_report_delivery SET state='delivered',state_changed_at_ms=?4
                WHERE decision_id=?1 AND run_id=?2 AND report_kind=?3 AND state='pending' AND ?5
                AND EXISTS (SELECT 1 FROM bus_outbox b WHERE b.outbox_seq=routing_report_delivery.bus_outbox_seq AND b.published_at IS NOT NULL)",
                params![row.decision_id,row.run_id,row.report_kind,now,stream])?;
            let count = tx.execute("UPDATE routing_report_delivery SET attempts=attempts+1,next_attempt_ms=?4
                WHERE decision_id=?1 AND run_id=?2 AND report_kind=?3 AND state='pending' AND next_attempt_ms<=?5
                AND (?6=0 OR bus_outbox_seq IS NULL OR NOT EXISTS (
                    SELECT 1 FROM bus_outbox b WHERE b.outbox_seq=routing_report_delivery.bus_outbox_seq
                    AND (b.published_at IS NOT NULL OR b.created_at>?7)))",
                params![row.decision_id,row.run_id,row.report_kind,now.saturating_add(60_000),now,stream,now.saturating_sub(60_000)])?;
            tx.commit()?;
            Ok(count==1)
        })
    }

    pub fn routing_report_finish(
        &self,
        row: &RoutingReportDelivery,
        terminal: Option<&str>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "UPDATE routing_report_delivery SET state=?4,terminal_code=?5,state_changed_at_ms=?6
            WHERE decision_id=?1 AND run_id=?2 AND report_kind=?3 AND state='pending'",
                params![
                    row.decision_id,
                    row.run_id,
                    row.report_kind,
                    if terminal.is_some() {
                        "terminal"
                    } else {
                        "delivered"
                    },
                    terminal,
                    now
                ],
            )
            .map(|_| ())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    fn open(scratch: &ScratchDir) -> AlfonsoCoreStore {
        open_migrated_for_tests(&dev_descriptor(
            "report-delivery",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap()
    }

    #[test]
    fn routing_run_tracking_delta_uses_decision_and_run_indexes() {
        let scratch = ScratchDir::new("route-tracking-query-plan");
        let store = open(&scratch);
        let plan = store
            .with_read(|conn| {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {UNTRACKED_RUNS_SQL}"))?
                    .query_map([r#"[["decision","run"]]"#], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
            .join("\n");
        assert!(
            plan.contains("sqlite_autoindex_routing_report_decision_1 (decision_id=?)"),
            "{plan}"
        );
        assert!(
            plan.contains("sqlite_autoindex_routing_report_run_1 (decision_id=? AND run_id=?)"),
            "{plan}"
        );
    }

    fn ended(store: &AlfonsoCoreStore, run: &str, at: i64) {
        store
            .routing_report_register_decision("D", Some("P"), 0)
            .unwrap();
        assert!(store
            .routing_report_end(
                "D",
                run,
                "task",
                r#"{"outcome":"completed"}"#,
                at,
                600_000,
                true
            )
            .unwrap());
    }

    fn frozen(store: &AlfonsoCoreStore, body: &str) -> RoutingReportRun {
        ended(store, "R1", 0);
        let run = store
            .routing_report_freezable(600_000, 1)
            .unwrap()
            .remove(0);
        store
            .routing_report_freeze(&run, "outcome", body, 600_000)
            .unwrap();
        run
    }

    fn route_rows(store: &AlfonsoCoreStore) -> Vec<OutboxRow> {
        store
            .with_read(|conn| {
                conn.prepare(
                    "SELECT msg_id FROM bus_outbox WHERE family='route_fact' ORDER BY outbox_seq",
                )?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
            .into_iter()
            .map(|id| store.bus_lookup(&id).unwrap().unwrap())
            .collect()
    }

    #[test]
    fn route_facts_follow_only_inserted_deliveries_and_use_jcs_key_hashes() {
        let scratch = ScratchDir::new("route-fact-insert");
        let store = open(&scratch);
        let run = frozen(&store, r#"{ "outcome":"completed", "decision_id":"D" }"#);
        store
            .routing_report_freeze(&run, "outcome", r#"{"replacement":true}"#, 600_001)
            .unwrap();
        ended(&store, "R2", 1);
        let mut second = run.clone();
        second.run_id = "R2".into();
        // Only the first ended run owns an outcome; a rejected insert emits nothing.
        store
            .routing_report_freeze(&second, "outcome", "{}", 600_001)
            .unwrap();
        for kind in ["usage", "backoff"] {
            store
                .routing_report_freeze(&run, kind, "{}", 600_002)
                .unwrap();
        }
        let rows = route_rows(&store);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].object_key, r#"["D","R1","outcome"]"#);
        assert_eq!(
            rows[0].msg_id,
            "route:8d562349071410f82fbc153cbc6ed0ea3d1f53421eef702e6f64e01405544fa3"
        );
        assert_eq!(
            rows[0].payload_json.as_deref(),
            Some(r#"{"op":"route.report","params":{"decision_id":"D","outcome":"completed"}}"#)
        );
        for row in &rows {
            assert_eq!(
                row.msg_id,
                format!("route:{:x}", Sha256::digest(row.object_key.as_bytes()))
            );
            let linked: i64 = store
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT COUNT(*) FROM routing_report_delivery WHERE bus_outbox_seq=?1",
                        [row.outbox_seq],
                        |r| r.get(0),
                    )
                })
                .unwrap();
            assert_eq!(linked, 1);
        }
        assert_ne!(rows[0].msg_id, rows[1].msg_id);
        assert_ne!(rows[1].msg_id, rows[2].msg_id);
    }

    #[test]
    fn route_fact_payload_cap_preserves_direct_only_reports() {
        for size in [4096, 4097, 5000] {
            let scratch = ScratchDir::new("route-fact-cap");
            let store = open(&scratch);
            let body = format!("{{\"padding\":\"{}\"}}", "x".repeat(size - 14));
            assert_eq!(body.len(), size);
            frozen(&store, &body);
            assert!(route_rows(&store).is_empty());
            for enabled in [false, true] {
                store.set_routing_reads_route_facts_from_stream(enabled);
                assert_eq!(store.routing_report_due(600_000, 1).unwrap().len(), 1);
            }
        }
        let scratch = ScratchDir::new("route-fact-cap-exact");
        let store = open(&scratch);
        let body = format!("{{\"padding\":\"{}\"}}", "x".repeat(4096 - 45));
        frozen(&store, &body);
        assert_eq!(
            route_rows(&store)[0].payload_json.as_ref().unwrap().len(),
            4096
        );
    }

    #[test]
    fn route_fact_stream_waits_sixty_seconds_and_attempt_rechecks_ack() {
        let scratch = ScratchDir::new("route-fact-stream");
        let store = open(&scratch);
        frozen(&store, "{}");
        let stale = store.routing_report_due(600_000, 1).unwrap().remove(0);
        store.set_routing_reads_route_facts_from_stream(true);
        assert!(store.routing_report_due(659_999, 1).unwrap().is_empty());
        assert!(!store.routing_report_begin_attempt(&stale, 659_999).unwrap());
        assert_eq!(store.routing_report_due(660_000, 1).unwrap().len(), 1);
        let row = route_rows(&store).remove(0);
        store
            .bus_address(
                row.outbox_seq,
                "ck.box_test.event.prefrontal-core.route_fact.v1",
            )
            .unwrap();
        store.bus_stamp(row.outbox_seq, 7, 660_000).unwrap();
        assert!(!store.routing_report_begin_attempt(&stale, 660_000).unwrap());
        assert!(store.routing_report_due(i64::MAX, 1).unwrap().is_empty());
        let state: (String, i64) = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT state,state_changed_at_ms FROM routing_report_delivery",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
            })
            .unwrap();
        assert_eq!(state, ("delivered".into(), 660_000));
        assert_eq!(
            store.bus_lookup(&row.msg_id).unwrap().unwrap().published_at,
            Some(660_000)
        );
    }

    #[test]
    fn route_fact_ack_without_capability_leaves_direct_delivery_due() {
        let scratch = ScratchDir::new("route-fact-compat");
        let store = open(&scratch);
        frozen(&store, "{}");
        let row = route_rows(&store).remove(0);
        store
            .bus_address(
                row.outbox_seq,
                "ck.box_test.event.prefrontal-core.route_fact.v1",
            )
            .unwrap();
        store.bus_stamp(row.outbox_seq, 7, 600_001).unwrap();
        let due = store.routing_report_due(600_001, 1).unwrap().remove(0);
        assert!(store.routing_report_begin_attempt(&due, 600_001).unwrap());
        store.set_routing_reads_route_facts_from_stream(true);
        assert!(!store.routing_report_begin_attempt(&due, 660_001).unwrap());
        assert!(store.routing_report_due(i64::MAX, 1).unwrap().is_empty());
        drop(store);
        assert!(!open(&scratch).routing_reads_route_facts_from_stream());
    }

    #[test]
    fn route_fact_pruned_bus_receipt_keeps_the_direct_fallback() {
        let scratch = ScratchDir::new("route-fact-pruned-receipt");
        let store = open(&scratch);
        frozen(&store, "{}");
        let row = route_rows(&store).remove(0);
        store
            .bus_address(
                row.outbox_seq,
                "ck.box_test.event.prefrontal-core.route_fact.v1",
            )
            .unwrap();
        store.bus_stamp(row.outbox_seq, 7, 600_001).unwrap();
        let now = 600_002 + crate::bus_outbox::OUTBOX_RETENTION_MS;
        store.bus_prune(now).unwrap();
        assert!(store.bus_lookup(&row.msg_id).unwrap().is_none());
        store.set_routing_reads_route_facts_from_stream(true);
        let due = store.routing_report_due(now, 1).unwrap().remove(0);
        assert!(store.routing_report_begin_attempt(&due, now).unwrap());
    }

    #[test]
    fn route_fact_enqueue_and_ack_failures_roll_back_both_sides() {
        let scratch = ScratchDir::new("route-fact-atomic");
        let store = open(&scratch);
        store.with_conn(|conn| conn.execute_batch("CREATE TRIGGER reject_route_fact BEFORE INSERT ON bus_outbox WHEN NEW.family='route_fact' BEGIN SELECT RAISE(ABORT,'reject'); END;")).unwrap();
        ended(&store, "R1", 0);
        let run = store
            .routing_report_freezable(600_000, 1)
            .unwrap()
            .remove(0);
        assert!(store
            .routing_report_freeze(&run, "outcome", "{}", 600_000)
            .is_err());
        assert!(store.routing_report_due(i64::MAX, 1).unwrap().is_empty());
        assert_eq!(store.routing_report_freezable(600_000, 1).unwrap().len(), 1);
        store
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER reject_route_fact"))
            .unwrap();
        store
            .routing_report_freeze(&run, "outcome", "{}", 600_000)
            .unwrap();
        store.set_routing_reads_route_facts_from_stream(true);
        store.with_conn(|conn| conn.execute_batch("CREATE TRIGGER reject_route_ack BEFORE UPDATE OF state ON routing_report_delivery BEGIN SELECT RAISE(ABORT,'reject'); END;")).unwrap();
        let row = route_rows(&store).remove(0);
        store
            .bus_address(
                row.outbox_seq,
                "ck.box_test.event.prefrontal-core.route_fact.v1",
            )
            .unwrap();
        assert!(store
            .bus_stamp(row.outbox_seq, 7, 600_001)
            .unwrap_err()
            .to_string()
            .contains("reject"));
        assert_eq!(
            store.bus_lookup(&row.msg_id).unwrap().unwrap().published_at,
            None
        );
        store
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER reject_route_ack"))
            .unwrap();
        store.bus_stamp(row.outbox_seq, 7, 600_001).unwrap();
        assert!(store.routing_report_due(i64::MAX, 1).unwrap().is_empty());
    }

    #[test]
    fn first_ended_run_owns_the_outcome_even_if_its_usage_was_reported_first() {
        let scratch = ScratchDir::new("routing-report-first-end");
        let store = open(&scratch);
        ended(&store, "R1", 1_000);
        store
            .routing_report_usage("D", "R1", "task", "usage", 1_001)
            .unwrap();
        let run = store
            .routing_report_freezable(1_001, 128)
            .unwrap()
            .remove(0);
        assert!(store
            .routing_report_freeze(&run, "usage", "first usage body", 1_001)
            .unwrap());
        ended(&store, "R2", 2_000);
        assert!(store
            .routing_report_freezable(602_000, 128)
            .unwrap()
            .is_empty());
        let rows = store.routing_report_due(i64::MAX, 128).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body_json, "first usage body");
        assert_eq!(rows[0].run_id, "R1");
    }

    #[test]
    fn facts_racing_freeze_leave_the_new_usage_due_and_bodies_are_immutable() {
        let scratch = ScratchDir::new("routing-report-freeze-race");
        let store = open(&scratch);
        ended(&store, "R1", 1_000);
        let stale = store
            .routing_report_freezable(601_000, 128)
            .unwrap()
            .remove(0);
        store
            .routing_report_usage("D", "R1", "task", "usage", 601_001)
            .unwrap();
        assert!(!store
            .routing_report_freeze(&stale, "outcome", "stale body", 601_002)
            .unwrap());
        let fresh = store
            .routing_report_freezable(601_002, 128)
            .unwrap()
            .remove(0);
        assert_eq!(fresh.usage_json.as_deref(), Some("usage"));
        assert!(store
            .routing_report_freeze(&fresh, "usage", "immutable body", 601_002)
            .unwrap());
        assert!(store
            .routing_report_freeze(&fresh, "usage", "replacement body", 601_002)
            .unwrap());
        assert_eq!(
            store.routing_report_due(601_002, 128).unwrap()[0].body_json,
            "immutable body"
        );
    }

    #[test]
    fn attempts_and_terminal_receipts_survive_reopen_without_a_task() {
        let scratch = ScratchDir::new("routing-report-restart");
        let store = open(&scratch);
        ended(&store, "R1", 1_000);
        let run = store
            .routing_report_freezable(601_000, 128)
            .unwrap()
            .remove(0);
        store
            .routing_report_freeze(&run, "outcome", "frozen", 601_000)
            .unwrap();
        let row = store.routing_report_due(601_000, 128).unwrap().remove(0);
        assert!(store.routing_report_begin_attempt(&row, 601_000).unwrap());
        assert!(!store.routing_report_begin_attempt(&row, 601_000).unwrap());
        drop(store);
        let store = open(&scratch);
        assert!(store.routing_report_due(660_999, 128).unwrap().is_empty());
        let row = store.routing_report_due(661_000, 128).unwrap().remove(0);
        assert_eq!(row.attempts, 1);
        assert_eq!(row.project_id.as_deref(), Some("P"));
        store
            .routing_report_finish(&row, Some("unknown_decision"), 661_000)
            .unwrap();
        drop(store);
        let store = open(&scratch);
        assert!(store.routing_report_due(i64::MAX, 128).unwrap().is_empty());
    }

    #[test]
    fn a_second_usageless_run_does_not_remain_in_the_due_index() {
        let scratch = ScratchDir::new("report-second-usageless-index");
        let store = open(&scratch);
        store
            .routing_report_register_decision("D", None, 0)
            .unwrap();
        ended(&store, "R1", 1_000);
        ended(&store, "R2", 2_000);
        let due:Option<i64>=store.with_read(|conn|conn.query_row("SELECT freeze_at_ms FROM routing_report_run WHERE decision_id='D' AND run_id='R2'",[],|row|row.get(0))).unwrap();
        assert_eq!(due, None);
        store
            .routing_report_usage(
                "D",
                "R2",
                "task",
                r#"{"run_id":"R2","output_tokens":1}"#,
                3_000,
            )
            .unwrap();
        let due:Option<i64>=store.with_read(|conn|conn.query_row("SELECT freeze_at_ms FROM routing_report_run WHERE decision_id='D' AND run_id='R2'",[],|row|row.get(0))).unwrap();
        assert_eq!(due, Some(3_000));
    }

    #[test]
    fn due_query_is_indexed_and_uses_a_read_connection() {
        let scratch = ScratchDir::new("routing-report-read-query");
        let store = std::sync::Arc::new(open(&scratch));
        let details: Vec<String> = store
            .with_read(|c| {
                c.prepare(&format!("EXPLAIN QUERY PLAN {DUE_SQL}"))?
                    .query_map(params![1, 128, true, -59_999], |r| r.get(3))?
                    .collect()
            })
            .unwrap();
        assert!(
            details
                .iter()
                .any(|line| line.contains("routing_report_delivery_due")),
            "{details:?}"
        );
        let (send, receive) = std::sync::mpsc::channel();
        let other = store.clone();
        let mut thread = None;
        let answer = store
            .with_conn(|_| {
                thread = Some(std::thread::spawn(move || {
                    send.send(other.routing_report_due(1, 128)).unwrap();
                }));
                Ok(receive.recv_timeout(std::time::Duration::from_secs(2)))
            })
            .unwrap();
        thread.unwrap().join().unwrap();
        assert!(answer
            .expect("due read waited for the writer mutex")
            .is_ok());
    }
}

#[cfg(test)]
mod retention_tests {
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    fn open(scratch: &ScratchDir) -> AlfonsoCoreStore {
        open_migrated_for_tests(&dev_descriptor(
            "report-retention",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap()
    }
    fn freeze(
        store: &AlfonsoCoreStore,
        decision: &str,
        run: &str,
        has_usage: bool,
        usage_expected: bool,
        at: i64,
    ) -> RoutingReportDelivery {
        store
            .routing_report_register_decision(decision, None, 0)
            .unwrap();
        store
            .routing_report_end(decision, run, "task", "end", at, 0, usage_expected)
            .unwrap();
        if has_usage {
            store
                .routing_report_usage(decision, run, "task", "usage", at)
                .unwrap();
        }
        let observed = store
            .routing_report_freezable(at, 256)
            .unwrap()
            .into_iter()
            .find(|row| row.decision_id == decision && row.run_id == run)
            .unwrap();
        store
            .routing_report_freeze(
                &observed,
                if has_usage { "usage" } else { "outcome" },
                "immutable",
                at,
            )
            .unwrap();
        store
            .routing_report_due(at, 256)
            .unwrap()
            .into_iter()
            .find(|row| row.decision_id == decision && row.run_id == run)
            .unwrap()
    }
    fn counts(store: &AlfonsoCoreStore) -> [usize; 3] {
        store
            .with_read(|conn| {
                Ok([
                    conn.query_row("SELECT COUNT(*) FROM routing_report_decision", [], |row| {
                        crate::sql_int::get(row, 0)
                    })?,
                    conn.query_row("SELECT COUNT(*) FROM routing_report_run", [], |row| {
                        crate::sql_int::get(row, 0)
                    })?,
                    conn.query_row("SELECT COUNT(*) FROM routing_report_delivery", [], |row| {
                        crate::sql_int::get(row, 0)
                    })?,
                ])
            })
            .unwrap()
    }

    #[test]
    fn old_delivered_and_terminal_decisions_are_deleted_with_their_runs() {
        let scratch = ScratchDir::new("report-retention-finished");
        let store = open(&scratch);
        for (decision, terminal) in [("delivered", None), ("terminal", Some("unknown_decision"))] {
            for run in ["R1", "R2"] {
                let row = freeze(&store, decision, run, true, true, 100);
                store.routing_report_finish(&row, terminal, 1_000).unwrap();
            }
        }
        assert_eq!(counts(&store), [2, 4, 4]);
        assert_eq!(
            store
                .routing_report_prune(1_000 + REPORT_RETENTION_MS + 1)
                .unwrap(),
            10
        );
        assert_eq!(counts(&store), [0, 0, 0]);
    }

    #[test]
    fn pending_and_recent_decisions_stay_and_the_newest_receipt_sets_the_age() {
        let scratch = ScratchDir::new("report-retention-protected");
        let store = open(&scratch);
        freeze(&store, "pending", "R", true, true, 100);
        let first = freeze(&store, "recent", "R1", true, true, 100);
        store.routing_report_finish(&first, None, 1_000).unwrap();
        let second = freeze(&store, "recent", "R2", true, true, 100);
        store
            .routing_report_finish(&second, Some("invalid_request"), 2_000)
            .unwrap();
        // A duplicate finish must not refresh the original disposition timestamp.
        store.routing_report_finish(&second, None, 99_000).unwrap();
        assert_eq!(
            store
                .routing_report_prune(2_000 + REPORT_RETENTION_MS)
                .unwrap(),
            0
        );
        assert_eq!(counts(&store), [2, 3, 3]);
        assert_eq!(
            store
                .routing_report_prune(2_001 + REPORT_RETENTION_MS)
                .unwrap(),
            5
        );
        assert_eq!(counts(&store), [1, 1, 1]);
    }

    #[test]
    fn missing_expected_usage_stops_holding_aged_decisions_at_the_run_deadline() {
        let scratch = ScratchDir::new("report-retention-missing-usage");
        let store = open(&scratch);
        let expired = freeze(&store, "expired", "R", false, true, 100);
        store.routing_report_finish(&expired, None, 1_000).unwrap();
        let recent = freeze(&store, "recent", "R1", false, false, 100);
        store.routing_report_finish(&recent, None, 1_000).unwrap();
        // A later run under the same decision can still expect usage even though
        // the first run's delivery is already old enough to prune.
        store
            .routing_report_end("recent", "R2", "task", "end", 2_001, 0, true)
            .unwrap();
        assert!(store
            .routing_report_freezable(2_001, 256)
            .unwrap()
            .is_empty());

        let now = 2_000 + REPORT_RETENTION_MS;
        assert_eq!(store.routing_report_prune(now).unwrap(), 3);
        assert!(!store.routing_report_is_registered("expired").unwrap());
        assert!(store.routing_report_is_registered("recent").unwrap());
        assert_eq!(counts(&store), [1, 2, 1]);

        assert_eq!(store.routing_report_prune(now + 1).unwrap(), 4);
        assert_eq!(counts(&store), [0, 0, 0]);
    }

    #[test]
    fn only_a_long_finalized_worker_can_release_an_unended_run_without_counters() {
        let scratch = ScratchDir::new("report-retention-finalized-worker");
        let store = open(&scratch);
        for (decision, finalized, has_usage) in [
            ("old-finalized", Some(1_000), false),
            ("recently-finalized", Some(2_001), false),
            ("worker-with-counters", Some(1_000), true),
            ("unfinalized-worker", None, false),
            ("missing-worker", None, false),
            ("missing-attempt-with-counters", None, true),
        ] {
            let receipt = freeze(&store, decision, "earlier-run", false, false, 100);
            store.routing_report_finish(&receipt, None, 1_000).unwrap();
            if !decision.starts_with("missing-") {
                store.with_conn(|conn| {
                    conn.execute("INSERT INTO manager_task(background_task_id,substrate,status_snapshot,time_created,time_updated,finalized_at)
                        VALUES (?1,'broca','completed',100,100,?2)", params![decision, finalized])?;
                    Ok(())
                }).unwrap();
            }
            store
                .routing_report_track_run(decision, "later-run", decision)
                .unwrap();
            if has_usage {
                store
                    .routing_report_usage(
                        decision,
                        "later-run",
                        decision,
                        "recorded counters",
                        1_000,
                    )
                    .unwrap();
            }
        }

        let now = 2_000 + REPORT_RETENTION_MS;
        assert_eq!(
            store.routing_report_prune_candidates(2_000).unwrap(),
            ["old-finalized"]
        );
        assert_eq!(store.routing_report_prune(now).unwrap(), 4);
        assert_eq!(
            store.routing_report_prune_candidates(2_001).unwrap(),
            ["recently-finalized"]
        );
        assert_eq!(store.routing_report_prune(now + 1).unwrap(), 4);
        assert_eq!(counts(&store), [4, 8, 4]);
    }

    #[test]
    fn old_unended_consult_counters_prune_only_for_settled_or_deleted_attempts() {
        let scratch = ScratchDir::new("report-retention-consult-counters");
        let store = open(&scratch);
        for (consult, state) in [
            ("ct_deleted", None),
            ("ct_settled", Some("superseded")),
            ("ct_live", Some("sent")),
        ] {
            let attempt = format!("{consult}-gather-a1");
            if let Some(state) = state {
                store.with_conn(|conn| {
                    conn.execute(
                        "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,
                            resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
                         VALUES (?1,'verdict','test','/fixture','{}','{}','gather',1,1,'/fixture','fixture-project',0)",
                        [consult],
                    )?;
                    conn.execute(
                        "INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
                            phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
                         VALUES (?1,?2,'verdict','gather',-1,'',1,0,'digest',?1,?1,?3,1,1)",
                        params![attempt, consult, state],
                    )?;
                    Ok(())
                }).unwrap();
            }
            let delivered = freeze(&store, consult, "receipt-run", false, false, 100);
            store
                .routing_report_finish(&delivered, None, 1_000)
                .unwrap();
            store
                .routing_report_usage(consult, "observed-run", &attempt, "counters", 1_000)
                .unwrap();
        }

        let cutoff_edge = 1_000 + REPORT_RETENTION_MS;
        assert_eq!(store.routing_report_prune(cutoff_edge).unwrap(), 0);
        assert_eq!(store.routing_report_prune(cutoff_edge + 1).unwrap(), 8);
        assert!(!store.routing_report_is_registered("ct_deleted").unwrap());
        assert!(!store.routing_report_is_registered("ct_settled").unwrap());
        assert!(store.routing_report_is_registered("ct_live").unwrap());
        assert_eq!(counts(&store), [1, 2, 1]);
        assert!(store.routing_report_due(i64::MAX, 256).unwrap().is_empty());
    }

    #[test]
    fn received_late_usage_is_kept_until_its_body_is_frozen_and_finished() {
        let scratch = ScratchDir::new("report-retention-late-usage");
        let store = open(&scratch);
        let outcome = freeze(&store, "D", "unstarted:opaque-run-id", false, true, 100);
        store.routing_report_finish(&outcome, None, 1_000).unwrap();
        let late = 1_000 + 365 * 24 * 60 * 60 * 1_000;
        let cutoff = late - REPORT_RETENTION_MS;
        let candidates = store.routing_report_prune_candidates(cutoff).unwrap();
        assert_eq!(candidates, ["D"]);
        store
            .routing_report_usage("D", "unstarted:opaque-run-id", "task", "late usage", late)
            .unwrap();
        assert_eq!(
            store
                .routing_report_prune_selected(&candidates, cutoff)
                .unwrap(),
            0,
            "the writer must recheck for usage received after candidate selection"
        );
        let run = store.routing_report_freezable(late, 256).unwrap().remove(0);
        store
            .routing_report_freeze(&run, "usage", "late immutable body", late)
            .unwrap();
        let row = store.routing_report_due(late, 256).unwrap().remove(0);
        assert_eq!(
            store.routing_report_prune(late).unwrap(),
            0,
            "pending late usage must remain protected"
        );
        store.routing_report_finish(&row, None, late).unwrap();
        assert_eq!(
            store
                .routing_report_prune(late + REPORT_RETENTION_MS)
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .routing_report_prune(late + REPORT_RETENTION_MS + 1)
                .unwrap(),
            4
        );
        assert_eq!(counts(&store), [0, 0, 0]);
    }

    #[test]
    fn a_confirmed_no_run_report_can_expire_without_inventing_a_usage_deadline() {
        let scratch = ScratchDir::new("report-retention-no-run");
        let store = open(&scratch);
        let row = freeze(&store, "D", "opaque-local-id", false, false, 100);
        store.routing_report_finish(&row, None, 1_000).unwrap();
        assert_eq!(
            store
                .routing_report_prune(1_000 + REPORT_RETENTION_MS + 1)
                .unwrap(),
            3
        );
        assert_eq!(counts(&store), [0, 0, 0]);
    }

    #[test]
    fn an_unended_known_run_protects_the_decision_and_writer_rechecks_stale_candidates() {
        let scratch = ScratchDir::new("report-retention-candidate-race");
        let store = open(&scratch);
        let row = freeze(&store, "D", "R1", true, true, 100);
        store.routing_report_finish(&row, None, 1_000).unwrap();
        let now = 1_000 + REPORT_RETENTION_MS + 1;
        let candidates = store
            .routing_report_prune_candidates(now - REPORT_RETENTION_MS)
            .unwrap();
        assert_eq!(candidates, ["D"]);
        store.routing_report_track_run("D", "R2", "task").unwrap();
        assert_eq!(
            store
                .routing_report_prune_selected(&candidates, now - REPORT_RETENTION_MS)
                .unwrap(),
            0
        );
        assert_eq!(store.routing_report_prune(now).unwrap(), 0);
        assert_eq!(counts(&store), [1, 2, 1]);
    }

    #[test]
    fn prune_commits_small_decisions_in_bounded_batches() {
        use std::sync::{atomic::AtomicUsize, Arc};

        let scratch = ScratchDir::new("report-retention-commits");
        let store = open(&scratch);
        let decisions = REPORT_PRUNE_WRITE_BATCH + 3;
        for index in 0..decisions {
            store
                .routing_report_register_decision(&format!("D{index}"), None, 0)
                .unwrap();
        }
        let commits = Arc::new(AtomicUsize::new(0));
        store
            .with_conn_mut(|conn| {
                // This store is private to the test, so we can replace its commit
                // hook to count actual SQLite commits.
                let commits = Arc::clone(&commits);
                conn.commit_hook(Some(move || {
                    commits.fetch_add(1, Ordering::Relaxed);
                    false
                }))
            })
            .unwrap();

        assert_eq!(
            store.routing_report_prune(REPORT_RETENTION_MS + 1).unwrap(),
            decisions
        );
        assert_eq!(counts(&store), [0, 0, 0]);
        assert_eq!(commits.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn one_pass_never_deletes_more_than_the_physical_row_bound_and_large_decisions_drain() {
        let scratch = ScratchDir::new("report-retention-bound");
        let store = open(&scratch);
        for index in 0..REPORT_PRUNE_WRITE_BATCH {
            let row = freeze(&store, &format!("small-{index}"), "R", true, true, 100);
            store.routing_report_finish(&row, None, 999).unwrap();
        }
        for index in 0..130 {
            let row = freeze(&store, "large", &format!("R{index}"), true, true, 100);
            store.routing_report_finish(&row, None, 1_000).unwrap();
        }
        let now = 1_000 + REPORT_RETENTION_MS + 1;
        let before = counts(&store).into_iter().sum::<usize>();
        assert_eq!(before, 261 + 3 * REPORT_PRUNE_WRITE_BATCH);
        let first = store.routing_report_prune(now).unwrap();
        assert_eq!(first, REPORT_PRUNE_ROW_LIMIT);
        assert_eq!(before - counts(&store).into_iter().sum::<usize>(), first);
        assert_eq!(store.routing_report_prune(now).unwrap(), before - first);
        assert_eq!(counts(&store), [0, 0, 0]);
    }

    #[test]
    fn candidate_query_is_indexed_and_does_not_wait_for_the_writer_mutex() {
        let scratch = ScratchDir::new("report-retention-read-pool");
        let store = std::sync::Arc::new(open(&scratch));
        let row = freeze(&store, "D", "R", true, true, 100);
        store.routing_report_finish(&row, None, 1_000).unwrap();
        let cutoff = 1_001;
        let plan: Vec<String> = store
            .with_read(|conn| {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {}", prune_candidates_sql()))?
                    .query_map(
                        rusqlite::named_params! {":cutoff":cutoff,":limit":256},
                        |row| row.get(3),
                    )?
                    .collect()
            })
            .unwrap();
        assert!(
            plan.iter()
                .any(|line| line.contains("routing_report_delivery_finished")),
            "{plan:?}"
        );
        let (send, receive) = std::sync::mpsc::channel();
        let other = store.clone();
        let mut thread = None;
        let answer = store
            .with_conn(|_| {
                thread = Some(std::thread::spawn(move || {
                    send.send(other.routing_report_prune_candidates(cutoff))
                        .unwrap()
                }));
                Ok(receive.recv_timeout(std::time::Duration::from_secs(2)))
            })
            .unwrap();
        thread.unwrap().join().unwrap();
        assert_eq!(
            answer
                .expect("candidate read waited for the writer mutex")
                .unwrap(),
            ["D"]
        );
    }

    #[test]
    fn prune_removes_old_decisions_without_deliveries_and_their_banked_runs() {
        let scratch = ScratchDir::new("report-retention-undelivered");
        let store = open(&scratch);
        // A launch registered its decision, then never started a run.
        store
            .routing_report_register_decision("never-ran", None, 0)
            .unwrap();
        // A consult attempt banked counters and was deleted without an end.
        store
            .routing_report_register_decision("usage-only", None, 0)
            .unwrap();
        store
            .routing_report_usage("usage-only", "R1", "ct_gone", "usage", 10)
            .unwrap();
        // The cutoff is exclusive even when there is no delivery timestamp.
        assert_eq!(store.routing_report_prune(REPORT_RETENTION_MS).unwrap(), 0);
        assert_eq!(counts(&store), [2, 1, 0]);
        assert_eq!(
            store.routing_report_prune(REPORT_RETENTION_MS + 1).unwrap(),
            3
        );
        assert_eq!(counts(&store), [0, 0, 0]);
    }

    #[test]
    fn deliveryless_prune_rechecks_runs_and_deliveries_added_after_selection() {
        let scratch = ScratchDir::new("report-retention-undelivered-race");
        let store = open(&scratch);
        let cutoff = 1_000;
        for decision in ["active-run", "pending", "recent", "unchanged"] {
            store
                .routing_report_register_decision(decision, None, 0)
                .unwrap();
        }
        let candidates = store.routing_report_prune_candidates(cutoff).unwrap();
        assert_eq!(candidates.len(), 4);

        store.with_conn(|conn| {
            conn.execute("INSERT INTO manager_task(background_task_id,substrate,status_snapshot,time_created,time_updated)
                VALUES ('task','broca','running',1,1)", [])?;
            Ok(())
        }).unwrap();
        store
            .routing_report_track_run("active-run", "R", "task")
            .unwrap();
        freeze(&store, "pending", "R", true, true, 100);
        let recent = freeze(&store, "recent", "R", true, true, 100);
        store.routing_report_finish(&recent, None, cutoff).unwrap();

        assert_eq!(
            store
                .routing_report_prune_selected(&candidates, cutoff)
                .unwrap(),
            1
        );
        for decision in ["active-run", "pending", "recent"] {
            assert!(
                store.routing_report_is_registered(decision).unwrap(),
                "{decision}"
            );
        }
        assert_eq!(
            store
                .routing_report_prune(cutoff + REPORT_RETENTION_MS)
                .unwrap(),
            0
        );
        assert_eq!(counts(&store), [3, 3, 2]);
    }

    #[test]
    fn deliveryless_decisions_drain_within_the_same_physical_row_budget() {
        let scratch = ScratchDir::new("report-retention-undelivered-bound");
        let store = open(&scratch);
        store
            .routing_report_register_decision("D", None, 0)
            .unwrap();
        for index in 0..=REPORT_PRUNE_ROW_LIMIT {
            store
                .routing_report_usage("D", &format!("R{index}"), "ct_gone", "usage", 10)
                .unwrap();
        }
        let now = REPORT_RETENTION_MS + 1;
        assert_eq!(
            store.routing_report_prune(now).unwrap(),
            REPORT_PRUNE_ROW_LIMIT
        );
        assert_eq!(counts(&store), [1, 1, 0]);
        assert_eq!(store.routing_report_prune(now).unwrap(), 2);
        assert_eq!(counts(&store), [0, 0, 0]);
    }
}
