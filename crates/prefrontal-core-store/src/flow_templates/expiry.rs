//! Read-side lifecycle repair planning and bounded writes for template expiry.

use super::{read_row, AlfonsoCoreStore, CoreStoreError, InstanceRecord, Value, RECONCILE_CHUNK};
use crate::rooms::flow_wait;
use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};

struct Notice {
    template: String,
    agent: String,
    version: i64,
    text: String,
    attention: Attention,
}

impl Notice {
    /// `fired`: something from this flow has reached the agent before.
    fn new(record: InstanceRecord, fired: bool) -> Self {
        let lost_reminder = record.fire_is_due && !fired;
        let template: String = record
            .template
            .chars()
            .filter(|c| !c.is_control())
            .take(64)
            .collect();
        let value = record
            .params
            .as_ref()
            .map(Value::to_string)
            .unwrap_or(record.template);
        let summary: String = value
            .chars()
            .filter(|c| !c.is_control())
            .take(240)
            .collect();
        let text = if lost_reminder {
            format!(
                "Your reminder ({template}) was never delivered: {summary}. Its time and its end \
                 both passed while this computer was asleep or off. If what it was for still \
                 matters, do it now or tell the user."
            )
        } else if fired {
            format!(
                "Your {template} watch has reached its end. Start it again if it's still wanted: \
                 {summary}"
            )
        } else {
            format!("Your {template} watch expired without firing: {summary}")
        };
        Self {
            template,
            agent: record.agent_id,
            version: record.version,
            text,
            // Nobody else notices that a reminder is missing.
            attention: if lost_reminder {
                Attention::Wake
            } else {
                Attention::Ride
            },
        }
    }

    fn file(self, tx: &Transaction<'_>, flow: &str, seq: i64, now: i64) -> rusqlite::Result<usize> {
        // Keep the flag and its inbox notice in the same commit, and recheck
        // agent liveness because the agent can terminate after the read plan.
        let filed = tx
            .prepare_cached(
                "UPDATE flow_template_instance SET expiry_notified=1,expiry_notice_seq=seq
            WHERE flow_id=?1 AND seq=?2 AND state='expired' AND expires_at IS NOT NULL AND expiry_notified=0
              AND EXISTS(SELECT 1 FROM agent WHERE agent_id=?3 AND terminal_reason IS NULL)",
            )?
            .execute(params![flow, seq, self.agent])?;
        if filed != 0 {
            crate::inbox::adopt_e::insert_flow_template_expiry_conn(
                tx,
                &self.agent,
                flow,
                &self.template,
                self.version,
                seq,
                self.text,
                self.attention,
                now,
            )?;
        }
        Ok(filed)
    }
}

enum EndMarker {
    Add,
    Remove,
    Unchanged,
}

struct Repair {
    flow: String,
    seq: i64,
    due: bool,
    marker: EndMarker,
    notice: Option<Notice>,
}

macro_rules! candidates {
    ($index:literal, $filter:literal) => {
        concat!("SELECT flow_id,template,version,agent_id,expires_at,seq,state,expiry_notified,
       params_json,next_fire_at_ms,fire_is_due,due,ended,marked,notice,
       EXISTS(SELECT 1 FROM flow_delivery_evidence e WHERE e.agent=agent_id AND e.flow=flow_id)
    FROM (
       SELECT t.*, t.rowid AS retained_order,
        t.state='live' AND t.expires_at IS NOT NULL AND t.expires_at<=?1 AS due,
       t.state IN ('ended','expired') AS ended,
        t.end_marked AS marked,
        t.expiry_notified=0 AND t.expires_at IS NOT NULL
          AND (t.state='expired' OR (t.state='live' AND t.expires_at<=?1))
         AND EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=t.agent_id AND a.terminal_reason IS NULL) AS notice
       FROM flow_template_instance t ", $index, "
      WHERE ", $filter, ") WHERE due OR ended IS NOT marked OR notice ORDER BY retained_order")
    };
}

const EXPIRY_CANDIDATES: &str = candidates!(
    "INDEXED BY flow_template_expiry_candidates",
    "t.expiry_repair_at_ms<=?1"
);

impl Repair {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        let due: bool = row.get(11)?;
        let ended: bool = row.get(12)?;
        let marked: bool = row.get(13)?;
        Ok(Self {
            flow: row.get(0)?,
            seq: row.get(5)?,
            due,
            marker: match (due || ended, marked) {
                (true, false) => EndMarker::Add,
                (false, true) => EndMarker::Remove,
                _ => EndMarker::Unchanged,
            },
            notice: if row.get(14)? {
                Some(Notice::new(read_row(row)?.record, row.get(15)?))
            } else {
                None
            },
        })
    }

    fn write(self, tx: &Transaction<'_>, now: i64) -> rusqlite::Result<usize> {
        if self.due {
            tx.prepare_cached(
                "UPDATE flow_template_instance SET state='expired'
                WHERE flow_id=?1 AND seq=?2 AND state='live' AND expires_at<=?3",
            )?
            .execute(params![self.flow, self.seq, now])?;
        }
        match self.marker {
            EndMarker::Add => {
                tx.prepare_cached("INSERT INTO flow_wait_end(flow_id,ended_at_ms)
                    SELECT flow_id,?3 FROM flow_template_instance WHERE flow_id=?1 AND seq=?2 AND state IN ('ended','expired')
                    ON CONFLICT(flow_id) DO NOTHING")?.execute(params![self.flow,self.seq,now])?;
            }
            EndMarker::Remove => {
                tx.prepare_cached("DELETE FROM flow_wait_end WHERE flow_id=?1 AND EXISTS(
                    SELECT 1 FROM flow_template_instance WHERE flow_id=?1 AND seq=?2 AND state='live')")?
                    .execute(params![self.flow,self.seq])?;
            }
            EndMarker::Unchanged => {}
        }
        self.notice
            .map_or(Ok(0), |notice| notice.file(tx, &self.flow, self.seq, now))
    }
}

/// An explicit expiry must file its notice before a later buffered extension
/// can replace that sequence. Read only the changed flow after its update.
pub(super) fn repair_event(tx: &Transaction<'_>, flow: &str, now: i64) -> rusqlite::Result<()> {
    let repair = tx
        .prepare_cached(candidates!("", "t.flow_id=?2"))?
        .query_row(params![now, flow], Repair::read)
        .optional()?;
    if let Some(repair) = repair {
        repair.write(tx, now)?;
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// The caller holds the template lifecycle gate. Other writers can still
    /// resolve a board wait while the plan is in flight, so each item is checked
    /// again before it is changed.
    pub(super) fn repair_template_expiry(&self, now: i64) -> Result<usize, CoreStoreError> {
        let (repairs, waits) = self.with_read(|conn: &Connection| {
            let repairs = conn
                .prepare_cached(EXPIRY_CANDIDATES)?
                .query_map([now], Repair::read)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let waits = flow_wait::plan_template_waits(conn, now)?;
            Ok((repairs, waits))
        })?;
        let mut count = 0;
        let mut repairs = repairs.into_iter();
        while repairs.len() > 0 {
            count += self.with_conn(|conn| {
                let tx = crate::board_generations::transaction(conn)?;
                let mut count = 0;
                for repair in repairs.by_ref().take(RECONCILE_CHUNK) {
                    count += repair.write(&tx, now)?;
                }
                tx.commit_at(now)?;
                Ok(count)
            })?;
        }
        for chunk in waits.chunks(RECONCILE_CHUNK) {
            self.with_conn(|conn| {
                let tx = crate::board_generations::transaction(conn)?;
                flow_wait::finish_template_waits(&tx, chunk, now)?;
                tx.commit_at(now)
            })?;
        }
        Ok(count)
    }
}

#[cfg(test)]
mod perf_tests {
    use super::*;
    use rusqlite::StatementStatus;

    #[test]
    fn migration_938_preserves_dated_rows_and_keeps_undated_live_rows_out_of_repair() {
        let conn = crate::baseline::test_connection();
        conn.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2000)
             INSERT INTO flow_template_instance(rowid,flow_id,template,version,agent_id,expires_at,seq,state)
             SELECT i,'old-'||i,'watch',1,'agent',10000+i,i,'live' FROM n;",
        ).unwrap();
        let started = std::time::Instant::now();
        conn.execute_batch(concat!(
            "BEGIN;",
            include_str!("../../migrations/938_flow_template_instance_optional_expiry.sql"),
            "COMMIT;"
        ))
        .unwrap();
        eprintln!("migration 938 on 2,000 rows: {:?}", started.elapsed());
        let retained: (i64,i64) = conn.query_row(
            "SELECT count(*),sum(flow_id='old-'||rowid AND expires_at=10000+rowid AND seq=rowid) FROM flow_template_instance",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(retained, (2000, 2000));

        conn.execute_batch(
            "INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state)
             VALUES ('undated','watch',1,'agent',NULL,0,'live');",
        ).unwrap();
        let repair_ids = || {
            conn.prepare(EXPIRY_CANDIDATES)
                .unwrap()
                .query_map([10001], |row| row.get::<_, String>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        assert_eq!(repair_ids(), ["old-1"]);
        conn.execute(
            "UPDATE flow_template_instance SET expires_at=10001 WHERE flow_id='undated'",
            [],
        )
        .unwrap();
        assert_eq!(repair_ids(), ["old-1", "undated"]);
        conn.execute(
            "UPDATE flow_template_instance SET expires_at=NULL WHERE flow_id='undated'",
            [],
        )
        .unwrap();
        assert_eq!(repair_ids(), ["old-1"]);
    }

    #[test]
    fn expiry_index_keeps_due_mismatched_and_unnotified_templates() {
        let conn = Connection::open_in_memory().unwrap();
        // The end-marker triggers maintain the index's marker column, so they
        // exist before any row is written.
        conn.execute_batch(&crate::baseline::objects_sql(&[
            "flow_template_instance",
            "flow_template_instance_version",
            "flow_template_grant",
            "flow_wait_end",
            "flow_delivery_evidence",
            "flow_template_expiry_candidates",
            "flow_template_end_marker_on_template_insert",
            "flow_template_end_marker_on_template_rename",
            "flow_template_end_marker_on_marker_insert",
            "flow_template_end_marker_on_marker_delete",
            "flow_template_end_marker_on_marker_rename",
        ]))
        .unwrap();
        conn.execute_batch(
            "CREATE TABLE agent(agent_id TEXT PRIMARY KEY, terminal_reason TEXT);
             INSERT INTO agent VALUES ('active',NULL),('gone','disposed');
             INSERT INTO flow_template_instance
                 (flow_id,template,version,agent_id,expires_at,seq,state,expiry_notified)
             VALUES ('due','watch',1,'active',20,1,'live',0),
                    ('missing','watch',1,'active',30,1,'ended',0),
                    ('extra','watch',1,'active',30,1,'live',0),
                    ('unfiled','watch',1,'active',30,1,'expired',0),
                    ('settled','watch',1,'active',30,1,'expired',1),
                    ('terminal','watch',1,'gone',30,1,'expired',0);
             INSERT INTO flow_wait_end VALUES ('extra',10),('unfiled',10),('settled',10),('terminal',10);",
        )
        .unwrap();

        let candidates = || {
            conn.prepare_cached(EXPIRY_CANDIDATES)
                .unwrap()
                .query_map([20], |r| r.get::<_, String>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        assert_eq!(candidates(), ["due", "missing", "extra", "unfiled"]);

        conn.execute_batch(
            "UPDATE flow_wait_end SET flow_id='missing' WHERE flow_id='extra';
             DELETE FROM flow_wait_end WHERE flow_id='settled';
             INSERT INTO flow_wait_end VALUES ('marker-first',10);
             INSERT INTO flow_template_instance
                 (flow_id,template,version,agent_id,expires_at,seq,state)
             VALUES ('marker-first','watch',1,'active',30,1,'ended');",
        )
        .unwrap();
        assert_eq!(candidates(), ["due", "unfiled", "settled"]);
    }

    #[test]
    fn flow_expiry_discovery_does_not_scan_settled_template_history() {
        let dir = crate::ScratchDir::new("expiry-history-count");
        let path = dir.path().join("store.sqlite");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "expiry-history-count",
            path.to_string_lossy(),
        ))
        .unwrap();
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            "INSERT INTO flow_template_instance
                 (flow_id,template,version,agent_id,expires_at,seq,state)
             VALUES ('live','watch',1,'ag_test',1000,1,'live');",
        )
        .unwrap();

        let measure = || {
            let mut query = conn.prepare(EXPIRY_CANDIDATES).unwrap();
            assert!(query.query([20]).unwrap().next().unwrap().is_none());
            query.get_status(StatementStatus::VmStep)
        };
        let without_history = measure();
        conn.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4096)
             INSERT INTO flow_template_instance
                 (flow_id,template,version,agent_id,expires_at,seq,state,expiry_notified)
             SELECT 'ended-'||i,'watch',1,'ag_test',10,1,'ended',1 FROM n;
             INSERT INTO flow_wait_end(flow_id,ended_at_ms)
             SELECT flow_id,10 FROM flow_template_instance WHERE state='ended';",
        )
        .unwrap();
        let with_history = measure();
        let before = store.writer_access_call_count();
        assert_eq!(store.flow_template_expire(20).unwrap(), 0);
        assert_eq!(store.writer_access_call_count(), before);
        eprintln!(
            "expiry candidate VM steps: no ended rows={without_history}, 4096 settled rows={with_history}"
        );
        assert!(
            with_history <= without_history + 128,
            "expiry candidate VM steps: no ended rows={without_history}, 4096 settled rows={with_history}"
        );
    }
}
