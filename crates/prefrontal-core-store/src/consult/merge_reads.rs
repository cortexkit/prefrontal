use super::{err, invariant, ConsultStoreResult, RequestKind};
use crate::AlfonsoCoreStore;
use rusqlite::{params, OptionalExtension};

const NEXT_PENDING_REQUEST: &str = "SELECT request_key,kind FROM request_execution
    WHERE consult_id=?1 AND round=?2 AND state='pending' ORDER BY request_key LIMIT 1";

pub struct MergeDriveRead {
    pub resolved_requests_json: String,
    pub work: MergeDriveWork,
}

pub enum MergeDriveWork {
    Pending { key: String, kind: RequestKind },
    Drained { budget_json: String },
}

impl AlfonsoCoreStore {
    /// Read the committed plan and the next step from the same reader snapshot.
    pub fn read_merge_drive(
        &self,
        consult_id: &str,
        round: i64,
    ) -> ConsultStoreResult<Option<MergeDriveRead>> {
        self.with_read(|conn| {
            let args = params![consult_id, round];
            let Some(resolved_requests_json) = conn
                .prepare_cached(
                    "SELECT resolved_requests_json FROM merge_round WHERE consult_id=?1 AND round=?2",
                )?
                .query_row(args, |row| row.get(0))
                .optional()?
            else {
                return Ok(None);
            };
            let next = conn
                .prepare_cached(NEXT_PENDING_REQUEST)?
                .query_row(args, |row| {
                    let kind: String = row.get(1)?;
                    Ok(MergeDriveWork::Pending {
                        key: row.get(0)?,
                        kind: RequestKind::parse(&kind)
                            .ok_or_else(|| invariant(format!("invalid request kind {kind}")))?,
                    })
                })
                .optional()?;
            let work = match next {
                Some(pending) => pending,
                None => MergeDriveWork::Drained {
                    budget_json: conn
                        .prepare_cached(
                            "SELECT budget_json FROM merge_round WHERE consult_id=?1 AND round=?2",
                        )?
                        .query_row(args, |row| row.get(0))?,
                },
            };
            Ok(Some(MergeDriveRead {
                resolved_requests_json,
                work,
            }))
        })
        .map_err(err)
    }

    pub fn has_merge_plan(&self, consult_id: &str, round: i64) -> ConsultStoreResult<bool> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM merge_round WHERE consult_id=?1 AND round=?2)",
            )?
            .query_row(params![consult_id, round], |row| row.get(0))
        })
        .map_err(err)
    }

    pub fn has_pending_merge_request(
        &self,
        consult_id: &str,
        round: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM request_execution
                 WHERE consult_id=?1 AND round=?2 AND state='pending')",
            )?
            .query_row(params![consult_id, round], |row| row.get(0))
        })
        .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consult::tests::{create, TestDb};

    #[test]
    fn merge_discovery_projects_one_pending_execution_without_reading_its_budget() {
        let db = TestDb::new("merge-discovery");
        let store = db.open();
        create(&store, "ct-projection", 1);
        let set_up = |conn: &rusqlite::Connection| {
            conn.execute(
                "INSERT INTO merge_round (consult_id,round,resolved_requests_json,budget_json,input_evidence_watermark,created_at)
                 VALUES ('ct-projection',0,'[]',zeroblob(300000),0,1)",
                [],
            )?;
            for (key, kind, state) in [
                ("d", "deterministic", "pending"),
                ("c", "deterministic", "failed"),
                ("b", "interpretive", "pending"),
                ("a", "deterministic", "executed"),
            ] {
                conn.execute(
                    "INSERT INTO request_execution
                     (consult_id,round,request_key,kind,state,input_evidence_watermark,unit_ids_json,error_json,created_at)
                     VALUES ('ct-projection',0,?1,?2,?3,0,zeroblob(10000),zeroblob(10000),1)",
                    params![key, kind, state],
                )?;
            }
            let mut query = conn.prepare(NEXT_PENDING_REQUEST)?;
            assert_eq!(
                query.column_names().collect::<Vec<_>>(),
                ["request_key", "kind"]
            );
            let keys = query
                .query_map(params!["ct-projection", 0], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(keys, ["b"]);
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {NEXT_PENDING_REQUEST}"))?
                .query_map(params!["ct-projection", 0], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                plan.iter().any(|step| step
                    .contains("sqlite_autoindex_request_execution_1 (consult_id=? AND round=?)")),
                "{plan:?}"
            );
            Ok(())
        };
        store.with_conn(set_up).unwrap();

        for (expected, kind) in [
            ("b", RequestKind::Interpretive),
            ("d", RequestKind::Deterministic),
        ] {
            let writers = store.writer_access_call_count();
            let read = store.read_merge_drive("ct-projection", 0).unwrap().unwrap();
            assert!(
                matches!(read.work, MergeDriveWork::Pending { key, kind: actual } if key == expected && actual == kind)
            );
            assert!(store.has_pending_merge_request("ct-projection", 0).unwrap());
            assert_eq!(store.writer_access_call_count(), writers);
            store.with_conn(|conn| conn.execute(
                "UPDATE request_execution SET state='executed' WHERE consult_id='ct-projection' AND request_key=?1",
                [expected],
            )).unwrap();
        }
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE merge_round SET budget_json='{}' WHERE consult_id='ct-projection'",
                    [],
                )
            })
            .unwrap();
        let writers = store.writer_access_call_count();
        let read = store.read_merge_drive("ct-projection", 0).unwrap().unwrap();
        assert!(
            matches!(read.work, MergeDriveWork::Drained { budget_json } if budget_json == "{}")
        );
        assert!(!store.has_pending_merge_request("ct-projection", 0).unwrap());
        assert!(store.has_merge_plan("ct-projection", 0).unwrap());
        assert!(!store.has_merge_plan("ct-projection", 1).unwrap());
        assert!(store
            .read_merge_drive("ct-projection", 1)
            .unwrap()
            .is_none());
        assert_eq!(store.writer_access_call_count(), writers);
    }
}
