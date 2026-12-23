//! Ask retention: resolved asks are deleted a fixed time after they resolved,
//! except asks to the person (`recipient_kind='user'`), which are kept forever
//! with their answers, artifacts, photos and thread.

use super::*;

/// The retention candidates, named so their plan can be pinned: the query
/// must seek the resolution retention index rather than scan the table,
/// because it runs on every recovery cadence whether or not any ask has
/// expired. The first two terms repeat that partial index's WHERE clause
/// word for word; SQLite uses a partial index only when the query states its
/// terms. Asks to the person are never candidates. `?1` is the cutoff and
/// `?2` the chunk size.
pub const PRUNE_RESOLVED_ASKS_SQL: &str = "SELECT request_id FROM ask_requests
    WHERE resolution_at IS NOT NULL AND recipient_kind <> 'user' AND resolution_at < ?1
      AND NOT EXISTS (SELECT 1 FROM held_worker_ask h
        WHERE h.request_id=ask_requests.request_id AND h.state='held')
    ORDER BY resolution_at LIMIT +?2";

/// Delete one retention candidate, rechecking its eligibility in the writer,
/// including that it is not an ask to the person.
/// `?1` is the request id and `?2` the cutoff.
const DELETE_RESOLVED_ASK_SQL: &str = "DELETE FROM ask_requests
    WHERE request_id=?1 AND resolution_at IS NOT NULL AND recipient_kind <> 'user'
      AND resolution_at < ?2
      AND NOT EXISTS (SELECT 1 FROM held_worker_ask h
        WHERE h.request_id=ask_requests.request_id AND h.state='held')";

/// Asks the resolution backfill reads per call. Live rows average about 3 KB,
/// so a call reads about a megabyte while it holds the writer.
const RESOLUTION_BACKFILL_PAGE: i64 = 256;

/// Hire decisions are resolved only by their producer.
const UNRESOLVED_ANSWER: &str = "answered_at IS NOT NULL AND canceled_at IS NULL
    AND resolution_at IS NULL AND COALESCE(purpose,'') <> 'hire_decision'";

/// An owner-loop ask can use the owner's session as its asker, so also look up
/// the campaign by the id embedded in `owner-loop-<campaign>[-mint]-r<round>`.
const ASK_CAMPAIGN_IDS: &str = "(ask_requests.asker_session_id, ask_requests.task_id,
    CASE WHEN ask_requests.request_id LIKE 'owner-loop-%' THEN
      (SELECT CASE WHEN t LIKE '%-mint-r' THEN substr(t,1,length(t)-7)
                   WHEN t LIKE '%-r' THEN substr(t,1,length(t)-2) END
       FROM (SELECT rtrim(substr(ask_requests.request_id,12),'0123456789') AS t))
    END)";

/// Read only owners keyed by this ask; NULL means no terminal owner was found.
fn finished_asker_at() -> String {
    format!(
        "(SELECT MAX(ended_at) FROM (
            SELECT c.updated_at AS ended_at FROM consult c
            WHERE c.consult_id IN {ASK_CAMPAIGN_IDS}
              AND c.phase IN ('done','failed','superseded')
            UNION ALL
            SELECT t.finalized_at FROM manager_task t
            WHERE t.background_task_id=ask_requests.task_id))"
    )
}

const RESOLUTION_BACKFILL_END_SQL: &str = "SELECT MAX(rowid) FROM (
    SELECT rowid FROM ask_requests WHERE rowid>?1 ORDER BY rowid LIMIT ?2)";

/// Resolve the settled unresolved asks in the rowid range (`?1`, `?2`].
fn resolution_backfill_sql() -> String {
    let finished = finished_asker_at();
    // For worker claims, consumption alone is not delivery. Keep the claim
    // unresolved until finalization makes delivery impossible.
    format!(
        "WITH resolutions AS MATERIALIZED (
            SELECT rowid AS ask_rowid,
              CASE WHEN purpose='campaign_approval' THEN answered_at
                   WHEN consumed_at IS NULL THEN MAX(answered_at, {finished})
                   WHEN recipient_kind='parent_session' AND blocking=1
                     AND claimed_at IS NOT NULL AND delivered_at IS NULL
                     AND EXISTS (SELECT 1 FROM manager_task t
                       WHERE t.background_task_id=ask_requests.task_id)
                   THEN (SELECT MAX(answered_at, t.finalized_at) FROM manager_task t
                     WHERE t.background_task_id=ask_requests.task_id)
                   WHEN NOT EXISTS (SELECT 1 FROM consult c
                     WHERE c.consult_id IN {ASK_CAMPAIGN_IDS}
                       AND c.phase NOT IN ('done','failed','superseded')) THEN consumed_at
              END AS resolved_at
            FROM ask_requests WHERE rowid>?1 AND rowid<=?2 AND {UNRESOLVED_ANSWER}
         )
         UPDATE ask_requests SET resolution_at=resolutions.resolved_at
         FROM resolutions WHERE ask_requests.rowid=resolutions.ask_rowid
           AND resolutions.resolved_at IS NOT NULL"
    )
}

/// Resolve the answers for campaign or consult `campaign_id` in the
/// transaction that ends it: its clarification answers (the campaign is their
/// asker) and its owner-loop answers (`owner-loop-<campaign>-r<round>` and
/// `owner-loop-<campaign>-mint-r<round>`). The owner loop leaves its answers
/// unresolved while the campaign runs, because a parked campaign keeps reading
/// them; once it has ended nothing does. An unconsumed ask closes at the end
/// of the campaign, not as though the campaign had consumed it.
pub(crate) fn resolve_finished_campaign_asks_tx(
    conn: &Connection,
    campaign_id: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    conn.prepare_cached(&format!(
        "UPDATE ask_requests SET resolution_at=COALESCE(consumed_at, MAX(answered_at, ?2))
         WHERE request_id IN (
             SELECT request_id FROM ask_requests WHERE asker_session_id=?1
             UNION ALL
             SELECT request_id FROM ask_requests
              WHERE request_id>'owner-loop-'||?1||'-' AND request_id<'owner-loop-'||?1||'.'
                AND (substr(request_id,length(?1)+13) GLOB 'r[0-9]*'
                  OR substr(request_id,length(?1)+13) GLOB 'mint-r[0-9]*'))
           AND {UNRESOLVED_ANSWER} AND COALESCE(purpose,'') <> 'campaign_approval'"
    ))?
    .execute(params![campaign_id, now])
}

/// An answer can arrive after its owner ends. In that case the answer itself
/// closes the ask instead of waiting for a delivery that cannot happen.
pub(super) fn resolve_late_answer(conn: &Connection, request_id: &str) -> rusqlite::Result<()> {
    let finished = finished_asker_at();
    conn.prepare_cached(&format!(
        "UPDATE ask_requests SET resolution_at=MAX(answered_at, {finished})
         WHERE request_id=?1 AND {UNRESOLVED_ANSWER} AND consumed_at IS NULL
           AND {finished} IS NOT NULL"
    ))?
    .execute([request_id])?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Resolve old campaign approvals, settled consumption, and answers that
    /// cannot be delivered because their asker ended. One call reads and records
    /// one bounded rowid range; after reaching the end it does no further work.
    pub fn backfill_ask_resolutions(&self, now: i64) -> Result<usize, AskStoreError> {
        if self
            .ask_resolution_backfill_done
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(0);
        }
        let (resolved, done) = self
            .with_conn(|conn| {
                let tx = crate::board_generations::transaction(conn)?;
                let (after, completed): (i64, Option<i64>) = tx.query_row(
                    "SELECT after_rowid,completed_at_ms FROM ask_resolution_backfill
                     WHERE singleton=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                if completed.is_some() {
                    return Ok((0, true));
                }
                let end: Option<i64> = tx.query_row(
                    RESOLUTION_BACKFILL_END_SQL,
                    params![after, RESOLUTION_BACKFILL_PAGE],
                    |row| row.get(0),
                )?;
                let Some(end) = end else {
                    tx.execute(
                        "UPDATE ask_resolution_backfill SET completed_at_ms=?1 WHERE singleton=1",
                        [now],
                    )?;
                    tx.commit_input()?;
                    return Ok((0, true));
                };
                let resolved = tx
                    .prepare_cached(&resolution_backfill_sql())?
                    .execute(params![after, end])?;
                tx.execute(
                    "UPDATE ask_resolution_backfill SET after_rowid=?1 WHERE singleton=1",
                    [end],
                )?;
                tx.commit_input()?;
                Ok((resolved, false))
            })
            .map_err(err)?;
        if done {
            self.ask_resolution_backfill_done
                .store(true, std::sync::atomic::Ordering::Release);
        }
        Ok(resolved)
    }

    /// Delete one bounded chunk of resolved asks older than the retention
    /// cutoff, with each deleted ask's push bookkeeping (receipts, event stamp
    /// and presence decision), which nothing reads once the ask is gone. Asks
    /// to the person are kept forever with everything they reference.
    /// A parked-policy mapping still naming a candidate is deleted first: the
    /// ask is resolved, so the mapping has no decision left to record, and its
    /// foreign key (no ON DELETE action) would otherwise refuse the delete and,
    /// with it, every later chunk, since the oldest candidates come first.
    /// Policy asks are asks to the person today, so this only guards a mapping
    /// that names another kind of ask.
    pub fn prune_resolved_asks(&self, cutoff: i64, limit: usize) -> Result<usize, AskStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let candidates = tx
                .prepare_cached(PRUNE_RESOLVED_ASKS_SQL)?
                .query_map(params![cutoff, limit.max(1) as i64], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut deleted = 0;
            for request_id in &candidates {
                tx.prepare_cached("DELETE FROM policy_parked_ask WHERE ask_id=?1")?
                    .execute([request_id])?;
                let removed = tx
                    .prepare_cached(DELETE_RESOLVED_ASK_SQL)?
                    .execute(params![request_id, cutoff])?;
                if removed != 0 {
                    delete_push_records_conn(&tx, request_id, "ask")?;
                }
                deleted += removed;
            }
            tx.commit_input()?;
            Ok(deleted)
        })
        .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};

    fn store() -> AlfonsoCoreStore {
        let dir = crate::ScratchDir::new("ask-resolution-backfill");
        let descriptor = crate::dev_descriptor(
            "ask-resolution-backfill",
            dir.join("store.db").to_string_lossy(),
        );
        crate::open_migrated_for_tests(&descriptor)
            .unwrap()
            .with_test_scratch(dir)
    }

    fn resolution(store: &AlfonsoCoreStore, request_id: &str) -> Option<i64> {
        store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT resolution_at FROM ask_requests WHERE request_id=?1",
                    [request_id],
                    |row| row.get(0),
                )
            })
            .unwrap()
    }

    fn record_worker(store: &AlfonsoCoreStore, task_id: &str, status: &str) {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    parent_session_id: Some("head".into()),
                    status_snapshot: status.into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
    }

    fn record_claimed_parent_answers(store: &AlfonsoCoreStore) {
        for (request_id, task_id) in [
            ("claimed", "worker-task"),
            ("delivered", "worker-task"),
            ("still-live", "live-task"),
        ] {
            store
                .with_conn(|conn| {
                    conn.execute(
                "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
                   parent_session_id,question,blocking,asked_at,answer,answered_at)
                 VALUES(?1,'parent_session','worker',?2,'head','Continue?',1,2,'yes',4)",
                params![request_id, task_id],
            )
                })
                .unwrap();
            assert!(store
                .mark_consumed_by_at_revision(request_id, 5, Some("worker"), None)
                .unwrap());
        }
        assert!(store
            .mark_answer_delivered_by_at_revision("delivered", 6, "worker", None)
            .unwrap());
    }

    #[test]
    fn the_backfill_resolves_settled_asks_outside_running_campaigns_once() {
        let store = store();
        store
            .with_conn(|conn| {
                for (consult_id, phase) in [("camp_live", "gather"), ("camp_done", "done")] {
                    conn.execute(
                        "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,
                           prompt_json,resolved_scope_json,phase,created_at,updated_at,
                           caller_origin_dir,caller_project_id,caller_project_id_provisional)
                         VALUES(?1,'verdict','test','/private','{}','{}',?2,1,1,'/private','project',0)",
                        params![consult_id, phase],
                    )?;
                }
                for (request_id, asker, purpose, consumed, canceled, resolved) in [
                    ("worker-answer", "worker", "general", Some(20), None, None),
                    ("owner-loop-camp_live-r1", "parent", "general", Some(21), None, None),
                    ("owner-loop-camp_done-mint-r2", "parent", "general", Some(22), None, None),
                    ("clarify-live", "camp_live", "general", Some(23), None, None),
                    ("clarify-done", "camp_done", "general", Some(24), None, None),
                    ("unconsumed", "worker", "general", None, None, None),
                    ("owner-loop-camp_done-r3", "parent", "general", None, None, None),
                    ("unconsumed-live", "camp_live", "general", None, None, None),
                    ("canceled", "worker", "general", Some(25), Some(26), None),
                    ("resolved", "worker", "general", Some(28), None, Some(5)),
                ] {
                    conn.execute(
                        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,
                           parent_session_id,question,asked_at,answer,answered_at,consumed_at,
                           canceled_at,resolution_at,purpose)
                         VALUES(?1,'parent_session',?2,'parent','Continue?',1,'yes',10,?3,?4,?5,?6)",
                        params![request_id, asker, consumed, canceled, resolved, purpose],
                    )?;
                }
                // Campaign approvals are blocking user decisions (an insert trigger
                // refuses anything else).
                conn.execute(
                    "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,
                       asked_at,answer,answered_at,consumed_at,purpose,blocking,silence_policy_json)
                     VALUES('approval','user','camp_done','Approve?',1,'yes',10,27,
                       'campaign_approval',1,json_object('mode','block'))",
                    [],
                )?;
                Ok(())
            })
            .unwrap();

        assert_eq!(store.backfill_ask_resolutions(100).unwrap(), 5);
        for (request_id, expected) in [
            ("worker-answer", Some(20)),
            ("owner-loop-camp_live-r1", None),
            ("owner-loop-camp_done-mint-r2", Some(22)),
            ("clarify-live", None),
            ("clarify-done", Some(24)),
            ("unconsumed", None),
            ("owner-loop-camp_done-r3", Some(10)),
            ("unconsumed-live", None),
            ("canceled", None),
            ("approval", Some(10)),
            ("resolved", Some(5)),
        ] {
            assert_eq!(resolution(&store, request_id), expected, "{request_id}");
        }
        // The next call finds no rows past the last one read and records that
        // the backfill is complete.
        assert_eq!(store.backfill_ask_resolutions(101).unwrap(), 0);
        let completed: Option<i64> = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT completed_at_ms FROM ask_resolution_backfill",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(completed, Some(101));
        let writers = store.writer_access_call_count();
        assert_eq!(store.backfill_ask_resolutions(102).unwrap(), 0);
        assert_eq!(store.writer_access_call_count(), writers);

        // Every resolved ask above is past the cutoff, but the campaign
        // approval is an ask to the person, which retention keeps forever.
        assert_eq!(store.prune_resolved_asks(50, 128).unwrap(), 5);
        assert_eq!(resolution(&store, "approval"), Some(10));
    }

    #[test]
    fn retention_keeps_answered_user_asks_with_their_files_and_deletes_other_asks() {
        let store = store();
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,
                       asked_at,answer,answered_at,consumed_at,resolution_at,thread_json)
                     VALUES('user-old','user','head','Ship it?',1,'Ship on Friday',2,3,3,
                       '[{\"role\":\"agent\",\"text\":\"Which day?\"}]');
                     INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
                       parent_session_id,question,blocking,asked_at,answer,answered_at,consumed_at,
                       resolution_at)
                     VALUES('parent-old','parent_session','worker','task','head','Continue?',1,1,
                       'yes',2,3,3);
                     INSERT INTO artifact_blob(digest,byte_count,refcount,created_at)
                       VALUES(printf('%064d',0),10,1,1);
                     INSERT INTO artifact(artifact_id,owner_agent_id,title,mime,kind,sealed,
                       digest,byte_count,created_at,sealed_at)
                     VALUES('art_0000000000000001','agent','plan.png','image/png','file',1,
                       printf('%064d',0),10,1,1);
                     INSERT INTO ask_artifact(request_id,ordinal,artifact_id)
                       VALUES('user-old',0,'art_0000000000000001');
                     INSERT INTO ask_photo_response(request_id,kind,call_json,result_json)
                       VALUES('user-old','answer','{}','{}');",
                )
            })
            .unwrap();

        // Both asks resolved long before the cutoff; only the parent ask goes.
        assert_eq!(store.prune_resolved_asks(1_000, 128).unwrap(), 1);
        assert!(store.get("parent-old").unwrap().is_none());
        let kept = store
            .get("user-old")
            .unwrap()
            .expect("the user ask is kept");
        assert_eq!(kept.answer.as_deref(), Some("Ship on Friday"));
        let (thread, artifacts, photos): (Option<String>, i64, i64) = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT thread_json,
                       (SELECT count(*) FROM ask_artifact a JOIN artifact f USING(artifact_id)
                         WHERE a.request_id='user-old'),
                       (SELECT count(*) FROM ask_photo_response WHERE request_id='user-old')
                     FROM ask_requests WHERE request_id='user-old'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
            })
            .unwrap();
        assert!(thread.is_some_and(|thread| thread.contains("Which day?")));
        assert_eq!((artifacts, photos), (1, 1));

        // The writer's recheck refuses a user ask even when it is named
        // directly, so a candidate list read before a change cannot delete one.
        let removed = store
            .with_conn(|conn| conn.execute(DELETE_RESOLVED_ASK_SQL, params!["user-old", 1_000]))
            .unwrap();
        assert_eq!(removed, 0);
        assert!(store.get("user-old").unwrap().is_some());
    }

    /// Migration 891 rehearsed on a store at the schema before it: the index
    /// that held every resolved ask is replaced by one that leaves out asks
    /// to the person, existing rows are untouched, and retention then keeps
    /// the user ask and deletes the other.
    #[test]
    fn the_retention_index_migration_rehearses_on_a_fixture_store() {
        let dir = crate::ScratchDir::new("ask-retention-index-rehearsal");
        let descriptor = crate::dev_descriptor(
            "ask-retention-index-rehearsal",
            dir.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store
            .with_conn(|conn| {
                // Model the schema before this migration, with one resolved
                // ask of each kind.
                conn.execute_batch(
                    "DROP INDEX ask_requests_nonuser_resolution_retention_idx;
                     CREATE INDEX ask_requests_resolution_retention_idx
                       ON ask_requests(resolution_at, request_id)
                       WHERE resolution_at IS NOT NULL;
                     DELETE FROM cortexkit_schema_version WHERE namespace='ask' AND version>=54;
                     INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,
                       asked_at,answer,answered_at,consumed_at,resolution_at)
                     VALUES('user-old','user','head','Ship it?',1,'Ship on Friday',2,3,3);
                     INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
                       parent_session_id,question,blocking,asked_at,answer,answered_at,consumed_at,
                       resolution_at)
                     VALUES('parent-old','parent_session','worker','task','head','Continue?',1,1,
                       'yes',2,3,3);",
                )
            })
            .unwrap();
        drop(store);

        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let (indexes, version, integrity): (String, i64, String) = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT (SELECT group_concat(name) FROM (SELECT name FROM sqlite_schema
                               WHERE type='index' AND name LIKE '%resolution_retention%'
                               ORDER BY name)),
                            (SELECT MAX(version) FROM cortexkit_schema_version
                               WHERE namespace='ask'),
                            (SELECT integrity_check FROM pragma_integrity_check)",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
            })
            .unwrap();
        assert_eq!(indexes, "ask_requests_nonuser_resolution_retention_idx");
        assert_eq!(version, 55);
        assert_eq!(integrity, "ok");
        assert_eq!(store.prune_resolved_asks(1_000, 128).unwrap(), 1);
        assert!(store.get("parent-old").unwrap().is_none());
        assert_eq!(
            store.get("user-old").unwrap().unwrap().answer.as_deref(),
            Some("Ship on Friday")
        );
        drop(store);
        drop(dir);
    }

    #[test]
    fn a_campaign_approval_is_resolved_when_its_answer_is_applied() {
        let store = store();
        let id = "approve-camp-r1";
        store
            .record_campaign_approval(&RecordCampaignApprovalAskInput {
                request_id: id.into(),
                campaign_id: "camp".into(),
                question: "Approve?".into(),
                context: "plan".into(),
                refs: vec![],
                asked_at: 10,
            })
            .unwrap();
        store.persist_answer(id, "approve", 20).unwrap();
        assert_eq!(resolution(&store, id), Some(20));
        store.persist_answer(id, "approve", 30).unwrap();
        assert_eq!(resolution(&store, id), Some(20));
        assert!(store
            .with_conn(|conn| conn.execute(
                "UPDATE ask_requests SET resolution_at=NULL WHERE request_id=?1",
                [id]
            ))
            .is_err());
    }

    #[test]
    fn finalization_resolves_undelivered_answers_and_stops_parent_revival() {
        let store = store();
        record_worker(&store, "worker-task", "completed");
        record_worker(&store, "live-task", "running");
        record_claimed_parent_answers(&store);
        store.with_conn(|conn| conn.execute_batch(
            "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
              parent_session_id,question,blocking,asked_at,answer,answered_at)
             VALUES('answered','parent_session','worker','worker-task','head','Continue?',1,2,'yes',3),
                   ('late','parent_session','worker','worker-task','head','Try again?',0,4,NULL,NULL);"
        )).unwrap();
        store.prepare_deferred_migration_indexes().unwrap();
        let revival = || {
            store
                .list_parent_delivery_page(10, None, 120_006)
                .unwrap()
                .into_iter()
                .map(|ask| ask.request_id)
                .collect::<Vec<_>>()
        };
        assert_eq!(revival(), ["answered", "claimed", "still-live"]);

        assert!(store.mark_finalized("worker-task", 10).unwrap());
        assert_eq!(resolution(&store, "answered"), Some(10));
        let ask = store.get("answered").unwrap().unwrap();
        assert_eq!(ask.consumed_at, None);
        assert_eq!(ask.answer.as_deref(), Some("yes"));
        assert_eq!(resolution(&store, "claimed"), Some(10));
        assert_eq!(resolution(&store, "delivered"), Some(6));
        assert_eq!(resolution(&store, "still-live"), None);
        assert_eq!(revival(), ["still-live"]);

        assert_eq!(store.prune_resolved_asks(11, 10).unwrap(), 3);
        assert!(store.get("claimed").unwrap().is_none());

        store.persist_answer("late", "yes", 11).unwrap();
        assert_eq!(resolution(&store, "late"), Some(11));
    }

    #[test]
    fn backfill_resolves_only_the_undelivered_claim_of_a_finalized_worker() {
        let store = store();
        record_worker(&store, "worker-task", "completed");
        record_worker(&store, "live-task", "running");
        assert!(store.mark_finalized("worker-task", 10).unwrap());
        // Insert after finalization so the trigger never sees these legacy rows.
        record_claimed_parent_answers(&store);
        assert_eq!(resolution(&store, "claimed"), None);

        assert_eq!(store.backfill_ask_resolutions(100).unwrap(), 1);
        assert_eq!(resolution(&store, "claimed"), Some(10));
        assert_eq!(resolution(&store, "delivered"), Some(6));
        assert_eq!(resolution(&store, "still-live"), None);
    }

    #[test]
    fn ask_resolution_backfill_uses_rowid_ranges_and_owner_keys() {
        let store = store();
        store
            .with_read(|conn| {
                let plan = |sql: &str| {
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                        .query_map([0, RESOLUTION_BACKFILL_PAGE], |row| row.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .map(|lines| lines.join("\n"))
                };
                for sql in [RESOLUTION_BACKFILL_END_SQL, &resolution_backfill_sql()] {
                    let plan = plan(sql)?;
                    assert!(
                        plan.contains("SEARCH ask_requests USING INTEGER PRIMARY KEY (rowid>?"),
                        "{plan}"
                    );
                    assert!(!plan.contains("SCAN ask_requests"), "{plan}");
                    if sql != RESOLUTION_BACKFILL_END_SQL {
                        assert!(plan.contains("(consult_id=?)"), "{plan}");
                        assert!(plan.contains("(background_task_id=?)"), "{plan}");
                    }
                }
                Ok(())
            })
            .unwrap();
    }
}
