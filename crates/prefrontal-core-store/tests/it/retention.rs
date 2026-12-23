use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::{params, Connection};
use std::sync::atomic::{AtomicU64, Ordering};

static N: AtomicU64 = AtomicU64::new(0);

fn fresh() -> (std::path::PathBuf, AlfonsoCoreStore, Connection) {
    let n = N.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let dir = prefrontal_core_store::scratch_root()
        .join(format!("retention-{}-{nanos}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("core.db");
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        "retention-test",
        db.to_string_lossy().to_string(),
    ))
    .unwrap();
    let conn = Connection::open(db).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON;").unwrap();
    (dir, store, conn)
}

#[test]
fn agent_details_retention_keeps_open_and_recent_rows_in_bounded_batches() {
    const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
    let (dir, store, conn) = fresh();
    let now = 100 * DAY_MS;
    let cutoff = now - 30 * DAY_MS;
    for (id, ended) in [
        ("old-1", Some(cutoff - 2)),
        ("old-2", Some(cutoff - 1)),
        ("open", None),
        ("recent", Some(now - DAY_MS)),
        ("boundary", Some(cutoff)),
    ] {
        store
            .record_agent_sidekick_work(id, "agent", id, now - 90 * DAY_MS)
            .unwrap();
        if let Some(at) = ended {
            store
                .finish_agent_sidekick_work(id, "answered", at)
                .unwrap();
        }
    }
    for (session, at) in [
        ("old-1", cutoff - 2),
        ("old-2", cutoff - 1),
        ("recent", cutoff + 1),
        ("boundary", cutoff),
        ("renewed", cutoff - 3),
    ] {
        store.record_agent_work_session(session, at).unwrap();
    }
    store.record_agent_work_session("renewed", now).unwrap();
    store
        .record_agent_work_session("renewed", cutoff - 3)
        .unwrap();
    let work_ids = || {
        conn.prepare("SELECT request_id FROM agent_sidekick_work ORDER BY request_id")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let session_ids = || {
        conn.prepare("SELECT session FROM agent_registered_work_session ORDER BY session")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(store.prune_agent_sidekick_work(now, 1).unwrap(), 1);
    assert_eq!(store.prune_agent_work_sessions(now, 1).unwrap(), 1);
    assert_eq!(work_ids(), ["boundary", "old-2", "open", "recent"]);
    assert_eq!(session_ids(), ["boundary", "old-2", "recent", "renewed"]);
    assert_eq!(store.prune_agent_sidekick_work(now, 1).unwrap(), 1);
    assert_eq!(store.prune_agent_work_sessions(now, 1).unwrap(), 1);
    assert_eq!(work_ids(), ["boundary", "open", "recent"]);
    assert_eq!(session_ids(), ["boundary", "recent", "renewed"]);
    assert_eq!(store.prune_agent_sidekick_work(now, 1).unwrap(), 0);
    assert_eq!(store.prune_agent_work_sessions(now, 1).unwrap(), 0);
    for sql in [
        "EXPLAIN QUERY PLAN SELECT request_id FROM agent_sidekick_work WHERE ended_at_ms < 1 ORDER BY ended_at_ms,request_id LIMIT 1",
        "EXPLAIN QUERY PLAN SELECT session FROM agent_registered_work_session WHERE registered_at_ms < 1 ORDER BY registered_at_ms,session LIMIT 1",
    ] {
        let plan = conn.prepare(sql).unwrap().query_map([], |r| r.get::<_,String>(3)).unwrap()
            .collect::<Result<Vec<_>,_>>().unwrap().join("\n");
        assert!(plan.contains("USING COVERING INDEX agent_"), "{plan}");
        assert!(!plan.contains("USE TEMP B-TREE"), "{plan}");
    }
    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

/// The thirty-day sidekick retention removes a finished request and, through
/// the cascade, its task-session rows. Once nothing owns the request's runner
/// session, the stall-row prune removes the monitor's rows for it too; while
/// the request exists they stay.
#[test]
fn sidekick_retention_takes_the_sessions_stall_rows_with_it() {
    const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
    let (dir, store, conn) = fresh();
    let now = 100 * DAY_MS;
    let ended = now - 31 * DAY_MS;
    store
        .record_agent_sidekick_work("sk_old", "agent", "caller-session", ended - DAY_MS)
        .unwrap();
    store
        .bind_agent_sidekick_task_session("sk_old", 1, "lane-session", "null")
        .unwrap();
    store
        .record_owned_run_start("lane-session", "run-1", ended - 60_000)
        .unwrap();
    store
        .observe_owned_runner("lane-session", "run-1", "completed", None, ended)
        .unwrap();
    store
        .finish_agent_sidekick_work("sk_old", "answered", ended)
        .unwrap();
    let rows = |table: &str| -> i64 {
        conn.query_row(
            &format!("SELECT COUNT(*) FROM {table} WHERE session_id='lane-session'"),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert_eq!(rows("owned_execution_runner"), 1);
    assert_eq!(rows("owned_execution_seen_run"), 1);
    // The request still owns the session: nothing goes.
    assert_eq!(store.prune_unowned_stall_rows(now).unwrap().total(), 0);
    assert_eq!(rows("owned_execution_runner"), 1);

    assert_eq!(store.prune_agent_sidekick_work(now, 10).unwrap(), 1);
    let task_sessions = rows("agent_sidekick_task_session");
    // The first sweep finished; a sweep an hour later sees the orphan.
    store
        .prune_unowned_stall_rows(now + 60 * 60 * 1_000)
        .unwrap();
    let left = [
        ("owned_execution_runner", rows("owned_execution_runner")),
        ("owned_execution_seen_run", rows("owned_execution_seen_run")),
    ];
    assert_eq!(
        left,
        [("owned_execution_runner", 0), ("owned_execution_seen_run", 0)],
        "stall rows outlive the request that retention removed ({task_sessions} task-session rows left)"
    );
    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn retention_is_terminal_only_and_deletes_one_bounded_chunk() {
    let (dir, store, conn) = fresh();

    // Asks to the person are kept forever, so the chunk is made of asks to a
    // parent session.
    for (id, resolution_at) in [
        ("ask-old-1", Some(10)),
        ("ask-old-2", Some(11)),
        ("ask-live", None),
    ] {
        conn.execute(
            "INSERT INTO ask_requests
             (request_id,recipient_kind,asker_session_id,parent_session_id,question,blocking,asked_at,canceled_at,resolution_at)
             VALUES (?1,'parent_session','ses','head','q',0,1,?2,?2)",
            params![id, resolution_at],
        )
        .unwrap();
    }
    assert_eq!(store.prune_resolved_asks(100, 1).unwrap(), 1);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM ask_requests", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM ask_requests WHERE request_id='ask-live'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );

    for (id, delivered, discarded) in [
        ("peer-old-1", Some(10), None),
        ("peer-old-2", None, Some(11)),
        ("peer-live", None, None),
    ] {
        conn.execute(
            "INSERT INTO peer_messages
             (id, from_name, from_session_id, to_name, to_session_id, to_directory, body, created_at, delivered_at, discarded_at, recipient_origin_dir, recipient_project_id, recipient_project_id_provisional, recipient_project_id_provisional_since)
             VALUES (?1, 'from', 'sf', 'to', 'st', '/tmp', 'body', 1, ?2, ?3, '/tmp', 'fixture-project', 0, NULL)",
            params![id, delivered, discarded],
        )
        .unwrap();
    }
    assert_eq!(store.prune_settled_peer_messages(100, 1).unwrap(), 1);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM peer_messages", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM peer_messages WHERE id='peer-live'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );

    for (id, phase, updated) in [
        ("ct-old-1", "done", 10),
        ("ct-old-2", "failed", 11),
        ("ct-live", "fanout", 10),
    ] {
        conn.execute(
            "INSERT INTO consult
             (consult_id, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
             VALUES (?1, 'manager', '/tmp', '{}', '{}', ?2, 1, ?3, '/tmp', 'fixture-project', 0, NULL)",
            params![id, phase, updated],
        )
        .unwrap();
    }
    assert_eq!(store.prune_terminal_consults(100, 1).unwrap(), 1);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM consult", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM consult WHERE consult_id='ct-live'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );

    for (key, started, finished) in [
        ("old-1", 1, Some(10)),
        ("old-2", 1, Some(11)),
        ("live", 101, None),
    ] {
        conn.execute(
            "INSERT INTO observe_runs
             (kind,run_key,session_id,project_root,model,started_at_ms,finished_at_ms,state,detail_json)
              VALUES ('gather',?1,'ses','/tmp','m',?2,?3,CASE WHEN ?3 IS NULL THEN 'running' ELSE 'ok' END,'{}')",
            params![key, started, finished],
        )
        .unwrap();
    }
    assert_eq!(store.prune_observe_runs(100, 1).unwrap(), 1);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM observe_runs", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM observe_runs WHERE run_key='live'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );

    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn observe_retention_prunes_abandoned_running_runs_but_keeps_recent_ones() {
    let (dir, store, conn) = fresh();
    for (key, started) in [("abandoned", 1), ("recent", 101)] {
        store
            .start_observe_run("gather", key, "ses", "/tmp", "m", started)
            .unwrap();
    }

    assert_eq!(store.prune_observe_runs(100, 1).unwrap(), 1);
    assert!(store.observe_run("gather", "abandoned").unwrap().is_none());
    assert_eq!(
        store
            .observe_run("gather", "recent")
            .unwrap()
            .unwrap()
            .state,
        "running"
    );

    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn terminal_attempt_payload_aging_keeps_digests_and_leaves_young_or_live_rows() {
    const DAY_MS: i64 = 24 * 60 * 60 * 1000;
    let (dir, store, conn) = fresh();
    let now = 100 * DAY_MS;
    conn.execute_batch(
        "INSERT INTO consult
           (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, phase_epoch, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES
           ('ct_aged_payload', 'spec', 'primary', '/tmp', '{}', '{}', 'done', -1, 0, 1, 1, '/tmp', 'fixture-project', 0, NULL),
           ('ct_young_payload', 'spec', 'primary', '/tmp', '{}', '{}', 'done', -1, 0, 1, 1, '/tmp', 'fixture-project', 0, NULL),
           ('ct_live_payload', 'spec', 'primary', '/tmp', '{}', '{}', 'fanout', -1, 0, 1, 1, '/tmp', 'fixture-project', 0, NULL);",
    )
    .unwrap();
    for (attempt_id, consult_id, state, created_at) in [
        (
            "at_aged_payload",
            "ct_aged_payload",
            "replied",
            now - 15 * DAY_MS,
        ),
        (
            "at_young_payload",
            "ct_young_payload",
            "failed",
            now - 13 * DAY_MS,
        ),
        (
            "at_live_payload",
            "ct_live_payload",
            "sent",
            now - 90 * DAY_MS,
        ),
    ] {
        conn.execute(
            "INSERT INTO llm_attempt
             (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,replacement_n,
              phase_epoch,input_evidence_watermark,payload_digest,session_id,
              send_id,state,next_action_at,created_at)
             VALUES (?1,?2,'spec','classify',-1,?1,1,0,0,0,?1,'session',?1,?3,0,?4)",
            params![attempt_id, consult_id, state, created_at],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO llm_attempt_body VALUES (?1,?2)",
            params![attempt_id, "{\\\"large\\\":true}"],
        )
        .unwrap();
    }

    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(now, 14, 10)
            .unwrap(),
        1
    );
    let aged: (Option<String>, String) = conn
        .query_row(
            "SELECT b.send_payload_json,a.payload_digest FROM llm_attempt a LEFT JOIN llm_attempt_body b USING (attempt_id) WHERE a.attempt_id='at_aged_payload'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(aged.0, None);
    assert_eq!(aged.1, "at_aged_payload");
    for attempt_id in ["at_young_payload", "at_live_payload"] {
        let payload: Option<String> = conn
            .query_row(
                "SELECT send_payload_json FROM llm_attempt_body WHERE attempt_id=?1",
                params![attempt_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(payload.as_deref(), Some("{\\\"large\\\":true}"));
    }

    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn terminal_manager_task_blob_aging_preserves_settlement_provenance() {
    const DAY_MS: i64 = 24 * 60 * 60 * 1000;
    let (dir, store, conn) = fresh();
    let now = 100 * DAY_MS;
    conn.execute_batch(&format!(
        "INSERT INTO manager_task
           (background_task_id,description,prompt,task_state,status_snapshot,parent_tools_json,
            fallback_chain_json,system_content,worktree_json,routing_json,completed_at,time_created,time_updated)
         VALUES
           ('bg_aged','description','prompt','completed','completed','[\\\"tool\\\"]',
            '[\\\"fallback\\\"]','system','{{\\\"branch\\\":\\\"task\\\"}}','{{\\\"route\\\":\\\"r\\\"}}',
            {old},1,{old}),
           ('bg_live','description','prompt','running','running','[\\\"tool\\\"]',
            '[\\\"fallback\\\"]','system','{{}}','{{}}',NULL,1,1);
         INSERT INTO manager_task_evaluation (background_task_id,outcome,notes,created_at)
         VALUES ('bg_aged','accept','settled',2);",
        old = now - 31 * DAY_MS,
    ))
    .unwrap();

    assert_eq!(
        store.age_terminal_manager_task_blobs(now, 30, 10).unwrap(),
        1
    );
    let blobs: (Option<String>, Option<String>, Option<String>, Option<String>, String, String) = conn
        .query_row(
            "SELECT prompt,system_content,parent_tools_json,fallback_chain_json,worktree_json,routing_json
             FROM manager_task WHERE background_task_id='bg_aged'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
        )
        .unwrap();
    assert_eq!(blobs.0, None);
    assert_eq!(blobs.1, None);
    assert_eq!(blobs.2, None);
    assert_eq!(blobs.3, None);
    assert_eq!(blobs.4, "{\\\"branch\\\":\\\"task\\\"}");
    assert_eq!(blobs.5, "{\\\"route\\\":\\\"r\\\"}");
    assert_eq!(
        store
            .get_evaluation("bg_aged")
            .unwrap()
            .unwrap()
            .notes
            .as_deref(),
        Some("settled"),
        "settlement provenance remains queryable after task blobs age"
    );
    let live_prompt: Option<String> = conn
        .query_row(
            "SELECT prompt FROM manager_task WHERE background_task_id='bg_live'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(live_prompt.as_deref(), Some("prompt"));

    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn consult_retention_waits_for_unsettled_attempts() {
    let (dir, store, conn) = fresh();
    conn.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('ct-recovering', 'verdict', 'manager', '/tmp', '{}', '{}', 'failed', 1, 10, '/tmp', 'fixture-project', 0, NULL)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO llm_attempt
         (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
           input_evidence_watermark,payload_digest,session_id,send_id,
           state,next_action_at,created_at)
         VALUES ('attempt-recovering','ct-recovering','verdict','fanout',0,'member',1,1,
                  0,'digest','session','send','canceling',20,2)",
        [],
    )
    .unwrap();

    assert_eq!(store.prune_terminal_consults(100, 10).unwrap(), 0);
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM consult WHERE consult_id='ct-recovering'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap(),
        1
    );

    conn.execute(
        "UPDATE llm_attempt SET state='failed' WHERE attempt_id='attempt-recovering'",
        [],
    )
    .unwrap();

    assert_eq!(store.prune_terminal_consults(100, 10).unwrap(), 1);

    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn consult_evidence_prune_survives_supersede_chains() {
    // consult_evidence carries a SELF-referencing FK ((consult_id, superseded_by) ->
    // (consult_id, unit_id)). A generic row-chunk pruner's LIMIT could split a supersede
    // pair - deleting the referenced row while its referrer survived - so with
    // foreign_keys=ON the DELETE would fail and abort the WHOLE retention pass every
    // cadence. The per-consult delete removes whole consults' evidence, matching the
    // unit of referential integrity.
    let (dir, store, conn) = fresh();

    conn.execute(
        "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, phase_epoch, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('ct_prune', 'verdict', 'primary', '/tmp', '{}', '{}', 'done', 0, 0, 1, 1000, '/tmp', 'fixture-project', 0, NULL)",
        [],
    )
    .unwrap();
    // A supersede chain: u1 (newer row) references u2. Insertion order satisfies the
    // immediate FK (referenced row first), and created_at order would make a chunk
    // pruner's LIMIT 1 hit the REFERENCED row (u2, created_at=10) before its referrer
    // (u1, created_at=20).
    conn.execute(
        "INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,superseded_by,producer_key,source_fingerprint,created_at)
         VALUES ('ct_prune','u2',2,'snippet','{}',NULL,'p2','f2',10)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,superseded_by,producer_key,source_fingerprint,created_at)
         VALUES ('ct_prune','u1',1,'snippet','{}','u2','p1','f1',20)",
        [],
    )
    .unwrap();

    // Terminal long ago, retention 0 days, limit 1: the OLD chunk shape would try to
    // delete u1 alone and abort on the FK; the per-consult shape deletes both rows of
    // the consult in one statement.
    let pruned = store
        .prune_consult_evidence(10_000_000_000, 0, 1)
        .expect("per-consult evidence prune must not trip the self-referencing FK");
    assert_eq!(
        pruned, 2,
        "both rows of the consult's chain are removed together"
    );
    assert_eq!(
        conn.query_row("SELECT count(*) FROM consult_evidence", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );

    // A NON-terminal consult's evidence is untouched by the same call.
    conn.execute(
        "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, phase_epoch, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('ct_live', 'verdict', 'primary', '/tmp', '{}', '{}', 'fanout', 0, 0, 1, 1000, '/tmp', 'fixture-project', 0, NULL)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,superseded_by,producer_key,source_fingerprint,created_at)
         VALUES ('ct_live','u1',1,'snippet','{}',NULL,'p1','f1',10)",
        [],
    )
    .unwrap();
    assert_eq!(
        store.prune_consult_evidence(10_000_000_000, 0, 10).unwrap(),
        0
    );

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn refire_lineage_preserves_the_source_row_and_evidence_while_referenced() {
    let (dir, store, conn) = fresh();
    conn.execute_batch(
        "INSERT INTO consult
           (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, phase_epoch, created_at, updated_at, terminal_reason, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES
           ('ct_refire_source', 'spec', 'primary', '/tmp', '{}', '{}', 'superseded', -1, 1, 1, 10, 'superseded by ct_refire_successor', '/tmp', 'fixture-project', 0, NULL),
           ('ct_refire_successor', 'spec', 'primary', '/tmp', '{}', '{}', 'failed', -1, 1, 2, 20, 'spec_round_failed', '/tmp', 'fixture-project', 0, NULL);
         INSERT INTO campaign
           (campaign_id,phase,round_cursor,terminal_outcome,created_at,updated_at)
         VALUES
           ('ct_refire_source','superseded',-1,'superseded by ct_refire_successor',1,10),
           ('ct_refire_successor','failed',-1,'spec_round_failed',2,20);
         UPDATE campaign SET refired_from='ct_refire_source'
         WHERE campaign_id='ct_refire_successor';
         INSERT INTO consult_evidence
           (consult_id,unit_id,unit_seq,kind,unit_json,superseded_by,
            producer_key,source_fingerprint,created_at)
          VALUES ('ct_refire_source','source-unit',1,'snippet','{}',NULL,'p','f',5);
          INSERT INTO llm_attempt
            (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,replacement_n,
              phase_epoch,input_evidence_watermark,payload_digest,session_id,
             send_id,state,next_action_at,created_at)
          VALUES
            ('at_refire_source','ct_refire_source','spec','classify',-1,'source',1,0,
              0,0,'source-digest','session','send-refire-source','superseded',0,1);
           INSERT INTO llm_attempt_body VALUES ('at_refire_source','{\\\"payload\\\":true}');",
    )
    .unwrap();

    assert_eq!(
        store.prune_consult_evidence(10_000_000_000, 0, 10).unwrap(),
        0,
        "a successor's lineage pointer keeps the source evidence inspectable"
    );
    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(10_000_000_000, 0, 10)
            .unwrap(),
        0,
        // Late-verdict recovery and parent-terminal cancellation can still read
        // frozen sends. A missing settled_at cannot prove the cancellation window has closed.
        "unknown settlement must keep the frozen request"
    );
    let source_payload: Option<String> = conn
        .query_row(
            "SELECT send_payload_json FROM llm_attempt_body WHERE attempt_id='at_refire_source'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        source_payload.as_deref(),
        Some("{\\\"payload\\\":true}"),
        "a missing settlement timestamp cannot prove the cancellation window closed"
    );

    assert_eq!(store.prune_terminal_consults(100, 10).unwrap(), 1);
    assert_eq!(
        conn.query_row(
            "SELECT COUNT(*) FROM consult WHERE consult_id='ct_refire_source'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap(),
        1,
        "the referenced source must outlive the successor's retention pass"
    );

    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn consult_retention_keeps_decision_bearing_campaigns_and_drains_the_rest() {
    // spec_decision rows are append-only (delete aborts) and cascade from the
    // campaign, so one decision-bearing expired campaign in the batch used to
    // abort the whole DELETE every pass and nothing ever pruned.
    let (dir, store, conn) = fresh();
    conn.execute_batch(
        "INSERT INTO consult
           (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('ct_decided', 'spec', 'manager', '/tmp', '{}', '{}', 'failed', 1, 10, '/tmp', 'fixture-project', 0, NULL),
                ('ct_plain', 'verdict', 'manager', '/tmp', '{}', '{}', 'done', 1, 10, '/tmp', 'fixture-project', 0, NULL);
         INSERT INTO campaign
           (campaign_id,phase,round_cursor,terminal_outcome,created_at,updated_at)
         VALUES ('ct_decided','failed',-1,'spec_round_failed',1,10);
         INSERT INTO spec_decision
           (campaign_id,round_index,seq,kind,edition,verdict,trigger,trajectory_json,
            novelty_rate,chair_supply_ids_json,payload_text,actor,created_at_ms,section_citations_json)
         VALUES ('ct_decided',0,0,'assessment','0123456789abcdef','CONTINUE',NULL,'[]',
                 NULL,'[]','','chair',5,'[]');",
    )
    .unwrap();

    assert_eq!(store.prune_terminal_consults(100, 10).unwrap(), 1);
    let survivors: Vec<String> = conn
        .prepare("SELECT consult_id FROM consult ORDER BY consult_id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(survivors, vec!["ct_decided".to_string()]);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM spec_decision", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        1,
        "the audit ledger is untouched"
    );

    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

fn park_policy_ask(store: &AlfonsoCoreStore) -> String {
    use prefrontal_core_store::policy_domain::{ParkPolicyAskInput, ParkPolicyAskResult};
    let parked = store
        .park_policy_ask(&ParkPolicyAskInput {
            domain: "approval".into(),
            gate_id: "gate-deploy".into(),
            subject_agent_id: "agent-subject".into(),
            subject_session_id: "ses-subject".into(),
            project_root: "/tmp/policy-park-project".into(),
            action_summary: "Run the deploy script".into(),
            asked_at_ms: 1,
        })
        .unwrap();
    let ParkPolicyAskResult::Open(ask) = parked else {
        panic!("a first park opens an ask: {parked:?}");
    };
    ask.request_id
}

fn count(conn: &Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |r| r.get(0)).unwrap()
}

/// An ordinary ask resolved after the policy ask: retention must still reach
/// it. It goes to a parent session, because asks to the person are never
/// deleted.
fn insert_resolved_ordinary_ask(conn: &Connection) {
    conn.execute(
        "INSERT INTO ask_requests
         (request_id,recipient_kind,asker_session_id,parent_session_id,question,blocking,asked_at,canceled_at,resolution_at)
         VALUES ('ask-ordinary','parent_session','ses-other','head','q',0,1,20,20)",
        [],
    )
    .unwrap();
}

/// A parked policy ask withdrawn instead of answered (agent retirement
/// withdraws a retired agent's open asks through `resolve_user_ask_by`) drops
/// its `policy_parked_ask` mapping with the withdrawal. That mapping's foreign
/// key has no ON DELETE action, so a mapping left behind made the retention
/// delete fail for the ask's whole chunk, on every pass. A policy ask goes to
/// the person, so retention keeps it and still deletes the ask behind it.
#[test]
fn a_withdrawn_policy_ask_drops_its_mapping_and_retention_keeps_it() {
    let (dir, store, conn) = fresh();
    let policy_ask = park_policy_ask(&store);
    store
        .resolve_user_ask_by(
            &policy_ask,
            "ses-subject",
            false,
            Some("the agent retired"),
            10,
        )
        .unwrap();
    assert_eq!(
        count(&conn, "SELECT count(*) FROM policy_parked_ask"),
        0,
        "the withdrawal drops the mapping"
    );
    insert_resolved_ordinary_ask(&conn);

    assert_eq!(store.prune_resolved_asks(100, 128).unwrap(), 1);
    assert_eq!(count(&conn, "SELECT count(*) FROM ask_requests"), 1);
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM ask_requests WHERE request_id<>'ask-ordinary'"
        ),
        1
    );
    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

/// A mapping that survived its ask's close anyway (a close path that does not
/// drop it, or a store written before withdrawals did) must not stop ask
/// retention. The policy ask goes to the person, so retention keeps it with
/// its mapping and deletes the ordinary ask resolved after it.
#[test]
fn a_leftover_policy_mapping_does_not_stop_ask_retention() {
    let (dir, store, conn) = fresh();
    let policy_ask = park_policy_ask(&store);
    conn.execute(
        "UPDATE ask_requests SET canceled_at=10,resolution_at=10,resolution='dismissed'
         WHERE request_id=?1",
        [&policy_ask],
    )
    .unwrap();
    insert_resolved_ordinary_ask(&conn);
    assert_eq!(count(&conn, "SELECT count(*) FROM policy_parked_ask"), 1);

    let first = store.prune_resolved_asks(100, 128);
    let remaining = count(&conn, "SELECT count(*) FROM ask_requests");
    assert!(
        matches!(first, Ok(1)) && remaining == 1,
        "ask retention is stuck behind the leftover policy mapping: {first:?}, \
         {remaining} asks remain"
    );
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM ask_requests WHERE request_id='ask-ordinary'"
        ),
        0
    );
    assert_eq!(count(&conn, "SELECT count(*) FROM policy_parked_ask"), 1);
    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

fn record_push_rows(store: &AlfonsoCoreStore, record_id: &str, presence_kind: &str) {
    for (sent_at, status) in [(2, "seal_unavailable:vault_timeout"), (3, "accepted")] {
        store
            .record_ask_push_delivery(&prefrontal_core_store::AskPushDelivery {
                ask_id: record_id.into(),
                device: "phone-a".into(),
                sent_at,
                kind: "delivery".into(),
                apns_status: status.into(),
                device_fingerprint: Some("fp-a".into()),
                device_name: Some("Phone".into()),
            })
            .unwrap();
    }
    store.next_push_event_stamp(record_id, 2).unwrap();
    store
        .record_presence_delivery(presence_kind, record_id, "agent-a", "phone", 2, None)
        .unwrap();
}

fn push_rows_left(conn: &Connection, record_id: &str) -> [(&'static str, i64); 3] {
    let rows = |table: &str, column: &str| -> i64 {
        conn.query_row(
            &format!("SELECT count(*) FROM {table} WHERE {column}=?1"),
            [record_id],
            |r| r.get(0),
        )
        .unwrap()
    };
    [
        ("ask_push_delivery", rows("ask_push_delivery", "ask_id")),
        ("push_event_stamp", rows("push_event_stamp", "record_id")),
        (
            "push_presence_delivery",
            rows("push_presence_delivery", "item_id"),
        ),
    ]
}

/// Push bookkeeping is written per pushed ask, and nothing reads it once the
/// ask is gone: retention deletes it with the ask. A live ask keeps its rows.
#[test]
fn ask_retention_deletes_the_asks_push_bookkeeping() {
    let (dir, store, conn) = fresh();
    for (id, resolved) in [("ask-pushed", Some(20)), ("ask-live", None)] {
        conn.execute(
            "INSERT INTO ask_requests
             (request_id,recipient_kind,asker_session_id,parent_session_id,question,blocking,asked_at,canceled_at,resolution_at)
             VALUES (?1,'parent_session','ses','head','q',0,1,?2,?2)",
            params![id, resolved],
        )
        .unwrap();
        record_push_rows(&store, id, "ask");
    }

    assert_eq!(store.prune_resolved_asks(100, 128).unwrap(), 1);
    let left = push_rows_left(&conn, "ask-pushed");
    assert!(
        left.iter().all(|(_, rows)| *rows == 0),
        "the ask is gone but its push bookkeeping stays: {left:?}"
    );
    assert_eq!(
        push_rows_left(&conn, "ask-live"),
        [
            ("ask_push_delivery", 2),
            ("push_event_stamp", 1),
            ("push_presence_delivery", 1)
        ]
    );
    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

/// A single notice push is keyed `notice-{id}`; notice retention deletes those
/// rows with the notice. Summary-push receipts (`notice-summary`, shared by
/// every pass) go once they are older than the deletion horizon, unless a
/// retry is still due.
#[test]
fn notice_retention_deletes_the_notices_push_bookkeeping() {
    const DAY: i64 = 24 * 60 * 60 * 1000;
    let (dir, store, conn) = fresh();
    let now = 100 * DAY;
    let mut ids = Vec::new();
    for expired_at in [now - 31 * DAY, now - DAY] {
        conn.execute(
            "INSERT INTO user_notice(sender_kind,sender_id,subject_agent_id,requested_severity,
                 delivered_severity,title,created_at,updated_at,expired_at)
             VALUES ('agent','head','head','attention','attention','t',0,0,?1)",
            [expired_at],
        )
        .unwrap();
        let id = conn.last_insert_rowid();
        record_push_rows(&store, &format!("notice-{id}"), "notice");
        ids.push(id);
    }
    for (device, sent_at) in [
        ("old", now - 31 * DAY),
        ("retrying", now - 31 * DAY),
        ("recent", now - DAY),
    ] {
        store
            .record_ask_push_delivery(&prefrontal_core_store::AskPushDelivery {
                ask_id: "notice-summary".into(),
                device: device.into(),
                sent_at,
                kind: "notice_summary".into(),
                apns_status: "accepted".into(),
                device_fingerprint: Some(format!("fp-{device}")),
                device_name: None,
            })
            .unwrap();
    }
    conn.execute(
        "UPDATE ask_push_delivery SET retry_due_at=?1 WHERE ask_id='notice-summary' AND device='retrying'",
        [now],
    )
    .unwrap();

    store.delete_expired_user_notices(now).unwrap();
    let deleted = push_rows_left(&conn, &format!("notice-{}", ids[0]));
    assert!(
        deleted.iter().all(|(_, rows)| *rows == 0),
        "the notice is gone but its push bookkeeping stays: {deleted:?}"
    );
    assert_eq!(
        push_rows_left(&conn, &format!("notice-{}", ids[1])),
        [
            ("ask_push_delivery", 2),
            ("push_event_stamp", 1),
            ("push_presence_delivery", 1)
        ]
    );
    let summary: Vec<String> = conn
        .prepare(
            "SELECT device FROM ask_push_delivery WHERE ask_id='notice-summary' ORDER BY device",
        )
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(summary, ["recent", "retrying"]);
    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}
