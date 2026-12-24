//! The module's retention cadence removes rows nothing reads any more, and
//! keeps them as long as a reader may still need them.

use prefrontal_core_store::entorhinal_session_sync::{EntorhinalSyncOutcome, EphemeralSessionKind};

const DAY_MS: i64 = 24 * 60 * 60 * 1_000;

fn count(rt: &crate::manager_runtime::ManagerRuntime, sql: &str, key: &str) -> i64 {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .query_row(sql, [key], |row| row.get(0))
        .unwrap()
}

#[test]
fn legacy_core_absence_leaves_terminal_bindings_without_pruning_other_rows() {
    use prefrontal_core_store::runner_head::RunnerHeadBinding;
    use serde_json::json;

    let rt = crate::manager_runtime::tests::runtime();
    let agent = "ended-head";
    let binding = RunnerHeadBinding {
        agent_id: agent.into(),
        runner_module: "runner".into(),
        harness: "opencode".into(),
        native_session: "ended-session".into(),
        project_root: "/project".into(),
        model: json!({"provider":"test","model":"m"}),
        plan: json!({}),
        plan_identity: "test-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    rt.store
        .register_inbox_test_head(agent, &binding.harness, &binding.native_session)
        .unwrap();
    rt.store.record_runner_head_plan(&binding, 1).unwrap();
    rt.store
        .mark_runner_head_adopted(agent, &binding.plan_identity, 2)
        .unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    for provider in [
        prefrontal_core::LEGACY_MODULE_ID,
        "callosum",
        "prefrontal:dependency:plexus",
    ] {
        conn.execute(
            "INSERT INTO runner_head_provider_absence (agent_id, provider, absent_since_ms) VALUES (?1, ?2, 1)",
            [agent, provider],
        ).unwrap();
    }
    conn.execute(
        "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=3 WHERE agent_id=?1",
        [agent],
    )
    .unwrap();
    assert!(rt.store.runner_head_binding(agent).unwrap().is_none());

    rt.run_retention_maintenance(4);

    let rows = rt.store.typed_runner_head_provider_absence(agent).unwrap();
    assert_eq!(
        rows.keys().map(String::as_str).collect::<Vec<_>>(),
        ["callosum", "prefrontal:dependency:plexus"]
    );
}

/// Every sidekick, gather and consult session core registers with
/// Entorhinal gets a row in `entorhinal_ephemeral_session`, beside the
/// thirty-day registration receipt in `agent_registered_work_session`. Once
/// the session's end has settled, both rows go when the receipt's thirty
/// days are over.
#[test]
fn settled_ephemeral_session_rows_leave_with_their_registration_receipt() {
    let rt = crate::manager_runtime::tests::runtime();
    rt.store.prepare_deferred_migration_indexes().unwrap();
    let now = 100 * DAY_MS;
    let registered = now - 40 * DAY_MS;
    let session = "alfonso:sidekick-lane-old";
    rt.store
        .record_entorhinal_ephemeral_session(
            session,
            EphemeralSessionKind::Sidekick,
            "an-earlier-core-process",
            registered,
        )
        .unwrap();
    rt.store
        .mark_entorhinal_ephemeral_finished(session, registered + 60_000)
        .unwrap();
    rt.store
        .record_entorhinal_ephemeral_outcome(
            session,
            &EntorhinalSyncOutcome::Ended {
                ended_at_ms: registered + 61_000,
            },
            None,
            registered + 61_000,
        )
        .unwrap();
    rt.store
        .record_agent_work_session(session, registered)
        .unwrap();

    rt.run_retention_maintenance(now);

    // Control: the retention cadence ran and dropped the sibling receipt.
    assert_eq!(
        count(
            &rt,
            "SELECT COUNT(*) FROM agent_registered_work_session WHERE session=?1",
            session
        ),
        0,
        "the registration receipt is past its thirty days"
    );
    assert_eq!(
        count(
            &rt,
            "SELECT COUNT(*) FROM entorhinal_ephemeral_session WHERE session=?1",
            session
        ),
        0,
        "a forty-day-old ephemeral session whose end settled is still stored"
    );
}

/// The excerpts of tool results that a self-diagnosis keeps leave with the regular
/// pass. A scan deletes them too, but nobody may ever ask for another one.
#[test]
fn tool_result_excerpts_leave_without_another_diagnosis() {
    let rt = crate::manager_runtime::tests::runtime();
    rt.store.prepare_deferred_migration_indexes().unwrap();
    let now = 100 * DAY_MS;
    let hit = prefrontal_core_store::diagnostics::ToolDumpHit {
        event_id: "1".into(),
        tool: "inbox".into(),
        session_id: "s".into(),
        time_ms: now - 8 * DAY_MS,
        excerpt: "private words".into(),
    };
    rt.store
        .diagnostics_save_tool_scan("fixture", "{}", &[hit], 0, false)
        .unwrap();
    rt.run_retention_maintenance(now);
    assert!(rt.store.diagnostics_tool_dumps(0).unwrap().is_empty());
}

/// Each relayed read a sidekick task's program makes is stored in
/// `sidekick_relay_read` for the task's citation check. The thirty-day
/// sidekick retention deletes the request row, its task sessions through the
/// cascade, and its relay reads, which have no foreign key to cascade
/// through.
#[test]
fn relay_reads_leave_with_their_pruned_sidekick_request() {
    let rt = crate::manager_runtime::tests::runtime();
    let now = 100 * DAY_MS;
    let ended = now - 31 * DAY_MS;
    rt.store
        .record_agent_sidekick_work("sk_old", "agent", "old request", ended - DAY_MS)
        .unwrap();
    rt.store
        .bind_agent_sidekick_task_session("sk_old", 1, "lane-session", "null")
        .unwrap();
    for run in ["run-1", "run-2"] {
        rt.store
            .record_sidekick_relay_read(
                "sk_old",
                1,
                run,
                r#"[{"path":"src/lib.rs","start":1,"end":400}]"#,
            )
            .unwrap();
    }
    rt.store
        .finish_agent_sidekick_work("sk_old", "answered", ended)
        .unwrap();
    // A request that ended yesterday keeps its reads.
    rt.store
        .record_agent_sidekick_work("sk_recent", "agent", "recent request", now - 2 * DAY_MS)
        .unwrap();
    rt.store
        .record_sidekick_relay_read("sk_recent", 1, "run-3", "[]")
        .unwrap();
    rt.store
        .finish_agent_sidekick_work("sk_recent", "answered", now - DAY_MS)
        .unwrap();

    rt.run_retention_maintenance(now);

    // Control: the request itself is gone.
    assert_eq!(
        count(
            &rt,
            "SELECT COUNT(*) FROM agent_sidekick_work WHERE request_id=?1",
            "sk_old"
        ),
        0,
        "the sidekick request is past its thirty days"
    );
    assert_eq!(
        rt.store.sidekick_relay_reads("sk_old", 1).unwrap(),
        Vec::<String>::new(),
        "relay reads of a pruned sidekick request are still stored"
    );
    assert_eq!(
        rt.store.sidekick_relay_reads("sk_recent", 1).unwrap(),
        ["[]"]
    );
}

/// A room post that must wake a head leaves a row in
/// `inbox_room_mandatory_post`. Delivery only reads rows above the member's
/// `max(ack_cursor, inbox_delivered_seq)` (`inbox/fold.rs` `mandatory_posts`),
/// so a row at or below that cursor is spent, and the retention cadence
/// deletes it.
#[test]
fn spent_mandatory_room_post_rows_leave_once_the_head_read_past_them() {
    use prefrontal_core_store::inbox::InboxTarget;

    let rt = crate::manager_runtime::tests::runtime();
    rt.store
        .register_inbox_test_head("head", "opencode", "session-head")
        .unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    // A meeting with 600 posts the head has not read; four of them wake it.
    conn.execute_batch(
        "INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
            min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
            max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at)
         VALUES('room','meeting','room','opencode','chair','active',1,0,0,0,0,7200000,'start_without',1,1,1);
         INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,
            inbox_backfill_seq,inbox_backfill_through_seq,member_key)
         VALUES('room','opencode','session-head','head','member','accepted',1,1,0,600,'agent:4:head');
         WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<600)
         INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at)
         SELECT 'room',x,'post','agent','{\"text\":\"ordinary history\"}',1 FROM n;
         UPDATE room_events SET body_json='{\"text\":\"@all meeting announcement\"}' WHERE seq=2;
         UPDATE room_events SET body_json='{\"urgent\":true,\"text\":\"urgent\"}' WHERE seq=3;
         UPDATE room_events SET body_json='{\"mentions\":[{\"harness\":\"opencode\",\"sessionId\":\"session-head\"}]}' WHERE seq=4;",
    )
    .unwrap();
    let target = InboxTarget::Head("head".into());
    while rt.store.inbox_backfill_room_facts(&target).unwrap() > 0 {}
    let rows = || -> i64 {
        conn.query_row(
            "SELECT COUNT(*) FROM inbox_room_mandatory_post WHERE room_id='room' AND agent_id='head'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    };
    assert!(rows() > 0, "the waking posts are recorded");

    // The head reads the whole room: every recorded post is now behind its cursor.
    conn.execute(
        "UPDATE room_members SET ack_cursor=600, inbox_delivered_seq=600 WHERE room_id='room'",
        [],
    )
    .unwrap();
    rt.run_retention_maintenance(100 * DAY_MS);

    assert_eq!(
        rows(),
        0,
        "rows behind the head's read cursor are never read again but are still stored"
    );
}

/// Each shared-room post leaves an approved row in `room_hub_recipient` for
/// every head it was queued for. The retention cadence deletes it once the head
/// has read past the post.
#[test]
fn approved_shared_room_recipients_leave_once_the_head_read_past_them() {
    let rt = crate::manager_runtime::tests::runtime();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute_batch(
        "INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,
            ack_cursor,member_key)
         VALUES('room','opencode','session-head','head','member','accepted',1,1,1,'agent:4:head');
         INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at)
         VALUES('room',1,'post','agent','{}',1),('room',2,'post','agent','{}',1);
         INSERT INTO room_hub_recipient(room_id,seq,agent_id,hub_seq,posted_at,deferred_at,
            wake,break_through,urgent,urgent_user_mention,status)
         SELECT 'room',seq,'head',seq,1,1,0,0,0,0,'approved' FROM room_events WHERE room_id='room';",
    )
    .unwrap();
    rt.run_retention_maintenance(100 * DAY_MS);
    let left: Vec<i64> = conn
        .prepare("SELECT seq FROM room_hub_recipient")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(left, [2], "only the unread post keeps its row");
}
