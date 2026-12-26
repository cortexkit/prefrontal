use super::*;

const MINUTE: i64 = 60_000;
const DAY: i64 = 86_400_000;

#[test]
fn every_system_producer_prefix_has_a_label() {
    let (_scratch, store) = store("system-prefix-labels");
    for producer in SystemNoticePrefix::ALL {
        let key = producer.key("coverage");
        let id = store
            .with_conn(|conn| reconcile_conn(conn, &key, None, true, &content("attention"), 10))
            .unwrap()
            .unwrap();
        let notice = store.get_user_notice(id).unwrap().unwrap();
        assert!(notice.prefix_label().is_some(), "missing label for {key}");
    }
}

pub(super) fn store(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new(label);
    let descriptor = crate::dev_descriptor(label, scratch.join("store.db").to_string_lossy());
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    (scratch, store)
}

pub(super) fn content(severity: &str) -> UserNoticeContent {
    UserNoticeContent {
        title: "fixture".into(),
        body: None,
        severity: severity.into(),
        key: None,
        attachments: None,
    }
}

fn ask(store: &AlfonsoCoreStore, id: &str, head: Option<&str>) {
    store.with_conn(|c| c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,head_agent_id,asker_agent_id)
        VALUES(?1,'user','session','fixture',0,?2,'head-a')", params![id, head])).unwrap();
}

#[test]
fn decision_wait_skips_startup_backlog_and_keeps_start_across_restart() {
    let (scratch, store) = store("decision-wait-startup");
    let content = content("attention");
    for id in ["ask_old", "ask_boundary", "ask_new"] {
        ask(&store, id, Some("head-a"));
    }
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE ask_requests SET asked_at=?1 WHERE request_id='ask_boundary'",
                [MINUTE],
            )?;
            c.execute(
                "UPDATE ask_requests SET asked_at=?1 WHERE request_id='ask_new'",
                [2 * MINUTE],
            )
        })
        .unwrap();
    assert!(store
        .scan_user_notice_decision_wait(4 * MINUTE, 3 * MINUTE, &Default::default(), &content)
        .unwrap()
        .is_empty());
    assert_eq!(store.with_read(decision_start).unwrap(), Some(4 * MINUTE));
    drop(store);
    let descriptor = crate::dev_descriptor(
        "decision-wait-startup",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = AlfonsoCoreStore::open(&descriptor).unwrap();
    let ids = store
        .scan_user_notice_decision_wait(6 * MINUTE, 3 * MINUTE, &Default::default(), &content)
        .unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(
        store
            .get_user_notice(ids[0])
            .unwrap()
            .unwrap()
            .key
            .as_deref(),
        Some("decision_wait:ask_new")
    );
    let changes = store.with_conn(|c| Ok(c.total_changes())).unwrap();
    for now in [7 * MINUTE, 8 * MINUTE, 75 * DAY] {
        assert!(store
            .scan_user_notice_decision_wait(now, 3 * MINUTE, &Default::default(), &content)
            .unwrap()
            .is_empty());
        assert_eq!(store.with_read(decision_start).unwrap(), Some(4 * MINUTE));
        assert!(store
            .get_user_notice_by_key("system", "system", "decision_wait:ask_old")
            .unwrap()
            .is_none());
        assert!(store
            .get_user_notice_by_key("system", "system", "decision_wait:ask_boundary")
            .unwrap()
            .is_none());
    }
    assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), changes);
    assert_eq!(
        store
            .with_read(
                |c| c.query_row("SELECT count(*) FROM user_notice", [], |r| r
                    .get::<_, i64>(0))
            )
            .unwrap(),
        1
    );
}

#[test]
fn decision_wait_startup_guard_still_resolves_preexisting_notices() {
    let (_scratch, store) = store("decision-wait-startup-existing");
    ask(&store, "ask_old", Some("head-a"));
    let content = content("attention");
    let id = store
        .with_conn(|c| {
            reconcile_conn(
                c,
                "decision_wait:ask_old",
                Some("head-a"),
                true,
                &content,
                1,
            )
        })
        .unwrap()
        .unwrap();
    assert!(store
        .scan_user_notice_decision_wait(4 * MINUTE, 3 * MINUTE, &Default::default(), &content)
        .unwrap()
        .is_empty());
    let row = store.get_user_notice(id).unwrap().unwrap();
    assert_eq!(row.updated_at, 1);
    assert_eq!(row.resolved_at, None);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE ask_requests SET answered_at=?1 WHERE request_id='ask_old'",
                [5 * MINUTE],
            )
        })
        .unwrap();
    assert!(store
        .scan_user_notice_decision_wait(5 * MINUTE, 3 * MINUTE, &Default::default(), &content)
        .unwrap()
        .is_empty());
    assert_eq!(
        store.get_user_notice(id).unwrap().unwrap().resolved_at,
        Some(5 * MINUTE)
    );
}

#[test]
fn decision_wait_uses_creation_clock_and_head_not_worker_attribution() {
    let (_scratch, store) = store("decision-wait-clock");
    ask(&store, "ask_0123456789abcdef", Some("head-a"));
    ask(&store, "ask_worker", None);
    store.with_conn(|c| c.execute("UPDATE ask_requests SET head_agent_id='head-a',task_id='worker-task' WHERE request_id='ask_worker'",[])).unwrap();
    ask(&store, "ask_worker_scope", Some("head-a"));
    store.with_conn(|c| c.execute_batch("UPDATE ask_requests SET asker_session_id='worker-session' WHERE request_id='ask_worker_scope';
        INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,created_at,updated_at)
        VALUES('0123456789abcdef0123456789abcdef','worker',1,'broca','worker-task','worker-session',0,0);")).unwrap();
    ask(&store, "ask_auto", Some("head-a"));
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE ask_requests SET auto_proceeded_at=1 WHERE request_id='ask_auto'",
                [],
            )
        })
        .unwrap();
    let content = content("attention");
    assert!(store
        .scan_user_notice_decision_wait(0, 180 * MINUTE, &Default::default(), &content)
        .unwrap()
        .is_empty());
    assert!(store
        .scan_user_notice_decision_wait(180 * MINUTE, 180 * MINUTE, &Default::default(), &content)
        .unwrap()
        .is_empty());
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE ask_requests SET question='edited' WHERE request_id='ask_0123456789abcdef'",
                [],
            )
        })
        .unwrap();
    let ids = store
        .scan_user_notice_decision_wait(
            180 * MINUTE + 1,
            180 * MINUTE,
            &Default::default(),
            &content,
        )
        .unwrap();
    assert_eq!(ids.len(), 1);
    let row = store.get_user_notice(ids[0]).unwrap().unwrap();
    assert_eq!(
        row.key.as_deref(),
        Some("decision_wait:ask_0123456789abcdef")
    );
    assert_eq!(row.subject_agent_id.as_deref(), Some("head-a"));
    assert_eq!(row.delivered_severity, "attention");
    assert_eq!(store.with_read(|c| c.query_row("SELECT count(*) FROM user_notice WHERE subject_agent_id='head-a' AND state='unread' AND expired_at IS NULL AND delivered_severity IN ('attention','urgent')", [], |r| r.get::<_, i64>(0))).unwrap(), 1);
}

#[test]
fn decision_wait_raises_only_for_asks_not_kept_for_later() {
    use crate::ask::KeepForLaterChange;

    let (_scratch, store) = store("decision-wait-kept");
    let content = content("attention");
    store
        .scan_user_notice_decision_wait(0, MINUTE, &Default::default(), &content)
        .unwrap();
    ask(&store, "ask_kept", Some("head-a"));
    ask(&store, "ask_waiting", Some("head-a"));
    store
        .set_ask_keep_for_later("ask_kept", KeepForLaterChange::Keep(None), 1)
        .unwrap();

    let ids = store
        .scan_user_notice_decision_wait(2 * MINUTE, MINUTE, &Default::default(), &content)
        .unwrap();
    assert_eq!(ids.len(), 1, "a kept ask must not raise a notice");
    let notice = store.get_user_notice(ids[0]).unwrap().unwrap();
    assert_eq!(notice.key.as_deref(), Some("decision_wait:ask_waiting"));
}

#[test]
fn decision_wait_resolves_an_open_notice_when_its_ask_is_kept_for_later() {
    use crate::ask::KeepForLaterChange;

    let (_scratch, store) = store("decision-wait-kept-end");
    let content = content("attention");
    store
        .scan_user_notice_decision_wait(0, MINUTE, &Default::default(), &content)
        .unwrap();
    ask(&store, "ask_waiting", Some("head-a"));
    let ids = store
        .scan_user_notice_decision_wait(2 * MINUTE, MINUTE, &Default::default(), &content)
        .unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(
        store.get_user_notice(ids[0]).unwrap().unwrap().resolved_at,
        None
    );

    store
        .set_ask_keep_for_later(
            "ask_waiting",
            KeepForLaterChange::Keep(None),
            2 * MINUTE + 1,
        )
        .unwrap();
    assert!(store
        .scan_user_notice_decision_wait(3 * MINUTE, MINUTE, &Default::default(), &content)
        .unwrap()
        .is_empty());
    assert_eq!(
        store.get_user_notice(ids[0]).unwrap().unwrap().resolved_at,
        Some(3 * MINUTE)
    );
}

#[test]
fn decision_wait_resolves_answer_cancel_and_auto_proceed() {
    let (_scratch, store) = store("decision-wait-end");
    assert!(store
        .scan_user_notice_decision_wait(0, MINUTE, &Default::default(), &content("attention"))
        .unwrap()
        .is_empty());
    for (id, column) in [
        ("ask_answer", "answered_at"),
        ("ask_cancel", "canceled_at"),
        ("ask_auto", "auto_proceeded_at"),
    ] {
        ask(&store, id, Some("head-a"));
        let ids = store
            .scan_user_notice_decision_wait(
                2 * MINUTE,
                MINUTE,
                &Default::default(),
                &content("attention"),
            )
            .unwrap();
        assert_eq!(ids.len(), 1);
        store
            .with_conn(|c| {
                c.execute(
                    &format!("UPDATE ask_requests SET {column}=1 WHERE request_id=?1"),
                    [id],
                )
            })
            .unwrap();
        assert!(store
            .scan_user_notice_decision_wait(
                3 * MINUTE,
                MINUTE,
                &Default::default(),
                &content("attention")
            )
            .unwrap()
            .is_empty());
        assert_eq!(
            store.get_user_notice(ids[0]).unwrap().unwrap().resolved_at,
            Some(3 * MINUTE)
        );
    }
}

#[test]
fn decision_wait_rescans_preserve_read_dismissed_and_expired_until_recurrence() {
    let (_scratch, store) = store("decision-wait-rescan");
    ask(&store, "ask_read", Some("head-a"));
    ask(&store, "ask_dismiss", Some("head-a"));
    let content = content("attention");
    assert!(store
        .scan_user_notice_decision_wait(0, MINUTE, &Default::default(), &content)
        .unwrap()
        .is_empty());
    let ids = store
        .scan_user_notice_decision_wait(2 * MINUTE, MINUTE, &Default::default(), &content)
        .unwrap();
    assert_eq!(ids.len(), 2);
    store.with_conn(|c| c.execute("UPDATE user_notice SET state=CASE WHEN key='decision_wait:ask_read' THEN 'read' ELSE 'dismissed' END,
        read_at=120000,dismissed_at=CASE WHEN key='decision_wait:ask_dismiss' THEN 120000 END", [])).unwrap();
    let originals: Vec<_> = ids
        .iter()
        .map(|id| store.get_user_notice(*id).unwrap().unwrap())
        .collect();
    for now in [3 * MINUTE, 4 * MINUTE, 5 * MINUTE] {
        assert!(store
            .scan_user_notice_decision_wait(now, MINUTE, &Default::default(), &content)
            .unwrap()
            .is_empty());
        for row in &originals {
            assert_eq!(store.get_user_notice(row.id).unwrap().as_ref(), Some(row));
        }
    }
    for day in [31, 61, 75] {
        store.expire_user_notices(day * DAY).unwrap();
        store.delete_expired_user_notices(day * DAY).unwrap();
        let changes = store.with_conn(|c| Ok(c.total_changes())).unwrap();
        assert!(store
            .scan_user_notice_decision_wait(day * DAY, MINUTE, &Default::default(), &content)
            .unwrap()
            .is_empty());
        assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), changes);
        for row in &originals {
            let held = store.get_user_notice(row.id).unwrap().unwrap();
            assert_eq!(held.updated_at, row.updated_at);
            assert_eq!(held.state, row.state);
            assert_eq!(held.update_count, 1);
            assert!(held.expired_at.is_some());
        }
    }
    store
        .with_conn(|c| c.execute("UPDATE ask_requests SET canceled_at=?1", [75 * DAY]))
        .unwrap();
    store
        .scan_user_notice_decision_wait(75 * DAY, MINUTE, &Default::default(), &content)
        .unwrap();
    assert!(store
        .get_user_notice(ids[0])
        .unwrap()
        .unwrap()
        .resolved_at
        .is_some());
    store.delete_expired_user_notices(104 * DAY).unwrap();
    assert!(store.get_user_notice(ids[0]).unwrap().is_some());
    store
        .with_conn(|c| c.execute("UPDATE ask_requests SET canceled_at=NULL", []))
        .unwrap();
    assert_eq!(
        store
            .scan_user_notice_decision_wait(104 * DAY, MINUTE, &Default::default(), &content)
            .unwrap()
            .len(),
        2
    );
    for id in ids {
        let row = store.get_user_notice(id).unwrap().unwrap();
        assert_eq!(row.state, "unread");
        assert_eq!(row.update_count, 2);
        assert_eq!(row.expired_at, None);
        assert_eq!(row.resolved_at, None);
    }
    assert!(store
        .schedule_user_notice_attention(|| 104 * DAY)
        .unwrap()
        .is_some());
    assert_eq!(
        store
            .with_read(|c| c
                .query_row("SELECT count(*) FROM user_notice_send_charge", [], |r| r
                    .get::<_, i64>(0)))
            .unwrap(),
        0
    );
}

#[test]
fn system_key_alphabet_accepts_native_ids_and_refuses_invalid_ids() {
    for key in [
        "decision_wait:ask_0123456789abcdef",
        "runner:broca",
        "host:provider_0123456789abcdef",
    ] {
        assert!(valid_system_notice_key(key));
    }
    for key in ["", "host:a/b", &"x".repeat(129), "host:é"] {
        assert!(!valid_system_notice_key(key));
    }
}

#[test]
fn fill_inserts_values_once_and_keeps_unknown_placeholders() {
    assert_eq!(
        fill_text(
            "{agent} asks {question} {unknown} {",
            &[("agent", "ALF"), ("question", "{agent}?")]
        ),
        "ALF asks {agent}? {unknown} {"
    );
    assert_eq!(clip("abcdef", 4), "abc\u{2026}");
    assert_eq!(clip("  abc  ", 4), "abc");
}

#[test]
fn decision_wait_notice_names_its_agent_and_question() {
    let (_scratch, store) = store("decision-wait-text");
    let template = UserNoticeContent {
        title: "{agent} has waited 3 hours for your answer".into(),
        body: Some("{question}".into()),
        severity: "attention".into(),
        key: None,
        attachments: None,
    };
    assert!(store
        .scan_user_notice_decision_wait(0, MINUTE, &Default::default(), &template)
        .unwrap()
        .is_empty());
    ask(&store, "ask_text", Some("head-a"));
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE ask_requests SET asked_at=1, question='Ship {agent} today?'
                 WHERE request_id='ask_text'",
                [],
            )
        })
        .unwrap();
    let ids = store
        .scan_user_notice_decision_wait(2 * MINUTE, MINUTE, &Default::default(), &template)
        .unwrap();
    assert_eq!(ids.len(), 1);
    let (title, body): (String, Option<String>) = store
        .with_read(|c| {
            c.query_row(
                "SELECT title, body FROM user_notice WHERE id=?1",
                [ids[0]],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap();
    // The fixture head has no registry name, so the notice falls back to its id.
    assert_eq!(title, "head-a has waited 3 hours for your answer");
    assert_eq!(body.as_deref(), Some("Ship {agent} today?"));
}

#[test]
fn quiet_hours_take_back_only_a_reminder_that_was_not_sent() {
    let (_scratch, store) = store("decision-wait-quiet");
    let content = content("attention");
    let (awake, quiet) = (HashSet::new(), HashSet::from(["head-a".to_owned()]));
    assert!(store
        .scan_user_notice_decision_wait(0, MINUTE, &awake, &content)
        .unwrap()
        .is_empty());
    for id in ["ask_sent", "ask_read", "ask_unsent"] {
        ask(&store, id, Some("head-a"));
    }
    ask(&store, "ask_elsewhere", Some("head-b"));
    assert_eq!(
        store
            .scan_user_notice_decision_wait(2 * MINUTE, MINUTE, &awake, &content)
            .unwrap()
            .len(),
        4
    );
    store
        .with_conn(|c| {
            c.execute_batch(
                "UPDATE user_notice SET last_pushed_severity='attention' WHERE key='decision_wait:ask_sent';
                 UPDATE user_notice SET state='read', read_at=120000 WHERE key='decision_wait:ask_read';",
            )
        })
        .unwrap();
    let open = |id: &str| {
        store
            .get_user_notice_by_key("system", "system", &format!("decision_wait:{id}"))
            .unwrap()
            .unwrap()
            .resolved_at
            .is_none()
    };
    assert!(store
        .scan_user_notice_decision_wait(3 * MINUTE, MINUTE, &quiet, &content)
        .unwrap()
        .is_empty());
    assert!(open("ask_sent") && open("ask_read") && open("ask_elsewhere"));
    assert!(!open("ask_unsent"));

    // An answer still ends its reminder during quiet hours.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE ask_requests SET answered_at=1 WHERE request_id='ask_sent'",
                [],
            )
        })
        .unwrap();
    assert!(store
        .scan_user_notice_decision_wait(4 * MINUTE, MINUTE, &quiet, &content)
        .unwrap()
        .is_empty());
    assert!(!open("ask_sent"));

    let raised = store
        .scan_user_notice_decision_wait(5 * MINUTE, MINUTE, &awake, &content)
        .unwrap();
    assert_eq!(raised.len(), 1);
    assert!(open("ask_unsent"));
}

#[test]
fn finished_import_summary_is_resolved_a_week_after_the_import_ends() {
    let (_scratch, store) = store("import-summary-settled");
    let ended = 10 * DAY;
    store
        .with_conn(|c| {
            c.execute_batch(&format!(
                "INSERT INTO import_run(import_id,request_key,body_digest,frozen_projects_json,state,
                     started_at_ms,ended_at_ms,terminal_count)
                 VALUES ('imp_done','key-done','digest','[]','done',1,{ended},1),
                        ('imp_resumed','key-resumed','digest','[]','running',1,NULL,1);"
            ))?;
            for import in ["imp_done", "imp_resumed"] {
                crate::user_notice::send_system_attention_notice_with_subject_conn(
                    c,
                    None,
                    &import_end_notice_key(import, 1),
                    "fixture",
                    || ended,
                )?;
            }
            Ok(())
        })
        .unwrap();
    let summary = |import: &str| {
        store
            .get_user_notice_by_key("system", "system", &import_end_notice_key(import, 1))
            .unwrap()
            .unwrap()
    };
    let week = 7 * DAY;
    assert_eq!(
        store
            .resolve_settled_import_end_notices(ended + week - 1)
            .unwrap(),
        0
    );
    assert_eq!(summary("imp_done").resolved_at, None);
    assert_eq!(
        store
            .resolve_settled_import_end_notices(ended + week)
            .unwrap(),
        1
    );
    let settled = summary("imp_done");
    assert_eq!(settled.resolved_at, Some(ended + week));
    assert_eq!(settled.resolution.as_deref(), Some(IMPORT_SUMMARY_SETTLED));
    // A resumed import is running again; its earlier summary waits for the next end.
    assert_eq!(summary("imp_resumed").resolved_at, None);
    assert_eq!(
        store
            .resolve_settled_import_end_notices(ended + week)
            .unwrap(),
        0
    );

    // Resolved, the summary is removed by ordinary retention.
    store.expire_user_notices(ended + 2 * week).unwrap();
    store
        .delete_expired_user_notices(ended + 2 * week + 30 * DAY)
        .unwrap();
    assert!(store
        .get_user_notice_by_key("system", "system", &import_end_notice_key("imp_done", 1))
        .unwrap()
        .is_none());
    assert!(store
        .get_user_notice_by_key("system", "system", &import_end_notice_key("imp_resumed", 1))
        .unwrap()
        .is_some());
}
