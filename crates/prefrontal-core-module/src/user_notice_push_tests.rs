use super::*;
use crate::test_runtime::push_redispatch::plaintext;

#[tokio::test]
async fn system_stall_minute_pass_schedules_attention_and_resolves_without_withdrawal() {
    let rig = rig("system-stall", &[("phone-a", "A")]).await;
    acknowledge(&rig, "phone-a").await;
    let conn = rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap();
    conn.execute("INSERT INTO owned_execution_stall(kind,execution_id,owner,stalled_since_ms,movement_at_ms,last_notice_at_ms,notice_count,reason)
        VALUES('task','bg_dispatch_stalled','head-a',0,0,0,1,'no_movement')", []).unwrap();
    assert_eq!(
        rig.manager.run_user_notice_push_pass_when_due(|| 0).await,
        0
    );
    conn.execute("UPDATE owned_execution_stall SET notice_count=2", [])
        .unwrap();
    assert_eq!(
        rig.manager
            .run_user_notice_push_pass_when_due(|| 59_999)
            .await,
        0
    );
    assert_eq!(
        rig.manager
            .run_user_notice_push_pass_when_due(|| 60_000)
            .await,
        1
    );
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    let request = sent[0].request().unwrap();
    assert_eq!(request["params"]["kind"], "notice");
    assert_eq!(request["params"]["interruption_level"], "active");
    let row = rig
        .manager
        .store
        .get_user_notice_by_key("system", "system", "exec:task:bg_dispatch_stalled")
        .unwrap()
        .unwrap();
    assert_eq!(row.delivered_severity, "attention");
    assert_eq!(row.subject_agent_id, None);
    assert_eq!(plaintext(&sent[0])["noticeId"], row.id);
    conn.execute(
        "UPDATE user_notice SET state='read',read_at=60001 WHERE id=?1",
        [row.id],
    )
    .unwrap();
    for minute in 2..5 {
        assert_eq!(
            rig.manager
                .run_user_notice_push_pass_when_due(|| minute * 60_000)
                .await,
            0
        );
        let current = rig.manager.store.get_user_notice(row.id).unwrap().unwrap();
        assert_eq!(current.state, "read");
        assert_eq!(current.updated_at, row.updated_at);
        assert_eq!(current.update_count, 1);
    }
    conn.execute("DELETE FROM owned_execution_stall", [])
        .unwrap();
    assert_eq!(
        rig.manager
            .run_user_notice_push_pass_when_due(|| 5 * 60_000)
            .await,
        0
    );
    assert_eq!(
        rig.manager
            .store
            .get_user_notice(row.id)
            .unwrap()
            .unwrap()
            .resolved_at,
        Some(5 * 60_000)
    );
    assert!(rig.transport.take().is_empty());
    conn.execute("INSERT INTO owned_execution_stall(kind,execution_id,owner,stalled_since_ms,movement_at_ms,last_notice_at_ms,notice_count,reason)
        VALUES('task','bg_dispatch_stalled','head-a',0,0,0,2,'no_movement')", []).unwrap();
    assert_eq!(
        rig.manager
            .run_user_notice_push_pass_when_due(|| 61 * 60_000)
            .await,
        1
    );
    let reopened = rig.manager.store.get_user_notice(row.id).unwrap().unwrap();
    assert_eq!(reopened.state, "unread");
    assert_eq!(reopened.update_count, 2);
    assert_eq!(rig.transport.take().len(), 1);
}

#[tokio::test]
async fn system_decision_wait_runs_on_minute_gate_and_schedules_attention() {
    let rig = rig("system-decision-wait", &[("phone-a", "A")]).await;
    acknowledge(&rig, "phone-a").await;
    assert_eq!(
        rig.manager.run_user_notice_push_pass_when_due(|| 0).await,
        0
    );
    let conn = rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap();
    conn.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,head_agent_id)
        VALUES('ask_0123456789abcdef','user','head-session','fixture',0,'head-a')", []).unwrap();
    assert_eq!(
        rig.manager
            .run_user_notice_push_pass_when_due(|| 180 * 60_000)
            .await,
        0
    );
    assert_eq!(
        rig.manager
            .run_user_notice_push_pass_when_due(|| 180 * 60_000 + 1)
            .await,
        0
    );
    assert_eq!(
        rig.manager
            .run_user_notice_push_pass_when_due(|| 181 * 60_000)
            .await,
        1
    );
    let submitted = rig.transport.take();
    assert_eq!(submitted.len(), 1);
    assert_eq!(submitted[0].request().unwrap()["params"]["kind"], "notice");
    assert_eq!(
        submitted[0].request().unwrap()["params"]["interruption_level"],
        "active"
    );
    let row = rig
        .manager
        .store
        .get_user_notice_by_key("system", "system", "decision_wait:ask_0123456789abcdef")
        .unwrap()
        .unwrap();
    assert_eq!(row.subject_agent_id.as_deref(), Some("head-a"));
    conn.execute(
        "UPDATE user_notice SET state='read',read_at=1 WHERE id=?1",
        [row.id],
    )
    .unwrap();
    for minute in 182..185 {
        assert_eq!(
            rig.manager
                .run_user_notice_push_pass_when_due(|| minute * 60_000)
                .await,
            0
        );
        assert_eq!(
            rig.manager
                .store
                .get_user_notice(row.id)
                .unwrap()
                .unwrap()
                .updated_at,
            row.updated_at
        );
    }
    assert!(rig.transport.take().is_empty());
    conn.execute(
        "UPDATE ask_requests SET answered_at=1 WHERE request_id='ask_0123456789abcdef'",
        [],
    )
    .unwrap();
    rig.manager
        .run_user_notice_push_pass_when_due(|| 185 * 60_000)
        .await;
    assert!(rig
        .manager
        .store
        .get_user_notice(row.id)
        .unwrap()
        .unwrap()
        .resolved_at
        .is_some());
    assert!(rig.transport.take().is_empty());
}

#[tokio::test]
async fn quiet_hours_hold_reminders_about_overdue_questions_until_they_end() {
    let rig = rig("system-decision-wait-quiet", &[("phone-a", "A")]).await;
    acknowledge(&rig, "phone-a").await;
    let root = rig._dir.join("project");
    crate::core_config::applied::fixtures::publish_process_project(
        &root,
        json!({"notices": {"quiet_hours": {"start": "12:00", "end": "13:00"}}}),
    );
    let today = chrono::Local::now().date_naive();
    let at = |hour, minute| {
        today
            .and_hms_opt(hour, minute, 0)
            .unwrap()
            .and_local_timezone(chrono::Local)
            .unwrap()
            .timestamp_millis()
    };
    let pass = async |hour, minute| {
        rig.manager
            .run_user_notice_push_pass_when_due(|| at(hour, minute))
            .await
    };
    let reminder = |id: &str| {
        rig.manager
            .store
            .get_user_notice_by_key("system", "system", &format!("decision_wait:{id}"))
            .unwrap()
    };
    assert_eq!(pass(7, 0).await, 0);
    let conn = rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap();
    conn.execute(
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
            model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
         VALUES('head-a','runner','opencode','head-session',?1,'{}','{}','plan',1,1)",
        [root.to_string_lossy()],
    )
    .unwrap();
    for (id, asked_at) in [
        ("ask_before", at(8, 50)),
        ("ask_during", at(9, 30)),
        ("ask_answered", at(9, 30)),
    ] {
        conn.execute(
            "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,head_agent_id)
             VALUES(?1,'user','head-session','fixture',?2,'head-a')",
            rusqlite::params![id, asked_at],
        )
        .unwrap();
    }
    // Another notice takes this hour's push, so the first reminder is raised
    // before quiet hours but would be sent only during them.
    notice(&rig, "agent-b", "job", "attention", "Backup", at(11, 30));
    assert_eq!(pass(11, 30).await, 1);
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(pass(11, 55).await, 0);
    assert!(reminder("ask_before").unwrap().resolved_at.is_none());

    for (hour, minute) in [(12, 0), (12, 31), (12, 59)] {
        assert_eq!(pass(hour, minute).await, 0, "{hour}:{minute}");
    }
    assert!(rig.transport.take().is_empty());
    assert!(reminder("ask_during").is_none());
    conn.execute(
        "UPDATE ask_requests SET answered_at=?1 WHERE request_id='ask_answered'",
        [at(12, 45)],
    )
    .unwrap();

    assert_eq!(pass(13, 0).await, 1);
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(plaintext(&sent[0])["count"], 2);
    assert!(reminder("ask_answered").is_none());
    assert_eq!(pass(14, 30).await, 0);
    assert!(rig.transport.take().is_empty());
}

#[tokio::test]
async fn a_reminder_waits_until_the_settings_of_its_project_are_known() {
    use crate::core_config::applied::fixtures;
    reminder_waits_for_project_settings(|settings| {
        settings.publish(fixtures::view(None, Some(("p", json!({})))));
    })
    .await;
}

#[tokio::test]
async fn a_refused_settings_file_does_not_hold_the_reminders_of_its_project() {
    use crate::core_config::applied::SettingsRefusal;
    reminder_waits_for_project_settings(|settings| {
        let refusal = SettingsRefusal {
            code: "invalid".into(),
            reason: "not JSON".into(),
            at_ms: 1,
        };
        settings.note_project_unavailable("p", Some(refusal));
    })
    .await;
}

/// A question of project `p` is overdue while nothing is known of the project's
/// settings. `answer_settings` is what the service then says about them.
async fn reminder_waits_for_project_settings(
    answer_settings: impl FnOnce(&crate::core_config::applied::AppliedSettings),
) {
    use crate::core_config::applied::{fixtures, process_settings};
    use crate::projects_consumer::{
        ProjectResolveVia, ProjectStampOutcome, SharedProjectsConsumer,
    };
    use crate::test_runtime::projects::FakeProjectsConsumer;
    use std::time::Duration;
    use subc_client_rs::{test_support::ModuleHarness, HandlerOutcome, ModuleHandler, RequestCtx};
    use tokio::sync::Notify;

    struct Echo;
    #[subc_client_rs::async_trait]
    impl ModuleHandler for Echo {
        async fn handle(&self, _: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
            HandlerOutcome::Response(body)
        }
    }

    let rig = rig("system-decision-wait-unknown", &[("phone-a", "A")]).await;
    acknowledge(&rig, "phone-a").await;
    let root = rig._dir.join("project");
    std::fs::create_dir_all(&root).unwrap();
    // The process has settings now, but none for `root`.
    fixtures::publish_process_project(&rig._dir.join("other"), json!({}));
    let settings = process_settings().unwrap();
    let (asked, answer) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let registry = FakeProjectsConsumer::default();
    *registry.stamp_result.lock().unwrap() = ProjectStampOutcome::Resolved {
        project_id: "p".into(),
        via: ProjectResolveVia::Registered,
    };
    *registry.stamp_gate.lock().unwrap() = Some((asked.clone(), answer.clone()));
    let slot = Arc::new(std::sync::OnceLock::new());
    let started = slot.clone();
    let mut harness = ModuleHarness::start(
        move |handle| {
            assert!(started.set(handle).is_ok());
            Echo
        },
        std::iter::empty(),
    )
    .await;
    settings.enable_projects(
        slot.get().unwrap().clone(),
        SharedProjectsConsumer::new(Arc::new(registry)),
    );

    let pass = async |minute: i64| {
        let pass = rig
            .manager
            .run_user_notice_push_pass_when_due(|| minute * 60_000);
        tokio::time::timeout(Duration::from_secs(2), pass)
            .await
            .expect("no pass waits for a project's settings")
    };
    assert_eq!(pass(0).await, 0);
    let conn = rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap();
    conn.execute(
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
            model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
         VALUES('head-a','runner','opencode','head-session',?1,'{}','{}','plan',1,1)",
        [root.to_string_lossy()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,head_agent_id)
         VALUES('ask_waiting','user','head-session','fixture',0,'head-a')",
        [],
    )
    .unwrap();

    assert_eq!(pass(181).await, 0, "the registry hasn't answered");
    answer.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        asked.notified().await;
        while settings.project_id(&root).is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the pass asks the registry, and the answer is read after it ended");
    assert_eq!(pass(182).await, 0, "the project's settings haven't arrived");
    assert!(rig.transport.take().is_empty());

    answer_settings(settings);
    assert_eq!(pass(183).await, 1);
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(pass(184).await, 0);
    assert!(rig.transport.take().is_empty());
    harness.shutdown().await;
}

#[test]
fn system_decision_wait_config_is_validated_and_keeps_default() {
    let parse = crate::core_config::schema::parse_config_value;
    assert_eq!(
        parse(&json!({"notices":{}})).unwrap()["notices"]["decision_wait_minutes"],
        180
    );
    assert_eq!(
        parse(&json!({"notices":{"decision_wait_minutes":15}})).unwrap()["notices"]
            ["decision_wait_minutes"],
        15
    );
    assert!(parse(&json!({"notices":{"decision_wait_minutes":-1}})).is_err());
    assert!(parse(&json!({"notices":{"decision_wait_minutes":0.5}})).is_err());
}

#[tokio::test]
async fn system_outage_minute_pass_pushes_urgent_and_resolves_without_withdrawal() {
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    use prefrontal_core_store::inbox::{InboxContext, InboxTarget};
    let rig = rig("system-outage", &[("phone-a", "A")]).await;
    acknowledge(&rig, "phone-a").await;
    rig.manager
        .store
        .register_inbox_test_head("head-a", "pi", "session-uuid")
        .unwrap();
    let item = rig
        .manager
        .store
        .inbox_insert(
            &InboxContext::core("fixture", Attention::Wake),
            &InboxTarget::Head("head-a".into()),
            &Notice::new("old", Content::text("fixture"), Attention::Wake),
            &[],
            0,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    assert_eq!(
        rig.manager
            .run_user_notice_push_pass_when_due(|| 600001)
            .await,
        1
    );
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].request().unwrap()["params"]["kind"], "notice");
    assert_eq!(
        sent[0].request().unwrap()["params"]["interruption_level"],
        "time-sensitive"
    );
    let row = rig
        .manager
        .store
        .get_user_notice_by_key("system", "system", "host:pi-plugin:session-uuid")
        .unwrap()
        .unwrap();
    let conn = rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap();
    conn.execute(
        "UPDATE user_notice SET state='dismissed',dismissed_at=1 WHERE id=?1",
        [row.id],
    )
    .unwrap();
    for now in [660001, 720001, 780001] {
        assert_eq!(
            rig.manager.run_user_notice_push_pass_when_due(|| now).await,
            0
        );
        let rescanned = rig.manager.store.get_user_notice(row.id).unwrap().unwrap();
        assert_eq!(rescanned.state, "dismissed");
        assert_eq!(rescanned.updated_at, row.updated_at);
        assert!(rig.transport.take().is_empty());
    }
    conn.execute(
        "UPDATE inbox_item SET state='landed',terminal_at_ms=800000 WHERE item_id=?1",
        [item],
    )
    .unwrap();
    rig.manager
        .run_user_notice_push_pass_when_due(|| 840001)
        .await;
    assert!(rig
        .manager
        .store
        .get_user_notice(row.id)
        .unwrap()
        .unwrap()
        .resolved_at
        .is_some());
    assert!(rig.transport.take().is_empty());
}

fn notice(rig: &Rig, sender: &str, key: &str, severity: &str, title: &str, now: i64) -> i64 {
    use prefrontal_core_store::user_notice::{UserNoticeContent, UserNoticeSender};
    rig.manager
        .store
        .send_user_notice(
            &UserNoticeSender {
                kind: if sender == "system" {
                    "system"
                } else {
                    "agent"
                },
                id: sender,
                subject_agent_id: None,
            },
            None,
            || {
                Ok(UserNoticeContent {
                    words_json: None,
                    key: Some(key.into()),
                    severity: severity.into(),
                    title: title.into(),
                    body: None,
                    attachments: None,
                })
            },
            || now,
        )
        .unwrap()
        .unwrap()
        .id
}

fn mute(rig: &Rig, sender: &str) {
    rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap().execute(
        "INSERT INTO user_notice_mute(sender_kind,sender_id,scope) VALUES ('agent',?1,'sender')",[sender]).unwrap();
}

fn restart(rig: &mut Rig) {
    let mut manager = ManagerRuntime::new_for_tests(
        rig.manager.store.clone(),
        rig._dir.join("subc.json"),
        rig._dir.join("store.sqlite"),
        rig._dir.join("project"),
    );
    manager
        .push_auth()
        .replace_vault_for_test(rig.vault.clone());
    manager.configure_push_sender_transport_for_test(
        Arc::new(Roster(Mutex::new(vec![
            lab_phone("phone-a", "A", 1),
            lab_phone("phone-b", "B", 1),
        ]))),
        rig.transport.clone(),
    );
    rig.manager = manager;
}

#[tokio::test]
async fn notice_lookup_failure_retries_fresh_state_after_restart_without_double_send() {
    let mut rig = rig(
        "notice-lookup-recovery",
        &[("phone-a", "A"), ("phone-b", "B")],
    )
    .await;
    for phone in ["phone-a", "phone-b"] {
        acknowledge(&rig, phone).await;
    }
    fail_lookup(&rig, "phone-a");
    let id = notice(&rig, "agent-a", "job", "urgent", "old", 1_000);
    rig.manager.after_user_notice_send(id, 1_000).await;
    let first = rig.transport.take();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].target_x25519_pubkey_hex, target_of("phone-b"));
    let record = format!("notice-{id}");
    let receipts = rig.manager.store.ask_push_receipts(&record).unwrap();
    assert!(receipts
        .iter()
        .any(|row| row.device == "phone-a" && row.apns_status == LOOKUP_ERROR));
    assert_eq!(due_at(&rig, 30_999), 0);
    assert_eq!(due_at(&rig, 31_000), 1);

    // A new sender has no cached lookup or retry timers; the receipt is durable.
    restart(&mut rig);
    assert_eq!(rig.manager.redispatch_due_pushes(30_999).await, 0);
    assert_eq!(rig.manager.redispatch_due_pushes(31_000).await, 1);
    let retried = rig.transport.take();
    assert_eq!(retried.len(), 1);
    assert_eq!(retried[0].target_x25519_pubkey_hex, target_of("phone-a"));
    assert_eq!(plaintext(&retried[0])["noticeId"], id);
    assert_eq!(due_at(&rig, 31_000), 0);
    assert_eq!(rig.manager.redispatch_due_pushes(100_000).await, 0);
    assert!(rig.transport.take().is_empty());
    let receipts = rig.manager.store.ask_push_receipts(&record).unwrap();
    assert_eq!(
        receipts
            .iter()
            .filter(|row| row.apns_status == "200")
            .count(),
        2
    );
}

#[tokio::test]
async fn notice_lookup_retries_stop_when_resolved_dismissed_read_or_expired() {
    for change in ["resolved", "dismissed", "read", "expired"] {
        let rig = rig("notice-lookup-settled", &[("phone-a", "A")]).await;
        acknowledge(&rig, "phone-a").await;
        fail_lookup(&rig, "phone-a");
        let id = notice(&rig, "agent-a", "job", "urgent", "old", 1_000);
        rig.manager.after_user_notice_send(id, 1_000).await;
        assert_eq!(due_at(&rig, 31_000), 1, "{change}");
        let mut row = rig.manager.store.get_user_notice(id).unwrap().unwrap();
        match change {
            "expired" => row.expired_at = Some(2_000),
            "resolved" => row.resolved_at = Some(2_000),
            "dismissed" => row.dismissed_at = Some(2_000),
            "read" => row.state = "read".into(),
            _ => unreachable!(),
        }
        rig.manager.store.save_user_notice(&row).unwrap();
        *rig.roster.0.lock().unwrap() = vec![lab_phone("phone-a", "A", 1)];
        assert_eq!(
            rig.manager.redispatch_due_pushes(31_000).await,
            0,
            "{change}"
        );
        assert!(rig.transport.take().is_empty(), "{change}");
        assert_eq!(due_at(&rig, 31_000), 0, "{change}");
        let receipts = rig
            .manager
            .store
            .ask_push_receipts(&format!("notice-{id}"))
            .unwrap();
        assert_eq!(receipts.len(), 1, "{change}");
        assert_eq!(receipts[0].apns_status, LOOKUP_ERROR);
    }
}

#[tokio::test]
async fn notice_urgent_send_recovery_refusal_and_monotonic_stamps() {
    let rig = rig("notice-urgent", &[("phone-a", "A")]).await;
    acknowledge(&rig, "phone-a").await;
    let id = notice(&rig, "system", "host:x", "urgent", "outage", 100);
    rig.manager.after_user_notice_send(id, 100).await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].request().unwrap()["params"]["kind"], "notice");
    assert_eq!(
        sent[0].request().unwrap()["params"]["interruption_level"],
        "time-sensitive"
    );
    // This computer has no id yet, so it can't add one to the notice's.
    assert_eq!(sent[0].collapse_id, format!("notice-{id}"));
    let payload = plaintext(&sent[0]);
    assert_eq!(payload.get("notificationId"), None);
    assert_eq!(payload["noticeId"], id);
    assert_eq!(
        payload["sender"],
        json!({"kind":"system","id":"system","name":"Alfonso"})
    );
    assert!(payload.get("notice_id").is_none());
    let first = plaintext(&sent[0])["eventAtMs"].as_i64().unwrap();
    rig.manager.after_user_notice_send(id, 100).await;
    assert!(rig.transport.take().is_empty());
    let row = rig.manager.store.get_user_notice(id).unwrap().unwrap();
    let sender = prefrontal_core_store::user_notice::UserNoticeSender {
        kind: "system",
        id: "system",
        subject_agent_id: None,
    };
    rig.manager
        .store
        .resolve_user_notice(&sender, None, Some(id), None, || 100)
        .unwrap();
    assert!(rig.transport.take().is_empty());
    assert_eq!(notice(&rig, "system", "host:x", "urgent", "again", 100), id);
    // Leave the committed reservation without a submission, as a crash would.
    rig.manager.redispatch_due_pushes(60_100).await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert!(plaintext(&sent[0])["eventAtMs"].as_i64().unwrap() > first);
    assert_eq!(row.update_count, 1);
    let rejected = notice(&rig, "system", "host:y", "urgent", "reject", 60_101);
    rig.transport
        .refuse_notice_kind
        .store(true, Ordering::SeqCst);
    rig.manager.after_user_notice_send(rejected, 60_101).await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].kind, PushKind::Notice);
    let receipt = rig
        .manager
        .store
        .ask_push_receipts(&format!("notice-{rejected}"))
        .unwrap();
    assert!(receipt[0].apns_status.contains("fed_bad_request"));
    assert_eq!(
        receipt[0].apns_status,
        r#"terminal:{"code":"fed_bad_request","message":"params.kind is unknown"}"#
    );
    rig.manager.redispatch_due_pushes(120_101).await;
    assert!(rig.transport.take().is_empty());
    assert_eq!(
        rig.manager
            .store
            .get_user_notice(rejected)
            .unwrap()
            .unwrap()
            .state,
        "unread"
    );
}

#[tokio::test]
async fn room_hub_fault_notice_push_is_recovered_after_restart() {
    use prefrontal_core_store::room_hub::{
        hub_room_subject, HubIntake, HubRoomDelivery, HubRoomOpen,
    };

    let mut rig = rig(
        "room-hub-fault-notice",
        &[("phone-a", "A"), ("phone-b", "B")],
    )
    .await;
    acknowledge(&rig, "phone-a").await;
    acknowledge(&rig, "phone-b").await;
    let room = "shared-room";
    let at = 100;
    assert_eq!(
        rig.manager
            .store
            .hub_room_intake(
                &HubRoomDelivery {
                    stream_seq: 1,
                    subject: hub_room_subject(room).unwrap(),
                    wire: b"damaged".to_vec()
                },
                &HubRoomOpen::Damaged {
                    room_id: Some(room.into())
                },
                at,
            )
            .unwrap(),
        HubIntake::Held
    );
    // A committed reservation without a submission is what a crash leaves behind.
    let reservation = rig
        .manager
        .store
        .schedule_user_notice_attention(|| at)
        .unwrap()
        .unwrap();
    assert!(rig.transport.take().is_empty());
    restart(&mut rig);
    rig.manager.redispatch_due_pushes(at + 1).await;
    let sent = rig.transport.take();
    assert_eq!(
        sent.len(),
        2,
        "one push per paired phone for the same incident"
    );
    assert_eq!(sent[0].collapse_id, sent[1].collapse_id);
    assert_eq!(sent[0].kind, PushKind::Notice);
    assert_eq!(sent[1].kind, PushKind::Notice);
    let payload = plaintext(&sent[0]);
    assert_eq!(payload["sender"]["kind"], "module");
    assert_eq!(payload["sender"]["id"], "prefrontal");
    assert_eq!(
        rig.manager
            .store
            .missing_user_notice_push_keys(at + 1)
            .unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        rig.manager
            .store
            .ask_push_receipts(&reservation.delivery_key.split(':').next().unwrap())
            .unwrap()
            .len(),
        2
    );
    restart(&mut rig);
    rig.manager.redispatch_due_pushes(at + 60_001).await;
    assert!(rig.transport.take().is_empty());
}

#[test]
fn notice_retry_redacts_reply_and_survives_restart() {
    let (_, module) = module_path!().split_once("::").unwrap();
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args([
            "--exact",
            &format!("{module}::notice_retry_restart_fixture"),
            "--ignored",
            "--nocapture",
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{stderr}");
    assert!(
        stderr.contains(r#"retryable:{"code":"unknown","retry_after_ms":90000}"#),
        "{stderr}"
    );
    assert!(
        !stderr.contains("fixture-probe-push-reply-7s5Yb"),
        "{stderr}"
    );
}

#[tokio::test]
#[ignore = "subprocess fixture for stderr assertions"]
async fn notice_retry_restart_fixture() {
    let mut rig = rig("notice-retry", &[("phone-a", "A"), ("phone-b", "B")]).await;
    for phone in ["phone-a", "phone-b"] {
        acknowledge(&rig, phone).await;
    }
    rig.transport
        .retryable
        .lock()
        .unwrap()
        .insert(target_of("phone-b"));
    *rig.transport.retryable_reply.lock().unwrap() = Some(json!({
        "ok":false, "retryable":true, "error":"fixture-probe-push-reply-7s5Yb",
        "message":"fixture-probe-push-reply-7s5Yb", "retry_after_ms":90_000,
    }));
    let id = notice(&rig, "agent-a", "job", "urgent", "old", 100);
    rig.manager.after_user_notice_send(id, 100).await;
    assert_eq!(rig.transport.take().len(), 2);
    let receipts = rig
        .manager
        .store
        .ask_push_receipts(&format!("notice-{id}"))
        .unwrap();
    assert_eq!(receipts.len(), 2);
    assert!(receipts
        .iter()
        .any(|receipt| receipt.apns_status
            == r#"retryable:{"code":"unknown","retry_after_ms":90000}"#));
    assert!(receipts.iter().all(|receipt| !receipt
        .apns_status
        .contains("fixture-probe-push-reply-7s5Yb")));
    notice(&rig, "agent-a", "job", "urgent", "new", 101);
    rig.transport.retryable.lock().unwrap().clear();
    restart(&mut rig);
    assert_eq!(rig.manager.redispatch_due_pushes(90_099).await, 0);
    assert_eq!(rig.manager.redispatch_due_pushes(90_100).await, 1);
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].target_x25519_pubkey_hex, target_of("phone-b"));
    assert_eq!(plaintext(&sent[0])["title"], "new");
    assert_eq!(
        sent[0].request().unwrap()["params"]["interruption_level"],
        "active"
    );
    assert!(rig
        .manager
        .store
        .due_push_redispatches(1_000_000, 100)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn notice_retries_settle_on_severity_state_and_mute_changes() {
    for change in [
        "info",
        "attention",
        "read",
        "resolved",
        "dismissed",
        "muted",
    ] {
        let rig = rig("notice-settle", &[("phone-a", "A")]).await;
        acknowledge(&rig, "phone-a").await;
        rig.transport
            .retryable
            .lock()
            .unwrap()
            .insert(target_of("phone-a"));
        let id = notice(&rig, "agent-a", "job", "urgent", "old", 100);
        rig.manager.after_user_notice_send(id, 100).await;
        rig.transport.take();
        let mut row = rig.manager.store.get_user_notice(id).unwrap().unwrap();
        match change {
            "info" | "attention" => {
                notice(&rig, "agent-a", "job", change, "new", 101);
            }
            "muted" => mute(&rig, "agent-a"),
            other => {
                row.state = other.into();
                rig.manager.store.save_user_notice(&row).unwrap();
            }
        }
        rig.transport.retryable.lock().unwrap().clear();
        rig.manager.redispatch_due_pushes(60_100).await;
        let sent = rig.transport.take();
        // Read remains a valid state for a single-notice retry.
        assert_eq!(sent.len(), usize::from(change == "read"), "{change}");
        assert_eq!(due_at(&rig, 1_000_000), 0, "{change}");
    }
}

#[tokio::test]
async fn notice_summary_cadence_and_retry_rebuild_after_restart() {
    let mut rig = rig("notice-summary", &[("phone-a", "A"), ("phone-b", "B")]).await;
    for phone in ["phone-a", "phone-b"] {
        acknowledge(&rig, phone).await;
    }
    notice(&rig, "a", "first", "attention", "first", 100);
    rig.manager.run_user_notice_push_pass_when_due(|| 100).await;
    assert_eq!(rig.transport.take().len(), 2);
    notice(&rig, "a", "second", "attention", "second", 101);
    notice(&rig, "b", "third", "attention", "third", 101);
    rig.manager
        .run_user_notice_push_pass_when_due(|| 3_600_099)
        .await;
    assert!(rig.transport.take().is_empty());
    // The minute gate makes a pass just before the hourly boundary wait no
    // longer than one minute; no send is needed to release the summary.
    rig.transport
        .retryable
        .lock()
        .unwrap()
        .insert(target_of("phone-b"));
    rig.manager.redispatch_due_pushes(3_660_099).await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 2);
    assert_eq!(plaintext(&sent[0])["count"], 2);
    assert_eq!(sent[0].kind, PushKind::NoticeSummary);
    assert_eq!(
        sent[0].request().unwrap()["params"]["interruption_level"],
        "active"
    );
    mute(&rig, "b");
    restart(&mut rig);
    rig.transport.retryable.lock().unwrap().clear();
    rig.manager.redispatch_due_pushes(3_720_099).await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].target_x25519_pubkey_hex, target_of("phone-b"));
    let payload = plaintext(&sent[0]);
    assert_eq!(payload["count"], 1);
    assert_eq!(payload["senderNames"], json!(["a"]));
    assert_eq!(payload["noticeIds"].as_array().unwrap().len(), 1);
    assert!(payload.get("sender_names").is_none());
    assert!(payload.get("notice_ids").is_none());
    assert_eq!(sent[0].kind, PushKind::NoticeSummary);
}

#[tokio::test]
async fn notice_sealed_budget_and_tagged_real_sender_samples() {
    use crate::callosum_consumer::{PushTargetsLookup, PushTargetsLookupFuture};
    use base64::Engine;
    const MACHINE_ID: &str = "machine-from-hello";
    struct SampleRoster(Roster);
    impl PushTargetsLookup for SampleRoster {
        fn read(&self) -> PushTargetsLookupFuture<'_> {
            self.0.read()
        }
        fn machine_id(&self) -> Option<String> {
            Some(MACHINE_ID.into())
        }
    }
    async fn sample_rig(name: &str) -> Rig {
        let mut rig = rig(name, &[("phone-a", "A")]).await;
        rig.manager.configure_push_sender_transport_for_test(
            Arc::new(SampleRoster(Roster(Mutex::new(vec![lab_phone(
                "phone-a", "A", 1,
            )])))),
            rig.transport.clone(),
        );
        acknowledge(&rig, "phone-a").await;
        rig
    }
    let rig = sample_rig("notice-samples-budget").await;
    let id = notice(&rig, "agent-a", "sample", "urgent", &"\"界".repeat(60), 100);
    let mut row = rig.manager.store.get_user_notice(id).unwrap().unwrap();
    row.body = Some("界".repeat(2000));
    rig.manager.store.save_user_notice(&row).unwrap();
    rig.manager.after_user_notice_send(id, 100).await;
    let single = rig.transport.take().remove(0);
    for n in 0..180 {
        notice(
            &rig,
            &format!("head-{n}"),
            "release-check",
            "attention",
            "Release validation needs review",
            101,
        );
    }
    rig.manager.run_user_notice_push_pass_when_due(|| 101).await;
    let summary = rig.transport.take().remove(0);
    assert_eq!(plaintext(&summary)["count"], 180);

    let ordinary = sample_rig("notice-samples-ordinary").await;
    let machine = ordinary
        .manager
        .store
        .ensure_local_machine_binding()
        .unwrap()
        .machine_id;
    let conn = rusqlite::Connection::open(ordinary._dir.join("store.sqlite")).unwrap();
    for (id, name) in [("agent-a", "Ada"), ("agent-b", "Grace")] {
        conn.execute(
            "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
             VALUES (?1,?2,?2,'head',?1,?3,'opencode',?4,0,'live',1,1)",
            rusqlite::params![id, name, machine, json!({"version":1,"server":"local","session":id}).to_string()],
        ).unwrap();
    }
    let agent_id = notice(
        &ordinary,
        "agent-a",
        "release-failed",
        "urgent",
        "Release validation failed",
        100,
    );
    let mut row = ordinary
        .manager
        .store
        .get_user_notice(agent_id)
        .unwrap()
        .unwrap();
    row.body =
        Some("The checkout smoke test failed. Please review the release before publishing.".into());
    ordinary.manager.store.save_user_notice(&row).unwrap();
    ordinary.manager.after_user_notice_send(agent_id, 100).await;
    let agent = ordinary.transport.take().remove(0);
    let mut attention_ids = Vec::new();
    for (sender, key, title) in [
        (
            "agent-a",
            "release-notes",
            "Release notes are ready for review",
        ),
        (
            "agent-b",
            "staging-results",
            "Staging checks finished with two warnings",
        ),
        (
            "agent-a",
            "rollback-plan",
            "The rollback plan needs approval",
        ),
    ] {
        attention_ids.push(notice(&ordinary, sender, key, "attention", title, 101));
    }
    ordinary
        .manager
        .run_user_notice_push_pass_when_due(|| 101)
        .await;
    let attention = ordinary.transport.take().remove(0);
    assert_eq!(plaintext(&attention)["count"], 3);
    attention_ids.reverse();
    assert_eq!(plaintext(&attention)["noticeIds"], json!(attention_ids));
    assert_eq!(
        plaintext(&attention)["senderNames"],
        json!(["Ada", "Grace"])
    );

    let system_id = notice(
        &ordinary,
        "system",
        "backup-failed",
        "urgent",
        "Nightly backup failed",
        102,
    );
    let mut row = ordinary
        .manager
        .store
        .get_user_notice(system_id)
        .unwrap()
        .unwrap();
    row.body = Some("The backup disk is full. Free space before the next scheduled backup.".into());
    ordinary.manager.store.save_user_notice(&row).unwrap();
    ordinary
        .manager
        .after_user_notice_send(system_id, 102)
        .await;
    let system = ordinary.transport.take().remove(0);
    assert_eq!(plaintext(&agent)["sender"]["kind"], "agent");
    assert_eq!(plaintext(&agent)["sender"]["id"], "agent-a");
    assert_eq!(plaintext(&agent)["sender"]["name"], "Ada");
    assert_eq!(plaintext(&system)["sender"]["kind"], "system");
    assert_eq!(
        system.request().unwrap()["params"]["interruption_level"],
        "time-sensitive"
    );
    let mut samples = Vec::new();
    let mut submissions = Vec::new();
    for (case, submission) in [
        ("notice_budget_2000_character_body", single),
        ("notice_summary_budget_180_notices", summary),
        ("urgent_agent_notice", agent),
        ("attention_summary_three_notices_two_senders", attention),
        ("urgent_system_notice", system),
    ] {
        let payload = plaintext(&submission);
        assert!(serde_json::to_vec(&payload).unwrap().len() <= 2048);
        assert!(submission.sealed_payload.len() <= 2105);
        assert_eq!(payload["machineId"], MACHINE_ID);
        // Two computers number their notices alike, so the id names the computer.
        let record = payload["noticeId"]
            .as_i64()
            .map_or("notice-summary".to_owned(), |id| format!("notice-{id}"));
        assert_eq!(submission.collapse_id, format!("{record}.a033b79e34025474"));
        assert_eq!(payload["notificationId"], submission.collapse_id.as_str());
        samples.push(json!({"tag":case,"kind":submission.kind.as_str(),"plaintext":payload,"submit":submission.request().unwrap()}));
        submissions.push(submission);
    }
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/user-notice-push-v1/user-notice-push-samples.json");
    if std::env::var_os("UPDATE_NOTICE_PUSH_SAMPLES").is_some() {
        std::fs::write(path, serde_json::to_string_pretty(&samples).unwrap() + "\n").unwrap();
    } else {
        let saved: Vec<Value> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(saved.len(), 5);
        for ((saved, current), template) in saved.iter().zip(&samples).zip(submissions) {
            let mut captured = template;
            captured.sealed_payload = base64::engine::general_purpose::STANDARD
                .decode(
                    saved["submit"]["params"]["sealed_payload_base64"]
                        .as_str()
                        .unwrap(),
                )
                .unwrap();
            assert_eq!(plaintext(&captured), saved["plaintext"]);
            assert_eq!(saved["tag"], current["tag"]);
            assert_eq!(saved["kind"], current["kind"]);
            assert_eq!(saved["plaintext"], current["plaintext"]);
            for field in [
                "kind",
                "collapse_id",
                "interruption_level",
                "environment",
                "target_x25519_pubkey_hex",
            ] {
                assert_eq!(
                    saved["submit"]["params"][field],
                    current["submit"]["params"][field]
                );
            }
        }
    }
}

#[tokio::test]
async fn notice_words_are_sealed_or_omitted_before_english_is_trimmed() {
    use prefrontal_core_store::user_notice::{
        own::{samples, Names, OwnNotice, RecordsSetBack},
        UserNoticeSender,
    };
    let rig = rig("notice-words-sealed", &[("phone-a", "A")]).await;
    acknowledge(&rig, "phone-a").await;
    let sender = UserNoticeSender {
        kind: "system",
        id: "system",
        subject_agent_id: None,
    };
    let mut frames = Vec::new();
    for (case, expected, without_chat, at) in [
        ("with-words", true, samples::names(), samples::NOW),
        (
            "without-words-at-limit",
            false,
            Names::new(["Mara", "Sable", "Wren"].map(|stem| stem.repeat(68)), 3),
            samples::NOW + 1,
        ),
    ] {
        let mut content = RecordsSetBack {
            from: samples::SINCE,
            to: samples::NEXT,
            now: at,
            without_chat: Some(without_chat),
        }
        .content();
        content.severity = "urgent".into();
        content.key = Some(case.into());
        let id = rig
            .manager
            .store
            .send_user_notice(&sender, Some(case), || Ok(content), || at)
            .unwrap()
            .unwrap()
            .id;
        rig.manager.after_user_notice_send(id, at).await;
        let submission = rig.transport.take().remove(0);
        let plain = plaintext(&submission);
        let row = rig.manager.store.get_user_notice(id).unwrap().unwrap();
        assert_eq!(plain["title"], row.title);
        assert_eq!(plain["body"].as_str(), row.body.as_deref());
        assert_eq!(
            plain.get("words").cloned(),
            expected.then(|| row.person_words().unwrap())
        );
        assert!(serde_json::to_vec(&plain).unwrap().len() <= 2048);
        frames
            .push(json!({"case":case, "plaintext":plain, "submit":submission.request().unwrap()}));
    }
    if let Some(output) = std::env::var_os("PREFRONTAL_NOTICE_PUSH_SAMPLE") {
        std::fs::write(
            output,
            format!("{}\n", serde_json::to_string_pretty(&frames).unwrap()),
        )
        .unwrap();
    }
}

#[tokio::test]
async fn notice_handler_dispatches_and_client_replay_does_not_push_again() {
    let rig = rig("notice-handler", &[("phone-a", "A")]).await;
    acknowledge(&rig, "phone-a").await;
    let head_ref = "0123456789abcdef0123456789abcdef";
    rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap().execute(
        "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
         VALUES (?1,'head',1,'opencode','head-a','opencode:head-session',0,0)",[head_ref]).unwrap();
    let stamp=serde_json::from_value(json!({"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},
        "ref":head_ref,"scope_epoch":1,"kind":"head","owner_authorized":true,"attributes":{"agent_id":"head-a"}})).unwrap();
    let args =
        json!({"action":"send","severity":"urgent","title":"urgent sample","clientId":"call-1"});
    let first = rig
        .manager
        .notify_call(Some(&stamp), &args, || 100)
        .await
        .unwrap();
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(
        rig.manager
            .notify_call(Some(&stamp), &args, || 100)
            .await
            .unwrap(),
        first
    );
    assert!(rig.transport.take().is_empty());
}

#[tokio::test]
async fn notice_desktop_route_and_muted_system_urgent_never_submit_to_phone() {
    let rig = rig("notice-desktop", &[("phone-a", "A")]).await;
    acknowledge(&rig, "phone-a").await;
    rig.manager.status_line_holder().presence.set_get_for_test(
        cortexkit_presence::Summary {
            location: cortexkit_presence::Where::Computer,
            watching: vec![],
        },
        200_000,
    );
    let id = notice(&rig, "a", "job", "urgent", "desktop", 100);
    rig.manager.after_user_notice_send(id, 100).await;
    assert!(rig.transport.take().is_empty());
    let deliveries = crate::presence_delivery::build(
        &rig.manager.store,
        json!({"kind":"notice","ids":[format!("notice-{id}")]}),
    )
    .unwrap();
    assert!(deliveries.to_string().contains("desktop"));
    rig.manager.redispatch_due_pushes(60_100).await;
    assert!(rig.transport.take().is_empty());
    let conn = rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap();
    conn.execute("INSERT INTO user_notice_mute(sender_kind,sender_id,scope,prefix) VALUES ('system','system','prefix','host')",[]).unwrap();
    let id = notice(&rig, "system", "host:x", "urgent", "muted", 100);
    rig.manager.after_user_notice_send(id, 100).await;
    conn.execute("DELETE FROM user_notice_mute", []).unwrap();
    rig.manager.redispatch_due_pushes(300_100).await;
    assert!(rig.transport.take().is_empty());
    assert!(rig
        .manager
        .store
        .get_user_notice(id)
        .unwrap()
        .unwrap()
        .pushed_update_count
        .is_none());
}

#[tokio::test]
async fn notice_summary_kind_refusal_is_terminal_without_fallback() {
    let rig = rig("notice-summary-refusal", &[("phone-a", "A")]).await;
    acknowledge(&rig, "phone-a").await;
    rig.transport
        .refuse_notice_kind
        .store(true, Ordering::SeqCst);
    notice(&rig, "a", "one", "attention", "one", 100);
    notice(&rig, "b", "two", "attention", "two", 100);
    rig.manager.run_user_notice_push_pass_when_due(|| 100).await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].kind, PushKind::NoticeSummary);
    let receipts = rig
        .manager
        .store
        .ask_push_receipts("notice-summary")
        .unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(
        receipts[0].apns_status,
        r#"terminal:{"code":"fed_bad_request","message":"params.kind is unknown"}"#
    );
    assert_eq!(due_at(&rig, 1_000_000), 0);
    rig.manager.redispatch_due_pushes(3_600_100).await;
    assert!(rig.transport.take().is_empty());
}

#[tokio::test]
async fn notice_attention_retry_is_superseded_by_urgent_push() {
    let rig = rig("notice-raised", &[("phone-a", "A"), ("phone-b", "B")]).await;
    for phone in ["phone-a", "phone-b"] {
        acknowledge(&rig, phone).await;
    }
    rig.transport
        .retryable
        .lock()
        .unwrap()
        .insert(target_of("phone-b"));
    let id = notice(&rig, "a", "one", "attention", "attention", 100);
    rig.manager.run_user_notice_push_pass_when_due(|| 100).await;
    assert_eq!(rig.transport.take().len(), 2);
    notice(&rig, "a", "one", "urgent", "urgent", 101);
    rig.transport.retryable.lock().unwrap().clear();
    // Clear the old route cooldown by restarting the sender, as a reconnect can.
    let mut rig = rig;
    restart(&mut rig);
    rig.manager.after_user_notice_send(id, 101).await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 2);
    assert!(sent.iter().all(|s| plaintext(s)["severity"] == "urgent"));
    rig.manager.redispatch_due_pushes(60_100).await;
    assert!(rig.transport.take().is_empty());
    assert_eq!(due_at(&rig, 1_000_000), 0);
}

#[tokio::test]
async fn notice_reopen_stamps_and_receipts_survive_frozen_clock_restart() {
    let mut rig = rig("notice-frozen", &[("phone-a", "A"), ("phone-b", "B")]).await;
    for phone in ["phone-a", "phone-b"] {
        acknowledge(&rig, phone).await;
    }
    let id = notice(&rig, "system", "host:x", "urgent", "first", 100);
    rig.manager.after_user_notice_send(id, 100).await;
    let first = plaintext(&rig.transport.take()[0])["eventAtMs"]
        .as_i64()
        .unwrap();
    let sender = prefrontal_core_store::user_notice::UserNoticeSender {
        kind: "system",
        id: "system",
        subject_agent_id: None,
    };
    rig.manager
        .store
        .resolve_user_notice(&sender, None, Some(id), None, || 100)
        .unwrap();
    restart(&mut rig);
    assert_eq!(
        notice(&rig, "system", "host:x", "urgent", "second", 100),
        id
    );
    rig.manager.after_user_notice_send(id, 100).await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 2);
    assert!(plaintext(&sent[0])["eventAtMs"].as_i64().unwrap() > first);
    assert_eq!(
        rig.manager
            .store
            .ask_push_receipts(&format!("notice-{id}"))
            .unwrap()
            .len(),
        4
    );
    assert!(rig
        .manager
        .store
        .user_notice_push_has_receipt(&format!("notice-{id}"), &format!("notice-{id}:update:2"))
        .unwrap());
}

/// A roster read that waits until the test releases it.
struct GatedRoster {
    inner: Arc<Roster>,
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl crate::callosum_consumer::PushTargetsLookup for GatedRoster {
    fn read(&self) -> crate::callosum_consumer::PushTargetsLookupFuture<'_> {
        Box::pin(async move {
            self.started.notify_one();
            self.release.notified().await;
            crate::callosum_consumer::PushTargetsLookup::read(self.inner.as_ref()).await
        })
    }
}

#[tokio::test]
async fn notice_sealing_runs_outside_the_push_gate() {
    let mut rig = rig("notice-seal-outside-gate", &[("phone-a", "A")]).await;
    acknowledge(&rig, "phone-a").await;
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    rig.manager.configure_push_sender_transport_for_test(
        Arc::new(GatedRoster {
            inner: rig.roster.clone(),
            started: started.clone(),
            release: release.clone(),
        }),
        rig.transport.clone(),
    );
    let id = notice(&rig, "agent-a", "job", "urgent", "old", 1_000);
    let send = rig.manager.after_user_notice_send(id, 1_000);
    tokio::pin!(send);
    // The phones are read once to choose the place, and again to seal.
    for _ in 0..2 {
        tokio::select! {
            _ = &mut send => panic!("the send finished without reading the roster"),
            _ = started.notified() => {}
        }
        assert!(
            rig.manager.push_gates.notices.try_lock().is_ok(),
            "other pushes must not wait while a notice is sealed"
        );
        release.notify_one();
    }
    send.await;
    assert_eq!(rig.transport.take().len(), 1);
}
