use super::*;
use std::time::Duration;

const FAMILIES: [&str; 4] = ["room mention", "question", "card", "notice"];

/// Holds its first submission until the test releases it.
#[derive(Default)]
struct HeldTransport {
    sent: Mutex<Vec<PushKind>>,
    held: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl PushTransport for HeldTransport {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
        let first = {
            let mut sent = self.sent.lock().unwrap();
            sent.push(submission.kind);
            sent.len() == 1
        };
        Box::pin(async move {
            if first {
                self.held.notify_one();
                self.release.notified().await;
            }
            json!({"ok": true})
        })
    }
}

async fn held_rig(name: &str) -> (Rig, Arc<HeldTransport>) {
    let mut rig = rig(name, &[("phone-a", "iPhone")]).await;
    let transport = Arc::new(HeldTransport::default());
    rig.manager
        .configure_push_sender_transport_for_test(rig.roster.clone(), transport.clone());
    acknowledge(&rig, "phone-a").await;
    (rig, transport)
}

async fn send_urgent_notice(rig: &Rig) {
    use prefrontal_core_store::user_notice::{UserNoticeContent, UserNoticeSender};
    let sender = UserNoticeSender {
        kind: "agent",
        id: "head-b",
        subject_agent_id: None,
    };
    let content = UserNoticeContent {
        words_json: None,
        title: "The build is red".into(),
        body: None,
        severity: "urgent".into(),
        key: Some("build".into()),
        attachments: None,
    };
    let sent = rig
        .manager
        .store
        .send_user_notice(&sender, None, || Ok(content), || 1_000)
        .unwrap()
        .unwrap();
    rig.manager.after_user_notice_send(sent.id, 1_000).await;
}

async fn send_one(rig: &Rig, family: &str) {
    match family {
        "room mention" => {
            let mention = crate::push_sender::PlannedRoomMentionPush {
                room_id: "rm_release".into(),
                room_title: "Release".into(),
                post_seq: 1,
                post_text: "@operator".into(),
                author_agent_id: None,
                author_name: "Grace".into(),
                event_at_ms: 1_000,
                reason: None,
            };
            assert!(rig.manager.push_room_mention(&mention, 1_000).await);
        }
        "question" => deliver(rig, &record_ask(rig), 1_000).await,
        "card" => {
            let card = record_card(rig, "escalated", 0, crate::clock::now_ms());
            rig.manager
                .push_tool_permission_notice_to(&card, None)
                .await
                .unwrap();
        }
        _ => send_urgent_notice(rig).await,
    }
}

#[tokio::test]
async fn an_alert_waits_only_for_submissions_of_its_own_family() {
    for held in FAMILIES {
        let (rig, transport) = held_rig("push-gate-families").await;
        let stalled = send_one(&rig, held);
        tokio::pin!(stalled);
        tokio::select! {
            () = &mut stalled => panic!("the {held} didn't wait for its submission"),
            () = transport.held.notified() => {}
        }
        for other in FAMILIES.into_iter().filter(|family| *family != held) {
            tokio::time::timeout(Duration::from_secs(10), send_one(&rig, other))
                .await
                .unwrap_or_else(|_| panic!("the {other} waited for the {held}"));
        }
        assert_eq!(transport.sent.lock().unwrap().len(), FAMILIES.len());
        transport.release.notify_one();
        stalled.await;
    }
}

/// Ending an elapsed question takes its banner off the phones, and each of these alerts can hang.
/// The computer is awake all that time.
#[tokio::test]
async fn a_hanging_alert_does_not_look_like_a_sleeping_computer() {
    use prefrontal_core::manager::ManagerTaskStore;
    // The person isn't at the computer, so an elapsed question may end.
    std::env::set_var("ALFONSO_CORE_TEST_IDLE_SECONDS", "999");
    let mut rig = rig("push-awake-clock", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let store = rig.manager.store.clone();
    store.set_cadence_silence_loops_enabled(1).unwrap();
    store
        .register_inbox_test_head("head-a", "opencode", "ses_head")
        .unwrap();
    let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
        agent_id: "head-a".into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode".into(),
        native_session: "ses_head".into(),
        project_root: rig._dir.path().to_string_lossy().into_owned(),
        model: json!({"provider": "lab", "model": "lab"}),
        plan: json!({"model": {"provider": "lab", "model": "lab"}}),
        plan_identity: "plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store.record_runner_head_plan(&binding, 1).unwrap();
    let ask = record_ask_with_policy(
        &rig,
        "normal",
        true,
        json!({"mode": "veto_window", "waitUntil": 61_001, "effectiveAutonomy": 0.5}),
    );
    deliver(&rig, &ask, 1_000).await;
    assert_eq!(statuses(&rig, "phone-a"), ["200"]);

    let transport = Arc::new(HeldTransport::default());
    rig.manager
        .configure_push_sender_transport_for_test(rig.roster.clone(), transport.clone());
    let manager = Arc::new(rig.manager);
    let stalled = manager.run_user_veto_pass();
    tokio::pin!(stalled);
    tokio::select! {
        () = &mut stalled => panic!("the pass didn't wait for its alert"),
        () = transport.held.notified() => {}
    }

    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let clock = move || 1_000 + started.elapsed().as_millis() as i64;
    let passes = tokio::time::timeout(
        Duration::from_secs(4 * 60),
        Arc::clone(&manager).serve_awake_clock(clock),
    );
    tokio::select! {
        () = &mut stalled => panic!("the alert was released early"),
        ended = passes => assert!(ended.is_err(), "the clock stopped"),
    }
    assert!(clock() >= 1_000 + 4 * 60_000);
    assert!(manager.work.awake.sleeps(clock()).is_empty());
}

#[tokio::test]
async fn a_notice_is_stored_while_another_one_is_submitted() {
    let (rig, transport) = held_rig("push-gate-local-write").await;
    let head_ref = "0123456789abcdef0123456789abcdef";
    rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap().execute(
        "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
         VALUES (?1,'head',1,'opencode','head-a','opencode:head-session',0,0)", [head_ref]).unwrap();
    let stamp = serde_json::from_value(json!({
        "owner": {"kind": "reserved", "module_id": prefrontal_core::MODULE_ID},
        "ref": head_ref, "scope_epoch": 1, "kind": "head", "owner_authorized": true,
        "attributes": {"agent_id": "head-a"}
    }))
    .unwrap();
    let stalled = send_urgent_notice(&rig);
    tokio::pin!(stalled);
    tokio::select! {
        () = &mut stalled => panic!("the notice didn't wait for its submission"),
        () = transport.held.notified() => {}
    }
    let args = json!({
        "action": "send", "severity": "info", "title": "Backup finished",
        "key": "backup", "clientId": "call-1"
    });
    tokio::time::timeout(
        Duration::from_secs(10),
        rig.manager.notify_call(Some(&stamp), &args, || 1_000),
    )
    .await
    .expect("storing a notice waited for another one's submission")
    .unwrap();
    transport.release.notify_one();
    stalled.await;
}
