use super::*;
use crate::callosum_consumer::{
    PushDeviceReadResult, PushDeviceRoute, PushTarget, PushTargetsLookup, PushTargetsLookupFuture,
};
use crate::push_sender::{PushFuture, PushKind, PushSubmission, PushTransport};
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

const PUSH_SEAL_PRIVATE_KEY: [u8; 32] = [
    0x77, 0x07, 0x6d, 0x0a, 0x73, 0x18, 0xa5, 0x7d, 0x3c, 0x16, 0xc1, 0x72, 0x51, 0xb2, 0x66, 0x45,
    0xdf, 0x4c, 0x2f, 0x87, 0xeb, 0xc0, 0x99, 0x2a, 0xb1, 0x77, 0xfb, 0xa5, 0x1d, 0xb9, 0x2c, 0x2a,
];
const PUSH_SEAL_PUBLIC_KEY: &str =
    "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a";
const TARGET_KEY: &str = "1111111111111111111111111111111111111111111111111111111111111111";

struct ReadyPushLookup;

impl PushTargetsLookup for ReadyPushLookup {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        Box::pin(async {
            Ok(vec![PushTarget {
                fingerprint: "test-fingerprint".into(),
                name: "test-phone".into(),
                target_x25519_pubkey_hex: TARGET_KEY.into(),
                push: PushDeviceReadResult::Ready {
                    push_seal_pubkey: PUSH_SEAL_PUBLIC_KEY.into(),
                    routes: vec![PushDeviceRoute {
                        environment: crate::callosum_consumer::PushRouteEnvironment::Sandbox,
                        platform_token: "test-token".into(),
                    }],
                },
            }])
        })
    }
}

#[derive(Default)]
struct CapturingPushTransport(Mutex<Vec<PushSubmission>>);

impl PushTransport for CapturingPushTransport {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
        self.0.lock().unwrap().push(submission);
        Box::pin(async { json!({"ok": true}) })
    }
}

fn manager() -> (ScratchDir, ManagerRuntime, String) {
    let dir = ScratchDir::new("push-payload-manager");
    let path = dir.join("store.sqlite");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "push-payload-manager",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let machine = store.ensure_local_machine_binding().unwrap();
    let head_agent_id = store
        .claim_for_create(
            &CreateAgentRow {
                name: "ALF".into(),
                tag: "alf".into(),
                role: AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: json!({
                        "server":"local", "session":"ses_head", "version":1
                    })
                    .to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            },
            None,
        )
        .unwrap()
        .agent_id;
    let manager =
        ManagerRuntime::new_for_tests(store, dir.join("subc.json"), path, dir.join("project"));
    crate::runtime_tests::others::push_auth::configure_lab_sender(
        manager.push_auth(),
        &["test-fingerprint"],
    );
    (dir, manager, head_agent_id)
}

fn ask() -> AskRequest {
    AskRequest {
        request_id: "ask_manager_delivery".into(),
        purpose: AskPurpose::General,
        recipient_kind: AskRecipientKind::User,
        asker_session_id: "ses_head".into(),
        task_id: None,
        parent_session_id: None,
        owner_instance_id: None,
        question: "Should the operator approve the launch?".into(),
        context: Some("private context".into()),
        why_it_matters: None,
        reversibility: Some(0.5),
        scope: None,
        material_damage: Some(false),
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: AskAnswerKind::Confirm,
        urgency: AskUrgency::High,
        blocking: false,
        asked_at: 1000,
        answered_at: None,
        consumed_at: None,
        canceled_at: None,
        auto_proceeded_at: None,
        answer: None,
        answered_by: None,
        renudge_attempts: None,
        last_renudged_at: None,
    }
}

fn open(submission: &PushSubmission) -> Value {
    let plaintext = cortexkit_push_seal::open_auth(
        &PUSH_SEAL_PRIVATE_KEY,
        &crate::runtime_tests::others::push_auth::bytes(
            crate::runtime_tests::others::push_auth::MAC_SENDER_PK,
        ),
        &submission.sealed_payload,
    )
    .unwrap();
    serde_json::from_slice(&plaintext).unwrap()
}

#[tokio::test]
async fn presence_routes_ask_and_mention_pushes_with_their_agent_and_kind() {
    use cortexkit_presence::{Summary, Watching, Where};
    let (_dir, mut manager, agent) = manager();
    let transport = Arc::new(CapturingPushTransport::default());
    manager.configure_push_sender_transport_for_test(Arc::new(ReadyPushLookup), transport.clone());
    let now = crate::clock::now_ms();
    let presence = manager.status_line_holder().presence.clone();
    // On the phone, so whatever isn't shown inline is pushed there.
    presence.set_get_for_test(
        Summary {
            location: Where::Phone,
            watching: vec![Watching {
                agent_id: agent.clone(),
                shows_inline: vec!["ask".into()],
                seen_at_ms: now,
            }],
        },
        now + 120_000,
    );
    let ask = record_push_form(&manager);
    assert_eq!(
        manager.store.ask_wire_projection(&ask).unwrap()["deliver"],
        "none"
    );
    manager.push_ask(&ask, PushKind::Delivery, now, now).await;
    manager
        .push_ask(&ask, PushKind::ThreadUpdate, now, now)
        .await;
    assert!(transport.0.lock().unwrap().is_empty());

    let mention = crate::push_sender::PlannedRoomMentionPush {
        room_id: "rm_presence".into(),
        room_title: "Presence".into(),
        post_seq: 1,
        post_text: "@Robin Example".into(),
        author_agent_id: Some(agent.clone()),
        author_name: "ALF".into(),
        event_at_ms: now,
        reason: None,
    };
    manager.push_room_mention(&mention, now).await;
    assert_eq!(
        transport.0.lock().unwrap().len(),
        1,
        "ask focus must not suppress mentions"
    );
    transport.0.lock().unwrap().clear();
    presence.set_get_for_test(
        Summary {
            location: Where::Phone,
            watching: vec![Watching {
                agent_id: agent,
                shows_inline: vec!["mention".into()],
                seen_at_ms: now,
            }],
        },
        now + 120_000,
    );
    let mut other_mention = mention.clone();
    other_mention.post_seq = 2;
    manager.push_room_mention(&other_mention, now).await;
    assert!(transport.0.lock().unwrap().is_empty());

    for location in [Where::Phone, Where::Computer, Where::Unknown] {
        presence.set_get_for_test(
            Summary {
                location,
                watching: vec![],
            },
            now + 120_000,
        );
        manager.push_ask(&ask, PushKind::Delivery, now, now).await;
    }
    // At the computer the desktop raises its own notification, so only the
    // phone and unknown locations push.
    assert_eq!(transport.0.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn manager_push_paths_omit_agent_attribution_on_settlement() {
    let (_dir, mut manager, head_agent_id) = manager();
    let transport = Arc::new(CapturingPushTransport::default());
    manager.configure_push_sender_transport_for_test(Arc::new(ReadyPushLookup), transport.clone());

    let ask = ask();
    let stored = serde_json::from_value(json!({
        "requestID": ask.request_id, "recipientKind": "user", "askerSessionID": "ses_head",
        "question": ask.question, "askedAt": 1000,
    }))
    .unwrap();
    manager.store.record(&stored).unwrap();
    manager.push_ask(&ask, PushKind::Delivery, 1000, 1000).await;
    manager
        .push_ask(&ask, PushKind::Retraction, 2000, 2000)
        .await;
    manager
        .push_ask(&ask, PushKind::AskResolved, 3000, 3000)
        .await;

    let submissions = transport.0.lock().unwrap();
    assert_eq!(submissions.len(), 3);
    let ask_delivery = open(&submissions[0]);
    assert_eq!(ask_delivery["agentId"], head_agent_id);
    assert_eq!(ask_delivery["agentName"], "ALF");
    for submission in [&submissions[1], &submissions[2]] {
        let plaintext = open(submission);
        assert!(plaintext.get("agentId").is_none(), "{plaintext}");
        assert!(plaintext.get("agentName").is_none(), "{plaintext}");
    }
}

fn record_push_form(manager: &ManagerRuntime) -> AskRequest {
    let input = serde_json::from_value(json!({
        "requestID": "ask_form_round_push", "recipientKind": "user",
        "askerSessionID": "ses_head", "question": "Release plan", "askedAt": 1000,
        "urgency": "normal", "blocking": true,
        "silencePolicy": {"mode": "block", "effectiveAutonomy": 0.0}
    }))
    .unwrap();
    manager.store.record_form_with_attachments_and_artifacts(&input, &json!("Release plan"),
        &json!([
            {"id":"route", "kind":"text", "title":"Private route", "recommended":"private default"},
            {"id":"note", "kind":"text", "title":"Private note", "recommended":""}
        ]), &[], &[], 0).unwrap()
}

fn round_push_plans(
    manager: &ManagerRuntime,
    method: &str,
    result: &Value,
) -> Vec<crate::push_sender::PlannedAskPush> {
    crate::push_sender::plan_ask_push_transitions(
        method,
        &Value::Null,
        result,
        |id| manager.store.get(id).unwrap(),
        |id, kind| {
            manager
                .store
                .ask_has_accepted_push(id, kind.as_str())
                .unwrap()
        },
    )
}

#[tokio::test]
async fn ask_review_news_routes_desktop_and_phone_without_a_second_presence_decision() {
    use cortexkit_presence::{Summary, Watching, Where};
    let (_dir, mut manager, agent) = manager();
    let transport = Arc::new(CapturingPushTransport::default());
    manager.configure_push_sender_transport_for_test(Arc::new(ReadyPushLookup), transport.clone());
    let ask = record_push_form(&manager);
    seed_review_news_note(&manager, &ask.request_id, &agent);
    let now = crate::clock::now_ms();
    let presence = manager.status_line_holder().presence.clone();

    for (index, location, watching, expected) in [
        (0, Where::Computer, Vec::new(), "desktop"),
        (
            1,
            Where::Phone,
            vec![Watching {
                agent_id: agent.clone(),
                shows_inline: vec!["ask".into()],
                seen_at_ms: now + 50_000,
            }],
            "none",
        ),
        (2, Where::Phone, Vec::new(), "phone"),
    ] {
        let at = now + index * 30_000;
        presence.set_get_for_test(Summary { location, watching }, at + 25_000);
        review_news_reply(&manager, &agent, at);
        manager
            .drive_ask_review_news_for_test(at + 20_000)
            .await
            .unwrap();
        let projected = manager.store.ask_wire_projection(&ask).unwrap();
        assert_eq!(
            projected["reviewNotice"],
            json!({
                "seq": index+1, "atMs": at+20_000, "deliver": expected, "replied": true, "changed": false,
            })
        );
        let submissions = transport.0.lock().unwrap();
        assert_eq!(submissions.len(), usize::from(expected == "phone"));
        if expected == "phone" {
            let plaintext = open(&submissions[0]);
            assert_eq!(plaintext["kind"], "thread_update");
            assert_eq!(plaintext["askId"], ask.request_id);
            assert_eq!(plaintext["agentId"], agent);
            assert!(plaintext["excerpt"].as_str().unwrap().contains("ALF"));
        }
    }
}

#[tokio::test]
async fn ask_review_news_timer_restarts_from_the_store_and_tells_once() {
    use cortexkit_presence::{Summary, Where};
    let (dir, manager, agent) = manager();
    let ask = record_push_form(&manager);
    seed_review_news_note(&manager, &ask.request_id, &agent);
    review_news_reply(&manager, &agent, crate::clock::now_ms() - 20_000);
    assert!(manager
        .store
        .ask_wire_projection(&ask)
        .unwrap()
        .get("reviewNotice")
        .is_none());
    drop(manager);

    let path = dir.join("store.sqlite");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "push-payload-manager",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let manager = Arc::new(ManagerRuntime::new_for_tests(
        store.clone(),
        dir.join("subc.json"),
        path,
        dir.join("project"),
    ));
    manager.status_line_holder().presence.set_get_for_test(
        Summary {
            location: Where::Computer,
            watching: vec![],
        },
        crate::clock::now_ms() + 60_000,
    );
    let changed = store.change_feed().subscribe(Some(&["ask_review_news"]));
    let wake = Arc::new(tokio::sync::Notify::new());
    let notify = Arc::clone(&wake);
    changed.set_waker(Arc::new(move || notify.notify_one()));
    let timer = tokio::spawn(Arc::clone(&manager).serve_ask_review_news());
    tokio::time::timeout(std::time::Duration::from_secs(3), wake.notified())
        .await
        .unwrap();
    assert_eq!(
        store.ask_wire_projection(&ask).unwrap()["reviewNotice"]["seq"],
        1
    );
    assert!(store.next_ask_review_news().unwrap().is_none());
    manager
        .drive_ask_review_news_for_test(crate::clock::now_ms())
        .await
        .unwrap();
    assert_eq!(
        store.ask_wire_projection(&ask).unwrap()["reviewNotice"]["seq"],
        1
    );
    timer.abort();
    assert!(timer.await.unwrap_err().is_cancelled());
}

fn seed_review_news_note(manager: &ManagerRuntime, ask: &str, agent: &str) {
    manager.store.with_board_write_for_test(|conn| {
        conn.execute(
            "INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,ask_request_id,
              created_at_ms,updated_at_ms) VALUES('review-push',?1,'user','file','{}',?2,1000,1000)",
            [agent, ask],
        )?;
        conn.execute_batch("INSERT INTO review_note(review_id,note_id,seq,round,author_kind,kind,text,created_at_ms)
            VALUES('review-push','n1',1,1,'user','comment','Is it ready?',1000);")
    }).unwrap();
}

fn review_news_reply(manager: &ManagerRuntime, agent: &str, at: i64) {
    use prefrontal_core_store::reviews::{RespondInput, ReviewParty};
    let wrote = manager
        .store
        .review_respond(&RespondInput {
            review_id: "review-push".into(),
            note_id: "n1".into(),
            author: ReviewParty::agent(agent),
            text: "It is.".into(),
            send: None,
            notify_agent: false,
            now: at,
        })
        .unwrap()
        .unwrap();
    assert!(!wrote.legacy_reply_push);
}

#[tokio::test]
async fn thread_update_push_carries_asking_agent_question_and_appended_entry() {
    let (_dir, mut manager, head_agent_id) = manager();
    let transport = Arc::new(CapturingPushTransport::default());
    manager.configure_push_sender_transport_for_test(Arc::new(ReadyPushLookup), transport.clone());
    let ask = record_push_form(&manager);
    manager
        .store
        .request_ask_clarification(&ask.request_id, "Which checks?", 1500)
        .unwrap();
    let thread = manager
        .store
        .append_ask_context_with_artifacts(
            &ask.request_id,
            "The launch is ready.\nChecks passed.",
            &[],
            &[],
            0,
            2000,
        )
        .unwrap();
    let result = json!({"requestID": ask.request_id, "thread": thread});
    let plans = round_push_plans(&manager, "ask.append_context", &result);
    assert_eq!(plans.len(), 1);
    // A later append must not change the excerpt of the already planned update.
    manager
        .store
        .append_ask_context_with_artifacts(&ask.request_id, "A later entry", &[], &[], 0, 3000)
        .unwrap();
    manager.push_ask_transition(&plans[0], 4000).await;

    let submissions = transport.0.lock().unwrap();
    assert_eq!(submissions.len(), 1);
    let plaintext = open(&submissions[0]);
    assert_eq!(plaintext["kind"], "thread_update");
    assert_eq!(plaintext["askId"], ask.request_id);
    assert_eq!(plaintext["eventAtMs"], 2000);
    assert_eq!(plaintext["agentId"], head_agent_id);
    assert_eq!(plaintext["agentName"], "ALF");
    assert_eq!(plaintext["question"], "Release plan");
    assert_eq!(plaintext["excerpt"], "The launch is ready. Checks passed.");
}

#[tokio::test]
async fn user_clarification_produces_no_thread_update_push() {
    let (_dir, mut manager, _head_agent_id) = manager();
    let transport = Arc::new(CapturingPushTransport::default());
    manager.configure_push_sender_transport_for_test(Arc::new(ReadyPushLookup), transport.clone());
    let ask = record_push_form(&manager);
    let thread = manager
        .store
        .append_ask_context_with_artifacts(
            &ask.request_id,
            "Earlier agent entry",
            &[],
            &[],
            0,
            1500,
        )
        .unwrap();
    let agent_result = json!({"requestID": ask.request_id, "thread": thread});
    let agent_plans = round_push_plans(&manager, "ask.append_context", &agent_result);
    assert_eq!(agent_plans.len(), 1);
    manager.push_ask_transition(&agent_plans[0], 1500).await;
    assert_eq!(transport.0.lock().unwrap().len(), 1);

    let thread = manager
        .store
        .request_ask_clarification(&ask.request_id, "Which checks?", 2000)
        .unwrap();
    assert_eq!(thread.last().unwrap().who, "user");
    let result = json!({"requestID": ask.request_id, "thread": thread});
    for method in ["ask.request_clarification", "ask.append_context"] {
        let plans = round_push_plans(&manager, method, &result);
        assert!(plans.is_empty(), "{method} echoed the user's clarification");
        for plan in plans {
            manager.push_ask_transition(&plan, 2000).await;
        }
    }
    assert_eq!(transport.0.lock().unwrap().len(), 1);
}

fn reopen_push_form(manager: &ManagerRuntime) -> Value {
    manager
        .store
        .persist_form_answers_by_at_revision(
            "ask_form_round_push",
            &json!({"route":"secret answer"}),
            2000,
            None,
            Some(1),
        )
        .unwrap();
    manager.store.follow_up_user_ask_form("ask_form_round_push", "ses_head",
        &json!([{"id":"launch", "kind":"text", "title":"Private launch", "recommended":"secret"}]),
        Some(1), None, 3000).unwrap();
    let ask = manager.store.get("ask_form_round_push").unwrap().unwrap();
    json!({"status":"updated", "followUp":true, "request":manager.store.ask_wire_projection(&ask).unwrap()})
}

#[tokio::test]
async fn form_create_pushes_one_alerting_attributed_summary() {
    let (_dir, mut manager, agent) = manager();
    let transport = Arc::new(CapturingPushTransport::default());
    manager.configure_push_sender_transport_for_test(Arc::new(ReadyPushLookup), transport.clone());
    let ask = record_push_form(&manager);
    let result = json!({"request":manager.store.ask_wire_projection(&ask).unwrap()});
    let plans = round_push_plans(&manager, "ask.record", &result);
    assert_eq!(plans.len(), 1);
    manager.push_ask_transition(&plans[0], 1000).await;
    manager.push_ask_transition(&plans[0], 1001).await;
    // A redispatch still plans the keyed delivery; the phone's accepted receipt
    // is what keeps it from being sent a second time.
    let replay = round_push_plans(&manager, "ask.record", &result);
    assert_eq!(replay.len(), 1);
    manager.push_ask_transition(&replay[0], 1002).await;
    let submissions = transport.0.lock().unwrap();
    assert_eq!(submissions.len(), 1);
    assert_eq!(submissions[0].kind, PushKind::Delivery);
    assert_eq!(submissions[0].interruption_level, "active");
    let payload = open(&submissions[0]);
    assert_eq!(payload["title"], "Release plan");
    assert_eq!(payload["questionCount"], 2);
    assert_eq!(payload["agentId"], agent);
    assert_eq!(payload["agentName"], "ALF");
    assert!(payload.get("round").is_none());
}

#[tokio::test]
async fn form_follow_up_pushes_one_alerting_attributed_new_round_summary() {
    let (_dir, mut manager, agent) = manager();
    let transport = Arc::new(CapturingPushTransport::default());
    manager.configure_push_sender_transport_for_test(Arc::new(ReadyPushLookup), transport.clone());
    let ask = record_push_form(&manager);
    let created = json!({"request":manager.store.ask_wire_projection(&ask).unwrap()});
    let initial = round_push_plans(&manager, "ask.record", &created);
    manager.push_ask_transition(&initial[0], 1000).await;
    let updated = reopen_push_form(&manager);
    let plans = round_push_plans(&manager, "ask.update_user_ask", &updated);
    assert_eq!(plans.len(), 1);
    assert_eq!(
        plans[0].delivery_key.as_deref(),
        Some("ask_form_round_push:revision:2:round:2")
    );
    manager.push_ask_transition(&plans[0], 3000).await;
    manager.push_ask_transition(&plans[0], 3001).await;
    let replay = round_push_plans(&manager, "ask.update_user_ask", &updated);
    assert_eq!(replay.len(), 1);
    manager.push_ask_transition(&replay[0], 3002).await;
    let submissions = transport.0.lock().unwrap();
    assert_eq!(
        submissions.len(),
        2,
        "one initial delivery and one new round delivery"
    );
    let submission = &submissions[1];
    assert_eq!(submission.kind, PushKind::Delivery);
    assert_eq!(submission.interruption_level, "active");
    let payload = open(submission);
    assert_eq!(
        payload,
        json!({"askId":"ask_form_round_push", "kind":"delivery", "eventAtMs":3000,
        "answerKind":"form", "title":"Release plan", "questionCount":1, "round":2,
        "agentId":agent, "agentName":"ALF"})
    );
    assert!(serde_json::to_vec(&payload).unwrap().len() <= 2048);
    assert!(!payload.to_string().contains("secret"));
    assert!(!payload.to_string().contains("Private"));
}

#[tokio::test]
async fn form_follow_up_replayed_after_restart_pushes_once() {
    let (dir, manager, _) = manager();
    record_push_form(&manager);
    let updated = reopen_push_form(&manager);
    let before_restart = round_push_plans(&manager, "ask.update_user_ask", &updated);
    assert_eq!(before_restart.len(), 1);
    drop(manager);
    let reopen_manager = || {
        let path = dir.join("store.sqlite");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "push-payload-manager",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        let manager =
            ManagerRuntime::new_for_tests(store, dir.join("subc.json"), path, dir.join("project"));
        manager
            .push_auth()
            .replace_vault_for_test(crate::runtime_tests::others::push_auth::LabVault::new());
        manager
    };
    let transport = Arc::new(CapturingPushTransport::default());
    let mut manager = reopen_manager();
    manager.configure_push_sender_transport_for_test(Arc::new(ReadyPushLookup), transport.clone());
    let plans = round_push_plans(&manager, "ask.update_user_ask", &updated);
    assert_eq!(plans.len(), 1);
    manager.push_ask_transition(&plans[0], 4000).await;
    drop(manager);
    let mut manager = reopen_manager();
    manager.configure_push_sender_transport_for_test(Arc::new(ReadyPushLookup), transport.clone());
    let after_restart = round_push_plans(&manager, "ask.update_user_ask", &updated);
    assert_eq!(after_restart.len(), 1);
    manager.push_ask_transition(&after_restart[0], 4500).await;
    manager.push_ask_transition(&before_restart[0], 5000).await;
    assert_eq!(transport.0.lock().unwrap().len(), 1);
}

/// A paired-phone roster the test can change between dispatches. Without the
/// delivery lock, two concurrent dispatches could both read the same receipts
/// before either submits; each read yields once so a concurrent test would
/// expose that race as a duplicate submission.
struct RosterLookup(Mutex<Vec<PushTarget>>);

impl RosterLookup {
    fn new(phones: &[(&str, &str)]) -> Self {
        Self(Mutex::new(
            phones.iter().map(|(n, k)| phone(n, k)).collect(),
        ))
    }

    fn pair(&self, name: &str, key: &str) {
        self.0.lock().unwrap().push(phone(name, key));
    }
}

impl PushTargetsLookup for RosterLookup {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        let targets = self.0.lock().unwrap().clone();
        Box::pin(async move {
            tokio::task::yield_now().await;
            Ok(targets)
        })
    }
}

fn phone(name: &str, target_key: &str) -> PushTarget {
    PushTarget {
        fingerprint: format!("{name}-fingerprint"),
        name: name.into(),
        target_x25519_pubkey_hex: target_key.into(),
        push: PushDeviceReadResult::Ready {
            push_seal_pubkey: PUSH_SEAL_PUBLIC_KEY.into(),
            routes: vec![PushDeviceRoute {
                environment: crate::callosum_consumer::PushRouteEnvironment::Sandbox,
                platform_token: format!("{name}-token"),
            }],
        },
    }
}

/// Records which target each submission went to, and refuses submissions to
/// the targets in `refused` with a terminal error (no backoff, no route
/// retirement), so a later dispatch can reach that target again.
#[derive(Default)]
struct PerTargetTransport {
    submitted: Mutex<Vec<String>>,
    refused: Mutex<std::collections::HashSet<String>>,
}

impl PerTargetTransport {
    fn take(&self) -> Vec<String> {
        let mut submitted = std::mem::take(&mut *self.submitted.lock().unwrap());
        submitted.sort();
        submitted
    }
}

impl PushTransport for PerTargetTransport {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
        let target = submission.target_x25519_pubkey_hex.clone();
        self.submitted.lock().unwrap().push(target.clone());
        let refused = self.refused.lock().unwrap().contains(&target);
        Box::pin(async move {
            tokio::task::yield_now().await;
            if refused {
                json!({"ok": false, "retryable": false, "error": "fed_bad_request"})
            } else {
                json!({"ok": true})
            }
        })
    }
}

const PHONE_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const PHONE_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const PHONE_C: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

/// Plan the keyed delivery the way a redispatched `ask.record` does and send it.
async fn redispatch_form_delivery(manager: &ManagerRuntime, ask: &AskRequest, now: i64) {
    let result = json!({"request": manager.store.ask_wire_projection(ask).unwrap()});
    let plans = round_push_plans(manager, "ask.record", &result);
    assert_eq!(
        plans.len(),
        1,
        "a redispatch always plans the keyed delivery"
    );
    manager.push_ask_transition(&plans[0], now).await;
}

#[tokio::test]
async fn keyed_redispatch_retries_only_the_phone_whose_push_failed() {
    let (_dir, mut manager, _) = manager();
    crate::runtime_tests::others::push_auth::configure_lab_sender(
        manager.push_auth(),
        &["phone-a-fingerprint", "phone-b-fingerprint"],
    );
    let roster = Arc::new(RosterLookup::new(&[
        ("phone-a", PHONE_A),
        ("phone-b", PHONE_B),
    ]));
    let transport = Arc::new(PerTargetTransport::default());
    transport.refused.lock().unwrap().insert(PHONE_B.into());
    manager.configure_push_sender_transport_for_test(roster, transport.clone());
    let ask = record_push_form(&manager);

    redispatch_form_delivery(&manager, &ask, 1000).await;
    assert_eq!(transport.take(), vec![PHONE_A, PHONE_B]);

    // Phone B can be reached now; only B lacks an accepted receipt.
    transport.refused.lock().unwrap().clear();
    redispatch_form_delivery(&manager, &ask, 2000).await;
    assert_eq!(transport.take(), vec![PHONE_B]);

    redispatch_form_delivery(&manager, &ask, 3000).await;
    assert!(transport.take().is_empty(), "every phone already accepted");
    let accepted = manager
        .store
        .ask_accepted_push_devices_for_key(
            &ask.request_id,
            "ask_form_round_push:revision:1:round:1",
        )
        .unwrap();
    // Receipts name each phone by its attested fingerprint.
    assert_eq!(
        accepted,
        ["phone-a-fingerprint", "phone-b-fingerprint"]
            .map(String::from)
            .into_iter()
            .collect()
    );
}

#[tokio::test]
async fn keyed_redispatch_reaches_a_phone_paired_after_the_first_dispatch() {
    let (_dir, mut manager, _) = manager();
    crate::runtime_tests::others::push_auth::configure_lab_sender(
        manager.push_auth(),
        &["phone-a-fingerprint"],
    );
    let roster = Arc::new(RosterLookup::new(&[("phone-a", PHONE_A)]));
    let transport = Arc::new(PerTargetTransport::default());
    manager.configure_push_sender_transport_for_test(roster.clone(), transport.clone());
    let ask = record_push_form(&manager);

    redispatch_form_delivery(&manager, &ask, 1000).await;
    assert_eq!(transport.take(), vec![PHONE_A]);

    roster.pair("phone-c", PHONE_C);
    crate::runtime_tests::others::push_auth::configure_lab_sender(
        manager.push_auth(),
        &["phone-c-fingerprint"],
    );
    redispatch_form_delivery(&manager, &ask, 2000).await;
    assert_eq!(transport.take(), vec![PHONE_C]);

    redispatch_form_delivery(&manager, &ask, 3000).await;
    assert!(transport.take().is_empty());
}

#[tokio::test]
async fn concurrent_keyed_dispatches_send_each_phone_at_most_once() {
    let (_dir, mut manager, _) = manager();
    crate::runtime_tests::others::push_auth::configure_lab_sender(
        manager.push_auth(),
        &["phone-a-fingerprint", "phone-b-fingerprint"],
    );
    let roster = Arc::new(RosterLookup::new(&[
        ("phone-a", PHONE_A),
        ("phone-b", PHONE_B),
    ]));
    let transport = Arc::new(PerTargetTransport::default());
    manager.configure_push_sender_transport_for_test(roster, transport.clone());
    let ask = record_push_form(&manager);
    let result = json!({"request": manager.store.ask_wire_projection(&ask).unwrap()});
    let first = round_push_plans(&manager, "ask.record", &result);
    let second = round_push_plans(&manager, "ask.record", &result);

    tokio::join!(
        manager.push_ask_transition(&first[0], 1000),
        manager.push_ask_transition(&second[0], 1000),
    );
    assert_eq!(transport.take(), vec![PHONE_A, PHONE_B]);
}

#[tokio::test]
async fn ask_push_presence_decisions_follow_captured_entries_and_revisions() {
    use cortexkit_presence::{Summary, Watching, Where};
    use prefrontal_core_store::presence_delivery::AskPresenceTarget;
    let (_dir, manager, agent) = manager();
    let ask = record_push_form(&manager);
    let initial = round_push_plans(
        &manager,
        "ask.record",
        &json!({"request":manager.store.ask_wire_projection(&ask).unwrap()}),
    )
    .remove(0);
    manager
        .store
        .request_ask_clarification(&ask.request_id, "placeholder-user-entry", 1500)
        .unwrap();
    let append = |text| {
        let thread = manager
            .store
            .append_ask_context_with_artifacts(&ask.request_id, text, &[], &[], 0, 2000)
            .unwrap();
        round_push_plans(
            &manager,
            "ask.append_context",
            &json!({"requestID":ask.request_id,"thread":thread}),
        )
        .remove(0)
    };
    let first = append("placeholder-first-entry");
    let second = append("placeholder-second-entry");
    assert_eq!(
        first.presence_target,
        Some(AskPresenceTarget::ThreadEntry(1))
    );
    assert_eq!(
        second.presence_target,
        Some(AskPresenceTarget::ThreadEntry(2))
    );
    let now = crate::clock::now_ms();
    let presence = manager.status_line_holder().presence.clone();
    presence.set_get_for_test(
        Summary {
            location: Where::Phone,
            watching: vec![],
        },
        now + 120_000,
    );
    manager.push_ask_transition(&second, now).await;
    let row = manager.store.ask_wire_projection(&ask).unwrap();
    assert!(row["thread"][1].get("deliver").is_none());
    assert_eq!(row["thread"][2]["deliver"], "phone");
    assert_eq!(row["deliver"], "phone");
    presence.set_get_for_test(
        Summary {
            location: Where::Computer,
            watching: vec![],
        },
        now + 120_000,
    );
    manager.push_ask_transition(&first, now).await;
    let third = append("placeholder-third-entry");
    let row = manager.store.ask_wire_projection(&ask).unwrap();
    assert_eq!(row["thread"][1]["deliver"], "desktop");
    assert_eq!(row["thread"][2]["deliver"], "phone");
    assert!(row["thread"][3].get("deliver").is_none());
    assert_eq!(row["deliver"], "desktop");
    assert!(row.get("revisionDeliver").is_none());
    presence.set_get_for_test(
        Summary {
            location: Where::Computer,
            watching: vec![Watching {
                agent_id: agent,
                shows_inline: vec!["ask".into()],
                seen_at_ms: now,
            }],
        },
        now + 120_000,
    );
    manager.push_ask_transition(&third, now).await;
    let row = manager.store.ask_wire_projection(&ask).unwrap();
    assert_eq!(row["thread"][3]["deliver"], "none");
    assert_eq!(row["deliver"], "none");
    assert!(row["thread"][0].get("deliver").is_none());
    let updated = reopen_push_form(&manager);
    let follow_up = round_push_plans(&manager, "ask.update_user_ask", &updated).remove(0);
    presence.set_get_for_test(
        Summary {
            location: Where::Computer,
            watching: vec![],
        },
        now + 120_000,
    );
    manager.push_ask_transition(&initial, now).await;
    let row = manager.store.ask_wire_projection(&ask).unwrap();
    assert_eq!(row["revision"], 2);
    assert_eq!(
        row["revisionDeliver"],
        json!({"revision":1,"deliver":"desktop"})
    );
    presence.set_get_for_test(
        Summary {
            location: Where::Phone,
            watching: vec![],
        },
        now + 120_000,
    );
    manager.push_ask_transition(&follow_up, now).await;
    assert_eq!(
        manager.store.ask_wire_projection(&ask).unwrap()["revisionDeliver"],
        json!({"revision":2,"deliver":"phone"})
    );
}
