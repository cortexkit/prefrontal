use super::*;
use prefrontal_core::ask::{
    store::AskStore,
    types::{AskPurpose, AskRecipientKind, RecordAskInput},
};
use prefrontal_core_store::{
    agent_identity_replica::{IdentityAgent, IdentityEntry, IdentityPage, IdentitySnapshot},
    AskAttachment, UpdateUserAskInput,
};
use serde_json::Value;

const ASK: &str = "ask_fed_supervisor";
const HIRE_SESSION: &str = "session-kept-on-origin";

fn stores() -> (BoxStore, BoxStore) {
    let (a, b, _) = stores_with_holder_epoch();
    (a, b)
}

fn stores_with_holder_epoch() -> (BoxStore, BoxStore, i64) {
    let a = BoxStore::without_head(A);
    let b = BoxStore::new(B);
    a.store
        .register_inbox_test_head(SENDER, "opencode", HIRE_SESSION)
        .unwrap();
    let prepare = |rig: &BoxStore| {
        let epoch = rig
            .store
            .begin_agent_identity_sync("fed-supervisor-test")
            .unwrap();
        let agents = vec![
            identity(AGENT, "Supervisor", "assistant", None),
            identity(SENDER, "Hire", "hiree", Some(AGENT)),
        ];
        rig.store
            .replace_agent_identity_snapshot(
                &IdentitySnapshot {
                    incarnation: "0123456789abcdef".into(),
                    generation: 1,
                    agents,
                    claims: vec![],
                },
                epoch,
                NOW,
            )
            .unwrap();
        rig.store.activate_agent_identity_replica(NOW).unwrap();
        rig.claim(B, 2);
        epoch
    };
    prepare(&a);
    let holder_epoch = prepare(&b);
    (a, b, holder_epoch)
}

fn identity(id: &str, name: &str, role: &str, supervisor: Option<&str>) -> IdentityAgent {
    serde_json::from_value(json!({
        "agent_id":id,"name":name,"name_version":1,"name_normalization_version":1,
        "tag":name,"labels":[],"role":role,"project_id":null,"workspace_id":null,
        "avatar":null,"github_identity":null,"status":"live","merged_into":null,
        "supervisor_agent_id":supervisor,"request_key":null,"created_at_ms":1,
        "updated_at_ms":1,"terminal_at_ms":null,"agent_generation":1
    }))
    .unwrap()
}

fn restart(rig: BoxStore) -> BoxStore {
    let BoxStore {
        _root,
        store,
        names,
    } = rig;
    drop(store);
    let new = AlfonsoCoreStore::open_cut_release(&prefrontal_core_store::dev_descriptor(
        "fed-test",
        _root.path().join("store.db").to_string_lossy(),
    ))
    .unwrap();
    new.set_entorhinal_residence_current(true);
    BoxStore {
        _root,
        store: Arc::new(new),
        names,
    }
}

fn file(a: &BoxStore) -> AskRecipientKind {
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID":ASK,"askerSessionID":HIRE_SESSION,"recipientKind":"user",
        "question":"Which option?","context":"Initial context","options":[{"label":"first"}],
        "askedAt":NOW
    }))
    .unwrap();
    let attachments = [AskAttachment {
        title: "brief.txt".into(),
        mime: "text/plain".into(),
        byte_count: 4,
        content_b64: "dGV4dA==".into(),
    }];
    a.store
        .record_with_head_routing(
            AskPurpose::General,
            &input,
            &attachments,
            &[],
            10_000,
            None,
            Some(SENDER),
            &prefrontal_core_store::FilingHead::Inherited,
        )
        .unwrap()
        .recipient_kind
}

fn pending(a: &BoxStore) -> Vec<String> {
    a.store
        .list_pending_for_user(None)
        .unwrap()
        .into_iter()
        .map(|ask| ask.request_id)
        .collect()
}

async fn issue(a: &BoxStore, bus: &FakeBus, now: i64) -> Stored {
    a.pass(now);
    let mut wires: Vec<_> = a
        .publish(bus, now)
        .await
        .into_iter()
        .filter(|wire| wire.subject.ends_with(".handoff"))
        .collect();
    assert_eq!(wires.len(), 1);
    let wire = wires.pop().unwrap();
    assert!(!wire.body.contains(HIRE_SESSION));
    assert!(!wire.body.contains("dGV4dA=="));
    let v: Value = serde_json::from_str(&wire.body).unwrap();
    assert_eq!(v["v"], 2);
    assert_eq!(v["item"]["kind"], "supervisor_ask");
    assert_eq!(
        v["supervisor_ask"]["question"]["attachment_names"],
        json!(["brief.txt"])
    );
    wire
}

async fn deliver_pending(from: &BoxStore, to: &BoxStore, bus: &FakeBus, now: i64) -> Vec<Stored> {
    let wires = from.publish(bus, now).await;
    for wire in &wires {
        assert_eq!(consume_at(to, wire, now).await, Settled::Ack);
    }
    wires
}

fn wakes(box_store: &BoxStore, now: i64) -> Vec<InboxItem> {
    box_store
        .store
        .inbox_listing(AGENT, now)
        .unwrap()
        .entries
        .into_iter()
        .filter(|entry| entry.item.family == "ask_wake")
        .map(|entry| entry.item)
        .collect()
}

#[tokio::test]
async fn remote_supervisor_answers_on_the_holder_and_origin_applies_once_after_restart() {
    let (a, b) = stores();
    let bus = FakeBus::default();
    a.store.enable_supervisor_handoff_for_tests();
    assert_eq!(file(&a), AskRecipientKind::Supervisor);
    assert!(pending(&a).is_empty());
    let question = issue(&a, &bus, NOW + 1).await;
    assert_eq!(consume_at(&b, &question, NOW + 2).await, Settled::Ack);
    let b = restart(b);
    assert_eq!(consume_at(&b, &question, NOW + 3).await, Settled::Ack);
    assert_eq!(wakes(&b, NOW + 3).len(), 1);
    assert!(b.store.get(ASK).unwrap().is_none());
    assert!(b
        .store
        .answer_supervisor_ask(ASK, Some(SENDER), Some("intruder"), None, NOW + 4)
        .is_err());
    b.store
        .answer_supervisor_ask(ASK, Some(AGENT), Some("first"), None, NOW + 4)
        .unwrap();
    assert!(b
        .store
        .answer_supervisor_ask(ASK, Some(AGENT), Some("again"), None, NOW + 5)
        .is_err());
    let frames = deliver_pending(&b, &a, &bus, NOW + 6).await;
    let answer = frames
        .iter()
        .find(|frame| frame.subject.ends_with(".handoff"))
        .unwrap();
    let a = restart(a);
    assert_eq!(consume_at(&a, answer, NOW + 7).await, Settled::Ack);
    let ask = a.store.get(ASK).unwrap().unwrap();
    assert_eq!(ask.answer.as_deref(), Some("first"));
    assert_eq!(ask.answered_by.as_deref(), Some(AGENT));
    assert_eq!(ask.answered_at, Some(NOW + 6));
    let inbox = a.store.inbox_listing(SENDER, NOW + 7).unwrap();
    assert_eq!(
        inbox
            .entries
            .iter()
            .filter(|entry| entry.item.family == "user_answer")
            .count(),
        1
    );
}

#[tokio::test]
async fn remote_supervisor_escalates_to_the_person_even_after_an_origin_update() {
    let (a, b) = stores();
    let bus = FakeBus::default();
    a.store.enable_supervisor_handoff_for_tests();
    assert_eq!(file(&a), AskRecipientKind::Supervisor);
    let question = issue(&a, &bus, NOW + 1).await;
    assert_eq!(consume_at(&b, &question, NOW + 2).await, Settled::Ack);
    deliver_pending(&b, &a, &bus, NOW + 3).await;
    update(&a, NOW + 4);
    b.store
        .escalate_supervisor_ask(ASK, Some(AGENT), "Please choose", NOW + 5)
        .unwrap();
    deliver_pending(&b, &a, &bus, NOW + 6).await;
    assert_eq!(pending(&a), [ASK]);
    let ask = a.store.get(ASK).unwrap().unwrap();
    assert_eq!(ask.question, "Revised question");
    assert!(ask.context.unwrap().contains("Please choose"));
    assert!(wakes(&b, NOW + 6).is_empty());
}

fn update(a: &BoxStore, now: i64) {
    a.store
        .update_user_ask(
            &UpdateUserAskInput {
                request_id: ASK.into(),
                asker_session_id: HIRE_SESSION.into(),
                question: "Revised question".into(),
                context: None,
                why_it_matters: None,
                reversibility: None,
                scope: None,
                material_damage: None,
                default_decision: None,
                options: None,
                answer_kind: None,
                urgency: None,
                silence_policy: None,
                attachments: None,
                artifact_ids: None,
                at: now,
            },
            10_000,
        )
        .unwrap();
}

#[tokio::test]
async fn remote_supervisor_undelivered_question_falls_back_at_handoff_expiry() {
    let (a, b) = stores();
    let bus = FakeBus::default();
    a.store.enable_supervisor_handoff_for_tests();
    assert_eq!(file(&a), AskRecipientKind::Supervisor);
    let question = issue(&a, &bus, NOW + 1).await;
    a.pass(NOW + RETENTION_MS - 1);
    assert!(pending(&a).is_empty());
    a.pass(NOW + RETENTION_MS);
    assert_eq!(pending(&a), [ASK]);
    assert_eq!(
        consume_at(&b, &question, NOW + RETENTION_MS + 2).await,
        Settled::Term
    );
    assert!(wakes(&b, NOW + RETENTION_MS + 2).is_empty());
    let wires = deliver_pending(&a, &b, &bus, NOW + RETENTION_MS).await;
    assert_eq!(wires.len(), 1);
    assert!(wires[0].body.contains("\"kind\":\"retract\""));
    assert_eq!(
        consume_at(&b, &question, NOW + RETENTION_MS + 1).await,
        Settled::Ack
    );
    assert!(wakes(&b, NOW + RETENTION_MS + 1).is_empty());
}

#[tokio::test]
async fn remote_supervisor_answers_a_form_on_the_holder() {
    let (a, b) = stores();
    let bus = FakeBus::default();
    a.store.enable_supervisor_handoff_for_tests();
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID":ASK,"askerSessionID":HIRE_SESSION,"recipientKind":"user",
        "question":"Form","askedAt":NOW
    }))
    .unwrap();
    let ask = a
        .store
        .record_form_with_head_routing(
            &input,
            &json!("Form"),
            &json!([
                {"id":"choice","kind":"text","title":"Which?","recommended":"default"}
            ]),
            &[],
            &[],
            10_000,
            None,
            Some(SENDER),
            &prefrontal_core_store::FilingHead::Inherited,
        )
        .unwrap();
    assert_eq!(ask.recipient_kind, AskRecipientKind::Supervisor);
    a.pass(NOW + 1);
    assert_eq!(deliver_pending(&a, &b, &bus, NOW + 2).await.len(), 1);
    assert!(b
        .store
        .answer_supervisor_ask(ASK, Some(AGENT), None, Some(&json!({"choice":7})), NOW + 3)
        .is_err());
    b.store
        .answer_supervisor_ask(
            ASK,
            Some(AGENT),
            None,
            Some(&json!({"choice":"selected"})),
            NOW + 4,
        )
        .unwrap();
    deliver_pending(&b, &a, &bus, NOW + 5).await;
    let form = a.store.get_ask_form(ASK).unwrap().unwrap();
    assert_eq!(
        form.rounds[0].answers.as_ref().unwrap()["choice"].value,
        "selected"
    );
}

#[tokio::test]
async fn remote_supervisor_accepted_question_waits_and_hire_can_retract_it() {
    let (a, b) = stores();
    let bus = FakeBus::default();
    a.store.enable_supervisor_handoff_for_tests();
    assert_eq!(file(&a), AskRecipientKind::Supervisor);
    let question = issue(&a, &bus, NOW + 1).await;
    assert_eq!(consume_at(&b, &question, NOW + 2).await, Settled::Ack);
    deliver_pending(&b, &a, &bus, NOW + 3).await;
    let later = NOW + RETENTION_MS - 4;
    a.pass(later);
    assert!(pending(&a).is_empty());
    assert_eq!(wakes(&b, later).len(), 1);
    a.store
        .resolve_user_ask_by(ASK, HIRE_SESSION, false, None, later)
        .unwrap();
    assert_eq!(deliver_pending(&a, &b, &bus, later).await.len(), 1);
    assert_eq!(consume_at(&b, &question, later + 1).await, Settled::Ack);
    assert!(wakes(&b, later + 1).is_empty());
    assert!(b
        .store
        .answer_supervisor_ask(ASK, Some(AGENT), Some("late"), None, later + 1)
        .is_err());
    assert_eq!(a.store.get(ASK).unwrap().unwrap().canceled_at, Some(later));
}

/// The origin can have applied the answer and then gone back to an older copy of its store.
/// The holder doesn't send that answer again.
#[tokio::test]
async fn remote_supervisor_accepted_question_without_an_answer_goes_to_the_person() {
    let (a, b) = stores();
    let bus = FakeBus::default();
    a.store.enable_supervisor_handoff_for_tests();
    assert_eq!(file(&a), AskRecipientKind::Supervisor);
    let question = issue(&a, &bus, NOW + 1).await;
    assert_eq!(consume_at(&b, &question, NOW + 2).await, Settled::Ack);
    deliver_pending(&b, &a, &bus, NOW + 3).await;
    a.pass(NOW + RETENTION_MS - 1);
    assert!(pending(&a).is_empty());
    a.pass(NOW + RETENTION_MS);
    assert_eq!(pending(&a), [ASK]);
    deliver_pending(&a, &b, &bus, NOW + RETENTION_MS).await;
    assert!(wakes(&b, NOW + RETENTION_MS).is_empty());
}

#[tokio::test]
async fn remote_supervisor_claim_moves_before_custody_and_origin_escalates_without_redirecting() {
    let (a, b) = stores();
    let bus = FakeBus::default();
    a.store.enable_supervisor_handoff_for_tests();
    assert_eq!(file(&a), AskRecipientKind::Supervisor);
    let question = issue(&a, &bus, NOW + 1).await;
    a.claim(C, 3);
    a.pass(NOW + 2);
    assert_eq!(pending(&a), [ASK]);
    assert_eq!(deliver_pending(&a, &b, &bus, NOW + 2).await.len(), 1);
    assert_eq!(consume_at(&b, &question, NOW + 3).await, Settled::Ack);
    assert!(wakes(&b, NOW + 3).is_empty());
}

/// The computer that accepted the question may never come back, so the person gets it as
/// soon as the supervisor lives elsewhere. What the lost computer decides after that
/// comes too late.
#[tokio::test]
async fn remote_supervisor_claim_moves_after_custody_and_the_person_gets_the_question() {
    let (a, b) = stores();
    let bus = FakeBus::default();
    a.store.enable_supervisor_handoff_for_tests();
    assert_eq!(file(&a), AskRecipientKind::Supervisor);
    let question = issue(&a, &bus, NOW + 1).await;
    assert_eq!(consume_at(&b, &question, NOW + 2).await, Settled::Ack);
    deliver_pending(&b, &a, &bus, NOW + 3).await;
    a.pass(NOW + 4);
    assert!(pending(&a).is_empty());

    a.claim(C, 3);
    a.pass(NOW + 5);
    assert_eq!(pending(&a), [ASK]);

    b.store
        .answer_supervisor_ask(ASK, Some(AGENT), Some("late"), None, NOW + 6)
        .unwrap();
    assert_eq!(deliver_pending(&b, &a, &bus, NOW + 7).await.len(), 1);
    a.pass(NOW + 8);
    assert!(a.store.get(ASK).unwrap().unwrap().answered_at.is_none());
    assert_eq!(pending(&a), [ASK]);
}

#[tokio::test]
async fn remote_supervisor_retirement_after_custody_escalates_on_the_origin() {
    let (a, b, epoch) = stores_with_holder_epoch();
    let bus = FakeBus::default();
    a.store.enable_supervisor_handoff_for_tests();
    assert_eq!(file(&a), AskRecipientKind::Supervisor);
    let question = issue(&a, &bus, NOW + 1).await;
    assert_eq!(consume_at(&b, &question, NOW + 2).await, Settled::Ack);
    deliver_pending(&b, &a, &bus, NOW + 3).await;
    let mut retired = identity(AGENT, "Supervisor", "assistant", None);
    retired.status = "retired".into();
    retired.terminal_at_ms = Some(NOW + 4);
    retired.updated_at_ms = NOW + 4;
    retired.agent_generation = 2;
    b.store
        .apply_agent_identity_page(
            &IdentityPage {
                incarnation: "0123456789abcdef".into(),
                generation: 2,
                cursor: 2,
                entries: vec![IdentityEntry {
                    seq: 2,
                    op: "agent.dispose".into(),
                    agent_id: AGENT.into(),
                    agent_generation: 2,
                    row: retired,
                    claims: vec![],
                    old_display_name: None,
                    new_display_name: None,
                    status: None,
                    merged_into: None,
                }],
            },
            epoch,
            NOW + 4,
        )
        .unwrap();
    assert!(pending(&a).is_empty());
    assert_eq!(deliver_pending(&b, &a, &bus, NOW + 5).await.len(), 1);
    assert_eq!(pending(&a), [ASK]);
}

#[tokio::test]
async fn remote_supervisor_stale_answer_cannot_settle_new_revision() {
    let (a, b) = stores();
    let bus = FakeBus::default();
    a.store.enable_supervisor_handoff_for_tests();
    assert_eq!(file(&a), AskRecipientKind::Supervisor);
    let question = issue(&a, &bus, NOW + 1).await;
    assert_eq!(consume_at(&b, &question, NOW + 2).await, Settled::Ack);
    update(&a, NOW + 3);
    b.store
        .answer_supervisor_ask(ASK, Some(AGENT), Some("old answer"), None, NOW + 4)
        .unwrap();
    deliver_pending(&b, &a, &bus, NOW + 5).await;
    assert!(a.store.get(ASK).unwrap().unwrap().answered_at.is_none());
    let revised = issue(&a, &bus, NOW + 6).await;
    assert_eq!(consume_at(&b, &revised, NOW + 7).await, Settled::Ack);
    assert_eq!(consume_at(&b, &question, NOW + 8).await, Settled::Ack);
    let inbox = wakes(&b, NOW + 8);
    assert_eq!(inbox.len(), 1);
    assert!(
        render_body(&inbox[0], None, RenderMode::Idle, &CoreTemplates::default())
            .unwrap()
            .contains("Revised question")
    );
    b.store
        .answer_supervisor_ask(ASK, Some(AGENT), Some("new answer"), None, NOW + 9)
        .unwrap();
    deliver_pending(&b, &a, &bus, NOW + 10).await;
    let ask = a.store.get(ASK).unwrap().unwrap();
    assert_eq!(ask.answer.as_deref(), Some("new answer"));
}

#[tokio::test]
async fn production_routes_remote_supervisor_questions_as_v2_and_v1_reader_rejects_them() {
    let (a, b) = stores();
    let bus = FakeBus::default();
    assert_eq!(file(&a), AskRecipientKind::Supervisor);
    assert!(pending(&a).is_empty());
    let question = issue(&a, &bus, NOW + 1).await;
    // The v1 consumer terminates any frame with a different version or envelope fields.
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct V1Frame {
        v: u8,
        delivery_id: String,
        agent_id: String,
        gen: i64,
        family: Family,
        sender: Option<prefrontal_core_store::fed_handoff::Sender>,
        item: PortableItem,
    }
    let v1: V1Frame = serde_json::from_str(include_str!(
        "../../../../../test-vectors/fed-handoff/peer-v1.json"
    ))
    .unwrap();
    assert_eq!(v1.v, 1);
    assert!(valid_delivery_id(&v1.delivery_id));
    assert!(!v1.agent_id.is_empty() && v1.gen > 0);
    assert_eq!(v1.family, Family::Peer);
    assert!(v1.sender.is_some() && !v1.item.kind.is_empty());
    assert!(serde_json::from_str::<V1Frame>(&question.body).is_err());
    assert_eq!(consume_at(&b, &question, NOW + 2).await, Settled::Ack);
    assert_eq!(wakes(&b, NOW + 2).len(), 1);
}
