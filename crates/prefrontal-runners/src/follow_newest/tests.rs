use super::*;
use crate::entorhinal_session_sync::{self, tests::Fake};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core_store::{
    dev_descriptor,
    inbox::{
        ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, InboxAttempt,
        InboxClaim, InboxContext, InboxTarget, ReceiptOutcome, RenderedMember, RUNNER_HEAD_ADAPTER,
    },
    open_migrated_for_tests, ScratchDir,
};
use serde_json::json;
use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{Arc, Mutex},
};

mod rollback;

const AGENT: &str = "head";
const A: &str = "ses_previous_head";
const B: &str = "ses_registered_head";
const C: &str = "ses_replacement_head";
const B_HARNESS: &str = "claude-code";
const ROOT: &str = prefrontal_test_support::test_absolute_path!("/project");
const NOW: i64 = 1_800_000_000_000;

struct Fixture {
    _scratch: ScratchDir,
    db: PathBuf,
    store: Arc<AlfonsoCoreStore>,
}

impl Fixture {
    fn new() -> Self {
        Self::with_model(json!({"provider":"test","model":"a"}))
    }

    fn with_model(model: Value) -> Self {
        Self::with_chat(model, "opencode2", A, "thalamus-harness")
    }

    fn with_chat(model: Value, harness: &str, session: &str, runner: &str) -> Self {
        let scratch = ScratchDir::new("follow-newest-head");
        let db = scratch.join("store.db");
        let store =
            open_migrated_for_tests(&dev_descriptor("follow-head", db.to_string_lossy())).unwrap();
        store
            .register_inbox_test_head(AGENT, harness, session)
            .unwrap();
        let binding = RunnerHeadBinding {
            agent_id: AGENT.into(),
            runner_module: runner.into(),
            harness: harness.into(),
            native_session: session.into(),
            project_root: ROOT.into(),
            model,
            plan: json!({}),
            plan_identity: "a-plan".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        store.record_runner_head_plan(&binding, NOW - 1).unwrap();
        store
            .mark_runner_head_adopted(AGENT, "a-plan", NOW - 1)
            .unwrap();
        store.register_head_session_scope(AGENT, NOW - 1).unwrap();
        Self {
            _scratch: scratch,
            db,
            store: Arc::new(store),
        }
    }

    fn reopen(self) -> Self {
        let Self {
            _scratch,
            db,
            store,
        } = self;
        drop(store);
        let reopened =
            open_migrated_for_tests(&dev_descriptor("follow-head", db.to_string_lossy())).unwrap();
        Self {
            _scratch,
            db,
            store: Arc::new(reopened),
        }
    }

    fn trigger(&self) {
        let epoch = self
            .store
            .inbox_target_residence(&target())
            .unwrap()
            .unwrap()
            .epoch;
        assert!(self
            .store
            .request_follow_newest(AGENT, "opencode2", "thalamus-harness", A, epoch, NOW)
            .unwrap());
    }

    fn binding(&self) -> RunnerHeadBinding {
        self.store.runner_head_binding(AGENT).unwrap().unwrap()
    }

    fn message(&self, key: &str) -> String {
        self.message_at(key, NOW - 60_100)
    }

    fn message_at(&self, key: &str, at: i64) -> String {
        self.store
            .inbox_insert(
                &InboxContext::core("test", Attention::Wake),
                &target(),
                &Notice::new(key, Content::text("Hello"), Attention::Wake),
                &[],
                at,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    fn claim(&self, item: &str, now: i64) -> ClaimReply {
        self.store
            .inbox_claim(&InboxClaim {
                target: target(),
                candidate_ids: vec![item.into()],
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: self
                    .store
                    .inbox_target_residence(&target())
                    .unwrap()
                    .unwrap()
                    .epoch,
                observation: ActivityObservation {
                    boot_id: "runner".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: now,
            })
            .unwrap()
    }

    fn hand_over(&self, item: &str, now: i64) -> InboxAttempt {
        let reply = self.claim(item, now);
        let ClaimReply::Claimed(claim) = reply else {
            panic!("expected {item} to be claimable, got {reply:?}")
        };
        let id = &claim.attempt.attempt_id;
        assert_eq!(claim.attempt.adapter, RUNNER_HEAD_ADAPTER);
        assert_eq!(
            self.store
                .inbox_commit_bytes(&BytesCommit {
                    attempt_id: id.clone(),
                    bytes: b"Hello".to_vec(),
                    bytes_hash: "hello".into(),
                    members: vec![RenderedMember {
                        item_id: item.into(),
                        kept: true,
                        render_failed: false,
                        counted_only: false
                    }],
                    wire_request: json!({"send_id":claim.attempt.send_id}),
                    named_unconfirmed: vec![],
                    ride_only_ids: vec![],
                    now_ms: now,
                })
                .unwrap(),
            BytesReply::Ready
        );
        assert!(self.store.inbox_mark_sending(id, now).unwrap());
        self.store.inbox_mark_send_returned(id, now).unwrap();
        self.store.inbox_attempt(id).unwrap().unwrap()
    }

    fn state(&self, item: &str) -> String {
        rusqlite::Connection::open(&self.db)
            .unwrap()
            .query_row(
                "SELECT state FROM inbox_item WHERE item_id=?1",
                [item],
                |r| r.get(0),
            )
            .unwrap()
    }

    async fn pass(&self, sessions: &dyn SessionService, runner: &TestRunner, now: i64) {
        run_due(
            &self.store,
            sessions,
            &crate::inbox::runner_head::RunnerHeadQueueState::default(),
            runner,
            runner,
            now,
        )
        .await;
    }
}

#[tokio::test]
async fn newer_chat_with_a_model_does_not_inherit_the_previous_tier_or_variant() {
    let f = Fixture::with_model(json!({
        "provider":"openai", "model":"previous-model", "variant":"high", "service_tier":"fast"
    }));
    let response: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/broca-head-selection-v2/after/session.head.json"
    ))
    .unwrap();
    let runner = TestRunner::default();
    runner
        .b_heads
        .lock()
        .unwrap()
        .push_back(Ok(response["result"].clone()));
    f.trigger();
    f.pass(&sessions(B), &runner, NOW).await;

    let f = f.reopen();
    let binding = f.binding();
    assert_eq!(binding.native_session, B);
    assert_eq!(binding.model, response["result"]["model"]);
}

fn target() -> InboxTarget {
    InboxTarget::Head(AGENT.into())
}

fn sessions(session: &str) -> Fake {
    let harness = if session == A { "opencode2" } else { B_HARNESS };
    Fake {
        pages: Mutex::new(VecDeque::from([Ok(serde_json::to_vec(&json!({"result":{"sessions":[{
            "harness":harness,"runner":"thalamus-harness","session":session,"project_root":ROOT,"registered_at_ms":100,
        }], "next_cursor":null}})).unwrap())])),
        ..Fake::default()
    }
}

#[derive(Default)]
struct TestRunner {
    calls: Mutex<Vec<(String, String, Value)>>,
    status: Mutex<Option<Result<Value, ErrorBody>>>,
    head: Mutex<Option<ErrorBody>>,
    a_heads: Mutex<VecDeque<Result<Value, ErrorBody>>>,
    b_heads: Mutex<VecDeque<Result<Value, ErrorBody>>>,
    missing_adoption: Option<&'static str>,
}

#[async_trait::async_trait]
impl Runner for TestRunner {
    async fn read(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
        method: &'static str,
        params: Value,
    ) -> Result<Value, ErrorBody> {
        assert_eq!(runner, "thalamus-harness");
        assert_eq!(harness, if session == A { "opencode2" } else { B_HARNESS });
        self.calls
            .lock()
            .unwrap()
            .push((session.into(), method.into(), params));
        match method {
            "session.send_status" => {
                assert_eq!(session, A);
                self.status
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("unexpected status probe")
            }
            "session.head" => {
                if session == A {
                    return self
                        .a_heads
                        .lock()
                        .unwrap()
                        .pop_front()
                        .expect("unexpected A head");
                }
                if let Some(reply) = self.b_heads.lock().unwrap().pop_front() {
                    return reply;
                }
                if let Some(error) = self.head.lock().unwrap().take() {
                    return Err(error);
                }
                Ok(
                    json!({"history_version":0,"incarnation":"recorded","updated_at":1,"last_ordinal":1,
                    "model":{"provider":"test","model":"b","variant":"high"},"service_tier":"standard"}),
                )
            }
            _ => panic!("unexpected runner method {method}"),
        }
    }

    async fn publish_scope(&self) -> Result<(), ErrorBody> {
        self.calls
            .lock()
            .unwrap()
            .push((B.into(), "publish".into(), Value::Null));
        Ok(())
    }

    async fn adopt(&self, binding: &RunnerHeadBinding) -> Result<Adoption, ErrorBody> {
        assert!(matches!(binding.native_session.as_str(), B | C));
        assert_eq!(binding.plan_identity, "b-plan");
        assert_eq!(binding.model["model"], "b");
        assert_eq!(binding.model["variant"], "high");
        assert_eq!(binding.model["service_tier"], "standard");
        self.calls.lock().unwrap().push((
            binding.native_session.clone(),
            "adopt".into(),
            Value::Null,
        ));
        if self.missing_adoption == Some(binding.native_session.as_str()) {
            return Ok(Adoption::MissingSession);
        }
        Ok(Adoption::Adopted { generation: 3 })
    }
}

#[async_trait::async_trait]
impl Compose for TestRunner {
    async fn compose(&self, binding: &RunnerHeadBinding) -> Result<ComposedPlan, ErrorBody> {
        assert!(matches!(binding.native_session.as_str(), B | C));
        self.calls
            .lock()
            .unwrap()
            .push((B.into(), "compose".into(), Value::Null));
        Ok(ComposedPlan {
            value: json!({}),
            identity: "b-plan".into(),
            guard: None,
            routes: None,
        })
    }
}

struct DestinationSender {
    store: Arc<AlfonsoCoreStore>,
    calls: Mutex<Vec<String>>,
}

struct LeftSender;

#[async_trait::async_trait]
impl crate::inbox::runner_head::RunnerHeadSender for LeftSender {
    async fn send(&self, agent: &str, _: Value) -> Result<Value, ErrorBody> {
        assert_eq!(agent, AGENT);
        Err(ErrorBody::new("session_left", "left"))
    }
}

#[async_trait::async_trait]
impl crate::inbox::runner_head::RunnerHeadSender for DestinationSender {
    async fn send(&self, agent: &str, request: Value) -> Result<Value, ErrorBody> {
        let binding = self.store.runner_head_binding(agent).unwrap().unwrap();
        assert_eq!(binding.native_session, B);
        assert!(binding.adopted_at_ms.is_some());
        self.calls
            .lock()
            .unwrap()
            .push(request["send_id"].as_str().unwrap().into());
        Ok(json!({"state":"finished"}))
    }
}

async fn deliver_once_on_b(f: &Fixture, item: &str, now: i64) {
    let delivery = f.hand_over(item, now);
    assert_eq!(delivery.address["session"], B);
    let send_id = delivery.send_id.clone();
    let sender = Arc::new(DestinationSender {
        store: Arc::clone(&f.store),
        calls: Mutex::default(),
    });
    crate::inbox::runner_head::RunnerHeadAdapter::new(Arc::clone(&f.store), sender.clone())
        .with_receipt_clock(Arc::new(std::sync::atomic::AtomicI64::new(now)))
        .deliver(delivery)
        .await;
    assert_eq!(*sender.calls.lock().unwrap(), vec![send_id]);
    assert_eq!(f.state(item), "landed");
    assert!(!matches!(f.claim(item, now + 1), ClaimReply::Claimed(_)));
}

#[tokio::test]
async fn undo_refuses_to_register_a_and_delivers_the_next_message_at_b_once() {
    let f = Fixture::new();
    let item = f.message("next");
    let sessions = sessions(B);
    sessions
        .pages
        .lock()
        .unwrap()
        .push_front(Ok(serde_json::to_vec(&json!({"result": {
            "sessions": [{"harness":"opencode2","runner":"thalamus-harness","session":A,
                "project_root":ROOT,"registered_at_ms":99}], "next_cursor":"next-page"
        }}))
        .unwrap()));
    sessions
        .registration_head_replies
        .lock()
        .unwrap()
        .push_back(Err(ErrorBody::new("session_left", "left")));
    entorhinal_session_sync::sync_head_bindings(&f.store, &sessions, true, NOW, Some(AGENT)).await;
    assert!(sessions
        .calls(crate::entorhinal_sessions::REGISTER)
        .is_empty());
    assert!(!matches!(f.claim(&item, NOW), ClaimReply::Claimed(_)));
    let runner = TestRunner::default();
    for now in NOW..NOW + 3 {
        f.pass(&sessions, &runner, now).await;
    }
    let queries = sessions.calls("agent.sessions");
    assert_eq!(queries.len(), 2);
    let second: Value = serde_json::from_str(&queries[1]).unwrap();
    assert_eq!(second["params"]["cursor"], "next-page");
    assert_eq!(second["params"]["open"], true);
    deliver_once_on_b(&f, &item, NOW + 3).await;
}

#[tokio::test]
async fn a_message_finished_on_a_is_not_available_for_delivery_on_b() {
    let f = Fixture::new();
    let item = f.message("old");
    let send = f.hand_over(&item, NOW - 1);
    f.trigger();
    let sessions = sessions(B);
    let runner = TestRunner {
        status: Mutex::new(Some(Ok(json!({"state":"finished"})))),
        ..Default::default()
    };
    for now in NOW..NOW + 3 {
        f.pass(&sessions, &runner, now).await;
    }
    assert_eq!(f.binding().native_session, B);
    assert_eq!(f.state(&item), "landed");
    assert!(!matches!(f.claim(&item, NOW + 3), ClaimReply::Claimed(_)));
    assert_eq!(
        runner.calls.lock().unwrap()[0],
        (
            A.into(),
            "session.send_status".into(),
            json!({"send_id":send.send_id})
        )
    );
}

#[tokio::test]
async fn following_only_returns_proven_unsent_messages_and_keeps_refusal_backoff() {
    use rusqlite::OptionalExtension;

    let spend_reset = NOW + 60_000;
    for (status, expected, retry_at) in [
        (
            Err(ErrorBody::new("send_retracted", "fixture")),
            "pending",
            None,
        ),
        (
            Ok(json!({"state":"not_delivered","reason":"handover_failed"})),
            "pending",
            Some(NOW + prefrontal_core_store::inbox::REFUSAL_RETRY_MS),
        ),
        (
            Ok(json!({"state":"not_delivered",
                "reason":cortexkit_role_llm_runner::send::REASON_SPEND_LIMIT_REACHED,
                "detail":{"limit":{"reason":"declined","resets_at_ms":spend_reset}}
            })),
            "pending",
            Some(spend_reset),
        ),
        (
            Ok(json!({"state":"not_delivered",
                "reason":cortexkit_role_llm_runner::send::REASON_HOST_REFUSED,
            })),
            "retired",
            None,
        ),
        (
            Err(ErrorBody::new(
                crate::llm_runner_consumer::SEND_OUTCOME_UNKNOWN,
                "fixture",
            )),
            "unconfirmed",
            None,
        ),
    ] {
        let f = Fixture::new();
        let landed = f.message_at("finished-on-a", NOW - 122_000);
        let first = f.hand_over(&landed, NOW - 61_000);
        f.store
            .inbox_receipt(&first.attempt_id, &ReceiptOutcome::Landed, NOW - 61_000)
            .unwrap();
        let outstanding = f.message("outstanding-on-a");
        let old = f.hand_over(&outstanding, NOW - 1);
        f.trigger();
        let runner = TestRunner {
            status: Mutex::new(Some(status)),
            ..Default::default()
        };
        for now in NOW..NOW + 3 {
            f.pass(&sessions(B), &runner, now).await;
        }
        assert_eq!(f.binding().native_session, B);
        assert_eq!(f.state(&outstanding), expected);
        assert_eq!(f.state(&landed), "landed");
        let conn = rusqlite::Connection::open(&f.db).unwrap();
        let backoff: Option<(String, Option<i64>)> = conn
            .query_row(
                "SELECT kind,retry_at_ms FROM inbox_claim_block WHERE item_id=?1",
                [&outstanding],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .unwrap();
        if let Some(retry_at) = retry_at {
            let (kind, deadline) = backoff.unwrap();
            assert_eq!(kind, "backoff");
            assert_eq!(deadline, Some(retry_at));
            assert!(!matches!(
                f.claim(&outstanding, retry_at - 1),
                ClaimReply::Claimed(_)
            ));
            deliver_once_on_b(&f, &outstanding, retry_at).await;
        } else if expected == "pending" {
            assert!(backoff.is_none());
            deliver_once_on_b(&f, &outstanding, NOW + 3).await;
        } else {
            let refusal: String = conn
                .query_row(
                    "SELECT code FROM inbox_target_refusal WHERE item_id=?1",
                    [&outstanding],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                refusal,
                if expected == "retired" {
                    "host_refused"
                } else {
                    "outcome_unknown"
                }
            );
            assert!(!matches!(
                f.claim(&outstanding, NOW + 3),
                ClaimReply::Claimed(_)
            ));
        }
        assert_eq!(
            runner.calls.lock().unwrap()[0].2,
            json!({"send_id":old.send_id})
        );
    }
}

#[tokio::test]
async fn unreadable_status_of_a_send_keeps_a_and_blocks_messages() {
    let f = Fixture::new();
    let old = f.message("old");
    let delivery = f.hand_over(&old, NOW - 1);
    let next = f.message("next");
    crate::inbox::runner_head::RunnerHeadAdapter::new(Arc::clone(&f.store), Arc::new(LeftSender))
        .with_receipt_clock(Arc::new(std::sync::atomic::AtomicI64::new(NOW)))
        .deliver(delivery)
        .await;
    assert!(f.store.follow_newest_attempt(AGENT).unwrap().is_some());
    let runner = TestRunner {
        status: Mutex::new(Some(Err(ErrorBody::new("timeout", "timeout")))),
        ..Default::default()
    };
    f.pass(&sessions(B), &runner, NOW).await;
    assert_eq!(f.binding().native_session, A);
    assert_eq!(f.state(&old), "in_flight");
    assert!(!matches!(f.claim(&next, NOW + 1), ClaimReply::Claimed(_)));
    assert_eq!(runner.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn moving_b_is_rechecked_after_backoff_and_then_adopted() {
    let f = Fixture::new();
    let item = f.message("next");
    f.trigger();
    let runner = TestRunner {
        head: Mutex::new(Some(ErrorBody::new("session_moving", "moving"))),
        ..Default::default()
    };
    f.pass(&sessions(B), &runner, NOW).await;
    f.pass(&sessions(B), &runner, NOW + 1).await;
    assert_eq!(f.binding().native_session, A);
    assert_eq!(runner.calls.lock().unwrap().len(), 1);
    for now in NOW + 1_000..NOW + 1_003 {
        f.pass(&sessions(B), &runner, now).await;
    }
    deliver_once_on_b(&f, &item, NOW + 1_003).await;
}

#[tokio::test]
async fn the_registry_naming_a_leaves_one_notice_and_is_asked_again_after_an_hour() {
    let f = Fixture::new();
    f.trigger();
    let sessions = sessions(A);
    let runner = TestRunner::default();
    f.pass(&sessions, &runner, NOW).await;
    f.pass(&sessions, &runner, NOW + 300_000).await;
    assert!(runner.calls.lock().unwrap().is_empty());
    assert_eq!(sessions.calls("agent.sessions").len(), 1);
    assert_eq!(f.binding().native_session, A);
    assert_eq!(
        f.store.follow_newest_attempt(AGENT).unwrap().unwrap().phase,
        Phase::Find
    );
    f.pass(&sessions, &runner, NOW + 3_600_000).await;
    assert_eq!(sessions.calls("agent.sessions").len(), 2);
    let conn = rusqlite::Connection::open(&f.db).unwrap();
    let notices: i64 = conn
        .query_row(
            "SELECT count(*) FROM user_notice_client_reply WHERE client_id LIKE 'no-newest-chat:%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(notices, 1);
}

#[tokio::test]
async fn following_raises_the_scope_above_the_epoch_already_known_at_b() {
    let f = Fixture::new();
    let before = f
        .store
        .session_scope_for_agent(AGENT)
        .unwrap()
        .unwrap()
        .scope_epoch;
    let b_remembered = before + 50;
    let item = f.message("next");
    f.trigger();
    let runner = TestRunner::default();
    let sessions = sessions(B);
    f.pass(&sessions, &runner, NOW).await;
    let scope = f.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    assert_eq!(
        scope.bound_session.as_deref(),
        Some("claude-code:ses_registered_head")
    );
    assert!(scope.scope_epoch > b_remembered);
    f.pass(&sessions, &runner, NOW + 1).await;
    f.pass(&sessions, &runner, NOW + 2).await;
    deliver_once_on_b(&f, &item, NOW + 3).await;
}

#[tokio::test]
async fn reopening_after_bind_and_after_pin_resumes_b_without_replaying_a() {
    let mut f = Fixture::new();
    let item = f.message("uncertain");
    let send = f.hand_over(&item, NOW - 1);
    f.store
        .inbox_receipt(&send.attempt_id, &ReceiptOutcome::Unknown, NOW - 1)
        .unwrap();
    assert_eq!(f.state(&item), "unconfirmed");
    f.trigger();
    let runner = TestRunner {
        status: Mutex::new(Some(Err(ErrorBody::new("unknown_send", "not recorded")))),
        ..Default::default()
    };
    f.pass(&sessions(B), &runner, NOW).await;
    assert_eq!(f.binding().native_session, B);
    assert!(f.binding().plan_identity.is_empty() && f.binding().adopted_at_ms.is_none());
    assert!(!matches!(f.claim(&item, NOW + 1), ClaimReply::Claimed(_)));

    f = f.reopen();
    let runner_after_bind = TestRunner::default();
    f.pass(&sessions(B), &runner_after_bind, NOW + 1).await;
    assert_eq!(f.binding().plan_identity, "b-plan");
    assert!(f.binding().adopted_at_ms.is_none());
    assert!(!matches!(f.claim(&item, NOW + 2), ClaimReply::Claimed(_)));

    f = f.reopen();
    let runner_after_pin = TestRunner::default();
    f.pass(&sessions(B), &runner_after_pin, NOW + 2).await;
    assert!(f.binding().adopted_at_ms.is_some());
    let calls = runner_after_pin.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(_, method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["publish", "adopt"]
    );
    deliver_once_on_b(&f, &item, NOW + 3).await;
}

#[tokio::test]
async fn adoption_of_a_missing_chat_rediscovers_its_replacement_after_restart() {
    let f = Fixture::new();
    let waiting = f.message("still-pending");
    f.trigger();
    let runner = TestRunner {
        missing_adoption: Some(B),
        ..Default::default()
    };
    f.pass(&sessions(B), &runner, NOW).await;
    f.pass(&sessions(B), &runner, NOW + 1).await;
    assert_eq!(f.binding().native_session, B);
    assert!(!f.binding().plan_identity.is_empty());

    let f = f.reopen();
    f.pass(&sessions(C), &runner, NOW + 2).await;
    let attempt = f.store.follow_newest_attempt(AGENT).unwrap().unwrap();
    assert_eq!(attempt.phase, Phase::Find);
    assert_eq!(attempt.retry_at_ms, NOW + 2);
    assert!(!matches!(
        f.claim(&waiting, NOW + 2),
        ClaimReply::Claimed(_)
    ));
    for now in NOW + 3..NOW + 6 {
        f.pass(&sessions(C), &runner, now).await;
    }
    assert_eq!(f.binding().native_session, C);
    assert!(f.binding().adopted_at_ms.is_some());
    assert!(f.store.follow_newest_attempt(AGENT).unwrap().is_none());
    assert_eq!(f.hand_over(&waiting, NOW + 6).address["session"], C);
}
