use super::operation::bounded_reply;
use super::*;
use prefrontal_core_store::{inbox::move_wait::FAMILY, AlfonsoCoreStore, ScratchDir};
use serde_json::Value;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

const RUN: &str = "paused-run";

fn fixture() -> (ScratchDir, Arc<AlfonsoCoreStore>, RunnerHeadBinding) {
    let scratch = ScratchDir::new("runner-head-move-wait");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "runner-head-move-wait",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    let binding = RunnerHeadBinding {
        agent_id: "head".into(),
        harness: "pi".into(),
        runner_module: "thalamus-harness".into(),
        native_session: "session".into(),
        project_root: scratch.path().to_string_lossy().into_owned(),
        model: json!({"provider":"p","model":"m"}),
        plan: json!({}),
        plan_identity: "plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store
        .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
        .unwrap();
    store.record_runner_head_plan(&binding, 1).unwrap();
    store
        .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
        .unwrap();
    let binding = store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap();
    (scratch, store, binding)
}

fn runtime(store: Arc<AlfonsoCoreStore>, scratch: &ScratchDir) -> ManagerRuntime {
    ManagerRuntime::new_for_tests(
        store,
        scratch.join("absent-connection.json"),
        scratch.join("store.db"),
        scratch.path().to_owned(),
    )
}

struct Runner {
    store: Arc<AlfonsoCoreStore>,
    states: Mutex<VecDeque<&'static str>>,
    cancels: Mutex<usize>,
    lose_cancel_reply: bool,
}

#[async_trait::async_trait]
impl RunnerHeadPort for Runner {
    async fn call(&self, method: &str, args: Value) -> Result<Value, ErrorBody> {
        match method {
            SESSION_HEAD => {
                let state = self
                    .states
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("unexpected head read");
                Ok(
                    json!({"history_version":0,"incarnation":"i","last_run_state":{
                        "run_id":RUN,"state":state,"reason":"account_limit"
                    }}),
                )
            }
            OP_RUN_CANCEL => {
                assert_eq!(args["run_id"], RUN);
                assert!(
                    self.store
                        .runner_head_move_wait("head")
                        .unwrap()
                        .unwrap()
                        .dispatching
                );
                *self.cancels.lock().unwrap() += 1;
                if self.lose_cancel_reply {
                    return Err(refuse("transport", "cancel reply lost"));
                }
                Ok(json!({"state":"ack"}))
            }
            _ => panic!("unexpected call {method}"),
        }
    }
}

fn vector(sample: &str) -> Value {
    let content = match sample {
        "ended" => include_str!("../../../../../test-vectors/end-account-wait-v1/ended.json"),
        "nothing" => {
            include_str!("../../../../../test-vectors/end-account-wait-v1/nothing-to-end.json")
        }
        "busy" => {
            include_str!("../../../../../test-vectors/end-account-wait-v1/not-ended-in-time.json")
        }
        "unknown" => {
            include_str!("../../../../../test-vectors/end-account-wait-v1/unknown-agent.json")
        }
        _ => unreachable!(),
    };
    serde_json::from_str(content).unwrap()
}

#[tokio::test]
async fn a_move_wait_resumed_before_cancel_gets_no_continuation() {
    let (scratch, store, binding) = fixture();
    let runtime = runtime(store.clone(), &scratch);
    let runner = Runner {
        store: store.clone(),
        states: Mutex::new(["paused", "active"].into()),
        cancels: Mutex::new(0),
        lose_cancel_reply: false,
    };
    let reply =
        bounded_reply(|| runtime.end_account_wait_using(&binding, &runner, None, None, false))
            .await
            .unwrap();
    assert_eq!(reply, vector("nothing")["reply"]);
    assert_eq!(*runner.cancels.lock().unwrap(), 0);
    assert!(!store
        .inbox_listing("head", crate::clock::now_ms())
        .unwrap()
        .entries
        .iter()
        .any(|entry| entry.item.family == FAMILY));
}

#[tokio::test]
async fn a_move_wait_restarts_after_the_cancel_without_cancelling_or_filing_twice() {
    let (scratch, store, binding) = fixture();
    {
        let runtime = runtime(store.clone(), &scratch);
        let runner = Runner {
            store: store.clone(),
            states: Mutex::new(["paused", "paused"].into()),
            cancels: Mutex::new(0),
            lose_cancel_reply: true,
        };
        let error = runtime
            .end_account_wait_using(&binding, &runner, None, None, false)
            .await
            .unwrap_err();
        assert_eq!(error.code, "transport");
        assert_eq!(*runner.cancels.lock().unwrap(), 1);
        assert!(!store
            .inbox_listing("head", crate::clock::now_ms())
            .unwrap()
            .entries
            .iter()
            .any(|entry| entry.item.family == FAMILY));
    }
    drop(store);
    let reopened = Arc::new(
        AlfonsoCoreStore::open(&prefrontal_core_store::dev_descriptor(
            "runner-head-move-wait",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    let runtime = runtime(reopened.clone(), &scratch);
    let runner = Runner {
        store: reopened.clone(),
        states: Mutex::new(["cancelled"; 4].into()),
        cancels: Mutex::new(0),
        lose_cancel_reply: false,
    };
    assert_eq!(reopened.pending_runner_head_move_waits().unwrap(), ["head"]);
    let pending = reopened.runner_head_move_wait("head").unwrap();
    assert_eq!(
        bounded_reply(|| runtime.end_account_wait_using(
            &binding,
            &runner,
            None,
            pending.clone(),
            true
        ))
        .await
        .unwrap(),
        vector("ended")["reply"]
    );
    assert_eq!(
        bounded_reply(|| runtime.end_account_wait_using(&binding, &runner, None, None, false))
            .await
            .unwrap(),
        vector("nothing")["reply"]
    );
    assert_eq!(*runner.cancels.lock().unwrap(), 0);
    assert_eq!(
        reopened
            .inbox_listing("head", crate::clock::now_ms())
            .unwrap()
            .entries
            .iter()
            .filter(|entry| entry.item.family == FAMILY)
            .count(),
        1
    );
    assert!(reopened
        .pending_runner_head_move_waits()
        .unwrap()
        .is_empty());

    use prefrontal_core_store::{
        inbox::{ActivityObservation, ClaimReply, ClaimTrigger, InboxClaim, InboxTarget},
        user_notice::UserNoticeContent,
    };
    let target = InboxTarget::Head("head".into());
    let now = crate::clock::now_ms();
    let item = reopened
        .inbox_listing("head", now)
        .unwrap()
        .entries
        .into_iter()
        .find(|entry| entry.item.family == FAMILY)
        .unwrap()
        .item;
    assert!(!item.passes_dnd());
    reopened
        .observe_runner_head_turn_end(
            &binding,
            "newer-run",
            None,
            now + 1,
            &UserNoticeContent {
                title: "fixture".into(),
                body: None,
                severity: "info".into(),
                key: None,
                attachments: None,
            },
            "fixture",
        )
        .unwrap();
    let residence = reopened.inbox_target_residence(&target).unwrap().unwrap();
    let reply = reopened
        .inbox_claim(&InboxClaim {
            target,
            candidate_ids: vec![item.item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: residence.epoch,
            observation: ActivityObservation {
                boot_id: "fixture".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: now + 120_001,
        })
        .unwrap();
    assert!(matches!(reply, ClaimReply::NothingClaimable));
    assert_eq!(
        reopened.inbox_get(&item.item_id).unwrap().unwrap().state,
        cortexkit_role_agent_inbox::read::ItemState::Retired
    );
}

#[tokio::test(start_paused = true)]
async fn a_move_wait_times_out_as_retryable_busy_and_unknown_agent_refuses() {
    let (scratch, store, _) = fixture();
    let runtime = runtime(store, &scratch);
    let start = tokio::time::Instant::now();
    let error = bounded_reply(std::future::pending).await.unwrap_err();
    assert_eq!(start.elapsed(), Duration::from_secs(20));
    assert_eq!(
        serde_json::to_value(error).unwrap(),
        vector("busy")["reply"]
    );
    let sample = vector("unknown");
    let error = runtime
        .runner_head_end_account_wait(sample["request"]["params"].clone())
        .await
        .unwrap_err();
    assert_eq!(serde_json::to_value(error).unwrap(), sample["reply"]);
}
