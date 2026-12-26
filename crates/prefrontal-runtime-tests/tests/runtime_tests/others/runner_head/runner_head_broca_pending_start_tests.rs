use super::*;
use crate::inbox::runner_head::RunnerHeadSender;
use crate::manager_runtime::ManagerRuntime;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core_store::runner_head::{CreatingPlan, RunnerHeadBinding};
use prefrontal_core_store::user_notice::UserNotice;
use std::sync::atomic::AtomicI64;

const NOW: i64 = 1_794_700_000_000;
const HOUR: i64 = 3_600_000;
const MODEL_REFUSAL: &str = "plan.model is not a supported model and tier selection";

fn unsupported_model() -> ErrorBody {
    let mut body = ErrorBody::new("invalid_params", MODEL_REFUSAL);
    body.detail = Some(json!({"field":"plan.model", "reason":"unsupported_model"}));
    body
}

struct Sender {
    runtime: ManagerRuntime,
    backend: Arc<Backend>,
    replacement: Mutex<Option<Value>>,
    calls: Mutex<Vec<Value>>,
    refusal: ErrorBody,
    refused_model: Value,
    refused_plans: Mutex<Vec<String>>,
}

#[async_trait]
impl RunnerHeadPort for Sender {
    async fn call(&self, method: &str, request: Value) -> Result<Value, ErrorBody> {
        assert_eq!(method, OP_SESSION_SEND);
        let mut calls = self.calls.lock().unwrap();
        let refuse = if self.refusal.code == "transient" {
            calls.is_empty()
        } else {
            request["plan"]["model"] == self.refused_model
        };
        calls.push(request);
        if refuse {
            Err(self.refusal.clone())
        } else {
            Ok(json!({"state":"active", "run_id":"run-after-refusal"}))
        }
    }
}

#[async_trait]
impl RunnerHeadSender for Sender {
    async fn send(&self, agent: &str, request: Value) -> Result<Value, ErrorBody> {
        self.send_with_context(agent, request, &mut None).await
    }

    async fn send_with_context(
        &self,
        agent: &str,
        request: Value,
        refused_plan: &mut Option<CreatingPlan>,
    ) -> Result<Value, ErrorBody> {
        let reply = self.runtime
            .runner_head_send_using_with_context(agent, request, self, &captured_describe(), refused_plan)
            .await;
        if let Some(plan) = refused_plan.as_ref() {
            self.refused_plans.lock().unwrap().push(plan.identity.clone());
        }
        let replacement = self.replacement.lock().unwrap().take();
        if let Some(replacement) = replacement {
            assert_eq!(reply.as_ref().unwrap_err().code, "invalid_params");
            self.runtime.runner_head_start_using(replacement, &*self.backend).await.unwrap();
        }
        reply
    }
}

struct Fixture {
    sender: Arc<Sender>,
    adapter: RunnerHeadAdapter,
    params: Value,
    clock: Arc<AtomicI64>,
    claim: InboxClaim,
    dir: prefrontal_test_support::ScratchDir,
}

impl Fixture {
    async fn new(refusal: ErrorBody) -> Self {
        let (runtime, backend, mut params, dir) = broca_fixture();
        params["model"] = json!({"provider":"openai", "model":"gpt-6-luna", "variant":"low"});
        runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
        let agent = params["agent_id"].as_str().unwrap();
        let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
        let target = InboxTarget::Head(agent.into());
        let item_id = backend.store.inbox_insert(
            &InboxContext::core("pending-start", Attention::Wake),
            &target,
            &Notice::new("pending-start", Content::text("First message"), Attention::Wake),
            &[],
                NOW - 60_000,
        ).unwrap().unwrap().item_id.unwrap();
        let claim = InboxClaim {
            target,
            candidate_ids: vec![item_id],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: backend.store.get_agent_row(agent).unwrap().unwrap().residence.unwrap().epoch,
            observation: ActivityObservation {
                boot_id: "pending-start".into(), sequence: 1, idle: true, capabilities: json!({}),
            },
            ride_only_ids: vec![], now_ms: NOW,
        };
        let sender = Arc::new(Sender {
            runtime, backend: Arc::new(backend), replacement: Mutex::new(None),
            calls: Default::default(), refusal, refused_model: binding.plan["model"].clone(),
            refused_plans: Default::default(),
        });
        let clock = Arc::new(AtomicI64::new(NOW));
        let adapter = RunnerHeadAdapter::new(sender.backend.store.clone(), sender.clone()).with_receipt_clock(clock.clone());
        Self { sender, adapter, params, clock, claim, dir }
    }

    fn agent(&self) -> &str {
        self.params["agent_id"].as_str().unwrap()
    }

    fn store(&self) -> &prefrontal_core_store::AlfonsoCoreStore {
        &self.sender.backend.store
    }

    fn binding(&self) -> RunnerHeadBinding {
        self.store().runner_head_binding(self.agent()).unwrap().unwrap()
    }

    fn replacement(&self) -> Value {
        let mut params = self.params.clone();
        params["model"] = json!(model());
        params
    }

    async fn start(&self, params: Value) -> Result<Value, ErrorBody> {
        self.sender.runtime.runner_head_start_using(params, &*self.sender.backend).await
    }

    fn notice(&self) -> Option<UserNotice> {
        self.store().get_user_notice_by_key("system", "system", &format!("head-delivery-refusals:{}", self.agent())).unwrap()
    }

    fn scan_refusals(&self, now: i64) {
        self.store()
            .scan_user_notice_delivery_refusals(now, &crate::inbox::runner_head::delivery_refusal_notices())
            .unwrap();
    }

    fn claim_at(&self, now_ms: i64) -> InboxClaim {
        let mut claim = self.claim.clone();
        claim.now_ms = now_ms;
        claim.expected_residence_epoch = self.store().get_agent_row(self.agent()).unwrap().unwrap().residence.unwrap().epoch;
        claim
    }

    async fn deliver(&self, now: i64) {
        self.clock.store(now, Ordering::Relaxed);
        deliver_first_inbox_attempt(self.store(), &self.adapter, &self.claim_at(now)).await;
    }

    fn held_at(&self, now: i64) {
        assert_eq!(self.store().inbox_claim(&self.claim_at(now)).unwrap(), ClaimReply::NothingClaimable);
    }
}

#[tokio::test]
async fn broca_first_send_uses_replacement_model_and_root_after_refusal() {
    let f = Fixture::new(unsupported_model()).await;
    let old = f.binding();
    f.deliver(NOW).await;

    let mut params = f.replacement();
    let new_root = f.dir.path().join("replacement-root");
    std::fs::create_dir(&new_root).unwrap();
    params["project_root"] = json!(new_root);
    let replacement = f.start(params.clone()).await.unwrap();
    assert_eq!(replacement["session"], old.native_session);
    assert_eq!(replacement["awaiting_first_send"], true);
    let binding = f.binding();
    assert_ne!(binding.plan_identity, old.plan_identity);
    assert_eq!(binding.model, params["model"]);
    assert_eq!(binding.project_root, params["project_root"]);
    let residence = f.store().get_agent_row(f.agent()).unwrap().unwrap().residence.unwrap();
    assert_eq!(serde_json::from_str::<Value>(&residence.address_json).unwrap()["project_root"], params["project_root"]);

    f.deliver(NOW + 1).await;
    let calls = f.sender.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["plan"], old.plan);
    assert_eq!(calls[1]["plan"], binding.plan);
    assert_ne!(calls[0]["plan"]["model"], calls[1]["plan"]["model"]);
    assert!(f.binding().adopted_at_ms.is_some());
}

#[tokio::test]
async fn broca_first_send_refusal_alerts_once_after_five_minutes_and_retries_hourly_until_plan_changes() {
    let f = Fixture::new(unsupported_model()).await;
    f.deliver(NOW).await;
    assert!(f.notice().is_none());
    f.scan_refusals(NOW + 5 * 60_000 - 1);
    assert!(f.notice().is_none());
    f.scan_refusals(NOW + 5 * 60_000);
    let first = f.notice().expect("five minutes after the refusal the person hears of it");
    assert!(first.body.as_ref().unwrap().contains(MODEL_REFUSAL));
    assert_eq!(f.store().inbox_scheduler_next_action_at(NOW).unwrap(), Some(NOW + HOUR));
    f.held_at(NOW + HOUR - 1);
    assert_eq!(f.sender.calls.lock().unwrap().len(), 1);

    f.deliver(NOW + HOUR).await;
    assert_eq!(f.sender.calls.lock().unwrap().len(), 2);
    assert_eq!(f.notice().unwrap().update_count, first.update_count);
    f.held_at(NOW + 2 * HOUR - 1);

    f.start(f.params.clone()).await.unwrap();
    assert_eq!(f.sender.backend.compositions.load(Ordering::SeqCst), 1);
    f.held_at(NOW + 2 * HOUR - 1);
    f.start(f.replacement()).await.unwrap();
    assert!(f.notice().unwrap().resolved_at.is_some());
    f.deliver(NOW + HOUR + 1).await;
    assert!(f.binding().adopted_at_ms.is_some());
}

#[tokio::test]
async fn a_refused_first_send_after_a_departure_waits_and_alerts_too() {
    let f = Fixture::new(unsupported_model()).await;
    let session = RunnerHeadBinding::broca_start_session(f.agent(), Some("cut-1"));
    f.store()
        .with_board_write_for_test(|conn| {
            conn.execute("UPDATE runner_head_binding SET native_session=?2 WHERE agent_id=?1", [f.agent(), &session])?;
            conn.execute(
                "UPDATE agent SET residence_address_json=json_set(residence_address_json,'$.session',?2) WHERE agent_id=?1",
                [f.agent(), &session],
            )?;
            Ok(())
        })
        .unwrap();
    f.deliver(NOW).await;
    f.held_at(NOW + HOUR - 1);
    assert_eq!(f.sender.calls.lock().unwrap().len(), 1);
    f.scan_refusals(NOW + 5 * 60_000);
    assert!(f.notice().is_some());
}

#[tokio::test]
async fn broca_first_send_stale_refusal_cannot_hold_replacement_plan() {
    let f = Fixture::new(unsupported_model()).await;
    let old = f.binding().plan_identity;
    *f.sender.replacement.lock().unwrap() = Some(f.replacement());
    f.deliver(NOW).await;
    assert_eq!(*f.sender.refused_plans.lock().unwrap(), [old.clone()]);
    assert_ne!(f.binding().plan_identity, old);
    assert!(f.notice().is_none());
    f.deliver(NOW + 1).await;
    assert!(f.binding().adopted_at_ms.is_some());
}

#[tokio::test]
async fn broca_first_send_transient_refusal_keeps_short_retry() {
    let f = Fixture::new(ErrorBody::new("transient", "provider account list temporarily unavailable")).await;
    let identity = f.binding().plan_identity;
    f.deliver(NOW).await;
    assert_eq!(*f.sender.refused_plans.lock().unwrap(), [identity]);
    assert!(f.notice().is_none());
    f.held_at(NOW + REFUSAL_RETRY_MS - 1);
    f.deliver(NOW + REFUSAL_RETRY_MS).await;
    assert!(f.binding().adopted_at_ms.is_some());
}

#[tokio::test]
async fn pending_broca_start_cannot_switch_runner_or_harness() {
    let f = Fixture::new(unsupported_model()).await;
    let mut params = f.replacement();
    params["runner_module"] = json!("thalamus-harness");
    params["harness"] = json!("opencode2");
    let error = f.start(params).await.unwrap_err();
    assert_eq!(error.code, "runner_head_start_conflict");
    assert!(error.message.contains("not its runner"));
    assert_eq!(f.binding().runner_module, "broca");
}
