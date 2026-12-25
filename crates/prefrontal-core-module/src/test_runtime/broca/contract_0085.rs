//! Replies of Broca 0.8.4 and 0.8.5, before and after its contract changed.

use std::path::Path;
use std::sync::Arc;

use prefrontal_base::llm_runner_consumer::{
    contract_read_reply, decode_send_reply_envelope, mapped_module_error, parse_envelope,
    parse_run_state, plan_fetch_refusal_outcome, read_page_from_wire_value,
    read_snapshot_from_wire_value, refused_send, send_refusal_reason, LlmRunnerConsumer,
    LlmRunnerConsumerError, LlmRunnerEffectExecutor, LlmRunnerReadEnvelope, LlmRunnerReadPage,
    LlmRunnerRunState, LlmRunnerSendResponse, RawCallTransport, OP_SESSION_SEND,
};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

macro_rules! pairs {
    ($($name:literal),+ $(,)?) => {
        pub const PAIRS: &[(&str, &[u8], &[u8])] = &[$((
            $name,
            include_bytes!(concat!("../../../../../test-vectors/broca-contract-0085-v1/before/", $name)),
            include_bytes!(concat!("../../../../../test-vectors/broca-contract-0085-v1/after/", $name)),
        )),+];
    };
}

pairs!(
    "runner-role.describe.jsonl",
    "runner-session.head.known-limits.jsonl",
    "runner-session.head.unknown-limits.jsonl",
    "runner-photo-only.send.jsonl",
    "runner-photo-only.stored-message.jsonl",
    "runner-media_too_large.dimension.jsonl",
    "runner-media_too_large.bytes.jsonl",
    "runner-media_too_large.both.jsonl",
    "plan.senders.send.json",
    "plan.senders.refresh.json",
    "session.read.created_at.json",
    "session.read.display_facts.json",
);

pub fn pair(name: &str) -> (&'static [u8], &'static [u8]) {
    let (_, before, after) = PAIRS.iter().find(|(file, _, _)| *file == name).unwrap();
    (before, after)
}

struct Captured {
    pub bytes: &'static [u8],
    pub method: &'static str,
}

impl RawCallTransport for Captured {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        request: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&request).unwrap();
            if request["method"] == "session.read" {
                assert_eq!(request["params"]["include_display_facts"], true);
            }
            if request["method"] == "session.baseline" {
                let samples = crate::broca_session_change_fixtures::BASELINES;
                return Ok(crate::broca_session_change_fixtures::envelope(samples[0].1));
            }
            let bytes = if request["method"] == self.method {
                self.bytes
            } else if request["method"] == "role.describe" {
                pair("runner-role.describe.jsonl").1
            } else {
                panic!("unexpected request: {request}");
            };
            let value: Value = serde_json::from_slice(bytes).unwrap();
            // A framed serve refusal is delivered as a module error, not a RESPONSE.
            if value.get("code").is_some() {
                Err(CallError::Module(serde_json::from_slice(bytes).unwrap()))
            } else {
                Ok(bytes.to_vec())
            }
        })
    }
}

fn consumer(bytes: &'static [u8], method: &'static str) -> LlmRunnerConsumer {
    prefrontal_base::test_support::runner::consumer_with_raw_call_transport(Arc::new(Captured {
        bytes,
        method,
    }))
}

pub async fn describe(before: &'static [u8], after: &'static [u8]) {
    let before_core = consumer(before, "role.describe");
    let after_core = consumer(after, "role.describe");
    before_core.require_plans_admission().await.unwrap();
    after_core.require_plans_admission().await.unwrap();
    assert_eq!(
        before_core.step_hooks_advertised().await,
        after_core.step_hooks_advertised().await
    );
    let before = before_core.read_role_description().await.unwrap();
    let after = after_core.read_role_description().await.unwrap();
    crate::runner_head_runtime::check_contract_0085_describe(&before, &after);
    let mut diffs = Vec::new();
    crate::llm_runner_consumer::broca_role_describe_0_3_261::compare_pair(
        &mut diffs,
        "Broca 0.8.4 / 0.8.5",
        &before,
        &after,
        &["media_only_send"],
    );
    assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    use crate::fetch_plan::admission;
    for project in [
        admission::describe_advertises_system_text_default,
        admission::describe_advertises_tool_upfront,
        admission::describe_advertises_app_readers,
        admission::describe_advertises_sender_succession,
    ] {
        assert_eq!(project(&before), project(&after));
    }
    for reply in [&before, &after] {
        let checked = cortexkit_role_llm_runner::describe::check_describe(reply).unwrap();
        assert!(
            cortexkit_role_llm_runner::delivery_order::Mode::ToolResult.is_declared_by(&checked)
        );
        assert!(crate::fetch_plan::admission::describe_advertises_plans(
            reply
        ));
    }
}

pub async fn head(bytes: &'static [u8]) -> Value {
    let head = consumer(bytes, "session.head")
        .session_head(Path::new("/work/repo"), "worker")
        .await
        .unwrap();
    assert_eq!(head["last_ordinal"], 1);
    assert_eq!(head["first_ordinal"], 1);
    assert_eq!(head["last_run_state"]["state"], "active");
    head
}

pub async fn send(bytes: &'static [u8]) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
    let outcome = consumer(bytes, "session.send")
        .send_frozen(
            Path::new("/work/repo"),
            "worker",
            r#"{"send_id":"captured-send","prompt":"hello"}"#,
        )
        .await;
    if let Ok(response) = &outcome {
        let reply = decode_send_reply_envelope("session.send", bytes).unwrap();
        assert_eq!(&reply.response, response);
        assert_eq!(
            crate::inbox::broca::reply_verdict(&reply),
            crate::inbox::broca::BrocaVerdict::InCustody
        );
        assert_eq!(
            crate::inbox::runner_head::verdict(&Ok(parse_envelope("session.send", bytes).unwrap())),
            crate::inbox::runner_head::Verdict::Landed
        );
    } else if let Err(error) = &outcome {
        assert_eq!(
            crate::inbox::broca::send_error_verdict(error),
            crate::inbox::broca::BrocaVerdict::NoAnswer
        );
        let body = serde_json::from_slice(bytes).unwrap();
        assert!(matches!(
            crate::inbox::runner_head::verdict(&Err(body)),
            crate::inbox::runner_head::Verdict::Refused(_)
        ));
    }
    outcome
}

pub fn refusal(bytes: &[u8]) -> (LlmRunnerConsumerError, bool) {
    let body: subc_protocol::ErrorBody = serde_json::from_slice(bytes).unwrap();
    let retryable = refused_send::retryable_send_refusal(&body);
    let planned = plan_fetch_refusal_outcome(true, &body);
    if body.code == "plan_drift" {
        assert!(
            matches!(planned, Some(prefrontal_core::effects::DispatchOutcome::Terminal { error_code: Some(ref code), .. }) if code == "plan_drift")
        );
    } else {
        assert!(planned.is_none());
    }
    assert_eq!(
        send_refusal_reason(&body),
        format!("{}: {}", body.code, body.message)
    );
    (mapped_module_error(OP_SESSION_SEND, body), retryable)
}

pub async fn read(bytes: &'static [u8]) -> LlmRunnerReadPage {
    let value: Value = parse_envelope("session.read", bytes).unwrap();
    let _: LlmRunnerReadEnvelope = serde_json::from_value(value.clone()).unwrap();
    let page = contract_read_reply(value.clone()).unwrap();
    let snapshot = read_snapshot_from_wire_value(value.clone()).unwrap();
    let paged = read_page_from_wire_value(value).unwrap();
    let transported = consumer(bytes, "session.read")
        .read_page(Path::new("/work/repo"), "worker", None, 100)
        .await
        .unwrap();
    assert_eq!(page, transported);
    assert_eq!(page.messages.len(), snapshot.messages.len());
    assert_eq!(page.messages.len(), paged.messages.len());
    page
}

pub async fn worker_plan_refusal(bytes: &'static [u8]) {
    use crate::effect_dispatch::EffectExecutor;
    use prefrontal_core::effects::DispatchOutcome;
    use prefrontal_core::manager::store::ManagerTaskStore;

    let scratch = prefrontal_core_store::ScratchDir::new("broca-0085-plan-refusal");
    let store = prefrontal_base::test_support::runner::store_with_broca_task(&scratch, "worker");
    let baselines = crate::broca_session_change_fixtures::BASELINES;
    let state = LlmRunnerRunState {
        plan: Some(crate::fetch_plan::admission::PlanRecord {
            identity: "admitted-plan".into(),
            composition_digest: "admitted-composition".into(),
            send_id: "prior-send".into(),
            baseline: Some(
                crate::broca_session_change_fixtures::result(baselines[0].1)["baseline"].clone(),
            ),
            granted_capabilities: vec![],
        }),
        ..Default::default()
    };
    store
        .set_task_substrate_run_json(
            "bg_scope_refusal",
            Some(&serde_json::to_string(&state).unwrap()),
            1002,
        )
        .unwrap();
    let core = consumer(bytes, "session.send").with_worker_store(store.clone());
    let executor = LlmRunnerEffectExecutor::new(
        Arc::new(core),
        store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    let (outcome, _) = executor
        .execute_effect(
            "plan-senders",
            "prompt_session",
            json!({
                "target_session_id":"worker", "parts":[{"type":"text","text":"Continue"}],
                "model":{"providerID":"openai","modelID":"gpt-5"}
            }),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Terminal { error_code: Some(ref code), .. } if code == "invalid_params"),
        "{outcome:?}"
    );
    let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
    let state = parse_run_state(&task);
    assert!(state
        .last_send_refusal
        .unwrap()
        .reason
        .starts_with("invalid_params:"));
    assert!(refused_send::read_slot_prompt(&task).is_none_or(|slot| slot.refused_sends.is_empty()));
    assert!(state.last_send.is_none());
    assert!(state.pending_steers.is_empty());
}
