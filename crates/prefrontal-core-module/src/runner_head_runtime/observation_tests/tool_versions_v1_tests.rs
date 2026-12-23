use super::*;
use crate::harness_display::{DisplayChunk, DisplayPartType};
use crate::runner_head_refresh::{head_lock, refetch_provider, RefetchClaim};
use crate::subscription_hub::HeadSubscriptionStream;
use cortexkit_role_llm_runner::live::LiveEvent;
use std::collections::BTreeSet;

struct RefreshPort<'a> {
    binding: &'a RunnerHeadBinding,
    reply: Value,
    calls: Mutex<Vec<(String, Value)>>,
}

#[async_trait]
impl RunnerHeadPort for RefreshPort<'_> {
    fn session_identity(&self) -> Option<(&str, &str)> {
        Some((&self.binding.harness, &self.binding.native_session))
    }

    fn declared_capabilities(&self) -> Option<Vec<String>> {
        // The recordings used a runner test hook without advertising this group.
        Some(vec![
            cortexkit_role_llm_runner::capabilities::TOOL_VERSIONS.into()
        ])
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.calls.lock().unwrap().push((method.into(), params));
        Ok(self.reply.clone())
    }
}

async fn check_samples(host: &str, runner: &str, provider: &str, tool: &str) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/agent-runner-tool-versions-v1")
        .join(host);
    let read = |name: &str| std::fs::read(dir.join(name)).unwrap();
    let bytes = read("tool-changed.json");
    let frame: Value = serde_json::from_slice(&bytes).unwrap();
    let cursor = &frame["cursor"];
    let LiveEvent::ToolChanged(change) = LiveEvent::decode_strict(&frame["event"]).unwrap() else {
        panic!("{host}: expected tool_changed");
    };
    assert_eq!(change.provider, provider, "{host}");
    assert_eq!(change.tool, tool, "{host}");
    assert_eq!(
        change.expected,
        format!("tp2:{tool}:e405c119c9558e545024ba9ab540209742c84cc8d9368c5492782635101bb24b:2"),
        "{host}: the refused call used the compatible minor's pin"
    );
    assert_eq!(
        change.current,
        format!("tp2:{tool}:cb86288c0c22ac7b224e3412aba3a5b96e86497aba31d981d6b54d04c9b816ef:3"),
        "{host}: the provider reports the newer major's pin"
    );
    let request: Value = serde_json::from_slice(&read("refetch-request.json")).unwrap();
    let reply: Value = serde_json::from_slice(&read("refetch-reply.json")).unwrap();
    let plan = request["params"]["plan"].clone();
    let identity = crate::fetch_plan::plan::plan_identity(&plan).unwrap();
    let (scratch, store, binding) = fixture_on_runner_with_plan(host, runner, plan, identity);
    // The recorded cursor is opaque; refresh uses the subscription's bound session.
    let session = binding.native_session.as_str();
    let rt = runtime(store.clone(), scratch.path());
    let (observation_port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &observation_port);
    observe_run(&subscription, 1, "run_started").await;

    rt.prepare_harness_subscription(&json!({"session_id": session}))
        .unwrap();
    let projection = rt.harness_display_projection(session).unwrap();
    projection.observe_display(DisplayChunk {
        session_id: session.into(),
        message_id: "message".into(),
        chunk: "answer so far".into(),
        part_type: DisplayPartType::Text,
    });
    let display = projection.retained_stream_events();
    assert!(!display.is_empty(), "{host}: seeded live display");
    let mut reading = subscription.observation.lock().unwrap().latest.clone();

    // Keep the scheduled refresh behind the head lock so we can observe its
    // provider claim, then run the same refresh with a recording port instead.
    let _lock = head_lock(&binding.agent_id).await;

    // The recording exposes the minor's pin only as `tool_changed.expected`.
    // Use it in a synthetic call start to test reading that pin before any refusal.
    let minor_cursor = json!({"opaque_position": 2});
    let minor_frame = json!({
        "kind": "control",
        "cursor": minor_cursor,
        "event": {
            "type": "tool_started", "mid": "minor-call-message", "tool_call_id": "minor-call",
            "name": tool, "arguments": "{}", "schema_pin": change.expected,
        },
    });
    let LiveEvent::ToolStarted(started) = LiveEvent::decode_strict(&minor_frame["event"]).unwrap()
    else {
        panic!("{host}: expected tool_started");
    };
    assert_eq!(
        started.schema_pin.as_deref(),
        Some(change.expected.as_str())
    );
    subscription
        .ingest(serde_json::from_value(minor_frame).unwrap())
        .await
        .unwrap_or_else(|error| panic!("{host}: head subscription with minor pin: {error}"));
    reading.cursor = Some(minor_cursor);
    assert_eq!(subscription.observation.lock().unwrap().latest, reading);
    assert!(
        RefetchClaim::acquire(runner, host, session, provider).is_some(),
        "{host}: reading the minor pin must not schedule a refetch"
    );

    subscription
        .ingest(serde_json::from_slice(&bytes).unwrap())
        .await
        .unwrap_or_else(|error| panic!("{host}: head subscription: {error}"));
    assert!(
        RefetchClaim::acquire(runner, host, session, provider).is_none(),
        "{host}: head must schedule a refetch for {provider}"
    );
    reading.cursor = Some(cursor.clone());
    assert_eq!(
        subscription.observation.lock().unwrap().latest,
        reading,
        "{host}: only the cursor changes"
    );
    assert_eq!(
        projection.retained_stream_events(),
        display,
        "{host}: live display changes"
    );
    assert!(subscription
        .unknown_control_kinds
        .lock()
        .unwrap()
        .is_empty());

    let port = RefreshPort {
        binding: &binding,
        reply: reply.clone(),
        calls: Mutex::default(),
    };
    // The first refresh on a fresh binding allocates generation 1, as recorded.
    let result = refetch_provider(&store, &binding, &port, provider, 3).await;
    let calls = port.calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        1,
        "{host}: refresh calls: {calls:?}; result: {result:?}"
    );
    let (method, params) = &calls[0];
    assert_eq!(
        Some(method.as_str()),
        request["method"].as_str(),
        "{host}: method"
    );
    let actual = params.as_object().unwrap();
    let expected = request["params"].as_object().unwrap();
    for key in actual
        .keys()
        .chain(expected.keys())
        .collect::<BTreeSet<_>>()
    {
        assert_eq!(actual.get(key), expected.get(key), "{host}: params.{key}");
    }

    result.unwrap_or_else(|error| panic!("{host}: refresh reply refused: {error:?}"));
    let row = store
        .typed_runner_head_journal(&binding.agent_id, 1)
        .unwrap()
        .unwrap();
    assert_eq!(
        row.outcome,
        Some(prefrontal_core_store::runner_head_typed::Outcome::Accepted),
        "{host}"
    );
    assert_eq!(row.effects.reply, Some(reply), "{host}");
}

#[tokio::test]
async fn agent_runner_tool_changed_samples_opencode2() {
    check_samples("opencode2", "thalamus-harness", "aft", "bash").await;
}

#[tokio::test]
async fn agent_runner_tool_changed_samples_pi() {
    check_samples("pi", "thalamus-pi", "aft", "bash").await;
}

#[tokio::test]
async fn agent_runner_tool_changed_samples_claude_code() {
    check_samples("claude-code", "thalamus-harness", "prefrontal-core", "echo").await;
}
