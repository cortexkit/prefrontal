use super::*;
use crate::broca_service_tier_samples as samples;

struct CapturedReply(Vec<u8>);

pub fn consumer(bytes: &[u8]) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedReply(
        bytes.to_vec(),
    )))
}

impl RawCallTransport for CapturedReply {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            Ok(match request["method"].as_str().unwrap() {
                "role.describe" => samples::bytes("role.describe.json").to_vec(),
                "run.status" | "run.result" => self.0.clone(),
                method => panic!("unexpected request {method}"),
            })
        })
    }
}

struct RefusingTier(std::sync::Arc<std::sync::Mutex<Vec<Value>>>);

pub async fn refusing_consumer() -> (LlmRunnerConsumer, Arc<std::sync::Mutex<Vec<Value>>>) {
    let sends = Arc::new(std::sync::Mutex::new(Vec::new()));
    let core = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
        RefusingTier(sends.clone()),
    ));
    core.role_description(core.connection_epoch())
        .await
        .unwrap();
    (core, sends)
}

impl RawCallTransport for RefusingTier {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            match request["method"].as_str().unwrap() {
                "role.describe" => return Ok(samples::bytes("role.describe.json").to_vec()),
                "session.send" => {
                    let params = request["params"].clone();
                    self.0.lock().unwrap().push(params.clone());
                    if params.get("service_tier").is_some() {
                        return Err(CallError::Module(
                            serde_json::from_slice(samples::bytes("unsupported-level.json"))
                                .unwrap(),
                        ));
                    }
                }
                "run.status" => {}
                method => panic!("unexpected request {method}"),
            }
            Ok(
                serde_json::to_vec(&json!({"result":{"state":"active", "run_id":"tier-run"}}))
                    .unwrap(),
            )
        })
    }
}

#[cfg(test)]
#[tokio::test]
async fn broca_service_tier_consumer_status_and_result_readers_preserve_usage() {
    let root = Path::new("/synthetic");
    for &(name, bytes) in samples::RUN_SAMPLES {
        let core = consumer(bytes);
        for status in [
            core.status_snapshot(root, name, Some(samples::run_id(name)))
                .await
                .unwrap(),
            core.status_snapshot_in(root, name, Some(samples::run_id(name)), None)
                .await
                .unwrap(),
            core.prompt_status_snapshot(root, name).await.unwrap(),
            core.run_or_session_status_snapshot(root, name, Some(samples::run_id(name)))
                .await
                .unwrap(),
        ] {
            samples::assert_status(name, &status);
        }
        if name.starts_with("run.result") {
            for result in [
                core.run_result(root, name, samples::run_id(name))
                    .await
                    .unwrap(),
                core.run_result_in(root, name, samples::run_id(name), None)
                    .await
                    .unwrap(),
            ] {
                samples::assert_result(name, &result);
            }
        }
    }
}

#[cfg(test)]
#[test]
fn broca_service_tier_recorded_usage_keeps_applied_and_served() {
    for &(name, bytes) in samples::RUN_SAMPLES {
        let reply: Value = cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap();
        let usage = broca_usage_from_value(reply.get("usage")).unwrap();
        assert_eq!(
            usage.service_tier_applied.as_deref(),
            Some("fast"),
            "{name}"
        );
        assert_eq!(
            usage.service_tier_served.as_deref(),
            name.contains("-stated").then_some("standard"),
            "{name}"
        );
        let state = LlmRunnerRunState {
            usage: Some(usage.clone()),
            ..Default::default()
        };
        let stored = serde_json::to_value(state).unwrap();
        assert_eq!(stored["usage"]["service_tier_applied"], "fast", "{name}");
        assert_eq!(
            stored["usage"]
                .get("service_tier_served")
                .and_then(Value::as_str),
            name.contains("-stated").then_some("standard"),
            "{name}"
        );
        let restored: LlmRunnerRunState = serde_json::from_value(stored).unwrap();
        assert_eq!(restored.usage, Some(usage), "{name}");
    }
    let legacy =
        broca_usage_from_value(Some(&json!({"input_tokens":1,"output_tokens":1}))).unwrap();
    assert!(legacy.as_json_value().get("service_tier_applied").is_none());
    assert!(legacy.as_json_value().get("service_tier_served").is_none());
}

#[cfg(test)]
#[test]
fn broca_service_tier_usage_routing_and_generation_samples() {
    let task = ManagerTaskRecord {
        model_json: Some(json!({"providerID":"openai","modelID":"test-ultrafast"}).to_string()),
        ..Default::default()
    };
    for &(name, bytes) in samples::RUN_SAMPLES {
        let reply: Value = cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap();
        let raw = &reply["usage"];
        samples::assert_usage(name, raw);
        let usage = broca_usage_from_value(Some(raw)).unwrap();
        let facts = broca_run_usage_facts(&task, samples::run_id(name), &usage, 1000).unwrap();
        let facts: crate::routing_wire::NativeUsageFacts =
            serde_json::from_value(serde_json::to_value(facts).unwrap()).unwrap();
        assert_eq!(
            facts.input_tokens,
            Some(if name.contains("-conflicting") {
                4.0
            } else if name.contains("-absent") {
                1.0
            } else {
                2.0
            }),
            "{name}"
        );
        assert_eq!(
            facts.output_tokens,
            if name.contains("-conflicting") {
                2.0
            } else {
                1.0
            },
            "{name}"
        );
        assert!(!facts.speed_sample);
        let generation = super::routing_usage::broca_run_generation_facts(
            &task,
            samples::run_id(name),
            raw,
            1000,
        );
        assert_eq!(
            generation.len(),
            if name.contains("-conflicting") { 2 } else { 1 },
            "{name}"
        );
        for facts in &generation {
            let facts: crate::routing_wire::NativeUsageFacts =
                serde_json::from_value(serde_json::to_value(facts).unwrap()).unwrap();
            assert!(facts.speed_sample);
            assert_eq!(facts.service_tier.as_deref(), Some("fast"), "{name}");
            assert_eq!(facts.output_tokens, 1.0, "{name}");
            crate::routing_fixture_bodies::assert_native("speed_observation", &facts);
        }
    }
}

#[cfg(test)]
#[test]
fn broca_service_tier_generation_without_tiers_is_standard() {
    let name = "run.result-absent.json";
    let mut reply: Value =
        cortexkit_role_llm_runner::wire::read_reply(samples::bytes(name)).unwrap();
    let raw = reply.get_mut("usage").unwrap();
    // The pinned absent sample still requests fast; remove that request to model
    // a run with neither an applied tier nor a provider-reported tier.
    raw.as_object_mut().unwrap().remove("service_tier_applied");
    assert!(raw.get("service_tier_served").is_none());
    assert!(raw["generation"][0].get("service_tier").is_none());
    let task = ManagerTaskRecord {
        model_json: Some(json!({"providerID":"openai","modelID":"test-ultrafast"}).to_string()),
        ..Default::default()
    };
    let generation =
        super::routing_usage::broca_run_generation_facts(&task, samples::run_id(name), raw, 1000);
    assert_eq!(generation.len(), 1);
    assert_eq!(generation[0].service_tier.as_deref(), Some("standard"));
    crate::routing_fixture_bodies::assert_native("speed_observation", &generation[0]);
}
