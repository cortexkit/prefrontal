//! Replay routing's declared-runner replies at core's public selection boundary.

use super::*;
use std::sync::Mutex;

pub const BROCA_CASES: [&str; 3] = ["basal-flow", "magic-context-summary", "broca-harness"];
pub const ROUTE: &str = "example-provider/model-a";
pub const DECISION: &str = "dec_000000000000";

fn sample(name: &str, suffix: &str) -> Vec<u8> {
    std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/route-select-declared-v1")
            .join(format!("{name}.{suffix}.json")),
    )
    .unwrap()
}

pub struct RecordedRouting {
    reply: Result<Vec<u8>, RoutingCallError>,
    calls: Mutex<Vec<Value>>,
}

impl RecordedRouting {
    pub fn select_params(&self) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|body| body["method"] == ROUTE_SELECT_OP)
            .map(|body| body["params"].clone())
            .collect()
    }
}

impl RoutingLink for RecordedRouting {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        let body: Value = serde_json::from_slice(&body).unwrap();
        let reply = match body["method"].as_str().unwrap() {
            "role.describe" => Ok(super::v1_select_wire_tests::describe_reply()),
            "route.select" => self.reply.clone(),
            "route.model_fact" => Ok(serde_json::to_vec(&json!({"result": {
                "known": true, "supportsVision": false, "contextWindow": 200_000
            }}))
            .unwrap()),
            other => panic!("unexpected routing method {other}"),
        };
        self.calls.lock().unwrap().push(body);
        Box::pin(async move { reply })
    }

    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        Box::pin(async { panic!("declared select must not use the legacy catalog") })
    }
}

struct RecordedDialer(Arc<RecordedRouting>);

impl RoutingDialer for RecordedDialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        let link: Arc<dyn RoutingLink> = self.0.clone();
        Box::pin(async move { Ok(link) })
    }
}

pub fn recorded(name: &str) -> (LazyRoutingCooldownRecorder, Arc<RecordedRouting>) {
    let bytes = if name == "broca-uncapped" {
        let mut reply: Value = serde_json::from_slice(&sample("broca-harness", "reply")).unwrap();
        reply["result"]["runner"]["harness"] = json!("broca-uncapped");
        serde_json::to_vec(&reply).unwrap()
    } else {
        sample(name, "reply")
    };
    let reply = if name == "caller-runner-unresolved" || name == "consumer-not-owned" {
        // Error frame bodies reach core through the client's module-error channel,
        // not through the successful Response envelope decoder.
        Err(RoutingCallError::from_call(CallError::Module(
            serde_json::from_slice(&bytes).unwrap(),
        )))
    } else {
        Ok(bytes)
    };
    let link = Arc::new(RecordedRouting {
        reply,
        calls: Mutex::new(Vec::new()),
    });
    let recorder = LazyRoutingCooldownRecorder::with_dialer(Arc::new(RecordedDialer(link.clone())));
    (recorder, link)
}

pub fn recorder(name: &str) -> Arc<dyn RouteCooldownRecorder> {
    Arc::new(recorded(name).0)
}

pub async fn selection(name: &str, consumer: &str) -> RouteSelectResult {
    let mut input = super::v1_select_wire_tests::broca_input();
    input.consumer = Some(consumer.into());
    input.requirements = json!({"iq": 50});
    input.required_capabilities = None;
    input.exclude_route_keys.clear();
    let selected = recorder(name).select_route(input).await.unwrap();
    assert_selection(name, &selected);
    selected
}

pub fn retained_member(name: &str) -> PanelMember {
    let reply: Value = serde_json::from_slice(&sample(name, "reply")).unwrap();
    PanelMember {
        route_key: ROUTE.into(),
        prompt_params: json!({
            "routing_answer": reply["result"],
            "panel_record": {"request": {
                "class":"audit", "consumer":prefrontal_core::module_name!(".athena"), "runners":["broca"], "settings":{}
            }}
        }),
        family: None,
        temperature: None,
        // Deliberately stale: retained-answer readers must use the reply's facts.
        max_output_tokens: Some(1),
        context_window: Some(2),
        seat_variant: None,
    }
}

pub fn runner_for_case(name: &str) -> crate::routing_wire::RunnerModel {
    let mut runner = crate::routing_wire::RunnerModel::broca("example-provider", "model-a", None);
    runner.module = Some("broca".into());
    runner.harness = match name {
        "broca-harness" => Some("broca".into()),
        "broca-uncapped" => Some("broca-uncapped".into()),
        _ => None,
    };
    runner
}

pub fn assert_selection(name: &str, selected: &RouteSelectResult) {
    assert_eq!(selected.decision_id, DECISION);
    assert_eq!(selected.decision_surface, DecisionSurface::V1);
    assert_eq!(selected.selected.route_key, ROUTE);
    assert_eq!(selected.selected.capacity_key, ROUTE);
    assert_eq!(
        selected.selected.model,
        json!({"providerID":"example-provider", "modelID":"model-a"})
    );
    assert_eq!(
        selected.selected.broca_runner().unwrap(),
        runner_for_case(name)
    );
}

pub fn assert_send(name: &str, send: &Value) {
    assert_send_with_variant(name, send, None);
}

pub fn assert_send_with_variant(name: &str, send: &Value, variant: Option<&str>) {
    let mut runner = runner_for_case(name);
    runner.variant = variant.map(str::to_owned);
    let model = json!(runner);
    assert_eq!(send["model"], model, "{send}");
    let mut expected = json!({"provider":"example-provider", "model":"model-a"});
    if let Some(variant) = variant {
        expected["variant"] = json!(variant);
    }
    assert_eq!(serialized_send(send)["params"]["model"], expected);
    assert_eq!(send["route_decision_id"], DECISION, "{send}");
    assert!(send.get("harness").is_none(), "{send}");
    assert!(send.get("auth").is_none(), "{send}");
}

pub fn assert_only_harness_differs(implicit: &Value, explicit: &Value) {
    assert!(implicit["model"].get("harness").is_none());
    let mut expected = implicit.clone();
    expected["model"]["harness"] = json!("broca");
    assert_eq!(&expected, explicit);
    assert_eq!(serialized_send(implicit), serialized_send(explicit));
}

fn serialized_send(send: &Value) -> Value {
    let bytes =
        crate::message_marks::wire_body(crate::llm_runner_consumer::OP_SESSION_SEND, send.clone())
            .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[cfg(test)]
#[tokio::test]
async fn declared_select_public_decoder_and_selection_wrappers_preserve_launch() {
    for name in BROCA_CASES {
        let (recorder, link) = recorded(name);
        let mut input = super::v1_select_wire_tests::broca_input();
        input.requirements = json!({"iq": 50});
        input.required_capabilities = None;
        input.exclude_route_keys.clear();
        let selected = recorder.select_route(input.clone()).await.unwrap();
        assert_selection(name, &selected);
        let preferred = recorder
            .select_route_preferred(input.clone(), ROUTE)
            .await
            .unwrap();
        assert_eq!(preferred, selected);
        let (reported, rejection) = recorder.select_route_reporting_pin(input).await.unwrap();
        assert!(rejection.is_none());
        assert_eq!(reported, selected);
        assert_eq!(
            link.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|body| body["method"] == "route.select")
                .count(),
            3
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn declared_select_unpinned_samples_are_not_pinned_wire_answers() {
    for name in BROCA_CASES {
        let (recorder, _) = recorded(name);
        let mut input = super::v1_select_wire_tests::broca_input();
        let error = recorder
            .select_pinned_route(input.clone(), ROUTE)
            .await
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("the request pinned but the answer carries no pin_outcome"));
        input.pin = Some(json!(ROUTE));
        for error in [
            recorder
                .select_route_pin_only(input.clone())
                .await
                .unwrap_err(),
            recorder
                .select_route_reporting_pin(input)
                .await
                .unwrap_err(),
        ] {
            assert!(error.contains("the request pinned but the answer carries no pin_outcome"));
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn declared_select_real_refusals_preserve_reason_and_do_not_fallback() {
    for (name, code, reason) in [
        (
            "caller-runner-unresolved",
            "no_route",
            Some("caller_runner_unresolved"),
        ),
        ("consumer-not-owned", "consumer_not_owned", None),
    ] {
        let (recorder, link) = recorded(name);
        let input = super::v1_select_wire_tests::broca_input();
        let error = recorder.select_route(input.clone()).await.unwrap_err();
        let refusal = v1_select_refusal(&error).unwrap();
        assert_eq!(refusal.code.as_str(), code);
        assert_eq!(refusal.detail.get("reason").and_then(Value::as_str), reason);
        assert_eq!(refusal.wait_until_ms(), None);
        assert_eq!(
            serde_json::to_value(&refusal).unwrap(),
            serde_json::from_slice::<Value>(&sample(name, "reply")).unwrap()
        );

        assert!(
            matches!(selection_pool_error(error), PoolCallError::Refused { code: actual, .. } if actual == code)
        );
        let exact = recorder.select_route_pin_only(input).await;
        if let Some(reason) = reason {
            assert!(
                matches!(exact.unwrap(), PinOnlySelection::Rejected(PinRejection { cause, until_ms: None }) if cause == reason)
            );
        } else {
            assert_eq!(v1_select_refusal(&exact.unwrap_err()).unwrap(), refusal);
        }
        let calls = link.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|body| body["method"] == "route.select")
                .count(),
            2
        );
        assert!(calls.iter().all(|body| matches!(
            body["method"].as_str(),
            Some("role.describe" | "route.select")
        )));
    }
}
