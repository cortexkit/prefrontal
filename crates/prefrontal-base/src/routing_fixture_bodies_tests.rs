//! Exercise core's real encoders against recorded bodies without linking routing.
use crate::peer_presence::BoxFuture;
use crate::routing_cooldown::{
    LazyRoutingCooldownRecorder, RouteCooldownRecorder, RouteCooldownUpdate, RouteModuleCatalog,
    RoutingCallError, RoutingDialer, RoutingLink,
};
use crate::routing_wire::{NativeUsageFacts, RouteOutcome};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex, OnceLock};

#[derive(Default)]
struct Link(Mutex<Vec<Value>>);
impl RoutingLink for Link {
    fn call(&self, bytes: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        self.0
            .lock()
            .unwrap()
            .push(serde_json::from_slice(&bytes).unwrap());
        Box::pin(async { Ok(serde_json::to_vec(&json!({"result":{"ok":true}})).unwrap()) })
    }
    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        Box::pin(async {
            Err(RoutingCallError::Transport(
                "no catalog in encoder fixture".into(),
            ))
        })
    }
}
struct Dialer(Arc<Link>);
impl RoutingDialer for Dialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        let link = self.0.clone() as Arc<dyn RoutingLink>;
        Box::pin(async move { Ok(link) })
    }
}

// Routing's production call-site inventory scans each source file independently.
// Mark these fake senders as test-only as well as their parent module.
#[cfg(any(test, feature = "test-support"))]
pub async fn cooldown_requests(updates: &[RouteCooldownUpdate]) -> Vec<Value> {
    let link = Arc::new(Link::default());
    let recorder = LazyRoutingCooldownRecorder::with_dialer(Arc::new(Dialer(link.clone())));
    for update in updates {
        recorder.record_cooldown(update.clone()).await.unwrap();
    }
    let requests = link
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|body| json!({"method":body["method"],"params":body["params"]}))
        .collect();
    requests
}

#[cfg(any(test, feature = "test-support"))]
pub async fn outcome_requests(
    decision: &str,
    outcome: RouteOutcome,
    label: Option<String>,
) -> Vec<Value> {
    let link = Arc::new(Link::default());
    let recorder = LazyRoutingCooldownRecorder::with_dialer(Arc::new(Dialer(link.clone())));
    recorder
        .set_decision_outcome(decision, outcome, label)
        .await
        .unwrap();
    let requests = link
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|body| json!({"method":body["method"],"params":body["params"]}))
        .collect();
    requests
}

pub fn cases(kind: &str) -> Vec<&'static Value> {
    static CORPUS: OnceLock<Value> = OnceLock::new();
    let corpus = CORPUS.get_or_init(|| {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../prefrontal-core-module/fixtures/routing-wire/states.json");
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    });
    let cases: Vec<_> = corpus["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["kind"] == kind)
        .collect();
    assert!(!cases.is_empty(), "missing {kind} fixture");
    cases
}

pub fn assert_request(kind: &str, input: Value) {
    fn at_recorded_time(mut input: Value) -> Value {
        // Provider-credit exhaustion tests separately assert the bounded retry horizon.
        // Only the wall-clock origin of their deadlines differs between runs.
        if let Some(requests) = input["requests"].as_array_mut() {
            for request in requests {
                for key in ["cooldownUntil", "quotaExhaustedUntil"] {
                    if request["params"][key].is_number() {
                        request["params"][key] = json!(0.0);
                    }
                }
            }
        }
        input
    }
    let actual = serde_json::to_vec(&at_recorded_time(input.clone())).unwrap();
    assert!(
        cases(kind).iter().any(
            |case| serde_json::to_vec(&at_recorded_time(case["input"].clone())).unwrap() == actual
        ),
        "unrecorded {kind} body: {input}"
    );
}

fn timing_origin(mut body: Value) -> Value {
    // Capture clocks differ between runs; preserve the measured elapsed time and
    // every other byte-bearing field, rather than comparing an absolute wall clock.
    if let (Some(created), Some(completed)) =
        (body["createdMs"].as_f64(), body["completedMs"].as_f64())
    {
        body["createdMs"] = json!(0.0);
        body["completedMs"] = json!(completed - created);
    }
    body
}

pub fn assert_native(kind: &str, facts: &NativeUsageFacts) {
    let actual = serde_json::to_vec(&timing_origin(serde_json::to_value(facts).unwrap())).unwrap();
    assert!(
        cases(kind).iter().any(|case| {
            let body = case["input"].get("facts").unwrap_or(&case["input"]).clone();
            serde_json::to_vec(&timing_origin(body)).unwrap() == actual
        }),
        "unrecorded {kind} payload: {facts:?}"
    );
}
