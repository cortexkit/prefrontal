use super::*;
use std::sync::Mutex;

struct CatalogReplies {
    replies: Vec<Vec<u8>>,
    requests: Mutex<Vec<Value>>,
}

impl CatalogReplies {
    fn new(replies: impl IntoIterator<Item = Value>) -> Self {
        Self {
            replies: replies
                .into_iter()
                .map(|value| serde_json::to_vec(&value).unwrap())
                .collect(),
            requests: Mutex::default(),
        }
    }
}

impl RoutingLink for CatalogReplies {
    fn fusiform_call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        let mut requests = self.requests.lock().unwrap();
        let bytes = self.replies[requests.len()].clone();
        requests.push(serde_json::from_slice(&body).unwrap());
        Box::pin(async { Ok(bytes) })
    }

    fn call(&self, _: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        panic!("unexpected routing call")
    }

    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        panic!("unexpected catalog list")
    }
}

fn page(models: Value, token: Option<&str>) -> Value {
    json!({"source":"models.dev","catalog_version":7,"resolved_at_ms":12,"models":models,"next_page_token":token})
}

#[tokio::test]
async fn catalog_paging_moves_wrapped_and_bare_rows_into_one_snapshot() {
    let first = json!({"first":{"existence":"present","facts":[{"text":"nested"},null]}});
    let second = json!({"second":{"existence":"retired"}});
    let link = CatalogReplies::new([
        json!({"result":page(first.clone(), Some("next"))}),
        page(second.clone(), None),
    ]);
    let snapshot = get(&link).await.unwrap();
    assert_eq!((snapshot.catalog_version, snapshot.resolved_at_ms), (7, 12));
    assert_eq!(
        snapshot.models,
        BTreeMap::from([
            ("first".into(), Row::new(first["first"].clone())),
            ("second".into(), Row::new(second["second"].clone())),
        ])
    );
    assert_eq!(
        *link.requests.lock().unwrap(),
        [
            json!({"name":"catalog.get","arguments":{"include_retired":true,"paged":true}}),
            json!({"name":"catalog.get","arguments":{"include_retired":true,"paged":true,"page_token":"next"}}),
        ]
    );
}

#[tokio::test]
async fn catalog_paging_rejects_bad_integers_and_repeated_models() {
    for (field, invalid) in [
        ("catalog_version", json!("7")),
        ("resolved_at_ms", json!(u64::MAX)),
    ] {
        let mut bad = page(json!({}), None);
        bad[field] = invalid;
        assert!(
            matches!(
                get(&CatalogReplies::new([bad])).await,
                Err(RoutingCallError::Transport(_))
            ),
            "accepted {field}"
        );
    }
    let link = CatalogReplies::new([
        page(json!({"same":{"first":true}}), Some("next")),
        page(json!({"same":{"first":false}}), None),
    ]);
    assert!(
        matches!(get(&link).await, Err(RoutingCallError::Transport(msg)) if msg == "Fusiform repeated model")
    );
}

#[test]
fn catalog_paging_peak_heap_holds_only_wire_and_decoded_model_trees() {
    let text = "x".repeat(32 * 1024);
    let models: serde_json::Map<String, Value> = (0..64)
        .map(|index| (format!("model-{index}"), json!({"facts":[{"text":text}]})))
        .collect();
    let link = CatalogReplies::new([json!({"result":page(Value::Object(models), None)})]);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let (result, peak) = crate::test_heap::peak_heap_bytes(|| runtime.block_on(get(&link)));
    let model_bytes = text.len() * 64;
    let wire_bytes = link.replies[0].len();
    assert_eq!(result.unwrap().models.len(), 64);
    // Allow parser scratch space and bookkeeping, but not another catalog-sized copy.
    assert!(
        peak >= model_bytes && peak < wire_bytes + model_bytes + model_bytes / 3,
        "model bytes {model_bytes}, wire bytes {wire_bytes}, peak heap bytes {peak}"
    );
}

/// The catalog has thousands of rows, and the provenance beside every fact is
/// most of each one. A held row must keep what core reads and nothing else.
#[tokio::test]
async fn catalog_rows_are_held_without_the_members_no_reader_uses() {
    let row = json!({
        "existence": "present",
        "model.status": "deprecated",
        "model.lineage": "weights",
        "model.family": "unread",
        "limit.context": 200_000,
        "limit.output": 8_000,
        "capability.input_modalities": ["text", "image"],
        "capability.reasoning_options": [{"type": "effort", "values": ["low"]}],
        "sources": [{"text": "x".repeat(4096)}],
        "rate.input": {
            "state": "priced", "currency": "USD", "exponent": 6, "units": 1_250_000,
            "unit_provenance": {"kind": "assumed_by_policy", "policy": "p"},
        },
        "rate.input.window.peak": {
            "state": "priced", "currency": "USD", "exponent": 6, "units": 2_500_000,
            "unit_provenance": {"kind": "assumed_by_policy", "policy": "p"},
        },
    });
    let link = CatalogReplies::new([page(json!({"p/m": row}), None)]);
    let snapshot = get(&link).await.unwrap();
    assert_eq!(
        snapshot.models["p/m"].read(),
        json!({
            "existence": "present",
            "model.status": "deprecated",
            "model.lineage": "weights",
            "limit.context": 200_000,
            "limit.output": 8_000,
            "capability.input_modalities": ["text", "image"],
            "capability.reasoning_options": [{"type": "effort", "values": ["low"]}],
            "rate.input": {"state": "priced", "currency": "USD", "exponent": 6, "units": 1_250_000},
            "rate.input.window.peak":
                {"state": "priced", "currency": "USD", "exponent": 6, "units": 2_500_000},
        })
    );
    let held = snapshot.entry("p/m").unwrap();
    for name in ["rate.input", "rate.input.window.peak", "rate.output"] {
        assert_eq!(rate(&held, name), rate(&row, name), "{name}");
    }
    assert_eq!(vision(&held), Some(true));
    assert_eq!(snapshot.variants("p/m"), ["low"]);
    assert_eq!(snapshot.fact("p/m").family.as_deref(), Some("weights"));
    assert_eq!(snapshot.raw_output("p/m"), Some(8_000));
}
