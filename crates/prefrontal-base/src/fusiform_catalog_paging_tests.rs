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
            ("first".into(), first["first"].clone()),
            ("second".into(), second["second"].clone()),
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
