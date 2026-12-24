//! Fusiform protocol 0.91.0 adds the boolean fact `capability.preserved_reasoning`
//! on `catalog.get` rows, with a `fact_overrides` disclosure row beside it
//! (`test-vectors/fusiform-served-0910-v1/cases.json`, fusiform commit
//! `851e5a93`). Prefrontal reads neither, so every case must decode exactly as a
//! row without them: the same version, instant, row keys and facts.

use super::*;

const FIXTURE: &str = include_str!("../../../test-vectors/fusiform-served-0910-v1/cases.json");

struct SingleReply(Vec<u8>);

impl RoutingLink for SingleReply {
    fn fusiform_call(&self, _body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        let reply = self.0.clone();
        Box::pin(async move { Ok(reply) })
    }

    fn call(&self, _body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        Box::pin(async {
            Err(RoutingCallError::Transport(
                "compat test serves no routing calls".into(),
            ))
        })
    }

    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        Box::pin(async {
            Err(RoutingCallError::Transport(
                "compat test serves no module catalog".into(),
            ))
        })
    }
}

async fn decode(response: &Value) -> Snapshot {
    let reply = serde_json::to_vec(&json!({ "result": response })).unwrap();
    get(&SingleReply(reply)).await.unwrap()
}

/// Remove the new fact and its disclosure, so a row decodes as it would from
/// a Fusiform that never served them.
fn without_preserved_reasoning(mut response: Value) -> Value {
    fn strip(value: &mut Value) {
        match value {
            Value::Object(map) => {
                map.remove("capability.preserved_reasoning");
                if let Some(Value::Object(capability)) = map.get_mut("capability") {
                    capability.remove("preserved_reasoning");
                }
                if let Some(Value::Array(rows)) = map.get_mut("fact_overrides") {
                    rows.retain(|row| !row.to_string().contains("preserved_reasoning"));
                }
                map.values_mut().for_each(strip);
            }
            Value::Array(items) => items.iter_mut().for_each(strip),
            _ => {}
        }
    }
    strip(&mut response);
    response
}

#[tokio::test]
async fn served_0910_catalog_get_rows_decode_unchanged() {
    let cases: Value = serde_json::from_str(FIXTURE).unwrap();
    let mut checked = 0;
    for (name, case) in cases.as_object().unwrap() {
        if !name.starts_with("catalog.get") {
            continue;
        }
        let response = &case["response"];
        assert!(response.is_object(), "{name} has no response");
        let served = decode(response).await;
        let plain = decode(&without_preserved_reasoning(response.clone())).await;
        assert_eq!(served.catalog_version, plain.catalog_version, "{name}");
        assert_eq!(served.resolved_at_ms, plain.resolved_at_ms, "{name}");
        let mut keys: Vec<_> = served.models.keys().collect();
        let mut plain_keys: Vec<_> = plain.models.keys().collect();
        keys.sort();
        plain_keys.sort();
        assert_eq!(keys, plain_keys, "{name} rows");
        for key in response["models"].as_object().unwrap().keys() {
            assert_eq!(
                served.entry(key).is_some(),
                plain.entry(key).is_some(),
                "{name} {key}"
            );
            assert_eq!(
                served.fact(key).known,
                plain.fact(key).known,
                "{name} {key}"
            );
            assert_eq!(
                vision(&served.models[key].read()),
                vision(&plain.models[key].read()),
                "{name} {key}"
            );
            assert_eq!(served.variants(key), plain.variants(key), "{name} {key}");
        }
        checked += 1;
    }
    assert_eq!(checked, 7);
}

/// `catalog.status` now lists the key in `served_facts`. Its readers apply only
/// the envelope check and the `catalog_version` read.
#[test]
fn served_0910_catalog_status_still_reads_its_version() {
    let cases: Value = serde_json::from_str(FIXTURE).unwrap();
    let mut checked = 0;
    for (name, case) in cases.as_object().unwrap() {
        if !name.starts_with("catalog.status") {
            continue;
        }
        let response = &case["response"];
        let reply = serde_json::to_vec(&json!({ "result": response })).unwrap();
        let status = payload(&reply).unwrap_or_else(|error| panic!("{name} rejected: {error:?}"));
        assert!(status["catalog_version"].as_i64().is_some(), "{name}");
        assert_eq!(
            status["catalog_version"].as_i64(),
            response["catalog_version"].as_i64(),
            "{name}"
        );
        checked += 1;
    }
    assert_eq!(checked, 3);
}
