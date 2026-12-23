//! Fusiform commit `813d6a59` serves the money fact `rate.standby.per_second`
//! (`per` is a number of seconds) on `openai/gpt-live-1.2`, and lists that key
//! in `served_facts` (`test-vectors/fusiform-served-1060-v1/cases.json`).
//! Prefrontal reads neither, so every case must decode to the same snapshot as
//! the same reply with the key removed from the model row and from `served_facts`.

use super::*;

const FIXTURE: &str = include_str!("../../../test-vectors/fusiform-served-1060-v1/cases.json");
const STANDBY_RATE: &str = "rate.standby.per_second";
const GPT_LIVE: &str = "openai/gpt-live-1.2";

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

fn wire(response: &Value) -> Vec<u8> {
    serde_json::to_vec(&json!({ "result": response })).unwrap()
}

async fn decode_page(name: &str, response: &Value) -> Snapshot {
    get(&SingleReply(wire(response)))
        .await
        .unwrap_or_else(|error| panic!("{name} rejected: {error:?}"))
}

/// Remove `rate.standby.per_second` from model rows and from `served_facts`.
/// `fact_overrides` stays, because the catalog readers never look at it.
fn strip_standby(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.remove(STANDBY_RATE);
            if let Some(facts) = map.get_mut("served_facts").and_then(Value::as_array_mut) {
                facts.retain(|fact| fact.as_str() != Some(STANDBY_RATE));
            }
            map.values_mut().for_each(strip_standby);
        }
        Value::Array(items) => items.iter_mut().for_each(strip_standby),
        _ => {}
    }
}

fn without_standby_rate(mut response: Value) -> Value {
    strip_standby(&mut response);
    response
}

#[tokio::test]
async fn served_1060_catalog_get_rows_decode_unchanged() {
    let cases: Value = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(cases.as_object().unwrap().len(), 6);
    let mut checked = 0;
    for (name, case) in cases.as_object().unwrap() {
        if !name.starts_with("catalog.get") {
            continue;
        }
        let response = &case["response"];
        assert!(response.is_object(), "{name} has no response");
        let served = decode_page(name, response).await;
        let plain = decode_page(name, &without_standby_rate(response.clone())).await;
        assert_eq!(
            served.catalog_version,
            response["catalog_version"].as_i64().unwrap(),
            "{name}"
        );
        assert_eq!(
            served.resolved_at_ms,
            response["resolved_at_ms"].as_i64().unwrap(),
            "{name}"
        );
        assert_eq!(served.catalog_version, plain.catalog_version, "{name}");
        assert_eq!(served.resolved_at_ms, plain.resolved_at_ms, "{name}");
        // A held row keeps every rate, including one no reader uses. Drop the
        // standby rate from the held rows so they can be compared with the
        // same page after that key was removed.
        let mut served_rows = served.models.clone();
        for row in served_rows.values_mut() {
            let mut members = row.read();
            strip_standby(&mut members);
            *row = Row::new(members);
        }
        assert_eq!(served_rows, plain.models, "{name}");
        let row = served
            .models
            .get(GPT_LIVE)
            .map(Row::read)
            .unwrap_or_else(|| panic!("{name} dropped {GPT_LIVE}"));
        let plain_row = plain
            .models
            .get(GPT_LIVE)
            .map(Row::read)
            .unwrap_or_else(|| panic!("{name} stripped page dropped {GPT_LIVE}"));
        let golden_row = &response["models"][GPT_LIVE];
        assert!(
            row.get(STANDBY_RATE).is_some(),
            "{name} reader dropped {STANDBY_RATE}"
        );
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
        // `openai/gpt-live-1.2` publishes per-second audio, video, and standby
        // prices, not token prices. `rate.input` and `rate.output` stay absent,
        // and the standby sibling must not change those reads.
        for key in ["rate.input", "rate.output"] {
            assert!(golden_row.get(key).is_none(), "{name} {key}");
            assert_eq!(rate(&row, key), None, "{name} {key}");
            assert_eq!(rate(&row, key), rate(&plain_row, key), "{name} {key}");
            assert_eq!(rate(&row, key), rate(golden_row, key), "{name} {key}");
        }
        checked += 1;
    }
    assert_eq!(checked, 1);
}

/// `catalog.status` lists the new key in `served_facts`. Its readers apply only
/// the envelope check and the `catalog_version` read.
#[test]
fn served_1060_catalog_status_still_reads_its_version() {
    let cases: Value = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(cases.as_object().unwrap().len(), 6);
    let mut checked = 0;
    for (name, case) in cases.as_object().unwrap() {
        if !name.starts_with("catalog.status") {
            continue;
        }
        let response = &case["response"];
        let status =
            payload(&wire(response)).unwrap_or_else(|error| panic!("{name} rejected: {error:?}"));
        let plain = payload(&wire(&without_standby_rate(response.clone())))
            .unwrap_or_else(|error| panic!("{name} stripped rejected: {error:?}"));
        assert_eq!(
            status["catalog_version"].as_i64(),
            response["catalog_version"].as_i64(),
            "{name}"
        );
        assert_eq!(
            status["catalog_version"].as_i64(),
            plain["catalog_version"].as_i64(),
            "{name}"
        );
        assert!(
            status["served_facts"]
                .as_array()
                .is_some_and(|facts| facts.iter().any(|fact| fact.as_str() == Some(STANDBY_RATE))),
            "{name} served_facts omitted {STANDBY_RATE}"
        );
        assert_eq!(without_standby_rate(status), plain, "{name}");
        checked += 1;
    }
    assert_eq!(checked, 5);
}
