use crate::runtime_tests::others::head_tools::catalog;
use crate::runtime_tests::others::head_tools::fixture;
use crate::runtime_tests::others::head_tools::params;
use crate::runtime_tests::others::head_tools::Fake;
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

fn advertised(fake: &Fake, max_ms: u64) {
    let mut tools = catalog();
    tools["tools"][1]["reply"] = json!({"max_ms": max_ms});
    *fake.catalog_override.lock().unwrap() = Some(tools);
}

#[tokio::test(start_paused = true)]
async fn dropped_provider_reply_fails_by_name_at_advertised_bound_plus_margin() {
    let (relay, fake, store) = fixture();
    advertised(&fake, 1_000);
    fake.pause_call.store(true, Ordering::SeqCst);
    let request = params(&relay).await;
    let start = tokio::time::Instant::now();
    let error = relay
        .serve(None, &request, store.as_ref())
        .await
        .unwrap_err();
    assert_eq!(error.code, "relay_reply_lost");
    assert_eq!(start.elapsed(), Duration::from_secs(31));
    assert_eq!(fake.calls.lock().unwrap().len(), 1);
    let key = fake.calls.lock().unwrap()[0].2["call_key"]
        .as_str()
        .unwrap()
        .to_owned();
    let record = store
        .relay_record(key.strip_prefix("pf:").unwrap())
        .unwrap()
        .unwrap();
    // No reply is not proof of nonexecution. Keep the relay record open for late recovery.
    assert!(record.open);
    assert_eq!(record.outcome, "outcome_unknown");
    let retry = relay
        .serve(None, &request, store.as_ref())
        .await
        .unwrap_err();
    assert_eq!(retry.code, "provider_outcome_unknown");
    assert_eq!(fake.calls.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn slow_provider_reply_within_advertised_bound_is_unchanged() {
    let (relay, fake, store) = fixture();
    advertised(&fake, 690_000);
    *fake.reply_delay.lock().unwrap() = Some(Duration::from_millis(689_999));
    let request = params(&relay).await;
    let listed = relay
        .tools(
            Path::new(prefrontal_test_support::test_absolute_path!("/project")),
            &Value::Null,
        )
        .await
        .unwrap();
    assert_eq!(listed["tools"][0]["reply"], json!({"max_ms":690_000}));
    let start = tokio::time::Instant::now();
    let answer = relay.serve(None, &request, store.as_ref()).await.unwrap();
    assert_eq!(start.elapsed(), Duration::from_millis(689_999));
    assert_eq!(
        answer,
        json!({"outcome":"reply","replyJson":"{ \"opaque\" : true }"})
    );
}

#[tokio::test(start_paused = true)]
async fn provider_without_advertised_bound_uses_consent_compatible_default() {
    let (relay, fake, store) = fixture();
    fake.pause_call.store(true, Ordering::SeqCst);
    let request = params(&relay).await;
    let start = tokio::time::Instant::now();
    let error = relay
        .serve(None, &request, store.as_ref())
        .await
        .unwrap_err();
    assert_eq!(error.code, "relay_reply_lost");
    assert_eq!(start.elapsed(), Duration::from_secs(31 * 60));
}

#[tokio::test(start_paused = true)]
async fn invalid_reply_metadata_cannot_disable_the_deadline() {
    for reply in [
        Value::Null,
        json!({"max_ms":0}),
        json!({"max_ms":-1}),
        json!({"max_ms":"forever"}),
    ] {
        let (relay, fake, store) = fixture();
        let mut tools = catalog();
        tools["tools"][1]["reply"] = reply;
        *fake.catalog_override.lock().unwrap() = Some(tools);
        fake.pause_call.store(true, Ordering::SeqCst);
        let request = params(&relay).await;
        let start = tokio::time::Instant::now();
        let error = relay
            .serve(None, &request, store.as_ref())
            .await
            .unwrap_err();
        assert_eq!(error.code, "relay_reply_lost");
        assert_eq!(start.elapsed(), Duration::from_secs(31 * 60));
    }
}
