use super::*;
use cortexkit_role_llm_runner::wire::read_reply;

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../../test-vectors/broca-session-retention-1123/",
            $name
        ))
    };
}

#[tokio::test]
async fn head_retention_reconciles_run_activity() {
    for (bytes, busy, run) in [
        (
            sample!("retention.assigned.head.json").as_slice(),
            false,
            "run-sid-Example0000000000003ea",
        ),
        (
            sample!("retention.starter.head.json").as_slice(),
            false,
            "run-sid-Example0000000000003e8",
        ),
        (
            sample!("retention.released.head.json").as_slice(),
            true,
            "run-sid-Example0000000000003e9",
        ),
    ] {
        let (scratch, store, binding) = fixture_on_runner("broca", "broca");
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        *port.head_response.lock().unwrap() = read_reply(bytes).map_err(|error| error.to_string());
        let reading = chat_subscription(&rt, &binding, &port)
            .reconcile_activity()
            .await
            .unwrap();
        assert_eq!(reading.busy, Some(busy), "{run}");
        assert_eq!(reading.current_run.as_deref(), busy.then_some(run));
        assert_eq!(reading.latest_started_run.as_deref(), Some(run));
        assert!(pending(&store, &binding).is_empty());
    }
}

#[tokio::test]
async fn thalamus_session_retention_heads_report_the_active_run_after_release() {
    for bytes in [
        include_bytes!("../../../../../test-vectors/thalamus-session-retention-v1/head.json")
            .as_slice(),
        include_bytes!(
            "../../../../../test-vectors/thalamus-session-retention-v1/head-released.json"
        )
        .as_slice(),
    ] {
        let (scratch, store, binding) = fixture_on_runner("opencode", "thalamus-harness");
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        let wire = [b"{\"result\":".as_slice(), bytes, b"}"].concat();
        *port.head_response.lock().unwrap() = read_reply(&wire).map_err(|error| error.to_string());
        let reading = chat_subscription(&rt, &binding, &port)
            .reconcile_activity()
            .await
            .unwrap();
        let run = Some("run_3e23cafd5945de8e60b80dbb");
        assert_eq!(reading.busy, Some(true));
        assert_eq!(reading.current_run.as_deref(), run);
        assert_eq!(reading.latest_started_run.as_deref(), run);
        assert!(pending(&store, &binding).is_empty());
    }
}

#[tokio::test]
async fn deleted_head_retention_refusal_is_not_an_idle_observation() {
    let refusal: ErrorBody =
        serde_json::from_slice(sample!("retention.deleted.head.json")).unwrap();
    let (scratch, store, binding) = fixture_on_runner("broca", "broca");
    let rt = runtime(store, scratch.path());
    let (port, _) = port();
    *port.head_response.lock().unwrap() = Err(refusal.message.clone());
    let result = chat_subscription(&rt, &binding, &port)
        .reconcile_activity()
        .await;
    assert_eq!(result.err().as_deref(), Some(refusal.message.as_str()));
}
