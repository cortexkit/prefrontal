use super::*;
use crate::subscription_hub::HeadSubscriptionStream;
use cortexkit_role_llm_runner::subscribe::SubscribeEvent;

fn active_head(run: &str) -> Value {
    json!({
        "history_version": 0, "incarnation": "runner-one",
        "last_run_state": {"run_id": run, "state": "active"}
    })
}

fn boundary(seq: u64, kind: &str, run: &str) -> SubscribeEvent {
    serde_json::from_value(json!({
        "kind":"control", "cursor":{"wal_seq":seq},
        "event":{"type":kind, "run_id":run, "reason":"completed"}
    }))
    .unwrap()
}

#[tokio::test]
async fn queued_older_run_finish_does_not_clear_newer_head_activity() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    *port.head_response.lock().unwrap() = Ok(active_head("newer-run"));
    let _stream = subscription.open(None).await.unwrap();
    let read = || store.runner_head_observation(&binding.agent_id).unwrap();
    let before = read();
    assert_eq!(before.current_run.as_deref(), Some("newer-run"));

    // The live stream opens before session.head. An older turn's boundaries
    // can already be queued when the head read reports a newer run.
    subscription
        .ingest(boundary(1, "run_started", "older-run"))
        .await
        .unwrap();
    subscription
        .ingest(boundary(2, "run_finished", "older-run"))
        .await
        .unwrap();
    let reading = read();
    assert_eq!(reading.last_finished_run.as_deref(), Some("older-run"));
    assert_eq!(reading.current_run.as_deref(), Some("newer-run"));
    assert_eq!(reading.busy, Some(true));
    assert_eq!(reading.last_turn_end_ms, before.last_turn_end_ms);

    subscription
        .ingest(boundary(3, "run_finished", "newer-run"))
        .await
        .unwrap();
    assert_eq!(read().busy, Some(false));
    // After newer-run finishes, next-run's start needs no head read.
    *port.head_response.lock().unwrap() = Err("should not read head".into());
    subscription
        .ingest(boundary(4, "run_started", "next-run"))
        .await
        .unwrap();
    assert_eq!(read().current_run.as_deref(), Some("next-run"));
    assert_eq!(read().busy, Some(true));
}

#[tokio::test(start_paused = true)]
async fn new_run_starts_before_the_reconciled_runs_first_stream_frame() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    *port.head_response.lock().unwrap() = Ok(active_head("run-b"));
    let _stream = subscription.open(None).await.unwrap();
    let read = || store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(read().current_run.as_deref(), Some("run-b"));

    // B started before the subscription. C can start before the runner
    // publishes B's finish, which is the first frame from B on this stream.
    *port.head_response.lock().unwrap() = Ok(active_head("run-c"));
    *port.head_failures.lock().unwrap() = 1;
    let mut start = std::pin::pin!(subscription.ingest(boundary(1, "run_started", "run-c")));
    assert!(futures_util::poll!(start.as_mut()).is_pending());
    assert_eq!(read().current_run.as_deref(), Some("run-b"));
    assert!(read().cursor.is_none());
    start.await.unwrap();
    assert_eq!(read().cursor, Some(json!({"wal_seq":1})));
    assert_eq!(read().current_run.as_deref(), Some("run-c"));
    subscription
        .ingest(boundary(2, "run_finished", "run-b"))
        .await
        .unwrap();
    assert_eq!(read().last_finished_run.as_deref(), Some("run-b"));
    assert_eq!(read().current_run.as_deref(), Some("run-c"));
    assert_eq!(read().busy, Some(true));
}

#[tokio::test(start_paused = true)]
async fn conflicting_start_reconciles_a_transform_unavailable_head() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    *port.head_response.lock().unwrap() = Ok(active_head("ending-run"));
    let _stream = subscription.open(None).await.unwrap();
    let read = || store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(read().current_run.as_deref(), Some("ending-run"));

    // The head's run ends before its first stream frame. A queued start for
    // an older run must not hold the stream while reconciliation reads that end.
    let mut ended = active_head("ending-run");
    ended["last_run_state"]["state"] = json!("transform_unavailable");
    *port.head_response.lock().unwrap() = Ok(ended);
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        subscription.ingest(boundary(1, "run_started", "older-run")),
    )
    .await
    .expect("a known end state should release the conflicting start")
    .unwrap();
    let reading = read();
    assert_eq!(reading.busy, Some(false));
    assert_eq!(reading.current_run, None);
    assert_eq!(subscription.cursor().unwrap(), Some(json!({"wal_seq":1})));

    subscription
        .ingest(boundary(2, "run_started", "next-run"))
        .await
        .unwrap();
    assert_eq!(read().current_run.as_deref(), Some("next-run"));
}
