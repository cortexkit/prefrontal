use super::*;
use crate::subscription_hub::HeadSubscriptionStream;

fn cases() -> Value {
    serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-wait-for-account-v1/cases.json"
    ))
    .unwrap()
}

fn finished(run: &str, position: u64) -> cortexkit_role_llm_runner::subscribe::SubscribeEvent {
    serde_json::from_value(json!({"kind":"control", "cursor":{"position":position},
        "event":{"type":"run_finished", "run_id":run, "reason":"completed"}}))
    .unwrap()
}

#[tokio::test]
async fn waiting_send_follows_recorded_account_wait_until_the_persons_turn_lands() {
    let (scratch, store, binding) = fixture_on_runner("claude-code", "thalamus-harness");
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    let sub = chat_subscription(&rt, &binding, &port);
    let reading = || store.runner_head_observation(&binding.agent_id).unwrap();
    let cases = cases();
    let _stream = sub.open(None).await.unwrap();
    assert!(reading().paused_run.is_none());
    *port.head_response.lock().unwrap() = Ok(cases["limit"]["head"].clone());
    sub.refresh_head().await;
    let limited = reading();
    assert_eq!(limited.busy, Some(false));
    assert_eq!(limited.current_run, None);
    let wait = limited.paused_run.unwrap();
    let since = 1_000_000;
    assert_eq!(wait.waiting_send.as_deref(), Some("second"));
    assert!(wait.run_id.is_empty());
    assert_eq!(
        (wait.reason.as_str(), wait.since_ms, wait.next_ms),
        ("account_limit", since, Some(2_000_000))
    );
    assert!(store.quota_wait_inputs(|_| true).unwrap().heads.is_empty());

    let mut sign_in = cases["sign_in"]["head"].clone();
    // A changed cause may have a later clock than the send's wait.
    sign_in["waiting_send"]["awaits"]["since_ms"] = json!(since + 500);
    *port.head_response.lock().unwrap() = Ok(sign_in);
    sub.refresh_head().await;
    let auth = reading();
    let wait = auth.paused_run.unwrap();
    assert_eq!(wait.waiting_send.as_deref(), Some("second"));
    assert_eq!(
        (wait.reason.as_str(), wait.since_ms, wait.next_ms),
        ("auth_required", since, None)
    );
    assert!(auth.account_pause_spans.is_empty());
    let end = since + 1_000;
    store.record_head_awake_clock(Some(since - 10), end, &[]);
    assert_eq!(
        store
            .head_available_between(&binding.agent_id, since - 10, end)
            .unwrap(),
        10
    );

    // The delivered case records a send receipt but no session.head reply.
    // Report the run named by that receipt as completed, with no waiting send.
    let delivered = &cases["delivered"];
    assert_eq!(delivered["delivered"]["as"], "turn");
    let person_run = delivered["run_id"].as_str().unwrap();
    let mut head = cases["sign_in"]["head"].clone();
    head.as_object_mut().unwrap().remove("waiting_send");
    head["last_run_state"] = json!({"run_id":person_run, "state":"completed"});
    *port.head_response.lock().unwrap() = Ok(head);
    sub.consume(finished(person_run, 10)).await.unwrap();
    let ended = reading();
    assert!(ended.paused_run.is_none());
    let [(start, stop)] = ended.account_pause_spans.as_slice() else {
        panic!("expected one closed wait")
    };
    assert_eq!(*start, since);
    store.record_head_awake_clock(Some(since - 10), stop + 20, &[]);
    assert_eq!(
        store
            .head_available_between(&binding.agent_id, since - 10, stop + 20)
            .unwrap(),
        30
    );
}

#[tokio::test]
async fn paused_run_takes_precedence_over_waiting_send_until_the_run_ends() {
    let (scratch, store, binding) = fixture_on_runner("claude-code", "thalamus-harness");
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    let sub = chat_subscription(&rt, &binding, &port);
    let cases = cases();
    let mut head = cases["limit"]["head"].clone();
    head["last_run_state"] =
        json!({"run_id":"foreground", "state":"paused", "reason":"account_limit"});
    *port.head_response.lock().unwrap() = Ok(head.clone());
    let _stream = sub.open(None).await.unwrap();
    let reading = || store.runner_head_observation(&binding.agent_id).unwrap();
    let paused = reading().paused_run.unwrap();
    assert_eq!(paused.paused_run_id(), Some("foreground"));
    assert_eq!(paused.waiting_send, None);

    head["last_run_state"]["state"] = json!("completed");
    *port.head_response.lock().unwrap() = Ok(head);
    sub.consume(finished("foreground", 10)).await.unwrap();
    let wait = reading().paused_run.unwrap();
    assert_eq!(wait.paused_run_id(), None);
    assert_eq!(wait.waiting_send.as_deref(), Some("second"));
}
