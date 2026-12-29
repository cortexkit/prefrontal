use super::*;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core_store::inbox::{InboxContext, InboxTarget};

const RUN: &str = "account-limited-run";
const REFRESH: i64 = 15 * 60_000;

fn paused_event(since: i64, next: i64) -> Value {
    json!({
        "type":"run_paused", "run_id":RUN, "reason":"account_limit",
        "awaits":{"party":"runner", "since_ms":since, "next_ms":next},
    })
}

async fn ingest(subscription: &RunnerHeadSubscription, position: u64, event: Value) {
    subscription
        .consume(
            serde_json::from_value(json!({
                "kind":"control", "cursor":{"position":position}, "event":event,
            }))
            .unwrap(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn runner_head_pause_survives_restart_and_a_new_head_read_closes_it() {
    use crate::subscription_hub::HeadSubscriptionStream;

    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    let sub = chat_subscription(&rt, &binding, &port);
    let since = crate::clock::now_ms() - 60_000;
    let next = since + 8 * REFRESH;
    ingest(&sub, 1, paused_event(since, next)).await;
    let weak_store = Arc::downgrade(&store);
    drop(sub);
    drop(rt);
    drop(store);
    assert!(weak_store.upgrade().is_none());

    let reopened = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "runner-head-observation",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    let paused = reopened
        .runner_head_observation(&binding.agent_id)
        .unwrap()
        .paused_run
        .unwrap();
    assert_eq!(
        (
            paused.run_id.as_str(),
            paused.reason.as_str(),
            paused.since_ms,
            paused.next_ms
        ),
        (RUN, "account_limit", since, Some(next))
    );
    let quota = reopened.quota_wait_inputs(|_| false).unwrap().heads;
    assert_eq!(quota.len(), 1);
    assert_eq!((quota[0].since, quota[0].next_check), (since, next));
    reopened.record_head_awake_clock(Some(since - 10), since + 1_000, &[]);
    assert_eq!(
        reopened
            .head_available_between(&binding.agent_id, since - 10, since + 1_000)
            .unwrap(),
        10
    );

    let rt = runtime(reopened.clone(), scratch.path());
    *port.head_response.lock().unwrap() =
        Ok(json!({"history_version":0,"incarnation":"runner-one",
            "last_run_state":{"run_id":RUN, "state":"active"},
        }));
    let sub = chat_subscription(&rt, &binding, &port);
    let _stream = sub.open(sub.cursor().unwrap()).await.unwrap();
    let observed = reopened.runner_head_observation(&binding.agent_id).unwrap();
    assert!(observed.paused_run.is_none());
    assert!(reopened
        .quota_wait_inputs(|_| true)
        .unwrap()
        .heads
        .is_empty());
    let [(start, stop)] = observed.account_pause_spans.as_slice() else {
        panic!("expected one closed pause")
    };
    assert_eq!(*start, since);
    reopened.record_head_awake_clock(Some(since - 10), stop + 20, &[]);
    assert_eq!(
        reopened
            .head_available_between(&binding.agent_id, since - 10, stop + 20)
            .unwrap(),
        30
    );
}

#[tokio::test]
async fn stale_paused_head_rechecks_on_its_stream_and_opens_the_ordinary_lane() {
    paused_head_opens_ordinary_lane("concurrency_full").await;
}

#[tokio::test]
async fn cancelled_pause_refresh_allows_another_request_after_reopen() {
    use crate::subscription_hub::HeadSubscriptionStream;
    use std::sync::atomic::Ordering;

    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    let sub = chat_subscription(&rt, &binding, &port);
    let now = crate::clock::now_ms();
    ingest(&sub, 1, paused_event(now, now + REFRESH)).await;
    port.stall_head.store(true, Ordering::Relaxed);
    sub.request_head_refresh();
    sub.head_refresh_requested().await;
    {
        let mut refresh = sub.refresh_head();
        tokio::select! {
            biased;
            _ = &mut refresh => panic!("the head read must still be in progress"),
            _ = std::future::ready(()) => {},
        }
        assert_eq!(*port.operations.lock().unwrap(), ["head"]);
        // The connection's close cancels the wire loop that owns this future.
    }
    port.stall_head.store(false, Ordering::Relaxed);
    *port.head_response.lock().unwrap() = Ok(json!({
        "history_version":0,"incarnation":"runner-one",
        "last_run_state":{"run_id":RUN,"state":"paused","reason":"account_limit"}
    }));
    let _stream = sub.open(sub.cursor().unwrap()).await.unwrap();
    assert!(sub.has_paused_run(), "reopen does not establish a resume");

    *port.head_response.lock().unwrap() = Ok(json!({
        "history_version":0,"incarnation":"runner-one",
        "last_run_state":{"run_id":RUN,"state":"active"}
    }));
    sub.request_head_refresh();
    tokio::select! {
        biased;
        _ = sub.head_refresh_requested() => {},
        _ = std::future::ready(()) => panic!("the second request must reach the stream"),
    }
    sub.refresh_head().await;
    assert!(!sub.has_paused_run());
}

#[tokio::test]
async fn spending_wait_holds_the_fonso_lane_and_does_not_count_as_available_time() {
    for reason in ["spend_check", "spending_unsettled"] {
        paused_head_opens_ordinary_lane(reason).await;
    }
}

async fn paused_head_opens_ordinary_lane(reason: &str) {
    use crate::inbox::runner_head::RunnerHeadAdapter;

    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    let now = crate::clock::now_ms();
    let mut head = json!({
        "history_version":0,"incarnation":"runner-one",
        "last_run_state":{"run_id":RUN,"state":"paused","reason":reason},
    });
    let spending_wait = matches!(reason, "spend_check" | "spending_unsettled");
    if spending_wait {
        head["last_run_state"]["awaits"] = json!({"party":"runner","reason":reason,"since_ms":now});
        if reason == "spending_unsettled" {
            head["last_run_state"]["awaits"]["deadline_ms"] = json!(now + 30_000);
        }
    } else {
        head["last_run_state"]["resume_not_before_ms"] = json!(now + 30_000);
    }
    *port.head_response.lock().unwrap() = Ok(head);
    rt.ensure_runner_head_subscription(binding.clone(), port.clone())
        .unwrap();
    let (_from, _sender) = next_open(&mut opened).await;
    let reading = || store.runner_head_observation(&binding.agent_id).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while reading().paused_run.is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let pause = reading().paused_run.unwrap();
    assert_eq!(
        (pause.reason.as_str(), pause.next_ms),
        (reason, (!spending_wait).then_some(now + 30_000))
    );
    if spending_wait {
        assert_eq!(pause.since_ms, now);
        store.record_head_awake_clock(Some(now - 10), now + 10, &[]);
        assert_eq!(
            store
                .head_available_between(&binding.agent_id, now - 10, now + 10)
                .unwrap(),
            10
        );
        assert!(store.quota_wait_inputs(|_| false).unwrap().heads.is_empty());
    }
    let target = InboxTarget::Head(binding.agent_id.clone());
    let epoch = store
        .inbox_target_residence(&target)
        .unwrap()
        .unwrap()
        .epoch;
    let waiting = pause.since_ms + 1;
    store
        .inbox_insert(
            &InboxContext::core("test", Attention::Wake),
            &target,
            &Notice::new("ordinary-paused", Content::text("Fixture"), Attention::Wake),
            &[],
            waiting,
        )
        .unwrap()
        .unwrap();
    let held = || {
        store
            .inbox_runner_head_queue_held(&target, epoch, waiting)
            .unwrap()
    };
    assert!(held());
    let adapter =
        RunnerHeadAdapter::new(store.clone(), Arc::new(RuntimeRunnerHeadSender(rt.clone())));
    let head_reads = || {
        port.operations
            .lock()
            .unwrap()
            .iter()
            .filter(|op| **op == "head")
            .count()
    };
    *port.head_response.lock().unwrap() =
        Ok(json!({"history_version":0,"incarnation":"runner-one",
            "last_run_state":{"run_id":RUN,"state":"active"},
        }));
    *port.head_failures.lock().unwrap() = 1;
    let due = waiting + REFRESH;
    adapter.reconcile_queued(due - 1).await.unwrap();
    assert_eq!(adapter.next_action_at(due - 1).unwrap(), Some(due));
    assert_eq!(head_reads(), 1);
    adapter.reconcile_queued(due).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while head_reads() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(held(), "a refused read does not open the lane");
    adapter.reconcile_queued(due + REFRESH - 1).await.unwrap();
    assert_eq!(head_reads(), 2);
    adapter.reconcile_queued(due + REFRESH).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while held() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(head_reads(), 3);
    assert_eq!(reading().current_run.as_deref(), Some(RUN));
    if spending_wait {
        assert_eq!(reading().account_pause_spans[0].0, now);
    }
    rt.subscription_hub()
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
}

/// The hosted harnesses' recording of one turn that meets the plan's limit, waits, gets a
/// later reset, goes on, waits again without a time and ends.
#[tokio::test]
async fn a_hosted_harness_pause_follows_its_recorded_stream() {
    macro_rules! recorded {
        ($name:literal) => {
            serde_json::from_slice::<Value>(include_bytes!(concat!(
                "../../../../../test-vectors/thalamus-plan-wait-v1/",
                $name,
                ".json"
            )))
            .unwrap()
        };
    }
    let (scratch, store, binding) = fixture_on_runner("claude-code", "thalamus-harness");
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    let sub = chat_subscription(&rt, &binding, &port);
    *port.result_response.lock().unwrap() = Some(recorded!("05-ended.run-result"));
    let (reset, moved, resumed) = (
        recorded!("01-timed.session-head"),
        recorded!("02-reset-moved.session-head"),
        recorded!("03-resumed.session-head"),
    );
    let (untimed, ended) = (
        recorded!("04-untimed.session-head"),
        recorded!("05-ended.session-head"),
    );
    // The head as it is when each control arrives, and the wait that is known after it.
    let known = |seq: u64| match seq {
        ..=8 => (&reset, None),
        9 => (&reset, Some(Some(1_600_000))),
        10 => (&moved, Some(Some(1_660_000))),
        11 | 12 => (&resumed, None),
        13 => (&untimed, Some(None)),
        14 | 15 => (&resumed, None),
        _ => (&ended, None),
    };
    let frames = recorded!("session-subscribe");
    for frame in frames.as_array().unwrap() {
        let seq = frame["seq"].as_u64().unwrap();
        let (head, wait) = known(seq);
        *port.head_response.lock().unwrap() = Ok(head.clone());
        // The recording's clock runs for minutes, the test's for milliseconds.
        *sub.last_activity_reconcile.lock().unwrap() = None;
        sub.consume(serde_json::from_value(frame.clone()).unwrap())
            .await
            .unwrap_or_else(|error| panic!("{seq}: {error}"));
        let reading = store.runner_head_observation(&binding.agent_id).unwrap();
        assert_eq!(
            reading
                .paused_run
                .map(|pause| (pause.reason, pause.next_ms)),
            wait.map(|next| ("account_limit".to_owned(), next)),
            "{seq}"
        );
        assert_eq!(reading.busy, (seq >= 6).then_some(seq < 16), "{seq}");
    }
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    // The recording gives both waits the same start, so they are one span.
    assert_eq!(reading.account_pause_spans.len(), 1);
    let waiting = store
        .inbox_pending_signals(&InboxTarget::Head(binding.agent_id.clone()))
        .unwrap();
    assert!(
        waiting.is_empty(),
        "the turn goes on by itself, so nothing has to continue it"
    );
}
