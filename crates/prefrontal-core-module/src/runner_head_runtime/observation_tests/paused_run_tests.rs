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
    use crate::inbox::runner_head::RunnerHeadAdapter;

    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    let now = crate::clock::now_ms();
    *port.head_response.lock().unwrap() = Ok(json!({
        "history_version":0,"incarnation":"runner-one",
        "last_run_state":{"run_id":RUN,"state":"paused","reason":"concurrency_full",
            "resume_not_before_ms":now+30_000},
    }));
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
        ("concurrency_full", Some(now + 30_000))
    );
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
    rt.subscription_hub()
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
}
