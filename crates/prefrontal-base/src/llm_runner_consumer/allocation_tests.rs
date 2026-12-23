use super::*;

#[tokio::test]
async fn task_run_state_locks_reclaim_finished_tasks() {
    let locks = tokio::sync::Mutex::new(HashMap::new());
    let first = task_run_state_lock(&locks, "finished-0").await;
    let released = Arc::downgrade(&first);
    drop(first);
    assert!(released.upgrade().is_none(), "finished task mutex retained");
    let active = task_run_state_lock(&locks, "active").await;
    let held = active.lock().await;
    for task in 1..256 {
        let lock = task_run_state_lock(&locks, &format!("finished-{task}")).await;
        let _guard = lock.lock().await;
        let same = task_run_state_lock(&locks, "active").await;
        assert!(Arc::ptr_eq(&active, &same));
        assert_eq!(locks.lock().await.len(), 2, "historical task ids retained");
    }
    drop(held);
    drop(active);
    let _next = task_run_state_lock(&locks, "next").await;
    assert_eq!(locks.lock().await.len(), 1, "historical task ids retained");
}

#[tokio::test]
async fn task_run_state_locks_preserve_holders_and_waiters() {
    let locks = tokio::sync::Mutex::new(HashMap::new());
    let holder = task_run_state_lock(&locks, "active").await;
    let held = holder.lock().await;
    let waiter = task_run_state_lock(&locks, "active").await;
    assert!(Arc::ptr_eq(&holder, &waiter));
    let mut waiting = Box::pin(waiter.lock_owned());
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("waiter bypassed the holder"),
        _ = std::future::ready(()) => {}
    }
    drop(held);
    drop(holder);
    let waiting_guard = waiting.await;
    let other = task_run_state_lock(&locks, "other").await;
    let same = task_run_state_lock(&locks, "active").await;
    assert!(same.try_lock().is_err(), "pruning split the waiter's mutex");
    drop(waiting_guard);
    assert!(same.try_lock().is_ok());
    drop(same);
    drop(other);
    let _next = task_run_state_lock(&locks, "next").await;
    assert_eq!(locks.lock().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_run_state_locks_serialize_concurrent_lookups() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let locks = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let ready = Arc::new(tokio::sync::Barrier::new(16));
    let writers = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let locks = locks.clone();
        let ready = ready.clone();
        let writers = writers.clone();
        tasks.push(tokio::spawn(async move {
            ready.wait().await;
            let lock = task_run_state_lock(&locks, "shared").await;
            let _guard = lock.lock().await;
            assert_eq!(writers.fetch_add(1, Ordering::SeqCst), 0);
            tokio::task::yield_now().await;
            assert_eq!(writers.fetch_sub(1, Ordering::SeqCst), 1);
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
}

#[test]
fn envelope_result_preserves_missing_null_and_invalid_reply_errors() {
    let missing = parse_envelope::<Value>(OP_SESSION_READ, br#"{}"#).unwrap_err();
    assert_eq!(
        missing.to_string(),
        "session.read response missing 'result'"
    );
    assert_eq!(
        parse_envelope::<Value>(OP_SESSION_READ, br#"{"result":null}"#).unwrap(),
        Value::Null
    );
    assert!(matches!(
        parse_envelope::<String>(OP_SESSION_READ, br#"{"result":null}"#),
        Err(LlmRunnerConsumerError::Json(_))
    ));
    assert!(matches!(
        parse_envelope::<Value>(OP_SESSION_READ, b"not json"),
        Err(LlmRunnerConsumerError::Json(_))
    ));
    assert_eq!(
        parse_envelope::<String>(OP_SESSION_READ, br#"{"result":"reply"}"#).unwrap(),
        "reply"
    );
}

/// A llm-runner reply body is exactly `{"result": <answer>}`. A body that
/// carries the answer bare, even one that would decode as the answer type,
/// is refused rather than read as if it were the answer.
#[test]
fn llm_runner_reply_refuses_a_bare_answer_by_name() {
    for bare in [
        br#""reply""#.as_slice(),
        br#"{"run_id":"run-1","state":"completed"}"#.as_slice(),
    ] {
        let error = parse_envelope::<Value>(OP_RUN_STATUS, bare).unwrap_err();
        assert!(
            matches!(error, LlmRunnerConsumerError::Message(_)),
            "{error:?}"
        );
        assert_eq!(error.to_string(), "run.status response missing 'result'");
    }
}

/// A body holding `result` and any other top-level key is refused, naming
/// the extra keys, instead of the extras being silently dropped.
#[test]
fn llm_runner_reply_refuses_extra_top_level_keys_by_name() {
    let error = parse_envelope::<String>(OP_SESSION_SEND, br#"{"result":"reply","id":1,"at":2}"#)
        .unwrap_err();
    assert!(
        matches!(error, LlmRunnerConsumerError::Message(_)),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "session.send response has top-level keys beside 'result': at, id"
    );
}
