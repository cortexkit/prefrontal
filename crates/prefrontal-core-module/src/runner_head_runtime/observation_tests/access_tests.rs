use super::*;
use crate::subscription_hub::HeadSubscriptionStream;

fn refusal() -> ErrorBody {
    ErrorBody::new("scope_owner_mismatch", "Sample stream read access refused")
}

async fn settle() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

async fn wait_suspended(subscription: &RunnerHeadSubscription) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !subscription.read_access.suspended() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("scope_owner_mismatch suspends the subscription");
}

fn attempts(port: &ScriptedPort) -> usize {
    port.operations
        .lock()
        .unwrap()
        .iter()
        .filter(|op| **op == "subscribe")
        .count()
}

#[tokio::test(start_paused = true)]
async fn scope_owner_mismatch_close_waits_for_accepted_plan_and_reopens_live() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    port.close_errors.lock().unwrap().push_back(refusal());
    let subscription = Arc::new(chat_subscription(&rt, &binding, &port));
    rt.core_ctx
        .subscription_hub
        .ensure_task_lifecycle_subscription(&subscription_key(&binding), subscription.clone());
    let (_, sender) = next_open(&mut opened).await;
    send(&sender, 1, 7, "run_started", "access-run");
    wait_cursor(&store, &binding, 7).await;
    drop(sender);
    wait_suspended(&subscription).await;
    assert_eq!(subscription.cursor().unwrap(), None);
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .cursor,
        None
    );
    tokio::time::advance(Duration::from_secs(599)).await;
    settle().await;
    assert_eq!(attempts(&port), 1);
    assert!(opened.try_recv().is_err());

    subscription.read_access.plan_accepted();
    let (from, sender) = next_open(&mut opened).await;
    assert_eq!(from, json!("live"));
    send(&sender, 1, 8, "run_started", "access-run");
    wait_cursor(&store, &binding, 8).await;
    assert!(
        !subscription.read_access.episode(),
        "observed success clears the episode"
    );
    rt.core_ctx
        .subscription_hub
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
}

#[tokio::test(start_paused = true)]
async fn scope_owner_mismatch_open_refusal_waits_ten_minutes_then_reopens_live() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    port.subscribe_errors.lock().unwrap().push_back(refusal());
    let subscription = Arc::new(chat_subscription(&rt, &binding, &port));
    subscription.observation.lock().unwrap().latest.cursor = Some(json!({"wal_seq":907}));
    subscription.flush(true).unwrap();
    rt.core_ctx
        .subscription_hub
        .ensure_task_lifecycle_subscription(&subscription_key(&binding), subscription.clone());
    wait_suspended(&subscription).await;
    tokio::time::advance(Duration::from_secs(599)).await;
    settle().await;
    assert_eq!(attempts(&port), 1);
    assert!(opened.try_recv().is_err());
    tokio::time::advance(Duration::from_secs(1)).await;
    let (from, _sender) = next_open(&mut opened).await;
    assert_eq!(attempts(&port), 2);
    assert_eq!(from, json!("live"));
    tokio::time::advance(Duration::from_secs(10)).await;
    settle().await;
    assert!(
        !subscription.read_access.episode(),
        "a healthy idle stream also clears the episode"
    );
    rt.core_ctx
        .subscription_hub
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
}

struct WarnLog(Arc<Mutex<Vec<String>>>);

#[tokio::test]
async fn subscription_reconcile_continues_after_an_observation_read_fails() {
    let (scratch, store, bad) = fixture();
    let later = RunnerHeadBinding {
        agent_id: "head-sorted-later".into(),
        native_session: "ses_later".into(),
        ..bad.clone()
    };
    store
        .register_inbox_test_head(&later.agent_id, &later.harness, &later.native_session)
        .unwrap();
    store.record_runner_head_plan(&later, 1).unwrap();
    store
        .mark_runner_head_adopted(&later.agent_id, &later.plan_identity, 2)
        .unwrap();
    let later = store.runner_head_binding(&later.agent_id).unwrap().unwrap();
    let conn = rusqlite::Connection::open(scratch.path().join("core.sqlite")).unwrap();
    let write_bad_observation = |observation: &str| {
        assert_eq!(
            conn.execute(
                "UPDATE runner_head_observation SET observation_json=?2 WHERE agent_id=?1",
                rusqlite::params![bad.agent_id, observation],
            )
            .unwrap(),
            1
        );
    };
    let rt = runtime(store.clone(), scratch.path());
    let hub = rt.subscription_hub();
    let mut last_failures = Default::default();
    let log = Arc::new(Mutex::new(Vec::new()));
    {
        let _capture = tracing::subscriber::set_default(WarnLog(log.clone()));
        for (index, corrupt) in ["{", r#"{"busy":"invalid"}"#].into_iter().enumerate() {
            write_bad_observation(corrupt);
            let error = store.runner_head_observation(&bad.agent_id).unwrap_err();
            for _ in 0..2 {
                rt.reconcile_runner_head_subscriptions(&mut last_failures)
                    .unwrap();
                assert!(hub.has_task_lifecycle_subscription(&subscription_key(&later)));
                assert!(!hub.has_task_lifecycle_subscription(&subscription_key(&bad)));
            }
            let warnings = log.lock().unwrap();
            assert_eq!(warnings.len(), index + 1, "{warnings:?}");
            assert!(warnings[index].contains(&bad.agent_id));
            assert!(warnings[index].contains(&error.to_string()));
        }
    }
    write_bad_observation("{}");
    rt.reconcile_runner_head_subscriptions(&mut last_failures)
        .unwrap();
    assert!(hub.has_task_lifecycle_subscription(&subscription_key(&bad)));
    assert!(last_failures.is_empty());
}

#[tokio::test(start_paused = true)]
async fn scope_owner_mismatch_warns_once_across_probes_and_task_replacement_until_success() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    port.subscribe_errors
        .lock()
        .unwrap()
        .extend([refusal(), refusal(), refusal()]);
    port.close_errors
        .lock()
        .unwrap()
        .extend([refusal(), refusal()]);
    let log = Arc::new(Mutex::new(Vec::new()));
    let _capture = tracing::subscriber::set_default(WarnLog(log.clone()));
    let subscription = Arc::new(chat_subscription(&rt, &binding, &port));
    rt.core_ctx
        .subscription_hub
        .ensure_task_lifecycle_subscription(&subscription_key(&binding), subscription.clone());
    wait_suspended(&subscription).await;
    subscription.read_access.plan_accepted();
    wait_suspended(&subscription).await;
    tokio::time::advance(Duration::from_secs(600)).await;
    wait_suspended(&subscription).await;
    settle().await;
    assert_eq!(attempts(&port), 3);

    subscription.read_access.plan_accepted();
    let (_, sender) = next_open(&mut opened).await;
    drop(sender);
    wait_suspended(&subscription).await;
    {
        let log = log.lock().unwrap();
        let warnings = log
            .iter()
            .filter(|line| line.contains("scope_owner_mismatch"))
            .collect::<Vec<_>>();
        assert_eq!(
            warnings.len(),
            1,
            "one warning across open and close refusals: {log:?}"
        );
        for name in [
            &binding.agent_id,
            &binding.runner_module,
            &binding.native_session,
        ] {
            assert!(
                warnings[0].contains(name),
                "warning names the head's identity: {log:?}"
            );
        }
    }

    rt.core_ctx
        .subscription_hub
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
    let mut adopted = binding.clone();
    adopted.plan_identity = "adopted-plan".into();
    store.record_runner_head_plan(&adopted, 3).unwrap();
    store
        .mark_runner_head_adopted(&adopted.agent_id, &adopted.plan_identity, 4)
        .unwrap();
    let adopted = store
        .runner_head_binding(&adopted.agent_id)
        .unwrap()
        .unwrap();
    let replacement = Arc::new(chat_subscription(&rt, &adopted, &port));
    assert!(Arc::ptr_eq(
        &subscription.read_access,
        &replacement.read_access
    ));
    replacement.read_access.plan_accepted();
    rt.core_ctx
        .subscription_hub
        .ensure_task_lifecycle_subscription(&subscription_key(&adopted), replacement.clone());
    let (from, sender) = next_open(&mut opened).await;
    assert_eq!(from, json!("live"));
    send(&sender, 1, 9, "run_started", "restored-run");
    wait_cursor(&store, &adopted, 9).await;
    settle().await;
    assert!(!replacement.read_access.episode());
    drop(sender);
    wait_suspended(&replacement).await;
    let warnings = log
        .lock()
        .unwrap()
        .iter()
        .filter(|line| line.contains("scope_owner_mismatch"))
        .count();
    assert_eq!(
        warnings, 2,
        "only observed success starts a new warning episode"
    );
    rt.core_ctx
        .subscription_hub
        .stop_subscription_and_wait(&subscription_key(&adopted))
        .await;
}

#[tokio::test(start_paused = true)]
async fn other_close_codes_keep_existing_retry_and_cursor_behavior() {
    for (code, message, live) in [
        ("cursor_expired", "cursor predates the store restore", true),
        (
            "invalid_params",
            "invalid or unsupported parameter from",
            true,
        ),
        ("invalid_params", "bad limits", false),
        ("module_reloading", "restarting", false),
        ("transient", "scope_owner_mismatch", false),
        ("", "", false),
    ] {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (port, mut opened) = port();
        if !code.is_empty() {
            port.close_errors
                .lock()
                .unwrap()
                .push_back(ErrorBody::new(code, message));
        }
        let subscription = Arc::new(chat_subscription(&rt, &binding, &port));
        let cursor = json!({"wal_seq":907});
        subscription.observation.lock().unwrap().latest.cursor = Some(cursor.clone());
        subscription.flush(true).unwrap();
        rt.core_ctx
            .subscription_hub
            .ensure_task_lifecycle_subscription(&subscription_key(&binding), subscription.clone());
        let (from, sender) = next_open(&mut opened).await;
        assert_eq!(from, cursor);
        drop(sender);
        let (from, _sender) = next_open(&mut opened).await;
        assert_eq!(from, if live { json!("live") } else { cursor }, "{code}");
        assert!(!subscription.read_access.episode(), "{code}");
        rt.core_ctx
            .subscription_hub
            .stop_subscription_and_wait(&subscription_key(&binding))
            .await;
    }
}

impl tracing::Subscriber for WarnLog {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                write!(self.0, " {}={value:?}", field.name()).unwrap();
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}
