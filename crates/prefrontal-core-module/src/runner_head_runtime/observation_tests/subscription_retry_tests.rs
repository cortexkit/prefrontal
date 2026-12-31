use super::*;

#[tokio::test(start_paused = true)]
async fn runner_head_scope_refusal_backs_off_until_its_own_scope_is_bound() {
    for refuse_at_open in [true, false] {
        let (scratch, store, binding) = fixture_on_runner("opencode2", "thalamus-harness");
        store
            .register_inbox_test_head("other-head", "opencode2", "ses_other")
            .unwrap();
        assert!(store
            .session_scope_for_agent(&binding.agent_id)
            .unwrap()
            .is_none());
        let rt = runtime(store.clone(), scratch.path());
        let (port, mut opened) = port();
        let errors = if refuse_at_open {
            &port.subscribe_errors
        } else {
            &port.close_errors
        };
        errors.lock().unwrap().push_back(ErrorBody::new(
            "flow_caller_no_scope",
            "the head's scope is not bound to this session",
        ));
        rt.ensure_runner_head_subscription(binding.clone(), port.clone())
            .unwrap();
        if !refuse_at_open {
            let (_, sender) = next_open(&mut opened).await;
            drop(sender);
        }
        assert!(
            tokio::time::timeout(Duration::from_secs(5), opened.recv())
                .await
                .is_err(),
            "scope refusal must not retry on the transport cadence"
        );
        let hub = rt.subscription_hub();
        let delays = hub.retry_delays_for_test();
        assert_eq!(delays.len(), 1);
        assert!(delays[0] >= Duration::from_secs(90));

        store.register_head_session_scope("other-head", 3).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), opened.recv())
                .await
                .is_err(),
            "an unrelated scope must not wake this subscription"
        );
        store
            .register_head_session_scope(&binding.agent_id, 4)
            .unwrap();
        let (from, _sender) = next_open(&mut opened).await;
        assert_eq!(from, json!("live"));
        assert_eq!(hub.retry_delays_for_test(), delays);
        hub.stop_subscription_and_wait(&subscription_key(&binding))
            .await;
    }
}

/// `ck upgrade --undo` can put back a store that still names the chat from before a
/// change of program. The stream is the first to hear that this chat has left. The
/// person's app writes to the runner itself, so no refused message of ours would tell.
#[tokio::test(start_paused = true)]
async fn a_stream_refused_because_the_chat_left_starts_the_search_for_the_newest_one() {
    use prefrontal_core_store::runner_head::follow_newest::Phase;
    for refuse_at_open in [true, false] {
        let (scratch, store, binding) = fixture_on_runner("claude-code", "thalamus-harness");
        let rt = runtime(store.clone(), scratch.path());
        let (port, mut opened) = port();
        let errors = if refuse_at_open {
            &port.subscribe_errors
        } else {
            &port.close_errors
        };
        errors.lock().unwrap().push_back(ErrorBody::new(
            "session_left",
            "the chat has moved to another session",
        ));
        assert!(store
            .follow_newest_attempt(&binding.agent_id)
            .unwrap()
            .is_none());
        rt.ensure_runner_head_subscription(binding.clone(), port.clone())
            .unwrap();
        if !refuse_at_open {
            let (_, sender) = next_open(&mut opened).await;
            drop(sender);
        }
        // The next open comes after the refusal has been handled.
        let (_, _sender) = next_open(&mut opened).await;
        let attempt = store
            .follow_newest_attempt(&binding.agent_id)
            .unwrap()
            .expect("the refused stream starts the search");
        assert_eq!(attempt.phase, Phase::Find);
        assert_eq!(attempt.session, binding.native_session);
        assert!(!store.note_chat_left(&binding, 9).unwrap(), "only once");
        rt.subscription_hub()
            .stop_subscription_and_wait(&subscription_key(&binding))
            .await;
    }
}

#[tokio::test(start_paused = true)]
async fn runner_head_transient_subscribe_refusal_retries_promptly() {
    for refuse_at_open in [true, false] {
        let (scratch, store, binding) = fixture();
        store
            .register_head_session_scope(&binding.agent_id, 3)
            .unwrap();
        let rt = runtime(store, scratch.path());
        let (port, mut opened) = port();
        let errors = if refuse_at_open {
            &port.subscribe_errors
        } else {
            &port.close_errors
        };
        errors
            .lock()
            .unwrap()
            .push_back(ErrorBody::new("transient", "runner is restarting"));
        rt.ensure_runner_head_subscription(binding.clone(), port)
            .unwrap();
        if !refuse_at_open {
            let (_, sender) = next_open(&mut opened).await;
            drop(sender);
        }
        let _opened = tokio::time::timeout(Duration::from_secs(1), opened.recv())
            .await
            .expect("the transient refusal should retry within one second")
            .expect("the subscription reopened");
        rt.subscription_hub()
            .stop_subscription_and_wait(&subscription_key(&binding))
            .await;
    }
}

#[tokio::test(start_paused = true)]
async fn runner_head_subscription_drops_app_switch_source_past_point_even_if_stuck() {
    use prefrontal_core_store::runner_head::switch_harness::{
        app::{AppSwitchPostpoint, SwitchStopCode},
        StartSwitch,
    };

    let (scratch, store, binding) = fixture_on_runner("opencode2", "thalamus-harness");
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    let key = subscription_key(&binding);
    let hub = rt.subscription_hub();
    rt.ensure_runner_head_subscription(binding.clone(), port.clone())
        .unwrap();
    let (_, sender) = next_open(&mut opened).await;
    assert_eq!(
        store
            .start_app_runner_head_switch(
                "switch-source",
                &binding.agent_id,
                Some(&binding),
                "broca",
                &binding.model,
                3,
            )
            .unwrap(),
        StartSwitch::Held
    );
    assert!(store
        .mark_runner_head_switch_drained("switch-source", 4)
        .unwrap());
    let mut last_failures = Default::default();
    rt.reconcile_runner_head_subscriptions(&mut last_failures)
        .unwrap();
    assert!(
        hub.has_task_lifecycle_subscription(&key),
        "a reversible switch keeps following the source"
    );

    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint("switch-source", 5)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    assert_eq!(
        store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .as_ref(),
        Some(&binding)
    );
    rt.reconcile_runner_head_subscriptions(&mut last_failures)
        .unwrap();
    assert!(
        !hub.has_task_lifecycle_subscription(&key),
        "past the point of no return the old binding must stop subscribing"
    );
    tokio::time::timeout(Duration::from_secs(3), sender.closed())
        .await
        .unwrap();

    assert!(store
        .mark_app_runner_head_switch_stuck(
            "switch-source",
            SwitchStopCode::ViewRejected,
            "view refused",
            6
        )
        .unwrap());
    rt.reconcile_runner_head_subscriptions(&mut last_failures)
        .unwrap();
    assert!(
        !hub.has_task_lifecycle_subscription(&key),
        "a stuck switch must not re-enroll the source"
    );
    assert_eq!(
        port.operations
            .lock()
            .unwrap()
            .iter()
            .filter(|&&op| op == "subscribe")
            .count(),
        1
    );
}
