use super::*;
use cortexkit_role_agent_inbox::{post::Attention, read::ItemState};
use prefrontal_core_store::inbox::{InboxItem, InboxTarget};

#[path = "session_retention_tests.rs"]
mod session_retention_tests;

#[tokio::test]
async fn thalamus_chatgpt_usage_limit_head_waits_instead_of_counting_a_failure() {
    use cortexkit_role_llm_runner::live::LiveEvent;

    const RESET: i64 = 1_797_653_100_000;
    let head: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-chatgpt-usage-limit-v1/session-head.json"
    ))
    .unwrap();
    let status: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-chatgpt-usage-limit-v1/run-status.json"
    ))
    .unwrap();
    let event: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-chatgpt-usage-limit-v1/run-finished.json"
    ))
    .unwrap();
    let LiveEvent::RunFinished(finished) = LiveEvent::decode_strict(&event).unwrap() else {
        panic!("the capture is not a run_finished event");
    };
    assert_eq!(finished.reason, "error");
    let typed_event = serde_json::to_value(LiveEvent::RunFinished(finished)).unwrap();
    assert_eq!(typed_event["awaits"]["party"], "caller");
    assert_eq!(typed_event["awaits"]["next_ms"], RESET);
    let run = event["run_id"].as_str().unwrap();

    for via_stream in [false, true] {
        for billing in [false, true] {
            let (scratch, store, binding) = fixture_on_runner("opencode2", "thalamus-harness");
            let rt = runtime(store.clone(), scratch.path());
            let (port, _) = port();
            let mut head = head.clone();
            let mut event = event.clone();
            let mut error = status["error"].clone();
            if billing {
                // The old encoding had neither caller wait metadata nor a provider reset.
                head["last_run_error"] =
                    json!({"class":"permanent", "provider_code":"billing_exhausted"});
                head["last_run_state"]
                    .as_object_mut()
                    .unwrap()
                    .remove("awaits");
                event.as_object_mut().unwrap().remove("awaits");
                error = json!({"class":"permanent", "provider_code":"billing_exhausted",
                    "message":"The usage limit has been reached"});
            }
            *port.head_response.lock().unwrap() = Ok(head);
            // The finish carries no error; the head subscription fetches run.result.
            *port.result_response.lock().unwrap() =
                Some(json!({"run_id":run, "state":"error", "error":error}));
            let subscription = chat_subscription(&rt, &binding, &port);
            for earlier in ["earlier-one", "earlier-two"] {
                subscription
                    .observe_turn_end(earlier, "error", None, None, 10)
                    .unwrap();
            }
            let reading = if via_stream {
                for _ in 0..2 {
                    subscription
                        .consume(
                            serde_json::from_value(json!({
                                "kind":"control", "cursor":{"position":5}, "event":event,
                            }))
                            .unwrap(),
                        )
                        .await
                        .unwrap();
                }
                assert_eq!(*port.results.lock().unwrap(), [run]);
                subscription.observation.lock().unwrap().latest.clone()
            } else {
                subscription.reconcile_activity().await.unwrap()
            };
            assert_eq!(reading.busy, Some(false));
            let notice = store
                .get_user_notice_by_key(
                    "system",
                    "system",
                    &format!("head-turn-failures:{}", binding.agent_id),
                )
                .unwrap();
            let wakes = pending(&store, &binding);
            if billing {
                assert!(wakes.is_empty());
                assert!(notice
                    .unwrap()
                    .title
                    .ends_with("its last 3 turns ended with an error."));
            } else {
                assert!(
                    notice.is_none(),
                    "a quota wait must not count as a third failure"
                );
                assert_eq!(wakes.len(), 1, "only one wake even after replay");
                let wake = &wakes[0];
                let due = RESET.max(wake.created_at_ms);
                assert_eq!(wake.notice.deliver_after_ms, Some(due as u64));
                assert_eq!(wake.notice.attention, Attention::Wake);
                assert_eq!(wake.source["provider_code"], "account_limit_exhausted");
                let wait = reading.account_wait_continuation.unwrap();
                assert_eq!(wait.run_id, run);
                assert_eq!(wait.due_at_ms, due);
            }
        }
    }
}

#[tokio::test]
async fn thalamus_run_media_limit_head_finished_reads_result_without_retry() {
    use crate::thalamus_run_media_limit_samples_tests::{MESSAGE, SAMPLES};

    for sample in SAMPLES {
        let (scratch, store, binding) = fixture_on_runner(sample.harness, "thalamus-harness");
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        let result = sample.body("result", sample.result);
        let run = result["run_id"].as_str().unwrap().to_owned();
        *port.result_response.lock().unwrap() = Some(result);
        let subscription = chat_subscription(&rt, &binding, &port);
        // The notice shows the latest error only after three distinct failed turns.
        for earlier in ["earlier-one", "earlier-two"] {
            subscription
                .observe_turn_end(earlier, "error", None, None, 10)
                .unwrap();
        }
        let frame = json!({
            "kind":"control", "cursor":{"position":1},
            "event":sample.body("finished", sample.finished),
        });
        for _ in 0..2 {
            subscription
                .consume(serde_json::from_value(frame.clone()).unwrap())
                .await
                .unwrap_or_else(|e| panic!("{} run_finished/run.result: {e}", sample.harness));
        }
        assert_eq!(
            *port.results.lock().unwrap(),
            [run.clone()],
            "{}",
            sample.harness
        );
        let reading = subscription.observation.lock().unwrap().latest.clone();
        assert_eq!(
            reading.last_finished_run.as_deref(),
            Some(run.as_str()),
            "{}",
            sample.harness
        );
        assert_eq!(reading.busy, Some(false), "{}", sample.harness);
        assert!(
            reading.account_wait_continuation.is_none(),
            "{}",
            sample.harness
        );
        assert_eq!(reading.account_wait_ends, 0, "{}", sample.harness);
        assert!(pending(&store, &binding).is_empty(), "{}", sample.harness);
        let notice = store
            .get_user_notice_by_key(
                "system",
                "system",
                &format!("head-turn-failures:{}", binding.agent_id),
            )
            .unwrap()
            .expect("the third failed turn must surface its error");
        let body = notice.body.unwrap();
        assert!(
            body.ends_with(&format!("\n\n{MESSAGE}")),
            "{}: {body}",
            sample.harness
        );
    }
}

#[tokio::test]
async fn broca_media_limit_error_head_finishes_without_retry() {
    let before = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-media-limit-error-1203/before.json"
    ));
    let after = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-media-limit-error-1203/after.json"
    ));
    for bytes in [before.as_slice(), after.as_slice()] {
        let error: Value = serde_json::from_slice(bytes).unwrap();
        for via_head in [false, true] {
            let (scratch, store, binding) = fixture_on_runner("broca", "broca");
            let rt = runtime(store.clone(), scratch.path());
            let (port, _) = port();
            *port.head_response.lock().unwrap() = Ok(json!({
                "history_version": 1, "incarnation": "media-limit",
                "last_run_state": {"run_id":"r1", "state":"error"},
                "last_run_error": error,
            }));
            *port.result_response.lock().unwrap() =
                Some(json!({"run_id":"r1", "state":"error", "error":error}));
            let subscription = chat_subscription(&rt, &binding, &port);
            let reading = if via_head {
                subscription.reconcile_activity().await.unwrap()
            } else {
                subscription.consume(serde_json::from_value(json!({
                    "kind":"control", "cursor":{"position":1},
                    "event":{"type":"run_finished", "run_id":"r1", "reason":"error", "error":error}
                })).unwrap()).await.unwrap();
                subscription.observation.lock().unwrap().latest.clone()
            };
            assert_eq!(reading.busy, Some(false));
            assert!(reading.account_wait_continuation.is_none());
            assert_eq!(reading.account_wait_ends, 0);
            assert!(pending(&store, &binding).is_empty());
        }
    }
}

#[tokio::test]
async fn runner_length_refusal_synthetic_head_summary_never_continues_or_waits() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    // session.head is a distinct schema, not the captured run.status body.
    // Its error summary supplies the discriminator used on reconnect.
    *port.head_response.lock().unwrap() = Ok(json!({
        "history_version":1, "incarnation":"length-refusal-head",
        "last_run_state":{"run_id":"length-refusal", "state":"error"},
        "last_run_error":{"class":"permanent", "provider_code":"context_overflow"},
    }));
    let subscription = chat_subscription(&rt, &binding, &port);
    let reading = subscription.reconcile_activity().await.unwrap();
    assert_eq!(reading.busy, Some(false));
    assert!(reading.account_wait_continuation.is_none());
    assert_eq!(reading.account_wait_ends, 0);
    assert!(pending(&store, &binding).is_empty());
}

#[tokio::test]
async fn run_provider_code_runner_head_continues_only_a_transient_end_with_its_code() {
    use crate::broca_run_provider_code_samples::{Case, PAIRS};

    for pair in PAIRS {
        for via_head in [false, true] {
            let mut decisions = Vec::new();
            for (sample, has_code) in [(&pair.before, false), (&pair.after, true)] {
                let goes_on = has_code && pair.case == Case::Transient;
                let (scratch, store, binding) = fixture_on_runner("broca", "broca");
                let rt = runtime(store.clone(), scratch.path());
                let (port, _) = port();
                *port.head_response.lock().unwrap() = Ok(sample.head());
                *port.result_response.lock().unwrap() =
                    Some(serde_json::from_slice(sample.result).unwrap());
                let subscription = chat_subscription(&rt, &binding, &port);
                let reading = if via_head {
                    subscription.reconcile_activity().await.unwrap()
                } else {
                    subscription
                        .consume(serde_json::from_slice(sample.control).unwrap())
                        .await
                        .unwrap();
                    if let Some(finished) = sample.finished {
                        subscription
                            .consume(serde_json::from_slice(finished).unwrap())
                            .await
                            .unwrap();
                    }
                    subscription.observation.lock().unwrap().latest.clone()
                };
                assert_eq!(
                    pending(&store, &binding).len(),
                    usize::from(goes_on),
                    "{}",
                    pair.name
                );
                assert_eq!(
                    reading
                        .account_wait_continuation
                        .is_some_and(|wait| wait.outage),
                    goes_on,
                    "{}",
                    pair.name
                );
                assert_eq!(reading.account_wait_ends, 0, "{}", pair.name);
                assert_eq!(reading.busy, Some(pair.case == Case::Auth), "{}", pair.name);
                decisions.push((
                    reading.busy,
                    reading.current_run,
                    reading.latest_started_run,
                ));
            }
            assert_eq!(
                decisions[0], decisions[1],
                "{}, via_head={via_head}",
                pair.name
            );
        }
    }
}

async fn boundary(subscription: &RunnerHeadSubscription, kind: &str, run: &str, position: u64) {
    subscription
        .consume(
            serde_json::from_value(json!({
                "kind":"control", "cursor":{"position":position},
                "event":{"type":kind,"run_id":run,"reason":"error"},
            }))
            .unwrap(),
        )
        .await
        .unwrap();
}

fn result(port: &ScriptedPort, run: &str, code: &str, hint: Option<f64>) {
    *port.result_response.lock().unwrap() = Some(json!({
        "run_id":run,"state":"error", "error":{
            "class":"permanent", "message":"account unavailable", "provider_code":code,
            "retry_after_secs":hint, "account_ref":"thalamus-account",
        },
    }));
}

fn pending(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding) -> Vec<InboxItem> {
    store
        .inbox_pending_signals(&InboxTarget::Head(binding.agent_id.clone()))
        .unwrap()
        .into_iter()
        .map(|signal| store.inbox_get(&signal.item_id).unwrap().unwrap())
        .collect()
}

#[tokio::test]
async fn thalamus_account_wait_queues_one_due_wake_and_later_start_retires_it() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    result(&port, "limited", "account_limit_exhausted", Some(600.0));
    port.result_response.lock().unwrap().as_mut().unwrap()["error"]["resets_at_ms"] =
        json!(i64::MAX);
    let subscription = chat_subscription(&rt, &binding, &port);
    boundary(&subscription, "run_started", "limited", 1).await;
    boundary(&subscription, "run_finished", "limited", 2).await;
    boundary(&subscription, "run_finished", "limited", 3).await;
    let items = pending(&store, &binding);
    assert_eq!(
        items.len(),
        1,
        "a replay must not file another continuation"
    );
    let item = &items[0];
    let due = item.created_at_ms + 600_000;
    assert_eq!(item.notice.deliver_after_ms, Some(due as u64));
    assert_eq!(item.notice.attention, Attention::Wake);
    assert!(!item.dnd_exempt);
    assert_eq!(item.source["account_ref"], "thalamus-account");
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .account_wait_ends,
        1
    );

    let receipt = Arc::new(PeerReceipt {
        store: store.clone(),
        sent: Mutex::default(),
        at: due,
    });
    let scheduler = crate::inbox::scheduler::InboxScheduler::new(
        store.clone(),
        Arc::new(crate::inbox::scheduler::SessionActivityObserver::new(
            rt.core_ctx.session_activity.clone(),
        )),
        Arc::new(crate::inbox::family_a::CoreTemplates::new(store.clone())),
        Arc::new(crate::inbox::scheduler::NoFamilyRules),
    )
    .with_adapter(
        crate::inbox::scheduler::TargetKind::Head,
        crate::inbox::runner_head::RUNNER_HEAD_ADAPTER,
        receipt,
    );
    let target = InboxTarget::Head(binding.agent_id.clone());
    assert!(!scheduler.has_claimable_target(&target, due - 1).unwrap());
    assert!(scheduler.has_claimable_target(&target, due).unwrap());

    boundary(&subscription, "run_started", "person-peer-or-delivery", 4).await;
    assert_eq!(
        store.inbox_get(&item.item_id).unwrap().unwrap().state,
        ItemState::Retired
    );
    assert!(pending(&store, &binding).is_empty());
    boundary(&subscription, "run_finished", "limited", 5).await;
    assert!(
        pending(&store, &binding).is_empty(),
        "a replay cannot resurrect the retired wake"
    );
}

#[tokio::test]
async fn user_message_on_another_model_retires_an_ended_paused_runs_continuation() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    boundary(&subscription, "run_started", "limited", 1).await;
    subscription
        .consume(
            serde_json::from_value(json!({
                "kind":"control", "cursor":{"position":2},
                "event":{"type":"run_paused", "run_id":"limited", "reason":"account_limit"},
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let reading = || store.runner_head_observation(&binding.agent_id).unwrap();
    assert!(reading().paused_run.is_some());
    assert!(pending(&store, &binding).is_empty());

    // The runner ends the old turn before starting the person's send on the
    // new model. Its terminal error still takes the existing continuation path.
    result(&port, "limited", "account_limit_exhausted", Some(600.0));
    boundary(&subscription, "run_finished", "limited", 3).await;
    assert!(reading().paused_run.is_none());
    let items = pending(&store, &binding);
    assert_eq!(items.len(), 1);
    subscription.consume(serde_json::from_value(json!({
        "kind":"control", "cursor":{"position":4},
        "event":{"type":"run_started", "run_id":"different-model-run", "send_id":"user-send"},
    })).unwrap()).await.unwrap();
    assert_eq!(
        store.inbox_get(&items[0].item_id).unwrap().unwrap().state,
        ItemState::Retired
    );
    assert!(reading().account_wait_continuation.is_none());
    assert!(pending(&store, &binding).is_empty());
}

#[tokio::test]
async fn thalamus_account_wait_backoff_caps_and_normal_end_resets_it() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let mut subscription = chat_subscription(&rt, &binding, &port);
    for (index, delay) in [300_000, 600_000, 1_200_000, 2_400_000, 3_600_000, 3_600_000]
        .into_iter()
        .enumerate()
    {
        let run = format!("limited-{index}");
        result(&port, &run, "account_selection_refused", None);
        boundary(&subscription, "run_started", &run, index as u64 * 2 + 1).await;
        boundary(&subscription, "run_finished", &run, index as u64 * 2 + 2).await;
        let items = pending(&store, &binding);
        assert_eq!(items.len(), 1);
        assert_eq!(
            items[0].notice.deliver_after_ms,
            Some((items[0].created_at_ms + delay) as u64)
        );
        // The next end must use the durable streak, not a subscription-local counter.
        subscription = chat_subscription(&rt, &binding, &port);
    }
    *port.result_response.lock().unwrap() = None;
    boundary(&subscription, "run_started", "normal", 20).await;
    boundary(&subscription, "run_finished", "normal", 21).await;
    result(&port, "after-normal", "account_limit_exhausted", None);
    boundary(&subscription, "run_started", "after-normal", 22).await;
    boundary(&subscription, "run_finished", "after-normal", 23).await;
    let items = pending(&store, &binding);
    assert_eq!(
        items[0].notice.deliver_after_ms,
        Some((items[0].created_at_ms + 300_000) as u64)
    );
}

#[tokio::test]
async fn a_turn_that_ended_without_routings_answer_goes_on_and_blames_no_account() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    result(&port, "silent", "account_selection_refused", Some(5.0));
    {
        let mut response = port.result_response.lock().unwrap();
        let error = &mut response.as_mut().unwrap()["error"];
        error["class"] = json!("transient");
        error["detail"] = json!({"reason":"unreachable","class":"transient"});
    }
    let subscription = chat_subscription(&rt, &binding, &port);
    boundary(&subscription, "run_started", "silent", 1).await;
    boundary(&subscription, "run_finished", "silent", 2).await;
    let items = pending(&store, &binding);
    assert_eq!(items.len(), 1);
    let text = format!("{:?}", items[0].notice.content);
    assert!(text.contains("AI Model Routing"), "{text}");
    assert!(!text.contains("no model account was free"), "{text}");
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    assert!(reading.account_wait_continuation.unwrap().outage);
    assert_eq!(reading.account_wait_ends, 0);
}

#[tokio::test]
async fn thalamus_account_wait_final_or_self_managed_pause_queues_nothing() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    result(&port, "retryable", "account_limit_exhausted", Some(600.0));
    boundary(&subscription, "run_finished", "retryable", 0).await;
    assert_eq!(pending(&store, &binding).len(), 1);
    for (index, code) in ["account_selection_final", "transient", "future_code"]
        .into_iter()
        .enumerate()
    {
        let run = format!("final-{index}");
        result(&port, &run, code, Some(600.0));
        boundary(&subscription, "run_started", &run, index as u64 * 2 + 1).await;
        boundary(&subscription, "run_finished", &run, index as u64 * 2 + 2).await;
        assert!(pending(&store, &binding).is_empty());
    }
    *port.head_response.lock().unwrap() = Ok(serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-account-limit-pause-v1/session.head.paused.json"
    )))
    .unwrap());
    subscription.reconcile_activity().await.unwrap();
    assert!(pending(&store, &binding).is_empty());
}

#[tokio::test]
async fn thalamus_account_wait_head_read_recovers_optional_code_and_keeps_reserved_due_time() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let mut head = json!({"history_version":0,"incarnation":"runner-one",
        "last_run_state":{"run_id":"from-head","state":"error","reason":"error"},
        "last_run_error":{"class":"transient","retry_after_secs":600},
    });
    *port.head_response.lock().unwrap() = Ok(head.clone());
    chat_subscription(&rt, &binding, &port)
        .reconcile_activity()
        .await
        .unwrap();
    assert!(
        pending(&store, &binding).is_empty(),
        "class alone is not an account wait"
    );
    head["last_run_error"]["provider_code"] = json!("account_limit_exhausted");
    *port.head_response.lock().unwrap() = Ok(head);
    chat_subscription(&rt, &binding, &port)
        .reconcile_activity()
        .await
        .unwrap();
    let first = pending(&store, &binding);
    assert_eq!(first.len(), 1);
    chat_subscription(&rt, &binding, &port)
        .reconcile_activity()
        .await
        .unwrap();
    assert_eq!(pending(&store, &binding), first);
    assert_eq!(
        first[0].notice.deliver_after_ms,
        Some((first[0].created_at_ms + 600_000) as u64)
    );
}

#[tokio::test]
async fn late_account_wait_code_takes_the_run_back_out_of_the_turn_failure_alert() {
    for prior in [2_u64, 3] {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        let subscription = chat_subscription(&rt, &binding, &port);
        for position in 0..prior {
            let run = format!("failed-{position}");
            result(&port, &run, "permanent_provider_error", None);
            boundary(&subscription, "run_started", &run, 2 * position + 1).await;
            boundary(&subscription, "run_finished", &run, 2 * position + 2).await;
        }
        let notice = || {
            store
                .get_user_notice_by_key(
                    "system",
                    "system",
                    &format!("head-turn-failures:{}", binding.agent_id),
                )
                .unwrap()
        };

        // The head read knows the run ended, but its optional provider code
        // has not arrived yet, so it counts the run as a failed turn. The
        // finished control then reads the complete run result.
        *port.head_response.lock().unwrap() = Ok(json!({
            "history_version":0, "incarnation":"runner-one",
            "last_run_state":{"run_id":"limited","state":"error","reason":"error"},
            "last_run_error":{"class":"transient","retry_after_secs":600},
        }));
        subscription.reconcile_activity().await.unwrap();
        assert!(notice().is_some_and(|row| row.resolved_at.is_none()
            && row.title.ends_with(&format!(
                "its last {} turns ended with an error.",
                prior + 1
            ))));
        result(&port, "limited", "account_limit_exhausted", Some(600.0));
        boundary(&subscription, "run_finished", "limited", 2 * prior + 1).await;
        let items = pending(&store, &binding);
        assert_eq!(
            items.len(),
            1,
            "the final result must schedule the account retry"
        );
        assert_eq!(items[0].source["provider_code"], "account_limit_exhausted");

        let row = notice().unwrap();
        if prior == 2 {
            assert!(
                row.resolved_at.is_some(),
                "only two turns qualify as failures after reading the account-limit result: {:?}",
                row.body
            );
            assert!(row
                .resolution
                .is_some_and(|text| text.contains("waiting for model capacity")));
            // The streak kept its two real failures: the next one is the third.
            result(&port, "failed-after", "permanent_provider_error", None);
            boundary(&subscription, "run_started", "failed-after", 2 * prior + 2).await;
            boundary(&subscription, "run_finished", "failed-after", 2 * prior + 3).await;
            let row = notice().unwrap();
            assert!(row.resolved_at.is_none());
            assert!(
                row.title.ends_with("its last 3 turns ended with an error."),
                "{}",
                row.title
            );
        } else {
            // Three real failures remain, so the alert stays open with the
            // last real error instead of the account wait's missing code.
            assert!(row.resolved_at.is_none());
            assert!(
                row.title.ends_with("its last 3 turns ended with an error."),
                "{}",
                row.title
            );
            let body = row.body.unwrap();
            assert!(body.ends_with("\n\naccount unavailable"), "{body}");
        }
    }
}

#[tokio::test]
async fn thalamus_account_wait_delayed_old_finish_cannot_queue_after_new_start() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    boundary(&subscription, "run_started", "old", 1).await;
    boundary(&subscription, "run_started", "new", 2).await;
    boundary(&subscription, "run_finished", "new", 3).await;
    result(&port, "old", "account_limit_exhausted", Some(600.0));
    boundary(&subscription, "run_finished", "old", 4).await;
    assert!(pending(&store, &binding).is_empty());
    result(&port, "fresh", "account_limit_exhausted", Some(600.0));
    boundary(&subscription, "run_started", "fresh", 5).await;
    boundary(&subscription, "run_finished", "fresh", 6).await;
    assert_eq!(pending(&store, &binding).len(), 1);
}

#[tokio::test]
async fn head_provider_code_broca_reconcile_reserves_and_retires_captured_waits() {
    use crate::broca_head_provider_code_samples::{Case, SAMPLES};

    for sample in SAMPLES {
        let (scratch, store, binding) = fixture_on_runner("broca", "broca");
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        let head: Value = cortexkit_role_llm_runner::wire::read_reply(sample.bytes).unwrap();
        let run = head["last_run_state"]["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        *port.head_response.lock().unwrap() = Ok(head);
        let reading = chat_subscription(&rt, &binding, &port)
            .reconcile_activity()
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", sample.name));
        assert_eq!(reading.busy, Some(false), "{}", sample.name);
        assert_eq!(reading.current_run, None, "{}", sample.name);
        assert_eq!(
            reading.latest_started_run.as_deref(),
            Some(run.as_str()),
            "{}",
            sample.name
        );
        let notices = pending(&store, &binding);
        if sample.after && sample.case == Case::AccountLimit {
            let code = "account_limit_exhausted";
            assert!(
                cortexkit_role_llm_runner::errors::is_account_wait(code),
                "{}",
                sample.name
            );
            let delay = 120_500;
            assert_eq!(notices.len(), 1, "{}", sample.name);
            assert_eq!(
                notices[0].notice.deliver_after_ms,
                Some((notices[0].created_at_ms + delay) as u64),
                "{}",
                sample.name
            );
            let wait = reading.account_wait_continuation.as_ref().unwrap();
            assert_eq!(wait.provider_code, code, "{}", sample.name);
            assert_eq!(wait.run_id, run, "{}", sample.name);
            assert_eq!(wait.account_ref, None, "{}", sample.name);
            assert_eq!(reading.account_wait_ends, 1, "{}", sample.name);

            // Reopening from durable state must not shift a relative delay or post twice.
            let again = chat_subscription(&rt, &binding, &port)
                .reconcile_activity()
                .await
                .unwrap();
            assert_eq!(
                again.account_wait_continuation, reading.account_wait_continuation,
                "{}",
                sample.name
            );
            assert_eq!(again.account_wait_ends, 1, "{}", sample.name);
            assert_eq!(pending(&store, &binding), notices, "{}", sample.name);

            let completed = SAMPLES
                .iter()
                .find(|sample| sample.case == Case::Completed)
                .unwrap();
            *port.head_response.lock().unwrap() = Ok(completed.head());
            let ended = chat_subscription(&rt, &binding, &port)
                .reconcile_activity()
                .await
                .unwrap();
            assert_eq!(ended.account_wait_continuation, None, "{}", sample.name);
            assert_eq!(ended.account_wait_ends, 0, "{}", sample.name);
            assert!(pending(&store, &binding).is_empty(), "{}", sample.name);
        } else {
            assert!(notices.is_empty(), "{}", sample.name);
            assert_eq!(reading.account_wait_continuation, None, "{}", sample.name);
            assert_eq!(reading.account_wait_ends, 0, "{}", sample.name);
        }
    }
}

#[tokio::test]
async fn head_provider_code_billing_permanent_error_is_not_an_account_wait() {
    use crate::broca_head_provider_code_samples::{Case, SAMPLES};

    assert!(!cortexkit_role_llm_runner::errors::is_account_wait(
        "billing_exhausted"
    ));
    for sample in SAMPLES
        .iter()
        .filter(|sample| sample.after && sample.case == Case::Billing)
    {
        let (scratch, store, binding) = fixture_on_runner("broca", "broca");
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        // Only run identity changes: even consecutive permanent billing failures
        // must not enter the transient account-wait backoff.
        for index in 0..6 {
            let mut head = sample.head();
            head["last_run_state"]["run_id"] = json!(format!("billing-{index}"));
            *port.head_response.lock().unwrap() = Ok(head);
            let reading = chat_subscription(&rt, &binding, &port)
                .reconcile_activity()
                .await
                .unwrap();
            let notices = pending(&store, &binding);
            assert!(notices.is_empty(), "{} end {index}", sample.name);
            assert_eq!(reading.account_wait_continuation, None, "{}", sample.name);
            assert_eq!(reading.account_wait_ends, 0, "{}", sample.name);
        }
    }
}

include!("broca_runaway_loop_tests.rs");
