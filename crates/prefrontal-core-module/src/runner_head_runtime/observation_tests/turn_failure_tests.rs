use super::*;
use prefrontal_core_store::user_notice::UserNotice;

#[tokio::test]
async fn not_delivered_step2_head_and_subscribe_count_failed_turns_not_account_waits() {
    use crate::not_delivered_step2_samples::{Sample, SAMPLES};
    for sample in SAMPLES {
        for via_head in [false, true] {
            let (scratch, store, binding) = fixture();
            let rt = runtime(store.clone(), scratch.path());
            let (port, _) = port();
            let subscription = chat_subscription(&rt, &binding, &port);
            for seq in 1..=3 {
                let mut head = Sample::value(sample.head);
                let mut frame = Sample::value(sample.finished);
                let mut result = Sample::value(sample.result);
                // Replay the first capture unchanged. Each synthetic later turn
                // needs a new identity and a later position in the same write-ahead log.
                if seq > 1 {
                    let run = format!("{}-{seq}", result["run_id"].as_str().unwrap());
                    result["run_id"] = json!(run);
                    head["last_run_state"]["run_id"] = json!(run);
                    if let Some(wal_seq) = head["head"]["wal_seq"].as_u64() {
                        head["head"]["wal_seq"] = json!(wal_seq + seq - 1);
                    }
                    frame["run_id"] = json!(run);
                    frame["event"]["run_id"] = json!(run);
                    frame["cursor"]["wal_seq"] = json!(seq + 1);
                    frame["seq"] = json!(seq + 3);
                }
                *port.result_response.lock().unwrap() = Some(result);
                for _ in 0..2 {
                    if via_head {
                        *port.head_response.lock().unwrap() = Ok(head.clone());
                        subscription.reconcile_activity().await.unwrap();
                    } else {
                        subscription
                            .consume(serde_json::from_value(frame.clone()).unwrap())
                            .await
                            .unwrap();
                    }
                }
                assert_eq!(
                    streak(&binding).0,
                    seq as i64,
                    "{} head={via_head}",
                    sample.name
                );
                assert_eq!(notice(&store, &binding).is_some(), seq == 3);
                let reading = subscription.observation.lock().unwrap().latest.clone();
                assert_eq!(reading.busy, Some(false));
                assert!(
                    reading.account_wait_continuation.is_none(),
                    "{}",
                    sample.name
                );
                assert_eq!(reading.account_wait_ends, 0);
                assert!(
                    store
                        .inbox_pending_signals(&prefrontal_core_store::inbox::InboxTarget::Head(
                            binding.agent_id.clone()
                        ))
                        .unwrap()
                        .is_empty(),
                    "{}",
                    sample.name
                );
            }
            let failed = notice(&store, &binding).unwrap();
            assert_eq!(failed.requested_severity, "attention");
            let body = failed.body.unwrap();
            assert!(body.contains("3 turns in a row have failed"), "{body}");
            assert!(body.contains(sample.code), "{body}");
            if !via_head {
                assert!(
                    body.contains(
                        Sample::value(sample.result)["error"]["message"]
                            .as_str()
                            .unwrap()
                    ),
                    "{body}"
                );
                assert_eq!(port.results.lock().unwrap().len(), 3);
            }
        }
    }
}

fn failure(run: &str) -> Value {
    let mut result: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/broca-run-provider-code-v1/terminal-unknown-code.store.after.run.result.json"
    )).unwrap();
    result["run_id"] = json!(run);
    result
}

async fn end(subscription: &RunnerHeadSubscription, port: &ScriptedPort, result: Value, seq: u64) {
    let frame: Value = serde_json::from_slice(&boundary_frames()[5]).unwrap();
    let mut cursor = frame["cursor"].clone();
    cursor["wal_seq"] = json!(seq);
    end_at(subscription, port, result, cursor).await;
}

async fn end_at(
    subscription: &RunnerHeadSubscription,
    port: &ScriptedPort,
    result: Value,
    cursor: Value,
) {
    // The boundary frame supplies the control event; its accompanying result is
    // a separate runner reply.
    let mut frame: Value = serde_json::from_slice(&boundary_frames()[5]).unwrap();
    frame["event"]["run_id"] = result["run_id"].clone();
    frame["event"]["reason"] = result["state"].clone();
    frame["cursor"] = cursor;
    *port.result_response.lock().unwrap() = Some(result);
    subscription
        .consume(serde_json::from_value(frame).unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn thalamus_output_limit_and_tool_loop_close_runner_head_turns() {
    use prefrontal_base::thalamus_output_limit_samples::{answer, RUN_ID, RUN_RESULTS};

    for (code, bytes) in RUN_RESULTS {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        let subscription = chat_subscription(&rt, &binding, &port);
        let result = answer(bytes);
        end(&subscription, &port, result.clone(), 1).await;
        end(&subscription, &port, result, 1).await;
        assert_eq!(streak(&binding).0, 1, "{code}");
        assert_eq!(port.results.lock().unwrap().as_slice(), &[RUN_ID]);
        let reading = subscription.observation.lock().unwrap().latest.clone();
        assert_eq!(reading.busy, Some(false), "{code}");
        assert!(reading.account_wait_continuation.is_none(), "{code}");
    }
}

fn notice(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding) -> Option<UserNotice> {
    store
        .get_user_notice_by_key(
            "system",
            "system",
            &format!("head-turn-failures:{}", binding.agent_id),
        )
        .unwrap()
}

fn streak(binding: &RunnerHeadBinding) -> (i64, Option<i64>) {
    database(binding).query_row(
        "SELECT consecutive_errors,first_failed_at_ms FROM runner_head_turn_failures WHERE agent_id=?1",
        [&binding.agent_id], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap()
}

fn database(binding: &RunnerHeadBinding) -> rusqlite::Connection {
    rusqlite::Connection::open(Path::new(&binding.project_root).join("core.sqlite")).unwrap()
}

#[tokio::test]
async fn not_delivered_step2_subscription_hub_accepts_exact_recorded_error_frames() {
    use crate::not_delivered_step2_samples::{Sample, SAMPLES};
    for sample in SAMPLES {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (port, mut opened) = port();
        let subscription = Arc::new(chat_subscription(&rt, &binding, &port));
        *port.result_response.lock().unwrap() = Some(Sample::value(sample.result));
        rt.core_ctx
            .subscription_hub
            .ensure_task_lifecycle_subscription(&subscription_key(&binding), subscription.clone());
        let (_, sender) = next_open(&mut opened).await;
        let run = Sample::value(sample.result)["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        // The recording contains only the final frame. Seed the preceding
        // controls so the hub can check continuity without rewriting that capture.
        let recorded_seq = Sample::value(sample.finished)["seq"].as_u64().unwrap();
        for seq in 1..recorded_seq {
            send(&sender, seq, seq, "run_started", &run);
        }
        sender.send(sample.finished.to_vec()).unwrap();
        wait_boundary_cursor(&store, &binding, sample.finished).await;
        assert_eq!(streak(&binding).0, 1, "{}", sample.name);
        assert_eq!(port.results.lock().unwrap().as_slice(), &[run]);
        let reading = store.runner_head_observation(&binding.agent_id).unwrap();
        assert_eq!(reading.busy, Some(false));
        assert!(reading.account_wait_continuation.is_none());
        assert_eq!(reading.account_wait_ends, 0);
        rt.core_ctx
            .subscription_hub
            .stop_subscription_and_wait(&subscription_key(&binding))
            .await;
    }
}

#[tokio::test]
async fn runner_length_refusal_counts_failed_head_turns_without_continuation() {
    use crate::llm_runner_consumer::runner_length_refusal_tests::{sample, PROVIDER_MESSAGE};

    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    for seq in 1..=3 {
        let status = crate::llm_runner_consumer::decode_run_status_reply_for_test(sample());
        assert_eq!(
            status.state,
            Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Error)
        );
        // Bind the status capture to three distinct synthetic run.result replies.
        // Only the run identity is added; the terminal error remains unchanged.
        let mut result = sample();
        result["run_id"] = json!(format!("length-refusal-{seq}"));
        end(&subscription, &port, result, seq).await;
        assert_eq!(streak(&binding).0, seq as i64);
        assert_eq!(notice(&store, &binding).is_some(), seq == 3);
        let reading = subscription.observation.lock().unwrap().latest.clone();
        assert_eq!(reading.busy, Some(false));
        assert!(reading.account_wait_continuation.is_none());
        assert_eq!(reading.account_wait_ends, 0);
        assert!(store
            .inbox_pending_signals(&prefrontal_core_store::inbox::InboxTarget::Head(
                binding.agent_id.clone()
            ))
            .unwrap()
            .is_empty());
    }
    let body = notice(&store, &binding).unwrap().body.unwrap();
    assert!(body.contains("3 turns in a row have failed"), "{body}");
    assert!(body.contains("context_overflow"), "{body}");
    assert!(body.contains(PROVIDER_MESSAGE), "{body}");
}

#[tokio::test]
async fn send_not_delivered_v1_05_06_error_result_and_event_count_three_failed_turns() {
    use crate::llm_runner_consumer::send_terminal_0853_tests::send_not_delivered_v1_tests::sample;
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    let captured_run = sample("05")["run_id"].as_str().unwrap().to_owned();
    for seq in 1..=3 {
        let mut result = sample("05");
        let mut frame = sample("06");
        // Keep the first captured turn unchanged; later turns need distinct run
        // identities and stream positions so replay deduplication does not hide them.
        if seq > 1 {
            let run = format!("{captured_run}-{seq}");
            result["run_id"] = json!(run);
            frame["run_id"] = json!(run);
            frame["event"]["run_id"] = json!(run);
            frame["cursor"]["wal_seq"] = json!(seq + 1);
            frame["seq"] = json!(seq + 2);
        }
        let event = serde_json::from_value(frame.clone()).unwrap();
        *port.result_response.lock().unwrap() = Some(result);
        subscription.consume(event).await.unwrap();
        assert_eq!(streak(&binding).0, seq as i64);
        assert_eq!(notice(&store, &binding).is_some(), seq == 3);
        subscription
            .consume(serde_json::from_value(frame).unwrap())
            .await
            .unwrap();
        assert_eq!(streak(&binding).0, seq as i64);
    }
    let failed = notice(&store, &binding).unwrap();
    assert_eq!(failed.requested_severity, "attention");
    let body = failed.body.unwrap();
    assert!(body.contains("3 turns in a row have failed"));
    assert!(body.contains("provider_error: the prompt was never handed to the host"));
    assert_eq!(port.results.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn reader_0854_handover_errors_count_toward_head_failed_turn_notice() {
    for error in crate::llm_runner_consumer::reader_0854_tests::handover_errors() {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        let subscription = chat_subscription(&rt, &binding, &port);
        for seq in 1..=3 {
            end(
                &subscription,
                &port,
                json!({
                    "run_id":format!("handover-{seq}"), "state":"error", "error":error,
                    "usage":{"steps":0,"unreported_steps":0}
                }),
                seq,
            )
            .await;
            assert_eq!(streak(&binding).0, seq as i64);
            assert_eq!(notice(&store, &binding).is_some(), seq == 3);
        }
        let body = notice(&store, &binding).unwrap().body.unwrap();
        assert!(body.contains("provider_error: prompt hand-over failed"));
    }
}

#[tokio::test]
async fn send_terminal_0853_zero_step_handover_errors_still_count_as_failed_turns() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    for seq in 1..=3 {
        // The contract publishes send replies, not a matching run.result capture.
        // This derived zero-step result checks the existing notice policy only.
        let result = json!({
            "run_id":format!("handover-failed-{seq}"), "state":"error",
            "error":{"provider_code":"handover_failed","message":"host did not receive the prompt"},
            "usage":{"steps":0,"unreported_steps":0}
        });
        end(&subscription, &port, result, seq).await;
        assert_eq!(streak(&binding).0, seq as i64);
        assert_eq!(notice(&store, &binding).is_some(), seq == 3);
    }
    let failed = notice(&store, &binding).unwrap();
    assert!(failed
        .body
        .unwrap()
        .contains("3 turns in a row have failed"));
    end(
        &subscription,
        &port,
        json!({"run_id":"redelivered-success","state":"completed"}),
        4,
    )
    .await;
    assert_eq!(streak(&binding), (0, None));
    assert!(notice(&store, &binding).unwrap().resolved_at.is_some());
}

#[tokio::test]
async fn open_transient_1113_queued_head_fails_turn_without_continuation() {
    use crate::broca_open_transient_samples::{value, QUEUED};
    for pair in QUEUED {
        for bytes in [pair.before, pair.after] {
            for via_head in [false, true] {
                let (scratch, store, binding) = fixture_on_runner("broca", "broca");
                let rt = runtime(store.clone(), scratch.path());
                let (port, _) = port();
                let subscription = chat_subscription(&rt, &binding, &port);
                for seq in 1..=3 {
                    let run = format!("queued-{seq}");
                    let result = json!({"run_id":run,"state":"error","error":value(bytes)});
                    for _ in 0..2 {
                        if via_head {
                            *port.head_response.lock().unwrap() = Ok(json!({
                                "history_version":1,"incarnation":"queued-head",
                                "last_run_state":{"run_id":run,"state":"error"},
                                "last_run_error":value(bytes),
                            }));
                            subscription.reconcile_activity().await.unwrap();
                        } else {
                            end(&subscription, &port, result.clone(), seq).await;
                        }
                    }
                    assert_eq!(
                        streak(&binding).0,
                        seq as i64,
                        "{}: one failure per run",
                        pair.name
                    );
                    let reading = subscription.observation.lock().unwrap().latest.clone();
                    assert_eq!(reading.busy, Some(false));
                    assert!(reading.account_wait_continuation.is_none());
                    assert_eq!(reading.account_wait_ends, 0);
                    assert!(store
                        .inbox_pending_signals(&prefrontal_core_store::inbox::InboxTarget::Head(
                            binding.agent_id.clone()
                        ))
                        .unwrap()
                        .is_empty());
                }
                let failed = notice(&store, &binding).expect("three failed turns notify the owner");
                let body = failed.body.unwrap();
                assert!(body.contains(value(bytes)["provider_code"].as_str().unwrap()));
                // HeadMeta carries an error summary, not the run.result message.
                let error = value(bytes);
                let message = if via_head {
                    "unknown"
                } else {
                    error["message"].as_str().unwrap()
                };
                assert!(body.contains(message), "{body}");
            }
        }
    }
}

#[tokio::test]
async fn thalamus_three_failures_update_one_attention_notice_and_completion_resets() {
    let (scratch, store, binding) = fixture();
    database(&binding)
        .execute(
            "UPDATE agent SET name='CEDAR' WHERE agent_id=?1",
            [&binding.agent_id],
        )
        .unwrap();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    for seq in 1..=2 {
        end(&subscription, &port, failure(&format!("failed-{seq}")), seq).await;
        assert!(notice(&store, &binding).is_none());
        assert_eq!(streak(&binding).0, seq as i64);
    }
    let first = streak(&binding).1;
    let since: String = database(&binding).query_row(
        "SELECT strftime('%H:%M',first_failed_at_ms/1000,'unixepoch') FROM runner_head_turn_failures WHERE agent_id=?1",
        [&binding.agent_id], |row| row.get(0),
    ).unwrap();
    end(&subscription, &port, failure("failed-3"), 3).await;
    let third = notice(&store, &binding).expect("third failed turn must file a notice");
    assert_eq!(
        third.subject_agent_id.as_deref(),
        Some(binding.agent_id.as_str())
    );
    assert_eq!(third.requested_severity, "attention");
    assert_eq!(third.delivered_severity, "attention");
    assert_eq!(
        third.title,
        "CEDAR can't answer: its last turns ended in an error"
    );
    assert_eq!(third.body.as_deref(), Some(format!("3 turns in a row have failed since {since} UTC. The last error: provider_error: synthetic codeless provider refusal. Messages to CEDAR wait until a turn succeeds.").as_str()));
    let mut fourth_result = failure("failed-4");
    fourth_result["error"]["message"] = json!("é".repeat(350));
    end(&subscription, &port, fourth_result.clone(), 4).await;
    let fourth = notice(&store, &binding).unwrap();
    assert_eq!(fourth.id, third.id);
    assert_eq!(fourth.update_count, third.update_count + 1);
    assert_eq!(fourth.body.as_deref(), Some(format!("4 turns in a row have failed since {since} UTC. The last error: provider_error: {}…. Messages to CEDAR wait until a turn succeeds.", "é".repeat(299)).as_str()));
    assert_eq!(streak(&binding), (4, first));
    // Replaying both observation paths cannot increment or refresh the notice.
    end(&subscription, &port, fourth_result.clone(), 4).await;
    *port.head_response.lock().unwrap() = Ok(json!({
        "history_version":1,"incarnation":"runner-one",
        "last_run_state":{"run_id":"failed-4","state":"error"},
        "last_run_error":fourth_result["error"],
    }));
    subscription.reconcile_activity().await.unwrap();
    assert_eq!(notice(&store, &binding).unwrap(), fourth);
    assert_eq!(
        store
            .list_user_notices_for_sender("system", "system", 100)
            .unwrap()
            .len(),
        1
    );
    end(
        &subscription,
        &port,
        json!({"run_id":"success","state":"completed"}),
        5,
    )
    .await;
    let resolved = notice(&store, &binding).unwrap();
    assert_eq!(resolved.id, third.id);
    assert!(resolved.resolved_at.is_some());
    assert_eq!(resolved.resolution.as_deref(), Some("CEDAR answers again."));
    assert_eq!(streak(&binding), (0, None));
    end(&subscription, &port, failure("new-streak"), 6).await;
    assert_eq!(streak(&binding).0, 1);
    assert_eq!(notice(&store, &binding).unwrap(), resolved);
}

/// A head stuck at its context ceiling fails every turn the same way until its
/// context is cut. Each `context_ceiling` end counts, and the notice names the
/// measured sizes.
#[tokio::test]
async fn context_ceiling_turns_count_as_failures_and_name_the_sizes() {
    let (scratch, store, binding) = fixture_on_runner("broca", "broca");
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    for seq in 1..=3 {
        end(
            &subscription,
            &port,
            json!({"run_id":format!("ceiling-{seq}"),"state":"context_ceiling",
                "context_ceiling":{"window":872000,"size":878475,"cause":"over_window"}}),
            seq,
        )
        .await;
        assert_eq!(streak(&binding).0, seq as i64);
    }
    let body = notice(&store, &binding)
        .expect("three ceiling ends notify the owner")
        .body
        .unwrap();
    assert!(
        body.contains("The last error: context_ceiling: the next request was about 878475 tokens, over the 872000-token window (over_window)."),
        "{body}"
    );
    end(
        &subscription,
        &port,
        json!({"run_id":"after-cut","state":"completed"}),
        4,
    )
    .await;
    assert_eq!(streak(&binding), (0, None));
}

#[tokio::test]
async fn runner_head_account_wait_and_auth_pause_neither_count_nor_reset_failures() {
    for via_head in [false, true] {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        let subscription = chat_subscription(&rt, &binding, &port);
        for seq in 1..=4 {
            if seq <= 3 {
                end(&subscription, &port, failure(&format!("failed-{seq}")), seq).await;
            }
            let before = streak(&binding);
            let previous = notice(&store, &binding);
            let wait_result: Value = serde_json::from_str(include_str!(
                "../../../../../test-vectors/broca-run-awaits-v1/terminal-account.after.run.result.json"
            )).unwrap();
            if via_head {
                *port.head_response.lock().unwrap() = Ok(serde_json::from_str(include_str!(
                    "../../../../../test-vectors/broca-run-awaits-v1/terminal-account.after.session.head.json"
                )).unwrap());
                subscription.reconcile_activity().await.unwrap();
            } else {
                end(&subscription, &port, wait_result, 10 + seq).await;
            }
            assert_eq!(streak(&binding), before);
            if via_head {
                *port.head_response.lock().unwrap() = Ok(serde_json::from_str(include_str!(
                    "../../../../../test-vectors/broca-run-provider-code-v1/auth-required-codeless.store.after.session.head.json"
                )).unwrap());
                subscription.reconcile_activity().await.unwrap();
            } else {
                subscription.consume(serde_json::from_str(include_str!(
                    "../../../../../test-vectors/broca-run-provider-code-v1/auth-required-codeless.store.after.subscribe.paused.json"
                )).unwrap()).await.unwrap();
            }
            assert_eq!(streak(&binding), before);
            assert_eq!(notice(&store, &binding), previous);
        }
    }
}

#[tokio::test]
async fn head_reconcile_does_not_count_older_failures_after_newer_success() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    *port.head_response.lock().unwrap() = Ok(json!({
        "history_version": 1,
        "incarnation": "runner-one",
        "last_run_state": {"run_id": "latest-success", "state": "completed"},
    }));

    // On a fresh attach, session.head can already see the last success while
    // the older finishes and that success are still queued on the subscription.
    subscription.reconcile_activity().await.unwrap();
    assert_eq!(streak(&binding), (0, None));
    let mut account_wait = failure("older-account-wait");
    account_wait["error"]["provider_code"] = json!("account_limit_exhausted");
    end(&subscription, &port, account_wait, 0).await;
    for seq in 1..=3 {
        end(&subscription, &port, failure(&format!("older-{seq}")), seq).await;
    }
    for _ in 0..2 {
        end(
            &subscription,
            &port,
            json!({"run_id": "latest-success", "state": "completed"}),
            4,
        )
        .await;
    }

    assert_eq!(
        (
            streak(&binding).0,
            notice(&store, &binding).is_some_and(|n| n.resolved_at.is_none())
        ),
        (0, false),
        "a successful latest turn must leave no active failure streak after replay"
    );
    assert_eq!(
        *port.results.lock().unwrap(),
        [
            "older-account-wait",
            "older-1",
            "older-2",
            "older-3",
            "latest-success"
        ]
    );
    assert_eq!(
        port.operations
            .lock()
            .unwrap()
            .iter()
            .filter(|op| **op == "head")
            .count(),
        4
    );

    // A genuinely newer failure can establish its terminal identity by head read.
    let new_failure = failure("next-failure");
    *port.head_response.lock().unwrap() = Ok(json!({
        "history_version": 1,
        "incarnation": "runner-one",
        "last_run_state": {"run_id": "next-failure", "state": "error"},
        "last_run_error": new_failure["error"],
    }));
    end(&subscription, &port, new_failure, 5).await;
    assert_eq!(streak(&binding).0, 1);
}

#[tokio::test]
async fn terminal_wal_frontier_survives_reopen_and_needs_no_extra_head_reads() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    *port.head_response.lock().unwrap() = Ok(json!({
        "history_version": 1,
        "incarnation": "runner-one",
        "head": {"wal_seq": 4, "sub_index": 1},
        "last_run_state": {"run_id": "latest-success", "state": "completed"},
    }));
    subscription.reconcile_activity().await.unwrap();
    assert_eq!(streak(&binding), (0, None));
    drop(subscription);

    let subscription = chat_subscription(&rt, &binding, &port);
    *port.head_response.lock().unwrap() = Err("the WAL frontier needs no head read".into());
    let cursor = |wal_seq, sub_index| json!({"incarnation":"runner-one", "wal_seq":wal_seq, "sub_index":sub_index});
    for (run, position) in [
        ("older-one", cursor(2, 0)),
        ("latest-success", cursor(3, 0)),
    ] {
        subscription
            .consume(
                serde_json::from_value(json!({
                    "kind": "control", "cursor": position,
                    "event": {"type": "run_started", "run_id": run}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
    }
    end_at(&subscription, &port, failure("older-one"), cursor(3, 0)).await;
    end_at(&subscription, &port, failure("older-two"), cursor(4, 0)).await;
    end_at(&subscription, &port, failure("older-equal"), cursor(4, 1)).await;
    end_at(
        &subscription,
        &port,
        json!({"run_id":"latest-success","state":"completed"}),
        cursor(4, 1),
    )
    .await;
    assert_eq!(streak(&binding), (0, None));
    assert!(notice(&store, &binding).is_none());
    assert_eq!(*port.results.lock().unwrap(), ["latest-success"]);
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(reading.busy, Some(false));
    assert!(reading.current_run.is_none());

    end_at(&subscription, &port, failure("next-failure"), cursor(4, 2)).await;
    assert_eq!(streak(&binding).0, 1);
    assert_eq!(
        port.operations
            .lock()
            .unwrap()
            .iter()
            .filter(|op| **op == "head")
            .count(),
        1
    );
}

#[tokio::test]
async fn runner_head_failure_streak_and_head_replay_survive_core_restart() {
    let (scratch, mut store, binding) = fixture();
    let mut rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let mut subscription = chat_subscription(&rt, &binding, &port);
    let mut head: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/broca-run-provider-code-v1/terminal-unknown-code.store.after.session.head.json"
    )).unwrap();
    head["last_run_state"]["run_id"] = json!("failed-1");
    *port.head_response.lock().unwrap() = Ok(head);
    subscription.reconcile_activity().await.unwrap();
    assert_eq!(streak(&binding).0, 1);
    let first = streak(&binding).1;
    assert!(notice(&store, &binding).is_none());
    subscription.flush_observation(true).unwrap();
    drop(subscription);
    drop(rt);
    drop(store);
    store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "runner-head-observation",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    rt = runtime(store.clone(), scratch.path());
    subscription = chat_subscription(&rt, &binding, &port);
    subscription.reconcile_activity().await.unwrap();
    end(&subscription, &port, failure("failed-1"), 1).await;
    assert_eq!(
        streak(&binding),
        (1, first),
        "replayed head and stream ends count only once"
    );
    end(&subscription, &port, failure("failed-2"), 2).await;
    assert!(notice(&store, &binding).is_none());
    end(&subscription, &port, failure("failed-3"), 3).await;
    assert_eq!(streak(&binding), (3, first));
    assert!(notice(&store, &binding)
        .unwrap()
        .body
        .unwrap()
        .starts_with("3 turns in a row"));
}

/// A queued admission refused for capacity is a wait, not a failed turn.
#[tokio::test]
async fn concurrency_full_run_errors_are_waits_not_failed_turns() {
    assert!(cortexkit_role_llm_runner::errors::is_wait(
        "concurrency_full"
    ));
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    for seq in 1..=3 {
        let mut capacity = failure(&format!("capacity-{seq}"));
        capacity["error"]["provider_code"] = json!("concurrency_full");
        capacity["error"]["class"] = json!("transient");
        capacity["error"]["resets_at_ms"] = json!(4_102_444_800_000_i64);
        end(&subscription, &port, capacity, seq).await;
    }
    let counted: i64 = database(&binding)
        .query_row(
            "SELECT COALESCE((SELECT consecutive_errors FROM runner_head_turn_failures WHERE agent_id=?1),0)",
            [&binding.agent_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        (
            counted,
            notice(&store, &binding).is_some_and(|n| n.resolved_at.is_none())
        ),
        (0, false),
        "routing-capacity waits must not count as failed turns or raise the alert"
    );
}

#[tokio::test]
async fn late_capacity_wait_code_withdraws_previously_counted_head_error() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    for seq in 1..=2 {
        end(&subscription, &port, failure(&format!("failed-{seq}")), seq).await;
    }
    *port.head_response.lock().unwrap() = Ok(json!({
        "history_version":0, "incarnation":"runner-one",
        "last_run_state":{"run_id":"capacity","state":"error","reason":"error"},
        "last_run_error":{"class":"transient"},
    }));
    subscription.reconcile_activity().await.unwrap();
    assert_eq!(streak(&binding).0, 3);
    assert!(notice(&store, &binding).unwrap().resolved_at.is_none());

    let mut capacity = failure("capacity");
    capacity["error"]["provider_code"] = json!("concurrency_full");
    capacity["error"]["resets_at_ms"] = json!(4_102_444_800_000_i64);
    end(&subscription, &port, capacity, 3).await;
    assert_eq!(streak(&binding).0, 2);
    assert!(notice(&store, &binding).unwrap().resolved_at.is_some());
}
