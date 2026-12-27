use super::*;

pub mod account_waits;
pub mod host_retry_waits;

#[cfg(test)]
#[test]
fn session_hold_recordings_keep_the_same_send_waiting_until_wake() {
    use cortexkit_role_llm_runner::{ops, read::HeadMeta, session_hold::SessionHoldReply};
    macro_rules! sample {
        ($file:literal) => {
            include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/thalamus-session-hold-v1/",
                $file
            ))
        };
    }
    let read_send = |method, body: &[u8]| {
        let frame = [b"{\"result\":".as_slice(), body, b"}"].concat();
        decode_send_reply_envelope(method, &frame).unwrap()
    };
    let accepted = read_send(ops::SESSION_SEND, sample!("send.reply.json"));
    let waiting = read_send(ops::SESSION_SEND_STATUS, sample!("send-status.reply.json"));
    let started = read_send(
        ops::SESSION_SEND_STATUS,
        sample!("send-status-after.reply.json"),
    );
    assert!(accepted.response.queued());
    assert_eq!(accepted.unreceipted_run_id, waiting.unreceipted_run_id);
    assert!(waiting.response.updates_runner_owned_send());
    let wait = waiting.response.runner_wait().unwrap();
    assert!(wait.is_sleep());
    assert!(wait.monotonic_deadline().is_none());
    assert_eq!(
        started.response.run_id(),
        waiting.unreceipted_run_id.as_deref()
    );
    assert!(!started.response.queued());

    let status = decode_run_status_reply_for_test(
        serde_json::from_slice(sample!("run-status.reply.json")).unwrap(),
    );
    assert!(status.is_sleep_wait());
    assert!(status.runner_wait_at(2_000_000));
    assert!(matches!(
        map_status_snapshot(&status, true),
        CanonicalStatus::Waiting {
            on: WaitingOn::Paused
        }
    ));

    let before: HeadMeta = serde_json::from_slice(sample!("head.reply.json")).unwrap();
    let after: HeadMeta = serde_json::from_slice(sample!("head-after.reply.json")).unwrap();
    assert_eq!(before.last_run_state.unwrap().state, "completed");
    assert_eq!(
        Some(after.last_run_state.unwrap().run_id.as_str()),
        started.response.run_id()
    );
    let on: SessionHoldReply = serde_json::from_slice(sample!("hold-on.reply.json")).unwrap();
    let stale: SessionHoldReply =
        serde_json::from_slice(sample!("hold-again-with-an-older-rev.reply.json")).unwrap();
    let off: SessionHoldReply = serde_json::from_slice(sample!("hold-off.reply.json")).unwrap();
    assert!(on.state.on && stale.state.on && !off.state.on);
    assert_eq!(on.state.rev, stale.state.rev);
    assert!(off.state.rev > stale.state.rev);
    for (body, code) in [
        (
            sample!("not-the-owner.refusal.json").as_slice(),
            "not_session_owner",
        ),
        (
            sample!("unknown-chat.refusal.json").as_slice(),
            "session_not_found",
        ),
    ] {
        let refusal: subc_protocol::ErrorBody = serde_json::from_slice(body).unwrap();
        assert_eq!(refusal.code, code);
    }
}

#[cfg(test)]
#[test]
fn stall_terminal_states_match_base_run_end_states() {
    use LlmRunnerLineageRunState::*;

    let mut consumer_states: Vec<_> = [
        Idle,
        Active,
        Paused,
        Interrupted,
        Completed,
        MaxSteps,
        BudgetExhausted,
        ContextCeiling,
        Cancelled,
        Error,
        TransformUnavailable,
        Unknown,
        Unrecognized,
    ]
    .into_iter()
    .filter(|&state| run_state_has_ended(Some(state)))
    .map(|state| {
        serde_json::to_value(state)
            .unwrap()
            .as_str()
            .unwrap()
            .to_owned()
    })
    .collect();
    consumer_states.sort_unstable();
    let mut store_states = prefrontal_core_store::owned_execution_stall::TERMINAL_RUN_STATES
        .iter()
        .map(|&state| state.to_owned())
        .collect::<Vec<_>>();
    store_states.sort_unstable();
    assert_eq!(store_states, consumer_states);
}

pub fn cases() -> Vec<Value> {
    let fixture: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/llm-runner-run-awaits-v1/run-awaits.json"
    )))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap().clone();
    assert_eq!(cases.len(), 11);
    for case in &cases {
        assert_eq!(case["status"]["awaits"], case["head"]["awaits"]);
        assert_eq!(case["status"]["awaits"], case["subscribe"]["awaits"]);
    }
    assert!(cases
        .iter()
        .any(|case| case["name"] == "unknown_party_action"));
    cases
}

pub fn without_awaits(body: &Value) -> Value {
    let mut body = body.clone();
    body.as_object_mut().unwrap().remove("awaits");
    body
}

pub fn head_body(run: &Value) -> Value {
    // The published head samples are run summaries, not complete session.head replies.
    json!({"history_version":0,"incarnation":"awaits-reader","last_run_state":run})
}

pub fn terminal(case: &Value) -> bool {
    matches!(
        case["status"]["state"].as_str(),
        Some("error" | "completed")
    )
}

#[cfg(test)]
#[test]
fn run_awaits_status_preserves_other_decisions_and_keeps_runner_waits_live() {
    const NOW: i64 = 1_790_000_000_000;
    for case in cases() {
        let name = case["name"].as_str().unwrap();
        for advertised in [false, true] {
            let with =
                decode_run_status_with_held_calls_for_test(case["status"].clone(), advertised);
            let without = decode_run_status_with_held_calls_for_test(
                without_awaits(&case["status"]),
                advertised,
            );
            assert_eq!(
                with.awaits.is_some(),
                case["status"].get("awaits").is_some(),
                "{name}"
            );
            assert_eq!(
                LlmRunnerStatusSnapshot {
                    awaits: None,
                    ..with.clone()
                },
                without,
                "{name}, held_calls advertised={advertised}"
            );
            assert_eq!(run_state_has_ended(with.state), terminal(&case), "{name}");
            assert!(
                with.held_calls.is_empty(),
                "{name}: awaits is not held_calls"
            );
            for elapsed in [0, 30_001, 60_000, 629_999, 630_000] {
                let now = NOW + elapsed;
                let runner_owned_pause =
                    matches!(name, "account_limit" | "account_limit_floor_passed");
                let account_wait = runner_owned_pause && elapsed < 630_000;
                let legacy_runner_wait = account_wait || (name == "host_retry" && elapsed < 60_000);
                let runner_wait = name == "held_tool" || legacy_runner_wait;
                assert_eq!(
                    with.account_limit_wait_at(now),
                    account_wait,
                    "{name} at {elapsed}"
                );
                assert_eq!(with.runner_wait_at(now), runner_wait, "{name} at {elapsed}");
                assert_eq!(
                    without.runner_wait_at(now),
                    legacy_runner_wait,
                    "{name} at {elapsed}"
                );
                let hold = if account_wait {
                    let next = if name == "account_limit" && elapsed < 30_000 {
                        Some(NOW + 30_000)
                    } else {
                        Some(NOW + 630_000)
                    };
                    (true, next)
                } else {
                    without.orphan_live_run_hold(now)
                };
                assert_eq!(with.orphan_live_run_hold(now), hold, "{name} at {elapsed}");
            }
            for our_initiated in [false, true] {
                let before = map_status_snapshot(&without, our_initiated);
                let after = map_status_snapshot(&with, our_initiated);
                if name == "held_tool" {
                    assert_eq!(before, CanonicalStatus::Active);
                    assert_eq!(
                        after,
                        CanonicalStatus::Waiting {
                            on: WaitingOn::Paused
                        }
                    );
                } else {
                    assert_eq!(before, after, "{name}");
                }
            }
            let quota = with
                .error
                .as_ref()
                .and_then(|error| broca_quota_exhaustion(error, NOW));
            assert_eq!(
                quota,
                without
                    .error
                    .as_ref()
                    .and_then(|error| broca_quota_exhaustion(error, NOW)),
                "{name}"
            );
            assert_eq!(
                quota.is_some(),
                matches!(
                    name,
                    "terminal_account_wait" | "terminal_account_wait_five_hour"
                ),
                "{name}"
            );
            if name == "terminal_account_wait_five_hour" {
                assert_eq!(with.error.as_ref().unwrap()["limit_window"], "five_hour");
            }
        }
    }
}

#[cfg(test)]
#[test]
fn run_awaits_head_preserves_consumer_and_terminal_readers() {
    use crate::entorhinal_sessions::{broca_head_finished, session_released};

    for case in cases() {
        let name = case["name"].as_str().unwrap();
        let mut heads = Vec::new();
        for run in [case["head"].clone(), without_awaits(&case["head"])] {
            let body = head_body(&run);
            let bytes = serde_json::to_vec(&json!({"result":body})).unwrap();
            let decoded = decode_head_reply(parse_envelope("session.head", &bytes).unwrap())
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(decoded, body, "{name}: raw head remains intact");
            let typed: cortexkit_role_llm_runner::read::HeadMeta =
                serde_json::from_value(decoded.clone()).unwrap();
            let last_run = typed.last_run_state.as_ref().unwrap();
            assert_eq!(
                last_run.run_id,
                case["head"]["run_id"].as_str().unwrap(),
                "{name}"
            );
            assert_eq!(
                last_run.state,
                case["head"]["state"].as_str().unwrap(),
                "{name}"
            );
            heads.push(decoded);
        }
        let end = |head: &Value| broca_head_finished(head).map_err(|error| error.code);
        assert_eq!(end(&heads[0]), end(&heads[1]), "{name}");
        assert_eq!(end(&heads[0]).is_ok(), terminal(&case), "{name}");
        assert_eq!(
            session_released(&heads[0]),
            session_released(&heads[1]),
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn run_awaits_subscribe_preserves_worker_observations_and_outcomes() {
    for case in cases() {
        let name = case["name"].as_str().unwrap();
        // Broca's worker stream uses write-ahead log (WAL) cursors and a nested unit.
        // Keep every published run-state member intact in that transport envelope.
        let cursor = json!({"wal_seq":case["subscribe"]["cursor"]["seq"],"sub_index":0});
        for our_initiated in [false, true] {
            let mut flat = case["subscribe"].clone();
            flat["cursor"] = cursor.clone();
            let parse = |frame: &Value| {
                parse_subscription_event(
                    "awaits-reader",
                    &serde_json::to_vec(frame).unwrap(),
                    our_initiated,
                )
                .unwrap_or_else(|error| panic!("{name}: {error}"))
            };
            let flat_decoded = parse(&flat);
            assert_eq!(
                flat_decoded,
                parse(&without_awaits(&flat)),
                "{name}: flat control"
            );
            assert!(flat_decoded.cursor.is_some(), "{name}");
            assert!(
                flat_decoded.run_observation.is_none(),
                "{name}: flat metadata is not a WAL unit"
            );

            let frame = |unit: Value| json!({"kind":"control","cursor":cursor,"state":unit["state"],"unit":unit});
            let with = parse(&frame(case["subscribe"].clone()));
            let without = parse(&frame(without_awaits(&case["subscribe"])));
            assert_eq!(with, without, "{name}: WAL unit");
            let state: LlmRunnerLineageRunState =
                serde_json::from_value(case["status"]["state"].clone()).unwrap();
            assert_eq!(
                with.run_observation,
                Some(map_llm_runner_lineage(state)),
                "{name}"
            );
            let paused = case["status"]["state"] == "paused";
            assert_eq!(with.run_outcome.is_some(), paused, "{name}");
            if let Some(outcome) = &with.run_outcome {
                assert_eq!(outcome.state, LlmRunnerLineageRunState::Paused, "{name}");
                assert_eq!(
                    outcome.run_id.as_deref(),
                    case["head"]["run_id"].as_str(),
                    "{name}"
                );
                let expected = if name == "auth_required" {
                    LlmRunnerPauseReason::AuthRequired
                } else {
                    LlmRunnerPauseReason::AccountLimit
                };
                assert_eq!(outcome.pause_reason, Some(expected), "{name}");
            }
            assert_eq!(
                with.status_changed,
                matches!(name, "account_limit" | "account_limit_floor_passed"),
                "{name}"
            );
        }
    }
}

#[cfg(test)]
#[test]
fn broca_run_awaits_status_pairs_keep_runner_waits_live_and_preserve_end_decisions() {
    use crate::broca_run_awaits_samples as samples;

    for scenario in samples::SCENARIOS {
        let bodies = samples::pair(scenario, "run.status");
        for advertised in [false, true] {
            let snapshots = bodies
                .clone()
                .map(|body| decode_run_status_with_held_calls_for_test(body, advertised));
            for snapshot in &snapshots {
                assert_eq!(
                    run_state_has_ended(snapshot.state),
                    samples::terminal(scenario),
                    "{scenario}"
                );
                assert_eq!(
                    snapshot.held_calls.is_empty(),
                    !advertised || *scenario != "held",
                    "{scenario}"
                );
            }
            let new_active_wait = *scenario == "retry" || (*scenario == "held" && !advertised);
            for our_initiated in [false, true] {
                let [before, after] = snapshots
                    .each_ref()
                    .map(|snapshot| map_status_snapshot(snapshot, our_initiated));
                if *scenario == "restart" {
                    assert_eq!(
                        before,
                        CanonicalStatus::Waiting {
                            on: WaitingOn::Restart
                        }
                    );
                    assert_eq!(
                        after,
                        CanonicalStatus::Waiting {
                            on: WaitingOn::Paused
                        }
                    );
                } else if new_active_wait {
                    assert_eq!(before, CanonicalStatus::Active, "{scenario}");
                    assert_eq!(
                        after,
                        CanonicalStatus::Waiting {
                            on: WaitingOn::Paused
                        },
                        "{scenario}"
                    );
                } else {
                    assert_eq!(before, after, "{scenario}");
                }
            }
            for elapsed in [0, 30_001, 60_000, 599_999, 600_000, 630_000, 86_400_000] {
                let decisions: Vec<_> = snapshots
                    .iter()
                    .zip(&bodies)
                    .map(|(snapshot, body)| {
                        // Capture clocks differ between stores; compare at the same distance from each resume floor.
                        let now = body["resume_not_before_ms"]
                            .as_i64()
                            .unwrap_or(1_794_529_000_000)
                            + elapsed;
                        let (hold, retry) = snapshot.orphan_live_run_hold(now);
                        (
                            snapshot.account_limit_wait_at(now),
                            snapshot.runner_wait_at(now),
                            (hold, retry.map(|at| at - now)),
                        )
                    })
                    .collect();
                match *scenario {
                    "restart" => {
                        assert_eq!(decisions[0], (false, false, (false, None)));
                        assert_eq!(decisions[1], (false, true, (true, None)));
                    }
                    "account-limit" => {
                        let remaining = 600_000 - elapsed;
                        let expected = if remaining > 0 {
                            (true, true, (true, Some(remaining)))
                        } else {
                            (false, false, (false, None))
                        };
                        assert_eq!(decisions, [expected; 2], "{scenario} at {elapsed}");
                    }
                    _ if new_active_wait => {
                        assert_eq!(
                            decisions[0],
                            (false, false, (true, Some(1_000))),
                            "{scenario}"
                        );
                        assert_eq!(
                            decisions[1],
                            (false, true, (true, Some(1_000))),
                            "{scenario}"
                        );
                    }
                    _ => assert_eq!(
                        decisions[0], decisions[1],
                        "{scenario} at {elapsed}, advertised={advertised}"
                    ),
                }
                if *scenario == "held" && advertised {
                    assert!(
                        decisions[0].1,
                        "held call must remain an indefinite runner wait at {elapsed}"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
#[test]
fn broca_run_awaits_head_pairs_preserve_terminal_and_release_decisions() {
    use crate::broca_run_awaits_samples as samples;
    use crate::entorhinal_sessions::{broca_head_finished, session_released};

    for scenario in samples::SCENARIOS {
        let heads = samples::pair(scenario, "session.head").map(|body| {
            let bytes = serde_json::to_vec(&json!({"result":body})).unwrap();
            let decoded =
                decode_head_reply(parse_envelope("session.head", &bytes).unwrap()).unwrap();
            let typed: cortexkit_role_llm_runner::read::HeadMeta =
                serde_json::from_value(decoded.clone()).unwrap();
            assert_eq!(typed.last_run_state.as_ref().unwrap().run_id, "r1");
            decoded
        });
        let end = |head: &Value| broca_head_finished(head).map_err(|error| error.code);
        assert_eq!(end(&heads[0]), end(&heads[1]), "{scenario}");
        assert_eq!(
            end(&heads[0]).is_ok(),
            samples::terminal(scenario),
            "{scenario}"
        );
        assert_eq!(
            session_released(&heads[0]),
            session_released(&heads[1]),
            "{scenario}"
        );
    }
}

#[cfg(test)]
#[test]
fn broca_run_awaits_result_pairs_preserve_errors_and_lifecycle_decisions() {
    use crate::broca_run_awaits_samples as samples;

    for scenario in samples::SCENARIOS {
        let mut results = samples::pair(scenario, "run.result").map(|body| {
            let bytes = serde_json::to_vec(&json!({"result":body})).unwrap();
            let answer: Value = parse_envelope(OP_RUN_RESULT, &bytes).unwrap();
            let result: LlmRunnerRunResult = serde_json::from_value(answer.clone()).unwrap();
            assert_eq!(result.error.as_ref(), answer.get("error"), "{scenario}");
            assert_eq!(result.run_id, "r1", "{scenario}");
            assert!(result.final_message.is_none(), "{scenario}");
            assert_eq!(
                run_state_has_ended(Some(result.state)),
                samples::terminal(scenario),
                "{scenario}"
            );
            result
        });
        for (result, status) in results
            .iter_mut()
            .zip(samples::pair(scenario, "run.status"))
        {
            if let Some(error) = &mut result.error {
                if let Some(reset) = error.get_mut("resets_at_ms") {
                    assert_eq!(*reset, status["resume_not_before_ms"], "{scenario}");
                    // Each store's capture uses its own clock for the same resume floor.
                    *reset = json!(0);
                }
            }
        }
        assert_eq!(results[0], results[1], "{scenario}");
        let quotas = results
            .iter()
            .map(|result| {
                result
                    .error
                    .as_ref()
                    .and_then(|error| broca_quota_exhaustion(error, 1_794_529_000_000))
            })
            .collect::<Vec<_>>();
        assert_eq!(quotas[0], quotas[1], "{scenario}");
        assert_eq!(
            quotas[0].is_some(),
            matches!(*scenario, "account-limit" | "terminal-account"),
            "{scenario}"
        );
    }
}

#[cfg(test)]
#[test]
fn broca_run_awaits_subscribe_decodes_every_control_and_display_body() {
    use crate::broca_run_awaits_samples as samples;

    for name in samples::json_names()
        .into_iter()
        .filter(|name| name.contains("subscribe"))
    {
        let body = samples::body(&name);
        for our_initiated in [false, true] {
            let decoded =
                parse_subscription_event("awaits-reader", &samples::bytes(&name), our_initiated)
                    .unwrap_or_else(|error| panic!("{name}: {error}"));
            if body["kind"] == "display" {
                assert!(
                    decoded.cursor.is_none(),
                    "{name}: display cannot acknowledge a durable control"
                );
                assert!(decoded.run_observation.is_none(), "{name}");
                assert!(decoded.run_outcome.is_none(), "{name}");
                assert!(!decoded.status_changed, "{name}");
            } else {
                assert!(decoded.cursor.is_some(), "{name}");
            }
            if name.ends_with("subscribe.status.json") {
                assert_eq!(
                    decoded.run_observation,
                    Some(HarnessRunObservation::Active),
                    "{name}"
                );
                assert!(
                    decoded.run_outcome.is_none(),
                    "{name}: held status is not a pause or end"
                );
                assert!(
                    decoded.status_changed,
                    "{name}: status controls request a fresh held-call read"
                );
            }
            if name.contains(".after.") {
                let before = name.replace(".after.", ".before.");
                if !samples::json_names().contains(&before) {
                    continue;
                }
                let previous = parse_subscription_event(
                    "awaits-reader",
                    &samples::bytes(&before),
                    our_initiated,
                )
                .unwrap();
                assert_eq!(decoded.run_observation, previous.run_observation, "{name}");
                assert_eq!(decoded.status_changed, previous.status_changed, "{name}");
                assert_eq!(
                    decoded.run_outcome.as_ref().map(|outcome| (
                        outcome.state,
                        &outcome.pause_reason,
                        &outcome.run_id
                    )),
                    previous.run_outcome.as_ref().map(|outcome| (
                        outcome.state,
                        &outcome.pause_reason,
                        &outcome.run_id
                    )),
                    "{name}"
                );
            }
        }
    }
}

#[cfg(test)]
#[test]
fn broca_run_awaits_extra_email_and_past_floor_replies_keep_their_wait_parties() {
    use crate::broca_run_awaits_samples as samples;

    for (name, reference) in [
        ("auth-default-email.after", "auth-required.after"),
        ("retry.past-floor", "retry.after"),
    ] {
        let body = samples::body(&format!("{name}.run.status.json"));
        let reference = samples::body(&format!("{reference}.run.status.json"));
        let snapshot = decode_run_status_with_held_calls_for_test(body.clone(), true);
        let baseline = decode_run_status_with_held_calls_for_test(reference, true);
        assert_eq!(
            map_status_snapshot(&snapshot, false),
            map_status_snapshot(&baseline, false),
            "{name}"
        );
        assert_eq!(
            snapshot.runner_wait_at(i64::MAX),
            name == "retry.past-floor",
            "{name}"
        );
        let head = samples::body(&format!("{name}.session.head.json"));
        let decoded = decode_head_reply(head.clone()).unwrap();
        assert_eq!(decoded, head, "{name}");
        assert!(
            crate::entorhinal_sessions::broca_head_finished(&head).is_err(),
            "{name}"
        );
        if name.starts_with("auth-") {
            let result = samples::body(&format!("{name}.run.result.json"));
            let bytes = serde_json::to_vec(&json!({"result":result})).unwrap();
            let result: LlmRunnerRunResult = parse_envelope(OP_RUN_RESULT, &bytes).unwrap();
            assert_eq!(result.state, LlmRunnerLineageRunState::Paused);
            assert_eq!(result.reason.as_deref(), Some("auth_required"));
        } else {
            assert!(
                body["awaits"].get("next_ms").is_none(),
                "{name}: no invented future retry floor"
            );
        }
    }
}

#[cfg(test)]
#[test]
fn thalamus_capacity_pause_next_check_is_a_hint_and_only_runner_owns_the_wait() {
    const SINCE: i64 = 1_795_342_184_183;
    const NEXT: i64 = 1_795_342_190_183;
    let bytes = include_bytes!(
        "../../../../test-vectors/thalamus-routing-capacity-v1/run.status.paused.json"
    );
    let mut body: Value = serde_json::from_slice(bytes).unwrap();
    let timed = decode_run_status_reply_for_test(body.clone());
    assert!(timed.runner_wait_at(SINCE));
    assert_eq!(timed.orphan_live_run_hold(SINCE), (true, Some(NEXT)));
    assert!(timed.runner_wait_at(NEXT));
    assert_eq!(timed.orphan_live_run_hold(NEXT), (true, None));

    body["awaits"].as_object_mut().unwrap().remove("next_ms");
    let untimed = decode_run_status_reply_for_test(body.clone());
    assert_eq!(untimed.awaits.as_ref().unwrap().next_ms, None);
    assert!(untimed.runner_wait_at(NEXT + 900_000));
    assert_eq!(untimed.orphan_live_run_hold(NEXT + 900_000), (true, None));

    body["awaits"]["next_ms"] = json!(NEXT);
    for party in ["person", "caller", "future_party"] {
        body["awaits"]["party"] = json!(party);
        let other = decode_run_status_reply_for_test(body.clone());
        let legacy = decode_run_status_reply_for_test(without_awaits(&body));
        assert_eq!(other.awaits.as_ref().unwrap().party, party);
        assert!(!other.runner_wait_at(SINCE), "{party}");
        assert_eq!(other.orphan_live_run_hold(SINCE), (false, None), "{party}");
        assert_eq!(
            map_status_snapshot(&other, false),
            map_status_snapshot(&legacy, false),
            "{party}"
        );
    }
}

#[cfg(test)]
#[test]
fn run_awaits_deadline_is_exclusive_and_independent_of_held_calls() {
    let mut body = json!({
        "state":"paused", "reason":"future_wait",
        "awaits":{"party":"runner", "reason":"future_wait", "since_ms":1000, "deadline_ms":2000},
    });
    let snapshot = decode_run_status_reply_for_test(body.clone());
    assert_eq!(snapshot.awaits.as_ref().unwrap().deadline_ms, Some(2000));
    assert_eq!(snapshot.orphan_live_run_hold(1999), (true, Some(2000)));
    assert!(snapshot.runner_wait_at(1999));
    assert!(!snapshot.runner_wait_at(2000));
    assert_eq!(snapshot.orphan_live_run_hold(2000), (false, None));

    body["held_calls"] = json!([{"call_key":"tool", "tool":"read", "provider":"tools",
        "reason":"running", "held_at_ms":1000}]);
    let held = decode_run_status_with_held_calls_for_test(body, true);
    assert!(
        held.runner_wait_at(2000),
        "deadline expiry does not end a separate tool hold"
    );
}

#[cfg(test)]
#[test]
fn concurrency_full_ends_the_run_but_the_work_waits_even_with_stale_runner_awaits() {
    use crate::routing_cooldown::concurrency_full_tests as sample;
    // The capture contains no terminal status. Use the routing detail to check
    // that a terminal state outranks stale wait metadata.
    let error = json!({"provider_code":"concurrency_full", "message":sample::refusal("account-for").message,
        "resets_at_ms":sample::RESET, "detail":sample::account_detail()});
    assert!(!cortexkit_role_llm_runner::errors::is_account_wait(
        "concurrency_full"
    ));
    assert!(cortexkit_role_llm_runner::errors::is_wait(
        "concurrency_full"
    ));
    assert!(broca_quota_exhaustion(&error, sample::NOW).is_none());
    let terminal = decode_run_status_reply_for_test(json!({
        "run_id":"concurrency-error", "state":"error", "error":error,
        "awaits":{"party":"runner", "reason":"concurrency_full", "since_ms":sample::NOW, "next_ms":sample::RESET}
    }));
    assert!(terminal.awaits.is_some());
    let wait = crate::routing_wait::mason_run_wait(
        terminal.error.as_ref().unwrap(),
        terminal.awaits.as_ref(),
        sample::NOW,
    )
    .unwrap();
    assert_eq!(wait.retry_at, sample::RESET);
    assert!(!terminal.runner_wait_at(sample::NOW));
    assert_eq!(terminal.orphan_live_run_hold(sample::NOW), (false, None));
    assert!(matches!(
        map_status_snapshot(&terminal, false),
        CanonicalStatus::Terminal { .. }
    ));
}

#[cfg(test)]
#[test]
fn concurrency_full_account_refusal_wrapper_retries_without_an_account_reset_hold() {
    use crate::routing_cooldown::concurrency_full_tests as sample;
    assert!(refusal_rule::account_wait_code("account_selection_refused"));
    for (key, reason) in [("reason", "concurrency_full"), ("routing_code", "no_route")] {
        let mut detail = sample::account_detail();
        detail[key] = json!(reason);
        let body = subc_protocol::ErrorBody::new(
            "account_selection_refused",
            sample::refusal("account-for").message,
        )
        .with_detail(detail);
        assert!(refused_send::retryable_send_refusal(&body));
        assert!(refused_send::account_wait(&body, sample::NOW, 0).is_none());
    }
    assert!(!refusal_rule::account_wait_code("no_route"));
    assert!(!cortexkit_role_llm_runner::errors::is_retryable(
        "concurrency_full"
    ));
}

#[test]
fn captured_broca_capacity_refusals_wait_on_the_absolute_reset_not_the_receipt() {
    use crate::routing_wait;
    macro_rules! sample {
        ($name:literal) => {
            serde_json::from_str::<Value>(include_str!(concat!(
                "../../../../test-vectors/broca-capacity-refusal-1125/",
                $name,
                ".json"
            )))
            .unwrap()
        };
    }
    let direct = sample!("admission-direct.session.send");
    let body: subc_protocol::ErrorBody = serde_json::from_value(direct.clone()).unwrap();
    let reset = direct["detail"]["resets_at_ms"].as_i64().unwrap();
    assert!(refused_send::retryable_send_refusal(&body));
    let wait = refused_send::account_wait(&body, reset - 60_000, 0).unwrap();
    assert_eq!(wait.retry_at, reset);
    assert_eq!(wait.reason, routing_wait::CONCURRENCY_FULL);

    assert_eq!(
        sample!("admission-ordered.session.send")["result"]["state"],
        "pending"
    );
    let receipt = sample!("admission-ordered.session.send_status");
    assert_eq!(receipt["result"]["state"], "finished");
    assert_eq!(receipt["result"]["reason"], "error");
    let ordered = sample!("admission-ordered.run.status");
    let status = sample!("continuation.run.status");
    let result = sample!("continuation.run.result");
    assert_eq!(status["result"]["error"], result["result"]["error"]);
    assert_eq!(status["result"]["awaits"], result["result"]["awaits"]);
    for body in [ordered, status] {
        let error = &body["result"]["error"];
        let reset = error["resets_at_ms"].as_i64().unwrap();
        let now = reset - 60_000;
        let snapshot = decode_run_status_reply_for_test(body["result"].clone());
        assert!(!snapshot.runner_wait_at(now));
        let wait = routing_wait::mason_run_wait(error, snapshot.awaits.as_ref(), now).unwrap();
        assert_eq!(wait.retry_at, reset);
        assert!(!wait.recheck_due(Some(reset), reset - 1));
        assert!(wait.recheck_due(Some(reset), reset));
    }
}

#[test]
fn captured_broca_capacity_v2_uses_the_specific_reset_and_the_live_runner_wake() {
    use crate::routing_wait;
    macro_rules! sample {
        ($name:literal) => {
            serde_json::from_str::<Value>(include_str!(concat!(
                "../../../../test-vectors/broca-capacity-refusal-1125b/",
                $name,
                ".json"
            )))
            .unwrap()
        };
    }
    let direct = sample!("admission-direct.session.send");
    let reset = direct["detail"]["routing_detail"]["reset_at_ms"]
        .as_i64()
        .unwrap();
    let mut body: subc_protocol::ErrorBody = serde_json::from_value(direct).unwrap();
    // Conflicting fallback evidence must not override the routing reset.
    body.detail.as_mut().unwrap()["resets_at_ms"] = json!(reset + 60_000);
    assert_eq!(
        refused_send::account_wait(&body, reset - 60_000, 0)
            .unwrap()
            .retry_at,
        reset
    );

    assert_eq!(
        sample!("admission-ordered.session.send")["result"]["state"],
        "pending"
    );
    let receipt = sample!("admission-ordered.session.send_status");
    assert_eq!(receipt["result"]["state"], "finished");
    assert_eq!(receipt["result"]["reason"], "error");
    let mut ordered = sample!("admission-ordered.run.status");
    let order_error = &mut ordered["result"]["error"];
    let order_reset = order_error["detail"]["routing_detail"]["reset_at_ms"]
        .as_i64()
        .unwrap();
    order_error["resets_at_ms"] = json!(order_reset + 60_000);
    assert_eq!(
        routing_wait::ordered_admission_reset(order_error),
        Some(order_reset)
    );

    let paused = sample!("continuation-paused.run.status");
    let status = decode_run_status_reply_for_test(paused["result"].clone());
    let wake = paused["result"]["awaits"]["next_ms"].as_i64().unwrap();
    assert_eq!(status.orphan_live_run_hold(wake - 1), (true, Some(wake)));
    assert!(status.runner_wait_at(wake + 599_999));
    assert!(!status.runner_wait_at(wake + 600_000));

    let ended = sample!("continuation.run.status");
    let result = sample!("continuation.run.result");
    assert_eq!(ended["result"]["error"], result["result"]["error"]);
    assert_eq!(ended["result"]["awaits"], result["result"]["awaits"]);
    let terminal = decode_run_status_reply_for_test(ended["result"].clone());
    assert!(!terminal.runner_wait_at(wake));
    let error = terminal.error.as_ref().unwrap();
    let wait = routing_wait::mason_run_wait(error, terminal.awaits.as_ref(), wake).unwrap();
    assert_eq!(
        Some(wait.retry_at),
        error["account_continue"]["until_ms"].as_i64()
    );
    assert_ne!(Some(wait.retry_at), error["resets_at_ms"].as_i64());
}

/// A full routing slot blocks admission until its absolute reset, whether the
/// runner reports it in the send reply or in a failed queued admission's run.
#[cfg(test)]
#[test]
fn outer_concurrency_full_admission_refusal_is_a_wait() {
    let reset = 1_795_635_684_115_i64;
    let now = reset - 60_000;
    let detail = json!({"routing_code":"no_route", "class":"permanent", "retry_after_s":2,
        "resets_at_ms":reset, "routing_detail":{"reason":"concurrency_full", "reset_at_ms":reset}});
    assert!(cortexkit_role_llm_runner::errors::is_wait(
        "concurrency_full"
    ));
    let body = subc_protocol::ErrorBody::new(
        "concurrency_full",
        "routing's in-flight capacity is occupied; nothing was sent",
    )
    .with_detail(detail);
    let error = crate::llm_runner_consumer::mapped_module_error("session.send", body.clone());
    let mut wrong = Vec::new();
    if crate::llm_runner_consumer::is_permanent_send_refusal(&error) {
        wrong.push("is_permanent_send_refusal is true: a consult seat fails as deterministic_send_rejection");
    }
    if !refused_send::retryable_send_refusal(&body) {
        wrong.push(
            "retryable_send_refusal is false: a worker send is not kept in the refused-send queue",
        );
    }
    if refused_send::account_wait(&body, now, 0).map(|wait| wait.retry_at) != Some(reset) {
        wrong.push("account_wait is not a wait until resets_at_ms");
    }
    let queued = json!({"class":"permanent", "provider_code":"concurrency_full",
        "resets_at_ms":reset, "message":"routing's in-flight capacity is occupied"});
    if crate::routing_wait::ordered_admission_reset(&queued).is_none() {
        wrong.push("ordered_admission_reset is None: a queued admission ending concurrency_full ends the send effect");
    }
    assert!(wrong.is_empty(), "{wrong:#?}");

    use crate::inbox::runner_head::{
        final_refusal, refusal_return_cause, run_status_prewrite_refusal,
    };
    use prefrontal_core_store::inbox::ReturnCause;
    let queued_body = run_status_prewrite_refusal(&json!({"state":"error","error":queued,
        "usage":{"steps":0,"unreported_steps":0},"retries_used":0}))
    .unwrap();
    for refusal in [body, queued_body] {
        assert!(final_refusal(&Err(refusal.clone())).is_none());
        assert!(matches!(refusal_return_cause(&Err(refusal), now),
            ReturnCause::RetryAt { retry_at_ms } if retry_at_ms == reset));
    }
}
