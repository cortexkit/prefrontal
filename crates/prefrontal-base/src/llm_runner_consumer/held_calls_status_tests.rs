use super::*;
use crate::broca_held_calls_status_samples::{frames, SAMPLES};

#[test]
fn held_calls_status_subscription_parser_keeps_status_active_until_real_end() {
    for (name, bytes) in SAMPLES {
        for bytes in frames(bytes) {
            let frame: serde_json::Value = serde_json::from_slice(bytes).unwrap();
            let parsed = parse_subscription_event(name, bytes, false).unwrap();
            if frame["unit"]["type"] == "status" {
                assert_eq!(
                    parsed.run_observation,
                    Some(HarnessRunObservation::Active),
                    "{name}"
                );
                assert!(parsed.run_outcome.is_none(), "{name}");
                assert!(parsed.run_usage.is_none(), "{name}");
                assert!(parsed.run_started.is_none(), "{name}");
                assert!(parsed.display.is_none(), "{name}");
                let cursor = parsed.cursor.unwrap();
                assert_eq!(
                    Some(cursor.wal_seq),
                    frame["cursor"]["wal_seq"].as_u64(),
                    "{name}"
                );
                assert_eq!(
                    Some(u64::from(cursor.sub_index)),
                    frame["cursor"]["sub_index"].as_u64(),
                    "{name}"
                );
                assert!(
                    matches!(&parsed.events[..], [CanonicalEvent::SessionActivity { .. }]),
                    "{name}"
                );
            }
        }
    }
}

#[test]
fn held_calls_status_typed_live_events_and_display_reader_do_not_invent_a_pause() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    for (name, bytes) in SAMPLES {
        for bytes in frames(bytes) {
            let frame: serde_json::Value = serde_json::from_slice(bytes).unwrap();
            let envelope: LlmRunnerSubscriptionEnvelope = serde_json::from_slice(bytes).unwrap();
            if let Some(event) = frame.get("event") {
                LiveEvent::decode_strict(event).unwrap();
            }
            if frame["unit"]["type"] == "status" {
                assert!(envelope.event.is_none(), "{name}");
                assert!(
                    display_event_from_envelope(name, &envelope).is_none(),
                    "{name}"
                );
                assert!(
                    !control_unit_flushes_display(envelope.unit.as_ref().unwrap()),
                    "{name}"
                );
            }
        }
    }
}

#[test]
fn held_calls_status_status_reader_keeps_active_and_capability_gates_only_the_wait() {
    for (name, bytes) in SAMPLES {
        for bytes in frames(bytes) {
            let mut frame: Value = serde_json::from_slice(bytes).unwrap();
            if frame["unit"]["type"] != "status" {
                continue;
            }
            // The push record is partial. Model the full status read that follows it
            // using the captured state and list, not a fabricated paused state.
            frame["run_id"] = frame["unit"]["run_id"].clone();
            for advertised in [false, true] {
                let wire: RunStatusEnvelope = serde_json::from_value(frame.clone()).unwrap();
                let snapshot = status_snapshot_from_advertised_envelope(wire, advertised);
                let held = advertised && frame.get("held_calls").is_some();
                assert_eq!(
                    snapshot.state,
                    Some(LlmRunnerLineageRunState::Active),
                    "{name}"
                );
                assert_eq!(
                    snapshot.run_id.as_deref(),
                    frame["run_id"].as_str(),
                    "{name}"
                );
                assert_eq!(snapshot.runner_wait_at(i64::MAX), held, "{name}");
                assert_eq!(
                    map_status_snapshot(&snapshot, false),
                    if held {
                        CanonicalStatus::Waiting {
                            on: WaitingOn::Paused,
                        }
                    } else {
                        CanonicalStatus::Active
                    },
                    "{name}"
                );
                let mut ended = snapshot.clone();
                ended.state = Some(LlmRunnerLineageRunState::Completed);
                assert!(
                    !ended.runner_wait_at(0),
                    "a real end wins over stale held calls: {name}"
                );
            }
        }
    }
}

#[tokio::test]
async fn held_calls_status_both_status_routes_read_active_held_lists_and_omission() {
    struct StatusTransport {
        advertised: bool,
        reply: Value,
    }
    impl RawCallTransport for StatusTransport {
        fn call<'a>(
            &'a self,
            _: RouteTarget,
            _: BindIdentity,
            body: Vec<u8>,
            _: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                let result = match request["method"].as_str().unwrap() {
                    "role.describe" => {
                        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":if self.advertised { vec!["run_status","held_calls"] } else { vec!["run_status"] }})
                    }
                    "run.status" => self.reply.clone(),
                    method => panic!("unexpected method: {method}"),
                };
                Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
            })
        }
    }
    for (name, bytes) in SAMPLES {
        for bytes in frames(bytes) {
            let mut frame: Value = serde_json::from_slice(bytes).unwrap();
            if frame["unit"]["type"] != "status" {
                continue;
            }
            frame["run_id"] = frame["unit"]["run_id"].clone();
            for advertised in [false, true] {
                let consumer = crate::test_support::runner::consumer_with_raw_call_transport(
                    Arc::new(StatusTransport {
                        advertised,
                        reply: frame.clone(),
                    }),
                );
                for scoped in [false, true] {
                    let status = if scoped {
                        consumer
                            .status_snapshot_in(
                                Path::new("/work/repo"),
                                "session",
                                frame["run_id"].as_str(),
                                None,
                            )
                            .await
                    } else {
                        consumer
                            .status_snapshot(
                                Path::new("/work/repo"),
                                "session",
                                frame["run_id"].as_str(),
                            )
                            .await
                    }
                    .unwrap();
                    assert_eq!(
                        status.state,
                        Some(LlmRunnerLineageRunState::Active),
                        "{name}"
                    );
                    let held = advertised && frame.get("held_calls").is_some();
                    assert_eq!(
                        status.runner_wait_at(i64::MAX),
                        held,
                        "{name}, scoped={scoped}"
                    );
                    if held {
                        assert_eq!(
                            serde_json::to_value(&status.held_calls).unwrap(),
                            frame["held_calls"],
                            "{name}"
                        );
                    } else {
                        assert!(status.held_calls.is_empty(), "{name}");
                    }
                }
            }
        }
    }
}
