#[cfg(test)]
use super::*;

pub const PAUSED: &[u8] =
    include_bytes!("../../../../test-vectors/broca-account-limit-pause-v1/run.status.paused.json");
pub const RESUMED: &[u8] =
    include_bytes!("../../../../test-vectors/broca-account-limit-pause-v1/run.status.resumed.json");
pub const SUB_PAUSED: &[u8] =
    include_bytes!("../../../../test-vectors/broca-account-limit-pause-v1/subscribe.paused.json");
pub const SUB_RESUMED: &[u8] =
    include_bytes!("../../../../test-vectors/broca-account-limit-pause-v1/subscribe.resumed.json");
#[cfg(test)]
const HEAD_PAUSED: &[u8] = include_bytes!(
    "../../../../test-vectors/broca-account-limit-pause-v1/session.head.paused.json"
);
#[cfg(test)]
const HEAD_RESUMED: &[u8] = include_bytes!(
    "../../../../test-vectors/broca-account-limit-pause-v1/session.head.resumed.json"
);
#[cfg(test)]
const WAL_PAUSED: &[u8] = include_bytes!(
    "../../../../test-vectors/broca-account-limit-pause-v1/run_paused.account_limit.json"
);

#[cfg(test)]
#[path = "thalamus_causes_tests.rs"]
mod thalamus_causes_tests;

#[cfg(test)]
struct CapturedReplies {
    status: &'static [u8],
    head: &'static [u8],
}
#[cfg(test)]
impl RawCallTransport for CapturedReplies {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let payload = match request["method"].as_str().unwrap() {
                "role.describe" => {
                    return Ok(crate::broca_media_samples::bytes("on-describe.jsonl").to_vec())
                }
                "run.status" => self.status,
                "session.head" => self.head,
                method => panic!("unexpected request {method}"),
            };
            // Transport replies wrap the captured response payloads in a result
            // envelope. Keep the captured payload bytes unchanged inside it.
            let mut reply = b"{\"result\":".to_vec();
            reply.extend_from_slice(payload);
            reply.push(b'}');
            Ok(reply)
        })
    }
}

#[cfg(test)]
#[tokio::test]
async fn account_limit_samples_pass_all_consumer_status_and_head_entrypoints() {
    for (status, head, paused) in [(PAUSED, HEAD_PAUSED, true), (RESUMED, HEAD_RESUMED, false)] {
        let core = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            CapturedReplies { status, head },
        ));
        let root = Path::new("/synthetic");
        let scope =
            subc_client_rs::ScopeSelector::new(subc_protocol::Principal::Direct, "sample", Some(2));
        for snapshot in [
            core.status_snapshot(root, "sample", Some("timed-run"))
                .await
                .unwrap(),
            core.status_snapshot_in(root, "sample", Some("timed-run"), Some(&scope))
                .await
                .unwrap(),
            core.prompt_status_snapshot(root, "sample").await.unwrap(),
            core.run_or_session_status_snapshot(root, "sample", Some("timed-run"))
                .await
                .unwrap(),
        ] {
            assert_eq!(
                snapshot.state,
                Some(if paused {
                    LlmRunnerLineageRunState::Paused
                } else {
                    LlmRunnerLineageRunState::Active
                })
            );
            assert_eq!(
                snapshot.pause_reason,
                paused.then_some(LlmRunnerPauseReason::AccountLimit)
            );
            assert_eq!(snapshot.resume_not_before_ms, paused.then_some(61000));
            assert_eq!(snapshot.runner_wait_at(1000), paused);
            assert!(
                matches!(
                    map_status_snapshot(&snapshot, false),
                    CanonicalStatus::Waiting {
                        on: WaitingOn::Paused
                    }
                ) == paused
            );
            if paused {
                assert_eq!(
                    snapshot.error.as_ref().unwrap()["provider_code"],
                    "account_limit_exhausted"
                );
            }
        }
        let canonical = core
            .status(root, "sample", Some("timed-run"), false)
            .await
            .unwrap();
        assert_eq!(
            canonical,
            Some(if paused {
                CanonicalStatus::Waiting {
                    on: WaitingOn::Paused,
                }
            } else {
                CanonicalStatus::Active
            })
        );
        let decoded = core.session_head(root, "sample").await.unwrap();
        assert_eq!(decoded, serde_json::from_slice::<Value>(head).unwrap());
        assert_eq!(
            decoded["last_run_state"]["state"],
            if paused { "paused" } else { "active" }
        );
        assert!(decoded["last_run_state"]
            .get("resume_not_before_ms")
            .is_none());
        assert_eq!(
            crate::entorhinal_sessions::broca_head_finished(&decoded)
                .unwrap_err()
                .code,
            "session_not_finished"
        );
        assert!(crate::entorhinal_sessions::session_released(&decoded).is_none());
        // The head's reason-only run state is also readable by transcript paging's
        // lineage decoder, but cannot supply a wait deadline.
        let lineage: LlmRunnerLineageState =
            serde_json::from_value(decoded["last_run_state"].clone()).unwrap();
        assert_eq!(lineage.reason.as_deref(), paused.then_some("account_limit"));
        let page = read_page_from_wire_value(json!({
            "history_version":decoded["history_version"],"incarnation":decoded["incarnation"],
            "head": decoded["head"], "lineage_state": decoded["last_run_state"], "messages": [],
        }))
        .unwrap();
        assert_eq!(page.lineage_state, lineage);
        assert!(read_snapshot_from_page(page).messages.is_empty());
    }
}

#[cfg(test)]
#[test]
fn account_limit_subscribe_and_wal_samples_keep_the_run_nonterminal() {
    for bytes in [SUB_PAUSED, SUB_RESUMED] {
        let event = parse_subscription_event("broca:sample", bytes, false).unwrap();
        assert!(event
            .events
            .iter()
            .all(|event| matches!(event, CanonicalEvent::SessionActivity { .. })));
        if bytes == SUB_PAUSED {
            let outcome = event.run_outcome.unwrap();
            assert_eq!(
                outcome.pause_reason,
                Some(LlmRunnerPauseReason::AccountLimit)
            );
            assert!(run_outcome_report(&outcome).is_none());
            assert!(event.status_changed);
            assert_eq!(event.run_id.as_deref(), Some("timed-run"));
        } else {
            assert!(event.step_started);
            assert!(event.run_outcome.is_none());
        }
    }
    // Core consumes controls rather than the WAL. Exercise its shared reason decoder
    // against the producer's durable payload too, without inventing a WAL reader.
    let unit: Value = serde_json::from_slice(WAL_PAUSED).unwrap();
    let outcome = run_outcome_for_control_unit(&unit, false).unwrap();
    assert_eq!(
        outcome.pause_reason,
        Some(LlmRunnerPauseReason::AccountLimit)
    );
    assert!(run_outcome_report(&outcome).is_none());
}

#[cfg(test)]
#[test]
fn account_limit_wait_expires_at_resume_plus_ten_minutes_only() {
    let snapshot = decode_run_status_reply_for_test(serde_json::from_slice(PAUSED).unwrap());
    for now in [1000, 61000, 660999] {
        assert!(snapshot.runner_wait_at(now), "{now}");
    }
    for now in [661000, 661001, i64::MAX] {
        assert!(!snapshot.runner_wait_at(now), "{now}");
    }
    assert_eq!(
        snapshot.account_limit_label().as_deref(),
        Some("paused at an account usage limit; resumes at 1970-01-01T00:01:01.000Z")
    );
    for reason in ["auth_required", "restart", "another_reason"] {
        let mut other = snapshot.clone();
        other.pause_reason = Some(wire_pause_reason(Some(reason), None));
        assert!(!other.runner_wait_at(1000), "{reason}");
        assert!(other.account_limit_label().is_none());
    }
    for state in [
        LlmRunnerLineageRunState::Completed,
        LlmRunnerLineageRunState::Interrupted,
        LlmRunnerLineageRunState::Error,
        LlmRunnerLineageRunState::Active,
    ] {
        let mut ended = snapshot.clone();
        ended.state = Some(state);
        assert!(!ended.runner_wait_at(1000), "{state:?}");
    }
}

#[cfg(test)]
#[test]
fn account_limit_prompt_is_held_for_the_existing_run_without_cancelling() {
    let sample: Value = serde_json::from_slice(SUB_PAUSED).unwrap();
    let mut state = LlmRunnerRunState {
        active_run_id: Some("timed-run".into()),
        latest_run_id: Some("timed-run".into()),
        ..Default::default()
    };
    let payload = json!({"prompt":"continue after the reset","substrate_send_delivery":"steer"});
    let outcome = record_run_paused(
        &mut state,
        RunPausedRefusal {
            run_id: sample["unit"]["run_id"].as_str().unwrap().into(),
            reason: sample["unit"]["reason"].as_str().unwrap().into(),
        },
        "head-prompt",
        payload.clone(),
        false,
    );
    assert!(matches!(outcome, DispatchOutcome::NotSent));
    assert_eq!(state.held_sends.len(), 1);
    assert_eq!(state.held_sends[0].payload, payload);
    assert_eq!(state.active_run_id.as_deref(), Some("timed-run"));
    assert_eq!(state.latest_run_id.as_deref(), Some("timed-run"));
    assert!(!state.abort_initiated);
    assert!(state.run_paused_failure.is_none());
}

/// The hosted harnesses pause a turn at the plan's limit in the same words. A worker's reader
/// gets every state of one such turn, and of one that a person stopped while it waited.
#[cfg(test)]
#[tokio::test]
async fn hosted_harness_plan_waits_read_like_model_runners() {
    macro_rules! recorded {
        ($name:literal) => {
            (
                $name,
                include_bytes!(concat!(
                    "../../../../test-vectors/thalamus-plan-wait-v1/",
                    $name,
                    ".run-status.json"
                )) as &[u8],
                include_bytes!(concat!(
                    "../../../../test-vectors/thalamus-plan-wait-v1/",
                    $name,
                    ".session-head.json"
                )) as &[u8],
            )
        };
    }
    for ((name, status, head), waits, resume) in [
        (recorded!("01-timed"), true, Some(1_600_000)),
        (recorded!("02-reset-moved"), true, Some(1_660_000)),
        (recorded!("03-resumed"), false, None),
        (recorded!("04-untimed"), true, None),
        (recorded!("05-ended"), false, None),
        (recorded!("06-stopped"), false, None),
    ] {
        let core = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            CapturedReplies { status, head },
        ));
        let root = Path::new("/synthetic");
        let snapshot = core
            .status_snapshot(root, "sample", Some("sample-run"))
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(snapshot.non_tool_runner_wait_at(1_100_000), waits, "{name}");
        assert_eq!(
            snapshot.pause_reason,
            waits.then_some(LlmRunnerPauseReason::AccountLimit),
            "{name}"
        );
        assert_eq!(snapshot.account_limit_resume_ms(), resume, "{name}");
        assert_eq!(
            run_state_has_ended(snapshot.state),
            matches!(name, "05-ended" | "06-stopped"),
            "{name}"
        );
        let head = core.session_head(root, "sample").await.unwrap();
        assert_eq!(head["last_run_state"]["state"] == "paused", waits, "{name}");
    }
}
