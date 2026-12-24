use super::*;
use serde_json::json;

#[test]
fn future_run_states_wait_instead_of_looking_idle_or_terminal() {
    let status = decode_run_status_reply_for_test(json!({"state":"future_compaction_wait",
        "reason":"interrupted", "error":{"provider_code":"old_error"}}));
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Unrecognized));
    assert!(!run_state_has_ended(status.state));
    assert_eq!(
        map_status_snapshot(&status, false),
        CanonicalStatus::Waiting {
            on: WaitingOn::Paused
        }
    );
    assert_eq!(
        crate::harness_attach::map_llm_runner_lineage(status.state.unwrap()),
        HarnessRunObservation::Paused
    );
    let missing = decode_run_status_reply_for_test(json!({"state":"unknown"}));
    assert_eq!(missing.state, Some(LlmRunnerLineageRunState::Unknown));
    assert!(matches!(
        map_status_snapshot(&missing, false),
        CanonicalStatus::Terminal { .. }
    ));
    let unit = json!({"type":"future_control_unit","run_id":"run-1"});
    assert!(map_control_unit_to_canonical_events("session", &unit, false).is_empty());
    assert!(run_outcome_for_control_unit(&unit, false).is_none());
}

#[test]
fn mode3_states_decode_and_preserve_their_terminal_causes() {
    for (state, detail, expected, cause) in [
        (
            "budget_exhausted",
            json!({"limit": 10, "spent": 11, "cause": "limit_reached"}),
            LlmRunnerLineageRunState::BudgetExhausted,
            "limit_reached",
        ),
        (
            "context_ceiling",
            json!({"window": 100, "size": 101, "cause": "view_timeout"}),
            LlmRunnerLineageRunState::ContextCeiling,
            "view_timeout",
        ),
    ] {
        let member = if state == "budget_exhausted" {
            "detail"
        } else {
            "context_ceiling"
        };
        let mut wire = json!({"run_id":"run-1", "state":state});
        wire[member] = detail;
        // The shared runner wire decoder and core's decoder must agree on terminal states.
        let shared: cortexkit_role_llm_runner::run::RunStatus =
            serde_json::from_value(wire.clone()).unwrap();
        assert!(shared.run_state().is_terminal());
        let status = decode_run_status_reply_for_test(wire.clone());
        assert_eq!(status.state, Some(expected));
        assert!(run_state_has_ended(status.state));
        assert_eq!(
            map_status_snapshot(&status, false),
            CanonicalStatus::Terminal {
                kind: TerminalKind::Interrupted
            }
        );
        assert!(status.resource_limit_report().unwrap().contains(cause));
        let result: LlmRunnerRunResult = serde_json::from_value(wire).unwrap();
        assert_eq!(result.state, expected);
        let outcome = run_outcome_for_control_unit(
            &json!({"type":"run_finished", "run_id":"run-1", "reason":state}),
            false,
        )
        .unwrap();
        assert_eq!(outcome.state, expected);
        assert_eq!(
            oneshot_failure_route_outcome(&format!("{state}: {cause}")),
            crate::routing_wire::RouteOutcome::Interrupted
        );
    }
}

#[test]
fn mode3_ceiling_wait_is_waiting_for_active_and_paused_status() {
    let deadline = (now_ms() + 300_000) as u64;
    let shared = cortexkit_role_llm_runner::run::RunStatus::context_ceiling_wait(deadline);
    let wire = serde_json::to_value(shared).unwrap();
    for state in ["active", "paused"] {
        let mut wire = wire.clone();
        wire["state"] = json!(state);
        let status = decode_run_status_reply_for_test(wire);
        assert_eq!(status.deadline_ms, Some(deadline));
        assert!(status.runner_wait());
        assert_eq!(
            map_status_snapshot(&status, false),
            CanonicalStatus::Waiting {
                on: WaitingOn::Paused
            }
        );
        assert!(!run_state_has_ended(status.state));
    }
}

#[test]
fn mode3_delivery_arrays_and_metadata_require_the_advertised_capability() {
    use super::send_delivery::{apply_delivery_order, describe_advertises_delivery_order};
    let mut description = json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["steer"]});
    assert!(!describe_advertises_delivery_order(&description));
    let request = json!({"send_id":"s", "prompt":"continue", "delivery":"steer", "dedupe_key":"s", "expires_at_ms":300_000});
    let mut legacy = request.clone();
    apply_delivery_order(&mut legacy, false).unwrap();
    assert_eq!(legacy["delivery"], "steer");
    assert!(legacy.get("dedupe_key").is_none());
    assert!(legacy.get("expires_at_ms").is_none());
    description["capabilities"] = json!(["delivery_order"]);
    assert!(describe_advertises_delivery_order(&description));
    let mut ordered = request;
    apply_delivery_order(&mut ordered, true).unwrap();
    assert_eq!(ordered["delivery"], json!(["steer", "idle_start"]));
    assert_eq!(ordered["dedupe_key"], "s");
    assert_eq!(ordered["expires_at_ms"], 300_000);
    assert_eq!(SendDelivery::of_request(&ordered), SendDelivery::Steer);
    let mut reminder = json!({"delivery":["turn_system","tool_result","steer"],"template":{"id":"mc.time.single.v1"}});
    assert!(apply_delivery_order(&mut reminder, false).is_err());
}
