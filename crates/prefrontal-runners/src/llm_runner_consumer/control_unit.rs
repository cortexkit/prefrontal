use serde_json::json;

use super::LlmRunnerSubscriptionEnvelope;

impl LlmRunnerSubscriptionEnvelope {
    /// Gives a control frame without Broca's `unit` the unit that says the same.
    pub(super) fn fill_unit(&mut self) {
        // The llm-runner/v1 live stream carries lifecycle events in `event`. Broca
        // also supplies richer write-ahead-log data in `unit`; keep it authoritative.
        if self.unit.is_none() {
            self.unit = self
                .event
                .as_ref()
                .filter(|event| event["type"] == "run_paused")
                .cloned();
        }
        if self.unit.is_none() {
            if let Some(event) = self
                .event
                .as_ref()
                .filter(|event| event["type"] == "run_finished")
                .and_then(|event| {
                    cortexkit_role_llm_runner::live::LiveEvent::decode_strict(event).ok()
                })
            {
                if let cortexkit_role_llm_runner::live::LiveEvent::RunFinished(ended) = event {
                    self.unit = Some(json!({
                        "type": "run_finished", "run_id": ended.run_id, "reason": ended.reason,
                    }));
                }
            }
        }
        // The contract leaves the shape of a status frame to the runner. The hosted
        // harnesses put the run and its state on the frame, with neither unit nor event.
        if self.unit.is_none()
            && self.event.is_none()
            && self
                .runner_event
                .as_ref()
                .is_some_and(|name| name == "run_status")
        {
            self.unit = Some(json!({"type": "status", "run_id": self.run_id}));
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::super::{
        decode_run_status_with_held_calls_for_test, map_status_snapshot, parse_subscription_event,
        CanonicalStatus, HarnessRunObservation,
    };

    const RUN: &str = "run_000000000000000000000001";

    macro_rules! sample {
        ($name:literal) => {
            include_bytes!(concat!(
                "../../../../test-vectors/thalamus-held-calls-v1/",
                $name,
                ".json"
            ))
        };
    }

    #[test]
    fn a_run_that_waits_for_a_held_call_is_neither_stuck_nor_ended() {
        for (frame, status, is_held) in [
            (
                &sample!("waiting-control-event")[..],
                &sample!("waiting-run-status")[..],
                true,
            ),
            (
                &sample!("answered-control-event")[..],
                &sample!("answered-run-status")[..],
                false,
            ),
        ] {
            let event = parse_subscription_event("session", frame, false).unwrap();
            assert!(event.status_changed);
            assert_eq!(event.run_id.as_deref(), Some(RUN));
            assert_eq!(event.run_observation, Some(HarnessRunObservation::Active));
            assert!(event.run_outcome.is_none());
            assert!(event.cursor.is_some());

            let status: Value = serde_json::from_slice(status).unwrap();
            let status = decode_run_status_with_held_calls_for_test(status, true);
            assert_eq!(status.runner_wait_at(i64::MAX), is_held);
            assert_eq!(status.held_calls.len(), usize::from(is_held));
            assert!(!status.non_tool_runner_wait_at(i64::MAX));
            assert!(!matches!(
                map_status_snapshot(&status, false),
                CanonicalStatus::Terminal { .. }
            ));
        }
    }

    #[test]
    fn the_live_copy_of_a_wait_changes_nothing_by_itself() {
        let event =
            parse_subscription_event("session", sample!("waiting-display-event"), false).unwrap();
        assert!(!event.status_changed);
        assert!(event.run_observation.is_none());
        assert!(event.run_outcome.is_none());
    }
}
