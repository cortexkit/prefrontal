use crate::broca_provider_fallback_samples as samples;
use crate::broca_provider_fallback_samples::{as_read_answer, captures};
use crate::llm_runner_consumer::*;

#[test]
fn provider_fallback_stall_watchdog() {
    for (_, answer) in captures() {
        let snapshot = snapshot_from_inline_fixture(as_read_answer(answer.clone())).unwrap();
        samples::assert_messages(&snapshot.messages, &answer);
        let open = crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages[..2])
            .unwrap();
        assert_eq!(open.key, samples::CALL_ID);
        assert_eq!(
            crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages[..3]),
            None
        );
        assert_eq!(
            crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages),
            None
        );
    }
}
