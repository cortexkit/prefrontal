use crate::broca_tool_outage_samples::{read_answer, CALL_ID, CALL_ORDINAL, RESULT_ORDINAL};
use crate::llm_runner_consumer::*;

/// The stall watchdog (and worker visibility, which delegates to it) treats the
/// failed result as closing the call; the error body plays no part.
#[test]
fn outage_result_closes_the_call_for_the_stall_watchdog() {
    let snapshot = read_snapshot_from_page(page_from_inline_fixture(read_answer()).unwrap());
    let through_result = &snapshot.messages[..=RESULT_ORDINAL as usize];
    assert_eq!(
        crate::worker_liveness::stall_watchdog::in_flight_tool(through_result),
        None,
        "the outage result closes call-1"
    );
    let before_result = &snapshot.messages[..=CALL_ORDINAL as usize];
    let open = crate::worker_liveness::stall_watchdog::in_flight_tool(before_result)
        .expect("without its result the call is still in flight");
    assert_eq!(open.key, CALL_ID);
    assert_eq!(
        crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages),
        None
    );
}
