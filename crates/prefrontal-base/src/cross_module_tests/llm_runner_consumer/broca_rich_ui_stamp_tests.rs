use crate::broca_rich_ui_stamp_samples as samples;
use crate::broca_rich_ui_stamp_samples::read_answers;
use crate::llm_runner_consumer::*;

#[test]
fn rich_ui_stamp_stall_watchdog() {
    for (_, answer) in read_answers() {
        let snapshot = snapshot_from_inline_fixture(answer).unwrap();
        samples::assert_messages(&snapshot.messages);
        assert_eq!(
            crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages),
            None
        );
    }
}
