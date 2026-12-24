use crate::llm_runner_consumer::*;
use serde_json::{json, Value};

#[test]
fn broca_tool_calls_carry_their_id_and_the_issuing_step_time_as_their_start() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../prefrontal-core-module/tests/fixtures/broca-session-read-tool-blocks-live.json"
    ))
    .expect("captured Broca fixture is valid JSON");
    // The live reply: the call's result has not landed yet (only the issuing step is
    // read), and the read carries no timestamps.
    let mut response = fixture["response"].clone();
    response["messages"].as_array_mut().unwrap().truncate(1);
    let untimed: LlmRunnerReadEnvelope = serde_json::from_value(response.clone()).unwrap();
    let tool = crate::worker_liveness::stall_watchdog::in_flight_tool(&read_envelope_to_canonical(
        untimed,
    ))
    .expect("a call without a result is in flight");
    assert_eq!(tool.key, "call_Example00000000000000011");
    assert_eq!(
        tool.started_at, None,
        "a read without timestamps leaves the start to the watchdog's first sighting"
    );
    // The same step stamped by Broca: the call started when the step ended.
    response["messages"][0]["created_at_ms"] = json!(1_700_000_000_000_i64);
    response["messages"][0]["completed_at_ms"] = json!(1_700_000_004_000_i64);
    let timed: LlmRunnerReadEnvelope = serde_json::from_value(response).unwrap();
    let tool =
        crate::worker_liveness::stall_watchdog::in_flight_tool(&read_envelope_to_canonical(timed))
            .unwrap();
    assert_eq!(tool.started_at, Some(1_700_000_004_000));
    assert_eq!(tool.name, "read");
}
