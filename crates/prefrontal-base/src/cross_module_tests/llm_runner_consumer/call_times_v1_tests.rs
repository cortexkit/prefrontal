use crate::llm_runner_consumer::call_times_v1_tests::{
    decode, frame, lines, without_recorded_time, SAMPLES,
};
use cortexkit_role_llm_runner::live::LiveEvent;
use prefrontal_core::manager::canonical::{
    CanonicalMessage, CanonicalPart, MessageOrder, ToolCallState,
};

fn running_call(name: &str, call_id: &str, started_at: Option<i64>) -> CanonicalMessage {
    CanonicalMessage {
        notice: false,
        role: "assistant".into(),
        parts: vec![CanonicalPart::ToolCall {
            name: name.into(),
            in_flight: None,
            input: serde_json::json!({}),
            state: Some(ToolCallState::Running),
            call_id: Some(call_id.into()),
            started_at,
        }],
        created_at: 1,
        completed_at: None,
        seq: Some(MessageOrder::Ordinal(1)),
        message_id: Some("sample-reply".into()),
        is_compaction: false,
        error: None,
    }
}

#[test]
fn call_times_v1_stall_checks_accept_a_missing_start() {
    use crate::worker_liveness::stall_watchdog::{
        in_flight_tool, tripped_kinds, StallKind, StallWatchdogConfig, StallWatchdogRuntime,
    };

    let config = StallWatchdogConfig::default();
    for (file, text) in SAMPLES {
        let started = lines(text)
            .find(|line| line.contains("\"tool_started\""))
            .unwrap_or_else(|| panic!("{file}: no tool_started"));
        let event = &frame(file, 1, started)["event"];
        let LiveEvent::ToolStarted(decoded) = decode(file, 1, event) else {
            panic!("{file}: start did not decode");
        };
        let published = i64::try_from(decoded.started_at.expect("published start"))
            .expect("published start fits the stall clock");
        for recorded in [Some(published), None] {
            let tool =
                in_flight_tool(&[running_call(&decoded.name, &decoded.tool_call_id, recorded)])
                    .unwrap_or_else(|| {
                        panic!("{file}: stall reader rejected a running call, start={recorded:?}")
                    });
            assert_eq!(tool.started_at, recorded, "{file}");
            assert_eq!(tool.key, decoded.tool_call_id, "{file}");
            assert!(
                tripped_kinds(&config, recorded.unwrap_or(1_000), tool.started_at, None).is_empty(),
                "{file}: a fresh call must not trip, start={recorded:?}"
            );
        }
        let untimed = in_flight_tool(&[running_call(&decoded.name, &decoded.tool_call_id, None)])
            .expect("untimed call stays in flight");
        let runtime = StallWatchdogRuntime::default();
        let sighting = runtime.sighting("call-times", &untimed.key, None, 1_000);
        assert_eq!(sighting.at, 1_000, "{file}");
        assert_eq!(
            tripped_kinds(
                &config,
                1_000 + config.tool_call_ms,
                Some(sighting.at),
                None
            ),
            vec![StallKind::ToolCall],
            "{file}: a call with no recorded start is timed from first sighting"
        );
        let finished = lines(text)
            .find(|line| line.contains("\"tool_finished\""))
            .unwrap_or_else(|| panic!("{file}: no tool_finished"));
        let finished = without_recorded_time(file, 2, finished);
        let LiveEvent::ToolFinished(finished_event) = decode(file, 2, &finished["event"]) else {
            panic!("{file}: finish without a time did not decode");
        };
        assert_eq!(finished_event.finished_at, None, "{file}");
        assert_eq!(finished_event.tool_call_id, decoded.tool_call_id, "{file}");
    }
}
