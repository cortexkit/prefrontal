use crate::llm_runner_consumer::*;
use crate::thalamus_tool_result_errors_samples::{samples, RESULT_TEXT};
use cortexkit_role_llm_runner::{display::DisplayRow, live::LiveEvent};

#[test]
fn thalamus_antigravity_tool_name_live_frames() {
    let frames: Value = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/thalamus-antigravity-tool-name-v1/live-tool-frames.json"
    ))
    .unwrap();
    let frames = frames.as_array().unwrap();
    assert_eq!(frames.len(), 4);
    for (index, frame) in frames.iter().enumerate() {
        match LiveEvent::decode_strict(&frame["event"]).unwrap() {
            LiveEvent::ToolStarted(started) => {
                assert!(index == 0 || index == 2);
                assert_eq!(started.name, "echo");
            }
            LiveEvent::ToolFinished(finished) => {
                assert!(index == 1 || index == 3);
                assert_eq!(finished.outcome, if index == 1 { "ok" } else { "error" });
            }
            _ => panic!("expected a tool lifecycle event"),
        }
        let bytes = serde_json::to_vec(frame).unwrap();
        let session = frame["cursor"]["session"].as_str().unwrap();
        let parsed = parse_subscription_event(session, &bytes, false).unwrap();
        assert_eq!(
            parsed.cursor.unwrap().wal_seq,
            frame["cursor"]["wal_seq"].as_u64().unwrap()
        );
        assert!(parsed.display.is_none());
        assert!(parsed.run_outcome.is_none());
    }
}

#[test]
fn thalamus_tool_result_errors_display_rows_keep_result_text_and_error_bit() {
    for (name, sample) in samples() {
        let failed = name.ends_with("-true");
        let call = &sample["run_tool_calls"]["calls"][0];
        let result_id = call["tool_call_id"].as_str().unwrap();
        let rows = sample["display_rows"]["messages"].as_array().unwrap();
        let mut results = Vec::new();
        for entry in rows {
            let row: DisplayRow = serde_json::from_value(entry["row"].clone())
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            let row = serde_json::to_value(row).unwrap();
            for part in row["parts"].as_array().into_iter().flatten() {
                if part["type"] == "tool_result" {
                    results.push((
                        entry["ordinal"].clone(),
                        wire_content_to_part(part.clone()).unwrap(),
                    ));
                }
            }
        }
        assert_eq!(results.len(), if failed { 2 } else { 1 }, "{name}");
        assert_eq!(
            results.last(),
            Some(&(
                call["result_ordinal"].clone(),
                CanonicalPart::ToolResult {
                    call_id: Some(result_id.into()),
                    content: json!(RESULT_TEXT),
                    is_error: failed,
                }
            )),
            "{name}"
        );
        assert!(
            matches!(
                results[0].1,
                CanonicalPart::ToolResult {
                    is_error: false,
                    ..
                }
            ),
            "{name}: the previous result changed"
        );
    }
}

#[test]
fn thalamus_tool_result_errors_live_finish_preserves_the_outcome_and_cursor() {
    for (name, sample) in samples() {
        let failed = name.ends_with("-true");
        let frame = &sample["tool_finished"];
        let call = &sample["run_tool_calls"]["calls"][0];
        let LiveEvent::ToolFinished(finished) = LiveEvent::decode_strict(&frame["event"])
            .unwrap_or_else(|error| panic!("{name}: {error}"))
        else {
            panic!("{name}: expected tool_finished");
        };
        assert_eq!(
            finished.outcome,
            if failed { "error" } else { "ok" },
            "{name}"
        );
        assert_eq!(
            finished.tool_call_id,
            call["tool_call_id"].as_str().unwrap(),
            "{name}"
        );
        assert_eq!(
            finished.call_key.as_deref(),
            call["call_key"].as_str(),
            "{name}"
        );

        let bytes = serde_json::to_vec(frame).unwrap();
        let session = frame["cursor"]["session"].as_str().unwrap();
        let parsed = parse_subscription_event(session, &bytes, false).unwrap();
        assert_eq!(
            parsed.cursor.unwrap().wal_seq,
            frame["cursor"]["wal_seq"].as_u64().unwrap(),
            "{name}"
        );
        // A post-tool control frame isn't a display delta or a terminal run result.
        assert!(
            parsed.display.is_none() && parsed.run_outcome.is_none(),
            "{name}"
        );
    }
}
