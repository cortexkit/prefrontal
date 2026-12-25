//! Tests of the page a session read turns into.

use crate::llm_runner_consumer::{LlmRunnerReadPage, LlmRunnerReadPagePart};
use prefrontal_base::llm_runner_consumer::service_items::{
    runner_transcript_page, RUNNER_TRANSCRIPT_TOOL_ARGUMENT_CAP_BYTES,
};
use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::{json, Value};

fn message(
    ordinal: u64,
    role: &str,
    parts: Vec<CanonicalPart>,
    created_at_ms: Option<i64>,
) -> crate::llm_runner_consumer::LlmRunnerReadPageMessage {
    crate::llm_runner_consumer::LlmRunnerReadPageMessage {
        delivery_origin: Default::default(),
        host_frame: None,
        host_frames: None,
        notice: false,
        ordinal,
        mid: None,
        role: role.to_string(),
        parts: parts.into_iter().map(Into::into).collect(),
        tool_call_ids: Default::default(),
        created_at_ms,
        completed_at_ms: None,
    }
}

#[test]
fn runner_session_page_maps_messages_tools_timestamps_and_cursor() {
    let page = runner_transcript_page(LlmRunnerReadPage {
        history_version: None,
        messages: vec![
            message(
                3,
                "user",
                vec![CanonicalPart::Text {
                    text: "question".to_string(),
                }],
                Some(1_700_000_000_003),
            ),
            message(
                4,
                "assistant",
                vec![
                    CanonicalPart::Text {
                        text: "answer".to_string(),
                    },
                    CanonicalPart::ToolCall {
                        name: "read".to_string(),
                        in_flight: None,
                        input: Value::Null,
                        state: None,
                        call_id: None,
                        started_at: None,
                    },
                    CanonicalPart::ToolResult {
                        call_id: None,
                        content: Value::String("ok".to_string()),
                        is_error: false,
                    },
                ],
                None,
            ),
            message(
                5,
                "system",
                vec![CanonicalPart::Text {
                    text: "context".to_string(),
                }],
                None,
            ),
        ],
        next_from_ordinal: Some(6),
        head: None,
        incarnation: None,
        lineage_state: Default::default(),
    });

    assert_eq!(
        page,
        json!({
            "messages": [
                {
                    "ordinal": 3,
                    "role": "user",
                    "text": "question",
                    "blockSummaries": [],
                    "parts": [{"type": "text", "text": "question"}],
                    "createdAtMs": 1_700_000_000_003i64,
                },
                {
                    "ordinal": 4,
                    "role": "assistant",
                    "text": "answer",
                    "blockSummaries": ["read"],
                    "parts": [
                        {"type": "text", "text": "answer"},
                        {
                            "type": "tool",
                            "tool": "read",
                            "arguments": "{}",
                            "argumentsTruncated": false,
                            "outputBytes": 2,
                        },
                    ],
                    "toolCalls": [{
                        "name": "read",
                        "arguments": "{}",
                        "argumentsTruncated": false,
                        "outputBytes": 2,
                    }],
                },
                {
                    "ordinal": 5,
                    "role": "system",
                    "text": "context",
                    "blockSummaries": [],
                    "parts": [{"type": "text", "text": "context"}],
                },
            ],
            "nextBeforeOrdinal": 6,
        })
    );
}

#[test]
fn broca_tool_call_page_vector_matches_opencode_shape_without_result_bodies() {
    // Shared vector: the phone app pins the same file for the Broca arm's tool rows.
    let vector: Value = serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/transcript-page/broca-tool-calls-v1.json"
    ))
    .expect("Broca tool-call page vector is valid JSON");
    let page =
        crate::llm_runner_consumer::page_from_inline_fixture(vector["brocaSessionRead"].clone())
            .expect("vector session.read reply decodes");
    let mapped = runner_transcript_page(page);

    // Two calls: two tool-name chips, two toolCalls entries carrying their
    // arguments and output sizes (results arrive in reverse order and still
    // pair with the right call by tool_call_id).
    let assistant = &mapped["messages"][1];
    assert_eq!(assistant["blockSummaries"], json!(["read", "bash"]));
    let calls = assistant["toolCalls"]
        .as_array()
        .expect("a message with calls carries toolCalls");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["arguments"], r#"{"filePath":"README.md"}"#);
    assert_eq!(calls[1]["arguments"], r#"{"command":"ls -la café"}"#);
    let bodies = vector["resultBodiesThatMustNotAppear"]
        .as_array()
        .expect("vector lists the result bodies");
    assert_eq!(calls[0]["outputBytes"], bodies[0].as_str().unwrap().len());
    assert_eq!(calls[1]["outputBytes"], bodies[1].as_str().unwrap().len());

    // No result content anywhere in the serialized page.
    let serialized = serde_json::to_string(&mapped).unwrap();
    for body in bodies {
        let body = body.as_str().unwrap();
        assert!(
            !serialized.contains(body.trim_end()),
            "result body leaked into the page: {body:?}"
        );
    }
    assert!(!serialized.contains("RESULT-BODY"));
    assert!(!serialized.contains("\"content\""));

    assert_eq!(
        mapped, vector["reply"],
        "page must match the pinned vector field for field"
    );
}

#[test]
fn unified_projection_delta_vector_row_is_the_broca_arms_real_output() {
    // The shared delta vector's tool row must be what this arm actually
    // serves, not a hand-drawn shape: feed the equivalent Broca session.read
    // reply through the real mapper and compare.
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/transcript-delta-vectors-v1.json"
    ))
    .expect("delta vectors are valid JSON");
    let expected = vectors["vectors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|vector| vector["name"] == "unified_projection_all_typed_parts_absent_mode")
        .expect("the unified projection vector exists")["reply"]["newTurns"][0]
        .clone();
    let page = crate::llm_runner_consumer::page_from_inline_fixture(json!({
        "messages": [{
            "ordinal": 45,
            "mid": "msg_new13",
            "created_at_ms": 1_787_410_104_000i64,
            "completed_at_ms": 1_787_410_109_000i64,
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "Done."},
                    {"type": "reasoning", "text": "The proof passed."},
                    {
                        "type": "tool_call",
                        "tool_call_id": "call_proof",
                        "tool_name": "read",
                        "input": {"filePath": "proof.png"},
                    },
                    {
                        "type": "tool_result",
                        "tool_call_id": "call_proof",
                        "output": "ok",
                        "is_error": false,
                    },
                    {
                        "type": "file",
                        "mime": "image/png",
                        "filename": "proof.png",
                        "byteCount": 12,
                        "attachmentId": "att_proof",
                        "width": 3,
                        "height": 2,
                    },
                    {
                        "type": "injected",
                        "text": "<system-reminder>Wake delivered.</system-reminder>",
                    },
                ],
            },
        }],
        "lineage_state": {},
    }))
    .expect("equivalent Broca reply decodes");
    let mut actual = runner_transcript_page(page)["messages"][0].clone();
    // `text` is the one synthetic field: both live arms fold the injected
    // reminder into it, the vector does not. Everything else is compared.
    assert_eq!(
        actual["text"],
        "Done.<system-reminder>Wake delivered.</system-reminder>"
    );
    let mut expected = expected;
    actual.as_object_mut().unwrap().remove("text");
    expected.as_object_mut().unwrap().remove("text");
    assert_eq!(actual, expected);
}

#[test]
fn captured_broca_tool_block_arms_mutation_proof_serve_name_args_and_error_flag_without_body() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/broca-session-read-tool-blocks-live.json"
    ))
    .expect("captured Broca fixture is valid JSON");
    let page = crate::llm_runner_consumer::page_from_inline_fixture(fixture["response"].clone())
        .expect("captured response maps to a transcript page");

    let mapped = runner_transcript_page(page);
    let turns = mapped["messages"]
        .as_array()
        .expect("mapped page carries messages");
    assert_eq!(turns[0]["ordinal"], 8);
    assert_eq!(turns[0]["text"], "");
    assert_eq!(turns[0]["blockSummaries"], json!(["read"]));
    let tool = &turns[0]["parts"][0];
    assert_eq!(tool["type"], "tool");
    assert_eq!(tool["tool"], "read");
    assert_eq!(tool["argumentsTruncated"], false);
    let arguments: Value = serde_json::from_str(
        tool["arguments"]
            .as_str()
            .expect("tool arguments ride as compact JSON text"),
    )
    .expect("uncut tool arguments remain JSON");
    assert_eq!(arguments["filePath"], ".");
    // The result in the next message pairs with this call by tool_call_id:
    // its size and error flag ride here, its body nowhere.
    let body =
        serde_json::to_string(&json!({"kind": "error", "message": "example reader unavailable"}))
            .unwrap();
    assert_eq!(tool["isError"], true);
    assert_eq!(tool["outputBytes"], body.len());
    assert_eq!(turns[0]["toolCalls"][0]["name"], "read");
    assert_eq!(turns[0]["toolCalls"][0]["outputBytes"], body.len());

    assert_eq!(turns[1]["ordinal"], 9);
    assert_eq!(turns[1]["blockSummaries"], json!([]));
    assert_eq!(turns[1]["parts"], json!([]));
    assert!(turns[1].get("toolCalls").is_none());
    assert!(
        !serde_json::to_string(&mapped)
            .unwrap()
            .contains("example reader unavailable"),
        "the error body must not ride the page"
    );
}

#[test]
fn captured_broca_tool_outage_error_serves_its_size_and_error_flag_without_new_fields() {
    use crate::broca_tool_outage_samples::{outage_error, read_answer, NEW_FIELDS};
    let page = crate::llm_runner_consumer::page_from_inline_fixture(read_answer())
        .expect("the extended tool error leaves the read decodable");
    let mapped = runner_transcript_page(page);
    let turns = mapped["messages"]
        .as_array()
        .expect("mapped page carries messages");
    let call = turns
        .iter()
        .find(|turn| turn["ordinal"] == 1)
        .expect("the call's turn is on the page");
    let tool = &call["parts"][0];
    assert_eq!(tool["tool"], "work");
    assert_eq!(tool["isError"], true);
    // The size counts the whole body, new fields included; the body itself stays off.
    let body = serde_json::to_string(&outage_error()).unwrap();
    assert_eq!(tool["outputBytes"], body.len());
    let served = serde_json::to_string(&mapped).unwrap();
    assert!(!served.contains("tool plane unavailable"));
    for field in NEW_FIELDS {
        assert!(
            !served.contains(&format!("\"{field}\"")),
            "{field} must not ride the page"
        );
    }
}

#[test]
fn provider_fallback_transcript_view_does_not_render_metadata() {
    use crate::broca_provider_fallback_samples::{self as samples, as_read_answer, captures};
    for (_, answer) in captures() {
        let page =
            crate::llm_runner_consumer::page_from_inline_fixture(as_read_answer(answer)).unwrap();
        let mapped = runner_transcript_page(page);
        let parts = mapped["messages"][1]["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0]["type"], "reasoning");
        assert_eq!(parts[1]["type"], "reasoning");
        assert_eq!(parts[2]["type"], "tool");
        assert_eq!(parts[2]["tool"], "submit_result");
        // Size of the tool's own text, not of Broca's JSON envelope around it.
        assert_eq!(parts[2]["outputBytes"], "worked".len());
        assert_eq!(
            mapped["messages"][1]["toolCalls"].as_array().unwrap().len(),
            1
        );
        assert_eq!(
            mapped["messages"][0]["parts"][0]["text"],
            "Synthetic prompt"
        );
        assert_eq!(mapped["messages"][3]["parts"][0]["text"], "done");
        samples::assert_no_fallback_text(&mapped.to_string());
    }
}

#[test]
fn broca_media_app_transcript_page_skips_media_without_dropping_turns() {
    use crate::broca_media_samples as samples;
    for (name, answer) in samples::read_answers() {
        let page = crate::llm_runner_consumer::page_from_inline_fixture(
            crate::broca_provider_fallback_samples::as_read_answer(answer),
        )
        .unwrap();
        let mapped = runner_transcript_page(page);
        assert_eq!(mapped["messages"].as_array().unwrap().len(), 6, "{name}");
        let mut person = vec![json!({"type":"text","text":"look"})];
        if name.contains("default") {
            person.push(json!({"type":"text","text":samples::PERSON_PLACEHOLDER}));
        }
        assert_eq!(mapped["messages"][2]["parts"], json!(person), "{name}");
        assert_eq!(mapped["messages"][3]["parts"][0]["type"], "tool");
        assert_eq!(mapped["messages"][3]["parts"][0]["tool"], "work");
        assert!(mapped["messages"][3]["parts"][0].get("isError").is_none());
        assert_eq!(mapped["messages"][5]["parts"][0]["text"], "seen");
        samples::assert_no_media_dump(&mapped.to_string());
    }
}

#[test]
fn broca_contract_0748_transcript_paging_ignores_opt_in_display_facts() {
    use crate::broca_contract_0748_fixtures as samples;
    let pages: Vec<_> = [samples::DEFAULT_READ, samples::DISPLAY_READ]
        .into_iter()
        .map(|bytes| {
            let page = crate::llm_runner_consumer::page_from_inline_fixture(samples::result(bytes))
                .unwrap();
            runner_transcript_page(page)
        })
        .collect();
    assert_eq!(pages[0]["messages"].as_array().unwrap().len(), 4);
    assert_eq!(pages[0]["messages"][0]["parts"][0]["text"], "hi");
    assert_eq!(pages[0]["messages"][3]["parts"][0]["text"], "answer");
    assert_eq!(pages[0], pages[1]);
}

#[test]
fn broca_media_usage_reader_does_not_invent_measurements() {
    use prefrontal_campaign::consult::query_items::TokenUsageTotals;

    let mut totals = TokenUsageTotals::default();
    let mut count = 0;
    for (_, answer) in crate::broca_media_samples::read_answers() {
        let usage = crate::llm_runner_consumer::broca_usage_from_value(
            answer["lineage_state"].get("usage"),
        );
        assert!(usage.is_none());
        totals.record(usage.as_ref());
        count += 1;
    }
    assert!(count > 0);
    assert_eq!(totals.calls, count);
    assert_eq!(totals.unmeasured, count);
    assert_eq!(totals.input, None);
    assert_eq!(totals.output, None);
    assert_eq!(totals.reasoning, None);
}

#[test]
fn provider_fallback_usage_totals_keep_unknown_reasoning() {
    use prefrontal_campaign::consult::query_items::TokenUsageTotals;

    let mut totals = TokenUsageTotals::default();
    for (_, answer) in crate::broca_provider_fallback_samples::captures() {
        let usage = crate::llm_runner_consumer::broca_usage_from_value(
            answer["lineage_state"].get("usage"),
        );
        totals.record(usage.as_ref());
    }
    assert_eq!(totals.calls, 3);
    assert_eq!(totals.unmeasured, 1);
    assert_eq!(totals.input, Some(12));
    assert_eq!(totals.cached_input, Some(80272));
    assert_eq!(totals.cache_write, Some(8));
    assert_eq!(totals.output, Some(62822));
    assert_eq!(totals.reasoning, None);
}

#[test]
fn rich_ui_stamp_app_transcript_projection_currently_omits_stamp() {
    for (_, answer) in crate::broca_rich_ui_stamp_samples::read_answers() {
        let page = crate::llm_runner_consumer::page_from_inline_fixture(answer).unwrap();
        let mapped = runner_transcript_page(page);
        let rows = mapped["messages"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1]["parts"], json!([{"type":"text","text":"answer"}]));
        assert!(rows[1].get("rich_ui").is_none());
        assert!(rows[1].get("richUi").is_none());
        assert_eq!(
            rows[1]
                .get("toolCalls")
                .and_then(Value::as_array)
                .map_or(0, Vec::len),
            0
        );
    }
}

#[test]
fn runner_parts_cap_arguments_drop_result_bodies_and_unknown_raw_kinds() {
    let large_body = "é".repeat(9_000);
    let page = runner_transcript_page(LlmRunnerReadPage {
        history_version: None,
        messages: vec![crate::llm_runner_consumer::LlmRunnerReadPageMessage {
            delivery_origin: Default::default(),
            host_frame: None,
            host_frames: None,
            notice: false,
            ordinal: 12,
            mid: Some("m12".to_string()),
            role: "tool".to_string(),
            parts: vec![
                CanonicalPart::ToolCall {
                    name: "search".to_string(),
                    in_flight: None,
                    input: json!({"query": "x".repeat(3_000)}),
                    state: None,
                    call_id: None,
                    started_at: None,
                }
                .into(),
                CanonicalPart::ToolResult {
                    call_id: None,
                    content: Value::String(large_body.clone()),
                    is_error: false,
                }
                .into(),
                CanonicalPart::ToolResult {
                    call_id: None,
                    content: Value::String(large_body.clone()),
                    is_error: true,
                }
                .into(),
                LlmRunnerReadPagePart::Unknown {
                    raw_kind: "provider_trace".to_string(),
                    raw: json!({"type": "provider_trace", "trace": "opaque"}),
                },
            ],
            tool_call_ids: Default::default(),
            created_at_ms: None,
            completed_at_ms: None,
        }],
        next_from_ordinal: None,
        head: None,
        incarnation: None,
        lineage_state: Default::default(),
    });

    let turn = &page["messages"][0];
    // Tool names only: no result summaries and no entry for the unknown part.
    assert_eq!(turn["blockSummaries"], json!(["search"]));
    let parts = turn["parts"]
        .as_array()
        .expect("unified page carries parts");
    // A part core doesn't recognize is left out, never shown as the
    // assistant's text: it may be a host part this reader can't identify.
    assert_eq!(parts.len(), 1);
    assert_eq!(
        parts[0]["arguments"].as_str().unwrap().len(),
        RUNNER_TRANSCRIPT_TOOL_ARGUMENT_CAP_BYTES
    );
    assert_eq!(parts[0]["argumentsTruncated"], true);
    // The first result answers the only call; the second answers nothing on
    // this page and is dropped.
    assert_eq!(parts[0]["outputBytes"], large_body.len());
    assert!(parts[0].get("isError").is_none());
    assert_eq!(turn["toolCalls"][0]["argumentsTruncated"], true);
    assert_eq!(turn["toolCalls"][0]["arguments"], parts[0]["arguments"]);
    assert!(!serde_json::to_string(&page).unwrap().contains("é"));
    assert!(!serde_json::to_string(&page).unwrap().contains("opaque"));
}

#[test]
fn runner_page_carries_last_run_terminal_and_omits_when_absent() {
    use crate::llm_runner_consumer::{
        LlmRunnerLineageError, LlmRunnerLineageRunState, LlmRunnerLineageState,
    };

    // A lineage with a terminal outcome rides the page as lastRun: this is
    // what lets the phone render "the most recent run ended: superseded"
    // instead of a transcript that just stops.
    let page = runner_transcript_page(LlmRunnerReadPage {
        history_version: None,
        messages: vec![message(
            1,
            "assistant",
            vec![CanonicalPart::Text {
                text: "partial".to_string(),
            }],
            None,
        )],
        next_from_ordinal: None,
        head: None,
        incarnation: None,
        lineage_state: LlmRunnerLineageState {
            last_run_id: Some("run_42".to_string()),
            pause_reason: None,
            state: Some(LlmRunnerLineageRunState::Interrupted),
            reason: Some("superseded".to_string()),
            error: None,
            usage: None,
        },
    });
    assert_eq!(
        page.get("lastRun"),
        Some(&json!({
            "lastRunId": "run_42",
            "state": "interrupted",
            "reason": "superseded",
        }))
    );

    // No lineage at all: the key is ABSENT, never an empty object (a
    // present-but-empty lastRun would read as "a run with no properties").
    let empty = runner_transcript_page(LlmRunnerReadPage {
        history_version: None,
        messages: vec![],
        next_from_ordinal: None,
        head: None,
        incarnation: None,
        lineage_state: Default::default(),
    });
    assert!(empty.get("lastRun").is_none());

    // Partial lineage (id but no terminal yet): only present fields ride.
    let partial = runner_transcript_page(LlmRunnerReadPage {
        history_version: None,
        messages: vec![],
        next_from_ordinal: None,
        head: None,
        incarnation: None,
        lineage_state: LlmRunnerLineageState {
            last_run_id: Some("run_43".to_string()),
            pause_reason: None,
            state: None,
            reason: None,
            error: None,
            usage: None,
        },
    });
    assert_eq!(
        partial.get("lastRun"),
        Some(&json!({ "lastRunId": "run_43" }))
    );

    let failed = runner_transcript_page(LlmRunnerReadPage {
        history_version: None,
        messages: vec![],
        next_from_ordinal: None,
        head: None,
        incarnation: Some("lineage-failed".to_string()),
        lineage_state: LlmRunnerLineageState {
            last_run_id: Some("run_44".to_string()),
            pause_reason: None,
            state: Some(LlmRunnerLineageRunState::Error),
            reason: Some("provider_failed".to_string()),
            error: Some(LlmRunnerLineageError {
                class: "transient".to_string(),
                message: "upstream timed out".to_string(),
                credential_id: None,
                status: Some(503),
                retry_after_secs: Some(12.0),
                provider_code: Some("upstream_timeout".to_string()),
                provider_subcode: None,
                resets_at_ms: None,
                resets_at_source: None,
                limit_window: None,
                account_ref: None,
            }),
            usage: None,
        },
    });
    assert_eq!(
        failed.pointer("/lastRun/error"),
        Some(&json!({
            "class": "transient",
            "retryAfterSecs": 12.0,
        }))
    );
}

#[test]
fn mutation_proof_unified_runner_projection_carries_reasoning_tool_file_and_injected_parts() {
    let page = runner_transcript_page(LlmRunnerReadPage {
        history_version: None,
        messages: vec![crate::llm_runner_consumer::LlmRunnerReadPageMessage {
            delivery_origin: Default::default(),
            host_frame: None,
            host_frames: None,
            notice: false,
            ordinal: 3,
            mid: Some("m3".to_string()),
            role: "assistant".to_string(),
            parts: vec![
                CanonicalPart::Text {
                    text: "visible".to_string(),
                }
                .into(),
                CanonicalPart::Reasoning {
                    text: "because".to_string(),
                }
                .into(),
                CanonicalPart::ToolCall {
                    name: "read".to_string(),
                    in_flight: None,
                    input: json!({"filePath": "README.md"}),
                    state: None,
                    call_id: None,
                    started_at: None,
                }
                .into(),
                CanonicalPart::ToolResult {
                    call_id: None,
                    content: json!("ok"),
                    is_error: false,
                }
                .into(),
                LlmRunnerReadPagePart::Injected {
                    text: "<system-reminder>hide me</system-reminder>".to_string(),
                },
                LlmRunnerReadPagePart::File {
                    part_index: 5,
                    raw: json!({
                        "type": "file",
                        "mime": "image/png",
                        "filename": "proof.png",
                        "byteCount": 12,
                        "width": 3,
                        "height": 2,
                    }),
                },
            ],
            tool_call_ids: Default::default(),
            created_at_ms: None,
            completed_at_ms: None,
        }],
        next_from_ordinal: None,
        head: None,
        incarnation: None,
        lineage_state: Default::default(),
    });

    let parts = page["messages"][0]["parts"]
        .as_array()
        .expect("the unified row always carries typed parts");
    assert_eq!(
        parts.iter().map(|part| &part["type"]).collect::<Vec<_>>(),
        vec!["text", "reasoning", "tool", "injected", "file"]
    );
    assert_eq!(parts[1]["text"], "because");
    assert_eq!(parts[2]["outputBytes"], 2);
    assert_eq!(
        parts[3]["text"],
        "<system-reminder>hide me</system-reminder>"
    );
    assert_eq!(parts[4]["width"], 3);
    assert_eq!(page["messages"][0]["files"][0]["partIndex"], 5);
}
