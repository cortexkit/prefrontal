use crate::work_view_render::render_show_with_transcript;
use crate::work_view_render::transcript::compact_duration;
use crate::work_view_render::transcript::key_argument;
use crate::work_view_render::transcript::render;
use crate::work_view_render::transcript::render_for_item;
use crate::work_view_render::transcript::render_message;
use crate::work_view_render::transcript::MESSAGE_PAGE_CHARS;
use serde_json::json;
use serde_json::Value;
use std::cell::Cell;

#[test]
fn broca_tool_routes_1128_work_show_pairs_calls_and_preserves_full_results() {
    use crate::llm_runner_consumer::{
        full_message::message_page, parse_envelope, read_page_from_wire_value,
    };

    let complete = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/session_read.reply.json"
    ));
    let interrupted = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/interrupted_session_read.reply.json"
    ));
    let answered_error = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/session_read_answered_error.reply.json"
    ));
    let read =
        |bytes| read_page_from_wire_value(parse_envelope("session.read", bytes).unwrap()).unwrap();

    let page = read(complete.as_slice());
    let full = message_page(&page.messages, 2).unwrap();
    let parts = &full["messages"][0]["parts"];
    assert_eq!(
        parts[0]["arguments"],
        json!({"path":"notes.txt","machine":"laptop"})
    );
    assert_eq!(parts[0]["content"], "file contents\nRan on laptop.");
    assert_eq!(parts[2]["isError"], true);
    assert_eq!(
        serde_json::from_str::<Value>(parts[2]["content"].as_str().unwrap()).unwrap()["code"],
        "outcome_unknown"
    );
    let full = render_message(&full, "wi_routes", 2, 0, "").unwrap();
    assert!(
        full.contains("output: file contents\nRan on laptop."),
        "{full}"
    );

    let summary = crate::manager_runtime::runner_transcript_page(page);
    assert_eq!(
        summary["messages"][1]["parts"][0]["outputBytes"],
        "file contents\nRan on laptop.".len()
    );
    let compact = render_for_item(&summary, 0, "wi_routes");
    assert!(compact.text().contains("[4] A: done"));
    assert!(!compact.text().contains("Ran on laptop."));
    assert!(compact.running_tool.is_none());

    let page = read(interrupted.as_slice());
    let full = message_page(&page.messages, 2).unwrap();
    let unsent = &full["messages"][0]["parts"][1];
    assert_eq!(unsent["isError"], true);
    assert!(unsent["content"]
        .as_str()
        .unwrap()
        .contains("the run was interrupted before this call was dispatched"));
    let summary = crate::manager_runtime::runner_transcript_page(page);
    assert_eq!(summary["messages"][1]["parts"][1]["isError"], true);
    assert!(render_for_item(&summary, 0, "wi_routes")
        .running_tool
        .is_none());

    let page = read(answered_error.as_slice());
    let full = message_page(&page.messages, 2).unwrap();
    let result = &full["messages"][0]["parts"][0];
    assert_eq!(result["isError"], true);
    let body: Value = serde_json::from_str(result["content"].as_str().unwrap()).unwrap();
    assert_eq!(body["code"], "permission_denied");
    assert_eq!(body["detail"], r#"{"path":"notes.txt"}"#);
    assert_eq!(
        body["message"],
        "The target could not read the notes.\n\nRan on laptop."
    );
    let summary = crate::manager_runtime::runner_transcript_page(page);
    assert_eq!(summary["messages"][1]["parts"][0]["isError"], true);
    let compact = render_for_item(&summary, 0, "wi_routes");
    assert!(compact.text().contains("[4] A: done"));
    assert!(!compact.text().contains("Ran on laptop."));
    assert!(compact.running_tool.is_none());
}

#[test]
fn host_parts_0846_work_show_excludes_transcript_host_parts_from_assistant_words() {
    use crate::runtime_tests::runner::llm_runner_consumer_host_parts_0846 as samples;

    let page = crate::llm_runner_consumer::read_page_from_wire_value(samples::page(4)).unwrap();
    let summary = crate::manager_runtime::runner_transcript_page(page);
    let text = render_for_item(&summary, 0, "wi_host_parts").text();
    assert!(text.contains("[4] A:"));
    assert!(!text.contains(&samples::marker(4)), "{text}");
    assert!(!text.contains('\u{2060}'), "{text}");
    assert!(text.contains("The model's reply."), "{text}");
    let full = render_message(&summary, "wi_host_parts", 4, 0, "").unwrap();
    assert!(full.contains("[4] assistant"));
    assert!(!full.contains(&samples::marker(4)), "{full}");
    assert!(!full.contains('\u{2060}'), "{full}");
    assert!(full.contains("The model's reply."), "{full}");
}

#[test]
fn host_parts_0846_work_show_excludes_host_marked_text() {
    let page = json!({"messages":[{"ordinal":4,"role":"assistant","parts":[
        {"type":"text","text":"Host bookkeeping","host":true,"host_code":"server_fallback"},
        {"type":"text","text":"Model reply"}
    ]}]});
    let compact = render_for_item(&page, 0, "wi_host_parts").text();
    let full = render_message(&page, "wi_host_parts", 4, 0, "").unwrap();
    for rendered in [compact, full] {
        assert!(rendered.contains("Model reply"), "{rendered}");
        assert!(!rendered.contains("Host bookkeeping"), "{rendered}");
    }
}

fn composite(state: &str) -> Value {
    json!({"item":{"id":"wi_x","title":"worker","status":"open"},
    "newestExecutionId":"bg_new", "executions":[
        {"backgroundTaskId":"bg_old","sessionId":"ses_old","state":"running"},
        {"backgroundTaskId":"bg_new","sessionId":"ses_worker","state":state,
            "lastActivity":{"atMs":1000}, "lastToolCall":{"name":"stale"}}
    ]})
}

#[test]
fn transcript_ask_call_shows_question_and_options_from_string_or_object_input() {
    for input in [
        json!({"question":"May I relax the security fence?","options":["keep fence","relax fence"]}),
        json!({"question":"May I relax the security fence?","options":["keep fence","relax fence"]}).to_string().into(),
    ] {
        let page = json!({"messages":[{"ordinal":9,"role":"assistant","parts":[
            {"type":"tool","tool":"ask","arguments":input,"outputBytes":684}
        ]}]});
        let text = render_for_item(&page, 0, "wi_x").text();
        assert!(text.contains("T: ask question: May I relax the security fence?"), "{text}");
        assert!(text.contains("options: \"keep fence\", \"relax fence\""), "{text}");
        assert!(text.contains("684 bytes"), "{text}");
    }
}

#[test]
fn transcript_long_ask_links_to_full_question_and_options() {
    let question = "Security decision ".repeat(50);
    let input = json!({"question":question,"options":["keep fence","relax fence"]});
    let page = json!({"messages":[{"ordinal":9,"role":"assistant","parts":[
        {"type":"tool","tool":"ask","arguments":input.to_string(),"outputBytes":684}
    ]}]});
    let text = render_for_item(&page, 0, "wi_x").text();
    assert!(text.len() < 500, "{text}");
    assert!(
        text.contains(
            "[truncated; full text: work(action=\"show\", id=\"wi_x\", transcript_message=9)]"
        ),
        "{text}"
    );
    let full = render_message(&page, "wi_x", 9, 0, "").unwrap();
    assert!(full.contains(&question), "{full}");
    assert!(
        full.contains("keep fence") && full.contains("relax fence"),
        "{full}"
    );
}

#[tokio::test]
async fn transcript_zero_keeps_delivery_completion_artifact_pointers() {
    let reads = Cell::new(0);
    let mut value = composite("completed");
    value["deliveryReview"] =
        json!("[COMPLETION ARTIFACTS]\n  kind: stderr · 11 bytes · /var/tmp/worker/stderr.log");
    let input = json!({"value":value,"transcript":0,"now_ms":3000});
    let reply = render_show_with_transcript(&input, |_| {
        reads.set(reads.get() + 1);
        async { Err("transcript should not be read for a zero page".to_string()) }
    })
    .await
    .unwrap();
    let rendered = reply["rendered_text"].as_str().unwrap();
    assert_eq!(reads.get(), 0);
    assert!(rendered.contains("[COMPLETION ARTIFACTS]"), "{rendered}");
    assert!(
        rendered.contains("/var/tmp/worker/stderr.log"),
        "{rendered}"
    );
}

#[tokio::test]
async fn show_reads_one_page_and_renders_paired_a_t_n_stable_indices() {
    let reads = Cell::new(0);
    let input = json!({"value":composite("running"),"transcript":20,"now_ms":3000});
    let reply = render_show_with_transcript(&input, |request| {
        reads.set(reads.get() + 1);
        assert_eq!(request, json!({"session":"ses_worker","limit":20}));
        async {
            Ok(json!({"messages":[
                {"ordinal":500,"role":"assistant","createdAtMs":2000,"parts":[
                    {"type":"tool","content":"ok","byteCount":2},
                    {"type":"injected","text":"notice"},
                    {"type":"tool","tool":"bash","arguments":"{\"command\":\"bun test\"}"}]},
                {"ordinal":499,"role":"user","parts":[{"type":"text","text":"hidden"}]},
                {"ordinal":498,"role":"assistant","createdAtMs":1000,"parts":[
                    {"type":"text","text":"Working"},
                    {"type":"reasoning","text":"private"},
                    {"type":"tool","tool":"read","arguments":"{\"path\":\"a.ts\"}"}]}
            ]}))
        }
    })
    .await
    .unwrap();
    let text = reply["rendered_text"].as_str().unwrap();
    assert_eq!(reads.get(), 1);
    assert!(
        text.contains("now: in tool bash for 1s · bun test"),
        "{text}"
    );
    assert!(text.ends_with("[498] A: Working\n[498] T: read a.ts → 2 bytes\n[500] N: notice\n[500] T: bash bun test → running 1s"), "{text}");
    assert!(
        !text.contains("hidden") && !text.contains("private") && !text.contains("U:"),
        "{text}"
    );
}

#[tokio::test]
async fn work_show_transcript_budget_keeps_text_and_structured_indices_in_sync() {
    use crate::delivery_review::TOOL_REPLY_BYTE_LIMIT;

    let input = json!({"value":composite("completed"),"transcript":5,"now_ms":3000});
    let result = render_show_with_transcript(&input, |_| async {
        Ok(json!({"messages":[
            {"ordinal":3,"role":"assistant","parts":[{"type":"text","text":"short"}]},
            {"ordinal":4,"role":"assistant","parts":[
                {"type":"text","text":"the second message"},
                {"type":"injected","text":"\"".repeat(TOOL_REPLY_BYTE_LIMIT / 2)}
            ]}
        ]}))
    })
    .await
    .unwrap();
    let text = result["rendered_text"].as_str().unwrap();
    assert!(text.contains("[3] A: short"));
    assert!(!text.contains("[4]"));
    assert_eq!(
        result["transcript"],
        json!([{"index":3,"role":"assistant","summary":"short"}])
    );
    assert_eq!(result["transcript_omitted"], 1);
}

#[test]
fn transcript_stable_numbering_is_independent_of_order_and_newer_messages() {
    for anchor in [499_i64, 1_i64 << 52] {
        for reversed in [false, true] {
            let mut messages = (0..20)
                .map(|n| {
                    json!({"ordinal":anchor-19+n,
                "role":if n%2 == 0 {"user"} else {"assistant"},
                "parts":[{"type":"text","text":format!("message-{n}")}]})
                })
                .collect::<Vec<_>>();
            if reversed {
                messages.reverse();
            }
            let page = json!({"messages":messages,"nextBeforeOrdinal":anchor-20});
            let text = render(&page, 0).text();
            assert_eq!(
                text.lines().next(),
                Some(format!("[{}] A: message-1", anchor - 18).as_str())
            );
            assert_eq!(
                text.lines().last(),
                Some(format!("[{anchor}] A: message-19").as_str())
            );
            assert_eq!(text.lines().count(), 10);
            let mut appended = page.clone();
            appended["messages"].as_array_mut().unwrap().push(json!({"ordinal":anchor + 1,"role":"assistant","parts":[{"type":"text","text":"newest"}]}));
            assert!(render(&appended, 0)
                .text()
                .contains(&format!("[{}] A: message-1", anchor - 18)));
        }
    }
}

#[test]
fn work_show_transcript_orders_numeric_ordinals_across_decimal_boundaries() {
    for latest in [10, 100] {
        let page = json!({"messages": [
            {"ordinal": latest, "role": "assistant", "createdAtMs": 1_000, "parts": [{"type": "text", "text": "new"}]},
            {"ordinal": latest - 1, "role": "assistant", "createdAtMs": 1_000, "parts": [{"type": "text", "text": "old"}]}
        ]});
        assert_eq!(
            render(&page, 2_000).text(),
            format!("[{}] A: old\n[{latest}] A: new", latest - 1)
        );
    }
}

#[test]
fn transcript_pairs_interleaved_calls_by_call_key_when_results_finish_in_reverse_order() {
    let page = json!({"messages":[
        {"ordinal":0,"role":"assistant","parts":[{"type":"tool","tool":"read","call_key":"a","arguments":"{\"path\":\"a.rs\"}"}]},
        {"ordinal":1,"role":"assistant","parts":[{"type":"tool","tool":"edit","call_key":"b","arguments":"{\"path\":\"b.rs\"}"}]},
        {"ordinal":2,"role":"tool","parts":[{"type":"tool","call_key":"b","content":"no match\nsecond","isError":true,"byteCount":15}]},
        {"ordinal":3,"role":"tool","parts":[{"type":"tool","call_key":"a","content":"ok","byteCount":2}]}
    ]});
    let rendered = render(&page, 0);
    assert_eq!(
        rendered.text(),
        "[0] T: read a.rs → 2 bytes\n[1] T: edit b.rs → error: no match… [truncated; full text: work(action=\"show\", id=\"?\", transcript_message=2)]"
    );
    assert!(render_message(&page, "?", 2, 0, "")
        .unwrap()
        .contains("no match\nsecond"));
    assert!(rendered.running_tool.is_none());
}

#[test]
fn transcript_unknown_call_key_does_not_consume_a_different_keyed_call() {
    let page = json!({"messages":[{"ordinal":0,"role":"assistant","createdAtMs":0,"parts":[
        {"type":"tool","tool":"read","call_key":"a"},
        {"type":"tool","call_key":"outside-page","content":"wrong","byteCount":5}
    ]}]});
    assert_eq!(render(&page, 1000).text(), "[0] T: read → running 1s");
}

#[test]
fn transcript_only_the_newest_message_can_supply_a_running_tool() {
    let page = json!({"messages":[
        {"ordinal":1,"role":"assistant","parts":[{"type":"tool","tool":"old"}]},
        {"ordinal":2,"role":"user","parts":[{"type":"text","text":"newest"}]}
    ]});
    let rendered = render(&page, 0);
    assert_eq!(rendered.text(), "[1] T: old → running 0s");
    assert!(rendered.running_tool.is_none());
}

#[tokio::test]
async fn show_renders_stored_opencode_and_broca_page_shapes_through_the_same_reader() {
    let broca: Value = serde_json::from_str(include_str!(
        "../../../../prefrontal-core-module/tests/fixtures/transcript-page/broca-tool-calls-v1.json"
    ))
    .unwrap();
    // The captured Broca page has its keyed results folded into the calls already.
    // OpenCode pages arrive newest first with status and outputBytes on the call.
    let opencode = json!({"messages":[
        {"ordinal":500,"role":"assistant","parts":[
            {"type":"text","text":"Working"},{"type":"injected","text":"notice"},
            {"type":"tool","tool":"read","status":"completed","outputBytes":2,"arguments":"{\"path\":\"a.ts\"}"}]},
        {"ordinal":499,"role":"user","parts":[{"type":"text","text":"hidden"}]}
    ]});
    for (substrate, page) in [("opencode", opencode), ("broca", broca["reply"].clone())] {
        let mut value = composite("completed");
        value["executions"][1]["substrate"] = json!(substrate);
        let reply = render_show_with_transcript(
            &json!({"value":value,"transcript":20,"now_ms":0}),
            |request| {
                assert_eq!(request, json!({"session":"ses_worker","limit":20}));
                let page = page.clone();
                async move { Ok(page) }
            },
        )
        .await
        .unwrap();
        let text = reply["rendered_text"].as_str().unwrap();
        assert!(
            text.contains(" A: ") && text.contains(" T: "),
            "{substrate}: {text}"
        );
        assert!(text.contains(" bytes") && !text.contains(" U: "), "{text}");
        assert!(!text.contains("now: in tool"), "{text}");
        if substrate == "opencode" {
            assert!(
                text.ends_with("[500] A: Working\n[500] N: notice\n[500] T: read a.ts → 2 bytes"),
                "{text}"
            );
        }
    }
}

#[tokio::test]
async fn show_without_transcript_reads_limit_one_and_completed_or_errored_calls_do_not_run() {
    for (part, running, outcome) in [
        (
            json!({"type":"tool","tool":"read","arguments":"{}"}),
            true,
            "running 1m 1s",
        ),
        (
            json!({"type":"tool","tool":"read","outputBytes":0}),
            false,
            "0 bytes",
        ),
        (
            json!({"type":"tool","tool":"read","status":"error","isError":true,"error":"failed\nsecond"}),
            false,
            "error: failed… [truncated; full text: work(action=\"show\", id=\"wi_x\", transcript_message=0)]",
        ),
        (
            json!({"type":"tool","tool":"read","status":"completed"}),
            false,
            "no output",
        ),
        (
            json!({"type":"tool","tool":"read","status":"pending","outputBytes":10}),
            true,
            "running 1m 1s",
        ),
    ] {
        for count in [0, 1] {
            let reply = render_show_with_transcript(&json!({"value":composite("running"),"transcript":count,"now_ms":62000}), |request| {
                assert_eq!(request, json!({"session":"ses_worker","limit":1}));
                async { Ok(json!({"messages":[{"ordinal":0,"role":"assistant","createdAtMs":1000,"parts":[part]}]})) }
            }).await.unwrap();
            let text = reply["rendered_text"].as_str().unwrap();
            assert_eq!(text.contains("now: in tool read"), running, "{text}");
            assert_eq!(text.contains("[0] T:"), count > 0, "{text}");
            if count > 0 {
                assert!(text.ends_with(outcome), "{text}");
            }
            if !running {
                assert!(
                    text.contains("now: idle since 1970-01-01T00:00:01Z"),
                    "{text}"
                );
            }
        }
    }
}

#[tokio::test]
async fn show_page_errors_preserve_header_and_only_print_when_requested() {
    for page in [
        Err("missing session file".into()),
        Ok(json!({"ok":false,"error":{"message":"missing session file"}})),
        Ok(json!({"emptyReason":"missing session file"})),
    ] {
        for count in [0, 20] {
            let mut value = composite("running");
            value["runningTool"] = json!({"name":"fabricated","startedAtMs":0});
            let reply = render_show_with_transcript(
                &json!({"value":value,"transcript":count,"now_ms":0,
                "runningTool":{"name":"fabricated","startedAtMs":0}}),
                |_| async { page.clone() },
            )
            .await
            .unwrap();
            let text = reply["rendered_text"].as_str().unwrap();
            assert!(text.starts_with("wi_x · worker · running"), "{text}");
            assert!(!text.contains("now: in tool"), "{text}");
            assert_eq!(
                text.contains("transcript unavailable: missing session file"),
                count > 0,
                "{text}"
            );
        }
    }
}

#[tokio::test]
async fn show_flags_running_and_held_latest_calls_only_after_an_hour() {
    let start = 1_000;
    for status in ["running", "held", "completed", "error"] {
        for elapsed in [3_600_000, 8 * 3_600_000] {
            for newer_message in [false, true] {
                let mut messages = vec![json!({"ordinal":0,"role":"assistant","createdAtMs":start,
                    "parts":[{"type":"tool","tool":"ask","status":status}]})];
                if newer_message {
                    messages.push(json!({"ordinal":1,"role":"assistant","createdAtMs":start+1,
                        "parts":[{"type":"text","text":"Continuing"}]}));
                }
                let reply = render_show_with_transcript(
                    &json!({"value":composite("running"),"now_ms":start+elapsed}),
                    |_| async { Ok(json!({"messages":messages})) },
                )
                .await
                .unwrap();
                let text = reply["rendered_text"].as_str().unwrap();
                let expected =
                    !newer_message && elapsed > 3_600_000 && matches!(status, "running" | "held");
                assert_eq!(
                    text.contains("open tool call: ask · 8h"),
                    expected,
                    "{text}"
                );
            }
        }
    }
    let reply = render_show_with_transcript(
        &json!({"value":composite("running"),"now_ms":start+8*3_600_000}),
        |_| async {
            Ok(
                json!({"messages":[{"ordinal":0,"role":"assistant","createdAtMs":start,
            "parts":[{"type":"tool","tool":"ask","status":"held"},
                     {"type":"tool","tool":"read","status":"completed"}]}]}),
            )
        },
    )
    .await
    .unwrap();
    assert!(!reply["rendered_text"]
        .as_str()
        .unwrap()
        .contains("open tool call:"));
}

#[tokio::test]
async fn show_native_error_tool_part_renders_first_line_without_running_or_in_tool() {
    let reply = render_show_with_transcript(
        &json!({"value":composite("completed"),"transcript":20,"now_ms":0}),
        |_| async {
            Ok(
                json!({"messages":[{"ordinal":1_i64 << 52,"role":"assistant","parts":[{
                    "type":"tool","tool":"bash","status":"error","isError":true,
                    "arguments":"{\"command\":\"bad command\"}","error":"permission denied\ntrace"
                }]}]}),
            )
        },
    )
    .await
    .unwrap();
    let text = reply["rendered_text"].as_str().unwrap();
    assert!(
        text.ends_with("[4503599627370496] T: bash bad command → error: permission denied… [truncated; full text: work(action=\"show\", id=\"wi_x\", transcript_message=4503599627370496)]"),
        "{text}"
    );
    assert!(
        !text.contains("running") && !text.contains("now: in tool") && !text.contains("trace"),
        "{text}"
    );
}

#[tokio::test]
async fn show_limits_page_skips_terminal_reads_and_handles_missing_executions_and_sessions() {
    for count in [1, 20, 101, u64::MAX] {
        render_show_with_transcript(
            &json!({"value":composite("completed"),"transcript":count,"now_ms":0}),
            |request| {
                assert_eq!(request["limit"], json!(count.clamp(1, 100)));
                async { Ok(json!({"messages":[]})) }
            },
        )
        .await
        .unwrap();
    }
    render_show_with_transcript(
        &json!({"value":composite("completed"),"now_ms":0}),
        |_| async {
            panic!("a terminal execution without a requested transcript must not read a page")
        },
    )
    .await
    .unwrap();
    for (value, reason) in [
        (json!({"executions":[]}), "no execution found"),
        (json!({"executions":[{"state":"running"}]}), "no session"),
    ] {
        let reply = render_show_with_transcript(
            &json!({"value":value,"transcript":20,"now_ms":0}),
            |_| async { panic!("no session means no page read") },
        )
        .await
        .unwrap();
        assert!(reply["rendered_text"]
            .as_str()
            .unwrap()
            .ends_with(&format!("transcript unavailable: {reason}")));
    }
}

#[test]
fn transcript_argument_selection_truncation_and_duration_match_the_harness() {
    for (args, expected) in [
        ("{\"query\":\"q\",\"path\":\"p\"}", Some("p")),
        ("{\"path\":\"  \",\"filePath\":\"f\"}", Some("f")),
        ("{\"z\":\"first\",\"a\":\"second\"}", Some("first")),
        ("[\"first\",\"second\"]", Some("first")),
        ("{}", None),
        ("null", None),
        ("{cut", None),
    ] {
        assert_eq!(
            key_argument(&json!({"arguments":args})).as_deref(),
            expected
        );
    }
    assert_eq!(
        key_argument(&json!({"arguments":format!("{{\"command\":\"{}\"}}", "x".repeat(100))})),
        Some("x".repeat(60))
    );
    for (ms, expected) in [
        (-1, "0s"),
        (59999, "59s"),
        (60000, "1m"),
        (61000, "1m 1s"),
        (3599000, "59m 59s"),
        (3600000, "1h"),
        (3660000, "1h 1m"),
        (86400000, "24h"),
    ] {
        assert_eq!(compact_duration(ms), expected);
    }
    let long = "é".repeat(301);
    assert_eq!(render(&json!({"messages":[{"ordinal":0,"role":"assistant","parts":[{"type":"text","text":long}]}]}),0).text(),
        format!("[0] A: {}… [truncated; full text: work(action=\"show\", id=\"?\", transcript_message=0)]", "é".repeat(300)));
    assert_eq!(
        render(&json!({"messages":[]}), 0).text(),
        "transcript unavailable: no messages"
    );
}

#[tokio::test]
async fn show_transcript_follows_notice_header_evidence_build_output_and_package() {
    let mut value = composite("completed");
    value["degradedNotice"] = json!("degraded notice");
    value["delivery"] = json!({"mutationEvidence":[{"control":"changed one character","expected_red":"byte_pin","captured_output":"test byte_pin ... FAILED","applied_evidence":"src/a.rs | 1 +","outcome":"reddened"}]});
    value["deliveryReview"] = json!("package bytes\nunchanged");
    value["executions"][1]["buildOutputRemoved"] =
        json!({"bytes":100,"entries":[{"path":"target","bytes":100}]});
    let reply = render_show_with_transcript(&json!({"value":value,"transcript":1,"now_ms":0}), |_| async {
        Ok(json!({"messages":[{"ordinal":0,"role":"assistant","parts":[{"type":"text","text":"done"}]}]}))
    }).await.unwrap();
    let text = reply["rendered_text"].as_str().unwrap();
    let positions = [
        "degraded notice",
        "wi_x",
        "EVIDENCE",
        "build output removed",
        "package bytes\nunchanged",
        "[0] A: done",
    ]
    .map(|needle| text.find(needle).unwrap());
    assert!(positions.windows(2).all(|pair| pair[0] < pair[1]), "{text}");
    assert_eq!(text.matches("degraded notice").count(), 1);
}

#[tokio::test]
async fn show_long_message_lists_full_read_marker_and_reads_verbatim_by_stable_index() {
    let long = format!("  proposal\n{}\nend of proposal  ", "é🧠".repeat(6_000));
    let input = "{\"command\":\"full command\",\"extra\":\"input not in the summary\"}";
    let page = json!({"messages":[{"ordinal":17,"role":"assistant","parts":[
        {"type":"text","text":long},
        {"type":"tool","tool":"bash","arguments":input}
    ]}]});
    let listed = render_show_with_transcript(
        &json!({"value":composite("completed"),"transcript":1,"now_ms":0}),
        |_| {
            let page = page.clone();
            async move { Ok(page) }
        },
    )
    .await
    .unwrap();
    let text = listed["rendered_text"].as_str().unwrap();
    assert!(
        text.contains(
            "… [truncated; full text: work(action=\"show\", id=\"wi_x\", transcript_message=17)]"
        ),
        "{text}"
    );
    assert!(!text.contains("end of proposal"));
    let full = render_show_with_transcript(
        &json!({"value":composite("completed"),"transcript_message":17,"now_ms":0}),
        |request| {
            assert_eq!(request, json!({"session":"ses_worker","messageOrdinal":17}));
            let page = page.clone();
            async move { Ok(page) }
        },
    )
    .await
    .unwrap();
    assert_eq!(
        full["rendered_text"]
            .as_str()
            .unwrap()
            .split_once('\n')
            .unwrap()
            .1,
        format!("{long}\nT: bash\ninput: {input}")
    );
    assert!(!full["rendered_text"]
        .as_str()
        .unwrap()
        .contains("wi_x · worker"));
}

#[tokio::test]
async fn show_reads_the_ordinal_printed_by_the_transcript_listing() {
    let message = json!({
        "ordinal": 10,
        "role": "assistant",
        "parts": [{"type": "text", "text": "the listed message"}],
    });
    let listed = render_show_with_transcript(
        &json!({"value":composite("running"),"transcript":1,"now_ms":0}),
        |request| {
            assert_eq!(request, json!({"session":"ses_worker","limit":1}));
            let message = message.clone();
            async move { Ok(json!({"messages":[message]})) }
        },
    )
    .await
    .unwrap();
    let listing = listed["rendered_text"].as_str().unwrap();
    assert!(listing.contains("[10] A: the listed message"), "{listing}");
    let index = listing
        .lines()
        .find_map(|line| {
            let (ordinal, content) = line.strip_prefix('[')?.split_once("] A: ")?;
            (content == "the listed message").then(|| ordinal.parse::<i64>().ok())?
        })
        .expect("the rendered listing exposes its stored ordinal");

    let full = render_show_with_transcript(
        &json!({"value":composite("completed"),"transcript_message":index,"now_ms":0}),
        |request| {
            assert_eq!(
                request,
                json!({"session":"ses_worker","messageOrdinal":index})
            );
            let message = message.clone();
            async move { Ok(json!({"messages":[message]})) }
        },
    )
    .await
    .unwrap();
    assert!(full["rendered_text"]
        .as_str()
        .unwrap()
        .contains("the listed message"));
}

#[tokio::test]
async fn show_message_pages_across_character_cap_without_losing_unicode_or_tool_input() {
    let text = format!(
        "{}🧠{}",
        "a".repeat(MESSAGE_PAGE_CHARS - 1),
        "b".repeat(MESSAGE_PAGE_CHARS)
    );
    let arguments = format!("{{\"prompt\":\"{}\"}}", "z".repeat(10_001));
    let page = json!({"messages":[{"ordinal":9,"role":"assistant","parts":[
        {"type":"text","text":text},{"type":"tool","tool":"ask","arguments":arguments}
    ]}]});
    let expected = format!("{text}\nT: ask\ninput: {arguments}");
    let mut recovered = String::new();
    for offset in [0, MESSAGE_PAGE_CHARS, MESSAGE_PAGE_CHARS * 2] {
        let full = render_show_with_transcript(&json!({"value":composite("completed"),"transcript_message":9,"offset":offset,"now_ms":0}), |request| {
            assert_eq!(request["messageOrdinal"], 9);
            let page = page.clone(); async move { Ok(page) }
        }).await.unwrap();
        let rendered = full["rendered_text"].as_str().unwrap();
        let content = rendered.split_once('\n').unwrap().1;
        let end = (offset + MESSAGE_PAGE_CHARS).min(expected.chars().count());
        if end < expected.chars().count() {
            let (chunk, continuation) = content.split_once("\ncontinue with ").unwrap();
            assert_eq!(chunk.chars().count(), MESSAGE_PAGE_CHARS);
            assert_eq!(continuation, format!("transcript_message=9, offset={end}: work(action=\"show\", id=\"wi_x\", transcript_message=9, offset={end})"));
            recovered.push_str(chunk);
        } else {
            assert!(!content.contains("continue with"));
            recovered.push_str(content);
        }
    }
    assert_eq!(recovered, expected);
    let error = render_message(&page, "wi_x", 9, expected.chars().count() + 1, "").unwrap_err();
    assert!(error.message.contains("exceeds message length"));
}

#[tokio::test]
async fn show_out_of_range_message_index_is_a_named_refusal() {
    for messages in [
        json!([]),
        json!([{"ordinal":8,"role":"assistant","parts":[]}]),
    ] {
        let error = render_show_with_transcript(
            &json!({"value":composite("completed"),"transcript_message":12,"now_ms":0}),
            |request| {
                assert_eq!(request, json!({"session":"ses_worker","messageOrdinal":12}));
                let messages = messages.clone();
                async move { Ok(json!({"messages":messages})) }
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "transcript_message_out_of_range");
        assert!(error
            .message
            .contains("no transcript message [12] for wi_x"));
    }
}

#[tokio::test]
async fn work_show_nonpaging_offset_zero_matches_omission() {
    let mut args =
        json!({"value":composite("completed"),"delivery":"full","transcript":0,"now_ms":0});
    let no_read = |_| async { panic!("a completed delivery needs no transcript") };
    let expected = render_show_with_transcript(&args, no_read).await.unwrap();
    args["offset"] = json!(0);
    assert_eq!(
        render_show_with_transcript(&args, no_read).await.unwrap(),
        expected
    );
    args["offset"] = json!(1);
    assert_eq!(
        render_show_with_transcript(&args, no_read)
            .await
            .unwrap_err()
            .code,
        "invalid_request"
    );
}

#[tokio::test]
async fn show_pending_ask_pages_full_stored_fields_without_transcript_context() {
    let mut value = composite("completed");
    let question = format!("Approve?\n{}", "question".repeat(50));
    let option = "alternative".repeat(60);
    let context = format!(
        "{}🧠{}\nfinal context",
        "é".repeat(47_500),
        "z".repeat(50_000)
    );
    value["executions"][1]["pendingAsk"] = json!({
        "id":"ask_tool_x","question":question,"askedAt":3_000,
        "options":[{"label":"keep","description":"preserve data","tradeoff":"slower","recommended":true},{"label":option}],
        "defaultDecision":"keep","whyItMatters":"avoid loss","context":context
    });
    let expected = format!("Question: {question}\nOptions:\n- keep (recommended)\n  description: preserve data\n  tradeoff: slower\n- {option}\nDefault decision: keep\nWhy it matters: avoid loss\nContext: {context}");
    let total = expected.chars().count();
    let mut recovered = String::new();
    let mut offset = 0;
    while offset < total {
        let mut input = json!({"value":value,"now_ms":5_000});
        if offset > 0 {
            input["offset"] = json!(offset);
        }
        let reply = render_show_with_transcript(&input, |_| async {
            panic!("stored ask fields do not require a transcript read")
        })
        .await
        .unwrap();
        let text = reply["rendered_text"].as_str().unwrap();
        if offset == 0 {
            assert!(text.contains("now: waiting on ask ask_tool_x:"), "{text}");
            assert!(text.starts_with("Question: "), "{text}");
            assert!(text.contains("\ncontinue with offset="));
        } else {
            assert_eq!(reply["offset_consumed"], true);
        }
        let chunk = ask_page_chunk(text, "wi_x", offset, total);
        recovered.push_str(chunk);
        offset += chunk.chars().count();
    }
    assert_eq!(recovered, expected);
    let error = render_show_with_transcript(
        &json!({"value":value,"now_ms":5_000,"offset":total+1}),
        |_| async { panic!("no transcript read") },
    )
    .await
    .unwrap_err();
    assert!(error.message.contains("exceeds ask length"));
}

fn ask_page_chunk<'a>(text: &'a str, id: &str, offset: usize, total: usize) -> &'a str {
    use prefrontal_base::tool_result_pages::{fits, MAX_MODEL_VISIBLE_BYTES};

    assert!(fits(text, MAX_MODEL_VISIBLE_BYTES));
    if let Some((chunk, continuation)) = text.split_once("\ncontinue with ") {
        let end = offset + chunk.chars().count();
        assert!(end > offset && end < total);
        assert_eq!(
            continuation.lines().next().unwrap(),
            format!("offset={end}: work(action=\"show\", id=\"{id}\", offset={end})")
        );
        chunk
    } else {
        assert_eq!(offset + text.chars().count(), total);
        text
    }
}

#[tokio::test]
async fn show_pending_ask_without_context_has_no_empty_context_block() {
    for context in [Value::Null, json!("")] {
        let mut value = composite("completed");
        value["executions"][1]["pendingAsk"] =
            json!({"id":"ask_empty","question":"Approve?","askedAt":3_000,"context":context});
        let reply =
            render_show_with_transcript(&json!({"value":value,"now_ms":5_000}), |_| async {
                panic!("no transcript read")
            })
            .await
            .unwrap();
        let text = reply["rendered_text"].as_str().unwrap();
        assert!(
            text.starts_with("Question: Approve?\n")
                && text.contains("now: waiting on ask ask_empty: \"Approve?\""),
            "{text}"
        );
        assert!(
            !text.contains("Context:") && !text.contains("ask context:"),
            "{text}"
        );
    }
}

#[tokio::test]
async fn show_older_pending_ask_pages_the_selected_execution() {
    let mut value = composite("completed");
    value["requestedExecutionId"] = json!("bg_old");
    let context = "é".repeat(MESSAGE_PAGE_CHARS);
    value["executions"][0]["backgroundTaskId"] = json!("bg_old");
    value["executions"][0]["pendingAsk"] =
        json!({"id":"ask_old","question":"Older?","context":context});
    let reply = render_show_with_transcript(&json!({"value":value,"now_ms":5_000}), |_| async {
        panic!("no transcript read")
    })
    .await
    .unwrap();
    let text = reply["rendered_text"].as_str().unwrap();
    assert!(
        text.starts_with("Question: Older?\nContext: ")
            && text.contains("now: waiting on ask ask_old: \"Older?\""),
        "{text}"
    );
    let expected = format!("Question: Older?\nContext: {context}");
    let total = expected.chars().count();
    let mut recovered = ask_page_chunk(text, "bg_old", 0, total).to_owned();
    let mut offset = recovered.chars().count();
    assert!(
        offset < total,
        "the large question must advertise a continuation"
    );
    while offset < total {
        let reply = render_show_with_transcript(
            &json!({"value":value,"now_ms":5_000,"offset":offset}),
            |_| async { panic!("no transcript read") },
        )
        .await
        .unwrap();
        assert_eq!(reply["offset_consumed"], true);
        let chunk = ask_page_chunk(
            reply["rendered_text"].as_str().unwrap(),
            "bg_old",
            offset,
            total,
        );
        recovered.push_str(chunk);
        offset += chunk.chars().count();
    }
    assert_eq!(recovered, expected);
}

#[test]
fn show_truncated_tool_command_and_error_include_full_read_marker() {
    let page = json!({"messages":[{"ordinal":4,"role":"assistant","parts":[
        {"type":"tool","tool":"bash","arguments":json!({"command":"x".repeat(100)}).to_string(),"error":"first\nsecond","isError":true}
    ]}]});
    assert_eq!(render_for_item(&page, 0, "wi_x").text(),
        format!("[4] T: bash {} → error: first… [truncated; full text: work(action=\"show\", id=\"wi_x\", transcript_message=4)]", "x".repeat(60)));
    assert!(render_message(&page, "wi_x", 4, 0, "")
        .unwrap()
        .contains("first\nsecond"));
}

#[tokio::test]
async fn transcript_selectors_read_the_requested_older_execution() {
    let mut value = composite("running");
    value["requestedExecutionId"] = json!("bg_old");
    let mut requests = Vec::new();
    for (selector, argument) in [
        ("transcript", json!(1)),
        ("transcript_filter", json!("older")),
        ("transcript_message", json!(4)),
    ] {
        let mut input = json!({"value":value,"now_ms":5_000});
        input[selector] = argument;
        let requested = Cell::new(Value::Null);
        let reply = render_show_with_transcript(&input, |request| {
            requested.set(request);
            async {
                Ok(json!({"messages":[{"ordinal":4,"role":"assistant","parts":[{"type":"text","text":"older execution ".repeat(4_000)}]}]}))
            }
        })
        .await
        .unwrap();
        requests.push(requested.into_inner());
        assert!(
            reply["rendered_text"]
                .as_str()
                .unwrap()
                .contains("work(action=\"show\", id=\"bg_old\", transcript_message=4"),
            "{selector} must link back to its execution"
        );
    }
    assert_eq!(
        requests,
        [
            json!({"session":"ses_old","limit":1}),
            json!({"session":"ses_old","limit":100,"filter":"older"}),
            json!({"session":"ses_old","messageOrdinal":4})
        ],
        "every selector must read from the execution named by the caller",
    );
}

#[tokio::test]
async fn older_ask_page_continuation_keeps_the_selected_execution() {
    let mut value = composite("running");
    value["requestedExecutionId"] = json!("bg_old");
    value["executions"][0]["pendingAsk"] = json!({
        "id":"ask_old", "question":"Which parts should I retain?",
        "context":"x".repeat(2 * MESSAGE_PAGE_CHARS),
    });
    let reply = render_show_with_transcript(
        &json!({"value":value,"now_ms":5_000,"offset":MESSAGE_PAGE_CHARS}),
        |_| async { panic!("an ask page must not read the transcript") },
    )
    .await
    .unwrap();
    let continuation = reply["rendered_text"]
        .as_str()
        .unwrap()
        .lines()
        .last()
        .unwrap();
    let next = 2 * MESSAGE_PAGE_CHARS;
    assert_eq!(
        continuation,
        format!("continue with offset={next}: work(action=\"show\", id=\"bg_old\", offset={next})"),
        "the work-item id would select the newer execution instead of the pending ask",
    );
}

#[test]
fn full_message_summary_fallback_names_lost_input_and_output() {
    let page = json!({"fullContentUnavailable":"source record pruned","messages":[{"ordinal":203,"role":"assistant","parts":[{"type":"tool","tool":"bash","arguments":"x".repeat(2048),"argumentsTruncated":true,"outputBytes":3913}]}]});
    let text = render_message(&page, "wi_x", 203, 0, "").unwrap();
    assert!(text.starts_with("full content unavailable: source record pruned; showing the summary (input truncated at 2048 chars, output 3913 bytes not retained)\n"), "{text}");
    let text = render_message(
        &json!({"fullContentUnavailable":"provider unreachable","messages":[]}),
        "wi_x",
        203,
        0,
        "",
    )
    .unwrap();
    assert_eq!(
        text,
        "full content unavailable: provider unreachable; no retained summary for message [203]"
    );
}
