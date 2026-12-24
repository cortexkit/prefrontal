use super::*;

fn read(request: Value) -> String {
    text(&read_thread(request, json!({})).unwrap()).to_string()
}

fn read_thread(request: Value, mut input: Value) -> Result<Value, RenderError> {
    input["operation"] = json!("read");
    input["now_ms"] = json!(5000);
    input["request"] = request;
    dispatch(OP_RENDER, &input)
}

fn text(reply: &Value) -> &str {
    reply["rendered_text"].as_str().unwrap()
}

fn ask_with_thread(entries: &[(&str, &str)]) -> Value {
    let thread: Vec<_> = entries
        .iter()
        .enumerate()
        .map(|(i, (who, text))| json!({"who": who, "text": text, "atMs": 1000 + i}))
        .collect();
    json!({"requestID": "ask_thread", "question": "Ship?", "thread": thread})
}

#[test]
fn full_read_shows_inline_and_artifact_attachment_references_without_content() {
    let text = read(json!({
        "requestID": "ask_review", "question": "Ready?", "recipientKind": "user",
        "attachments": [
            {"index": 0, "title": "inline.md", "mime": "text/markdown", "byteCount": 42},
            {"artifactId": "art_1111111111111111", "title": "sample-notes.md",
                "kind": "file", "mime": "text/markdown", "byteCount": 2000, "sealed": true},
            {"artifactId": "art_link", "title": "Source", "kind": "link", "mime": "text/uri-list", "url": "https://example.com/design"}
        ]
    }));
    for expected in [
        "inline.md",
        "index 0",
        "42",
        "sample-notes.md",
        "2000",
        "art_1111111111111111",
        "https://example.com/design",
    ] {
        assert!(text.contains(expected), "missing {expected}: {text}");
    }
    assert!(!text.contains("contentB64"));
}

#[test]
fn full_read_shows_question_options_user_answer_time_and_clarification_thread() {
    let text = read(json!({
        "requestID":"ask_recover", "question":"Ship?", "context":"The build is green.",
        "options":[{"label":"Ship"},{"label":"Hold"}], "recipientKind":"user",
        "answer":"Hold", "answeredAtMs":2000, "answeredBy":"internal-answerer",
        "askerSessionID":"internal-asker", "taskID":"internal-task",
        "thread":[{"who":"user","text":"Which build?","atMs":1000},
                  {"who":"agent","text":"The release build.","atMs":1500}]
    }));
    assert_eq!(text, "ask_recover · answered\nQuestion: Ship?\nContext: The build is green.\nOption: Ship\nOption: Hold\nAnswer: Hold\nAnswered by: user\nAnswered at: 1970-01-01T00:00:02.000Z\nClarification thread:\n  1 · user · 1970-01-01T00:00:01.000Z: Which build?\n  2 · asker · 1970-01-01T00:00:01.500Z: The release build.");
}

#[test]
fn full_read_labels_parent_user_override_and_silence_default_without_session_ids() {
    let parent = json!({"requestID":"ask_parent","question":"Ship?","recipientKind":"parent_session",
        "parentSessionID":"private-parent","answeredBy":"private-parent","answer":"Ship","answeredAt":3000});
    assert_eq!(read(parent.clone()), "ask_parent · answered\nQuestion: Ship?\nAnswer: Ship\nAnswered by: parent\nAnswered at: 1970-01-01T00:00:03.000Z");
    let mut user_override = parent;
    user_override.as_object_mut().unwrap().remove("answeredBy");
    assert!(read(user_override).contains("Answered by: user"));
    assert_eq!(read(json!({"requestID":"ask_default","question":"Ship?","defaultDecision":"Hold","autoProceededAt":4000})),
        "ask_default · default on silence\nQuestion: Ship?\nDefault on silence: Hold\nAnswer: Hold\nAnswered by: default on silence\nAnswered at: 1970-01-01T00:00:04.000Z");
}

#[test]
fn full_read_retains_dismissal_and_cancellation_resolutions() {
    assert_eq!(read(json!({"requestID":"ask_dismissed","question":"Ship?","canceledAt":3000,
        "resolutionAtMs":3000,"resolution":"dismissed","answer":"Keep the current design"})),
        "ask_dismissed · dismissed\nQuestion: Ship?\nResolution: Keep the current design\nResolved at: 1970-01-01T00:00:03.000Z");
    assert_eq!(read(json!({"requestID":"ask_cancelled","question":"Ship?","canceledAt":4000,
        "resolutionAtMs":4000,"resolution":"The task was cancelled"})),
        "ask_cancelled · cancelled\nQuestion: Ship?\nResolution: The task was cancelled\nResolved at: 1970-01-01T00:00:04.000Z");
}

#[test]
fn full_read_includes_form_questions_and_option_labels_across_rounds() {
    let text = read(
        json!({"requestID":"ask_form","question":"Release settings","answerKind":"form",
        "rounds":[{"round":1,"questions":[{"id":"private-question","title":"Which build?","options":[{"id":"private-option","label":"Stable"}]}]},
                  {"round":2,"questions":[{"id":"private-followup","title":"When?"}]}],
        "answer":"Which build?: Stable\nWhen?: Tomorrow","answeredAtMs":2000}),
    );
    assert_eq!(text, "ask_form · answered\nQuestion: Release settings\nQuestion: Which build?\nOption: Stable\nQuestion: When?\nAnswer: Which build?: Stable\nWhen?: Tomorrow\nAnswered by: user\nAnswered at: 1970-01-01T00:00:02.000Z");
}

#[test]
fn default_read_shortens_only_above_8000_characters() {
    let exact = "é ".repeat(3997) + "ééé";
    let at_limit = ask_with_thread(&[
        ("agent", &exact),
        ("agent", "x"),
        ("agent", "y"),
        ("agent", "z"),
    ]);
    assert!(read(at_limit).contains(&exact));

    let over = exact + "é";
    let over_limit = ask_with_thread(&[
        ("agent", &over),
        ("agent", "x"),
        ("agent", "y"),
        ("agent", "z"),
    ]);
    let rendered = read(over_limit);
    assert!(!rendered.contains(&over));
    assert!(rendered.lines().last().unwrap().contains("entries"));
}

#[test]
fn short_read_keeps_every_user_entry_and_last_three_entries_in_full() {
    let long = "long asker reply ".repeat(500);
    let user = "user text with no omissions\nand a second line ".repeat(25);
    let recent = "recent reply\nwith a second line ".repeat(30);
    let rendered = read(ask_with_thread(&[
        ("user", &user),
        ("agent", &long),
        ("agent", &recent),
        ("user", "Another user entry"),
        ("agent", "Final asker entry"),
    ]));
    assert!(rendered.contains(&format!("  1 · user · 1970-01-01T00:00:01.000Z: {user}")));
    assert!(!rendered.contains(&long));
    assert!(rendered.contains(&format!("  3 · asker · 1970-01-01T00:00:01.002Z: {recent}")));
    assert!(rendered.contains("  4 · user · 1970-01-01T00:00:01.003Z: Another user entry"));
    assert!(rendered.contains("  5 · asker · 1970-01-01T00:00:01.004Z: Final asker entry"));
}

#[test]
fn previews_are_one_line_and_stop_at_a_word_boundary() {
    let prefix = format!("{}word", "abcdefghij ".repeat(10));
    let long = format!(
        "{}\nword unbroken {}",
        "abcdefghij ".repeat(10).trim_end(),
        "tail ".repeat(1600)
    );
    let rendered = read(ask_with_thread(&[
        ("agent", &long),
        ("agent", "x"),
        ("agent", "y"),
        ("agent", "z"),
    ]));
    let preview = rendered
        .lines()
        .find(|line| line.starts_with("  1 · asker · "))
        .unwrap();
    assert_eq!(
        preview,
        format!("  1 · asker · 1970-01-01T00:00:01.000Z: {prefix}…")
    );
}

#[test]
fn entries_accept_lists_ranges_and_all_in_stored_order_without_duplicates() {
    let long = "large reply ".repeat(750);
    let request = ask_with_thread(&[
        ("agent", &long),
        ("user", "Second"),
        ("agent", "Third"),
        ("agent", "Fourth"),
    ]);
    let selected = read_thread(request.clone(), json!({"entries": "4,1-2,2"})).unwrap();
    let rendered = text(&selected);
    assert!(rendered.contains(&long));
    assert!(rendered.contains("  2 · user · 1970-01-01T00:00:01.001Z: Second"));
    assert!(rendered.contains("  4 · asker · 1970-01-01T00:00:01.003Z: Fourth"));
    assert!(!rendered.contains("Third"));
    assert_eq!(rendered.matches("  2 ·").count(), 1);
    assert!(rendered.find("  1 ·").unwrap() < rendered.find("  4 ·").unwrap());
    let all = read_thread(request, json!({"entries": "all"})).unwrap();
    assert!(text(&all).contains(&long));
    assert!(text(&all).contains("Third"));
}

#[test]
fn malformed_and_out_of_range_entries_are_refused() {
    let request = ask_with_thread(&[("user", "First"), ("agent", "Second")]);
    for entries in [
        json!(""),
        json!("2-1"),
        json!("0"),
        json!("1,,2"),
        json!("all,1"),
        json!("1-"),
        json!([1]),
    ] {
        let err = read_thread(request.clone(), json!({"entries": entries})).unwrap_err();
        assert_eq!(err.code, "invalid_request");
        assert!(err.message.contains("entries"));
    }
    for (entries, bad_number) in [("3", '3'), ("1,2-9", '9')] {
        let err = read_thread(request.clone(), json!({"entries": entries})).unwrap_err();
        assert_eq!(err.code, "invalid_request");
        assert!(err.message.contains(bad_number));
        assert!(err.message.contains('2'));
    }
}

#[test]
fn query_matches_entry_text_literally_and_case_insensitively() {
    let request = ask_with_thread(&[
        ("user", "a [MÍXeD] case"),
        ("agent", "[míxed] again"),
        ("agent", "MÍXeD without brackets"),
    ]);
    let matches = read_thread(request.clone(), json!({"query": "[míxeD]"})).unwrap();
    assert!(text(&matches).contains("  1 · user · 1970-01-01T00:00:01.000Z: a [MÍXeD] case"));
    assert!(text(&matches).contains("  2 · asker · 1970-01-01T00:00:01.001Z: [míxed] again"));
    assert!(!text(&matches).contains("without brackets"));
    let misses = read_thread(request, json!({"query": "ask_thread"})).unwrap();
    assert!(text(&misses).contains("No clarification entries match"));
    assert!(!text(&misses).contains("  1 ·"));
}

#[test]
fn explicit_entries_and_query_produce_a_union() {
    let request = ask_with_thread(&[
        ("agent", "match me"),
        ("user", "match me too"),
        ("agent", "selected explicitly"),
        ("user", "not selected"),
    ]);
    let reply = read_thread(request, json!({"entries": "2-3", "query": "MATCH ME"})).unwrap();
    let rendered = text(&reply);
    assert!(rendered.contains("  1 ·"));
    assert_eq!(rendered.matches("  2 ·").count(), 1);
    assert!(rendered.contains("  3 ·"));
    assert!(!rendered.contains("  4 ·"));
}

#[test]
fn dreamer_shaped_thread_short_read_is_under_a_fifth_of_full_read() {
    let agent =
        "This is a long asker reply giving background for the person's decision. ".repeat(24);
    let user = "The person responds with their requirements and gives an example. ".repeat(5);
    let entries: Vec<_> = (0..55)
        .map(|i| {
            if i >= 52 {
                ("agent", "Short follow-up to the recent discussion.")
            } else if i % 3 == 0 {
                ("user", user.as_str())
            } else {
                ("agent", agent.as_str())
            }
        })
        .collect();
    let request = ask_with_thread(&entries);
    let short = read_thread(request.clone(), json!({"include_structured": true})).unwrap();
    let full = read_thread(
        request,
        json!({"entries": "all", "include_structured": true}),
    )
    .unwrap();
    assert!(text(&short).len() * 5 < text(&full).len());
    assert!(short.to_string().len() * 5 < full.to_string().len());
}
