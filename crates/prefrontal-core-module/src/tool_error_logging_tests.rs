use super::*;

#[test]
fn core_tool_error_log_names_code_once_and_ignores_success() {
    let mut lines = Vec::new();
    for reply in [
        tool_error_result("notice.not_a_head", "fixture-probe-tool-error-7s5Yb"),
        codemode_head_runtime::program_result(tool_error_json(
            "ask_not_owner",
            "Only the asker may append.",
            json!({"code":"ask_not_owner"}),
        )),
        tool_success_record(json!({"code":"domain_code"})),
    ] {
        log_tool_error(&reply, "ask", |line| lines.push(line.to_owned()));
    }
    assert_eq!(lines.len(), 2, "{lines:?}");
    for (line, code) in lines.iter().zip(["notice_not_a_head", "ask_not_owner"]) {
        let logged: Value = serde_json::from_str(
            line.strip_prefix(prefrontal_core::module_name!("[", "] tool error "))
                .unwrap(),
        )
        .unwrap();
        assert!(!line.contains("fixture-probe-tool-error-7s5Yb"));
        assert_eq!(logged, json!({"method":"ask", "code":code}));
    }
}

#[test]
fn nested_fields_and_malformed_replies_do_not_log() {
    let nested = result_outcome(json!({"isError": true, "errorCode": "not_a_tool_error"}));
    for reply in [
        nested,
        HandlerOutcome::Response(br#"[true,"not_a_tool_error"]"#.to_vec()),
        HandlerOutcome::Response(
            br#"{"isError":true,"errorCode":"malformed","content":["#.to_vec(),
        ),
    ] {
        log_tool_error(&reply, "fixture.read", |line| panic!("logged: {line}"));
    }
}

#[test]
fn non_code_values_have_the_same_safe_fallback() {
    for code in [json!(false), json!("private text"), Value::Null] {
        let reply = json_response(json!({"isError": true, "errorCode": code}));
        let mut lines = Vec::new();
        log_tool_error(&reply, "fixture.call", |line| lines.push(line.to_owned()));
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains(r#""code":"unknown""#), "{lines:?}");
    }
}

#[test]
fn a_size_refusal_does_not_log_the_replaced_tool_reply() {
    let reply = tool_error_result("too_wide", "x".repeat(MAX_REPLY_BODY_BYTES));
    let mut warnings = Vec::new();
    let guarded = guard_response_size(reply, "fixture.call", 1, 2, None, |line| {
        warnings.push(line.to_owned());
    });
    assert!(matches!(&guarded, HandlerOutcome::Error { code, .. } if code == "reply_too_large"));
    assert_eq!(warnings.len(), 1);
    log_tool_error(&guarded, "fixture.call", |line| panic!("logged: {line}"));
}
