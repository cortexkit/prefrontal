use super::*;

#[test]
fn search_request_preserves_arguments_except_legacy_assertions() {
    let arguments = json!({"query": "rust release", "max_results": 2, "agent_assertion": "legacy"});
    assert_eq!(
        search_request(arguments.as_object().unwrap()),
        json!({"name": "web_search", "arguments": {"query": "rust release", "max_results": 2}})
    );
}

fn live_reply() -> Value {
    json!({"result": {
        "backend": "exa",
        "cached": false,
        "results": [
            {
                "title": "Rust 1.90 released",
                "url": "https://blog.rust-lang.org/2026/09/18/Rust-1.90.0/",
                "excerpt": "The Rust team is happy\nto announce   a new version.",
                "fetched_at": "2026-09-28T17:02:21.097Z",
                "published_at": "2026-09-18T00:00:00.000Z"
            },
            {
                "title": "Cargo book",
                "url": "https://doc.rust-lang.org/cargo/",
                "excerpt": "Cargo is the Rust package manager.",
                "fetched_at": "2026-09-28T17:02:21.097Z"
            }
        ]
    }})
}

/// Plexus cuts `results[]` to what fits under the runner's reply limit and
/// then adds `results_shown`, `results_found` and `results_omitted`. The
/// model is told how many it is not seeing.
#[test]
fn results_cut_by_plexus_say_how_many_were_left_out() {
    let result = json!({
        "cached": false,
        "results": [{"title": "One", "url": "https://example.com/1"}],
        "results_shown": 1, "results_found": 20, "results_omitted": 19,
    });
    assert_eq!(
        render_results(&result),
        "1 of 20 web results. The other 19 were left out to keep the reply small enough to deliver:\n\n\
         1. One\n   https://example.com/1"
    );
}

#[test]
fn results_render_numbered_with_url_published_day_and_excerpt() {
    let mut dual_reply = live_reply();
    dual_reply["content"] = json!([{"type": "text", "text": "MCP reader listing"}]);
    dual_reply["isError"] = json!(false);
    dual_reply["structuredContent"] = dual_reply["result"].clone();
    let Some(WebSearchReply::Results(result)) = web_search_reply(&dual_reply) else {
        panic!("expected results");
    };
    assert_eq!(
        render_results(result),
        "2 web results:\n\n\
         1. Rust 1.90 released\n   \
         https://blog.rust-lang.org/2026/09/18/Rust-1.90.0/\n   \
         Published 2026-09-18\n   \
         The Rust team is happy to announce a new version.\n\n\
         2. Cargo book\n   \
         https://doc.rust-lang.org/cargo/\n   \
         Cargo is the Rust package manager."
    );
}

#[test]
fn plexus_tool_result_v1_fixtures_render_like_legacy_replies() {
    let mut result_text = None;
    for (name, bytes) in fixtures::REPLIES {
        let reply: Value = serde_json::from_str(bytes).unwrap();
        let mut rendered_replies = Vec::new();
        for wire_reply in [reply.clone(), fixtures::legacy_reply(&reply)] {
            let rendered = match web_search_reply(&wire_reply).unwrap_or_else(|| panic!("{name}")) {
                WebSearchReply::Results(result) => {
                    json!({"outcome": "results", "text": render_results(result)})
                }
                WebSearchReply::Refused(refusal) => refusal.web_search_result(),
            };
            fixtures::assert_rendered(name, &rendered);
            rendered_replies.push(rendered);
        }
        assert_eq!(rendered_replies[0], rendered_replies[1], "{name}");
        if name == "result.json" {
            result_text = Some(rendered_replies[0].clone());
        } else if name == "legacy-result.json" {
            assert_eq!(Some(&rendered_replies[0]), result_text.as_ref());
        }
    }
}

#[test]
fn negotiated_web_search_payload_takes_precedence_over_legacy_members() {
    let reply = json!({
        "isError": false,
        "structuredContent": {"results": []},
        "result": {"results": [{"title": "stale legacy result"}]}
    });
    let Some(WebSearchReply::Results(result)) = web_search_reply(&reply) else {
        panic!("negotiated results must be read");
    };
    assert_eq!(render_results(result), "No web results.");

    let reply = json!({
        "isError": true,
        "errorCode": "rate_limited",
        "structuredContent": {"message": "wait", "retry_after_ms": 60_000},
        "result": {"results": []},
        "error": {"code": "policy_blocked"}
    });
    let Some(WebSearchReply::Refused(error)) = web_search_reply(&reply) else {
        panic!("negotiated refusal must not become results");
    };
    assert_eq!(error.code, "rate_limited");
    assert_eq!(
        error.render(),
        "web_search was refused (rate_limited): the web search rate limit is reached. Retry in 1 minute (retry_after_ms 60000)."
    );
}

#[test]
fn cached_results_say_cached_once() {
    let mut reply = live_reply();
    reply["result"]["cached"] = json!(true);
    let text = render_results(&reply["result"]);
    assert!(text.starts_with("2 web results (cached):"), "{text}");
    assert_eq!(text.matches("cached").count(), 1, "{text}");
    assert_eq!(
        render_results(&json!({"cached": true, "results": []})),
        "No web results (cached)."
    );
}

/// A rate-limited search tells the model the code and when to retry.
#[test]
fn rate_limited_refusal_renders_when_to_retry_mutation_proof() {
    let wire = json!({"error": {
        "code": "rate_limited",
        "message": "web search rate limit reached; retry after retry_after_ms",
        "retry_after_ms": 41_200
    }});
    let Some(WebSearchReply::Refused(refusal)) = web_search_reply(&wire) else {
        panic!("expected a refusal");
    };
    let reply = refusal.web_search_result();
    assert_eq!(reply["outcome"], "refused");
    assert_eq!(reply["code"], "rate_limited");
    assert_eq!(
        reply["text"],
        "web_search was refused (rate_limited): the web search rate limit is reached. Retry in 42 seconds (retry_after_ms 41200)."
    );
    assert!(
        render_refusal(&json!({"code": "rate_limited", "retry_after_ms": 90_000}))
            .contains("Retry in 1 minute 30 seconds")
    );
}

#[test]
fn refusals_name_their_code_and_what_to_do() {
    let invalid = render_refusal(&json!({
        "code": "invalid_query", "message": "a web search argument is invalid; see field", "field": "recency"
    }));
    assert!(invalid.contains("(invalid_query)"), "{invalid}");
    assert!(invalid.contains("`recency`"), "{invalid}");
    let unavailable = render_refusal(&json!({
        "code": "backend_unavailable", "message": "the web search backend is unavailable", "backend": "exa"
    }));
    assert!(
        unavailable.contains("(backend_unavailable): exa is unavailable"),
        "{unavailable}"
    );
    let not_granted = render_refusal(&json!({"code": "agent_not_granted", "message": "x"}));
    assert!(
        not_granted.contains("An operator must grant it"),
        "{not_granted}"
    );
    let blocked = render_refusal(&json!({"code": "policy_blocked", "message": "x"}));
    assert_eq!(
        blocked,
        "web_search was refused (policy_blocked): a plexus policy blocks this web search. An operator must change the policy; retrying fails the same way until then."
    );
    let assertion = render_refusal(&json!({
        "code": "assertion_wrong_surface", "message": "agent assertion is for a different surface", "retryable": false
    }));
    assert_eq!(
        assertion,
        "web_search was refused (assertion_wrong_surface): plexus did not accept this agent's signed assertion: agent assertion is for a different surface."
    );
}
