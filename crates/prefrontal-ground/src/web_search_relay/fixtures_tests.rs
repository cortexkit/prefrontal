use serde_json::{json, Value};

pub const REPLIES: [(&str, &str); 5] = [
    (
        "result.json",
        include_str!("../../../../test-vectors/plexus-web-search-tool-result-v1/result.json"),
    ),
    (
        "legacy-result.json",
        include_str!(
            "../../../../test-vectors/plexus-web-search-tool-result-v1/legacy-result.json"
        ),
    ),
    (
        "result-shown-subset.json",
        include_str!(
            "../../../../test-vectors/plexus-web-search-tool-result-v1/result-shown-subset.json"
        ),
    ),
    (
        "refusal-rate-limited.json",
        include_str!(
            "../../../../test-vectors/plexus-web-search-tool-result-v1/refusal-rate-limited.json"
        ),
    ),
    (
        "refusal-other.json",
        include_str!(
            "../../../../test-vectors/plexus-web-search-tool-result-v1/refusal-other.json"
        ),
    ),
];

// Rewrites a tool-result/v1 reply into the older `result`/`error` shape that
// Plexus still sends, so every sample also checks that the older shape reads the same.
pub fn legacy_reply(reply: &Value) -> Value {
    if reply["isError"] == true {
        json!({"error": reply["structuredContent"]})
    } else {
        json!({"result": reply["structuredContent"]})
    }
}

pub fn assert_rendered(name: &str, rendered: &Value) {
    match name {
        "result.json" | "legacy-result.json" => assert_eq!(
            rendered,
            &json!({
                "outcome": "results",
                "text": "2 web results:\n\n1. Rust release notes\n   https://blog.rust-lang.org/releases/\n   Published 2026-09-18\n   The Rust team announces a new release.\n\n2. Cargo book\n   https://doc.rust-lang.org/cargo/\n   Cargo is the Rust package manager."
            }),
            "{name}"
        ),
        "result-shown-subset.json" => {
            assert_eq!(rendered["outcome"], "results");
            assert_eq!(
                rendered["text"].as_str().unwrap().lines().next().unwrap(),
                "11 of 20 web results. The other 9 were left out to keep the reply small enough to deliver:"
            );
        }
        "refusal-rate-limited.json" => assert_eq!(
            rendered,
            &json!({
                "outcome": "refused",
                "code": "rate_limited",
                "text": "web_search was refused (rate_limited): the web search rate limit is reached. Retry in 1 minute (retry_after_ms 60000)."
            })
        ),
        "refusal-other.json" => assert_eq!(
            rendered,
            &json!({
                "outcome": "refused",
                "code": "web_search_code_lookup",
                "text": "web_search was refused (web_search_code_lookup): web_search doesn't look up source code. For public repositories use the code search tool, if you have one. For a dependency, read its source on disk (for Rust, ~/.cargo/registry/src). For a commit, use git."
            })
        ),
        _ => panic!("unexpected web search fixture: {name}"),
    }
}
