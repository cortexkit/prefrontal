use serde_json::json;

use super::*;
use crate::diagnostics_findings::{DEFAULT_WINDOW_MS, MAX_SAMPLES, REPLY_BUDGET_BYTES};

fn json_size(value: &Value) -> usize {
    serde_json::to_vec(value).unwrap().len()
}

fn reply_with(findings: Vec<Value>) -> Value {
    json!({"generated_at_ms": 1, "window_ms": DEFAULT_WINDOW_MS, "findings": findings})
}

#[test]
fn reply_keeps_a_late_warning_ahead_of_omitted_info_findings() {
    use crate::diagnostics_findings::{finish_reply, note_unread};
    let mut reply = reply_with(vec![
        json!({"check":"unshipped", "severity":"info", "summary":"x".repeat(350)}),
        json!({"check":"unshipped", "severity":"info", "summary":"y".repeat(350)}),
        json!({"check":"head_catalog_snapshot_unreadable", "severity":"warning", "summary":"Messages waiting"}),
    ]);
    note_unread(&mut reply, "contract_stalls");
    assert!(finish_reply(&mut reply, 300));
    assert!(json_size(&reply) <= 300);
    let findings = reply["findings"].as_array().unwrap();
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0]["check"], "head_catalog_snapshot_unreadable");
    assert_eq!(reply["omitted"], json!({"count":2, "checks":["unshipped"]}));
    assert_eq!(reply["unread"], json!(["contract_stalls"]));
}

#[test]
fn budget_trim_keeps_the_foreign_key_error_sample_before_warn_samples() {
    let evidence = json!([{"error": "FOREIGN KEY constraint failed: inbox_item -> agent"}]);
    let mut findings = vec![json!({
        "check": "store_foreign_keys", "severity": "error", "count": 1,
        "summary": "rows point at rows that don't exist", "hint": "Read the last error in the sample",
        "samples": evidence,
    })];
    findings.extend((0..8).map(|index| {
        json!({
            "check": format!("warn_{index}"), "severity": "warn", "count": 1,
            "summary": "a warning",
            "samples": (0..MAX_SAMPLES)
                .map(|sample| json!({"sample": sample, "detail": "w".repeat(2_000)}))
                .collect::<Vec<_>>(),
        })
    }));
    let mut reply = reply_with(findings);
    assert!(json_size(&reply) > REPLY_BUDGET_BYTES);
    assert!(fit_reply(&mut reply, REPLY_BUDGET_BYTES));
    assert!(json_size(&reply) <= REPLY_BUDGET_BYTES);
    assert_eq!(reply["findings"].as_array().unwrap().len(), 9);
    assert_eq!(reply["findings"][0]["samples"], evidence);
    assert!(reply["findings"].as_array().unwrap()[1..]
        .iter()
        .all(|finding| { !finding["samples"].as_array().unwrap().is_empty() }));
}

#[test]
fn budget_trim_measures_linear_bytes_for_large_unshipped_replies() {
    for (findings, samples) in [(400, 1), (800, 1), (150, MAX_SAMPLES)] {
        let mut reply = reply_with((0..findings).map(|finding| {
            let sha = format!("{finding:040x}");
            json!({
                "check": "unshipped_settled_work", "severity": "warn", "count": samples,
                "key": format!("[\"/Users/example/Work/repo\",\"{sha}\"]"),
                "summary": format!("1 settled work items on {sha} in /Users/example/Work/repo have not reached refs/heads/main or refs/remotes/origin/main (last fetched) more than 12 hours after settling. Items: wi_{finding}."),
                "hint": format!("merge {sha} into main and deploy, or settle the items unintegrated if they were abandoned"),
                "samples": (0..samples).map(|sample| json!({
                    "work_item_id": format!("wi_{finding}_{sample}"),
                    "title": "Fix \"x\" in a\\b/c ".repeat(8), "settled_at_ms": 1_796_816_400_000_i64,
                    "merged_ref": sha, "repository": "/Users/example/Work/repo",
                    "holding_ref": sha, "default_branch": "main",
                })).collect::<Vec<_>>(),
            })
        }).collect());
        let start = json_size(&reply);
        assert!(start > REPLY_BUDGET_BYTES);
        let mut serialized_bytes = 0;
        let mut serializations = 0;
        assert!(fit_reply_with(&mut reply, REPLY_BUDGET_BYTES, |value| {
            let size = json_size(value);
            serialized_bytes += size;
            serializations += 1;
            size
        }));
        assert!(
            serialized_bytes <= 2 * start,
            "serialized {serialized_bytes} bytes for a {start}-byte reply"
        );
        assert!(serializations <= 1 + findings * (samples + 1));
        assert!(json_size(&reply) <= REPLY_BUDGET_BYTES);
        assert!(reply["findings"].as_array().unwrap().len() < findings);
        assert!(reply["findings"]
            .as_array()
            .unwrap()
            .iter()
            .all(|finding| { finding["samples"].as_array().unwrap().is_empty() }));
    }
}

#[test]
fn a_reply_at_its_budget_is_byte_identical_and_measured_once() {
    let mut reply = reply_with(vec![
        json!({"severity": "warn", "samples": ["\n", {"c": 1}]}),
    ]);
    let before = serde_json::to_vec(&reply).unwrap();
    let mut serializations = 0;
    assert!(fit_reply_with(&mut reply, before.len(), |value| {
        serializations += 1;
        json_size(value)
    }));
    assert_eq!(serializations, 1);
    assert_eq!(serde_json::to_vec(&reply).unwrap(), before);
}

#[test]
fn budget_trim_prefers_larger_serialized_samples_within_a_severity() {
    let mut reply = reply_with(vec![
        json!({"severity": "warn", "samples": ["left", "\0\0\0", "right"]}),
        json!({"severity": "warn", "samples": ["short", "longer raw text"]}),
    ]);
    // The control characters are larger on the wire than the second finding's text.
    let budget = json_size(&reply) - json_size(&json!("\0\0\0")) - 1;
    assert!(fit_reply(&mut reply, budget));
    assert_eq!(json_size(&reply), budget);
    assert_eq!(reply["findings"][0]["samples"], json!(["left", "right"]));
    assert_eq!(
        reply["findings"][1]["samples"],
        json!(["short", "longer raw text"])
    );
}

#[test]
fn budget_trim_removes_less_severe_samples_first_and_reserves_one_sample_per_peer() {
    let mut reply = reply_with(vec![
        json!({"severity": "error", "samples": ["one", "a very large error"]}),
        json!({"severity": "warn", "samples": ["small", "extra"]}),
        json!({"severity": "warn", "samples": ["largest warning"]}),
        json!({"severity": "info", "samples": ["info"]}),
    ]);
    let budget = json_size(&reply) - json_size(&json!("info")) - json_size(&json!("extra")) - 1;
    assert!(fit_reply(&mut reply, budget));
    assert_eq!(json_size(&reply), budget);
    assert_eq!(
        reply["findings"][0]["samples"],
        json!(["one", "a very large error"])
    );
    assert_eq!(reply["findings"][1]["samples"], json!(["small"]));
    assert_eq!(reply["findings"][2]["samples"], json!(["largest warning"]));
    assert_eq!(reply["findings"][3]["samples"], json!([]));

    // Once each warning has one sample, the largest remaining warn sample goes first.
    let budget = budget - json_size(&json!("largest warning"));
    assert!(fit_reply(&mut reply, budget));
    assert_eq!(json_size(&reply), budget);
    assert_eq!(
        reply["findings"][0]["samples"],
        json!(["one", "a very large error"])
    );
    assert_eq!(reply["findings"][1]["samples"], json!(["small"]));
    assert_eq!(reply["findings"][2]["samples"], json!([]));
}
