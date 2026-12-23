use super::*;
use crate::sidekick::lanes::reads::from_calls;
use serde_json::json;

#[test]
fn raw_reads_preserve_returned_lines_and_search_gaps_without_reopening_files() {
    let root = Path::new("/missing-checkout");
    let read = json!({"path":"read.rs"});
    let grep = json!({"pattern":"hit"});
    let search = json!({"query":"ranked"});
    let reads = from_calls(
        root,
        [
            (
                "read",
                &read,
                "tool metadata\n7: read seven\n8: read eight\n9: omitted [line truncated]",
            ),
            ("grep", &grep, "grep.rs\n3: first hit\n9- context"),
            ("search", &search, "ranked.rs:20 [exact]\n    ranked source"),
        ],
    );
    let out = render_raw_reads(root, &reads, 10_000);
    assert_eq!(
        out,
        concat!(
            "Raw reads, not a submitted answer:\n\n",
            "grep.rs:3-3\n3: first hit\n\n",
            "grep.rs:9-9\n9- context\n\n",
            "ranked.rs:20-20\n    ranked source\n\n",
            "read.rs:7-8\n7: read seven\n8: read eight\n\n",
        )
    );
}

#[test]
fn raw_read_budget_includes_label_and_headers_and_clips_at_complete_lines() {
    let root = Path::new("/missing-checkout");
    let read = json!({"path":"read.rs"});
    let reads = from_calls(root, [("read", &read, "1: one\n2: two\n3: three")]);
    let prefix = "Raw reads, not a submitted answer:\n\nread.rs:1-2\n1: one\n2: two\n\n";
    let budget = prefix.len().div_ceil(4) as u64;
    assert_eq!(render_raw_reads(root, &reads, budget), prefix);
    let shorter = render_raw_reads(root, &reads, budget - 1);
    assert!(shorter.contains("read.rs:1-1"), "{shorter}");
    assert!(!shorter.contains("2: two"), "{shorter}");
    assert!(shorter.len().div_ceil(4) as u64 <= budget - 1);
    assert!(render_raw_reads(root, &reads, 0).is_empty());
    assert!(render_raw_reads(root, &[], budget).is_empty());
}

#[test]
fn raw_reads_deduplicate_overlaps_but_keep_revisions_and_different_returned_bytes() {
    let root = Path::new("/missing-checkout");
    let read = json!({"path":"seed.rs"});
    let history = json!({"op":"show", "rev":"HEAD:seed.rs"});
    let reads = from_calls(
        root,
        [
            ("read", &read, "1: first\n2: second"),
            ("read", &read, "2: second\n3: third"),
            ("read", &read, "1: changed"),
            ("git_history", &history, "1: old"),
        ],
    );
    let out = render_raw_reads(root, &reads, 10_000);
    assert_eq!(out.matches("2: second").count(), 1);
    assert!(out.contains("1: first"));
    assert!(out.contains("1: changed"));
    assert!(out.contains("HEAD:seed.rs:1-1\n1: old"));
}
