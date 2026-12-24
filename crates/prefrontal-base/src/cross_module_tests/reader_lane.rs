use crate::reader_result::{text, READER_RESULT_BYTES};
use serde_json::json;

#[test]
fn oversized_numbered_read_preserves_only_complete_returned_lines() {
    let original = (1..=10000)
        .map(|line| format!("{line}: {}\n", "source".repeat(20)))
        .collect::<String>();
    let clipped = text("git_history", "/worker/src/large.rs", original.clone());
    assert!(clipped.len() <= READER_RESULT_BYTES);
    assert!(clipped.contains("tool git_history; target /worker/src/large.rs"));
    assert!(clipped.contains(&format!("of {} bytes", original.len())));
    assert!(!clipped.contains("10000:"));
    let reads = crate::sidekick::lanes::reads::tests::tool_read(
        std::path::Path::new("/worker"),
        "git_history",
        json!({"op":"show","rev":"WORKTREE","path":"src/large.rs"}),
        &clipped,
    );
    let ranges = reads
        .iter()
        .flat_map(|read| read.ranges.iter().copied())
        .collect::<Vec<_>>();
    assert!(ranges.iter().any(|&(first, last)| first <= 1 && last >= 1));
    assert!(!ranges.iter().any(|&(_, last)| last == 10000));
    let single = text("read_json", "/worker/plan.json", "x".repeat(400000));
    assert!(single.contains("[line truncated]"));
}
