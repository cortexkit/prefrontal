use super::*;
use crate::gather_evidence::snippet::SNIPPET_STREAM_COUNTS;
use prefrontal_test_support::ScratchDir;
use std::fs;

fn outline(entries: Vec<Value>) -> Value {
    json!({"structuredContent": {"entries": entries}})
}

fn signature(name: &str, start: u32, end: u32) -> Value {
    json!({"name": name, "kind": "function", "range": {"start_line": start, "end_line": end}})
}

fn decoded(draft: &prefrontal_core::consult::EvidenceDraft) -> (String, SignatureEvidence) {
    let draft: EvidenceUnitDraft = serde_json::from_str(&draft.unit_json).unwrap();
    let EvidencePayload::Signature(signature) = draft.payload else {
        panic!("expected a signature");
    };
    (draft.gathered_at_git_head, signature)
}

#[test]
fn outline_streams_each_file_once_and_keeps_range_order() {
    let scratch = ScratchDir::new("outline-batch");
    let root = scratch.path();
    let source = b"first\r\nsecond\nthird\nlast";
    let other = b"another";
    fs::write(root.join("source.rs"), source).unwrap();
    fs::write(root.join("other.rs"), other).unwrap();
    let mut first = signature("first", 1, 1);
    first["path"] = json!(root.join("source.rs"));
    let mut next_file = signature("second_file", 1, 1);
    next_file["path"] = json!("other.rs");
    let entries = vec![
        signature("eof", 4, 9),
        first,
        next_file,
        signature("overlap", 2, 4),
    ];
    let args = json!({"target": "source.rs"});
    let head = "a".repeat(40);
    let (opens, bytes) = SNIPPET_STREAM_COUNTS.get();
    let mut head_reads = 0;
    let drafts = signature_drafts_with_head_reader(
        root,
        "",
        "source.rs",
        "outline",
        args.clone(),
        &outline(entries.clone()),
        |_| {
            head_reads += 1;
            Ok(head.clone())
        },
    )
    .unwrap();
    assert_eq!(
        SNIPPET_STREAM_COUNTS.get(),
        (opens + 2, bytes + source.len() + other.len())
    );
    assert_eq!(head_reads, 2);

    let expected = [
        ("eof", "last\n", 4),
        ("first", "first\n", 1),
        ("second_file", "another\n", 1),
        ("overlap", "second\nthird\nlast\n", 4),
    ];
    assert_eq!(drafts.len(), expected.len());
    for ((draft, entry), (symbol, text, end)) in drafts.iter().zip(entries).zip(expected) {
        let (stamp, signature) = decoded(draft);
        assert_eq!(stamp, head);
        assert_eq!(signature.symbol, symbol);
        assert_eq!(signature.text, text);
        assert_eq!(signature.end_line, end);
        let individual = signature_drafts_with_head_reader(
            root,
            "",
            "source.rs",
            "outline",
            args.clone(),
            &outline(vec![entry]),
            |_| Ok(head.clone()),
        )
        .unwrap()
        .pop()
        .unwrap();
        assert_eq!(draft.unit_json, individual.unit_json);
        assert_eq!(draft.source_fingerprint, individual.source_fingerprint);
    }
}

#[test]
fn outline_head_change_discards_batch_and_rereads_each_range() {
    let scratch = ScratchDir::new("outline-head-change");
    let root = scratch.path();
    let path = root.join("source.rs");
    let original = "old 1\nold 2\n";
    let updated = "fresh 1\nfresh 2\n";
    fs::write(&path, original).unwrap();
    let (opens, bytes) = SNIPPET_STREAM_COUNTS.get();
    let mut heads = 0;
    let drafts = signature_drafts_with_head_reader(
        root,
        "",
        "source.rs",
        "outline",
        json!({"target": "source.rs"}),
        &outline(vec![signature("first", 1, 1), signature("last", 2, 2)]),
        |_| {
            heads += 1;
            if heads == 2 {
                fs::write(&path, updated).unwrap();
            }
            Ok(if heads == 1 { "a" } else { "b" }.repeat(40))
        },
    )
    .unwrap();
    assert_eq!(heads, 4);
    assert_eq!(
        SNIPPET_STREAM_COUNTS.get(),
        (opens + 3, bytes + original.len() + 2 * updated.len())
    );
    assert_eq!(drafts.len(), 2);
    for (draft, text) in drafts.iter().zip(["fresh 1\n", "fresh 2\n"]) {
        let (stamp, signature) = decoded(draft);
        assert_eq!(stamp, "b".repeat(40));
        assert_eq!(signature.text, text);
    }
}

#[test]
fn outline_budgets_are_per_range_and_outside_bytes_still_need_valid_utf8() {
    let scratch = ScratchDir::new("outline-budgets");
    let root = scratch.path();
    let path = root.join("source.rs");
    let long_line = format!("x{}", "é".repeat(16_001));
    fs::write(&path, format!("{long_line}\nsmall\n")).unwrap();
    let reply = outline(vec![signature("long", 1, 2), signature("short", 2, 2)]);
    let convert = || {
        signature_drafts_with_head_reader(
            root,
            "",
            "source.rs",
            "outline",
            json!({"target": "source.rs"}),
            &reply,
            |_| Ok("a".repeat(40)),
        )
    };
    let drafts = convert().unwrap();
    assert_eq!(
        decoded(&drafts[0]).1.text.lines().next().unwrap().len(),
        31_999
    );
    assert!(decoded(&drafts[0])
        .1
        .text
        .contains("[truncated at line 1 of 2:"));
    assert_eq!(decoded(&drafts[1]).1.text, "small\n");

    fs::write(&path, b"first\nsmall\n\xff").unwrap();
    assert!(convert().unwrap_err().contains("valid UTF-8"));
}

#[test]
fn outline_batch_checks_each_citation_against_the_gather_root() {
    let scratch = ScratchDir::new("outline-contained");
    let root = scratch.path().join("root");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("source.rs"), b"inside\n").unwrap();
    let outside = scratch.path().join("outside.rs");
    fs::write(&outside, b"outside\n").unwrap();
    let mut escape = signature("escape", 1, 1);
    escape["path"] = json!(outside);
    let result = signature_drafts_with_head_reader(
        &root,
        "",
        "source.rs",
        "outline",
        json!({"target": "source.rs"}),
        &outline(vec![signature("inside", 1, 1), escape]),
        |_| Ok("a".repeat(40)),
    );
    assert!(result.unwrap_err().contains("escapes the gather root"));
}
