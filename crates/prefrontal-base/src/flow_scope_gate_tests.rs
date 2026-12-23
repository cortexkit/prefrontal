use super::*;
use std::path::PathBuf;

fn vector_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/flow-scope-gate-v1/flow-scope-refusal.json")
}

/// The refusal is a wire contract BASAL pins, so the file is compared byte for byte:
/// key order, indentation and the trailing newline are all part of what was agreed.
#[test]
fn flow_scope_refusal_matches_its_pinned_vector() {
    let rendered = serde_json::to_string_pretty(&refusal("sink.digest")).unwrap() + "\n";
    if std::env::var_os("PREFRONTAL_WRITE_VECTORS").is_some() {
        std::fs::write(vector_path(), &rendered).unwrap();
    }
    let pinned = std::fs::read_to_string(vector_path()).unwrap();
    assert_eq!(
        rendered, pinned,
        "regenerate with PREFRONTAL_WRITE_VECTORS=1 and review the diff"
    );
}

/// The message names the refused op and lists the allowlist, so a flow author
/// reading it knows which call was turned away and what they may call instead. The
/// sentence is built from the allowlist, so it cannot drift from the gate.
#[test]
fn refusal_message_names_the_refused_op_and_the_allowlist() {
    let message = refusal("sink.board")["message"]
        .as_str()
        .expect("the refusal carries a message")
        .to_string();
    assert_eq!(message, message_for_assert("sink.board"));
    assert!(
        message.starts_with("sink.board "),
        "the refused op leads the sentence: {message}"
    );
    // The placeholder that stood in for the op must never reach a reader.
    assert!(
        !message.contains('<'),
        "the message carries no placeholder: {message}"
    );
    for op in FLOW_SCOPE_OPS {
        assert!(
            message.contains(op),
            "the refusal must name {op}: {message}"
        );
    }
    assert_eq!(refusal("sink.board")["detail"]["op"], "sink.board");
    assert_eq!(refusal("sink.board")["code"], REFUSED);
}

fn message_for_assert(op: &str) -> String {
    format!(
        "{op} does not run under a flow scope; flows may call: {}",
        FLOW_SCOPE_OPS.join(", ")
    )
}

#[test]
fn flow_aware_reads_are_admitted_under_a_flow_scope() {
    assert!(admits(crate::diagnostics_findings::OP));
    assert!(admits(crate::work_status::OP));
    assert!(admits(crate::agent_facts::OP));
    for refused in [
        "sink.digest",
        "sink.board",
        "sink.room.post",
        "sink.wait_resolve",
        "work.unsettled",
        "manager.status",
        "ask.record",
        "work.spec_command",
    ] {
        assert!(!admits(refused), "{refused} must need its own decision");
    }
}
