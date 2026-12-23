//! Read-only repository tools for the spec aggregator's round merge.
//!
//! Without them the aggregator folds findings with nothing to check them against:
//! a finding that turns on a repository fact gets answered by a mechanism the
//! aggregator makes up, and that invention becomes the next round's blocker. The
//! round-merge send therefore declares a fixed set of AFT read tools. Broca runs AFT
//! against the project root the session is bound to, so the merge session is bound
//! to a detached checkout of the commit the campaign's evidence was gathered at,
//! never to the caller's live working tree. The checkout is recorded in the
//! attempt's registry context so every later operation on that session (send,
//! status, cancel, transcript) binds to the same place.

#[cfg(test)]
use std::path::PathBuf;

use prefrontal_core::consult::{ConsultKind, ConsultPhase};
use serde_json::{json, Value};

/// The AFT tools a merge may call: read a file (or a line range, or list a
/// directory), search file contents by regular expression, and find files by glob.
/// AFT's ranked `search` is left out on purpose: for a checkout of a repository it
/// already indexes, AFT borrows the index of that other checkout, so its hits could
/// describe the live tree instead of the pinned commit. `read`, `grep` and `glob`
/// were checked against a checkout whose files differ from the live tree and returned
/// the pinned content. They are declared sorted by name so two merges built from the
/// same catalog carry byte-identical tool declarations; a reordered tool list would
/// silently miss the provider's prompt cache.
pub const SPEC_MERGE_READ_TOOL_NAMES: &[&str] = &["glob", "grep", "read"];

/// Repository reads the prompt allows one merge. When recorded production merges
/// were re-run with these tools offered, each run used 14 to 31 reads, and most runs
/// over rounds whose findings turned on repository facts used about 30.
pub const SPEC_MERGE_READ_CALL_BUDGET: usize = 30;

pub use prefrontal_base::llm_runner_consumer::service_items::SPEC_MERGE_CHECKOUT_CONTEXT_KEY;

/// Registry-context key holding the commit that checkout is detached at.
pub const SPEC_MERGE_COMMIT_CONTEXT_KEY: &str = "repositoryReadCommit";

/// The subject key of the aggregator's round-merge attempt. Its re-asks and
/// replacements keep a subject key that starts with it.
const SPEC_AGGREGATOR_SUBJECT: &str = "spec-aggregator";

/// The module id this process declares its own tools under.

/// True for the aggregator's round-merge send (and its re-asks), the only send that
/// gets repository reads. The pass that applies a refire's chair rulings to the draft
/// runs in the fanout phase, and an extra evidence gather requested during the merge
/// runs under its own request key, so neither matches.
pub fn is_spec_aggregator_merge(kind: ConsultKind, phase: ConsultPhase, subject_key: &str) -> bool {
    kind == ConsultKind::Spec
        && phase == ConsultPhase::Merge
        && subject_key.starts_with(SPEC_AGGREGATOR_SUBJECT)
}

/// Pick the merge's read tools out of an AFT catalog: only the names in
/// [`SPEC_MERGE_READ_TOOL_NAMES`], never a tool this process serves itself, one
/// declaration per name, sorted by name.
pub fn spec_merge_read_tool_declarations(catalog_tools: &[Value]) -> Vec<Value> {
    let mut tools: Vec<Value> = Vec::new();
    for tool in catalog_tools {
        let Some(name) = tool.get("name").and_then(Value::as_str) else {
            continue;
        };
        if !SPEC_MERGE_READ_TOOL_NAMES.contains(&name)
            || tool
                .get("module")
                .and_then(Value::as_str)
                .is_some_and(prefrontal_core::is_self)
            || tools.iter().any(|kept| kept["name"] == json!(name))
        {
            continue;
        }
        tools.push(tool.clone());
    }
    tools.sort_by(|a, b| {
        a["name"]
            .as_str()
            .unwrap_or_default()
            .cmp(b["name"].as_str().unwrap_or_default())
    });
    tools
}

/// The merge send's complete tool surface: emit_section first, then the read tools
/// in their sorted order.
pub fn spec_merge_tool_surface(read_tools: &[Value]) -> Value {
    let mut tools = vec![super::emit_section_tool_declaration()];
    tools.extend(read_tools.iter().cloned());
    Value::Array(tools)
}

/// True when a send's tool surface carries a repository read tool, which is what
/// makes the merge a multi-step tool loop.
pub fn spec_merge_declares_repository_reads(tools: &Value) -> bool {
    tools.as_array().is_some_and(|tools| {
        tools.iter().any(|tool| {
            tool.get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| SPEC_MERGE_READ_TOOL_NAMES.contains(&name))
                && !tool
                    .get("module")
                    .and_then(Value::as_str)
                    .is_some_and(prefrontal_core::is_self)
        })
    })
}

pub use prefrontal_base::llm_runner_consumer::service_items::spec_merge_checkout;

/// The paragraph appended to the merge prompt when the read tools are declared: which
/// commit they read, the call budget, and how to cite what was read.
pub fn spec_merge_reads_instruction(commit: &str, read_tools: &[Value]) -> String {
    let names = read_tools
        .iter()
        .filter_map(|tool| tool.get("name").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join(", ");
    let short = commit.get(..12).unwrap_or(commit);
    format!(
        "REPOSITORY READS\n\
You have read-only repository tools ({names}) over the repository at commit {short}, the commit the evidence package was gathered at. Use at most {budget} calls in this merge. Pass repository-relative paths, never absolute ones: relative paths resolve inside the pinned commit, and the live working tree is not what the panel reviewed.\n\
Read to settle a finding that turns on a repository fact, and before writing any mechanism the draft does not already state. Cite what you read in the section text or the finding detail as path:start-end. A read that settles nothing does not license a new mechanism: add only what the draft or a finding calls for.",
        budget = SPEC_MERGE_READ_CALL_BUDGET,
    )
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Test stand-in for the daemon's AFT catalog, read by the round merge instead
    /// of the live catalog socket.
    static CATALOG_FOR_TEST: std::cell::RefCell<Option<Vec<Value>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(any(test, feature = "test-support"))]
pub fn set_spec_merge_catalog_for_test(tools: Option<Vec<Value>>) {
    CATALOG_FOR_TEST.with(|slot| *slot.borrow_mut() = tools);
}

#[cfg(any(test, feature = "test-support"))]
pub fn spec_merge_catalog_for_test() -> Option<Vec<Value>> {
    CATALOG_FOR_TEST.with(|slot| slot.borrow().clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn aft_tool(name: &str) -> Value {
        json!({
            "name": name,
            "description": format!("{name} description"),
            "input_schema": {"type": "object"},
            "module": "aft",
        })
    }

    #[test]
    fn read_tools_are_filtered_deduplicated_and_sorted_by_name() {
        let catalog = vec![
            aft_tool("zoom"),
            aft_tool("search"),
            aft_tool("read"),
            aft_tool("edit"),
            aft_tool("grep"),
            aft_tool("read"),
            json!({"name": "glob", "module": prefrontal_core::MODULE_ID}),
            aft_tool("glob"),
        ];
        let names: Vec<String> = spec_merge_read_tool_declarations(&catalog)
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(names, ["glob", "grep", "read"]);
    }

    #[test]
    fn tool_surface_is_byte_identical_for_the_same_catalog_in_any_order() {
        let forward = vec![
            aft_tool("glob"),
            aft_tool("grep"),
            aft_tool("read"),
            aft_tool("search"),
        ];
        let mut reversed = forward.clone();
        reversed.reverse();
        let first = spec_merge_tool_surface(&spec_merge_read_tool_declarations(&forward));
        let second = spec_merge_tool_surface(&spec_merge_read_tool_declarations(&reversed));
        assert_eq!(first.to_string(), second.to_string());
        assert_eq!(first[0]["name"], "emit_section");
        assert!(spec_merge_declares_repository_reads(&first));
        assert!(!spec_merge_declares_repository_reads(
            &spec_merge_tool_surface(&[])
        ));
    }

    #[test]
    fn checkout_is_read_back_from_the_registry_context() {
        let context =
            json!({"spec": true, SPEC_MERGE_CHECKOUT_CONTEXT_KEY: "/tmp/checkout"}).to_string();
        assert_eq!(
            spec_merge_checkout(Some(&context)),
            Some(PathBuf::from("/tmp/checkout"))
        );
        assert_eq!(spec_merge_checkout(Some(r#"{"spec":true}"#)), None);
        assert_eq!(spec_merge_checkout(None), None);
    }

    #[test]
    fn only_the_round_merge_subject_is_an_aggregator_merge() {
        assert!(is_spec_aggregator_merge(
            ConsultKind::Spec,
            ConsultPhase::Merge,
            "spec-aggregator"
        ));
        assert!(!is_spec_aggregator_merge(
            ConsultKind::Spec,
            ConsultPhase::Merge,
            "delta-request"
        ));
        assert!(!is_spec_aggregator_merge(
            ConsultKind::Spec,
            ConsultPhase::Fanout,
            "spec-aggregator"
        ));
    }

    #[test]
    fn reads_instruction_states_commit_budget_and_citation_form() {
        let tools = vec![aft_tool("grep"), aft_tool("read")];
        let text = spec_merge_reads_instruction("0123456789abcdef0123", &tools);
        assert!(text.contains("commit 0123456789ab"));
        assert!(text.contains("(grep, read)"));
        assert!(text.contains("at most 30 calls"));
        assert!(text.contains("path:start-end"));
    }
}
