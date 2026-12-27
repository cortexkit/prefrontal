//! Facts included with a prepared checkout.

use serde_json::{json, Value};

/// Prefix of the preparation fact that reports a preparation run; its remainder is the
/// `prepared:` line of the worktree context.
const PREPARED_PREFIX: &str = "Worktree prepared: ";
/// The preparation fact for a worktree where no prerequisite command ran.
const NOTHING_PREPARED: &str = "no prerequisite commands (skipped)";

/// Core's worktree context for a worker's first message: facts only, built from the task's
/// own worktree record. The first line of a successful preparation fact becomes the
/// `prepared:` line, left out when no command ran; any other preparation text (a build
/// failure, restored files, hydration or carry notices) follows the block unchanged.
/// A launching host's own context template, which older bundles still send, is ignored.
pub fn worktree_context_block(
    wt: &crate::worktree::TaskWorktree,
    preparation_fact: &str,
) -> String {
    let mut block = format!(
        "<worktree_context>\nworktree_path: {}\nbranch: {}\nbase_sha: {}\nparent_repo_root: {}\n",
        wt.path, wt.branch, wt.base_sha, wt.repo_root
    );
    let mut rest = preparation_fact;
    if let Some(prepared) = preparation_fact.strip_prefix(PREPARED_PREFIX) {
        let (line, after) = prepared.split_once('\n').unwrap_or((prepared, ""));
        if line != NOTHING_PREPARED {
            block.push_str(&format!("prepared: {line}\n"));
        }
        rest = after;
    }
    block.push_str("</worktree_context>");
    let rest = rest.trim();
    if !rest.is_empty() {
        block.push_str("\n\n");
        block.push_str(rest);
    }
    block
}

/// Prepend `block` to the first text part of a prompt body. The body shape is the
/// launch prompt body ({agent, model?, system?, tools?, parts:[{type:"text", text}]});
/// the worker's own prompt text stays intact after the block.
pub fn prepend_to_first_text(body: &str, block: &str) -> String {
    let Ok(mut root) = serde_json::from_str::<Value>(body) else {
        return body.to_string();
    };
    if let Some(parts) = root.get_mut("parts").and_then(Value::as_array_mut) {
        if let Some(first) = parts
            .iter_mut()
            .find(|p| p.get("type").and_then(Value::as_str) == Some("text"))
        {
            let existing = first.get("text").and_then(Value::as_str).unwrap_or("");
            first["text"] = json!(format!("{block}\n\n{existing}"));
        }
    }
    serde_json::to_string(&root).unwrap_or_else(|_| body.to_string())
}
