//! The omission unit a consult package records when its evidence is cut to fit
//! the package token budget.

use serde_json::{json, Value};

use super::GATHERER_SOURCE_TOOL;

pub(super) fn package_budget_omission_json(
    unit_id: &str,
    dropped: usize,
    max_tokens: usize,
    git_head: &str,
) -> Value {
    json!({
        "id": unit_id,
        "kind": "omission",
        "what": format!("{dropped} evidence units"),
        "why": "budget",
        "detail": format!(
            "The ordered suffix was omitted so the complete rendered package fits maxPackageTokens={max_tokens}."
        ),
        "source": {
            "tool": GATHERER_SOURCE_TOOL,
            "args": {
                "droppedUnitCount": dropped,
                "maxPackageTokens": max_tokens,
            }
        },
        "gatheredAtGitHead": git_head,
    })
}
