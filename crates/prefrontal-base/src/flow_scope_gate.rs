//! Which operations core serves to a flow-carried scope.
//!
//! Core advertises `flow-scopes/v1`, so the daemon opens flow-stamped routes to it
//! and Basal installs a flow manifest that lists core ops. That capability promises
//! a flow-scoped call is handled with flow-correct authority, and core treats a flow
//! as a flow only where it says so. Rather than claim that for every scoped op, this
//! module holds the explicit list of ops that do: a flow-scoped call to anything else
//! is refused with a typed error instead of being served under an authority the op
//! was never written for.
//!
//! The list is deliberately tiny. It grows one op at a time, each with the work that
//! makes that op correct under a flow scope.
use serde_json::{json, Value};

pub const REFUSED: &str = "flow_scope_not_supported";

/// Operations a flow scope may call. `diagnostics.findings` reads core's own
/// findings and returns no other agent's data, so it needs no flow identity beyond
/// the fact that an installed flow asked. `work.status` reads only the calling
/// agent's open work from the daemon stamp. `agent.facts` validates the stamp
/// from Basal, which checks the requested facts against the flow's grant.
pub const FLOW_SCOPE_OPS: &[&str] = &[
    crate::diagnostics_findings::OP,
    crate::work_status::OP,
    crate::agent_facts::OP,
];

/// The exact refusal BASAL maps as final and never retries. Its `message` names the
/// refused op, and its `detail` repeats it beside the ops that are permitted, so the
/// flow author can tell which call was refused and fix the manifest.
pub fn refusal(op: &str) -> Value {
    json!({
        "code": REFUSED,
        "message": message(op),
        "detail": {
            "op": op,
            "allowed_ops": FLOW_SCOPE_OPS,
        },
    })
}

/// The refusal sentence for `op`, built from the allowlist so it cannot drift.
pub fn message(op: &str) -> String {
    format!(
        "{op} does not run under a flow scope; flows may call: {}",
        FLOW_SCOPE_OPS.join(", ")
    )
}

/// Whether `operation` may run under a scope carrying a flow id.
pub fn admits(operation: &str) -> bool {
    FLOW_SCOPE_OPS.contains(&operation)
}

#[cfg(test)]
#[path = "flow_scope_gate_tests.rs"]
mod tests;
