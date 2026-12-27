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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Direct,
    BasalSink,
}

/// Flow-aware operations and the sinks that also require a management route
/// whose verified caller is Basal.
/// `diagnostics.findings` returns no agent data, and `work.status` reads the
/// caller's open work. `agent.facts` validates the stamp from Basal, which checks
/// the requested facts against the flow's grant.
pub const OPERATIONS: &[(&str, Access)] = &[
    (crate::diagnostics_findings::OP, Access::Direct),
    (crate::work_status::OP, Access::Direct),
    (crate::agent_facts::OP, Access::Direct),
    (crate::flow_sinks::DIGEST_OP, Access::BasalSink),
    (crate::flow_sinks::STATUS_OP, Access::BasalSink),
    (crate::flow_sinks::BOARD_OP, Access::BasalSink),
    (crate::flow_sinks::BOARD_READ_OP, Access::BasalSink),
    (crate::flow_sinks::BOARD_WAITS_ON_ME_OP, Access::BasalSink),
    (
        crate::flow_sinks::BOARD_REPORTS_CHECK_IN_OP,
        Access::BasalSink,
    ),
    (crate::flow_sinks::ROOM_POST_OP, Access::BasalSink),
    (crate::flow_notice::SEND, Access::BasalSink),
    (crate::flow_notice::RESOLVE, Access::BasalSink),
    (crate::flow_wait_resolve::OP, Access::BasalSink),
    (crate::work_unsettled::OP, Access::BasalSink),
];

fn direct_operations() -> impl Iterator<Item = &'static str> {
    OPERATIONS
        .iter()
        .filter_map(|&(op, access)| (access == Access::Direct).then_some(op))
}

/// The exact refusal BASAL maps as final and never retries. Its `message` names the
/// refused op, and its `detail` repeats it beside the ops that are permitted, so the
/// flow author can tell which call was refused and fix the manifest.
pub fn refusal(op: &str) -> Value {
    json!({
        "code": REFUSED,
        "message": message(op),
        "detail": {
            "op": op,
            "allowed_ops": direct_operations().collect::<Vec<_>>(),
        },
    })
}

/// The refusal sentence for `op`, built from the allowlist so it cannot drift.
pub fn message(op: &str) -> String {
    format!(
        "{op} does not run under a flow scope; flows may call: {}",
        direct_operations().collect::<Vec<_>>().join(", ")
    )
}

/// Whether `operation` may run under a scope carrying a flow id.
pub fn admits(operation: &str) -> bool {
    OPERATIONS.contains(&(operation, Access::Direct))
}

/// Whether Basal can dispatch this operation as a scoped sink.
pub fn is_scoped_sink(operation: &str) -> bool {
    OPERATIONS.contains(&(operation, Access::BasalSink))
}

#[cfg(test)]
#[path = "flow_scope_gate_tests.rs"]
mod tests;
