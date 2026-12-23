//! Dispatch admission for scoped calls, plus core shell admission on every route.
//!
//! The daemon admits carriers to modules, not individual operations. This table
//! narrows that admission before either core dispatch surface runs. It grants
//! access to an operation, not authority over its data: text/model changes still
//! check the live scope, epoch and stamped agent in their existing scope gate.

use serde_json::Value;
use subc_protocol::scope::ScopeStamp;
use subc_protocol::{ErrorBody, Principal};

pub const NOT_PERMITTED: &str = "carrier_op_not_permitted";

#[derive(Clone, Copy)]
enum Carrier {
    Reserved(&'static str),
    WorkerRunner,
    Direct,
    Owner,
    Rendering,
}

#[derive(Clone, Copy)]
enum Grant {
    SessionState,
    SessionAuthority,
    HeadExact(&'static str),
    ProgramHeadTools,
    ProgramMetadata,
    Exact(&'static str),
    CatalogTools,
    CatalogText,
}

const ALLOWLIST: &[(Carrier, &[Grant])] = &[
    (Carrier::Reserved("aft"), &[Grant::Exact("verify_approval")]),
    (
        Carrier::Reserved("cingulate"),
        &[Grant::Exact(crate::session_notice::auth::OP)],
    ),
    (
        Carrier::WorkerRunner,
        &[
            Grant::Exact("role.describe"),
            Grant::CatalogTools,
            // Core declares these tools for its Broca workers and internal
            // research/merge/planning runs. Their handlers still enforce the
            // task, gather, attempt and checkout boundaries.
            Grant::Exact("ask"),
            Grant::Exact("notify"),
            Grant::Exact("sidekick"),
            Grant::Exact("knowhow"),
            Grant::Exact("edit"),
            Grant::Exact("bash"),
            Grant::Exact("record_evidence"),
            Grant::Exact("emit_section"),
            Grant::Exact("git_history"),
            // Sidekick lead and review sessions read their capture through
            // core; the handler serves only sessions core bound a capture to.
            Grant::Exact("changed_text"),
            // A sidekick lead hands questions to readers through core; the
            // handler serves only lead sessions core opened.
            Grant::Exact("research"),
            // Sidekick readers read structured JSON through core's bounded reader
            // tool, served beside git_history to the same Broca reader sessions.
            Grant::Exact("read_json"),
            // A Broca head reads its own agent's open work from its own scope.
            Grant::HeadExact(crate::work_status::OP),
        ],
    ),
    (
        Carrier::Reserved("subc-mcp"),
        &[Grant::Exact("role.describe"), Grant::CatalogTools],
    ),
    (
        Carrier::Direct,
        &[
            Grant::Exact("role.describe"),
            Grant::CatalogTools,
            // A head reads its own agent's open work from its own session scope.
            Grant::HeadExact(crate::work_status::OP),
        ],
    ),
    (
        Carrier::Reserved("basal"),
        &[
            Grant::ProgramHeadTools,
            Grant::ProgramMetadata,
            // These management operations already authorize basal by its
            // attested principal and approved flow-install grants. Scoping a
            // call must not hide them behind the ask-only fallback.
            Grant::Exact(crate::codemode_scope::OPEN),
            Grant::Exact(crate::codemode_scope::CLOSE),
            Grant::Exact(crate::flow_sinks::DIGEST_OP),
            Grant::Exact(crate::flow_sinks::STATUS_OP),
            Grant::Exact(crate::flow_sinks::BOARD_OP),
            Grant::Exact(crate::flow_sinks::ROOM_POST_OP),
            Grant::Exact(crate::flow_notice::SEND),
            Grant::Exact(crate::flow_notice::RESOLVE),
            Grant::Exact(crate::flow_wait_resolve::OP),
            Grant::Exact(crate::flow_sinks::BOARD_READ_OP),
            Grant::Exact(crate::flow_sinks::BOARD_WAITS_ON_ME_OP),
            Grant::Exact(crate::flow_sinks::BOARD_REPORTS_CHECK_IN_OP),
            Grant::Exact(crate::work_unsettled::OP),
            Grant::Exact(crate::agent_facts::OP),
            Grant::Exact(crate::digest_events::OP),
            // A flow's own diagnosis of core: the op reports what core knows is
            // wrong, and its handler reads no other agent's data.
            Grant::Exact(crate::diagnostics_findings::OP),
            // A flow's view of its own agent's open work: the handler resolves
            // the owner from core's own flow-scope row and reads only that
            // agent's standalone items and campaign slices.
            Grant::Exact(crate::work_status::OP),
        ],
    ),
    (
        Carrier::Reserved(prefrontal_core::MODULE_ID),
        &[
            // A head's provider-tool call reaches core's own sidekick through
            // core's relay, so core carries it under the head's scope. The
            // handler still requires the caller to be a registered head.
            Grant::HeadExact("sidekick"),
            // The same relay carries a head's `review` calls; the handler
            // still requires the caller to be a live head and party to the
            // review it names.
            Grant::HeadExact("review"),
            // Core's provider relay carries these calls under the head's own
            // scope. The handlers also resolve and authorize the live caller.
            Grant::HeadExact("inbox"),
            // The same relay carries a head's `notify` calls. The handler takes
            // the sender from the head's own scope, never from the call.
            Grant::HeadExact("notify"),
            // And a head's `say` calls, under the same rule: the handler takes the
            // speaking agent from the head's own scope, never from the call.
            Grant::HeadExact("say"),
            // Core lists its own tools when it composes a head's tool set or a
            // codemode program's catalog, under that head's or program's scope.
            // Listing tools reads nothing outside core and grants no text.
            Grant::CatalogTools,
        ],
    ),
    (
        Carrier::Owner,
        &[
            Grant::CatalogText,
            Grant::Exact(crate::session_model::OP),
            Grant::SessionState,
            Grant::SessionAuthority,
            // A head reading core's own diagnosis from its own session scope;
            // the head check keeps a worker from reading it under its head's scope.
            Grant::HeadExact(crate::diagnostics_findings::OP),
            // A head reads its own agent's open work from its own session scope;
            // the handler resolves the agent from the stamped scope, never params.
            Grant::HeadExact(crate::work_status::OP),
        ],
    ),
    (
        Carrier::Rendering,
        &[
            Grant::CatalogText,
            Grant::Exact(crate::session_model::OP),
            Grant::SessionState,
            Grant::SessionAuthority,
        ],
    ),
];

/// Whether a request needs the scope's rendering-carrier list. A catalog with
/// text must satisfy text admission even when it also requests tools.
pub fn needs_rendering_carriers(operation: &str, params: &Value) -> bool {
    operation == crate::session_model::OP
        || is_session_state_operation(operation)
        || is_session_authority_operation(operation)
        || (operation == "tool.catalog" && params.get("system_text").is_some_and(|v| !v.is_null()))
}

/// These families have a second, live scope and caller-identity gate in core.
pub fn is_session_state_operation(operation: &str) -> bool {
    (operation.starts_with("board.")
        && !matches!(
            operation,
            crate::flow_sinks::BOARD_READ_OP
                | crate::flow_sinks::BOARD_WAITS_ON_ME_OP
                | crate::flow_sinks::BOARD_REPORTS_CHECK_IN_OP
        ))
        || operation.starts_with("rooms.")
}

/// Operations whose caller session is authority, rather than a query target.
/// These still require a live session scope. Identity writes keep their checks
/// for the primary operator or the agent's own session; ask changes keep their
/// check that the caller is the session that filed the ask; worker launches
/// keep their check that the parent they name is the calling session.
pub fn is_session_authority_operation(operation: &str) -> bool {
    is_worker_launch_operation(operation)
        || matches!(
            operation,
            "agent.create"
                | "agent.rename"
                | "agent.update_tag"
                | "agent.set_labels"
                | "agent.set_avatar"
                | "agent.set_github_identity"
                | "agent.dispose"
                | "agent.merge"
                | "agent.import"
                | "agent.adopt_cutover"
                | "agent.flip_residence"
                | "ask.record"
                | "ask.get"
                | "ask.append_context"
                | "ask.request_clarification"
                | "ask.update_user_ask"
                | "ask.resolve_user_ask"
                | "ask.resolve_user_ask_checked"
                | "ask.supervisor_answer"
                | "ask.supervisor_escalate"
                | "ask.persist_answer"
                | "ask.list_pending_for_user"
        )
}

/// Refusal code for a worker launch from a session that is not a registered
/// head (or a worker running under one).
pub const HEAD_NOT_REGISTERED: &str = "head_not_registered";

/// Operations that start a standalone worker for the calling session.
///
/// A worker's scope names the head that launched it, and core admits the
/// worker's asks only under a registered head's scope. A session with no head
/// scope could otherwise launch workers that can never ask anything, so these
/// launches need the caller's verified per-session route, like asks do. Core's
/// own campaign dispatch calls the launch function directly, not through these
/// wire operations, so it is not gated here.
pub fn is_worker_launch_operation(operation: &str) -> bool {
    operation == "manager.launch"
}

/// Admit using only the daemon-attested bind principal and scope stamp, never a
/// principal claimed in params. Except for core's Broca-only shell, unscoped
/// host-plugin calls retain their existing per-session principal selection.
pub fn check(
    principal: Option<&Principal>,
    stamp: Option<&ScopeStamp>,
    rendering_carriers: &[Principal],
    operation: &str,
    params: &Value,
) -> Result<(), ErrorBody> {
    if operation == crate::session_notice::auth::OP {
        return crate::session_notice::auth::authorize(principal)
            .map_err(|e| ErrorBody::new(e.code, e.message));
    }
    if operation == crate::digest_events::OP {
        crate::digest_events::reader_flow(principal, stamp)?;
    }
    if crate::codemode_scope::handles(operation)
        && !matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "basal")
    {
        return Err(ErrorBody::new(
            NOT_PERMITTED,
            "codemode run scopes require reserved:basal",
        ));
    }
    // Core's legacy shell tool is for the daemon-attested Broca carrier only.
    // Host plugins and ordinary local clients use their own shell provider;
    // removing a scope must not turn core into an arbitrary process launcher.
    if operation == "bash"
        && !matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "broca"
            || module_id == "thalamus-harness" && stamp.is_some_and(|stamp| stamp.kind == subc_protocol::scope::ScopeKind::Worker))
    {
        return Err(ErrorBody::new(
            NOT_PERMITTED,
            "only an admitted worker runner may call core bash",
        ));
    }
    let Some(stamp) = stamp else {
        return Ok(());
    };
    // Connected Devices forwards a paired phone's, app's or computer's call
    // under a federated scope once core declares `scope-federated/v1`. That
    // scope only names the peer. The same call arriving unscoped is admitted
    // above and authorized by its handler from the route's paired-peer
    // identity, so the federated scope must not narrow it to this table.
    if stamp.kind == subc_protocol::scope::ScopeKind::Federated
        && matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "callosum")
    {
        return Ok(());
    }
    let text = needs_rendering_carriers(operation, params);
    if stamp.kind == subc_protocol::scope::ScopeKind::Worker
        && matches!(&stamp.owner, Principal::Reserved { module_id }
            if !prefrontal_core::identity::same_module(module_id, prefrontal_core::MODULE_ID))
    {
        let owner = principal
            .is_some_and(|principal| crate::scope_owner::same_principal(principal, &stamp.owner));
        match operation {
            "role.describe" if owner => return Ok(()),
            // This catalog can include static Sidekick instructions, not agent role material.
            "tool.catalog" if owner || is_worker_runner(principal, stamp) => return Ok(()),
            "sidekick" if owner => {
                return Err(ErrorBody::new(
                    NOT_PERMITTED,
                    "The module that owns this session may list its tools, but only the session's runner may call sidekick.",
                ))
            }
            _ => {}
        }
    }
    let permitted = principal.is_some_and(|principal| {
        ALLOWLIST.iter().any(|(carrier, grants)| {
            let matches_carrier = match carrier {
                Carrier::Reserved(expected) => {
                    matches!(principal, Principal::Reserved { module_id } if prefrontal_core::identity::same_module(module_id, expected))
                }
                Carrier::WorkerRunner => is_worker_runner(Some(principal), stamp),
                Carrier::Direct => *principal == Principal::Direct,
                Carrier::Owner => crate::scope_owner::same_principal(principal, &stamp.owner),
                Carrier::Rendering => rendering_carriers.iter().any(|allowed| crate::scope_owner::same_principal(allowed, principal)),
            };
            matches_carrier
                && grants.iter().any(|grant| match grant {
                    Grant::SessionState => is_session_state_operation(operation),
                    Grant::SessionAuthority => {
                        is_session_authority_operation(operation)
                            && (matches!(stamp.kind, subc_protocol::scope::ScopeKind::Head)
                                || !operation.starts_with("agent."))
                    }
                    Grant::Exact(expected) => operation == *expected,
                    Grant::HeadExact(expected) => {
                        operation == *expected
                            && matches!(stamp.kind, subc_protocol::scope::ScopeKind::Head)
                    }
                    // The handler resolves the durable run and its live head
                    // before executing; this grant only admits the operation.
                    Grant::ProgramHeadTools => {
                        stamp.kind == subc_protocol::scope::ScopeKind::Ephemeral
                            && crate::codemode_head::handles(operation)
                    }
                    Grant::ProgramMetadata => {
                        stamp.kind == subc_protocol::scope::ScopeKind::Ephemeral
                            && (operation == "role.describe"
                                || operation == "tool.catalog" && !text)
                    }
                    Grant::CatalogTools => operation == "tool.catalog" && !text,
                    Grant::CatalogText => operation == "tool.catalog" && text,
                })
        })
    });
    if permitted {
        Ok(())
    } else {
        Err(ErrorBody::new(
            NOT_PERMITTED,
            format!("carrier {principal:?} may not call {operation:?} under this scope"),
        ))
    }
}

/// The daemon attests the calling module, so a reserved runner principal is
/// the session's runner. Thalamus also hosts heads, so it counts as a worker
/// runner only under a worker scope.
fn is_worker_runner(principal: Option<&Principal>, stamp: &ScopeStamp) -> bool {
    matches!(principal, Some(Principal::Reserved { module_id })
        if module_id == "broca" || module_id == "thalamus-harness"
            && stamp.kind == subc_protocol::scope::ScopeKind::Worker)
}

/// Plan fetches and session metadata keep their existing carrier checks. Tool
/// execution on a V2 worker instead uses its frozen composition, not the mason
/// helper grants in the general carrier table.
pub fn needs_session_plan(operation: &str) -> bool {
    !matches!(operation, "role.describe" | "tool.catalog") && operation != crate::session_model::OP
}

pub fn check_session_plan(
    principal: Option<&Principal>,
    composition: &Value,
    operation: &str,
) -> Result<(), ErrorBody> {
    let permitted = matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "broca" || module_id == "thalamus-harness")
        && session_plan_operations(composition).contains(&operation);
    if permitted {
        Ok(())
    } else {
        Err(ErrorBody::new(
            NOT_PERMITTED,
            format!("carrier {principal:?} may not call {operation:?} under this scope"),
        ))
    }
}

/// Names a runner may still call on core from a cached head plan, even though
/// head plans now place these tools with their owners.
pub fn is_retired_runner_head_relay(operation: &str) -> bool {
    matches!(
        operation,
        "browser_use" | "computer_use" | "web_search" | "code_search"
    )
}

/// The retired relay names that `plan` still lists under core's own provider
/// entry. A head whose plan lists any of them calls core for a tool core no
/// longer serves, until a recomposed plan places the tool with its owner.
pub fn retired_relays_in_plan(plan: &Value) -> impl Iterator<Item = &str> {
    plan["composition"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|provider| {
            provider["provider"]
                .as_str()
                .is_some_and(prefrontal_core::is_self)
        })
        .flat_map(|provider| provider["tools"].as_array().into_iter().flatten())
        .filter_map(|tool| tool["name"].as_str())
        .filter(|name| is_retired_runner_head_relay(name))
}

/// A head moved onto a runner (`runner_head.adopt`) is driven by that runner
/// module, the way Broca drives the sessions it hosts. Under that head's scope
/// the runner fetches the plan's items (`role.describe`, `tool.catalog`, with
/// the persona text the plan names) and runs exactly the core tools the plan
/// lists. Retired relay names are admitted only so the handler can return a
/// stale-plan refusal. Other operations outside the plan are refused.
/// `runner_module` comes from core's own binding row, never from the caller.
pub fn check_runner_head_plan(
    principal: Option<&Principal>,
    runner_module: &str,
    composition: &Value,
    operation: &str,
) -> Result<(), ErrorBody> {
    let is_runner =
        matches!(principal, Some(Principal::Reserved { module_id }) if module_id == runner_module);
    // Core lists its own tools under the head's scope when it composes the
    // head's plan; that read is core's, not the runner's.
    let is_core_listing = operation == "tool.catalog"
        && matches!(principal, Some(Principal::Reserved { module_id }) if prefrontal_core::is_self(&module_id));
    let permitted = is_core_listing
        || is_runner
            && (matches!(operation, "role.describe" | "tool.catalog")
                || is_retired_runner_head_relay(operation)
                || session_plan_operations(composition).contains(&operation));
    if permitted {
        Ok(())
    } else {
        Err(ErrorBody::new(
            NOT_PERMITTED,
            format!(
                "carrier {principal:?} may not call {operation:?} under this runner head's scope"
            ),
        ))
    }
}

fn session_plan_operations(composition: &Value) -> Vec<&str> {
    composition["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|provider| {
            provider["provider"]
                .as_str()
                .is_some_and(prefrontal_core::is_self)
        })
        .filter_map(|provider| provider["tools"].as_array())
        .flatten()
        .filter_map(|tool| tool["name"].as_str())
        .collect()
}

#[cfg(test)]
mod federated_tests {
    use super::*;
    use serde_json::json;
    use subc_protocol::scope::ScopeKind;

    fn reserved(module_id: &str) -> Principal {
        Principal::Reserved {
            module_id: module_id.into(),
        }
    }

    #[test]
    fn a_paired_device_call_under_a_federated_scope_is_admitted_like_an_unscoped_one() {
        let stamp = ScopeStamp::new(reserved("callosum"), "fed-phone", 1, ScopeKind::Federated);
        for operation in [
            "notice.list",
            "review.list",
            "artifact.stat",
            "fleet.status",
        ] {
            assert!(
                check(None, None, &[], operation, &json!({})).is_ok(),
                "{operation} unscoped"
            );
            assert!(
                check(
                    Some(&reserved("callosum")),
                    Some(&stamp),
                    &[],
                    operation,
                    &json!({})
                )
                .is_ok(),
                "{operation} federated"
            );
        }
    }

    #[test]
    fn only_connected_devices_carries_a_federated_scope_past_the_table() {
        let stamp = ScopeStamp::new(reserved("callosum"), "fed-phone", 1, ScopeKind::Federated);
        let refused = check(
            Some(&reserved("aft")),
            Some(&stamp),
            &[],
            "notice.list",
            &json!({}),
        )
        .unwrap_err();
        assert_eq!(refused.code, NOT_PERMITTED);
    }
}
