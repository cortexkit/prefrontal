use super::{CoreState, RouteContext, RouteSurface, PREFRONTAL_MODULE_ID};
use crate::management_request::store::{call, StoreContext};
use crate::operations::Op;
use prefrontal_core::identity::same_module;
use prefrontal_core_module::{
    artifacts_v2::{self, ArtifactAccess, ArtifactCaller, ArtifactOpError},
    op_error::OpError,
};
use prefrontal_core_store::{
    agent_registry::AgentRole, session_scope::SessionScopeKind, AlfonsoCoreStore,
};
use serde_json::Value;
use subc_protocol::{scope::ScopeKind, Principal};

pub(super) fn module_caller<'a>(
    route: Option<&'a RouteContext>,
    method: &str,
) -> Option<(&'a RouteContext, &'a str)> {
    delegated_module(route.filter(|_| artifacts_v2::is_module_write(method)))
}

fn delegated_module(route: Option<&RouteContext>) -> Option<(&RouteContext, &str)> {
    let route = route?;
    if route.surface != RouteSurface::Management {
        return None;
    }
    let Principal::Reserved { module_id } = route.carrier.as_ref()? else {
        return None;
    };
    // Core's own caller keeps the existing session-based artifact authority.
    (!same_module(module_id, PREFRONTAL_MODULE_ID)).then_some((route, module_id))
}

pub(super) fn head_module_reader(route: Option<&RouteContext>) -> Option<&RouteContext> {
    let (route, _) = delegated_module(route)?;
    // Calls attested by Callosum as operator calls keep the separate app read path.
    (!route.fed_operator
        && route
            .scope
            .as_ref()
            .is_some_and(|stamp| stamp.kind == ScopeKind::Head))
    .then_some(route)
}

pub(super) fn admits_delegation(route: Option<&RouteContext>, method: &str) -> bool {
    module_caller(route, method).is_some()
        || (is_range_read(method) && head_module_reader(route).is_some())
}

pub(super) fn is_range_read(method: &str) -> bool {
    use crate::operations::Op;
    matches!(
        Op::from_name(method),
        Some(Op::ArtifactStat | Op::ArtifactReadRange)
    )
}

pub(super) fn dispatch(
    store: &crate::SharedStore,
    route: &RouteContext,
    module_id: &str,
    op: Op,
    params: Value,
) -> Result<(Value, String), OpError> {
    let (caller, session) = head_caller(store, route).map_err(write_refusal)?;
    call(
        op,
        params,
        store,
        StoreContext {
            artifact_maker: Some((&caller, module_id)),
            ..StoreContext::default()
        },
    )
    .map(|value| (value, session))
}

pub(crate) fn with_access(
    store: &AlfonsoCoreStore,
    context: &StoreContext<'_>,
    reader: bool,
    run: impl FnOnce(ArtifactAccess<'_>) -> Result<Value, ArtifactOpError>,
) -> Result<Value, OpError> {
    if let Some((caller, module)) = context.artifact_maker {
        return run(ArtifactAccess {
            caller: Some(caller),
            maker_module: Some(module),
            ..ArtifactAccess::default()
        })
        .map_err(artifact_error);
    }
    let project = match context.route_binding {
        Some(binding) if binding.is_well_formed() => Some(binding.project_id.as_str()),
        Some(_) => {
            return Err(artifact_error(ArtifactOpError::new(
                "artifact_scope_unresolved",
                "the artifact route binding is malformed",
            )))
        }
        None => None,
    };
    let (caller, unresolved_project_binding) = if reader && context.operator_app {
        (None, false)
    } else if reader {
        let (caller, unresolved) =
            artifacts_v2::caller_from_route_for_read(store, context.principal, project)
                .map_err(artifact_error)?;
        (Some(caller), unresolved)
    } else {
        (
            Some(
                artifacts_v2::caller_from_route(store, context.principal, project)
                    .map_err(artifact_error)?,
            ),
            false,
        )
    };
    run(ArtifactAccess {
        caller: caller.as_ref(),
        paired_phone_operator: context.operator_app,
        unresolved_project_binding,
        maker_module: None,
    })
    .map_err(artifact_error)
}

fn artifact_error(error: ArtifactOpError) -> OpError {
    OpError {
        detail: None,
        code: error.code,
        message: error.message,
        retry_after_ms: None,
    }
}

pub(super) fn head_caller(
    store: &AlfonsoCoreStore,
    route: &RouteContext,
) -> Result<(ArtifactCaller, String), &'static str> {
    let scope_required = "artifact_head_scope_required";
    let not_head = "artifact_scope_agent_not_head";
    let stamp = route
        .scope
        .as_ref()
        .filter(|stamp| {
            stamp.kind == ScopeKind::Head
                && matches!(&stamp.owner, Principal::Reserved { module_id }
            if same_module(module_id, PREFRONTAL_MODULE_ID))
        })
        .ok_or(scope_required)?;
    // The daemon attests the carrier; Prefrontal checks that the stamp still
    // names the same live head scope as its own store.
    let row = store
        .session_scope_for_ref(&stamp.scope_ref)
        .map_err(|_| "store_error")?
        .filter(|row| {
            row.kind == SessionScopeKind::Head
                && row.removed_at.is_none()
                && row.scope_epoch == stamp.scope_epoch
        })
        .ok_or(scope_required)?;
    let agent_id = stamp
        .attributes
        .agent_id
        .as_deref()
        .filter(|id| row.agent_id.as_deref() == Some(*id))
        .ok_or(not_head)?;
    let agent = store
        .get_agent_row(agent_id)
        .map_err(|_| "store_error")?
        .filter(|agent| {
            agent.terminal.is_none()
                && matches!(
                    agent.role,
                    AgentRole::Head | AgentRole::WorkspaceHead | AgentRole::Hiree
                )
        })
        .ok_or(not_head)?;

    let project_id = match route.binding_snapshot() {
        Some(binding) if binding.is_well_formed() => Some(binding.project_id),
        None if agent.project_id.is_none() => None,
        _ => return Err("artifact_scope_unresolved"),
    };
    let bound = row.bound_session.as_deref().ok_or(scope_required)?;
    let prefix = format!("{}:", row.harness.as_str());
    Ok((
        ArtifactCaller {
            agent_id: agent.agent_id,
            project_id,
        },
        bound.strip_prefix(&prefix).unwrap_or(bound).to_owned(),
    ))
}

fn write_refusal(code: &'static str) -> OpError {
    let message = match code {
        "artifact_head_scope_required" => "A module can create an artifact only on a Fonso's head scope: open the route under the scope the tool call arrived on. Worker runs and unscoped routes can't create one.",
        "artifact_scope_agent_not_head" => "This route's scope doesn't belong to a live Fonso, so no artifact was created.",
        _ => "Prefrontal couldn't tell which project this route's scope belongs to, so no artifact was created. Try again shortly.",
    };
    OpError {
        detail: None,
        code,
        message: message.into(),
        retry_after_ms: None,
    }
}

/// Why a module's read on an Alfonso's head scope was refused.
pub(super) fn read_refusal(code: &'static str) -> OpError {
    let message = match code {
        "artifact_head_scope_required" => "This route's head scope has ended or changed, so it can't read the Fonso's artifacts any more. Reopen the route under the Fonso's current scope; if the Fonso has moved or retired, drop the read.",
        "artifact_scope_agent_not_head" => "This route's scope doesn't belong to a live Fonso, so its artifacts can't be read.",
        _ => "Prefrontal couldn't tell which project this route's scope belongs to, so the artifact wasn't read. Try again shortly.",
    };
    OpError {
        detail: None,
        code,
        message: message.into(),
        retry_after_ms: None,
    }
}

pub(super) fn emit_artifact_lifecycle_from_result(
    state: &CoreState,
    session_id: Option<&str>,
    method: &str,
    result: &Value,
    seal_was_open: bool,
) {
    let Some(session_id) = session_id else {
        return;
    };
    if method == artifacts_v2::OP_CREATE {
        if let Some(artifact_id) = result.get("artifact_id").and_then(Value::as_str) {
            if let Ok(Some(record)) = state.store.artifact(artifact_id) {
                state.manager.emit_artifact_created(session_id, &record);
            }
        }
        return;
    }
    if method == artifacts_v2::OP_SEAL && seal_was_open {
        if let Some(artifact_id) = result.get("artifact_id").and_then(Value::as_str) {
            if let Ok(Some(record)) = state.store.artifact(artifact_id) {
                state.manager.emit_artifact_sealed(session_id, &record);
            }
        }
        return;
    }
    if matches!(
        method,
        "ask.record" | "ask.update_user_ask" | "ask.append_context"
    ) {
        if let Some(artifact_ids) = result.get("artifact_ids").and_then(Value::as_array) {
            for artifact_id in artifact_ids.iter().filter_map(Value::as_str) {
                if let Ok(Some(record)) = state.store.artifact(artifact_id) {
                    state.manager.emit_artifact_created(session_id, &record);
                }
            }
        }
    }
}
