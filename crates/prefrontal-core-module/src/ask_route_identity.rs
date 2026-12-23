use crate::{CoreState, RouteContext};
use prefrontal_core_store::{agent_registry::AgentRole, FilingHead};
use serde_json::{json, Value};

pub(super) async fn stamp_plain_ask_head(
    params: &mut Value,
    route: Option<&RouteContext>,
    state: &CoreState,
) -> FilingHead {
    let Some(object) = params.as_object_mut() else {
        return FilingHead::Inherited;
    };
    object.remove("__ask_head_agent_id");
    object.remove("__ask_routing_head_id");
    let Some(route) = route else {
        return FilingHead::Inherited;
    };
    let Some(scope) = route.scope.as_ref() else {
        use prefrontal_core_store::agent_registry::ResidenceHarness;
        let harness = match route.harness.as_str() {
            "opencode" => ResidenceHarness::OpenCode,
            "pi" => ResidenceHarness::Pi,
            "broca" => ResidenceHarness::Broca,
            _ => return FilingHead::Inherited,
        };
        if !route.session.is_empty() {
            // Legacy hosts bind their own session without a scope. Core's
            // live residence lookup is authoritative; params cannot select it.
            let own_session =
                object.get("askerSessionID").and_then(Value::as_str) == Some(&route.session);
            match state
                .store
                .unambiguous_agent_for_host_session(harness, &route.session)
            {
                Ok(Some(agent)) => {
                    let filing = match verified_filing_head(state, &agent) {
                        FilingHead::Trusted(_) if !own_session => FilingHead::Unavailable,
                        filing => filing,
                    };
                    if own_session {
                        object.insert("__ask_routing_head_id".into(), json!(agent));
                    }
                    object.insert("__ask_head_agent_id".into(), json!(agent));
                    return filing;
                }
                Err(_) => return FilingHead::Unavailable,
                _ => {}
            }
        }
        return FilingHead::Inherited;
    };
    let head_scope = matches!(scope.kind, subc_protocol::scope::ScopeKind::Head);
    // A head route that cannot be verified must not inherit a looser policy.
    let mut filing = if head_scope {
        FilingHead::Unavailable
    } else {
        FilingHead::Inherited
    };
    let Ok(Some(row)) = state.store.session_scope_for_ref(&scope.scope_ref) else {
        return filing;
    };
    let asking_session = object.get("askerSessionID").and_then(Value::as_str);
    // Only the asker's registered scope may name its head. A body naming a
    // different session cannot borrow placement from this route's stamp.
    if asking_session.is_some() && row.native_session() == asking_session {
        if let Some(head) = state.manager.plain_ask_head_agent(scope).await {
            if head_scope {
                object.insert("__ask_routing_head_id".into(), json!(head));
                let session = prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(
                    &route.session,
                );
                if row.kind == prefrontal_core_store::session_scope::SessionScopeKind::Head
                    && row.native_session() == Some(session)
                    && row.scope_epoch == scope.scope_epoch
                    && row.agent_id.as_deref() == Some(&head)
                {
                    filing = verified_filing_head(state, &head);
                }
            }
            object.insert("__ask_head_agent_id".into(), json!(head));
        }
    }
    filing
}

fn verified_filing_head(state: &CoreState, id: &str) -> FilingHead {
    match state.store.get_agent_row(id) {
        Ok(Some(row))
            if matches!(
                row.role,
                AgentRole::Head | AgentRole::WorkspaceHead | AgentRole::Hiree
            ) =>
        {
            FilingHead::Trusted(id.to_owned())
        }
        Ok(Some(_)) => FilingHead::Inherited,
        _ => FilingHead::Unavailable,
    }
}

pub(super) async fn stamp_supervisor_ask_actor(
    params: &mut Value,
    route: Option<&RouteContext>,
    state: &CoreState,
) {
    let Some(object) = params.as_object_mut() else {
        return;
    };
    object.remove("__ask_supervisor_actor");
    if let Some(route) = route {
        let session =
            prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(&route.session);
        let mut identity = json!({"askerSessionID":session});
        stamp_plain_ask_head(&mut identity, Some(route), state).await;
        if let Some(actor) = identity.get("__ask_routing_head_id") {
            object.insert("__ask_supervisor_actor".into(), actor.clone());
        }
    }
}

/// Only an attested head route can use an agent id in place of its session.
/// The request body cannot supply this identity.
pub(super) async fn ask_owner_on_route(
    method: &str,
    route: Option<&RouteContext>,
    state: &CoreState,
) -> Option<String> {
    if !matches!(
        method,
        "ask.get"
            | "ask.list"
            | "ask.append_context"
            | "ask.update_user_ask"
            | "ask.resolve_user_ask"
            | "ask.resolve_user_ask_checked"
    ) {
        return None;
    }
    let route = route?;
    let scope = route.scope.as_ref()?;
    if scope.kind != subc_protocol::scope::ScopeKind::Head {
        return None;
    }
    let row = state.store.session_scope_for_ref(&scope.scope_ref).ok()??;
    let session = prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(&route.session);
    if row.kind != prefrontal_core_store::session_scope::SessionScopeKind::Head
        || row.native_session() != Some(session)
    {
        return None;
    }
    state.manager.plain_ask_head_agent(scope).await
}
