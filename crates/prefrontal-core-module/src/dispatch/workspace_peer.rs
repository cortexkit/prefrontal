//! Routes a workspace head's peer calls to the peer-message handlers, after
//! checking its live seat.

use super::*;
use crate::management_request::store::{call, StoreContext};
use crate::operations::Op;

pub(crate) async fn dispatch_workspace_peer(
    state: &crate::CoreState,
    route: &crate::RouteContext,
    op: Op,
    params: &Value,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Option<Result<Value, OpError>> {
    use prefrontal_core_store::agent_registry::AgentRole;
    use subc_protocol::scope::ScopeKind;

    if !matches!(
        op,
        Op::PeerEnqueueMessage
            | Op::PeerListPeers
            | Op::PeerListInbox
            | Op::PeerCountInbox
            | Op::PeerGetInboxMessage
            | Op::PeerMarkRead
            | Op::PeerDiscardMessage
    ) {
        return None;
    }
    let stamp = route
        .scope
        .as_ref()
        .filter(|stamp| stamp.kind == ScopeKind::Head)?;
    let agent_id = stamp.attributes.agent_id.as_deref()?;
    if !prefrontal_base::scope_owner::same_principal(
        &stamp.owner,
        &prefrontal_base::scope_owner::reserved(prefrontal_core::MODULE_ID),
    ) {
        return None;
    }
    let agent = match state.store.get_agent_row(agent_id) {
        Ok(Some(agent)) if agent.role == AgentRole::WorkspaceHead => agent,
        Ok(_) => return None,
        Err(error) => return Some(Err(store_err(error.to_string()))),
    };
    let result = async {
        let scope = state
            .store
            .session_scope_for_ref(&stamp.scope_ref)
            .map_err(|error| store_err(error.to_string()))?;
        let residence = crate::agent_registry_ops::live_residence_owner(&agent);
        let bound_session = format!("{}:{}", route.harness, route.session);
        let verified_seat = agent.terminal.is_none()
            && agent.project_id.is_none()
            && residence.as_ref().is_some_and(|(harness, session)| {
                *harness == route.harness && *session == route.session
            })
            && scope.is_some_and(|scope| {
                scope.kind == prefrontal_core_store::session_scope::SessionScopeKind::Head
                    && scope.scope_epoch == stamp.scope_epoch
                    && scope.agent_id.as_deref() == Some(agent_id)
                    && scope.bound_session.as_deref() == Some(bound_session.as_str())
            });
        let workspace = agent
            .workspace_id
            .as_deref()
            .filter(|id| !id.is_empty() && verified_seat)
            .ok_or_else(peer_messages::workspace_peer_not_admitted)?;
        let roster = if op == Op::PeerListPeers {
            let scope = crate::agent_registry_ops::PeerListScope::parse(params)
                .map_err(|error| invalid(error.message))?;
            let projects = state.projects_consumer.load();
            Some(
                crate::agent_registry_ops::peer_list_roster_for_workspace(
                    &state.store,
                    projects.as_ref(),
                    workspace,
                    scope,
                )
                .await
                .map(|mut roster| {
                    roster.record_session_activity(|session| {
                        state.manager.session_activity_reading(session)
                    });
                    roster
                }),
            )
        } else {
            None
        };
        let value = call(
            op,
            params.clone(),
            &state.store,
            StoreContext {
                workspace_roster: roster.as_ref(),
                workspace_peer: Some(peer_messages::WorkspacePeer {
                    agent_id,
                    harness: &route.harness,
                    session: &route.session,
                }),
                verified,
                ..StoreContext::default()
            },
        )?;
        state
            .manager
            .recheck_queued_notices_after_mutation(op.row().name, Some(agent_id))
            .await;
        Ok(value)
    }
    .await;
    Some(result)
}
