//! Where an agent's live head works: its project's folder, or its private workspace.

use prefrontal_core_store::agent_registry::{AgentRow, ResidenceState};
use prefrontal_core_store::session_scope::SessionScopeRow;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

pub fn project_key(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    scope: &SessionScopeRow,
) -> Option<String> {
    project_location(store, agent, scope).map(|(path, _)| path)
}

/// A private workspace carries the registered project ID instead of resolving
/// that ID from the directory. Registered checkouts still use path resolution.
pub fn project_location(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    scope: &SessionScopeRow,
) -> Option<(String, Option<String>)> {
    let residence = agent.residence.as_ref()?;
    if residence.state != ResidenceState::Live {
        return None;
    }
    // The residence is Live (checked above); the session is read through the
    // shared Live-required extractor so the rule cannot drift.
    let (harness, session) = crate::agent_registry_ops::live_residence_owner(agent)?;
    if scope.bound_session.as_deref() != Some(format!("{harness}:{session}").as_str()) {
        return None;
    }
    let address: Value = serde_json::from_str(&residence.address_json).ok()?;
    let project_id = agent.project_id.as_deref()?;
    if address["project_id"]
        .as_str()
        .is_some_and(|id| id != project_id)
    {
        return None;
    }
    if let Some(workspace) = crate::head_workspace::for_rootless_fonso(store, agent)
        .inspect_err(|error| tracing::warn!(%error, agent_id = %agent.agent_id, "could not open private head workspace"))
        .ok()?
    {
        return Some((workspace.path, Some(workspace.project_id)));
    }
    let (id, _, roots, working_root) = store.agent_project_information(&agent.agent_id).ok()??;
    if id != project_id {
        return None;
    }
    crate::project_information::working_or_single_root(&roots, working_root.as_deref())
        .map(|path| (path.to_owned(), None))
}
