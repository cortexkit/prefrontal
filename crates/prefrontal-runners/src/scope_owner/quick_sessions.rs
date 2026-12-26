use super::*;
use prefrontal_core_store::quick_sessions::{LiveScope, StoredSession};

/// A quick chat keeps one scope from its start to its deletion, so its epoch never rises.
pub(super) const SCOPE_EPOCH: u64 = 1;

/// Publish a quick chat as a head scope that names no agent. The runner that
/// hosts it reads the plan's providers and runs its tool calls under this
/// scope, so it's a carrier, and the tools reach what they reach for a worker.
/// The scope names the chat's folder itself, because a runner starts no chat
/// without one and no other row knows it. Deleting a chat retires its scope
/// reference permanently.
pub fn quick_session_scope(row: &StoredSession) -> ScopeRecord {
    scope_record(LiveScope {
        scope: row.scope.clone(),
        project_id: row.project_id.clone(),
        folder: row.folder.clone(),
        runner: row.runner.clone(),
    })
}

fn scope_record(row: LiveScope) -> ScopeRecord {
    ScopeRecord::new(&row.scope, SCOPE_EPOCH, ScopeKind::Head)
        .with_project_id(row.project_id)
        .with_workdir(Some(row.folder))
        .with_carriers(scope_carriers_with_runner(
            SessionScopeKind::Worker,
            ScopeHarness::Broca,
            &own_module_id(),
            Some(&row.runner),
        ))
}

pub(super) fn add_records<P: ScopeSyncPort>(
    owner: &ScopeOwner<P>,
    set: &mut Vec<ScopeRecord>,
) -> Result<(), String> {
    if owner.scope_workdir_supported {
        let rows = owner
            .store
            .live_quick_session_scopes()
            .map_err(|error| error.to_string())?;
        set.extend(rows.into_iter().map(scope_record));
    }
    Ok(())
}
