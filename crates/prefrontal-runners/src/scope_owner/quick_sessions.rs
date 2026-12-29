use super::*;
use prefrontal_core_store::quick_sessions::{LiveScope, StoredSession};

/// Publish a quick chat as a head scope that names no agent. The runner that
/// hosts it reads the plan's providers and runs its tool calls under this
/// scope, so it's a carrier, and the tools reach what they reach for a worker.
/// The scope names the chat's folder itself, because a runner starts no chat
/// without one and no other row knows it. Deleting a chat retires its scope
/// reference permanently.
pub fn quick_session_scope(row: &StoredSession) -> ScopeRecord {
    scope_record(
        &row.scope,
        row.scope_epoch,
        row.project_id.clone(),
        row.restore_folder.is_none().then(|| row.folder.clone()),
        &row.runner,
    )
}

fn scope_record(
    scope: &str,
    epoch: u64,
    project: Option<String>,
    workdir: Option<String>,
    runner: &str,
) -> ScopeRecord {
    ScopeRecord::new(scope, epoch, ScopeKind::Head)
        .with_project_id(project)
        .with_workdir(workdir)
        .with_carriers(scope_carriers_with_runner(
            SessionScopeKind::Worker,
            ScopeHarness::Broca,
            &own_module_id(),
            Some(runner),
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
        set.extend(rows.into_iter().map(
            |LiveScope {
                 scope,
                 scope_epoch,
                 project_id,
                 folder,
                 runner,
             }| {
                scope_record(&scope, scope_epoch, project_id, Some(folder), &runner)
            },
        ));
        let held = owner
            .store
            .folder_change_quick_scopes()
            .map_err(|error| error.to_string())?;
        set.extend(held.into_iter().map(|row| {
            scope_record(
                &row.scope,
                row.scope_epoch,
                row.project_id,
                None,
                &row.runner,
            )
        }));
    }
    Ok(())
}
