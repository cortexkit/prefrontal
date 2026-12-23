use super::*;
use prefrontal_core_store::quick_sessions::StoredSession;

/// Publish quick chats as head scopes without linking them to a registered
/// agent or granting other modules the right to bind to the scope. Deleting a
/// chat retires its scope reference permanently.
pub fn quick_session_scope(row: &StoredSession) -> ScopeRecord {
    ScopeRecord::new(&row.scope, 1, ScopeKind::Head)
        .with_project_id(Some(row.project_id.clone()))
        .with_workdir(Some(row.folder.clone()))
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
        set.extend(rows.iter().map(quick_session_scope));
    }
    Ok(())
}
