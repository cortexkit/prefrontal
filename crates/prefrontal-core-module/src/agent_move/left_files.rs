//! A Fonso of a project without folders works in a private folder of this module. A move
//! doesn't carry the files in it, and nothing deletes them here.

use std::path::PathBuf;

use prefrontal_core_store::user_notice::own::Thing;
use prefrontal_core_store::AlfonsoCoreStore;

/// The Fonso's private folder on this computer, if any file is in it.
pub(super) fn find(store: &AlfonsoCoreStore, agent: &str) -> Option<PathBuf> {
    let folder = store
        .module_data_dir()
        .ok()??
        .join("agents")
        .join(agent)
        .join("workspace");
    std::fs::read_dir(&folder)
        .is_ok_and(|mut entries| entries.next().is_some())
        .then_some(folder)
}

/// Called once the Fonso is gone. The move itself is over, so a failure is only logged.
pub(super) fn tell(store: &AlfonsoCoreStore, agent: &str, cut: &str, now: i64) {
    let Some(folder) = find(store, agent) else {
        return;
    };
    let name = match store.get_agent_row(agent) {
        Ok(Some(row)) => row.name,
        _ => "A Fonso".to_owned(),
    };
    let told = store.send_left_files_notice(Thing::new(agent, &name), &folder, cut, now);
    if let Err(error) = told {
        tracing::warn!(%error, %cut, "the person wasn't told about the files that a moved Fonso left here");
    }
}
