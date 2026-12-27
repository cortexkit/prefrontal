//! A Fonso of a project without folders works in a private folder of this module. A move
//! doesn't carry the files in it, and nothing deletes them here, also not when the Fonso
//! is retired: they are the person's.

use std::path::PathBuf;

use prefrontal_core_store::user_notice::own::{FonsoFilesKept, FonsoFilesStayed, OwnNotice, Thing};
use prefrontal_core_store::AlfonsoCoreStore;

/// The Fonso's private folder on this computer, if any file is in it.
fn find(store: &AlfonsoCoreStore, agent: &str) -> Option<PathBuf> {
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
pub(super) fn tell_moved(store: &AlfonsoCoreStore, agent: &str, cut: &str, now: i64) {
    tell(store, agent, cut, now, |fonso, folder| {
        Box::new(FonsoFilesStayed { fonso, folder })
    });
}

/// Called when the retired Fonso's work here has ended.
pub(crate) fn tell_retired(store: &AlfonsoCoreStore, agent: &str, now: i64) {
    tell(store, agent, agent, now, |fonso, folder| {
        Box::new(FonsoFilesKept { fonso, folder })
    });
}

fn tell(
    store: &AlfonsoCoreStore,
    agent: &str,
    id: &str,
    now: i64,
    notice: fn(Thing, String) -> Box<dyn OwnNotice>,
) {
    let Some(folder) = find(store, agent) else {
        return;
    };
    let name = match store.get_agent_row(agent) {
        Ok(Some(row)) => row.name,
        _ => "A Fonso".to_owned(),
    };
    let notice = notice(Thing::new(agent, &name), folder.display().to_string());
    if let Err(error) = store.send_left_files_notice(notice.as_ref(), id, now) {
        tracing::warn!(%error, %agent, "the person wasn't told about the files that a Fonso left here");
    }
}
