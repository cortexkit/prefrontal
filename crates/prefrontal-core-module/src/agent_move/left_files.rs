//! Notices about a Fonso's files in its private workspace. Moving or retiring the Fonso
//! never deletes the source workspace.

use std::path::PathBuf;

use prefrontal_core_store::agent_move::{FileOmissions, MoveFileJournal};
use prefrontal_core_store::user_notice::own::{
    FonsoFilesKept, FonsoFilesNotCarried, FonsoFilesStayed, OwnNotice, Thing,
};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};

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
pub(super) fn tell_moved(
    store: &AlfonsoCoreStore,
    agent: &str,
    cut: &str,
    now: i64,
    legacy: Option<bool>,
) {
    if let Err(error) = send_source(store, agent, cut, now, legacy) {
        tracing::warn!(%error, %agent, "the move's private file notice will retry");
    }
}

fn send_source(
    store: &AlfonsoCoreStore,
    agent: &str,
    cut: &str,
    now: i64,
    legacy: Option<bool>,
) -> Result<(), CoreStoreError> {
    let journal = store.move_file_journal(cut)?;
    let (archived, omissions) = match journal {
        Some(MoveFileJournal::Source {
            archived: Some(archived),
            omissions,
        }) => (archived, omissions),
        None if legacy.is_some() => (legacy.unwrap_or_default(), None),
        _ => return Ok(()),
    };
    if !omissions.as_ref().is_some_and(|files| files.count == 0) {
        let folder = if omissions.is_some() {
            // A file can disappear during export; the notice still names the source folder.
            store
                .module_data_dir()?
                .map(|data| data.join("agents").join(agent).join("workspace"))
        } else {
            find(store, agent)
        };
        if let Some(folder) = folder {
            let fonso = who(store, agent);
            let folder = folder.display().to_string();
            let notice: Box<dyn OwnNotice> = if archived || omissions.is_some() {
                Box::new(FonsoFilesNotCarried {
                    fonso,
                    folder: Some(folder),
                    archive: archived,
                    omissions,
                })
            } else {
                Box::new(FonsoFilesStayed { fonso, folder })
            };
            store.send_left_files_notice(notice.as_ref(), cut, now)?;
        }
    }
    store.delete_move_file_journal(cut)
}

pub(super) fn tell_arrived(
    store: &AlfonsoCoreStore,
    agent: &str,
    cut: &str,
    now: i64,
    omissions: FileOmissions,
) -> Result<(), CoreStoreError> {
    if omissions.count > 0 {
        store.send_left_files_notice(
            &FonsoFilesNotCarried {
                fonso: who(store, agent),
                folder: None,
                archive: false,
                omissions: Some(omissions),
            },
            &format!("arrival:{cut}"),
            now,
        )?;
    }
    store.delete_move_file_journal(cut)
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
    let notice = notice(who(store, agent), folder.display().to_string());
    if let Err(error) = store.send_left_files_notice(notice.as_ref(), id, now) {
        tracing::warn!(%error, %agent, "the person wasn't told about the files that a Fonso left here");
    }
}

fn who(store: &AlfonsoCoreStore, agent: &str) -> Thing {
    let name = match store.get_agent_row(agent) {
        Ok(Some(row)) => row.name,
        _ => "A Fonso".to_owned(),
    };
    Thing::new(agent, &name)
}
