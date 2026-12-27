//! Restore writes, renames and removes nothing outside the installed data folder,
//! its exact `.restore-<run>` sibling, and the private undo folder. It only reads
//! the handoff. The caller keeps the module stopped throughout place and undo.

pub mod command;
mod files;
mod place;
#[cfg(test)]
mod tests;

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use cortexkit_restore::{
    answer::{codes, HereNow as HereRow},
    folder::FolderEntry,
    What,
};
use prefrontal_core::causes;
use prefrontal_core_store::{
    open_obstacle::OpenObstacle, restore_check, AlfonsoCoreStore, CoreStoreError,
};

#[cfg(test)]
use place::{place, undo};
pub use prefrontal_core_store::restored::Restored;
pub use restore_check::{BackupCounts, Fonso};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    InUse,
    UpdateRequired,
    FolderUnreadable,
    NoDestination,
    NoRoom,
    PlanChanged,
    CutOff,
    RunUnknown,
}

impl Refusal {
    pub fn code(self) -> &'static str {
        match self {
            Self::InUse => codes::IN_USE,
            Self::UpdateRequired => codes::UPDATE_REQUIRED,
            Self::FolderUnreadable => codes::FOLDER_UNREADABLE,
            Self::NoDestination => codes::NO_DESTINATION,
            Self::NoRoom => codes::NO_ROOM,
            Self::PlanChanged => codes::PLAN_CHANGED,
            Self::CutOff => causes::restore::RESTORE_CUT_OFF.code,
            Self::RunUnknown => codes::RUN_UNKNOWN,
        }
    }
}

fn staged_error(error: CoreStoreError) -> Refusal {
    tracing::warn!(%error, "restore could not use the staged store");
    if error.open_obstacle() == Some(OpenObstacle::DiskFull) {
        Refusal::NoRoom
    } else {
        Refusal::FolderUnreadable
    }
}

/// English, for the terminal and the log. The apps word the code themselves.
pub fn sentence_for(refusal: Refusal) -> &'static str {
    match refusal {
        Refusal::InUse => "This part of CortexKit is still running, so nothing was changed.",
        Refusal::UpdateRequired => "The backup was made by a newer version of CortexKit. Update CortexKit on this computer, then try again. Nothing was changed.",
        Refusal::FolderUnreadable => "The backup is incomplete or damaged, so nothing was changed.",
        Refusal::NoDestination => "The data folder on this computer can't be used, so nothing was changed.",
        Refusal::NoRoom => "There isn't enough free space on this computer. Free some space, then try again. Nothing was changed.",
        Refusal::PlanChanged => "Something on this computer has changed since you confirmed what would be deleted, so nothing was changed. Look at the plan again.",
        Refusal::CutOff => "The restore was cut off while it put the new data in place. Undo it, then start it again.",
        Refusal::RunUnknown => "This restore isn't under way, so nothing was changed.",
    }
}

pub struct Place<'a> {
    pub handoff: &'a Path,
    pub entries: &'a [FolderEntry],
    pub data: &'a Path,
    pub undo: &'a Path,
    pub run: &'a str,
    pub document_sha256: Option<&'a str>,
    pub old_name: &'a str,
    pub old_machine_id: &'a str,
    pub copied_at_ms: i64,
    pub this_computer: bool,
    pub gone_fonsos: &'a [String],
    pub checked_fonsos: Option<&'a [Fonso]>,
    pub allow_unreadable_here: bool,
    pub now: i64,
}

/// End interrupted work in the staged store without starting or sending anything.
/// The callback receives the cumulative number of finished steps of the pass.
pub trait PutToRest {
    type Counts;

    fn put_to_rest(
        &self,
        store: &AlfonsoCoreStore,
        restored: &Restored<'_>,
        progress: &mut dyn FnMut(u64),
    ) -> Result<Self::Counts, Refusal>;
}

#[derive(Debug, PartialEq, Eq)]
pub enum Placed<T> {
    Nothing,
    Placed(Option<T>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Undone {
    Nothing,
    Undone,
}

#[derive(Clone, Default)]
pub struct Progress {
    bytes: Arc<AtomicU64>,
    sqlite: restore_check::SqliteProgress,
    rest: Arc<AtomicU64>,
    synced: Arc<AtomicU64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProgressCounts {
    /// Bytes materialized, including bytes in successful clones.
    pub bytes: u64,
    pub sqlite_steps: u64,
    pub rest_steps: u64,
    pub files_synced: u64,
}

impl Progress {
    pub fn counts(&self) -> ProgressCounts {
        ProgressCounts {
            bytes: self.bytes.load(Ordering::Relaxed),
            sqlite_steps: self.sqlite.load(Ordering::Relaxed),
            rest_steps: self.rest.load(Ordering::Relaxed),
            files_synced: self.synced.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Check {
    pub here_now: HereNow,
    pub comes_back: BackupCounts,
    pub needs_bytes: u64,
    pub nothing: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum HereNow {
    Fonsos(Vec<Fonso>),
    Unreadable,
}

impl HereNow {
    pub fn rows(&self) -> Vec<HereRow> {
        match self {
            Self::Fonsos(fonsos) if fonsos.is_empty() => Vec::new(),
            Self::Fonsos(fonsos) => {
                let (ids, names) = fonsos
                    .iter()
                    .map(|f| (f.id.clone(), f.name.clone()))
                    .unzip();
                let row = HereRow::from_all(What::FONSOS, ids, Some(names))
                    .unwrap_or_else(|_| HereRow::unreadable_store());
                vec![row]
            }
            Self::Unreadable => vec![HereRow::unreadable_store()],
        }
    }
}

pub fn here(data: &Path) -> HereNow {
    match store_here(data) {
        Ok(Some(path)) => restore_check::here(&path).map_or(HereNow::Unreadable, HereNow::Fonsos),
        Ok(None) => HereNow::Fonsos(Vec::new()),
        Err(()) => HereNow::Unreadable,
    }
}

pub fn check(handoff: &Path, entries: &[FolderEntry], data: &Path) -> Result<Check, Refusal> {
    check_with_budget(handoff, entries, data, true)
}

fn check_with_budget(
    handoff: &Path,
    entries: &[FolderEntry],
    data: &Path,
    budget_copy: bool,
) -> Result<Check, Refusal> {
    let data = files::canonical_destination(data).map_err(|_| Refusal::NoDestination)?;
    let mut here_now = here(&data);
    let entries = files::Inventory::read(handoff, entries)?;
    if let Some(archive) = entries.archive() {
        check_archive(archive)?;
    }
    let (comes_back, living_ids) = entries
        .store()
        .map(backup_info)
        .transpose()?
        .unwrap_or_default();
    if entries.is_empty() {
        here_now = HereNow::Fonsos(Vec::new());
    } else if let HereNow::Fonsos(fonsos) = &mut here_now {
        fonsos.retain(|fon| !living_ids.contains(&fon.id));
    }
    Ok(Check {
        here_now,
        comes_back,
        needs_bytes: if budget_copy {
            entries.needs_bytes(data.parent().ok_or(Refusal::NoDestination)?)
        } else {
            0
        },
        nothing: entries.is_empty(),
    })
}

fn store_here(data: &Path) -> Result<Option<PathBuf>, ()> {
    let bad = |_| ();
    if !files::directory_exists(data).map_err(bad)? {
        return Ok(None);
    }
    let store = data.join("store.db");
    for leaf in ["store.db-wal", "store.db-shm", "store.db-journal"] {
        files::regular_exists(&data.join(leaf)).map_err(bad)?;
    }
    Ok(files::regular_exists(&store).map_err(bad)?.then_some(store))
}

fn backup_info(path: &Path) -> Result<(BackupCounts, HashSet<String>), Refusal> {
    match restore_check::backup(path).map_err(|_| Refusal::FolderUnreadable)? {
        restore_check::BackupStore::Readable { counts, living_ids } => Ok((counts, living_ids)),
        restore_check::BackupStore::Newer => Err(Refusal::UpdateRequired),
    }
}

fn check_archive(path: &Path) -> Result<(), Refusal> {
    if restore_check::archive_is_newer(path).map_err(|_| Refusal::FolderUnreadable)? {
        return Err(Refusal::UpdateRequired);
    }
    Ok(())
}
