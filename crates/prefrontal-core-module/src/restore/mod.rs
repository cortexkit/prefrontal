//! Restore writes, renames and removes nothing outside the installed data folder,
//! its exact `.restore-<run>` sibling, and the private undo folder. It only reads
//! the handoff. The caller keeps the module stopped throughout place and undo.

pub mod command;
mod files;
mod place;
mod quick_sessions;
#[cfg(test)]
mod tests;

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashSet},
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
use serde_json::{json, Value};

#[cfg(test)]
use place::{place, undo};
pub use prefrontal_core_store::restored::Restored;
pub use restore_check::{BackupCounts, Fonso};

#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    InUse,
    UpdateRequired,
    FolderUnreadable,
    NoDestination,
    NoRoom,
    PlanChanged,
    CutOff,
    RunUnknown,
    FonsoNotMadeHere(Vec<Fonso>),
}

impl Refusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InUse => codes::IN_USE,
            Self::UpdateRequired => codes::UPDATE_REQUIRED,
            Self::FolderUnreadable => codes::FOLDER_UNREADABLE,
            Self::NoDestination => codes::NO_DESTINATION,
            Self::NoRoom => codes::NO_ROOM,
            Self::PlanChanged => codes::PLAN_CHANGED,
            Self::CutOff => causes::restore::RESTORE_CUT_OFF.code,
            Self::RunUnknown => codes::RUN_UNKNOWN,
            Self::FonsoNotMadeHere(_) => causes::restore::FONSO_NOT_MADE_HERE.code,
        }
    }
}

pub fn fonso_names(fonsos: &[Fonso]) -> impl Iterator<Item = &str> {
    fonsos.iter().map(|fonso| fonso.name.as_str())
}

pub fn fonso_refusal_values(fonsos: &[Fonso]) -> BTreeMap<String, Value> {
    BTreeMap::from([
        (
            "ids".into(),
            json!(fonsos.iter().map(|f| &f.id).collect::<Vec<_>>()),
        ),
        (
            "names".into(),
            json!(fonsos.iter().map(|f| &f.name).collect::<Vec<_>>()),
        ),
    ])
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
pub fn sentence_for(refusal: &Refusal) -> Cow<'static, str> {
    let sentence = match refusal {
        Refusal::InUse => "This part of CortexKit is still running, so nothing was changed.",
        Refusal::UpdateRequired => "The backup was made by a newer version of CortexKit. Update CortexKit on this computer, then try again. Nothing was changed.",
        Refusal::FolderUnreadable => "The backup is incomplete or damaged, so nothing was changed.",
        Refusal::NoDestination => "The data folder on this computer can't be used, so nothing was changed.",
        Refusal::NoRoom => "There isn't enough free space on this computer. Free some space, then try again. Nothing was changed.",
        Refusal::PlanChanged => "Something on this computer has changed since you confirmed what would be deleted, so nothing was changed. Look at the plan again.",
        Refusal::CutOff => "The restore was cut off while it put the new data in place. Undo it, then start it again.",
        Refusal::RunUnknown => "This restore isn't under way, so nothing was changed.",
        Refusal::FonsoNotMadeHere(fonsos) => {
            return causes::restore::fonso_not_made_here(fonso_names(fonsos)).1.into()
        }
    };
    sentence.into()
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
    PlacedWithoutReceipts(T),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Undone {
    Nothing,
    Undone,
    UndoneWithoutReceipts,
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

#[derive(Debug, PartialEq)]
pub struct Check {
    pub here_now: HereNow,
    pub comes_back: BackupCounts,
    pub needs_bytes: u64,
    pub nothing: bool,
}

#[derive(Debug, PartialEq)]
pub enum HereNow {
    Fonsos(Vec<Fonso>),
    WithQuickSessions(Vec<Fonso>, Box<HereRow>),
    Unreadable,
}

impl HereNow {
    pub fn from_fonsos_and_sessions(fonsos: Vec<Fonso>, sessions: Vec<(String, String)>) -> Self {
        if sessions.is_empty() {
            return Self::Fonsos(fonsos);
        }
        let (ids, names) = sessions.into_iter().unzip();
        match HereRow::from_all(What::QUICK_SESSIONS, ids, Some(names)) {
            Ok(row) => Self::WithQuickSessions(fonsos, Box::new(row)),
            Err(_) => Self::Unreadable,
        }
    }

    pub fn rows(&self) -> Vec<HereRow> {
        if matches!(self, Self::Unreadable) {
            return vec![HereRow::unreadable_store()];
        }
        let mut rows = Vec::new();
        let fonsos = self.fonsos();
        if !fonsos.is_empty() {
            let (ids, names) = fonsos
                .iter()
                .map(|f| (f.id.clone(), f.name.clone()))
                .unzip();
            let Ok(row) = HereRow::from_all(What::FONSOS, ids, Some(names)) else {
                return vec![HereRow::unreadable_store()];
            };
            rows.push(row);
        }
        rows.extend(self.quick_session_losses().cloned());
        rows
    }

    fn fonsos(&self) -> &[Fonso] {
        match self {
            Self::Fonsos(fonsos) | Self::WithQuickSessions(fonsos, _) => fonsos,
            Self::Unreadable => &[],
        }
    }

    fn quick_session_losses(&self) -> Option<&HereRow> {
        match self {
            Self::WithQuickSessions(_, row) => Some(row),
            _ => None,
        }
    }
}

pub fn here(data: &Path) -> HereNow {
    here_and_store(data).0
}

pub fn here_since(data: &Path, since_ms: u64) -> Result<HereNow, Refusal> {
    let path = match store_here(data) {
        Ok(Some(path)) => path,
        Ok(None) => return Ok(HereNow::Fonsos(Vec::new())),
        Err(()) => return Ok(HereNow::Unreadable),
    };
    match restore_check::destination_since(&path, since_ms) {
        Ok((fonsos, sessions)) => {
            plan_here_rows(fonsos, sessions).map_err(Refusal::FonsoNotMadeHere)
        }
        Err(_) => Ok(HereNow::Unreadable),
    }
}

pub fn plan_here_rows(
    fonsos: restore_check::DestinationFonsos,
    sessions: restore_check::QuickSessionNames,
) -> Result<HereNow, Vec<Fonso>> {
    let (arrived, others): (Vec<_>, Vec<_>) = fonsos
        .local
        .into_iter()
        .partition(|f| fonsos.arrived.contains(&f.id));
    if !arrived.is_empty() {
        return Err(arrived);
    }
    Ok(HereNow::from_fonsos_and_sessions(others, sessions))
}

fn here_and_store(data: &Path) -> (HereNow, Option<PathBuf>) {
    match store_here(data) {
        Ok(Some(path)) => match restore_check::here(&path) {
            Ok(rows) => (HereNow::Fonsos(rows), Some(path)),
            Err(_) => (HereNow::Unreadable, None),
        },
        Ok(None) => (HereNow::Fonsos(Vec::new()), None),
        Err(()) => (HereNow::Unreadable, None),
    }
}

#[cfg(test)]
fn check(handoff: &Path, entries: &[FolderEntry], data: &Path) -> Result<Check, Refusal> {
    check_with_budget(handoff, entries, data, true, true, "")
}

fn check_with_budget(
    handoff: &Path,
    entries: &[FolderEntry],
    data: &Path,
    budget_copy: bool,
    this_computer: bool,
    old_machine_id: &str,
) -> Result<Check, Refusal> {
    let data = files::canonical_destination(data).map_err(|_| Refusal::NoDestination)?;
    let entries = files::Inventory::read(handoff, entries)?;
    if let Some(archive) = entries.archive() {
        check_archive(archive)?;
    }
    let (comes_back, local_ids) = entries
        .store()
        .map(backup_info)
        .transpose()?
        .unwrap_or_default();
    let (here_now, here_store) = if entries.is_empty() {
        (HereNow::Fonsos(Vec::new()), None)
    } else if budget_copy && entries.store().is_some() {
        destination(&data, &local_ids, this_computer, old_machine_id)?
    } else {
        let (mut rows, store) = here_and_store(&data);
        if let HereNow::Fonsos(fonsos) = &mut rows {
            fonsos.retain(|fon| !local_ids.contains(&fon.id));
        }
        (rows, store)
    };
    let here_now = if this_computer && budget_copy {
        quick_sessions::with_losses(here_now, here_store.as_deref(), entries.store())?
    } else {
        here_now
    };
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

fn destination(
    data: &Path,
    local_ids: &HashSet<String>,
    this_computer: bool,
    old_machine_id: &str,
) -> Result<(HereNow, Option<PathBuf>), Refusal> {
    let (here, path) = match store_here(data) {
        Ok(Some(path)) => match restore_check::destination_fonsos(&path) {
            Ok(here) => (here, path),
            Err(_) => return Ok((HereNow::Unreadable, None)),
        },
        Ok(None) => return Ok((HereNow::Fonsos(Vec::new()), None)),
        Err(()) => return Ok((HereNow::Unreadable, None)),
    };
    let repeats_restore =
        !old_machine_id.is_empty() && here.restored_from.as_deref() == Some(old_machine_id);
    let mut protected = Vec::new();
    let mut deleted = Vec::new();
    for fonso in here.local {
        let in_backup = local_ids.contains(&fonso.id);
        let arrived = here.arrived.contains(&fonso.id);
        let would_overwrite = if this_computer {
            arrived && !in_backup
        } else {
            arrived || (in_backup && !repeats_restore)
        };
        if would_overwrite {
            protected.push(fonso);
        } else if !in_backup {
            deleted.push(fonso);
        }
    }
    if protected.is_empty() {
        Ok((HereNow::Fonsos(deleted), Some(path)))
    } else {
        Err(Refusal::FonsoNotMadeHere(protected))
    }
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
    if files::regular_exists(&store).map_err(bad)? {
        return Ok(Some(store));
    }
    // A log that still holds data belongs to a database that has gone, for example when the
    // power failed while the files were being removed. So this computer may hold Fonsos that
    // can't be read, and the person has to be asked before they are replaced.
    for leaf in ["store.db-wal", "store.db-journal"] {
        if std::fs::metadata(data.join(leaf)).is_ok_and(|log| log.len() > 0) {
            return Err(());
        }
    }
    Ok(None)
}

fn backup_info(path: &Path) -> Result<(BackupCounts, HashSet<String>), Refusal> {
    match restore_check::backup(path).map_err(|_| Refusal::FolderUnreadable)? {
        restore_check::BackupStore::Readable { counts, local_ids } => Ok((counts, local_ids)),
        restore_check::BackupStore::Newer => Err(Refusal::UpdateRequired),
    }
}

fn check_archive(path: &Path) -> Result<(), Refusal> {
    if restore_check::archive_is_newer(path).map_err(|_| Refusal::FolderUnreadable)? {
        return Err(Refusal::UpdateRequired);
    }
    Ok(())
}
