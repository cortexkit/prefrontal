use std::{
    collections::{HashMap, HashSet},
    ffi::OsString,
    fs, io,
    path::{Path, PathBuf},
    sync::atomic::Ordering,
};

use cortexkit_cow::rename_for_restore as rename;
use prefrontal_base::private_state::{create_new_private_file, create_private_dir};
use prefrontal_core_store::{production_descriptor, restore_check};

use super::{
    files::{self, destination_error},
    quick_sessions, staged_error, store_here, HereRow, Place, Placed, Progress, PutToRest, Refusal,
    Restored, Undone,
};

#[cfg(test)]
pub(super) fn place<P: PutToRest>(
    input: &Place<'_>,
    pass: &P,
    progress: &Progress,
) -> Result<Placed<P::Counts>, Refusal> {
    place_with(input, pass, progress, true, |_| false)
}

pub(super) fn place_authorized<P: PutToRest>(
    input: &Place<'_>,
    pass: &P,
    progress: &Progress,
    checked_quick_sessions: Option<&HereRow>,
    authorize_exchange: impl FnOnce(&Path) -> Result<(), Refusal>,
) -> Result<Placed<P::Counts>, Refusal> {
    place_and_exchange(
        input,
        pass,
        progress,
        true,
        |_| false,
        checked_quick_sessions,
        authorize_exchange,
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Step {
    Leased,
    StagingCreated,
    Copied,
    Opened,
    Rested,
    Closed,
    Synced,
    OldRenamed,
    OldSynced,
    NothingMarked,
    NothingSynced,
    NewRenamed,
    NewSynced,
}

#[cfg(test)]
pub(super) fn place_with<P: PutToRest>(
    input: &Place<'_>,
    pass: &P,
    progress: &Progress,
    clone: bool,
    cut: impl FnMut(Step) -> bool,
) -> Result<Placed<P::Counts>, Refusal> {
    place_and_exchange(input, pass, progress, clone, cut, None, |_| Ok(()))
}

fn place_and_exchange<P: PutToRest>(
    input: &Place<'_>,
    pass: &P,
    progress: &Progress,
    clone: bool,
    mut cut: impl FnMut(Step) -> bool,
    checked_quick_sessions: Option<&HereRow>,
    authorize_exchange: impl FnOnce(&Path) -> Result<(), Refusal>,
) -> Result<Placed<P::Counts>, Refusal> {
    let paths = Paths::new(input.data, input.undo)?;
    let handoff =
        files::canonical_directory(input.handoff).map_err(|_| Refusal::FolderUnreadable)?;
    let staging = staging_path(&paths.data, input.run)?;
    if !files::disjoint(&handoff, &paths.data)
        || !files::disjoint(&handoff, &paths.undo)
        || !files::disjoint(&handoff, &staging)
        || !files::disjoint(&paths.undo, &staging)
    {
        return Err(Refusal::NoDestination);
    }
    let live_exists = files::directory_exists(&paths.data).map_err(destination_error)?;
    let stale = files::directory_exists(&staging).map_err(destination_error)?;
    if already_placed(&paths.data, &paths.undo, input.run, input.document_sha256)? {
        return Ok(Placed::Placed(None));
    }
    if fs::read_dir(&paths.undo)
        .map_err(destination_error)?
        .next()
        .is_some()
    {
        return Err(Refusal::NoDestination);
    }
    let entries = files::Inventory::read(&handoff, input.entries)?;
    if let Some(backup) = entries.store() {
        let (_, local) = super::backup_info(backup)?;
        super::destination(
            &paths.data,
            &local,
            input.this_computer,
            input.old_machine_id,
        )?;
    }
    // Taking the lease does not change the database. When no data exists there
    // is no writer to exclude, and the lease would create a folder.
    let lease = live_exists.then(|| take_lease(&paths.data)).transpose()?;
    if cut(Step::Leased) {
        return Err(Refusal::CutOff);
    }
    if entries.is_empty() {
        if stale {
            fs::remove_dir_all(&staging).map_err(destination_error)?;
        }
        return Ok(Placed::Nothing);
    }
    let (here_now, here_store) = super::here_and_store(&paths.data);
    let here_now = if input.this_computer {
        quick_sessions::with_losses(here_now, here_store.as_deref(), entries.store())?
    } else {
        here_now
    };
    if matches!(here_now, super::HereNow::Unreadable) != input.allow_unreadable_here {
        return Err(Refusal::PlanChanged);
    }
    quick_sessions::confirm_losses(checked_quick_sessions, &here_now)?;
    let here_store = here_store.filter(|_| !input.allow_unreadable_here);
    if stale {
        fs::remove_dir_all(&staging).map_err(destination_error)?;
    }
    let mut staging = Staging::create(staging).map_err(destination_error)?;
    let result = (|| {
        staging.step(&mut cut, Step::StagingCreated)?;
        entries.materialize(&staging.path, progress, clone)?;
        staging.step(&mut cut, Step::Copied)?;

        let copied = staging.path.join("store.db");
        if entries.store().is_some()
            && restore_check::backup_is_newer(&copied).map_err(|_| Refusal::FolderUnreadable)?
        {
            return Err(Refusal::UpdateRequired);
        }
        if entries.archive().is_some() {
            super::check_archive(&staging.path.join("archive.db"))?;
        }
        let store = restore_check::open_staged(
            copied.to_str().ok_or(Refusal::NoDestination)?,
            &progress.sqlite,
        )
        .map_err(staged_error)?;
        staging.step(&mut cut, Step::Opened)?;
        // Carry chats from the very store checked under the lease. A failed
        // earlier lookup must not make a readable store look absent.
        let (here_now, here_store) = if entries.store().is_some() && !input.allow_unreadable_here {
            let local =
                restore_check::staged_local_ids(&store).map_err(|_| Refusal::FolderUnreadable)?;
            super::destination(
                &paths.data,
                &local,
                input.this_computer,
                input.old_machine_id,
            )?
        } else {
            (here_now, here_store)
        };
        if matches!(here_now, super::HereNow::Unreadable) != input.allow_unreadable_here {
            return Err(Refusal::PlanChanged);
        }
        let mut gone = Vec::new();
        let fonsos = here_now.fonsos();
        if !fonsos.is_empty() {
            let approved: HashSet<_> = input.gone_fonsos.iter().map(String::as_str).collect();
            let checked_names = input.checked_fonsos.map(|checked| {
                checked
                    .iter()
                    .map(|f| (f.id.as_str(), f.name.as_str()))
                    .collect::<HashMap<_, _>>()
            });
            for fonso in fonsos {
                if !approved.contains(fonso.id.as_str())
                    || checked_names.as_ref().is_some_and(|names| {
                        names.get(fonso.id.as_str()) != Some(&fonso.name.as_str())
                    })
                {
                    return Err(Refusal::PlanChanged);
                }
                gone.push(fonso.id.clone());
            }
        }
        let live_database = paths.data.join("store.db");
        let incomplete = store
            .carry_before_place(
                here_store.as_deref().or_else(|| {
                    input
                        .allow_unreadable_here
                        .then_some(live_database.as_path())
                }),
                input.now,
            )
            .map_err(staged_error)?;
        let mut finished = 0;
        let counts = pass.put_to_rest(
            &store,
            &Restored {
                run: input.run,
                document_sha256: input.document_sha256,
                old_name: input.old_name,
                old_machine_id: input.old_machine_id,
                copied_at_ms: input.copied_at_ms,
                this_computer: input.this_computer,
                here: here_store.as_deref(),
                gone_fonsos: &gone,
                now: input.now,
            },
            &mut |steps| {
                if steps > finished {
                    progress.rest.fetch_add(steps - finished, Ordering::Relaxed);
                    finished = steps;
                }
            },
        )?;
        staging.step(&mut cut, Step::Rested)?;
        restore_check::finish_staged(store, &staging.path.join("archive.db"), &progress.sqlite)
            .map_err(staged_error)?;
        for sidecar in [
            "store.db-wal",
            "store.db-shm",
            "archive.db-wal",
            "archive.db-shm",
        ] {
            if files::regular_exists(&staging.path.join(sidecar))
                .map_err(|_| Refusal::FolderUnreadable)?
            {
                return Err(Refusal::FolderUnreadable);
            }
        }
        staging.step(&mut cut, Step::Closed)?;
        files::sync_staging(&staging.path, progress).map_err(destination_error)?;
        staging.step(&mut cut, Step::Synced)?;

        authorize_exchange(&paths.data)?;
        let _lease = lease_for_rename(lease);

        let saved = paths.saved();
        if live_exists {
            rename(&paths.data, &saved).map_err(destination_error)?;
            staging.step(&mut cut, Step::OldRenamed)?;
            files::sync_rename(&paths.data, &saved).map_err(|_| Refusal::CutOff)?;
            staging.step(&mut cut, Step::OldSynced)?;
        } else {
            let marker =
                create_new_private_file(&paths.nothing_here()).map_err(destination_error)?;
            staging.step(&mut cut, Step::NothingMarked)?;
            marker.sync_all().map_err(|_| Refusal::CutOff)?;
            files::sync_dir(&paths.undo).map_err(|_| Refusal::CutOff)?;
            staging.step(&mut cut, Step::NothingSynced)?;
        }
        if let Err(error) = rename(&staging.path, &paths.data) {
            if live_exists {
                rename(&saved, &paths.data)
                    .and_then(|()| files::sync_rename(&saved, &paths.data))
                    .map_err(|_| Refusal::CutOff)?;
            }
            return Err(destination_error(error));
        }
        staging.remove = false;
        staging.step(&mut cut, Step::NewRenamed)?;
        files::sync_rename(&staging.path, &paths.data).map_err(|_| Refusal::CutOff)?;
        staging.step(&mut cut, Step::NewSynced)?;
        Ok(if incomplete {
            Placed::PlacedWithoutReceipts(counts)
        } else {
            Placed::Placed(Some(counts))
        })
    })();
    staging.cleanup().map_err(destination_error)?;
    result
}

pub(super) fn exchange_started(undo: &Path) -> Result<bool, Refusal> {
    Ok(
        files::directory_exists(&undo.join("data")).map_err(destination_error)?
            || files::regular_exists(&undo.join("nothing-here")).map_err(destination_error)?,
    )
}

pub(super) fn already_placed(
    data: &Path,
    undo: &Path,
    run: &str,
    document_sha256: Option<&str>,
) -> Result<bool, Refusal> {
    let matches = store_here(data).ok().flatten().is_some_and(|store| {
        restore_check::has_restored_identity(&store, run, document_sha256).unwrap_or(false)
    });
    if !matches && exchange_started(undo)? {
        return Err(Refusal::CutOff);
    }
    Ok(matches)
}

fn take_lease(data: &Path) -> Result<cortexkit_store::StoreLease, Refusal> {
    let path = data.join("store.db");
    let descriptor = production_descriptor(path.to_str().ok_or(Refusal::NoDestination)?);
    cortexkit_store::acquire_store_lease(&descriptor).map_err(|error| match error {
        cortexkit_store::StoreError::StorageFull(_) => Refusal::NoRoom,
        cortexkit_store::StoreError::Lease(_) => Refusal::InUse,
        _ => Refusal::NoDestination,
    })
}

fn lease_for_rename(
    lease: Option<cortexkit_store::StoreLease>,
) -> Option<cortexkit_store::StoreLease> {
    // Windows may refuse to rename the directory with the lease file open.
    #[cfg(windows)]
    {
        drop(lease);
        None
    }
    #[cfg(not(windows))]
    lease
}

#[cfg(test)]
pub(super) fn undo(data: &Path, undo: &Path) -> Result<Undone, Refusal> {
    undo_with(data, undo, |_| false)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum UndoStep {
    Carried,
    TakenBack,
    TakenBackSynced,
    MarkerRemoved,
}

#[cfg(test)]
pub(super) fn undo_with(
    data: &Path,
    undo: &Path,
    cut: impl FnMut(UndoStep) -> bool,
) -> Result<Undone, Refusal> {
    undo_with_lease(data, undo, false, cut)
}

pub(super) fn undo_with_lease(
    data: &Path,
    undo: &Path,
    by_hand: bool,
    mut cut: impl FnMut(UndoStep) -> bool,
) -> Result<Undone, Refusal> {
    let paths = Paths::new(data, undo)?;
    let saved = paths.saved();
    let marker = paths.nothing_here();
    let taken_back = paths.undo.join("taken-back");
    let had_data = files::directory_exists(&saved).map_err(destination_error)?;
    let had_nothing = files::regular_exists(&marker).map_err(destination_error)?;
    if !had_data && !had_nothing {
        if files::directory_exists(&taken_back).map_err(destination_error)? {
            files::sync_rename(&paths.data, &taken_back).map_err(|_| Refusal::CutOff)?;
        }
        return Ok(Undone::Nothing);
    }
    if had_data && had_nothing {
        return Err(Refusal::NoDestination);
    }
    let mut took_back = files::directory_exists(&taken_back).map_err(destination_error)?;
    let live_exists = files::directory_exists(&paths.data).map_err(destination_error)?;
    if live_exists && took_back {
        return Err(Refusal::NoDestination);
    }
    let lease = (by_hand && live_exists)
        .then(|| take_lease(&paths.data))
        .transpose()?;
    let incomplete = if had_data && (live_exists || took_back) {
        let source = if live_exists {
            &paths.data
        } else {
            &taken_back
        };
        let source = source.join("store.db");
        if !matches!(source.try_exists(), Ok(false)) {
            prefrontal_core_store::restored::accepted_before::carry(
                &saved.join("store.db"),
                &source,
            )
            .map_err(staged_error)?
        } else {
            false
        }
    } else {
        false
    };
    if cut(UndoStep::Carried) {
        return Err(Refusal::CutOff);
    }
    let _lease = lease_for_rename(lease);
    if live_exists {
        rename(&paths.data, &taken_back).map_err(destination_error)?;
        took_back = true;
        if cut(UndoStep::TakenBack) {
            return Err(Refusal::CutOff);
        }
    }
    if took_back {
        files::sync_rename(&paths.data, &taken_back).map_err(|_| Refusal::CutOff)?;
        if cut(UndoStep::TakenBackSynced) {
            return Err(Refusal::CutOff);
        }
    }
    if had_nothing {
        // Keep the marker until the new data is safely out of the way, so an
        // interrupted undo can finish syncing the rename on its next call.
        fs::remove_file(marker).map_err(|_| Refusal::CutOff)?;
        if cut(UndoStep::MarkerRemoved) {
            return Err(Refusal::CutOff);
        }
        files::sync_dir(&paths.undo).map_err(|_| Refusal::CutOff)?;
        return Ok(if took_back {
            Undone::Undone
        } else {
            Undone::Nothing
        });
    }
    rename(&saved, &paths.data).map_err(|_| Refusal::CutOff)?;
    files::sync_rename(&saved, &paths.data).map_err(|_| Refusal::CutOff)?;
    Ok(if incomplete {
        Undone::UndoneWithoutReceipts
    } else {
        Undone::Undone
    })
}

struct Paths {
    data: PathBuf,
    undo: PathBuf,
}

impl Paths {
    fn new(data: &Path, undo: &Path) -> Result<Self, Refusal> {
        let data = files::canonical_destination(data).map_err(destination_error)?;
        let undo = files::canonical_directory(undo).map_err(destination_error)?;
        if !files::disjoint(&data, &undo) {
            return Err(Refusal::NoDestination);
        }
        Ok(Self { data, undo })
    }

    fn saved(&self) -> PathBuf {
        self.undo.join("data")
    }

    fn nothing_here(&self) -> PathBuf {
        self.undo.join("nothing-here")
    }
}

fn staging_path(data: &Path, run: &str) -> Result<PathBuf, Refusal> {
    if run.is_empty()
        || run.len() > 128
        || !run
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(Refusal::FolderUnreadable);
    }
    let mut name = OsString::from(data.file_name().ok_or(Refusal::NoDestination)?);
    name.push(".restore-");
    name.push(run);
    Ok(data.with_file_name(name))
}

struct Staging {
    path: PathBuf,
    remove: bool,
}

impl Staging {
    fn create(path: PathBuf) -> io::Result<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().mode(0o700).create(&path)?;
        }
        #[cfg(not(unix))]
        fs::create_dir(&path)?;
        let stage = Self { path, remove: true };
        create_private_dir(&stage.path)?;
        Ok(stage)
    }

    fn step(&mut self, cut: &mut impl FnMut(Step) -> bool, at: Step) -> Result<(), Refusal> {
        if cut(at) {
            self.remove = false;
            Err(Refusal::CutOff)
        } else {
            Ok(())
        }
    }

    fn cleanup(&mut self) -> io::Result<()> {
        if self.remove {
            fs::remove_dir_all(&self.path)?;
            self.remove = false;
        }
        Ok(())
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        let _ = self.cleanup();
    }
}
