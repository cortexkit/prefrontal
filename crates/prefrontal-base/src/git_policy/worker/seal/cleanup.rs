use super::{names, read_regular, seal_directory, seal_filename, seal_path, Seal};
use crate::worktree::{checkout_lock::CheckoutOperation, with_git_config_lock};
use crate::worktree_reclaim::ABSENT_TASK_MIN_AGE_MS;
use prefrontal_core_store::{AlfonsoCoreStore, WorkerGitCheckoutCursor};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::{LazyLock, Mutex},
    time::{Duration, SystemTime},
};

pub(crate) struct CheckoutSealCleanup {
    recorded: PathBuf,
    canonical: PathBuf,
}

impl CheckoutSealCleanup {
    /// Capture the filename identity before Git removes the checkout.
    pub(crate) fn capture(checkout: &Path) -> Self {
        Self {
            recorded: checkout.to_path_buf(),
            canonical: checkout
                .canonicalize()
                .unwrap_or_else(|_| checkout.to_path_buf()),
        }
    }

    pub(crate) fn forget(self) {
        let path = seal_path(&self.canonical);
        if let Err(error) = with_git_config_lock(|| {
            if definitely_absent(&self.recorded) {
                forget_orphan(&path, Some(&self.canonical), None)?;
            }
            Ok(())
        }) {
            warn(&path, &error);
        }
    }
}

pub(super) fn definitely_absent(path: &Path) -> bool {
    // Permission errors and replacements (including dangling symlinks) are not absence.
    fs::symlink_metadata(path).is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
}

fn older_than(path: &Path, cutoff: SystemTime) -> bool {
    fs::symlink_metadata(path).is_ok_and(|metadata| {
        metadata.is_file() && metadata.modified().is_ok_and(|modified| modified < cutoff)
    })
}

// The caller holds the config lock, so it cannot unlink a concurrently published seal.
fn forget_orphan(
    path: &Path,
    checkout_hint: Option<&Path>,
    cutoff: Option<SystemTime>,
) -> Result<(), String> {
    if cutoff.is_some_and(|cutoff| !older_than(path, cutoff)) {
        return Ok(());
    }
    let Some(bytes) = read_regular(path).map_err(|error| error.to_string())? else {
        return Ok(());
    };
    let seal: Seal = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
    let Some(checkout) = seal.checkout.as_deref().or(checkout_hint) else {
        return Ok(());
    };
    if checkout.is_absolute()
        && seal.admin.is_absolute()
        && path
            .file_name()
            .is_some_and(|name| name == seal_filename(checkout).as_str())
        && definitely_absent(&seal.admin)
        && definitely_absent(checkout)
    {
        // The sweep is not a checkout operation itself. Exclude a concurrent `worktree add`
        // before rechecking absence; the Git config lock only serializes seal publication.
        let _operation = if cutoff.is_some() {
            let Ok(operation) = CheckoutOperation::claim_path(checkout) else {
                return Ok(());
            };
            if !definitely_absent(checkout) || !definitely_absent(&seal.admin) {
                return Ok(());
            }
            Some(operation)
        } else {
            None
        };
        // A crash between unlinks leaves the seal (still recognizable), not a bare marker
        // indistinguishable from a refused enrollment.
        remove_if_present(&path.with_extension("known")).map_err(|error| error.to_string())?;
        let removed = remove_if_present(path);
        names::invalidate();
        removed.map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn warn(path: &Path, error: &str) {
    eprintln!(
        "[prefrontal] WARN: could not prune worker Git seal {}: {error}",
        path.display()
    );
}

const DIRECTORY_ENTRIES_PER_PASS: usize = 512;
const ROWS_PER_LEDGER_PER_PASS: u16 = 256;

#[derive(Default)]
struct Sweep {
    directory: Option<fs::ReadDir>,
    ledger: WorkerGitCheckoutCursor,
}

pub(crate) fn prune_orphan_seals(store: &AlfonsoCoreStore, now: i64) {
    static SWEEP: LazyLock<Mutex<Sweep>> = LazyLock::new(|| Mutex::new(Sweep::default()));
    let Ok(mut sweep) = SWEEP.try_lock() else {
        return;
    };
    sweep.run(store, &seal_directory(), now);
}

impl Sweep {
    fn run(&mut self, store: &AlfonsoCoreStore, dir: &Path, now: i64) {
        let Ok(ms) = u64::try_from(now.saturating_sub(ABSENT_TASK_MIN_AGE_MS)) else {
            return;
        };
        let Some(cutoff) = SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(ms)) else {
            return;
        };
        if self.directory.is_none() {
            match fs::read_dir(dir) {
                Ok(entries) => self.directory = Some(entries),
                Err(error) if error.kind() == io::ErrorKind::NotFound => return,
                Err(error) => return warn(dir, &error.to_string()),
            }
        }
        let entries = self.directory.as_mut().expect("opened seal directory");
        for _ in 0..DIRECTORY_ENTRIES_PER_PASS {
            match entries.next() {
                Some(Ok(entry)) if entry.path().extension().is_some_and(|ext| ext == "json") => {
                    sweep_entry(&entry.path(), None, cutoff);
                }
                Some(_) => {}
                None => {
                    self.directory = None;
                    break;
                }
            }
        }

        // Legacy seals only record a hash of the checkout path. Walk the stored paths in
        // pages and probe by hash; an unresolved seal cannot prove its checkout is gone.
        match store.worker_git_checkout_paths(&mut self.ledger, ROWS_PER_LEDGER_PER_PASS) {
            Ok(paths) => {
                for path in paths {
                    let checkout = Path::new(&path);
                    if checkout.is_absolute() && definitely_absent(checkout) {
                        sweep_entry(&dir.join(seal_filename(checkout)), Some(checkout), cutoff);
                    }
                }
            }
            Err(error) => warn(dir, &error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests;

fn sweep_entry(path: &Path, checkout_hint: Option<&Path>, cutoff: SystemTime) {
    // Do not take the Git lock for young or nonexistent files. Recheck under the lock.
    if older_than(path, cutoff) {
        if let Err(error) =
            with_git_config_lock(|| forget_orphan(path, checkout_hint, Some(cutoff)))
        {
            warn(path, &error);
        }
    }
}
