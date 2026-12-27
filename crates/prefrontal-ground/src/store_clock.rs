//! Notices that the store is an older copy of itself.
//!
//! An undone update or a restored backup puts back a store that is minutes to days old, while
//! every other program goes on from now. The store can't tell this from its own rows. So the
//! current time is also kept outside: in a small file beside the store that no backup of ours
//! and no undone update carries, and in one in the state folder, because Time Machine or a
//! person can put back the whole data folder with the first file in it. The store is always
//! written first. A file that names a later time than the store therefore proves that the
//! store went back.

use prefrontal_core_store::{store_time::StoreTime, AlfonsoCoreStore};
use std::{
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
};

const FILE_NAME: &str = "store-clock.json";
/// How often the time is written while the store changes.
pub const INTERVAL: Duration = Duration::from_secs(60);
/// A power loss can cost the store its last commits, or this many of them. Nothing outside
/// went on without it meanwhile.
const POWER_LOSS_MS: i64 = 5 * 60_000;

/// What happened between the two times is missing in the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WentBack {
    pub from: i64,
    pub to: i64,
}

pub struct StoreClock {
    file: PathBuf,
    /// The one in the state folder, if there is such a folder.
    outside: Option<PathBuf>,
    computer: Option<String>,
    went_back: Option<WentBack>,
    /// The store's count of changes after the last note.
    noted: Mutex<Option<u64>>,
}

impl StoreClock {
    /// Compare the store with the file in `folder` and with the one at `outside` (see
    /// [`outside_file`]). `computer` is this computer's own ID, if the daemon named one. No
    /// side is written until the first [`Self::note`], so a start that ends before that finds
    /// the same again.
    pub fn read(
        store: &AlfonsoCoreStore,
        folder: &Path,
        outside: Option<PathBuf>,
        computer: Option<&str>,
        now: i64,
    ) -> Result<Self, String> {
        let file = folder.join(FILE_NAME);
        let restore_pending = store
            .restored_marker()
            .map_err(|error| error.to_string())?
            .is_some_and(|marker| !marker.is_finished());
        let stored = if restore_pending {
            None
        } else {
            store.store_time().map_err(|error| error.to_string())?
        };
        let went_back = stored.and_then(|stored| {
            let read = |file: &Path| {
                read_file(file).unwrap_or_else(|error| {
                    tracing::warn!(%error, "the store's clock can't be read; the store counts as current");
                    Some(stored.at)
                })
            };
            // One of them can be gone: a cleared state folder, or a data folder that lost it.
            // A clock that ran ahead leaves a time to come, which must not count at every start
            // if that file can't be written any more.
            let kept_outside = outside.as_deref().and_then(read).filter(|at| *at <= now);
            let noted = read(&file).max(kept_outside);
            went_back(&stored, noted, computer, now)
        });
        Ok(Self {
            went_back,
            file,
            outside,
            computer: computer.map(str::to_owned),
            noted: Mutex::new(None),
        })
    }

    pub fn went_back(&self) -> Option<WentBack> {
        self.went_back
    }

    /// Write `now` into the store and then into the file, if anything was committed since the
    /// last call.
    pub fn note(&self, store: &AlfonsoCoreStore, now: i64) -> Result<(), String> {
        if !self.file.exists() {
            // A store with a time but no file counts as put back. Without this file, a stop
            // between the first two writes would leave exactly that.
            self.write_file(0)?;
        }
        let mut noted = self.noted.lock().expect("store clock poisoned");
        let written = store
            .note_store_time(*noted, now, self.computer.as_deref())
            .map_err(|error| error.to_string())?;
        if let Some(changes) = written {
            *noted = Some(changes);
            self.write_file(now)?;
        }
        Ok(())
    }

    fn write_file(&self, at: i64) -> Result<(), String> {
        let time = serde_json::json!({ "at": at }).to_string();
        let write = |file: &Path| {
            crate::private_state::write_private_atomic(file, time.as_bytes())
                .map_err(|error| format!("{}: {error}", file.display()))
        };
        // Without the second file the first one still finds an undone update.
        if let Some(Err(error)) = self.outside.as_deref().map(write) {
            crate::log_throttle::throttled!(warn, "store.clock.outside", error.clone(); %error, "the store's time couldn't be written into the state folder");
        }
        write(&self.file)
    }
}

/// Where the time of the store in `folder` is kept outside of CortexKit's data folder. Each
/// store has its own file, because a second installation with another data folder can share the
/// state folder. On Windows the ordinary state folder lies inside the data folder.
pub fn outside_file(folder: &Path) -> Option<PathBuf> {
    let state = cortexkit_paths::state_home()
        .inspect_err(
            |error| tracing::warn!(%error, "there is no state folder for the store's clock"),
        )
        .ok()?;
    let root = if cfg!(windows) {
        "cortexkit-state"
    } else {
        "cortexkit"
    };
    Some(outside_file_in(&state.join(root), folder))
}

fn outside_file_in(root: &Path, folder: &Path) -> PathBuf {
    let folder = folder.canonicalize().unwrap_or_else(|_| folder.to_owned());
    let store = crate::digest_hex::sha256_hex(folder.as_os_str().as_encoded_bytes());
    root.join("prefrontal")
        .join(format!("store-clock-{}.json", &store[..16]))
}

fn read_file(file: &Path) -> Result<Option<i64>, String> {
    let bytes = match std::fs::read(file) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("{}: {error}", file.display())),
    };
    serde_json::from_slice::<serde_json::Value>(&bytes)
        .ok()
        .and_then(|value| value["at"].as_i64())
        .map(Some)
        .ok_or_else(|| format!("{} holds no time", file.display()))
}

fn went_back(
    stored: &StoreTime,
    noted: Option<i64>,
    computer: Option<&str>,
    now: i64,
) -> Option<WentBack> {
    let from = stored.at;
    let moved = matches!((stored.computer.as_deref(), computer), (Some(stored), Some(own)) if stored != own);
    let to = match noted {
        // The store was put back on another computer, or this one lost its data folder.
        // Nobody knows when the last copy of the store was in use.
        _ if moved => now,
        None => now,
        Some(noted) if noted.saturating_sub(from) >= POWER_LOSS_MS => noted,
        Some(_) => return None,
    };
    Some(WentBack {
        from,
        to: to.max(from),
    })
}

#[cfg(test)]
mod tests;
