//! Notices that the store is an older copy of itself.
//!
//! An undone update or a restored backup puts back a store that is minutes to days old, while
//! every other program goes on from now. The store can't tell this from its own rows. So the
//! current time is kept twice: in the store, and in a small file beside it that no backup and
//! no undone update carries. The store is always written first. A file that names a later time
//! than the store therefore proves that the store went back.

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
    computer: Option<String>,
    went_back: Option<WentBack>,
    /// The store's count of changes after the last note.
    noted: Mutex<Option<u64>>,
}

impl StoreClock {
    /// Compare the store with the file in `folder`. `computer` is this computer's own ID, if
    /// the daemon named one. Neither side is written until the first [`Self::note`], so a
    /// start that ends before that finds the same again.
    pub fn read(
        store: &AlfonsoCoreStore,
        folder: &Path,
        computer: Option<&str>,
        now: i64,
    ) -> Result<Self, String> {
        let file = folder.join(FILE_NAME);
        let stored = store.store_time().map_err(|error| error.to_string())?;
        let went_back = stored.and_then(|stored| {
            let noted = read_file(&file).unwrap_or_else(|error| {
                tracing::warn!(%error, "the store's clock can't be read; the store counts as current");
                Some(stored.at)
            });
            went_back(&stored, noted, computer, now)
        });
        Ok(Self {
            went_back,
            file,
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
        crate::private_state::write_private_atomic(
            &self.file,
            serde_json::json!({ "at": at }).to_string().as_bytes(),
        )
        .map_err(|error| format!("{}: {error}", self.file.display()))
    }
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
