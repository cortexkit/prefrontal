//! Time the production attribution activity backfill on a disposable offline copy.
//! The probe migrates and writes metadata to the copy, but never prunes facts.
//!
//! `PREFRONTAL_ATTRIBUTION_COPY_DB=/path/to/copy.db cargo run -p prefrontal-core-store --example attribution_retention_rehearsal`

use prefrontal_core_store::{open_production_copy, AlfonsoCoreStore};
use std::path::PathBuf;
use std::time::{Duration, Instant};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = PathBuf::from(
        std::env::var_os("PREFRONTAL_ATTRIBUTION_COPY_DB")
            .ok_or("set PREFRONTAL_ATTRIBUTION_COPY_DB to a fresh offline copy")?,
    )
    .canonicalize()?;
    if let Some(home) = std::env::var_os("HOME") {
        let live_root = PathBuf::from(home)
            .join(".local/share")
            .join(prefrontal_core::DATA_DIRECTORY);
        let live_root = live_root.canonicalize().unwrap_or(live_root);
        if path.starts_with(live_root) {
            return Err("refusing a path in the live store directory".into());
        }
    }

    let started = Instant::now();
    let store = open_production_copy(path.to_string_lossy(), AlfonsoCoreStore::open_cut_release)?;
    println!("production open and migrations: {:?}", started.elapsed());

    let started = Instant::now();
    let mut total_rows = 0;
    let mut passes = 0;
    let mut longest_pass = Duration::ZERO;
    loop {
        let started = Instant::now();
        let (rows, completed) = store.backfill_attribution_activity()?;
        total_rows += rows;
        passes += 1;
        longest_pass = longest_pass.max(started.elapsed());
        if completed {
            break;
        }
    }
    if total_rows == 0 {
        return Err("nothing to backfill; use a fresh copy with existing attribution facts".into());
    }
    println!(
        "attribution activity backfill: rows={total_rows} passes={passes} elapsed={:?} longest_pass={longest_pass:?}",
        started.elapsed()
    );
    Ok(())
}
