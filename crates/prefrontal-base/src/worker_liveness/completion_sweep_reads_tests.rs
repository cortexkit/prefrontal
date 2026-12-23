//! Per-runtime read counters for completion-sweep regression tests.

use prefrontal_core_store::task_census::CensusReads;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

static READS: LazyLock<Mutex<HashMap<PathBuf, (usize, usize)>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// The store label in force at each full read, so a test can name the pass step that made it.
static FULL_READ_LABELS: LazyLock<Mutex<HashMap<PathBuf, Vec<String>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static CENSUS_READS: LazyLock<Mutex<HashMap<PathBuf, Vec<CensusReads>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub struct Watch(PathBuf);

pub fn watch(path: &Path) -> Watch {
    assert!(READS
        .lock()
        .unwrap()
        .insert(path.to_owned(), (0, 0))
        .is_none());
    FULL_READ_LABELS
        .lock()
        .unwrap()
        .insert(path.to_owned(), Vec::new());
    CENSUS_READS
        .lock()
        .unwrap()
        .insert(path.to_owned(), Vec::new());
    Watch(path.to_owned())
}

impl Watch {
    pub fn counts(&self) -> (usize, usize) {
        READS.lock().unwrap()[&self.0]
    }

    pub fn full_read_labels(&self) -> Vec<String> {
        FULL_READ_LABELS.lock().unwrap()[&self.0].clone()
    }

    pub fn census_reads(&self) -> Vec<CensusReads> {
        CENSUS_READS.lock().unwrap()[&self.0].clone()
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        READS.lock().unwrap().remove(&self.0);
        FULL_READ_LABELS.lock().unwrap().remove(&self.0);
        CENSUS_READS.lock().unwrap().remove(&self.0);
    }
}

pub fn record_census(path: &Path, reads: CensusReads) {
    if let Some(history) = CENSUS_READS.lock().unwrap().get_mut(path) {
        history.push(reads);
    }
}

pub fn record_full(path: &Path) {
    if let Some(counts) = READS.lock().unwrap().get_mut(path) {
        counts.0 += 1;
    }
    if let Some(labels) = FULL_READ_LABELS.lock().unwrap().get_mut(path) {
        labels.push(prefrontal_core::write_ledger::current_store_label().unwrap_or_default());
    }
}

pub fn record_projection(path: &Path) {
    if let Some(counts) = READS.lock().unwrap().get_mut(path) {
        counts.1 += 1;
    }
}
