//! Bounded cleanup of Sidekick's data-directory traces and saved answers.

use std::fs::{self, Metadata, ReadDir};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use prefrontal_core_store::awaited_work::{sidekick::MODULE, ITEM_RETENTION_MS};
use prefrontal_core_store::AlfonsoCoreStore;
use tokio::sync::Mutex;

use super::is_answer_key;

pub(super) const SWEEP_INTERVAL: Duration = Duration::from_secs(60 * 60);
pub(super) const ENTRIES_PER_BATCH: usize = 1024;

#[derive(Clone, Copy)]
pub(super) struct Rule {
    pub(super) age: Duration,
    pub(super) max_candidates: usize,
}

// Reviewers need traces long enough to investigate a reported answer.
pub(super) const TRACES: Rule = Rule {
    age: Duration::from_secs(14 * 24 * 60 * 60),
    max_candidates: 500,
};
// Give foreground answers with no request row the same retention as ended requests.
pub(super) const ANSWERS: Rule = Rule {
    age: Duration::from_millis(ITEM_RETENTION_MS as u64),
    max_candidates: 200,
};
// Integration-comparison reports are named in a settle refusal for the model
// to read while retrying that settle. Nothing reads one after the settle is
// dealt with, so a 30-day-old report has no live reader: no settle retry
// lives that long.
pub(super) const INTEGRATION_COMPARISONS: Rule = Rule {
    age: Duration::from_secs(30 * 24 * 60 * 60),
    max_candidates: 200,
};

#[derive(Clone, Default)]
pub(crate) struct ArtifactSweep(Arc<Mutex<Sweeps>>);

#[derive(Default)]
struct Sweeps {
    traces: DirectorySweep,
    answers: DirectorySweep,
    comparisons: DirectorySweep,
}

impl ArtifactSweep {
    pub(super) fn schedule(
        &self,
        store: Arc<AlfonsoCoreStore>,
        traces: PathBuf,
        answers: PathBuf,
        comparisons: PathBuf,
    ) {
        // Take the guard before scheduling, so even a queued scan prevents a duplicate.
        let Ok(mut sweeps) = Arc::clone(&self.0).try_lock_owned() else {
            return;
        };
        drop(tokio::task::spawn_blocking(move || {
            let now = Instant::now();
            let file_now = SystemTime::now();
            let (removed, bytes, _) = sweeps.traces.prune_traces(&traces, now, file_now);
            if removed > 0 {
                eprintln!("[sidekick] pruned {removed} old trace files ({bytes} bytes)");
            }
            let (removed, _) = sweeps
                .answers
                .prune_answers(&store, &answers, now, file_now);
            if removed > 0 {
                eprintln!("[sidekick] pruned {removed} saved answers whose requests are gone");
            }
            let (removed, bytes, _) =
                sweeps
                    .comparisons
                    .prune_integration_comparisons(&comparisons, now, file_now);
            if removed > 0 {
                eprintln!(
                    "[sidekick] pruned {removed} old integration-comparison reports ({bytes} bytes)"
                );
            }
        }));
    }

    #[cfg(test)]
    pub(super) async fn wait_until_idle(&self) {
        drop(self.0.lock().await);
    }
}

#[derive(Default)]
pub(super) struct DirectorySweep {
    // Keep the open iterator between batches: a name cursor would still have
    // to enumerate the directory from the start to find the next entry.
    entries: Option<ReadDir>,
    finished_at: Option<Instant>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct ScanWork {
    pub(super) examined: usize,
    pub(super) stats: usize,
}

impl DirectorySweep {
    fn finish(&mut self, now: Instant) {
        self.entries = None;
        self.finished_at = Some(now);
    }

    fn scan<T>(
        &mut self,
        directory: &Path,
        now: Instant,
        file_now: SystemTime,
        rule: Rule,
        key: impl Fn(&Path) -> Option<T>,
        mut visit_old_file: impl FnMut(T, Metadata),
    ) -> ScanWork {
        let mut work = ScanWork::default();
        if self
            .finished_at
            .is_some_and(|last| now.saturating_duration_since(last) < SWEEP_INTERVAL)
        {
            return work;
        }
        // An answer or trace directory that has become a symlink must not be swept.
        if !fs::symlink_metadata(directory).is_ok_and(|meta| meta.is_dir()) {
            self.finish(now);
            return work;
        }
        if self.entries.is_none() {
            match fs::read_dir(directory) {
                Ok(entries) => self.entries = Some(entries),
                Err(error) => {
                    eprintln!("[sidekick] could not read {}: {error}", directory.display());
                    self.finish(now);
                    return work;
                }
            }
        }
        let entries = self.entries.as_mut().expect("directory is open");
        let cutoff = file_now
            .checked_sub(rule.age)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let mut candidates = 0;
        for entry in entries.take(ENTRIES_PER_BATCH) {
            work.examined += 1;
            let Ok(entry) = entry else { continue };
            let path = entry.path();
            let Some(key) = key(&path) else { continue };
            work.stats += 1;
            let Ok(metadata) = fs::symlink_metadata(&path) else {
                continue;
            };
            if metadata.is_file() && metadata.modified().is_ok_and(|at| at < cutoff) {
                visit_old_file(key, metadata);
                candidates += 1;
                if candidates == rule.max_candidates {
                    return work;
                }
            }
        }
        if work.examined < ENTRIES_PER_BATCH {
            self.finish(now);
        }
        work
    }

    pub(super) fn prune_traces(
        &mut self,
        directory: &Path,
        now: Instant,
        file_now: SystemTime,
    ) -> (usize, u64, ScanWork) {
        let mut removed = 0;
        let mut bytes = 0_u64;
        let work = self.scan(
            directory,
            now,
            file_now,
            TRACES,
            |path| {
                path.extension()
                    .is_some_and(|ext| ext == "json")
                    .then(|| path.to_owned())
            },
            |path, metadata| {
                if fs::remove_file(path).is_ok() {
                    removed += 1;
                    bytes = bytes.saturating_add(metadata.len());
                }
            },
        );
        (removed, bytes, work)
    }

    /// Old copies left without a request row include foreground answers and
    /// copies a previous row prune couldn't unlink. Keep every linked copy.
    pub(super) fn prune_answers(
        &mut self,
        store: &AlfonsoCoreStore,
        directory: &Path,
        now: Instant,
        file_now: SystemTime,
    ) -> (usize, ScanWork) {
        let mut old = Vec::new();
        let work = self.scan(
            directory,
            now,
            file_now,
            ANSWERS,
            |path| {
                let key = path.file_name()?.to_str()?.strip_suffix(".md")?;
                is_answer_key(key).then(|| key.to_owned())
            },
            |key, _| old.push(key),
        );
        if old.is_empty() {
            return (0, work);
        }
        let keys: Vec<_> = old.iter().map(String::as_str).collect();
        let present = match store.awaited_work_keys_present(MODULE, &keys) {
            Ok(present) => present,
            Err(error) => {
                eprintln!(
                    "[sidekick] could not check saved answers against their requests: {error}"
                );
                self.finish(now);
                return (0, work);
            }
        };
        let removed = keys
            .into_iter()
            .filter(|key| {
                !present.contains(*key)
                    && fs::remove_file(directory.join(format!("{key}.md"))).is_ok()
            })
            .count();
        (removed, work)
    }

    /// Settle names a comparison report in its refusal while the worker retries.
    /// Nothing reads a report after that settle is dealt with, so the 30-day
    /// age gate is the liveness guard. Only regular `.json` report files go:
    /// a symlink, a subdirectory, or any other file in the folder is left alone.
    pub(super) fn prune_integration_comparisons(
        &mut self,
        directory: &Path,
        now: Instant,
        file_now: SystemTime,
    ) -> (usize, u64, ScanWork) {
        let mut removed = 0;
        let mut bytes = 0_u64;
        let work = self.scan(
            directory,
            now,
            file_now,
            INTEGRATION_COMPARISONS,
            |path| {
                path.extension()
                    .is_some_and(|ext| ext == "json")
                    .then(|| path.to_owned())
            },
            |path, metadata| {
                if fs::remove_file(path).is_ok() {
                    removed += 1;
                    bytes = bytes.saturating_add(metadata.len());
                }
            },
        );
        (removed, bytes, work)
    }
}
