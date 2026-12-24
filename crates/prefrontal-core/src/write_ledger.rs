//! Allocation-free retained counters for core-owned persistence seams.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

pub const MINUTE_MS: u64 = 60_000;
pub const RETENTION_MS: u64 = 7 * 24 * 60 * MINUTE_MS;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Domain {
    Store,
    EffectOutbox,
    BusOutbox,
    WorktreeHydration,
    NodeModulesClone,
    NodeModulesInstall,
    BuildOutputPurge,
    BuildOutputSeed,
    PreservationGit,
    EvidenceFreeze,
    SidekickTraces,
    Artifacts,
    Logs,
    LastGoodCaches,
    DeliveryReview,
    Other,
}
impl Domain {
    pub const ALL: [Self; 16] = [
        Self::Store,
        Self::EffectOutbox,
        Self::BusOutbox,
        Self::WorktreeHydration,
        Self::NodeModulesClone,
        Self::NodeModulesInstall,
        Self::BuildOutputPurge,
        Self::BuildOutputSeed,
        Self::PreservationGit,
        Self::EvidenceFreeze,
        Self::SidekickTraces,
        Self::Artifacts,
        Self::Logs,
        Self::LastGoodCaches,
        Self::DeliveryReview,
        Self::Other,
    ];
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Store => "store",
            Self::EffectOutbox => "effect_outbox",
            Self::BusOutbox => "bus_outbox",
            Self::WorktreeHydration => "worktree_hydration",
            Self::NodeModulesClone => "node_modules_clone",
            Self::NodeModulesInstall => "node_modules_install",
            Self::BuildOutputPurge => "build_output_purge",
            Self::BuildOutputSeed => "build_output_seed",
            Self::PreservationGit => "preservation_git",
            Self::EvidenceFreeze => "evidence_freeze",
            Self::SidekickTraces => "sidekick_traces",
            Self::Artifacts => "artifacts",
            Self::Logs => "logs",
            Self::LastGoodCaches => "last_good_caches",
            Self::DeliveryReview => "delivery_review",
            Self::Other => "other",
        }
    }
}
#[derive(Debug)]
struct Entry {
    domain: String,
    scope_id: String,
    logical: AtomicU64,
    physical: AtomicU64,
    read: AtomicU64,
    folded_logical: AtomicU64,
    folded_physical: AtomicU64,
    folded_read: AtomicU64,
}
crate::held_bytes!(Entry { domain, scope_id });
#[derive(Clone, Debug)]
pub struct Counter(Arc<Entry>);
impl Counter {
    /// SQLite cache-miss page bytes, not OS physical disk reads.
    pub fn credit_read(&self, bytes: u64) {
        self.0.read.fetch_add(bytes, Ordering::Relaxed);
    }
    /// Only two relaxed additions; registration is outside repeated write loops.
    pub fn credit(&self, logical: u64, physical: u64) {
        self.0.logical.fetch_add(logical, Ordering::Relaxed);
        self.0.physical.fetch_add(physical, Ordering::Relaxed);
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Row {
    pub domain: String,
    pub scope_id: String,
    pub logical_bytes: u64,
    pub physical_bytes: u64,
    #[serde(default)]
    pub read_bytes: u64,
}
#[derive(Default)]
pub struct Registry(Mutex<BTreeMap<(String, String), Arc<Entry>>>);
impl Registry {
    pub fn register(&self, domain: Domain, scope_id: impl Into<String>) -> Counter {
        self.register_named(domain.as_str().into(), scope_id.into())
    }
    pub fn register_store(&self, label: Option<&str>) -> Counter {
        let domain = label
            .filter(|s| !s.is_empty())
            .map_or_else(|| "store".to_owned(), |label| format!("store:{label}"));
        self.register_named(domain, String::new())
    }
    fn register_named(&self, domain: String, scope_id: String) -> Counter {
        Counter(
            self.0
                .lock()
                .unwrap()
                .entry((domain.clone(), scope_id.clone()))
                .or_insert_with(|| {
                    Arc::new(Entry {
                        domain,
                        scope_id,
                        logical: AtomicU64::new(0),
                        physical: AtomicU64::new(0),
                        read: AtomicU64::new(0),
                        folded_logical: AtomicU64::new(0),
                        folded_physical: AtomicU64::new(0),
                        folded_read: AtomicU64::new(0),
                    })
                })
                .clone(),
        )
    }
    /// The store serializes snapshots and acknowledgements with its fold mutex.
    pub fn pending(&self) -> Vec<Row> {
        self.0
            .lock()
            .unwrap()
            .values()
            .filter_map(|entry| {
                let logical_bytes = entry
                    .logical
                    .load(Ordering::Relaxed)
                    .saturating_sub(entry.folded_logical.load(Ordering::Relaxed));
                let physical_bytes = entry
                    .physical
                    .load(Ordering::Relaxed)
                    .saturating_sub(entry.folded_physical.load(Ordering::Relaxed));
                let read_bytes = entry
                    .read
                    .load(Ordering::Relaxed)
                    .saturating_sub(entry.folded_read.load(Ordering::Relaxed));
                (logical_bytes != 0 || physical_bytes != 0 || read_bytes != 0).then(|| Row {
                    domain: entry.domain.clone(),
                    scope_id: entry.scope_id.clone(),
                    logical_bytes,
                    physical_bytes,
                    read_bytes,
                })
            })
            .collect()
    }
    /// Acknowledge exactly the committed snapshot, not credits arriving during SQL.
    pub fn acknowledge(&self, rows: &[Row]) {
        let mut entries = self.0.lock().unwrap();
        for row in rows {
            if let Some(entry) = entries
                .values()
                .find(|e| e.domain == row.domain && e.scope_id == row.scope_id)
            {
                entry
                    .folded_logical
                    .fetch_add(row.logical_bytes, Ordering::Relaxed);
                entry
                    .folded_physical
                    .fetch_add(row.physical_bytes, Ordering::Relaxed);
                entry
                    .folded_read
                    .fetch_add(row.read_bytes, Ordering::Relaxed);
            }
        }
        entries.retain(|_, e| {
            Arc::strong_count(e) > 1
                || e.logical.load(Ordering::Relaxed) != e.folded_logical.load(Ordering::Relaxed)
                || e.physical.load(Ordering::Relaxed) != e.folded_physical.load(Ordering::Relaxed)
                || e.read.load(Ordering::Relaxed) != e.folded_read.load(Ordering::Relaxed)
        });
    }
}
pub fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        crate::held_memory::register(|report| {
            if let Some(registry) = REGISTRY.get() {
                report.collection("store.write_counters", &registry.0);
            }
        });
        Registry::default()
    })
}
pub fn register(domain: Domain, scope_id: impl Into<String>) -> Counter {
    registry().register(domain, scope_id)
}

tokio::task_local! {
    static STORE_LABEL: std::cell::RefCell<String>;
}

/// Label SQL transactions opened while polling this future. Task-local scope
/// follows the future across executor threads and restores an enclosing label.
/// Box the input before returning the scope. Large handler futures must not be
/// copied through task-local poll frames on the executor's limited stack.
pub fn store_labelled<T>(
    label: impl Into<String>,
    future: impl std::future::Future<Output = T>,
) -> impl std::future::Future<Output = T> {
    STORE_LABEL.scope(std::cell::RefCell::new(label.into()), Box::pin(future))
}

/// Synchronous counterpart, also usable on a blocking thread. Spawned tasks do
/// not inherit task locals; their entry point must explicitly install a label.
pub fn with_store_label<T>(label: impl Into<String>, f: impl FnOnce() -> T) -> T {
    STORE_LABEL.sync_scope(std::cell::RefCell::new(label.into()), f)
}

/// Replace the label in an existing task-local scope, returning the previous label.
/// This lets long-lived tasks name phase transitions across awaits without using
/// thread-local state. Outside a labelled scope, no label is installed.
pub fn replace_store_label(label: impl Into<String>) -> Option<String> {
    STORE_LABEL
        .try_with(|current| current.replace(label.into()))
        .ok()
}

pub fn current_store_label() -> Option<String> {
    STORE_LABEL.try_with(|label| label.borrow().clone()).ok()
}

/// Inspect the current label synchronously without cloning its task-local string.
/// The callback is invoked once and must not retain the borrowed label.
pub fn with_current_store_label<T>(mut f: impl FnMut(Option<&str>) -> T) -> T {
    STORE_LABEL
        .try_with(|label| f(Some(label.borrow().as_str())))
        .unwrap_or_else(|_| f(None))
}
/// Operation-boundary convenience; hot writers retain the returned counter instead.
pub fn credit(domain: Domain, scope_id: impl Into<String>, logical: u64, physical: u64) {
    register(domain, scope_id).credit(logical, physical);
}
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct ProcessIo {
    pub read_bytes: u64,
    pub written_bytes: u64,
}
impl ProcessIo {
    pub fn delta(self, before: Self) -> Self {
        Self {
            read_bytes: self.read_bytes.saturating_sub(before.read_bytes),
            written_bytes: self.written_bytes.saturating_sub(before.written_bytes),
        }
    }
    #[cfg(target_os = "linux")]
    pub fn capture() -> Option<Self> {
        let text = std::fs::read_to_string("/proc/self/io").ok()?;
        let field = |name: &str| {
            text.lines()
                .find_map(|line| line.strip_prefix(name)?.trim().parse::<u64>().ok())
        };
        Some(Self {
            read_bytes: field("read_bytes:")?,
            written_bytes: field("write_bytes:")?,
        })
    }
    #[cfg(target_os = "macos")]
    pub fn capture() -> Option<Self> {
        let mut usage: libc::rusage_info_v2 = unsafe { std::mem::zeroed() };
        let result = unsafe {
            libc::proc_pid_rusage(
                std::process::id() as i32,
                libc::RUSAGE_INFO_V2,
                (&mut usage as *mut libc::rusage_info_v2).cast(),
            )
        };
        (result == 0).then_some(Self {
            read_bytes: usage.ri_diskio_bytesread,
            written_bytes: usage.ri_diskio_byteswritten,
        })
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    pub fn capture() -> Option<Self> {
        None
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Census {
    pub since_ms: u64,
    pub until_ms: u64,
    pub scope_id: Option<String>,
    pub rows: Vec<Row>,
    /// Process totals and subtraction always include ALL scopes.
    pub process: Option<ProcessIo>,
    pub attributed_physical_bytes: u64,
    pub unattributed_physical_bytes: Option<i64>,
    pub attributed_read_bytes: u64,
    /// Explains why a folded census is not an event-time rate denominator.
    pub window_semantics: String,
    /// Unacknowledged credits, unfiltered by the requested lower boundary.
    pub pending_rows: Vec<Row>,
    /// Process I/O since the last successful fold, not since `since_ms`.
    pub pending_process: Option<ProcessIo>,
    pub unlabelled_sites: Vec<Row>,
}
impl Census {
    pub fn reconcile(&mut self, all_attributed: u64) {
        self.attributed_physical_bytes = all_attributed;
        self.unattributed_physical_bytes = self.process.map(|p| {
            (i128::from(p.written_bytes) - i128::from(all_attributed))
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
        });
    }
    /// Both snapshots must use the same fixed lower window boundary.
    pub fn delta(mut self, before: &Self) -> Self {
        for row in &mut self.rows {
            if let Some(old) = before
                .rows
                .iter()
                .find(|old| old.domain == row.domain && old.scope_id == row.scope_id)
            {
                row.logical_bytes = row.logical_bytes.saturating_sub(old.logical_bytes);
                row.physical_bytes = row.physical_bytes.saturating_sub(old.physical_bytes);
                row.read_bytes = row.read_bytes.saturating_sub(old.read_bytes);
            }
        }
        self.rows
            .retain(|r| r.logical_bytes != 0 || r.physical_bytes != 0 || r.read_bytes != 0);
        self.process = self
            .process
            .zip(before.process)
            .map(|(after, before)| after.delta(before));
        self.since_ms = before.until_ms;
        self.attributed_read_bytes = self
            .attributed_read_bytes
            .saturating_sub(before.attributed_read_bytes);
        self.window_semantics = "live_delta: counters differenced over since_ms..until_ms; read_bytes are SQLite cache-miss pages times page size, not OS physical reads".into();
        self.pending_rows.clear();
        self.pending_process = None;
        self.rank_sites();
        self.reconcile(
            self.attributed_physical_bytes
                .saturating_sub(before.attributed_physical_bytes),
        );
        self
    }

    pub fn rank_sites(&mut self) {
        self.rows
            .sort_by_key(|r| std::cmp::Reverse((r.physical_bytes, r.read_bytes)));
        self.unlabelled_sites = self
            .rows
            .iter()
            .filter(|r| r.domain.starts_with("store:unlabelled:"))
            .take(10)
            .cloned()
            .collect();
    }
}
