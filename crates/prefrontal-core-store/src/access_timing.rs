//! Bounded, process-local transaction telemetry. No SQL or allocation on the hot path.
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

thread_local! {
    static CALL_WRITER_WAIT: std::cell::RefCell<Option<WriterWaitTiming>> = const { std::cell::RefCell::new(None) };
}

/// Writer-connection acquisition time attributed to one caller, not the whole store.
/// The scope is installed only while its future is polled, so unrelated tasks on
/// the same executor thread and spawned cleanup do not contribute to the total.
#[derive(Clone, Default)]
pub struct WriterWaitTiming(std::sync::Arc<std::sync::atomic::AtomicU64>);

impl WriterWaitTiming {
    pub fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.0.load(std::sync::atomic::Ordering::Relaxed))
    }

    pub fn scope<F: std::future::Future>(
        &self,
        future: F,
    ) -> impl std::future::Future<Output = F::Output> {
        // Handler futures can be large; box before constructing the poll wrapper.
        let mut future = Box::pin(future);
        let timing = self.clone();
        std::future::poll_fn(move |cx| {
            struct Restore(Option<WriterWaitTiming>);
            impl Drop for Restore {
                fn drop(&mut self) {
                    CALL_WRITER_WAIT.with(|current| current.replace(self.0.take()));
                }
            }
            let _restore =
                Restore(CALL_WRITER_WAIT.with(|current| current.replace(Some(timing.clone()))));
            future.as_mut().poll(cx)
        })
    }

    /// Attribute writer waits on this thread to this timing while `work` runs.
    /// The synchronous counterpart of [`Self::scope`], for work moved to a
    /// blocking thread, which a future's scope does not reach.
    pub fn scope_sync<T>(&self, work: impl FnOnce() -> T) -> T {
        struct Restore(Option<WriterWaitTiming>);
        impl Drop for Restore {
            fn drop(&mut self) {
                CALL_WRITER_WAIT.with(|current| current.replace(self.0.take()));
            }
        }
        let _restore =
            Restore(CALL_WRITER_WAIT.with(|current| current.replace(Some(self.clone()))));
        work()
    }

    fn record(&self, wait: Duration) {
        let nanos = wait.as_nanos().min(u64::MAX as u128) as u64;
        let mut total = self.0.load(std::sync::atomic::Ordering::Relaxed);
        loop {
            match self.0.compare_exchange_weak(
                total,
                total.saturating_add(nanos),
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(current) => total = current,
            }
        }
    }
}

const LABEL_CAPACITY: usize = 256;
const INDEX_CAPACITY: usize = LABEL_CAPACITY * 2;
const LABEL_BYTES: usize = 192;
const WINDOW: Duration = Duration::from_secs(15 * 60);
const SLOW: Duration = Duration::from_millis(500);
const WARN: Duration = Duration::from_secs(1);
const ERROR: Duration = Duration::from_secs(10);
const TOTAL_ERROR: Duration = Duration::from_secs(60);
pub(crate) const LOG_THRESHOLD: Duration = Duration::from_secs(2);
const ASK_WRITER_WARN: Duration = Duration::from_millis(250);
const LOG_INTERVAL: Duration = Duration::from_secs(5 * 60);
// 128 slow phases, each over 500 ms, already exceed the 60 s error threshold.
// Keeping the newest 128 preserves the exact threshold decision, though their
// sum is only a lower bound when the window contains more phases. The latest
// warning and error samples are retained separately for returned findings.
const RECENT_CAPACITY: usize = 128;
const TOP_HOLDERS: usize = 3;
const MAX_WAITERS: usize = 128;
// The normal pool has four readers and one writer. Leave room for shared
// in-memory connections without allocating when a connection is checked out.
const MAX_HOLDERS: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessKind {
    Read,
    Write,
}
impl AccessKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Label {
    bytes: [u8; LABEL_BYTES],
    len: usize,
    hash: u64,
}
impl Label {
    fn new(value: &str) -> Self {
        // Fixed FNV-1a makes label hashes stable across process restarts and
        // Rust versions, including for labels clipped to the display limit.
        let hash = value
            .as_bytes()
            .iter()
            .fold(0xcbf29ce484222325_u64, |hash, byte| {
                (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
            });
        let mut len = value.len().min(LABEL_BYTES);
        while !value.is_char_boundary(len) {
            len -= 1;
        }
        let mut bytes = [0; LABEL_BYTES];
        bytes[..len].copy_from_slice(&value.as_bytes()[..len]);
        Self { bytes, len, hash }
    }
    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).expect("label ends at a character boundary")
    }

    fn with_site(scope: &str, separator: &str, site: &str) -> Self {
        let mut bytes = [0; LABEL_BYTES];
        let mut len = 0;
        for part in [scope, separator, site] {
            let mut take = part.len().min(LABEL_BYTES - len);
            while !part.is_char_boundary(take) {
                take -= 1;
            }
            bytes[len..len + take].copy_from_slice(&part.as_bytes()[..take]);
            len += take;
            if take < part.len() {
                break;
            }
        }
        Self::new(
            std::str::from_utf8(&bytes[..len]).expect("site label ends at a character boundary"),
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SlowSample {
    pub duration: Duration,
    pub at_ms: u64,
    pub kind: AccessKind,
    pub wait: bool,
    at: Instant,
}

/// Lifetime aggregates and recent evidence for one operation. `slow_total` is a
/// lower bound if the window contains more than 128 slow phases; it is exact
/// whenever it is at or below the error threshold.
#[derive(Debug)]
pub struct AccessSnapshot {
    pub label: String,
    pub label_hash: u64,
    pub count: u64,
    pub total: Duration,
    pub max: Duration,
    pub wait_total: Duration,
    pub wait_max: Duration,
    pub slow_total: Duration,
    pub error: bool,
    pub samples: Vec<SlowSample>,
    pub contention: Option<ContentionSnapshot>,
}

/// The longest connection-hold overlaps observed during one slow acquisition.
#[derive(Debug)]
pub struct ContentionSnapshot {
    pub kind: AccessKind,
    pub at_ms: u64,
    pub wait: Duration,
    pub holders: Vec<HolderSnapshot>,
}

#[derive(Debug)]
pub struct HolderSnapshot {
    pub label: String,
    pub duration: Duration,
}

#[derive(Clone, Copy, Debug)]
struct HeldBy {
    label: Label,
    duration: Duration,
}

#[derive(Clone, Copy, Default)]
struct TopHolders([Option<HeldBy>; TOP_HOLDERS]);

impl std::fmt::Debug for TopHolders {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(
                self.0
                    .iter()
                    .flatten()
                    .map(|holder| (holder.label.as_str(), holder.duration.as_millis())),
            )
            .finish()
    }
}

impl TopHolders {
    fn observe(&mut self, holder: Holder, start: Instant, end: Instant) {
        let duration = end.saturating_duration_since(holder.since.max(start));
        if duration.is_zero() {
            return;
        }
        // Repeated calls and parallel readers with the same label retain their
        // longest overlap, not a sum that could exceed the waiter's elapsed time.
        let slot = self
            .0
            .iter()
            .position(|h| h.is_some_and(|h| h.label == holder.label))
            .or_else(|| self.0.iter().position(Option::is_none))
            .unwrap_or_else(|| {
                self.0
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, h)| h.unwrap().duration)
                    .unwrap()
                    .0
            });
        if self.0[slot].is_none_or(|h| h.duration < duration) {
            self.0[slot] = Some(HeldBy {
                label: holder.label,
                duration,
            });
        }
    }
}

#[derive(Clone, Copy)]
struct Holder {
    id: u64,
    label: Label,
    since: Instant,
}

struct Waiting {
    id: u64,
    since: Instant,
    holders: TopHolders,
}

struct Connections {
    next_id: u64,
    holders: Vec<Holder>,
    waiting: Vec<Waiting>,
}

impl Default for Connections {
    fn default() -> Self {
        Self {
            next_id: 0,
            holders: Vec::with_capacity(MAX_HOLDERS),
            waiting: Vec::with_capacity(MAX_WAITERS),
        }
    }
}

impl Connections {
    fn start(&mut self, since: Instant) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        // Attribution is bounded even under an unbounded caller backlog.
        // Overflow waiters still see holders active when acquisition finishes.
        if self.waiting.len() < MAX_WAITERS {
            self.waiting.push(Waiting {
                id,
                since,
                holders: TopHolders::default(),
            });
        }
        id
    }

    fn finish_wait(&mut self, id: u64, since: Instant, end: Instant) -> TopHolders {
        let mut top = self
            .waiting
            .iter()
            .position(|w| w.id == id)
            .map(|i| self.waiting.swap_remove(i).holders)
            .unwrap_or_default();
        if end.saturating_duration_since(since) > SLOW {
            for holder in &self.holders {
                top.observe(*holder, since, end);
            }
        }
        top
    }

    fn release(&mut self, id: u64, end: Instant) {
        if let Some(index) = self.holders.iter().position(|h| h.id == id) {
            let holder = self.holders.swap_remove(index);
            for waiter in &mut self.waiting {
                waiter.holders.observe(holder, waiter.since, end);
            }
        }
    }
}

struct Contention {
    kind: AccessKind,
    at: Instant,
    at_ms: u64,
    wait: Duration,
    holders: TopHolders,
}

struct Entry {
    label: Label,
    touched: Instant,
    count: u64,
    total: Duration,
    max: Duration,
    wait_total: Duration,
    wait_max: Duration,
    recent: [Option<SlowSample>; RECENT_CAPACITY],
    last_warn: Option<SlowSample>,
    last_error: Option<SlowSample>,
    last_log: Option<Instant>,
    contention: Option<Contention>,
}
impl Entry {
    fn new(label: Label, now: Instant) -> Self {
        Self {
            label,
            touched: now,
            count: 0,
            total: Duration::ZERO,
            max: Duration::ZERO,
            wait_total: Duration::ZERO,
            wait_max: Duration::ZERO,
            recent: [None; RECENT_CAPACITY],
            last_warn: None,
            last_error: None,
            last_log: None,
            contention: None,
        }
    }
    fn slow(&mut self, duration: Duration, kind: AccessKind, wait: bool, now: Instant) {
        if duration <= SLOW {
            return;
        }
        let sample = SlowSample {
            duration,
            kind,
            wait,
            at: now,
            at_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .min(u64::MAX as u128) as u64,
        };
        // Threads may finish in one order and acquire the aggregate mutex in
        // another. Retain by completion time, not mutex-acquisition order.
        let (index, oldest) = self
            .recent
            .iter()
            .enumerate()
            .min_by_key(|(_, sample)| sample.map(|s| s.at))
            .unwrap();
        if oldest.is_none_or(|s| s.at <= now) {
            self.recent[index] = Some(sample);
        }
        if duration > WARN && self.last_warn.is_none_or(|s| s.at <= now) {
            self.last_warn = Some(sample);
        }
        if duration > ERROR && self.last_error.is_none_or(|s| s.at <= now) {
            self.last_error = Some(sample);
        }
    }
}

struct Table {
    entries: Vec<Entry>,
    index: [u16; INDEX_CAPACITY],
    #[cfg(any(test, feature = "test-support"))]
    enabled: bool,
}
impl Table {
    #[cfg(any(test, feature = "test-support"))]
    fn clear(&mut self) {
        self.entries.clear();
        self.index.fill(0);
    }

    fn entry(&mut self, label: Label, now: Instant) -> &mut Entry {
        let mut slot = label.hash as usize % INDEX_CAPACITY;
        while self.index[slot] != 0 {
            let i = self.index[slot] as usize - 1;
            if self.entries[i].label == label {
                return &mut self.entries[i];
            }
            slot = (slot + 1) % INDEX_CAPACITY;
        }
        let i = if self.entries.len() < LABEL_CAPACITY {
            self.entries.push(Entry::new(label, now));
            let i = self.entries.len() - 1;
            self.index[slot] = i as u16 + 1;
            i
        } else {
            let i = self
                .entries
                .iter()
                .enumerate()
                .min_by_key(|(_, e)| e.touched)
                .unwrap()
                .0;
            self.entries[i] = Entry::new(label, now);
            // Rebuild the small open-addressed index after eviction, avoiding
            // tombstones and heap allocation even when label churn is high.
            self.index.fill(0);
            for (i, entry) in self.entries.iter().enumerate() {
                let mut slot = entry.label.hash as usize % INDEX_CAPACITY;
                while self.index[slot] != 0 {
                    slot = (slot + 1) % INDEX_CAPACITY;
                }
                self.index[slot] = i as u16 + 1;
            }
            i
        };
        &mut self.entries[i]
    }
}

pub(crate) struct AccessTiming {
    table: Mutex<Table>,
    connections: [Mutex<Connections>; 2],
    #[cfg(feature = "test-support")]
    max_writer_hold_ns: std::sync::atomic::AtomicU64,
    #[cfg(feature = "test-support")]
    controlled_read: std::sync::OnceLock<Mutex<Option<(Label, Duration)>>>,
}

#[cfg(feature = "test-support")]
thread_local! {
    static WRITERS_ON_THREAD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
impl AccessTiming {
    /// The table reserves room for every label it can hold when the store opens,
    /// and each entry carries its recent samples inline.
    pub(crate) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("store.access_timing", &self.table, |table, _| {
            let room = table.entries.capacity() * std::mem::size_of::<Entry>();
            (
                table.entries.len(),
                prefrontal_core::held_memory::allocation(room),
            )
        });
    }
}

impl Default for AccessTiming {
    fn default() -> Self {
        Self {
            table: Mutex::new(Table {
                entries: Vec::with_capacity(LABEL_CAPACITY),
                index: [0; INDEX_CAPACITY],
                #[cfg(any(test, feature = "test-support"))]
                enabled: true,
            }),
            connections: std::array::from_fn(|_| Mutex::new(Connections::default())),
            #[cfg(feature = "test-support")]
            max_writer_hold_ns: Default::default(),
            #[cfg(feature = "test-support")]
            controlled_read: Default::default(),
        }
    }
}

#[cfg(feature = "test-support")]
impl crate::AlfonsoCoreStore {
    /// Discard earlier measurements and replace wall-clock store timing with one
    /// execution sample from the first completed read that acquired a connection
    /// under `label`. Set this once on a test store before issuing requests.
    pub fn set_controlled_store_read_timing_for_test(&self, label: &str, execution: Duration) {
        let timing = &self.access_timing;
        let mut table = timing.table.lock().unwrap_or_else(|e| e.into_inner());
        assert!(
            timing
                .controlled_read
                .set(Mutex::new(Some((Label::new(label), execution))))
                .is_ok(),
            "controlled store timing may only be set once"
        );
        table.clear();
    }

    /// Take the longest completed writer checkout since the last call. Unlike
    /// slow-access findings, this includes sub-threshold holds and excludes wait.
    pub fn take_max_writer_hold_for_rehearsal(&self) -> Duration {
        Duration::from_nanos(
            self.access_timing
                .max_writer_hold_ns
                .swap(0, std::sync::atomic::Ordering::Relaxed),
        )
    }
}

impl AccessTiming {
    fn connections(&self, kind: AccessKind) -> &Mutex<Connections> {
        &self.connections[match kind {
            AccessKind::Write => 0,
            AccessKind::Read => 1,
        }]
    }

    pub(crate) fn start_named(&self, label: &str, kind: AccessKind) -> AccessTimer<'_> {
        AccessTimer {
            timing: self,
            label: Label::new(label),
            kind,
            start: Instant::now(),
            acquired: None,
            connection: None,
            held_by: TopHolders::default(),
            call_writer_wait: None,
            ask_writer_step: None,
        }
    }

    pub(crate) fn start_connection_named(&self, label: &str, kind: AccessKind) -> AccessTimer<'_> {
        let mut timer = self.start_named(label, kind);
        timer.track_connection();
        timer
    }

    #[track_caller]
    pub(crate) fn start<F>(&self, kind: AccessKind) -> AccessTimer<'_> {
        let operation = std::any::type_name::<F>().trim_end_matches("::{{closure}}");
        let site = operation.rsplit("::").next().unwrap_or(operation);
        let location = std::panic::Location::caller();
        let (label, ask_writer_step) =
            prefrontal_core::write_ledger::with_current_store_label(|label| {
                // Consult recovery also drives spec campaigns. Its owner label
                // alone hides which store operation held the writer. The inbox
                // owner label likewise hides which read delayed its pass.
                // Keep explicit child labels intact.
                let label_key = match (kind, label) {
                    (AccessKind::Write, Some(scope @ "consult_recovery"))
                    | (AccessKind::Read, Some(scope @ "inbox_scheduler")) => {
                        Label::with_site(scope, ":", site)
                    }
                    // A work call opens several independent read snapshots. Name
                    // the store method that used this one, not just the tool action.
                    (AccessKind::Read, Some(scope))
                        if scope.starts_with("tool_call.work:") && !scope.contains(" > ") =>
                    {
                        Label::with_site(scope, " > ", site)
                    }
                    _ => Label::new(label.unwrap_or(operation)),
                };
                let ask_writer_step = kind == AccessKind::Write
                    && label
                        .is_some_and(|label| label == "tool_call.ask" || label.starts_with("ask."));
                (label_key, ask_writer_step)
            });
        let mut timer = AccessTimer {
            timing: self,
            label,
            kind,
            start: Instant::now(),
            acquired: None,
            connection: None,
            held_by: TopHolders::default(),
            call_writer_wait: None,
            ask_writer_step: ask_writer_step.then_some((site, location)),
        };
        timer.track_connection();
        timer
    }

    fn record(
        &self,
        label: Label,
        kind: AccessKind,
        wait: Duration,
        execution: Duration,
        now: Instant,
        held_by: TopHolders,
    ) {
        #[cfg(feature = "test-support")]
        if std::env::var_os("WRITER_HOLDER_STEPS").is_some() {
            eprintln!(
                "store_step label={:?} kind={} hold_us={} wait_us={}",
                label.as_str(),
                kind.as_str(),
                execution.as_micros(),
                wait.as_micros()
            );
        }
        let log = {
            let mut table = self.table.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(any(test, feature = "test-support"))]
            if !table.enabled {
                return;
            }
            let entry = table.entry(label, now);
            entry.touched = entry.touched.max(now);
            entry.count = entry.count.saturating_add(1);
            entry.total = entry.total.saturating_add(execution);
            entry.max = entry.max.max(execution);
            entry.wait_total = entry.wait_total.saturating_add(wait);
            entry.wait_max = entry.wait_max.max(wait);
            entry.slow(wait, kind, true, now);
            entry.slow(execution, kind, false, now);
            let log = wait.max(execution) > LOG_THRESHOLD
                && entry
                    .last_log
                    .is_none_or(|last| now.saturating_duration_since(last) >= LOG_INTERVAL);
            if log {
                entry.last_log = Some(now);
            }
            log
        };
        if log {
            eprintln!(
                "slow_store_access label={:?} kind={} execution_ms={} wait_ms={} held_by={held_by:?}",
                label.as_str(),
                kind.as_str(),
                execution.as_millis(),
                wait.as_millis()
            );
        }
    }

    pub(crate) fn findings(&self) -> Vec<AccessSnapshot> {
        self.findings_at(Instant::now())
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn call_count(&self, label: &str) -> u64 {
        self.table
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .iter()
            .find(|entry| entry.label.as_str() == label)
            .map_or(0, |entry| entry.count)
    }

    #[cfg(test)]
    pub(crate) fn totals_for_probe(&self) -> Vec<(String, u64, Duration, Duration)> {
        self.table
            .lock()
            .unwrap()
            .entries
            .iter()
            .map(|e| (e.label.as_str().to_owned(), e.count, e.total, e.max))
            .collect()
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn writer_is_held() -> bool {
        WRITERS_ON_THREAD.with(|held| held.get() != 0)
    }

    fn findings_at(&self, now: Instant) -> Vec<AccessSnapshot> {
        let table = self.table.lock().unwrap_or_else(|e| e.into_inner());
        let in_window = |s: &SlowSample| now.saturating_duration_since(s.at) <= WINDOW;
        table
            .entries
            .iter()
            .filter_map(|e| {
                let slow_total = e
                    .recent
                    .iter()
                    .flatten()
                    .filter(|s| in_window(s))
                    .fold(Duration::ZERO, |sum, s| sum.saturating_add(s.duration));
                let error =
                    e.last_error.as_ref().is_some_and(in_window) || slow_total > TOTAL_ERROR;
                if !error && !e.last_warn.as_ref().is_some_and(in_window) {
                    return None;
                }
                let mut samples: Vec<SlowSample> = Vec::with_capacity(5);
                for sample in e.recent.iter().flatten().filter(|s| in_window(s)) {
                    let i = samples.partition_point(|s| s.at > sample.at);
                    if i < 3 {
                        samples.insert(i, *sample);
                        samples.truncate(3);
                    }
                }
                // Keep threshold evidence even if a burst displaced it from the
                // three latest slow samples. The returned snapshot has at most 5 samples.
                for sample in [e.last_warn, e.last_error]
                    .into_iter()
                    .flatten()
                    .filter(in_window)
                {
                    if !samples
                        .iter()
                        .any(|s| s.at == sample.at && s.wait == sample.wait)
                    {
                        samples.push(sample);
                    }
                }
                Some(AccessSnapshot {
                    label: e.label.as_str().to_owned(),
                    label_hash: e.label.hash,
                    count: e.count,
                    total: e.total,
                    max: e.max,
                    wait_total: e.wait_total,
                    wait_max: e.wait_max,
                    slow_total,
                    error,
                    samples,
                    contention: e
                        .contention
                        .as_ref()
                        .filter(|c| now.saturating_duration_since(c.at) <= WINDOW)
                        .map(|c| {
                            let mut holders: Vec<_> = c
                                .holders
                                .0
                                .iter()
                                .flatten()
                                .map(|h| HolderSnapshot {
                                    label: h.label.as_str().to_owned(),
                                    duration: h.duration,
                                })
                                .collect();
                            holders.sort_by_key(|h| std::cmp::Reverse(h.duration));
                            ContentionSnapshot {
                                kind: c.kind,
                                at_ms: c.at_ms,
                                wait: c.wait,
                                holders,
                            }
                        }),
                })
            })
            .collect()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn set_enabled(&self, enabled: bool) {
        let mut table = self.table.lock().unwrap_or_else(|e| e.into_inner());
        table.enabled = enabled;
        if !enabled {
            table.clear();
        }
    }
}

pub(crate) struct AccessTimer<'a> {
    timing: &'a AccessTiming,
    label: Label,
    kind: AccessKind,
    start: Instant,
    acquired: Option<Instant>,
    connection: Option<u64>,
    held_by: TopHolders,
    call_writer_wait: Option<WriterWaitTiming>,
    ask_writer_step: Option<(&'static str, &'static std::panic::Location<'static>)>,
}
impl<'a> AccessTimer<'a> {
    fn track_connection(&mut self) {
        if self.kind == AccessKind::Write {
            self.call_writer_wait = CALL_WRITER_WAIT.with(|current| current.borrow().clone());
        }
        self.connection = Some(
            self.timing
                .connections(self.kind)
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .start(self.start),
        );
    }

    pub(crate) fn acquired(&mut self) {
        self.acquired = Some(Instant::now());
    }

    /// Only real checkouts register holders; timers for query subgroups do not.
    /// The guard leaves before the backend unlocks, including on errors/panics.
    pub(crate) fn connection_acquired(&mut self) -> HeldConnection<'a> {
        self.acquired();
        let now = self.acquired.unwrap();
        let id = self.connection.take().expect("connection timer");
        let mut connections = self
            .timing
            .connections(self.kind)
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.held_by = connections.finish_wait(id, self.start, now);
        #[cfg(feature = "test-support")]
        if matches!(self.kind, AccessKind::Write) {
            WRITERS_ON_THREAD.with(|held| held.set(held.get() + 1));
        }
        if connections.holders.len() < MAX_HOLDERS {
            connections.holders.push(Holder {
                id,
                label: self.label,
                since: now,
            });
        }
        HeldConnection {
            timing: self.timing,
            kind: self.kind,
            id,
            #[cfg(feature = "test-support")]
            acquired: now,
        }
    }
}

pub(crate) struct HeldConnection<'a> {
    timing: &'a AccessTiming,
    kind: AccessKind,
    id: u64,
    #[cfg(feature = "test-support")]
    acquired: Instant,
}

impl Drop for HeldConnection<'_> {
    fn drop(&mut self) {
        let end = Instant::now();
        #[cfg(feature = "test-support")]
        if matches!(self.kind, AccessKind::Write) {
            WRITERS_ON_THREAD.with(|held| held.set(held.get() - 1));
            let nanos = end.duration_since(self.acquired).as_nanos();
            self.timing.max_writer_hold_ns.fetch_max(
                nanos.min(u64::MAX as u128) as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        self.timing
            .connections(self.kind)
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release(self.id, end);
    }
}
impl Drop for AccessTimer<'_> {
    fn drop(&mut self) {
        let end = Instant::now();
        let acquired = self.acquired.unwrap_or(end);
        let hold = end.saturating_duration_since(acquired);
        if hold > ASK_WRITER_WARN {
            if let Some((step, location)) = self.ask_writer_step {
                eprintln!(
                    "[prefrontal] slow writer hold on the ask path: label={} step={step} site={location} hold_ms={}",
                    self.label.as_str(),
                    hold.as_millis()
                );
            }
        }
        if let Some(timing) = &self.call_writer_wait {
            timing.record(acquired.saturating_duration_since(self.start));
        }
        if let Some(id) = self.connection.take() {
            // Pool exhaustion can time out without ever entering the closure.
            self.held_by = self
                .timing
                .connections(self.kind)
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .finish_wait(id, self.start, end);
        }
        #[cfg(feature = "test-support")]
        if let Some(controlled_read) = self.timing.controlled_read.get() {
            if self.kind == AccessKind::Read && self.acquired.is_some() {
                let measurement = controlled_read
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take_if(|(label, _)| *label == self.label);
                if let Some((_, execution)) = measurement {
                    self.timing.record(
                        self.label,
                        self.kind,
                        Duration::ZERO,
                        execution,
                        end,
                        self.held_by,
                    );
                }
            }
            return;
        }
        self.timing.record(
            self.label,
            self.kind,
            acquired.saturating_duration_since(self.start),
            hold,
            end,
            self.held_by,
        );
        if acquired.saturating_duration_since(self.start) > SLOW
            && self.held_by.0.iter().any(Option::is_some)
        {
            let mut table = self.timing.table.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(any(test, feature = "test-support"))]
            if !table.enabled {
                return;
            }
            let entry = table.entry(self.label, end);
            if entry.contention.as_ref().is_none_or(|c| c.at <= end) {
                entry.contention = Some(Contention {
                    kind: self.kind,
                    at: end,
                    at_ms: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis()
                        .min(u64::MAX as u128) as u64,
                    wait: acquired.saturating_duration_since(self.start),
                    holders: self.held_by,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn simulated_connection_wait(timing: &AccessTiming, kind: AccessKind, wait_ms: u64) {
        let mut timer = timing.start_connection_named("call_wait_test", kind);
        timer.start = Instant::now() - Duration::from_secs(1);
        timer.acquired = Some(timer.start + Duration::from_millis(wait_ms));
    }

    #[test]
    fn writer_wait_scope_is_per_poll_and_excludes_readers_and_subgroups() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};
        let access = AccessTiming::default();
        let first = WriterWaitTiming::default();
        let second = WriterWaitTiming::default();
        let mut calls = 0;
        let mut scoped = Box::pin(first.scope(std::future::poll_fn(|_| {
            calls += 1;
            simulated_connection_wait(&access, AccessKind::Write, 7);
            simulated_connection_wait(&access, AccessKind::Read, 30);
            let mut subgroup = access.start_named("not_a_connection", AccessKind::Write);
            subgroup.start = Instant::now() - Duration::from_secs(1);
            subgroup.acquired = Some(subgroup.start + Duration::from_millis(40));
            if calls == 1 {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(scoped.as_mut().poll(&mut cx).is_pending());
        assert_eq!(first.elapsed(), Duration::from_millis(7));
        simulated_connection_wait(&access, AccessKind::Write, 100);
        let mut other = Box::pin(second.scope(async {
            simulated_connection_wait(&access, AccessKind::Write, 11);
        }));
        assert!(other.as_mut().poll(&mut cx).is_ready());
        assert!(scoped.as_mut().poll(&mut cx).is_ready());
        assert_eq!(first.elapsed(), Duration::from_millis(14));
        assert_eq!(second.elapsed(), Duration::from_millis(11));
        simulated_connection_wait(&access, AccessKind::Write, 200);
        assert_eq!(first.elapsed(), Duration::from_millis(14));
        assert_eq!(second.elapsed(), Duration::from_millis(11));
    }
    use crate::dev_descriptor;

    fn record(timing: &AccessTiming, label: &str, duration_ms: u64, wait: bool, now: Instant) {
        let duration = Duration::from_millis(duration_ms);
        timing.record(
            Label::new(label),
            AccessKind::Read,
            if wait { duration } else { Duration::ZERO },
            if wait { Duration::ZERO } else { duration },
            now,
            TopHolders::default(),
        );
    }

    #[test]
    fn slow_store_access_thresholds_window_and_wait() {
        let timing = AccessTiming::default();
        let now = Instant::now();
        record(&timing, "boundary", 1_000, false, now);
        assert!(timing.findings_at(now).is_empty());
        record(&timing, "warn", 1_001, false, now);
        record(&timing, "error", 10_001, false, now);
        record(&timing, "wait", 10_001, true, now);
        let findings = timing.findings_at(now);
        assert_eq!(findings.len(), 3);
        let warn = findings.iter().find(|s| s.label == "warn").unwrap();
        assert!(!warn.error);
        let error = findings.iter().find(|s| s.label == "error").unwrap();
        assert!(error.error);
        let wait = findings.iter().find(|s| s.label == "wait").unwrap();
        assert!(wait.error);
        assert_eq!(wait.max, Duration::ZERO);
        assert_eq!(wait.wait_max, Duration::from_millis(10_001));
        assert!(wait.samples[0].wait);
        assert!(timing
            .findings_at(now + WINDOW + Duration::from_nanos(1))
            .is_empty());
    }

    #[test]
    fn slow_store_access_sum_survives_sample_rollover() {
        let timing = AccessTiming::default();
        let now = Instant::now();
        for _ in 0..120 {
            record(&timing, "sum", 500, false, now);
        }
        assert!(timing.findings_at(now).is_empty());
        for _ in 0..119 {
            record(&timing, "sum", 501, false, now);
        }
        assert!(timing.findings_at(now).is_empty());
        record(&timing, "sum", 501, false, now);
        let findings = timing.findings_at(now);
        assert!(findings[0].error);
        assert_eq!(findings[0].count, 240);
        assert_eq!(findings[0].samples.len(), 3);
        for _ in 0..1_000 {
            record(&timing, "sum", 501, false, now);
        }
        assert!(timing.findings_at(now)[0].error);
        record(&timing, "severe", 10_001, false, now);
        for _ in 0..1_000 {
            record(&timing, "severe", 501, false, now + Duration::from_secs(1));
        }
        let findings = timing.findings_at(now + WINDOW);
        assert!(findings.iter().find(|f| f.label == "severe").unwrap().error);
    }

    #[test]
    fn slow_store_access_label_table_is_bounded_and_evicts_oldest() {
        let timing = AccessTiming::default();
        let now = Instant::now();
        for i in 0..LABEL_CAPACITY + 10 {
            record(
                &timing,
                &format!("op.{i}"),
                1_001,
                false,
                now + Duration::from_millis(i as u64),
            );
        }
        assert_eq!(timing.table.lock().unwrap().entries.len(), LABEL_CAPACITY);
        let findings = timing.findings_at(now + Duration::from_secs(1));
        assert_eq!(findings.len(), LABEL_CAPACITY);
        assert!(!findings.iter().any(|f| f.label == "op.0"));
        assert!(findings.iter().any(|f| f.label == "op.265"));
        record(
            &timing,
            "op.265",
            1_001,
            false,
            now + Duration::from_secs(1),
        );
        assert_eq!(
            timing
                .findings_at(now + Duration::from_secs(1))
                .iter()
                .find(|f| f.label == "op.265")
                .unwrap()
                .count,
            2
        );
    }

    #[test]
    fn slow_store_access_times_real_read_and_disabled_control() {
        let scratch = crate::ScratchDir::new("slow-store-read");
        let store = crate::open_migrated_for_tests(&dev_descriptor(
            "slow-store-read",
            scratch.join("core.sqlite").to_string_lossy(),
        ))
        .unwrap();
        prefrontal_core::write_ledger::with_store_label("wire.slow.read", || {
            store
                .with_read(|_| {
                    std::thread::sleep(Duration::from_millis(1_050));
                    Ok(())
                })
                .unwrap();
        });
        let findings = store.slow_store_access();
        let finding = findings
            .iter()
            .find(|f| f.label == "wire.slow.read")
            .unwrap();
        assert!(!finding.error);
        assert_eq!(finding.count, 1);
        assert!(finding.samples[0].duration > WARN);
        assert!(!finding.samples[0].wait);
        store.access_timing.set_enabled(false);
        prefrontal_core::write_ledger::with_store_label("wire.disabled", || {
            store
                .with_read(|_| {
                    std::thread::sleep(Duration::from_millis(1_050));
                    Ok(())
                })
                .unwrap();
        });
        assert!(!store
            .slow_store_access()
            .iter()
            .any(|f| f.label == "wire.disabled"));
    }

    #[test]
    fn slow_store_access_falls_back_to_store_function_name() {
        let timing = AccessTiming::default();
        fn named_store_operation(timing: &AccessTiming) {
            fn timer_for_closure<F: FnOnce()>(timing: &AccessTiming, _: F) -> AccessTimer<'_> {
                timing.start::<F>(AccessKind::Write)
            }
            let timer = timer_for_closure(timing, || {});
            assert!(timer.label.as_str().contains("named_store_operation"));
            assert!(!timer.label.as_str().ends_with("{{closure}}"));
        }
        named_store_operation(&timing);
    }

    fn timer_for_closure<F: FnOnce()>(
        timing: &AccessTiming,
        kind: AccessKind,
        _: F,
    ) -> AccessTimer<'_> {
        timing.start::<F>(kind)
    }

    #[test]
    fn consult_recovery_writer_labels_name_each_store_method() {
        fn first_store_method(timing: &AccessTiming) -> Label {
            timer_for_closure(timing, AccessKind::Write, || {}).label
        }
        fn second_store_method(timing: &AccessTiming) -> Label {
            timer_for_closure(timing, AccessKind::Write, || {}).label
        }
        let timing = AccessTiming::default();
        prefrontal_core::write_ledger::with_store_label("consult_recovery", || {
            assert_eq!(
                first_store_method(&timing).as_str(),
                "consult_recovery:first_store_method"
            );
            assert_eq!(
                second_store_method(&timing).as_str(),
                "consult_recovery:second_store_method"
            );
            assert_eq!(
                timer_for_closure(&timing, AccessKind::Read, || {})
                    .label
                    .as_str(),
                "consult_recovery"
            );
            prefrontal_core::write_ledger::with_store_label("consult_recovery:explicit", || {
                assert_eq!(
                    first_store_method(&timing).as_str(),
                    "consult_recovery:explicit"
                );
            });
            assert_eq!(
                prefrontal_core::write_ledger::current_store_label().as_deref(),
                Some("consult_recovery")
            );
        });
    }

    #[test]
    fn inbox_scheduler_read_labels_name_each_store_method() {
        fn pending_admissions(timing: &AccessTiming) -> Label {
            timer_for_closure(timing, AccessKind::Read, || {}).label
        }
        fn expired_receipts(timing: &AccessTiming) -> Label {
            timer_for_closure(timing, AccessKind::Read, || {}).label
        }
        let timing = AccessTiming::default();
        prefrontal_core::write_ledger::with_store_label("inbox_scheduler", || {
            assert_eq!(
                pending_admissions(&timing).as_str(),
                "inbox_scheduler:pending_admissions"
            );
            assert_eq!(
                expired_receipts(&timing).as_str(),
                "inbox_scheduler:expired_receipts"
            );
            assert_eq!(
                timer_for_closure(&timing, AccessKind::Write, || {})
                    .label
                    .as_str(),
                "inbox_scheduler"
            );
            prefrontal_core::write_ledger::with_store_label("inbox_scheduler:schedule", || {
                assert_eq!(
                    pending_admissions(&timing).as_str(),
                    "inbox_scheduler:schedule"
                );
            });
        });
    }

    #[test]
    fn slow_work_reads_name_the_store_method() {
        fn session_scope_for_ref(timing: &AccessTiming) -> AccessTimer<'_> {
            timer_for_closure(timing, AccessKind::Read, || {})
        }
        let timing = AccessTiming::default();
        prefrontal_core::write_ledger::with_store_label("tool_call.work:prompt", || {
            let mut read = session_scope_for_ref(&timing);
            read.start -= LOG_THRESHOLD + Duration::from_millis(1);
            read.acquired = Some(read.start);
            drop(read);
            let findings = timing.findings();
            assert_eq!(findings.len(), 1);
            assert_eq!(
                findings[0].label,
                "tool_call.work:prompt > session_scope_for_ref"
            );
            assert_eq!(
                timer_for_closure(&timing, AccessKind::Write, || {})
                    .label
                    .as_str(),
                "tool_call.work:prompt"
            );
        });
    }

    #[test]
    fn scoped_site_labels_clip_at_utf8_boundaries() {
        let label = Label::with_site("consult_recovery", ":", &"é".repeat(LABEL_BYTES));
        assert!(label.as_str().starts_with("consult_recovery:"));
        assert!(label.len <= LABEL_BYTES);
    }
}

#[cfg(test)]
mod contention_tests {
    use super::*;

    #[test]
    fn slow_store_access_holder_labels_and_overlap_fit_on_one_line() {
        let holders = TopHolders([
            Some(HeldBy {
                label: Label::new("startup::index\nprobe"),
                duration: Duration::from_millis(32_096),
            }),
            None,
            Some(HeldBy {
                label: Label::new("other.write"),
                duration: Duration::from_millis(12),
            }),
        ]);
        assert_eq!(
            format!("held_by={holders:?}"),
            r#"held_by=[("startup::index\nprobe", 32096), ("other.write", 12)]"#
        );
    }

    #[test]
    fn slow_store_access_log_is_rate_limited_per_label() {
        let timing = AccessTiming::default();
        let now = Instant::now();
        let record = |label, duration, at| {
            timing.record(
                Label::new(label),
                AccessKind::Write,
                Duration::ZERO,
                Duration::from_millis(duration),
                at,
                TopHolders::default(),
            )
        };
        record("op.a", 2_000, now);
        assert!(timing.table.lock().unwrap().entries[0].last_log.is_none());
        record("op.a", 2_001, now);
        assert_eq!(timing.table.lock().unwrap().entries[0].last_log, Some(now));
        record("op.a", 2_001, now + LOG_INTERVAL - Duration::from_nanos(1));
        assert_eq!(timing.table.lock().unwrap().entries[0].last_log, Some(now));
        record("op.b", 2_001, now);
        assert_eq!(timing.table.lock().unwrap().entries[1].last_log, Some(now));
        record("op.a", 2_001, now + LOG_INTERVAL);
        assert_eq!(
            timing.table.lock().unwrap().entries[0].last_log,
            Some(now + LOG_INTERVAL)
        );
    }

    #[test]
    fn slow_store_access_separates_connection_wait_from_write_execution() {
        let scratch = crate::ScratchDir::new("slow-store-contention");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "slow-store-contention",
            scratch.join("core.sqlite").to_string_lossy(),
        ))
        .unwrap();
        // Hold the writer gate before the timed call starts, so the queued
        // transaction's closure itself is fast and only its wait is slow.
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let gate = store.write_ledger_gate.lock().unwrap();
            scope.spawn(|| {
                prefrontal_core::write_ledger::with_store_label("queued.write", || {
                    ready_tx.send(()).unwrap();
                    store.with_conn(|_| Ok(())).unwrap();
                });
            });
            ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            std::thread::sleep(Duration::from_millis(1_100));
            drop(gate);
        });
        let findings = store.slow_store_access();
        let finding = findings.iter().find(|f| f.label == "queued.write").unwrap();
        assert!(finding.wait_max > WARN);
        assert!(finding
            .samples
            .iter()
            .any(|s| s.wait && s.kind == AccessKind::Write));
        assert!(!finding.error);
    }
}

#[cfg(test)]
mod completion_order_tests {
    use super::*;

    #[test]
    fn slow_store_access_retains_newest_completions_when_recorded_out_of_order() {
        let timing = AccessTiming::default();
        let now = Instant::now();
        for _ in 0..RECENT_CAPACITY {
            timing.record(
                Label::new("concurrent"),
                AccessKind::Read,
                Duration::ZERO,
                Duration::from_millis(601),
                now + Duration::from_secs(1),
                TopHolders::default(),
            );
        }
        for _ in 0..RECENT_CAPACITY {
            timing.record(
                Label::new("concurrent"),
                AccessKind::Read,
                Duration::ZERO,
                Duration::from_millis(501),
                now,
                TopHolders::default(),
            );
        }
        let findings = timing.findings_at(now + WINDOW + Duration::from_millis(500));
        assert_eq!(findings.len(), 1);
        assert!(findings[0].error);
        assert_eq!(
            findings[0].slow_total,
            Duration::from_millis(601 * RECENT_CAPACITY as u64)
        );
        assert!(findings[0]
            .samples
            .iter()
            .all(|s| s.duration == Duration::from_millis(601)));
    }
}

#[cfg(test)]
mod named_group_tests {
    use super::*;

    #[test]
    fn group_timer_names_survive_an_enclosing_operation_label() {
        let timing = AccessTiming::default();
        prefrontal_core::write_ledger::with_store_label("fleet.status_watch", || {
            let mut timer = timing.start_named("read_fleet_status:board", AccessKind::Read);
            timer.acquired();
            assert_eq!(timer.label.as_str(), "read_fleet_status:board");
            assert_eq!(timer.kind, AccessKind::Read);
            assert!(timer.acquired.is_some());
            assert_eq!(
                prefrontal_core::write_ledger::current_store_label().as_deref(),
                Some("fleet.status_watch")
            );
        });
    }
}

#[cfg(test)]
mod holder_tests {
    use super::*;

    #[cfg(feature = "test-support")]
    #[test]
    fn writer_boundary_probe_uses_connection_holders_not_query_timers() {
        let timing = AccessTiming::default();
        assert!(!AccessTiming::writer_is_held());
        let _query = timing.start_named("render", AccessKind::Write);
        assert!(!AccessTiming::writer_is_held());
        let mut timer = timing.start_connection_named("prompt", AccessKind::Write);
        let held = timer.connection_acquired();
        assert!(AccessTiming::writer_is_held());
        drop(held);
        assert!(!AccessTiming::writer_is_held());
        let mut timer = timing.start_connection_named("prompt-read", AccessKind::Read);
        let _held = timer.connection_acquired();
        assert!(!AccessTiming::writer_is_held());
    }

    #[test]
    fn slow_store_access_retains_released_holders_across_handoffs_and_churn() {
        let start = Instant::now();
        let mut connections = Connections::default();
        let waiter = connections.start(start);
        connections.holders.push(Holder {
            id: 999,
            label: Label::new("long.holder"),
            since: start - Duration::from_secs(1),
        });
        connections.release(999, start + Duration::from_millis(800));
        // A long holder must survive a burst of short checkouts before the
        // waiter is scheduled, so its longest overlap remains in the evidence.
        for id in 0..1_000 {
            connections.holders.push(Holder {
                id,
                label: Label::new("short.holder"),
                since: start + Duration::from_millis(800),
            });
            connections.release(id, start + Duration::from_millis(801));
        }
        let top = connections.finish_wait(waiter, start, start + Duration::from_millis(1_100));
        let long = top
            .0
            .iter()
            .flatten()
            .find(|h| h.label.as_str() == "long.holder")
            .unwrap();
        assert_eq!(long.duration, Duration::from_millis(800));
        assert!(connections.waiting.is_empty());
    }

    #[test]
    fn slow_store_access_timeout_attributes_live_holders_and_cleans_up_waiter() {
        let timing = AccessTiming::default();
        let mut holder = timing.start_connection_named("reader.holder", AccessKind::Read);
        let held = holder.connection_acquired();
        let mut waiter = timing.start_connection_named("reader.timeout", AccessKind::Read);
        // Backdate only telemetry, so the timeout path is tested without a sleep.
        waiter.start -= Duration::from_millis(1_100);
        drop(waiter);
        let findings = timing.findings();
        let evidence = findings
            .iter()
            .find(|f| f.label == "reader.timeout")
            .unwrap()
            .contention
            .as_ref()
            .unwrap();
        assert_eq!(evidence.kind, AccessKind::Read);
        assert_eq!(evidence.holders[0].label, "reader.holder");
        assert!(timing
            .connections(AccessKind::Read)
            .lock()
            .unwrap()
            .waiting
            .is_empty());
        assert!(timing
            .connections(AccessKind::Write)
            .lock()
            .unwrap()
            .holders
            .is_empty());
        drop(held);
        assert!(timing
            .connections(AccessKind::Read)
            .lock()
            .unwrap()
            .holders
            .is_empty());
    }

    #[test]
    fn query_group_timers_are_not_connection_holders() {
        let timing = AccessTiming::default();
        let mut group = timing.start_named("fleet.subquery", AccessKind::Read);
        group.acquired();
        assert!(timing
            .connections(AccessKind::Read)
            .lock()
            .unwrap()
            .holders
            .is_empty());
        assert!(timing
            .connections(AccessKind::Read)
            .lock()
            .unwrap()
            .waiting
            .is_empty());
    }
}
