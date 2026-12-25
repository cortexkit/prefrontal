//! Shared observations stamped by subscription controls. Fresh reads bypass reuse
//! when a completion, failure or other settling decision needs independent evidence.

use super::{
    LlmRunnerReadPage, LlmRunnerStatusSnapshot, LlmRunnerStreamCursor, LlmRunnerSubscriptionEvent,
};
use crate::bus::broca_run_events::RunViewsPort;
use prefrontal_core::manager::canonical::CanonicalMessage;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::{Duration, Instant};

const MAX_VIEWS: usize = 256;
const MAX_BYTES: usize = 16 * 1024 * 1024;
pub(super) const MAX_OBSERVATION_BYTES: usize = 1024 * 1024;
const PROBE_AFTER: Duration = Duration::from_secs(30);

tokio::task_local! { static FRESH: bool; }

pub async fn fresh<F: Future>(future: F) -> F::Output {
    FRESH.scope(true, future).await
}

pub fn is_fresh() -> bool {
    FRESH.try_with(|fresh| *fresh).unwrap_or(false)
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
struct Stamp {
    count: u64,
    generation: u64,
}

#[derive(Default)]
struct StreamState {
    stamp: Stamp,
    cursor: Option<LlmRunnerStreamCursor>,
    connected: bool,
    terminal: bool,
    tools: BTreeSet<String>,
    last_used: Option<Instant>,
    observation: Option<prefrontal_core::harness::HarnessRunObservation>,
}

struct Charge {
    total: Arc<AtomicUsize>,
    bytes: usize,
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.total.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

struct Cached<T> {
    stamp: Stamp,
    at: Instant,
    value: T,
    read_id: u64,
    _charge: Charge,
}

struct Lane<T> {
    gate: tokio::sync::Mutex<()>,
    cached: Mutex<Option<Cached<T>>>,
    reads: AtomicU64,
}
impl<T> Default for Lane<T> {
    fn default() -> Self {
        Self {
            gate: Default::default(),
            cached: Default::default(),
            reads: Default::default(),
        }
    }
}

#[derive(Default)]
struct Cell {
    state: Mutex<StreamState>,
    status: Lane<LlmRunnerStatusSnapshot>,
    /// The flag says whether the transcript is complete, not an outline.
    transcript: Lane<(Arc<Vec<CanonicalMessage>>, Option<String>, bool)>,
    liveness: Lane<(String, u128, i64, Arc<Vec<CanonicalMessage>>)>,
    page: Lane<(u64, Arc<LlmRunnerReadPage>)>,
}

#[derive(Default)]
struct Registry {
    entries: BTreeMap<(String, String), Arc<Cell>>,
}

#[derive(Clone, Default)]
pub struct RunViews {
    registry: Arc<Mutex<Registry>>,
    bytes: Arc<AtomicUsize>,
    clock: Arc<AtomicU64>,
}

impl RunViews {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("runner.run_views", &self.registry, |registry, _| {
            // Each cached observation is charged when it is stored.
            let charged = self.bytes.load(Ordering::Relaxed);
            (registry.entries.len(), charged)
        });
    }
}

pub struct Lease {
    owner: RunViews,
    cell: Arc<Cell>,
    run: String,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.owner
            .registry
            .lock()
            .expect("run views poisoned")
            .entries
            .retain(|_, cell| {
                !(Arc::ptr_eq(cell, &self.cell)
                    && Arc::strong_count(cell) == 2
                    && cell.state.lock().expect("run view poisoned").terminal)
            });
    }
}

impl RunViews {
    pub fn lease(&self, session: &str, run: &str) -> Option<Lease> {
        if session.len() > 1024 || run.len() > 1024 {
            return None;
        }
        let mut registry = self.registry.lock().expect("run views poisoned");
        let key = (session.to_owned(), run.to_owned());
        if !registry.entries.contains_key(&key) && registry.entries.len() == MAX_VIEWS {
            let victim = registry
                .entries
                .iter()
                .filter(|(_, cell)| Arc::strong_count(cell) == 1)
                .min_by_key(|(_, cell)| cell.state.lock().expect("run view poisoned").last_used)
                .map(|(key, _)| key.clone());
            registry.entries.remove(&victim?);
        }
        let cell = Arc::clone(registry.entries.entry(key).or_default());
        cell.state.lock().expect("run view poisoned").last_used = Some(Instant::now());
        Some(Lease {
            owner: self.clone(),
            cell,
            run: run.to_owned(),
        })
    }

    pub fn revision(&self, session: &str) -> u64 {
        self.registry
            .lock()
            .expect("run views poisoned")
            .entries
            .iter()
            .filter(|((key, _), _)| key == session)
            .map(|(_, cell)| {
                cell.state
                    .lock()
                    .expect("run view poisoned")
                    .stamp
                    .generation
            })
            .max()
            .unwrap_or(0)
    }

    /// Transport discontinuities invalidate in-flight reads as well as retained facts.
    pub fn disconnect(&self, session: Option<&str>) {
        let registry = self.registry.lock().expect("run views poisoned");
        for ((key, _), cell) in &registry.entries {
            if session.is_none_or(|session| key == session) {
                let mut state = cell.state.lock().expect("run view poisoned");
                state.connected = false;
                state.stamp.generation = self.clock.fetch_add(1, Ordering::Relaxed) + 1;
                drop(state);
                cell.clear();
            }
        }
    }

    pub fn retire(&self, session: Option<&str>) {
        let mut registry = self.registry.lock().expect("run views poisoned");
        registry.entries.retain(|(key, _), cell| {
            if session.is_none_or(|session| key == session) {
                cell.state.lock().expect("run view poisoned").terminal = true;
                cell.clear();
                Arc::strong_count(cell) > 1
            } else {
                true
            }
        });
    }

    /// Bus headers invalidate facts but cannot say which transcript records the
    /// subscription has consumed.
    pub fn invalidate(&self, session: &str) {
        let registry = self.registry.lock().expect("run views poisoned");
        for ((key, _), cell) in &registry.entries {
            if key == session {
                cell.state
                    .lock()
                    .expect("run view poisoned")
                    .stamp
                    .generation = self.clock.fetch_add(1, Ordering::Relaxed) + 1;
                cell.clear();
            }
        }
    }

    pub fn control(&self, session: &str, event: &LlmRunnerSubscriptionEvent) {
        let run = event.run_id.as_deref();
        // A late frame without a run id may invalidate the current run, but cannot create one.
        let lease = run.and_then(|run| self.lease(session, run));
        let registry = self.registry.lock().expect("run views poisoned");
        for ((key, known_run), cell) in &registry.entries {
            if key != session {
                continue;
            }
            let mut state = cell.state.lock().expect("run view poisoned");
            let Some(cursor) = event.cursor.as_ref() else {
                state.connected = false;
                state.stamp.generation = self.clock.fetch_add(1, Ordering::Relaxed) + 1;
                drop(state);
                cell.clear();
                continue;
            };
            if cursor
                .incarnation
                .as_ref()
                .is_some_and(|id| id.len() > 1024)
                || cursor
                    .digest
                    .as_ref()
                    .is_some_and(|digest| digest.len() > 1024)
            {
                state.connected = false;
                state.stamp.generation = self.clock.fetch_add(1, Ordering::Relaxed) + 1;
                drop(state);
                cell.clear();
                continue;
            }
            let same_incarnation = state
                .cursor
                .as_ref()
                .is_some_and(|old| old.incarnation == cursor.incarnation);
            if same_incarnation
                && state.cursor.as_ref().is_some_and(|old| {
                    (old.wal_seq, old.sub_index) >= (cursor.wal_seq, cursor.sub_index)
                })
            {
                continue;
            }
            state.stamp.generation = self.clock.fetch_add(1, Ordering::Relaxed) + 1;
            state.stamp.count += 1;
            state.cursor = Some(cursor.clone());
            state.connected = cursor.incarnation.is_some();
            if run.is_none()
                && event.run_observation.is_some_and(|observation| {
                    !matches!(
                        observation,
                        prefrontal_core::harness::HarnessRunObservation::Active
                            | prefrontal_core::harness::HarnessRunObservation::Paused
                            | prefrontal_core::harness::HarnessRunObservation::TransformUnavailable
                    )
                })
            {
                state.terminal = true;
            }
            if event.run_start && run.is_some_and(|run| run != known_run) {
                state.terminal = true;
            }
            if run == Some(known_run.as_str()) {
                if event.step_started {
                    state.tools.clear();
                }
                state.observation = event.run_observation.or(state.observation);
                for event in &event.events {
                    if let prefrontal_core::manager::canonical::CanonicalEvent::ToolCall {
                        part_id: Some(id),
                        ..
                    } = event
                    {
                        if state.tools.len() < 256 && id.len() <= 1024 {
                            state.tools.insert(id.clone());
                        }
                    }
                }
                if let Some(result) = &event.tool_result_id {
                    state.tools.remove(result);
                }
                state.terminal |=
                    event.run_observation.is_some_and(|observation| {
                        !matches!(observation,
                    prefrontal_core::harness::HarnessRunObservation::Active
                    | prefrontal_core::harness::HarnessRunObservation::Paused
                    | prefrontal_core::harness::HarnessRunObservation::TransformUnavailable)
                    });
            }
            drop(state);
            cell.clear();
        }
        drop(registry);
        self.registry
            .lock()
            .expect("run views poisoned")
            .entries
            .retain(|_, cell| {
                Arc::strong_count(cell) > 1
                    || !cell.state.lock().expect("run view poisoned").terminal
            });
        drop(lease);
    }
}

impl RunViewsPort for RunViews {
    fn disconnect(&self, session: Option<&str>) {
        self.disconnect(session);
    }

    fn invalidate(&self, session: &str) {
        self.invalidate(session);
    }
}

impl Cell {
    fn clear(&self) {
        self.status
            .cached
            .lock()
            .expect("run status poisoned")
            .take();
        self.transcript
            .cached
            .lock()
            .expect("run transcript poisoned")
            .take();
        self.liveness
            .cached
            .lock()
            .expect("run liveness poisoned")
            .take();
        self.page.cached.lock().expect("run page poisoned").take();
    }
}

impl Lease {
    async fn read<T: Clone, E, F, Fut>(
        &self,
        lane: &Lane<T>,
        load: F,
        reusable: impl Fn(&T) -> bool,
        charge: impl Fn(&T) -> usize,
    ) -> Result<(T, bool), E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        self.read_with_policy(lane, load, reusable, charge, false)
            .await
    }

    async fn read_with_policy<T: Clone, E, F, Fut>(
        &self,
        lane: &Lane<T>,
        mut load: F,
        reusable: impl Fn(&T) -> bool,
        charge: impl Fn(&T) -> usize,
        event_served: bool,
    ) -> Result<(T, bool), E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        // Fresh reads bypass the shared gate and cache instead of borrowing another
        // consumer's observation at a completion or failure decision.
        let _single_flight = if is_fresh() {
            None
        } else {
            Some(lane.gate.lock().await)
        };
        let (stamp, connected, terminal) = {
            let state = self.cell.state.lock().expect("run view poisoned");
            (state.stamp, state.connected, state.terminal)
        };
        if !is_fresh() && (connected || event_served) && !terminal {
            if let Some(cached) = lane
                .cached
                .lock()
                .expect("run observation poisoned")
                .as_ref()
                .filter(|cached| {
                    cached.stamp == stamp
                        && (event_served || cached.at.elapsed() < PROBE_AFTER)
                        && reusable(&cached.value)
                })
            {
                return Ok((cached.value.clone(), true));
            }
        }
        let read_id = lane.reads.fetch_add(1, Ordering::Relaxed) + 1;
        let loaded = load().await;
        {
            let mut cached = lane.cached.lock().expect("run observation poisoned");
            if cached
                .as_ref()
                .is_some_and(|cached| cached.stamp == stamp && cached.read_id <= read_id)
            {
                cached.take();
            }
        }
        let value = loaded?;
        let state = self.cell.state.lock().expect("run view poisoned");
        if state.stamp != stamp {
            return Ok((value, false));
        }
        if reusable(&value) && (state.connected || event_served) && !state.terminal {
            let bytes = charge(&value);
            if bytes <= MAX_OBSERVATION_BYTES {
                let mut cached = lane.cached.lock().expect("run observation poisoned");
                if cached
                    .as_ref()
                    .is_some_and(|cached| cached.read_id > read_id)
                {
                    return Ok((value, false));
                }
                cached.take();
                if self
                    .owner
                    .bytes
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                        (used + bytes <= MAX_BYTES).then_some(used + bytes)
                    })
                    .is_ok()
                {
                    *cached = Some(Cached {
                        stamp,
                        at: Instant::now(),
                        value: value.clone(),
                        read_id,
                        _charge: Charge {
                            total: Arc::clone(&self.owner.bytes),
                            bytes,
                        },
                    });
                }
            }
        }
        Ok((value, false))
    }

    pub async fn status<E, F, Fut>(&self, load: F) -> Result<(LlmRunnerStatusSnapshot, bool), E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<LlmRunnerStatusSnapshot, E>>,
    {
        self.read(
            &self.cell.status,
            load,
            |status| {
                status.run_id.as_deref() == Some(self.run.as_str())
                    && !super::run_state_has_ended(status.state)
            },
            payload_charge,
        )
        .await
    }

    pub async fn transcript<E, F, Fut>(
        &self,
        mut load: F,
    ) -> Result<((Arc<Vec<CanonicalMessage>>, Option<String>), bool), E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<(Vec<CanonicalMessage>, Option<String>), E>>,
    {
        self.transcript_or_outline(|| {
            let future = load();
            async move { future.await.map(|(messages, gap)| (messages, gap, true)) }
        })
        .await
    }

    /// The transcript for a reader that an outline is enough for. `load` says
    /// whether it read everything. An outline isn't kept, because the next reader
    /// may need what it lacks.
    pub async fn transcript_or_outline<E, F, Fut>(
        &self,
        mut load: F,
    ) -> Result<((Arc<Vec<CanonicalMessage>>, Option<String>), bool), E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<(Vec<CanonicalMessage>, Option<String>, bool), E>>,
    {
        let ((messages, gap, _), reused) = self
            .read(
                &self.cell.transcript,
                || {
                    let future = load();
                    async move {
                        future
                            .await
                            .map(|(messages, gap, complete)| (Arc::new(messages), gap, complete))
                    }
                },
                |(_, gap, complete)| gap.is_none() && *complete,
                |(messages, gap, _)| payload_charge(&(messages.as_ref(), gap)),
            )
            .await?;
        Ok(((messages, gap), reused))
    }

    /// Event-served watchdog passes may sample transcript evidence on their own
    /// bounded cadence. Keep the sample separate from ordinary transcript reads:
    /// completion and failure decisions must never borrow this older evidence.
    pub async fn sampled_transcript<F, Fut>(
        &self,
        task: &str,
        changes: u128,
        now: i64,
        interval_ms: i64,
        mut load: F,
    ) -> Option<Arc<Vec<CanonicalMessage>>>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Option<Arc<Vec<CanonicalMessage>>>>,
    {
        self.read_with_policy(
            &self.cell.liveness,
            || {
                let future = load();
                async move {
                    future
                        .await
                        .map(|messages| (task.to_owned(), changes, now, messages))
                        .ok_or(())
                }
            },
            |(cached_task, cached_changes, at, _)| {
                cached_task == task
                    && *cached_changes == changes
                    && now >= *at
                    && now.saturating_sub(*at) < interval_ms
            },
            |(task, _, _, messages)| task.len() + 32 + payload_charge(messages.as_ref()),
            true,
        )
        .await
        .ok()
        .map(|((_, _, _, messages), _)| messages)
    }

    pub async fn page<E, F, Fut>(
        &self,
        limit: u64,
        mut load: F,
    ) -> Result<(LlmRunnerReadPage, bool), E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<LlmRunnerReadPage, E>>,
    {
        self.read(
            &self.cell.page,
            || {
                let future = load();
                async move { future.await.map(|page| (limit, Arc::new(page))) }
            },
            |(cached_limit, page)| {
                *cached_limit == limit
                    && page.lineage_state.last_run_id.as_deref() == Some(self.run.as_str())
                    && page.incarnation.is_some()
                    && page.history_version.is_some()
            },
            |(limit, page)| payload_charge(&(limit, page.as_ref())),
        )
        .await
        .map(|((_, page), reused)| ((*page).clone(), reused))
    }
}

fn payload_charge(value: &impl Serialize) -> usize {
    // Charge strings and container slots conservatively while streaming the encoding.
    // Stop at the admission limit instead of allocating a second transcript-sized JSON tree.
    struct Counter {
        bytes: usize,
        quoted: bool,
        escaped: bool,
    }
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.bytes = self.bytes.saturating_add(bytes.len().saturating_mul(2));
            if self.bytes > MAX_OBSERVATION_BYTES {
                return Err(std::io::Error::other("observation exceeds retained budget"));
            }
            for byte in bytes {
                if self.quoted {
                    if self.escaped {
                        self.escaped = false;
                    } else if *byte == b'\\' {
                        self.escaped = true;
                    } else if *byte == b'"' {
                        self.quoted = false;
                    }
                } else {
                    match byte {
                        b'"' => self.quoted = true,
                        b'{' | b'[' | b':' | b',' => self.bytes = self.bytes.saturating_add(256),
                        _ => {}
                    }
                }
            }
            if self.bytes > MAX_OBSERVATION_BYTES {
                Err(std::io::Error::other("observation exceeds retained budget"))
            } else {
                Ok(bytes.len())
            }
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter {
        bytes: std::mem::size_of_val(value),
        quoted: false,
        escaped: false,
    };
    if serde_json::to_writer(&mut counter, value).is_err() {
        usize::MAX
    } else {
        counter.bytes
    }
}

#[cfg(test)]
#[path = "observation_tests.rs"]
mod tests;
