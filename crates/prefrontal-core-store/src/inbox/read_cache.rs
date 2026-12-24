//! Pass-local reads plus revision-validated reuse of readiness inputs,
//! target residences and pending rows across passes. Transactional residence
//! checks still read SQLite; only decoding unchanged address JSON is skipped.

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::agent_registry::AgentRow;
use crate::change_feed::{ChangeFeed, ChangeSubscription};
use crate::read_input_revisions::{self, Revisions, AGENTS, POLICIES, RESIDENCES};
use crate::wake_policy::{WakePolicyRow, WakeSourceKind};
use crate::AlfonsoCoreStore;

use super::{InboxItem, InboxResidence, InboxTarget};

type ResidenceRow = (i64, String, String);

/// Only the registry fields used by wake-policy admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadinessAgent {
    pub agent_id: String,
    pub project_id: Option<String>,
    pub placement_workspace_id: Option<String>,
}
prefrontal_core::held_bytes!(ReadinessAgent {
    agent_id,
    project_id,
    placement_workspace_id
});

#[derive(Clone, Default)]
struct ReadinessValues {
    agents: HashMap<String, Option<ReadinessAgent>>,
    policies: HashMap<(String, String), Vec<WakePolicyRow>>,
    /// `inbox_target_residence` by target, kept only while the revision tracks
    /// every residence input (`track_residences`).
    residences: HashMap<String, Option<InboxResidence>>,
    track_residences: bool,
}
prefrontal_core::held_bytes!(entries(agents, policies, residences) ReadinessValues {
    agents,
    policies,
    residences,
});

impl ReadinessValues {
    fn for_revision(revision: &Revisions) -> Self {
        Self {
            track_residences: revision.tracks(RESIDENCES),
            ..Self::default()
        }
    }
}

pub(crate) struct RevisionReads {
    revision: Revisions,
    values: Arc<Mutex<ReadinessValues>>,
}

#[derive(Default)]
struct Values {
    residences: HashMap<String, (ResidenceRow, serde_json::Value)>,
    observed_residences: HashMap<String, Option<InboxResidence>>,
    agents: HashMap<String, Option<AgentRow>>,
    landed: HashMap<(String, String, String), Option<i64>>,
    /// Do-not-disturb layers by head; every pending item of a head reads the same rows.
    dnd_layers: HashMap<String, Vec<super::DndLayer>>,
    /// Probe admission by (item, residence epoch, now). It reads refusal,
    /// claim-block and release rows, so any committed change clears it.
    probe_admission: HashMap<(String, i64, i64), super::scan::InboxProbeAdmission>,
}

struct PendingRead {
    revision: Arc<()>,
    items: Arc<Vec<InboxItem>>,
}
prefrontal_core::held_bytes!(PendingRead { items });

pub(crate) fn held_readiness(
    cache: &Mutex<Option<RevisionReads>>,
    report: &mut prefrontal_core::held_memory::HeldReport,
) {
    report.inner("store.inbox_readiness", cache, |reads| {
        reads.as_ref().map(|reads| Arc::clone(&reads.values))
    });
}

pub(crate) fn held_pending(
    cache: &Mutex<PendingReads>,
    report: &mut prefrontal_core::held_memory::HeldReport,
) {
    report.inner("store.inbox_pending", cache, |reads| {
        Some(Arc::clone(&reads.targets))
    });
}

type PendingTargets = Arc<Mutex<HashMap<String, PendingRead>>>;
const PENDING_REFRESH: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(crate) struct PendingReads {
    sample: Option<(u64, u64)>,
    refreshed_at: Option<Instant>,
    targets: PendingTargets,
}

impl PendingReads {
    fn for_pass(store: &AlfonsoCoreStore) -> PendingTargets {
        let mut retained = store
            .inbox_pending_cache
            .lock()
            .expect("inbox pending cache poisoned");
        let feed = store.change_feed();
        let sample = (|| {
            let captured = feed.captured_commit_revision()?;
            let version = store.inbox_scheduler_revision().ok()?;
            (feed.captured_commit_revision() == Some(captured)).then_some((version, captured))
        })();
        let targets = retained.validate(sample, Instant::now());
        feed.prune_inbox_pending_watches();
        targets
    }

    fn validate(&mut self, sample: Option<(u64, u64)>, now: Instant) -> PendingTargets {
        // A raw write advances data_version without a captured commit and is
        // seen on the next pass. SQLite can report several commits as one
        // change, so a raw write alongside a captured commit can be masked.
        // The first pass to read pending rows at least 60 seconds after the
        // last full refresh drops the cache, even without a new feed event.
        let unexplained = match (self.sample, sample) {
            (Some((prior, captured)), Some((version, next))) => {
                prior != version && captured == next
            }
            _ => true,
        };
        if unexplained
            || self
                .refreshed_at
                .is_none_or(|at| now.duration_since(at) >= PENDING_REFRESH)
        {
            // An overlapping pass may finish reading into its old map, but
            // cannot populate the replacement map with those rows.
            self.targets = Arc::default();
            self.refreshed_at = Some(now);
        }
        self.sample = sample;
        self.targets.clone()
    }
}

struct PassReads {
    initial_revision: Mutex<Option<Revisions>>,
    incarnation: String,
    database: Option<String>,
    feed: Arc<ChangeFeed>,
    changes: ChangeSubscription,
    values: Mutex<Values>,
    pending: OnceLock<PendingTargets>,
    readiness: Arc<Mutex<ReadinessValues>>,
    readiness_dirty: AtomicBool,
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<PassReads>>> = const { RefCell::new(None) };
}

fn target_key(target: &InboxTarget) -> String {
    let (kind, id) = super::target_parts(target);
    format!("{kind}:{id}")
}

impl PassReads {
    fn new(store: &AlfonsoCoreStore) -> Arc<Self> {
        // Durable table tokens include commits from other processes without
        // invalidating readiness on unrelated heartbeats or inbox receipts.
        // Each revision owns a separate Arc: an older overlapping pass cannot
        // populate the cache belonging to a newer committed revision.
        let revision = store.with_read(read_input_revisions::read).ok();
        let mut retained = store
            .inbox_readiness_cache
            .lock()
            .expect("inbox readiness cache poisoned");
        let readiness = if let Some(revision) = &revision {
            let retained = retained.get_or_insert_with(|| RevisionReads {
                revision: revision.clone(),
                values: Arc::new(Mutex::new(ReadinessValues::for_revision(revision))),
            });
            if retained.revision != *revision {
                let mut values = retained
                    .values
                    .lock()
                    .expect("inbox readiness cache poisoned")
                    .clone();
                values.invalidate_changed(&retained.revision, revision);
                retained.revision = revision.clone();
                retained.values = Arc::new(Mutex::new(values));
            }
            retained.values.clone()
        } else {
            // A failed revision read must never authorize cross-pass reuse.
            *retained = None;
            Arc::default()
        };
        Arc::new(Self {
            initial_revision: Mutex::new(revision),
            incarnation: store.change_feed().incarnation().to_owned(),
            database: store
                .with_read(|c| Ok(c.path().map(str::to_owned)))
                .ok()
                .flatten(),
            feed: store.change_feed().clone(),
            changes: store.change_feed().subscribe(None),
            values: Mutex::new(Values::default()),
            pending: OnceLock::new(),
            readiness,
            readiness_dirty: AtomicBool::new(false),
        })
    }

    fn enter<T>(self: &Arc<Self>, f: impl FnOnce() -> T) -> T {
        struct Restore(Option<Arc<PassReads>>);
        impl Drop for Restore {
            fn drop(&mut self) {
                CURRENT.with(|current| *current.borrow_mut() = self.0.take());
            }
        }
        let previous = CURRENT.with(|current| current.replace(Some(self.clone())));
        let _restore = Restore(previous);
        f()
    }

    fn access<T>(&self, f: impl FnOnce(&mut Values) -> T) -> T {
        let mut values = self.values.lock().expect("inbox pass reads poisoned");
        if let Some(changes) = self.changes.take() {
            values.probe_admission.clear();
            if changes.tables.contains("inbox_dnd_layer")
                || changes.tables.contains("inbox_move_hold_claim")
            {
                values.dnd_layers.clear();
            }
            if changes.tables.iter().any(|table| {
                matches!(
                    table.as_str(),
                    "agent"
                        | "agent_identity_replica_agent"
                        | "agent_identity_replica_state"
                        | "agent_identity_cutover"
                        | "agent_residence"
                        | "agent_runtime"
                        | "agent_placement"
                        | "agent_placement_state"
                        | "runner_head_binding"
                        | "runner_head_first_send"
                        | "session_scope"
                        | "manager_task"
                        | "entorhinal_residence"
                        | "agent_move_incoming"
                        | "agent_move_tombstone"
                )
            }) {
                values.residences.clear();
                values.observed_residences.clear();
                values.agents.clear();
            }
            if changes.tables.iter().any(|table| {
                AGENTS.contains(&table.as_str())
                    || POLICIES.contains(&table.as_str())
                    || RESIDENCES.contains(&table.as_str())
            }) {
                // The feed names tables, not changed columns. Confirm their
                // narrow tokens before evicting on delivery/liveness writes.
                self.readiness_dirty.store(true, Ordering::Relaxed);
            }
            if changes.tables.contains("inbox_item") {
                values.landed.clear();
            }
        }
        f(&mut values)
    }
}

fn current() -> Option<Arc<PassReads>> {
    CURRENT.with(|current| current.borrow().clone())
}

fn current_for(store: &AlfonsoCoreStore) -> Option<Arc<PassReads>> {
    current().filter(|cache| cache.incarnation == store.change_feed().incarnation())
}

/// Share pass-local reads with nested selection in the same synchronous pass.
pub fn with_inbox_pass_reads<T>(store: &AlfonsoCoreStore, f: impl FnOnce() -> T) -> T {
    let cache = current()
        .filter(|cache| cache.incarnation == store.change_feed().incarnation())
        .unwrap_or_else(|| PassReads::new(store));
    cache.enter(f)
}

/// Install the pass cache only while the future is being polled. It follows
/// the future between executor threads and never leaks into another task.
pub async fn with_inbox_pass_reads_async<T>(
    store: &AlfonsoCoreStore,
    future: impl Future<Output = T>,
) -> T {
    let cache = PassReads::new(store);
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| cache.enter(|| future.as_mut().poll(cx))).await
}

/// Refresh admission context when the scheduler detects an input change.
/// Pending rows have their own target-specific commit fence.
pub fn invalidate_inbox_pass_context() {
    if let Some(cache) = current() {
        *cache.values.lock().expect("inbox pass reads poisoned") = Values::default();
    }
}

/// An asynchronous pass can wait for the preceding scheduler pass before it
/// reads anything. Revalidate retained inputs after that wait, not just when
/// the future first installed its cache.
pub fn refresh_inbox_readiness_inputs(
    store: &AlfonsoCoreStore,
) -> Result<(), crate::CoreStoreError> {
    if let Some(cache) = current_for(store) {
        let revision = store.with_read(read_input_revisions::read)?;
        let mut previous = cache
            .initial_revision
            .lock()
            .expect("inbox readiness revision poisoned");
        if previous.as_ref() != Some(&revision) {
            *cache.values.lock().expect("inbox pass reads poisoned") = Values::default();
        }
        let mut values = cache
            .readiness
            .lock()
            .expect("inbox readiness cache poisoned");
        if let Some(previous) = previous.as_ref() {
            values.invalidate_changed(previous, &revision);
        } else {
            *values = ReadinessValues::for_revision(&revision);
        }
        *previous = Some(revision);
    }
    Ok(())
}

impl ReadinessValues {
    fn invalidate_changed(&mut self, previous: &Revisions, next: &Revisions) {
        if !previous.same(next, AGENTS) {
            self.agents.clear();
        }
        if !previous.same(next, POLICIES) {
            self.policies.clear();
        }
        // A residence reads the agent row as well as its own inputs.
        self.track_residences = next.tracks(RESIDENCES);
        if !self.track_residences
            || !previous.same(next, AGENTS)
            || !previous.same(next, RESIDENCES)
        {
            self.residences.clear();
        }
    }
}

fn readiness_values<T>(
    store: &AlfonsoCoreStore,
    f: impl FnOnce(&mut ReadinessValues) -> T,
) -> Option<T> {
    let cache = current_for(store)?;
    cache.access(|_| ());
    if cache.readiness_dirty.swap(false, Ordering::Relaxed)
        && refresh_inbox_readiness_inputs(store).is_err()
    {
        // A failed validation cannot authorize reuse or populate the cache.
        *cache
            .readiness
            .lock()
            .expect("inbox readiness cache poisoned") = ReadinessValues::default();
        *cache
            .initial_revision
            .lock()
            .expect("inbox readiness revision poisoned") = None;
        cache.readiness_dirty.store(true, Ordering::Relaxed);
        return None;
    }
    let result = f(&mut cache
        .readiness
        .lock()
        .expect("inbox readiness cache poisoned"));
    Some(result)
}

impl AlfonsoCoreStore {
    pub fn inbox_readiness_agent(
        &self,
        id: &str,
    ) -> Result<Option<ReadinessAgent>, crate::CoreStoreError> {
        if let Some(row) = readiness_values(self, |values| values.agents.get(id).cloned()).flatten()
        {
            return Ok(row);
        }
        let revision = self.change_feed().current_seq();
        // Validate the complete registry row on a miss. Invalid identity or
        // residence data must still fail admission, even though readiness only
        // retains policy scopes on subsequent unchanged passes.
        let row = self
            .get_agent_row(id)
            .map_err(|error| crate::CoreStoreError::new(error.to_string()))?
            .map(|agent| {
                Ok::<_, crate::CoreStoreError>(ReadinessAgent {
                    placement_workspace_id: self.agent_placement_workspace(&agent)?,
                    agent_id: agent.agent_id,
                    project_id: agent.project_id,
                })
            })
            .transpose()?;
        readiness_values(self, |values| {
            if self.change_feed().current_seq() == revision {
                values.agents.insert(id.to_owned(), row.clone());
            }
        });
        Ok(row)
    }
}

pub(crate) fn policies(
    store: &AlfonsoCoreStore,
    kind: WakeSourceKind,
    key: &str,
) -> Option<Vec<WakePolicyRow>> {
    readiness_values(store, |values| {
        values
            .policies
            .get(&(kind.as_str().to_owned(), key.to_owned()))
            .cloned()
    })
    .flatten()
}

pub(crate) fn remember_policies(
    store: &AlfonsoCoreStore,
    kind: WakeSourceKind,
    key: &str,
    rows: &[WakePolicyRow],
    revision: u64,
) {
    readiness_values(store, |values| {
        if store.change_feed().current_seq() == revision {
            values
                .policies
                .insert((kind.as_str().to_owned(), key.to_owned()), rows.to_vec());
        }
    });
}

pub(crate) fn agent(store: &AlfonsoCoreStore, id: &str) -> Option<Option<AgentRow>> {
    current_for(store)?.access(|values| values.agents.get(id).cloned())
}

pub(crate) fn remember_agent(
    store: &AlfonsoCoreStore,
    id: &str,
    row: &Option<AgentRow>,
    revision: u64,
) {
    if let Some(cache) = current_for(store) {
        cache.access(|values| {
            if store.change_feed().current_seq() == revision {
                values.agents.insert(id.to_owned(), row.clone());
            }
        });
    }
}

pub(crate) fn pending(
    store: &AlfonsoCoreStore,
    target: &InboxTarget,
    read: impl FnOnce() -> Result<Arc<Vec<InboxItem>>, crate::CoreStoreError>,
) -> Result<Arc<Vec<InboxItem>>, crate::CoreStoreError> {
    let Some(cache) = current_for(store) else {
        return read();
    };
    // An async pass can wait for another pass before reading any pending rows.
    let pending = cache.pending.get_or_init(|| PendingReads::for_pass(store));
    let key = target_key(target);
    let Some(revision) = cache.feed.inbox_pending_revision(&key) else {
        return read();
    };
    if let Some(known) = pending
        .lock()
        .expect("inbox pending reads poisoned")
        .get(&key)
        .filter(|known| Arc::ptr_eq(&known.revision, &revision))
    {
        return Ok(Arc::clone(&known.items));
    }
    let items = read()?;
    // Keep the token from before the read. A commit racing the read retires
    // that token, so a later lookup cannot reuse the result.
    pending
        .lock()
        .expect("inbox pending reads poisoned")
        .insert(
            key,
            PendingRead {
                revision,
                items: Arc::clone(&items),
            },
        );
    Ok(items)
}

pub(crate) fn residence_address(
    c: &rusqlite::Connection,
    target: &InboxTarget,
    row: &ResidenceRow,
    revision: Option<u64>,
) -> rusqlite::Result<serde_json::Value> {
    let cache = current().filter(|cache| cache.database.as_deref() == c.path());
    if let Some(address) = cache.as_ref().and_then(|cache| {
        cache.access(|values| {
            values
                .residences
                .get(&target_key(target))
                .filter(|(known, _)| known == row)
                .map(|(_, address)| address.clone())
        })
    }) {
        return Ok(address);
    }
    let _timer = super::read_metrics::ReadTimer::new(target, "residence_decode");
    let address: serde_json::Value = super::decode(row.2.clone())?;
    if let Some(cache) = cache {
        cache.access(|values| {
            if Some(cache.feed.current_seq()) == revision {
                values
                    .residences
                    .insert(target_key(target), (row.clone(), address.clone()));
            }
        });
    }
    Ok(address)
}

pub(crate) fn residence(
    store: &AlfonsoCoreStore,
    target: &InboxTarget,
) -> Option<Option<InboxResidence>> {
    let key = target_key(target);
    if let Some(found) =
        current_for(store)?.access(|values| values.observed_residences.get(&key).cloned())
    {
        return Some(found);
    }
    readiness_values(store, |values| values.residences.get(&key).cloned()).flatten()
}

pub(crate) fn remember_residence(
    store: &AlfonsoCoreStore,
    target: &InboxTarget,
    residence: &Option<InboxResidence>,
    revision: u64,
) {
    if let Some(cache) = current_for(store) {
        cache.access(|values| {
            if store.change_feed().current_seq() == revision {
                values
                    .observed_residences
                    .insert(target_key(target), residence.clone());
            }
        });
        readiness_values(store, |values| {
            if values.track_residences && store.change_feed().current_seq() == revision {
                values
                    .residences
                    .insert(target_key(target), residence.clone());
            }
        });
    }
}

pub(crate) fn revision() -> Option<u64> {
    current().map(|cache| cache.feed.current_seq())
}

pub(crate) fn dnd_layers(store: &AlfonsoCoreStore, agent: &str) -> Option<Vec<super::DndLayer>> {
    current_for(store)?.access(|values| values.dnd_layers.get(agent).cloned())
}

pub(crate) fn remember_dnd_layers(
    store: &AlfonsoCoreStore,
    agent: &str,
    layers: &[super::DndLayer],
    revision: u64,
) {
    if let Some(cache) = current_for(store) {
        cache.access(|values| {
            if store.change_feed().current_seq() == revision {
                values.dnd_layers.insert(agent.to_owned(), layers.to_vec());
            }
        });
    }
}

pub(crate) fn probe_admission(
    store: &AlfonsoCoreStore,
    item: &str,
    epoch: i64,
    now: i64,
) -> Option<super::scan::InboxProbeAdmission> {
    current_for(store)?.access(|values| {
        values
            .probe_admission
            .get(&(item.to_owned(), epoch, now))
            .copied()
    })
}

pub(crate) fn remember_probe_admission(
    store: &AlfonsoCoreStore,
    item: &str,
    epoch: i64,
    now: i64,
    admission: super::scan::InboxProbeAdmission,
    revision: u64,
) {
    if let Some(cache) = current_for(store) {
        cache.access(|values| {
            if store.change_feed().current_seq() == revision {
                values
                    .probe_admission
                    .insert((item.to_owned(), epoch, now), admission);
            }
        });
    }
}

pub(crate) fn last_landed(
    store: &AlfonsoCoreStore,
    target: &InboxTarget,
    principal: &str,
    source: &str,
) -> Option<Option<i64>> {
    current_for(store)?.access(|values| {
        values
            .landed
            .get(&(target_key(target), principal.to_owned(), source.to_owned()))
            .copied()
    })
}

pub(crate) fn remember_last_landed(
    store: &AlfonsoCoreStore,
    target: &InboxTarget,
    principal: &str,
    source: &str,
    landed: Option<i64>,
    revision: u64,
) {
    if let Some(cache) = current_for(store) {
        cache.access(|values| {
            if store.change_feed().current_seq() == revision {
                values.landed.insert(
                    (target_key(target), principal.to_owned(), source.to_owned()),
                    landed,
                );
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};

    #[test]
    fn pending_cache_refreshes_on_cadence_even_with_an_explained_version_move() {
        let mut pending = PendingReads::default();
        let start = Instant::now();
        let first = pending.validate(Some((1, 0)), start);

        // A feed commit can mask a raw commit in the same data_version change.
        let before = pending.validate(
            Some((2, 1)),
            start + PENDING_REFRESH - Duration::from_secs(1),
        );
        assert!(Arc::ptr_eq(&before, &first));
        let after = pending.validate(Some((2, 1)), start + PENDING_REFRESH);
        assert!(!Arc::ptr_eq(&after, &first));
        let next = pending.validate(
            Some((2, 1)),
            start + PENDING_REFRESH + Duration::from_secs(1),
        );
        assert!(Arc::ptr_eq(&next, &after));
    }

    #[test]
    fn committed_residence_and_landing_changes_invalidate_pass_reads() {
        let dir = crate::ScratchDir::new("inbox-pass-cache");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "inbox-pass-cache",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store.with_board_write_for_test(|c| {
            c.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
                VALUES('machine','local','local')", [])?;
            c.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
                residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
                VALUES('head','Head','head','head','project','machine','pi',
                '{\"connection_epoch\":1,\"generation\":1,\"project_root\":\"root\",\"registration_id\":\"reg\",\"route\":\"pi_plugin\",\"session\":\"session\",\"v\":1}',1,'live',1,1)", [])?;
            Ok(())
        }).unwrap();
        let target = InboxTarget::Head("head".into());
        let item = store
            .inbox_insert(
                &super::super::InboxContext::core("counter", Attention::Wake),
                &target,
                &Notice::new("one", Content::text("one"), Attention::Wake),
                &[],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap();
        with_inbox_pass_reads(&store, || {
            assert_eq!(
                store
                    .inbox_target_residence(&target)
                    .unwrap()
                    .unwrap()
                    .epoch,
                1
            );
            assert_eq!(
                store
                    .inbox_last_landed_ms(&target, "core", "counter")
                    .unwrap(),
                None
            );
            assert_eq!(store.inbox_pending_items(&target).unwrap().len(), 1);
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE agent SET residence_epoch=2 WHERE agent_id='head'",
                        [],
                    )?;
                    c.execute(
                        "UPDATE inbox_item SET state='landed',terminal_at_ms=7 WHERE item_id=?1",
                        [&item],
                    )?;
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                store
                    .inbox_target_residence(&target)
                    .unwrap()
                    .unwrap()
                    .epoch,
                2
            );
            assert_eq!(
                store
                    .inbox_last_landed_ms(&target, "core", "counter")
                    .unwrap(),
                Some(7)
            );
            assert!(store.inbox_pending_items(&target).unwrap().is_empty());
        });
    }
}

#[cfg(test)]
#[path = "read_cache_residence_tests.rs"]
mod residence_tests;
