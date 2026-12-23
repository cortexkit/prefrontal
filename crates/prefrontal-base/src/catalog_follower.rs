use std::{
    collections::HashMap,
    ops::Deref,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::op_error::ManagerOpError;
use crate::subscription_hub::connection::Primary;
use serde_json::{json, Value};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::net::TcpStream;

use subc_client_rs::{
    async_trait, CallError, CatalogList, CatalogSubscription, ConsumerError, ConsumerOptions,
    SubcConsumer,
};
use subc_control::{CatalogEntry, CatalogOrigin, CatalogState, CatalogWatchResponse};
use tokio::{sync::Mutex as AsyncMutex, task::JoinHandle, time::Instant};

mod display;
pub(crate) use display::{call_display, tool_display_server, wake_display_server};

const BACKSTOP: Duration = Duration::from_secs(10 * 60);
const RETRY: Duration = Duration::from_secs(30);
const MISS_BACKOFF: Duration = Duration::from_secs(1);

/// Whether discovery should keep a module's declarations. Readiness to bind a
/// route is a separate question, decided by the daemon at route open.
pub fn catalog_entry_is_present(entry: &CatalogEntry) -> bool {
    matches!(
        entry.state,
        None | Some(CatalogState::Running | CatalogState::Starting | CatalogState::Restarting)
    )
}

fn raw_catalog_entry_is_present(entry: &Value) -> bool {
    // The fallback probe can return rows without decoding them as CatalogEntry.
    match entry.get("state") {
        None => true,
        Some(state) => matches!(state.as_str(), Some("running" | "starting" | "restarting")),
    }
}

/// Push only catalog transitions into route admission. Several followers may
/// report the same transition; the route-open recovery update is idempotent.
fn observe_catalog_changes(previous: Option<&CatalogList>, next: &CatalogList) {
    let previous_states: HashMap<&str, Option<CatalogState>> = previous
        .into_iter()
        .flat_map(|catalog| catalog.modules.iter())
        .map(|entry| (entry.module_id.as_str(), entry.state.clone()))
        .collect();
    let next_states: HashMap<&str, Option<CatalogState>> = next
        .modules
        .iter()
        .map(|entry| (entry.module_id.as_str(), entry.state.clone()))
        .collect();
    let mut changed: Vec<&str> = previous_states
        .keys()
        .chain(next_states.keys())
        .map(|module_id| *module_id)
        .collect();
    changed.sort_unstable();
    changed.dedup();
    for module_id in changed {
        let before = previous_states.get(module_id);
        let after = next_states.get(module_id);
        if before == after {
            continue;
        }
        let observed = match after.cloned() {
            None => None,
            // A missing state is the legacy representation of a running module.
            Some(None) => Some(CatalogState::Running),
            Some(Some(state)) => Some(state),
        };
        crate::route_open::observe_module_state(module_id, observed);
    }
}

#[cfg(test)]
mod catalog_recovery_tests {
    use super::*;

    fn entry(module_id: &str, state: Option<CatalogState>) -> CatalogEntry {
        let mut entry = CatalogEntry::new(module_id, vec![], vec![]);
        entry.state = state;
        entry
    }

    fn catalog(entries: Vec<CatalogEntry>) -> CatalogList {
        CatalogList {
            generation: 0,
            modules: entries,
            subc_ops: vec![],
        }
    }

    #[test]
    fn changed_catalog_entries_push_route_recovery_state() {
        const RESTARTING: &str = "catalog-observed-restarting";
        const STARTING: &str = "catalog-observed-starting";
        const STOPPED: &str = "catalog-observed-stopped";
        const REMOVED: &str = "catalog-observed-removed";
        const STABLE: &str = "catalog-observed-stable";
        const LEGACY: &str = "catalog-observed-legacy";
        let modules = [RESTARTING, STARTING, STOPPED, REMOVED, STABLE, LEGACY];
        for module_id in modules {
            crate::route_open::observe_module_state(module_id, Some(CatalogState::Running));
        }
        let previous = catalog(
            modules
                .into_iter()
                .map(|module_id| entry(module_id, Some(CatalogState::Running)))
                .collect(),
        );
        let next = catalog(vec![
            entry(RESTARTING, Some(CatalogState::Restarting)),
            entry(STARTING, Some(CatalogState::Starting)),
            entry(STOPPED, Some(CatalogState::Stopped)),
            entry(STABLE, Some(CatalogState::Running)),
            entry(LEGACY, None),
        ]);
        observe_catalog_changes(Some(&previous), &next);
        for module_id in [RESTARTING, STARTING, STOPPED, REMOVED] {
            assert!(crate::route_open::recovery_active_for_test(module_id));
        }
        for module_id in [STABLE, LEGACY] {
            assert!(!crate::route_open::recovery_active_for_test(module_id));
        }

        let running = catalog(vec![
            entry(RESTARTING, Some(CatalogState::Running)),
            entry(STARTING, Some(CatalogState::Running)),
            entry(STOPPED, Some(CatalogState::Running)),
            entry(STABLE, Some(CatalogState::Running)),
            entry(LEGACY, None),
        ]);
        observe_catalog_changes(Some(&next), &running);
        for module_id in [RESTARTING, STARTING, STOPPED] {
            assert!(!crate::route_open::recovery_active_for_test(module_id));
        }
        assert!(crate::route_open::recovery_active_for_test(REMOVED));
        crate::route_open::observe_module_state(REMOVED, Some(CatalogState::Running));
    }
}

/// Discovery facts from a running registration. These never attest the caller
/// on a live route or identify the replacement process.
struct RunningMarks {
    nonce_verified: bool,
    first_party: Option<bool>,
    origin: Option<CatalogOrigin>,
    incarnation: Option<String>,
    requested_declarations_digest: Option<String>,
    approved_declarations_digest: Option<String>,
    effective_declarations_digest: Option<String>,
}

impl RunningMarks {
    fn from_entry(entry: &CatalogEntry) -> Self {
        Self {
            nonce_verified: entry.nonce_verified,
            first_party: entry.first_party,
            origin: entry.origin,
            incarnation: entry.incarnation.clone(),
            requested_declarations_digest: entry.requested_declarations_digest.clone(),
            approved_declarations_digest: entry.approved_declarations_digest.clone(),
            effective_declarations_digest: entry.effective_declarations_digest.clone(),
        }
    }

    fn fill_omitted(&self, entry: &mut CatalogEntry) {
        // The wire entry omits nonce_verified when it is not asserted. The
        // protocol decoder represents an omitted flag as false.
        entry.nonce_verified |= self.nonce_verified;
        entry.first_party = entry.first_party.or(self.first_party);
        entry.origin = entry.origin.or(self.origin);
        for (current, old) in [
            (&mut entry.incarnation, &self.incarnation),
            (
                &mut entry.requested_declarations_digest,
                &self.requested_declarations_digest,
            ),
            (
                &mut entry.approved_declarations_digest,
                &self.approved_declarations_digest,
            ),
            (
                &mut entry.effective_declarations_digest,
                &self.effective_declarations_digest,
            ),
        ] {
            if current.is_none() {
                current.clone_from(old);
            }
        }
    }
}

#[cfg(test)]
mod reopen_tests {
    use super::*;
    use crate::subscription_hub::connection::{closed, Registration};
    use std::future::pending;
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    use tokio::sync::{mpsc, oneshot};

    struct Wire {
        revision: AtomicU64,
        installs: mpsc::UnboundedSender<mpsc::UnboundedSender<CatalogWatchResponse>>,
    }

    struct Notices(mpsc::UnboundedReceiver<CatalogWatchResponse>);

    #[async_trait]
    impl Feed for Notices {
        async fn next(&mut self) -> Result<Option<CatalogWatchResponse>, CallError> {
            Ok(self.0.recv().await)
        }
    }

    #[async_trait]
    impl Port for Wire {
        async fn list(&self) -> Result<CatalogList, CallError> {
            Ok(CatalogList {
                generation: self.revision.load(SeqCst),
                modules: vec![],
                subc_ops: vec![],
            })
        }

        async fn watch(&self) -> Result<Box<dyn Feed>, CallError> {
            let (notify, events) = mpsc::unbounded_channel();
            self.installs.send(notify).unwrap();
            Ok(Box::new(Notices(events)))
        }

        fn epoch(&self) -> u64 {
            1
        }
    }

    #[tokio::test]
    async fn catalog_reopens_after_primary_ready_with_watch_before_the_fresh_baseline() {
        let path = Path::new("primary-catalog-reopen");
        let primary = Registration::new(path.to_path_buf());
        let (old_end, old_closed) = oneshot::channel();
        primary.ready(
            0,
            closed(async {
                let _ = old_closed.await;
            }),
        );
        let (installs, mut watches) = mpsc::unbounded_channel();
        let wire = Arc::new(Wire {
            revision: AtomicU64::new(1),
            installs,
        });
        let follower = Arc::new(Follower::default());
        let mut changes = follower.changes.subscribe();
        let task = tokio::spawn(
            follower
                .clone()
                .follow_primary(wire.clone(), Primary::for_path(path)),
        );
        let old = watches.recv().await.unwrap();
        old.send(CatalogWatchResponse::new(1)).unwrap();
        changes.wait_for(|revision| *revision > 0).await.unwrap();
        assert_eq!(follower.snapshot(1).unwrap().generation, 1);

        old_end.send(()).unwrap();
        old.closed().await;
        wire.revision.store(2, SeqCst);
        assert!(watches.try_recv().is_err(), "no watch starts in the gap");
        primary.ready(1, closed(pending()));
        let new = watches.recv().await.unwrap();
        assert!(
            follower.snapshot(1).is_none(),
            "the old baseline does not cross the cut"
        );
        // The watch has no replay cursor. Its initial generation enables the
        // full list, and a write after install is visible without another write.
        wire.revision.store(3, SeqCst);
        new.send(CatalogWatchResponse::new(3)).unwrap();
        while !follower
            .snapshot(1)
            .is_some_and(|list| list.generation == 3)
        {
            changes.changed().await.unwrap();
        }
        assert!(watches.try_recv().is_err());
        task.abort();
        let _ = task.await;
    }
}

#[async_trait]
trait Feed: Send {
    async fn next(&mut self) -> Result<Option<CatalogWatchResponse>, CallError>;
}

#[async_trait]
impl Feed for CatalogSubscription {
    async fn next(&mut self) -> Result<Option<CatalogWatchResponse>, CallError> {
        CatalogSubscription::next(self).await
    }
}

#[async_trait]
trait Port: Send + Sync {
    async fn list(&self) -> Result<CatalogList, CallError>;
    async fn watch(&self) -> Result<Box<dyn Feed>, CallError>;
    fn epoch(&self) -> u64;
}

#[async_trait]
impl Port for SubcConsumer {
    async fn list(&self) -> Result<CatalogList, CallError> {
        self.catalog_list().await
    }
    async fn watch(&self) -> Result<Box<dyn Feed>, CallError> {
        Ok(Box::new(self.catalog_watch().await?))
    }
    fn epoch(&self) -> u64 {
        self.current_epoch()
    }
}

#[derive(Default)]
struct State {
    open: bool,
    delivered: bool,
    epoch: u64,
    snapshot: Option<Arc<CatalogSnapshot>>,
    running_marks: HashMap<String, RunningMarks>,
    misses: HashMap<(String, String), Instant>,
}

impl State {
    fn apply_discovery_state(&mut self, epoch: u64, catalog: &mut CatalogList) {
        let mut previous = std::mem::take(&mut self.running_marks);
        if self.epoch != epoch
            || self
                .snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.generation > catalog.generation)
        {
            previous.clear();
        }

        catalog.modules.retain(catalog_entry_is_present);
        for entry in &mut catalog.modules {
            match entry.state {
                Some(CatalogState::Running) => {
                    self.running_marks
                        .insert(entry.module_id.clone(), RunningMarks::from_entry(entry));
                }
                Some(CatalogState::Starting | CatalogState::Restarting) => {
                    entry.ready = false;
                    if let Some(marks) = previous.remove(&entry.module_id) {
                        marks.fill_omitted(entry);
                        self.running_marks.insert(entry.module_id.clone(), marks);
                    }
                }
                _ => {}
            }
        }
    }
}

struct CatalogSnapshot {
    catalog: Arc<CatalogList>,
    basal_owner: bool,
    /// What the 5 s flow recovery and every scope sync pass ask of the catalog, answered
    /// once here so those loops don't convert every module entry to JSON on each pass.
    /// `Err` keeps the conversion's error, which those readers reported before.
    answers: Result<CatalogAnswers, String>,
    tool_display: Option<crate::forwarding_provider::tool_display::DisplayServer>,
}

/// Answers derived from one catalog that background loops ask for over and over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogAnswers {
    /// Some module offers `flow.instance.live`, so stored flows have a provider.
    pub serves_flow_instances: bool,
    pub(crate) flow_template_providers: Arc<[Value]>,
    /// The rich-UI carrier `catalog.list` names, if exactly one module qualifies.
    pub rich_ui_carrier: crate::rich_ui_carrier::CarrierChoice,
    /// The sole provider of tool records, if one is advertised.
    pub tool_display_server: Option<String>,
    /// The sole provider of wake records, if one is advertised.
    pub wake_display_server: Option<String>,
    pub consent_providers: crate::consent_client::ConsentCatalog,
}

impl CatalogAnswers {
    fn from_modules(modules: &[Value]) -> Self {
        Self {
            serves_flow_instances: modules
                .iter()
                .any(crate::flow_presence::provides_live_instances),
            flow_template_providers: crate::flow_presence::template_providers(modules),
            rich_ui_carrier: crate::rich_ui_carrier::choose_carrier(modules),
            tool_display_server: crate::forwarding_provider::tool_display::display_server(modules)
                .map(str::to_owned),
            wake_display_server: crate::fetch_plan::app_server::select_capability(
                modules,
                cortexkit_role_tool_display::WAKE_RECORD_DISPLAY_CAPABILITY,
            )
            .map(str::to_owned),
            consent_providers: crate::consent_client::ConsentCatalog::from_modules(modules),
        }
    }
}

impl Deref for CatalogSnapshot {
    type Target = CatalogList;

    fn deref(&self) -> &CatalogList {
        &self.catalog
    }
}

impl CatalogSnapshot {
    fn new(catalog: CatalogList) -> Self {
        let basal_owner = catalog.modules.iter().any(|module| {
            module.module_id == crate::flow_relay::BASAL_MODULE_ID
                && module.capabilities.as_ref().is_some_and(|caps| {
                    caps.provides
                        .iter()
                        .any(|cap| cap == crate::flow_approvals::CAPABILITY)
                })
        });
        let answers = catalog
            .modules
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<Vec<_>, _>>()
            .map(|modules| CatalogAnswers::from_modules(&modules))
            .map_err(|error| error.to_string());
        let tool_display = answers.as_ref().ok().and_then(|answers| {
            answers
                .tool_display_server
                .clone()
                .map(crate::forwarding_provider::tool_display::DisplayServer::new)
        });
        Self {
            catalog: Arc::new(catalog),
            basal_owner,
            answers,
            tool_display,
        }
    }

    fn modules_json(&self) -> Result<Vec<Value>, serde_json::Error> {
        self.modules.iter().map(serde_json::to_value).collect()
    }

    fn consent_catalog(&self) -> Result<crate::consent_client::ConsentCatalog, CallError> {
        let answers = self
            .answers
            .as_ref()
            .map_err(|error| CallError::NotSent(error.clone().into()))?;
        let mut consent = answers.consent_providers.clone();
        consent.generation = Some(self.generation);
        Ok(consent)
    }
}

impl State {
    fn expire_misses(&mut self, now: Instant) {
        self.misses
            .retain(|_, at| now.duration_since(*at) < MISS_BACKOFF);
    }
}

struct Follower {
    state: Mutex<State>,
    reads: AsyncMutex<()>,
    changes: tokio::sync::watch::Sender<u64>,
    #[cfg(test)]
    snapshot_builds: std::sync::atomic::AtomicUsize,
}

impl Default for Follower {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            reads: AsyncMutex::default(),
            changes: tokio::sync::watch::channel(0).0,
            #[cfg(test)]
            snapshot_builds: Default::default(),
        }
    }
}

impl Follower {
    async fn follow_primary(self: Arc<Self>, port: Arc<dyn Port>, mut primary: Primary) {
        while let Some(closed) = primary.ready().await {
            tokio::select! {
                biased;
                () = closed => self.disconnected(),
                () = self.clone().follow(port.clone()) => return,
            }
        }
    }

    fn disconnected(&self) {
        *self.state.lock().expect("catalog follower poisoned") = State::default();
        self.changes
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    fn snapshot(&self, epoch: u64) -> Option<Arc<CatalogSnapshot>> {
        let state = self.state.lock().expect("catalog follower poisoned");
        (state.open && state.epoch == epoch)
            .then(|| state.snapshot.clone())
            .flatten()
    }

    async fn refresh_locked(&self, port: &dyn Port) -> Result<Arc<CatalogSnapshot>, CallError> {
        let epoch = port.epoch();
        let mut catalog = port.list().await.map_err(|error| {
            tracing::warn!(%error, "daemon catalog refresh failed; retaining the last valid snapshot");
            error
        })?;
        if epoch != port.epoch() {
            self.disconnected();
            return Err(CallError::NotSent(
                "the daemon connection changed while the catalog was being read; read it again"
                    .into(),
            ));
        }
        let mut state = self.state.lock().expect("catalog follower poisoned");
        observe_catalog_changes(
            state.snapshot.as_ref().map(|snapshot| &*snapshot.catalog),
            &catalog,
        );
        // Every successful read ages out remembered misses, including one
        // that returns the unchanged snapshot below.
        state.expire_misses(Instant::now());
        state.apply_discovery_state(epoch, &mut catalog);
        if state.epoch == epoch {
            if let Some(snapshot) = &state.snapshot {
                // A fresh list requested for a missing provider may reveal
                // different contents even when the generation has not changed.
                if *snapshot.catalog == catalog {
                    return Ok(snapshot.clone());
                }
            }
        }
        let changed = state
            .snapshot
            .as_ref()
            .is_none_or(|previous| previous.generation != catalog.generation);
        state.epoch = epoch;
        #[cfg(test)]
        self.snapshot_builds
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let catalog = Arc::new(CatalogSnapshot::new(catalog));
        state.snapshot = Some(catalog.clone());
        drop(state);
        if changed {
            self.changes
                .send_modify(|generation| *generation = generation.wrapping_add(1));
        }
        Ok(catalog)
    }

    async fn list(&self, port: &dyn Port) -> Result<Arc<CatalogSnapshot>, CallError> {
        if let Some(snapshot) = self.snapshot(port.epoch()) {
            return Ok(snapshot);
        }
        let _read = self.reads.lock().await;
        if let Some(snapshot) = self.snapshot(port.epoch()) {
            return Ok(snapshot);
        }
        self.refresh_locked(port).await
    }

    async fn catalog_for(
        &self,
        port: &dyn Port,
        module: &str,
        op: &str,
    ) -> Result<Arc<CatalogSnapshot>, CallError> {
        let had_snapshot = self.snapshot(port.epoch()).is_some();
        let catalog = self.list(port).await?;
        if !had_snapshot || contains(&catalog, module, op) {
            return Ok(catalog);
        }
        let _read = self.reads.lock().await;
        let Some(snapshot) = self.snapshot(port.epoch()) else {
            return Ok(catalog);
        };
        if contains(&snapshot, module, op) {
            return Ok(snapshot);
        }
        {
            let mut state = self.state.lock().expect("catalog follower poisoned");
            let now = Instant::now();
            state.expire_misses(now);
            let key = (module.to_owned(), op.to_owned());
            if state.misses.contains_key(&key) {
                return Ok(snapshot);
            }
            state.misses.insert(key, now);
        }
        self.refresh_locked(port).await
    }

    async fn follow(self: Arc<Self>, port: Arc<dyn Port>) {
        loop {
            let watch_epoch = port.epoch();
            let mut feed = match port.watch().await {
                Ok(feed) => feed,
                Err(_) => {
                    self.disconnected();
                    tokio::time::sleep(RETRY).await;
                    continue;
                }
            };
            if watch_epoch != port.epoch() {
                self.disconnected();
                continue;
            }
            {
                let mut state = self.state.lock().expect("catalog follower poisoned");
                if state.epoch != port.epoch() {
                    *state = State::default();
                }
                state.open = false;
                state.epoch = port.epoch();
                state.delivered = false;
            }
            let mut delivered = false;
            loop {
                let cadence = backstop(delivered, RETRY);
                tokio::select! {
                    next = feed.next() => {
                        let Ok(Some(generation)) = next else { break; };
                        if port.epoch() != watch_epoch { break; }
                        delivered = true;
                        let needs_read = {
                            let mut state = self.state.lock().expect("catalog follower poisoned");
                            state.open = true;
                            state.delivered = true;
                            state.snapshot.as_ref().is_none_or(|snapshot| snapshot.generation < generation.generation)
                        };
                        if needs_read {
                            let _read = self.reads.lock().await;
                            let covered = self.state.lock().expect("catalog follower poisoned").snapshot
                                .as_ref().is_some_and(|snapshot| snapshot.generation >= generation.generation);
                            if !covered {
                                if let Err(error) = self.refresh_locked(port.as_ref()).await {
                                    if !invalid_catalog(&error) { break; }
                                }
                            }
                        }
                        self.changes.send_modify(|generation| *generation = generation.wrapping_add(1));
                    }
                    _ = tokio::time::sleep(cadence) => {
                        if !delivered { break; }
                        let _read = self.reads.lock().await;
                        if let Err(error) = self.refresh_locked(port.as_ref()).await {
                            if !invalid_catalog(&error) { break; }
                        }
                    }
                }
            }
            self.disconnected();
            if !delivered {
                tokio::time::sleep(RETRY).await;
            }
        }
    }
}

fn backstop(delivered: bool, legacy: Duration) -> Duration {
    if delivered {
        BACKSTOP
    } else {
        legacy
    }
}

fn invalid_catalog(error: &CallError) -> bool {
    matches!(
        error.not_sent_cause(),
        Some(subc_client_rs::NotSentCause::InvalidResponse)
    )
}

/// Checks whether the named module declares a management operation.
pub fn contains_management_operation(catalog: &CatalogList, module: &str, op: &str) -> bool {
    catalog.modules.iter().any(|entry| {
        entry.module_id == module
            && (entry.control_ops.iter().any(|declared| declared == op)
                || entry.roles.iter().any(|role| match role {
                    subc_protocol::manifest::ProviderRole::ManagementSurface {
                        operations, ..
                    } => operations.iter().any(|operation| operation.name == op),
                    subc_protocol::manifest::ProviderRole::InternalService {
                        operations, ..
                    } => operations.iter().any(|operation| operation == op),
                    _ => false,
                }))
    })
}

fn contains(catalog: &CatalogList, module: &str, op: &str) -> bool {
    if module.is_empty() && op.is_empty() {
        return true;
    }
    catalog.modules.iter().any(|entry| {
        (module.is_empty() || entry.module_id == module)
            && (op.is_empty()
                || entry.control_ops.iter().any(|declared| declared == op)
                || entry.roles.iter().any(|role| match role {
                    subc_protocol::manifest::ProviderRole::ManagementSurface {
                        operations, ..
                    } => operations.iter().any(|operation| operation.name == op),
                    subc_protocol::manifest::ProviderRole::ToolProvider { tools, .. } => {
                        tools.iter().any(|tool| tool.name == op)
                    }
                    subc_protocol::manifest::ProviderRole::InternalService {
                        operations, ..
                    } => operations.iter().any(|operation| operation == op),
                    _ => false,
                })
                || entry
                    .capabilities
                    .as_ref()
                    .is_some_and(|caps| caps.provides.iter().any(|cap| cap == op)))
    })
}

/// One watch follower per daemon connection; catalog reads use its snapshot.
pub struct CatalogConsumer {
    consumer: Arc<SubcConsumer>,
    follower: Arc<Follower>,
    task: Mutex<Option<JoinHandle<()>>>,
    primary: Primary,
}

pub type CatalogSlot = Arc<tokio::sync::Mutex<Option<Arc<CatalogConsumer>>>>;

impl CatalogConsumer {
    pub fn catalog_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.follower.changes.subscribe()
    }
    pub async fn connect(
        path: impl AsRef<Path>,
        options: ConsumerOptions,
    ) -> Result<Self, ConsumerError> {
        let path = path.as_ref();
        let primary = Primary::for_path(path);
        let consumer = Arc::new(SubcConsumer::connect(path, options).await?);
        let follower = Arc::new(Follower::default());
        let weak = Arc::downgrade(&follower);
        consumer.on_connection_state(move |_| {
            if let Some(follower) = weak.upgrade() {
                follower.disconnected();
            }
        });
        Ok(Self {
            consumer,
            follower,
            task: Mutex::new(None),
            primary,
        })
    }

    fn start(&self, catalog: &CatalogList) {
        if !catalog.subc_ops.iter().any(|op| op == "catalog.watch") {
            return;
        }
        let mut task = self.task.lock().expect("catalog follower task poisoned");
        if task.is_none() {
            *task = Some(tokio::spawn(
                self.follower
                    .clone()
                    .follow_primary(self.consumer.clone(), self.primary.clone()),
            ));
        }
    }

    pub fn catalog_watch_open(&self) -> bool {
        let state = self
            .follower
            .state
            .lock()
            .expect("catalog follower poisoned");
        state.open && state.epoch == self.consumer.current_epoch()
    }

    /// The last valid snapshot on the current watch, without a catalog read.
    ///
    /// Readers share the follower's copy: it lists every module's manifest,
    /// and several of them hold on to one while they wait for the next.
    pub fn watched_catalog(&self) -> Option<Arc<CatalogList>> {
        self.follower
            .snapshot(self.consumer.current_epoch())
            .map(|snapshot| snapshot.catalog.clone())
    }

    pub(crate) fn observed_revision(&self) -> (u64, Option<u64>) {
        let epoch = self.consumer.current_epoch();
        let state = self
            .follower
            .state
            .lock()
            .expect("catalog follower poisoned");
        let generation = (state.epoch == epoch)
            .then(|| state.snapshot.as_ref().map(|catalog| catalog.generation))
            .flatten();
        (epoch, generation)
    }

    pub async fn catalog_list(&self) -> Result<Arc<CatalogList>, CallError> {
        let catalog = self.follower.list(self.consumer.as_ref()).await?;
        self.start(&catalog);
        Ok(catalog.catalog.clone())
    }

    pub async fn catalog_for(&self, module: &str, op: &str) -> Result<Arc<CatalogList>, CallError> {
        Ok(self.shared_catalog_for(module, op).await?.catalog.clone())
    }

    pub(crate) async fn consent_catalog(
        &self,
    ) -> Result<crate::consent_client::ConsentCatalog, CallError> {
        let snapshot = self
            .shared_catalog_for("", crate::consent_client::CAPABILITY)
            .await?;
        snapshot.consent_catalog()
    }

    async fn shared_catalog_for(
        &self,
        module: &str,
        op: &str,
    ) -> Result<Arc<CatalogSnapshot>, CallError> {
        let catalog = self
            .follower
            .catalog_for(self.consumer.as_ref(), module, op)
            .await?;
        self.start(&catalog);
        Ok(catalog)
    }
}

impl Deref for CatalogConsumer {
    type Target = SubcConsumer;
    fn deref(&self) -> &Self::Target {
        &self.consumer
    }
}

impl Drop for CatalogConsumer {
    fn drop(&mut self) {
        if let Some(task) = self
            .task
            .lock()
            .expect("catalog follower task poisoned")
            .take()
        {
            task.abort();
        }
    }
}

/// Read declared catalog entries, rejecting an undecodable raw fallback reply.
pub async fn read_daemon_catalog(
    path: &Path,
    slot: &CatalogSlot,
) -> Result<CatalogList, ManagerOpError> {
    match read_daemon_catalog_for(path, slot, "", "").await? {
        CatalogRead::Typed(snapshot) => Ok(CatalogList::clone(&snapshot.catalog)),
        CatalogRead::Raw(modules) => decode_raw_entries(modules).map_err(catalog_decode_error),
    }
}

fn decode_raw_entries(modules: Vec<Value>) -> serde_json::Result<CatalogList> {
    Ok(CatalogList {
        // The raw probe retains only the module entries, not watch metadata.
        generation: 0,
        modules: modules
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<_, _>>()?,
        subc_ops: Vec::new(),
    })
}

#[cfg(test)]
#[test]
fn raw_catalog_management_entries_decode_without_discarding_bad_entries() {
    let entry = serde_json::json!({"module_id": "owner", "control_ops": [], "roles": [{
        "role": "management_surface", "operations": [{"name": "move.test", "kind": "query"}],
        "config_schema": {}, "observability": [], "identity_scope": []
    }]});
    let catalog = decode_raw_entries(vec![entry.clone()]).unwrap();
    assert!(contains_management_operation(
        &catalog,
        "owner",
        "move.test"
    ));
    assert!(!contains_management_operation(
        &catalog,
        "different-owner",
        "move.test"
    ));
    assert!(decode_raw_entries(vec![entry, serde_json::json!(42)]).is_err());
}

pub async fn read_daemon_catalog_modules(
    connection_file_path: &Path,
    slot: &crate::catalog_follower::CatalogSlot,
) -> Result<Vec<Value>, ManagerOpError> {
    read_daemon_catalog_modules_for(connection_file_path, slot, "", "").await
}

pub async fn read_daemon_catalog_modules_for(
    connection_file_path: &Path,
    slot: &crate::catalog_follower::CatalogSlot,
    module: &str,
    op: &str,
) -> Result<Vec<Value>, ManagerOpError> {
    match read_daemon_catalog_for(connection_file_path, slot, module, op).await? {
        CatalogRead::Typed(snapshot) => snapshot.modules_json().map_err(catalog_decode_error),
        CatalogRead::Raw(modules) => Ok(modules),
    }
}

pub(crate) async fn read_daemon_flow_approval_owner(
    path: &Path,
    slot: &CatalogSlot,
) -> Result<bool, ManagerOpError> {
    match read_daemon_catalog_for(path, slot, "", "").await? {
        CatalogRead::Typed(snapshot) => Ok(snapshot.basal_owner),
        CatalogRead::Raw(modules) => Ok(crate::flow_approvals::basal_owns_approvals(&modules)),
    }
}

/// [`CatalogAnswers`] for the current catalog: from the follower's snapshot, where they
/// were computed when it was built, or from a raw fallback read.
pub async fn read_daemon_catalog_answers(
    path: &Path,
    slot: &CatalogSlot,
) -> Result<CatalogAnswers, ManagerOpError> {
    read_daemon_catalog_answers_for(path, slot, "").await
}

async fn read_daemon_catalog_answers_for(
    path: &Path,
    slot: &CatalogSlot,
    capability: &str,
) -> Result<CatalogAnswers, ManagerOpError> {
    match read_daemon_catalog_for(path, slot, "", capability).await? {
        CatalogRead::Typed(snapshot) => snapshot.answers.clone().map_err(catalog_decode_error),
        CatalogRead::Raw(modules) => Ok(CatalogAnswers::from_modules(&modules)),
    }
}

fn catalog_decode_error(error: impl std::fmt::Display) -> ManagerOpError {
    ManagerOpError::executor(format!("decode catalog.list response: {error}"))
}

enum CatalogRead {
    Typed(Arc<CatalogSnapshot>),
    Raw(Vec<Value>),
}

pub async fn shared_daemon_catalog_consumer(
    path: &Path,
    slot: &CatalogSlot,
) -> Result<Arc<CatalogConsumer>, ManagerOpError> {
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut current = slot.lock().await;
        if current.is_none() {
            let consumer = CatalogConsumer::connect(path, Default::default()).await?;
            *current = Some(Arc::new(consumer));
        }
        Ok::<_, subc_client_rs::ConsumerError>(current.as_ref().unwrap().clone())
    })
    .await
    .map_err(|error| ManagerOpError::executor(format!("connect catalog consumer: {error}")))?
    .map_err(|error| ManagerOpError::executor(format!("connect catalog consumer: {error}")))
}

async fn read_daemon_catalog_for(
    connection_file_path: &Path,
    slot: &CatalogSlot,
    module: &str,
    op: &str,
) -> Result<CatalogRead, ManagerOpError> {
    let consumer = match shared_daemon_catalog_consumer(connection_file_path, slot).await {
        Ok(consumer) => consumer,
        Err(_) => {
            return read_daemon_catalog_modules_once(connection_file_path)
                .await
                .map(CatalogRead::Raw)
        }
    };
    let started = tokio::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(3),
        consumer.shared_catalog_for(module, op),
    )
    .await
    .map_err(|_| {
        ManagerOpError::executor(format!(
            "catalog.list: core's deadline elapsed after {} ms",
            started.elapsed().as_millis()
        ))
    })?
    .map(CatalogRead::Typed)
    .map_err(|error| ManagerOpError::executor(format!("catalog.list: {error}")))
}

/// Read the current endpoint from disk for each probe. A reply with no present
/// modules reports an empty catalog; an invalid reply is still an error.
pub async fn read_daemon_catalog_modules_once(
    connection_file_path: &Path,
) -> Result<Vec<Value>, ManagerOpError> {
    let conn = connection_file::read(connection_file_path)
        .map_err(|error| ManagerOpError::executor(format!("read subc connection file: {error}")))?;
    let endpoint = conn
        .endpoints
        .first()
        .cloned()
        .ok_or_else(|| ManagerOpError::executor("subc connection file has no endpoints"))?;
    let gate = crate::fetch_plan::transport::shared_gate();
    let _slot = gate
        .acquire()
        .await
        .map_err(|message| ManagerOpError::executor(format!("catalog.list queue: {message}")))?;
    let mut stream = crate::fetch_plan::transport::retry_handshake(|| async {
        let started = tokio::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(3), async {
        let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .map_err(|error| {
                (ManagerOpError::executor(format!("request not sent: connect subc catalog socket: {error}")), false)
            })?;
        authenticate_client(&mut stream, &conn, Duration::from_secs(2))
            .await
            .map_err(|error| {
                let retryable = crate::fetch_plan::transport::eof_before_server_proof(&error);
                (ManagerOpError::executor(format!("request not sent: authenticate subc catalog socket: {error}")), retryable)
            })?;
        Ok::<_, (ManagerOpError, bool)>(stream)
        }).await.map_err(|_| (ManagerOpError::executor(format!(
            "catalog.list connect/authentication: request not sent: core's deadline elapsed after {} ms",
            started.elapsed().as_millis()
        )), false))?
    }, |(_, retryable)| *retryable).await.map_err(|(error, _)| error)?;
    let started = tokio::time::Instant::now();
    let mut stage = "write request (send status unknown)";
    tokio::time::timeout(Duration::from_secs(3), async {
        let body = serde_json::to_vec(&json!({ "op": "catalog.list" }))
            .map_err(|error| ManagerOpError::executor(format!("request not sent: encode catalog.list: {error}")))?;
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            42,
            body,
        )
        .map_err(|error| ManagerOpError::executor(format!("request not sent: build catalog.list frame: {error}")))?;
        write_frame(&mut stream, &frame).await.map_err(|error| {
            ManagerOpError::executor(format!("catalog.list write request (send status unknown): {error}"))
        })?;
        stage = "read response (request sent)";
        loop {
            let frame = read_frame(&mut stream)
                .await
                .map_err(|error| {
                    ManagerOpError::executor(format!("catalog.list read response (request sent): {error}"))
                })?
                .ok_or_else(|| ManagerOpError::executor("catalog.list read response (request sent): subc catalog socket closed"))?;
            if frame.header.channel != 0 || frame.header.corr != 42 {
                continue;
            }
            match frame.header.ty {
                FrameType::Response => {
                    let mut value: Value = serde_json::from_slice(&frame.body).map_err(|error| {
                        ManagerOpError::executor(format!("decode catalog.list response: {error}"))
                    })?;
                    let Some(Value::Array(mut modules)) = value.get_mut("modules").map(Value::take) else {
                        return Err(ManagerOpError::executor("catalog.list read response (request sent): the reply has no `modules` list"));
                    };
                    modules.retain(raw_catalog_entry_is_present);
                    return Ok(modules);
                }
                FrameType::Error => {
                    let value: Value = serde_json::from_slice(&frame.body).unwrap_or(Value::Null);
                    return Err(ManagerOpError::executor(format!(
                        "catalog.list error: {value}"
                    )));
                }
                _ => {}
            }
        }
    })
    .await
    .map_err(|_| ManagerOpError::executor(format!(
        "catalog.list {stage}: core's deadline elapsed after {} ms",
        started.elapsed().as_millis()
    )))?
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod raw_probe_tests {
    use super::*;
    mod display_tests;
    use crate::task_lifecycle::broca_resume::{
        broca_resume_provider_health, broca_supervisor_modules,
    };
    use subc_transport::authenticate_server;
    use tokio::net::{TcpListener, TcpSocket};

    const DAEMON_ID: [u8; 16] = [0; 16];
    const DAEMON_VERSION: &str = "0.46.0";
    pub(crate) const ACCEPTING: &[u8] =
        include_bytes!("../../../test-vectors/catalog-state-v1/catalog-list.accepting.reply.json");
    pub(crate) const WARMING: &[u8] =
        include_bytes!("../../../test-vectors/catalog-state-v1/catalog-list.warming.reply.json");
    pub(crate) const WARMING_ERROR: &[u8] =
        include_bytes!("../../../test-vectors/catalog-state-v1/route-open.warming.error.json");

    fn catalog_state_replies() -> Vec<(Vec<u8>, &'static str, bool)> {
        let mut replies = vec![
            (ACCEPTING.to_vec(), "restarting", true),
            (WARMING.to_vec(), "restarting", true),
        ];
        // The recording only covers running and restarting. Change only the state
        // of a recorded row for the other states defined by the catalog contract.
        let mut synthetic: Value = serde_json::from_slice(WARMING).unwrap();
        for (state, present) in [
            ("starting", true),
            ("stopped", false),
            ("disabled", false),
            ("failed", false),
            ("future-state", false),
        ] {
            synthetic["modules"][0]["state"] = json!(state);
            replies.push((serde_json::to_vec(&synthetic).unwrap(), state, present));
        }
        replies
    }

    fn write_connection_file(path: &Path, port: Option<u16>, key: &[u8; 32]) {
        let endpoints: Vec<_> = port
            .into_iter()
            .map(|port| json!({"host": "127.0.0.1", "port": port}))
            .collect();
        let body = json!({
            "schema": 1,
            "endpoints": endpoints,
            "key": key,
            "daemon_id": DAEMON_ID,
            "pid": std::process::id(),
            "daemon_ver": DAEMON_VERSION
        });
        std::fs::write(path, serde_json::to_vec(&body).unwrap()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
    }

    async fn reply(listener: &TcpListener, key: &[u8; 32], op: &str, body: Value) {
        reply_bytes(listener, key, op, serde_json::to_vec(&body).unwrap()).await;
    }

    async fn reply_bytes(listener: &TcpListener, key: &[u8; 32], op: &str, body: Vec<u8>) {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (mut stream, _) = listener.accept().await.unwrap();
            authenticate_server(
                &mut stream,
                key,
                &DAEMON_ID,
                DAEMON_VERSION,
                Duration::from_secs(2),
            )
            .await
            .unwrap();
            let request = read_frame(&mut stream).await.unwrap().unwrap();
            assert_eq!(request.header.ty, FrameType::Request);
            assert_eq!(
                serde_json::from_slice::<Value>(&request.body).unwrap()["op"],
                op
            );
            let response = Frame::build(
                FrameType::Response,
                Flags::new(false, Priority::Passive, false),
                request.header.channel,
                request.header.epoch,
                request.header.corr,
                body,
            )
            .unwrap();
            write_frame(&mut stream, &response).await.unwrap();
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "did not reply to {op} on {}",
                listener.local_addr().unwrap()
            )
        });
    }

    async fn assert_probe_rows(
        path: &Path,
        listener: &TcpListener,
        key: &[u8; 32],
        rows: &[Value],
    ) {
        let (catalog, ()) = tokio::join!(
            read_daemon_catalog_modules_once(path),
            reply(listener, key, "catalog.list", json!({"modules": rows})),
        );
        assert_eq!(catalog.unwrap(), rows);
        let (health, ()) = tokio::join!(
            broca_resume_provider_health(path),
            reply(
                listener,
                key,
                "supervisor.list",
                json!({"result": {"modules": rows}})
            ),
        );
        assert_eq!(health.as_deref(), Some(rows));
    }

    pub(crate) struct RawFallback {
        scratch: prefrontal_test_support::ScratchDir,
        listener: TcpListener,
    }

    impl RawFallback {
        const KEY: [u8; 32] = [3; 32];

        pub(crate) async fn new() -> Self {
            let scratch = prefrontal_test_support::ScratchDir::new("raw-catalog-fallback");
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let fixture = Self { scratch, listener };
            write_connection_file(
                &fixture.path(),
                Some(fixture.listener.local_addr().unwrap().port()),
                &Self::KEY,
            );
            fixture
        }

        pub(crate) fn path(&self) -> std::path::PathBuf {
            self.scratch.path().join("connection.json")
        }

        pub(crate) async fn reply(self, modules: Vec<Value>) {
            // End the SDK consumer's first handshake so the reader uses the raw probe.
            let (stream, _) = tokio::time::timeout(Duration::from_secs(5), self.listener.accept())
                .await
                .unwrap()
                .unwrap();
            drop(stream);
            reply(
                &self.listener,
                &Self::KEY,
                "catalog.list",
                json!({"modules": modules}),
            )
            .await;
        }

        pub(crate) async fn read_recorded_list(body: &[u8]) -> Vec<Value> {
            let daemon = Self::new().await;
            let path = daemon.path();
            let (catalog, ()) = tokio::join!(
                read_daemon_catalog_modules_once(&path),
                reply_bytes(&daemon.listener, &Self::KEY, "catalog.list", body.to_vec()),
            );
            catalog.unwrap()
        }
    }

    #[tokio::test]
    async fn catalog_state_recorded_list_keeps_restarting_entries() {
        for (body, state, present) in catalog_state_replies() {
            let daemon = RawFallback::new().await;
            let path = daemon.path();
            let read = async {
                let consumer = CatalogConsumer::connect(&path, Default::default())
                    .await
                    .unwrap();
                consumer.catalog_list().await.unwrap()
            };
            let (catalog, ()) = tokio::join!(
                read,
                reply_bytes(&daemon.listener, &RawFallback::KEY, "catalog.list", body),
            );
            assert_eq!(
                catalog.modules.len(),
                usize::from(present),
                "typed presence: {state}"
            );
            if let Some(entry) = catalog.modules.first() {
                assert_eq!(entry.module_id, "sample-reader");
                assert!(!entry.ready);
            }
        }
    }

    #[tokio::test]
    async fn catalog_state_recorded_raw_list_keeps_restarting_entries() {
        for (body, state, present) in catalog_state_replies() {
            let daemon = RawFallback::new().await;
            let path = daemon.path();
            let (modules, ()) = tokio::join!(
                read_daemon_catalog_modules_once(&path),
                reply_bytes(&daemon.listener, &RawFallback::KEY, "catalog.list", body),
            );
            let modules = modules.unwrap();
            assert_eq!(modules.len(), usize::from(present), "raw presence: {state}");
            if let Some(entry) = modules.first() {
                assert_eq!(entry["module_id"], "sample-reader");
                assert_eq!(entry["ready"], false);
                assert!(entry.get("nonce_verified").is_none());
            }
        }
    }

    #[tokio::test]
    async fn typed_catalog_only_exposes_running_and_legacy_entries() {
        let daemon = RawFallback::new().await;
        let path = daemon.path();
        let read = async {
            let consumer = CatalogConsumer::connect(&path, Default::default())
                .await
                .unwrap();
            consumer.catalog_list().await.unwrap()
        };
        let (catalog, ()) = tokio::join!(
            read,
            reply(
                &daemon.listener,
                &RawFallback::KEY,
                "catalog.list",
                json!({
                    "op": "catalog.list", "generation": 7, "subc_ops": [],
                    "modules": [
                        {"module_id": "running", "state": "running", "roles": [], "control_ops": []},
                        {"module_id": "stopped", "state": "stopped", "roles": [], "control_ops": []},
                        {"module_id": "legacy", "roles": [], "control_ops": []},
                        {"module_id": "unknown", "state": "future-state", "roles": [], "control_ops": []},
                    ]
                })
            ),
        );
        assert_eq!(catalog.generation, 7);
        let modules: Vec<_> = catalog
            .modules
            .iter()
            .map(|entry| entry.module_id.as_str())
            .collect();
        assert_eq!(modules, ["running", "legacy"]);
    }

    #[tokio::test]
    async fn raw_catalog_keeps_fallback_rows_without_lifecycle_state() {
        let daemon = RawFallback::new().await;
        let path = daemon.path();
        let slot = CatalogSlot::default();
        let legacy = json!({"module_id": "legacy", "ready": false});
        let running = json!({"module_id": "running", "state": "running", "ready": false});
        let mut rows = vec![legacy.clone(), running.clone()];
        for state in [Value::Null, json!(42)] {
            rows.push(json!({"module_id": "other", "state": state, "ready": false}));
        }
        let (catalog, ()) = tokio::join!(
            read_daemon_catalog_modules(&path, &slot),
            daemon.reply(rows),
        );
        assert_eq!(catalog.unwrap(), vec![legacy, running]);
    }

    #[tokio::test]
    async fn raw_probes_follow_rotated_file_and_distinguish_absence() {
        let temp = tempfile::Builder::new()
            .prefix("raw-probes-")
            .tempdir_in(prefrontal_test_support::scratch_root())
            .unwrap();
        let path = temp.path().join("connection.json");
        let old = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let new = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let old_key = [1; 32];
        let new_key = [2; 32];
        write_connection_file(&path, Some(old.local_addr().unwrap().port()), &old_key);
        assert_probe_rows(&path, &old, &old_key, &[json!({"module_id": "old"})]).await;

        write_connection_file(&path, Some(new.local_addr().unwrap().port()), &new_key);
        assert_probe_rows(&path, &new, &new_key, &[json!({"module_id": "new"})]).await;
        assert_probe_rows(&path, &new, &new_key, &[]).await;

        // Reserve the port without listening so another test cannot take it.
        let refused = TcpSocket::new_v4().unwrap();
        refused.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        write_connection_file(&path, Some(refused.local_addr().unwrap().port()), &new_key);
        let error = read_daemon_catalog_modules_once(&path).await.unwrap_err();
        assert!(
            error.message.contains("connect subc catalog socket"),
            "{error:?}"
        );
        assert_eq!(broca_supervisor_modules(&path).await, None);
        assert_eq!(broca_resume_provider_health(&path).await, None);

        write_connection_file(&path, None, &new_key);
        assert!(read_daemon_catalog_modules_once(&path).await.is_err());
        assert_eq!(broca_supervisor_modules(&path).await, None);
        assert_eq!(broca_resume_provider_health(&path).await, None);
    }
}
