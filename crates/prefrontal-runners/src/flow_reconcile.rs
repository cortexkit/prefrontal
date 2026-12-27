//! Durable per-agent flow reconciliation. Planning and reply settlement are
//! serialized, but the wire call is not: removal must overtake a paused ensure.
use prefrontal_core::held_memory::HeldBytes;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use prefrontal_core_store::flow_instance::{
    FlowInstanceRow, InstanceMarker, InstanceOp, InstanceReply, ReplyDisposition,
    PACKAGE_HAS_PARAMS,
};
use prefrontal_core_store::flow_package::PackageApprovalState;
use prefrontal_core_store::{AlfonsoCoreStore, PersonaActivationTarget, PersonaLedgerScope};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::ErrorBody;

use crate::basal_core_client::{
    BasalCoreClient, BasalCoreError, FlowPersona, InstanceEnsureParams, InstanceRemoveParams,
};
use crate::flow_package_resolve::{
    active_references, active_references_for_preview, resolve_active_packages,
    ResolvedPackageReference, NO_FLOWS_ROOT,
};
use crate::persona::manifest::{CatalogFlowRef, CatalogTier};
use crate::BoxFuture;
use prefrontal_core_store::catalog_reconcile::is_replaced_swe_head_builtin_flow;

mod superseded_templates;
mod swe_head_rollout;
pub mod template_instances;

struct Prepared {
    markers: Vec<InstanceMarker>,
    target: Option<PersonaActivationTarget>,
    references: Vec<ResolvedPackageReference>,
}

/// Basal refusals saying another computer (`agent_moved`) or an archive
/// (`agent_archived`) holds the agent. They are not failures of the instance:
/// the durable marker is kept and sent again once the agent is held here.
const AGENT_AWAY_REFUSALS: [&str; 2] = ["agent_moved", "agent_archived"];

// Basal can attach persona details to transient errors that say nothing about
// whether the persona may attach the requested package version.
fn retryable_ensure_refusal(code: &str, basal_owns_approvals: bool) -> bool {
    matches!(
        code,
        "agent_registry_unavailable"
            | "identity_unavailable"
            | "version_unregistered"
            | "persona_catalog_unavailable"
    ) || (basal_owns_approvals && code == "version_pending")
}

fn error(e: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new("flow_reconcile_unavailable", e.to_string())
}

fn persona_binding_refusal(persona: &FlowPersona, version: i64) -> String {
    format!(
        "persona_binding_refused:{}:{}:{}:{}:{version}",
        persona.id,
        persona.digest,
        persona.source.kind,
        persona.source.module.unwrap_or_default()
    )
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FlowAction {
    Ensure,
    Remove,
    Keep,
    Pending,
}

/// A flush reports intent only. Completion is observed from the instance rows
/// by persona.check, never inferred from scheduling a task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueuedFlow {
    pub package: String,
    pub action: FlowAction,
    pub reason: Option<String>,
    pub state: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ParkedInstance {
    pub flow_id: String,
    #[serde(skip)]
    pub name: String,
    pub agent_id: String,
    pub generation: i64,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    Removed,
    Version(i64),
    Pending(String),
}

/// The first matching case wins. Pending targets (cases 3 and 4) deliberately
/// do not request an ensure, even when the declared version changed.
fn decide(
    terminal: bool,
    row: &FlowInstanceRow,
    effective: Option<i64>,
    approved_registered: bool,
    confirmed_approved: bool,
    effective_state: Option<PackageApprovalState>,
    reason: String,
) -> Target {
    if terminal || row.declared_version.is_none() || row.recorded_conflict.is_some() || row.disabled
    {
        Target::Removed // case 1
    } else if approved_registered {
        Target::Version(effective.expect("approved effective version")) // case 2
    } else if confirmed_approved
        || (row.confirmed_version.is_none()
            && !matches!(
                effective_state,
                Some(PackageApprovalState::Declined | PackageApprovalState::Revoked)
            ))
    {
        Target::Pending(reason) // cases 3 and 4
    } else {
        Target::Removed // case 5
    }
}

#[derive(Default)]
struct AgentWork {
    failures: u32,
    retry_at: i64,
}

pub struct AgentSlot {
    work: Arc<tokio::sync::Mutex<AgentWork>>,
    retire_when_idle: bool,
}

struct AgentLock<'a> {
    reconciler: &'a FlowReconciler,
    agent: &'a str,
    work: Option<Arc<tokio::sync::Mutex<AgentWork>>>,
}

impl std::ops::Deref for AgentLock<'_> {
    type Target = tokio::sync::Mutex<AgentWork>;

    fn deref(&self) -> &Self::Target {
        self.work.as_deref().unwrap()
    }
}

impl Drop for AgentLock<'_> {
    fn drop(&mut self) {
        let mut agents = self.reconciler.agents.lock().unwrap();
        // Release the lease while holding the map lock, so the last holder or
        // waiter can retire the slot without a new caller taking the old lock.
        drop(self.work.take());
        if agents.get(self.agent).is_some_and(|slot| {
            slot.retire_when_idle
                && Arc::strong_count(&slot.work) == 1
                && self.reconciler.retry_trigger(self.agent).is_none()
        }) {
            agents.remove(self.agent);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AgentPass {
    Direct,
    Recovery,
    Sweep,
    /// Part of a sweep, for an agent whose package version changed. The change
    /// can be what its last failure waited for, so it runs before its backoff ends.
    ChangedVersion,
}

pub use crate::flow_approvals::FlowCatalogSource;

pub struct DaemonFlowCatalogSource {
    pub connection_file: PathBuf,
    pub catalog_consumer: crate::catalog_follower::CatalogSlot,
}

#[async_trait::async_trait]
impl FlowCatalogSource for DaemonFlowCatalogSource {
    async fn read(&self) -> Result<Vec<Value>, ErrorBody> {
        crate::catalog_follower::read_daemon_catalog_modules(
            &self.connection_file,
            &self.catalog_consumer,
        )
        .await
        .map_err(|failure| error(failure.message))
    }

    async fn read_basal_owner(&self) -> Result<bool, ErrorBody> {
        let owns_approvals = crate::catalog_follower::read_daemon_flow_approval_owner(
            &self.connection_file,
            &self.catalog_consumer,
        )
        .await
        .map_err(|failure| error(failure.message))?;
        if !owns_approvals {
            return Err(ErrorBody::new(
                crate::flow_approvals::CAPABILITY_REQUIRED,
                crate::flow_approvals::CAPABILITY_REQUIRED_MESSAGE,
            ));
        }
        Ok(true)
    }
}

#[cfg(any(test, feature = "test-support"))]
pub struct FixedFlowCatalog(pub Vec<Value>);

#[cfg(any(test, feature = "test-support"))]
impl FixedFlowCatalog {
    pub fn basal_approvals() -> Self {
        Self(vec![
            json!({"module_id":"basal", "capabilities":{"provides":[crate::flow_approvals::CAPABILITY]}}),
        ])
    }
}

#[cfg(any(test, feature = "test-support"))]
#[async_trait::async_trait]
impl FlowCatalogSource for FixedFlowCatalog {
    async fn read(&self) -> Result<Vec<Value>, ErrorBody> {
        Ok(self.0.clone())
    }
}

#[cfg(any(test, feature = "test-support"))]
pub struct MutableFlowCatalog(pub Mutex<Result<Vec<Value>, ErrorBody>>);

#[cfg(any(test, feature = "test-support"))]
#[async_trait::async_trait]
impl FlowCatalogSource for MutableFlowCatalog {
    async fn read(&self) -> Result<Vec<Value>, ErrorBody> {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PackageCardTrigger {
    Flush,
    FirstServe,
    Reconcile,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum DiagnosticKey {
    Reference(String, u64),
    Prepare,
    Schedule,
    Sweep,
    RecoveryReferences,
    Health,
    ApprovalProvider,
    HeldEmbeddedPackage(String, u64),
}

const MAX_FLOW_DIAGNOSTICS: usize = 4096;

#[derive(Default)]
struct FlowDiagnostics {
    entries: HashMap<(String, DiagnosticKey), ([u8; 32], u64)>,
    sequence: u64,
}

impl FlowDiagnostics {
    fn changed(&mut self, key: (String, DiagnosticKey), fingerprint: Option<[u8; 32]>) -> bool {
        let Some(fingerprint) = fingerprint else {
            return self.entries.remove(&key).is_some();
        };
        self.sequence += 1;
        if let Some((previous, touched)) = self.entries.get_mut(&key) {
            let changed = *previous != fingerprint;
            *previous = fingerprint;
            *touched = self.sequence;
            return changed;
        }
        if self.entries.len() >= MAX_FLOW_DIAGNOSTICS {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, (_, touched))| *touched)
                .map(|(key, _)| key.clone())
                .expect("full diagnostics cache has entries");
            self.entries.remove(&oldest);
        }
        self.entries.insert(key, (fingerprint, self.sequence));
        true
    }
}

#[test]
fn flow_diagnostics_keep_recent_fingerprints_not_package_history() {
    let mut diagnostics = FlowDiagnostics::default();
    let active = (String::new(), DiagnosticKey::Sweep);
    assert!(diagnostics.changed(active.clone(), Some([0; 32])));
    for version in 0..MAX_FLOW_DIAGNOSTICS + 32 {
        let package = (
            String::new(),
            DiagnosticKey::HeldEmbeddedPackage("package".into(), version as u64),
        );
        assert!(diagnostics.changed(package, Some([1; 32])));
        assert!(!diagnostics.changed(active.clone(), Some([0; 32])));
    }
    assert_eq!(diagnostics.entries.len(), MAX_FLOW_DIAGNOSTICS);
    assert!(!diagnostics.entries.contains_key(&(
        String::new(),
        DiagnosticKey::HeldEmbeddedPackage("package".into(), 0)
    )));
    assert!(diagnostics.changed(active.clone(), Some([2; 32])));
    assert!(diagnostics.changed(active, None));
    assert_eq!(diagnostics.entries.len(), MAX_FLOW_DIAGNOSTICS - 1);
}

/// Create one shared reconciler per runtime. Its health accessor reads only a
/// precomputed snapshot; it performs no store, filesystem or network work.
pub struct FlowReconciler {
    pub store: Arc<AlfonsoCoreStore>,
    pub basal: Arc<BasalCoreClient>,
    pub approval_owner: Arc<crate::flow_approvals::ApprovalOwner>,
    presence: Option<Arc<crate::flow_presence::FlowPresence>>,
    pub agents: Mutex<HashMap<String, AgentSlot>>,
    in_flight: Mutex<HashMap<(String, i64), bool>>,
    swe_head_removal_reply: tokio::sync::Notify,
    health: RwLock<Vec<ParkedInstance>>,
    health_requests: std::sync::atomic::AtomicU64,
    /// How many of those requests the last read of the store covered.
    health_refresh: Mutex<u64>,
    diagnostics: Mutex<FlowDiagnostics>,
    logged_quiet_recovery: AtomicBool,
    #[cfg(test)]
    diagnostic_hashes: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    health_reads: std::sync::atomic::AtomicUsize,
    pub last_recovery_watermark:
        Mutex<Option<prefrontal_core_store::flow_instance::FlowRecoveryHighWaterMark>>,
    quiet_recovery_revision:
        Mutex<Option<prefrontal_core_store::flow_instance::FlowRecoveryRevision>>,
    /// Package versions whose approval changed since the last sweep went through
    /// the agents. They stay here until a sweep found the agents they reach.
    changed_versions: Mutex<BTreeSet<(String, i64)>>,
    #[cfg(test)]
    previews: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    agent_passes: Mutex<Vec<String>>,
    pub recovery_scans_skipped: std::sync::atomic::AtomicU64,
    pub recovery_scans_run: std::sync::atomic::AtomicU64,
    /// Agents to reconcile again once their backoff ends, with the trigger to
    /// use: their last pass failed or left a pending package without its
    /// approval card. Recovery runs these even when the watermark is
    /// unchanged, so a failure is never forgotten because nothing else moved.
    retries: Mutex<HashMap<String, (i64, PackageCardTrigger)>>,
    template_retirement_retries: Mutex<HashMap<String, AgentWork>>,
}

impl FlowReconciler {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("flow.agents", &self.agents, |agents, meter| {
            let each =
                std::mem::size_of::<(String, AgentSlot)>() + std::mem::size_of::<AgentWork>();
            let names: usize = agents.keys().map(|agent| agent.held_bytes(meter)).sum();
            (agents.len(), names + agents.len() * each)
        });
        report.collection("flow.in_flight", &self.in_flight);
        report.measured("flow.diagnostics", &self.diagnostics, |diagnostics, _| {
            // Only a fingerprint of each message is kept.
            const EACH: usize = 256;
            let entries = diagnostics.entries.len();
            (entries, entries * EACH)
        });
        self.basal.held_memory(report);
    }
}

impl FlowReconciler {
    pub fn version_changed(
        self: &Arc<Self>,
        change: &crate::flow_approvals::VersionChange,
    ) -> Result<(), ErrorBody> {
        use crate::flow_approvals::{VersionKind, VersionState};
        let rows = match change.kind {
            VersionKind::Package => self.store.flow_instances(None).map_err(error)?,
            VersionKind::Flow => self
                .store
                .flow_instance(&change.flow_id)
                .map_err(error)?
                .into_iter()
                .collect(),
        };
        // An approval can land between the ensure and its pending reply. A
        // second reconcile would see the existing call and skip it, so remember
        // the wake until that generation has recorded its reply.
        {
            let mut in_flight = self.in_flight.lock().unwrap();
            for row in rows {
                if change.kind == VersionKind::Package && row.package != change.flow_id {
                    continue;
                }
                if let Some(marker) = row.marker.filter(|m| matches!(m.operation, InstanceOp::Ensure { version } if version == i64::from(change.version))) {
                    if let Some(woke) = in_flight.get_mut(&(marker.flow_id, marker.generation)) {
                        *woke = true;
                    }
                }
            }
        }
        match change.kind {
            VersionKind::Package => {
                if change.state == VersionState::Active {
                    self.basal
                        .persona_package_answered(&change.flow_id, u64::from(change.version));
                }
                approval_changed(self, &change.flow_id, i64::from(change.version))
            }
            VersionKind::Flow => {
                if let Some(row) = self.store.flow_instance(&change.flow_id).map_err(error)? {
                    if row.marker.is_some_and(|m| matches!(m.operation, InstanceOp::Ensure { version } if version == i64::from(change.version))) {
                        self.queue_agent(&row.agent_id, PackageCardTrigger::Reconcile)?;
                    }
                }
                Ok(())
            }
        }
    }

    /// A reconciler that reads the catalog `presence` follows.
    pub fn follow(
        presence: &Arc<crate::flow_presence::FlowPresence>,
        store: &Arc<AlfonsoCoreStore>,
        client: &Arc<BasalCoreClient>,
    ) -> Arc<Self> {
        Self::new(
            store.clone(),
            client.clone(),
            Arc::new(DaemonFlowCatalogSource {
                connection_file: presence.connection_file.clone(),
                catalog_consumer: presence.slot.clone(),
            }),
        )
        .with_presence(presence.clone())
    }

    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        basal: Arc<BasalCoreClient>,
        catalog: Arc<dyn FlowCatalogSource>,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            basal,
            approval_owner: Arc::new(crate::flow_approvals::ApprovalOwner::new(catalog)),
            presence: None,
            agents: Mutex::new(HashMap::new()),
            in_flight: Mutex::new(HashMap::new()),
            swe_head_removal_reply: tokio::sync::Notify::new(),
            health: RwLock::new(Vec::new()),
            health_requests: Default::default(),
            health_refresh: Mutex::default(),
            diagnostics: Mutex::default(),
            logged_quiet_recovery: AtomicBool::new(false),
            #[cfg(test)]
            diagnostic_hashes: Default::default(),
            #[cfg(test)]
            health_reads: Default::default(),
            last_recovery_watermark: Mutex::new(None),
            quiet_recovery_revision: Mutex::new(None),
            changed_versions: Mutex::default(),
            #[cfg(test)]
            previews: Default::default(),
            #[cfg(test)]
            agent_passes: Mutex::default(),
            recovery_scans_skipped: std::sync::atomic::AtomicU64::new(0),
            recovery_scans_run: std::sync::atomic::AtomicU64::new(0),
            retries: Mutex::new(HashMap::new()),
            template_retirement_retries: Mutex::default(),
        })
    }
    pub fn with_presence(
        mut self: Arc<Self>,
        presence: Arc<crate::flow_presence::FlowPresence>,
    ) -> Arc<Self> {
        Arc::get_mut(&mut self)
            .expect("reconciler must not yet be shared")
            .presence = Some(presence);
        self
    }

    pub async fn flow_provider_absent(&self) -> bool {
        match &self.presence {
            Some(presence) => presence.check().await.absent,
            None => false,
        }
    }
    fn agent_lock<'a>(&'a self, agent: &'a str) -> AgentLock<'a> {
        let work = self
            .agents
            .lock()
            .unwrap()
            .entry(agent.into())
            .or_insert_with(|| AgentSlot {
                work: Default::default(),
                retire_when_idle: false,
            })
            .work
            .clone();
        AgentLock {
            reconciler: self,
            agent,
            work: Some(work),
        }
    }

    fn retire_untracked_agent_locks(&self, tracked: &BTreeSet<String>) {
        let mut agents = self.agents.lock().unwrap();
        let retries = self.retries.lock().unwrap();
        agents.retain(|agent, slot| {
            slot.retire_when_idle = !tracked.contains(agent);
            !slot.retire_when_idle
                || Arc::strong_count(&slot.work) > 1
                || retries.contains_key(agent)
        });
    }

    fn diagnostic_changed(&self, agent: &str, key: DiagnosticKey, state: Option<Value>) -> bool {
        // Diagnostics only answer whether to log again. They do not need the
        // error detail documents or old package versions for reconciliation.
        let fingerprint = state.map(|state| {
            #[cfg(test)]
            self.diagnostic_hashes.fetch_add(1, Ordering::Relaxed);
            Sha256::digest(state.to_string()).into()
        });
        self.diagnostics
            .lock()
            .unwrap()
            .changed((agent.to_owned(), key), fingerprint)
    }

    pub fn log_schedule(&self, agent: &str, step: &str, detail: Value) {
        if self.diagnostic_changed(
            agent,
            DiagnosticKey::Schedule,
            Some(json!({"step":step,"detail":detail})),
        ) {
            if matches!(step, "no_active_flow_references" | "not_held_here") {
                tracing::info!(agent_id = agent, step, detail = %detail, "flow reconciliation scheduling");
            } else {
                tracing::warn!(agent_id = agent, step, detail = %detail, "flow reconciliation scheduling");
            }
        }
    }

    pub fn forget_quiet_recovery(&self) {
        *self.quiet_recovery_revision.lock().unwrap() = None;
    }

    /// Makes the next sweep reconcile every agent that one of these package
    /// versions reaches, all of them in its one pass over the agents.
    pub fn note_changed_versions(&self, versions: impl IntoIterator<Item = (String, i64)>) {
        self.changed_versions.lock().unwrap().extend(versions);
    }

    pub fn recovery_revision(
        &self,
    ) -> Result<Option<prefrontal_core_store::flow_instance::FlowRecoveryRevision>, ErrorBody> {
        let revision = self.store.flow_recovery_revision().map_err(error)?;
        let mut quiet = self.quiet_recovery_revision.lock().unwrap();
        if quiet.is_some() && *quiet != revision {
            *quiet = None;
            // Equal aggregates can hide a change, such as two packages exchanging approval states.
            *self.last_recovery_watermark.lock().unwrap() = None;
        }
        Ok(revision)
    }

    pub fn quiet_at(
        &self,
        revision: Option<&prefrontal_core_store::flow_instance::FlowRecoveryRevision>,
        now: i64,
    ) -> Result<bool, ErrorBody> {
        let unchanged =
            revision.is_some() && self.quiet_recovery_revision.lock().unwrap().as_ref() == revision;
        Ok(unchanged
            && self.changed_versions.lock().unwrap().is_empty()
            && self.retries_due(now).is_empty()
            && !self.template_work_due(now)?)
    }

    pub fn log_sweep_skip(&self) {
        // Skipping recovery is a fleet transition, not an observation of each agent.
        if !self.logged_quiet_recovery.load(Ordering::Relaxed)
            && !self.logged_quiet_recovery.swap(true, Ordering::Relaxed)
        {
            tracing::info!(agent_id = "", step = "unchanged_watermark", detail = %r#"{"scope":"all_agents"}"#, "flow reconciliation scheduling");
        }
    }

    fn log_error(&self, agent: &str, key: DiagnosticKey, step: &str, failure: Option<&ErrorBody>) {
        let state = failure.map(|e| json!({"step":step,"error":e}));
        if self.diagnostic_changed(agent, key, state) {
            if let Some(e) = failure {
                tracing::warn!(agent_id = agent, step, code = %e.code, error_message = %e.message,
                    detail = ?e.detail, "flow reconciliation failed");
            }
        }
    }

    fn log_unregistered(
        &self,
        agent: &str,
        references: &[ResolvedPackageReference],
        basal_owns_approvals: bool,
    ) {
        // Forget resolved or withdrawn references so a later failure is a new change.
        self.diagnostics
            .lock()
            .unwrap()
            .entries
            .retain(|(owner, key), _| {
                owner != agent
                    || match key {
                        DiagnosticKey::Reference(package, version) => references.iter().any(|r| {
                            r.reference.package == *package
                                && r.reference.version == *version
                                && r.registration.is_none()
                                && r.catalog_template.is_none()
                                && !r.waits_for_basal_approvals()
                        }),
                        _ => true,
                    }
            });
        for reference in references {
            let package = &reference.reference.package;
            let version = reference.reference.version;
            let held_key = DiagnosticKey::HeldEmbeddedPackage(package.clone(), version);
            if reference.waits_for_basal_approvals() {
                if self.diagnostic_changed("", held_key, Some(json!({"reason":reference.reason}))) {
                    tracing::info!(package = %package, version, reason = ?reference.reason, "persona flow held until Basal handles flow approvals");
                }
                continue;
            }
            if basal_owns_approvals || reference.registration.is_some() {
                self.diagnostic_changed("", held_key, None);
            }
            if reference.registration.is_some() || reference.catalog_template.is_some() {
                continue;
            }
            if self.diagnostic_changed(
                agent,
                DiagnosticKey::Reference(package.clone(), version),
                Some(json!({"reason":reference.reason,"detail":reference.detail})),
            ) {
                // A registry ref in a saved revision may have no source in this
                // build by design. Keep warnings for missing local roots and
                // packages with a source that fail to register.
                if reference.reference.winning_tier == CatalogTier::Registry
                    && reference.reason.as_deref() == Some(NO_FLOWS_ROOT)
                {
                    tracing::debug!(agent_id = agent, package = %package, version,
                        reason = ?reference.reason, detail = ?reference.detail,
                        "flow package reference is unregistered");
                } else {
                    tracing::warn!(agent_id = agent, package = %package, version,
                        reason = ?reference.reason, detail = ?reference.detail,
                        "flow package reference is unregistered");
                }
            }
        }
    }

    pub fn health_snapshot(&self) -> Vec<ParkedInstance> {
        self.health.read().unwrap().clone()
    }

    fn refresh_health(&self) -> Result<(), ErrorBody> {
        let request = self.health_requests.fetch_add(1, Ordering::SeqCst) + 1;
        // A sweep and many replies can refresh concurrently. Serialize readers of
        // the store so an older projection cannot overwrite a newer snapshot.
        let mut covered = self.health_refresh.lock().unwrap();
        if *covered >= request {
            // While this caller waited, a read began that saw its change.
            return Ok(());
        }
        let requests = self.health_requests.load(Ordering::SeqCst);
        #[cfg(test)]
        self.health_reads.fetch_add(1, Ordering::Relaxed);
        *self.health.write().unwrap() = self
            .store
            .parked_flow_instances()
            .map_err(error)?
            .into_iter()
            .map(|(flow_id, agent_id, generation, name)| ParkedInstance {
                flow_id,
                name,
                agent_id,
                generation,
                reason: "generation_conflict".into(),
            })
            .collect();
        *covered = requests;
        Ok(())
    }

    fn references(&self, target: &str) -> Result<Vec<CatalogFlowRef>, ErrorBody> {
        active_references(&self.store, target).map_err(error)
    }

    fn target(&self, agent: &str) -> Result<Option<PersonaActivationTarget>, ErrorBody> {
        self.store
            .persona_target(&format!("agent:{agent}"))
            .map_err(error)
    }

    fn decision(
        &self,
        terminal: bool,
        row: &FlowInstanceRow,
        reference: Option<&ResolvedPackageReference>,
        basal_owns_approvals: bool,
    ) -> Result<Target, ErrorBody> {
        let declared = row.declared_version;
        let pin = match row.pin_version {
            Some(v)
                if self
                    .store
                    .flow_package(&row.package, v)
                    .map_err(error)?
                    .is_some_and(|p| {
                        basal_owns_approvals || p.approval_state == PackageApprovalState::Approved
                    }) =>
            {
                Some(v)
            }
            _ => None,
        };
        let effective = pin.or(declared);
        let package = effective
            .map(|v| self.store.flow_package(&row.package, v))
            .transpose()
            .map_err(error)?
            .flatten();
        let confirmed_approved = row
            .confirmed_version
            .map(|v| self.store.flow_package(&row.package, v))
            .transpose()
            .map_err(error)?
            .flatten()
            .is_some_and(|p| p.approval_state == PackageApprovalState::Approved);
        let source_ok = reference
            .is_some_and(|r| r.reason.is_none() && !r.conflicted && r.registration.is_some());
        let approved_registered = source_ok
            && package.as_ref().is_some_and(|p| {
                (basal_owns_approvals || p.approval_state == PackageApprovalState::Approved)
                    && !p.needs_registration
            });
        let reason = reference
            .and_then(|r| r.reason.clone())
            .or_else(|| package.as_ref().and_then(|p| p.last_error.clone()))
            .unwrap_or_else(|| {
                package
                    .as_ref()
                    .map_or("unregistered", |p| {
                        if p.needs_registration {
                            "package_needs_registration"
                        } else {
                            p.approval_state.as_str()
                        }
                    })
                    .into()
            });
        Ok(decide(
            terminal,
            row,
            effective,
            approved_registered,
            confirmed_approved,
            package.map(|p| p.approval_state),
            reason,
        ))
    }

    fn summary(row: &FlowInstanceRow, target: &Target) -> QueuedFlow {
        let (action, reason) = if matches!(target, Target::Removed)
            && row.last_error.as_deref() != Some("generation_conflict")
        {
            (FlowAction::Remove, None)
        } else if let Some(reason) = &row.last_error {
            (FlowAction::Pending, Some(reason.clone()))
        } else {
            match target {
                Target::Removed => (FlowAction::Remove, None),
                Target::Version(v)
                    if row.marker.is_none()
                        && row.removed_at_ms.is_none()
                        && row.confirmed_version == Some(*v) =>
                {
                    (FlowAction::Keep, None)
                }
                Target::Version(_) if row.marker.is_some() => {
                    (FlowAction::Pending, Some("outstanding_call".into()))
                }
                Target::Version(_) => (FlowAction::Ensure, None),
                Target::Pending(reason) => (FlowAction::Pending, Some(reason.clone())),
            }
        };
        QueuedFlow {
            package: row.package.clone(),
            action,
            reason,
            state: "queued",
        }
    }

    /// No network or source reads here. The summary is a best-known projection
    /// of the committed revision; background resolution may refine its reason.
    fn queued_summary(&self, agent: &str) -> Result<Vec<QueuedFlow>, ErrorBody> {
        #[cfg(test)]
        self.previews.fetch_add(1, Ordering::Relaxed);
        let target = self.target(agent)?;
        let (mut references, embedded_base) = match &target {
            Some(t) => active_references_for_preview(&self.store, &t.target).map_err(error)?,
            None => (Vec::new(), false),
        };
        let catalog_pairs = self.store.catalog_flow_pairs(Some(agent)).map_err(error)?;
        let replaced_swe_head_flows = self
            .store
            .has_covered_swe_head_rollout(agent)
            .map_err(error)?;
        references.retain(|reference| {
            !catalog_pairs.contains(&reference.package)
                && !(replaced_swe_head_flows
                    && is_replaced_swe_head_builtin_flow(&reference.package))
        });
        let mut rows: BTreeMap<_, _> = self
            .store
            .flow_instances(Some(agent))
            .map_err(error)?
            .into_iter()
            .filter(|row| !catalog_pairs.contains(&row.package))
            .map(|r| (r.package.clone(), r))
            .collect();
        for reference in &references {
            rows.entry(reference.package.clone())
                .or_insert_with(|| FlowInstanceRow {
                    flow_id: prefrontal_core_store::flow_instance::instance_flow_id(
                        &reference.package,
                        agent,
                    ),
                    package: reference.package.clone(),
                    agent_id: agent.into(),
                    declared_version: None,
                    confirmed_version: None,
                    pin_version: None,
                    disabled: false,
                    recorded_conflict: None,
                    generation: 0,
                    marker: None,
                    admitted_versions: Vec::new(),
                    removed_at_ms: Some(0),
                    last_error: None,
                    updated_at_ms: 0,
                });
        }
        rows.into_values()
            .map(|mut row| {
                let reference = references.iter().find(|r| r.package == row.package);
                row.declared_version = reference.and_then(|r| i64::try_from(r.version).ok());
                let resolved = reference
                    .map(|r| {
                        let registration = self
                            .store
                            .flow_package(&r.package, r.version as i64)
                            .map_err(error)?;
                        Ok::<_, ErrorBody>(ResolvedPackageReference {
                            catalog_template: None,
                            reference: r.clone(),
                            persona: None,
                            flows_root: None,
                            code_hash: registration.as_ref().map(|p| p.code_hash.clone()),
                            registration,
                            reason: None,
                            detail: None,
                            conflicted: row.recorded_conflict.is_some(),
                        })
                    })
                    .transpose()?;
                // The flow runner can confirm an embedded fixed flow while
                // this store still shows a pending approval. Don't preview a
                // removal based on that local approval for an unchanged instance.
                let basal_confirmed = embedded_base
                    && row.confirmed_version.is_some()
                    && row.confirmed_version == row.declared_version
                    && row
                        .pin_version
                        .is_none_or(|pin| Some(pin) == row.declared_version)
                    && resolved.as_ref().is_some_and(
                        ResolvedPackageReference::is_embedded_fixed_with_pending_approval,
                    );
                let decision =
                    self.decision(target.is_none(), &row, resolved.as_ref(), basal_confirmed)?;
                Ok(Self::summary(&row, &decision))
            })
            .collect()
    }

    pub fn queue_agent(
        self: &Arc<Self>,
        agent: &str,
        trigger: PackageCardTrigger,
    ) -> Result<Vec<QueuedFlow>, ErrorBody> {
        let summary = self.queued_summary(agent)?;
        let this = self.clone();
        let agent = agent.to_owned();
        tokio::spawn(async move {
            // Sweep recomputes intent if this task is interrupted or fails.
            let _ = this.reconcile_agent(&agent, trigger, now_ms(), false).await;
        });
        Ok(summary)
    }

    /// The lock covers resolution, intent commits and reply commits, not remote
    /// instance calls. In-flight identity prevents an ordinary trigger from
    /// replaying a still-running call; a fresh process can replay durable markers.
    pub fn reconcile_agent<'a>(
        self: &'a Arc<Self>,
        agent: &'a str,
        trigger: PackageCardTrigger,
        now: i64,
        recovery: bool,
    ) -> BoxFuture<'a, Result<(), ErrorBody>> {
        let pass = if recovery {
            AgentPass::Recovery
        } else {
            AgentPass::Direct
        };
        self.reconcile_agent_in_pass(agent, trigger, now, pass)
    }

    fn reconcile_agent_in_pass<'a>(
        self: &'a Arc<Self>,
        agent: &'a str,
        trigger: PackageCardTrigger,
        now: i64,
        pass: AgentPass,
    ) -> BoxFuture<'a, Result<(), ErrorBody>> {
        Box::pin(async move {
            #[cfg(test)]
            self.agent_passes.lock().unwrap().push(agent.to_owned());
            if self.flow_provider_absent().await {
                return Ok(());
            }
            let lock = self.agent_lock(agent);
            let mut work = match lock.try_lock() {
                Ok(work) => work,
                Err(_) => {
                    self.log_schedule(agent, "agent_lock_busy", json!({"action":"wait"}));
                    lock.lock().await
                }
            };
            // An agent on another computer or in an archive is left alone, with
            // no backoff and no recorded failure. Its rows and any kept marker
            // stay as they are and are sent once this computer holds it again.
            match self.store.agent_held_here(agent) {
                Ok(true) => {}
                Ok(false) => {
                    self.log_schedule(agent, "not_held_here", json!({"action":"skip"}));
                    return Ok(());
                }
                Err(e) => {
                    Self::backoff(&mut work, now);
                    self.record_retry(agent, work.retry_at, trigger);
                    return Err(error(e));
                }
            }
            if matches!(pass, AgentPass::Recovery | AgentPass::Sweep) && now < work.retry_at {
                self.log_schedule(agent, "backoff", json!({"retry_at":work.retry_at}));
                return Ok(());
            }
            let approval = self.approval_owner.require_basal().await;
            self.log_error(
                agent,
                DiagnosticKey::ApprovalProvider,
                "require_basal_approvals",
                approval.as_ref().err(),
            );
            if let Err(error) = approval {
                Self::backoff(&mut work, now);
                self.record_retry(agent, work.retry_at, trigger);
                return Err(error);
            }
            let basal_owns_approvals = true;
            let prepared = self
                .prepare(agent, trigger, now, basal_owns_approvals)
                .await;
            match prepared {
                Ok(prepared) => {
                    let no_instance_markers = prepared.markers.is_empty();
                    for marker in prepared.markers {
                        let persona = match marker.operation {
                            InstanceOp::Ensure { .. } => prepared
                                .references
                                .iter()
                                .find(|r| r.reference.package == marker.package)
                                .and_then(|r| r.persona.clone()),
                            InstanceOp::Remove => None,
                        };
                        self.launch(marker, basal_owns_approvals, persona);
                    }
                    self.reconcile_template_instances(
                        agent,
                        prepared.target.as_ref(),
                        &prepared.references,
                        now,
                        basal_owns_approvals,
                    )
                    .await?;
                    self.clear_retry(agent, trigger);
                    if no_instance_markers {
                        // Outstanding instance calls set their own backoff after their replies arrive.
                        *work = AgentWork::default();
                    }
                    if matches!(pass, AgentPass::Direct | AgentPass::Recovery) {
                        let health = self.refresh_health();
                        self.log_error(
                            agent,
                            DiagnosticKey::Health,
                            "refresh_health",
                            health.as_ref().err(),
                        );
                        health?;
                    }
                    Ok(())
                }
                Err(e) => {
                    Self::backoff(&mut work, now);
                    self.record_retry(agent, work.retry_at, trigger);
                    Err(e)
                }
            }
        })
    }

    /// Remember to reconcile `agent` again at `due`. A card-raising trigger
    /// (a flush or first serve) is kept over a plain reconcile, because only
    /// those may raise a fresh card for an expired or withdrawn request.
    fn record_retry(&self, agent: &str, due: i64, trigger: PackageCardTrigger) {
        let mut retries = self.retries.lock().unwrap();
        let kept = retries
            .get(agent)
            .map(|(_, kept)| *kept)
            .filter(|kept| *kept != PackageCardTrigger::Reconcile);
        retries.insert(agent.to_owned(), (due, kept.unwrap_or(trigger)));
    }

    /// Forget `agent`'s retry once a pass with at least its trigger succeeded.
    fn clear_retry(&self, agent: &str, trigger: PackageCardTrigger) {
        let mut retries = self.retries.lock().unwrap();
        if retries
            .get(agent)
            .is_some_and(|(_, kept)| *kept == trigger || *kept == PackageCardTrigger::Reconcile)
        {
            retries.remove(agent);
        }
    }

    /// The trigger a pending retry for `agent` asks for, if any.
    fn retry_trigger(&self, agent: &str) -> Option<PackageCardTrigger> {
        self.retries
            .lock()
            .unwrap()
            .get(agent)
            .map(|(_, trigger)| *trigger)
    }

    /// Agents whose retry is due at `now`, with the trigger to retry with.
    pub fn retries_due(&self, now: i64) -> Vec<(String, PackageCardTrigger)> {
        let mut due: Vec<_> = self
            .retries
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, (at, _))| *at <= now)
            .map(|(agent, (_, trigger))| (agent.clone(), *trigger))
            .collect();
        due.sort_by(|a, b| a.0.cmp(&b.0));
        due
    }

    fn backoff(work: &mut AgentWork, now: i64) {
        work.failures = work.failures.saturating_add(1);
        work.retry_at = now.saturating_add((1000_i64 << work.failures.min(8)).min(300_000));
    }

    /// Separated from sending so every crash window has a durable recovery
    /// boundary. Call only under the agent lock.
    fn prepare<'a>(
        &'a self,
        agent: &'a str,
        trigger: PackageCardTrigger,
        now: i64,
        basal_owns_approvals: bool,
    ) -> BoxFuture<'a, Result<Prepared, ErrorBody>> {
        Box::pin(async move {
            let mut step = "target";
            let result = async {
                let target = self.target(agent)?;
                if target.is_none() {
                    self.log_schedule(agent, "no_target", json!({"action":"retire_instances"}));
                } else {
                    self.diagnostic_changed(agent, DiagnosticKey::Schedule, None);
                }
                step = "active_revision";
                let revision = match &target {
                    Some(t) => self
                        .store
                        .active_persona_revision(&t.target)
                        .map_err(error)?,
                    None => None,
                };
                let replaced_swe_head_flows = self
                    .store
                    .has_covered_swe_head_rollout(agent)
                    .map_err(error)?;
                step = "resolve_active_packages";
                let mut references = match &target {
                    Some(t) => resolve_active_packages(
                        &self.store,
                        &self.basal,
                        t,
                        now,
                        basal_owns_approvals,
                    )
                    .await
                    .map_err(error)?,
                    None => Vec::new(),
                };
                self.log_unregistered(agent, &references, basal_owns_approvals);
                // Registration can yield while an agent is disposed or the persona changes.
                step = "recheck_target";
                let current_target = self.target(agent)?;
                step = "recheck_active_revision";
                let current_revision = match &current_target {
                    Some(t) => self
                        .store
                        .active_persona_revision(&t.target)
                        .map_err(error)?,
                    None => None,
                };
                if target != current_target
                    || revision != current_revision
                    || replaced_swe_head_flows
                        != self
                            .store
                            .has_covered_swe_head_rollout(agent)
                            .map_err(error)?
                {
                    step = "prepare_changed_revision";
                    return self
                        .prepare(agent, trigger, now, basal_owns_approvals)
                        .await;
                }
                let catalog_pairs = self.store.catalog_flow_pairs(Some(agent)).map_err(error)?;
                references
                    .retain(|reference| !catalog_pairs.contains(&reference.reference.package));
                for reference in &references {
                    if reference.reference.instance.is_some()
                        || reference.is_template()
                        || reference.waits_for_basal_approvals()
                    {
                        continue;
                    }
                    let conflict = reference.conflicted.then(|| {
                        format!(
                            "package_version_conflict:{}",
                            reference.reference.winning_tier.as_str()
                        )
                    });
                    step = "upsert_flow_instance";
                    self.store
                        .upsert_flow_instance(
                            &reference.reference.package,
                            agent,
                            Some(reference.reference.version as i64),
                            conflict.as_deref(),
                            now,
                        )
                        .map_err(error)?;
                }
                // Re-read after source resolution, which can persist conflicts.
                let mut calls = Vec::new();
                step = "read_flow_instances";
                for mut row in self.store.flow_instances(Some(agent)).map_err(error)? {
                    if catalog_pairs.contains(&row.package) {
                        continue;
                    }
                    let reference = references
                        .iter()
                        .find(|r| r.reference.package == row.package);
                    if reference.is_none() {
                        step = "withdraw_flow_instance";
                        row = self
                            .store
                            .upsert_flow_instance(&row.package, agent, None, None, now)
                            .map_err(error)?;
                    }
                    if row.last_error.as_deref() == Some("generation_conflict") {
                        // A row parked by a build that never resent after a
                        // conflict gets that one resend now. A row that already
                        // used it stays parked.
                        step = "resend_parked_conflict";
                        if let Some(marker) = self
                            .store
                            .resend_parked_flow_instance_conflict(&row.flow_id, now)
                            .map_err(error)?
                        {
                            calls.push(marker);
                        }
                        continue;
                    }
                    if reference.is_some_and(|r| r.reference.instance.is_some() || r.is_template())
                    {
                        step = "retire_template_declaration";
                        self.store
                            .retire_template_instance_declaration(&row.flow_id, now)
                            .map_err(error)?;
                        if row.confirmed_version.is_some() {
                            match &row.marker {
                                Some(marker) if marker.operation == InstanceOp::Remove => {
                                    calls.push(marker.clone());
                                }
                                _ => {
                                    step = "commit_template_remove_marker";
                                    calls.push(
                                        self.store
                                            .commit_flow_instance_marker_with_owner(
                                                &row.flow_id,
                                                InstanceOp::Remove,
                                                now,
                                                basal_owns_approvals,
                                            )
                                            .map_err(error)?,
                                    )
                                }
                            }
                        }
                        continue;
                    }
                    // Basal's refusal names a manifest-level mismatch, not transient
                    // transport trouble; do not retry a bare ensure on later passes.
                    if row.last_error.as_deref() == Some(PACKAGE_HAS_PARAMS) {
                        continue;
                    }
                    step = "decide_instance";
                    let decision =
                        self.decision(target.is_none(), &row, reference, basal_owns_approvals)?;
                    let operation = match (&decision, &row.marker) {
                        (Target::Removed, Some(m))
                            if matches!(m.operation, InstanceOp::Ensure { .. }) =>
                        {
                            Some(InstanceOp::Remove)
                        }
                        (_, Some(m)) => {
                            if matches!(m.operation, InstanceOp::Ensure { .. })
                                && reference.is_some_and(
                                    ResolvedPackageReference::waits_for_basal_approvals,
                                )
                            {
                                continue;
                            }
                            calls.push(m.clone());
                            continue;
                        }
                        (Target::Removed, None)
                            if row.confirmed_version.is_some() || row.removed_at_ms.is_none() =>
                        {
                            // Removing a persona's flow reference withdraws its
                            // declaration and agent call authority immediately, but
                            // leaves Basal's remote instance intact. A remove
                            // marker/reply must still complete that removal.
                            Some(InstanceOp::Remove)
                        }
                        (Target::Version(v), None)
                            if row.confirmed_version != Some(*v) || row.removed_at_ms.is_some() =>
                        {
                            // A refusal applies to this binding, not a later
                            // persona digest or a different desired version.
                            if reference.and_then(|r| r.persona.as_ref()).is_some_and(|p| {
                                row.last_error.as_deref()
                                    == Some(persona_binding_refusal(p, *v).as_str())
                            }) {
                                continue;
                            }
                            Some(InstanceOp::Ensure { version: *v })
                        }
                        _ => None,
                    };
                    if let Some(op) = operation {
                        step = "commit_instance_marker";
                        calls.push(
                            self.store
                                .commit_flow_instance_marker_with_owner(
                                    &row.flow_id,
                                    op,
                                    now,
                                    basal_owns_approvals,
                                )
                                .map_err(error)?,
                        );
                    }
                }
                Ok(Prepared {
                    markers: calls,
                    target,
                    references,
                })
            }
            .await;
            self.log_error(agent, DiagnosticKey::Prepare, step, result.as_ref().err());
            result
        })
    }

    fn launch(
        self: &Arc<Self>,
        marker: InstanceMarker,
        basal_owns_approvals: bool,
        persona: Option<FlowPersona>,
    ) {
        let key = (marker.flow_id.clone(), marker.generation);
        {
            let mut in_flight = self.in_flight.lock().unwrap();
            let std::collections::hash_map::Entry::Vacant(entry) = in_flight.entry(key.clone())
            else {
                return;
            };
            entry.insert(false);
        }
        let this = self.clone();
        tokio::spawn(async move {
            // Keep the slot alive while the reply is outstanding, without
            // holding the mutex across the wire call.
            if matches!(marker.operation, InstanceOp::Ensure { .. })
                && !matches!(
                    this.store.flow_instance_ensure_waits(&marker.agent_id),
                    Ok(false)
                )
            {
                this.in_flight.lock().unwrap().remove(&key);
                return;
            }
            let lock = this.agent_lock(&marker.agent_id);
            let reply = this
                .transmit(&marker, basal_owns_approvals, persona.as_ref())
                .await;
            let retry_ensure = matches!(marker.operation, InstanceOp::Ensure { .. })
                && matches!(&reply, InstanceReply::TransportError { reason }
                    if retryable_ensure_refusal(reason, basal_owns_approvals));
            let version_pending = retry_ensure
                && matches!(&reply, InstanceReply::TransportError { reason } if reason == "version_pending");
            let away = reply == InstanceReply::AgentAway;
            let mut work = lock.lock().await;
            let previous_version = this
                .store
                .flow_instance(&marker.flow_id)
                .ok()
                .flatten()
                .map(|instance| instance.confirmed_version);
            let disposition = this.store.record_flow_instance_reply(
                &marker.flow_id,
                marker.generation,
                reply,
                now_ms(),
            );
            if is_replaced_swe_head_builtin_flow(&marker.package)
                && matches!(marker.operation, InstanceOp::Remove)
            {
                this.swe_head_removal_reply.notify_waiters();
            }
            let woke = this.in_flight.lock().unwrap().remove(&key).unwrap_or(false);
            let converged = matches!(disposition, Ok(ReplyDisposition::Converged));
            if converged {
                if let (
                    Some(previous_version),
                    prefrontal_core_store::flow_instance::InstanceOp::Ensure { version },
                ) = (previous_version, marker.operation)
                {
                    this.store.record_package_instance_change(
                        &marker.package,
                        version,
                        previous_version,
                        &marker.agent_id,
                    );
                }
                *work = AgentWork::default();
            } else if away {
                // When this computer also thinks the agent is elsewhere, later
                // passes skip it without any backoff. When it still thinks it
                // holds the agent, the two views disagree for a while; back off
                // so that costs one refused call per backoff period.
                if this.store.agent_held_here(&marker.agent_id).unwrap_or(true) {
                    Self::backoff(&mut work, now_ms());
                    this.record_retry(
                        &marker.agent_id,
                        work.retry_at,
                        PackageCardTrigger::Reconcile,
                    );
                }
            } else if !matches!(
                disposition,
                Ok(ReplyDisposition::Discarded
                    | ReplyDisposition::Superseded
                    | ReplyDisposition::Parked
                    | ReplyDisposition::Resend { .. })
            ) {
                Self::backoff(&mut work, now_ms());
                if retry_ensure {
                    this.record_retry(
                        &marker.agent_id,
                        work.retry_at,
                        PackageCardTrigger::Reconcile,
                    );
                }
            }
            let _ = this.refresh_health();
            drop(work);
            if let Ok(ReplyDisposition::Resend { generation }) = disposition {
                // The store moved the same intent past Automations' number;
                // send it now rather than waiting for the next pass.
                this.launch(
                    InstanceMarker {
                        generation,
                        ..marker.clone()
                    },
                    basal_owns_approvals,
                    persona.clone(),
                );
            }
            if converged
                || (version_pending
                    && woke
                    && matches!(disposition, Ok(ReplyDisposition::Outstanding)))
            {
                // Record the reply even when desire changed while it was in
                // flight, then recompute from the current authoritative revision.
                let _ = this
                    .reconcile_agent(
                        &marker.agent_id,
                        PackageCardTrigger::Reconcile,
                        now_ms(),
                        false,
                    )
                    .await;
            }
        });
    }

    async fn transmit(
        &self,
        marker: &InstanceMarker,
        basal_owns_approvals: bool,
        persona: Option<&FlowPersona>,
    ) -> InstanceReply {
        let result = match marker.operation {
            InstanceOp::Ensure { version } => self
                .basal
                .instance_ensure_with_persona(
                    &InstanceEnsureParams {
                        package: marker.package.clone(),
                        version: version as u64,
                        agent_id: marker.agent_id.clone(),
                        generation: marker.generation as u64,
                    },
                    persona,
                )
                .await
                .map(|r| (r.flow_id, r.generation)),
            InstanceOp::Remove => self
                .basal
                .instance_remove(&InstanceRemoveParams {
                    package: marker.package.clone(),
                    agent_id: marker.agent_id.clone(),
                    generation: marker.generation as u64,
                })
                .await
                .map(|r| (r.flow_id, r.generation)),
        };
        match result {
            Ok((id, generation))
                if id == marker.flow_id && generation == marker.generation as u64 =>
            {
                InstanceReply::Applied
            }
            Ok(_) => InstanceReply::TransportError {
                reason: "instance_reply_mismatch".into(),
            },
            Err(BasalCoreError::Refused(e)) if e.code == "generation_conflict" => {
                InstanceReply::GenerationConflict
            }
            Err(BasalCoreError::Refused(e)) if e.code == "generation_stale" => {
                match e
                    .detail
                    .as_ref()
                    .and_then(|d| d.get("current"))
                    .and_then(Value::as_i64)
                {
                    Some(current) if current >= marker.generation => {
                        InstanceReply::GenerationStale { current }
                    }
                    _ => InstanceReply::TransportError {
                        reason: "generation_stale_invalid".into(),
                    },
                }
            }
            Err(BasalCoreError::Refused(e)) if AGENT_AWAY_REFUSALS.contains(&e.code.as_str()) => {
                InstanceReply::AgentAway
            }
            Err(BasalCoreError::Refused(e))
                if matches!(marker.operation, InstanceOp::Ensure { .. })
                    && retryable_ensure_refusal(&e.code, basal_owns_approvals) =>
            {
                // Basal has not applied this generation. Keep the durable marker
                // so a timed retry or an approval event resends the same intent.
                InstanceReply::TransportError { reason: e.code }
            }
            Err(BasalCoreError::Refused(e)) => {
                let reason = match (marker.operation, persona, e.code.as_str()) {
                    (InstanceOp::Ensure { version }, Some(persona), "persona_source_mismatch") => {
                        persona_binding_refusal(persona, version)
                    }
                    _ => e.code,
                };
                InstanceReply::DefinitiveRefusal { reason }
            }
            Err(e) => InstanceReply::TransportError {
                reason: e.to_string(),
            },
        }
    }

    /// The agents a sweep keeps track of, and the agents that one of the
    /// `changed` package versions reaches.
    fn recovery_agents(
        &self,
        changed: &BTreeSet<(String, i64)>,
    ) -> Result<(BTreeSet<String>, BTreeSet<String>), ErrorBody> {
        let mut agents = BTreeSet::new();
        let mut reached = BTreeSet::new();
        let mut unscheduled = Vec::new();
        for target in self
            .store
            .expand_persona_targets(&PersonaLedgerScope::Global)
            .map_err(error)?
        {
            let references = self.references(&target.target);
            let agent = target.agent_id.as_deref().unwrap_or(&target.target);
            self.log_error(
                agent,
                DiagnosticKey::RecoveryReferences,
                "recovery_references",
                references.as_ref().err(),
            );
            let references = references?;
            if !references.is_empty() {
                if let Some(agent) = &target.agent_id {
                    agents.insert(agent.clone());
                    if references
                        .iter()
                        .any(|r| changed.contains(&(r.package.clone(), r.version as i64)))
                    {
                        reached.insert(agent.clone());
                    }
                } else {
                    self.log_schedule(agent, "no_agent_target", json!({"target":target.target}));
                }
            } else {
                unscheduled.push((agent.to_owned(), target.target));
            }
        }
        for row in self.store.flow_instances(None).map_err(error)? {
            if changed
                .iter()
                .any(|(package, version)| holds_version(&row, package, *version))
            {
                reached.insert(row.agent_id.clone());
            }
            if row.removed_at_ms.is_none()
                || row.confirmed_version.is_some()
                || row.marker.is_some()
            {
                agents.insert(row.agent_id);
            }
        }
        agents.extend(self.store.persona_flow_binding_agents().map_err(error)?);
        for (agent, target) in unscheduled {
            if !agents.contains(&agent) {
                self.log_schedule(
                    &agent,
                    "no_active_flow_references",
                    json!({"target":target}),
                );
            }
        }
        Ok((agents, reached))
    }
}

/// Include declared, pinned, confirmed and admitted versions, not just today's
/// persona references: revocation must reach an older still-running version.
fn holds_version(row: &FlowInstanceRow, package: &str, version: i64) -> bool {
    row.package == package
        && (row.declared_version == Some(version)
            || row.pin_version == Some(version)
            || row.confirmed_version == Some(version)
            || row.admitted_versions.contains(&version))
}

pub fn activation(
    reconciler: &Arc<FlowReconciler>,
    targets: &[PersonaActivationTarget],
) -> Result<BTreeMap<String, Vec<QueuedFlow>>, ErrorBody> {
    targets
        .iter()
        .filter_map(|t| t.agent_id.as_ref())
        .map(|a| {
            reconciler
                .queue_agent(a, PackageCardTrigger::Flush)
                .map(|s| (a.clone(), s))
        })
        .collect()
}

pub fn first_serve(
    reconciler: &Arc<FlowReconciler>,
    agent: &str,
) -> Result<Vec<QueuedFlow>, ErrorBody> {
    reconciler.queue_agent(agent, PackageCardTrigger::FirstServe)
}

pub fn override_changed(
    reconciler: &Arc<FlowReconciler>,
    agent: &str,
) -> Result<Vec<QueuedFlow>, ErrorBody> {
    reconciler.queue_agent(agent, PackageCardTrigger::Reconcile)
}

pub fn terminal_agent(
    reconciler: &Arc<FlowReconciler>,
    agent: &str,
) -> Result<Vec<QueuedFlow>, ErrorBody> {
    reconciler.queue_agent(agent, PackageCardTrigger::Reconcile)
}

/// Reconcile the agents of one package version right away, because Automations
/// just reported its change. A sweep uses `note_changed_versions` instead.
pub fn approval_changed(
    reconciler: &Arc<FlowReconciler>,
    package: &str,
    version: i64,
) -> Result<(), ErrorBody> {
    let mut agents = BTreeSet::new();
    for target in reconciler
        .store
        .expand_persona_targets(&PersonaLedgerScope::Global)
        .map_err(error)?
    {
        if reconciler
            .references(&target.target)?
            .iter()
            .any(|r| r.package == package && r.version == version as u64)
        {
            if let Some(a) = target.agent_id {
                agents.insert(a);
            }
        }
    }
    for row in reconciler.store.flow_instances(None).map_err(error)? {
        if holds_version(&row, package, version) {
            agents.insert(row.agent_id);
        }
    }
    for agent in agents {
        reconciler.queue_agent(&agent, PackageCardTrigger::Reconcile)?;
    }
    Ok(())
}

/// Startup and periodic recovery use exactly the same authoritative planner.
/// Skip the recovery scans after observing unchanged inputs and no runnable work.
pub async fn sweep(reconciler: &Arc<FlowReconciler>, now: i64) -> Result<(), ErrorBody> {
    sweep_inner(reconciler, now, None).await
}

pub async fn sweep_after_approval_read(
    reconciler: &Arc<FlowReconciler>,
    now: i64,
    before: Option<prefrontal_core_store::flow_instance::FlowRecoveryRevision>,
) -> Result<(), ErrorBody> {
    sweep_inner(reconciler, now, Some(before)).await
}

async fn sweep_inner(
    reconciler: &Arc<FlowReconciler>,
    now: i64,
    approval_read: Option<Option<prefrontal_core_store::flow_instance::FlowRecoveryRevision>>,
) -> Result<(), ErrorBody> {
    let mut step = "template_approval_status";
    let result = async {
        reconciler.check_template_approvals(now).await?;
        if reconciler
            .basal
            .supersede_probes
            .refresh_due(&reconciler.store, &reconciler.basal, now)
            .await
        {
            reconciler.forget_quiet_recovery();
            *reconciler.last_recovery_watermark.lock().unwrap() = None;
        }
        step = "recovery_revision";
        let revision = reconciler.recovery_revision()?;
        let revision = if approval_read.is_none_or(|before| before == revision) {
            revision
        } else {
            // Repeat approval discovery on the next cadence if any of its inputs
            // changed while the earlier read was in progress.
            reconciler.forget_quiet_recovery();
            *reconciler.last_recovery_watermark.lock().unwrap() = None;
            None
        };
        if reconciler.quiet_at(revision.as_ref(), now)? {
            reconciler.log_sweep_skip();
            reconciler
                .recovery_scans_skipped
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Ok(());
        }
        let changed = reconciler.changed_versions.lock().unwrap().clone();
        if !changed.is_empty() {
            // Go through all agents, and again on the next sweep if one fails.
            *reconciler.last_recovery_watermark.lock().unwrap() = None;
        }
        let retirement_failure = reconciler.reconcile_superseded_templates(now).await.err();
        step = "unconverged_count";
        let unconverged = reconciler
            .store
            .flow_recovery_unconverged_count()
            .map_err(error)?;
        if unconverged == 0 {
            step = "recovery_watermark";
            let current_watermark = reconciler
                .store
                .flow_recovery_high_water_mark()
                .map_err(error)?;
            let unchanged = reconciler.last_recovery_watermark.lock().unwrap().as_ref()
                == Some(&current_watermark);
            if unchanged && !reconciler.persona_template_work_due(now)? {
                let due = reconciler.retries_due(now);
                if due.is_empty() {
                    *reconciler.quiet_recovery_revision.lock().unwrap() = revision;
                    reconciler.log_sweep_skip();
                    reconciler
                        .recovery_scans_skipped
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    step = "superseded_templates";
                    return retirement_failure.map_or(Ok(()), Err);
                }
                // Nothing else changed: only the agents waiting on a retry
                // need a pass, such as one whose approval card failed to raise.
                reconciler
                    .logged_quiet_recovery
                    .store(false, Ordering::Relaxed);
                step = "retry_agents";
                let mut failure = None;
                for (agent, trigger) in due {
                    let outcome = reconciler
                        .reconcile_agent_in_pass(&agent, trigger, now, AgentPass::Sweep)
                        .await;
                    reconciler.log_error(
                        &agent,
                        DiagnosticKey::Sweep,
                        "sweep_agent",
                        outcome.as_ref().err(),
                    );
                    if let Err(e) = outcome {
                        failure = Some(e);
                    }
                }
                step = "refresh_health";
                reconciler.refresh_health()?;
                step = if failure.is_some() {
                    "retry_agents"
                } else {
                    "superseded_templates"
                };
                return failure.or(retirement_failure).map_or(Ok(()), Err);
            }
        }

        reconciler
            .recovery_scans_run
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        reconciler
            .logged_quiet_recovery
            .store(false, Ordering::Relaxed);
        let mut failure = None;
        step = "recovery_agents";
        let (tracked, reached) = reconciler.recovery_agents(&changed)?;
        reconciler
            .changed_versions
            .lock()
            .unwrap()
            .retain(|version| !changed.contains(version));
        for agent in tracked.union(&reached) {
            let trigger = reconciler
                .retry_trigger(agent)
                .unwrap_or(PackageCardTrigger::Reconcile);
            let pass = if reached.contains(agent) {
                AgentPass::ChangedVersion
            } else {
                AgentPass::Sweep
            };
            let outcome = reconciler
                .reconcile_agent_in_pass(agent, trigger, now, pass)
                .await;
            reconciler.log_error(
                agent,
                DiagnosticKey::Sweep,
                "sweep_agent",
                outcome.as_ref().err(),
            );
            if let Err(e) = outcome {
                failure = Some(e);
            }
        }
        reconciler.retire_untracked_agent_locks(&tracked);
        step = "refresh_health";
        reconciler.refresh_health()?;
        if failure.is_none() {
            if let Ok(fresh) = reconciler.store.flow_recovery_high_water_mark() {
                *reconciler.last_recovery_watermark.lock().unwrap() = Some(fresh);
                if unconverged == 0 {
                    // Remember the revision from before the pass, so a concurrent commit
                    // or a write by this sweep still forces the next tick to inspect it.
                    *reconciler.quiet_recovery_revision.lock().unwrap() = revision;
                }
            }
        }
        step = if failure.is_some() {
            "sweep_agent"
        } else {
            "superseded_templates"
        };
        failure.or(retirement_failure).map_or(Ok(()), Err)
    }
    .await;
    reconciler.log_error("", DiagnosticKey::Sweep, step, result.as_ref().err());
    result
}

#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
pub mod tests;
