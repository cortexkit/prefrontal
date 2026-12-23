//! prefrontal-core as the owner of its sessions' subc scopes. A scope is the
//! daemon's record of one session, its owner and its agent, stamped on every
//! route opened under it so providers never trust a caller's word for which
//! session a call belongs to.
//!
//! Core registers one scope per session it manages: every head (OpenCode, Pi
//! and Broca) and every worker it launches. The set lives in the store
//! (`prefrontal_core_store::session_scope`); this module turns it into
//! `scope.sync` records and keeps the daemon's copy current:
//! - on every connection, the whole set goes out with the persisted epochs.
//!   replacement connections use the same persisted epochs, with process-wide
//!   publication ordering so their snapshots cannot undo a newer run change;
//! - after that, whenever the set changes: a launch, a settle, cancel, reject
//!   or discard, or a head's residence change. A change pokes the loop through
//!   [`scope_set_changed`], and a periodic pass catches anything not poked;
//! - a sync refused as stale is re-read and retried with a fresh generation;
//! - a daemon without scope support (`NotSupported`) or one that refuses core
//!   sync authority (`scope_sync_not_authority`) is logged once, and core then
//!   runs unscoped. The sync itself never fails a launch; a sender that must
//!   send under a scope (a Broca worker's `session.send`) waits for its scope
//!   to be applied ([`wait_scope_held`]) and refuses to send otherwise.
//!
//! Scoped `route.open`s are made by their senders, not here.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::panic::Location;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use prefrontal_core::manager::store::ManagerTaskStore;

mod catalog;
pub use catalog::FlowCatalogPort;
use prefrontal_core_store::run_scope::OwnedRunScope;
use prefrontal_core_store::session_scope::{ScopeHarness, SessionScopeKind, SessionScopeRow};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;
use subc_client_rs::{async_trait, ModuleHandle, ScopeCallError};
use subc_protocol::error_codes::{SCOPE_SYNC_NOT_AUTHORITY, SCOPE_SYNC_STALE};
use subc_protocol::scope::{
    ScopeAttributes, ScopeCarrier, ScopeEnd, ScopeEndResult, ScopeEnded, ScopeKind, ScopeParent,
    ScopeRecord, ScopeRecordOutcome, ScopeRecordResult,
};
use subc_protocol::Principal;
use tokio::sync::{watch, Notify};

mod awaited_work_carriers;
pub mod describe_agent;
mod head_registration;
#[path = "scope_owner_repair.rs"]
mod repair;
#[path = "scope_owner_resume.rs"]
mod resume;
mod run_scope;
pub(crate) use repair::lock_run_scope_open;
pub use run_scope::run_scope_record;
pub(crate) use run_scope::run_scope_record_with_session;
pub mod quick_sessions;
mod waits;
mod workdir;
#[allow(unused_imports)]
use waits::{
    run_sync_loop, scope_pokes, scope_view, wait_next_pass, wait_scope_held_at, wait_until_held,
    ScopePokes, POKE_PASS_INTERVAL,
};
pub use waits::{
    scope_set_changed, scope_sync_pokes_by_source, spawn_sync_loop, synced_task_scope,
    wait_next_sync_pass, wait_scope_held, wait_scope_removed, wait_scope_synced, wait_until_synced,
    ScopeWaitError, SCOPE_SYNC_WAIT, SEND_SCOPE_NOT_SYNCED,
};

/// How often the loop re-derives the set when nothing poked it. The pass is a
/// read that writes nothing when no session changed, and sends nothing when
/// the derived set equals the one last accepted.
pub const SYNC_INTERVAL: Duration = Duration::from_secs(5);

/// The daemon's retryable answer to a scope call while it can't confirm core's
/// launch standing: another reader briefly holds the launch record, or a
/// blue/green cutover is finishing. It carries no retry hint and lasts
/// milliseconds to under a second. A full sync retries it on the next pass;
/// [`ScopeOwner::apply_run_scope`] retries it in place.
pub const SCOPE_BUSY: &str = "busy";
const BUSY_BACKOFF_START: Duration = Duration::from_millis(50);
const BUSY_BACKOFF_CAP: Duration = Duration::from_secs(1);
/// Kept under the 5 s windows every caller of `apply_run_scope` sets, so a
/// daemon that stays busy still reaches the caller as a refusal in time.
const BUSY_RETRY_BUDGET: Duration = Duration::from_secs(4);

/// Retries for scope_sync_stale not explained by a newer scope.apply generation
/// accepted from this process. Confirmed local applies only overtook the sync's
/// snapshot; retry those without marking scope registration deferred.
const STALE_RETRIES: usize = 3;

const BROCA: &str = "broca";
use crate::routing_target::ROUTING_MODULE_ID;
const AFT: &str = "aft";
const PLEXUS: &str = "plexus";
const CEREBELLUM: &str = "cerebellum";
const CINGULATE: &str = "cingulate";
const CLAUSTRUM: &str = "claustrum";
const STRIATUM: &str = "striatum";
const MAGIC_CONTEXT: &str = "magic-context";
const BASAL: &str = "basal";
pub const FLOW_SCOPES_CAPABILITY: &str = "flow-scopes/v1";
/// Declares that core reads the flow version, code hash and install id on a
/// flow scope's route stamp. The daemon forwards those three attributes only to
/// targets that declare this, and strips them for every other reader, so
/// `work.status` could not tell which approved version is calling without it.
pub const FLOW_IDENTITY_SCOPES_CAPABILITY: &str = "flow-identity-scopes/v1";
pub const ON_BEHALF_OF_AGENT_CAPABILITY: &str = "scope-on-behalf-of/v1";
/// Daemon and provider support for codemode runs with descriptive worker attribution.
/// Kept locally until the protocol crate exports the capability constant.
pub const WORKER_RUNS_CAPABILITY: &str = "worker-runs/v1";

pub fn reserved(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.to_owned(),
    }
}

/// The reserved prefrontal-core and prefrontal principals identify the same owner.
pub fn same_principal(left: &Principal, right: &Principal) -> bool {
    match (left, right) {
        (Principal::Reserved { module_id: left }, Principal::Reserved { module_id: right }) => {
            prefrontal_core::identity::same_module(left, right)
        }
        _ => left == right,
    }
}

/// The module id core runs as when the daemon names none.
pub const DEFAULT_CORE_MODULE_ID: &str = prefrontal_core::MODULE_ID;

/// The module id this process serves as: the daemon's `SUBC_MODULE_ID` when
/// it set one, otherwise [`DEFAULT_CORE_MODULE_ID`]. The daemon records the
/// publishing module as the owner of every scope core syncs, so code that
/// names one of core's scopes outside the [`ScopeOwner`] takes the owner
/// from here.
pub fn own_module_id() -> String {
    std::env::var(subc_protocol::SUBC_MODULE_ID_ENV)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_CORE_MODULE_ID.to_owned())
}

fn bare(principal: Principal) -> ScopeCarrier {
    ScopeCarrier::new(principal)
}

fn targeted(module_id: &str, targets: &[&str]) -> ScopeCarrier {
    ScopeCarrier::new(reserved(module_id)).with_targets(Some(
        targets.iter().map(|target| (*target).to_owned()).collect(),
    ))
}

/// Modules allowed to open routes under a session's scope. Broca can target
/// any module by default. Other runners gain the same access only when sync
/// reads a binding for the session.
/// Targeted carriers can reach only their listed modules:
/// - AFT forwards GitHub calls to Plexus, background work and verification to
///   core, and tool-permission asks to Cingulate with the asking session's scope,
///   and sends background command completions into a runner-hosted session
///   through that session's runner (Broca or the Thalamus harness). It also
///   opens Claustrum, the credential vault, when a command names a stored
///   secret, so the vault can judge the asking session itself: a head by its
///   agent's grants, a worker by its own card or by a head grant the person
///   extended to that head's workers (the vault reads the worker's `parent`);
/// - Plexus can ask core for consent on behalf of the session, and files its
///   approval cards with Cingulate under the scope of the call it holds;
/// - Cerebellum sends browser and computer consent cards straight to Cingulate
///   on both scopes, without waiting for provider selection. A worker's card
///   is answered at its parent head;
/// - Colliculus routes image requests through Striatum on both scopes and
///   publishes the result to core for a head only;
/// - Entorhinal opens Cingulate routes while handling an agent-initiated hire
///   under that agent's head scope. It is not a worker carrier because workers
///   have no agent identity to name on the consent card;
/// - the external harness module relays Magic Context steps for an OpenCode
///   session that the operator enrolled with it, opening routes to Magic
///   Context under that head's own scope. It is on every head because the
///   module, not core, decides which sessions are enrolled, and it reaches
///   Magic Context only;
/// - Basal serves the `flow` tool to heads directly. When a head installs or
///   updates a flow, Basal reads the script and manifest files the head named
///   through AFT under that head's own scope, so AFT applies the head's own
///   file permissions. It is on heads only, because workers have no `flow`
///   tool, and it reaches AFT only.
///
/// Other provider-owned consent routes are added separately, on heads only and
/// only after a provider is selected ([`consent_scope_carriers`]). Rendering
/// rights are a separate list.
///
/// The list is derived on every sync, never stored, so a change here reaches
/// live sessions under their persisted epochs. When a record at the same
/// epoch only adds a carrier or a target, the daemon changes the live scope
/// in place (its sync reply says `updated`) and closes no open route;
/// removing a carrier or target closes that carrier's affected routes.
pub fn scope_carriers(
    kind: SessionScopeKind,
    harness: ScopeHarness,
    core_module_id: &str,
) -> Vec<ScopeCarrier> {
    scope_carriers_with_runner(kind, harness, core_module_id, None)
}

fn scope_carriers_with_runner(
    kind: SessionScopeKind,
    harness: ScopeHarness,
    core_module_id: &str,
    worker_runner: Option<&str>,
) -> Vec<ScopeCarrier> {
    let mut carriers = vec![
        targeted(AFT, &[PLEXUS, core_module_id, CINGULATE, CLAUSTRUM]),
        // Plexus asks routing to choose a search provider under the searching
        // session's scope, so the search's cost lands on that session.
        targeted(PLEXUS, &[core_module_id, CINGULATE, STRIATUM]),
        targeted(CEREBELLUM, &[CINGULATE]),
        // Voice and Media generates images for the session's Alfonso: it asks
        // routing for the image model's account, stores each image as the
        // Alfonso's artifact here, and files the Locked-level spend card with
        // Cingulate, all under this scope so each names the Alfonso.
        targeted("colliculus", &[STRIATUM, core_module_id, CINGULATE]),
    ];
    // AFT's background command completion goes to the bound runner. Only
    // heads and older worker rows without a runner need a harness-based default.
    if let Some(runner) = worker_runner.or_else(|| default_session_runner(harness)) {
        add_carrier_target(&mut carriers, AFT, runner);
    }
    if worker_runner == Some(BROCA) || (worker_runner.is_none() && harness == ScopeHarness::Broca) {
        carriers.insert(0, bare(reserved(BROCA)));
    }
    if kind == SessionScopeKind::Head {
        carriers.push(targeted("entorhinal", &[CINGULATE]));
        carriers.push(targeted(
            crate::flow_relay::HARNESS_MODULE_ID,
            &[MAGIC_CONTEXT],
        ));
        carriers.push(targeted(BASAL, &[AFT]));
    }
    if let Some(runner) = worker_runner.filter(|runner| *runner != BROCA) {
        carriers.push(bare(reserved(runner)));
    }
    carriers
}

/// AFT's runner target when no explicit worker runner is recorded.
fn default_session_runner(harness: ScopeHarness) -> Option<&'static str> {
    match harness {
        ScopeHarness::Broca => Some(BROCA),
        ScopeHarness::OpenCode2
        | ScopeHarness::ClaudeCode
        | ScopeHarness::Antigravity
        | ScopeHarness::Pi => Some(crate::llm_runner_consumer::THALAMUS_MODULE_ID),
        _ => None,
    }
}

/// The modules besides core that core will serve a scope's system text to:
/// persona text on a head, role text on a worker. This is core's own list,
/// kept apart from the daemon's carrier list: being allowed to open routes
/// under a scope does not entitle a module to the text. The default list
/// contains only `reserved:broca` for Broca sessions, so that Broca can fetch
/// persona text for its heads and role text for its workers. Other harnesses
/// start with no rendering carrier; a head's bound runner can be added by
/// [`rendering_carriers_for_runner_head`].
pub fn rendering_carriers(row: &SessionScopeRow) -> Vec<Principal> {
    match row.harness {
        ScopeHarness::Broca => vec![reserved(BROCA)],
        _ => Vec::new(),
    }
}

/// [`rendering_carriers`] for a scope whose head may have been adopted onto a
/// runner. `runner_module` is the runner in core's binding row for the scope's
/// agent, never a caller's claim. That runner renders the head's persona item
/// when it starts the host, as Broca does for the sessions it hosts, so it
/// joins the list for that head scope only. Worker scopes are unchanged.
pub fn rendering_carriers_for_runner_head(
    row: &SessionScopeRow,
    runner_module: Option<&str>,
) -> Vec<Principal> {
    let mut carriers = rendering_carriers(row);
    if let (SessionScopeKind::Head, Some(runner)) = (row.kind, runner_module) {
        let runner = reserved(runner);
        if !carriers.contains(&runner) {
            carriers.push(runner);
        }
    }
    carriers
}

/// A worker's scope carries the runner selected when its session was opened.
pub fn worker_runner_module(
    store: &AlfonsoCoreStore,
    row: &SessionScopeRow,
) -> Result<Option<String>, String> {
    if row.kind != SessionScopeKind::Worker {
        return Ok(None);
    }
    store
        .worker_scope_runners(&[&row.scope_ref])
        .map(|mut runners| runners.remove(&row.scope_ref))
        .map_err(|error| error.to_string())
}

pub fn consent_scope_carriers(
    kind: SessionScopeKind,
    harness: ScopeHarness,
    core_module_id: &str,
    provider: Option<&str>,
) -> Vec<ScopeCarrier> {
    consent_scope_carriers_with_runner(kind, harness, core_module_id, provider, None)
}

fn consent_scope_carriers_with_runner(
    kind: SessionScopeKind,
    harness: ScopeHarness,
    core_module_id: &str,
    provider: Option<&str>,
    worker_runner: Option<&str>,
) -> Vec<ScopeCarrier> {
    let mut carriers = scope_carriers_with_runner(kind, harness, core_module_id, worker_runner);
    if let (SessionScopeKind::Head, Some(provider)) = (kind, provider) {
        // Plexus already carries to Cingulate for its approval cards; the
        // selected provider joins its targets without dropping Cingulate.
        add_carrier_target(&mut carriers, PLEXUS, provider);
        // Cerebellum already carries every session scope to Cingulate. The
        // provider joins that one carrier's targets instead of a second
        // Cerebellum entry, so the record never names the same principal
        // twice; when the provider is Cingulate the carrier is unchanged.
        if !add_carrier_target(&mut carriers, CEREBELLUM, provider) {
            carriers.push(targeted(CEREBELLUM, &[provider]));
        }
        assert!(
            add_carrier_target(&mut carriers, "entorhinal", provider),
            "head scopes carry Entorhinal to Cingulate"
        );
    }
    carriers
}

/// Add `target` to the targets of the carrier whose principal is
/// `reserved:<module_id>`, found by principal rather than by its place in the
/// list. A target already listed is not repeated, and a carrier without a
/// target list already reaches every module, so it is left unchanged. Answers
/// whether the list has such a carrier.
fn add_carrier_target(carriers: &mut [ScopeCarrier], module_id: &str, target: &str) -> bool {
    let principal = reserved(module_id);
    let Some(carrier) = carriers
        .iter_mut()
        .find(|carrier| carrier.principal == principal)
    else {
        return false;
    };
    if let Some(targets) = carrier.targets.as_mut() {
        if !targets.iter().any(|listed| listed == target) {
            targets.push(target.to_owned());
        }
    }
    true
}

/// One stored scope as the record `scope.sync` sends. The epoch is the
/// persisted one, unchanged.
pub fn scope_record(row: &SessionScopeRow, core_module_id: &str) -> ScopeRecord {
    scope_record_with_parent_agent(row, core_module_id, None)
}

fn scope_record_with_parent_agent(
    row: &SessionScopeRow,
    core_module_id: &str,
    parent_head_agent_id: Option<&str>,
) -> ScopeRecord {
    let (kind, parent, child_owners, attributes) = match row.kind {
        // A head lists Magic Context as a child owner for its historian,
        // dreamer and `verify` children, and carries its agent. Every head core
        // manages acts as its agent (bot speech needs `delegates`).
        SessionScopeKind::Head => (
            ScopeKind::Head,
            None,
            vec![reserved(MAGIC_CONTEXT)],
            ScopeAttributes::new()
                .with_agent_id(row.agent_id.clone())
                .with_delegates(row.agent_id.is_some()),
        ),
        // A worker names its head at the head's current epoch (no parent while
        // the head's scope is removed). Its attribution is descriptive only;
        // it never gives the worker the head's live agent authority.
        SessionScopeKind::Worker => (
            ScopeKind::Worker,
            row.parent.as_ref().map(|parent| {
                ScopeParent::new(
                    reserved(core_module_id),
                    parent.scope_ref.clone(),
                    parent.scope_epoch,
                )
            }),
            Vec::new(),
            ScopeAttributes::new().with_on_behalf_of_agent(parent_head_agent_id.map(str::to_owned)),
        ),
    };
    ScopeRecord::new(row.scope_ref.clone(), row.scope_epoch, kind)
        .with_parent(parent)
        .with_child_owners(child_owners)
        .with_carriers(scope_carriers(row.kind, row.harness, core_module_id))
        .with_attributes(attributes)
}

/// Whether replacing the current scope epoch requires that no routes remain
/// bound to it. OpenCode and Pi heads register against existing sessions, so
/// the daemon refuses to replace an epoch that still has bound routes.
///
/// For heads started by OpenCode 2, Claude Code, Antigravity or Broca, core
/// has already committed the residence move when it publishes the new epoch.
/// The new epoch may therefore replace the old one outright, and the daemon
/// closes the previous epoch's routes with `scope_ended` rather than refusing
/// the new epoch.
fn replaces_only_if_idle(row: &SessionScopeRow) -> bool {
    row.kind == SessionScopeKind::Head
        && !matches!(
            row.harness,
            ScopeHarness::OpenCode2
                | ScopeHarness::ClaudeCode
                | ScopeHarness::Antigravity
                | ScopeHarness::Broca
        )
}

fn worker_parent_agent_id<'a>(
    row: &SessionScopeRow,
    rows: &'a [SessionScopeRow],
) -> Option<&'a str> {
    if row.kind != SessionScopeKind::Worker {
        return None;
    }
    let parent = row.parent.as_ref()?;
    rows.iter()
        .find(|candidate| {
            candidate.kind == SessionScopeKind::Head
                && candidate.scope_ref == parent.scope_ref
                && candidate.scope_epoch == parent.scope_epoch
        })
        .and_then(|head| head.agent_id.as_deref())
}

pub fn consent_scope_record(
    row: &SessionScopeRow,
    core_module_id: &str,
    provider: Option<&str>,
) -> ScopeRecord {
    consent_scope_record_with_parent_agent(row, core_module_id, provider, None, None)
}

fn consent_scope_record_with_parent_agent(
    row: &SessionScopeRow,
    core_module_id: &str,
    provider: Option<&str>,
    parent_head_agent_id: Option<&str>,
    worker_runner: Option<&str>,
) -> ScopeRecord {
    let mut record = scope_record_with_parent_agent(row, core_module_id, parent_head_agent_id);
    record.carriers = consent_scope_carriers_with_runner(
        row.kind,
        row.harness,
        core_module_id,
        provider,
        worker_runner,
    );
    record
}

/// The daemon's acceptance of a whole sync, in this module's own shape so the
/// loop can be driven by a test double.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedSync {
    pub generation: u64,
    pub results: Vec<ScopeRecordResult>,
    pub ended: Vec<ScopeEnded>,
}

/// Open or end one run scope without replacing the owner's full scope set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunScopeChange {
    Open(ScopeRecord),
    End(ScopeEnd),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedApply {
    pub generation: u64,
    pub results: Vec<ScopeRecordResult>,
    pub end_results: Vec<ScopeEndResult>,
    pub ended: Vec<ScopeEnded>,
}

fn apply_to_accepted_baseline(baseline: &mut Vec<ScopeRecord>, change: &RunScopeChange) {
    match change {
        RunScopeChange::Open(record) => {
            if let Some(index) = baseline
                .iter()
                .position(|existing| existing.scope_ref == record.scope_ref)
            {
                baseline[index] = record.clone();
            } else {
                baseline.push(record.clone());
            }
        }
        RunScopeChange::End(end) => baseline.retain(|record| {
            record.scope_ref != end.scope_ref || record.scope_epoch != end.scope_epoch
        }),
    }
}

/// Scope records have one identity per reference, and their wire order does not
/// change the replacement set. Delta opens can therefore append to the saved
/// baseline even when the derived projection sorts the record elsewhere.
fn same_scope_set(left: &[ScopeRecord], right: &[ScopeRecord]) -> bool {
    if left == right {
        return true;
    }
    if left.len() != right.len() {
        return false;
    }
    let left_by_ref = left
        .iter()
        .map(|record| (record.scope_ref.as_str(), record))
        .collect::<HashMap<_, _>>();
    let right_by_ref = right
        .iter()
        .map(|record| (record.scope_ref.as_str(), record))
        .collect::<HashMap<_, _>>();
    left_by_ref.len() == left.len()
        && right_by_ref.len() == right.len()
        && left_by_ref == right_by_ref
}

/// Where a sync goes: the daemon connection in production.
#[async_trait]
pub trait ScopeSyncPort: Send + Sync {
    async fn scope_metadata_with_incarnation(
        &self,
        owner: Principal,
        scope_ref: String,
    ) -> Result<(Option<String>, Option<subc_protocol::scope::ScopeStamp>), ScopeCallError> {
        self.scope_metadata(owner, scope_ref)
            .await
            .map(|scope| (None, scope))
    }

    async fn scope_metadata(
        &self,
        _owner: Principal,
        _scope_ref: String,
    ) -> Result<Option<subc_protocol::scope::ScopeStamp>, ScopeCallError> {
        Ok(None)
    }
    async fn scope_epoch(
        &self,
        _owner: Principal,
        _scope_ref: String,
    ) -> Result<Option<u64>, ScopeCallError> {
        Ok(None)
    }
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError>;

    async fn scope_apply(
        &self,
        _generation: u64,
        _change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        Err(ScopeCallError::NotSupported {
            op: subc_protocol::scope::SCOPE_APPLY_OP,
        })
    }
}

#[async_trait]
impl ScopeSyncPort for ModuleHandle {
    async fn scope_metadata_with_incarnation(
        &self,
        owner: Principal,
        scope_ref: String,
    ) -> Result<(Option<String>, Option<subc_protocol::scope::ScopeStamp>), ScopeCallError> {
        ModuleHandle::scope_describe(self, owner, scope_ref)
            .await
            .map(|reply| (Some(reply.daemon_incarnation), reply.scope))
    }

    async fn scope_metadata(
        &self,
        owner: Principal,
        scope_ref: String,
    ) -> Result<Option<subc_protocol::scope::ScopeStamp>, ScopeCallError> {
        ModuleHandle::scope_describe(self, owner, scope_ref)
            .await
            .map(|reply| reply.scope)
    }
    async fn scope_epoch(
        &self,
        owner: Principal,
        scope_ref: String,
    ) -> Result<Option<u64>, ScopeCallError> {
        ModuleHandle::scope_describe(self, owner, scope_ref)
            .await
            .map(|reply| reply.scope_epoch)
    }
    async fn scope_apply(
        &self,
        generation: u64,
        change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        let (upsert, end) = match change {
            RunScopeChange::Open(record) => (vec![record], Vec::new()),
            RunScopeChange::End(record) => (Vec::new(), vec![record]),
        };
        let reply = ModuleHandle::scope_apply(self, generation, upsert, end).await?;
        Ok(AcceptedApply {
            generation: reply.generation,
            results: reply.results,
            end_results: reply.end_results,
            ended: reply.ended,
        })
    }
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        let reply = ModuleHandle::scope_sync(self, generation, scopes).await?;
        Ok(AcceptedSync {
            generation: reply.generation,
            results: reply.results,
            ended: reply.ended,
        })
    }
}

/// Why core stopped syncing and runs unscoped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnscopedReason {
    /// The daemon does not offer `scope.sync` (it predates scopes).
    NotSupported,
    /// The daemon gave sync authority for core's scopes to another connection.
    NotAuthority,
}

/// What one pass did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncOutcome {
    /// The daemon accepted the set. `refused` names each record it refused on
    /// its own merits, as `(ref, code)`; the rest applied.
    Sent {
        generation: u64,
        scopes: usize,
        refused: Vec<(String, String)>,
    },
    /// The set equals the one last accepted on this connection.
    Unchanged,
    /// Core runs unscoped on this connection; nothing was sent.
    Unscoped(UnscopedReason),
    /// Nothing was accepted this pass (a store read failed, the daemon did not
    /// answer, or it kept refusing as stale); the next pass tries again.
    Deferred(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FullSyncCause {
    Initial,
    Reconnect,
    UncertainApply,
    ChangedProjection,
    HeadEpoch,
    Partial,
}

impl FullSyncCause {
    fn as_str(self) -> &'static str {
        match self {
            Self::Initial => "initial",
            Self::Reconnect => "reconnect",
            Self::UncertainApply => "uncertain_apply",
            Self::ChangedProjection => "changed_projection",
            Self::HeadEpoch => "head_epoch",
            Self::Partial => "partial",
        }
    }
}

#[derive(Default)]
struct OwnerState {
    #[cfg(test)]
    derivations: usize,
    last_generation: u64,
    last_accepted: Option<Vec<ScopeRecord>>,
    pending_sync_cause: Option<FullSyncCause>,
    connection_registered: bool,
    unscoped: Option<UnscopedReason>,
    /// Set while syncs keep failing, so a long outage logs once, not per pass.
    failing: bool,
    /// Set while ending finished codemode run scopes keeps failing, so it logs
    /// once, not per pass.
    run_end_flush_failing: bool,
    logged_unbuildable_runs: HashSet<String>,
    /// The rich-UI carrier the last readable `catalog.list` named, if exactly
    /// one module qualified.
    rich_ui_carrier: Option<String>,
    /// Whether the last `catalog.list` read succeeded. Until one does, and
    /// while reads fail, no scope gains a rich-UI carrier: a scope keeps only
    /// the entry it was last synced with ([`OwnerState::rich_ui_listed`])
    /// until a readable catalog decides again.
    rich_ui_catalog_readable: bool,
    /// The rich-UI carrier entry each scope listed in the last accepted full
    /// sync, by scope ref.
    rich_ui_listed: HashMap<String, ScopeCarrier>,
    awaited_work_listed: awaited_work_carriers::AcceptedListings,
    /// The competing claimants last warned about, so a catalog naming the
    /// same two or more modules warns once, not on every pass.
    rich_ui_claimants_warned: Option<Vec<String>>,
    /// Rich-UI notices already logged, one per scope and reason.
    rich_ui_logged: HashSet<String>,
}

impl OwnerState {
    /// Keep the logged-once marks only for runs still unbuildable, so the set
    /// can't grow with every run that ever was. A run that becomes
    /// unbuildable again logs again.
    fn forget_unbuildable_logs_except(&mut self, unbuildable: &[String]) {
        self.logged_unbuildable_runs
            .retain(|run| unbuildable.contains(run));
    }

    /// Keep the rich-UI logged-once marks only for scopes in `live`. Each
    /// mark is keyed `reason:scope_ref`.
    fn forget_rich_ui_logs_except<'a>(&mut self, live: impl IntoIterator<Item = &'a str>) {
        let live: HashSet<&str> = live.into_iter().collect();
        self.rich_ui_logged.retain(|key| {
            key.split_once(':')
                .is_some_and(|(_, scope_ref)| live.contains(scope_ref))
        });
    }
}

#[derive(PartialEq, Eq)]
pub struct ScopeInputs {
    revision: i64,
    provider: Option<String>,
    rich_ui_carrier: Option<String>,
    rich_ui_catalog_readable: bool,
    rich_ui_listed: HashMap<String, ScopeCarrier>,
    pub session_tools: Vec<(String, Arc<Vec<crate::rich_ui_carrier::SessionTool>>)>,
    awaited_work_providers: awaited_work_carriers::ProviderReads,
    flow_reads: HashMap<String, ScopeRecord>,
    routing_operations: HashMap<String, ScopeRecord>,
}

struct DerivedSet {
    inputs: ScopeInputs,
    set: Vec<ScopeRecord>,
    carriers: awaited_work_carriers::SessionCarrierListings,
    deadline: Option<i64>,
}

/// Serializes run applies with full-sync snapshots across connection replacements.
/// The floor survives replacement so two owners cannot allocate the same
/// generation. The store reserves ranges in `scope_generation_floor`, so a
/// restarted process starts above the previous process's reserved range.
/// A failed reservation is logged and the generation is still used, without
/// the restart guarantee.
#[derive(Default)]
pub struct PublicationCoordinator {
    publication: tokio::sync::Mutex<()>,
    floor: Mutex<u64>,
    last_apply_generation: AtomicU64,
    accepted_apply_generation: AtomicU64,
    // Owner replacement means a new daemon connection, including after a
    // failed first sync. Counting registrations distinguishes that reconnect
    // from this process's first full sync in the send log.
    connections: AtomicU64,
    // Keep active Basal flow-call scopes in memory so a new daemon connection
    // can republish them, but restarting core cannot resurrect abandoned calls.
    pub flow_reads: Mutex<HashMap<String, ScopeRecord>>,
    /// One-operation routing scopes survive reconnects within this process,
    /// but disappear on restart and expire even if an operation is cancelled.
    pub routing_operations: Mutex<HashMap<String, ScopeRecord>>,
}

impl PublicationCoordinator {
    pub async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.publication.lock().await
    }

    fn register_connection(&self) -> bool {
        self.connections.fetch_add(1, Ordering::AcqRel) != 0
    }

    /// `record` supplies a generation from the owner's durable reservation.
    /// It starts above any range reserved by an earlier process, even if the
    /// candidate from the local clock is lower.
    fn next_generation(&self, own_last: u64, now_ms: i64, record: impl FnOnce(u64) -> u64) -> u64 {
        let mut floor = self.floor.lock().expect("publication floor poisoned");
        let candidate = floor
            .checked_add(1)
            .expect("scope generation exhausted")
            .max(own_last.checked_add(1).expect("scope generation exhausted"))
            .max(u64::try_from(now_ms).unwrap_or(0));
        let generation = record(candidate).max(candidate);
        *floor = generation;
        generation
    }
}

pub fn publication_coordinator() -> Arc<PublicationCoordinator> {
    static COORDINATOR: OnceLock<Arc<PublicationCoordinator>> = OnceLock::new();
    Arc::clone(COORDINATOR.get_or_init(|| Arc::new(PublicationCoordinator::default())))
}

type LogSink = Arc<dyn Fn(&str) + Send + Sync>;

/// How long a completed or errored worker that nobody settles keeps its scope
/// after its last activity. It is the window the worktree cleanup already gives
/// the same unsettled finished work before reclaiming its directory
/// ([`crate::worktree::DEFAULT_REVIEW_GRACE_MS`], 12 hours), so a delivery
/// still waiting for review keeps both its worktree and its scope.
pub const UNSETTLED_WORKER_SCOPE_IDLE_MS: i64 = crate::worktree::DEFAULT_REVIEW_GRACE_MS;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LastSyncOutcome {
    Accepted,
    Deferred,
    #[default]
    Never,
}

/// What the daemon holds of core's scopes, as far as core knows: the
/// records its last accepted sync applied, the ones it refused, and whether
/// core runs unscoped. Senders that must not open a route under a scope the
/// daemon does not know yet wait on it ([`wait_scope_held`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncedView {
    /// Applied records: ref to epoch.
    pub scopes: HashMap<String, u64>,
    /// Records the daemon refused on their own merits: ref to (epoch, code).
    pub refused: HashMap<String, (u64, String)>,
    pub unscoped: Option<UnscopedReason>,
    pub last_sync_outcome: LastSyncOutcome,
    /// IDs of unexpired running codemode rows whose scope conversion failed,
    /// for example because their stored catalog has the wrong JSON shape.
    /// The lifecycle handler can move them to Terminal while valid sessions sync.
    pub unbuildable_runs: Vec<String>,
    /// Sync passes completed on this connection. A change that keeps every
    /// epoch (a carrier added in place) is visible to a waiter only as a
    /// later pass, so [`wait_next_sync_pass`] watches this count.
    pub passes: u64,
}

impl SyncedView {
    pub fn run_scopes_ready(&self) -> bool {
        self.unscoped.is_none() && self.last_sync_outcome == LastSyncOutcome::Accepted
    }
}

/// Core's scope registration for one daemon connection.
pub struct ScopeOwner<P> {
    scope_workdir_supported: bool,
    projects_consumer: Option<crate::projects_consumer::SharedProjectsConsumer>,
    on_behalf_of_agent_supported: bool,
    worker_runs_supported: bool,
    bind_proof_supported: bool,
    replace_if_idle_supported: bool,
    store: Arc<AlfonsoCoreStore>,
    port: P,
    core_module_id: String,
    idle_window_ms: i64,
    log: LogSink,
    state: Mutex<OwnerState>,
    withdraw_port: Option<Arc<dyn crate::relay_custody::RelayWithdrawPort>>,
    flow_catalog_port: Option<Arc<dyn FlowCatalogPort>>,
    session_tools_port: Option<Arc<dyn crate::rich_ui_carrier::SessionToolsPort>>,
    consent_client: Option<Arc<crate::consent_client::ConsentClient>>,
    synced: watch::Sender<SyncedView>,
    full_sync: tokio::sync::Mutex<()>,
    resume_image: resume::ResumeImage,
    repair: repair::Repair,
    coordinator: Arc<PublicationCoordinator>,
    clock: Arc<dyn Fn(i64) -> i64 + Send + Sync>,
    scope_apply_supported: bool,
    scope_metadata_cache: tokio::sync::Mutex<workdir::ScopeMetadataCache>,
}

impl<P: ScopeSyncPort> ScopeOwner<P> {
    pub fn new(store: Arc<AlfonsoCoreStore>, port: P, core_module_id: impl Into<String>) -> Self {
        Self {
            scope_workdir_supported: false,
            projects_consumer: None,
            on_behalf_of_agent_supported: false,
            worker_runs_supported: false,
            bind_proof_supported: false,
            replace_if_idle_supported: false,
            store,
            port,
            core_module_id: core_module_id.into(),
            idle_window_ms: UNSETTLED_WORKER_SCOPE_IDLE_MS,
            log: Arc::new(|line: &str| eprintln!("[{PREFRONTAL_MODULE_ID}] {line}")),
            state: Mutex::new(OwnerState::default()),
            withdraw_port: None,
            flow_catalog_port: None,
            session_tools_port: None,
            consent_client: None,
            synced: watch::channel(SyncedView::default()).0,
            full_sync: tokio::sync::Mutex::default(),
            resume_image: resume::ResumeImage::default(),
            repair: repair::Repair::default(),
            coordinator: publication_coordinator(),
            clock: Arc::new(|_| now_ms()),
            scope_apply_supported: false,
            scope_metadata_cache: tokio::sync::Mutex::default(),
        }
    }

    pub fn with_withdraw_port(
        mut self,
        port: Arc<dyn crate::relay_custody::RelayWithdrawPort>,
    ) -> Self {
        self.withdraw_port = Some(port);
        self
    }

    pub fn with_flow_catalog_port(mut self, port: Arc<dyn FlowCatalogPort>) -> Self {
        self.flow_catalog_port = Some(port);
        self
    }

    /// Where session scopes learn their sessions' tools, to decide whether
    /// they list the rich-UI carrier ([`crate::rich_ui_carrier`]). Without
    /// it no session scope lists that carrier.
    pub fn with_session_tools_port(
        mut self,
        port: Arc<dyn crate::rich_ui_carrier::SessionToolsPort>,
    ) -> Self {
        self.session_tools_port = Some(port);
        self
    }

    pub fn with_scope_workdir(
        mut self,
        supported: bool,
        projects: crate::projects_consumer::SharedProjectsConsumer,
    ) -> Self {
        self.scope_workdir_supported = supported;
        self.projects_consumer = Some(projects);
        self
    }

    /// Set whether this connection advertised scope-on-behalf-of/v1.
    pub fn with_on_behalf_of_agent_supported(mut self, supported: bool) -> Self {
        self.on_behalf_of_agent_supported = supported;
        self
    }

    pub fn with_worker_runs_supported(mut self, supported: bool) -> Self {
        self.worker_runs_supported = supported;
        self
    }

    /// Set whether this connection's HELLO_ACK advertised scope.apply. Codemode
    /// requires that delta operation before publishing runs; session scopes
    /// still use full-set scope.sync.
    pub fn with_scope_apply_supported(mut self, supported: bool) -> Self {
        self.scope_apply_supported = supported;
        self
    }

    pub fn with_bind_proof_supported(mut self, supported: bool) -> Self {
        self.bind_proof_supported = supported;
        self
    }

    pub fn with_replace_if_idle_supported(mut self, supported: bool) -> Self {
        self.replace_if_idle_supported = supported;
        self
    }

    pub fn with_consent_client(
        mut self,
        client: Arc<crate::consent_client::ConsentClient>,
    ) -> Self {
        self.consent_client = Some(client);
        self
    }

    /// Follow what the daemon holds of core's scopes.
    pub fn synced_view(&self) -> watch::Receiver<SyncedView> {
        self.synced.subscribe()
    }

    /// Send log lines to `log` instead of stderr.
    pub fn with_log(mut self, log: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.log = Arc::new(log);
        self
    }

    /// Supply a clock for the locked re-read, independently of the preliminary sample.
    pub fn with_clock(mut self, clock: impl Fn() -> i64 + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(move |_| clock());
        self
    }

    pub fn coordinator(&self) -> Arc<PublicationCoordinator> {
        Arc::clone(&self.coordinator)
    }

    /// The caller holds the publication lock through the apply reply or its timeout.
    /// Unsupported applies are returned unchanged; only sync can disable scoping.
    pub async fn apply_run_scope(
        &self,
        generation: u64,
        mut change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        let (connection, retry_busy) = self.repair.apply_connection(&change)?;
        if let RunScopeChange::Open(record) = &change {
            if record.attributes.run_id.is_some() && record.attributes.agent_id.is_none() {
                if !self.worker_runs_supported {
                    return Err(ScopeCallError::Refused {
                        code: "worker_runs_unsupported".into(),
                        message: "daemon does not advertise worker-runs/v1".into(),
                        detail: None,
                    });
                }
                if record.attributes.on_behalf_of_agent.is_none() {
                    return Err(ScopeCallError::Refused {
                        code: "worker_run_attribution_unknown".into(),
                        message: "worker run has no owning head attribution".into(),
                        detail: None,
                    });
                }
                if record.attributes.delegates || record.attributes.flow_id.is_some() {
                    return Err(ScopeCallError::Refused {
                        code: "worker_run_attributes_invalid".into(),
                        message: "worker run cannot delegate agent authority or carry flow_id"
                            .into(),
                        detail: None,
                    });
                }
            }
            if record.expires_at_ms.is_none() {
                return Err(ScopeCallError::NotSupported {
                    op: "run scope requires expires_at_ms",
                });
            }
        }
        if let RunScopeChange::Open(record) = &mut change {
            self.decorate_scope(record, None).await?;
        } else if let RunScopeChange::End(record) = &change {
            self.scope_metadata_cache
                .lock()
                .await
                .remove(&reserved(&self.core_module_id), &record.scope_ref);
        }
        // Take the accepted set before sending: dropping this future can leave
        // an applied change unconfirmed, and a failed end must be repaired by a
        // full sync. Only a confirmed in-order reply can extend the saved set.
        self.coordinator
            .last_apply_generation
            .fetch_max(generation, Ordering::AcqRel);
        let accepted_before_apply = {
            let repair = self.repair.lock();
            repair.check_apply(connection, &change)?;
            let mut state = self.state.lock().expect("scope owner state poisoned");
            let accepted = state.last_accepted.take();
            if accepted.is_some() {
                state.pending_sync_cause = Some(FullSyncCause::UncertainApply);
            }
            accepted
        };
        // `busy` means the daemon briefly couldn't confirm core's launch standing
        // and applied nothing, so the same generation is sent again.
        let mut backoff = BUSY_BACKOFF_START;
        let started = tokio::time::Instant::now();
        let reply = loop {
            match self
                .repair
                .send(
                    connection,
                    Some(&change),
                    self.port.scope_apply(generation, change.clone()),
                )
                .await
            {
                Err(error)
                    if retry_busy
                        && error.code() == Some(SCOPE_BUSY)
                        && started.elapsed() + backoff <= BUSY_RETRY_BUDGET =>
                {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(BUSY_BACKOFF_CAP);
                }
                reply => break reply,
            }
        };
        let mut repair = self.repair.lock();
        repair.check_apply(connection, &change)?;
        let confirmed = self.resume_image.record_apply(generation, &change, &reply);
        if confirmed {
            self.repair.applied(&mut repair, &change);
        }
        if let Ok(accepted) = &reply {
            if accepted.generation == generation {
                self.coordinator
                    .accepted_apply_generation
                    .fetch_max(generation, Ordering::AcqRel);
                let mut state = self.state.lock().expect("scope owner state poisoned");
                // The publication contract allocates through next_generation
                // while holding the shared lock. A different current generation
                // leaves the baseline invalid and forces a repairing full sync.
                if state.last_generation == generation {
                    if confirmed {
                        if let Some(mut baseline) = accepted_before_apply {
                            apply_to_accepted_baseline(&mut baseline, &change);
                            state.last_accepted = Some(baseline);
                            state.pending_sync_cause = None;
                        }
                    } else if accepted_before_apply.is_some() {
                        state.pending_sync_cause = Some(FullSyncCause::Partial);
                    }
                }
            }
        }
        reply
    }

    pub fn unscoped_reason(&self) -> Option<UnscopedReason> {
        self.state
            .lock()
            .expect("scope owner state poisoned")
            .unscoped
    }

    #[cfg(test)]
    fn read_set(&self, now_ms: i64) -> Result<Vec<ScopeRecord>, String> {
        self.derive_set(now_ms).map(|derived| derived.set)
    }

    fn prepare_set(&self, now_ms: i64) -> Result<(), String> {
        self.store
            .retire_exported_move_scopes(&self.core_module_id, now_ms)
            .map_err(|error| format!("retire exported head scopes: {error}"))?;
        // Before activation, absence from the replica is not evidence that an
        // owner ended. Send the durable set without changing removals or epochs.
        let suspended = self
            .store
            .agent_identity_cutover_state()
            .map_err(|error| format!("read identity readiness: {error}"))?
            .is_some_and(|state| {
                state != prefrontal_core_store::agent_identity_replica::CutoverState::Active
            });
        if !suspended {
            self.store
                .reconcile_session_scopes(now_ms, self.idle_window_ms)
                .map_err(|error| format!("reconcile session scopes: {error}"))?;
            self.store
                .retire_ended_seat_tool_permissions(now_ms)
                .map_err(|error| format!("retire ended seat permissions: {error}"))?;
        }
        Ok(())
    }

    /// [`Self::read_prepared_set`] over the listed rows, inside one token read
    /// (`rich_ui_carrier::with_derivation_tokens`) so the per-row lookups below
    /// don't each start a store read.
    fn read_prepared_rows(
        &self,
        now_ms: i64,
        inputs: &ScopeInputs,
        carriers: &mut awaited_work_carriers::SessionCarrierListings,
        mut rows: Vec<SessionScopeRow>,
    ) -> Result<Vec<ScopeRecord>, String> {
        let mut pending_heads = HashMap::new();
        for row in rows
            .iter_mut()
            .filter(|row| row.kind == SessionScopeKind::Head)
        {
            if let Some(pending) =
                crate::rich_ui_carrier::pending_head_registration(&self.store, &row.scope_ref)
                    .map_err(|_| "read pending head registration failed".to_owned())?
            {
                row.scope_epoch = pending.scope_epoch;
                pending_heads.insert(row.scope_ref.clone(), pending);
            }
        }
        // The store still holds the previous head epoch until acceptance. Use
        // the staged epoch for every child in the very same publication.
        for row in &mut rows {
            if let Some(parent) = &mut row.parent {
                if let Some(pending) = pending_heads.get(&parent.scope_ref) {
                    parent.scope_epoch = pending.scope_epoch;
                }
            }
        }
        crate::rich_ui_carrier::forget_sent_plans_except(
            &rows
                .iter()
                .map(|row| row.scope_ref.as_str())
                .collect::<HashSet<&str>>(),
        );
        if let Some(port) = &self.session_tools_port {
            port.retain_live(&rows);
        }
        let provider = self.consent_client.as_ref().and_then(|c| c.provider());
        let runners = self
            .store
            .worker_scope_runners(
                &rows
                    .iter()
                    .filter(|row| row.kind == SessionScopeKind::Worker)
                    .map(|row| row.scope_ref.as_str())
                    .collect::<Vec<_>>(),
            )
            .map_err(|error| error.to_string())?;
        let mut set: Vec<ScopeRecord> =
            rows.iter()
                .map(|row| {
                    let parent_head_agent_id = if self.on_behalf_of_agent_supported {
                        worker_parent_agent_id(row, &rows)
                    } else {
                        None
                    };
                    let mut record = consent_scope_record_with_parent_agent(
                        row,
                        &self.core_module_id,
                        provider.as_deref(),
                        parent_head_agent_id,
                        runners.get(&row.scope_ref).map(String::as_str),
                    );
                    // Registration stores a verifier only for hosts that opt in.
                    // Emit it only when the daemon advertises both required capabilities.
                    // Only a head scope stores one, so a worker row needs no read.
                    let hash = if let Some(pending) = pending_heads.get(&row.scope_ref) {
                        if !self.replace_if_idle_supported
                            || (pending.bind_proof_sha256.is_some() && !self.bind_proof_supported)
                        {
                            return Err("daemon cannot safely repair a pending head registration"
                                .to_owned());
                        }
                        pending.bind_proof_sha256.clone()
                    } else if self.bind_proof_supported
                        && self.replace_if_idle_supported
                        && row.kind == SessionScopeKind::Head
                    {
                        crate::rich_ui_carrier::head_bind_proof(
                            &self.store,
                            &row.scope_ref,
                            row.scope_epoch,
                        )
                        .map_err(|error| format!("read head scope verifier: {error}"))?
                    } else {
                        None
                    };
                    self.add_session_rich_ui_carrier(row, &mut record.carriers);
                    carriers.add_awaited_work(self, inputs, row, &mut record);
                    Ok(record
                        .with_bind_proof_sha256(hash)
                        .with_replace_only_if_idle(
                            self.replace_if_idle_supported
                                && replaces_only_if_idle(row)
                                && !pending_heads
                                    .get(&row.scope_ref)
                                    .is_some_and(|pending| pending.replace_live),
                        ))
                })
                .collect::<Result<Vec<_>, String>>()?;
        quick_sessions::add_records(self, &mut set)?;
        let mut unbuildable_runs = Vec::new();
        if self.scope_apply_supported {
            for run in self
                .store
                .active_owned_run_scopes()
                .map_err(|error| format!("read running codemode scopes: {error}"))?
            {
                if run.task_id.is_some() && !self.worker_runs_supported {
                    self.store
                        .end_run_scope(&run.run_id)
                        .map_err(|error| format!("end unsupported worker run: {error}"))?;
                    continue;
                }
                let Some(invoking) = set.iter().find(|record| {
                    matches!(record.kind, ScopeKind::Head | ScopeKind::Worker)
                        && record.scope_ref == run.invoking_ref
                }) else {
                    self.store
                        .end_run_scope(&run.run_id)
                        .map_err(|error| format!("end orphaned codemode scope: {error}"))?;
                    continue;
                };
                let parent = ScopeParent::new(
                    reserved(&self.core_module_id),
                    invoking.scope_ref.clone(),
                    invoking.scope_epoch,
                );
                if run.lifecycle != prefrontal_core_store::run_scope::RunScopeLifecycle::Running
                    || run.expires_at_ms <= now_ms
                {
                    continue;
                }
                match self.run_record(&run) {
                    Ok(record) => {
                        let record = record.with_parent(Some(parent));
                        set.push(record)
                    }
                    Err(error) => {
                        let first = self
                            .state
                            .lock()
                            .expect("scope owner state poisoned")
                            .logged_unbuildable_runs
                            .insert(run.run_id.clone());
                        if first {
                            (self.log)(&format!(
                                "scope.sync skipped unbuildable running codemode run {}: {error}",
                                run.run_id
                            ));
                        }
                        unbuildable_runs.push(run.run_id);
                    }
                }
            }
        } else {
            set.retain(|record| record.attributes.run_id.is_none());
        }
        self.state
            .lock()
            .expect("scope owner state poisoned")
            .forget_unbuildable_logs_except(&unbuildable_runs);
        set.extend(
            self.coordinator
                .flow_reads
                .lock()
                .expect("flow read scopes poisoned")
                .values()
                .filter(|record| {
                    self.scope_apply_supported
                        && record
                            .expires_at_ms
                            .is_some_and(|end| end > u64::try_from(now_ms).unwrap_or(0))
                })
                .filter(|record| {
                    record.parent.as_ref().is_some_and(|parent| {
                        rows.iter().any(|head| {
                            head.kind == SessionScopeKind::Head
                                && head.scope_ref == parent.scope_ref
                                && head.scope_epoch == parent.scope_epoch
                        })
                    })
                })
                .cloned(),
        );
        {
            let mut operations = self
                .coordinator
                .routing_operations
                .lock()
                .expect("routing operation scopes poisoned");
            operations.retain(|_, record| {
                record
                    .expires_at_ms
                    .is_some_and(|end| end > now_ms.max(0) as u64)
            });
            set.extend(operations.values().cloned());
        }
        self.synced
            .send_modify(|view| view.unbuildable_runs = unbuildable_runs);
        Ok(set)
    }

    pub fn scope_inputs(&self) -> Result<ScopeInputs, String> {
        let (session_tools, awaited_work_providers) = if let Some(port) = &self.session_tools_port {
            let rows = self
                .store
                .list_live_session_scopes()
                .map_err(|e| e.to_string())?;
            awaited_work_carriers::read_session_inputs(&self.store, port.as_ref(), &rows)
        } else {
            Default::default()
        };
        let state = self.state.lock().expect("scope owner state poisoned");
        Ok(ScopeInputs {
            revision: self
                .store
                .scope_input_revision()
                .map_err(|e| e.to_string())?,
            provider: self.consent_client.as_ref().and_then(|c| c.provider()),
            rich_ui_carrier: state.rich_ui_carrier.clone(),
            rich_ui_catalog_readable: state.rich_ui_catalog_readable,
            rich_ui_listed: state.rich_ui_listed.clone(),
            session_tools,
            awaited_work_providers,
            flow_reads: self
                .coordinator
                .flow_reads
                .lock()
                .expect("flow read scopes poisoned")
                .clone(),
            routing_operations: self
                .coordinator
                .routing_operations
                .lock()
                .expect("routing operation scopes poisoned")
                .clone(),
        })
    }

    fn derive_set(&self, now: i64) -> Result<DerivedSet, String> {
        // Finish our own repairs before sampling, so they do not force duplicate
        // location lookups. Any mutation during the component reads still
        // invalidates the result, including a concurrent repair.
        self.prepare_set(now)?;
        let inputs = self.scope_inputs()?;
        let mut carriers = awaited_work_carriers::SessionCarrierListings::default();
        let set = self.read_prepared_set(now, &inputs, &mut carriers)?;
        let deadline = self
            .store
            .scope_expiry_deadline(self.idle_window_ms, now)
            .map_err(|e| e.to_string())?
            .into_iter()
            .chain(
                set.iter()
                    .filter_map(|s| s.expires_at_ms.and_then(|t| i64::try_from(t).ok())),
            )
            .min();
        Ok(DerivedSet {
            inputs,
            set,
            carriers,
            deadline,
        })
    }

    /// Remember the rich-UI carrier `catalog.list` names. Two or more
    /// verified claimants list none; the owner warns when the set of
    /// competing claimants changes, not once per scope or sync pass.
    fn observe_rich_ui_catalog(&self, choice: crate::rich_ui_carrier::CarrierChoice) {
        use crate::rich_ui_carrier::CarrierChoice;
        let (carrier, claimants) = match choice {
            CarrierChoice::None => (None, None),
            CarrierChoice::One(carrier) => (Some(carrier), None),
            CarrierChoice::Ambiguous(claimants) => (None, Some(claimants)),
        };
        let warn = {
            let mut state = self.state.lock().expect("scope owner state poisoned");
            state.rich_ui_carrier = carrier;
            state.rich_ui_catalog_readable = true;
            if state.rich_ui_claimants_warned == claimants {
                None
            } else {
                state.rich_ui_claimants_warned = claimants.clone();
                claimants
            }
        };
        if let Some(claimants) = warn {
            (self.log)(&format!(
                "rich-UI carrier: modules {} each declare {} with a verified nonce; \
                 no scope lists a rich-UI carrier until exactly one does",
                claimants.join(", "),
                crate::rich_ui_carrier::CAPABILITY
            ));
        }
    }

    /// A `catalog.list` read failed: until one succeeds, no scope gains a
    /// rich-UI carrier (see [`Self::keep_rich_ui_listing_while_unreadable`]).
    fn rich_ui_catalog_unreadable(&self) {
        self.state
            .lock()
            .expect("scope owner state poisoned")
            .rich_ui_catalog_readable = false;
    }

    /// While `catalog.list` cannot be read, the carrier is not decided, so no
    /// scope may gain one: scope `scope_ref` keeps only the rich-UI entry it
    /// was last synced with, unchanged, and a scope that listed none gets
    /// none (a session or run opened during the outage included). Answers
    /// whether the catalog is unreadable, in which case the caller adds
    /// nothing more.
    fn keep_rich_ui_listing_while_unreadable(
        &self,
        scope_ref: &str,
        carriers: &mut Vec<ScopeCarrier>,
    ) -> bool {
        let previous = {
            let state = self.state.lock().expect("scope owner state poisoned");
            if state.rich_ui_catalog_readable {
                return false;
            }
            state.rich_ui_listed.get(scope_ref).cloned()
        };
        if let Some(entry) = previous {
            crate::rich_ui_carrier::add_carrier(carriers, entry);
        }
        true
    }

    /// Log `line` once for `key` over this owner's life.
    fn log_rich_ui_once(&self, key: String, line: impl FnOnce() -> String) {
        let first = self
            .state
            .lock()
            .expect("scope owner state poisoned")
            .rich_ui_logged
            .insert(key);
        if first {
            (self.log)(&line());
        }
    }

    /// Add the rich-UI carrier to one scope's `carriers` when its session
    /// holds a view tool or `show_ui`. `session` names the session in logs.
    fn add_rich_ui_carrier(
        &self,
        carriers: &mut Vec<ScopeCarrier>,
        scope_ref: &str,
        session: &str,
        tools: &[crate::rich_ui_carrier::SessionTool],
        runner: Option<&str>,
    ) {
        use crate::rich_ui_carrier::{add_carrier, listing, Listing, MAX_CARRIER_TARGETS};
        if self.keep_rich_ui_listing_while_unreadable(scope_ref, carriers) {
            return;
        }
        let carrier = self
            .state
            .lock()
            .expect("scope owner state poisoned")
            .rich_ui_carrier
            .clone();
        match listing(carrier.as_deref(), tools, runner) {
            Listing::NotListed => {}
            Listing::Listed {
                carrier: entry,
                runner_known,
            } => {
                let name = carrier.unwrap_or_default();
                if !runner_known {
                    self.log_rich_ui_once(format!("runner:{scope_ref}"), || {
                        format!(
                            "rich-UI carrier {name} on scope {scope_ref} targets providers only: \
                             core does not know the runner hosting session {session}"
                        )
                    });
                }
                if !add_carrier(carriers, entry) {
                    self.log_rich_ui_once(format!("limit:{scope_ref}"), || {
                        format!(
                            "rich-UI carrier {name} keeps its existing entry on scope \
                             {scope_ref} (session {session}) without this session's view \
                             targets: adding them would exceed the daemon's limit of \
                             {MAX_CARRIER_TARGETS} targets per carrier"
                        )
                    });
                }
            }
            Listing::OverLimit { carrier, count } => {
                self.log_rich_ui_once(format!("limit:{scope_ref}"), || {
                    format!(
                        "rich-UI carrier {carrier} not listed on scope {scope_ref} \
                         (session {session}): {count} targets exceed the daemon's limit \
                         of {MAX_CARRIER_TARGETS} per carrier"
                    )
                });
            }
            Listing::NoTargets { carrier } => {
                self.log_rich_ui_once(format!("runner:{scope_ref}"), || {
                    format!(
                        "rich-UI carrier {carrier} not listed on scope {scope_ref}: core does \
                         not know the runner hosting session {session} and no other module \
                         is left to target"
                    )
                });
            }
        }
    }

    /// The rich-UI carrier for a codemode run's scope, from the tags kept in
    /// its stored catalog. The runner is the one hosting the invoking session.
    fn add_run_rich_ui_carrier(
        &self,
        run: &OwnedRunScope,
        head_harness: Option<ScopeHarness>,
        carriers: &mut Vec<ScopeCarrier>,
    ) {
        let Ok(catalog) =
            serde_json::from_str::<Vec<crate::codemode_scope::CatalogTool>>(&run.catalog_json)
        else {
            return;
        };
        let tools: Vec<crate::rich_ui_carrier::SessionTool> = catalog
            .into_iter()
            .map(|tool| crate::rich_ui_carrier::SessionTool {
                provider: tool.module,
                name: tool.tool,
                capabilities: tool.capabilities,
            })
            .collect();
        self.add_rich_ui_carrier(
            carriers,
            &run.scope_ref,
            &format!("codemode run {}", run.run_id),
            &tools,
            head_harness.and_then(crate::rich_ui_carrier::hosting_runner),
        );
    }

    /// Allocate a generation while holding the shared publication lock, so full-sync
    /// snapshots and run applies are ordered in the same sequence. The store
    /// commits a range before handing out any of its generations. A restart
    /// starts beyond that range even if the previous process ran ahead of the
    /// clock. If reserving a range fails, this process goes on with its
    /// in-memory floor, but a restart may then start below that generation.
    ///
    pub fn next_generation(&self, now_ms: i64) -> u64 {
        let mut state = self.state.lock().expect("scope owner state poisoned");
        let generation =
            self.coordinator
                .next_generation(state.last_generation, now_ms, |candidate| {
                    match self
                        .store
                        .allocate_scope_generation(&self.core_module_id, candidate)
                    {
                        Ok(generation) => generation,
                        // The in-memory floor still orders this process's
                        // publications; only the restart guarantee is lost for
                        // this one, so publishing goes on.
                        Err(error) => {
                            (self.log)(&format!(
                                "scope generation {candidate} not recorded: {error}; a restart may start below it"
                            ));
                            candidate
                        }
                    }
                });
        state.last_generation = generation;
        generation
    }

    async fn sync_pass(&self, now_ms: i64, connection: Option<u64>) -> SyncOutcome {
        // A failed flush must not hold back publication. Finished runs are
        // never in the published set, and a full sync ends every scope it
        // omits, so the sync below ends them anyway. The flush also fails on
        // every pass until this connection's first full sync is accepted,
        // because the daemon refuses scope.apply before then: after a restart
        // with a codemode run open, deferring here kept every scope
        // unpublished. A later pass retries the flush and settles the ends.
        let flushed = self.flush_run_ends(now_ms, connection).await;
        {
            let repair = self.repair.lock();
            if !repair.is_current(connection) {
                return repair::retired_sync();
            }
            let mut state = self.state.lock().expect("scope owner state poisoned");
            match &flushed {
                Err(error) if !std::mem::replace(&mut state.run_end_flush_failing, true) => {
                    (self.log)(&format!(
                        "codemode run scope ends deferred: {error}; publishing the full set, which ends them, and retrying on the next pass"
                    ));
                }
                Err(_) => {}
                Ok(()) => state.run_end_flush_failing = false,
            }
        }
        if let Some(client) = &self.consent_client {
            // An unreadable or ambiguous catalog clears consent targets, not
            // session registration. The next full-set comparison resends heads.
            let _ = client.refresh_catalog(now_ms).await;
        }
        {
            let state = self.state.lock().expect("scope owner state poisoned");
            if let Some(reason) = state.unscoped {
                return SyncOutcome::Unscoped(reason);
            }
        }
        let mut derived = None;
        if let Some(port) = &self.withdraw_port {
            // Withdrawal needs durable removals first. Reuse this derivation
            // below unless the catalog, inputs or expiry deadline moved.
            derived = match self.derive_set(now_ms) {
                Ok(set) => Some(set),
                Err(error) => return self.defer_connection_sync(connection, error),
            };
            // A stuck provider must not postpone revoking the scope. A lost
            // answer keeps its lease and is retried by a later pass; providers
            // make withdrawal idempotent and enforce scope end themselves.
            // The withdrawals keep to the budget themselves and give back the
            // claims they don't reach; the outer bound only covers the store.
            match tokio::time::timeout(
                Duration::from_secs(6),
                crate::relay_custody::withdraw_ended(
                    &self.store,
                    port.as_ref(),
                    now_ms,
                    Duration::from_secs(5),
                ),
            )
            .await
            {
                Ok(Err(error)) => (self.log)(&format!("withdraw core relays deferred: {error}")),
                Err(_) => (self.log)("withdraw core relays exceeded 5s; syncing scope removal now"),
                Ok(Ok(_)) => {}
            }
        }
        let mut retrying_stale = false;
        let mut external_stale_refusals = 0;
        let mut sampled_now = now_ms;
        loop {
            // Fetch the catalog before locking, so scope.apply opens and ends
            // do not wait behind network I/O needed by a full sync.
            let catalog = match &self.flow_catalog_port {
                Some(port) => Some(port.rich_ui_carrier().await),
                None => None,
            };
            {
                let repair = self.repair.lock();
                if !repair.is_current(connection) {
                    return repair::retired_sync();
                }
                match catalog {
                    Some(Ok(choice)) => self.observe_rich_ui_catalog(choice),
                    Some(Err(_)) => self.rich_ui_catalog_unreadable(),
                    None => {}
                }
            }
            if self.scope_workdir_supported {
                sampled_now = (self.clock)(now_ms);
            }
            let inputs = match self.scope_inputs() {
                Ok(inputs) => inputs,
                Err(error) => return self.defer_connection_sync(connection, error),
            };
            if !derived.as_ref().is_some_and(|d: &DerivedSet| {
                d.inputs == inputs && d.deadline.is_none_or(|end| end > sampled_now)
            }) {
                derived = match self.derive_set(sampled_now) {
                    Ok(set) => Some(set),
                    Err(error) => return self.defer_connection_sync(connection, error),
                };
            }
            let snapshot = derived.as_ref().expect("derived scope set");
            if let Some(client) = &self.consent_client {
                // Local retirement happens during derivation, before removals
                // are published. Bound provider work so it cannot starve scope sync.
                crate::session_notice::ended_seat::flush_for_scope_sync(
                    &self.store,
                    client,
                    sampled_now,
                    &*self.log,
                )
                .await;
            }
            let mut set = snapshot.set.clone();
            let workdir_repairs = if self.scope_workdir_supported {
                match self.decorate_set(&mut set).await {
                    Ok(repairs) => repairs,
                    Err(error) => return self.defer_connection_sync(connection, error.to_string()),
                }
            } else {
                Vec::new()
            };
            let publication = self.coordinator.lock().await;
            sampled_now = (self.clock)(now_ms);
            // Validate under the lock without deriving again. The revision is
            // bumped in the input writer's transaction, so changes during an
            // external location lookup cannot authorize an old snapshot.
            let current = match self.scope_inputs() {
                Ok(current) => current,
                Err(error) => return self.defer_connection_sync(connection, error),
            };
            if current != snapshot.inputs || snapshot.deadline.is_some_and(|end| end <= sampled_now)
            {
                derived = None;
                continue;
            }
            if !workdir_repairs.is_empty() {
                let repair = self.repair.lock();
                if !repair.is_current(connection) {
                    return repair::retired_sync();
                }
                for (scope_ref, epoch) in workdir_repairs {
                    if let Err(error) = self.store.begin_next_head_scope_epoch_for_workdir(
                        &scope_ref,
                        epoch,
                        sampled_now,
                    ) {
                        drop(repair);
                        return self.defer_connection_sync(connection, error.to_string());
                    }
                }
                // Rederive the whole set so the head and its children publish
                // together with the new parent epoch.
                derived = None;
                continue;
            }
            let cause = {
                let repair = self.repair.lock();
                if !repair.is_current(connection) {
                    return repair::retired_sync();
                }
                let mut state = self.state.lock().expect("scope owner state poisoned");
                if let Some(reason) = state.unscoped {
                    return SyncOutcome::Unscoped(reason);
                }
                // A stale refusal means the daemon saw a newer publication;
                // retry even when the store happens to match our older accepted set.
                let unchanged = !retrying_stale
                    && state
                        .last_accepted
                        .as_ref()
                        .is_some_and(|accepted| same_scope_set(accepted, &set));
                if unchanged {
                    // Keep the projection's canonical order so later equality
                    // checks normally need no map allocations.
                    snapshot.carriers.remember(&mut state, &set, &[]);
                    state.last_accepted = Some(set);
                    return SyncOutcome::Unchanged;
                }
                let cause = if let Some(cause) = state.pending_sync_cause {
                    cause
                } else if state.last_accepted.is_some() {
                    FullSyncCause::ChangedProjection
                } else if state.connection_registered {
                    FullSyncCause::UncertainApply
                } else {
                    state.connection_registered = true;
                    if self.coordinator.register_connection() {
                        FullSyncCause::Reconnect
                    } else {
                        FullSyncCause::Initial
                    }
                };
                // Keep the same attribution if this send fails and the next
                // pass retries it before another invalidation supersedes it.
                state.pending_sync_cause = Some(cause);
                cause
            };
            let generation = self.next_generation(sampled_now);
            let _resume_sync = self.resume_image.begin_sync(generation);
            drop(publication);
            (self.log)(&format!(
                "scope.sync sending generation {generation} cause={}: {} scope(s)",
                cause.as_str(),
                set.len()
            ));
            match self
                .repair
                .send(
                    connection,
                    None,
                    self.port.scope_sync(generation, set.clone()),
                )
                .await
            {
                Ok(accepted) => {
                    return self.accept_connection_sync(
                        connection,
                        generation,
                        set,
                        accepted,
                        &snapshot.carriers,
                    );
                }
                Err(ScopeCallError::NotSupported { op }) => {
                    return self.scope_sync_unavailable(
                        connection,
                        cause,
                        UnscopedReason::NotSupported,
                        &format!("the daemon does not offer {op}"),
                    )
                }
                Err(error) if error.code() == Some(SCOPE_SYNC_NOT_AUTHORITY) => {
                    return self.scope_sync_unavailable(
                        connection,
                        cause,
                        UnscopedReason::NotAuthority,
                        &error.to_string(),
                    )
                }
                Err(error) if error.code() == Some(SCOPE_SYNC_STALE) => {
                    // An apply or sync overtook this snapshot. The next attempt
                    // re-reads and allocates together under the publication lock.
                    retrying_stale = true;
                    // An apply can advance the daemon before its reply arrives.
                    // Wait for its caller to release the publication lock after
                    // the reply or timeout, then check its confirmed generation
                    // to distinguish our own race from an external stale refusal.
                    let _publication = self.coordinator.lock().await;
                    if self
                        .coordinator
                        .accepted_apply_generation
                        .load(Ordering::Acquire)
                        <= generation
                    {
                        external_stale_refusals += 1;
                        if external_stale_refusals > STALE_RETRIES {
                            return self.defer_connection_sync(
                                connection,
                                format!(
                                    "refused as stale {} times in a row",
                                    external_stale_refusals
                                ),
                            );
                        }
                    }
                }
                Err(error) => return self.defer_connection_sync(connection, error.to_string()),
            }
        }
    }

    fn commit_accepted_sync(
        &self,
        generation: u64,
        set: Vec<ScopeRecord>,
        accepted: AcceptedSync,
        repair: bool,
    ) -> SyncOutcome {
        let refused: Vec<(String, String)> = accepted
            .results
            .iter()
            .filter(|result| result.outcome == ScopeRecordOutcome::Refused)
            .map(|result| {
                (
                    result.scope_ref.clone(),
                    result.code.clone().unwrap_or_else(|| "unknown".to_owned()),
                )
            })
            .collect();
        let rejected_registrations = match self.finish_head_registrations(&set, &accepted.results) {
            Ok(rejected) => rejected,
            Err(error) => return self.defer(error),
        };
        for record in set.iter().filter(|record| record.kind == ScopeKind::Worker) {
            if accepted.results.iter().any(|result| {
                result.scope_ref == record.scope_ref
                    && result.scope_epoch == record.scope_epoch
                    && result.outcome == ScopeRecordOutcome::Refused
                    && result.code.as_deref() == Some("scope_epoch_ended")
            }) {
                match self
                    .store
                    .recover_ended_worker_scope(&record.scope_ref, record.scope_epoch)
                {
                    Ok(Some(next)) => {
                        (self.log)(&format!(
                            "scope.sync recovering ended worker {}: epoch {} -> {next}",
                            record.scope_ref, record.scope_epoch
                        ));
                        scope_set_changed();
                    }
                    Ok(None) => {}
                    Err(error) => {
                        return self.defer(format!("recover ended worker scope: {error}"))
                    }
                }
            }
        }
        // A refused record keeps whatever the daemon held for it before; the
        // others applied. Name each one: nothing else surfaces it.
        for result in accepted
            .results
            .iter()
            .filter(|result| result.outcome == ScopeRecordOutcome::Refused)
        {
            (self.log)(&format!(
                "scope.sync refused scope {} at epoch {}: {} ({})",
                result.scope_ref,
                result.scope_epoch,
                result.code.as_deref().unwrap_or("unknown"),
                result.message.as_deref().unwrap_or("")
            ));
        }
        let scopes = set.len();
        if repair {
            if let Err(error) = self.settle_omitted_run_ends(&set) {
                return self.defer(error);
            }
        }
        self.resume_image.publish_sync(
            generation,
            &set,
            &accepted.results,
            &rejected_registrations,
            &self.synced,
        );
        let first = {
            let mut state = self.state.lock().expect("scope owner state poisoned");
            let first = state.last_accepted.is_none() || state.failing;
            // A delayed sync reply must not undo invalidation from an apply
            // that started after this snapshot, even if that apply later failed.
            // Refused records also need another pass: a partial acceptance must
            // not permanently strand a worker behind its parent's publication.
            state.last_accepted = if refused.is_empty()
                && generation
                    >= self
                        .coordinator
                        .last_apply_generation
                        .load(Ordering::Acquire)
            {
                state.pending_sync_cause = None;
                Some(set)
            } else {
                state.pending_sync_cause = Some(if refused.is_empty() {
                    FullSyncCause::UncertainApply
                } else {
                    FullSyncCause::Partial
                });
                None
            };
            state.failing = false;
            first
        };
        if first {
            (self.log)(&format!(
                "scope.sync accepted generation {generation}: {scopes} scope(s), {} ended",
                accepted.ended.len()
            ));
        }
        SyncOutcome::Sent {
            generation,
            scopes,
            refused,
        }
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

#[path = "upgrade_readiness.rs"]
pub mod upgrade_readiness;
use upgrade_readiness::registered_view;
pub use upgrade_readiness::{
    clear_current_scope_owner, current_scope_owner, set_current_scope_owner,
};

/// The operations needed by run publishers, independent of the connection's port type.
#[async_trait]
pub trait RunScopeOwner: Send + Sync {
    fn upgrade_readiness(&self) -> Option<&dyn upgrade_readiness::RunScopeReadiness> {
        None
    }
    async fn scope_metadata(
        &self,
        _scope_ref: String,
    ) -> Result<Option<subc_protocol::scope::ScopeStamp>, ScopeCallError> {
        Err(ScopeCallError::NotSupported {
            op: "scope.describe",
        })
    }
    /// A routed selection belongs to its spending worker whenever that worker
    /// already exists. Returning None means no such session has been created.
    async fn routing_task_scope(
        &self,
        _task: &str,
    ) -> Result<Option<subc_client_rs::ScopeSelector>, String> {
        Ok(None)
    }
    async fn routing_task_location(
        &self,
        _task: &str,
    ) -> Result<Option<(std::path::PathBuf, Option<String>)>, String> {
        Ok(None)
    }
    async fn routing_operation_record(
        &self,
        _reference: String,
        _workdir: &std::path::Path,
    ) -> Result<ScopeRecord, String> {
        Err("routing operation scopes are unavailable".into())
    }
    async fn routing_folder_project(
        &self,
        _workdir: &std::path::Path,
    ) -> Result<(std::path::PathBuf, Option<String>), String> {
        Err("routing project identity is unavailable".into())
    }
    async fn register_head_scope(
        &self,
        _registration: crate::host_scope::ValidatedRegistration,
    ) -> Result<crate::scope_bind_proof::RegisterReply, subc_protocol::ErrorBody> {
        Err(crate::scope_bind_proof::unavailable())
    }
    fn synced_view(&self) -> watch::Receiver<SyncedView>;
    fn scope_apply_supported(&self) -> bool;
    fn worker_runs_supported(&self) -> bool {
        false
    }
    fn coordinator(&self) -> Arc<PublicationCoordinator>;
    async fn wait_run_scope_open(
        &self,
        _deadline: tokio::time::Instant,
    ) -> Result<(), ScopeWaitError> {
        Ok(())
    }
    fn run_scope_open_pending(&self) -> bool {
        false
    }
    async fn wait_run_scope_parent(
        &self,
        _scope_ref: &str,
        _epoch: u64,
        _deadline: tokio::time::Instant,
    ) -> Result<(), ScopeWaitError> {
        Ok(())
    }
    fn run_scope_end_deferred(&self) -> bool {
        false
    }
    fn next_generation(&self, now_ms: i64) -> u64;
    async fn apply_run_scope(
        &self,
        generation: u64,
        change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError>;
    /// The record that opens `row`'s run scope, with the carriers a full
    /// sync would list for it, so opening the run and the next sync agree.
    fn run_record(&self, row: &OwnedRunScope) -> Result<ScopeRecord, String> {
        run_scope_record(row)
    }
}

#[async_trait]
impl<P: ScopeSyncPort> RunScopeOwner for ScopeOwner<P> {
    fn upgrade_readiness(&self) -> Option<&dyn upgrade_readiness::RunScopeReadiness> {
        Some(self)
    }
    async fn scope_metadata(
        &self,
        scope_ref: String,
    ) -> Result<Option<subc_protocol::scope::ScopeStamp>, ScopeCallError> {
        self.port
            .scope_metadata(reserved(&self.core_module_id), scope_ref)
            .await
    }
    async fn routing_task_scope(
        &self,
        task: &str,
    ) -> Result<Option<subc_client_rs::ScopeSelector>, String> {
        let Some(task_row) = self
            .store
            .get_task(task)
            .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        let row = self
            .store
            .session_scope_for_task(task)
            .map_err(|error| error.to_string())?
            .filter(|row| row.removed_at.is_none());
        let Some(row) = row else {
            if task_row.finalized_at.is_none()
                && matches!(task_row.task_state.as_deref(), Some("completed" | "error"))
            {
                return Ok(None);
            }
            return Err(format!("task {task} has no live spending scope"));
        };
        wait_until_held(
            self.synced_view(),
            &row.scope_ref,
            row.scope_epoch,
            SCOPE_SYNC_WAIT,
            || scope_set_changed(),
        )
        .await
        .map_err(|error| error.to_string())?;
        crate::outbound_scope::core_scope_selector(
            &row.scope_ref,
            row.scope_epoch,
            &scope_record(&row, &self.core_module_id).attributes,
            ROUTING_MODULE_ID,
        )
        .map(Some)
        .map_err(|error| error.message())
    }
    async fn routing_task_location(
        &self,
        task: &str,
    ) -> Result<Option<(std::path::PathBuf, Option<String>)>, String> {
        let Some(task) = self
            .store
            .get_task(task)
            .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        if let Some(row) = self
            .store
            .session_scope_for_task(&task.background_task_id)
            .map_err(|error| error.to_string())?
            .filter(|row| row.removed_at.is_none())
        {
            if let Some(stamp) = self
                .port
                .scope_metadata(reserved(&self.core_module_id), row.scope_ref)
                .await
                .map_err(|error| error.to_string())?
                .filter(|stamp| stamp.scope_epoch == row.scope_epoch)
            {
                if let Some(workdir) = stamp.workdir {
                    return Ok(Some((workdir.into(), stamp.project_id)));
                }
            }
        }
        let worktree = task
            .worktree_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        let workdir = worktree
            .as_ref()
            .and_then(|worktree| worktree["path"].as_str())
            .map(str::to_owned)
            .or(task.parent_directory)
            .ok_or("worker has no routing folder")?;
        let projects = self
            .projects_consumer
            .as_ref()
            .ok_or("worker project identity is unavailable")?;
        let resolved = projects
            .load()
            .resolve(&workdir)
            .await
            .ok_or("worker project identity is unavailable")?;
        let project = (resolved.via.as_deref() != Some("implicit"))
            .then_some(resolved.project_id)
            .filter(|id| subc_protocol::scope::validate_project_id(id).is_ok());
        Ok(Some((workdir.into(), project)))
    }
    async fn routing_operation_record(
        &self,
        reference: String,
        workdir: &std::path::Path,
    ) -> Result<ScopeRecord, String> {
        if !self.scope_workdir_supported || !self.scope_apply_supported {
            return Err("routing requires scoped project metadata and scope.apply".into());
        }
        let (workdir, project) = self.routing_folder_project(workdir).await?;
        let mut record = ScopeRecord::new(reference, 1, ScopeKind::Ephemeral)
            .with_expires_at_ms(Some((self.clock)(now_ms()).max(0) as u64 + 30_000));
        record.workdir = Some(workdir.to_string_lossy().into_owned());
        record.project_id = project;
        Ok(record)
    }
    async fn routing_folder_project(
        &self,
        workdir: &std::path::Path,
    ) -> Result<(std::path::PathBuf, Option<String>), String> {
        let workdir = std::fs::canonicalize(workdir)
            .map_err(|error| format!("resolve routing folder: {error}"))?;
        let projects = self
            .projects_consumer
            .as_ref()
            .ok_or("routing requires project identity resolution")?;
        let resolved = projects
            .load()
            .resolve(&workdir.to_string_lossy())
            .await
            .ok_or("routing project identity is unavailable")?;
        let project = (resolved.via.as_deref() != Some("implicit"))
            .then_some(resolved.project_id)
            .filter(|id| subc_protocol::scope::validate_project_id(id).is_ok());
        Ok((workdir, project))
    }
    async fn register_head_scope(
        &self,
        registration: crate::host_scope::ValidatedRegistration,
    ) -> Result<crate::scope_bind_proof::RegisterReply, subc_protocol::ErrorBody> {
        ScopeOwner::register_head_scope(self, registration).await
    }
    fn synced_view(&self) -> watch::Receiver<SyncedView> {
        self.synced_view()
    }
    fn scope_apply_supported(&self) -> bool {
        self.scope_apply_supported
    }
    fn worker_runs_supported(&self) -> bool {
        self.worker_runs_supported
    }
    fn coordinator(&self) -> Arc<PublicationCoordinator> {
        self.coordinator()
    }
    async fn wait_run_scope_open(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<(), ScopeWaitError> {
        self.repair.wait_open(deadline).await
    }
    fn run_scope_open_pending(&self) -> bool {
        self.repair.open_pending()
    }
    async fn wait_run_scope_parent(
        &self,
        scope_ref: &str,
        epoch: u64,
        deadline: tokio::time::Instant,
    ) -> Result<(), ScopeWaitError> {
        self.wait_reconnect_scope_publication(scope_ref, epoch, deadline)
            .await
    }
    fn run_scope_end_deferred(&self) -> bool {
        self.repair.open_pending()
    }
    fn next_generation(&self, now_ms: i64) -> u64 {
        self.next_generation(now_ms)
    }
    async fn apply_run_scope(
        &self,
        generation: u64,
        change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        self.apply_run_scope(generation, change).await
    }
    fn run_record(&self, row: &OwnedRunScope) -> Result<ScopeRecord, String> {
        let invoking = self
            .store
            .session_scope_for_ref(&row.invoking_ref)
            .map_err(|error| error.to_string())?;
        // The row of a sidekick's program names the head that asked, but the
        // program runs in the sidekick's session. Like a mason's program it works
        // on the head's behalf and never acts as the head.
        let worker_run = row.task_id.is_some()
            || invoking
                .as_ref()
                .is_some_and(|session| session.kind == SessionScopeKind::Worker);
        if worker_run && !self.worker_runs_supported {
            return Err("worker_runs_unsupported".into());
        }
        let mut record =
            run_scope_record_with_session(row, invoking.as_ref(), &self.core_module_id)?;
        let invoking_harness = invoking.as_ref().map(|session| session.harness);
        if worker_run {
            record.attributes.agent_id = None;
            let mut scope = invoking;
            // A run may be invoked through a sidekick scope. Walk through that
            // scope and the owning worker's scope to reach the head's attribution.
            for _ in 0..3 {
                let Some(current) = scope else { break };
                if current.kind == SessionScopeKind::Head {
                    record.attributes.on_behalf_of_agent = current.agent_id;
                    break;
                }
                scope = current
                    .parent
                    .as_ref()
                    .map(|parent| {
                        self.store
                            .session_scope_for_ref(&parent.scope_ref)
                            .map(|row| {
                                row.filter(|row| {
                                    row.removed_at.is_none()
                                        && row.scope_epoch == parent.scope_epoch
                                })
                            })
                    })
                    .transpose()
                    .map_err(|error| error.to_string())?
                    .flatten();
            }
            if record.attributes.on_behalf_of_agent.is_none() {
                return Err("worker_run_attribution_unknown".into());
            }
        }
        self.add_run_rich_ui_carrier(row, invoking_harness, &mut record.carriers);
        Ok(record)
    }
}

pub async fn clear_scope_owner_on_closed(
    owner: Arc<dyn RunScopeOwner>,
    closed: impl Future<Output = ()>,
) {
    closed.await;
    clear_current_scope_owner(&owner);
}

#[derive(Debug)]
pub enum RunScopeApplyError {
    NoOwner,
    Call(ScopeCallError),
}

/// Send through the current connection, even when retrying a stale generation or
/// ending a run that opened on a previous connection. The caller holds the
/// coordinator's publication lock, which serializes apply requests with sync snapshots.
/// A generation orders publications; a snapshot is the full set of live scopes.
///
/// Caller contract:
/// - Call [`AlfonsoCoreStore::restart_run_scopes`] before the first sync pass
///   after process startup, so abandoned rows do not publish. Do not repeat this
///   recovery when reconnecting within the same process, which has live runs.
/// - Allocate a fresh generation while holding the publication lock. After an
///   accepted open, mark the stored row Running before releasing that lock;
///   the next sync can then include the newly accepted run scope.
/// - For an end, move the row to Terminal before allocating its generation,
///   so every later sync snapshot excludes the scope being ended.
/// - Bound the apply reply wait to 5 s; an open's stale retry shares that deadline.
///   Never await [`wait_scope_held`] while holding the publication lock.
pub async fn apply_current_run_scope(
    generation: u64,
    change: RunScopeChange,
) -> Result<AcceptedApply, RunScopeApplyError> {
    current_scope_owner()
        .ok_or(RunScopeApplyError::NoOwner)?
        .apply_run_scope(generation, change)
        .await
        .map_err(RunScopeApplyError::Call)
}

#[cfg(any(test, feature = "test-support"))]
pub mod tests;
