//! Closed `agent.*` wire contracts and direct registry-authority operations.
//!
//! The registry enables residence contact only after identity authority has been
//! accepted. Requests are fully decoded before that state is checked, so malformed
//! requests cannot bypass validation merely because the deployment is not active.

#[cfg(test)]
use crate::residence::Delivery;
#[cfg(any(test, feature = "fault-seams"))]
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_store::agent_identity_replica::CutoverState;
use prefrontal_core_store::agent_registry::{
    validate_project_id, validate_workspace_id, AgentListFilter, AgentListPage, AgentRegistryError,
    AgentRegistryRead, AgentResidence, AgentRole, AgentRow, AgentTerminal, BeginDelivery,
    GithubIdentity, GoneReason, GoneTerminal, InvalidAgentLabelReason, InvalidAgentShapeReason,
    InvalidNameReason, InvalidResidenceReason, MachineBindingRow, NewResidenceFlip,
    ResidenceFlipRow, ResidenceHarness, ResidenceState, ResolveAgent, ResolveSessionAgent,
};
use prefrontal_core_store::{residence_session_for_display, residence_session_when_live};
// Historical fixture methods are inherent store methods. Name their module
// explicitly so the test-build reachability check can see the dependency.
#[cfg(any(test, feature = "fault-seams"))]
#[allow(unused_imports)]
use prefrontal_core_store::agent_claims as _;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

#[cfg(any(test, feature = "fault-seams"))]
use crate::flow_reconcile;
use crate::flow_reconcile::FlowReconciler;
use crate::machine_binding::MachineBindingRegistry;
use crate::projects_consumer::ProjectsConsumer;
use crate::residence::{
    MachineCoordinateResidenceDriver, ProductionRemoteResidenceTransport, QuarantineRecord,
    QuarantineSidecar, RemoteResidenceTransport, ResidenceDriver, ResidenceDriverRegistry,
    ResidenceError,
};

pub const OP_CREATE: &str = "agent.create";
pub const OP_RESOLVE: &str = "agent.resolve";
pub const OP_RESOLVE_NAME: &str = "agent.resolve_name";
pub const OP_LIST: &str = "agent.list";
mod agent_list;
mod read;
pub use read::{dispatch_identity_read, is_identity_read};
pub const OP_AVATAR_READ: &str = "agent.avatar_read";
pub const OP_PEER_ROSTER: &str = "agent.peer_roster";
pub const OP_FLIP_STATUS: &str = "agent.flip_status";
pub const OP_DELIVER: &str = "agent.deliver";
pub const OP_RENAME: &str = "agent.rename";
pub const OP_UPDATE_TAG: &str = "agent.update_tag";
pub const OP_SET_LABELS: &str = "agent.set_labels";
pub const OP_SET_AVATAR: &str = "agent.set_avatar";
pub const OP_SET_PERSONA: &str = "agent.set_persona";
pub const OP_SET_GITHUB_IDENTITY: &str = "agent.set_github_identity";
pub const OP_GITHUB_IDENTITY: &str = "agent.github_identity";
pub const OP_WAKE: &str = "agent.wake";
pub const OP_DISPOSE: &str = "agent.dispose";
pub const OP_MERGE: &str = "agent.merge";
pub const OP_MATERIALIZE: &str = "agent.materialize";
pub const OP_FLIP_RESIDENCE: &str = "agent.flip_residence";
pub const OP_REBIND_MACHINE: &str = "agent.rebind_machine";
pub const OP_IMPORT: &str = "agent.import";
pub const OP_ADOPT_CUTOVER: &str = "agent.adopt_cutover";

pub const OPERATIONS: [(&str, ManagementOperationKind); 22] = [
    (OP_CREATE, ManagementOperationKind::Mutate),
    (OP_RESOLVE, ManagementOperationKind::Query),
    (OP_RESOLVE_NAME, ManagementOperationKind::Query),
    (OP_LIST, ManagementOperationKind::Query),
    (OP_AVATAR_READ, ManagementOperationKind::Query),
    (OP_PEER_ROSTER, ManagementOperationKind::Query),
    (OP_FLIP_STATUS, ManagementOperationKind::Query),
    (OP_DELIVER, ManagementOperationKind::Mutate),
    (OP_RENAME, ManagementOperationKind::Mutate),
    (OP_UPDATE_TAG, ManagementOperationKind::Mutate),
    (OP_SET_LABELS, ManagementOperationKind::Mutate),
    (OP_SET_AVATAR, ManagementOperationKind::Mutate),
    (OP_SET_GITHUB_IDENTITY, ManagementOperationKind::Mutate),
    (OP_GITHUB_IDENTITY, ManagementOperationKind::Query),
    (OP_WAKE, ManagementOperationKind::Mutate),
    (OP_DISPOSE, ManagementOperationKind::Mutate),
    (OP_MERGE, ManagementOperationKind::Mutate),
    (OP_MATERIALIZE, ManagementOperationKind::Mutate),
    (OP_FLIP_RESIDENCE, ManagementOperationKind::Mutate),
    (OP_REBIND_MACHINE, ManagementOperationKind::Mutate),
    (OP_IMPORT, ManagementOperationKind::Mutate),
    (OP_ADOPT_CUTOVER, ManagementOperationKind::Mutate),
];

pub fn handles(method: &str) -> bool {
    OPERATIONS.iter().any(|(name, _)| *name == method)
}

pub fn operations() -> Vec<ManagementOperation> {
    OPERATIONS
        .iter()
        .map(|(name, kind)| ManagementOperation {
            name: (*name).to_owned(),
            kind: kind.clone(),
            // subc-protocol 0.12.x: optional operator-facing description; None until
            // somebody writes real ones: no description is better than a made-up one.
            description: None,
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryOpError {
    pub code: &'static str,
    pub message: String,
    /// For `name_ambiguous`: every agent the name matched, each as
    /// `workspace/name`, an address that picks that one agent.
    pub candidates: Vec<String>,
    pub detail: Option<Value>,
    /// Upstream codes are not restricted to the local registry's vocabulary.
    pub upstream_code: Option<String>,
}

impl RegistryOpError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            candidates: Vec::new(),
            detail: None,
            upstream_code: None,
        }
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new("invalid_request", message)
    }

    pub fn with_detail(mut self, detail: Value) -> Self {
        self.detail = Some(detail);
        self
    }

    pub fn upstream(body: subc_protocol::ErrorBody) -> Self {
        let mut error = Self::new("upstream_refusal", body.message);
        error.upstream_code = Some(body.code);
        error.detail = body.detail;
        error
    }

    pub fn storage(message: impl Into<String>) -> Self {
        let message = message.into();
        // Enqueue-side refusals never reach the recipient, so recurrence
        // detection must live HERE, not in anyone's inbox. Sender transcripts
        // cannot supply that signal. One line per refusal lets the log sweep
        // detect recurrence.
        eprintln!("[agent-registry] transient_storage_failure refused an op: {message}");
        Self::new("transient_storage_failure", message)
    }
}

/// Whether the session is the current one of a live head or workspace head
/// whose own board is primary. A hiree owns a board too, but it never counts.
/// This is not the person's authority: renaming, retiring, merging and
/// importing Fonsos stay with the person's apps.
pub(crate) fn is_primary_board_session(
    store: &AlfonsoCoreStore,
    caller_session: Option<&str>,
) -> bool {
    let Some(session) = caller_session else {
        return false;
    };
    let Ok(ResolveSessionAgent::Live(agent)) = store.resolve_live_agent_id_by_session_id(session)
    else {
        return false;
    };
    let Some((harness, current)) = store
        .get_agent_row(&agent)
        .ok()
        .flatten()
        .as_ref()
        .filter(|row| matches!(row.role, AgentRole::Head | AgentRole::WorkspaceHead))
        .and_then(residence_owner)
    else {
        return false;
    };
    current == session
        && store
            .board_caller_is_primary(&RoomIdentity::new(harness, current))
            .unwrap_or(false)
}

/// Rebinding changes durable machine trust and is therefore available only to
/// the primary board session, independent of registry activation state.
/// Other gates that need the primary session use
/// [`require_primary_operator_for`], so their refusals name their own
/// operation instead of machine rebinding.
pub fn require_primary_operator(
    store: &AlfonsoCoreStore,
    caller_session: Option<&str>,
) -> Result<(), RegistryOpError> {
    if is_primary_board_session(store, caller_session) {
        Ok(())
    } else {
        Err(RegistryOpError::new(
            "unauthorized",
            "machine rebinding requires primary-session evidence",
        ))
    }
}

/// The primary-session gate for `operation`, refused with a message that
/// names the operation and the caller. Used by identity writes that only the
/// primary operator may make.
pub fn require_primary_operator_for(
    store: &AlfonsoCoreStore,
    caller_session: Option<&str>,
    operation: &str,
) -> Result<(), RegistryOpError> {
    if is_primary_board_session(store, caller_session) {
        return Ok(());
    }
    let caller = match caller_session.filter(|session| !session.is_empty()) {
        Some(session) => format!("session '{session}'"),
        None => "no transport caller identity".to_owned(),
    };
    Err(RegistryOpError::new(
        "unauthorized",
        format!(
            "{operation} requires the primary operator session (a registered head whose board is primary); the caller is {caller}"
        ),
    ))
}

#[derive(Clone, Debug)]
pub enum RegistryCaller {
    Operator,
    ApprovedHire(ApprovedHire),
    ScopedAgent(String),
    Unauthenticated,
    /// In-process compatibility dispatch carries a residence identity, not a route.
    LocalResidence,
}

/// A runner's authority to act on a recorded hire decision. The identity relay
/// re-reads the approval before sending, so this value cannot reopen an ended action.
#[derive(Clone, Debug)]
pub struct ApprovedHire {
    ask_id: String,
}

impl ApprovedHire {
    pub fn from_recorded_approval(
        store: &AlfonsoCoreStore,
        ask_id: &str,
    ) -> Result<Option<Self>, prefrontal_core_store::CoreStoreError> {
        Ok(store.active_approved_hire(ask_id)?.map(|_| Self {
            ask_id: ask_id.into(),
        }))
    }

    pub(crate) fn ask_id(&self) -> &str {
        &self.ask_id
    }
}

pub fn require_agent_identity_binding_authority(
    store: &AlfonsoCoreStore,
    caller: &RegistryCaller,
    target_agent_id: &str,
    harness: Option<&str>,
    session: Option<&str>,
) -> Result<(), RegistryOpError> {
    let allowed = match caller {
        RegistryCaller::Operator => true,
        RegistryCaller::ScopedAgent(agent) => agent == target_agent_id,
        RegistryCaller::Unauthenticated | RegistryCaller::ApprovedHire(_) => false,
        RegistryCaller::LocalResidence => match (harness, session) {
            (Some(harness), Some(session)) => {
                store
                    .find_live_agent_id_by_residence_session(harness, session)
                    .map_err(registry_error)?
                    .as_deref()
                    == Some(target_agent_id)
            }
            _ => false,
        },
    };
    if allowed {
        Ok(())
    } else {
        Err(RegistryOpError::new(
            "identity_conflict",
            format!(
                "only the operator or agent {target_agent_id}'s own session can change its identity (labels, tag, avatar or GitHub identity); this caller is neither"
            ),
        ))
    }
}

/// Who an accepted `agent.create` was authorized as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateCallerAuthority {
    /// The residence names the caller's own harness and session.
    SelfRegistration,
    /// An authenticated operator route authorized the registration.
    Operator,
}

/// Transport gate for `agent.create`, run before the request is decoded.
///
/// A live residence confers session-keyed authority (browser relay head
/// checks, identity binding, contact delivery), so a caller may only register
/// a residence at its own session, unless the operator authorizes it. The
/// caller is read from `callerHarness`/`callerSession`, which the transport
/// layer has already stamped from the route; both fields are removed here so the closed create
/// decoder never sees them. Every call logs the resolved principal and the
/// outcome.
pub fn authorize_create_caller(
    caller: &RegistryCaller,
    params: &mut Value,
) -> Result<CreateCallerAuthority, RegistryOpError> {
    let (caller_harness, caller_session) = match params.as_object_mut() {
        Some(object) => (
            object
                .remove("callerHarness")
                .and_then(|value| value.as_str().map(str::to_owned))
                .filter(|value| !value.is_empty()),
            object
                .remove("callerSession")
                .and_then(|value| value.as_str().map(str::to_owned))
                .filter(|value| !value.is_empty()),
        ),
        None => (None, None),
    };
    let residence_harness = params
        .pointer("/residence/harness")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty());
    let residence_session = params
        .pointer("/residence/address_json/session")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty());

    let principal = match (caller_harness.as_deref(), caller_session.as_deref()) {
        (Some(harness), Some(session)) => format!("'{harness}/{session}'"),
        (None, Some(session)) => format!("session '{session}' with no harness"),
        _ => "no transport caller identity".to_owned(),
    };
    let residence = match (residence_harness, residence_session) {
        (Some(harness), Some(session)) => format!("'{harness}/{session}'"),
        (Some(harness), None) => format!("a '{harness}' address with no session"),
        _ => "no readable harness session".to_owned(),
    };

    let is_self = !matches!(
        caller,
        RegistryCaller::Unauthenticated | RegistryCaller::ApprovedHire(_)
    ) && caller_harness.is_some()
        && caller_harness.as_deref() == residence_harness
        && caller_session.is_some()
        && caller_session.as_deref() == residence_session;
    let outcome = if is_self {
        Ok(CreateCallerAuthority::SelfRegistration)
    } else if matches!(caller, RegistryCaller::Operator) {
        Ok(CreateCallerAuthority::Operator)
    } else {
        Err(RegistryOpError::new(
            "identity_conflict",
            format!(
                "{principal} can register only its own session, not {residence}; registering another session needs the operator"
            ),
        ))
    };
    match &outcome {
        Ok(authority) => eprintln!(
            "[agent-registry] {OP_CREATE} accepted: caller {principal}, residence {residence}, authority {authority:?}"
        ),
        Err(_) => eprintln!(
            "[agent-registry] {OP_CREATE} refused identity_conflict: caller {principal}, residence {residence}"
        ),
    }
    outcome
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceAuthorityOutcome {
    Resolved { workspace_id: String },
    Unresolved,
    Disabled,
    Unavailable,
}

pub trait WorkspaceAuthority {
    fn resolve_project(&self, project_id: &str) -> WorkspaceAuthorityOutcome;
}

/// Production keeps project-derived namespace authority disabled until the
/// directory cutover can resolve a project without consulting legacy config.
pub struct DisabledWorkspaceAuthority;

impl WorkspaceAuthority for DisabledWorkspaceAuthority {
    fn resolve_project(&self, _project_id: &str) -> WorkspaceAuthorityOutcome {
        WorkspaceAuthorityOutcome::Disabled
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorityAgreementState {
    #[cfg(any(test, feature = "fault-seams"))]
    LegacyOnly,
    #[cfg(any(test, feature = "fault-seams"))]
    Inconsistent,
    #[cfg(any(test, feature = "fault-seams"))]
    RegistryActive,
    ReplicaActive,
}

pub trait AuthorityAgreement {
    fn evaluate(&self) -> AuthorityAgreementState;
}

/// Historical fixtures refuse contact operations before local registry activation.
#[cfg(any(test, feature = "fault-seams"))]
pub struct LegacyAuthorityAgreement;

#[cfg(any(test, feature = "fault-seams"))]
impl AuthorityAgreement for LegacyAuthorityAgreement {
    fn evaluate(&self) -> AuthorityAgreementState {
        AuthorityAgreementState::LegacyOnly
    }
}

pub struct ReplicaAuthorityAgreement;

impl AuthorityAgreement for ReplicaAuthorityAgreement {
    fn evaluate(&self) -> AuthorityAgreementState {
        AuthorityAgreementState::ReplicaActive
    }
}

pub type RunnerSourceActivityProbe = dyn Fn(
        &str,
        &AgentResidence,
        Duration,
    ) -> Result<Option<crate::residence::ActiveRun>, ResidenceError>
    + Send
    + Sync;

pub trait ResidenceEnvironment: Send + Sync {
    fn validate_contact(&self, residence: &AgentResidence) -> Result<(), ResidenceError>;
    fn driver(&self, harness: ResidenceHarness) -> Arc<dyn ResidenceDriver>;
    fn local_runner_source_probe(
        &self,
        _source: &AgentResidence,
    ) -> Option<Arc<RunnerSourceActivityProbe>> {
        None
    }
    fn check_not_moving(&self, _agent_id: &str) -> Result<(), RegistryOpError> {
        Err(RegistryOpError::new(
            "agent_claim_unavailable",
            "Entorhinal session service is unavailable",
        ))
    }

    fn flip_probe_deadline(&self) -> Duration {
        Duration::from_secs(2)
    }
    fn publish_quarantine(
        &self,
        agent_id: &str,
        flip_id: &str,
        epoch: i64,
        bytes: &[u8],
    ) -> Result<QuarantineRecord, ResidenceError>;
}

#[derive(Clone)]
pub struct RegistryResidenceEnvironment {
    bindings: MachineBindingRegistry,
    driver: Arc<dyn ResidenceDriver>,
    quarantine: Arc<dyn QuarantineSidecar>,
    session_service: Option<Arc<dyn crate::entorhinal_sessions::SessionService>>,
    runner_source_probe: Option<Arc<RunnerSourceActivityProbe>>,
}

impl RegistryResidenceEnvironment {
    pub fn new(
        bindings: MachineBindingRegistry,
        drivers: Arc<dyn ResidenceDriverRegistry>,
        quarantine: Arc<dyn QuarantineSidecar>,
    ) -> Self {
        Self::with_remote_transport(
            bindings,
            drivers,
            Arc::new(ProductionRemoteResidenceTransport),
            quarantine,
        )
    }

    pub fn with_remote_transport(
        bindings: MachineBindingRegistry,
        drivers: Arc<dyn ResidenceDriverRegistry>,
        remote: Arc<dyn RemoteResidenceTransport>,
        quarantine: Arc<dyn QuarantineSidecar>,
    ) -> Self {
        let driver = Arc::new(MachineCoordinateResidenceDriver::new(
            bindings.clone(),
            drivers,
            remote,
        ));
        Self {
            bindings,
            driver,
            quarantine,
            session_service: None,
            runner_source_probe: None,
        }
    }

    pub fn with_session_service(
        mut self,
        service: Arc<dyn crate::entorhinal_sessions::SessionService>,
    ) -> Self {
        self.session_service = Some(service);
        self
    }

    pub fn with_runner_source_probe(mut self, probe: Arc<RunnerSourceActivityProbe>) -> Self {
        self.runner_source_probe = Some(probe);
        self
    }
}

impl ResidenceEnvironment for RegistryResidenceEnvironment {
    fn check_not_moving(&self, agent_id: &str) -> Result<(), RegistryOpError> {
        let service = self.session_service.as_ref().ok_or_else(|| {
            RegistryOpError::new(
                "agent_claim_unavailable",
                "Entorhinal session service is unavailable",
            )
        })?;
        // Registry drivers are synchronous, including callers outside Tokio. Give
        // the bounded Entorhinal read its own reactor rather than nesting runtimes.
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|e| {
                            RegistryOpError::new("agent_claim_unavailable", e.to_string())
                        })?;
                    // Move admission uses a throwaway runtime. A cached
                    // connection's reader tasks would die with that runtime,
                    // so this rare check bypasses the process-wide Entorhinal
                    // management connection cache.
                    runtime
                        .block_on(crate::entorhinal_route::without_reuse(
                            crate::entorhinal_sessions::check_not_moving(
                                service.as_ref(),
                                agent_id,
                            ),
                        ))
                        .map_err(|e| {
                            let code = match e.code.as_str() {
                                "agent_moving" => "agent_moving",
                                "agent_archived" => "agent_archived",
                                _ => "agent_claim_unavailable",
                            };
                            let mut error = RegistryOpError::new(code, e.message);
                            error.detail = e.detail;
                            error
                        })
                })
                .join()
                .unwrap_or_else(|_| {
                    Err(RegistryOpError::new(
                        "agent_claim_unavailable",
                        "Entorhinal claim read panicked",
                    ))
                })
        })
    }

    fn validate_contact(&self, residence: &AgentResidence) -> Result<(), ResidenceError> {
        self.bindings.validate_residence(residence).map(|_| ())
    }

    fn driver(&self, _harness: ResidenceHarness) -> Arc<dyn ResidenceDriver> {
        Arc::clone(&self.driver)
    }

    fn local_runner_source_probe(
        &self,
        source: &AgentResidence,
    ) -> Option<Arc<RunnerSourceActivityProbe>> {
        let probe = self.runner_source_probe.as_ref()?;
        (crate::residence::is_runner_written_head_harness(source.harness)
            && matches!(
                self.bindings.validate_residence(source),
                Ok(crate::machine_binding::ResidenceBinding::Local(_))
            ))
        .then(|| Arc::clone(probe))
    }

    fn publish_quarantine(
        &self,
        agent_id: &str,
        flip_id: &str,
        epoch: i64,
        bytes: &[u8],
    ) -> Result<QuarantineRecord, ResidenceError> {
        self.quarantine.publish(agent_id, flip_id, epoch, bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireRole {
    Assistant,
    WorkspaceHead,
    Head,
    Hiree,
}

impl From<WireRole> for AgentRole {
    fn from(role: WireRole) -> Self {
        match role {
            WireRole::Assistant => Self::Assistant,
            WireRole::WorkspaceHead => Self::WorkspaceHead,
            WireRole::Head => Self::Head,
            WireRole::Hiree => Self::Hiree,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireHarness {
    Opencode,
    Opencode2,
    #[serde(rename = "claude-code")]
    ClaudeCode,
    Broca,
    /// A Pi head's registry row; its address is the live plugin registration.
    Pi,
}

impl From<WireHarness> for ResidenceHarness {
    fn from(harness: WireHarness) -> Self {
        match harness {
            WireHarness::Opencode => Self::OpenCode,
            WireHarness::Opencode2 => Self::OpenCode2,
            WireHarness::ClaudeCode => Self::ClaudeCode,
            WireHarness::Broca => Self::Broca,
            WireHarness::Pi => Self::Pi,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResidenceInput {
    machine_id: String,
    harness: WireHarness,
    address_json: Map<String, Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateRequest<R = ResidenceInput> {
    supervisor_agent_id: Option<String>,
    #[serde(rename = "callerHarness")]
    #[allow(dead_code)]
    caller_harness: Option<String>,
    #[serde(rename = "callerSession")]
    #[allow(dead_code)]
    caller_session: Option<String>,
    role: WireRole,
    name: String,
    tag: String,
    persona_ref: Option<String>,
    project_id: Option<String>,
    workspace_id: Option<String>,
    residence: R,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolveRequest {
    agent_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveNameRequest {
    pub name: String,
    #[serde(default)]
    pub workspace_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListRequest {
    role: Option<WireRole>,
    project_id: Option<String>,
    workspace_id: Option<String>,
    #[serde(default)]
    include_gone: bool,
    #[serde(default)]
    activated_only: bool,
    cursor: Option<String>,
    limit: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PeerRosterRequest {
    workspace_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RenameRequest {
    #[serde(rename = "callerHarness")]
    #[allow(dead_code)]
    caller_harness: Option<String>,
    #[serde(rename = "callerSession")]
    #[allow(dead_code)]
    caller_session: Option<String>,
    agent_id: String,
    name: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateTagRequest {
    #[serde(rename = "callerHarness")]
    #[allow(dead_code)]
    caller_harness: Option<String>,
    #[serde(rename = "callerSession")]
    #[allow(dead_code)]
    caller_session: Option<String>,
    agent_id: String,
    tag: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetLabelsRequest {
    agent: Option<String>,
    agent_id: Option<String>,
    labels: Vec<String>,
    // The decoder still accepts and type-checks caller metadata; relay authority comes from the authenticated route.
    #[serde(rename = "callerHarness")]
    _caller_harness: Option<String>,
    #[serde(rename = "callerSession")]
    _caller_session: Option<String>,
}

impl SetLabelsRequest {
    fn target_agent_id(&self) -> Result<&str, RegistryOpError> {
        match (self.agent.as_deref(), self.agent_id.as_deref()) {
            (Some(agent), None) | (None, Some(agent)) if !agent.is_empty() => Ok(agent),
            _ => Err(RegistryOpError::invalid(
                "agent.set_labels requires exactly one non-empty agent or agent_id",
            )),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetAvatarRequest {
    #[serde(rename = "agentId")]
    agent_id: String,
    genome: String,
    #[serde(rename = "type")]
    avatar_type: Option<String>,
    version: Option<i64>,
    /// Backfill mode applies only to an empty row; false is the explicit re-roll path.
    #[serde(rename = "seedOnly", default)]
    seed_only: bool,
    // The decoder still accepts and type-checks caller metadata; relay authority comes from the authenticated route.
    #[serde(rename = "callerHarness")]
    _caller_harness: Option<String>,
    #[serde(rename = "callerSession")]
    _caller_session: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AvatarReadRequest {
    agent_ids: Vec<String>,
    // The phone's federated client merges ambient metadata onto every call.
    // This read-only operation accepts it without treating it as caller authority.
    #[serde(default)]
    #[allow(dead_code)]
    harness: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    session_id: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    session: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    caller_directory: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    caller_session: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct AvatarReadRow {
    agent_id: String,
    genome: String,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    avatar_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetGithubIdentityRequest {
    agent_id: String,
    github_identity: Value,
    // The decoder still accepts and type-checks caller metadata; relay authority comes from the authenticated route.
    #[serde(rename = "callerHarness")]
    _caller_harness: Option<String>,
    #[serde(rename = "callerSession")]
    _caller_session: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GithubIdentityRequest {
    agent_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RebindMachineRequest {
    machine_id: String,
    new_peer_static: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DisposeRequest {
    #[serde(rename = "callerHarness")]
    #[allow(dead_code)]
    caller_harness: Option<String>,
    #[serde(rename = "callerSession")]
    #[allow(dead_code)]
    caller_session: Option<String>,
    agent_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MergeRequest {
    #[serde(rename = "callerHarness")]
    #[allow(dead_code)]
    caller_harness: Option<String>,
    #[serde(rename = "callerSession")]
    #[allow(dead_code)]
    caller_session: Option<String>,
    agent_id: String,
    into_agent_id: String,
}

pub fn head_reader_transition_target(method: &str, params: &Value) -> Option<String> {
    match method {
        OP_DISPOSE => serde_json::from_value::<DisposeRequest>(params.clone())
            .ok()
            .map(|r| r.agent_id),
        OP_MERGE => serde_json::from_value::<MergeRequest>(params.clone())
            .ok()
            .filter(|r| r.agent_id != r.into_agent_id)
            .map(|r| r.agent_id),
        OP_FLIP_RESIDENCE => serde_json::from_value::<FlipResidenceRequest>(params.clone())
            .ok()
            .map(|r| r.agent_id),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Urgency {
    Low,
    Normal,
    High,
}

impl Urgency {
    fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Normal => "normal",
            Self::High => "high",
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DeliverRequest {
    agent_id: String,
    delivery_id: String,
    body: Map<String, Value>,
    urgency: Urgency,
    expected_residence_epoch: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WakeRequest {
    agent_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MaterializeRequest {
    agent_id: String,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FlipMode {
    Graceful,
    Forced,
}

impl FlipMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Graceful => "graceful",
            Self::Forced => "forced",
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FlipResidenceRequest {
    agent_id: String,
    expected_residence_epoch: i64,
    destination: ResidenceInput,
    mode: FlipMode,
    flip_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FlipStatusRequest {
    agent_id: String,
    flip_id: String,
}

fn decode<T: DeserializeOwned>(
    params: Value,
    operation: &str,
    optional_nonnull_paths: &[&str],
) -> Result<T, RegistryOpError> {
    for pointer in optional_nonnull_paths {
        if params.pointer(pointer).is_some_and(Value::is_null) {
            return Err(RegistryOpError::invalid(format!(
                "{operation} field {pointer} cannot be null"
            )));
        }
    }
    serde_json::from_value(params)
        .map_err(|error| RegistryOpError::invalid(format!("{operation} params: {error}")))
}

const MAX_AVATAR_GENOME_HEX_CHARS: usize = 32_768;

/// Bound what Prefrontal can store without duplicating Entorhinal's type and layout rules.
pub(crate) fn validate_avatar_shape(
    avatar_type: &str,
    genome: &str,
) -> Result<(), RegistryOpError> {
    if avatar_type.is_empty()
        || genome.is_empty()
        || genome.len() > MAX_AVATAR_GENOME_HEX_CHARS
        || !genome.len().is_multiple_of(2)
        || !genome
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(RegistryOpError::invalid(
            "An avatar needs a type and a genome written as lowercase hex characters, an even number of them and at most 32,768.",
        ));
    }
    Ok(())
}

fn decode_github_identity(value: Value) -> Result<Option<GithubIdentity>, RegistryOpError> {
    if value.is_null() {
        return Ok(None);
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(|error| RegistryOpError::invalid(format!("invalid github_identity: {error}")))
}

fn canonical_residence(input: ResidenceInput) -> Result<AgentResidence, RegistryOpError> {
    canonical_create_residence(input, false)
}

fn canonical_create_residence(
    input: ResidenceInput,
    allow_root_only: bool,
) -> Result<AgentResidence, RegistryOpError> {
    let harness: ResidenceHarness = input.harness.into();
    if !allow_root_only
        && matches!(
            harness,
            ResidenceHarness::OpenCode2
                | ResidenceHarness::ClaudeCode
                | ResidenceHarness::Broca
                | ResidenceHarness::Pi
        )
        && input.address_json.len() == 1
        && input.address_json.contains_key("project_root")
    {
        return Err(RegistryOpError::invalid(
            "a public runner residence requires a session address",
        ));
    }
    let address_json = prefrontal_core::rfc8785::canonical_json(&Value::Object(input.address_json))
        .map_err(|error| RegistryOpError::invalid(format!("canonicalize residence: {error}")))?;
    prefrontal_core_store::agent_registry::validate_residence_address(harness, &address_json)
        .map_err(registry_error)?;
    Ok(AgentResidence {
        machine_id: input.machine_id,
        harness,
        address_json,
        epoch: 0,
        state: ResidenceState::Live,
    })
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn role_name(role: AgentRole) -> &'static str {
    match role {
        AgentRole::Assistant => "assistant",
        AgentRole::WorkspaceHead => "workspace_head",
        AgentRole::Head => "head",
        AgentRole::Hiree => "hiree",
    }
}

fn harness_name(harness: ResidenceHarness) -> &'static str {
    harness.as_str()
}

fn residence_state_name(state: ResidenceState) -> &'static str {
    match state {
        ResidenceState::Live => "live",
        ResidenceState::Migrating => "migrating",
        ResidenceState::ForcedFlipPending => "forced_flip_pending",
    }
}

fn parse_stored_object(raw: &str, field: &str) -> Result<Value, RegistryOpError> {
    let value: Value = serde_json::from_str(raw)
        .map_err(|error| RegistryOpError::storage(format!("stored {field} is invalid: {error}")))?;
    if !value.is_object() {
        return Err(RegistryOpError::storage(format!(
            "stored {field} is not an object"
        )));
    }
    Ok(value)
}

fn reachability(
    row: &AgentRow,
    get_binding: impl FnOnce(&str) -> Result<Option<MachineBindingRow>, AgentRegistryError>,
) -> Result<Value, RegistryOpError> {
    let Some(residence) = &row.residence else {
        return Ok(json!({ "state": "unknown" }));
    };
    let binding = get_binding(&residence.machine_id).map_err(registry_error)?;
    let reachability = match binding
        .as_ref()
        .map(|row| (row.binding_kind.as_str(), row.pairing_state.as_str()))
    {
        None | Some(("remote", "never_paired")) => {
            json!({ "state": "unreachable", "reason": "never_paired" })
        }
        Some(("remote", "revoked")) => {
            json!({ "state": "unreachable", "reason": "revoked" })
        }
        // Query operations do not probe a residence. Until production has a live
        // remote carriage, a paired remote binding remains explicitly unavailable.
        // Local bindings stay unknown for the same reason: nothing here dials
        // the residence, so even the local machine reports no reachability.
        Some(("remote", "paired" | "remote_not_activated")) => {
            json!({ "state": "unreachable", "reason": "remote_not_activated" })
        }
        Some(_) => json!({ "state": "unknown" }),
    };
    Ok(reachability)
}

pub fn encode_agent_digest(row: &AgentRow) -> Result<Value, RegistryOpError> {
    encode_agent_digest_with_reachability(row, json!({ "state": "unknown" }))
}

pub fn encode_agent_digest_for_store(
    store: &AlfonsoCoreStore,
    row: &AgentRow,
) -> Result<Value, RegistryOpError> {
    encode_agent_digest_with_reachability(
        row,
        reachability(row, |id| store.get_machine_binding(id))?,
    )
}

fn encode_agent_digest_with_reachability(
    row: &AgentRow,
    reachability: Value,
) -> Result<Value, RegistryOpError> {
    let mut digest = Map::new();
    digest.insert("agent_id".to_owned(), json!(row.agent_id));
    digest.insert("name".to_owned(), json!(row.name));
    digest.insert("name_version".to_owned(), json!(row.name_version));
    digest.insert("tag".to_owned(), json!(row.tag));
    digest.insert("labels".to_owned(), json!(row.labels));
    digest.insert("role".to_owned(), json!(role_name(row.role)));
    if let Some(project_id) = &row.project_id {
        digest.insert("project_id".to_owned(), json!(project_id));
    }
    if let Some(workspace_id) = &row.workspace_id {
        digest.insert("workspace_id".to_owned(), json!(workspace_id));
    }
    if let Some(persona_ref) = &row.persona_ref {
        digest.insert("persona_ref".to_owned(), json!(persona_ref));
    }
    if let Some(residence) = &row.residence {
        digest.insert(
            "residence".to_owned(),
            json!({
                "machine_id": residence.machine_id,
                "harness": harness_name(residence.harness),
                "address_json": parse_stored_object(&residence.address_json, "residence address")?,
                "residence_epoch": residence.epoch,
                "residence_state": residence_state_name(residence.state),
            }),
        );
    }
    digest.insert("reachability".to_owned(), reachability);
    digest.insert("created_at".to_owned(), json!(row.created_at_ms));
    Ok(Value::Object(digest))
}

pub fn encode_gone(gone: &GoneTerminal) -> Value {
    match &gone.reason {
        GoneReason::Deleted => json!({ "reason": "deleted", "at": gone.at }),
        GoneReason::Merged { into_agent_id } => json!({
            "reason": "merged",
            "at": gone.at,
            "into_agent_id": into_agent_id,
        }),
    }
}

fn terminal_gone(terminal: &AgentTerminal) -> GoneTerminal {
    match terminal {
        AgentTerminal::Deleted { at } => GoneTerminal {
            reason: GoneReason::Deleted,
            at: *at,
        },
        AgentTerminal::Merged { at, into_agent_id } => GoneTerminal {
            reason: GoneReason::Merged {
                into_agent_id: into_agent_id.clone(),
            },
            at: *at,
        },
    }
}

pub fn registry_error(error: AgentRegistryError) -> RegistryOpError {
    match error {
        AgentRegistryError::InvalidName { reason } => {
            let reason = match reason {
                InvalidNameReason::InvalidUtf8 => "invalid UTF-8".to_owned(),
                InvalidNameReason::Empty => "empty".to_owned(),
                InvalidNameReason::TooLong => "too long".to_owned(),
                InvalidNameReason::DisallowedCharacter { codepoint } => {
                    format!("contains disallowed character U+{codepoint:04X}")
                }
            };
            RegistryOpError::new("invalid_name", format!("agent name is {reason}"))
        }
        AgentRegistryError::NameConflict { .. } => {
            RegistryOpError::new("name_conflict", "agent name is already claimed")
        }
        error @ AgentRegistryError::ProjectTaken { .. } => {
            RegistryOpError::new("agent_project_taken", error.to_string())
        }
        AgentRegistryError::InvalidTag => RegistryOpError::new("invalid_tag", "invalid agent tag"),
        AgentRegistryError::InvalidLabels { reason } => {
            let detail = match reason {
                InvalidAgentLabelReason::TooMany => "at most 16 labels are allowed",
                InvalidAgentLabelReason::Empty => "labels must be non-empty after trimming",
                InvalidAgentLabelReason::TooLong => "labels must contain at most 32 characters",
                InvalidAgentLabelReason::Duplicate => "labels must be unique ignoring case",
            };
            RegistryOpError::new("invalid_labels", detail)
        }
        AgentRegistryError::InvalidProjectId => {
            RegistryOpError::new("invalid_role_shape", "invalid project_id")
        }
        AgentRegistryError::InvalidWorkspaceId => {
            RegistryOpError::new("invalid_role_shape", "invalid workspace_id")
        }
        AgentRegistryError::InvalidPersonaRef => {
            RegistryOpError::new("invalid_request", "invalid persona_ref")
        }
        AgentRegistryError::InvalidGithubIdentity { field } => RegistryOpError::new(
            "invalid_github_identity",
            format!("invalid GitHub identity field: {field}"),
        ),
        AgentRegistryError::InvalidResidence { reason } => {
            let detail = match reason {
                InvalidResidenceReason::Partial => "partial residence",
                InvalidResidenceReason::MissingForLiveAgent => "missing live residence",
                InvalidResidenceReason::InvalidAddressJson => "invalid address_json",
                InvalidResidenceReason::NonCanonicalAddressJson => "non-canonical address_json",
                InvalidResidenceReason::InvalidAddressIdentifier => "invalid address identifier",
                InvalidResidenceReason::AddressTooLong => "address_json too long",
                InvalidResidenceReason::NegativeEpoch => "negative residence epoch",
            };
            RegistryOpError::new("invalid_residence", detail)
        }
        AgentRegistryError::InvalidAgentShape { reason } => {
            let code = if reason == InvalidAgentShapeReason::InvalidRoleScope {
                "invalid_role_shape"
            } else {
                "invalid_request"
            };
            RegistryOpError::new(code, format!("invalid agent shape: {reason:?}"))
        }
        AgentRegistryError::UnknownAgent { agent_id } => {
            RegistryOpError::new("unknown_agent", format!("unknown agent {agent_id}"))
        }
        AgentRegistryError::UnknownMachine { machine_id } => {
            RegistryOpError::new("unknown_machine", format!("unknown machine {machine_id}"))
        }
        AgentRegistryError::Gone { .. } => RegistryOpError::new("gone", "agent is gone"),
        AgentRegistryError::MergeTargetNotLive { agent_id } => RegistryOpError::new(
            "merge_target_not_live",
            format!("merge target {agent_id} is not live"),
        ),
        AgentRegistryError::IdempotencyConflict => RegistryOpError::new(
            "idempotency_conflict",
            "idempotency key conflicts with recorded input",
        ),
        AgentRegistryError::ResidenceBusy => {
            RegistryOpError::new("residence_busy", "agent has a nonterminal residence flip")
        }
        AgentRegistryError::ResidenceChanged => {
            RegistryOpError::new("residence_changed", "agent residence changed")
        }
        AgentRegistryError::ResidenceMismatch => RegistryOpError::new(
            "residence_mismatch",
            "agent residence does not match expected home",
        ),
        AgentRegistryError::RegistryDeliveryRefusal { code } => RegistryOpError::new(
            "peer_delivery_refused",
            format!("registry peer delivery refused: {code}"),
        ),
        error @ (AgentRegistryError::RoleCannotMove { .. }
        | AgentRegistryError::MoveHoldMissing
        | AgentRegistryError::LocalMachineIdUnavailable
        | AgentRegistryError::InvalidLocalMachineId { .. }) => {
            RegistryOpError::new(error.code(), error.to_string())
        }
        AgentRegistryError::Storage(message) => RegistryOpError::storage(message),
    }
}

#[cfg(any(test, feature = "fault-seams"))]
fn resolve_workspace(
    authority: &dyn WorkspaceAuthority,
    project_id: &str,
) -> Result<String, RegistryOpError> {
    match authority.resolve_project(project_id) {
        WorkspaceAuthorityOutcome::Resolved { workspace_id } if !workspace_id.is_empty() => {
            Ok(workspace_id)
        }
        WorkspaceAuthorityOutcome::Resolved { .. } | WorkspaceAuthorityOutcome::Unresolved => Err(
            RegistryOpError::new("unresolved_workspace", "project has no resolved workspace"),
        ),
        WorkspaceAuthorityOutcome::Disabled | WorkspaceAuthorityOutcome::Unavailable => Err(
            RegistryOpError::new("activation_gap", "workspace_authority is not available"),
        ),
    }
}

fn normalized_workspace_id(workspace_id: &str) -> Result<String, RegistryOpError> {
    prefrontal_core_store::agent_registry::normalize_agent_name(workspace_id)
        .map(|name| name.normalized_name)
        .map_err(registry_error)
}

/// The workspace whose namespace an agent's name lives in, for `workspace/NAME`
/// addressing. Entorhinal stores no workspace on heads and hirees: their
/// workspace, and the key of their active name claim, is their project's
/// placement. So a project-bound agent takes its project's placement, and only
/// falls back to the stored value while its project is unplaced (stores imported
/// before Entorhinal cleared the field still carry one). A workspace head keeps
/// the workspace it stores. The peer roster labels peers by the same rule, so a
/// label it shows resolves here.
fn row_name_workspace(
    store: &AgentRegistryRead<'_>,
    row: &AgentRow,
) -> Result<Option<String>, RegistryOpError> {
    let placed = store
        .agent_placement_workspace(row)
        .map_err(|error| RegistryOpError::storage(error.to_string()))?;
    Ok(placed.or_else(|| row.workspace_id.clone()))
}

fn row_workspace_matches(
    row_workspace: Option<&str>,
    workspace_id: &str,
) -> Result<bool, RegistryOpError> {
    let Some(row_workspace) = row_workspace else {
        return Ok(workspace_id == "global");
    };
    normalized_workspace_id(row_workspace).map(|actual| actual == workspace_id)
}

fn name_resolution_refusal(code: &str, details: Value) -> Value {
    json!({ "refused": { "code": code, "details": details } })
}

fn resolve_name_unpaired(
    store: &AlfonsoCoreStore,
    request: &ResolveNameRequest,
) -> Result<Value, RegistryOpError> {
    store
        .with_agent_registry_read(|read| resolve_name(read, request, false))
        .map_err(|error| RegistryOpError::storage(error.to_string()))?
}

fn resolve_name(
    store: &AgentRegistryRead<'_>,
    request: &ResolveNameRequest,
    paired: bool,
) -> Result<Value, RegistryOpError> {
    let (workspace_from_name, raw_name) = match request.name.split_once('/') {
        Some((workspace, name)) => (Some(workspace), name),
        None => (None, request.name.as_str()),
    };
    let normalized_name = prefrontal_core_store::agent_registry::normalize_agent_name(raw_name)
        .map_err(registry_error)?
        .normalized_name;
    let scope = workspace_from_name
        .map(normalized_workspace_id)
        .transpose()?
        .or(request
            .workspace_id
            .as_deref()
            .map(normalized_workspace_id)
            .transpose()?);
    let mut matches = Vec::new();
    for row in collect_live_agents(|filter| store.list_agents(filter), None, None)? {
        let row_name = prefrontal_core_store::agent_registry::normalize_agent_name(&row.name)
            .map_err(registry_error)?;
        if row_name.normalized_name == normalized_name {
            let workspace = row_name_workspace(store, &row)?;
            matches.push((row, workspace));
        }
    }

    let resolved = if let Some(scope) = scope.as_deref() {
        let mut local = Vec::new();
        let mut foreign = Vec::new();
        for (row, workspace) in matches {
            if row_workspace_matches(workspace.as_deref(), scope)? {
                local.push((row, workspace));
            } else {
                foreign.push((row, workspace));
            }
        }
        if local.len() == 1 {
            local.pop()
        } else if workspace_from_name.is_some() {
            None
        } else {
            match foreign.len() {
                0 => None,
                1 => foreign.into_iter().next(),
                _ => {
                    let candidates = foreign
                        .iter()
                        .map(|(row, workspace)| {
                            format!("{}/{}", workspace.as_deref().unwrap_or("global"), row.name)
                        })
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect::<Vec<_>>();
                    return Ok(name_resolution_refusal(
                        "name_ambiguous",
                        json!({ "candidates": candidates }),
                    ));
                }
            }
        }
    } else {
        match matches.len() {
            0 => None,
            1 => matches.into_iter().next(),
            _ => {
                let candidates = matches
                    .iter()
                    .map(|(row, workspace)| {
                        format!("{}/{}", workspace.as_deref().unwrap_or("global"), row.name)
                    })
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>();
                return Ok(name_resolution_refusal(
                    "name_ambiguous",
                    json!({ "candidates": candidates }),
                ));
            }
        }
    };

    match resolved.map(|(row, _)| row) {
        Some(row) => Ok(json!({
            "agent_id": row.agent_id,
            "digest": read::encode_digest(store, &row, paired)?,
        })),
        None => Ok(name_resolution_refusal(
            "name_unknown",
            json!({ "name": request.name, "workspace": scope }),
        )),
    }
}

fn canonical_hash(value: &Value) -> Result<(String, Vec<u8>), RegistryOpError> {
    let canonical = prefrontal_core::rfc8785::canonical_json(value)
        .map_err(|error| RegistryOpError::invalid(format!("canonicalize request: {error}")))?;
    let hash = crate::digest_hex::sha256_hex(canonical.as_bytes());
    Ok((hash, canonical.into_bytes()))
}

fn delivery_hash(request: &DeliverRequest) -> Result<(String, Vec<u8>), RegistryOpError> {
    let mut value = Map::new();
    value.insert("agent_id".to_owned(), json!(request.agent_id));
    value.insert("delivery_id".to_owned(), json!(request.delivery_id));
    value.insert("body".to_owned(), Value::Object(request.body.clone()));
    value.insert("urgency".to_owned(), json!(request.urgency.as_str()));
    if let Some(epoch) = request.expected_residence_epoch {
        value.insert("expected_residence_epoch".to_owned(), json!(epoch));
    }
    let (hash, _) = canonical_hash(&Value::Object(value))?;
    let canonical_body = prefrontal_core::rfc8785::canonical_json(&Value::Object(
        request.body.clone(),
    ))
    .map_err(|error| RegistryOpError::invalid(format!("canonicalize delivery body: {error}")))?;
    Ok((hash, canonical_body.into_bytes()))
}

fn flip_hash(
    request: &FlipResidenceRequest,
    destination: &AgentResidence,
    expected_home: Option<(&str, ResidenceHarness)>,
) -> Result<String, RegistryOpError> {
    let destination_address =
        parse_stored_object(&destination.address_json, "destination address")?;
    let expected_home = expected_home.map(|(machine_id, harness)| {
        json!({
            "machine_id": machine_id,
            "harness": harness_name(harness),
        })
    });
    let value = json!({
        "agent_id": request.agent_id,
        "flip_id": request.flip_id,
        "expected_residence_epoch": request.expected_residence_epoch,
        "expected_home": expected_home,
        "destination": {
            "machine_id": destination.machine_id,
            "harness": harness_name(destination.harness),
            "address_json": destination_address,
        },
        "mode": request.mode.as_str(),
    });
    canonical_hash(&value).map(|(hash, _)| hash)
}

fn residence_error(error: ResidenceError) -> RegistryOpError {
    if let Some(active_run) = error.active_run {
        RegistryOpError::new(
            error.code,
            format!(
                "{}: active_run kind={} since_ms={}",
                error.reason, active_run.kind, active_run.since_ms
            ),
        )
    } else {
        RegistryOpError::new(error.code, error.reason)
    }
}

fn contact_gate(
    store: &AlfonsoCoreStore,
    authority: &dyn AuthorityAgreement,
) -> Result<(), RegistryOpError> {
    if let Some(state) = store
        .agent_identity_cutover_state()
        .map_err(|e| RegistryOpError::storage(e.to_string()))?
    {
        if state != prefrontal_core_store::agent_identity_replica::CutoverState::Active {
            return Err(RegistryOpError::new(
                "registry_not_activated",
                format!(
                    "agent registry replica not active: {}",
                    serde_json::to_value(state)
                        .unwrap()
                        .as_str()
                        .unwrap_or("unknown")
                ),
            ));
        }
    }
    match authority.evaluate() {
        #[cfg(any(test, feature = "fault-seams"))]
        AuthorityAgreementState::LegacyOnly => Err(RegistryOpError::new(
            "registry_not_activated",
            "agent registry identity is not activated",
        )),
        #[cfg(any(test, feature = "fault-seams"))]
        AuthorityAgreementState::Inconsistent => Err(RegistryOpError::new(
            "identity_authority_inconsistent",
            "legacy and registry identity authorities disagree",
        )),
        AuthorityAgreementState::ReplicaActive => require_registry_activation(store),
        #[cfg(any(test, feature = "fault-seams"))]
        AuthorityAgreementState::RegistryActive => {
            if !store
                .agent_registry_activation_marker_exists()
                .map_err(registry_error)?
            {
                return Err(RegistryOpError::new(
                    "identity_authority_inconsistent",
                    "registry authority is active without its durable marker",
                ));
            }
            Ok(())
        }
    }
}

fn collect_live_agents(
    list_agents: impl Fn(&AgentListFilter) -> Result<AgentListPage, AgentRegistryError>,
    role: Option<AgentRole>,
    workspace_id: Option<String>,
) -> Result<Vec<AgentRow>, RegistryOpError> {
    let mut cursor = None;
    let mut rows = Vec::new();
    loop {
        let page = list_agents(&AgentListFilter {
            role,
            project_id: None,
            workspace_id: workspace_id.clone(),
            include_gone: false,
            after_agent_id: cursor,
            limit: 200,
        })
        .map_err(registry_error)?;
        rows.extend(page.rows);
        let Some(next_cursor) = page.next_cursor else {
            break;
        };
        cursor = Some(next_cursor);
    }
    Ok(rows)
}

fn encode_peer(store: &AgentRegistryRead<'_>, row: &AgentRow) -> Result<Value, RegistryOpError> {
    let mut peer = Map::new();
    peer.insert("agent_id".to_owned(), json!(row.agent_id));
    peer.insert("name".to_owned(), json!(row.name));
    peer.insert("tag".to_owned(), json!(row.tag));
    peer.insert("role".to_owned(), json!(role_name(row.role)));
    if let Some(project_id) = &row.project_id {
        peer.insert("project_id".to_owned(), json!(project_id));
    }
    if let Some(github_identity) = &row.github_identity {
        peer.insert("github_identity".to_owned(), json!(github_identity));
    }
    peer.insert(
        "reachability".to_owned(),
        reachability(row, |id| store.get_machine_binding(id))?,
    );
    Ok(Value::Object(peer))
}

fn require_registry_activation(store: &AlfonsoCoreStore) -> Result<(), RegistryOpError> {
    if store
        .agent_registry_activation_marker_exists()
        .map_err(registry_error)?
    {
        Ok(())
    } else {
        let state = store
            .agent_identity_cutover_state()
            .map_err(|e| RegistryOpError::storage(e.to_string()))?;
        Err(registry_inactive(state))
    }
}

fn registry_inactive(state: Option<CutoverState>) -> RegistryOpError {
    let message = state
        .map(|state| {
            format!(
                "agent registry replica not active: {}",
                serde_json::to_value(state)
                    .unwrap()
                    .as_str()
                    .unwrap_or("unknown")
            )
        })
        .unwrap_or_else(|| "agent registry identity is not activated".into());
    RegistryOpError::new("registry_not_activated", message)
}

/// Registry rows eligible for a workspace peer list, plus the unambiguous project
/// root that describes each registered project. A project with multiple roots has
/// no single honest `directory` value, so it is intentionally omitted.
#[derive(Debug, Default)]
pub struct WorkspacePeerRoster {
    pub agents: Vec<AgentRow>,
    pub project_directories: BTreeMap<String, String>,
    /// The workspace each listed agent belongs to, when the projects registry
    /// or the agent row names one.
    pub agent_workspaces: BTreeMap<String, String>,
    /// The caller's own workspace; rows outside it show their workspace.
    pub caller_workspace_id: Option<String>,
    /// Busy/idle readings the serving layer copied from core's in-memory
    /// activity map, keyed by residence session: `(state, observed_at_ms)`.
    /// A session with no entry has no reading since core last started, and
    /// its peer row then shows no activity rather than a guess.
    pub session_activity: BTreeMap<String, (&'static str, i64)>,
}

impl WorkspacePeerRoster {
    /// Copy the current busy/idle reading of each listed agent's residence
    /// session from `reading`, which must answer from memory without calling a
    /// host: the peer list stays a local read.
    pub fn record_session_activity(
        &mut self,
        reading: impl Fn(&str) -> Option<(&'static str, i64)>,
    ) {
        for agent in &self.agents {
            let Some((_, session)) = residence_owner(agent) else {
                continue;
            };
            if let Some(observed) = reading(&session) {
                self.session_activity.insert(session, observed);
            }
        }
    }
}

/// The harness and session a registry agent currently resides in, when its
/// residence address names a session. Board rooms, busy/idle readings and
/// dark-wake snoozes are all keyed by this session.
///
/// Display semantics: liveness is not checked, so authority and delivery
/// callers must use the Live-required extractor instead (see
/// [`residence_identity`]). A blank session is never a session.
pub fn residence_owner(agent: &AgentRow) -> Option<(&'static str, String)> {
    let residence = agent.residence.as_ref()?;
    let session = residence_session_for_display(residence)?;
    Some((harness_name(residence.harness), session))
}

/// The harness and session of a Live residence, for delivery and authority:
/// program routes, run-scope parents, and contact paths. A residence that is
/// not Live (or names a blank session) reads as absent here; display readers
/// that must show non-live rows use [`residence_owner`].
pub fn live_residence_owner(agent: &AgentRow) -> Option<(&'static str, String)> {
    let residence = agent.residence.as_ref()?;
    let session = residence_session_when_live(residence)?;
    Some((harness_name(residence.harness), session))
}

/// Which registry agents `peer.list_peers` returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerListScope {
    /// The caller's workspace: its workspace head and the heads of its
    /// projects (the default, and the list's behaviour before scopes existed).
    Workspace,
    /// Live registry agents that are not in the caller's workspace.
    Outside,
    /// Every live registry agent.
    All,
}

impl PeerListScope {
    /// Read the optional `scope` parameter. An unknown value is refused by
    /// name rather than read as the default, so a typo never silently narrows
    /// the list to the caller's workspace.
    pub fn parse(params: &Value) -> Result<Self, RegistryOpError> {
        match params.get("scope") {
            None | Some(Value::Null) => Ok(Self::Workspace),
            Some(Value::String(value)) => match value.trim() {
                "" | "workspace" => Ok(Self::Workspace),
                "outside" => Ok(Self::Outside),
                "all" => Ok(Self::All),
                other => Err(RegistryOpError::invalid(format!(
                    "peer_list scope '{other}' is unknown; use workspace, outside, or all"
                ))),
            },
            Some(other) => Err(RegistryOpError::invalid(format!(
                "peer_list scope must be a string (workspace, outside, or all), got {other}"
            ))),
        }
    }
}

fn unavailable_workspace_membership(cause: impl std::fmt::Debug) -> RegistryOpError {
    RegistryOpError::new(
        "workspace_membership_unavailable",
        format!("workspace membership is unavailable: {cause:?}"),
    )
}

/// Apply the shared workspace-roster role filter used by both
/// `agent.peer_roster` and peer-list projection, so they use the same registry
/// membership rules.
fn workspace_roster_from_enumeration(
    list_agents: impl Fn(&AgentListFilter) -> Result<AgentListPage, AgentRegistryError>,
    workspace_id: String,
    enumeration: &crate::projects_consumer::ProjectsEnumerateResult,
) -> Result<WorkspacePeerRoster, RegistryOpError> {
    let projects = enumeration
        .projects
        .iter()
        .filter(|project| project.workspace_id.as_deref() == Some(workspace_id.as_str()))
        .collect::<Vec<_>>();
    let project_ids = projects
        .iter()
        .map(|project| project.project_id.clone())
        .collect::<BTreeSet<_>>();
    let project_directories = projects
        .into_iter()
        .filter(|project| project.roots.len() == 1)
        .map(|project| (project.project_id.clone(), project.roots[0].clone()))
        .collect();

    let mut roster = BTreeMap::new();
    for row in collect_live_agents(
        &list_agents,
        Some(AgentRole::WorkspaceHead),
        Some(workspace_id),
    )? {
        roster.insert(row.agent_id.clone(), row);
    }
    for row in collect_live_agents(&list_agents, Some(AgentRole::Head), None)? {
        if row
            .project_id
            .as_ref()
            .is_some_and(|project_id| project_ids.contains(project_id))
        {
            roster.insert(row.agent_id.clone(), row);
        }
    }

    Ok(WorkspacePeerRoster {
        agents: roster.into_values().collect(),
        project_directories,
        agent_workspaces: BTreeMap::new(),
        caller_workspace_id: None,
        session_activity: BTreeMap::new(),
    })
}

/// The roster `peer.list_peers` returns for `scope`, resolved from the caller's
/// registered project. `workspace` is the workspace roster used before scopes
/// existed; `outside` is every other live registry agent; `all` is both. A
/// caller whose project names no workspace has an empty workspace and sees
/// every agent as outside it.
pub async fn peer_list_roster_for_project(
    store: &AlfonsoCoreStore,
    projects: &dyn ProjectsConsumer,
    project_id: &str,
    scope: PeerListScope,
) -> Result<WorkspacePeerRoster, RegistryOpError> {
    if !store
        .agent_registry_activation_marker_exists()
        .map_err(registry_error)?
    {
        return Ok(WorkspacePeerRoster::default());
    }
    let enumeration = roster_placement(store, projects).await?;
    let caller_workspace_id = enumeration
        .projects
        .iter()
        .find(|project| project.project_id == project_id)
        .and_then(|project| project.workspace_id.clone())
        .map(|workspace_id| {
            validate_workspace_id(&workspace_id)
                .map_err(|_| RegistryOpError::invalid("invalid workspace_id"))
        })
        .transpose()?;
    peer_list_roster_from_enumeration(
        store,
        caller_workspace_id,
        &enumeration,
        collect_live_agents(|filter| store.list_agents(filter), None, None)?,
        scope,
    )
}

/// A workspace head has a workspace id directly, without a project to resolve.
pub async fn peer_list_roster_for_workspace(
    store: &AlfonsoCoreStore,
    projects: &dyn ProjectsConsumer,
    workspace_id: &str,
    scope: PeerListScope,
) -> Result<WorkspacePeerRoster, RegistryOpError> {
    if !store
        .agent_registry_activation_marker_exists()
        .map_err(registry_error)?
    {
        return Ok(WorkspacePeerRoster::default());
    }
    let enumeration = roster_placement(store, projects).await?;
    peer_list_roster_from_enumeration(
        store,
        Some(workspace_id.to_owned()),
        &enumeration,
        collect_live_agents(|filter| store.list_agents(filter), None, None)?,
        scope,
    )
}

/// Scope filter behind [`peer_list_roster_for_project`], separated from the
/// projects-registry call so it can be exercised with a fixed enumeration.
pub fn peer_list_roster_from_enumeration(
    store: &AlfonsoCoreStore,
    caller_workspace_id: Option<String>,
    enumeration: &crate::projects_consumer::ProjectsEnumerateResult,
    live_agents: Vec<AgentRow>,
    scope: PeerListScope,
) -> Result<WorkspacePeerRoster, RegistryOpError> {
    let workspace = match caller_workspace_id.clone() {
        Some(workspace_id) => workspace_roster_from_enumeration(
            |filter| store.list_agents(filter),
            workspace_id,
            enumeration,
        )?,
        None => WorkspacePeerRoster::default(),
    };
    let project_workspaces = enumeration
        .projects
        .iter()
        .filter_map(|project| {
            project
                .workspace_id
                .clone()
                .map(|workspace_id| (project.project_id.clone(), workspace_id))
        })
        .collect::<BTreeMap<_, _>>();
    let project_directories = enumeration
        .projects
        .iter()
        .filter(|project| project.roots.len() == 1)
        .map(|project| (project.project_id.clone(), project.roots[0].clone()))
        .collect::<BTreeMap<_, _>>();
    let in_workspace = workspace
        .agents
        .iter()
        .map(|agent| agent.agent_id.clone())
        .collect::<BTreeSet<_>>();
    let agents = match scope {
        PeerListScope::Workspace => workspace.agents,
        PeerListScope::Outside => live_agents
            .into_iter()
            .filter(|agent| !in_workspace.contains(&agent.agent_id))
            .collect(),
        PeerListScope::All => live_agents,
    };
    let agent_workspaces = agents
        .iter()
        .filter_map(|agent| {
            let workspace = if in_workspace.contains(&agent.agent_id) {
                caller_workspace_id.clone()
            } else {
                agent
                    .project_id
                    .as_ref()
                    .and_then(|project_id| project_workspaces.get(project_id).cloned())
                    .or_else(|| agent.workspace_id.clone())
            };
            workspace.map(|workspace| (agent.agent_id.clone(), workspace))
        })
        .collect();
    Ok(WorkspacePeerRoster {
        agents,
        project_directories,
        agent_workspaces,
        caller_workspace_id,
        session_activity: BTreeMap::new(),
    })
}

/// Resolve the caller's workspace roster from its registered project. An
/// unactivated registry is a healthy empty roster because installations migrate
/// independently; project-consumer and registry read failures remain observable
/// to callers as roster unavailability.
pub async fn workspace_peer_roster_for_project(
    store: &AlfonsoCoreStore,
    projects: &dyn ProjectsConsumer,
    project_id: &str,
) -> Result<WorkspacePeerRoster, RegistryOpError> {
    if !store
        .agent_registry_activation_marker_exists()
        .map_err(registry_error)?
    {
        return Ok(WorkspacePeerRoster::default());
    }
    let enumeration = roster_placement(store, projects).await?;
    let Some(workspace_id) = enumeration
        .projects
        .iter()
        .find(|project| project.project_id == project_id)
        .and_then(|project| project.workspace_id.clone())
    else {
        return Ok(WorkspacePeerRoster::default());
    };
    let workspace_id = validate_workspace_id(&workspace_id)
        .map_err(|_| RegistryOpError::invalid("invalid workspace_id"))?;
    workspace_roster_from_enumeration(
        |filter| store.list_agents(filter),
        workspace_id,
        &enumeration,
    )
}

pub async fn dispatch_peer_roster_with_projects(
    params: Value,
    store: &AlfonsoCoreStore,
    _projects: &dyn ProjectsConsumer,
) -> Result<Value, RegistryOpError> {
    read::dispatch_unpaired(OP_PEER_ROSTER, params, store)
}

async fn roster_placement(
    store: &AlfonsoCoreStore,
    _projects: &dyn ProjectsConsumer,
) -> Result<crate::projects_consumer::ProjectsEnumerateResult, RegistryOpError> {
    if let Some(placement) = crate::projects_consumer::stored_agent_placement(store)
        .map_err(|e| unavailable_workspace_membership(e))?
    {
        return Ok(placement);
    }
    Err(unavailable_workspace_membership(
        "placement has never been populated",
    ))
}

pub fn dispatch(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
) -> Result<Value, RegistryOpError> {
    dispatch_with_environment(
        method,
        params,
        store,
        &DisabledWorkspaceAuthority,
        &ReplicaAuthorityAgreement,
        None,
    )
}

pub fn dispatch_with_authorities(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    workspace_authority: &dyn WorkspaceAuthority,
    authority_agreement: &dyn AuthorityAgreement,
) -> Result<Value, RegistryOpError> {
    dispatch_with_environment(
        method,
        params,
        store,
        workspace_authority,
        authority_agreement,
        None,
    )
}

pub fn dispatch_with_residence(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    _workspace_authority: &dyn WorkspaceAuthority,
    authority_agreement: &dyn AuthorityAgreement,
    residence_environment: &dyn ResidenceEnvironment,
    caller: &RegistryCaller,
) -> Result<Value, RegistryOpError> {
    dispatch_with_environment_impl(
        method,
        params,
        store,
        #[cfg(any(test, feature = "fault-seams"))]
        _workspace_authority,
        authority_agreement,
        Some(residence_environment),
        caller,
        #[cfg(any(test, feature = "fault-seams"))]
        None,
    )
}

pub fn live_agent(store: &AlfonsoCoreStore, agent_id: &str) -> Result<AgentRow, RegistryOpError> {
    require_live_agent(
        store.resolve_agent(agent_id).map_err(registry_error)?,
        agent_id,
    )
}

fn require_live_agent(resolved: ResolveAgent, agent_id: &str) -> Result<AgentRow, RegistryOpError> {
    match resolved {
        ResolveAgent::Live(row) => Ok(row),
        ResolveAgent::Gone(_) => Err(RegistryOpError::new("gone", "agent is gone")),
        ResolveAgent::NotFound => Err(RegistryOpError::new(
            "unknown_agent",
            format!("unknown agent {agent_id}"),
        )),
    }
}

/// The destination selected while replying to a peer envelope. A stamped sender
/// remains an agent even after its session residence rotates; envelopes created
/// before stamps deliberately retain their literal external residence fallback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplyRecipient {
    Agent {
        agent_id: String,
        identity: Option<RoomIdentity>,
    },
    External {
        identity: RoomIdentity,
    },
}

/// The room identity of a Live residence, for delivery and authority: peer
/// sends, addressed targets, and contact paths. A residence that is not Live
/// (or names a blank session) has no identity here; display readers that must
/// show non-live rows use [`residence_owner`].
pub fn residence_identity(residence: &AgentResidence) -> Option<RoomIdentity> {
    let session_id = residence_session_when_live(residence)?;
    Some(RoomIdentity::new(
        harness_name(residence.harness),
        session_id,
    ))
}

/// A stable registry identity together with its residence at the instant a
/// caller needs to enqueue or seat it. The address is deliberately not cached:
/// callers resolve again for each operation so residence rotation is observed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddressedAgent {
    pub agent_id: String,
    pub name: String,
    pub identity: RoomIdentity,
}

/// A registry identity resolved independently from its transport coordinates.
/// Peer sends can accept this identity while its residence is temporarily absent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAgentTarget {
    pub agent_id: String,
    pub name: String,
    pub identity: Option<RoomIdentity>,
}

fn resolved_agent_target_from_row(row: AgentRow) -> ResolvedAgentTarget {
    ResolvedAgentTarget {
        agent_id: row.agent_id,
        name: row.name,
        identity: row.residence.as_ref().and_then(residence_identity),
    }
}

fn addressed_agent_from_target(
    target: ResolvedAgentTarget,
) -> Result<AddressedAgent, RegistryOpError> {
    let identity = target.identity.ok_or_else(|| {
        RegistryOpError::new("residence_unavailable", "agent has no live residence")
    })?;
    Ok(AddressedAgent {
        agent_id: target.agent_id,
        name: target.name,
        identity,
    })
}

/// The refusal for an addressed name that `resolve_name` could not resolve.
/// It names the address that failed so the caller can tell a typo from an
/// agent that went away, and points at the lookup that finds the right name.
/// An unknown name is never turned into an outside-registry recipient: only an
/// explicit external session or a reply to a stored message addresses one.
fn addressed_name_refusal(name: &str, refused: &Value) -> RegistryOpError {
    let candidates = refused
        .pointer("/details/candidates")
        .and_then(Value::as_array)
        .map(|candidates| {
            candidates
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if refused.get("code").and_then(Value::as_str) == Some("name_ambiguous") {
        let mut error = RegistryOpError::new(
            "name_ambiguous",
            format!(
                "agent name '{name}' matches several registry agents: {}; address one as workspace/name or by agent_id",
                candidates.join(", ")
            ),
        );
        error.candidates = candidates;
        return error;
    }
    RegistryOpError::new(
        "name_unknown",
        format!(
            "agent name '{name}' matched no registry agent; find the right name with peer_list(scope: \"all\", query: \"<part of the name>\")"
        ),
    )
}

/// Resolve a caller-facing agent name through the registered `agent.resolve_name`
/// implementation, then read its current residence. Keeping the name algorithm in
/// one place prevents peer and room surfaces from drifting on workspace ambiguity.
pub fn resolve_addressed_name(
    store: &AlfonsoCoreStore,
    name: String,
    workspace_id: Option<String>,
) -> Result<AddressedAgent, RegistryOpError> {
    let resolved = resolve_name_unpaired(
        store,
        &ResolveNameRequest {
            name: name.clone(),
            workspace_id,
        },
    )?;
    if let Some(refused) = resolved.get("refused") {
        return Err(addressed_name_refusal(&name, refused));
    }
    let agent_id = resolved
        .get("agent_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| RegistryOpError::storage("resolve_name returned no agent_id"))?;
    resolve_addressed_agent_id(store, agent_id)
}

/// Resolve a caller-facing name without requiring its residence to be live.
pub fn resolve_agent_target_name(
    store: &AlfonsoCoreStore,
    name: String,
    workspace_id: Option<String>,
) -> Result<ResolvedAgentTarget, RegistryOpError> {
    let resolved = resolve_name_unpaired(
        store,
        &ResolveNameRequest {
            name: name.clone(),
            workspace_id,
        },
    )?;
    if let Some(refused) = resolved.get("refused") {
        return Err(addressed_name_refusal(&name, refused));
    }
    let agent_id = resolved
        .get("agent_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| RegistryOpError::storage("resolve_name returned no agent_id"))?;
    resolve_agent_target_id(store, agent_id)
}

/// Resolve a stable registry id while treating residence absence as transport state.
pub fn resolve_agent_target_id(
    store: &AlfonsoCoreStore,
    agent_id: &str,
) -> Result<ResolvedAgentTarget, RegistryOpError> {
    Ok(resolved_agent_target_from_row(live_agent(store, agent_id)?))
}

/// Resolve a stable id through the registry and require a current residence.
pub fn resolve_addressed_agent_id(
    store: &AlfonsoCoreStore,
    agent_id: &str,
) -> Result<AddressedAgent, RegistryOpError> {
    addressed_agent_from_target(resolve_agent_target_id(store, agent_id)?)
}

/// Resolve an envelope reply target without making a session string into a false
/// durable identity. Sender stamps take priority. Only a pre-stamp envelope may
/// resolve its sender's current session at reply time; a miss is external delivery.
pub fn resolve_reply_recipient(
    store: &AlfonsoCoreStore,
    project_id: &str,
    message_id: &str,
) -> Result<ReplyRecipient, RegistryOpError> {
    let message = store
        .get_message_for_project(message_id, project_id)
        .map_err(|error| RegistryOpError::storage(error.to_string()))?
        .ok_or_else(|| RegistryOpError::new("unknown_recipient", "peer envelope is missing"))?;
    let stamp = store
        .sender_agent_id_for_message_for_project(message_id, project_id)
        .map_err(|error| RegistryOpError::storage(error.to_string()))?;
    if let Some(agent_id) = stamp {
        return match store.resolve_agent(&agent_id).map_err(registry_error)? {
            ResolveAgent::Live(row) => Ok(ReplyRecipient::Agent {
                agent_id,
                identity: row.residence.as_ref().and_then(residence_identity),
            }),
            ResolveAgent::Gone(_) => Err(RegistryOpError::new("gone", "agent is gone")),
            ResolveAgent::NotFound => Err(RegistryOpError::new(
                "unknown_agent",
                "stamped sender agent is missing",
            )),
        };
    }
    if let Some(agent_id) = store
        .find_live_agent_id_by_residence_session(&message.from_harness, &message.from_session_id)
        .map_err(registry_error)?
    {
        if let ResolveAgent::Live(row) = store.resolve_agent(&agent_id).map_err(registry_error)? {
            return Ok(ReplyRecipient::Agent {
                agent_id,
                identity: row.residence.as_ref().and_then(residence_identity),
            });
        }
    }
    Ok(ReplyRecipient::External {
        identity: RoomIdentity::new(message.from_harness, message.from_session_id),
    })
}

/// Accept a registry-addressed peer envelope into the ordered delivery queue.
/// The delivery id is a minted peer-message id; send_id is the retry key.
pub fn queue_peer_delivery(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    delivery_id: &str,
    send_id: Option<&str>,
    reply_to_pmid: Option<&str>,
    one_way: bool,
    from_agent: &str,
    sender_agent_id: Option<&str>,
    caller: Option<&RoomIdentity>,
    content: &str,
    urgency: &str,
) -> Result<String, RegistryOpError> {
    queue_peer_delivery_with_session(
        store,
        agent_id,
        delivery_id,
        send_id,
        reply_to_pmid,
        one_way,
        from_agent,
        sender_agent_id,
        caller,
        content,
        urgency,
        None,
    )
}

pub fn queue_peer_delivery_with_session(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    delivery_id: &str,
    send_id: Option<&str>,
    reply_to_pmid: Option<&str>,
    one_way: bool,
    from_agent: &str,
    sender_agent_id: Option<&str>,
    caller: Option<&RoomIdentity>,
    content: &str,
    urgency: &str,
    recipient_session: Option<&str>,
) -> Result<String, RegistryOpError> {
    queue_peer_delivery_with_attestation(
        store,
        agent_id,
        delivery_id,
        send_id,
        reply_to_pmid,
        one_way,
        from_agent,
        sender_agent_id,
        caller,
        content,
        urgency,
        recipient_session,
        &[],
    )
}

pub fn queue_peer_delivery_with_attestation(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    delivery_id: &str,
    send_id: Option<&str>,
    reply_to_pmid: Option<&str>,
    one_way: bool,
    from_agent: &str,
    sender_agent_id: Option<&str>,
    caller: Option<&RoomIdentity>,
    content: &str,
    urgency: &str,
    recipient_session: Option<&str>,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<String, RegistryOpError> {
    // Sender residence rides only when the caller carried one: a null field would
    // change the canonical body hash of every delivery from an identity-less
    // sender and read as a present-but-empty residence on the receiver.
    let mut body = json!({
        "kind": "peer_message",
        "from_agent": from_agent,
        "content": content,
    });
    if let Some(session) = recipient_session {
        body["to_session_id"] = json!(session);
    }
    if one_way {
        body["one_way"] = json!(true);
    }
    if let Some(reply_to_pmid) = reply_to_pmid {
        body["reply_to_pmid"] = json!(reply_to_pmid);
    }
    if let Some(identity) = caller {
        body["from_session_id"] = json!(identity.session_id.as_str());
        body["from_harness"] = json!(identity.harness.as_str());
    }
    let canonical_body = prefrontal_core::rfc8785::canonical_json(&body).map_err(|error| {
        RegistryOpError::invalid(format!("canonicalize peer delivery: {error}"))
    })?;
    let mut hash_input = json!({
        "agent_id": agent_id,
        "delivery_id": delivery_id,
        "body": body,
        "urgency": urgency,
    });
    if !verified.is_empty() {
        hash_input["verified_words"] = json!(verified);
    }
    let (canonical_request_hash, _) = canonical_hash(&hash_input)?;
    match store
        .accept_peer_delivery_with_attestation(
            agent_id,
            Some(delivery_id),
            &canonical_request_hash,
            canonical_body.as_bytes(),
            urgency,
            None,
            sender_agent_id,
            send_id,
            false,
            recipient_session,
            verified,
        )
        .map_err(registry_error)?
    {
        BeginDelivery::Queued { .. } => Ok("queued".to_owned()),
        BeginDelivery::Recorded { disposition, .. } => Ok(disposition),
        BeginDelivery::Prepared { .. } => Err(RegistryOpError::storage(
            "queue operation returned an unaccepted delivery",
        )),
    }
}

/// Name the sender of an `agent.deliver` request from its route. The names in
/// the body are the caller's own claim, so they are removed: a Fonso's scope
/// puts its registered name there, and any other caller names no sender. A
/// peer message without a sender is then refused when it is stored.
pub fn stamp_delivery_sender(
    store: &AlfonsoCoreStore,
    caller: &RegistryCaller,
    params: &mut Value,
) -> Result<(), RegistryOpError> {
    let Some(body) = params.get_mut("body").and_then(Value::as_object_mut) else {
        return Ok(());
    };
    for field in ["from_agent", "from_session_id", "from_harness"] {
        body.remove(field);
    }
    if let RegistryCaller::ScopedAgent(agent) = caller {
        body.insert("from_agent".into(), json!(live_agent(store, agent)?.name));
    }
    Ok(())
}

fn peer_delivery_sender_agent_id(
    store: &AlfonsoCoreStore,
    body: &Map<String, Value>,
) -> Option<String> {
    if body.get("kind").and_then(Value::as_str) != Some("peer_message") {
        return None;
    }
    let sender_name = body.get("from_agent").and_then(Value::as_str)?;
    resolve_agent_target_name(store, sender_name.to_owned(), None)
        .ok()
        .map(|sender| sender.agent_id)
}

fn wake_agent(
    store: &AlfonsoCoreStore,
    environment: &dyn ResidenceEnvironment,
    agent_id: &str,
) -> Result<Value, RegistryOpError> {
    let row = live_agent(store, agent_id)?;
    let residence = row
        .residence
        .as_ref()
        .ok_or_else(|| not_resident(agent_id))?;
    if store
        .agent_has_nonterminal_flip(agent_id)
        .map_err(registry_error)?
    {
        return Err(RegistryOpError::new(
            "residence_busy",
            "agent has a nonterminal residence flip",
        ));
    }
    environment
        .validate_contact(residence)
        .map_err(residence_error)?;
    Ok(json!({ "woken": true }))
}

fn not_resident(agent_id: &str) -> RegistryOpError {
    RegistryOpError::new("agent_not_resident", "agent has no local residence")
        .with_detail(json!({"agent_id":agent_id}))
}

/// Decode a closed core request, then construct the authority's identity-only
/// body explicitly. The authority validates identity; Core validates only
/// the local residence and persona inputs.
pub fn prepare_identity_relay(
    method: &str,
    params: Value,
) -> Result<(Value, Option<Value>), RegistryOpError> {
    prepare_identity_relay_inner(method, params, false, false)
}

pub(crate) fn prepare_hire_create(
    params: Value,
    rootless_hire: bool,
) -> Result<(Value, Option<Value>), RegistryOpError> {
    prepare_identity_relay_inner(OP_CREATE, params, true, rootless_hire)
}

fn create_relay_body<R>(
    r: &CreateRequest<R>,
    agent_id: Option<Value>,
    install: Option<Value>,
) -> Value {
    json!({"role":role_name(r.role.into()),"name":r.name,"tag":r.tag,"project_id":r.project_id,"workspace_id":r.workspace_id,"supervisor_agent_id":r.supervisor_agent_id,"agent_id":agent_id,"install":install})
}

fn prepare_identity_relay_inner(
    method: &str,
    mut params: Value,
    allow_root_only: bool,
    rootless_hire: bool,
) -> Result<(Value, Option<Value>), RegistryOpError> {
    // agent_identity_relay validates request_key before calling this decoder,
    // then persists the decoded intent for retries. The key belongs to the relay
    // envelope, not to the identity payload forwarded to the authority.
    if let Some(object) = params.as_object_mut() {
        object.remove("request_key");
    }
    let actor = params.as_object_mut().and_then(|o| o.remove("actor"));
    if actor
        .as_ref()
        .is_some_and(|v| !v.is_null() && !v.is_string())
    {
        return Err(RegistryOpError::invalid("actor must be a string or null"));
    }
    let (mut body, local) = match method {
        OP_CREATE => {
            let install = allow_root_only
                .then(|| params.as_object_mut()?.remove("install"))
                .flatten();
            let agent_id = allow_root_only
                .then(|| params.as_object_mut()?.remove("agent_id"))
                .flatten();
            let optional = &["/persona_ref", "/project_id", "/workspace_id"];
            if rootless_hire {
                let r: CreateRequest<Option<ResidenceInput>> = decode(params, method, optional)?;
                if r.residence.is_some() || r.role != WireRole::Head || r.project_id.is_none() {
                    return Err(RegistryOpError::invalid("a hire on a project with no folder creates a head with a project_id and no residence; prefrontal makes its working folder when the head starts"));
                }
                let body = create_relay_body(&r, agent_id, install);
                (
                    body,
                    Some(json!({"rootless_hire":true,"persona_ref":r.persona_ref})),
                )
            } else {
                let r: CreateRequest = decode(params, method, optional)?;
                let body = create_relay_body(&r, agent_id, install);
                let residence = canonical_create_residence(r.residence, allow_root_only)?;
                (
                    body,
                    Some(
                        json!({"residence":{"machine_id":residence.machine_id,"harness":harness_name(residence.harness),"address_json":residence.address_json},"persona_ref":r.persona_ref}),
                    ),
                )
            }
        }
        OP_RENAME => {
            let r: RenameRequest = decode(params, method, &[])?;
            (json!({"agent_id":r.agent_id,"name":r.name}), None)
        }
        OP_UPDATE_TAG => {
            let r: UpdateTagRequest = decode(params, method, &[])?;
            (json!({"agent_id":r.agent_id,"tag":r.tag}), None)
        }
        OP_SET_LABELS => {
            let r: SetLabelsRequest = decode(params, method, &[])?;
            r.target_agent_id()?;
            (
                json!({"agent":r.agent,"agent_id":r.agent_id,"labels":r.labels}),
                None,
            )
        }
        OP_SET_AVATAR => {
            let r: SetAvatarRequest = decode(params, method, &["/type", "/version"])?;
            (
                json!({"agentId":r.agent_id,"genome":r.genome,"type":r.avatar_type,"version":r.version,"seedOnly":r.seed_only}),
                None,
            )
        }
        OP_SET_GITHUB_IDENTITY => {
            let r: SetGithubIdentityRequest = decode(params, method, &[])?;
            let identity = decode_github_identity(r.github_identity)?;
            (
                json!({"agent_id":r.agent_id,"github_identity":identity}),
                None,
            )
        }
        OP_DISPOSE => {
            let r: DisposeRequest = decode(params, method, &[])?;
            (json!({"agent_id":r.agent_id}), None)
        }
        OP_MERGE => {
            let r: MergeRequest = decode(params, method, &[])?;
            (
                json!({"agent_id":r.agent_id,"into_agent_id":r.into_agent_id}),
                None,
            )
        }
        _ => return Err(RegistryOpError::invalid("not an identity relay operation")),
    };
    // Omitted optionals retain the upstream's omission behavior. A nullable
    // github_identity is the exception: null deliberately clears the binding.
    body.as_object_mut()
        .unwrap()
        .retain(|k, v| !v.is_null() || k == "github_identity");
    if let Some(actor) = actor {
        body["actor"] = actor;
    }
    Ok((body, local))
}

mod residence_recovery;
pub use residence_recovery::recover_residence_work;

fn flip_source(flip: &ResidenceFlipRow) -> Result<Option<AgentResidence>, RegistryOpError> {
    match (
        flip.source_machine_id.as_ref(),
        flip.source_harness,
        flip.source_address_json.as_ref(),
    ) {
        (Some(machine_id), Some(harness), Some(address_json)) => Ok(Some(AgentResidence {
            machine_id: machine_id.clone(),
            harness,
            address_json: address_json.clone(),
            epoch: flip.starting_epoch,
            state: ResidenceState::Live,
        })),
        (None, None, None) => Ok(None),
        _ => Err(RegistryOpError::storage(
            "stored residence flip has a partial source",
        )),
    }
}

fn flip_destination(flip: &ResidenceFlipRow) -> AgentResidence {
    AgentResidence {
        machine_id: flip.destination_machine_id.clone(),
        harness: flip.destination_harness,
        address_json: flip.destination_address_json.clone(),
        epoch: flip.starting_epoch + 1,
        state: ResidenceState::Migrating,
    }
}

fn record_flip_refusal(
    store: &AlfonsoCoreStore,
    flip: &ResidenceFlipRow,
    operation: &'static str,
    error: &ResidenceError,
) -> Result<(), RegistryOpError> {
    let refusal = residence_error(error.clone());
    let payload = prefrontal_core::rfc8785::canonical_json(&json!({
        "code": refusal.code,
        "message": refusal.message,
        "operation": operation,
    }))
    .map_err(|error| RegistryOpError::storage(format!("encode flip refusal: {error}")))?;
    store
        .record_residence_flip_refusal(
            &flip.agent_id,
            &flip.flip_id,
            refusal.code,
            &payload,
            now_ms(),
        )
        .map_err(registry_error)?;
    Ok(())
}

fn flip_probe<T>(
    store: &AlfonsoCoreStore,
    flip: &ResidenceFlipRow,
    operation: &'static str,
    deadline: Duration,
    probe: impl FnOnce() -> Result<T, ResidenceError> + Send + 'static,
) -> Result<T, RegistryOpError>
where
    T: Send + 'static,
{
    let (sender, receiver) = mpsc::sync_channel(1);
    let runtime = tokio::runtime::Handle::try_current().ok();
    let spawn = std::thread::Builder::new()
        .name(format!("residence-flip-{operation}"))
        .spawn(move || {
            let result = match runtime {
                Some(handle) => {
                    let _guard = handle.enter();
                    probe()
                }
                None => probe(),
            };
            let _ = sender.send(result);
        });
    if let Err(error) = spawn {
        let error = ResidenceError::transient_transport(format!(
            "could not start residence probe '{operation}': {error}"
        ));
        record_flip_refusal(store, flip, operation, &error)?;
        return Err(residence_error(error));
    }
    match receiver.recv_timeout(deadline) {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => {
            record_flip_refusal(store, flip, operation, &error)?;
            Err(residence_error(error))
        }
        Err(mpsc::RecvTimeoutError::Timeout) => {
            let error = ResidenceError::probe_timeout(operation);
            record_flip_refusal(store, flip, operation, &error)?;
            Err(residence_error(error))
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            let error = ResidenceError::transient_transport(format!(
                "residence probe '{operation}' ended without an outcome"
            ));
            record_flip_refusal(store, flip, operation, &error)?;
            Err(residence_error(error))
        }
    }
}

fn validate_flip_contact(
    store: &AlfonsoCoreStore,
    environment: &dyn ResidenceEnvironment,
    flip: &ResidenceFlipRow,
    operation: &'static str,
    residence: &AgentResidence,
) -> Result<(), RegistryOpError> {
    match environment.validate_contact(residence) {
        Ok(()) => Ok(()),
        Err(error) => {
            record_flip_refusal(store, flip, operation, &error)?;
            Err(residence_error(error))
        }
    }
}

pub fn recover_flip(
    store: &AlfonsoCoreStore,
    environment: &dyn ResidenceEnvironment,
    mut flip: ResidenceFlipRow,
) -> Result<ResidenceFlipRow, RegistryOpError> {
    let probe_deadline = environment.flip_probe_deadline();
    loop {
        match flip.phase.as_str() {
            "prepared" => {
                if let Some(source) = flip_source(&flip)? {
                    validate_flip_contact(store, environment, &flip, "source_contact", &source)?;
                    let driver = environment.driver(source.harness);
                    if flip.mode == "graceful" {
                        let drained = flip_probe(store, &flip, "source_drain", probe_deadline, {
                            let driver = Arc::clone(&driver);
                            let source = source.clone();
                            move || driver.drain(&source)
                        })?;
                        if let Some(active_run) = drained.active_run {
                            let error = ResidenceError::source_active(active_run);
                            record_flip_refusal(store, &flip, "source_drain", &error)?;
                            return Err(residence_error(error));
                        }
                        if !drained.drained {
                            let error = ResidenceError::transient_transport(
                                "source did not acknowledge drain",
                            );
                            record_flip_refusal(store, &flip, "source_drain", &error)?;
                            return Err(residence_error(error));
                        }
                    }
                    // A forced flip moves an agent off a source that may be gone. When
                    // the source's host says its session doesn't exist at all, there is
                    // no run to wait for and no tail to keep, so both checks are skipped.
                    // A graceful flip never gets here with a missing source: its drain
                    // above already refused.
                    let forced = flip.mode == "forced";
                    let runner_probe = forced
                        .then(|| environment.local_runner_source_probe(&source))
                        .flatten();
                    let source_run =
                        flip_probe(store, &flip, "source_active_run", probe_deadline, {
                            let driver = Arc::clone(&driver);
                            let source = source.clone();
                            let agent_id = flip.agent_id.clone();
                            move || {
                                let active_run = match runner_probe {
                                    Some(probe) => probe(&agent_id, &source, probe_deadline),
                                    None => driver.active_run(&source),
                                };
                                match active_run {
                                    Err(error) if forced && error.is_session_missing() => Ok(None),
                                    other => other.map(Some),
                                }
                            }
                        })?;
                    if let Some(Some(active_run)) = source_run {
                        let error = ResidenceError::source_active(active_run);
                        record_flip_refusal(store, &flip, "source_active_run", &error)?;
                        return Err(residence_error(error));
                    }
                    if source_run.is_none() {
                        tracing::info!(agent_id = %flip.agent_id, flip_id = %flip.flip_id,
                            "forced flip: the source session no longer exists, so it has no run or tail");
                    } else if let Some(bytes) =
                        flip_probe(store, &flip, "source_divergent_tail", probe_deadline, {
                            let driver = Arc::clone(&driver);
                            let source = source.clone();
                            move || driver.take_divergent_tail(&source)
                        })?
                    {
                        let quarantine = environment
                            .publish_quarantine(
                                &flip.agent_id,
                                &flip.flip_id,
                                flip.starting_epoch,
                                &bytes,
                            )
                            .map_err(residence_error)?;
                        return store
                            .terminalize_prepared_residence_flip(
                                &flip.agent_id,
                                &flip.flip_id,
                                "quarantined",
                                "divergent_tail",
                                Some(r#"{"reason":"divergent_tail","replay":"refused"}"#),
                                Some((&quarantine.locator, &quarantine.digest)),
                                now_ms(),
                            )
                            .map_err(registry_error);
                    }
                }
                flip = store
                    .advance_residence_flip(
                        &flip.agent_id,
                        &flip.flip_id,
                        "prepared",
                        "source_drained",
                        now_ms(),
                    )
                    .map_err(registry_error)?;
            }
            "source_drained" => {
                if let Some(source) = flip_source(&flip)? {
                    validate_flip_contact(store, environment, &flip, "source_contact", &source)?;
                    let driver = environment.driver(source.harness);
                    // As above: a forced flip accepts a source whose session is gone.
                    let forced = flip.mode == "forced";
                    flip_probe(
                        store,
                        &flip,
                        "source_health",
                        probe_deadline,
                        move || match driver.health(&source) {
                            Err(error) if forced && error.is_session_missing() => Ok(()),
                            other => other,
                        },
                    )?;
                }
                flip = store
                    .advance_residence_flip(
                        &flip.agent_id,
                        &flip.flip_id,
                        "source_drained",
                        "source_revoked",
                        now_ms(),
                    )
                    .map_err(registry_error)?;
            }
            "source_revoked" => {
                store
                    .mint_flip_destination(&flip.agent_id, &flip.flip_id, now_ms())
                    .map_err(registry_error)?;
                flip = store
                    .get_residence_flip(&flip.agent_id, &flip.flip_id)
                    .map_err(registry_error)?
                    .expect("minted flip remains durable");
            }
            "destination_minted" => {
                let destination = flip_destination(&flip);
                validate_flip_contact(
                    store,
                    environment,
                    &flip,
                    "destination_contact",
                    &destination,
                )?;
                let driver = environment.driver(destination.harness);
                flip_probe(store, &flip, "destination_health", probe_deadline, {
                    let driver = Arc::clone(&driver);
                    let destination = destination.clone();
                    move || driver.health(&destination)
                })?;
                flip_probe(
                    store,
                    &flip,
                    "destination_materialize",
                    probe_deadline,
                    move || driver.materialize(&destination),
                )?;
                flip = store
                    .advance_residence_flip(
                        &flip.agent_id,
                        &flip.flip_id,
                        "destination_minted",
                        "destination_materialized",
                        now_ms(),
                    )
                    .map_err(registry_error)?;
            }
            "destination_materialized" => {
                let mut agent = live_agent(store, &flip.agent_id)?;
                if let Some(residence) = agent.residence.as_mut() {
                    residence.state = ResidenceState::Live;
                }
                let digest = prefrontal_core::rfc8785::canonical_json(
                    &encode_agent_digest_for_store(store, &agent)?,
                )
                .map_err(|error| {
                    RegistryOpError::storage(format!("encode completed agent: {error}"))
                })?;
                flip = store
                    .complete_residence_flip(&flip.agent_id, &flip.flip_id, &digest, now_ms())
                    .map_err(registry_error)?;
            }
            "completed" | "quarantined" | "failed" => return Ok(flip),
            _ => {
                return Err(RegistryOpError::storage(format!(
                    "stored residence flip has unknown phase {}",
                    flip.phase
                )))
            }
        }
    }
}

fn dispatch_with_environment(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    _workspace_authority: &dyn WorkspaceAuthority,
    authority_agreement: &dyn AuthorityAgreement,
    residence_environment: Option<&dyn ResidenceEnvironment>,
) -> Result<Value, RegistryOpError> {
    dispatch_with_environment_impl(
        method,
        params,
        store,
        #[cfg(any(test, feature = "fault-seams"))]
        _workspace_authority,
        authority_agreement,
        residence_environment,
        &RegistryCaller::LocalResidence,
        #[cfg(any(test, feature = "fault-seams"))]
        None,
    )
}

/// The runtime supplies its shared reconciler alongside the registry authorities.
/// Terminal commits queue removals without waiting for basal to acknowledge them.
pub fn dispatch_with_reconciler(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    _workspace_authority: &dyn WorkspaceAuthority,
    authority_agreement: &dyn AuthorityAgreement,
    caller: &RegistryCaller,
    _reconciler: &Arc<FlowReconciler>,
) -> Result<Value, RegistryOpError> {
    dispatch_with_environment_impl(
        method,
        params,
        store,
        #[cfg(any(test, feature = "fault-seams"))]
        _workspace_authority,
        authority_agreement,
        None,
        caller,
        #[cfg(any(test, feature = "fault-seams"))]
        Some(_reconciler),
    )
}

#[cfg(any(test, feature = "fault-seams"))]
fn queue_terminal_flows(reconciler: Option<&Arc<FlowReconciler>>, agent_id: &str) {
    if let Some(reconciler) = reconciler {
        if let Err(error) = flow_reconcile::terminal_agent(reconciler, agent_id) {
            // Disposal/merge has committed. Recovery reads terminal state even
            // if queuing fails, so never report that commit as a failed mutation.
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] terminal flow queue for {agent_id} failed: {error:?}"
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_with_environment_impl(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    #[cfg(any(test, feature = "fault-seams"))] workspace_authority: &dyn WorkspaceAuthority,
    authority_agreement: &dyn AuthorityAgreement,
    residence_environment: Option<&dyn ResidenceEnvironment>,
    caller: &RegistryCaller,
    #[cfg(any(test, feature = "fault-seams"))] reconciler: Option<&Arc<FlowReconciler>>,
) -> Result<Value, RegistryOpError> {
    if matches!(method, OP_IMPORT | OP_ADOPT_CUTOVER) {
        return Err(RegistryOpError::new(
            if store.is_agent_identity_cut() {
                "async_relay_required"
            } else {
                "cutover_not_recorded"
            },
            "cut management requires the recorded cut and the module relay",
        ));
    }
    match method {
        OP_REBIND_MACHINE => {
            let request: RebindMachineRequest = decode(params, method, &[])?;
            if request.machine_id.is_empty() || request.new_peer_static.is_empty() {
                return Err(RegistryOpError::invalid(
                    "machine_id and new_peer_static must be non-empty",
                ));
            }
            // Machine identity is required by both authorization paths, so allow repairs
            // whether the durable activation marker is missing, present, or inconsistent.
            let binding = store
                .rebind_machine(&request.machine_id, &request.new_peer_static, now_ms())
                .map_err(registry_error)?;
            Ok(json!({
                "machine_id": binding.machine_id,
                "rebind_generation": binding.rebind_generation,
            }))
        }
        OP_DELIVER => {
            let request: DeliverRequest = decode(params, method, &["/expected_residence_epoch"])?;
            if request
                .expected_residence_epoch
                .is_some_and(|epoch| epoch < 0)
            {
                return Err(RegistryOpError::invalid(
                    "expected_residence_epoch must be non-negative",
                ));
            }
            let (canonical_request_hash, canonical_body_bytes) = delivery_hash(&request)?;
            let sender_agent_id = peer_delivery_sender_agent_id(store, &request.body);
            if let Some(recorded) = store
                .get_agent_delivery_replay(&request.agent_id, &request.delivery_id)
                .map_err(registry_error)?
            {
                if recorded.canonical_request_hash != canonical_request_hash {
                    return Err(RegistryOpError::new(
                        "idempotency_conflict",
                        "delivery_id conflicts with recorded input",
                    ));
                }
                if let (Some(disposition), Some(committed_order)) =
                    (recorded.accepted_disposition, recorded.committed_order)
                {
                    return Ok(crate::entorhinal_residence_delivery::reply(
                        store,
                        &request.agent_id,
                        json!({
                            "disposition": disposition,
                            "committed_order": committed_order,
                        }),
                    ));
                }
            }
            contact_gate(store, authority_agreement)?;
            // Binding validation is metadata, not a transport attempt. Keep
            // the machine authority fence without contacting the residence.
            if let Some(environment) = residence_environment.filter(|_| {
                !crate::entorhinal_residence_delivery::held_elsewhere(store, &request.agent_id)
            }) {
                let agent = live_agent(store, &request.agent_id)?;
                if store
                    .agent_has_nonterminal_flip(&request.agent_id)
                    .map_err(registry_error)?
                {
                    return Err(registry_error(AgentRegistryError::ResidenceBusy));
                }
                if let Some(residence) = agent.residence.as_ref() {
                    environment
                        .validate_contact(residence)
                        .map_err(residence_error)?;
                }
            }
            let begin = store
                .queue_agent_delivery(
                    &request.agent_id,
                    Some(&request.delivery_id),
                    &canonical_request_hash,
                    &canonical_body_bytes,
                    request.urgency.as_str(),
                    request.expected_residence_epoch,
                    sender_agent_id.as_deref(),
                    None,
                    false,
                )
                .map_err(registry_error)?;
            match begin {
                BeginDelivery::Queued { committed_order } => {
                    Ok(crate::entorhinal_residence_delivery::reply(
                        store,
                        &request.agent_id,
                        json!({"disposition":"queued","committed_order":committed_order}),
                    ))
                }
                BeginDelivery::Recorded {
                    disposition,
                    committed_order,
                } => Ok(crate::entorhinal_residence_delivery::reply(
                    store,
                    &request.agent_id,
                    json!({"disposition":disposition,"committed_order":committed_order}),
                )),
                BeginDelivery::Prepared { .. } => Err(RegistryOpError::storage(
                    "queue returned a prepared delivery",
                )),
            }
        }
        OP_WAKE => {
            let request: WakeRequest = decode(params, method, &[])?;
            contact_gate(store, authority_agreement)?;
            let environment = residence_environment.ok_or_else(|| {
                RegistryOpError::new(
                    "registry_not_activated",
                    "agent residence drivers are not installed",
                )
            })?;
            wake_agent(store, environment, &request.agent_id)
        }
        OP_MATERIALIZE => {
            let request: MaterializeRequest = decode(params, method, &[])?;
            contact_gate(store, authority_agreement)?;
            let environment = residence_environment.ok_or_else(|| {
                RegistryOpError::new(
                    "registry_not_activated",
                    "agent residence drivers are not installed",
                )
            })?;
            let row = live_agent(store, &request.agent_id)?;
            let residence = row
                .residence
                .as_ref()
                .ok_or_else(|| not_resident(&row.agent_id))?;
            if store
                .agent_has_nonterminal_flip(&request.agent_id)
                .map_err(registry_error)?
            {
                return Err(RegistryOpError::new(
                    "residence_busy",
                    "agent has a nonterminal residence flip",
                ));
            }
            environment
                .validate_contact(residence)
                .map_err(residence_error)?;
            let driver = environment.driver(residence.harness);
            driver.health(residence).map_err(residence_error)?;
            driver.materialize(residence).map_err(residence_error)?;
            Ok(json!({ "agent": encode_agent_digest_for_store(store, &row)? }))
        }
        OP_FLIP_RESIDENCE => {
            let request: FlipResidenceRequest = decode(params, method, &[])?;
            require_agent_identity_binding_authority(store, caller, &request.agent_id, None, None)
                .map_err(|mut error| {
                    if error.code == "identity_conflict" {
                        error.message = format!(
                            "only the operator or agent {}'s own session can move its residence (agent.flip_residence); this caller is neither",
                            request.agent_id
                        );
                    }
                    error
                })?;
            if request.expected_residence_epoch < 0 {
                return Err(RegistryOpError::invalid(
                    "expected_residence_epoch must be non-negative",
                ));
            }
            let destination = canonical_residence(request.destination.clone())?;
            // A Pi residence is the live plugin registration of a running head;
            // the flip machinery cannot hand an agent to one.
            if destination.harness == ResidenceHarness::Pi {
                return Err(RegistryOpError::invalid(
                    "a residence flip cannot target a Pi plugin registration",
                ));
            }
            let recorded_flip = store
                .get_residence_flip(&request.agent_id, &request.flip_id)
                .map_err(registry_error)?;
            if let Some(recorded) = recorded_flip.as_ref() {
                let source = flip_source(recorded)?;
                let canonical_input_hash = flip_hash(
                    &request,
                    &destination,
                    source
                        .as_ref()
                        .map(|source| (source.machine_id.as_str(), source.harness)),
                )?;
                if recorded.canonical_input_hash != canonical_input_hash {
                    return Err(RegistryOpError::new(
                        "idempotency_conflict",
                        "flip_id conflicts with recorded input",
                    ));
                }
                if matches!(
                    recorded.phase.as_str(),
                    "completed" | "quarantined" | "failed"
                ) {
                    return Ok(json!({ "flip_id": recorded.flip_id, "phase": recorded.phase }));
                }
                if let Some(saved) = residence_recovery::expire_prepared(store, recorded, now_ms())?
                {
                    return Ok(json!({ "flip_id": saved.flip_id, "phase": saved.phase }));
                }
            }
            contact_gate(store, authority_agreement)?;
            let environment = residence_environment.ok_or_else(|| {
                RegistryOpError::new(
                    "registry_not_activated",
                    "agent residence drivers are not installed",
                )
            })?;
            let row = live_agent(store, &request.agent_id)?;
            if let Some(recorded) = recorded_flip {
                let completed = recover_flip(store, environment, recorded)?;
                return Ok(json!({ "flip_id": completed.flip_id, "phase": completed.phase }));
            }
            if store
                .agent_has_nonterminal_flip(&request.agent_id)
                .map_err(registry_error)?
            {
                return Err(RegistryOpError::new(
                    "residence_busy",
                    "agent has a competing residence flip",
                ));
            }
            let source = row.residence.as_ref();
            if source.map(|source| source.epoch).unwrap_or(0) != request.expected_residence_epoch {
                return Err(RegistryOpError::new(
                    "residence_changed",
                    "agent residence epoch changed",
                ));
            }
            let canonical_input_hash = flip_hash(
                &request,
                &destination,
                source.map(|source| (source.machine_id.as_str(), source.harness)),
            )?;
            // Only new flips need move admission; recorded flips must remain recoverable.
            environment.check_not_moving(&request.agent_id)?;
            let flip = store
                .begin_residence_flip(&NewResidenceFlip {
                    agent_id: request.agent_id,
                    flip_id: request.flip_id,
                    canonical_input_hash,
                    expected_residence_epoch: request.expected_residence_epoch,
                    expected_machine_id: source.map(|source| source.machine_id.clone()),
                    expected_harness: source.map(|source| source.harness),
                    destination,
                    mode: request.mode.as_str().to_owned(),
                    started_at_ms: now_ms(),
                })
                .map_err(registry_error)?;
            let prepared_destination = flip_destination(&flip);
            validate_flip_contact(
                store,
                environment,
                &flip,
                "destination_contact",
                &prepared_destination,
            )?;
            let completed = recover_flip(store, environment, flip)?;
            Ok(json!({ "flip_id": completed.flip_id, "phase": completed.phase }))
        }
        #[cfg(any(test, feature = "fault-seams"))]
        OP_CREATE => {
            let request: CreateRequest = decode(
                params,
                method,
                &["/persona_ref", "/project_id", "/workspace_id"],
            )?;
            // Harness-specific address and role-scope validation are part of
            // closed decoding and must finish before an authority outcome can
            // mask malformed domain data.
            let residence = canonical_residence(request.residence)?;
            let role: AgentRole = request.role.into();
            let project_id = request
                .project_id
                .as_deref()
                .map(validate_project_id)
                .transpose()
                .map_err(registry_error)?;
            let workspace_id = request
                .workspace_id
                .as_deref()
                .map(validate_workspace_id)
                .transpose()
                .map_err(registry_error)?;
            let role_scope_valid = match role {
                AgentRole::Assistant => project_id.is_none() && workspace_id.is_none(),
                AgentRole::WorkspaceHead => project_id.is_none() && workspace_id.is_some(),
                AgentRole::Head | AgentRole::Hiree => {
                    project_id.is_some() && workspace_id.is_none()
                }
            };
            if !role_scope_valid {
                return Err(RegistryOpError::new(
                    "invalid_role_shape",
                    "role does not match project_id and workspace_id",
                ));
            }
            let resolved_workspace = match (role, project_id.as_deref()) {
                (AgentRole::Head | AgentRole::Hiree, Some(project_id)) => {
                    Some(resolve_workspace(workspace_authority, project_id)?)
                }
                _ => None,
            };
            let row = store
                .claim_for_create(
                    &prefrontal_core_store::agent_registry::CreateAgentRow {
                        name: request.name,
                        tag: request.tag,
                        role,
                        project_id,
                        workspace_id,
                        persona_ref: request.persona_ref,
                        residence,
                        created_at_ms: now_ms(),
                    },
                    resolved_workspace.as_deref(),
                )
                .map_err(registry_error)?;
            Ok(json!({ "agent": encode_agent_digest_for_store(store, &row)? }))
        }
        OP_RESOLVE_NAME | OP_RESOLVE | OP_LIST | OP_AVATAR_READ | OP_GITHUB_IDENTITY => {
            read::dispatch_unpaired(method, params, store)
        }
        OP_PEER_ROSTER => {
            let request: PeerRosterRequest = decode(params, method, &[])?;
            validate_workspace_id(&request.workspace_id)
                .map_err(|_| RegistryOpError::invalid("invalid workspace_id"))?;
            require_registry_activation(store)?;
            Err(RegistryOpError::new(
                "workspace_membership_unavailable",
                "workspace roster requires the projects membership consumer",
            ))
        }
        #[cfg(any(test, feature = "fault-seams"))]
        OP_RENAME => {
            let request: RenameRequest = decode(params, method, &[])?;
            prefrontal_core_store::agent_registry::normalize_agent_name(&request.name)
                .map_err(registry_error)?;
            let row = match store
                .resolve_agent(&request.agent_id)
                .map_err(registry_error)?
            {
                ResolveAgent::Live(row) => row,
                ResolveAgent::Gone(_) => return Err(RegistryOpError::new("gone", "agent is gone")),
                ResolveAgent::NotFound => {
                    return Err(RegistryOpError::new(
                        "unknown_agent",
                        format!("unknown agent {}", request.agent_id),
                    ))
                }
            };
            if matches!(row.role, AgentRole::Head | AgentRole::Hiree) {
                resolve_workspace(
                    workspace_authority,
                    row.project_id
                        .as_deref()
                        .expect("validated project-bound agent has project_id"),
                )?;
            }
            let renamed = store
                .rename_agent(&request.agent_id, &request.name, now_ms())
                .map_err(registry_error)?;
            Ok(json!({ "agent": encode_agent_digest_for_store(store, &renamed)? }))
        }
        #[cfg(any(test, feature = "fault-seams"))]
        OP_UPDATE_TAG => {
            let request: UpdateTagRequest = decode(params, method, &[])?;
            require_agent_identity_binding_authority(
                store,
                caller,
                &request.agent_id,
                request.caller_harness.as_deref(),
                request.caller_session.as_deref(),
            )?;
            let _ = live_agent(store, &request.agent_id)?;
            // No workspace resolution here, deliberately: rename resolves the
            // workspace because names claim into a workspace-unique namespace,
            // but a tag is a free-text description with no claim semantics.
            // Requiring the authority made every tag update refuse with
            // activation_gap on the sync dispatch path (which carries the
            // disabled authority stub), for a check that guarded nothing.
            let updated = store
                .update_agent_tag(&request.agent_id, &request.tag, now_ms())
                .map_err(registry_error)?;
            Ok(json!({ "agent": encode_agent_digest_for_store(store, &updated)? }))
        }
        #[cfg(any(test, feature = "fault-seams"))]
        OP_SET_LABELS => {
            let request: SetLabelsRequest = decode(params, method, &[])?;
            let agent_id = request.target_agent_id()?;
            require_agent_identity_binding_authority(
                store,
                caller,
                agent_id,
                request._caller_harness.as_deref(),
                request._caller_session.as_deref(),
            )?;
            let _ = live_agent(store, agent_id)?;
            let updated = store
                .set_agent_labels(agent_id, &request.labels, now_ms())
                .map_err(registry_error)?;
            Ok(json!({ "agent": encode_agent_digest_for_store(store, &updated)? }))
        }
        #[cfg(any(test, feature = "fault-seams"))]
        OP_SET_AVATAR => {
            let request: SetAvatarRequest = decode(params, method, &["/type", "/version"])?;
            let avatar_type = request.avatar_type.as_deref().ok_or_else(|| {
                RegistryOpError::invalid("agent.set_avatar requires type with genome")
            })?;
            validate_avatar_shape(avatar_type, &request.genome)?;
            require_agent_identity_binding_authority(
                store,
                caller,
                &request.agent_id,
                request._caller_harness.as_deref(),
                request._caller_session.as_deref(),
            )?;
            let _ = live_agent(store, &request.agent_id)?;
            let avatar = store
                .set_agent_avatar(
                    &request.agent_id,
                    &request.genome,
                    avatar_type,
                    request.version,
                    request.seed_only,
                    now_ms(),
                )
                .map_err(registry_error)?;
            Ok(json!({ "avatar": avatar.avatar, "applied": avatar.applied }))
        }
        #[cfg(any(test, feature = "fault-seams"))]
        OP_SET_GITHUB_IDENTITY => {
            let request: SetGithubIdentityRequest = decode(params, method, &[])?;
            require_agent_identity_binding_authority(
                store,
                caller,
                &request.agent_id,
                request._caller_harness.as_deref(),
                request._caller_session.as_deref(),
            )?;
            let github_identity = decode_github_identity(request.github_identity)?;
            let _ = live_agent(store, &request.agent_id)?;
            let updated = store
                .set_agent_github_identity(&request.agent_id, github_identity.as_ref(), now_ms())
                .map_err(registry_error)?;
            Ok(json!({ "github_identity": updated.github_identity }))
        }
        #[cfg(any(test, feature = "fault-seams"))]
        OP_DISPOSE => {
            let request: DisposeRequest = decode(params, method, &[])?;
            match store
                .resolve_agent(&request.agent_id)
                .map_err(registry_error)?
            {
                ResolveAgent::NotFound => Err(RegistryOpError::new(
                    "unknown_agent",
                    format!("unknown agent {}", request.agent_id),
                )),
                ResolveAgent::Gone(gone) if gone.reason == GoneReason::Deleted => {
                    let bounced_deliveries = store
                        .count_agent_delivery_bounces(&request.agent_id, "agent_disposed")
                        .map_err(registry_error)?;
                    queue_terminal_flows(reconciler, &request.agent_id);
                    Ok(json!({
                        "gone": encode_gone(&gone),
                        "bounced_deliveries": bounced_deliveries,
                    }))
                }
                ResolveAgent::Gone(_) => Err(RegistryOpError::new("gone", "agent is gone")),
                ResolveAgent::Live(_) => {
                    let result = store
                        .dispose_agent(&request.agent_id, now_ms())
                        .map_err(registry_error)?;
                    queue_terminal_flows(reconciler, &request.agent_id);
                    let gone = result
                        .agent
                        .terminal
                        .as_ref()
                        .map(terminal_gone)
                        .expect("dispose returns a terminal row");
                    Ok(json!({
                        "gone": encode_gone(&gone),
                        "bounced_deliveries": result.bounced_deliveries,
                    }))
                }
            }
        }
        #[cfg(any(test, feature = "fault-seams"))]
        OP_MERGE => {
            let request: MergeRequest = decode(params, method, &[])?;
            match store
                .resolve_agent(&request.agent_id)
                .map_err(registry_error)?
            {
                ResolveAgent::NotFound => Err(RegistryOpError::new(
                    "unknown_agent",
                    format!("unknown agent {}", request.agent_id),
                )),
                ResolveAgent::Gone(gone)
                    if gone.reason
                        == (GoneReason::Merged {
                            into_agent_id: request.into_agent_id.clone(),
                        }) =>
                {
                    queue_terminal_flows(reconciler, &request.agent_id);
                    Ok(json!({ "gone": encode_gone(&gone) }))
                }
                ResolveAgent::Gone(_) => Err(RegistryOpError::new("gone", "agent is gone")),
                ResolveAgent::Live(_) => {
                    if request.agent_id == request.into_agent_id {
                        return Err(RegistryOpError::new(
                            "merge_self",
                            "an agent cannot merge into itself",
                        ));
                    }
                    let row = store
                        .merge_agent(&request.agent_id, &request.into_agent_id, now_ms())
                        .map_err(registry_error)?;
                    queue_terminal_flows(reconciler, &request.agent_id);
                    let gone = row
                        .terminal
                        .as_ref()
                        .map(terminal_gone)
                        .expect("merge returns a terminal row");
                    Ok(json!({ "gone": encode_gone(&gone) }))
                }
            }
        }
        OP_FLIP_STATUS => {
            let request: FlipStatusRequest = decode(params, method, &[])?;
            if store
                .get_agent_row(&request.agent_id)
                .map_err(registry_error)?
                .is_none()
            {
                return Err(RegistryOpError::new(
                    "unknown_agent",
                    format!("unknown agent {}", request.agent_id),
                ));
            }
            let Some(flip) = store
                .get_residence_flip(&request.agent_id, &request.flip_id)
                .map_err(registry_error)?
            else {
                return Err(RegistryOpError::new(
                    "unknown_flip",
                    format!("unknown flip {}", request.flip_id),
                ));
            };
            if !matches!(flip.mode.as_str(), "graceful" | "forced")
                || !matches!(
                    flip.phase.as_str(),
                    "prepared"
                        | "source_drained"
                        | "source_revoked"
                        | "destination_minted"
                        | "destination_materialized"
                        | "completed"
                        | "quarantined"
                        | "failed"
                )
            {
                return Err(RegistryOpError::storage(
                    "stored residence flip has an unknown status",
                ));
            }
            let mut reply = Map::new();
            reply.insert("flip_id".to_owned(), json!(flip.flip_id));
            reply.insert("phase".to_owned(), json!(flip.phase));
            reply.insert("mode".to_owned(), json!(flip.mode));
            reply.insert("started_at".to_owned(), json!(flip.started_at_ms));
            reply.insert("updated_at".to_owned(), json!(flip.updated_at_ms));
            if let Some(terminal_status) = flip.terminal_status {
                reply.insert("terminal_status".to_owned(), json!(terminal_status));
            }
            match (flip.last_refusal_code, flip.last_refusal_payload_json) {
                (Some(code), Some(payload_json)) => {
                    let payload = parse_stored_object(&payload_json, "flip refusal")?;
                    if payload.get("code").and_then(Value::as_str) != Some(code.as_str()) {
                        return Err(RegistryOpError::storage(
                            "stored residence flip refusal code does not match its payload",
                        ));
                    }
                    reply.insert("last_refusal".to_owned(), payload);
                }
                (None, None) => {}
                _ => {
                    return Err(RegistryOpError::storage(
                        "stored residence flip refusal fields are incomplete",
                    ))
                }
            }
            match (flip.quarantine_locator, flip.quarantine_digest) {
                (Some(locator), Some(digest)) => {
                    if digest.len() != 64
                        || !digest
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                    {
                        return Err(RegistryOpError::storage(
                            "stored quarantine digest is not lowercase sha-256",
                        ));
                    }
                    reply.insert(
                        "quarantine".to_owned(),
                        json!({ "locator": locator, "digest": digest }),
                    );
                }
                (None, None) => {}
                _ => {
                    return Err(RegistryOpError::storage(
                        "stored quarantine fields are incomplete",
                    ))
                }
            }
            Ok(Value::Object(reply))
        }
        _ => Err(RegistryOpError::new(
            "unknown_method",
            format!("unknown method '{method}'"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use prefrontal_core::peer_messages::types::ListInboxInput;
    use prefrontal_core_store::{dev_descriptor, PeerInboxRecipient};
    use rusqlite::{params, Connection};

    use super::*;

    static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(1);

    #[tokio::test]
    async fn dispose_reconciles_every_instance_and_withdraws_its_scopes() {
        use crate::persona::ledger::tests::FlowFixture;
        let f = FlowFixture::new(&["dark-wake", "ci-watch"]);
        let disposed = f.agent("disposed");
        let survivor = f.agent("survivor");
        f.flush();
        f.idle().await;
        f.approve(&["dark-wake", "ci-watch"]).await;
        for package in ["dark-wake", "ci-watch"] {
            f.assert_active(package, &disposed);
            f.assert_active(package, &survivor);
        }
        let expected = confirmed_flow_packages(&f.store, &disposed);
        let reply = dispatch_with_reconciler(
            OP_DISPOSE,
            json!({"agent_id": disposed}),
            &f.store,
            &DisabledWorkspaceAuthority,
            &LegacyAuthorityAgreement,
            &RegistryCaller::LocalResidence,
            &f.reconciler,
        )
        .unwrap();
        assert_eq!(reply["gone"]["reason"], "deleted");
        for row in f.store.flow_instances(Some(&disposed)).unwrap() {
            assert!(f.store.flow_instance_scope(&row.flow_id).unwrap().is_none());
        }
        f.idle().await;
        let removals = f.calls("flow.instance.remove");
        assert_eq!(removals.len(), expected.len());
        assert!(removals
            .iter()
            .all(|call| call["params"]["agent_id"] == disposed));
        assert_eq!(removed_flow_packages(&removals), expected);
        for package in &expected {
            f.assert_removed(package, &disposed);
        }
        for package in ["dark-wake", "ci-watch"] {
            f.assert_active(package, &survivor);
        }
        dispatch_with_reconciler(
            OP_DISPOSE,
            json!({"agent_id": disposed}),
            &f.store,
            &DisabledWorkspaceAuthority,
            &LegacyAuthorityAgreement,
            &RegistryCaller::LocalResidence,
            &f.reconciler,
        )
        .unwrap();
        f.idle().await;
        assert_eq!(
            f.calls("flow.instance.remove"),
            removals,
            "repeated disposal converges without new calls"
        );
    }

    #[tokio::test]
    async fn merge_reconciles_source_instances_without_reassigning_them_to_target() {
        use crate::persona::ledger::tests::FlowFixture;
        let f = FlowFixture::new(&["dark-wake", "ci-watch"]);
        let source = f.agent("source");
        f.flush();
        f.idle().await;
        f.approve(&["dark-wake", "ci-watch"]).await;
        let target = f.agent("target");
        let invalid = dispatch_with_reconciler(
            OP_MERGE,
            json!({"agent_id": source, "into_agent_id": source}),
            &f.store,
            &DisabledWorkspaceAuthority,
            &LegacyAuthorityAgreement,
            &RegistryCaller::LocalResidence,
            &f.reconciler,
        )
        .unwrap_err();
        assert_eq!(invalid.code, "merge_self");
        assert!(f.calls("flow.instance.remove").is_empty());
        for package in ["dark-wake", "ci-watch"] {
            f.assert_active(package, &source);
        }
        let expected = confirmed_flow_packages(&f.store, &source);
        let ensures = f.calls("flow.instance.ensure");

        let reply = dispatch_with_reconciler(
            OP_MERGE,
            json!({"agent_id": source, "into_agent_id": target}),
            &f.store,
            &DisabledWorkspaceAuthority,
            &LegacyAuthorityAgreement,
            &RegistryCaller::LocalResidence,
            &f.reconciler,
        )
        .unwrap();
        assert_eq!(reply["gone"]["reason"], "merged");
        f.idle().await;
        let removals = f.calls("flow.instance.remove");
        assert_eq!(removals.len(), expected.len());
        assert!(removals
            .iter()
            .all(|call| call["params"]["agent_id"] == source));
        assert_eq!(removed_flow_packages(&removals), expected);
        for package in &expected {
            f.assert_removed(package, &source);
        }
        assert!(f.store.flow_instances(Some(&target)).unwrap().is_empty());
        assert_eq!(f.calls("flow.instance.ensure"), ensures);
        dispatch_with_reconciler(
            OP_MERGE,
            json!({"agent_id": source, "into_agent_id": target}),
            &f.store,
            &DisabledWorkspaceAuthority,
            &LegacyAuthorityAgreement,
            &RegistryCaller::LocalResidence,
            &f.reconciler,
        )
        .unwrap();
        f.idle().await;
        assert_eq!(f.calls("flow.instance.remove"), removals);
    }

    fn confirmed_flow_packages(store: &AlfonsoCoreStore, agent: &str) -> BTreeSet<String> {
        // The built-in Alfonso persona compiled into prefrontal declares its own
        // flow packages, so an agent can hold more confirmed instances than the
        // two this fixture installs.
        store
            .flow_instances(Some(agent))
            .unwrap()
            .into_iter()
            .filter(|row| row.confirmed_version.is_some())
            .map(|row| row.package)
            .collect()
    }

    fn removed_flow_packages(calls: &[Value]) -> BTreeSet<String> {
        calls
            .iter()
            .map(|call| call["params"]["package"].as_str().unwrap().to_owned())
            .collect()
    }

    #[test]
    fn identity_request_payloads_are_closed_after_relay_key_extraction() {
        fn check_closed<T: DeserializeOwned>(params: &Value) {
            serde_json::from_value::<T>(params.clone()).expect("valid payload decodes");
            for key in ["unrelated", "request_key"] {
                let mut extra = params.clone();
                extra[key] = json!("not a payload member");
                assert!(serde_json::from_value::<T>(extra).is_err());
            }
        }

        fn check<T: DeserializeOwned>(mut params: Value) {
            params["callerHarness"] = json!("opencode");
            params["callerSession"] = json!("session-1");
            check_closed::<T>(&params);
            for key in ["callerHarness", "callerSession"] {
                let mut malformed = params.clone();
                malformed[key] = json!(42);
                assert!(serde_json::from_value::<T>(malformed).is_err());
            }
        }
        check::<CreateRequest>(
            json!({"role":"assistant","name":"Alpha","tag":"tag","residence":{"machine_id":"local","harness":"opencode","address_json":{"version":1,"server":"server-1","session":"session-1"}}}),
        );
        check::<RenameRequest>(json!({"agent_id":"agent-1","name":"Alpha"}));
        check::<UpdateTagRequest>(json!({"agent_id":"agent-1","tag":"tag"}));
        check::<SetLabelsRequest>(json!({"agent_id":"agent-1","labels":[]}));
        check::<SetAvatarRequest>(
            json!({"agentId":"agent-1","genome":"00","type":"creature.classic"}),
        );
        check::<SetGithubIdentityRequest>(json!({"agent_id":"agent-1","github_identity":null}));
        check::<DisposeRequest>(json!({"agent_id":"agent-1"}));
        check::<MergeRequest>(json!({"agent_id":"agent-1","into_agent_id":"agent-2"}));
        let flip = json!({"agent_id":"agent-1","expected_residence_epoch":0,"mode":"forced","flip_id":"flip-1","destination":{"machine_id":"local","harness":"opencode","address_json":{"version":1,"server":"server-1","session":"session-1"}}});
        check_closed::<FlipResidenceRequest>(&flip);
        for (key, value) in [
            ("callerHarness", "opencode"),
            ("callerSession", "session-1"),
        ] {
            let mut extra = flip.clone();
            extra[key] = json!(value);
            assert!(
                serde_json::from_value::<FlipResidenceRequest>(extra).is_err(),
                "{key} is not part of a flip request"
            );
        }
    }

    pub(super) fn fresh_store() -> AlfonsoCoreStore {
        let id = NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed);
        let scratch = prefrontal_test_support::ScratchDir::new("prefrontal-machine-rebind");
        let root = scratch.path();
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            &format!("machine-rebind-{id}"),
            root.join("core.sqlite").to_string_lossy(),
        ))
        .expect("open fixture store")
        .with_test_scratch(scratch)
    }

    fn workspace_agent_params(
        store: &AlfonsoCoreStore,
        name: &str,
        workspace_id: &str,
        session: &str,
    ) -> Value {
        let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
        json!({
            "role": "workspace_head",
            "name": name,
            "tag": "workspace coordinator",
            "workspace_id": workspace_id,
            "residence": {
                "machine_id": machine_id,
                "harness": "opencode",
                "address_json": { "version": 1, "server": "local", "session": session },
            },
        })
    }

    fn create_assistant(store: &AlfonsoCoreStore, name: &str, session: &str) -> String {
        let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
        let created = dispatch(
            OP_CREATE,
            json!({
                "role": "assistant",
                "name": name,
                "tag": "test assistant",
                "residence": {
                    "machine_id": machine_id,
                    "harness": "opencode",
                    "address_json": { "version": 1, "server": "local", "session": session },
                },
            }),
            store,
        )
        .expect("create assistant");
        created["agent"]["agent_id"].as_str().unwrap().to_owned()
    }

    fn user_identity(login: &str) -> Value {
        json!({
            "kind": "user_token",
            "login": login,
            "credential_ref": format!("github_user:{login}"),
        })
    }

    fn fresh_store_with_path() -> (AlfonsoCoreStore, std::path::PathBuf) {
        let id = NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed);
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let root = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-reply-routing-{}-{nanos}-{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).expect("create fixture root");
        let path = root.join("core.sqlite");
        let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            &format!("reply-routing-{id}"),
            path.to_string_lossy(),
        ))
        .expect("open fixture store");
        (store, path)
    }

    struct RegistryActiveAgreement;

    impl AuthorityAgreement for RegistryActiveAgreement {
        fn evaluate(&self) -> AuthorityAgreementState {
            AuthorityAgreementState::RegistryActive
        }
    }

    struct InjectionFailingDriver;

    impl ResidenceDriver for InjectionFailingDriver {
        fn deliver(
            &self,
            _residence: &AgentResidence,
            _delivery: Delivery<'_>,
        ) -> Result<(), ResidenceError> {
            Err(ResidenceError::activation_gap("injection effect failed"))
        }

        fn health(&self, _residence: &AgentResidence) -> Result<(), ResidenceError> {
            Ok(())
        }

        fn materialize(&self, _residence: &AgentResidence) -> Result<(), ResidenceError> {
            Ok(())
        }

        fn drain(
            &self,
            _residence: &AgentResidence,
        ) -> Result<crate::residence::DrainResult, ResidenceError> {
            Ok(crate::residence::DrainResult {
                drained: true,
                active_run: None,
            })
        }
    }

    struct InjectionFailingEnvironment {
        driver: Arc<dyn ResidenceDriver>,
    }

    impl ResidenceEnvironment for InjectionFailingEnvironment {
        fn validate_contact(&self, _residence: &AgentResidence) -> Result<(), ResidenceError> {
            Ok(())
        }

        fn driver(&self, _harness: ResidenceHarness) -> Arc<dyn ResidenceDriver> {
            Arc::clone(&self.driver)
        }

        fn publish_quarantine(
            &self,
            _agent_id: &str,
            _flip_id: &str,
            _epoch: i64,
            _bytes: &[u8],
        ) -> Result<QuarantineRecord, ResidenceError> {
            unreachable!("delivery failure cannot publish quarantine")
        }
    }

    /// A host on which the session `session-gone` doesn't exist; every other
    /// session is healthy and idle.
    struct GoneSourceDriver;

    impl GoneSourceDriver {
        fn gone(residence: &AgentResidence) -> bool {
            residence.address_json.contains("session-gone")
        }
    }

    impl ResidenceDriver for GoneSourceDriver {
        fn deliver(
            &self,
            _residence: &AgentResidence,
            _delivery: Delivery<'_>,
        ) -> Result<(), ResidenceError> {
            Ok(())
        }

        fn health(&self, residence: &AgentResidence) -> Result<(), ResidenceError> {
            if Self::gone(residence) {
                return Err(ResidenceError::health_unreachable(
                    crate::residence::OPENCODE_SESSION_MISSING,
                ));
            }
            Ok(())
        }

        fn materialize(&self, _residence: &AgentResidence) -> Result<(), ResidenceError> {
            Ok(())
        }

        fn drain(
            &self,
            residence: &AgentResidence,
        ) -> Result<crate::residence::DrainResult, ResidenceError> {
            if Self::gone(residence) {
                return Err(ResidenceError::health_unreachable(
                    crate::residence::OPENCODE_SESSION_MISSING,
                ));
            }
            Ok(crate::residence::DrainResult {
                drained: true,
                active_run: None,
            })
        }

        fn active_run(
            &self,
            residence: &AgentResidence,
        ) -> Result<Option<crate::residence::ActiveRun>, ResidenceError> {
            if Self::gone(residence) {
                return Err(ResidenceError::health_unreachable(
                    crate::residence::OPENCODE_SESSION_MISSING,
                ));
            }
            Ok(None)
        }

        fn take_divergent_tail(
            &self,
            residence: &AgentResidence,
        ) -> Result<Option<Vec<u8>>, ResidenceError> {
            assert!(!Self::gone(residence), "a gone source has no tail to read");
            Ok(None)
        }
    }

    /// An agent whose OpenCode session was deleted can be moved onto another
    /// session with a forced flip; a graceful flip still refuses, because it
    /// promises the source was drained.
    #[test]
    fn a_forced_flip_moves_an_agent_off_a_session_that_no_longer_exists() {
        for mode in ["graceful", "forced"] {
            let store = fresh_store();
            let agent_id = create_assistant(&store, "ORCHARD", "session-gone");
            store.insert_activation_marker_for_test(1).unwrap();
            let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
            let environment = InjectionFailingEnvironment {
                driver: Arc::new(GoneSourceDriver),
            };
            let flip = |mode: &str, flip_id: &str| {
                dispatch_with_residence(
                    OP_FLIP_RESIDENCE,
                    json!({
                        "agent_id": agent_id,
                        // A newly created agent's residence starts at epoch 0.
                        "expected_residence_epoch": 0,
                        "mode": mode,
                        "flip_id": flip_id,
                        "destination": {
                            "machine_id": machine_id,
                            "harness": "opencode",
                            "address_json": {"version": 1, "server": "local", "session": "session-new"},
                        },
                    }),
                    &store,
                    &DisabledWorkspaceAuthority,
                    &RegistryActiveAgreement,
                    &environment,
                    &RegistryCaller::ScopedAgent(agent_id.clone()),
                )
            };
            let result = flip(mode, &format!("flip-{mode}"));
            let residence = store
                .get_agent_row(&agent_id)
                .unwrap()
                .and_then(|row| row.residence)
                .unwrap();
            if mode == "forced" {
                // Past the source checks the move takes Entorhinal's claim, which
                // this test has no service for. Without the fix it stops earlier,
                // on the gone source (`health_unreachable`).
                match result {
                    Ok(reply) => assert_eq!(reply["phase"], "completed"),
                    Err(error) => assert_eq!(error.code, "agent_claim_unavailable"),
                }
            } else {
                result.expect_err("a graceful flip needs a drained source");
                assert!(
                    residence.address_json.contains("session-gone"),
                    "{}",
                    residence.address_json
                );
            }
        }
    }

    #[test]
    fn malformed_peer_envelope_is_a_terminal_typed_refusal() {
        let store = fresh_store();
        let recipient_agent_id = create_assistant(&store, "WILLOW", "session-willow");
        store.insert_activation_marker_for_test(1).unwrap();
        let environment = InjectionFailingEnvironment {
            driver: Arc::new(InjectionFailingDriver),
        };

        let error = dispatch_with_residence(
            OP_DELIVER,
            json!({
                "agent_id": recipient_agent_id,
                "delivery_id": "pm_malformed_sender",
                "body": {
                    "kind": "peer_message",
                    "content": "missing sender identity"
                },
                "urgency": "normal"
            }),
            &store,
            &DisabledWorkspaceAuthority,
            &RegistryActiveAgreement,
            &environment,
            &RegistryCaller::Unauthenticated,
        )
        .expect_err("a malformed peer envelope must be refused before delivery");

        assert_eq!(error.code, "peer_delivery_refused");
        assert!(error.message.contains("peer-message-sender-unstamped"));
        assert_ne!(error.code, "transient_storage_failure");
    }

    #[test]
    fn peer_acceptance_never_calls_the_injection_driver() {
        let store = fresh_store();
        let sender_agent_id = create_assistant(&store, "MC", "session-mc");
        let recipient_agent_id = create_assistant(&store, "WILLOW", "session-willow");
        store.insert_activation_marker_for_test(1).unwrap();
        let environment = InjectionFailingEnvironment {
            driver: Arc::new(InjectionFailingDriver),
        };

        let reply = dispatch_with_residence(
            OP_DELIVER,
            json!({
                "agent_id": recipient_agent_id,
                "delivery_id": "pm_injection_failure",
                "body": {
                    "kind": "peer_message",
                    "from_agent": "MC",
                    "content": "survive a missed injection"
                },
                "urgency": "normal"
            }),
            &store,
            &DisabledWorkspaceAuthority,
            &RegistryActiveAgreement,
            &environment,
            &RegistryCaller::Unauthenticated,
        )
        .expect("acceptance queues without calling the failing residence driver");
        assert_eq!(reply["disposition"], "queued");

        let inbox = store
            .list_inbox_for_recipient(
                &ListInboxInput {
                    to_session_id: "session-willow".to_owned(),
                    to_directory: String::new(),
                    limit: None,
                    offset: None,
                },
                "recipient-project",
                &PeerInboxRecipient {
                    agent_id: recipient_agent_id.clone(),
                    name: "WILLOW".to_owned(),
                },
            )
            .unwrap();
        assert_eq!(inbox.messages.len(), 1);
        assert_eq!(inbox.messages[0].id, "pm_injection_failure");
        assert_eq!(inbox.messages[0].body, "survive a missed injection");
        assert_eq!(inbox.messages[0].delivered_at, None);
        let prepared = store
            .list_agent_deliveries_by_state(Some(&recipient_agent_id), "accepted_queued")
            .unwrap();
        assert_eq!(prepared.len(), 1);
        assert_eq!(
            prepared[0].sender_agent_id.as_deref(),
            Some(sender_agent_id.as_str())
        );
    }

    #[test]
    fn stamped_reply_prefers_rotated_agent_while_prestamp_is_honestly_external() {
        let (store, path) = fresh_store_with_path();
        let created = dispatch(
            OP_CREATE,
            workspace_agent_params(&store, "Stamped Sender", "workspace-reply", "sender-before"),
            &store,
        )
        .unwrap();
        let sender_agent_id = created["agent"]["agent_id"].as_str().unwrap();
        let connection = Connection::open(&path).unwrap();
        for (message_id, stamp) in [("pm-stamped", Some(sender_agent_id)), ("pm-prestamp", None)] {
            connection
                .execute(
                    "INSERT INTO peer_messages(
                        id,from_name,from_session_id,from_harness,to_name,to_session_id,
                        to_harness,to_directory,body,urgency,created_at,attempts,
                        recipient_origin_dir,recipient_project_id,recipient_project_id_provisional,
                        recipient_project_id_provisional_since,sender_agent_id
                     ) VALUES (?1,'Sender','sender-before','opencode','Recipient','recipient',
                        'opencode','/recipient','hello','normal',1,0,'/recipient','project-reply',0,NULL,?2)",
                    params![message_id, stamp],
                )
                .unwrap();
        }
        connection
            .execute(
                "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
                params![
                    sender_agent_id,
                    r#"{"server":"server-1","session":"sender-after","version":1}"#,
                ],
            )
            .unwrap();

        assert_eq!(
            resolve_reply_recipient(&store, "project-reply", "pm-stamped").unwrap(),
            ReplyRecipient::Agent {
                agent_id: sender_agent_id.to_string(),
                identity: Some(RoomIdentity::new("opencode", "sender-after")),
            }
        );
        assert_eq!(
            resolve_reply_recipient(&store, "project-reply", "pm-prestamp").unwrap(),
            ReplyRecipient::External {
                identity: RoomIdentity::new("opencode", "sender-before"),
            }
        );
    }

    #[test]
    fn unstamped_reply_with_null_recipient_agent_resolves_sender_session() {
        let (store, path) = fresh_store_with_path();
        let sender_agent_id = create_assistant(&store, "Sender", "ses_Example0000000000000000001");
        let connection = Connection::open(&path).unwrap();
        // Hand-healed external inbox rows can retain both NULL agent stamps. Reply
        // routing still follows the original sender session, never the recipient.
        connection
            .execute(
                "INSERT INTO peer_messages(
                    id,from_name,from_session_id,from_harness,to_name,to_session_id,
                    to_harness,to_directory,body,urgency,created_at,attempts,
                    recipient_origin_dir,recipient_project_id,recipient_project_id_provisional,
                    recipient_project_id_provisional_since,sender_agent_id,recipient_agent_id
                 ) VALUES ('pm_unstamped_sender','Sender',?1,'opencode','Recipient',?2,'opencode',
                    '/Users/example/projects/sample-app','question','medium',1,0,
                    '/Users/example/projects/sample-app',?3,0,NULL,NULL,NULL)",
                params![
                    "ses_Example0000000000000000001",
                    "ses_Example0000000000000000002",
                    "pj-0000000000000101",
                ],
            )
            .unwrap();

        assert_eq!(
            resolve_reply_recipient(&store, "pj-0000000000000101", "pm_unstamped_sender",).unwrap(),
            ReplyRecipient::Agent {
                agent_id: sender_agent_id,
                identity: Some(RoomIdentity::new(
                    "opencode",
                    "ses_Example0000000000000000001",
                )),
            }
        );
    }

    #[test]
    fn claimable_names_resolve_through_the_shared_normalization_pipeline() {
        let store = fresh_store();
        for (index, raw) in ["Alpha", "  Caf\u{e9}  ", "Stra\u{00df}e"]
            .iter()
            .enumerate()
        {
            let created = dispatch(
                OP_CREATE,
                workspace_agent_params(
                    &store,
                    raw,
                    "workspace-normalize",
                    &format!("session-{index}"),
                ),
                &store,
            )
            .expect("claimable name creates");
            let resolved = dispatch(
                OP_RESOLVE_NAME,
                json!({ "name": raw, "workspace_id": "workspace-normalize" }),
                &store,
            )
            .expect("claimable name resolves");
            assert_eq!(resolved["agent_id"], created["agent"]["agent_id"]);
            assert!(resolved.get("digest").is_some());
        }
    }

    #[test]
    fn resolve_name_reaches_foreign_ambiguity_and_qualified_pins() {
        let store = fresh_store();
        let left = dispatch(
            OP_CREATE,
            workspace_agent_params(&store, "Shared", "workspace-left", "left-session"),
            &store,
        )
        .unwrap();
        dispatch(
            OP_CREATE,
            workspace_agent_params(&store, "shared", "workspace-right", "right-session"),
            &store,
        )
        .unwrap();

        let ambiguous = dispatch(
            OP_RESOLVE_NAME,
            json!({ "name": "SHARED", "workspace_id": "workspace-caller" }),
            &store,
        )
        .unwrap();
        assert_eq!(ambiguous["refused"]["code"], "name_ambiguous");
        assert_eq!(
            ambiguous["refused"]["details"]["candidates"],
            json!(["workspace-left/Shared", "workspace-right/shared"])
        );

        let qualified = dispatch(
            OP_RESOLVE_NAME,
            json!({ "name": "workspace-left/SHARED" }),
            &store,
        )
        .unwrap();
        assert_eq!(qualified["agent_id"], left["agent"]["agent_id"]);

        let unknown = dispatch(
            OP_RESOLVE_NAME,
            json!({ "name": "workspace-missing/SHARED" }),
            &store,
        )
        .unwrap();
        assert_eq!(unknown["refused"]["code"], "name_unknown");
    }

    #[test]
    fn resolve_name_scopes_heads_without_stored_workspace_by_project_placement() {
        use prefrontal_core_store::agent_identity_replica::{
            IdentityAgent, IdentityClaim, IdentitySnapshot, Placement, PlacementSnapshot,
        };
        // Entorhinal stores no workspace on heads: a head's workspace, and its
        // name namespace, is its project's placement.
        let store = fresh_store();
        store
            .replace_agent_placement(&PlacementSnapshot {
                watermark: "projects:1".into(),
                last_success_ms: 1,
                lag_ms: 0,
                projects: [("p-left", "workspace-left"), ("p-right", "workspace-right")]
                    .into_iter()
                    .map(|(project, workspace)| Placement {
                        rootless: false,
                        project_id: project.into(),
                        workspace_id: Some(workspace.into()),
                        roots: vec![format!("/{project}")],
                    })
                    .collect(),
            })
            .unwrap();
        let head = |id: &str, name: &str, project: &str| IdentityAgent {
            agent_id: id.into(),
            name: name.into(),
            name_version: 1,
            name_normalization_version: 1,
            tag: "tag".into(),
            labels: vec![],
            role: AgentRole::Head,
            project_id: Some(project.into()),
            workspace_id: None,
            avatar: None,
            github_identity: None,
            status: "live".into(),
            merged_into: None,
            supervisor_agent_id: None,
            request_key: None,
            created_at_ms: 1,
            updated_at_ms: 2,
            terminal_at_ms: None,
            agent_generation: 1,
        };
        let claim = |claim_id: i64, id: &str, name: &str, workspace: &str| IdentityClaim {
            claim_id,
            agent_id: id.into(),
            namespace_kind: "workspace".into(),
            namespace_key: workspace.into(),
            normalized_name: name.to_lowercase(),
            name_normalization_version: 1,
            display_name: name.into(),
            claimed_at_ms: 1,
            released_at_ms: None,
        };
        let epoch = store.begin_agent_identity_sync("resolve-test").unwrap();
        store
            .replace_agent_identity_snapshot(
                &IdentitySnapshot {
                    incarnation: "0123456789abcdef".into(),
                    generation: 10,
                    agents: vec![
                        head("agent_left", "Shared", "p-left"),
                        head("agent_right", "Shared", "p-right"),
                    ],
                    claims: vec![
                        claim(1, "agent_left", "Shared", "workspace-left"),
                        claim(2, "agent_right", "Shared", "workspace-right"),
                    ],
                },
                epoch,
                3,
            )
            .unwrap();
        store.activate_agent_identity_replica(4).unwrap();
        assert_eq!(
            store
                .get_agent_row("agent_left")
                .unwrap()
                .unwrap()
                .workspace_id,
            None
        );

        let qualified = dispatch(
            OP_RESOLVE_NAME,
            json!({ "name": "workspace-left/SHARED" }),
            &store,
        )
        .unwrap();
        assert_eq!(qualified["agent_id"], "agent_left");
        let scoped = dispatch(
            OP_RESOLVE_NAME,
            json!({ "name": "shared", "workspace_id": "workspace-right" }),
            &store,
        )
        .unwrap();
        assert_eq!(scoped["agent_id"], "agent_right");
        let ambiguous = dispatch(
            OP_RESOLVE_NAME,
            json!({ "name": "SHARED", "workspace_id": "workspace-caller" }),
            &store,
        )
        .unwrap();
        assert_eq!(
            ambiguous["refused"]["details"]["candidates"],
            json!(["workspace-left/Shared", "workspace-right/Shared"])
        );
    }

    #[test]
    fn github_identity_binding_authority_gate_rejects_foreign_agent_mutation_proof() {
        let store = fresh_store();
        let target_agent_id = create_assistant(&store, "Target", "target-session");
        create_assistant(&store, "Caller", "caller-session");

        let refusal = dispatch(
            OP_SET_GITHUB_IDENTITY,
            json!({
                "agent_id": target_agent_id,
                "github_identity": user_identity("foreign"),
                "callerHarness": "opencode",
                "callerSession": "caller-session",
            }),
            &store,
        )
        .expect_err("a different agent cannot reassign the target identity");
        assert_eq!(refusal.code, "identity_conflict");

        let unchanged = dispatch(
            OP_GITHUB_IDENTITY,
            json!({ "agent_id": target_agent_id }),
            &store,
        )
        .unwrap();
        assert_eq!(unchanged["github_identity"], Value::Null);
    }

    #[test]
    fn github_identity_binding_allows_target_agents_own_residence() {
        let store = fresh_store();
        let target_agent_id = create_assistant(&store, "Target", "target-session");

        let bound = dispatch(
            OP_SET_GITHUB_IDENTITY,
            json!({
                "agent_id": target_agent_id,
                "github_identity": user_identity("self"),
                "callerHarness": "opencode",
                "callerSession": "target-session",
            }),
            &store,
        )
        .expect("an agent may bind its own GitHub identity");
        assert_eq!(bound["github_identity"]["login"], "self");
    }

    #[test]
    fn github_identity_binding_allows_operator_route() {
        let store = fresh_store();
        let target_agent_id = create_assistant(&store, "Target", "target-session");

        let binding = json!({
            "agent_id": target_agent_id,
            "github_identity": user_identity("operator-bound"),
        });
        let bound = dispatch_with_environment_impl(
            OP_SET_GITHUB_IDENTITY,
            binding,
            &store,
            &DisabledWorkspaceAuthority,
            &ReplicaAuthorityAgreement,
            None,
            &RegistryCaller::Operator,
            None,
        )
        .expect("the operator route may bind any agent GitHub identity");
        assert_eq!(bound["github_identity"]["login"], "operator-bound");
    }

    #[test]
    fn machine_rebind_requires_primary_session_evidence() {
        let store = fresh_store();
        assert_eq!(
            require_primary_operator(&store, Some("foreign"))
                .expect_err("unregistered session refuses")
                .code,
            "unauthorized"
        );

        store
            .seed_board_boot_agent_for_tests("agent_operator", "operator", AgentRole::Head)
            .unwrap();
        require_primary_operator(&store, Some("operator"))
            .expect("current head may repair machine trust");
        assert!(operations()
            .iter()
            .any(|operation| operation.name == OP_REBIND_MACHINE));
    }

    #[test]
    fn residence_owner_never_reports_a_blank_session() {
        let store = fresh_store();
        let agent_id = create_assistant(&store, "Blank", "real-session");
        let mut row = store.get_agent_row(&agent_id).unwrap().unwrap();
        let mut address: Value =
            serde_json::from_str(&row.residence.as_ref().unwrap().address_json).unwrap();
        address["session"] = json!("   ");
        row.residence.as_mut().unwrap().address_json = address.to_string();
        assert_eq!(
            residence_owner(&row),
            None,
            "a whitespace-only session reads as no session"
        );
    }

    #[test]
    fn residence_identity_requires_a_live_residence() {
        let store = fresh_store();
        let agent_id = create_assistant(&store, "Moving", "moving-session");
        let row = store.get_agent_row(&agent_id).unwrap().unwrap();
        let live = residence_identity(row.residence.as_ref().unwrap())
            .expect("a Live residence has an identity");
        assert_eq!(live, RoomIdentity::new("opencode", "moving-session"));
        let mut migrating = row.residence.clone().unwrap();
        migrating.state = ResidenceState::Migrating;
        assert_eq!(
            residence_identity(&migrating),
            None,
            "a non-Live residence has no delivery identity"
        );
    }

    #[test]
    fn primary_operator_gate_authorizes_a_current_pi_head() {
        let store = fresh_store();
        let agent_id = "agent_pi_head";
        store
            .seed_board_boot_agent_for_tests(agent_id, "pi-session", AgentRole::Head)
            .unwrap();
        // Flip the stored residence to Pi: the address must take the Pi plugin
        // shape too, or row validation refuses the read. `json!` emits keys in
        // sorted order, which is the canonical spelling the store requires.
        store.with_board_write_for_test(|conn| conn.execute(
                "UPDATE agent SET residence_harness='pi',residence_address_json=?2 WHERE agent_id=?1",
                params![
                    agent_id,
                    json!({
                        "v": 1,
                        "route": "pi_plugin",
                        "session": "pi-session",
                        "registration_id": "reg-test-1",
                        "project_root": "/work/test",
                        "connection_epoch": 0,
                        "generation": 1,
                    })
                    .to_string()
                ],
            ))
            .unwrap();
        assert_eq!(
            store
                .get_agent_row(agent_id)
                .unwrap()
                .unwrap()
                .residence
                .as_ref()
                .unwrap()
                .harness,
            ResidenceHarness::Pi
        );
        require_primary_operator(&store, Some("pi-session"))
            .expect("the current Pi head is authorized without a board row");
    }

    fn post_test_status(store: &AlfonsoCoreStore, owner: &RoomIdentity) -> String {
        use prefrontal_core::rooms::{BoardPostInput, BoardWriteLane};

        let outcome = store
            .board_owner_post(
                owner,
                &BoardPostInput {
                    lane: BoardWriteLane::Status,
                    block_type: Some("status".into()),
                    rev: None,
                    props: Some(json!({"text":"Working"})),
                    text: None,
                    block_id: Some("status.main".into()),
                    send_id: "status".into(),
                    now: Some(1),
                },
            )
            .unwrap();
        outcome["blockId"].as_str().unwrap().to_owned()
    }

    #[test]
    fn primary_operator_gate_does_not_decode_board_blocks() {
        let store = fresh_store();
        let agent = "agent_primary";
        let owner = RoomIdentity::new("opencode", "primary-with-history");
        store
            .seed_board_agent_for_tests(agent, &owner, AgentRole::Head)
            .unwrap();
        assert!(is_primary_board_session(&store, Some(&owner.session_id)));
        let block_id = post_test_status(&store, &owner);
        // A malformed status prevents rendering the board but must not affect authorization.
        let corrupted = store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE board_block SET props='not-json' WHERE agent=?1 AND block_id=?2",
                    params![agent, block_id],
                )
            })
            .unwrap();
        assert_eq!(corrupted, 1);
        assert!(store.board_agent_state(agent, &Default::default()).is_err());
        assert!(is_primary_board_session(&store, Some(&owner.session_id)));
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE agent SET role='assistant', project_id=NULL WHERE agent_id=?1",
                    [agent],
                )
            })
            .unwrap();
        assert!(!is_primary_board_session(&store, Some(&owner.session_id)));
    }

    #[test]
    fn primary_operator_gate_follows_head_residence_not_board_content() {
        use prefrontal_core::rooms::BoardRetireInput;

        let store = fresh_store();
        let agent = "agent_primary";
        let owner = RoomIdentity::new("opencode", "old-primary");
        store
            .seed_board_agent_for_tests(agent, &owner, AgentRole::Head)
            .unwrap();
        let block_id = post_test_status(&store, &owner);
        store
            .board_owner_retire(
                &owner,
                &BoardRetireInput {
                    block_id,
                    send_id: "retire-status".into(),
                    now: Some(2),
                },
            )
            .unwrap();
        assert!(is_primary_board_session(&store, Some(&owner.session_id)));

        store.with_board_write_for_test(|conn| conn.execute(
            "UPDATE agent SET residence_address_json=?2, residence_epoch=2 WHERE agent_id=?1",
            params![agent, json!({"version":1,"server":"server","session":"new-primary"}).to_string()],
        )).unwrap();
        assert!(!is_primary_board_session(&store, Some(&owner.session_id)));
        assert!(is_primary_board_session(&store, Some("new-primary")));
        assert!(!is_primary_board_session(&store, None));
        assert!(!is_primary_board_session(&store, Some("")));
        assert!(!is_primary_board_session(&store, Some("missing")));
    }

    #[test]
    fn primary_operator_gate_fails_closed_when_a_session_is_ambiguous() {
        let store = fresh_store();
        // Two live agents claim one session. The gate cannot attribute the
        // caller even though one of the live agents is a Head.
        store
            .seed_board_boot_agent_for_tests("agent_primary", "shared-session", AgentRole::Head)
            .unwrap();
        assert!(require_primary_operator(&store, Some("shared-session")).is_ok());
        create_assistant(&store, "Second", "shared-session");
        assert!(
            require_primary_operator(&store, Some("shared-session")).is_err(),
            "an ambiguous session cannot borrow a Head's authority"
        );
    }

    #[test]
    fn flip_from_a_sourceless_record_names_the_flip_operation() {
        let (store, path) = fresh_store_with_path();
        let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
        let agent_id = create_assistant(&store, "Dormant", "dormant-session");
        // A dormant agent holds no residence, so a recorded flip for it has no
        // source. The replay gate must name the flip operation, not machine
        // rebinding.
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE agent SET residence_machine_id=NULL,residence_harness=NULL,residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id=?1",
                params![agent_id],
            )
            .unwrap();
        store
            .begin_residence_flip(&NewResidenceFlip {
                agent_id: agent_id.clone(),
                flip_id: "flip-sourceless".to_owned(),
                canonical_input_hash: "ab".repeat(32),
                expected_residence_epoch: 0,
                expected_machine_id: None,
                expected_harness: None,
                destination: AgentResidence {
                    machine_id: machine_id.clone(),
                    harness: ResidenceHarness::OpenCode,
                    address_json: json!({"version":1,"server":"local","session":"new-session"})
                        .to_string(),
                    epoch: 1,
                    state: ResidenceState::Live,
                },
                mode: "graceful".to_owned(),
                started_at_ms: 1,
            })
            .unwrap();
        let refusal = dispatch_with_environment_impl(
            OP_FLIP_RESIDENCE,
            json!({
                "agent_id": agent_id,
                "expected_residence_epoch": 0,
                "destination": {
                    "machine_id": machine_id,
                    "harness": "opencode",
                    "address_json": {"version":1,"server":"local","session":"new-session"},
                },
                "mode": "graceful",
                "flip_id": "flip-sourceless",
            }),
            &store,
            &DisabledWorkspaceAuthority,
            &ReplicaAuthorityAgreement,
            None,
            &RegistryCaller::Unauthenticated,
            None,
        )
        .expect_err("an unauthenticated caller cannot replay a sourceless flip");
        assert_eq!(refusal.code, "identity_conflict");
        assert_eq!(
            refusal.message,
            format!("only the operator or agent {agent_id}'s own session can move its residence (agent.flip_residence); this caller is neither")
        );
    }

    fn assistant_create_params(store: &AlfonsoCoreStore, session: &str) -> Value {
        let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
        json!({
            "role": "assistant",
            "name": "Created Assistant",
            "tag": "test assistant",
            "residence": {
                "machine_id": machine_id,
                "harness": "opencode",
                "address_json": { "version": 1, "server": "local", "session": session },
            },
        })
    }

    fn with_caller(mut params: Value, harness: &str, session: &str) -> Value {
        params["callerHarness"] = json!(harness);
        params["callerSession"] = json!(session);
        params
    }

    #[test]
    fn agent_create_project_taken_preserves_original() {
        let store = fresh_store();
        let mut params = assistant_create_params(&store, "first-head");
        params["role"] = json!("head");
        params["project_id"] = json!("0123456789abcdef0123456789abcdef");
        struct Authority;
        impl WorkspaceAuthority for Authority {
            fn resolve_project(&self, _: &str) -> WorkspaceAuthorityOutcome {
                WorkspaceAuthorityOutcome::Resolved {
                    workspace_id: "workspace-test".into(),
                }
            }
        }
        params["name"] = json!("First Head");
        let first = dispatch_with_authorities(
            OP_CREATE,
            params.clone(),
            &store,
            &Authority,
            &LegacyAuthorityAgreement,
        )
        .unwrap();
        let agent_id = first["agent"]["agent_id"].as_str().unwrap();
        let original = store.get_agent_row(agent_id).unwrap().unwrap();
        params["name"] = json!("Second Head");
        params["residence"]["address_json"]["session"] = json!("second-head");
        let error = dispatch_with_authorities(
            OP_CREATE,
            params.clone(),
            &store,
            &Authority,
            &LegacyAuthorityAgreement,
        )
        .unwrap_err();
        assert_eq!(error.code, "agent_project_taken");
        assert!(error
            .message
            .contains(params["project_id"].as_str().unwrap()));
        assert!(error.message.contains(agent_id));
        assert!(error.message.contains("First Head"));
        assert_eq!(store.get_agent_row(agent_id).unwrap().unwrap(), original);
    }

    #[test]
    fn create_caller_gate_accepts_self_registration_and_strips_caller_fields() {
        let store = fresh_store();
        let mut params = with_caller(
            assistant_create_params(&store, "self-session"),
            "opencode",
            "self-session",
        );
        let authority = authorize_create_caller(&RegistryCaller::LocalResidence, &mut params)
            .expect("a session may register its own residence");
        assert_eq!(authority, CreateCallerAuthority::SelfRegistration);
        assert!(params.get("callerHarness").is_none());
        assert!(params.get("callerSession").is_none());
        // The stripped params decode through the closed create request.
        dispatch(OP_CREATE, params, &store).expect("self-registered create writes the row");
    }

    #[test]
    fn create_caller_gate_refuses_another_sessions_residence() {
        let store = fresh_store();
        let mut params = with_caller(
            assistant_create_params(&store, "victim-session"),
            "opencode",
            "attacker-session",
        );
        let refusal = authorize_create_caller(&RegistryCaller::LocalResidence, &mut params)
            .expect_err("a non-operator cannot register another session's residence");
        assert_eq!(refusal.code, "identity_conflict");

        // A matching session under a different harness is still another residence.
        let mut cross_harness = with_caller(
            assistant_create_params(&store, "victim-session"),
            "pi",
            "victim-session",
        );
        assert_eq!(
            authorize_create_caller(&RegistryCaller::LocalResidence, &mut cross_harness)
                .expect_err("harness must match too")
                .code,
            "identity_conflict"
        );

        let mut anonymous = assistant_create_params(&store, "victim-session");
        assert_eq!(
            authorize_create_caller(&RegistryCaller::LocalResidence, &mut anonymous)
                .expect_err("no caller identity fails closed")
                .code,
            "identity_conflict"
        );
    }

    #[test]
    fn create_caller_gate_accepts_operator_route_for_another_session() {
        let store = fresh_store();
        store
            .seed_board_boot_agent_for_tests("agent_operator", "operator", AgentRole::Head)
            .unwrap();
        let mut params = with_caller(
            assistant_create_params(&store, "new-head-session"),
            "opencode",
            "operator",
        );
        let authority = authorize_create_caller(&RegistryCaller::Operator, &mut params)
            .expect("the operator route may register any residence");
        assert_eq!(authority, CreateCallerAuthority::Operator);
        dispatch(OP_CREATE, params, &store).expect("operator create writes the row");
    }
}
