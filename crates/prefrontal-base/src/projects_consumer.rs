//! Soft outbound consumer for the ck-projects registry (module_id "ck-projects").
//!
//! Existing best-effort callers retain their behavior on a resolve miss or
//! outage. Admission callers use the separate tri-state authority API so an
//! outage cannot masquerade as a positive not-a-project reply. No launch policy
//! is applied here. Connections open lazily and retry after failures.
//!
//! Ops (request shape {method, params}):
//!   - resolve {canonicalRoot} -> {projectId, workspaceId, via, gone, generation}
//!     Used both to stamp a new origin and to re-check a provisional id stamped
//!     earlier, by resolving that row's origin again and comparing the ids.
//!   - enumerate {} -> registered-project census
//!
//! The registry has no per-call derived-root-parent registration: a derived
//! parent is a `derivedRootParents` field of its one-time `register` call, so
//! this consumer never sends one.

use arc_swap::ArcSwap;
use cortexkit_project_identity::{
    EnumerateParams, EnumerateReply, Outcome, Presence, Request, ResolveParams, ResolveReply, Via,
};
use futures_util::future::Shared;
use futures_util::FutureExt;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::future::Future;
use std::hash::Hash;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

pub use crate::disk_truth::derive_project_id;
use crate::disk_truth::{canonical_project_query, CanonicalProjectQueryError};
use crate::peer_presence::{ClientLease, LazyClient, PeerPresence, PeerVerdict};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::BindIdentity;
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex};
use tokio::time::Instant;

const PROJECTS_MODULE_ID: &str = "entorhinal";
// The resolve wire names below are quoted from the producer, entorhinal, at
// commit 46520104502b3babfe505b93300500da2408bc51, not from this repository's
// own manifest: a manifest checked only against itself once pinned a request
// shape entorhinal never served.
//
// crates/entorhinal-module/src/main.rs:221
//     "resolve" => self.resolve(request.params),
const RESOLVE_OP: &str = "resolve";
// The required resolve parameter: the directory to resolve. Bound admission
// may additionally send `executionBinding`; legacy callers send only this key.
// crates/entorhinal-module/src/main.rs:554-557
//     struct ResolveParams {
//         #[serde(rename = "canonicalRoot", alias = "canonical_root")]
//         canonical_root: String,
//     }
const RESOLVE_PARAM_CANONICAL_ROOT: &str = "canonicalRoot";
const ENUMERATE_OP: &str = "enumerate";
pub const PROJECTS_CONSUMER_TIMEOUT: Duration = Duration::from_secs(3);
/// A resolve against a module the daemon does not know burns its whole budget:
/// the subc client retries the refused route.open until its deadline. One
/// quarter of a stamp's budget is therefore withheld from the resolve so the
/// catalog probe that follows a failure still has time to answer.
const REGISTRY_PROBE_SHARE_DIVISOR: u32 = 4;

/// Persisted module_config block for the projects registry. Default DISABLED:
/// existing best-effort callers retain their behavior when the connection is
/// disabled or unreachable. The admission API instead reports unavailable,
/// leaving launch policy to its caller.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectsRegistryConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Path to the SEPARATE subc connection file for the ck-projects daemon.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
}

impl ProjectsRegistryConfig {
    /// Resolve the process-wide registry mode before HELLO. The same value must
    /// govern capability admission and registry calls for this process lifetime.
    pub fn from_startup_env(connection_file: &Path) -> Self {
        let enabled = !std::env::var("PREFRONTAL_CORE_PROJECTS_REGISTRY")
            .is_ok_and(|value| value == "disabled");
        Self {
            enabled,
            connection: enabled.then(|| connection_file.to_string_lossy().into_owned()),
        }
    }

    /// Parse from a raw module_config value_json blob. Unknown keys are ignored
    /// (forward-compatible); a missing or unparseable blob leaves the disabled
    /// default so boot never fails on a bad config row.
    ///
    /// The persisted row may wrap the config in a `projectsRegistry` envelope:
    /// the set op historically stored its request params verbatim, and serde
    /// silently ignoring that wrapper key would parse an ENABLED config into the
    /// disabled default on every restart. Descend into the envelope when present.
    pub fn from_json(raw: &str) -> Self {
        serde_json::from_str::<Value>(raw)
            .ok()
            .and_then(|v| {
                let config = v.get("projectsRegistry").unwrap_or(&v);
                serde_json::from_value::<Self>(config.clone()).ok()
            })
            .unwrap_or_default()
    }
}

/// Caller-owned budget for one or more registry requests. Cloning the context
/// preserves its absolute deadline, so all acquisitions from one write share
/// the same three-second budget instead of receiving a timeout each.
#[derive(Debug, Clone)]
pub struct ProjectDeadlineContext {
    deadline: Instant,
}

impl ProjectDeadlineContext {
    /// Start the standard consumer budget.
    pub fn new() -> Self {
        Self::with_timeout(PROJECTS_CONSUMER_TIMEOUT)
    }

    /// Construct a context with a smaller test or caller-specific budget.
    pub fn with_timeout(timeout: Duration) -> Self {
        Self {
            deadline: Instant::now() + timeout,
        }
    }

    /// Return the budget remaining for the next connection or resolve attempt.
    ///
    /// An exactly spent budget counts as expired. `checked_duration_since`
    /// returns zero rather than `None` at the deadline instant, and a zero
    /// `tokio::time::timeout` still lets an already-ready future through, so a
    /// zero budget would quietly allow one more request.
    pub fn remaining(&self) -> Option<Duration> {
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
    }

    pub fn is_expired(&self) -> bool {
        self.remaining().is_none()
    }

    /// A context ending early enough that the rest of this budget is left over
    /// for the registry catalog probe that runs after a failed resolve.
    fn holding_back_probe_share(&self) -> Self {
        let Some(remaining) = self.remaining() else {
            return self.clone();
        };
        let held_back = remaining / REGISTRY_PROBE_SHARE_DIVISOR;
        Self {
            deadline: Instant::now() + remaining.saturating_sub(held_back),
        }
    }
}

impl Default for ProjectDeadlineContext {
    fn default() -> Self {
        Self::new()
    }
}

/// The only registry metadata that determines how an authority reply was
/// obtained. The project id itself stays opaque to this consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProjectResolveVia {
    Registered,
    Walk,
    Containment,
    Alias,
    Implicit,
}

/// Whether `project_id` is spelled as the registry's implicit,
/// directory-derived id (`pj-implicit1-<digest>`). Read only for a resolve
/// result that did not come from a registry reply
/// ([`ProjectsResolveResult::is_implicit`]).
pub fn has_implicit_project_id_spelling(project_id: &str) -> bool {
    project_id.starts_with("pj-implicit1-")
}

/// Closed reasons for an unavailable projects-registry result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnavailableCause {
    UnknownModule,
    TargetUnavailable,
    ModuleTimeout,
    Transport,
    Decode,
    Deadline,
    AuthorityError,
}

/// Typed result of the one allowed runtime project-id acquisition boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectStampOutcome {
    Resolved {
        project_id: String,
        via: ProjectResolveVia,
    },
    Unavailable {
        project_id: String,
        cause: UnavailableCause,
    },
    Disabled {
        project_id: String,
    },
    /// The daemon positively answered that the registry module is not
    /// registered right now. The stamp carries the directory-derived implicit
    /// id for callers that only need a best-effort label. Entorhinal is a
    /// required capability, so its absence is an outage (a restart or a crash)
    /// that ends when it registers again: route binds and provider
    /// registrations refuse this outcome as retryable, exactly like
    /// `Unavailable`. Binding under the implicit id would file the binding
    /// under a project id that nothing reconciles with the registered one.
    RegistryAbsent {
        project_id: String,
    },
}

/// Typed refusals that prevent a route stamp from being published.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectStampError {
    InvalidOrigin,
    OriginUnclassifiable,
    CanonicalQueryFailure,
}

impl ProjectStampError {
    /// The unclassifiable verdict is positive local evidence that the origin
    /// directory is absent. The registry's implicit answer still supplies an id.
    /// Unreadable or unanswerable queries and transport faults remain retryable.
    pub const fn route_bind_code(self) -> &'static str {
        match self {
            Self::InvalidOrigin => "project_origin_invalid",
            Self::OriginUnclassifiable => "project_origin_unclassifiable",
            Self::CanonicalQueryFailure => "project_origin_query_failed",
        }
    }

    /// A stable cause label makes module stderr useful when a host retains a
    /// route binding after its worktree has been reclaimed.
    pub const fn route_bind_cause(self) -> &'static str {
        match self {
            Self::InvalidOrigin => "invalid_origin",
            Self::OriginUnclassifiable => "origin_unclassifiable",
            Self::CanonicalQueryFailure => "canonical_query_failure",
        }
    }

    /// Render the complete rejection diagnostic before the binary writes it to
    /// stderr. Keeping it here lets the library test every route-bind outcome.
    pub fn route_bind_log_line(self, origin: &Path, harness: &str, session: &str) -> String {
        format!(
            "[{PREFRONTAL_MODULE_ID}] route.bind refused origin={} harness={} session={} cause={} code={}",
            origin.display(),
            harness,
            session,
            self.route_bind_cause(),
            self.route_bind_code(),
        )
    }
}

/// Typed result of re-checking a stored provisional project id against the
/// registry. A confirmation may intentionally differ from the stored id; the
/// scheduling layer owns that mismatch decision and no replacement occurs here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectRevalidationOutcome {
    /// The registry resolved the row's origin directory, which still exists,
    /// to this id.
    Confirmed {
        project_id: String,
        via: ProjectResolveVia,
    },
    /// The row's origin directory no longer exists, either on this machine or
    /// in the registry's `gone: true` answer. Nothing can confirm the stored
    /// id, so the row stays provisional. The registry is not at fault here.
    OriginGone,
    /// The row has no usable origin directory to resolve (none stored, or an
    /// empty or relative one), so the stored id cannot be re-checked.
    NoOrigin,
    /// The origin exists but could not be read into a canonical query right
    /// now. A local, retryable fault that says nothing about the registry.
    OriginUnreadable,
    Unavailable {
        cause: UnavailableCause,
    },
    Disabled,
}

/// Stamping and revalidation send the same typed path query; neither substitutes
/// a stored project id for the directory whose current ownership is needed.
fn resolve_request(canonical_query: &str) -> Request<ResolveParams> {
    Request::new(
        RESOLVE_OP,
        ResolveParams::new(canonical_query.to_owned(), None),
    )
}

/// Build the canonical query required by the initial-stamping request. Validation
/// deliberately happens before any filesystem call so relative, empty, and
/// dependency-boundary non-UTF-8 inputs cannot be resolved against the daemon cwd.
fn canonical_query_for_origin_with(
    input_path: &Path,
    query: impl FnOnce(&Path) -> Result<String, CanonicalProjectQueryError>,
) -> Result<String, ProjectStampError> {
    // Local absence is the ground truth for a path on this machine: no registry
    // can classify a directory that does not exist here, so folding it into the
    // retryable query-failure class left every plugin instance of a reclaimed
    // worktree retrying its bind forever and throwing the refusal onto the host's
    // stderr. The terminal code lets the client park the instance and re-arm only
    // if the directory reappears; unreadable or unanswerable queries stay retryable.
    query(input_path).map_err(|error| match error {
        CanonicalProjectQueryError::InvalidOrigin => ProjectStampError::InvalidOrigin,
        CanonicalProjectQueryError::OriginUnclassifiable => ProjectStampError::OriginUnclassifiable,
        CanonicalProjectQueryError::CanonicalQueryFailure => {
            ProjectStampError::CanonicalQueryFailure
        }
    })
}

pub fn canonical_query_for_origin(input_path: &Path) -> Result<String, ProjectStampError> {
    canonical_query_for_origin_with(input_path, canonical_project_query)
}

fn stamp_input(input_path: &Path) -> Result<(String, String), ProjectStampError> {
    let canonical_query = canonical_query_for_origin(input_path)?;
    let derived_project_id = derive_project_id(&canonical_query);
    Ok((canonical_query, derived_project_id))
}

/// Map a well-formed authority module error to its closed unavailable cause.
/// Unrecognized authority errors remain generic and never supply an identity.
fn module_error_cause(code: &str) -> UnavailableCause {
    match code {
        "unknown_module" => UnavailableCause::UnknownModule,
        // The daemon's respawn-window spellings; the marker labels them as the
        // same cause so a stamp taken during a restart names the window, not
        // an authority error.
        "target_unavailable" | "module_warming" | "module_reloading" => {
            UnavailableCause::TargetUnavailable
        }
        "module_timeout" => UnavailableCause::ModuleTimeout,
        "transport" | "" => UnavailableCause::Transport,
        // Other refusal codes use the existing generic authority-error branch;
        // unfamiliar vocabulary never becomes a positive project answer.
        _ => UnavailableCause::AuthorityError,
    }
}

/// Validate the checked-in resolve-contract manifest before callers rely on it.
/// Placeholders instead of runtime values make the supported request forms
/// reviewable by their discriminants rather than by payload contents.
///
/// The expected request and reply names are the producer-quoted constants
/// above and the shared reply contract, so a
/// manifest that drifts from what entorhinal serves fails here. Both forms
/// resolve a directory: stamping sends the origin being bound, revalidation
/// sends the stored origin of the provisional row. A revalidation form that
/// sends the stored project id instead is refused, because entorhinal's
/// `resolve` rejects that parameter as invalid_params.
pub fn validate_d1_resolve_contract_manifest(manifest: &Value) -> Result<(), String> {
    let object = manifest
        .as_object()
        .ok_or_else(|| "D1 manifest must be an object".to_string())?;
    if object.len() != 6
        || !object.contains_key("schema")
        || !object.contains_key("forms")
        || !object.contains_key("reply_fields")
        || !object.contains_key("reviewed_commit")
    {
        return Err("D1 manifest has an unexpected top-level shape".to_string());
    }
    if object.get("schema").and_then(Value::as_str) != Some("d1-resolve-contract-v3") {
        return Err("D1 manifest has an unsupported schema".to_string());
    }
    if object
        .get("reviewed_commit")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        return Err("D1 manifest requires a reviewed commit".to_string());
    }
    let reply_fields = json!([
        "projectId",
        "via",
        "gone",
        "workspaceRoot",
        "canonicalRoot",
        "roots",
        "matchedRoot",
        "sourceRoot",
        "rootRecords",
        "bindingStatus"
    ]);
    if object.get("reply_fields") != Some(&reply_fields) {
        return Err(
            "D1 manifest reply fields do not match the producer's resolve reply".to_string(),
        );
    }
    if object.get("optional_request_fields") != Some(&json!(["executionBinding"]))
        || object.get("root_record_fields")
            != Some(&json!([
                "root",
                "remotes",
                "identity",
                "incarnation",
                "registrationEpoch",
                "approval"
            ]))
    {
        return Err("D1 manifest binding fields do not match the producer".to_string());
    }
    let forms = object
        .get("forms")
        .and_then(Value::as_array)
        .ok_or_else(|| "D1 manifest forms must be an array".to_string())?;
    if forms.len() != 2 {
        return Err("D1 manifest must declare exactly two resolve forms".to_string());
    }

    let initial = json!({
        "method": RESOLVE_OP,
        "params": {
            RESOLVE_PARAM_CANONICAL_ROOT: "${canonical_query}",
        },
    });
    let revalidation = json!({
        "method": RESOLVE_OP,
        "params": {
            RESOLVE_PARAM_CANONICAL_ROOT: "${stored_origin_canonical_query}",
        },
    });
    let mut saw_initial = false;
    let mut saw_revalidation = false;
    for form in forms {
        let form = form
            .as_object()
            .ok_or_else(|| "D1 form must be an object".to_string())?;
        if form.len() != 3
            || !form.contains_key("name")
            || !form.contains_key("transport")
            || !form.contains_key("fixture")
        {
            return Err("D1 form has an unexpected shape".to_string());
        }
        if form
            .get("fixture")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
        {
            return Err("D1 form requires a fixture".to_string());
        }
        match form.get("name").and_then(Value::as_str) {
            Some("initial_stamping") if form.get("transport") == Some(&initial) && !saw_initial => {
                saw_initial = true
            }
            Some("revalidation")
                if form.get("transport") == Some(&revalidation) && !saw_revalidation =>
            {
                saw_revalidation = true
            }
            _ => {
                return Err("D1 form does not match the reviewed resolve wire contract".to_string())
            }
        }
    }
    if saw_initial && saw_revalidation {
        Ok(())
    } else {
        Err("D1 manifest is missing a required resolve form".to_string())
    }
}

/// Registry-reported roots are facts, not permission to launch. Launch policy
/// must verify the requested root belongs to the project and matches its bound
/// incarnation and registration epoch on disk.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectScope {
    pub canonical_root: Option<String>,
    pub matched_root: Option<String>,
    pub source_root: Option<String>,
    #[serde(default)]
    pub roots: Vec<String>,
    pub root_records: Option<Vec<ProjectRootRecord>>,
    pub binding_status: Option<BindingStatus>,
}

impl ProjectScope {
    pub fn is_multi_root(&self) -> bool {
        self.root_records
            .as_ref()
            .map_or(self.roots.len(), Vec::len)
            > 1
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RootIdentity {
    Bound,
    Unbound,
    Unverifiable,
    Replaced,
    Retired,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BindingStatus {
    Active,
    Retired,
    Replaced,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RootIncarnation {
    pub kind: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RootApproval {
    pub state: String,
    pub journal_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RootRemote {
    pub name: String,
    pub owner: String,
    pub repo: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectRootRecord {
    pub root: String,
    #[serde(default)]
    pub remotes: Vec<RootRemote>,
    pub identity: Option<RootIdentity>,
    pub incarnation: Option<RootIncarnation>,
    pub registration_epoch: Option<String>,
    pub approval: Option<RootApproval>,
}

impl ProjectRootRecord {
    /// Approval alone is not authority: only a bound incarnation and epoch can
    /// carry it. Unknown identity kinds and incomplete legacy facts fail closed.
    /// This is not launch admission: callers must also check the resolution's
    /// scope, `via`, `gone`, and binding status before using the record.
    pub fn has_bound_approval(&self) -> bool {
        self.has_bound_identity()
            && self
                .approval
                .as_ref()
                .is_some_and(|a| a.state == "approved" && a.journal_seq.is_some())
    }

    pub(crate) fn has_bound_identity(&self) -> bool {
        self.identity == Some(RootIdentity::Bound)
            && !self.root.is_empty()
            && self
                .incarnation
                .as_ref()
                .is_some_and(|i| i.kind == "token" && !i.value.is_empty())
            && self
                .registration_epoch
                .as_ref()
                .is_some_and(|e| !e.is_empty())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionBinding {
    pub project_id: String,
    pub root: String,
    pub incarnation: RootIncarnation,
    pub registration_epoch: String,
    pub common_dir: String,
}

/// Tri-state authority boundary for future launch admission. Legacy best-effort
/// callers still use `resolve`; they do not acquire launch authority from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectAdmission {
    Resolved {
        project_id: String,
        via: ProjectResolveVia,
        gone: Option<bool>,
        workspace_root: Option<String>,
        scope: ProjectScope,
    },
    NotAProject,
    Unavailable {
        cause: UnavailableCause,
    },
}

impl From<Result<ResolveClassification, UnavailableCause>> for ProjectAdmission {
    fn from(result: Result<ResolveClassification, UnavailableCause>) -> Self {
        match result {
            // An implicit id is the producer's positive answer that no registered
            // project owns the path. Keep it for best-effort stamping, not admission.
            Ok(ResolveClassification::Project {
                via: ProjectResolveVia::Implicit,
                ..
            }) => Self::NotAProject,
            Ok(ResolveClassification::Project {
                project_id,
                via,
                gone,
                workspace_root,
                scope,
                ..
            }) => Self::Resolved {
                project_id,
                via,
                gone,
                workspace_root,
                scope,
            },
            Err(cause) => Self::Unavailable { cause },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ResolveClassification {
    Project {
        project_id: String,
        /// Workspace membership reported by the authority; older replies may
        /// omit it. Never infer membership from the queried directory.
        workspace_id: Option<String>,
        via: ProjectResolveVia,
        /// The reply's provenance is exactly `implicit`: the registry's
        /// positive answer that no registered project owns the path. `via`
        /// cannot say this, because it also files worktree and unfamiliar
        /// provenance under [`ProjectResolveVia::Implicit`].
        implicit: bool,
        /// The reply's `gone` flag: `Some(true)` when the queried directory
        /// no longer exists, `None` when the reply omitted it. Stamping only
        /// queries a directory it has just seen, so it ignores this;
        /// revalidation confirms only on an explicit `Some(false)`.
        gone: Option<bool>,
        /// The reply's `workspaceRoot`: the canonical root directory of the
        /// project's workspace, `None` when the project has no workspace, the
        /// workspace has no root, or an older authority omitted the key.
        workspace_root: Option<String>,
        scope: ProjectScope,
    },
}

/// Decode the authority's strict `result` envelope while accepting forward
/// compatible optional fields. Implicit provenance, not null, is the authority's
/// positive not-a-project answer; malformed replies remain unavailable.
#[cfg(any(test, feature = "test-support"))]
pub fn decode_admission_fixture(value: Value) -> ProjectAdmission {
    decode_resolve_envelope(value).into()
}

#[cfg(any(test, feature = "test-support"))]
fn decode_resolve_envelope(value: Value) -> Result<ResolveClassification, UnavailableCause> {
    classify_resolve(
        serde_json::from_value::<Outcome<ResolveReply>>(value)
            .map_err(|_| UnavailableCause::Decode)?,
    )
}

fn classify_resolve(
    outcome: Outcome<ResolveReply>,
) -> Result<ResolveClassification, UnavailableCause> {
    let reply = match outcome {
        Outcome::Success(success) => success.result,
        Outcome::Refusal(refusal) => return Err(module_error_cause(&String::from(refusal.code))),
        _ => return Err(UnavailableCause::Decode),
    };
    if reply.project_id.is_empty() {
        return Err(UnavailableCause::Decode);
    }
    let via = match reply.via {
        Via::Root => ProjectResolveVia::Registered,
        Via::Alias => ProjectResolveVia::Alias,
        Via::Walk => ProjectResolveVia::Walk,
        Via::Containment => ProjectResolveVia::Containment,
        Via::Other(ref value) if value == "registered" => ProjectResolveVia::Registered,
        Via::Implicit | Via::Worktree => ProjectResolveVia::Implicit,
        // Unknown provenance uses the implicit/worktree branch: keep the id for
        // best-effort metadata, but never grant registered-project admission.
        _ => ProjectResolveVia::Implicit,
    };
    Ok(ResolveClassification::Project {
        implicit: matches!(reply.via, Via::Implicit),
        project_id: reply.project_id,
        workspace_id: reply.workspace_id,
        via,
        gone: Some(reply.gone),
        workspace_root: reply.workspace_root.filter(|root| !root.is_empty()),
        scope: ProjectScope {
            canonical_root: reply.canonical_root,
            // Missing and present-null matchedRoot/sourceRoot both mean no
            // authoritative root, exactly as the previous Option fields did.
            matched_root: optional_presence(reply.matched_root),
            source_root: optional_presence(reply.source_root),
            roots: Vec::new(),
            // Missing rootRecords means no record-mode facts were supplied; a
            // present empty array means no records. Present null is malformed,
            // not an empty list.
            root_records: match reply.root_records {
                Presence::Present(records) => Some(
                    records
                        .into_iter()
                        .map(ProjectRootRecord::try_from)
                        .collect::<Result<_, _>>()?,
                ),
                _ => None,
            },
            // Missing and present-null bindingStatus both mean no binding fact.
            binding_status: optional_presence(reply.binding_status).map(|status| match status {
                cortexkit_project_identity::BindingStatus::Active => BindingStatus::Active,
                cortexkit_project_identity::BindingStatus::Retired => BindingStatus::Retired,
                cortexkit_project_identity::BindingStatus::Replaced => BindingStatus::Replaced,
                // Other uses the existing Unknown branch, which grants no authority.
                _ => BindingStatus::Unknown,
            }),
        },
    })
}

fn optional_presence<T>(value: Presence<Option<T>>) -> Option<T> {
    match value {
        Presence::Present(value) => value,
        _ => None,
    }
}

impl TryFrom<cortexkit_project_identity::RootRecord> for ProjectRootRecord {
    type Error = UnavailableCause;

    fn try_from(record: cortexkit_project_identity::RootRecord) -> Result<Self, Self::Error> {
        let journal_seq = record
            .approval
            .journal_seq
            .map(u64::try_from)
            .transpose()
            .map_err(|_| UnavailableCause::Decode)?;
        Ok(Self {
            root: record.root,
            remotes: record
                .remotes
                .into_iter()
                .map(|remote| RootRemote {
                    name: remote.name,
                    owner: remote.owner,
                    repo: remote.repo,
                })
                .collect(),
            identity: Some(match record.identity {
                cortexkit_project_identity::RootIdentity::Bound => RootIdentity::Bound,
                cortexkit_project_identity::RootIdentity::Unbound => RootIdentity::Unbound,
                cortexkit_project_identity::RootIdentity::Unverifiable => {
                    RootIdentity::Unverifiable
                }
                cortexkit_project_identity::RootIdentity::Replaced => RootIdentity::Replaced,
                cortexkit_project_identity::RootIdentity::Retired => RootIdentity::Retired,
                // Other uses the existing Unknown branch, not bound authority.
                _ => RootIdentity::Unknown,
            }),
            // Preserve unfamiliar incarnation and approval strings: the existing
            // token/approved checks reject them just like any non-token/unapproved fact.
            incarnation: record.incarnation.map(|incarnation| RootIncarnation {
                kind: incarnation.kind.into(),
                value: incarnation.value,
            }),
            registration_epoch: record.registration_epoch,
            approval: Some(RootApproval {
                state: record.approval.state.into(),
                journal_seq,
            }),
            // Root keys are not launch authority here. All local records remain
            // in order, including records sharing a known or unfamiliar key kind.
        })
    }
}

/// Turn the registry's answer for a provisional row's origin into a
/// revalidation outcome. `gone: true` means the directory no longer exists,
/// which can never confirm the stored id however the id compares, so it is
/// checked before anything else. A reply without `gone` cannot say whether
/// the directory exists and confirms nothing either.
fn revalidation_outcome_from_resolve(
    resolve: Result<ResolveClassification, UnavailableCause>,
) -> ProjectRevalidationOutcome {
    match resolve {
        Ok(ResolveClassification::Project {
            gone: Some(true), ..
        }) => ProjectRevalidationOutcome::OriginGone,
        Ok(ResolveClassification::Project {
            project_id,
            via,
            gone: Some(false),
            ..
        }) => ProjectRevalidationOutcome::Confirmed { project_id, via },
        Ok(ResolveClassification::Project { gone: None, .. }) => {
            ProjectRevalidationOutcome::Unavailable {
                cause: UnavailableCause::Decode,
            }
        }
        Err(cause) => ProjectRevalidationOutcome::Unavailable { cause },
    }
}

fn stamp_outcome_from_resolve(
    derived_project_id: String,
    resolve: Result<ResolveClassification, UnavailableCause>,
) -> Result<ProjectStampOutcome, ProjectStampError> {
    match resolve {
        Ok(ResolveClassification::Project {
            project_id, via, ..
        }) => Ok(ProjectStampOutcome::Resolved { project_id, via }),
        Err(cause) => Ok(ProjectStampOutcome::Unavailable {
            project_id: derived_project_id,
            cause,
        }),
    }
}

/// Core's best-effort metadata view, not an Entorhinal wire decoder. This
/// compatibility result supplies no bound launch authority; use
/// `resolve_admission` for that.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectsResolveResult {
    pub project_id: String,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub via: Option<String>,
    #[serde(default)]
    pub generation: Option<u64>,
    /// Canonical root directory of the project's workspace (`workspaceRoot`).
    /// `None` when the project has no workspace, the workspace has no root, or
    /// the authority predates the field. Never derived from member paths.
    #[serde(default)]
    pub workspace_root: Option<String>,
    /// Whether the registry's reply had implicit provenance (`via:
    /// "implicit"`): no registered project owns the queried root. `via` above
    /// cannot say this, because it also files worktree and unfamiliar
    /// provenance under `implicit`. `None` for a result that did not come from
    /// a registry reply. Kept off the serialized result.
    #[serde(skip_serializing)]
    pub implicit: Option<bool>,
}

impl ProjectsResolveResult {
    /// Whether the authority answered with an implicit id: no registered
    /// project owns the queried root. A registry reply decides by its
    /// provenance, whatever the id looks like; only a result without that
    /// fact falls back to how the id is spelled.
    pub fn is_implicit(&self) -> bool {
        self.implicit
            .unwrap_or_else(|| has_implicit_project_id_spelling(&self.project_id))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EnumeratedWorkspace {
    pub workspace_id: String,
    pub name: String,
    /// Canonical root directory the operator set for this workspace. Missing
    /// and null both decode as `None`: that workspace serves no workspace prompt.
    #[serde(default)]
    pub root: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EnumeratedProject {
    pub project_id: String,
    pub name: String,
    #[serde(default)]
    pub workspace_id: Option<String>,
    pub roots: Vec<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub rootless: bool,
    #[serde(default)]
    pub root_records: Option<Vec<ProjectRootRecord>>,
    pub implicit: bool,
    pub ref_kind: String,
    #[serde(default)]
    pub device_fingerprint: Option<String>,
    #[serde(default)]
    pub last_route_activity_ms: Option<i64>,
}

/// Core's persisted placement/policy view, adapted from the registry outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectsEnumerateResult {
    pub workspaces: Vec<EnumeratedWorkspace>,
    pub projects: Vec<EnumeratedProject>,
    pub generation: i64,
}

impl EnumeratedProject {
    pub fn is_multi_root(&self) -> bool {
        self.root_records
            .as_ref()
            .map_or(self.roots.len(), Vec::len)
            > 1
    }
}

fn validate_enumerate(result: &ProjectsEnumerateResult) -> Result<(), UnavailableCause> {
    if result.generation < 0 {
        return Err(UnavailableCause::Decode);
    }
    let mut workspace_ids = std::collections::BTreeSet::new();
    for workspace in &result.workspaces {
        if workspace.workspace_id.is_empty()
            || workspace.name.is_empty()
            || !workspace_ids.insert(workspace.workspace_id.as_str())
        {
            return Err(UnavailableCause::Decode);
        }
    }
    let mut project_ids = std::collections::BTreeSet::new();
    for project in &result.projects {
        if project.project_id.is_empty()
            || project.name.is_empty()
            || project.workspace_id.as_deref() == Some("")
            || project.ref_kind.is_empty()
            || project.roots.iter().any(|root| root.is_empty())
            || (project.rootless && (project.implicit || !project.roots.is_empty()))
            || !project_ids.insert(project.project_id.as_str())
        {
            return Err(UnavailableCause::Decode);
        }
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
pub fn decode_enumerate_envelope(
    value: Value,
) -> Result<ProjectsEnumerateResult, UnavailableCause> {
    classify_enumerate(
        serde_json::from_value::<Outcome<EnumerateWire>>(value)
            .map_err(|_| UnavailableCause::Decode)?,
    )
}

struct EnumerateWire {
    census: EnumerateReply,
    rootless: Vec<bool>,
}

impl<'de> Deserialize<'de> for EnumerateWire {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        // The pinned SDK predates `rootless`; read just that field before the
        // typed decoder discards it. Missing or non-true values grant no exception.
        let rootless = value["projects"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|project| project["rootless"].as_bool() == Some(true))
            .collect();
        let census = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
        Ok(Self { census, rootless })
    }
}

fn classify_enumerate(
    outcome: Outcome<EnumerateWire>,
) -> Result<ProjectsEnumerateResult, UnavailableCause> {
    let EnumerateWire {
        census: reply,
        rootless,
    } = match outcome {
        Outcome::Success(success) => success.result,
        Outcome::Refusal(refusal) => return Err(module_error_cause(&String::from(refusal.code))),
        _ => return Err(UnavailableCause::Decode),
    };
    let decoded = ProjectsEnumerateResult {
        generation: reply.generation,
        workspaces: reply
            .workspaces
            .into_iter()
            .map(|workspace| EnumeratedWorkspace {
                workspace_id: workspace.workspace_id,
                name: workspace.name,
                root: workspace.root,
            })
            .collect(),
        projects: reply
            .projects
            .into_iter()
            .zip(rootless)
            .map(|(project, rootless)| {
                Ok(EnumeratedProject {
                    rootless,
                    project_id: project.project_id,
                    name: project.name,
                    workspace_id: project.workspace_id,
                    roots: project.roots,
                    root_records: project
                        .root_records
                        .map(|records| {
                            records
                                .into_iter()
                                .map(ProjectRootRecord::try_from)
                                .collect::<Result<_, _>>()
                        })
                        .transpose()?,
                    implicit: project.implicit,
                    // Other reference kinds remain metadata; callers treat only
                    // the exact local spelling as local.
                    ref_kind: project.ref_kind.into(),
                    device_fingerprint: project.device_fingerprint,
                    last_route_activity_ms: project.last_route_activity_ms,
                })
            })
            .collect::<Result<_, UnavailableCause>>()?,
    };
    validate_enumerate(&decoded)?;
    Ok(decoded)
}

/// A tracked session supplied to the KV writer.
/// `project_id_hint` is opaque identity data when present. The writer compares
/// `canonical_root` byte-for-byte with stored placement roots, without resolving
/// or normalizing paths; paths are not published in KV values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionLivenessEntry {
    pub session_id: String,
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id_hint: Option<String>,
    pub canonical_root: String,
    pub state: SessionLivenessState,
    pub last_activity_ms: i64,
}

/// The three states a tracked session can report. `gone` means the session was
/// deleted or is no longer tracked (the KV writer removes its key).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionLivenessState {
    Active,
    Idle,
    Gone,
}

/// How long a resolved stamp is reused before the registry is asked again.
/// The same few checkouts (heads, workers, sidekick readers) bind over and
/// over, and every route bind waits on its stamp; under machine load one
/// resolve took seconds, so callers timed out on the bind itself. Kept short
/// because the census poll below is the only other way core notices that the
/// registry changed.
pub const STAMP_CACHE_TTL: Duration = Duration::from_secs(60);
/// Most origins kept at once; the oldest stored entry is dropped first.
pub const STAMP_CACHE_CAPACITY: usize = 256;

struct CachedStamp {
    outcome: ProjectStampOutcome,
    stored_at: Instant,
}

struct LookupFlight<T> {
    result: Shared<BoxFuture<'static, T>>,
    epoch: u64,
    /// Waiters on an invalidated flight share its replacement even if the
    /// replacement finishes before every old waiter resumes.
    refresh: OnceLock<Arc<LookupFlight<T>>>,
}

type LookupFlights<K, T> = std::collections::HashMap<K, Weak<LookupFlight<T>>>;

/// Only callers own a flight. Cancelling the last caller drops its request;
/// the map cannot retain a completed refusal for a later caller to reuse.
fn share_lookup<K: Eq + Hash, T: Clone>(
    flights: &mut LookupFlights<K, T>,
    key: K,
    epoch: u64,
    previous: Option<Arc<LookupFlight<T>>>,
    lookup: impl FnOnce() -> BoxFuture<'static, T>,
) -> Arc<LookupFlight<T>> {
    if let Some(previous) = previous {
        return previous
            .refresh
            .get_or_init(|| share_lookup(flights, key, epoch, None, lookup))
            .clone();
    }
    flights.retain(|_, flight| flight.strong_count() > 0);
    if let Some(flight) = flights.get(&key).and_then(Weak::upgrade) {
        return flight;
    }
    let flight = Arc::new(LookupFlight {
        result: lookup().shared(),
        epoch,
        refresh: OnceLock::new(),
    });
    flights.insert(key, Arc::downgrade(&flight));
    flight
}

fn finish_lookup<K: Eq + Hash, T>(
    flights: &mut LookupFlights<K, T>,
    key: &K,
    flight: &Arc<LookupFlight<T>>,
) {
    // Another waiter may have removed this flight and a new call taken its
    // place. Finishing the old call must not remove the new one.
    if flights
        .get(key)
        .is_some_and(|current| current.ptr_eq(&Arc::downgrade(flight)))
    {
        flights.remove(key);
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct AdmissionLookupKey {
    canonical_root: String,
    execution_binding: Option<ExecutionBinding>,
}

#[derive(Default)]
struct StampCacheState {
    entries: std::collections::HashMap<String, CachedStamp>,
    /// Keys in the order they were stored, oldest first, for eviction.
    order: std::collections::VecDeque<String>,
    stamp_flights: LookupFlights<String, Result<ProjectStampOutcome, ProjectStampError>>,
    admission_flights: LookupFlights<AdmissionLookupKey, ProjectAdmission>,
    /// Bumped on every invalidation. Callers retry a lookup from an older
    /// epoch rather than return or store an answer from the old registry.
    epoch: u64,
    /// Fingerprint of the last project census seen, so only a census that
    /// differs from it clears the cache.
    census: Option<u64>,
}

/// Successful stamps keyed by the origin's canonical query (the validated,
/// canonicalized path the registry is asked about, never the raw bind
/// string). Only `Resolved` outcomes are stored: refusals, outages and the
/// local-only `Disabled` answer always go to the consumer, so an origin that
/// could not be classified keeps failing closed and is retried fresh.
struct StampCache {
    capacity: usize,
    state: std::sync::Mutex<StampCacheState>,
}

impl StampCacheState {
    fn lookup(&mut self, key: &str) -> Option<ProjectStampOutcome> {
        let fresh = self.entries.get(key)?.stored_at.elapsed() < STAMP_CACHE_TTL;
        if fresh {
            return self.entries.get(key).map(|entry| entry.outcome.clone());
        }
        self.entries.remove(key);
        self.order.retain(|stored| stored != key);
        None
    }

    fn insert(&mut self, key: String, outcome: ProjectStampOutcome, capacity: usize) {
        self.order.retain(|stored| stored != &key);
        self.entries.remove(&key);
        while self.entries.len() >= capacity {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.order.push_back(key.clone());
        self.entries.insert(
            key,
            CachedStamp {
                outcome,
                stored_at: Instant::now(),
            },
        );
    }

    fn invalidate(&mut self) {
        self.entries.clear();
        self.order.clear();
        self.stamp_flights.clear();
        self.admission_flights.clear();
        self.epoch = self.epoch.wrapping_add(1);
    }
}

impl StampCache {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            state: std::sync::Mutex::new(StampCacheState::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, StampCacheState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn clear(&self) {
        self.lock().invalidate();
    }

    /// Clear every entry when the census differs from the last one seen. The
    /// fingerprint covers the generation and each project's id, workspace and
    /// roots, so a removal or a moved root clears the cache even if a
    /// registry did not bump its generation for it.
    fn observe_census(&self, census: &ProjectsEnumerateResult) {
        use std::hash::{Hash, Hasher};
        let mut projects: Vec<(&str, Option<&str>, Vec<&str>)> = census
            .projects
            .iter()
            .map(|project| {
                let mut roots: Vec<&str> = project.roots.iter().map(String::as_str).collect();
                roots.sort_unstable();
                (
                    project.project_id.as_str(),
                    project.workspace_id.as_deref(),
                    roots,
                )
            })
            .collect();
        projects.sort_unstable();
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        census.generation.hash(&mut hasher);
        projects.hash(&mut hasher);
        let fingerprint = hasher.finish();
        let mut state = self.lock();
        if state.census == Some(fingerprint) {
            return;
        }
        state.census = Some(fingerprint);
        state.invalidate();
    }
}

/// Replaceable registry consumer shared by best-effort and authority callers.
/// Admission uses an explicit unavailable outcome rather than best-effort `None`.
///
/// Stamps are cached per canonical origin for [`STAMP_CACHE_TTL`]. Core gets
/// no push when the project registry changes; it notices only through a
/// successful `enumerate` (the placement refresh polls one every five seconds
/// while core is scoped, see [`spawn_agent_placement_refresh`]). Any census
/// that differs from the previous one clears the cache, so a removed or moved
/// project stays cached for at most one poll interval after the change, and
/// for at most the TTL when no census succeeds (breaker boot, registry down).
#[derive(Clone)]
pub struct SharedProjectsConsumer {
    current: Arc<ArcSwap<Arc<dyn ProjectsConsumer>>>,
    stamps: Arc<StampCache>,
    placement_last_success_ms: Arc<AtomicI64>,
    pub placement_changed: Arc<tokio::sync::Notify>,
}

impl SharedProjectsConsumer {
    pub fn new(consumer: Arc<dyn ProjectsConsumer>) -> Self {
        Self::with_stamp_capacity(consumer, STAMP_CACHE_CAPACITY)
    }

    /// [`SharedProjectsConsumer::new`] with a different stamp-cache size;
    /// tests use a small one to reach eviction with a few directories.
    pub fn with_stamp_capacity(consumer: Arc<dyn ProjectsConsumer>, capacity: usize) -> Self {
        Self {
            current: Arc::new(ArcSwap::from_pointee(consumer)),
            stamps: Arc::new(StampCache::new(capacity)),
            placement_last_success_ms: Arc::new(AtomicI64::new(0)),
            placement_changed: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub fn placement_last_success_ms(&self) -> Option<i64> {
        let at = self.placement_last_success_ms.load(Ordering::Relaxed);
        (at > 0).then_some(at)
    }

    pub fn load(&self) -> Arc<dyn ProjectsConsumer> {
        Arc::clone(self.current.load().as_ref())
    }

    /// Replace the consumer. Stamps the previous one resolved are dropped,
    /// since the new one may answer from a different registry.
    pub fn store(&self, consumer: Arc<dyn ProjectsConsumer>) {
        self.current.store(Arc::new(consumer));
        self.stamps.clear();
    }

    /// Drop every cached stamp, so the next stamp of each origin asks the
    /// registry again.
    pub fn invalidate_stamps(&self) {
        self.stamps.clear();
    }

    /// Stamp one origin, reusing a `Resolved` answer for the same canonical
    /// origin from the last [`STAMP_CACHE_TTL`]. An origin whose canonical
    /// query cannot be built is passed to the consumer uncached, which refuses
    /// it exactly as before.
    pub async fn stamp_project_id(
        &self,
        input_path: &Path,
    ) -> Result<ProjectStampOutcome, ProjectStampError> {
        let Ok(key) = canonical_query_for_origin(input_path) else {
            return self
                .load()
                .stamp_project_id(input_path, &ProjectDeadlineContext::new())
                .await;
        };
        let mut previous = None;
        loop {
            let flight = {
                let mut state = self.stamps.lock();
                if let Some(hit) = state.lookup(&key) {
                    return Ok(hit);
                }
                let epoch = state.epoch;
                share_lookup(
                    &mut state.stamp_flights,
                    key.clone(),
                    epoch,
                    previous.take(),
                    || {
                        let consumer = self.load();
                        let input_path = input_path.to_owned();
                        async move {
                            consumer
                                .stamp_project_id(&input_path, &ProjectDeadlineContext::new())
                                .await
                        }
                        .boxed()
                    },
                )
            };
            let outcome = flight.result.clone().await;
            let mut state = self.stamps.lock();
            if state.epoch != flight.epoch {
                previous = Some(flight);
                continue;
            }
            finish_lookup(&mut state.stamp_flights, &key, &flight);
            if let Ok(resolved @ ProjectStampOutcome::Resolved { .. }) = &outcome {
                state.insert(key.clone(), resolved.clone(), self.stamps.capacity);
            }
            return outcome;
        }
    }

    /// Admission shares only an in-flight request with the exact same binding.
    /// No admission answer, including a refusal of authority, is cached.
    pub async fn resolve_admission(
        &self,
        canonical_root: &str,
        execution_binding: Option<&ExecutionBinding>,
    ) -> ProjectAdmission {
        let key = AdmissionLookupKey {
            canonical_root: canonical_root.to_owned(),
            execution_binding: execution_binding.cloned(),
        };
        let mut previous = None;
        loop {
            let flight = {
                let mut state = self.stamps.lock();
                let epoch = state.epoch;
                share_lookup(
                    &mut state.admission_flights,
                    key.clone(),
                    epoch,
                    previous.take(),
                    || {
                        let consumer = self.load();
                        let key = key.clone();
                        async move {
                            consumer
                                .resolve_admission(
                                    &key.canonical_root,
                                    key.execution_binding.as_ref(),
                                )
                                .await
                        }
                        .boxed()
                    },
                )
            };
            let outcome = flight.result.clone().await;
            let mut state = self.stamps.lock();
            if state.epoch != flight.epoch {
                previous = Some(flight);
                continue;
            }
            finish_lookup(&mut state.admission_flights, &key, &flight);
            return outcome;
        }
    }

    /// Read the registry census. A census that differs from the last one
    /// seen clears the stamp cache.
    pub async fn enumerate(&self) -> Result<ProjectsEnumerateResult, UnavailableCause> {
        let census = self.load().enumerate().await;
        if let Ok(census) = &census {
            self.stamps.observe_census(census);
        }
        census
    }
}

/// Placement refresh is independent of identity cutover. A failed refresh never
/// replaces the last successful view, and no database lock survives the await.
pub async fn refresh_agent_placement(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    projects: &SharedProjectsConsumer,
) -> Result<(), String> {
    let census = projects
        .enumerate()
        .await
        .map_err(|cause| format!("{cause:?}"))?;
    validate_enumerate(&census).map_err(|cause| format!("{cause:?}"))?;
    let names: std::collections::BTreeMap<_, _> = census
        .projects
        .iter()
        .map(|p| (p.project_id.clone(), p.name.clone()))
        .collect();
    let workspace_names = census
        .workspaces
        .into_iter()
        .map(|workspace| (workspace.workspace_id, workspace.name))
        .collect();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    let mut snapshot = prefrontal_core_store::agent_identity_replica::PlacementSnapshot {
        watermark: census.generation.to_string(),
        last_success_ms: now,
        lag_ms: 0,
        projects: census
            .projects
            .into_iter()
            .map(
                |p| prefrontal_core_store::agent_identity_replica::Placement {
                    rootless: p.rootless,
                    project_id: p.project_id,
                    workspace_id: p.workspace_id,
                    roots: p.roots,
                },
            )
            .collect(),
    };
    snapshot
        .projects
        .sort_by(|left, right| left.project_id.cmp(&right.project_id));
    // Membership and the watermark decide durable changes. Keep freshness in
    // memory for status, so a successful poll alone never dirties the snapshot.
    if store
        .agent_placement_snapshot()
        .map_err(|e| e.to_string())?
        .is_some_and(|stored| {
            stored.watermark == snapshot.watermark
                && stored.projects == snapshot.projects
                && stored.lag_ms == snapshot.lag_ms
                && store.project_names().ok().as_ref() == Some(&names)
                && store.workspace_names().ok().as_ref() == Some(&workspace_names)
        })
    {
        projects
            .placement_last_success_ms
            .fetch_max(now, Ordering::Relaxed);
        return Ok(());
    }
    prefrontal_core::write_ledger::with_store_label("agent.placement_refresh", || {
        store
            .replace_agent_placement_from_census(&snapshot, &names, Some(&workspace_names))
            .map_err(|e| e.to_string())
    })?;
    projects
        .placement_last_success_ms
        .fetch_max(now, Ordering::Relaxed);
    projects.placement_changed.notify_one();
    Ok(())
}

pub fn spawn_agent_placement_refresh(
    store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
    projects: SharedProjectsConsumer,
    refresh: Arc<crate::bus::entorhinal_changes::Refresh>,
    closed: impl Future<Output = ()> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        tokio::pin!(closed);
        loop {
            tokio::select! {
                _ = &mut closed => return,
                result = refresh_agent_placement(&store, &projects) => {
                    if let Err(error) = result { eprintln!("[agent-placement] refresh unavailable: {error}"); }
                }
            }
            tokio::select! {
                _ = &mut closed => return,
                _ = refresh.wait() => {},
            }
        }
    })
}

/// Only the membership fields of the project census participate in rosters.
/// No identity watermark is invented for this independently refreshed view.
pub fn stored_agent_placement(
    store: &prefrontal_core_store::AlfonsoCoreStore,
) -> Result<Option<ProjectsEnumerateResult>, String> {
    store
        .agent_placement_snapshot()
        .map(|snapshot| snapshot.map(placement_enumeration))
        .map_err(|e| e.to_string())
}

pub(crate) fn placement_enumeration(
    s: prefrontal_core_store::agent_identity_replica::PlacementSnapshot,
) -> ProjectsEnumerateResult {
    ProjectsEnumerateResult {
        generation: s.watermark.parse().unwrap_or(0),
        workspaces: vec![],
        projects: s
            .projects
            .into_iter()
            .map(|p| EnumeratedProject {
                rootless: p.rootless,
                name: p.project_id.clone(),
                project_id: p.project_id,
                workspace_id: p.workspace_id,
                roots: p.roots,
                root_records: None,
                implicit: false,
                ref_kind: "registered".into(),
                device_fingerprint: None,
                last_route_activity_ms: None,
            })
            .collect(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachmentError {
    Unavailable(UnavailableCause),
    Refused(String),
}
impl From<UnavailableCause> for AttachmentError {
    fn from(cause: UnavailableCause) -> Self {
        Self::Unavailable(cause)
    }
}
impl AttachmentError {
    pub fn code(&self) -> &str {
        match self {
            Self::Unavailable(_) => "project_identity_unavailable",
            Self::Refused(code) => code,
        }
    }
}

/// The codes with which Entorhinal's `attach_derived_parent` refuses the
/// attachment itself. Any other error means the registry could not answer.
/// The attach operation is not in `cortexkit-project-identity`, so its codes
/// are named here, once: the attach call and launch admission's error
/// mapping both read this list.
pub const ATTACHMENT_REFUSAL_CODES: &[&str] = &[
    "root_not_registered",
    "root_conflict",
    "binding_retired",
    "root_replaced",
    "binding_stale",
    "incarnation_mismatch",
    "binding_unapproved",
    "container_foreign",
    "container_overlaps",
    "not_canonical",
    "root_not_found",
    "write_not_permitted",
    "invalid_params",
    "storage_error",
];

fn attachment_refusal_code(code: &str) -> bool {
    ATTACHMENT_REFUSAL_CODES.contains(&code)
}

fn attachment_request(binding: &ExecutionBinding, container: &str) -> Value {
    serde_json::json!({"method":"attach_derived_parent", "params": {
        "projectId":binding.project_id, "root":binding.root, "incarnation":binding.incarnation.value,
        "registrationEpoch":binding.registration_epoch, "container":container, "actor":prefrontal_core::MODULE_ID
    }})
}

fn decode_attachment(
    reply: Value,
    binding: &ExecutionBinding,
    container: &str,
) -> Result<(), AttachmentError> {
    let result = &reply["result"];
    if reply.get("error").is_none()
        && result["noop"].is_boolean()
        && result["registrationEpoch"].as_str() == Some(binding.registration_epoch.as_str())
        && result["container"].as_str() == Some(container)
        && result["root"].as_str() == Some(binding.root.as_str())
        && result["projectId"].as_str() == Some(binding.project_id.as_str())
        && result["generation"].as_u64().is_some()
    {
        Ok(())
    } else {
        Err(AttachmentError::Unavailable(UnavailableCause::Decode))
    }
}

pub trait ProjectsConsumer: Send + Sync {
    fn attach_derived_parent<'a>(
        &'a self,
        _binding: &'a ExecutionBinding,
        _container: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), AttachmentError>> + Send + 'a>> {
        Box::pin(async {
            Err(AttachmentError::Unavailable(
                UnavailableCause::TargetUnavailable,
            ))
        })
    }

    /// Disabled and older adapters are unavailable, never an authoritative miss.
    fn resolve_admission<'a>(
        &'a self,
        _canonical_root: &'a str,
        _execution_binding: Option<&'a ExecutionBinding>,
    ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
        Box::pin(async {
            ProjectAdmission::Unavailable {
                cause: UnavailableCause::TargetUnavailable,
            }
        })
    }

    fn enumerate<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<ProjectsEnumerateResult, UnavailableCause>> + Send + 'a>>
    {
        Box::pin(async { Err(UnavailableCause::TargetUnavailable) })
    }

    fn resolve<'a>(
        &'a self,
        canonical_root: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>>;

    /// Stamp one runtime origin. The caller supplies one shared deadline when a
    /// write creates multiple roles. The default preserves disabled behavior for
    /// existing test consumers that do not implement the authority surface.
    fn stamp_project_id<'a>(
        &'a self,
        input_path: &'a Path,
        _deadline_context: &'a ProjectDeadlineContext,
    ) -> Pin<Box<dyn Future<Output = Result<ProjectStampOutcome, ProjectStampError>> + Send + 'a>>
    {
        Box::pin(async move {
            let (_, project_id) = stamp_input(input_path)?;
            Ok(ProjectStampOutcome::Disabled { project_id })
        })
    }

    /// Re-check a stored provisional id by resolving the origin directory the
    /// row was stamped from and comparing the answer with the stored id. The
    /// registry keeps no row for an implicit id, so asking about the id itself
    /// can never tell a still-existing directory from a vanished one; only the
    /// directory can. `origin` is `None` when the row stored no origin, which
    /// ends in [`ProjectRevalidationOutcome::NoOrigin`] without a request.
    fn revalidate_project_id<'a>(
        &'a self,
        stored_project_id: &'a str,
        origin: Option<&'a Path>,
        _deadline_context: &'a ProjectDeadlineContext,
    ) -> Pin<Box<dyn Future<Output = ProjectRevalidationOutcome> + Send + 'a>> {
        Box::pin(async move {
            if stored_project_id.is_empty() {
                ProjectRevalidationOutcome::Unavailable {
                    cause: UnavailableCause::Decode,
                }
            } else if origin.is_none() {
                ProjectRevalidationOutcome::NoOrigin
            } else {
                ProjectRevalidationOutcome::Disabled
            }
        })
    }

    /// Whether the consumer is currently connected to a live registry.
    fn is_connected(&self) -> bool;
}

/// A no-op consumer for the disabled-registry default. Every method returns
/// `None`/no-op and `is_connected` is always false, so the manager never blocks
/// on the registry when it is disabled or unreachable.
pub struct DisabledProjectsConsumer;

impl ProjectsConsumer for DisabledProjectsConsumer {
    fn resolve<'a>(
        &'a self,
        _canonical_root: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn is_connected(&self) -> bool {
        false
    }
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A failed call to the registry module, reduced to the two shapes the
/// consumer decides on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistryCallError {
    /// The routed target answered with an error frame carrying this code.
    Module { code: String, message: String },
    /// No answer came back from the target: the route could not be opened,
    /// the connection dropped, or the request's outcome is unknown.
    Transport(String),
}

/// The daemon's module catalog, read for the one fact this consumer needs.
pub use crate::peer_presence::CatalogAnswer as RegistryCatalogAnswer;

/// One live connection to the daemon that serves the registry module. The
/// consumer owns every decision about requests and replies; an implementation
/// only carries bytes, so tests can drive the real consumer with scripted
/// daemon answers.
pub trait RegistryLink: Send + Sync {
    /// Send one request body to the registry module's management surface.
    fn call(
        &self,
        body: Vec<u8>,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<u8>, RegistryCallError>>;

    /// Ask the daemon whether the registry module is in its module catalog.
    fn registry_in_catalog(&self) -> BoxFuture<'_, Result<RegistryCatalogAnswer, String>>;
}

/// Opens a [`RegistryLink`]. The consumer dials lazily, and dials again after
/// a request on the connection gets no answer.
pub trait RegistryDialer: Send + Sync {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RegistryLink>, String>>;
}

/// Receives the consumer's operator-facing log lines (stderr in production).
pub type RegistryLogSink = Arc<dyn Fn(&str) + Send + Sync>;

const REGISTRY_ABSENT_LINE: &str = prefrontal_core::module_name!("[", "] projects registry: target entorhinal is not registered on this daemon; binds use directory-derived project ids until it is");
const REGISTRY_RETURNED_LINE: &str = prefrontal_core::module_name!(
    "[",
    "] projects registry: target entorhinal answered again; binds resolve through it"
);

/// A registry connection handed out by the consumer's [`LazyClient`].
type RegistryLease = ClientLease<dyn RegistryLink>;

/// Lazily-connected soft consumer for the ck-projects registry: lazy connect,
/// short 3s budgets, and failures degrade instead of blocking the caller. The
/// connection is shared through [`LazyClient`] like the other lazy consumers,
/// and is dropped only when a request on it gets no answer.
pub struct LazyProjectsConsumer {
    dialer: Arc<dyn RegistryDialer>,
    client: LazyClient<dyn RegistryLink>,
    /// True once the registry module has answered a request, false again after
    /// a request that got no answer drops the connection.
    connected: AtomicBool,
    /// The registry's absent verdict. Plugin clients retry a refused bind
    /// every few seconds and several route surfaces bind at once, so without
    /// this memory each bind would spend most of its budget on a resolve known
    /// to fail plus one catalog call. Any answer from the registry clears it.
    presence: PeerPresence,
    /// Malformed replies are unavailable; report the decode cause once instead
    /// of flooding logs on every metadata refresh or bind retry.
    decode_reported: AtomicBool,
    log: RegistryLogSink,
}

impl LazyProjectsConsumer {
    fn report_decode_error(&self, error: &str) {
        if !self.decode_reported.swap(true, Ordering::Relaxed) {
            (self.log)(&format!(
                "[{PREFRONTAL_MODULE_ID}] projects registry unavailable: decode: {error}"
            ));
        }
    }

    pub fn new(connection_file: PathBuf, project_root: PathBuf) -> Self {
        Self::with_dialer(
            Arc::new(SubcRegistryDialer {
                connection_file,
                project_root,
            }),
            Arc::new(|line: &str| eprintln!("{line}")),
        )
    }

    /// Build the consumer over any transport and log sink. Production uses
    /// [`LazyProjectsConsumer::new`]; tests script the daemon's answers here.
    pub fn with_dialer(dialer: Arc<dyn RegistryDialer>, log: RegistryLogSink) -> Self {
        Self {
            dialer,
            client: LazyClient::new(),
            connected: AtomicBool::new(false),
            decode_reported: AtomicBool::new(false),
            presence: PeerPresence::new(
                PROJECTS_MODULE_ID,
                REGISTRY_ABSENT_LINE,
                REGISTRY_RETURNED_LINE,
                Arc::clone(&log),
            ),
            log,
        }
    }

    /// The shared connection, dialed if there is none. The dial itself is
    /// bounded by [`crate::peer_presence::LAZY_DIAL_TIMEOUT`].
    async fn client(&self) -> Result<RegistryLease, String> {
        // Dialing reaches the daemon only. Whether the registry module is
        // registered there is unknown until it answers a request, so the
        // reached line waits for that answer (note_registry_answered).
        self.client.get(|| self.dialer.dial()).await
    }

    async fn client_before_deadline(
        &self,
        deadline_context: &ProjectDeadlineContext,
    ) -> Result<RegistryLease, UnavailableCause> {
        let remaining = deadline_context
            .remaining()
            .ok_or(UnavailableCause::Deadline)?;
        match tokio::time::timeout(remaining, self.client()).await {
            Err(_) => Err(UnavailableCause::Deadline),
            Ok(Ok(client)) => Ok(client),
            Ok(Err(_)) => Err(UnavailableCause::Transport),
        }
    }

    /// Send one request on `lease` within `budget`. When no answer comes back,
    /// because the transport failed or the budget ran out, that connection is
    /// dropped if it is still the cached one, so the next request dials again
    /// unless another caller already has. An error frame is the module's
    /// answer over a working connection, which is kept.
    async fn send(
        &self,
        lease: &RegistryLease,
        body: Vec<u8>,
        budget: Duration,
    ) -> Result<Result<Vec<u8>, RegistryCallError>, tokio::time::error::Elapsed> {
        let answer = tokio::time::timeout(budget, lease.call(body, budget)).await;
        if matches!(answer, Err(_) | Ok(Err(RegistryCallError::Transport(_))))
            && self.client.discard(lease)
        {
            self.mark_disconnected();
        }
        answer
    }

    /// Send one request within the caller's budget and decode the reply as
    /// JSON. An error frame's code is mapped to its unavailable cause, so a
    /// restart window stays distinguishable from a fault.
    async fn call_registry<T: serde::de::DeserializeOwned>(
        &self,
        lease: &RegistryLease,
        body: Vec<u8>,
        deadline_context: &ProjectDeadlineContext,
    ) -> Result<Outcome<T>, UnavailableCause> {
        let remaining = deadline_context
            .remaining()
            .ok_or(UnavailableCause::Deadline)?;
        let bytes = match self.send(lease, body, remaining).await {
            Err(_) => return Err(UnavailableCause::Deadline),
            Ok(Ok(bytes)) => bytes,
            Ok(Err(RegistryCallError::Module { code, .. })) => {
                return Err(module_error_cause(&code))
            }
            Ok(Err(RegistryCallError::Transport(_))) => return Err(UnavailableCause::Transport),
        };
        serde_json::from_slice::<Outcome<T>>(&bytes).map_err(|error| {
            self.report_decode_error(&error.to_string());
            UnavailableCause::Decode
        })
    }

    async fn resolve_form(
        &self,
        lease: &RegistryLease,
        request: Request<ResolveParams>,
        deadline_context: &ProjectDeadlineContext,
    ) -> Result<ResolveClassification, UnavailableCause> {
        let body = serde_json::to_vec(&request).map_err(|_| UnavailableCause::Decode)?;
        classify_resolve(
            self.call_registry::<ResolveReply>(lease, body, deadline_context)
                .await?,
        )
        .inspect_err(|cause| {
            if *cause == UnavailableCause::Decode {
                self.report_decode_error(
                    "invalid projectId or approval journal sequence in resolve reply",
                );
            }
        })
    }

    async fn enumerate_registry(
        &self,
        lease: &RegistryLease,
        deadline_context: &ProjectDeadlineContext,
    ) -> Result<ProjectsEnumerateResult, UnavailableCause> {
        let body = serde_json::to_vec(&Request::new(ENUMERATE_OP, EnumerateParams::new(None)))
            .map_err(|_| UnavailableCause::Decode)?;
        classify_enumerate(
            self.call_registry::<EnumerateWire>(lease, body, deadline_context)
                .await?,
        )
        .inspect_err(|cause| {
            if *cause == UnavailableCause::Decode {
                self.report_decode_error(
                    "invalid census generation, identity, name, root or approval journal sequence",
                );
            }
        })
    }

    /// Mark the connection as lost so the emitter knows to emit a reconnect
    /// snapshot when it comes back.
    fn mark_disconnected(&self) {
        self.connected.store(false, Ordering::Relaxed);
    }

    /// Record that the registry module answered a request.
    ///
    /// First-reach is LOGGED, not just flagged: this consumer is soft-fail by
    /// design, so a stale dial and a live-but-idle registry are otherwise
    /// byte-identical from outside (weeks of calls to a never-deployed module
    /// produced zero evidence anywhere). One line per process turn-up, and one
    /// more after each real disconnect and recovery, converts flip-day
    /// acceptance from absence-reading into a named positive. The line follows
    /// an answer from the module itself: logging it when the daemon connection
    /// opened printed "reached" before every refused bind on a daemon that
    /// had no registry module at all.
    fn note_registry_answered(&self) {
        self.presence.note_answered();
        if !self.connected.swap(true, Ordering::Relaxed) {
            (self.log)(&format!(
                "[{PREFRONTAL_MODULE_ID}] projects registry reached: module {PROJECTS_MODULE_ID} answered"
            ));
        }
    }

    /// Ask the daemon's catalog within the caller's budget. Running out of
    /// budget is a failed catalog call, never an answer.
    async fn catalog_within(
        link: &dyn RegistryLink,
        deadline_context: &ProjectDeadlineContext,
    ) -> Result<RegistryCatalogAnswer, String> {
        let Some(remaining) = deadline_context.remaining() else {
            return Err("no budget left for the catalog call".to_string());
        };
        tokio::time::timeout(remaining, link.registry_in_catalog())
            .await
            .unwrap_or_else(|_| Err("catalog answer timed out".to_string()))
    }

    /// Decide whether a failed resolve means the registry module is not
    /// registered on this daemon. Only a positive daemon answer counts;
    /// absence is never inferred from a failure.
    ///
    /// The subc client retries a route.open that the daemon refuses with
    /// `unknown_module` inside `call` until the deadline, then reports it as
    /// not sent. Here that makes an unregistered module indistinguishable from
    /// an outage: both surface as Transport or Deadline. Those two causes
    /// therefore ask the daemon's catalog, and only a catalog that answers
    /// without the registry module means absent. Do not replace the probe with
    /// a match on UnknownModule alone: that code reaches this consumer only as
    /// an error frame on a route that already opened, never for a module the
    /// daemon does not know.
    async fn registry_absent_after(
        &self,
        link: &dyn RegistryLink,
        cause: UnavailableCause,
        deadline_context: &ProjectDeadlineContext,
    ) -> bool {
        match cause {
            UnavailableCause::UnknownModule => {}
            UnavailableCause::Transport | UnavailableCause::Deadline => {
                // Registered but not answering (warming, reloading, or down)
                // is refused as retryable, and so is a catalog that could not
                // answer; only a catalog without the registry is absence.
                return self
                    .presence
                    .record_catalog_answer(Self::catalog_within(link, deadline_context).await);
            }
            // The daemon routed the request or the module answered with an
            // error, so the module is registered and a retry can succeed.
            UnavailableCause::TargetUnavailable
            | UnavailableCause::ModuleTimeout
            | UnavailableCause::Decode
            | UnavailableCause::AuthorityError => return false,
        }
        self.presence.note_absent();
        true
    }
}

impl ProjectsConsumer for LazyProjectsConsumer {
    fn attach_derived_parent<'a>(
        &'a self,
        binding: &'a ExecutionBinding,
        container: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), AttachmentError>> + Send + 'a>> {
        Box::pin(async move {
            let deadline = ProjectDeadlineContext::new();
            let client = self.client_before_deadline(&deadline).await?;
            let body = serde_json::to_vec(&attachment_request(binding, container))
                .map_err(|_| UnavailableCause::Decode)?;
            let remaining = deadline.remaining().ok_or(UnavailableCause::Deadline)?;
            let bytes = match self.send(&client, body, remaining).await {
                Err(_) => return Err(UnavailableCause::Deadline.into()),
                Ok(Err(RegistryCallError::Transport(_))) => {
                    return Err(UnavailableCause::Transport.into())
                }
                Ok(Err(RegistryCallError::Module { code, .. })) => {
                    return Err(if attachment_refusal_code(&code) {
                        AttachmentError::Refused(code)
                    } else {
                        AttachmentError::Unavailable(module_error_cause(&code))
                    });
                }
                Ok(Ok(bytes)) => bytes,
            };
            let reply = serde_json::from_slice(&bytes).map_err(|_| UnavailableCause::Decode)?;
            decode_attachment(reply, binding, container)
        })
    }

    fn resolve_admission<'a>(
        &'a self,
        canonical_root: &'a str,
        execution_binding: Option<&'a ExecutionBinding>,
    ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
        Box::pin(async move {
            let result = async {
                let deadline = ProjectDeadlineContext::new();
                let client = self.client_before_deadline(&deadline).await?;
                let mut params = ResolveParams::new(canonical_root.to_owned(), None);
                if let Some(binding) = execution_binding {
                    if binding.incarnation.kind != "token" {
                        return Err(UnavailableCause::Decode);
                    }
                    // The registry takes only the captured root, token and epoch;
                    // project id and common directory remain local storage facts.
                    params.execution_binding =
                        Some(cortexkit_project_identity::ExecutionBinding::new(
                            binding.root.clone(),
                            binding.incarnation.value.clone(),
                            binding.registration_epoch.clone(),
                        ));
                }
                self.resolve_form(&client, Request::new(RESOLVE_OP, params), &deadline)
                    .await
            }
            .await;
            // A request that got no answer has already dropped its connection
            // inside send; a refusal, an unreadable reply, or a request that
            // was never sent keeps it.
            if result.is_ok() {
                self.note_registry_answered();
            }
            result.into()
        })
    }

    fn enumerate<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<ProjectsEnumerateResult, UnavailableCause>> + Send + 'a>>
    {
        Box::pin(async move {
            let deadline_context = ProjectDeadlineContext::new();
            let client = self.client_before_deadline(&deadline_context).await?;
            let result = self.enumerate_registry(&client, &deadline_context).await;
            if result.is_ok() {
                self.note_registry_answered();
            }
            result
        })
    }

    fn resolve<'a>(
        &'a self,
        canonical_root: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async move {
            // The budget starts before the dial, so a slow dial spends it
            // rather than delaying the start of the request's own deadline.
            let deadline_context = ProjectDeadlineContext::new();
            let Ok(client) = self.client_before_deadline(&deadline_context).await else {
                return None;
            };
            match self
                .resolve_form(&client, resolve_request(canonical_root), &deadline_context)
                .await
            {
                Ok(ResolveClassification::Project {
                    project_id,
                    via,
                    implicit,
                    workspace_id,
                    workspace_root,
                    ..
                }) => {
                    self.note_registry_answered();
                    Some(ProjectsResolveResult {
                        project_id,
                        workspace_id,
                        workspace_root,
                        via: Some(
                            match via {
                                ProjectResolveVia::Registered => "registered",
                                ProjectResolveVia::Walk => "walk",
                                ProjectResolveVia::Containment => "containment",
                                ProjectResolveVia::Alias => "alias",
                                ProjectResolveVia::Implicit => "implicit",
                            }
                            .to_string(),
                        ),
                        implicit: Some(implicit),
                        generation: None,
                    })
                }
                Err(_) => None,
            }
        })
    }

    fn stamp_project_id<'a>(
        &'a self,
        input_path: &'a Path,
        deadline_context: &'a ProjectDeadlineContext,
    ) -> Pin<Box<dyn Future<Output = Result<ProjectStampOutcome, ProjectStampError>> + Send + 'a>>
    {
        Box::pin(async move {
            let (canonical_query, derived_project_id) = stamp_input(input_path)?;
            let verdict = self.presence.verdict();
            let client = match self.client_before_deadline(deadline_context).await {
                Ok(client) => client,
                Err(cause) => {
                    return Ok(ProjectStampOutcome::Unavailable {
                        project_id: derived_project_id,
                        cause,
                    });
                }
            };
            // A remembered absence is re-checked against the catalog before
            // every stamp, however recent it is, so a registry that is still
            // missing costs one catalog call rather than a resolve retried until
            // its deadline. Trusting the remembered answer instead (it lasts
            // PEER_ABSENT_VERDICT_TTL) kept answering "absent" for up to two
            // minutes after entorhinal came back from a restart, and every
            // provider registered in that window was filed under the
            // directory-derived id, where peer messages addressed to the
            // project's registered id are never claimed.
            if verdict != PeerVerdict::Unknown
                && self
                    .presence
                    .record_catalog_answer(Self::catalog_within(&*client, deadline_context).await)
            {
                return Ok(ProjectStampOutcome::RegistryAbsent {
                    project_id: derived_project_id,
                });
            }
            let resolve = self
                .resolve_form(
                    &client,
                    resolve_request(&canonical_query),
                    &deadline_context.holding_back_probe_share(),
                )
                .await;
            match resolve {
                Ok(classification) => {
                    self.note_registry_answered();
                    stamp_outcome_from_resolve(derived_project_id, Ok(classification))
                }
                Err(cause) => {
                    if self
                        .registry_absent_after(&*client, cause, deadline_context)
                        .await
                    {
                        Ok(ProjectStampOutcome::RegistryAbsent {
                            project_id: derived_project_id,
                        })
                    } else {
                        stamp_outcome_from_resolve(derived_project_id, Err(cause))
                    }
                }
            }
        })
    }

    fn revalidate_project_id<'a>(
        &'a self,
        stored_project_id: &'a str,
        origin: Option<&'a Path>,
        deadline_context: &'a ProjectDeadlineContext,
    ) -> Pin<Box<dyn Future<Output = ProjectRevalidationOutcome> + Send + 'a>> {
        Box::pin(async move {
            if stored_project_id.is_empty() {
                return ProjectRevalidationOutcome::Unavailable {
                    cause: UnavailableCause::Decode,
                };
            }
            let Some(origin) = origin else {
                return ProjectRevalidationOutcome::NoOrigin;
            };
            // The same canonicalization as stamping, so an unchanged directory
            // produces the same query and therefore the same implicit id.
            let canonical_query = match canonical_query_for_origin(origin) {
                Ok(query) => query,
                Err(ProjectStampError::InvalidOrigin) => {
                    return ProjectRevalidationOutcome::NoOrigin
                }
                // Local absence is the same fact the registry reports as
                // `gone: true`; asking it would only spend a request.
                Err(ProjectStampError::OriginUnclassifiable) => {
                    return ProjectRevalidationOutcome::OriginGone
                }
                Err(ProjectStampError::CanonicalQueryFailure) => {
                    return ProjectRevalidationOutcome::OriginUnreadable
                }
            };
            let verdict = self.presence.verdict();
            let client = match self.client_before_deadline(deadline_context).await {
                Ok(client) => client,
                Err(cause) => return ProjectRevalidationOutcome::Unavailable { cause },
            };
            // The same presence path as stamping: a remembered absence is
            // re-checked against the catalog every time, so revalidation
            // resumes as soon as entorhinal registers again. While it is
            // absent the attempt is a retry, never a confirmation.
            if verdict != PeerVerdict::Unknown
                && self
                    .presence
                    .record_catalog_answer(Self::catalog_within(&*client, deadline_context).await)
            {
                return ProjectRevalidationOutcome::Unavailable {
                    cause: UnavailableCause::UnknownModule,
                };
            }
            let resolve = self
                .resolve_form(
                    &client,
                    resolve_request(&canonical_query),
                    &deadline_context.holding_back_probe_share(),
                )
                .await;
            match resolve {
                Ok(_) => self.note_registry_answered(),
                Err(cause) => {
                    if self
                        .registry_absent_after(&*client, cause, deadline_context)
                        .await
                    {
                        return ProjectRevalidationOutcome::Unavailable {
                            cause: UnavailableCause::UnknownModule,
                        };
                    }
                }
            }
            revalidation_outcome_from_resolve(resolve)
        })
    }

    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }
}

/// Dials the registry over a subc daemon connection file.
struct SubcRegistryDialer {
    connection_file: PathBuf,
    project_root: PathBuf,
}

impl RegistryDialer for SubcRegistryDialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RegistryLink>, String>> {
        Box::pin(async move {
            let client =
                ProjectsConsumerClient::connect(&self.connection_file, &self.project_root).await?;
            Ok(Arc::new(client) as Arc<dyn RegistryLink>)
        })
    }
}

/// The registry link uses the process-wide transport for its bind identity.
struct ProjectsConsumerClient {
    connection_file: PathBuf,
    identity: BindIdentity,
}

impl ProjectsConsumerClient {
    async fn connect(connection_file: &Path, _project_root: &Path) -> Result<Self, String> {
        let client = Self {
            connection_file: connection_file.to_path_buf(),
            identity: BindIdentity::new(
                prefrontal_core::MODULE_ID.to_string(),
                "projects-consumer".to_string(),
            ),
        };
        client
            .route()
            .consumer()
            .await
            .map_err(|error| format!("connect projects consumer: {error}"))?;
        Ok(client)
    }

    fn route(&self) -> Arc<crate::entorhinal_route::ManagementRoute> {
        crate::entorhinal_route::ManagementRoute::shared(
            &self.connection_file,
            self.identity.clone(),
        )
    }
}

impl RegistryLink for ProjectsConsumerClient {
    fn call(
        &self,
        body: Vec<u8>,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<u8>, RegistryCallError>> {
        Box::pin(async move {
            let opts = CallOptions {
                timeout,
                ..CallOptions::default()
            };
            self.route()
                .call(
                    body,
                    opts.clone(),
                    opts,
                    crate::entorhinal_route::Retry::Transport,
                )
                .await
                .map_err(|error| match error {
                    crate::entorhinal_route::RouteError::Open(CallError::Module(body))
                    | crate::entorhinal_route::RouteError::Request(CallError::Module(body)) => {
                        RegistryCallError::Module {
                            code: body.code,
                            message: body.message,
                        }
                    }
                    other => RegistryCallError::Transport(other.to_string()),
                })
        })
    }

    fn registry_in_catalog(&self) -> BoxFuture<'_, Result<RegistryCatalogAnswer, String>> {
        Box::pin(async move {
            let catalog = self
                .route()
                .consumer()
                .await
                .map_err(|error| error.to_string())?
                .catalog_for(PROJECTS_MODULE_ID, "")
                .await
                .map_err(|error| error.to_string())?;
            // Any entry counts, ready or not: a module that is warming or
            // reloading is registered, and its binds must keep retrying.
            Ok(
                if catalog
                    .modules
                    .iter()
                    .any(|module| module.module_id == PROJECTS_MODULE_ID)
                {
                    RegistryCatalogAnswer::Registered
                } else {
                    RegistryCatalogAnswer::NotRegistered
                },
            )
        })
    }
}

/// Build a ProjectsConsumer from the persisted config. When disabled or the
/// connection path is missing, returns the no-op consumer so every path fails
/// open. The connection file is resolved relative to the project root when it
/// is not absolute.
pub fn build_projects_consumer(
    config: &ProjectsRegistryConfig,
    project_root: &Path,
) -> Arc<dyn ProjectsConsumer> {
    if !config.enabled {
        return Arc::new(DisabledProjectsConsumer);
    }
    let Some(connection) = config.connection.as_ref() else {
        eprintln!("[projects] registry enabled but no connection path configured: failing open");
        return Arc::new(DisabledProjectsConsumer);
    };
    let connection_path = if Path::new(connection).is_absolute() {
        PathBuf::from(connection)
    } else {
        project_root.join(connection)
    };
    if !connection_path.exists() {
        eprintln!(
            "[projects] registry connection file not found at {}: failing open",
            connection_path.display()
        );
        return Arc::new(DisabledProjectsConsumer);
    }
    Arc::new(LazyProjectsConsumer::new(
        connection_path,
        project_root.to_path_buf(),
    ))
}

// ---------------------------------------------------------------------------
// Liveness emitter core
// ---------------------------------------------------------------------------

/// Tracks current sessions and forwards every observation to the ordered KV writer.
pub struct SessionLivenessEmitter {
    /// Updated while mutating `tracked`, so health needs only an atomic load.
    tracked_count: AtomicUsize,
    tracked: AsyncMutex<HashMap<String, TrackedSession>>,
    intake: OnceLock<mpsc::UnboundedSender<LivenessCommand>>,
    residence_store: Option<Arc<prefrontal_core_store::AlfonsoCoreStore>>,
    kv: OnceLock<crate::bus::session_liveness::Handle>,
}

#[derive(Debug, Clone)]
struct TrackedSession {
    state: SessionLivenessState,
    last_activity_ms: i64,
    harness: String,
    project_id_hint: Option<String>,
    canonical_root: String,
}

enum LivenessObservation {
    Transition {
        session_id: String,
        harness: String,
        project_id_hint: Option<String>,
        canonical_root: String,
        state: SessionLivenessState,
        last_activity_ms: i64,
    },
    Gone(String),
    Snapshot(oneshot::Sender<Vec<SessionLivenessEntry>>),
    KvConnect {
        kv: Arc<dyn crate::bus::session_liveness::Kv>,
        placement_changed: Arc<tokio::sync::Notify>,
    },
}

type LivenessCommand = (LivenessObservation, oneshot::Sender<()>);

use std::collections::HashMap;

fn snapshot_sessions(tracked: &HashMap<String, TrackedSession>) -> Vec<SessionLivenessEntry> {
    tracked
        .iter()
        .map(|(session_id, session)| SessionLivenessEntry {
            session_id: session_id.clone(),
            harness: session.harness.clone(),
            project_id_hint: session.project_id_hint.clone(),
            canonical_root: session.canonical_root.clone(),
            state: session.state,
            last_activity_ms: session.last_activity_ms,
        })
        .collect()
}

impl SessionLivenessEmitter {
    pub fn new() -> Self {
        Self {
            tracked_count: AtomicUsize::new(0),
            tracked: AsyncMutex::new(HashMap::new()),
            intake: OnceLock::new(),
            residence_store: None,
            kv: OnceLock::new(),
        }
    }

    pub fn with_residence_store(
        mut self,
        store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
    ) -> Self {
        self.residence_store = Some(store);
        self
    }

    /// Switch the ordered KV writer to a new connection and reconcile its keys.
    /// The switch is queued behind every earlier write, so the writer also
    /// publishes liveness observed before the bus connected.
    pub fn connect_session_liveness_kv(
        self: &Arc<Self>,
        connection: cortexkit_bus_nats::NatsConnection,
        bucket: String,
        projects: &SharedProjectsConsumer,
    ) -> BoxFuture<'static, ()> {
        if crate::bus::session_liveness::bucket_spec().is_none() {
            tracing::warn!(module_id = prefrontal_core::MODULE_ID, "session liveness KV not started: bus-naming declares no session-liveness bucket for the module, so session liveness is not published and Entorhinal reads every session as unknown");
            return Box::pin(async {});
        }
        self.enqueue_observation(LivenessObservation::KvConnect {
            kv: Arc::new(crate::bus::session_liveness::NatsKv::new(
                connection, bucket,
            )),
            placement_changed: projects.placement_changed.clone(),
        })
    }

    /// Queue a transition immediately, in caller order, even if the returned
    /// future is dropped. Awaiting it waits until tracking and KV enqueueing finish.
    pub fn observe_transition(
        self: &Arc<Self>,
        session_id: &str,
        harness: &str,
        project_id_hint: Option<String>,
        canonical_root: String,
        new_state: SessionLivenessState,
        last_activity_ms: i64,
    ) -> BoxFuture<'static, ()> {
        self.enqueue_observation(LivenessObservation::Transition {
            session_id: session_id.to_string(),
            harness: harness.to_string(),
            project_id_hint,
            canonical_root,
            state: new_state,
            last_activity_ms,
        })
    }

    fn enqueue_observation(
        self: &Arc<Self>,
        observation: LivenessObservation,
    ) -> BoxFuture<'static, ()> {
        let sender = self.intake.get_or_init(|| {
            let (sender, mut receiver) = mpsc::unbounded_channel::<LivenessCommand>();
            // A weak reference lets dropping the emitter close the intake queue.
            let emitter = Arc::downgrade(self);
            tokio::spawn(async move {
                while let Some((observation, reply)) = receiver.recv().await {
                    let Some(emitter) = emitter.upgrade() else {
                        break;
                    };
                    match observation {
                        LivenessObservation::Transition {
                            session_id,
                            harness,
                            project_id_hint,
                            canonical_root,
                            state,
                            last_activity_ms,
                        } => {
                            let entry = SessionLivenessEntry {
                                session_id: session_id.clone(),
                                harness: harness.clone(),
                                project_id_hint: project_id_hint.clone(),
                                canonical_root: canonical_root.clone(),
                                state,
                                last_activity_ms,
                            };
                            emitter
                                .apply_transition(
                                    &session_id,
                                    &harness,
                                    project_id_hint,
                                    canonical_root,
                                    state,
                                    last_activity_ms,
                                )
                                .await;
                            if !entry.canonical_root.is_empty() {
                                if let Some(kv) = emitter.kv.get() {
                                    kv.observe(entry);
                                }
                            }
                        }
                        LivenessObservation::Gone(session_id) => {
                            emitter.apply_gone(&session_id).await;
                            if let Some(kv) = emitter.kv.get() {
                                kv.gone(session_id);
                            }
                        }
                        LivenessObservation::Snapshot(reply) => {
                            let _ = reply.send(snapshot_sessions(&*emitter.tracked.lock().await));
                        }
                        LivenessObservation::KvConnect {
                            kv,
                            placement_changed,
                        } => {
                            if let Some(store) = &emitter.residence_store {
                                let handle = emitter.kv.get_or_init(|| {
                                    crate::bus::session_liveness::Handle::spawn(
                                        store.clone(),
                                        placement_changed,
                                    )
                                });
                                handle
                                    .connect(kv, snapshot_sessions(&*emitter.tracked.lock().await));
                            }
                        }
                    };
                    let _ = reply.send(());
                }
            });
            sender
        });
        let (reply, received) = oneshot::channel();
        let _ = sender.send((observation, reply));
        Box::pin(async move {
            let _ = received.await;
        })
    }

    async fn apply_transition(
        &self,
        session_id: &str,
        harness: &str,
        project_id_hint: Option<String>,
        canonical_root: String,
        state: SessionLivenessState,
        last_activity_ms: i64,
    ) {
        if canonical_root.is_empty() {
            return;
        }
        let mut tracked = self.tracked.lock().await;
        tracked.insert(
            session_id.to_string(),
            TrackedSession {
                state,
                last_activity_ms,
                harness: harness.to_string(),
                project_id_hint,
                canonical_root,
            },
        );
        self.tracked_count.store(tracked.len(), Ordering::Relaxed);
    }

    /// Drop a session from tracking and queue its removal in the KV writer.
    pub fn observe_gone(self: &Arc<Self>, session_id: &str) -> BoxFuture<'static, ()> {
        self.enqueue_observation(LivenessObservation::Gone(session_id.to_string()))
    }

    async fn apply_gone(&self, session_id: &str) {
        let mut tracked = self.tracked.lock().await;
        tracked.remove(session_id);
        self.tracked_count.store(tracked.len(), Ordering::Relaxed);
    }

    /// Precomputed emitter population for memory-only health reporting.
    pub fn tracked_session_count(&self) -> usize {
        self.tracked_count.load(Ordering::Relaxed)
    }

    /// Read the current population after applying observations already queued.
    pub async fn snapshot_sessions(self: &Arc<Self>) -> Vec<SessionLivenessEntry> {
        let (reply, received) = oneshot::channel();
        self.enqueue_observation(LivenessObservation::Snapshot(reply))
            .await;
        received.await.unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    include!("projects_consumer_identity_tests.rs");
    use std::sync::{atomic::AtomicU64, Mutex};

    struct PlacementFeed(std::sync::Mutex<Result<ProjectsEnumerateResult, UnavailableCause>>);
    impl ProjectsConsumer for PlacementFeed {
        fn enumerate(
            &self,
        ) -> Pin<
            Box<dyn Future<Output = Result<ProjectsEnumerateResult, UnavailableCause>> + Send + '_>,
        > {
            Box::pin(async { self.0.lock().unwrap().clone() })
        }
        fn resolve<'a>(
            &'a self,
            _: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
            Box::pin(async { None })
        }

        fn is_connected(&self) -> bool {
            true
        }
    }
    include!("projects_consumer_rootless_tests.rs");

    #[tokio::test]
    async fn placement_refresh_skips_unchanged_census_and_outage_keeps_last_good_membership() {
        let dir = prefrontal_test_support::ScratchDir::new("placement-refresh");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "placement-refresh",
                dir.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
        let census = ProjectsEnumerateResult {
            generation: 3,
            workspaces: vec![EnumeratedWorkspace {
                workspace_id: "ws".into(),
                name: "Ocean".into(),
                root: None,
            }],
            projects: vec![EnumeratedProject {
                rootless: false,
                project_id: "p".into(),
                name: "Project".into(),
                workspace_id: Some("ws".into()),
                roots: vec!["/last-good".into()],
                root_records: None,
                implicit: false,
                ref_kind: "registered".into(),
                device_fingerprint: None,
                last_route_activity_ms: None,
            }],
        };
        let feed = Arc::new(PlacementFeed(std::sync::Mutex::new(Ok(census))));
        let consumer = SharedProjectsConsumer::new(feed.clone());
        refresh_agent_placement(&store, &consumer).await.unwrap();
        assert_eq!(
            store.workspace_name("ws").unwrap().as_deref(),
            Some("Ocean")
        );
        assert_eq!(
            store.project_names().unwrap().get("p").map(String::as_str),
            Some("Project")
        );
        let observer = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
        observer
            .execute("UPDATE agent_placement_state SET last_success_ms=0", [])
            .unwrap();
        observer.execute_batch("CREATE TRIGGER reject_placement_poll_write BEFORE UPDATE ON agent_placement_state BEGIN SELECT RAISE(ABORT, 'unchanged census must not write'); END;").unwrap();
        let before = store.agent_placement_snapshot().unwrap().unwrap();
        consumer
            .placement_last_success_ms
            .store(1, Ordering::Relaxed);
        refresh_agent_placement(&store, &consumer.clone())
            .await
            .unwrap();
        assert_eq!(store.agent_placement_snapshot().unwrap().unwrap(), before);
        assert!(consumer.placement_last_success_ms().unwrap() > 1);
        observer
            .execute_batch("DROP TRIGGER reject_placement_poll_write")
            .unwrap();
        feed.0.lock().unwrap().as_mut().unwrap().generation = 4;
        refresh_agent_placement(&store, &consumer).await.unwrap();
        // A restarted Projects authority can reuse a generation. Compare the
        // membership too, so an equal watermark cannot hide changed roots.
        feed.0.lock().unwrap().as_mut().unwrap().projects[0].roots = vec!["/new-root".into()];
        refresh_agent_placement(&store, &consumer).await.unwrap();
        feed.0.lock().unwrap().as_mut().unwrap().projects[0].name = "Renamed project".into();
        refresh_agent_placement(&store, &consumer).await.unwrap();
        assert_eq!(
            store.project_names().unwrap().get("p").map(String::as_str),
            Some("Renamed project")
        );
        feed.0.lock().unwrap().as_mut().unwrap().workspaces[0].name = "Ocean Lab".into();
        refresh_agent_placement(&store, &consumer).await.unwrap();
        let success = consumer.placement_last_success_ms();
        *feed.0.lock().unwrap() = Err(UnavailableCause::TargetUnavailable);
        assert!(refresh_agent_placement(&store, &consumer).await.is_err());
        assert_eq!(consumer.placement_last_success_ms(), success);
        let placement = store.agent_placement_snapshot().unwrap().unwrap();
        assert_eq!(placement.watermark, "4");
        assert_eq!(placement.projects[0].roots, ["/new-root"]);
        assert_eq!(
            store.workspace_name("ws").unwrap().as_deref(),
            Some("Ocean Lab")
        );
    }

    #[tokio::test]
    async fn liveness_kv_receives_snapshot_then_every_transition_and_gone_in_caller_order() {
        #[derive(Default)]
        struct RecordingKv {
            events: Mutex<Vec<String>>,
            changed: tokio::sync::Notify,
        }
        #[async_trait::async_trait]
        impl crate::bus::session_liveness::Kv for RecordingKv {
            async fn keys(&self) -> Result<Vec<String>, String> {
                Ok(vec![])
            }
            async fn put(&self, key: &str, value: Vec<u8>) -> Result<(), String> {
                if key != "_reconciled" {
                    let value: Value = serde_json::from_slice(&value).unwrap();
                    self.events.lock().unwrap().push(format!(
                        "{}:{}",
                        value["state"].as_str().unwrap(),
                        value["lastActivityMs"]
                    ));
                    self.changed.notify_one();
                }
                Ok(())
            }
            async fn delete(&self, key: &str) -> Result<(), String> {
                if key != "_reconciled" {
                    self.events.lock().unwrap().push("gone".into());
                    self.changed.notify_one();
                }
                Ok(())
            }
        }
        let dir = prefrontal_test_support::ScratchDir::new("ordered-session-kv");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "ordered-session-kv",
                dir.path().join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        let emitter = Arc::new(SessionLivenessEmitter::new().with_residence_store(store));
        let kv = Arc::new(RecordingKv::default());
        drop(emitter.observe_transition(
            "s1",
            "broca",
            None,
            "/repo".into(),
            SessionLivenessState::Active,
            1,
        ));
        drop(emitter.enqueue_observation(LivenessObservation::KvConnect {
            kv: kv.clone(),
            placement_changed: Arc::new(tokio::sync::Notify::new()),
        }));
        drop(emitter.observe_transition(
            "s1",
            "broca",
            None,
            "/repo".into(),
            SessionLivenessState::Idle,
            2,
        ));
        drop(emitter.observe_transition(
            "s1",
            "broca",
            None,
            "/repo".into(),
            SessionLivenessState::Active,
            3,
        ));
        drop(emitter.observe_gone("s1"));
        assert!(emitter.snapshot_sessions().await.is_empty());
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let changed = kv.changed.notified();
                if kv.events.lock().unwrap().len() >= 4 {
                    break;
                }
                changed.await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            *kv.events.lock().unwrap(),
            ["active:1", "idle:2", "active:3", "gone"]
        );
    }

    #[tokio::test]
    async fn liveness_tracking_keeps_latest_observation_and_health_count() {
        let emitter = Arc::new(SessionLivenessEmitter::new());
        drop(emitter.observe_transition(
            "s1",
            "broca",
            None,
            "/repo".into(),
            SessionLivenessState::Active,
            1,
        ));
        drop(emitter.observe_transition(
            "s1",
            "pi",
            Some("p".into()),
            "/repo/new".into(),
            SessionLivenessState::Idle,
            2,
        ));
        drop(emitter.observe_transition(
            "s2",
            "broca",
            None,
            "/other".into(),
            SessionLivenessState::Active,
            3,
        ));
        let sessions = emitter.snapshot_sessions().await;
        assert_eq!(sessions.len(), 2);
        assert_eq!(emitter.tracked_session_count(), 2);
        let session = sessions.iter().find(|s| s.session_id == "s1").unwrap();
        assert_eq!(session.harness, "pi");
        assert_eq!(session.project_id_hint.as_deref(), Some("p"));
        assert_eq!(session.canonical_root, "/repo/new");
        assert_eq!(session.state, SessionLivenessState::Idle);
        assert_eq!(session.last_activity_ms, 2);
        let _tracking = emitter.tracked.lock().await;
        assert_eq!(emitter.tracked_session_count(), 2);
    }

    #[tokio::test]
    async fn liveness_gone_removes_tracking_in_caller_order() {
        let emitter = Arc::new(SessionLivenessEmitter::new());
        drop(emitter.observe_transition(
            "s1",
            "broca",
            None,
            "/repo".into(),
            SessionLivenessState::Active,
            1,
        ));
        drop(emitter.observe_gone("s1"));
        assert!(emitter.snapshot_sessions().await.is_empty());
        assert_eq!(emitter.tracked_session_count(), 0);
        emitter.observe_gone("unknown").await;
        assert_eq!(emitter.tracked_session_count(), 0);
    }

    #[tokio::test]
    async fn liveness_empty_directory_session_is_omitted() {
        let emitter = Arc::new(SessionLivenessEmitter::new());
        emitter
            .observe_transition(
                "s1",
                "broca",
                None,
                String::new(),
                SessionLivenessState::Active,
                1,
            )
            .await;
        assert!(emitter.snapshot_sessions().await.is_empty());
        assert_eq!(emitter.tracked_session_count(), 0);
    }

    #[test]
    fn projects_registry_config_defaults_to_disabled() {
        let config = ProjectsRegistryConfig::default();
        assert!(!config.enabled);
        assert!(config.connection.is_none());
    }

    #[test]
    fn projects_registry_config_from_json_parses_camel_case() {
        let raw = serde_json::to_string(&serde_json::json!({
            "enabled": true,
            "connection": "/path/to/subc-connection.json"
        }))
        .unwrap();
        let config = ProjectsRegistryConfig::from_json(&raw);
        assert!(config.enabled);
        assert_eq!(
            config.connection,
            Some("/path/to/subc-connection.json".to_string())
        );
    }

    #[test]
    fn projects_registry_config_from_bad_json_falls_back_to_default() {
        let config = ProjectsRegistryConfig::from_json("not json");
        assert!(!config.enabled);
    }

    /// The persisted row can carry the set op's request envelope. Parsing the
    /// wrapper as an ignorable unknown key silently rehydrated an ENABLED
    /// registry as the disabled default on every restart; the envelope must
    /// descend, not default.
    #[test]
    fn projects_registry_config_from_json_descends_the_request_envelope() {
        let raw = serde_json::to_string(&serde_json::json!({
            "projectsRegistry": {
                "enabled": true,
                "connection": "/path/to/subc-connection.json"
            }
        }))
        .unwrap();
        let config = ProjectsRegistryConfig::from_json(&raw);
        assert!(
            config.enabled,
            "enveloped enabled config must not rehydrate as disabled"
        );
        assert_eq!(
            config.connection,
            Some("/path/to/subc-connection.json".to_string())
        );
    }

    #[test]
    fn build_projects_consumer_disabled_returns_disabled() {
        let config = ProjectsRegistryConfig::default();
        let consumer = build_projects_consumer(&config, Path::new("/repo"));
        assert!(!consumer.is_connected());
    }

    #[test]
    fn build_projects_consumer_enabled_without_connection_returns_disabled() {
        let config = ProjectsRegistryConfig {
            enabled: true,
            connection: None,
        };
        let consumer = build_projects_consumer(&config, Path::new("/repo"));
        assert!(!consumer.is_connected());
    }

    #[test]
    fn build_projects_consumer_enabled_with_missing_file_returns_disabled() {
        let config = ProjectsRegistryConfig {
            enabled: true,
            connection: Some("/nonexistent/path.json".to_string()),
        };
        let consumer = build_projects_consumer(&config, Path::new("/repo"));
        assert!(!consumer.is_connected());
    }

    /// Pins the SERVED entorhinal wire shape: `resolve` takes exactly one
    /// parameter, `canonicalRoot` (entorhinal-module main.rs:554-557).
    #[test]
    fn resolve_forms_are_explicit_and_non_inferable() {
        let canonical = serde_json::to_value(resolve_request("/canonical/project")).unwrap();
        assert_eq!(
            canonical,
            json!({"method": "resolve", "params": {"canonicalRoot": "/canonical/project"}})
        );

        let manifest: Value = serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/d1-resolve-contract.json"
        ))
        .unwrap();
        assert_eq!(validate_d1_resolve_contract_manifest(&manifest), Ok(()));

        // A revalidation form that sends the stored project id instead of the
        // stored origin directory must be refused: entorhinal's resolve accepts
        // only the directory parameter and rejects this as invalid_params.
        let mut drifted = manifest.clone();
        drifted["forms"][1]["transport"] =
            json!({"method": "resolve", "params": {"projectId": "${project_id}"}});
        assert!(validate_d1_resolve_contract_manifest(&drifted).is_err());
        let mut no_gone = manifest;
        no_gone["reply_fields"] = json!(["projectId", "via"]);
        assert!(validate_d1_resolve_contract_manifest(&no_gone).is_err());
    }

    #[test]
    fn resolve_decode_requires_complete_shape_and_accepts_unknown_via() {
        for (wire_via, expected_via) in [
            ("implicit", ProjectResolveVia::Implicit),
            ("root", ProjectResolveVia::Registered),
            ("future-value", ProjectResolveVia::Implicit),
        ] {
            let resolved = decode_resolve_envelope(json!({"result": {
                "projectId": "id", "via": wire_via, "gone": false,
                "generation": 1, "incarnation": "fixture-process", "unknownOptional": true,
            }}))
            .unwrap();
            assert!(matches!(resolved, ResolveClassification::Project {
            project_id, via, gone: Some(false), ..
        } if project_id == "id" && via == expected_via));
        }
        for malformed in [
            json!({}),
            json!({"result": null}),
            json!({"result": {}}),
            json!({"result": {"projectId":"id", "via":"root"}}),
            json!({"result": {"projectId":"", "via":"root", "gone":false,
            "generation":1, "incarnation":"fixture-process"}}),
            json!({"result": {"projectId":42, "via":"root", "gone":false,
            "generation":1, "incarnation":"fixture-process"}}),
            json!({"result": {"projectId":"id", "via":"root", "gone":"yes",
            "generation":1, "incarnation":"fixture-process"}}),
        ] {
            assert_eq!(
                decode_resolve_envelope(malformed),
                Err(UnavailableCause::Decode)
            );
        }
    }

    fn decoded_workspace_root(value: Value) -> Result<Option<String>, UnavailableCause> {
        match decode_resolve_envelope(value)? {
            ResolveClassification::Project { workspace_root, .. } => Ok(workspace_root),
        }
    }

    #[test]
    fn resolve_decode_carries_workspace_root_and_tolerates_its_absence() {
        // An authority older than entorhinal 0.1.5 omits the key entirely.
        assert_eq!(
            decoded_workspace_root(
                json!({ "result": { "generation": 1, "incarnation": "fixture-process", "gone": false, "projectId": "id", "via": "root" } })
            ),
            Ok(None)
        );
        assert_eq!(
            decoded_workspace_root(
                json!({ "result": { "generation": 1, "incarnation": "fixture-process", "gone": false,
                "projectId": "id", "via": "root", "workspaceId": null, "workspaceRoot": null,
            } })
            ),
            Ok(None)
        );
        // Workspace membership comes only from the reply, not the member path.
        assert_eq!(
            decoded_workspace_root(
                json!({ "result": { "generation": 1, "incarnation": "fixture-process",
                "projectId": "subconscious",
                "via": "root",
                "gone": false,
                "workspaceId": "cortexkit",
                "workspaceRoot": "/Users/example/projects/sample-app",
            } })
            ),
            Ok(Some("/Users/example/projects/sample-app".to_string()))
        );
        assert_eq!(
            decoded_workspace_root(
                json!({ "result": { "generation": 1, "incarnation": "fixture-process", "gone": false,
                "projectId": "id", "via": "root", "workspaceRoot": 7,
            } })
            ),
            Err(UnavailableCause::Decode)
        );
        // Enumerated workspace summaries carry the same field as `root`.
        let enumerated = decode_enumerate_envelope(json!({"result": {
            "incarnation": "fixture-process",
            "workspaces": [
                { "workspaceId": "cortexkit", "name": "CortexKit",
                  "root": "/Users/example/projects/sample-app" },
                { "workspaceId": "rootless", "name": "Rootless", "root": null },
                { "workspaceId": "older", "name": "Older" },
            ],
            "projects": [],
            "generation": 1,
        }}))
        .unwrap();
        let roots: Vec<Option<&str>> = enumerated
            .workspaces
            .iter()
            .map(|workspace| workspace.root.as_deref())
            .collect();
        assert_eq!(
            roots,
            vec![Some("/Users/example/projects/sample-app"), None, None]
        );
    }

    #[test]
    fn unavailable_causes_are_closed_and_module_errors_preserve_transport() {
        let encoded = serde_json::to_value([
            UnavailableCause::UnknownModule,
            UnavailableCause::TargetUnavailable,
            UnavailableCause::ModuleTimeout,
            UnavailableCause::Transport,
            UnavailableCause::Decode,
            UnavailableCause::Deadline,
            UnavailableCause::AuthorityError,
        ])
        .unwrap();
        assert_eq!(
            encoded,
            json!([
                "unknown_module",
                "target_unavailable",
                "module_timeout",
                "transport",
                "decode",
                "deadline",
                "authority_error",
            ])
        );
        assert_eq!(module_error_cause("transport"), UnavailableCause::Transport);
        assert_eq!(module_error_cause(""), UnavailableCause::Transport);
        for respawn in ["module_warming", "module_reloading", "target_unavailable"] {
            assert_eq!(
                module_error_cause(respawn),
                UnavailableCause::TargetUnavailable,
                "{respawn} is the daemon's respawn window, not an authority error"
            );
        }
        assert_eq!(
            module_error_cause("unrecognized_authority_failure"),
            UnavailableCause::AuthorityError
        );
    }

    #[test]
    fn mutation_proof_transport_unavailability_never_mints_terminal_unclassifiable() {
        let transport =
            stamp_outcome_from_resolve("derived-id".to_string(), Err(UnavailableCause::Transport));
        assert_eq!(
            transport,
            Ok(ProjectStampOutcome::Unavailable {
                project_id: "derived-id".to_string(),
                cause: UnavailableCause::Transport,
            })
        );
        assert_ne!(transport, Err(ProjectStampError::OriginUnclassifiable));

        // The handler's implicit result still stamps its id; malformed null
        // cannot become an authoritative miss or a terminal origin verdict.
        assert!(matches!(
            stamp_outcome_from_resolve(
                "derived".into(),
                decode_resolve_envelope(identity_presence_sample())
            ),
            Ok(ProjectStampOutcome::Resolved {
                via: ProjectResolveVia::Implicit,
                ..
            })
        ));
        assert_eq!(
            stamp_outcome_from_resolve(
                "derived".into(),
                decode_resolve_envelope(json!({"result":null}))
            ),
            Ok(ProjectStampOutcome::Unavailable {
                project_id: "derived".into(),
                cause: UnavailableCause::Decode
            })
        );
    }

    #[test]
    fn vanished_origin_is_retryable_until_the_authority_can_classify_it() {
        let vanished_origin = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-route-origin-missing-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        let _ = std::fs::remove_dir_all(&vanished_origin);
        let empty = canonical_query_for_origin(Path::new("")).unwrap_err();
        let vanished = canonical_query_for_origin(&vanished_origin).unwrap_err();

        assert_eq!(empty, ProjectStampError::InvalidOrigin);
        assert_eq!(empty.route_bind_code(), "project_origin_invalid");
        // A vanished origin is a terminal verdict, not a retryable fault: the client
        // parks the instance on this code and re-arms only if the directory returns.
        assert_eq!(vanished, ProjectStampError::OriginUnclassifiable);
        assert_eq!(vanished.route_bind_code(), "project_origin_unclassifiable");

        let log = vanished.route_bind_log_line(&vanished_origin, "opencode", "ses_reclaimed");
        assert!(log.contains(&format!("origin={}", vanished_origin.display())));
        assert!(log.contains("harness=opencode"));
        assert!(log.contains("session=ses_reclaimed"));
        assert!(log.contains("cause=origin_unclassifiable"));
        assert!(log.contains("code=project_origin_unclassifiable"));
    }

    #[test]
    fn resolver_process_fault_on_existing_directory_is_retryable_and_next_query_binds() {
        let origin = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-route-origin-query-fault-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        std::fs::create_dir_all(&origin).unwrap();

        let fault = canonical_query_for_origin_with(&origin, |_| {
            Err(CanonicalProjectQueryError::CanonicalQueryFailure)
        })
        .unwrap_err();
        assert_eq!(fault, ProjectStampError::CanonicalQueryFailure);
        assert_eq!(fault.route_bind_code(), "project_origin_query_failed");
        assert!(fault
            .route_bind_log_line(&origin, "broca", "ses_retry")
            .contains("cause=canonical_query_failure code=project_origin_query_failed"));

        let canonical = canonical_query_for_origin(&origin).unwrap();
        assert!(prefrontal_process::paths_equal(
            std::path::Path::new(&canonical),
            &std::fs::canonicalize(&origin).unwrap(),
        ));
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test]
    async fn disabled_stamp_derives_from_the_shared_canonical_query() {
        let origin = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-project-stamp-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&origin).unwrap();
        let deadline = ProjectDeadlineContext::new();
        let outcome = DisabledProjectsConsumer
            .stamp_project_id(&origin, &deadline)
            .await
            .unwrap();
        let query = canonical_query_for_origin(&origin).unwrap();
        assert_eq!(
            outcome,
            ProjectStampOutcome::Disabled {
                project_id: derive_project_id(&query),
            }
        );
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test]
    async fn revalidation_has_no_path_fallback_when_disabled() {
        let deadline = ProjectDeadlineContext::new();
        let origin = Path::new("/stamped/origin");
        assert_eq!(
            DisabledProjectsConsumer
                .revalidate_project_id("stored-project-id", Some(origin), &deadline)
                .await,
            ProjectRevalidationOutcome::Disabled
        );
        assert_eq!(
            DisabledProjectsConsumer
                .revalidate_project_id("stored-project-id", None, &deadline)
                .await,
            ProjectRevalidationOutcome::NoOrigin
        );
        assert_eq!(
            DisabledProjectsConsumer
                .revalidate_project_id("", Some(origin), &deadline)
                .await,
            ProjectRevalidationOutcome::Unavailable {
                cause: UnavailableCause::Decode,
            }
        );
    }

    #[test]
    fn session_liveness_keeps_canonical_root_as_opaque_transport_data() {
        let entry = SessionLivenessEntry {
            session_id: "session".to_string(),
            harness: prefrontal_core::MODULE_ID.to_string(),
            project_id_hint: Some("opaque-project-id".to_string()),
            canonical_root: "/opaque/origin".to_string(),
            state: SessionLivenessState::Active,
            last_activity_ms: 10,
        };
        let wire = serde_json::to_value(entry).unwrap();
        assert_eq!(
            wire.pointer("/projectIdHint").and_then(Value::as_str),
            Some("opaque-project-id")
        );
        assert_eq!(
            wire.pointer("/canonicalRoot").and_then(Value::as_str),
            Some("/opaque/origin")
        );
        assert!(wire.get("canonicalQuery").is_none());
    }

    #[test]
    fn enumerate_decode_requires_the_complete_census_shape_and_generation() {
        let decoded = decode_enumerate_envelope(json!({
            "result": {
                "incarnation": "fixture-process",
                "workspaces": [{"workspaceId":"ws-1","name":"Workspace"}],
                "projects": [{
                    "projectId":"project-1",
                    "name":"Project",
                    "roots":["/project"],
                    "implicit":false,
                    "refKind":"registered"
                }],
                "generation": 17
            }
        }))
        .expect("complete enumerate reply");
        assert_eq!(decoded.generation, 17);
        assert_eq!(decoded.projects[0].project_id, "project-1");
        assert_eq!(decoded.projects[0].workspace_id, None);

        let placed = decode_enumerate_envelope(json!({
            "result": {
                "incarnation": "fixture-process",
                "workspaces": [{"workspaceId":"ws-1","name":"Workspace"}],
                "projects": [{
                    "projectId":"project-1",
                    "name":"Project",
                    "workspaceId":"ws-1",
                    "roots":["/project"],
                    "implicit":false,
                    "refKind":"registered"
                }],
                "generation": 18
            }
        }))
        .expect("placed project enumerate reply");
        assert_eq!(placed.projects[0].workspace_id.as_deref(), Some("ws-1"));

        for result in [
            json!({"workspaces":[],"projects":[]}),
            json!({"workspaces":[],"projects":[],"generation":-1,"incarnation":"fixture-process"}),
            json!({
                "workspaces":[],
                "projects":[
                    {"projectId":"p","name":"P","roots":[],"implicit":false,"refKind":"registered"},
                    {"projectId":"p","name":"Other","roots":[],"implicit":false,"refKind":"registered"}
                ],
                "generation":1, "incarnation":"fixture-process"
            }),
            json!({
                "workspaces":[],
                "projects":[
                    {"projectId":"p","name":"P","workspaceId":"","roots":[],"implicit":false,"refKind":"registered"}
                ],
                "generation":1, "incarnation":"fixture-process"
            }),
        ] {
            assert_eq!(
                decode_enumerate_envelope(json!({"result": result})),
                Err(UnavailableCause::Decode)
            );
        }
    }

    #[test]
    fn projects_dial_targets_the_served_module_id() {
        // The consumer is soft-fail BY DESIGN, which makes a stale dial the worst
        // kind of rename casualty: when the registry module's served id changes,
        // every consumer path degrades SILENTLY (liveness stops flowing, no error
        // anywhere) instead of failing loudly. This pin turns that silence into a
        // named red test at the moment someone changes either side.
        //
        // Pin the served id to the registry module's own MODULE_ID constant so a
        // rename on either side fails this test instead of silently redirecting consumers.
        assert_eq!(PROJECTS_MODULE_ID, "entorhinal");
    }

    const SCRIPTED_CATALOG_ROUND_TRIP: Duration = Duration::from_millis(100);

    /// What the scripted daemon does with a resolve request.
    #[derive(Clone)]
    enum ScriptedResolve {
        Answers(Value),
        AnswersByRoot(HashMap<String, Value>),
        Fails(RegistryCallError),
        /// Never answers, as a route.open the subc client keeps retrying.
        Hangs,
    }

    /// A daemon connection whose registry answers come from the test. The
    /// dial always succeeds, so every failure below happens after the daemon
    /// connection opened.
    struct ScriptedRegistry {
        resolve: Mutex<ScriptedResolve>,
        catalog: Mutex<Result<RegistryCatalogAnswer, String>>,
        catalog_calls: AtomicU64,
        /// Every request body the consumer sent, decoded, in order.
        bodies: Mutex<Vec<Value>>,
        resolve_calls: AtomicU64,
        /// Connections the consumer opened.
        dials: AtomicU64,
        /// How long each dial takes; `None` dials at once. A delay past the
        /// dial bound stands for a daemon port that accepts no connection.
        dial_delay: Mutex<Option<Duration>>,
    }

    impl RegistryLink for ScriptedRegistry {
        fn call(
            &self,
            body: Vec<u8>,
            _timeout: Duration,
        ) -> BoxFuture<'_, Result<Vec<u8>, RegistryCallError>> {
            self.bodies
                .lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            self.resolve_calls.fetch_add(1, Ordering::Relaxed);
            let answer = self.resolve.lock().unwrap().clone();
            Box::pin(async move {
                match answer {
                    ScriptedResolve::Answers(value) => Ok(serde_json::to_vec(&value).unwrap()),
                    ScriptedResolve::AnswersByRoot(replies) => {
                        let request: Request<ResolveParams> =
                            serde_json::from_slice(&body).unwrap();
                        Ok(serde_json::to_vec(
                            replies
                                .get(&request.params.canonical_root)
                                .expect("scripted root has a reply"),
                        )
                        .unwrap())
                    }
                    ScriptedResolve::Fails(error) => Err(error),
                    ScriptedResolve::Hangs => std::future::pending().await,
                }
            })
        }

        fn registry_in_catalog(&self) -> BoxFuture<'_, Result<RegistryCatalogAnswer, String>> {
            self.catalog_calls.fetch_add(1, Ordering::Relaxed);
            let answer = self.catalog.lock().unwrap().clone();
            // A real catalog answer is a daemon round trip. An instant answer
            // would fit into any leftover budget, even none, and the budget
            // share withheld from the resolve would go unexercised.
            Box::pin(async move {
                tokio::time::sleep(SCRIPTED_CATALOG_ROUND_TRIP).await;
                answer
            })
        }
    }

    struct ScriptedDialer(Arc<ScriptedRegistry>);

    impl RegistryDialer for ScriptedDialer {
        fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RegistryLink>, String>> {
            self.0.dials.fetch_add(1, Ordering::Relaxed);
            let delay = *self.0.dial_delay.lock().unwrap();
            let link = Arc::clone(&self.0) as Arc<dyn RegistryLink>;
            Box::pin(async move {
                if let Some(delay) = delay {
                    tokio::time::sleep(delay).await;
                }
                Ok(link)
            })
        }
    }

    fn transport_failure() -> ScriptedResolve {
        ScriptedResolve::Fails(RegistryCallError::Transport(
            "route.open failed for target entorhinal: unknown_module".to_string(),
        ))
    }

    fn resolved_project() -> ScriptedResolve {
        ScriptedResolve::Answers(json!({
            "result": { "generation": 1, "incarnation": "fixture-process", "gone": false,"projectId": "pj-registered", "via": "registered"}
        }))
    }

    fn scripted_consumer(
        resolve: ScriptedResolve,
        catalog: Result<RegistryCatalogAnswer, String>,
    ) -> (
        LazyProjectsConsumer,
        Arc<ScriptedRegistry>,
        Arc<Mutex<Vec<String>>>,
    ) {
        let registry = Arc::new(ScriptedRegistry {
            resolve: Mutex::new(resolve),
            catalog: Mutex::new(catalog),
            catalog_calls: AtomicU64::new(0),
            bodies: Mutex::new(Vec::new()),
            resolve_calls: AtomicU64::new(0),
            dials: AtomicU64::new(0),
            dial_delay: Mutex::new(None),
        });
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink_lines = Arc::clone(&lines);
        let consumer = LazyProjectsConsumer::with_dialer(
            Arc::new(ScriptedDialer(Arc::clone(&registry))),
            Arc::new(move |line: &str| sink_lines.lock().unwrap().push(line.to_string())),
        );
        (consumer, registry, lines)
    }

    #[tokio::test]
    async fn best_effort_resolve_preserves_workspace_membership_for_policy_and_project_replies() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
        };
        use prefrontal_core_store::policy_domain::{
            PolicyScope, PolicyScopeKind, UpsertPolicyDomainRuleInput,
        };

        let dir = prefrontal_test_support::ScratchDir::new("resolve-workspace-policy");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "resolve-workspace-policy",
                dir.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
        let machine = store.ensure_local_machine_binding().unwrap();
        let agent = store
            .create_agent_row(&CreateAgentRow {
                name: "Workspace policy subject".into(),
                tag: "workspace-policy-subject".into(),
                role: AgentRole::Head,
                project_id: Some("pj-workspace-member".into()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: json!({"version": 1, "server": "local", "session": "ses_ws"})
                        .to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        store
            .upsert_policy_domain_rule(&UpsertPolicyDomainRuleInput {
                domain: "approval".into(),
                gate_id: "plexus.github_write".into(),
                scope: PolicyScope {
                    kind: PolicyScopeKind::Workspace,
                    id: Some("ws-authority".into()),
                },
                verdict: "allow".into(),
                authored_by: "test-user".into(),
                provenance_json: None,
                created_at_ms: 1,
            })
            .unwrap();
        let (consumer, registry, _) = scripted_consumer(
            ScriptedResolve::Answers(json!({
                "result": { "generation": 1, "incarnation": "fixture-process", "gone": false,"projectId": "pj-workspace-member", "via": "root", "workspaceId": "ws-authority"}
            })),
            Err("unused".into()),
        );
        let root = dir.path().to_str().unwrap();
        let request = json!({
            "domain": "approval", "gate_id": "plexus.github_write",
            "subject": {"agent_id": agent.agent_id}, "project_root": root,
        });
        let by_root = crate::policy_ops::dispatch(
            crate::policy_ops::OP_RESOLVE,
            request.clone(),
            &store,
            &consumer,
        )
        .await
        .unwrap();
        assert_eq!(
            by_root["verdict"], "allow",
            "the root form must use the authority's workspace rule"
        );
        *registry.resolve.lock().unwrap() = ScriptedResolve::Answers(json!({"result": {
            "incarnation": "fixture-process",
            "workspaces": [{"workspaceId": "ws-authority", "name": "Workspace"}],
            "projects": [{"projectId": "pj-workspace-member", "name": "Member", "workspaceId": "ws-authority", "roots": [root], "implicit": false, "refKind": "git"}],
            "generation": 1,
        }}));
        let mut id_request = request;
        id_request.as_object_mut().unwrap().remove("project_root");
        id_request["project_id"] = json!("pj-workspace-member");
        let by_id = crate::policy_ops::dispatch(
            crate::policy_ops::OP_RESOLVE,
            id_request,
            &store,
            &consumer,
        )
        .await
        .unwrap();
        assert_eq!(by_root, by_id);
        *registry.resolve.lock().unwrap() = ScriptedResolve::Answers(json!({
            "result": { "generation": 1, "incarnation": "fixture-process", "gone": false,"projectId": "pj-workspace-member", "via": "root", "workspaceId": "ws-authority"}
        }));
        let reply = crate::project_resolve::resolve(&consumer, root)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(reply).unwrap()["workspace_id"],
            "ws-authority"
        );
    }

    #[tokio::test]
    async fn best_effort_resolve_workspace_id_accepts_legacy_null_and_refuses_malformed_replies() {
        let (consumer, registry, _) = scripted_consumer(resolved_project(), Err("unused".into()));
        assert_eq!(consumer.resolve("/repo").await.unwrap().workspace_id, None);
        *registry.resolve.lock().unwrap() = resolve_reply("pj-member", "root", false);
        assert_eq!(consumer.resolve("/repo").await.unwrap().workspace_id, None);
        for malformed in [json!(7), json!(true), json!({}), json!([])] {
            *registry.resolve.lock().unwrap() = ScriptedResolve::Answers(json!({
                "result": { "generation": 1, "incarnation": "fixture-process", "gone": false,"projectId": "pj-member", "via": "root", "workspaceId": malformed}
            }));
            assert!(consumer.resolve("/repo").await.is_none());
            // An unreadable reply is still the registry's answer over a
            // working connection, so the connection and the reached state
            // stay; only a request without an answer drops them.
            assert!(consumer.is_connected());
        }
        assert_eq!(registry.dials.load(Ordering::Relaxed), 1);
    }

    /// `project.resolve` reads registration from the registry's provenance,
    /// not from how the id is spelled: an implicit reply is unregistered
    /// whatever its id looks like, and a worktree of a registered project,
    /// which `via` files under implicit, stays registered.
    #[tokio::test]
    async fn project_resolve_reads_registration_from_the_reply_provenance() {
        let root = std::env::current_dir().unwrap();
        let (consumer, registry, _) = scripted_consumer(resolved_project(), Err("unused".into()));
        for (id, via, registered) in [
            ("pj-implicit2-6c9e7e1bb8a2d4f2", "implicit", false),
            ("pj-implicit1-6c9e7e1bb8a2d4f2", "implicit", false),
            ("pj-home", "worktree", true),
            ("pj-home", "root", true),
        ] {
            *registry.resolve.lock().unwrap() = resolve_reply(id, via, false);
            let reply = crate::project_resolve::resolve(&consumer, root.to_str().unwrap())
                .await
                .unwrap();
            assert_eq!(reply.registered, registered, "{id} via {via}");
            assert_eq!(reply.project_id.as_deref(), Some(id));
        }
    }

    /// Only a request that gets no answer drops the registry connection. A
    /// refusal frame or an unreadable reply came over a working connection,
    /// which the next request reuses instead of dialing again.
    #[tokio::test(start_paused = true)]
    async fn only_a_request_without_an_answer_drops_the_registry_connection() {
        let (consumer, registry, _) = scripted_consumer(resolved_project(), Err("unused".into()));
        let admit = || consumer.resolve_admission("/fixture/lone", None);
        assert!(matches!(admit().await, ProjectAdmission::Resolved { .. }));
        for answer in [
            ScriptedResolve::Fails(RegistryCallError::Module {
                code: "storage_unavailable".into(),
                message: "offline".into(),
            }),
            ScriptedResolve::Answers(json!({
                "result": { "generation": 1, "incarnation": "fixture-process", "gone": false,"projectId": "pj-member", "via": "root", "workspaceId": 7}
            })),
        ] {
            *registry.resolve.lock().unwrap() = answer;
            assert!(matches!(
                admit().await,
                ProjectAdmission::Unavailable { .. }
            ));
        }
        assert_eq!(registry.dials.load(Ordering::Relaxed), 1);
        assert!(consumer.is_connected());

        // A transport failure and an unanswered request each drop the
        // connection they used, so the request after each dials again.
        for no_answer in [transport_failure(), ScriptedResolve::Hangs] {
            *registry.resolve.lock().unwrap() = no_answer;
            assert!(matches!(
                admit().await,
                ProjectAdmission::Unavailable { .. }
            ));
            assert!(!consumer.is_connected());
        }
        assert_eq!(registry.dials.load(Ordering::Relaxed), 2);
        *registry.resolve.lock().unwrap() = resolved_project();
        assert!(matches!(admit().await, ProjectAdmission::Resolved { .. }));
        assert_eq!(registry.dials.load(Ordering::Relaxed), 3);
        assert!(consumer.is_connected());
    }

    /// A daemon port that accepts no connection: the dial never completes in
    /// any time a caller would wait.
    const NEVER: Duration = Duration::from_secs(3_600);

    /// The best-effort resolve spends one three-second budget on the dial and
    /// the request together, rather than starting its budget after the dial.
    #[tokio::test(start_paused = true)]
    async fn best_effort_resolve_spends_one_budget_on_the_dial_and_the_request() {
        let (consumer, registry, _) =
            scripted_consumer(ScriptedResolve::Hangs, Err("unused".into()));
        let ceiling = Duration::from_secs(60);
        for dial_delay in [Duration::from_secs(2), NEVER] {
            *registry.dial_delay.lock().unwrap() = Some(dial_delay);
            let started = Instant::now();
            let resolved = tokio::time::timeout(ceiling, consumer.resolve("/repo")).await;
            assert_eq!(resolved, Ok(None), "dial delay {dial_delay:?}");
            assert_eq!(
                started.elapsed(),
                PROJECTS_CONSUMER_TIMEOUT,
                "dial delay {dial_delay:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn attachment_transport_preserves_producer_refusal_codes() {
        let mut request: Value = serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/attach-request.json"
        ))
        .unwrap();
        let binding = ExecutionBinding {
            project_id: "pj-home".into(),
            root: "/fixture/home".into(),
            common_dir: "/fixture/home/.git".into(),
            incarnation: RootIncarnation {
                kind: "token".into(),
                value: request["params"]["incarnation"].as_str().unwrap().into(),
            },
            registration_epoch: request["params"]["registrationEpoch"]
                .as_str()
                .unwrap()
                .into(),
        };
        let success = serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/attach-ok.json"
        ))
        .unwrap();
        let (consumer, registry, _) =
            scripted_consumer(ScriptedResolve::Answers(success), Err("unused".into()));
        consumer
            .attach_derived_parent(&binding, "/fixture/worktrees")
            .await
            .unwrap();
        assert!(request["params"]["actor"]
            .as_str()
            .is_some_and(prefrontal_core::identity::is_self));
        request["params"]["actor"] = json!(prefrontal_core::MODULE_ID);
        assert_eq!(registry.bodies.lock().unwrap()[0], request);
        let failures: Value = serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/attach-refusals.json"
        ))
        .unwrap();
        for (code, body) in failures.as_object().unwrap() {
            *registry.resolve.lock().unwrap() = ScriptedResolve::Fails(RegistryCallError::Module {
                code: code.clone(),
                message: body["message"].as_str().unwrap().into(),
            });
            assert_eq!(
                consumer
                    .attach_derived_parent(&binding, "/fixture/worktrees")
                    .await,
                Err(AttachmentError::Refused(code.clone()))
            );
        }
        for failure in [
            transport_failure(),
            ScriptedResolve::Hangs,
            ScriptedResolve::Fails(RegistryCallError::Module {
                code: "storage_unavailable".into(),
                message: "offline".into(),
            }),
        ] {
            *registry.resolve.lock().unwrap() = failure;
            assert!(matches!(
                consumer
                    .attach_derived_parent(&binding, "/fixture/worktrees")
                    .await,
                Err(AttachmentError::Unavailable(_))
            ));
        }
    }

    /// Every refusal Entorhinal gives a worktree attachment reaches the
    /// launch caller under its own code, and a code it does not use for that
    /// does not.
    #[test]
    fn attachment_refusals_reach_the_launch_caller_under_their_own_code() {
        use crate::task_lifecycle::launch_admission::{manager_error, refusal};
        let failures: Value = serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/attach-refusals.json"
        ))
        .unwrap();
        for code in failures
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .chain(ATTACHMENT_REFUSAL_CODES.iter().copied())
        {
            assert!(attachment_refusal_code(code), "{code}");
            let error = manager_error(refusal(
                code,
                "/fixture/home",
                "attachment refused",
                "approved",
            ));
            assert_eq!(error.code, code);
        }
        assert!(!attachment_refusal_code("storage_unavailable"));
        let error = manager_error(refusal(
            "storage_unavailable",
            "/fixture/home",
            "attachment refused",
            "approved",
        ));
        assert_eq!(error.code, "invalid_request");
    }

    #[tokio::test(start_paused = true)]
    async fn resolve_binding_uses_the_producer_token_wire_shape_without_changing_storage() {
        let golden: Value = serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/attach-request.json"
        ))
        .unwrap();
        let params = &golden["params"];
        let binding = ExecutionBinding {
            project_id: params["projectId"].as_str().unwrap().into(),
            root: params["root"].as_str().unwrap().into(),
            incarnation: RootIncarnation {
                kind: "token".into(),
                value: params["incarnation"].as_str().unwrap().into(),
            },
            registration_epoch: params["registrationEpoch"].as_str().unwrap().into(),
            common_dir: format!("{}/.git", params["root"].as_str().unwrap()),
        };
        let (consumer, registry, _) = scripted_consumer(resolved_project(), Err("unused".into()));
        consumer
            .resolve_admission(&binding.root, Some(&binding))
            .await;
        let body = registry.bodies.lock().unwrap()[0].clone();
        for field in ["root", "incarnation", "registrationEpoch"] {
            assert_eq!(
                body["params"]["executionBinding"][field], params[field],
                "{field}"
            );
        }
        assert_eq!(
            body["params"]["executionBinding"]
                .as_object()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            serde_json::to_value(&binding).unwrap()["incarnation"],
            json!({"kind":"token", "value":params["incarnation"]})
        );
        registry.bodies.lock().unwrap().clear();
        let mut unsupported = binding.clone();
        unsupported.incarnation.kind = "future-kind".into();
        assert!(matches!(
            consumer
                .resolve_admission(&unsupported.root, Some(&unsupported))
                .await,
            ProjectAdmission::Unavailable {
                cause: UnavailableCause::Decode
            }
        ));
        assert!(registry.bodies.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn admission_preserves_binding_and_distinguishes_outages_from_misses() {
        let (consumer, registry, _) = scripted_consumer(resolved_project(), Err("unused".into()));
        let binding = ExecutionBinding {
            project_id: "pj-lone".into(),
            root: "/fixture/lone".into(),
            incarnation: RootIncarnation {
                kind: "token".into(),
                value: "counter".into(),
            },
            registration_epoch: "epoch".into(),
            common_dir: "/fixture/lone/.git".into(),
        };
        assert!(matches!(
            consumer
                .resolve_admission("/fixture/lone", Some(&binding))
                .await,
            ProjectAdmission::Resolved { .. }
        ));
        assert_eq!(
            registry.bodies.lock().unwrap()[0],
            json!({"method":"resolve", "params": {
                "canonicalRoot":"/fixture/lone",
                "executionBinding": {
                    "root":"/fixture/lone", "incarnation":"counter",
                    "registrationEpoch":"epoch"
                }
            }})
        );
        *registry.resolve.lock().unwrap() = ScriptedResolve::Answers(identity_presence_sample());
        assert_eq!(
            consumer.resolve_admission("/fixture/lone", None).await,
            ProjectAdmission::NotAProject
        );
        for failure in [
            transport_failure(),
            ScriptedResolve::Fails(RegistryCallError::Module {
                code: "storage_unavailable".into(),
                message: "offline".into(),
            }),
            ScriptedResolve::Hangs,
        ] {
            *registry.resolve.lock().unwrap() = failure;
            assert!(matches!(
                consumer.resolve_admission("/fixture/lone", None).await,
                ProjectAdmission::Unavailable { .. }
            ));
        }
        assert!(matches!(
            DisabledProjectsConsumer
                .resolve_admission("/fixture/lone", None)
                .await,
            ProjectAdmission::Unavailable { .. }
        ));
    }

    fn count_lines(lines: &Mutex<Vec<String>>, needle: &str) -> usize {
        lines
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.contains(needle))
            .count()
    }

    fn scratch_origin(label: &str) -> PathBuf {
        let origin = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-registry-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&origin).unwrap();
        origin
    }

    fn implicit_id_for(origin: &Path) -> String {
        derive_project_id(&canonical_query_for_origin(origin).unwrap())
    }

    /// entorhinal's resolve reply for a directory, in its serialized shape
    /// (`ResolveReply`, camelCase, inside the `result` envelope).
    fn resolve_reply(project_id: &str, via: &str, gone: bool) -> ScriptedResolve {
        ScriptedResolve::Answers(json!({
            "result": { "incarnation": "fixture-process",
                "projectId": project_id,
                "workspaceId": null,
                "projectName": null,
                "via": via,
                "gone": gone,
                "generation": 7,
                "canonicalRoot": null,
            }
        }))
    }

    async fn revalidate_against(
        answer: ScriptedResolve,
        stored_project_id: &str,
        origin: Option<&Path>,
    ) -> (ProjectRevalidationOutcome, Vec<Value>) {
        let (consumer, registry, _lines) =
            scripted_consumer(answer, Ok(RegistryCatalogAnswer::Registered));
        let outcome = consumer
            .revalidate_project_id(stored_project_id, origin, &ProjectDeadlineContext::new())
            .await;
        let bodies = registry.bodies.lock().unwrap().clone();
        (outcome, bodies)
    }

    #[tokio::test]
    async fn revalidation_sends_exactly_the_stored_origin_as_canonical_root() {
        let origin = scratch_origin("revalidate-wire");
        let stored = implicit_id_for(&origin);
        let (_, bodies) = revalidate_against(
            resolve_reply(&stored, "implicit", false),
            &stored,
            Some(&origin),
        )
        .await;
        assert_eq!(
            bodies,
            vec![json!({
                "method": "resolve",
                "params": {"canonicalRoot": canonical_query_for_origin(&origin).unwrap()},
            })],
            "one request, and it names the directory rather than the stored id"
        );
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test]
    async fn revalidation_confirms_the_same_implicit_id() {
        let origin = scratch_origin("revalidate-same");
        let stored = implicit_id_for(&origin);
        let (outcome, _) = revalidate_against(
            resolve_reply(&stored, "implicit", false),
            &stored,
            Some(&origin),
        )
        .await;
        assert_eq!(
            outcome,
            ProjectRevalidationOutcome::Confirmed {
                project_id: stored,
                via: ProjectResolveVia::Implicit,
            }
        );
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test]
    async fn revalidation_reports_a_registered_project_now_owning_the_origin() {
        let origin = scratch_origin("revalidate-other");
        let stored = implicit_id_for(&origin);
        let (outcome, _) = revalidate_against(
            resolve_reply("pj-registered", "containment", false),
            &stored,
            Some(&origin),
        )
        .await;
        assert_eq!(
            outcome,
            ProjectRevalidationOutcome::Confirmed {
                project_id: "pj-registered".to_string(),
                via: ProjectResolveVia::Containment,
            },
            "the differing id is passed up for the scheduler's mismatch handling"
        );
        let _ = std::fs::remove_dir_all(origin);
    }

    /// `gone: true` wins even when the id matches: a vanished directory cannot
    /// confirm anything. The origin exists locally here so the request is
    /// sent and the registry's own flag is what decides.
    #[tokio::test]
    async fn revalidation_never_confirms_a_gone_answer() {
        let origin = scratch_origin("revalidate-gone");
        let stored = implicit_id_for(&origin);
        for via in ["implicit", "root", "containment"] {
            let (outcome, bodies) =
                revalidate_against(resolve_reply(&stored, via, true), &stored, Some(&origin)).await;
            assert_eq!(bodies.len(), 1);
            assert_eq!(outcome, ProjectRevalidationOutcome::OriginGone, "via {via}");
        }
        // A reply that omits the flag cannot say the directory exists.
        let (outcome, _) = revalidate_against(
            ScriptedResolve::Answers(json!({"result": { "generation": 1, "incarnation": "fixture-process","projectId": stored, "via": "implicit"}})),
            &stored,
            Some(&origin),
        )
        .await;
        assert_eq!(
            outcome,
            ProjectRevalidationOutcome::Unavailable {
                cause: UnavailableCause::Decode
            }
        );
        let _ = std::fs::remove_dir_all(origin);
    }

    /// While entorhinal is not registered, revalidation is a retry, never a
    /// confirmation or a mismatch. Once it registers again, the very next
    /// attempt re-checks the catalog and resolves, with no wait for the
    /// remembered absence to expire.
    #[tokio::test(start_paused = true)]
    async fn revalidation_retries_during_an_outage_and_resumes_when_entorhinal_returns() {
        let origin = scratch_origin("revalidate-outage");
        let stored = implicit_id_for(&origin);
        let (consumer, registry, _lines) = scripted_consumer(
            transport_failure(),
            Ok(RegistryCatalogAnswer::NotRegistered),
        );
        for _ in 0..2 {
            let outcome = consumer
                .revalidate_project_id(&stored, Some(&origin), &ProjectDeadlineContext::new())
                .await;
            assert_eq!(
                outcome,
                ProjectRevalidationOutcome::Unavailable {
                    cause: UnavailableCause::UnknownModule
                }
            );
        }

        *registry.catalog.lock().unwrap() = Ok(RegistryCatalogAnswer::Registered);
        *registry.resolve.lock().unwrap() = resolve_reply(&stored, "implicit", false);
        let outcome = consumer
            .revalidate_project_id(&stored, Some(&origin), &ProjectDeadlineContext::new())
            .await;
        assert_eq!(
            outcome,
            ProjectRevalidationOutcome::Confirmed {
                project_id: stored,
                via: ProjectResolveVia::Implicit,
            },
            "a returned registry is used at once, not after the absence verdict expires"
        );
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test]
    async fn revalidation_without_a_usable_origin_sends_nothing() {
        let missing = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-registry-revalidate-missing-{}",
            std::process::id()
        ));
        let (outcome, bodies) = revalidate_against(
            resolve_reply("pj-implicit1-0000000000000000", "implicit", false),
            "pj-implicit1-0000000000000000",
            Some(&missing),
        )
        .await;
        assert_eq!(outcome, ProjectRevalidationOutcome::OriginGone);
        assert!(
            bodies.is_empty(),
            "a locally absent origin is not asked about"
        );

        for origin in [None, Some(Path::new("relative/origin"))] {
            let (outcome, bodies) = revalidate_against(
                resolve_reply("pj-implicit1-0000000000000000", "implicit", false),
                "pj-implicit1-0000000000000000",
                origin,
            )
            .await;
            assert_eq!(outcome, ProjectRevalidationOutcome::NoOrigin);
            assert!(bodies.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn registry_reached_is_logged_after_an_answer_not_after_the_daemon_connect() {
        let origin = scratch_origin("reached");
        let (consumer, registry, lines) =
            scripted_consumer(transport_failure(), Ok(RegistryCatalogAnswer::Registered));

        let refused = consumer
            .stamp_project_id(&origin, &ProjectDeadlineContext::new())
            .await
            .unwrap();
        assert!(matches!(refused, ProjectStampOutcome::Unavailable { .. }));
        assert_eq!(
            count_lines(&lines, "projects registry reached"),
            0,
            "the daemon connect succeeded but the registry never answered"
        );
        assert!(!consumer.is_connected());

        *registry.resolve.lock().unwrap() = resolved_project();
        for _ in 0..2 {
            consumer
                .stamp_project_id(&origin, &ProjectDeadlineContext::new())
                .await
                .unwrap();
        }
        assert_eq!(count_lines(&lines, "projects registry reached"), 1);
        assert!(consumer.is_connected());
        let _ = std::fs::remove_dir_all(origin);
    }

    /// A known absence costs each later bind one catalog call and no resolve:
    /// the catalog is cheap to ask, and asking it every time is what lets the
    /// first bind after entorhinal registers again resolve through it.
    #[tokio::test(start_paused = true)]
    async fn an_unregistered_registry_is_logged_once_and_later_binds_ask_only_the_catalog() {
        let origin = scratch_origin("absent-once");
        let (consumer, registry, lines) = scripted_consumer(
            transport_failure(),
            Ok(RegistryCatalogAnswer::NotRegistered),
        );
        let implicit = implicit_id_for(&origin);

        for _ in 0..2 {
            assert_eq!(
                consumer
                    .stamp_project_id(&origin, &ProjectDeadlineContext::new())
                    .await
                    .unwrap(),
                ProjectStampOutcome::RegistryAbsent {
                    project_id: implicit.clone(),
                }
            );
        }
        assert_eq!(count_lines(&lines, REGISTRY_ABSENT_LINE), 1);
        assert_eq!(registry.catalog_calls.load(Ordering::Relaxed), 2);
        assert_eq!(
            registry.resolve_calls.load(Ordering::Relaxed),
            1,
            "the second bind must not retry a resolve the catalog says cannot succeed"
        );

        // A repeat of the same absence long after the first stays quiet.
        tokio::time::advance(crate::peer_presence::PEER_ABSENT_VERDICT_TTL).await;
        consumer
            .stamp_project_id(&origin, &ProjectDeadlineContext::new())
            .await
            .unwrap();
        assert_eq!(registry.catalog_calls.load(Ordering::Relaxed), 3);
        assert_eq!(registry.resolve_calls.load(Ordering::Relaxed), 1);
        assert_eq!(count_lines(&lines, REGISTRY_ABSENT_LINE), 1);
        let _ = std::fs::remove_dir_all(origin);
    }

    /// Entorhinal restarting is a few seconds without it. The absence learned
    /// during those seconds must not outlive them: the first stamp after it
    /// registers again resolves the registered id, with no wait for the
    /// remembered answer to expire.
    #[tokio::test(start_paused = true)]
    async fn an_absence_is_forgotten_as_soon_as_entorhinal_registers_again() {
        let origin = scratch_origin("absent-then-back");
        let (consumer, registry, lines) = scripted_consumer(
            transport_failure(),
            Ok(RegistryCatalogAnswer::NotRegistered),
        );
        assert!(matches!(
            consumer
                .stamp_project_id(&origin, &ProjectDeadlineContext::new())
                .await
                .unwrap(),
            ProjectStampOutcome::RegistryAbsent { .. }
        ));

        // Entorhinal registers again a few seconds later, well inside the time
        // an absence used to be trusted for.
        *registry.resolve.lock().unwrap() = resolved_project();
        *registry.catalog.lock().unwrap() = Ok(RegistryCatalogAnswer::Registered);
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(
            consumer
                .stamp_project_id(&origin, &ProjectDeadlineContext::new())
                .await
                .unwrap(),
            ProjectStampOutcome::Resolved {
                project_id: "pj-registered".to_string(),
                via: ProjectResolveVia::Registered,
            }
        );
        assert_eq!(count_lines(&lines, REGISTRY_RETURNED_LINE), 1);
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test(start_paused = true)]
    async fn a_budget_spent_to_the_instant_is_expired() {
        let context = ProjectDeadlineContext::with_timeout(Duration::ZERO);
        assert_eq!(context.remaining(), None);
        assert!(context.is_expired());
        let context = ProjectDeadlineContext::with_timeout(Duration::from_millis(10));
        assert!(!context.is_expired());
        tokio::time::advance(Duration::from_millis(10)).await;
        assert!(context.is_expired());
    }

    #[tokio::test(start_paused = true)]
    async fn a_hung_resolve_still_leaves_budget_for_the_catalog_answer() {
        // A refused route.open is retried until its budget runs out; the catalog
        // answer must still be allowed to complete within the same overall budget.
        let origin = scratch_origin("absent-hung");
        let (consumer, _registry, _lines) = scripted_consumer(
            ScriptedResolve::Hangs,
            Ok(RegistryCatalogAnswer::NotRegistered),
        );
        assert_eq!(
            consumer
                .stamp_project_id(&origin, &ProjectDeadlineContext::new())
                .await
                .unwrap(),
            ProjectStampOutcome::RegistryAbsent {
                project_id: implicit_id_for(&origin),
            }
        );
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test(start_paused = true)]
    async fn a_registry_that_registers_later_resolves_the_next_bind_and_says_so() {
        let origin = scratch_origin("absent-then-present");
        let (consumer, registry, lines) = scripted_consumer(
            transport_failure(),
            Ok(RegistryCatalogAnswer::NotRegistered),
        );
        assert_eq!(
            consumer
                .stamp_project_id(&origin, &ProjectDeadlineContext::new())
                .await
                .unwrap(),
            ProjectStampOutcome::RegistryAbsent {
                project_id: implicit_id_for(&origin),
            }
        );

        *registry.resolve.lock().unwrap() = resolved_project();
        *registry.catalog.lock().unwrap() = Ok(RegistryCatalogAnswer::Registered);
        tokio::time::advance(crate::peer_presence::PEER_ABSENT_VERDICT_TTL).await;
        assert_eq!(
            consumer
                .stamp_project_id(&origin, &ProjectDeadlineContext::new())
                .await
                .unwrap(),
            ProjectStampOutcome::Resolved {
                project_id: "pj-registered".to_string(),
                via: ProjectResolveVia::Registered,
            }
        );
        assert_eq!(count_lines(&lines, REGISTRY_RETURNED_LINE), 1);
        assert_eq!(count_lines(&lines, "projects registry reached"), 1);
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_catalog_without_the_registry_turns_a_failed_resolve_into_absence() {
        let origin = scratch_origin("absent-matrix");
        let implicit = implicit_id_for(&origin);
        let absent = ProjectStampOutcome::RegistryAbsent {
            project_id: implicit.clone(),
        };
        let refused = |cause| ProjectStampOutcome::Unavailable {
            project_id: implicit.clone(),
            cause,
        };
        let module_error = |code: &str| {
            ScriptedResolve::Fails(RegistryCallError::Module {
                code: code.to_string(),
                message: String::new(),
            })
        };
        let cases = [
            (
                transport_failure(),
                Ok(RegistryCatalogAnswer::NotRegistered),
                absent.clone(),
            ),
            (
                module_error("unknown_module"),
                Err("catalog unused".to_string()),
                absent.clone(),
            ),
            (
                transport_failure(),
                Ok(RegistryCatalogAnswer::Registered),
                refused(UnavailableCause::Transport),
            ),
            (
                transport_failure(),
                Err("catalog.list failed".to_string()),
                refused(UnavailableCause::Transport),
            ),
            (
                module_error("module_timeout"),
                Ok(RegistryCatalogAnswer::NotRegistered),
                refused(UnavailableCause::ModuleTimeout),
            ),
            (
                module_error("module_warming"),
                Ok(RegistryCatalogAnswer::NotRegistered),
                refused(UnavailableCause::TargetUnavailable),
            ),
        ];
        for (resolve, catalog, expected) in cases {
            let (consumer, _registry, _lines) = scripted_consumer(resolve, catalog);
            assert_eq!(
                consumer
                    .stamp_project_id(&origin, &ProjectDeadlineContext::new())
                    .await
                    .unwrap(),
                expected
            );
        }
        let _ = std::fs::remove_dir_all(origin);
    }

    /// A registry that counts the stamps it is asked for. Each origin resolves
    /// to an id built from its canonical query unless `answer` overrides every
    /// reply, and each stamp waits `delay` first, standing in for a registry
    /// that is slow under load.
    struct CountingRegistry {
        stamp_calls: AtomicUsize,
        admission_calls: AtomicUsize,
        answer: Mutex<Option<Result<ProjectStampOutcome, ProjectStampError>>>,
        admission_answer: Mutex<ProjectAdmission>,
        delay: Duration,
        generation: Mutex<i64>,
    }

    impl CountingRegistry {
        fn new(delay: Duration) -> Arc<Self> {
            Arc::new(Self {
                stamp_calls: AtomicUsize::new(0),
                admission_calls: AtomicUsize::new(0),
                answer: Mutex::new(None),
                admission_answer: Mutex::new(ProjectAdmission::NotAProject),
                delay,
                generation: Mutex::new(1),
            })
        }

        fn calls(&self) -> usize {
            self.stamp_calls.load(Ordering::SeqCst)
        }

        fn resolved_id(origin: &Path) -> String {
            format!("pj-{}", canonical_query_for_origin(origin).unwrap())
        }
    }

    impl ProjectsConsumer for CountingRegistry {
        fn resolve_admission<'a>(
            &'a self,
            _canonical_root: &'a str,
            _execution_binding: Option<&'a ExecutionBinding>,
        ) -> BoxFuture<'a, ProjectAdmission> {
            Box::pin(async move {
                self.admission_calls.fetch_add(1, Ordering::SeqCst);
                let answer = self.admission_answer.lock().unwrap().clone();
                tokio::time::sleep(self.delay).await;
                answer
            })
        }

        fn resolve<'a>(
            &'a self,
            _canonical_root: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
            Box::pin(async { None })
        }

        fn enumerate<'a>(
            &'a self,
        ) -> Pin<
            Box<dyn Future<Output = Result<ProjectsEnumerateResult, UnavailableCause>> + Send + 'a>,
        > {
            let generation = *self.generation.lock().unwrap();
            Box::pin(async move {
                Ok(ProjectsEnumerateResult {
                    workspaces: Vec::new(),
                    projects: Vec::new(),
                    generation,
                })
            })
        }

        fn stamp_project_id<'a>(
            &'a self,
            input_path: &'a Path,
            _deadline_context: &'a ProjectDeadlineContext,
        ) -> Pin<Box<dyn Future<Output = Result<ProjectStampOutcome, ProjectStampError>> + Send + 'a>>
        {
            Box::pin(async move {
                self.stamp_calls.fetch_add(1, Ordering::SeqCst);
                let answer = self.answer.lock().unwrap().clone();
                tokio::time::sleep(self.delay).await;
                if let Some(answer) = answer {
                    return answer;
                }
                Ok(ProjectStampOutcome::Resolved {
                    project_id: Self::resolved_id(input_path),
                    via: ProjectResolveVia::Registered,
                })
            })
        }

        fn is_connected(&self) -> bool {
            true
        }
    }

    /// The first stamp of an origin waits the whole registry round trip; a
    /// repeat within the TTL answers at once without asking the registry.
    #[tokio::test(start_paused = true)]
    async fn a_repeat_stamp_of_a_cached_origin_never_reaches_the_registry() {
        let origin = scratch_origin("stamp-cache-repeat");
        let registry = CountingRegistry::new(Duration::from_secs(2));
        let shared = SharedProjectsConsumer::new(registry.clone());
        let expected = ProjectStampOutcome::Resolved {
            project_id: CountingRegistry::resolved_id(&origin),
            via: ProjectResolveVia::Registered,
        };

        let started = Instant::now();
        assert_eq!(shared.stamp_project_id(&origin).await.unwrap(), expected);
        assert_eq!(started.elapsed(), Duration::from_secs(2));

        let started = Instant::now();
        assert_eq!(shared.stamp_project_id(&origin).await.unwrap(), expected);
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(
            registry.calls(),
            1,
            "the repeat stamp was served from the cache"
        );
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cached_stamp_is_asked_again_once_its_ttl_has_passed() {
        let origin = scratch_origin("stamp-cache-ttl");
        let registry = CountingRegistry::new(Duration::ZERO);
        let shared = SharedProjectsConsumer::new(registry.clone());

        shared.stamp_project_id(&origin).await.unwrap();
        tokio::time::advance(STAMP_CACHE_TTL - Duration::from_millis(1)).await;
        shared.stamp_project_id(&origin).await.unwrap();
        assert_eq!(registry.calls(), 1, "still inside the TTL");

        tokio::time::advance(Duration::from_millis(1)).await;
        shared.stamp_project_id(&origin).await.unwrap();
        assert_eq!(
            registry.calls(),
            2,
            "an expired entry asks the registry again"
        );
        let _ = std::fs::remove_dir_all(origin);
    }

    /// The registry never pushes its changes to core, so before the TTL runs
    /// out only a census can reveal one. An unchanged census keeps the cache;
    /// a changed one, a replaced consumer, or an explicit invalidation drops it.
    #[tokio::test(start_paused = true)]
    async fn a_registry_change_drops_cached_stamps() {
        let origin = scratch_origin("stamp-cache-change");
        let registry = CountingRegistry::new(Duration::ZERO);
        let shared = SharedProjectsConsumer::new(registry.clone());

        shared.enumerate().await.unwrap();
        shared.stamp_project_id(&origin).await.unwrap();
        shared.enumerate().await.unwrap();
        shared.stamp_project_id(&origin).await.unwrap();
        assert_eq!(registry.calls(), 1, "the same census keeps the entry");

        *registry.generation.lock().unwrap() = 2;
        shared.enumerate().await.unwrap();
        shared.stamp_project_id(&origin).await.unwrap();
        assert_eq!(registry.calls(), 2, "a changed census clears the entry");

        shared.invalidate_stamps();
        shared.stamp_project_id(&origin).await.unwrap();
        assert_eq!(registry.calls(), 3);

        shared.store(registry.clone());
        shared.stamp_project_id(&origin).await.unwrap();
        assert_eq!(registry.calls(), 4, "a replaced consumer starts uncached");
        let _ = std::fs::remove_dir_all(origin);
    }

    /// A census whose generation did not move but whose project roots did
    /// still clears the cache.
    #[tokio::test(start_paused = true)]
    async fn a_moved_root_clears_the_cache_even_at_the_same_generation() {
        let cache = StampCache::new(4);
        let project = |root: &str| EnumeratedProject {
            rootless: false,
            project_id: "pj-a".to_string(),
            name: "a".to_string(),
            workspace_id: None,
            roots: vec![root.to_string()],
            root_records: None,
            implicit: false,
            ref_kind: "registered".to_string(),
            device_fingerprint: None,
            last_route_activity_ms: None,
        };
        let census = |root: &str| ProjectsEnumerateResult {
            workspaces: Vec::new(),
            projects: vec![project(root)],
            generation: 5,
        };
        let stamp = ProjectStampOutcome::Resolved {
            project_id: "pj-a".to_string(),
            via: ProjectResolveVia::Registered,
        };
        cache.observe_census(&census("/work/a"));
        cache
            .lock()
            .insert("/work/a".to_string(), stamp.clone(), cache.capacity);
        cache.observe_census(&census("/work/a"));
        assert_eq!(cache.lock().lookup("/work/a"), Some(stamp));
        cache.observe_census(&census("/work/moved"));
        assert_eq!(cache.lock().lookup("/work/a"), None);
    }

    /// Refusals, outages, failed stamps and the registry-free `Disabled`
    /// answer reach the consumer every time, so an origin that could not be
    /// classified is retried fresh.
    #[tokio::test(start_paused = true)]
    async fn refusals_and_outages_are_never_cached() {
        let origin = scratch_origin("stamp-cache-refusal");
        let answers = [
            Ok(ProjectStampOutcome::Unavailable {
                project_id: "pj-derived".to_string(),
                cause: UnavailableCause::Transport,
            }),
            Ok(ProjectStampOutcome::RegistryAbsent {
                project_id: "pj-derived".to_string(),
            }),
            Ok(ProjectStampOutcome::Disabled {
                project_id: "pj-derived".to_string(),
            }),
            Err(ProjectStampError::OriginUnclassifiable),
            Err(ProjectStampError::CanonicalQueryFailure),
        ];
        for answer in answers {
            let registry = CountingRegistry::new(Duration::ZERO);
            *registry.answer.lock().unwrap() = Some(answer.clone());
            let shared = SharedProjectsConsumer::new(registry.clone());
            assert_eq!(shared.stamp_project_id(&origin).await, answer);
            assert_eq!(shared.stamp_project_id(&origin).await, answer);
            assert_eq!(registry.calls(), 2, "{answer:?} must not be cached");
        }
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test(start_paused = true)]
    async fn different_checkouts_never_share_a_cached_stamp() {
        let first = scratch_origin("stamp-cache-first");
        let second = scratch_origin("stamp-cache-second");
        let registry = CountingRegistry::new(Duration::ZERO);
        let shared = SharedProjectsConsumer::new(registry.clone());
        for _ in 0..2 {
            for origin in [&first, &second] {
                assert_eq!(
                    shared.stamp_project_id(origin).await.unwrap(),
                    ProjectStampOutcome::Resolved {
                        project_id: CountingRegistry::resolved_id(origin),
                        via: ProjectResolveVia::Registered,
                    }
                );
            }
        }
        assert_eq!(registry.calls(), 2, "one registry call per checkout");
        let _ = std::fs::remove_dir_all(first);
        let _ = std::fs::remove_dir_all(second);
    }

    #[tokio::test(start_paused = true)]
    async fn the_oldest_cached_origin_is_evicted_at_capacity() {
        let origins =
            ["a", "b", "c"].map(|label| scratch_origin(&format!("stamp-cache-cap-{label}")));
        let registry = CountingRegistry::new(Duration::ZERO);
        let shared = SharedProjectsConsumer::with_stamp_capacity(registry.clone(), 2);
        for origin in &origins {
            shared.stamp_project_id(origin).await.unwrap();
        }
        assert_eq!(registry.calls(), 3);
        shared.stamp_project_id(&origins[1]).await.unwrap();
        shared.stamp_project_id(&origins[2]).await.unwrap();
        assert_eq!(registry.calls(), 3, "the two newest stay cached");
        shared.stamp_project_id(&origins[0]).await.unwrap();
        assert_eq!(registry.calls(), 4, "the oldest was evicted");
        for origin in origins {
            let _ = std::fs::remove_dir_all(origin);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn single_flight_stamp_invalidation_retries_before_answering_any_waiter() {
        let origin = scratch_origin("stamp-cache-race");
        let registry = CountingRegistry::new(Duration::from_secs(1));
        let answer = |id: &str| {
            Ok(ProjectStampOutcome::Resolved {
                project_id: id.to_owned(),
                via: ProjectResolveVia::Registered,
            })
        };
        *registry.answer.lock().unwrap() = Some(answer("old"));
        let shared = SharedProjectsConsumer::new(registry.clone());
        let mut old = Box::pin(futures_util::future::join_all(
            (0..16).map(|_| shared.stamp_project_id(&origin)),
        ));
        assert!(futures_util::poll!(old.as_mut()).is_pending());
        assert_eq!(registry.calls(), 1);

        *registry.answer.lock().unwrap() = Some(answer("new"));
        shared.invalidate_stamps();
        let mut fresh = Box::pin(shared.stamp_project_id(&origin));
        assert!(futures_util::poll!(fresh.as_mut()).is_pending());
        assert_eq!(registry.calls(), 2, "post-invalidation callers start fresh");
        for result in old.await {
            assert_eq!(
                result,
                answer("new"),
                "no waiter may receive the old answer"
            );
        }
        assert_eq!(fresh.await, answer("new"));
        assert_eq!(shared.stamp_project_id(&origin).await, answer("new"));
        assert_eq!(registry.calls(), 2, "only the new answer was cached");
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test(start_paused = true)]
    async fn single_flight_concurrent_canonical_stamp_misses_share_one_registry_call() {
        let origin = scratch_origin("stamp-single-flight");
        let alias = origin.join(".");
        let registry = CountingRegistry::new(Duration::from_secs(1));
        let shared = SharedProjectsConsumer::new(registry.clone());
        let mut wave =
            Box::pin(futures_util::future::join_all((0..32).map(|i| {
                shared.stamp_project_id(if i % 2 == 0 { &origin } else { &alias })
            })));
        assert!(futures_util::poll!(wave.as_mut()).is_pending());
        assert_eq!(registry.calls(), 1, "one request for all canonical aliases");
        for answer in wave.await {
            assert_eq!(
                answer.unwrap(),
                ProjectStampOutcome::Resolved {
                    project_id: CountingRegistry::resolved_id(&origin),
                    via: ProjectResolveVia::Registered,
                }
            );
        }
        assert_eq!(registry.calls(), 1);
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test(start_paused = true)]
    async fn single_flight_admissions_share_only_in_flight_answers_and_stay_fail_closed() {
        for answer in [
            ProjectAdmission::Resolved {
                project_id: "pj-bound".into(),
                via: ProjectResolveVia::Registered,
                gone: Some(false),
                workspace_root: None,
                scope: ProjectScope::default(),
            },
            ProjectAdmission::NotAProject,
            ProjectAdmission::Unavailable {
                cause: UnavailableCause::Transport,
            },
            ProjectAdmission::Unavailable {
                cause: UnavailableCause::Decode,
            },
        ] {
            let registry = CountingRegistry::new(Duration::from_secs(1));
            *registry.admission_answer.lock().unwrap() = answer.clone();
            let shared = SharedProjectsConsumer::new(registry.clone());
            let mut wave = Box::pin(futures_util::future::join_all(
                (0..32).map(|_| shared.resolve_admission("/fixture/root", None)),
            ));
            assert!(futures_util::poll!(wave.as_mut()).is_pending());
            assert_eq!(registry.admission_calls.load(Ordering::SeqCst), 1);
            for result in wave.await {
                assert_eq!(result, answer);
            }
            assert_eq!(
                shared.resolve_admission("/fixture/root", None).await,
                answer
            );
            assert_eq!(
                registry.admission_calls.load(Ordering::SeqCst),
                2,
                "even authority refusals must be asked again after completion"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn single_flight_keeps_operations_origins_and_binding_identities_separate() {
        let origin = scratch_origin("single-flight-identity");
        let root = canonical_query_for_origin(&origin).unwrap();
        let binding = ExecutionBinding {
            project_id: "pj-bound".into(),
            root: root.clone(),
            incarnation: RootIncarnation {
                kind: "token".into(),
                value: "incarnation".into(),
            },
            registration_epoch: "epoch".into(),
            common_dir: "/fixture/.git".into(),
        };
        let mut keys = vec![(root.clone(), None), (root.clone(), Some(binding.clone()))];
        for field in 0..6 {
            let mut changed = binding.clone();
            match field {
                0 => changed.project_id.push_str("-other"),
                1 => changed.root.push_str("-other"),
                2 => changed.incarnation.kind.push_str("-other"),
                3 => changed.incarnation.value.push_str("-other"),
                4 => changed.registration_epoch.push_str("-other"),
                _ => changed.common_dir.push_str("-other"),
            }
            keys.push((root.clone(), Some(changed)));
        }
        keys.push((format!("{root}/other"), Some(binding)));
        let registry = CountingRegistry::new(Duration::from_secs(1));
        let shared = SharedProjectsConsumer::new(registry.clone());
        let admissions = futures_util::future::join_all(
            keys.iter()
                .cycle()
                .take(keys.len() * 2)
                .map(|(root, binding)| shared.resolve_admission(root, binding.as_ref())),
        );
        let (answers, stamp) = tokio::join!(admissions, shared.stamp_project_id(&origin));
        assert!(answers
            .iter()
            .all(|answer| *answer == ProjectAdmission::NotAProject));
        assert!(matches!(stamp, Ok(ProjectStampOutcome::Resolved { .. })));
        assert_eq!(registry.admission_calls.load(Ordering::SeqCst), keys.len());
        assert_eq!(
            registry.calls(),
            1,
            "a stamp cannot borrow admission authority"
        );
        let _ = std::fs::remove_dir_all(origin);
    }

    #[tokio::test(start_paused = true)]
    async fn single_flight_consumer_replacement_retries_admission_without_old_authority() {
        let old_registry = CountingRegistry::new(Duration::from_secs(1));
        let shared = SharedProjectsConsumer::new(old_registry.clone());
        let mut old = Box::pin(futures_util::future::join_all(
            (0..16).map(|_| shared.resolve_admission("/fixture/root", None)),
        ));
        assert!(futures_util::poll!(old.as_mut()).is_pending());
        assert_eq!(old_registry.admission_calls.load(Ordering::SeqCst), 1);

        let new_registry = CountingRegistry::new(Duration::from_secs(1));
        let unavailable = ProjectAdmission::Unavailable {
            cause: UnavailableCause::TargetUnavailable,
        };
        *new_registry.admission_answer.lock().unwrap() = unavailable.clone();
        shared.store(new_registry.clone());
        let mut fresh = Box::pin(shared.resolve_admission("/fixture/root", None));
        assert!(futures_util::poll!(fresh.as_mut()).is_pending());
        assert_eq!(new_registry.admission_calls.load(Ordering::SeqCst), 1);
        for answer in old.await {
            assert_eq!(
                answer, unavailable,
                "old authority cannot survive replacement"
            );
        }
        assert_eq!(fresh.await, unavailable);
        assert_eq!(new_registry.admission_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn single_flight_cancellation_does_not_strand_waiters_or_retain_abandoned_calls() {
        let origin = scratch_origin("single-flight-cancellation");
        let registry = CountingRegistry::new(Duration::from_secs(1));
        let shared = SharedProjectsConsumer::new(registry.clone());
        let mut first = Box::pin(shared.stamp_project_id(&origin));
        let mut follower = Box::pin(shared.stamp_project_id(&origin));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(futures_util::poll!(follower.as_mut()).is_pending());
        assert_eq!(registry.calls(), 1);
        drop(first);
        assert!(follower.await.is_ok());
        assert_eq!(registry.calls(), 1);

        shared.invalidate_stamps();
        let mut abandoned = Box::pin(shared.stamp_project_id(&origin));
        assert!(futures_util::poll!(abandoned.as_mut()).is_pending());
        assert_eq!(registry.calls(), 2);
        drop(abandoned);
        assert!(shared.stamp_project_id(&origin).await.is_ok());
        assert_eq!(registry.calls(), 3, "the abandoned request was dropped");
        let _ = std::fs::remove_dir_all(origin);
    }
}

#[cfg(test)]
#[path = "projects_consumer_goldens_tests.rs"]
mod golden_contract;

#[cfg(test)]
#[path = "projects_consumer_attachment_goldens.rs"]
mod attachment_goldens;

#[cfg(test)]
#[path = "projects_consumer_placement_goldens.rs"]
mod placement_goldens;
