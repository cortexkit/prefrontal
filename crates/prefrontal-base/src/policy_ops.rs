//! `policy.*` management operations for the fleet configuration cascade.
//!
//! The resolver owns both topology boundaries: a session subject is resolved to
//! its registry agent here, and the supplied project root is resolved through
//! the projects consumer here. Consumers receive only a verdict and never need
//! to model agents, projects, or workspaces themselves.

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use prefrontal_core_store::agent_registry::{ResolveAgent, ResolveSessionAgent};
use prefrontal_core_store::policy_domain::{
    ParkPolicyAskInput, ParkPolicyAskResult, PolicyDomainRule, PolicyDomainStoreError,
    PolicyResolutionContext, PolicyScope, PolicyScopeKind, UpsertPolicyDomainRuleInput,
};
use prefrontal_core_store::AlfonsoCoreStore;

use crate::projects_consumer::ProjectsConsumer;
use crate::wake_ops::{
    authorize_scope_write, classify_caller, created_by_stamp, now_ms, take_caller_stamp,
    CallerStamp, WakeCaller,
};

pub const OP_RESOLVE: &str = "policy.resolve";
pub const OP_SET: &str = "policy.set";
pub const OP_DELETE: &str = "policy.delete";
pub const OP_LIST: &str = "policy.list";
pub const OP_PARK: &str = "policy.park";

/// The shared client cache owns staleness behavior; this producer supplies its
/// current fixed floor until module configuration exposes a different value.
pub const POLICY_RESOLVE_TTL_MS: i64 = 30_000;

pub const OPERATIONS: [(&str, ManagementOperationKind); 5] = [
    (OP_RESOLVE, ManagementOperationKind::Query),
    (OP_SET, ManagementOperationKind::Mutate),
    (OP_DELETE, ManagementOperationKind::Mutate),
    (OP_LIST, ManagementOperationKind::Query),
    (OP_PARK, ManagementOperationKind::Mutate),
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
pub struct PolicyOpError {
    pub code: &'static str,
    pub message: String,
}

impl PolicyOpError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new("invalid_request", message)
    }

    fn unauthorized(message: impl Into<String>) -> Self {
        Self::new("unauthorized", message)
    }
}

fn store_error(error: PolicyDomainStoreError) -> PolicyOpError {
    let code = match error {
        PolicyDomainStoreError::Storage(_) => "transient_storage_failure",
        _ => "invalid_request",
    };
    PolicyOpError::new(code, error.to_string())
}

fn decode<T: DeserializeOwned>(params: Value, op: &str) -> Result<T, PolicyOpError> {
    serde_json::from_value(params)
        .map_err(|error| PolicyOpError::invalid(format!("{op} params: {error}")))
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireScopeKind {
    Agent,
    Project,
    Workspace,
    Global,
}

impl WireScopeKind {
    fn into_store(self) -> PolicyScopeKind {
        match self {
            Self::Agent => PolicyScopeKind::Agent,
            Self::Project => PolicyScopeKind::Project,
            Self::Workspace => PolicyScopeKind::Workspace,
            Self::Global => PolicyScopeKind::Global,
        }
    }
}

fn decode_scope(
    op: &str,
    scope_kind: WireScopeKind,
    scope_id: Option<String>,
) -> Result<PolicyScope, PolicyOpError> {
    let kind = scope_kind.into_store();
    let valid = match kind {
        PolicyScopeKind::Global => scope_id.is_none(),
        PolicyScopeKind::Agent | PolicyScopeKind::Project | PolicyScopeKind::Workspace => {
            scope_id.as_deref().is_some_and(|id| !id.is_empty())
        }
    };
    if valid {
        Ok(PolicyScope { kind, id: scope_id })
    } else if kind == PolicyScopeKind::Global {
        Err(PolicyOpError::invalid(format!(
            "{op}: scope_id must be omitted for scope_kind 'global'"
        )))
    } else {
        Err(PolicyOpError::invalid(format!(
            "{op}: scope_id is required for scope_kind '{}'",
            kind.as_str()
        )))
    }
}

fn wake_scope_kind(kind: PolicyScopeKind) -> prefrontal_core_store::wake_policy::WakeScopeKind {
    match kind {
        PolicyScopeKind::Agent => prefrontal_core_store::wake_policy::WakeScopeKind::Agent,
        PolicyScopeKind::Project => prefrontal_core_store::wake_policy::WakeScopeKind::Project,
        PolicyScopeKind::Workspace => prefrontal_core_store::wake_policy::WakeScopeKind::Workspace,
        PolicyScopeKind::Global => prefrontal_core_store::wake_policy::WakeScopeKind::Global,
    }
}

fn authorize_rule_write(
    caller: &WakeCaller,
    scope: &PolicyScope,
    op: &str,
) -> Result<(), PolicyOpError> {
    let scope_id = scope.id.as_deref().unwrap_or("");
    authorize_scope_write(caller, wake_scope_kind(scope.kind), scope_id, op).map_err(|error| {
        match error.code {
            "unauthorized" => PolicyOpError::unauthorized(error.message),
            _ => PolicyOpError::new(error.code, error.message),
        }
    })
}

fn encode_rule(rule: &PolicyDomainRule) -> Value {
    let provenance_json = rule
        .provenance_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    json!({
        "domain": rule.domain,
        "gate_id": rule.gate_id,
        "scope_kind": rule.scope.kind.as_str(),
        "scope_id": rule.scope.id,
        "verdict": rule.verdict,
        "authored_by": rule.authored_by,
        "provenance_json": provenance_json,
        "created_at_ms": rule.created_at_ms,
        "revision_at_write": rule.revision_at_write,
    })
}

/// Centralize this construction so the three-key reply cannot drift into the
/// module's otherwise varied management-op response shapes.
pub fn policy_resolve_reply(verdict: String, revision: i64) -> Value {
    json!({
        "verdict": verdict,
        "revision": revision,
        "ttl_ms": POLICY_RESOLVE_TTL_MS,
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolveRequest {
    domain: String,
    gate_id: String,
    subject: WireSubject,
    /// Untagged two-form like subject: a consumer passes whichever project
    /// reference it actually holds. Plexus subscriptions carry project_id
    /// (routing metadata, no filesystem root); an id forced into the root
    /// field would resolve against a nonexistent project and land on the
    /// closed default indistinguishable from an intended deny.
    #[serde(flatten)]
    project: WireProjectRef,
}

#[derive(Debug, Deserialize)]
enum WireProjectRef {
    #[serde(rename = "project_root")]
    Root(String),
    #[serde(rename = "project_id")]
    Id(String),
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum WireSubject {
    Agent { agent_id: String },
    Session { session_id: String },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetRequest {
    domain: String,
    gate_id: String,
    scope_kind: WireScopeKind,
    scope_id: Option<String>,
    verdict: String,
    provenance_json: Option<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteRequest {
    domain: String,
    gate_id: String,
    scope_kind: WireScopeKind,
    scope_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListRequest {
    domain: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ParkRequest {
    domain: String,
    gate_id: String,
    subject: WireSubject,
    project_root: String,
    action_summary: String,
}

fn resolve_subject(
    store: &AlfonsoCoreStore,
    subject: WireSubject,
) -> Result<String, PolicyOpError> {
    match subject {
        WireSubject::Agent { agent_id } => {
            if agent_id.is_empty() {
                return Err(PolicyOpError::invalid(
                    "policy.resolve: subject.agent_id is required",
                ));
            }
            match store.resolve_agent(&agent_id).map_err(|error| {
                PolicyOpError::new("transient_storage_failure", error.to_string())
            })? {
                ResolveAgent::Live(_) => Ok(agent_id),
                ResolveAgent::Gone(_) => Err(PolicyOpError::new(
                    "gone",
                    format!("agent '{agent_id}' is gone"),
                )),
                ResolveAgent::NotFound => Err(PolicyOpError::new(
                    "unknown_agent",
                    format!("unknown agent '{agent_id}'"),
                )),
            }
        }
        WireSubject::Session { session_id } => {
            if session_id.is_empty() {
                return Err(PolicyOpError::invalid(
                    "policy.resolve: subject.session_id is required",
                ));
            }
            match store
                .resolve_live_agent_id_by_session_id(&session_id)
                .map_err(|error| {
                    PolicyOpError::new("transient_storage_failure", error.to_string())
                })? {
                ResolveSessionAgent::Live(agent_id) => Ok(agent_id),
                ResolveSessionAgent::NotFound => Err(PolicyOpError::new(
                    "unknown_session",
                    format!("unknown session '{session_id}'"),
                )),
                ResolveSessionAgent::Ambiguous => Err(PolicyOpError::new(
                    "ambiguous_session",
                    format!("session '{session_id}' resolves to multiple live agents"),
                )),
            }
        }
    }
}

fn subject_user_session(
    store: &AlfonsoCoreStore,
    subject_agent_id: &str,
) -> Result<String, PolicyOpError> {
    let row = match store
        .resolve_agent(subject_agent_id)
        .map_err(|error| PolicyOpError::new("transient_storage_failure", error.to_string()))?
    {
        ResolveAgent::Live(row) => row,
        ResolveAgent::Gone(_) => {
            return Err(PolicyOpError::new(
                "gone",
                format!("agent '{subject_agent_id}' is gone"),
            ))
        }
        ResolveAgent::NotFound => {
            return Err(PolicyOpError::new(
                "unknown_agent",
                format!("unknown agent '{subject_agent_id}'"),
            ))
        }
    };
    let Some(residence) = row.residence else {
        return Err(PolicyOpError::new(
            "subject_unroutable",
            format!("agent '{subject_agent_id}' has no live project user surface"),
        ));
    };
    let session = serde_json::from_str::<Value>(&residence.address_json)
        .ok()
        .and_then(|address| {
            address
                .get("session")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|session| !session.is_empty())
                .map(str::to_owned)
        });
    session.ok_or_else(|| {
        PolicyOpError::new(
            "subject_unroutable",
            format!("agent '{subject_agent_id}' has no routable project user session"),
        )
    })
}

async fn resolve(
    store: &AlfonsoCoreStore,
    projects: &dyn ProjectsConsumer,
    request: ResolveRequest,
) -> Result<Value, PolicyOpError> {
    let subject_agent_id = resolve_subject(store, request.subject)?;
    let (project_id, workspace_id) =
        resolve_project_ref(projects, &request.project, "policy.resolve").await?;
    let resolved = store
        .resolve_policy_domain(
            &request.domain,
            &request.gate_id,
            &PolicyResolutionContext {
                subject_agent_id,
                project_id,
                workspace_id,
            },
        )
        .map_err(store_error)?;
    Ok(policy_resolve_reply(resolved.verdict, resolved.revision))
}

/// Map either project form to (project_id, workspace_id). The id arm goes
/// through enumerate rather than a root resolve: the caller holds routing
/// metadata, not a path, and an unknown id must refuse loudly instead of
/// draping the closed default over a typo. The registry's by-id lookup
/// (`resolve_project_id`) does not return the project's workspace, which
/// policy resolution needs, so the id arm reads the census instead.
async fn resolve_project_ref(
    projects: &dyn ProjectsConsumer,
    project: &WireProjectRef,
    op: &str,
) -> Result<(String, Option<String>), PolicyOpError> {
    match project {
        WireProjectRef::Root(root) => {
            if root.is_empty() {
                return Err(PolicyOpError::invalid(format!(
                    "{op}: project_root must be a non-empty string"
                )));
            }
            resolve_project_root(projects, root, op).await
        }
        WireProjectRef::Id(id) => {
            if id.is_empty() {
                return Err(PolicyOpError::invalid(format!(
                    "{op}: project_id must be a non-empty string"
                )));
            }
            let enumerated = projects.enumerate().await.map_err(|cause| {
                PolicyOpError::new(
                    "project_unresolved",
                    format!("{op}: projects registry unavailable for project_id lookup: {cause:?}"),
                )
            })?;
            let row = enumerated
                .projects
                .iter()
                .find(|project| project.project_id == *id)
                .ok_or_else(|| {
                    PolicyOpError::new(
                        "project_unresolved",
                        format!("{op}: project_id '{id}' is not registered"),
                    )
                })?;
            Ok((row.project_id.clone(), row.workspace_id.clone()))
        }
    }
}

/// Ask the projects registry which project owns a non-empty root. Both
/// `policy.resolve` (root form) and `policy.park` refuse with
/// `project_unresolved` when the registry cannot name a project for the root.
async fn resolve_project_root(
    projects: &dyn ProjectsConsumer,
    root: &str,
    op: &str,
) -> Result<(String, Option<String>), PolicyOpError> {
    let project = projects.resolve(root).await.ok_or_else(|| {
        PolicyOpError::new(
            "project_unresolved",
            format!("{op}: project_root could not be resolved by the projects registry"),
        )
    })?;
    if project.project_id.is_empty() {
        return Err(PolicyOpError::new(
            "project_unresolved",
            format!("{op}: projects registry returned an empty project_id"),
        ));
    }
    Ok((project.project_id, project.workspace_id))
}

async fn park(
    store: &AlfonsoCoreStore,
    projects: &dyn ProjectsConsumer,
    request: ParkRequest,
) -> Result<Value, PolicyOpError> {
    if request.project_root.is_empty() {
        return Err(PolicyOpError::invalid(
            "policy.park: project_root is required",
        ));
    }
    let subject_agent_id = resolve_subject(store, request.subject)?;
    let subject_session_id = subject_user_session(store, &subject_agent_id)?;
    // The parked ask stores the root itself; the registry answer only proves
    // the root belongs to a registered project before an ask is opened.
    resolve_project_root(projects, &request.project_root, OP_PARK).await?;
    let parked = store
        .park_policy_ask(&ParkPolicyAskInput {
            domain: request.domain,
            gate_id: request.gate_id,
            subject_agent_id,
            subject_session_id,
            project_root: request.project_root,
            action_summary: request.action_summary,
            asked_at_ms: now_ms(),
        })
        .map_err(store_error)?;
    let (ask_id, state) = match parked {
        ParkPolicyAskResult::Open(request) => (request.request_id, "open"),
        ParkPolicyAskResult::Existing(request) => (request.request_id, "existing"),
    };
    Ok(json!({ "askId": ask_id, "state": state }))
}

fn set(
    store: &AlfonsoCoreStore,
    caller: &WakeCaller,
    request: SetRequest,
) -> Result<Value, PolicyOpError> {
    let scope = decode_scope(OP_SET, request.scope_kind, request.scope_id)?;
    authorize_rule_write(caller, &scope, OP_SET)?;
    let provenance_json = request
        .provenance_json
        .map(|value| serde_json::to_string(&value))
        .transpose()
        .map_err(|error| PolicyOpError::invalid(format!("policy.set provenance_json: {error}")))?;
    let rule = store
        .upsert_policy_domain_rule(&UpsertPolicyDomainRuleInput {
            domain: request.domain,
            gate_id: request.gate_id,
            scope,
            verdict: request.verdict,
            authored_by: created_by_stamp(caller),
            provenance_json,
            created_at_ms: now_ms(),
        })
        .map_err(store_error)?;
    Ok(json!({ "rule": encode_rule(&rule), "revision": rule.revision_at_write }))
}

fn delete(
    store: &AlfonsoCoreStore,
    caller: &WakeCaller,
    request: DeleteRequest,
) -> Result<Value, PolicyOpError> {
    let scope = decode_scope(OP_DELETE, request.scope_kind, request.scope_id)?;
    authorize_rule_write(caller, &scope, OP_DELETE)?;
    let revision = store
        .delete_policy_domain_rule(&request.domain, &request.gate_id, &scope)
        .map_err(store_error)?
        .ok_or_else(|| {
            PolicyOpError::new(
                "unknown_policy",
                format!(
                    "unknown policy rule domain '{}' gate_id '{}' at {} scope",
                    request.domain,
                    request.gate_id,
                    scope.kind.as_str()
                ),
            )
        })?;
    Ok(json!({ "deleted": true, "revision": revision }))
}

fn list(store: &AlfonsoCoreStore, request: ListRequest) -> Result<Value, PolicyOpError> {
    let rules = store
        .list_policy_domain_rules(&request.domain)
        .map_err(store_error)?;
    Ok(json!({ "rules": rules.iter().map(encode_rule).collect::<Vec<_>>() }))
}

/// Route one `policy.*` request. `main.rs` replaces the caller stamp with the
/// bound transport route's identity before this dispatcher sees params.
pub async fn dispatch(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    projects: &dyn ProjectsConsumer,
) -> Result<Value, PolicyOpError> {
    dispatch_with_classifier(method, params, store, projects, classify_caller).await
}

/// Caller classification costs store reads and only the rule writes
/// (`policy.set`, `policy.delete`) use its answer, so it runs only for them.
/// The stamp is still taken from every request so a caller-supplied copy never
/// reaches the params decoder. Tests pass a counting classifier.
async fn dispatch_with_classifier(
    method: &str,
    mut params: Value,
    store: &AlfonsoCoreStore,
    projects: &dyn ProjectsConsumer,
    classify: impl Fn(&AlfonsoCoreStore, &CallerStamp) -> WakeCaller,
) -> Result<Value, PolicyOpError> {
    let stamp = take_caller_stamp(&mut params);
    match method {
        OP_RESOLVE => resolve(store, projects, decode(params, OP_RESOLVE)?).await,
        OP_SET => {
            let request = decode(params, OP_SET)?;
            set(store, &classify(store, &stamp), request)
        }
        OP_DELETE => {
            let request = decode(params, OP_DELETE)?;
            delete(store, &classify(store, &stamp), request)
        }
        OP_LIST => list(store, decode(params, OP_LIST)?),
        OP_PARK => park(store, projects, decode(params, OP_PARK)?).await,
        _ => Err(PolicyOpError::new(
            "unknown_method",
            format!("unknown method '{method}'"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU64, Ordering};

    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core_store::dev_descriptor;

    use super::*;
    use crate::projects_consumer::{ProjectsConsumer, ProjectsResolveResult};

    static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

    use crate::projects_consumer::{ProjectsEnumerateResult, UnavailableCause};

    struct FixedProjects;

    impl ProjectsConsumer for FixedProjects {
        fn enumerate<'a>(
            &'a self,
        ) -> Pin<
            Box<dyn Future<Output = Result<ProjectsEnumerateResult, UnavailableCause>> + Send + 'a>,
        > {
            Box::pin(async {
                Ok(ProjectsEnumerateResult {
                    workspaces: vec![crate::projects_consumer::EnumeratedWorkspace {
                        workspace_id: "workspace_1".to_owned(),
                        name: "w1".to_owned(),
                        root: None,
                    }],
                    projects: vec![crate::projects_consumer::EnumeratedProject {
                        rootless: false,
                        project_id: "project_1".to_owned(),
                        name: "p1".to_owned(),
                        workspace_id: Some("workspace_1".to_owned()),
                        roots: vec!["/repo".to_owned()],
                        root_records: None,
                        implicit: false,
                        ref_kind: "git".to_owned(),
                        device_fingerprint: None,
                        last_route_activity_ms: None,
                    }],
                    generation: 1,
                })
            })
        }

        fn resolve<'a>(
            &'a self,
            canonical_root: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
            Box::pin(async move {
                (canonical_root == "/repo").then(|| ProjectsResolveResult {
                    project_id: "project_1".to_owned(),
                    workspace_id: Some("workspace_1".to_owned()),
                    via: Some("registered".to_owned()),
                    generation: Some(1),
                    workspace_root: None,
                    implicit: None,
                })
            })
        }

        fn is_connected(&self) -> bool {
            true
        }
    }

    fn fresh_store() -> AlfonsoCoreStore {
        let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let path = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-policy-ops-{}-{nanos}-{serial}.sqlite",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            &format!("policy-ops-test-{}-{serial}", std::process::id()),
            path.to_string_lossy(),
        ))
        .unwrap()
    }

    fn create_agent(store: &AlfonsoCoreStore, session: &str) -> String {
        let machine = store.ensure_local_machine_binding().unwrap();
        store
            .create_agent_row(&CreateAgentRow {
                name: "Policy worker".to_owned(),
                tag: "policy-worker".to_owned(),
                role: AgentRole::Head,
                project_id: Some("project_1".to_owned()),
                workspace_id: Some("workspace_1".to_owned()),
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: json!({ "version": 1, "server": "local", "session": session })
                        .to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id
    }

    #[tokio::test]
    async fn session_subject_resolves_via_registry() {
        let store = fresh_store();
        let agent_id = create_agent(&store, "ses_policy");
        let projects = FixedProjects;
        let set = dispatch(
            OP_SET,
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "scope_kind": "agent",
                "scope_id": agent_id,
                "verdict": "allow",
                "callerHarness": "opencode",
                "callerSession": "ses_policy",
            }),
            &store,
            &projects,
        )
        .await
        .unwrap();
        assert_eq!(set["revision"], 1);

        let reply = dispatch(
            OP_RESOLVE,
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "subject": { "session_id": "ses_policy" },
                "project_root": "/repo",
            }),
            &store,
            &projects,
        )
        .await
        .unwrap();
        assert_eq!(reply["verdict"], "allow");
        assert_eq!(reply["revision"], 1);
        assert_eq!(reply["ttl_ms"], POLICY_RESOLVE_TTL_MS);

        let error = dispatch(
            OP_RESOLVE,
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "subject": { "session_id": "ses_missing" },
                "project_root": "/repo",
            }),
            &store,
            &projects,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "unknown_session");
    }

    #[tokio::test]
    async fn policy_resolve_reply_matches_producer_golden_fixture() {
        let store = fresh_store();
        let agent_id = create_agent(&store, "ses_fixture");
        let projects = FixedProjects;
        dispatch(
            OP_SET,
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "scope_kind": "agent",
                "scope_id": agent_id,
                "verdict": "allow",
                "callerHarness": "opencode",
                "callerSession": "ses_fixture",
            }),
            &store,
            &projects,
        )
        .await
        .unwrap();
        let reply = dispatch(
            OP_RESOLVE,
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "subject": { "session_id": "ses_fixture" },
                "project_root": "/repo",
            }),
            &store,
            &projects,
        )
        .await
        .unwrap();
        let fixture: Value = serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/policy_resolve/approval_allow.json"
        ))
        .unwrap();
        assert_eq!(reply, fixture);
        assert_eq!(reply.as_object().unwrap().len(), 3);
    }

    /// The committed vector file IS the wire contract: every request is
    /// executed against the live dispatch and the committed reply asserted
    /// equal, so consumer-vendored bytes cannot drift from served bytes.
    /// Field-name prose pins failed exactly where prose pins fail (encodings,
    /// vocabularies); bytes do not.
    #[tokio::test]
    async fn policy_resolve_contract_vectors_are_producer_real() {
        let store = fresh_store();
        let agent_id = create_agent(&store, "ses_vectors");
        let projects = FixedProjects;
        for (gate, verdict) in [
            ("plexus.github_write", "allow"),
            ("plexus.reactions", "deny"),
            ("plexus.issue_comment", "ask"),
        ] {
            dispatch(
                OP_SET,
                json!({
                    "domain": "approval",
                    "gate_id": gate,
                    "scope_kind": "agent",
                    "scope_id": agent_id,
                    "verdict": verdict,
                    "callerHarness": "opencode",
                    "callerSession": "ses_vectors",
                }),
                &store,
                &projects,
            )
            .await
            .unwrap();
        }

        let vectors: Value = serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/policy_resolve/contract_vectors.json"
        ))
        .unwrap();
        let vectors = vectors["vectors"].as_array().unwrap();
        assert_eq!(vectors.len(), 9, "vector census is part of the contract");
        for vector in vectors {
            let name = vector["name"].as_str().unwrap();
            let mut request = vector["request"].clone();
            if request["subject"]["agent_id"] == json!("{AGENT_ID}") {
                request["subject"]["agent_id"] = json!(agent_id.clone());
            }
            let outcome = dispatch(OP_RESOLVE, request, &store, &projects).await;
            match (outcome, vector.get("reply"), vector.get("error")) {
                (Ok(reply), Some(expected), _) => {
                    assert_eq!(&reply, expected, "vector {name}");
                }
                (Err(error), _, Some(expected)) => {
                    assert_eq!(
                        error.code,
                        expected["code"].as_str().unwrap(),
                        "vector {name}"
                    );
                }
                (outcome, ..) => panic!("vector {name}: outcome shape mismatch: {outcome:?}"),
            }
        }
    }

    #[tokio::test]
    async fn park_dedupes_one_open_ask_per_gate_subject() {
        let store = fresh_store();
        let agent_id = create_agent(&store, "ses_parked_subject");
        let projects = FixedProjects;
        let request = |summary: &str| {
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "subject": { "agent_id": agent_id },
                "project_root": "/repo",
                "action_summary": summary,
            })
        };
        let first = dispatch(OP_PARK, request("Publish the release?"), &store, &projects)
            .await
            .unwrap();
        let second = dispatch(
            OP_PARK,
            request("A duplicate action must not mint a sibling."),
            &store,
            &projects,
        )
        .await
        .unwrap();

        assert_eq!(first["state"], "open");
        assert_eq!(second["state"], "existing");
        assert_eq!(first["askId"], second["askId"]);
        let ask_id = first["askId"].as_str().unwrap();
        let ask = prefrontal_core::ask::store::AskStore::get(&store, ask_id)
            .unwrap()
            .unwrap();
        assert_eq!(ask.question, "Publish the release?");
        assert_eq!(ask.asker_session_id, "ses_parked_subject");
        assert_eq!(ask.default_decision, None);
        assert!(ask.auto_proceeded_at.is_none());
    }

    #[tokio::test]
    async fn answer_authors_alfonso_scope_row_with_ask_provenance() {
        let store = fresh_store();
        let agent_id = create_agent(&store, "ses_answer_subject");
        let projects = FixedProjects;
        let parked = dispatch(
            OP_PARK,
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "subject": { "agent_id": agent_id },
                "project_root": "/repo",
                "action_summary": "Publish the release?",
            }),
            &store,
            &projects,
        )
        .await
        .unwrap();
        let ask_id = parked["askId"].as_str().unwrap();
        let outcome = store
            .answer_parked_policy_ask(ask_id, "Please ALLOW this.", 50, Some("ses_answerer"))
            .unwrap();
        let Some(prefrontal_core_store::policy_domain::PolicyParkAnswerResult::Authored {
            rule,
            ..
        }) = outcome
        else {
            panic!("policy answer must author the parked rule");
        };
        assert_eq!(rule.scope.kind, PolicyScopeKind::Agent);
        assert_eq!(rule.scope.id.as_deref(), Some(agent_id.as_str()));
        assert_eq!(rule.authored_by, "ses_answerer");
        assert_eq!(rule.revision_at_write, 1);
        let provenance: Value =
            serde_json::from_str(rule.provenance_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            provenance,
            json!({ "source": "ask_answer", "ask_id": ask_id })
        );

        let resolved = dispatch(
            OP_RESOLVE,
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "subject": { "agent_id": agent_id },
                "project_root": "/repo",
            }),
            &store,
            &projects,
        )
        .await
        .unwrap();
        assert_eq!(resolved["verdict"], "allow");
        assert_eq!(resolved["revision"], 1);
    }

    #[tokio::test]
    async fn unparseable_answer_renudges_never_authors() {
        let store = fresh_store();
        let agent_id = create_agent(&store, "ses_renudge_subject");
        let projects = FixedProjects;
        let parked = dispatch(
            OP_PARK,
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "subject": { "agent_id": agent_id },
                "project_root": "/repo",
                "action_summary": "Publish the release?",
            }),
            &store,
            &projects,
        )
        .await
        .unwrap();
        let ask_id = parked["askId"].as_str().unwrap();
        let outcome = store
            .answer_parked_policy_ask(ask_id, "I am unsure.", 50, Some("ses_answerer"))
            .unwrap();
        let Some(prefrontal_core_store::policy_domain::PolicyParkAnswerResult::Renudged(ask)) =
            outcome
        else {
            panic!("unparseable policy answer must renudge the open ask");
        };
        assert!(ask.answer.is_none());
        assert_eq!(ask.last_renudged_at, Some(50));
        assert!(store
            .list_policy_domain_rules("approval")
            .unwrap()
            .is_empty());
        assert_eq!(store.policy_revision().unwrap(), 0);
    }

    /// Only the rule writes read the caller's identity, so only they may spend
    /// the store reads that classify it; queries and park never do.
    #[tokio::test]
    async fn caller_is_classified_only_for_rule_writes() {
        use std::sync::atomic::AtomicUsize;

        let store = fresh_store();
        let agent_id = create_agent(&store, "ses_classify");
        let projects = FixedProjects;
        let classified = AtomicUsize::new(0);
        let counting = |store: &AlfonsoCoreStore, stamp: &CallerStamp| {
            classified.fetch_add(1, Ordering::SeqCst);
            classify_caller(store, stamp)
        };
        let stamped = |mut params: Value| {
            params["callerHarness"] = json!("opencode");
            params["callerSession"] = json!("ses_classify");
            params
        };
        let rule = json!({
            "domain": "approval",
            "gate_id": "plexus.github_write",
            "scope_kind": "agent",
            "scope_id": agent_id,
        });

        let mut set_params = rule.clone();
        set_params["verdict"] = json!("allow");
        dispatch_with_classifier(OP_SET, stamped(set_params), &store, &projects, &counting)
            .await
            .unwrap();
        assert_eq!(classified.load(Ordering::SeqCst), 1, "policy.set");

        let queries = [
            (
                OP_RESOLVE,
                json!({
                    "domain": "approval",
                    "gate_id": "plexus.github_write",
                    "subject": { "agent_id": agent_id },
                    "project_root": "/repo",
                }),
            ),
            (
                OP_RESOLVE,
                json!({
                    "domain": "approval",
                    "gate_id": "plexus.github_write",
                    "subject": { "agent_id": agent_id },
                    "project_id": "project_1",
                }),
            ),
            (OP_LIST, json!({ "domain": "approval" })),
            (
                OP_PARK,
                json!({
                    "domain": "approval",
                    "gate_id": "plexus.github_write",
                    "subject": { "agent_id": agent_id },
                    "project_root": "/repo",
                    "action_summary": "Publish the release?",
                }),
            ),
        ];
        for (op, params) in queries {
            dispatch_with_classifier(op, stamped(params), &store, &projects, &counting)
                .await
                .unwrap_or_else(|error| panic!("{op}: {error:?}"));
            assert_eq!(classified.load(Ordering::SeqCst), 1, "{op}");
        }

        let deleted =
            dispatch_with_classifier(OP_DELETE, stamped(rule), &store, &projects, &counting)
                .await
                .unwrap();
        assert_eq!(deleted["deleted"], true);
        assert_eq!(classified.load(Ordering::SeqCst), 2, "policy.delete");
    }

    /// `policy.park` and the root form of `policy.resolve` share one registry
    /// lookup; each still names its own op in the refusal.
    #[tokio::test]
    async fn park_and_resolve_refuse_an_unregistered_root_under_their_own_op() {
        let store = fresh_store();
        let agent_id = create_agent(&store, "ses_unregistered_root");
        let projects = FixedProjects;
        let subject = json!({ "agent_id": agent_id });

        let park = dispatch(
            OP_PARK,
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "subject": subject,
                "project_root": "/elsewhere",
                "action_summary": "Publish the release?",
            }),
            &store,
            &projects,
        )
        .await
        .unwrap_err();
        assert_eq!(
            park,
            PolicyOpError::new(
                "project_unresolved",
                "policy.park: project_root could not be resolved by the projects registry",
            )
        );

        let empty_park = dispatch(
            OP_PARK,
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "subject": subject,
                "project_root": "",
                "action_summary": "Publish the release?",
            }),
            &store,
            &projects,
        )
        .await
        .unwrap_err();
        assert_eq!(
            empty_park,
            PolicyOpError::invalid("policy.park: project_root is required")
        );

        let resolve = dispatch(
            OP_RESOLVE,
            json!({
                "domain": "approval",
                "gate_id": "plexus.github_write",
                "subject": subject,
                "project_root": "/elsewhere",
            }),
            &store,
            &projects,
        )
        .await
        .unwrap_err();
        assert_eq!(
            resolve,
            PolicyOpError::new(
                "project_unresolved",
                "policy.resolve: project_root could not be resolved by the projects registry",
            )
        );
    }

    #[test]
    fn manifest_operations_carry_exact_policy_wire_names_and_kinds() {
        assert!(!OPERATIONS
            .iter()
            .any(|(name, _)| *name == "policy.revision_bump"));
        assert_eq!(
            OPERATIONS,
            [
                (OP_RESOLVE, ManagementOperationKind::Query),
                (OP_SET, ManagementOperationKind::Mutate),
                (OP_DELETE, ManagementOperationKind::Mutate),
                (OP_LIST, ManagementOperationKind::Query),
                (OP_PARK, ManagementOperationKind::Mutate),
            ]
        );
    }
}
