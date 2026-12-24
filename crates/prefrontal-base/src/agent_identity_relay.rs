//! Durable operator intents. Replies never write through the derived identity
//! replica: only the pull consumer owns its order and checkpoint.

use crate::agent_registry_ops::{self as ops, RegistryOpError};
pub use crate::entorhinal_route::{classify_call_error, RelayFailure};
use crate::op_error::ManagerOpError;
use prefrontal_core_store::{
    agent_identity_replica::{AppliedPair, CutoverState, IdentitySnapshot, RelayIntent},
    agent_registry::{AgentRow, ResolveAgent},
    import_run::FrozenAvatar,
    AlfonsoCoreStore,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use subc_client_rs::CallOptions;
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

mod create_recovery;
pub use create_recovery::recover_local_creates;
use create_recovery::{saved_create_refusal, CreateHeadError, CreateRefusalCode};

pub use crate::catalog_install::RELAY_TIMEOUT_MS;
pub const RELAY_LOCAL_WAIT_MS: u64 = 5_000;
const CREATE_CLAIM_WAIT_MS: u64 = 7_000;
const CREATE_CLAIM_RETRY_MS: u64 = 2_000;
const HIRE_AVATAR_KEY_PREFIX: &str = "hire-avatar:";

#[async_trait::async_trait]
pub trait IdentityRelay: Send + Sync {
    async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure>;

    /// A call that may take longer than the usual bound, because Entorhinal
    /// downloads something to answer it.
    async fn call_within(
        &self,
        op: &str,
        body: Value,
        _timeout: Duration,
    ) -> Result<Value, RelayFailure> {
        self.call(op, body).await
    }

    /// False if the daemon catalog cannot establish support. A hire shouldn't
    /// create a head it already knows it cannot attach to its supervisor.
    async fn supervisor_advertised(&self) -> bool {
        false
    }

    /// Runner declarations from the live daemon catalog. Only a successful
    /// read can establish that no runner was advertised.
    async fn runner_harnesses(
        &self,
    ) -> Result<crate::agent_details::RunnerHarnesses, ManagerOpError> {
        Ok(Default::default())
    }

    /// Whether Entorhinal accepts `network` on session registrations. A relay
    /// that cannot read the daemon catalog answers false, so it sends nothing
    /// new.
    async fn network_advertised(&self) -> bool {
        false
    }
}

pub struct SubcIdentityRelay {
    pub connection_file: PathBuf,
    pub project_root: PathBuf,
    pub catalog_consumer: crate::catalog_follower::CatalogSlot,
}

fn entorhinal_responder_verified(target: &RouteTarget) -> bool {
    // Deployment requirement: entorhinal MUST have reserved:true in subc.jsonc;
    // otherwise an unsupervised process could register that module id. The
    // pinned SDK route handle has no responder principal, and subc-control
    // 0.31.0 CatalogEntry has no reserved-registration field. This is the daemon's
    // fixed management target, not a name lookup or module-supplied attestation.
    matches!(target, RouteTarget::ManagementSurface { module_id } if module_id == "entorhinal")
}

#[async_trait::async_trait]
impl IdentityRelay for SubcIdentityRelay {
    async fn supervisor_advertised(&self) -> bool {
        let op = crate::agent_supervisor::OP;
        crate::catalog_follower::read_daemon_catalog_modules_for(
            &self.connection_file,
            &self.catalog_consumer,
            "entorhinal",
            op,
        )
        .await
        .is_ok_and(|modules| crate::entorhinal_sessions::catalog_advertises(&modules, op))
    }

    async fn runner_harnesses(
        &self,
    ) -> Result<crate::agent_details::RunnerHarnesses, ManagerOpError> {
        crate::catalog_follower::read_daemon_catalog_modules(
            &self.connection_file,
            &self.catalog_consumer,
        )
        .await
        .map(|catalog| crate::agent_details::runner_harnesses_from_catalog(&catalog))
    }

    async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
        self.call_within(op, body, Duration::from_millis(RELAY_TIMEOUT_MS))
            .await
    }

    async fn call_within(
        &self,
        op: &str,
        body: Value,
        timeout: Duration,
    ) -> Result<Value, RelayFailure> {
        let target = RouteTarget::ManagementSurface {
            module_id: "entorhinal".into(),
        };
        let route = crate::entorhinal_route::ManagementRoute::shared(
            &self.connection_file,
            BindIdentity::new(prefrontal_core::MODULE_ID, "agent-identity-relay"),
        );
        let bytes = route
            .call(
                serde_json::to_vec(&json!({"method":op,"params":body})).unwrap(),
                CallOptions {
                    timeout: Duration::from_millis(RELAY_TIMEOUT_MS),
                    ..Default::default()
                },
                CallOptions {
                    timeout,
                    ..Default::default()
                },
                crate::entorhinal_route::Retry::BeforeRequest,
            )
            .await
            .map_err(|e| match e {
                crate::entorhinal_route::RouteError::Connect(error) => RelayFailure::NotSent(error),
                crate::entorhinal_route::RouteError::Open(error) => {
                    RelayFailure::NotSent(error.to_string())
                }
                crate::entorhinal_route::RouteError::Request(error) => {
                    match classify_call_error(error) {
                        RelayFailure::Refused(body) if entorhinal_responder_verified(&target) => {
                            RelayFailure::VerifiedEntorhinalRefusal(body)
                        }
                        other => other,
                    }
                }
            })?;
        let envelope: Value = serde_json::from_slice(&bytes)
            .map_err(|e| RelayFailure::OutcomeUnknown(e.to_string()))?;
        if envelope
            .as_object()
            .is_none_or(|o| o.len() != 1 || !o.contains_key("result"))
        {
            return Err(RelayFailure::OutcomeUnknown(
                "unreadable relay result envelope".into(),
            ));
        }
        Ok(envelope["result"].clone())
    }

    async fn network_advertised(&self) -> bool {
        crate::entorhinal_sessions::LifecycleGate::network()
            .advertised(&self.connection_file, &self.catalog_consumer)
            .await
    }
}

pub fn handles(op: &str) -> bool {
    matches!(
        op,
        ops::OP_CREATE
            | ops::OP_RENAME
            | ops::OP_UPDATE_TAG
            | ops::OP_SET_LABELS
            | ops::OP_SET_AVATAR
            | ops::OP_SET_GITHUB_IDENTITY
            | ops::OP_DISPOSE
            | ops::OP_MERGE
            | ops::OP_IMPORT
            | ops::OP_ADOPT_CUTOVER
    )
}

fn now() -> i64 {
    crate::clock::now_ms()
}
fn storage(e: impl std::fmt::Display) -> RegistryOpError {
    RegistryOpError::storage(e.to_string())
}
fn key(params: &Value) -> Result<Option<String>, RegistryOpError> {
    match params.get("request_key") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if !s.is_empty() => Ok(Some(s.clone())),
        _ => Err(RegistryOpError::invalid(
            "request_key must be a non-empty string",
        )),
    }
}
pub fn new_intent(op: &str, body: Value, key: Option<String>) -> RelayIntent {
    let origin = if key.is_some() { "caller" } else { "server" };
    let key = key.unwrap_or_else(|| {
        use rand_core::RngCore;
        let mut b = [0u8; 16];
        rand_core::OsRng.fill_bytes(&mut b);
        b.iter().map(|v| format!("{v:02x}")).collect()
    });
    let mut body = body;
    body["request_key"] = json!(key);
    RelayIntent {
        request_key: key,
        key_origin: origin.into(),
        op: op.into(),
        body,
        outcome_kind: None,
        outcome: None,
        pair: None,
        agent_id: None,
    }
}
fn ambiguity(
    intent: &RelayIntent,
    code: &'static str,
    message: impl Into<String>,
) -> RegistryOpError {
    RegistryOpError::new(code, message).with_detail(
        json!({"op":intent.op,"request_key":intent.request_key,"key_origin":intent.key_origin}),
    )
}
fn source_error(check: &str, detail: Value) -> RegistryOpError {
    let mut detail = detail;
    detail["check"] = json!(check);
    RegistryOpError::invalid(format!("import source failed {check}")).with_detail(detail)
}

/// Bytes and closed-file status are checked on enrollment and on every send.
/// Opening a source never creates a missing database or consults its ledger.
fn verify_source(
    store: &AlfonsoCoreStore,
    path: &str,
    digest: &str,
) -> Result<(), RegistryOpError> {
    let p = Path::new(path);
    let bytes = std::fs::read(p)
        .map_err(|_| source_error("source_unreadable", json!({"snapshot_path":path})))?;
    if !bytes.starts_with(b"SQLite format 3\0") {
        return Err(source_error(
            "source_unreadable",
            json!({"snapshot_path":path}),
        ));
    }
    if PathBuf::from(format!("{path}-wal")).exists()
        || PathBuf::from(format!("{path}-shm")).exists()
        || format!("sha256:{:x}", Sha256::digest(&bytes)) != digest
    {
        return Err(source_error(
            "source_binding",
            json!({"snapshot_path":path}),
        ));
    }
    let (version, agents, claims, updated) = store
        .agent_identity_import_source_facts()
        .map_err(storage)?;
    let facts = AlfonsoCoreStore::inspect_agent_identity_import_source(p)
        .map_err(|_| source_error("source_unreadable", json!({"snapshot_path":path})))?;
    if facts.is_none() && version != 0 {
        return Err(source_error(
            "source_eligibility",
            json!({"snapshot_path":path}),
        ));
    }
    if facts.is_some_and(|f| f != (agents, claims, updated)) {
        return Err(source_error("source_stale", json!({"snapshot_path":path})));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportRequest {
    snapshot_path: String,
    expected_digest: String,
    request_key: Option<String>,
    actor: Option<String>,
    #[serde(rename = "callerHarness")]
    _harness: Option<String>,
    #[serde(rename = "callerSession")]
    _session: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdoptRequest {
    expected_incarnation: String,
    actor: Option<String>,
    #[serde(rename = "callerHarness")]
    _harness: Option<String>,
    #[serde(rename = "callerSession")]
    _session: Option<String>,
}

/// Identity bindings use the authenticated route. Other relay operations still
/// require a session that owns a primary board.
fn admit(
    store: &AlfonsoCoreStore,
    op: &str,
    params: &mut Value,
    caller: &ops::RegistryCaller,
    approved_review: Option<&crate::agent_hire::catalog::Review>,
) -> Result<(), RegistryOpError> {
    if let ops::RegistryCaller::ApprovedHire(authority) = caller {
        use prefrontal_core_store::hire_request::HireDecisionAction;
        if let Some(decision) = store
            .active_approved_hire(authority.ask_id())
            .map_err(storage)?
        {
            let key = decision.request_key();
            let matches = match (op, decision.action) {
                (ops::OP_CREATE, HireDecisionAction::Hire { params: frozen }) => {
                    crate::agent_hire::matches_approved_create(
                        store,
                        &key,
                        frozen,
                        params,
                        &decision.proposer,
                        approved_review,
                    )?
                }
                (ops::OP_DISPOSE, HireDecisionAction::Retire { agent_id }) => {
                    *params == json!({"agent_id":agent_id,"request_key":key})
                }
                _ => false,
            };
            if matches {
                return Ok(());
            }
        }
        return Err(RegistryOpError::new(
            "caller_not_admitted",
            "this call doesn't match the action the person approved",
        ));
    }
    let field =
        |params: &Value, name: &str| params.get(name).and_then(Value::as_str).map(str::to_owned);
    match op {
        ops::OP_CREATE => ops::authorize_create_caller(caller, params).map(|_| ()),
        ops::OP_SET_LABELS
        | ops::OP_SET_AVATAR
        | ops::OP_SET_GITHUB_IDENTITY
        | ops::OP_UPDATE_TAG => {
            let target = match op {
                ops::OP_SET_AVATAR => field(params, "agentId"),
                ops::OP_SET_LABELS => field(params, "agent_id").or_else(|| field(params, "agent")),
                _ => field(params, "agent_id"),
            }
            .unwrap_or_default();
            ops::require_agent_identity_binding_authority(
                store,
                caller,
                &target,
                params.get("callerHarness").and_then(Value::as_str),
                params.get("callerSession").and_then(Value::as_str),
            )
        }
        // A Fonso retires another one with the `hire` tool, which asks the person
        // first and comes back here as an approved hire. Its own scope never does
        // any of these, whatever board it has.
        ops::OP_RENAME | ops::OP_DISPOSE | ops::OP_MERGE | ops::OP_IMPORT => match caller {
            ops::RegistryCaller::Operator => Ok(()),
            _ => Err(RegistryOpError::new(
                "unauthorized",
                format!("{op} is served only to the user's own devices"),
            )),
        },
        _ => ops::require_primary_operator_for(
            store,
            params.get("callerSession").and_then(Value::as_str),
            op,
        ),
    }
}

pub async fn dispatch(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    op: &str,
    params: Value,
) -> Result<Value, RegistryOpError> {
    dispatch_completing_create(store, relay, op, params, &Ok, None).await
}

/// [`dispatch`], with `complete_create` applied to an admitted
/// `agent.create` request before it is decoded. The manager uses it to fill
/// in a running Pi head's residence address; it runs only after admission, so
/// a refused caller learns nothing about live Pi registrations.
/// `registration_root` comes from the transport bind, never the request body,
/// and is frozen with the local continuation for registration on recovery.
pub async fn dispatch_completing_create(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    op: &str,
    params: Value,
    complete_create: &(dyn Fn(Value) -> Result<Value, RegistryOpError> + Send + Sync),
    registration_root: Option<&str>,
) -> Result<Value, RegistryOpError> {
    dispatch_completing_create_as(
        store,
        relay,
        op,
        params,
        complete_create,
        registration_root,
        &ops::RegistryCaller::LocalResidence,
    )
    .await
}

pub async fn dispatch_completing_create_as(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    op: &str,
    params: Value,
    complete_create: &(dyn Fn(Value) -> Result<Value, RegistryOpError> + Send + Sync),
    registration_root: Option<&str>,
    caller: &ops::RegistryCaller,
) -> Result<Value, RegistryOpError> {
    if params
        .get("request_key")
        .and_then(Value::as_str)
        .is_some_and(|key| {
            key.starts_with("hire:")
                || key.starts_with("hire-ask:")
                || key.starts_with(HIRE_AVATAR_KEY_PREFIX)
        })
    {
        return Err(RegistryOpError::new(
            "request_key_reserved",
            "request key belongs to the hire service",
        ));
    }
    dispatch_inner(
        store,
        relay,
        op,
        params,
        complete_create,
        registration_root,
        caller,
        None,
        None,
        None,
    )
    .await
}

pub(crate) async fn dispatch_hire_create(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    params: Value,
    caller: &ops::RegistryCaller,
    approved_review: Option<&crate::agent_hire::catalog::Review>,
    marker: Option<&prefrontal_core_store::hire_request::CatalogHireMarker<'_>>,
    rootless_hire: bool,
) -> Result<Value, RegistryOpError> {
    debug_assert!(params["request_key"]
        .as_str()
        .is_some_and(|key| key.starts_with("hire:")));
    dispatch_inner(
        store,
        relay,
        ops::OP_CREATE,
        params,
        &Ok,
        None,
        caller,
        Some(rootless_hire),
        approved_review,
        marker,
    )
    .await
}

pub(crate) async fn dispatch_hire_avatar(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    hire_key: &str,
    agent_id: &str,
    avatar: &FrozenAvatar,
    version: i64,
) -> Result<Value, RegistryOpError> {
    dispatch_inner(
        store,
        relay,
        ops::OP_SET_AVATAR,
        json!({
            "request_key": format!("{HIRE_AVATAR_KEY_PREFIX}{hire_key}"),
            "agentId": agent_id,
            "type": avatar.avatar_type,
            "genome": avatar.genome,
            "version": version,
        }),
        &Ok,
        None,
        &ops::RegistryCaller::Operator,
        None,
        None,
        None,
    )
    .await
}

pub(crate) async fn resume_hire_create(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    intent: RelayIntent,
) -> Result<Value, RegistryOpError> {
    if intent.op != ops::OP_CREATE {
        return Err(RegistryOpError::new(
            "request_key_reused_across_ops",
            "request key belongs to another operation",
        ));
    }
    resume(store, relay, intent).await
}

pub async fn dispatch_hire_retire(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    params: Value,
    authority: &ops::ApprovedHire,
) -> Result<Value, RegistryOpError> {
    dispatch_inner(
        store,
        relay,
        ops::OP_DISPOSE,
        params,
        &Ok,
        None,
        &ops::RegistryCaller::ApprovedHire(authority.clone()),
        None,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_inner(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    op: &str,
    mut params: Value,
    complete_create: &(dyn Fn(Value) -> Result<Value, RegistryOpError> + Send + Sync),
    registration_root: Option<&str>,
    caller: &ops::RegistryCaller,
    rootless_hire: Option<bool>,
    approved_review: Option<&crate::agent_hire::catalog::Review>,
    marker: Option<&prefrontal_core_store::hire_request::CatalogHireMarker<'_>>,
) -> Result<Value, RegistryOpError> {
    #[cfg(any(test, feature = "fault-seams"))]
    if !store.is_agent_identity_cut() {
        return Err(RegistryOpError::new(
            "cutover_not_recorded",
            "identity authority has not been cut over",
        ));
    }
    let harness = params
        .get("callerHarness")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let session = params
        .get("callerSession")
        .and_then(Value::as_str)
        .map(str::to_owned);
    admit(store, op, &mut params, caller, approved_review)?;
    if op == ops::OP_ADOPT_CUTOVER {
        return adopt(store, relay, params).await;
    }
    let supplied = key(&params)?;
    if op == ops::OP_IMPORT {
        return import(store, relay, params, supplied).await;
    }
    if op == ops::OP_CREATE {
        params = complete_create(params)?;
    }
    let (body, mut local) = if let Some(rootless_hire) = rootless_hire {
        ops::prepare_hire_create(params, rootless_hire)?
    } else {
        ops::prepare_identity_relay(op, params)?
    };
    if let (Some(local), Some(root)) = (&mut local, registration_root) {
        local["registration_project_root"] = json!(root);
    }
    let proposed = new_intent(op, body, supplied);
    if let Some(saved) = store
        .agent_identity_relay_intent(&proposed.request_key)
        .map_err(storage)?
    {
        if saved.op != op {
            return Err(RegistryOpError::new(
                "request_key_reused_across_ops",
                "request key belongs to another operation",
            ));
        }
    }
    let intent = store
        .freeze_agent_identity_relay_with_hire(
            &proposed,
            local.as_ref(),
            harness.as_deref(),
            session.as_deref(),
            now(),
            marker,
        )
        .map_err(storage)?;
    if (approved_review.is_some() || proposed.body.pointer("/install/review_id").is_some())
        && intent.body != proposed.body
    {
        return Err(storage(
            "frozen catalog create does not match the approved hire",
        ));
    }
    if proposed.request_key.starts_with(HIRE_AVATAR_KEY_PREFIX) && intent.body != proposed.body {
        return Err(storage("frozen avatar does not match the hire"));
    }
    resume(store, relay, intent).await
}

async fn import(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    params: Value,
    supplied: Option<String>,
) -> Result<Value, RegistryOpError> {
    let enrollment = store.agent_identity_import_enrollment().map_err(storage)?;
    let state = store.agent_identity_cutover_state().map_err(storage)?;
    if let Some(e) = &enrollment {
        if supplied.as_deref() == e["request_key"].as_str() && e["outcome_kind"] == "success" {
            return Ok(e["outcome"].clone());
        }
    }
    if state != Some(CutoverState::AwaitingImport) {
        return Err(RegistryOpError::new(
            "import_already_done",
            "import has already been recorded",
        ));
    }
    let r: ImportRequest =
        serde_json::from_value(params).map_err(|e| RegistryOpError::invalid(e.to_string()))?;
    if let Some(e) = &enrollment {
        if e["path"] != r.snapshot_path
            || e["digest"] != r.expected_digest
            || supplied.as_deref() != e["request_key"].as_str()
        {
            if e["in_flight"] == true
                || !matches!(e["outcome_kind"].as_str(), Some("refusal" | "not_sent"))
                || supplied.as_deref() == e["request_key"].as_str()
            {
                return Err(source_error(
                    "enrollment_mismatch",
                    json!({"path":e["path"],"digest":e["digest"],"request_key":e["request_key"]}),
                ));
            }
        } else {
            verify_source(store, &r.snapshot_path, &r.expected_digest)?;
            let intent = store
                .agent_identity_relay_intent(e["request_key"].as_str().unwrap())
                .map_err(storage)?
                .ok_or_else(|| storage("missing import intent"))?;
            return send_import(store, relay, intent, &r.snapshot_path, &r.expected_digest).await;
        }
    }
    verify_source(store, &r.snapshot_path, &r.expected_digest)?;
    let proposed = new_intent(
        ops::OP_IMPORT,
        json!({"snapshot_path":r.snapshot_path,"actor":r.actor}),
        r.request_key,
    );
    if store
        .agent_identity_relay_intent(&proposed.request_key)
        .map_err(storage)?
        .is_some()
    {
        return Err(RegistryOpError::new(
            "request_key_reused_across_ops",
            "request key is already recorded",
        ));
    }
    let session = r._session.as_deref().unwrap_or("");
    if !store
        .enroll_agent_identity_import(
            &proposed,
            &r.snapshot_path,
            &r.expected_digest,
            session,
            now(),
        )
        .map_err(storage)?
    {
        return Err(source_error(
            "enrollment_mismatch",
            json!({"path":r.snapshot_path,"digest":r.expected_digest,"request_key":proposed.request_key}),
        ));
    }
    send_import(store, relay, proposed, &r.snapshot_path, &r.expected_digest).await
}

pub async fn send_import(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    intent: RelayIntent,
    path: &str,
    digest: &str,
) -> Result<Value, RegistryOpError> {
    verify_source(store, path, digest)?;
    let reply = send(store, relay, &intent).await?;
    Ok(reply)
}

/// Entorhinal's refusals of `agent.import` that end by themselves: its store is
/// still opening, or a change of its identity log is under way. Sending the
/// import again with the same request key is safe.
pub fn import_refusal_passes(code: &str) -> bool {
    matches!(
        code,
        "storage_unavailable"
            | "store_unavailable"
            | "identity_log_enabling"
            | "identity_log_contended"
            | "hub_not_ready"
    )
}

pub async fn send_zero_import(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    intent: RelayIntent,
    path: &str,
    digest: &str,
) -> Result<Value, RegistryOpError> {
    verify_source(store, path, digest)?;
    send_inner(store, relay, &intent, true).await
}

async fn adopt(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    params: Value,
) -> Result<Value, RegistryOpError> {
    let r: AdoptRequest =
        serde_json::from_value(params).map_err(|e| RegistryOpError::invalid(e.to_string()))?;
    let _ = r.actor;
    if let Some(pair) = store.agent_identity_adoption().map_err(storage)? {
        if pair.incarnation == r.expected_incarnation {
            return Ok(json!(pair));
        }
        return Err(RegistryOpError::new(
            "import_already_done",
            "cutover adoption has already been recorded",
        ));
    }
    if store.agent_identity_cutover_state().map_err(storage)? != Some(CutoverState::AwaitingImport)
    {
        return Err(RegistryOpError::new(
            "import_already_done",
            "an import has already committed",
        ));
    }
    let raw = tokio::time::timeout(
        Duration::from_millis(RELAY_TIMEOUT_MS),
        relay.call("agent.snapshot", json!({})),
    )
    .await
    .map_err(|_| RegistryOpError::new("relay_outcome_unknown", "snapshot timed out"))?
    .map_err(|f| match f {
        RelayFailure::Refused(b) | RelayFailure::VerifiedEntorhinalRefusal(b) => {
            RegistryOpError::upstream(b)
        }
        RelayFailure::NotSent(m) => RegistryOpError::new("relay_not_sent", m),
        RelayFailure::OutcomeUnknown(m) => RegistryOpError::new("relay_outcome_unknown", m),
    })?;
    let snapshot: IdentitySnapshot =
        serde_json::from_value(raw).map_err(|e| RegistryOpError::invalid(e.to_string()))?;
    if snapshot.incarnation != r.expected_incarnation {
        return Err(RegistryOpError::invalid("snapshot incarnation does not match").with_detail(json!({"expected_incarnation":r.expected_incarnation,"observed_incarnation":snapshot.incarnation})));
    }
    store
        .adopt_agent_identity_snapshot(&snapshot, r._session.as_deref().unwrap_or(""), now())
        .map_err(storage)?;
    crate::scope_owner::scope_set_changed();
    Ok(json!({"incarnation":snapshot.incarnation,"generation":snapshot.generation}))
}

fn pair(reply: &Value) -> Result<AppliedPair, RegistryOpError> {
    let i = reply["incarnation"]
        .as_str()
        .filter(|i| {
            i.len() == 16
                && i.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        .ok_or_else(|| RegistryOpError::invalid("invalid relay incarnation"))?;
    let g = reply["generation"]
        .as_i64()
        .filter(|g| *g >= 0)
        .ok_or_else(|| RegistryOpError::invalid("invalid relay generation"))?;
    Ok(AppliedPair {
        incarnation: i.into(),
        generation: g,
    })
}

fn validate_reply(
    op: &str,
    v: &Value,
    catalog_create: bool,
) -> Result<AppliedPair, RegistryOpError> {
    let p = pair(v)?;
    let keys: &[&str] = match op {
        ops::OP_CREATE if catalog_create => &["agent", "install"],
        ops::OP_CREATE | ops::OP_RENAME | ops::OP_UPDATE_TAG | ops::OP_SET_LABELS => &["agent"],
        ops::OP_SET_AVATAR => &["avatar", "applied"],
        ops::OP_SET_GITHUB_IDENTITY => &["github_identity"],
        ops::OP_DISPOSE | ops::OP_MERGE => &["gone"],
        ops::OP_IMPORT => &["agents_imported", "claims_imported"],
        _ => return Err(RegistryOpError::invalid("unknown relay reply")),
    };
    let object = v
        .as_object()
        .ok_or_else(|| RegistryOpError::invalid("relay result must be an object"))?;
    if object.len() != keys.len() + 2 || keys.iter().any(|k| !object.contains_key(*k)) {
        return Err(RegistryOpError::invalid("invalid relay reply keys"));
    }
    if let Some(a) = object.get("agent") {
        let allowed = [
            "agent_id",
            "name",
            "name_version",
            "tag",
            "labels",
            "role",
            "project_id",
            "workspace_id",
            "created_at",
            "agent_generation",
        ];
        let a = a
            .as_object()
            .ok_or_else(|| RegistryOpError::invalid("invalid relay digest"))?;
        if a.keys().any(|k| !allowed.contains(&k.as_str()))
            || ["agent_id", "name", "tag", "role"]
                .iter()
                .any(|k| !a.get(*k).is_some_and(Value::is_string))
            || ["name_version", "agent_generation"]
                .iter()
                .any(|k| a.get(*k).and_then(Value::as_i64).is_none_or(|n| n <= 0))
            || a.get("created_at")
                .and_then(Value::as_i64)
                .is_none_or(|n| n < 0)
            || a.get("labels")
                .and_then(Value::as_array)
                .is_none_or(|v| v.iter().any(|v| !v.is_string()))
            || !matches!(
                a.get("role").and_then(Value::as_str),
                Some("assistant" | "workspace_head" | "head" | "hiree")
            )
            // The identity registry (Entorhinal, which owns agent records since
            // the identity cut) sends an explicit null for an agent with no
            // project or workspace, such as a head whose project isn't placed
            // in a workspace yet.
            || ["project_id", "workspace_id"]
                .iter()
                .any(|k| a.get(*k).is_some_and(|v| !v.is_string() && !v.is_null()))
        {
            return Err(RegistryOpError::invalid("invalid relay digest fields"));
        }
    }
    if let Some(gone) = object.get("gone") {
        let merged = gone["reason"] == "merged";
        if gone["reason"] != "deleted" && !merged
            || gone["at"].as_i64().is_none_or(|n| n < 0)
            || gone
                .as_object()
                .is_none_or(|o| o.len() != if merged { 3 } else { 2 })
            || merged && !gone["into_agent_id"].is_string()
        {
            return Err(RegistryOpError::invalid("invalid relay gone"));
        }
    }
    if op == ops::OP_IMPORT && keys.iter().any(|k| v[*k].as_i64().is_none_or(|n| n < 0)) {
        return Err(RegistryOpError::invalid("invalid import counts"));
    }
    if op == ops::OP_SET_AVATAR && !v["applied"].is_boolean() {
        return Err(RegistryOpError::invalid("invalid avatar applied flag"));
    }
    if op == ops::OP_SET_AVATAR {
        let a = v["avatar"]
            .as_object()
            .ok_or_else(|| RegistryOpError::invalid("invalid avatar reply"))?;
        if !a.get("genome").is_some_and(Value::is_string)
            || a.keys()
                .any(|k| !["genome", "type", "version"].contains(&k.as_str()))
            || a.get("type").is_some_and(|v| !v.is_string())
            || a.get("version").is_some_and(|v| v.as_i64().is_none())
        {
            return Err(RegistryOpError::invalid("invalid avatar reply fields"));
        }
    }
    if op == ops::OP_SET_GITHUB_IDENTITY && !v["github_identity"].is_null() {
        serde_json::from_value::<prefrontal_core_store::agent_registry::GithubIdentity>(
            v["github_identity"].clone(),
        )
        .map_err(|_| RegistryOpError::invalid("invalid GitHub identity reply"))?;
        for key in ["installation_id", "client_id"] {
            if v["github_identity"].get(key).is_some_and(Value::is_null) {
                return Err(RegistryOpError::invalid(
                    "invalid GitHub optional reply field",
                ));
            }
        }
    }
    Ok(p)
}

async fn send(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    intent: &RelayIntent,
) -> Result<Value, RegistryOpError> {
    send_inner(store, relay, intent, false).await
}

fn valid_hire_install_result(body: &Value, reply: &Value) -> bool {
    let install = &reply["install"];
    if install["state"] != "installed"
        || ["package", "version"]
            .into_iter()
            .any(|key| install[key].as_str().is_none_or(str::is_empty))
    {
        return false;
    }
    if body.pointer("/install/persona").is_some() {
        return install.get("generation").is_none();
    }
    if body.pointer("/install/approval/ask_id").is_some()
        && install["generation"]
            .as_str()
            .is_some_and(|generation| !generation.is_empty())
    {
        // A pre-cutover intent must be replayed as written. Its old install
        // ID is not a journal number and is never used to release a fence.
        return true;
    }
    install["generation"]
        .as_u64()
        .zip(reply["generation"].as_u64())
        .is_some_and(|(pin, journal)| pin <= journal)
}

async fn send_inner(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    intent: &RelayIntent,
    auto_adopt: bool,
) -> Result<Value, RegistryOpError> {
    store
        .begin_agent_identity_relay_attempt(&intent.request_key, now())
        .map_err(storage)?;
    let result = tokio::time::timeout(
        Duration::from_millis(RELAY_TIMEOUT_MS),
        relay.call(&intent.op, intent.body.clone()),
    )
    .await
    .unwrap_or_else(|_| Err(RelayFailure::OutcomeUnknown("relay timed out".into())));
    let catalog_create = intent.op == ops::OP_CREATE && intent.body.get("install").is_some();
    let result = result.and_then(|v| {
        validate_reply(&intent.op, &v, catalog_create)
            .map(|_| v)
            .map_err(|e| RelayFailure::OutcomeUnknown(e.message))
    });
    let result = if catalog_create {
        match result {
            Ok(reply)
                if reply.pointer("/agent/agent_id") != intent.body.get("agent_id")
                    || !valid_hire_install_result(&intent.body, &reply) =>
            {
                Err(RelayFailure::OutcomeUnknown(
                    "unreadable catalog hire create result".into(),
                ))
            }
            Err(RelayFailure::Refused(error) | RelayFailure::VerifiedEntorhinalRefusal(error))
                if crate::agent_hire::catalog::retryable_upstream(&error.code) =>
            {
                Err(RelayFailure::OutcomeUnknown(error.code))
            }
            result => result,
        }
    } else {
        result
    };
    match result {
        Ok(reply) => {
            let p = pair(&reply)?;
            let id = reply
                .pointer("/agent/agent_id")
                .and_then(Value::as_str)
                .or_else(|| intent.body["agent_id"].as_str())
                .or_else(|| intent.body["agentId"].as_str());
            store
                .record_agent_identity_relay_outcome(
                    &intent.request_key,
                    "success",
                    &reply,
                    Some(&p),
                    id,
                    now(),
                )
                .map_err(storage)?;
            Ok(reply)
        }
        Err(f) => {
            let adopt = auto_adopt
                && matches!(&f, RelayFailure::VerifiedEntorhinalRefusal(b) if b.code == "import_already_done");
            let (kind, error, raw) = match f {
                RelayFailure::Refused(b) | RelayFailure::VerifiedEntorhinalRefusal(b) => {
                    let raw = json!(b);
                    ("refusal", RegistryOpError::upstream(b), raw)
                }
                RelayFailure::NotSent(m) => (
                    "not_sent",
                    ambiguity(intent, "relay_not_sent", m),
                    Value::Null,
                ),
                RelayFailure::OutcomeUnknown(m) => (
                    "unknown",
                    ambiguity(intent, "relay_outcome_unknown", m),
                    Value::Null,
                ),
            };
            store
                .record_agent_identity_relay_outcome(
                    &intent.request_key,
                    kind,
                    &raw,
                    None,
                    None,
                    now(),
                )
                .map_err(storage)?;
            if adopt {
                return auto_adopt_zero_import(store, relay, &intent.request_key).await;
            }
            Err(error)
        }
    }
}

async fn auto_adopt_zero_import(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    request_key: &str,
) -> Result<Value, RegistryOpError> {
    let epoch = store
        .begin_agent_identity_sync("never_served_auto_adopt")
        .map_err(storage)?;
    let raw = tokio::time::timeout(
        Duration::from_millis(RELAY_TIMEOUT_MS),
        relay.call("agent.snapshot", json!({})),
    )
    .await
    .map_err(|_| RegistryOpError::new("relay_outcome_unknown", "snapshot timed out"))?
    .map_err(|f| match f {
        RelayFailure::Refused(b) | RelayFailure::VerifiedEntorhinalRefusal(b) => {
            RegistryOpError::upstream(b)
        }
        RelayFailure::NotSent(m) => RegistryOpError::new("relay_not_sent", m),
        RelayFailure::OutcomeUnknown(m) => RegistryOpError::new("relay_outcome_unknown", m),
    })?;
    let snapshot: IdentitySnapshot =
        serde_json::from_value(raw).map_err(|e| RegistryOpError::invalid(e.to_string()))?;
    store
        .adopt_never_served_agent_identity_snapshot(&snapshot, request_key, epoch, now())
        .map_err(storage)?;
    eprintln!(
        "[agent-identity] never_served_auto_adopt incarnation={} generation={} responder_verification=deployment_requirement(entorhinal.reserved=true)",
        snapshot.incarnation, snapshot.generation
    );
    store
        .cleanup_adopted_agent_identity_zero_import()
        .map_err(storage)?;
    Ok(json!({"incarnation":snapshot.incarnation,"generation":snapshot.generation}))
}

pub async fn resume(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    intent: RelayIntent,
) -> Result<Value, RegistryOpError> {
    let saved = intent.clone();
    // Claim retries share the request budget with the identity relay and replica
    // catch-up, leaving time to return a named refusal before the outer timeout.
    let claim_deadline = tokio::time::Instant::now() + Duration::from_millis(CREATE_CLAIM_WAIT_MS);
    // An incarnation-change resend must not reset the caller's ten-second
    // budget. Keep the entire relay/continuation leg inside four plus five.
    match tokio::time::timeout(
        Duration::from_millis(RELAY_TIMEOUT_MS + RELAY_LOCAL_WAIT_MS),
        resume_inner(store, relay, intent, claim_deadline),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => {
            let latest = store
                .agent_identity_relay_intent(&saved.request_key)
                .map_err(storage)?
                .unwrap_or(saved);
            if let (Some(pair), Some(id)) = (&latest.pair, &latest.agent_id) {
                Err(RegistryOpError::new("relay_committed_local_pending","identity committed; local continuation is pending").with_detail(json!({"op":latest.op,"request_key":latest.request_key,"agent_id":id,"incarnation":pair.incarnation,"generation":pair.generation})))
            } else {
                Err(ambiguity(
                    &latest,
                    "relay_outcome_unknown",
                    "relay continuation exceeded its request budget",
                ))
            }
        }
    }
}

async fn resume_inner(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    mut intent: RelayIntent,
    claim_deadline: tokio::time::Instant,
) -> Result<Value, RegistryOpError> {
    if intent.outcome_kind.as_deref() != Some("success") {
        send(store, relay, &intent).await?;
        intent = store
            .agent_identity_relay_intent(&intent.request_key)
            .map_err(storage)?
            .unwrap();
    }
    if intent.op == ops::OP_CREATE {
        if let Some(refusal) = saved_create_refusal(store, &intent.request_key)? {
            return Err(refusal);
        }
    }
    let committed = intent
        .pair
        .as_ref()
        .ok_or_else(|| storage("success has no relay pair"))?;
    let id = intent
        .agent_id
        .as_deref()
        .ok_or_else(|| storage("success has no agent id"))?;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(RELAY_LOCAL_WAIT_MS);
    loop {
        let model = store.read_agent_identity_model().map_err(storage)?;
        let applied = model.pair.as_ref();
        let changed = applied.is_some_and(|p| p.incarnation != committed.incarnation);
        let caught = applied.is_some_and(|p| {
            p.incarnation == committed.incarnation && p.generation >= committed.generation
        });
        let row = model.agents.iter().find(|r| r.agent_id == id);
        let mut reply = intent
            .outcome
            .clone()
            .ok_or_else(|| storage("success has no relay reply"))?;
        let settlement = reply.as_object_mut().and_then(|o| o.remove("_settlement"));
        if let Some(settlement) = settlement {
            let p = pair(&settlement)?;
            let settled = &settlement["row"];
            if settled.is_null() {
                store
                    .close_agent_identity_relay(&intent.request_key, now())
                    .map_err(storage)?;
                return Err(RegistryOpError::new(
                    "unknown_agent",
                    "agent is absent from the restored snapshot",
                )
                .with_detail(json!({"agent_id":id,"request_key":intent.request_key})));
            }
            match settled["status"].as_str() {
                Some("live") if intent.op == ops::OP_CREATE => {
                    reply = json!({"agent":identity_snapshot_digest(settled)?})
                }
                Some("live") => {
                    send(store, relay, &intent).await?;
                    let resent = store
                        .agent_identity_relay_intent(&intent.request_key)
                        .map_err(storage)?
                        .unwrap();
                    return Box::pin(resume_inner(store, relay, resent, claim_deadline)).await;
                }
                Some("retired" | "merged") => {
                    let gone = if settled["status"] == "retired" {
                        json!({"reason":"deleted","at":settled["terminal_at_ms"]})
                    } else {
                        json!({"reason":"merged","at":settled["terminal_at_ms"],"into_agent_id":settled["merged_into"]})
                    };
                    let matched = intent.op == ops::OP_DISPOSE && settled["status"] == "retired"
                        || intent.op == ops::OP_MERGE
                            && settled["status"] == "merged"
                            && settled["merged_into"] == intent.body["into_agent_id"];
                    if !matched {
                        store
                            .close_agent_identity_relay(&intent.request_key, now())
                            .map_err(storage)?;
                        return Err(RegistryOpError::new(
                            "gone",
                            "restored snapshot does not match the terminal intent",
                        )
                        .with_detail(gone));
                    }
                    reply = json!({"gone":gone});
                }
                _ => return Err(storage("invalid snapshot settlement")),
            }
            reply["incarnation"] = json!(p.incarnation);
            reply["generation"] = json!(p.generation);
            if intent.op == ops::OP_CREATE {
                register_foreground_create_head(store, relay, &intent, id, claim_deadline).await?;
                let state = store
                    .finish_agent_identity_create(&intent.request_key, id, now())
                    .map_err(storage)?;
                if state != "bound" {
                    return Err(RegistryOpError::new(
                        "residence_changed",
                        "create residence was bound by another path",
                    )
                    .with_detail(json!({"agent_id":id,"request_key":intent.request_key})));
                }
                crate::scope_owner::scope_set_changed();
                return join_digest(store, reply);
            }
            if intent.op == ops::OP_DISPOSE {
                if let Some(receipt) = store.agent_identity_terminal_receipt(id).map_err(storage)? {
                    if receipt.terminal_reason == "retired" {
                        reply["bounced_deliveries"] = json!(receipt.bounced_deliveries);
                        store
                            .close_agent_identity_relay(&intent.request_key, now())
                            .map_err(storage)?;
                        return Ok(reply);
                    }
                }
            } else {
                store
                    .close_agent_identity_relay(&intent.request_key, now())
                    .map_err(storage)?;
                return join_digest(store, reply);
            }
        }
        if changed {
            let p = applied.unwrap();
            let Some(row) = row else {
                store
                    .close_agent_identity_relay(&intent.request_key, now())
                    .map_err(storage)?;
                return Err(RegistryOpError::new(
                    "unknown_agent",
                    "agent is absent from the restored snapshot",
                )
                .with_detail(json!({"agent_id":id,"request_key":intent.request_key})));
            };
            if let Some(terminal) = &row.terminal {
                let gone = snapshot_gone(row)?;
                let matched = match terminal {
                    prefrontal_core_store::agent_registry::AgentTerminal::Deleted { .. } => {
                        intent.op == ops::OP_DISPOSE
                    }
                    prefrontal_core_store::agent_registry::AgentTerminal::Merged {
                        into_agent_id,
                        ..
                    } => {
                        intent.op == ops::OP_MERGE && intent.body["into_agent_id"] == *into_agent_id
                    }
                };
                if !matched {
                    store
                        .close_agent_identity_relay(&intent.request_key, now())
                        .map_err(storage)?;
                    return Err(RegistryOpError::new(
                        "gone",
                        "agent is terminal in the restored snapshot",
                    )
                    .with_detail(gone));
                }
                reply = json!({"gone":gone});
            } else if intent.op == ops::OP_CREATE {
                reply = json!({"agent":snapshot_digest(store,row)?});
            } else {
                // A live restore lost this commit. Resume the frozen intent, not
                // a new key or a cached post-image carrying the snapshot's pair.
                send(store, relay, &intent).await?;
                intent = store
                    .agent_identity_relay_intent(&intent.request_key)
                    .map_err(storage)?
                    .unwrap();
                return Box::pin(resume_inner(store, relay, intent, claim_deadline)).await;
            }
            reply["incarnation"] = json!(p.incarnation);
            reply["generation"] = json!(p.generation);
        }
        if intent.op == ops::OP_CREATE && (caught || changed) {
            if let Some(row) = row {
                if row.terminal.is_some() {
                    return Err(
                        RegistryOpError::new("gone", "agent terminalized before binding")
                            .with_detail(snapshot_gone(row)?),
                    );
                }
                register_foreground_create_head(store, relay, &intent, id, claim_deadline).await?;
                let state = store
                    .finish_agent_identity_create(&intent.request_key, id, now())
                    .map_err(storage)?;
                if state != "bound" {
                    return Err(RegistryOpError::new(
                        "residence_changed",
                        "create residence was bound by another path",
                    )
                    .with_detail(json!({"agent_id":id,"request_key":intent.request_key})));
                }
                crate::scope_owner::scope_set_changed();
                return join_digest(store, reply);
            }
        } else if intent.op == ops::OP_DISPOSE && (caught || changed) {
            if let Some(receipt) = store.agent_identity_terminal_receipt(id).map_err(storage)? {
                if receipt.terminal_reason == "retired" {
                    reply["bounced_deliveries"] = json!(receipt.bounced_deliveries);
                    store
                        .close_agent_identity_relay(&intent.request_key, now())
                        .map_err(storage)?;
                    return Ok(reply);
                }
            }
        } else if !matches!(intent.op.as_str(), ops::OP_CREATE | ops::OP_DISPOSE) {
            store
                .close_agent_identity_relay(&intent.request_key, now())
                .map_err(storage)?;
            return join_digest(store, reply);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(RegistryOpError::new("relay_committed_local_pending","identity committed; local continuation is pending").with_detail(json!({"op":intent.op,"request_key":intent.request_key,"agent_id":id,"incarnation":committed.incarnation,"generation":committed.generation})));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn snapshot_gone(row: &AgentRow) -> Result<Value, RegistryOpError> {
    match row
        .terminal
        .as_ref()
        .ok_or_else(|| storage("missing terminal state"))?
    {
        prefrontal_core_store::agent_registry::AgentTerminal::Deleted { at } => {
            Ok(json!({"reason":"deleted","at":at}))
        }
        prefrontal_core_store::agent_registry::AgentTerminal::Merged { at, into_agent_id } => {
            Ok(json!({"reason":"merged","at":at,"into_agent_id":into_agent_id}))
        }
    }
}

fn identity_snapshot_digest(row: &Value) -> Result<Value, RegistryOpError> {
    let mut digest = json!({"agent_id":row["agent_id"],"name":row["name"],"name_version":row["name_version"],"tag":row["tag"],"labels":row["labels"],"role":row["role"],"created_at":row["created_at_ms"],"agent_generation":row["agent_generation"]});
    for k in ["project_id", "workspace_id"] {
        if !row[k].is_null() {
            digest[k] = row[k].clone();
        }
    }
    Ok(digest)
}

struct RelaySessionService<'a>(&'a dyn IdentityRelay);

#[async_trait::async_trait]
impl crate::entorhinal_sessions::SessionService for RelaySessionService<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        let result =
            self.0
                .call(method, params)
                .await
                .map_err(|error| match error {
                    RelayFailure::Refused(error)
                    | RelayFailure::VerifiedEntorhinalRefusal(error) => error,
                    RelayFailure::NotSent(message) => ErrorBody::new("transport_failure", message),
                    RelayFailure::OutcomeUnknown(message) => {
                        ErrorBody::new("relay_outcome_unknown", message)
                    }
                })?;
        serde_json::to_vec(&json!({"result":result}))
            .map_err(|e| ErrorBody::new("invalid_reply", e.to_string()))
    }

    async fn network_advertised(&self) -> bool {
        self.0.network_advertised().await
    }
}

async fn register_foreground_create_head(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    intent: &RelayIntent,
    id: &str,
    claim_deadline: tokio::time::Instant,
) -> Result<(), RegistryOpError> {
    if intent.body["role"] != "head" {
        return Ok(());
    }
    register_create_head(store, relay, &intent.request_key, id, Some(claim_deadline))
        .await
        .map_err(CreateHeadError::into_error)
}

async fn register_create_head(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    request_key: &str,
    id: &str,
    claim_deadline: Option<tokio::time::Instant>,
) -> Result<(), CreateHeadError> {
    let local = store
        .agent_identity_create_local_fields(request_key)
        .map_err(storage)?;
    if local["rootless_hire"] == true {
        return Ok(());
    }
    let harness = local
        .pointer("/residence/harness")
        .and_then(Value::as_str)
        .ok_or_else(|| CreateHeadError::frozen_fields("missing head harness"))?;
    if !matches!(harness, "opencode" | "pi") {
        return Ok(());
    }
    let address_json = local
        .pointer("/residence/address_json")
        .and_then(Value::as_str)
        .ok_or_else(|| CreateHeadError::frozen_fields("missing head address"))?;
    // The initial residence bind refuses an agent that already has a residence.
    // Avoid registering another session for a create that will be refused.
    if store
        .get_agent_row(id)
        .map_err(storage)?
        .and_then(|row| row.residence)
        .is_some_and(|residence| {
            let harness_matches = residence.harness.as_str() == harness;
            !harness_matches || residence.address_json != address_json
        })
    {
        return Err(CreateHeadError::refusal(
            CreateRefusalCode::ResidenceChanged,
            "create residence was bound by another path",
            Some(json!({"agent_id":id,"request_key":request_key})),
        ));
    }
    let address: Value =
        serde_json::from_str(address_json).map_err(CreateHeadError::frozen_fields)?;
    if harness == "pi"
        && address
            .as_object()
            .is_some_and(|fields| fields.len() == 1 && fields.contains_key("project_root"))
    {
        // A root-only Pi create is not a plugin registration. The import
        // registers the installed session after the runner adopts it.
        return Ok(());
    }
    let session = address["session"]
        .as_str()
        .ok_or_else(|| CreateHeadError::frozen_fields("missing head session"))?;
    let runners = relay.runner_harnesses().await.map_err(|error| {
        tracing::debug!(
            code = error.code,
            "could not read the runner catalog for head registration"
        );
        RegistryOpError::new(
            "agent_claim_unavailable",
            "The list of runners couldn't be read, so the agent wasn't registered.",
        )
        .with_detail(json!({"cause":"catalog_unavailable"}))
    })?;
    let mut matching = runners
        .iter()
        .filter(|(_, harnesses)| harnesses.contains(harness))
        .map(|(runner, _)| runner);
    let runner = matching.next().filter(|_| matching.next().is_none());
    let root = local["registration_project_root"]
        .as_str()
        .or_else(|| address["project_root"].as_str());
    let service = RelaySessionService(relay);
    let registration = if let Some(runner) = runner {
        let root = root.ok_or_else(|| {
            RegistryOpError::new(
                "agent_claim_unavailable",
                "head registration has no transport project root",
            )
        })?;
        // Creation has no hosted tool plan yet, so network reach is unknown.
        let network_advertised =
            crate::entorhinal_sessions::SessionService::network_advertised(&service).await;
        let mut registration =
            crate::entorhinal_sessions::Registration::head(id, harness, root, session)
                .with_network(
                    crate::entorhinal_sessions::Network::Unknown,
                    network_advertised,
                );
        registration.runner = Some(runner.clone());
        Some(registration)
    } else {
        None
    };
    // Without a unique runner, start/adopt will register the hosted binding.
    // Ownership must still be checked before binding the local residence.
    let register_or_check = || async {
        match &registration {
            Some(registration) => {
                crate::entorhinal_sessions::register_head_and_record(store, &service, registration)
                    .await
            }
            None => crate::entorhinal_sessions::check_claim(&service, id).await,
        }
    };
    // The identity authority may commit a new head before Entorhinal has read
    // its ownership claim. Retry only that unread-claim refusal, not a verified
    // ownership conflict or an unavailable service.
    let unread_claim = |error: &ErrorBody| {
        error.code == "agent_claim_unavailable"
            && error
                .detail
                .as_ref()
                .and_then(|detail| detail["cause"].as_str())
                == Some("claim_unknown")
    };
    let mut result = register_or_check().await;
    while result.as_ref().is_err_and(|error| unread_claim(error)) {
        let Some(claim_deadline) = claim_deadline else {
            break;
        };
        let now = tokio::time::Instant::now();
        if now >= claim_deadline {
            break;
        }
        tokio::time::sleep_until(
            (now + Duration::from_millis(CREATE_CLAIM_RETRY_MS)).min(claim_deadline),
        )
        .await;
        if tokio::time::Instant::now() >= claim_deadline {
            break;
        }
        match tokio::time::timeout_at(claim_deadline, register_or_check()).await {
            Ok(next) => result = next,
            // A slow retry must not replace the unread-claim refusal with the
            // enclosing relay's generic continuation-timeout error.
            Err(_) => break,
        }
    }
    result.map_err(|mut error| {
        if unread_claim(&error) {
            error
                .message
                .push_str("; the ownership claim is not visible yet; retry agent.create");
        }
        let code = match error.code.as_str() {
            "agent_held_elsewhere" => CreateRefusalCode::AgentHeldElsewhere,
            "agent_archived" => CreateRefusalCode::AgentArchived,
            "project_root_too_broad" => CreateRefusalCode::ProjectRootTooBroad,
            _ => {
                let mut refusal = RegistryOpError::new("agent_claim_unavailable", error.message);
                refusal.detail = error.detail;
                return CreateHeadError::Retryable(refusal);
            }
        };
        CreateHeadError::refusal(code, error.message, error.detail)
    })
}
fn snapshot_digest(store: &AlfonsoCoreStore, row: &AgentRow) -> Result<Value, RegistryOpError> {
    let mut digest = ops::encode_agent_digest_for_store(store, row)?;
    digest["agent_generation"] = json!(row.generation);
    Ok(digest)
}
fn join_digest(store: &AlfonsoCoreStore, mut reply: Value) -> Result<Value, RegistryOpError> {
    if let Some(digest) = reply.get_mut("agent") {
        let id = digest["agent_id"]
            .as_str()
            .ok_or_else(|| storage("digest has no id"))?;
        let local = match store.resolve_agent(id).map_err(ops::registry_error)? {
            ResolveAgent::Live(row) => ops::encode_agent_digest_for_store(store, &row)?,
            _ => json!({"reachability":{"state":"unknown"}}),
        };
        for k in ["residence", "persona_ref", "reachability"] {
            if let Some(v) = local.get(k) {
                digest[k] = v.clone();
            }
        }
    }
    Ok(reply)
}

#[cfg(test)]
mod tests {
    mod recovery_tests;
    mod role_shape_reader_tests;

    use super::*;
    use prefrontal_core_store::agent_registry::AgentRole;
    use prefrontal_core_store::{dev_descriptor, open_cut_migrated_for_tests};
    use prefrontal_test_support::ScratchDir;
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    struct Script {
        calls: Mutex<Vec<(String, Value)>>,
        replies: Mutex<VecDeque<Result<Value, RelayFailure>>>,
        runner_harnesses: crate::agent_details::RunnerHarnesses,
        runner_catalog_error: Mutex<Option<ManagerOpError>>,
    }
    impl Script {
        fn new(replies: Vec<Result<Value, RelayFailure>>) -> Self {
            Self {
                calls: Mutex::new(vec![]),
                replies: Mutex::new(replies.into()),
                runner_harnesses: crate::agent_details::runner_harnesses_from_catalog(&[json!({
                    "module_id":"thalamus-harness",
                    "role_declarations":{"routing/v1":{"runner":{"harnesses":["opencode","pi"]}}}
                })]),
                runner_catalog_error: Mutex::new(None),
            }
        }
    }
    #[async_trait::async_trait]
    impl IdentityRelay for Script {
        async fn runner_harnesses(
            &self,
        ) -> Result<crate::agent_details::RunnerHarnesses, ManagerOpError> {
            match self.runner_catalog_error.lock().unwrap().take() {
                Some(error) => Err(error),
                None => Ok(self.runner_harnesses.clone()),
            }
        }

        async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
            self.calls.lock().unwrap().push((op.into(), body));
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Err(RelayFailure::NotSent("held route".into())))
        }
    }
    #[test]
    fn responder_verification_requires_fixed_entorhinal_management_target() {
        assert!(entorhinal_responder_verified(
            &RouteTarget::ManagementSurface {
                module_id: "entorhinal".into(),
            }
        ));
        assert!(!entorhinal_responder_verified(
            &RouteTarget::ManagementSurface {
                module_id: "entorhinal-lookalike".into(),
            }
        ));
    }

    const OPERATOR_AGENT: &str = "agent_operator";

    fn snapshot(primary: bool) -> IdentitySnapshot {
        let f: Value = serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/agent-identity/wire.json"
        ))
        .unwrap();
        let mut snapshot: IdentitySnapshot = serde_json::from_value(f["snapshot"].clone()).unwrap();
        if primary {
            // A full replacement keeps the operator's local residence only if
            // the upstream snapshot still includes its agent identity.
            let mut operator = snapshot.agents[0].clone();
            operator.agent_id = OPERATOR_AGENT.into();
            operator.name = OPERATOR_AGENT.into();
            operator.project_id = Some(OPERATOR_AGENT.into());
            operator.agent_generation = 1;
            snapshot.agents.push(operator);
        }
        snapshot
    }
    fn store(active: bool) -> (ScratchDir, Arc<AlfonsoCoreStore>) {
        store_with(active, true)
    }
    /// `primary: false` leaves the store without a current Head session, as on
    /// a fresh install where no Head has registered its residence yet.
    fn store_with(active: bool, primary: bool) -> (ScratchDir, Arc<AlfonsoCoreStore>) {
        let dir = ScratchDir::new("identity-relay");
        // The production open: the store still waits for its first identity
        // import, as every new store does.
        let s = Arc::new(
            open_cut_migrated_for_tests(&dev_descriptor(
                "identity-relay",
                dir.path().join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        s.with_agent_identity_read(|c,_|c.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('machine','local','local')",[]).map(|_|())).unwrap();
        // These stores ran a local agent registry (schema version 22) before
        // the identity import, so an import source must carry that registry.
        s.with_agent_identity_read(|c, _| {
            c.execute(
                "UPDATE agent_identity_cutover
                    SET pre_migration_registry_version=22, zero_import_eligible=0
                  WHERE singleton=1",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
        if primary {
            s.seed_board_boot_agent_for_tests(OPERATOR_AGENT, "operator", AgentRole::Head)
                .unwrap();
        }
        if active {
            let e = s.begin_agent_identity_sync("test").unwrap();
            s.replace_agent_identity_snapshot(&snapshot(primary), e, 2)
                .unwrap();
            s.activate_agent_identity_replica(3).unwrap();
        }
        (dir, s)
    }
    /// Send each operation as a caller that may make it: the four that only the
    /// person's apps may make as an app, the rest as an in-process session.
    async fn dispatch(
        store: &AlfonsoCoreStore,
        relay: &dyn IdentityRelay,
        op: &str,
        params: Value,
    ) -> Result<Value, RegistryOpError> {
        let caller = match op {
            ops::OP_RENAME | ops::OP_DISPOSE | ops::OP_MERGE | ops::OP_IMPORT => {
                ops::RegistryCaller::Operator
            }
            _ => ops::RegistryCaller::LocalResidence,
        };
        dispatch_completing_create_as(store, relay, op, params, &Ok, None, &caller).await
    }

    fn admitted(mut p: Value) -> Value {
        p["callerHarness"] = json!("opencode");
        p["callerSession"] = json!("operator");
        p
    }
    fn upstream_digest(name: &str) -> Value {
        json!({"agent":{"agent_id":"agent_00000001","name":name,"name_version":1,"tag":"upstream tag","role":"head","project_id":"project-a","workspace_id":"ws-a","labels":[],"created_at":100,"agent_generation":4},"incarnation":"0123456789abcdef","generation":7})
    }
    /// The identity registry (Entorhinal) replies to a create for a head that
    /// has a project and no workspace with `"workspace_id": null`. That create
    /// already happened upstream, so treating the null as a malformed reply
    /// would report a finished write as relay_outcome_unknown.
    #[test]
    fn relay_digest_accepts_null_project_and_workspace_and_refuses_other_types() {
        let mut reply = upstream_digest("Ada");
        reply["agent"]["workspace_id"] = Value::Null;
        assert!(validate_reply(ops::OP_CREATE, &reply, false).is_ok());
        reply["agent"]["project_id"] = Value::Null;
        assert!(validate_reply(ops::OP_CREATE, &reply, false).is_ok());
        reply["agent"]["workspace_id"] = json!(7);
        assert!(validate_reply(ops::OP_CREATE, &reply, false).is_err());
    }
    fn create(key: &str) -> Value {
        admitted(
            json!({"name":"Ada","tag":"tag","role":"head","project_id":"project-a","persona_ref":"persona/default","request_key":key,"residence":{"machine_id":"machine","harness":"opencode","address_json":{"version":1,"server":"server","session":"head-session"}}}),
        )
    }
    const REGISTRATION_ROOT: &str = prefrontal_test_support::test_absolute_path!("/tmp/project/");

    fn head_registration_replies() -> Vec<Result<Value, RelayFailure>> {
        vec![
            Ok(json!({"known":true,"status":"unclaimed","epoch":0,"holder":null,"stale":false})),
            Ok(
                json!({"agent_id":"agent_00000001","ref_kind":"opencode-session","ref":"head-session","harness":"opencode","session_id":"head-session","project_root":REGISTRATION_ROOT}),
            ),
        ]
    }
    fn import_source(dir: &ScratchDir, filename: &str, agents: i64) -> (String, String) {
        let path = dir.path().join(filename);
        let c = rusqlite::Connection::open(&path).unwrap();
        c.execute_batch("CREATE TABLE agent(updated_at_ms INTEGER); CREATE TABLE agent_name_claim(claim_id INTEGER);").unwrap();
        for _ in 0..agents {
            c.execute("INSERT INTO agent VALUES(42)", []).unwrap();
        }
        c.close().unwrap();
        let digest = format!("sha256:{:x}", Sha256::digest(std::fs::read(&path).unwrap()));
        (path.to_string_lossy().into(), digest)
    }
    fn import_params(path: &str, digest: &str, key: &str) -> Value {
        admitted(json!({"snapshot_path":path,"expected_digest":digest,"request_key":key}))
    }

    /// Caller authority is checked before sending a write to Entorhinal.
    #[tokio::test]
    async fn every_identity_relay_keeps_its_pre_cut_admission_closed_and_identity_allowlisted() {
        let (_dir, s) = store(true);
        let cases = [
            (ops::OP_CREATE, create("create")),
            (
                ops::OP_RENAME,
                admitted(
                    json!({"agent_id":"agent_00000001","name":"rename","request_key":"rename"}),
                ),
            ),
            (
                ops::OP_UPDATE_TAG,
                admitted(json!({"agent_id":"agent_00000001","tag":"tag","request_key":"tag"})),
            ),
            (
                ops::OP_SET_LABELS,
                admitted(
                    json!({"agent_id":"agent_00000001","labels":["a"],"request_key":"labels"}),
                ),
            ),
            (
                ops::OP_SET_AVATAR,
                admitted(
                    json!({"agentId":"agent_00000001","genome":"not-domain-validated-locally","type":"creature.classic","request_key":"avatar"}),
                ),
            ),
            (
                ops::OP_SET_GITHUB_IDENTITY,
                admitted(
                    json!({"agent_id":"agent_00000001","github_identity":null,"request_key":"github"}),
                ),
            ),
            (
                ops::OP_DISPOSE,
                admitted(json!({"agent_id":"agent_00000001","request_key":"dispose"})),
            ),
            (
                ops::OP_MERGE,
                admitted(
                    json!({"agent_id":"agent_00000001","into_agent_id":"agent_00000002","request_key":"merge"}),
                ),
            ),
        ];
        for (op, p) in cases {
            let link = Script::new(vec![Err(RelayFailure::Refused(ErrorBody::new(
                "invalid_name",
                "upstream validates first",
            )))]);
            let person_only = matches!(op, ops::OP_RENAME | ops::OP_DISPOSE | ops::OP_MERGE);
            let code = if person_only {
                "unauthorized"
            } else {
                "identity_conflict"
            };
            let caller = ops::RegistryCaller::Operator;
            let in_process = ops::RegistryCaller::LocalResidence;
            let fonso = ops::RegistryCaller::ScopedAgent("agent_00000002".into());
            let mut refused = vec![
                (&in_process, None),
                (&in_process, Some("unregistered-session")),
                (&in_process, Some("foreign-session")),
                (&fonso, Some("foreign-session")),
            ];
            if person_only {
                // The session `operator` has a primary board, which is not enough.
                refused.extend([(&in_process, Some("operator")), (&fonso, Some("operator"))]);
            }
            for (caller, session) in refused {
                let mut denied = p.clone();
                denied["callerSession"] = json!(session);
                let error = dispatch_completing_create_as(&s, &link, op, denied, &Ok, None, caller)
                    .await
                    .unwrap_err();
                assert_eq!(error.code, code, "{op} {caller:?} {session:?}");
                assert!(
                    !error.message.contains("machine rebinding"),
                    "{op}: {}",
                    error.message
                );
            }
            assert!(link.calls.lock().unwrap().is_empty());
            let mut invalid = p.clone();
            invalid["unknown"] = json!(true);
            assert_eq!(
                dispatch_completing_create_as(&s, &link, op, invalid, &Ok, None, &caller)
                    .await
                    .unwrap_err()
                    .code,
                "invalid_request"
            );
            let error = dispatch_completing_create_as(&s, &link, op, p.clone(), &Ok, None, &caller)
                .await
                .unwrap_err();
            assert_eq!(error.upstream_code.as_deref(), Some("invalid_name"));
            let calls = link.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            let (_, body) = &calls[0];
            for forbidden in [
                "callerHarness",
                "callerSession",
                "residence",
                "persona_ref",
                "expected_digest",
            ] {
                assert!(body.get(forbidden).is_none(), "{op} leaked {forbidden}");
            }
            assert_eq!(body["request_key"], p["request_key"]);
        }
    }

    fn own_session_create(key: &str) -> Value {
        let mut p = create(key);
        p["callerSession"] = json!("head-session");
        p
    }

    /// The first Head must be able to register itself even when no current
    /// Head can authorize another session. The reply binds the named residence.
    #[tokio::test]
    async fn own_session_head_create_relays_on_a_store_with_no_current_head() {
        let (_dir, s) = store_with(true, false);
        assert!(ops::require_primary_operator(&s, Some("operator")).is_err());
        assert!(ops::require_primary_operator(&s, Some("head-session")).is_err());
        let mut replies = vec![Ok(upstream_digest("Ada"))];
        replies.extend(head_registration_replies());
        let link = Script::new(replies);
        let reply = dispatch_completing_create(
            &s,
            &link,
            ops::OP_CREATE,
            own_session_create("first-head"),
            &|params| Ok(params),
            Some(REGISTRATION_ROOT),
        )
        .await
        .unwrap();
        assert_eq!(reply["agent"]["agent_id"], "agent_00000001");
        assert_eq!(
            reply["agent"]["residence"]["address_json"]["session"],
            "head-session"
        );
        let calls = link.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0].0, ops::OP_CREATE);
        assert_eq!(calls[1].0, crate::entorhinal_sessions::WHERE);
        assert_eq!(calls[2].0, crate::entorhinal_sessions::REGISTER);
        assert!(calls[0].1.get("callerSession").is_none());
        assert_eq!(
            s.find_live_agent_id_by_residence_session("opencode", "head-session")
                .unwrap()
                .as_deref(),
            Some("agent_00000001")
        );
    }

    #[tokio::test]
    async fn opencode_create_registers_with_catalog_runner_before_local_binding() {
        let (_dir, s) = store_with(true, false);
        let params = own_session_create("registered-head");
        let registration = json!({"agent_id":"agent_00000001","ref_kind":"opencode-session","ref":"head-session","harness":"opencode","session_id":"head-session","project_root":REGISTRATION_ROOT,"runner":"thalamus-harness"});
        let link = Script::new(vec![
            Ok(upstream_digest("Ada")),
            Ok(json!({"known":true,"status":"unclaimed","epoch":0,"holder":null,"stale":false})),
            Ok(registration.clone()),
        ]);
        dispatch_completing_create(
            &s,
            &link,
            ops::OP_CREATE,
            params,
            &|p| Ok(p),
            Some(REGISTRATION_ROOT),
        )
        .await
        .unwrap();
        let calls = link.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(
            calls[1],
            ("agent.where".into(), json!({"agent_id":"agent_00000001"}))
        );
        assert_eq!(calls[2], ("agent.register_session".into(), registration));
        assert!(s
            .session_scope_for_agent("agent_00000001")
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn subc_runner_harnesses_returns_a_catalog_read_error() {
        let scratch = ScratchDir::new("identity-relay-catalog");
        let link = SubcIdentityRelay {
            connection_file: scratch.join("missing-subc.json"),
            project_root: scratch.path().to_owned(),
            catalog_consumer: Default::default(),
        };
        assert!(link.runner_harnesses().await.is_err());
    }

    #[tokio::test]
    async fn head_create_retries_registration_after_a_failed_catalog_read() {
        for runner_present in [true, false] {
            let (_dir, s) = store_with(true, false);
            let registration = json!({"agent_id":"agent_00000001","ref_kind":"opencode-session","ref":"head-session","harness":"opencode","session_id":"head-session","project_root":REGISTRATION_ROOT,"runner":"thalamus-harness"});
            let mut link = Script::new(vec![
                Ok(upstream_digest("Ada")),
                Ok(
                    json!({"known":true,"status":"unclaimed","epoch":0,"holder":null,"stale":false}),
                ),
                Ok(registration.clone()),
            ]);
            assert!(link.runner_harnesses().await.unwrap()["thalamus-harness"].contains("opencode"));
            *link.runner_catalog_error.lock().unwrap() =
                Some(ManagerOpError::executor("read failed"));

            let failure = dispatch_completing_create(
                &s,
                &link,
                ops::OP_CREATE,
                own_session_create("head-catalog-retry"),
                &|p| Ok(p),
                Some(REGISTRATION_ROOT),
            )
            .await
            .unwrap_err();
            assert_eq!(failure.code, "agent_claim_unavailable");
            assert_eq!(failure.detail.unwrap()["cause"], "catalog_unavailable");
            assert!(s
                .find_live_agent_id_by_residence_session("opencode", "head-session")
                .unwrap()
                .is_none());
            assert_eq!(link.calls.lock().unwrap().len(), 1);

            if !runner_present {
                link.runner_harnesses.clear();
            }
            assert_eq!(recover_local_creates(&s, &link).await.unwrap(), 1);
            let calls = link.calls.lock().unwrap();
            assert_eq!(calls.len(), if runner_present { 3 } else { 2 });
            assert_eq!(calls[0].0, ops::OP_CREATE);
            assert_eq!(calls[1].0, crate::entorhinal_sessions::WHERE);
            if runner_present {
                assert_eq!(
                    calls[2],
                    (crate::entorhinal_sessions::REGISTER.into(), registration)
                );
            }
            assert_eq!(
                s.find_live_agent_id_by_residence_session("opencode", "head-session")
                    .unwrap()
                    .as_deref(),
                Some("agent_00000001")
            );
        }
    }

    #[tokio::test]
    async fn head_create_without_a_unique_runner_checks_claim_without_registering() {
        for runners in [vec![], vec!["runner-a", "runner-b"]] {
            let (_dir, s) = store_with(true, false);
            let mut link = Script::new(vec![
                Ok(upstream_digest("Ada")),
                Ok(
                    json!({"known":true,"status":"unclaimed","epoch":0,"holder":null,"stale":false}),
                ),
            ]);
            let catalog = runners
                .iter()
                .map(|runner| {
                    json!({
                        "module_id":runner,
                        "role_declarations":{"routing/v1":{"runner":{"harnesses":["opencode"]}}}
                    })
                })
                .collect::<Vec<_>>();
            link.runner_harnesses = crate::agent_details::runner_harnesses_from_catalog(&catalog);
            dispatch_completing_create(
                &s,
                &link,
                ops::OP_CREATE,
                own_session_create("head-without-unique-runner"),
                &|p| Ok(p),
                None,
            )
            .await
            .unwrap();
            assert_eq!(
                link.calls
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|call| call.0.clone())
                    .collect::<Vec<_>>(),
                ["agent.create", "agent.where"],
                "runner declarations: {runners:?}",
            );
            assert!(s
                .session_scope_for_agent("agent_00000001")
                .unwrap()
                .is_some());
        }
    }

    #[tokio::test]
    async fn head_create_without_a_runner_still_refuses_ownership_before_binding_and_recovery() {
        let (_dir, s) = store_with(true, false);
        let elsewhere = json!({"known":true,"status":"held_elsewhere","epoch":2,"holder":"other","stale":false});
        let mut link = Script::new(vec![
            Ok(upstream_digest("Ada")),
            Ok(elsewhere.clone()),
            Ok(elsewhere),
        ]);
        link.runner_harnesses.clear();
        assert_eq!(
            dispatch_completing_create(
                &s,
                &link,
                ops::OP_CREATE,
                own_session_create("unhosted-refused-head"),
                &|p| Ok(p),
                None,
            )
            .await
            .unwrap_err()
            .code,
            "agent_held_elsewhere",
        );
        assert_eq!(
            recover_local_creates(&s, &link).await.unwrap_err().code,
            "agent_held_elsewhere"
        );
        assert!(s
            .session_scope_for_agent("agent_00000001")
            .unwrap()
            .is_none());
        assert!(s
            .find_live_agent_id_by_residence_session("opencode", "head-session")
            .unwrap()
            .is_none());
        assert_eq!(
            link.calls
                .lock()
                .unwrap()
                .iter()
                .map(|call| call.0.clone())
                .collect::<Vec<_>>(),
            ["agent.create", "agent.where", "agent.where"],
        );
    }

    #[tokio::test(start_paused = true)]
    async fn opencode_create_retries_an_unread_claim_before_binding() {
        let (_dir, s) = store_with(true, false);
        let mut replies = vec![
            Ok(upstream_digest("Ada")),
            Ok(json!({"known":false,"status":"unclaimed","epoch":0,"holder":null,"stale":false})),
        ];
        replies.extend(head_registration_replies());
        let link = Script::new(replies);
        let started = tokio::time::Instant::now();
        let reply = dispatch_completing_create(
            &s,
            &link,
            ops::OP_CREATE,
            own_session_create("unread-then-known-head"),
            &|p| Ok(p),
            Some(REGISTRATION_ROOT),
        )
        .await
        .unwrap();
        assert_eq!(started.elapsed(), Duration::from_secs(2));
        assert_eq!(reply["agent"]["agent_id"], "agent_00000001");
        assert_eq!(
            link.calls
                .lock()
                .unwrap()
                .iter()
                .map(|call| call.0.as_str())
                .collect::<Vec<_>>(),
            [
                "agent.create",
                "agent.where",
                "agent.where",
                "agent.register_session"
            ]
        );
        assert!(s
            .session_scope_for_agent("agent_00000001")
            .unwrap()
            .is_some());
        assert_eq!(
            s.find_live_agent_id_by_residence_session("opencode", "head-session")
                .unwrap()
                .as_deref(),
            Some("agent_00000001")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn opencode_create_unread_claim_deadline_preserves_named_refusal() {
        let (_dir, s) = store_with(true, false);
        let mut replies = vec![Ok(upstream_digest("Ada"))];
        replies.extend((0..4).map(|_| {
            Ok(json!({"known":false,"status":"unclaimed","epoch":0,"holder":null,"stale":false}))
        }));
        let link = Script::new(replies);
        let started = tokio::time::Instant::now();
        let error = dispatch_completing_create(
            &s,
            &link,
            ops::OP_CREATE,
            own_session_create("unread-head-deadline"),
            &|p| Ok(p),
            Some(REGISTRATION_ROOT),
        )
        .await
        .unwrap_err();
        assert_eq!(started.elapsed(), Duration::from_secs(7));
        assert_eq!(error.code, "agent_claim_unavailable");
        assert_eq!(
            error.detail,
            Some(
                json!({"agent_id":"agent_00000001","cause":"claim_unknown","upstream_detail":null})
            )
        );
        assert!(error.message.contains("claim"), "{}", error.message);
        assert!(
            error.message.contains("not visible yet"),
            "{}",
            error.message
        );
        assert!(error.message.contains("retry"), "{}", error.message);
        let calls = link.calls.lock().unwrap();
        assert_eq!(calls.len(), 5);
        assert_eq!(calls[0].0, "agent.create");
        assert!(calls[1..].iter().all(|call| call.0 == "agent.where"));
        assert!(s
            .session_scope_for_agent("agent_00000001")
            .unwrap()
            .is_none());
        assert!(s
            .find_live_agent_id_by_residence_session("opencode", "head-session")
            .unwrap()
            .is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn opencode_create_claim_retries_share_the_request_budget() {
        struct SlowClaimRelay(Script);
        #[async_trait::async_trait]
        impl IdentityRelay for SlowClaimRelay {
            async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
                if op == ops::OP_CREATE {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
                let result = self.0.call(op, body).await;
                let retry = op == "agent.where" && self.0.calls.lock().unwrap().len() == 3;
                if retry {
                    tokio::time::sleep(Duration::from_secs(4)).await;
                }
                result
            }
        }
        let (_dir, s) = store_with(true, false);
        let unknown =
            json!({"known":false,"status":"unclaimed","epoch":0,"holder":null,"stale":false});
        let link = SlowClaimRelay(Script::new(vec![
            Ok(upstream_digest("Ada")),
            Ok(unknown.clone()),
            Ok(unknown),
        ]));
        let started = tokio::time::Instant::now();
        let error = dispatch_completing_create(
            &s,
            &link,
            ops::OP_CREATE,
            own_session_create("slow-unread-head"),
            &|p| Ok(p),
            Some(REGISTRATION_ROOT),
        )
        .await
        .unwrap_err();
        assert_eq!(started.elapsed(), Duration::from_secs(7));
        assert_eq!(error.code, "agent_claim_unavailable");
        assert_eq!(error.detail.unwrap()["cause"], "claim_unknown");
        assert!(error.message.contains("not visible yet"));
        assert!(error.message.contains("retry"));
        assert_eq!(link.0.calls.lock().unwrap().len(), 3);
        assert!(s
            .session_scope_for_agent("agent_00000001")
            .unwrap()
            .is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn opencode_create_does_not_retry_other_claim_refusals() {
        let (_dir, s) = store_with(true, false);
        let link = Script::new(vec![
            Ok(upstream_digest("Ada")),
            Err(RelayFailure::Refused(ErrorBody::new(
                "unknown_agent",
                "agent not found",
            ))),
        ]);
        let started = tokio::time::Instant::now();
        let error = dispatch_completing_create(
            &s,
            &link,
            ops::OP_CREATE,
            own_session_create("other-claim-refusal"),
            &|p| Ok(p),
            Some(REGISTRATION_ROOT),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "agent_claim_unavailable");
        assert_eq!(error.detail.unwrap()["cause"], "unknown_agent");
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(
            link.calls
                .lock()
                .unwrap()
                .iter()
                .map(|call| call.0.as_str())
                .collect::<Vec<_>>(),
            ["agent.create", "agent.where"]
        );
        assert!(s
            .session_scope_for_agent("agent_00000001")
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn opencode_create_and_recovery_refuse_ownership_before_binding() {
        let (_dir, s) = store_with(true, false);
        let params = own_session_create("refused-head");
        let elsewhere = json!({"known":true,"status":"held_elsewhere","epoch":2,"holder":"other","stale":false});
        let link = Script::new(vec![
            Ok(upstream_digest("Ada")),
            Ok(elsewhere.clone()),
            Ok(elsewhere),
        ]);
        assert_eq!(
            dispatch_completing_create(
                &s,
                &link,
                ops::OP_CREATE,
                params,
                &|p| Ok(p),
                Some(REGISTRATION_ROOT)
            )
            .await
            .unwrap_err()
            .code,
            "agent_held_elsewhere"
        );
        assert_eq!(
            recover_local_creates(&s, &link).await.unwrap_err().code,
            "agent_held_elsewhere"
        );
        assert!(s
            .session_scope_for_agent("agent_00000001")
            .unwrap()
            .is_none());
        assert!(s
            .find_live_agent_id_by_residence_session("opencode", "head-session")
            .unwrap()
            .is_none());
        assert_eq!(
            link.calls
                .lock()
                .unwrap()
                .iter()
                .map(|call| call.0.as_str())
                .collect::<Vec<_>>(),
            ["agent.create", "agent.where", "agent.where"]
        );
    }

    /// A create whose residence names a session other than the caller's is
    /// refused `identity_conflict`, as before the cut, with no primary board
    /// to fall back on. Nothing is sent and no intent is recorded.
    #[tokio::test]
    async fn foreign_session_create_is_refused_identity_conflict_and_sends_nothing() {
        let (_dir, s) = store_with(true, false);
        let link = Script::new(vec![]);
        let mut p = create("foreign-create");
        p["callerSession"] = json!("ses_probe");
        let error = dispatch(&s, &link, ops::OP_CREATE, p).await.unwrap_err();
        assert_eq!(error.code, "identity_conflict");
        assert!(link.calls.lock().unwrap().is_empty());
        assert!(s
            .agent_identity_relay_intent("foreign-create")
            .unwrap()
            .is_none());
    }

    fn bind_managed_head_session(s: &AlfonsoCoreStore) {
        let residence = prefrontal_core_store::agent_registry::AgentResidence {
            machine_id: "machine".into(),
            harness: prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode,
            address_json: json!({"version":1,"server":"server","session":"head-session"})
                .to_string(),
            epoch: 1,
            state: prefrontal_core_store::agent_registry::ResidenceState::Live,
        };
        assert!(s
            .bind_agent_first_residence("agent_00000001", &residence, None, 4)
            .unwrap());
        s.with_board_write_for_test(|conn| conn.execute(
            "INSERT INTO manager_task(background_task_id,session_id,status_snapshot,time_created,time_updated)
             VALUES ('bg_identity_relay', 'head-session', 'running', 1, 1)", [],
        )).unwrap();
    }

    /// A managed Head may change its own labels, avatar and GitHub
    /// identity, but not another agent's, and it
    /// may not make a primary-only write such as a rename.
    #[tokio::test]
    async fn a_managed_head_may_change_its_own_self_service_fields_only() {
        let (_dir, s) = store_with(true, false);
        bind_managed_head_session(&s);
        let own = |mut p: Value| {
            p["callerHarness"] = json!("opencode");
            p["callerSession"] = json!("head-session");
            p
        };
        let cases = [
            (
                ops::OP_SET_LABELS,
                own(json!({"agent_id":"agent_00000001","labels":["a"],"request_key":"labels"})),
                "agent_id",
            ),
            (
                ops::OP_SET_AVATAR,
                own(
                    json!({"agentId":"agent_00000001","genome":"g","type":"creature.classic","request_key":"avatar"}),
                ),
                "agentId",
            ),
            (
                ops::OP_SET_GITHUB_IDENTITY,
                own(
                    json!({"agent_id":"agent_00000001","github_identity":null,"request_key":"github"}),
                ),
                "agent_id",
            ),
        ];
        for (op, p, target) in cases {
            let link = Script::new(vec![Err(RelayFailure::Refused(ErrorBody::new(
                "invalid_name",
                "upstream validates first",
            )))]);
            let mut other = p.clone();
            other[target] = json!("agent_00000009");
            other["request_key"] = json!(format!("{op}-other"));
            let error = dispatch(&s, &link, op, other).await.unwrap_err();
            assert_eq!(error.code, "identity_conflict", "{op}");
            assert!(link.calls.lock().unwrap().is_empty(), "{op}");
            let error = dispatch(&s, &link, op, p).await.unwrap_err();
            assert_eq!(error.upstream_code.as_deref(), Some("invalid_name"), "{op}");
            assert_eq!(link.calls.lock().unwrap().len(), 1, "{op}");
        }
        // A Fonso may not even rename itself.
        let link = Script::new(vec![]);
        let error = dispatch_completing_create_as(
            &s,
            &link,
            ops::OP_RENAME,
            own(json!({"agent_id":"agent_00000001","name":"Renamed","request_key":"rename"})),
            &Ok,
            None,
            &ops::RegistryCaller::ScopedAgent("agent_00000001".into()),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "unauthorized");
        assert_eq!(
            error.message,
            "agent.rename is served only to the user's own devices"
        );
        assert!(link.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn machine_rebind_requires_a_current_head_residence() {
        let (_dir, s) = store_with(true, false);
        let error = ops::require_primary_operator(&s, Some("head-session")).unwrap_err();
        assert_eq!(error.code, "unauthorized");
        assert_eq!(
            error.message,
            "machine rebinding requires primary-session evidence"
        );
        let mut replies = vec![Ok(upstream_digest("Ada"))];
        replies.extend(head_registration_replies());
        let link = Script::new(replies);
        dispatch_completing_create(
            &s,
            &link,
            ops::OP_CREATE,
            own_session_create("self-head"),
            &|params| Ok(params),
            Some(REGISTRATION_ROOT),
        )
        .await
        .unwrap();
        ops::require_primary_operator(&s, Some("head-session")).unwrap();
        s.seed_board_boot_agent_for_tests(OPERATOR_AGENT, "operator", AgentRole::Head)
            .unwrap();
        ops::require_primary_operator(&s, Some("operator")).unwrap();
    }

    #[tokio::test]
    async fn server_key_unknown_outcome_resumes_the_frozen_body_and_rejects_cross_op_reuse() {
        let (_dir, s) = store(true);
        let link = Script::new(vec![
            Err(RelayFailure::OutcomeUnknown("lost reply".into())),
            Ok(upstream_digest("Original")),
        ]);
        let p = admitted(json!({"agent_id":"agent_00000001","name":"Original"}));
        let e = dispatch(&s, &link, ops::OP_RENAME, p).await.unwrap_err();
        assert_eq!(e.code, "relay_outcome_unknown");
        let d = e.detail.unwrap();
        assert_eq!(d["key_origin"], "server");
        let key = d["request_key"].as_str().unwrap();
        let retry =
            admitted(json!({"agent_id":"agent_00000001","name":"Different","request_key":key}));
        let result = dispatch(&s, &link, ops::OP_RENAME, retry).await.unwrap();
        assert_eq!(result["agent"]["name"], "Original");
        assert_eq!(result["agent"]["agent_generation"], 4);
        let calls = link.calls.lock().unwrap();
        assert_eq!(calls[0].1, calls[1].1);
        drop(calls);
        assert_eq!(
            dispatch_completing_create_as(
                &s,
                &link,
                ops::OP_UPDATE_TAG,
                admitted(json!({"agent_id":"agent_00000001","tag":"new","request_key":key})),
                &Ok,
                None,
                &ops::RegistryCaller::Operator,
            )
            .await
            .unwrap_err()
            .code,
            "request_key_reused_across_ops"
        );
        let status = crate::agent_identity_consumer::status(&s, now()).unwrap();
        assert_eq!(status["continuations"], json!([]));
    }

    #[tokio::test(start_paused = true)]
    async fn relay_not_sent_and_four_second_unknown_timeout_remain_distinct() {
        let (_dir, s) = store(true);
        let link = Script::new(vec![Err(RelayFailure::NotSent("not written".into()))]);
        let params =
            admitted(json!({"agent_id":"agent_00000001","name":"Ada","request_key":"not-sent"}));
        let e = dispatch(&s, &link, ops::OP_RENAME, params)
            .await
            .unwrap_err();
        assert_eq!(e.code, "relay_not_sent");
        assert_eq!(e.detail.unwrap()["key_origin"], "caller");
        struct Never;
        #[async_trait::async_trait]
        impl IdentityRelay for Never {
            async fn call(&self, _: &str, _: Value) -> Result<Value, RelayFailure> {
                std::future::pending().await
            }
        }
        let start = tokio::time::Instant::now();
        let e = dispatch(
            &s,
            &Never,
            ops::OP_RENAME,
            admitted(json!({"agent_id":"agent_00000001","name":"Ada","request_key":"timeout"})),
        )
        .await
        .unwrap_err();
        assert_eq!(e.code, "relay_outcome_unknown");
        assert_eq!(start.elapsed(), Duration::from_millis(RELAY_TIMEOUT_MS));
        assert_eq!(
            s.agent_identity_relay_intent("timeout")
                .unwrap()
                .unwrap()
                .outcome_kind
                .as_deref(),
            Some("unknown")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn create_bind_wait_is_five_seconds_and_retry_registers_one_scope_without_resend() {
        let (_dir, s) = store(false);
        let mut replies = vec![Ok(upstream_digest("Ada"))];
        for _ in 0..3 {
            replies.extend(head_registration_replies());
        }
        let link = Script::new(replies);
        let start = tokio::time::Instant::now();
        let e = dispatch_completing_create(
            &s,
            &link,
            ops::OP_CREATE,
            own_session_create("create-pending"),
            &|params| Ok(params),
            Some(REGISTRATION_ROOT),
        )
        .await
        .unwrap_err();
        assert_eq!(e.code, "relay_committed_local_pending");
        assert!(start.elapsed() >= Duration::from_millis(RELAY_LOCAL_WAIT_MS));
        assert!(start.elapsed() < Duration::from_millis(RELAY_LOCAL_WAIT_MS + 100));
        assert_eq!(
            e.detail.unwrap(),
            json!({"op":"agent.create","request_key":"create-pending","agent_id":"agent_00000001","incarnation":"0123456789abcdef","generation":7})
        );
        let epoch = s.begin_agent_identity_sync("catchup").unwrap();
        s.replace_agent_identity_snapshot(&snapshot(true), epoch, 5)
            .unwrap();
        s.activate_agent_identity_replica(6).unwrap();
        assert_eq!(recover_local_creates(&s, &link).await.unwrap(), 1);
        let scope = s
            .session_scope_for_agent("agent_00000001")
            .unwrap()
            .unwrap();
        for _ in 0..2 {
            let reply = dispatch_completing_create(
                &s,
                &link,
                ops::OP_CREATE,
                own_session_create("create-pending"),
                &|params| Ok(params),
                Some(REGISTRATION_ROOT),
            )
            .await
            .unwrap();
            assert_eq!(
                reply["agent"]["residence"]["address_json"]["session"],
                "head-session"
            );
            assert!(reply["agent"].get("wake_policy_version").is_none());
        }
        let calls = link.calls.lock().unwrap();
        assert_eq!(
            calls.iter().filter(|(op, _)| op == ops::OP_CREATE).count(),
            1
        );
        assert_eq!(
            calls
                .iter()
                .filter(|(op, _)| op == crate::entorhinal_sessions::WHERE)
                .count(),
            3
        );
        assert_eq!(
            calls
                .iter()
                .filter(|(op, _)| op == crate::entorhinal_sessions::REGISTER)
                .count(),
            3
        );
        assert_eq!(
            s.session_scope_for_agent("agent_00000001")
                .unwrap()
                .unwrap()
                .scope_epoch,
            scope.scope_epoch
        );
    }

    #[tokio::test(start_paused = true)]
    async fn incarnation_resend_cannot_reset_the_nine_second_request_budget() {
        let (_dir, s) = store(true);
        let mut snap = snapshot(true);
        snap.incarnation = "fedcba9876543210".into();
        snap.generation = 1;
        let epoch = s.begin_agent_identity_sync("restore").unwrap();
        s.replace_agent_identity_snapshot(&snap, epoch, 4).unwrap();
        struct Delayed(Mutex<VecDeque<Value>>);
        #[async_trait::async_trait]
        impl IdentityRelay for Delayed {
            async fn call(&self, _: &str, _: Value) -> Result<Value, RelayFailure> {
                let reply = self
                    .0
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("two frozen-key sends only");
                tokio::time::sleep(Duration::from_secs(3)).await;
                Ok(reply)
            }
        }
        // A live restored row means the dispose commit was lost. Unlike a
        // create (which can simply bind that row), this intent needs a resend.
        let first = json!({"gone":{"reason":"deleted","at":80},"incarnation":"0123456789abcdef","generation":7});
        let second = json!({"gone":{"reason":"deleted","at":80},"incarnation":"fedcba9876543210","generation":2});
        let link = Delayed(Mutex::new(vec![first, second].into()));
        let started = tokio::time::Instant::now();
        let e = dispatch(
            &s,
            &link,
            ops::OP_DISPOSE,
            admitted(json!({"agent_id":"agent_00000001","request_key":"resend-budget"})),
        )
        .await
        .unwrap_err();
        assert_eq!(e.code, "relay_committed_local_pending");
        assert_eq!(started.elapsed(), Duration::from_millis(9_000));
        assert_eq!(e.detail.unwrap()["generation"], 2);
        assert!(link.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn competing_first_bind_never_replaces_residence_or_registers_a_second_scope() {
        let (_dir, s) = store(true);
        let residence = prefrontal_core_store::agent_registry::AgentResidence {
            machine_id: "machine".into(),
            harness: prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode,
            address_json: json!({"version":1,"server":"other","session":"competitor"}).to_string(),
            epoch: 1,
            state: prefrontal_core_store::agent_registry::ResidenceState::Live,
        };
        assert!(s
            .bind_agent_first_residence("agent_00000001", &residence, None, 4)
            .unwrap());
        let scope = s
            .session_scope_for_agent("agent_00000001")
            .unwrap()
            .unwrap();
        let link = Script::new(vec![Ok(upstream_digest("Ada"))]);
        for _ in 0..2 {
            let e = dispatch(
                &s,
                &link,
                ops::OP_CREATE,
                own_session_create("create-loser"),
            )
            .await
            .unwrap_err();
            assert_eq!(e.code, "residence_changed");
            assert_eq!(
                e.detail.unwrap(),
                json!({"agent_id":"agent_00000001","request_key":"create-loser"})
            );
        }
        assert_eq!(link.calls.lock().unwrap().len(), 1);
        assert_eq!(
            s.get_agent_row("agent_00000001")
                .unwrap()
                .unwrap()
                .residence
                .unwrap(),
            residence
        );
        assert_eq!(
            s.session_scope_for_agent("agent_00000001")
                .unwrap()
                .unwrap()
                .scope_epoch,
            scope.scope_epoch
        );
    }

    #[tokio::test]
    async fn incarnation_settlement_uses_snapshot_post_image_pair_and_exact_terminal_intent() {
        let (_dir, s) = store(true);
        let intent = new_intent(ops::OP_CREATE, json!({}), Some("settle-create".into()));
        let (_, local) =
            ops::prepare_identity_relay(ops::OP_CREATE, create("settle-create")).unwrap();
        s.freeze_agent_identity_relay(&intent, local.as_ref(), None, None, 4)
            .unwrap();
        s.record_agent_identity_relay_outcome(
            "settle-create",
            "success",
            &upstream_digest("Cached"),
            Some(&AppliedPair {
                incarnation: "0123456789abcdef".into(),
                generation: 99,
            }),
            Some("agent_00000001"),
            4,
        )
        .unwrap();
        let mut snap = snapshot(true);
        snap.incarnation = "fedcba9876543210".into();
        snap.generation = 1;
        snap.agents[0].name = "Restored".into();
        snap.agents[0].agent_generation = 2;
        let epoch = s.begin_agent_identity_sync("restore").unwrap();
        s.replace_agent_identity_snapshot(&snap, epoch, 5).unwrap();
        let link = Script::new(vec![]);
        let result = resume(
            &s,
            &link,
            s.agent_identity_relay_intent("settle-create")
                .unwrap()
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(result["agent"]["name"], "Restored");
        assert_eq!(result["agent"]["agent_generation"], 2);
        assert_eq!(result["incarnation"], "fedcba9876543210");
        assert_eq!(result["generation"], 1);
        for (key, target) in [
            ("matching", "agent_00000002"),
            ("wrong-target", "agent_00000003"),
        ] {
            let intent = new_intent(
                ops::OP_MERGE,
                json!({"agent_id":"agent_00000001","into_agent_id":target}),
                Some(key.into()),
            );
            s.freeze_agent_identity_relay(&intent, None, None, None, 6)
                .unwrap();
            s.record_agent_identity_relay_outcome(key,"success",&json!({"gone":{"reason":"merged","at":42,"into_agent_id":target},"incarnation":"0123456789abcdef","generation":99}),Some(&AppliedPair {incarnation:"0123456789abcdef".into(),generation:99}),Some("agent_00000001"),6).unwrap();
        }
        snap.agents[0].status = "merged".into();
        snap.agents[0].merged_into = Some("agent_00000002".into());
        snap.agents[0].terminal_at_ms = Some(77);
        let epoch = s.begin_agent_identity_sync("terminal-restore").unwrap();
        s.replace_agent_identity_snapshot(&snap, epoch, 7).unwrap();
        let r = resume(
            &s,
            &link,
            s.agent_identity_relay_intent("matching").unwrap().unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(r["gone"]["at"], 77);
        assert_eq!(r["generation"], 1);
        let e = resume(
            &s,
            &link,
            s.agent_identity_relay_intent("wrong-target")
                .unwrap()
                .unwrap(),
        )
        .await
        .unwrap_err();
        assert_eq!(e.code, "gone");
        assert_eq!(e.detail.unwrap()["into_agent_id"], "agent_00000002");
        assert!(link.calls.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn dispose_waits_for_the_receipt_and_returns_its_durable_count_once() {
        let (_dir, s) = store(true);
        let reply = json!({"gone":{"reason":"deleted","at":80},"incarnation":"0123456789abcdef","generation":8});
        let link = Script::new(vec![Ok(reply)]);
        let params = admitted(json!({"agent_id":"agent_00000001","request_key":"dispose-receipt"}));
        assert_eq!(
            dispatch(&s, &link, ops::OP_DISPOSE, params.clone())
                .await
                .unwrap_err()
                .code,
            "relay_committed_local_pending"
        );
        let mut snap = snapshot(true);
        snap.generation = 8;
        snap.agents[0].status = "retired".into();
        snap.agents[0].terminal_at_ms = Some(80);
        let epoch = s.begin_agent_identity_sync("dispose").unwrap();
        s.replace_agent_identity_snapshot(&snap, epoch, 81).unwrap();
        for _ in 0..2 {
            let r = dispatch(&s, &link, ops::OP_DISPOSE, params.clone())
                .await
                .unwrap();
            assert_eq!(r["bounced_deliveries"], 0);
            assert_eq!(r["gone"]["at"], 80);
        }
        assert_eq!(link.calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn import_source_refusals_are_local_and_record_no_outcome() {
        let (dir, s) = store(false);
        let link = Script::new(vec![]);
        let (path, digest) = import_source(&dir, "valid.sqlite", 0);
        for (path, digest, check) in [
            (
                dir.path().join("missing").to_string_lossy().into_owned(),
                digest.clone(),
                "source_unreadable",
            ),
            (path.clone(), "sha256:wrong".into(), "source_binding"),
        ] {
            let e = dispatch(
                &s,
                &link,
                ops::OP_IMPORT,
                import_params(&path, &digest, "import"),
            )
            .await
            .unwrap_err();
            assert_eq!(e.code, "invalid_request");
            assert_eq!(e.detail.unwrap()["check"], check);
        }
        std::fs::write(format!("{path}-wal"), b"not closed").unwrap();
        assert_eq!(
            dispatch(
                &s,
                &link,
                ops::OP_IMPORT,
                import_params(&path, &digest, "import")
            )
            .await
            .unwrap_err()
            .detail
            .unwrap()["check"],
            "source_binding"
        );
        std::fs::remove_file(format!("{path}-wal")).unwrap();
        let empty = dir.path().join("empty.sqlite");
        let c = rusqlite::Connection::open(&empty).unwrap();
        c.execute_batch("PRAGMA user_version=1").unwrap();
        c.close().unwrap();
        let d = format!(
            "sha256:{:x}",
            Sha256::digest(std::fs::read(&empty).unwrap())
        );
        assert_eq!(
            dispatch(
                &s,
                &link,
                ops::OP_IMPORT,
                import_params(&empty.to_string_lossy(), &d, "import")
            )
            .await
            .unwrap_err()
            .detail
            .unwrap()["check"],
            "source_eligibility"
        );
        let (stale, d) = import_source(&dir, "stale.sqlite", 1);
        assert_eq!(
            dispatch(
                &s,
                &link,
                ops::OP_IMPORT,
                import_params(&stale, &d, "import")
            )
            .await
            .unwrap_err()
            .detail
            .unwrap()["check"],
            "source_stale"
        );
        assert!(link.calls.lock().unwrap().is_empty());
        assert!(s.agent_identity_import_enrollment().unwrap().is_none());
    }

    #[tokio::test]
    async fn import_ambiguity_freezes_enrollment_definite_refusal_allows_repair_and_success_is_local(
    ) {
        let (dir, s) = store(false);
        let (path, digest) = import_source(&dir, "source.sqlite", 0);
        let (repaired, d) = import_source(&dir, "repaired.sqlite", 0);
        let detail =
            json!({"check":"duplicate_name","normalized_name":"ada","agent_ids":["a","b"]});
        let mut refusal = ErrorBody::new("import_invariant_failed", "repair source");
        refusal.detail = Some(detail.clone());
        let link = Script::new(vec![
            Err(RelayFailure::OutcomeUnknown("lost".into())),
            Err(RelayFailure::Refused(refusal)),
            Ok(
                json!({"agents_imported":0,"claims_imported":0,"incarnation":"fedcba9876543210","generation":1}),
            ),
        ]);
        assert_eq!(
            dispatch(
                &s,
                &link,
                ops::OP_IMPORT,
                import_params(&path, &digest, "old")
            )
            .await
            .unwrap_err()
            .code,
            "relay_outcome_unknown"
        );
        assert_eq!(
            dispatch(
                &s,
                &link,
                ops::OP_IMPORT,
                import_params(&repaired, &d, "new")
            )
            .await
            .unwrap_err()
            .detail
            .unwrap()["check"],
            "enrollment_mismatch"
        );
        let e = dispatch(
            &s,
            &link,
            ops::OP_IMPORT,
            import_params(&path, &digest, "old"),
        )
        .await
        .unwrap_err();
        assert_eq!(e.upstream_code.as_deref(), Some("import_invariant_failed"));
        assert_eq!(e.detail.unwrap(), detail);
        let result = dispatch(
            &s,
            &link,
            ops::OP_IMPORT,
            import_params(&repaired, &d, "new"),
        )
        .await
        .unwrap();
        assert_eq!(result["generation"], 1);
        assert_eq!(
            dispatch(
                &s,
                &link,
                ops::OP_IMPORT,
                import_params("ignored", "ignored", "new")
            )
            .await
            .unwrap(),
            result
        );
        assert_eq!(
            dispatch(
                &s,
                &link,
                ops::OP_IMPORT,
                import_params(&repaired, &d, "other")
            )
            .await
            .unwrap_err()
            .code,
            "import_already_done"
        );
        assert_eq!(link.calls.lock().unwrap().len(), 3);
        assert_eq!(
            s.agent_identity_cutover_state().unwrap(),
            Some(CutoverState::ImportCommitted)
        );
    }

    #[tokio::test]
    async fn adoption_is_atomic_incarnation_checked_and_retry_recovers_without_a_second_snapshot() {
        let (_dir, s) = store(false);
        let link = Script::new(vec![Ok(json!(snapshot(true))), Ok(json!(snapshot(true)))]);
        let wrong = admitted(json!({"expected_incarnation":"fedcba9876543210"}));
        let e = dispatch(&s, &link, ops::OP_ADOPT_CUTOVER, wrong)
            .await
            .unwrap_err();
        assert_eq!(
            e.detail.unwrap(),
            json!({"expected_incarnation":"fedcba9876543210","observed_incarnation":"0123456789abcdef"})
        );
        assert_eq!(
            s.agent_identity_cutover_state().unwrap(),
            Some(CutoverState::AwaitingImport)
        );
        let p = admitted(json!({"expected_incarnation":"0123456789abcdef"}));
        let r = dispatch(&s, &link, ops::OP_ADOPT_CUTOVER, p.clone())
            .await
            .unwrap();
        assert_eq!(r, json!({"incarnation":"0123456789abcdef","generation":7}));
        assert_eq!(
            dispatch(&s, &link, ops::OP_ADOPT_CUTOVER, p).await.unwrap(),
            r
        );
        assert_eq!(link.calls.lock().unwrap().len(), 2);
        assert_eq!(
            s.agent_identity_cutover_state().unwrap(),
            Some(CutoverState::Active)
        );
    }

    #[tokio::test]
    async fn every_upstream_import_invariant_detail_is_opaque_and_a_repaired_copy_can_reenroll() {
        let details = [
            json!({"check":"agent_id","agent_id":"bad-id"}),
            json!({"check":"claim_owner","claim_id":9,"agent_id":"agent_00000001"}),
            json!({"check":"claim_mismatch","agent_id":"agent_00000001"}),
            json!({"check":"live_head","project_id":"project-a","agent_ids":["agent_00000001","agent_00000002"]}),
            json!({"check":"merged_into","agent_id":"agent_00000001","merged_into":"missing"}),
            json!({"check":"binding","agent_id":"agent_00000001","project_id":"unknown-project","workspace_id":null}),
        ];
        for detail in details {
            let (dir, s) = store(false);
            let (path, digest) = import_source(&dir, "original.sqlite", 0);
            let (repair, d) = import_source(&dir, "repair.sqlite", 0);
            let mut body = ErrorBody::new("import_invariant_failed", "source invariant failed");
            body.detail = Some(detail.clone());
            let link = Script::new(vec![
                Err(RelayFailure::Refused(body)),
                Ok(
                    json!({"agents_imported":0,"claims_imported":0,"incarnation":"fedcba9876543210","generation":1}),
                ),
            ]);
            let e = dispatch(
                &s,
                &link,
                ops::OP_IMPORT,
                import_params(&path, &digest, "bad-copy"),
            )
            .await
            .unwrap_err();
            assert_eq!(e.detail.unwrap(), detail);
            assert_eq!(
                s.agent_identity_cutover_state().unwrap(),
                Some(CutoverState::AwaitingImport)
            );
            let r = dispatch(
                &s,
                &link,
                ops::OP_IMPORT,
                import_params(&repair, &d, "repair-copy"),
            )
            .await
            .unwrap();
            assert_eq!(r["agents_imported"], 0);
            let calls = link.calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].1["request_key"], "bad-copy");
            assert_eq!(calls[1].1["request_key"], "repair-copy");
            assert!(calls
                .iter()
                .all(|(_, b)| b.get("expected_digest").is_none()));
        }
    }
}
