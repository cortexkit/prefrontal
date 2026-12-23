//! `wake.*` management ops: author and inspect wake-policy rows and schedule
//! source instances over the scope ladder.
//!
//! Authority is resolved from the caller's transport identity, stamped by the
//! dispatch loop before these ops run (`callerHarness`/`callerSession`): a
//! primary board session may write every scope, while any other caller must
//! resolve to exactly one live registry agent and may then write ONLY
//! `scope_kind='agent'` rows keyed to itself. Callers that resolve to neither
//! are refused fail-closed. Reads carry no authority requirement: effective
//! policy with provenance is a read-only surface by design.
//!
//! Effective replies carry `{value, winning_scope, resolution}` per field so
//! clients never recompute the ladder; `resolution` is the shared
//! discriminator literal (the MCP exposure contract carries the same field
//! with "ceiling_narrowing").

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use prefrontal_core::wake_plan::{
    WakePlan, WakePlanPayloadKind, WakePlanScopeKind, WakePlanSourceKind, WakePlanUrgencyAction,
    WakePlanWhenKind,
};
use prefrontal_core_store::agent_registry::ResolveAgent;
use prefrontal_core_store::wake_delivery::{WakeFireAckOutcome, WakeFireRow};
use prefrontal_core_store::wake_policy::{
    parse_named_zone, resolve_effective_policy, CommitWakePlanInput, CreateWakeScheduleInput,
    QuietWindow, ScopeStamp, UpsertWakePolicyInput, UrgencyAction, WakePayloadKind,
    WakePolicyFilter, WakePolicyRow, WakePolicyStoreError, WakeScheduleCreator, WakeScheduleFilter,
    WakeScheduleRow, WakeScopeKind, WakeSourceKind, WakeWhenKind,
};
use prefrontal_core_store::AlfonsoCoreStore;

use crate::agent_registry_ops;

pub const OP_POLICY_SET: &str = "wake.policy_set";
pub const OP_POLICY_DELETE: &str = "wake.policy_delete";
pub const OP_POLICY_LIST: &str = "wake.policy_list";
pub const OP_EFFECTIVE: &str = "wake.effective";
pub const OP_SCHEDULE_SET: &str = "wake.schedule_set";
pub const OP_SCHEDULE_DELETE: &str = "wake.schedule_delete";
pub const OP_SCHEDULE_LIST: &str = "wake.schedule_list";
pub const OP_FIRES_LIST: &str = "wake.fires_list";
pub const OP_FIRE_ACK: &str = "wake.fire_ack";
pub const OP_CREATE: &str = "wake.create";

pub const OPERATIONS: [(&str, ManagementOperationKind); 10] = [
    (OP_POLICY_SET, ManagementOperationKind::Mutate),
    (OP_POLICY_DELETE, ManagementOperationKind::Mutate),
    (OP_POLICY_LIST, ManagementOperationKind::Query),
    (OP_EFFECTIVE, ManagementOperationKind::Query),
    (OP_SCHEDULE_SET, ManagementOperationKind::Mutate),
    (OP_SCHEDULE_DELETE, ManagementOperationKind::Mutate),
    (OP_SCHEDULE_LIST, ManagementOperationKind::Query),
    (OP_FIRES_LIST, ManagementOperationKind::Query),
    (OP_FIRE_ACK, ManagementOperationKind::Mutate),
    (OP_CREATE, ManagementOperationKind::Mutate),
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
pub struct WakeOpError {
    pub code: &'static str,
    pub message: String,
}

impl WakeOpError {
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

fn store_error(error: WakePolicyStoreError) -> WakeOpError {
    let code = match error {
        WakePolicyStoreError::Storage(_) => "transient_storage_failure",
        _ => "invalid_request",
    };
    WakeOpError::new(code, error.to_string())
}

fn storage_failure(error: impl std::fmt::Display) -> WakeOpError {
    WakeOpError::new("transient_storage_failure", error.to_string())
}

// ── caller identity ─────────────────────────────────────────────────────────

/// The transport identity the dispatch loop stamped onto the request. Both
/// fields are transport-derived; callers cannot author them.
#[derive(Debug, Clone, Default)]
pub struct CallerStamp {
    pub harness: Option<String>,
    pub session: Option<String>,
}

pub fn take_caller_stamp(params: &mut Value) -> CallerStamp {
    let Some(object) = params.as_object_mut() else {
        return CallerStamp::default();
    };
    // Remove first: a caller-supplied copy must never survive when the route
    // carries no bind identity to overwrite it with.
    let mut take = |key: &str| -> Option<String> {
        match object.remove(key) {
            Some(Value::String(raw)) if !raw.is_empty() => Some(raw),
            _ => None,
        }
    };
    let harness = take("callerHarness");
    let session = take("callerSession");
    CallerStamp { harness, session }
}

/// Who is asking: a primary board session, exactly one live registry agent,
/// or nobody the module can name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeCaller {
    Primary { session: String },
    Agent { agent_id: String },
    Unauthenticated,
}

pub fn classify_caller(store: &AlfonsoCoreStore, stamp: &CallerStamp) -> WakeCaller {
    if let Some(session) = stamp.session.as_deref() {
        // The refusal message names the gated operation; classification only
        // needs the verdict, so the specific refusal text is discarded here.
        if agent_registry_ops::require_primary_operator_for(store, Some(session), "wake.operator")
            .is_ok()
        {
            return WakeCaller::Primary {
                session: session.to_owned(),
            };
        }
    }
    if let (Some(harness), Some(session)) = (stamp.harness.as_deref(), stamp.session.as_deref()) {
        if let Ok(Some(agent_id)) = store.find_live_agent_id_by_residence_session(harness, session)
        {
            return WakeCaller::Agent { agent_id };
        }
    }
    WakeCaller::Unauthenticated
}

/// Write authority over one scope coordinate. Agents write only their own
/// agent scope; everything broader is operator/app authored. Unauthenticated
/// callers write nothing (fail closed).
pub fn authorize_scope_write(
    caller: &WakeCaller,
    scope_kind: WakeScopeKind,
    scope_key: &str,
    op: &str,
) -> Result<(), WakeOpError> {
    match caller {
        WakeCaller::Primary { .. } => Ok(()),
        WakeCaller::Agent { agent_id } => {
            if scope_kind == WakeScopeKind::Agent && scope_key == agent_id {
                Ok(())
            } else {
                Err(WakeOpError::unauthorized(format!(
                    "{op}: agents may only write scope_kind 'agent' rows keyed to themselves"
                )))
            }
        }
        WakeCaller::Unauthenticated => Err(WakeOpError::unauthorized(format!(
            "{op}: caller identity is required"
        ))),
    }
}

pub fn created_by_stamp(caller: &WakeCaller) -> String {
    match caller {
        WakeCaller::Primary { session } => format!("user:{session}"),
        WakeCaller::Agent { agent_id } => format!("agent:{agent_id}"),
        WakeCaller::Unauthenticated => String::new(),
    }
}

/// The author stamp a schedule row carries. A primary's session is an address
/// that rots when the head rotates residence, so resolving `user:<session>` only
/// against current residences would make project-scoped schedules unroutable.
/// Resolve the primary's live agent while the session is current and stamp that
/// agent as the author; keep the session form only when no agent resolves.
pub fn schedule_author_stamp(store: &AlfonsoCoreStore, caller: &WakeCaller) -> String {
    if let WakeCaller::Primary { session } = caller {
        if let Ok(prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent_id)) =
            store.resolve_live_agent_id_by_session_id(session)
        {
            return format!("agent:{agent_id}");
        }
    }
    created_by_stamp(caller)
}

// ── wire decoding ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireScopeKind {
    Global,
    Workspace,
    Project,
    Agent,
}

impl WireScopeKind {
    fn into_store(self) -> WakeScopeKind {
        match self {
            Self::Global => WakeScopeKind::Global,
            Self::Workspace => WakeScopeKind::Workspace,
            Self::Project => WakeScopeKind::Project,
            Self::Agent => WakeScopeKind::Agent,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireSourceKind {
    Schedule,
    ExternalEvent,
    Condition,
}

impl WireSourceKind {
    fn into_store(self) -> WakeSourceKind {
        match self {
            Self::Schedule => WakeSourceKind::Schedule,
            Self::ExternalEvent => WakeSourceKind::ExternalEvent,
            Self::Condition => WakeSourceKind::Condition,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireUrgencyAction {
    Wake,
    Piggyback,
    Silent,
}

impl WireUrgencyAction {
    fn into_store(self) -> UrgencyAction {
        match self {
            Self::Wake => UrgencyAction::Wake,
            Self::Piggyback => UrgencyAction::Piggyback,
            Self::Silent => UrgencyAction::Silent,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireWhenKind {
    Cron,
    Interval,
    Instant,
}

impl WireWhenKind {
    fn into_store(self) -> WakeWhenKind {
        match self {
            Self::Cron => WakeWhenKind::Cron,
            Self::Interval => WakeWhenKind::Interval,
            Self::Instant => WakeWhenKind::Instant,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WirePayloadKind {
    WakePrompt,
    MintWork,
}

impl WirePayloadKind {
    fn into_store(self) -> WakePayloadKind {
        match self {
            Self::WakePrompt => WakePayloadKind::WakePrompt,
            Self::MintWork => WakePayloadKind::MintWork,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireScheduleCreator {
    User,
    Agent,
}

impl WireScheduleCreator {
    fn into_store(self) -> WakeScheduleCreator {
        match self {
            Self::User => WakeScheduleCreator::User,
            Self::Agent => WakeScheduleCreator::Agent,
        }
    }
}

fn decode<T: DeserializeOwned>(params: Value, op: &str) -> Result<T, WakeOpError> {
    serde_json::from_value(params)
        .map_err(|error| WakeOpError::invalid(format!("{op} params: {error}")))
}

/// Scope coordinates arrive as two fields; validate them as one stamp. Global
/// rows carry no key, every other scope requires one.
fn decode_scope(
    op: &str,
    scope_kind: WireScopeKind,
    scope_key: Option<String>,
) -> Result<(WakeScopeKind, String), WakeOpError> {
    let scope_kind = scope_kind.into_store();
    let scope_key = scope_key.unwrap_or_default();
    let global = scope_kind == WakeScopeKind::Global;
    if global == scope_key.is_empty() {
        Ok((scope_kind, scope_key))
    } else if global {
        Err(WakeOpError::invalid(format!(
            "{op}: scope_key must be empty for scope_kind 'global'"
        )))
    } else {
        Err(WakeOpError::invalid(format!(
            "{op}: scope_key is required for scope_kind '{}'",
            scope_kind.as_str()
        )))
    }
}

// ── wire encoding ───────────────────────────────────────────────────────────

fn encode_policy_row(row: &WakePolicyRow) -> Value {
    json!({
        "policy_id": row.policy_id,
        "scope_kind": row.scope_kind.as_str(),
        "scope_key": row.scope_key,
        "source_kind": row.source_kind.as_str(),
        "source_key": row.source_key,
        "urgency_action": row.urgency_action.map(UrgencyAction::as_str),
        "min_interval_ms": row.min_interval_ms,
        "coalesce_window_ms": row.coalesce_window_ms,
        "debounce_ms": row.debounce_ms,
        "debounce_cap_ms": row.debounce_cap_ms,
        "quiet_start_local": row.quiet_start_local,
        "quiet_end_local": row.quiet_end_local,
        "quiet_zone": row.quiet_zone,
        "break_through": row.break_through,
        "created_by": row.created_by,
        "created_at": row.created_at,
        "updated_at": row.updated_at,
    })
}

fn encode_fire_row(row: &WakeFireRow) -> Value {
    json!({
        "fireId": row.fire_id,
        "sourceKind": row.source_kind.as_str(),
        "sourceKey": row.source_key,
        "status": if row.delivered_at.is_some() { "delivered" } else { "pending" },
        "lastDeliverySkipReason": row.last_delivery_skip_reason,
        "lastDeliverySkipAt": row.last_delivery_skip_at,
        "deliveredAt": row.delivered_at,
        "ackedAt": row.acked_at,
    })
}

fn encode_schedule_row(row: &WakeScheduleRow) -> Value {
    // The payload is stored as canonical JSON text; serve it as structured
    // data so clients never parse strings. A stored payload that fails to
    // parse is a storage defect, surfaced as null rather than dropped.
    let payload: Value = serde_json::from_str(&row.payload_json).unwrap_or(Value::Null);
    json!({
        "schedule_id": row.schedule_id,
        "scope_kind": row.scope_kind.as_str(),
        "scope_key": row.scope_key,
        "when_kind": row.when_kind.as_str(),
        "when_expr": row.when_expr,
        "tz": row.tz,
        "condition_ref": row.condition_ref,
        "payload_kind": row.payload_kind.as_str(),
        "payload": payload,
        "mint_work_allowed": row.mint_work_allowed,
        "created_by_kind": row.created_by_kind.as_str(),
        "one_shot": row.one_shot,
        "next_fire_at": row.next_fire_at,
        "last_fired_at": row.last_fired_at,
        "failed_at": row.failed_at,
        "created_by": row.created_by,
        "created_at": row.created_at,
        "updated_at": row.updated_at,
    })
}

fn encode_scope(scope: &ScopeStamp) -> Value {
    json!({ "kind": scope.kind.as_str(), "key": scope.key })
}

/// One resolved field with its wire provenance: value, winning scope, and
/// the resolution discriminator the resolver supplied.
fn provenance(value: Value, winning_scope: Option<&ScopeStamp>, resolution: &str) -> Value {
    json!({
        "value": value,
        "winning_scope": winning_scope.map(encode_scope),
        "resolution": resolution,
    })
}

// ── requests ────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicySetRequest {
    scope_kind: WireScopeKind,
    scope_key: Option<String>,
    source_kind: WireSourceKind,
    source_key: Option<String>,
    urgency_action: Option<WireUrgencyAction>,
    min_interval_ms: Option<i64>,
    coalesce_window_ms: Option<i64>,
    debounce_ms: Option<i64>,
    debounce_cap_ms: Option<i64>,
    quiet_start_local: Option<String>,
    quiet_end_local: Option<String>,
    quiet_zone: Option<String>,
    break_through: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyDeleteRequest {
    policy_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyListRequest {
    scope_kind: Option<WireScopeKind>,
    scope_key: Option<String>,
    source_kind: Option<WireSourceKind>,
    source_key: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EffectiveRequest {
    agent_id: String,
    source_kind: WireSourceKind,
    source_key: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScheduleSetRequest {
    tz: Option<String>,
    scope_kind: WireScopeKind,
    scope_key: Option<String>,
    when_kind: WireWhenKind,
    when_expr: String,
    condition_ref: Option<String>,
    payload_kind: WirePayloadKind,
    payload: Map<String, Value>,
    mint_work_allowed: Option<bool>,
    one_shot: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScheduleDeleteRequest {
    schedule_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScheduleListRequest {
    scope_kind: Option<WireScopeKind>,
    scope_key: Option<String>,
    created_by_kind: Option<WireScheduleCreator>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FiresListRequest {
    agent_id: String,
    since_ms: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FireAckRequest {
    fire_id: String,
}

// ── op implementations ──────────────────────────────────────────────────────

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn policy_set(
    store: &AlfonsoCoreStore,
    caller: &WakeCaller,
    request: PolicySetRequest,
) -> Result<Value, WakeOpError> {
    let (scope_kind, scope_key) =
        decode_scope(OP_POLICY_SET, request.scope_kind, request.scope_key)?;
    authorize_scope_write(caller, scope_kind, &scope_key, OP_POLICY_SET)?;
    if let Some(zone) = request.quiet_zone.as_deref() {
        parse_named_zone(zone).map_err(|_| {
            store_error(WakePolicyStoreError::InvalidQuietZone {
                zone: zone.to_owned(),
            })
        })?;
    }
    let input = UpsertWakePolicyInput {
        scope_kind,
        scope_key,
        source_kind: request.source_kind.into_store(),
        source_key: request.source_key.unwrap_or_default(),
        urgency_action: request.urgency_action.map(WireUrgencyAction::into_store),
        min_interval_ms: request.min_interval_ms,
        coalesce_window_ms: request.coalesce_window_ms,
        debounce_ms: request.debounce_ms,
        debounce_cap_ms: request.debounce_cap_ms,
        quiet_start_local: request.quiet_start_local,
        quiet_end_local: request.quiet_end_local,
        quiet_zone: request.quiet_zone,
        break_through: request.break_through,
        created_by: created_by_stamp(caller),
        now: now_ms(),
    };
    let row = store.upsert_wake_policy(&input).map_err(store_error)?;
    Ok(json!({ "policy": encode_policy_row(&row) }))
}

fn policy_delete(
    store: &AlfonsoCoreStore,
    caller: &WakeCaller,
    request: PolicyDeleteRequest,
) -> Result<Value, WakeOpError> {
    if request.policy_id.is_empty() {
        return Err(WakeOpError::invalid(
            "wake.policy_delete: policy_id is required",
        ));
    }
    let row = store
        .get_wake_policy(&request.policy_id)
        .map_err(store_error)?
        .ok_or_else(|| {
            WakeOpError::new(
                "unknown_policy",
                format!("unknown policy_id '{}'", request.policy_id),
            )
        })?;
    authorize_scope_write(caller, row.scope_kind, &row.scope_key, OP_POLICY_DELETE)?;
    store
        .delete_wake_policy(&request.policy_id)
        .map_err(store_error)?;
    Ok(json!({ "deleted": true, "policy_id": request.policy_id }))
}

fn policy_list(store: &AlfonsoCoreStore, request: PolicyListRequest) -> Result<Value, WakeOpError> {
    let filter = WakePolicyFilter {
        scope_kind: request.scope_kind.map(WireScopeKind::into_store),
        scope_key: request.scope_key,
        source_kind: request.source_kind.map(WireSourceKind::into_store),
        source_key: request.source_key,
    };
    let rows = store.list_wake_policies(&filter).map_err(store_error)?;
    Ok(json!({ "policies": rows.iter().map(encode_policy_row).collect::<Vec<_>>() }))
}

/// Build the resolution ladder: agent, then the agent's project, then the
/// workspace that project is placed in, then global. The workspace rung comes
/// from the project's placement (see `placement_workspace_sql`), because the
/// agent row's stored workspace_id often holds the project id instead of a
/// workspace.
fn scope_chain_for_agent(
    agent_id: &str,
    row: &prefrontal_core_store::agent_registry::AgentRow,
    placed_workspace: Option<String>,
) -> Vec<ScopeStamp> {
    let mut chain = vec![ScopeStamp {
        kind: WakeScopeKind::Agent,
        key: agent_id.to_owned(),
    }];
    if let Some(project_id) = &row.project_id {
        chain.push(ScopeStamp {
            kind: WakeScopeKind::Project,
            key: project_id.clone(),
        });
    }
    if let Some(workspace_id) = placed_workspace {
        chain.push(ScopeStamp {
            kind: WakeScopeKind::Workspace,
            key: workspace_id,
        });
    }
    chain.push(ScopeStamp {
        kind: WakeScopeKind::Global,
        key: String::new(),
    });
    chain
}

fn effective(store: &AlfonsoCoreStore, request: EffectiveRequest) -> Result<Value, WakeOpError> {
    if request.agent_id.is_empty() {
        return Err(WakeOpError::invalid("wake.effective: agent_id is required"));
    }
    let agent_row = match store
        .resolve_agent(&request.agent_id)
        .map_err(|error| WakeOpError::new("transient_storage_failure", error.to_string()))?
    {
        ResolveAgent::Live(row) => row,
        ResolveAgent::Gone(_) => {
            return Err(WakeOpError::new(
                "gone",
                format!("agent '{}' is gone", request.agent_id),
            ))
        }
        ResolveAgent::NotFound => {
            return Err(WakeOpError::new(
                "unknown_agent",
                format!("unknown agent '{}'", request.agent_id),
            ))
        }
    };
    let source_kind = request.source_kind.into_store();
    let source_key = request.source_key.unwrap_or_default();
    let rows = store
        .wake_policy_rows_for_source(source_kind, &source_key)
        .map_err(store_error)?;
    let placed_workspace = store
        .agent_placement_workspace(&agent_row)
        .map_err(|error| WakeOpError::new("transient_storage_failure", error.to_string()))?;
    let chain = scope_chain_for_agent(&request.agent_id, &agent_row, placed_workspace);
    let resolved = resolve_effective_policy(&chain, source_kind, &source_key, &rows);

    let quiet_value = resolved.quiet.value.as_ref().map(|window: &QuietWindow| {
        json!({
            "start_local": window.start_local,
            "end_local": window.end_local,
            "zone": window.zone,
        })
    });
    Ok(json!({
        "agent_id": request.agent_id,
        "source_kind": source_kind.as_str(),
        "source_key": source_key,
        "scope_chain": chain.iter().map(encode_scope).collect::<Vec<_>>(),
        "fields": {
            "urgency_action": provenance(
                json!(resolved.urgency_action.value.map(UrgencyAction::as_str)),
                resolved.urgency_action.winning_scope.as_ref(),
                resolved.urgency_action.resolution,
            ),
            "min_interval_ms": provenance(
                json!(resolved.min_interval_ms.value),
                resolved.min_interval_ms.winning_scope.as_ref(),
                resolved.min_interval_ms.resolution,
            ),
            "coalesce_window_ms": provenance(
                json!(resolved.coalesce_window_ms.value),
                resolved.coalesce_window_ms.winning_scope.as_ref(),
                resolved.coalesce_window_ms.resolution,
            ),
            "debounce_ms": provenance(
                json!(resolved.debounce_ms.value),
                resolved.debounce_ms.winning_scope.as_ref(),
                resolved.debounce_ms.resolution,
            ),
            "debounce_cap_ms": provenance(
                json!(resolved.debounce_cap_ms.value),
                resolved.debounce_cap_ms.winning_scope.as_ref(),
                resolved.debounce_cap_ms.resolution,
            ),
            "quiet": provenance(
                quiet_value.unwrap_or(Value::Null),
                resolved.quiet.winning_scope.as_ref(),
                resolved.quiet.resolution,
            ),
            "break_through": provenance(
                json!(resolved.break_through.value),
                resolved.break_through.winning_scope.as_ref(),
                resolved.break_through.resolution,
            ),
        },
    }))
}

fn schedule_set(
    store: &AlfonsoCoreStore,
    caller: &WakeCaller,
    request: ScheduleSetRequest,
) -> Result<Value, WakeOpError> {
    let (scope_kind, scope_key) =
        decode_scope(OP_SCHEDULE_SET, request.scope_kind, request.scope_key)?;
    authorize_scope_write(caller, scope_kind, &scope_key, OP_SCHEDULE_SET)?;
    let when_kind = request.when_kind.into_store();
    let mint_work_allowed = request.mint_work_allowed.unwrap_or(false);
    let one_shot = request.one_shot.unwrap_or(false);
    let created_by_kind = match caller {
        WakeCaller::Primary { .. } => WakeScheduleCreator::User,
        WakeCaller::Agent { .. } => {
            // Agent authorship is pinned to one-shots; cron stays
            // user-authored and the mint-work grant stays a user flag.
            if !one_shot {
                return Err(WakeOpError::invalid(
                    "wake.schedule_set: agent-authored schedules must set one_shot=true",
                ));
            }
            if when_kind == WakeWhenKind::Cron {
                return Err(WakeOpError::invalid(
                    "wake.schedule_set: cron schedules are user-authored",
                ));
            }
            if mint_work_allowed {
                return Err(WakeOpError::invalid(
                    "wake.schedule_set: mint_work_allowed is a user flag and cannot be agent-granted",
                ));
            }
            WakeScheduleCreator::Agent
        }
        WakeCaller::Unauthenticated => {
            return Err(WakeOpError::unauthorized(
                "wake.schedule_set: caller identity is required",
            ))
        }
    };
    let now = now_ms();
    validate_schedule_shape(
        OP_SCHEDULE_SET,
        when_kind,
        &request.when_expr,
        request.tz.as_deref(),
        request.condition_ref.as_deref(),
        &request.payload,
        now,
        one_shot,
    )?;
    let payload_json = prefrontal_core::rfc8785::canonical_json(&Value::Object(request.payload))
        .map_err(|error| {
            WakeOpError::invalid(format!("wake.schedule_set: canonicalize payload: {error}"))
        })?;
    let input = CreateWakeScheduleInput {
        tz: request.tz,
        scope_kind,
        scope_key,
        when_kind,
        when_expr: request.when_expr,
        condition_ref: request.condition_ref,
        payload_kind: request.payload_kind.into_store(),
        payload_json,
        mint_work_allowed,
        created_by_kind,
        one_shot,
        created_by: schedule_author_stamp(store, caller),
        now,
    };
    let row = store.create_wake_schedule(&input).map_err(store_error)?;
    Ok(json!({ "schedule": encode_schedule_row(&row) }))
}

/// Keep both schedule authoring paths from persisting shapes the driver cannot
/// honor. Validation happens before wake.create commits its policy and schedule.
fn validate_schedule_shape(
    op: &str,
    when_kind: WakeWhenKind,
    when_expr: &str,
    tz: Option<&str>,
    condition_ref: Option<&str>,
    payload: &Map<String, Value>,
    now: i64,
    one_shot: bool,
) -> Result<(), WakeOpError> {
    // The driver fires from the schedule's due time without evaluating a
    // condition. Refuse rather than store a reference that falsely promises
    // conditional delivery.
    if condition_ref.is_some() {
        return Err(WakeOpError::invalid(format!(
            "{op}: a schedule can't depend on a condition; to wake when something changes, use a Basal watch flow",
        )));
    }
    // The store validates only that a cron expression is non-empty; the driver
    // parses it. Refuse here what the driver would fail on at every pass: a
    // syntax error, or a calendar the expression never matches.
    if when_kind == WakeWhenKind::Cron {
        if let Err(error) = crate::schedule_driver::cron_first_occurrence(when_expr, tz, now) {
            return Err(WakeOpError::invalid(format!(
                "{op}: cron expression cannot be armed: {error}"
            )));
        }
    }
    if let Some(problem) =
        crate::schedule_driver::timed_schedule_problem(when_kind, when_expr, now, one_shot)
    {
        // A too-frequent recurring interval could fire, just too often, so it
        // carries no "can never fire" prefix; every other timed shape does.
        if problem == crate::schedule_driver::RECURRING_INTERVAL_FLOOR_TEXT {
            return Err(WakeOpError::invalid(format!("{op}: {problem}")));
        }
        return Err(WakeOpError::invalid(format!(
            "{op}: this schedule can never fire: {problem}"
        )));
    }
    if let Some(problem) = crate::schedule_driver::schedule_payload_problem(payload) {
        return Err(WakeOpError::invalid(format!(
            "{op}: this schedule can never fire: {problem}"
        )));
    }
    Ok(())
}

fn schedule_delete(
    store: &AlfonsoCoreStore,
    caller: &WakeCaller,
    request: ScheduleDeleteRequest,
) -> Result<Value, WakeOpError> {
    if request.schedule_id.is_empty() {
        return Err(WakeOpError::invalid(
            "wake.schedule_delete: schedule_id is required",
        ));
    }
    let row = store
        .get_wake_schedule(&request.schedule_id)
        .map_err(store_error)?
        .ok_or_else(|| {
            WakeOpError::new(
                "unknown_schedule",
                format!("unknown schedule_id '{}'", request.schedule_id),
            )
        })?;
    authorize_scope_write(caller, row.scope_kind, &row.scope_key, OP_SCHEDULE_DELETE)?;
    store
        .delete_wake_schedule(&request.schedule_id)
        .map_err(store_error)?;
    Ok(json!({ "deleted": true, "schedule_id": request.schedule_id }))
}

fn schedule_list(
    store: &AlfonsoCoreStore,
    request: ScheduleListRequest,
) -> Result<Value, WakeOpError> {
    let filter = WakeScheduleFilter {
        scope_kind: request.scope_kind.map(WireScopeKind::into_store),
        scope_key: request.scope_key,
        created_by_kind: request.created_by_kind.map(WireScheduleCreator::into_store),
    };
    let rows = store.list_wake_schedules(&filter).map_err(store_error)?;
    Ok(json!({ "schedules": rows.iter().map(encode_schedule_row).collect::<Vec<_>>() }))
}

fn fires_list(store: &AlfonsoCoreStore, request: FiresListRequest) -> Result<Value, WakeOpError> {
    if request.agent_id.is_empty() || request.since_ms.is_some_and(|since| since < 0) {
        return Err(WakeOpError::invalid(
            "wake.fires_list: agentId is required and sinceMs must be non-negative",
        ));
    }
    match store
        .resolve_agent(&request.agent_id)
        .map_err(storage_failure)?
    {
        ResolveAgent::Live(_) => {}
        ResolveAgent::Gone(_) => return Err(WakeOpError::new("gone", "agent is gone")),
        ResolveAgent::NotFound => {
            return Err(WakeOpError::new(
                "unknown_agent",
                format!("unknown agent '{}'", request.agent_id),
            ))
        }
    }
    let rows = store
        .list_wake_fires(&request.agent_id, request.since_ms)
        .map_err(storage_failure)?;
    Ok(json!({ "fires": rows.iter().map(encode_fire_row).collect::<Vec<_>>() }))
}

fn fire_ack(store: &AlfonsoCoreStore, request: FireAckRequest) -> Result<Value, WakeOpError> {
    if request.fire_id.is_empty() {
        return Err(WakeOpError::invalid("wake.fire_ack: fireId is required"));
    }
    match store
        .ack_wake_fire(&request.fire_id, now_ms())
        .map_err(storage_failure)?
    {
        WakeFireAckOutcome::Applied => {
            Ok(json!({ "fireId": request.fire_id, "acked": true, "alreadyAcked": false }))
        }
        WakeFireAckOutcome::AlreadyAcked => {
            Ok(json!({ "fireId": request.fire_id, "acked": true, "alreadyAcked": true }))
        }
        WakeFireAckOutcome::NotFound => Err(WakeOpError::new(
            "unknown_fire",
            format!("unknown fire '{}'", request.fire_id),
        )),
    }
}

// ── wake.create: commit one authored plan ──────────────────────────────────

#[derive(Debug, Deserialize)]
struct CreateRequest {
    plan: WakePlan,
}

fn plan_source_kind(kind: WakePlanSourceKind) -> WakeSourceKind {
    match kind {
        WakePlanSourceKind::Schedule => WakeSourceKind::Schedule,
        WakePlanSourceKind::ExternalEvent => WakeSourceKind::ExternalEvent,
    }
}

fn plan_urgency_action(action: WakePlanUrgencyAction) -> UrgencyAction {
    match action {
        WakePlanUrgencyAction::Wake => UrgencyAction::Wake,
        WakePlanUrgencyAction::Piggyback => UrgencyAction::Piggyback,
        WakePlanUrgencyAction::Silent => UrgencyAction::Silent,
    }
}

fn plan_when_kind(kind: WakePlanWhenKind) -> WakeWhenKind {
    match kind {
        WakePlanWhenKind::Cron => WakeWhenKind::Cron,
        WakePlanWhenKind::Interval => WakeWhenKind::Interval,
        WakePlanWhenKind::Instant => WakeWhenKind::Instant,
    }
}

fn plan_payload_kind(kind: WakePlanPayloadKind) -> WakePayloadKind {
    match kind {
        WakePlanPayloadKind::WakePrompt => WakePayloadKind::WakePrompt,
        WakePlanPayloadKind::MintWork => WakePayloadKind::MintWork,
    }
}

fn plan_scope_kind(kind: WakePlanScopeKind) -> WakeScopeKind {
    match kind {
        WakePlanScopeKind::Global => WakeScopeKind::Global,
        WakePlanScopeKind::Workspace => WakeScopeKind::Workspace,
        WakePlanScopeKind::Project => WakeScopeKind::Project,
        WakePlanScopeKind::Agent => WakeScopeKind::Agent,
    }
}

/// Resolve the scope a plan commits at. A plan that declares a scope is held
/// to it under the caller's authority (an agent declaring a project scope is
/// refused exactly the way `wake.policy_set` refuses it); a plan that declares
/// none is stamped by the caller's authority: agents land on their own agent
/// scope, primaries on the global default.
fn resolve_create_scope(
    caller: &WakeCaller,
    plan: &WakePlan,
) -> Result<(WakeScopeKind, String), WakeOpError> {
    let (scope_kind, scope_key) = match plan.policy_row.scope_kind {
        Some(kind) => (
            plan_scope_kind(kind),
            plan.policy_row.scope_key.clone().unwrap_or_default(),
        ),
        None => match caller {
            WakeCaller::Primary { .. } => (WakeScopeKind::Global, String::new()),
            WakeCaller::Agent { agent_id } => (WakeScopeKind::Agent, agent_id.clone()),
            WakeCaller::Unauthenticated => {
                return Err(WakeOpError::unauthorized(
                    "wake.create: caller identity is required",
                ))
            }
        },
    };
    let global = scope_kind == WakeScopeKind::Global;
    if global != scope_key.is_empty() {
        return Err(WakeOpError::invalid(if global {
            "wake.create: scope_key must be empty for scope_kind 'global'".to_string()
        } else {
            format!(
                "wake.create: scope_key is required for scope_kind '{}'",
                scope_kind.as_str()
            )
        }));
    }
    authorize_scope_write(caller, scope_kind, &scope_key, OP_CREATE)?;
    Ok((scope_kind, scope_key))
}

struct PreparedWakePlanCommit {
    input: CommitWakePlanInput,
    explanation: String,
}

/// Apply the wake.create authority and shape rules without writing. Both the
/// direct wire op and sidekick's confirm leg feed this exact prepared input to
/// the store, so the prose path cannot weaken the public commit contract.
fn prepare_create(
    store: &AlfonsoCoreStore,
    caller: &WakeCaller,
    plan: WakePlan,
    now: i64,
) -> Result<PreparedWakePlanCommit, WakeOpError> {
    plan.validate()
        .map_err(|error| WakeOpError::invalid(format!("wake.create: {error}")))?;
    let (scope_kind, scope_key) = resolve_create_scope(caller, &plan)?;
    let created_by = created_by_stamp(caller);

    let policy = UpsertWakePolicyInput {
        scope_kind,
        scope_key: scope_key.clone(),
        source_kind: plan_source_kind(plan.policy_row.source_kind),
        source_key: plan.policy_row.source_key.clone(),
        urgency_action: plan.policy_row.urgency_action.map(plan_urgency_action),
        min_interval_ms: plan.policy_row.min_interval_ms,
        coalesce_window_ms: plan.policy_row.coalesce_window_ms,
        debounce_ms: plan.policy_row.debounce_ms,
        debounce_cap_ms: plan.policy_row.debounce_cap_ms,
        quiet_start_local: plan.policy_row.quiet_start_local.clone(),
        quiet_end_local: plan.policy_row.quiet_end_local.clone(),
        quiet_zone: plan.policy_row.quiet_zone.clone(),
        break_through: Some(plan.policy_row.break_through),
        created_by: created_by.clone(),
        now,
    };

    let schedule = match &plan.schedule {
        Some(schedule) => {
            if let WakeCaller::Agent { .. } = caller {
                // Agent authorship stays pinned to one-shots: cron stays
                // user-authored and the mint-work grant stays a user flag,
                // exactly as in wake.schedule_set.
                if !schedule.one_shot {
                    return Err(WakeOpError::invalid(
                        "wake.create: agent-authored schedules must set one_shot=true",
                    ));
                }
                if schedule.when_kind == WakePlanWhenKind::Cron {
                    return Err(WakeOpError::invalid(
                        "wake.create: cron schedules are user-authored",
                    ));
                }
                if schedule.mint_work_allowed {
                    return Err(WakeOpError::invalid(
                        "wake.create: mint_work_allowed is a user flag and cannot be agent-granted",
                    ));
                }
            }
            validate_schedule_shape(
                OP_CREATE,
                plan_when_kind(schedule.when_kind),
                &schedule.when_expr,
                schedule.tz.as_deref(),
                None,
                &schedule.payload,
                now,
                schedule.one_shot,
            )?;
            let payload_json =
                prefrontal_core::rfc8785::canonical_json(&Value::Object(schedule.payload.clone()))
                    .map_err(|error| {
                        WakeOpError::invalid(format!("wake.create: canonicalize payload: {error}"))
                    })?;
            Some(CreateWakeScheduleInput {
                tz: schedule.tz.clone(),
                scope_kind,
                scope_key: scope_key.clone(),
                when_kind: plan_when_kind(schedule.when_kind),
                when_expr: schedule.when_expr.clone(),
                condition_ref: None,
                payload_kind: plan_payload_kind(schedule.payload_kind),
                payload_json,
                mint_work_allowed: schedule.mint_work_allowed,
                created_by_kind: match caller {
                    WakeCaller::Primary { .. } => WakeScheduleCreator::User,
                    _ => WakeScheduleCreator::Agent,
                },
                one_shot: schedule.one_shot,
                created_by: schedule_author_stamp(store, caller),
                now,
            })
        }
        None => None,
    };

    Ok(PreparedWakePlanCommit {
        input: CommitWakePlanInput { policy, schedule },
        explanation: plan.explanation,
    })
}

fn committed_reply(
    committed: &prefrontal_core_store::wake_policy::CommittedWakePlan,
    explanation: &str,
) -> Value {
    let mut reply = json!({
        "committed": true,
        "policyId": committed.policy.policy_id,
        "explanation": explanation,
    });
    if let Some(schedule) = &committed.schedule {
        reply["scheduleId"] = json!(schedule.schedule_id);
    }
    reply
}

/// Commit one authored plan under the caller's authority: policy row plus
/// (for schedule plans) the schedule row, in one transaction, and a carried
/// registration intent PARKED as pending — never executed here. The reply
/// echoes the plan's explanation so the caller can preview what committed.
fn create(
    store: &AlfonsoCoreStore,
    caller: &WakeCaller,
    request: CreateRequest,
) -> Result<Value, WakeOpError> {
    let prepared = prepare_create(store, caller, request.plan, now_ms())?;
    let committed = store
        .commit_wake_plan(&prepared.input)
        .map_err(store_error)?;
    Ok(committed_reply(&committed, &prepared.explanation))
}

// ── dispatch ────────────────────────────────────────────────────────────────

/// Route one `wake.*` op. `params` must already carry the transport-stamped
/// caller identity (see the dispatch loop in `main.rs`); the stamp is taken
/// out before decoding so request structs stay `deny_unknown_fields`.
pub fn dispatch(
    method: &str,
    mut params: Value,
    store: &AlfonsoCoreStore,
) -> Result<Value, WakeOpError> {
    let stamp = take_caller_stamp(&mut params);
    let caller = classify_caller(store, &stamp);
    match method {
        OP_POLICY_SET => policy_set(store, &caller, decode(params, OP_POLICY_SET)?),
        OP_POLICY_DELETE => policy_delete(store, &caller, decode(params, OP_POLICY_DELETE)?),
        OP_POLICY_LIST => policy_list(store, decode(params, OP_POLICY_LIST)?),
        OP_EFFECTIVE => effective(store, decode(params, OP_EFFECTIVE)?),
        OP_SCHEDULE_SET => schedule_set(store, &caller, decode(params, OP_SCHEDULE_SET)?),
        OP_SCHEDULE_DELETE => schedule_delete(store, &caller, decode(params, OP_SCHEDULE_DELETE)?),
        OP_SCHEDULE_LIST => schedule_list(store, decode(params, OP_SCHEDULE_LIST)?),
        OP_FIRES_LIST => fires_list(store, decode(params, OP_FIRES_LIST)?),
        OP_FIRE_ACK => fire_ack(store, decode(params, OP_FIRE_ACK)?),
        OP_CREATE => create(store, &caller, decode(params, OP_CREATE)?),
        _ => Err(WakeOpError::new(
            "unknown_method",
            format!("unknown method '{method}'"),
        )),
    }
}

#[cfg(test)]
pub mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core_store::dev_descriptor;
    use prefrontal_core_store::wake_delivery::CreateWakeFireInput;
    use prefrontal_core_store::wake_policy::RESOLUTION_MOST_SPECIFIC_WINS;
    use rusqlite::Connection;

    use super::*;

    static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

    fn fresh_store() -> (AlfonsoCoreStore, std::path::PathBuf) {
        let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
        let scratch = prefrontal_test_support::ScratchDir::new("prefrontal-wake-ops");
        let path = scratch.path().join("wake.sqlite");
        let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            &format!("wake-ops-test-{}-{serial}", std::process::id()),
            path.to_string_lossy().to_string(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        Connection::open(&path)
            .unwrap()
            .execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
                 VALUES ('machine-local','local','local')",
                [],
            )
            .unwrap();
        (store, path)
    }

    /// Create a live registry agent whose residence session is `session`, so
    /// the caller-identity classifier can resolve it from a transport stamp.
    fn create_agent(
        store: &AlfonsoCoreStore,
        name: &str,
        session: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
    ) -> String {
        let role = if project_id.is_some() {
            AgentRole::Head
        } else if workspace_id.is_some() {
            AgentRole::WorkspaceHead
        } else {
            AgentRole::Assistant
        };
        let address_json = prefrontal_core::rfc8785::canonical_json(&json!({
            "version": 1,
            "server": "server-1",
            "session": session,
        }))
        .unwrap();
        store
            .create_agent_row(&CreateAgentRow {
                name: name.to_owned(),
                tag: "wake test agent".to_owned(),
                role,
                project_id: project_id.map(str::to_owned),
                workspace_id: workspace_id.map(str::to_owned),
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: "machine-local".to_owned(),
                    harness: ResidenceHarness::OpenCode,
                    address_json,
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id
    }

    fn seed_primary_head(store: &AlfonsoCoreStore, session: &str) {
        store
            .seed_board_boot_agent_for_tests("agent_operator", session, AgentRole::Head)
            .unwrap();
    }

    fn seed_project_hiree(store: &AlfonsoCoreStore) {
        let agent = create_agent(
            store,
            "Project Writer",
            "session-agent",
            Some("project-1"),
            None,
        );
        store
            .with_board_write_for_test(|conn| {
                conn.execute("UPDATE agent SET role='hiree' WHERE agent_id=?1", [agent])
            })
            .unwrap();
    }

    fn caller_params(harness: &str, session: &str, body: Value) -> Value {
        let mut object = body.as_object().unwrap().clone();
        object.insert("callerHarness".to_owned(), json!(harness));
        object.insert("callerSession".to_owned(), json!(session));
        Value::Object(object)
    }

    fn seed_policy(store: &AlfonsoCoreStore, body: Value) -> Value {
        dispatch(OP_POLICY_SET, body, store).expect("seed policy row")
    }

    /// AUTHORITY: a non-primary caller (a live registry agent) writing a
    /// project-scope row is refused, and a caller with no identity at all is
    /// refused fail-closed.
    /// A schedule authored by a primary is stamped with the primary's agent, so
    /// it follows the agent to a new residence instead of dying with the
    /// session. A session with no live agent keeps the session form.
    #[test]
    fn schedule_author_is_the_primary_s_agent_when_one_resolves() {
        let (store, _root) = fresh_store();
        let head = create_agent(&store, "Head", "head-session", Some("pj-head"), None);
        assert_eq!(
            schedule_author_stamp(
                &store,
                &WakeCaller::Primary {
                    session: "head-session".into()
                }
            ),
            format!("agent:{head}")
        );
        assert_eq!(
            schedule_author_stamp(
                &store,
                &WakeCaller::Primary {
                    session: "unregistered-session".into()
                }
            ),
            "user:unregistered-session"
        );
    }
    #[test]
    fn non_primary_caller_writing_project_scope_is_refused() {
        let (store, _path) = fresh_store();
        seed_project_hiree(&store);

        let request = json!({
            "scope_kind": "project",
            "scope_key": "project-1",
            "source_kind": "schedule",
            "urgency_action": "wake",
        });
        let error = dispatch(
            OP_POLICY_SET,
            caller_params("opencode", "session-agent", request.clone()),
            &store,
        )
        .expect_err("agent caller cannot write project scope");
        assert_eq!(error.code, "unauthorized");

        // Same request with no caller identity at all: fail closed.
        let error = dispatch(OP_POLICY_SET, request, &store)
            .expect_err("unauthenticated caller cannot write policy");
        assert_eq!(error.code, "unauthorized");
    }

    /// AUTHORITY: an agent writing `scope_kind='agent'` with SOMEONE ELSE's
    /// agent id is refused fail-closed.
    #[test]
    fn agent_caller_writing_another_agent_scope_is_refused() {
        let (store, _path) = fresh_store();
        let _self = create_agent(&store, "Self Agent", "session-self", None, None);
        let other = create_agent(&store, "Other Agent", "session-other", None, None);

        let request = json!({
            "scope_kind": "agent",
            "scope_key": other,
            "source_kind": "external_event",
            "urgency_action": "silent",
        });
        let error = dispatch(
            OP_POLICY_SET,
            caller_params("opencode", "session-self", request),
            &store,
        )
        .expect_err("agent cannot write another agent's scope");
        assert_eq!(error.code, "unauthorized");
    }

    #[test]
    fn idleness_is_no_longer_a_wake_policy_or_plan_input() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        for (operation, params) in [
            (
                OP_POLICY_SET,
                caller_params(
                    "opencode",
                    "operator",
                    json!({
                        "scope_kind": "global", "source_kind": "idleness", "urgency_action": "wake"
                    }),
                ),
            ),
            (OP_POLICY_LIST, json!({ "source_kind": "idleness" })),
            (
                OP_EFFECTIVE,
                json!({ "agent_id": "unused", "source_kind": "idleness" }),
            ),
        ] {
            assert_eq!(
                dispatch(operation, params, &store).unwrap_err().code,
                "invalid_request"
            );
        }
        assert!(serde_json::from_value::<WakePlanSourceKind>(json!("idleness")).is_err());
    }

    #[test]
    fn primary_caller_writes_every_scope_and_agent_writes_own() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let agent_id = create_agent(&store, "Self Agent", "session-self", None, None);

        for (kind, key) in [
            ("global", json!(null)),
            ("workspace", json!("workspace-1")),
            ("project", json!("project-1")),
        ] {
            let reply = dispatch(
                OP_POLICY_SET,
                caller_params(
                    "opencode",
                    "operator",
                    json!({
                        "scope_kind": kind,
                        "scope_key": key,
                        "source_kind": "external_event",
                        "urgency_action": "piggyback",
                    }),
                ),
                &store,
            )
            .unwrap_or_else(|error| panic!("primary may write {kind}: {error:?}"));
            assert_eq!(
                reply.pointer("/policy/created_by").and_then(Value::as_str),
                Some("user:operator")
            );
        }

        // The agent writes its own scope successfully.
        let reply = dispatch(
            OP_POLICY_SET,
            caller_params(
                "opencode",
                "session-self",
                json!({
                    "scope_kind": "agent",
                    "scope_key": agent_id,
                    "source_kind": "external_event",
                    "urgency_action": "wake",
                }),
            ),
            &store,
        )
        .expect("agent writes its own scope");
        assert_eq!(
            reply.pointer("/policy/created_by").and_then(Value::as_str),
            Some(format!("agent:{agent_id}").as_str())
        );
    }

    #[test]
    fn policy_delete_authority_matches_set() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let agent_id = create_agent(&store, "Self Agent", "session-self", None, None);

        let reply = dispatch(
            OP_POLICY_SET,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "project",
                    "scope_key": "project-1",
                    "source_kind": "schedule",
                }),
            ),
            &store,
        )
        .unwrap();
        let policy_id = reply
            .pointer("/policy/policy_id")
            .and_then(Value::as_str)
            .unwrap()
            .to_owned();

        let error = dispatch(
            OP_POLICY_DELETE,
            caller_params(
                "opencode",
                "session-self",
                json!({ "policy_id": policy_id }),
            ),
            &store,
        )
        .expect_err("agent cannot delete a project-scope policy");
        assert_eq!(error.code, "unauthorized");

        dispatch(
            OP_POLICY_DELETE,
            caller_params("opencode", "operator", json!({ "policy_id": policy_id })),
            &store,
        )
        .expect("primary deletes the policy");

        let error = dispatch(
            OP_POLICY_DELETE,
            caller_params("opencode", "operator", json!({ "policy_id": policy_id })),
            &store,
        )
        .expect_err("second delete reports unknown policy");
        assert_eq!(error.code, "unknown_policy");
        let _ = agent_id;
    }

    /// PROVENANCE: wake.effective names the winning scope per field. The
    /// urgency field is won at the project rung while min_interval is
    /// inherited from the global rung; the reply carries both provenances.
    #[test]
    fn effective_names_winning_scope_per_field() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let agent_id = create_agent(
            &store,
            "Head Agent",
            "session-head",
            Some("project-1"),
            None,
        );

        seed_policy(
            &store,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "global",
                    "source_kind": "schedule",
                    "urgency_action": "piggyback",
                    "min_interval_ms": 60_000,
                }),
            ),
        );
        seed_policy(
            &store,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "project",
                    "scope_key": "project-1",
                    "source_kind": "schedule",
                    "urgency_action": "wake",
                }),
            ),
        );

        let reply = dispatch(
            OP_EFFECTIVE,
            json!({ "agent_id": agent_id, "source_kind": "schedule" }),
            &store,
        )
        .expect("effective resolves");

        assert_eq!(
            reply
                .pointer("/fields/urgency_action/value")
                .and_then(Value::as_str),
            Some("wake")
        );
        assert_eq!(
            reply
                .pointer("/fields/urgency_action/winning_scope/kind")
                .and_then(Value::as_str),
            Some("project"),
            "urgency is won at the project rung"
        );
        assert_eq!(
            reply
                .pointer("/fields/urgency_action/winning_scope/key")
                .and_then(Value::as_str),
            Some("project-1")
        );
        assert_eq!(
            reply
                .pointer("/fields/min_interval_ms/value")
                .and_then(Value::as_i64),
            Some(60_000)
        );
        assert_eq!(
            reply
                .pointer("/fields/min_interval_ms/winning_scope/kind")
                .and_then(Value::as_str),
            Some("global"),
            "min_interval is inherited from the global rung"
        );
        // The ladder itself is on the wire: agent -> project -> global.
        let chain = reply.get("scope_chain").and_then(Value::as_array).unwrap();
        let kinds: Vec<&str> = chain
            .iter()
            .map(|rung| rung.get("kind").and_then(Value::as_str).unwrap())
            .collect();
        assert_eq!(kinds, vec!["agent", "project", "global"]);
    }

    /// The workspace rung is the workspace the head's project is placed in.
    /// Live heads store their own project id as workspace_id, so a workspace
    /// policy keyed by that value must not apply, and the placed workspace's
    /// policy must.
    #[test]
    fn effective_workspace_rung_follows_project_placement() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let agent_id = create_agent(
            &store,
            "Placed Head",
            "session-placed",
            Some("project-1"),
            Some("project-1"),
        );
        store
            .replace_agent_placement(
                &prefrontal_core_store::agent_identity_replica::PlacementSnapshot {
                    watermark: "1".into(),
                    last_success_ms: 1,
                    lag_ms: 0,
                    projects: vec![prefrontal_core_store::agent_identity_replica::Placement {
                        rootless: false,
                        project_id: "project-1".into(),
                        workspace_id: Some("ws-real".into()),
                        roots: vec!["/project-1".into()],
                    }],
                },
            )
            .unwrap();
        for (key, action) in [("project-1", "wake"), ("ws-real", "silent")] {
            seed_policy(
                &store,
                caller_params(
                    "opencode",
                    "operator",
                    json!({
                        "scope_kind": "workspace",
                        "scope_key": key,
                        "source_kind": "schedule",
                        "urgency_action": action,
                    }),
                ),
            );
        }

        let reply = dispatch(
            OP_EFFECTIVE,
            json!({ "agent_id": agent_id, "source_kind": "schedule" }),
            &store,
        )
        .expect("effective resolves");

        assert_eq!(
            reply
                .pointer("/fields/urgency_action/value")
                .and_then(Value::as_str),
            Some("silent"),
            "the placed workspace's policy applies, not one keyed by the project id"
        );
        assert_eq!(
            reply
                .pointer("/fields/urgency_action/winning_scope/key")
                .and_then(Value::as_str),
            Some("ws-real")
        );
        let chain = reply.get("scope_chain").and_then(Value::as_array).unwrap();
        let rungs: Vec<(&str, &str)> = chain
            .iter()
            .map(|rung| {
                (
                    rung.get("kind").and_then(Value::as_str).unwrap(),
                    rung.get("key").and_then(Value::as_str).unwrap(),
                )
            })
            .collect();
        assert_eq!(
            rungs,
            vec![
                ("agent", agent_id.as_str()),
                ("project", "project-1"),
                ("workspace", "ws-real"),
                ("global", ""),
            ]
        );
    }

    #[test]
    fn policy_set_omission_inherits_break_through_and_explicit_false_overrides() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let agent_id = create_agent(&store, "Break Agent", "session-break", None, None);

        seed_policy(
            &store,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "global",
                    "source_kind": "schedule",
                    "break_through": true,
                }),
            ),
        );
        seed_policy(
            &store,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "agent",
                    "scope_key": agent_id,
                    "source_kind": "schedule",
                    "min_interval_ms": 5_000,
                }),
            ),
        );

        let inherited = dispatch(
            OP_EFFECTIVE,
            json!({ "agent_id": agent_id, "source_kind": "schedule" }),
            &store,
        )
        .expect("omitted break_through inherits");
        assert_eq!(
            inherited
                .pointer("/fields/break_through/value")
                .and_then(Value::as_bool),
            Some(true)
        );
        assert_eq!(
            inherited
                .pointer("/fields/break_through/winning_scope/kind")
                .and_then(Value::as_str),
            Some("global")
        );

        seed_policy(
            &store,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "agent",
                    "scope_key": agent_id,
                    "source_kind": "schedule",
                    "min_interval_ms": 5_000,
                    "break_through": false,
                }),
            ),
        );
        let overridden = dispatch(
            OP_EFFECTIVE,
            json!({ "agent_id": agent_id, "source_kind": "schedule" }),
            &store,
        )
        .expect("explicit false overrides");
        assert_eq!(
            overridden
                .pointer("/fields/break_through/value")
                .and_then(Value::as_bool),
            Some(false)
        );
        assert_eq!(
            overridden
                .pointer("/fields/break_through/winning_scope/kind")
                .and_then(Value::as_str),
            Some("agent")
        );
    }

    /// PINNED LITERAL: every field of the effective reply carries
    /// resolution: "most_specific_wins" verbatim. The MCP-router contract
    /// uses the same field name with a different literal, so renderers match
    /// on this exact string.
    #[test]
    fn effective_reply_carries_most_specific_wins_verbatim() {
        let (store, _path) = fresh_store();
        let agent_id = create_agent(&store, "Plain Agent", "session-plain", None, None);

        let reply = dispatch(
            OP_EFFECTIVE,
            json!({ "agent_id": agent_id, "source_kind": "external_event" }),
            &store,
        )
        .expect("effective resolves even with no rows");

        let fields = reply.get("fields").and_then(Value::as_object).unwrap();
        assert_eq!(fields.len(), 7);
        for (name, field) in fields {
            assert_eq!(
                field.get("resolution").and_then(Value::as_str),
                Some(RESOLUTION_MOST_SPECIFIC_WINS),
                "field {name} must carry the pinned discriminator literal"
            );
            assert_eq!(
                field.get("resolution").and_then(Value::as_str),
                Some("most_specific_wins"),
                "the literal is spelled out so a rename of the constant cannot silently change the wire"
            );
        }
    }

    #[test]
    fn policy_set_overrides_external_event_debounce_fields_at_project_scope() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let agent_id = create_agent(
            &store,
            "Project Agent",
            "session-project",
            Some("project-1"),
            None,
        );
        let reply = dispatch(
            OP_POLICY_SET,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "project",
                    "scope_key": "project-1",
                    "source_kind": "external_event",
                    "debounce_ms": 5_000,
                    "debounce_cap_ms": 9_000,
                }),
            ),
            &store,
        )
        .expect("project cadence override accepted");
        assert_eq!(
            reply.pointer("/policy/debounce_ms").and_then(Value::as_i64),
            Some(5_000)
        );
        assert_eq!(
            reply
                .pointer("/policy/debounce_cap_ms")
                .and_then(Value::as_i64),
            Some(9_000)
        );

        let effective = dispatch(
            OP_EFFECTIVE,
            json!({ "agent_id": agent_id, "source_kind": "external_event" }),
            &store,
        )
        .expect("effective cadence resolves");
        assert_eq!(
            effective
                .pointer("/fields/debounce_ms/value")
                .and_then(Value::as_i64),
            Some(5_000)
        );
        assert_eq!(
            effective
                .pointer("/fields/debounce_cap_ms/winning_scope/kind")
                .and_then(Value::as_str),
            Some("project")
        );
    }

    #[test]
    fn effective_unknown_agent_refused() {
        let (store, _path) = fresh_store();
        let error = dispatch(
            OP_EFFECTIVE,
            json!({ "agent_id": "ag_missing", "source_kind": "schedule" }),
            &store,
        )
        .expect_err("unknown agent refused");
        assert_eq!(error.code, "unknown_agent");
    }

    #[test]
    fn policy_set_rejects_quiet_window_without_zone_on_the_wire() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let error = dispatch(
            OP_POLICY_SET,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "global",
                    "source_kind": "external_event",
                    "quiet_start_local": "22:00",
                    "quiet_end_local": "07:00",
                }),
            ),
            &store,
        )
        .expect_err("quiet window without a zone refused");
        assert_eq!(error.code, "invalid_request");
    }

    #[test]
    fn policy_set_rejects_a_zone_unknown_to_this_build_and_names_it() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let error = dispatch(
            OP_POLICY_SET,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "global",
                    "source_kind": "external_event",
                    "quiet_start_local": "22:00",
                    "quiet_end_local": "07:00",
                    "quiet_zone": "Not/AZone",
                }),
            ),
            &store,
        )
        .expect_err("unparseable quiet zone refused");
        assert_eq!(error.code, "invalid_request");
        assert!(error.message.contains("Not/AZone"));
    }

    #[test]
    fn schedule_set_agent_authority_rules() {
        let (store, _path) = fresh_store();
        let agent_id = create_agent(&store, "Scheduler", "session-scheduler", None, None);

        // one_shot=false is refused for an agent caller.
        let error = dispatch(
            OP_SCHEDULE_SET,
            caller_params(
                "opencode",
                "session-scheduler",
                json!({
                    "scope_kind": "agent",
                    "scope_key": agent_id,
                    "when_kind": "instant",
                    "when_expr": "2026-08-15T09:00:00Z",
                    "payload_kind": "wake_prompt",
                    "payload": { "prompt": "check the build" },
                    "one_shot": false,
                }),
            ),
            &store,
        )
        .expect_err("agent schedule must be one-shot");
        assert_eq!(error.code, "invalid_request");

        // cron is refused for an agent caller even as a one-shot.
        let error = dispatch(
            OP_SCHEDULE_SET,
            caller_params(
                "opencode",
                "session-scheduler",
                json!({
                    "scope_kind": "agent",
                    "scope_key": agent_id,
                    "when_kind": "cron",
                    "when_expr": "0 9 * * *",
                    "payload_kind": "wake_prompt",
                    "payload": { "prompt": "daily" },
                    "one_shot": true,
                }),
            ),
            &store,
        )
        .expect_err("agent cron refused");
        assert_eq!(error.code, "invalid_request");

        // mint_work_allowed is a user flag: agent-granted is refused.
        let error = dispatch(
            OP_SCHEDULE_SET,
            caller_params(
                "opencode",
                "session-scheduler",
                json!({
                    "scope_kind": "agent",
                    "scope_key": agent_id,
                    "when_kind": "instant",
                    "when_expr": "2026-08-15T09:00:00Z",
                    "payload_kind": "mint_work",
                    "payload": { "title": "nightly" },
                    "one_shot": true,
                    "mint_work_allowed": true,
                }),
            ),
            &store,
        )
        .expect_err("agent cannot grant mint_work_allowed");
        assert_eq!(error.code, "invalid_request");

        // The admissible shape lands with created_by_kind stamped from the
        // caller identity, not from the request.
        let reply = dispatch(
            OP_SCHEDULE_SET,
            caller_params(
                "opencode",
                "session-scheduler",
                json!({
                    "scope_kind": "agent",
                    "scope_key": agent_id,
                    "when_kind": "instant",
                    "when_expr": "2026-08-15T09:00:00Z",
                    "payload_kind": "wake_prompt",
                    "payload": { "prompt": "check the build" },
                    "one_shot": true,
                }),
            ),
            &store,
        )
        .expect("agent one-shot accepted");
        assert_eq!(
            reply
                .pointer("/schedule/created_by_kind")
                .and_then(Value::as_str),
            Some("agent")
        );
        assert_eq!(
            reply.pointer("/schedule/one_shot").and_then(Value::as_bool),
            Some(true)
        );
    }

    /// A schedule carrying a condition must be refused, not stored. The driver's due
    /// path never reads `condition_ref` - it goes from the cron occurrence straight to
    /// enqueueing a fire - while the projection echoes the field back and the plan
    /// description renders `condition=<ref>`. Accepting one therefore promises a
    /// conditional wake and delivers an unconditional one, with nothing reporting the
    /// difference. The control below is the same request without the condition.
    /// A cron the parser accepts but the calendar never matches (February 31)
    /// must be refused at authoring. Stored, it cost every recovery pass an
    /// eight-year search (about 175 ms) before any wake could be delivered, and the
    /// pass never remembered the failure. The control is a valid expression on the
    /// same request, which is stored.
    #[test]
    fn schedule_set_refuses_a_cron_that_can_never_fire() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let request = |expr: &str| {
            json!({
                "scope_kind": "global",
                "when_kind": "cron",
                "when_expr": expr,
                "payload_kind": "mint_work",
                "payload": { "title": "never", "prompt": "never" },
                "mint_work_allowed": true,
            })
        };
        let error = dispatch(
            OP_SCHEDULE_SET,
            caller_params("opencode", "operator", request("0 0 31 2 *")),
            &store,
        )
        .expect_err("an impossible cron must be refused");
        let message = format!("{error:?}");
        assert!(
            message.contains("cannot be armed"),
            "refusal must name the reason, said {message}"
        );
        let listed = dispatch(
            OP_SCHEDULE_LIST,
            caller_params("opencode", "operator", json!({ "scope_kind": "global" })),
            &store,
        )
        .expect("list");
        assert_eq!(
            listed
                .pointer("/schedules")
                .and_then(Value::as_array)
                .map(Vec::len),
            Some(0),
            "nothing stored"
        );

        dispatch(
            OP_SCHEDULE_SET,
            caller_params("opencode", "operator", request("0 9 * * *")),
            &store,
        )
        .expect("a valid cron is stored");
    }

    #[test]
    fn schedule_set_refuses_unfireable_instants_intervals_and_payloads() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let request = |kind: &str, expr: &str, payload: Value| {
            json!({
                "scope_kind": "global", "when_kind": kind, "when_expr": expr,
                "payload_kind": "wake_prompt", "payload": payload, "one_shot": true,
            })
        };
        for (kind, expr, payload) in [
            (
                "instant",
                "2027-02-29T09:00:00Z",
                json!({"prompt": "check in"}),
            ),
            (
                "instant",
                "2027-04-31T09:00:00Z",
                json!({"prompt": "check in"}),
            ),
            (
                "instant",
                "1969-12-31T23:59:59Z",
                json!({"prompt": "check in"}),
            ),
            (
                "interval",
                "18446744073709551615",
                json!({"prompt": "check in"}),
            ),
            (
                "interval",
                "9223372036854775807",
                json!({"prompt": "check in"}),
            ),
            ("instant", "2027-03-01T09:00:00Z", json!({})),
            ("instant", "2027-03-01T09:00:00Z", json!({"prompt": "  "})),
            ("instant", "2027-03-01T09:00:00Z", json!({"prompt": 1})),
        ] {
            let result = dispatch(
                OP_SCHEDULE_SET,
                caller_params("opencode", "operator", request(kind, expr, payload)),
                &store,
            );
            assert!(
                result.is_err(),
                "unfireable {kind} {expr} accepted: {result:?}"
            );
        }
        dispatch(
            OP_SCHEDULE_SET,
            caller_params(
                "opencode",
                "operator",
                request(
                    "instant",
                    "2027-03-01T09:00:00Z",
                    json!({"prompt": "check in"}),
                ),
            ),
            &store,
        )
        .expect("valid schedule");
    }

    /// Repro: `wake.schedule_set` stores a recurring interval of 60 ms (a person's
    /// "every 60 seconds" written without the unit); nothing sets a floor.
    #[test]
    fn schedule_set_refuses_a_recurring_interval_shorter_than_a_minute() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let result = dispatch(
            OP_SCHEDULE_SET,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "global", "when_kind": "interval", "when_expr": "60",
                    "payload_kind": "wake_prompt", "payload": {"prompt": "check in"},
                    "one_shot": false,
                }),
            ),
            &store,
        );
        assert!(
            result.is_err(),
            "a recurring 60 ms interval was stored: {result:?}"
        );
    }

    /// The recurring interval floor refuses 59,999 ms with the unit-naming
    /// text (and no "can never fire" prefix, since it could fire, just too
    /// often), accepts exactly one minute, and leaves one-shot intervals
    /// alone.
    #[test]
    fn schedule_set_enforces_the_recurring_interval_floor() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let request = |expr: &str, one_shot: bool| {
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "global", "when_kind": "interval", "when_expr": expr,
                    "payload_kind": "wake_prompt", "payload": {"prompt": "check in"},
                    "one_shot": one_shot,
                }),
            )
        };
        let error = dispatch(OP_SCHEDULE_SET, request("59999", false), &store)
            .expect_err("a recurring 59,999 ms interval must be refused");
        assert_eq!(
            error.message,
            "wake.schedule_set: the interval is in milliseconds and must be at least 60000 (one minute)",
            "unexpected refusal text: {error:?}"
        );
        dispatch(OP_SCHEDULE_SET, request("60000", false), &store)
            .expect("a recurring 60,000 ms interval is accepted");
        dispatch(OP_SCHEDULE_SET, request("60", true), &store)
            .expect("a one-shot 60 ms interval stays valid");
    }

    #[test]
    fn schedule_set_refuses_unknown_zone_and_lists_named_zone() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let request = |tz: &str| {
            json!({
                "scope_kind": "global", "when_kind": "cron", "when_expr": "0 9 * * *",
                "tz": tz, "payload_kind": "wake_prompt", "payload": {"prompt": "check"}
            })
        };
        let error = dispatch(
            OP_SCHEDULE_SET,
            caller_params("opencode", "operator", request("Mars/Olympus")),
            &store,
        )
        .unwrap_err();
        assert!(format!("{error:?}").contains("Mars/Olympus"));
        let created = dispatch(
            OP_SCHEDULE_SET,
            caller_params("opencode", "operator", request("Europe/Madrid")),
            &store,
        )
        .unwrap();
        assert_eq!(
            created.pointer("/schedule/tz").and_then(Value::as_str),
            Some("Europe/Madrid")
        );
        let listed = dispatch(OP_SCHEDULE_LIST, json!({}), &store).unwrap();
        assert_eq!(
            listed.pointer("/schedules/0/tz").and_then(Value::as_str),
            Some("Europe/Madrid")
        );
    }

    #[test]
    fn schedule_set_refuses_a_condition_the_driver_never_evaluates() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let _agent_id = create_agent(&store, "Scheduler", "session-scheduler", None, None);

        let conditional = json!({
            "scope_kind": "global",
            "when_kind": "cron",
            "when_expr": "0 9 * * *",
            "condition_ref": "cond_disk_low",
            "payload_kind": "mint_work",
            "payload": { "title": "morning sweep", "prompt": "sweep" },
            "mint_work_allowed": true,
        });
        let error = dispatch(
            OP_SCHEDULE_SET,
            caller_params("opencode", "operator", conditional),
            &store,
        )
        .expect_err("a schedule condition nothing evaluates must be refused");
        let message = format!("{error:?}");
        assert!(
            message.contains("a schedule can't depend on a condition"),
            "refusal must name the reason, said {message}"
        );

        // Nothing was stored: a refused schedule must not fire on its cron.
        let listed = dispatch(
            OP_SCHEDULE_LIST,
            caller_params("opencode", "operator", json!({ "scope_kind": "global" })),
            &store,
        )
        .expect("list accepted");
        let rows = listed
            .pointer("/schedules")
            .and_then(Value::as_array)
            .map(Vec::len)
            .unwrap_or_default();
        assert_eq!(rows, 0, "the refused schedule must not have been created");

        // Control: the identical request without the condition is still accepted, so
        // the guard refuses the condition rather than the shape around it.
        dispatch(
            OP_SCHEDULE_SET,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "global",
                    "when_kind": "cron",
                    "when_expr": "0 9 * * *",
                    "payload_kind": "mint_work",
                    "payload": { "title": "morning sweep", "prompt": "sweep" },
                    "mint_work_allowed": true,
                }),
            ),
            &store,
        )
        .expect("the same schedule without a condition is accepted");
    }

    #[test]
    fn schedule_set_list_delete_round_trip() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let agent_id = create_agent(&store, "Scheduler", "session-scheduler", None, None);

        let reply = dispatch(
            OP_SCHEDULE_SET,
            caller_params(
                "opencode",
                "operator",
                json!({
                    "scope_kind": "global",
                    "when_kind": "cron",
                    "when_expr": "0 9 * * *",
                    "payload_kind": "mint_work",
                    "payload": { "title": "morning sweep", "prompt": "sweep" },
                    "mint_work_allowed": true,
                }),
            ),
            &store,
        )
        .expect("user cron accepted");
        let schedule_id = reply
            .pointer("/schedule/schedule_id")
            .and_then(Value::as_str)
            .unwrap()
            .to_owned();
        assert_eq!(
            reply
                .pointer("/schedule/created_by_kind")
                .and_then(Value::as_str),
            Some("user")
        );
        assert_eq!(
            reply
                .pointer("/schedule/mint_work_allowed")
                .and_then(Value::as_bool),
            Some(true)
        );

        let list = dispatch(
            OP_SCHEDULE_LIST,
            json!({ "created_by_kind": "user" }),
            &store,
        )
        .unwrap();
        assert_eq!(
            list.get("schedules")
                .and_then(Value::as_array)
                .unwrap()
                .len(),
            1
        );

        // The agent cannot delete the user's schedule.
        let error = dispatch(
            OP_SCHEDULE_DELETE,
            caller_params(
                "opencode",
                "session-scheduler",
                json!({ "schedule_id": schedule_id }),
            ),
            &store,
        )
        .expect_err("agent cannot delete a global schedule");
        assert_eq!(error.code, "unauthorized");

        dispatch(
            OP_SCHEDULE_DELETE,
            caller_params(
                "opencode",
                "operator",
                json!({ "schedule_id": schedule_id }),
            ),
            &store,
        )
        .expect("primary deletes the schedule");
        let list = dispatch(OP_SCHEDULE_LIST, json!({}), &store).unwrap();
        assert!(list
            .get("schedules")
            .and_then(Value::as_array)
            .unwrap()
            .is_empty());
        let _ = agent_id;
    }

    #[test]
    fn policy_list_filters_by_scope_and_source() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        for body in [
            json!({ "scope_kind": "global", "source_kind": "schedule", "urgency_action": "wake" }),
            json!({ "scope_kind": "global", "source_kind": "external_event", "urgency_action": "silent" }),
            json!({ "scope_kind": "project", "scope_key": "project-1", "source_kind": "schedule" }),
        ] {
            seed_policy(&store, caller_params("opencode", "operator", body));
        }
        let reply = dispatch(OP_POLICY_LIST, json!({ "source_kind": "schedule" }), &store).unwrap();
        assert_eq!(
            reply
                .get("policies")
                .and_then(Value::as_array)
                .unwrap()
                .len(),
            2
        );
        let reply = dispatch(
            OP_POLICY_LIST,
            json!({ "scope_kind": "project", "scope_key": "project-1" }),
            &store,
        )
        .unwrap();
        assert_eq!(
            reply
                .get("policies")
                .and_then(Value::as_array)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn fires_list_and_ack_round_trip_with_camel_case_wire() {
        let (store, _) = fresh_store();
        let agent_id = create_agent(&store, "Head", "head-session", Some("project-1"), None);
        let fire = store
            .enqueue_wake_fire(&CreateWakeFireInput {
                episode_key: None,
                origin_flow_id: None,
                origin_flow_version: None,
                claimed_kind: None,
                requested_action: None,
                action_cap: None,
                agent_id: agent_id.clone(),
                source_kind: WakeSourceKind::ExternalEvent,
                source_key: "subscription-1".to_owned(),
                input_key: "event-1".to_owned(),
                user_prose: "A project event is ready.".to_owned(),
                machine_value: json!({"title":"Release"}),
                delivery_directory: None,
                delivery_action: UrgencyAction::Piggyback,
                due_at: 10,
                created_at: 10,
            })
            .unwrap();
        store
            .record_wake_delivery_skips(
                &[
                    prefrontal_core_store::wake_delivery::RecordWakeDeliverySkipInput {
                        fire_id: fire.fire_id.clone(),
                        reason: "no-provider".to_owned(),
                    },
                ],
                20,
            )
            .unwrap();
        let reply = dispatch(
            OP_FIRES_LIST,
            json!({"agentId": agent_id, "sinceMs": 100}),
            &store,
        )
        .unwrap();
        assert_eq!(reply["fires"][0]["fireId"], fire.fire_id);
        assert_eq!(reply["fires"][0]["status"], "pending");
        assert_eq!(reply["fires"][0]["lastDeliverySkipReason"], "no-provider");
        assert_eq!(reply["fires"][0]["lastDeliverySkipAt"], 20);

        let first = dispatch(OP_FIRE_ACK, json!({"fireId": fire.fire_id.clone()}), &store).unwrap();
        assert_eq!(first["acked"], true);
        assert_eq!(first["alreadyAcked"], false);
        let second = dispatch(OP_FIRE_ACK, json!({"fireId": fire.fire_id}), &store).unwrap();
        assert_eq!(second["alreadyAcked"], true);
    }

    #[test]
    fn fires_list_renders_delivery_auto_ack_timestamps() {
        let (store, _) = fresh_store();
        let agent_id = create_agent(&store, "Head", "head-session", Some("project-1"), None);
        let fire = store
            .enqueue_wake_fire(&CreateWakeFireInput {
                episode_key: None,
                origin_flow_id: None,
                origin_flow_version: None,
                claimed_kind: None,
                requested_action: None,
                action_cap: None,
                agent_id: agent_id.clone(),
                source_kind: WakeSourceKind::ExternalEvent,
                source_key: "subscription-1".to_owned(),
                input_key: "event-1".to_owned(),
                user_prose: "A project event is ready.".to_owned(),
                machine_value: json!({"title": "Release"}),
                delivery_directory: None,
                delivery_action: UrgencyAction::Piggyback,
                due_at: 10,
                created_at: 10,
            })
            .unwrap();
        let hash = "c".repeat(64);
        store
            .mark_wake_fires_delivered(
                std::slice::from_ref(&fire.fire_id),
                "wake-effect-list",
                &hash,
                25,
            )
            .unwrap();
        let reply = dispatch(OP_FIRES_LIST, json!({"agentId": agent_id}), &store).unwrap();
        assert_eq!(reply["fires"][0]["status"], "delivered");
        assert_eq!(reply["fires"][0]["deliveredAt"], 25);
        assert_eq!(reply["fires"][0]["ackedAt"], 25);
    }

    #[test]
    fn manifest_operations_carry_exact_wire_names_and_kinds() {
        let advertised = operations();
        assert_eq!(advertised.len(), OPERATIONS.len());
        for (name, kind) in OPERATIONS {
            let operation = advertised
                .iter()
                .find(|operation| operation.name == name)
                .unwrap_or_else(|| panic!("{name} missing from operations()"));
            assert_eq!(operation.kind, kind, "{name} kind drifted");
        }
        assert!(handles(OP_EFFECTIVE));
        assert!(!handles("wake.unknown"));
    }

    // ── wake.create ──────────────────────────────────────────────────────────────

    /// The mocked lane reply: what the wake-author lane hands back for a
    /// one-shot reminder ask. Kept as wire JSON so the test walks the same
    /// bytes a real reply would.
    pub fn lane_reply_schedule_plan() -> String {
        json!({
            "intent_prose": "remind me to check the build at nine tomorrow",
            "plan_kind": "schedule",
            "policy_row": { "source_kind": "schedule", "urgency_action": "wake" },
            "schedule": {
                "when_kind": "instant",
                "when_expr": "2026-08-16T09:00:00Z",
                "payload_kind": "wake_prompt",
                "payload": { "prompt": "check the build" },
                "one_shot": true,
            },
            "explanation": "I will wake you tomorrow at nine to check the build.",
        })
        .to_string()
    }

    #[test]
    fn create_refuses_unarmable_schedules_without_committing_policy_or_schedule() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let original_policies = dispatch(OP_POLICY_LIST, json!({}), &store).unwrap();
        let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        plan["schedule"]["when_kind"] = json!("cron");
        plan["schedule"]["when_expr"] = json!("0 9 * * *");
        plan["schedule"]["tz"] = json!("Europe/Madrid");
        plan["schedule"]["one_shot"] = json!(false);
        let mut impossible = plan.clone();
        impossible["schedule"]["when_expr"] = json!("0 0 31 2 *");
        let mut malformed = plan.clone();
        malformed["schedule"]["when_expr"] = json!("not a cron");
        let mut unknown_zone = plan.clone();
        unknown_zone["schedule"]["tz"] = json!("Mars/Olympus");
        let mut conditional = plan.clone();
        conditional["schedule"]["condition_ref"] = json!("cond_disk_low");
        let mut conditional_instant: Value =
            serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        conditional_instant["schedule"]["condition_ref"] = json!("cond_disk_low");
        for (refused_plan, reason) in [
            (impossible, "cannot be armed"),
            (malformed, "cannot be armed"),
            (unknown_zone, "Mars/Olympus"),
            (conditional, "unknown field `condition_ref`"),
            (conditional_instant, "unknown field `condition_ref`"),
        ] {
            let error = dispatch(
                OP_CREATE,
                caller_params("opencode", "operator", json!({"plan": refused_plan})),
                &store,
            )
            .expect_err("unarmable schedule must be refused before committing any rows");
            assert_eq!(error.code, "invalid_request");
            assert!(error.message.starts_with("wake.create"));
            assert!(error.message.contains(reason), "{}", error.message);
            // In particular, no impossible cron reaches the driver's repeated
            // recovery scan, and the paired policy is not left behind either.
            assert!(
                dispatch(OP_SCHEDULE_LIST, json!({}), &store).unwrap()["schedules"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                dispatch(OP_POLICY_LIST, json!({}), &store).unwrap(),
                original_policies
            );
        }
        let reply = dispatch(
            OP_CREATE,
            caller_params("opencode", "operator", json!({"plan": plan})),
            &store,
        )
        .expect("valid user-authored cron still commits");
        assert_eq!(reply["committed"], true);
        let schedules = dispatch(OP_SCHEDULE_LIST, json!({}), &store).unwrap();
        assert_eq!(schedules["schedules"].as_array().unwrap().len(), 1);
        assert_eq!(schedules["schedules"][0]["tz"], "Europe/Madrid");
        let policies = dispatch(OP_POLICY_LIST, json!({}), &store).unwrap();
        assert!(policies["policies"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["policy_id"] == reply["policyId"]));
    }

    #[test]
    fn create_refuses_unfireable_schedule_without_committing() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "operator");
        let policies = dispatch(OP_POLICY_LIST, json!({}), &store).unwrap();
        for (kind, expr, payload) in [
            ("instant", "2027-02-29T09:00:00Z", json!({"prompt":"check"})),
            ("interval", "9223372036854775807", json!({"prompt":"check"})),
            ("instant", "2027-03-01T09:00:00Z", json!({"prompt":"  "})),
        ] {
            let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
            plan["schedule"]["when_kind"] = json!(kind);
            plan["schedule"]["when_expr"] = json!(expr);
            plan["schedule"]["payload"] = payload;
            let error = dispatch(
                OP_CREATE,
                caller_params("opencode", "operator", json!({"plan":plan})),
                &store,
            )
            .unwrap_err();
            assert_eq!(error.code, "invalid_request");
            assert_eq!(
                dispatch(OP_POLICY_LIST, json!({}), &store).unwrap(),
                policies
            );
            assert!(store
                .list_wake_schedules(&WakeScheduleFilter::default())
                .unwrap()
                .is_empty());
        }
    }

    /// PLAN ROUND-TRIP: prose -> mocked lane reply -> wake.create commits a
    /// policy row and a schedule row matching the `wake.policy_set` /
    /// `wake.schedule_set` shapes, scope-stamped by the caller's authority,
    /// and the reply echoes the plan's explanation.
    #[test]
    fn plan_round_trip_commits_w1_shaped_rows() {
        let (store, _path) = fresh_store();
        let agent_id = create_agent(&store, "Author", "session-author", None, None);

        // The lane's parse path validates the reply before it ever reaches
        // the commit op.
        let plan = crate::wake_author::parse_wake_author_response(&lane_reply_schedule_plan())
            .expect("lane reply parses");

        let reply = dispatch(
            OP_CREATE,
            caller_params(
                "opencode",
                "session-author",
                json!({ "plan": serde_json::to_value(&plan).unwrap() }),
            ),
            &store,
        )
        .expect("plan commits");
        assert_eq!(reply["committed"], json!(true));
        assert_eq!(
            reply["explanation"],
            json!("I will wake you tomorrow at nine to check the build.")
        );
        let policy_id = reply["policyId"].as_str().expect("policyId").to_owned();
        let schedule_id = reply["scheduleId"].as_str().expect("scheduleId").to_owned();
        assert!(reply.get("pendingRegistration").is_none());

        // The committed rows carry the requested shapes at the caller's scope.
        let policies = dispatch(
            OP_POLICY_LIST,
            json!({ "scope_kind": "agent", "scope_key": agent_id }),
            &store,
        )
        .unwrap();
        let policies = policies["policies"].as_array().unwrap();
        assert_eq!(policies.len(), 1);
        assert_eq!(policies[0]["policy_id"], json!(policy_id));
        assert_eq!(policies[0]["source_kind"], json!("schedule"));
        assert_eq!(policies[0]["urgency_action"], json!("wake"));
        assert_eq!(
            policies[0]["created_by"],
            json!(format!("agent:{agent_id}"))
        );

        let schedules = dispatch(
            OP_SCHEDULE_LIST,
            json!({ "scope_kind": "agent", "scope_key": agent_id }),
            &store,
        )
        .unwrap();
        let schedules = schedules["schedules"].as_array().unwrap();
        assert_eq!(schedules.len(), 1);
        assert_eq!(schedules[0]["schedule_id"], json!(schedule_id));
        assert_eq!(schedules[0]["when_kind"], json!("instant"));
        assert_eq!(schedules[0]["when_expr"], json!("2026-08-16T09:00:00Z"));
        assert_eq!(schedules[0]["one_shot"], json!(true));
        assert_eq!(schedules[0]["created_by_kind"], json!("agent"));
        assert_eq!(schedules[0]["payload_kind"], json!("wake_prompt"));
        assert_eq!(
            schedules[0]["payload"],
            json!({ "prompt": "check the build" })
        );
    }

    /// AUTHORITY (named refusal, same shape as the `wake.policy_set`
    /// authority tests): an agent authoring a plan at project scope is
    /// refused, even for its own project — authority is the scope kind, not
    /// familiarity with the key.
    #[test]
    fn agent_authored_plan_declaring_project_scope_is_refused() {
        let (store, _path) = fresh_store();
        seed_project_hiree(&store);
        let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        plan["policy_row"]["scope_kind"] = json!("project");
        plan["policy_row"]["scope_key"] = json!("project-1");

        let error = dispatch(
            OP_CREATE,
            caller_params("opencode", "session-agent", json!({ "plan": plan })),
            &store,
        )
        .expect_err("agent cannot author a project-scope plan");
        assert_eq!(error.code, "unauthorized");

        // No caller identity at all fails closed too.
        let plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        let error = dispatch(OP_CREATE, json!({ "plan": plan }), &store)
            .expect_err("unauthenticated plan commit refused");
        assert_eq!(error.code, "unauthorized");
    }

    #[test]
    fn condition_script_plans_are_refused_without_writes() {
        let (store, _path) = fresh_store();
        create_agent(
            &store,
            "Probe Author",
            "session-probe",
            Some("project-1"),
            None,
        );
        let original_policies = dispatch(OP_POLICY_LIST, json!({}), &store).unwrap();
        for target in ["plexus", "condition_runner"] {
            let plan = json!({
                "intent_prose": "watch releases",
                "plan_kind": "condition_script",
                "policy_row": { "source_kind": "condition", "source_key": "release_watch" },
                "script": {
                    "source": "return true;",
                    "return_schema": { "kind": "bool" },
                    "cursor_semantics": "once",
                },
                "registration": {
                    "target": target,
                    "name": "release_watch",
                    "connection_id": "github",
                    "actions": ["releases.list"],
                    "cadence_s": 60,
                },
                "explanation": "I will watch releases.",
            });
            let error = dispatch(
                OP_CREATE,
                caller_params("opencode", "session-probe", json!({ "plan": plan })),
                &store,
            )
            .expect_err("probe plans cannot commit");
            assert_eq!(error.code, "invalid_request");
            assert!(
                error.message.contains("unknown variant `condition_script`"),
                "{}",
                error.message
            );
            assert_eq!(
                dispatch(OP_POLICY_LIST, json!({}), &store).unwrap(),
                original_policies
            );
            assert!(store
                .list_wake_schedules(&WakeScheduleFilter::default())
                .unwrap()
                .is_empty());
        }
    }

    #[test]
    fn existing_watch_plan_parses_and_commits_only_its_policy() {
        let (store, _path) = fresh_store();
        let agent_id = create_agent(&store, "Watch Author", "session-watch", None, None);
        let plan = json!({
            "intent_prose": "reuse the release watch",
            "plan_kind": "existing_watch",
            "policy_row": {
                "source_kind": "external_event",
                "source_key": "release_watch",
                "urgency_action": "piggyback",
            },
            "explanation": "I will reuse the release watch.",
        });
        let plan = crate::wake_author::parse_wake_author_response(&plan.to_string()).unwrap();
        let params = caller_params("opencode", "session-watch", json!({"plan": plan}));
        let reply = dispatch(OP_CREATE, params.clone(), &store).expect("watch plan commits");
        assert_eq!(reply["committed"], true);
        assert_eq!(reply["explanation"], "I will reuse the release watch.");
        assert!(reply.get("scheduleId").is_none());
        assert!(reply.get("pendingRegistration").is_none());
        let repeated = dispatch(OP_CREATE, params, &store).expect("watch policy upserts");
        assert_eq!(reply["policyId"], repeated["policyId"]);
        let policies = store
            .list_wake_policies(&WakePolicyFilter {
                scope_kind: Some(WakeScopeKind::Agent),
                scope_key: Some(agent_id.clone()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(policies.len(), 1);
        let policy = &policies[0];
        assert_eq!(policy.policy_id, reply["policyId"].as_str().unwrap());
        assert_eq!(policy.scope_key, agent_id);
        assert_eq!(policy.source_kind, WakeSourceKind::ExternalEvent);
        assert_eq!(policy.source_key, "release_watch");
        assert_eq!(policy.urgency_action, Some(UrgencyAction::Piggyback));
        assert!(store
            .list_wake_schedules(&WakeScheduleFilter::default())
            .unwrap()
            .is_empty());
    }

    /// The agent schedule rules from `wake.schedule_set` hold on the plan
    /// path too: one-shot only, no cron, no agent-granted mint_work.
    #[test]
    fn agent_plan_schedule_rules_match() {
        let (store, _path) = fresh_store();
        let _agent_id = create_agent(&store, "Scheduler", "session-scheduler", None, None);

        let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        plan["schedule"]["one_shot"] = json!(false);
        let error = dispatch(
            OP_CREATE,
            caller_params("opencode", "session-scheduler", json!({ "plan": plan })),
            &store,
        )
        .expect_err("agent schedule must be one-shot");
        assert_eq!(error.code, "invalid_request");

        let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        plan["schedule"]["when_kind"] = json!("cron");
        plan["schedule"]["when_expr"] = json!("0 9 * * *");
        let error = dispatch(
            OP_CREATE,
            caller_params("opencode", "session-scheduler", json!({ "plan": plan })),
            &store,
        )
        .expect_err("agent cron refused");
        assert_eq!(error.code, "invalid_request");

        let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        plan["schedule"]["payload_kind"] = json!("mint_work");
        plan["schedule"]["mint_work_allowed"] = json!(true);
        let error = dispatch(
            OP_CREATE,
            caller_params("opencode", "session-scheduler", json!({ "plan": plan })),
            &store,
        )
        .expect_err("agent cannot grant mint_work_allowed");
        assert_eq!(error.code, "invalid_request");
    }
}
