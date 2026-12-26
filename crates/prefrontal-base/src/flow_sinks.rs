//! Flow sink requests use daemon-stamped authority from Basal, never authority from the body.
use crate::status_line::StatusLineHolder;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::residence_session_when_live;
use prefrontal_core_store::wake_delivery::{CreateWakeFireInput, FlowSinkCommitTiming};
use prefrontal_core_store::wake_policy::{UrgencyAction, WakeSourceKind};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError, FlowBoardStoreError, StoreRefusal};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub const DIGEST_OP: &str = "sink.digest";
pub const STATUS_OP: &str = "sink.status";
pub const BOARD_OP: &str = "sink.board";
pub const BOARD_READ_OP: &str = "board.read";
pub const BOARD_WAITS_ON_ME_OP: &str = "board.waits_on_me";
pub const BOARD_REPORTS_CHECK_IN_OP: &str = "board.reports_check_in";

pub fn handles_board(method: &str) -> bool {
    matches!(
        method,
        BOARD_OP | BOARD_READ_OP | BOARD_WAITS_ON_ME_OP | BOARD_REPORTS_CHECK_IN_OP
    )
}

pub const ROOM_POST_OP: &str = "sink.room.post";

use prefrontal_core_store::flow_install::FlowSinkAuthority;
mod basal_authority;
pub mod reports_check_in;
mod room_post;
mod waits_on_me;

pub const SCOPED_SINKS: &[&str] = &[
    DIGEST_OP,
    STATUS_OP,
    BOARD_OP,
    BOARD_READ_OP,
    BOARD_WAITS_ON_ME_OP,
    BOARD_REPORTS_CHECK_IN_OP,
    ROOM_POST_OP,
    crate::flow_notice::SEND,
    crate::flow_notice::RESOLVE,
    crate::flow_wait_resolve::OP,
    crate::work_unsettled::OP,
];

pub async fn dispatch_live_with_revocations(
    store: &Arc<AlfonsoCoreStore>,
    holder: &Arc<StatusLineHolder>,
    _projects: &dyn crate::projects_consumer::ProjectsConsumer,
    principal: Option<&str>,
    method: &str,
    mut params: Value,
    now: u64,
    revocations: Option<Arc<crate::flow_approvals::RevokedInstalls>>,
    scope: Option<&subc_protocol::scope::ScopeStamp>,
) -> Result<Value, SinkError> {
    if method == BOARD_REPORTS_CHECK_IN_OP {
        return reports_check_in::dispatch(store, principal, params, now, revocations, scope).await;
    }
    let received = Instant::now();
    if principal != Some(crate::flow_relay::BASAL_PRINCIPAL) {
        return Err(refuse("sink_principal_refused"));
    }
    let metadata = basal_authority::Metadata::take(method, &mut params)?;
    if let Some(revocations) = revocations {
        let identity = metadata.bind(scope, &mut params)?;
        if method == DIGEST_OP && !identity.basal_owned_scope {
            return Err(basal_authority::typed("sink_flow_stamp_required"));
        }
        if method == ROOM_POST_OP {
            return room_post::dispatch(store, identity, revocations, params, now).await;
        }
        let store = Arc::clone(store);
        let holder = Arc::clone(holder);
        let method = method.to_owned();
        let is_write = !matches!(
            method.as_str(),
            BOARD_READ_OP | BOARD_WAITS_ON_ME_OP | crate::work_unsettled::OP
        );
        return run_blocking(move || {
            identity.with_authority(&revocations, is_write, |authority| {
                let basal = Some(crate::flow_relay::BASAL_PRINCIPAL);
                match method.as_str() {
                    BOARD_READ_OP => basal_authority::read_board(
                        &store,
                        params,
                        metadata.audience.as_ref(),
                        authority,
                        now,
                    ),
                    BOARD_WAITS_ON_ME_OP => waits_on_me::read(&store, params, authority, now),
                    crate::flow_wait_resolve::OP => {
                        crate::flow_wait_resolve::dispatch_with_authority(
                            &store,
                            basal,
                            params,
                            now.min(i64::MAX as u64) as i64,
                            authority,
                        )
                    }
                    crate::work_unsettled::OP => crate::work_unsettled::dispatch_with_authority(
                        &store,
                        basal,
                        params,
                        now.min(i64::MAX as u64) as i64,
                        authority,
                    ),
                    _ => dispatch_authorized(
                        &store, &holder, basal, &method, params, now, received, authority,
                    ),
                }
            })
        })
        .await;
    }
    Err(if method == BOARD_WAITS_ON_ME_OP {
        waits_on_me::scope_required()
    } else if SCOPED_SINKS.contains(&method) {
        basal_authority::typed("sink_flow_stamp_required")
    } else {
        refuse("unknown_method")
    })
}

/// Run synchronous store work on Tokio's blocking pool and wait for its reply.
async fn run_blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, SinkError> + Send + 'static,
) -> Result<T, SinkError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| SinkError {
            code: "sink_store_failed",
            message: format!("the flow sink stopped before replying: {error}"),
            detail: None,
        })?
}

#[derive(Debug)]
pub struct SinkError {
    pub code: &'static str,
    pub message: String,
    pub detail: Option<Value>,
}
pub fn refuse(code: &'static str) -> SinkError {
    SinkError {
        code,
        message: code.into(),
        detail: None,
    }
}
/// Refuses a malformed sink request, naming the offending field and why, so a
/// flow author can fix the call without guessing which part was rejected.
pub fn invalid(field: &str, reason: impl std::fmt::Display) -> SinkError {
    SinkError {
        code: "sink_item_invalid",
        message: format!("sink_item_invalid: {field}: {reason}"),
        detail: None,
    }
}
/// Decodes a sink request strictly. A refusal carries serde's path to the value
/// that failed (`.` is the request itself) and serde's reason: a missing field,
/// a wrong type, or an unknown field.
pub fn decode<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, SinkError> {
    serde_path_to_error::deserialize(params)
        .map_err(|error| invalid(&error.path().to_string(), error.inner()))
}
impl From<CoreStoreError> for SinkError {
    fn from(error: CoreStoreError) -> Self {
        let code = error
            .refusal()
            .and_then(sink_refusal_code)
            .unwrap_or("sink_store_failed");
        Self {
            code,
            message: error.to_string(),
            detail: None,
        }
    }
}
/// The sink reply code for a refusal the store raised. A reused wake-fire
/// input key is the same caller mistake as a reused receipt key, so both are
/// `sink_input_conflict`. Refusals with no sink meaning are storage failures.
fn sink_refusal_code(refusal: StoreRefusal) -> Option<&'static str> {
    Some(match refusal {
        StoreRefusal::SinkInputConflict | StoreRefusal::WakeFireInputConflict => {
            "sink_input_conflict"
        }
        StoreRefusal::SinkInstanceExpired => "sink_instance_expired",
        StoreRefusal::SinkFlowNotInstalled => "sink_flow_not_installed",
        StoreRefusal::SinkStatusTargetNotGranted => "sink_status_target_not_granted",
        StoreRefusal::SinkTargetNotGranted => "sink_target_not_granted",
        StoreRefusal::SinkFlowHashMismatch => "sink_flow_hash_mismatch",
        StoreRefusal::SinkStatusTagInvalid => "sink_status_tag_invalid",
        StoreRefusal::SinkStatusGroupInvalid => "sink_status_group_invalid",
        StoreRefusal::SinkStatusGroupMissing => "sink_status_group_missing",
        StoreRefusal::IdempotencyConflict
        | StoreRefusal::HeadReaderCallEnded
        | StoreRefusal::AgentMoveFrozen
        | StoreRefusal::AgentMoveReleased
        | StoreRefusal::HireUnfinished => return None,
    })
}
impl From<FlowBoardStoreError> for SinkError {
    fn from(error: FlowBoardStoreError) -> Self {
        Self {
            code: error.code(),
            message: error.message(),
            detail: None,
        }
    }
}
fn board_storage_error(_: CoreStoreError) -> SinkError {
    SinkError {
        code: "sink_store_failed",
        message: "The board operation could not be completed because of a storage error.".into(),
        detail: None,
    }
}
impl From<SinkError> for subc_protocol::ErrorBody {
    fn from(error: SinkError) -> Self {
        let mut body = Self::new(error.code, error.message);
        body.detail = error.detail;
        body
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DigestDisposition {
    Stored,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatusDisposition {
    Published,
    NoLiveSession,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DigestRequest {
    flow_id: String,
    flow_version: i64,
    run_id: String,
    call_position: u64,
    agent: String,
    action: String,
    due_at: i64,
    created_at: i64,
    /// What the flow's manifest calls it, for people and agents to read.
    #[serde(default)]
    flow_title: Option<String>,
    item: Item,
    #[serde(default)]
    claim: Option<Value>,
    #[serde(default, deserialize_with = "present_status_tag")]
    status_tag: Option<Value>,
    #[serde(default)]
    replace_key: Option<String>,
    #[serde(default, rename = "withdraw")]
    _withdraw: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DigestWithdrawRequest {
    flow_id: String,
    flow_version: i64,
    run_id: String,
    call_position: u64,
    agent: String,
    replace_key: String,
    withdraw: bool,
}

// Preserve explicit null so format validation can distinguish it from an omitted tag.
fn present_status_tag<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Item {
    title: String,
    body: String,
    // An item without data or links carries none: the absent field is stored
    // and rendered as empty, never as an asserted fact.
    #[serde(default = "empty_data")]
    data: Value,
    #[serde(default)]
    links: Vec<Link>,
}
fn empty_data() -> Value {
    json!({})
}
#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Link {
    Url { url: String },
    Work { id: String },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusRequest {
    flow_id: String,
    flow_version: i64,
    agent: String,
    text: String,
    ttl_ms: u64,
    revision: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BoardRequest {
    stamp: prefrontal_core_store::flow_install::FlowBoardStamp,
    agent: String,
    receipt_key: String,
    operation: prefrontal_core_store::FlowBoardOperation,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BoardReadRequest {
    stamp: prefrontal_core_store::flow_install::FlowBoardStamp,
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    agents: Option<Vec<String>>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    changed_since_seq: Option<i64>,
}

const BOARD_READ_PAGE_CAP: usize = 16;
const BOARD_READ_PAGE_BYTES: usize = 256 * 1024;

fn board_read_entry(agent: &str, board: Value, name: Option<String>) -> Value {
    let mut entry = json!({"agent_id":agent});
    entry["board"] = board;
    if let Some(name) = name {
        entry["name"] = name.into();
    }
    entry
}

fn board_read_page(boards: Vec<Value>, next_cursor: Option<&str>, seq: i64) -> Value {
    let mut page = json!({"next_cursor":next_cursor,"page_cap":BOARD_READ_PAGE_CAP,"seq":seq});
    page["boards"] = Value::Array(boards);
    page
}

fn board_read_json_len(value: &Value) -> usize {
    serde_json::to_vec(value)
        .expect("a JSON value always serializes")
        .len()
}

impl BoardReadRequest {
    fn validate(&self) -> Result<(), SinkError> {
        check_identity("stamp.", &self.stamp.flow_id, self.stamp.flow_version)?;
        if self.agent.is_some()
            && (self.agents.is_some()
                || self.cursor.is_some()
                || self.limit.is_some()
                || self.changed_since_seq.is_some())
        {
            return Err(invalid(
                "agent",
                "a read of one agent can't also name agents, cursor, limit or changed_since_seq; omit agent to read several boards",
            ));
        }
        if self.agents.as_ref().is_some_and(|agents| agents.len() > 64) {
            return Err(invalid(
                "agents",
                "at most 64 agent ids per request; omit agents to read the audience",
            ));
        }
        if self.changed_since_seq.is_some_and(|seq| seq < 0) {
            return Err(invalid(
                "changed_since_seq",
                "changed_since_seq must be 0 or more: pass the seq of the last board.read or board_changed event you handled",
            ));
        }
        if self
            .limit
            .is_some_and(|limit| limit == 0 || limit > BOARD_READ_PAGE_CAP)
        {
            return Err(invalid("limit", "must be between 1 and 16 boards per page"));
        }
        if self.cursor.as_ref().is_some_and(|cursor| {
            cursor.is_empty() || cursor.len() > 256 || cursor.chars().any(char::is_control)
        }) {
            return Err(invalid(
                "cursor",
                "use the next_cursor returned by board.read",
            ));
        }
        Ok(())
    }
}

fn render_board_page(
    store: &AlfonsoCoreStore,
    request: BoardReadRequest,
    now: u64,
    agents: std::collections::BTreeSet<String>,
    authority: FlowSinkAuthority<'_>,
    skip_target: impl Fn(&str, &FlowBoardStoreError) -> bool,
) -> Result<Value, SinkError> {
    let limit = request.limit.unwrap_or(BOARD_READ_PAGE_CAP);
    let (seq, stamps) = store.board_change_snapshot().map_err(board_storage_error)?;
    // A restored store counts from a lower number again. A caller that is ahead of
    // it can't know what changed, so it reads every changed board.
    let changed_since = request
        .changed_since_seq
        .map(|since| if since > seq { 0 } else { since });
    let mut selected = agents
        .into_iter()
        .filter(|id| request.cursor.as_ref().is_none_or(|after| id > after))
        .filter(|id| changed_since.is_none_or(|since| stamps.get(id).copied().unwrap_or(0) > since))
        .peekable();
    let mut boards = Vec::new();
    let mut array_bytes = 0;
    let mut deferred = false;
    let mut read_refusal = None;
    let now = i64::try_from(now).map_err(|_| invalid("now", "exceeds signed 64-bit range"))?;
    // Refused targets do not consume page slots. The cursor follows the last
    // returned agent, so continuing a page never repeats or skips a readable board.
    while let Some(agent) = selected.next() {
        let (board, name) =
            match store.read_flow_board_with_authority(&request.stamp, &agent, now, authority) {
                Ok(board) => board,
                Err(error) if skip_target(&agent, &error) => {
                    read_refusal.get_or_insert(error);
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
        let mut entry = board_read_entry(&agent, board, name);
        let cursor = selected.peek().is_some().then_some(agent.as_str());
        // Compact JSON adds only the serialized entries and separating commas
        // to the page with an empty boards array.
        let envelope_bytes = board_read_json_len(&board_read_page(Vec::new(), cursor, seq));
        let comma_bytes = usize::from(!boards.is_empty());
        let mut entry_bytes = board_read_json_len(&entry);
        if envelope_bytes + array_bytes + comma_bytes + entry_bytes > BOARD_READ_PAGE_BYTES {
            if !boards.is_empty() {
                // Even if the deferred board was the last candidate, the next
                // request must resume before it, at the last emitted entry.
                deferred = true;
                break;
            }
            let board = entry
                .as_object_mut()
                .and_then(|fields| fields.remove("board"))
                .expect("board read entry contains a board");
            entry["error"] = json!({
                "code": "board_read_too_large",
                "message": "This board is larger than one board.read page can hold (256 KiB), so it was left out of the page. Read it alone with a single-agent read.",
                "size_bytes": board_read_json_len(&board),
            });
            entry_bytes = board_read_json_len(&entry);
        }
        array_bytes += comma_bytes + entry_bytes;
        boards.push(entry);
        if boards.len() == limit {
            break;
        }
    }
    if boards.is_empty() {
        if let Some(error) = read_refusal {
            return Err(error.into());
        }
    }
    let last_agent = if deferred || selected.peek().is_some() {
        boards.last().and_then(|b| b["agent_id"].as_str())
    } else {
        None
    };
    let next_cursor = last_agent.map(str::to_string);
    Ok(board_read_page(boards, next_cursor.as_deref(), seq))
}

fn dispatch_board_authorized(
    store: &AlfonsoCoreStore,
    principal: Option<&str>,
    method: &str,
    params: Value,
    now: u64,
    authority: FlowSinkAuthority<'_>,
) -> Result<Value, SinkError> {
    if principal != Some(crate::flow_relay::BASAL_PRINCIPAL) {
        return Err(refuse("sink_principal_refused"));
    }
    let now = i64::try_from(now).map_err(|_| invalid("now", "exceeds the signed 64-bit range"))?;
    match method {
        BOARD_OP => {
            let digest = payload_digest(&params)?;
            let request: BoardRequest = decode(params)?;
            check_identity("stamp.", &request.stamp.flow_id, request.stamp.flow_version)?;
            if request.receipt_key.is_empty()
                || request.receipt_key.len() > 256
                || request.receipt_key.chars().any(char::is_control)
            {
                return Err(invalid(
                    "receipt_key",
                    "must be 1 to 256 bytes without control characters",
                ));
            }
            let key = json!([BOARD_OP, request.stamp.flow_id, request.receipt_key]).to_string();
            store
                .commit_flow_board_with_authority(
                    &request.stamp,
                    &request.agent,
                    &key,
                    &digest,
                    &request.operation,
                    now,
                    authority,
                )
                .map_err(Into::into)
        }
        _ => Err(refuse("unknown_method")),
    }
}
fn digest_reply(disposition: DigestDisposition, fire_id: Option<String>, replayed: bool) -> Value {
    let fire_id = match disposition {
        DigestDisposition::Stored => fire_id,
    };
    json!({"disposition":disposition, "fire_id":fire_id, "replayed":replayed})
}
fn payload_digest(value: &Value) -> Result<String, SinkError> {
    let canonical =
        prefrontal_core::rfc8785::canonical_json(value).map_err(|error| invalid(".", error))?;
    Ok(blake3::hash(canonical.as_bytes()).to_hex().to_string())
}
/// `prefix` places the identity fields in the request, such as `stamp.` for
/// board requests, so the refusal names the field the caller actually sent.
pub fn check_identity(prefix: &str, flow: &str, version: i64) -> Result<(), SinkError> {
    if flow.is_empty() || flow.chars().count() > 128 || flow.chars().any(char::is_control) {
        return Err(invalid(
            &format!("{prefix}flow_id"),
            "must be 1 to 128 characters without control characters",
        ));
    }
    if version <= 0 {
        return Err(invalid(
            &format!("{prefix}flow_version"),
            "must be positive",
        ));
    }
    Ok(())
}
fn resolve_sink_target(
    store: &AlfonsoCoreStore,
    agent: &str,
    kind: &str,
) -> Result<String, SinkError> {
    store.flow_install_resolve_agent(agent).map_err(|_| {
        refuse(if kind == "status" {
            "sink_status_target_not_granted"
        } else {
            "sink_target_not_granted"
        })
    })
}
fn lower(left: UrgencyAction, right: UrgencyAction) -> UrgencyAction {
    match (left, right) {
        (UrgencyAction::Silent, _) | (_, UrgencyAction::Silent) => UrgencyAction::Silent,
        (UrgencyAction::Piggyback, _) | (_, UrgencyAction::Piggyback) => UrgencyAction::Piggyback,
        _ => UrgencyAction::Wake,
    }
}
fn validate_item(item: &Item) -> Result<Value, SinkError> {
    let value = serde_json::to_value(item).map_err(|error| invalid("item", error))?;
    let data = prefrontal_core::rfc8785::canonical_json(&item.data)
        .map_err(|error| invalid("item.data", error))?;
    let whole =
        prefrontal_core::rfc8785::canonical_json(&value).map_err(|error| invalid("item", error))?;
    if item.title.chars().count() > 200 {
        return Err(invalid("item.title", "longer than 200 characters"));
    }
    if item.body.len() > 4096 {
        return Err(invalid("item.body", "longer than 4096 bytes"));
    }
    if !item.data.is_object() {
        return Err(invalid("item.data", "must be an object"));
    }
    if data.len() > 8192 {
        return Err(invalid(
            "item.data",
            "canonical JSON longer than 8192 bytes",
        ));
    }
    if item.links.len() > 8 {
        return Err(invalid("item.links", "more than 8 links"));
    }
    if whole.len() > 16384 {
        return Err(invalid("item", "canonical JSON longer than 16384 bytes"));
    }
    if item.title.trim().is_empty() && item.body.trim().is_empty() {
        return Err(invalid("item.title", "title and body are both empty"));
    }
    for (index, link) in item.links.iter().enumerate() {
        let reason = match link {
            Link::Url { url } => reqwest::Url::parse(url)
                .is_ok_and(|u| u.scheme() == "https" && u.host_str().is_some())
                .then_some(())
                .ok_or((
                    format!("item.links[{index}].url"),
                    "must be an https URL with a host",
                )),
            Link::Work { id } => (id.starts_with("wi_")
                && id.len() > 3
                && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
            .then_some(())
            .ok_or((
                format!("item.links[{index}].id"),
                "must be a work item id like wi_abc",
            )),
        };
        if let Err((field, reason)) = reason {
            return Err(invalid(&field, reason));
        }
    }
    Ok(value)
}

fn dispatch_authorized(
    store: &AlfonsoCoreStore,
    holder: &StatusLineHolder,
    principal: Option<&str>,
    method: &str,
    params: Value,
    now: u64,
    received: Instant,
    authority: FlowSinkAuthority<'_>,
) -> Result<Value, SinkError> {
    if crate::flow_notice::handles(method) {
        return crate::flow_notice::dispatch_with_authority(
            store,
            principal,
            method,
            params,
            now.min(i64::MAX as u64) as i64,
            authority,
        );
    }
    if handles_board(method) {
        return dispatch_board_authorized(store, principal, method, params, now, authority);
    }
    if principal != Some(crate::flow_relay::BASAL_PRINCIPAL) {
        return Err(refuse("sink_principal_refused"));
    }
    match method {
        DIGEST_OP => {
            // The flow service leaves `flow_title` out when it repeats a request to
            // a core that doesn't know the field, so the title can't tell two
            // requests apart. It is only a name to show.
            let mut compared = params.clone();
            if let Some(fields) = compared.as_object_mut() {
                fields.remove("flow_title");
            }
            let digest = payload_digest(&compared)?;
            if params.get("withdraw").and_then(Value::as_bool) == Some(true) {
                return dispatch_digest_withdraw(store, params, &digest, now, authority);
            }
            let mut timing = DigestTiming::new(received);
            let result = dispatch_digest(store, params, &digest, now, &mut timing, authority);
            if let Some(line) = timing.finish(&result).slow_line() {
                eprintln!("{line}");
            }
            result
        }
        STATUS_OP => {
            let mut params = params;
            let request: StatusRequest = decode(params.clone())?;
            check_identity("", &request.flow_id, request.flow_version)?;
            let agent_id = resolve_sink_target(store, &request.agent, "status")?;
            // Names and ids for one agent must share both receipt identity and
            // payload hash. Existing id-keyed receipts carry over; unreleased
            // name-keyed receipts deliberately miss and reapply once, without
            // a fallback that could follow a renamed or reused name.
            let key = json!([STATUS_OP, request.flow_id, agent_id, request.revision]).to_string();
            params["agent"] = json!(agent_id);
            let digest = payload_digest(&params)?;
            let receipt = store.flow_sink_receipt(&key, &digest)?;
            if let Some(mut receipt) = receipt {
                receipt["replayed"] = json!(true);
                return Ok(receipt);
            }
            if request.text.chars().count() > 200 || request.text.chars().any(char::is_control) {
                return Err(invalid(
                    "text",
                    "must be at most 200 characters without control characters",
                ));
            }
            let agent = store
                .get_agent_row(&agent_id)
                .map_err(|error| SinkError {
                    detail: None,
                    code: "sink_store_failed",
                    message: error.to_string(),
                })?
                .ok_or_else(|| refuse("sink_status_target_not_granted"))?;
            // The status segment publishes to the grant agent's live session.
            // The session is read through the shared Live-required extractor:
            // a blank or non-Live residence reads as no session, so the sink
            // records NoLiveSession instead of publishing to a dead address.
            let session = agent
                .residence
                .as_ref()
                .and_then(residence_session_when_live);
            let segment = format!("flow:{}", request.flow_id);
            store.commit_flow_status_with_authority(&request.flow_id, &agent_id, &key, &digest, request.revision, now.min(i64::MAX as u64) as i64, || {
            let reply = if let Some(session) = session {
                let scope = format!("session:{session}");
                let ack = holder.publish_flow_segment(&request.flow_id, scope.clone(), request.text, request.ttl_ms, request.revision, now).map_err(|e| CoreStoreError::new(e.message))?;
                json!({"disposition":StatusDisposition::Published, "accepted_revision":ack.accepted_revision, "segment":segment, "scope":scope, "replayed":false})
            } else {
                json!({"disposition":StatusDisposition::NoLiveSession, "accepted_revision":null, "segment":null, "scope":null, "replayed":false})
            };
            Ok(reply)
            }, authority).map(|(mut reply, replayed)| { reply["replayed"] = json!(replayed); reply }).map_err(Into::into)
        }
        _ => Err(refuse("unknown_method")),
    }
}

/// A `sink.digest` call slower than this logs one WARN line naming its stages.
const SLOW_SINK_DIGEST_MS: u128 = 1_000;

/// Timestamps one `sink.digest` call collects while it runs.
struct DigestTiming {
    /// When core's handler received the request.
    received: Instant,
    /// When the synchronous dispatch began on the thread that runs it.
    started: Instant,
    flow_id: String,
    commit_started: Option<Instant>,
    commit_returned: Option<Instant>,
    commit: FlowSinkCommitTiming,
}

impl DigestTiming {
    fn new(received: Instant) -> Self {
        Self {
            received,
            started: Instant::now(),
            flow_id: String::new(),
            commit_started: None,
            commit_returned: None,
            commit: FlowSinkCommitTiming::default(),
        }
    }

    fn finish(&self, result: &Result<Value, SinkError>) -> DigestStages {
        let finished = Instant::now();
        DigestStages {
            flow_id: self.flow_id.clone(),
            outcome: match result {
                Ok(_) => "ok",
                Err(error) => error.code,
            },
            total: finished.duration_since(self.received),
            admission: self.started.duration_since(self.received),
            preflight: self
                .commit_started
                .unwrap_or(finished)
                .duration_since(self.started),
            lock_wait: self.commit.lock_wait,
            txn: self.commit.txn,
            commit: self.commit.commit,
            post_commit: self.commit.post_commit
                + self
                    .commit_returned
                    .map_or(Duration::ZERO, |at| finished.duration_since(at)),
        }
    }
}

/// Where one `sink.digest` call spent its time:
/// - `admission`: before the synchronous dispatch began (the live audience
///   check and the wait for a blocking-pool thread);
/// - `preflight`: request checks, authorization and policy reads before the
///   commit;
/// - `lock_wait`: waiting for the store's single writer section;
/// - `txn`: the commit transaction, including `commit`, the COMMIT statement;
/// - `post_commit`: everything after the transaction body until the reply.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DigestStages {
    flow_id: String,
    outcome: &'static str,
    total: Duration,
    admission: Duration,
    preflight: Duration,
    lock_wait: Duration,
    txn: Duration,
    commit: Duration,
    post_commit: Duration,
}

impl DigestStages {
    fn slow_line(&self) -> Option<String> {
        if self.total.as_millis() <= SLOW_SINK_DIGEST_MS {
            return None;
        }
        let (dominant_stage, _) = [
            ("admission", self.admission),
            ("preflight", self.preflight),
            ("lock_wait", self.lock_wait),
            ("txn", self.txn),
            ("post_commit", self.post_commit),
        ]
        .into_iter()
        .max_by_key(|(_, duration)| *duration)
        .expect("fixed sink.digest stage list is non-empty");
        Some(format!(
            "[{PREFRONTAL_MODULE_ID}] WARN slow sink.digest: totalMs={} flow={} outcome={} admissionMs={} preflightMs={} lockWaitMs={} txnMs={} commitMs={} postCommitMs={} dominantStage={dominant_stage}",
            self.total.as_millis(),
            self.flow_id,
            self.outcome,
            self.admission.as_millis(),
            self.preflight.as_millis(),
            self.lock_wait.as_millis(),
            self.txn.as_millis(),
            self.commit.as_millis(),
            self.post_commit.as_millis(),
        ))
    }
}

/// The `sink.digest` arm of [`dispatch_authorized`]. `timing` records where
/// the call spent its time, including when it fails.
fn dispatch_digest(
    store: &AlfonsoCoreStore,
    params: Value,
    digest: &str,
    now: u64,
    timing: &mut DigestTiming,
    authority: FlowSinkAuthority<'_>,
) -> Result<Value, SinkError> {
    let request: DigestRequest = decode(params)?;
    timing.flow_id.clone_from(&request.flow_id);
    if request
        .replace_key
        .as_deref()
        .is_some_and(|key| key.len() > 200 || key.chars().any(char::is_control))
    {
        return Err(invalid(
            "replace_key",
            "must be at most 200 UTF-8 bytes without control characters",
        ));
    }
    let status_tag = request
        .status_tag
        .as_ref()
        .map(|tag| {
            tag.as_str()
                .filter(|s| prefrontal_core_store::flow_install::valid_status_label(s))
                .ok_or_else(|| refuse("sink_status_tag_invalid"))
        })
        .transpose()?;
    let key = json!([
        DIGEST_OP,
        request.flow_id,
        request.run_id,
        request.call_position
    ])
    .to_string();
    let receipt = store.flow_sink_receipt(&key, digest)?;
    check_identity("", &request.flow_id, request.flow_version)?;
    if request.due_at < 0 {
        return Err(invalid("due_at", "must not be negative"));
    }
    if request.created_at < 0 {
        return Err(invalid("created_at", "must not be negative"));
    }
    if request.run_id.is_empty() || request.run_id.chars().any(char::is_control) {
        return Err(invalid(
            "run_id",
            "must be non-empty without control characters",
        ));
    }
    let agent_id = resolve_sink_target(store, &request.agent, "digest")?;
    if let Some(mut receipt) = receipt {
        receipt["replayed"] = json!(true);
        return Ok(receipt);
    }
    let item = validate_item(&request.item)?;
    let requested = UrgencyAction::parse(&request.action).ok_or_else(|| {
        invalid(
            "action",
            format!("unknown urgency action `{}`", request.action),
        )
    })?;
    // Basal has already applied the manifest cap; core still applies recipient wake policy.
    let cap = UrgencyAction::Wake;
    let agent = store
        .get_agent_row(&agent_id)
        .map_err(|error| SinkError {
            detail: None,
            code: "sink_store_failed",
            message: error.to_string(),
        })?
        .ok_or_else(|| refuse("sink_target_not_granted"))?;
    let source_key = format!("flow:{}", request.flow_id);
    let policy = crate::wake_external_events::effective_policy_for_agent(
        store,
        &agent,
        WakeSourceKind::Flow,
        &source_key,
    )?;
    // A claim delegates a compiled wake source to a flow. Core cannot yet
    // verify that delegation or its episode token, so a supplied claim does
    // not suppress the compiled source: this write is an ordinary flow item.
    // Resolve claim ownership here once core stores the delegation state.
    let _claim = request.claim;
    let disposition = DigestDisposition::Stored;
    let input = CreateWakeFireInput {
        agent_id,
        source_kind: WakeSourceKind::Flow,
        origin_flow_id: Some(request.flow_id.clone()),
        origin_flow_version: Some(request.flow_version),
        claimed_kind: None,
        requested_action: Some(requested),
        action_cap: Some(cap),
        source_key,
        input_key: format!(
            "{}:{}:{}",
            request.flow_id, request.run_id, request.call_position
        ),
        episode_key: None,
        user_prose: String::new(),
        machine_value: item,
        delivery_directory: None,
        delivery_action: lower(
            lower(requested, cap),
            policy.urgency_action.value.unwrap_or(UrgencyAction::Wake),
        ),
        due_at: request.due_at,
        created_at: request.created_at,
    };
    timing.commit_started = Some(Instant::now());
    let committed = store.commit_flow_digest_with_authority(
        &request.flow_id,
        request.flow_version,
        request.flow_title.as_deref(),
        &key,
        digest,
        &input,
        status_tag,
        request.replace_key.as_deref(),
        now.min(i64::MAX as u64) as i64,
        || Ok(digest_reply(disposition, None, false)),
        &mut timing.commit,
        authority,
    );
    timing.commit_returned = Some(Instant::now());
    let (mut reply, replayed) = committed?;
    reply["replayed"] = json!(replayed);
    Ok(reply)
}

fn dispatch_digest_withdraw(
    store: &AlfonsoCoreStore,
    params: Value,
    digest: &str,
    now: u64,
    authority: FlowSinkAuthority<'_>,
) -> Result<Value, SinkError> {
    let request: DigestWithdrawRequest = decode(params)?;
    if !request.withdraw {
        return Err(invalid("withdraw", "must be true for a withdrawal"));
    }
    if request.replace_key.is_empty()
        || request.replace_key.len() > 200
        || request.replace_key.chars().any(char::is_control)
    {
        return Err(invalid(
            "replace_key",
            "must be non-empty, at most 200 UTF-8 bytes, without control characters",
        ));
    }
    check_identity("", &request.flow_id, request.flow_version)?;
    if request.run_id.is_empty() || request.run_id.chars().any(char::is_control) {
        return Err(invalid(
            "run_id",
            "must be non-empty without control characters",
        ));
    }
    let key = json!([
        DIGEST_OP,
        request.flow_id,
        request.run_id,
        request.call_position
    ])
    .to_string();
    let receipt = store.flow_sink_receipt(&key, digest)?;
    let agent_id = resolve_sink_target(store, &request.agent, "digest")?;
    if let Some(mut receipt) = receipt {
        receipt["replayed"] = json!(true);
        return Ok(receipt);
    }
    let mut timing = FlowSinkCommitTiming::default();
    let committed = store.withdraw_flow_digest_with_authority(
        &request.flow_id,
        request.flow_version,
        &agent_id,
        &key,
        digest,
        &request.replace_key,
        now.min(i64::MAX as u64) as i64,
        || {
            Ok(json!({
                "disposition": "not_found",
                "fire_id": null,
                "replayed": false
            }))
        },
        &mut timing,
        authority,
    );
    let (mut reply, replayed) = committed?;
    reply["replayed"] = json!(replayed);
    Ok(reply)
}

#[cfg(test)]
mod tests {
    #[test]
    fn board_read_entry_omits_missing_name() {
        let entry = super::board_read_entry("ag_missing", serde_json::json!({}), None);
        assert_eq!(entry["agent_id"], "ag_missing");
        assert!(entry.get("name").is_none());
    }
    use super::*;
    mod basal_vectors;
    mod board_page;
    mod board_waits_on_me;
    mod cutover;
    mod reports_check_in;
    mod room_post;
    mod room_post_hub;
    mod room_post_vectors;
    use crate::status_line::StatusConnectionId;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    /// A store failure's sink code follows its typed refusal. Rewording a
    /// refusal so its text names no code keeps the code, and a driver failure
    /// whose text happens to mention a code stays a storage failure.
    #[test]
    fn store_errors_get_sink_codes_from_their_kind_not_their_text() {
        use prefrontal_core_store::CoreStoreErrorKind;

        let expired = SinkError::from(CoreStoreError::with_kind(
            "the flow instance ran out of time".into(),
            CoreStoreErrorKind::Refused(StoreRefusal::SinkInstanceExpired),
        ));
        assert_eq!(expired.code, "sink_instance_expired");
        assert_eq!(
            expired.message,
            "prefrontal store: the flow instance ran out of time"
        );

        let wake_conflict = SinkError::from(CoreStoreError::with_kind(
            "recorded wake content differs".into(),
            CoreStoreErrorKind::Refused(StoreRefusal::WakeFireInputConflict),
        ));
        assert_eq!(wake_conflict.code, "sink_input_conflict");

        let backend = SinkError::from(CoreStoreError::with_kind(
            "storage backend: no such table: sink_flow_not_installed_audit".into(),
            CoreStoreErrorKind::Backend,
        ));
        assert_eq!(backend.code, "sink_store_failed");

        let other = SinkError::from(CoreStoreError::new(
            "wake fire input_key conflicts with recorded content".into(),
        ));
        assert_eq!(other.code, "sink_store_failed");
    }

    fn fixture(
        _installed: bool,
    ) -> (
        ScratchDir,
        AlfonsoCoreStore,
        rusqlite::Connection,
        StatusLineHolder,
    ) {
        let dir = ScratchDir::new("flow-sink");
        let path = dir.join("store.db");
        let store =
            open_migrated_for_tests(&dev_descriptor("flow-sink", path.to_string_lossy())).unwrap();
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute_batch("PRAGMA foreign_keys=ON;
            INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('sink_local','local','local');
            INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('ag_test','TEST','test','assistant',1,1),('ag_other','OTHER','other','assistant',1,1);").unwrap();
        (dir, store, conn, StatusLineHolder::default())
    }
    fn digest() -> Value {
        json!({"flow_id":"flow-x","flow_version":1,"run_id":"run-x","call_position":1,"agent":"ag_test","action":"wake","due_at":100,"created_at":90,"item":{"title":"Title","body":"Body","data":{},"links":[{"kind":"url","url":"https://example.com"},{"kind":"work","id":"wi_0123"}]},"claim":null})
    }
    /// Pending flow digest inbox items for `agent`, oldest first. Group (e)
    /// moved digests to the inbox; these assertions read the items the
    /// legacy wake-fire assertions used to read.
    fn digest_items(
        store: &AlfonsoCoreStore,
        agent: &str,
    ) -> Vec<prefrontal_core_store::inbox::InboxItem> {
        use prefrontal_core_store::inbox::InboxTarget;
        store
            .inbox_pending_items(&InboxTarget::Head(agent.into()))
            .unwrap()
            .into_iter()
            .filter(|item| item.family == "flow_digest")
            .collect()
    }

    /// The notice body of a filed digest, as the head reads it.
    fn digest_text(item: &prefrontal_core_store::inbox::InboxItem) -> String {
        use cortexkit_role_agent_inbox::post::Content;
        match &item.notice.content {
            Content::Text(text) => text.text.clone(),
            Content::Template(content) => content.template.slots["text"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
        }
    }

    fn digest_with_replace_key(position: u64, key: Option<&str>, title: &str) -> Value {
        let mut request = digest();
        request["call_position"] = json!(position);
        request["item"]["title"] = json!(title);
        if let Some(key) = key {
            request["replace_key"] = json!(key);
        }
        request
    }
    fn digest_withdraw_request(position: u64, key: &str) -> Value {
        json!({
            "flow_id":"flow-x",
            "flow_version":1,
            "run_id":"run-x",
            "call_position":position,
            "agent":"ag_test",
            "replace_key":key,
            "withdraw":true
        })
    }

    fn stages(total_ms: u64) -> DigestStages {
        DigestStages {
            flow_id: "board-hygiene".into(),
            outcome: "ok",
            total: Duration::from_millis(total_ms),
            admission: Duration::from_millis(2),
            preflight: Duration::from_millis(30),
            lock_wait: Duration::from_millis(total_ms.saturating_sub(140)),
            txn: Duration::from_millis(100),
            commit: Duration::from_millis(90),
            post_commit: Duration::from_millis(8),
        }
    }

    #[test]
    fn slow_digest_line_names_every_stage_and_the_dominant_one() {
        assert_eq!(stages(1_000).slow_line(), None);
        assert_eq!(
            stages(5_140).slow_line().unwrap(),
            prefrontal_core::module_name!("[", "] WARN slow sink.digest: totalMs=5140 flow=board-hygiene outcome=ok admissionMs=2 preflightMs=30 lockWaitMs=5000 txnMs=100 commitMs=90 postCommitMs=8 dominantStage=lock_wait")
        );
        let mut refused = stages(1_200);
        refused.outcome = "sink_instance_expired";
        refused.lock_wait = Duration::ZERO;
        refused.txn = Duration::ZERO;
        refused.commit = Duration::ZERO;
        refused.post_commit = Duration::ZERO;
        refused.preflight = Duration::from_millis(1_190);
        let line = refused.slow_line().unwrap();
        assert!(line.contains(" outcome=sink_instance_expired "), "{line}");
        assert!(line.ends_with(" dominantStage=preflight"), "{line}");
    }

    /// The digest commit waits for the store's writer section. On a
    /// single-threaded runtime a ticker can advance during that wait only if
    /// the wait happens off the runtime thread, so the ticker releases the
    /// writer: an inline wait leaves it held until the writer's own timeout.
    #[test]
    fn live_digest_waits_for_the_writer_off_the_async_runtime() {
        let (_dir, store, _conn, holder) = fixture(true);
        let store = Arc::new(store);
        let holder = Arc::new(holder);
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let writer_store = Arc::clone(&store);
        let writer = std::thread::spawn(move || {
            writer_store
                .with_board_write_for_test(|_| {
                    held_tx.send(()).unwrap();
                    Ok(release_rx.recv_timeout(Duration::from_secs(3)).is_ok())
                })
                .unwrap()
        });
        held_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (reply, ticks) = runtime.block_on(async {
            let projects = crate::projects_consumer::DisabledProjectsConsumer;
            let (revocations, _delivery) = crate::flow_approvals::fixture::ready_cache().await;
            let stamp = cutover::run_stamp("flow-x", Some("test-install"), None);
            let call = dispatch_live_with_revocations(
                &store,
                &holder,
                &projects,
                Some("reserved:basal"),
                DIGEST_OP,
                digest(),
                100,
                Some(revocations),
                Some(&stamp),
            );
            tokio::pin!(call);
            let mut interval = tokio::time::interval(Duration::from_millis(10));
            let mut ticks = 0;
            loop {
                tokio::select! {
                    reply = &mut call => break (reply, ticks),
                    _ = interval.tick() => {
                        ticks += 1;
                        if ticks == 20 {
                            let _ = release_tx.send(());
                        }
                    }
                }
            }
        });
        let released_by_ticker = writer.join().unwrap();
        assert!(
            released_by_ticker,
            "the runtime stalled while the digest waited for the writer"
        );
        assert!(ticks >= 20, "{ticks}");
        let reply = reply.unwrap();
        assert_eq!(reply["disposition"], "stored");
        assert_eq!(reply["replayed"], false);
    }

    #[test]
    fn digest_replace_key_replaces_undelivered_and_rejects_stale_delivery() {
        let (_dir, store, _conn, holder) = fixture(true);
        let mut first = digest_with_replace_key(1, Some("lane/item"), "Old");
        first["status_tag"] = json!("WAIT");
        let old = call(&store, &holder, DIGEST_OP, first.clone()).unwrap();
        let mut second = digest_with_replace_key(2, Some("lane/item"), "Newest");
        second["status_tag"] = json!("ACT");
        second["item"]["body"] = json!("Newest body");
        let new = call(&store, &holder, DIGEST_OP, second.clone()).unwrap();
        assert_ne!(old["fire_id"], new["fire_id"]);
        // Group (e) moved digests to the inbox: the replaced edition retires
        // with its own reason and timestamp instead of a wake-fire tombstone.
        let old_id = old["fire_id"].as_str().unwrap();
        let old_item = store.inbox_get(old_id).unwrap().unwrap();
        assert_eq!(old_item.retired_reason.as_deref(), Some("replaced"));
        assert_eq!(
            old_item.terminal_at_ms,
            Some(100),
            "retirement uses core time, not the producer's created_at"
        );
        let rows = digest_items(&store, "ag_test");
        assert_eq!(rows.len(), 1);
        assert!(digest_text(&rows[0]).contains("Newest"));
        assert!(digest_text(&rows[0]).contains("Newest body"));
        assert_eq!(rows[0].source["status_group"], "flow-x");
        assert_eq!(rows[0].source["status_tag"], "ACT");
        // A stale replay returns the first result without filing again.
        assert!(call(&store, &holder, DIGEST_OP, first).unwrap()["replayed"]
            .as_bool()
            .unwrap());
        assert!(
            call(&store, &holder, DIGEST_OP, second).unwrap()["replayed"]
                .as_bool()
                .unwrap()
        );
        assert_eq!(digest_items(&store, &"ag_test".to_string()).len(), 1);
    }

    #[test]
    fn digest_replaced_before_publish_keeps_audit_without_degrading_bus_health() {
        // Group (e) moved digests to the inbox: a replaced edition retires
        // with its own reason instead of a wake-fire tombstone, and digests
        // never enter the bus outbox, so replacement leaves bus health clean.
        let (_dir, store, _conn, holder) = fixture(true);
        let first = call(
            &store,
            &holder,
            DIGEST_OP,
            digest_with_replace_key(1, Some("key"), "Old"),
        )
        .unwrap();
        call(
            &store,
            &holder,
            DIGEST_OP,
            digest_with_replace_key(2, Some("key"), "New"),
        )
        .unwrap();
        let old = store
            .inbox_get(first["fire_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(old.retired_reason.as_deref(), Some("replaced"));
        let pending = digest_items(&store, "ag_test");
        assert_eq!(pending.len(), 1);
        assert!(digest_text(&pending[0]).contains("New"));
        let health = store.bus_health_at(200).unwrap();
        assert_eq!((health.quarantined, health.quarantined_total), (0, 0));
    }

    #[test]
    fn digest_replace_key_keeps_the_strongest_pending_action_across_restart() {
        for (old_action, new_action, expected_action) in [
            ("wake", "silent", "wake"),
            ("piggyback", "silent", "piggyback"),
            ("silent", "wake", "wake"),
        ] {
            let (dir, store, conn, holder) = fixture(true);
            let mut first = digest_with_replace_key(1, Some("lane/item"), "Old");
            first["action"] = json!(old_action);
            first["due_at"] = json!(150);
            call(&store, &holder, DIGEST_OP, first).unwrap();

            let path = dir.join("store.db");
            drop(store);
            let store =
                open_migrated_for_tests(&dev_descriptor("flow-sink", path.to_string_lossy()))
                    .unwrap();
            let mut replacement = digest_with_replace_key(2, Some("lane/item"), "Newest");
            replacement["action"] = json!(new_action);
            replacement["due_at"] = json!(200);
            replacement["item"]["body"] = json!("Newest body");
            replacement["item"]["data"] = json!({"revision": 2});
            call(&store, &holder, DIGEST_OP, replacement).unwrap();

            let pending = digest_items(&store, "ag_test");
            assert_eq!(pending.len(), 1);
            // The inbox keeps the stronger attention, clamped to the family
            // maximum, and takes the newest timing (see the campaign spec).
            let expected_attention = match expected_action {
                "wake" => cortexkit_role_agent_inbox::post::Attention::Wake,
                "piggyback" => cortexkit_role_agent_inbox::post::Attention::Ride,
                _ => cortexkit_role_agent_inbox::post::Attention::Silent,
            };
            assert_eq!(pending[0].notice.attention, expected_attention);
            assert_eq!(pending[0].notice.deliver_after_ms, Some(200));
            let content = pending[0].source["machine_value"].clone();
            assert_eq!(content["title"], "Newest");
            assert_eq!(content["body"], "Newest body");
            assert_eq!(content["data"]["revision"], 2);

            conn.execute(
                "UPDATE inbox_item SET state='landed', landing_kind='body', notice_state='named', terminal_at_ms=300 WHERE item_id=?1",
                [pending[0].item_id.clone()],
            )
            .unwrap();
            let delivered = digest_items(&store, "ag_test");
            assert!(
                delivered.is_empty(),
                "a landed edition leaves no pending item"
            );
        }
    }

    #[test]
    fn digest_replace_key_keeps_delivered_then_adds_new() {
        let (_dir, store, conn, holder) = fixture(true);
        let mut first_request = digest_with_replace_key(1, Some("key"), "Delivered");
        first_request["action"] = json!("wake");
        let first = call(&store, &holder, DIGEST_OP, first_request).unwrap();
        land_digest(&conn, first["fire_id"].as_str().unwrap(), 200);
        let mut replacement = digest_with_replace_key(2, Some("key"), "New");
        replacement["action"] = json!("silent");
        call(&store, &holder, DIGEST_OP, replacement).unwrap();

        // One landed edition and one pending edition: a delivered digest is
        // never superseded, and the new edition files alongside it.
        let all: Vec<(String, String)> = conn
            .prepare("SELECT item_id, state FROM inbox_item WHERE family='flow_digest' AND target_id='ag_test' ORDER BY insert_seq")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all.iter().filter(|(_, s)| s == "landed").count(), 1);
        assert_eq!(all.iter().filter(|(_, s)| s == "pending").count(), 1);
        let landed = store
            .inbox_get(&all.iter().find(|(_, s)| s == "landed").unwrap().0)
            .unwrap()
            .unwrap();
        assert_eq!(
            landed.notice.attention,
            cortexkit_role_agent_inbox::post::Attention::Wake
        );
        assert!(digest_text(&landed).contains("Delivered"));
        let fresh = digest_items(&store, "ag_test");
        assert_eq!(fresh.len(), 1);
        assert_eq!(
            fresh[0].notice.attention,
            cortexkit_role_agent_inbox::post::Attention::Silent
        );
        assert!(digest_text(&fresh[0]).contains("New"));
    }

    #[test]
    fn sink_digest_withdraw_removes_pending_item_and_pins_wire_vectors() {
        let (_dir, store, _conn, holder) = fixture(true);
        call(
            &store,
            &holder,
            DIGEST_OP,
            digest_with_replace_key(1, Some("daily-report"), "Board update"),
        )
        .unwrap();

        let vector_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/flow-digest-withdraw-v1");
        let request: Value =
            serde_json::from_slice(&std::fs::read(vector_dir.join("request.json")).unwrap())
                .unwrap();
        let expected: Value =
            serde_json::from_slice(&std::fs::read(vector_dir.join("reply.json")).unwrap()).unwrap();
        let reply = call(&store, &holder, DIGEST_OP, request.clone()).unwrap();
        assert_eq!(reply, expected);
        assert_eq!(reply["disposition"], "withdrawn");
        assert_eq!(
            digest_items(&store, "ag_test").len(),
            0,
            "withdrawn pending item should not remain queued"
        );
        let retired: String = _conn
            .query_row(
                "SELECT retired_reason FROM inbox_item WHERE family='flow_digest' AND target_id='ag_test' ORDER BY insert_seq DESC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(retired, "withdrawn");

        let replay = call(&store, &holder, DIGEST_OP, request).unwrap();
        assert_eq!(replay["disposition"], reply["disposition"]);
        assert_eq!(replay["fire_id"], reply["fire_id"]);
        assert_eq!(replay["replayed"], true);
    }

    #[test]
    fn sink_digest_withdraw_after_delivery_is_a_noop() {
        let (_dir, store, conn, holder) = fixture(true);
        let item = call(
            &store,
            &holder,
            DIGEST_OP,
            digest_with_replace_key(1, Some("daily-report"), "Delivered"),
        )
        .unwrap();
        land_digest(&conn, item["fire_id"].as_str().unwrap(), 200);

        let reply = call(
            &store,
            &holder,
            DIGEST_OP,
            digest_withdraw_request(2, "daily-report"),
        )
        .unwrap();
        assert_eq!(reply["disposition"], "already_delivered");
        assert_eq!(reply["replayed"], false);
        // One landed edition remains; nothing pending.
        assert_eq!(digest_items(&store, "ag_test").len(), 0);
        let landed: i64 = conn
            .query_row(
                "SELECT count(*) FROM inbox_item WHERE family='flow_digest' AND target_id='ag_test' AND state='landed'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(landed, 1);
    }

    #[test]
    fn sink_digest_withdraw_unknown_key_is_a_noop() {
        let (_dir, store, _conn, holder) = fixture(true);
        let reply = call(
            &store,
            &holder,
            DIGEST_OP,
            digest_withdraw_request(1, "missing"),
        )
        .unwrap();
        assert_eq!(reply["disposition"], "not_found");
        assert_eq!(reply["replayed"], false);
        assert!(digest_items(&store, "ag_test").is_empty());
    }

    #[test]
    fn digest_replace_key_never_crosses_flow_agent_or_key() {
        let (_dir, store, _conn, holder) = fixture(true);
        for (position, flow, agent, key) in [
            (1, "flow-x", "ag_test", "same"),
            (2, "flow-y", "ag_test", "same"),
            (3, "flow-x", "ag_other", "same"),
            (4, "flow-x", "ag_test", "other"),
        ] {
            let mut request = digest_with_replace_key(position, Some(key), "Title");
            request["flow_id"] = json!(flow);
            request["agent"] = json!(agent);
            call(&store, &holder, DIGEST_OP, request).unwrap();
        }
        assert_eq!(digest_items(&store, "ag_test").len(), 3);
        assert_eq!(digest_items(&store, "ag_other").len(), 1);
    }

    #[test]
    fn digest_replace_key_rolls_back_replacement_when_receipt_insert_fails() {
        let (_dir, store, conn, holder) = fixture(true);
        let first = call(
            &store,
            &holder,
            DIGEST_OP,
            digest_with_replace_key(1, Some("key"), "Old"),
        )
        .unwrap();
        conn.execute_batch("CREATE TRIGGER refuse_new_receipt BEFORE INSERT ON flow_sink_receipt BEGIN SELECT RAISE(ABORT, 'receipt refused'); END;").unwrap();
        assert!(call(
            &store,
            &holder,
            DIGEST_OP,
            digest_with_replace_key(2, Some("key"), "New")
        )
        .is_err());
        let rows = digest_items(&store, "ag_test");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].item_id, first["fire_id"].as_str().unwrap());
        assert!(digest_text(&rows[0]).contains("Old"));
        assert_eq!(
            rows[0].retired_reason.as_deref(),
            None,
            "a failed replacement must not retire the original item"
        );
        assert_eq!(
            conn.query_row("SELECT count(*) FROM flow_sink_receipt", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        conn.execute_batch("DROP TRIGGER refuse_new_receipt;")
            .unwrap();
        call(
            &store,
            &holder,
            DIGEST_OP,
            digest_with_replace_key(2, Some("key"), "New"),
        )
        .unwrap();
        assert!(digest_text(&digest_items(&store, "ag_test")[0]).contains("New"));
    }

    #[test]
    fn digest_without_replace_key_keeps_each_original_item() {
        let (_dir, store, conn, holder) = fixture(true);
        for position in 1..=2 {
            call(
                &store,
                &holder,
                DIGEST_OP,
                digest_with_replace_key(position, None, "Same"),
            )
            .unwrap();
        }
        let rows = digest_items(&store, "ag_test");
        assert_eq!(rows.len(), 2);
        assert!(digest_text(&rows[0]).contains("Same"));
        assert!(digest_text(&rows[1]).contains("Same"));
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM inbox_item WHERE family='flow_digest' AND replace_key IS NOT NULL",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
    }

    #[test]
    fn digest_replace_key_validates_characters_and_type() {
        let (_dir, store, _conn, holder) = fixture(true);
        for key in [
            json!("x".repeat(201)),
            json!("é".repeat(101)),
            json!("key\n"),
            json!("key\u{0085}"),
            json!(42),
        ] {
            let mut request = digest();
            request["replace_key"] = key;
            assert_eq!(
                call(&store, &holder, DIGEST_OP, request).unwrap_err().code,
                "sink_item_invalid"
            );
        }
        for (position, key) in [(1, "é".repeat(100)), (2, String::new())] {
            call(
                &store,
                &holder,
                DIGEST_OP,
                digest_with_replace_key(position, Some(&key), "Valid"),
            )
            .unwrap();
        }
    }

    #[test]
    fn sink_digest_delivery_announces_seen_only_after_claim_and_not_on_retry() {
        // Group (e) moved digests to the inbox: filing creates one pending
        // item, a replay returns it without filing again, and landing it
        // leaves no bus event (digests never enter the bus outbox).
        let (_dir, store, conn, holder) = fixture(true);
        let reply = dispatch_test(
            &store,
            &holder,
            Some("reserved:basal"),
            DIGEST_OP,
            digest(),
            100,
        )
        .unwrap();
        let item_id = reply["fire_id"].as_str().unwrap().to_owned();
        assert_eq!(digest_items(&store, "ag_test").len(), 1);
        let bus: i64 = conn
            .query_row(
                "SELECT count(*) FROM bus_outbox WHERE family='event'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(bus, 0);
        assert!(dispatch_test(
            &store,
            &holder,
            Some("reserved:basal"),
            DIGEST_OP,
            digest(),
            300
        )
        .unwrap()["replayed"]
            .as_bool()
            .unwrap());
        assert_eq!(digest_items(&store, "ag_test").len(), 1);
        land_digest(&conn, &item_id, 200);
        assert_eq!(digest_items(&store, "ag_test").len(), 0);
        let bus: i64 = conn
            .query_row(
                "SELECT count(*) FROM bus_outbox WHERE family='event'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(bus, 0);
    }
    fn status() -> Value {
        json!({"flow_id":"flow-x","flow_version":1,"agent":"ag_test","text":"News","ttl_ms":1000,"revision":10})
    }

    fn land_digest(conn: &rusqlite::Connection, item_id: &str, at_ms: i64) {
        conn.execute(
            "UPDATE inbox_item SET state='landed',terminal_at_ms=?2 WHERE item_id=?1",
            rusqlite::params![item_id, at_ms],
        )
        .unwrap();
    }
    fn board_stamp() -> Value {
        json!({"flow_id":"flow-x","flow_version":1,"code_hash":"0".repeat(64)})
    }
    fn board_append(key: &str) -> Value {
        json!({"stamp":board_stamp(),"agent":"ag_test","receipt_key":key,"operation":{"op":"append","text":"CI passes in production"}})
    }
    fn board_read() -> Value {
        json!({"stamp":board_stamp(),"agent":"ag_test"})
    }
    fn board_fixture() -> (
        ScratchDir,
        AlfonsoCoreStore,
        rusqlite::Connection,
        StatusLineHolder,
    ) {
        use prefrontal_core::rooms::types::{BoardUpdateInput, RoomIdentity};
        let fixture = fixture(true);
        fixture.1.with_board_write_for_test(|conn| conn.execute_batch("UPDATE agent SET role='head',project_id='board-project-' || agent_id,residence_machine_id='sink_local',residence_harness='opencode',residence_address_json=json_object('server','srv_test','session',CASE agent_id WHEN 'ag_test' THEN 'ses_test' ELSE 'ses_other' END,'version',1),residence_epoch=1,residence_state='live';")).unwrap();
        for session in ["ses_test", "ses_other"] {
            let update = fixture.1.board_owner_update(&RoomIdentity::new("opencode", session), &BoardUpdateInput {
                ops: vec![json!({"op":"lane","lane":{"title":"Agent commitments","status":"Working","items":[{"text":"Ship the release","state":"active"}]}})],
                now: Some(10),
            }).unwrap();
            assert_eq!(update.refused_count, 0, "{update:?}");
        }
        fixture
    }
    fn board_events(conn: &rusqlite::Connection) -> i64 {
        conn.query_row(
            "SELECT count(*) FROM (SELECT DISTINCT agent, seq FROM board_change_log)",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    #[test]
    fn board_flow_cannot_change_another_lane_item_or_select_a_lane() {
        let (_dir, store, conn, holder) = board_fixture();
        call(&store, &holder, BOARD_OP, board_append("append-1")).unwrap();
        let before = call(&store, &holder, BOARD_READ_OP, board_read()).unwrap();
        let other_item = &before["laneBlocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["title"] == "Agent commitments")
            .unwrap()["items"][0]["id"];
        let events = board_events(&conn);
        let mut request = board_append("wrong-item");
        request["operation"] = json!({"op":"set_state","item_id":other_item,"state":"done"});
        assert_eq!(
            call(&store, &holder, BOARD_OP, request).unwrap_err().code,
            "sink_board_item_not_owned"
        );
        for selector in ["status.main", "virtual:asks", "virtual:work", "ln_other"] {
            let mut request = board_append("wrong-lane");
            request["operation"] = json!({"op":"retire","lane_id":selector});
            assert_eq!(
                call(&store, &holder, BOARD_OP, request).unwrap_err().code,
                "sink_item_invalid"
            );
        }
        assert_eq!(board_events(&conn), events);
        assert_eq!(
            call(&store, &holder, BOARD_READ_OP, board_read()).unwrap(),
            before
        );
    }

    #[test]
    fn board_flow_state_caps_far_eta_and_replays_the_note() {
        let (_dir, store, conn, holder) = board_fixture();
        let appended = call(&store, &holder, BOARD_OP, board_append("append")).unwrap();
        let mut request = board_append("state-capped");
        request["operation"] = json!({
            "op":"set_state", "item_id":appended["item_id"], "state":"active", "eta_ms":30_000_000
        });
        let mut reply = call(&store, &holder, BOARD_OP, request.clone()).unwrap();
        let note = reply["note"].as_str().unwrap();
        assert!(note.contains("1970-01-01T06:00:00.100Z"), "{note}");
        assert!(note.contains("remind-at timer"), "{note}");

        let projected = call(&store, &holder, BOARD_READ_OP, board_read()).unwrap();
        let flow = projected["laneBlocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|lane| lane["id"] == reply["lane_id"])
            .unwrap();
        assert_eq!(flow["items"][0]["eta_ms"], 21_600_100);

        let events = board_events(&conn);
        reply["replayed"] = json!(true);
        assert_eq!(call(&store, &holder, BOARD_OP, request).unwrap(), reply);
        assert_eq!(board_events(&conn), events);
    }

    #[test]
    fn board_receipt_replay_preserves_original_result_without_another_event() {
        let (_dir, store, conn, holder) = board_fixture();
        let mut request = board_append("durable-key");
        let reply = call(&store, &holder, BOARD_OP, request.clone()).unwrap();
        let events = board_events(&conn);
        let mut expected = reply;
        expected["replayed"] = json!(true);
        assert_eq!(
            call(&store, &holder, BOARD_OP, request.clone()).unwrap(),
            expected
        );
        assert_eq!(board_events(&conn), events);
        request["operation"]["text"] = json!("Different payload");
        let error = call(&store, &holder, BOARD_OP, request).unwrap_err();
        assert_eq!(error.code, "sink_input_conflict");
        assert_eq!(
            error.message,
            "This receipt key was already used for a different request."
        );
        assert_eq!(board_events(&conn), events);
    }

    fn call(
        store: &AlfonsoCoreStore,
        holder: &StatusLineHolder,
        method: &str,
        params: Value,
    ) -> Result<Value, SinkError> {
        dispatch_test(store, holder, Some("reserved:basal"), method, params, 100)
    }
    #[test]
    fn sink_digest_receipt_replay_preserves_fire_and_policy_derivation() {
        // The reply names the inbox item, and a replay returns that same item
        // without changing its attention.
        let (_dir, store, conn, holder) = fixture(true);
        let mut request = digest();
        request["action"] = json!("piggyback");
        let reply = call(&store, &holder, DIGEST_OP, request.clone()).unwrap();
        assert_eq!(reply["disposition"], "stored");
        assert_eq!(reply["replayed"], false);
        let items = digest_items(&store, "ag_test");
        assert_eq!(items.len(), 1);
        assert_eq!(reply["fire_id"], json!(items[0].item_id));
        assert_eq!(items[0].delegated_source, "flow-x");
        assert_eq!(
            items[0].notice.attention,
            cortexkit_role_agent_inbox::post::Attention::Ride
        );
        assert_eq!(items[0].notice.deliver_after_ms, Some(100));
        assert!(digest_text(&items[0]).contains("Title"));
        let replay = call(&store, &holder, DIGEST_OP, request).unwrap();
        assert_eq!(
            replay,
            json!({"disposition":"stored", "fire_id":reply["fire_id"], "replayed":true})
        );
        let count: i64 = conn
            .query_row(
                "SELECT count(*) FROM inbox_item WHERE family='flow_digest'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        let unchanged = digest_items(&store, "ag_test");
        assert_eq!(unchanged.len(), 1);
        assert_eq!(
            unchanged[0].notice.attention,
            cortexkit_role_agent_inbox::post::Attention::Ride
        );
        let mut requested_rider = digest();
        requested_rider["run_id"] = json!("run-rider");
        requested_rider["action"] = json!("piggyback");
        call(&store, &holder, DIGEST_OP, requested_rider).unwrap();
        let inbox = digest_items(&store, "ag_test");
        assert_eq!(inbox.len(), 2);
        let rider = inbox
            .iter()
            .find(|i| i.notice.idempotency_key.contains("run-rider"))
            .unwrap();
        assert_eq!(
            rider.notice.attention,
            cortexkit_role_agent_inbox::post::Attention::Ride
        );
    }
    #[test]
    fn sink_digest_receipt_refuses_mismatched_payload() {
        let (_dir, store, _conn, holder) = fixture(true);
        call(&store, &holder, DIGEST_OP, digest()).unwrap();
        for (field, value) in [
            ("action", json!("silent")),
            ("created_at", json!(91)),
            ("due_at", json!(101)),
            ("body", json!("changed")),
            ("agent", json!("ag_other")),
            ("flow_version", json!(2)),
            ("due_at", json!(-1)),
        ] {
            let mut changed = digest();
            if field == "body" {
                changed["item"]["body"] = value;
            } else {
                changed[field] = value;
            }
            assert_eq!(
                call(&store, &holder, DIGEST_OP, changed).unwrap_err().code,
                "sink_input_conflict"
            );
        }
    }
    #[test]
    fn a_digest_repeated_with_or_without_the_flow_title_is_the_same_request() {
        for (first, second) in [
            (Some("Nightly CI"), None),
            (None, Some("Nightly CI")),
            (Some("Nightly CI"), Some("Renamed")),
        ] {
            let (_dir, store, _conn, holder) = fixture(true);
            let request = |title: Option<&str>| {
                let mut request = digest();
                if let Some(title) = title {
                    request["flow_title"] = json!(title);
                }
                request
            };
            let stored = call(&store, &holder, DIGEST_OP, request(first)).unwrap();
            let mut repeated = call(&store, &holder, DIGEST_OP, request(second)).unwrap();
            assert_eq!(repeated["replayed"], true);
            repeated["replayed"] = json!(false);
            assert_eq!(repeated, stored);
            let items = digest_items(&store, "ag_test");
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].source["flow_name"], first.unwrap_or("x"));
        }
    }
    #[test]
    fn sink_digest_claim_without_state_is_stored_unclaimed() {
        // Group (e) moved digests to the inbox: a digest with a claim block
        // files one pending item; there is no claimed wake fire to inspect.
        let (_dir, store, _conn, holder) = fixture(true);
        let mut params = digest();
        params["claim"] = json!({"episode":"ep_test"});
        assert_eq!(
            call(&store, &holder, DIGEST_OP, params).unwrap()["disposition"],
            "stored"
        );
        assert_eq!(digest_items(&store, "ag_test").len(), 1);
    }
    #[test]
    fn sink_digest_item_limits_and_strict_decoding() {
        let (_dir, store, _conn, holder) = fixture(true);
        let mut mutations = Vec::new();
        for (field, value) in [
            ("title", json!("t".repeat(201))),
            ("body", json!("b".repeat(4097))),
            ("data", json!([])),
            ("data", json!({"x":"d".repeat(8192)})),
            ("links", json!(vec![json!({"kind":"work","id":"wi_x"}); 9])),
            ("links", json!([{"kind":"url","url":"javascript:alert(1)"}])),
        ] {
            let mut params = digest();
            params["item"][field] = value;
            mutations.push(params);
        }
        let mut empty = digest();
        empty["item"]["title"] = json!("");
        empty["item"]["body"] = json!("");
        mutations.push(empty);
        let mut unknown = digest();
        unknown["principal"] = json!("reserved:basal");
        mutations.push(unknown);
        // Each refusal names the field it rejected, in the order mutated above.
        let mut fields = [
            "item.title",
            "item.body",
            "item.data",
            "item.data",
            "item.links",
            "item.links[0].url",
            "item.title",
            "unknown field `principal`",
        ]
        .into_iter();
        for params in mutations {
            let error = call(&store, &holder, DIGEST_OP, params).unwrap_err();
            assert_eq!(error.code, "sink_item_invalid");
            assert!(
                fields
                    .next()
                    .is_some_and(|field| error.message.contains(field)),
                "{}",
                error.message
            );
        }
    }
    #[test]
    fn sink_digest_keeps_data_in_the_stored_projection_but_omits_it_from_model_render() {
        let (_dir, store, _conn, holder) = fixture(true);
        let mut params = digest();
        params["action"] = json!("piggyback");
        params["item"] = json!({
            "title":"Nightly CI",
            "body":"First sentence. Second entry, still as authored.",
            "data":{
                "record_id":"phone-data-record-42",
                "observed_at_ms":1_700_000_000_123_i64,
                "observation_times":[1_700_000_000_123_i64,1_700_000_000_456_i64],
                "entries":[{"body":"First sentence. Second entry, still as authored."}]
            },
            "links":[{"kind":"url","url":"https://example.com/a"}]
        });
        let reply = call(&store, &holder, DIGEST_OP, params).unwrap();
        assert_eq!(reply["disposition"], "stored");
        let items = digest_items(&store, "ag_test");
        assert_eq!(items.len(), 1);
        let item = &items[0];
        let expected_data = json!({
            "record_id":"phone-data-record-42",
            "observed_at_ms":1_700_000_000_123_i64,
            "observation_times":[1_700_000_000_123_i64,1_700_000_000_456_i64],
            "entries":[{"body":"First sentence. Second entry, still as authored."}]
        });
        let stored_projection = item.source["machine_value"].clone();
        assert_eq!(
            stored_projection,
            json!({
                "title":"Nightly CI",
                "body":"First sentence. Second entry, still as authored.",
                "data":expected_data.clone(),
                "links":[{"kind":"url","url":"https://example.com/a"}]
            })
        );
        assert_eq!(stored_projection["data"], expected_data);
        let rendered = digest_text(item);
        // The line above the text names the flow, so the text doesn't.
        assert!(
            rendered.starts_with("Nightly CI\n  First sentence. Second entry, still as authored."),
            "{rendered}"
        );
        assert!(
            rendered.contains("\n  url \"https://example.com/a\""),
            "{rendered}"
        );
        assert_eq!(
            rendered
                .matches("First sentence. Second entry, still as authored.")
                .count(),
            1,
            "{rendered}"
        );
        assert!(!rendered.contains("phone-data-record-42"), "{rendered}");
        assert!(!rendered.contains("record_id"), "{rendered}");
        assert!(!rendered.contains("\"entries\":"), "{rendered}");
        assert!(!rendered.contains("observation_times"), "{rendered}");
        assert!(!rendered.contains("1700000000123"), "{rendered}");
    }
    #[test]
    fn sink_digest_item_refusals_name_the_field_and_reason() {
        let (_dir, store, _conn, holder) = fixture(true);
        let mut unknown = digest();
        unknown["item"]["severity"] = json!("high");
        let error = call(&store, &holder, DIGEST_OP, unknown).unwrap_err();
        assert_eq!(error.code, "sink_item_invalid");
        assert!(
            error.message.contains("item") && error.message.contains("unknown field `severity`"),
            "{}",
            error.message
        );
        let mut missing = digest();
        missing["item"] = json!({"body":"All green"});
        let error = call(&store, &holder, DIGEST_OP, missing).unwrap_err();
        assert_eq!(error.code, "sink_item_invalid");
        assert!(
            error.message.contains("item: missing field `title`"),
            "{}",
            error.message
        );
        let mut wrong_type = digest();
        wrong_type["item"]["links"] = json!({"kind":"url"});
        let error = call(&store, &holder, DIGEST_OP, wrong_type).unwrap_err();
        assert_eq!(error.code, "sink_item_invalid");
        assert!(
            error.message.contains("item.links: invalid type"),
            "{}",
            error.message
        );
    }
    #[test]
    fn sink_digest_exact_reply_shapes_for_all_dispositions() {
        assert_eq!(
            digest_reply(DigestDisposition::Stored, Some("wf_test".into()), false),
            json!({"disposition":"stored", "fire_id":"wf_test", "replayed":false})
        );
    }
    #[test]
    fn sink_digest_whole_item_limit_and_closed_dispositions() {
        let mut params = digest();
        params["item"]["title"] = json!("é".repeat(200));
        params["item"]["body"] = json!("b".repeat(4096));
        params["item"]["links"] =
            json!([{"kind":"url","url":format!("https://example.com/{}", "x".repeat(17000))}]);
        let item: Item = serde_json::from_value(params["item"].clone()).unwrap();
        assert_eq!(validate_item(&item).unwrap_err().code, "sink_item_invalid");
        params["item"]["links"] = json!(vec![json!({"kind":"work","id":"wi_x"}); 8]);
        let item: Item = serde_json::from_value(params["item"].clone()).unwrap();
        assert!(validate_item(&item).is_ok());
        let disposition: DigestDisposition = serde_json::from_value(json!("stored")).unwrap();
        assert_eq!(serde_json::to_value(disposition).unwrap(), json!("stored"));
        for name in ["claim_in_fallback", "episode_ended", "recorded"] {
            assert!(serde_json::from_value::<DigestDisposition>(json!(name)).is_err());
        }
        for name in ["published", "no_live_session"] {
            let disposition: StatusDisposition = serde_json::from_value(json!(name)).unwrap();
            assert_eq!(serde_json::to_value(disposition).unwrap(), json!(name));
        }
        assert!(serde_json::from_value::<StatusDisposition>(json!("stored")).is_err());
    }
    #[test]
    fn sink_status_no_live_session_receipt_replays_without_derivation() {
        let (_dir, store, conn, holder) = fixture(true);
        let reply = call(&store, &holder, STATUS_OP, status()).unwrap();
        assert_eq!(
            reply,
            json!({"disposition":"no_live_session", "accepted_revision":null, "segment":null, "scope":null, "replayed":false})
        );
        conn.execute("UPDATE agent SET residence_machine_id='sink_local',residence_harness='opencode',residence_address_json='{\"server\":\"srv_test\",\"session\":\"ses_test\",\"version\":1}',residence_epoch=1,residence_state='live' WHERE agent_id='ag_test'", []).unwrap();
        let mut expected_replay = reply.clone();
        expected_replay["replayed"] = json!(true);
        assert_eq!(
            call(&store, &holder, STATUS_OP, status()).unwrap(),
            expected_replay
        );
        let mut changed = status();
        changed["text"] = json!("Changed");
        assert_eq!(
            call(&store, &holder, STATUS_OP, changed).unwrap_err().code,
            "sink_input_conflict"
        );
    }

    #[test]
    fn sink_status_name_and_id_share_receipt_without_rederiving() {
        for initial_selector in ["TEST", "ag_test"] {
            let (_dir, store, conn, holder) = fixture(true);
            conn.execute_batch("INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES('ag_test','assistant','sink-test','test','TEST',1);").unwrap();
            let mut params = status();
            params["agent"] = json!(initial_selector);
            let mut reply = call(&store, &holder, STATUS_OP, params).unwrap();
            assert_eq!(reply["disposition"], "no_live_session");
            reply["replayed"] = json!(true);

            // With a live session, handling the alias as a fresh status request
            // would publish instead of replaying the original no-session result.
            conn.execute("UPDATE agent SET residence_machine_id='sink_local',residence_harness='opencode',residence_address_json='{\"server\":\"srv_test\",\"session\":\"ses_test\",\"version\":1}',residence_epoch=1,residence_state='live' WHERE agent_id='ag_test'", []).unwrap();
            for selector in ["ag_test", "TEST", "test"] {
                let mut params = status();
                params["agent"] = json!(selector);
                assert_eq!(
                    call(&store, &holder, STATUS_OP, params.clone()).unwrap(),
                    reply
                );
                params["text"] = json!("Changed");
                assert_eq!(
                    call(&store, &holder, STATUS_OP, params).unwrap_err().code,
                    "sink_input_conflict"
                );
            }
            let keys: Vec<String> = conn
                .prepare("SELECT request_key FROM flow_sink_receipt")
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            assert_eq!(keys, [r#"["sink.status","flow-x","ag_test",10]"#]);
            assert!(holder
                .line(&["session:ses_test".into()], 101)
                .unwrap()
                .segments
                .is_empty());
        }
    }

    #[test]
    fn sink_status_legacy_id_receipts_replay_and_name_receipts_cut_over() {
        for legacy_selector in ["ag_test", "TEST"] {
            let (_dir, store, conn, holder) = fixture(true);
            conn.execute_batch("INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES('ag_test','assistant','sink-test','test','TEST',1);").unwrap();
            let mut legacy_params = status();
            legacy_params["agent"] = json!(legacy_selector);
            let legacy_key = json!([STATUS_OP, "flow-x", legacy_selector, 10]).to_string();
            let legacy_digest = payload_digest(&legacy_params).unwrap();
            let legacy_reply = json!({"disposition":"no_live_session", "accepted_revision":null, "segment":null, "scope":null, "replayed":false});
            conn.execute(
                "INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json) VALUES(?1,?2,?3)",
                rusqlite::params![legacy_key, legacy_digest, legacy_reply.to_string()],
            ).unwrap();
            conn.execute("UPDATE agent SET residence_machine_id='sink_local',residence_harness='opencode',residence_address_json='{\"server\":\"srv_test\",\"session\":\"ses_test\",\"version\":1}',residence_epoch=1,residence_state='live' WHERE agent_id='ag_test'", []).unwrap();

            let mut params = status();
            params["agent"] = json!("TEST");
            let reply = call(&store, &holder, STATUS_OP, params).unwrap();
            if legacy_selector == "ag_test" {
                let mut expected = legacy_reply;
                expected["replayed"] = json!(true);
                assert_eq!(reply, expected);
            } else {
                assert_eq!(
                    reply,
                    json!({"disposition":"published", "accepted_revision":10, "segment":"flow:flow-x", "scope":"session:ses_test", "replayed":false})
                );
            }
            let mut expected = reply;
            expected["replayed"] = json!(true);
            assert_eq!(
                call(&store, &holder, STATUS_OP, status()).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn sink_status_publishes_after_modules_with_40_character_share() {
        let (_dir, store, conn, holder) = fixture(true);
        conn.execute("UPDATE agent SET residence_machine_id='sink_local',residence_harness='opencode',residence_address_json='{\"server\":\"srv_test\",\"session\":\"ses_test\",\"version\":1}',residence_epoch=1,residence_state='live' WHERE agent_id='ag_test'", []).unwrap();
        holder
            .publish_segment(
                &StatusConnectionId::new("module"),
                "zzz",
                "session:ses_test",
                "Module",
                1000,
                1,
                None,
                100,
            )
            .unwrap();
        let mut params = status();
        params["text"] = json!("é".repeat(60));
        let reply = call(&store, &holder, STATUS_OP, params.clone()).unwrap();
        assert_eq!(
            reply,
            json!({"disposition":"published", "accepted_revision":10, "segment":"flow:flow-x", "scope":"session:ses_test", "replayed":false})
        );
        let mut expected_replay = reply.clone();
        expected_replay["replayed"] = json!(true);
        assert_eq!(
            call(&store, &holder, STATUS_OP, params).unwrap(),
            expected_replay
        );
        holder
            .publish_segment(
                &StatusConnectionId::new("module"),
                "flow",
                "session:ses_test",
                "Unrelated",
                1000,
                1,
                None,
                100,
            )
            .unwrap();
        let line = holder.line(&["session:ses_test".into()], 101).unwrap();
        assert_eq!(line.segments.last().unwrap().module, "flow:flow-x");
        assert_eq!(line.segments.last().unwrap().text.chars().count(), 60);
        assert_eq!(
            line.line,
            format!("Unrelated • Module • {}", "é".repeat(40))
        );
        let mut older = status();
        older["revision"] = json!(9);
        older["text"] = json!("Older");
        let older_reply = call(&store, &holder, STATUS_OP, older).unwrap();
        assert_eq!(
            older_reply,
            json!({"disposition":"published", "accepted_revision":10, "segment":"flow:flow-x", "scope":"session:ses_test", "replayed":false})
        );
        assert_eq!(
            holder
                .line(&["session:ses_test".into()], 101)
                .unwrap()
                .segments
                .last()
                .unwrap()
                .text,
            "é".repeat(60)
        );
        assert!(holder
            .line(&["session:ses_test".into()], 1101)
            .unwrap()
            .segments
            .is_empty());
    }
    #[test]
    fn sink_status_requires_valid_text() {
        let (_dir, store, _conn, holder) = fixture(true);
        for text in ["x".repeat(201), "line\nnext".into()] {
            let mut params = status();
            params["text"] = json!(text);
            assert_eq!(
                call(&store, &holder, STATUS_OP, params).unwrap_err().code,
                "sink_item_invalid"
            );
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
fn test_authority() -> FlowSinkAuthority<'static> {
    FlowSinkAuthority::Basal {
        agent_id: Some("ag_test"),
        code_hash: Some("0000000000000000000000000000000000000000000000000000000000000000"),
        basal_owned_scope: true,
    }
}

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn dispatch_test(
    store: &AlfonsoCoreStore,
    holder: &StatusLineHolder,
    principal: Option<&str>,
    method: &str,
    params: Value,
    now: u64,
) -> Result<Value, SinkError> {
    dispatch_test_as(
        store,
        holder,
        principal,
        method,
        params,
        now,
        Some("ag_test"),
    )
}

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn dispatch_test_as(
    store: &AlfonsoCoreStore,
    holder: &StatusLineHolder,
    principal: Option<&str>,
    method: &str,
    params: Value,
    now: u64,
    agent_id: Option<&str>,
) -> Result<Value, SinkError> {
    if principal != Some(crate::flow_relay::BASAL_PRINCIPAL) {
        return Err(refuse("sink_principal_refused"));
    }
    if method == BOARD_READ_OP {
        return basal_authority::read_board(
            store,
            params,
            Some(&basal_authority::BoardAudience::All),
            test_authority(),
            now,
        );
    }
    let FlowSinkAuthority::Basal {
        code_hash,
        basal_owned_scope,
        ..
    } = test_authority();
    let authority = FlowSinkAuthority::Basal {
        agent_id,
        code_hash,
        basal_owned_scope,
    };
    if method == ROOM_POST_OP {
        return match room_post::admit(store, params, now, authority)? {
            room_post::Step::Answered(reply) => Ok(reply),
            room_post::Step::Sent { .. } => Err(room_post::still_on_its_way()),
        };
    }
    dispatch_authorized(
        store,
        holder,
        principal,
        method,
        params,
        now,
        Instant::now(),
        authority,
    )
}
