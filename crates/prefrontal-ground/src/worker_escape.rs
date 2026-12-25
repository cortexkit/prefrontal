//! Worker sandbox-escape requests: the three module operations the shell
//! provider calls when a worker asks to run a command outside its sandbox.
//!
//! The shell provider (AFT) owns the sandbox and decides when to ask. It calls
//! `worker.escape_request` on a management route carrying the worker's own
//! scope. When the worker's head can be reached, core records the request,
//! files a question in the head's inbox and answers `pending`; the provider
//! then long-polls `worker.escape_wait` for the head's answer. When no head can
//! be reached, the answer is `forward` at once and the provider asks the person
//! as it would have without core. `worker.escape_cancel` closes a request whose
//! tool call ended first.
//!
//! The head answers `ran` (it ran the command itself and returns the output),
//! `declined` (with an optional note) or `forward`. No answer lets the shell
//! provider run the command unsandboxed: that decision stays with the person.

use std::sync::Arc;
use std::time::Duration;

use prefrontal_core_store::session_scope::SessionScopeKind;
use prefrontal_core_store::worker_escape::{EscapeHead, EscapeRequest, EscapeState, NewEscape};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::{
    manifest::{ManagementOperation, ManagementOperationKind},
    scope::{ScopeKind, ScopeStamp},
    Principal,
};

pub mod head;

pub const REQUEST_OP: &str = "worker.escape_request";
pub const WAIT_OP: &str = "worker.escape_wait";
pub const CANCEL_OP: &str = "worker.escape_cancel";
/// Declared in core's manifest so the shell provider calls these operations
/// only where a core that serves them is running.
pub const CAPABILITY: &str = "worker-escape/v1";
/// Modules that may call: the shell provider, which owns the sandbox check.
/// Every other module carrying a worker scope is refused.
pub const CALLERS: &[&str] = &["aft"];

pub const COMMAND_MAX_BYTES: usize = 16 * 1024;
pub const FOLDER_MAX_BYTES: usize = 4 * 1024;
pub const REASON_MAX_BYTES: usize = 4 * 1024;
pub const KEY_MAX_BYTES: usize = 512;
/// The head's reply text is cut to this many bytes, marker included.
pub const OUTPUT_MAX_BYTES: usize = 64 * 1024;
/// The longest a single `worker.escape_wait` call holds before answering `pending`.
pub const WAIT_MAX_MS: u64 = 100_000;

pub const NOT_PERMITTED: &str = "not_permitted";
pub const INVALID_PARAMS: &str = "invalid_params";
pub const NOT_FOUND: &str = "not_found";
pub const REQUEST_WITHDRAWN: &str = "request_withdrawn";

pub fn handles(method: &str) -> bool {
    matches!(method, REQUEST_OP | WAIT_OP | CANCEL_OP)
}

pub fn operations() -> impl Iterator<Item = ManagementOperation> {
    [
        (REQUEST_OP, ManagementOperationKind::Mutate, "Shell provider only, on a worker's scope: put a worker's request to run a command outside its sandbox to the Fonso that started it (request_key, command, folder, reason, shell, tool_call_id?). Answers pending with a request_id, or decision forward when no head can be reached."),
        (WAIT_OP, ManagementOperationKind::Query, "Shell provider only, on the same worker scope: wait up to budget_ms (at most 100000) for the head's answer to request_id. Answers state pending, or decision ran (output), declined (note?) or forward."),
        (CANCEL_OP, ManagementOperationKind::Mutate, "Shell provider only, on the same worker scope: the tool call ended. Supply exactly one of request_id and request_key. A pending request is withdrawn from the head and answers cancelled true; an answered one keeps its answer and returns it with cancelled false. Cancelling by key answers cancelled true even for a key not seen yet, and a later request with that key is refused with request_withdrawn. Repeating a cancel is harmless."),
    ]
    .into_iter()
    .map(|(name, kind, description)| ManagementOperation {
        name: name.to_owned(),
        kind,
        description: Some(description.to_owned()),
    })
}

/// A refusal sent as a module error. `field` names the parameter that was wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
    pub field: Option<&'static str>,
}

impl Refusal {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            field: None,
        }
    }

    fn invalid(field: &'static str, message: impl Into<String>) -> Self {
        Self {
            code: INVALID_PARAMS,
            message: format!("{field}: {}", message.into()),
            field: Some(field),
        }
    }

    fn outcome(self) -> HandlerOutcome {
        match self.field {
            Some(field) => HandlerOutcome::ErrorWithDetail {
                code: self.code.to_owned(),
                message: self.message,
                detail: json!({"field": field}),
            },
            None => HandlerOutcome::Error {
                code: self.code.to_owned(),
                message: self.message,
            },
        }
    }
}

fn storage(error: impl std::fmt::Display) -> Refusal {
    tracing::error!(%error, "worker escape request hit a store error");
    Refusal::new(
        "internal_error",
        "prefrontal could not read or write its escape-request records. Retry the call unchanged: a repeat of a call that already took effect gets the same answer.",
    )
}

/// The route facts the daemon attested for this call.
#[derive(Clone, Copy)]
pub struct Route<'a> {
    pub principal: Option<&'a Principal>,
    pub scope: Option<&'a ScopeStamp>,
}

/// Only the shell provider, on a route carrying a core-issued worker scope.
/// A head scope, an unscoped route and any other module are refused.
pub fn admit<'a>(route: Route<'a>) -> Result<&'a ScopeStamp, Refusal> {
    let caller = match route.principal {
        Some(Principal::Reserved { module_id })
            if CALLERS
                .iter()
                .any(|caller| prefrontal_core::identity::same_module(module_id, caller)) =>
        {
            module_id
        }
        _ => {
            return Err(Refusal::new(
                NOT_PERMITTED,
                "worker escape requests are accepted only from the shell provider module",
            ))
        }
    };
    route
        .scope
        .filter(|scope| {
            scope.kind == ScopeKind::Worker
                && matches!(&scope.owner, Principal::Reserved { module_id }
                    if prefrontal_core::identity::same_module(module_id, prefrontal_core::MODULE_ID))
        })
        .ok_or_else(|| {
            Refusal::new(
                NOT_PERMITTED,
                format!("{caller} must call worker escape operations on a route carrying the worker's own prefrontal scope"),
            )
        })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    method: String,
    params: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestParams {
    request_key: Value,
    command: Value,
    folder: Value,
    reason: Value,
    shell: Value,
    #[serde(default)]
    tool_call_id: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WaitParams {
    request_id: Value,
    budget_ms: Value,
}

#[derive(Deserialize)]
#[serde(
    untagged,
    deny_unknown_fields,
    expecting = "expected exactly one of request_id and request_key"
)]
enum CancelParams {
    Id { request_id: Value },
    Key { request_key: Value },
}

fn text<'a>(
    value: &'a Value,
    field: &'static str,
    max: usize,
    allow_empty: bool,
) -> Result<&'a str, Refusal> {
    let text = value
        .as_str()
        .ok_or_else(|| Refusal::invalid(field, "must be a string"))?;
    if !allow_empty && text.trim().is_empty() {
        return Err(Refusal::invalid(field, "must not be empty"));
    }
    if text.len() > max {
        return Err(Refusal::invalid(
            field,
            format!("must be at most {max} bytes; it is {}", text.len()),
        ));
    }
    if text.contains('\0') {
        return Err(Refusal::invalid(field, "must not contain NUL"));
    }
    Ok(text)
}

/// Whether a path that another module sent is written as an absolute one, on
/// POSIX (`/…`) or on Windows (`C:\…`, `C:/…`, `\\server\…`). Goes by the form
/// alone, so recorded messages of either system read the same everywhere.
pub fn is_absolute_form(path: &str) -> bool {
    let bytes = path.as_bytes();
    path.starts_with('/')
        || path.starts_with("\\\\")
        || (bytes.len() >= 3
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && matches!(bytes[2], b'\\' | b'/'))
}

struct Validated<'a> {
    request_key: &'a str,
    command: &'a str,
    folder: &'a str,
    reason: &'a str,
    shell: &'a str,
    tool_call_id: Option<&'a str>,
}

fn validate_request(params: &RequestParams) -> Result<Validated<'_>, Refusal> {
    let request_key = text(&params.request_key, "request_key", KEY_MAX_BYTES, false)?;
    let command = text(&params.command, "command", COMMAND_MAX_BYTES, false)?;
    let folder = text(&params.folder, "folder", FOLDER_MAX_BYTES, false)?;
    if !is_absolute_form(folder) {
        return Err(Refusal::invalid("folder", "must be an absolute path"));
    }
    let reason = text(&params.reason, "reason", REASON_MAX_BYTES, true)?;
    let shell = match params.shell.as_str() {
        Some(shell @ ("bash" | "powershell")) => shell,
        _ => {
            return Err(Refusal::invalid(
                "shell",
                "must be \"bash\" or \"powershell\"",
            ))
        }
    };
    let tool_call_id = match &params.tool_call_id {
        Value::Null => None,
        value => Some(text(value, "tool_call_id", KEY_MAX_BYTES, false)?),
    };
    Ok(Validated {
        request_key,
        command,
        folder,
        reason,
        shell,
        tool_call_id,
    })
}

fn request_id(value: &Value) -> Result<&str, Refusal> {
    let id = text(value, "request_id", KEY_MAX_BYTES, false)?;
    if !id.starts_with(prefrontal_core_store::worker_escape::ID_PREFIX) {
        return Err(Refusal::invalid(
            "request_id",
            "is not an escape request id",
        ));
    }
    Ok(id)
}

fn decode<T: for<'de> Deserialize<'de>>(params: Value) -> Result<T, Refusal> {
    if !params.is_object() {
        return Err(Refusal::new(INVALID_PARAMS, "params: must be an object"));
    }
    serde_json::from_value(params)
        .map_err(|error| Refusal::new(INVALID_PARAMS, format!("params: {error}")))
}

/// The reply the shell provider reads for a request in its current state.
/// `with_id` adds the request id to a pending or cancelled reply.
pub fn reply(row: &EscapeRequest, with_id: bool) -> Value {
    let mut reply = match row.state {
        EscapeState::Pending => json!({"state": "pending"}),
        EscapeState::Ran => {
            json!({"decision": "ran", "output": row.output.as_deref().unwrap_or("")})
        }
        EscapeState::Declined => match &row.note {
            Some(note) => json!({"decision": "declined", "note": note}),
            None => json!({"decision": "declined"}),
        },
        EscapeState::Forward => json!({"decision": "forward"}),
        EscapeState::Cancelled => json!({"state": "cancelled"}),
    };
    if with_id && matches!(row.state, EscapeState::Pending | EscapeState::Cancelled) {
        reply["request_id"] = json!(row.request_id);
    }
    reply
}

fn request_reply(row: &EscapeRequest) -> Result<Value, Refusal> {
    if row.key_withdrawn() {
        return Err(Refusal::new(
            REQUEST_WITHDRAWN,
            "This request key was withdrawn when its tool call ended. Send a new request with a new key.",
        ));
    }
    Ok(reply(row, true))
}

/// The worker execution and head a request goes to, or `None` when no head can
/// be reached now: the session is not a task-backed worker (a sidekick or a
/// consult seat), its scope or its head's scope ended or changed epoch, the
/// head retired, lives elsewhere or sleeps under a move hold, or the worker's
/// execution already ended.
fn reachable_head(
    store: &AlfonsoCoreStore,
    scope: &ScopeStamp,
    now: i64,
) -> Result<Option<(String, String, String)>, Refusal> {
    use prefrontal_core_store::worker_describe::ScopeSubject;
    let Some(row) = store
        .session_scope_for_ref(&scope.scope_ref)
        .map_err(storage)?
        .filter(|row| {
            row.kind == SessionScopeKind::Worker
                && row.removed_at.is_none()
                && row.scope_epoch == scope.scope_epoch
                && row.bound_session.is_some()
        })
    else {
        return Ok(None);
    };
    let (Some(task), Some(parent)) = (row.task_id, row.parent) else {
        return Ok(None);
    };
    // Only a task-backed worker (a Mason or another worker execution) has a
    // head to ask; sidekicks and consult seats answer to no inbox here.
    let subject = store.scoped_work(&scope.scope_ref, now).map_err(storage)?;
    if !matches!(subject.map(|work| work.subject), Some(ScopeSubject::Mason { task_id, .. }) if task_id == task)
    {
        return Ok(None);
    }
    let Some(head) = store
        .session_scope_for_ref(&parent.scope_ref)
        .map_err(storage)?
        .filter(|row| {
            row.kind == SessionScopeKind::Head
                && row.removed_at.is_none()
                && row.scope_epoch == parent.scope_epoch
                && row.bound_session.is_some()
        })
        .and_then(|row| row.agent_id)
    else {
        return Ok(None);
    };
    if store.worker_escape_task_ended(&task).map_err(storage)?
        || !store.worker_escape_head_live(&head, now).map_err(storage)?
    {
        return Ok(None);
    }
    Ok(Some((task, head, parent.scope_ref)))
}

/// Bring a pending request up to date with its worker and head before
/// answering from it: a request whose execution ended is cancelled, and one
/// whose head can no longer be reached resolves to `forward`. A request the
/// head-scope trigger already forwarded gets its question withdrawn here.
pub fn settle(
    store: &AlfonsoCoreStore,
    row: EscapeRequest,
    now: i64,
) -> Result<EscapeRequest, Refusal> {
    if row.state != EscapeState::Pending {
        if row.resolution.as_deref() == Some("head_gone") && row.inbox_item_id.is_some() {
            store
                .worker_escape_withdraw_closed(&row.request_id, now)
                .map_err(storage)?;
        }
        return Ok(row);
    }
    let (Some(task), Some(head)) = (row.task_id.as_deref(), row.head_agent_id.as_deref()) else {
        return Ok(row);
    };
    if store.worker_escape_task_ended(task).map_err(storage)? {
        store
            .worker_escape_cancel_for_task(task, "task_ended", now)
            .map_err(storage)?;
    } else if !head_scope_live(store, &row, head)?
        || !store.worker_escape_head_live(head, now).map_err(storage)?
    {
        store
            .worker_escape_resolve(
                &row.request_id,
                EscapeState::Forward,
                None,
                "head_gone",
                now,
            )
            .map_err(storage)?;
    } else {
        return Ok(row);
    }
    store
        .worker_escape(&row.request_id)
        .map_err(storage)?
        .ok_or_else(|| storage("escape request vanished while settling"))
}

fn head_scope_live(
    store: &AlfonsoCoreStore,
    row: &EscapeRequest,
    head: &str,
) -> Result<bool, Refusal> {
    let Some(scope_ref) = row.head_scope_ref.as_deref() else {
        return Ok(false);
    };
    Ok(store
        .session_scope_for_ref(scope_ref)
        .map_err(storage)?
        .is_some_and(|scope| {
            scope.kind == SessionScopeKind::Head
                && scope.removed_at.is_none()
                && scope.bound_session.is_some()
                && scope.agent_id.as_deref() == Some(head)
        }))
}

/// `worker.escape_request`.
pub fn request(
    store: &AlfonsoCoreStore,
    scope: &ScopeStamp,
    params: Value,
    now: i64,
) -> Result<Value, Refusal> {
    let params: RequestParams = decode(params)?;
    let valid = validate_request(&params)?;
    if let Some(row) = store
        .worker_escape_by_key(&scope.scope_ref, valid.request_key)
        .map_err(storage)?
    {
        return request_reply(&settle(store, row, now)?);
    }
    let new = NewEscape {
        worker_scope_ref: &scope.scope_ref,
        request_key: valid.request_key,
        shell: valid.shell,
        command: valid.command,
        folder: valid.folder,
        reason: valid.reason,
        tool_call_id: valid.tool_call_id,
    };
    let target = reachable_head(store, scope, now)?;
    let head = target.as_ref().map(|(task, head, head_scope)| EscapeHead {
        task_id: task,
        head_agent_id: head,
        head_scope_ref: head_scope,
    });
    let work = match &head {
        Some(head) => head::work_label(store, head.task_id).map_err(storage)?,
        None => (String::new(), String::new()),
    };
    let row = store
        .worker_escape_record(
            &new,
            head.as_ref(),
            |id| head::question(&work.0, &work.1, id, &new),
            now,
        )
        .map_err(storage)?;
    request_reply(&row)
}

/// The request named by `request_id`, if this worker scope filed it. Another
/// worker's request reads as unknown, so its existence is not revealed.
fn own_request(
    store: &AlfonsoCoreStore,
    scope: &ScopeStamp,
    id: &str,
) -> Result<EscapeRequest, Refusal> {
    store
        .worker_escape(id)
        .map_err(storage)?
        .filter(|row| row.worker_scope_ref == scope.scope_ref)
        .ok_or_else(|| {
            Refusal::new(
                NOT_FOUND,
                format!("no escape request {id} was filed from this worker scope"),
            )
        })
}

/// `worker.escape_wait`: long-poll until the request closes or the budget runs
/// out. Commits to the request, the worker's execution, or its head's scope,
/// residence and holds wake the wait; nothing polls on a timer.
pub async fn wait(
    store: &Arc<AlfonsoCoreStore>,
    scope: &ScopeStamp,
    params: Value,
    clock: fn() -> i64,
) -> Result<Value, Refusal> {
    let params: WaitParams = decode(params)?;
    let id = request_id(&params.request_id)?.to_owned();
    let budget = params
        .budget_ms
        .as_u64()
        .ok_or_else(|| Refusal::invalid("budget_ms", "must be a non-negative integer"))?
        .min(WAIT_MAX_MS);
    // Subscribe before the first read so a commit between that read and the
    // wait leaves a wake instead of being missed.
    let changes = store.subscribe_worker_escape_changes();
    let changed = Arc::new(tokio::sync::Notify::new());
    changes.set_waker(Arc::new({
        let changed = Arc::clone(&changed);
        move || changed.notify_one()
    }));
    let deadline = tokio::time::Instant::now() + Duration::from_millis(budget);
    loop {
        let _ = changes.take();
        let row = settle(store, own_request(store, scope, &id)?, clock())?;
        if row.state != EscapeState::Pending {
            return Ok(reply(&row, false));
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(reply(&row, false));
        }
        tokio::select! {
            _ = changed.notified() => {}
            _ = tokio::time::sleep_until(deadline) => {}
        }
    }
}

/// `worker.escape_cancel`: the worker's tool call ended before an answer.
///
/// A pending request is cancelled and its question withdrawn from the head:
/// `{cancelled: true}`. A request the head (or core, for a head that is gone)
/// already answered keeps its answer, and the reply carries it exactly as
/// `worker.escape_wait` would, with `cancelled: false`. Cancelling by an id
/// that is unknown or belongs to another worker is a no-op. Cancelling by key
/// also prevents a later request with that key from the same worker scope,
/// even if the request has not arrived yet. Repeating either call is harmless.
pub fn cancel(
    store: &AlfonsoCoreStore,
    scope: &ScopeStamp,
    params: Value,
    now: i64,
) -> Result<Value, Refusal> {
    let cancelled = || json!({"cancelled": true});
    let row = match decode(params)? {
        CancelParams::Id { request_id: id } => {
            let id = request_id(&id)?;
            let Some(row) = store
                .worker_escape(id)
                .map_err(storage)?
                .filter(|row| row.worker_scope_ref == scope.scope_ref)
            else {
                return Ok(cancelled());
            };
            let row = settle(store, row, now)?;
            if row.state == EscapeState::Pending {
                store
                    .worker_escape_resolve(
                        id,
                        EscapeState::Cancelled,
                        None,
                        "worker_cancelled",
                        now,
                    )
                    .map_err(storage)?
                    .ok_or_else(|| storage("escape request vanished while cancelling"))?
                    .1
            } else {
                row
            }
        }
        CancelParams::Key { request_key } => {
            let key = text(&request_key, "request_key", KEY_MAX_BYTES, false)?;
            cancel_by_key(store, scope, key, now)?
        }
    };
    Ok(match row.state {
        EscapeState::Pending | EscapeState::Cancelled => cancelled(),
        _ => {
            let mut answer = reply(&row, false);
            answer["cancelled"] = json!(false);
            answer
        }
    })
}

fn cancel_by_key(
    store: &AlfonsoCoreStore,
    scope: &ScopeStamp,
    key: &str,
    now: i64,
) -> Result<EscapeRequest, Refusal> {
    if let Some(row) = store
        .worker_escape_by_key(&scope.scope_ref, key)
        .map_err(storage)?
    {
        // A request forwarded because the head went away keeps that answer.
        let row = settle(store, row, now)?;
        if row.key_withdrawn()
            || !matches!(row.state, EscapeState::Pending | EscapeState::Cancelled)
        {
            return Ok(row);
        }
    }
    store
        .worker_escape_cancel_by_key(&scope.scope_ref, key, now)
        .map_err(storage)
}

/// Serve one call from the management route. Returns `None` for any method
/// outside this family, so the caller's other handlers see it.
pub async fn serve(
    method_hint: Option<&str>,
    body: &[u8],
    route: Route<'_>,
    store: &Arc<AlfonsoCoreStore>,
    clock: fn() -> i64,
) -> Option<HandlerOutcome> {
    let in_family = match method_hint {
        Some(method) => handles(method),
        None => serde_json::from_slice::<Value>(body)
            .ok()
            .and_then(|value| value.get("method").and_then(Value::as_str).map(handles))
            .unwrap_or(false),
    };
    if !in_family {
        return None;
    }
    let result = async {
        let scope = admit(route)?.clone();
        // The generic decoder only supplies a routing hint: decode the
        // original bytes so extra members are refused, not dropped.
        let envelope: Envelope = serde_json::from_slice(body)
            .map_err(|error| Refusal::new(INVALID_PARAMS, format!("request: {error}")))?;
        match envelope.method.as_str() {
            REQUEST_OP | CANCEL_OP => {
                let store = Arc::clone(store);
                let method = envelope.method;
                tokio::task::spawn_blocking(move || {
                    if method == REQUEST_OP {
                        request(&store, &scope, envelope.params, clock())
                    } else {
                        cancel(&store, &scope, envelope.params, clock())
                    }
                })
                .await
                .unwrap_or_else(|error| Err(storage(error)))
            }
            WAIT_OP => wait(store, &scope, envelope.params, clock).await,
            _ => Err(Refusal::new(
                INVALID_PARAMS,
                "method: not a worker escape operation",
            )),
        }
    }
    .await;
    Some(match result {
        Ok(value) => serde_json::to_vec(&value)
            .map_or_else(|error| storage(error).outcome(), HandlerOutcome::Response),
        Err(refusal) => refusal.outcome(),
    })
}

#[cfg(test)]
mod tests;
