//! `page.bundle`: a sealed copy of an agent-written HTML page for the phone.
//!
//! The phone reads with the user's full authority, so it never reads a page's
//! folder itself: a scripted page could otherwise pull any file next to it,
//! including files the agent's own sandbox denies. Instead the provider that
//! serves the session's file tools (`page-collect/v1`) reads the page and its
//! relative references under that session's sandbox into a short-lived
//! snapshot. Core copies the snapshot into sealed artifacts, checking each
//! file's size and sha256, and seals a manifest naming them. The phone then
//! reads only those artifacts.
//!
//! The same op seals a page that is an ask's attachment (`page.bundle {ask,
//! artifact}`). Nothing has to be collected there: the bytes are already
//! stored. The attachment comes from the ask or from a sealed artifact the ask
//! lists, so core never reads one it is not allowed to read.
//!
//! The person's own apps also open a page from their artifact list
//! (`page.bundle {artifact}`, in `page_bundle_artifact.rs`).

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use base64::Engine;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core_store::agent_registry::{ResidenceHarness, ResolveSessionAgent};
use prefrontal_core_store::page_bundle::{NewPageBundle, PageBundleRecorded};
use prefrontal_core_store::session_scope::SessionScopeKind;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::ErrorBody;

use crate::op_error::ManagerOpError;

pub const OP: &str = "page.bundle";
/// The catalog capability of a provider that serves the three page ops below.
pub const CAPABILITY: &str = "page-collect/v1";
/// The plan capability of the tool that reads files for a session. A session
/// with a plan must collect its page through the module serving this.
pub const FILE_READ_CAPABILITY: &str = "code.read/v1";
pub const MANIFEST_MIME: &str = "application/vnd.alfonso.page-bundle+json";
pub const OP_COLLECT: &str = "page.collect";
pub const OP_READ: &str = "page.read";
pub const OP_RELEASE: &str = "page.release";
/// A bundle the phone has not asked for in this long is deleted.
pub const RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1000;
/// The largest range one `page.read` may return.
pub const READ_RANGE_BYTES: u64 = 1024 * 1024;

const OWNER: &str = prefrontal_core::MODULE_ID;
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// How far core follows a worker's parents to find the head agent owning it.
const OWNER_LOOKUP_DEPTH: usize = 8;

/// What core asks the provider to collect at most. A page may carry its pictures inside the
/// file, so it may be as large as any other file that the apps show. A provider whose own
/// ceiling is lower collects up to that.
pub fn limits() -> Value {
    json!({
        "entry_max_bytes": MAX_FILE_BYTES,
        "max_files": MAX_FILES,
        "max_file_bytes": MAX_FILE_BYTES,
        "max_total_bytes": MAX_TOTAL_BYTES,
        "import_depth": 1,
        "deadline_ms": 15_000,
    })
}
const MAX_FILES: usize = 64;
const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_TOTAL_BYTES: u64 = 64 * 1024 * 1024;

/// One provider reply: its body bytes and whether the frame was flagged binary.
#[derive(Debug, Clone)]
pub struct ProviderReply {
    pub body: Vec<u8>,
    pub binary: bool,
}

/// Why a provider call produced no usable reply.
#[derive(Debug, Clone)]
pub enum ProviderCallError {
    /// The provider answered with an Error frame.
    Refused(ErrorBody),
    /// The call never reached the provider, or its answer was lost.
    Transport(String),
}

/// The daemon catalog and management calls `page.bundle` needs. Production
/// talks to the subc daemon; tests answer the provider frames themselves.
#[async_trait::async_trait]
pub trait PageProviderPort: Send + Sync {
    async fn catalog(&self) -> Result<Vec<Value>, String>;
    async fn call(
        &self,
        provider: &str,
        request: Value,
    ) -> Result<ProviderReply, ProviderCallError>;
}

/// Calls the provider's management surface as core's own module principal,
/// the same route and identity core uses for AFT's `bash.kill_scope`.
pub struct SubcPageProviderPort {
    pub connection_file: PathBuf,
    /// The connection the catalog is read on. The calls go over it too: a page
    /// takes at least one per file, and each would otherwise connect again.
    pub catalog_consumer: crate::catalog_follower::CatalogSlot,
}

#[async_trait::async_trait]
impl PageProviderPort for SubcPageProviderPort {
    async fn catalog(&self) -> Result<Vec<Value>, String> {
        crate::catalog_follower::read_daemon_catalog_modules_for(
            &self.connection_file,
            &self.catalog_consumer,
            "",
            CAPABILITY,
        )
        .await
        .map_err(|error| error.message)
    }

    async fn call(
        &self,
        provider: &str,
        request: Value,
    ) -> Result<ProviderReply, ProviderCallError> {
        use subc_client_rs::{CallError, CallOptions};
        use subc_protocol::{BindIdentity, RouteTarget};
        let transport = |error: String| ProviderCallError::Transport(error);

        let consumer = crate::catalog_follower::shared_daemon_catalog_consumer(
            &self.connection_file,
            &self.catalog_consumer,
        )
        .await
        .map_err(|error| transport(error.message))?;
        let body = serde_json::to_vec(&request).map_err(|error| transport(error.to_string()))?;
        match crate::route_open::call_with_reply(
            &consumer,
            RouteTarget::ManagementSurface {
                module_id: provider.into(),
            },
            BindIdentity::new(OWNER, "page-bundle"),
            body,
            CallOptions {
                timeout: CALL_TIMEOUT,
                ..CallOptions::default()
            },
        )
        .await
        {
            Ok(reply) => Ok(ProviderReply {
                binary: reply.is_binary(),
                body: reply.into_body(),
            }),
            Err(CallError::Module(body)) => Err(ProviderCallError::Refused(body)),
            Err(error) => Err(transport(error.to_string())),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    harness: String,
    session: String,
    path: String,
}

/// `page.bundle {ask, artifact}`: the page is an attachment of an ask, already
/// stored, so nothing is collected from a session's folder.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AskRequestParams {
    ask: String,
    artifact: String,
}

enum RequestForm {
    Path(Request),
    Ask(AskRequestParams),
    Artifact(artifact_form::ArtifactRequestParams),
}

impl RequestForm {
    fn parse(params: Value) -> Result<Self, ErrorBody> {
        let object = params
            .as_object()
            .ok_or_else(|| refusal("invalid_request", format!("{OP}: params must be an object")))?;
        let form = if object.contains_key("path") {
            RequestForm::Path(
                serde_json::from_value(params)
                    .map_err(|error| refusal("invalid_request", format!("{OP}: {error}")))?,
            )
        } else if object.contains_key("ask") {
            RequestForm::Ask(
                serde_json::from_value(params)
                    .map_err(|error| refusal("invalid_request", format!("{OP}: {error}")))?,
            )
        } else if object.contains_key("artifact") {
            RequestForm::Artifact(
                serde_json::from_value(params)
                    .map_err(|error| refusal("invalid_request", format!("{OP}: {error}")))?,
            )
        } else {
            return Err(refusal(
                "invalid_request",
                format!("{OP}: a request names either path, or ask and artifact"),
            ));
        };
        Ok(form)
    }
}

fn refusal(code: &str, message: impl Into<String>) -> ErrorBody {
    ErrorBody::new(code, message)
}

fn refusal_with(code: &str, message: impl Into<String>, detail: Value) -> ErrorBody {
    ErrorBody {
        code: code.into(),
        message: message.into(),
        detail: Some(detail),
    }
}

fn store_error(error: impl std::fmt::Display) -> ErrorBody {
    refusal("store_error", error.to_string())
}

fn mismatch(path: &str, reason: &str, message: impl Into<String>) -> ErrorBody {
    refusal_with(
        "collect_mismatch",
        message,
        json!({"path": path, "reason": reason}),
    )
}

/// Map a refusal onto the manager error type, whose code is static. Codes this
/// op and its provider define keep their name; anything else is reported as
/// `provider_refused` with the original code in the message.
pub fn op_error(body: ErrorBody) -> ManagerOpError {
    const KNOWN: &[&str] = &[
        "invalid_request",
        "store_error",
        "session_unknown",
        "ask_not_found",
        "artifact_not_on_ask",
        "no_page_provider",
        "collect_mismatch",
        "provider_unreachable",
        "session_not_bound",
        "session_route_ambiguous",
        "entry_unreadable",
        "entry_too_large",
        "entry_not_html",
        "busy",
        "page_caller_refused",
        "snapshot_unavailable",
        "confine_policy_unavailable",
        "internal_error",
    ];
    match KNOWN.iter().find(|code| **code == body.code) {
        Some(code) => ManagerOpError {
            code,
            message: body.message,
        },
        None => ManagerOpError {
            code: "provider_refused",
            message: format!("{}: {}", body.code, body.message),
        },
    }
}

/// The session as core's own records know it.
struct Session {
    agent_id: String,
    /// The fetch plan a worker's session was admitted with; heads have none.
    plan: Option<Value>,
}

fn residence_harness(harness: &str) -> Option<ResidenceHarness> {
    ResidenceHarness::parse(harness)
}

/// The plan a worker's session was admitted with: the send the saved plan
/// record names, else any recorded send that carries a plan.
fn worker_plan(task: &ManagerTaskRecord) -> Option<Value> {
    let state: crate::llm_runner_consumer::LlmRunnerRunState =
        serde_json::from_str(task.substrate_run_json.as_deref()?).ok()?;
    if let Some(plan) = state.refreshed_plan {
        return Some(plan);
    }
    if let Some(record) = &state.plan {
        let admitting = state
            .send_requests
            .get(&record.send_id)
            .or_else(|| {
                state
                    .run_sends
                    .values()
                    .find(|send| send.send_id == record.send_id)
            })
            .or_else(|| {
                state
                    .last_send
                    .as_ref()
                    .filter(|send| send.send_id == record.send_id)
            });
        if let Some(plan) = admitting
            .and_then(|send| send.request.get("plan"))
            .filter(|plan| !plan.is_null())
        {
            return Some(plan.clone());
        }
    }
    crate::entorhinal_session_sync::recorded_plan(task)
}

/// The head agent that owns a worker: the head scope its scope chain ends in,
/// else the live agent of its parent session, following parent workers.
fn worker_owner(store: &AlfonsoCoreStore, task: &ManagerTaskRecord) -> Option<String> {
    if let Ok(Some(mut scope)) = store.session_scope_for_task(&task.background_task_id) {
        for _ in 0..OWNER_LOOKUP_DEPTH {
            let Some(parent) = scope.parent.as_ref() else {
                break;
            };
            let Ok(Some(row)) = store.session_scope_for_ref(&parent.scope_ref) else {
                break;
            };
            if row.kind == SessionScopeKind::Head {
                if let Some(agent) = row.agent_id.clone() {
                    return Some(agent);
                }
                break;
            }
            scope = row;
        }
    }
    let mut parent = task.parent_session_id.clone();
    for _ in 0..OWNER_LOOKUP_DEPTH {
        let session = parent.take()?;
        if let Ok(ResolveSessionAgent::Live(agent)) =
            store.resolve_live_agent_id_by_session_id(&session)
        {
            return Some(agent);
        }
        parent = store
            .get_task_by_session(&session)
            .ok()
            .flatten()
            .and_then(|task| task.parent_session_id);
    }
    None
}

fn resolve_session(
    store: &AlfonsoCoreStore,
    harness: &str,
    session: &str,
) -> Result<Session, ErrorBody> {
    let unknown = || {
        refusal(
            "session_unknown",
            format!("core knows no session {harness}:{session}"),
        )
    };
    let residence = residence_harness(harness).ok_or_else(unknown)?;
    if session.trim().is_empty() {
        return Err(unknown());
    }
    let task = store
        .get_task_by_session(session)
        .map_err(store_error)?
        .filter(|task| task.substrate.as_deref() == Some(harness));
    if let Some(task) = task {
        let agent_id = worker_owner(store, &task).ok_or_else(|| {
            refusal(
                "session_unknown",
                format!(
                    "worker {} of session {harness}:{session} has no agent core can name",
                    task.background_task_id
                ),
            )
        })?;
        return Ok(Session {
            agent_id,
            plan: worker_plan(&task),
        });
    }
    let agent_id = store
        .agent_for_host_session(residence, session)
        .map_err(store_error)?
        .ok_or_else(unknown)?;
    Ok(Session {
        agent_id,
        plan: None,
    })
}

fn bare_tag(tag: &str) -> &str {
    tag.split_once(':').map_or(tag, |(_, bare)| bare)
}

/// Modules the plan composes a file-read tool from. `None` when the plan has
/// no readable composition.
fn plan_file_readers(plan: &Value) -> Option<BTreeSet<String>> {
    let composed = plan.pointer("/composition/providers")?.as_array()?;
    let items = plan["tool_items"].as_array();
    Some(
        composed
            .iter()
            .filter(|provider| {
                provider["tools"].as_array().is_some_and(|tools| {
                    tools.iter().any(|tool| {
                        tool["capabilities"].as_array().is_some_and(|tags| {
                            tags.iter()
                                .filter_map(Value::as_str)
                                .any(|tag| bare_tag(tag) == FILE_READ_CAPABILITY)
                        })
                    })
                })
            })
            .filter_map(|provider| provider["provider"].as_str())
            .filter(|provider| {
                items.is_none_or(|items| {
                    items
                        .iter()
                        .any(|item| item["provider"].as_str() == Some(*provider))
                })
            })
            .map(str::to_owned)
            .collect(),
    )
}

fn catalog_providers(modules: &[Value]) -> BTreeSet<String> {
    modules
        .iter()
        .filter(|module| {
            module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provides| provides.iter().any(|tag| tag == CAPABILITY))
        })
        .filter_map(|module| module["module_id"].as_str())
        .map(str::to_owned)
        .collect()
}

/// The one module that collects this session's page. With a plan it must be
/// the module serving the plan's file reads; without one it must be the only
/// module offering the capability.
fn choose_provider(modules: &[Value], plan: Option<&Value>) -> Result<String, ErrorBody> {
    let candidates = catalog_providers(modules);
    let readers = plan.and_then(plan_file_readers);
    let names = |set: &BTreeSet<String>| set.iter().cloned().collect::<Vec<_>>();
    let chosen: BTreeSet<String> = match &readers {
        Some(readers) => candidates.intersection(readers).cloned().collect(),
        None => candidates.clone(),
    };
    if chosen.len() == 1 {
        return Ok(chosen.into_iter().next().unwrap());
    }
    let detail = json!({
        "candidates": names(&candidates),
        "file_readers": readers.as_ref().map(names),
    });
    let message = match (&readers, chosen.len(), candidates.len()) {
        (_, _, 0) => format!("no module provides {CAPABILITY}"),
        (Some(readers), 0, _) => format!(
            "the session's file reader ({}) does not provide {CAPABILITY}; modules that do: {}",
            if readers.is_empty() {
                "none in its plan".to_string()
            } else {
                names(readers).join(", ")
            },
            names(&candidates).join(", ")
        ),
        _ => format!(
            "several modules provide {CAPABILITY} and core cannot tie one to the session: {}",
            names(&chosen).join(", ")
        ),
    };
    Err(refusal_with("no_page_provider", message, detail))
}

/// The reply body as JSON, or the refusal it carries. Providers answer either
/// with an Error frame or with a JSON `{op, status, data}` envelope whose
/// `status: "error"` data holds the refusal; a bare JSON body is the result.
fn json_reply(
    op: &str,
    reply: Result<ProviderReply, ProviderCallError>,
) -> Result<Value, ErrorBody> {
    let reply = match reply {
        Ok(reply) => reply,
        Err(ProviderCallError::Refused(body)) => return Err(body),
        Err(ProviderCallError::Transport(error)) => {
            return Err(refusal(
                "provider_unreachable",
                format!("{op} did not complete: {error}"),
            ))
        }
    };
    let value: Value = serde_json::from_slice(&reply.body).map_err(|error| {
        refusal(
            "provider_unreachable",
            format!("{op} answered with a body that is not JSON: {error}"),
        )
    })?;
    if value.get("status").is_some() && value.get("data").is_some() {
        let data = &value["data"];
        if value["status"] == "ok" {
            return Ok(data.clone());
        }
        let code = data["code"]
            .as_str()
            .unwrap_or("provider_refused")
            .to_string();
        let message = data["message"].as_str().unwrap_or_default().to_string();
        // AFT always sends `detail`, often `{}`; pass it on exactly as sent. A
        // provider that puts extra fields beside code and message instead has
        // them gathered into the detail.
        let detail = match data.get("detail") {
            Some(detail) => Some(detail.clone()),
            None => {
                let mut rest = data.as_object().cloned().unwrap_or_default();
                rest.remove("code");
                rest.remove("message");
                (!rest.is_empty()).then_some(Value::Object(rest))
            }
        };
        return Err(ErrorBody {
            code,
            message,
            detail,
        });
    }
    Ok(value.get("result").cloned().unwrap_or(value))
}

#[derive(Debug, Clone, Deserialize)]
struct CollectedFile {
    path: String,
    size: u64,
    sha256: String,
    mime: String,
}

#[derive(Debug, Clone, Deserialize)]
struct Omitted {
    path: String,
    reason: String,
}

#[derive(Debug, Clone, Deserialize)]
struct Collected {
    snapshot: String,
    #[allow(dead_code)]
    expires_at_ms: i64,
    entry: String,
    files: Vec<CollectedFile>,
    omitted: Vec<Omitted>,
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// A collect reply that breaks the limits core asked for, or names its files
/// inconsistently, cannot be sealed as it stands.
fn check_collected(collected: &Collected) -> Result<(), ErrorBody> {
    if collected.files.len() > MAX_FILES {
        return Err(mismatch(
            &collected.entry,
            "over_count_limit",
            format!(
                "{OP_COLLECT} returned {} files; core asked for at most {MAX_FILES}",
                collected.files.len()
            ),
        ));
    }
    let mut seen = BTreeSet::new();
    let mut total = 0_u64;
    for file in &collected.files {
        if file.path.is_empty() || !seen.insert(file.path.as_str()) {
            return Err(mismatch(
                &file.path,
                "duplicate_path",
                format!(
                    "{OP_COLLECT} listed the path {:?} more than once or empty",
                    file.path
                ),
            ));
        }
        if !is_sha256(&file.sha256) {
            return Err(mismatch(
                &file.path,
                "bad_digest",
                format!(
                    "{OP_COLLECT} gave {} a sha256 that is not 64 lowercase hex digits",
                    file.path
                ),
            ));
        }
        if file.size > MAX_FILE_BYTES {
            return Err(mismatch(
                &file.path,
                "over_file_limit",
                format!(
                    "{} is {} bytes; core asked for at most {MAX_FILE_BYTES}",
                    file.path, file.size
                ),
            ));
        }
        total = total.saturating_add(file.size);
    }
    if total > MAX_TOTAL_BYTES {
        return Err(mismatch(
            &collected.entry,
            "over_total_limit",
            format!(
                "{OP_COLLECT} returned {total} bytes; core asked for at most {MAX_TOTAL_BYTES}"
            ),
        ));
    }
    if !seen.contains(collected.entry.as_str()) {
        return Err(mismatch(
            &collected.entry,
            "entry_not_listed",
            format!(
                "{OP_COLLECT} did not list its entry {} among the files",
                collected.entry
            ),
        ));
    }
    Ok(())
}

/// The digest of everything that decides a bundle's content: the entry, each
/// file's `{path, size, sha256}` and each omitted `{path, reason}`, in path order.
fn file_set_digest(collected: &Collected) -> String {
    let mut files: Vec<_> = collected
        .files
        .iter()
        .map(|file| json!([file.path, file.size, file.sha256]))
        .collect();
    files.sort_by(|a, b| a[0].as_str().cmp(&b[0].as_str()));
    let mut omitted: Vec<_> = collected
        .omitted
        .iter()
        .map(|item| json!([item.path, item.reason]))
        .collect();
    omitted.sort_by_key(|item| item.to_string());
    let canonical = json!({"v": 1, "entry": collected.entry, "files": files, "omitted": omitted});
    format!("{:x}", Sha256::digest(canonical.to_string().as_bytes()))
}

fn file_name(path: &str) -> &str {
    path.rsplit('/')
        .find(|part| !part.is_empty())
        .unwrap_or(path)
}

pub struct Call<'a> {
    pub port: &'a dyn PageProviderPort,
    pub provider: &'a str,
    pub harness: &'a str,
    pub session: &'a str,
}

impl Call<'_> {
    async fn send(&self, op: &str, params: Value) -> Result<ProviderReply, ProviderCallError> {
        match tokio::time::timeout(
            CALL_TIMEOUT,
            self.port
                .call(self.provider, json!({"op": op, "params": params})),
        )
        .await
        {
            Ok(reply) => reply,
            Err(_) => Err(ProviderCallError::Transport(format!("{op} timed out"))),
        }
    }

    async fn release(&self, snapshot: &str) {
        let reply = self
            .send(
                OP_RELEASE,
                json!({"harness": self.harness, "session": self.session, "snapshot": snapshot}),
            )
            .await;
        // The snapshot expires on its own; a failed release only holds it longer.
        if let Err(error) = json_reply(OP_RELEASE, reply) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: {OP_RELEASE} of {snapshot} on {} failed: {} {}",
                self.provider, error.code, error.message
            );
        }
    }

    /// The whole file, read in ranges and checked against what collect reported.
    async fn read_file(&self, snapshot: &str, file: &CollectedFile) -> Result<Vec<u8>, ErrorBody> {
        let mut bytes = Vec::with_capacity(usize::try_from(file.size).unwrap_or(0));
        let mut offset = 0_u64;
        while offset < file.size {
            let length = READ_RANGE_BYTES.min(file.size - offset);
            let reply = self
                .send(
                    OP_READ,
                    json!({"harness": self.harness, "session": self.session,
                       "snapshot": snapshot, "path": file.path,
                       "offset": offset, "length": length}),
                )
                .await;
            let chunk = match reply {
                Ok(reply) if reply.binary => reply.body,
                other => {
                    let error = match json_reply(OP_READ, other) {
                        Err(error) => error,
                        Ok(_) => refusal(
                            "provider_reply_invalid",
                            format!("{OP_READ} answered without a binary body"),
                        ),
                    };
                    return Err(refusal_with(
                        "collect_mismatch",
                        format!(
                            "reading {} at offset {offset} failed: {} {}",
                            file.path, error.code, error.message
                        ),
                        json!({"path": file.path, "reason": "read_failed",
                               "provider_code": error.code, "provider_detail": error.detail}),
                    ));
                }
            };
            if chunk.len() as u64 != length {
                return Err(mismatch(
                    &file.path,
                    "short_read",
                    format!(
                        "{OP_READ} of {} at offset {offset} returned {} bytes, not {length}",
                        file.path,
                        chunk.len()
                    ),
                ));
            }
            bytes.extend_from_slice(&chunk);
            offset += length;
        }
        if bytes.len() as u64 != file.size {
            return Err(mismatch(
                &file.path,
                "size_mismatch",
                format!(
                    "{} read as {} bytes, not the {} collect reported",
                    file.path,
                    bytes.len(),
                    file.size
                ),
            ));
        }
        let actual = format!("{:x}", Sha256::digest(&bytes));
        if actual != file.sha256 {
            return Err(mismatch(
                &file.path,
                "sha256_mismatch",
                format!(
                    "{} read with sha256 {actual}, not the {} collect reported",
                    file.path, file.sha256
                ),
            ));
        }
        Ok(bytes)
    }
}

/// Validate the request and identify an ask whose read admission must run first.
pub fn request_ask(params: &Value) -> Result<Option<String>, ErrorBody> {
    Ok(match RequestForm::parse(params.clone())? {
        RequestForm::Ask(request) => Some(request.ask),
        RequestForm::Path(_) | RequestForm::Artifact(_) => None,
    })
}

/// Whether the request opens an artifact from the person's artifact list,
/// which only the person's own apps may do.
pub fn request_needs_operator(params: &Value) -> bool {
    matches!(
        RequestForm::parse(params.clone()),
        Ok(RequestForm::Artifact(_))
    )
}

pub use artifact_form::OPERATOR_ONLY;

/// Build or reuse a bundle after the serving route has admitted the caller.
pub async fn build(
    store: &AlfonsoCoreStore,
    port: &dyn PageProviderPort,
    params: Value,
    now_ms: i64,
) -> Result<Value, ErrorBody> {
    match RequestForm::parse(params)? {
        RequestForm::Path(request) => build_path(store, port, request, now_ms).await,
        RequestForm::Ask(request) => build_ask(store, request, now_ms),
        RequestForm::Artifact(request) => {
            artifact_form::build_artifact(store, port, request, now_ms).await
        }
    }
}

#[path = "page_bundle_artifact.rs"]
mod artifact_form;

/// Seal or reuse the bundle of a page in a session's checkout, through the
/// collector that serves that session's file tools.
async fn build_path(
    store: &AlfonsoCoreStore,
    port: &dyn PageProviderPort,
    request: Request,
    now_ms: i64,
) -> Result<Value, ErrorBody> {
    if request.path.trim().is_empty() {
        return Err(refusal(
            "invalid_request",
            format!("{OP}: path must be non-empty"),
        ));
    }
    let session = resolve_session(store, &request.harness, &request.session)?;
    let modules = port.catalog().await.map_err(|error| {
        refusal(
            "provider_unreachable",
            format!("the daemon catalog could not be read: {error}"),
        )
    })?;
    let provider = choose_provider(&modules, session.plan.as_ref())?;
    let call = Call {
        port,
        provider: &provider,
        harness: &request.harness,
        session: &request.session,
    };
    let reply = call
        .send(
            OP_COLLECT,
            json!({"harness": request.harness, "session": request.session,
               "entry": request.path, "limits": limits()}),
        )
        .await;
    let collected = json_reply(OP_COLLECT, reply)?;
    let snapshot = collected["snapshot"].as_str().map(str::to_owned);
    let outcome = match serde_json::from_value::<Collected>(collected) {
        Ok(collected) => seal(store, &call, &request, &session, &collected, now_ms).await,
        Err(error) => Err(refusal_with(
            "collect_mismatch",
            format!("{OP_COLLECT} answered with an unreadable reply: {error}"),
            json!({"path": request.path, "reason": "reply_unreadable"}),
        )),
    };
    // Release on every path once collect succeeded, including failures.
    if let Some(snapshot) = snapshot {
        call.release(&snapshot).await;
    }
    outcome
}

/// Everything a bundle is sealed from: the page's files with their bytes, the
/// references left out, and who the page belongs to. The path form collects it
/// from a session's checkout and reads it back through the provider; the ask
/// form reads it from an ask's attachments.
struct Page {
    entry: String,
    files: Vec<(CollectedFile, Vec<u8>)>,
    omitted: Vec<Omitted>,
    agent_id: String,
    harness: String,
    session: String,
    plan: Option<Value>,
}

/// What core calls the bundle's page: the `page_bundle` row's entry, which a
/// repeat request must match to reuse the bundle.
struct EntryKey {
    harness: String,
    session: String,
    entry: String,
}

impl Page {
    fn digest(&self) -> String {
        let mut files: Vec<_> = self
            .files
            .iter()
            .map(|(file, _)| json!([file.path, file.size, file.sha256]))
            .collect();
        files.sort_by(|a, b| a[0].as_str().cmp(&b[0].as_str()));
        let mut omitted: Vec<_> = self
            .omitted
            .iter()
            .map(|item| json!([item.path, item.reason]))
            .collect();
        omitted.sort_by_key(|item| item.to_string());
        let canonical = json!({"v": 1, "entry": self.entry, "files": files, "omitted": omitted});
        format!("{:x}", Sha256::digest(canonical.to_string().as_bytes()))
    }

    fn bytes(&self) -> u64 {
        self.files.iter().map(|(file, _)| file.size).sum()
    }

    fn reply(&self, bundle: &str, reused: bool) -> Value {
        json!({
            "bundle": bundle,
            "reused": reused,
            "entry": self.entry,
            "files": self.files.len(),
            "bytes": self.bytes(),
            "omitted": self.omitted.iter()
                .map(|item| json!({"path": item.path, "reason": item.reason}))
                .collect::<Vec<_>>(),
        })
    }
}

/// Store the page's files and then its manifest, unless a bundle of the same
/// key already holds this exact page. Returns the bundle id and whether it was
/// reused.
fn seal_page(
    store: &AlfonsoCoreStore,
    key: &EntryKey,
    page: &Page,
    now_ms: i64,
) -> Result<(String, bool), ErrorBody> {
    let digest = page.digest();
    if let Some(existing) = store
        .page_bundle_reuse(&key.harness, &key.session, &key.entry, &digest, now_ms)
        .map_err(store_error)?
    {
        return Ok((existing, true));
    }
    store_artifacts(store, key, page, &digest, now_ms)
}

async fn seal(
    store: &AlfonsoCoreStore,
    call: &Call<'_>,
    request: &Request,
    session: &Session,
    collected: &Collected,
    now_ms: i64,
) -> Result<Value, ErrorBody> {
    check_collected(collected)?;
    let key = EntryKey {
        harness: request.harness.clone(),
        session: request.session.clone(),
        entry: request.path.clone(),
    };
    let digest = file_set_digest(collected);
    if let Some(existing) = store
        .page_bundle_reuse(&key.harness, &key.session, &key.entry, &digest, now_ms)
        .map_err(store_error)?
    {
        let reply = |bundle: &str, reused: bool| {
            json!({
                "bundle": bundle,
                "reused": reused,
                "entry": collected.entry,
                "files": collected.files.len(),
                "bytes": collected.files.iter().map(|file| file.size).sum::<u64>(),
                "omitted": collected.omitted.iter()
                    .map(|item| json!({"path": item.path, "reason": item.reason}))
                    .collect::<Vec<_>>(),
            })
        };
        return Ok(reply(&existing, true));
    }
    // Read and check every file before storing any, so a refused bundle
    // leaves nothing behind.
    let mut contents = Vec::with_capacity(collected.files.len());
    for file in &collected.files {
        contents.push(call.read_file(&collected.snapshot, file).await?);
    }
    let page = Page {
        entry: collected.entry.clone(),
        files: collected.files.iter().cloned().zip(contents).collect(),
        omitted: collected.omitted.clone(),
        agent_id: session.agent_id.clone(),
        harness: request.harness.clone(),
        session: request.session.clone(),
        plan: session.plan.clone(),
    };
    let (bundle, reused) = seal_page(store, &key, &page, now_ms)?;
    Ok(page.reply(&bundle, reused))
}

/// The reason a page gives for a reference that names something the ask does
/// not carry. The phone shows it beside the reference, as it shows the reasons
/// a collected page gives (`remote`, `missing`, `denied`).
const NOT_IN_ATTACHMENT: &str = "not_in_attachment";

/// One thing an ask carries. `id` is the name `ask.get` lists it under: an
/// inline attachment's `index`, or an attached artifact's `artifactId`.
struct AskPart {
    id: String,
    inline_index: Option<usize>,
    artifact_id: Option<String>,
    title: String,
    mime: String,
    byte_backed: bool,
    /// The size its record gives, known without reading the file.
    size: u64,
}

impl AskPart {
    /// The title as `ask.get` lists it, without a trailing slash or padding.
    fn title_path(&self) -> &str {
        let title = self.title.trim();
        title.strip_suffix('/').unwrap_or(title).trim()
    }

    /// Whether a relative reference names this attachment: by the title the
    /// ask lists (`css/site.css`, `logo mark.png`), by the file name that title
    /// ends in (`site.css`). Artifact ids select entry attachments; relative
    /// URLs match by title or file name, not by id.
    fn answers_to(&self, path: &str) -> bool {
        path == self.title_path()
            || attachment_file_name(path) == attachment_file_name(self.title_path())
    }

    fn is_html(&self) -> bool {
        is_html(&self.mime)
    }
}

/// The last path segment of a reference or an attachment title, so a title
/// that is a path (`pages/report.html`) answers to its file name.
fn attachment_file_name(name: &str) -> &str {
    let trimmed = name.trim();
    trimmed
        .rsplit('/')
        .find(|part| !part.trim().is_empty())
        .map(str::trim)
        .unwrap_or(trimmed)
}

fn is_html(mime: &str) -> bool {
    mime.split(';')
        .next()
        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/html"))
}

fn ask_refusal(code: &str, ask: &str, message: impl Into<String>) -> ErrorBody {
    refusal_with(
        code,
        format!("{OP}: {}", message.into()),
        json!({"ask": ask}),
    )
}

/// A record's byte count as a size. A link has none, and nothing to read either.
fn recorded_size(byte_count: Option<i64>) -> u64 {
    byte_count
        .and_then(|count| u64::try_from(count).ok())
        .unwrap_or(0)
}

/// Everything the ask lists, in `ask.get`'s order: its inline attachments by
/// index, then the artifacts associated with it.
fn ask_parts(store: &AlfonsoCoreStore, ask_id: &str) -> Result<Vec<AskPart>, ErrorBody> {
    let mut parts = Vec::new();
    let mut index = 0;
    while let Some(attachment) = store
        .ask_attachment_content(ask_id, index)
        .map_err(store_error)?
    {
        parts.push(AskPart {
            id: index.to_string(),
            inline_index: Some(index),
            artifact_id: None,
            title: attachment.title,
            mime: attachment.mime,
            byte_backed: true,
            size: recorded_size(Some(attachment.byte_count)),
        });
        index += 1;
    }
    for pointer in store.ask_artifact_pointers(ask_id).map_err(store_error)? {
        parts.push(AskPart {
            id: pointer.artifact_id.clone(),
            inline_index: None,
            artifact_id: Some(pointer.artifact_id),
            title: pointer.title,
            mime: pointer.mime,
            byte_backed: pointer.kind == prefrontal_core_store::ArtifactKind::File,
            size: recorded_size(pointer.byte_count),
        });
    }
    Ok(parts)
}

/// The harness and session of the head whose own question this is, as they are
/// now. A head keeps its questions when its chat moves to another harness or
/// session, and the session that filed them then has no live agent. `None` for
/// a worker's ask, for one whose agent is unclear, and for a head that has no
/// live session; those are looked up through the asking session alone.
fn ask_head_session(
    store: &AlfonsoCoreStore,
    ask_id: &str,
) -> Result<Option<(String, String, Session)>, ErrorBody> {
    match store
        .head_of_user_ask(ask_id)
        .map_err(|error| store_error(error.to_string()))?
    {
        Some(agent) => artifact_form::owner_session(store, &agent),
        None => Ok(None),
    }
}

/// The asking session as core's own records know it. The bundle belongs to the
/// same agent the path form seals for: the head that owns the asker.
fn ask_session(store: &AlfonsoCoreStore, asker_session: &str) -> Result<Session, ErrorBody> {
    if let Some(task) = store
        .get_task_by_session(asker_session)
        .map_err(store_error)?
    {
        let agent_id = worker_owner(store, &task).ok_or_else(|| {
            ask_refusal(
                "session_unknown",
                asker_session,
                format!(
                    "worker {} has no agent core can name",
                    task.background_task_id
                ),
            )
        })?;
        return Ok(Session {
            agent_id,
            plan: worker_plan(&task),
        });
    }
    // An agent session moved from a plugin host to a Thalamus runner keeps
    // its session id but changes harness, so asks it filed before the move
    // resolve through its current residence.
    for residence in ResidenceHarness::ALL {
        if let Some(agent_id) = store
            .agent_for_host_session(residence, asker_session)
            .map_err(store_error)?
        {
            return Ok(Session {
                agent_id,
                plan: None,
            });
        }
    }
    Err(ask_refusal(
        "session_unknown",
        asker_session,
        format!("no live session {asker_session} for the asker"),
    ))
}

/// The asking session's harness: a worker's recorded substrate or the host
/// residence. Worker sessions do not have a host residence of their own.
fn ask_harness(
    store: &AlfonsoCoreStore,
    asker_session: &str,
) -> Result<Option<&'static str>, ErrorBody> {
    if let Some(task) = store
        .get_task_by_session(asker_session)
        .map_err(store_error)?
    {
        return match task.substrate.as_deref() {
            Some("opencode") => Ok(Some("opencode")),
            Some("pi") => Ok(Some("pi")),
            Some("broca") => Ok(Some("broca")),
            _ => Err(ask_refusal(
                "session_unknown",
                asker_session,
                "the asking worker has no known harness",
            )),
        };
    }
    for residence in ResidenceHarness::ALL {
        if store
            .agent_for_host_session(residence, asker_session)
            .map_err(store_error)?
            .is_some()
        {
            return Ok(Some(residence.as_str()));
        }
    }
    Ok(None)
}

/// The entry attachment's bytes. They are already stored: the ask itself holds
/// an inline attachment, and an attached file is a sealed artifact.
fn ask_bytes(store: &AlfonsoCoreStore, ask_id: &str, part: &AskPart) -> Result<Vec<u8>, ErrorBody> {
    if let Some(index) = part.inline_index {
        let attachment = store
            .ask_attachment_content(ask_id, index)
            .map_err(store_error)?
            .ok_or_else(|| {
                ask_refusal(
                    "artifact_not_on_ask",
                    ask_id,
                    format!("attachment {index} is no longer stored"),
                )
            })?;
        return base64::engine::general_purpose::STANDARD
            .decode(attachment.content_b64.as_bytes())
            .map_err(|error| {
                ask_refusal(
                    "internal_error",
                    ask_id,
                    format!("attachment {index} is not stored as base64: {error}"),
                )
            });
    }
    match part.artifact_id.as_deref() {
        Some(artifact_id) => crate::artifacts_v2::read_core_file(store, artifact_id)
            .map_err(|error| refusal(error.code, error.message)),
        None => Err(ask_refusal(
            "artifact_not_on_ask",
            ask_id,
            format!("attachment {} has no bytes", part.id),
        )),
    }
}

/// A relative URL path without its query, fragment or percent-encoding, or
/// `None` when the reference is not one this op resolves: it is empty, points
/// inside the document, is an absolute path, or carries a scheme or a host.
fn relative_reference(reference: &str) -> Option<String> {
    let reference = reference.trim();
    if reference.is_empty() || reference.starts_with('#') || reference.starts_with('?') {
        return None;
    }
    let path = reference.split(['?', '#']).next().unwrap_or_default();
    let decoded = percent_decode(path);
    if decoded.starts_with('/') || decoded.contains(':') || decoded.contains('\\') {
        return None;
    }
    if decoded
        .split('/')
        .all(|segment| segment.is_empty() || segment == ".")
    {
        return None;
    }
    let mut segments = Vec::new();
    for segment in decoded.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                segments.pop()?;
            }
            _ => segments.push(segment),
        }
    }
    (!segments.is_empty()).then(|| segments.join("/"))
}

/// The bytes `%XX` spells, so `img/logo%20mark.png` names `img/logo mark.png`.
fn percent_decode(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' && at + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[at + 1..at + 3]) {
                if let Ok(byte) = u8::from_str_radix(hex, 16) {
                    out.push(byte);
                    at += 3;
                    continue;
                }
            }
        }
        out.push(bytes[at]);
        at += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Resource URLs keep their case; only HTML tag and attribute names ignore it.
/// Base tags are not followed: a bundle's root is always its sealed file set.
fn html_references(bytes: &[u8]) -> Vec<String> {
    let mut references = all_html_references(bytes);
    references.retain(|reference| !is_inside_the_page(reference));
    references
}

/// Whether the reference is its own content. Such a picture needs no file, and its text can
/// be many megabytes long, so it must not be listed as one that is missing.
fn is_inside_the_page(reference: &str) -> bool {
    let reference = reference.trim_start().as_bytes();
    ["data:", "blob:"].iter().any(|scheme| {
        reference
            .get(..scheme.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(scheme.as_bytes()))
    })
}

fn all_html_references(bytes: &[u8]) -> Vec<String> {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return Vec::new();
    };
    let mut references = Vec::new();
    for fragment in text.split('<').skip(1) {
        let Some(end) = fragment.find('>') else {
            continue;
        };
        let body = &fragment[..end];
        let tag = body
            .split(|c: char| c.is_ascii_whitespace() || c == '/')
            .next()
            .unwrap_or_default();
        if tag.eq_ignore_ascii_case("base") || body.starts_with('!') {
            continue;
        }
        if tag.eq_ignore_ascii_case("style") {
            references.extend(css_references(fragment[end + 1..].as_bytes()));
        }
        for (attribute, value) in attributes(body) {
            if attribute.eq_ignore_ascii_case("src") || attribute.eq_ignore_ascii_case("href") {
                references.push(value);
            } else if attribute.eq_ignore_ascii_case("style") {
                references.extend(css_references(value.as_bytes()));
            }
        }
    }
    references
}

/// CSS resources remain ask-local too, including images used by a stylesheet.
fn css_references(bytes: &[u8]) -> Vec<String> {
    static URLS: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r#"(?is)url\(\s*(?:"([^"]*)"|'([^']*)'|([^\s)]*))\s*\)|@import\s+(?:"([^"]*)"|'([^']*)')"#).expect("CSS URLs")
    });
    URLS.captures_iter(&String::from_utf8_lossy(bytes))
        .filter_map(|captures| {
            (1..=5).find_map(|index| captures.get(index).map(|value| value.as_str().to_string()))
        })
        .collect()
}

/// The `name="value"` pairs of one tag's body, in document order.
fn attributes(tag: &str) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    let bytes = tag.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        while at < bytes.len() && !bytes[at].is_ascii_alphabetic() {
            at += 1;
        }
        let start = at;
        while at < bytes.len()
            && (bytes[at].is_ascii_alphanumeric() || bytes[at] == b'-' || bytes[at] == b':')
        {
            at += 1;
        }
        if start == at {
            continue;
        }
        let name = &tag[start..at];
        while at < bytes.len() && bytes[at].is_ascii_whitespace() {
            at += 1;
        }
        if at >= bytes.len() || bytes[at] != b'=' {
            continue;
        }
        at += 1;
        while at < bytes.len() && bytes[at].is_ascii_whitespace() {
            at += 1;
        }
        let value = if let Some(quote) = bytes.get(at).filter(|b| **b == b'"' || **b == b'\'') {
            let quote = *quote;
            at += 1;
            let start = at;
            while at < bytes.len() && bytes[at] != quote {
                at += 1;
            }
            let value = &tag[start..at.min(tag.len())];
            at += 1;
            value
        } else {
            let start = at;
            while at < bytes.len() && !bytes[at].is_ascii_whitespace() {
                at += 1;
            }
            &tag[start..at]
        };
        pairs.push((name.to_string(), value.to_string()));
    }
    pairs
}

/// Seal or reuse the bundle of an ask's HTML attachment. Nothing is collected:
/// the ask already holds the bytes, and each relative reference resolves to
/// another attachment of the same ask. A reference to anything else is
/// listed as left out rather than fetched.
fn build_ask(
    store: &AlfonsoCoreStore,
    request: AskRequestParams,
    now_ms: i64,
) -> Result<Value, ErrorBody> {
    if request.ask.trim().is_empty() || request.artifact.trim().is_empty() {
        return Err(refusal(
            "invalid_request",
            format!("{OP}: ask and artifact must be non-empty"),
        ));
    }
    let ask_id = request.ask.trim();
    let entry_id = request.artifact.trim();
    let ask = AskStore::get(store, ask_id)
        .map_err(|error| store_error(error.to_string()))?
        .filter(|ask| {
            ask.recipient_kind != prefrontal_core::ask::types::AskRecipientKind::Supervisor
        })
        .ok_or_else(|| ask_refusal("ask_not_found", ask_id, "core has no such ask"))?;
    let (head_address, session) = match ask_head_session(store, ask_id)? {
        Some((harness, address, session)) => (Some((harness, address)), session),
        None => (None, ask_session(store, &ask.asker_session_id)?),
    };
    let parts = ask_parts(store, ask_id)?;
    let entry = parts
        .iter()
        .position(|part| part.id == entry_id)
        .ok_or_else(|| {
            ask_refusal(
                "artifact_not_on_ask",
                ask_id,
                format!(
                    "the ask carries attachments {:?}, not {entry_id}",
                    parts
                        .iter()
                        .map(|part| part.id.as_str())
                        .collect::<Vec<_>>()
                ),
            )
        })?;
    if !parts[entry].is_html() {
        return Err(ask_refusal(
            "entry_not_html",
            ask_id,
            format!(
                "attachment {entry_id} is {}, not text/html",
                parts[entry].mime
            ),
        ));
    }
    let size = parts[entry].size;
    let entry_limit = limits()["entry_max_bytes"].as_u64().expect("entry limit");
    if size > entry_limit {
        return Err(ask_refusal(
            "entry_too_large",
            ask_id,
            format!("attachment {entry_id} is {size} bytes; the limit is {entry_limit}"),
        ));
    }
    let bytes = ask_bytes(store, ask_id, &parts[entry])?;
    let entry_path = ask_entry_path(&parts[entry]);
    let mut files = vec![(
        CollectedFile {
            path: entry_path.clone(),
            size: bytes.len() as u64,
            sha256: format!("{:x}", Sha256::digest(&bytes)),
            mime: parts[entry].mime.clone(),
        },
        bytes,
    )];
    let mut omitted: Vec<Omitted> = Vec::new();
    let mut seen = BTreeSet::new();
    let mut pending: std::collections::VecDeque<_> = html_references(&files[0].1).into();
    while let Some(finder) = pending.pop_front() {
        if !seen.insert(finder.clone()) {
            continue;
        }
        let target = part_for_reference(&parts, &finder).filter(|at| parts[*at].byte_backed);
        if target == Some(entry) {
            continue;
        }
        if relative_reference(&finder)
            .is_some_and(|path| files.iter().any(|(file, _)| file.path == path))
        {
            continue;
        }
        if target.is_none() {
            let lower = finder.trim().to_ascii_lowercase();
            let reason = if lower.starts_with("http://")
                || lower.starts_with("https://")
                || lower.starts_with("//")
            {
                "remote"
            } else if relative_reference(&finder).is_none() {
                "not_relative"
            } else {
                NOT_IN_ATTACHMENT
            };
            omitted.push(Omitted {
                path: finder,
                reason: reason.to_string(),
            });
            continue;
        }
        let part = &parts[target.expect("checked above")];
        let path = relative_reference(&finder).expect("matched relative reference");
        // Whether it fits is decided before it is read: a file that is left out
        // can be of any size.
        let total: u64 = files.iter().map(|(file, _)| file.size).sum();
        let over = if files.len() >= MAX_FILES {
            Some("over_count_limit")
        } else if part.size > MAX_FILE_BYTES {
            Some("over_file_limit")
        } else if total.saturating_add(part.size) > MAX_TOTAL_BYTES {
            Some("over_total_limit")
        } else {
            None
        };
        if let Some(reason) = over {
            omitted.push(Omitted {
                path: finder,
                reason: reason.to_string(),
            });
            continue;
        }
        let sibling = ask_bytes(store, ask_id, part)?;
        if part
            .mime
            .split(';')
            .next()
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/css"))
        {
            let base = path.rsplit_once('/').map(|(parent, _)| parent);
            for reference in css_references(&sibling) {
                pending.push_back(
                    if relative_reference(&reference).is_some() || reference.starts_with("../") {
                        base.map_or_else(|| reference.clone(), |base| format!("{base}/{reference}"))
                    } else {
                        reference
                    },
                );
            }
        }
        files.push((
            CollectedFile {
                path,
                size: sibling.len() as u64,
                sha256: format!("{:x}", Sha256::digest(&sibling)),
                mime: part.mime.clone(),
            },
            sibling,
        ));
    }
    let (harness, page_session) = match head_address {
        Some(address) => address,
        None => (
            ask_harness(store, &ask.asker_session_id)?
                .unwrap_or("broca")
                .to_string(),
            ask.asker_session_id.clone(),
        ),
    };
    let page = Page {
        entry: entry_path,
        files,
        omitted,
        agent_id: session.agent_id,
        harness,
        session: page_session,
        plan: session.plan,
    };
    let key = EntryKey {
        harness: page.harness.clone(),
        session: page.session.clone(),
        entry: format!("ask:{ask_id}/{entry_id}"),
    };
    let (bundle, reused) = seal_page(store, &key, &page, now_ms)?;
    Ok(page.reply(&bundle, reused))
}

/// The attachment of `parts` a page reference names, if any: the reference is
/// made relative (no query, fragment, percent-encoding, or `..` above the top)
/// and matched by title first, then by an unambiguous file name.
fn part_for_reference(parts: &[AskPart], finder: &str) -> Option<usize> {
    let path = relative_reference(finder)?;
    let exact: Vec<_> = parts
        .iter()
        .enumerate()
        .filter(|(_, part)| part.title_path() == path)
        .map(|(at, _)| at)
        .collect();
    if exact.len() == 1 {
        return exact.first().copied();
    }
    if !exact.is_empty() {
        return None;
    }
    let mut matches = parts
        .iter()
        .enumerate()
        .filter(|(_, part)| part.answers_to(&path));
    let (at, _) = matches.next()?;
    matches.next().is_none().then_some(at)
}

/// The path an attachment takes in the manifest: the file name its title ends
/// in, else the id `ask.get` lists it under.
fn ask_entry_path(part: &AskPart) -> String {
    let name = attachment_file_name(&part.title);
    if name.is_empty() {
        part.id.clone()
    } else {
        name.to_string()
    }
}

/// Publish bytes before the store makes any of the bundle's artifacts visible.
fn store_artifacts(
    store: &AlfonsoCoreStore,
    key: &EntryKey,
    page: &Page,
    digest: &str,
    now_ms: i64,
) -> Result<(String, bool), ErrorBody> {
    let artifact_error =
        |error: crate::artifacts_v2::ArtifactOpError| refusal(error.code, error.message);
    let mut manifest_files = BTreeMap::new();
    let mut files = Vec::with_capacity(page.files.len());
    let mut artifacts = Vec::with_capacity(page.files.len() + 1);
    for (file, bytes) in &page.files {
        let mime = if file.mime.trim().is_empty() {
            "application/octet-stream"
        } else {
            file.mime.as_str()
        };
        let artifact =
            crate::artifacts_v2::page_bundle_artifact(file_name(&file.path), mime, bytes);
        manifest_files.insert(
            file.path.clone(),
            json!({"artifact": artifact.artifact_id, "sha256": file.sha256, "size": file.size, "mime": mime}),
        );
        files.push((file.path.clone(), artifact.artifact_id.clone()));
        artifacts.push(artifact);
    }
    let network = crate::entorhinal_sessions::network_for_plan(page.plan.as_ref());
    let manifest = json!({
        "version": 1,
        "entry": page.entry,
        "files": manifest_files,
        "omitted": page.omitted.iter()
            .map(|item| json!({"path": item.path, "reason": item.reason}))
            .collect::<Vec<_>>(),
        "network": network,
        "agent": page.agent_id,
        "session": {"harness": page.harness, "session": page.session},
        "created_at_ms": now_ms,
    });
    let bytes = serde_json::to_vec(&manifest).map_err(store_error)?;
    let bundle =
        crate::artifacts_v2::page_bundle_artifact(file_name(&page.entry), MANIFEST_MIME, &bytes);
    let bundle_id = bundle.artifact_id.clone();
    artifacts.push(bundle);
    let root = crate::artifacts_v2::artifact_store_location();
    let _guard = crate::artifacts_v2::blob_lifecycle_lock(&root).map_err(artifact_error)?;
    store
        .queue_page_bundle_blobs(&artifacts)
        .map_err(store_error)?;
    for (artifact, bytes) in artifacts.iter().zip(
        page.files
            .iter()
            .map(|(_, bytes)| bytes.as_slice())
            .chain(std::iter::once(bytes.as_slice())),
    ) {
        crate::artifacts_v2::publish_page_bundle_blob(&root, artifact, bytes)
            .map_err(artifact_error)?;
    }
    let recorded = store
        .page_bundle_record(
            &NewPageBundle {
                bundle_id: bundle_id.clone(),
                harness: key.harness.clone(),
                session: key.session.clone(),
                entry: key.entry.clone(),
                agent_id: page.agent_id.clone(),
                file_set_digest: digest.to_string(),
                created_at_ms: now_ms,
                files,
            },
            &artifacts,
        )
        .map_err(store_error)?;
    Ok(match recorded {
        PageBundleRecorded::Created => (bundle_id, false),
        PageBundleRecorded::Existing(existing) => (existing, true),
    })
}

/// Delete bundles the phone has not asked for in [`RETENTION_MS`], with their
/// artifacts, then free blob files no artifact references any more.
pub fn expire(store: &AlfonsoCoreStore, now_ms: i64, limit: usize) -> Result<usize, String> {
    let expired = store
        .page_bundle_expire(now_ms.saturating_sub(RETENTION_MS), limit)
        .map_err(|error| error.to_string())?;
    if expired > 0 {
        crate::artifacts_v2::collect_unreferenced_blobs(store).map_err(|error| error.message)?;
    }
    Ok(expired)
}

#[cfg(test)]
#[path = "page_bundle_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "page_bundle_aft_frames_tests.rs"]
mod aft_frames_tests;

#[cfg(test)]
#[path = "page_bundle_artifact_tests.rs"]
mod artifact_tests;

#[cfg(test)]
#[path = "page_bundle_connection_tests.rs"]
mod connection_tests;

#[cfg(test)]
#[path = "page_bundle_size_tests.rs"]
mod size_tests;

/// Test providers for `page.bundle`. [`fake::AftFrameProvider`] replays the
/// reply frames AFT's real handlers produced (`test-vectors/aft-page-collect-v1`)
/// byte for byte. [`fake::FakePageProvider`] builds replies in the same shapes
/// from files held in memory, for cases no captured frame covers: reads that
/// take several ranges, reasons AFT does not send today, and plan-bound
/// workers.
#[cfg(any(test, feature = "test-support"))]
pub mod fake {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    pub struct FakePageProvider {
        /// Catalog entries; [`FakePageProvider::new`] lists one `aft` module.
        pub modules: Mutex<Vec<Value>>,
        /// The bytes `page.read` serves, by path. The entry must be among them.
        pub files: Mutex<BTreeMap<String, Vec<u8>>>,
        /// MIME type `page.collect` reports per path; default `text/html`.
        pub mimes: Mutex<BTreeMap<String, String>>,
        /// A size and sha256 `page.collect` reports instead of the true ones.
        pub claimed: Mutex<BTreeMap<String, (u64, String)>>,
        pub omitted: Mutex<Vec<(String, String)>>,
        /// When set, `page.collect` answers with this refusal.
        pub collect_refusal: Mutex<Option<ErrorBody>>,
        /// The entry name `page.collect` reports instead of the requested path,
        /// as AFT names the entry relative to the page's folder.
        pub entry_as: Mutex<Option<String>>,
        /// When set, `page.read` of this path answers with this refusal.
        pub read_refusal: Mutex<Option<(String, ErrorBody)>>,
        /// Every request in order, with the module it was sent to.
        pub calls: Mutex<Vec<(String, Value)>>,
        /// Every exchange in order: the module, the request and the answer
        /// (a JSON body, a binary body's size and sha256, or an Error frame).
        pub frames: Mutex<Vec<Value>>,
        snapshots: Mutex<u64>,
    }

    /// A successful management reply in AFT's envelope: `{op, status, data}`.
    pub fn envelope_ok(op: &str, data: Value) -> ProviderReply {
        ProviderReply {
            body: serde_json::to_vec(&json!({"op": op, "status": "ok", "data": data})).unwrap(),
            binary: false,
        }
    }

    /// A refusal as AFT sends one: an ordinary reply whose envelope has
    /// `status: "error"` and `data: {code, message, detail}`.
    pub fn envelope_error(op: &str, refusal: ErrorBody) -> ProviderReply {
        let data = json!({"code": refusal.code, "message": refusal.message,
                          "detail": refusal.detail.unwrap_or_else(|| json!({}))});
        ProviderReply {
            body: serde_json::to_vec(&json!({"op": op, "status": "error", "data": data})).unwrap(),
            binary: false,
        }
    }

    pub fn module(id: &str) -> Value {
        json!({"module_id": id, "capabilities": {"provides": ["tool-provider/v1", CAPABILITY]}})
    }

    impl FakePageProvider {
        pub fn new(files: &[(&str, &[u8])]) -> std::sync::Arc<Self> {
            let fake = Self::default();
            *fake.modules.lock().unwrap() = vec![module("aft")];
            *fake.files.lock().unwrap() = files
                .iter()
                .map(|(path, bytes)| (path.to_string(), bytes.to_vec()))
                .collect();
            std::sync::Arc::new(fake)
        }

        /// The ops called, in order.
        pub fn ops(&self) -> Vec<String> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .map(|(_, request)| request["op"].as_str().unwrap_or_default().to_string())
                .collect()
        }

        fn collect(&self, params: &Value) -> Result<ProviderReply, ProviderCallError> {
            if let Some(refusal) = self.collect_refusal.lock().unwrap().clone() {
                return Ok(envelope_error(OP_COLLECT, refusal));
            }
            let entry = self
                .entry_as
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| params["entry"].as_str().unwrap_or_default().to_string());
            let mut counter = self.snapshots.lock().unwrap();
            *counter += 1;
            let claimed = self.claimed.lock().unwrap();
            let mimes = self.mimes.lock().unwrap();
            let files: Vec<Value> = self
                .files
                .lock()
                .unwrap()
                .iter()
                .map(|(path, bytes)| {
                    let (size, sha256) = claimed.get(path).cloned().unwrap_or_else(|| {
                        (bytes.len() as u64, format!("{:x}", Sha256::digest(bytes)))
                    });
                    json!({"path": path, "size": size, "sha256": sha256,
                           "mime": mimes.get(path).cloned().unwrap_or_else(|| "text/html".into())})
                })
                .collect();
            let omitted: Vec<Value> = self
                .omitted
                .lock()
                .unwrap()
                .iter()
                .map(|(path, reason)| json!({"path": path, "reason": reason}))
                .collect();
            let data = json!({"snapshot": format!("snap-{}", *counter),
                "expires_at_ms": 1_700_000_060_000_i64, "entry": entry,
                "files": files, "omitted": omitted});
            Ok(envelope_ok(OP_COLLECT, data))
        }

        fn read(&self, params: &Value) -> Result<ProviderReply, ProviderCallError> {
            let path = params["path"].as_str().unwrap_or_default();
            if let Some((refused, body)) = self.read_refusal.lock().unwrap().clone() {
                if refused == path {
                    return Ok(envelope_error(OP_READ, body));
                }
            }
            let files = self.files.lock().unwrap();
            let Some(bytes) = files.get(path) else {
                return Ok(envelope_error(
                    OP_READ,
                    ErrorBody::new("not_in_snapshot", format!("{path} is not in the snapshot")),
                ));
            };
            let offset = params["offset"].as_u64().unwrap_or(0) as usize;
            let length = params["length"].as_u64().unwrap_or(0);
            if length > READ_RANGE_BYTES || offset > bytes.len() {
                return Ok(envelope_error(
                    OP_READ,
                    ErrorBody::new("bad_range", "range outside the file"),
                ));
            }
            let end = (offset + length as usize).min(bytes.len());
            Ok(ProviderReply {
                body: bytes[offset..end].to_vec(),
                binary: true,
            })
        }
    }

    #[async_trait::async_trait]
    impl PageProviderPort for FakePageProvider {
        async fn catalog(&self) -> Result<Vec<Value>, String> {
            Ok(self.modules.lock().unwrap().clone())
        }

        async fn call(
            &self,
            provider: &str,
            request: Value,
        ) -> Result<ProviderReply, ProviderCallError> {
            self.calls
                .lock()
                .unwrap()
                .push((provider.to_string(), request.clone()));
            let params = &request["params"];
            let answer = match request["op"].as_str() {
                Some(OP_COLLECT) => self.collect(params),
                Some(OP_READ) => self.read(params),
                Some(OP_RELEASE) => Ok(envelope_ok(
                    OP_RELEASE,
                    json!({"snapshot": params["snapshot"], "released": true}),
                )),
                _ => Err(ProviderCallError::Refused(ErrorBody::new(
                    "unknown_op",
                    "the fake provider serves only page ops",
                ))),
            };
            let reply = match &answer {
                Ok(reply) if reply.binary => json!({"binary": true, "size": reply.body.len(),
                    "sha256": format!("{:x}", Sha256::digest(&reply.body))}),
                Ok(reply) => json!({"binary": false,
                    "body": serde_json::from_slice::<Value>(&reply.body).unwrap_or(Value::Null)}),
                Err(ProviderCallError::Refused(body)) => json!({"error": body}),
                Err(ProviderCallError::Transport(error)) => json!({"transport_error": error}),
            };
            self.frames
                .lock()
                .unwrap()
                .push(json!({"module": provider, "request": request, "reply": reply}));
            answer
        }
    }

    /// Lets tests hand a shared provider (`&Arc<_>`) straight to [`build`].
    #[async_trait::async_trait]
    impl<T: PageProviderPort + ?Sized> PageProviderPort for std::sync::Arc<T> {
        async fn catalog(&self) -> Result<Vec<Value>, String> {
            (**self).catalog().await
        }

        async fn call(
            &self,
            provider: &str,
            request: Value,
        ) -> Result<ProviderReply, ProviderCallError> {
            (**self).call(provider, request).await
        }
    }

    /// Where AFT's captured frames and the page files they describe live.
    pub fn aft_vectors_root() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/aft-page-collect-v1")
    }

    /// One reply frame AFT's handler wrote, rebuilt to its exact bytes.
    #[derive(Debug, Clone)]
    pub struct AftFrame {
        pub name: String,
        /// The management request body AFT's test sent for this reply.
        pub request_body: Value,
        /// The frame's flags byte; bit 0 is BINARY.
        pub flags: u8,
        /// The reply body exactly as written to the socket.
        pub body: Vec<u8>,
    }

    impl AftFrame {
        pub fn binary(&self) -> bool {
            self.flags & 1 == 1
        }

        pub fn reply(&self) -> ProviderReply {
            ProviderReply {
                body: self.body.clone(),
                binary: self.binary(),
            }
        }

        /// The decoded JSON body of a non-binary frame.
        pub fn json(&self) -> Value {
            serde_json::from_slice(&self.body).unwrap()
        }
    }

    #[derive(Deserialize)]
    struct FrameFile<'a> {
        request_body: Value,
        #[serde(borrow)]
        frame: FrameHeader<'a>,
    }

    #[derive(Deserialize)]
    struct FrameHeader<'a> {
        flags: u8,
        flags_binary: bool,
        body_len: usize,
        body_hex: Option<String>,
        #[serde(borrow)]
        body_json: Option<&'a serde_json::value::RawValue>,
    }

    /// JSON text without the whitespace between tokens, keeping key order, so
    /// a pretty-printed `body_json` turns back into the compact body bytes.
    fn compact(text: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(text.len());
        let (mut in_string, mut escaped) = (false, false);
        for byte in text.bytes() {
            if in_string {
                out.push(byte);
                if escaped {
                    escaped = false;
                } else if byte == b'\\' {
                    escaped = true;
                } else if byte == b'"' {
                    in_string = false;
                }
            } else if !byte.is_ascii_whitespace() {
                in_string = byte == b'"';
                out.push(byte);
            }
        }
        out
    }

    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("frame body_hex is hex"))
            .collect()
    }

    /// Load `frames/<name>.json`, checking the rebuilt body against the
    /// recorded length and binary flag so a decoding slip cannot pass silently.
    pub fn aft_frame(name: &str) -> AftFrame {
        let path = aft_vectors_root()
            .join("frames")
            .join(format!("{name}.json"));
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
        let file: FrameFile = serde_json::from_str(&text)
            .unwrap_or_else(|error| panic!("decode {}: {error}", path.display()));
        let body = match (&file.frame.body_hex, file.frame.body_json) {
            (Some(hex), None) => unhex(hex),
            (None, Some(json)) => compact(json.get()),
            _ => panic!("{name}: a frame carries exactly one of body_hex and body_json"),
        };
        assert_eq!(
            body.len(),
            file.frame.body_len,
            "{name}: rebuilt body length"
        );
        assert_eq!(
            file.frame.flags & 1 == 1,
            file.frame.flags_binary,
            "{name}: binary flag"
        );
        assert_eq!(
            file.frame.body_hex.is_some(),
            file.frame.flags_binary,
            "{name}: hex iff binary"
        );
        AftFrame {
            name: name.to_string(),
            request_body: file.request_body,
            flags: file.frame.flags,
            body,
        }
    }

    /// A page file AFT's capture served, by its path as AFT's test named it
    /// (`site/...`, under the vectors folder).
    pub fn aft_site_file(path: &str) -> Vec<u8> {
        let full = aft_vectors_root().join(path);
        std::fs::read(&full).unwrap_or_else(|error| panic!("read {}: {error}", full.display()))
    }

    /// The names of every captured frame, sorted, read from `frames/` so a
    /// recapture is a file swap.
    pub fn aft_frame_names() -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(aft_vectors_root().join("frames"))
            .unwrap()
            .filter_map(|entry| {
                let name = entry.unwrap().file_name().into_string().unwrap();
                name.strip_suffix(".json").map(str::to_owned)
            })
            .collect();
        names.sort();
        names
    }

    /// Captured frames whose name starts with `prefix`.
    pub fn aft_frames_named(prefix: &str) -> Vec<String> {
        aft_frame_names()
            .into_iter()
            .filter(|name| name.starts_with(prefix))
            .collect()
    }

    /// Every captured collect frame that succeeded.
    pub fn aft_collect_frames() -> Vec<String> {
        aft_frames_named("collect-")
            .into_iter()
            .filter(|name| aft_frame(name).json()["status"] == "ok")
            .collect()
    }

    /// Fail unless every page file matches the size and sha256 of every
    /// successful collect frame that lists it, and the captured read frames
    /// hold those files' bytes.
    pub fn check_aft_site_files() {
        for name in aft_collect_frames() {
            let frame = aft_frame(&name);
            let entry = frame.request_body["params"]["entry"].as_str().unwrap();
            let dir = entry.rsplit_once('/').map_or("", |(dir, _)| dir);
            for file in frame.json()["data"]["files"].as_array().unwrap() {
                let path = file["path"].as_str().unwrap();
                let bytes = aft_site_file(&format!("{dir}/{path}"));
                assert_eq!(
                    bytes.len() as u64,
                    file["size"].as_u64().unwrap(),
                    "{name}: {path} size"
                );
                assert_eq!(
                    format!("{:x}", Sha256::digest(&bytes)),
                    file["sha256"],
                    "{name}: {path} sha256"
                );
            }
        }
        for name in ["read-bytes", "read-range"] {
            let frame = aft_frame(name);
            let params = &frame.request_body["params"];
            let bytes = aft_site_file(&format!("site/{}", params["path"].as_str().unwrap()));
            let offset = params["offset"].as_u64().unwrap() as usize;
            let end = (offset + params["length"].as_u64().unwrap() as usize).min(bytes.len());
            assert_eq!(
                frame.body,
                bytes[offset..end],
                "{name}: body is the file's bytes"
            );
        }
    }

    /// Replays AFT's captured frames: `page.collect` answers with one captured
    /// collect frame, `page.release` with a captured release frame, and
    /// `page.read` with the page file's bytes in the binary frame shape of
    /// `read-bytes` and `read-range` (flags bit 0 set, raw bytes), or with a
    /// captured read refusal frame when one is set.
    pub struct AftFrameProvider {
        collect: Mutex<AftFrame>,
        /// The `site/` folder the collect frame's paths are relative to.
        page_dir: Mutex<String>,
        /// When set, `page.read` of this path answers with this captured frame.
        pub read_refusal: Mutex<Option<(String, AftFrame)>>,
        /// When set, `page.release` answers with this captured frame.
        pub release_refusal: Mutex<Option<AftFrame>>,
        /// When set, `page.read` of this path serves bytes with one byte flipped.
        pub corrupt: Mutex<Option<String>>,
        pub modules: Mutex<Vec<Value>>,
        pub calls: Mutex<Vec<(String, Value)>>,
        /// The `harness` and `session` core's collect carried; every later call
        /// must carry the same pair.
        identity: Mutex<Option<(Value, Value)>>,
        /// Every exchange in order, naming the captured frame each reply replays.
        pub frames: Mutex<Vec<Value>>,
    }

    impl AftFrameProvider {
        /// Answer collect with `frames/<collect>.json`, after checking the page
        /// files against every successful collect frame that lists them and
        /// against the captured `read-bytes` and `read-range` replies.
        pub fn new(collect: &str) -> std::sync::Arc<Self> {
            check_aft_site_files();
            let frame = aft_frame(collect);
            let entry = frame.request_body["params"]["entry"]
                .as_str()
                .unwrap()
                .to_string();
            let dir = entry
                .rsplit_once('/')
                .map_or("", |(dir, _)| dir)
                .to_string();
            std::sync::Arc::new(Self {
                collect: Mutex::new(frame),
                page_dir: Mutex::new(dir),
                read_refusal: Mutex::new(None),
                release_refusal: Mutex::new(None),
                corrupt: Mutex::new(None),
                modules: Mutex::new(vec![module("aft")]),
                calls: Mutex::new(Vec::new()),
                identity: Mutex::new(None),
                frames: Mutex::new(Vec::new()),
            })
        }

        /// The entry path AFT's capture collected, to send as `page.bundle`'s
        /// path. A frame whose request has no entry (the malformed request AFT
        /// captured on purpose) falls back to the first page's entry.
        pub fn entry(&self) -> String {
            self.collect.lock().unwrap().request_body["params"]["entry"]
                .as_str()
                .unwrap_or("site/index.html")
                .to_string()
        }

        /// Change the collect reply in memory (the frame file is untouched),
        /// re-encoding it compactly as AFT does.
        pub fn rewrite_collect(&self, edit: impl FnOnce(&mut Value)) {
            let mut frame = self.collect.lock().unwrap();
            let mut body = frame.json();
            edit(&mut body);
            frame.body = serde_json::to_vec(&body).unwrap();
            frame.name = format!("{} (rewritten in memory)", frame.name);
        }

        /// The collect frame's decoded `data`.
        pub fn collected(&self) -> Value {
            self.collect.lock().unwrap().json()["data"].clone()
        }

        pub fn ops(&self) -> Vec<String> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .map(|(_, request)| request["op"].as_str().unwrap_or_default().to_string())
                .collect()
        }

        /// Panic unless core's request `params` equal `frame`'s captured request
        /// params, apart from `skip`. AFT's test used its own session and run
        /// specific snapshot ids, so those keys are only required to be present
        /// and to hold the bundle's session and the collected snapshot.
        fn check_request(&self, frame: &AftFrame, core: &Value, skip: &[&str]) {
            let mut want = frame.request_body["params"].clone();
            let mut got = core.clone();
            for key in skip {
                for params in [&mut want, &mut got] {
                    if let Some(object) = params.as_object_mut() {
                        object.remove(*key);
                    }
                }
            }
            let (harness, session) = self
                .identity
                .lock()
                .unwrap()
                .clone()
                .expect("page.collect comes first");
            let snapshot = self.collected()["snapshot"].clone();
            for (key, expected) in [
                ("harness", harness),
                ("session", session),
                ("snapshot", snapshot),
            ] {
                if want.get(key).is_none() {
                    continue;
                }
                assert!(
                    !expected.is_null() && got.get(key) == Some(&expected),
                    "{}: core's {} request sent {key} {:?}, expected {expected}",
                    frame.name,
                    frame.request_body["op"],
                    got.get(key)
                );
                want[key] = json!(format!("<{key}>"));
                got[key] = json!(format!("<{key}>"));
            }
            // The capture was made with core's earlier, smaller limits.
            if let (Some(now), Some(then)) = (got["limits"].as_object(), want["limits"].as_object())
            {
                assert!(now.keys().eq(then.keys()), "{}: {now:?}", frame.name);
                assert!(now
                    .iter()
                    .all(|(key, limit)| limit.as_u64() >= then[key].as_u64()));
                want["limits"] = got["limits"].clone();
            }
            assert_eq!(
                got, want,
                "{}: core's request params differ from the captured request",
                frame.name
            );
        }

        /// Core asks for each file's own ranges, which AFT's capture never
        /// repeated, so a read is held to `read-bytes`'s request with core's
        /// own path and range, and the read of that frame's file to its path
        /// and offset too.
        fn check_read(&self, core: &Value) {
            let frame = aft_frame("read-bytes");
            let mut expected = frame.clone();
            let params = &mut expected.request_body["params"];
            if core["path"] == params["path"] {
                let dir = self.page_dir.lock().unwrap().clone();
                let size = aft_site_file(&format!("{dir}/{}", core["path"].as_str().unwrap())).len()
                    as u64;
                params["length"] = json!(params["length"].as_u64().unwrap().min(size));
            } else {
                for key in ["path", "offset", "length"] {
                    if let Some(value) = core.get(key) {
                        params[key] = value.clone();
                    }
                }
            }
            self.check_request(&expected, core, &[]);
        }

        fn check_collect(&self, core: &Value) {
            let frame = self.collect.lock().unwrap().clone();
            // AFT's README names the three collect requests it made different
            // from core's on purpose.
            let skip: &[&str] = match frame.name.as_str() {
                "collect-refused-invalid-request" => return,
                "collect-over-limits-omitted" | "collect-refused-entry-too-large" => &["limits"],
                _ => &[],
            };
            self.check_request(&frame, core, skip);
        }

        fn read(&self, params: &Value) -> (ProviderReply, String) {
            let path = params["path"].as_str().unwrap_or_default();
            if let Some((refused, frame)) = self.read_refusal.lock().unwrap().clone() {
                if refused == path {
                    return (frame.reply(), frame.name);
                }
            }
            let snapshot = self.collected()["snapshot"].clone();
            if params["snapshot"] != snapshot {
                let frame = aft_frame("read-refused-snapshot-expired");
                return (frame.reply(), frame.name);
            }
            let dir = self.page_dir.lock().unwrap().clone();
            let mut bytes = aft_site_file(&format!("{dir}/{path}"));
            if self.corrupt.lock().unwrap().as_deref() == Some(path) {
                if let Some(first) = bytes.first_mut() {
                    *first ^= 0xff;
                }
            }
            let offset = params["offset"].as_u64().unwrap_or(0) as usize;
            let length = params["length"].as_u64().unwrap_or(0) as usize;
            if length == 0 || length as u64 > READ_RANGE_BYTES || offset >= bytes.len() {
                let frame = aft_frame("read-refused-bad-range");
                return (frame.reply(), frame.name);
            }
            let end = (offset + length).min(bytes.len());
            let shape = if offset == 0 && end == bytes.len() {
                "read-bytes"
            } else {
                "read-range"
            };
            (
                ProviderReply {
                    body: bytes[offset..end].to_vec(),
                    binary: true,
                },
                format!("{shape} shape, bytes from {dir}/{path}"),
            )
        }

        fn release(&self, params: &Value) -> (ProviderReply, String) {
            if let Some(frame) = self.release_refusal.lock().unwrap().clone() {
                self.check_request(&aft_frame("release"), params, &[]);
                return (frame.reply(), frame.name);
            }
            // A release frame was captured for two of the three pages; the
            // third gets the first page's release reply, whose content core
            // does not read.
            let frame = ["release", "release-small-page"]
                .into_iter()
                .map(aft_frame)
                .find(|frame| frame.request_body["params"]["snapshot"] == params["snapshot"])
                .unwrap_or_else(|| aft_frame("release"));
            self.check_request(&frame, params, &[]);
            (frame.reply(), frame.name)
        }
    }

    #[async_trait::async_trait]
    impl PageProviderPort for AftFrameProvider {
        async fn catalog(&self) -> Result<Vec<Value>, String> {
            Ok(self.modules.lock().unwrap().clone())
        }

        async fn call(
            &self,
            provider: &str,
            request: Value,
        ) -> Result<ProviderReply, ProviderCallError> {
            self.calls
                .lock()
                .unwrap()
                .push((provider.to_string(), request.clone()));
            let params = &request["params"];
            let (reply, source) = match request["op"].as_str() {
                Some(OP_COLLECT) => {
                    *self.identity.lock().unwrap() =
                        Some((params["harness"].clone(), params["session"].clone()));
                    self.check_collect(params);
                    let frame = self.collect.lock().unwrap().clone();
                    (frame.reply(), frame.name)
                }
                Some(OP_READ) => {
                    self.check_read(params);
                    self.read(params)
                }
                Some(OP_RELEASE) => self.release(params),
                other => panic!("AFT serves no page op {other:?}"),
            };
            let summary = if reply.binary {
                json!({"binary": true, "size": reply.body.len(),
                       "sha256": format!("{:x}", Sha256::digest(&reply.body))})
            } else {
                json!({"binary": false, "body": serde_json::from_slice::<Value>(&reply.body).unwrap()})
            };
            self.frames.lock().unwrap().push(
                json!({"module": provider, "request": request, "replayed": source, "reply": summary}),
            );
            Ok(reply)
        }
    }

    /// Replace the collect frame, for a refusal or a second page.
    impl AftFrameProvider {
        pub fn set_collect(&self, name: &str) {
            let frame = aft_frame(name);
            let entry = frame.request_body["params"]["entry"]
                .as_str()
                .unwrap_or("")
                .to_string();
            *self.page_dir.lock().unwrap() = entry
                .rsplit_once('/')
                .map_or("", |(dir, _)| dir)
                .to_string();
            *self.collect.lock().unwrap() = frame;
        }
    }
}
