#![allow(dead_code)]
//! Shared e2e rig: a configurable host-provider stub + a real subc-core daemon supervising the
//! real prefrontal-core-module, plus a connected consumer with an open management-surface route.
//!
//! The pre-existing per-file scaffolds (manager_completion_e2e, manager_restart_e2e, ...) each
//! duplicated ~230 lines of this. New audit-path tests build on THIS instead. The host state is a
//! superset (every `host.*` op the module can call) behind one `Arc<Mutex<HostState>>` so a test
//! configures the transcript/todos/status/session_list and reads back per-effect call counts.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prefrontal_test_support::TestDaemon as Child;
use serde_json::{json, Value};
use subc_protocol::manifest::{
    Bindings, CapabilityDeclarations, Concurrency, ExecutionMode, IdentityBinding, IdentityScope,
    ManagementOperation, ManagementOperationKind, ModuleManifest, ProviderRole, StorageBinding,
    StorageKind, StorageScope, Tool, TrustTier,
};
use subc_protocol::session::{ModuleControlRequest, ModuleControlResponse};
use subc_protocol::{Flags, Frame, FrameType, ModuleHelloBody, Priority, PROTOCOL_VERSION};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex};

use super::{
    connect_consumer, control_rpc_waiting, json_route_open_with_identity, unique_temp_dir,
    wait_for_catalog, work_op, TestRoute, MODULE_ID, SETUP_TIMEOUT,
};

mod stand_in_daemon;
pub use stand_in_daemon::start_daemon_with_only_stand_ins;

/// The fixture stores either CanonicalMessage arrays or a scripted transcript
/// page. `host.session_transcript` needs the message array, including when empty.
fn transcript_messages(transcript: &Value) -> Value {
    if transcript.is_null() {
        json!([])
    } else if let Some(messages) = transcript.get("messages") {
        messages.clone()
    } else {
        transcript.clone()
    }
}

fn transcript_page(transcript: &Value, exists: bool) -> Value {
    if transcript.is_null() || transcript.is_array() {
        let messages = transcript_messages(transcript);
        let mut page = json!({"messages":messages,"nextBeforeOrdinal":null});
        if !exists && messages.as_array().is_some_and(Vec::is_empty) {
            page["emptyReason"] = json!("session_not_found");
        }
        page
    } else {
        transcript.clone()
    }
}

/// Configurable host state + per-effect call counters. A test mutates the served reads and reads
/// back the counts; the provider task locks this for every inbound `host.*` request.
pub struct HostState {
    /// per-effect-type counters.
    pub create: usize,
    pub abort: usize,
    pub notify: usize,
    pub prompt: usize,
    /// notify target_session_ids in dispatch order (serialization / target assertions).
    pub notify_targets: Vec<String>,
    /// abort target_session_ids in dispatch order (cascade / orphan assertions).
    pub abort_targets: Vec<String>,
    /// The transcript served for `host.session_transcript` and transcript-page reads (Null = empty).
    pub transcript: Value,
    /// Parameters received by `host.session_transcript`, used to verify scoped rereads.
    pub transcript_requests: Vec<Value>,
    /// Number of host.session_transcript_page calls observed by the fake provider.
    pub transcript_page_calls: usize,
    /// Exact parameters received by host.session_transcript_page in dispatch order.
    pub transcript_page_requests: Vec<Value>,
    /// Artificial latency before the fake provider snapshots transcript bytes. Timing tests use
    /// this to make provider latency exceed the module's slow-request reporting threshold.
    pub transcript_page_delay_ms: u64,
    /// Delay after snapshotting transcript bytes but before replying. Race tests use this window to
    /// inject an event after the page content is fixed but before the module records its token.
    pub transcript_page_after_read_delay_ms: u64,
    /// The todos served for `host.session_todos` (Null = absent → not blocking).
    pub todos: Value,
    /// The canonical status served when no directory override matches. Null means
    /// absent from the host status map, not proof that the session is missing.
    pub status: Value,
    /// Optional directory-scoped status overrides for `host.session_status`. OpenCode scopes the live
    /// status map by directory for worktree sessions, so tests can require the exact worktree path.
    pub status_by_directory: HashMap<String, Value>,
    /// Every `directory` value the status probe asked for, in call order.
    pub status_directories: Vec<Option<String>>,
    /// What `host.session_exists` returns (the crash confirm). Default true.
    pub exists: bool,
    /// The sessions served for `host.session_list` (the create-reconcile adopt source).
    pub session_list: Value,
    /// Delay (ms) applied before serving a create_session effect: models a loaded host whose
    /// create round-trips serialize behind a launch burst (the launch reply-budget case).
    pub create_delay_ms: u64,
    /// Delay (ms) applied before serving prompt_session/renudge_parent effects: models a loaded host
    /// while the prompt RPC must reply early and keep its in-flight guard until delivery settles.
    pub prompt_delay_ms: u64,
    /// The instanceID the ping reports (a NEW value across a logical restart).
    pub instance_id: String,
    /// The epoch the ping reports (resets to 1 on a logical restart).
    pub epoch: i64,
    /// The `directory` of the most recent create_session effect (the session's working dir:
    /// a mason task's WORKTREE path, else the parent dir). None until a create runs.
    pub last_create_directory: Option<String>,
    /// If set, the next create returns this exact sessionId (else mints ses_c_{n}).
    pub next_create_session: Option<String>,
    /// If true, `host.session_transcript` returns an Error frame (the gate-read-failure path).
    pub fail_transcript: bool,
    /// Every host.execute_effect call in dispatch order.
    pub effect_calls: Vec<EffectCall>,
    /// Scripted outcomes for prompt_session/renudge_parent calls; empty means success.
    pub prompt_outcomes: Vec<Value>,
}

#[derive(Debug, Clone)]
pub struct EffectCall {
    pub effect_id: String,
    pub effect_type: String,
    pub transport: Option<String>,
    pub payload: Value,
}

impl Default for HostState {
    fn default() -> Self {
        HostState {
            create: 0,
            abort: 0,
            notify: 0,
            prompt: 0,
            notify_targets: Vec::new(),
            abort_targets: Vec::new(),
            transcript: Value::Null,
            transcript_requests: Vec::new(),
            transcript_page_calls: 0,
            transcript_page_requests: Vec::new(),
            transcript_page_delay_ms: 0,
            transcript_page_after_read_delay_ms: 0,
            todos: Value::Null,
            status: Value::Null,
            status_by_directory: HashMap::new(),
            status_directories: Vec::new(),
            exists: true,
            session_list: json!([]),
            create_delay_ms: 0,
            prompt_delay_ms: 0,
            last_create_directory: None,
            instance_id: "inst-rig".to_string(),
            // STABLE epoch 0 for a single-connection (no-reconnect) test: the module's EpochMirror
            // starts at 0, so observe(0) never advances → no spurious reconnect sweep. Reporting a
            // higher epoch here would make the FIRST effect on a fresh channel self-sweep its own
            // create intent (mirror 0 → reply epoch advances → sweep demotes it to outcome_unknown
            // → the launch reports `starting`/outcome_unknown), which is correct production
            // behavior but nondeterministic in a test. A reconnect/restart test sets epoch
            // explicitly (and bumps instance_id) to exercise that path on purpose.
            epoch: 0,
            next_create_session: None,
            fail_transcript: false,
            effect_calls: Vec::new(),
            prompt_outcomes: Vec::new(),
        }
    }
}

pub type SharedHost = Arc<Mutex<HostState>>;

pub type SharedLlmRunner = Arc<Mutex<LlmRunnerState>>;

#[path = "../../support/llm_runner_fixture_contracts.rs"]
mod fixture_contracts;
pub use fixture_contracts::declared_tool;

#[path = "../../support/routing_fixture_contracts.rs"]
mod routing_fixture_contracts;

/// In-process fake llm-runner management surface. It speaks the real subc unary route so the
/// module-side consumer is tested against the same transport and wire envelope as production.
pub struct LlmRunnerState {
    /// A person-started session on the named runner, rather than a Broca worker.
    pub attached_harness: Option<String>,
    pub sends: Vec<Value>,
    pub send_attempts: Vec<Value>,
    pub send_routes: Vec<(PathBuf, String)>,
    pub send_refusals: std::collections::VecDeque<Vec<u8>>,
    pub send_refusal_bytes: Option<Vec<u8>>,
    /// An auth-paused run only resumes on its admitting send's exact request.
    pub auth_paused_send: Option<Value>,
    pub bind_refusal: Option<Vec<u8>>,
    pub session_calls: Vec<(String, String)>,
    pub session_method_errors: HashMap<(String, String), Value>,
    /// Error replies to emit for successive `role.describe` calls before advertising normally.
    pub role_describe_errors: std::collections::VecDeque<Value>,
    pub retracts: Vec<String>,
    pub retract_params: Vec<Value>,
    pub cancels: Vec<String>,
    pub order: Vec<String>,
    pub read_response: Value,
    pub read_responses_by_session: HashMap<String, Value>,
    pub read_requests: Vec<Value>,
    /// Delay after fixing session.read bytes but before replying, used to inject an event into the
    /// module's provider-read/token-stamp window.
    pub read_page_after_read_delay_ms: u64,
    /// Overrides `session.read` keyed by `send_id` from the most recent matching `session.send`.
    pub read_responses_by_send_id: HashMap<String, Value>,
    pub status_response: Value,
    pub status_responses_by_session: HashMap<String, Value>,
    pub active_run_id: Option<String>,
    pub active_runs_by_session: HashMap<String, String>,
    pub started_runs_by_submission: HashMap<String, String>,
    pub queued_send_ids: Vec<String>,
    /// Run IDs assigned at queue admission, before any run_started event.
    pub queued_runs_by_submission: HashMap<String, String>,
    /// Durable receipts keyed by session and send id, including queued admissions.
    pub send_receipts: HashMap<(String, String), Value>,
    pub send_status_capability: bool,
    pub drain_queued_on_retract: bool,
    pub force_next_send_pending: bool,
    pub status_polls: usize,
    /// Every `run.status` params object, in call order.
    pub status_params: Vec<Value>,
    /// Whether a finished submit-tool run reports a submitted result (see
    /// `with_submission`). A test whose run ends with no proven result clears it.
    pub submits_mason_result: bool,
    pub status_routes: Vec<(PathBuf, String)>,
    /// Per-run `run.status` replies keyed by run id.
    pub status_responses_by_run: HashMap<String, Value>,
    /// Run ids a `run.cancel` stopped (answered `ack`).
    pub cancelled_run_ids: Vec<String>,
    pub send_delay_ms: u64,
    pub send_errors_by_provider: HashMap<String, (String, String)>,
    pub oneshot_text_by_prompt: HashMap<String, String>,
    /// Keep scripted one-shot runs active until the test completes them.
    pub hold_oneshot_runs: bool,
    pub read_text_by_prompt_fragment: Vec<(String, String)>,
    /// Full session pages for scripted replies that must retain earlier tool calls and results.
    pub read_responses_by_prompt_fragment: Vec<(String, Value)>,
    pub subscribe_requests: Vec<Value>,
    pub active_subscriptions: usize,
    pub unsubscribe_count: usize,
    pub stream_senders: Vec<mpsc::UnboundedSender<LlmRunnerStreamEvent>>,
    pub route_project_roots: HashMap<u16, PathBuf>,
    pub route_sessions: HashMap<u16, String>,
    stream_controls: HashMap<(u16, u64), mpsc::UnboundedSender<LlmRunnerStreamEvent>>,
    /// Declare the steer group in role.describe and honour steering on session.send.
    /// The fake's daemon catalog deliberately contains no interim delivery capability.
    pub send_delivery_capability: bool,
    /// Answer the next steered send `pending`, as Broca does when a steer races a turn that
    /// has just stopped taking steers.
    pub race_next_steer: bool,
    /// Accepted sends to a restart-paused run return the producer's paused receipt.
    /// A keyed resend must not append another send or start a run.
    pub paused_reply_reason: Option<String>,
    /// Declare the `plans` group (and `session.baseline`) in role.describe, and admit a
    /// session's first send from its plan the way Broca does: freeze the route's scope
    /// stamp and the plan, and answer the baseline.
    pub plans_capability: bool,
    pub optional_tools_capability: bool,
    /// The scope stamp the daemon put on each bound route, as JSON (None when unscoped).
    pub route_scopes: HashMap<u16, Option<Value>>,
    /// The principal the daemon attested on each bound route, as JSON.
    pub route_principals: HashMap<u16, Option<Value>>,
    /// Per session: what its plan-admitting first send froze
    /// (`{scope, principal, plan, plan_identity, baseline}`).
    pub admissions: HashMap<String, Value>,
    /// Every `session.send` attempt's send id with the scope stamp of the route it came on.
    pub send_scopes: Vec<(String, Option<Value>)>,
}

#[derive(Debug, Clone)]
pub enum LlmRunnerStreamEvent {
    Data(Value),
    Error { code: String, message: String },
    End,
    Cancel,
}

impl Default for LlmRunnerState {
    fn default() -> Self {
        Self {
            attached_harness: None,
            sends: Vec::new(),
            send_attempts: Vec::new(),
            send_routes: Vec::new(),
            send_refusals: std::collections::VecDeque::new(),
            send_refusal_bytes: None,
            auth_paused_send: None,
            bind_refusal: None,
            session_calls: Vec::new(),
            session_method_errors: HashMap::new(),
            role_describe_errors: std::collections::VecDeque::new(),
            retracts: Vec::new(),
            retract_params: Vec::new(),
            cancels: Vec::new(),
            order: Vec::new(),
            read_response: json!({
                "history_version": 1,
                "incarnation": "fixture-lineage",
                "messages": [],
                "lineage_state": { "last_run_id": null, "state": "active", "reason": null, "error": null }
            }),
            read_responses_by_session: HashMap::new(),
            read_responses_by_send_id: HashMap::new(),
            read_requests: Vec::new(),
            read_page_after_read_delay_ms: 0,
            status_response: json!({ "state": "active" }),
            submits_mason_result: true,
            status_responses_by_session: HashMap::new(),
            active_run_id: None,
            active_runs_by_session: HashMap::new(),
            started_runs_by_submission: HashMap::new(),
            queued_send_ids: Vec::new(),
            queued_runs_by_submission: HashMap::new(),
            send_receipts: HashMap::new(),
            send_status_capability: true,
            drain_queued_on_retract: false,
            force_next_send_pending: false,
            status_polls: 0,
            status_params: Vec::new(),
            status_routes: Vec::new(),
            status_responses_by_run: HashMap::new(),
            cancelled_run_ids: Vec::new(),
            send_delay_ms: 0,
            send_errors_by_provider: HashMap::new(),
            oneshot_text_by_prompt: HashMap::new(),
            hold_oneshot_runs: false,
            read_text_by_prompt_fragment: Vec::new(),
            read_responses_by_prompt_fragment: Vec::new(),
            subscribe_requests: Vec::new(),
            active_subscriptions: 0,
            unsubscribe_count: 0,
            stream_senders: Vec::new(),
            route_project_roots: HashMap::new(),
            route_sessions: HashMap::new(),
            stream_controls: HashMap::new(),
            send_delivery_capability: false,
            race_next_steer: false,
            paused_reply_reason: None,
            plans_capability: true,
            optional_tools_capability: false,
            route_scopes: HashMap::new(),
            route_principals: HashMap::new(),
            admissions: HashMap::new(),
            send_scopes: Vec::new(),
        }
    }
}

/// SHA-256 of a value's canonical JSON (sorted keys, compact): the fake's plan identity.
fn fake_digest(value: &Value) -> String {
    use sha2::{Digest, Sha256};
    fn canonical(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let sorted: std::collections::BTreeMap<_, _> =
                    map.iter().map(|(k, v)| (k.clone(), canonical(v))).collect();
                serde_json::to_value(sorted).unwrap()
            }
            Value::Array(items) => Value::Array(items.iter().map(canonical).collect()),
            other => other.clone(),
        }
    }
    let bytes = serde_json::to_vec(&canonical(value)).unwrap();
    Sha256::digest(&bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The baseline the fake freezes from a plan: one item per provider in the plan, the plan's
/// composition digest and the composed tool names, sorted.
fn fake_baseline(plan: &Value) -> Value {
    let mut providers: Vec<String> = plan["composition"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| entry["provider"].as_str().map(str::to_owned))
        .collect();
    providers.sort();
    let mut tool_names: Vec<String> = plan["composition"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|entry| entry["tools"].as_array().cloned().unwrap_or_default())
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .collect();
    tool_names.sort();
    json!({
        "items": providers
            .iter()
            .map(|provider| json!({"provider": provider, "item_digest": fake_digest(&json!([provider, plan]))}))
            .collect::<Vec<_>>(),
        "composition_digest": plan["composition_digest"],
        "tool_names": tool_names,
        "accepted_generation": 0,
        "applied_generation": 0,
    })
}

impl LlmRunnerState {
    pub fn send_receipt(&self, session: &str, send_id: &str) -> Option<Value> {
        let receipt = self.send_receipts.get(&(session.into(), send_id.into()))?;
        if receipt["state"] == "retracted" {
            return Some(json!({"state":"retracted"}));
        }
        if let Some(run) = receipt["submission_id"]
            .as_str()
            .and_then(|submission| self.started_runs_by_submission.get(submission))
        {
            // A queued send that started its own run has been delivered as that
            // run's turn, as a real runner's send_status reports it.
            return Some(
                json!({"state": "active", "run_id": run, "delivered": {"as": "turn", "ref": run}}),
            );
        }
        Some(receipt.clone())
    }

    /// The session-level `run.status` reply the test configured for this route's session.
    fn session_status(&self, route_session: &str) -> &Value {
        self.status_responses_by_session
            .get(route_session)
            .unwrap_or(&self.status_response)
    }

    /// The `run.status` reply for a run that is neither active nor scripted: the
    /// session's status, as [`Self::with_submission`] reports it for that run.
    fn finished_run_status(&self, route_session: &str, run_id: &str) -> Value {
        let status = self.session_status(route_session).clone();
        // Only a worker task's session runs a Mason; consult seats also ask for a
        // submit tool, but submit their own reply shapes.
        if route_session.starts_with("alfonso:bg_") {
            self.with_submission(run_id, status)
        } else {
            status
        }
    }

    /// Broca reports a finished run's structured output in that run's status. A run
    /// started by a send that asked for the `submit_result` tool, and that ended
    /// normally, answers as a model that submitted its result; the test's final
    /// assistant text becomes the report's note. Any other status is returned as is.
    fn with_submission(&self, run_id: &str, status: Value) -> Value {
        let finished = status["state"] == "completed"
            || (status["state"] == "idle" && status["reason"] == "Completed");
        let submit_tool = self.sends.iter().any(|send| {
            run_id.strip_prefix("run-") == send["send_id"].as_str()
                && send["structured_output"]["mode"] == "submit_tool"
        });
        if !self.submits_mason_result
            || !finished
            || !submit_tool
            || status.get("structured_output").is_some()
        {
            return status;
        }
        let text = self.read_response["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|message| message["message"]["role"] == "assistant")
            .flat_map(|message| {
                message["message"]["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
            })
            .filter(|part| part["type"] == "text")
            .filter_map(|part| part["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        json!({
            "state": "completed", "reason": "Completed", "run_id": run_id,
            "structured_output": {
                "mode": "submit_tool", "enforcement": "enforced", "validation": "passed",
                "value": {
                    "status": "completed", "changed_files": [], "commit_sha": "",
                    "verified": [], "notes": [text], "mutation_evidence": [],
                    "confidence": null, "least_confident": [],
                },
            },
        })
    }

    /// Whether the fake engine still has `run_id` running. Broca runs at most one run per
    /// session and reports the session active exactly while it does, so a run is active only
    /// while the configured session status is active. A test that sets a non-active session
    /// status is saying the run ended; the fake's active-run bookkeeping, which nothing clears
    /// when a run ends, must then stop answering `active` (or `ack` to a cancel) for it.
    fn run_is_active(&self, route_session: &str, run_id: &str) -> bool {
        let session_active = matches!(
            self.session_status(route_session)["state"].as_str(),
            Some("active" | "running")
        );
        session_active
            && (self.active_run_id.as_deref() == Some(run_id)
                || self
                    .active_runs_by_session
                    .values()
                    .any(|active| active == run_id))
    }
}

fn paginate_llm_read(mut response: Value, params: &Value) -> Value {
    let Some(messages) = response.get_mut("messages").and_then(Value::as_array_mut) else {
        return response;
    };
    let limit = params
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(messages.len() as u64) as usize;
    let start = params
        .get("from_ordinal")
        .and_then(Value::as_u64)
        .map(|ordinal| ordinal as usize)
        .unwrap_or_else(|| messages.len().saturating_sub(limit));
    let end = start.saturating_add(limit).min(messages.len());
    let page = messages[start.min(messages.len())..end].to_vec();
    let next_from_ordinal = (end < messages.len()).then_some(end as u64);
    *messages = page;
    if let Some(object) = response.as_object_mut() {
        object.insert("next_from_ordinal".to_string(), json!(next_from_ordinal));
    }
    response
}

fn llm_completed_read(text: &str) -> Value {
    json!({
        "history_version": 1,
        "incarnation": "lineage-completed",
        "messages": [{
            "ordinal": 1,
            "mid": "m1",
            "message": {
                "role": "assistant",
                "content": [{ "type": "text", "text": text }],
                "origin": { "message_id": "m-oneshot" }
            }
        }],
        "lineage_state": { "last_run_id": "run-oneshot", "state": "completed", "reason": "completed", "error": null }
    })
}

/// Text sent to the provider, including cacheable prefixes carried as prompt blocks.
pub fn llm_send_text(request: &Value) -> String {
    request["prompt"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| {
            request["prompt_blocks"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join("\n")
        })
}

/// A canonical transcript with valid output + a terminal turn-end (a completed task). The
/// createdAt is far-future so it is always AFTER the task's real-epoch started_at.
pub const POST_START_MS: i64 = 9_999_999_999_999;

pub fn done_transcript() -> Value {
    json!([{
        "role": "assistant",
        "createdAt": POST_START_MS,
        "isCompaction": false,
        "parts": [
            { "kind": "text", "text": "the final answer" },
            { "kind": "turn_end", "stop_reason": "stop" }
        ]
    }])
}

/// A canonical transcript with output but NO turn-end (still working).
pub fn working_transcript() -> Value {
    json!([{
        "role": "assistant",
        "createdAt": POST_START_MS,
        "isCompaction": false,
        "parts": [ { "kind": "text", "text": "still working" } ]
    }])
}

/// The running daemon process + its rig dir (cleaned on drop).
pub struct RealDaemon {
    child: Child,
    rig: PathBuf,
    log_path: Option<PathBuf>,
    pub connection_file: PathBuf,
    pub attachment_spool: PathBuf,
    pub head_runner: SharedLlmRunner,
    _head_runner_stop: oneshot::Sender<()>,
    /// Core's room delivery runs only from the bus; see `test_bus`.
    _bus: super::test_bus::TestBus,
    _short_data_home: Option<tempfile::TempDir>,
}

impl RealDaemon {
    /// The daemon's rig directory; its data home, under which each supervised
    /// module's store opens, is `<rig>/data`.
    pub fn rig_dir(&self) -> &Path {
        &self.rig
    }

    pub fn test_bus_url(&self) -> &str {
        &self._bus.url
    }
    /// The directory a fenced ambient root (TMPDIR, XDG_DATA_HOME, ...)
    /// resolves to inside this rig. The daemon and every supervised module see
    /// only these paths, so assertions about where the module puts things
    /// (its manager root, logs, stores) compute expectations from here.
    pub fn fenced_env_dir(&self, var: &str) -> PathBuf {
        prefrontal_test_support::fenced_subc_env_dir(&self.rig, var)
    }

    /// The process id of the running core, from the daemon's list of children.
    pub fn core_pid(&self) -> Option<u64> {
        let children = self.rig.join("data/cortexkit/run/live-children.json");
        let children: Value = serde_json::from_slice(&std::fs::read(children).ok()?).ok()?;
        children["children"]
            .as_array()?
            .iter()
            .find(|child| child["module_id"] == MODULE_ID)?["pid"]
            .as_u64()
    }

    /// Let the daemon replace itself with a new process image while core keeps
    /// running, as an update of the service does, and wait until the new image
    /// serves. Each attempt takes one answer from the rig's operator script. Every
    /// connection ends, and a supervised module that doesn't support this
    /// update is started anew with a new nonce. The rig must have been started
    /// with `updates_in_place`.
    pub async fn replace_in_place(&self) {
        let before = connection_file::read(&self.connection_file)
            .unwrap()
            .daemon_id;
        let mut stream = connect_consumer(&self.connection_file).await;
        let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
        let mut corr = 1;
        // The daemon hashes its own image in the background after it starts.
        let running = loop {
            let described =
                super::control_rpc(&mut stream, corr, json!({"op": "server.describe"})).await;
            let described: Value = serde_json::from_slice(&described.body).unwrap();
            let digest = &described["counters"]["daemon_identity"]["executable_sha256"];
            if digest.is_string() {
                break digest.clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the daemon never named its image: {described}\n{}",
                self.daemon_log()
            );
            corr += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        let request = json!({"op": "daemon.upgrade_in_place", "executable_sha256": running});
        let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
        let started = loop {
            corr += 1;
            let reply =
                control_rpc_waiting(&mut stream, corr, request.clone(), SETUP_TIMEOUT).await;
            let reply: Value = serde_json::from_slice(&reply.body).unwrap();
            // It refuses while one of its modules is starting or stopping.
            if reply["code"] != "upgrade_busy" || tokio::time::Instant::now() >= deadline {
                break reply;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        };
        assert_eq!(started["outcome"], "exec_started", "{started}");
        // The daemon left core running. Core can still give up while it
        // reconnects, so a test compares `core_pid` too.
        assert!(
            started["carried"]
                .as_array()
                .is_some_and(|carried| carried.iter().any(|module| module == MODULE_ID)),
            "core didn't stay up: {started}"
        );
        let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
        while connection_file::read(&self.connection_file)
            .map_or(true, |current| current.daemon_id == before)
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the replaced daemon never served again\n{}",
                self.daemon_log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The daemon's own log: its stderr when the rig captures it, then the
    /// `subc.*.log` files it writes under the rig's data home.
    pub fn daemon_log(&self) -> String {
        let mut log = self
            .log_path
            .as_ref()
            .and_then(|path| std::fs::read_to_string(path).ok())
            .unwrap_or_default();
        let log_dir = self.rig.join("data/cortexkit/run/logs");
        let mut files: Vec<PathBuf> = std::fs::read_dir(&log_dir)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| entry.path())
                    .filter(|path| {
                        path.file_name()
                            .and_then(|name| name.to_str())
                            .is_some_and(|name| name.starts_with("subc.") && name.ends_with(".log"))
                    })
                    .collect()
            })
            .unwrap_or_default();
        files.sort();
        for file in files {
            log.push_str(&std::fs::read_to_string(file).unwrap_or_default());
        }
        log
    }

    /// The supervised core module's SQLite store; see [`Rig::core_store_path`].
    pub fn core_store_path(&self) -> PathBuf {
        self.rig
            .join("data/cortexkit")
            .join(MODULE_ID)
            .join("store.db")
    }

    /// The module's stderr as the daemon captured it; see [`Rig::captured_logs`].
    pub fn module_stderr_log(&self) -> String {
        std::fs::read_to_string(self.module_stderr_path()).unwrap_or_default()
    }

    fn module_stderr_path(&self) -> PathBuf {
        self.rig
            .join("data/cortexkit/run/logs")
            .join(format!("{MODULE_ID}.stderr.log"))
    }

    fn print_failure_logs(&self) {
        fn tail(log: &str, count: usize) -> String {
            let mut last: Vec<_> = log.lines().rev().take(count).collect();
            last.reverse();
            last.join("\n")
        }

        let daemon = self.daemon_log();
        let module = format!("module_id={MODULE_ID}");
        let exits: Vec<_> = daemon
            .lines()
            .rev()
            .filter(|line| {
                line.split_whitespace().any(|field| field == module)
                    && (line.contains("exit_signal=") || line.contains("exit_code="))
            })
            .take(8)
            .collect();
        eprintln!("core exit records (newest first):\n{}", exits.join("\n"));
        eprintln!("daemon log tail:\n{}", tail(&daemon, 80));
        let stderr = self.module_stderr_path();
        let captured = self.module_stderr_log();
        for line in captured.lines().filter(|line| {
            line.contains("fatal runtime error") || line.contains("has overflowed its stack")
        }) {
            eprintln!("core stderr fatal: {line}");
        }
        eprintln!(
            "core stderr tail ({}):\n{}",
            stderr.display(),
            tail(&captured, 80)
        );
        let durable = self
            .fenced_env_dir("XDG_DATA_HOME")
            .join("cortexkit")
            .join(prefrontal_core::DATA_DIRECTORY)
            .join("daemon.log");
        match std::fs::read_to_string(&durable) {
            Ok(log) => eprintln!(
                "core's own daemon log tail ({}):\n{}",
                durable.display(),
                tail(&log, 80)
            ),
            Err(error) => eprintln!(
                "core's own daemon log unavailable ({}): {error}",
                durable.display()
            ),
        }
    }
}

impl Drop for RealDaemon {
    fn drop(&mut self) {
        self.child.stop();
        // A frame timeout can hide a supervised core crash. Read both logs before
        // removing the rig so the failed test reports the process's actual error.
        if std::thread::panicking() {
            self.print_failure_logs();
        }
        let _ = std::fs::remove_dir_all(&self.rig);
    }
}

fn clear_supervised_module_env_for_client_tests() {
    // These e2e clients may run inside Mason's supervised subc module environment.
    // Observed failure without clearing: SUBC_MODULE_ID=aft and SUBC_LAUNCH_NONCE
    // were inherited, then route.open failed with
    // "bad_consumer_identity (consumer_identity for module_id 'aft' did not match a supervised launch nonce)".
    // The test daemon and test client must authenticate as ordinary clients instead.
    std::env::remove_var("SUBC_MODULE_ID");
    std::env::remove_var("SUBC_LAUNCH_NONCE");
    // The variable naming the daemon's nonce pipe arrives without the pipe in a
    // process a module spawned, and the SDK's accessor refuses it by name
    // rather than treating the process as unsupervised.
    std::env::remove_var("SUBC_LAUNCH_NONCE_FD");
}

/// Start a real subc-core daemon supervising the real prefrontal-core-module with diagnostics enabled.
pub async fn start_real_daemon(label: &str) -> RealDaemon {
    start_real_daemon_with_diagnostics(label, true).await
}

/// Start a real daemon with diagnostic-only operations explicitly enabled or disabled.
pub async fn start_real_daemon_with_diagnostics(
    label: &str,
    diagnostics_enabled: bool,
) -> RealDaemon {
    start_real_daemon_with_options(
        label,
        diagnostics_enabled,
        false,
        json!({}),
        &[],
        ProjectsRegistryMode::Disabled,
        false,
    )
    .await
}

async fn start_real_daemon_capturing_logs(label: &str) -> RealDaemon {
    start_real_daemon_with_options(
        label,
        true,
        true,
        json!({}),
        &[],
        ProjectsRegistryMode::Disabled,
        false,
    )
    .await
}

/// Start a real daemon with diagnostics on and logs captured, adding `extra_module_env`
/// (a JSON object) to the supervised module's environment.
pub async fn start_real_daemon_with_module_env(label: &str, extra_module_env: Value) -> RealDaemon {
    start_real_daemon_with_options(
        label,
        true,
        true,
        extra_module_env,
        &[],
        ProjectsRegistryMode::Disabled,
        false,
    )
    .await
}

/// Start a real daemon (diagnostics on, logs captured) whose config lets the
/// core module open routes to `targets` carrying admission facts: core is a
/// reserved module and is named in `admission_facts_carrier_module_id`, with
/// `targets` as `admission_facts_targets`. Production configures the same for
/// cerebellum. Without it the browser relay's route open is refused
/// `admission_facts_not_permitted`.
pub async fn start_real_daemon_as_admission_carrier(label: &str, targets: &[&str]) -> RealDaemon {
    start_real_daemon_with_options(
        label,
        true,
        true,
        json!({}),
        targets,
        ProjectsRegistryMode::Disabled,
        true,
    )
    .await
}

/// Let core forward its browser-relay policy decisions to `targets` while
/// supervising extra modules. Their launch nonces prove which module opens
/// each outgoing route.
/// Seed the store before core starts and acquires its exclusive writer lease.
pub async fn start_real_daemon_as_admission_carrier_with_supervised_modules(
    label: &str,
    targets: &[&str],
    modules: Value,
    seed: impl FnOnce(&Path, &Path),
) -> RealDaemon {
    start_real_daemon_with_options_and_modules(
        label,
        true,
        true,
        json!({}),
        targets,
        ProjectsRegistryMode::Disabled,
        true,
        seed,
        modules,
    )
    .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProjectsRegistryMode {
    Disabled,
    Enabled,
}

/// Hosted push authorizes the daemon-stamped reserved core principal, not a
/// module name supplied in a request body.
pub async fn start_reserved_core_daemon(label: &str) -> RealDaemon {
    start_real_daemon_with_options(
        label,
        true,
        true,
        json!({}),
        &[],
        ProjectsRegistryMode::Disabled,
        true,
    )
    .await
}

async fn start_real_daemon_with_options(
    label: &str,
    diagnostics_enabled: bool,
    capture_logs: bool,
    extra_module_env: Value,
    admission_facts_targets: &[&str],
    projects_registry: ProjectsRegistryMode,
    reserved_core: bool,
) -> RealDaemon {
    start_real_daemon_with_options_and_seed(
        label,
        diagnostics_enabled,
        capture_logs,
        extra_module_env,
        admission_facts_targets,
        projects_registry,
        reserved_core,
        |_, _| {},
    )
    .await
}

/// Seed the supervised store before the real core process can open it. The home
/// passed to the callback is the same fenced home the daemon gives its modules.
pub async fn start_real_daemon_with_store_seed(
    label: &str,
    seed: impl FnOnce(&Path, &Path),
) -> RealDaemon {
    start_real_daemon_with_options_and_seed(
        label,
        true,
        true,
        json!({}),
        &[],
        ProjectsRegistryMode::Disabled,
        false,
        seed,
    )
    .await
}

async fn start_real_daemon_with_options_and_seed(
    label: &str,
    diagnostics_enabled: bool,
    capture_logs: bool,
    extra_module_env: Value,
    admission_facts_targets: &[&str],
    projects_registry: ProjectsRegistryMode,
    reserved_core: bool,
    seed: impl FnOnce(&Path, &Path),
) -> RealDaemon {
    start_real_daemon_with_options_and_modules(
        label,
        diagnostics_enabled,
        capture_logs,
        extra_module_env,
        admission_facts_targets,
        projects_registry,
        reserved_core,
        seed,
        json!({}),
    )
    .await
}

/// Supervise a real carrier fixture so its routes receive the daemon's reserved
/// principal. A module name in an unsupervised HELLO must not grant that right.
pub async fn start_real_daemon_with_supervised_modules(
    label: &str,
    extra_module_env: Value,
    modules: Value,
) -> RealDaemon {
    start_real_daemon_with_options_and_modules(
        label,
        true,
        true,
        extra_module_env,
        &[],
        ProjectsRegistryMode::Disabled,
        false,
        |_, _| {},
        modules,
    )
    .await
}

/// [`start_real_daemon_with_supervised_modules`] with core itself reserved, as
/// [`start_reserved_core_daemon`] starts it: core's own outbound routes then
/// carry the daemon-stamped `reserved:prefrontal-core` principal.
pub async fn start_reserved_core_daemon_with_supervised_modules(
    label: &str,
    extra_module_env: Value,
    modules: Value,
) -> RealDaemon {
    start_real_daemon_with_options_and_modules(
        label,
        true,
        true,
        extra_module_env,
        &[],
        ProjectsRegistryMode::Disabled,
        true,
        |_, _| {},
        modules,
    )
    .await
}

/// Run real core scope publication with a real project-identity provider and
/// additional supervised modules, rather than the capability-only stub.
pub async fn start_reserved_core_daemon_with_projects_and_supervised_modules(
    label: &str,
    modules: Value,
    seed: impl FnOnce(&Path, &Path),
) -> RealDaemon {
    start_real_daemon_with_options_and_modules(
        label,
        true,
        true,
        json!({}),
        &[],
        ProjectsRegistryMode::Enabled,
        true,
        seed,
        modules,
    )
    .await
}

async fn start_real_daemon_with_options_and_modules(
    label: &str,
    diagnostics_enabled: bool,
    capture_logs: bool,
    extra_module_env: Value,
    admission_facts_targets: &[&str],
    projects_registry: ProjectsRegistryMode,
    reserved_core: bool,
    seed: impl FnOnce(&Path, &Path),
    modules: Value,
) -> RealDaemon {
    start_real_daemon_with_options_modules_and_operator_script(
        label,
        diagnostics_enabled,
        capture_logs,
        extra_module_env,
        admission_facts_targets,
        projects_registry,
        reserved_core,
        seed,
        modules,
        None,
        None,
        false,
    )
    .await
}

/// With `updates_in_place` the daemon runs as on a person's computer in two more
/// ways that an update in place needs. It serves its Unix socket, without which
/// it takes no such update; the socket's path below another rig's folder is too
/// long. It also manages the modules' settings, without which core doesn't stay
/// up through the update.
async fn start_real_daemon_with_options_modules_and_operator_script(
    label: &str,
    diagnostics_enabled: bool,
    capture_logs: bool,
    extra_module_env: Value,
    admission_facts_targets: &[&str],
    projects_registry: ProjectsRegistryMode,
    reserved_core: bool,
    seed: impl FnOnce(&Path, &Path),
    modules: Value,
    operator_script: Option<&str>,
    worktree_root: Option<&Path>,
    updates_in_place: bool,
) -> RealDaemon {
    clear_supervised_module_env_for_client_tests();
    let subc_core = prefrontal_test_support::SubcDaemonBinary::build_with_test_support();
    let module_bin = crate::common::core_module_binary();
    // Same first-exec assessment stall as ck-subc below: the gate rebuilds the
    // module binary, the daemon's spawn of it eats the Gatekeeper assessment,
    // and the module misses the 10s catalog deadline. Warm it before the rig
    // starts the clock.
    prefrontal_test_support::warm_exec_fenced(&module_bin);
    let rig = unique_temp_dir(label);
    let config_dir = rig.join("config/cortexkit");
    let runtime_dir = rig.join("runtime");
    let data_home = rig.join("data");
    let attachment_spool = prefrontal_test_support::fenced_subc_env_dir(&rig, "TMPDIR")
        .join("prefrontal-tests/attachments");
    for d in [&config_dir, &runtime_dir, &data_home] {
        std::fs::create_dir_all(d).unwrap();
    }
    if let Some(root) = worktree_root {
        std::fs::create_dir_all(root).unwrap();
        super::write_prefrontal_settings(&rig, &super::isolated_worktree_settings(root));
    }
    seed(
        &data_home.join("cortexkit").join(MODULE_ID).join("store.db"),
        &prefrontal_test_support::fenced_subc_env_dir(&rig, "HOME"),
    );
    super::prepare_core_store(&data_home);
    let bus = super::test_bus::start(&rig).await;
    let mut module_env = json!({
        "ALFONSO_CORE_TEST_IDLE_SECONDS": "999",
        "PREFRONTAL_ATTACHMENT_SPOOL_DIR": attachment_spool,
    });
    if let Some(root) = worktree_root {
        // Daemons without config.gate don't read the managed settings file.
        // The environment supplies the equivalent built-in default root.
        module_env["PREFRONTAL_WORKTREE_ROOT"] = json!(root);
    }
    bus.add_module_env(&mut module_env);
    if diagnostics_enabled {
        // The production launchd configuration never sets this switch.
        module_env["PREFRONTAL_CORE_DIAGNOSTICS"] = json!("1");
    }
    // Most rigs have no registry. Identity-aware rigs choose enabled mode
    // before core starts because its HELLO capability contract cannot change.
    if projects_registry == ProjectsRegistryMode::Disabled {
        module_env["PREFRONTAL_CORE_PROJECTS_REGISTRY"] = json!("disabled");
    }
    if let Some(extra) = extra_module_env.as_object() {
        for (key, value) in extra {
            module_env[key] = value.clone();
        }
    }
    let mut subc_jsonc = json!({
        "version": 1,
        "storage": { "backend": "sqlite", "data_home": data_home },
        "modules": { MODULE_ID: { "program": module_bin, "args": [], "env": module_env } }
    });
    for (module_id, config) in modules.as_object().expect("module fixtures are an object") {
        assert_ne!(
            module_id, MODULE_ID,
            "carrier fixture must not replace core"
        );
        subc_jsonc["modules"][module_id] = config.clone();
    }
    super::head_runner::configure(&rig, &mut subc_jsonc);
    if reserved_core {
        subc_jsonc["modules"][MODULE_ID]["reserved"] = json!(true);
    }
    if !admission_facts_targets.is_empty() {
        subc_jsonc["admission_facts_carrier_module_id"] = json!(MODULE_ID);
        subc_jsonc["admission_facts_targets"] = json!(admission_facts_targets);
        subc_jsonc["modules"][MODULE_ID]["reserved"] = json!(true);
    }
    std::fs::write(
        config_dir.join("subc.jsonc"),
        serde_json::to_vec_pretty(&subc_jsonc).unwrap(),
    )
    .unwrap();
    let log_path = capture_logs.then(|| rig.join("daemon.stderr.log"));
    let stderr = match &log_path {
        Some(path) => Stdio::from(std::fs::File::create(path).expect("create daemon log sink")),
        None => Stdio::inherit(),
    };
    // The daemon derives its run dir (and every supervised child's stderr
    // capture file) from XDG_DATA_HOME, then HOME; XDG_RUNTIME_DIR is not
    // read for it. The fenced command redirects every ambient root the daemon
    // resolves into the rig, so no supervised child can write under the operator's HOME.
    let mut command = subc_core.command(&rig);
    if let Some(script) = operator_script {
        let path = rig.join("operator.script");
        std::fs::write(&path, script).unwrap();
        command
            .env("SUBC_TEST_OPERATOR_SCRIPT", path)
            .env("SUBC_TEST_OPERATOR_EVENTS", rig.join("operator.events"));
    }
    let short_data_home = updates_in_place.then(|| short_data_home(&data_home));
    if let Some(short) = &short_data_home {
        command
            .env("XDG_DATA_HOME", short.path().join(SHORT_DATA_LINK))
            // The settings store then keeps its key in the rig, not in the
            // keychain of the person who runs the tests.
            .env("SUBC_TEST_CONFIG_GATE", "1")
            .arg("--config-store-root")
            .arg(rig.join("authority"));
    }
    let child = command
        .env(
            "SUBC_TEST_OPERATOR_APP_HARNESS",
            super::OPERATOR_APP_HARNESS,
        )
        .env_remove("PREFRONTAL_CORE_PROJECTS_REGISTRY")
        .env("SUBC_PORT", "0")
        .env("PREFRONTAL_TEST_DAEMON_PID_FILE", rig.join("daemon.pid"))
        .stdout(Stdio::null())
        .stderr(stderr)
        .kill_on_drop(true)
        .spawn()
        .expect("spawn ck-subc");
    let connection_file = runtime_dir.join("subc-connection.json");
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    while !connection_file.exists() {
        assert!(tokio::time::Instant::now() < deadline, "no connection file");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Positive control for the XDG_DATA_HOME fence: the daemon opens its own log
    // under <data home>/cortexkit/run/logs at boot, so its presence inside the rig
    // proves the run dir was redirected, and its absence would mean the daemon
    // is writing under the operator's HOME again. Both the legacy `subc.log`
    // name and the dated `subc.YYYY-MM-DD.log` form count; any other file does not.
    let rig_log_dir = data_home.join("cortexkit/run/logs");
    let daemon_log_present = || {
        std::fs::read_dir(&rig_log_dir).is_ok_and(|entries| {
            entries.filter_map(Result::ok).any(|entry| {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                name == "subc.log"
                    || (name.starts_with("subc.")
                        && name.ends_with(".log")
                        && name.len() == "subc.YYYY-MM-DD.log".len())
            })
        })
    };
    while !daemon_log_present() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon log did not appear under the rig data home at {}",
            rig_log_dir.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if projects_registry == ProjectsRegistryMode::Disabled {
        register_project_identity_stub(&connection_file).await;
    }
    let (head_runner, head_runner_stop) = super::head_runner::connect(&rig, &connection_file).await;
    RealDaemon {
        child,
        rig,
        log_path,
        connection_file,
        attachment_spool,
        head_runner,
        _head_runner_stop: head_runner_stop,
        _bus: bus,
        _short_data_home: short_data_home,
    }
}

const SHORT_DATA_LINK: &str = "data";

/// A folder with a link to `data_home`. The operating system limits a Unix
/// socket's path to about 100 bytes, which a path in the test scratch root
/// exceeds. The files stay in the rig; only the path to them gets shorter.
fn short_data_home(data_home: &Path) -> tempfile::TempDir {
    use std::os::unix::fs::{symlink, DirBuilderExt};
    let short = tempfile::Builder::new()
        .prefix("pfd")
        .tempdir_in("/tmp")
        .unwrap();
    symlink(data_home, short.path().join(SHORT_DATA_LINK)).unwrap();
    // The daemon puts its socket only into a folder that nobody else can enter.
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(data_home.join("cortexkit/run"))
        .unwrap();
    short
}

#[cfg(target_os = "macos")]
mod lifetime_tests {
    use super::*;

    fn alive(pid: &str) -> bool {
        std::process::Command::new("kill")
            .args(["-0", pid])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }

    #[tokio::test]
    #[ignore = "builds real daemon and core; run serially on macOS"]
    async fn dropping_host_rig_mid_run_reaps_real_daemon() {
        let rig = Rig::start("host-rig-drop", "drop-host", HostState::default()).await;
        let pid = std::fs::read_to_string(rig.daemon.rig.join("daemon.pid")).unwrap();
        let bus_pid = std::fs::read_to_string(rig.daemon.rig.join("nats.pid")).unwrap();
        assert!(
            alive(&bus_pid),
            "positive control: test bus runs before Drop"
        );
        assert!(
            alive(&pid),
            "positive control: real daemon runs before Drop"
        );
        drop(rig);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while (alive(&pid) || alive(&bus_pid)) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!alive(&pid), "host rig Drop leaked real daemon pid {pid}");
        assert!(
            !alive(&bus_pid),
            "host rig Drop leaked test bus pid {bus_pid}"
        );
    }
}

fn host_manifest(module_id: &str) -> ModuleManifest {
    let op = |name: &str| ManagementOperation {
        name: name.to_string(),
        kind: ManagementOperationKind::Mutate,
        description: None,
    };
    ModuleManifest::builder(module_id.to_string(), "0.0.0".to_string())
        .trust_tier(Some(TrustTier::FirstParty))
        .bindings(Some(Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: false,
            },
            vault_grants: Vec::new(),
            identity: IdentityBinding {
                requires: Vec::new(),
                optional: Vec::new(),
            },
        }))
        .protocol_ver(PROTOCOL_VERSION)
        .provides(vec![ProviderRole::ManagementSurface {
            concurrency: Concurrency::ModuleManaged,
            operations: vec![
                op("host.execute_effect"),
                op("host.ping"),
                op("host.session_transcript"),
                op("host.session_transcript_page"),
                op("host.session_todos"),
                op("host.session_status"),
                op("host.session_exists"),
                op("host.session_list"),
                op("host.permission_catalog"),
            ],
            config_schema: json!({ "type": "object" }),
            observability: Vec::new(),
            identity_scope: Vec::new(),
        }])
        .build()
}

fn aft_manifest(module_id: &str) -> ModuleManifest {
    aft_manifest_with_tools(module_id, &["read", "aft_search"])
}

fn aft_manifest_with_tools(module_id: &str, tool_names: &[&str]) -> ModuleManifest {
    let tools = tool_names
        .iter()
        .map(|name| Tool {
            name: (*name).to_string(),
            description: Some(match *name {
                "read" => "Read a file range".to_string(),
                "aft_search" => "Search the repository".to_string(),
                other => format!("Scripted {other} tool"),
            }),
            execution_mode: ExecutionMode::Pure,
            schema: json!({ "type": "object" }),
        })
        .collect();
    tool_provider_manifest(module_id, tools)
}

/// A first-party tool provider's manifest advertising exactly `tools`.
fn tool_provider_manifest(module_id: &str, tools: Vec<Tool>) -> ModuleManifest {
    ModuleManifest::builder(module_id.to_string(), "0.0.0".to_string())
        .trust_tier(Some(TrustTier::FirstParty))
        .bindings(Some(Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: false,
            },
            vault_grants: Vec::new(),
            identity: IdentityBinding {
                requires: Vec::new(),
                optional: Vec::new(),
            },
        }))
        .protocol_ver(PROTOCOL_VERSION)
        .provides(vec![ProviderRole::ToolProvider {
            tools,
            identity_scope: vec![IdentityScope::Session, IdentityScope::Project],
            concurrency: Concurrency::ModuleManaged,
            emits_push: false,
            sub_supervises: true,
        }])
        .build()
}

pub const ROUTING_PROVIDER_MODULE_ID: &str = "striatum";

fn routing_manifest() -> ModuleManifest {
    let op = |name: &str| ManagementOperation {
        name: name.to_string(),
        kind: ManagementOperationKind::Mutate,
        description: None,
    };
    ModuleManifest::builder(ROUTING_PROVIDER_MODULE_ID.to_string(), "0.0.0".to_string())
        .trust_tier(Some(TrustTier::FirstParty))
        .capabilities(Some(CapabilityDeclarations {
            provides: vec!["routing/v1".into()],
            requires: vec![],
            must_never_reach: vec![],
        }))
        .bindings(Some(Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: false,
            },
            vault_grants: Vec::new(),
            identity: IdentityBinding {
                requires: Vec::new(),
                optional: Vec::new(),
            },
        }))
        .protocol_ver(PROTOCOL_VERSION)
        .provides(vec![ProviderRole::ManagementSurface {
            concurrency: Concurrency::ModuleManaged,
            operations: vec![
                op("role.describe"),
                op("route.select"),
                op("route.select_panel"),
            ],
            config_schema: json!({ "type": "object" }),
            observability: Vec::new(),
            identity_scope: Vec::new(),
        }])
        .build()
}

pub(crate) fn llm_runner_manifest() -> ModuleManifest {
    llm_runner_manifest_for("broca")
}

pub fn llm_runner_manifest_for(module: &str) -> ModuleManifest {
    let op = |name: &str| ManagementOperation {
        name: name.to_string(),
        kind: ManagementOperationKind::Mutate,
        description: None,
    };
    let mut operations = vec![
        op("role.describe"),
        op("session.send"),
        op("session.send_status"),
        op("session.retract"),
        op("session.read"),
        op("session.subscribe"),
        op("run.status"),
        op("run.result"),
        op("run.cancel"),
    ];
    if module == "thalamus-harness" {
        operations.push(op("session.adopt"));
    }
    // Production Broca declares a routing/v1 runner slot in its registration, which
    // the daemon relays to routing; routing enrolls a daemon-started runner from it.
    // The slot is copied from Broca's recorded HELLO.
    let mut role_declarations = std::collections::BTreeMap::new();
    if module == "broca" {
        let slot: Value = serde_json::from_slice(include_bytes!(
            "../../../../../test-vectors/broca-one-harness-1203/hello-routing-slot.json"
        ))
        .unwrap();
        let mut runner = serde_json::Map::new();
        runner.insert("runner".to_owned(), slot["runner"].clone());
        role_declarations.insert(
            cortexkit_role_routing::ROLE_DECLARATIONS_KEY.to_owned(),
            runner,
        );
    }
    ModuleManifest::builder(module.to_string(), "0.0.0".to_string())
        .role_declarations(role_declarations)
        .trust_tier(Some(TrustTier::FirstParty))
        .capabilities(Some(CapabilityDeclarations {
            provides: vec!["scope-workdir/v1".into(), "bind-no-project/v1".into()],
            requires: vec![],
            must_never_reach: vec![],
        }))
        .bindings(Some(Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: false,
            },
            vault_grants: Vec::new(),
            identity: IdentityBinding {
                requires: Vec::new(),
                optional: Vec::new(),
            },
        }))
        .protocol_ver(PROTOCOL_VERSION)
        .provides(vec![ProviderRole::ManagementSurface {
            concurrency: Concurrency::ModuleManaged,
            operations,
            config_schema: json!({ "type": "object" }),
            observability: Vec::new(),
            identity_scope: Vec::new(),
        }])
        .build()
}

/// The capability prefrontal-core declares `need: required` (entorhinal provides it).
pub const PROJECT_IDENTITY_CAPABILITY: &str = "project-identity/v1";

/// Register a module that claims `project-identity/v1` and does nothing else.
///
/// prefrontal-core requires that capability, and a daemon that enforces
/// required capabilities refuses every `route.open` to the module with
/// `module_warming` until some registered module claims it. These rigs run no
/// entorhinal and keep the projects registry disabled in the module, so
/// nothing ever calls the claimant; it only has to be registered. The daemon
/// counts a capability as provided once its claimant has registered, which
/// the HELLO_ACK awaited here confirms.
///
/// The spawned task owns the connection and ends when the daemon closes it,
/// so a rig that restarts its daemon calls this again for the new one.
pub async fn register_project_identity_stub(connection_file: &Path) {
    let conn = connection_file::read(connection_file).unwrap();
    let endpoint = conn.endpoints.first().unwrap().clone();
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut stream, &conn, Duration::from_secs(2))
        .await
        .unwrap();
    let manifest =
        ModuleManifest::builder("project-identity-stub".to_string(), "0.0.0".to_string())
            .trust_tier(Some(TrustTier::FirstParty))
            .protocol_ver(PROTOCOL_VERSION)
            .capabilities(Some(CapabilityDeclarations {
                provides: vec![PROJECT_IDENTITY_CAPABILITY.to_string()],
                requires: Vec::new(),
                must_never_reach: Vec::new(),
            }))
            .build();
    let hello = serde_json::to_vec(&ModuleHelloBody {
        module_capabilities: None,
        resume_token: None,
        manifest,
        protocol_ver: PROTOCOL_VERSION,
        control_ops: None,
        launch_nonce: None,
    })
    .unwrap();
    write_frame(
        &mut stream,
        &Frame::build(
            FrameType::Hello,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            hello,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let ack = read_frame(&mut stream).await.unwrap().expect("hello ack");
    assert_eq!(
        ack.header.ty,
        FrameType::HelloAck,
        "project-identity stub HELLO rejected: {}",
        String::from_utf8_lossy(&ack.body)
    );
    tokio::spawn(async move { while let Ok(Some(_)) = read_frame(&mut stream).await {} });
}

/// The project id [`spawn_single_root_entorhinal`] serves for its registered root.
pub const E2E_SINGLE_ROOT_PROJECT_ID: &str = "pj-e2e-single-root";

/// Every request the stand-in Entorhinal received, in arrival order, as the
/// decoded `{method, params}` envelope.
pub type EntorhinalRequests = Arc<Mutex<Vec<Value>>>;

/// Stand in for Entorhinal with exactly one registered single-root project at `root`.
///
/// A worktree-eligible launch (a mason) asks Entorhinal to resolve its root before any
/// task row or worktree exists, and is refused with `project_identity_unavailable` when
/// no registry answers. Identity-aware rigs enable the registry at construction
/// and register this stand-in before opening the first core route. This one answers
/// `resolve` with replies cut from the vendored producer goldens in
/// `tests/fixtures/entorhinal-goldens`: the root itself as a registered root (`via:
/// "root"`), a directory under it as `walk`, and any other directory with an implicit
/// id, which is what the real producer answers for a directory no project registered.
/// A task worktree gets the implicit answer too, as it does from the real producer
/// here: Entorhinal answers `containment` only for a worktree inside a container the
/// module attached with `attach_derived_parent`, and the module attaches containers
/// only for launches into gated (multi-root) projects, never for a single-root one.
/// A resolve of the root that carries an `executionBinding` (a launched task
/// revalidating the binding it recorded) answers `bindingStatus: "active"` when the
/// binding names this root's current record and `"retired"` otherwise.
/// The root's record is bound and approved so launches exercise normal project
/// admission. Its incarnation token is written into the git directory, as
/// Entorhinal's bind does, so launches record the same execution binding as production.
///
/// `enumerate` advertises the same registered project and root, using the producer's
/// census golden. Scoped routing reads that census to find the folder from which it
/// can open the project's routing call; a successful `resolve` alone is not enough.
///
/// A request this stand-in does not model (any other method, or an `executionBinding`
/// on a resolve of any directory but the root) gets an error reply, so a test that
/// strays outside the single-root launch path fails instead of passing on an invented
/// answer.
///
/// `root` must already be a git checkout. Core must start with the registry enabled;
/// registry configuration cannot be hot-swapped after its HELLO capability declaration.
pub async fn spawn_single_root_entorhinal(
    connection_file: &Path,
    root: &Path,
) -> (oneshot::Sender<()>, EntorhinalRequests) {
    spawn_single_root_entorhinal_with_packages(connection_file, root, None).await
}

/// [`spawn_single_root_entorhinal`] on a computer with catalog packages
/// installed: `install_generation` is the whole reply to
/// `catalog.install_generation`. `None` answers that nothing is installed.
pub async fn spawn_single_root_entorhinal_with_packages(
    connection_file: &Path,
    root: &Path,
    install_generation: Option<Value>,
) -> (oneshot::Sender<()>, EntorhinalRequests) {
    spawn_single_root_entorhinal_fixture(connection_file, root, install_generation, None).await
}

/// Also report a current residence for each named agent, so room replies can
/// wake those agents on this computer.
pub async fn spawn_single_root_entorhinal_with_residence(
    connection_file: &Path,
    root: &Path,
    box_id: String,
    agents: Vec<String>,
) -> (oneshot::Sender<()>, EntorhinalRequests) {
    spawn_single_root_entorhinal_fixture(connection_file, root, None, Some((box_id, agents))).await
}

async fn spawn_single_root_entorhinal_fixture(
    connection_file: &Path,
    root: &Path,
    install_generation: Option<Value>,
    residence: Option<(String, Vec<String>)>,
) -> (oneshot::Sender<()>, EntorhinalRequests) {
    let root = std::fs::canonicalize(root).expect("the registered root exists");
    let git_dir = root.join(".git");
    assert!(
        git_dir.is_dir(),
        "the registered root {} must be a git checkout",
        root.display()
    );
    let root = root.to_string_lossy().into_owned();
    let record = single_root_record(&root);
    std::fs::write(
        git_dir.join("cortexkit-root-incarnation"),
        format!("{}\n", record["incarnation"]["value"].as_str().unwrap()),
    )
    .unwrap();

    let conn = connection_file::read(connection_file).unwrap();
    let endpoint = conn.endpoints.first().unwrap().clone();
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut stream, &conn, Duration::from_secs(2))
        .await
        .unwrap();
    let hello = serde_json::to_vec(&ModuleHelloBody {
        module_capabilities: None,
        resume_token: None,
        manifest: entorhinal_manifest(residence.is_some()),
        protocol_ver: PROTOCOL_VERSION,
        control_ops: None,
        launch_nonce: None,
    })
    .unwrap();
    write_frame(
        &mut stream,
        &Frame::build(
            FrameType::Hello,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            hello,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let ack = read_frame(&mut stream).await.unwrap().expect("hello ack");
    assert_eq!(
        ack.header.ty,
        FrameType::HelloAck,
        "stand-in entorhinal HELLO rejected: {}",
        String::from_utf8_lossy(&ack.body)
    );

    let requests: EntorhinalRequests = Arc::new(Mutex::new(Vec::new()));
    let served = Arc::clone(&requests);
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => return,
                frame = read_frame(&mut stream) => {
                    let Some(frame) = frame.ok().flatten() else { return };
                    let install = install_generation.as_ref();
                    let Some(reply) =
                        entorhinal_reply(&frame, &root, &record, install, residence.as_ref(), &served)
                    else {
                        continue;
                    };
                    if write_frame(&mut stream, &reply).await.is_err() {
                        return;
                    }
                }
            }
        }
    });
    (stop_tx, requests)
}

fn entorhinal_manifest(serve_residence: bool) -> ModuleManifest {
    let op = |name: &str| ManagementOperation {
        name: name.to_string(),
        kind: ManagementOperationKind::Query,
        description: None,
    };
    let mut operations = vec![
        op("resolve"),
        op("enumerate"),
        op(prefrontal_base::catalog_install::INSTALL_GENERATION_OP),
    ];
    if serve_residence {
        operations.push(op("agent.where_many"));
    }
    ModuleManifest::builder("entorhinal".to_string(), "0.0.0".to_string())
        .trust_tier(Some(TrustTier::FirstParty))
        .capabilities(Some(CapabilityDeclarations {
            provides: vec![PROJECT_IDENTITY_CAPABILITY.to_string()],
            requires: Vec::new(),
            must_never_reach: Vec::new(),
        }))
        .bindings(Some(Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: false,
            },
            vault_grants: Vec::new(),
            identity: IdentityBinding {
                requires: Vec::new(),
                optional: Vec::new(),
            },
        }))
        .protocol_ver(PROTOCOL_VERSION)
        .provides(vec![ProviderRole::ManagementSurface {
            concurrency: Concurrency::ModuleManaged,
            operations,
            config_schema: json!({ "type": "object" }),
            observability: Vec::new(),
            identity_scope: Vec::new(),
        }])
        .build()
}

/// The producer golden for a registered root, parsed.
fn resolve_root_golden() -> Value {
    serde_json::from_str(include_str!(
        "../../fixtures/entorhinal-goldens/resolve-root.json"
    ))
    .unwrap()
}

/// Serve the empty install-generation golden after checking its request params.
pub fn empty_install_generation(request: &Value) -> Value {
    let sample: Value = serde_json::from_str(include_str!(
        "../../fixtures/entorhinal-goldens/install-generation-empty.json"
    ))
    .unwrap();
    assert_eq!(request["params"], sample["request"]["params"]);
    sample["response"].clone()
}

/// Move the producer's bound root record to the fixture checkout and seed approval.
fn single_root_record(root: &str) -> Value {
    let mut record = resolve_root_golden()["result"]["rootRecords"][0].clone();
    record["approval"] = json!({"state":"approved", "journalSeq":1});
    record["root"] = json!(root);
    record
}

fn single_root_enumerate_reply(root: &str, record: &Value) -> Value {
    let mut reply: Value = serde_json::from_str(include_str!(
        "../../fixtures/entorhinal-goldens/enumerate.json"
    ))
    .unwrap();
    let mut project = reply["result"]["projects"][0].clone();
    project["projectId"] = json!(E2E_SINGLE_ROOT_PROJECT_ID);
    project["name"] = json!("e2e-single-root");
    project["roots"] = json!([root]);
    project["rootRecords"] = json!([record]);
    reply["result"]["projects"] = json!([project]);
    reply
}

/// The `resolve` reply body for `query`, shaped like the producer goldens, or `None`
/// for a request the stand-in does not model.
fn single_root_resolve_reply(
    root: &str,
    record: &Value,
    query: &str,
    execution_binding: Option<&Value>,
) -> Option<Value> {
    if let Some(binding) = execution_binding {
        if query != root {
            return None;
        }
        // Resolve checks the captured root, token and epoch, not core's local project id.
        let current = binding["root"] == json!(root)
            && binding["incarnation"] == record["incarnation"]["value"]
            && binding["registrationEpoch"] == record["registrationEpoch"];
        let mut reply = single_root_resolve_reply(root, record, query, None)?;
        reply["result"]["bindingStatus"] = json!(if current { "active" } else { "retired" });
        return Some(reply);
    }
    if query == root || Path::new(query).starts_with(root) {
        let mut result = resolve_root_golden()["result"].clone();
        result["canonicalRoot"] = json!(query);
        result["matchedRoot"] = json!(root);
        result["projectId"] = json!(E2E_SINGLE_ROOT_PROJECT_ID);
        result["projectName"] = json!("e2e-single-root");
        result["rootRecords"] = json!([record]);
        result["via"] = json!(if query == root { "root" } else { "walk" });
        result["gone"] = json!(!Path::new(query).exists());
        return Some(json!({ "result": result }));
    }
    let mut implicit: Value = serde_json::from_str(include_str!(
        "../../fixtures/entorhinal-goldens/resolve-implicit.json"
    ))
    .unwrap();
    let id = {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        query.hash(&mut hasher);
        format!("pj-implicit-e2e-{:016x}", hasher.finish())
    };
    implicit["result"]["canonicalRoot"] = json!(query);
    implicit["result"]["projectId"] = json!(id);
    implicit["result"]["gone"] = json!(!Path::new(query).exists());
    Some(implicit)
}

#[cfg(test)]
mod entorhinal_contract_tests {
    use super::*;

    #[test]
    fn single_root_resolve_accepts_the_shared_execution_binding_wire_shape() {
        let root = "/fixture/single-root";
        let record = single_root_record(root);
        let binding = cortexkit_project_identity::ExecutionBinding::new(
            root.to_owned(),
            record["incarnation"]["value"].as_str().unwrap().to_owned(),
            record["registrationEpoch"].as_str().unwrap().to_owned(),
        );
        let binding = serde_json::to_value(binding).unwrap();
        assert!(binding.get("projectId").is_none());
        let reply = single_root_resolve_reply(root, &record, root, Some(&binding)).unwrap();
        assert_eq!(reply["result"]["bindingStatus"], "active");

        for field in ["root", "incarnation", "registrationEpoch"] {
            let mut stale = binding.clone();
            stale[field] = json!("stale");
            let reply = single_root_resolve_reply(root, &record, root, Some(&stale)).unwrap();
            assert_eq!(reply["result"]["bindingStatus"], "retired", "{field}");
        }
    }

    #[test]
    fn single_root_enumeration_advertises_and_returns_the_registered_root() {
        assert!(entorhinal_manifest(false)
            .provides
            .iter()
            .any(|role| matches!(
                role,
                ProviderRole::ManagementSurface { operations, .. }
                    if operations.iter().any(|operation| operation.name == "enumerate")
            )));
        let root = "/fixture/registered-single-root";
        let record = single_root_record(root);
        let request = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            1,
            0,
            1,
            serde_json::to_vec(&json!({"method": "enumerate", "params": {}})).unwrap(),
        )
        .unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let response = entorhinal_reply(&request, root, &record, None, None, &requests).unwrap();
        assert_eq!(response.header.ty, FrameType::Response);
        let census: cortexkit_project_identity::Outcome<
            cortexkit_project_identity::EnumerateReply,
        > = serde_json::from_slice(&response.body).unwrap();
        let cortexkit_project_identity::Outcome::Success(census) = census else {
            panic!("expected a successful registry census");
        };
        assert!(census.result.workspaces.is_empty());
        assert_eq!(census.result.projects.len(), 1);
        let project = &census.result.projects[0];
        assert_eq!(project.project_id, "pj-e2e-single-root");
        assert_eq!(project.name, "e2e-single-root");
        assert_eq!(project.roots, [root]);
        let roots = project.root_records.as_ref().unwrap();
        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0].root, root);
        assert_eq!(serde_json::to_value(&roots[0]).unwrap(), record);
        assert_eq!(requests.lock().unwrap()[0]["method"], "enumerate");
    }

    #[test]
    fn empty_install_generation_is_a_success_without_generation_or_error() {
        let method = prefrontal_base::catalog_install::INSTALL_GENERATION_OP;
        assert!(entorhinal_manifest(false)
            .provides
            .iter()
            .any(|role| matches!(
                role, ProviderRole::ManagementSurface { operations, .. }
                    if operations.iter().any(|operation| operation.name == method)
            )));
        let request = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            1,
            0,
            1,
            serde_json::to_vec(&json!({"method":method,"params":{}})).unwrap(),
        )
        .unwrap();
        let root = "/fixture/empty-install";
        let requests = Arc::new(Mutex::new(Vec::new()));
        let record = single_root_record(root);
        let reply = entorhinal_reply(&request, root, &record, None, None, &requests).unwrap();
        assert_eq!(reply.header.ty, FrameType::Response);
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(
            body,
            json!({"result":{"active":null,"locked":[],"ready":[]}})
        );
    }
}

/// The frame answering `frame`, or `None` when it needs no answer.
fn entorhinal_reply(
    frame: &Frame,
    root: &str,
    record: &Value,
    install_generation: Option<&Value>,
    residence: Option<&(String, Vec<String>)>,
    requests: &EntorhinalRequests,
) -> Option<Frame> {
    let respond = |ty: FrameType, channel: u16, body: Vec<u8>| {
        Frame::build_with_version(
            frame.header.ver,
            ty,
            Flags::new(false, Priority::Interactive, false),
            channel,
            frame.header.epoch,
            frame.header.corr,
            body,
        )
        .unwrap()
    };
    match frame.header.ty {
        FrameType::Ping if frame.header.channel == 0 => Some(
            Frame::build_with_version(
                frame.header.ver,
                FrameType::Pong,
                frame.header.flags,
                0,
                frame.header.epoch,
                frame.header.corr,
                Vec::new(),
            )
            .unwrap(),
        ),
        FrameType::Request if frame.header.channel == 0 => {
            serde_json::from_slice::<ModuleControlRequest>(&frame.body).ok()?;
            let body = serde_json::to_vec(&ModuleControlResponse::RouteBindAck {}).unwrap();
            Some(respond(FrameType::Response, 0, body))
        }
        FrameType::Request => {
            let env: Value = serde_json::from_slice(&frame.body).unwrap_or_default();
            requests.lock().unwrap().push(env.clone());
            let method = env["method"].as_str().unwrap_or_default();
            let params = &env["params"];
            let body = match (method, params["canonicalRoot"].as_str()) {
                ("resolve", Some(query)) => {
                    single_root_resolve_reply(root, record, query, params.get("executionBinding"))
                }
                ("enumerate", _) => Some(single_root_enumerate_reply(root, record)),
                (prefrontal_base::catalog_install::INSTALL_GENERATION_OP, _) => Some(
                    install_generation
                        .cloned()
                        .unwrap_or_else(|| empty_install_generation(&env)),
                ),
                ("agent.where_many", _) => residence.and_then(|(box_id, agents)| {
                    let ids = params["agentIds"].as_array()?;
                    let agents: Vec<_> = agents
                        .iter()
                        .filter(|agent| ids.iter().any(|id| id == *agent))
                        .map(|agent| {
                            json!({
                                "agent_id": agent, "status": "held_here", "holder": box_id,
                                "holder_box": box_id, "epoch": 1, "known": true, "stale": false,
                                "read_at_ms": chrono::Utc::now().timestamp_millis(),
                            })
                        })
                        .collect();
                    Some(json!({"result":{"agents":agents}}))
                }),
                _ => None,
            };
            let body = match body {
                Some(body) => body,
                None => {
                    let error = json!({
                        "code": "unsupported_by_e2e_stand_in",
                        "message": format!("the single-root stand-in does not model {env}"),
                    });
                    return Some(respond(
                        FrameType::Error,
                        frame.header.channel,
                        serde_json::to_vec(&error).unwrap(),
                    ));
                }
            };
            Some(respond(
                FrameType::Response,
                frame.header.channel,
                serde_json::to_vec(&body).unwrap(),
            ))
        }
        _ => None,
    }
}
/// Spawn the host provider (HELLO + serve loop) under `host_module_id` (always
/// `prefrontal-host:<providerId>`). Returns a stop sender (drop or send to stop the serve loop).
pub async fn spawn_host_provider(
    connection_file: &Path,
    module_id: String,
    host: SharedHost,
) -> oneshot::Sender<()> {
    let conn = connection_file::read(connection_file).unwrap();
    let endpoint = conn.endpoints.first().unwrap().clone();
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut stream, &conn, Duration::from_secs(2))
        .await
        .unwrap();

    let hello = serde_json::to_vec(&ModuleHelloBody {
        module_capabilities: None,
        resume_token: None,
        manifest: host_manifest(&module_id),
        protocol_ver: PROTOCOL_VERSION,
        control_ops: None,
        launch_nonce: None,
    })
    .unwrap();
    write_frame(
        &mut stream,
        &Frame::build(
            FrameType::Hello,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            hello,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let ack = read_frame(&mut stream).await.unwrap().expect("hello ack");
    assert_eq!(
        ack.header.ty,
        FrameType::HelloAck,
        "host HELLO rejected: {}",
        String::from_utf8_lossy(&ack.body)
    );

    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => return,
                frame = read_frame(&mut stream) => {
                    let Some(frame) = frame.ok().flatten() else { return };
                    serve_frame(&mut stream, frame, &host).await;
                }
            }
        }
    });
    stop_tx
}

/// A scripted tool provider registered as `module_id`, advertising exactly
/// `tools` (descriptors and schemas as given) and answering every call the
/// way the AFT stub does: a successful tool result naming the tool.
pub async fn spawn_tool_provider_stub(
    connection_file: &Path,
    module_id: &str,
    tools: Vec<Tool>,
) -> oneshot::Sender<()> {
    spawn_aft_tool_provider_with_manifest(connection_file, tool_provider_manifest(module_id, tools))
        .await
}

/// A scripted provider whose tool calls return `reply` verbatim, for providers
/// whose wire replies are not the generic stub's tool-result envelope.
pub async fn spawn_tool_provider_stub_with_reply(
    connection_file: &Path,
    module_id: &str,
    tools: Vec<Tool>,
    reply: Value,
) -> oneshot::Sender<()> {
    spawn_recording_tool_provider(
        connection_file,
        tool_provider_manifest(module_id, tools),
        None,
        None,
        None,
        Some(reply),
    )
    .await
}

pub async fn spawn_aft_tool_provider(
    connection_file: &Path,
    module_id: &str,
) -> oneshot::Sender<()> {
    spawn_aft_tool_provider_with_manifest(connection_file, aft_manifest(module_id)).await
}

/// A scripted AFT tool provider advertising exactly `tool_names` (the default provider
/// advertises only `read` and `aft_search`).
pub async fn spawn_aft_tool_provider_with_tools(
    connection_file: &Path,
    module_id: &str,
    tool_names: &[&str],
) -> oneshot::Sender<()> {
    spawn_aft_tool_provider_with_manifest(
        connection_file,
        aft_manifest_with_tools(module_id, tool_names),
    )
    .await
}

/// A fake `tool-provider/v1` repository provider: claims the role in `capabilities.provides`,
/// answers `role.describe`, and answers `tool.catalog` with `tools` (name and capability tags).
/// Every `tool.catalog` request is recorded in the returned log, so a test can count
/// preflights and see their arguments.
pub async fn spawn_tool_role_provider(
    connection_file: &Path,
    module_id: &str,
    tools: &[(&str, &[&str])],
) -> (oneshot::Sender<()>, Arc<Mutex<Vec<Value>>>) {
    let (stop, log, _routed) =
        spawn_tool_role_provider_with_routes(connection_file, module_id, tools).await;
    (stop, log)
}

/// One `tool.catalog` request as the fake role provider received it: its arguments,
/// and the scope stamp the daemon put on the route it arrived on (`None` for a
/// route opened without a scope).
#[derive(Clone, Debug)]
pub struct RoutedCatalogRequest {
    pub arguments: Value,
    pub scope: Option<Value>,
}

/// [`spawn_tool_role_provider`], also returning each `tool.catalog` request with the
/// scope of its route, so a test can tell a launch preflight from a read made under
/// a worker's own scope even when both send the same arguments.
pub async fn spawn_tool_role_provider_with_routes(
    connection_file: &Path,
    module_id: &str,
    tools: &[(&str, &[&str])],
) -> (
    oneshot::Sender<()>,
    Arc<Mutex<Vec<Value>>>,
    Arc<Mutex<Vec<RoutedCatalogRequest>>>,
) {
    let names: Vec<&str> = tools.iter().map(|(name, _)| *name).collect();
    let mut manifest = aft_manifest_with_tools(module_id, &names);
    manifest.capabilities = Some(CapabilityDeclarations {
        provides: vec!["tool-provider/v1".to_string()],
        requires: Vec::new(),
        must_never_reach: Vec::new(),
    });
    let catalog: Vec<(String, Vec<String>)> = tools
        .iter()
        .map(|(name, tags)| {
            (
                (*name).to_string(),
                tags.iter().map(|tag| (*tag).to_string()).collect(),
            )
        })
        .collect();
    let log = Arc::new(Mutex::new(Vec::new()));
    let routed = Arc::new(Mutex::new(Vec::new()));
    let stop = spawn_aft_tool_provider_with_role(
        connection_file,
        manifest,
        Some((
            Arc::new(Mutex::new(catalog)),
            Arc::clone(&log),
            Arc::clone(&routed),
        )),
    )
    .await;
    (stop, log, routed)
}

/// The catalog a fake role provider answers, the log of `tool.catalog` arguments, and
/// the same requests with the scope of the route each arrived on.
type FakeToolRole = (
    Arc<Mutex<Vec<(String, Vec<String>)>>>,
    Arc<Mutex<Vec<Value>>>,
    Arc<Mutex<Vec<RoutedCatalogRequest>>>,
);

pub fn tool_role_catalog_reply(catalog: &[(String, Vec<String>)], arguments: &Value) -> Value {
    use cortexkit_role_tool_provider::catalog::{self, CatalogAnswer, CatalogRequest, CatalogTool};
    use prefrontal_core_module::forwarding_provider::system_text::{
        answer_body, composed_tool_names, ResolvedText,
    };
    let request: CatalogRequest = serde_json::from_value(arguments.clone()).unwrap();
    let tools: Vec<CatalogTool> = catalog
        .iter()
        .filter(|(name, tags)| {
            request.preset.as_deref() != Some("reader")
                || (tags
                    .iter()
                    .all(|tag| !matches!(tag.as_str(), "code.edit/v1" | "shell.exec/v1"))
                    && matches!(
                        name.as_str(),
                        "read"
                            | "search"
                            | "aft_search"
                            | "grep"
                            | "glob"
                            | "outline"
                            | "zoom"
                            | "callgraph"
                            | "inspect"
                            | "conflicts"
                            | "ast_search"
                    ))
        })
        .map(|(name, tags)| {
            let schema = json!({"type":"object"});
            CatalogTool::new(
                name.as_str(),
                catalog::schema_digest(&schema).unwrap(),
                1,
                schema,
            )
            .with_capabilities(tags.clone())
        })
        .collect();
    let composition_digest = request.composition.as_ref().map(|composition| {
        catalog::composition_digest(&Value::Object(composition.clone())).unwrap()
    });
    let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
    let text = request.system_text.as_ref().map(|item| {
        answer_body(
            item,
            ResolvedText {
                text: format!(
                    "Repository tool fixture. Session tools: {}.",
                    composed_tool_names(request.composition.as_ref()).join(", ")
                ),
                source: json!({"fixture":"repository"}),
            },
            composition_digest.clone(),
            &names,
        )
    });
    let mut content = json!({"preset":request.preset, "tools":tools});
    // Like production AFT, the default catalog lists the presets the provider
    // serves: `head` and `worker` for those sessions, and `reader`, the only
    // preset core composes repository-reading sessions from.
    let presets: &[&str] = if request.preset.is_none() {
        &["head", "reader", "worker"]
    } else {
        &[]
    };
    if !presets.is_empty() {
        content["presets"] = json!(presets);
    }
    if let Some(digest) = &composition_digest {
        content["composition_digest"] = json!(digest);
    }
    if let Some(text) = &text {
        content["system_text"] = json!(text);
    }
    let digest = prefrontal_core::rfc8785::canonical_digest(&content).unwrap();
    if request.digest_only == Some(true) {
        return json!({"generation":"g1", "catalog_digest":digest});
    }
    let mut answer = CatalogAnswer::new("g1", digest)
        .with_tools(tools)
        .with_presets(presets.iter().copied());
    if let Some(digest) = composition_digest {
        answer = answer.with_composition_digest(digest);
    }
    if let Some(text) = text {
        answer = answer.with_system_text(text);
    }
    serde_json::to_value(answer).unwrap()
}

async fn spawn_aft_tool_provider_with_manifest(
    connection_file: &Path,
    manifest: ModuleManifest,
) -> oneshot::Sender<()> {
    spawn_aft_tool_provider_with_role(connection_file, manifest, None).await
}

async fn spawn_aft_tool_provider_with_role(
    connection_file: &Path,
    manifest: ModuleManifest,
    role: Option<FakeToolRole>,
) -> oneshot::Sender<()> {
    spawn_recording_tool_provider(connection_file, manifest, role, None, None, None).await
}

/// A tool provider that supports run scopes and records each call's scope binding.
pub async fn spawn_run_tool_role_provider(
    connection_file: &Path,
    module_id: &str,
    tools: &[(&str, &[&str])],
    nonce: Option<&str>,
) -> (oneshot::Sender<()>, Arc<Mutex<Vec<Value>>>) {
    let manifest = run_tool_role_manifest(module_id, tools);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let catalog = tools
        .iter()
        .map(|(name, tags)| {
            (
                (*name).into(),
                tags.iter().map(|tag| (*tag).into()).collect(),
            )
        })
        .collect();
    let stop = spawn_recording_tool_provider(
        connection_file,
        manifest,
        Some((
            Arc::new(Mutex::new(catalog)),
            Arc::new(Mutex::new(vec![])),
            Arc::new(Mutex::new(Vec::<RoutedCatalogRequest>::new())),
        )),
        nonce.map(str::to_owned),
        Some(calls.clone()),
        None,
    )
    .await;
    (stop, calls)
}

pub fn run_tool_role_manifest(module_id: &str, tools: &[(&str, &[&str])]) -> ModuleManifest {
    let mut manifest = aft_manifest_with_tools(
        module_id,
        &tools.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
    );
    manifest.capabilities = Some(CapabilityDeclarations {
        provides: vec![
            "tool-provider/v1".into(),
            "agent-run-scopes/v1".into(),
            prefrontal_core_module::scope_owner::WORKER_RUNS_CAPABILITY.into(),
        ],
        requires: vec![],
        must_never_reach: vec![],
    });
    manifest
}

async fn spawn_recording_tool_provider(
    connection_file: &Path,
    manifest: ModuleManifest,
    role: Option<FakeToolRole>,
    nonce: Option<String>,
    calls: Option<Arc<Mutex<Vec<Value>>>>,
    raw_reply: Option<Value>,
) -> oneshot::Sender<()> {
    let conn = connection_file::read(connection_file).unwrap();
    let endpoint = conn.endpoints.first().unwrap().clone();
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut stream, &conn, Duration::from_secs(2))
        .await
        .unwrap();

    let hello = serde_json::to_vec(&ModuleHelloBody {
        module_capabilities: None,
        resume_token: None,
        manifest,
        protocol_ver: PROTOCOL_VERSION,
        control_ops: None,
        launch_nonce: nonce,
    })
    .unwrap();
    write_frame(
        &mut stream,
        &Frame::build(
            FrameType::Hello,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            hello,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let ack = read_frame(&mut stream).await.unwrap().expect("hello ack");
    assert_eq!(
        ack.header.ty,
        FrameType::HelloAck,
        "AFT HELLO rejected: {}",
        String::from_utf8_lossy(&ack.body)
    );

    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let mut binds = HashMap::new();
        // The scope stamp of each bound route, keyed by its channel.
        let mut route_scopes: HashMap<u16, Option<Value>> = HashMap::new();
        loop {
            tokio::select! {
                _ = &mut stop_rx => return,
                frame = read_frame(&mut stream) => {
                    let Some(frame) = frame.ok().flatten() else { return };
                    match frame.header.ty {
                        FrameType::Request if frame.header.channel == 0 => {
                            if let Ok(control) = serde_json::from_slice::<ModuleControlRequest>(&frame.body) {
                                if let ModuleControlRequest::RouteBind { route_channel, epoch, scope, .. } = control {
                                    binds.insert((route_channel, epoch), serde_json::from_slice::<Value>(&frame.body).unwrap());
                                    route_scopes.insert(
                                        route_channel,
                                        scope.map(|scope| serde_json::to_value(scope).unwrap()),
                                    );
                                }
                                let body = serde_json::to_vec(&ModuleControlResponse::RouteBindAck {}).unwrap();
                                let resp = Frame::build_with_version(
                                    frame.header.ver,
                                    FrameType::Response,
                                    Flags::new(false, Priority::Passive, false),
                                    0,
                                    frame.header.epoch,
                                    frame.header.corr,
                                    body,
                                )
                                .unwrap();
                                write_frame(&mut stream, &resp).await.unwrap();
                            }
                        }
                        FrameType::Request => {
                            let request = serde_json::from_slice::<Value>(&frame.body).unwrap_or(Value::Null);
                            let name = request.get("name").and_then(Value::as_str).unwrap_or("");
                            let arguments = request.get("arguments").cloned().unwrap_or(Value::Null);
                            if let (Some((catalog, log, routed)), "tool.catalog" | "role.describe") = (&role, name) {
                                let answer = if name == "role.describe" {
                                    json!({
                                        "majors": [{"version": "tool-provider/v1", "ops": ["role.describe", "tool.catalog"], "stability": "alpha"}],
                                        "implementation_version": "0.0.0",
                                        "capabilities": [],
                                    })
                                } else {
                                    log.lock().unwrap().push(arguments.clone());
                                    routed.lock().unwrap().push(RoutedCatalogRequest {
                                        arguments: arguments.clone(),
                                        scope: route_scopes.get(&frame.header.channel).cloned().flatten(),
                                    });
                                    tool_role_catalog_reply(&catalog.lock().unwrap(), &arguments)
                                };
                                let resp = Frame::build_with_version(
                                    frame.header.ver,
                                    FrameType::Response,
                                    Flags::new(false, Priority::Interactive, false),
                                    frame.header.channel,
                                    frame.header.epoch,
                                    frame.header.corr,
                                    serde_json::to_vec(&answer).unwrap(),
                                )
                                .unwrap();
                                write_frame(&mut stream, &resp).await.unwrap();
                                continue;
                            }
                            if let Some(calls) = &calls {
                                calls.lock().unwrap().push(json!({"request":request,"bind":binds.get(&(frame.header.channel, frame.header.epoch))}));
                            }
                            let structured = if matches!(name, "zoom" | "outline") {
                                let path = arguments
                                    .get("filePath")
                                    .or_else(|| arguments.get("target"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("scripted.rs");
                                let symbol = arguments
                                    .get("symbols")
                                    .and_then(Value::as_str)
                                    .unwrap_or("scripted_symbol");
                                json!({
                                    "path": path,
                                    "symbol": symbol,
                                    "kind": "function",
                                    "startLine": 1,
                                    "endLine": 1,
                                })
                            } else {
                                json!({ "ok": true, "tool": name })
                            };
                            let text = structured.to_string();
                            let body = serde_json::to_vec(&raw_reply.clone().unwrap_or_else(|| json!({
                                "content": [{ "type": "text", "text": text }],
                                "structuredContent": { "text": text },
                                "isError": false,
                            })))
                            .unwrap();
                            let resp = Frame::build_with_version(
                                frame.header.ver,
                                FrameType::Response,
                                Flags::new(false, Priority::Interactive, false),
                                frame.header.channel,
                                frame.header.epoch,
                                frame.header.corr,
                                body,
                            )
                            .unwrap();
                            write_frame(&mut stream, &resp).await.unwrap();
                        }
                        _ => {}
                    }
                }
            }
        }
    });
    stop_tx
}

pub async fn spawn_routing_provider(connection_file: &Path) -> oneshot::Sender<()> {
    spawn_routing_provider_with_variant(connection_file, None).await
}

pub async fn spawn_routing_provider_with_variant(
    connection_file: &Path,
    variant: Option<&str>,
) -> oneshot::Sender<()> {
    let variant = variant.map(str::to_string);
    let conn = connection_file::read(connection_file).unwrap();
    let endpoint = conn.endpoints.first().unwrap().clone();
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut stream, &conn, Duration::from_secs(2))
        .await
        .unwrap();
    let hello = serde_json::to_vec(&ModuleHelloBody {
        module_capabilities: None,
        resume_token: None,
        manifest: routing_manifest(),
        protocol_ver: PROTOCOL_VERSION,
        control_ops: None,
        launch_nonce: None,
    })
    .unwrap();
    write_frame(
        &mut stream,
        &Frame::build(
            FrameType::Hello,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            hello,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let ack = read_frame(&mut stream).await.unwrap().expect("hello ack");
    assert_eq!(ack.header.ty, FrameType::HelloAck);

    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => return,
                frame = read_frame(&mut stream) => {
                    let Some(frame) = frame.ok().flatten() else { return };
                    if frame.header.ty != FrameType::Request {
                        continue;
                    }
                    let (reply_type, result) = if frame.header.channel == 0
                        && serde_json::from_slice::<ModuleControlRequest>(&frame.body).is_ok()
                    {
                        (FrameType::Response, serde_json::to_value(ModuleControlResponse::RouteBindAck {}).unwrap())
                    } else {
                        let envelope: Value = serde_json::from_slice(&frame.body).unwrap();
                        match envelope["method"].as_str().unwrap_or_default() {
                            "role.describe" => (FrameType::Response, routing_fixture_contracts::panel_role_describe_reply()),
                            // The older op (a body naming `targetAgent`) gets its
                            // reply as before; a routing/v1 body gets the v1 answer
                            // or the refusal the module would send, and a v1 body
                            // that still names `targetAgent` is refused.
                            "route.select" => match routing_fixture_contracts::route_select_answer(&envelope["params"], variant.as_deref()) {
                                Ok(reply) => (FrameType::Response, reply),
                                Err(refusal) => (FrameType::Error, serde_json::to_value(refusal).unwrap()),
                            },
                            "route.select_panel" => match routing_fixture_contracts::route_select_panel_answer(&envelope["params"]) {
                                Ok(reply) => (FrameType::Response, reply),
                                Err(refusal) => (FrameType::Error, serde_json::to_value(refusal).unwrap()),
                            },
                            method => (FrameType::Response, json!({ "error": format!("unexpected routing method {method}") })),
                        }
                    };
                    let response = Frame::build_with_version(
                        frame.header.ver,
                        reply_type,
                        Flags::new(false, Priority::Interactive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        serde_json::to_vec(&result).unwrap(),
                    ).unwrap();
                    let _ = write_frame(&mut stream, &response).await;
                }
            }
        }
    });
    stop_tx
}

pub async fn spawn_llm_runner_provider(
    connection_file: &Path,
    state: SharedLlmRunner,
) -> oneshot::Sender<()> {
    spawn_llm_runner_provider_with_nonce(connection_file, state, None).await
}

pub async fn spawn_llm_runner_provider_with_nonce(
    connection_file: &Path,
    state: SharedLlmRunner,
    launch_nonce: Option<String>,
) -> oneshot::Sender<()> {
    spawn_named_llm_runner_provider_with_nonce(connection_file, state, "broca", launch_nonce).await
}

pub async fn spawn_named_llm_runner_provider_with_nonce(
    connection_file: &Path,
    state: SharedLlmRunner,
    module: &str,
    launch_nonce: Option<String>,
) -> oneshot::Sender<()> {
    let conn = connection_file::read(connection_file).unwrap();
    let endpoint = conn.endpoints.first().unwrap().clone();
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut stream, &conn, Duration::from_secs(2))
        .await
        .unwrap();

    let hello = serde_json::to_vec(&ModuleHelloBody {
        module_capabilities: None,
        resume_token: None,
        manifest: llm_runner_manifest_for(module),
        protocol_ver: PROTOCOL_VERSION,
        control_ops: None,
        launch_nonce,
    })
    .unwrap();
    write_frame(
        &mut stream,
        &Frame::build(
            FrameType::Hello,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            hello,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let ack = read_frame(&mut stream).await.unwrap().expect("hello ack");
    assert_eq!(
        ack.header.ty,
        FrameType::HelloAck,
        "llm-runner HELLO rejected: {}",
        String::from_utf8_lossy(&ack.body)
    );

    let (mut read_half, write_half) = stream.into_split();
    let writer = Arc::new(AsyncMutex::new(write_half));
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => return,
                frame = read_frame(&mut read_half) => {
                    let Some(frame) = frame.ok().flatten() else { return };
                    serve_llm_runner_frame(Arc::clone(&writer), frame, &state).await;
                }
            }
        }
    });
    stop_tx
}

async fn serve_frame(stream: &mut TcpStream, frame: Frame, host: &SharedHost) {
    match frame.header.ty {
        FrameType::Ping if frame.header.channel == 0 => {
            let pong = Frame::build_with_version(
                frame.header.ver,
                FrameType::Pong,
                frame.header.flags,
                0,
                frame.header.epoch,
                frame.header.corr,
                Vec::new(),
            )
            .unwrap();
            let _ = write_frame(stream, &pong).await;
        }
        FrameType::Request if frame.header.channel == 0 => {
            if serde_json::from_slice::<ModuleControlRequest>(&frame.body).is_ok() {
                let body = serde_json::to_vec(&ModuleControlResponse::RouteBindAck {}).unwrap();
                let resp = Frame::build_with_version(
                    frame.header.ver,
                    FrameType::Response,
                    Flags::new(false, Priority::Passive, false),
                    0,
                    frame.header.epoch,
                    frame.header.corr,
                    body,
                )
                .unwrap();
                let _ = write_frame(stream, &resp).await;
            }
        }
        FrameType::Request => {
            let env: Value = serde_json::from_slice(&frame.body).unwrap_or_default();
            let method = env.get("method").and_then(|m| m.as_str()).unwrap_or("");
            let params = &env["params"];

            // The transcript-error path returns an Error frame (the gate-read-failure escalation).
            if method == "host.session_transcript" && host.lock().unwrap().fail_transcript {
                let err = Frame::build_with_version(
                    frame.header.ver,
                    FrameType::Error,
                    Flags::new(false, Priority::Interactive, false),
                    frame.header.channel,
                    frame.header.epoch,
                    frame.header.corr,
                    serde_json::to_vec(
                        &json!({ "code": "read_failed", "message": "transcript unavailable" }),
                    )
                    .unwrap(),
                )
                .unwrap();
                let _ = write_frame(stream, &err).await;
                return;
            }

            let result = match method {
                "host.execute_effect" => {
                    let effect_id = params["effectId"].as_str().unwrap_or("").to_string();
                    let effect_type = params["effectType"].as_str().unwrap_or("");
                    if effect_type == "create_session" {
                        let delay = host.lock().unwrap().create_delay_ms;
                        if delay > 0 {
                            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                        }
                    }
                    if matches!(effect_type, "prompt_session" | "renudge_parent") {
                        let delay = host.lock().unwrap().prompt_delay_ms;
                        if delay > 0 {
                            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                        }
                    }
                    let transport = params["transport"].as_str().map(str::to_string);
                    let payload = params["payload"].clone();
                    let mut h = host.lock().unwrap();
                    h.effect_calls.push(EffectCall {
                        effect_id,
                        effect_type: effect_type.to_string(),
                        transport,
                        payload,
                    });
                    match effect_type {
                        "create_session" => {
                            h.create += 1;
                            h.last_create_directory =
                                params["payload"]["directory"].as_str().map(str::to_string);
                            let sid = h
                                .next_create_session
                                .take()
                                .unwrap_or_else(|| format!("ses_c_{}", h.create));
                            json!({ "outcome": "result", "result": { "sessionId": sid } })
                        }
                        "abort_session" => {
                            h.abort += 1;
                            let target = params["payload"]["target_session_id"]
                                .as_str()
                                .unwrap_or("")
                                .to_string();
                            h.abort_targets.push(target);
                            json!({ "outcome": "result", "result": {} })
                        }
                        "notify_parent" => {
                            h.notify += 1;
                            let target = params["payload"]["target_session_id"]
                                .as_str()
                                .unwrap_or("")
                                .to_string();
                            h.notify_targets.push(target);
                            json!({ "outcome": "result", "result": {} })
                        }
                        "prompt_session" | "renudge_parent" => {
                            h.prompt += 1;
                            if h.prompt_outcomes.is_empty() {
                                json!({ "outcome": "result", "result": {} })
                            } else {
                                h.prompt_outcomes.remove(0)
                            }
                        }
                        _ => json!({ "outcome": "result", "result": {} }),
                    }
                }
                "host.session_transcript" => {
                    let mut state = host.lock().unwrap();
                    state.transcript_requests.push(params.clone());
                    transcript_messages(&state.transcript)
                }
                "host.session_transcript_page" => {
                    let delay = host.lock().unwrap().transcript_page_delay_ms;
                    if delay > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                    }
                    let (page, after_read_delay) = {
                        let mut state = host.lock().unwrap();
                        state.transcript_page_calls += 1;
                        state.transcript_page_requests.push(params.clone());
                        (
                            transcript_page(&state.transcript, state.exists),
                            state.transcript_page_after_read_delay_ms,
                        )
                    };
                    if after_read_delay > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(after_read_delay))
                            .await;
                    }
                    page
                }
                "host.session_todos" => host.lock().unwrap().todos.clone(),
                "host.session_status" => {
                    let directory = params["directory"].as_str().map(str::to_string);
                    let mut h = host.lock().unwrap();
                    h.status_directories.push(directory.clone());
                    directory
                        .as_deref()
                        .and_then(|dir| h.status_by_directory.get(dir).cloned())
                        .unwrap_or_else(|| h.status.clone())
                }
                "host.session_exists" => json!(host.lock().unwrap().exists),
                "host.session_list" => host.lock().unwrap().session_list.clone(),
                // The production host answers with its permission catalog on every
                // heartbeat; the module refuses internal persona dispatch until it has one.
                "host.permission_catalog" => json!({
                    "version": "e2e-rig",
                    "entries": [
                        { "id": "read", "effective_tools": ["read"] },
                        { "id": "edit", "effective_tools": ["edit", "write", "apply_patch"] },
                        { "id": "bash", "effective_tools": ["bash"] },
                        { "id": "ask", "effective_tools": ["ask"] },
                        { "id": "work", "effective_tools": ["work"] },
                        { "id": "sidekick", "effective_tools": ["sidekick"] },
                        { "id": "emit_section", "effective_tools": ["emit_section"] }
                    ]
                }),
                "host.ping" => {
                    let h = host.lock().unwrap();
                    json!({ "pong": true, "instanceID": h.instance_id, "epoch": h.epoch })
                }
                _ => {
                    let err = Frame::build_with_version(
                        frame.header.ver,
                        FrameType::Error,
                        Flags::new(false, Priority::Interactive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        serde_json::to_vec(&json!({ "code": "unknown_method", "message": method }))
                            .unwrap(),
                    )
                    .unwrap();
                    let _ = write_frame(stream, &err).await;
                    return;
                }
            };
            let epoch = host.lock().unwrap().epoch;
            let body = serde_json::to_vec(&json!({ "result": result, "epoch": epoch })).unwrap();
            let resp = Frame::build_with_version(
                frame.header.ver,
                FrameType::Response,
                Flags::new(false, Priority::Interactive, false),
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                body,
            )
            .unwrap();
            let _ = write_frame(stream, &resp).await;
        }
        _ => {}
    }
}

async fn write_llm_frame(writer: &Arc<AsyncMutex<OwnedWriteHalf>>, frame: &Frame) {
    let mut guard = writer.lock().await;
    let _ = write_frame(&mut *guard, frame).await;
}

async fn serve_llm_runner_frame(
    writer: Arc<AsyncMutex<OwnedWriteHalf>>,
    frame: Frame,
    state: &SharedLlmRunner,
) {
    match frame.header.ty {
        FrameType::Ping if frame.header.channel == 0 => {
            let pong = Frame::build_with_version(
                frame.header.ver,
                FrameType::Pong,
                frame.header.flags,
                0,
                frame.header.epoch,
                frame.header.corr,
                Vec::new(),
            )
            .unwrap();
            write_llm_frame(&writer, &pong).await;
        }
        FrameType::Request if frame.header.channel == 0 => {
            if let Ok(control) = serde_json::from_slice::<ModuleControlRequest>(&frame.body) {
                let mut scoped_bind = false;
                if let ModuleControlRequest::RouteBind {
                    route_channel,
                    identity,
                    principal,
                    scope,
                    ..
                } = control
                {
                    scoped_bind = scope.is_some();
                    let mut s = state.lock().unwrap();
                    s.route_sessions.insert(route_channel, identity.session);
                    s.route_project_roots.insert(
                        route_channel,
                        scope
                            .as_ref()
                            .and_then(|scope| scope.workdir.as_ref())
                            .map(PathBuf::from)
                            .unwrap_or_else(|| PathBuf::from("broca-unscoped-v1")),
                    );
                    s.route_scopes.insert(
                        route_channel,
                        scope.map(|scope| serde_json::to_value(scope).unwrap()),
                    );
                    s.route_principals.insert(
                        route_channel,
                        principal.map(|principal| serde_json::to_value(principal).unwrap()),
                    );
                }
                let refusal = if scoped_bind {
                    state.lock().unwrap().bind_refusal.clone()
                } else {
                    None
                };
                let body = refusal.clone().unwrap_or_else(|| {
                    serde_json::to_vec(&ModuleControlResponse::RouteBindAck {}).unwrap()
                });
                let resp = Frame::build_with_version(
                    frame.header.ver,
                    if refusal.is_some() {
                        FrameType::Error
                    } else {
                        FrameType::Response
                    },
                    Flags::new(false, Priority::Passive, false),
                    0,
                    frame.header.epoch,
                    frame.header.corr,
                    body,
                )
                .unwrap();
                write_llm_frame(&writer, &resp).await;
            }
        }
        FrameType::Cancel => {
            let key = (frame.header.channel, frame.header.corr);
            let sender = {
                let mut s = state.lock().unwrap();
                s.unsubscribe_count += 1;
                s.stream_controls.get(&key).cloned()
            };
            if let Some(sender) = sender {
                let _ = sender.send(LlmRunnerStreamEvent::Cancel);
            }
        }
        FrameType::Request => {
            let env: Value = serde_json::from_slice(&frame.body).unwrap_or_default();
            let method = env.get("method").and_then(|m| m.as_str()).unwrap_or("");
            let params = &env["params"];
            let route_session = state
                .lock()
                .unwrap()
                .route_sessions
                .get(&frame.header.channel)
                .cloned()
                .unwrap_or_default();
            let refusal = {
                let mut s = state.lock().unwrap();
                let key = (route_session.clone(), method.to_owned());
                s.session_calls.push(key.clone());
                if method == "session.send" {
                    s.send_attempts.push(params.clone());
                    let root = s
                        .route_project_roots
                        .get(&frame.header.channel)
                        .cloned()
                        .expect("bound send route root");
                    s.send_routes.push((root, route_session.clone()));
                    let scope = s.route_scopes.get(&frame.header.channel).cloned().flatten();
                    s.send_scopes.push((
                        params["send_id"].as_str().unwrap_or_default().to_owned(),
                        scope,
                    ));
                }
                let scripted = match method {
                    "role.describe" => s
                        .role_describe_errors
                        .pop_front()
                        .map(|error| serde_json::to_vec(&error).unwrap()),
                    "session.send" => s
                        .send_refusals
                        .pop_front()
                        .or_else(|| s.send_refusal_bytes.clone()),
                    _ => None,
                };
                scripted.or_else(|| {
                    s.session_method_errors
                        .get(&key)
                        .or_else(|| {
                            s.session_method_errors
                                .get(&("*".into(), method.to_owned()))
                        })
                        .map(|v| serde_json::to_vec(v).unwrap())
                })
            };
            if let Some(body) = refusal {
                let err = Frame::build_with_version(
                    frame.header.ver,
                    FrameType::Error,
                    Flags::new(false, Priority::Interactive, false),
                    frame.header.channel,
                    frame.header.epoch,
                    frame.header.corr,
                    body,
                )
                .unwrap();
                write_llm_frame(&writer, &err).await;
                return;
            }
            if method == "session.subscribe" {
                let (tx, rx) = mpsc::unbounded_channel();
                {
                    let mut s = state.lock().unwrap();
                    s.subscribe_requests.push(params.clone());
                    s.active_subscriptions += 1;
                    s.stream_senders.push(tx.clone());
                    s.stream_controls
                        .insert((frame.header.channel, frame.header.corr), tx);
                }
                start_llm_runner_stream(
                    Arc::clone(&writer),
                    frame.header.ver,
                    frame.header.channel,
                    frame.header.epoch,
                    frame.header.corr,
                    rx,
                    Arc::clone(state),
                );
                return;
            }
            let result = match method {
                "role.describe" => {
                    let vectors: Value = serde_json::from_slice(include_bytes!(
                        "../../fixtures/role_describe.llm_runner.5262544.json"
                    ))
                    .unwrap();
                    let mut reply = vectors["accepted"][0]["answer"].clone();
                    let (steer, plans, send_status) = {
                        let s = state.lock().unwrap();
                        (
                            s.send_delivery_capability,
                            s.plans_capability,
                            s.send_status_capability,
                        )
                    };
                    if !steer {
                        reply["capabilities"] = json!([]);
                    }
                    if plans {
                        reply["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("plans"));
                        // Production Model Runner declares structured output beside
                        // plans, and core requires it to host a Mason or a worker
                        // that submits its result.
                        reply["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!(prefrontal_core_module::structured_output::CAPABILITY));
                        reply["majors"][0]["ops"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("session.baseline"));
                        if state.lock().unwrap().optional_tools_capability {
                            reply["capabilities"].as_array_mut().unwrap().push(json!(
                                prefrontal_core_module::fetch_plan::plan::OPTIONAL_TOOLS_CAPABILITY
                            ));
                        }
                    }
                    if send_status {
                        reply["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("send_status"));
                        reply["majors"][0]["ops"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("session.send_status"));
                    }
                    if state.lock().unwrap().attached_harness.is_some() {
                        reply["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("adopt"));
                        reply["majors"][0]["ops"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("session.adopt"));
                    }
                    // Routing asks with `serves: true` for the providers and models each
                    // harness serves; answer with production Broca's recorded block.
                    if params["serves"] == true {
                        let served: Value = serde_json::from_slice(include_bytes!(
                            "../../../../../test-vectors/broca-one-harness-1203/role-describe-serves.json"
                        ))
                        .unwrap();
                        reply["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("serves"));
                        reply["serves"] = served["serves"].clone();
                    }
                    reply
                }
                "session.adopt" if state.lock().unwrap().attached_harness.is_some() => {
                    let mut s = state.lock().unwrap();
                    let plan = &params["plan"];
                    // An adopt request carries the full plan; its identity is the plan's
                    // RFC 8785 digest, which the reply echoes as the applied plan.
                    let identity = prefrontal_base::fetch_plan::plan::plan_identity(plan).unwrap();
                    // Later sends are checked against the fake's own plan digest.
                    let admission = json!({
                        "plan": plan, "plan_identity": fake_digest(plan),
                        "baseline": fake_baseline(plan),
                        "scope": s.route_scopes.get(&frame.header.channel).cloned().flatten(),
                        "principal": s.route_principals.get(&frame.header.channel).cloned().flatten(),
                    });
                    s.admissions.insert(route_session.clone(), admission);
                    json!(cortexkit_role_llm_runner::adopt::AdoptReply::new(identity))
                }
                "session.send_status" => state
                    .lock()
                    .unwrap()
                    .send_receipt(&route_session, params["send_id"].as_str().unwrap())
                    .unwrap_or_else(|| json!({"state": "unknown"})),
                "session.baseline" => {
                    let s = state.lock().unwrap();
                    match s.admissions.get(&route_session) {
                        Some(admission) => {
                            json!({"state": "ready", "baseline": admission["baseline"]})
                        }
                        None => json!({"state": "not_yet"}),
                    }
                }
                "session.send" => {
                    let send_delay_ms = state.lock().unwrap().send_delay_ms;
                    if send_delay_ms > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(send_delay_ms)).await;
                    }
                    // A queued or first send requires a model, but a joining steer
                    // may omit it to inherit the running session's frozen model.
                    // A supplied model must still have both provider and model names.
                    let prompt_text = llm_send_text(params);
                    let prompt_ok = !prompt_text.trim().is_empty();
                    let inherits_model = {
                        let s = state.lock().unwrap();
                        s.attached_harness.as_deref() == Some("pi")
                            || s.send_delivery_capability
                                && params["delivery"] == "steer"
                                && if route_session.is_empty() {
                                    s.active_run_id.is_some()
                                } else {
                                    s.active_runs_by_session.contains_key(&route_session)
                                }
                    };
                    let model_ok = params.get("model").map_or(inherits_model, |model| {
                        model["provider"].as_str().is_some() && model["model"].as_str().is_some()
                    });
                    let budget_ok = params.get("budget").is_none_or(|budget| {
                        budget["nudges"].as_array().is_some()
                            && budget["finalize_at_tool_calls"].as_u64().is_some()
                            && budget["finalize_text"].as_str().is_some()
                    });
                    if !prompt_ok || !model_ok || !budget_ok {
                        let err = Frame::build_with_version(
                            frame.header.ver,
                            FrameType::Error,
                            Flags::new(false, Priority::Interactive, false),
                            frame.header.channel,
                            frame.header.epoch,
                            frame.header.corr,
                            serde_json::to_vec(&json!({
                                "code": "invalid_request",
                                "message": if !prompt_ok {
                                    "missing field `prompt`"
                                } else if !model_ok {
                                    "missing field `provider`"
                                } else {
                                    "invalid field `budget`"
                                },
                            }))
                            .unwrap(),
                        )
                        .unwrap();
                        write_llm_frame(&writer, &err).await;
                        return;
                    }
                    let send_error = {
                        let s = state.lock().unwrap();
                        s.send_errors_by_provider
                            .get(params["model"]["provider"].as_str().unwrap_or_default())
                            .cloned()
                    };
                    if let Some((code, message)) = send_error {
                        let err = Frame::build_with_version(
                            frame.header.ver,
                            FrameType::Error,
                            Flags::new(false, Priority::Interactive, false),
                            frame.header.channel,
                            frame.header.epoch,
                            frame.header.corr,
                            serde_json::to_vec(&json!({ "code": code, "message": message }))
                                .unwrap(),
                        )
                        .unwrap();
                        write_llm_frame(&writer, &err).await;
                        return;
                    }
                    // Plan admission, as Broca does it: only on a runner declaring plans, never beside
                    // tools or system, and only on the session's first send; a later send with
                    // a different plan is plan drift. Admission freezes the route's scope.
                    let plan = params.get("plan").cloned();
                    let scoped_inline_tools = {
                        let s = state.lock().unwrap();
                        s.route_scopes
                            .get(&frame.header.channel)
                            .is_some_and(|scope| scope.is_some())
                            && params["tools"]
                                .as_array()
                                .is_some_and(|tools| !tools.is_empty())
                            && plan.is_none()
                    };
                    if scoped_inline_tools {
                        let err = Frame::build_with_version(frame.header.ver, FrameType::Error,
                            Flags::new(false, Priority::Interactive, false), frame.header.channel,
                            frame.header.epoch, frame.header.corr,
                            serde_json::to_vec(&json!({"code":"scoped_tools_require_plan", "message":"scoped provider tools require a fetch plan with per-call presets"})).unwrap()).unwrap();
                        write_llm_frame(&writer, &err).await;
                        return;
                    }
                    if let Some(plan) = &plan {
                        let refusal = {
                            let mut s = state.lock().unwrap();
                            let field = ["tools", "system", "context_management"]
                                .into_iter()
                                .find(|field| params.get(*field).is_some());
                            let identity = fake_digest(plan);
                            if !s.plans_capability {
                                Some(
                                    json!({"code": "invalid_params", "message": "plan", "detail": {"field": "plan"}}),
                                )
                            } else if let Some(field) = field {
                                Some(
                                    json!({"code": "invalid_params", "message": field, "detail": {"field": field}}),
                                )
                            } else if let Some(frozen) = s.admissions.get(&route_session) {
                                (frozen["plan_identity"] != json!(identity)).then(|| json!({
                                    "code": "plan_drift",
                                    "message": "a later send carries a different plan",
                                    "detail": {"frozen": frozen["plan_identity"], "sent": identity},
                                }))
                            } else {
                                let channel = frame.header.channel;
                                let admission = json!({
                                    "scope": s.route_scopes.get(&channel).cloned().flatten(),
                                    "principal": s.route_principals.get(&channel).cloned().flatten(),
                                    "plan": plan,
                                    "plan_identity": identity,
                                    "baseline": fake_baseline(plan),
                                });
                                s.admissions.insert(route_session.clone(), admission);
                                None
                            }
                        };
                        if let Some(body) = refusal {
                            let err = Frame::build_with_version(
                                frame.header.ver,
                                FrameType::Error,
                                Flags::new(false, Priority::Interactive, false),
                                frame.header.channel,
                                frame.header.epoch,
                                frame.header.corr,
                                serde_json::to_vec(&body).unwrap(),
                            )
                            .unwrap();
                            write_llm_frame(&writer, &err).await;
                            return;
                        }
                    }
                    let send_id = params["send_id"]
                        .as_str()
                        .unwrap_or("missing-send")
                        .to_string();
                    let run_id = format!("run-{send_id}");
                    let paused = state.lock().unwrap().auth_paused_send.clone();
                    if let Some(original) = paused {
                        if params["delivery"] == "interrupt"
                            && params["send_id"] != original["send_id"]
                        {
                            let reply = {
                                let mut s = state.lock().unwrap();
                                let old_run = s
                                    .active_runs_by_session
                                    .get(&route_session)
                                    .cloned()
                                    .unwrap();
                                s.status_responses_by_run.insert(old_run.clone(), json!({"state": "cancelled", "reason": "cancelled", "run_id": old_run}));
                                s.auth_paused_send = None;
                                s.sends.push(params.clone());
                                s.active_run_id = Some(run_id.clone());
                                s.active_runs_by_session
                                    .insert(route_session.clone(), run_id.clone());
                                s.status_response = json!({"state": "active", "run_id": run_id});
                                // Interrupt starts another episode on the existing transcript,
                                // not a new session or a reset of the earlier ask answer/steps.
                                if std::mem::take(&mut s.force_next_send_pending) {
                                    let submission = format!("sub-{run_id}");
                                    s.started_runs_by_submission
                                        .insert(submission.clone(), run_id.clone());
                                    json!({"state": "pending", "submission_id": submission})
                                } else {
                                    json!({"state": "active", "run_id": run_id})
                                }
                            };
                            state
                                .lock()
                                .unwrap()
                                .send_receipts
                                .insert((route_session.clone(), send_id.clone()), reply.clone());
                            let resp = Frame::build_with_version(
                                frame.header.ver,
                                FrameType::Response,
                                Flags::new(false, Priority::Interactive, false),
                                frame.header.channel,
                                frame.header.epoch,
                                frame.header.corr,
                                serde_json::to_vec(&json!({"result": reply})).unwrap(),
                            )
                            .unwrap();
                            write_llm_frame(&writer, &resp).await;
                            return;
                        }
                        let same = serde_json::to_vec(params).unwrap()
                            == serde_json::to_vec(&original).unwrap();
                        let reply = if same {
                            let mut s = state.lock().unwrap();
                            s.sends.push(params.clone());
                            json!({"state": "active", "run_id": s.active_runs_by_session.get(&route_session)})
                        } else {
                            json!({"code": "run_paused", "message": "only the admitting send resumes an auth pause", "detail": {"run_id": state.lock().unwrap().active_run_id, "reason": "auth_required"}})
                        };
                        let resp = Frame::build_with_version(
                            frame.header.ver,
                            if same {
                                FrameType::Response
                            } else {
                                FrameType::Error
                            },
                            Flags::new(false, Priority::Interactive, false),
                            frame.header.channel,
                            frame.header.epoch,
                            frame.header.corr,
                            serde_json::to_vec(&if same {
                                json!({"result": reply})
                            } else {
                                reply
                            })
                            .unwrap(),
                        )
                        .unwrap();
                        write_llm_frame(&writer, &resp).await;
                        return;
                    }
                    // Older runners are followed by repeating session.send. Their WAL
                    // returns the existing receipt, not a second queue admission.
                    let existing = state.lock().unwrap().send_receipt(&route_session, &send_id);
                    if let Some(reply) = existing {
                        let resp = Frame::build_with_version(
                            frame.header.ver,
                            FrameType::Response,
                            Flags::new(false, Priority::Interactive, false),
                            frame.header.channel,
                            frame.header.epoch,
                            frame.header.corr,
                            serde_json::to_vec(&json!({"result": reply})).unwrap(),
                        )
                        .unwrap();
                        write_llm_frame(&writer, &resp).await;
                        return;
                    }
                    // A steer joins the running run and is answered with that run's id (Broca's
                    // golden reply bytes), unless the test races it into the queue.
                    let (joined_reply, raced) = {
                        let mut s = state.lock().unwrap();
                        let running = if route_session.is_empty() {
                            s.active_run_id.clone()
                        } else {
                            s.active_runs_by_session.get(&route_session).cloned()
                        };
                        let steer = s.send_delivery_capability && params["delivery"] == "steer";
                        let raced = steer && std::mem::take(&mut s.race_next_steer);
                        let paused = s.paused_reply_reason.clone();
                        let repeated = s.sends.iter().any(|send| send["send_id"] == send_id);
                        let joined = running
                            .filter(|_| !raced && (steer || (paused.is_some() && repeated)))
                            .map(|running| {
                                s.order.push(format!("send:{send_id}"));
                                if paused.is_none() || !repeated {
                                    s.sends.push(params.clone());
                                }
                                if let Some(reason) = paused {
                                    let golden = std::str::from_utf8(include_bytes!(
                                        "../../fixtures/send_reply.paused_restart.json"
                                    ))
                                    .unwrap()
                                    .replace("@RUN_ID@", &running);
                                    let mut reply: Value = serde_json::from_str(&golden).unwrap();
                                    reply["result"]["pause_reason"] = json!(reason);
                                    return reply;
                                }
                                let golden = std::str::from_utf8(include_bytes!(
                                    "../../fixtures/send_reply.steer_joined.json"
                                ))
                                .unwrap()
                                .replace("@RUN_ID@", &running);
                                serde_json::from_str::<Value>(&golden).unwrap()
                            });
                        (joined, raced)
                    };
                    if let Some(reply) = joined_reply {
                        state.lock().unwrap().send_receipts.insert(
                            (route_session.clone(), send_id.clone()),
                            reply["result"].clone(),
                        );
                        let resp = Frame::build_with_version(
                            frame.header.ver,
                            FrameType::Response,
                            Flags::new(false, Priority::Interactive, false),
                            frame.header.channel,
                            frame.header.epoch,
                            frame.header.corr,
                            serde_json::to_vec(&reply).unwrap(),
                        )
                        .unwrap();
                        write_llm_frame(&writer, &resp).await;
                        return;
                    }
                    let mut s = state.lock().unwrap();
                    {
                        let prompt = prompt_text.as_str();
                        let response = s
                            .read_responses_by_prompt_fragment
                            .iter()
                            .find(|(fragment, _)| prompt.contains(fragment))
                            .map(|(_, page)| page.clone())
                            .or_else(|| {
                                s.oneshot_text_by_prompt
                                    .get(prompt)
                                    .cloned()
                                    .or_else(|| {
                                        s.read_text_by_prompt_fragment
                                            .iter()
                                            .find(|(fragment, _)| prompt.contains(fragment))
                                            .map(|(_, text)| text.clone())
                                    })
                                    .map(|text| llm_completed_read(&text))
                            });
                        if let Some(page) = response {
                            s.read_responses_by_session
                                .insert(route_session.clone(), page);
                            if !(s.hold_oneshot_runs
                                && s.oneshot_text_by_prompt.contains_key(prompt))
                            {
                                s.status_responses_by_session
                                    .insert(route_session.clone(), json!({ "state": "completed" }));
                            }
                        }
                    }
                    let queued = s.force_next_send_pending
                        || raced
                        || if route_session.is_empty() {
                            s.active_run_id.is_some()
                        } else {
                            s.active_runs_by_session.contains_key(&route_session)
                        };
                    s.force_next_send_pending = false;
                    s.order.push(format!("send:{send_id}"));
                    s.sends.push(params.clone());
                    // Queue identities must match Broca even when the caller loses the
                    // admission reply: abort can already address that deterministic submission.
                    let effective_run_id = if queued {
                        s.queued_send_ids.push(send_id.clone());
                        prefrontal_core_module::llm_runner_consumer::deterministic_run_id_for_send(
                            s.route_scopes
                                .get(&frame.header.channel)
                                .and_then(Option::as_ref)
                                .and_then(|scope| scope["workdir"].as_str())
                                .map(Path::new),
                            &route_session,
                            &send_id,
                        )
                    } else {
                        run_id.clone()
                    };
                    let mut reply = if queued {
                        let reply = fixture_contracts::pending_send_reply(&effective_run_id);
                        s.queued_runs_by_submission.insert(
                            reply["submission_id"].as_str().unwrap().to_owned(),
                            effective_run_id.clone(),
                        );
                        reply
                    } else {
                        s.active_run_id = Some(effective_run_id.clone());
                        if !route_session.is_empty() {
                            s.active_runs_by_session
                                .insert(route_session.clone(), effective_run_id.clone());
                        }
                        if s.session_status(&route_session)["state"] == "completed" {
                            // Scripted provider replies are already complete. Return their
                            // terminal receipt so event-driven callers need no synthetic bus event.
                            json!({ "state": "finished", "run_id": effective_run_id, "reason": "completed", "delivered": {"as": "turn", "ref": effective_run_id} })
                        } else {
                            // A send that starts its own run is delivered as that run's
                            // turn, and a real runner's reply says so.
                            json!({ "state": "active", "run_id": effective_run_id, "delivered": {"as": "turn", "ref": effective_run_id} })
                        }
                    };
                    // The admitting send's reply carries the baseline it froze.
                    if plan.is_some() {
                        if let Some(admission) = s.admissions.get(&route_session) {
                            reply["baseline"] = admission["baseline"].clone();
                        }
                    }
                    s.send_receipts
                        .insert((route_session.clone(), send_id), reply.clone());
                    reply
                }
                "session.retract" => {
                    let Some(submission_id) = params["submission_id"].as_str() else {
                        let err = Frame::build_with_version(
                            frame.header.ver,
                            FrameType::Error,
                            Flags::new(false, Priority::Interactive, false),
                            frame.header.channel,
                            frame.header.epoch,
                            frame.header.corr,
                            serde_json::to_vec(&json!({
                                "code": "invalid_request",
                                "message": "missing field `submission_id`",
                            }))
                            .unwrap(),
                        )
                        .unwrap();
                        write_llm_frame(&writer, &err).await;
                        return;
                    };
                    let mut s = state.lock().unwrap();
                    // A retract names only the submission; record the send that made it,
                    // from the receipt the fake engine gave that send.
                    let send_id = params["send_id"]
                        .as_str()
                        .map(str::to_owned)
                        .or_else(|| {
                            s.send_receipts
                                .iter()
                                .find(|((session, _), receipt)| {
                                    session == &route_session
                                        && receipt["submission_id"] == submission_id
                                })
                                .map(|((_, send), _)| send.clone())
                        })
                        .unwrap_or_else(|| submission_id.to_owned());
                    s.order.push(format!("retract:{send_id}"));
                    s.retracts.push(send_id.clone());
                    s.retract_params.push(params.clone());
                    let drained_run = s
                        .drain_queued_on_retract
                        .then(|| s.queued_runs_by_submission.get(submission_id).cloned())
                        .flatten();
                    let queued_send = {
                        let LlmRunnerState {
                            send_receipts,
                            queued_send_ids,
                            ..
                        } = &mut *s;
                        fixture_contracts::retract_queued_submission(
                            send_receipts,
                            queued_send_ids,
                            &route_session,
                            submission_id,
                            drained_run.as_deref(),
                        )
                    };
                    if queued_send.is_some() {
                        s.queued_runs_by_submission.remove(submission_id);
                    }
                    let outcome = if let Some(drained_run_id) =
                        drained_run.filter(|_| queued_send.is_some())
                    {
                        if let Some(previous) =
                            s.active_runs_by_session.get(&route_session).cloned()
                        {
                            s.status_responses_by_run.insert(
                                previous.clone(),
                                json!({"state":"completed", "run_id":previous}),
                            );
                        }
                        s.active_run_id = Some(drained_run_id.clone());
                        s.started_runs_by_submission
                            .insert(submission_id.to_string(), drained_run_id.clone());
                        if !route_session.is_empty() {
                            s.active_runs_by_session
                                .insert(route_session.clone(), drained_run_id.clone());
                        }
                        let started = LlmRunnerStreamEvent::Data(json!({
                            "kind": "control",
                            "cursor": { "wal_seq": 1, "sub_index": 0 },
                            "unit": {
                                "type": "run_started",
                                "run_id": drained_run_id,
                                "submission_id": submission_id,
                            }
                        }));
                        for sender in &s.stream_senders {
                            let _ = sender.send(started.clone());
                        }
                        "already_started"
                    } else if queued_send.is_some() {
                        "retracted"
                    } else {
                        // Broca answers `not_pending` for a submission it holds no queued
                        // record of: one it admitted straight into a run, one that already
                        // ran, or one whose send has not arrived yet. Answering `retracted`
                        // here would tell the module no run can exist, so it would skip the
                        // cancel a lost or still-in-flight send needs.
                        "not_pending"
                    };
                    json!(outcome)
                }
                "run.cancel" => {
                    let run_id = params["run_id"].as_str().unwrap_or("").to_string();
                    let mut s = state.lock().unwrap();
                    s.order.push(format!("cancel:{run_id}"));
                    s.cancels.push(run_id.clone());
                    // Broca answers `ack` for the run it stops and `not_active` otherwise.
                    let was_active = s.run_is_active(&route_session, &run_id);
                    s.active_runs_by_session
                        .retain(|_, active_run| active_run != &run_id);
                    if s.active_run_id.as_deref() == Some(run_id.as_str()) {
                        s.active_run_id = None;
                    }
                    if was_active {
                        s.cancelled_run_ids.push(run_id.clone());
                        json!("ack")
                    } else {
                        json!("not_active")
                    }
                }
                "run.status" => {
                    let mut s = state.lock().unwrap();
                    s.status_polls += 1;
                    s.status_params.push(params.clone());
                    if let Some(root) = s.route_project_roots.get(&frame.header.channel).cloned() {
                        s.status_routes.push((root, route_session.clone()));
                    }
                    // Broca's `StatusParams` has one field: `run_id` selects that run's status,
                    // and its absence selects session status. Other keys are ignored.
                    if let Some(run_id) = params.get("run_id").and_then(Value::as_str) {
                        if let Some(status) = s.status_responses_by_run.get(run_id) {
                            status.clone()
                        } else if s.run_is_active(&route_session, run_id) {
                            json!({ "state": "active" })
                        } else if s.cancelled_run_ids.iter().any(|id| id == run_id) {
                            json!({ "state": "cancelled" })
                        } else {
                            s.finished_run_status(&route_session, run_id)
                        }
                    } else {
                        s.session_status(&route_session).clone()
                    }
                }
                // Broca's `run.result`: the run's state and, once it completed, the final
                // assistant message of that run. The fake keeps one transcript per session, so
                // the answer is that transcript's last assistant message, read the way
                // `session.read` picks its transcript.
                "run.result" => {
                    let s = state.lock().unwrap();
                    let run_id = params["run_id"].as_str().unwrap_or_default().to_string();
                    let send_id = s
                        .sends
                        .iter()
                        .rev()
                        .find(|send| {
                            send["session_id"].as_str() == Some(route_session.as_str())
                                || send.get("session_id").is_none()
                        })
                        .and_then(|send| send["send_id"].as_str());
                    let read = send_id
                        .and_then(|send_id| s.read_responses_by_send_id.get(send_id))
                        .or_else(|| s.read_responses_by_session.get(&route_session))
                        .unwrap_or(&s.read_response)
                        .clone();
                    let run_state = s
                        .status_responses_by_run
                        .get(&run_id)
                        .and_then(|status| status["state"].as_str())
                        .or_else(|| read["lineage_state"]["state"].as_str())
                        .or_else(|| s.session_status(&route_session)["state"].as_str())
                        .unwrap_or("unknown")
                        .to_string();
                    let mut reply = json!({ "run_id": run_id, "state": run_state });
                    if let Some(error) = read["lineage_state"]
                        .get("error")
                        .filter(|error| !error.is_null())
                    {
                        reply["error"] = error.clone();
                    }
                    if run_state == "completed" {
                        let last = read["messages"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter(|message| message["message"]["role"] == "assistant")
                            .last();
                        if let Some(message) = last {
                            let text = message["message"]["content"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .filter(|part| part["type"] == "text")
                                .filter_map(|part| part["text"].as_str())
                                .collect::<String>();
                            let ordinal = message["ordinal"].as_u64().unwrap_or(0);
                            reply["final_message"] = json!({
                                "ordinal": ordinal,
                                "mid": format!("m{ordinal}"),
                                "text": text,
                            });
                        }
                    }
                    reply
                }
                "session.read" => {
                    let (page, after_read_delay) = {
                        let mut s = state.lock().unwrap();
                        s.read_requests.push(params.clone());
                        let send_id = s
                            .sends
                            .iter()
                            .rev()
                            .find(|send| {
                                send["session_id"].as_str() == Some(route_session.as_str())
                                    || send.get("session_id").is_none()
                            })
                            .and_then(|send| send["send_id"].as_str());
                        let response = if let Some(send_id) = send_id {
                            if let Some(read) = s.read_responses_by_send_id.get(send_id).cloned() {
                                read
                            } else {
                                s.read_responses_by_session
                                    .get(&route_session)
                                    .cloned()
                                    .unwrap_or_else(|| s.read_response.clone())
                            }
                        } else {
                            s.read_responses_by_session
                                .get(&route_session)
                                .cloned()
                                .unwrap_or_else(|| s.read_response.clone())
                        };
                        (
                            paginate_llm_read(response, params),
                            s.read_page_after_read_delay_ms,
                        )
                    };
                    if after_read_delay > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(after_read_delay))
                            .await;
                    }
                    page
                }
                _ => {
                    let err = Frame::build_with_version(
                        frame.header.ver,
                        FrameType::Error,
                        Flags::new(false, Priority::Interactive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        serde_json::to_vec(&json!({ "code": "unknown_method", "message": method }))
                            .unwrap(),
                    )
                    .unwrap();
                    write_llm_frame(&writer, &err).await;
                    return;
                }
            };
            // Broca replies with exactly `{"result": ...}`; core reads every
            // llm-runner reply strictly and refuses any other top-level key.
            let body = serde_json::to_vec(&json!({ "result": result })).unwrap();
            let resp = Frame::build_with_version(
                frame.header.ver,
                FrameType::Response,
                Flags::new(false, Priority::Interactive, false),
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                body,
            )
            .unwrap();
            write_llm_frame(&writer, &resp).await;
        }
        _ => {}
    }
}

fn start_llm_runner_stream(
    writer: Arc<AsyncMutex<OwnedWriteHalf>>,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
    mut rx: mpsc::UnboundedReceiver<LlmRunnerStreamEvent>,
    state: SharedLlmRunner,
) {
    tokio::spawn(async move {
        while let Some(event) = rx.recv().await {
            match event {
                LlmRunnerStreamEvent::Data(value) => {
                    let body = serde_json::to_vec(&value).unwrap();
                    let frame = Frame::build_with_version(
                        ver,
                        FrameType::StreamData,
                        Flags::new(false, Priority::Interactive, false),
                        channel,
                        epoch,
                        corr,
                        body,
                    )
                    .unwrap();
                    write_llm_frame(&writer, &frame).await;
                }
                LlmRunnerStreamEvent::Error { code, message } => {
                    let frame = Frame::build_with_version(
                        ver,
                        FrameType::Error,
                        Flags::new(false, Priority::Interactive, false),
                        channel,
                        epoch,
                        corr,
                        serde_json::to_vec(&json!({ "code": code, "message": message })).unwrap(),
                    )
                    .unwrap();
                    write_llm_frame(&writer, &frame).await;
                    break;
                }
                LlmRunnerStreamEvent::End => {
                    let frame = Frame::build_with_version(
                        ver,
                        FrameType::StreamEnd,
                        Flags::new(false, Priority::Interactive, true),
                        channel,
                        epoch,
                        corr,
                        Vec::new(),
                    )
                    .unwrap();
                    write_llm_frame(&writer, &frame).await;
                    break;
                }
                LlmRunnerStreamEvent::Cancel => break,
            }
        }
        let mut s = state.lock().unwrap();
        if s.stream_controls.remove(&(channel, corr)).is_some() {
            s.active_subscriptions = s.active_subscriptions.saturating_sub(1);
        }
    });
}

/// The whole rig: a daemon, a host provider bound under `provider_id`, a connected consumer, and
/// an open management-surface route. `provider_id` is the create/effect owner the tests pass to
/// `manager.launch`.
pub struct Rig {
    pub daemon: RealDaemon,
    pub consumer: TcpStream,
    pub route: super::TestRoute,
    pub host: SharedHost,
    pub project_root: PathBuf,
    pub provider_id: String,
    _provider_stop: oneshot::Sender<()>,
    pub auxiliary_providers: Vec<oneshot::Sender<()>>,
    single_root_project: Option<(oneshot::Sender<()>, EntorhinalRequests)>,
    seq: u64,
    pub broca_nonce: Option<String>,
    _broca_identity: Option<BrocaIdentityLifetime>,
    /// The operator app's route, opened on first use by [`Rig::op_as_operator`].
    operator_route: Option<super::TestRoute>,
}

/// Work-control and consult/ask lifecycle calls that the rig sends as the
/// operator app rather than on its plain connection. Head tool tests use the
/// head's own scoped tool route instead.
pub fn work_control_op(method: &str) -> bool {
    matches!(
        method,
        "manager.get_task"
            | "manager.prompt"
            | "manager.cancel"
            | "manager.discard"
            | "manager.pause"
            | "manager.resume"
            | "work.render_show"
            | "athena.consult"
            | "athena.cancel"
    )
}

struct BrocaIdentityLifetime(PathBuf);

impl Drop for BrocaIdentityLifetime {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Keep the supervised Broca launch alive while its mock provider serves calls.
#[test]
#[ignore = "helper process launched only by the scoped Broca fixture"]
fn supervised_broca_identity_host() {
    let Ok(path) = std::env::var("BROCA_NONCE_FILE") else {
        return;
    };
    let nonce = subc_os::launch_nonce()
        .unwrap()
        .expect("supervised Broca nonce");
    // The daemon can launch this module again, with a new nonce.
    let _ = std::fs::remove_file(&path);
    use std::io::Write;
    let mut file =
        prefrontal_base::private_state::create_new_private_file(Path::new(&path)).unwrap();
    file.write_all(nonce.value().as_bytes()).unwrap();
    while Path::new(&path).exists() {
        std::thread::park_timeout(Duration::from_millis(100));
    }
}

/// The daemon issues a launch nonce only to a process it launched itself, so a
/// stand-in module runs as two halves: the daemon launches this libtest helper
/// as the module, the helper publishes its nonce to `STAND_IN_NONCE_FILE`, and
/// the test process presents that nonce in the module's HELLO and serves the
/// module's wire. The helper stays alive until the file is removed: once the
/// launched process exits, the daemon refuses routes to the module as not
/// registered.
#[test]
#[ignore = "helper process launched only by supervised stand-in fixtures"]
fn supervised_stand_in_identity_host() {
    let Ok(path) = std::env::var("STAND_IN_NONCE_FILE") else {
        return;
    };
    let nonce = subc_os::launch_nonce()
        .unwrap()
        .expect("supervised stand-in nonce");
    // The daemon can launch this module again, with a new nonce.
    let _ = std::fs::remove_file(&path);
    use std::io::Write;
    let mut file =
        prefrontal_base::private_state::create_new_private_file(Path::new(&path)).unwrap();
    file.write_all(nonce.value().as_bytes()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    while Path::new(&path).exists() && std::time::Instant::now() < deadline {
        std::thread::park_timeout(Duration::from_millis(100));
    }
}

/// The launch nonce the daemon issued to one supervised stand-in. Dropping it
/// removes the stand-in's scratch directory, nonce file included, which ends
/// the helper process.
pub struct SupervisedIdentity {
    pub nonce: String,
    root: PathBuf,
}

impl SupervisedIdentity {
    /// Wait for the nonce of the stand-in's next launch.
    pub async fn wait_for_next_launch(&mut self) {
        let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
        loop {
            let nonce = std::fs::read_to_string(self.root.join("nonce")).unwrap_or_default();
            if !nonce.is_empty() && nonce != self.nonce {
                self.nonce = nonce;
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the daemon didn't launch the stand-in at {} again",
                self.root.display()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

impl Drop for SupervisedIdentity {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// A daemon whose core is reserved, as [`start_reserved_core_daemon`] starts
/// it, that also supervises one stand-in module per manifest. Each stand-in is
/// launched as [`supervised_stand_in_identity_host`]; the returned nonces, by
/// module id, let the test process HELLO as those modules
/// ([`hello_supervised_stand_in`]), so core reaches them through the daemon as
/// it reaches the real modules.
pub async fn start_reserved_core_daemon_with_stand_ins(
    label: &str,
    manifests: &[ModuleManifest],
) -> (RealDaemon, HashMap<String, SupervisedIdentity>) {
    start_core_daemon_with_stand_ins(
        label,
        manifests,
        ProjectsRegistryMode::Disabled,
        None,
        None,
        |_| {},
        false,
    )
    .await
}

async fn start_core_daemon_with_stand_ins(
    label: &str,
    manifests: &[ModuleManifest],
    registry: ProjectsRegistryMode,
    operator_script: Option<&str>,
    worktree_root: Option<&Path>,
    seed: impl FnOnce(&Path),
    updates_in_place: bool,
) -> (RealDaemon, HashMap<String, SupervisedIdentity>) {
    let (modules, pending) = stand_in_config(label, manifests);
    let daemon = start_real_daemon_with_options_modules_and_operator_script(
        label,
        true,
        true,
        json!({}),
        &[],
        registry,
        true,
        |store, _| seed(store),
        modules,
        operator_script,
        worktree_root,
        updates_in_place,
    )
    .await;
    let identities = stand_in_identities(pending, || daemon.daemon_log()).await;
    (daemon, identities)
}

type PendingStandIns = Vec<(String, PathBuf, PathBuf)>;

fn stand_in_config(label: &str, manifests: &[ModuleManifest]) -> (Value, PendingStandIns) {
    let test_binary = prefrontal_test_support::current_test_exe().unwrap();
    let mut modules = json!({});
    let mut pending = Vec::new();
    for manifest in manifests {
        let module_id = manifest.module_id.clone();
        let root = unique_temp_dir(&format!("{label}-{module_id}"));
        std::fs::create_dir_all(&root).unwrap();
        let printed = root.join("manifest.json");
        std::fs::write(
            &printed,
            serde_json::to_vec(&json!({"manifest": manifest, "operation_kinds": []})).unwrap(),
        )
        .unwrap();
        // The supervisor inspects a module manifest before launching the libtest helper.
        let wrapper = prefrontal_test_support::write_fake_tool(
            &root,
            "helper.sh",
            b"#!/bin/sh\nif [ \"$1\" = \"--print-manifest\" ]; then\n  cat \"$STAND_IN_MANIFEST\"\nelse\n  exec \"$STAND_IN_TEST_BINARY\" --ignored --exact common::host_rig::supervised_stand_in_identity_host --nocapture\nfi\n",
        )
        .unwrap();
        let nonce_file = root.join("nonce");
        modules[&module_id] = json!({"program": wrapper, "reserved": true, "args": [],
            "env": {"STAND_IN_NONCE_FILE": nonce_file, "STAND_IN_MANIFEST": printed,
                "STAND_IN_TEST_BINARY": test_binary}});
        pending.push((module_id, root, nonce_file));
    }
    (modules, pending)
}

async fn stand_in_identities(
    pending: PendingStandIns,
    daemon_log: impl Fn() -> String,
) -> HashMap<String, SupervisedIdentity> {
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    let mut identities = HashMap::new();
    for (module_id, root, nonce_file) in pending {
        let nonce = loop {
            if let Ok(nonce) = std::fs::read_to_string(&nonce_file) {
                if !nonce.is_empty() {
                    break nonce;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "supervised {module_id} stand-in did not publish its nonce\n{}",
                daemon_log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        identities.insert(module_id, SupervisedIdentity { nonce, root });
    }
    identities
}

/// Connect as the supervised module `manifest` names: HELLO with the nonce the
/// daemon issued to its launched helper. The returned stream then carries that
/// module's binds and requests.
pub async fn hello_supervised_stand_in(
    connection_file: &Path,
    manifest: ModuleManifest,
    nonce: &str,
) -> TcpStream {
    let module_id = manifest.module_id.clone();
    let mut stream = connect_consumer(connection_file).await;
    let hello = ModuleHelloBody {
        module_capabilities: None,
        resume_token: None,
        manifest,
        protocol_ver: PROTOCOL_VERSION,
        control_ops: None,
        launch_nonce: Some(nonce.to_owned()),
    };
    write_frame(
        &mut stream,
        &Frame::build(
            FrameType::Hello,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            serde_json::to_vec(&hello).unwrap(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let ack = super::read_frame_timeout(&mut stream, &format!("{module_id} HELLO")).await;
    assert_eq!(
        ack.header.ty,
        FrameType::HelloAck,
        "{module_id} HELLO refused: {}",
        String::from_utf8_lossy(&ack.body)
    );
    stream
}

/// The one record core seals pushes with when the vault doesn't list its keys.
pub const PUSH_SENDER_RECORD: &str = "kem:mac-push:1";

/// The lab `mac_sender` key of the cross-language push corpus (commons
/// `test-vectors/push-sealed-payload.json`, vendored byte-for-byte and
/// hash-pinned at `test-vectors/push-auth-v1/`): `(secret, public, key id)`.
/// Never a real key.
pub fn lab_push_sender_key() -> (Vec<u8>, Vec<u8>, String) {
    let corpus: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/push-auth-v1/push-sealed-payload.json"
    ))
    .unwrap();
    let key = &corpus["keys"]["mac_sender"];
    let bytes = |field: &str| -> Vec<u8> {
        let text = key[field].as_str().unwrap();
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
            .collect()
    };
    (
        bytes("sk_hex"),
        bytes("pk_hex"),
        key["key_id_hex"].as_str().unwrap().to_owned(),
    )
}

/// The vault (Claustrum) stand-in's manifest: the two operations core's push
/// sealing calls.
pub fn vault_stand_in_manifest() -> ModuleManifest {
    let op = |name: &str, kind| ManagementOperation {
        name: name.into(),
        kind,
        description: None,
    };
    ModuleManifest::builder("claustrum", "0.0.0")
        .trust_tier(Some(TrustTier::FirstParty))
        .protocol_ver(PROTOCOL_VERSION)
        .provides(vec![ProviderRole::ManagementSurface {
            operations: vec![
                op("credential.public_key", ManagementOperationKind::Query),
                op("credential.seal", ManagementOperationKind::Mutate),
            ],
            config_schema: json!({"type": "object"}),
            observability: vec![],
            identity_scope: vec![],
            concurrency: Concurrency::ModuleManaged,
        }])
        .build()
}

/// Every request the vault stand-in received, with the principal the daemon
/// bound its route for.
pub type VaultRequests = Arc<Mutex<Vec<(Value, Option<subc_protocol::Principal>)>>>;

/// Serve the vault's wire as the supervised `claustrum` module: HELLO with its
/// launch nonce, then answer `credential.public_key` and `credential.seal` for
/// [`PUSH_SENDER_RECORD`] holding [`lab_push_sender_key`]. The seal is a real
/// HPKE Auth-mode seal, and a request whose info or associated data is not the
/// v2 push envelope's is refused, as the vault refuses it. Any other record or
/// operation is answered `not_found`.
pub async fn spawn_vault_stand_in(
    connection_file: &Path,
    nonce: &str,
) -> (oneshot::Sender<()>, VaultRequests) {
    use base64::Engine as _;
    let mut stream =
        hello_supervised_stand_in(connection_file, vault_stand_in_manifest(), nonce).await;
    let requests = VaultRequests::default();
    let recorded = Arc::clone(&requests);
    let (secret, public, key_id) = lab_push_sender_key();
    let (stop, mut stopped) = oneshot::channel();
    tokio::spawn(async move {
        let mut principals = HashMap::new();
        loop {
            let frame = tokio::select! {
                _ = &mut stopped => return,
                frame = read_frame(&mut stream) => match frame.unwrap() { Some(frame) => frame, None => return },
            };
            let (ty, reply) = match frame.header.ty {
                FrameType::Ping => (FrameType::Pong, None),
                FrameType::Request if frame.header.channel == 0 => {
                    if let Ok(ModuleControlRequest::RouteBind {
                        route_channel,
                        epoch,
                        principal,
                        ..
                    }) = serde_json::from_slice(&frame.body)
                    {
                        principals.insert((route_channel, epoch), principal);
                    }
                    (
                        FrameType::Response,
                        Some(serde_json::to_value(ModuleControlResponse::RouteBindAck {}).unwrap()),
                    )
                }
                FrameType::Request => {
                    let request: Value = serde_json::from_slice(&frame.body).unwrap_or_default();
                    let principal = principals
                        .get(&(frame.header.channel, frame.header.epoch))
                        .cloned()
                        .flatten();
                    recorded.lock().unwrap().push((request.clone(), principal));
                    let params = &request["params"];
                    let refuse = |code: &str, message: &str| {
                        (
                            FrameType::Error,
                            Some(json!({"code": code, "message": message})),
                        )
                    };
                    if params["credential_id"] != PUSH_SENDER_RECORD {
                        refuse(
                            "not_found",
                            "the vault stand-in holds only the lab push sender key",
                        )
                    } else if request["method"] == "credential.public_key" {
                        let public_key_hex: String =
                            public.iter().map(|byte| format!("{byte:02x}")).collect();
                        (
                            FrameType::Response,
                            Some(json!({"result": {
                                "public_key_hex": public_key_hex,
                                "key_id": key_id,
                                "algorithm": "x25519",
                            }})),
                        )
                    } else if request["method"] == "credential.seal" {
                        let decode = |field: &str| {
                            base64::engine::general_purpose::STANDARD
                                .decode(params[field].as_str().unwrap_or_default())
                                .unwrap_or_default()
                        };
                        let mut envelope_aad = vec![cortexkit_push_seal::VERSION_AUTH];
                        envelope_aad
                            .extend_from_slice(&cortexkit_push_seal::sender_key_id(&public));
                        if decode("info_b64") != cortexkit_push_seal::AUTH_INFO
                            || decode("aad_b64") != envelope_aad
                        {
                            refuse("permanent", "info or aad is not the v2 push envelope's")
                        } else {
                            match cortexkit_push_seal::seal_auth(
                                &secret,
                                &public,
                                &decode("recipient_public_key_b64"),
                                &decode("plaintext_b64"),
                            ) {
                                // The envelope is `version || key id (8) || enc (32) || ciphertext`;
                                // the vault replies with enc and ciphertext and core frames them.
                                Ok(envelope) => (
                                    FrameType::Response,
                                    Some(json!({"result": {
                                        "enc_b64": base64::engine::general_purpose::STANDARD.encode(&envelope[9..41]),
                                        "ciphertext_b64": base64::engine::general_purpose::STANDARD.encode(&envelope[41..]),
                                        "key_id": key_id,
                                    }})),
                                ),
                                Err(error) => refuse("permanent", &format!("{error:?}")),
                            }
                        }
                    } else {
                        refuse(
                            "not_found",
                            "the vault stand-in serves only public_key and seal",
                        )
                    }
                }
                _ => continue,
            };
            let body = reply
                .map(|reply| serde_json::to_vec(&reply).unwrap())
                .unwrap_or_default();
            let response = Frame::build_with_version(
                frame.header.ver,
                ty,
                Flags::new(false, Priority::Passive, false),
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                body,
            )
            .unwrap();
            write_frame(&mut stream, &response).await.unwrap();
        }
    });
    (stop, requests)
}

/// A supervised nonce makes the mock's outgoing tool calls genuine Broca
/// carrier traffic. Merely writing broca into a bind identity cannot do so.
/// Returns the stand-in's scratch directory and the daemon `modules` entry that
/// supervises it as `broca`.
fn supervised_broca_identity_module(label: &str) -> (PathBuf, Value) {
    supervised_runner_identity_module(label, "broca")
}

fn supervised_runner_identity_module(label: &str, module: &str) -> (PathBuf, Value) {
    let root = unique_temp_dir(&format!("{label}-{module}"));
    let config = supervised_runner_config(&root, module);
    (root, json!({ (module): config }))
}

/// The launch nonce the daemon issued to a runner started from
/// [`supervised_runner_config`] at `root`; the test process presents it when it
/// registers as that runner.
pub async fn supervised_runner_nonce(root: &Path) -> String {
    let nonce_file = root.join("nonce");
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    loop {
        if let Ok(nonce) = std::fs::read_to_string(&nonce_file) {
            if !nonce.is_empty() {
                return nonce;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "supervised runner at {} did not publish its nonce",
            root.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub fn supervised_runner_config(root: &Path, module: &str) -> Value {
    std::fs::create_dir_all(&root).unwrap();
    let nonce_file = root.join("nonce");
    let manifest_file = root.join("manifest.json");
    std::fs::write(
        &manifest_file,
        json!({"manifest": llm_runner_manifest_for(module), "operation_kinds": []}).to_string(),
    )
    .unwrap();
    let helper = prefrontal_test_support::write_fake_tool(
        &root,
        "ckdev-scoped-broca-identity",
        b"#!/bin/sh\nif [ \"$1\" = \"--print-manifest\" ]; then\n  cat \"$BROCA_MANIFEST_FILE\"\nelse\n  exec \"$BROCA_TEST_BINARY\" --ignored --exact common::host_rig::supervised_broca_identity_host --nocapture\nfi\n",
    )
    .unwrap();
    let binary = prefrontal_test_support::current_test_exe().unwrap();
    json!({
        "program": helper, "reserved": true, "args": [],
        "env": {"BROCA_NONCE_FILE": nonce_file, "BROCA_MANIFEST_FILE": manifest_file, "BROCA_TEST_BINARY": binary},
    })
}

impl Rig {
    pub async fn start_with_projects_registry_and_runner_identity(
        label: &str,
        provider_id: &str,
        initial: HostState,
        initialize_project: impl FnOnce(&Path),
        module: &str,
        seed: impl FnOnce(&Path, &Path) -> Value,
    ) -> Rig {
        let (root, modules) = supervised_runner_identity_module(label, module);
        let project_root = unique_temp_dir(&format!("{label}-project"));
        std::fs::create_dir_all(&project_root).unwrap();
        initialize_project(&project_root);
        let project_root = project_root.canonicalize().unwrap();
        let mut installed = None;
        let daemon = start_real_daemon_with_options_modules_and_operator_script(
            label,
            true,
            false,
            json!({}),
            &[],
            ProjectsRegistryMode::Enabled,
            false,
            |store, _| installed = Some(seed(store, &project_root)),
            modules,
            Some("approve\napprove"),
            None,
            false,
        )
        .await;
        let project = spawn_single_root_entorhinal_with_packages(
            &daemon.connection_file,
            &project_root,
            installed,
        )
        .await;
        let rig = Self::from_daemon_with_project(
            label,
            provider_id,
            initial,
            daemon,
            project_root,
            Some(project),
        )
        .await;
        rig.with_supervised_broca_identity(root).await
    }

    /// A supervised nonce makes the mock's outgoing tool calls genuine Broca
    /// carrier traffic. Merely writing broca into a bind identity cannot do so.
    pub async fn start_with_broca_identity(
        label: &str,
        provider_id: &str,
        initial: HostState,
    ) -> Rig {
        Self::start_with_broca_identity_and_operator_script(label, provider_id, initial, None).await
    }

    pub async fn start_with_broca_identity_and_operator_script(
        label: &str,
        provider_id: &str,
        initial: HostState,
        operator_script: Option<&str>,
    ) -> Rig {
        let (root, modules) = supervised_broca_identity_module(label);
        let daemon = start_real_daemon_with_options_modules_and_operator_script(
            label,
            true,
            true,
            json!({}),
            &[],
            ProjectsRegistryMode::Disabled,
            true,
            |_, _| {},
            modules,
            operator_script,
            None,
            false,
        )
        .await;
        let rig = Self::from_daemon(label, provider_id, initial, daemon).await;
        rig.with_supervised_broca_identity(root).await
    }

    /// [`Rig::start_with_projects_registry_and_operator_script`] with Broca supervised
    /// by the daemon, as production runs it. Core reads Broca's availability from the
    /// daemon's `supervisor.list`: a Broca the daemon does not supervise reads as a
    /// runner outage, which pauses that worker's completion gate. Spawn the mock with
    /// [`spawn_llm_runner_provider_with_nonce`] and the rig's `broca_nonce`.
    pub async fn start_with_projects_registry_and_broca_identity(
        label: &str,
        provider_id: &str,
        initial: HostState,
        initialize_project: impl FnOnce(&Path),
        operator_script: Option<&str>,
        worktree_root: Option<&Path>,
    ) -> Rig {
        Self::start_with_projects_registry_and_broca_identity_env(
            label,
            provider_id,
            initial,
            initialize_project,
            operator_script,
            worktree_root,
            json!({}),
        )
        .await
    }

    pub async fn start_with_projects_registry_and_broca_identity_env(
        label: &str,
        provider_id: &str,
        initial: HostState,
        initialize_project: impl FnOnce(&Path),
        operator_script: Option<&str>,
        worktree_root: Option<&Path>,
        module_env: Value,
    ) -> Rig {
        let (root, modules) = supervised_broca_identity_module(label);
        let daemon = start_real_daemon_with_options_modules_and_operator_script(
            label,
            true,
            false,
            module_env,
            &[],
            ProjectsRegistryMode::Enabled,
            false,
            |_, _| {},
            modules,
            operator_script,
            worktree_root,
            false,
        )
        .await;
        let project_root = unique_temp_dir(&format!("{label}-project"));
        std::fs::create_dir_all(&project_root).unwrap();
        initialize_project(&project_root);
        let project = spawn_single_root_entorhinal(&daemon.connection_file, &project_root).await;
        let rig = Self::from_daemon_with_project(
            label,
            provider_id,
            initial,
            daemon,
            project_root,
            Some(project),
        )
        .await;
        rig.with_supervised_broca_identity(root).await
    }

    /// Wait for the supervised Broca stand-in to publish its launch nonce and keep its
    /// scratch directory alive for the rig's lifetime.
    async fn with_supervised_broca_identity(self, root: PathBuf) -> Rig {
        let nonce_file = root.join("nonce");
        let mut rig = self;
        let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
        let nonce = loop {
            if let Ok(nonce) = std::fs::read_to_string(&nonce_file) {
                if !nonce.is_empty() {
                    break nonce;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "supervised Broca did not publish its nonce"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        rig.broca_nonce = Some(nonce);
        rig._broca_identity = Some(BrocaIdentityLifetime(root));
        rig
    }

    pub async fn worker_tool_route_open(&mut self, session: &str, corr: u64) -> super::TestRoute {
        let store = self.core_store_path();
        super::broca_tool_route_open(
            &mut self.consumer,
            &store,
            self.broca_nonce
                .as_deref()
                .expect("supervised Broca fixture"),
            session,
            corr,
        )
        .await
    }
    /// Stand up the full rig with diagnostic-only operations enabled.
    pub async fn start(label: &str, provider_id: &str, initial: HostState) -> Rig {
        Self::start_with_diagnostics(label, provider_id, initial, true).await
    }

    /// Start with the registry enabled and a functional Entorhinal stand-in.
    /// Initialize the isolated git project before opening the management route:
    /// route admission needs both a capability provider and a project identity.
    pub async fn start_with_projects_registry(
        label: &str,
        provider_id: &str,
        initial: HostState,
        initialize_project: impl FnOnce(&Path),
    ) -> Rig {
        Self::start_with_projects_registry_and_operator_script(
            label,
            provider_id,
            initial,
            initialize_project,
            None,
            None,
        )
        .await
    }

    pub async fn start_with_projects_registry_and_operator_script(
        label: &str,
        provider_id: &str,
        initial: HostState,
        initialize_project: impl FnOnce(&Path),
        operator_script: Option<&str>,
        worktree_root: Option<&Path>,
    ) -> Rig {
        let daemon = start_real_daemon_with_options_modules_and_operator_script(
            label,
            true,
            false,
            json!({}),
            &[],
            ProjectsRegistryMode::Enabled,
            false,
            |_, _| {},
            json!({}),
            operator_script,
            worktree_root,
            false,
        )
        .await;
        let project_root = unique_temp_dir(&format!("{label}-project"));
        std::fs::create_dir_all(&project_root).unwrap();
        initialize_project(&project_root);
        let project = spawn_single_root_entorhinal(&daemon.connection_file, &project_root).await;
        Self::from_daemon_with_project(
            label,
            provider_id,
            initial,
            daemon,
            project_root,
            Some(project),
        )
        .await
    }

    /// Start with the project registry enabled and return the provider stand-ins'
    /// supervised identities as well as the rig.
    pub async fn start_with_projects_registry_and_stand_ins(
        label: &str,
        provider_id: &str,
        initial: HostState,
        initialize_project: impl FnOnce(&Path),
        manifests: &[ModuleManifest],
        operator_script: Option<&str>,
        worktree_root: Option<&Path>,
    ) -> (Rig, HashMap<String, SupervisedIdentity>) {
        Self::start_with_projects_registry_stand_ins_and_packages(
            label,
            provider_id,
            initial,
            initialize_project,
            manifests,
            operator_script,
            worktree_root,
            |_| None,
            false,
        )
        .await
    }

    /// [`Rig::start_with_projects_registry_and_stand_ins`] on a computer with
    /// catalog packages installed. `install` gets the path of core's store before
    /// core opens it, writes the packages' files beside it, and returns the
    /// install generation that names them (see
    /// [`spawn_single_root_entorhinal_with_packages`]). With `updates_in_place` the
    /// daemon can take an update in place; see [`RealDaemon::replace_in_place`].
    pub async fn start_with_projects_registry_stand_ins_and_packages(
        label: &str,
        provider_id: &str,
        initial: HostState,
        initialize_project: impl FnOnce(&Path),
        manifests: &[ModuleManifest],
        operator_script: Option<&str>,
        worktree_root: Option<&Path>,
        install: impl FnOnce(&Path) -> Option<Value>,
        updates_in_place: bool,
    ) -> (Rig, HashMap<String, SupervisedIdentity>) {
        let mut install_generation = None;
        let (daemon, identities) = start_core_daemon_with_stand_ins(
            label,
            manifests,
            ProjectsRegistryMode::Enabled,
            operator_script,
            worktree_root,
            |store| install_generation = install(store),
            updates_in_place,
        )
        .await;
        let project_root = unique_temp_dir(&format!("{label}-project"));
        std::fs::create_dir_all(&project_root).unwrap();
        initialize_project(&project_root);
        let project = spawn_single_root_entorhinal_with_packages(
            &daemon.connection_file,
            &project_root,
            install_generation,
        )
        .await;
        let rig = Self::from_daemon_with_project(
            label,
            provider_id,
            initial,
            daemon,
            project_root,
            Some(project),
        )
        .await;
        (rig, identities)
    }

    /// Stand up the full rig with diagnostic-only operations explicitly enabled or disabled.
    pub async fn start_with_diagnostics(
        label: &str,
        provider_id: &str,
        initial: HostState,
        diagnostics_enabled: bool,
    ) -> Rig {
        let daemon = start_real_daemon_with_diagnostics(label, diagnostics_enabled).await;
        Self::from_daemon(label, provider_id, initial, daemon).await
    }

    pub async fn start_capturing_logs(label: &str, provider_id: &str, initial: HostState) -> Rig {
        let daemon = start_real_daemon_capturing_logs(label).await;
        Self::from_daemon(label, provider_id, initial, daemon).await
    }

    pub async fn start_with_store_seed(
        label: &str,
        provider_id: &str,
        initial: HostState,
        seed: impl FnOnce(&Path, &Path),
    ) -> Rig {
        let daemon = start_real_daemon_with_store_seed(label, seed).await;
        Self::from_daemon(label, provider_id, initial, daemon).await
    }

    pub async fn start_with_store_seed_and_operator_script(
        label: &str,
        provider_id: &str,
        initial: HostState,
        seed: impl FnOnce(&Path, &Path),
        operator_script: &str,
    ) -> Rig {
        let daemon = start_real_daemon_with_options_modules_and_operator_script(
            label,
            true,
            true,
            json!({}),
            &[],
            ProjectsRegistryMode::Disabled,
            false,
            seed,
            json!({}),
            Some(operator_script),
            None,
            false,
        )
        .await;
        Self::from_daemon(label, provider_id, initial, daemon).await
    }

    async fn from_daemon(
        label: &str,
        provider_id: &str,
        initial: HostState,
        daemon: RealDaemon,
    ) -> Rig {
        let project_root = unique_temp_dir(&format!("{label}-project"));
        std::fs::create_dir_all(&project_root).unwrap();
        Self::from_daemon_with_project(label, provider_id, initial, daemon, project_root, None)
            .await
    }

    async fn from_daemon_with_project(
        _label: &str,
        provider_id: &str,
        initial: HostState,
        daemon: RealDaemon,
        project_root: PathBuf,
        single_root_project: Option<(oneshot::Sender<()>, EntorhinalRequests)>,
    ) -> Rig {
        // The daemon canonicalizes a bound origin before stamping callerDirectory.
        // Providers and room member routes must use that same spelling on macOS,
        // where /var and /private/var can name the same scratch directory.
        let project_root = project_root.canonicalize().unwrap();
        super::head_runner::set_project_root(daemon.rig_dir(), &project_root);
        let host = Arc::new(Mutex::new(initial));
        let host_module_id = format!("prefrontal-host:{provider_id}");
        let stop =
            spawn_host_provider(&daemon.connection_file, host_module_id, Arc::clone(&host)).await;

        let mut consumer = connect_consumer(&daemon.connection_file).await;
        wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
        if single_root_project.is_some() {
            wait_for_catalog(&mut consumer, "entorhinal", SETUP_TIMEOUT).await;
        }
        // The daemon refuses routes to core until core says that it is ready, and
        // the catalog wait above has seen that. A loaded host can still time out
        // the first bind or restart the module, so
        // retry only startup errors within one setup deadline: a module that
        // never starts still fails the test.
        // A status request proves core is serving before testing operation deadlines.
        let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
        let mut corr = 900;
        let route = loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "core did not become ready within {SETUP_TIMEOUT:?}\n{}",
                daemon.module_stderr_log()
            );
            let reply = control_rpc_waiting(
                &mut consumer,
                corr,
                json_route_open_with_identity("prefrontal-core-e2e", super::ROUTE_SESSION),
                remaining,
            )
            .await;
            let value: Value = serde_json::from_slice(&reply.body).unwrap();
            if reply.header.ty == FrameType::Response {
                break TestRoute {
                    channel: value["route_channel"].as_u64().unwrap() as u16,
                    epoch: value["route_epoch"].as_u64().unwrap() as u32,
                };
            }
            assert!(
                super::retryable_setup_bind(reply.header.ty, &value),
                "startup route.open failed: {value}\n{}",
                daemon.module_stderr_log()
            );
            eprintln!("core startup route not ready yet: {value}");
            corr += 1;
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let status = work_op(&mut consumer, route, corr + 1, "manager.status", json!({})).await;
        assert!(status["requests"].is_object(), "core not serving: {status}");

        Rig {
            daemon,
            consumer,
            route,
            host,
            project_root,
            provider_id: provider_id.to_string(),
            _provider_stop: stop,
            single_root_project,
            seq: 100,
            broca_nonce: None,
            operator_route: None,
            _broca_identity: None,
            auxiliary_providers: Vec::new(),
        }
    }

    /// Disconnect the current host bridge while keeping core and its phone route alive.
    pub fn stop_host_provider(&mut self) {
        let (replacement, _) = oneshot::channel();
        let previous = std::mem::replace(&mut self._provider_stop, replacement);
        let _ = previous.send(());
    }

    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    /// Take the Entorhinal registry lifetime handle and request log established
    /// by [`Self::start_with_projects_registry`]. Dropping the sender stops the
    /// registry server, so retain it until the test ends. Registry mode stays
    /// fixed at construction; this method does not push configuration.
    pub async fn register_single_root_project(
        &mut self,
    ) -> (oneshot::Sender<()>, EntorhinalRequests) {
        self.single_root_project
            .take()
            .expect("start the rig with projects registry enabled")
    }

    /// Drive a `manager.*` op on the route, returning its `result`.
    pub async fn op(&mut self, method: &str, params: Value) -> Value {
        if method == "manager.launch" {
            if let Some(parent) = params["parentSessionId"]
                .as_str()
                .or_else(|| params["parentSessionID"].as_str())
            {
                super::ensure_head(
                    &self.core_store_path(),
                    "opencode",
                    parent.strip_prefix("opencode:").unwrap_or(parent),
                );
            }
        }
        if method == "athena.consult" {
            // A consult's completion notice goes to its caller's head. Core records
            // the caller as the session the request is attested as (this route's
            // session, or the head route's) and the params name one too; register
            // a head for each unless one already lives there, as one does in
            // production for the head a consult is fired from.
            let store = self.core_store_path();
            if !super::requires_head_route(method) {
                super::ensure_head(&store, "opencode", super::ROUTE_SESSION);
            }
            if let Some(caller) = params["callerSession"]
                .as_str()
                .filter(|caller| !caller.is_empty())
            {
                super::ensure_head(&store, "opencode", caller);
            }
        }
        if super::requires_head_route(method) {
            let session = super::head_caller_session(&params).to_owned();
            return self.op_as("opencode", &session, method, params).await;
        }
        if work_control_op(method) {
            return self.op_as_operator(method, params).await;
        }
        let seq = self.next_seq();
        super::work_op(&mut self.consumer, self.route, seq, method, params).await
    }

    /// The operator app's route (the daemon-stamped desktop app), opened once.
    async fn operator_route(&mut self) -> super::TestRoute {
        if let Some(route) = self.operator_route {
            return route;
        }
        let seq = self.next_seq();
        let route = super::route_open_with_identity(
            &mut self.consumer,
            seq,
            super::OPERATOR_APP_HARNESS,
            super::ROUTE_SESSION,
        )
        .await;
        self.operator_route = Some(route);
        route
    }

    /// Call `method` as the operator app, for methods a head can also call.
    pub async fn op_as_operator(&mut self, method: &str, params: Value) -> Value {
        let route = self.operator_route().await;
        let seq = self.next_seq();
        super::work_op(&mut self.consumer, route, seq, method, params).await
    }

    pub async fn head_tool(&mut self, session: &str, name: &str, args: Value) -> Value {
        let store = self.core_store_path();
        super::ensure_head(&store, "opencode", session);
        let corr = self.next_seq();
        let route =
            super::head_tool_route_open(&mut self.consumer, &store, corr, "opencode", session)
                .await;
        let corr = self.next_seq();
        super::head_tool_call(
            &mut self.consumer,
            route,
            corr,
            name,
            &format!("e2e-{corr}"),
            args,
        )
        .await
    }

    pub async fn launch_work(
        &mut self,
        session: &str,
        prompt: &str,
        title: &str,
    ) -> super::head_runner::WorkLaunch {
        let reply = self
            .head_tool(
                session,
                "work",
                json!({"action":"run", "prompt":prompt, "title":title, "iq":50, "eq":50}),
            )
            .await;
        super::head_runner::WorkLaunch::from_tool_reply(reply)
    }

    /// The session core recorded as `consult_id`'s caller: where its completion
    /// notice is delivered.
    pub fn consult_caller_session(&self, consult_id: &str) -> String {
        rusqlite::Connection::open(self.core_store_path())
            .unwrap()
            .query_row(
                "SELECT caller_session FROM consult WHERE consult_id=?1",
                [consult_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .unwrap()
            .unwrap_or_else(|| panic!("consult {consult_id} records no caller session"))
    }

    /// Cancel a worker's question in the store file, as core does when the worker
    /// stops waiting for it.
    pub fn cancel_ask(&self, request_id: &str) {
        let conn = rusqlite::Connection::open(self.core_store_path()).unwrap();
        conn.busy_timeout(Duration::from_secs(5)).unwrap();
        let canceled = conn
            .execute(
                "UPDATE ask_requests SET canceled_at=77, resolution_at=77
                 WHERE request_id=?1 AND consumed_at IS NULL AND canceled_at IS NULL",
                [request_id],
            )
            .unwrap();
        assert_eq!(canceled, 1, "{request_id} is not open");
    }

    /// Drive an op on a fresh management route bound as `harness`/`session`, for
    /// ops whose authority is the caller's own transport identity (for example
    /// `agent.create`, which admits only the session its residence names).
    pub async fn op_as(
        &mut self,
        harness: &str,
        session: &str,
        method: &str,
        params: Value,
    ) -> Value {
        let open_corr = self.next_seq();
        let route = if super::requires_head_route(method) {
            let store = self.core_store_path();
            super::ensure_head(&store, harness, session);
            super::head_route_open(&mut self.consumer, &store, open_corr, harness, session).await
        } else {
            super::route_open_with_identity(&mut self.consumer, open_corr, harness, session).await
        };
        let seq = self.next_seq();
        super::work_op(&mut self.consumer, route, seq, method, params).await
    }

    /// Like `op_as`, but preserve a refusal from the caller's own route.
    pub async fn try_op_as(
        &mut self,
        harness: &str,
        session: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, Value> {
        let open_corr = self.next_seq();
        let route = if super::requires_head_route(method) {
            let store = self.core_store_path();
            super::ensure_head(&store, harness, session);
            super::head_route_open(&mut self.consumer, &store, open_corr, harness, session).await
        } else {
            super::route_open_with_identity(&mut self.consumer, open_corr, harness, session).await
        };
        let seq = self.next_seq();
        super::try_raw_route_request(
            &mut self.consumer,
            route,
            seq,
            json!({ "method": method, "params": params }),
        )
        .await
        .map(|envelope| envelope["result"].clone())
    }

    /// Drive an op that is ALLOWED to error (e.g. a diagnostic gate_eval propagating a host read
    /// failure). Returns `Ok(result)` or `Err(error-body)` instead of panicking on an Error frame.
    pub async fn try_op(&mut self, method: &str, params: Value) -> Result<Value, Value> {
        if super::requires_head_route(method) {
            let session = super::head_caller_session(&params).to_owned();
            return self.try_op_as("opencode", &session, method, params).await;
        }
        let route = if work_control_op(method) {
            self.operator_route().await
        } else {
            self.route
        };
        let seq = self.next_seq();
        let body = json!({ "method": method, "params": params });
        super::try_raw_route_request(&mut self.consumer, route, seq, body)
            .await
            .map(|env| env["result"].clone())
    }

    /// Bind the fixture agent to its host session before sending head actions.
    pub async fn register_head(&mut self, harness: &str, session: &str, params: Value) -> Value {
        assert_eq!(params["residence"]["harness"], harness);
        assert_eq!(params["residence"]["address_json"]["session"], session);
        super::register_head(&self.core_store_path(), params)
    }

    /// Launch a task → running (binds the host session). Returns the launch result.
    pub async fn launch(&mut self, task_id: &str, parent: &str) -> Value {
        let dir = self.project_root.to_string_lossy().to_string();
        let provider = self.provider_id.clone();
        self.op(
            "manager.launch",
            json!({
                "backgroundTaskId": task_id,
                "providerId": provider,
                "parentSessionId": parent,
                "agent": "explore",
                "directory": dir,
                "createToken": format!("ct_{task_id}"),
            }),
        )
        .await
    }

    /// Launch and WAIT for `running`. Launch returns early (state `starting`; the prompt
    /// tail is spawned), so tests needing the old "launched means running" invariant poll
    /// `manager.get_task` here. Panics if the task goes terminal or 10s elapse. Returns the
    /// final get_task record (carries `sessionId` + `taskState`).
    pub async fn launch_running(&mut self, task_id: &str, parent: &str) -> Value {
        let launched = self.launch(task_id, parent).await;
        assert_eq!(launched["ok"], json!(true), "launch accepted: {launched}");
        self.launch_wait_running(task_id).await
    }

    /// Poll `manager.get_task` until an ALREADY-LAUNCHED task reaches `running` (the wait half of
    /// `launch_running`, for callers that issue their own launch op with extra params).
    /// This waits for a state, it does not measure launch speed (the launch-budget tests do
    /// that), so the deadline is generous: on a loaded shared runner a launch can take well
    /// over ten seconds to reach `running`.
    pub async fn launch_wait_running(&mut self, task_id: &str) -> Value {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let task = self
                .op("manager.get_task", json!({ "backgroundTaskId": task_id }))
                .await;
            let state = task["taskState"].as_str().unwrap_or_default().to_string();
            if state == "running" {
                return task;
            }
            assert!(
                !matches!(
                    state.as_str(),
                    "error" | "cancelled" | "completed" | "interrupt"
                ),
                "task {task_id} went terminal ({state}) while waiting for running: {task}"
            );
            assert!(
                std::time::Instant::now() < deadline,
                "task {task_id} did not reach running in 60s (last state {state})"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// Run one full sweep (status sweep + all drains: stall, breaker, renudge, unreadable).
    pub async fn sweep(&mut self) -> Value {
        self.op("manager.run_sweep", json!({})).await
    }

    /// Drive the completion gate for a session (bypasses the wall-clock maturity gate).
    pub async fn gate(&mut self, session_id: &str) -> Value {
        let provider = self.provider_id.clone();
        self.op(
            "manager.gate_eval",
            json!({ "sessionId": session_id, "providerId": provider }),
        )
        .await
    }

    /// Read a task's current persisted state.
    pub async fn task_state(&mut self, task_id: &str) -> Value {
        self.op("manager.task_state", json!({ "backgroundTaskId": task_id }))
            .await
    }

    /// Read the manager observable status.
    pub async fn status(&mut self) -> Value {
        self.op("manager.status", json!({})).await
    }

    /// Mutate the shared host state.
    pub fn with_host<F: FnOnce(&mut HostState)>(&self, f: F) {
        f(&mut self.host.lock().unwrap())
    }

    /// Snapshot a host counter / field.
    pub fn host_get<T, F: FnOnce(&HostState) -> T>(&self, f: F) -> T {
        f(&self.host.lock().unwrap())
    }

    /// Path to the daemon's SQLite database. Some end-to-end tests write fault-injection data
    /// directly into this file, then verify behavior only through the daemon's external API.
    pub fn core_store_path(&self) -> PathBuf {
        self.daemon
            .rig
            .join("data/cortexkit")
            .join(MODULE_ID)
            .join("store.db")
    }

    /// The daemon's stderr plus the module's own stderr. Since subconscious c97d3473
    /// (fleet logging) the daemon no longer forwards a supervised child's stderr to its
    /// own stderr: it writes it to `<data home>/cortexkit/run/logs/<module_id>.stderr.log`,
    /// which this rig pins under its own data home. Module `eprintln!` lines live there.
    pub fn captured_logs(&self) -> String {
        let Some(daemon_log) = self.daemon.log_path.as_ref() else {
            return String::new();
        };
        let module_capture = self
            .daemon
            .rig
            .join("data/cortexkit/run/logs")
            .join(format!("{MODULE_ID}.stderr.log"));
        let mut logs = std::fs::read_to_string(daemon_log).unwrap_or_default();
        logs.push_str(&std::fs::read_to_string(module_capture).unwrap_or_default());
        logs
    }
}
