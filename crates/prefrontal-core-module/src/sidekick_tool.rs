//! The `sidekick` tool core serves through its tool-provider role, to heads
//! (relayed by `HeadTools::serve`) and to Broca workers.
//!
//! Timing and delivery belong to core. A call waits in the foreground for at
//! most [`FOREGROUND_WAIT`]; if the work has not finished by then, core records
//! the request as running in the background, replies `pending` with the request
//! id, and lets the work continue. The owner's awaited-work inbox delivers the
//! answer unless the owner claims it first with `work(action="wait")`.
//! `background: true` replies `pending` at once.
//!
//! The work itself runs on a [`SidekickEngine`], whose inputs and outputs are
//! the lane engine's (`sidekick::lanes`). The foreground hand-back does not
//! stop the engine.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use serde_json::{json, Value};

use super::sidekick_detach::{DetachedResult, RUNNER_ERROR_CODE};
use super::ManagerRuntime;
use crate::sidekick::lanes::{LaneRequest, LeadOutcome};
use crate::sidekick::FOREGROUND_WAIT;

#[path = "sidekick_module_call.rs"]
pub(super) mod module_call;
use module_call::{Keepalive, ModuleResearch};
#[path = "sidekick_review_inputs.rs"]
pub(super) mod review_inputs;
use review_inputs::ReviewInputs;

pub(super) const COMPLETION_WAIT: Duration = Duration::from_secs(5);

/// Bounded stage breadcrumbs go to stderr directly: they are progress, not warnings,
/// and core's tracing subscriber writes only WARN and above.
pub struct SidekickProgress {
    request_id: String,
    caller: String,
    started: tokio::time::Instant,
    seen: Mutex<std::collections::HashSet<(&'static str, String)>>,
}

impl SidekickProgress {
    pub fn new(request_id: &str, caller: &str) -> Arc<Self> {
        Arc::new(Self {
            request_id: request_id.into(),
            caller: caller.into(),
            started: tokio::time::Instant::now(),
            seen: Mutex::default(),
        })
    }

    pub(super) fn stage(&self, stage: &'static str, session: &str, scope: &str, detail: &str) {
        if let Some(line) = self.line(stage, session, scope, detail) {
            eprintln!("{line}");
        }
    }

    pub(super) fn failed_stage(
        &self,
        stage: &'static str,
        session: &str,
        scope: &str,
        detail: &str,
    ) {
        // A successful sibling lane or earlier turn must not hide a later failure.
        eprintln!("{}", self.format_line(stage, session, scope, detail));
    }

    fn line(
        &self,
        stage: &'static str,
        session: &str,
        scope: &str,
        detail: &str,
    ) -> Option<String> {
        if !self
            .seen
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((stage, scope.into()))
        {
            return None;
        }
        Some(self.format_line(stage, session, scope, detail))
    }

    fn format_line(&self, stage: &str, session: &str, scope: &str, detail: &str) -> String {
        format!(
            "[{PREFRONTAL_MODULE_ID}] sidekick stage={stage} request={} session={session} elapsed_ms={} scope={scope} {detail}",
            self.request_id, self.started.elapsed().as_millis(),
        )
    }

    pub(super) fn caller_stage(&self, stage: &'static str, detail: &str) {
        self.stage(stage, &self.caller, "request", detail);
    }

    pub(super) fn wait<'a, T: Send + 'a>(
        &'a self,
        code: &'static str,
        session: &'a str,
        deadline: tokio::time::Instant,
        future: impl Future<Output = T> + Send + 'a,
    ) -> std::pin::Pin<
        Box<dyn Future<Output = Result<T, crate::sidekick::lanes::StageError>> + Send + 'a>,
    > {
        // Tool handlers can await another session's turn. Heap-allocate at the
        // boundary so nested timeout/select wrappers do not multiply its stack size.
        let future = Box::pin(future);
        Box::pin(async move {
            tokio::time::timeout_at(deadline, future)
                .await
                .map_err(|_| {
                    let error = crate::sidekick::lanes::StageError {
                        detail: None,
                        code: code.into(),
                        message: format!(
                            "sidekick request {} session {session}: {code}",
                            self.request_id
                        ),
                        transient: None,
                    };
                    self.stage(
                        code,
                        session,
                        session,
                        &super::sidekick_lanes_runtime::stage_failure(&error),
                    );
                    error
                })
        })
    }
}

struct RequestFinished(Arc<SidekickProgress>);

impl Drop for RequestFinished {
    fn drop(&mut self) {
        self.0.caller_stage("request_finished", "");
    }
}

/// One call as an engine runs it.
pub struct SidekickCall {
    /// The call's request id (`sk_<hex>` for heads, `sk_worker_<uuid>` for
    /// workers), which also keys its recorded trace.
    pub request_id: String,
    /// The request and the caller's directory.
    pub request: LaneRequest,
    /// The transport caller session the call is registered under.
    pub caller_session: String,
    /// Becomes `true` when the call is cancelled (`work` cancel, a stop of the
    /// calling head's turn, or a wire Cancel of the tool call). An engine stops
    /// every session it runs when it fires; dropping its future must too.
    pub cancellation: tokio::sync::watch::Receiver<bool>,
    pub progress: Arc<SidekickProgress>,
    pub(crate) module: Option<ModuleResearch>,
    pub(crate) review_inputs: ReviewInputs,
}

/// What answers a sidekick call.
#[async_trait]
pub trait SidekickEngine: Send + Sync {
    async fn run(&self, call: SidekickCall) -> LeadOutcome;
}

/// Who called, as attested by the route and verified against core's sessions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SidekickCallerKind {
    Head,
    Worker,
    Module {
        module_id: String,
        project_id: Option<String>,
        placement: prefrontal_core::manager::substrate::WorkerPlacement,
        default_root: Option<PathBuf>,
    },
}

/// The transport facts of one call. None of them comes from the tool's
/// arguments.
#[derive(Debug, Clone)]
pub struct SidekickToolCaller {
    pub kind: SidekickCallerKind,
    /// Confirmed project from the caller's route, if it has one.
    pub attribution_project_id: Option<String>,
    /// For a head, the session the head relay names as `callerSession`; for a
    /// worker Broca runs, its route session with Broca's wrapping removed.
    /// For a worker session another module started (such as Magic Context's
    /// maintenance sessions), keep the session id the hosting runner bound as-is.
    pub session: String,
    pub harness: String,
    /// The calling session's own directory: the head's session directory when
    /// the relay carried one, otherwise the route's origin path.
    pub directory: PathBuf,
    /// The route's checkout, separate from a head's per-call research directory.
    /// A stored worker worktree takes precedence when available.
    pub checkout: Option<PathBuf>,
    /// The relay key of a head's call, which a stop of the head's turn uses
    /// to find and cancel the request.
    pub call_key: Option<String>,
    /// For a worker Broca runs, Broca's identity for this dispatch. Core records
    /// the call under it when admitting it, so an interrupted run can be told
    /// what became of the call and a repeated dispatch does not start the
    /// research twice.
    pub worker_call: Option<WorkerCallIdentity>,
}

/// Broca's identity for one dispatch of a worker's tool call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerCallIdentity {
    /// Broca's key for the dispatch, the same on every repeat of it.
    pub call_key: String,
    /// The model's id for the tool call, which Broca names when a run is
    /// interrupted with the call in doubt.
    pub tool_call_id: Option<String>,
}

/// The tool's reply.
#[derive(Debug, Clone, PartialEq)]
pub enum SidekickToolReply {
    /// The rendered answer.
    Completed(String),
    /// The work continues in the background. `text` is the plain sentence the
    /// caller reads; `handle` is the same request for programs (`status`,
    /// `requestId`) and travels as `structuredContent`, never
    /// in the text.
    Pending {
        text: String,
        handle: Value,
    },
    /// The call failed; the text names the cause.
    Error(String),
    Refused {
        code: String,
        text: String,
        details: Value,
    },
    Module {
        reply: Box<Self>,
        usage: Value,
    },
}

/// The `errorCode` of an error reply whose text does not start with one.
pub const SIDEKICK_ERROR_CODE: &str = "sidekick_failed";

/// The `errorCode` for an error whose text is `text`. Several sidekick error
/// texts start with their code (`turn_stopped: the calling head's turn
/// stopped`); that snake_case prefix is the code. Any other text gets
/// [`SIDEKICK_ERROR_CODE`].
pub fn error_code(text: &str) -> &str {
    crate::tool_result_pages::text_code(text).unwrap_or(SIDEKICK_ERROR_CODE)
}

/// Old sessions still hold the previous schema. Check its removed key before
/// strict decoding so a mixed old/new call gets the same actionable refusal.
fn decode_arguments(
    arguments: Value,
    directory: &std::path::Path,
) -> Result<crate::worker_tools::SidekickArgs, String> {
    if arguments.get("request").is_some() {
        return Err(crate::sidekick::lanes::REQUEST_FORM_REMOVED.into());
    }
    let args = serde_json::from_value(arguments).map_err(|error| {
        format!(
            "invalid_tasks: {error}. {}",
            crate::sidekick::lanes::TASK_FORMS
        )
    })?;
    let home = prefrontal_base::user_home();
    if let Some(reason) =
        crate::sidekick::lanes::caller_directory_refusal(directory, home.as_deref())
    {
        return Err(reason);
    }
    Ok(args)
}

pub(super) enum WorkerSidekickRepeat {
    Reply(SidekickToolReply),
    Wait(tokio::sync::watch::Receiver<()>),
}

impl SidekickToolReply {
    fn catalog_refusal(error: crate::persona::wire::WireError) -> Self {
        let mut details = error.details;
        if !details.is_object() {
            details = json!({});
        }
        details["code"] = json!(error.code);
        details["retryable"] = json!(error.retryable);
        Self::Refused {
            code: error.code.into(),
            text: error.message,
            details,
        }
    }

    /// The tool result body a provider call returns: plain text in
    /// `content`, the pending request's fields in `structuredContent`, and an
    /// `errorCode` on every error, as the `tool-result/v1` result format names
    /// them. Every route gets this same body.
    pub fn to_tool_result(&self) -> Value {
        let result = match self {
            Self::Completed(text) => {
                json!({"content":[{"type":"text","text":text}],"isError":false})
            }
            Self::Pending { text, handle } => json!({
                "content":[{"type":"text","text":text}],
                "structuredContent": handle,
                "isError": false,
            }),
            Self::Error(text) => {
                crate::tool_result_pages::result(text.clone(), Some(error_code(text)), None)
            }
            Self::Refused {
                code,
                text,
                details,
            } => {
                let mut result = crate::tool_result_pages::result(text.clone(), Some(code), None);
                result["structuredContent"] = details.clone();
                result
            }
            Self::Module { reply, usage } => {
                let mut body = reply.to_tool_result();
                body["structuredContent"]["usage"] = usage.clone();
                if !crate::tool_result_pages::fits_result(
                    &body,
                    crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES,
                ) {
                    body = crate::tool_result_pages::result(
                        "The answer is too large to return in one reply. Narrow the tasks or split them across calls.".into(),
                        Some("sidekick_result_too_large"),
                        None,
                    );
                    body["structuredContent"]["usage"] = usage.clone();
                }
                return body;
            }
        };
        // Replayed records may predate saved-answer paging; do not let an old
        // record or an oversized failure message violate the provider budget.
        if !crate::tool_result_pages::fits_result(
            &result,
            crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES,
        ) {
            return crate::tool_result_pages::result("This stored sidekick result is too large to return. Read its saved answer file, or show its record, rather than running the research again.".into(), Some("sidekick_result_too_large"), None);
        }
        result
    }

    /// The reply as a worker's call record keeps it.
    pub fn to_record(&self) -> Value {
        match self {
            Self::Completed(text) => json!({"kind": "completed", "text": text}),
            Self::Pending { text, handle } => {
                json!({"kind": "pending", "text": text, "handle": handle})
            }
            Self::Error(text) => json!({"kind": "error", "text": text}),
            Self::Refused {
                code,
                text,
                details,
            } => json!({"kind": "refused", "text": text, "code": code, "details": details}),
            Self::Module { reply, usage } => {
                json!({"kind":"module","reply":reply.to_record(),"usage":usage})
            }
        }
    }

    /// Read a reply a worker's call record kept.
    pub fn from_record(raw: &str) -> Option<Self> {
        let record: Value = serde_json::from_str(raw).ok()?;
        let text = || record["text"].as_str().map(str::to_string);
        match record["kind"].as_str()? {
            "completed" => text().map(Self::Completed),
            "error" => text().map(Self::Error),
            "refused" => Some(Self::Refused {
                code: record["code"].as_str()?.into(),
                text: text()?,
                details: record["details"].clone(),
            }),
            "module" => Some(Self::Module {
                reply: Box::new(Self::from_record(&record["reply"].to_string())?),
                usage: record["usage"].clone(),
            }),
            "pending" => text().map(|text| Self::Pending {
                text,
                handle: record["handle"].clone(),
            }),
            _ => None,
        }
    }
}

/// How the work ended, as the foreground waiter or the notice sees it.
enum Settled {
    Outcome(LeadOutcome),
    Cancelled,
    /// The engine's task ended without an outcome (it panicked).
    Interrupted(String),
}

async fn until_signalled(signal: &mut tokio::sync::watch::Receiver<bool>) {
    while !*signal.borrow_and_update() {
        if signal.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

pub(super) const WORKER_REQUEST_PREFIX: &str = "sk_worker_";

fn mint_request_id(kind: &SidekickCallerKind) -> String {
    let uuid = super::mint_uuid_like();
    match kind {
        SidekickCallerKind::Head | SidekickCallerKind::Module { .. } => {
            format!("sk_{}", uuid.replace('-', ""))
        }
        SidekickCallerKind::Worker => format!("{WORKER_REQUEST_PREFIX}{uuid}"),
    }
}

/// The sentence a caller reads when its request continues in the background.
/// It names the request id itself, so the caller never has to read JSON.
pub fn pending_text(kind: &SidekickCallerKind, request_id: &str) -> String {
    match kind {
        SidekickCallerKind::Head => format!("Sidekick is still working on this as {request_id}. Its answer arrives by itself as a notice; to wait for it now, pass that id to work(action=\"wait\")."),
        SidekickCallerKind::Worker => format!("Research is running as {request_id}. Its answer, or why it failed, arrives by itself as a message naming that id. Do non-overlapping work meanwhile; prefrontal holds your completion until that message reaches you."),
        SidekickCallerKind::Module { .. } => unreachable!("module requests cannot detach"),
    }
}

impl ManagerRuntime {
    async fn promote_sidekick(self: &Arc<Self>, request_id: &str, caller: &str) -> Value {
        let runtime = self.clone();
        let id = request_id.to_owned();
        let session = caller.to_owned();
        // Do not time out a write that could still commit and move the reply off
        // the caller's stream after we decided to wait inline.
        tokio::task::spawn_blocking(move || runtime.sidekick_detach(&id, Some(&session)))
            .await
            .unwrap_or_else(|error| {
                tracing::error!(%error, "sidekick background admission task stopped");
                json!({"detached": false, "reason": "record_failed"})
            })
    }

    /// Move every request that still answers its caller directly to the background.
    /// Used before this program stops: the caller gets the request's id instead of
    /// losing its call, and the next start goes on with the request.
    pub async fn hand_back_sidekicks(self: &Arc<Self>) {
        for (request_id, caller) in self.sidekick_inflight.attached() {
            self.promote_sidekick(&request_id, &caller).await;
        }
    }

    /// Serve one call of independently selected read-only tasks.
    pub async fn serve_sidekick_tool(
        self: &Arc<Self>,
        arguments: Value,
        caller: SidekickToolCaller,
        wire_cancel: impl Future<Output = ()> + Send,
    ) -> SidekickToolReply {
        let engine = Arc::new(super::sidekick_lanes_runtime::LanesEngine::new(Arc::clone(
            self,
        )));
        // Erase the nested request future before embedding it in core's dispatch future.
        self.serve_sidekick_tool_with(engine, FOREGROUND_WAIT, arguments, caller, wire_cancel)
            .boxed()
            .await
    }

    /// Serve one `sidekick` tool call on `engine`, waiting at most
    /// `foreground_wait` before replying `pending`. `wire_cancel` completes
    /// when the transport cancels this tool call; the work is then cancelled.
    pub async fn serve_sidekick_tool_with(
        self: &Arc<Self>,
        engine: Arc<dyn SidekickEngine>,
        foreground_wait: Duration,
        arguments: Value,
        caller: SidekickToolCaller,
        wire_cancel: impl Future<Output = ()> + Send,
    ) -> SidekickToolReply {
        self.serve_sidekick_tool_with_yield(
            engine,
            foreground_wait,
            arguments,
            caller,
            wire_cancel,
            std::future::pending(),
        )
        .await
    }

    pub async fn serve_sidekick_tool_yielding(
        self: &Arc<Self>,
        arguments: Value,
        caller: SidekickToolCaller,
        wire_cancel: impl Future<Output = ()> + Send,
        wire_yield: impl Future<Output = ()> + Send,
        keepalive: Option<&dyn Keepalive>,
    ) -> SidekickToolReply {
        let engine = Arc::new(super::sidekick_lanes_runtime::LanesEngine::new(Arc::clone(
            self,
        )));
        self.serve_sidekick_with_keepalive(
            engine,
            crate::tool_wait_budget::remaining(FOREGROUND_WAIT),
            arguments,
            caller,
            wire_cancel,
            wire_yield,
            keepalive,
        )
        .boxed()
        .await
    }

    pub async fn serve_sidekick_tool_with_yield(
        self: &Arc<Self>,
        engine: Arc<dyn SidekickEngine>,
        foreground_wait: Duration,
        arguments: Value,
        caller: SidekickToolCaller,
        wire_cancel: impl Future<Output = ()> + Send,
        wire_yield: impl Future<Output = ()> + Send,
    ) -> SidekickToolReply {
        self.serve_sidekick_with_keepalive(
            engine,
            foreground_wait,
            arguments,
            caller,
            wire_cancel,
            wire_yield,
            None,
        )
        .await
    }

    pub(crate) async fn serve_sidekick_with_keepalive(
        self: &Arc<Self>,
        engine: Arc<dyn SidekickEngine>,
        foreground_wait: Duration,
        arguments: Value,
        caller: SidekickToolCaller,
        wire_cancel: impl Future<Output = ()> + Send,
        wire_yield: impl Future<Output = ()> + Send,
        keepalive: Option<&dyn Keepalive>,
    ) -> SidekickToolReply {
        if let Err(error) = crate::op_error::ManagerOpError::require_current_computer(&self.store) {
            return SidekickToolReply::Refused {
                code: error.code.into(),
                text: error.message,
                details: json!({}),
            };
        }
        if matches!(caller.kind, SidekickCallerKind::Module { .. }) {
            return self
                .serve_module_sidekick(engine, arguments, caller, wire_cancel, keepalive)
                .boxed()
                .await;
        }
        self.serve_agent_sidekick(
            engine,
            foreground_wait,
            arguments,
            caller,
            wire_cancel,
            wire_yield,
            crate::call_keepalive::Checkpoints::new(keepalive),
        )
        .boxed()
        .await
    }

    async fn serve_agent_sidekick(
        self: &Arc<Self>,
        engine: Arc<dyn SidekickEngine>,
        foreground_wait: Duration,
        arguments: Value,
        caller: SidekickToolCaller,
        wire_cancel: impl Future<Output = ()> + Send,
        wire_yield: impl Future<Output = ()> + Send,
        mut pulse: crate::call_keepalive::Checkpoints<'_>,
    ) -> SidekickToolReply {
        let args = match decode_arguments(arguments, &caller.directory) {
            Ok(args) => args,
            Err(error) => return SidekickToolReply::Error(error),
        };
        if caller.session.trim().is_empty() {
            return SidekickToolReply::Error("sidekick requires a caller session".into());
        }
        tokio::pin!(wire_cancel);
        let review_inputs = {
            let prepared = pulse.supervise(async {
                tokio::select! {
                    biased;
                    () = &mut wire_cancel => Err(crate::call_keepalive::RequestEnded),
                    prepared = self.prepare_sidekick_tasks(&caller, &args.tasks) => Ok(prepared),
                }
            }).await;
            match prepared {
                Ok(Ok(Ok(inputs))) => inputs,
                Ok(Ok(Err(refusal))) => return SidekickToolReply::Error(refusal),
                _ => {
                    return SidekickToolReply::Error(
                        "sidekick was cancelled: its tool call was cancelled".into(),
                    )
                }
            }
        };
        let request_id = mint_request_id(&caller.kind);
        let progress = SidekickProgress::new(&request_id, &caller.session);
        progress.caller_stage("request_start", "");
        let Some(worker_call) = caller.worker_call.clone() else {
            return self
                .run_sidekick_call(
                    engine,
                    foreground_wait,
                    args,
                    review_inputs,
                    caller,
                    wire_cancel,
                    wire_yield,
                    request_id,
                    progress,
                    pulse,
                )
                .boxed()
                .await;
        };
        // Recorded before any work starts: a call with no record never reached core.
        let publication = self.sidekick_inflight.track_worker_call(&request_id);
        let store = self.store.clone();
        let session = caller.session.clone();
        let identity = worker_call.clone();
        let record_id = request_id.clone();
        let admission = progress
            .wait(
                "worker_admission_timeout",
                &caller.session,
                tokio::time::Instant::now() + COMPLETION_WAIT,
                tokio::task::spawn_blocking(move || {
                    store.admit_worker_tool_call(
                        &session,
                        &identity.call_key,
                        identity.tool_call_id.as_deref(),
                        "sidekick",
                        &record_id,
                        crate::clock::now_ms(),
                    )
                }),
            )
            .await;
        let admission = match admission {
            Ok(Ok(admission)) => admission,
            Err(error) => {
                progress.caller_stage("request_finished", "worker admission timed out");
                return SidekickToolReply::Error(format!("{}: {}", error.code, error.message));
            }
            Ok(Err(error)) => {
                progress.caller_stage("request_finished", "worker admission failed");
                return SidekickToolReply::Error(format!("worker_admission_failed: {error:?}"));
            }
        };
        match admission {
            Ok(None) => {}
            Ok(Some(first)) => {
                drop(publication);
                let reply = progress
                    .wait(
                        "worker_repeat_timeout",
                        &caller.session,
                        tokio::time::Instant::now() + COMPLETION_WAIT,
                        async {
                            let first = Arc::new(first);
                            loop {
                                let runtime = self.clone();
                                let first = first.clone();
                                match tokio::task::spawn_blocking(move || {
                                    runtime.repeat_worker_sidekick_call(&first)
                                })
                                .await
                                .map_err(|error| error.to_string())??
                                {
                                    WorkerSidekickRepeat::Reply(reply) => {
                                        break Ok::<_, String>(reply)
                                    }
                                    WorkerSidekickRepeat::Wait(mut publication) => {
                                        let _ = publication.changed().await;
                                    }
                                }
                            }
                        },
                    )
                    .await;
                progress.caller_stage("request_finished", "repeated worker dispatch");
                return match reply {
                    Ok(Ok(reply)) => reply,
                    error => SidekickToolReply::Error(format!("worker_repeat_failed: {error:?}")),
                };
            }
            Err(error) => {
                progress.caller_stage("request_finished", "worker admission failed");
                return SidekickToolReply::Error(format!(
                    "sidekick could not record this call, so it did not start: {error}"
                ));
            }
        }
        let session = caller.session.clone();
        let reply = self
            .run_sidekick_call(
                engine,
                foreground_wait,
                args,
                review_inputs,
                caller,
                wire_cancel,
                wire_yield,
                request_id,
                progress.clone(),
                pulse,
            )
            .boxed()
            .await;
        // A reply moved to the background arrives as a notice; any other reply is kept, so
        // a repeat of this dispatch, or a resume after the reply was lost, can use it.
        if !matches!(reply, SidekickToolReply::Pending { .. }) {
            let store = self.store.clone();
            let record_session = session.clone();
            let record = reply.to_record().to_string();
            match progress
                .wait(
                    "worker_reply_record_timeout",
                    &session,
                    tokio::time::Instant::now() + COMPLETION_WAIT,
                    tokio::task::spawn_blocking(move || {
                        store.settle_worker_tool_call(
                            &record_session,
                            &worker_call.call_key,
                            &record,
                            crate::clock::now_ms(),
                        )
                    }),
                )
                .await
            {
                Ok(Ok(Ok(_))) => {
                    progress.caller_stage("record_written", "foreground worker reply committed")
                }
                error => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] sidekick session={session}: worker_reply_record_failed: {error:?}");
                    return SidekickToolReply::Error("The answer came, but this computer couldn't store it, so it's lost. Ask again if you still need it.".into());
                }
            }
        }
        reply
    }

    /// A repeat of a worker's dispatch that core already admitted: answer what the first
    /// dispatch got, never start the research again.
    pub(super) fn repeat_worker_sidekick_call(
        self: &Arc<Self>,
        first: &prefrontal_core_store::WorkerToolCallRow,
    ) -> Result<WorkerSidekickRepeat, String> {
        // Subscribe before looking for a reply or handle, so we can't miss a
        // publication that races either read. The admission row may be stale.
        let publication = self
            .sidekick_inflight
            .worker_call_publication(&first.request_id);
        let fresh = self
            .store
            .worker_tool_call_by_key(&first.session_id, &first.call_key)
            .map_err(|error| error.to_string())?;
        let first = fresh.as_ref().unwrap_or(first);
        if let Some(reply) = first
            .reply_json
            .as_deref()
            .and_then(SidekickToolReply::from_record)
        {
            return Ok(WorkerSidekickRepeat::Reply(reply));
        }
        let handle = self.sidekick_detach(&first.request_id, Some(&first.session_id));
        if handle["detached"] == true
            || self.owns_sidekick_item(&first.request_id, &first.session_id)
        {
            return Ok(WorkerSidekickRepeat::Reply(SidekickToolReply::Pending {
                text: pending_text(&SidekickCallerKind::Worker, &first.request_id),
                handle: json!({
                    "status": "pending",
                    "requestId": first.request_id,
                }),
            }));
        }
        if let Some(publication) = publication {
            return Ok(WorkerSidekickRepeat::Wait(publication));
        }
        // Inline calls cannot survive a restart: the caller's tool call ends
        // with it. Name the restart and tell the caller to resend.
        Ok(WorkerSidekickRepeat::Reply(SidekickToolReply::Error(format!(
            "core_restart: sidekick request {} for this call was lost when core restarted before it finished, so no answer will arrive; call sidekick again if you still need it",
            first.request_id
        ))))
    }

    async fn run_sidekick_call(
        self: &Arc<Self>,
        engine: Arc<dyn SidekickEngine>,
        foreground_wait: Duration,
        args: crate::worker_tools::SidekickArgs,
        review_inputs: ReviewInputs,
        caller: SidekickToolCaller,
        wire_cancel: impl Future<Output = ()> + Send,
        wire_yield: impl Future<Output = ()> + Send,
        request_id: String,
        progress: Arc<SidekickProgress>,
        mut pulse: crate::call_keepalive::Checkpoints<'_>,
    ) -> SidekickToolReply {
        let answer_target = self.sidekick_answer_target(
            &caller.session,
            caller.kind == SidekickCallerKind::Worker,
            caller.checkout.as_deref(),
        );
        // The caller's own title is kept apart from the derived one, so the
        // operator app can tell them apart and re-derive titles under one rule.
        let caller_title = args.title.filter(|title| !title.trim().is_empty());
        let recorded_request = serde_json::to_string(&args.tasks).expect("tasks serialize");
        let title = prefrontal_core_store::sidekick_title::sidekick_title(
            caller_title.as_deref(),
            Some(&recorded_request),
        );
        let runtime = self.clone();
        let start_id = request_id.clone();
        let start_caller = caller.clone();
        let recovery = (
            review_inputs::encode_recovery(&args.tasks, &recorded_request, &review_inputs),
            caller.directory.display().to_string(),
        );
        let guard = match progress
            .wait(
                "inflight_admission_timeout",
                &caller.session,
                tokio::time::Instant::now() + COMPLETION_WAIT,
                tokio::task::spawn_blocking(move || {
                    runtime.sidekick_inflight_begin_with_payload(
                        &start_id,
                        &start_caller.session,
                        Some(&start_caller.harness),
                        start_caller.call_key.as_deref(),
                        Some(recovery),
                    )
                }),
            )
            .await
        {
            Ok(Ok(Ok(guard))) => guard,
            Err(error) => {
                progress.caller_stage("request_finished", "admission timed out");
                return SidekickToolReply::Error(format!("{}: {}", error.code, error.message));
            }
            Ok(Ok(Err(error))) => {
                progress.caller_stage("request_finished", "admission failed");
                return SidekickToolReply::Error(format!("{}: {}", error.code, error.message));
            }
            Ok(Err(error)) => {
                progress.caller_stage("request_finished", "admission task failed");
                return SidekickToolReply::Error(format!("inflight_admission_failed: {error}"));
            }
        };
        let mut moved_to_background = self.sidekick_inflight.detachment(&request_id);
        // Refused background work must not leave a running work record.
        if args.background {
            let admission = self.promote_sidekick(&request_id, &caller.session).await;
            if admission["detached"] != true {
                tokio::task::spawn_blocking(move || drop(guard));
                progress.caller_stage("request_finished", "background admission failed");
                if admission["reason"] == "agent_move_frozen" {
                    return frozen_launch_reply();
                }
                return SidekickToolReply::Error(
                    "Prefrontal could not record this sidekick request to run in the background. Ask again without background, or try again shortly.".into(),
                );
            }
        }
        let call = SidekickCall {
            request_id: request_id.clone(),
            request: LaneRequest {
                tasks: args.tasks,
                caller_directory: caller.directory.clone(),
                today: crate::sidekick::lanes::today(),
            },
            caller_session: caller.session.clone(),
            cancellation: guard.cancellation(),
            progress: progress.clone(),
            module: None,
            review_inputs,
        };
        let store = self.store.clone();
        let record_id = request_id.clone();
        let record_caller = caller.clone();
        let mut start_write = tokio::task::spawn_blocking(move || {
            let now = crate::clock::now_ms();
            let session = &record_caller.session;
            if let Some(agent) = crate::entorhinal_sessions::initiating_agent(&store, session) {
                store.record_agent_sidekick_request(
                    &record_id,
                    &agent,
                    &title,
                    caller_title.as_deref(),
                    &recorded_request,
                    now,
                )
            } else {
                use prefrontal_core::manager::substrate::WorkerPlacement;
                use prefrontal_core_store::attribution::wrap_broca_session;
                let placement = store
                    .task_placement_for_session(session)?
                    .unwrap_or_else(|| {
                        WorkerPlacement::new(&record_caller.harness, Some(&record_caller.harness))
                    });
                let session = if record_caller.kind == SidekickCallerKind::Worker {
                    wrap_broca_session(session)
                } else {
                    session.clone()
                };
                store.record_module_sidekick_request(
                    &record_id,
                    prefrontal_core_store::agent_details::ModuleSidekickCaller {
                        module_id: PREFRONTAL_MODULE_ID,
                        session: &session,
                        placement: &placement,
                        project_id: record_caller.attribution_project_id.as_deref(),
                    },
                    &title,
                    caller_title.as_deref(),
                    &recorded_request,
                    now,
                )
            }
        });
        let recorded = progress
            .wait(
                "work_start_record_timeout",
                &caller.session,
                tokio::time::Instant::now() + COMPLETION_WAIT,
                &mut start_write,
            )
            .await;
        if !matches!(&recorded, Ok(Ok(Ok(())))) {
            let frozen = matches!(&recorded, Ok(Ok(Err(error)))
                if error.refusal() == Some(prefrontal_core_store::StoreRefusal::AgentMoveFrozen));
            progress.caller_stage("request_finished", "work start record failed");
            tracing::warn!(request_id, ?recorded, "sidekick work_start_record_failed");
            let timed_out = recorded.is_err();
            let _ = guard.settle();
            let runtime = self.clone();
            tokio::spawn(async move {
                if timed_out {
                    // A blocking write may still commit after the caller times out.
                    let _ = start_write.await;
                }
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = runtime.store.finish_agent_sidekick_work(
                        &request_id,
                        "cancelled",
                        crate::clock::now_ms(),
                    );
                    runtime.cancel_sidekick_callback(&request_id);
                })
                .await;
            });
            return if frozen {
                frozen_launch_reply()
            } else {
                SidekickToolReply::Refused {
                    code: "store_error".into(),
                    text: "The sidekick request couldn't be saved, so it didn't start. Try again in a moment.".into(),
                    details: json!({"code":"store_error","retryable":true}),
                }
            };
        }
        let (settled_tx, mut settled_rx) = tokio::sync::oneshot::channel::<Settled>();
        let runtime = Arc::clone(self);
        let id = request_id.clone();
        let work_progress = progress.clone();
        let detached_target = answer_target.clone();
        tokio::spawn(async move {
            let _finished = RequestFinished(work_progress.clone());
            let mut cancellation = guard.cancellation();
            // The engine runs in its own task so a panic is reported with its
            // message, and aborting that task drops every session it runs.
            let mut work = tokio::spawn(async move { engine.run(call).await });
            let settled = tokio::select! {
                outcome = &mut work => match outcome {
                    Ok(LeadOutcome::Error { cause, .. })
                        if cause == super::sidekick_lanes_runtime::termination::CALLER_ENDED => Settled::Cancelled,
                    Ok(outcome) => Settled::Outcome(outcome),
                    Err(error) => Settled::Interrupted(error.to_string()),
                },
                () = until_signalled(&mut cancellation) => {
                    work.abort();
                    Settled::Cancelled
                }
            };
            if runtime.sidekick_inflight.is_suspended(&id) {
                let _ = guard.settle();
                runtime.wake_held_sidekicks();
                return;
            }
            let status = match &settled {
                Settled::Outcome(
                    LeadOutcome::Completed { report, .. } | LeadOutcome::Partial { report, .. },
                ) => report.status(),
                Settled::Cancelled => "cancelled",
                Settled::Outcome(LeadOutcome::Error { .. } | LeadOutcome::Refused { .. })
                | Settled::Interrupted(_) => "failed",
            };
            let store = runtime.store.clone();
            let record_id = id.clone();
            match work_progress
                .wait(
                    "work_record_timeout",
                    &work_progress.caller,
                    tokio::time::Instant::now() + COMPLETION_WAIT,
                    tokio::task::spawn_blocking(move || {
                        store.finish_agent_sidekick_work(
                            &record_id,
                            status,
                            crate::clock::now_ms(),
                        )
                    }),
                )
                .await
            {
                Ok(Ok(Ok(_))) => work_progress.caller_stage("work_record_written", status),
                result => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] sidekick request={id}: completion record failed: {result:?}"
                ),
            }
            let finish_runtime = runtime.clone();
            let finish_id = id.clone();
            let finish_progress = work_progress.clone();
            let finish = tokio::task::spawn_blocking(move || {
                // Detaching persists under the inflight lock. Keep settlement off
                // the runtime thread if that write is stalled, without losing the
                // answer when the blocking task eventually acquires the lock.
                let Some(entry) = guard.settle() else {
                    return;
                };
                if !entry.detached {
                    let _ = settled_tx.send(settled);
                    return;
                }
                let result = match &settled {
                    Settled::Cancelled => {
                        finish_runtime.cancel_sidekick_callback(&finish_id);
                        return;
                    }
                    Settled::Outcome(LeadOutcome::Completed { text, report }) => {
                        DetachedResult::answer(text, report.full_map_answer.as_deref(), false)
                    }
                    Settled::Outcome(LeadOutcome::Partial { text, report }) => {
                        DetachedResult::answer(text, report.full_map_answer.as_deref(), true)
                    }
                    Settled::Outcome(LeadOutcome::Error { cause, report }) => {
                        let (code, message, partial) =
                            super::ManagerRuntime::classify_sidekick_setup_failure(cause, report);
                        let reads = finish_runtime.sidekick_relay_read_paths(&finish_id);
                        DetachedResult::Failed {
                            code,
                            message,
                            partial,
                            reads,
                        }
                    }
                    Settled::Outcome(LeadOutcome::Refused { error, .. }) => {
                        DetachedResult::Failed {
                            code: error.code,
                            message: error.message.clone(),
                            partial: None,
                            reads: Vec::new(),
                        }
                    }
                    Settled::Interrupted(error) => {
                        let reads = finish_runtime.sidekick_relay_read_paths(&finish_id);
                        DetachedResult::Failed {
                            code: RUNNER_ERROR_CODE,
                            message: format!(
                                "runner error: sidekick research task failed: {error}"
                            ),
                            partial: None,
                            reads,
                        }
                    }
                };
                finish_runtime.finish_detached_sidekick_with_progress(
                    &finish_id,
                    &entry,
                    result,
                    Some(&finish_progress),
                    Some(status),
                    Some(&detached_target),
                );
            });
            if let Ok(Err(error)) = work_progress
                .wait(
                    "notice_queue_timeout",
                    &work_progress.caller,
                    tokio::time::Instant::now() + COMPLETION_WAIT,
                    finish,
                )
                .await
            {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] sidekick request={id}: notice_queue_failed: {error}"
                );
            }
        });

        // Explicit background calls already have a durable record; foreground
        // calls wait for their result before attempting background promotion.
        tokio::pin!(wire_cancel);
        tokio::pin!(wire_yield);
        let pending = |yielded: bool| {
            let tasks = self
                .sidekick_task_progress(
                    &request_id,
                    prefrontal_core_store::awaited_work::sidekick::ItemState::Open,
                    crate::clock::now_ms(),
                )
                .unwrap_or_else(|error| {
                    eprintln!("[sidekick] pending progress: {error}");
                    json!([])
                });
            SidekickToolReply::Pending {
                text: format!(
                    "{}{}",
                    if yielded {
                        format!("The user sent a message, so this call handed back. The research keeps running, and its answer arrives as a notice. Request id: {request_id}.")
                    } else {
                        pending_text(&caller.kind, &request_id)
                    },
                    crate::sidekick_task_progress::suffix(&tasks)
                ),
                handle: json!({
                    "status": "pending",
                    "requestId": request_id,
                    "tasks": tasks,
                }),
            }
        };
        let mut yielded = false;
        let early = if args.background {
            None
        } else {
            match pulse.supervise(async { tokio::select! {
                biased;
                // First, because a request that a repeat of this call moved to the
                // background answers by notice, and this call no longer owns it: its
                // own end must neither cancel the request nor report it as lost.
                () = until_signalled(&mut moved_to_background) => Ok(None),
                () = &mut wire_cancel => Err(crate::call_keepalive::RequestEnded),
                settled = &mut settled_rx => Ok(Some(settled)),
                // Admission and record setup consume the same foreground budget,
                // leaving time to persist the result before the tool's reply deadline.
                () = tokio::time::sleep_until(progress.started + foreground_wait) => Ok(None),
                () = &mut wire_yield => { yielded = true; Ok(None) },
            } }).await {
                Ok(Ok(early)) => early,
                _ if *moved_to_background.borrow() => None,
                _ => {
                    self.sidekick_inflight.cancel(&request_id);
                    return SidekickToolReply::Error("sidekick was cancelled: its tool call was cancelled".into());
                }
            }
        };
        let settled = match early {
            Some(settled) => settled,
            None => {
                let handle = if args.background || *moved_to_background.borrow() {
                    json!({"detached": true})
                } else {
                    self.promote_sidekick(&request_id, &caller.session).await
                };
                if handle["detached"] == true {
                    return pending(yielded);
                }
                match handle["reason"].as_str() {
                    Some("stopped") => {
                        return SidekickToolReply::Error(
                            "turn_stopped: the calling head's turn stopped".into(),
                        )
                    }
                    // Refused promotion leaves the request attached. Wait on
                    // its original stream with the original cancellation signal.
                    _ => match pulse
                        .supervise(async {
                            tokio::select! {
                                biased;
                                () = until_signalled(&mut moved_to_background) => Ok(None),
                                () = &mut wire_cancel => Err(crate::call_keepalive::RequestEnded),
                                settled = &mut settled_rx => Ok(Some(settled)),
                            }
                        })
                        .await
                    {
                        Ok(Ok(Some(settled))) => settled,
                        Ok(Ok(None)) => return pending(yielded),
                        _ if *moved_to_background.borrow() => return pending(yielded),
                        _ => {
                            self.sidekick_inflight.cancel(&request_id);
                            return SidekickToolReply::Error(
                                "sidekick was cancelled: its tool call was cancelled".into(),
                            );
                        }
                    },
                }
            }
        };
        match settled {
            Ok(Settled::Outcome(
                LeadOutcome::Completed { text, report } | LeadOutcome::Partial { text, report },
            )) => {
                use crate::sidekick_answers::WorkShowCopy;
                let directory = self.sidekick_answer_directory();
                let checkout = answer_target.checkout.as_ref();
                let work_show_copy = if answer_target.worker {
                    WorkShowCopy::Hidden(&directory)
                } else {
                    WorkShowCopy::Readable(&directory)
                };
                let full = report.full_map_answer.as_deref().unwrap_or(&text);
                let deliver = if report.incomplete_reply().is_some() {
                    SidekickToolReply::Error
                } else {
                    SidekickToolReply::Completed
                };
                // A mixed call can exceed the inline budget despite the bounded maps.
                // In that case, use ordinary delivery with the full text.
                if report.full_map_answer.is_some()
                    && text.len() + crate::sidekick_answers::NOTICE_FRAME_BYTES
                        <= crate::sidekick::SIDEKICK_MAX_INLINE_TOKENS * 4
                {
                    return match crate::sidekick_answers::bounded_map_answer(
                        checkout, work_show_copy, &request_id, &text, full, false,
                    ) {
                        Ok(text) => deliver(text),
                        Err(error) => SidekickToolReply::Error(format!("Could not save the full map answer: {error}")),
                    };
                }
                match crate::sidekick_answers::tool_answer(checkout, work_show_copy, &request_id, full) {
                    Ok(text) => deliver(text),
                    Err(error) => SidekickToolReply::Error(error),
                }
            }
            Ok(Settled::Outcome(LeadOutcome::Error { cause, .. })) => {
                SidekickToolReply::Error(cause)
            }
            Ok(Settled::Outcome(LeadOutcome::Refused { error, .. })) => SidekickToolReply::catalog_refusal(error),
            Ok(Settled::Interrupted(error)) => SidekickToolReply::Error(format!(
                "runner_error: sidekick research task failed: {error}"
            )),
            Ok(Settled::Cancelled) => SidekickToolReply::Error(
                "sidekick_cancelled: the sidekick call was cancelled".into(),
            ),
            // The move and the end of the work can both fall between two looks at
            // the signal above; the answer then went out as a notice.
            Err(_) if *moved_to_background.borrow() => pending(yielded),
            // Shutdown transfers foreground requests to durable notices before
            // dropping their waiters; the original request id still resolves.
            Err(_) => SidekickToolReply::Error(format!(
                "core_restart: sidekick request {request_id} lost its foreground waiter; if shutdown preserved it, its answer will arrive as a notice under the same id"
            )),
        }
    }
}

fn frozen_launch_reply() -> SidekickToolReply {
    let error = prefrontal_base::op_error::ManagerOpError::delegated_launch_frozen();
    SidekickToolReply::Error(format!("{}: {}", error.code, error.message))
}

enum InterruptedCall {
    Arrives,
    Delivered,
    Cancelled,
    Dropped,
    LostAtRestart,
    Unknown,
}

impl ManagerRuntime {
    /// What became of the calls Broca left in doubt when it interrupted a worker's run, for
    /// those that went to a tool core serves itself. Only ask and sidekick admissions
    /// require a ledger row, so a missing row for any other tool leaves the call in doubt.
    /// `core_tool` names the tool of a call that went to core, or answers `None`.
    ///
    /// Returns one sentence per call core can account for, and the calls it cannot.
    pub(crate) fn account_for_interrupted_core_calls(
        &self,
        session: &str,
        calls: &[String],
        core_tool: impl Fn(&str) -> Option<String>,
    ) -> (Vec<String>, Vec<String>) {
        let mut lines = Vec::new();
        let mut unaccounted = Vec::new();
        for call in calls {
            let Some(tool) = core_tool(call) else {
                unaccounted.push(call.clone());
                continue;
            };
            match self.store.worker_tool_call_by_tool_call_id(session, call) {
                Ok(Some(row)) => match self.interrupted_call_result(&row) {
                    InterruptedCall::Arrives => lines.push(format!(
                        "Your {} call ({call}) reached core before the interruption and is running as {}; its result arrives by itself. Don't call it again.",
                        row.tool, row.request_id
                    )),
                    InterruptedCall::Delivered => lines.push(format!(
                        "Your {} call ({call}) has finished, and its answer already reached you as a message naming {}. Use that answer; don't call it again for the same question.",
                        row.tool, row.request_id
                    )),
                    InterruptedCall::Cancelled => lines.push(format!(
                        "Your {} call ({call}), running as {}, was cancelled, so no answer will arrive. Go on without it; start a new one only if you can't finish your work otherwise.",
                        row.tool, row.request_id
                    )),
                    InterruptedCall::Dropped => lines.push(format!(
                        "The answer to your {} call ({call}), running as {}, was dropped and won't arrive. Go on without it; start a new one only if you can't finish your work otherwise.",
                        row.tool, row.request_id
                    )),
                    InterruptedCall::LostAtRestart => lines.push(format!(
                        "Your {} call ({call}) reached core before the interruption, but core restarted before it finished, so no result will arrive. Call it again if you still need it.",
                        row.tool
                    )),
                    InterruptedCall::Unknown => unaccounted.push(call.clone()),
                },
                Ok(None) if matches!(tool.as_str(), "ask" | "sidekick") => lines.push(format!(
                    "Your {tool} call ({call}) never reached core before the interruption. Call it again if you still need it."
                )),
                Ok(None) => unaccounted.push(call.clone()),
                Err(error) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: worker call {call} of session {session} unreadable: {error}");
                    unaccounted.push(call.clone());
                }
            }
        }
        (lines, unaccounted)
    }

    /// Account for a call without resurrecting a cancelled or already delivered notice.
    fn interrupted_call_result(
        &self,
        row: &prefrontal_core_store::WorkerToolCallRow,
    ) -> InterruptedCall {
        use prefrontal_core_store::awaited_work::sidekick::{ItemState, SidekickRead};
        match row.tool.as_str() {
            "sidekick" => {
                match self
                    .store
                    .read_sidekick_item(&row.request_id, &row.session_id, None)
                {
                    Ok((SidekickRead::Owned(item), _)) => {
                        return match item.state {
                            ItemState::Cancelled => InterruptedCall::Cancelled,
                            _ if item.delivered_at_ms.is_some() => InterruptedCall::Delivered,
                            _ if item.result_dropped_at_ms.is_some() => InterruptedCall::Dropped,
                            ItemState::Open
                            | ItemState::Done
                            | ItemState::Failed
                            | ItemState::Lost => InterruptedCall::Arrives,
                            _ => InterruptedCall::Dropped,
                        }
                    }
                    Ok((SidekickRead::Missing, _)) => {}
                    Ok(_) => return InterruptedCall::Unknown,
                    Err(error) => {
                        tracing::warn!(%error, request_id = %row.request_id, "could not read interrupted worker sidekick");
                        return InterruptedCall::Unknown;
                    }
                }
                if let Some(reply) = row
                    .reply_json
                    .as_deref()
                    .and_then(SidekickToolReply::from_record)
                {
                    return if self.queue_lost_foreground_sidekick_reply(
                        &row.request_id,
                        &row.session_id,
                        &reply,
                    ) {
                        InterruptedCall::Arrives
                    } else {
                        InterruptedCall::Unknown
                    };
                }
                let handle =
                    Arc::new(self.clone()).sidekick_detach(&row.request_id, Some(&row.session_id));
                if handle["detached"] == true {
                    InterruptedCall::Arrives
                } else if handle["reason"] == "not_running"
                    && self
                        .sidekick_inflight
                        .worker_call_publication(&row.request_id)
                        .is_none()
                {
                    InterruptedCall::LostAtRestart
                } else {
                    InterruptedCall::Unknown
                }
            }
            // An ask's answer is delivered to the worker as a message of its own.
            "ask" => {
                use prefrontal_core::ask::store::AskStore;
                if matches!(self.store.get(&row.request_id), Ok(Some(_))) {
                    InterruptedCall::Arrives
                } else {
                    InterruptedCall::LostAtRestart
                }
            }
            _ => InterruptedCall::LostAtRestart,
        }
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test(start_paused = true)]
    async fn progress_timeout_names_the_stage_and_deduplicates_breadcrumbs() {
        use super::*;
        let progress = SidekickProgress::new("sk_stage_test", "caller-session");
        let line = progress
            .line("request_start", "caller-session", "request", "")
            .unwrap();
        assert!(
            line.contains("request=sk_stage_test session=caller-session elapsed_ms=0"),
            "{line}"
        );
        assert!(progress
            .line("request_start", "caller-session", "request", "")
            .is_none());
        let error = progress
            .wait(
                "settled_reply_timeout",
                "lead-session",
                tokio::time::Instant::now() + Duration::from_secs(1),
                std::future::pending::<()>(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "settled_reply_timeout");
        assert!(error.message.contains("sk_stage_test session lead-session"));
        assert!(progress
            .line("settled_reply_timeout", "lead-session", "lead-session", "")
            .is_none());
    }
}
