//! Sidekick research requests that continue after the caller receives a message.
//!
//! Research can take minutes. If a new message arrives while it runs, core
//! returns control to the caller without stopping the research. It sends
//! the result through the owner's awaited-work inbox, even when the owner has
//! moved to a fresh session since starting the research.
//! Detached requests and lane receipts survive core restarts. Boot resumes
//! their Broca runs under the original request id.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::awaited_work::sidekick::{
    FinishParams, ItemState, Outcome, SidekickRead, MODULE as SIDEKICK_ITEM_MODULE,
};

use serde_json::{json, Value};

use super::{now_ms, ManagerOpError, ManagerRuntime};
use crate::sidekick_answers::{AnswerTimes, Checkout};
use prefrontal_core_store::awaited_work::DELIVERED_RETENTION_MS;

use crate::sidekick::inflight::{DetachOutcome, InflightSidekick};
#[cfg(any(test, feature = "test-support"))]
use crate::sidekick::SIDEKICK_MAX_INLINE_TOKENS;

#[path = "sidekick_artifact_retention.rs"]
pub(super) mod artifact_retention;

/// Oversized answer copies retained for `work(show)`, independently of checkout lifetime.
pub const SIDEKICK_ANSWER_DIRECTORY: &str = "sidekick-answers";

#[derive(Clone, Default)]
pub(super) struct AnswerTarget {
    pub checkout: Option<Checkout>,
    pub worker: bool,
}

/// Holds one running request in the registry for the life of its handler. If
/// the handler ends without settling it (a panic unwinding through it), the
/// request is settled here: a detached one as failed, so its caller still hears.
pub struct SidekickInflightGuard {
    runtime: Arc<ManagerRuntime>,
    request_id: Option<String>,
    cancellation: tokio::sync::watch::Receiver<bool>,
}

impl SidekickInflightGuard {
    pub fn request_id(&self) -> &str {
        self.request_id.as_deref().unwrap_or_default()
    }

    pub fn cancellation(&self) -> tokio::sync::watch::Receiver<bool> {
        self.cancellation.clone()
    }

    /// Stop tracking the request. `Some` with `detached: true` means the caller
    /// detached it, and the result must go out as a notice rather than on the
    /// caller's stream.
    pub fn settle(mut self) -> Option<InflightSidekick> {
        let request_id = self.request_id.take()?;
        self.runtime.sidekick_inflight.settle(&request_id)
    }
}

impl Drop for SidekickInflightGuard {
    fn drop(&mut self) {
        let Some(request_id) = self.request_id.take() else {
            return;
        };
        if self.runtime.sidekick_inflight.is_suspended(&request_id) {
            let _ = self.runtime.sidekick_inflight.settle(&request_id);
            return;
        }
        if let Some(entry) = self.runtime.sidekick_inflight.settle(&request_id) {
            if entry.detached {
                // The handler ended without settling: a panic unwound through
                // it or the runtime dropped it. Name a cause (a runner-side
                // stop, not a silent interruption) and keep any relay reads
                // the tasks left, so the notice carries both. Shutdown
                // itself leaves the row resumable for boot; this path only
                // runs when the process is still alive and no rerun will come.
                let reads = self.runtime.sidekick_relay_read_paths(&request_id);
                self.runtime.finish_detached_sidekick(
                    &request_id,
                    &entry,
                    DetachedResult::Failed {
                        code: "runner_error",
                        message: "the sidekick runner stopped before it produced an answer"
                            .to_string(),
                        partial: None,
                        reads,
                    },
                );
            }
        }
    }
}

/// Causes every sidekick failure notice names. The code in the notice header
/// is one of these (or a specific setup code such as `invalid_tasks`); the
/// message repeats it in prose so a reader never sees a bare code.
pub const DEADLINE_CODE: &str = "deadline";
pub const BUDGET_CODE: &str = "budget";
pub const READER_ERROR_CODE: &str = "reader_error";
pub const RUNNER_ERROR_CODE: &str = "runner_error";
pub const MODEL_REFUSAL_CODE: &str = "model_refusal";

/// How a detached request ended. Failures carry what the tasks
/// had found so far: a partial answer when the lanes kept one, and the paths
/// each task read (relay reads survive a restart, so a boot-settled failure
/// can still name them). `research_interrupted` with no cause is never
/// constructed: every failure names core restart, deadline, budget, a reader
/// or runner error (with the runner's text), or a model refusal.
pub enum DetachedResult<'a> {
    /// The sidekick tool's final rendered text: a research answer or a
    /// comment review.
    WorkerAnswered(&'a str),
    /// Completed reader answers alongside failed or refused tasks.
    Partial(&'a str),
    MapPreview {
        text: &'a str,
        full: &'a str,
        partial: bool,
    },
    /// A foreground reply already saved its full answer before the run ended.
    SavedForeground(&'a str),
    Failed {
        code: &'a str,
        message: String,
        partial: Option<String>,
        reads: Vec<String>,
    },
}

impl<'a> DetachedResult<'a> {
    pub(super) fn answer(text: &'a str, full_map_answer: Option<&'a str>, partial: bool) -> Self {
        match full_map_answer {
            Some(full) => Self::MapPreview {
                text,
                full,
                partial,
            },
            None if partial => Self::Partial(text),
            None => Self::WorkerAnswered(text),
        }
    }
}

fn sidekick_completion(
    key: &str,
    result: DetachedResult<'_>,
    status: Option<&str>,
    directory: &Path,
    target: &AnswerTarget,
) -> (FinishParams, bool, bool) {
    use std::borrow::Cow;
    let is_answer = !matches!(result, DetachedResult::Failed { .. });
    let already_saved = matches!(result, DetachedResult::SavedForeground(_));
    let text: Cow<'_, str> = match result {
        DetachedResult::WorkerAnswered(text)
        | DetachedResult::Partial(text)
        | DetachedResult::SavedForeground(text)
        | DetachedResult::MapPreview { full: text, .. } => text.into(),
        DetachedResult::Failed {
            code,
            message,
            partial,
            reads,
        } => {
            let mut text = format!("{code}: {message}");
            if let Some(partial) = partial {
                text.push_str("\n\n");
                text.push_str(&partial);
            }
            for path in reads.iter().take(20) {
                text.push_str("\n- ");
                text.push_str(path);
            }
            text.into()
        }
    };
    let answer_path = directory.join(format!("{key}.md"));
    let text = if already_saved {
        std::fs::read_to_string(&answer_path)
            .map(Cow::Owned)
            .unwrap_or(text)
    } else {
        text
    };
    let cut = text.char_indices().nth(2_000).map(|(index, _)| index);
    let truncated = cut.is_some();
    let kept = (already_saved && answer_path.is_file())
        || (truncated
            && crate::sidekick_answers::save_for_work_show(directory, key, &text).is_ok());
    let checkout_path = if is_answer && (target.worker || !already_saved) {
        target.checkout.as_ref().and_then(|checkout| {
            crate::sidekick_answers::save(&checkout.path, checkout.prune.as_ref(), key, &text).ok()
        })
    } else {
        None
    };
    // A worker can read the checkout copy, not the module's durable copy.
    let more = if target.worker {
        checkout_path
    } else {
        kept.then(|| answer_path.to_str())
            .flatten()
            .filter(|path| !path.contains('<') && !path.chars().any(char::is_control))
            .map(str::to_owned)
            .or(checkout_path)
    };
    let mut request = FinishParams::new(
        "prefrontal",
        key,
        if !is_answer || status == Some("failed") {
            Outcome::Failed
        } else {
            Outcome::Done
        },
        &text[..cut.unwrap_or(text.len())],
    );
    if let Some(more) = more {
        request = request.with_more(more);
    }
    let show_more = truncated && kept && (request.more.is_none() || request.validate().is_err());
    if show_more {
        request.more = None;
    }
    let rest_not_kept = truncated && !kept && request.more.is_none();
    (request, show_more, rest_not_kept)
}

/// The caller session a request's transport-stamped identity names, if any.
fn caller_field<'a>(identity: &'a Value, field: &str) -> Option<&'a str> {
    identity
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

/// Parse IDs accepted by `work(show)` and `work(cancel)`. Regular requests use
/// 32 lowercase hex characters; worker requests use `sk_worker_` plus a UUID.
pub fn sidekick_request_id_from_work_handle(handle: &str) -> Option<String> {
    fn is_request_id(value: &str) -> bool {
        value.len() == 32
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }

    fn is_worker_id(value: &str) -> bool {
        if is_request_id(value) {
            return true;
        }
        value.len() == 36
            && value.bytes().enumerate().all(|(index, byte)| match index {
                8 | 13 | 18 | 23 => byte == b'-',
                _ => byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte),
            })
    }

    if let Some(value) = handle.strip_prefix("wi_sk_worker_") {
        is_worker_id(value).then(|| format!("sk_worker_{value}"))
    } else if let Some(value) = handle.strip_prefix("sk_worker_") {
        is_worker_id(value).then(|| handle.to_string())
    } else if let Some(value) = handle.strip_prefix("wi_sk_") {
        is_request_id(value).then(|| format!("sk_{value}"))
    } else if let Some(value) = handle.strip_prefix("sk_") {
        is_request_id(value).then(|| handle.to_string())
    } else if is_request_id(handle) {
        Some(format!("sk_{handle}"))
    } else {
        None
    }
}

/// Cut `text` to at most `max_bytes` on a line boundary where one is near.
#[cfg(any(test, feature = "test-support"))]
fn leading_portion(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    match text[..end].rfind('\n') {
        Some(line_end) if line_end > end / 2 => &text[..line_end],
        _ => &text[..end],
    }
}

/// The answer as the notice carries it. One over the inline ceiling is saved
/// whole under `answer_directory` and the notice carries its beginning (where
/// the answer states its conclusions) and the saved file's path.
#[cfg(all(any(test, feature = "test-support"), unix))]
pub fn inline_or_saved_answer(request_id: &str, answer: &str, answer_directory: &Path) -> String {
    inline_or_saved_answer_in_checkout(request_id, answer, answer_directory, None)
}

#[cfg(any(test, feature = "test-support"))]
fn inline_or_saved_answer_in_checkout(
    request_id: &str,
    answer: &str,
    answer_directory: &Path,
    checkout: Option<&crate::sidekick_answers::Checkout>,
) -> String {
    let answer_tokens = answer.len().div_ceil(4);
    if answer_tokens <= SIDEKICK_MAX_INLINE_TOKENS {
        return crate::sidekick_answers::with_saved_answer(checkout, request_id, answer);
    }
    let path = answer_directory.join(format!("{request_id}.md"));
    // work(show) reads this copy even after the caller's worktree has been removed.
    let saved = crate::sidekick_answers::save_for_work_show(answer_directory, request_id, answer)
        .map_err(|error| error.to_string());
    let budget = (SIDEKICK_MAX_INLINE_TOKENS * 4)
        .saturating_sub(crate::sidekick_answers::NOTICE_FRAME_BYTES);
    let head = leading_portion(answer, budget);
    let location = if let Some(checkout) = checkout {
        match checkout.save_note(request_id, answer) {
            Ok(note) => note,
            Err(_) => return format!("{answer}\n\nFull answer file couldn't be written."),
        }
    } else {
        match saved {
            Ok(()) => format!(
                "The full answer is saved at {path}; read it with the read tool (read filePath=\"{path}\").",
                path = path.display()
            ),
            Err(error) => format!(
                "The full answer could not be saved to disk ({error}), so only this beginning is available."
            ),
        }
    };
    let separator = if checkout.is_some() { "\n" } else { " " };
    format!(
        "This answer is about {answer_tokens} estimated tokens, over the {SIDEKICK_MAX_INLINE_TOKENS}-token inline limit, so only its beginning is shown here.{separator}{location}\n\n{head}\n\n[answer cut here; the rest is in the saved file]"
    )
}

impl ManagerRuntime {
    pub(super) fn owns_sidekick_item(&self, key: &str, session: &str) -> bool {
        matches!(
            self.store.read_sidekick_item(key, session, None),
            Ok((SidekickRead::Owned(_), _))
        )
    }
    fn open_sidekick_item(
        &self,
        key: &str,
        session: &str,
        recovery: Option<(&str, &str)>,
    ) -> Result<(), String> {
        self.store
            .open_sidekick_item(key, session, recovery, now_ms())
            .map_err(|e| e.to_string())?
            .map_err(|e| format!("{:?}", e))?;
        Ok(())
    }

    fn retry_sidekick_write<E: std::fmt::Debug>(
        &self,
        key: &str,
        write: impl Fn(
                &prefrontal_core_store::AlfonsoCoreStore,
            ) -> Result<Result<bool, E>, prefrontal_core_store::CoreStoreError>
            + Send
            + 'static,
    ) -> bool {
        match write(&self.store) {
            Ok(Ok(changed)) => return changed,
            Ok(Err(refusal)) => {
                tracing::error!(key, ?refusal, "invalid sidekick settlement");
                return false;
            }
            Err(error) => tracing::warn!(key, %error, "sidekick settlement will retry"),
        }
        let store = Arc::clone(&self.store);
        let key = key.to_owned();
        tokio::spawn(async move {
            let mut delay = Duration::from_millis(100);
            let mut write = write;
            loop {
                tokio::time::sleep(delay).await;
                let store = Arc::clone(&store);
                match tokio::task::spawn_blocking(move || {
                    let result = write(&store).map(|r| r.map_err(|e| format!("{e:?}")));
                    (write, result)
                })
                .await
                {
                    Ok((_, Ok(Ok(_)))) => break,
                    Ok((_, Ok(Err(refusal)))) => {
                        tracing::error!(key, %refusal, "invalid retried sidekick settlement");
                        break;
                    }
                    Ok((retry, Err(error))) => {
                        tracing::warn!(key, %error, "sidekick settlement will retry");
                        write = retry;
                        delay = (delay * 2).min(Duration::from_secs(5));
                    }
                    Err(error) => {
                        tracing::error!(key, %error, "sidekick settlement task stopped");
                        break;
                    }
                }
            }
        });
        false
    }

    pub(super) fn cancel_sidekick_callback(&self, key: &str) {
        let id = key.to_owned();
        let now = now_ms();
        self.retry_sidekick_write(key, move |store| {
            store
                .cancel_sidekick_item(&id, now)
                .map(Ok::<_, std::convert::Infallible>)
        });
    }

    /// The running research launched directly by this session, never its workers' research.
    pub fn session_research(
        &self,
        harness: &str,
        session: &str,
    ) -> Result<Vec<String>, prefrontal_core_store::CoreStoreError> {
        // A call from Model Runner is recorded without the `alfonso:` that its session id can start
        // with, while the chat's binding keeps it.
        let bare = crate::llm_runner_consumer::unwrap_broca_session;
        let mut ids: Vec<_> = self
            .sidekick_inflight
            .entries
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, entry)| {
                bare(&entry.caller_session) == bare(session)
                    && entry.caller_harness.as_deref() == Some(harness)
            })
            .map(|(id, _)| id.clone())
            .collect();
        ids.extend(self.store.open_session_sidekick_items(session)?);
        ids.sort();
        ids.dedup();
        Ok(ids)
    }

    pub fn stop_research(&self, ids: Vec<String>) -> Vec<(String, &'static str)> {
        let now = now_ms();
        ids.into_iter()
            .map(|id| {
                let cancelled = self
                    .store
                    .cancel_sidekick_item(&id, now)
                    .and_then(|changed| {
                        if self.sidekick_inflight.cancel(&id) || changed {
                            return Ok(true);
                        }
                        // A stop that is asked again after a restart can find the research
                        // waiting to be started again.
                        self.store.cancel_retired_sidekick_item(&id, now)
                    });
                let outcome = match cancelled {
                    Ok(true) => "stopped",
                    Ok(false) => "already_finished",
                    Err(error) => {
                        eprintln!("[sidekick] could not cancel {id}: {error}");
                        "could_not_stop"
                    }
                };
                (id, outcome)
            })
            .collect()
    }

    /// Record every completed research call, including calls that never detach.
    /// Each request gets an independent file so concurrent completions cannot
    /// interleave JSON records. Diagnostic I/O must not suppress the answer.
    pub fn record_sidekick_trace(&self, request_id: &str, request: &str, trace: &Value) {
        if request_id.is_empty()
            || !request_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        {
            eprintln!("[sidekick] invalid trace request id");
            return;
        }
        // Keep caller-authored text for reproducing scope failures without
        // copying reader pages or answers. The marker is included in the cap.
        const LIMIT: usize = 16 * 1024;
        const MARKER: &str = "\n[request truncated at 16 KiB]";
        let truncated = request.len() > LIMIT;
        let request_text = if truncated {
            let mut end = LIMIT - MARKER.len();
            while !request.is_char_boundary(end) {
                end -= 1;
            }
            format!("{}{MARKER}", &request[..end])
        } else {
            request.to_string()
        };
        let record = json!({"requestId": request_id, "finishedAtMs": now_ms(),
            "request": request_text, "requestTruncated": truncated,
            "caps": crate::sidekick::comment_output::parse_budget(request), "research": trace});
        self.update_sidekick_trace(request_id, record);
    }

    fn update_sidekick_trace(&self, request_id: &str, update: Value) {
        if request_id.is_empty()
            || !request_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        {
            eprintln!("[sidekick] invalid trace request id");
            return;
        }
        // Trace updates for one request may come from different runtime threads.
        // Serialize the read/merge/write so the last writer cannot drop another's keys.
        static TRACE_WRITE: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = TRACE_WRITE
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let directory = self
            .core_ctx
            .sqlite_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("sidekick-traces");
        let path = directory.join(format!("{request_id}.json"));
        let mut record = std::fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({"requestId": request_id}));
        for (key, value) in update.as_object().into_iter().flatten() {
            record[key] = value.clone();
        }
        let saved = std::fs::create_dir_all(&directory).and_then(|()| {
            crate::tracked_io::write(
                prefrontal_core::write_ledger::Domain::SidekickTraces,
                request_id,
                path,
                record.to_string(),
            )
        });
        if let Err(error) = saved {
            eprintln!("[sidekick] could not record trace {request_id}: {error}");
        }
    }

    /// Compatibility copies for work(show), which can outlive a worker checkout.
    pub(super) fn sidekick_answer_directory(&self) -> PathBuf {
        self.core_ctx
            .sqlite_path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(std::env::temp_dir)
            .join(SIDEKICK_ANSWER_DIRECTORY)
    }

    pub(super) fn sidekick_answer_target(
        &self,
        session: &str,
        worker_caller: bool,
        fallback: Option<&Path>,
    ) -> AnswerTarget {
        let task = self.store.get_task_by_session(session).ok().flatten();
        let worker = task.is_some() || worker_caller;
        let worktree = task
            .as_ref()
            .and_then(|task| task.worktree_json.as_deref())
            .and_then(|json| serde_json::from_str::<crate::worktree::TaskWorktree>(json).ok())
            .map(|worktree| PathBuf::from(worktree.path));
        let project = (!worker)
            .then(|| {
                self.work
                    .session_directory_for_session(session)
                    .or_else(|| {
                        self.store
                            .peer_directory_for_session(session)
                            .ok()
                            .flatten()
                    })
            })
            .flatten()
            .map(PathBuf::from);
        // A worker launched without a worktree runs in the recorded launch directory.
        let shared_checkout = task
            .as_ref()
            .filter(|task| task.worktree_json.is_none())
            .and_then(|task| task.parent_directory.as_deref())
            .map(PathBuf::from);
        let checkout = worktree
            .into_iter()
            .chain(fallback.map(Path::to_path_buf))
            .chain(shared_checkout)
            .chain(project)
            .find(|path| path.is_absolute())
            .map(|path| Checkout {
                path,
                prune: (!worker).then(|| {
                    let store = self.store.clone();
                    let ended: AnswerTimes = Arc::new(move |request_id: &str| {
                        let ended = store.sidekick_work_ended_at(request_id).ok()??;
                        let ended = Duration::from_millis(u64::try_from(ended).ok()?);
                        std::time::UNIX_EPOCH.checked_add(ended)
                    });
                    ended
                }),
            });
        AnswerTarget { checkout, worker }
    }

    pub fn saved_head_sidekick_answers(
        &self,
        session: &str,
        checkout: Option<&Path>,
        requests: impl Iterator<Item = String>,
    ) -> std::collections::HashMap<String, String> {
        let target = self.sidekick_answer_target(session, false, checkout);
        let fallback = self.sidekick_answer_directory();
        requests
            .filter_map(|id| {
                crate::sidekick_answers::saved_head_answer_path(
                    target.checkout.as_ref(),
                    &fallback,
                    &id,
                )
                .map(|path| (id, path))
            })
            .collect()
    }

    /// Recover a worker reply that Broca did not record before interrupting its run.
    pub(crate) fn queue_lost_foreground_sidekick_reply(
        &self,
        request_id: &str,
        caller_session: &str,
        reply: &super::sidekick_tool::SidekickToolReply,
    ) -> bool {
        use super::sidekick_tool::SidekickToolReply;
        match self
            .store
            .read_sidekick_item(request_id, caller_session, None)
        {
            Ok((SidekickRead::Missing, _)) => {}
            _ => return false,
        }
        let directory = self.sidekick_answer_directory();
        let target = self.sidekick_answer_target(caller_session, true, None);
        let saved = target.checkout.as_ref().and_then(|checkout| {
            std::fs::read_to_string(
                checkout
                    .path
                    .join(crate::sidekick_answers::DIRECTORY)
                    .join(format!("{request_id}.md")),
            )
            .ok()
        });
        let result = match reply {
            // The checkout write can fail even after research produced an answer.
            SidekickToolReply::Completed(text) | SidekickToolReply::Error(text)
                if directory.join(format!("{request_id}.md")).is_file() =>
            {
                DetachedResult::SavedForeground(text)
            }
            SidekickToolReply::Completed(text) => {
                DetachedResult::WorkerAnswered(saved.as_deref().unwrap_or(text))
            }
            SidekickToolReply::Error(_) if saved.is_some() => {
                DetachedResult::Partial(saved.as_deref().unwrap())
            }
            SidekickToolReply::Error(text) => DetachedResult::Failed {
                code: RUNNER_ERROR_CODE,
                message: text.clone(),
                partial: None,
                reads: Vec::new(),
            },
            SidekickToolReply::Refused { code, text, .. } => DetachedResult::Failed {
                code,
                message: text.clone(),
                partial: None,
                reads: Vec::new(),
            },
            SidekickToolReply::Pending { .. } | SidekickToolReply::Module { .. } => return false,
        };
        if let Err(error) = self.open_sidekick_item(request_id, caller_session, None) {
            tracing::warn!(%error, request_id, "could not queue interrupted worker sidekick reply");
            return false;
        }
        let status = matches!(reply, SidekickToolReply::Error(_)).then_some("failed");
        let (request, show_more, rest_not_kept) =
            sidekick_completion(request_id, result, status, &directory, &target);
        self.retry_sidekick_write(request_id, move |store| {
            store.finish_sidekick_item(&request, show_more, rest_not_kept, now_ms())
        });
        true
    }

    /// Track a research request so its caller can detach it. `None` when the
    /// request carries no caller session: there would be no one to deliver a
    /// detached answer to, so such a request cannot be detached.
    pub fn sidekick_inflight_begin(
        self: &Arc<Self>,
        request_id: &str,
        caller_identity: &Value,
    ) -> Result<Option<SidekickInflightGuard>, ManagerOpError> {
        let Some(caller_session) = caller_field(caller_identity, "callerSession") else {
            return Ok(None);
        };
        self.sidekick_inflight_begin_call(
            request_id,
            caller_session,
            caller_field(caller_identity, "callerHarness"),
            None,
        )
        .map(Some)
    }

    /// Track one request under its caller's session and, for a head tool
    /// call, the call's relay key (see [`SidekickInflight::stop_call`]).
    pub fn sidekick_inflight_begin_call(
        self: &Arc<Self>,
        request_id: &str,
        caller_session: &str,
        caller_harness: Option<&str>,
        call_key: Option<&str>,
    ) -> Result<SidekickInflightGuard, ManagerOpError> {
        self.sidekick_inflight_begin_with_payload(
            request_id,
            caller_session,
            caller_harness,
            call_key,
            None,
        )
    }

    pub(super) fn sidekick_inflight_begin_with_payload(
        self: &Arc<Self>,
        request_id: &str,
        caller_session: &str,
        caller_harness: Option<&str>,
        call_key: Option<&str>,
        recovery: Option<(String, String)>,
    ) -> Result<SidekickInflightGuard, ManagerOpError> {
        let cancellation = self
            .sidekick_inflight
            .begin_with_payload(
                request_id,
                caller_session,
                caller_harness,
                call_key,
                recovery,
            )
            .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        Ok(SidekickInflightGuard {
            runtime: Arc::clone(self),
            request_id: Some(request_id.to_string()),
            cancellation,
        })
    }

    /// Publish a background handle only after its owner and recovery data commit.
    pub fn sidekick_detach(
        self: &Arc<Self>,
        request_id: &str,
        caller_session: Option<&str>,
    ) -> Value {
        let Some(caller_session) = caller_session.map(str::trim).filter(|s| !s.is_empty()) else {
            return json!({ "detached": false, "reason": "no_caller_session" });
        };
        match self
            .sidekick_inflight
            .detach(request_id, caller_session, |entry| {
                self.open_sidekick_item(
                    request_id,
                    &entry.caller_session,
                    entry
                        .request_json
                        .as_deref()
                        .zip(entry.caller_directory.as_deref()),
                )
            }) {
            DetachOutcome::Detached | DetachOutcome::AlreadyDetached => {
                json!({ "detached": true, "requestId": request_id })
            }
            DetachOutcome::NotRunning => json!({ "detached": false, "reason": "not_running" }),
            DetachOutcome::NotCaller => json!({ "detached": false, "reason": "not_caller" }),
            DetachOutcome::Stopped => json!({ "detached": false, "reason": "stopped" }),
            DetachOutcome::Failed(error)
                if prefrontal_core_store::CoreStoreError::is_move_frozen_message(&error) =>
            {
                json!({ "detached": false, "reason": "agent_move_frozen" })
            }
            DetachOutcome::Failed(error) => {
                eprintln!("[sidekick] could not record detached request {request_id}: {error}");
                json!({ "detached": false, "reason": "record_failed", "message": "Prefrontal could not record this sidekick request to run in the background. Ask again, or wait for the answer here." })
            }
        }
    }

    /// Read a detached gather for its caller, independently of worker task records.
    pub fn sidekick_wait_status(
        &self,
        request_id: &str,
        id: &str,
        caller_session: Option<&str>,
    ) -> Result<Value, ManagerOpError> {
        self.sidekick_result_status(request_id, id, caller_session, false)
    }

    /// Persist an owner's cancel before stopping the live handler.
    pub fn cancel_detached_sidekick(
        &self,
        request_id: &str,
        id: &str,
        caller_session: Option<&str>,
    ) -> Result<Value, ManagerOpError> {
        let caller_session = caller_session.unwrap_or_default();
        let (row, changed) = self
            .store
            .cancel_owned_sidekick_item(request_id, caller_session, now_ms())
            .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        let row = match row {
            SidekickRead::Missing => return Err(ManagerOpError {
                code: "not_found",
                message:
                    "No sidekick request has this id. Check the id from the handle you were given."
                        .into(),
            }),
            SidekickRead::Forbidden => {
                return Err(ManagerOpError {
                    code: "forbidden",
                    message: "Only the session that asked this sidekick request can cancel it."
                        .into(),
                })
            }
            SidekickRead::Owned(row) => row,
        };
        if changed {
            self.sidekick_inflight.cancel(request_id);
            return Ok(json!({ "id": id, "state": "cancelled", "cancelledBy": caller_session }));
        }
        Ok(json!({ "id": id, "state": "already_terminal", "finalState": row.state.as_str() }))
    }

    pub(crate) fn cancel_retired_sidekick(&self, request_id: &str) -> Result<bool, ManagerOpError> {
        let changed = self
            .store
            .cancel_retired_sidekick_item(request_id, now_ms())
            .map_err(ManagerOpError::store)?;
        Ok(self.sidekick_inflight.cancel_once(request_id) || changed)
    }

    /// `show` rereads a result without taking delivery; `wait` competes with the inbox.
    pub fn sidekick_result_status(
        &self,
        request_id: &str,
        id: &str,
        caller_session: Option<&str>,
        show: bool,
    ) -> Result<Value, ManagerOpError> {
        let caller_session = caller_session.unwrap_or_default();
        let (row, first_inline) = if show {
            self.store
                .show_sidekick_item(request_id, caller_session)
                .map(|row| (row, false))
        } else {
            self.store
                .read_sidekick_item(request_id, caller_session, Some(now_ms()))
        }
        .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        let row = match row {
            SidekickRead::Missing => return Ok(json!({ "id": id, "kind": "not_found" })),
            SidekickRead::Forbidden => return Ok(json!({ "id": id, "kind": "forbidden" })),
            SidekickRead::Owned(row) => row,
        };
        let status = match row.state {
            ItemState::Open => "running",
            ItemState::Done => "completed",
            ItemState::Cancelled => "cancelled",
            _ => "error",
        };
        let saved = self
            .sidekick_answer_directory()
            .join(format!("{request_id}.md"));
        let cancelled = row.state == ItemState::Cancelled;
        let (mut answer, saved_path) = if status == "running"
            || cancelled
            || row.state == ItemState::SessionEnded
        {
            (None, None)
        } else if show || first_inline {
            match std::fs::read_to_string(&saved) {
                Ok(answer) => (Some(answer), Some(saved.display().to_string())),
                Err(_) => (row.summary, None),
            }
        } else {
            let message = if let Some(time) = row.delivered_at_ms {
                let channel = if row.inline { "inline" } else { "as notice" };
                format!("This sidekick answer was already delivered {channel} (at {time}, Unix ms). Read it again with work(action=\"show\", id=\"{id}\").")
            } else {
                format!("This sidekick answer's notice hasn't reached you yet. Read the answer now with work(action=\"show\", id=\"{id}\").")
            };
            (Some(message), None)
        };
        let (tasks, kept_answer) = self
            .sidekick_task_details(request_id, row.state, now_ms(), show)
            .unwrap_or_else(|error| {
                tracing::warn!(%error, request_id, "sidekick task details unavailable");
                (json!([]), None)
            });
        let unfinished = cancelled || status == "running";
        if unfinished && show {
            answer = kept_answer;
        }
        let mut result = json!({
            "id": id, "kind": "visible", "source": "research",
            "task": {
                "id": id, "agent": "sidekick", "researchRequest": true,
                "status": status, "researchResult": answer,
                "researchTasks": tasks,
                "startedAt": row.opened_at_ms, "completedAt": row.ended_at_ms,
            }
        });
        if show {
            result["task"]["researchAsker"] = json!(row.context.asker);
            result["task"]["researchQuestion"] = json!(row.context.question);
            if status == "running" {
                let pauses = self
                    .store
                    .sidekick_pauses(request_id)
                    .unwrap_or_else(|error| {
                        tracing::warn!(%error, request_id, "sidekick pause details unavailable");
                        Vec::new()
                    });
                result["task"]["researchPauses"] = json!(pauses);
            }
        }
        if unfinished {
            // Partial answers come from the stored result of each task, not a combined answer file.
            result["task"]["researchResultPath"] = Value::Null;
        } else if row.worker_owned {
            let relative = format!("{}/{request_id}.md", crate::sidekick_answers::DIRECTORY);
            let checkout_path = row.more.filter(|path| path == &relative);
            result["task"]["researchResultPath"] = json!(checkout_path);
        } else if let Some(path) = saved_path.or(row.more) {
            result["task"]["researchResultPath"] = json!(path);
        }
        Ok(result)
    }

    /// Settle a detached request with its notice and start delivering it.
    pub fn finish_detached_sidekick(
        self: &Arc<Self>,
        request_id: &str,
        entry: &InflightSidekick,
        result: DetachedResult<'_>,
    ) {
        self.finish_detached_sidekick_with_progress(request_id, entry, result, None, None, None);
    }

    pub(super) fn finish_detached_sidekick_with_progress(
        self: &Arc<Self>,
        request_id: &str,
        entry: &InflightSidekick,
        result: DetachedResult<'_>,
        progress: Option<&super::sidekick_tool::SidekickProgress>,
        work_status: Option<&str>,
        answer_target: Option<&AnswerTarget>,
    ) {
        if entry.stopped {
            return;
        }
        let resolved;
        let target = if let Some(target) = answer_target.filter(|target| target.checkout.is_some())
        {
            target
        } else {
            let worker = answer_target.is_some_and(|target| target.worker)
                || request_id.starts_with("sk_worker_");
            let fallback = worker.then(|| entry.caller_directory.as_deref()).flatten();
            resolved =
                self.sidekick_answer_target(&entry.caller_session, worker, fallback.map(Path::new));
            &resolved
        };
        let (request, show_more, rest_not_kept) = sidekick_completion(
            request_id,
            result,
            work_status,
            &self.sidekick_answer_directory(),
            target,
        );
        let now = now_ms();
        let write = move |store: &prefrontal_core_store::AlfonsoCoreStore| {
            store.finish_sidekick_item(&request, show_more, rest_not_kept, now)
        };
        if self.retry_sidekick_write(request_id, write) {
            if let Some(progress) = progress {
                progress.caller_stage("record_written", "background answer committed");
                progress.caller_stage("notice_queued", "durable delivery pending");
            }
        }
    }

    /// Paths each task read via the relay, which survive a restart. Included
    /// in failure notices when the lanes left no partial answer.
    pub(crate) fn sidekick_relay_read_paths(&self, request_id: &str) -> Vec<String> {
        let mut paths = Vec::new();
        // Six is the lanes ceiling (`MAX_TASKS`); positions are one-based.
        for position in 1..=6u32 {
            let rows = self
                .store
                .sidekick_relay_reads(request_id, position)
                .unwrap_or_default();
            for row in rows {
                if let Ok(reads) =
                    serde_json::from_str::<Vec<crate::sidekick::lanes::SourceRead>>(&row)
                {
                    for read in reads {
                        let path = read.path.display().to_string();
                        if !path.trim().is_empty() && !paths.contains(&path) {
                            paths.push(path);
                        }
                    }
                }
            }
            if paths.len() >= 20 {
                break;
            }
        }
        paths.truncate(20);
        paths
    }

    /// Hand sidekick items to the next boot before stopping this process's handlers.
    pub fn interrupt_detached_sidekick_for_shutdown(&self) -> usize {
        match self
            .sidekick_inflight
            .shut_down(|| self.store.hand_sidekick_items_to_boot())
        {
            Ok(count) => count,
            Err(error) => {
                tracing::error!(%error, "could not hand sidekick items to boot");
                0
            }
        }
    }

    /// Reconcile sidekick requests before the module-gone watcher and task recovery run.
    pub(crate) fn recover_sidekick_items_on_boot(&self) -> Result<(usize, usize), ManagerOpError> {
        if self
            .store
            .active_computer_replacement()
            .map_err(ManagerOpError::store)?
            .is_some()
        {
            // The background cancellation loop stops these requests while the replacement is active.
            return Ok((0, 0));
        }
        let now = now_ms();
        let mut lost = 0;
        let mut retained = Vec::new();
        let mut ready = Vec::new();
        for row in self
            .store
            .sidekick_items_to_recover()
            .map_err(|error| ManagerOpError::invalid(error.to_string()))?
        {
            if self.sidekick_inflight.contains(&row.key) {
                retained.push(row.key);
                continue;
            }
            let request = row
                .request_json
                .as_deref()
                .and_then(super::sidekick_tool::review_inputs::decode_recovery);
            if let (Some(request), Some(directory), Some(session)) =
                (request, row.caller_directory, row.session)
            {
                if !self
                    .store
                    .resume_sidekick_item(&row.key)
                    .map_err(|error| ManagerOpError::invalid(error.to_string()))?
                {
                    continue;
                }
                let entry = InflightSidekick {
                    caller_session: session.clone(),
                    caller_harness: row.harness,
                    detached: true,
                    call_key: None,
                    stopped: false,
                    request_json: row.request_json,
                    caller_directory: Some(directory.clone()),
                };
                match self
                    .sidekick_inflight
                    .begin_resumed_detached(entry, &row.key)
                {
                    Ok(cancellation) => {
                        retained.push(row.key.clone());
                        ready.push((
                            row.key,
                            session,
                            request,
                            PathBuf::from(directory),
                            cancellation,
                        ));
                        continue;
                    }
                    Err(_) if self.sidekick_inflight.contains(&row.key) => {
                        retained.push(row.key);
                        continue;
                    }
                    Err(_) => {}
                }
            }
            lost += usize::from(
                self.store
                    .lose_sidekick_item_on_boot(&row.key, now)
                    .map_err(|error| ManagerOpError::invalid(error.to_string()))?,
            );
        }
        // Marking a request lost queues cancellation of its open runs. Keep
        // the resumed requests running so their readers can follow those runs.
        if let Err(error) = self.store.lose_agent_sidekick_work_on_boot(now, &retained) {
            tracing::warn!(%error, "sidekick detail recovery not written");
        }
        let started = ready.len();
        let closed = self.store.close_orphaned_sidekick_scopes_on_boot(now);
        if let Err(error) = closed {
            tracing::warn!(%error, "could not close orphaned sidekick scopes at startup");
        }
        if started != 0 {
            let runtime = Arc::new(self.clone());
            for (id, session, request, directory, cancellation) in ready {
                let runtime = Arc::clone(&runtime);
                tokio::spawn(runtime.rerun_detached_sidekick(
                    id,
                    session,
                    request,
                    directory,
                    cancellation,
                    false,
                ));
            }
        }
        Ok((started, lost))
    }

    /// Classify a lanes setup failure (`LeadOutcome::Error`) into the notice
    /// code the caller reads. Known setup prefixes keep their own code
    /// (`invalid_tasks`, `caller_directory_too_wide`); everything else maps
    /// to the runner, reader, budget, deadline or refusal family it belongs
    /// to. The message always repeats the cause in prose so the notice never
    /// shows a bare code.
    pub(crate) fn classify_sidekick_setup_failure(
        cause: &str,
        _report: &crate::sidekick::lanes::LaneReport,
    ) -> (&'static str, String, Option<String>) {
        let prefix = cause
            .split_once(": ")
            .map(|(prefix, _)| prefix)
            .unwrap_or("");
        let code: &'static str = match prefix {
            "invalid_tasks" => "invalid_tasks",
            "caller_directory_too_wide" => "caller_directory_too_wide",
            "request_form_removed" => "request_form_removed",
            "review_target_unresolved" => MODEL_REFUSAL_CODE,
            "review_nothing_captured" => MODEL_REFUSAL_CODE,
            "deadline" => DEADLINE_CODE,
            _ => {
                if cause.contains("budget") {
                    BUDGET_CODE
                } else if cause.contains("deadline") {
                    DEADLINE_CODE
                } else if cause.contains("refus") {
                    MODEL_REFUSAL_CODE
                } else if cause.contains("read") || cause.contains("capture") {
                    READER_ERROR_CODE
                } else {
                    RUNNER_ERROR_CODE
                }
            }
        };
        // Runner failures keep the runner's text; the lanes already include
        // the route and reason in `cause`.
        (code, cause.to_string(), None)
    }

    /// Rerun one interrupted or held detached request under its original id. The
    /// caller already waits on that id via `work(wait)` or its notice, so the
    /// same id keeps that wait resolving. `held` means no restart came between:
    /// this process suspended the request for a held turn.
    pub(super) async fn rerun_detached_sidekick(
        self: Arc<Self>,
        request_id: String,
        caller_session: String,
        request: (
            Vec<crate::sidekick::lanes::Task>,
            super::sidekick_tool::review_inputs::ReviewInputs,
        ),
        caller_directory: PathBuf,
        cancellation: tokio::sync::watch::Receiver<bool>,
        held: bool,
    ) {
        use super::sidekick_tool::{SidekickCall, SidekickProgress};
        use crate::sidekick::lanes::{LaneRequest, LeadOutcome};
        let (tasks, review_inputs) = request;
        let progress = SidekickProgress::new(&request_id, &caller_session);
        if !held {
            progress.caller_stage(
                "request_resume",
                "a restart interrupted it; reattaching to the lanes' runs",
            );
        }
        let cancelled = cancellation.clone();
        let call = SidekickCall {
            request_id: request_id.clone(),
            request: LaneRequest {
                tasks,
                caller_directory: caller_directory.clone(),
                today: crate::sidekick::lanes::today(),
            },
            caller_session: caller_session.clone(),
            cancellation,
            progress: progress.clone(),
            module: None,
            review_inputs,
        };
        let engine =
            super::sidekick_lanes_runtime::LanesEngine::for_detached_recovery(self.clone());
        // Run the lanes; a panic becomes a runner failure with the runner's
        // text, never a bare interruption.
        use super::sidekick_tool::SidekickEngine;
        let outcome: Result<LeadOutcome, String> =
            match tokio::spawn(async move { engine.run(call).await }).await {
                Ok(outcome) => Ok(outcome),
                Err(error) => Err(error.to_string()),
            };
        if self.sidekick_inflight.is_suspended(&request_id) {
            let _ = self.sidekick_inflight.settle(&request_id);
            self.wake_held_sidekicks();
            return;
        }
        // The interrupted run left its detail row running, whether it was held or
        // a restart ended it.
        let status = match &outcome {
            _ if *cancelled.borrow() => "cancelled",
            Ok(LeadOutcome::Completed { report, .. } | LeadOutcome::Partial { report, .. }) => {
                report.status()
            }
            Ok(LeadOutcome::Error { cause, .. })
                if cause == super::sidekick_lanes_runtime::termination::CALLER_ENDED =>
            {
                "cancelled"
            }
            _ => "failed",
        };
        self.deliver_resumed_sidekick(&request_id, outcome, &progress);
        // After the delivery, because only then is it settled whether the answer
        // or a concurrent cancellation won.
        if let Err(error) = self
            .store
            .finish_resumed_sidekick_work(&request_id, status, now_ms())
        {
            tracing::warn!(%error, request_id, "a resumed sidekick request's end was not recorded");
        }
    }

    /// Settle a resumed request and send its caller the answer.
    fn deliver_resumed_sidekick(
        self: &Arc<Self>,
        request_id: &str,
        outcome: Result<crate::sidekick::lanes::LeadOutcome, String>,
        progress: &super::sidekick_tool::SidekickProgress,
    ) {
        use crate::sidekick::lanes::LeadOutcome;
        // The boot row is `interrupted`; settling it removes the in-flight
        // guard and delivers the notice once. A concurrent cancel wins and
        // the rerun's answer is dropped, matching the foreground race.
        let Some(entry) = self.sidekick_inflight.settle(request_id) else {
            return;
        };
        self.wake_held_sidekicks();
        if entry.stopped {
            return;
        }
        let relay_reads = self.sidekick_relay_read_paths(request_id);
        // Keep the outcome alive while the borrowed result composes the notice.
        match outcome {
            Ok(LeadOutcome::Error { cause, .. })
                if cause == super::sidekick_lanes_runtime::termination::CALLER_ENDED =>
            {
                self.cancel_sidekick_callback(request_id);
            }
            Ok(LeadOutcome::Completed { text, report }) => {
                self.finish_detached_sidekick_with_progress(
                    request_id,
                    &entry,
                    DetachedResult::answer(&text, report.full_map_answer.as_deref(), false),
                    Some(progress),
                    Some(report.status()),
                    None,
                );
                // `text` and `report` drop here after the notice was committed.
                let _ = report;
                let _ = text;
            }
            Ok(LeadOutcome::Partial { text, report }) => {
                self.finish_detached_sidekick_with_progress(
                    request_id,
                    &entry,
                    DetachedResult::answer(&text, report.full_map_answer.as_deref(), true),
                    Some(progress),
                    Some(report.status()),
                    None,
                );
                let _ = report;
                let _ = text;
            }
            Ok(LeadOutcome::Error { cause, report }) => {
                let (code, message, partial) =
                    Self::classify_sidekick_setup_failure(&cause, &report);
                // `cause` owns `code` when it is a prefix; keep both alive.
                self.finish_detached_sidekick_with_progress(
                    request_id,
                    &entry,
                    DetachedResult::Failed {
                        code,
                        message,
                        partial,
                        reads: relay_reads,
                    },
                    Some(progress),
                    None,
                    None,
                );
                let _ = report;
                let _ = cause;
            }
            Ok(LeadOutcome::Refused { error, .. }) => {
                self.finish_detached_sidekick_with_progress(
                    request_id,
                    &entry,
                    DetachedResult::Failed {
                        code: error.code,
                        message: error.message,
                        partial: None,
                        reads: Vec::new(),
                    },
                    Some(progress),
                    None,
                    None,
                );
            }
            Err(error) => {
                self.finish_detached_sidekick_with_progress(
                    request_id,
                    &entry,
                    DetachedResult::Failed {
                        code: RUNNER_ERROR_CODE,
                        message: format!("runner error: sidekick research task failed: {error}"),
                        partial: None,
                        reads: relay_reads,
                    },
                    Some(progress),
                    None,
                    None,
                );
            }
        }
    }

    pub(crate) fn prune_sidekick_artifacts(&self) {
        let now = now_ms();
        // A worker's call record answers for an interrupted run, which core resumes within
        // minutes; a week covers any resume and any repeat of the same dispatch.
        if let Err(error) = self
            .store
            .prune_worker_tool_calls(now.saturating_sub(7 * DELIVERED_RETENTION_MS))
        {
            eprintln!("[sidekick] prune of worker call records failed: {error}");
        }
        let trace_directory = self
            .core_ctx
            .sqlite_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("sidekick-traces");
        // Settle comparison reports share the data folder with the traces and
        // answers, so the same bounded sweep reclaims them.
        let comparisons_directory = prefrontal_base::artifacts_v2::artifact_store_location()
            .join("integration-comparisons");
        self.sidekick_artifact_sweep.schedule(
            Arc::clone(&self.store),
            trace_directory,
            self.sidekick_answer_directory(),
            comparisons_directory,
        );
    }

    /// Prune `awaited_work` rows, then delete the data-folder answer copy of every
    /// sidekick request whose row went. `work(show)` reads a copy only through
    /// its row, so once the row is gone nothing can read the copy again. A copy
    /// this misses (a failed removal, or a crash before it) is left to
    /// the orphan answer sweep.
    pub(crate) fn prune_awaited_work_and_answer_copies(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        let (_, deleted) = self
            .store
            .prune_awaited_work_reporting_deleted(now, limit)?;
        let directory = self.sidekick_answer_directory();
        for (module, key) in deleted {
            if module == SIDEKICK_ITEM_MODULE && is_answer_key(&key) {
                remove_answer_copy(&directory.join(format!("{key}.md")));
            }
        }
        if let Err(error) = self.store.compact_released_sidekick_journals() {
            tracing::warn!(%error, "could not compact released sidekick journals; the next pass retries");
        }
        Ok(())
    }
}

/// A request id as `sidekick_answers::save` accepts it, so it names one file.
fn is_answer_key(key: &str) -> bool {
    !key.is_empty()
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn remove_answer_copy(path: &Path) {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => eprintln!(
            "[sidekick] could not remove saved answer {}: {error}",
            path.display()
        ),
    }
}

/// Ask-shaped routing facts so the notice resolves its session's host the way
/// answered asks do, without inserting an ask row.
#[cfg(test)]
#[path = "sidekick_detach_tests.rs"]
mod tests;
