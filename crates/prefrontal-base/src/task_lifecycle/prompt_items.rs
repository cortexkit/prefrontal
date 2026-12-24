use crate::llm_runner_consumer::LlmRunnerRunState;
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::work_delivery_items::QueuedTask;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::failure_detail::render_failure_detail;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::canonical::CanonicalMessage;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::CampaignDeliveryRejectionOutcome;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

#[cfg(all(test, unix))]
#[path = "completion_tests.rs"]
mod completion_tests;

/// How long a launch RPC waits for the spawned start (create round-trip) before replying an
/// honest `starting` and detaching. Must clear the subc-client's 10s per-request budget with
/// margin; an idle host binds in well under a second, so only burst launches hit this.
pub const LAUNCH_REPLY_BUDGET_MS: u64 = 6_000;

pub const PROMPT_REPLY_BUDGET_MS: u64 = LAUNCH_REPLY_BUDGET_MS;

/// The parent-answer revival pass is not on a request clock, so it waits out a
/// slow follow-up preflight rather than reading a `starting` receipt: two host
/// reads at their own 10 s call timeouts plus the dispatch budget fit inside.
pub const PARENT_ANSWER_REPLY_BUDGET_MS: u64 = 90_000;

pub const CANCEL_REPLY_BUDGET_MS: u64 = LAUNCH_REPLY_BUDGET_MS;

pub const PARENT_TERMINAL_SUPPRESSED: &str = "parent_terminal_suppressed";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromptDeliveryDisposition {
    WaitingOnRun {
        run_id: String,
    },
    Delivered,
    Pending,
    Terminal {
        code: String,
        detail: Option<String>,
    },
    Unreadable {
        error: String,
    },
    TimedOut {
        reply: Value,
    },
}

/// The tri-state result of the gate eval's pre-read awaiting-parent check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AwaitingCheck {
    Awaiting,
    NotAwaiting,
    Unknown,
}

/// The disposition of an initial-prompt dispatch (the worker's first task message).
pub enum InitialPromptOutcome {
    /// Recorded + sent/ambiguous (or no prompt to send) → proceed to Running.
    Durable,
    /// The host PERMANENTLY rejected the prompt (invalid payload / session missing / agent not
    /// found) → fail the task + abort the bound session (a redrive re-serves the same rejection).
    TerminalFailure,
    /// A permanent send refusal, with the code and size retained at the launch boundary.
    SendFailure { code: String, message: String },
    /// A catalog role check, or a capability the worker inherits from its Fonso
    /// and can't have, refuses before the runner receives the first prompt.
    RoleRefusal(crate::persona::wire::WireError),
    /// A Broca mason cannot launch with a fetch plan, and never launches without one. Fail the
    /// task like `TerminalFailure`, with this reason (`<code>: <cause>`, such as
    /// `plan_unavailable: …`, `plan_stale_after_retry: …` or Broca's own `fetch_unavailable: …`)
    /// as its error, so the launching head is told why.
    PlanFailure(String),
    /// Transient (NotSent / channel down) → keep the task `starting`; recovery re-dispatches.
    RetryLater,
}

/// How many launch attempts of one run may find a Broca mason's plan transiently
/// unavailable (Broca unreachable, or a provider preflight past its deadline with no
/// earlier manifest cached) before the launch fails as `plan_unavailable`. Each attempt
/// already waited out a full preflight deadline, and a provider that restarts is normally
/// answered on the next recovery pass, so a third consecutive miss means the provider is
/// down rather than slow. Failing then names the cause well inside the initial-prompt
/// give-up (`INITIAL_PROMPT_RECONCILE_DEADLINE_MS`), which would otherwise end the launch
/// as a bare `initial_prompt_undeliverable`.
pub const BROCA_MASON_PLAN_TRANSIENT_ATTEMPTS: u64 = 3;

/// Task progress key counting the current run's transiently failed plan compositions.
pub const BROCA_PLAN_TRANSIENT_KEY: &str = "brocaPlanTransientAttempts";

pub const LAUNCH_SCOPE_SYNC_PENDING: &str = "launch_scope_sync_pending";

/// The message of a terminal effect's recorded error: its `message` member, or the raw
/// text when it is not that JSON shape.
pub fn terminal_effect_message(error_json: Option<&str>) -> String {
    let Some(raw) = error_json else {
        return String::new();
    };
    serde_json::from_str::<Value>(raw)
        .ok()
        .and_then(|value| {
            value
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| raw.to_string())
}

/// Launch replies carry diagnostic JSON, but parent notices need a readable reason rather
/// than a wire payload that obscures whether any worker actually started.
pub fn retry_launch_failure_reason(raw: &str) -> String {
    let Ok(value) = serde_json::from_str::<Value>(raw) else {
        return render_failure_detail(
            raw.strip_prefix("retry_preservation_failed: ")
                .unwrap_or(raw),
        );
    };
    if value.get("code").and_then(Value::as_str) == Some("worktree_plan_timeout") {
        return "the worktree could not be prepared before the launch deadline; Git may be slow or unresponsive".to_string();
    }
    value
        .get("error")
        .and_then(Value::as_str)
        .or_else(|| value.get("message").and_then(Value::as_str))
        .or_else(|| {
            value
                .get("error")
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
        })
        .filter(|reason| !reason.trim().is_empty())
        .map(render_failure_detail)
        .unwrap_or_else(|| "the launch failed before a worker could start".to_string())
}

/// The precise outcome of a state-machine transition. Cleanup of shared state (slot,
/// candidacy, queue) happens ONLY on `Applied`; `Lost` and `Illegal` own nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransitionResult {
    /// Our CAS won: we own the transition and may run its side effects.
    Applied,
    /// Another writer moved the row between our read and write: we own nothing.
    Lost,
    /// The (state, event) edge is illegal from the row's current state. `observed_state` lets
    /// the caller tell a benign "already terminal" from a real wrong-state bug (and recognize
    /// the expected `completing`-fence rejection).
    Illegal { observed_state: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionFreshness {
    /// The event-fed fast path must preserve its candidacy generation through the claim CAS.
    EventPlane { gate_epoch: u64 },
    /// A disappearance confirmed by the substrate cannot emit another candidacy event.
    ConfirmedGone,
    /// The maintenance floor proved completion directly from durable row and transcript truth.
    EventIndependentSweep,
    /// A named Broca run ended; later task or run-state writes invalidate this completion proof.
    BrocaTerminal {
        row_version: i64,
        substrate_run_hash: [u8; 32],
    },
    /// A durable declaration survives a confirmed unavailable session, but its
    /// awaited results can no longer be acted on by this runner.
    BrocaDeclaredRunnerGone {
        row_version: i64,
        substrate_run_hash: [u8; 32],
    },
    /// The owner releases a proven terminal outcome; the claim atomically ends
    /// its hold and retires obsolete instructions with their durable report.
    OwnerPausedTerminal {
        row_version: i64,
        substrate_run_hash: [u8; 32],
        paused_at: i64,
    },
    /// A durable reconciliation proved completion from the row at this version; any later write
    /// to the row invalidates the proof.
    AtRowVersion { row_version: i64 },
}

impl CompletionFreshness {
    pub fn broca_run_hash(task: &ManagerTaskRecord) -> [u8; 32] {
        *blake3::hash(
            task.substrate_run_json
                .as_deref()
                .unwrap_or_default()
                .as_bytes(),
        )
        .as_bytes()
    }

    pub fn broca_terminal(task: &ManagerTaskRecord) -> Self {
        Self::BrocaTerminal {
            row_version: task.row_version,
            substrate_run_hash: Self::broca_run_hash(task),
        }
    }

    pub fn gate_epoch(self) -> Option<u64> {
        match self {
            Self::EventPlane { gate_epoch } => Some(gate_epoch),
            Self::ConfirmedGone
            | Self::EventIndependentSweep
            | Self::BrocaTerminal { .. }
            | Self::BrocaDeclaredRunnerGone { .. }
            | Self::OwnerPausedTerminal { .. }
            | Self::AtRowVersion { .. } => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotifyDeliveryDecision {
    Deliver,
    Suppressed,
    Deferred,
}

/// The result of confirming whether a status-map-absent session is truly gone (crashed).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionGoneConfirm {
    /// The session no longer exists → a real crash.
    Gone,
    /// The session still exists → a transient status blip; reset the missed-poll counter.
    StillExists,
    /// The existence read itself failed → leave it for the next sweep.
    Unconfirmed,
}

/// Primary sessions have no manager task row, so their board sampler supplies the
/// directory and harness that it already knows instead of forcing a task lookup.
pub enum SessionLivenessMetadata<'a> {
    ManagedTask,
    Known {
        canonical_root: &'a str,
        harness: &'a str,
        project_id_hint: Option<String>,
    },
}

/// The deterministic create_token for a task: derived ONLY from the stable task_id,
/// so launch, the promote pass, and a restart-requeue all compute the identical token →
/// identical create effect_id + title → the dedup + create-reconcile chain holds and a
/// re-dispatch can never double-spawn.
pub fn deterministic_create_token(task_id: &str) -> String {
    format!("ct-{task_id}")
}

/// Refusal code of a work-run retry while another execution of the item is live.
pub const EXECUTION_LIVE: &str = "execution_live";

/// `last_error` prefix of a never-started execution a work-run retry replaced.
pub const SUPERSEDED_BY_RETRY: &str = "superseded_by_retry";

/// The `resolution` recorded on the open asks of an execution that just ended: the
/// asks close because their worker is gone, and the resolution says how it went.
pub fn ask_close_resolution(terminal_reason: &str, last_error: Option<&str>) -> String {
    if last_error.is_some_and(|error| error.starts_with(SUPERSEDED_BY_RETRY)) {
        "execution_superseded".to_string()
    } else {
        format!("execution_{terminal_reason}")
    }
}

/// Never-started executions a work-run retry took out of the launch queue in order
/// to replace them. While held they are listed as starts in flight, so neither the
/// promote pass nor the orphaned-pending reconciler starts them. Dropping the claim
/// puts every execution not recorded in `cancelled` back in the launch queue, so a
/// refused retry (including one whose later cancel failed after an earlier one
/// landed) leaves each uncancelled execution queued as it was and never requeues one
/// it already cancelled.
pub struct SupersedeClaim {
    pub queued: Arc<Mutex<HashMap<String, QueuedTask>>>,
    pub starts_in_flight: Arc<Mutex<std::collections::HashSet<String>>>,
    pub claimed: Vec<(String, QueuedTask, ManagerTaskRecord)>,
    pub cancelled: std::collections::HashSet<String>,
}

impl Drop for SupersedeClaim {
    fn drop(&mut self) {
        for (id, entry, _) in self.claimed.drain(..) {
            // Requeue before clearing the start marker, so the execution is always in at
            // least one of the two sets (otherwise the orphaned-pending reconciler could
            // requeue it at the back of the queue).
            if !self.cancelled.contains(&id) {
                if let Ok(mut queued) = self.queued.lock() {
                    queued.entry(id.clone()).or_insert(entry);
                }
            }
            if let Ok(mut set) = self.starts_in_flight.lock() {
                set.remove(&id);
            }
        }
    }
}

/// What the retry reply says about one replaced never-started execution: its id, when
/// it was queued, and its own addenda, each marked kept when the new brief carries it.
pub fn superseded_pending_report(previous: &ManagerTaskRecord, carried: &[String]) -> Value {
    let addenda: Vec<String> = previous
        .initial_prompt_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|body| body.get("retryAddenda").and_then(Value::as_array).cloned())
        .map(|list| {
            list.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    json!({
        "backgroundTaskId": previous.background_task_id,
        "queuedAt": previous.queued_at,
        "addenda": addenda.iter().map(|text| json!({"text": text, "kept": carried.contains(text)})).collect::<Vec<_>>(),
        "addendaRecorded": previous.initial_prompt_json.as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .is_some_and(|body| body.get("retryAddenda").is_some())
            // A brief with no addendum section had nothing to record.
            || !previous.prompt.as_deref().unwrap_or_default().contains("## Retry addendum"),
    })
}

/// Notice lines for the never-started executions a retry replaced, one per execution.
pub fn superseded_pending_lines(decision: &Value) -> Vec<String> {
    decision["supersededPending"].as_array().into_iter().flatten().map(|entry| {
        let id = entry["backgroundTaskId"].as_str().unwrap_or("unknown");
        let addenda = entry["addenda"].as_array().cloned().unwrap_or_default();
        let kept = addenda.iter().filter(|addendum| addendum["kept"] == true).count();
        let summary = if addenda.is_empty() && entry["addendaRecorded"] != true {
            "its addenda were not recorded, so none were carried; restate any still needed".to_string()
        } else if addenda.is_empty() {
            "it had no addenda".to_string()
        } else {
            let listed = addenda.iter().enumerate().map(|(index, addendum)| {
                let text = addendum["text"].as_str().unwrap_or_default();
                let first = text.lines().find(|line| !line.trim().is_empty()).unwrap_or_default().trim();
                let first: String = if first.chars().count() > 80 { format!("{}…", first.chars().take(80).collect::<String>()) } else { first.to_string() };
                format!("{}) {} \"{first}\"", index + 1, if addendum["kept"] == true { "kept" } else { "NOT carried" })
            }).collect::<Vec<_>>().join("; ");
            format!("earlier addenda carried forward into this brief: {kept} of {}: {listed}", addenda.len())
        };
        format!("Replaced never-started execution {id}: it was cancelled before it started and its open asks were closed; {summary}.")
    }).collect()
}

/// Stable work-plane execution identity. A retry of one item attempt reaches the
/// same manager row even when the first launch acknowledgement was indeterminate.
pub fn deterministic_work_execution_task_id(work_item_id: &str, generation: i64) -> String {
    let digest = format!(
        "{:x}",
        Sha256::digest(format!("work-execution-v1\0{work_item_id}\0{generation}").as_bytes())
    );
    format!("bg_{}", &digest[..16])
}

/// The directory a child launch runs in: the parent worker's worktree when the
/// parent has one that is still on disk, otherwise the caller's request. The
/// request is only a hint because the plugin instance serving a worktree-bound
/// worker's tool call can be the project root's (tool registration is last-wins
/// across instances), whose directory-scoped session lookup falls back to the
/// project root; the ledger's worktree path is the authority.
pub fn child_launch_directory(
    requested: &str,
    parent_worktree_path: Option<&str>,
    is_dir: impl Fn(&str) -> bool,
) -> String {
    match parent_worktree_path {
        Some(path) if !path.is_empty() && is_dir(path) => path.to_string(),
        _ => requested.to_string(),
    }
}

/// How many uncommitted parent paths the launch notice names before summarizing the rest.
pub const UNCOMMITTED_PARENT_NOTICE_CAP: usize = 10;

pub struct StandaloneRetryPolicy {
    pub previous: String,
    pub state: String,
    pub declared: Value,
    pub preserve: bool,
    pub carry: bool,
    pub blocked_commitless: bool,
    pub reason: &'static str,
}

impl StandaloneRetryPolicy {
    pub fn continued_by_owner(mut self) -> Self {
        self.preserve = true;
        self.carry = true;
        self.reason = "continue_from";
        self
    }

    /// Continue a completed execution whose task branch (or reclaimed-delivery ref) still holds
    /// commits past its dispatch base that the integration ref does not contain. Its newest
    /// declaration may be a report-only round that named no commit, or an execution continued
    /// from an earlier one may never have declared the commits it carries; either way the
    /// branch tip is the delivery, and starting fresh at the dispatch base would drop it.
    pub fn continued_for_unintegrated_commits(mut self) -> Self {
        self.preserve = true;
        self.carry = true;
        self.reason = "unintegrated_commits_on_task_branch";
        self
    }

    pub fn classify(task: &ManagerTaskRecord, declaration: &Value, open_unsettled: bool) -> Self {
        let state = task.public_state_token();
        // Manager cleanup can finalize an execution without settling its graph item.
        // Keep that distinction in the reason while retaining the same retry eligibility.
        let eligible = open_unsettled && task.finalized_at.is_none();
        // Runner completion and the worker's disposition are independent: a blocked
        // commitless report ends the turn without delivering an accepted implementation.
        let blocked_commitless = state == "completed"
            && declaration["status"] == "blocked"
            && declaration["commit_sha"].as_str() == Some("")
            && declaration["completion_arm"] == crate::finalization_contract::COMMITLESS_REPORT
            && declaration["delivery_source"] == crate::finalization_contract::COMMITLESS_REPORT;
        // The listed terminal reasons identify manager stops for missing delivery,
        // quota exhaustion or stalled work, not an owner's request to stop. Only
        // those reasons carry cancelled work; other cancellations retain recovery
        // bytes without authorizing continuation.
        let core_cancelled = state == "cancelled"
            && matches!(
                task.terminal_reason.as_deref(),
                Some(
                    crate::finalization_contract::OUTPUT_CONTRACT_MISSING
                        | crate::finalization_contract::DECLARED_UNCOMMITTED
                        | crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED
                        | "stalled"
                )
            );
        // A host crash or an exhausted fleet-resume cap suspends the worker for parent inspection,
        // rather than ending its execution. An explicit `work run` request carries its preserved
        // work; recovery of a queued retry must wait for a renewed request after a host crash.
        let review_parked = crate::worker_liveness::host_crash::is_parked(task);
        let fleet_cap_parked = review_parked
            && task
                .progress_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .is_some_and(|progress| {
                    progress[crate::worker_liveness::host_crash::HOLD_KEY]["noticeKind"]
                        == "fleet_interruption_limit"
                });
        // A successful delivery can be retried only while its commit remains on the
        // task branch and outside the integration ref. Failed or blocked dispositions
        // keep their existing branch-reachability rule.
        let task_branch_delivery_commit = if eligible
            && state == "completed"
            && matches!(
                declaration["status"].as_str(),
                Some("completed" | "failed" | "blocked")
            ) {
            match (
                declaration["commit_sha"]
                    .as_str()
                    .filter(|commit| !commit.is_empty()),
                task.worktree_json.as_deref(),
            ) {
                (Some(commit), Some(raw_worktree)) => {
                    serde_json::from_str::<crate::worktree::TaskWorktree>(raw_worktree)
                        .ok()
                        .is_some_and(|worktree| {
                            crate::worktree::is_ancestor(
                                &worktree.repo_root,
                                commit,
                                &format!("refs/heads/{}", worktree.branch),
                            )
                            .unwrap_or(false)
                        })
                }
                _ => false,
            }
        } else {
            false
        };
        let completed_delivery_commit = task_branch_delivery_commit
            && declaration["status"] == "completed"
            && task
                .worktree_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<crate::worktree::TaskWorktree>(raw).ok())
                .is_some_and(|worktree| {
                    declaration["commit_sha"].as_str().is_some_and(|commit| {
                        !crate::worktree::is_worktree_commit_integrated(&worktree, commit)
                    })
                });
        let failed_delivery_commit = task_branch_delivery_commit
            && matches!(declaration["status"].as_str(), Some("failed" | "blocked"));
        let preserve = eligible
            && (review_parked
                || blocked_commitless
                || completed_delivery_commit
                || failed_delivery_commit
                || crate::task_lifecycle::state_token::is_unsuccessful_stored_state(state));
        let carry = preserve && (state != "cancelled" || core_cancelled);
        Self {
            previous: task.background_task_id.clone(),
            state: state.into(),
            declared: json!({"status": declaration["status"], "commitSha": declaration["commit_sha"],
                "completionArm": declaration["completion_arm"], "deliverySource": declaration["delivery_source"]}),
            preserve,
            carry,
            blocked_commitless,
            reason: if !open_unsettled {
                "item_or_execution_settled"
            } else if task.finalized_at.is_some() {
                if state == "cancelled" && !core_cancelled {
                    "owner_or_unknown_cancellation"
                } else {
                    "execution_finalized"
                }
            } else if fleet_cap_parked {
                "head_confirmed_fleet_interruption_retry"
            } else if review_parked {
                "head_confirmed_host_crash_retry"
            } else if blocked_commitless {
                "blocked_commitless_report"
            } else if completed_delivery_commit {
                "completed_delivery_commit_on_task_branch"
            } else if failed_delivery_commit {
                "failed_delivery_commit_on_task_branch"
            } else if core_cancelled {
                "core_cancellation"
            } else if carry {
                "runner_failure"
            } else if preserve {
                "owner_or_unknown_cancellation"
            } else {
                "not_continuable"
            },
        }
    }

    pub fn decision(
        &self,
        carry: bool,
        preserved: Option<&crate::worktree::RetryPreservation>,
        review_base: &str,
        error: Option<&String>,
    ) -> Value {
        json!({
            "previousExecution": self.previous,
            "state": self.state,
            "declaredDisposition": self.declared,
            "action": if carry { "continue" } else { "fresh" },
            "reason": self.reason,
            "preservedTip": preserved.map(|tip| &tip.tip),
            "preservedRef": preserved.map(|_| crate::worktree::reclaimed_delivery_ref(&self.previous)),
            "reattachedAt": preserved.and_then(|tip| tip.reattached_at.as_deref()),
            "reviewBase": review_base,
            "skippedPaths": preserved.map(|tip| tip.skipped_paths.clone()).unwrap_or_default(),
            "preservationError": error,
        })
    }
}

pub struct StandaloneRetryBase {
    pub recovery: String,
    pub tip: Result<crate::worktree::RetryPreservation, String>,
    pub dispatch_base: Option<String>,
    pub fresh_base: Option<String>,
    pub policy: StandaloneRetryPolicy,
    /// The caller named a base and the previous attempt had no commits of its own, so the
    /// retry starts fresh from that base instead of continuing the preserved state.
    pub requested_base_fresh: bool,
    /// The preserved tip has the same tree as the dispatch base: the previous attempt's
    /// commits past that base, if any, change no files.
    pub tip_changes_no_files: bool,
    /// No base was named and the preserved tip changes no files, so the retry starts fresh
    /// from the dispatch base instead of continuing the preserved tip.
    pub dispatch_base_fresh: bool,
}

/// A retry named a base, but continuing the previous attempt's commits would ignore it.
pub const RETRY_BASE_WITH_COMMITS: &str = "retry_base_ignored_with_commits";

impl StandaloneRetryBase {
    pub fn carried_tip(&self) -> Option<&String> {
        self.tip
            .as_ref()
            .ok()
            .filter(|_| self.policy.carry)
            .map(|preserved| &preserved.tip)
    }

    /// Stop carrying the preserved tip of a previous attempt that made no commits: the new
    /// worktree is then cut from the requested base, and its diff is reviewed against that base.
    pub fn start_fresh_from_requested_base(&mut self) {
        self.policy.carry = false;
        self.policy.reason = "requested_base_without_commits";
        self.requested_base_fresh = true;
    }

    /// Stop carrying a preserved tip whose commits past the dispatch base change no files:
    /// the new worktree is cut from that dispatch base and reviewed against it.
    pub fn start_fresh_from_dispatch_base(&mut self) {
        self.policy.carry = false;
        self.policy.reason = "preserved_tip_without_changes";
        self.fresh_base = self.dispatch_base.clone();
        self.dispatch_base_fresh = true;
    }

    pub fn notice(&self, base_sha: &str) -> String {
        let mut notice = match &self.tip {
            Ok(preserved) if self.requested_base_fresh => format!(
                "Retry starts fresh from the requested base {base_sha}: the previous attempt made no commits past its dispatch base {}. Its uncommitted changes were preserved at tip {} but were not carried. Recovery: {}.",
                self.dispatch_base.as_deref().unwrap_or("not recorded"), preserved.tip, self.recovery
            ),
            Ok(preserved) if self.dispatch_base_fresh => format!(
                "Retry starts fresh from its dispatch base {base_sha}: the previous attempt made no commits that change files past that base, so its preserved tip {} was not carried. Recovery: {}.",
                preserved.tip, self.recovery
            ),
            Ok(preserved) if !self.policy.carry => format!(
                "Retry starts fresh from base {base_sha} after cancellation; the previous attempt's changes were preserved at tip {} but were not carried. Recovery: {}.",
                preserved.tip, self.recovery
            ),
            Ok(preserved) => match &preserved.carried {
                crate::worktree::Carried::HeldBack { reason, .. } => format!(
                    "Retry starts from newer tip {base_sha}; the previous attempt's uncommitted changes were held back ({reason}). Recovery: {}.",
                    self.recovery
                ),
                crate::worktree::Carried::All => format!(
                    "Retry starts from preserved previous attempt at tip {base_sha}, including its uncommitted changes; recorded dispatch base {}. Recovery: {}.",
                    self.dispatch_base.as_deref().unwrap_or("not recorded"), self.recovery
                ),
            },
            Err(error) => format!(
                "WARNING: retry starts from base {base_sha}; the previous attempt's changes were not carried ({error}). Recovery location (ref may be unavailable): {}.",
                self.recovery
            ),
        };
        if let Ok(preserved) = &self.tip {
            if !preserved.skipped_report.is_empty() {
                notice.push('\n');
                notice.push_str(&preserved.skipped_report);
            }
        }
        notice
    }

    pub fn decision(&self, review_base: &str) -> Value {
        self.policy.decision(
            self.carried_tip().is_some(),
            self.tip.as_ref().ok(),
            review_base,
            self.policy
                .preserve
                .then(|| self.tip.as_ref().err())
                .flatten(),
        )
    }
}

/// First line of a retry decision notice when the retry continues the previous execution's
/// work. The detail line follows it unchanged.
pub const RETRY_DECISION_CONTINUED_LINE: &str =
    "This retry continues the previous attempt's work: its branch tip and files are in the checkout.";
/// First line of a retry decision notice when the retry starts fresh. The detail line follows it
/// unchanged.
pub const RETRY_DECISION_FRESH_LINE: &str =
    "This retry starts fresh at the review base: nothing from the previous attempt is in the checkout.";

pub fn attach_retry_decision(reply: &mut Value, decision: &Option<Value>) {
    if let Some(decision) = decision {
        reply["retryDecision"] = decision.clone();
        let mut lines = Vec::new();
        // A retry with no preserved-attempt policy can still carry a replacement report.
        if decision.get("previousExecution").is_some() {
            // The decision goes first, on its own line, so a reader sees it before the details.
            lines.push(
                if decision["action"] == "continue" {
                    RETRY_DECISION_CONTINUED_LINE
                } else {
                    RETRY_DECISION_FRESH_LINE
                }
                .to_string(),
            );
            let reattached = decision["reattachedAt"]
                .as_str()
                .map(|sha| format!("; branch reattached at {sha}"))
                .unwrap_or_default();
            lines.push(format!(
                "Retry decision: previous={} state={} declared={} action={} reason={} tip={} ref={} review_base={} skipped={}{reattached}",
                decision["previousExecution"].as_str().unwrap_or("unknown"),
                decision["state"].as_str().unwrap_or("unknown"), decision["declaredDisposition"],
                decision["action"].as_str().unwrap_or("unknown"), decision["reason"].as_str().unwrap_or("unknown"),
                decision["preservedTip"].as_str().unwrap_or("none"), decision["preservedRef"].as_str().unwrap_or("none"),
                decision["reviewBase"].as_str().unwrap_or("unknown"), decision["skippedPaths"],
            ));
        }
        lines.extend(superseded_pending_lines(decision));
        if !lines.is_empty() {
            reply["retryDecisionNotice"] = json!(lines.join("\n"));
        }
    }
}

/// The launch-reply line naming parent files the worker's base does not contain, or `None`
/// when the parent was clean. A launch without a named base is cut from a committed base,
/// so these edits never reach the worker; naming them lets the caller cancel at once if the
/// worker needed one. The caller prints this line verbatim.
pub fn render_uncommitted_parent_notice(entries: &[String]) -> Option<String> {
    if entries.is_empty() {
        return None;
    }
    let shown = entries
        .iter()
        .take(UNCOMMITTED_PARENT_NOTICE_CAP)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    let hidden = entries.len().saturating_sub(UNCOMMITTED_PARENT_NOTICE_CAP);
    let more = if hidden > 0 {
        format!(" and {hidden} more")
    } else {
        String::new()
    };
    Some(format!(
        "Not in the worker's base (uncommitted): {shown}{more}"
    ))
}

/// Add the uncommitted-parent line to a successful launch reply under
/// `uncommittedParentNotice`. An optional string key: callers that predate it ignore it.
pub fn attach_uncommitted_parent_notice(reply: &mut Value, entries: &[String]) {
    if reply.get("ok").and_then(Value::as_bool) != Some(true) {
        return;
    }
    if let Some(notice) = render_uncommitted_parent_notice(entries) {
        reply["uncommittedParentNotice"] = json!(notice);
    }
}

/// Add the line counting the files copied into the worker's checkout, and
/// naming launch-named inputs that will not reach the worker, to a successful
/// launch reply under `hydrationNotice`.
/// An optional string key: callers that predate it ignore it.
pub fn attach_hydration_notice(reply: &mut Value, notice: Option<&str>) {
    if reply.get("ok").and_then(Value::as_bool) != Some(true) {
        return;
    }
    if let Some(notice) = notice {
        reply["hydrationNotice"] = json!(notice);
    }
}

pub fn adopted_launch_reply(
    task: &ManagerTaskRecord,
    model: &str,
    original_work_item_id: Option<&str>,
) -> Value {
    let state = task.task_state.as_deref().unwrap_or(&task.status_snapshot);
    let mut reply = json!({
        "ok": true,
        "backgroundTaskId": task.background_task_id,
        "state": state,
        "model": model,
        "adopted": true,
        "launchedAt": task.time_created,
    });
    if let Some(item_id) = original_work_item_id {
        reply["workItemId"] = json!(item_id);
    }
    if let Some(session_id) = task.session_id.as_deref().filter(|id| !id.is_empty()) {
        reply["sessionId"] = json!(session_id);
    }
    if let Some(worktree) = task
        .worktree_json
        .as_deref()
        .and_then(|encoded| serde_json::from_str::<Value>(encoded).ok())
    {
        reply["worktree"] = worktree;
    }
    reply
}

/// The lifecycle state a task row is in, which the state machine's transitions and the
/// completion claim start from. Every row core writes carries a `task_state`, so a row without
/// one is treated as corrupt: this returns a corrupt-data error instead of guessing a state,
/// which would let a transition act on a state no reader shows for the row.
pub fn persisted_state_token(task: &ManagerTaskRecord) -> Result<&str, ManagerOpError> {
    task.task_state.as_deref().ok_or_else(|| {
        ManagerOpError::corrupt(format!(
            "task {} has no task_state (status_snapshot {:?})",
            task.background_task_id, task.status_snapshot
        ))
    })
}

/// Whether a persisted task_state token is TERMINAL (no further transitions), so a cascade
/// skips already-finished tasks. Read through `state_token`, the same reading the work list
/// uses; a token core never writes is reported there and is not terminal.
pub fn is_terminal_state_token(state: &str) -> bool {
    crate::task_lifecycle::state_token::is_terminal_stored_state(state)
}

pub(super) fn execution_never_started(task: &ManagerTaskRecord) -> bool {
    // A reserved session is not proof of startup: only a first accepted send records started_at.
    task.started_at.is_none()
        && is_terminal_state_token(task.task_state.as_deref().unwrap_or(&task.status_snapshot))
}

/// The one shape for "nothing to do, the task is already finalized". A repeated cancel,
/// finalize, or discard against a finalized task is a no-op exactly like the
/// already-terminal arm beside it, and the consumer discriminates no-ops on `transition`
/// (it prints the `transition:` line only when present), so every no-op arm carries the
/// same `transition` and `state` or a repeated cancel reads as a failure instead of a no-op.
pub fn already_finalized_reply(task: &ManagerTaskRecord, error: String) -> Value {
    let state = task
        .task_state
        .clone()
        .unwrap_or_else(|| task.status_snapshot.clone());
    json!({
        "ok": false,
        "code": "already_finalized",
        "error": error,
        "transition": "noop_already_terminal",
        "state": state,
    })
}

/// Whether a worker ended badly, judged from its two state columns so callers
/// can decide from a status-column read instead of the whole task row.
pub fn task_states_terminal_bad(task_state: Option<&str>, status_snapshot: &str) -> bool {
    [task_state, Some(status_snapshot)]
        .into_iter()
        .flatten()
        .any(|state| matches!(state, "error" | "cancelled" | "interrupt"))
}

/// Resolve a task's concurrency-slot model KEY from its stored `model_json`: the SINGLE
/// resolver (used by rehydration, the promote pass, and observability), so the slot key is
/// identical everywhere (a divergence here leaks/strands slots). `model_json` may be a
/// JSON-encoded value (parse + take its string) or already a bare model string (the
/// fallback); absent → empty key.
pub fn resolve_model_key(task: &ManagerTaskRecord) -> String {
    model_key_from_json(task.model_json.as_deref())
}

/// Run a blocking Git probe for a terminal notice on Tokio's blocking pool. The probe's Git is
/// bounded but can still take minutes on a slow repository, and the terminal path that awaits it
/// runs on an async worker thread shared with every other task. `None` when the probe panicked or
/// was cancelled by runtime shutdown; callers already read a missing answer as absent evidence.
pub async fn git_probe_off_runtime<T: Send + 'static>(
    probe: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    crate::call_keepalive::blocking::run_until_cancel(crate::call_keepalive::work_sender(), probe)
        .await
        .ok()
}

pub fn prior_generation_has_complete_declaration(
    messages: &[CanonicalMessage],
    started_at: i64,
) -> bool {
    let prior_messages = messages
        .iter()
        .filter(|message| message.created_at < started_at)
        .cloned()
        .collect::<Vec<_>>();
    crate::finalization_contract::latest_mason_result(&prior_messages)
        .is_some_and(|result| result.status == "completed")
}

/// Test-armed panics: each entry is a (site, session id) pair that `panic_cutpoint` fires once.
#[cfg(any(test, feature = "test-support"))]
pub static PANIC_CUTPOINTS: Mutex<Vec<(&'static str, String)>> = Mutex::new(Vec::new());

/// Status-sweep poll failures reported by `report_status_poll_join_failure`, for tests to read.
#[cfg(any(test, feature = "test-support"))]
pub static STATUS_POLL_JOIN_FAILURES: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Panic here when a test armed this site for this session, so a test can prove the code around
/// a panicking task cleans up after it. Does nothing outside tests.
pub fn panic_cutpoint(_site: &'static str, _session_id: &str) {
    #[cfg(any(test, feature = "test-support"))]
    {
        let fired = {
            let mut armed = PANIC_CUTPOINTS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            armed
                .iter()
                .position(|(site, session)| *site == _site && session == _session_id)
                .map(|index| armed.remove(index))
                .is_some()
        };
        if fired {
            panic!("test panic cutpoint {_site} fired for session {_session_id}");
        }
    }
}

/// A status-sweep poll task ended without finishing (it panicked, or the runtime cancelled it).
/// Name the task and session, which the default panic message does not carry.
pub fn report_status_poll_join_failure(
    task_id: &str,
    session_id: &str,
    error: &tokio::task::JoinError,
) {
    let line = format!(
        "[{PREFRONTAL_MODULE_ID}] WARN: status poll for task {task_id} (session {session_id}) did not finish: {error}"
    );
    eprintln!("{line}");
    #[cfg(any(test, feature = "test-support"))]
    STATUS_POLL_JOIN_FAILURES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(line);
}

/// Put a send's launcher-supplied `system` text ahead of its prompt, as user content: a send
/// carrying a fetch plan may not carry `system`, because the plan's system-text items are the
/// session's whole system prompt.
pub fn move_system_into_prompt(payload: &mut Value) {
    let Some(system) = payload
        .as_object_mut()
        .and_then(|object| object.remove("system"))
        .and_then(|system| system.as_str().map(str::to_owned))
        .filter(|system| !system.trim().is_empty())
    else {
        return;
    };
    if let Some(parts) = payload.get_mut("parts").and_then(Value::as_array_mut) {
        parts.insert(0, json!({"type": "text", "text": system}));
    } else if let Some(prompt) = payload.get("prompt").and_then(Value::as_str) {
        payload["prompt"] = json!(format!("{system}\n\n{prompt}"));
    }
}

pub fn task_session_directory(task: &ManagerTaskRecord) -> Option<String> {
    parse_worktree(task)
        .map(|wt| wt.path)
        .or_else(|| task.parent_directory.clone())
}

pub fn task_project_root(default_root: &Path, task: &ManagerTaskRecord) -> PathBuf {
    task_session_directory(task)
        .map(PathBuf::from)
        .unwrap_or_else(|| default_root.to_path_buf())
}

/// [`auth_recovery_replaced_observed_run`] over the two rows' decoded runs.
pub fn auth_recovery_replaced_run(before: &LlmRunnerRunState, after: &LlmRunnerRunState) -> bool {
    after.current_run_id() != before.current_run_id()
        || before.current_run_id().is_some_and(|run| {
            after.auth_pause_recoveries.contains_key(run)
                && !before.auth_pause_recoveries.contains_key(run)
        })
}

/// The outcome of a finalization-contract evaluation at the completion gate.
pub enum ContractCheck {
    /// The agent has no finalization contract (explore/oracle/librarian/…).
    NotApplicable,
    /// Contract met: completion proceeds.
    Satisfied,
    /// Contract NOT met: soft-gate under `contract:{kind}` and let the sweep ladder nudge.
    /// `counts_attempt=false` for the athena active-children wait (waiting on members is not
    /// the orchestrator misbehaving, so it never consumes the nudge budget).
    Failed {
        kind: &'static str,
        nudge_text: String,
        /// The failure kind with its specific detail, kept for the task's terminal record.
        refusal: String,
        counts_attempt: bool,
    },
    /// A provider failure that cannot be repaired by a contract nudge.
    ImmediateTerminal {
        reason: &'static str,
        message: String,
    },
    /// A store/read error prevented evaluation: fail closed for completion, change no state.
    Unknown,
}

pub fn tracked_tree_diff_paths(
    worktree: &crate::worktree::TaskWorktree,
    head_sha: &str,
) -> Option<Vec<String>> {
    crate::git_policy::positional(&worktree.base_sha, "task base ref").ok()?;
    crate::git_policy::positional(head_sha, "task HEAD ref").ok()?;
    let args = [
        "diff",
        "--name-only",
        "-z",
        worktree.base_sha.as_str(),
        head_sha,
        "--",
    ];
    let command = crate::git_policy::command(
        std::path::Path::new(&worktree.repo_root),
        std::ffi::OsStr::new("git"),
        false,
        &args,
    )
    .ok()?;
    let output = crate::command_deadline::run_command_with_wall_clock_deadline(
        command,
        None,
        std::time::Duration::from_secs(5),
        || {},
    )
    .ok()?;
    if !output.status.success() {
        return None;
    }
    output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|path| !path.is_empty())
        .map(|path| String::from_utf8(path.to_vec()).ok())
        .collect()
}

pub async fn empty_commit_sha_contract_decision(
    parsed: Option<&crate::finalization_contract::MasonResult>,
    worktree: Option<&crate::worktree::TaskWorktree>,
    observation: &crate::finalization_contract::WorktreeObservation,
) -> Option<ContractCheck> {
    let parsed = parsed?;
    if parsed.status != "completed" || parsed.commit_sha.is_some() {
        return None;
    }
    let worktree = worktree?;
    let worktree_path = worktree.path.clone();
    let changed_files = parsed.changed_files.clone();
    // Wait for the Git child on a blocking thread so other async tasks can run.
    let all_changed_files_gitignored = tokio::task::spawn_blocking(move || {
        crate::worktree::all_git_ignored(&worktree_path, &changed_files)
    })
    .await;
    let Ok(Ok(all_changed_files_gitignored)) = all_changed_files_gitignored else {
        return Some(ContractCheck::Unknown);
    };
    let carried_artifacts_only = observation.dirty_status.as_deref().is_some_and(|status| {
        crate::finalization_contract::carried_artifact_changes_are_commitless(
            &parsed.changed_files,
            status,
        )
    });
    let worktree_clean = match (&observation.dirty_status, observation.directory_missing) {
        (_, true) => true,
        (Some(status), _) => status.trim().is_empty(),
        (None, false) => false,
    };
    match crate::finalization_contract::empty_commit_sha_decision(
        worktree_clean,
        all_changed_files_gitignored,
        carried_artifacts_only,
    ) {
        crate::finalization_contract::EmptyCommitShaDecision::CommitlessReport => {
            Some(ContractCheck::Satisfied)
        }
        crate::finalization_contract::EmptyCommitShaDecision::DeclaredUncommitted => {
            Some(ContractCheck::Failed {
                kind: crate::finalization_contract::DECLARED_UNCOMMITTED,
                nudge_text: crate::finalization_contract::declared_uncommitted_nudge(
                    observation.dirty_status.as_deref()?,
                )?,
                refusal: format!(
                    "declared completed with no commit_sha while the worktree still has uncommitted source changes; worktree_path={} branch={}",
                    worktree.path, worktree.branch
                ),
                counts_attempt: true,
            })
        }
    }
}

/// Build the additive manager-RPC carrier for a campaign delivery rejection.
pub fn campaign_recovery_carrier(outcome: CampaignDeliveryRejectionOutcome) -> Option<Value> {
    match outcome {
        CampaignDeliveryRejectionOutcome::Reopened {
            item_id,
            next_ordinal,
        } => Some(json!({
            "status": "reopened",
            "workItemId": item_id,
            "nextAttemptOrdinal": next_ordinal,
        })),
        CampaignDeliveryRejectionOutcome::AlreadyReopened { item_id } => Some(json!({
            "status": "already_reopened",
            "workItemId": item_id,
        })),
        CampaignDeliveryRejectionOutcome::SliceExhausted { item_id } => Some(json!({
            "status": "slice_exhausted",
            "workItemId": item_id,
        })),
        CampaignDeliveryRejectionOutcome::NotCampaignDelivery => None,
    }
}

/// A finalize/discard PRECONDITION failure rendered as the typed `{ok:false,code,error}` the tool
/// surface returns, or None when the task is eligible (terminal + not yet finalized).
pub fn finalize_precondition(task: &ManagerTaskRecord) -> Option<Value> {
    if task.finalized_at.is_some() {
        return Some(already_finalized_reply(
            task,
            format!("Task already finalized: {}", task.background_task_id),
        ));
    }
    let state = task.task_state.as_deref().unwrap_or(&task.status_snapshot);
    if !is_terminal_state_token(state) {
        return Some(json!({
            "ok": false, "code": "task_active",
            "error": format!(
                "Task is still active (status: {state}). Wait for completion, or cancel it with work(action=\"cancel\")."
            )
        }));
    }
    None
}

/// Clear an `ask_read_error` soft-gate when the ask store becomes readable again (a successful
/// Awaiting/NotAwaiting gate read). Only clears THAT reason: a legitimate stall/gate-read
/// soft-gate is preserved. This is the self-heal for the ask-read blip gate; it is NOT cleared
/// by a host status poll (the ask store is independent of host status).
pub fn clear_ask_read_error_gate(c: &mut SessionCandidacy) {
    if c.soft_gate_reason.as_deref() == Some("ask_read_error") {
        c.soft_gate_since = None;
        c.soft_gate_reason = None;
    }
}

/// The SINGLE slot-key derivation from a stored `model_json` string, shared by `launch` and every
/// recovery path so the concurrency-slot key is IDENTICAL everywhere (a divergence leaks/strands
/// slots). Parses JSON-first (a string model → its value; an object model → the canonical JSON
/// string); falls back to the raw string for a bare un-JSON model; absent → empty key. Launch must
/// use THIS (not opt_str("model"), which yields "" for an object-valued model → a cross-restart
/// miscount against resolve_model_key).
pub fn model_key_from_json(model_json: Option<&str>) -> String {
    let parsed = model_json.and_then(|s| serde_json::from_str::<Value>(s).ok());
    // The stored model may be a JSON string ("openai/gpt-5.6-sol") or the launch
    // param object ({"modelID","providerID",...}). The object form MUST reduce to
    // "provider/model": the concurrency resolver extracts the provider by splitting
    // this key on '/', so a raw object serialization never matches any configured
    // provider limit: every task then falls into a per-blob bucket at the builtin
    // default of 5, silently ignoring pushed limits.
    if let Some(value) = &parsed {
        if let (Some(provider), Some(model)) = (
            value.get("providerID").and_then(Value::as_str),
            value.get("modelID").and_then(Value::as_str),
        ) {
            return format!("{provider}/{model}");
        }
    }
    parsed
        .as_ref()
        .and_then(|v| v.as_str().map(str::to_string))
        .or_else(|| model_json.map(str::to_string))
        .unwrap_or_default()
}
