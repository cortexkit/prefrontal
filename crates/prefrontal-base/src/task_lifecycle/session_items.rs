use crate::clock::now_ms;
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
use crate::llm_runner_consumer::LlmRunnerRunState;
use crate::llm_runner_consumer::LlmRunnerStatusSnapshot;
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::broca_resume::BrocaResumeCause;
use crate::task_lifecycle::work_delivery_items::SUBSTRATE_TRANSFORM_UNAVAILABLE_BOUND_MS;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::BROCA_CONTEXT_REVIVAL_KEY;
use crate::worktree::task_checkout::worktree_git_output;
use prefrontal_core::manager::canonical::CanonicalMessage;
use prefrontal_core::manager::canonical::CanonicalPart;
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::session_status::WaitingOn;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::Mutex;

/// How long a substrate run may stay paused on something only a person can fix (re-auth) before
/// the task is failed by the pause's name. The parent is told at once, and the run resumes by
/// itself after re-auth, so this bound only decides when a pause nobody answered stops holding a
/// worker slot. Four hours leaves a person a working session to notice and re-authenticate.
pub const SUBSTRATE_NEEDS_PERSON_BOUND_MS: i64 = 4 * 60 * 60_000;

pub fn substrate_wait_bound_ms(on: WaitingOn) -> i64 {
    if on == WaitingOn::Restart {
        2 * 60_000
    } else if on.needs_person() {
        SUBSTRATE_NEEDS_PERSON_BOUND_MS
    } else {
        SUBSTRATE_TRANSFORM_UNAVAILABLE_BOUND_MS
    }
}

/// A durable wait anchor under `substrateWait` in the task's progress_json. Keeps wait bounds
/// across daemon restarts and lets inbox notices and idle checks read the current pause.
/// Held calls and other ordinary runner waits are tracked in memory instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubstrateWaitState {
    pub on: WaitingOn,
    /// The current run's anchor. A new run never inherits an earlier auth pause.
    pub run_id: Option<String>,
    /// First poll that saw this wait; the bound is measured from here.
    pub since: i64,
    /// The model provider the run is on, from the task's model_json.
    pub provider: Option<String>,
    /// The credential identity the paused run itself reported. Configured pins
    /// and old wait records without this evidence cannot name the chosen account.
    pub auth: Option<crate::llm_runner_consumer::LlmRunnerPausedAuth>,
    /// When the parent was told a person is needed; None until the notice is sent.
    pub parent_notified_at: Option<i64>,
    /// How many times the paused send was re-sent to resume the run (auth pauses only).
    pub resend_attempts: u32,
    /// When the paused send was last re-sent; None before the first re-send.
    pub last_resend_at: Option<i64>,
    pub relogin_notified_at: Option<i64>,
}

/// After four automatic retries, a persistently bad credential needs a person.
pub const SUBSTRATE_AUTH_MAX_RESENDS: u32 = 4;

/// Past the retry budget, an owner's prompt resends the paused send, but not more
/// often than this.
pub const OWNER_AUTH_RESEND_MIN_GAP_MS: i64 = 60_000;

/// How long to wait before re-sending an auth-paused run's send, given how many re-sends
/// already went out: 1, 2, 5 and 10 minutes, then every 15 minutes. A revoked or expired
/// credential is usually refreshed within minutes, so the first tries come fast; after that
/// the pace settles low enough not to hammer a provider that still refuses the credential.
pub fn substrate_auth_resend_delay_ms(attempts: u32) -> i64 {
    let minutes = match attempts {
        0 => 1,
        1 => 2,
        2 => 5,
        3 => 10,
        _ => 15,
    };
    minutes * 60_000
}

/// Whether the next re-send of an auth-paused run is due: measured from the last re-send, or
/// from when the pause was first seen.
pub fn substrate_auth_resend_due(state: &SubstrateWaitState, now: i64) -> bool {
    let anchor = state.last_resend_at.unwrap_or(state.since);
    now.saturating_sub(anchor) >= substrate_auth_resend_delay_ms(state.resend_attempts)
}

pub fn substrate_wait_state(progress_json: Option<&str>) -> Option<SubstrateWaitState> {
    let root = serde_json::from_str::<Value>(progress_json.filter(|raw| !raw.is_empty())?).ok()?;
    decode_substrate_wait_state(root.get("substrateWait")?)
}

pub fn substrate_wait_for_task(task: &ManagerTaskRecord) -> Option<SubstrateWaitState> {
    substrate_wait_for_run(task, &parse_llm_runner_run_state(task))
}

/// [`substrate_wait_for_task`] for a caller that already holds the task's decoded run.
pub fn substrate_wait_for_run(
    task: &ManagerTaskRecord,
    state: &LlmRunnerRunState,
) -> Option<SubstrateWaitState> {
    substrate_wait_state(task.progress_json.as_deref())
        .filter(|wait| wait.run_id.as_deref() == state.current_run_id())
}

/// How soon after an auth-paused run went active again a new auth pause still counts as the
/// same wait. A re-send that reaches a still-broken credential lets the run start and fail
/// again within seconds; a run that worked for longer than this earned a fresh wait.
pub const SUBSTRATE_AUTH_REPAUSE_WINDOW_MS: i64 = 30 * 60_000;

/// The auth wait remembered under `substrateWaitResumed` when the run last left it, with the
/// time it left.
pub fn substrate_wait_resumed_state(
    progress_json: Option<&str>,
) -> Option<(SubstrateWaitState, i64)> {
    let root = serde_json::from_str::<Value>(progress_json.filter(|raw| !raw.is_empty())?).ok()?;
    let state = root.get("substrateWaitResumed")?;
    Some((
        decode_substrate_wait_state(state)?,
        state.get("resumedAt").and_then(Value::as_i64)?,
    ))
}

pub fn write_substrate_wait_resumed_state(
    progress_json: Option<&str>,
    resumed: Option<(&SubstrateWaitState, i64)>,
) -> String {
    let mut root = progress_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    match resumed {
        None => {
            root.remove("substrateWaitResumed");
        }
        Some((state, resumed_at)) => {
            let mut encoded = encode_substrate_wait_state(state);
            encoded.insert("resumedAt".into(), json!(resumed_at));
            root.insert("substrateWaitResumed".into(), Value::Object(encoded));
        }
    }
    Value::Object(root).to_string()
}

pub fn decode_substrate_wait_state(state: &Value) -> Option<SubstrateWaitState> {
    let on = serde_json::from_value::<WaitingOn>(state.get("on")?.clone()).ok()?;
    let text = |key: &str| state.get(key).and_then(Value::as_str).map(str::to_string);
    Some(SubstrateWaitState {
        on,
        run_id: text("runId"),
        since: state.get("since").and_then(Value::as_i64)?,
        provider: text("provider"),
        auth: state
            .get("auth")
            .and_then(crate::llm_runner_consumer::decode_paused_auth),
        parent_notified_at: state.get("parentNotifiedAt").and_then(Value::as_i64),
        resend_attempts: state
            .get("resendAttempts")
            .and_then(Value::as_u64)
            .map(|n| u32::try_from(n).unwrap_or(u32::MAX))
            .unwrap_or(0),
        last_resend_at: state.get("lastResendAt").and_then(Value::as_i64),
        relogin_notified_at: state.get("reloginNotifiedAt").and_then(Value::as_i64),
    })
}

pub fn write_substrate_wait_state(
    progress_json: Option<&str>,
    state: Option<&SubstrateWaitState>,
) -> String {
    let mut root = progress_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    match state {
        None => {
            root.remove("substrateWait");
        }
        Some(state) => {
            root.insert(
                "substrateWait".into(),
                Value::Object(encode_substrate_wait_state(state)),
            );
        }
    }
    Value::Object(root).to_string()
}

pub fn encode_substrate_wait_state(state: &SubstrateWaitState) -> serde_json::Map<String, Value> {
    let mut encoded = serde_json::Map::new();
    encoded.insert("on".into(), json!(state.on.as_str()));
    if let Some(run_id) = &state.run_id {
        encoded.insert("runId".into(), json!(run_id));
    }
    if let Some(at) = state.relogin_notified_at {
        encoded.insert("reloginNotifiedAt".into(), json!(at));
    }
    encoded.insert("since".into(), json!(state.since));
    if let Some(provider) = state.provider.as_deref() {
        encoded.insert("provider".into(), json!(provider));
    }
    if let Some(auth) = state.auth.as_ref() {
        encoded.insert("auth".into(), json!(auth));
    }
    if let Some(at) = state.parent_notified_at {
        encoded.insert("parentNotifiedAt".into(), json!(at));
    }
    if state.resend_attempts > 0 {
        encoded.insert("resendAttempts".into(), json!(state.resend_attempts));
    }
    if let Some(at) = state.last_resend_at {
        encoded.insert("lastResendAt".into(), json!(at));
    }
    encoded
}

/// The explicit-only key-pool provider a task's launch target draws keys from.
pub fn task_pool_provider(task: &ManagerTaskRecord) -> Option<String> {
    let model = serde_json::from_str::<Value>(task.model_json.as_deref()?).ok()?;
    crate::llm_runner_consumer::pool_provider_of(&model)
}

/// A quota or billing error of a key-pool run, scoped to the key core pinned for
/// that run when Broca named no credential. None for other tasks, for errors
/// already scoped, and when the pinned key is unknown.
pub fn pool_scoped_quota(
    task: &ManagerTaskRecord,
    quota: &crate::llm_runner_consumer::BrocaQuotaExhaustion,
) -> Option<crate::llm_runner_consumer::BrocaQuotaExhaustion> {
    if quota.account_scoped || task_pool_provider(task).is_none() {
        return None;
    }
    let state = parse_llm_runner_run_state(task);
    let pinned =
        crate::llm_runner_consumer::pinned_credential_for_run(&state, state.status_run_id())?;
    Some(crate::llm_runner_consumer::BrocaQuotaExhaustion {
        account_scoped: true,
        account_ref: Some(pinned.clone()),
        credential_id: Some(pinned),
        ..quota.clone()
    })
}

/// The model provider id recorded at launch (`model_json.providerID`).
pub fn task_model_provider(task: &ManagerTaskRecord) -> Option<String> {
    let model = serde_json::from_str::<Value>(task.model_json.as_deref()?).ok()?;
    model
        .get("providerID")
        .or_else(|| model.get("provider"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|provider| !provider.is_empty())
        .map(str::to_string)
}

/// Name the frozen credential when reported. Only an explicit default path
/// establishes that Broca used its default account.
pub fn substrate_wait_credential_label(state: &SubstrateWaitState) -> String {
    if let Some(auth) = state.auth.as_ref() {
        let account = auth
            .account_ref
            .as_deref()
            .map_or_else(String::new, |account| format!(", account {account}"));
        let default = if auth.path.as_deref() == Some("default") {
            " (default account)"
        } else {
            ""
        };
        return format!("credential {}{account}{default}", auth.credential_id);
    }
    format!(
        "provider {} (account not recorded)",
        state.provider.as_deref().unwrap_or("not recorded")
    )
}

pub fn substrate_wait_minutes(bound_ms: i64) -> i64 {
    bound_ms / 60_000
}

pub fn substrate_wait_notice_effect_id(task_id: &str, state: &SubstrateWaitState) -> String {
    let suffix = if state.resend_attempts >= SUBSTRATE_AUTH_MAX_RESENDS {
        "-relogin"
    } else {
        ""
    };
    format!(
        "substrate-wait-{task_id}-{}-{}{suffix}",
        state.on.as_str(),
        state.since
    )
}

pub fn substrate_wait_notice_text(
    task_id: &str,
    state: &SubstrateWaitState,
    bound_ms: i64,
) -> String {
    if state.on == WaitingOn::AuthRequired && state.resend_attempts >= SUBSTRATE_AUTH_MAX_RESENDS {
        return format!("Background task {task_id} still needs a re-login for {} after {} automatic resends of its admitting send. Automatic retries have stopped; re-authenticate this credential, then resume the same task. Do not relaunch it.", substrate_wait_credential_label(state), state.resend_attempts);
    }
    let minutes = substrate_wait_minutes(bound_ms);
    let reason = state.on.as_str();
    match state.on {
        WaitingOn::AuthRequired => format!(
            "Background task {task_id} is paused ({reason}). Core resends on a backoff; this usually clears by itself within about a minute once the vault refresh lands; re-authenticate if it persists: {}. The same run resumes; do not relaunch it. If the pause persists for {minutes} minutes the task fails as {reason}.",
            substrate_wait_credential_label(state)
        ),
        _ => format!(
            "Background task {task_id} is paused and not working: the runner paused its run ({}) for a reason this build cannot name. The run resumes under the same run id once the runner unpauses it. If it is still paused after {minutes} minutes the task fails as {reason}.",
            substrate_wait_credential_label(state)
        ),
    }
}

pub fn substrate_wait_failure_message(state: &SubstrateWaitState, bound_ms: i64) -> String {
    let minutes = substrate_wait_minutes(bound_ms);
    match state.on {
        WaitingOn::TransformUnavailable => format!(
            "transform_unavailable: the run's request transform stayed unavailable for {minutes} minutes, so the run generated nothing and the task was given up (the transform never came back)"
        ),
        WaitingOn::AuthRequired => format!(
            "auth_required: the run stayed paused for {minutes} minutes waiting for {} to be re-authenticated; nobody re-authenticated, so the task was given up",
            substrate_wait_credential_label(state)
        ),
        WaitingOn::Paused => format!(
            "paused: the runner kept the run paused for {minutes} minutes for a reason this build cannot name, so the task was given up"
        ),
        WaitingOn::Restart => format!("restart: the runner has not resumed the same run after {minutes} minutes"),
    }
}

/// progress_json key of the open Broca stall episode (see `observe_broca_episode`).
pub const BROCA_EPISODE_KEY: &str = "brocaStall";
/// Legacy key retained for local recovery history; never delivered to a parent.
pub const BROCA_DIGEST_KEY: &str = "brocaDigest";

/// How long a stalled Broca run must keep progressing before its stall is declared over and
/// its resolution is recorded. A re-sent auth pause often runs for seconds and pauses again
/// on the same credential; three minutes keeps that flapping inside one episode, so the parent
/// gets one stall notice instead of a notice per flap.
pub const BROCA_EPISODE_SETTLE_MS: i64 = 3 * 60_000;
/// Bound local incidental history; interruption records retain their budget evidence.
pub const BROCA_DIGEST_SEEN_CAP: usize = 64;
/// How long after a delivered resume Broca may keep reporting the interrupted run before the
/// parent is told the resume did not take.
pub const BROCA_INTERRUPT_RESUME_STALL_MS: i64 = 5 * 60_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrocaNoticeUrgency {
    /// Runs a parent turn for a stall or actionable recovery-budget warning.
    Wake,
}

impl BrocaNoticeUrgency {
    pub fn as_str(self) -> &'static str {
        match self {
            BrocaNoticeUrgency::Wake => "wake",
        }
    }
}

/// One stretch during which a Broca worker is not progressing. Durable under `brocaStall`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrocaEpisode {
    /// Stable name of the latest reason (`paused`, `send_refused`, ...).
    pub kind: String,
    pub event: String,
    pub reason: String,
    pub run_id: Option<String>,
    /// First poll that saw the stall; the notice ids derive from it.
    pub since: i64,
    /// Whether the parent was told the stall started.
    pub notified: bool,
    /// First poll that saw the run progressing again; None while it is still stalled.
    pub resolved_at: Option<i64>,
}

impl BrocaEpisode {
    pub fn to_value(&self) -> Value {
        json!({
            "kind": self.kind,
            "event": self.event,
            "reason": self.reason,
            "runId": self.run_id,
            "since": self.since,
            "notified": self.notified,
            "resolvedAt": self.resolved_at,
        })
    }
}

pub fn broca_episode_state(progress_json: Option<&str>) -> Option<BrocaEpisode> {
    let root = serde_json::from_str::<Value>(progress_json.filter(|raw| !raw.is_empty())?).ok()?;
    let value = root.get(BROCA_EPISODE_KEY)?;
    let text = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    Some(BrocaEpisode {
        kind: text("kind"),
        event: text("event"),
        reason: text("reason"),
        run_id: value
            .get("runId")
            .and_then(Value::as_str)
            .map(str::to_string),
        since: value.get("since").and_then(Value::as_i64)?,
        notified: value
            .get("notified")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        resolved_at: value.get("resolvedAt").and_then(Value::as_i64),
    })
}

/// What one status poll says about a Broca worker that is not progressing, in the words the
/// parent notice uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrocaStallObservation {
    pub kind: String,
    /// What happened to the run, as the end of "its run <id> ...".
    pub event: String,
    /// What Broca gave as the reason, sanitized.
    pub reason: String,
    pub run_id: Option<String>,
    /// What core is doing about it.
    pub core_action: String,
    /// What the parent can do.
    pub parent_action: String,
    /// An auth pause: the substrate-wait notice (which names the credential) is this
    /// episode's opening notice, so no second wake is sent for it.
    pub adopts_auth_wait_notice: bool,
}

impl BrocaStallObservation {
    /// A run that ended while core still owed the worker its next turn, held for over ten
    /// minutes. The episode machinery opens and resolves the parent's notice once.
    pub fn held_ended_run(run: &str) -> Self {
        Self {
            kind: "ended_delivery_held".into(),
            event: "ended, and the worker's next turn has waited more than ten minutes on a delivery".into(),
            reason: "a queued send or a replayed steer has not gone out yet".into(),
            run_id: Some(run.into()),
            core_action: "holding the next turn until that delivery goes out or is named undelivered; not reviving or failing the task".into(),
            parent_action: "Check it with work(show); cancel the task if it stays held.".into(),
            adopts_auth_wait_notice: false,
        }
    }

    /// The stall a non-terminal status describes, or None when the run is progressing (or
    /// idle with nothing refused, which the completion gate owns).
    pub fn from_status(
        task: &ManagerTaskRecord,
        status: CanonicalStatus,
        snapshot: Option<&LlmRunnerStatusSnapshot>,
        now: i64,
    ) -> Option<Self> {
        if snapshot.is_some_and(|snapshot| snapshot.runner_wait_at(now)) {
            return None;
        }
        let run_state = parse_llm_runner_run_state(task);
        let run_id = run_state.status_run_id().map(str::to_string);
        // A queued next turn can map to Active without an active Broca run.
        // Such delivery bookkeeping is not evidence that an ended-run hold cleared.
        if let Some(ended) = run_state.current_ended_run().filter(|ended| {
            run_state.holds_ended_run()
                && ended
                    .held_since_ms
                    .is_some_and(|since| now.saturating_sub(since) > 10 * 60_000)
        }) {
            return Some(Self::held_ended_run(&ended.run_id));
        }
        if let Some((send_id, pending)) = run_state
            .pending_steers
            .iter()
            .find(|(_, pending)| pending.confirmation_error.is_some())
        {
            return Some(Self {
                kind: "steer_delivery_unknown".into(),
                event: format!("ended, but delivery of steer {} cannot be established", sanitize_broca_text(send_id)),
                reason: sanitize_broca_text(pending.confirmation_error.as_deref().unwrap()),
                run_id: pending.run_id.clone().or(run_id),
                core_action: "holding task completion while retrying the session transcript; not assuming the steer was delivered".into(),
                parent_action: "Check the runner's transcript; do not relaunch or repeat the steer while its delivery is unknown.".into(),
                adopts_auth_wait_notice: false,
            });
        }
        let said = snapshot
            .and_then(|snapshot| snapshot.reason.as_deref())
            .filter(|reason| !reason.trim().is_empty());
        let minutes = |on: WaitingOn| substrate_wait_minutes(substrate_wait_bound_ms(on));
        match status {
            CanonicalStatus::Waiting { on: WaitingOn::AuthRequired } => Some(Self {
                kind: "paused_auth_required".into(),
                event: "is paused because its provider credential needs re-authentication".into(),
                reason: sanitize_broca_text(said.unwrap_or("auth_required")),
                run_id,
                core_action: format!(
                    "re-sending the paused send on a backoff so the same run resumes once the credential works, and failing the task as auth_required after {} minutes",
                    minutes(WaitingOn::AuthRequired)
                ),
                parent_action: "Core resends on a backoff; this usually clears by itself; re-authenticate if it persists; do not relaunch the task.".into(),
                adopts_auth_wait_notice: true,
            }),
            CanonicalStatus::Waiting { on: WaitingOn::Paused }
                if snapshot.is_some_and(|snapshot| snapshot.is_account_limit_pause()) => Some(Self {
                kind: "paused_account_limit".into(),
                event: "is still paused at its account's usage limit, more than 10 minutes after the expected reset".into(),
                reason: "account_limit".into(),
                run_id,
                core_action: "waiting for the runner to resume or end the run; prefrontal does not revive or cancel a paused run".into(),
                parent_action: "Leave it to resume, or cancel and relaunch the work if it is urgent; a relaunch is routed to another account or model.".into(),
                adopts_auth_wait_notice: false,
            }),
            // Unknown reasons are held without auth recovery, cancellation or an alert.
            CanonicalStatus::Waiting { on: WaitingOn::Paused } => None,
            CanonicalStatus::Waiting { on: WaitingOn::Restart }
                if substrate_wait_state(task.progress_json.as_deref()).is_some_and(|wait|
                    wait.on == WaitingOn::Restart && now.saturating_sub(wait.since) >= 2 * 60_000) => Some(Self {
                kind: "paused_restart".into(),
                event: "is still paused for a graceful runner restart after two minutes".into(),
                reason: "restart: the runner has not resumed the same run within two minutes".into(),
                run_id,
                core_action: "waiting for the runner to resume the same run; not reviving, cancelling or re-sending it".into(),
                parent_action: "Check the runner restart; do not relaunch the worker.".into(),
                adopts_auth_wait_notice: false,
            }),
            CanonicalStatus::Waiting { on: WaitingOn::Restart } => None,
            CanonicalStatus::Waiting { on: WaitingOn::TransformUnavailable } => Some(Self {
                kind: "transform_unavailable".into(),
                event: "cannot reach the request transform it needs, so it generates nothing".into(),
                reason: sanitize_broca_text(said.unwrap_or("transform_unavailable")),
                run_id,
                core_action: format!(
                    "waiting for the transform to come back, and failing the task as transform_unavailable after {} minutes",
                    minutes(WaitingOn::TransformUnavailable)
                ),
                parent_action: "Nothing is needed if the transform returns; if it stays down, check the transform service or cancel the task.".into(),
                adopts_auth_wait_notice: false,
            }),
            CanonicalStatus::Idle => {
                let refusal = run_state.last_send_refusal.as_ref()?;
                Some(Self {
                    kind: "send_refused".into(),
                    event: format!(
                        "refused core's send {}, so the worker is idle and never got it",
                        refusal.send_id
                    ),
                    reason: sanitize_broca_text(&refusal.reason),
                    run_id,
                    core_action: "leaving the worker's completion and stall checks to send again; the next send the runner accepts ends this".into(),
                    parent_action: "Check the runner and the provider account (an exhausted account or a reused send id needs a person), or cancel the task if it cannot recover.".into(),
                    adopts_auth_wait_notice: false,
                })
            }
            CanonicalStatus::Active | CanonicalStatus::Terminal { .. } => None,
        }
    }

    /// A run that ended in error while the task is kept (its output left it nudgeable).
    pub fn run_error(task: &ManagerTaskRecord, snapshot: &LlmRunnerStatusSnapshot) -> Self {
        let error = snapshot
            .error
            .as_ref()
            .filter(|error| !error.is_null())
            .map(|error| {
                error
                    .get("message")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| error.to_string())
            })
            .or_else(|| snapshot.reason.clone())
            .unwrap_or_else(|| "The runner did not say why".to_string());
        Self {
            kind: "run_error".into(),
            event: "ended in error".into(),
            reason: sanitize_broca_text(&error),
            run_id: parse_llm_runner_run_state(task)
                .status_run_id()
                .map(str::to_string),
            core_action: "keeping the task because the worker left output; its stall checks nudge it to continue in a new run and fail it if it does not".into(),
            parent_action: "Inspect it with work(show); cancel it if the error will repeat.".into(),
            adopts_auth_wait_notice: false,
        }
    }

    pub fn interrupted(run: &str, calls: Option<&[String]>, core_action: &str) -> Self {
        Self {
            kind: "interrupted".into(),
            event: "was interrupted by the runner (a restart or an ambiguous tool dispatch)".into(),
            reason: sanitize_broca_text(&broca_indeterminate_calls_text(calls)),
            run_id: Some(run.to_string()),
            core_action: format!("{core_action}"),
            parent_action:
                "Check the tool calls in doubt, and cancel the task if it does not start a new run."
                    .into(),
            adopts_auth_wait_notice: false,
        }
    }
}

/// Vendor text inside a notice: no '<' to close the reminder envelope, no quote to end the
/// quoted span, no newline to mint a fake line, and bounded length.
pub fn sanitize_broca_text(text: &str) -> String {
    let clean = prefrontal_core::wakes::render::sanitize_wake_value(text.trim());
    let mut bounded: String = clean.chars().take(300).collect();
    if clean.chars().count() > 300 {
        bounded.push_str("...");
    }
    bounded
}

pub fn broca_indeterminate_calls_text(calls: Option<&[String]>) -> String {
    match calls {
        Some([]) => "The runner reported no tool call in doubt".to_string(),
        Some(calls) => format!(
            "these tool calls may or may not have taken effect: {}",
            calls.join(", ")
        ),
        None => "The runner did not list the tool calls in doubt".to_string(),
    }
}

/// The continuation a worker gets after Broca interrupted its run. Broca seals every in-flight
/// run `interrupted` when it stops, and after a crash it ends the run that way when the session
/// is next opened, naming each tool call that has no recorded result. Broca never re-runs
/// those calls, so the worker must check whether each one took effect before relying on it or
/// repeating it.
pub fn broca_interrupt_resume_prompt(
    run: &str,
    calls: Option<&[String]>,
    core_lines: &[String],
) -> String {
    let calls = match calls {
        // Core accounted for every call in doubt itself, in `core_lines`.
        Some([]) if !core_lines.is_empty() => String::new(),
        Some([]) => "The runner recorded a result for every tool call you made, so none is in doubt.".to_string(),
        Some(calls) => format!(
            "The runner has no recorded result for these tool calls and will not run them again: {}. Check whether each one took effect before you rely on it or repeat it.",
            sanitize_broca_text(&calls.join(", "))
        ),
        None => "The runner did not say which tool calls were in flight, so check the effect of the last tool calls you made before relying on them.".to_string(),
    };
    let calls = core_lines
        .iter()
        .cloned()
        .chain((!calls.is_empty()).then_some(calls))
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "The runner interrupted your previous run ({run}) before it finished. {calls} Check your worktree (git status, git log, the files you were changing) to see what is already done, then carry on with the task from there. Do not start over."
    )
}

/// The admitted tool declarations name the module, unlike the model provider id.
/// Prefer the last tool call's module; without a call, only a single-module tool
/// set can establish which provider the worker was using.
pub fn broca_resume_tool_provider(
    state: &LlmRunnerRunState,
    messages: &[CanonicalMessage],
    initial: Option<&Value>,
) -> Option<String> {
    let tools = initial
        .and_then(|payload| payload.get("substrate_tool_declarations"))
        .or_else(|| state.last_send.as_ref()?.request.get("tools"))?
        .as_array()?;
    let last_tool = prefrontal_core::manager::canonical::TranscriptOrder::oldest_first(messages)
        .into_iter()
        .rev()
        .find_map(|message| {
            message.parts.iter().rev().find_map(|part| match part {
                CanonicalPart::ToolCall { name, .. } => Some(name.as_str()),
                _ => None,
            })
        });
    if let Some(name) = last_tool {
        if let Some(module) = tools
            .iter()
            .find(|tool| tool["name"] == name)
            .and_then(|tool| tool["module"].as_str())
        {
            return Some(module.to_string());
        }
    }
    let modules: BTreeSet<_> = tools
        .iter()
        .filter_map(|tool| tool["module"].as_str())
        .collect();
    (modules.len() == 1).then(|| modules.into_iter().next().unwrap().to_string())
}

/// Recognize both Broca's normalized safety finish and a typed provider error.
/// Whether a selection error says routing found no route for the request, as
/// opposed to routing being unreachable or refusing core's request itself. A
/// routing/v1 refusal is read by its code; the older op's by its error code.
pub fn selection_found_no_route(error: &str) -> bool {
    if let Some(refusal) = crate::routing_cooldown::v1_select_refusal(error) {
        return refusal.code == cortexkit_role_routing::errors::RefusalCode::NoRoute;
    }
    [
        "no_available_model",
        "all_routes_inadequate",
        "no_route",
        "quota_or_cooldown_exhausted",
    ]
    .iter()
    .any(|code| error.contains(&format!("handler error {code}:")))
}

/// Explain why excluding the providers that refused this work item left no
/// adequate route. The failed run retains the original routing answer.
pub fn policy_refusal_no_route_error(
    refusals: &[prefrontal_core::manager::provider_policy::ProviderPolicyRefusal],
    requirements: &Value,
    error: &str,
) -> ManagerOpError {
    use crate::routing_cooldown::{
        policy_routing_refusal_summary, PROVIDER_POLICY_REFUSAL_NO_ROUTE,
    };
    let demand = ["iq", "eq"]
        .iter()
        .filter_map(|name| {
            let value = requirements
                .get(*name)?
                .as_f64()
                .filter(|value| value.is_finite() && *value > 0.0)?;
            Some(format!("{name} {}", value.round() as i64))
        })
        .collect::<Vec<_>>();
    let demand = if demand.is_empty() {
        "the requested demand".to_string()
    } else {
        demand.join(" and ")
    };
    ManagerOpError {
        code: PROVIDER_POLICY_REFUSAL_NO_ROUTE,
        message: policy_routing_refusal_summary(error, refusals, &demand),
    }
}

pub fn broca_policy_refusal(
    task: &ManagerTaskRecord,
    snapshot: &LlmRunnerStatusSnapshot,
    now: i64,
) -> Option<prefrontal_core::manager::provider_policy::ProviderPolicyRefusal> {
    use prefrontal_core::manager::provider_policy::ProviderPolicyRefusal;
    let provider = task_model_provider(task)?;
    if snapshot.provider_refused() {
        return ProviderPolicyRefusal::from_error(
            &provider,
            &json!({"provider_code":"content_filter"}),
            now,
        );
    }
    if snapshot.state != Some(LlmRunnerLineageRunState::Error) {
        return None;
    }
    ProviderPolicyRefusal::from_error(&provider, snapshot.error.as_ref()?, now)
}

/// The recovery cause of a fresh session opened because the worker's scope moved to a later
/// epoch than its Broca session was opened under. It shares the context-overflow revival's
/// durable record (one fresh-session replacement can be pending at a time) and, like it, is
/// not counted against the worker's three-resume budget.
pub const BROCA_SCOPE_EPOCH_REVIVAL_KIND: &str = "scope_identity_changed";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrocaContextRevival {
    pub run_id: String,
    pub old_session: String,
    pub new_session: String,
    pub effect_id: String,
    pub handoff: String,
    pub cause: BrocaResumeCause,
    pub delivery_pending: bool,
    /// Gitignored paths the revival's preservation could not read and skipped, each with the
    /// chmod command that restores access. Kept outside the handoff so work show lists them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreadable_ignored_skipped: Vec<String>,
}

pub fn broca_context_revival(progress_json: Option<&str>) -> Option<BrocaContextRevival> {
    let progress: Value = serde_json::from_str(progress_json?).ok()?;
    serde_json::from_value(progress.get(BROCA_CONTEXT_REVIVAL_KEY)?.clone()).ok()
}

/// The recovery cause of a fresh session opened for an owner prompt to a mason core had
/// stopped because its Broca session overflowed the model context. It shares the
/// context-overflow revival's durable record, but it is the owner's decision rather than an
/// automatic recovery, so it spends no recovery allowance.
pub const BROCA_OWNER_FRESH_SESSION_KIND: &str = "context_overflow_owner_prompt";

pub fn broca_context_overflow_cause(error: &Value) -> Option<&'static str> {
    (error["class"] == "context_overflow").then_some("Broca run error.class == context_overflow")
}

pub fn quote_fresh_session_report(text: &str) -> String {
    const MAX_BYTES: usize = 4096;
    const MARKER: &str = "\n> [truncated]";
    let prefix = &text[..text.floor_char_boundary(MAX_BYTES.min(text.len()))];
    let mut quoted = quote_fresh_session_data(prefix);
    if prefix.len() != text.len() || quoted.len() > MAX_BYTES {
        let end = (MAX_BYTES - MARKER.len()).min(quoted.len());
        quoted.truncate(quoted.floor_char_boundary(end));
        quoted.push_str(MARKER);
    }
    quoted
}

fn quote_handoff_lines(text: &str, sanitize: impl Fn(&str) -> String) -> String {
    text.split(['\n', '\r', '\u{0085}', '\u{2028}', '\u{2029}'])
        .map(|line| format!("> {}", sanitize(line)))
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn quote_fresh_session_data(text: &str) -> String {
    quote_handoff_lines(text, prefrontal_core::wakes::render::sanitize_wake_value)
}

pub fn quote_fresh_session_owner_text(text: &str) -> String {
    // Keep the owner's code and quotes intact while reserving the handoff tags.
    quote_handoff_lines(text, |line| line.replace('<', "‹"))
}

pub const FRESH_SESSION_HEAD_MESSAGES_MAX_BYTES: usize = 24 * 1024;
pub const FRESH_SESSION_HEAD_MESSAGES_HEADING: &str =
    "Messages from your head after the original brief, oldest first:";

pub fn fresh_session_head_messages_section(
    messages: &[prefrontal_core_store::FreshSessionHeadMessage],
) -> String {
    let entries: Vec<String> = messages
        .iter()
        .map(|message| {
            let time = chrono::DateTime::from_timestamp_millis(message.sent_at)
                .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
                .unwrap_or_else(|| message.sent_at.to_string());
            format!(
                "[{time}]\n{}",
                quote_fresh_session_owner_text(&message.text)
            )
        })
        .collect();
    let mut first = 0;
    let mut kept_bytes = entries.iter().map(String::len).sum::<usize>();
    loop {
        let omitted = if first == 0 {
            String::new()
        } else {
            format!("{first} earlier messages from your head are too long to repeat here; ask your head if you need them.\n\n")
        };
        let prefix = format!("{FRESH_SESSION_HEAD_MESSAGES_HEADING}\n{omitted}");
        let separators = entries.len().saturating_sub(first + 1) * 2;
        if prefix.len() + kept_bytes + separators <= FRESH_SESSION_HEAD_MESSAGES_MAX_BYTES {
            return format!("{prefix}{}", entries[first..].join("\n\n"));
        }
        if first + 1 < entries.len() {
            kept_bytes -= entries[first].len();
            first += 1;
            continue;
        }
        // Only the newest message may be cut. Preserve its time and its tail, counting
        // the heading, omission notice and ellipsis inside the section's byte budget.
        let newest = &entries[first];
        let (time, text) = newest.split_once('\n').expect("message has a time line");
        let tail_prefix = "> …";
        let tail_bytes = FRESH_SESSION_HEAD_MESSAGES_MAX_BYTES
            - prefix.len()
            - time.len()
            - 1
            - tail_prefix.len();
        let mut start = text.len().saturating_sub(tail_bytes);
        while !text.is_char_boundary(start) {
            start += 1;
        }
        return format!("{prefix}{time}\n{tail_prefix}{}", &text[start..]);
    }
}

pub fn context_overflow_original_brief(task: &ManagerTaskRecord) -> String {
    let body = task
        .initial_prompt_json
        .as_deref()
        .and_then(|body| serde_json::from_str::<Value>(body).ok());
    let mut sections = Vec::new();
    if let Some(body) = body.as_ref() {
        if let Some(system) = body["system"].as_str() {
            sections.push(system.to_owned());
        }
        if let Some(parts) = body["parts"].as_array() {
            sections.extend(
                parts
                    .iter()
                    .filter_map(|part| part["text"].as_str().map(str::to_owned)),
            );
        }
    }
    if sections.is_empty() {
        return task
            .prompt
            .clone()
            .unwrap_or_else(|| "(original brief unavailable)".into());
    }
    sections.join("\n\n")
}

/// Releases one run's context-overflow revival claim on return or unwind.
pub struct ContextOverflowRevivalClaim {
    pub claims: Arc<Mutex<HashSet<String>>>,
    pub key: String,
}

impl Drop for ContextOverflowRevivalClaim {
    fn drop(&mut self) {
        self.claims
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.key);
    }
}

/// Claim the revival of `task_id`'s overflowed run `run`; None when another report of the
/// same run already holds it.
pub fn claim_context_overflow_revival(
    claims: &Arc<Mutex<HashSet<String>>>,
    task_id: &str,
    run: &str,
) -> Option<ContextOverflowRevivalClaim> {
    let key = format!("{task_id}\n{run}");
    if !claims
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(key.clone())
    {
        return None;
    }
    Some(ContextOverflowRevivalClaim {
        claims: Arc::clone(claims),
        key,
    })
}

/// Newest commit subjects a fresh session's handoff lists by name. The handoff opens a
/// session that replaced one which ran out of context, and a long task can carry dozens of
/// commits, so the rest are counted and left to `git log`.
pub const CONTEXT_OVERFLOW_HANDOFF_COMMITS: usize = 10;
/// Lines kept from the diff stat and from the uncommitted-path listing in that handoff.
pub const CONTEXT_OVERFLOW_HANDOFF_LIST_LINES: usize = 40;
/// Characters kept from any one listed line (a commit subject, stat row or path).
pub const CONTEXT_OVERFLOW_HANDOFF_LINE_CHARS: usize = 160;

/// `text` cut to `max_lines` lines of at most `CONTEXT_OVERFLOW_HANDOFF_LINE_CHARS`
/// characters each. A cut list ends with how many lines were left out and `rest`, the
/// command that shows them; `keep_last` keeps the final line (git's diff-stat totals).
pub fn bounded_handoff_lines(text: &str, max_lines: usize, keep_last: bool, rest: &str) -> String {
    let clip = |line: &str| match line.char_indices().nth(CONTEXT_OVERFLOW_HANDOFF_LINE_CHARS) {
        Some((end, _)) => format!("{}...", &line[..end]),
        None => line.to_owned(),
    };
    let lines: Vec<&str> = text.lines().collect();
    if lines.len() <= max_lines {
        return lines.into_iter().map(clip).collect::<Vec<_>>().join("\n");
    }
    let last = keep_last.then(|| lines[lines.len() - 1]);
    let shown = max_lines - usize::from(last.is_some());
    let mut kept: Vec<String> = lines[..shown].iter().map(|line| clip(line)).collect();
    let omitted = lines.len() - shown - usize::from(last.is_some());
    kept.push(format!("... {omitted} more lines not shown; {rest}"));
    kept.extend(last.map(clip));
    kept.join("\n")
}

pub fn context_overflow_git_handoff(worktree: Option<&crate::worktree::TaskWorktree>) -> String {
    let Some(worktree) = worktree else {
        return "Worktree metadata unavailable; inspect the task directory before editing.".into();
    };
    let get = |args: &[&str]| {
        worktree_git_output(worktree, args).unwrap_or_else(|| "(unavailable)".into())
    };
    let range = format!("{}..HEAD", worktree.base_sha);
    let tip = get(&["rev-parse", "HEAD"]);
    let count = worktree_git_output(worktree, &["rev-list", "--count", &range])
        .and_then(|count| count.parse::<usize>().ok());
    let commits = get(&[
        "log",
        &format!("-n{CONTEXT_OVERFLOW_HANDOFF_COMMITS}"),
        "--format=%h %s",
        &range,
    ]);
    let commits = bounded_handoff_lines(&commits, CONTEXT_OVERFLOW_HANDOFF_COMMITS, false, "");
    let commit_heading = match count {
        Some(count) if count > CONTEXT_OVERFLOW_HANDOFF_COMMITS => format!(
            "Commits since dispatch base: {count} on branch {}; the newest {CONTEXT_OVERFLOW_HANDOFF_COMMITS} subjects are listed, run `git log --oneline {range}` for the other {}",
            worktree.branch, count - CONTEXT_OVERFLOW_HANDOFF_COMMITS),
        Some(count) => format!("Commits since dispatch base: {count} (subjects)"),
        None => "Commits since dispatch base (newest subjects; count unavailable)".into(),
    };
    let stat = bounded_handoff_lines(
        &get(&["diff", "--stat", &worktree.base_sha]),
        CONTEXT_OVERFLOW_HANDOFF_LIST_LINES,
        true,
        &format!("run `git diff --stat {}` for every file", worktree.base_sha),
    );
    let dirty = bounded_handoff_lines(
        &get(&["status", "--short", "--untracked-files=all"]),
        CONTEXT_OVERFLOW_HANDOFF_LIST_LINES,
        false,
        "run `git status --short --untracked-files=all` for every path",
    );
    format!("Worktree: {}\nBranch: {}\nDispatch base: {}\nBranch tip: {tip}\n{commit_heading}:\n{}\n\ngit diff --stat against dispatch base:\n{}\n\nUncommitted changes (paths; inspect these before editing):\n{}",
        worktree.path, worktree.branch, worktree.base_sha,
        if commits.is_empty() { "(none)" } else { &commits },
        if stat.is_empty() { "(none)" } else { &stat },
        if dirty.is_empty() { "(none)" } else { &dirty })
}

/// Broca's reason for a run it ended on a provider error no same-session retry can
/// fix, or None for an error a later send might get past. Overflowing mason workers
/// are handled earlier by `handle_broca_context_overflow`, which opens a fresh
/// conversation once; other roles keep the permanent-error behavior here.
pub fn broca_permanent_error_detail(error: &Value) -> Option<String> {
    let error = crate::task_lifecycle::broca_provider_retry::BrocaProviderError::from_wire(error);
    let permanent = matches!(error.class, Some("permanent" | "context_overflow"))
        || error.provider_code.as_deref() == Some("account_limit_exhausted")
        || matches!(error.status, Some(400 | 403 | 404));
    permanent.then(|| {
        let mut detail = error.detail();
        if let Some(resets) = error.resets_at_ms {
            let minutes = (resets.saturating_sub(now_ms()) / 60_000).max(0);
            detail.push_str(&format!("; the account refills in about {minutes} minutes"));
        }
        detail
    })
}

pub fn broca_stall_notice_text(
    task_id: &str,
    episode: &BrocaEpisode,
    observation: &BrocaStallObservation,
) -> String {
    let run = episode.run_id.as_deref().unwrap_or("(run id not recorded)");
    format!(
        "Background task {task_id} is not progressing: its run {run} {}. The runner said: \"{}\". Prefrontal is {}. {} You will get another notice when it resumes.",
        observation.event, observation.reason, observation.core_action, observation.parent_action
    )
}

pub fn broca_resolution_notice_text(
    task_id: &str,
    episode: &BrocaEpisode,
    resolved_at: i64,
) -> String {
    let run = episode.run_id.as_deref().unwrap_or("(run id not recorded)");
    let minutes = (resolved_at.saturating_sub(episode.since) / 60_000).max(1);
    format!(
        "Background task {task_id} resumed after {minutes} minutes: its run {run} is progressing again (it had stopped because it {}; the runner last said: \"{}\"). Nothing is needed from you.",
        episode.event, episode.reason
    )
}

/// The history line for an interrupted run that core never resumed: a new run started by
/// something other than core's resume prompt ended the stall.
pub fn broca_unresumed_resolution_text(
    task_id: &str,
    episode: &BrocaEpisode,
    resolved_at: i64,
) -> String {
    let run = episode.run_id.as_deref().unwrap_or("(run id not recorded)");
    let minutes = (resolved_at.saturating_sub(episode.since) / 60_000).max(1);
    format!(
        "Background task {task_id} is working again after {minutes} minutes, in a run core did not start: its run {run} had stopped because it {} (the runner last said: \"{}\"), and core's resume prompt for it was never accepted.",
        episode.event, episode.reason
    )
}

/// Local recovery history for one task. Durable under the legacy `brocaDigest` key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BrocaDigest {
    /// (key, line, first seen) for lines not delivered yet.
    pub pending: Vec<(String, String, i64)>,
    /// Keys already delivered, newest last, bounded by [`BROCA_DIGEST_SEEN_CAP`].
    pub seen: Vec<String>,
    pub flushes: u32,
    pub last_flush_at: Option<i64>,
}

impl BrocaDigest {
    /// Queue or refresh a line. Returns whether anything changed.
    pub fn upsert(&mut self, key: &str, line: &str, now: i64) -> bool {
        if self.seen.iter().any(|seen| seen == key) {
            return false;
        }
        match self.pending.iter_mut().find(|(k, _, _)| k == key) {
            Some((_, existing, _)) if existing == line => false,
            Some((_, existing, _)) => {
                *existing = line.to_string();
                true
            }
            None => {
                self.pending.push((key.to_string(), line.to_string(), now));
                let excess = self.pending.len().saturating_sub(BROCA_DIGEST_SEEN_CAP);
                self.pending.drain(..excess);
                true
            }
        }
    }

    pub fn to_value(&self) -> Value {
        json!({
            "pending": self
                .pending
                .iter()
                .map(|(key, line, at)| json!({ "key": key, "line": line, "at": at }))
                .collect::<Vec<_>>(),
            "seen": self.seen,
            "flushes": self.flushes,
            "lastFlushAt": self.last_flush_at,
        })
    }
}

pub fn broca_digest_state(progress_json: Option<&str>) -> BrocaDigest {
    let progress = progress_json
        .filter(|raw| !raw.is_empty())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    broca_digest_state_from(progress.as_ref())
}

fn broca_digest_state_from(progress: Option<&Value>) -> BrocaDigest {
    let Some(value) = progress.and_then(|root| root.get(BROCA_DIGEST_KEY)) else {
        return BrocaDigest::default();
    };
    BrocaDigest {
        pending: value
            .get("pending")
            .and_then(Value::as_array)
            .map(|lines| {
                lines
                    .iter()
                    .filter_map(|line| {
                        Some((
                            line.get("key")?.as_str()?.to_string(),
                            line.get("line")?.as_str()?.to_string(),
                            line.get("at")?.as_i64()?,
                        ))
                    })
                    .collect()
            })
            .unwrap_or_default(),
        seen: value
            .get("seen")
            .and_then(Value::as_array)
            .map(|keys| {
                keys.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default(),
        flushes: value
            .get("flushes")
            .and_then(Value::as_u64)
            .map(|n| u32::try_from(n).unwrap_or(u32::MAX))
            .unwrap_or(0),
        last_flush_at: value.get("lastFlushAt").and_then(Value::as_i64),
    }
}

pub fn broca_recovery_history(progress_json: Option<&str>) -> Value {
    let progress = progress_json.and_then(|body| serde_json::from_str::<Value>(body).ok());
    broca_recovery_history_from(progress.as_ref())
}

pub(crate) fn broca_recovery_history_from(progress: Option<&Value>) -> Value {
    let resume = crate::task_lifecycle::broca_resume::broca_interrupt_resume_state_from(progress);
    let digest = broca_digest_state_from(progress);
    let context = progress.and_then(|progress| progress.get(BROCA_CONTEXT_REVIVAL_KEY).cloned());
    json!({"interruptions": resume.resumes, "contextOverflow": context, "hiccups": digest.pending.iter()
        .map(|(_, line, at)| json!({"at": at, "line": line})).collect::<Vec<_>>()})
}

/// Set (or remove, for None) one top-level key of a progress_json object.
pub fn write_progress_key(progress_json: Option<&str>, key: &str, value: Option<Value>) -> String {
    let mut root = progress_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    match value {
        None => {
            root.remove(key);
        }
        Some(value) => {
            root.insert(key.to_string(), value);
        }
    }
    Value::Object(root).to_string()
}

#[cfg(test)]
mod pool_quota_tests {
    use super::*;

    /// A billing refusal on a key-pool run that names no credential walls only
    /// the key core pinned for that run: it becomes a named-account refusal, so
    /// the run continues with a fresh admission (and a new key) instead of a
    /// provider-wide wall. Other tasks keep the provider-wide reading.
    #[test]
    fn an_unnamed_billing_refusal_on_a_pool_run_is_scoped_to_its_pinned_key() {
        let error = json!({"class": "permanent", "status": 402, "provider_code": "billing_exhausted",
            "message": "Your credit balance is too low to access the Anthropic API."});
        let quota = crate::llm_runner_consumer::broca_quota_exhaustion(&error, 1_000).unwrap();
        assert!(quota.is_provider_billing_wall());
        let run_state = json!({
            "active_run_id": "run-1",
            "run_sends": {"run-1": {"send_id": "s1", "request": {
                "model": {"provider": "anthropic", "model": "m"},
                "auth": {"method": "apikey", "account": "work"}}}}
        });
        let pool_task = ManagerTaskRecord {
            model_json: Some(json!({"providerID": "anthropic-platform", "modelID": "m",
                "runner": {"provider": "anthropic", "model": "m", "auth": {"method": "apikey", "account": "work"},
                           "pool": "anthropic-platform"}}).to_string()),
            substrate_run_json: Some(run_state.to_string()),
            ..Default::default()
        };
        let scoped = pool_scoped_quota(&pool_task, &quota).expect("a pool run is scoped");
        assert!(scoped.account_scoped && !scoped.is_provider_billing_wall());
        assert_eq!(scoped.account_ref.as_deref(), Some("apikey:anthropic:work"));
        let subscription_task = ManagerTaskRecord {
            model_json: Some(json!({"providerID": "anthropic", "modelID": "m"}).to_string()),
            substrate_run_json: Some(run_state.to_string()),
            ..Default::default()
        };
        assert_eq!(pool_scoped_quota(&subscription_task, &quota), None);
    }
}
