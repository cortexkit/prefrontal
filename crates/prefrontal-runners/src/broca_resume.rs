//! Interrupted-run budgets separate provider and supervisor recovery from worker failures.

pub use crate::catalog_follower::supervisor::{
    broca_resume_provider_health, broca_supervisor_modules,
};
use crate::llm_runner_consumer::{LlmRunnerLineageRunState, LlmRunnerStatusSnapshot};
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart, TranscriptOrder};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const BROCA_INTERRUPT_RESUME_KEY: &str = "brocaInterruptResume";
pub const BROCA_INTERRUPT_RESUME_MAX: u32 = 3;
pub const BROCA_OUTAGE_RESUME_MAX: usize = 6;
pub const BROCA_OUTAGE_WINDOW_MS: i64 = 60 * 60_000;
pub const BROCA_HEALTHY_PROGRESS_MS: i64 = 30 * 60_000;
pub const BROCA_PROGRESS_GAP_MS: i64 = 5 * 60_000;
pub const BROCA_ACTIVE_RUN_KEY: &str = "brocaLastActiveRun";
pub const BROCA_FLEET_INTERRUPTION_KEY: &str = "brocaFleetInterruption";
pub const BROCA_FLEET_INTERRUPTION_KIND: &str = "fleet_interruption";
pub const BROCA_PREVIOUS_PROCESS_ENDED_KIND: &str = "previous_process_ended_unsealed";
pub const BROCA_ADMISSION_REFUSAL_KIND: &str = "account_selection_refused";
pub const SPEND_CHECK_RESUME_KIND: &str =
    crate::llm_runner_consumer::refusal_rule::SPEND_CHECK_UNAVAILABLE;
pub const BROCA_FLEET_INTERRUPTION_EVIDENCE: &str =
    "fleet-wide interruption without a reported reason";
pub const BROCA_REPEAT_WINDOW_MS: i64 = 30 * 60_000;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct BrocaInterruptResume {
    /// Worker/unknown failures since the last sustained healthy stretch, not total resumes.
    pub count: u32,
    pub resumed_run_ids: Vec<String>,
    pub last_resume_at: Option<i64>,
    pub last_interrupted_at: Option<i64>,
    pub last_progress_probe_at: Option<i64>,
    pub budget_reset_at: Option<i64>,
    /// Stable tool-result identity, or a sequence token from an older checkpoint.
    pub last_tool_result_seq: Option<String>,
    pub outage_resume_at: Vec<i64>,
    pub resumes: Vec<BrocaResumeRecord>,
    pub pending_resume: Option<BrocaResumeRecord>,
    pub admission_retry: Option<BrocaAdmissionRetry>,
    pub last_resume_head: Option<String>,
    /// The last ceiling-ended run, retained through active polls until a different ending.
    pub last_output_ceiling_run_id: Option<String>,
    /// Survives activity on the fresh session; only a different terminal ending resets it.
    pub last_context_overflow_run_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrocaAdmissionRetry {
    pub run_id: String,
    pub retry_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrocaResumeRecord {
    pub run_id: String,
    pub at: i64,
    pub counted: bool,
    pub cause: BrocaResumeCause,
    #[serde(default)]
    pub indeterminate_tool_calls: Option<Vec<String>>,
    /// The counted budget at this recovery, not the current (possibly reset) total.
    #[serde(default)]
    pub counted_total: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrocaResumeCause {
    pub kind: String,
    pub provider: Option<String>,
    pub evidence: String,
    pub interruption_reason: Option<String>,
    pub provider_health: Option<Value>,
}

impl BrocaResumeCause {
    pub fn counted(&self) -> bool {
        self.kind == "worker_or_unknown"
    }

    pub fn provider_name(&self) -> &str {
        match self.provider.as_deref() {
            Some("aft") => "AFT",
            Some("broca") => "Broca",
            Some(provider) => provider,
            None => "tool provider",
        }
    }
}

impl BrocaInterruptResume {
    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("resume state serializes")
    }

    pub fn evidence_since(&self) -> i64 {
        self.last_interrupted_at
            .unwrap_or(0)
            .max(self.last_resume_at.unwrap_or(0))
    }

    pub fn prune_outages(&mut self, now: i64) {
        self.outage_resume_at
            .retain(|at| now.saturating_sub(*at) < BROCA_OUTAGE_WINDOW_MS);
    }

    pub fn spend_check_retry_at(&self, now: i64) -> i64 {
        let recent = self
            .resumes
            .iter()
            .rev()
            .take_while(|record| {
                record.cause.kind == SPEND_CHECK_RESUME_KIND
                    && now.saturating_sub(record.at) < BROCA_OUTAGE_WINDOW_MS
            })
            .count();
        let delay = 1_000_i64 << recent.min(8);
        let slot = if self.outage_resume_at.len() >= BROCA_OUTAGE_RESUME_MAX {
            self.outage_resume_at
                .first()
                .copied()
                .unwrap_or(now)
                .saturating_add(BROCA_OUTAGE_WINDOW_MS)
        } else {
            now
        };
        now.saturating_add(delay).max(slot)
    }

    pub fn record_resume(&mut self, run: String, cause: BrocaResumeCause, now: i64) {
        self.pending_resume = None;
        self.admission_retry = None;
        self.last_output_ceiling_run_id = (cause.kind == "output_ceiling").then(|| run.clone());
        self.last_context_overflow_run_id = (cause.kind == "context_overflow").then(|| run.clone());
        let counted = cause.counted();
        if counted {
            self.count += 1;
        } else if !matches!(
            cause.kind.as_str(),
            "account_limit_exhausted" | BROCA_ADMISSION_REFUSAL_KIND
        ) {
            self.outage_resume_at.push(now);
        }
        self.resumed_run_ids.push(run.clone());
        self.last_resume_at = Some(now);
        self.last_interrupted_at = Some(now);
        self.resumes.push(BrocaResumeRecord {
            run_id: run,
            at: now,
            counted,
            cause,
            indeterminate_tool_calls: None,
            counted_total: self.count,
        });
    }

    /// Supervisor restarts, admission refusals, runs left without a recorded terminal state
    /// when Broca stops, and fleet-wide interruptions are infrastructure events, not worker
    /// instability. Warn once when other interruptions cross three recoveries in thirty minutes.
    pub fn notice_reason(&self, now: i64) -> Option<&'static str> {
        let last = self.resumes.last()?;
        if matches!(
            last.cause.kind.as_str(),
            "supervisor_restart"
                | BROCA_FLEET_INTERRUPTION_KIND
                | BROCA_PREVIOUS_PROCESS_ENDED_KIND
                | BROCA_ADMISSION_REFUSAL_KIND
                | SPEND_CHECK_RESUME_KIND
        ) {
            return None;
        }
        if last.counted && self.count == BROCA_INTERRUPT_RESUME_MAX {
            return Some("the worker used its LAST counted resume");
        }
        let recent = self
            .resumes
            .iter()
            .filter(|record| {
                !matches!(
                    record.cause.kind.as_str(),
                    "supervisor_restart"
                        | BROCA_FLEET_INTERRUPTION_KIND
                        | BROCA_PREVIOUS_PROCESS_ENDED_KIND
                        | BROCA_ADMISSION_REFUSAL_KIND
                        | SPEND_CHECK_RESUME_KIND
                ) && record.at <= now
                    && now - record.at < BROCA_REPEAT_WINDOW_MS
            })
            .count();
        (recent == 3).then_some("the worker was interrupted three times in thirty minutes")
    }

    /// A status saying "active" is not enough. Require actual successful tool results
    /// throughout the stretch, with no failed result or long idle gap between them.
    pub fn observe_progress(&mut self, messages: &[CanonicalMessage], now: i64) {
        let since = self.evidence_since().max(self.budget_reset_at.unwrap_or(0));
        let (mut start, mut last) = (None, None);
        for message in TranscriptOrder::oldest_first(messages) {
            let at = message.completed_at.unwrap_or(message.created_at);
            if at <= since || at > now {
                continue;
            }
            for part in &message.parts {
                let CanonicalPart::ToolResult { is_error, .. } = part else {
                    continue;
                };
                if *is_error || message.error.is_some() {
                    start = None;
                    last = None;
                    continue;
                }
                if last.is_none_or(|last| at - last > BROCA_PROGRESS_GAP_MS) {
                    start = Some(at);
                }
                last = Some(at);
            }
        }
        if let (Some(start), Some(last)) = (start, last) {
            if last - start >= BROCA_HEALTHY_PROGRESS_MS
                && now.saturating_sub(last) <= BROCA_PROGRESS_GAP_MS
            {
                self.count = 0;
                self.budget_reset_at = Some(now);
            }
        }
        self.last_progress_probe_at = Some(now);
    }
}

/// Account-selection codes identify a refusal before model admission. A generic transient
/// provider error, or a message merely quoting a routing code, is not admission evidence.
pub fn broca_admission_refusal(snapshot: &LlmRunnerStatusSnapshot) -> Option<BrocaResumeCause> {
    // Positive run-scoped output evidence takes precedence over the refusal code.
    // Session history cannot provide this veto: it may belong to an earlier run.
    if snapshot.state != Some(LlmRunnerLineageRunState::Error)
        || snapshot
            .step
            .as_ref()
            .is_some_and(|step| step.last_content_at_ms.is_some())
        || snapshot.usage.as_ref().is_some_and(|usage| {
            ["output_tokens", "outputTokens"]
                .iter()
                .any(|key| usage[*key].as_u64().is_some_and(|tokens| tokens > 0))
        })
    {
        return None;
    }
    let error = snapshot.error.as_ref()?;
    if !error["class"]
        .as_str()
        .is_some_and(|class| class.eq_ignore_ascii_case("transient"))
        || !["provider_code", "code"].iter().any(|key| {
            matches!(
                error[*key].as_str(),
                Some("account_selection_refused" | "account_selection_unavailable")
            )
        })
    {
        return None;
    }
    Some(BrocaResumeCause {
        kind: BROCA_ADMISSION_REFUSAL_KIND.into(),
        provider: Some("broca".into()),
        evidence: crate::llm_runner_consumer::describe_broca_run_error(error)
            .unwrap_or_else(|| error.to_string()),
        interruption_reason: None,
        provider_health: None,
    })
}

pub fn broca_admission_retry_delay_ms(error: &Value) -> i64 {
    error["retry_after_ms"]
        .as_i64()
        .filter(|delay| *delay >= 0)
        .or_else(|| {
            error["retry_after_secs"]
                .as_f64()
                .filter(|seconds| {
                    seconds.is_finite() && *seconds >= 0.0 && *seconds * 1_000.0 < i64::MAX as f64
                })
                .map(|seconds| (seconds * 1_000.0).ceil() as i64)
        })
        .unwrap_or(prefrontal_core::manager::rate_limit::TRANSIENT_BACKOFF_MS)
}

/// Trust infrastructure interruption reasons only when the runner advertises their contract.
/// Unknown or absent reasons remain eligible for independent supervisor evidence.
pub fn broca_runner_interruption_cause(
    reason: Option<&str>,
    groups: &[Value],
) -> Option<BrocaResumeCause> {
    let reason = reason?;
    let kind = match reason {
        "runner_shutdown" | "runner_crash" => "supervisor_restart",
        "host_exited" | "host_interrupted" => "harness_host_exited",
        _ => return None,
    };
    if !groups.iter().any(|group| group == "interrupt_reason") {
        return None;
    }
    Some(BrocaResumeCause {
        kind: kind.into(),
        provider: Some("broca".into()),
        evidence: format!("Broca reported {reason}"),
        interruption_reason: Some(reason.into()),
        provider_health: None,
    })
}

/// Infer a supervisor-restart cause only when this run was recently observed active
/// and the supervisor reports an exit at or after it (or is draining/restarting).
/// The runner can already be back up when polled, and an ambiguous dispatch can be
/// a consequence of its shutdown rather than evidence against a restart.
pub fn broca_supervisor_restart_cause(
    progress_json: Option<&str>,
    run: &str,
    reason: Option<&str>,
    health: Option<&[Value]>,
    now: i64,
) -> Option<BrocaResumeCause> {
    let root: Value = serde_json::from_str(progress_json?).ok()?;
    let active = &root[BROCA_ACTIVE_RUN_KEY];
    let at = active["at"].as_i64()?;
    if active["runId"].as_str() != Some(run) || at > now || now - at > BROCA_PROGRESS_GAP_MS {
        return None;
    }
    let row = supervisor_row(health, "broca")?;
    let exit = row["last_exit_ms"].as_i64().unwrap_or(0);
    let exited = exit >= at && exit <= now && now - exit <= BROCA_PROGRESS_GAP_MS;
    if !exited && !matches!(row["state"].as_str(), Some("draining" | "restarting")) {
        return None;
    }
    Some(BrocaResumeCause {
        kind: "supervisor_restart".into(),
        provider: Some("broca".into()),
        evidence: format!(
            "Broca supervisor {} (last_exit_ms {exit}) after active status for run {run} at {at}",
            row["state"].as_str().unwrap_or("exit")
        ),
        interruption_reason: reason.map(str::to_owned),
        provider_health: Some(row.clone()),
    })
}

pub fn broca_interrupt_resume_state(progress_json: Option<&str>) -> BrocaInterruptResume {
    let progress = progress_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    broca_interrupt_resume_state_from(progress.as_ref())
}

pub fn broca_interrupt_resume_state_from(progress: Option<&Value>) -> BrocaInterruptResume {
    progress
        .and_then(|root| root.get(BROCA_INTERRUPT_RESUME_KEY).cloned())
        .map(|mut value| {
            // Older readers saturated oversized counts rather than granting a new budget.
            if let Some(count) = value.get("count").and_then(Value::as_u64) {
                value["count"] = json!(count.min(u32::MAX as u64));
            }
            value
        })
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or_default()
}

/// Broca can be killed without the host crashing. An unsealed run is infrastructure
/// recovery, not a worker failure; only independent OS evidence warrants crash parking.
pub fn broca_previous_process_ended_cause(error: Option<&Value>) -> Option<BrocaResumeCause> {
    let error = error?;
    if !crate::llm_runner_consumer::is_previous_process_ended_unsealed(error) {
        return None;
    }
    Some(BrocaResumeCause {
        kind: BROCA_PREVIOUS_PROCESS_ENDED_KIND.into(),
        provider: Some("broca".into()),
        evidence: error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("the previous Broca process ended without sealing this run")
            .chars()
            .take(500)
            .collect(),
        interruption_reason: None,
        provider_health: None,
    })
}

fn supervisor_row<'a>(health: Option<&'a [Value]>, module: &str) -> Option<&'a Value> {
    health?
        .iter()
        .find(|row| row["module_id"].as_str() == Some(module))
}

/// Attribute only the newest recent tool result. An old outage elsewhere in a long
/// session, or the worker quoting an outage in prose, cannot excuse a new failure.
pub fn broca_resume_cause(
    reason: Option<&str>,
    error: Option<&Value>,
    messages: &[CanonicalMessage],
    provider: Option<String>,
    health: Option<&[Value]>,
    since: i64,
    consumed_result: Option<&str>,
    now: i64,
) -> BrocaResumeCause {
    let provider_health = provider
        .as_deref()
        .and_then(|provider| supervisor_row(health, provider))
        .cloned();
    let mut cause = BrocaResumeCause {
        kind: "worker_or_unknown".into(),
        provider,
        evidence: reason
            .unwrap_or("interrupted: cause not reported")
            .chars()
            .take(500)
            .collect(),
        interruption_reason: reason.map(|reason| reason.chars().take(500).collect()),
        provider_health,
    };
    let normalized = reason
        .unwrap_or_default()
        .to_ascii_lowercase()
        .replace(['_', '-'], " ");
    if matches!(
        normalized.as_str(),
        "restart" | "restart pause" | "broca restart" | "supervisor restart pause"
    ) || normalized.contains("supervisor restart")
    {
        cause.kind = "supervisor_restart".into();
        cause.provider = Some("broca".into());
        cause.provider_health = supervisor_row(health, "broca").cloned();
        return cause;
    }
    let newest_result = TranscriptOrder::oldest_first(messages)
        .into_iter()
        .rev()
        .find_map(|message| {
            message.parts.iter().rev().find_map(|part| match part {
                CanonicalPart::ToolResult {
                    content, is_error, ..
                } => Some((message, *is_error, content)),
                _ => None,
            })
        })
        .and_then(|(message, is_error, content)| {
            let at = message.completed_at.unwrap_or(message.created_at);
            // Timestamp-less messages receive the read time in the canonical decoder,
            // just after the status poll's time. Stable message ids prevent the same old
            // outage result from excusing a second run after it is read again.
            if at <= since
                || at > now.saturating_add(5_000)
                || now.saturating_sub(at) > BROCA_PROGRESS_GAP_MS
                || consumed_result.is_some_and(|id| message.matches_checkpoint(id))
            {
                return None;
            }
            Some((is_error, content))
        });
    let detail = error
        .filter(|error| !error.is_null())
        .or_else(|| newest_result.and_then(|(is_error, content)| is_error.then_some(content)));
    let Some(detail) = detail else { return cause };
    // Inspect the error message, not arbitrary successfully-read file contents.
    let text = detail
        .as_str()
        .or_else(|| detail.get("message").and_then(Value::as_str))
        .or_else(|| detail.get("error").and_then(Value::as_str))
        .unwrap_or_default();
    let lower = text.to_ascii_lowercase();
    let named_provider = detail.get("module_id").and_then(Value::as_str).or_else(|| {
        text.split_once("module_id '")
            .and_then(|(_, rest)| rest.split_once('\'').map(|(module, _)| module))
    });
    if let Some(provider) = named_provider {
        cause.provider = Some(provider.to_string());
        cause.provider_health = supervisor_row(health, provider).cloned();
    }
    if lower.contains("tool plane unavailable") || lower.contains("slow to accept new routes") {
        cause.kind = "tool_plane_unavailable".into();
    } else if lower.contains("route.bind")
        && (lower.contains("timeout")
            || lower.contains("timed out")
            || lower.contains("did not answer"))
    {
        // A busy but healthy route timing out is not automatically a provider outage.
        let degraded = cause.provider_health.as_ref().is_some_and(|row| {
            let probe = row["last_probe_ms"].as_i64().unwrap_or(0);
            let fresh = probe > 0
                && probe <= now
                && now - probe <= BROCA_PROGRESS_GAP_MS
                && probe >= row["last_exit_ms"].as_i64().unwrap_or(0);
            (fresh && row["health"] == "degraded") || row["state"] == "restarting"
        });
        if degraded {
            cause.kind = "route_bind_provider_outage".into();
        }
    }
    cause.evidence = text.chars().take(500).collect();
    cause
}

pub fn broca_latest_tool_result_seq(messages: &[CanonicalMessage]) -> Option<String> {
    TranscriptOrder::oldest_first(messages)
        .into_iter()
        .rev()
        .find(|message| {
            message
                .parts
                .iter()
                .any(|part| matches!(part, CanonicalPart::ToolResult { .. }))
        })
        .and_then(CanonicalMessage::identity)
}
