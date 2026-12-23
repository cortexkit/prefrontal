//! Interrupted-run budgets separate provider and supervisor recovery from worker failures.

use crate::llm_runner_consumer::{LlmRunnerLineageRunState, LlmRunnerStatusSnapshot};
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart, TranscriptOrder};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::net::TcpStream;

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

pub(crate) fn broca_interrupt_resume_state_from(progress: Option<&Value>) -> BrocaInterruptResume {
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

/// The supervisor table is daemon-owned: it does not need a fresh route into the
/// wedged module. A missing/slow daemon is unknown evidence, never an outage verdict.
pub async fn broca_resume_provider_health(path: &Path) -> Option<Vec<Value>> {
    broca_supervisor_modules(path).await
}

/// Read the current endpoint from disk for each probe. An empty supervisor table
/// is evidence that Broca is absent, distinct from a daemon that could not be read.
pub async fn broca_supervisor_modules(path: &Path) -> Option<Vec<Value>> {
    tokio::time::timeout(Duration::from_millis(500), async {
        let conn = connection_file::read(path).ok()?;
        let endpoint = conn.endpoints.first()?;
        let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .ok()?;
        authenticate_client(&mut stream, &conn, Duration::from_millis(500))
            .await
            .ok()?;
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            42,
            serde_json::to_vec(&json!({"op": "supervisor.list"})).ok()?,
        )
        .ok()?;
        write_frame(&mut stream, &frame).await.ok()?;
        loop {
            let frame = read_frame(&mut stream).await.ok()??;
            if frame.header.channel != 0 || frame.header.corr != 42 {
                continue;
            }
            if frame.header.ty != FrameType::Response {
                return None;
            }
            let value: Value = serde_json::from_slice(&frame.body).ok()?;
            return value
                .get("modules")
                .or_else(|| value.get("result")?.get("modules"))?
                .as_array()
                .cloned();
        }
    })
    .await
    .ok()
    .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supervisor_exit_inference_requires_recent_active_same_run() {
        let progress = json!({BROCA_ACTIVE_RUN_KEY: {"runId": "run-a", "at": 10_000}}).to_string();
        let health = [json!({"module_id": "broca", "state": "running", "last_exit_ms": 11_000})];
        let classify = |health: Option<&[Value]>| {
            broca_supervisor_restart_cause(Some(&progress), "run-a", None, health, 12_000)
        };
        assert!(classify(Some(&health)).is_some());
        assert!(classify(Some(&[])).is_none());
        assert!(classify(None).is_none());
        assert!(broca_supervisor_restart_cause(
            Some(&progress),
            "run-b",
            None,
            Some(&health),
            12_000
        )
        .is_none());
        assert!(broca_supervisor_restart_cause(
            Some(&progress),
            "run-a",
            Some("ambiguous_tool_dispatch"),
            Some(&health),
            12_000
        )
        .is_some());
        assert!(
            broca_supervisor_restart_cause(None, "run-a", None, Some(&health), 12_000).is_none()
        );
        assert!(broca_supervisor_restart_cause(
            Some(&progress),
            "run-a",
            None,
            Some(&health),
            400_000
        )
        .is_none());
        for exit in [0, 9_000, 13_000] {
            let health = [json!({"module_id": "broca", "state": "running", "last_exit_ms": exit})];
            assert!(broca_supervisor_restart_cause(
                Some(&progress),
                "run-a",
                None,
                Some(&health),
                12_000
            )
            .is_none());
        }
        for state in ["draining", "restarting"] {
            let health = [json!({"module_id": "broca", "state": state})];
            assert!(broca_supervisor_restart_cause(
                Some(&progress),
                "run-a",
                None,
                Some(&health),
                12_000
            )
            .is_some());
        }
    }

    #[test]
    fn runner_interruption_reasons_require_the_advertised_group() {
        for (reason, expected_kind) in [
            ("runner_shutdown", "supervisor_restart"),
            ("runner_crash", "supervisor_restart"),
            ("host_exited", "harness_host_exited"),
            ("host_interrupted", "harness_host_exited"),
        ] {
            let cause = broca_runner_interruption_cause(Some(reason), &[json!("interrupt_reason")])
                .expect("advertised infrastructure interruption");
            assert_eq!(cause.kind, expected_kind);
            assert!(!cause.counted());
            assert_eq!(cause.interruption_reason.as_deref(), Some(reason));
            assert!(broca_runner_interruption_cause(Some(reason), &[]).is_none());
            assert!(
                broca_runner_interruption_cause(Some(reason), &[json!("run_tool_calls")]).is_none()
            );
        }
        for reason in [
            None,
            Some("interrupted"),
            Some("future_reason"),
            Some("RUNNER_SHUTDOWN"),
        ] {
            assert!(
                broca_runner_interruption_cause(reason, &[json!("interrupt_reason")]).is_none()
            );
        }
    }

    #[test]
    fn captured_extended_tool_outage_error_is_still_a_free_tool_plane_outage() {
        use crate::broca_tool_outage_samples::{read_answer, RESULT_ORDINAL};
        let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(read_answer())
            .expect("the extended tool error leaves the read decodable");
        // The capture's rows carry `written_at`, which the read decoder does not take as
        // a timestamp, so they get the read time; judge them just after that.
        let now = snapshot.messages[RESULT_ORDINAL as usize].created_at + 1;
        let aft_health = json!({"module_id": "aft", "state": "restarting"});
        let classify = |provider: Option<&str>| {
            broca_resume_cause(
                Some("ambiguous_tool_dispatch"),
                None,
                &snapshot.messages,
                provider.map(str::to_string),
                Some(std::slice::from_ref(&aft_health)),
                0,
                None,
                now,
            )
        };
        let cause = classify(Some("aft"));
        assert_eq!(cause.kind, "tool_plane_unavailable");
        assert!(
            !cause.counted(),
            "a provider outage spends no worker budget"
        );
        assert_eq!(cause.provider.as_deref(), Some("aft"));
        assert_eq!(cause.evidence, "tool plane unavailable");
        assert_eq!(cause.provider_health.as_ref(), Some(&aft_health));

        // The classifier names a provider only from `module_id`. The new `module`
        // sibling is not read, so without a provider from the run's tool list the
        // outage is still recognised but left unattributed.
        let unnamed = classify(None);
        assert_eq!(unnamed.kind, "tool_plane_unavailable");
        assert!(!unnamed.counted());
        assert_eq!(unnamed.provider, None);
        assert_eq!(unnamed.provider_health, None);
    }

    fn result(at: i64, content: Value, is_error: bool) -> CanonicalMessage {
        CanonicalMessage {
            notice: false,
            message_id: None,
            role: "tool".into(),
            created_at: at,
            completed_at: Some(at),
            seq: None,
            is_compaction: false,
            error: None,
            parts: vec![CanonicalPart::ToolResult {
                content,
                is_error,
                call_id: None,
            }],
        }
    }

    #[test]
    fn resume_result_mid_survives_ordinal_shift() {
        let mut message = result(1_000, json!({"message":"tool plane unavailable"}), true);
        message.message_id = Some("stable-result".into());
        message.seq = Some(prefrontal_core::manager::canonical::MessageOrder::Ordinal(
            0,
        ));
        let checkpoint = broca_latest_tool_result_seq(&[message.clone()]).unwrap();
        assert_eq!(checkpoint, "stable-result");
        message.seq = Some(prefrontal_core::manager::canonical::MessageOrder::Ordinal(
            1,
        ));
        assert!(broca_resume_cause(
            None,
            None,
            &[message.clone()],
            None,
            None,
            0,
            Some(&checkpoint),
            2_000
        )
        .counted());
        assert!(
            message.matches_checkpoint("1"),
            "legacy sequence checkpoints remain readable"
        );
        assert_eq!(broca_latest_tool_result_seq(&[message]), Some(checkpoint));
    }

    #[test]
    fn provider_fallback_resume_classification() {
        use crate::broca_provider_fallback_samples::{self as samples, as_read_answer, captures};
        for (_, answer) in captures() {
            let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(
                as_read_answer(answer.clone()),
            )
            .unwrap();
            samples::assert_messages(&snapshot.messages, &answer);
            let now = snapshot.messages[2].created_at + 1;
            let cause = broca_resume_cause(
                Some("ambiguous_tool_dispatch"),
                None,
                &snapshot.messages,
                None,
                None,
                0,
                None,
                now,
            );
            assert_eq!(cause.kind, "worker_or_unknown");
            assert!(cause.counted());
            assert_eq!(cause.evidence, "ambiguous_tool_dispatch");
        }
    }

    #[test]
    fn broca_media_resume_classification() {
        for (_, answer) in crate::broca_media_samples::read_answers() {
            let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(
                crate::broca_provider_fallback_samples::as_read_answer(answer),
            )
            .unwrap();
            let cause = broca_resume_cause(
                Some("ambiguous_tool_dispatch"),
                None,
                &snapshot.messages,
                None,
                None,
                0,
                None,
                snapshot.messages[4].created_at + 1,
            );
            assert_eq!(cause.kind, "worker_or_unknown");
            assert!(cause.counted());
            assert_eq!(cause.evidence, "ambiguous_tool_dispatch");
        }
    }

    #[test]
    fn rich_ui_stamp_resume_classification() {
        for (_, answer) in crate::broca_rich_ui_stamp_samples::read_answers() {
            let snapshot =
                crate::llm_runner_consumer::snapshot_from_inline_fixture(answer).unwrap();
            let cause = broca_resume_cause(
                Some("ambiguous_tool_dispatch"),
                None,
                &snapshot.messages,
                None,
                None,
                0,
                None,
                snapshot.messages[1].created_at + 1,
            );
            assert_eq!(cause.kind, "worker_or_unknown");
            assert!(cause.counted());
        }
    }

    #[test]
    fn route_bind_needs_current_health_of_the_named_provider() {
        let now = 10_000_000;
        let detail = json!({"message": "module_id 'aft' did not answer route.bind: timeout"});
        let health = json!({"module_id": "aft", "health": "degraded", "state": "running", "last_probe_ms": now - 1});
        let classify = |rows: Option<&[Value]>| {
            broca_resume_cause(
                None,
                Some(&detail),
                &[],
                Some("other".into()),
                rows,
                0,
                None,
                now,
            )
        };
        assert!(!classify(Some(std::slice::from_ref(&health))).counted());
        assert!(classify(Some(&[])).counted());
        assert!(classify(None).counted());
        assert!(classify(Some(&[
            json!({"module_id": "other", "health": "degraded", "last_probe_ms": now})
        ]))
        .counted());
        let mut stale = health.clone();
        stale["last_probe_ms"] = json!(now - BROCA_PROGRESS_GAP_MS - 1);
        assert!(classify(Some(&[stale])).counted());
        let mut exited = health.clone();
        exited["last_exit_ms"] = json!(now);
        assert!(classify(Some(&[exited])).counted());
        let mut healthy = health;
        healthy["health"] = json!("ok");
        assert!(classify(Some(&[healthy])).counted());
        assert!(!classify(Some(&[json!({"module_id": "aft", "state": "restarting"})])).counted());
    }

    #[test]
    fn old_outages_and_successful_output_cannot_exempt_an_interruption() {
        let now = 10_000_000;
        let classify = |messages: &[CanonicalMessage], since| {
            broca_resume_cause(
                Some("ambiguous_tool_dispatch"),
                None,
                messages,
                Some("aft".into()),
                None,
                since,
                None,
                now,
            )
        };
        let outage = result(now - 2, json!({"message": "tool plane unavailable"}), true);
        assert!(!classify(&[outage.clone()], 0).counted());
        assert!(classify(&[outage.clone()], now - 2).counted());
        assert!(classify(
            &[result(
                now - BROCA_PROGRESS_GAP_MS - 1,
                json!("tool plane unavailable"),
                true
            )],
            0
        )
        .counted());
        assert!(classify(
            &[result(now - 1, json!("tool plane unavailable"), false)],
            0
        )
        .counted());
        assert!(classify(&[outage, result(now - 1, json!("done"), false)], 0).counted());
        assert!(classify(&[], 0).counted());
        let mut timestamp_less =
            result(now + 1, json!({"message": "tool plane unavailable"}), true);
        timestamp_less.seq = Some(prefrontal_core::manager::canonical::MessageOrder::Ordinal(
            9,
        ));
        assert!(
            !classify(&[timestamp_less.clone()], 0).counted(),
            "the decoder's fallback read time can follow the poll time"
        );
        assert!(
            broca_resume_cause(
                None,
                None,
                &[timestamp_less],
                Some("aft".into()),
                None,
                0,
                Some("9"),
                now
            )
            .counted(),
            "rereading a consumed ordinal is not a fresh outage"
        );
    }

    #[test]
    fn long_idle_or_failed_results_do_not_forgive_counted_interruptions() {
        let base = 10_000_000;
        let seed = BrocaInterruptResume {
            count: 2,
            last_resume_at: Some(base),
            ..Default::default()
        };
        let progress: Vec<_> = (1..=32)
            .map(|i| result(base + i * 60_000, json!("done"), false))
            .collect();
        let mut state = seed.clone();
        state.observe_progress(&progress[..30], base + 30 * 60_000);
        assert_eq!(
            state.count, 2,
            "29 minutes between results is short of the reset"
        );
        state.observe_progress(&progress, base + 32 * 60_000);
        assert_eq!(state.count, 0);
        state = seed.clone();
        state.observe_progress(
            &[progress[0].clone(), progress[31].clone()],
            base + 32 * 60_000,
        );
        assert_eq!(
            state.count, 2,
            "two results separated by idle time are not sustained progress"
        );
        let mut failed = progress.clone();
        failed[20] = result(base + 21 * 60_000, json!("failed"), true);
        state.observe_progress(&failed, base + 32 * 60_000);
        assert_eq!(state.count, 2);
        state = seed;
        state.observe_progress(&progress, base + 40 * 60_000);
        assert_eq!(
            state.count, 2,
            "stale progress cannot forgive a later interruption"
        );
    }

    #[test]
    fn legacy_count_and_resume_identity_survive_new_state_roundtrips() {
        let old = json!({BROCA_INTERRUPT_RESUME_KEY: {"count": 2, "resumedRunIds": ["old"], "lastResumeAt": 7}}).to_string();
        let mut state = broca_interrupt_resume_state(Some(&old));
        assert_eq!(state.count, 2);
        assert_eq!(state.resumed_run_ids, ["old"]);
        let cause = broca_resume_cause(Some("restart_pause"), None, &[], None, None, 0, None, 8);
        state.record_resume("new".into(), cause, 8);
        let encoded = json!({BROCA_INTERRUPT_RESUME_KEY: state.to_value()}).to_string();
        assert_eq!(broca_interrupt_resume_state(Some(&encoded)), state);
        assert_eq!(state.count, 2);
        let oversized = json!({BROCA_INTERRUPT_RESUME_KEY: {"count": u64::MAX}}).to_string();
        assert_eq!(
            broca_interrupt_resume_state(Some(&oversized)).count,
            u32::MAX
        );
    }
}
