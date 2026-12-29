use crate::broca_resume::{broca_interrupt_resume_state, BrocaAdmissionRetry};
use crate::llm_runner_consumer::worker_catalog;
use crate::work_run_state::parse_llm_runner_run_state;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::Value;

pub const BROCA_PROVIDER_RETRY_KEY: &str = "brocaProviderRetry";

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct BrocaProviderRetry {
    /// Retries already scheduled in the current streak, not across the whole task.
    pub attempts: u32,
    /// When the current streak's first run failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failing_since_ms: Option<i64>,
    pub pending: Option<BrocaProviderRetryTurn>,
    #[serde(default)]
    pub terminal_provider_outcome: Option<BrocaTerminalProviderOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_model_refusal: Option<BrocaModelRefusal>,
}

impl BrocaProviderRetry {
    pub fn reset_after_progress(&mut self, run: &str) -> bool {
        if self.pending.as_ref().is_none_or(|wait| wait.run_id == run) {
            return false;
        }
        self.attempts = 0;
        self.failing_since_ms = None;
        self.pending = None;
        true
    }
}

/// The route whose provider refused the request or withdrew the model. Sending
/// the same request to that route again fails the same way, yet routing does not
/// steer a later selection away from it on its own:
/// the error is not charged against the route, and a retry's work item reference
/// is attribution only. So an owner's retry of the work item reads this record
/// and excludes the route (see `exclude_model_refusal_route_on_retry`).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BrocaModelRefusal {
    pub run_id: String,
    pub route_key: String,
    pub provider_code: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BrocaTerminalProviderOutcome {
    pub run_id: String,
    pub provider_outcome: crate::routing_wire::ProviderOutcome,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BrocaProviderRetryTurn {
    #[serde(default)]
    pub routing_probes: i64,
    pub run_id: String,
    pub error: BrocaProviderError,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner_causes: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_id: Option<BrocaRetryCredentialId>,
    pub retry_at: i64,
    pub routing_deadline: i64,
    pub replay_turn: bool,
    pub effect_id: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BrocaRetryCredentialId(String);

impl BrocaRetryCredentialId {
    pub fn for_run(
        task: &ManagerTaskRecord,
        root: &std::path::Path,
        session: &str,
        run: &str,
    ) -> Option<Self> {
        let run_state = parse_llm_runner_run_state(task);
        let (auth, provider) = match run_state.send_for_run(root, session, run) {
            Some(send) => (&send.request["auth"], &send.request["model"]["provider"]),
            None if !crate::llm_runner_consumer::runner_owned_run(&run_state, Some(run)) => {
                let model: Value = serde_json::from_str(task.model_json.as_deref()?).ok()?;
                return Self::new(&model["runner"]["auth"], &model["providerID"]);
            }
            None => return None,
        };
        Self::new(auth, provider)
    }

    pub fn from_request(request: &Value) -> Option<Self> {
        Self::new(&request["auth"], &request["model"]["provider"])
    }

    fn new(auth: &Value, provider: &Value) -> Option<Self> {
        let method = auth["method"].as_str()?;
        let provider = provider.as_str()?;
        let account = auth["account"].as_str()?;
        (!method.is_empty() && !provider.is_empty() && !account.is_empty())
            .then(|| Self(format!("{method}:{provider}:{account}")))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Retains only an allowlisted class, a safe provider code, an HTTP status, and retry timing.
/// Reading an older retry drops every other field before display or rewrite.
#[derive(Debug, Clone, serde::Serialize)]
pub struct BrocaProviderError {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_secs: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resets_at_ms: Option<i64>,
}

impl BrocaProviderError {
    pub fn from_wire(error: &Value) -> Self {
        let class = error["class"].as_str().map(|class| {
            [
                "transient",
                "permanent",
                "context_overflow",
                "auth_required",
                "handover_failed",
                "quota_exhausted",
                "account_limit_exhausted",
            ]
            .into_iter()
            .find(|known| class.eq_ignore_ascii_case(known))
            .unwrap_or("unknown")
        });
        let provider_code = error["provider_code"]
            .as_str()
            .filter(|code| !code.is_empty())
            .or_else(|| error["providerCode"].as_str())
            .map(crate::llm_runner_consumer::provider_code_for_notice)
            .map(str::to_owned);
        Self {
            class,
            provider_code,
            status: error["status"]
                .as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .filter(|status| (100..=599).contains(status)),
            retry_after_secs: error["retry_after_secs"]
                .as_f64()
                .filter(|secs| secs.is_finite() && *secs >= 0.0),
            resets_at_ms: error["resets_at_ms"].as_i64().filter(|ms| *ms >= 0),
        }
    }

    pub fn detail(&self) -> String {
        let mut parts = Vec::new();
        if let Some(class) = self.class {
            parts.push(format!("class {class}"));
        }
        if let Some(code) = self.provider_code.as_deref() {
            parts.push(format!("provider code {code}"));
        }
        if let Some(status) = self.status {
            parts.push(format!("HTTP {status}"));
        }
        if parts.is_empty() {
            return "unknown".into();
        }
        parts.join("; ")
    }

    pub fn message(&self, task: &ManagerTaskRecord, run: &str) -> String {
        format!(
            "{} run {run}: provider error: {}",
            task.worker_placement().module,
            self.detail()
        )
    }
}

impl<'de> serde::Deserialize<'de> for BrocaProviderError {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        let value = <Value as serde::Deserialize>::deserialize(de)?;
        Ok(Self::from_wire(&value))
    }
}

pub fn broca_provider_retry(task: &ManagerTaskRecord) -> BrocaProviderRetry {
    task.progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|progress| {
            serde_json::from_value(progress[BROCA_PROVIDER_RETRY_KEY].clone()).ok()
        })
        .unwrap_or_default()
}

pub fn broca_provider_retry_wait(task: &ManagerTaskRecord) -> Option<BrocaProviderRetryTurn> {
    if task.task_state.as_deref() != Some("running") {
        return None;
    }
    let wait = broca_provider_retry(task).pending?;
    (parse_llm_runner_run_state(task).status_run_id() == Some(wait.run_id.as_str())).then_some(wait)
}

pub fn broca_admission_retry_wait(task: &ManagerTaskRecord) -> Option<BrocaAdmissionRetry> {
    broca_admission_retry_wait_with_state(task, || parse_llm_runner_run_state(task))
}

fn broca_admission_retry_wait_with_state<
    S: std::borrow::Borrow<crate::llm_runner_consumer::LlmRunnerRunState>,
>(
    task: &ManagerTaskRecord,
    state: impl FnOnce() -> S,
) -> Option<BrocaAdmissionRetry> {
    if task.task_state.as_deref() != Some("running") {
        return None;
    }
    let wait = broca_interrupt_resume_state(task.progress_json.as_deref()).admission_retry?;
    let state = state();
    let state = state.borrow();
    if state.abort_initiated {
        return None;
    }
    (state.status_run_id() == Some(wait.run_id.as_str())).then_some(wait)
}

pub fn broca_retry_pending(task: &ManagerTaskRecord) -> bool {
    broca_provider_retry_wait(task).is_some()
        || broca_admission_retry_wait(task).is_some()
        || worker_catalog::turn_blocks(task)
}

pub fn broca_retry_wait_with_state(
    task: &ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> Option<i64> {
    if task.task_state.as_deref() != Some("running") {
        return None;
    }
    broca_provider_retry(task)
        .pending
        .filter(|wait| state.status_run_id() == Some(wait.run_id.as_str()))
        .map(|wait| wait.retry_at)
        .or_else(|| broca_admission_retry_wait_with_state(task, || state).map(|wait| wait.retry_at))
        .or_else(|| worker_catalog::turn_due_at(task))
}

pub fn broca_provider_retry_at(task: &ManagerTaskRecord, effect_id: &str) -> Option<i64> {
    broca_provider_retry_wait(task)
        .map(|wait| wait.retry_at)
        .or_else(|| {
            let wait = broca_admission_retry_wait(task)?;
            let resume_id = format!(
                "broca-interrupt-resume-{}-{}",
                task.background_task_id, wait.run_id
            );
            // Only the bounded interruption handler creates these effects, after the
            // durable deadline. Other automatic prompts must not bypass the wait.
            (effect_id != resume_id && effect_id != format!("{resume_id}-retry"))
                .then_some(wait.retry_at)
        })
        .or_else(|| {
            // Only a stopped turn's own continuation goes out while that turn waits.
            (!worker_catalog::is_continuation_effect(effect_id))
                .then(|| worker_catalog::turn_due_at(task))
                .flatten()
        })
}
