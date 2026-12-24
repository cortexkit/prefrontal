//! Core-owned compatibility records for retained routing and runner messages.
//!
//! New routing operations use the public contract types. These records retain
//! the serialized spellings used by stored runs and the transitional operations.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerAuthPin {
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
}

impl RunnerAuthPin {
    pub fn from_credential_id(credential_id: &str) -> Option<(String, Self)> {
        let mut parts = credential_id.splitn(3, ':');
        let method = parts.next().filter(|part| !part.is_empty())?;
        let provider = parts.next().filter(|part| !part.is_empty())?;
        let account = match parts.next() {
            Some("") => return None,
            other => other.map(str::to_string),
        };
        Some((
            provider.to_string(),
            Self {
                method: method.to_string(),
                account,
            },
        ))
    }
}

/// Launch identity retained by core, including the old core-owned pool lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerModel {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness: Option<String>,
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<RunnerAuthPin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_session: Option<String>,
}

impl RunnerModel {
    pub fn placement(&self) -> prefrontal_core::manager::substrate::WorkerPlacement {
        prefrontal_core::manager::substrate::WorkerPlacement::new(
            self.module.as_deref().unwrap_or("broca"),
            self.harness.as_deref(),
        )
    }

    pub fn broca(provider: &str, model: &str, variant: Option<&str>) -> Self {
        Self {
            module: None,
            harness: None,
            provider: provider.into(),
            model: model.into(),
            variant: variant.map(str::to_string),
            auth: None,
            pool: None,
            pool_session: None,
        }
    }

    pub fn pinned(credential_id: &str, model: &str, variant: Option<&str>) -> Option<Self> {
        let (provider, pin) = RunnerAuthPin::from_credential_id(credential_id)?;
        Some(Self {
            auth: Some(pin),
            ..Self::broca(&provider, model, variant)
        })
    }

    pub fn pinned_credential_id(&self) -> Option<String> {
        let pin = self.auth.as_ref()?;
        Some(match pin.account.as_deref() {
            Some(account) => format!("{}:{}:{account}", pin.method, self.provider),
            None => format!("{}:{}", pin.method, self.provider),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteOutcome {
    Completed,
    ContractError,
    Error,
    SessionError,
    Cancelled,
    Interrupted,
    LaunchFailed,
    QuotaExhausted { retry_after_secs: u64 },
}

impl RouteOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::ContractError => "contract_error",
            Self::Error => "error",
            Self::SessionError => "session_error",
            Self::Cancelled => "cancelled",
            Self::Interrupted => "interrupted",
            Self::LaunchFailed => "launch_failed",
            Self::QuotaExhausted { .. } => "quota_exhausted",
        }
    }

    pub fn retry_after_secs(&self) -> Option<u64> {
        match self {
            Self::QuotaExhausted { retry_after_secs } => Some(*retry_after_secs),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderOutcome {
    pub account_ref: String,
    pub credential_id: Option<String>,
    pub resets_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_refusal: Option<CredentialRefusal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_code: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialRefusal {
    pub provider_id: String,
    pub credential_id: String,
    pub code: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConcurrencySlotState {
    pub key: String,
    pub running: u32,
    pub limit: u32,
    #[serde(default)]
    pub queued: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum PanelPhase {
    #[default]
    #[serde(rename = "topK")]
    TopK,
    #[serde(rename = "extra")]
    Extra,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GrandFamily {
    Claude,
    Gpt,
    Gemini,
    Grok,
    Qwen,
    Kimi,
    Glm,
    Deepseek,
    Minimax,
    Mistral,
    Llama,
    Other,
}

impl GrandFamily {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Gpt => "gpt",
            Self::Gemini => "gemini",
            Self::Grok => "grok",
            Self::Qwen => "qwen",
            Self::Kimi => "kimi",
            Self::Glm => "glm",
            Self::Deepseek => "deepseek",
            Self::Minimax => "minimax",
            Self::Mistral => "mistral",
            Self::Llama => "llama",
            Self::Other => "other",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        serde_json::from_value(serde_json::Value::String(value.into())).ok()
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FamilySource {
    Override,
    Rule,
    Curated,
    #[default]
    Absent,
}

impl FamilySource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Override => "override",
            Self::Rule => "rule",
            Self::Curated => "curated",
            Self::Absent => "absent",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        serde_json::from_value(serde_json::Value::String(value.into())).ok()
    }
}

/// Timing sample compatibility payload; token accounting uses report::Usage.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUsageFacts {
    #[serde(
        default,
        rename = "speed_sample",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub speed_sample: bool,
    #[serde(
        default,
        rename = "service_tier",
        skip_serializing_if = "Option::is_none"
    )]
    pub service_tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed: Option<String>,
    #[serde(rename = "messageID")]
    pub message_id: String,
    #[serde(rename = "providerID")]
    pub provider_id: String,
    #[serde(rename = "modelID")]
    pub model_id: String,
    #[serde(default)]
    pub variant: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub input_tokens: Option<f64>,
    #[serde(default)]
    pub output_tokens: f64,
    #[serde(default)]
    pub reasoning_tokens: Option<f64>,
    #[serde(default)]
    pub cached_read_tokens: Option<f64>,
    #[serde(default)]
    pub cache_write_tokens: Option<f64>,
    #[serde(default)]
    pub workload_class: Option<String>,
    #[serde(default)]
    pub account_key: Option<String>,
    pub created_ms: f64,
    pub completed_ms: f64,
    #[serde(default)]
    pub tool_elapsed_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub untimed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrocaUsageFacts {
    pub input_tokens: u64,
    pub cached_input_tokens: u64,
    pub cache_write_tokens: u64,
    pub output_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<u64>,
    #[serde(default)]
    pub retries_used: u64,
}

impl NativeUsageFacts {
    /// Broca's output includes reasoning; the legacy timing wire separates it.
    /// Unknown reasoning stays unknown rather than becoming a measured zero.
    pub fn apply_broca_usage(&mut self, usage: Option<&BrocaUsageFacts>) {
        if let Some(u) = usage {
            self.cached_read_tokens = Some(u.cached_input_tokens as f64);
            self.cache_write_tokens = Some(u.cache_write_tokens as f64);
            self.reasoning_tokens = u.reasoning_tokens.map(|tokens| tokens as f64);
            self.input_tokens = Some(u.input_tokens as f64);
            self.output_tokens =
                u.output_tokens
                    .saturating_sub(u.reasoning_tokens.unwrap_or(0)) as f64;
        } else {
            self.cached_read_tokens = None;
            self.cache_write_tokens = None;
            self.reasoning_tokens = None;
            self.input_tokens = None;
            self.output_tokens = 0.0;
        }
    }
}
