use super::SynapseError;
use crate::knowhow::pieces::shorter_prefix;
use crate::knowhow::provider::{InlineBudget, SynapseLane, SynapseSettings, SynapseTask};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{value::RawValue, Map, Value};
use std::num::NonZeroUsize;

#[derive(Debug, Deserialize)]
pub struct ModelsList {
    pub table_epoch: u64,
    pub models: Vec<ModelRow>,
}

impl ModelsList {
    pub fn select(&self) -> Option<SynapseSettings> {
        let lanes: Vec<_> = self.models.iter().map(ModelRow::selection_row).collect();
        SynapseSettings::select(self.table_epoch, &lanes)
    }
}

#[derive(Debug, Deserialize)]
pub struct ModelRow {
    pub model_id: String,
    pub fingerprints: Vec<String>,
    pub serving_admission: Option<String>,
    default_for_task: Option<Value>,
    pub self_check: Option<SelfCheck>,
    pub state: String,
    pub max_tokens: Option<usize>,
    pub inline_budget: Option<InlineBudget>,
    pub dims: Option<usize>,
}

impl ModelRow {
    fn selection_row(&self) -> SynapseLane {
        SynapseLane {
            id: self.model_id.clone(),
            fingerprints: self.fingerprints.clone(),
            serving_enabled: self.serving_admission.as_deref() == Some("enabled"),
            default_for_task: match self.default_for_task.as_ref().and_then(Value::as_str) {
                Some("embed") => Some(SynapseTask::Embed),
                Some("rerank") => Some(SynapseTask::Rerank),
                _ => None,
            },
            max_input_tokens: self.max_tokens.and_then(NonZeroUsize::new),
            inline_budget: self.inline_budget.unwrap_or_default(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct SelfCheck {
    pub state: String,
    pub reason: Option<String>,
    pub checked_at_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct EmbedResult {
    pub fingerprint: String,
    pub table_epoch: u64,
    pub dims: NonZeroUsize,
    pub real_token_counts: Vec<usize>,
    pub truncation_disclosures: Vec<TruncationDisclosure>,
    pub vectors: Vec<EmbedVector>,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum EmbedBatchReply {
    Inline(EmbedResult),
    Job { job_id: String },
}

#[derive(Debug, Deserialize)]
pub struct EmbedVector {
    pub id: String,
    pub vector: Vec<f32>,
    pub content_sha256: String,
    pub submitted_sha256: String,
}

#[derive(Debug, Deserialize)]
pub struct TruncationDisclosure {
    pub submitted_tokens: usize,
    pub effective_tokens: usize,
    pub truncated: bool,
}

#[cfg(test)]
#[derive(Debug, Deserialize)]
pub struct RerankResult {
    pub fingerprint: String,
    pub table_epoch: u64,
    pub scores: Vec<f32>,
    /// Query first, followed by one count per candidate in request order.
    pub real_token_counts: Vec<usize>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalClass {
    Transient,
    Permanent,
}

#[derive(Debug, Deserialize)]
pub struct SynapseRefusal {
    pub code: String,
    pub class: RefusalClass,
    pub message: String,
    pub details: Option<Map<String, Value>>,
    pub retry_after_ms: Option<u64>,
    pub safe_to_retry_same_request: bool,
}

impl SynapseRefusal {
    pub fn sequence_too_long(&self) -> Option<SequenceTooLong<'_>> {
        if self.code != "sequence_too_long" {
            return None;
        }
        let details = self.details.as_ref()?;
        Some(SequenceTooLong {
            item_id: details.get("item_id").and_then(Value::as_str),
            max_tokens: details.get("max_tokens")?.as_u64()?,
            tokens: details.get("tokens")?.as_u64()?,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct SequenceTooLong<'a> {
    pub item_id: Option<&'a str>,
    pub max_tokens: u64,
    pub tokens: u64,
}

impl SequenceTooLong<'_> {
    /// Re-cut the submitted text using the tokenizer's measured overage and
    /// a ten percent margin. Leave retry and cache keys to the fill caller.
    pub fn shorter_text<'a>(&self, submitted: &'a str) -> Option<&'a str> {
        if self.max_tokens == 0 || self.tokens <= self.max_tokens {
            return None;
        }
        let tokens = u128::from(self.tokens);
        let scaled = submitted.len() as u128 * u128::from(self.max_tokens);
        // Apply 9/10 without rounding the token ratio early or overflowing.
        let bytes = (scaled / tokens * 9 + scaled % tokens * 9 / tokens) / 10;
        shorter_prefix(submitted, bytes as usize)
    }
}

pub(super) fn decode_result<T: DeserializeOwned>(reply: &[u8]) -> Result<T, SynapseError> {
    #[derive(Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        pub result: &'a RawValue,
    }
    #[derive(Deserialize)]
    struct RefusalProbe {
        error: Option<SynapseRefusal>,
    }

    let envelope: Envelope<'_> =
        serde_json::from_slice(reply).map_err(|_| SynapseError::InvalidReply)?;
    let result = envelope.result.get();
    // A refusal has no inference fields; read it before decoding the success body.
    let probe: RefusalProbe =
        serde_json::from_str(result).map_err(|_| SynapseError::InvalidReply)?;
    if let Some(error) = probe.error {
        return Err(SynapseError::Refused(Box::new(error)));
    }
    serde_json::from_str(result).map_err(|_| SynapseError::InvalidReply)
}
