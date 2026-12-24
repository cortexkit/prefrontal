//! Read-only Synapse management calls for knowhow ranking.

mod wire;

use super::provider::{InlineBudget, SelectedSynapseLane, SynapseSettings, QUERY_INSTRUCTION};
use crate::catalog_follower::CatalogConsumer;
use crate::digest_hex::sha256_hex;
use crate::entorhinal_session_service::call_error_variant;
use futures_util::future::BoxFuture;
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};
use wire::EmbedBatchReply;
#[cfg(test)]
use wire::RerankResult;

pub use wire::{
    EmbedResult, EmbedVector, ModelRow, ModelsList, RefusalClass, SelfCheck, SequenceTooLong,
    SynapseRefusal, TruncationDisclosure,
};

#[derive(Debug)]
pub enum SynapseError {
    Channel(CallError),
    Refused(Box<SynapseRefusal>),
    InvalidReply,
    #[cfg(test)]
    InvalidRerankReply(&'static str),
    IdentityChanged,
    UnexpectedJobReply {
        job_id: String,
    },
}

impl SynapseError {
    pub(super) fn cause(&self) -> String {
        match self {
            Self::Refused(error) => budget_refusal_cause(error)
                .unwrap_or_else(|| refusal_cause(&error.code, &error.message)),
            Self::Channel(error) => {
                if let Some(refusal) = channel_refusal(error) {
                    refusal_cause(&refusal.code, &refusal.message)
                } else if let Some(cause) = error.not_sent_cause() {
                    format!("not_sent ({cause:?})")
                } else if let Some(cause) = error.outcome_cause() {
                    format!("outcome_unknown ({cause:?})")
                } else {
                    call_error_variant(error).into()
                }
            }
            Self::InvalidReply => "invalid_reply".into(),
            #[cfg(test)]
            Self::InvalidRerankReply(cause) => (*cause).into(),
            Self::IdentityChanged => "identity_changed".into(),
            Self::UnexpectedJobReply { .. } => "unexpected_job_reply".into(),
        }
    }
}

fn refusal_cause(code: &str, message: &str) -> String {
    // Older Synapse builds put the rerank budget refusal under queue_full.
    if code == "queue_full"
        && message
            .strip_prefix("rerank.score token budget ")
            .is_some_and(|rest| rest.contains(" exceeds inline budget "))
    {
        "rerank_token_budget_exceeded".to_owned()
    } else {
        code.to_owned()
    }
}

fn budget_refusal_cause(error: &SynapseRefusal) -> Option<String> {
    if error.code != "request_too_large" {
        return None;
    }
    let details = error.details.as_ref()?;
    let limits: Vec<_> = ["candidates", "max_candidates", "max_tokens", "tokens"]
        .into_iter()
        .filter_map(|field| Some(format!("{field}={}", details.get(field)?.as_u64()?)))
        .collect();
    (!limits.is_empty()).then(|| format!("{} ({})", error.code, limits.join(", ")))
}

fn channel_refusal(error: &CallError) -> Option<&ErrorBody> {
    match error {
        CallError::Module(body) => Some(body),
        CallError::RouteDead(body) => Some(body),
        _ => crate::route_open::refusal_body(error),
    }
}

const MODULE_ID: &str = "synapse";

pub trait SynapseTransport: Send + Sync {
    fn request(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, CallError>>;

    /// True only when the daemon's catalog confirms Synapse is not registered.
    fn module_missing(&self) -> BoxFuture<'_, bool> {
        Box::pin(async { false })
    }
}

struct SubcTransport(Arc<CatalogConsumer>);

impl SynapseTransport for SubcTransport {
    fn request(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
        Box::pin(async move {
            crate::route_open::call(
                &self.0,
                RouteTarget::ManagementSurface {
                    module_id: MODULE_ID.into(),
                },
                BindIdentity::new(prefrontal_core::MODULE_ID, "knowhow-synapse"),
                body,
                CallOptions::default(),
            )
            .await
        })
    }

    fn module_missing(&self) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            self.0
                .catalog_for(MODULE_ID, "")
                .await
                .is_ok_and(|catalog| {
                    !catalog
                        .modules
                        .iter()
                        .any(|entry| entry.module_id == MODULE_ID)
                })
        })
    }
}

#[derive(Clone)]
pub struct SynapseClient {
    transport: Arc<dyn SynapseTransport>,
}

impl SynapseClient {
    pub fn new(transport: Arc<dyn SynapseTransport>) -> Self {
        Self { transport }
    }

    /// Use the daemon's unscoped management route. Synapse allows only
    /// diagnostics and event reads on routes restricted to a flow.
    pub fn from_subc(consumer: Arc<CatalogConsumer>) -> Self {
        Self::new(Arc::new(SubcTransport(consumer)))
    }

    pub async fn models_list(&self) -> Result<ModelsList, SynapseError> {
        self.call("models.list", json!({})).await
    }

    pub(super) async fn module_missing(&self) -> bool {
        self.transport.module_missing().await
    }

    pub async fn embed_query(
        &self,
        settings: &SynapseSettings,
        query: &str,
    ) -> Result<EmbedResult, SynapseError> {
        let text = format!("{QUERY_INSTRUCTION}{query}");
        let reply: EmbedResult = self
            .call(
                "embed.query",
                json!({"model": settings.embedding.id, "text": text}),
            )
            .await?;
        validate_embeddings(&reply, settings, [("query", text.as_str())])?;
        Ok(reply)
    }

    pub async fn embed_batch(
        &self,
        settings: &SynapseSettings,
        items: &[EmbedItem<'_>],
    ) -> Result<EmbedResult, SynapseError> {
        self.embed_batch_chunks(settings, items)
            .await
            .inspect_err(warn_embed_batch_failure)
    }

    async fn embed_batch_chunks(
        &self,
        settings: &SynapseSettings,
        mut items: &[EmbedItem<'_>],
    ) -> Result<EmbedResult, SynapseError> {
        let budget = settings.embedding.inline_budget;
        let mut result = self
            .embed_inline_batch(settings, take_inline_chunk(&mut items, budget))
            .await?;
        while !items.is_empty() {
            let reply = self
                .embed_inline_batch(settings, take_inline_chunk(&mut items, budget))
                .await?;
            if reply.dims != result.dims {
                return Err(SynapseError::InvalidReply);
            }
            result.vectors.extend(reply.vectors);
            result.real_token_counts.extend(reply.real_token_counts);
            result
                .truncation_disclosures
                .extend(reply.truncation_disclosures);
        }
        Ok(result)
    }

    async fn embed_inline_batch(
        &self,
        settings: &SynapseSettings,
        items: &[EmbedItem<'_>],
    ) -> Result<EmbedResult, SynapseError> {
        let reply = self
            .call(
                "embed.batch",
                json!({"model": settings.embedding.id, "items": items}),
            )
            .await?;
        let reply = match reply {
            EmbedBatchReply::Inline(result) => result,
            EmbedBatchReply::Job { job_id } => {
                return Err(SynapseError::UnexpectedJobReply { job_id })
            }
        };
        validate_embeddings(
            &reply,
            settings,
            items.iter().map(|item| (item.id, item.text)),
        )?;
        Ok(reply)
    }

    #[cfg(test)]
    pub(super) async fn rerank_score(
        &self,
        settings: &SynapseSettings,
        query: &str,
        candidates: &[&str],
    ) -> Result<Option<RerankResult>, SynapseError> {
        let Some(lane) = &settings.rerank else {
            return Ok(None);
        };
        let reply: RerankResult = self
            .call(
                "rerank.score",
                json!({"model": lane.id, "query": query, "candidates": candidates}),
            )
            .await?;
        validate_identity(
            lane,
            settings.table_epoch,
            &reply.fingerprint,
            reply.table_epoch,
        )?;
        if reply.scores.len() != candidates.len() {
            return Err(SynapseError::InvalidRerankReply(
                "rerank_score_count_mismatch",
            ));
        }
        // The first token count belongs to the query, not the first score.
        if reply.real_token_counts.len().checked_sub(1) != Some(reply.scores.len()) {
            return Err(SynapseError::InvalidRerankReply(
                "rerank_token_count_mismatch",
            ));
        }
        if !reply.scores.iter().all(|score| score.is_finite()) {
            return Err(SynapseError::InvalidRerankReply("rerank_non_finite_score"));
        }
        Ok(Some(reply))
    }

    async fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, SynapseError> {
        let body = json!({"method": method, "params": params})
            .to_string()
            .into_bytes();
        let reply = self
            .transport
            .request(body)
            .await
            .map_err(SynapseError::Channel)?;
        wire::decode_result(&reply)
    }
}

#[derive(Clone, Copy, serde::Serialize)]
pub struct EmbedItem<'a> {
    pub id: &'a str,
    pub text: &'a str,
}

fn take_inline_chunk<'a, 'text>(
    items: &mut &'a [EmbedItem<'text>],
    budget: InlineBudget,
) -> &'a [EmbedItem<'text>] {
    let max_tokens = budget.max_tokens.get();
    let mut tokens = 0;
    let mut end = 0;
    for item in items.iter().take(budget.max_items.get()) {
        // Budget a token per UTF-8 byte plus two special tokens rather than
        // rely on the average bytes per token used for the initial text cut.
        let estimate = item.text.len().saturating_add(2);
        if end > 0 && estimate > max_tokens - tokens {
            break;
        }
        end += 1;
        if estimate > max_tokens {
            // Send an oversized item by itself so sequence_too_long recovery can run.
            break;
        }
        tokens += estimate;
    }
    let (chunk, rest) = items.split_at(end);
    *items = rest;
    chunk
}

fn warn_embed_batch_failure(error: &SynapseError) {
    let cause = error.cause();
    let message = match error {
        SynapseError::Refused(error) => error.message.as_str(),
        SynapseError::Channel(error) => match channel_refusal(error) {
            Some(refusal) => refusal.message.as_str(),
            None => {
                tracing::warn!(code = cause.as_str(), ?error, "Synapse embed.batch failed");
                return;
            }
        },
        SynapseError::InvalidReply => "Invalid inline embedding reply",
        #[cfg(test)]
        SynapseError::InvalidRerankReply(reason) => reason,
        SynapseError::IdentityChanged => "Synapse model identity changed",
        SynapseError::UnexpectedJobReply { .. } => "Expected an inline embedding reply, not a job",
    };
    tracing::warn!(
        code = cause.as_str(),
        synapse_message = message,
        "Synapse embed.batch failed"
    );
}

fn validate_identity(
    lane: &SelectedSynapseLane,
    selected_epoch: u64,
    fingerprint: &str,
    table_epoch: u64,
) -> Result<(), SynapseError> {
    if fingerprint == lane.fingerprint && table_epoch == selected_epoch {
        Ok(())
    } else {
        Err(SynapseError::IdentityChanged)
    }
}

fn validate_embeddings<'a>(
    result: &EmbedResult,
    settings: &SynapseSettings,
    items: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<(), SynapseError> {
    validate_identity(
        &settings.embedding,
        settings.table_epoch,
        &result.fingerprint,
        result.table_epoch,
    )?;
    let mut texts: HashMap<_, _> = items.into_iter().collect();
    if result.vectors.len() != texts.len()
        || result.real_token_counts.len() != texts.len()
        || result.truncation_disclosures.len() != texts.len()
    {
        return Err(SynapseError::InvalidReply);
    }
    for (row, disclosure) in result.vectors.iter().zip(&result.truncation_disclosures) {
        let text = texts
            .remove(row.id.as_str())
            .ok_or(SynapseError::InvalidReply)?;
        // A truncated reply cannot be cached under the submitted text's hash.
        if row.vector.len() != result.dims.get()
            || !row.vector.iter().all(|coordinate| coordinate.is_finite())
            || disclosure.truncated
            || row.content_sha256 != row.submitted_sha256
            || row.submitted_sha256 != sha256_hex(text.as_bytes())
        {
            return Err(SynapseError::InvalidReply);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
