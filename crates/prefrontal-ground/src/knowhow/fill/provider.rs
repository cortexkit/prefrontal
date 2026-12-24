use std::{collections::HashMap, num::NonZeroUsize, sync::Arc};

use cortexkit_claustrum_client::CredentialResolver;

use crate::knowhow::{
    openai::{OpenAiClient, OpenAiError},
    provider::{ModelIdentity, OpenAiSettings, SynapseSettings},
    synapse::{EmbedItem, SynapseClient, SynapseError, SynapseRefusal},
};

/// An embedding provider already selected for the search. The same selection
/// must be used for its query embedding and for reading and filling the cache.
#[derive(Clone)]
pub enum FillProvider {
    Synapse {
        client: SynapseClient,
        settings: Arc<SynapseSettings>,
    },
    OpenAiCompatible {
        client: OpenAiClient,
        settings: Arc<OpenAiSettings>,
        vault: Arc<dyn CredentialResolver>,
        dimensions: NonZeroUsize,
    },
}

pub(in crate::knowhow) enum BatchError {
    Provider(String),
    DimensionsChanged,
    UnnamedInput,
    TooLong {
        index: usize,
        shorter: Option<usize>,
    },
}

impl FillProvider {
    pub fn identity(&self) -> ModelIdentity {
        match self {
            Self::Synapse { settings, .. } => settings.model_identity(),
            Self::OpenAiCompatible {
                settings,
                dimensions,
                ..
            } => settings.model_identity(*dimensions),
        }
    }

    pub(super) fn input_limit(&self) -> NonZeroUsize {
        match self {
            Self::Synapse { settings, .. } => settings.embedding.max_input_tokens,
            Self::OpenAiCompatible { settings, .. } => settings.max_input_tokens,
        }
    }

    pub(in crate::knowhow) fn embed_batch_size(&self) -> usize {
        match self {
            Self::Synapse { settings, .. } => settings.embedding.inline_budget.max_items.get(),
            Self::OpenAiCompatible { .. } => 64,
        }
    }

    pub(in crate::knowhow) async fn embed(
        &self,
        inputs: &[&str],
    ) -> Result<Vec<Vec<f32>>, BatchError> {
        match self {
            Self::Synapse { client, settings } => {
                let ids: Vec<_> = (0..inputs.len()).map(|index| index.to_string()).collect();
                let items: Vec<_> = ids
                    .iter()
                    .zip(inputs)
                    .map(|(id, text)| EmbedItem { id, text })
                    .collect();
                match client.embed_batch(settings, &items).await {
                    Ok(reply) => {
                        // The client validates ids and exact submitted hashes, but
                        // vector rows need not come back in request order.
                        let mut by_id: HashMap<_, _> = reply
                            .vectors
                            .into_iter()
                            .map(|row| (row.id, row.vector))
                            .collect();
                        ids.iter()
                            .map(|id| {
                                by_id.remove(id).ok_or_else(|| {
                                    BatchError::Provider("missing_embedding_id".into())
                                })
                            })
                            .collect()
                    }
                    Err(SynapseError::Refused(error)) => {
                        Err(synapse_input_error(&error, &ids, inputs)
                            .unwrap_or_else(|| BatchError::Provider(error.code)))
                    }
                    Err(error) => Err(BatchError::Provider(error.cause())),
                }
            }
            Self::OpenAiCompatible {
                client,
                settings,
                vault,
                dimensions,
            } => match client.embed_batch(settings, vault.as_ref(), inputs).await {
                Ok(reply) if reply.dimensions == *dimensions => Ok(reply.vectors),
                Err(OpenAiError::InputTooLong(refusal)) => {
                    Err(input_error(inputs, refusal.index, |text| {
                        refusal.shorter_text(text).map(str::len)
                    }))
                }
                Ok(_) => Err(BatchError::DimensionsChanged),
                Err(OpenAiError::Unavailable | OpenAiError::Refused) => {
                    Err(BatchError::Provider("unavailable".into()))
                }
                Err(OpenAiError::InvalidReply) => Err(BatchError::Provider("invalid_reply".into())),
            },
        }
    }
}

fn synapse_input_error(
    error: &SynapseRefusal,
    ids: &[String],
    inputs: &[&str],
) -> Option<BatchError> {
    let refusal = error.sequence_too_long()?;
    if refusal.max_tokens == 0 || refusal.tokens <= refusal.max_tokens {
        return None;
    }
    let index = match refusal.item_id {
        Some(id) => Some(ids.iter().position(|candidate| candidate == id)?),
        None => None,
    };
    Some(input_error(inputs, index, |text| {
        refusal.shorter_text(text).map(str::len)
    }))
}

fn input_error(
    inputs: &[&str],
    index: Option<usize>,
    cut: impl FnOnce(&str) -> Option<usize>,
) -> BatchError {
    match index.or_else(|| (inputs.len() == 1).then_some(0)) {
        Some(index) => BatchError::TooLong {
            index,
            shorter: cut(inputs[index]),
        },
        None => BatchError::UnnamedInput,
    }
}
