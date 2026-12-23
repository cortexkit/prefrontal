//! Provider policy and vector identity for knowhow ranking.

use std::num::NonZeroUsize;

use cortexkit_claustrum_client::{CredentialResolver, ResolvedCredential};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::core_config::applied::AppliedSettings;
use crate::core_config::schema::knowhow_api_key_record_id;

use super::fill::warn_fill_unavailable;

pub const QUERY_INSTRUCTION: &str = "Instruct: Given a question about how to do a task in a software project, find the how-to guide that answers it\nQuery: ";
const CHUNKING_VERSION: u32 = 1;

pub enum ProviderSettings {
    Off,
    Synapse,
    OpenAiCompatible(Box<OpenAiSettings>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SemanticFallback {
    ProviderMissing,
    ProviderFailed,
    VectorsFilling,
}

impl ProviderSettings {
    /// Read the latest user choice even when the project's applied view still
    /// carries an older copy. The daemon owns the project opt-out policy.
    pub fn for_search(
        settings: Option<&AppliedSettings>,
        stamped_project_id: Option<&str>,
    ) -> Self {
        let user = settings.and_then(AppliedSettings::user_view);
        if let Some(project_id) = stamped_project_id {
            // Without an applied project view we cannot know whether the project opted out.
            let Some(project) = settings.and_then(|settings| settings.project_view(project_id))
            else {
                warn_fill_unavailable("settings", "project_settings_unavailable");
                return Self::Off;
            };
            if project.effective.pointer("/knowhow/semantic_ranking") == Some(&Value::Bool(false)) {
                return Self::Off;
            }
        }
        let knowhow = user.as_ref().and_then(|user| user.effective.get("knowhow"));
        match knowhow.and_then(|value| value.get("provider")) {
            None => Self::Synapse,
            Some(provider) => match provider.as_str() {
                Some("synapse") => Self::Synapse,
                Some("openai-compatible") => knowhow
                    .and_then(OpenAiSettings::from_config)
                    .map_or(Self::Off, |remote| Self::OpenAiCompatible(Box::new(remote))),
                _ => Self::Off,
            },
        }
    }
}

pub struct OpenAiSettings {
    pub endpoint: Url,
    pub model: String,
    pub max_input_tokens: NonZeroUsize,
    credential_id: String,
}

impl OpenAiSettings {
    fn from_config(value: &Value) -> Option<Self> {
        let credential_id = knowhow_api_key_record_id(value.get("api_key")?)?;
        Some(Self {
            endpoint: endpoint_url(value.get("endpoint")?)?,
            model: value.get("model")?.as_str()?.to_owned(),
            max_input_tokens: NonZeroUsize::new(
                usize::try_from(value.get("max_input_tokens")?.as_u64()?).ok()?,
            )?,
            credential_id: credential_id.to_owned(),
        })
    }

    /// Request secret material only when a remote call needs it. Vault errors
    /// can carry arbitrary detail, so an unavailable key has no error payload.
    pub async fn read_key(&self, vault: &dyn CredentialResolver) -> Option<ResolvedCredential> {
        vault.get_scoped(&self.credential_id).await.ok()
    }

    /// OpenAI-compatible responses supply the dimensions, not the settings.
    pub fn model_identity(&self, dimensions: NonZeroUsize) -> ModelIdentity {
        ModelIdentity::OpenAiCompatible {
            model: self.model.clone(),
            endpoint: self.endpoint.to_string(),
            input_type: OpenAiInputType::Text,
            query_instruction: QUERY_INSTRUCTION.into(),
            chunking_version: CHUNKING_VERSION,
            truncation: self.max_input_tokens,
            dimensions,
        }
    }
}

fn endpoint_url(value: &Value) -> Option<Url> {
    let url = Url::parse(value.as_str()?).ok()?;
    (matches!(url.scheme(), "https" | "http")
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none())
    .then_some(url)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OpenAiInputType {
    Text,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "provider", rename_all = "kebab-case")]
pub enum ModelIdentity {
    Synapse {
        lane_id: String,
        fingerprint: String,
        table_epoch: u64,
        chunking_version: u32,
    },
    #[serde(rename = "openai-compatible")]
    OpenAiCompatible {
        model: String,
        endpoint: String,
        input_type: OpenAiInputType,
        query_instruction: String,
        chunking_version: u32,
        truncation: NonZeroUsize,
        dimensions: NonZeroUsize,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub struct InlineBudget {
    pub max_items: NonZeroUsize,
    pub max_tokens: NonZeroUsize,
}

impl Default for InlineBudget {
    fn default() -> Self {
        // Older Synapse builds do not advertise inline_budget in models.list.
        Self {
            max_items: NonZeroUsize::new(64).unwrap(),
            max_tokens: NonZeroUsize::new(8_192).unwrap(),
        }
    }
}

/// One lane from Synapse's `models.list` reply, with its identity and limits.
pub struct SynapseLane {
    pub id: String,
    pub fingerprints: Vec<String>,
    pub serving_enabled: bool,
    pub default_for_task: Option<SynapseTask>,
    pub max_input_tokens: Option<NonZeroUsize>,
    pub inline_budget: InlineBudget,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SynapseTask {
    Embed,
    Rerank,
}

pub struct SelectedSynapseLane {
    pub id: String,
    pub fingerprint: String,
    pub max_input_tokens: NonZeroUsize,
    pub inline_budget: InlineBudget,
}

pub struct SynapseSettings {
    pub embedding: SelectedSynapseLane,
    pub rerank: Option<SelectedSynapseLane>,
    pub table_epoch: u64,
}

impl SynapseSettings {
    pub fn select(table_epoch: u64, lanes: &[SynapseLane]) -> Option<Self> {
        // Let Synapse choose. The legacy fallback stays on GPU lanes so long skill
        // inputs do not evict live code search's compiled shapes on the Neural Engine.
        let embedding = select_lane(
            lanes,
            SynapseTask::Embed,
            &[
                "qwen3-embedding-0.6b-metal",
                "qwen3-embedding-0.6b-cuda",
                "qwen3-embedding-0.6b-vulkan",
            ],
        )?;
        let rerank = select_lane(
            lanes,
            SynapseTask::Rerank,
            &[
                "gte-reranker-modernbert-base-metal",
                "gte-reranker-modernbert-base-cuda",
                "gte-reranker-modernbert-base-vulkan",
            ],
        );
        Some(Self {
            embedding,
            rerank,
            table_epoch,
        })
    }

    pub fn model_identity(&self) -> ModelIdentity {
        ModelIdentity::Synapse {
            lane_id: self.embedding.id.clone(),
            fingerprint: self.embedding.fingerprint.clone(),
            table_epoch: self.table_epoch,
            chunking_version: CHUNKING_VERSION,
        }
    }
}

fn select_lane(
    lanes: &[SynapseLane],
    task: SynapseTask,
    legacy_ids: &[&str],
) -> Option<SelectedSynapseLane> {
    if let Some(lane) = lanes
        .iter()
        .find(|lane| lane.default_for_task == Some(task))
    {
        return lane.select();
    }
    legacy_ids.iter().find_map(|id| {
        lanes
            .iter()
            .find_map(|lane| if lane.id == *id { lane.select() } else { None })
    })
}

impl SynapseLane {
    fn select(&self) -> Option<SelectedSynapseLane> {
        // A catalog lane has one fingerprint. Never guess an identity when
        // Synapse cannot give us an unambiguous one.
        let [fingerprint] = self.fingerprints.as_slice() else {
            return None;
        };
        if !self.serving_enabled || fingerprint.is_empty() {
            return None;
        }
        Some(SelectedSynapseLane {
            id: self.id.clone(),
            fingerprint: fingerprint.clone(),
            max_input_tokens: self.max_input_tokens?,
            inline_budget: self.inline_budget,
        })
    }
}

#[cfg(test)]
mod tests;
