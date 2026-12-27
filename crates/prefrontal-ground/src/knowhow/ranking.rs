//! Search ranking over the selected provider and that provider's current vectors.

use std::{future::Future, path::Path, sync::Arc, time::Duration};

use cortexkit_claustrum_client::CredentialResolver;
use prefrontal_core_store::AlfonsoCoreStore;

use super::{
    cache::CurrentVector,
    fill::{warn_fill_unavailable, FillCoordinator, FillProvider},
    load_catalog_with_tools,
    online_catalog::{self, is_online_id, Availability},
    openai::OpenAiClient,
    provider::{ProviderSettings, SemanticFallback},
    synapse::SynapseClient,
    ResolvedSearch, SearchPlan, Skill, MAX_RESULTS,
};

mod fusion;

use fusion::{fuse, fuse_entries, QueryShape};

const PROVIDER_WAIT: Duration = Duration::from_millis(1500);

const PROVIDER_MISSING_NOTICE: &str =
    "Matched by words only: no search-by-meaning model is set up on this computer.";
const PROVIDER_FAILED_NOTICE: &str =
    "Matched by words only: the search-by-meaning model didn't answer.";
const VECTORS_FILLING_NOTICE: &str = "Matched by words only: the skill index is still being built.";

enum RankingOutcome {
    RankedByMeaning,
    Disabled,
    NotNeeded,
    WordsOnly(SemanticFallback),
    EmbeddingDimensionsChanged,
}

struct SearchReply {
    hits: String,
    ranking: RankingOutcome,
    catalog: String,
}

impl SearchReply {
    fn lexical(plan: &SearchPlan, ranking: RankingOutcome) -> Self {
        Self {
            hits: plan.lexical_text(),
            catalog: catalog_text(plan, plan.lexical_order(), false, false),
            ranking,
        }
    }

    fn render(self) -> String {
        use RankingOutcome::*;
        let line = match self.ranking {
            RankedByMeaning | Disabled | NotNeeded => "",
            WordsOnly(SemanticFallback::ProviderMissing) => PROVIDER_MISSING_NOTICE,
            WordsOnly(SemanticFallback::ProviderFailed) | EmbeddingDimensionsChanged => {
                PROVIDER_FAILED_NOTICE
            }
            WordsOnly(SemanticFallback::VectorsFilling) => VECTORS_FILLING_NOTICE,
        };
        let mut text = self.hits;
        for line in [line, &self.catalog]
            .into_iter()
            .filter(|line| !line.is_empty())
        {
            if !text.is_empty() {
                text.push('\n');
            }
            text.push_str(line);
        }
        text
    }
}

fn catalog_text<'a>(
    plan: &SearchPlan,
    joint_order: impl Iterator<Item = &'a String>,
    joint_used_vectors: bool,
    installed_meaning_match: bool,
) -> String {
    match &plan.online {
        Some(Availability::Ready(packages)) if !packages.is_empty() && !plan.exact_id => {
            let mut installed = 0;
            let ids = joint_order
                .take_while(|id| {
                    installed += usize::from(!is_online_id(id));
                    installed < 3
                })
                .filter(|id| {
                    is_online_id(id) && (joint_used_vectors || plan.online_word_hits.contains(*id))
                });
            online_catalog::render(packages, ids)
        }
        Some(Availability::Unavailable)
            if !installed_meaning_match
                && !plan.installed_word_match
                && plan.pinned_ids.is_empty() =>
        {
            online_catalog::UNAVAILABLE.into()
        }
        _ => String::new(),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum SearchResolution {
    Respond(String),
    CallerCancelled,
}

pub type OpenAiAccess = (OpenAiClient, Arc<dyn CredentialResolver>);

pub struct SearchResolver<'a> {
    store: Arc<AlfonsoCoreStore>,
    fills: &'a FillCoordinator,
    tool_skills: &'a [Skill],
    resolved: Option<&'a ResolvedSearch>,
}

impl<'a> SearchResolver<'a> {
    pub fn new(store: Arc<AlfonsoCoreStore>, fills: &'a FillCoordinator) -> Self {
        Self {
            store,
            fills,
            tool_skills: &[],
            resolved: None,
        }
    }

    pub fn with_resolved_skills(mut self, resolved: &'a ResolvedSearch) -> Self {
        self.resolved = Some(resolved);
        self
    }

    fn plan(&self, entries: Vec<Skill>, query: &str) -> SearchPlan {
        match self.resolved {
            Some(resolved) => resolved.plan(entries, query),
            None => SearchPlan::from_entries(entries, query),
        }
    }

    pub fn with_tool_skills(mut self, tool_skills: &'a [Skill]) -> Self {
        self.tool_skills = tool_skills;
        self
    }

    /// Use as the deferred selector so disabled searches never acquire provider clients.
    pub async fn select_provider(
        &self,
        project_root: Option<&Path>,
        settings: ProviderSettings,
        synapse: impl Future<Output = Option<SynapseClient>>,
        openai: impl FnOnce() -> Option<OpenAiAccess>,
    ) -> Result<FillProvider, SemanticFallback> {
        match settings {
            ProviderSettings::Off => Err(SemanticFallback::ProviderMissing),
            ProviderSettings::Synapse => {
                let Some(client) = synapse.await else {
                    warn_fill_unavailable("synapse_connect", "provider_unavailable");
                    return Err(SemanticFallback::ProviderFailed);
                };
                let models = match client.models_list().await {
                    Ok(models) => models,
                    Err(error) => {
                        warn_fill_unavailable("synapse_models_list", &error.cause());
                        return Err(if self.fills.synapse_missing(&client).await {
                            SemanticFallback::ProviderMissing
                        } else {
                            SemanticFallback::ProviderFailed
                        });
                    }
                };
                let Some(settings) = models.select() else {
                    warn_fill_unavailable(
                        "synapse_model_selection",
                        "no_eligible_gpu_embedding_model",
                    );
                    return Err(SemanticFallback::ProviderMissing);
                };
                Ok(FillProvider::Synapse {
                    client,
                    settings: Arc::new(settings),
                })
            }
            ProviderSettings::OpenAiCompatible(settings) => {
                let Some((client, vault)) = openai() else {
                    warn_fill_unavailable("openai_client", "provider_unavailable");
                    return Err(SemanticFallback::ProviderFailed);
                };
                self.fills.select_openai(
                    self.store.clone(),
                    project_root,
                    client,
                    Arc::from(settings),
                    vault,
                    (
                        self.tool_skills,
                        self.resolved.map(|search| search.entries.as_slice()),
                    ),
                )
            }
        }
    }

    /// Resolve a validated search query. Disabled searches do not select a
    /// provider, read a key, or load the vector cache.
    ///
    /// A cold OpenAI-compatible provider learns its dimensions from a background
    /// fill reply, not a query probe. Until then the search answers from words.
    pub async fn resolve_search<
        Selection: Future<Output = Result<FillProvider, SemanticFallback>>,
    >(
        &self,
        project_root: Option<&Path>,
        query: &str,
        settings: ProviderSettings,
        select_provider: impl FnOnce(ProviderSettings) -> Selection,
        caller_cancelled: impl Future<Output = ()>,
    ) -> SearchResolution {
        tokio::select! {
            biased;
            () = caller_cancelled => SearchResolution::CallerCancelled,
            reply = self.search(project_root, query.trim(), settings, select_provider) => {
                SearchResolution::Respond(reply.render())
            }
        }
    }

    async fn search<Selection: Future<Output = Result<FillProvider, SemanticFallback>>>(
        &self,
        project_root: Option<&Path>,
        query: &str,
        settings: ProviderSettings,
        select_provider: impl FnOnce(ProviderSettings) -> Selection,
    ) -> SearchReply {
        let words = |ranking| {
            let entries = match self.resolved {
                Some(resolved) => resolved
                    .entries
                    .iter()
                    .map(|entry| entry.skill.clone())
                    .collect(),
                None => load_catalog_with_tools(project_root, self.tool_skills),
            };
            SearchReply::lexical(&self.plan(entries, query), ranking)
        };
        if matches!(settings, ProviderSettings::Off) {
            // An explicit opt-out also stops outstanding fills without touching the store.
            let _ = self
                .fills
                .load_for_search(self.store.clone(), project_root, None);
            return words(RankingOutcome::Disabled);
        }
        if query.is_empty() {
            return words(RankingOutcome::NotNeeded);
        }
        let provider = match select_provider(settings).await {
            Ok(provider) => provider,
            // A selection failure is not an observed change of model identity.
            Err(cause) => return words(RankingOutcome::WordsOnly(cause)),
        };
        let vectors_filling = RankingOutcome::WordsOnly(SemanticFallback::VectorsFilling);
        let cached = match self.resolved {
            Some(resolved) => self.fills.load_for_resolved_search(
                self.store.clone(),
                &resolved.entries,
                provider.clone(),
            ),
            None => self.fills.load_for_search_with_tools(
                self.store.clone(),
                project_root,
                self.tool_skills,
                Some(provider.clone()),
            ),
        };
        let catalog = match cached {
            Ok(Some(catalog)) => catalog,
            Ok(None) => return words(vectors_filling),
            Err(_) => {
                warn_fill_unavailable("cache_read", "vector_store_read_failed");
                return words(vectors_filling);
            }
        };
        let plan = self.plan(catalog.entries, query);
        let reply = rank(&plan, query, &catalog.vectors, &provider).await;
        if matches!(reply.ranking, RankingOutcome::EmbeddingDimensionsChanged) {
            self.fills.invalidate_openai_dimensions(&provider);
        }
        // The answer is ready and doesn't wait for this write. After a start it
        // covers every vector that the search read. A failed one is repeated by
        // the next search.
        let (store, used) = (self.store.clone(), catalog.used);
        tokio::task::spawn_blocking(move || {
            let _ = store.knowhow_mark_used(used, crate::clock::now_ms());
        });
        reply
    }
}

async fn rank(
    plan: &SearchPlan,
    query: &str,
    vectors: &[CurrentVector],
    provider: &FillProvider,
) -> SearchReply {
    let words = |ranking| SearchReply::lexical(plan, ranking);
    let installed_has_inputs =
        has_fusion_inputs(plan, vectors.iter().filter(|v| !is_online_id(&v.skill_id)));
    let installed_without_fusion = || {
        if plan.pinned_ids.len() >= MAX_RESULTS
            || plan
                .entries
                .iter()
                .filter(|skill| !is_online_id(&skill.id))
                .count()
                == plan.pinned_ids.len()
        {
            RankingOutcome::NotNeeded
        } else {
            RankingOutcome::WordsOnly(SemanticFallback::VectorsFilling)
        }
    };
    let online = matches!(&plan.online, Some(Availability::Ready(packages)) if !packages.is_empty() && !plan.exact_id);
    if !installed_has_inputs && !(online && has_fusion_inputs(plan, vectors.iter())) {
        return words(installed_without_fusion());
    }
    // Expiry drops the local request future; there is no provider-side abort.
    let failed = || {
        if installed_has_inputs {
            RankingOutcome::WordsOnly(SemanticFallback::ProviderFailed)
        } else {
            installed_without_fusion()
        }
    };
    let query_vector = match tokio::time::timeout(PROVIDER_WAIT, embed_query(provider, query)).await
    {
        Ok(Ok(vector)) => vector,
        Ok(Err(QueryEmbeddingError::DimensionsChanged)) => {
            return words(RankingOutcome::EmbeddingDimensionsChanged);
        }
        _ => return words(failed()),
    };
    if !query_vector.iter().any(|&value| value != 0.0) {
        return words(failed());
    }
    let shape = QueryShape::classify(query);
    // Online candidates affect the joint cutoff, not the installed order or
    // the eight installed slots. Both rankings share one query embedding.
    let (candidates, score, used_vectors) =
        fuse_entries(plan, query, shape, &query_vector, vectors, |skill| {
            !is_online_id(&skill.id)
        });
    let ranking = if !installed_has_inputs {
        installed_without_fusion()
    } else if used_vectors {
        RankingOutcome::RankedByMeaning
    } else {
        RankingOutcome::WordsOnly(SemanticFallback::VectorsFilling)
    };
    let hits = if installed_has_inputs {
        plan.render_ids(
            plan.pinned_ids
                .iter()
                .chain(candidates.iter().map(|skill| &skill.id)),
        )
    } else {
        plan.lexical_text()
    };
    let catalog = if online {
        let (joint, _, used_vectors) = fuse(plan, query, shape, &query_vector, vectors);
        catalog_text(
            plan,
            plan.pinned_ids
                .iter()
                .chain(joint.iter().map(|skill| &skill.id)),
            used_vectors,
            false,
        )
    } else {
        catalog_text(
            plan,
            std::iter::empty(),
            false,
            used_vectors && score.is_some_and(|score| score > 0.0),
        )
    };
    SearchReply {
        hits,
        ranking,
        catalog,
    }
}

fn has_fusion_inputs<'a>(
    plan: &SearchPlan,
    vectors: impl IntoIterator<Item = &'a CurrentVector>,
) -> bool {
    plan.pinned_ids.len() < MAX_RESULTS
        && vectors
            .into_iter()
            .any(|v| !plan.pinned_ids.contains(&v.skill_id))
}

enum QueryEmbeddingError {
    ProviderFailed,
    DimensionsChanged,
}

async fn embed_query(
    provider: &FillProvider,
    query: &str,
) -> Result<Vec<f32>, QueryEmbeddingError> {
    match provider {
        FillProvider::Synapse { client, settings } => client
            .embed_query(settings, query)
            .await
            .map_err(|_| QueryEmbeddingError::ProviderFailed)?
            .vectors
            .into_iter()
            .next()
            .map(|row| row.vector)
            .ok_or(QueryEmbeddingError::ProviderFailed),
        FillProvider::OpenAiCompatible {
            client,
            settings,
            vault,
            dimensions,
        } => {
            let reply = client
                .embed_query(settings, vault.as_ref(), query)
                .await
                .map_err(|_| QueryEmbeddingError::ProviderFailed)?;
            if reply.dimensions != *dimensions {
                return Err(QueryEmbeddingError::DimensionsChanged);
            }
            reply
                .vectors
                .into_iter()
                .next()
                .ok_or(QueryEmbeddingError::ProviderFailed)
        }
    }
}

#[cfg(test)]
mod evaluation;
#[cfg(test)]
mod tests;
