//! Learn a remote embedding model's dimensions without probing with a query.

use std::{convert::Infallible, num::NonZeroUsize, path::Path, sync::Arc, time::Duration};

use cortexkit_claustrum_client::CredentialResolver;
use prefrontal_core_store::{knowhow_vectors::PieceKind, AlfonsoCoreStore};
use tokio::time::Instant;

use crate::knowhow::{
    cache::{self, PieceVersion},
    load_catalog_for_search,
    openai::{OpenAiClient, OpenAiError},
    pieces,
    provider::{OpenAiSettings, SemanticFallback},
    Skill,
};

use super::{
    source_directories, ActiveIdentity, Adaptation, FillCoordinator, FillJob, FillProvider, State,
};

const RETRY_AFTER: Duration = Duration::from_secs(60);

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct BootstrapKey {
    endpoint: String,
    model: String,
    max_input_tokens: NonZeroUsize,
}

impl BootstrapKey {
    fn for_settings(settings: &OpenAiSettings) -> Self {
        Self {
            endpoint: settings.endpoint.to_string(),
            model: settings.model.clone(),
            max_input_tokens: settings.max_input_tokens,
        }
    }
}

pub(super) enum BootstrapOutcome {
    Ready(NonZeroUsize),
    FailedAt(Instant, SemanticFallback),
}

impl State {
    pub(super) fn invalidate_openai_dimensions(&mut self, provider: &FillProvider) {
        let FillProvider::OpenAiCompatible {
            settings,
            dimensions,
            ..
        } = provider
        else {
            return;
        };
        let key = BootstrapKey::for_settings(settings);
        // A late reply for the old size must not clear a newer discovery or
        // a bootstrap failure's retry timer.
        if matches!(self.bootstraps.get(&key), Some(&BootstrapOutcome::Ready(ready)) if ready == *dimensions)
        {
            self.bootstraps.remove(&key);
            if self.active == Some(ActiveIdentity::Known(settings.model_identity(*dimensions))) {
                self.activate(None);
            }
        }
    }
}

impl FillCoordinator {
    pub(in crate::knowhow) fn select_openai(
        &self,
        store: Arc<AlfonsoCoreStore>,
        root: Option<&Path>,
        client: OpenAiClient,
        settings: Arc<OpenAiSettings>,
        vault: Arc<dyn CredentialResolver>,
        (tool_skills, resolved): (&[Skill], Option<&[super::CatalogEntry]>),
    ) -> Result<FillProvider, SemanticFallback> {
        let key = BootstrapKey::for_settings(&settings);
        let job = {
            let mut state = self.state.lock().unwrap();
            if let Some(BootstrapOutcome::Ready(dimensions)) = state.bootstraps.get(&key) {
                return Ok(FillProvider::OpenAiCompatible {
                    client,
                    settings,
                    vault,
                    dimensions: *dimensions,
                });
            }
            state.activate(Some(ActiveIdentity::Bootstrapping(key.clone())));
            if let Some(BootstrapOutcome::FailedAt(at, cause)) = state.bootstraps.get(&key) {
                if at.elapsed() < RETRY_AFTER {
                    return Err(*cause);
                }
            }
            self.reserve(&mut state)
                .ok_or(SemanticFallback::VectorsFilling)?
        };
        let root = root.map(Path::to_path_buf);
        let tool_skills = tool_skills.to_vec();
        let resolved = resolved.map(<[_]>::to_vec);
        tokio::spawn(async move {
            let catalog = resolved.unwrap_or_else(|| {
                load_catalog_for_search(
                    source_directories(root.as_deref()),
                    &tool_skills,
                    |_, _| Ok::<(), Infallible>(()),
                )
                .unwrap_or_else(|never| match never {})
            });
            job.bootstrap(store, catalog, key, client, settings, vault)
                .await;
        });
        Err(SemanticFallback::VectorsFilling)
    }

    pub(in crate::knowhow) fn invalidate_openai_dimensions(&self, provider: &FillProvider) {
        self.state
            .lock()
            .unwrap()
            .invalidate_openai_dimensions(provider);
    }
}

impl FillJob {
    async fn bootstrap(
        mut self,
        store: Arc<AlfonsoCoreStore>,
        catalog: Vec<super::CatalogEntry>,
        key: BootstrapKey,
        client: OpenAiClient,
        settings: Arc<OpenAiSettings>,
        vault: Arc<dyn CredentialResolver>,
    ) {
        if catalog.is_empty() {
            return;
        }
        let limit = settings.max_input_tokens;
        let kind = PieceKind::TitleAndSummary;
        let mut refused = Vec::new();
        let mut cause = SemanticFallback::ProviderFailed;
        for entry in &catalog {
            let text = pieces::text(&entry.skill, kind, limit);
            let inputs = [text.as_str()];
            let reply = match self
                .request(client.embed_batch(&settings, vault.as_ref(), &inputs))
                .await
            {
                Some(Ok(reply)) => reply,
                Some(Err(OpenAiError::InputTooLong(_))) => {
                    refused.push(PieceVersion::new(entry, kind, &text));
                    continue;
                }
                Some(Err(_)) => break,
                None => return,
            };

            let identity = settings.model_identity(reply.dimensions);
            let piece = cache::bind_bootstrap_piece(entry, text, &identity, limit);
            let reading = piece.clone();
            let Ok(hash) =
                tokio::task::spawn_blocking(move || reading.validated_hash(reading.text().len()))
                    .await
            else {
                return;
            };
            // Hold the state lock through the write so switching off or
            // changing identity cannot invalidate the reply between check and save.
            let mut state = self.state.lock().unwrap();
            if !self.is_current(&state) {
                return;
            }
            if hash.is_none_or(|hash| {
                piece
                    .save_validated_vector(&store, &hash, &reply.vectors[0])
                    .is_ok()
            }) {
                // The dimension is part of the fill identity. Now that it is
                // known, keep these refused versions out of ordinary fill too.
                for version in &refused {
                    state.remember(&identity, version, Adaptation::Suppress);
                }
                state
                    .bootstraps
                    .insert(key, BootstrapOutcome::Ready(reply.dimensions));
                return;
            }
            cause = SemanticFallback::VectorsFilling;
            break;
        }
        let mut state = self.state.lock().unwrap();
        if !self.is_current(&state) {
            return;
        }
        if state
            .bootstraps
            .insert(key, BootstrapOutcome::FailedAt(Instant::now(), cause))
            .is_none()
        {
            tracing::warn!("knowhow search could not learn the embedding endpoint's vector size; searches use word matching and it tries again in 60 s");
        }
    }
}
