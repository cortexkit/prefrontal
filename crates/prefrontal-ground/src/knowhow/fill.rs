//! Start vector fills from the catalog a search already loaded.

mod bootstrap;
mod provider;

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::{poll_fn, Future};
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex};
use std::task::Poll;
use std::time::Duration;

use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use tokio::{sync::oneshot, task::JoinHandle, time::Instant};

use super::cache::{self, CachedCatalog, PieceVersion, PreparedPiece};
use super::provider::ModelIdentity;
use super::synapse::SynapseClient;
use super::{source_directories, CatalogEntry, Skill, SkillSourceDirectory};
use bootstrap::{BootstrapKey, BootstrapOutcome};
pub(super) use provider::BatchError;

pub use provider::FillProvider;

const MAX_PER_SEARCH: usize = 512;
const SYNAPSE_CATALOG_WAIT: Duration = Duration::from_millis(500);
const SYNAPSE_ABSENCE_TTL: Duration = Duration::from_secs(3);
pub(super) const MAX_CORRECTIVE_RETRIES: u8 = 2;

pub(super) fn warn_fill_unavailable(stage: &'static str, cause: &str) {
    static LOGGED: LazyLock<Mutex<HashSet<(&'static str, String)>>> =
        LazyLock::new(|| prefrontal_core::held_memory::lazy("knowhow.warnings", &LOGGED));
    if tracing::enabled!(tracing::Level::WARN)
        && LOGGED.lock().unwrap().insert((stage, cause.to_owned()))
    {
        tracing::warn!(stage, cause, "Knowhow vector fill unavailable");
    }
}

#[derive(Clone, Copy)]
enum Adaptation {
    CutAt(usize),
    Suppress,
}

type Adaptations = HashMap<PieceVersion, Adaptation>;

enum SearchSources<'a> {
    Unscoped(Vec<SkillSourceDirectory>, &'a [Skill]),
    Resolved(&'a [CatalogEntry]),
}

/// Use one coordinator for the process so searches share cancellation,
/// suppression, and the successful corrective cuts for each identity.
#[derive(Default)]
pub struct FillCoordinator {
    state: Arc<Mutex<State>>,
    synapse_absent_until: tokio::sync::Mutex<Option<Instant>>,
}

#[derive(Default)]
struct State {
    active: Option<ActiveIdentity>,
    running: Option<RunningFill>,
    adaptations: HashMap<ModelIdentity, Arc<Adaptations>>,
    bootstraps: HashMap<BootstrapKey, BootstrapOutcome>,
}

#[derive(PartialEq, Eq)]
enum ActiveIdentity {
    Known(ModelIdentity),
    Bootstrapping(BootstrapKey),
}

struct RunningFill {
    ticket: Arc<()>,
    _cancel_on_drop: oneshot::Sender<()>,
}

impl FillCoordinator {
    pub(super) async fn synapse_missing(&self, client: &SynapseClient) -> bool {
        // A route failure alone can't distinguish an unregistered module from an outage.
        // Share a recent positive absence across searches that fail together.
        tokio::time::timeout(SYNAPSE_CATALOG_WAIT, async {
            let mut absent_until = self.synapse_absent_until.lock().await;
            if absent_until.is_some_and(|until| Instant::now() < until) {
                return true;
            }
            if client.module_missing().await {
                *absent_until = Some(Instant::now() + SYNAPSE_ABSENCE_TTL);
                return true;
            }
            false
        })
        .await
        .unwrap_or(false)
    }

    /// On a Tokio runtime, read the current vectors and start any work they
    /// are missing without waiting for the provider. Use the returned entries
    /// for word ranking whether or not they have vectors. The coordinator
    /// consumes the snapshot's `missing` queue.
    ///
    /// Pass `None` when semantic ranking is disabled: this cancels any fill
    /// and leaves the store untouched. If selecting a provider instead failed,
    /// answer from words without changing the active identity.
    pub fn load_for_search(
        &self,
        store: Arc<AlfonsoCoreStore>,
        project_root: Option<&Path>,
        provider: Option<FillProvider>,
    ) -> Result<Option<CachedCatalog>, CoreStoreError> {
        self.load_for_search_with_tools(store, project_root, &[], provider)
    }

    pub(super) fn load_for_search_with_tools(
        &self,
        store: Arc<AlfonsoCoreStore>,
        project_root: Option<&Path>,
        tool_skills: &[Skill],
        provider: Option<FillProvider>,
    ) -> Result<Option<CachedCatalog>, CoreStoreError> {
        self.load_catalog(
            store,
            || SearchSources::Unscoped(source_directories(project_root), tool_skills),
            provider,
        )
        .map(|result| result.map(|(catalog, _)| catalog))
    }

    pub(super) fn load_for_resolved_search(
        &self,
        store: Arc<AlfonsoCoreStore>,
        entries: &[CatalogEntry],
        provider: FillProvider,
    ) -> Result<Option<CachedCatalog>, CoreStoreError> {
        self.load_catalog(store, || SearchSources::Resolved(entries), Some(provider))
            .map(|result| result.map(|(catalog, _)| catalog))
    }

    #[cfg(test)]
    fn load_from_sources(
        &self,
        store: Arc<AlfonsoCoreStore>,
        sources: impl FnOnce() -> Vec<SkillSourceDirectory>,
        provider: Option<FillProvider>,
    ) -> Result<Option<(CachedCatalog, Option<JoinHandle<()>>)>, CoreStoreError> {
        self.load_catalog(store, || SearchSources::Unscoped(sources(), &[]), provider)
    }

    fn load_catalog<'a>(
        &self,
        store: Arc<AlfonsoCoreStore>,
        sources: impl FnOnce() -> SearchSources<'a>,
        provider: Option<FillProvider>,
    ) -> Result<Option<(CachedCatalog, Option<JoinHandle<()>>)>, CoreStoreError> {
        let identity = provider.as_ref().map(FillProvider::identity);
        let observation = self.observe(identity.as_ref());
        let (Some(provider), Some(identity), Some((job, adaptations))) =
            (provider, identity, observation)
        else {
            return Ok(None);
        };
        let cut_length = |version: &PieceVersion| match adaptations.get(version) {
            Some(Adaptation::CutAt(bytes)) => Some(*bytes),
            _ => None,
        };
        let limit = provider.input_limit();
        let mut catalog = match sources() {
            SearchSources::Unscoped(sources, tool_skills) => {
                cache::load_with_tools(&store, sources, tool_skills, &identity, limit, cut_length)
            }
            // A request inventory can omit unreadable or inaccessible sources.
            // It is never evidence that another origin's cached pieces are gone.
            SearchSources::Resolved(entries) => {
                cache::load_entries(&store, entries.to_vec(), &identity, limit, cut_length)
            }
        }?;
        let missing = std::mem::take(&mut catalog.missing);
        let task = job.and_then(|job| {
            let missing: Vec<_> = missing
                .into_iter()
                .filter(|piece| {
                    !matches!(adaptations.get(piece.version()), Some(Adaptation::Suppress))
                })
                .take(MAX_PER_SEARCH)
                .collect();
            (!missing.is_empty())
                .then(|| tokio::spawn(job.run(store, provider, identity, missing, adaptations)))
        });
        Ok(Some((catalog, task)))
    }

    fn observe(
        &self,
        identity: Option<&ModelIdentity>,
    ) -> Option<(Option<FillJob>, Arc<Adaptations>)> {
        let mut state = self.state.lock().unwrap();
        state.activate(identity.cloned().map(ActiveIdentity::Known));
        let adaptations = state
            .adaptations
            .get(identity?)
            .cloned()
            .unwrap_or_default();
        // Reserve before reading the catalog. A second search may see stale
        // missing rows if the first fill finishes during that search's scan.
        let job = self.reserve(&mut state);
        Some((job, adaptations))
    }

    fn reserve(&self, state: &mut State) -> Option<FillJob> {
        if state.running.is_some() {
            return None;
        }
        let ticket = Arc::new(());
        let (cancel, cancelled) = oneshot::channel();
        state.running = Some(RunningFill {
            ticket: ticket.clone(),
            _cancel_on_drop: cancel,
        });
        Some(FillJob {
            state: self.state.clone(),
            ticket,
            cancelled,
        })
    }
}

struct FillJob {
    state: Arc<Mutex<State>>,
    ticket: Arc<()>,
    cancelled: oneshot::Receiver<()>,
}

impl Drop for FillJob {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        if self.is_current(&state) {
            state.running = None;
        }
    }
}

impl FillJob {
    fn is_current(&self, state: &State) -> bool {
        state
            .running
            .as_ref()
            .is_some_and(|fill| Arc::ptr_eq(&fill.ticket, &self.ticket))
    }

    async fn request<T>(&mut self, request: impl Future<Output = T>) -> Option<T> {
        let mut request = std::pin::pin!(request);
        let state = &self.state;
        let ticket = &self.ticket;
        tokio::select! {
            biased;
            _ = &mut self.cancelled => None,
            reply = poll_fn(|cx| {
                let state = state.lock().unwrap();
                // Serialize only a single poll with identity changes. A
                // pending vault read must not initiate HTTP after switch-off.
                if state.running.as_ref().is_some_and(|fill| Arc::ptr_eq(&fill.ticket, ticket)) {
                    request.as_mut().poll(cx).map(Some)
                } else {
                    Poll::Ready(None)
                }
            }) => reply,
        }
    }

    async fn run(
        mut self,
        store: Arc<AlfonsoCoreStore>,
        provider: FillProvider,
        identity: ModelIdentity,
        missing: Vec<PreparedPiece>,
        adaptations: Arc<Adaptations>,
    ) {
        let mut missing = missing.iter().map(|piece| Attempt {
            bytes: match adaptations.get(piece.version()) {
                Some(Adaptation::CutAt(bytes)) => *bytes,
                _ => piece.text().len(),
            },
            piece,
            retries: 0,
        });
        let mut recovery = VecDeque::<Vec<Attempt<'_>>>::new();
        let mut remaining = MAX_PER_SEARCH;
        let batch_size = provider.embed_batch_size();
        while remaining > 0 {
            let mut batch = recovery
                .pop_front()
                .unwrap_or_else(|| missing.by_ref().take(batch_size.min(remaining)).collect());
            if batch.is_empty() {
                return;
            }
            // Count re-sends as well, including when isolating a refused batch.
            batch.truncate(remaining);
            remaining -= batch.len();
            let inputs: Vec<_> = batch
                .iter()
                .map(|attempt| &attempt.piece.text()[..attempt.bytes])
                .collect();
            match self.request(provider.embed(&inputs)).await {
                Some(Ok(vectors)) => {
                    for (attempt, vector) in batch.into_iter().zip(vectors) {
                        let piece = attempt.piece.clone();
                        let bytes = attempt.bytes;
                        let Ok(hash) =
                            tokio::task::spawn_blocking(move || piece.validated_hash(bytes)).await
                        else {
                            return;
                        };
                        let mut state = self.state.lock().unwrap();
                        if !self.is_current(&state) {
                            return;
                        }
                        let Some(hash) = hash else { continue };
                        // Hold the identity lock through the write so a reply
                        // cannot commit after another search changes identity.
                        match attempt.piece.save_validated_vector(&store, &hash, &vector) {
                            Ok(()) if attempt.bytes < attempt.piece.text().len() => {
                                state.remember(
                                    &identity,
                                    attempt.piece.version(),
                                    Adaptation::CutAt(attempt.bytes),
                                );
                            }
                            Ok(()) => (),
                            Err(_) => {
                                warn_fill_unavailable("cache_write", "vector_store_write_failed");
                                return;
                            }
                        }
                    }
                }
                Some(Err(BatchError::UnnamedInput)) => {
                    recovery.extend(batch.into_iter().map(|attempt| vec![attempt]));
                }
                Some(Err(BatchError::TooLong { index, shorter })) => {
                    let mut refused = batch.remove(index);
                    if !batch.is_empty() {
                        recovery.push_front(batch);
                    }
                    if refused.retries == MAX_CORRECTIVE_RETRIES {
                        let mut state = self.state.lock().unwrap();
                        if !self.is_current(&state) {
                            return;
                        }
                        state.remember(&identity, refused.piece.version(), Adaptation::Suppress);
                    } else if let Some(bytes) = shorter {
                        refused.bytes = bytes;
                        refused.retries += 1;
                        recovery.push_front(vec![refused]);
                    }
                }
                Some(Err(BatchError::DimensionsChanged)) => {
                    let mut state = self.state.lock().unwrap();
                    if self.is_current(&state) {
                        state.invalidate_openai_dimensions(&provider);
                    }
                    warn_fill_unavailable("openai_embed_batch", "embedding_dimensions_changed");
                    return;
                }
                Some(Err(BatchError::Provider(cause))) => {
                    // The Synapse client already logs failed batch requests.
                    if matches!(provider, FillProvider::OpenAiCompatible { .. }) {
                        warn_fill_unavailable("openai_embed_batch", &cause);
                    }
                    return;
                }
                None => return,
            }
        }
    }
}

impl State {
    fn activate(&mut self, identity: Option<ActiveIdentity>) {
        if self.active != identity {
            self.running = None;
            self.active = identity;
        }
    }

    fn remember(
        &mut self,
        identity: &ModelIdentity,
        version: &PieceVersion,
        adaptation: Adaptation,
    ) {
        let versions = self.adaptations.entry(identity.clone()).or_default();
        Arc::make_mut(versions).insert(version.clone(), adaptation);
    }
}

struct Attempt<'a> {
    piece: &'a PreparedPiece,
    bytes: usize,
    retries: u8,
}

#[cfg(test)]
mod tests;
