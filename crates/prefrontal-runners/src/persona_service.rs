use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

use crate::catalog_consumer::CatalogConsumer;
use crate::persona::ops::CampaignPinResumer;
use crate::routing_cooldown::{RouteModelFact, RouteModuleCatalog};

/// Owns the catalog consumer and the facts used for persona rendering.
pub struct PersonaService {
    store: Arc<AlfonsoCoreStore>,
    campaign_pin_resumer: Arc<dyn CampaignPinResumer>,
    catalog_consumer: OnceLock<Arc<CatalogConsumer>>,
    catalog_attached: tokio::sync::Notify,
    /// Transport failures are noisy once per session without flooding every render.
    persona_family_fallback_sessions: Arc<Mutex<HashSet<String>>>,
    /// The last daemon-confirmed module catalog remains authoritative through transient failures.
    persona_module_catalog: Arc<Mutex<PersonaModuleCatalogState>>,
}

impl PersonaService {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection(
            "persona.family_fallbacks",
            &self.persona_family_fallback_sessions,
        );
    }
}

impl PersonaService {
    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        campaign_pin_resumer: Arc<dyn CampaignPinResumer>,
    ) -> Self {
        Self {
            store,
            campaign_pin_resumer,
            catalog_consumer: OnceLock::new(),
            catalog_attached: tokio::sync::Notify::new(),
            persona_family_fallback_sessions: Arc::new(Mutex::new(HashSet::new())),
            persona_module_catalog: Arc::new(Mutex::new(PersonaModuleCatalogState::default())),
        }
    }

    pub fn campaign_pin_resumer(&self) -> &dyn CampaignPinResumer {
        self.campaign_pin_resumer.as_ref()
    }

    /// Attach the catalog consumer once. A live-upgrade reconnect replays
    /// startup; the replay keeps the first consumer, which the caller then
    /// uses too, so persona reads and the rest of core use the same consumer.
    pub fn attach_catalog_consumer(&self, catalog: Arc<CatalogConsumer>) -> Arc<CatalogConsumer> {
        let catalog = Arc::clone(self.catalog_consumer.get_or_init(|| {
            catalog.attach_install_store(Arc::clone(&self.store));
            catalog
        }));
        self.catalog_attached.notify_waiters();
        catalog
    }

    pub fn catalog_consumer(&self) -> Option<&CatalogConsumer> {
        self.catalog_consumer.get().map(Arc::as_ref)
    }

    pub async fn wait_for_catalog_consumer(&self) -> Arc<CatalogConsumer> {
        loop {
            let attached = self.catalog_attached.notified();
            if let Some(catalog) = self.catalog_consumer.get() {
                return Arc::clone(catalog);
            }
            attached.await;
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn persona_family_fallback_sessions_for_tests(&self) -> &Mutex<HashSet<String>> {
        &self.persona_family_fallback_sessions
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn persona_module_catalog_for_tests(&self) -> &Mutex<PersonaModuleCatalogState> {
        &self.persona_module_catalog
    }

    pub fn record_persona_module_catalog(
        &self,
        result: Result<RouteModuleCatalog, String>,
    ) -> bool {
        let mut state = self
            .persona_module_catalog
            .lock()
            .expect("persona module catalog lock poisoned");
        match result {
            Ok(catalog) => {
                let recovered = state.failure_active;
                let changed = state.generation != Some(catalog.generation);
                if changed {
                    state.generation = Some(catalog.generation);
                    state.module_ids = catalog.module_ids.into_iter().collect();
                }
                state.failure_active = false;
                let generation = state.generation;
                drop(state);
                if changed || recovered {
                    let _ = self.store.background_pass_changed(
                        prefrontal_core_store::background_pass::PassOwner::Inbox,
                    );
                }
                if recovered {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] persona module catalog refresh recovered generation={generation:?}"
                    );
                }
                recovered
            }
            Err(error) => {
                let entering_failure = !state.failure_active;
                state.failure_active = true;
                drop(state);
                if entering_failure {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] persona module catalog refresh failed; retaining last confirmed set: {error}"
                    );
                }
                entering_failure
            }
        }
    }

    pub fn persona_module_facts(&self) -> BTreeMap<String, bool> {
        self.persona_module_catalog
            .lock()
            .expect("persona module catalog lock poisoned")
            .module_ids
            .iter()
            .map(|module_id| (module_id.clone(), true))
            .collect()
    }

    /// The provider and model a persona request's context names, plus the
    /// model family the caller sent as a hint. `None` when the request names
    /// no complete model.
    pub fn persona_model_request(params: &Value) -> Option<(&str, &str, Option<String>)> {
        let provider_id = params
            .pointer("/context/model/provider")
            .and_then(Value::as_str)?;
        let model_id = params
            .pointer("/context/model/id")
            .and_then(Value::as_str)?;
        let inbound = params
            .pointer("/context/model/family")
            .and_then(Value::as_str)
            .and_then(crate::routing_wire::GrandFamily::from_wire)
            .map(|family| family.as_str().to_string());
        Some((provider_id, model_id, inbound))
    }

    /// Turn a routing lookup into persona runtime facts. Routing's family wins
    /// when it knows the model; otherwise the caller's hint is used, and a
    /// failed lookup is logged once per session.
    pub fn persona_runtime_facts_from_lookup(
        &self,
        lookup: Option<(&str, &str, Option<String>, Result<RouteModelFact, String>)>,
        route_session: Option<&str>,
    ) -> crate::persona::ops::PersonaRuntimeFacts {
        let mut facts = crate::persona::ops::PersonaRuntimeFacts {
            model_family: None,
            modules: self.persona_module_facts(),
            capabilities: None,
        };
        let Some((provider_id, model_id, inbound, lookup)) = lookup else {
            return facts;
        };
        let (family, source) = match lookup {
            Ok(route_fact) if route_fact.known => (
                route_fact
                    .family
                    .as_deref()
                    .and_then(crate::routing_wire::GrandFamily::from_wire)
                    .map(|family| family.as_str().to_string())
                    .unwrap_or_else(|| "unknown".to_string()),
                route_fact
                    .family_source
                    .as_deref()
                    .and_then(crate::routing_wire::FamilySource::from_wire)
                    .map(|source| source.as_str().to_string())
                    .unwrap_or_else(|| "absent".to_string()),
            ),
            Ok(_) => (
                inbound.unwrap_or_else(|| "unknown".to_string()),
                "hint".to_string(),
            ),
            Err(error) => {
                if let Some(session_id) = route_session {
                    let first = self
                        .persona_family_fallback_sessions
                        .lock()
                        .expect("persona family fallback lock poisoned")
                        .insert(session_id.to_string());
                    if first {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] persona model family routing fallback session={session_id} provider={provider_id} model={model_id}: {error}"
                        );
                    }
                }
                (
                    inbound.unwrap_or_else(|| "unknown".to_string()),
                    "hint".to_string(),
                )
            }
        };
        facts.model_family = Some(crate::persona::ops::ResolvedModelFamily { family, source });
        facts
    }
}

#[derive(Debug, Default)]
pub struct PersonaModuleCatalogState {
    pub generation: Option<u64>,
    module_ids: BTreeSet<String>,
    failure_active: bool,
}
