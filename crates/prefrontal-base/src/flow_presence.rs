//! Discovery of the optional flow service in the daemon catalog.
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use crate::catalog_follower::{read_daemon_catalog_answers, CatalogSlot};

pub struct FlowPresence {
    connection_file: PathBuf,
    slot: CatalogSlot,
    absent_logged: AtomicBool,
    #[cfg(test)]
    test_state: Option<Arc<TestState>>,
}

#[cfg(test)]
pub struct TestState {
    pub modules: std::sync::Mutex<Result<Vec<serde_json::Value>, ()>>,
    pub changes: tokio::sync::watch::Sender<u64>,
}

pub struct Presence {
    pub absent: bool,
    pub changes: Option<tokio::sync::watch::Receiver<u64>>,
    pub watch_open: bool,
    pub(crate) template_providers: Option<Arc<[serde_json::Value]>>,
    pub(crate) connection_epoch: Option<u64>,
}

impl Presence {
    pub(crate) fn template_route_changed_from(&self, previous: &Self) -> bool {
        !self.absent
            && self.template_providers.is_some()
            && (self.template_providers != previous.template_providers
                || self.connection_epoch != previous.connection_epoch)
    }
}

impl FlowPresence {
    pub fn reconciler(
        self: &Arc<Self>,
        store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
        client: Arc<crate::basal_core_client::BasalCoreClient>,
    ) -> Arc<crate::flow_reconcile::FlowReconciler> {
        crate::flow_reconcile::FlowReconciler::new(
            store,
            client,
            Arc::new(crate::flow_reconcile::DaemonFlowCatalogSource {
                connection_file: self.connection_file.clone(),
                catalog_consumer: self.slot.clone(),
            }),
        )
        .with_presence(self.clone())
    }

    pub fn new(connection_file: PathBuf, slot: CatalogSlot) -> Arc<Self> {
        Arc::new(Self {
            connection_file,
            slot,
            absent_logged: AtomicBool::new(false),
            #[cfg(test)]
            test_state: None,
        })
    }

    #[cfg(test)]
    pub fn for_test(state: Arc<TestState>) -> Arc<Self> {
        Arc::new(Self {
            connection_file: PathBuf::new(),
            slot: Arc::new(tokio::sync::Mutex::new(None)),
            absent_logged: AtomicBool::new(false),
            test_state: Some(state),
        })
    }

    pub async fn check(&self) -> Presence {
        #[cfg(test)]
        if let Some(state) = &self.test_state {
            let changes = state.changes.subscribe();
            let modules = state.modules.lock().unwrap();
            let absent = modules
                .as_ref()
                .is_ok_and(|modules| !modules.iter().any(provides_live_instances));
            self.log_absent(absent);
            return Presence {
                absent,
                changes: Some(changes),
                watch_open: true,
                template_providers: modules
                    .as_ref()
                    .ok()
                    .map(|modules| template_providers(modules)),
                connection_epoch: None,
            };
        }
        // The answer is computed once per catalog snapshot; this runs every 5 s.
        let answers = read_daemon_catalog_answers(&self.connection_file, &self.slot).await;
        let consumer = self.slot.lock().await.clone();
        let changes = consumer.as_ref().map(|consumer| consumer.catalog_changes());
        // Subscribe before re-reading, so a catalog change notification during
        // the read cannot be missed by a caller waiting for the next change.
        let answers = if changes.is_some() {
            read_daemon_catalog_answers(&self.connection_file, &self.slot).await
        } else {
            answers
        };
        let absent = answers
            .as_ref()
            .is_ok_and(|answers| !answers.serves_flow_instances);
        self.log_absent(absent);
        Presence {
            absent,
            changes,
            watch_open: consumer
                .as_ref()
                .is_some_and(|consumer| consumer.catalog_watch_open()),
            template_providers: answers.ok().map(|answers| answers.flow_template_providers),
            connection_epoch: consumer
                .as_ref()
                .map(|consumer| consumer.observed_revision().0),
        }
    }

    fn log_absent(&self, absent: bool) {
        if absent && !self.absent_logged.swap(true, Ordering::Relaxed) {
            tracing::info!(
                "no module in the daemon catalog serves flows (none offers flow.instance.live); prefrontal keeps its stored flow rows and waits for a flows provider to appear"
            );
        }
    }
}

/// Compare Basal and other flow providers' catalog entries, including the
/// spawn identity that changes when a provider restarts under the same name.
pub(crate) fn template_providers(modules: &[serde_json::Value]) -> Arc<[serde_json::Value]> {
    let mut providers: Vec<_> = modules
        .iter()
        .filter(|module| {
            module["module_id"].as_str() == Some(crate::flow_relay::BASAL_MODULE_ID)
                || provides_live_instances(module)
        })
        .cloned()
        .collect();
    providers.sort_by(|a, b| a["module_id"].as_str().cmp(&b["module_id"].as_str()));
    providers.into()
}

pub(crate) fn provides_live_instances(module: &serde_json::Value) -> bool {
    module
        .get("roles")
        .and_then(|roles| roles.as_array())
        .is_some_and(|roles| {
            roles.iter().any(|role| {
                role.get("role").and_then(|value| value.as_str()) == Some("management_surface")
                    && role
                        .get("operations")
                        .and_then(|operations| operations.as_array())
                        .is_some_and(|operations| {
                            operations.iter().any(|operation| {
                                operation.get("name").and_then(|name| name.as_str())
                                    == Some("flow.instance.live")
                            })
                        })
            })
        })
}
