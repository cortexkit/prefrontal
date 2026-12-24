use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use prefrontal_core_store::flow_instance::FlowRecoveryHighWaterMark;
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde_json::Value;

use crate::clock::now_ms;
use crate::core_context::CoreContext;
use crate::flow_approvals::{ApprovalOwner, OwnerObservation, RevocationDelivery, OWNER_NOT_READY};
use crate::op_error::ManagerOpError;

/// Owns flow reconciliation, package intake, approval state and template tracking.
pub struct FlowService {
    ctx: Arc<CoreContext>,
    flow_reconciler: Option<Arc<crate::flow_reconcile::FlowReconciler>>,
    flow_templates: Arc<crate::flow_templates::TemplateTracker>,
    flow_approval_states: Arc<Mutex<BTreeMap<(String, i64), String>>>,
    revocations: Arc<crate::flow_approvals::RevokedInstalls>,
    approval_owner: Arc<ApprovalOwner>,
    recovery_owner: Mutex<Option<bool>>,
}

impl FlowService {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("flow.approval_states", &self.flow_approval_states);
        self.revocations.held_memory(report);
        if let Some(reconciler) = &self.flow_reconciler {
            reconciler.held_memory(report);
        }
    }
}

impl FlowService {
    pub fn new(
        ctx: Arc<CoreContext>,
        flow_reconciler: Option<Arc<crate::flow_reconcile::FlowReconciler>>,
        flow_templates: Arc<crate::flow_templates::TemplateTracker>,
    ) -> Self {
        let approval_owner = flow_reconciler.as_ref().map_or_else(
            || {
                Arc::new(ApprovalOwner::new(Arc::new(
                    crate::flow_reconcile::DaemonFlowCatalogSource {
                        connection_file: ctx.connection_file.clone(),
                        catalog_consumer: ctx.catalog_consumer.clone(),
                    },
                )))
            },
            |reconciler| Arc::clone(&reconciler.approval_owner),
        );
        Self {
            ctx,
            flow_reconciler,
            flow_templates,
            flow_approval_states: Arc::new(Mutex::new(BTreeMap::new())),
            revocations: Arc::default(),
            approval_owner,
            recovery_owner: Mutex::new(None),
        }
    }

    pub fn flow_reconciler(&self) -> Option<&Arc<crate::flow_reconcile::FlowReconciler>> {
        self.flow_reconciler.as_ref()
    }

    pub fn basal_client(&self) -> &crate::basal_core_client::BasalCoreClient {
        self.flow_templates.basal_client()
    }

    pub fn require_flow_reconciler(
        &self,
    ) -> Result<&Arc<crate::flow_reconcile::FlowReconciler>, ManagerOpError> {
        self.flow_reconciler.as_ref().ok_or_else(|| ManagerOpError {
            code: "consent_unavailable",
            message: "flow reconciliation requires the consent runtime".into(),
        })
    }

    pub fn dispatch_persona_flows(
        &self,
        method: &str,
        params: Value,
        route_session: Option<&str>,
        attested_operator: bool,
        configured_flows: impl FnOnce(
            &prefrontal_core_store::agent_registry::AgentRow,
        ) -> Result<
            crate::persona_flows_ops::ConfiguredFlows,
            subc_protocol::ErrorBody,
        >,
    ) -> Result<crate::persona_flows_ops::Served, subc_protocol::ErrorBody> {
        use crate::persona_flows_ops::{self, Caller};

        let actor = crate::persona::wire::AuthenticatedActor::from_route_session(route_session);
        let caller = if attested_operator {
            Caller::AttestedOperator
        } else {
            Caller::Session(actor.as_ref())
        };
        persona_flows_ops::dispatch(
            &self.ctx.store,
            || {
                self.require_flow_reconciler()
                    .map_err(|e| subc_protocol::ErrorBody::new(e.code, e.message))
            },
            configured_flows,
            caller,
            method,
            params,
            now_ms(),
        )
    }

    /// Recover consent settlements before recomputing desired instance state.
    /// This runs at boot and periodically, never from the health probe.
    pub async fn run_flow_recovery(&self) -> Result<(), ManagerOpError> {
        let reconciler = self.require_flow_reconciler()?;
        if reconciler.flow_provider_absent().await {
            *reconciler.last_recovery_watermark.lock().unwrap() = None;
            reconciler.forget_quiet_recovery();
            return Ok(());
        }
        let owner = self
            .approval_owner
            .read()
            .await
            .map_err(approval_owner_error)?;
        if !owner.basal {
            *reconciler.last_recovery_watermark.lock().unwrap() = None;
            reconciler.forget_quiet_recovery();
            return Err(approval_owner_error(subc_protocol::ErrorBody::new(
                crate::flow_approvals::CAPABILITY_REQUIRED,
                crate::flow_approvals::CAPABILITY_REQUIRED_MESSAGE,
            )));
        }
        self.revocations
            .refill_if_needed(self.flow_templates.basal_client());
        if record_recovery_owner(
            &self.recovery_owner,
            &reconciler.last_recovery_watermark,
            owner,
        ) {
            reconciler.forget_quiet_recovery();
        }
        let store_error = |error: subc_protocol::ErrorBody| {
            ManagerOpError::store(format!("{}: {}", error.code, error.message))
        };
        let revision = reconciler.recovery_revision().map_err(store_error)?;
        if reconciler
            .quiet_at(revision.as_ref(), now_ms())
            .map_err(store_error)?
        {
            reconciler.log_sweep_skip();
            return Ok(());
        }
        let changed = discover_approval_changes(&self.ctx.store, &self.flow_approval_states)
            .map_err(ManagerOpError::store)?;
        for (package, version) in changed {
            crate::flow_reconcile::approval_changed(reconciler, &package, version).map_err(
                |error| ManagerOpError::store(format!("{}: {}", error.code, error.message)),
            )?;
        }
        crate::flow_reconcile::sweep_after_approval_read(reconciler, now_ms(), revision)
            .await
            .map_err(store_error)
    }

    pub fn flow_template_tracker(&self) -> Arc<crate::flow_templates::TemplateTracker> {
        Arc::clone(&self.flow_templates)
    }

    pub fn revocations(&self) -> &Arc<crate::flow_approvals::RevokedInstalls> {
        &self.revocations
    }

    pub fn attach_revocation_delivery(&self) -> RevocationDelivery {
        self.revocations
            .attach_delivery(self.flow_templates.basal_client())
    }

    pub async fn require_basal_approvals(&self) -> Result<(), ManagerOpError> {
        self.approval_owner
            .require_basal()
            .await
            .map_err(approval_owner_error)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_approval_owner_for_tests(&self, basal: bool) {
        self.approval_owner.set_for_tests(basal);
    }

    pub async fn flow_version_changed(
        &self,
        message: &cortexkit_bus_trait::Message,
        payload: Option<&[u8]>,
    ) -> Result<crate::flow_approvals::VersionChange, crate::bus::event_readers::ReadFailure> {
        use crate::bus::event_readers::ReadFailure;
        self.require_basal_approvals()
            .await
            .map_err(|error| ReadFailure::Retry(error.code.into()))?;
        let change = crate::flow_approvals::read_version_change(
            self.flow_templates.basal_client().as_ref(),
            message,
            payload,
        )
        .await
        .map_err(|error| {
            self.revocations
                .invalidate(self.flow_templates.basal_client());
            ReadFailure::Retry(error.to_string())
        })?;
        self.revocations.apply(&change);
        if let Some(reconciler) = self.flow_reconciler() {
            reconciler
                .version_changed(&change)
                .map_err(|error| ReadFailure::Retry(error.code))?;
        }
        Ok(change)
    }
}

pub(crate) fn discover_approval_changes(
    store: &AlfonsoCoreStore,
    previous: &Mutex<BTreeMap<(String, i64), String>>,
) -> Result<Vec<(String, i64)>, CoreStoreError> {
    let states = store.flow_referenced_approval_states()?;
    let mut previous = previous.lock().expect("flow approvals poisoned");
    let changed = states
        .iter()
        .filter(|(key, state)| previous.get(*key) != Some(*state))
        .map(|(key, _)| key.clone())
        .collect();
    *previous = states;
    Ok(changed)
}

fn approval_owner_error(error: subc_protocol::ErrorBody) -> ManagerOpError {
    ManagerOpError {
        code: if error.code == crate::flow_approvals::CAPABILITY_REQUIRED {
            crate::flow_approvals::CAPABILITY_REQUIRED
        } else {
            OWNER_NOT_READY
        },
        message: error.message,
    }
}

fn record_recovery_owner(
    observed: &Mutex<Option<bool>>,
    watermark: &Mutex<Option<FlowRecoveryHighWaterMark>>,
    owner: OwnerObservation,
) -> bool {
    if owner.fresh {
        let mut observed = observed.lock().unwrap();
        if observed.replace(owner.basal) != Some(owner.basal) {
            // Confirming the owner for the first time forces a recovery sweep.
            *watermark.lock().unwrap() = None;
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::flow_reconcile::MutableFlowCatalog;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
    use prefrontal_test_support::ScratchDir;
    use serde_json::json;
    use subc_protocol::ErrorBody;

    #[tokio::test]
    async fn flow_recovery_changes_owner_only_after_a_successful_catalog_read() {
        let scratch = ScratchDir::new("flow-recovery-owner");
        let store = open_migrated_for_tests(&dev_descriptor(
            "flow-recovery-owner",
            scratch.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        let mark = store.flow_recovery_high_water_mark().unwrap();
        let watermark = Mutex::new(Some(mark.clone()));
        let observed = Mutex::new(None);
        let offline = || Err(ErrorBody::new("catalog_unavailable", "offline"));
        let catalog = Arc::new(MutableFlowCatalog(Mutex::new(offline())));
        let owner = ApprovalOwner::new(catalog.clone());

        assert!(owner.read().await.is_err());
        assert_eq!(*observed.lock().unwrap(), None);
        assert_eq!(*watermark.lock().unwrap(), Some(mark.clone()));

        *catalog.0.lock().unwrap() = Ok(vec![json!({
            "module_id": crate::flow_relay::BASAL_MODULE_ID,
            "capabilities": {"provides": [crate::flow_approvals::CAPABILITY]},
        })]);
        record_recovery_owner(&observed, &watermark, owner.read().await.unwrap());
        assert_eq!(*observed.lock().unwrap(), Some(true));
        *watermark.lock().unwrap() = Some(mark.clone());

        *catalog.0.lock().unwrap() = offline();
        let retained = owner.read().await.unwrap();
        assert!(retained.basal);
        record_recovery_owner(&observed, &watermark, retained);
        assert_eq!(*observed.lock().unwrap(), Some(true));
        assert_eq!(*watermark.lock().unwrap(), Some(mark));

        *catalog.0.lock().unwrap() = Ok(vec![]);
        record_recovery_owner(&observed, &watermark, owner.read().await.unwrap());
        assert_eq!(*observed.lock().unwrap(), Some(false));
        assert!(watermark.lock().unwrap().is_none());
    }
}
