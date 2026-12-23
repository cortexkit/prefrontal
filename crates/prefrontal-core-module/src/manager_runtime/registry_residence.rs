use super::{ManagerOpError, ManagerRuntime};
use crate::agent_registry_ops::RegistryResidenceEnvironment;
use crate::machine_binding::MachineBindingRegistry;
use crate::residence::{FileQuarantineSidecar, ResidenceError, StaticResidenceDrivers};
use std::sync::Arc;

impl ManagerRuntime {
    pub(super) fn registry_environment(
        self: &Arc<Self>,
    ) -> Result<RegistryResidenceEnvironment, ManagerOpError> {
        let bindings =
            MachineBindingRegistry::new(Arc::clone(&self.store), Self::daemon_boot_identity()?)
                .with_established_local(Arc::clone(&self.established_local_machine));
        let quarantine = Arc::new(FileQuarantineSidecar::new(
            self.daemon_spool_root()?.join("agent-registry-quarantine"),
        ));
        let runtime = Arc::downgrade(self);
        Ok(RegistryResidenceEnvironment::new(
            bindings,
            Arc::new(StaticResidenceDrivers::new()),
            quarantine,
        )
        .with_session_service(Arc::new(self.session_service()))
        .with_runner_source_probe(Arc::new(move |agent, source, deadline| {
            let runtime = runtime
                .upgrade()
                .ok_or_else(|| ResidenceError::health_unreachable("runner_runtime_unavailable"))?;
            // The flip runs synchronous probes on an OS thread with the daemon's
            // runtime entered. Cancel the read even if the caller stops waiting.
            let handle = tokio::runtime::Handle::try_current()
                .map_err(|_| ResidenceError::health_unreachable("runner_runtime_unavailable"))?;
            handle.block_on(async {
                tokio::time::timeout(
                    deadline,
                    runtime.runner_residence_source_activity(agent, source),
                )
                .await
                .map_err(|_| ResidenceError::probe_timeout("source_active_run"))?
            })
        })))
    }
}
