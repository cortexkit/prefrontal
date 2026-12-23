use super::ManagerRuntime;
use crate::{agent_details, op_error::ManagerOpError, worker_roles};
use serde_json::Value;

pub(super) fn handles(method: &str) -> bool {
    agent_details::handles(method) || method == worker_roles::OP
}

impl ManagerRuntime {
    pub(super) async fn dispatch_agent_details_read(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        match method {
            agent_details::OP => {
                let harnesses = self
                    .agent_details_runner_harnesses
                    .get(|| self.work_view_now_ms(), self.daemon_catalog_modules())
                    .await;
                agent_details::build(
                    &self.store,
                    params,
                    self.work_view_now_ms(),
                    &harnesses,
                    &self.installed_packages(),
                )
            }
            agent_details::WORK_ROW_OP => {
                agent_details::build_work_row(&self.store, params, self.work_view_now_ms())
            }
            crate::agent_persona::CHOICES_OP => crate::agent_persona::choices(
                &self.store,
                &crate::catalog_blob::BlobCache::for_database(&self.core_ctx.sqlite_path),
                &self.installed_packages(),
                params,
            ),
            worker_roles::OP => {
                worker_roles::read(&self.store, self.persona.catalog_consumer(), params)
            }
            agent_details::OPEN_WORK_OP => agent_details::build_open_work(&self.store, params),
            _ => Err(ManagerOpError::unknown(method)),
        }
    }
}

impl ManagerRuntime {
    /// Serve `fleet.status` from a view that only the test refreshes, so a
    /// background pass can't publish between a test's write and its assertion.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn use_manual_fleet_view_for_test(&mut self) {
        let view = crate::fleet_status::FleetView::new_manual_for_test(
            std::sync::Arc::clone(&self.store),
            std::sync::Arc::clone(&self.core_ctx.session_activity),
        );
        assert!(
            self.fleet_view.set(view).is_ok(),
            "fleet view already initialized"
        );
    }
}
