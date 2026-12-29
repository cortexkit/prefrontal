use super::ManagerRuntime;
use crate::{agent_details, op_error::ManagerOpError, worker_roles};
use serde_json::Value;

impl ManagerRuntime {
    pub async fn agent_details_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let harnesses = self
            .agent_details_caches
            .runner_harnesses
            .get(|| self.work_view_now_ms(), self.daemon_catalog_modules())
            .await;
        agent_details::build_retained(
            &self.store,
            params,
            self.work_view_now_ms(),
            &harnesses,
            &self.installed_packages(),
            &self.agent_details_caches.executions,
        )
    }

    pub fn work_row_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        agent_details::build_work_row(&self.store, params, self.work_view_now_ms())
    }

    pub fn agent_persona_choices_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        crate::agent_persona::choices(
            &self.store,
            &crate::catalog_blob::BlobCache::for_database(&self.core_ctx.sqlite_path),
            &self.installed_packages(),
            params,
        )
    }

    pub fn worker_roles_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        worker_roles::read(&self.store, self.persona.catalog_consumer(), params)
    }

    pub fn agent_open_work_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        agent_details::build_open_work(&self.store, params)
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
