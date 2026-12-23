use std::path::Path;
use std::sync::Arc;

use serde_json::Value;
use subc_client_rs::async_trait;

use crate::callosum_consumer::remote_providers::Inventory;

#[async_trait]
pub trait FlowCatalogPort: Send + Sync {
    async fn flow_catalog(&self) -> Result<Vec<Value>, String>;
    /// The rich-UI carrier the current catalog names. Every scope sync pass asks; a
    /// port that keeps a catalog snapshot answers from it instead of converting the
    /// whole catalog to JSON.
    async fn rich_ui_carrier(&self) -> Result<crate::rich_ui_carrier::CarrierChoice, String> {
        self.flow_catalog()
            .await
            .map(|modules| crate::rich_ui_carrier::choose_carrier(&modules))
    }
    async fn run_catalog(
        &self,
        _root: Option<&Path>,
        _scope: &crate::flow_relay::HeadScope,
    ) -> Result<Vec<Value>, String> {
        Err("run_catalog: preflight_scope_unavailable".into())
    }
    async fn worker_run_catalog(
        &self,
        root: Option<&Path>,
        scope: &crate::flow_relay::HeadScope,
        _plan: &Value,
    ) -> Result<crate::head_tools::ObservedRunCatalog, String> {
        self.run_catalog(root, scope).await.map(Into::into)
    }
    async fn configured_run_catalog(
        &self,
        root: Option<&Path>,
        scope: &crate::flow_relay::HeadScope,
        _selection: &crate::fetch_plan::head_selection::HeadSelection,
    ) -> Result<Vec<Value>, String> {
        self.run_catalog(root, scope).await
    }
    async fn observed_head_run_catalog(
        &self,
        root: Option<&Path>,
        scope: &crate::flow_relay::HeadScope,
        selection: Option<&crate::fetch_plan::head_selection::HeadSelection>,
    ) -> Result<crate::head_tools::ObservedRunCatalog, String> {
        match selection {
            Some(selection) => self.configured_run_catalog(root, scope, selection).await,
            None => self.run_catalog(root, scope).await,
        }
        .map(Into::into)
    }
    async fn run_remote_providers(&self) -> Option<Arc<Inventory>> {
        None
    }
    async fn sidekick_run_catalog(
        &self,
        _session: &str,
    ) -> Option<Vec<crate::codemode_scope::sidekick_run::FrozenTool>> {
        None
    }
    /// Open the head's own route to each provider a codemode run can call,
    /// and keep those routes open while the run is live. Ports without head
    /// routes have nothing to hold.
    async fn hold_run_parent_routes(&self, _hold: crate::head_tools::RunParentRoutes) {}
    /// The run ended: stop keeping its parent routes open.
    fn release_run_parent_routes(&self, _run_id: &str) {}
}
