pub use prefrontal_base::persona::*;

pub mod ops {
    pub use prefrontal_base::persona::ops::*;

    use std::path::Path;

    use prefrontal_core_store::AlfonsoCoreStore;
    use serde_json::Value;

    use super::{AuthenticatedActor, ToolCatalog};
    use crate::campaign::role_pin_map::CampaignPinResume;

    pub fn dispatch(
        method: &str,
        params: Value,
        actor: Option<AuthenticatedActor>,
        store: &AlfonsoCoreStore,
    ) -> Value {
        dispatch_with_project(method, params, actor, store, None, None)
    }

    pub fn dispatch_with_project(
        method: &str,
        params: Value,
        actor: Option<AuthenticatedActor>,
        store: &AlfonsoCoreStore,
        project_root: Option<&Path>,
        tool_catalog: Option<&ToolCatalog>,
    ) -> Value {
        dispatch_with_project_and_facts(
            method,
            params,
            actor,
            store,
            project_root,
            tool_catalog,
            None,
        )
    }

    pub fn dispatch_with_project_and_facts(
        method: &str,
        params: Value,
        actor: Option<AuthenticatedActor>,
        store: &AlfonsoCoreStore,
        project_root: Option<&Path>,
        tool_catalog: Option<&ToolCatalog>,
        runtime_facts: Option<&PersonaRuntimeFacts>,
    ) -> Value {
        prefrontal_base::persona::ops::dispatch_with_project_and_facts(
            method,
            params,
            actor,
            store,
            project_root,
            tool_catalog,
            runtime_facts,
            Some(&CampaignPinResume),
        )
    }
}
