use std::borrow::Cow;

use prefrontal_core_store::hire_request::{
    HireLaunch, HirePlacement, HireRequest, ROOTLESS_WORKSPACE_UNAVAILABLE,
};

use crate::manager_runtime::ManagerRuntime;

pub(super) fn froze_rootless(request: &HireRequest) -> bool {
    matches!(request.placement, HirePlacement::Head(_))
        && request
            .launch
            .as_ref()
            .is_some_and(|launch| launch.bound_folder.is_empty())
}

impl ManagerRuntime {
    pub(super) fn effective_hire_launch<'a>(
        &self,
        request: &HireRequest,
        agent_id: &str,
        launch: &'a HireLaunch,
        fallback: &'static str,
    ) -> Result<Cow<'a, HireLaunch>, &'static str> {
        if !froze_rootless(request) {
            return Ok(Cow::Borrowed(launch));
        }
        let agent = self
            .store
            .get_agent_row(agent_id)
            .map_err(|error| {
                tracing::warn!(%error, %agent_id, "could not read rootless hire's agent");
                fallback
            })?
            .ok_or(fallback)?;
        let workspace = prefrontal_base::head_workspace::for_rootless_head(&self.store, &agent)
            .map_err(|error| {
                tracing::warn!(%error, %agent_id, "could not open rootless hire's private workspace");
                ROOTLESS_WORKSPACE_UNAVAILABLE
            })?
            .filter(|workspace| request.placement.project_id() == Some(workspace.project_id.as_str()))
            .ok_or("placement_root_changed")?;
        // The persisted hire request keeps the rootless choice, not this computer's data path.
        let mut effective = launch.clone();
        effective.bound_folder = workspace.path;
        Ok(Cow::Owned(effective))
    }
}
