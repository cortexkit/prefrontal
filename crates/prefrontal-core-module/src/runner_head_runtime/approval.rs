use super::{refuse, AdoptRequest, ErrorBody, ManagerRuntime};
use crate::task_lifecycle::launch_admission::{manager_error, require_folder_approval};
use prefrontal_core_store::agent_registry::ResidenceState;

impl ManagerRuntime {
    pub(super) async fn require_head_folder_approval(
        &self,
        root: &str,
        project: Option<&str>,
    ) -> Result<String, ErrorBody> {
        require_folder_approval(&self.shared_projects_consumer(), root, project, true)
            .await
            .map_err(|message| {
                let error = manager_error(message);
                refuse(error.code, error.message)
            })
    }

    pub(super) async fn require_moved_head_folder_approval(
        &self,
        request: &AdoptRequest,
    ) -> Result<(), ErrorBody> {
        let agent = self
            .store
            .get_agent_row(&request.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        let current_root = if let Some(residence) = agent
            .as_ref()
            .and_then(|agent| agent.residence.as_ref())
            .filter(|residence| residence.state == ResidenceState::Live)
        {
            let address = serde_json::from_str::<serde_json::Value>(&residence.address_json)
                .unwrap_or_default();
            self.store
                .runner_head_binding(&request.agent_id)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
                .filter(|binding| {
                    binding.adopted_at_ms.is_some()
                        && binding.harness == residence.harness.as_str()
                        && address["session"].as_str() == Some(binding.native_session.as_str())
                })
                .map(|binding| binding.project_root)
                .or_else(|| address["project_root"].as_str().map(str::to_owned))
        } else {
            None
        };
        // No new work enters a folder if the head is already running there.
        if current_root
            .and_then(|root| std::fs::canonicalize(root).ok())
            .is_some_and(|current| {
                std::fs::canonicalize(&request.project_root).is_ok_and(|root| current == root)
            })
        {
            return Ok(());
        }
        self.require_head_folder_approval(
            &request.project_root,
            agent.as_ref().and_then(|agent| agent.project_id.as_deref()),
        )
        .await?;
        Ok(())
    }
}
