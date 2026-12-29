use super::{refuse, AdoptRequest, ErrorBody, ManagerRuntime, Path};
use crate::task_lifecycle::launch_admission::{
    folder_approval_lost, manager_error, require_folder_approval,
};
use prefrontal_core_store::agent_registry::ResidenceState;
use prefrontal_core_store::inbox::{FOLDER_NOT_APPROVED, PROJECT_FOLDER_CHANGING};
use prefrontal_core_store::runner_head::RunnerHeadBinding;

fn folder_refusal(path: &str, name: &str) -> ErrorBody {
    refuse(FOLDER_NOT_APPROVED, format!(
        "The folder {path} isn't approved for {name}'s project any more, or another folder lies in its place.",
    ))
}

fn changing_folder() -> ErrorBody {
    let mut error = refuse(
        PROJECT_FOLDER_CHANGING,
        prefrontal_core::causes::refusals::projects::PROJECT_FOLDER_CHANGING_TEXT,
    );
    error.detail = Some(serde_json::json!({"group":"wait","retryable":true}));
    error
}

impl ManagerRuntime {
    pub(super) fn admit_restored_head_work(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<(), ErrorBody> {
        let store_error = |error: prefrontal_core_store::CoreStoreError| {
            refuse("runner_head_store", error.to_string())
        };
        let (waits, moving) = self
            .store
            .head_folder_wait(&binding.agent_id)
            .map_err(store_error)?;
        if moving {
            return Err(changing_folder());
        }
        let restored = self.store.restored_marker().map_err(store_error)?.is_some();
        let current = self
            .store
            .runner_head_route(&binding.agent_id)
            .map_err(store_error)?;
        if !waits && !restored {
            if current.is_some_and(|current| current.project_root != binding.project_root) {
                return Err(changing_folder());
            }
            return Ok(());
        }
        // A caller can have read its binding just before the folder was committed.
        // Retry with the updated binding rather than opening a route at the old folder.
        if waits || !current.is_some_and(|current| current.project_root == binding.project_root) {
            let name = self
                .store
                .get_agent_row(&binding.agent_id)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
                .map_or_else(|| binding.agent_id.clone(), |agent| agent.name);
            return Err(folder_refusal(&binding.project_root, &name));
        }
        self.check_configured_head_ready(&binding.agent_id)
    }

    pub(super) async fn admit_head_delivery(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<(), ErrorBody> {
        self.admit_restored_head_work(binding)?;
        let Some(agent) = self.store.get_agent_row(&binding.agent_id).ok().flatten() else {
            return Ok(());
        };
        let path = &binding.project_root;
        let Some(project) = agent.project_id.as_deref() else {
            return Ok(());
        };
        if !prefrontal_base::head_workspace::is_private_workspace(
            &self.store,
            &agent.agent_id,
            Path::new(path),
        ) && folder_approval_lost(&self.shared_projects_consumer(), path, project).await
        {
            return Err(folder_refusal(path, &agent.name));
        }
        Ok(())
    }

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
