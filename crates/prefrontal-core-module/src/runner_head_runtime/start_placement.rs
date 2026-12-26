use std::path::Path;

use prefrontal_core_store::agent_registry::{AgentRole, AgentRow};
use prefrontal_core_store::CoreStoreError;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{refuse, ManagerRuntime};

pub(super) fn hire_unfinished() -> ErrorBody {
    refuse(
        "hire_unfinished",
        "This Fonso's hire hasn't finished setting up, so it can't be started on its own; the hire starts it when it finishes.",
    )
}

fn placement_root_changed() -> ErrorBody {
    refuse(
        "placement_root_changed",
        "The folder this hire was placed in has changed since the hire began. Start the hire again so it uses the current folder.",
    )
}

fn store_error(error: CoreStoreError) -> ErrorBody {
    refuse("runner_head_store", error.to_string())
}

impl ManagerRuntime {
    /// Validate the ceremony before any residence or runner changes. Returns the
    /// frozen folder when the launch must stay bound to the hire's placement.
    pub(super) async fn admit_head_start(
        &self,
        agent: &AgentRow,
        requested_root: Option<&str>,
        hire_key: Option<&str>,
    ) -> Result<Option<String>, ErrorBody> {
        let project_id = agent.project_id.as_deref();
        if hire_key.is_none()
            && self
                .store
                .runner_head_has_unfinished_hire(
                    &agent.agent_id,
                    project_id.filter(|_| agent.role == AgentRole::Head),
                )
                .map_err(store_error)?
        {
            return Err(hire_unfinished());
        }
        if !agent.role.is_fonso() {
            return Err(refuse(
                "runner_head_not_head",
                "runner_head.start only starts heads; this agent isn't a head.",
            ));
        }
        if agent.role == AgentRole::Head && hire_key.is_none() {
            return Ok(None);
        }
        let bound = self
            .store
            .runner_head_hire_start_folder(&agent.agent_id, hire_key)
            .map_err(store_error)?;
        let bound = match bound {
            Some(bound) => bound,
            // The hire was recorded on the computer it ran on. A Fonso that moved
            // here has only the folder its move placed it in.
            None if hire_key.is_none() => self
                .store
                .runner_head_binding(&agent.agent_id)
                .map_err(store_error)?
                .map(|binding| binding.project_root)
                .ok_or_else(hire_unfinished)?,
            None => return Err(hire_unfinished()),
        };
        let rootless = bound.is_empty() && matches!(agent.role, AgentRole::Head | AgentRole::Hiree);
        if rootless {
            match project_id {
                Some(project_id)
                    if self
                        .store
                        .project_is_rootless(project_id)
                        .map_err(store_error)? => {}
                _ => return Err(placement_root_changed()),
            }
        } else if requested_root.is_some_and(|root| root != bound) {
            return Err(placement_root_changed());
        }
        if agent.role == AgentRole::WorkspaceHead {
            let workspace_id = agent
                .workspace_id
                .as_deref()
                .ok_or_else(workspace_root_unset)?;
            return self
                .approved_workspace_start_root(workspace_id, Some(&bound))
                .await
                .map(Some);
        }

        if agent.role == AgentRole::Hiree
            && self
                .store
                .agent_hire_metadata(&agent.agent_id)
                .map_err(store_error)?
                .supervisor_agent_id
                .is_none()
        {
            return Err(refuse(
                "project_has_no_head",
                "This hire's project has no head Fonso to report to. Give the project a head first.",
            ));
        }
        if rootless {
            return Ok(None);
        }
        let matches = self
            .store
            .agent_placement_snapshot()
            .map_err(store_error)?
            .is_some_and(|snapshot| {
                snapshot.projects.iter().any(|placement| {
                    Some(placement.project_id.as_str()) == project_id
                        && prefrontal_base::agent_hire::folder::matching_project_root(
                            placement, &bound,
                        )
                        .is_some()
                })
            });
        if !matches {
            return Err(placement_root_changed());
        }
        Ok(Some(bound))
    }

    /// Read and validate a workspace's current launch folder on this computer.
    pub async fn approved_workspace_start_root(
        &self,
        workspace_id: &str,
        bound: Option<&str>,
    ) -> Result<String, ErrorBody> {
        let reply = self
            .assertion_identity_relay()
            .call("enumerate", json!({"workspaceId": workspace_id}))
            .await
            .map_err(|_| workspace_root_unavailable())?;
        workspace_start_root(reply, workspace_id, bound)
    }
}

fn workspace_root_unset() -> ErrorBody {
    refuse(
        "workspace_root_unset",
        "This workspace has no root folder on this computer. The person sets it with `ck workspaces root` or in the desktop app.",
    )
}

fn workspace_root_unavailable() -> ErrorBody {
    refuse(
        "project_identity_unavailable",
        "Prefrontal couldn't read the workspace's folder from Entorhinal just now. Try again in a moment.",
    )
}

fn workspace_start_root(
    reply: Value,
    workspace_id: &str,
    bound: Option<&str>,
) -> Result<String, ErrorBody> {
    #[derive(Deserialize)]
    struct Enumerate {
        workspaces: Vec<Workspace>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Workspace {
        workspace_id: String,
        root: Option<String>,
        approval: Option<Approval>,
    }
    #[derive(Deserialize)]
    struct Approval {
        state: String,
    }

    // The local copy of Entorhinal's project placement doesn't store approval
    // for workspace roots. Check the current reply for this workspace directly.
    let reply: Enumerate =
        serde_json::from_value(reply).map_err(|_| workspace_root_unavailable())?;
    let workspace = reply
        .workspaces
        .into_iter()
        .find(|workspace| workspace.workspace_id == workspace_id)
        .ok_or_else(workspace_root_unset)?;
    let root = workspace
        .root
        .filter(|root| !root.trim().is_empty())
        .ok_or_else(workspace_root_unset)?;
    if bound.is_some_and(|bound| bound != root) {
        return Err(placement_root_changed());
    }
    if !workspace
        .approval
        .is_some_and(|approval| approval.state == "approved")
    {
        return Err(refuse(
            "workspace_root_not_approved",
            "This workspace's root folder isn't approved on this computer yet. The person approves it with `ck workspaces approve` or in the desktop app.",
        ));
    }
    let path = Path::new(&root);
    if !path.is_absolute() || !path.is_dir() {
        return Err(refuse(
            "workspace_root_not_on_this_computer",
            "This workspace's root folder doesn't exist on this computer, so a C-level Fonso can't start here.",
        ));
    }
    Ok(root)
}
