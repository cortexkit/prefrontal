use std::io;
use std::path::{Component, Path};

use prefrontal_core_store::agent_registry::{AgentRole, AgentRow};
use prefrontal_core_store::AlfonsoCoreStore;

pub struct RootlessWorkspace {
    pub project_id: String,
    pub path: String,
}

fn workspace_components(agent_id: &str) -> Option<[&Path; 3]> {
    let agent_id = Path::new(agent_id);
    matches!((agent_id.components().next(), agent_id.file_name()),
        (Some(Component::Normal(component)), Some(name)) if component == agent_id.as_os_str() && name == component)
        .then_some([Path::new("agents"), agent_id, Path::new("workspace")])
}

/// Recognize a bound private workspace without creating it or using a replica
/// that may now list a project folder for the same Fonso.
pub fn is_private_workspace(store: &AlfonsoCoreStore, agent_id: &str, path: &Path) -> bool {
    workspace_components(agent_id)
        .zip(store.module_data_dir().ok().flatten())
        .is_some_and(|(components, mut workspace)| {
            workspace.extend(components);
            workspace == path
        })
}

/// A Fonso in a rootless project works in module-owned state, not in an Entorhinal checkout.
/// Local roots missing from the replica do not make a project rootless.
pub fn for_rootless_fonso(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
) -> io::Result<Option<RootlessWorkspace>> {
    let Some(project_id) = agent.project_id.as_ref().filter(|_| {
        matches!(agent.role, AgentRole::Head | AgentRole::Hiree) && agent.terminal.is_none()
    }) else {
        return Ok(None);
    };
    if !store
        .project_is_rootless(project_id)
        .map_err(io::Error::other)?
    {
        return Ok(None);
    }
    let path = create_private_workspace(store, &agent.agent_id)?;
    Ok(Some(RootlessWorkspace {
        project_id: project_id.clone(),
        path,
    }))
}

/// A restored head without a project folder must not create anything at its old path.
pub fn create_private_workspace(store: &AlfonsoCoreStore, agent: &str) -> io::Result<String> {
    let Some(components) = workspace_components(agent) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid agent ID for private workspace",
        ));
    };
    let mut path = store
        .module_data_dir()
        .map_err(io::Error::other)?
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "module data directory is unavailable",
            )
        })?;
    // Check each module-owned component; do not follow a symlink out of agents/.
    for component in components {
        path.push(component);
        crate::private_state::create_private_dir(&path)?;
    }
    path.into_os_string().into_string().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "private workspace path is not UTF-8",
        )
    })
}
