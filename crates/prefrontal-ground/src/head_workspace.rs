use std::io;
use std::path::{Component, Path};

use prefrontal_core_store::agent_registry::{AgentRole, AgentRow};
use prefrontal_core_store::AlfonsoCoreStore;

pub struct RootlessWorkspace {
    pub project_id: String,
    pub path: String,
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
    let agent_id = Path::new(&agent.agent_id);
    if !matches!((agent_id.components().next(), agent_id.file_name()),
        (Some(Component::Normal(component)), Some(name)) if component == agent_id.as_os_str() && name == component)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid agent ID for private workspace",
        ));
    }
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
    for component in [Path::new("agents"), agent_id, Path::new("workspace")] {
        path.push(component);
        crate::private_state::create_private_dir(&path)?;
    }
    let path = path.into_os_string().into_string().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "private workspace path is not UTF-8",
        )
    })?;
    Ok(Some(RootlessWorkspace {
        project_id: project_id.clone(),
        path,
    }))
}
