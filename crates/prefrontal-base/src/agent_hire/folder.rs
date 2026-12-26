use std::path::{Component, Path, PathBuf};

use prefrontal_core_store::agent_identity_replica::Placement;
use prefrontal_core_store::hire_request::{
    HirePlacement, FOLDER_NOT_ON_THIS_COMPUTER, INVALID_START_FOLDER, PLACEMENT_ROOT_CHANGED,
};
use prefrontal_core_store::AlfonsoCoreStore;

use super::{HireCheckFailure, HireChecks};
use HireCheckFailure::{Refused, Unavailable};

/// Neither the stored copy of the projects nor a fresh read has the hire's project.
pub(super) const PROJECT_UNKNOWN: &str = "project_unknown";

/// The stored copy of the projects follows a change a moment later, so a hire that comes
/// right after its project was made reads the projects itself.
pub(super) async fn know_project(
    store: &AlfonsoCoreStore,
    checks: &dyn HireChecks,
    project: &str,
) -> Result<(), HireCheckFailure> {
    if project_is_stored(store, project)? {
        return Ok(());
    }
    checks.read_projects().await?;
    if project_is_stored(store, project)? {
        Ok(())
    } else {
        Err(Refused(PROJECT_UNKNOWN))
    }
}

fn project_is_stored(store: &AlfonsoCoreStore, project: &str) -> Result<bool, HireCheckFailure> {
    let placement = store.agent_placement_snapshot().map_err(|error| {
        tracing::warn!(%error, "could not read project placement for hire");
        Unavailable
    })?;
    Ok(placement.is_some_and(|placement| {
        placement
            .projects
            .iter()
            .any(|stored| stored.project_id == project)
    }))
}

pub fn for_proposal(
    store: &AlfonsoCoreStore,
    proposer: &str,
    target: &HirePlacement,
    named: Option<&str>,
) -> Result<Option<String>, HireCheckFailure> {
    let Some(project_id) = target.project_id() else {
        return if named.is_some() {
            Err(Refused(INVALID_START_FOLDER))
        } else {
            Ok(None)
        };
    };
    // The proposer's private folder belongs to that agent, not the new hire.
    if named.is_none()
        && store.project_is_rootless(project_id).map_err(|error| {
            tracing::warn!(%error, "could not read project placement for hire proposal");
            Unavailable
        })?
    {
        return Ok(None);
    }
    let working_root = if named.is_none() {
        store
            .agent_project_information(proposer)
            .map_err(|error| {
                tracing::warn!(%error, "could not read the hire proposer's working folder");
                Unavailable
            })?
            .and_then(|(project, _, _, root)| (project == project_id).then_some(root).flatten())
    } else {
        None
    };
    let selected = named.or(working_root.as_deref());
    project_folder(store, target, selected, false)
        .map_err(|error| match error {
            Refused(FOLDER_NOT_ON_THIS_COMPUTER) if selected.is_some() => {
                Refused(INVALID_START_FOLDER)
            }
            Refused(FOLDER_NOT_ON_THIS_COMPUTER) => Refused("folder_missing"),
            other => other,
        })
        .map(|folder| (!folder.is_empty()).then_some(folder))
}

pub(super) fn project_folder(
    store: &AlfonsoCoreStore,
    target: &HirePlacement,
    selected: Option<&str>,
    frozen: bool,
) -> Result<String, HireCheckFailure> {
    let missing = Refused(match selected {
        Some(_) if frozen => PLACEMENT_ROOT_CHANGED,
        Some(_) => INVALID_START_FOLDER,
        None => "folder_missing",
    });
    let placement = store
        .agent_placement_snapshot()
        .map_err(|error| {
            tracing::warn!(%error, "could not read project placement for hire");
            Unavailable
        })?
        .and_then(|snapshot| {
            snapshot
                .projects
                .into_iter()
                .find(|p| Some(p.project_id.as_str()) == target.project_id())
        })
        .ok_or(missing)?;
    if let Some(selected) = selected {
        let root = matching_project_root(&placement, selected).ok_or_else(|| {
            if !frozen && !placement.is_rootless() && Path::new(selected).is_absolute() {
                Refused(FOLDER_NOT_ON_THIS_COMPUTER)
            } else {
                missing
            }
        })?;
        // Use the project placement snapshot's spelling for new selections.
        // On approval, keep the exact folder shown on the card.
        return Ok(if frozen { selected } else { root }.to_owned());
    }
    if placement.is_rootless() {
        // The private workspace path depends on the agent ID assigned at creation.
        return Ok(String::new());
    }
    placement
        .roots
        .into_iter()
        .next()
        .ok_or(Refused(FOLDER_NOT_ON_THIS_COMPUTER))
}

pub fn matching_project_root<'a>(placement: &'a Placement, folder: &str) -> Option<&'a str> {
    if placement.is_rootless() {
        return None;
    }
    let folder = normalized_absolute(folder)?;
    placement.roots.iter().find_map(|root| {
        let normalized = normalized_absolute(root)?;
        prefrontal_process::paths_equal(&normalized, &folder).then_some(root.as_str())
    })
}

fn normalized_absolute(path: &str) -> Option<PathBuf> {
    let path = Path::new(path);
    if !path.is_absolute() {
        return None;
    }
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => (),
            Component::ParentDir => {
                result.pop();
            }
            other => result.push(other.as_os_str()),
        }
    }
    Some(result)
}
