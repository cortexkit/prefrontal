use super::{invalid, opt_string_param, OpError, SharedStore, Value};
use prefrontal_core_module::projects_consumer::has_implicit_project_id_spelling;
use prefrontal_core_module::sidekick::lanes::{registered_checkout_matches, same_directory};
use prefrontal_core_module::worktree::is_linked_worktree_of;
use prefrontal_core_store::agent_identity_replica::Placement;
use std::path::{Path, PathBuf};

pub(crate) fn resolve_caller_directory(
    params: &Value,
    route_root: Option<&Path>,
    store: &SharedStore,
) -> Option<String> {
    let route_root = route_root?;
    let admitted = opt_string_param(params, "callerDirectory")
        .and_then(|requested| admit(Path::new(&requested), route_root, store));
    Some(
        admitted
            .as_deref()
            .unwrap_or(route_root)
            .to_string_lossy()
            .into_owned(),
    )
}

pub(super) fn validate_create_brief(
    brief: &Value,
    route_root: Option<&Path>,
    store: &SharedStore,
) -> Result<(), OpError> {
    let route_root = route_root
        .ok_or_else(|| invalid("briefValidation needs the call to come from a project checkout, so it knows which repository to check the brief against."))?;
    let admitted = brief
        .get("root")
        .and_then(Value::as_str)
        .map(|root| {
            admit(Path::new(root), route_root, store).ok_or_else(|| {
                invalid("briefValidation.root must be this project's checkout or one of its worktrees. Leave it out to check the brief against the checkout this call came from.")
            })
        })
        .transpose()?;
    let root = admitted.as_deref().unwrap_or(route_root);
    let base = brief.get("base").and_then(Value::as_str).unwrap_or("HEAD");
    let prompt = brief
        .get("prompt")
        .and_then(Value::as_str)
        .unwrap_or_default();
    prefrontal_core_module::validate_worker_brief(root, base, prompt).map_err(|refusal| {
        OpError {
            detail: None,
            code: refusal.code,
            message: refusal.value()["error"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            retry_after_ms: None,
        }
    })?;
    Ok(())
}

fn admit(requested: &Path, route: &Path, store: &SharedStore) -> Option<PathBuf> {
    if !requested.is_absolute() {
        return None;
    }
    let requested = requested.canonicalize().ok()?;
    if !requested.is_dir() {
        return None;
    }
    if same_directory(route, &requested) {
        return Some(requested);
    }
    let snapshot = store.agent_placement_snapshot().ok()??;
    let projects = snapshot
        .projects
        .into_iter()
        .filter(|project| !has_implicit_project_id_spelling(&project.project_id))
        .collect::<Vec<_>>();
    let route = route.canonicalize().ok()?;
    let owner = project_for(&projects, &route)?;
    (project_for(&projects, &requested)?.project_id == owner.project_id).then_some(requested)
}

fn project_for<'a>(projects: &'a [Placement], checkout: &Path) -> Option<&'a Placement> {
    // A checkout registered in its own right belongs to that project even if
    // Git also links it to a checkout registered under a different project.
    let mut exact = projects
        .iter()
        .filter(|project| roots(project).any(|root| same_directory(root, checkout)));
    if let Some(project) = exact.next() {
        return exact.next().is_none().then_some(project);
    }
    let mut linked = projects.iter().filter(|project| {
        roots(project)
            .any(|root| registered_checkout_matches(root, checkout, is_linked_worktree_of))
    });
    let project = linked.next()?;
    linked.next().is_none().then_some(project)
}

fn roots(project: &Placement) -> impl Iterator<Item = &Path> {
    project
        .roots
        .iter()
        .map(Path::new)
        .filter(|root| root.is_absolute())
}
