//! Trusted project roots for Knowhow, ask writes and sidekick routes.

use super::*;

/// Resolve the trusted root for Knowhow and ask writes from records owned by core. Worker
/// routes use their stored task worktree; other routes use the project directory
/// from the head's working root or the sole replica root. The caller's folder is
/// only a fallback when neither record supplies an existing directory.
pub(crate) fn knowhow_route_root(route: &RouteContext, store: &SharedStore) -> Option<PathBuf> {
    if let Some(worktree) = worker_checkout(route, store) {
        let root = PathBuf::from(worktree.path);
        if root.is_absolute() && root.is_dir() {
            return Some(root);
        }
    }

    let caller = route.caller_project_from_stamp_or_unstamped_route();
    if let Some(root) =
        route_project_root(route, store, caller.project_id).filter(|root| root.is_dir())
    {
        return Some(root);
    }

    caller.folder.map(Path::to_path_buf)
}

fn worker_checkout(
    route: &RouteContext,
    store: &SharedStore,
) -> Option<prefrontal_core_module::worktree::TaskWorktree> {
    let session = prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(&route.session);
    let task = store.get_task_by_session(session).ok()??;
    serde_json::from_str(task.worktree_json.as_deref()?).ok()
}

/// Where Knowhow looks for the project's own skills, given the caller's `root`. A worker gets
/// the ones its head sees: those of the checkout that its task was made from. Its own checkout
/// lacks every skill that Git ignores, and holds the others as they were at the task's base.
/// The task's record names that checkout, whatever the layout of the Git folder is. A request
/// that names the worker's own checkout means the same place, so `directory` goes then.
pub(crate) fn knowhow_skill_root(
    route: &RouteContext,
    store: &SharedStore,
    root: PathBuf,
    params: &mut Value,
) -> PathBuf {
    let Some(worktree) = worker_checkout(route, store) else {
        return root;
    };
    let primary = PathBuf::from(&worktree.repo_root);
    let own = Path::new(&worktree.path).canonicalize().ok();
    let named = knowhow::catalog_root(params, Some(&root)).and_then(|it| it.canonicalize().ok());
    if own.is_none() || named != own || !primary.is_absolute() || !primary.is_dir() {
        return root;
    }
    if let Some(params) = params.as_object_mut() {
        params.remove("directory");
    }
    primary
}

pub(crate) fn route_project_root(
    route: &RouteContext,
    store: &AlfonsoCoreStore,
    project_id: Option<&str>,
) -> Option<PathBuf> {
    use prefrontal_base::project_information::working_or_single_root;

    let project_id = project_id.filter(|id| !id.is_empty())?;
    // Only core's head stamp identifies the agent whose working checkout may
    // override the project's registered roots.
    let agent = route.scope.as_ref().and_then(|scope| {
        (scope.kind == subc_protocol::scope::ScopeKind::Head
            && matches!(&scope.owner, subc_protocol::Principal::Reserved { module_id }
                if prefrontal_core::identity::same_module(module_id, PREFRONTAL_MODULE_ID)))
        .then_some(scope.attributes.agent_id.as_deref())
        .flatten()
    });
    let path = if let Some(agent) = agent {
        let (id, _, roots, working_root) = store.agent_project_information(agent).ok()??;
        if id != project_id {
            return None;
        }
        PathBuf::from(working_or_single_root(&roots, working_root.as_deref())?)
    } else {
        let placement = store.project_placement(project_id).ok()??;
        PathBuf::from(working_or_single_root(&placement.roots, None)?)
    };
    path.is_absolute().then_some(path)
}
