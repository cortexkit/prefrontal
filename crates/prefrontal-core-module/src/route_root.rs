//! Trusted project roots for Knowhow, ask writes and sidekick routes.

use super::*;

/// Resolve the trusted root for Knowhow and ask writes from records owned by core. Worker
/// routes use their stored task worktree; other routes use the project directory
/// from the head's working root or the sole replica root. The caller's folder is
/// only a fallback when neither record supplies an existing directory.
pub(crate) fn knowhow_route_root(route: &RouteContext, store: &SharedStore) -> Option<PathBuf> {
    let worker_session =
        prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(&route.session);
    if let Ok(Some(task)) = store.get_task_by_session(worker_session) {
        if let Some(worktree) = task.worktree_json.as_deref().and_then(|json| {
            serde_json::from_str::<prefrontal_core_module::worktree::TaskWorktree>(json).ok()
        }) {
            let root = PathBuf::from(worktree.path);
            if root.is_absolute() && root.is_dir() {
                return Some(root);
            }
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
