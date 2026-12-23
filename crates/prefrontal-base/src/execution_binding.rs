//! Revalidate immutable execution provenance before repository access.
use crate::project_root_guard::root_paths_equal;
use crate::projects_consumer::{
    BindingStatus, ExecutionBinding, ProjectAdmission, ProjectResolveVia, ProjectsConsumer,
};
use crate::worktree::TaskWorktree;
use std::{path::Path, sync::Arc, time::Duration};

mod removal;
pub use removal::{verify_removal, verify_removal_sync, RemovalKind};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindingRefusal {
    pub code: &'static str,
    pub message: String,
}
impl BindingRefusal {
    fn new(code: &'static str) -> Self {
        Self {
            code,
            message: code.into(),
        }
    }
}
impl From<BindingRefusal> for crate::op_error::ManagerOpError {
    fn from(value: BindingRefusal) -> Self {
        Self {
            code: value.code,
            message: value.message,
        }
    }
}

// Admission and drain must interpret checkout identity with the same reader.
fn read_physical_identity(
    root: &str,
) -> Result<(String, crate::projects_consumer::RootIncarnation), String> {
    crate::task_lifecycle::launch_admission::read_checkout_identity(root)
}

pub(crate) fn same_identity(left: &ExecutionBinding, right: &ExecutionBinding) -> bool {
    let ExecutionBinding {
        project_id,
        root,
        incarnation,
        registration_epoch,
        common_dir,
    } = left;
    project_id == &right.project_id
        && root_paths_equal(root, &right.root)
        && incarnation == &right.incarnation
        && registration_epoch == &right.registration_epoch
        && root_paths_equal(common_dir, &right.common_dir)
}

pub fn verify_local(worktree: &TaskWorktree) -> Result<&ExecutionBinding, BindingRefusal> {
    let binding = worktree
        .recorded_execution_binding()
        .ok_or_else(|| BindingRefusal::new("execution_binding_missing"))?;
    if binding.project_id.is_empty()
        || binding.registration_epoch.is_empty()
        || !root_paths_equal(&binding.root, &worktree.repo_root)
    {
        return Err(BindingRefusal::new("execution_binding_unverifiable"));
    }
    for path in std::iter::once(binding.root.as_str()).chain(
        Path::new(&worktree.path)
            .exists()
            .then_some(worktree.path.as_str()),
    ) {
        let canonical = std::fs::canonicalize(path)
            .map_err(|_| BindingRefusal::new("root_identity_unverifiable"))?;
        let canonical = canonical
            .to_str()
            .ok_or_else(|| BindingRefusal::new("root_identity_unverifiable"))?;
        let (common, token) = read_physical_identity(canonical)
            .map_err(|_| BindingRefusal::new("root_identity_unverifiable"))?;
        if binding.incarnation.kind != "token"
            || !root_paths_equal(&common, &binding.common_dir)
            || token != binding.incarnation
        {
            return Err(BindingRefusal::new("root_replaced"));
        }
    }
    Ok(binding)
}

pub fn recheck_local(worktree: &TaskWorktree) -> Result<(), BindingRefusal> {
    if worktree.recorded_execution_binding().is_some() {
        verify_local(worktree).map(|_| ())
    } else {
        crate::task_lifecycle::launch_admission::verify_legacy_worktree_paths(
            &worktree.repo_root,
            &worktree.path,
        )
        .map_err(policy_refusal)
    }
}

fn policy_refusal(message: String) -> BindingRefusal {
    let error = crate::task_lifecycle::launch_admission::manager_error(message);
    BindingRefusal {
        code: error.code,
        message: error.message,
    }
}

async fn verify_legacy(
    consumer: &dyn ProjectsConsumer,
    store: &prefrontal_core_store::AlfonsoCoreStore,
    worktree: &TaskWorktree,
) -> Result<(), BindingRefusal> {
    use crate::task_lifecycle::launch_admission as policy;
    recheck_local(worktree)?;
    let query = std::fs::canonicalize(&worktree.repo_root)
        .map_err(|_| BindingRefusal::new("root_identity_unverifiable"))?
        .to_string_lossy()
        .into_owned();
    let answer = resolve_admission(consumer, &query, None).await?;
    let (project_id, scope) = match answer {
        ProjectAdmission::Resolved {
            project_id,
            scope,
            gone: Some(false),
            via:
                ProjectResolveVia::Registered | ProjectResolveVia::Walk | ProjectResolveVia::Containment,
            ..
        } => (project_id, scope),
        ProjectAdmission::Unavailable { .. } => {
            return Err(BindingRefusal::new("project_identity_unavailable"))
        }
        _ => return Err(BindingRefusal::new("root_identity_unverifiable")),
    };
    if worktree
        .project_id_hint
        .as_ref()
        .is_some_and(|hint| hint != &project_id)
    {
        return Err(BindingRefusal::new("root_not_in_project"));
    }
    let project_scope = policy::legacy_project_scope(consumer, &query, &project_id, &scope)
        .await
        .map_err(policy_refusal)?;
    policy::remember_root_approval_policy(
        store,
        &project_id,
        &project_scope,
        chrono::Utc::now().timestamp_millis(),
    )
    .map_err(|_| BindingRefusal::new("project_identity_unavailable"))?;
    let sticky = policy::root_admission_is_sticky(store, &query, Some(&project_id))
        .map_err(|_| BindingRefusal::new("project_identity_unavailable"))?;
    let root = policy::legacy_single_root(consumer, &query, &project_id, &project_scope, sticky)
        .await
        .map_err(policy_refusal)?;
    if policy::root_admission_is_sticky(store, &root, Some(&project_id))
        .map_err(|_| BindingRefusal::new("project_identity_unavailable"))?
    {
        return Err(BindingRefusal::new("root_identity_unverifiable"));
    }
    recheck_local(worktree)
}

/// Retirement permits draining an existing execution, never renewed worker trust.
pub async fn verify(
    consumer: &dyn ProjectsConsumer,
    store: &prefrontal_core_store::AlfonsoCoreStore,
    worktree: &TaskWorktree,
    allow_retired: bool,
) -> Result<(), BindingRefusal> {
    if worktree.recorded_execution_binding().is_none() {
        return verify_legacy(consumer, store, worktree).await;
    }
    let binding = verify_local(worktree)?;
    let admission = resolve_admission(consumer, &binding.root, Some(binding)).await?;
    match admission {
        ProjectAdmission::Unavailable { .. } => {
            return Err(BindingRefusal::new("project_identity_unavailable"))
        }
        ProjectAdmission::Resolved {
            project_id,
            via,
            gone,
            scope,
            ..
        } => match scope.binding_status.as_ref() {
            Some(BindingStatus::Replaced) => return Err(BindingRefusal::new("root_replaced")),
            Some(BindingStatus::Retired) if allow_retired => {}
            Some(BindingStatus::Retired) => return Err(BindingRefusal::new("binding_retired")),
            Some(BindingStatus::Active)
                if project_id == binding.project_id
                    && gone != Some(true)
                    && matches!(via, ProjectResolveVia::Registered | ProjectResolveVia::Walk) =>
            {
                let record = scope
                    .root_records
                    .iter()
                    .flatten()
                    .find(|record| {
                        root_paths_equal(&record.root, &binding.root)
                            && record.identity
                                == Some(crate::projects_consumer::RootIdentity::Bound)
                            && record.incarnation.as_ref() == Some(&binding.incarnation)
                            && record.registration_epoch.as_ref()
                                == Some(&binding.registration_epoch)
                    })
                    .ok_or_else(|| BindingRefusal::new("execution_binding_unverifiable"))?;
                use crate::task_lifecycle::launch_admission as policy;
                policy::remember_root_approval_policy(
                    store,
                    &project_id,
                    &scope,
                    chrono::Utc::now().timestamp_millis(),
                )
                .map_err(|_| BindingRefusal::new("project_identity_unavailable"))?;
                let sticky =
                    policy::root_admission_is_sticky(store, &binding.root, Some(&project_id))
                        .map_err(|_| BindingRefusal::new("project_identity_unavailable"))?;
                if policy::binding_approval_required(&scope, sticky) && !record.has_bound_approval()
                {
                    return Err(BindingRefusal::new("root_not_approved"));
                }
            }
            _ => return Err(BindingRefusal::new("execution_binding_unverifiable")),
        },
        _ => return Err(BindingRefusal::new("execution_binding_unverifiable")),
    }
    verify_local(worktree)?;
    Ok(())
}

async fn resolve_admission(
    consumer: &dyn ProjectsConsumer,
    root: &str,
    binding: Option<&ExecutionBinding>,
) -> Result<ProjectAdmission, BindingRefusal> {
    let started = tokio::time::Instant::now();
    // Resolving identity is a read: retry one core deadline, not an authority's
    // Unavailable answer. Neither attempt grants trust without a fresh answer.
    for attempt in 1..=2 {
        match tokio::time::timeout(
            Duration::from_secs(3),
            consumer.resolve_admission(root, binding),
        )
        .await
        {
            Ok(answer) => return Ok(answer),
            Err(_) if attempt == 1 => continue,
            Err(_) => {
                return Err(BindingRefusal {
                    code: "project_identity_timeout",
                    message: format!(
                        "resolve_admission: core's Entorhinal read deadline elapsed after {} ms (2 attempts, 3000 ms each)",
                        started.elapsed().as_millis()
                    ),
                });
            }
        }
    }
    unreachable!()
}

/// Synchronous review and cleanup entry points run the same bounded authority
/// request as [`verify`], never a cached approval.
///
/// The request must run on a runtime that outlives the call. The projects
/// consumer caches its registry connection, and that connection's I/O tasks
/// belong to the runtime that dialled it. A runtime built for one call and
/// dropped afterwards would kill those tasks and leave the next caller, sync
/// or async, holding a dead connection.
///
/// On the module's multi-thread runtime (worker or blocking-pool thread) the
/// request runs on that runtime through `block_in_place`, which hands the
/// worker's queued tasks to another thread while this one waits. Without a
/// usable runtime (no runtime, or a current-thread runtime that cannot drive
/// I/O while this thread blocks) it runs on one process-wide retained runtime.
pub fn verify_sync(
    consumer: Arc<dyn ProjectsConsumer>,
    store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
    worktree: &TaskWorktree,
    allow_retired: bool,
) -> Result<(), BindingRefusal> {
    let worktree = worktree.clone();
    let request =
        async move { verify(consumer.as_ref(), store.as_ref(), &worktree, allow_retired).await };
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            return tokio::task::block_in_place(|| handle.block_on(request));
        }
    }
    let Some(runtime) = retained_runtime() else {
        return Err(BindingRefusal::new("project_identity_unavailable"));
    };
    let (reply, answer) = std::sync::mpsc::sync_channel(1);
    runtime.spawn(async move {
        let _ = reply.send(request.await);
    });
    answer
        .recv()
        .unwrap_or_else(|_| Err(BindingRefusal::new("project_identity_unavailable")))
}

/// One multi-thread runtime kept for the life of the process. Its worker
/// drives I/O whenever it is idle, so a connection dialled here keeps working
/// for later callers on any runtime.
fn retained_runtime() -> Option<&'static tokio::runtime::Runtime> {
    static RUNTIME: std::sync::OnceLock<Option<tokio::runtime::Runtime>> =
        std::sync::OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("execution-binding-verify")
                .enable_all()
                .build()
                .ok()
        })
        .as_ref()
}

#[cfg(any(test, feature = "test-support"))]
#[path = "execution_binding_tests.rs"]
pub mod tests;
