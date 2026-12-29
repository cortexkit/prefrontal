//! Source-root admission before task planning, adoption, or host effects.
pub use crate::git_policy::execution_root::{
    binding_container, foreign_root_refusal, refusal, verify_git_identity,
};
use crate::project_root_guard::root_paths_equal;
use crate::projects_consumer::{
    BindingStatus, ExecutionBinding, ProjectAdmission, ProjectResolveVia, ProjectRootRecord,
    ProjectScope, RootIdentity, RootIncarnation, SharedProjectsConsumer,
};
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use prefrontal_process::{path_starts_with, paths_equal};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Require operator approval for repositories in projects that have enabled multiple roots.
/// Callers must still verify saved clone identities and consult the project registry;
/// skipping approval must not reuse an expired binding or bypass a registry outage.
pub fn binding_approval_required(scope: &ProjectScope, sticky: bool) -> bool {
    sticky || scope.is_multi_root()
}

pub fn root_admission_is_sticky(
    store: &AlfonsoCoreStore,
    root: &str,
    project: Option<&str>,
) -> Result<bool, String> {
    let canonical = registry_path(root).ok();
    let root = canonical.as_ref().and_then(|p| p.to_str()).unwrap_or(root);
    let mut keys = vec![
        format!("root_admission_required:root:{root}"),
        format!("worktree_pool_disabled:root:{root}"),
    ];
    if let Some(project) = project {
        keys.push(format!("root_admission_required:project:{project}"));
        keys.push(format!("worktree_pool_disabled:project:{project}"));
    }
    for key in keys {
        if store
            .load_module_config(&key)
            .map_err(|e| e.to_string())?
            .is_some()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Remember when the project registry (Entorhinal) reports multiple roots, so removing a root cannot
/// silently restore the single-root approval exemption.
pub fn remember_root_approval_policy(
    store: &AlfonsoCoreStore,
    project_id: &str,
    scope: &ProjectScope,
    now: i64,
) -> Result<(), String> {
    if scope.is_multi_root() {
        let mut keys = BTreeSet::from([format!("root_admission_required:project:{project_id}")]);
        keys.extend(
            scope
                .roots
                .iter()
                .chain(scope.root_records.iter().flatten().map(|r| &r.root))
                .map(|root| format!("root_admission_required:root:{root}")),
        );
        store
            .remember_root_approval_markers(&keys, now)
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Whether readiness prepares a new start or continues an admitted execution.
#[derive(Clone, Copy)]
pub enum WorktreeReadinessMode {
    NewStart,
    ExistingWorker,
}

#[derive(Debug, Clone)]
pub struct Admission {
    pub source: String,
    pub registered_root: String,
    pub project_id: String,
    pub binding: Option<ExecutionBinding>,
    pub gated: bool,
}

pub fn manager_error(message: impl Into<String>) -> crate::op_error::ManagerOpError {
    let message = message.into();
    // Launch admission's own refusal codes. A refusal Entorhinal gave the
    // worktree attachment keeps its code too; those codes are listed once,
    // with the attach call ([`crate::projects_consumer::ATTACHMENT_REFUSAL_CODES`]).
    const CODES: &[&str] = &[
        "project_folder_changing",
        "project_identity_unavailable",
        "root_not_in_project",
        "root_not_approved",
        "root_identity_unverifiable",
        "root_replaced",
        "execution_binding_unverifiable",
        "nested_launch_explicit_root",
        "target_root_on_non_worktree_agent",
        "adoption_root_mismatch",
        "container_outside_pool_root",
    ];
    let prefix = message.split(':').next().unwrap_or_default();
    let code = CODES
        .iter()
        .chain(crate::projects_consumer::ATTACHMENT_REFUSAL_CODES)
        .copied()
        .find(|code| *code == prefix)
        .unwrap_or("invalid_request");
    crate::op_error::ManagerOpError { code, message }
}

/// The canonical path in the spelling that the project registry uses and accepts. On Windows
/// `std::fs::canonicalize` alone gives the `\\?\` form, which the registry refuses and which
/// equals none of its roots.
fn registry_path(path: impl AsRef<Path>) -> Result<PathBuf, String> {
    cortexkit_paths::ProjectRootId::from_path(path)
        .map(cortexkit_paths::ProjectRootId::into_path_buf)
        .map_err(|e| e.to_string())
}

fn canonical(path: &str) -> Result<String, String> {
    registry_path(path)
        .map(|p| p.to_string_lossy().into_owned())
        .map_err(|_| refusal("root_identity_unverifiable", path, "unknown", "unknown"))
}

/// Discover the checkout boundary without executing repository configuration.
pub fn checkout(path: &str) -> Result<(PathBuf, PathBuf), String> {
    let path = std::fs::canonicalize(path).map_err(|e| e.to_string())?;
    for top in path.ancestors() {
        let dotgit = top.join(".git");
        if dotgit.is_dir() {
            return Ok((
                top.to_owned(),
                std::fs::canonicalize(dotgit).map_err(|e| e.to_string())?,
            ));
        }
        if dotgit.is_file() {
            let pointer = std::fs::read_to_string(dotgit).map_err(|e| e.to_string())?;
            let admin = pointer
                .trim()
                .strip_prefix("gitdir: ")
                .ok_or("invalid gitdir")?;
            let admin = std::fs::canonicalize(top.join(admin)).map_err(|e| e.to_string())?;
            // Submodules and separate-git-dir checkouts use their admin directory
            // directly; only linked worktrees need a commondir indirection.
            let common = match std::fs::read_to_string(admin.join("commondir")) {
                Ok(common) => {
                    std::fs::canonicalize(admin.join(common.trim())).map_err(|e| e.to_string())?
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    // A gitdir file marks linked-worktree administration, where
                    // a missing commondir is damage rather than an optional file.
                    if admin
                        .join("gitdir")
                        .try_exists()
                        .map_err(|e| e.to_string())?
                    {
                        return Err("linked worktree admin is missing commondir".into());
                    }
                    admin
                }
                Err(error) => return Err(error.to_string()),
            };
            return Ok((top.to_owned(), common));
        }
    }
    Err("no checkout boundary".into())
}

pub async fn legacy_project_scope(
    consumer: &dyn crate::projects_consumer::ProjectsConsumer,
    query: &str,
    project_id: &str,
    scope: &ProjectScope,
) -> Result<ProjectScope, String> {
    if scope.source_root.is_none() && (scope.root_records.is_some() || !scope.roots.is_empty()) {
        return Ok(scope.clone());
    }
    let enumeration = tokio::time::timeout(Duration::from_secs(3), consumer.enumerate())
        .await
        .map_err(|_| {
            refusal(
                "project_identity_unavailable",
                query,
                "legacy enumeration unavailable",
                "unknown",
            )
        })?
        .map_err(|_| {
            refusal(
                "project_identity_unavailable",
                query,
                "legacy enumeration unavailable",
                "unknown",
            )
        })?;
    let project = enumeration
        .projects
        .into_iter()
        .find(|p| p.project_id == project_id && !p.implicit)
        .ok_or_else(|| {
            refusal(
                "root_identity_unverifiable",
                query,
                "project not enumerated",
                "unknown",
            )
        })?;
    Ok(ProjectScope {
        roots: project.roots,
        root_records: project.root_records,
        ..Default::default()
    })
}

/// Legacy replies may omit clone metadata, but only a currently registered,
/// unmarked single-root project retains the pre-multi-root behavior.
pub async fn legacy_single_root(
    consumer: &dyn crate::projects_consumer::ProjectsConsumer,
    query: &str,
    project_id: &str,
    scope: &ProjectScope,
    require_bound: bool,
) -> Result<String, String> {
    if binding_approval_required(scope, require_bound) {
        return Err(format!(
            "root_identity_unverifiable: root {query}; binding=legacy reply for gated project; approval=unknown. This work has no recorded root binding (it started before bindings were recorded, or Entorhinal answered without root records), and this project requires one, so its Git work is refused. Approving the root doesn't change that; run the work as a new task once Entorhinal answers with root records."
        ));
    }
    let project_scope = legacy_project_scope(consumer, query, project_id, scope).await?;
    let roots = project_scope
        .root_records
        .as_ref()
        .map(|records| records.iter().map(|r| r.root.clone()).collect::<Vec<_>>())
        .unwrap_or(project_scope.roots);
    if roots.len() != 1 {
        return Err(format!(
            "root_identity_unverifiable: root {query}; binding=legacy reply for multi-root project; approval=unknown. Entorhinal answered without root records and the project has more than one root, so prefrontal can't tell which root this is. Retry once Entorhinal answers with root records."
        ));
    }
    let registered = canonical(&roots[0])?;
    let query = canonical(query)?;
    match checkout(&registered) {
        Ok((top, _)) if !paths_equal(&top, Path::new(&registered)) => {
            return Err(refusal(
                "root_not_in_project",
                &registered,
                "registered subfolder",
                "unknown",
            ))
        }
        Err(error) if error != "no checkout boundary" => {
            return Err(refusal(
                "root_identity_unverifiable",
                &registered,
                "checkout unavailable",
                "unknown",
            ))
        }
        _ => {}
    }
    if !root_paths_equal(&query, &registered) {
        match (checkout(&registered), checkout(&query)) {
            (Ok((_, registered_common)), Ok((_, query_common)))
                if paths_equal(&registered_common, &query_common) => {}
            (Err(a), Err(b))
                if a == "no checkout boundary"
                    && b == a
                    && path_starts_with(Path::new(&query), Path::new(&registered)) => {}
            _ => {
                return Err(refusal(
                    "root_not_in_project",
                    &query,
                    "different repository",
                    "unknown",
                ))
            }
        }
    }
    Ok(registered)
}

/// Legacy executions have no historical token to compare. Still refuse broken
/// worktree administration or a live worktree pointing into another repository.
pub fn verify_legacy_worktree_paths(repo_root: &str, worktree_path: &str) -> Result<(), String> {
    verify_legacy_checkout_paths(repo_root, worktree_path, false)
}

pub fn verify_legacy_checkout_paths(
    repo_root: &str,
    worktree_path: &str,
    require_linked_checkout: bool,
) -> Result<(), String> {
    let repo = canonical(repo_root)?;
    let (top, common) = checkout(&repo).map_err(|_| {
        refusal(
            "root_identity_unverifiable",
            &repo,
            "checkout unavailable",
            "unknown",
        )
    })?;
    if !paths_equal(&top, Path::new(&repo)) {
        return Err(refusal(
            "root_identity_unverifiable",
            &repo,
            "repository ancestor differs",
            "unknown",
        ));
    }
    if require_linked_checkout || Path::new(worktree_path).exists() {
        let (worker_top, worker_common) = checkout(worktree_path).map_err(|_| {
            refusal(
                "root_identity_unverifiable",
                worktree_path,
                "worktree admin unavailable",
                "unknown",
            )
        })?;
        if !paths_equal(&worker_common, &common) {
            return Err(refusal(
                "root_replaced",
                worktree_path,
                "worktree common directory differs",
                "unknown",
            ));
        }
        if require_linked_checkout
            && (!paths_equal(&worker_top, Path::new(worktree_path))
                || paths_equal(&worker_top, &top)
                || !worker_top
                    .join(".git")
                    .symlink_metadata()
                    .is_ok_and(|m| m.is_file()))
        {
            return Err(
                "root_identity_unverifiable: recorded path is not a linked checkout".into(),
            );
        }
    }
    Ok(())
}

/// Read a checkout top-level's canonical common directory and incarnation token.
/// Filesystem-only: no repository configuration is executed and no metadata is repaired.
pub fn read_checkout_identity(root: &str) -> Result<(String, RootIncarnation), String> {
    let (top, common) = checkout(root)
        .map_err(|error| refusal("root_identity_unverifiable", root, &error, "unknown"))?;
    if !paths_equal(&top, Path::new(root)) {
        return Err(refusal(
            "root_not_in_project",
            root,
            "repository ancestor differs",
            "unknown",
        ));
    }
    let token =
        std::fs::read_to_string(common.join("cortexkit-root-incarnation")).map_err(|_| {
            refusal(
                "root_identity_unverifiable",
                root,
                "missing token",
                "unknown",
            )
        })?;
    let token = token.strip_suffix('\n').unwrap_or(&token);
    if token.len() != 64
        || !token
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(refusal(
            "root_identity_unverifiable",
            root,
            "malformed token",
            "unknown",
        ));
    }
    Ok((
        common.to_string_lossy().into_owned(),
        RootIncarnation {
            kind: "token".into(),
            value: token.into(),
        },
    ))
}

fn local_binding(
    project: &str,
    root: &str,
    incarnation: &RootIncarnation,
    epoch: &str,
) -> Result<ExecutionBinding, String> {
    let (common_dir, local) = read_checkout_identity(root)?;
    if incarnation != &local {
        return Err(refusal("root_replaced", root, "replaced", "unknown"));
    }
    Ok(ExecutionBinding {
        project_id: project.into(),
        root: root.into(),
        incarnation: incarnation.clone(),
        registration_epoch: epoch.into(),
        common_dir,
    })
}

async fn resolve(
    consumer: &SharedProjectsConsumer,
    root: &str,
    binding: Option<&ExecutionBinding>,
) -> Result<ProjectAdmission, String> {
    match tokio::time::timeout(
        Duration::from_secs(3),
        consumer.resolve_admission(root, binding),
    )
    .await
    {
        Ok(answer @ ProjectAdmission::Resolved { .. }) => Ok(answer),
        Ok(ProjectAdmission::NotAProject { .. }) => {
            Err(refusal("root_not_in_project", root, "absent", "unknown"))
        }
        _ => Err(refusal(
            "project_identity_unavailable",
            root,
            "unknown",
            "unknown",
        )),
    }
}

pub fn require_root_record_approval<'a>(
    root: &str,
    record: Option<&'a ProjectRootRecord>,
) -> Result<&'a ProjectRootRecord, String> {
    let Some(record) = record.filter(|record| record.approval.is_some()) else {
        return Err(refusal(
            "project_identity_unavailable",
            root,
            "unknown",
            "unknown",
        ));
    };
    if !record.has_bound_approval() {
        let identity = match record.identity.as_ref() {
            Some(RootIdentity::Bound) => "bound",
            Some(RootIdentity::Unbound) => "unbound",
            Some(RootIdentity::Unverifiable) => "unverifiable",
            Some(RootIdentity::Replaced) => "replaced",
            Some(RootIdentity::Retired) => "retired",
            _ => "unknown",
        };
        return Err(refusal(
            "root_not_approved",
            root,
            identity,
            &record.approval.as_ref().unwrap().state,
        ));
    }
    Ok(record)
}

/// Check the registered source of a folder without changing the execution layout.
pub async fn require_folder_approval(
    consumer: &SharedProjectsConsumer,
    directory: &str,
    expected_project: Option<&str>,
    exact_root: bool,
) -> Result<String, String> {
    if let Some(project) = expected_project {
        admit_folder_change(consumer, project, directory)?;
    }
    let query = canonical(directory)?;
    let ProjectAdmission::Resolved {
        project_id,
        scope,
        via,
        gone,
        ..
    } = resolve(consumer, &query, None).await?
    else {
        unreachable!()
    };
    if !matches!(
        via,
        ProjectResolveVia::Registered | ProjectResolveVia::Walk | ProjectResolveVia::Containment
    ) || gone == Some(true)
    {
        return Err(refusal("root_not_in_project", &query, "absent", "unknown"));
    }
    if let Some(expected) = expected_project.filter(|expected| *expected != project_id) {
        return Err(foreign_root_refusal(&query, &project_id, expected));
    }
    admit_folder_change(consumer, &project_id, &query)?;
    if gone.is_none() {
        return Err(refusal(
            "project_identity_unavailable",
            &query,
            "unknown",
            "unknown",
        ));
    }
    let root = folder_approval_root(&scope, &query).to_owned();
    let scope = if let Some(source) = scope.source_root {
        let source_query = canonical(&source)?;
        let ProjectAdmission::Resolved {
            project_id: owner,
            scope,
            via,
            gone,
            ..
        } = resolve(consumer, &source_query, None).await?
        else {
            unreachable!()
        };
        if owner != project_id
            || !matches!(via, ProjectResolveVia::Registered | ProjectResolveVia::Walk)
            || gone != Some(false)
        {
            return Err(refusal(
                "project_identity_unavailable",
                &source,
                "unknown",
                "unknown",
            ));
        }
        scope
    } else {
        scope
    };
    if exact_root && !paths_equal(Path::new(&root), Path::new(&query)) {
        return Err(refusal(
            "root_not_in_project",
            &query,
            "not a registered root",
            "unknown",
        ));
    }
    require_root_record_approval(&root, folder_root_record(&scope, &root))?;
    Ok(project_id)
}

fn admit_folder_change(
    consumer: &SharedProjectsConsumer,
    project: &str,
    path: &str,
) -> Result<(), String> {
    if let Some(store) = consumer.launch_store() {
        if store
            .project_folder_is_held(project, path)
            .map_err(|error| error.to_string())?
        {
            return Err(format!(
                "project_folder_changing: {}",
                prefrontal_core::causes::refusals::projects::PROJECT_FOLDER_CHANGING_TEXT
            ));
        }
    }
    Ok(())
}

fn folder_approval_root<'a>(scope: &'a ProjectScope, query: &'a str) -> &'a str {
    scope
        .source_root
        .as_deref()
        .or(scope.matched_root.as_deref())
        .unwrap_or(query)
}

fn folder_root_record<'a>(scope: &'a ProjectScope, root: &str) -> Option<&'a ProjectRootRecord> {
    scope
        .root_records
        .as_ref()?
        .iter()
        .find(|record| root_paths_equal(&record.root, root))
}

/// A running head needs no new proof of approval to receive a message. Hold it
/// only when a live resolve positively says its folder is no longer approved.
pub async fn folder_approval_lost(
    consumer: &SharedProjectsConsumer,
    directory: &str,
    expected_project: &str,
) -> bool {
    consumer
        .check_head_delivery(directory, |answer| {
            decide_folder_approval(answer, directory, expected_project)
        })
        .await
}

fn decide_folder_approval(
    answer: ProjectAdmission,
    directory: &str,
    expected_project: &str,
) -> Option<bool> {
    match answer {
        ProjectAdmission::NotAProject { gone } => (gone == Some(false)).then_some(true),
        ProjectAdmission::Resolved {
            project_id,
            scope,
            gone,
            ..
        } => {
            let query = scope.canonical_root.as_deref().unwrap_or(directory);
            let root = folder_approval_root(&scope, query);
            let record = folder_root_record(&scope, query);
            if let Some(record) = record {
                match record.identity {
                    // The registry marks approvals unapproved when it cannot read the disk.
                    Some(RootIdentity::Unverifiable) => return None,
                    Some(RootIdentity::Replaced | RootIdentity::Unbound) => return Some(true),
                    _ => {}
                }
                if record
                    .approval
                    .as_ref()
                    .is_some_and(|approval| approval.state == "unapproved")
                {
                    return Some(true);
                }
            }
            if gone != Some(false) {
                return None;
            }
            if project_id != expected_project || !root_paths_equal(root, query) {
                return Some(true);
            }
            record
                .and_then(|record| record.approval.as_ref())
                .filter(|approval| approval.state == "approved")
                .map(|_| false)
        }
        ProjectAdmission::Unavailable { .. } => None,
    }
}

pub async fn admit(
    consumer: &SharedProjectsConsumer,
    directory: &str,
    target: Option<&str>,
    eligible: bool,
    nested: bool,
    inherited: Option<&ExecutionBinding>,
    require_bound: bool,
) -> Result<Option<Admission>, String> {
    admit_with_policy(
        consumer,
        directory,
        target,
        eligible,
        nested,
        inherited,
        require_bound,
        AdmissionPurpose::Launch,
    )
    .await
}

pub async fn recheck_admission(
    consumer: &SharedProjectsConsumer,
    directory: &str,
    target: Option<&str>,
    eligible: bool,
    nested: bool,
    inherited: Option<&ExecutionBinding>,
    require_bound: bool,
    mode: WorktreeReadinessMode,
) -> Result<Option<Admission>, String> {
    admit_with_policy(
        consumer,
        directory,
        target,
        eligible,
        nested,
        inherited,
        require_bound,
        AdmissionPurpose::Recheck(mode),
    )
    .await
}

enum AdmissionPurpose {
    Launch,
    Recheck(WorktreeReadinessMode),
}

async fn admit_with_policy(
    consumer: &SharedProjectsConsumer,
    directory: &str,
    target: Option<&str>,
    eligible: bool,
    nested: bool,
    inherited: Option<&ExecutionBinding>,
    require_bound: bool,
    purpose: AdmissionPurpose,
) -> Result<Option<Admission>, String> {
    let new_work = matches!(purpose, AdmissionPurpose::Launch);
    if let Some(binding) = inherited.filter(|_| new_work) {
        admit_folder_change(consumer, &binding.project_id, target.unwrap_or(directory))?;
    }
    if target.is_some() && (!eligible || nested) {
        return Err(refusal(
            if nested {
                "nested_launch_explicit_root"
            } else {
                "target_root_on_non_worktree_agent"
            },
            target.unwrap(),
            "not admitted",
            "unknown",
        ));
    }
    if !eligible {
        if new_work {
            require_folder_approval(consumer, directory, None, false).await?;
        }
        return Ok(None);
    }
    let directory = canonical(directory)?;
    let query = target
        .map(canonical)
        .transpose()?
        .unwrap_or_else(|| directory.clone());
    let ProjectAdmission::Resolved {
        project_id,
        via,
        gone,
        mut scope,
        ..
    } = resolve(consumer, &query, inherited).await?
    else {
        unreachable!()
    };
    if new_work {
        admit_folder_change(consumer, &project_id, &query)?;
        if let Some(source) = scope.source_root.as_deref() {
            admit_folder_change(consumer, &project_id, source)?;
        }
    }
    if new_work && gone.is_none() {
        return Err(refusal(
            "project_identity_unavailable",
            &query,
            "unknown",
            "unknown",
        ));
    }
    if gone != Some(false)
        || !matches!(
            via,
            ProjectResolveVia::Registered
                | ProjectResolveVia::Walk
                | ProjectResolveVia::Containment
        )
    {
        return Err(refusal("root_not_in_project", &query, "absent", "unknown"));
    }
    let nested = nested || matches!(via, ProjectResolveVia::Containment);
    if scope.root_records.is_none() {
        let registered_root = legacy_single_root(
            consumer.load().as_ref(),
            &query,
            &project_id,
            &scope,
            require_bound || inherited.is_some(),
        )
        .await?;
        scope.roots = vec![registered_root.clone()];
        if matches!(via, ProjectResolveVia::Containment) {
            scope.source_root = Some(registered_root);
            scope.matched_root = Some(query.clone());
        } else {
            scope.matched_root = Some(registered_root);
        }
    }
    let source = scope
        .source_root
        .as_ref()
        .or(scope.matched_root.as_ref())
        .ok_or_else(|| refusal("root_identity_unverifiable", &query, "legacy", "unknown"))?
        .clone();
    if target.is_some() {
        let ProjectAdmission::Resolved {
            project_id: caller,
            via: caller_via,
            gone: caller_gone,
            ..
        } = resolve(consumer, &directory, None).await?
        else {
            unreachable!()
        };
        if caller_gone == Some(false)
            && matches!(
                caller_via,
                ProjectResolveVia::Registered | ProjectResolveVia::Walk
            )
            && caller != project_id
        {
            // The root is another project's. Approving it changes nothing, so
            // this refusal names both projects and the two ways forward instead
            // of the generic approve remedy.
            return Err(format!(
                "root_not_in_project: root {query} belongs to project {project_id}, not to this session's project {caller}. A worker runs in the project of the head that launches it: ask that project's head to launch it, or launch it in this project and give it read access with allow_paths."
            ));
        }
        if caller_gone != Some(false)
            || !matches!(
                caller_via,
                ProjectResolveVia::Registered | ProjectResolveVia::Walk
            )
            || caller != project_id
            || !root_paths_equal(&query, &source)
            || !scope
                .root_records
                .as_ref()
                .is_some_and(|records| records.iter().any(|r| root_paths_equal(&r.root, &query)))
                && !scope
                    .roots
                    .iter()
                    .any(|root| root_paths_equal(root, &query))
        {
            if caller != project_id {
                return Err(foreign_root_refusal(&query, &project_id, &caller));
            }
            return Err(refusal(
                "root_not_in_project",
                &query,
                "not a registered root",
                "unknown",
            ));
        }
    }
    // Containment deliberately carries one worktree record, not the project's
    // root count. Resolve its source to determine project-wide admission policy.
    let source_scope = if scope.source_root.is_some() {
        let ProjectAdmission::Resolved {
            project_id: owner,
            scope: source_scope,
            via: source_via,
            gone: source_gone,
            ..
        } = resolve(consumer, &source, inherited).await?
        else {
            unreachable!()
        };
        if owner != project_id
            || source_gone != Some(false)
            || !matches!(
                source_via,
                ProjectResolveVia::Registered | ProjectResolveVia::Walk
            )
        {
            if owner != project_id {
                return Err(foreign_root_refusal(&source, &owner, &project_id));
            }
            return Err(refusal("root_not_in_project", &source, "absent", "unknown"));
        }
        source_scope
    } else {
        scope.clone()
    };
    let gated = binding_approval_required(&source_scope, require_bound);
    let record = source_scope
        .root_records
        .as_ref()
        .and_then(|records| records.iter().find(|r| root_paths_equal(&r.root, &source)));
    if new_work && !gated {
        require_root_record_approval(&source, record)?;
    }
    let state = if gated {
        record
            .and_then(|r| r.approval.as_ref())
            .map(|a| a.state.as_str())
            .unwrap_or("unknown")
    } else {
        "not_required"
    };
    let binding = if gated {
        let record = record
            .ok_or_else(|| refusal("root_identity_unverifiable", &source, "unbound", "unknown"))?;
        let failure = if matches!(
            purpose,
            AdmissionPurpose::Recheck(WorktreeReadinessMode::ExistingWorker)
        ) {
            (!record.has_bound_identity()).then_some("root_identity_unverifiable")
        } else {
            (!record.has_bound_approval()).then_some("root_not_approved")
        };
        if let Some(code) = failure {
            let identity = match record.identity.as_ref() {
                Some(RootIdentity::Bound) => "bound",
                Some(RootIdentity::Unbound) => "unbound",
                Some(RootIdentity::Unverifiable) => "unverifiable",
                Some(RootIdentity::Replaced) => "replaced",
                Some(RootIdentity::Retired) => "retired",
                _ => "unknown",
            };
            return Err(refusal(code, &source, identity, state));
        }
        Some(local_binding(
            &project_id,
            &source,
            record.incarnation.as_ref().unwrap(),
            record.registration_epoch.as_deref().unwrap(),
        )?)
    } else {
        // Single-root work keeps its layout. A saved parent binding, when
        // present, must still match independently of approval.
        record
            .and_then(|r| Some((r.incarnation.as_ref()?, r.registration_epoch.as_deref()?)))
            .and_then(|(inc, epoch)| local_binding(&project_id, &source, inc, epoch).ok())
    };
    if nested && gated && inherited.is_none() {
        return Err(refusal(
            "execution_binding_unverifiable",
            &source,
            "missing parent binding",
            state,
        ));
    }
    if let Some(parent) = inherited {
        if !binding.as_ref().is_some_and(|binding| {
            crate::git_policy::execution_root::same_identity(binding, parent)
        }) || scope.binding_status != Some(BindingStatus::Active)
        {
            return Err(refusal(
                "execution_binding_unverifiable",
                &source,
                "stale or retired",
                state,
            ));
        }
    }
    // A nested checkout must still point at the captured common directory, not
    // a missing admin directory or a replacement checkout at the same pathname.
    if nested && (gated || inherited.is_some()) {
        let binding = binding.as_ref().ok_or_else(|| {
            refusal(
                "execution_binding_unverifiable",
                &source,
                "missing parent binding",
                state,
            )
        })?;
        let (_, common) = checkout(&directory).map_err(|error| {
            refusal(
                "root_identity_unverifiable",
                &source,
                &format!("worktree admin unavailable: {error}"),
                state,
            )
        })?;
        if !paths_equal(&common, Path::new(&binding.common_dir)) {
            return Err(refusal(
                "root_replaced",
                &source,
                "worktree common directory differs",
                state,
            ));
        }
    }
    Ok(Some(Admission {
        registered_root: source.clone(),
        source: if nested { directory } else { source },
        project_id,
        binding,
        gated,
    }))
}

pub fn prepare_binding_container(
    config: &crate::worktree::WorktreesConfig,
    binding: &ExecutionBinding,
) -> Result<PathBuf, String> {
    let container = binding_container(config, binding);
    let pool = container
        .parent()
        .and_then(Path::parent)
        .ok_or("container has no pool root")?;
    std::fs::create_dir_all(pool).map_err(|e| e.to_string())?;
    let pool = std::fs::canonicalize(pool).map_err(|e| e.to_string())?;
    // Reject symlinked hash directories before creating anything through them.
    for ancestor in container.ancestors().take(2) {
        if ancestor.exists()
            && !std::fs::canonicalize(ancestor)
                .map_err(|e| e.to_string())?
                .starts_with(&pool)
        {
            return Err(refusal(
                "container_outside_pool_root",
                &binding.root,
                "container outside configured pool",
                "approved",
            ));
        }
    }
    std::fs::create_dir_all(&container).map_err(|e| e.to_string())?;
    let resolved = std::fs::canonicalize(&container).map_err(|e| e.to_string())?;
    if !resolved.starts_with(&pool) || resolved == pool {
        return Err(refusal(
            "container_outside_pool_root",
            &binding.root,
            "container outside configured pool",
            "approved",
        ));
    }
    registry_path(container)
}

/// Which checkout each repository name in the spec refers to. Explicit names
/// must resolve; an unregistered word in ordinary prose is not a root name.
pub struct RootDirectory {
    pub own: PathBuf,
    pub named: BTreeMap<String, Result<PathBuf, String>>,
    /// Set when the registry didn't answer. A name missing from `named` is then not
    /// known to be unregistered.
    pub registry_gap: Option<String>,
}

/// Why another registered root can't be read.
enum SiblingRefusal {
    Refused(String),
    /// The registry didn't answer, which says nothing about the root.
    Unanswered(String),
}

impl From<String> for SiblingRefusal {
    fn from(reason: String) -> Self {
        Self::Refused(reason)
    }
}

impl SiblingRefusal {
    fn unavailable(cause: crate::projects_consumer::UnavailableCause) -> Self {
        Self::Unanswered(registry_unavailable(cause))
    }
}

fn registry_unavailable(cause: crate::projects_consumer::UnavailableCause) -> String {
    format!("the project registry is unavailable ({cause:?})")
}

const REGISTRY_SILENT: &str = "the project registry did not answer";

pub fn root_name(path: &Path) -> String {
    path.file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_lowercase()
}

pub async fn registered_checkout_for_read(
    consumer: &SharedProjectsConsumer,
    own: &Path,
    hint: &str,
) -> Option<PathBuf> {
    use crate::projects_consumer::{
        ProjectAdmission, ProjectResolveVia, PROJECTS_CONSUMER_TIMEOUT,
    };

    let directory = registered_roots(consumer, own, BTreeSet::from([hint.to_owned()])).await;
    if hint == root_name(&directory.own) || Path::new(hint) == directory.own {
        let admitted = tokio::time::timeout(
            PROJECTS_CONSUMER_TIMEOUT,
            consumer.resolve_admission(&directory.own.to_string_lossy(), None),
        )
        .await;
        match admitted {
            Ok(ProjectAdmission::Resolved {
                gone: Some(false),
                via,
                ..
            }) if via != ProjectResolveVia::Implicit => Some(directory.own),
            _ => None,
        }
    } else {
        directory.named.get(hint)?.as_ref().ok().cloned()
    }
}

/// Name the registered roots the spec's references point at. A foreign root
/// must pass the same checks as foreign `evidence.include` files: registered
/// (not implicit) in the campaign root's workspace and approved after [`admit`]
/// verifies the secondary root's identity.
pub async fn registered_roots(
    consumer: &SharedProjectsConsumer,
    own: &Path,
    hints: BTreeSet<String>,
) -> RootDirectory {
    use crate::projects_consumer::PROJECTS_CONSUMER_TIMEOUT;
    let translated = prefrontal_core::stored_path::resolve_stored_path(own);
    let own = translated.as_path();
    let own_canonical = registry_path(own).unwrap_or_else(|_| own.to_path_buf());
    let own_name = root_name(own);
    let mut directory = RootDirectory {
        own: own.to_path_buf(),
        named: BTreeMap::new(),
        registry_gap: None,
    };
    let wanted = hints
        .into_iter()
        .filter(|hint| *hint != own_name && Path::new(hint) != own)
        .collect::<Vec<_>>();
    if wanted.is_empty() {
        return directory;
    }
    let snapshot = match tokio::time::timeout(PROJECTS_CONSUMER_TIMEOUT, consumer.enumerate()).await
    {
        Ok(Ok(snapshot)) => snapshot,
        Ok(Err(cause)) => {
            directory.registry_gap = Some(registry_unavailable(cause));
            return directory;
        }
        Err(_) => {
            directory.registry_gap = Some(REGISTRY_SILENT.into());
            return directory;
        }
    };
    for hint in wanted {
        let mut candidates = BTreeSet::new();
        for project in snapshot.projects.iter().filter(|project| !project.implicit) {
            let roots = project
                .root_records
                .as_ref()
                .map(|records| records.iter().map(|record| record.root.clone()).collect())
                .unwrap_or_else(|| project.roots.clone());
            let project_named = project.name.to_lowercase() == hint && roots.len() == 1;
            for root in &roots {
                if project_named
                    || root_name(Path::new(root)) == hint
                    || (Path::new(&hint).is_absolute() && Path::new(root) == Path::new(&hint))
                {
                    candidates.insert(root.clone());
                }
            }
        }
        let resolved = match candidates.len() {
            0 => continue,
            1 => {
                let root = candidates.into_iter().next().unwrap_or_default();
                let canonical = registry_path(&root).unwrap_or_else(|_| PathBuf::from(&root));
                if canonical == own_canonical {
                    Ok(own.to_path_buf())
                } else {
                    match admit_sibling(consumer, &own_canonical, &root).await {
                        Ok(root) => Ok(root),
                        Err(SiblingRefusal::Refused(reason)) => Err(reason),
                        Err(SiblingRefusal::Unanswered(reason)) => {
                            directory.registry_gap = Some(reason);
                            continue;
                        }
                    }
                }
            }
            _ => Err(format!(
                "`{hint}` names more than one registered root: {}",
                candidates.into_iter().collect::<Vec<_>>().join(", ")
            )),
        };
        directory.named.insert(hint, resolved);
    }
    directory
}

async fn admit_sibling(
    consumer: &SharedProjectsConsumer,
    own: &Path,
    root: &str,
) -> Result<PathBuf, SiblingRefusal> {
    use crate::projects_consumer::{
        ProjectAdmission, ProjectResolveVia, PROJECTS_CONSUMER_TIMEOUT,
    };
    let foreign = registry_path(prefrontal_core::stored_path::resolve_stored_path(root))
        .map_err(|error| format!("registered root {root} cannot be resolved: {error}"))?;
    let foreign_text = foreign.to_string_lossy().into_owned();
    let caller = tokio::time::timeout(
        PROJECTS_CONSUMER_TIMEOUT,
        consumer.resolve_admission(&own.to_string_lossy(), None),
    )
    .await;
    let caller_workspace = match caller {
        Ok(ProjectAdmission::Resolved {
            workspace_root: Some(workspace),
            gone: Some(false),
            via,
            ..
        }) if via != ProjectResolveVia::Implicit => workspace,
        Ok(ProjectAdmission::Unavailable { cause }) => {
            return Err(SiblingRefusal::unavailable(cause))
        }
        Err(_) => return Err(SiblingRefusal::Unanswered(REGISTRY_SILENT.into())),
        _ => {
            return Err("the campaign's root has no registered workspace"
                .to_string()
                .into())
        }
    };
    let sibling = tokio::time::timeout(
        PROJECTS_CONSUMER_TIMEOUT,
        consumer.resolve_admission(&foreign_text, None),
    )
    .await
    .map_err(|_| SiblingRefusal::Unanswered(REGISTRY_SILENT.into()))?;
    let sibling_workspace = match sibling {
        ProjectAdmission::Resolved {
            workspace_root,
            gone: Some(false),
            via,
            ..
        } if via != ProjectResolveVia::Implicit => workspace_root,
        ProjectAdmission::NotAProject { .. } => {
            return Err(format!("{foreign_text} is not an Entorhinal-registered project").into())
        }
        ProjectAdmission::Unavailable { cause } => return Err(SiblingRefusal::unavailable(cause)),
        _ => return Err(format!("{foreign_text}: project identity unavailable").into()),
    };
    if sibling_workspace.as_deref() != Some(caller_workspace.as_str()) {
        return Err(format!(
            "{foreign_text} belongs to another workspace than the campaign's root"
        )
        .into());
    }
    admit(
        consumer,
        &foreign_text,
        Some(&foreign_text),
        true,
        false,
        None,
        true,
    )
    .await
    .map_err(|refusal| {
        let reason = format!("{foreign_text} is not admitted: {refusal}");
        if refusal.starts_with("project_identity_unavailable") {
            SiblingRefusal::Unanswered(reason)
        } else {
            SiblingRefusal::Refused(reason)
        }
    })?;
    Ok(foreign)
}
