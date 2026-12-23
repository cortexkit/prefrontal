//! Source-root admission before task planning, adoption, or host effects.
use crate::project_root_guard::root_paths_equal;
use crate::projects_consumer::{
    BindingStatus, ExecutionBinding, ProjectAdmission, ProjectResolveVia, ProjectRootRecord,
    ProjectScope, RootIdentity, RootIncarnation, SharedProjectsConsumer,
};
use crate::worktree_runtime::WorktreeReadinessMode;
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
    let canonical = std::fs::canonicalize(root).ok();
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

#[derive(Debug, Clone)]
pub struct Admission {
    pub source: String,
    pub registered_root: String,
    pub project_id: String,
    pub binding: Option<ExecutionBinding>,
    pub gated: bool,
}

pub fn refusal(code: &str, root: &str, binding: &str, approval: &str) -> String {
    format!("{code}: root {root}; binding={binding}; approval={approval}. Run `ck projects approve {root}`; if project identity is unavailable, retry after Entorhinal recovers.")
}

pub fn manager_error(message: impl Into<String>) -> crate::op_error::ManagerOpError {
    let message = message.into();
    // Launch admission's own refusal codes. A refusal Entorhinal gave the
    // worktree attachment keeps its code too; those codes are listed once,
    // with the attach call ([`crate::projects_consumer::ATTACHMENT_REFUSAL_CODES`]).
    const CODES: &[&str] = &[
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

fn canonical(path: &str) -> Result<String, String> {
    std::fs::canonicalize(path)
        .map(|p| p.to_string_lossy().into_owned())
        .map_err(|_| refusal("root_identity_unverifiable", path, "unknown", "unknown"))
}

/// Discover the checkout boundary without executing repository configuration.
fn checkout(path: &str) -> Result<(PathBuf, PathBuf), String> {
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

pub(crate) fn verify_legacy_checkout_paths(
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
        Ok(ProjectAdmission::NotAProject) => {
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
    if expected_project.is_some_and(|expected| expected != project_id)
        || !matches!(
            via,
            ProjectResolveVia::Registered
                | ProjectResolveVia::Walk
                | ProjectResolveVia::Containment
        )
        || gone == Some(true)
    {
        return Err(refusal(
            "root_not_in_project",
            &query,
            "absent or foreign",
            "unknown",
        ));
    }
    if gone.is_none() {
        return Err(refusal(
            "project_identity_unavailable",
            &query,
            "unknown",
            "unknown",
        ));
    }
    let (root, scope) = if let Some(source) = scope.source_root {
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
        (source, scope)
    } else {
        (
            scope.matched_root.clone().unwrap_or_else(|| query.clone()),
            scope,
        )
    };
    if exact_root && !paths_equal(Path::new(&root), Path::new(&query)) {
        return Err(refusal(
            "root_not_in_project",
            &query,
            "not a registered root",
            "unknown",
        ));
    }
    require_root_record_approval(
        &root,
        scope.root_records.as_ref().and_then(|records| {
            records
                .iter()
                .find(|record| root_paths_equal(&record.root, &root))
        }),
    )?;
    Ok(project_id)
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

pub(super) async fn recheck_admission(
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
            return Err(refusal(
                "root_not_in_project",
                &query,
                "foreign or not a registered root",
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
            return Err(refusal(
                "root_not_in_project",
                &source,
                "foreign",
                "unknown",
            ));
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
        if !binding
            .as_ref()
            .is_some_and(|binding| crate::execution_binding::same_identity(binding, parent))
            || scope.binding_status != Some(BindingStatus::Active)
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

pub fn binding_container(
    config: &crate::worktree::WorktreesConfig,
    binding: &ExecutionBinding,
) -> PathBuf {
    use sha2::{Digest, Sha256};
    let base = match config.root.as_deref() {
        None | Some("auto") => crate::worktree::default_worktree_root(),
        Some(path) if Path::new(path).is_absolute() => PathBuf::from(path),
        Some(path) => Path::new(&binding.root).join(path),
    };
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(binding).expect("binding serializes"))
    );
    base.join(crate::worktree::sha256_hex16(&binding.root))
        .join(fingerprint)
}

pub fn verify_git_identity(source: &str, binding: &ExecutionBinding) -> Result<(), String> {
    let mut command = crate::git_policy::operation_command(
        Path::new(source),
        "git".as_ref(),
        "rev-parse".as_ref(),
    )?;
    command.args([
        "rev-parse",
        "--path-format=absolute",
        "--show-toplevel",
        "--git-common-dir",
    ]);
    let output = crate::call_keepalive::blocking::output(command).map_err(|e| e.to_string())?;
    let text = String::from_utf8_lossy(&output.stdout);
    let mut lines = text.lines();
    if !output.status.success()
        || !lines
            .next()
            .is_some_and(|top| root_paths_equal(top, source))
        || !lines
            .next()
            .is_some_and(|common| root_paths_equal(common, &binding.common_dir))
    {
        return Err(refusal(
            "root_replaced",
            source,
            "Git disagrees with admitted identity",
            "approved",
        ));
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
pub mod tests {
    use super::*;
    use crate::projects_consumer::*;
    use serde_json::{json, Value};
    use std::{
        future::Future,
        pin::Pin,
        sync::{Arc, Mutex},
    };

    /// Older lifecycle fixtures exercise scheduling, not registry outages. Their
    /// authority explicitly approves one root.
    pub struct SingleRootAuthority;
    pub struct FixtureRootAuthority(pub String, pub Option<bool>);

    pub fn fixture_root_record(root: String, approved: bool) -> ProjectRootRecord {
        ProjectRootRecord {
            root,
            remotes: Vec::new(),
            identity: Some(RootIdentity::Bound),
            incarnation: Some(RootIncarnation {
                kind: "token".into(),
                value: "0".repeat(64),
            }),
            registration_epoch: Some("fixture-epoch".into()),
            approval: Some(RootApproval {
                state: if approved { "approved" } else { "unapproved" }.into(),
                journal_seq: approved.then_some(1),
            }),
        }
    }

    #[cfg(test)]
    #[test]
    fn sticky_root_markers_do_not_reenter_the_writer_for_unchanged_censuses() {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

        let scratch = ScratchDir::new("sticky-root-census");
        let store = open_migrated_for_tests(&dev_descriptor(
            "sticky-root-census",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let census = |project| {
            let roots = (1..=3)
                .map(|root| format!("/fixture/project-{project}/root-{root}"))
                .collect::<Vec<_>>();
            ProjectScope {
                root_records: Some(
                    roots
                        .iter()
                        .cloned()
                        .map(|r| fixture_root_record(r, true))
                        .collect(),
                ),
                roots,
                ..Default::default()
            }
        };
        let run_census = |now| {
            for project in 1..=3 {
                remember_root_approval_policy(
                    &store,
                    &format!("project-{project}"),
                    &census(project),
                    now,
                )
                .unwrap();
            }
        };
        let writers = store.writer_access_call_count();
        run_census(1);
        assert_eq!(store.writer_access_call_count() - writers, 3);

        let before = store.connection_access_call_count();
        let writers = store.writer_access_call_count();
        run_census(30_001);
        run_census(30_002);
        assert_eq!(store.writer_access_call_count() - writers, 0);
        assert_eq!(store.connection_access_call_count() - before, 6);
        for project in 1..=3 {
            let project_id = format!("project-{project}");
            assert!(
                root_admission_is_sticky(&store, "/fixture/unlisted", Some(&project_id)).unwrap()
            );
            for root in census(project).roots {
                assert!(root_admission_is_sticky(&store, &root, None).unwrap());
            }
        }
    }

    impl ProjectsConsumer for FixtureRootAuthority {
        fn resolve<'a>(
            &'a self,
            _: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Option<ProjectsResolveResult>> {
            Box::pin(async { None })
        }
        fn resolve_admission<'a>(
            &'a self,
            query: &'a str,
            _: Option<&'a ExecutionBinding>,
        ) -> futures_util::future::BoxFuture<'a, ProjectAdmission> {
            Box::pin(async move {
                ProjectAdmission::Resolved {
                    project_id: self.0.clone(),
                    via: ProjectResolveVia::Registered,
                    gone: Some(false),
                    workspace_root: None,
                    scope: ProjectScope {
                        matched_root: Some(query.into()),
                        roots: vec![query.into()],
                        root_records: self
                            .1
                            .map(|approved| vec![fixture_root_record(query.into(), approved)]),
                        ..Default::default()
                    },
                }
            })
        }
        fn is_connected(&self) -> bool {
            true
        }
    }

    impl ProjectsConsumer for SingleRootAuthority {
        fn resolve_admission<'a>(
            &'a self,
            query: &'a str,
            _: Option<&'a ExecutionBinding>,
        ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
            Box::pin(async move {
                let root = checkout(query)
                    .map(|(top, _)| top.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| query.into());
                ProjectAdmission::Resolved {
                    project_id: "pj-single-fixture".into(),
                    via: ProjectResolveVia::Registered,
                    gone: Some(false),
                    workspace_root: None,
                    scope: ProjectScope {
                        matched_root: Some(root.clone()),
                        roots: vec![root.clone()],
                        root_records: Some(vec![fixture_root_record(root, true)]),
                        ..Default::default()
                    },
                }
            })
        }
        fn resolve<'a>(
            &'a self,
            canonical_root: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
            Box::pin(async move {
                Path::new(canonical_root)
                    .is_dir()
                    .then(|| ProjectsResolveResult {
                        project_id: "pj-single-fixture".into(),
                        workspace_id: None,
                        via: Some("registered".into()),
                        generation: Some(1),
                        workspace_root: None,
                        implicit: None,
                    })
            })
        }

        fn is_connected(&self) -> bool {
            true
        }
    }

    pub struct Authority {
        pub reply: Mutex<Value>,
        pub unavailable: Mutex<bool>,
        pub attach_error: Mutex<Option<AttachmentError>>,
        pub attachments: Mutex<Vec<(ExecutionBinding, String)>>,
        pub binding_status_override: Mutex<Option<BindingStatus>>,
        pub containment: Mutex<Option<(String, String)>>,
        pub revoke_after: Mutex<Option<usize>>,
        pub foreign_root: Mutex<Option<String>>,
        pub reads: std::sync::atomic::AtomicUsize,
    }
    impl ProjectsConsumer for Authority {
        fn attach_derived_parent<'a>(
            &'a self,
            binding: &'a ExecutionBinding,
            container: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<(), AttachmentError>> + Send + 'a>> {
            Box::pin(async move {
                assert!(Path::new(container).is_dir());
                self.attachments
                    .lock()
                    .unwrap()
                    .push((binding.clone(), container.to_string()));
                match self.attach_error.lock().unwrap().clone() {
                    Some(error) => Err(error),
                    None => Ok(()),
                }
            })
        }
        fn resolve_admission<'a>(
            &'a self,
            query: &'a str,
            binding: Option<&'a ExecutionBinding>,
        ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
            Box::pin(async move {
                if *self.unavailable.lock().unwrap() {
                    return ProjectAdmission::Unavailable {
                        cause: UnavailableCause::Transport,
                    };
                }
                let mut reply = self.reply.lock().unwrap().clone();
                let count = self
                    .reads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    + 1;
                if self
                    .revoke_after
                    .lock()
                    .unwrap()
                    .is_some_and(|limit| count > limit)
                {
                    for record in reply["result"]["rootRecords"].as_array_mut().unwrap() {
                        record["approval"] = json!({"state":"unapproved","journalSeq":null});
                    }
                }
                let records = reply["result"]["rootRecords"].as_array().unwrap();
                if let Some((worktree, source)) = self
                    .containment
                    .lock()
                    .unwrap()
                    .as_ref()
                    .filter(|(w, _)| Path::new(query).starts_with(w))
                {
                    let mut value: Value = serde_json::from_str(include_str!(
                        "../../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-containment.json"
                    ))
                    .unwrap();
                    value["result"]["matchedRoot"] = json!(worktree);
                    value["result"]["sourceRoot"] = json!(source);
                    value["result"]["rootRecords"] = json!([records
                        .iter()
                        .find(|r| r["root"] == *source)
                        .unwrap()
                        .clone()]);
                    value["result"]["rootRecords"][0]["root"] = json!(worktree);
                    let ProjectAdmission::Resolved { mut scope, .. } =
                        decode_admission_fixture(value)
                    else {
                        panic!("containment fixture must resolve");
                    };
                    scope.binding_status = binding.map(|_| {
                        self.binding_status_override
                            .lock()
                            .unwrap()
                            .clone()
                            .unwrap_or(BindingStatus::Active)
                    });
                    return ProjectAdmission::Resolved {
                        project_id: "pj-openai-auth".into(),
                        via: ProjectResolveVia::Containment,
                        gone: Some(false),
                        workspace_root: None,
                        scope,
                    };
                }
                let Some(record) = records
                    .iter()
                    .find(|r| Path::new(query).starts_with(r["root"].as_str().unwrap()))
                else {
                    return ProjectAdmission::NotAProject;
                };
                let ProjectAdmission::Resolved { mut scope, .. } =
                    decode_admission_fixture(reply.clone())
                else {
                    panic!("registered-root fixture must resolve");
                };
                scope.matched_root = Some(record["root"].as_str().unwrap().into());
                scope.canonical_root = Some(query.into());
                scope.binding_status = binding.map(|_| {
                    self.binding_status_override
                        .lock()
                        .unwrap()
                        .clone()
                        .unwrap_or(BindingStatus::Active)
                });
                let foreign =
                    self.foreign_root.lock().unwrap().as_deref() == scope.matched_root.as_deref();
                if foreign {
                    scope
                        .root_records
                        .as_mut()
                        .unwrap()
                        .retain(|r| Some(&r.root) == scope.matched_root.as_ref());
                }
                ProjectAdmission::Resolved {
                    project_id: if foreign {
                        "pj-foreign"
                    } else {
                        "pj-openai-auth"
                    }
                    .into(),
                    via: ProjectResolveVia::Registered,
                    gone: Some(false),
                    workspace_root: None,
                    scope,
                }
            })
        }
        fn resolve<'a>(
            &'a self,
            _: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
            Box::pin(async { None })
        }

        fn is_connected(&self) -> bool {
            true
        }
    }
    static NEXT_FIXTURE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub struct Fixture {
        pub dir: PathBuf,
        pub home: String,
        pub second: String,
        pub authority: Arc<Authority>,
        pub consumer: SharedProjectsConsumer,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
    fn git(root: &Path, args: &[&str]) {
        let output = prefrontal_process::native_git_command()
            .current_dir(root)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{:?}: {}",
            args,
            String::from_utf8_lossy(&output.stderr)
        );
    }
    impl Fixture {
        pub fn new() -> Self {
            // Tests cut linked worktrees from these repositories; keep their Git admin paths short on Windows.
            let dir = prefrontal_test_support::scratch_root().join(format!(
                "ra-{:x}-{:x}",
                std::process::id(),
                NEXT_FIXTURE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let dir = std::fs::canonicalize(dir).unwrap();
            let home = dir.join("home");
            let second = dir.join("second");
            let mut reply: Value = serde_json::from_str(include_str!(
                "../../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-root.json"
            ))
            .unwrap();
            for (i, root) in [&second, &home].iter().enumerate() {
                std::fs::create_dir_all(root).unwrap();
                assert!(
                    !root.join(".git").exists(),
                    "fixture must not reuse a Git repository"
                );
                git(root, &["init", "-q"]);
                git(
                    root,
                    &[
                        "-c",
                        "user.name=Test",
                        "-c",
                        "user.email=test@example.test",
                        "commit",
                        "--allow-empty",
                        "-qm",
                        "base",
                    ],
                );
                let record = &mut reply["result"]["rootRecords"][i];
                record["root"] = json!(root.to_str().unwrap());
                std::fs::write(
                    root.join(".git/cortexkit-root-incarnation"),
                    format!("{}\n", record["incarnation"]["value"].as_str().unwrap()),
                )
                .unwrap();
            }
            let authority = Arc::new(Authority {
                reply: Mutex::new(reply),
                unavailable: Mutex::new(false),
                attach_error: Mutex::new(None),
                attachments: Mutex::new(Vec::new()),
                binding_status_override: Mutex::new(None),
                containment: Mutex::new(None),
                revoke_after: Mutex::new(None),
                foreign_root: Mutex::new(None),
                reads: std::sync::atomic::AtomicUsize::new(0),
            });
            Self {
                dir,
                home: home.to_string_lossy().into_owned(),
                second: second.to_string_lossy().into_owned(),
                consumer: SharedProjectsConsumer::new(authority.clone()),
                authority,
            }
        }
        pub fn approve_second(&self) {
            self.authority.reply.lock().unwrap()["result"]["rootRecords"][0]["approval"] =
                json!({"state":"approved", "journalSeq":8});
        }
        pub async fn launch(&self, root: &str) -> Result<Option<Admission>, String> {
            admit(&self.consumer, root, None, true, false, None, false).await
        }
    }

    #[cfg(test)]
    async fn single_root_parent_binding(f: &Fixture) -> ExecutionBinding {
        {
            let mut reply = f.authority.reply.lock().unwrap();
            reply["result"]["rootRecords"]
                .as_array_mut()
                .unwrap()
                .remove(0);
        }
        let admission = f.launch(&f.home).await.unwrap().unwrap();
        assert!(!admission.gated);
        admission.binding.unwrap()
    }

    #[cfg(test)]
    async fn assert_admitted_layout(f: &Fixture, root: &str, common: &Path) {
        let admission = f.launch(root).await.unwrap().unwrap();
        assert_eq!(admission.source, root);
        assert_eq!(admission.registered_root, root);
        let binding = admission.binding.unwrap();
        assert_eq!(Path::new(&binding.common_dir), common);
        verify_git_identity(root, &binding).unwrap();
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_separate_git_dir() {
        let f = Fixture::new();
        let admin = f.dir.join("separate-admin");
        git(
            Path::new(&f.home),
            &[
                "init",
                "-q",
                "--separate-git-dir",
                &prefrontal_process::git_path_str(admin.to_str().unwrap()),
            ],
        );
        assert!(Path::new(&f.home).join(".git").is_file());
        assert!(!admin.join("commondir").exists());
        assert_admitted_layout(&f, &f.home, &admin).await;
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_submodule() {
        let f = Fixture::new();
        let superproject = f.dir.join("superproject");
        std::fs::create_dir(&superproject).unwrap();
        git(&superproject, &["init", "-q"]);
        git(
            &superproject,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "add",
                "--name",
                "admitted",
                &prefrontal_process::git_path_str(&f.home),
                "module",
            ],
        );
        let root = superproject.join("module");
        let admin = superproject.join(".git/modules/admitted");
        assert!(root.join(".git").is_file());
        assert!(!admin.join("commondir").exists());
        std::fs::copy(
            Path::new(&f.home).join(".git/cortexkit-root-incarnation"),
            admin.join("cortexkit-root-incarnation"),
        )
        .unwrap();
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["root"] = json!(root);
        assert_admitted_layout(&f, root.to_str().unwrap(), &admin).await;
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_plain_checkout() {
        let f = Fixture::new();
        single_root_parent_binding(&f).await;
        assert_admitted_layout(&f, &f.home, &Path::new(&f.home).join(".git")).await;
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_linked_worktree() {
        let f = Fixture::new();
        let root = f.dir.join("linked");
        git(
            Path::new(&f.home),
            &[
                "worktree",
                "add",
                "--detach",
                &prefrontal_process::git_path_str(root.to_str().unwrap()),
            ],
        );
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["root"] = json!(root);
        assert_admitted_layout(&f, root.to_str().unwrap(), &Path::new(&f.home).join(".git")).await;
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_worker_pool_worktree() {
        let f = Fixture::new();
        let binding = f.launch(&f.home).await.unwrap().unwrap().binding.unwrap();
        let pool = f.dir.join("pool");
        std::fs::create_dir(&pool).unwrap();
        let root = pool.join("slot-layout");
        crate::worktree::materialize_pool_worktree(
            &f.home,
            root.to_str().unwrap(),
            "ck-pool/layout",
            "HEAD",
        )
        .unwrap();
        *f.authority.containment.lock().unwrap() =
            Some((root.to_string_lossy().into_owned(), f.home.clone()));
        let admission = admit(
            &f.consumer,
            root.to_str().unwrap(),
            None,
            true,
            true,
            Some(&binding),
            true,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(root.join(".git").is_file());
        assert_eq!(admission.source, root.to_str().unwrap());
        assert_eq!(admission.registered_root, f.home);
        assert_eq!(admission.binding.as_ref(), Some(&binding));
        verify_git_identity(root.to_str().unwrap(), &binding).unwrap();
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_multi_root_project() {
        let f = Fixture::new();
        f.approve_second();
        for root in [&f.home, &f.second] {
            assert!(f.launch(root).await.unwrap().unwrap().gated);
            assert_admitted_layout(&f, root, &Path::new(root).join(".git")).await;
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn single_root_inherited_stale_epoch_refuses_admission() {
        let f = Fixture::new();
        let parent = single_root_parent_binding(&f).await;
        assert!(admit(
            &f.consumer,
            &f.home,
            None,
            true,
            false,
            Some(&parent),
            false
        )
        .await
        .is_ok());
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][0]["registrationEpoch"] =
            json!("new-single-root-epoch");
        let error = admit(
            &f.consumer,
            &f.home,
            None,
            true,
            false,
            Some(&parent),
            false,
        )
        .await
        .unwrap_err();
        assert!(error.contains("execution_binding_unverifiable"), "{error}");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn single_root_inherited_retired_binding_refuses_admission() {
        let f = Fixture::new();
        let parent = single_root_parent_binding(&f).await;
        assert!(admit(
            &f.consumer,
            &f.home,
            None,
            true,
            false,
            Some(&parent),
            false
        )
        .await
        .is_ok());
        *f.authority.binding_status_override.lock().unwrap() = Some(BindingStatus::Retired);
        let error = admit(
            &f.consumer,
            &f.home,
            None,
            true,
            false,
            Some(&parent),
            false,
        )
        .await
        .unwrap_err();
        assert!(error.contains("execution_binding_unverifiable"), "{error}");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn single_root_inherited_missing_worktree_admin_refuses_admission() {
        let f = Fixture::new();
        let parent = single_root_parent_binding(&f).await;
        let nested = f.dir.join("nested-parent");
        git(
            Path::new(&f.home),
            &[
                "worktree",
                "add",
                "--detach",
                &prefrontal_process::git_path_str(nested.to_str().unwrap()),
            ],
        );
        *f.authority.containment.lock().unwrap() =
            Some((nested.to_string_lossy().into_owned(), f.home.clone()));
        assert!(admit(
            &f.consumer,
            nested.to_str().unwrap(),
            None,
            true,
            true,
            Some(&parent),
            false
        )
        .await
        .is_ok());
        let pointer = std::fs::read_to_string(nested.join(".git")).unwrap();
        let admin = Path::new(pointer.trim().strip_prefix("gitdir: ").unwrap());
        std::fs::remove_file(admin.join("commondir")).unwrap();
        let error = admit(
            &f.consumer,
            nested.to_str().unwrap(),
            None,
            true,
            true,
            Some(&parent),
            false,
        )
        .await
        .unwrap_err();
        assert!(
            error.contains("root_identity_unverifiable")
                && error.contains("linked worktree admin is missing commondir"),
            "{error}"
        );
    }

    #[cfg(test)]
    #[tokio::test]
    async fn single_root_inherited_changed_common_dir_refuses_admission() {
        let f = Fixture::new();
        let parent = single_root_parent_binding(&f).await;
        let nested = f.dir.join("nested-parent");
        git(
            Path::new(&f.home),
            &[
                "worktree",
                "add",
                "--detach",
                &prefrontal_process::git_path_str(nested.to_str().unwrap()),
            ],
        );
        *f.authority.containment.lock().unwrap() =
            Some((nested.to_string_lossy().into_owned(), f.home.clone()));
        assert!(admit(
            &f.consumer,
            nested.to_str().unwrap(),
            None,
            true,
            true,
            Some(&parent),
            false
        )
        .await
        .is_ok());
        let pointer = std::fs::read_to_string(nested.join(".git")).unwrap();
        let admin = Path::new(pointer.trim().strip_prefix("gitdir: ").unwrap());
        std::fs::write(
            admin.join("commondir"),
            Path::new(&f.second)
                .join(".git")
                .to_string_lossy()
                .as_bytes(),
        )
        .unwrap();
        let error = admit(
            &f.consumer,
            nested.to_str().unwrap(),
            None,
            true,
            true,
            Some(&parent),
            false,
        )
        .await
        .unwrap_err();
        assert!(error.contains("root_replaced"), "{error}");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn single_root_project_launch_requires_current_approval() {
        let f = Fixture::new();
        {
            let mut reply = f.authority.reply.lock().unwrap();
            reply["result"]["rootRecords"]
                .as_array_mut()
                .unwrap()
                .remove(0);
            reply["result"]["rootRecords"][0]["approval"] =
                json!({"state":"unapproved", "journalSeq":null});
        }
        let error = f.launch(&f.home).await.unwrap_err();
        assert!(error.contains("root_not_approved"), "{error}");

        f.authority.reply.lock().unwrap()["result"]["rootRecords"][0]["approval"] =
            json!({"state":"approved", "journalSeq":1});
        let a = f.launch(&f.home).await.unwrap().unwrap();
        assert!(!a.gated);
        assert!(a.binding.is_some());
        assert_eq!(a.source, f.home);
    }

    #[tokio::test]
    async fn missing_single_root_approval_returns_retryable_unavailable() {
        let dir = prefrontal_test_support::ScratchDir::new("missing-approval");
        let root = dir.path().to_str().unwrap();
        let consumer = SharedProjectsConsumer::new(Arc::new(FixtureRootAuthority(
            "pj-single-fixture".into(),
            None,
        )));
        let error = admit(&consumer, root, None, true, false, None, false)
            .await
            .unwrap_err();
        assert_eq!(manager_error(error).code, "project_identity_unavailable");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn adding_a_second_root_gates_the_home_root_too() {
        let f = Fixture::new();
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["approval"] =
            json!({"state":"unapproved","journalSeq":null});
        assert!(f
            .launch(&f.home)
            .await
            .unwrap_err()
            .contains("root_not_approved"));
    }
    #[cfg(test)]
    #[tokio::test]
    async fn default_launch_in_unapproved_second_root_is_refused() {
        let f = Fixture::new();
        let error = f.launch(&f.second).await.unwrap_err();
        assert!(
            error.contains("root_not_approved")
                && error.contains("binding=bound")
                && error.contains("approval=unapproved")
                && error.contains(&format!("ck projects approve {}", f.second))
        );
    }
    #[cfg(test)]
    #[tokio::test]
    async fn default_launch_refuses_removed_root_and_authority_outage() {
        let f = Fixture::new();
        f.authority.reply.lock().unwrap()["result"]["rootRecords"]
            .as_array_mut()
            .unwrap()
            .remove(0);
        assert!(f
            .launch(&f.second)
            .await
            .unwrap_err()
            .contains("root_not_in_project"));
        *f.authority.unavailable.lock().unwrap() = true;
        assert!(f
            .launch(&f.home)
            .await
            .unwrap_err()
            .contains("project_identity_unavailable"));
    }
    #[cfg(test)]
    #[tokio::test]
    async fn target_root_on_non_worktree_agent_is_refused() {
        let f = Fixture::new();
        assert!(admit(
            &f.consumer,
            &f.home,
            Some(&f.home),
            false,
            false,
            None,
            false
        )
        .await
        .unwrap_err()
        .contains("target_root_on_non_worktree_agent"));
    }
    #[cfg(test)]
    #[tokio::test]
    async fn nested_launch_refuses_explicit_repo_root() {
        let f = Fixture::new();
        assert!(
            admit(&f.consumer, &f.home, Some(&f.home), true, true, None, false)
                .await
                .unwrap_err()
                .contains("nested_launch_explicit_root")
        );
    }
    #[cfg(test)]
    #[tokio::test]
    async fn registered_subfolder_cannot_authorize_repository_ancestor() {
        let f = Fixture::new();
        let sub = Path::new(&f.home).join("sub");
        std::fs::create_dir(&sub).unwrap();
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["root"] = json!(sub);
        assert!(f
            .launch(sub.to_str().unwrap())
            .await
            .unwrap_err()
            .contains("root_not_in_project"));
    }
    #[cfg(test)]
    #[tokio::test]
    async fn nested_launch_reverifies_parent_epoch_and_approval() {
        let f = Fixture::new();
        let binding = f.launch(&f.home).await.unwrap().unwrap().binding.unwrap();
        let worktree = f.dir.join("worker").to_string_lossy().into_owned();
        git(
            Path::new(&f.home),
            &[
                "worktree",
                "add",
                "--detach",
                &prefrontal_process::git_path_str(&worktree),
            ],
        );
        *f.authority.containment.lock().unwrap() = Some((worktree.clone(), f.home.clone()));
        let child = admit(
            &f.consumer,
            &worktree,
            None,
            true,
            true,
            Some(&binding),
            true,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(child.source, worktree);
        assert_eq!(child.binding.as_ref(), Some(&binding));
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["registrationEpoch"] =
            json!("new-epoch");
        assert!(admit(
            &f.consumer,
            &worktree,
            None,
            true,
            true,
            Some(&binding),
            true
        )
        .await
        .unwrap_err()
        .contains("execution_binding_unverifiable"));
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["approval"] =
            json!({"state":"unapproved","journalSeq":null});
        assert!(admit(
            &f.consumer,
            &worktree,
            None,
            true,
            true,
            Some(&binding),
            true
        )
        .await
        .unwrap_err()
        .contains("root_not_approved"));
    }
    #[cfg(test)]
    #[tokio::test]
    async fn explicit_target_in_another_registered_project_is_refused() {
        let f = Fixture::new();
        f.approve_second();
        *f.authority.foreign_root.lock().unwrap() = Some(f.second.clone());
        let refusal = admit(
            &f.consumer,
            &f.home,
            Some(&f.second),
            true,
            false,
            None,
            false,
        )
        .await
        .unwrap_err();
        assert!(refusal.starts_with("root_not_in_project: "), "{refusal}");
        // Another project's root: approving it can't help, so the refusal names
        // both projects and the real options instead of the approve remedy.
        assert!(refusal.contains("belongs to project "), "{refusal}");
        assert!(
            refusal.contains("not to this session's project "),
            "{refusal}"
        );
        assert!(refusal.contains("allow_paths"), "{refusal}");
        assert!(!refusal.contains("ck projects approve"), "{refusal}");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn explicit_target_records_identity_without_moving_home() {
        let f = Fixture::new();
        f.approve_second();
        let a = admit(
            &f.consumer,
            &f.home,
            Some(&f.second),
            true,
            false,
            None,
            false,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(a.source, f.second);
        assert_eq!(a.binding.unwrap().root, f.second);
    }
    #[cfg(test)]
    #[tokio::test]
    async fn replaced_token_refuses_admission() {
        let f = Fixture::new();
        std::fs::write(
            Path::new(&f.home).join(".git/cortexkit-root-incarnation"),
            format!("{}\n", "a".repeat(64)),
        )
        .unwrap();
        assert!(f
            .launch(&f.home)
            .await
            .unwrap_err()
            .contains("root_replaced"));
    }
    #[cfg(unix)]
    #[cfg(test)]
    #[tokio::test]
    async fn attachment_container_cannot_escape_configured_pool_root() {
        let f = Fixture::new();
        let binding = f.launch(&f.home).await.unwrap().unwrap().binding.unwrap();
        let pool = f.dir.join("pool");
        std::fs::create_dir(&pool).unwrap();
        let outside = f.dir.join("outside");
        std::fs::create_dir(&outside).unwrap();
        std::os::unix::fs::symlink(
            &outside,
            pool.join(crate::worktree::sha256_hex16(&binding.root)),
        )
        .unwrap();
        let config = crate::worktree::WorktreesConfig {
            root: Some(pool.to_string_lossy().into_owned()),
            ..Default::default()
        };
        assert!(prepare_binding_container(&config, &binding)
            .unwrap_err()
            .contains("container_outside_pool_root"));
        assert_eq!(std::fs::read_dir(outside).unwrap().count(), 0);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn epoch_container_changes_on_unchanged_checkout_reregistration() {
        let f = Fixture::new();
        let mut binding = f.launch(&f.home).await.unwrap().unwrap().binding.unwrap();
        let config = crate::worktree::WorktreesConfig {
            root: Some(f.dir.join("worktrees").to_string_lossy().into_owned()),
            ..Default::default()
        };
        let old = binding_container(&config, &binding);
        binding.registration_epoch = "new-epoch".into();
        assert_ne!(old, binding_container(&config, &binding));
    }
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
    let container = std::fs::canonicalize(container).map_err(|e| e.to_string())?;
    if !container.starts_with(&pool) || container == pool {
        return Err(refusal(
            "container_outside_pool_root",
            &binding.root,
            "container outside configured pool",
            "approved",
        ));
    }
    Ok(container)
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
    let own_canonical = own.canonicalize().unwrap_or_else(|_| own.to_path_buf());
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
                let canonical = Path::new(&root)
                    .canonicalize()
                    .unwrap_or_else(|_| PathBuf::from(&root));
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
    let foreign = prefrontal_core::stored_path::resolve_stored_path(root)
        .canonicalize()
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
        ProjectAdmission::NotAProject => {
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
    crate::task_lifecycle::launch_admission::admit(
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
