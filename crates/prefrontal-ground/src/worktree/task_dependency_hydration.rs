use super::*;

/// A prepared checkout can outlive its lockfile or package-manager version.
/// On retry or revival, check that the recorded install still matches the
/// current inputs, even when the checkout's other files need no hydration.
pub fn hydrate_task_dependencies(
    worktree: &mut TaskWorktree,
    config: &WorktreesConfig,
    before_remove: Option<HydrationRemovalHook<'_>>,
    existing: ExistingDependencies,
) -> Result<(), String> {
    hydrate_task_dependencies_recorded(
        worktree,
        config,
        before_remove,
        existing,
        &mut Default::default(),
    )
}

pub(super) fn hydrate_task_dependencies_recorded(
    worktree: &mut TaskWorktree,
    config: &WorktreesConfig,
    before_remove: Option<HydrationRemovalHook<'_>>,
    existing: ExistingDependencies,
    listed: &mut worktree_include::BeforeDependencies,
) -> Result<(), String> {
    let _attribution = crate::tracked_io::scope(worktree.project_id_hint.as_deref().unwrap_or(""));
    if prepare::skip_preparation(worktree, config).is_some()
        || !config.hydrate_enabled_for(&worktree.repo_root)
        || config.hydrate_strategy == HydrationStrategy::None
        || !config
            .hydrate_copy
            .iter()
            .any(|path| path == "node_modules")
        || config
            .hydrate_exclude
            .iter()
            .any(|path| path == "node_modules")
    {
        return Ok(());
    }
    node_record::forget_package_notes(worktree);
    if let Some(notice) = node_hydration::missing_inputs_notice(Path::new(&worktree.path)) {
        worktree.hydration_errors.push(notice);
        return Ok(());
    }
    let mut notes = Vec::new();
    let fingerprint = node_hydration::hydrate(
        worktree,
        config,
        before_remove,
        existing,
        &mut notes,
        listed,
    )
    .map_err(|error| node_record::failure_note(&error))?;
    worktree.hydration_errors.append(&mut notes);
    let mut manifest =
        read_hydration_manifest(&worktree.path).unwrap_or_else(|| HydrationManifest {
            version: HYDRATION_MANIFEST_VERSION,
            ..Default::default()
        });
    if manifest.node_modules.as_ref() != Some(&fingerprint) {
        manifest.node_modules = Some(fingerprint);
        manifest
            .ignored_leaves
            .retain(|path| !path.starts_with("node_modules/"));
        write_hydration_manifest(&worktree.path, &manifest)?;
    }
    ensure_hydration_excludes(&worktree.path)
}
