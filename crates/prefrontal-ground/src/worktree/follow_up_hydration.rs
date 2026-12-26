use super::*;

#[derive(Debug)]
pub enum FollowUpHydrationError {
    CheckoutPending,
    Cancelled,
    Failed(String),
}

/// Copy follow-up inputs within the launch byte limits. Standing project
/// configuration is not copied unless the prompt names it.
pub fn hydrate_follow_up_context(
    worktree: &TaskWorktree,
    prompt: &str,
) -> Result<Option<String>, FollowUpHydrationError> {
    hydrate_follow_up_context_checked(worktree, prompt, || true)
}

pub fn hydrate_follow_up_context_checked(
    worktree: &TaskWorktree,
    prompt: &str,
    mut continue_work: impl FnMut() -> bool,
) -> Result<Option<String>, FollowUpHydrationError> {
    if !continue_work() {
        return Err(FollowUpHydrationError::Cancelled);
    }
    let _attribution = crate::tracked_io::scope(worktree.project_id_hint.as_deref().unwrap_or(""));
    let selected = hydration_context::launch_paths(
        &worktree.repo_root,
        Some(prompt),
        None,
        &Default::default(),
        None,
    )
    .map_err(FollowUpHydrationError::Failed)?;
    let mut skipped = selected.skipped;
    let named = selected.named_files.into_iter().collect::<BTreeMap<_, _>>();
    let copied = if named.is_empty() {
        BTreeMap::new()
    } else {
        // The planned path may not exist yet; launch may reuse a checkout at a different path.
        if worktree.pending_create {
            return Err(FollowUpHydrationError::CheckoutPending);
        }
        let config = WorktreesConfig {
            hydrate_copy: named.keys().cloned().collect(),
            hydrate_exclude: Vec::new(),
            ..Default::default()
        };
        let mut cancelled = false;
        let (paths, errors) = hydrate_worktree_with_refresh(
            &worktree.repo_root,
            &worktree.path,
            Some(worktree),
            &config,
            None,
            false,
            ExistingDependencies::Keep,
            &mut Default::default(),
            Some(&mut skipped),
            true,
            Some(&named),
            &mut || {
                cancelled = !continue_work();
                !cancelled
            },
        );
        if cancelled {
            return Err(FollowUpHydrationError::Cancelled);
        }
        if !errors.is_empty() {
            return Err(FollowUpHydrationError::Failed(errors.join("; ")));
        }
        let omitted: BTreeSet<_> = skipped.iter().map(|entry| entry.path.as_str()).collect();
        let paths: BTreeSet<_> = paths.into_iter().collect();
        let (copied, uncopied): (BTreeMap<_, _>, BTreeMap<_, _>) = named
            .into_iter()
            .partition(|(path, _)| paths.contains(path));
        let unreported: Vec<_> = uncopied
            .into_iter()
            .filter(|(path, _)| !omitted.contains(path.as_str()))
            .map(|(path, size)| {
                HydrationOmission::new(
                    path,
                    Some(size),
                    "changed in your checkout while it was being copied; name it again",
                )
            })
            .collect();
        skipped.extend(unreported);
        copied
    };
    Ok(render_hydration_notice(
        &worktree.repo_root,
        copied,
        &skipped,
        Some(&selected.explicit),
    ))
}
