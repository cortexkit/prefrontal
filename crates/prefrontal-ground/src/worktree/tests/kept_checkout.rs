//! A person can save into a worker's checkout until the moment it's deleted.

use super::leftovers_patch::Fixture;
use super::*;

/// What a removal left beside the checkout's path.
fn siblings(fixture: &Fixture) -> Vec<String> {
    let name = fixture.checkout().file_name().unwrap().to_str().unwrap();
    std::fs::read_dir(fixture.checkout().parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|entry| {
            entry.starts_with(name)
                && (entry.ends_with(".moved-aside") || entry.ends_with(".deleting"))
        })
        .collect()
}

/// Save the way editors do: into a new file that then takes the old one's place.
fn save(path: &Path, text: &str) {
    let new = path.with_extension("tmp");
    std::fs::write(&new, text).unwrap();
    std::fs::rename(&new, path).unwrap();
}

#[test]
fn a_save_after_the_work_was_kept_keeps_the_checkout() {
    for (case, saved) in [
        ("clean", "README.md"),
        ("leftovers", "README.md"),
        ("leftovers", "draft.txt"),
        ("submodule", "library/README.md"),
    ] {
        let fixture = Fixture::new("kept-late-save");
        match case {
            // A released untracked file stays behind and makes Git refuse the plain removal.
            "leftovers" => std::fs::write(fixture.checkout().join("draft.txt"), "draft\n").unwrap(),
            "submodule" => fixture.add_submodule(),
            _ => {}
        }
        let kept = KeptCheckout::observe(&fixture.wt);
        let saved = fixture.checkout().join(saved);
        save(&saved, "saved by hand\n");

        let refused = remove_kept_worktree_after_teardown(&kept, true);

        assert!(!refused.removed, "{case}: {refused:?}");
        let error = refused.error.unwrap();
        assert!(
            error.starts_with("checkout_changed_during_removal: "),
            "{case}: {error}"
        );
        assert_eq!(std::fs::read_to_string(&saved).unwrap(), "saved by hand\n");
        assert!(branch_head_sha(&fixture.wt.repo_root, &fixture.wt.branch).is_some());

        // Seen this time, the same files no longer stand in the way.
        let removed = remove_task_worktree(&fixture.wt, true);
        assert!(
            removed.removed && removed.branch_deleted,
            "{case}: {removed:?}"
        );
        assert!(!fixture.checkout().exists());
        assert_eq!(siblings(&fixture), Vec::<String>::new(), "{case}");
    }
}

#[test]
fn a_new_ignored_script_after_preservation_keeps_the_checkout() {
    let fixture = Fixture::new("kept-late-script");
    std::fs::write(
        Path::new(&fixture.wt.repo_root).join(".git/info/exclude"),
        ".cortexkit/\n",
    )
    .unwrap();
    let kept = KeptCheckout::observe(&fixture.wt);
    let script = fixture.checkout().join(".cortexkit/scripts/check.py");
    std::fs::create_dir_all(script.parent().unwrap()).unwrap();
    save(&script, "saved by hand\n");

    let refused = remove_kept_worktree_after_teardown(&kept, true);
    assert!(!refused.removed, "{refused:?}");
    assert!(refused
        .error
        .unwrap()
        .starts_with("checkout_changed_during_removal: "));
    assert_eq!(std::fs::read_to_string(script).unwrap(), "saved by hand\n");
}

#[test]
fn a_commit_after_the_tip_was_kept_keeps_its_branch() {
    let fixture = Fixture::new("kept-late-commit");
    let tip = branch_head_sha(&fixture.wt.repo_root, &fixture.wt.branch).unwrap();
    let kept = KeptCheckout::observe(&fixture.wt).with_branch_tip(Some(tip));
    let late = fixture_commit(fixture.checkout(), "late.txt", "committed by hand\n");

    let result = remove_kept_worktree_after_teardown(&kept, true);

    // Git has every file of the clean checkout, so only the branch has to stay.
    assert!(result.removed && !result.branch_deleted, "{result:?}");
    assert_eq!(
        branch_head_sha(&fixture.wt.repo_root, &fixture.wt.branch),
        Some(late)
    );
}

#[test]
fn a_checkout_left_beside_its_path_by_a_stopped_removal_comes_back() {
    let fixture = Fixture::new("kept-stopped-removal");
    let draft = fixture.checkout().join("draft.txt");
    std::fs::write(&draft, "draft\n").unwrap();
    let aside = format!("{}.moved-aside", fixture.wt.path);
    std::fs::rename(fixture.checkout(), &aside).unwrap();

    let removed = remove_task_worktree(&fixture.wt, true);
    assert!(removed.removed && removed.branch_deleted, "{removed:?}");
    assert_eq!(siblings(&fixture), Vec::<String>::new());

    let fixture = Fixture::new("kept-stopped-removal-continued");
    let draft = fixture.checkout().join("draft.txt");
    std::fs::write(&draft, "draft\n").unwrap();
    let aside = format!("{}.moved-aside", fixture.wt.path);
    std::fs::rename(fixture.checkout(), &aside).unwrap();
    recreate_task_worktree_from_branch(
        &fixture.wt,
        &WorktreesConfig {
            hydrate_enabled: false,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(std::fs::read_to_string(&draft).unwrap(), "draft\n");
}
