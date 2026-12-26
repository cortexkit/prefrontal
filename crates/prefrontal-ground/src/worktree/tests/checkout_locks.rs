use super::*;

struct CheckoutFixture {
    _scratch: prefrontal_test_support::ScratchDir,
    repo: PathBuf,
    cfg: WorktreesConfig,
}

impl CheckoutFixture {
    fn new() -> Self {
        let scratch = prefrontal_test_support::ScratchDir::new("checkout-locks");
        let root = scratch.path().canonicalize().unwrap();
        let repo = root.join("repo");
        std::fs::create_dir(&repo).unwrap();
        init_repo(&repo);
        let cfg = WorktreesConfig {
            root: Some(root.join("worktrees").to_string_lossy().into_owned()),
            hydrate_enabled: false,
            ..Default::default()
        };
        Self {
            _scratch: scratch,
            repo,
            cfg,
        }
    }

    fn register_pending(&self, add_options: &[&str]) -> TaskWorktree {
        let planned = plan_task_worktree(
            &self.cfg,
            "bg_checkout_lock",
            "checkout lock",
            &self.repo.to_string_lossy(),
        )
        .unwrap()
        .unwrap();
        assert!(planned.pending_create);
        let checkout = prefrontal_process::git_path_str(&planned.path);
        let mut args = vec!["worktree", "add"];
        args.extend_from_slice(add_options);
        args.extend(["-b", &planned.branch, &checkout, &planned.base_sha]);
        git(&planned.repo_root, &args).unwrap();
        planned
    }
}

fn checkout_admin_dir(wt: &TaskWorktree) -> PathBuf {
    PathBuf::from(git(&wt.path, &["rev-parse", "--absolute-git-dir"]).unwrap())
}

/// Lock the checkout through Git so the fixture holds the bytes Git itself writes
/// (its `write_file()` appends one trailing newline) rather than a hand-typed string.
fn lock_with_git_reason(wt: &TaskWorktree, reason: &str) {
    let checkout = prefrontal_process::git_path_str(&wt.path);
    git(
        &wt.repo_root,
        &["worktree", "lock", "--reason", reason, &checkout],
    )
    .unwrap();
}

#[test]
fn launch_retry_clears_initializing_lock_on_complete_checkout() {
    let fixture = CheckoutFixture::new();
    let planned = fixture.register_pending(&[]);
    let lock = checkout_admin_dir(&planned).join("locked");
    lock_with_git_reason(&planned, "initializing");
    assert_eq!(
        std::fs::read(&lock).unwrap(),
        b"initializing\n",
        "the fixture must hold the bytes Git itself writes"
    );

    let adopted = materialize_task_worktree(&fixture.cfg, planned).unwrap();

    assert!(!adopted.pending_create);
    assert!(!lock.exists(), "adoption left Git's initializing lock");
}

#[test]
fn reclaim_removes_checkout_with_initializing_lock() {
    let fixture = CheckoutFixture::new();
    let planned = fixture.register_pending(&[]);
    let wt = materialize_task_worktree(&fixture.cfg, planned).unwrap();
    let admin = checkout_admin_dir(&wt);
    lock_with_git_reason(&wt, "initializing");

    let removal = remove_task_worktree(&wt, true);

    assert!(removal.removed, "{removal:?}");
    assert!(removal.branch_deleted, "{removal:?}");
    assert!(!Path::new(&wt.path).exists());
    assert!(!admin.exists());
}

#[test]
fn launch_retry_recreates_missing_tracked_files_before_unlock() {
    let fixture = CheckoutFixture::new();
    let planned = fixture.register_pending(&["--no-checkout"]);
    let readme = Path::new(&planned.path).join("README.md");
    let lock = checkout_admin_dir(&planned).join("locked");
    assert!(!readme.exists());
    lock_with_git_reason(&planned, "initializing");

    let adopted = materialize_task_worktree(&fixture.cfg, planned).unwrap();

    assert!(!adopted.pending_create);
    assert_eq!(std::fs::read(readme).unwrap(), b"hello\n");
    assert!(!lock.exists());
}

#[cfg(unix)]
#[test]
fn launch_retry_repairs_interrupted_add_under_german_locale() {
    const CHILD: &str = "PREFRONTAL_TEST_TRANSLATED_GIT";
    if std::env::var_os(CHILD).is_none() {
        // Run only this test with a different locale and PATH, without changing either for peers.
        let bin = prefrontal_test_support::ScratchDir::new("translated-git-shim");
        prefrontal_test_support::write_fake_tool(
            bin.path(),
            "git",
            br#"#!/bin/sh
export PATH="${PATH#*:}"
case " $* " in
  *' worktree add '*)
    git "$@" || exit $?
    for arg do checkout=${last-}; last=$arg; done
    # Simulate Git leaving its translated initialization marker after registration.
    if [ "$LC_ALL" = C ] && [ "${LANGUAGE-unset}" = '' ]; then
        reason=initializing
    elif [ "$LANG" = de_DE.UTF-8 ]; then
        reason=initialisiere
    else
        exit 2
    fi
    exec git worktree lock --reason "$reason" "$checkout"
    ;;
  *) exec git "$@" ;;
esac
"#,
        )
        .unwrap();
        let path = std::env::var_os("PATH").unwrap();
        let child_path = std::env::join_paths(
            std::iter::once(bin.path().to_path_buf()).chain(std::env::split_paths(&path)),
        )
        .unwrap();
        let output = prefrontal_process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
            .args([
                "--exact",
                "worktree::tests::checkout_locks::launch_retry_repairs_interrupted_add_under_german_locale",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("PATH", child_path)
            .env("LANG", "de_DE.UTF-8")
            .env("LC_ALL", "de_DE.UTF-8")
            .env("LANGUAGE", "de")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed;"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let fixture = CheckoutFixture::new();
    let planned = fixture.register_pending(&["--no-checkout"]);
    let lock = checkout_admin_dir(&planned).join("locked");
    assert!(lock.exists(), "the interrupted add must leave a lock");
    let adopted = materialize_task_worktree(&fixture.cfg, planned).unwrap();
    assert!(!adopted.pending_create);
    assert_eq!(
        std::fs::read(Path::new(&adopted.path).join("README.md")).unwrap(),
        b"hello\n"
    );
    assert!(!lock.exists(), "adoption left Git's initializing lock");
}

#[test]
fn failed_checkout_repair_stays_locked_but_does_not_block_reclaim() {
    let fixture = CheckoutFixture::new();
    let planned = fixture.register_pending(&["--no-checkout"]);
    let admin = checkout_admin_dir(&planned);
    let lock = admin.join("locked");
    lock_with_git_reason(&planned, "initializing");
    std::fs::write(admin.join("index.lock"), "").unwrap();

    let error = materialize_task_worktree(&fixture.cfg, planned.clone()).unwrap_err();
    assert!(
        error.to_string().contains("finish initializing worktree"),
        "{error}"
    );
    assert_eq!(
        std::fs::read(&lock).unwrap(),
        b"initializing\n",
        "Git writes its in-flight marker with one trailing newline"
    );

    let removal = remove_task_worktree(&planned, true);
    assert!(removal.removed && removal.branch_deleted, "{removal:?}");
    assert!(!admin.exists());
}

#[test]
fn reclaim_drops_an_absent_registration_with_initializing_lock() {
    let fixture = CheckoutFixture::new();
    let planned = fixture.register_pending(&[]);
    let wt = materialize_task_worktree(&fixture.cfg, planned).unwrap();
    let admin = checkout_admin_dir(&wt);
    lock_with_git_reason(&wt, "initializing");
    std::fs::remove_dir_all(&wt.path).unwrap();

    let removal = remove_task_worktree(&wt, true);

    assert!(removal.removed && removal.branch_deleted, "{removal:?}");
    assert!(!admin.exists());
}

#[test]
fn operator_lock_is_honored_on_adoption_and_reclaim() {
    let fixture = CheckoutFixture::new();
    let planned = fixture.register_pending(&[]);
    let lock = checkout_admin_dir(&planned).join("locked");
    lock_with_git_reason(&planned, "operator hold");
    let original = std::fs::read(&lock).unwrap();

    let err = materialize_task_worktree(&fixture.cfg, planned.clone()).unwrap_err();
    assert!(err.to_string().contains("operator hold"), "{err}");
    let removal = remove_task_worktree(&planned, true);
    assert!(!removal.removed && !removal.branch_deleted, "{removal:?}");
    assert!(removal.error.unwrap().contains("operator hold"));

    assert!(Path::new(&planned.path).join("README.md").is_file());
    assert_eq!(std::fs::read(&lock).unwrap(), original);
    assert_eq!(
        branch_head_sha(&planned.repo_root, &planned.branch).as_deref(),
        Some(planned.checkout_sha())
    );

    std::fs::remove_dir_all(&planned.path).unwrap();
    let removal = remove_task_worktree(&planned, true);
    assert!(!removal.removed && !removal.branch_deleted, "{removal:?}");
    assert_eq!(std::fs::read(lock).unwrap(), original);
}

#[test]
fn pool_adoption_resets_before_unlock_and_preserves_custom_locks() {
    let fixture = CheckoutFixture::new();
    let planned = fixture.register_pending(&["--no-checkout"]);
    let lock = checkout_admin_dir(&planned).join("locked");
    let readme = Path::new(&planned.path).join("README.md");
    let materialize = || {
        materialize_pool_worktree(
            &planned.repo_root,
            &planned.path,
            &planned.branch,
            &planned.base_sha,
        )
    };
    // A custom reason that merely starts with Git's marker is still an operator lock.
    lock_with_git_reason(&planned, "initializing later");
    let custom_reason = std::fs::read(&lock).unwrap();

    let error = materialize().unwrap_err();
    assert!(error.to_string().contains("initializing later"), "{error}");
    assert_eq!(std::fs::read(&lock).unwrap(), custom_reason);
    assert!(!readme.exists());

    // Git refuses to lock an already-locked checkout, so unlock through Git before
    // re-locking with its own marker bytes for the repair half of the test.
    let checkout = prefrontal_process::git_path_str(&planned.path);
    git(&planned.repo_root, &["worktree", "unlock", &checkout]).unwrap();
    lock_with_git_reason(&planned, "initializing");
    materialize().unwrap();
    assert_eq!(std::fs::read(readme).unwrap(), b"hello\n");
    assert!(!lock.exists());
}

#[test]
fn launch_and_reclaim_leave_initializing_lock_while_add_is_in_flight() {
    let fixture = CheckoutFixture::new();
    let planned = fixture.register_pending(&[]);
    let lock = checkout_admin_dir(&planned).join("locked");
    lock_with_git_reason(&planned, "initializing");

    // Hold the same path guard as `git worktree add` without timing a real checkout.
    let _active = checkout_lock::CheckoutOperation::claim(&planned.path).unwrap();
    let error = materialize_task_worktree(&fixture.cfg, planned.clone()).unwrap_err();
    assert!(
        error.to_string().contains("operation in progress"),
        "{error}"
    );
    let removal = remove_task_worktree(&planned, false);
    assert!(!removal.removed, "{removal:?}");
    assert!(removal.error.unwrap().contains("operation in progress"));
    assert_eq!(
        std::fs::read(&lock).unwrap(),
        b"initializing\n",
        "Git writes its in-flight marker with one trailing newline"
    );
}

#[test]
fn launch_retry_does_not_reset_a_changed_branch_tip() {
    let fixture = CheckoutFixture::new();
    let planned = fixture.register_pending(&[]);
    let checkout = Path::new(&planned.path);
    let lock = checkout_admin_dir(&planned).join("locked");
    fixture_git(
        checkout,
        &["commit", "--allow-empty", "-qm", "keep this commit"],
    );
    let tip = branch_head_sha(&planned.repo_root, &planned.branch).unwrap();
    lock_with_git_reason(&planned, "initializing");

    let error = materialize_task_worktree(&fixture.cfg, planned.clone()).unwrap_err();

    assert!(
        error.to_string().contains("unexpected branch tip"),
        "{error}"
    );
    assert_eq!(
        branch_head_sha(&planned.repo_root, &planned.branch).unwrap(),
        tip
    );
    assert_eq!(
        std::fs::read(lock).unwrap(),
        b"initializing\n",
        "Git writes its in-flight marker with one trailing newline"
    );
}

#[test]
fn a_checkout_has_many_readers_or_one_operation() {
    let scratch = prefrontal_test_support::ScratchDir::new("checkout-readers");
    let checkout = scratch.path().join("checkout");
    let path = checkout.to_str().unwrap();
    let first = hold_checkout(path).unwrap();
    let second = hold_checkout(path).unwrap();
    drop(first);
    assert!(
        checkout_lock::CheckoutOperation::claim_path(&checkout).is_err(),
        "one reader is left"
    );
    drop(second);
    let removal = checkout_lock::CheckoutOperation::claim_path(&checkout).unwrap();
    assert!(hold_checkout(path).is_none());
    drop(removal);
    assert!(hold_checkout(path).is_some());
}
