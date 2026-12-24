use super::super::git;

#[tokio::test(start_paused = true)]
async fn worktree_administration_wait_pulses_and_cancels_before_spawning_git() {
    use crate::call_keepalive::{blocking, testing::Recording, INTERVAL};
    use std::sync::Arc;
    use tokio::{sync::oneshot, time::Instant};

    async fn until(mut reached: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "Git lock wait did not reach its checkpoint"
            );
            tokio::task::yield_now().await;
        }
    }

    let scratch = prefrontal_test_support::ScratchDir::new("git-admin-wait");
    let repo = scratch.path().join("repo");
    let checkout = scratch.path().join("checkout");
    std::fs::create_dir(&repo).unwrap();
    let root = repo.to_str().unwrap();
    git(root, &["init", "-q"]).unwrap();
    git(
        root,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "--allow-empty",
            "-qm",
            "base",
        ],
    )
    .unwrap();

    let lock = super::super::worktree_administration_lock(&repo);
    let held = lock.lock().unwrap();
    let mut command = super::core_git_command(&repo);
    command
        .args(["worktree", "add", "-b", "waiting-launch"])
        .arg(prefrontal_process::git_path(&checkout).as_os_str());
    let wire = Arc::new(Recording::default());
    let sender = Arc::clone(&wire);
    let (entered, wait) = oneshot::channel();
    let (ended, mut result) = oneshot::channel();
    let start = Instant::now();
    let call = tokio::spawn(async move {
        blocking::run_until_cancel(Some(sender), move || {
            entered.send(()).unwrap();
            let _ = ended.send(super::super::run_core_git_command(command));
        })
        .await
        .unwrap();
    });
    wait.await.unwrap();
    tokio::time::advance(INTERVAL - std::time::Duration::from_secs(1)).await;
    assert!(wire.0.lock().unwrap().is_empty());
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    until(|| wire.0.lock().unwrap().len() == 1).await;
    tokio::time::advance(INTERVAL).await;
    until(|| wire.0.lock().unwrap().len() == 2).await;
    assert_eq!(wire.0.lock().unwrap()[0].0, start + INTERVAL);
    assert_eq!(wire.0.lock().unwrap()[1].0, start + INTERVAL * 2);

    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    let mut stopped = None;
    until(|| {
        stopped = match result.try_recv() {
            Ok(result) => Some(result),
            Err(oneshot::error::TryRecvError::Empty) => None,
            Err(error) => panic!("lost Git result: {error}"),
        };
        stopped.is_some()
    })
    .await;
    assert!(stopped
        .unwrap()
        .unwrap_err()
        .contains("tool call was cancelled"));
    assert!(!checkout.exists());
    assert!(git(root, &["show-ref", "--verify", "refs/heads/waiting-launch"]).is_err());
    drop(held);
}

#[cfg(unix)]
#[test]
fn merge_probe_removes_scratch_objects_after_timeout() {
    use super::{run_core_git, Command, Instant, MergeObjects};
    use std::time::Duration;

    let source = prefrontal_test_support::ScratchDir::new("merge-source-objects");
    let path;
    {
        use std::os::unix::ffi::OsStrExt;
        let objects = MergeObjects::new(source.path().as_os_str().as_bytes()).unwrap();
        path = objects.scratch.path().to_owned();
        let mut command = Command::new("sh");
        command.args([
            "-c",
            "echo partial > \"$GIT_OBJECT_DIRECTORY/partial\"; exec sleep 30",
        ]);
        objects.apply(&mut command);
        let error =
            run_core_git(command, None, Instant::now() + Duration::from_secs(1)).unwrap_err();
        assert!(error.contains("deadline"), "{error}");
        assert!(path.join("partial").is_file());
    }
    assert!(
        !path.exists(),
        "timed-out probe left a scratch store behind"
    );
}

#[test]
fn git_checkout_materializes_a_canonical_deep_path_and_long_ref() {
    let scratch = prefrontal_test_support::ScratchDir::new("git-checkout");
    let root = scratch.path().canonicalize().unwrap();
    let repo = root.join("repo");
    std::fs::create_dir(&repo).unwrap();
    let repo_text = repo.to_str().unwrap();
    git(repo_text, &["init", "-q", "-b", "main"]).unwrap();
    std::fs::write(repo.join(".gitattributes"), "tracked.txt text eol=lf\n").unwrap();
    std::fs::write(repo.join("tracked.txt"), "checked out\n").unwrap();
    git(repo_text, &["add", ".gitattributes", "tracked.txt"]).unwrap();
    git(
        repo_text,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-qm",
            "base",
        ],
    )
    .unwrap();

    let root_len = prefrontal_process::git_path(&root).as_os_str().len();
    let checkout = root
        .join("d".repeat(224usize.saturating_sub(root_len).max(8)))
        .join("checkout");
    let branch = format!("test/{}/{}", "r".repeat(130), "s".repeat(130));
    super::add(
        repo_text,
        checkout.to_str().unwrap(),
        &["-b", &branch],
        "HEAD",
    )
    .unwrap();

    assert_eq!(
        std::fs::read(checkout.join("tracked.txt")).unwrap(),
        b"checked out\n"
    );
    assert_eq!(
        git(checkout.to_str().unwrap(), &["branch", "--show-current"]).unwrap(),
        branch
    );
}

#[cfg(windows)]
#[test]
fn linked_git_dir_bound_counts_the_common_directory_and_collision_suffix() {
    use super::WorktreeError;
    use prefrontal_process::git_path;

    let scratch = prefrontal_test_support::ScratchDir::new("git-dir");
    let root = scratch.path().canonicalize().unwrap();
    let repo = root.join("repo");
    std::fs::create_dir(&repo).unwrap();
    let repo_text = repo.to_str().unwrap();
    git(repo_text, &["init", "-q", "-b", "main"]).unwrap();
    git(
        repo_text,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "--allow-empty",
            "-qm",
            "base",
        ],
    )
    .unwrap();

    let admin_root = repo.join(".git").join("worktrees");
    let leaf_bytes = 220 - git_path(&admin_root).to_str().unwrap().len() - 1;
    let leaf = "t".repeat(leaf_bytes);
    let checkout = root.join(&leaf);
    super::add(repo_text, checkout.to_str().unwrap(), &["--detach"], "HEAD").unwrap();
    assert!(admin_root.join(&leaf).is_dir());

    let sibling = root.join("other").join(&leaf);
    let error = super::add(
        checkout.to_str().unwrap(),
        sibling.to_str().unwrap(),
        &["--no-checkout", "-b", "new-branch"],
        "HEAD",
    )
    .unwrap_err();
    assert!(matches!(
        error,
        WorktreeError::LinkedGitDirTooLong {
            bytes: 221,
            limit: 220,
        }
    ));
    assert!(!sibling.exists());
    assert!(!admin_root.join(format!("{leaf}1")).exists());
    assert!(git(
        repo_text,
        &["show-ref", "--verify", "refs/heads/new-branch"]
    )
    .is_err());
}
