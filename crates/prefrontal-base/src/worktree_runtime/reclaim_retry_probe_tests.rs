use super::*;

#[test]
fn disk_refusals_only_probe_fingerprints_when_the_retry_compares_them() {
    use super::super::activity::{
        cwd_probe_count_for_test, simulate_worktree_activity, TestBuildRecency, TestCwdProbe,
    };
    use crate::worktree::git_spawn_count_for_test;

    fn git(root: &Path, args: &[&str]) -> String {
        let output = worktree::core_git_command(root)
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "-c",
                "commit.gpgSign=false",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    let scratch = prefrontal_test_support::ScratchDir::new("reclaim-refusal-probes");
    let repo = scratch.join("repo");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init"]);
    git(&repo, &["commit", "--allow-empty", "-m", "base"]);
    let base = git(&repo, &["rev-parse", "HEAD"]);

    for (reason, compares) in [
        ("cleanup_deferred", false),
        ("pool_owner_check_failed", false),
        ("commits_not_integrated", true),
        ("uncommitted_changes", true),
        ("task_is_live", true),
    ] {
        let path = scratch.join(reason);
        git(
            &repo,
            &["worktree", "add", "-b", reason, path.to_str().unwrap()],
        );
        let worktree: TaskWorktree = serde_json::from_value(serde_json::json!({
            "path": path, "branch": reason, "baseSha": base, "repoRoot": repo,
        }))
        .unwrap();
        worktree.seal_new_git_metadata().unwrap();
        let _activity =
            simulate_worktree_activity(&path, TestCwdProbe::Idle, TestBuildRecency::NoBuildOutput);
        let start = |now| {
            Attempt::begin(
                &path,
                Some(&worktree),
                "bg_retained",
                "closed".into(),
                Some("refs/heads/not-present".into()),
                now,
                Leg::Disk,
            )
        };
        let attempt = start(0).expect("new disk attempt admitted");
        *attempt.refusal_handle().lock().unwrap() = reason.into();
        git(&path, &["commit", "--allow-empty", "-m", "preserved work"]);
        let preserved = git(&path, &["rev-parse", "HEAD"]);
        let probes = || (git_spawn_count_for_test(), cwd_probe_count_for_test());
        let delta = |(git, cwd)| (probes().0 - git, probes().1 - cwd);
        let before = probes();
        drop(attempt);
        assert_eq!(
            delta(before),
            if compares { (5, 1) } else { (0, 0) },
            "{reason}"
        );

        retained()
            .lock()
            .unwrap()
            .remove(&record_path(&path, Leg::Disk));
        let record = load(&path, Leg::Disk).unwrap();
        assert_eq!(record.refusal, reason);
        assert_eq!(record.failures, 1);
        assert_eq!(record.not_before_ms, 2 * HOUR_MS);
        assert!(!record.deferred && !record.removal_failed);
        assert_eq!(record.deferrals, 0);
        assert!(start(record.not_before_ms - 1).is_none());
        let before = probes();
        if compares {
            assert_eq!(
                record.inputs.branch_tip.as_deref(),
                Some(preserved.as_str())
            );
            assert_eq!(record.inputs.status.as_deref(), Some(""));
            assert!(
                start(record.not_before_ms).is_none(),
                "{reason}: unchanged fingerprint"
            );
            assert_eq!(delta(before), (5, 1), "{reason}");
            let next = load(&path, Leg::Disk).unwrap().not_before_ms;
            std::fs::write(path.join("new-dirt"), "changed inputs").unwrap();
            start(next)
                .expect("changed fingerprint should readmit")
                .abandon();
        } else {
            assert_eq!(record.inputs, Inputs::default());
            start(record.not_before_ms)
                .expect("cooldown elapsed")
                .abandon();
            assert_eq!(delta(before), (0, 0), "{reason}");
        }
    }
}
