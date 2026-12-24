use super::*;
use std::fs;
use std::process::{Output, Stdio};

fn git(cwd: &Path, args: &[&str]) -> Output {
    prefrontal_process::native_git_command()
        .current_dir(cwd)
        .args(args)
        .env("GIT_CONFIG_COUNT", "0")
        .env_remove("GIT_CONFIG_PARAMETERS")
        .env("GIT_CONFIG_GLOBAL", "NUL")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

fn git_ok(cwd: &Path, args: &[&str]) {
    let output = git(cwd, args);
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

// Clean the fixture's sealed files even when a test assertion fails.
struct Unseal(PathBuf);
impl Drop for Unseal {
    fn drop(&mut self) {
        let _ = super::super::removal::prepare_checkout_removal(&self.0);
    }
}

#[test]
fn windows_sealed_hook_refuses_a_worker_push_and_survives_worktree_teardown() {
    let scratch = prefrontal_test_support::ScratchDir::new("worktree-push-protection");
    let path = scratch.path();
    let _unseal = Unseal(path.to_path_buf());
    let repo = path.join("repo");
    let checkout = path.join("worker checkout");
    let remote = path.join("remote.git");
    let cache = path.join("hook cache");
    let as_str = |p: &Path| p.to_string_lossy().into_owned();
    for dir in [&repo, &remote] {
        fs::create_dir(dir).unwrap();
    }
    git_ok(&remote, &["init", "--bare", "-q"]);
    git_ok(&repo, &["init", "-q", "-b", "main"]);
    git_ok(
        &repo,
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "--allow-empty",
            "-qm",
            "initial",
        ],
    );
    git_ok(&repo, &["remote", "add", "origin", &as_str(&remote)]);
    git_ok(
        &repo,
        &["worktree", "add", "-qb", "worker", &as_str(&checkout)],
    );

    let installer = Git {
        extra_env: vec![
            ("GIT_CONFIG_GLOBAL".into(), "NUL".into()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
        ],
        ..Git::default()
    };
    let inputs =
        install_with_hooks_root(&installer, &as_str(&repo), &as_str(&checkout), None, &cache)
            .unwrap();
    let hook = inputs
        .iter()
        .find(|path| path.ends_with("pre-push"))
        .unwrap();
    assert!(fs::metadata(hook).unwrap().permissions().readonly());
    let explicit = git(
        &checkout,
        &["push", &as_str(&remote), "HEAD:refs/heads/escaped"],
    );
    assert!(!explicit.status.success());
    assert!(
        String::from_utf8_lossy(&explicit.stderr).contains(REFUSAL),
        "{}",
        String::from_utf8_lossy(&explicit.stderr)
    );
    assert!(
        !git(&checkout, &["push", "origin", "HEAD:refs/heads/escaped"])
            .status
            .success()
    );
    assert!(
        !git(&remote, &["show-ref", "--verify", "refs/heads/escaped"])
            .status
            .success()
    );

    let local_hook = checkout.join("nested").join("sealed-hook");
    fs::create_dir(local_hook.parent().unwrap()).unwrap();
    fs::copy(hook, &local_hook).unwrap();
    assert!(fs::metadata(&local_hook).unwrap().permissions().readonly());
    super::super::removal::prepare_checkout_removal(&checkout).unwrap();
    git_ok(
        &repo,
        &["worktree", "remove", "--force", &as_str(&checkout)],
    );
    assert!(!checkout.exists());
    assert!(
        fs::metadata(hook).unwrap().permissions().readonly(),
        "the shared hook was unsealed"
    );
}

#[test]
fn windows_hydration_repairs_a_verbatim_exclude_in_a_sealed_worktree() {
    crate::git_policy::worker::with_isolated_seals(check_verbatim_exclude_repair);
}

fn check_verbatim_exclude_repair() {
    use crate::git_policy::worker::{lookup, WorkerGit};

    let scratch = prefrontal_test_support::ScratchDir::new("worktree-excludes");
    let repo = scratch.path().join("primary repo");
    let checkout = scratch.path().join("worker checkout");
    fs::create_dir(&repo).unwrap();
    git_ok(&repo, &["init", "-q", "-b", "main"]);
    git_ok(
        &repo,
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "--allow-empty",
            "-qm",
            "initial",
        ],
    );
    git_ok(&repo, &["config", "extensions.worktreeConfig", "true"]);
    git_ok(
        &repo,
        &[
            "worktree",
            "add",
            "-qb",
            "worker",
            git_path(&checkout).to_str().unwrap(),
        ],
    );
    let worker = WorkerGit::registered(&repo, &checkout, None, None, "fixture").unwrap();
    let exclude = worker.admin().join("alfonso-hydration-exclude");
    let git_exclude = git_path(&exclude);
    assert_ne!(git_exclude.as_ref(), exclude.as_path());
    fs::write(&exclude, format!("user-only\n{HYDRATION_EXCLUDE_MARKER}")).unwrap();
    git_ok(
        &checkout,
        &[
            "config",
            "--worktree",
            EXCLUDES_FILE,
            exclude.to_str().unwrap(),
        ],
    );
    worker.publish_seal().unwrap();
    let discovered = lookup(&checkout)
        .unwrap()
        .expect("fixture has a worker seal");
    assert_eq!(discovered.admin(), worker.admin());

    hydration_excludes_with(
        checkout.to_str().unwrap(),
        HydrationExcludesCheck::Always,
        |_| Ok((BTreeSet::from(["generated.txt".into()]), BTreeSet::new())),
    )
    .unwrap();

    let configured = git(&checkout, &["config", "--worktree", "--get", EXCLUDES_FILE]);
    assert!(configured.status.success(), "{configured:?}");
    assert_eq!(
        String::from_utf8_lossy(&configured.stdout).trim_end_matches(['\r', '\n']),
        git_exclude.to_str().unwrap()
    );
    for path in ["generated.txt", "user-only"] {
        git_ok(&checkout, &["check-ignore", "-q", "--", path]);
    }
    assert_eq!(
        git(&checkout, &["check-ignore", "-q", "--", "authored.txt"])
            .status
            .code(),
        Some(1)
    );
    assert_eq!(
        git(&repo, &["check-ignore", "-q", "--", "generated.txt"])
            .status
            .code(),
        Some(1)
    );
    worker.validate().unwrap();
}

#[test]
fn windows_publish_refuses_an_unsealed_hook_generation() {
    let scratch = prefrontal_test_support::ScratchDir::new("unsealed-hook");
    let path = scratch.path();
    let _unseal = Unseal(path.to_path_buf());
    let scripts = BTreeMap::from([("pre-push".into(), "#!/bin/sh\nexit 1\n".into())]);
    let damaged = publish_hooks(path, &scripts).unwrap();
    super::super::removal::prepare_checkout_removal(&damaged).unwrap();
    let refusal = validate_hooks(&damaged, &scripts).unwrap_err();
    assert!(refusal.contains("not read-only"), "{refusal}");
    let replacement = publish_hooks(path, &scripts).unwrap();
    assert_ne!(replacement, damaged);
    validate_hooks(&replacement, &scripts).unwrap();
}
