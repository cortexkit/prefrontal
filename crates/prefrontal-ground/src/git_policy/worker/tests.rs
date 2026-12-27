use super::*;

struct Fixture {
    _scratch: tempfile::TempDir,
    worker: WorkerGit,
    primary: PathBuf,
    base: String,
}

fn git(root: &Path, args: &[&str]) -> String {
    let output = crate::git_policy::internal_command(root, OsStr::new("git"))
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn worker_output(worker: &WorkerGit, args: &[&str]) -> Result<std::process::Output, String> {
    let mut command = worker.command(OsStr::new("git"), OsStr::new(args[0]))?;
    crate::git_policy::add_internal_args(&mut command, args.iter().map(OsStr::new));
    command.env("GIT_CONFIG_GLOBAL", "/dev/null");
    command.output().map_err(|e| e.to_string())
}

impl Fixture {
    fn new() -> Self {
        let fixture = Self::legacy();
        fixture.worker.seal_new_checkout().unwrap();
        fixture
    }

    fn legacy() -> Self {
        let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let primary = scratch.path().join("primary");
        fs::create_dir(&primary).unwrap();
        git(&primary, &["init", "-q", "-b", "main"]);
        git(
            &primary,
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
        );
        let base = git(&primary, &["rev-parse", "HEAD"]);
        let worker_path = scratch.path().join("worker");
        git(&primary, &["config", "extensions.worktreeConfig", "true"]);
        git(
            &primary,
            &[
                "worktree",
                "add",
                "-qb",
                "task",
                worker_path.to_str().unwrap(),
            ],
        );
        let worker =
            WorkerGit::registered(&primary, &worker_path, None, Some(&base), "fixture").unwrap();
        Self {
            _scratch: scratch,
            worker,
            primary,
            base,
        }
    }

    fn config(&self, contents: &str) {
        fs::write(self.worker.admin().join("config.worktree"), contents).unwrap();
    }

    fn trusted_config(&self, contents: &str) {
        self.config(contents);
        self.worker.seal_new_checkout().unwrap();
    }

    fn effective(&self, key: &str) -> String {
        let output = worker_output(&self.worker, &["config", "--get", key]).unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }
}

#[test]
fn discovery_notices_seal_and_marker_changes_without_probing_non_workers() {
    seal::with_isolated_seals(check_seal_and_marker_changes_without_probing_non_workers);
}

fn check_seal_and_marker_changes_without_probing_non_workers() {
    let f = Fixture::legacy();
    let checkout = f.worker.checkout();
    let path = seal::seal_path(checkout);
    let known = path.with_extension("known");
    assert!(lookup(checkout).unwrap().is_none());

    f.worker.seal_new_checkout().unwrap();
    assert_eq!(lookup(checkout).unwrap().unwrap().checkout(), checkout);
    let bytes = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    assert!(lookup(checkout)
        .err()
        .unwrap()
        .contains("no protected Git metadata seal"));
    fs::remove_file(&known).unwrap();
    assert!(lookup(checkout).unwrap().is_none());

    // An on-disk change outside the seal writers must refresh the name index too.
    let seals = path.parent().unwrap();
    let before = directory_mtime(seals);
    fs::write(&path, bytes).unwrap();
    change_directory_mtime(seals, before);
    assert_eq!(lookup(checkout).unwrap().unwrap().checkout(), checkout);
    fs::remove_file(&path).unwrap();
    assert!(lookup(checkout).unwrap().is_none());

    let nested = f.primary.join("a/b/c");
    fs::create_dir_all(&nested).unwrap();
    assert!(lookup(&nested).unwrap().is_none());
    seal::FILE_PROBES.set(0);
    for candidate in [&f.primary, &nested] {
        assert!(lookup(candidate).unwrap().is_none());
    }
    assert_eq!(seal::FILE_PROBES.get(), 0);
}

#[test]
fn discovery_does_not_relist_seal_names_after_each_renewal() {
    seal::with_isolated_seals(check_seal_name_listings_after_renewal);
}

fn check_seal_name_listings_after_renewal() {
    let f = Fixture::new();
    let primary = f.primary.canonicalize().unwrap();
    let external = Fixture::new();
    let external_checkout = external.worker.checkout();
    let external_path = seal::seal_path(external_checkout);
    let dir = external_path.parent().unwrap();
    let external_seal = fs::read(&external_path).unwrap();
    let before_removal = directory_mtime(dir);
    fs::remove_file(external_path.with_extension("known")).unwrap();
    fs::remove_file(&external_path).unwrap();
    change_directory_mtime(dir, before_removal);

    seal::NAME_LISTINGS.set(0);
    assert!(lookup(external_checkout).unwrap().is_none());
    assert_eq!(seal::NAME_LISTINGS.get(), 1);
    seal::FILE_PROBES.set(0);
    assert!(lookup(&primary).unwrap().is_none());
    assert_eq!(seal::FILE_PROBES.get(), 0, "confirmed misses skip probes");

    const RENEWALS: usize = 20;
    seal::NAME_LISTINGS.set(0);
    let mut lookup_probes = 0;
    for _ in 0..RENEWALS {
        f.worker.config_written_by_core().unwrap();
        seal::FILE_PROBES.set(0);
        assert!(lookup(&primary).unwrap().is_none());
        lookup_probes += seal::FILE_PROBES.get();
    }
    assert_eq!(seal::NAME_LISTINGS.get(), 0);
    assert_eq!(lookup_probes, RENEWALS * primary.ancestors().count());

    let before_restore = directory_mtime(dir);
    fs::write(&external_path, external_seal).unwrap();
    change_directory_mtime(dir, before_restore);
    assert_eq!(
        lookup(external_checkout).unwrap().unwrap().checkout(),
        external_checkout
    );
    assert_eq!(
        seal::NAME_LISTINGS.get(),
        1,
        "an unexplained stamp change relists"
    );
    seal::FILE_PROBES.set(0);
    assert!(lookup(&primary).unwrap().is_none());
    assert_eq!(seal::FILE_PROBES.get(), 0);
}

fn directory_mtime(dir: &Path) -> std::time::SystemTime {
    fs::symlink_metadata(dir).unwrap().modified().unwrap()
}

fn set_directory_mtime(dir: &Path, time: std::time::SystemTime) {
    #[cfg(unix)]
    let file = fs::File::open(dir).unwrap();
    #[cfg(windows)]
    let file = {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_WRITE_ATTRIBUTES,
        };
        fs::OpenOptions::new()
            .access_mode(FILE_WRITE_ATTRIBUTES)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(dir)
            .unwrap()
    };
    file.set_modified(time).unwrap();
}

fn change_directory_mtime(dir: &Path, previous: std::time::SystemTime) {
    // Consecutive directory edits can share a timestamp. This fixture tests an
    // observable external stamp change without relying on the filesystem clock.
    set_directory_mtime(dir, previous - std::time::Duration::from_secs(60));
    assert_ne!(directory_mtime(dir), previous);
}

#[cfg(windows)]
#[test]
fn discovery_refuses_a_removed_seal_without_relisting_at_equal_mtime() {
    seal::with_isolated_seals(|| {
        let f = Fixture::new();
        let checkout = f.worker.checkout();
        let path = seal::seal_path(checkout);
        let dir = path.parent().unwrap();
        seal::NAME_LISTINGS.set(0);
        assert!(lookup(checkout).unwrap().is_some());
        assert_eq!(seal::NAME_LISTINGS.get(), 1);

        let modified = directory_mtime(dir);
        fs::remove_file(&path).unwrap();
        set_directory_mtime(dir, modified);
        assert_eq!(directory_mtime(dir), modified);

        let error = lookup(checkout).unwrap_err();
        assert!(error.contains("no protected Git metadata seal"), "{error}");
        assert_eq!(seal::NAME_LISTINGS.get(), 1, "reuse the cached name index");
    });
}

#[test]
fn worker_git_seal_pair_is_deleted_by_task_and_pool_removal() {
    use crate::worktree::{
        create_task_worktree, discard_pool_worktree, remove_task_worktree, WorktreesConfig,
    };

    let f = Fixture::legacy();
    let config = WorktreesConfig {
        root: Some(
            f._scratch
                .path()
                .join("managed")
                .to_string_lossy()
                .into_owned(),
        ),
        hydrate_enabled: false,
        ..Default::default()
    };
    for (task, pool_removal) in [("bg_seal_task", false), ("bg_seal_pool", true)] {
        let wt = create_task_worktree(&config, task, "seal", &f.primary.to_string_lossy())
            .unwrap()
            .unwrap();
        let worker = WorkerGit::from_task(&wt, task).unwrap();
        let path = worker.checkout();
        let json = seal::seal_path(path);
        let known = json.with_extension("known");
        assert!(json.is_file() && known.is_file());
        assert_eq!(
            require(path)
                .unwrap()
                .text(&["rev-parse", "HEAD"])
                .unwrap()
                .trim(),
            f.base
        );
        if pool_removal {
            discard_pool_worktree(&wt.repo_root, &wt.path, &wt.branch).unwrap();
        } else {
            assert!(remove_task_worktree(&wt, true).removed);
        }
        assert!(!path.exists() && !worker.admin().exists());
        assert!(
            !json.exists() && !known.exists(),
            "seal outlived removed checkout {task}"
        );
        assert!(lookup(path).unwrap().is_none());
        assert!(require(path).is_err());
        assert!(
            worker.validate().is_err(),
            "a stale handle cannot re-enroll"
        );
        assert!(!json.exists() && !known.exists());
    }
}

#[test]
fn git_policy_reports_missing_recorded_checkout() {
    let f = Fixture::new();
    fs::remove_dir_all(&f.worker.checkout).unwrap();

    let refusal = lookup(&f.worker.checkout).err().unwrap();
    assert!(
        refusal.contains("recorded checkout directory is missing"),
        "{refusal}"
    );
}

#[cfg(unix)]
#[test]
fn git_policy_reports_symlink_replacement_as_changed_recorded_checkout() {
    let f = Fixture::new();
    fs::remove_dir_all(&f.worker.checkout).unwrap();

    for destination in [f.primary.clone(), f._scratch.path().join("absent")] {
        std::os::unix::fs::symlink(destination, &f.worker.checkout).unwrap();
        let refusal = lookup(&f.worker.checkout).err().unwrap();
        assert!(
            refusal.contains("recorded checkout path changed"),
            "{refusal}"
        );
        fs::remove_file(&f.worker.checkout).unwrap();
    }
}

#[cfg(windows)]
#[test]
fn git_policy_keeps_the_seal_for_a_checkout_named_without_a_verbatim_prefix() {
    let f = Fixture::new();
    let ordinary = prefrontal_process::git_path(&f.worker.checkout);
    assert!(lookup(&ordinary).unwrap().is_some());

    fs::rename(&f.worker.checkout, f._scratch.path().join("previous")).unwrap();
    crate::worktree::hydration_fs::windows::junction_for_test(&f.primary, &ordinary);
    let refusal = lookup(&ordinary).err().unwrap();
    assert!(
        refusal.contains("recorded checkout path changed"),
        "{refusal}"
    );
}

#[test]
fn git_policy_enrolls_a_legacy_checkout_on_first_use() {
    let f = Fixture::legacy();
    f.config("[gc]\n auto = 0\n");
    assert!(super::lookup(&f.worker.checkout).unwrap().is_none());
    let start = std::sync::Barrier::new(2);
    std::thread::scope(|threads| {
        let check = || {
            start.wait();
            assert_eq!(
                f.worker.text(&["rev-parse", "HEAD"]).unwrap().trim(),
                f.base
            );
        };
        let first = threads.spawn(check);
        let second = threads.spawn(check);
        first.join().unwrap();
        second.join().unwrap();
    });
    assert!(super::lookup(&f.worker.checkout).unwrap().is_some());
    f.config("[gc]\n auto = 1\n");
    let error = f.worker.text(&["rev-parse", "HEAD"]).unwrap_err();
    assert!(error.contains("protected Git metadata changed"), "{error}");
}

#[test]
fn git_policy_legacy_refusal_cannot_become_a_new_enrollment() {
    let f = Fixture::legacy();
    f.config("[filter \"fixture\"]\n clean = nonexistent\n");
    let error = f.worker.text(&["rev-parse", "HEAD"]).unwrap_err();
    assert!(error.contains("filter.fixture.clean"), "{error}");

    f.config("[gc]\n auto = 0\n");
    let error = f.worker.text(&["rev-parse", "HEAD"]).unwrap_err();
    assert!(error.contains("no protected Git metadata seal"), "{error}");
    assert!(super::lookup(&f.worker.checkout).is_err());
}

#[test]
fn status_and_add_refuse_filter_configuration() {
    let f = Fixture::new();
    f.config("[filter \"fixture\"]\n clean = nonexistent\n");
    for op in ["status", "add"] {
        let error = f
            .worker
            .command(OsStr::new("git"), OsStr::new(op))
            .unwrap_err();
        assert!(error.contains("filter.fixture.clean"), "{error}");
    }
}

#[test]
fn commit_refuses_worker_signing_configuration_and_overrides_shared_signing() {
    let f = Fixture::new();
    f.config("[commit]\n gpgSign = true\n[gpg]\n program = nonexistent\n");
    let error = worker_output(&f.worker, &["commit", "--allow-empty"]).unwrap_err();
    assert!(
        error.contains("commit.gpgsign") && error.contains("gpg.program"),
        "{error}"
    );
    f.trusted_config("[gc]\n auto = 0\n");
    git(&f.primary, &["config", "commit.gpgSign", "true"]);
    git(&f.primary, &["config", "gpg.program", "nonexistent"]);
    assert_eq!(f.effective("commit.gpgSign"), "false");
    assert_eq!(f.effective("gpg.program"), "false");
}

#[test]
fn log_refuses_worker_signature_configuration_and_overrides_shared_setting() {
    let f = Fixture::new();
    f.config("[log]\n showSignature = true\n");
    let error = f
        .worker
        .evidence_command(
            &f.worker.checkout,
            OsStr::new("git"),
            &["log", "-1", "HEAD"],
        )
        .unwrap_err();
    assert!(error.contains("log.showsignature"), "{error}");
    f.trusted_config("[maintenance]\n auto = false\n");
    git(&f.primary, &["config", "log.showSignature", "true"]);
    assert_eq!(f.effective("log.showSignature"), "false");
}

#[test]
fn recorded_registration_ignores_replaced_checkout_pointer() {
    let f = Fixture::new();
    fs::write(f.worker.checkout.join(".git"), "gitdir: missing\n").unwrap();
    let worker = WorkerGit::registered(
        &f.primary,
        &f.worker.checkout,
        Some(f.worker.id().unwrap()),
        Some(&f.base),
        "fixture",
    )
    .unwrap();
    let output = worker_output(&worker, &["rev-parse", "HEAD"]).unwrap();
    assert!(output.status.success());
    assert_eq!(String::from_utf8(output.stdout).unwrap().trim(), f.base);
    assert_eq!(worker.common(), f.worker.common());
    let legacy =
        WorkerGit::registered(&f.primary, &f.worker.checkout, None, None, "fixture").unwrap();
    assert_eq!(legacy.admin(), f.worker.admin());
}

#[test]
fn add_uses_recorded_attributes_instead_of_checkout_attributes() {
    if !prefrontal_process::git_at_least(2, 41) {
        return; // Older versions have no option for it.
    }
    let f = Fixture::new();
    git(&f.primary, &["config", "core.autocrlf", "false"]);
    fs::write(
        f.worker.checkout.join(".gitattributes"),
        "sample.txt text eol=lf\n",
    )
    .unwrap();
    fs::write(f.worker.checkout.join("sample.txt"), b"sample\r\n").unwrap();
    assert!(worker_output(&f.worker, &["add", "--", "sample.txt"])
        .unwrap()
        .status
        .success());
    let blob = worker_output(&f.worker, &["show", ":sample.txt"]).unwrap();
    assert!(blob.status.success());
    assert_eq!(blob.stdout, b"sample\r\n");
}

#[test]
fn internal_worker_diff_reads_checkout_without_external_diff() {
    let f = Fixture::new();
    let path = f.worker.checkout.join("sample.txt");
    fs::write(&path, "old\n").unwrap();
    let added = worker_output(&f.worker, &["add", "--", "sample.txt"]).unwrap();
    assert!(added.status.success(), "{added:?}");
    fs::write(&path, "new\n").unwrap();
    let diff = f.worker.text(&["diff", "--", "sample.txt"]).unwrap();
    assert!(diff.contains("-old\n+new"), "{diff}");
}

fn marker_program(root: &Path) -> (PathBuf, PathBuf) {
    let root = prefrontal_process::git_path(root);
    let script = root.join("marker-tool");
    let marker = root.join("driver-ran");
    fs::write(
        &script,
        format!(
            "#!/bin/sh\nprintf 'ran\\n' > '{}'\nexec cat\n",
            marker.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    (script, marker)
}

#[test]
fn git_policy_worker_refuses_filter_programs_added_after_enrollment() {
    let f = Fixture::new();
    let (script, marker) = marker_program(&f.worker.checkout);
    fs::write(
        f.worker.checkout.join(".gitattributes"),
        "sample.txt filter=fixture\n",
    )
    .unwrap();
    fs::write(f.worker.checkout.join("sample.txt"), "sample\n").unwrap();
    let program = format!("sh '{}'", script.display());
    for key in [
        "filter.fixture.clean",
        "filter.fixture.smudge",
        "filter.fixture.process",
    ] {
        git(&f.worker.checkout, &["config", "--worktree", key, &program]);
    }
    for args in [
        &["status"][..],
        &["add", "--", "sample.txt"],
        &["diff"],
        &["checkout", "--force", "task"],
    ] {
        let error = worker_output(&f.worker, args).unwrap_err();
        assert!(error.contains("filter.fixture.process"), "{error}");
        assert!(!marker.exists());
    }
}

#[test]
fn git_policy_worker_checkout_attributes_cannot_define_a_program() {
    let f = Fixture::new();
    let (_, marker) = marker_program(&f.worker.checkout);
    fs::write(
        f.worker.checkout.join(".gitattributes"),
        "sample.txt filter=./marker-tool\n",
    )
    .unwrap();
    let sample = f.worker.checkout.join("sample.txt");
    fs::write(&sample, "old\n").unwrap();
    assert!(worker_output(&f.worker, &["add", "--", "sample.txt"])
        .unwrap()
        .status
        .success());
    fs::write(sample, "new\n").unwrap();
    assert!(f
        .worker
        .text(&["diff", "--", "sample.txt"])
        .unwrap()
        .contains("-old\n+new"));
    assert!(!marker.exists());
}

#[test]
fn git_policy_worker_merge_and_cherry_pick_use_builtin_merge_without_a_trusted_driver() {
    let f = Fixture::new();
    let (script, marker) = marker_program(&f.worker.checkout);
    git(&f.primary, &["config", "user.name", "Fixture"]);
    git(
        &f.primary,
        &["config", "user.email", "fixture@example.invalid"],
    );
    for (checkout, text) in [(&f.primary, "main\n"), (&f.worker.checkout, "task\n")] {
        fs::write(
            checkout.join(".gitattributes"),
            "conflict.txt merge=./marker-tool\n",
        )
        .unwrap();
        fs::write(checkout.join("conflict.txt"), text).unwrap();
        git(checkout, &["add", "--", ".gitattributes", "conflict.txt"]);
        git(checkout, &["commit", "-qm", "conflicting file"]);
    }
    for (op, abort) in [("merge", "merge"), ("cherry-pick", "cherry-pick")] {
        let output = worker_output(&f.worker, &[op, "main"]).unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(f
            .worker
            .text(&["ls-files", "--unmerged"])
            .unwrap()
            .contains("conflict.txt"));
        assert!(worker_output(&f.worker, &[abort, "--abort"])
            .unwrap()
            .status
            .success());
        assert!(!marker.exists());
    }
    git(
        &f.worker.checkout,
        &[
            "config",
            "--worktree",
            "merge../marker-tool.driver",
            &format!("sh '{}'", script.display()),
        ],
    );
    for op in ["merge", "cherry-pick"] {
        let error = worker_output(&f.worker, &[op, "main"]).unwrap_err();
        assert!(error.contains("merge../marker-tool.driver"), "{error}");
        assert!(!marker.exists());
    }
}

#[test]
fn git_policy_worker_detects_allowlisted_config_edits_and_registration_edits() {
    let f = Fixture::new();
    f.config("");
    let error = worker_output(&f.worker, &["rev-parse", "HEAD"]).unwrap_err();
    assert!(error.contains("protected Git metadata changed"), "{error}");
    f.config("[gc]\n auto = 0\n");
    let error = worker_output(&f.worker, &["rev-parse", "HEAD"]).unwrap_err();
    assert!(error.contains("protected Git metadata changed"), "{error}");
    f.trusted_config("[gc]\n auto = 0\n");
    fs::write(f.worker.admin().join("commondir"), "../../.\n").unwrap();
    let error = worker_output(&f.worker, &["rev-parse", "HEAD"]).unwrap_err();
    assert!(error.contains("protected Git metadata changed"), "{error}");
    f.worker.seal_new_checkout().unwrap();
    let gitdir = f.worker.admin().join("gitdir");
    let mut contents = fs::read_to_string(&gitdir).unwrap();
    contents.push('\n');
    fs::write(gitdir, contents).unwrap();
    let error = worker_output(&f.worker, &["rev-parse", "HEAD"]).unwrap_err();
    assert!(error.contains("protected Git metadata changed"), "{error}");
}

#[test]
fn git_policy_worker_path_only_command_reads_only_the_sealed_registration() {
    let f = Fixture::new();
    for i in 0..50 {
        let admin = f
            .worker
            .common()
            .join("worktrees")
            .join(format!("extra-{i}"));
        fs::create_dir(&admin).unwrap();
        fs::write(
            admin.join("gitdir"),
            f.primary.join(".git").to_str().unwrap(),
        )
        .unwrap();
    }

    let before = GITDIR_READS.get();
    crate::git_policy::operation_command(
        &f.worker.checkout,
        OsStr::new("git"),
        OsStr::new("status"),
    )
    .unwrap();
    assert_eq!(GITDIR_READS.get() - before, 1);
}

#[test]
fn git_policy_worker_path_only_command_refuses_a_mismatched_sealed_registration() {
    let f = Fixture::new();
    let replacement = f.worker.common().join("worktrees/replacement");
    fs::create_dir(&replacement).unwrap();
    let sealed_gitdir = f.worker.admin().join("gitdir");
    fs::copy(&sealed_gitdir, replacement.join("gitdir")).unwrap();
    fs::write(sealed_gitdir, f.primary.join(".git").to_str().unwrap()).unwrap();

    let error = crate::git_policy::operation_command(
        &f.worker.checkout,
        OsStr::new("git"),
        OsStr::new("status"),
    )
    .unwrap_err();
    assert!(
        error.contains("gitdir does not name the recorded checkout"),
        "{error}"
    );
}

#[test]
fn git_policy_worker_path_only_recovery_ignores_git_pointer_and_refuses_ambiguity() {
    let f = Fixture::new();
    let other = Fixture::new();
    let (script, marker) = marker_program(&other.primary);
    git(
        &other.primary,
        &["config", "core.fsmonitor", &script.to_string_lossy()],
    );
    fs::write(
        f.worker.checkout.join(".git"),
        format!("gitdir: {}\n", other.primary.join(".git").display()),
    )
    .unwrap();

    let facts = crate::worktree::discover_durable_worktree_metadata(&f.worker.checkout).unwrap();
    assert_eq!(facts.branch, "task");
    assert_eq!(facts.head_sha, f.base);
    assert_eq!(
        PathBuf::from(facts.repo_root).canonicalize().unwrap(),
        f.primary.canonicalize().unwrap()
    );
    let discovered = super::lookup(&f.worker.checkout).unwrap().unwrap();
    assert!(worker_output(&discovered, &["status", "--porcelain"])
        .unwrap()
        .status
        .success());
    assert!(!marker.exists());

    let duplicate = f.worker.common().join("worktrees/duplicate");
    fs::create_dir(&duplicate).unwrap();
    fs::copy(f.worker.admin().join("gitdir"), duplicate.join("gitdir")).unwrap();
    let error =
        crate::worktree::discover_durable_worktree_metadata(&f.worker.checkout).unwrap_err();
    assert!(
        error.contains("ambiguous Git worktree registration"),
        "{error}"
    );
    assert!(!marker.exists());
}

#[test]
fn git_policy_worker_preserves_relative_pathspec_prefix_in_a_subdirectory() {
    let f = Fixture::new();
    let nested = f.worker.checkout.join("nested");
    fs::create_dir(&nested).unwrap();
    fs::write(nested.join("sample.txt"), "nested\n").unwrap();
    fs::write(f.worker.checkout.join("other.txt"), "root\n").unwrap();
    assert!(
        worker_output(&f.worker, &["add", "--", "nested/sample.txt", "other.txt"])
            .unwrap()
            .status
            .success()
    );
    let output = crate::git_policy::command(
        &nested,
        OsStr::new("git"),
        false,
        &["ls-files", "--cached", "-z", "--", "."],
    )
    .unwrap()
    .output()
    .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, b"sample.txt\0");
}
