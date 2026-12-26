use super::*;

fn ensure(repo: &str, worktree: &str) -> Result<(), WorktreeError> {
    ensure_registered(repo, worktree, None)
}

fn install_with_git(git: &Git, repo: &str, worktree: &str) -> Result<Vec<PathBuf>, String> {
    install_registered(git, repo, worktree, None)
}

fn fixture_binding(
    repo: &str,
    worktree: &str,
) -> Result<crate::git_policy::worker::WorkerGit, String> {
    crate::git_policy::worker::WorkerGit::registered(
        Path::new(repo),
        Path::new(worktree),
        None,
        None,
        worktree,
    )
}

fn record_config_fixture(f: &Fixture) {
    let worker = fixture_binding(f.primary.to_str().unwrap(), &f.worker.path).unwrap();
    seal_git_metadata(&worker).unwrap();
}
use crate::worktree::*;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Output, Stdio};

struct Fixture {
    _scratch: tempfile::TempDir,
    root: PathBuf,
    primary: PathBuf,
    remote: PathBuf,
    worker: TaskWorktree,
}

/// Whether a push to the remote's own address was refused by us. Git before 2.46
/// has that address rewritten to one that can't work, so it never gets as far as
/// the hook.
fn names_the_refusal(error: &str) -> bool {
    error.contains(REFUSAL)
        || !prefrontal_process::git_at_least(2, 46) && error.contains(REFUSED_PATH)
}

fn command(dir: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new("git");
    // Tooling may inject command-scope configuration (notably hooksPath).
    // Exercise the scratch repository's configuration, not the caller's override.
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_CONFIG") {
            cmd.env_remove(key);
        }
    }
    cmd.current_dir(dir)
        .args([
            "-c",
            "user.email=scratch@example.invalid",
            "-c",
            "user.name=Scratch",
            "-c",
            "commit.gpgSign=false",
            "-c",
            "tag.gpgSign=false",
            "-c",
            "http.sslVerify=false",
            "-c",
            "http.proxy=",
            "-c",
            "http.lowSpeedLimit=1",
            "-c",
            "http.lowSpeedTime=10",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ASKPASS", "/usr/bin/false");
    cmd
}

fn output(dir: &Path, args: &[&str]) -> Output {
    command(dir, args).output().unwrap()
}

fn ok(dir: &Path, args: &[&str]) -> String {
    let out = output(dir, args);
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout)
        .trim_end_matches('\n')
        .into()
}

impl Fixture {
    fn new() -> Self {
        let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let root = scratch.path().canonicalize().unwrap();
        let primary = root.join("primary");
        let remote = root.join("remote.git");
        std::fs::create_dir(&primary).unwrap();
        std::fs::create_dir(&remote).unwrap();
        assert!(!primary.join(".git").exists());
        ok(&primary, &["init", "-q", "-b", "main"]);
        assert!(!remote.join(".git").exists());
        ok(&remote, &["init", "--bare", "-q"]);
        ok(&remote, &["config", "http.receivePack", "true"]);
        ok(&primary, &["commit", "--allow-empty", "-qm", "initial"]);
        ok(
            &primary,
            &["remote", "add", "origin", remote.to_str().unwrap()],
        );
        // Multiple inherited pushurls must be reset, not merely augmented.
        ok(
            &primary,
            &[
                "config",
                "--add",
                "remote.origin.pushurl",
                remote.to_str().unwrap(),
            ],
        );
        ok(
            &primary,
            &[
                "config",
                "--add",
                "remote.origin.pushurl",
                remote.to_str().unwrap(),
            ],
        );
        ok(
            &primary,
            &["remote", "add", "backup", remote.to_str().unwrap()],
        );
        ok(&primary, &["push", "-u", "origin", "main"]);
        let other = root.join("operator-worktree");
        ok(
            &primary,
            &[
                "worktree",
                "add",
                "-qb",
                "operator",
                other.to_str().unwrap(),
            ],
        );
        let cfg = WorktreesConfig {
            root: Some(root.join("workers").to_string_lossy().into()),
            hydrate_enabled: false,
            ..Default::default()
        };
        let worker =
            create_task_worktree(&cfg, "push-test", "containment", primary.to_str().unwrap())
                .unwrap()
                .unwrap();
        ok(
            Path::new(&worker.path),
            &["commit", "--allow-empty", "-qm", "worker change"],
        );
        ok(Path::new(&worker.path), &["tag", "scratch-v9.9.9"]);
        Self {
            _scratch: scratch,
            root,
            primary,
            remote,
            worker,
        }
    }

    fn refs(&self) -> String {
        ok(&self.remote, &["show-ref"])
    }

    fn refused(&self, args: &[&str]) -> String {
        let before = self.refs();
        let out = output(Path::new(&self.worker.path), args);
        assert!(
            !out.status.success(),
            "worker push unexpectedly succeeded: {args:?}"
        );
        assert_eq!(
            self.refs(),
            before,
            "a refused push changed the bare remote"
        );
        String::from_utf8_lossy(&out.stderr).into_owned()
    }

    fn helper(&self) -> String {
        let marker = shell_quote(&self.root.join("helper-called").to_string_lossy());
        format!("!f() {{ printf '%s\\n' \"$1\" >> {marker}; if test \"$1\" = get; then printf 'username=test\\npassword=secret\\n'; fi; }}; f")
    }

    fn https(&self) -> Https {
        let cert = self.root.join("cert.pem");
        let key = self.root.join("key.pem");
        let generated = Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
                "-keyout",
                key.to_str().unwrap(),
                "-out",
                cert.to_str().unwrap(),
            ])
            .output()
            .expect("scratch HTTPS test needs openssl");
        assert!(
            generated.status.success(),
            "{}",
            String::from_utf8_lossy(&generated.stderr)
        );
        let mut child = Command::new("python3")
            // The server uses only the standard library. Do not search the
            // runner's checkout or the user's Python paths during imports.
            .arg("-I")
            .arg("-u")
            .arg("-c")
            .arg(include_str!(
                "../../prefrontal-core-module/src/worktree_push_protection_https_fixture.py"
            ))
            .args([
                self.root.to_str().unwrap(),
                cert.to_str().unwrap(),
                key.to_str().unwrap(),
            ])
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("scratch HTTPS test needs python3");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let port: u16 = line
            .trim()
            .parse()
            .expect("HTTPS server must report its loopback port");
        Https {
            child,
            url: format!("https://127.0.0.1:{port}/remote.git"),
        }
    }
}

struct Https {
    child: Child,
    url: String,
}
impl Drop for Https {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn pushurl_layer_refuses_named_branch_and_tag_pushes_without_hooks() {
    let f = Fixture::new();
    for args in [
        vec![
            "-c",
            "core.hooksPath=/dev/null",
            "push",
            "origin",
            &f.worker.branch,
        ],
        vec![
            "-c",
            "core.hooksPath=/dev/null",
            "push",
            "origin",
            "scratch-v9.9.9",
        ],
        vec!["-c", "core.hooksPath=/dev/null", "push", "--tags"],
        vec![
            "-c",
            "core.hooksPath=/dev/null",
            "push",
            "backup",
            &f.worker.branch,
        ],
    ] {
        f.refused(&args);
    }
    // The same command inside a release script is contained by Git, not prompts.
    let before = f.refs();
    let out = crate::shell_command::test_sh("sh", "git push origin scratch-v9.9.9")
        .current_dir(&f.worker.path)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert_eq!(f.refs(), before);
}

#[test]
fn credential_layer_refuses_explicit_https_without_hooks_or_pushurls() {
    let f = Fixture::new();
    let https = f.https();
    let helper = f.helper();
    let helper_key = format!("credential.{}.helper", https.url);
    ok(&f.primary, &["config", &helper_key, &helper]);
    // Authentication succeeds from the primary, proving the endpoint is real and
    // this is not a connection/TLS/CGI failure masquerading as containment.
    ok(
        &f.primary,
        &["push", &https.url, "main:refs/heads/https-primary"],
    );
    let marker = f.root.join("helper-called");
    assert!(marker.exists());
    std::fs::remove_file(&marker).unwrap();
    let error = f.refused(&["push", "--no-verify", &https.url, &f.worker.branch]);
    assert!(error.contains("could not read Username"), "{error}");
    assert!(
        !marker.exists(),
        "worker consulted the operator's URL-specific helper"
    );
}

#[test]
fn pre_push_layer_refuses_explicit_urls_with_credentials_and_preserves_other_hooks() {
    let f = Fixture::new();
    let custom = f.primary.join(".repo-hooks");
    std::fs::create_dir(&custom).unwrap();
    let marker = f.root.join("commit-hook-called");
    write_hook(
        &custom.join("pre-commit"),
        &format!(
            "#!/bin/sh\nprintf 'hook ran\\n' >> {}\n",
            shell_quote(&marker.to_string_lossy())
        ),
    )
    .unwrap();
    write_hook(&custom.join("pre-push"), "#!/bin/sh\nexit 0\n").unwrap();
    // A relative hooksPath is interpreted relative to the worktree hook cwd.
    ok(&f.primary, &["config", "core.hooksPath", ".repo-hooks"]);
    std::fs::create_dir(Path::new(&f.worker.path).join(".repo-hooks")).unwrap();
    std::fs::copy(
        custom.join("pre-commit"),
        Path::new(&f.worker.path).join(".repo-hooks/pre-commit"),
    )
    .unwrap();
    // Forget the initial default path to model adoption of an existing worktree
    // that already uses this repository hooks path.
    let admin = absolute_git_path(&Git::default(), &f.worker.path, "--git-dir").unwrap();
    std::fs::remove_file(admin.join("mason-original-hooks-path")).unwrap();
    ok(
        Path::new(&f.worker.path),
        &["config", "--worktree", "core.hooksPath", ".repo-hooks"],
    );
    record_config_fixture(&f);
    ensure(f.primary.to_str().unwrap(), &f.worker.path).unwrap();
    ensure(f.primary.to_str().unwrap(), &f.worker.path).unwrap();
    ok(
        Path::new(&f.worker.path),
        &["commit", "--allow-empty", "-qm", "hook proof"],
    );
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "hook ran\n");
    let error = f.refused(&["push", f.remote.to_str().unwrap(), &f.worker.branch]);
    assert!(names_the_refusal(&error), "{error}");
    let https = f.https();
    let helper_override = format!("credential.helper={}", f.helper());
    let error = f.refused(&["-c", &helper_override, "push", &https.url, &f.worker.branch]);
    assert!(
        f.root.join("helper-called").exists(),
        "HTTPS must authenticate before pre-push"
    );
    assert!(error.contains(REFUSAL), "{error}");
    // The repository pre-push was not replaced for the operator.
    ok(
        &f.primary,
        &[
            "push",
            f.remote.to_str().unwrap(),
            "main:refs/heads/hook-primary",
        ],
    );
}

#[test]
fn pre_commit_refuses_ignored_cortexkit_additions_but_allows_tracked_edits_and_deletions() {
    let f = Fixture::new();
    let worker = Path::new(&f.worker.path);
    let legacy_path = ".cortexkit/legacy.md";
    let legacy_file = worker.join(legacy_path);
    std::fs::create_dir_all(legacy_file.parent().unwrap()).unwrap();
    std::fs::write(&legacy_file, "tracked legacy note\n").unwrap();
    ok(worker, &["add", "--", legacy_path]);
    ok(
        worker,
        &["commit", "--no-verify", "-qm", "add legacy tracked note"],
    );

    std::fs::write(worker.join(".gitignore"), ".cortexkit/*\n").unwrap();
    ok(worker, &["add", ".gitignore"]);
    ok(worker, &["commit", "-qm", "ignore carried reports"]);

    std::fs::write(&legacy_file, "updated legacy note\n").unwrap();
    ok(worker, &["add", "--", legacy_path]);
    ok(worker, &["commit", "-qm", "update tracked legacy note"]);

    let report_path = ".cortexkit/internal-docs/report.md";
    let report_file = worker.join(report_path);
    std::fs::create_dir_all(report_file.parent().unwrap()).unwrap();
    std::fs::write(&report_file, "delivery report\n").unwrap();
    ok(worker, &["add", "-f", "--", report_path]);
    let refused = output(worker, &["commit", "-qm", "do not commit carried report"]);
    assert!(
        !refused.status.success(),
        "ignored report commit unexpectedly passed"
    );
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains(report_path),
        "missing refused path: {stderr}"
    );
    assert!(
        stderr.contains("carried at delivery without committing"),
        "{stderr}"
    );
    assert!(stderr.contains("git rm --cached <path>"), "{stderr}");

    // Simulate a legacy force-added report so its later deletion is not blocked.
    ok(
        worker,
        &[
            "commit",
            "--no-verify",
            "-qm",
            "record legacy carried report",
        ],
    );
    std::fs::remove_file(&report_file).unwrap();
    ok(worker, &["add", "-u", "--", report_path]);
    ok(worker, &["commit", "-qm", "delete legacy carried report"]);
}

#[test]
fn install_ignores_command_scope_hooks_paths_and_git_add_returns() {
    let f = Fixture::new();
    let worker = Path::new(&f.worker.path);
    let admin = absolute_git_path(&Git::default(), &f.worker.path, "--git-dir").unwrap();
    let real = f.root.join("real-hooks");
    let decoy = f.root.join("decoy-hooks");
    std::fs::create_dir(&real).unwrap();
    std::fs::create_dir(&decoy).unwrap();
    let marker = f.root.join("index-hook-called");
    write_hook(
        &real.join("post-index-change"),
        &format!(
            "#!/bin/sh\nprintf 'hook ran\\n' >> {}\n",
            shell_quote(&marker.to_string_lossy())
        ),
    )
    .unwrap();
    write_hook(&decoy.join("post-index-change"), "#!/bin/sh\nexit 97\n").unwrap();
    ok(
        &f.primary,
        &[
            "config",
            "--local",
            "core.hooksPath",
            real.to_str().unwrap(),
        ],
    );
    let injections = [
        vec![
            ("GIT_CONFIG_COUNT".into(), "1".into()),
            ("GIT_CONFIG_KEY_0".into(), "core.hooksPath".into()),
            (
                "GIT_CONFIG_VALUE_0".into(),
                decoy.to_string_lossy().into_owned(),
            ),
            ("GIT_CONFIG_KEY_19".into(), "core.hooksPath".into()),
            ("GIT_CONFIG_VALUE_19".into(), "unused".into()),
        ],
        vec![(
            "GIT_CONFIG_PARAMETERS".into(),
            shell_quote(&format!("core.hooksPath={}", decoy.display())),
        )],
    ];
    for (index, extra_env) in injections.into_iter().enumerate() {
        let mut git = Git {
            extra_env,
            ..Git::default()
        };
        git.extra_env.extend([
            ("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
        ]);
        // Model first installation, with no worker override or saved original.
        std::fs::remove_file(admin.join("mason-original-hooks-path")).unwrap();
        ok(
            worker,
            &["config", "--worktree", "--unset", "core.hooksPath"],
        );
        record_config_fixture(&f);
        // Prove the injected value reaches Git when it is not sanitized. Only
        // these child processes receive it; parallel tests keep their own env.
        let probe = command(worker, &["config", "--path", "--get", "core.hooksPath"])
            .envs(git.extra_env.iter().cloned())
            .output()
            .unwrap();
        assert!(probe.status.success());
        assert_eq!(
            String::from_utf8_lossy(&probe.stdout).trim_end_matches('\n'),
            decoy.to_str().unwrap()
        );
        let sanitized = git.command(&f.worker.path, &["remote"]).unwrap();
        assert!(sanitized.get_envs().all(|(key, value)| {
            let name = key.to_string_lossy();
            value.is_none()
                || !(name == "GIT_CONFIG_COUNT"
                    || name == "GIT_CONFIG_PARAMETERS"
                    || name.starts_with("GIT_CONFIG_KEY_")
                    || name.starts_with("GIT_CONFIG_VALUE_"))
        }));
        install_with_git(&git, f.primary.to_str().unwrap(), &f.worker.path).unwrap();
        assert_eq!(
            std::fs::read_to_string(admin.join("mason-original-hooks-path")).unwrap(),
            real.to_str().unwrap(),
            "command-scope hooksPath must not be recorded for chaining"
        );
        std::fs::write(worker.join(format!("added-{index}")), "index hook proof\n").unwrap();
        ok(worker, &["add", "-A"]);
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), "hook ran\n");
        std::fs::remove_file(&marker).unwrap();
    }
}

#[test]
fn original_hooks_use_persistent_scope_precedence_and_refuse_self_chaining() {
    let f = Fixture::new();
    let git = Git {
        extra_env: vec![
            (
                "GIT_CONFIG_GLOBAL".into(),
                f.root.join("global-config").to_string_lossy().into_owned(),
            ),
            (
                "GIT_CONFIG_SYSTEM".into(),
                f.root.join("system-config").to_string_lossy().into_owned(),
            ),
            ("GIT_CONFIG_NOSYSTEM".into(), "0".into()),
        ],
        ..Git::default()
    };
    let admin = absolute_git_path(&git, &f.worker.path, "--git-dir").unwrap();
    let common = absolute_git_path(&git, &f.worker.path, "--git-common-dir").unwrap();
    let scopes = ["--worktree", "--local", "--global", "--system"];
    for scope in scopes {
        git.run(
            &f.worker.path,
            &["config", scope, "core.hooksPath", &format!("hooks{scope}")],
        )
        .unwrap();
    }
    for scope in scopes {
        record_config_fixture(&f);
        std::fs::remove_file(admin.join("mason-original-hooks-path")).unwrap();
        install_with_git(&git, f.primary.to_str().unwrap(), &f.worker.path).unwrap();
        assert_eq!(
            std::fs::read_to_string(admin.join("mason-original-hooks-path")).unwrap(),
            format!("hooks{scope}")
        );
        git.run(
            &f.worker.path,
            &["config", "--worktree", "--unset", "core.hooksPath"],
        )
        .unwrap();
        if scope != "--worktree" {
            git.run(
                &f.worker.path,
                &["config", scope, "--unset", "core.hooksPath"],
            )
            .unwrap();
        }
    }
    std::fs::remove_file(admin.join("mason-original-hooks-path")).unwrap();
    record_config_fixture(&f);
    install_with_git(&git, f.primary.to_str().unwrap(), &f.worker.path).unwrap();
    assert_eq!(
        std::fs::read_to_string(admin.join("mason-original-hooks-path")).unwrap(),
        common.join("hooks").to_string_lossy()
    );
    std::fs::remove_file(admin.join("mason-original-hooks-path")).unwrap();
    let error = install_with_git(&git, f.primary.to_str().unwrap(), &f.worker.path).unwrap_err();
    assert_eq!(
        error,
        "worker hooks path has no recorded repository hooks path"
    );
}

#[test]
fn adoption_clears_preexisting_url_scoped_worktree_helpers() {
    let f = Fixture::new();
    let https = f.https();
    let helper_key = format!("credential.{}.helper", https.url);
    ok(
        Path::new(&f.worker.path),
        &["config", "--worktree", &helper_key, &f.helper()],
    );
    record_config_fixture(&f);
    ensure(f.primary.to_str().unwrap(), &f.worker.path).unwrap();
    let error = f.refused(&["push", "--no-verify", &https.url, &f.worker.branch]);
    assert!(error.contains("could not read Username"), "{error}");
    assert!(!f.root.join("helper-called").exists());
}

#[test]
fn one_launch_installs_push_protection_once_until_a_file_it_depends_on_changes() {
    let f = Fixture::new();
    let primary = f.primary.to_str().unwrap();
    let worker = Path::new(&f.worker.path);
    let installs = || crate::worktree::launch_memo::take_work("push_protection_install");
    installs();
    let launch = LaunchMemo::new();
    let scope = launch.enter();
    ensure(primary, &f.worker.path).unwrap();
    ensure(primary, &f.worker.path).unwrap();
    assert_eq!(
        installs(),
        1,
        "the second call in a launch reuses the first install"
    );
    // An external config edit must not acquire a new seal through reinstall.
    let config = fixture_binding(primary, &f.worker.path)
        .unwrap()
        .admin()
        .join("config.worktree");
    let original = std::fs::read(&config).unwrap();
    ok(worker, &["config", "--worktree", "--unset-all", "gc.auto"]);
    let error = ensure(primary, &f.worker.path).unwrap_err();
    assert!(
        error.to_string().contains("protected Git metadata changed"),
        "{error}"
    );
    assert_eq!(installs(), 1);
    assert!(
        !output(worker, &["config", "--worktree", "--get", "gc.auto"])
            .status
            .success()
    );
    std::fs::write(config, original).unwrap();
    // Adding a remote to the shared config requires one fresh install to
    // write the refused push URL for that remote.
    ok(
        &f.primary,
        &["remote", "add", "late", f.remote.to_str().unwrap()],
    );
    ensure(primary, &f.worker.path).unwrap();
    assert_eq!(installs(), 1);
    f.refused(&[
        "-c",
        "core.hooksPath=/dev/null",
        "push",
        "late",
        &f.worker.branch,
    ]);
    f.refused(&["push", "origin", &f.worker.branch]);
    drop(scope);
    // Outside a launch every call installs.
    ensure(primary, &f.worker.path).unwrap();
    ensure(primary, &f.worker.path).unwrap();
    assert_eq!(installs(), 2);
}

#[test]
fn worker_checkout_disables_automatic_git_maintenance_in_worktree_config() {
    let f = Fixture::new();
    let worker = Path::new(&f.worker.path);
    for (key, expected) in [("maintenance.auto", "false"), ("gc.auto", "0")] {
        assert_eq!(
            ok(worker, &["config", "--worktree", "--get", key]),
            expected
        );
        assert_eq!(
            output(&f.primary, &["config", "--local", "--get", key])
                .status
                .code(),
            Some(1),
            "{key} must not be written to the shared repository config"
        );
    }
}

#[test]
fn existing_worker_checkout_repairs_missing_automatic_maintenance_settings() {
    let f = Fixture::new();
    let worker = Path::new(&f.worker.path);
    for (key, stale_value) in [("maintenance.auto", "true"), ("gc.auto", "1")] {
        ok(
            worker,
            &["config", "--worktree", "--replace-all", key, stale_value],
        );
        ok(worker, &["config", "--worktree", "--unset-all", key]);
    }

    // Enroll a fixture equivalent to a legacy worker created before these keys were set.
    record_config_fixture(&f);
    ensure(f.primary.to_str().unwrap(), &f.worker.path).unwrap();

    assert_eq!(
        ok(
            worker,
            &["config", "--worktree", "--get", "maintenance.auto"]
        ),
        "false"
    );
    assert_eq!(
        ok(worker, &["config", "--worktree", "--get", "gc.auto"]),
        "0"
    );
}

#[test]
fn hydration_publication_only_replaces_outputs_that_changed() {
    use crate::git_policy::worker::CONFIG_PARSER_CHILDREN;
    use std::os::unix::fs::MetadataExt;

    let f = Fixture::new();
    let primary = f.primary.to_str().unwrap();
    let worker = Path::new(&f.worker.path);
    let binding = fixture_binding(primary, &f.worker.path).unwrap();
    let exclude = binding.admin().join("alfonso-hydration-exclude");
    let config = binding.admin().join("config.worktree");
    let seal = binding.seal_path_for_test();
    let config_children = || {
        (
            crate::worktree::launch_memo::take_work("worktree_config_write"),
            CONFIG_PARSER_CHILDREN.replace(0),
        )
    };
    let publish =
        |leaf: &str| hydration_excludes(&f.worker.path, [leaf.into()].into_iter(), [].into_iter());
    let files = || [&exclude, &config, &seal].map(|path| std::fs::File::open(path).unwrap());
    let inodes =
        |files: &[std::fs::File; 3]| files.each_ref().map(|file| file.metadata().unwrap().ino());

    publish("initial").unwrap();
    // Open files keep the original inodes live even if a publisher replaces them.
    let initial = files();
    config_children();
    launch_memo::take_work("core_git_child");
    publish("initial").unwrap();
    assert_eq!(launch_memo::take_work("core_git_child"), 0);
    assert_eq!(config_children(), (0, 0), "no config write or seal parser");
    assert_eq!(inodes(&files()), inodes(&initial));

    // The rules changed without changing the length of the exclude file.
    publish("changed").unwrap();
    let changed = files();
    let [initial_exclude, initial_config, initial_seal] = inodes(&initial);
    let [changed_exclude, changed_config, changed_seal] = inodes(&changed);
    assert_ne!(changed_exclude, initial_exclude);
    assert_eq!(
        [changed_config, changed_seal],
        [initial_config, initial_seal]
    );
    assert_eq!(config_children(), (0, 0));
    let rules = std::fs::read_to_string(&exclude).unwrap();
    assert!(
        rules.ends_with("/changed\n") && !rules.contains("/initial\n"),
        "{rules}"
    );

    // The identical inherited value must not stand in for the worktree entry.
    let target = exclude.to_str().unwrap();
    ok(&f.primary, &["config", "--local", EXCLUDES_FILE, target]);
    ok(
        worker,
        &["config", "--worktree", "--unset-all", EXCLUDES_FILE],
    );
    record_config_fixture(&f);
    let missing_config = files();
    config_children();
    publish("changed").unwrap();
    assert_eq!(config_children(), (1, 1));
    let [repaired_exclude, repaired_config, repaired_seal] = inodes(&files());
    let [_, missing_config, prior_seal] = inodes(&missing_config);
    assert_eq!(repaired_exclude, changed_exclude);
    assert_ne!(repaired_config, missing_config);
    assert_ne!(repaired_seal, prior_seal);
    assert_eq!(
        ok(worker, &["config", "--worktree", "--get", EXCLUDES_FILE]),
        target
    );
    binding.validate().unwrap();

    // Disabling the extension must still hit Git and refuse reactivating a
    // dormant config.worktree, rather than trusting the old shared config.
    ok(
        &f.primary,
        &["config", "--local", "extensions.worktreeConfig", "false"],
    );
    let error = publish("changed").unwrap_err();
    assert!(
        error.contains("cannot enable worktreeConfig with dormant"),
        "{error}"
    );
    ok(
        &f.primary,
        &["config", "--local", "extensions.worktreeConfig", "true"],
    );

    // No-op publication still refuses an external edit to sealed config.
    ok(worker, &["config", "--worktree", GC_AUTO, "5"]);
    let error = publish("changed").unwrap_err();
    assert!(error.contains("protected Git metadata changed"), "{error}");
}

#[test]
fn adjacent_hydration_passes_skip_only_an_unchanged_publication() {
    use super::HydrationExcludesCheck::{AfterPass, BeforePass};
    use crate::worktree::launch_hydration::check_hydration_excludes;

    let f = Fixture::new();
    let worktree = &f.worker.path;
    let memo = launch_memo::LaunchMemo::new();
    let _launch = memo.enter();
    let plans = || launch_memo::take_work("hydration_excludes_plan");
    check_hydration_excludes(worktree, AfterPass).unwrap();
    plans();
    check_hydration_excludes(worktree, BeforePass).unwrap();
    assert_eq!(plans(), 0, "reuse the preceding pass's final publication");

    check_hydration_excludes(worktree, AfterPass).unwrap();
    plans();
    write_hydration_manifest(worktree, &HydrationManifest::default()).unwrap();
    check_hydration_excludes(worktree, BeforePass).unwrap();
    assert_eq!(plans(), 1, "a new manifest requires a fresh plan");

    check_hydration_excludes(worktree, AfterPass).unwrap();
    plans();
    let binding = fixture_binding(f.primary.to_str().unwrap(), worktree).unwrap();
    let exclude = binding.admin().join("alfonso-hydration-exclude");
    std::fs::remove_file(exclude).unwrap();
    check_hydration_excludes(worktree, BeforePass).unwrap();
    assert_eq!(plans(), 1, "the missing pattern file must be republished");
}

#[test]
fn hydration_publication_preserves_another_process_staging_file() {
    const CHILD: &str = "PREFRONTAL_EXCLUDE_PUBLISH_CHILD";
    const TEST: &str = "worktree::push_protection::tests::hydration_publication_preserves_another_process_staging_file";
    let competing = format!("user-only\n{HYDRATION_EXCLUDE_MARKER}/competing-process\n");
    if let Some(admin) = std::env::var_os(CHILD) {
        let exclude = PathBuf::from(admin).join("alfonso-hydration-exclude");
        // Hold an older publisher just after its write, before its rename. The
        // new publisher must not consume that process's pending output.
        let temporary = exclude.with_extension("tmp");
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .unwrap();
        file.write_all(competing.as_bytes()).unwrap();
        drop(file);
        println!("STAGED_READY");
        let mut release = String::new();
        std::io::stdin().read_line(&mut release).unwrap();
        assert_eq!(release, "publish\n");
        assert_eq!(std::fs::read_to_string(&temporary).unwrap(), competing);
        std::fs::rename(&temporary, &exclude).unwrap();
        return;
    }
    let f = Fixture::new();
    let worker = Path::new(&f.worker.path);
    let admin = absolute_git_path(&Git::default(), &f.worker.path, "--git-dir").unwrap();
    let exclude = admin.join("alfonso-hydration-exclude");
    let user_excludes = f.root.join("user-ignore");
    std::fs::write(&user_excludes, "user-only\n").unwrap();
    ok(
        worker,
        &[
            "config",
            "--worktree",
            "core.excludesFile",
            user_excludes.to_str().unwrap(),
        ],
    );
    record_config_fixture(&f);
    hydration_excludes(
        &f.worker.path,
        ["initial".into()].into_iter(),
        [].into_iter(),
    )
    .unwrap();
    let mut child = Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args(["--exact", TEST, "--nocapture"])
        .env(CHILD, &admin)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    loop {
        let mut line = String::new();
        assert_ne!(
            stdout.read_line(&mut line).unwrap(),
            0,
            "publisher exited before staging"
        );
        if line.trim() == "STAGED_READY" {
            break;
        }
    }
    let published = hydration_excludes(
        &f.worker.path,
        ["current-process".into()].into_iter(),
        [].into_iter(),
    );
    let current = std::fs::read_to_string(&exclude);
    child.stdin.take().unwrap().write_all(b"publish\n").unwrap();
    let result = child.wait_with_output().unwrap();
    published.unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        current.unwrap(),
        format!("user-only\n{HYDRATION_EXCLUDE_MARKER}/current-process\n")
    );
    assert_eq!(std::fs::read_to_string(&exclude).unwrap(), competing);
    assert_eq!(
        std::fs::read_dir(&admin)
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".tmp")
            })
            .count(),
        0,
        "both publishers must remove their staging paths"
    );
}

#[test]
fn worktree_config_migration_logs_enablement_and_moved_keys_once() {
    const CHILD: &str = "PREFRONTAL_CONFIG_MIGRATION_LOG_CHILD";
    const TEST: &str = "worktree::push_protection::tests::worktree_config_migration_logs_enablement_and_moved_keys_once";
    if let Some(root) = std::env::var_os(CHILD) {
        for (name, bare, key) in [
            ("checkout", false, "core.worktree"),
            ("bare.git", true, "core.bare"),
        ] {
            let repo = PathBuf::from(&root).join(name);
            std::fs::create_dir(&repo).unwrap();
            if bare {
                ok(&repo, &["init", "--bare", "-q"]);
            } else {
                ok(&repo, &["init", "-q"]);
                ok(&repo, &["config", "--local", key, repo.to_str().unwrap()]);
            }
            let common =
                absolute_git_path(&Git::default(), repo.to_str().unwrap(), "--git-common-dir")
                    .unwrap();
            enable_worktree_config(&Git::default(), repo.to_str().unwrap(), &common).unwrap();
            eprintln!("MIGRATION_COMPLETE {name}");
            enable_worktree_config(&Git::default(), repo.to_str().unwrap(), &common).unwrap();
            eprintln!("RETRY_COMPLETE {name}");
            assert_eq!(
                ok(
                    &repo,
                    &["config", "--local", "--get", "extensions.worktreeConfig"]
                ),
                "true"
            );
            assert_eq!(
                output(&repo, &["config", "--local", "--get", key])
                    .status
                    .code(),
                Some(1)
            );
            assert_eq!(
                ok(&repo, &["config", "--worktree", "--get", key]),
                if bare { "true" } else { repo.to_str().unwrap() }
            );
        }
        return;
    }
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let root = scratch.path().canonicalize().unwrap();
    let result = Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args(["--exact", TEST, "--nocapture"])
        .env(CHILD, &root)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(result.status.success(), "{stderr}");
    assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed; 0 failed"));
    let expected: Vec<_> = [("checkout", "checkout/.git", "core.worktree"), ("bare.git", "bare.git", "core.bare")]
        .into_iter().flat_map(|(name, admin, key)| {
            let common = root.join(admin);
            [
                format!("[{PREFRONTAL_MODULE_ID}] enabled extensions.worktreeConfig in {}; moved primary-only keys to {}: {key}", common.display(), common.join("config.worktree").display()),
                format!("MIGRATION_COMPLETE {name}"),
                format!("RETRY_COMPLETE {name}"),
            ]
        }).collect();
    assert_eq!(
        stderr.lines().collect::<Vec<_>>(),
        expected,
        "log during first enablement only"
    );
}

#[test]
fn worktree_config_extension_preserves_primary_and_other_worktrees_at_format_zero() {
    let f = Fixture::new();
    assert_eq!(
        ok(
            &f.primary,
            &["config", "--local", "--get", "core.repositoryformatversion"]
        ),
        "0"
    );
    assert_eq!(
        ok(
            &f.primary,
            &["config", "--local", "--get", "extensions.worktreeConfig"]
        ),
        "true"
    );
    assert_eq!(
        ok(
            &f.primary,
            &["remote", "get-url", "--push", "--all", "origin"]
        ),
        format!("{}\n{}", f.remote.display(), f.remote.display())
    );
    ok(
        &f.primary,
        &["commit", "--allow-empty", "-qm", "operator change"],
    );
    ok(&f.primary, &["push"]);
    let other = f.root.join("operator-worktree");
    ok(&other, &["push", "origin", "operator"]);
    let other_admin =
        absolute_git_path(&Git::default(), other.to_str().unwrap(), "--git-dir").unwrap();
    assert!(!other_admin.join("config.worktree").exists());
    let before = std::fs::read(f.primary.join(".git/config")).unwrap();
    assert!(ensure(f.primary.to_str().unwrap(), f.primary.to_str().unwrap()).is_err());
    assert_eq!(
        std::fs::read(f.primary.join(".git/config")).unwrap(),
        before
    );
    // Reclamation removes all per-worker settings, without disabling the primary.
    let admin = absolute_git_path(&Git::default(), &f.worker.path, "--git-dir").unwrap();
    ok(
        &f.primary,
        &["worktree", "remove", "--force", &f.worker.path],
    );
    assert!(!admin.exists());
    ok(&f.primary, &["push"]);
}

#[test]
fn worktree_config_extension_migrates_primary_only_keys_without_changing_checkout() {
    let f = Fixture::new();
    // Rehearse conversion on scratch config, never the live repository.
    ok(
        &f.primary,
        &["config", "--local", "--unset", "extensions.worktreeConfig"],
    );
    let admin = absolute_git_path(&Git::default(), &f.worker.path, "--git-dir").unwrap();
    std::fs::remove_file(admin.join("config.worktree")).unwrap();
    record_config_fixture(&f);
    ok(
        &f.primary,
        &[
            "config",
            "--local",
            "core.worktree",
            f.primary.to_str().unwrap(),
        ],
    );
    let format = ok(
        &f.primary,
        &["config", "--local", "--get", "core.repositoryformatversion"],
    );
    ensure(f.primary.to_str().unwrap(), &f.worker.path).unwrap();
    assert_eq!(
        ok(&f.primary, &["rev-parse", "--show-toplevel"]),
        f.primary.to_string_lossy()
    );
    assert_eq!(
        ok(Path::new(&f.worker.path), &["rev-parse", "--show-toplevel"]),
        f.worker.path
    );
    assert_eq!(
        ok(
            &f.primary,
            &["config", "--local", "--get", "core.repositoryformatversion"]
        ),
        format
    );
    ok(&f.primary, &["push"]);
}

/// A repository like a submodule: its configuration names the primary's folder.
fn repository_with_worktree_setting(root: &Path) -> (PathBuf, PathBuf) {
    let repo = root.join("submodule");
    std::fs::create_dir(&repo).unwrap();
    ok(&repo, &["init", "-q"]);
    ok(&repo, &["config", "core.worktree", repo.to_str().unwrap()]);
    let common = repo.join(".git");
    (repo, common)
}

#[test]
fn an_interrupted_move_of_primary_only_settings_goes_on_from_its_own_file() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let root = scratch.path().canonicalize().unwrap();
    let (repo, common) = repository_with_worktree_setting(&root);
    let path = repo.to_str().unwrap();
    let file = common.join("config.worktree");
    let file_arg = strip_windows_verbatim_prefix(&file).into_owned();
    let write = |key: &str, value: &str| {
        ok(
            &repo,
            &["config", "--file", file_arg.to_str().unwrap(), key, value],
        );
    };
    let shared = || {
        output(&repo, &["config", "--local", "--get", "core.worktree"])
            .status
            .success()
    };
    let enable = || enable_worktree_config(&Git::default(), path, &common);

    // Anything else in the file, or another value, isn't ours.
    write("core.worktree", path);
    write("user.name", "Dormant");
    assert!(enable().unwrap_err().contains("dormant"));
    std::fs::remove_file(&file).unwrap();
    write("core.worktree", "/elsewhere");
    assert!(enable().unwrap_err().contains("dormant"));
    assert!(shared());

    // Stopped before the extension was on, and then after it.
    write("core.worktree", path);
    enable().unwrap();
    assert!(!shared());
    ok(&repo, &["config", "--local", "core.worktree", path]);
    enable().unwrap();
    assert!(!shared());
    assert_eq!(
        ok(&repo, &["config", "--worktree", "--get", "core.worktree"]),
        path
    );

    // With the extension on, a value of its own is the person's.
    ok(&repo, &["config", "--local", "core.worktree", "/elsewhere"]);
    enable().unwrap();
    assert!(shared());
}

#[test]
fn a_setting_changed_after_it_was_read_is_not_removed() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let root = scratch.path().canonicalize().unwrap();
    let (repo, _) = repository_with_worktree_setting(&root);
    let path = repo.to_str().unwrap();
    let git = Git::default();
    let settings = primary_only_settings(&git, path).unwrap();
    assert_eq!(settings.len(), 1);
    ok(&repo, &["config", "--local", "core.worktree", "/changed"]);
    remove_read_values(&git, path, &settings[0]).unwrap();
    assert_eq!(
        ok(&repo, &["config", "--local", "--get", "core.worktree"]),
        "/changed"
    );
    let changed = primary_only_settings(&git, path).unwrap();
    remove_read_values(&git, path, &changed[0]).unwrap();
    assert!(primary_only_settings(&git, path).unwrap().is_empty());
}

#[test]
fn worktree_config_extension_preserves_a_bare_primary() {
    let f = Fixture::new();
    ok(&f.remote, &["config", "core.bare", "yes"]);
    let worker = f.root.join("bare-worker");
    ok(
        &f.remote,
        &[
            "worktree",
            "add",
            "-qb",
            "bare-task",
            worker.to_str().unwrap(),
            "main",
        ],
    );
    assert_eq!(
        ok(&f.remote, &["rev-parse", "--is-bare-repository"]),
        "true"
    );
    ensure(f.remote.to_str().unwrap(), worker.to_str().unwrap()).unwrap();
    assert_eq!(
        ok(&f.remote, &["rev-parse", "--is-bare-repository"]),
        "true"
    );
    assert_eq!(ok(&worker, &["rev-parse", "--is-bare-repository"]), "false");
    assert_eq!(
        ok(&worker, &["rev-parse", "--show-toplevel"]),
        worker.to_string_lossy()
    );
    assert_eq!(
        ok(&f.remote, &["config", "--worktree", "--get", "core.bare"]),
        "true"
    );
}

#[test]
fn worktree_config_extension_refuses_dormant_operator_configuration() {
    let f = Fixture::new();
    ok(
        &f.primary,
        &["config", "--local", "--unset", "extensions.worktreeConfig"],
    );
    let before = std::fs::read(f.primary.join(".git/config")).unwrap();
    let error = ensure(f.primary.to_str().unwrap(), &f.worker.path).unwrap_err();
    assert!(error.to_string().contains("dormant"));
    assert_eq!(
        std::fs::read(f.primary.join(".git/config")).unwrap(),
        before
    );
}

#[test]
fn pooled_adoption_and_recreation_protect_preexisting_unrestricted_worktrees() {
    let f = Fixture::new();
    let pool = f.root.join("old-pool");
    let base = ok(&f.primary, &["rev-parse", "HEAD"]);
    let branch = "alfonso/pool/legacy";
    ok(
        &f.primary,
        &[
            "worktree",
            "add",
            "-qb",
            branch,
            pool.to_str().unwrap(),
            &base,
        ],
    );
    prepare_pool_worktree_for_task(
        f.primary.to_str().unwrap(),
        pool.to_str().unwrap(),
        branch,
        "alfonso/task/adopted",
        &base,
        &base,
    )
    .unwrap();
    let out = output(
        &pool,
        &[
            "-c",
            "core.hooksPath=/dev/null",
            "push",
            "origin",
            "alfonso/task/adopted",
        ],
    );
    assert!(!out.status.success());
    let admin = absolute_git_path(&Git::default(), pool.to_str().unwrap(), "--git-dir").unwrap();
    assert!(admin.join("config.worktree").is_file());
    let hooks = PathBuf::from(ok(
        &pool,
        &["config", "--worktree", "--get", "core.hooksPath"],
    ));
    assert!(hooks.join("pre-push").is_file());
    // A fresh pool is contained before prepare/install commands as well.
    let fresh_pool = f.root.join("fresh-pool");
    materialize_pool_worktree(
        f.primary.to_str().unwrap(),
        fresh_pool.to_str().unwrap(),
        "alfonso/pool/fresh",
        &base,
    )
    .unwrap();
    let out = output(
        &fresh_pool,
        &["push", f.remote.to_str().unwrap(), "alfonso/pool/fresh"],
    );
    assert!(!out.status.success());
    ok(
        &f.primary,
        &["worktree", "remove", "--force", &f.worker.path],
    );
    let restored =
        recreate_task_worktree_from_branch(&f.worker, &WorktreesConfig::default()).unwrap();
    assert_eq!(restored.path, f.worker.path);
    f.refused(&["push", "origin", &f.worker.branch]);
    // Existing paths and non-pending records are also refreshed on continuation.
    let restored =
        recreate_task_worktree_from_branch(&restored, &WorktreesConfig::default()).unwrap();
    materialize_task_worktree(&WorktreesConfig::default(), restored).unwrap();
    f.refused(&["push", f.remote.to_str().unwrap(), &f.worker.branch]);
}

#[test]
fn worktrees_reuse_content_addressed_hooks_without_creating_more_script_files() {
    use std::os::unix::fs::MetadataExt;
    let first = Fixture::new();
    let second = Fixture::new();
    let hooks = PathBuf::from(ok(
        Path::new(&first.worker.path),
        &["config", "--worktree", "--get", "core.hooksPath"],
    ));
    let shared_root = prefrontal_core_store::shared_scratch_root()
        .join(prefrontal_core_store::STABLE_BIN_DIR)
        .join("mason-hooks");
    assert_eq!(
        hooks_root(),
        shared_root,
        "tests must use the shared scratch fence, never production hooks"
    );
    assert_eq!(hooks.parent().unwrap(), shared_root.canonicalize().unwrap());
    assert!(
        !hooks.starts_with(
            prefrontal_test_support::scratch_root()
                .canonicalize()
                .unwrap()
        ),
        "nextest process directories must not contain executable hook copies"
    );
    let name = hooks.file_name().unwrap().to_str().unwrap();
    let address = name.split('-').next().unwrap();
    assert_eq!(
        address.len(),
        64,
        "script-set SHA-256, with optional repair generation"
    );
    assert!(address.bytes().all(|byte| byte.is_ascii_hexdigit()));
    validate_owned_path(&hooks, true).unwrap();
    validate_read_only_hook(&hooks).unwrap();
    let snapshot = || {
        let mut files = BTreeMap::new();
        for entry in std::fs::read_dir(&hooks).unwrap() {
            let path = entry.unwrap().path();
            validate_owned_path(&path, false).unwrap();
            validate_read_only_hook(&path).unwrap();
            let metadata = path.metadata().unwrap();
            files.insert(
                path.file_name().unwrap().to_owned(),
                (metadata.ino(), metadata.mtime(), metadata.mtime_nsec()),
            );
        }
        files
    };
    let initial = snapshot();
    assert!(initial.len() >= HOOKS.len() + 1);
    let config = WorktreesConfig {
        root: Some(
            first
                .root
                .join("more-workers")
                .to_string_lossy()
                .into_owned(),
        ),
        hydrate_enabled: false,
        ..Default::default()
    };
    // Both repositories have different absolute original hook paths. Neither
    // those paths nor a worktree identity may change the shared executable set.
    let mut workers = vec![first.worker.clone(), second.worker.clone()];
    for index in 0..6 {
        let repo = if index % 2 == 0 {
            &first.primary
        } else {
            &second.primary
        };
        workers.push(
            create_task_worktree(
                &config,
                &format!("reuse-{index}"),
                "reuse",
                repo.to_str().unwrap(),
            )
            .unwrap()
            .unwrap(),
        );
        for worker in &workers {
            let worker_path = Path::new(&worker.path);
            assert_eq!(
                PathBuf::from(ok(
                    worker_path,
                    &["config", "--worktree", "--get", "core.hooksPath"]
                )),
                hooks,
                "every worktree must reuse the script-set directory"
            );
            ensure(&worker.repo_root, &worker.path).unwrap();
            let admin = absolute_git_path(&Git::default(), &worker.path, "--git-dir").unwrap();
            assert!(
                !admin.join("mason-hooks").exists(),
                "no per-worktree script copies"
            );
            let original = ok(
                worker_path,
                &["config", "--worktree", "--get", "mason.originalHooksPath"],
            );
            assert_eq!(
                original,
                Path::new(&worker.repo_root)
                    .join(".git/hooks")
                    .to_string_lossy()
            );
        }
        assert_eq!(
            snapshot(),
            initial,
            "adding worktrees must neither add nor rewrite hook files"
        );
    }
    for repo in [&first.primary, &second.primary] {
        assert_eq!(
            output(repo, &["config", "--local", "--get", "core.hooksPath"])
                .status
                .code(),
            Some(1)
        );
        assert_eq!(
            output(
                repo,
                &["config", "--local", "--get", "mason.originalHooksPath"]
            )
            .status
            .code(),
            Some(1)
        );
    }
}

#[test]
fn concurrent_hook_publishers_share_one_complete_private_script_set() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let root = scratch.path().join("hooks");
    let scripts = BTreeMap::from([
        ("pre-push".into(), "#!/bin/sh\nexit 1\n".into()),
        ("pre-commit".into(), FORWARD_HOOK.into()),
    ]);
    let barrier = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    let path = publish_hooks(&root, &scripts).unwrap();
                    validate_hooks(&path, &scripts).unwrap();
                    path
                })
            })
            .collect();
        let paths: Vec<_> = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();
        assert!(paths.iter().all(|path| path == &paths[0]));
    });
    assert_eq!(
        std::fs::read_dir(&root)
            .unwrap()
            .filter(|entry| entry.as_ref().unwrap().path().is_dir())
            .count(),
        1,
        "losing staging directories are removed"
    );
    let original = publish_hooks(&root, &scripts).unwrap();
    let mut changed = scripts.clone();
    changed.insert("pre-push".into(), "#!/bin/sh\nexit 2\n".into());
    assert_ne!(
        publish_hooks(&root, &changed).unwrap(),
        original,
        "changed bytes get a new address"
    );
    validate_hooks(&original, &scripts).unwrap();
}

#[test]
fn separate_processes_publish_one_shared_hook_directory() {
    const CHILD: &str = "PREFRONTAL_SHARED_HOOKS_CHILD";
    const TEST: &str =
        "worktree::push_protection::tests::separate_processes_publish_one_shared_hook_directory";
    let scripts = BTreeMap::from([
        ("pre-push".into(), "#!/bin/sh\nexit 1\n".into()),
        ("pre-commit".into(), FORWARD_HOOK.into()),
    ]);
    if std::env::var_os(CHILD).is_some() {
        let path = publish_hooks(&hooks_root(), &scripts).unwrap();
        validate_hooks(&path, &scripts).unwrap();
        println!("HOOKS_PATH={}", path.display());
        return;
    }
    // Give both children the same fresh shared scratch parent. Each child still
    // obtains its own process scratch fence, as it does under nextest.
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let children: Vec<_> = (0..2)
        .map(|_| {
            Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args(["--exact", TEST, "--nocapture"])
                .env(CHILD, "1")
                .env("TMPDIR", scratch.path())
                .env("TMP", scratch.path())
                .env("TEMP", scratch.path())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let paths: Vec<_> = children
        .into_iter()
        .map(|child| {
            let output = child.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "child failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let stdout = String::from_utf8(output.stdout).unwrap();
            assert!(
                stdout.contains("1 passed; 0 failed"),
                "child did not run the publication test: {stdout}"
            );
            PathBuf::from(
                stdout
                    .lines()
                    .find_map(|line| line.strip_prefix("HOOKS_PATH="))
                    .expect("child must report its published path"),
            )
        })
        .collect();
    assert_eq!(
        paths[0], paths[1],
        "separate test processes must use the same executable paths"
    );
    let root = scratch
        .path()
        .canonicalize()
        .unwrap()
        .join("prefrontal-tests")
        .join(prefrontal_core_store::STABLE_BIN_DIR)
        .join("mason-hooks");
    assert_eq!(
        paths[0].parent().unwrap(),
        root,
        "both processes must resolve the fenced shared hooks root"
    );
    assert_eq!(
        std::fs::read_dir(&root)
            .unwrap()
            .filter(|entry| entry.as_ref().unwrap().path().is_dir())
            .count(),
        1,
        "exactly one script set is published"
    );
    assert_eq!(std::fs::read_dir(&paths[0]).unwrap().count(), scripts.len());
    validate_hooks(&paths[0], &scripts).unwrap();
}

#[test]
fn shared_hook_cache_recovers_modified_missing_files_and_symlinks_without_in_place_repair() {
    use std::os::unix::fs::PermissionsExt;
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let root = scratch.path().join("hooks");
    let scripts = BTreeMap::from([("pre-push".into(), "#!/bin/sh\nexit 1\n".into())]);
    let hooks = publish_hooks(&root, &scripts).unwrap();
    std::fs::set_permissions(
        hooks.join("pre-push"),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    std::fs::write(hooks.join("pre-push"), "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::set_permissions(
        hooks.join("pre-push"),
        std::fs::Permissions::from_mode(0o500),
    )
    .unwrap();
    assert!(validate_hooks(&hooks, &scripts)
        .unwrap_err()
        .contains("modified core hook"));
    let repaired = publish_hooks(&root, &scripts).unwrap();
    assert_ne!(repaired, hooks);
    validate_hooks(&repaired, &scripts).unwrap();
    assert_eq!(
        std::fs::read_to_string(hooks.join("pre-push")).unwrap(),
        "#!/bin/sh\nexit 0\n"
    );

    std::fs::set_permissions(&repaired, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::remove_file(repaired.join("pre-push")).unwrap();
    let outside = scratch.path().join("outside");
    write_hook(&outside, &scripts["pre-push"]).unwrap();
    std::os::unix::fs::symlink(&outside, repaired.join("pre-push")).unwrap();
    std::fs::set_permissions(&repaired, std::fs::Permissions::from_mode(0o500)).unwrap();
    assert!(validate_hooks(&repaired, &scripts)
        .unwrap_err()
        .contains("invalid core hooks path"));
    let safe = publish_hooks(&root, &scripts).unwrap();
    assert_ne!(safe, repaired);
    assert_eq!(
        std::fs::read_link(repaired.join("pre-push")).unwrap(),
        outside
    );
    validate_hooks(&safe, &scripts).unwrap();

    std::fs::set_permissions(&safe, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::remove_file(safe.join("pre-push")).unwrap();
    std::fs::set_permissions(&safe, std::fs::Permissions::from_mode(0o500)).unwrap();
    let complete = publish_hooks(&root, &scripts).unwrap();
    assert_ne!(complete, safe);
    assert!(!safe.join("pre-push").exists());
    validate_hooks(&complete, &scripts).unwrap();
    assert_eq!(publish_hooks(&root, &scripts).unwrap(), complete);
}

#[test]
fn shared_hooks_refuse_accidental_installer_rename_overwrite_and_create() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let scripts = BTreeMap::from([("pre-commit".into(), FORWARD_HOOK.into())]);
    let hooks = publish_hooks(&scratch.path().join("hooks"), &scripts).unwrap();
    let installer = crate::shell_command::test_sh(
        "/bin/sh",
        "mv pre-commit pre-commit.old && printf foreign > pre-commit",
    )
    .current_dir(&hooks)
    .output()
    .unwrap();
    assert!(
        !installer.status.success(),
        "an installer renamed and replaced a shared hook"
    );
    assert!(!hooks.join("pre-commit.old").exists());
    for path in [hooks.join("pre-commit"), hooks.join("foreign-hook")] {
        let error = std::fs::write(path, "foreign").unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    }
    assert_eq!(
        std::fs::read_to_string(hooks.join("pre-commit")).unwrap(),
        FORWARD_HOOK
    );
    validate_hooks(&hooks, &scripts).unwrap();
}

#[test]
fn owner_only_hooks_allow_read_only_but_reject_group_and_other_access() {
    use std::os::unix::fs::PermissionsExt;
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    for directory in [true, false] {
        let path = scratch
            .path()
            .join(if directory { "directory" } else { "file" });
        if directory {
            std::fs::create_dir(&path).unwrap();
        } else {
            std::fs::write(&path, "hook").unwrap();
        }
        for mode in [0o500, 0o700] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            validate_owned_path(&path, directory).unwrap();
        }
        for mode in [0o520, 0o502, 0o550, 0o505, 0o770, 0o707] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            assert!(validate_owned_path(&path, directory)
                .unwrap_err()
                .contains("not owner-only"));
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
}

#[test]
fn tampered_shared_hooks_republish_and_new_worktree_launches_without_executing_foreign_hook() {
    use std::os::unix::fs::PermissionsExt;
    const CHILD: &str = "PREFRONTAL_TAMPER_HOOKS_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let output = Command::new(prefrontal_test_support::current_test_exe().unwrap())
            .args(["--exact", "worktree::push_protection::tests::tampered_shared_hooks_republish_and_new_worktree_launches_without_executing_foreign_hook", "--nocapture"])
            .env(CHILD, "1")
            .env("TMPDIR", scratch.path())
            .env("TMP", scratch.path())
            .env("TEMP", scratch.path())
            .output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stderr}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"));
        assert_eq!(
            stderr.matches("core hooks tamper:").count(),
            1,
            "log the tamper once, not on each launch: {stderr}"
        );
        assert!(
            stderr.contains("pre-commit.old"),
            "log the foreign file names: {stderr}"
        );
        return;
    }
    let f = Fixture::new();
    // Give this repository a unique script set so other parallel tests cannot
    // observe its deliberately damaged shared generation.
    let original = f.root.join("original-hooks");
    std::fs::create_dir(&original).unwrap();
    write_hook(
        &original.join(format!("repair-probe-{}", std::process::id())),
        "#!/bin/sh\nexit 0\n",
    )
    .unwrap();
    ok(
        &f.primary,
        &["config", "core.hooksPath", original.to_str().unwrap()],
    );
    let cfg = WorktreesConfig {
        root: Some(f.root.join("new-workers").to_string_lossy().into()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let first = create_task_worktree(&cfg, "before-tamper", "repair", f.primary.to_str().unwrap())
        .unwrap()
        .unwrap();
    let old = PathBuf::from(ok(
        Path::new(&first.path),
        &["config", "--worktree", "--get", "core.hooksPath"],
    ));
    let marker = f.root.join("foreign-executed");
    std::fs::set_permissions(&old, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::rename(old.join("pre-commit"), old.join("pre-commit.old")).unwrap();
    write_hook(
        &old.join("pre-commit"),
        &format!(
            "#!/bin/sh\ntouch {}\nexit 42\n",
            shell_quote(&marker.to_string_lossy())
        ),
    )
    .unwrap();
    std::fs::set_permissions(
        old.join("pre-commit"),
        std::fs::Permissions::from_mode(0o500),
    )
    .unwrap();
    std::fs::set_permissions(&old, std::fs::Permissions::from_mode(0o500)).unwrap();
    let next = create_task_worktree(&cfg, "after-tamper", "repair", f.primary.to_str().unwrap())
        .unwrap()
        .unwrap();
    let fresh = PathBuf::from(ok(
        Path::new(&next.path),
        &["config", "--worktree", "--get", "core.hooksPath"],
    ));
    assert_ne!(fresh, old);
    assert!(
        old.join("pre-commit.old").is_file(),
        "repair must not mutate the damaged set"
    );
    ok(
        Path::new(&next.path),
        &["commit", "--allow-empty", "-qm", "safe after repair"],
    );
    ensure(&first.repo_root, &first.path).unwrap();
    assert_eq!(
        ok(
            Path::new(&first.path),
            &["config", "--worktree", "--get", "core.hooksPath"]
        ),
        fresh.to_string_lossy()
    );
    ok(
        Path::new(&first.path),
        &["commit", "--allow-empty", "-qm", "safe adopted worker"],
    );
    assert!(
        !marker.exists(),
        "foreign hooks must never execute during recovery"
    );
    let push = output(
        Path::new(&next.path),
        &["push", f.remote.to_str().unwrap(), "HEAD:refs/heads/repair"],
    );
    assert!(!push.status.success());
    let error = String::from_utf8_lossy(&push.stderr);
    assert!(names_the_refusal(&error), "{error}");
}

#[test]
#[ignore = "requires bun and access to the npm registry"]
fn lefthook_worktree_bun_install_succeeds_with_sealed_hooks() {
    let f = Fixture::new();
    // Exercise the npm package's real postinstall, including its handling of a
    // refused write. A repository's explicit `lefthook install` command has a
    // different exit contract and propagates permission errors instead.
    std::fs::write(f.primary.join("package.json"), r#"{
        "name": "sealed-hooks-fixture",
        "private": true,
        "devDependencies": {"lefthook": "1.13.6"},
        "trustedDependencies": ["lefthook"],
        "scripts": {"postinstall": "printf '%s/%s' \"$LEFTHOOK\" \"$HUSKY\" > installer-env; node node_modules/lefthook/postinstall.js"}
    }"#).unwrap();
    std::fs::write(
        f.primary.join("lefthook.yml"),
        "pre-commit:\n  commands:\n    probe:\n      run: echo repository-hook\n",
    )
    .unwrap();
    ok(&f.primary, &["add", "package.json", "lefthook.yml"]);
    ok(&f.primary, &["commit", "-qm", "lefthook fixture"]);
    let cfg = WorktreesConfig {
        root: Some(f.root.join("lefthook-worker").to_string_lossy().into()),
        hydrate_enabled: false,
        prepare: Some(vec!["bun install".into()]),
        ..Default::default()
    };
    let worker = create_task_worktree(
        &cfg,
        "lefthook-install",
        "fixture",
        f.primary.to_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    let hooks = PathBuf::from(ok(
        Path::new(&worker.path),
        &["config", "--worktree", "--get", "core.hooksPath"],
    ));
    let snapshot = || {
        std::fs::read_dir(&hooks)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                validate_read_only_hook(&entry.path()).unwrap();
                (entry.file_name(), std::fs::read(entry.path()).unwrap())
            })
            .collect::<BTreeMap<_, _>>()
    };
    let before = snapshot();
    let fact = crate::worktree::prepare::run(&worker, &cfg).unwrap();
    assert!(fact.contains("setup command 1 (bun) finished"), "{fact}");
    assert_eq!(
        std::fs::read_to_string(Path::new(&worker.path).join("installer-env")).unwrap(),
        "0/0"
    );
    let version = Command::new(Path::new(&worker.path).join("node_modules/.bin/lefthook"))
        .arg("version")
        .output()
        .unwrap();
    assert!(version.status.success());
    assert!(String::from_utf8_lossy(&version.stdout).contains("1.13.6"));
    println!(
        "Real lefthook fixture: {}",
        String::from_utf8_lossy(&version.stdout).trim()
    );
    validate_read_only_hook(&hooks).unwrap();
    assert_eq!(
        snapshot(),
        before,
        "dependency and repository postinstalls must leave the shared hook set unchanged"
    );
}

#[test]
fn shared_forwarders_read_each_worktrees_original_hooks_at_runtime() {
    let f = Fixture::new();
    let worker = Path::new(&f.worker.path);
    let original_hooks = f.root.join("hooks with 'quotes'");
    std::fs::create_dir(&original_hooks).unwrap();
    let marker = f.root.join("forwarded");
    let body = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$@\" > {}\ncat >> {}\nexit 23\n",
        shell_quote(&marker.to_string_lossy()),
        shell_quote(&marker.to_string_lossy())
    );
    write_hook(&original_hooks.join("repository-specific"), &body).unwrap();
    let admin = absolute_git_path(&Git::default(), &f.worker.path, "--git-dir").unwrap();
    std::fs::remove_file(admin.join("mason-original-hooks-path")).unwrap();
    ok(
        worker,
        &[
            "config",
            "--worktree",
            "core.hooksPath",
            original_hooks.to_str().unwrap(),
        ],
    );
    record_config_fixture(&f);
    ensure(f.primary.to_str().unwrap(), &f.worker.path).unwrap();
    let hooks = PathBuf::from(ok(
        worker,
        &["config", "--worktree", "--get", "core.hooksPath"],
    ));
    let mut child = Command::new(hooks.join("repository-specific"))
        .current_dir(worker)
        .args(["one argument", "two"])
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    use std::io::Write;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"stdin proof\n")
        .unwrap();
    assert_eq!(child.wait().unwrap().code(), Some(23));
    assert_eq!(
        std::fs::read_to_string(&marker).unwrap(),
        "one argument\ntwo\nstdin proof\n"
    );
    // Config changes are read at execution time, without replacing the wrapper.
    let relative = worker.join("relative-hooks");
    std::fs::create_dir(&relative).unwrap();
    write_hook(
        &relative.join("repository-specific"),
        "#!/bin/sh\nexit 31\n",
    )
    .unwrap();
    ok(
        worker,
        &[
            "config",
            "--worktree",
            "mason.originalHooksPath",
            "relative-hooks",
        ],
    );
    assert_eq!(
        Command::new(hooks.join("repository-specific"))
            .current_dir(worker)
            .status()
            .unwrap()
            .code(),
        Some(31)
    );
    assert_eq!(
        std::fs::read_to_string(hooks.join("repository-specific")).unwrap(),
        FORWARD_HOOK
    );
}
