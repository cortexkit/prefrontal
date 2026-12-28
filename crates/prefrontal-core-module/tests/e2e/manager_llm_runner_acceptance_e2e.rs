#![forbid(unsafe_code)]

//! Acceptance lane for the llm-runner worker substrate. Unlike the fast substrate e2e, this
//! stands up the real `llmr-module-serve` binary from a pinned llm-runner revision and drives the
//! ask/answer/completion path through the engine's durable `session.read` state.
//! The real-service workflow excludes these tests because they build the Model Runner
//! from a third repository.

use crate::common;

use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::host_rig::{
    spawn_host_provider, spawn_single_root_entorhinal, spawn_tool_role_provider, HostState,
};
use common::{
    connect_consumer, control_rpc, raw_route_request, route_open, unique_temp_dir,
    wait_for_catalog, wait_for_running, work_op, TestRoute, MODULE_ID, SETUP_TIMEOUT,
};
use prefrontal_core_module::llm_runner_consumer::{self, LlmRunnerConsumer};
use prefrontal_test_support::SubcDaemonBinary;
use serde_json::{json, Value};
use subc_protocol::{FrameType, RouteTarget};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::oneshot;
use tokio::time::{timeout, Instant};

const LLM_RUNNER_MODULE_ID: &str = "broca";
// The acceptance rig answers parent asks over a management route bound to this session.
const MANAGEMENT_ROUTE_SESSION: &str = "session-1";
const ACCEPTANCE_TIMEOUT: Duration = Duration::from_secs(60);

fn acceptance_required() -> bool {
    std::env::var_os("LLMR_REQUIRE_ACCEPTANCE").is_some()
        || std::env::var("CI").is_ok_and(|v| v == "true")
}

fn skip_or_panic<T>(message: impl AsRef<str>) -> Option<T> {
    if acceptance_required() {
        panic!(
            "llm-runner acceptance e2e requirement missing: {}",
            message.as_ref()
        );
    }
    eprintln!(
        "SKIP manager_llm_runner_acceptance_e2e: {}",
        message.as_ref()
    );
    None
}

/// The Broca (llm-runner) checkout the pinned revision is read from:
/// `LLM_RUNNER_REPO` when set, otherwise the sibling `broca` checkout. The
/// harness only reads it (`git archive`, aimock's `node_modules`); it never adds
/// a worktree to it or builds into its `target/`.
fn llm_runner_repo() -> Option<PathBuf> {
    if let Some(repo) = std::env::var_os("LLM_RUNNER_REPO") {
        return Some(PathBuf::from(repo));
    }
    prefrontal_test_support::sibling_checkout("broca").map_or_else(skip_or_panic, Some)
}

/// The pinned Broca commit: the first line of `llm-runner.rev` that is not
/// blank or a `#` comment.
fn pinned_rev() -> String {
    include_str!("../llm-runner.rev")
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with('#'))
        .unwrap_or_default()
        .to_string()
}

/// Where the pinned engine source is unpacked. The source layout lives under
/// prefrontal's own `target/sibling-target/broca-pin`:
///
/// - `src/<pin-set>/broca`: the pinned tree, unpacked from `git archive`.
/// - `src/<pin-set>/commons`, `src/<pin-set>/subconscious`: archived dependency
///   pins, because the workspace reaches them by `../../../<name>` path deps.
///   Each pin set has its own immutable layout; no path resolves to live sources.
///
/// A stable path under `target/` rather than the per-process test scratch root
/// keeps the unpacked tree and its build cache valid across runs: a fresh path
/// each run would change Cargo's hash for the sibling path deps and rebuild the
/// whole engine every time, and the scratch sweep could delete a shared tree
/// while another test process is still compiling from it.
struct PinLayout {
    root: PathBuf,
    checkout: PathBuf,
}

impl PinLayout {
    fn new(sha: &str) -> Self {
        let root = prefrontal_test_support::sibling_target_dir("broca-pin");
        // Canonicalize so pin_fence_violations compares this root and the
        // canonical engine repo path in the same normalized form.
        let root = root.canonicalize().unwrap_or(root);
        Self {
            checkout: root.join("src").join(sha).join("broca"),
            root,
        }
    }
}

fn pinned_llm_runner_binary() -> Option<PathBuf> {
    let repo = llm_runner_repo()?;
    if !repo.join("Cargo.toml").exists() {
        return skip_or_panic(format!("llm-runner sibling repo missing at {repo:?}"));
    }

    let sha = pinned_rev();
    assert_eq!(
        sha.len(),
        40,
        "llm-runner.rev must contain a full commit sha"
    );
    let dependencies = [
        ("commons", include_str!("../llm-runner-commons.rev").trim()),
        (
            "subconscious",
            include_str!("../llm-runner-subconscious.rev").trim(),
        ),
    ];
    let build_revision =
        prefrontal_test_support::pinned_sibling_build_revision(&sha, &dependencies);
    let layout = PinLayout::new(&build_revision);
    let worktrees_before = registered_worktrees(&repo).unwrap_or_else(|e| panic!("{e}"));

    let src_root = layout.checkout.parent().expect("pin checkout has a parent");
    for (name, pin) in dependencies {
        ensure_pin_workspace_sibling(&repo, src_root, name, pin)?;
    }
    // Keep the acceptance lane tied to a deliberately-bumped engine commit: a red lane means
    // contract drift against this pinned revision, not unrelated work in the sibling checkout.
    // Updating `llm-runner.rev` should be a ritual that carries the engine diff summary.
    if let Err(e) = materialize_pinned_tree(&repo, &sha, &layout.checkout) {
        return skip_or_panic(e);
    }

    let binary = prefrontal_test_support::cached_sibling_binary_with_target(
        "broca",
        &build_revision,
        "ck-broca",
        |target| {
            let status =
                prefrontal_test_support::sibling_cargo_build(&layout.checkout, target, "ck-broca")
                    .args(["-p", "broca-module-serve"])
                    .status()
                    .expect("spawn cargo build for pinned llm-runner");
            assert!(
                status.success(),
                "building pinned ck-broca failed at {:?}",
                layout.checkout
            );
        },
    );
    // The sibling cache returns `binary.executable`, a read-only ckdev-* copy
    // under `/tmp` that the test runs; that copy's directory is not where Cargo
    // built it. The pin fence below therefore checks that `binary.target_dir`,
    // the cached Cargo target, lies under the allowed roots, so a build that
    // wrote elsewhere is still caught.

    let worktrees_after = registered_worktrees(&repo).unwrap_or_else(|e| panic!("{e}"));
    let violations = pin_fence_violations(&PinFence {
        repo: &repo,
        sha: &sha,
        worktrees_before: &worktrees_before,
        worktrees_after: &worktrees_after,
        checkout: &layout.checkout,
        target_dir: &binary.target_dir,
        allowed_roots: &[
            layout.root.clone(),
            prefrontal_test_support::sibling_cache_root(),
        ],
    });
    assert!(
        violations.is_empty(),
        "pinned engine setup escaped prefrontal's scratch and target: {violations:#?}"
    );
    Some(binary.executable)
}

#[test]
#[ignore = "prebuilds the exact Broca pin before the acceptance clock starts"]
fn gate_prebuild_pinned_broca() {
    assert!(
        pinned_llm_runner_binary().is_some(),
        "pinned Broca is required for the Model Runner acceptance test"
    );
}

/// Unpack `sha` from `repo` into `dest` with `git archive | tar -x`.
///
/// An archive, not `git worktree add` or a clone: a worktree registers itself
/// in the source repository (it shows up in `git worktree list` there and
/// holds the pinned commit against its gc), and a clone's `.git` would carry
/// the source's config and alternates. An archive is only the tracked files
/// at that commit, which is all the build reads (the pinned tree has no
/// submodules or LFS objects). `git archive` stamps every file with the commit
/// time, so re-unpacking the same revision leaves Cargo's fingerprints valid.
///
/// Unpacking goes into a per-process staging directory that is renamed into
/// place, so a concurrent test process sees either no tree or a complete one.
fn materialize_pinned_tree(repo: &Path, sha: &str, dest: &Path) -> Result<(), String> {
    if dest.join("Cargo.toml").exists() {
        return Ok(());
    }
    let parent = dest.parent().ok_or("pin checkout has no parent")?;
    let name = dest
        .file_name()
        .ok_or("pin checkout has no name")?
        .to_string_lossy();
    let staging = parent.join(format!(".{name}.{}.staging", std::process::id()));
    let _ = std::fs::remove_dir_all(&staging);
    std::fs::create_dir_all(&staging)
        .map_err(|e| format!("create pin staging dir {staging:?}: {e}"))?;

    let mut git = prefrontal_test_support::snapshot_git_command(repo)
        .args(["archive", "--format=tar", sha])
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn git archive: {e}"))?;
    let archive = git.stdout.take().ok_or("git archive has no stdout")?;
    let tar = StdCommand::new("tar")
        .arg("-x")
        .arg("-f")
        .arg("-")
        .arg("-C")
        .arg(&staging)
        .stdin(archive)
        .status()
        .map_err(|e| format!("spawn tar -x: {e}"))?;
    let git = git
        .wait()
        .map_err(|e| format!("wait for git archive: {e}"))?;
    if !git.success() || !tar.success() {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(format!(
            "unpacking pinned llm-runner rev {sha} from {repo:?} failed (git archive {git}, tar {tar})"
        ));
    }
    if let Err(e) = std::fs::rename(&staging, dest) {
        let _ = std::fs::remove_dir_all(&staging);
        // Another test process finished the same unpack first.
        if !dest.join("Cargo.toml").exists() {
            return Err(format!("move pinned tree into {dest:?}: {e}"));
        }
    }
    Ok(())
}

/// Archive a dependency beside the pinned engine so relative Cargo paths never
/// resolve to the operator's changing sibling checkout.
fn ensure_pin_workspace_sibling(
    repo: &Path,
    src_root: &Path,
    sibling: &str,
    sha: &str,
) -> Option<()> {
    let source = repo
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(sibling);
    if let Err(e) = materialize_pinned_tree(&source, sha, &src_root.join(sibling)) {
        return skip_or_panic(e);
    }
    Some(())
}

/// One registered worktree of a repository, from `git worktree list --porcelain`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RegisteredWorktree {
    path: PathBuf,
    head: String,
    /// No branch checked out, which is how a worktree added for a bare
    /// commit (as the old harness did for the pin) is registered.
    detached: bool,
}

fn registered_worktrees(repo: &Path) -> Result<Vec<RegisteredWorktree>, String> {
    let output = prefrontal_test_support::snapshot_git_command(repo)
        .args(["worktree", "list", "--porcelain"])
        .output()
        .map_err(|e| format!("spawn git worktree list in {repo:?}: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "git worktree list in {repo:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    let mut worktrees = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        if let Some(path) = line.strip_prefix("worktree ") {
            worktrees.push(RegisteredWorktree {
                path: PathBuf::from(path),
                head: String::new(),
                detached: false,
            });
        } else if line == "detached" {
            if let Some(last) = worktrees.last_mut() {
                last.detached = true;
            }
        } else if let (Some(head), Some(last)) = (line.strip_prefix("HEAD "), worktrees.last_mut())
        {
            last.head = head.to_string();
        }
    }
    Ok(worktrees)
}

/// The pinned-engine setup's paths and the engine repo's worktree list before
/// and after it, checked by [`pin_fence_violations`].
struct PinFence<'a> {
    repo: &'a Path,
    sha: &'a str,
    worktrees_before: &'a [RegisteredWorktree],
    worktrees_after: &'a [RegisteredWorktree],
    checkout: &'a Path,
    target_dir: &'a Path,
    /// Prefrontal-owned directories the checkout and build output must stay in.
    allowed_roots: &'a [PathBuf],
}

/// Every way the pinned-engine setup reached outside prefrontal's own
/// directories: a worktree it registered in the engine repository, a checkout
/// that is a git worktree or clone, or a checkout or build dir outside the
/// allowed roots or inside the engine repository.
///
/// The engine repository is the operator's live checkout, and other agents
/// add and remove worktrees in it while this test runs, so the worktree check
/// looks only at worktrees that appeared during setup and flags those that
/// point into the pin directories or are detached at the pinned commit. A new
/// worktree on a branch is another agent's task, even when that branch is at
/// the pinned commit (the pin usually tracks Broca's main branch).
fn pin_fence_violations(fence: &PinFence<'_>) -> Vec<String> {
    let mut violations = Vec::new();
    let mut fenced_paths = vec![fence.checkout.to_path_buf(), fence.target_dir.to_path_buf()];
    fenced_paths.extend(fence.allowed_roots.iter().cloned());
    for added in fence
        .worktrees_after
        .iter()
        .filter(|w| !fence.worktrees_before.contains(w))
    {
        let into_pin_dirs = fenced_paths.iter().any(|root| added.path.starts_with(root));
        if into_pin_dirs || (added.detached && added.head == fence.sha) {
            violations.push(format!(
                "worktree {:?} at {} registered in {:?}",
                added.path, added.head, fence.repo
            ));
        }
    }
    if std::fs::symlink_metadata(fence.checkout.join(".git")).is_ok() {
        violations.push(format!(
            "pin checkout {:?} is a git worktree or clone",
            fence.checkout
        ));
    }
    for (what, path) in [
        ("checkout", fence.checkout),
        ("build dir", fence.target_dir),
    ] {
        if !fence
            .allowed_roots
            .iter()
            .any(|root| path.starts_with(root))
        {
            violations.push(format!(
                "pin {what} {path:?} is outside {:?}",
                fence.allowed_roots
            ));
        }
        if path.starts_with(fence.repo) {
            violations.push(format!(
                "pin {what} {path:?} is inside the engine repo {:?}",
                fence.repo
            ));
        }
    }
    violations
}

fn build_subc_core() -> Option<SubcDaemonBinary> {
    SubcDaemonBinary::try_build_with_test_support().map_or_else(skip_or_panic, Some)
}

fn aimock_argv() -> Vec<PathBuf> {
    if let Ok(cmd) = std::env::var("AIMOCK_CMD") {
        return cmd.split_whitespace().map(PathBuf::from).collect();
    }
    // Without an engine checkout there is no aimock to run: an empty argv makes
    // AiMock::start return None, and llm_runner_repo has already reported the
    // skip.
    let Some(repo) = llm_runner_repo() else {
        return Vec::new();
    };
    let cli = repo.join("node_modules/@copilotkit/aimock/dist/cli.js");
    if !cli.is_file() {
        return skip_or_panic(format!(
            "broca sibling has no installed dependencies: {}",
            cli.display()
        ))
        .unwrap_or_default();
    }
    vec![PathBuf::from("node"), cli]
}

struct AiMock {
    child: Child,
    base_url: String,
    dir: PathBuf,
}

impl Drop for AiMock {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl AiMock {
    async fn start(tag: &str, fixtures_json: &str) -> Option<Self> {
        let dir = unique_temp_dir(&format!("alfonso-llmr-acceptance-aimock-{tag}"));
        let _ = std::fs::remove_dir_all(&dir);
        if let Err(error) = std::fs::create_dir_all(&dir) {
            return skip_or_panic(format!(
                "cannot create aimock fixture dir {}: {error}",
                dir.display()
            ));
        }
        let fixture_path = dir.join("fixtures.json");
        if let Err(error) = std::fs::write(&fixture_path, fixtures_json) {
            return skip_or_panic(format!(
                "cannot write aimock fixture {}: {error}",
                fixture_path.display()
            ));
        }

        let argv = aimock_argv();
        let Some((program, args)) = argv.split_first() else {
            return skip_or_panic("aimock command is empty");
        };
        let stderr_path = dir.join("aimock.stderr.log");
        let stderr = match std::fs::File::create(&stderr_path) {
            Ok(file) => Stdio::from(file),
            Err(error) => {
                return skip_or_panic(format!(
                    "cannot capture aimock stderr {}: {error}",
                    stderr_path.display()
                ));
            }
        };
        let mut child = match Command::new(program)
            .args(args)
            .arg("--fixtures")
            .arg(&fixture_path)
            .arg("--port")
            .arg("0")
            .arg("--host")
            .arg("127.0.0.1")
            .stdout(Stdio::piped())
            .stderr(stderr)
            .kill_on_drop(true)
            .spawn()
        {
            Ok(child) => child,
            Err(e) => return skip_or_panic(format!("cannot spawn aimock ({program:?}): {e}")),
        };

        let Some(stdout) = child.stdout.take() else {
            return skip_or_panic("aimock stdout pipe is unavailable");
        };
        let mut lines = BufReader::new(stdout).lines();
        let mut observed_stdout = String::new();
        let base_url = match timeout(Duration::from_secs(20), async {
            while let Ok(Some(line)) = lines.next_line().await {
                if let Some(addr) = parse_listening_addr(&line) {
                    return Some(format!("http://{addr}"));
                }
                if observed_stdout.len() < 8192 {
                    observed_stdout.extend(line.chars().take(1024));
                    observed_stdout.push('\n');
                }
            }
            None
        })
        .await
        {
            Ok(Some(url)) => url,
            _ => {
                let status = child.try_wait().ok().flatten();
                if status.is_none() {
                    let _ = child.start_kill();
                    let _ = timeout(Duration::from_secs(1), child.wait()).await;
                }
                let stderr = std::fs::read_to_string(&stderr_path)
                    .unwrap_or_else(|error| format!("cannot read stderr: {error}"));
                let stderr: String = stderr.chars().take(8192).collect();
                return skip_or_panic(format!(
                    "aimock never reported a listening port; command={argv:?}; exit={status:?}; stderr at {}:\n{stderr}\nstdout:\n{observed_stdout}",
                    stderr_path.display()
                ));
            }
        };

        Some(Self {
            child,
            base_url,
            dir,
        })
    }
}

fn parse_listening_addr(line: &str) -> Option<String> {
    let start = line.find("http://")? + "http://".len();
    let rest = &line[start..];
    let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
    let addr = rest[..end].trim_end_matches('/');
    addr.contains(':').then(|| addr.to_string())
}

// The startup fixture launches Bash with POSIX shell syntax.
#[cfg(all(test, unix))]
mod aimock_startup_tests {
    use super::*;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    struct EnvRestore(Vec<(&'static str, Option<std::ffi::OsString>)>);

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (name, value) in &self.0 {
                if let Some(value) = value {
                    std::env::set_var(name, value);
                } else {
                    std::env::remove_var(name);
                }
            }
        }
    }

    fn required_environment() -> EnvRestore {
        let previous = ["LLMR_REQUIRE_ACCEPTANCE", "LLM_RUNNER_REPO", "AIMOCK_CMD"]
            .into_iter()
            .map(|name| (name, std::env::var_os(name)))
            .collect();
        std::env::set_var("LLMR_REQUIRE_ACCEPTANCE", "1");
        EnvRestore(previous)
    }

    fn panic_text(panic: Box<dyn std::any::Any + Send>) -> String {
        panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
            .expect("aimock requirement panic contains text")
    }

    #[test]
    fn missing_aimock_dependencies_are_a_named_requirement() {
        let _lock = ENV_LOCK.lock().unwrap();
        let _restore = required_environment();
        let scratch = prefrontal_test_support::ScratchDir::new("aimock-missing-cli");
        std::env::set_var("LLM_RUNNER_REPO", scratch.path());
        std::env::remove_var("AIMOCK_CMD");
        let message = panic_text(std::panic::catch_unwind(aimock_argv).unwrap_err());
        assert!(
            message.contains("broca sibling has no installed dependencies"),
            "{message}"
        );
        assert!(
            message.contains("@copilotkit/aimock/dist/cli.js"),
            "{message}"
        );
    }

    #[test]
    fn aimock_startup_failure_includes_child_stderr() {
        let _lock = ENV_LOCK.lock().unwrap();
        let _restore = required_environment();
        // Keep the shell command one argument for the whitespace-split override.
        std::env::set_var(
            "AIMOCK_CMD",
            "bash -c echo${IFS}AIMOCK_STARTUP_DIAGNOSTIC>&2;exit${IFS}27",
        );
        let panic = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                match tokio::spawn(AiMock::start("stderr-control", "{}")).await {
                    Err(error) => error.into_panic(),
                    Ok(_) => panic!("a failed aimock process must refuse acceptance"),
                }
            });
        let message = panic_text(panic);
        assert!(
            message.contains("aimock never reported a listening port"),
            "{message}"
        );
        assert!(message.contains("AIMOCK_STARTUP_DIAGNOSTIC"), "{message}");
        assert!(message.contains("aimock.stderr.log"), "{message}");
    }
}

struct AcceptanceDaemon {
    child: prefrontal_test_support::TestDaemon,
    dir: PathBuf,
    connection_file: PathBuf,
    failure_logs_reported: bool,
}

impl Drop for AcceptanceDaemon {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.report_failure_logs();
        }
        self.child.stop();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl AcceptanceDaemon {
    fn report_failure_logs(&mut self) {
        if std::mem::replace(&mut self.failure_logs_reported, true) {
            return;
        }
        // The rig deletes its data on drop, and subc keeps managed-child stderr
        // out of its own stderr. Copy both sources into nextest's failure output.
        for relative in [
            "daemon.log".to_string(),
            "data/cortexkit/run/logs/subc".to_string(),
            format!("data/cortexkit/run/logs/{MODULE_ID}.stderr.log"),
            format!("data/cortexkit/run/logs/{MODULE_ID}.stdout.log"),
            format!("data/cortexkit/run/logs/{LLM_RUNNER_MODULE_ID}.stderr.log"),
            format!("data/{}/daemon.log", prefrontal_core::DATA_DIRECTORY),
        ] {
            report_log_family(&self.dir.join(relative));
        }
    }

    async fn start(tag: &str, aimock_base_url: &str, llmr_module_serve: &Path) -> Option<Self> {
        let subc_core = build_subc_core()?;
        let alfonso_module = crate::common::core_module_binary();
        assert!(
            alfonso_module.exists(),
            "prefrontal-core-module test binary missing at {alfonso_module:?}"
        );
        assert!(
            llmr_module_serve.exists(),
            "pinned llmr-module-serve binary missing at {llmr_module_serve:?}"
        );

        let dir = unique_temp_dir(&format!("alfonso-llmr-acceptance-{tag}"));
        let _ = std::fs::remove_dir_all(&dir);
        let config_dir = dir.join("config/cortexkit");
        let runtime_dir = dir.join("runtime");
        let data_home = dir.join("data");
        std::fs::create_dir_all(&config_dir).ok()?;
        std::fs::create_dir_all(&runtime_dir).ok()?;
        std::fs::create_dir_all(&data_home).ok()?;
        crate::common::prepare_core_store(&data_home);
        let worktree_root = unique_temp_dir(&format!("alfonso-llmr-acceptance-wt-{tag}"));
        std::fs::create_dir_all(&worktree_root).ok()?;
        common::write_prefrontal_settings(
            &dir,
            &common::isolated_worktree_settings(&worktree_root),
        );

        // Broca encrypts new session storage with a deployment key it loads after
        // startup, and refuses to open a session until one is loaded. This scratch
        // rig has no deployment key, so it stores its sessions unencrypted, the
        // way Model Runner's own test rigs run. Never set outside a scratch rig.
        let broca_config = config_dir.join("broca.jsonc");
        std::fs::write(
            &broca_config,
            json!({"session_storage": {"encryption": "off"}}).to_string(),
        )
        .ok()?;

        let mut config = json!({
            "version": 1,
            "storage": { "backend": "sqlite", "data_home": data_home },
            "modules": {
                LLM_RUNNER_MODULE_ID: {
                    "reserved": true,
                    "program": llmr_module_serve,
                    "args": [],
                    "env": {
                        "BROCA_CONFIG_PATH": broca_config,
                        "BROCA_PROVIDER_BASE_URL": aimock_base_url,
                        "BROCA_TOOL_MODULE": MODULE_ID,
                        "BROCA_IDLE_TTL_MS": "120000"
                    },
                    "enabled": true
                },
                MODULE_ID: {
                    "reserved": true,
                    "program": alfonso_module,
                    "args": [],
                    "env": {
                        "PREFRONTAL_CORE_DIAGNOSTICS": "1",
                        "PREFRONTAL_WORKTREE_ROOT": worktree_root,
                        "ALFONSO_CORE_TEST_IDLE_SECONDS": "999"
                    },
                    "enabled": true
                }
            }
        });
        common::head_runner::configure(&dir, &mut config);
        std::fs::write(
            config_dir.join("subc.jsonc"),
            serde_json::to_vec_pretty(&config).unwrap(),
        )
        .ok()?;

        let connection_file = runtime_dir.join("subc-connection.json");
        eprintln!(
            "acceptance daemon {tag}: Broca pin={} executable={}; core={}; rig={}",
            pinned_rev(),
            llmr_module_serve.display(),
            alfonso_module.display(),
            dir.display()
        );
        let daemon_log =
            std::fs::File::create(dir.join("daemon.log")).expect("create acceptance daemon log");
        let operator_script = dir.join("operator.script");
        std::fs::write(&operator_script, "approve\napprove").ok()?;
        let child = subc_core
            .command(&dir)
            .env("SUBC_TEST_OPERATOR_SCRIPT", operator_script)
            .env("SUBC_TEST_OPERATOR_EVENTS", dir.join("operator.events"))
            // Stamp the operator app's route, which the rig reads work through.
            .env(
                "SUBC_TEST_OPERATOR_APP_HARNESS",
                common::OPERATOR_APP_HARNESS,
            )
            .env_remove("PREFRONTAL_CORE_PROJECTS_REGISTRY")
            .env("SUBC_PORT", "0")
            .stdout(Stdio::from(
                daemon_log.try_clone().expect("clone acceptance daemon log"),
            ))
            .stderr(Stdio::from(daemon_log))
            .kill_on_drop(true)
            .spawn()
            .expect("spawn ck-subc");

        let deadline = Instant::now() + SETUP_TIMEOUT;
        while !connection_file.exists() {
            if Instant::now() >= deadline {
                return skip_or_panic("daemon never published its connection file");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        Some(Self {
            child,
            dir,
            connection_file,
            failure_logs_reported: false,
        })
    }
}

fn selected_failure_log_lines(log: &str) -> Vec<(usize, &str)> {
    let lines: Vec<_> = log.lines().collect();
    let tail_start = lines.len().saturating_sub(300);
    lines
        .into_iter()
        .enumerate()
        .filter(|(index, line)| {
            let line = line.to_ascii_lowercase();
            *index >= tail_start
                || [
                    "subscribe",
                    "closed",
                    "soft-gate",
                    "run.status",
                    "role.describe",
                ]
                .iter()
                .any(|needle| line.contains(needle))
        })
        .map(|(index, line)| (index + 1, line))
        .collect()
}

fn report_log_family(path: &Path) {
    let name = path.file_name().expect("log file name").to_string_lossy();
    let mut files: Vec<_> = path
        .parent()
        .and_then(|parent| std::fs::read_dir(parent).ok())
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|candidate| {
            candidate.file_name().is_some_and(|candidate| {
                let candidate = candidate.to_string_lossy();
                candidate == name
                    || candidate
                        .strip_prefix(name.as_ref())
                        .is_some_and(|suffix| suffix.starts_with('.'))
            })
        })
        .collect();
    files.sort();
    if files.is_empty() {
        eprintln!(
            "acceptance failure log {}: no log files found",
            path.display()
        );
    }
    for file in files {
        eprintln!(
            "--- acceptance failure log {} (last 300 lines plus all diagnostic matches) ---",
            file.display()
        );
        match std::fs::read(&file) {
            Ok(bytes) => {
                let log = String::from_utf8_lossy(&bytes);
                for (line, text) in selected_failure_log_lines(&log) {
                    eprintln!("{line}: {text}");
                }
            }
            Err(error) => eprintln!("could not read {}: {error}", file.display()),
        }
        eprintln!("--- end acceptance failure log {} ---", file.display());
    }
}

#[cfg(test)]
mod failure_log_tests {
    use super::selected_failure_log_lines;

    #[test]
    fn failure_logs_retain_old_diagnostics_and_the_last_300_lines_once() {
        let mut lines = vec!["irrelevant old line".to_string(); 310];
        for (index, keyword) in [
            "subscribe",
            "CLOSED",
            "soft-gate",
            "run.status",
            "role.describe",
        ]
        .into_iter()
        .enumerate()
        {
            lines[index] = format!("old {keyword} detail");
        }
        lines[305] = "recent subscribe detail".into();
        let log = lines.join("\n");
        let selected = selected_failure_log_lines(&log);
        let expected = (1..=5).chain(11..=310).collect::<Vec<_>>();
        assert_eq!(
            selected.iter().map(|(line, _)| *line).collect::<Vec<_>>(),
            expected
        );
        assert_eq!(
            selected
                .iter()
                .filter(|(_, line)| *line == "recent subscribe detail")
                .count(),
            1
        );
    }

    #[test]
    fn failure_logs_keep_short_logs_and_empty_logs_without_padding() {
        assert_eq!(
            selected_failure_log_lines("first\nsecond\n"),
            vec![(1, "first"), (2, "second")]
        );
        assert!(selected_failure_log_lines("").is_empty());
    }
}

struct AcceptanceRig {
    _daemon: AcceptanceDaemon,
    consumer: TcpStream,
    route: TestRoute,
    host: Arc<Mutex<HostState>>,
    project_root: PathBuf,
    _host_stop: oneshot::Sender<()>,
    _aft_stop: oneshot::Sender<()>,
    _routing_stop: oneshot::Sender<()>,
    _entorhinal_stop: oneshot::Sender<()>,
    _head_runner_stop: oneshot::Sender<()>,
    seq: u64,
}

/// The tool names the live AFT module serves.
const MASON_AFT_TOOLS: &[&str] = &[
    "apply_patch",
    "ast_replace",
    "ast_search",
    "bash",
    "callgraph",
    "conflicts",
    "delete",
    "edit",
    "glob",
    "grep",
    "import",
    "inspect",
    "move",
    "outline",
    "patch",
    "powershell",
    "read",
    "safety",
    "search",
    "status",
    "write",
    "zoom",
];

impl AcceptanceRig {
    async fn start(tag: &str, aimock_base_url: &str, llmr_module_serve: &Path) -> Option<Self> {
        let daemon = AcceptanceDaemon::start(tag, aimock_base_url, llmr_module_serve).await?;
        let (_, head_runner_stop) =
            common::head_runner::connect(&daemon.dir, &daemon.connection_file).await;
        let provider_id = "op-parent".to_string();
        let host = Arc::new(Mutex::new(HostState::default()));
        let host_stop = spawn_host_provider(
            &daemon.connection_file,
            format!("prefrontal-host:{provider_id}"),
            Arc::clone(&host),
        )
        .await;

        // A mason's fetch plan composes AFT's tool surface; the repository reader, editor and
        // shell are found by these tags, as the live AFT advertises them. The model fixture
        // invokes only the `ask` tool.
        let aft_tools: Vec<(&str, &[&str])> = MASON_AFT_TOOLS
            .iter()
            .map(|name| {
                let tags: &[&str] = match *name {
                    "bash" => &["shell.exec/v1"],
                    "edit" => &["code.edit/v1"],
                    "read" => &["code.read/v1"],
                    "search" => &["code.search/v1"],
                    _ => &[],
                };
                (*name, tags)
            })
            .collect();
        let (aft_stop, _) =
            spawn_tool_role_provider(&daemon.connection_file, "aft", &aft_tools).await;
        let routing_stop = common::host_rig::spawn_routing_provider(&daemon.connection_file).await;

        let mut consumer = connect_consumer(&daemon.connection_file).await;
        wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
        wait_for_catalog(&mut consumer, LLM_RUNNER_MODULE_ID, SETUP_TIMEOUT).await;
        wait_for_catalog(&mut consumer, "aft", SETUP_TIMEOUT).await;

        let project_root = unique_temp_dir(&format!("alfonso-llmr-acceptance-project-{tag}"));
        std::fs::create_dir_all(&project_root).unwrap();
        common::head_runner::set_project_root(&daemon.dir, &project_root);
        assert!(
            !project_root.join(".git").exists(),
            "acceptance root must be fresh"
        );
        let git = |args: &[&str]| {
            let result = StdCommand::new("git")
                .args(args)
                .current_dir(&project_root)
                .status()
                .unwrap();
            assert!(result.success(), "git {args:?} failed: {result}");
        };
        git(&["init", "-q", "-b", "main"]);
        std::fs::write(project_root.join("README.md"), "acceptance fixture\n").unwrap();
        git(&["add", "README.md"]);
        git(&[
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "user.name=fixture",
            "commit",
            "-q",
            "-m",
            "init",
        ]);
        // Classification must have a real single-root registry answer before route.open.
        let (entorhinal_stop, _) =
            spawn_single_root_entorhinal(&daemon.connection_file, &project_root).await;
        wait_for_catalog(&mut consumer, "entorhinal", SETUP_TIMEOUT).await;
        let route = route_open(&mut consumer, &project_root, 1).await;
        Some(Self {
            _daemon: daemon,
            consumer,
            route,
            host,
            project_root,
            _host_stop: host_stop,
            _aft_stop: aft_stop,
            _routing_stop: routing_stop,
            _entorhinal_stop: entorhinal_stop,
            _head_runner_stop: head_runner_stop,
            seq: 10_000,
        })
    }

    fn next_corr(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn store_path(&self) -> PathBuf {
        common::rig_core_store(&self._daemon.dir)
    }

    async fn head_work(&mut self, session: &str, args: Value) -> Value {
        let store = self.store_path();
        common::ensure_head(&store, "opencode", session);
        let corr = self.next_corr();
        let route =
            common::head_tool_route_open(&mut self.consumer, &store, corr, "opencode", session)
                .await;
        let corr = self.next_corr();
        common::head_tool_call(
            &mut self.consumer,
            route,
            corr,
            "work",
            &format!("s3-work-{corr}"),
            args,
        )
        .await
    }

    async fn op(&mut self, method: &str, params: Value) -> Value {
        // Work-control operations go as the operator app, as in the shared rig.
        let route = if common::host_rig::work_control_op(method) {
            let corr = self.next_corr();
            common::route_open_with_identity(
                &mut self.consumer,
                corr,
                common::OPERATOR_APP_HARNESS,
                common::ROUTE_SESSION,
            )
            .await
        } else {
            self.route
        };
        let corr = self.next_corr();
        work_op(&mut self.consumer, route, corr, method, params).await
    }

    async fn sweep(&mut self) -> Value {
        self.op("manager.run_sweep", json!({})).await
    }

    async fn launch_wait_running(&mut self, task_id: &str) -> Value {
        let corr = self.next_corr();
        wait_for_running(
            &mut self.consumer,
            self.route,
            corr,
            task_id,
            ACCEPTANCE_TIMEOUT,
        )
        .await
    }

    async fn open_llm_route(&mut self, session: &str, project_root: &Path) -> TestRoute {
        let target = RouteTarget::ManagementSurface {
            module_id: LLM_RUNNER_MODULE_ID.to_string(),
        };
        // The module's own bind identity for its worker sessions; any other
        // identity reads a different, empty Broca session.
        let identity = llm_runner_consumer::bind_identity(project_root, session);
        let corr = self.next_corr();
        let frame = control_rpc(
            &mut self.consumer,
            corr,
            json!({ "op": "route.open", "target": target, "identity": identity }),
        )
        .await;
        assert_eq!(
            frame.header.ty,
            FrameType::Response,
            "llm-runner route.open should succeed: {}",
            String::from_utf8_lossy(&frame.body)
        );
        let value: Value = serde_json::from_slice(&frame.body).unwrap();
        TestRoute {
            channel: value["route_channel"].as_u64().unwrap() as u16,
            epoch: value["route_epoch"].as_u64().unwrap() as u32,
        }
    }

    async fn llm_read(&mut self, llm_route: TestRoute) -> Value {
        let corr = self.next_corr();
        raw_route_request(
            &mut self.consumer,
            llm_route,
            corr,
            json!({ "method": "session.read", "params": { "from_ordinal": 0, "limit": 500 } }),
        )
        .await["result"]
            .clone()
    }
}

async fn wait_for_pending_ask(
    rig: &mut AcceptanceRig,
    parent: &str,
    llm_route: TestRoute,
) -> prefrontal_core::ask::types::AskRequest {
    use prefrontal_core::ask::store::AskStore;
    let store = prefrontal_core_store::AlfonsoCoreStore::open_read_only(
        &prefrontal_core_store::dev_descriptor(MODULE_ID, rig.store_path().to_string_lossy()),
    )
    .unwrap();
    let deadline = Instant::now() + ACCEPTANCE_TIMEOUT;
    loop {
        if let Some(first) = store
            .list_pending_for_parent(Some(parent))
            .unwrap()
            .into_iter()
            .next()
        {
            return first;
        }
        if Instant::now() >= deadline {
            let transcript = rig.llm_read(llm_route).await;
            panic!("timed out waiting for parked ask; worker transcript: {transcript}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_intent_status(rig: &mut AcceptanceRig, effect_id: &str, status: &str) -> Value {
    let deadline = Instant::now() + ACCEPTANCE_TIMEOUT;
    loop {
        let intent = rig
            .op("manager.get_intent", json!({ "effectId": effect_id }))
            .await;
        if intent["status"] == json!(status) {
            return intent;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for intent {effect_id} status {status}; last={intent}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_llm_read(
    rig: &mut AcceptanceRig,
    llm_route: TestRoute,
    predicate: impl Fn(&Value) -> bool,
    label: &str,
) -> Value {
    let deadline = Instant::now() + ACCEPTANCE_TIMEOUT;
    loop {
        let read = rig.llm_read(llm_route).await;
        if predicate(&read) {
            return read;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for llm-runner transcript to contain {label}; last={read}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_task_state_quick(
    rig: &mut AcceptanceRig,
    task_id: &str,
    expected: &str,
) -> Value {
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        let state = rig
            .op("manager.task_state", json!({ "backgroundTaskId": task_id }))
            .await;
        if state["taskState"] == json!(expected) {
            return state;
        }
        if Instant::now() >= deadline {
            let task = rig
                .op("manager.get_task", json!({ "backgroundTaskId": task_id }))
                .await;
            let status = rig.op("manager.status", json!({})).await;
            rig._daemon.report_failure_logs();
            panic!("timed out waiting for task {task_id} state {expected} without an explicit sweep/gate; last={state}; task={task}; manager={status}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn json_contains(value: &Value, needle: &str) -> bool {
    match value {
        Value::String(s) => s.contains(needle),
        Value::Array(items) => items.iter().any(|v| json_contains(v, needle)),
        Value::Object(map) => map.values().any(|v| json_contains(v, needle)),
        _ => false,
    }
}

fn count_string_values_containing(value: &Value, needle: &str) -> usize {
    match value {
        Value::String(s) => usize::from(s.contains(needle)),
        Value::Array(items) => items
            .iter()
            .map(|v| count_string_values_containing(v, needle))
            .sum(),
        Value::Object(map) => map
            .values()
            .map(|v| count_string_values_containing(v, needle))
            .sum(),
        _ => 0,
    }
}

const FIXTURES: &str = r#"{
  "fixtures": [
    {
      "match": { "userMessage": "Runner wire probe", "hasToolResult": false },
      "response": { "content": "Ready." }
    },
    {
      "match": { "userMessage": "S3 initial", "hasToolResult": false },
      "response": {
        "toolCalls": [
          {
            "name": "ask",
            "arguments": {
              "question": "Which acceptance route should the worker use?",
              "context": "The S3 acceptance lane must pause for a parent answer before finalizing.",
              "why_it_matters": "The parent answer must reach the worker before it completes.",
              "options": ["pinned", "floating"],
              "urgency": "high"
            }
          }
        ]
      }
    },
    {
      "match": { "userMessage": "S3 initial", "hasToolResult": true },
      "response": { "content": "The parent answer was consumed; S3_COMPLETE\n<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[],\"commit_sha\":\"\",\"verified\":[],\"artifacts\":{},\"notes\":[]}</alfonso_background_result>" }
    },
    {
      "match": { "hasToolResult": true },
      "response": { "content": "Waiting for the parent answer before finalizing." }
    }
  ]
}"#;

async fn assert_pinned_runner_core_read_status_contract(
    consumer: &LlmRunnerConsumer,
    project_root: &Path,
    session: &str,
) {
    // Use the production client, not llm_read's smaller hand-written request:
    // the pinned engine must decode every field the core client actually sends.
    consumer
        .read_page(project_root, session, Some(0), 1)
        .await
        .expect("pinned_runner_core_wire_contract: session.read rejected core request fields");
    consumer
        .status_snapshot(project_root, session, None)
        .await
        .expect("pinned_runner_core_wire_contract: run.status rejected core session-status fields");
}

async fn assert_pinned_runner_core_wire_contract(rig: &AcceptanceRig) {
    let consumer = LlmRunnerConsumer::connect(&rig._daemon.connection_file)
        .await
        .expect("connect wire acceptance consumer");
    let session = "runner-wire-acceptance";
    assert_pinned_runner_core_read_status_contract(&consumer, &rig.project_root, session).await;
    let admitted = consumer
        .send_with_tool_declarations(
            &rig.project_root,
            session,
            "send-wire-probe",
            json!({
                "prompt": "Runner wire probe",
                "model": { "provider": "mock", "model": "mock-model" },
            }),
            json!([]),
        )
        .await
        .expect("pinned_runner_core_wire_contract: session.send rejected core request fields");
    // A queued receipt has no run yet, and core never derives a run id from a
    // submission id; ask for session status then, and for the named run otherwise.
    let run_id = match &admitted {
        llm_runner_consumer::LlmRunnerSendResponse::Pending { .. } => None,
        _ => Some(
            admitted
                .run_id()
                .expect("pinned_runner_core_wire_contract: send receipt must name its run"),
        ),
    };
    consumer
        .status_snapshot(&rig.project_root, session, run_id)
        .await
        .expect("pinned_runner_core_wire_contract: run.status rejected core named-run fields");
    eprintln!("pinned_runner_core_wire_contract: session.read, session.send and run.status accepted core request fields");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "builds pinned llm-runner + subc-core and binds loopback ports"]
async fn real_llm_runner_ask_answer_completion_contract() {
    use prefrontal_core::ask::{store::AskStore, types::AskRecipientKind};
    use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
    let Some(aimock) = AiMock::start("s3", FIXTURES).await else {
        return;
    };
    let Some(llmr_module_serve) = pinned_llm_runner_binary() else {
        return;
    };
    let Some(mut rig) = AcceptanceRig::start("s3", &aimock.base_url, &llmr_module_serve).await
    else {
        return;
    };
    assert_pinned_runner_core_wire_contract(&rig).await;

    let parent = MANAGEMENT_ROUTE_SESSION;
    let launched = rig
        .head_work(
            parent,
            json!({
                "action":"run", "title":"S3 worker lifecycle", "iq":50, "eq":50,
                "prompt": "S3 initial: ask the parent before final completion.",
                "model": "mock/mock-model",
            }),
        )
        .await;
    let launch = common::head_runner::WorkLaunch::from_tool_reply(launched);
    let task_id = launch.task_id.as_str();
    let task = rig.launch_wait_running(task_id).await;
    assert_eq!(task["sessionId"], json!(task_id));
    assert_eq!(task["substrate"], json!("broca"));
    assert_eq!(task["ownerProviderId"], json!("substrate:broca"));
    assert_eq!(
        rig.host.lock().unwrap().create,
        0,
        "llm-runner launch must bind locally, not create an OpenCode host session"
    );
    wait_for_intent_status(&mut rig, &format!("initial-prompt-{task_id}"), "completed").await;

    // A mason's Broca session is bound to its own worktree, so the route that reads it
    // opens on that worktree, not on the parent project.
    let record = rig
        .op("manager.get_task", json!({ "backgroundTaskId": task_id }))
        .await;
    let worktree: Value = serde_json::from_str(
        record["worktreeJson"]
            .as_str()
            .unwrap_or_else(|| panic!("the mason has a worktree: {record}")),
    )
    .unwrap();
    let task_project_root = PathBuf::from(
        worktree["path"]
            .as_str()
            .unwrap_or_else(|| panic!("the worktree names its path: {worktree}")),
    );
    let llm_route = rig.open_llm_route(task_id, &task_project_root).await;
    let pending_ask = wait_for_pending_ask(&mut rig, parent, llm_route).await;
    let request_id = &pending_ask.request_id;
    assert_eq!(
        pending_ask.question,
        "Which acceptance route should the worker use?"
    );

    let store = AlfonsoCoreStore::open_read_only(&dev_descriptor(
        MODULE_ID,
        rig.store_path().to_string_lossy(),
    ))
    .unwrap();
    let ask = store
        .get(&request_id)
        .unwrap()
        .expect("worker produced a durable parked ask");
    assert_eq!(ask.recipient_kind, AskRecipientKind::ParentSession);
    assert_eq!(ask.task_id.as_deref(), Some(task_id));
    assert_eq!(ask.owner_instance_id.as_deref(), Some("substrate:broca"));
    assert!(ask.blocking);

    // The pending row is the parent's notification that it can answer. Broca
    // commits the tool result only after the held call returns, so waiting for
    // that result before answering deadlocks the parent against the worker.
    let first_read = rig.llm_read(llm_route).await;
    assert!(
        !json_contains(&first_read, "tool_result") && !json_contains(&first_read, "S3_COMPLETE"),
        "the worker must still be waiting for its parent: {first_read}"
    );

    let blocked = rig
        .op(
            "manager.gate_eval",
            json!({ "sessionId": task_id, "providerId": "substrate:broca" }),
        )
        .await;
    assert_eq!(
        blocked["completed"],
        json!(false),
        "active ask blocks gate: {blocked}"
    );

    // Core takes text sent to the question's id as the answer only once the head
    // has seen the question. Read the work item first, as the refusal tells a
    // head to.
    let work_item = launch
        .text
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .find(|word| word.starts_with("wi_"))
        .expect("the launch names its work item")
        .to_owned();
    let shown = rig
        .head_work(parent, json!({"action":"show", "id":work_item}))
        .await;
    common::head_runner::tool_text(&shown);
    let answered = rig
        .head_work(
            parent,
            json!({
                "action":"prompt", "id":request_id, "prompt":"Use the pinned route."
            }),
        )
        .await;
    let reply = common::head_runner::tool_text(&answered).to_owned();
    assert_eq!(
        store.get(&request_id).unwrap().unwrap().answer.as_deref(),
        Some("Use the pinned route."),
        "the head's prompt answers the parked ask; work replied: {reply}"
    );
    rig.sweep().await;

    let answer_read = wait_for_llm_read(
        &mut rig,
        llm_route,
        |read| json_contains(read, "tool_result") && json_contains(read, "Use the pinned route."),
        "parent answer tool_result",
    )
    .await;
    let parts: Vec<&Value> = answer_read["messages"]
        .as_array()
        .expect("durable messages")
        .iter()
        .flat_map(|message| message["message"]["content"].as_array().unwrap())
        .collect();
    let ask_calls: Vec<_> = parts
        .iter()
        .filter(|part| part["type"] == "tool_call" && part["tool_name"] == "ask")
        .collect();
    assert_eq!(ask_calls.len(), 1, "one real ask call: {answer_read}");
    assert_eq!(
        ask_calls[0]["input"]["question"], "Which acceptance route should the worker use?",
        "engine must record the question shown to the parent: {answer_read}"
    );
    let results: Vec<_> = parts
        .iter()
        .filter(|part| {
            part["type"] == "tool_result" && part["tool_call_id"] == ask_calls[0]["tool_call_id"]
        })
        .collect();
    assert_eq!(results.len(), 1, "one result for the ask: {answer_read}");
    assert_eq!(results[0]["is_error"], false, "{answer_read}");
    assert_eq!(
        results[0]["output"],
        json!({"kind": "text", "text": "Use the pinned route."}),
        "the parent answer must be the ask's tool result, not an injected message: {answer_read}"
    );
    let consumed = store.get(&request_id).unwrap().unwrap();
    assert!(
        consumed.consumed_at.is_some(),
        "ask row consumed after tool answer delivery: {consumed:?}"
    );
    let answer_effect = format!("ask-answer-{request_id}");
    let intent = rig
        .op("manager.get_intent", json!({ "effectId": answer_effect }))
        .await;
    assert!(
        intent["found"] == false,
        "a tool-delivered answer must not also arm a message: {intent}"
    );
    assert_eq!(
        count_string_values_containing(&answer_read, "Use the pinned route."),
        1,
        "answer should be delivered to the engine exactly once: {answer_read}"
    );
    rig.sweep().await;
    let after_second_sweep = rig.llm_read(llm_route).await;
    assert_eq!(
        count_string_values_containing(&after_second_sweep, "Use the pinned route."),
        1,
        "a consumed ask must not be delivered again: {after_second_sweep}"
    );

    let final_read = wait_for_llm_read(
        &mut rig,
        llm_route,
        |read| {
            json_contains(read, "S3_COMPLETE")
                && read["lineage_state"]["state"].as_str() == Some("completed")
        },
        "S3_COMPLETE completed lineage",
    )
    .await;
    assert!(
        json_contains(&final_read, "S3_COMPLETE"),
        "engine durable transcript should carry the final text: {final_read}"
    );

    let state = wait_for_task_state_quick(&mut rig, task_id, "completed").await;
    assert_eq!(state["taskState"], json!("completed"));
    let result = AlfonsoCoreStore::open_read_only(&dev_descriptor(
        MODULE_ID,
        rig.store_path().to_string_lossy(),
    ))
    .unwrap()
    .get_current_run_result(task_id)
    .unwrap()
    .expect("a completed worker has a result");
    let result_text = result.result_text.as_deref().unwrap_or_default();
    assert!(
        result_text.contains("S3_COMPLETE") && result_text.contains("<alfonso_background_result>"),
        "result snapshot should contain the final engine text and its declaration: {result:?}"
    );
    assert_eq!(
        rig.host.lock().unwrap().notify,
        0,
        "no legacy notify_parent effect ran"
    );
}

/// `git` isolated from the operator's global and system config (hooks,
/// signing, identity), for building a throwaway repository.
fn isolated_git(repo: &Path) -> StdCommand {
    let mut git = StdCommand::new("git");
    git.arg("-C")
        .arg(repo)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .args([
            "-c",
            "user.name=pin-fence",
            "-c",
            "user.email=pin-fence@test",
        ]);
    git
}

fn run_git(git: &mut StdCommand) -> String {
    let output = git.output().expect("spawn git");
    assert!(
        output.status.success(),
        "{git:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

/// The pinned-engine setup must leave the engine repository's worktree list
/// alone and unpack a plain tree (no `.git`) inside the allowed root. Runs the
/// real unpack against a throwaway repository in the test scratch root, then
/// registers a worktree the way the old harness did to show the fence reports
/// it.
#[test]
fn pinned_engine_unpack_registers_no_worktree_and_stays_in_scratch() {
    let scratch = unique_temp_dir("llmr-pin-fence");
    let repo = scratch.join("engine");
    std::fs::create_dir_all(&repo).unwrap();
    run_git(isolated_git(&repo).args(["init", "-q"]));
    std::fs::write(repo.join("Cargo.toml"), "[workspace]\n").unwrap();
    run_git(isolated_git(&repo).args(["add", "Cargo.toml"]));
    run_git(isolated_git(&repo).args(["commit", "-q", "-m", "pin"]));
    let sha = run_git(isolated_git(&repo).args(["rev-parse", "HEAD"]));
    let repo = repo.canonicalize().unwrap();
    std::fs::create_dir_all(scratch.join("pin")).unwrap();
    let pin_root = scratch.join("pin").canonicalize().unwrap();
    let checkout = pin_root.join("src").join(&sha[..12]);
    let target_dir = pin_root.join("target");

    let before = registered_worktrees(&repo).unwrap();
    materialize_pinned_tree(&repo, &sha, &checkout).unwrap();
    let after = registered_worktrees(&repo).unwrap();

    assert!(
        checkout.join("Cargo.toml").is_file(),
        "pinned tree not unpacked"
    );
    assert_eq!(
        before, after,
        "unpacking changed the engine's worktree list"
    );
    let fence = |after: &[RegisteredWorktree], checkout: &Path| {
        pin_fence_violations(&PinFence {
            repo: &repo,
            sha: &sha,
            worktrees_before: &before,
            worktrees_after: after,
            checkout,
            target_dir: &target_dir,
            allowed_roots: std::slice::from_ref(&pin_root),
        })
    };
    assert_eq!(fence(&after, &checkout), Vec::<String>::new());

    // Control: the old harness's `git worktree add` into the pin directory.
    // The fence must report both the registration and the `.git` it leaves.
    let old_style = pin_root.join("src").join("worktree-added");
    run_git(
        isolated_git(&repo)
            .args(["worktree", "add", "-q", "--detach"])
            .arg(prefrontal_process::git_path(&old_style).as_os_str())
            .arg(&sha),
    );
    let registered = registered_worktrees(&repo).unwrap();
    let violations = fence(&registered, &old_style);
    assert!(
        violations.iter().any(|v| v.contains("registered in")),
        "fence missed the registered worktree: {violations:?}"
    );
    assert!(
        violations
            .iter()
            .any(|v| v.contains("is a git worktree or clone")),
        "fence missed the worktree's .git: {violations:?}"
    );
    // Another agent's task worktree appearing meanwhile, on a branch at the
    // pinned commit, is not the harness's doing; a detached one at the pinned
    // commit outside the pin dirs (the old `~/.cache` layout) is.
    let with = |extra: RegisteredWorktree| {
        let mut list = after.clone();
        list.push(extra);
        fence(&list, &checkout)
    };
    let other_agent = RegisteredWorktree {
        path: scratch.join("other-agent-task"),
        head: sha.clone(),
        detached: false,
    };
    assert_eq!(with(other_agent), Vec::<String>::new());
    let detached_elsewhere = RegisteredWorktree {
        path: scratch.join("cache-llmr-pin"),
        head: sha.clone(),
        detached: true,
    };
    assert_eq!(with(detached_elsewhere).len(), 1);

    // Control: a checkout outside the allowed root (the old harness used the
    // operator's `~/.cache/alfonso/llmr-pin`) is reported too.
    let outside = scratch.join("elsewhere");
    assert!(fence(&after, &outside)
        .iter()
        .any(|v| v.contains("is outside")));

    let _ = std::fs::remove_dir_all(&scratch);
}

#[test]
fn pinned_dependencies_ignore_live_sibling_movement() {
    let scratch = unique_temp_dir("llmr-pinned-deps");
    let repo = scratch.join("broca");
    std::fs::create_dir_all(&repo).unwrap();
    let src = scratch.join("archived");
    let mut pins = Vec::new();
    for name in ["commons", "subconscious"] {
        let sibling = scratch.join(name);
        std::fs::create_dir_all(&sibling).unwrap();
        run_git(isolated_git(&sibling).args(["init", "-q"]));
        std::fs::write(sibling.join("Cargo.toml"), "[workspace]\n").unwrap();
        run_git(isolated_git(&sibling).args(["add", "."]));
        run_git(isolated_git(&sibling).args(["commit", "-q", "-m", "pin"]));
        let pin = run_git(isolated_git(&sibling).args(["rev-parse", "HEAD"]));
        std::fs::write(sibling.join("Cargo.toml"), "live changed\n").unwrap();
        run_git(isolated_git(&sibling).args(["add", "."]));
        run_git(isolated_git(&sibling).args(["commit", "-q", "-m", "advance"]));
        std::fs::write(sibling.join("Cargo.toml"), "dirty live changed\n").unwrap();
        pins.push((name, pin));
    }
    for (name, pin) in pins {
        ensure_pin_workspace_sibling(&repo, &src, name, &pin).unwrap();
        ensure_pin_workspace_sibling(&repo, &src, name, &pin).unwrap();
        assert!(!src.join(name).join(".git").exists());
        assert!(!src
            .join(name)
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink());
        assert_eq!(
            std::fs::read_to_string(src.join(name).join("Cargo.toml")).unwrap(),
            "[workspace]\n"
        );
    }
    std::fs::remove_dir_all(scratch).unwrap();
}
