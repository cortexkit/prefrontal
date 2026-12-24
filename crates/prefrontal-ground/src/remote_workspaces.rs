//! Best-effort remote workspace warm-up and reclaim. Neither operation is on
//! the launch critical path; refusal leaves the caller free to execute locally.

use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::remote_exec_policy::RemoteExecPolicy;
use crate::worktree::TaskWorktree;

pub const CAPABILITY: &str = "exec-remote/v1";

pub fn config_key(root: &str) -> String {
    let root = settings_root(Path::new(root));
    let root = root.canonicalize().unwrap_or(root);
    format!("remote_exec:{}", root.display())
}

/// The folder whose settings apply to work in `root`. Linked worker checkouts
/// are temporary directories, so their settings come from the primary checkout
/// that owns the shared Git metadata; any other folder is its own settings root.
pub fn settings_root(root: &Path) -> PathBuf {
    let Ok(git_file) = std::fs::metadata(root.join(".git")) else {
        return root.to_path_buf();
    };
    if !git_file.is_file() {
        return root.to_path_buf();
    }
    linked_checkout_owner(root, GitFileStamp::of(&git_file))
}

/// When a linked checkout's `.git` file was last written, and its size and file
/// identity. Git writes that file when it adds a worktree and doesn't touch it
/// afterwards, so a different stamp means the checkout at this path was removed
/// and added again, possibly for another repository.
#[derive(Clone, Copy, PartialEq, Eq)]
struct GitFileStamp {
    modified: Option<std::time::SystemTime>,
    len: u64,
    #[cfg(unix)]
    inode: (u64, u64),
}

impl GitFileStamp {
    fn of(metadata: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Self {
            modified: metadata.modified().ok(),
            len: metadata.len(),
            #[cfg(unix)]
            inode: (metadata.dev(), metadata.ino()),
        }
    }
}

/// Most linked checkouts whose primary checkout is remembered; the map starts
/// over when it is full, which only costs the next lookups a fresh resolution.
const LINKED_OWNERS_LIMIT: usize = 512;

/// The primary checkout of the linked checkout at `root`. Asking Git takes two
/// `git` processes, and every routed tool call and opened session asks for the
/// caller's folder, so an answer is kept while the checkout's `.git` file keeps
/// the same stamp. An answer Git couldn't give (the fallback to the checkout
/// itself) is not kept, so a transient failure is retried on the next lookup.
fn linked_checkout_owner(root: &Path, stamp: GitFileStamp) -> PathBuf {
    type Owners = std::collections::HashMap<PathBuf, (GitFileStamp, PathBuf)>;
    static OWNERS: OnceLock<Mutex<Owners>> = OnceLock::new();
    let owners = OWNERS.get_or_init(Mutex::default);
    if let Some(owner) = owners
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(root)
        .filter(|(seen, _)| *seen == stamp)
    {
        return owner.1.clone();
    }
    let (checkout, primary) = workspace_repository(root);
    let Some(primary) = primary.map(PathBuf::from) else {
        return PathBuf::from(checkout);
    };
    let mut owners = owners
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if owners.len() >= LINKED_OWNERS_LIMIT && !owners.contains_key(root) {
        owners.clear();
    }
    owners.insert(root.to_path_buf(), (stamp, primary.clone()));
    primary
}

pub fn repository_for_workspace(cwd: &Path) -> String {
    if let Ok(git_file) = std::fs::metadata(cwd.join(".git")) {
        if git_file.is_file() {
            return linked_checkout_owner(cwd, GitFileStamp::of(&git_file))
                .to_string_lossy()
                .into_owned();
        }
    }
    let (checkout, primary) = workspace_repository(cwd);
    primary.unwrap_or(checkout)
}

pub fn repository_for_task(cwd: &Path, task: Option<&ManagerTaskRecord>) -> String {
    task.and_then(crate::worktree::task_checkout::parse_worktree)
        .filter(|worktree| !worktree.repo_root.is_empty())
        .map(|worktree| {
            prefrontal_core::stored_path::resolve_stored_path(&worktree.repo_root)
                .to_string_lossy()
                .into_owned()
        })
        .unwrap_or_else(|| repository_for_workspace(cwd))
}

/// The checkout root `cwd` belongs to (`cwd` itself when Git can't say), and the
/// primary checkout that owns its Git metadata when Git could name it.
fn workspace_repository(cwd: &Path) -> (String, Option<String>) {
    #[cfg(test)]
    WORKSPACE_RESOLUTIONS.with(|count| count.set(count.get() + 1));
    let root = crate::worktree::repository_root(&cwd.to_string_lossy())
        .unwrap_or_else(|_| cwd.to_string_lossy().into_owned());
    let primary = crate::worktree::discover_git_common_directory(Path::new(&root))
        .ok()
        .and_then(|common| {
            Path::new(&common)
                .parent()
                .map(|parent| parent.to_string_lossy().into_owned())
        });
    (root, primary)
}

#[cfg(test)]
thread_local! {
    /// Git resolutions of a workspace's repository made on this thread.
    static WORKSPACE_RESOLUTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn workspace_resolutions_on_this_thread() -> usize {
    WORKSPACE_RESOLUTIONS.with(std::cell::Cell::get)
}

pub fn worker_siblings(mut siblings: Vec<String>, allow_paths: &Value) -> Vec<String> {
    for (_, path) in crate::work_allow_paths::sibling_entries(allow_paths) {
        if !siblings.contains(&path) {
            siblings.push(path);
        }
    }
    siblings
}

pub fn worker_params(mut params: Value, policy: &RemoteExecPolicy, siblings: &[String]) -> Value {
    let mut remote_exec = json!({"enabled": policy.is_enabled()});
    if let Some(demand) = &policy.default_demand {
        remote_exec["default_demand"] = json!(demand);
    }
    params["remote_exec"] = remote_exec;
    worker_params_with_siblings(params, siblings)
}

pub fn worker_params_with_siblings(mut params: Value, siblings: &[String]) -> Value {
    params["siblings"] = json!(siblings);
    params
}

pub fn policy_for_repository(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    root: &str,
) -> Option<RemoteExecPolicy> {
    if let Some(settings) = crate::core_config::applied::installed_settings() {
        let user = settings.user_view()?;
        if !crate::core_config::review::user_remote_consent(&user) {
            return None;
        }
        let root = Path::new(root);
        let view = if settings.projects_enabled() {
            settings.project_view(&settings.project_id(root)?)?
        } else {
            user
        };
        if !crate::core_config::review::user_remote_consent(&view) {
            return None;
        }
        return serde_json::from_value(view.effective.get("remote_exec")?.clone()).ok();
    }
    static WARNED: OnceLock<Mutex<HashSet<(String, [u8; 32])>>> = OnceLock::new();
    policy_for_repository_with_log(store, root, WARNED.get_or_init(Mutex::default), &|line| {
        eprintln!("{line}")
    })
}

fn policy_for_repository_with_log(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    root: &str,
    warned: &Mutex<HashSet<(String, [u8; 32])>>,
    log: &dyn Fn(String),
) -> Option<RemoteExecPolicy> {
    let key = config_key(root);
    // Repeated lookups stay quiet, but an edited row or a different project
    // gets its own diagnostic, even when the resulting error text is identical.
    let warn = |content: &str, message: &str| {
        let first = warned
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert((key.clone(), *blake3::hash(content.as_bytes()).as_bytes()));
        if first {
            log(format!(
                "[{PREFRONTAL_MODULE_ID}] WARN: stored remote_exec for {root}: {message}"
            ));
        }
    };
    let raw = match store.load_module_config(&key) {
        Ok(Some(raw)) => raw,
        Ok(None) => return None,
        Err(error) => {
            let error = error.to_string();
            warn(
                &error,
                &format!("load failed: {error}; remote execution disabled"),
            );
            return None;
        }
    };
    let parsed = (|| -> Result<RemoteExecPolicy, String> {
        let policy: RemoteExecPolicy =
            serde_json::from_str(&raw).map_err(|error| error.to_string())?;
        policy.validate()?;
        Ok(policy)
    })();
    match parsed {
        Ok(policy) => Some(policy),
        Err(error) => {
            warn(
                &raw,
                &format!("invalid policy: {error}; remote execution disabled"),
            );
            None
        }
    }
}

#[async_trait::async_trait]
pub trait WorkspacePort: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Value, String>;
}

struct SubcWorkspacePort {
    connection_file: PathBuf,
    catalog_consumer: crate::catalog_follower::CatalogSlot,
}

#[async_trait::async_trait]
impl WorkspacePort for SubcWorkspacePort {
    async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        let modules = crate::catalog_follower::read_daemon_catalog_modules_for(
            &self.connection_file,
            &self.catalog_consumer,
            "",
            CAPABILITY,
        )
        .await
        .map_err(|error| error.message)?;
        let provider = modules
            .iter()
            .find(|module| {
                module["capabilities"]["provides"]
                    .as_array()
                    .is_some_and(|caps| caps.iter().any(|cap| cap == CAPABILITY))
            })
            .and_then(|module| module["module_id"].as_str())
            .ok_or_else(|| format!("missing provider for {CAPABILITY}"))?;
        let consumer = SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
            .await
            .map_err(|error| error.to_string())?;
        let bytes = crate::route_open::call(
            &consumer,
            RouteTarget::ManagementSurface {
                module_id: provider.to_string(),
            },
            BindIdentity::new(prefrontal_core::MODULE_ID, "remote-workspaces"),
            serde_json::to_vec(&json!({"method":method,"params":params}))
                .map_err(|error| error.to_string())?,
            CallOptions {
                timeout: Duration::from_secs(30),
                ..CallOptions::default()
            },
        )
        .await
        .map_err(|error| error.to_string())?;
        serde_json::from_slice(&bytes).map_err(|error| error.to_string())
    }
}

type PolicyLookup = dyn Fn(&str) -> Option<RemoteExecPolicy> + Send + Sync;
type Log = dyn Fn(String) + Send + Sync;

pub struct RemoteWorkspaces {
    handle: tokio::runtime::Handle,
    policy: Arc<PolicyLookup>,
    port: Arc<dyn WorkspacePort>,
    log: Arc<Log>,
}

static REMOTE: OnceLock<RemoteWorkspaces> = OnceLock::new();

pub fn install(
    connection_file: PathBuf,
    store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
    catalog_consumer: crate::catalog_follower::CatalogSlot,
) {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let _ = REMOTE.set(RemoteWorkspaces {
        handle,
        policy: Arc::new(move |root| policy_for_repository(&store, root)),
        port: Arc::new(SubcWorkspacePort {
            connection_file,
            catalog_consumer,
        }),
        log: Arc::new(|line| eprintln!("{line}")),
    });
}

pub fn installed() -> Option<&'static RemoteWorkspaces> {
    REMOTE.get()
}

impl RemoteWorkspaces {
    pub fn policy(&self, root: &str) -> Option<RemoteExecPolicy> {
        (self.policy)(root)
    }

    pub fn prepare(&self, worktree: &TaskWorktree) {
        self.spawn(
            "workspace.prepare",
            json!({
                "workspace_key": worktree.path,
                "repository_root": worktree.repo_root,
                "base_commit": worktree.base_sha,
                "siblings": crate::worktree::resolved_siblings(&worktree.repo_root),
            }),
        );
    }

    pub fn drop_workspace(&self, path: &str) {
        // Drop even if the current policy was disabled after launch: a remote
        // workspace created under the earlier policy still needs reclaiming.
        self.spawn("workspace.drop", json!({"workspace_key":path}));
    }

    fn spawn(&self, method: &'static str, params: Value) {
        let path = params["workspace_key"].as_str().unwrap_or("").to_string();
        let port = Arc::clone(&self.port);
        let log = Arc::clone(&self.log);
        self.handle.spawn(async move {
            let reason = match tokio::time::timeout(
                Duration::from_secs(35),
                port.call(method, params),
            )
            .await
            {
                Err(_) => Some("call timed out".to_string()),
                Ok(Err(reason)) => Some(reason),
                Ok(Ok(reply)) if reply["outcome"]["type"] == "refused_before_start" => {
                    let reason = reply["outcome"]["reason"]
                        .as_str()
                        .unwrap_or("unspecified refusal");
                    Some(match reply["refusal_detail"].as_str() {
                        Some(detail) => format!("{reason}; refusal_detail={detail}"),
                        None => reason.to_string(),
                    })
                }
                Ok(Ok(_)) => None,
            };
            if let Some(reason) = reason {
                log(format!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: {method} {path}: {reason}"
                ));
            }
        });
    }
}

pub fn drop_at_reclaim(root: &str, path: &str) {
    if let Some(remote) = installed().filter(|remote| remote.policy(root).is_some()) {
        remote.drop_workspace(path);
    }
}

/// A worker's tool-provider parameters for the checkout at `root`: its sibling checkouts, and
/// the remote execution policy of its repository when it has one.
pub fn worker_params_for_root(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    root: &str,
    params: Value,
    allow_paths: &Value,
) -> Value {
    let siblings = worker_siblings(crate::worktree::resolved_siblings(root), allow_paths);
    match policy_for_repository(store, root) {
        Some(policy) => worker_params(params, &policy, &siblings),
        None => worker_params_with_siblings(params, &siblings),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stopped_catalog_provider_is_not_picked_for_remote_workspaces() {
        let daemon = crate::catalog_follower::raw_probe_fixture::RawFallback::new().await;
        let port = SubcWorkspacePort {
            connection_file: daemon.path(),
            catalog_consumer: Default::default(),
        };
        let stopped = json!({
            "module_id": "workspace-provider",
            "state": "stopped",
            "ready": false,
            "capabilities": {"provides": [CAPABILITY]},
        });
        let (result, ()) = tokio::join!(
            port.call("workspace.prepare", json!({})),
            daemon.reply(vec![stopped]),
        );
        assert_eq!(
            result.unwrap_err(),
            format!("missing provider for {CAPABILITY}"),
        );
    }

    #[test]
    fn linked_worker_checkout_uses_its_primary_repository_config_key() {
        let scratch = prefrontal_test_support::ScratchDir::new("remote-config-worktree-key");
        let project = scratch.path().join("project");
        let worker = scratch.path().join("workers/task-1");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(worker.parent().unwrap()).unwrap();
        let git = |directory: &Path, args: &[&str]| {
            let output = std::process::Command::new("git")
                .arg("-C")
                .arg(directory)
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?} failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        git(&project, &["init", "-q"]);
        git(&project, &["config", "user.name", "Test"]);
        git(&project, &["config", "user.email", "test@example.invalid"]);
        std::fs::write(project.join("README.md"), "project\n").unwrap();
        git(&project, &["add", "README.md"]);
        git(&project, &["commit", "-q", "-m", "initial"]);
        git(
            &project,
            &[
                "worktree",
                "add",
                "--quiet",
                "--detach",
                worker.to_str().unwrap(),
                "HEAD",
            ],
        );

        assert!(worker.join(".git").is_file());
        assert_eq!(
            config_key(worker.to_str().unwrap()),
            config_key(project.to_str().unwrap())
        );
    }

    #[test]
    fn task_repository_uses_recorded_root_without_a_git_child() {
        use crate::worktree::take_work;

        let scratch = prefrontal_test_support::ScratchDir::new("recorded-task-repository");
        let worker = scratch.path().join("worker");
        std::fs::create_dir(&worker).unwrap();
        let mut task = ManagerTaskRecord::default();
        take_work("core_git_child");
        for repository in ["first", "second"] {
            let primary = scratch.path().join(repository);
            task.worktree_json = Some(
                json!({
                    "path": worker,
                    "branch": "worker-branch",
                    "baseSha": "base",
                    "repoRoot": primary,
                })
                .to_string(),
            );
            assert_eq!(
                repository_for_task(&worker, Some(&task)),
                primary.to_str().unwrap()
            );
        }
        assert_eq!(take_work("core_git_child"), 0);
    }

    #[test]
    fn a_linked_checkout_resolves_its_primary_once_until_it_is_added_again() {
        let scratch = prefrontal_test_support::ScratchDir::new("remote-linked-owner-cache");
        let first = scratch.path().join("first");
        let second = scratch.path().join("second");
        let worker = scratch.path().join("workers/task-1");
        std::fs::create_dir_all(worker.parent().unwrap()).unwrap();
        let git = |directory: &Path, args: &[&str]| {
            let output = std::process::Command::new("git")
                .arg("-C")
                .arg(directory)
                .args([
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?} failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        for project in [&first, &second] {
            std::fs::create_dir_all(project).unwrap();
            git(project, &["init", "-q"]);
            git(project, &["commit", "-q", "--allow-empty", "-m", "initial"]);
        }
        let add = |project: &Path| {
            git(
                project,
                &[
                    "worktree",
                    "add",
                    "--quiet",
                    "--detach",
                    worker.to_str().unwrap(),
                    "HEAD",
                ],
            )
        };
        let canonical = |path: &Path| path.canonicalize().unwrap();
        add(&first);
        let before = workspace_resolutions_on_this_thread();
        crate::worktree::take_work("core_git_child");
        for _ in 0..5 {
            assert_eq!(
                canonical(Path::new(&repository_for_workspace(&worker))),
                canonical(&first)
            );
            assert_eq!(canonical(&settings_root(&worker)), canonical(&first));
        }
        assert_eq!(crate::worktree::take_work("core_git_child"), 2);
        let settings = crate::core_config::applied::AppliedSettings::new();
        settings.bind_project(&worker, "project-first");
        assert_eq!(
            settings.project_id(&worker).as_deref(),
            Some("project-first")
        );
        assert_eq!(
            settings.project_id(&first).as_deref(),
            Some("project-first")
        );
        assert_eq!(
            workspace_resolutions_on_this_thread() - before,
            1,
            "repeated lookups of one linked checkout ask Git once"
        );
        git(
            &first,
            &["worktree", "remove", "--force", worker.to_str().unwrap()],
        );
        assert_eq!(
            settings_root(&worker),
            worker,
            "a removed checkout is its own folder"
        );
        add(&second);
        assert_eq!(
            canonical(Path::new(&repository_for_workspace(&worker))),
            canonical(&second)
        );
        assert_eq!(canonical(&settings_root(&worker)), canonical(&second));
        assert_eq!(
            workspace_resolutions_on_this_thread() - before,
            2,
            "a checkout added again at the same path is resolved again"
        );
    }

    #[test]
    fn stored_policy_ignores_retired_commands_and_preserves_enabled_without_warnings() {
        let scratch = prefrontal_test_support::ScratchDir::new("stored-legacy-remote-policy");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "stored-legacy-remote-policy",
                scratch.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
        let root = scratch.path().to_string_lossy().into_owned();
        let warned = Mutex::default();
        let lines = Mutex::new(Vec::new());
        let log = |line| lines.lock().unwrap().push(line);
        for enabled in [true, false] {
            let raw = json!({"enabled":enabled,"commands":["cargo test"]}).to_string();
            store
                .save_module_config(&config_key(&root), &raw, 1)
                .unwrap();
            for _ in 0..2 {
                let policy = policy_for_repository_with_log(&store, &root, &warned, &log).unwrap();
                assert_eq!(policy.enabled, Some(enabled));
                assert_eq!(policy.is_enabled(), enabled);
                assert_eq!(policy.default_demand, None);
                assert_eq!(
                    serde_json::to_value(&policy).unwrap(),
                    json!({"enabled":enabled})
                );
            }
            assert_eq!(
                policy_for_repository(&store, &root).unwrap().is_enabled(),
                enabled
            );
            let logs = lines.lock().unwrap();
            assert!(logs.is_empty());
        }
    }

    #[test]
    fn malformed_stored_policy_disables_and_logs_once_per_root_and_content_hash() {
        let scratch = prefrontal_test_support::ScratchDir::new("malformed-stored-remote-policy");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "malformed-stored-remote-policy",
                scratch.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
        let root = scratch.path().to_string_lossy().into_owned();
        let warned = Mutex::default();
        let lines = Mutex::new(Vec::new());
        let log = |line| lines.lock().unwrap().push(line);
        assert!(policy_for_repository_with_log(&store, &root, &warned, &log).is_none());
        assert!(lines.lock().unwrap().is_empty());
        let cases = [
            ("{", "EOF"),
            (
                r#"{"enabled":true,"commands":[],"future":true}"#,
                "unknown field `future`",
            ),
            (
                r#"{"enabled":true,"commands":[],"future":false}"#,
                "unknown field `future`",
            ),
            (r#"{"enabled":"true"}"#, "expected a boolean"),
            (
                r#"{"enabled":true,"default_demand":""}"#,
                "remote_exec.default_demand must not be empty",
            ),
        ];
        for (index, (raw, error)) in cases.into_iter().enumerate() {
            store
                .save_module_config(&config_key(&root), raw, 1)
                .unwrap();
            for _ in 0..2 {
                assert!(policy_for_repository_with_log(&store, &root, &warned, &log).is_none());
            }
            assert!(policy_for_repository(&store, &root).is_none());
            let logs = lines.lock().unwrap();
            assert_eq!(logs.len(), index + 1);
            assert!(logs[index].contains(&root));
            assert!(logs[index].contains(error), "{}", logs[index]);
            assert!(logs[index].contains("remote execution disabled"));
        }
        let other_root = scratch
            .path()
            .join("another-project")
            .to_string_lossy()
            .into_owned();
        store
            .save_module_config(&config_key(&other_root), cases[0].0, 1)
            .unwrap();
        assert!(policy_for_repository_with_log(&store, &other_root, &warned, &log).is_none());
        assert_eq!(lines.lock().unwrap().len(), cases.len() + 1);
        assert!(lines.lock().unwrap().last().unwrap().contains(&other_root));
        store
            .save_module_config(&config_key(&root), r#"{"enabled":true}"#, 1)
            .unwrap();
        assert!(policy_for_repository_with_log(&store, &root, &warned, &log)
            .unwrap()
            .is_enabled());
        store
            .save_module_config(&config_key(&root), cases[0].0, 1)
            .unwrap();
        assert!(policy_for_repository_with_log(&store, &root, &warned, &log).is_none());
        assert_eq!(lines.lock().unwrap().len(), cases.len() + 1);
    }

    #[test]
    fn worker_plan_remote_exec_has_only_enabled_and_demand_when_configured() {
        for (policy, expected) in [
            (RemoteExecPolicy::default(), json!({"enabled":false})),
            (
                RemoteExecPolicy {
                    enabled: Some(true),
                    default_demand: None,
                },
                json!({"enabled":true}),
            ),
            (
                RemoteExecPolicy {
                    enabled: Some(true),
                    default_demand: Some("linux".into()),
                },
                json!({"enabled":true,"default_demand":"linux"}),
            ),
        ] {
            let params = worker_params(json!({"host":"broca"}), &policy, &[]);
            assert_eq!(params["remote_exec"], expected);
            assert_eq!(params["host"], "broca");
            assert_eq!(params["siblings"], json!([]));
        }
    }

    #[test]
    fn allow_path_siblings_are_added_once_to_read_only_worker_params() {
        let allow_paths = json!([
            {"path":"/declared/sibling", "mode":"write", "sibling":true},
            {"path":"/manifest/sibling", "mode":"read"},
            {"path":"/declared/sibling", "mode":"read", "sibling":true}
        ]);
        let siblings = worker_siblings(vec!["/manifest/sibling".into()], &allow_paths);
        assert_eq!(siblings, vec!["/manifest/sibling", "/declared/sibling"]);
        let params = worker_params(
            json!({}),
            &RemoteExecPolicy {
                enabled: Some(true),
                default_demand: None,
            },
            &siblings,
        );
        assert_eq!(
            params["siblings"],
            json!(["/manifest/sibling", "/declared/sibling"])
        );
        assert!(params["siblings"][0].is_string());
        assert!(params["siblings"][1].is_string());

        let without_remote_policy =
            worker_params_with_siblings(json!({"host":"broca"}), &["/declared/sibling".into()]);
        assert_eq!(
            without_remote_policy["siblings"],
            json!(["/declared/sibling"])
        );
        assert!(without_remote_policy.get("remote_exec").is_none());
    }

    struct Port {
        result: Result<Value, String>,
        calls: Mutex<Vec<(String, Value)>>,
        barrier: Option<Arc<tokio::sync::Notify>>,
    }
    #[async_trait::async_trait]
    impl WorkspacePort for Port {
        async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
            self.calls
                .lock()
                .unwrap()
                .push((method.to_string(), params));
            if let Some(barrier) = &self.barrier {
                barrier.notified().await;
            }
            self.result.clone()
        }
    }

    #[tokio::test]
    async fn hydration_skips_target_does_not_await_prepare_and_warns_once_per_failure() {
        for (result, expected) in [
            (
                Ok(
                    json!({"outcome":{"type":"refused_before_start","reason":"request_rejected"},"refusal_detail":"prepare_unsupported"}),
                ),
                "request_rejected; refusal_detail=prepare_unsupported",
            ),
            (
                Ok(json!({"outcome":{"type":"refused_before_start","reason":"unreachable"}})),
                "unreachable",
            ),
            (
                Err("missing provider for exec-remote/v1".to_string()),
                "missing provider for exec-remote/v1",
            ),
        ] {
            let scratch = prefrontal_test_support::ScratchDir::new("remote-hydration");
            let repo = scratch.path().join("repo");
            let path = scratch.path().join("worker");
            std::fs::create_dir_all(repo.join("target")).unwrap();
            std::fs::write(repo.join("target/seed"), "must stay local").unwrap();
            std::fs::create_dir_all(&path).unwrap();
            let mut worktree: TaskWorktree = serde_json::from_value(json!({
                "repoRoot":repo.to_string_lossy(), "path":path.to_string_lossy(), "branch":"worker", "baseSha":"a".repeat(40), "createdAtMs":0,
            })).unwrap();
            let barrier = Arc::new(tokio::sync::Notify::new());
            let port = Arc::new(Port {
                result,
                calls: Mutex::new(vec![]),
                barrier: Some(Arc::clone(&barrier)),
            });
            let warnings = Arc::new(Mutex::new(vec![]));
            let logs = Arc::clone(&warnings);
            let remote = RemoteWorkspaces {
                handle: tokio::runtime::Handle::current(),
                policy: Arc::new(|_| {
                    Some(RemoteExecPolicy {
                        enabled: Some(true),
                        default_demand: Some("linux".into()),
                    })
                }),
                port: port.clone(),
                log: Arc::new(move |line| logs.lock().unwrap().push(line)),
            };
            crate::worktree::hydrate_task_worktree_with_remote(
                &mut worktree,
                &crate::worktree::WorktreesConfig::default(),
                Some(&remote),
                None,
                crate::worktree::ExistingDependencies::MayReplace,
            );
            assert!(!path.join("target/seed").exists());
            assert!(!worktree.hydration_pending);
            tokio::task::yield_now().await;
            assert_eq!(port.calls.lock().unwrap()[0].0, "workspace.prepare");
            assert_eq!(
                port.calls.lock().unwrap()[0].1["base_commit"],
                "a".repeat(40)
            );
            assert!(
                warnings.lock().unwrap().is_empty(),
                "prepare is still waiting; hydration already returned"
            );
            barrier.notify_one();
            tokio::task::yield_now().await;
            let logs = warnings.lock().unwrap();
            assert_eq!(logs.len(), 1);
            assert!(logs[0].ends_with(expected), "{}", logs[0]);
        }
    }

    #[tokio::test]
    async fn prepare_and_plan_reuse_cargo_listings_and_find_new_dirty_crates() {
        use crate::worktree::take_cargo_scan_counts;

        let scratch = prefrontal_test_support::ScratchDir::new("remote-sibling-listings");
        let root = scratch.path();
        let repo = root.join("repo");
        let write = |path: PathBuf, content: &str| {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        };
        let dependency = |name| format!("[dependencies]\n{name} = {{ path = '../{name}' }}\n");
        write(repo.join("Cargo.toml"), &dependency("first"));
        for sibling in ["first", "second", "third", "fourth"] {
            write(root.join(sibling).join("Cargo.toml"), "[package]\n");
        }
        for index in 0..24 {
            let package = repo.join(format!("crates/crate-{index}"));
            write(package.join("Cargo.toml"), "[package]\n");
            write(package.join("src/lib.rs"), "");
            for entry in 0..8 {
                write(package.join(format!("file-{entry}")), "");
            }
        }
        for index in 0..32 {
            for output in ["target", "node_modules"] {
                let package = repo.join(format!("{output}/pkg-{index}"));
                for entry in 0..8 {
                    write(package.join(format!("file-{entry}")), "");
                }
                write(package.join("src/lib.rs"), "");
            }
        }
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .arg("-C")
                .arg(&repo)
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "git {args:?}: {output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_owned()
        };
        git(&["init", "-q"]);
        let commit = || {
            git(&["add", "Cargo.toml"]);
            git(&[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "-qm",
                "fixture manifest",
            ]);
            git(&["rev-parse", "HEAD"])
        };
        let base = commit();
        let path = root.join("worker");
        let mut worktree: TaskWorktree = serde_json::from_value(json!({
            "repoRoot":repo, "path":path, "branch":"worker", "baseSha":base, "createdAtMs":0,
        }))
        .unwrap();
        let port = Arc::new(Port {
            result: Ok(json!({})),
            calls: Mutex::default(),
            barrier: None,
        });
        let remote = RemoteWorkspaces {
            handle: tokio::runtime::Handle::current(),
            policy: Arc::new(|_| None),
            port: port.clone(),
            log: Arc::new(|_| panic!("unexpected warning")),
        };
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "remote-sibling-listings",
                root.join("store.db").to_string_lossy(),
            ))
            .unwrap();
        let plan =
            || worker_params_for_root(&store, &repo.to_string_lossy(), json!({}), &json!([]));

        take_cargo_scan_counts();
        remote.prepare(&worktree);
        let cold = take_cargo_scan_counts();
        remote.prepare(&worktree);
        let warm = take_cargo_scan_counts();
        let first = root.join("first").canonicalize().unwrap();
        let params = plan();
        let plan_work = take_cargo_scan_counts();
        eprintln!("Cargo shallow scan (stats, read_dir): cold prepare {cold:?}, warm prepare {warm:?}, plan compose {plan_work:?}");
        assert!(cold.1 > 0);
        assert_eq!(warm.1, 0, "second prepare must not enumerate directories");
        assert_eq!(plan_work, warm, "plan composition reuses the same cache");
        assert!(
            warm.0 < 60,
            "only the source directory witnesses are statted"
        );
        assert_eq!(params["siblings"], json!([first]));

        write(
            repo.join("crates/crate-0/src/Cargo.toml"),
            "[dependencies]\nsecond = { path = '../../../../second' }\n",
        );
        remote.prepare(&worktree);
        assert!(
            take_cargo_scan_counts().1 > 0,
            "a new crate invalidates the listing"
        );
        write(root.join("first/Cargo.toml"), &dependency("third"));
        remote.prepare(&worktree);
        assert!(
            take_cargo_scan_counts().1 <= 1,
            "only the newly reached sibling is listed"
        );
        write(
            repo.join("Cargo.toml"),
            &format!("{}fourth = {{ path = '../fourth' }}\n", dependency("first")),
        );
        worktree.base_sha = commit();
        assert_ne!(worktree.base_sha, base);
        remote.prepare(&worktree);

        tokio::task::yield_now().await;
        let calls = port.calls.lock().unwrap();
        let second = root.join("second").canonicalize().unwrap();
        let third = root.join("third").canonicalize().unwrap();
        let fourth = root.join("fourth").canonicalize().unwrap();
        assert_eq!(calls.len(), 5);
        assert_eq!(calls[0].1["siblings"], json!([first]));
        assert_eq!(calls[1].1["siblings"], json!([first]));
        assert_eq!(calls[2].1["siblings"], json!([first, second]));
        assert_eq!(calls[3].1["siblings"], json!([first, second, third]));
        assert_eq!(calls[4].1["base_commit"], worktree.base_sha);
        assert_eq!(
            calls[4].1["siblings"],
            json!([first, fourth, second, third])
        );
    }

    #[tokio::test]
    async fn reclaim_calls_workspace_drop_with_workspace_key() {
        let port = Arc::new(Port {
            result: Ok(json!({"dropped":true,"cancelled_jobs":[]})),
            calls: Mutex::new(vec![]),
            barrier: None,
        });
        let remote = RemoteWorkspaces {
            handle: tokio::runtime::Handle::current(),
            policy: Arc::new(|_| None),
            port: port.clone(),
            log: Arc::new(|_| panic!("unexpected warning")),
        };
        remote.drop_workspace("/worker");
        tokio::task::yield_now().await;
        assert_eq!(
            *port.calls.lock().unwrap(),
            vec![("workspace.drop".into(), json!({"workspace_key":"/worker"}))]
        );
    }
}
