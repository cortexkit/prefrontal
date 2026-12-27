//! Delivery facts cached by immutable commit identities, with bounded cold probes.
use std::{
    cell::Cell,
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use crate::worktree::{worktree_delivery_facts_at_tips, TaskWorktree, WorktreeDeliveryFacts};

thread_local! {
    static DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
    static TIMED_OUT: Cell<bool> = const { Cell::new(false) };
}

/// The scope is thread-local because list enrichment is synchronous on a blocking
/// worker. Other lifecycle Git operations keep their existing execution policy.
pub(crate) fn with_deadline<T>(deadline: Instant, probe: impl FnOnce() -> T) -> (T, bool) {
    struct Restore(Option<Instant>, bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            DEADLINE.set(self.0);
            TIMED_OUT.set(self.1);
        }
    }
    let _restore = Restore(DEADLINE.replace(Some(deadline)), TIMED_OUT.replace(false));
    let value = probe();
    (value, TIMED_OUT.get())
}

/// True while a delivery listing's Git budget applies on this thread.
pub fn in_delivery_scope() -> bool {
    DEADLINE.get().is_some()
}

/// Also fences the pathspec-aware history read in patch-equivalence checking,
/// whose non-UTF-8 arguments cannot pass through the string-only Git helper.
pub fn command_output(
    mut command: prefrontal_process::Command,
) -> Result<std::process::Output, String> {
    let Some(deadline) = DEADLINE.get() else {
        return command.output().map_err(|error| error.to_string());
    };
    crate::bounded_process::run_bounded_capture(command, deadline, 512 * 1024)
        .and_then(|output| {
            if output.timed_out {
                TIMED_OUT.set(true);
                return Err("delivery Git budget exhausted".into());
            }
            if output.truncated {
                TIMED_OUT.set(true);
                return Err("delivery Git output exceeded its budget".into());
            }
            if output.exit_code.is_none_or(|code| code > 1) {
                TIMED_OUT.set(true);
            }
            Ok(std::process::Output {
                status: exit_status(output.exit_code.unwrap_or(1)),
                stdout: output.output,
                stderr: Vec::new(),
            })
        })
        .map_err(|error| {
            TIMED_OUT.set(true);
            error
        })
}

/// Like [`command_output`], for a command that reads `input`. `answers` says which
/// exit codes are an answer; any other makes the listing's facts unknown.
pub(crate) fn output_with_input(
    command: prefrontal_process::Command,
    input: Option<&[u8]>,
    stdout_cap: usize,
    answers: impl Fn(i32) -> bool,
) -> Result<std::process::Output, String> {
    let deadline = DEADLINE.get().ok_or("no delivery Git budget")?;
    let output =
        crate::bounded_process::run_bounded_output(command, input, deadline, stdout_cap, 64 * 1024)
            .inspect_err(|_| TIMED_OUT.set(true))?;
    let code = output.status.and_then(|status| status.code());
    if !code.is_some_and(answers) {
        TIMED_OUT.set(true);
    }
    match output.status {
        Some(status) => Ok(std::process::Output {
            status,
            stdout: output.stdout,
            stderr: output.stderr,
        }),
        None if output.timed_out => Err("delivery Git budget exhausted".into()),
        None => Err("delivery Git output exceeded its budget".into()),
    }
}

fn exit_status(code: i32) -> std::process::ExitStatus {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        std::process::ExitStatus::from_raw(code << 8)
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::ExitStatusExt;
        std::process::ExitStatus::from_raw(code as u32)
    }
}

/// Resolve standard loose/packed refs without spawning Git. A fresh snapshot on
/// every call observes both branch moves and integration moves, not a TTL proxy.
/// Unsupported ref storage or missing refs is reported as unknown, never merged.
struct Refs {
    git_dir: PathBuf,
    common_dir: PathBuf,
    packed: HashMap<String, String>,
}

impl Refs {
    fn open(root: &Path) -> Option<Self> {
        if let Some(worker) = crate::git_policy::worker::lookup(root).ok()? {
            worker.validate().ok()?;
            return Some(Self::from_dirs(
                worker.admin().into(),
                worker.common().into(),
            ));
        }
        let dotgit = root.join(".git");
        let git_dir = if dotgit.is_dir() {
            dotgit
        } else {
            let file = std::fs::read_to_string(&dotgit).ok()?;
            root.join(file.trim().strip_prefix("gitdir: ")?)
        };
        let common_dir = std::fs::read_to_string(git_dir.join("commondir"))
            .map(|relative| git_dir.join(relative.trim()))
            .unwrap_or_else(|_| git_dir.clone());
        Some(Self::from_dirs(git_dir, common_dir))
    }

    fn from_dirs(git_dir: PathBuf, common_dir: PathBuf) -> Self {
        let packed = std::fs::read_to_string(common_dir.join("packed-refs"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| {
                let (sha, name) = line.split_once(' ')?;
                valid_sha(sha).then(|| (name.to_string(), sha.to_string()))
            })
            .collect();
        Self {
            git_dir,
            common_dir,
            packed,
        }
    }

    fn resolve(&self, name: &str, depth: u8) -> Option<String> {
        if depth > 8 || name.split('/').any(|part| part == "..") || Path::new(name).is_absolute() {
            return None;
        }
        let directory = if name == "HEAD" {
            &self.git_dir
        } else {
            &self.common_dir
        };
        let text = std::fs::read_to_string(directory.join(name))
            .ok()
            .or_else(|| self.packed.get(name).cloned())?;
        let text = text.trim();
        if let Some(reference) = text.strip_prefix("ref: ") {
            self.resolve(reference, depth + 1)
        } else {
            valid_sha(text).then(|| text.to_string())
        }
    }

    fn integration(&self) -> Option<(String, String)> {
        let text = std::fs::read_to_string(self.git_dir.join("HEAD")).ok()?;
        let name = text.trim().strip_prefix("ref: ")?.to_string();
        let sha = self.resolve(&name, 0)?;
        Some((name, sha))
    }
}

fn valid_sha(text: &str) -> bool {
    matches!(text.len(), 40 | 64) && text.bytes().all(|c| c.is_ascii_hexdigit())
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct Key {
    repo: String,
    branch: String,
    base: String,
    tip: String,
    integration_ref: String,
    integration_tip: String,
    /// Ref and tip of the launch's base branch when it is a local branch that still
    /// exists; both empty otherwise, so an absent or deleted base adds no probe.
    launch_base_ref: String,
    launch_base_tip: String,
}
prefrontal_core::held_bytes!(Key {
    repo,
    branch,
    base,
    tip,
    integration_ref,
    integration_tip,
    launch_base_ref,
    launch_base_tip
});

/// Delivery facts and which ref they were measured against, so callers can tell
/// a merge into the launch's base branch from a merge into the checked-out branch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProbedDeliveryFacts {
    pub facts: WorktreeDeliveryFacts,
    pub against_launch_base: bool,
}
prefrontal_core::held_bytes!(ProbedDeliveryFacts { facts });

/// Same branch-name rules as `git check-ref-format --branch`, checked without
/// spawning Git. Commit ids, tags, and remote-tracking refs are not branch names here.
fn valid_local_branch_name(short: &str) -> bool {
    !short.is_empty()
        && !valid_sha(short)
        && !short.starts_with('-')
        && !short.starts_with('/')
        && !short.ends_with(['/', '.'])
        && !short.contains("..")
        && !short.contains("//")
        && !short.contains("@{")
        && !short.contains('\\')
        && !short.chars().any(|c| c.is_control() || c.is_whitespace())
        && short
            .split('/')
            .all(|part| !part.starts_with('.') && !part.ends_with(".lock"))
}

/// Resolve the launch's base to a local branch ref and its tip by reading ref files
/// only. A commit id, tag, remote-tracking name, or deleted branch returns empty.
fn local_launch_branch(refs: &Refs, launch_base: Option<&str>) -> (String, String) {
    let empty = || (String::new(), String::new());
    let Some(name) = launch_base.map(str::trim).filter(|name| !name.is_empty()) else {
        return empty();
    };
    if name.starts_with("refs/") && !name.starts_with("refs/heads/") {
        return empty();
    }
    let short = name.strip_prefix("refs/heads/").unwrap_or(name);
    if !valid_local_branch_name(short) {
        return empty();
    }
    let full = format!("refs/heads/{short}");
    match refs.resolve(&full, 0) {
        Some(tip) => (full, tip),
        None => empty(),
    }
}

fn is_unmerged(facts: &WorktreeDeliveryFacts) -> bool {
    facts.has_task_commits && !facts.merged && facts.commits_ahead > 0
}

/// Compare with the checked-out branch first; only when that says unmerged, and the
/// launch named a local base branch other than the checked-out one, compare with
/// the base branch too. Both comparisons share the caller's delivery deadline.
fn probe_at_key(worktree: &TaskWorktree, key: &Key) -> Option<ProbedDeliveryFacts> {
    let first = worktree_delivery_facts_at_tips(
        worktree,
        &key.integration_ref,
        &key.tip,
        &key.integration_tip,
    )?;
    if !is_unmerged(&first)
        || key.launch_base_ref.is_empty()
        || key.launch_base_ref == key.integration_ref
    {
        return Some(ProbedDeliveryFacts {
            facts: first,
            against_launch_base: false,
        });
    }
    // The caller drops the answer if the time ran out in here. Any other failure leaves what
    // the first comparison said.
    let second = worktree_delivery_facts_at_tips(
        worktree,
        &key.launch_base_ref,
        &key.tip,
        &key.launch_base_tip,
    );
    let against_launch_base = second.is_some();
    Some(ProbedDeliveryFacts {
        facts: second.unwrap_or(first),
        against_launch_base,
    })
}

/// The facts of a branch hold for good once they are known, because the key names all
/// commits that they were worked out from.
static KNOWN: OnceLock<Mutex<HashMap<Key, ProbedDeliveryFacts>>> = OnceLock::new();

fn known() -> &'static Mutex<HashMap<Key, ProbedDeliveryFacts>> {
    prefrontal_core::held_memory::once("git.worktree_deliveries", &KNOWN)
}

fn keep(key: Key, facts: &ProbedDeliveryFacts) {
    let mut known = known().lock().unwrap();
    // Bound process-lifetime memory even when many projects move their tips.
    if known.len() >= 4096 {
        known.clear();
    }
    known.insert(key, facts.clone());
}

/// Branches whose facts didn't fit into a listing's budget, the one in work first.
static UNFINISHED: Mutex<VecDeque<(TaskWorktree, Key)>> = Mutex::new(VecDeque::new());

/// Work out the facts after the listing has answered, so that the next one has them. A
/// branch that is hundreds of commits away from the checked-out one takes Git some
/// seconds each time, so without this every listing would call it unknown. One branch at
/// a time: a page can bring a hundred of them.
fn finish_later(worktree: &TaskWorktree, key: Key) {
    const BUDGET: Duration = Duration::from_secs(60);
    const MOST: usize = 256;
    let mut unfinished = UNFINISHED.lock().unwrap();
    if unfinished.len() >= MOST || unfinished.iter().any(|(_, waiting)| *waiting == key) {
        return;
    }
    unfinished.push_back((worktree.clone(), key));
    if unfinished.len() > 1 {
        return;
    }
    let started = std::thread::Builder::new()
        .name("delivery-facts".into())
        .spawn(|| {
            let mut next = UNFINISHED.lock().unwrap().front().cloned();
            while let Some((worktree, key)) = next {
                let (facts, timed_out) =
                    with_deadline(Instant::now() + BUDGET, || probe_at_key(&worktree, &key));
                if let (Some(facts), false) = (facts, timed_out) {
                    keep(key, &facts);
                }
                let mut unfinished = UNFINISHED.lock().unwrap();
                unfinished.pop_front();
                next = unfinished.front().cloned();
            }
        });
    if started.is_err() {
        unfinished.clear();
    }
}

#[derive(Default)]
pub struct DeliveryProbe {
    refs: Mutex<HashMap<String, Arc<OnceLock<Option<Refs>>>>>,
}

impl DeliveryProbe {
    /// The branch's facts, `None` if it can't be read, or an error if the time ran out.
    /// In that case they are worked out afterwards, for the next listing.
    /// `launch_base` is the base name recorded in the item's run defaults.
    pub fn facts(
        &self,
        worktree: &TaskWorktree,
        task: &str,
        launch_base: Option<&str>,
        deadline: Instant,
    ) -> Result<Option<ProbedDeliveryFacts>, ()> {
        // Share the packed-ref snapshot within a page without holding a lock
        // across filesystem reads for probes of other repositories.
        let repo_refs = self
            .refs
            .lock()
            .unwrap()
            .entry(worktree.repo_root.clone())
            .or_default()
            .clone();
        let refs = repo_refs.get_or_init(|| Refs::open(Path::new(&worktree.repo_root)));
        let Some(refs) = refs else { return Ok(None) };
        let Some((integration_ref, integration_tip)) = refs.integration() else {
            return Ok(None);
        };
        let _git = if Path::new(&worktree.path).is_dir() {
            match crate::git_policy::worker::task_scope(worktree, task) {
                Ok(scope) => Some(scope),
                Err(_) => return Ok(None),
            }
        } else {
            None
        };
        let tip = if let Some(worker) =
            crate::git_policy::worker::current(Path::new(&worktree.path))
        {
            if worker.validate().is_err() {
                return Ok(None);
            }
            Refs::from_dirs(worker.admin().to_owned(), worker.common().to_owned())
                .resolve("HEAD", 0)
        } else if crate::test_mode::active() && Path::new(&worktree.path).join(".git").exists() {
            Refs::open(Path::new(&worktree.path)).and_then(|refs| refs.resolve("HEAD", 0))
        } else {
            let branch = if worktree.branch.starts_with("refs/") {
                worktree.branch.clone()
            } else {
                format!("refs/heads/{}", worktree.branch)
            };
            refs.resolve(&branch, 0)
        };
        let Some(tip) = tip else { return Ok(None) };
        let (launch_base_ref, launch_base_tip) = local_launch_branch(refs, launch_base);
        let key = Key {
            repo: worktree.repo_root.clone(),
            branch: worktree.branch.clone(),
            base: worktree.base_sha.clone(),
            tip,
            integration_ref,
            integration_tip,
            launch_base_ref,
            launch_base_tip,
        };
        if let Some(facts) = known().lock().unwrap().get(&key).cloned() {
            return Ok(Some(facts));
        }
        let (facts, timed_out) = with_deadline(deadline, || probe_at_key(worktree, &key));
        // Integration helpers traditionally return false on Git failure. A timed
        // out helper must not poison a stable-tip cache with an unmerged verdict.
        if timed_out {
            finish_later(worktree, key);
            return Err(());
        }
        if let Some(facts) = &facts {
            keep(key, facts);
        }
        Ok(facts)
    }
}
