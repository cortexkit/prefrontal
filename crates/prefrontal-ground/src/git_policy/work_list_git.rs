//! Delivery facts cached by immutable commit identities, with bounded cold probes.
use std::{
    cell::Cell,
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use crate::worktree::{
    delivery_paths_are_integrated, worktree_delivery_facts_at_tips, TaskWorktree,
    WorktreeDeliveryFacts,
};

thread_local! {
    static DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
    static FAILURE: Cell<Option<GitFailure>> = const { Cell::new(None) };
    /// On the thread that finishes comparisons after a listing has answered.
    static IN_BACKGROUND: Cell<bool> = const { Cell::new(false) };
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum GitFailure {
    Failed,
    TimedOut,
}

fn record_failure(failure: GitFailure) {
    if FAILURE.get() != Some(GitFailure::TimedOut) {
        FAILURE.set(Some(failure));
    }
}

/// The scope is thread-local because list enrichment is synchronous on a blocking
/// worker. Other lifecycle Git operations keep their existing execution policy.
pub(crate) fn with_deadline<T>(
    deadline: Instant,
    probe: impl FnOnce() -> T,
) -> (T, Option<GitFailure>) {
    struct Restore(Option<Instant>, Option<GitFailure>);
    impl Drop for Restore {
        fn drop(&mut self) {
            DEADLINE.set(self.0);
            FAILURE.set(self.1);
        }
    }
    let _restore = Restore(DEADLINE.replace(Some(deadline)), FAILURE.replace(None));
    let value = probe();
    (value, FAILURE.get())
}

/// True while a delivery listing's Git budget applies on this thread.
pub fn in_delivery_scope() -> bool {
    DEADLINE.get().is_some()
}

pub(crate) fn lock_probe(flight: &Mutex<()>) -> Option<std::sync::MutexGuard<'_, ()>> {
    // Nobody waits for the background thread, and its answer is kept. Giving up here would keep
    // "couldn't be read" for a branch that somebody else is reading in this moment.
    if !in_delivery_scope() || IN_BACKGROUND.get() {
        return Some(flight.lock().unwrap_or_else(|e| e.into_inner()));
    }
    match flight.try_lock() {
        Ok(guard) => Some(guard),
        Err(std::sync::TryLockError::Poisoned(error)) => Some(error.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => {
            // A reclaimer does not share the listing's deadline, so let the
            // listing retry later instead of waiting on the reclaim probe.
            record_failure(GitFailure::TimedOut);
            None
        }
    }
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
                record_failure(GitFailure::TimedOut);
                return Err("delivery Git budget exhausted".into());
            }
            if output.truncated {
                record_failure(GitFailure::Failed);
                return Err("delivery Git output exceeded its budget".into());
            }
            if output.exit_code.is_none_or(|code| code > 1) {
                record_failure(GitFailure::Failed);
            }
            Ok(std::process::Output {
                status: exit_status(output.exit_code.unwrap_or(1)),
                stdout: output.output,
                stderr: Vec::new(),
            })
        })
        .map_err(|error| {
            record_failure(GitFailure::Failed);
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
            .inspect_err(|_| record_failure(GitFailure::Failed))?;
    let code = output.status.and_then(|status| status.code());
    if !code.is_some_and(answers) {
        record_failure(if output.timed_out {
            GitFailure::TimedOut
        } else {
            GitFailure::Failed
        });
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
    pub ready_to_settle: bool,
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

fn compare(
    worktree: &TaskWorktree,
    key: &Key,
    against_launch_base: bool,
    deadline: Instant,
) -> Result<Option<ProbedDeliveryFacts>, GitFailure> {
    let (reference, tip) = if against_launch_base {
        (&key.launch_base_ref, &key.launch_base_tip)
    } else {
        (&key.integration_ref, &key.integration_tip)
    };
    let (facts, failure) = with_deadline(deadline, || {
        worktree_delivery_facts_at_tips(worktree, reference, &key.tip, tip).map(|facts| {
            let ready_to_settle = facts.merged
                && facts.has_task_commits
                && delivery_paths_are_integrated(worktree, &key.tip, tip);
            ProbedDeliveryFacts {
                facts,
                against_launch_base,
                ready_to_settle,
            }
        })
    });
    match failure {
        Some(failure) => Err(failure),
        None => Ok(facts),
    }
}

/// `first` is the answer for the checked-out branch, `None` if Git couldn't give one.
fn compare_launch_base(key: &Key, first: Option<&ProbedDeliveryFacts>) -> bool {
    first.is_none_or(|first| is_unmerged(&first.facts))
        && !key.launch_base_ref.is_empty()
        && key.launch_base_ref != key.integration_ref
}

/// The facts of a branch hold for good once they are known, because the key names all
/// commits that they were worked out from. `None` if Git gave no answer even with the time
/// of the background check, so that a listing doesn't promise one for the next time.
static KNOWN: OnceLock<Mutex<HashMap<Key, Option<ProbedDeliveryFacts>>>> = OnceLock::new();

fn known() -> &'static Mutex<HashMap<Key, Option<ProbedDeliveryFacts>>> {
    prefrontal_core::held_memory::once("git.worktree_deliveries", &KNOWN)
}

fn keep(key: Key, facts: Option<&ProbedDeliveryFacts>) {
    let mut known = known().lock().unwrap();
    // Bound process-lifetime memory even when many projects move their tips.
    if known.len() >= 4096 {
        known.clear();
    }
    known.insert(key, facts.cloned());
}

#[derive(Clone)]
struct PendingComparison {
    worktree: TaskWorktree,
    key: Key,
    first: Option<ProbedDeliveryFacts>,
}

/// Branches whose facts didn't fit into a listing's budget, the one in work first.
static UNFINISHED: Mutex<VecDeque<PendingComparison>> = Mutex::new(VecDeque::new());

/// Work out the facts after the listing has answered, so that the next one has them. A
/// branch that is hundreds of commits away from the checked-out one takes Git some
/// seconds each time, so without this every listing would call it unknown. One branch at
/// a time: a page can bring a hundred of them.
fn finish_later(worktree: &TaskWorktree, key: Key, first: Option<ProbedDeliveryFacts>) {
    const BUDGET: Duration = Duration::from_secs(60);
    const MOST: usize = 256;
    let mut unfinished = UNFINISHED.lock().unwrap();
    if unfinished.len() >= MOST || unfinished.iter().any(|waiting| waiting.key == key) {
        return;
    }
    unfinished.push_back(PendingComparison {
        worktree: worktree.clone(),
        key,
        first,
    });
    if unfinished.len() > 1 {
        return;
    }
    let started = std::thread::Builder::new()
        .name("delivery-facts".into())
        .spawn(|| {
            IN_BACKGROUND.set(true);
            let mut next = UNFINISHED.lock().unwrap().front().cloned();
            while let Some(PendingComparison {
                worktree,
                key,
                first,
            }) = next
            {
                // Each comparison has its own time: a checked-out branch that is far away
                // can use up all of it, and the launch branch is the nearer one.
                let first = first.or_else(|| {
                    compare(&worktree, &key, false, Instant::now() + BUDGET)
                        .ok()
                        .flatten()
                });
                let second = compare_launch_base(&key, first.as_ref())
                    .then(|| {
                        compare(&worktree, &key, true, Instant::now() + BUDGET)
                            .ok()
                            .flatten()
                    })
                    .flatten();
                keep(key, second.or(first).as_ref());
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
        if let Some(pending) = UNFINISHED
            .lock()
            .unwrap()
            .iter()
            .find(|pending| pending.key == key)
        {
            return pending.first.clone().map(Some).ok_or(());
        }
        if let Some(facts) = known().lock().unwrap().get(&key).cloned() {
            return Ok(facts);
        }
        let first = match compare(worktree, &key, false, deadline) {
            Ok(Some(first)) => first,
            Ok(None) => return Ok(None),
            Err(_) => {
                finish_later(worktree, key, None);
                return Err(());
            }
        };
        // Both comparisons spend the same deadline, but a failure in the optional
        // one must not erase the checked-out branch's answer.
        let facts = if compare_launch_base(&key, Some(&first)) {
            match compare(worktree, &key, true, deadline) {
                Ok(Some(second)) => second,
                Err(GitFailure::TimedOut) => {
                    finish_later(worktree, key, Some(first.clone()));
                    return Ok(Some(first));
                }
                _ => first,
            }
        } else {
            first
        };
        keep(key, Some(&facts));
        Ok(Some(facts))
    }
}

#[cfg(test)]
#[test]
fn only_a_listing_gives_up_on_a_branch_that_is_being_read() {
    let flight = Mutex::new(());
    let (held, is_held) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let _reading = flight.lock().unwrap();
            held.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(300));
        });
        is_held.recv().unwrap();
        let read = || {
            let deadline = Instant::now() + Duration::from_secs(60);
            let (lock, failure) = with_deadline(deadline, || lock_probe(&flight).is_some());
            lock && failure.is_none()
        };
        assert!(!read());
        IN_BACKGROUND.set(true);
        assert!(read());
        IN_BACKGROUND.set(false);
    });
}
