//! Facts that one worker launch would otherwise recompute several times.
//!
//! A launch creates the checkout, hydrates it and runs its prepare commands on
//! blocking threads. Several steps along the way repeat the same read-only
//! check: whether a dependency directory is tracked in the Git index, whether
//! push protection is installed, which sibling links the container needs, and
//! which store entries the lockfile requires. A [`LaunchMemo`] lets the later
//! repeats reuse the first answer.
//!
//! Every entry is keyed on a filesystem stamp of the input it depends on
//! (device, inode, size, modification and change times), so a change between
//! two calls in the same launch makes the next call do the full work again.
//! The memo lives only as long as the launch that created it; a thread that has
//! not entered a launch scope remembers nothing and always does the full work.
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Shared by every blocking step of one launch. Clone it into each
/// `spawn_blocking` closure and call [`LaunchMemo::enter`] there.
#[derive(Clone, Default)]
pub struct LaunchMemo(Arc<Mutex<State>>);

/// Keeps a [`LaunchMemo`] active on the current thread until it is dropped.
/// Not `Send`: the scope is thread-local and must not span an await.
pub struct LaunchScope {
    previous: Option<Arc<Mutex<State>>>,
    _not_send: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl LaunchMemo {
    pub fn new() -> Self {
        Self::default()
    }

    /// Make this memo the current thread's launch memo until the scope drops.
    pub fn enter(&self) -> LaunchScope {
        let previous = ACTIVE.with(|active| active.borrow_mut().replace(self.0.clone()));
        LaunchScope {
            previous,
            _not_send: std::marker::PhantomData,
        }
    }
}

impl Drop for LaunchScope {
    fn drop(&mut self) {
        let previous = self.previous.take();
        ACTIVE.with(|active| *active.borrow_mut() = previous);
    }
}

thread_local! {
    static ACTIVE: RefCell<Option<Arc<Mutex<State>>>> = const { RefCell::new(None) };
}

#[derive(Default)]
struct State {
    /// (checkout root, relative path) -> (index stamp, whether the index tracks files there).
    tracked: HashMap<(PathBuf, PathBuf), (Stamp, bool)>,
    /// (repository root, worktree path) -> stamps of every file the installed
    /// push protection depends on, taken right after it was installed.
    push_protection: HashMap<(String, String), Vec<(PathBuf, Option<Stamp>)>>,
    hydration_excludes: HashMap<String, HydrationExcludesWitness>,
    /// (repository root, resolved container) -> stamp of the source checkout's parent directory.
    sibling_links: HashMap<(String, PathBuf), Stamp>,
    /// Lockfile path -> (its stamp, the store entries it requires on this platform).
    lockfile_entries: HashMap<PathBuf, (Stamp, Arc<BTreeSet<String>>)>,
}

/// Identity and change witness of one filesystem entry. Git and package
/// managers replace these files by renaming a new file into place, which gives
/// a new inode; an in-place edit changes the size or the nanosecond times.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Stamp {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    size: u64,
    #[cfg(unix)]
    mtime: (i64, i64),
    #[cfg(unix)]
    ctime: (i64, i64),
    #[cfg(windows)]
    native: crate::worktree::platform::WindowsFileStamp,
}
prefrontal_core::held_bytes!(none: Stamp);

/// Follows symlinks: a configuration file linked from elsewhere changes when
/// its target does.
pub(super) fn stamp(path: &Path) -> Option<Stamp> {
    #[cfg(unix)]
    {
        let metadata = std::fs::metadata(path).ok()?;
        Some(Stamp {
            dev: metadata.dev(),
            ino: metadata.ino(),
            size: metadata.size(),
            mtime: (metadata.mtime(), metadata.mtime_nsec()),
            ctime: (metadata.ctime(), metadata.ctime_nsec()),
        })
    }
    #[cfg(windows)]
    {
        let (native, metadata) = crate::worktree::platform::windows_file_stamp(path).ok()?;
        Some(Stamp {
            size: metadata.len(),
            native,
        })
    }
}

fn active() -> bool {
    ACTIVE.with(|active| active.borrow().is_some())
}

fn with_state<R>(f: impl FnOnce(&mut State) -> R) -> Option<R> {
    let state = ACTIVE.with(|active| active.borrow().clone())?;
    let mut state = state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    Some(f(&mut state))
}

#[derive(PartialEq, Eq)]
pub(super) struct HydrationExcludesWitness {
    manifest: Option<Stamp>,
    installed: [Stamp; 3],
}

/// A pass can reuse the previous pass's final publication only while its
/// manifest, config files and installed pattern file are unchanged.
pub(super) fn hydration_excludes_witness(
    manifest: &Path,
    [common, config, exclude]: [&Path; 3],
) -> Option<HydrationExcludesWitness> {
    if !active() {
        return None;
    }
    let seen = stamp(manifest);
    if seen.is_none() && !matches!(manifest.try_exists(), Ok(false)) {
        return None;
    }
    Some(HydrationExcludesWitness {
        manifest: seen,
        installed: [stamp(common)?, stamp(config)?, stamp(exclude)?],
    })
}

pub(super) fn take_hydration_excludes(worktree: &str) -> Option<HydrationExcludesWitness> {
    with_state(|state| state.hydration_excludes.remove(worktree)).flatten()
}

pub(super) fn record_hydration_excludes(worktree: &str, witness: HydrationExcludesWitness) {
    with_state(|state| {
        state
            .hydration_excludes
            .insert(worktree.to_owned(), witness)
    });
}

/// The index file Git reads for `root`, found without running Git. `None`
/// when `root` is not the top of a checkout or the environment redirects Git,
/// in which case callers must not memoize.
fn index_path(root: &Path) -> Option<PathBuf> {
    if [
        "GIT_DIR",
        "GIT_INDEX_FILE",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
    ]
    .iter()
    .any(|key| std::env::var_os(key).is_some())
    {
        return None;
    }
    let root = prefrontal_core::stored_path::resolve_stored_path(root);
    let dot_git = root.join(".git");
    let metadata = std::fs::symlink_metadata(&dot_git).ok()?;
    if metadata.is_dir() {
        return Some(dot_git.join("index"));
    }
    if !metadata.is_file() || metadata.len() > 4096 {
        return None;
    }
    // A linked worktree's `.git` file names its own admin directory, which
    // holds that worktree's index.
    let text = std::fs::read_to_string(&dot_git).ok()?;
    let admin = text.strip_prefix("gitdir:")?.trim();
    Some(root.join(admin).join("index"))
}

/// Whether the Git index tracks anything under `relative` in `root`. `query`
/// asks Git; within a launch its answer is reused until the index changes.
/// Errors are never remembered.
pub(super) fn tracked_directory(
    root: &Path,
    relative: &Path,
    query: impl FnOnce() -> Result<bool, String>,
) -> Result<bool, String> {
    let key = (root.to_path_buf(), relative.to_path_buf());
    let index = active()
        .then(|| index_path(root).and_then(|path| stamp(&path)))
        .flatten();
    if let Some(index) = &index {
        let known = with_state(|state| {
            state
                .tracked
                .get(&key)
                .filter(|(seen, _)| seen == index)
                .map(|(_, tracked)| *tracked)
        })
        .flatten();
        if let Some(tracked) = known {
            return Ok(tracked);
        }
    }
    let tracked = query()?;
    if let Some(index) = index {
        with_state(|state| state.tracked.insert(key, (index, tracked)));
    }
    Ok(tracked)
}

/// True when push protection for this worktree was installed earlier in this
/// launch and none of the files it depends on changed since.
pub(super) fn push_protection_current(repo: &str, worktree: &str) -> bool {
    with_state(|state| {
        state
            .push_protection
            .get(&(repo.to_owned(), worktree.to_owned()))
            .is_some_and(|witness| {
                witness
                    .iter()
                    .all(|(path, seen)| stamp(path).as_ref() == seen.as_ref())
            })
    })
    .unwrap_or(false)
}

/// Remember the files a fresh push-protection install depends on.
pub(super) fn record_push_protection(repo: &str, worktree: &str, paths: Vec<PathBuf>) {
    with_state(|state| {
        let witness = paths
            .into_iter()
            .map(|path| {
                let seen = stamp(&path);
                (path, seen)
            })
            .collect();
        state
            .push_protection
            .insert((repo.to_owned(), worktree.to_owned()), witness);
    });
}

/// The stamp of the source checkout's parent directory, taken only inside a
/// launch. Adding or removing a sibling repository changes that directory.
pub(super) fn sibling_parent_stamp(source_parent: &Path) -> Option<Stamp> {
    active().then(|| stamp(source_parent)).flatten()
}

fn sibling_link_key(repo: &str, container: &Path) -> (String, PathBuf) {
    let container = super::task_checkout::resolve_checkout_path(container);
    #[cfg(windows)]
    return (
        prefrontal_core::directory_key(repo),
        PathBuf::from(prefrontal_core::directory_key(&container.to_string_lossy())),
    );
    #[cfg(not(windows))]
    (repo.to_owned(), container)
}

/// True when the sibling links in `container` were ensured earlier in this
/// launch while the source checkout's parent directory had this same stamp.
pub(super) fn sibling_links_current(repo: &str, container: &Path, parent: &Stamp) -> bool {
    with_state(|state| state.sibling_links.get(&sibling_link_key(repo, container)) == Some(parent))
        .unwrap_or(false)
}

/// Remember that the sibling links in `container` are in place. `parent` is the
/// source parent's stamp from before `ensure_sibling_links` read that
/// directory, so a sibling added while it was reading still changes the stamp
/// and makes the next call read it again.
pub(super) fn record_sibling_links(repo: &str, container: &Path, parent: Stamp) {
    with_state(|state| {
        state
            .sibling_links
            .insert(sibling_link_key(repo, container), parent)
    });
}

/// The store entries `lockfile` requires, parsed by `parse` at most once per
/// launch while the file is unchanged. Parse failures are never remembered.
pub(super) fn lockfile_entries(
    lockfile: &Path,
    parse: impl FnOnce() -> Result<BTreeSet<String>, String>,
) -> Result<Arc<BTreeSet<String>>, String> {
    let seen = active().then(|| stamp(lockfile)).flatten();
    if let Some(seen) = &seen {
        let known = with_state(|state| {
            state
                .lockfile_entries
                .get(lockfile)
                .filter(|(stamp, _)| stamp == seen)
                .map(|(_, entries)| entries.clone())
        })
        .flatten();
        if let Some(entries) = known {
            return Ok(entries);
        }
    }
    let entries = Arc::new(parse()?);
    if let Some(seen) = seen {
        with_state(|state| {
            state
                .lockfile_entries
                .insert(lockfile.to_path_buf(), (seen, entries.clone()))
        });
    }
    Ok(entries)
}

#[cfg(test)]
thread_local! {
    static WORK: RefCell<std::collections::BTreeMap<&'static str, usize>> =
        const { RefCell::new(std::collections::BTreeMap::new()) };
}

/// Count one run of an expensive step this module can memoize, so tests can
/// show how often a launch actually does the work.
pub(super) fn note_work(_kind: &'static str) {
    #[cfg(test)]
    WORK.with(|work| *work.borrow_mut().entry(_kind).or_default() += 1);
}

/// Runs of `kind` on this thread since the last call, resetting the count.
#[cfg(test)]
pub fn take_work(kind: &'static str) -> usize {
    WORK.with(|work| work.borrow_mut().remove(kind).unwrap_or(0))
}
