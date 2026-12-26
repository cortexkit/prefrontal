//! Repository-local prerequisite commands, completed before any worker prompt.
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[path = "worktree/prepare_keep.rs"]
mod prepare_keep;
pub(super) use prepare_keep::{forget as forget_kept_changes, hand_over as hand_over_kept_changes};
#[path = "worktree/prepare_log.rs"]
mod prepare_log;
#[path = "worktree/prepare_shell.rs"]
mod prepare_shell;
#[path = "worktree/prepare_step.rs"]
mod prepare_step;
#[path = "worktree/prepare_unsettled.rs"]
mod prepare_unsettled;

// Warm installs can finish in seconds. Ten minutes allows cold downloads and
// workspace builds without leaving launch stuck indefinitely.
const TIMEOUT: Duration = Duration::from_secs(600);
const GIT_TIMEOUT: Duration = Duration::from_secs(20);
const GIT_OUTPUT_CAP: usize = 8 * 1024 * 1024;
const INSTALLS: &[(&[&str], &str, &str)] = &[
    (
        &["bun.lock", "bun.lockb"],
        "bun install --frozen-lockfile",
        "bun run build",
    ),
    (
        &["pnpm-lock.yaml"],
        "pnpm install --frozen-lockfile",
        "pnpm run build",
    ),
    (&["yarn.lock"], "yarn install --immutable", "yarn run build"),
    (
        &["package-lock.json", "npm-shrinkwrap.json"],
        "npm ci",
        "npm run build",
    ),
];

/// Manifest and lockfile paths in this checkout, relative to `root`.
///
/// Hydration, prepare and receipt validation can ask for these in the same
/// checkout. Validate each directory's stamp, but relist only changed
/// directories: a new file at the root must not relist every source directory.
fn inputs(root: &Path, role: InputRoot) -> Result<Vec<PathBuf>, String> {
    let previous = inputs_cache()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .get(root)
        .cloned();
    let started = std::time::SystemTime::now();
    let mut files = Vec::new();
    let mut directories = Default::default();
    walk_inputs(
        root,
        root,
        0,
        &mut files,
        &mut directories,
        previous.as_deref(),
        started,
    )?;
    files.sort();
    remember_inputs(
        &mut inputs_cache()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()),
        root,
        role,
        directories,
    );
    Ok(files)
}

fn walk_inputs(
    root: &Path,
    dir: &Path,
    depth: usize,
    out: &mut Vec<PathBuf>,
    directories: &mut DirectoryListings,
    previous: Option<&CachedInputs>,
    started: std::time::SystemTime,
) -> Result<(), String> {
    if depth > 12 {
        return Ok(());
    }
    #[cfg(any(test, feature = "test-support"))]
    crate::tracked_io::observe_hydration_walk(dir);
    // Stamp before listing: a change made while the listing runs then shows up
    // as a different stamp on the next call and forces a fresh walk.
    let stamp = DirectoryStamp::read(dir).map_err(|e| e.to_string())?;
    if let Some(listing) = previous
        .and_then(|previous| previous.directories.get(dir))
        .filter(|listing| listing.stamp == stamp && stamp.settled_before(started))
    {
        out.extend(listing.files.iter().cloned());
        directories.insert(dir.to_path_buf(), listing.clone());
        for child in &listing.children {
            walk_inputs(root, child, depth + 1, out, directories, previous, started)?;
        }
        return Ok(());
    }
    let mut listing = CachedDirectory {
        stamp,
        files: Vec::new(),
        children: Vec::new(),
    };
    // The marker is part of this directory's listing, not its parent's. Cache
    // the empty listing under this stamp so adding or removing .git is noticed.
    if depth > 0 && super::hydration_context::excluded_directory(dir) {
        if stamp.settled_before(started) {
            directories.insert(dir.to_path_buf(), std::sync::Arc::new(listing));
        }
        return Ok(());
    }
    #[cfg(test)]
    INPUT_DIRECTORY_READS.with(|reads| reads.set(reads.get() + 1));
    let entries = std::fs::read_dir(dir).map_err(|e| e.to_string())?;
    for entry in entries {
        let entry = entry.map_err(|e| e.to_string())?;
        #[cfg(test)]
        INPUT_ENTRIES_VISITED.with(|entries| entries.set(entries.get() + 1));
        let name = entry.file_name().to_string_lossy().into_owned();
        if super::node_hydration::skip_project_walk_name(Path::new(&name)) {
            continue;
        }
        let kind = entry.file_type().map_err(|e| e.to_string())?;
        if kind.is_dir() {
            listing.children.push(entry.path());
        } else if kind.is_file()
            && (name == "package.json"
                || INSTALLS
                    .iter()
                    .any(|(locks, _, _)| locks.contains(&name.as_str())))
        {
            listing.files.push(
                entry
                    .path()
                    .strip_prefix(root)
                    .map_err(|e| e.to_string())?
                    .to_owned(),
            );
        }
    }
    out.extend(listing.files.iter().cloned());
    for child in &listing.children {
        walk_inputs(root, child, depth + 1, out, directories, previous, started)?;
    }
    if stamp.settled_before(started) {
        directories.insert(dir.to_path_buf(), std::sync::Arc::new(listing));
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// Directories listed by the `inputs` walk, so a test can prove an unchanged tree is not walked again.
    static INPUT_DIRECTORY_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static INPUT_DIRECTORY_STATS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static INPUT_ENTRIES_VISITED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn take_input_walk_counts() -> (usize, usize, usize) {
    (
        INPUT_DIRECTORY_STATS.with(|count| count.replace(0)),
        INPUT_DIRECTORY_READS.with(|count| count.replace(0)),
        INPUT_ENTRIES_VISITED.with(|count| count.replace(0)),
    )
}

/// What identifies one directory listing: adding, removing or renaming an
/// entry updates the directory's modification time, and replacing the
/// directory changes its file identity.
#[derive(Clone, Copy, PartialEq, Eq)]
struct DirectoryStamp {
    device: u64,
    inode: u64,
    modified_seconds: i64,
    modified_nanoseconds: i64,
}

impl DirectoryStamp {
    fn read(dir: &Path) -> std::io::Result<Self> {
        #[cfg(test)]
        INPUT_DIRECTORY_STATS.with(|stats| stats.set(stats.get() + 1));
        Self::read_platform(dir)
    }

    #[cfg(unix)]
    fn read_platform(dir: &Path) -> std::io::Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(dir)?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            modified_seconds: metadata.mtime(),
            modified_nanoseconds: metadata.mtime_nsec(),
        })
    }

    #[cfg(windows)]
    fn read_platform(dir: &Path) -> std::io::Result<Self> {
        use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
        use windows_sys::Win32::Storage::FileSystem::{
            GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_FLAG_BACKUP_SEMANTICS,
        };

        let file = std::fs::OpenOptions::new()
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(dir)?;
        let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::uninit();
        // The handle pins the directory whose file index and time we sample together.
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) } == 0 {
            return Err(std::io::Error::last_os_error());
        }
        let info = unsafe { info.assume_init() };
        let ticks = (u64::from(info.ftLastWriteTime.dwHighDateTime) << 32)
            | u64::from(info.ftLastWriteTime.dwLowDateTime);
        // FILETIME counts 100 ns ticks since 1601, not since the Unix epoch.
        let unix_ticks = ticks.saturating_sub(116_444_736_000_000_000);
        Ok(Self {
            device: u64::from(info.dwVolumeSerialNumber),
            inode: (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
            modified_seconds: (unix_ticks / 10_000_000) as i64,
            modified_nanoseconds: ((unix_ticks % 10_000_000) * 100) as i64,
        })
    }

    fn settled_before(self, started: std::time::SystemTime) -> bool {
        let Some(racy_after) = started
            .checked_sub(INPUTS_RACY_WINDOW)
            .and_then(|instant| instant.duration_since(std::time::UNIX_EPOCH).ok())
        else {
            return false;
        };
        let modified = Duration::new(
            self.modified_seconds.max(0) as u64,
            self.modified_nanoseconds.clamp(0, 999_999_999) as u32,
        );
        modified < racy_after
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum InputRoot {
    Task,
    Primary,
}

struct CachedInputs {
    directories: DirectoryListings,
    role: InputRoot,
    last_used: Instant,
}
prefrontal_core::held_bytes!(CachedInputs { directories });

struct CachedDirectory {
    stamp: DirectoryStamp,
    files: Vec<PathBuf>,
    children: Vec<PathBuf>,
}
prefrontal_core::held_bytes!(CachedDirectory { files, children });

type DirectoryListings = std::collections::HashMap<PathBuf, std::sync::Arc<CachedDirectory>>;

/// Directory timestamps have coarse granularity on some file systems, so a
/// directory changed within this window of the walk could keep its stamp
/// after a later change. Such a listing is not remembered; settled siblings
/// can still be reused.
const INPUTS_RACY_WINDOW: Duration = Duration::from_secs(2);
const INPUTS_CACHE_ROOTS: usize = 64;
/// A worker's checkout is walked a few times while it's prepared and never after
/// that, and one listing of a large repository takes over half a megabyte.
const INPUTS_CACHE_TASK_ROOTS: usize = 8;
const INPUTS_CACHE_MAX_DIRECTORIES: usize = 200_000;

type InputsCache = std::collections::HashMap<PathBuf, std::sync::Arc<CachedInputs>>;

fn inputs_cache() -> &'static std::sync::Mutex<InputsCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<InputsCache>> = std::sync::OnceLock::new();
    prefrontal_core::held_memory::once("worktree.input_listings", &CACHE)
}

fn remember_inputs(
    cache: &mut InputsCache,
    root: &Path,
    role: InputRoot,
    directories: DirectoryListings,
) {
    if directories.len() > INPUTS_CACHE_MAX_DIRECTORIES {
        return;
    }
    let role = if let Some(previous) = cache.get(root) {
        role.max(previous.role)
    } else {
        let tasks = cache
            .values()
            .filter(|cached| cached.role == InputRoot::Task)
            .count();
        let too_many_tasks = role == InputRoot::Task && tasks >= INPUTS_CACHE_TASK_ROOTS;
        if too_many_tasks || cache.len() >= INPUTS_CACHE_ROOTS {
            // Task checkouts churn; do not displace a primary to remember one.
            let Some(victim) = cache
                .iter()
                .filter(|(_, cached)| cached.role <= role)
                .min_by_key(|(_, cached)| (cached.role, cached.last_used))
                .map(|(root, _)| root.clone())
            else {
                return;
            };
            cache.remove(&victim);
        }
        role
    };
    cache.insert(
        root.to_path_buf(),
        std::sync::Arc::new(CachedInputs {
            directories,
            role,
            last_used: Instant::now(),
        }),
    );
}

fn commands(root: &Path, files: &[PathBuf]) -> Result<Vec<String>, String> {
    let package = root.join("package.json");
    if !package.is_file() {
        return Ok(Vec::new());
    }
    let value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(package).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    let Some((_, install, build)) = INSTALLS
        .iter()
        .find(|(locks, _, _)| locks.iter().any(|lock| root.join(lock).is_file()))
    else {
        return Ok(Vec::new());
    };
    let mut result = vec![install.to_string()];
    // Workspace exports pointing at dist require a build before consumers can import
    // them. Building conservatively also covers tests importing package subpaths.
    let needs_dist = (value.get("workspaces").is_some()
        || root.join("pnpm-workspace.yaml").exists())
        && files
            .iter()
            .filter(|p| {
                p.file_name().is_some_and(|n| n == "package.json") && p.components().count() > 1
            })
            .any(|path| {
                std::fs::read(root.join(path))
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
                    .is_some_and(|p| {
                        ["main", "module", "exports"]
                            .iter()
                            .any(|key| p.get(key).is_some_and(|v| v.to_string().contains("dist/")))
                    })
            });
    if value
        .pointer("/scripts/build")
        .and_then(|v| v.as_str())
        .is_some()
        && needs_dist
    {
        result.push(build.to_string());
    }
    // Yarn Classic does not support --immutable.
    if result[0].starts_with("yarn ")
        && !value
            .get("packageManager")
            .and_then(|v| v.as_str())
            .is_some_and(|v| !v.starts_with("yarn@1."))
        && !root.join(".yarnrc.yml").exists()
    {
        result[0] = "yarn install --frozen-lockfile".into();
    }
    Ok(result)
}

/// The first `file:` or `link:` dependency, in any manifest the prepare step
/// reads, whose path leaves the repository and cannot resolve, as `name (spec)`.
fn dependency_outside_repository(root: &Path, files: &[PathBuf]) -> Option<String> {
    const SECTIONS: [&str; 4] = [
        "dependencies",
        "devDependencies",
        "optionalDependencies",
        "peerDependencies",
    ];
    for manifest in files
        .iter()
        .filter(|path| path.file_name().is_some_and(|name| name == "package.json"))
    {
        let Some(value) = std::fs::read(root.join(manifest))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        else {
            continue;
        };
        let directory = manifest.parent().unwrap_or(Path::new(""));
        for section in SECTIONS {
            let Some(entries) = value.get(section).and_then(|v| v.as_object()) else {
                continue;
            };
            for (name, spec) in entries {
                let Some(spec) = spec.as_str() else { continue };
                let Some(target) = spec
                    .strip_prefix("file:")
                    .or_else(|| spec.strip_prefix("link:"))
                else {
                    continue;
                };
                let relative = directory.join(target);
                if escapes(&relative) && !root.join(&relative).exists() {
                    return Some(format!("`{name}` (`{spec}`)"));
                }
            }
        }
    }
    None
}

/// Does a path relative to the repository root leave it (absolute, or more `..`
/// than the depth it has descended)?
fn escapes(relative: &Path) -> bool {
    let mut depth: i64 = 0;
    for component in relative.components() {
        match component {
            std::path::Component::ParentDir => depth -= 1,
            std::path::Component::Normal(_) => depth += 1,
            std::path::Component::CurDir => {}
            _ => return true,
        }
        if depth < 0 {
            return true;
        }
    }
    false
}

/// Git may invoke repository-local monitors or checkout hooks; the core Git policy
/// disables both. The run is bounded by the shared runner, which kills the process
/// group it created, including descendants started by filters.
fn prepare_git<I, S>(root: &Path, args: I) -> Result<Vec<u8>, String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    run_prepare_git(root, args, None, |_| {})
}

fn run_prepare_git<I, S>(
    root: &Path,
    args: I,
    input: Option<&[u8]>,
    configure: impl FnOnce(&mut prefrontal_process::Command),
) -> Result<Vec<u8>, String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let args = args.into_iter().collect::<Vec<_>>();
    let op = args
        .first()
        .ok_or("missing prepare Git subcommand")?
        .as_ref();
    let mut command = crate::git_policy::operation_command(root, OsStr::new("git"), op)?;
    crate::git_policy::add_internal_args(&mut command, args.iter().map(AsRef::as_ref));
    configure(&mut command);
    #[cfg(test)]
    if op == "status" {
        tests::record_status_scan(root);
    }
    let output = crate::bounded_process::run_bounded_output(
        command,
        input,
        Instant::now() + GIT_TIMEOUT,
        GIT_OUTPUT_CAP,
        super::CORE_GIT_STDERR_CAP,
    )?;
    if output.timed_out {
        return Err(format!(
            "git preparation command timed out after {} s",
            GIT_TIMEOUT.as_secs()
        ));
    }
    match output.status {
        None => Err("git preparation output exceeded 8 MiB; no partial status is used".into()),
        Some(status) if status.success() => Ok(output.stdout),
        Some(status) => Err(format!(
            "git exited {status}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )),
    }
}

fn marker(root: &Path) -> Result<PathBuf, String> {
    if let Some(worker) = crate::git_policy::worker::current(root) {
        return Ok(worker.admin().join("alfonso-prepared.json"));
    }
    let output = prepare_git(root, ["rev-parse", "--git-path", "alfonso-prepared.json"])?;
    Ok(root.join(String::from_utf8_lossy(&output).trim()))
}

/// The tree object of HEAD when tracked files match it, else `None`: prepared output can be
/// reused only for a checkout that is exactly a committed tree.
fn clean_checkout_tree(root: &Path) -> Option<String> {
    if !tracked_status(root).ok()?.is_empty() {
        return None;
    }
    checkout_tree(root, "HEAD^{tree}")
}

fn checkout_tree(root: &Path, treeish: &str) -> Option<String> {
    let tree = prepare_git(root, ["rev-parse", treeish]).ok()?;
    let tree = String::from_utf8(tree).ok()?.trim().to_owned();
    (!tree.is_empty()).then_some(tree)
}

struct TrackedBefore {
    head: String,
    status: Vec<u8>,
    dirty: BTreeSet<OsString>,
}

#[cfg(unix)]
fn git_path(bytes: &[u8]) -> Result<OsString, String> {
    use std::os::unix::ffi::OsStringExt;
    Ok(OsString::from_vec(bytes.to_vec()))
}

#[cfg(windows)]
fn git_path(bytes: &[u8]) -> Result<OsString, String> {
    std::str::from_utf8(bytes)
        .map(OsString::from)
        .map_err(|error| error.to_string())
}

/// Preserve raw path bytes: status -z does not quote spaces, newlines or glob
/// characters, and a rename names both the destination and the original path.
fn tracked_entries(status: &[u8]) -> Result<Vec<([u8; 2], Vec<OsString>)>, String> {
    let mut entries = Vec::new();
    for record in super::porcelain_z_records(status, super::PorcelainRenameColumns::Either) {
        if record.record.len() < 4 || record.record[2] != b' ' {
            return Err("invalid tracked porcelain status".into());
        }
        let code = [record.record[0], record.record[1]];
        let mut paths = vec![git_path(record.path())?];
        if record.has_original_path {
            paths.push(git_path(
                record.original_path.ok_or("incomplete rename status")?,
            )?);
        }
        entries.push((code, paths));
    }
    Ok(entries)
}

fn tracked_status(root: &Path) -> Result<Vec<u8>, String> {
    prepare_git(
        root,
        ["status", "--porcelain=v1", "-z", "--untracked-files=no"],
    )
}

fn record_tracked_before(root: &Path) -> Result<TrackedBefore, String> {
    let status = tracked_status(root)?;
    let head = String::from_utf8(prepare_git(root, ["rev-parse", "HEAD"])?)
        .map_err(|e| e.to_string())?
        .trim()
        .to_owned();
    let dirty = tracked_entries(&status)?
        .into_iter()
        .flat_map(|(_, paths)| paths)
        .collect();
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] worktree prepare before setup: HEAD {head}; tracked status {:?}",
        String::from_utf8_lossy(&status)
    );
    Ok(TrackedBefore {
        head,
        status,
        dirty,
    })
}

/// Put the tracked files that changed during setup back as they were committed, after keeping
/// the changed versions: a person or a running tool may have saved one of them meanwhile. The
/// result only names what stayed changed. `prepare_keep::notice` tells the worker the rest.
///
/// Restoration is best-effort. A failed checkout must not turn an otherwise
/// successful preparation into a refused worker launch.
fn restore_preparation_changes(root: &Path, branch: &str, before: &TrackedBefore) -> Vec<String> {
    let entries = match tracked_status(root).and_then(|status| tracked_entries(&status)) {
        Ok(entries) => entries,
        Err(error) => {
            let fact = format!("Preparation tracked-file restoration skipped: {error}");
            eprintln!("[{PREFRONTAL_MODULE_ID}] {fact}");
            return vec![fact];
        }
    };
    let candidates: BTreeSet<_> = entries
        .into_iter()
        .filter(|(code, _)| code.iter().any(|c| matches!(c, b'M' | b'D' | b'T' | b'R')))
        .flat_map(|(_, paths)| paths)
        .filter(|p| !before.dirty.contains(p))
        .collect();
    if candidates.is_empty() {
        return Vec::new();
    }
    // Setup should not move HEAD. If it does, do not silently restore files from
    // a different commit than the one whose cleanliness we recorded.
    let head_check = prepare_git(root, ["rev-parse", "HEAD"]).and_then(|bytes| {
        if String::from_utf8_lossy(&bytes).trim() == before.head {
            Ok(())
        } else {
            Err("HEAD changed during preparation".into())
        }
    });
    // Query only paths setup changed, not the entire repository tree. Chunk path
    // arguments to stay below the OS argument limit and the Git output cap.
    let committed_paths = head_check.and_then(|()| {
        let candidates: Vec<_> = candidates.iter().collect();
        let mut committed = BTreeSet::new();
        let mut start = 0;
        while start < candidates.len() {
            let mut end = start;
            let mut bytes = 0;
            while end < candidates.len() && bytes < 32 * 1024 {
                bytes += candidates[end].as_encoded_bytes().len() + 1;
                end += 1;
            }
            let mut args = vec![
                OsStr::new("ls-tree"),
                OsStr::new("-r"),
                OsStr::new("-z"),
                OsStr::new("--name-only"),
                OsStr::new(&before.head),
                OsStr::new("--"),
            ];
            args.extend(candidates[start..end].iter().map(|p| p.as_os_str()));
            let tree = prepare_git(root, args)?;
            for path in tree.split(|b| *b == 0).filter(|p| !p.is_empty()) {
                committed.insert(git_path(path)?);
            }
            start = end;
        }
        Ok(committed)
    });
    let paths = match committed_paths {
        Ok(committed) => candidates
            .intersection(&committed)
            .cloned()
            .collect::<Vec<_>>(),
        Err(error) => {
            return candidates
                .iter()
                .map(|path| {
                    format!(
                        "prep-modified, not restored: {} ({error})",
                        path.to_string_lossy()
                    )
                })
                .collect();
        }
    };
    if paths.is_empty() {
        return Vec::new();
    }
    // A NUL-delimited input preserves unusual names and avoids one Git process
    // per file without risking the command-line argument limit.
    let mut input = Vec::new();
    for path in &paths {
        input.extend_from_slice(path.as_encoded_bytes());
        input.push(0);
    }
    let not_put_back = |error: &str| -> Vec<String> {
        paths
            .iter()
            .map(|path| {
                let fact = format!(
                    "prep-modified, not restored: {} ({error})",
                    path.to_string_lossy()
                );
                eprintln!("[{PREFRONTAL_MODULE_ID}] {fact}");
                fact
            })
            .collect()
    };
    let kept = match prepare_keep::keep(root, branch, &before.head, &paths, &input) {
        Ok(kept) => kept,
        Err(error) => {
            return not_put_back(&format!("the changed version could not be kept: {error}"))
        }
    };
    let restore = run_prepare_git(
        root,
        [
            "restore",
            "--source",
            &before.head,
            "--staged",
            "--worktree",
            "--pathspec-from-file=-",
            "--pathspec-file-nul",
        ],
        Some(&input),
        |_| {},
    );
    match restore {
        Ok(_) => Vec::new(),
        Err(error) => {
            kept.not_put_back();
            not_put_back(&error)
        }
    }
}

/// Read the resolved project prepare list without accessing the checkout's settings file.
fn override_commands(
    repo: &Path,
    fallback: &super::WorktreesConfig,
) -> Result<Option<Vec<String>>, String> {
    match fallback.preparation_policy {
        Some(PreparationPolicy::Run) => return Ok(fallback.prepare.clone()),
        Some(PreparationPolicy::Skip(reason)) => return Err(reason.fact().into()),
        None => {}
    }
    let view = crate::core_config::applied::process_delivered_from_blocking(repo)
        .ok_or_else(|| MISSING_SETTINGS_FACT.to_string())?;
    Ok(configured_prepare(&view).or_else(|| fallback.prepare.clone()))
}

fn configured_prepare(view: &Value) -> Option<Vec<String>> {
    view.pointer("/worktrees/prepare")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
}

/// Keep success records in Git's per-worktree admin directory so cache hydration
/// and worktree cleaning cannot remove them.
///
/// Every failing step refuses here, the build step included. Filling a pooled worktree
/// slot uses this, so a slot is only offered to workers once its preparation fully
/// succeeded. Worker launches use
/// [`run_for_launch`], which lets a failing build step through.
pub fn run(wt: &super::TaskWorktree, cfg: &super::WorktreesConfig) -> Result<String, String> {
    if let Some(reason) = skip_preparation(wt, cfg) {
        return Err(reason.fact().into());
    }
    super::ensure_worktree_build_budget(wt, cfg)?;
    let path = prepare_process_path();
    run_with_path(wt, cfg, path.as_deref())
}

/// The outcome of preparing a worker's worktree before its first turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchPreparation {
    /// The text prepended to the worker's brief.
    pub fact: String,
    /// One line for the execution record when a build step failed and the launch went on
    /// anyway; it starts with [`BUILD_FAILURE_RECORD_PREFIX`].
    pub build_failure: Option<String>,
}

/// Prepare a worker's worktree. Unlike [`run`], a failing build step (see
/// [`is_build_command`]) does not refuse the launch: the base commit may not build in a
/// stock checkout, and only the worker can repair that. The worker starts with a notice
/// naming the command and the end of its output. Installs, configured scripts that are
/// not build steps, and everything before preparation (checkout, hydration) still refuse.
/// After a failed dependency install, no command stops the launch if the person configured it.
pub fn run_for_launch(
    wt: &super::TaskWorktree,
    cfg: &super::WorktreesConfig,
) -> Result<LaunchPreparation, String> {
    let path = prepare_process_path();
    run_for_launch_with_path(wt, cfg, path.as_deref())
}

/// What the worker is told when its checkout holds an earlier attempt's files.
pub const CARRIED_CHECKOUT_FACT: &str = "This checkout continues an earlier attempt's files, so prefrontal ran no install, build or prepare step in it. Run the installs and builds you need yourself before you test.";
const UNREAD_BRANCH_FACT: &str = "This checkout starts from a branch that isn't merged here, so prefrontal ran no install, build or prepare step in it. Run the installs and builds you need yourself before you test.";
const MISSING_SETTINGS_FACT: &str = "This project's settings couldn't be loaded, so prefrontal ran no install, build or prepare step in this checkout. Run what you need yourself before you test.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipPreparation {
    Carried,
    UnreadBranch,
    MissingSettings,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreparationPolicy {
    Run,
    Skip(SkipPreparation),
}

impl SkipPreparation {
    fn fact(self) -> &'static str {
        match self {
            Self::Carried => CARRIED_CHECKOUT_FACT,
            Self::UnreadBranch => UNREAD_BRANCH_FACT,
            Self::MissingSettings => MISSING_SETTINGS_FACT,
        }
    }
}

pub(super) fn skip_preparation(
    wt: &super::TaskWorktree,
    cfg: &super::WorktreesConfig,
) -> Option<SkipPreparation> {
    match cfg.preparation_policy {
        Some(PreparationPolicy::Skip(reason)) => Some(reason),
        _ => wt
            .checkout_sha
            .is_some()
            .then_some(SkipPreparation::Carried),
    }
}

impl super::WorktreesConfig {
    /// Decide once for both dependency hydration and preparation. Read the
    /// checkout's current commit because a rebuilt checkout uses the branch tip.
    pub fn for_preparation(self, wt: &super::TaskWorktree) -> Self {
        let view =
            crate::core_config::applied::process_delivered_from_blocking(Path::new(&wt.repo_root));
        self.for_preparation_with_view(wt, view.as_ref())
    }

    pub fn for_preparation_with_view(
        mut self,
        wt: &super::TaskWorktree,
        view: Option<&Value>,
    ) -> Self {
        use PreparationPolicy::{Run, Skip};
        self.preparation_policy = Some(match view {
            None => Skip(SkipPreparation::MissingSettings),
            Some(_) if wt.checkout_sha.is_some() => Skip(SkipPreparation::Carried),
            Some(view) if !trusted_checkout(wt, view).unwrap_or(false) => {
                Skip(SkipPreparation::UnreadBranch)
            }
            Some(view) => {
                self.prepare = configured_prepare(view).or(self.prepare);
                Run
            }
        });
        self
    }
}

fn trusted_checkout(wt: &super::TaskWorktree, view: &Value) -> Result<bool, String> {
    use super::git_discovery::{git_at_checkout_root, primary_checkout, shipping_branch_snapshot};
    let head = git_at_checkout_root(Path::new(&wt.path), &["rev-parse", "--verify", "HEAD"])?;
    let primary = primary_checkout(&wt.repo_root)?;
    let snapshot = shipping_branch_snapshot(&primary)?;
    if snapshot.may_rewrite_commits {
        return Ok(false);
    }
    // A shallow checkout can hide ancestry, but it does not change the tree named by a tip.
    let primary_head =
        git_at_checkout_root(Path::new(&primary), &["rev-parse", "--verify", "HEAD"])?;
    if snapshot.remapped_graph && head == primary_head {
        return Ok(true);
    }
    let default = snapshot.default_branch(&primary)?;
    let release = view["release_branches"].as_array();
    let mut tips = vec![("HEAD".into(), primary_head)];
    for (name, tip) in &snapshot.tips {
        let Some(branch) = name.strip_prefix("refs/heads/") else {
            continue;
        };
        // The ref just created for this checkout is not evidence that anyone read it.
        if branch == wt.branch {
            continue;
        }
        if !branch.starts_with("alfonso/task/") {
            tips.push((name.clone(), tip.commit.clone()));
        }
        if (branch == default
            || release.is_some_and(|branches| {
                branches.iter().any(|value| value.as_str() == Some(branch))
            }))
            && !branch.starts_with("alfonso/task/")
        {
            if let Some(upstream) = snapshot.tips.get(&tip.upstream) {
                tips.push((tip.upstream.clone(), upstream.commit.clone()));
            }
        }
    }
    if let Some(origin) = snapshot.tips.get("refs/remotes/origin/HEAD") {
        if !default.starts_with("alfonso/task/")
            && origin.symref_short.strip_prefix("origin/") == Some(&default)
        {
            tips.push(("refs/remotes/origin/HEAD".into(), origin.commit.clone()));
        }
    }
    if snapshot.remapped_graph && tips.iter().any(|(_, tip)| tip == &head) {
        return Ok(true);
    }
    super::is_ancestor_of_any(&primary, &head, &tips).map_err(|error| error.message)
}

fn run_for_launch_with_path(
    wt: &super::TaskWorktree,
    cfg: &super::WorktreesConfig,
    path: Option<&str>,
) -> Result<LaunchPreparation, String> {
    // Install flags cannot stop a package manager from reading executable project config.
    if let Some(reason) = skip_preparation(wt, cfg) {
        return Ok(LaunchPreparation {
            fact: reason.fact().into(),
            build_failure: None,
        });
    }
    prepare_unsettled::run_for_launch(wt, cfg, path)
        .map_err(|e| format!("worktree_prepare_failed: {e}"))
}

/// Nobody configured this command, so its failure must say where it comes from and
/// how to go on without it. Otherwise no worker starts in that project.
const DETECTED_COMMAND_FAILED_HINT: &str = "\nNobody configured this command: it runs because the project has a lockfile. To start workers without it, put {\"worktrees\": {\"prepare\": []}} in the project's .cortexkit/prefrontal.jsonc.";

/// Prefix of the execution record a tolerated build failure leaves among the worktree's
/// hydration diagnostics; `work show` finds the record by this prefix.
pub const BUILD_FAILURE_RECORD_PREFIX: &str = "Prepare build failed: ";
/// How much of a failed build's output the worker's brief carries.
const BUILD_FAILURE_TAIL_LINES: usize = 40;
const BUILD_FAILURE_TAIL_BYTES: usize = 6 * 1024;

impl super::TaskWorktree {
    /// The record a failed prepare build step left when the launch went on without it.
    pub fn prepare_build_failure(&self) -> Option<&str> {
        self.hydration_errors
            .iter()
            .find(|line| is_build_failure_record(line))
            .map(String::as_str)
    }
}

pub(super) fn exclude_worker_dependencies(
    wt: &super::TaskWorktree,
    cfg: &mut super::WorktreesConfig,
) {
    // Node hydration may start a package manager, even if no install is needed.
    if skip_preparation(wt, cfg).is_some() {
        cfg.hydrate_exclude.push("node_modules".into());
    }
}

pub fn is_build_failure_record(line: &str) -> bool {
    line.starts_with(BUILD_FAILURE_RECORD_PREFIX)
}

/// Store this launch's build-failure record on the worktree, replacing any record an
/// earlier preparation of the same launch left, so the row shows the latest outcome only.
pub fn record_build_failure(wt: &mut super::TaskWorktree, record: Option<String>) {
    wt.hydration_errors
        .retain(|line| !is_build_failure_record(line));
    if let Some(record) = record {
        wt.hydration_errors.push(record);
    }
}

/// True for a prepare step that only builds: a package manager's build script
/// (`bun run build`, `npm run build:types`, `pnpm build`) or `cargo build`, optionally
/// after environment assignments. Its failure leaves dependencies installed and the
/// checkout usable, so a launch can go on and let the worker repair the build.
/// A compound shell command is never a build step, because it may also install.
fn is_build_command(command: &str) -> bool {
    if command.contains([';', '&', '|', '\n', '`']) || command.contains("$(") {
        return false;
    }
    let is_assignment = |word: &str| {
        word.split_once('=').is_some_and(|(key, _)| {
            !key.is_empty()
                && key.bytes().enumerate().all(|(index, byte)| {
                    byte == b'_'
                        || byte.is_ascii_alphanumeric() && (index > 0 || !byte.is_ascii_digit())
                })
        })
    };
    let mut words = command
        .split_whitespace()
        .skip_while(|word| is_assignment(word));
    let tool = words
        .next()
        .unwrap_or("")
        .trim_matches(['\'', '"'])
        .rsplit('/')
        .next()
        .unwrap_or("");
    let rest: Vec<&str> = words.collect();
    match (tool, rest.as_slice()) {
        ("bun" | "pnpm" | "yarn" | "npm", ["run", script, ..]) => script.starts_with("build"),
        ("pnpm" | "yarn", [script, ..]) => script.starts_with("build"),
        ("cargo", ["build", ..]) => true,
        _ => false,
    }
}

/// Core runs under the subc supervisor, whose environment carries the system PATH,
/// not the user's shell PATH. Package managers live in per-user directories
/// (`~/.bun/bin`, mise shims, Homebrew), so an install run with core's own PATH
/// fails with exit 127. Append the usual per-user tool directories that exist,
/// after core's own entries so an explicit PATH still wins.
#[cfg(unix)]
fn prepare_path(
    current: Option<std::ffi::OsString>,
    home: Option<std::ffi::OsString>,
) -> Option<String> {
    let mut entries: Vec<String> = current
        .as_deref()
        .and_then(|p| p.to_str())
        .map(|p| {
            p.split(':')
                .filter(|e| !e.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let home = home.as_deref().and_then(|h| h.to_str()).map(str::to_owned);
    let mut extra: Vec<String> = Vec::new();
    if let Some(home) = home.as_deref() {
        for dir in [
            ".bun/bin",
            ".local/share/mise/shims",
            ".cargo/bin",
            ".local/bin",
            ".volta/bin",
        ] {
            extra.push(format!("{home}/{dir}"));
        }
    }
    extra.extend([
        "/opt/homebrew/bin".to_string(),
        "/usr/local/bin".to_string(),
    ]);
    for dir in extra {
        if !entries.contains(&dir) && Path::new(&dir).is_dir() {
            entries.push(dir);
        }
    }
    (!entries.is_empty()).then(|| entries.join(":"))
}

fn prepare_process_path() -> Option<String> {
    let path = std::env::var_os("PATH");
    #[cfg(unix)]
    return prepare_path(path, std::env::var_os("HOME"));
    // The Unix additions use Unix tool layouts and colon-separated PATH entries.
    #[cfg(windows)]
    path.and_then(|path| path.into_string().ok())
        .filter(|path| !path.is_empty())
}

fn run_with_path(
    wt: &super::TaskWorktree,
    cfg: &super::WorktreesConfig,
    path: Option<&str>,
) -> Result<String, String> {
    run_inner(wt, cfg, path).map_err(|e| format!("worktree_prepare_failed: {e}"))
}

fn run_inner(
    wt: &super::TaskWorktree,
    cfg: &super::WorktreesConfig,
    path: Option<&str>,
) -> Result<String, String> {
    run_inner_with_commands(wt, cfg, path, None, false, TIMEOUT).map(|(fact, _)| fact)
}

pub(super) fn node_input_manifests(root: &Path, role: InputRoot) -> Result<Vec<PathBuf>, String> {
    Ok(inputs(root, role)?
        .into_iter()
        .filter(|path| path.file_name().is_some_and(|name| name == "package.json"))
        .collect())
}

pub(super) fn node_tool_version(root: &Path, tool: &str) -> Result<String, String> {
    let unavailable =
        |reason: String| format!("worktree_node_manager_version_unavailable: {tool}: {reason}");
    // Ask through the shell that runs the install, so that both find the same program. On
    // Windows most package managers are scripts, which only a shell can start by their name.
    let script = format!("{} --version", super::push_protection::shell_quote(tool));
    let output = prepare_shell::command(root, &script, prepare_process_path().as_deref())
        .and_then(|mut command| command.output())
        .map_err(|error| unavailable(error.to_string()))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let reason = stderr.lines().find(|line| !line.trim().is_empty());
        return Err(unavailable(match reason {
            Some(reason) => format!("{}: {}", output.status, reason.trim()),
            None => output.status.to_string(),
        }));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

pub(super) fn project_install_runs_scripts(
    repo: &Path,
    cfg: &super::WorktreesConfig,
) -> Result<bool, String> {
    Ok(override_commands(repo, cfg)?.is_some_and(|commands| {
        commands.iter().any(|command| {
            // Recognize an explicit install command, not prose or an echo
            // mentioning one. More complex scripts still run through the
            // project's configured prepare commands; they do not implicitly
            // enable lifecycle scripts for this extra dependency install.
            let mut words = command.split_whitespace();
            let tool = words
                .next()
                .unwrap_or("")
                .trim_matches(['\'', '"'])
                .rsplit('/')
                .next()
                .unwrap_or("");
            let action = words.next().unwrap_or("");
            matches!(
                (tool, action),
                ("bun" | "pnpm" | "yarn", "install") | ("npm", "install" | "ci")
            ) && !command.contains("--ignore-scripts")
                && !command.contains("YARN_ENABLE_SCRIPTS=0")
                && !command.contains("--cwd")
                && !command.contains("--prefix")
        })
    }))
}

/// An empty list turns every kind of setup off. That includes the install which otherwise
/// follows when the project's own packages can't be cloned.
pub(super) fn refuse_install_without_setup(
    repo: &Path,
    cfg: &super::WorktreesConfig,
) -> Result<(), String> {
    match override_commands(repo, cfg)? {
        Some(commands) if commands.is_empty() => Err(super::node_record::SETUP_IS_NONE.into()),
        _ => Ok(()),
    }
}

pub(super) fn run_node_install(
    wt: &super::TaskWorktree,
    cfg: &super::WorktreesConfig,
    command: String,
) -> Result<String, String> {
    let path = prepare_process_path();
    run_inner_with_commands(
        wt,
        cfg,
        path.as_deref(),
        Some(vec![command]),
        false,
        TIMEOUT,
    )
    .map(|(fact, _)| fact)
}

fn safe_prepare_command(command: &str) -> String {
    const MAX_COMMAND_CHARS: usize = 320;
    let mut words = Vec::new();
    let mut redact_next_value = false;
    let mut hidden_quote = None;

    for word in command.split_whitespace() {
        if let Some(quote) = hidden_quote {
            if word.ends_with(quote) {
                hidden_quote = None;
            }
            continue;
        }
        if redact_next_value {
            redact_next_value = false;
            continue;
        }

        let (opening_quote, token) = if let Some(token) = word.strip_prefix('\'') {
            (Some('\''), token)
        } else if let Some(token) = word.strip_prefix('"') {
            (Some('"'), token)
        } else {
            (None, word)
        };
        let token = opening_quote
            .and_then(|quote| token.strip_suffix(quote))
            .unwrap_or(token);
        let Some((key, value)) = token.split_once('=') else {
            if is_secret_option(token) {
                words.push(token.to_string());
                redact_next_value = true;
            } else {
                words.push(word.to_string());
            }
            continue;
        };
        let env_name = !key.is_empty()
            && key.bytes().enumerate().all(|(index, byte)| {
                byte == b'_'
                    || byte.is_ascii_alphanumeric() && (index > 0 || !byte.is_ascii_digit())
            });
        if env_name || is_secret_option(key) {
            if opening_quote.is_some_and(|quote| !word.ends_with(quote)) {
                hidden_quote = opening_quote;
            }
            if let Some(quote) = value
                .chars()
                .next()
                .filter(|quote| *quote == '\'' || *quote == '"')
            {
                if !value.ends_with(quote) {
                    hidden_quote = Some(quote);
                }
            }
            let quoted = if opening_quote.is_some_and(|quote| word.ends_with(quote)) {
                opening_quote.map_or_else(String::new, |quote| quote.to_string())
            } else {
                String::new()
            };
            let closing_quote = quoted.clone();
            words.push(format!("{quoted}{key}=…{closing_quote}"));
        } else {
            words.push(word.to_string());
        }
    }

    shorten_middle(
        &words.join(" "),
        MAX_COMMAND_CHARS,
        "... [command shortened] ...",
    )
}

fn is_secret_option(option: &str) -> bool {
    let option = option.to_ascii_lowercase();
    [
        "secret",
        "token",
        "password",
        "passwd",
        "api_key",
        "apikey",
        "auth",
        "credential",
        "cookie",
    ]
    .iter()
    .any(|needle| option.contains(needle))
}

fn shorten_middle(text: &str, max_chars: usize, marker: &str) -> String {
    let chars = text.chars().collect::<Vec<_>>();
    if chars.len() <= max_chars {
        return text.to_string();
    }
    let available = max_chars.saturating_sub(marker.chars().count());
    let prefix_len = available / 2;
    let suffix_len = available - prefix_len;
    let prefix = chars.iter().take(prefix_len).collect::<String>();
    let suffix = chars
        .iter()
        .skip(chars.len() - suffix_len)
        .collect::<String>();
    format!("{prefix}{marker}{suffix}")
}

fn utf8_tail(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut start = text.len() - max_bytes;
    while !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}

/// `command `...`, exit N, timeout B, duration S s; full log: PATH`, with secrets in the
/// command hidden and long values shortened. A command from the settings is only named.
fn prepare_error_header(
    command: &str,
    name: Option<&str>,
    status: std::process::ExitStatus,
    timed_out: bool,
    elapsed: f64,
    log_path: &Path,
) -> String {
    let status_desc = status
        .code()
        .map(|c| c.to_string())
        .unwrap_or_else(|| "signal".into());
    let log_desc = shorten_middle(
        &log_path.display().to_string(),
        384,
        "... [path shortened] ...",
    );
    let failed = match (name, status.code()) {
        (Some(name), Some(code)) => format!("{name} failed with exit code {code}"),
        (Some(name), None) => format!("{name} failed with exit signal"),
        (None, _) => format!(
            "command `{}`, exit {status_desc}",
            safe_prepare_command(command)
        ),
    };
    format!("{failed}, timeout {timed_out}, duration {elapsed:.1} s; full log: {log_desc}")
}

/// The brief notice for a failed build step that did not stop the launch, and the one-line
/// execution record. The notice carries the last [`BUILD_FAILURE_TAIL_LINES`] lines of
/// output so the worker can start repairing without opening the log.
fn build_failure_notice(
    header: &str,
    earlier: &[String],
    not_run: &[String],
    log: &prepare_log::FailureLog,
    is_build: bool,
) -> (String, String) {
    let start = log.total_lines.saturating_sub(BUILD_FAILURE_TAIL_LINES);
    let tail = log
        .tail(BUILD_FAILURE_TAIL_LINES, BUILD_FAILURE_TAIL_BYTES)
        .text;
    let (failed, launched, launched_record) = if is_build {
        (
            "Worktree prepare build failed",
            "The launch went ahead without that build's output: fix this before relying on build output.",
            "the worker launched without that build's output",
        )
    } else {
        (
            "Worktree prepare failed",
            "The launch went ahead without it. Run it yourself if your task needs it.",
            "the worker launched without it",
        )
    };
    let mut notice = format!("{failed}: {header}\n{launched}");
    if !earlier.is_empty() {
        notice.push_str(&format!("\nEarlier prepare steps: {}", earlier.join(", ")));
    }
    if !not_run.is_empty() {
        notice.push_str(&format!(
            "\nNot run after the failure: {}",
            not_run.join(", ")
        ));
    }
    if start > 0 {
        notice.push_str(&format!(
            "\nLast {BUILD_FAILURE_TAIL_LINES} lines of output ({start} earlier lines are in the full log):"
        ));
    } else {
        notice.push_str("\nOutput:");
    }
    notice.push_str(&format!("\n```text\n{tail}\n```"));
    let record = format!("{BUILD_FAILURE_RECORD_PREFIX}{header}; {launched_record}");
    (notice, record)
}

fn format_prepare_error(
    command: &str,
    name: Option<&str>,
    status: std::process::ExitStatus,
    timed_out: bool,
    elapsed: f64,
    log_path: &Path,
    log: &prepare_log::FailureLog,
) -> String {
    const MAX_TAIL_BYTES: usize = 1536;
    const TAIL_LINES: usize = 20;

    let tail = log.tail(TAIL_LINES, MAX_TAIL_BYTES);
    let excerpt = log.error_excerpt(tail.first_shown);
    let tail = tail.text;
    let omitted_from_tail = log.total_bytes.saturating_sub(tail.len() as u64);

    let header = prepare_error_header(command, name, status, timed_out, elapsed, log_path);
    let marker = (omitted_from_tail > 0)
        .then(|| format!("... [{omitted_from_tail} bytes omitted before the output tail] ...\n"))
        .unwrap_or_default();
    let excerpt_section = if excerpt.is_empty() {
        String::new()
    } else {
        format!("\nerror excerpt:\n{excerpt}")
    };

    format!("{header}{excerpt_section}\n{marker}output tail:\n{tail}")
}

#[cfg(unix)]
fn is_shell_tool(executable: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    executable
        .metadata()
        .is_ok_and(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
}

#[cfg(windows)]
fn is_shell_tool(executable: &Path) -> bool {
    let mut exe = executable.as_os_str().to_os_string();
    exe.push(".exe");
    executable.is_file() || Path::new(&exe).is_file()
}

/// Run the prepare commands and return the text for the worker's brief, plus the execution record of a
/// failed build step when `tolerate_build_failure` let the launch go on past it.
fn run_inner_with_commands(
    wt: &super::TaskWorktree,
    cfg: &super::WorktreesConfig,
    path: Option<&str>,
    forced_commands: Option<Vec<String>>,
    tolerate_build_failure: bool,
    timeout: Duration,
) -> Result<(String, Option<String>), String> {
    let _git = crate::git_policy::worker::task_scope(wt, &wt.branch)?;
    let result = run_commands(
        wt,
        cfg,
        path,
        forced_commands,
        tolerate_build_failure,
        timeout,
    );
    // Added here and not to the text cached in the Git folder: a dependency install before this
    // run can have put files back, and a checkout prepared in advance keeps the versions under
    // another name than the task that takes it over.
    let Some(notice) = prepare_keep::notice(Path::new(&wt.path), &wt.branch) else {
        return result;
    };
    let add_notice = |fact: String| format!("{fact}\n{notice}");
    result
        .map(|(fact, build_failure)| (add_notice(fact), build_failure))
        .map_err(add_notice)
}

fn run_commands(
    wt: &super::TaskWorktree,
    cfg: &super::WorktreesConfig,
    path: Option<&str>,
    forced_commands: Option<Vec<String>>,
    tolerate_build_failure: bool,
    timeout: Duration,
) -> Result<(String, Option<String>), String> {
    let root = Path::new(&wt.path);
    if let Some(parent) = root.parent() {
        super::ensure_sibling_links(&wt.repo_root, parent);
    }
    super::ensure_hydration_excludes(&wt.path)?;
    let forced = forced_commands.is_some();
    let overridden = match forced_commands {
        Some(commands) => Some(commands),
        None => override_commands(Path::new(&wt.repo_root), cfg)?,
    };
    if overridden.as_ref().is_some_and(|c| c.is_empty())
        || (overridden.is_none() && !root.join("package.json").exists())
    {
        return Ok((
            "Worktree prepared: no prerequisite commands (skipped)".into(),
            None,
        ));
    }
    let files = inputs(root, InputRoot::Task)?;
    let explicit = overridden.is_some();
    // The dependency install that runs before preparation failed. The checkout then holds a
    // copy of the main checkout's packages, or none.
    let unsettled = !forced && super::node_hydration_failure(wt).is_some();
    let copied = unsettled && super::node_record::holds_copy(wt);
    if !explicit {
        if let Some(dependency) = dependency_outside_repository(root, &files) {
            // Links beside the worktree make sibling file:/link: paths resolvable.
            // The scan above reports only missing targets; skip preparation for
            // those targets rather than failing every worker launch.
            eprintln!("[{PREFRONTAL_MODULE_ID}] worktree prepare skipped: {dependency} points outside the repository");
            return Ok((format!(
                "Worktree not prepared: {dependency} points outside the repository, which an install in a worktree cannot resolve; the worktree uses the dependencies copied from the primary checkout"
            ), None));
        }
    }
    let mut commands = match overridden {
        Some(commands) => commands,
        None => commands(root, &files)?,
    };
    if !explicit && (copied || super::node_hydration::ready(root)) && !commands.is_empty() {
        commands.remove(0);
    } else if !explicit && !commands.is_empty() {
        if commands[0].starts_with("yarn ") && commands[0].contains("--immutable") {
            commands[0] = format!("YARN_ENABLE_SCRIPTS=0 {}", commands[0]);
        } else {
            commands[0].push_str(" --ignore-scripts");
        }
    }
    if commands.is_empty() {
        return Ok((
            "Worktree prepared: no prerequisite commands (skipped)".into(),
            None,
        ));
    }
    // Build commands read source files, not only manifests, so a cached result is valid only for
    // the exact committed tree it was produced from. A pool slot prepared at one commit and
    // adopted at another must rebuild even when only source changed. Tracked edits on top of
    // HEAD are not part of that key, so a checkout with them never reuses a cached result.
    // Forced installs do not queue behind compilers. Use one tracked snapshot
    // for the marker's fingerprint and for preserving pre-install edits.
    let forced_before = if forced {
        Some(record_tracked_before(root)?)
    } else {
        None
    };
    let tree = match &forced_before {
        Some(before) if before.status.is_empty() => {
            checkout_tree(root, &format!("{}^{{tree}}", before.head))
        }
        Some(_) => None,
        None => clean_checkout_tree(root),
    };
    let mut hash = Sha256::new();
    // The record holds text for the worker. Change this number with the wording, so that a
    // checkout prepared by an older version is prepared again instead of showing the old text.
    hash.update(b"2");
    hash.update(serde_json::to_vec(&commands).map_err(|e| e.to_string())?);
    hash.update(tree.as_deref().unwrap_or_default());
    hash.update([0]);
    for path in files {
        hash.update(path.as_os_str().as_encoded_bytes());
        hash.update([0]);
        hash.update(std::fs::read(root.join(path)).map_err(|e| e.to_string())?);
        hash.update([0]);
    }
    let fingerprint = tree.is_some().then(|| format!("{:x}", hash.finalize()));
    let marker = marker(root)?;
    // An earlier result says nothing about packages that weren't installed this time.
    if !forced && !unsettled {
        if let Ok(bytes) = std::fs::read(&marker) {
            if let Ok(record) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                if fingerprint.is_some() && record["fingerprint"].as_str() == fingerprint.as_deref()
                {
                    if let Some(fact) = record["fact"].as_str() {
                        return Ok((
                            format!("{fact} (cached; checkout and manifests unchanged)"),
                            None,
                        ));
                    }
                }
            }
        }
    }
    // Invalidate before running: a partial failed install must never inherit success.
    let _ = std::fs::remove_file(&marker);
    // The settings are the person's own text. Only the log shows more of it than the name.
    let step_name = |index: usize, command: &str| {
        (explicit && !forced).then(|| prepare_step::configured(index, command))
    };
    let shown_step = |index: usize, command: &str| {
        step_name(index, command)
            .unwrap_or_else(|| format!("command `{}`", safe_prepare_command(command)))
    };
    // Forced commands come from node hydration and only install dependencies.
    // They must not queue behind compilers in the machine build-slot pool.
    // With the launcher installed, each compiler that a command starts takes its own slot.
    // A slot held here would then make those compilers wait for this very command.
    let _slot = if forced || super::budget::compilers_take_slots(root) {
        None
    } else {
        crate::build_budget::acquire_until(Instant::now() + timeout).map_err(|error| {
            format!(
                "{}, exit unavailable (not started); output tail: none; {error}",
                shown_step(0, &commands[0])
            )
        })?
    };
    let before = match forced_before {
        Some(before) => before,
        None => record_tracked_before(root)?,
    };
    // Always reconcile tracked output, even after a failed command or a detected
    // missing tool. Those paths can still have run an earlier install command.
    let ran_install = commands
        .iter()
        .any(|command| command.contains(" install ") || command.contains("npm ci"));
    let result = (|| {
        let mut facts = Vec::new();
        let mut build_failure = None;
        let mut queue = commands.into_iter().enumerate();
        while let Some((index, command)) = queue.next() {
            let display_command = safe_prepare_command(&command);
            let name = step_name(index, &command);
            if copied && explicit && prepare_unsettled::is_same_install(root, &command) {
                facts.push(format!(
                    "{} left out, because the same install had just failed",
                    shown_step(index, &command)
                ));
                continue;
            }
            // Waiting for a machine slot and earlier successful steps must not
            // consume this command's execution budget.
            let start = Instant::now();
            let deadline = start + timeout;
            let output = marker.with_extension("log");
            let file = std::fs::File::create(&output).map_err(|e| e.to_string())?;
            let launch_error = |e| {
                format!(
                    "{}, exit unavailable; output tail: none; {e}",
                    shown_step(index, &command)
                )
            };
            let mut cmd = prepare_shell::command(root, &command, path).map_err(launch_error)?;
            cmd.envs(ck_prefrontal_harness::executor::HOOK_INSTALLER_ENV)
                .stdout(file.try_clone().map_err(|e| e.to_string())?)
                .stderr(file);
            // mise refuses to run a tool shim under a config file it has not been told to
            // trust, and a fresh worktree's `mise.toml` is a new, untrusted path even when
            // the primary checkout's copy is trusted. Trust this worktree for the prepare
            // commands only, keeping any paths the operator already trusts.
            let mut trusted = root.to_string_lossy().into_owned();
            if let Ok(existing) = std::env::var("MISE_TRUSTED_CONFIG_PATHS") {
                if !existing.is_empty() {
                    trusted = format!("{existing}:{trusted}");
                }
            }
            cmd.env("MISE_TRUSTED_CONFIG_PATHS", trusted);
            let child = cmd.spawn_tree().map_err(launch_error)?;
            let (status, timed_out) =
                prepare_shell::wait(child, deadline).map_err(|e| e.to_string())?;
            let elapsed = start.elapsed().as_secs_f64();
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] worktree prepare `{display_command}`: {status} ({elapsed:.1} s)"
            );
            #[cfg(test)]
            if forced && std::env::var_os("PREFRONTAL_HYDRATION_MEASURE_ROOT").is_some() {
                let bytes = std::fs::read(&output).unwrap_or_default();
                println!("REAL_INSTALL_OUTPUT {}", String::from_utf8_lossy(&bytes));
            }
            if !status.success() || timed_out {
                // Detected commands are a convenience: when the package manager itself
                // is not installed (the shell's "command not found" exit), launch the
                // worker without preparation and say so, rather than refusing every
                // launch in the repository. An operator-configured command still refuses.
                let tool = command
                    .split_whitespace()
                    .find(|word| !word.contains('='))
                    .unwrap_or("");
                let tool_path = path
                    .map(OsString::from)
                    .or_else(|| std::env::var_os("PATH"))
                    .unwrap_or_else(|| OsString::from("/usr/bin:/bin"));
                let tool_exists = std::env::split_paths(&tool_path)
                    .any(|directory| is_shell_tool(&root.join(directory).join(tool)));
                if !explicit && status.code() == Some(127) && !timed_out && !tool_exists {
                    let _ = std::fs::remove_file(&output);
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] worktree prepare skipped: `{tool}` not found on PATH"
                    );
                    return Ok((format!(
                    "Worktree not prepared: `{tool}` was not found on core's PATH, so `{command}` did not run; install dependencies yourself before running gates"
                ), None));
                }
                let log = prepare_log::FailureLog::read(&output).unwrap_or_default();
                // A failed build leaves the installed dependencies and the checkout
                // usable; the worker can repair it, so the launch goes on with a notice.
                // Later commands may depend on the build, so they do not run.
                let is_build = is_build_command(&command);
                if tolerate_build_failure && (is_build || unsettled) {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] worktree prepare build `{display_command}` failed; launching with a notice"
                    );
                    let header = prepare_error_header(
                        &command,
                        name.as_deref(),
                        status,
                        timed_out,
                        elapsed,
                        &output,
                    );
                    let not_run: Vec<String> = queue
                        .by_ref()
                        .map(|(index, command)| {
                            step_name(index, &command)
                                .unwrap_or_else(|| format!("`{}`", safe_prepare_command(&command)))
                        })
                        .collect();
                    build_failure = Some(build_failure_notice(
                        &header, &facts, &not_run, &log, is_build,
                    ));
                    break;
                }
                let mut error = format_prepare_error(
                    &command,
                    name.as_deref(),
                    status,
                    timed_out,
                    elapsed,
                    &output,
                    &log,
                );
                if !explicit {
                    error.push_str(DETECTED_COMMAND_FAILED_HINT);
                }
                return Err(error);
            }
            let _ = std::fs::remove_file(&output);
            facts.push(match name {
                Some(name) => format!("{name} finished"),
                None => format!("{command} ok ({elapsed:.1} s, exit 0)"),
            });
        }
        // A completed install is not a crash-partial hydration. Preserve its dependency
        // tree if a pooled slot is hydrated again when transferred to a worker.
        if root.join("node_modules").is_dir() {
            std::fs::write(
                root.join("node_modules").join(super::HYDRATION_SENTINEL),
                "complete\n",
            )
            .map_err(|e| e.to_string())?;
        }
        Ok(match build_failure {
            Some((notice, record)) => (notice, Some(record)),
            None => (format!("Worktree prepared: {}", facts.join(", ")), None),
        })
    })();
    let restoration = restore_preparation_changes(root, &wt.branch, &before);
    let append_restoration = |fact: String| {
        if restoration.is_empty() {
            fact
        } else {
            format!("{fact}\n{}", restoration.join("\n"))
        }
    };
    let (fact, build_failure) = result
        .map(|(fact, build_failure)| (append_restoration(fact), build_failure))
        .map_err(append_restoration)?;
    // Neither a copy nor what a failed install left may become a source for other checkouts.
    if ran_install && !forced && !unsettled && root.join("node_modules").is_dir() {
        if let Err(error) = super::node_hydration::record_install(root) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] completed install has no reusable dependency receipt: {error}"
            );
        }
    }
    // A missing detected tool is a launchable skip, not a cached success; neither is a
    // failed build, which must run again on the next launch. The same holds for every
    // step on packages that aren't a finished install.
    if fact.starts_with("Worktree not prepared:") || build_failure.is_some() || unsettled {
        return Ok((fact, build_failure));
    }
    // Output built over tracked edits does not match the committed tree, so record no
    // fingerprint: a later run at that tree, clean or not, must build again. A checkout
    // dirty at the cache check already has no fingerprint; this also covers edits made
    // while preparation waited for a build slot.
    let fingerprint = fingerprint.filter(|_| before.status.is_empty());
    std::fs::write(
        marker,
        serde_json::to_vec(&serde_json::json!({
            "fingerprint": fingerprint, "fact": fact,
            "headBefore": before.head, "trackedStatusBefore": before.status,
        }))
        .map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    Ok((fact, None))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Package managers installed through npm are scripts: on Windows a shell script and a
    /// `.cmd` file of the same name, and no `.exe`.
    #[test]
    fn the_version_comes_from_the_package_manager_the_install_shell_finds() {
        const CHILD: &str = "PREFRONTAL_TEST_MANAGER_VERSION";
        const NAME: &str =
            "worktree::prepare::tests::the_version_comes_from_the_package_manager_the_install_shell_finds";
        if std::env::var_os(CHILD).is_some() {
            let root = std::env::current_dir().unwrap();
            let version = node_tool_version(&root, "fixture-manager").unwrap();
            assert_eq!(version.trim(), "11.0.0");
            let error = node_tool_version(&root, "absent-manager").unwrap_err();
            assert!(
                error.starts_with("worktree_node_manager_version_unavailable: absent-manager: ")
                    && error.contains("not found"),
                "{error}"
            );
            return;
        }
        let scratch = prefrontal_test_support::ScratchDir::new("manager-version");
        let script = scratch.path().join("fixture-manager");
        std::fs::write(&script, "#!/bin/sh\necho 11.0.0\n").unwrap();
        std::fs::write(
            scratch.path().join("fixture-manager.cmd"),
            "@echo 11.0.0\r\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let folder = prefrontal_process::strip_windows_verbatim_prefix(scratch.path()).into_owned();
        let path = std::env::var_os("PATH").unwrap_or_default();
        let path = std::env::join_paths(
            std::iter::once(folder.clone()).chain(std::env::split_paths(&path)),
        )
        .unwrap();
        let output =
            std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args(["--exact", NAME, "--nocapture"])
                .env(CHILD, "1")
                .env("PATH", path)
                .current_dir(folder)
                .output()
                .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    thread_local! {
        static TRACKED_STATUS_PHASES: std::cell::RefCell<Option<Vec<bool>>> = const { std::cell::RefCell::new(None) };
    }

    pub(super) fn record_status_scan(root: &Path) {
        TRACKED_STATUS_PHASES.with(|phases| {
            if let Some(phases) = phases.borrow_mut().as_mut() {
                phases.push(root.join("installer-ran").exists());
            }
        });
    }

    fn test_path(directory: Option<&Path>) -> String {
        #[cfg(unix)]
        let tool_dirs = [PathBuf::from("/usr/bin"), PathBuf::from("/bin")];
        #[cfg(windows)]
        let tool_dirs = [prefrontal_process::git_shells()
            .unwrap()
            .sh
            .parent()
            .unwrap()
            .join("../usr/bin")];
        std::env::join_paths(directory.into_iter().map(PathBuf::from).chain(tool_dirs))
            .unwrap()
            .into_string()
            .unwrap()
    }

    #[test]
    fn copy_status_records_keep_both_paths_and_the_following_entry() {
        for code in [b"C ", b" C"] {
            let mut status = code.to_vec();
            #[cfg(unix)]
            let name = b"original\n\xff";
            #[cfg(windows)]
            let name = "original-ø".as_bytes();
            status.extend_from_slice(b" copied name\0");
            status.extend_from_slice(name);
            status.extend_from_slice(b"\0 M next\0");
            #[cfg(unix)]
            let expected = {
                use std::os::unix::ffi::OsStringExt;
                OsString::from_vec(name.to_vec())
            };
            #[cfg(windows)]
            let expected = OsString::from("original-ø");
            assert_eq!(
                tracked_entries(&status).unwrap(),
                vec![
                    (*code, vec![OsString::from("copied name"), expected],),
                    (*b" M", vec![OsString::from("next")]),
                ],
            );
            assert_eq!(
                tracked_entries(&status[..status.iter().position(|b| *b == 0).unwrap() + 1])
                    .unwrap_err(),
                "incomplete rename status",
            );
        }

        let entries =
            super::super::porcelain_z_entries("C  copied name\0original\nname\0 M next\0");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].code, "C ");
        assert_eq!(entries[0].paths, ["copied name", "original\nname"]);
        assert_eq!(entries[1].code, " M");
        assert_eq!(entries[1].paths, ["next"]);
    }

    fn fixture(name: &str) -> (PathBuf, super::super::TaskWorktree) {
        let root = prefrontal_test_support::scratch_root()
            .join(format!("prepare-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("packages/core")).unwrap();
        assert!(std::process::Command::new("git")
            .args(["init", "-q"])
            .arg(&root)
            .status()
            .unwrap()
            .success());
        std::fs::write(
            root.join("package.json"),
            r#"{"workspaces":["packages/*"],"scripts":{"build":"build"}}"#,
        )
        .unwrap();
        std::fs::write(root.join("bun.lock"), "lock").unwrap();
        std::fs::write(
            root.join("packages/core/package.json"),
            r#"{"name":"core","exports":"./dist/index.js"}"#,
        )
        .unwrap();
        fixture_commit(&root);
        let wt = super::super::TaskWorktree {
            path: root.to_string_lossy().into(),
            repo_root: root.to_string_lossy().into(),
            branch: "task".into(),
            base_sha: "base".into(),
            hydrated_paths: vec![],
            hydration_errors: vec![],
            launch_hydration_omissions: Vec::new(),
            hydration_pending: false,
            pending_create: false,
            project_id_hint: None,
            execution_binding: None,
            uncommitted_parent_entries: vec![],
            build_output_removed: None,
            checkout_sha: None,
            git_admin_id: None,
        };
        (root, wt)
    }

    fn fixture_commit(root: &Path) {
        prepare_git(root, ["add", "."]).unwrap();
        prepare_git(
            root,
            [
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "-qm",
                "fixture",
            ],
        )
        .unwrap();
    }

    #[test]
    fn preparation_environment_disables_hook_installers() {
        let (root, wt) = fixture("installer-env");
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec![
                "printf '%s/%s' \"$LEFTHOOK\" \"$HUSKY\" > installer-env".into(),
            ]),
            ..Default::default()
        };
        run(&wt, &cfg).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("installer-env")).unwrap(),
            "0/0"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn preparation_restores_regenerated_tracked_files_and_names_them_once() {
        let (root, wt) = fixture("tracked-output");
        for path in [
            "sidebar-state.ts",
            "deleted.ts",
            "literal[1].ts",
            "literal1.ts",
        ] {
            std::fs::write(root.join(path), "committed\n").unwrap();
        }
        std::fs::write(root.join("setup.sh"), "printf regenerated > sidebar-state.ts; printf regenerated > 'literal[1].ts'; rm deleted.ts; git add sidebar-state.ts deleted.ts").unwrap();
        fixture_commit(&root);
        let head = prepare_git(&root, ["rev-parse", "HEAD"]).unwrap();
        assert!(tracked_status(&root).unwrap().is_empty());
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec!["sh setup.sh".into()]),
            ..Default::default()
        };
        let brief = run(&wt, &cfg).unwrap();
        for path in [
            "sidebar-state.ts",
            "deleted.ts",
            "literal[1].ts",
            "literal1.ts",
        ] {
            assert_eq!(
                std::fs::read_to_string(root.join(path)).unwrap(),
                "committed\n",
                "{path}"
            );
        }
        assert!(tracked_status(&root).unwrap().is_empty());
        assert!(brief.ends_with("Preparation left changes in these tracked files, and they were put back: deleted.ts, literal[1].ts, sidebar-state.ts. The changed versions are kept in Git at refs/alfonso/preparation/task."), "{brief}");
        for path in ["sidebar-state.ts", "deleted.ts", "literal[1].ts"] {
            assert_eq!(brief.matches(path).count(), 1, "{brief}");
        }
        assert!(!brief.contains("literal1.ts"), "{brief}");
        let record: serde_json::Value =
            serde_json::from_slice(&std::fs::read(marker(&root).unwrap()).unwrap()).unwrap();
        assert_eq!(
            record["headBefore"],
            String::from_utf8(head).unwrap().trim()
        );
        assert_eq!(record["trackedStatusBefore"], serde_json::json!([]));
        let cached = run(&wt, &cfg).unwrap();
        assert_eq!(cached.matches("sidebar-state.ts").count(), 1, "{cached}");
        std::fs::remove_dir_all(root).unwrap();
    }

    fn kept_versions(root: &Path, reference: &str) -> String {
        let refs = prepare_git(root, ["for-each-ref", "--format=%(refname)", reference]).unwrap();
        String::from_utf8(refs).unwrap()
    }

    /// Setup can't tell a generated file from one that a person saved while it ran.
    #[test]
    fn changed_versions_are_kept_until_the_branch_goes() {
        const KEPT: &str = "refs/alfonso/preparation/task";
        let (root, wt) = fixture("kept-changes");
        std::fs::write(root.join("source.ts"), "committed\n").unwrap();
        fixture_commit(&root);
        prepare_git(&root, ["branch", "task"]).unwrap();
        let head = prepare_git(&root, ["rev-parse", "HEAD"]).unwrap();
        let show = |version: &str| prepare_git(&root, ["show", version]).unwrap();
        for command in [
            "printf staged > source.ts; git add source.ts; printf 'saved \\377' > source.ts",
            "printf later > source.ts",
        ] {
            let cfg = super::super::WorktreesConfig {
                prepare: Some(vec![command.into()]),
                ..Default::default()
            };
            let brief = run(&wt, &cfg).unwrap();
            assert!(
                brief.ends_with(&format!("\nPreparation left changes in these tracked files, and they were put back: source.ts. The changed versions are kept in Git at {KEPT}.")),
                "{brief}"
            );
            assert_eq!(
                std::fs::read(root.join("source.ts")).unwrap(),
                b"committed\n"
            );
            assert!(tracked_status(&root).unwrap().is_empty());
        }
        assert_eq!(show(&format!("{KEPT}:source.ts")), b"later");
        assert_eq!(show(&format!("{KEPT}^3:source.ts")), b"saved \xff");
        assert_eq!(show(&format!("{KEPT}^3^2:source.ts")), b"staged");
        let base = format!("{KEPT}^3^1");
        assert_eq!(
            prepare_git(&root, ["rev-parse", base.as_str()]).unwrap(),
            head
        );

        super::super::removal::delete_branch(root.to_str().unwrap(), "task").unwrap();
        assert_eq!(kept_versions(&root, KEPT), "");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn nothing_is_put_back_when_the_changes_cannot_be_kept() {
        let (root, wt) = fixture("changes-not-kept");
        for path in ["folder.ts", "source.ts"] {
            std::fs::write(root.join(path), "committed\n").unwrap();
        }
        fixture_commit(&root);
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec![
                "printf saved > source.ts; rm folder.ts; mkdir folder.ts; printf new > folder.ts/file"
                    .into(),
            ]),
            ..Default::default()
        };
        let brief = run(&wt, &cfg).unwrap();
        assert!(
            brief.contains("prep-modified, not restored: source.ts (the changed version could not be kept: putting back folder.ts "),
            "{brief}"
        );
        assert!(!brief.contains("they were put back"), "{brief}");
        assert_eq!(
            std::fs::read_to_string(root.join("source.ts")).unwrap(),
            "saved"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("folder.ts/file")).unwrap(),
            "new"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_task_takes_over_what_the_preparation_of_its_checkout_kept() {
        let (root, mut wt) = fixture("kept-in-pool");
        std::fs::write(root.join("generated.ts"), "committed\n").unwrap();
        fixture_commit(&root);
        let repo = root.to_str().unwrap();
        let base = super::super::git(repo, &["rev-parse", "HEAD"]).unwrap();
        let slot = root.with_extension("slot");
        let _ = std::fs::remove_dir_all(&slot);
        let pool_branch = "alfonso/pool/kept";
        super::super::materialize_pool_worktree(repo, slot.to_str().unwrap(), pool_branch, &base)
            .unwrap();
        wt.path = slot.to_string_lossy().into();
        wt.base_sha = base.clone();
        wt.branch = pool_branch.into();
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec!["printf regenerated > generated.ts".into()]),
            ..Default::default()
        };
        assert!(run(&wt, &cfg)
            .unwrap()
            .ends_with("refs/alfonso/preparation/pool/kept."));
        wt.git_admin_id = Some(
            super::super::prepare_pool_worktree_for_task(
                repo,
                &wt.path,
                pool_branch,
                "alfonso/task/bg_kept-change-something",
                &base,
                &base,
            )
            .unwrap(),
        );
        wt.branch = "alfonso/task/bg_kept-change-something".into();
        let brief = run_for_launch(&wt, &cfg).unwrap().fact;
        assert!(brief.contains("(cached; "), "{brief}");
        assert!(
            brief.ends_with("generated.ts. The changed versions are kept in Git at refs/alfonso/preparation/bg_kept."),
            "{brief}"
        );
        assert_eq!(
            kept_versions(&root, "refs/alfonso/preparation/"),
            "refs/alfonso/preparation/bg_kept\n"
        );
        super::super::git(repo, &["worktree", "remove", "--force", &wt.path]).unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn preparation_preserves_files_dirty_before_setup() {
        let (root, wt) = fixture("dirty-before");
        for path in ["unstaged.ts", "staged.ts", "deleted.ts", "old.ts"] {
            std::fs::write(root.join(path), "committed\n").unwrap();
        }
        fixture_commit(&root);
        std::fs::write(root.join("unstaged.ts"), "authored\n").unwrap();
        std::fs::write(root.join("staged.ts"), "authored\n").unwrap();
        prepare_git(&root, ["add", "staged.ts"]).unwrap();
        std::fs::remove_file(root.join("deleted.ts")).unwrap();
        prepare_git(&root, ["mv", "old.ts", "renamed.ts"]).unwrap();
        std::fs::write(root.join("setup.sh"), "printf regenerated > unstaged.ts; printf regenerated > staged.ts; printf regenerated > deleted.ts; printf regenerated > old.ts; printf regenerated > renamed.ts").unwrap();
        let before = tracked_status(&root).unwrap();
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec!["sh setup.sh".into()]),
            ..Default::default()
        };
        let brief = run(&wt, &cfg).unwrap();
        for path in [
            "unstaged.ts",
            "staged.ts",
            "deleted.ts",
            "old.ts",
            "renamed.ts",
        ] {
            assert_eq!(
                std::fs::read_to_string(root.join(path)).unwrap(),
                "regenerated",
                "{path}"
            );
            assert!(!brief.contains(path), "{brief}");
        }
        // A staged authored version must remain staged, not be reset to HEAD.
        assert_eq!(
            prepare_git(&root, ["show", ":staged.ts"]).unwrap(),
            b"authored\n"
        );
        let record: serde_json::Value =
            serde_json::from_slice(&std::fs::read(marker(&root).unwrap()).unwrap()).unwrap();
        assert_eq!(record["trackedStatusBefore"], serde_json::json!(before));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn preparation_tracks_only_changed_paths_in_a_large_committed_tree() {
        let (root, wt) = fixture("large-tree");
        prepare_git(&root, ["config", "core.longpaths", "true"]).unwrap();
        let mut directory = root.clone();
        for _ in 0..3 {
            directory.push("d".repeat(180));
        }
        std::fs::create_dir_all(&directory).unwrap();
        // The old recursive HEAD listing exceeded the Git runner's 8 MiB cap
        // even though setup only needs to reconcile one generated file. Use
        // more entries rather than paths that exceed macOS's 1024-byte limit.
        for index in 0..12000 {
            std::fs::write(
                directory.join(format!("{index:05}-{}", "f".repeat(180))),
                "",
            )
            .unwrap();
        }
        std::fs::write(root.join("generated.ts"), "committed\n").unwrap();
        fixture_commit(&root);
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec![
                "printf regenerated > generated.ts; printf new > new.ts; git add new.ts; printf modified >> new.ts".into(),
            ]),
            ..Default::default()
        };
        let brief = run(&wt, &cfg).unwrap();
        assert!(brief.contains("generated.ts"), "{brief}");
        assert_eq!(
            std::fs::read_to_string(root.join("generated.ts")).unwrap(),
            "committed\n"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("new.ts")).unwrap(),
            "newmodified"
        );
        assert_eq!(prepare_git(&root, ["show", ":new.ts"]).unwrap(), b"new");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn preparation_restores_changed_paths_in_one_git_process() {
        let (root, _wt) = fixture("batched-restore");
        let names = ["generated.ts", "-literal[1] 雪.ts"];
        for path in names {
            std::fs::write(root.join(path), "committed\n").unwrap();
        }
        std::fs::write(root.join(".gitattributes"), "*.ts filter=restore-probe\n").unwrap();
        let log = root.join(".git/filter-parents");
        // A smudge filter's parent is the restoring Git process. Recording that
        // parent observes batching without depending on the command's spelling.
        prepare_git(
            &root,
            [
                "config",
                "filter.restore-probe.smudge",
                "echo $PPID >> .git/filter-parents; cat",
            ],
        )
        .unwrap();
        fixture_commit(&root);
        let before = record_tracked_before(&root).unwrap();
        for path in names {
            std::fs::write(root.join(path), "regenerated\n").unwrap();
        }
        let facts = restore_preparation_changes(&root, "task", &before);
        assert!(facts.is_empty(), "{facts:?}");
        for path in names {
            assert_eq!(
                std::fs::read_to_string(root.join(path)).unwrap(),
                "committed\n"
            );
        }
        let parents = std::fs::read_to_string(log).unwrap();
        assert_eq!(parents.lines().count(), names.len(), "{parents}");
        assert_eq!(
            parents.lines().collect::<BTreeSet<_>>().len(),
            1,
            "restoration must share a Git process: {parents}"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn preparation_leaves_untracked_build_output_alone() {
        let (root, wt) = fixture("untracked-output");
        std::fs::write(root.join("existing-output"), "existing\n").unwrap();
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec!["mkdir -p dist; printf generated > dist/output; printf staged > new-output; git add new-output; printf regenerated > new-output".into()]),
            ..Default::default()
        };
        let brief = run(&wt, &cfg).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("existing-output")).unwrap(),
            "existing\n"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("dist/output")).unwrap(),
            "generated"
        );
        // Even if setup stages new output, it was not a committed file before setup.
        assert_eq!(
            std::fs::read_to_string(root.join("new-output")).unwrap(),
            "regenerated"
        );
        assert_eq!(
            prepare_git(&root, ["show", ":new-output"]).unwrap(),
            b"staged"
        );
        assert!(!brief.contains("put back"), "{brief}");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn restore_failure_names_the_file_without_refusing_preparation() {
        let (root, wt) = fixture("restore-failure");
        std::fs::write(root.join("failed.ts"), "committed\n").unwrap();
        fixture_commit(&root);
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec![
                "printf regenerated > failed.ts; touch .git/index.lock".into(),
            ]),
            ..Default::default()
        };
        let brief = run(&wt, &cfg).unwrap();
        assert!(brief.starts_with("Worktree prepared:"), "{brief}");
        assert!(
            brief.contains("prep-modified, not restored: failed.ts (git exited"),
            "{brief}"
        );
        assert!(brief.contains("index.lock"), "{brief}");
        assert_eq!(
            std::fs::read_to_string(root.join("failed.ts")).unwrap(),
            "regenerated"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn failing_setup_still_restores_its_tracked_output() {
        let (root, wt) = fixture("restore-after-failure");
        std::fs::write(root.join("partial.ts"), "committed\n").unwrap();
        fixture_commit(&root);
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec!["printf partial > partial.ts; exit 42".into()]),
            ..Default::default()
        };
        let error = run(&wt, &cfg).unwrap_err();
        assert!(
            error.contains("setup command 1 (printf) failed with exit code 42"),
            "{error}"
        );
        assert!(
            error.contains("Preparation left changes in these tracked files"),
            "{error}"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("partial.ts")).unwrap(),
            "committed\n"
        );
        assert!(!marker(&root).unwrap().exists());
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn carried_checkout_skips_detected_installs_builds_and_configured_commands() {
        let (root, fresh) = fixture("carried-prepare");
        let mut carried = fresh.clone();
        carried.checkout_sha = Some(fresh.base_sha.clone());
        let build = "printf built > built";
        std::fs::write(
            root.join("package.json"),
            serde_json::json!({"workspaces":["packages/*"],"scripts":{"build":build}}).to_string(),
        )
        .unwrap();
        prefrontal_test_support::write_fake_tool(
            &root,
            "bun",
            format!("#!/bin/sh\ncase \"$*\" in\n 'run build') {build};;\n install\\ *) printf installed > installed;;\n --version) printf '1.4.2\\n';;\nesac\n"),
        )
        .unwrap();
        let path = test_path(Some(&root));
        let detected = super::super::WorktreesConfig::default();
        let configured = super::super::WorktreesConfig {
            prepare: Some(vec!["printf configured > configured".into()]),
            ..Default::default()
        };
        for cfg in [&detected, &configured] {
            let prepared = run_for_launch_with_path(&carried, cfg, Some(&path)).unwrap();
            assert_eq!(prepared.fact, CARRIED_CHECKOUT_FACT);
            assert!(prepared.build_failure.is_none());
            for marker in ["installed", "built", "configured"] {
                assert!(
                    !root.join(marker).exists(),
                    "{marker} ran on the carried checkout"
                );
            }
        }

        run_for_launch_with_path(&fresh, &detected, Some(&path)).unwrap();
        run_for_launch_with_path(&fresh, &configured, Some(&path)).unwrap();
        for marker in ["installed", "built", "configured"] {
            assert!(
                root.join(marker).exists(),
                "{marker} did not run on the chosen base"
            );
        }
    }

    #[test]
    fn unread_branch_skips_preparation_until_a_local_branch_contains_it() {
        use super::super::{TaskWorktree, WorktreesConfig};
        let (root, _) = fixture("unread-branch");
        prepare_git(&root, ["branch", "-M", "main"]).unwrap();
        let source = root.join("source");
        prepare_git(
            &root,
            [
                "worktree",
                "add",
                "-b",
                "alfonso/task/source",
                source.to_str().unwrap(),
                "main",
            ],
        )
        .unwrap();
        std::fs::write(
            source.join("package.json"),
            r#"{"workspaces":["packages/*"],"scripts":{"build":"printf unread > built"}}"#,
        )
        .unwrap();
        fixture_commit(&source);
        prefrontal_test_support::write_fake_tool(
            &root,
            "bun",
            "#!/bin/sh\ncase \"$*\" in 'run build') printf built > built;; esac\n",
        )
        .unwrap();
        let path = test_path(Some(&root));
        let cfg = WorktreesConfig::default();
        let checkout = |base: &str, branch: &str| {
            let path = root.join(branch.rsplit('/').next().unwrap());
            prepare_git(
                &root,
                [
                    "worktree",
                    "add",
                    "-b",
                    branch,
                    path.to_str().unwrap(),
                    base,
                ],
            )
            .unwrap();
            let sha = super::super::current_repo_head(path.to_str().unwrap()).unwrap();
            TaskWorktree::new(
                path.to_string_lossy().into(),
                branch.into(),
                sha,
                root.to_string_lossy().into(),
                false,
                false,
                Vec::new(),
            )
        };
        let unread = checkout("alfonso/task/source", "alfonso/task/reader");
        let read = |wt: &TaskWorktree| {
            run_for_launch_with_path(wt, &cfg.clone().for_preparation(wt), Some(&path)).unwrap()
        };
        assert_eq!(read(&unread).fact, UNREAD_BRANCH_FACT);
        assert!(!Path::new(&unread.path).join("built").exists());
        assert!(unread.checkout_sha.is_none());

        let untrusted_slot = checkout("alfonso/task/source", "alfonso/pool/untrusted");
        assert_eq!(read(&untrusted_slot).fact, UNREAD_BRANCH_FACT);
        prepare_git(&root, ["worktree", "remove", &untrusted_slot.path]).unwrap();
        prepare_git(&root, ["branch", "-D", &untrusted_slot.branch]).unwrap();

        let pool = checkout("main", "alfonso/pool/slot");
        assert_eq!(
            cfg.clone().for_preparation(&pool).preparation_policy,
            Some(PreparationPolicy::Run)
        );
        read(&pool);
        assert!(Path::new(&pool.path).join("built").is_file());

        prepare_git(
            &root,
            ["branch", "campaign/integration", "alfonso/task/source"],
        )
        .unwrap();
        read(&unread);
        assert!(Path::new(&unread.path).join("built").is_file());
    }

    #[test]
    fn shallow_checkout_prepares_trusted_tips_but_not_a_worker_only_commit() {
        let (origin, mut wt) = fixture("shallow-prepare");
        prepare_git(&origin, ["branch", "-M", "main"]).unwrap();
        std::fs::write(origin.join(".gitignore"), "/prepared\n").unwrap();
        fixture_commit(&origin);
        let primary = origin.join("primary");
        let url = reqwest::Url::from_file_path(&origin).unwrap();
        prepare_git(&origin, ["clone", "--depth", "1", url.as_str(), "primary"]).unwrap();
        assert!(primary.join(".git/shallow").is_file());

        let worker = origin.join("worker");
        prepare_git(
            &primary,
            [
                "worktree",
                "add",
                "-b",
                "alfonso/task/worker",
                worker.to_str().unwrap(),
                "HEAD",
            ],
        )
        .unwrap();
        wt.path = worker.to_string_lossy().into_owned();
        wt.repo_root = primary.to_string_lossy().into_owned();
        wt.branch = "alfonso/task/worker".into();
        let base = prepare_git(&primary, ["rev-parse", "HEAD"]).unwrap();
        wt.base_sha = String::from_utf8(base).unwrap().trim().into();
        let view = serde_json::json!({"worktrees": {"prepare": ["printf ready > prepared"]}});
        let launch = || {
            let config = super::super::WorktreesConfig::default()
                .for_preparation_with_view(&wt, Some(&view));
            run_for_launch_with_path(&wt, &config, None).unwrap()
        };

        launch();
        let marker = worker.join("prepared");
        assert!(marker.is_file());
        std::fs::remove_file(&marker).unwrap();
        std::fs::write(worker.join("worker-only"), "not read").unwrap();
        fixture_commit(&worker);
        assert_eq!(launch().fact, UNREAD_BRANCH_FACT);
        assert!(!marker.exists());

        prepare_git(&primary, ["branch", "reviewed", &wt.branch]).unwrap();
        launch();
        assert!(marker.is_file());
    }

    #[test]
    fn bun_workspace_prepare_runs_install_then_build_and_caches_pool_slot() {
        let (root, wt) = fixture("bun");
        let detected = commands(&root, &inputs(&root, InputRoot::Task).unwrap()).unwrap();
        assert_eq!(detected, ["bun install --frozen-lockfile", "bun run build"]);
        // A local Bun script records commands without downloads; only the child's PATH changes.
        prefrontal_test_support::write_fake_tool(
            &root,
            "bun",
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> trace\n",
        )
        .unwrap();
        let cfg = super::super::WorktreesConfig::default();
        let path = test_path(Some(&root));
        let prepare = || run_with_path(&wt, &cfg, Some(&path));
        let fact = prepare().unwrap();
        assert!(fact.starts_with("Worktree prepared:"));
        assert!(fact.contains("bun install --frozen-lockfile --ignore-scripts ok"));
        assert!(fact.contains("bun run build ok"));
        assert_eq!(
            std::fs::read_to_string(root.join("trace")).unwrap(),
            "install --frozen-lockfile --ignore-scripts\nrun build\n"
        );
        assert!(prepare().unwrap().contains("cached"));
        assert_eq!(
            std::fs::read_to_string(root.join("trace"))
                .unwrap()
                .lines()
                .count(),
            2
        );
        std::fs::write(root.join("bun.lock"), "new lock").unwrap();
        assert!(!prepare().unwrap().contains("cached"));
        assert_eq!(
            std::fs::read_to_string(root.join("trace"))
                .unwrap()
                .lines()
                .count(),
            4
        );
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn a_dependency_on_a_sibling_checkout_skips_the_detected_install() {
        let (root, wt) = fixture("sibling-dependency");
        // cortexkit-e2e depends on `file:../subconscious/clients/subc-client`: from a
        // worktree that path does not exist, so `bun install` would fail every launch.
        std::fs::write(
            root.join("packages/core/package.json"),
            r#"{"name":"core","exports":"./dist/index.js","dependencies":{"@cortexkit/subc-client":"file:../../../subconscious/clients/subc-client"}}"#,
        )
        .unwrap();
        prefrontal_test_support::write_fake_tool(
            &root,
            "bun",
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> trace\nexit 1\n",
        )
        .unwrap();
        let path = test_path(Some(&root));
        let cfg = super::super::WorktreesConfig::default();
        let fact = run_with_path(&wt, &cfg, Some(&path)).unwrap();
        assert!(fact.starts_with("Worktree not prepared:"), "{fact}");
        assert!(fact.contains("`@cortexkit/subc-client`"), "{fact}");
        assert!(!root.join("trace").exists(), "no install ran");
        // A `file:` path that stays inside the repository still installs normally.
        std::fs::write(
            root.join("packages/core/package.json"),
            r#"{"name":"core","exports":"./dist/index.js","dependencies":{"shared":"file:../shared"}}"#,
        )
        .unwrap();
        assert!(run_with_path(&wt, &cfg, Some(&path)).is_err());
        assert!(root.join("trace").exists(), "the install ran");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn detected_install_runs_when_node_sibling_target_exists() {
        for protocol in ["file", "link"] {
            let scratch = prefrontal_test_support::ScratchDir::new("prepare-node-sibling");
            let primary = scratch.path().join("primary");
            let sibling = scratch.path().join("sib/client");
            let tools = scratch.path().join("tools");
            for directory in [&primary, &sibling, &tools] {
                std::fs::create_dir_all(directory).unwrap();
            }
            prepare_git(&primary, ["init", "-q", "-b", "main"]).unwrap();
            std::fs::write(
                primary.join("package.json"),
                format!(r#"{{"dependencies":{{"client":"{protocol}:../sib/client"}}}}"#),
            )
            .unwrap();
            std::fs::write(primary.join("bun.lock"), "locked sibling graph\n").unwrap();
            std::fs::write(primary.join(".gitignore"), "node_modules/\ntrace\n").unwrap();
            std::fs::write(sibling.join("package.json"), r#"{"name":"client"}"#).unwrap();
            fixture_commit(&primary);
            prefrontal_test_support::write_fake_tool(&tools, "bun", "#!/bin/sh\nif test \"$1\" = --version; then echo 1.4.2; exit 0; fi\ntest \"$*\" = 'install --frozen-lockfile --ignore-scripts' || exit 21\ntest -f ../sib/client/package.json || exit 22\necho \"$*\" >> trace\nmkdir -p node_modules\ncp ../sib/client/package.json node_modules/client.json\n").unwrap();
            let config = super::super::WorktreesConfig {
                root: Some(
                    scratch
                        .path()
                        .join("workers")
                        .to_string_lossy()
                        .into_owned(),
                ),
                ..Default::default()
            };
            let wt = super::super::create_task_worktree(
                &config,
                "bg_prepare_sibling",
                "prepare sibling",
                &primary.to_string_lossy(),
            )
            .unwrap()
            .unwrap();
            let root = Path::new(&wt.path);
            let link = root.parent().unwrap().join("sib");
            prefrontal_test_support::remove_fixture_dir_symlink(&link).unwrap();
            let path = test_path(Some(&tools));
            let fact = run_with_path(&wt, &config, Some(&path)).unwrap();
            assert!(
                fact.starts_with(
                    "Worktree prepared: bun install --frozen-lockfile --ignore-scripts ok"
                ),
                "{fact}"
            );
            assert_eq!(
                std::fs::read_to_string(root.join("trace")).unwrap(),
                "install --frozen-lockfile --ignore-scripts\n"
            );
            assert_eq!(
                link.canonicalize().unwrap(),
                scratch.path().join("sib").canonicalize().unwrap()
            );
            prepare_git(&primary, ["worktree", "remove", "--force", &wt.path]).unwrap();
        }
    }

    #[test]
    fn pool_prepare_survives_task_checkout_without_reinstalling() {
        let (root, mut wt) = fixture("pool-transfer");
        std::fs::write(root.join(".gitignore"), "node_modules/\ndist/\n").unwrap();
        super::super::git(root.to_str().unwrap(), &["add", "."]).unwrap();
        super::super::git(
            root.to_str().unwrap(),
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "-qm",
                "fixture",
            ],
        )
        .unwrap();
        let base = super::super::git(root.to_str().unwrap(), &["rev-parse", "HEAD"]).unwrap();
        let slot = root.with_extension("slot");
        let _ = std::fs::remove_dir_all(&slot);
        super::super::materialize_pool_worktree(
            root.to_str().unwrap(),
            slot.to_str().unwrap(),
            "alfonso/pool/prepare",
            &base,
        )
        .unwrap();
        wt.path = slot.to_string_lossy().into();
        wt.base_sha = base.clone();
        wt.branch = "alfonso/pool/prepare".into();
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec![
                "mkdir -p node_modules dist; echo install >> node_modules/trace; touch dist/built"
                    .into(),
            ]),
            ..Default::default()
        };
        run(&wt, &cfg).unwrap();
        super::super::materialize_pool_worktree(
            root.to_str().unwrap(),
            &wt.path,
            "alfonso/pool/prepare",
            &base,
        )
        .unwrap();
        assert!(run(&wt, &cfg).unwrap().contains("cached"));
        super::super::restore_pool_worktree(
            root.to_str().unwrap(),
            &wt.path,
            "alfonso/pool/prepare",
            &base,
        )
        .unwrap();
        assert!(run(&wt, &cfg).unwrap().contains("cached"));
        wt.git_admin_id = Some(
            super::super::prepare_pool_worktree_for_task(
                root.to_str().unwrap(),
                &wt.path,
                "alfonso/pool/prepare",
                "alfonso/task/prepared",
                &base,
                &base,
            )
            .unwrap(),
        );
        wt.branch = "alfonso/task/prepared".into();
        assert!(run(&wt, &cfg).unwrap().contains("cached"));
        assert_eq!(
            std::fs::read_to_string(slot.join("node_modules/trace")).unwrap(),
            "install\n"
        );
        assert!(slot.join("dist/built").exists());
        super::super::git(
            root.to_str().unwrap(),
            &["worktree", "remove", "--force", slot.to_str().unwrap()],
        )
        .unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn pool_slot_adopted_at_a_source_only_change_rebuilds_its_output() {
        let (root, mut wt) = fixture("pool-source-change");
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(root.join(".gitignore"), "node_modules/\ndist/\n").unwrap();
        std::fs::write(root.join("src/a.txt"), "a at pool base\n").unwrap();
        std::fs::write(root.join("src/b.txt"), "b at pool base\n").unwrap();
        fixture_commit(&root);
        let repo = root.to_str().unwrap();
        let pool_base = super::super::git(repo, &["rev-parse", "HEAD"]).unwrap();
        let slot = root.with_extension("slot");
        let _ = std::fs::remove_dir_all(&slot);
        super::super::materialize_pool_worktree(
            repo,
            slot.to_str().unwrap(),
            "alfonso/pool/source",
            &pool_base,
        )
        .unwrap();
        wt.path = slot.to_string_lossy().into();
        wt.base_sha = pool_base.clone();
        wt.branch = "alfonso/pool/source".into();
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec![
                "mkdir -p node_modules dist; echo build >> node_modules/trace; cp src/*.txt dist/"
                    .into(),
            ]),
            ..Default::default()
        };
        assert!(!run(&wt, &cfg).unwrap().contains("cached"));
        assert_eq!(
            std::fs::read_to_string(slot.join("dist/a.txt")).unwrap(),
            "a at pool base\n"
        );
        // The task's base changes only source files the build reads; every manifest and
        // the prepare commands stay the same.
        std::fs::write(root.join("src/a.txt"), "a at task base\n").unwrap();
        std::fs::remove_file(root.join("src/b.txt")).unwrap();
        fixture_commit(&root);
        let task_base = super::super::git(repo, &["rev-parse", "HEAD"]).unwrap();
        wt.git_admin_id = Some(
            super::super::prepare_pool_worktree_for_task(
                repo,
                &wt.path,
                "alfonso/pool/source",
                "alfonso/task/source",
                &pool_base,
                &task_base,
            )
            .unwrap(),
        );
        wt.branch = "alfonso/task/source".into();
        wt.base_sha = task_base;
        let fact = run(&wt, &cfg).unwrap();
        assert!(!fact.contains("cached"), "{fact}");
        assert_eq!(
            std::fs::read_to_string(slot.join("dist/a.txt")).unwrap(),
            "a at task base\n"
        );
        // Output for a source file the task's tree no longer has must not survive.
        assert!(!slot.join("dist/b.txt").exists());
        assert_eq!(
            std::fs::read_to_string(slot.join("node_modules/trace")).unwrap(),
            "build\nbuild\n"
        );
        super::super::git(
            repo,
            &["worktree", "remove", "--force", slot.to_str().unwrap()],
        )
        .unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn tracked_edits_never_reuse_or_record_a_cached_preparation() {
        let (root, wt) = fixture("dirty-cache");
        std::fs::write(root.join("source.ts"), "committed\n").unwrap();
        fixture_commit(&root);
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec!["echo build >> trace".into()]),
            ..Default::default()
        };
        let prepare = || run(&wt, &cfg).unwrap();
        assert!(!prepare().contains("cached"));
        assert!(prepare().contains("cached"));
        std::fs::write(root.join("source.ts"), "edited\n").unwrap();
        assert!(!prepare().contains("cached"));
        assert!(!prepare().contains("cached"));
        // Output built over the edit does not match the committed tree either.
        std::fs::write(root.join("source.ts"), "committed\n").unwrap();
        assert!(!prepare().contains("cached"));
        assert!(prepare().contains("cached"));
        assert_eq!(
            std::fs::read_to_string(root.join("trace"))
                .unwrap()
                .lines()
                .count(),
            4
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    // This pins the Unix colon-separated PATH and home-directory layout.
    #[cfg(unix)]
    #[test]
    fn prepare_path_appends_existing_user_tool_dirs_after_core_path() {
        let home = prefrontal_test_support::scratch_root()
            .join(format!("prepare-home-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(home.join(".bun/bin")).unwrap();
        let path = prepare_path(
            Some("/usr/bin:/bin".into()),
            Some(home.clone().into_os_string()),
        )
        .unwrap();
        let bun = format!("{}/.bun/bin", home.display());
        let entries: Vec<&str> = path.split(':').collect();
        assert_eq!(&entries[..2], ["/usr/bin", "/bin"]);
        assert!(entries.contains(&bun.as_str()), "{path}");
        // A directory that does not exist is never added.
        assert!(!path.contains(".volta/bin"), "{path}");
        std::fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn prepare_commands_trust_the_worktree_mise_config() {
        let (root, wt) = fixture("mise-trust");
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec![
                "printf '%s' \"$MISE_TRUSTED_CONFIG_PATHS\" > trusted".into()
            ]),
            ..Default::default()
        };
        run_with_path(&wt, &cfg, Some(&test_path(None))).unwrap();
        let trusted = std::fs::read_to_string(root.join("trusted")).unwrap();
        assert!(
            trusted.ends_with(root.to_string_lossy().as_ref()),
            "{trusted}"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn detected_command_whose_tool_is_missing_skips_instead_of_refusing() {
        let (root, wt) = fixture("no-bun");
        let cfg = super::super::WorktreesConfig::default();
        // A PATH with no `bun` on it: the shell exits 127 on the detected install.
        let fact = run_with_path(&wt, &cfg, Some(&test_path(None))).unwrap();
        assert!(
            fact.starts_with("Worktree not prepared: `bun` was not found"),
            "{fact}"
        );
        assert!(!marker(&root).unwrap().exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn configured_command_whose_tool_is_missing_still_refuses() {
        let (root, wt) = fixture("no-tool-configured");
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec!["definitely-not-a-real-tool-ck install".into()]),
            ..Default::default()
        };
        let error = run_with_path(&wt, &cfg, Some(&test_path(None))).unwrap_err();
        assert!(error.contains("exit code 127"), "{error}");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn detected_existing_tool_exit_127_reports_the_failed_step_and_restores_output() {
        let (root, wt) = fixture("existing-tool-127");
        std::fs::write(root.join("generated.ts"), "committed\n").unwrap();
        fixture_commit(&root);
        let bin = root.join("bin");
        std::fs::create_dir(&bin).unwrap();
        prefrontal_test_support::write_fake_tool(&bin, "bun", "#!/bin/sh\nprintf regenerated > generated.ts\necho 'nested installer helper missing' >&2\nexit 127\n").unwrap();
        let path = test_path(Some(&bin));
        let error = run_for_launch_with_path(&wt, &Default::default(), Some(&path)).unwrap_err();
        assert!(
            error.contains("command `bun install --frozen-lockfile --ignore-scripts`"),
            "{error}"
        );
        assert!(error.contains("exit 127"), "{error}");
        assert!(error.contains("nested installer helper missing"), "{error}");
        assert!(error.contains(DETECTED_COMMAND_FAILED_HINT), "{error}");
        assert!(
            error.contains("Preparation left changes in these tracked files"),
            "{error}"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("generated.ts")).unwrap(),
            "committed\n"
        );
        assert!(!marker(&root).unwrap().exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn forced_node_install_scans_once_before_and_once_after() {
        let (root, wt) = fixture("forced-install-status");
        let generated = root.join("generated.ts");
        let worker_file = root.join("worker.ts");
        std::fs::write(&generated, "committed\n").unwrap();
        std::fs::write(&worker_file, "committed\n").unwrap();
        fixture_commit(&root);
        let head = prepare_git(&root, ["rev-parse", "HEAD"]).unwrap();
        let bin = root.join("bin");
        std::fs::create_dir(&bin).unwrap();
        prefrontal_test_support::write_fake_tool(&bin, "bun", "#!/bin/sh\nexit 0\n").unwrap();

        for dirty in [false, true] {
            if dirty {
                std::fs::write(&worker_file, "worker edit\n").unwrap();
            }
            TRACKED_STATUS_PHASES.with(|phases| phases.replace(Some(Vec::new())));
            let result = run_inner_with_commands(
                &wt,
                &Default::default(),
                Some(&test_path(Some(&bin))),
                Some(vec![
                    "bun install --frozen-lockfile && printf regenerated > generated.ts && touch installer-ran"
                        .into(),
                ]),
                false,
                TIMEOUT,
            );
            let phases = TRACKED_STATUS_PHASES.with(|phases| phases.take().unwrap());
            let (fact, failure) = result.unwrap();
            assert_eq!(phases, [false, true], "dirty checkout: {dirty}");
            assert!(failure.is_none());
            assert!(fact.contains("Preparation left changes in these tracked files"));
            assert_eq!(std::fs::read_to_string(&generated).unwrap(), "committed\n");
            assert_eq!(
                std::fs::read_to_string(&worker_file).unwrap(),
                if dirty {
                    "worker edit\n"
                } else {
                    "committed\n"
                }
            );
            let record: serde_json::Value =
                serde_json::from_slice(&std::fs::read(marker(&root).unwrap()).unwrap()).unwrap();
            assert_eq!(
                record["headBefore"],
                std::str::from_utf8(&head).unwrap().trim()
            );
            assert_eq!(record["fingerprint"].is_string(), !dirty);
            let status = if dirty {
                b" M worker.ts\0".as_slice()
            } else {
                &[]
            };
            assert_eq!(record["trackedStatusBefore"], serde_json::json!(status));
            std::fs::remove_file(root.join("installer-ran")).unwrap();
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn node_hydration_install_runs_with_every_compile_slot_held() {
        let (root, wt) = fixture("hydration-without-compile-slot");
        let _settings = crate::core_config::applied::fixtures::scoped_user(
            serde_json::json!({"workers":{"build_jobs":1}}),
        );
        let held = crate::build_budget::acquire_until(Instant::now() + Duration::from_secs(2))
            .unwrap()
            .expect("the configured slot is held");
        let result = run_inner_with_commands(
            &wt,
            &Default::default(),
            None,
            Some(vec!["printf installed > install-output".into()]),
            false,
            Duration::from_millis(250),
        );
        drop(held);
        let (fact, failure) = result.unwrap();
        assert!(failure.is_none(), "{fact}");
        assert_eq!(
            std::fs::read_to_string(root.join("install-output")).unwrap(),
            "installed"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn preparation_gives_each_step_a_full_budget_after_waiting_for_a_slot() {
        let (root, wt) = fixture("independent-deadlines");
        let _settings = crate::core_config::applied::fixtures::scoped_user(
            serde_json::json!({"workers":{"build_jobs":1}}),
        );
        let held = crate::build_budget::acquire_until(Instant::now() + Duration::from_secs(2))
            .unwrap()
            .expect("the configured slot is held");
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(1200));
            drop(held);
        });
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec![
                "sleep 1.2; printf first > first-output".into(),
                "sleep 1.2; printf second > second-output".into(),
            ]),
            ..Default::default()
        };
        let result = run_inner_with_commands(&wt, &cfg, None, None, false, Duration::from_secs(2));
        release.join().unwrap();
        let (fact, failure) = result.unwrap();
        assert!(failure.is_none(), "{fact}");
        assert!(fact.starts_with("Worktree prepared:"), "{fact}");
        assert_eq!(
            std::fs::read_to_string(root.join("first-output")).unwrap(),
            "first"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("second-output")).unwrap(),
            "second"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cargo_steps_get_the_only_compile_slot_and_still_wait_for_it() {
        // A step doesn't get these from the service. A build server keeps its toolchains
        // in a folder of its own.
        let toolchain: String = ["RUSTUP_HOME", "RUSTUP_TOOLCHAIN"]
            .iter()
            .filter_map(|name| Some(format!("{name}='{}' ", std::env::var(name).ok()?)))
            .collect();
        let cargo = format!("{toolchain}cargo check --offline");
        // These variables would replace the installed launcher for Cargo.
        for name in [
            "RUSTC_WRAPPER",
            "CARGO_BUILD_RUSTC_WRAPPER",
            "CARGO_TARGET_DIR",
            "CARGO_BUILD_TARGET_DIR",
        ] {
            std::env::remove_var(name);
        }
        let scratch = prefrontal_test_support::ScratchDir::new("prepare-cargo-slot");
        let (root, _) = fixture("cargo-slot-source");
        std::fs::create_dir(root.join("src")).unwrap();
        std::fs::write(root.join("src/lib.rs"), "pub fn probe() {}\n").unwrap();
        std::fs::write(
            root.join("Cargo.toml"),
            "[package]\nname = \"slot-probe\"\nversion = \"0.0.0\"\nedition = \"2021\"\n[workspace]\n",
        )
        .unwrap();
        fixture_commit(&root);
        let repo = root.canonicalize().unwrap();
        let worktrees = scratch.path().join("worktrees");
        let parent = worktrees.join(super::super::sha256_hex16(repo.to_str().unwrap()));
        std::fs::create_dir_all(&parent).unwrap();
        let checkout = parent.join("task");
        assert!(std::process::Command::new("git")
            .current_dir(&repo)
            .args(["worktree", "add", "-q", "-b", "task"])
            .arg(&checkout)
            .status()
            .unwrap()
            .success());
        let wt = super::super::TaskWorktree::new(
            checkout.to_str().unwrap().into(),
            "task".into(),
            super::super::git(repo.to_str().unwrap(), &["rev-parse", "HEAD"]).unwrap(),
            repo.to_str().unwrap().into(),
            false,
            false,
            Vec::new(),
        );
        let _settings = crate::core_config::applied::fixtures::scoped_user(
            serde_json::json!({"workers":{"build_jobs":1}}),
        );
        let cfg = super::super::WorktreesConfig {
            root: Some(worktrees.to_str().unwrap().into()),
            prepare: Some(vec![cargo]),
            ..Default::default()
        };
        super::super::ensure_worktree_build_budget(&wt, &cfg).unwrap();

        let held = crate::build_budget::acquire_until(Instant::now() + Duration::from_secs(2))
            .unwrap()
            .expect("the configured slot is held");
        let error = run_inner_with_commands(&wt, &cfg, None, None, false, Duration::from_secs(3))
            .unwrap_err();
        drop(held);
        assert!(
            error.contains("timeout true"),
            "the compiler must wait for a slot that another build holds: {error}"
        );

        let (fact, failure) =
            run_inner_with_commands(&wt, &cfg, None, None, false, Duration::from_secs(90)).unwrap();
        assert!(failure.is_none(), "{fact}");
        assert!(fact.contains("setup command 1 (cargo) finished"), "{fact}");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Nothing ever writes to the pipe, so following the link would wait forever, and no time
    /// limit has started yet when the configuration is read.
    #[cfg(unix)] // Named pipes in the file system are a Unix feature.
    #[test]
    fn a_step_without_cargo_runs_beside_a_cargo_config_that_cannot_be_read() {
        use std::os::unix::ffi::OsStrExt;
        for name in ["RUSTC_WRAPPER", "CARGO_BUILD_RUSTC_WRAPPER"] {
            std::env::remove_var(name);
        }
        let (root, wt) = fixture("unreadable-cargo-config");
        let cargo = root.join(".cargo");
        std::fs::create_dir(&cargo).unwrap();
        let pipe = root.join("pipe");
        let path = std::ffi::CString::new(pipe.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
        std::os::unix::fs::symlink(&pipe, cargo.join("config")).unwrap();
        std::fs::File::create(cargo.join("config.toml"))
            .unwrap()
            .set_len(64 * 1024 * 1024 * 1024)
            .unwrap();
        for step in ["printf link > prepared", "printf size > prepared"] {
            let (wt, cfg) = (
                wt.clone(),
                super::super::WorktreesConfig {
                    prepare: Some(vec![step.into()]),
                    ..Default::default()
                },
            );
            let (done, result) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let limit = Duration::from_secs(10);
                let _ = done.send(run_inner_with_commands(&wt, &cfg, None, None, false, limit));
            });
            let (fact, failure) = result
                .recv_timeout(Duration::from_secs(30))
                .expect("reading the Cargo configuration must not hold up the step")
                .unwrap();
            assert!(failure.is_none(), "{fact}");
            // The second step finds only the oversized configuration.
            let _ = std::fs::remove_file(cargo.join("config"));
        }
        assert_eq!(
            std::fs::read_to_string(root.join("prepared")).unwrap(),
            "size"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn preparation_runs_after_opt_out_while_the_old_slot_is_held() {
        let (root, wt) = fixture("disabled-compile-slot");
        let held = {
            let _settings = crate::core_config::applied::fixtures::scoped_user(
                serde_json::json!({"workers":{"build_jobs":1}}),
            );
            crate::build_budget::acquire_until(Instant::now() + Duration::from_secs(2))
                .unwrap()
                .expect("the configured slot is held")
        };
        let _disabled = crate::core_config::applied::fixtures::scoped_user(
            serde_json::json!({"workers":{"build_jobs":0,"test_threads":2}}),
        );
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec!["printf prepared > prepare-output".into()]),
            ..Default::default()
        };
        let (fact, failure) =
            run_inner_with_commands(&wt, &cfg, None, None, false, Duration::from_secs(2)).unwrap();
        drop(held);
        assert!(failure.is_none(), "{fact}");
        assert_eq!(
            std::fs::read_to_string(root.join("prepare-output")).unwrap(),
            "prepared"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn failing_install_prepare_returns_typed_refusal_and_does_not_build() {
        let (root, wt) = fixture("failure");
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec![
                "echo missing-dependency >&2; exit 42".into(),
                "touch built".into(),
            ]),
            ..Default::default()
        };
        let error = run(&wt, &cfg).unwrap_err();
        assert!(error.starts_with("worktree_prepare_failed:"), "{error}");
        assert!(
            error.contains("exit code 42") && error.contains("missing-dependency"),
            "{error}"
        );
        assert!(!root.join("built").exists());
        assert!(!marker(&root).unwrap().exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn only_simple_build_steps_count_as_build_commands() {
        for command in [
            "bun run build",
            "npm run build:types",
            "pnpm build",
            "yarn run build",
            "PATH=/opt/tools:/usr/bin bun run build",
            "cargo build --workspace",
        ] {
            assert!(is_build_command(command), "{command}");
        }
        for command in [
            "bun install --frozen-lockfile",
            "npm ci",
            "bun run test",
            "./build.sh",
            "bun install && bun run build",
            "bun run build; rm -rf node_modules",
            "bun run build | tee log",
            "cargo test",
        ] {
            assert!(!is_build_command(command), "{command}");
        }
    }

    #[test]
    fn launch_preparation_survives_a_failed_build_step_with_a_notice() {
        let (root, wt) = fixture("launch-build-failure");
        // A base commit that imports a symbol only an unpublished dependency provides: the
        // install succeeds, the build fails, and only the worker can repair it.
        prefrontal_test_support::write_fake_tool(
            &root, "bun",
            "#!/bin/sh\nif [ \"$1\" = run ]; then\n  i=1\n  while [ \"$i\" -le 60 ]; do echo \"build line $i\"; i=$((i+1)); done\n  echo \"error: Export named 'overlayOnly' not found in module '@cortexkit/unpublished'\" >&2\n  exit 1\nfi\nprintf '%s\\n' \"$*\" >> trace\n",
        )
        .unwrap();
        let cfg = super::super::WorktreesConfig::default();
        let path = test_path(Some(&root));

        let prepared = run_for_launch_with_path(&wt, &cfg, Some(&path)).unwrap();
        let fact = &prepared.fact;
        assert!(
            fact.starts_with("Worktree prepare build failed: command `bun run build`, exit 1"),
            "{fact}"
        );
        assert!(
            fact.contains("fix this before relying on build output"),
            "{fact}"
        );
        assert!(
            fact.contains(
                "Earlier prepare steps: bun install --frozen-lockfile --ignore-scripts ok"
            ),
            "{fact}"
        );
        // The brief carries the last 40 lines of the build's output: build lines 22-60 and the error.
        assert!(
            fact.contains("error: Export named 'overlayOnly' not found"),
            "{fact}"
        );
        assert!(fact.contains("build line 22\n"), "{fact}");
        assert!(fact.contains("build line 60\n"), "{fact}");
        assert!(!fact.contains("build line 21\n"), "{fact}");
        assert!(
            fact.contains("21 earlier lines are in the full log"),
            "{fact}"
        );
        let record = prepared.build_failure.as_deref().expect("execution record");
        assert!(
            record.starts_with("Prepare build failed: command `bun run build`, exit 1"),
            "{record}"
        );
        assert!(is_build_failure_record(record));
        // A failed build is not a cached success: the next launch builds again.
        assert!(!marker(&root).unwrap().exists());
        assert!(marker(&root).unwrap().with_extension("log").exists());
        // The strict entry point that pool slot fills use still refuses the same failed build.
        let strict = run_with_path(&wt, &cfg, Some(&path)).unwrap_err();
        assert!(strict.starts_with("worktree_prepare_failed:"), "{strict}");

        // A failing install still refuses a launch: it leaves no usable dependency tree.
        prefrontal_test_support::write_fake_tool(
            &root,
            "bun",
            "#!/bin/sh\necho install-broke >&2\nexit 3\n",
        )
        .unwrap();
        let error = run_for_launch_with_path(&wt, &cfg, Some(&path)).unwrap_err();
        assert!(
            error.starts_with("worktree_prepare_failed:") && error.contains("exit 3"),
            "{error}"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn prepare_failure_reports_carry_early_error_and_log_path() {
        let (root, wt) = fixture("early-error");
        let script = root.join("build.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\necho 'start of build'\necho \"src/index.ts:5:1 - error TS2300: Duplicate identifier 'makeSentinel'.\"\necho \"5 import { makeSentinel } from './sentinel'\"\necho '  ~~~~~~~~~~~~~~~~~~~~~~'\nfor i in $(seq 1 50); do echo \"chunk output line $i\"; done\nexit 1\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec!["./build.sh".into()]),
            ..Default::default()
        };
        let error = run(&wt, &cfg).unwrap_err();
        assert!(error.starts_with("worktree_prepare_failed:"), "{error}");
        assert!(
            error.contains("TS2300: Duplicate identifier 'makeSentinel'"),
            "error should contain the early TS2300 error, got: {error}"
        );
        assert!(
            error.contains("full log:"),
            "error should name the full log path, got: {error}"
        );
        assert!(!error.contains("Nobody configured"), "{error}");
        let log_path = marker(&root).unwrap().with_extension("log");
        assert!(
            log_path.exists(),
            "log file must exist at {}",
            log_path.display()
        );
        let log_content = std::fs::read_to_string(&log_path).unwrap();
        assert!(log_content.contains("TS2300"));
        assert!(log_content.contains("chunk output line 50"));
        let log_bytes = |bytes: u64| prepare_log::LOG_BYTES_READ.with(|read| read.replace(bytes));
        assert_eq!(
            log_bytes(0),
            log_content.len() as u64,
            "a failure reads its log once"
        );
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec!["echo 'error: only noise'".into()]),
            ..Default::default()
        };
        run(&wt, &cfg).unwrap();
        assert_eq!(log_bytes(0), 0, "a success leaves its log unread");
        assert!(!log_path.exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn prepare_failure_keeps_command_and_error_after_large_progress_output() {
        assert_eq!(
            safe_prepare_command(
                "PATH=\"/private path\" PREPARE_TOKEN='secret value' ./prepare-failure.sh"
            ),
            "PATH=… PREPARE_TOKEN=… ./prepare-failure.sh"
        );
        let (root, wt) = fixture("tail-error");
        let script = root.join("prepare-failure.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\ni=1\nwhile [ \"$i\" -le 10 ]; do\n  printf \"progress %03d \" \"$i\"\n  printf \"%0500d\\n\" 0\n  i=$((i+1))\ndone\nprintf \"%s\\n\" \"error: --offline: '@cortexkit/private-files' is not in the cache\" >&2\nexit 23\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec![
                "PATH=/private/path PREPARE_TOKEN=secret_for_test ./prepare-failure.sh".into(),
            ]),
            ..Default::default()
        };

        let error = run(&wt, &cfg).unwrap_err();
        let command_index = error
            .find("setup command 1 (prepare-failure.sh) failed with exit code 23")
            .expect("failure names the command");
        let omitted_index = error
            .find("bytes omitted before the output tail")
            .expect("failure marks omitted progress output");
        let tail_index = error
            .find("output tail:")
            .expect("failure labels the output tail");
        let error_index = error
            .find("error: --offline: '@cortexkit/private-files' is not in the cache")
            .expect("the actual package-cache error survives");
        assert!(
            command_index < omitted_index && omitted_index < tail_index && tail_index < error_index,
            "{error}"
        );
        assert!(
            !error.contains("secret_for_test"),
            "command secrets must be hidden: {error}"
        );
        assert!(
            !error.contains("/private/path"),
            "environment paths must be hidden: {error}"
        );
        assert!(!error.contains("PREPARE_TOKEN"), "{error}");
        assert!(
            error.len() < 4096,
            "prepare failure text should stay bounded: {} bytes",
            error.len()
        );

        let log_path = marker(&root).unwrap().with_extension("log");
        assert!(
            log_path.exists(),
            "full output remains available at {}",
            log_path.display()
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// What the worker, the head and the record in the Git folder get to see of the commands
    /// in the settings.
    #[test]
    fn a_configured_command_never_shows_its_text_outside_the_log() {
        const PRIVATE: &str = "synthetic-private-value";
        let (root, wt) = fixture("configured-command-text");
        let record = || std::fs::read_to_string(marker(&root).unwrap()).unwrap();
        let mut cfg = super::super::WorktreesConfig {
            prepare: Some(vec![
                format!("REGISTRY={PRIVATE} sh -c true --token {PRIVATE}"),
                format!("printf {PRIVATE} > /dev/null"),
            ]),
            ..Default::default()
        };
        let first = run_for_launch(&wt, &cfg).unwrap().fact;
        assert_eq!(
            first,
            "Worktree prepared: setup command 1 (sh) finished, setup command 2 (printf) finished"
        );
        assert!(!record().contains(PRIVATE), "{}", record());
        let cached = run_for_launch(&wt, &cfg).unwrap().fact;
        assert_eq!(
            cached,
            format!("{first} (cached; checkout and manifests unchanged)")
        );

        cfg.prepare = Some(vec![
            format!("REGISTRY={PRIVATE} sh -c true"),
            format!("REGISTRY={PRIVATE} cargo build --registry {PRIVATE}"),
            format!("printf {PRIVATE}"),
        ]);
        let tools = root.join("tools");
        std::fs::create_dir(&tools).unwrap();
        prefrontal_test_support::write_fake_tool(&tools, "cargo", "#!/bin/sh\nexit 7\n").unwrap();
        let path = test_path(Some(&tools));
        let failed = run_for_launch_with_path(&wt, &cfg, Some(&path)).unwrap();
        let fact = failed.fact;
        assert!(
            fact.contains("setup command 2 (cargo) failed with exit code 7"),
            "{fact}"
        );
        assert!(
            fact.contains("Earlier prepare steps: setup command 1 (sh) finished\n"),
            "{fact}"
        );
        assert!(
            fact.contains("Not run after the failure: setup command 3 (printf)\n"),
            "{fact}"
        );
        assert!(!fact.contains(PRIVATE), "{fact}");
        assert!(!failed.build_failure.unwrap().contains(PRIVATE));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_record_with_the_old_wording_is_prepared_again() {
        let (root, wt) = fixture("old-cached-text");
        let commands = vec!["printf ran >> trace".to_owned()];
        let cfg = super::super::WorktreesConfig {
            prepare: Some(commands.clone()),
            ..Default::default()
        };
        // How a version that still kept the whole command computed its fingerprint.
        let mut hash = Sha256::new();
        hash.update(serde_json::to_vec(&commands).unwrap());
        hash.update(clean_checkout_tree(&root).unwrap());
        hash.update([0]);
        for path in inputs(&root, InputRoot::Task).unwrap() {
            hash.update(path.as_os_str().as_encoded_bytes());
            hash.update([0]);
            hash.update(std::fs::read(root.join(path)).unwrap());
            hash.update([0]);
        }
        std::fs::write(
            marker(&root).unwrap(),
            serde_json::json!({
                "fingerprint": format!("{:x}", hash.finalize()),
                "fact": "Worktree prepared: printf ran >> trace ok (1.0 s, exit 0)",
            })
            .to_string(),
        )
        .unwrap();
        assert_eq!(
            run(&wt, &cfg).unwrap(),
            "Worktree prepared: setup command 1 (printf) finished"
        );
        assert_eq!(std::fs::read_to_string(root.join("trace")).unwrap(), "ran");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn preparation_waits_for_a_registered_projects_settings() {
        use crate::core_config::applied::fixtures::{
            bind_process_project, publish_process_project,
        };
        let (root, wt) = fixture("prepare-without-project-view");
        bind_process_project(&root);
        let user = super::super::WorktreesConfig {
            prepare: Some(vec!["printf user > ran".into()]),
            ..Default::default()
        };
        let blocked = user.clone().for_preparation(&wt);
        assert_eq!(
            blocked.preparation_policy,
            Some(PreparationPolicy::Skip(SkipPreparation::MissingSettings))
        );
        assert_eq!(
            run_for_launch(&wt, &blocked).unwrap().fact,
            MISSING_SETTINGS_FACT
        );
        assert!(!root.join("ran").exists());

        publish_process_project(
            &root,
            serde_json::json!({"worktrees":{"prepare":["printf project > ran"]}}),
        );
        let accepted = user.for_preparation(&wt);
        run_for_launch(&wt, &accepted).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("ran")).unwrap(),
            "project"
        );
    }

    #[test]
    fn target_project_prepare_empty_override_skips_detection() {
        let (root, wt) = fixture("skip");
        crate::core_config::applied::fixtures::publish_process_project(
            &root,
            serde_json::json!({"worktrees":{"prepare":[]}}),
        );
        let cfg = super::super::WorktreesConfig {
            prepare: Some(vec!["exit 99".into()]),
            ..Default::default()
        };
        assert!(run(&wt, &cfg).unwrap().contains("skipped"));
        assert!(!marker(&root).unwrap().exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The applied project view may override the user prepare list without
    /// exposing that override to launches in another repository.
    #[test]
    fn a_project_prepare_list_applies_to_launches_in_that_project_only() {
        let global = crate::core_config::parse_config_text(
            r#"{"worktrees": {"prepare": [], "pool": {"size": 2}}}"#,
        )
        .unwrap();
        let cfg = super::super::WorktreesConfig::from_json(global.get("worktrees"));
        assert_eq!(cfg.prepare, Some(vec![]));

        let (root_a, wt_a) = fixture("project-prepare-own");
        crate::core_config::applied::fixtures::publish_process_project(
            &root_a,
            serde_json::json!({"worktrees":{"prepare":["printf prepared > project-marker"]}}),
        );
        let prepared = run_for_launch(&wt_a, &cfg).unwrap();
        assert!(
            root_a.join("project-marker").exists(),
            "the project's own command runs: {}",
            prepared.fact
        );

        let (root_b, wt_b) = fixture("project-prepare-other");
        let other = run_for_launch(&wt_b, &cfg).unwrap();
        assert!(
            other.fact.contains("no prerequisite commands"),
            "the other project runs the global list, which is empty: {}",
            other.fact
        );
        assert!(!root_b.join("project-marker").exists());
        std::fs::remove_dir_all(root_a).unwrap();
        std::fs::remove_dir_all(root_b).unwrap();
    }

    /// Backdate every directory under `dir` past the racy window, as a tree
    /// nobody touched recently would be.
    fn settle_directories(dir: &Path) {
        let old = std::time::SystemTime::now() - Duration::from_secs(3600);
        prefrontal_test_support::set_fixture_modified(dir, old).unwrap();
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() && entry.file_name() != ".git" {
                settle_directories(&entry.path());
            }
        }
    }

    #[test]
    fn unchanged_input_tree_is_not_walked_again() {
        let (root, _) = fixture("inputs-no-rewalk");
        std::fs::create_dir_all(root.join("docs/guide")).unwrap();
        settle_directories(&root);
        let reads = || INPUT_DIRECTORY_READS.with(std::cell::Cell::get);
        INPUT_DIRECTORY_READS.with(|reads| reads.set(0));
        let first = inputs(&root, InputRoot::Task).unwrap();
        assert!(reads() >= 4, "the first call lists the tree");
        assert_eq!(
            first,
            vec![
                PathBuf::from("bun.lock"),
                PathBuf::from("package.json"),
                PathBuf::from("packages/core/package.json"),
            ]
        );
        INPUT_DIRECTORY_READS.with(|reads| reads.set(0));
        assert_eq!(inputs(&root, InputRoot::Task).unwrap(), first);
        assert_eq!(reads(), 0, "an unchanged tree must not be listed again");

        // A root-only change must not invalidate settled child listings.
        std::fs::write(root.join("launch-note.txt"), "not an input").unwrap();
        INPUT_DIRECTORY_READS.with(|reads| reads.set(0));
        assert_eq!(inputs(&root, InputRoot::Task).unwrap(), first);
        assert_eq!(reads(), 1, "only the changed root should be listed");
        settle_directories(&root);
        inputs(&root, InputRoot::Task).unwrap();

        // A new manifest changes its parent's listing, so the next call walks.
        std::fs::create_dir_all(root.join("packages/extra")).unwrap();
        std::fs::write(root.join("packages/extra/package.json"), "{}").unwrap();
        INPUT_DIRECTORY_READS.with(|reads| reads.set(0));
        let changed = inputs(&root, InputRoot::Task).unwrap();
        assert_eq!(reads(), 2, "only packages and its new child need listings");
        assert!(changed.contains(&PathBuf::from("packages/extra/package.json")));

        std::fs::remove_dir_all(root.join("packages/extra")).unwrap();
        assert_eq!(
            inputs(&root, InputRoot::Task).unwrap(),
            first,
            "removed manifests disappear"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn recent_directory_listing_is_not_remembered() {
        let (root, _) = fixture("inputs-racy-directory");
        let recent = std::time::SystemTime::now() + Duration::from_secs(3600);
        prefrontal_test_support::set_fixture_modified(&root, recent).unwrap();
        inputs(&root, InputRoot::Task).unwrap();
        assert!(!inputs_cache().lock().unwrap()[&root]
            .directories
            .contains_key(&root));
        // Simulate a coarse timestamp collision after the first listing.
        std::fs::write(root.join("package-lock.json"), "{}").unwrap();
        prefrontal_test_support::set_fixture_modified(&root, recent).unwrap();
        assert!(inputs(&root, InputRoot::Task)
            .unwrap()
            .contains(&PathBuf::from("package-lock.json")));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn input_walk_skips_nested_checkouts_and_hydration_scratch() {
        let (root, _) = fixture("inputs-excluded");
        let baseline = inputs(&root, InputRoot::Task).unwrap();
        for dir in [
            "implementation-worktrees",
            ".old_modules-backup",
            ".node_modules.hydrating-staged",
            ".cache",
            ".pnpm-store",
            ".yarn",
            "examples/git-directory",
            "examples/git-file",
        ] {
            let package = root.join(dir).join("deep/package.json");
            std::fs::create_dir_all(package.parent().unwrap()).unwrap();
            std::fs::write(package, "{}").unwrap();
        }
        std::fs::create_dir(root.join("examples/git-directory/.git")).unwrap();
        let marker = root.join("examples/git-file/.git");
        std::fs::write(&marker, "gitdir: ../elsewhere\n").unwrap();
        settle_directories(&root);

        assert_eq!(inputs(&root, InputRoot::Task).unwrap(), baseline);
        assert_eq!(inputs(&root, InputRoot::Task).unwrap(), baseline);
        std::fs::remove_file(&marker).unwrap();
        let manifest = PathBuf::from("examples/git-file/deep/package.json");
        prefrontal_test_support::set_fixture_modified(
            marker.parent().unwrap(),
            std::time::SystemTime::now() - Duration::from_secs(7200),
        )
        .unwrap();
        assert!(inputs(&root, InputRoot::Task).unwrap().contains(&manifest));
        std::fs::write(&marker, "gitdir: ../elsewhere\n").unwrap();
        assert_eq!(inputs(&root, InputRoot::Task).unwrap(), baseline);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn input_cache_keeps_recent_primary_listings_when_task_roots_churn() {
        let mut cache = InputsCache::new();
        let primary = Path::new("primary");
        remember_inputs(&mut cache, primary, InputRoot::Primary, Default::default());
        let listing = cache[primary].clone();
        for index in 0..(2 * INPUTS_CACHE_ROOTS) {
            let task = PathBuf::from(format!("task-{index}"));
            remember_inputs(&mut cache, &task, InputRoot::Task, Default::default());
            assert!(cache.contains_key(&task));
            assert!(std::sync::Arc::ptr_eq(&cache[primary], &listing));
            assert!(cache.len() <= 1 + INPUTS_CACHE_TASK_ROOTS);
        }
        assert_eq!(cache.len(), 1 + INPUTS_CACHE_TASK_ROOTS);
        for index in 0..(2 * INPUTS_CACHE_ROOTS) {
            let root = PathBuf::from(format!("primary-{index}"));
            remember_inputs(&mut cache, &root, InputRoot::Primary, Default::default());
            assert!(cache.contains_key(&root));
        }
        assert_eq!(cache.len(), INPUTS_CACHE_ROOTS);
    }
}
