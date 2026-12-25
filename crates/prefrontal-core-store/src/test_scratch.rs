//! Scratch storage shared by test helpers, including the migrated-store cache.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime};

/// The scratch-root subdirectory holding content-addressed test executables.
/// Unlike process-owned fixtures, these executables stay available across runs;
/// deleting one could race another process that is about to execute it.
#[doc(hidden)]
pub const STABLE_BIN_DIR: &str = "stable-bin";

/// Keep each test process's scratch entries together. A process that exits
/// without dropping a fixture leaves one directory for the next run to reap.
#[doc(hidden)]
pub fn scratch_root() -> PathBuf {
    static PROCESS_ROOT: OnceLock<PathBuf> = OnceLock::new();
    PROCESS_ROOT
        .get_or_init(|| {
            let root = shared_scratch_root();
            let pid = std::process::id();
            let started = process_start(pid)
                .expect("inspect test process")
                .expect("read test process start time");
            // The directory records the process start time from the kernel, not
            // ps's text timestamp. Use a new prefix so older binaries' cleanup
            // cannot mistake the different encoding for a dead, reused PID.
            let path = root.join(process_directory_name(pid, &started));
            std::fs::create_dir(&path).expect("create process test scratch directory");
            path
        })
        .clone()
}

/// Stable across test processes: the migrated-store template is shared by the
/// binary's test threads and must not be placed in a process-owned fixture tree.
#[doc(hidden)]
pub fn shared_scratch_root() -> PathBuf {
    static ROOT: OnceLock<PathBuf> = OnceLock::new();
    ROOT.get_or_init(|| {
        // Leave room for Git's worktree metadata and ref-lock path components.
        let root = std::env::temp_dir().join(if cfg!(windows) {
            "pf-tests"
        } else {
            "prefrontal-tests"
        });
        std::fs::create_dir_all(&root).expect("create test scratch root");
        let metadata = std::fs::symlink_metadata(&root).expect("inspect test scratch root");
        assert!(
            metadata.is_dir() && !metadata.is_symlink(),
            "test scratch root must be a real directory"
        );
        // A Mac's temporary folder is behind a link. Core reports real folders, so
        // tests that compare paths need the real name from the start.
        #[cfg(target_os = "macos")]
        let root = root.canonicalize().expect("resolve test scratch root");
        sweep(&root);
        root
    })
    .clone()
}

// Failed kernel probes are uncertainty, not permission to remove a fixture tree.
fn process_start(pid: u32) -> Result<Option<String>, ()> {
    if prefrontal_core::campaign::lease::core_lease_owner_is_dead(&format!("prefrontal-core:{pid}"))
    {
        return Ok(None);
    }
    let start = prefrontal_core::campaign::lease::process_start(pid).ok_or(())?;
    Ok(Some(start))
}

fn process_directory_name(pid: u32, start: &str) -> String {
    #[cfg(windows)]
    if let Some(creation) = start
        .strip_prefix("windows-v1-")
        .and_then(|value| value.parse::<u64>().ok())
    {
        // Keep the full creation timestamp without hex-encoding its decimal
        // digits and platform tag. Git needs room for linked-worktree metadata.
        return format!("w{pid}-{creation:x}");
    }
    let encoded: String = start.bytes().map(|byte| format!("{byte:02x}")).collect();
    format!("k{pid}-{encoded}")
}

fn decode_process_start(recorded_start: &str) -> Option<String> {
    (0..recorded_start.len())
        .step_by(2)
        .map(|i| {
            recorded_start
                .get(i..i + 2)
                .and_then(|s| u8::from_str_radix(s, 16).ok())
        })
        .collect::<Option<Vec<_>>>()
        .and_then(|bytes| String::from_utf8(bytes).ok())
}

fn process_directory(name: &str) -> Option<(u32, Option<String>)> {
    #[cfg(windows)]
    if let Some((pid, creation)) = name.strip_prefix('w').and_then(|s| s.split_once('-')) {
        let creation = u64::from_str_radix(creation, 16).ok()?;
        return Some((pid.parse().ok()?, Some(format!("windows-v1-{creation}"))));
    }
    let (pid, start) = name
        .strip_prefix('k')
        .or_else(|| name.strip_prefix('p'))?
        .split_once('-')?;
    if pid.is_empty() || start.is_empty() || !start.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    Some((pid.parse().ok()?, decode_process_start(start)))
}

fn sweep(root: &std::path::Path) {
    let cutoff = SystemTime::now().checked_sub(Duration::from_secs(24 * 60 * 60));
    if let Ok(entries) = std::fs::read_dir(root) {
        for entry in entries.flatten() {
            if entry.file_name() == STABLE_BIN_DIR {
                continue;
            }
            let path = entry.path();
            let Ok(metadata) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if metadata.is_symlink() {
                continue;
            }
            if metadata.is_dir() {
                if let Some((pid, recorded_start)) =
                    entry.file_name().to_str().and_then(process_directory)
                {
                    if recorded_start.is_some_and(|start| {
                        prefrontal_core::campaign::lease::core_lease_owner_is_dead(&format!(
                            "prefrontal-core:{pid}:{start}"
                        ))
                    }) {
                        let _ = std::fs::remove_dir_all(&path);
                    }
                    continue;
                }
            }
            if !cutoff.is_some_and(|cutoff| metadata.modified().is_ok_and(|mtime| mtime < cutoff)) {
                continue;
            }
            if metadata.is_dir() {
                // Preserve old trees with young descendants; a live test may
                // still be writing into a non-process-scoped legacy directory.
                if !descendants_are_old(&path, cutoff.unwrap()) {
                    continue;
                }
                let _ = std::fs::remove_dir_all(&path);
            } else {
                let _ = std::fs::remove_file(&path);
            }
        }
    }
}

fn descendants_are_old(path: &std::path::Path, cutoff: SystemTime) -> bool {
    let Ok(mut entries) = std::fs::read_dir(path) else {
        return false;
    };
    entries.all(|entry| {
        let Ok(entry) = entry else { return false };
        let Ok(metadata) = std::fs::symlink_metadata(entry.path()) else {
            return false;
        };
        !metadata.is_symlink()
            && metadata.modified().is_ok_and(|mtime| mtime < cutoff)
            && (!metadata.is_dir() || descendants_are_old(&entry.path(), cutoff))
    })
}

/// Set a fixture file or directory's modification time.
#[doc(hidden)]
pub fn set_fixture_modified(path: &Path, modified: SystemTime) -> std::io::Result<()> {
    use std::fs::File;

    #[cfg(windows)]
    let file = {
        use std::os::windows::fs::OpenOptionsExt;

        const FILE_WRITE_ATTRIBUTES: u32 = 0x100;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        // Opening a directory needs the backup-semantics flag; setting its
        // timestamps needs write-attributes access.
        File::options()
            .access_mode(FILE_WRITE_ATTRIBUTES)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
    };
    #[cfg(not(windows))]
    let file = File::open(path);

    file?.set_modified(modified)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sweep_reaps_dead_process_but_keeps_live_and_reused_pid_safe() {
        let root = ScratchDir::new("process-sweep-proof");
        let pid = std::process::id();
        let start = process_start(pid).unwrap().unwrap();
        let live = root.join(process_directory_name(pid, &start));
        #[cfg(windows)]
        let reused_start = "windows-v1-1".to_owned();
        #[cfg(not(windows))]
        let reused_start = format!("{start}\0");
        let reused = root.join(process_directory_name(pid, &reused_start));
        let legacy = root.join(format!("p{pid}-00"));
        let dead_pid = (90_000..100_000)
            .find(|pid| process_start(*pid) == Ok(None))
            .expect("find unused process id");
        let dead = root.join(format!("p{dead_pid}-00"));
        for path in [&live, &reused, &dead, &legacy] {
            std::fs::create_dir(path).unwrap();
            std::fs::write(path.join("recent"), "young child").unwrap();
        }
        sweep(root.path());
        assert!(live.join("recent").exists(), "a live process owns its tree");
        assert!(
            legacy.exists(),
            "incomparable legacy start times are protected"
        );
        assert!(
            !reused.exists(),
            "a mismatched start time means the PID was reused"
        );
        assert!(!dead.exists(), "dead processes do not wait 24 hours");
    }

    #[cfg(windows)]
    #[test]
    fn windows_process_directory_keeps_creation_time_in_a_short_component() {
        let start = "windows-v1-134405176978019683";
        let name = process_directory_name(u32::MAX, start);
        assert!(
            name.len() <= 28,
            "Git paths need short scratch names: {name}"
        );
        assert_eq!(
            process_directory(&name),
            Some((u32::MAX, Some(start.into())))
        );
    }

    #[test]
    fn sweep_preserves_young_entry_and_removes_old_entry() {
        let scratch = ScratchDir::new("sweep-proof");
        let root = scratch.join("prefrontal-tests");
        let old = root.join("old");
        let young = root.join("young");
        std::fs::create_dir_all(&old).unwrap();
        std::fs::create_dir(&young).unwrap();
        let old_time = SystemTime::now() - Duration::from_secs(48 * 60 * 60);
        set_fixture_modified(&old, old_time).unwrap();
        let active = root.join("old-parent-with-young-child");
        std::fs::create_dir(&active).unwrap();
        let active_child = active.join("young-child");
        std::fs::write(&active_child, "still in use").unwrap();
        set_fixture_modified(&active, old_time).unwrap();
        // Windows may require extra privileges to create this symlink fixture.
        #[cfg(unix)]
        let outside = {
            let outside = scratch.join("outside-root");
            std::fs::create_dir(&outside).unwrap();
            std::fs::write(outside.join("keep"), "outside scratch root").unwrap();
            std::os::unix::fs::symlink(&outside, root.join("outside-link")).unwrap();
            outside
        };
        let stable_bin = root.join(STABLE_BIN_DIR).join("0123456789abcdef");
        let stable_entry = stable_bin.join("fixture");
        std::fs::create_dir_all(&stable_bin).unwrap();
        std::fs::write(&stable_entry, "stable executable contents").unwrap();
        for path in [&stable_entry, &stable_bin, &root.join(STABLE_BIN_DIR)] {
            set_fixture_modified(path, old_time).unwrap();
        }
        sweep(&root);
        assert!(
            stable_entry.exists(),
            "stable executables survive the sweep"
        );
        assert!(young.exists(), "young entry must survive the sweep");
        assert!(!old.exists(), "old entry must be swept");
        assert!(active_child.exists(), "young descendants must survive");
        #[cfg(unix)]
        assert!(
            outside.join("keep").exists(),
            "symlink targets must survive"
        );
    }
}

/// An owned directory beneath the shared test root. The age sweep handles only
/// directories left by interrupted processes; ordinary tests remove theirs on drop.
#[derive(Debug)]
pub struct ScratchDir(std::path::PathBuf);

impl ScratchDir {
    pub fn new(prefix: &str) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        assert!(!prefix.is_empty() && !prefix.contains('/') && !prefix.contains('\\'));
        loop {
            let path = scratch_root().join(format!(
                "{prefix}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match std::fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create scratch directory {}: {error}", path.display()),
            }
        }
    }

    pub fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl AsRef<std::path::Path> for ScratchDir {
    fn as_ref(&self) -> &std::path::Path {
        self.path()
    }
}

impl std::ops::Deref for ScratchDir {
    type Target = std::path::Path;

    fn deref(&self) -> &Self::Target {
        self.path()
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!(
                "remove test scratch directory {}: {error}",
                self.0.display()
            );
        }
    }
}

#[cfg(test)]
mod guard_tests {
    #[test]
    fn scratch_dir_cleans_up_after_panic() {
        let mut created = None;
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let dir = super::ScratchDir::new("scratch-drop-panic");
            created = Some(dir.path().to_path_buf());
            std::fs::write(dir.path().join("payload"), b"fixture").unwrap();
            panic!("intentional unwind");
        }));
        assert!(outcome.is_err());
        assert!(!created.unwrap().exists());
        let dir = super::ScratchDir::new("scratch-drop-normal");
        let path = dir.path().to_path_buf();
        drop(dir);
        assert!(!path.exists());
    }
}
