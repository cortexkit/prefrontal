//! Cargo artifact reuse is optional: never byte-copy a target or wait on a build.
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const SEED_BUDGET: Duration = Duration::from_secs(10);
const NOTICE: &str = "Rust build seed: ";

pub(super) fn is_notice(line: &str) -> bool {
    line.starts_with(NOTICE)
}

fn active() -> &'static Mutex<HashSet<PathBuf>> {
    static ACTIVE: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    ACTIVE.get_or_init(Default::default)
}

struct SeedPermit(PathBuf);
impl Drop for SeedPermit {
    fn drop(&mut self) {
        active().lock().unwrap().remove(&self.0);
    }
}

// A clone syscall cannot be interrupted safely after the launch deadline.
// It may finish privately in the background; only the waiting caller can rename
// the result into the worktree's target directory before the deadline expires.
struct Prepared {
    temp: PathBuf,
    bytes: u64,
    entries: usize,
    backend: cortexkit_cow::BackendKind,
    source: PathBuf,
    provenance: String,
    seed_store: Option<super::rust_seed::SeedStore>,
}
impl Drop for Prepared {
    fn drop(&mut self) {
        let temp = self.temp.clone();
        // Cleanup of an abandoned large clone must not extend launch's budget.
        let _ = std::thread::Builder::new()
            .name("cargo-seed-cleanup".into())
            .spawn(move || {
                let _ = std::fs::remove_dir_all(temp);
            });
    }
}

pub(super) fn seed(repo: &str, worktree: &str, relative: &str) -> (bool, String) {
    seed_with_budget(repo, worktree, relative, SEED_BUDGET, None)
}

fn seed_with_budget(
    repo: &str,
    worktree: &str,
    relative: &str,
    budget: Duration,
    benchmark_source: Option<PathBuf>,
) -> (bool, String) {
    let started = Instant::now();
    let destination = Path::new(worktree).join(relative);
    let result = (|| {
        // Preserve existing worker output, including an earlier clone. Only a
        // missing target directory needs hydration after build-output purge.
        if std::fs::symlink_metadata(&destination).is_ok() {
            return Err(format!("{relative} already exists; kept worktree output"));
        }
        if !super::is_within(Path::new(worktree), &destination) {
            return Err("destination escapes the worktree".into());
        }
        let key = PathBuf::from(repo);
        if !active().lock().unwrap().insert(key.clone()) {
            return Err("another seed from this checkout is still in progress".into());
        }
        let permit = SeedPermit(key);
        let repo = repo.to_owned();
        let worktree = worktree.to_owned();
        let relative = relative.to_owned();
        let deadline = started + budget;
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("cargo-seed".into())
            .spawn(move || {
                let _permit = permit;
                let _ = tx.send(prepare(
                    &repo,
                    &worktree,
                    &relative,
                    deadline,
                    benchmark_source.as_deref(),
                ));
            })
            .map_err(|error| error.to_string())?;
        let prepared = rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|_| {
                format!(
                    "seed exceeded {} ms deadline; starting empty",
                    budget.as_millis()
                )
            })??;
        if destination.exists() {
            return Err("destination appeared during seed; kept worktree output".into());
        }
        std::fs::rename(&prepared.temp, &destination).map_err(|error| error.to_string())?;
        if let Some(store) = &prepared.seed_store {
            store.record_use();
        }
        Ok(format!(
            "seeded {} from {} via {}: {} bytes, {} entries in {} ms (CoW shared blocks; {})",
            destination.display(),
            prepared.source.display(),
            prepared.backend.as_str(),
            prepared.bytes,
            prepared.entries,
            started.elapsed().as_millis(),
            prepared.provenance
        ))
    })();
    let seeded = result.is_ok();
    let notice = format!(
        "{NOTICE}{}",
        result.unwrap_or_else(|reason| format!("skipped: {reason}"))
    );
    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: {notice}");
    (seeded, notice)
}

fn prepare(
    repo: &str,
    worktree: &str,
    relative: &str,
    deadline: Instant,
    benchmark_source: Option<&Path>,
) -> Result<Prepared, String> {
    let primary = super::rust_seed::primary_checkout(repo)?;
    // Take the seed-store lock without waiting for a finished worker's target
    // to be moved into it. Hold it until even a timed-out clone syscall exits,
    // so replacing the stored seed cannot remove the clone's source mid-copy.
    let store = super::rust_seed::SeedStore::lock(&primary, Path::new(worktree))?;
    let (source, provenance) = if let Some(source) = benchmark_source {
        (source.to_path_buf(), "read-only benchmark source".into())
    } else if let Some(receipt) = store.receipt()? {
        (
            store.target(),
            format!(
                "source task {}; base {}; lock {}",
                receipt.source_task,
                receipt.base_commit,
                receipt.lock_digest.as_deref().unwrap_or("absent")
            ),
        )
    } else {
        // Only a finished worker's core-owned seed is reusable. A primary
        // checkout's build output may be live or symlinked onto another volume.
        return Err("no core-owned Rust build seed; worker will build its own output".into());
    };
    if !std::fs::symlink_metadata(&source)
        .is_ok_and(|meta| meta.is_dir() && !meta.file_type().is_symlink())
    {
        return Err(format!(
            "build output is not a real directory: {}",
            source.display()
        ));
    }
    if (source.starts_with(&primary)
        && !super::git(
            &primary.to_string_lossy(),
            &["ls-files", "--", &source.to_string_lossy()],
        )?
        .is_empty())
        || !super::git(worktree, &["ls-files", "--", relative])?.is_empty()
    {
        return Err("build output contains tracked files".into());
    }
    // The destination is absent, so append '/' for directory-only ignore rules.
    if !super::is_git_ignored(worktree, &format!("{relative}/"))? {
        return Err("worktree build output is not git-ignored".into());
    }
    let profiles = profile_directories(&source)?;
    if profiles.is_empty() {
        return Err(format!(
            "no Cargo debug profile output under {}",
            source.display()
        ));
    }
    let before = profile_snapshot(&profiles, deadline)?;
    let _locks = cargo_read_locks(before.keys())?;
    let temp = Path::new(worktree).join(format!(
        ".cargo-seed-{}-{}",
        std::process::id(),
        super::next_hydrate_nonce()
    ));
    let backend = if cfg!(target_os = "macos") {
        cortexkit_cow::BackendKind::Apfs
    } else {
        cortexkit_cow::BackendKind::LinuxReflink
    };
    let mut prepared = Prepared {
        seed_store: None,
        temp,
        bytes: 0,
        entries: 0,
        backend,
        source: source.clone(),
        provenance,
    };
    std::fs::create_dir(&prepared.temp).map_err(|error| error.to_string())?;
    for profile in &profiles {
        let relative = profile
            .strip_prefix(&source)
            .map_err(|error| error.to_string())?;
        let destination = prepared.temp.join(relative);
        std::fs::create_dir_all(&destination).map_err(|error| error.to_string())?;
        // Clone whichever Cargo caches exist: newer layouts keep test executables
        // under build/ and may omit deps/. Skip workspace-specific incremental
        // sessions and profile-root binaries to stay within the seed deadline.
        for directory in ["deps", "build", ".fingerprint"] {
            let source = profile.join(directory);
            if std::fs::symlink_metadata(&source).is_ok_and(|meta| meta.is_dir()) {
                cortexkit_cow::backend(backend)
                    .start(&source, &destination.join(directory))
                    .map_err(|error| format!("CoW unavailable: {error}"))?;
            }
        }
        for lock in [".cargo-lock", ".cargo-build-lock", ".cargo-artifact-lock"] {
            std::fs::write(destination.join(lock), "").map_err(|error| error.to_string())?;
        }
    }
    if before != profile_snapshot(&profiles, deadline)? {
        return Err("build output changed while cloning".into());
    }
    // The before snapshot recorded every source artifact's size and type.
    // Reuse it for byte/entry counts instead of statting cloned artifacts again.
    for (path, (bytes, _, regular)) in &before {
        if profiles.iter().any(|profile| {
            ["deps", "build", ".fingerprint"]
                .iter()
                .any(|name| path.starts_with(profile.join(name)))
        }) {
            prepared.entries += 1;
            if *regular {
                prepared.bytes = prepared.bytes.saturating_add(*bytes);
            }
        }
    }
    prepared.entries += 1
        + 4 * profiles.len()
        + profiles
            .iter()
            .filter(|profile| profile.parent() != Some(source.as_path()))
            .count();
    prune_clone_stamps(&prepared.temp, deadline)?;
    if benchmark_source.is_none() {
        prepared.seed_store = Some(store);
    }
    Ok(prepared)
}

pub(super) fn profile_directories(source: &Path) -> Result<Vec<PathBuf>, String> {
    let mut profiles = Vec::new();
    let native = source.join("debug");
    if reusable_profile(&native) {
        profiles.push(native);
    }
    let entries = std::fs::read_dir(source)
        .map_err(|error| error.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    // A native profile needs no compiler discovery. Scratch directories can also
    // contain debug/ trees, so cross profiles require the compiler's target list.
    if !entries
        .iter()
        .any(|entry| entry.file_name() != "debug" && reusable_profile(&entry.path().join("debug")))
    {
        return Ok(profiles);
    }
    let triples = target_triples(source)?;
    for entry in entries {
        if triples.contains(&entry.file_name().to_string_lossy().into_owned())
            && entry
                .file_type()
                .map_err(|error| error.to_string())?
                .is_dir()
        {
            let profile = entry.path().join("debug");
            if reusable_profile(&profile) {
                profiles.push(profile);
            }
        }
    }
    Ok(profiles)
}

fn target_triples(source: &Path) -> Result<HashSet<String>, String> {
    // Never resolve a bare command through the daemon's PATH. Cargo's explicit
    // compiler wins; otherwise use an installed rustup toolchain's own binary.
    let checkout = source.parent().ok_or("target has no checkout")?;
    let mut compiler = None;
    for name in [".cargo/config.toml", ".cargo/config"] {
        if let Ok(text) = std::fs::read_to_string(checkout.join(name)) {
            if let Ok(value) = toml::from_str::<toml::Value>(&text) {
                if let Some(path) = value
                    .get("build")
                    .and_then(|build| build.get("rustc"))
                    .and_then(toml::Value::as_str)
                {
                    let path = PathBuf::from(path);
                    if !path.is_absolute() {
                        return Err("Cargo compiler path is not absolute".into());
                    }
                    compiler = Some(path);
                    break;
                }
            }
        }
    }
    let compiler = match compiler {
        Some(path) => path,
        None => {
            let home = std::env::var_os("RUSTUP_HOME")
                .map(PathBuf::from)
                .or_else(|| crate::user_home().map(|home| home.join(".rustup")))
                .ok_or("rustup home is unavailable")?;
            let mut paths = std::fs::read_dir(home.join("toolchains"))
                .map_err(|error| error.to_string())?
                .filter_map(Result::ok)
                .map(|entry| entry.path().join("bin/rustc"))
                .filter(|path| path.is_file())
                .collect::<Vec<_>>();
            paths.sort();
            paths
                .into_iter()
                .next()
                .ok_or("installed Rust compiler is unavailable")?
        }
    };
    let compiler = compiler
        .canonicalize()
        .map_err(|error| format!("compiler {}: {error}", compiler.display()))?;
    if !compiler.is_file() {
        return Err("installed Rust compiler is not a file".into());
    }
    // Discovery errors are transient (toolchain installation or config repair).
    // Do not cache them for the lifetime of the service.
    let output = prefrontal_process::Command::new(&compiler)
        // Even --print needs a readable working directory. The service may
        // have started outside a directory its children can access.
        .current_dir(checkout)
        .args(["--print", "target-list"])
        .output()
        .map_err(|error| format!("compiler {}: {error}", compiler.display()))?;
    if !output.status.success() {
        return Err(format!(
            "compiler {} cannot list targets ({}): {}",
            compiler.display(),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::to_owned)
        .collect())
}

pub(super) fn reusable_profile(profile: &Path) -> bool {
    std::fs::symlink_metadata(profile).is_ok_and(|meta| meta.is_dir())
        && ["deps", "build", ".fingerprint"].iter().any(|name| {
            std::fs::symlink_metadata(profile.join(name)).is_ok_and(|meta| meta.is_dir())
        })
}

pub(super) fn profile_snapshot(
    profiles: &[PathBuf],
    deadline: Instant,
) -> Result<std::collections::BTreeMap<PathBuf, (u64, std::time::SystemTime, bool)>, String> {
    let mut snapshot = std::collections::BTreeMap::new();
    for profile in profiles {
        snapshot.extend(crate::worktree_runtime::activity::seed_snapshot(
            profile, deadline,
        )?);
    }
    Ok(snapshot)
}

pub(super) fn cargo_read_locks<'a>(
    paths: impl Iterator<Item = &'a PathBuf>,
) -> Result<Vec<std::fs::File>, String> {
    let mut locks = Vec::new();
    for path in paths.filter(|path| {
        matches!(
            path.file_name().and_then(|name| name.to_str()),
            Some(".cargo-lock" | ".cargo-build-lock" | ".cargo-artifact-lock")
        )
    }) {
        let file = std::fs::File::open(path).map_err(|error| error.to_string())?;
        // Shared, nonblocking locks prevent Cargo starting a write between the activity probe and clone.
        if file.try_lock_shared().is_err() {
            return Err(format!(
                "primary cargo artifact lock is busy: {}",
                path.display()
            ));
        }
        locks.push(file);
    }
    Ok(locks)
}

fn prune_clone_stamps(root: &Path, deadline: Instant) -> Result<(), String> {
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        if Instant::now() >= deadline {
            return Err("signing stamp pruning exceeded seed deadline".into());
        }
        for entry in std::fs::read_dir(directory).map_err(|error| error.to_string())? {
            let entry = entry.map_err(|error| error.to_string())?;
            if entry
                .file_type()
                .map_err(|error| error.to_string())?
                .is_dir()
            {
                pending.push(entry.path());
            } else if entry
                .file_name()
                .to_string_lossy()
                .contains(".codesign-stamp")
            {
                std::fs::remove_file(entry.path()).map_err(|error| error.to_string())?;
            }
        }
    }
    Ok(())
}

pub(super) fn prune_and_count(
    root: &Path,
    deadline: Instant,
    bytes: &mut u64,
    entries: &mut usize,
) -> Result<(), String> {
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        if Instant::now() >= deadline {
            return Err("clone pruning exceeded seed deadline".into());
        }
        let metadata = std::fs::symlink_metadata(&path).map_err(|error| error.to_string())?;
        if !metadata.is_dir()
            && path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().contains(".codesign-stamp"))
        {
            // Test-binary codesign stamps record device, inode, size, mtime and
            // ctime. A CoW clone has a new inode; discard stale stamps and locks
            // so the test signing runner can revalidate the cloned binary.
            std::fs::remove_file(path).map_err(|error| error.to_string())?;
            continue;
        }
        if metadata.is_dir()
            && matches!(
                path.file_name().and_then(|name| name.to_str()),
                Some("incremental" | "rust-test-gate")
            )
        {
            // Incremental sessions encode workspace/compiler paths. The
            // rust-test-gate cache records warmed test binaries and source paths.
            // Neither is valid in the destination checkout.
            std::fs::remove_dir_all(path).map_err(|error| error.to_string())?;
            continue;
        }
        *entries += 1;
        if metadata.is_file() {
            *bytes = bytes.saturating_add(metadata.len());
        } else if metadata.is_dir() {
            for entry in std::fs::read_dir(path).map_err(|error| error.to_string())? {
                pending.push(entry.map_err(|error| error.to_string())?.path());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fixture {
        _temp: tempfile::TempDir,
        repo: PathBuf,
        worktree: PathBuf,
        source: PathBuf,
    }

    fn age_tree(root: &Path) {
        let old = std::time::SystemTime::now() - Duration::from_secs(3600);
        let mut paths = vec![root.to_path_buf()];
        while let Some(path) = paths.pop() {
            if path.is_dir() {
                paths.extend(
                    std::fs::read_dir(&path)
                        .unwrap()
                        .map(|entry| entry.unwrap().path()),
                );
            }
            prefrontal_test_support::set_fixture_modified(&path, old).unwrap();
        }
    }

    fn fixture() -> Fixture {
        let temp = tempfile::Builder::new()
            .prefix("rust-build-seed-")
            .tempdir_in(prefrontal_test_support::scratch_root())
            .unwrap();
        let repo = temp.path().join("primary");
        let worktree = temp.path().join("worker");
        std::fs::create_dir(&repo).unwrap();
        std::fs::write(repo.join("Cargo.toml"), "[package]\nname = \"rust-seed-fixture\"\nversion = \"0.0.0\"\nedition = \"2021\"\n[workspace]\n").unwrap();
        std::fs::create_dir(repo.join("src")).unwrap();
        std::fs::write(repo.join("src/lib.rs"), "pub fn fixture() {}\n").unwrap();
        std::fs::write(
            repo.join("Cargo.lock"),
            "version = 4\n[[package]]\nname = \"rust-seed-fixture\"\nversion = \"0.0.0\"\n",
        )
        .unwrap();
        std::fs::write(repo.join(".gitignore"), "target/\nartifacts/\n").unwrap();
        let git = |args: &[&str]| super::super::git(&repo.to_string_lossy(), args).unwrap();
        git(&["init", "-q"]);
        git(&["add", "."]);
        git(&[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-qm",
            "fixture",
        ]);
        git(&[
            "worktree",
            "add",
            "--detach",
            worktree.to_str().unwrap(),
            "HEAD",
        ]);
        std::fs::create_dir_all(repo.join("target/debug/deps")).unwrap();
        std::fs::write(
            repo.join("target/debug/deps/dependency.rlib"),
            "cached dependency",
        )
        .unwrap();
        std::fs::write(repo.join("target/debug/.cargo-lock"), "").unwrap();
        std::fs::write(repo.join("target/debug/.cargo-build-lock"), "").unwrap();
        std::fs::write(repo.join("target/debug/.cargo-artifact-lock"), "").unwrap();
        std::fs::write(
            repo.join("target/debug/deps/test-bin.codesign-stamp"),
            "device:inode:size:mtime:ctime",
        )
        .unwrap();
        std::fs::write(
            repo.join("target/debug/deps/test-bin.codesign-stamp.lock"),
            "",
        )
        .unwrap();
        for relative in [
            "target/debug/incremental/session",
            "target/aarch64-apple-darwin/debug/incremental/session",
            "target/rust-test-gate/warmed-cdhashes",
        ] {
            let path = repo.join(relative);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "machine-specific").unwrap();
        }
        std::fs::create_dir_all(repo.join("target/aarch64-apple-darwin/debug/deps")).unwrap();
        std::fs::write(
            repo.join("target/aarch64-apple-darwin/debug/deps/triple.rlib"),
            "cross-target dependency",
        )
        .unwrap();
        age_tree(&repo.join("target"));
        let store = super::super::rust_seed::SeedStore::lock(&repo, &worktree).unwrap();
        let source = store.target();
        std::fs::create_dir_all(source.parent().unwrap()).unwrap();
        std::fs::rename(repo.join("target"), &source).unwrap();
        let receipt = super::super::rust_seed::SeedReceipt {
            source_task: "fixture-worker".into(),
            base_commit: super::super::repository_head_sha(repo.to_str().unwrap()).unwrap(),
            lock_digest: super::super::rust_seed::lock_digest(&repo),
            finished_at: 0,
            source_path: "finished fixture worker".into(),
        };
        std::fs::write(
            source.parent().unwrap().join("receipt.json"),
            serde_json::to_vec(&receipt).unwrap(),
        )
        .unwrap();
        drop(store);
        Fixture {
            _temp: temp,
            repo,
            worktree,
            source,
        }
    }

    fn run(f: &Fixture) -> (bool, String) {
        seed(
            f.repo.to_str().unwrap(),
            f.worktree.to_str().unwrap(),
            "target",
        )
    }

    #[test]
    fn rust_seed_profile_discovery_accepts_caches_without_deps() {
        let temp = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let target = temp.path().join("target");
        let profile = target.join("debug");
        std::fs::create_dir_all(&profile).unwrap();
        assert!(!reusable_profile(&profile));
        for directory in ["deps", "build", ".fingerprint"] {
            let cache = profile.join(directory);
            std::fs::create_dir(&cache).unwrap();
            assert!(reusable_profile(&profile), "cache: {directory}");
            assert_eq!(profile_directories(&target).unwrap(), vec![profile.clone()]);
            std::fs::remove_dir(cache).unwrap();
        }
        assert!(profile_directories(&target).unwrap().is_empty());
    }

    // Cloning and promotion require the process working-directory probe, unavailable on Windows.
    #[cfg(unix)]
    #[test]
    fn rust_seed_legacy_and_nested_build_layouts_survive_clone_and_promotion() {
        for with_deps in [true, false] {
            let f = fixture();
            let profiles = ["debug", "aarch64-apple-darwin/debug"];
            let artifacts = [
                ("build/helper/hash/out/test-helper", "test executable"),
                (".fingerprint/helper-hash/test-helper", "fingerprint"),
            ];
            for profile in profiles {
                let root = f.source.join(profile);
                if !with_deps {
                    std::fs::remove_dir_all(root.join("deps")).unwrap();
                }
                for (relative, contents) in artifacts {
                    let path = root.join(relative);
                    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                    std::fs::write(path, contents).unwrap();
                }
                std::fs::write(
                    root.join("build/helper/hash/out/test-helper.codesign-stamp"),
                    "stale inode",
                )
                .unwrap();
            }
            age_tree(&f.source);
            let (seeded, notice) = run(&f);
            assert!(seeded, "deps={with_deps}: {notice}");
            for profile in profiles {
                let root = f.worktree.join("target").join(profile);
                for (relative, contents) in artifacts {
                    assert_eq!(
                        std::fs::read_to_string(root.join(relative)).unwrap(),
                        contents
                    );
                }
                assert_eq!(root.join("deps").exists(), with_deps);
                assert!(!root
                    .join("build/helper/hash/out/test-helper.codesign-stamp")
                    .exists());
            }

            age_tree(&f.worktree.join("target"));
            let result = super::super::purge_task_build_output(
                &worker(&f),
                "bg_layout",
                10,
                &[("target".into(), f.worktree.join("target"))],
                true,
            );
            assert_eq!(result.deletions, vec![("target".into(), 0)]);
            assert!(result
                .seed_notices
                .iter()
                .any(|notice| notice.contains("promoted task")));
            assert!(!f.worktree.join("target").exists());
            let store = super::super::rust_seed::SeedStore::lock(&f.repo, &f.worktree).unwrap();
            assert_eq!(store.receipt().unwrap().unwrap().source_task, "bg_layout");
            drop(store);
            let (seeded, notice) = run(&f);
            assert!(seeded, "promoted deps={with_deps}: {notice}");
            for profile in profiles {
                let root = f.worktree.join("target").join(profile);
                for (relative, contents) in artifacts {
                    assert_eq!(
                        std::fs::read_to_string(root.join(relative)).unwrap(),
                        contents
                    );
                }
                assert_eq!(root.join("deps").exists(), with_deps);
            }
        }
    }

    #[test]
    fn rust_seed_never_falls_back_to_primary_build_output() {
        let f = fixture();
        std::fs::remove_file(f.source.parent().unwrap().join("receipt.json")).unwrap();
        std::fs::rename(&f.source, f.repo.join("target")).unwrap();
        let (seeded, notice) = run(&f);
        assert!(!seeded, "{notice}");
        assert!(notice.contains("no core-owned Rust build seed"), "{notice}");
        assert!(!f.worktree.join("target").exists());
    }

    #[test]
    fn rust_seed_checkout_targets_ignore_ambient_cargo_directories() {
        const TEST: &str = "worktree::rust_hydration::tests::rust_seed_checkout_targets_ignore_ambient_cargo_directories";
        const CHILD: &str = "PREFRONTAL_RUST_SEED_ENV_TEST_CHILD";
        const CWD_UNAVAILABLE: &str = "process cwd probe unavailable";
        if std::env::var_os(CHILD).is_none() {
            // Do not mutate environment shared by parallel tests. Give the child
            // two unrelated, actively written targets that are not fixture output.
            let temp = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
            let target = temp.path().join("live-cargo-target");
            let build_target = temp.path().join("live-cargo-build-target");
            for root in [&target, &build_target] {
                std::fs::create_dir_all(root.join("debug/deps")).unwrap();
                std::fs::write(root.join("debug/deps/ambient.rlib"), "unrelated live build")
                    .unwrap();
            }
            let output =
                std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                    .args(["--exact", TEST, "--nocapture"])
                    .env(CHILD, "1")
                    .env("CARGO_TARGET_DIR", target)
                    .env("CARGO_BUILD_TARGET_DIR", build_target)
                    .output()
                    .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed; 0 failed"),
                "isolated environment test: {stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        let f = fixture();
        // Use only a native profile so the test reaches the working-directory check
        // without discovering a compiler for a cross-compiled profile.
        std::fs::remove_dir_all(f.source.join("aarch64-apple-darwin")).unwrap();
        for name in ["CARGO_TARGET_DIR", "CARGO_BUILD_TARGET_DIR"] {
            let ambient = PathBuf::from(std::env::var_os(name).unwrap());
            let activity = crate::worktree_runtime::activity::seed_snapshot(
                &ambient.join("debug"),
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap_err();
            let expected = if cfg!(windows) {
                CWD_UNAVAILABLE
            } else {
                "recent write"
            };
            assert!(
                activity.contains(expected),
                "ambient target must be unsafe: {activity}"
            );
        }
        assert_eq!(
            super::super::configured_local_build_directory(&f.worktree),
            None
        );
        let (seeded, notice) = run(&f);
        if cfg!(windows) {
            assert!(!seeded && notice.contains(CWD_UNAVAILABLE), "{notice}");
            assert!(!f.worktree.join("target").exists());
        } else {
            assert!(seeded, "{notice}");
            assert_eq!(
                std::fs::read(f.worktree.join("target/debug/deps/dependency.rlib")).unwrap(),
                b"cached dependency"
            );
            assert!(!f.worktree.join("target/debug/deps/ambient.rlib").exists());
            std::fs::remove_dir_all(f.worktree.join("target")).unwrap();
        }

        // The checkout's target-dir override takes precedence even when this
        // process's Cargo environment points at an absolute target elsewhere.
        for root in [&f.repo, &f.worktree] {
            std::fs::create_dir(root.join(".cargo")).unwrap();
            std::fs::write(
                root.join(".cargo/config.toml"),
                "[build]\ntarget-dir = \"artifacts\"\n",
            )
            .unwrap();
        }
        assert_eq!(
            super::super::configured_local_build_directory(&f.worktree),
            Some("artifacts".into())
        );
        let mut wt = worker(&f);
        let config = super::super::WorktreesConfig {
            hydrate_copy: vec!["target".into()],
            ..Default::default()
        };
        super::super::hydrate_task_worktree_with_remote(
            &mut wt,
            &config,
            None,
            None,
            super::super::ExistingDependencies::MayReplace,
        );
        if cfg!(windows) {
            assert!(!wt.hydrated_paths.contains(&"artifacts".into()));
            assert!(
                wt.hydration_errors
                    .iter()
                    .any(|error| error.contains(CWD_UNAVAILABLE)),
                "{:?}",
                wt.hydration_errors
            );
            assert!(!f.worktree.join("artifacts").exists());
            // Emulate a worker build so cache discovery still checks the configured path.
            std::fs::create_dir_all(f.worktree.join("artifacts/debug/deps")).unwrap();
            std::fs::write(f.worktree.join("artifacts/debug/deps/local.rlib"), b"built").unwrap();
        } else {
            assert!(
                wt.hydrated_paths.contains(&"artifacts".into()),
                "{:?}",
                wt.hydration_errors
            );
            assert_eq!(
                std::fs::read(f.worktree.join("artifacts/debug/deps/dependency.rlib")).unwrap(),
                b"cached dependency"
            );
        }
        assert!(!f.worktree.join("target").exists());
        assert!(super::super::terminal_worktree_cache_directories(&wt)
            .iter()
            .any(|(name, path)| name == "artifacts" && path == &f.worktree.join("artifacts")));
    }

    fn worker(f: &Fixture) -> super::super::TaskWorktree {
        let mut worker = super::super::plan_task_worktree(
            &super::super::WorktreesConfig {
                root: Some(
                    f._temp
                        .path()
                        .join("container")
                        .to_string_lossy()
                        .into_owned(),
                ),
                ..Default::default()
            },
            "bg_seed",
            "seed",
            f.repo.to_str().unwrap(),
        )
        .unwrap()
        .unwrap();
        worker.path = f.worktree.to_string_lossy().into_owned();
        worker.pending_create = false;
        worker
    }

    // Promotion requires the process working-directory probe, unavailable on Windows.
    #[cfg(unix)]
    #[test]
    fn native_seed_promotion_without_rustc_on_service_path() {
        if !super::super::isolated_git_identity_process(
            "worktree::rust_hydration::tests::native_seed_promotion_without_rustc_on_service_path",
        ) {
            return;
        }
        // isolated_git_identity_process runs only this test in a child with a
        // scratch HOME. Its PATH change cannot affect tests in the parent process.
        std::env::set_var("PATH", "/usr/bin:/bin");
        let f = fixture();
        std::fs::create_dir_all(f.worktree.join("target/debug/deps")).unwrap();
        std::fs::write(f.worktree.join("target/debug/deps/native.rlib"), "finished").unwrap();
        age_tree(&f.worktree.join("target"));
        let wt = worker(&f);
        let directories = [("target".into(), f.worktree.join("target"))];
        let result =
            super::super::purge_task_build_output(&wt, "bg_native", 10, &directories, true);
        assert!(
            !f.worktree.join("target").exists(),
            "native output must be promoted or purged: {result:?}"
        );

        // A Rust build seed is a reusable target directory for future workers.
        // If its store cannot be opened, inactive worker output must still be deleted.
        std::fs::remove_dir_all(f._temp.path().join(".rust-build-seeds")).unwrap();
        std::fs::write(
            f._temp.path().join(".rust-build-seeds"),
            "unavailable store",
        )
        .unwrap();
        std::fs::create_dir_all(f.worktree.join("target/debug/deps")).unwrap();
        std::fs::write(f.worktree.join("target/debug/deps/native.rlib"), "finished").unwrap();
        age_tree(&f.worktree.join("target"));
        let result =
            super::super::purge_task_build_output(&wt, "bg_native", 20, &directories, true);
        assert!(
            !f.worktree.join("target").exists(),
            "seed failure must fall back to disposal: {result:?}"
        );
        let diagnostics = crate::worktree_runtime::cache_diagnostics::snapshot();
        assert!(
            diagnostics["recent"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["taskId"] == "bg_native"
                    && entry["stage"] == "promotion"
                    && entry["reason"] == "seed_unavailable"
                    && entry["path"] == f.worktree.join("target").to_string_lossy().as_ref()),
            "seed errors must identify their task, output path and stage: {diagnostics}"
        );
    }

    // The repaired compiler fixture is a POSIX shell executable.
    #[cfg(unix)]
    #[test]
    fn seed_discovery_retries_after_repair() {
        if !super::super::isolated_git_identity_process(
            "worktree::rust_hydration::tests::seed_discovery_retries_after_repair",
        ) {
            return;
        }
        let f = fixture();
        std::env::set_var("PATH", "/usr/bin:/bin");
        let target = f.worktree.join("target");
        std::fs::create_dir_all(target.join("aarch64-apple-darwin/debug/deps")).unwrap();
        let compiler = f._temp.path().join("installed-rustc");
        std::fs::create_dir(f.worktree.join(".cargo")).unwrap();
        std::fs::write(
            f.worktree.join(".cargo/config.toml"),
            format!("[build]\nrustc = '{}'\n", compiler.display()),
        )
        .unwrap();
        assert!(
            profile_directories(&target).is_err(),
            "missing compiler must be a retryable discovery error"
        );
        age_tree(&target);
        let wt = worker(&f);
        let directories = [("target".into(), target.clone())];
        let unavailable = super::super::purge_task_build_output(
            &wt,
            "bg_compiler_repair",
            10,
            &directories,
            true,
        );
        assert!(
            !target.exists(),
            "unavailable compiler must fall back to safe disposal: {unavailable:?}"
        );
        let diagnostics = crate::worktree_runtime::cache_diagnostics::snapshot();
        assert!(
            diagnostics["recent"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["taskId"] == "bg_compiler_repair"
                    && entry["reason"] == "seed_unavailable"
                    && entry["detail"].as_str().unwrap().contains("compiler")),
            "compiler failure must have structured task attribution: {diagnostics}"
        );
        std::fs::create_dir_all(target.join("aarch64-apple-darwin/debug/deps")).unwrap();
        std::fs::write(
            &compiler,
            "#!/bin/sh\ntest -d target/aarch64-apple-darwin/debug/deps || exit 1\nprintf 'aarch64-apple-darwin\\n'\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&compiler, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let profiles = profile_directories(&target).expect("discovery must retry after repair");
        assert_eq!(profiles, vec![target.join("aarch64-apple-darwin/debug")]);
        age_tree(&target);
        let repaired = super::super::purge_task_build_output(
            &wt,
            "bg_compiler_repair",
            20,
            &directories,
            true,
        );
        assert!(
            !target.exists()
                && repaired
                    .seed_notices
                    .iter()
                    .any(|notice| notice.contains("promoted task")),
            "repaired compiler must be retried for promotion: {repaired:?}"
        );
    }

    #[test]
    fn rust_seed_store_is_shared_across_execution_digest_folders() {
        use super::super::rust_seed::SeedStore;

        let f = fixture();
        let pool_seed = SeedStore::lock(&f.repo, &f.worktree).unwrap().target();
        let project = f.worktree.parent().unwrap();
        for hex in ["a", "b"] {
            let digest = project.join(hex.repeat(64));
            std::fs::create_dir(&digest).unwrap();
            let store = SeedStore::lock(&f.repo, &digest.join("worker")).unwrap();
            assert_eq!(store.target(), pool_seed);
            assert!(!digest.join(".rust-build-seeds").exists());
        }
    }

    #[test]
    fn rust_seed_purge_removes_only_the_disabled_repository_seed() {
        use super::super::{rust_seed, WorktreesConfig};
        use crate::worktree_runtime::activity::with_seed_cwd_probe;
        use prefrontal_core::manager::store::ManagerTaskStore;

        let f = fixture();
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "remote-build-seed-policy",
                f.repo.with_file_name("seed-policy.db").to_string_lossy(),
            ))
            .unwrap();
        let config = WorktreesConfig::default();
        let repo = f.repo.to_str().unwrap();
        assert!(rust_seed::enabled(repo, &config, &store));
        store
            .save_module_config(
                &crate::remote_workspaces::config_key(repo),
                r#"{"enabled":true}"#,
                1,
            )
            .unwrap();

        let other_repo = f.repo.with_file_name("another-repo");
        std::fs::create_dir(&other_repo).unwrap();
        let other = rust_seed::SeedStore::lock(&other_repo, &f.worktree)
            .unwrap()
            .target();
        std::fs::create_dir_all(&other).unwrap();
        std::fs::write(other.join("cache"), b"other repository").unwrap();
        let target = f.worktree.join("target");
        std::fs::create_dir_all(target.join("debug/deps")).unwrap();
        let artifact = target.join("debug/deps/worker.rlib");
        std::fs::write(&artifact, b"not a seed").unwrap();
        let cargo_lock = std::fs::File::create(target.join("debug/.cargo-lock")).unwrap();
        age_tree(&target);

        let held = rust_seed::SeedStore::lock(&f.repo, &f.worktree).unwrap();
        rust_seed::remove_disabled_seed(&worker(&f));
        assert!(f.source.is_dir(), "a clone can still be using the seed");
        drop(held);

        let purge = || {
            super::super::purge_task_build_output(
                &worker(&f),
                "bg_disabled",
                10,
                &[("target".into(), target.clone())],
                rust_seed::enabled(repo, &config, &store),
            )
        };
        let profile = target.join("debug");
        with_seed_cwd_probe(&profile, Ok(None), || {
            cargo_lock.try_lock().unwrap();
            let deferred = purge();
            assert!(deferred.retry);
            assert!(deferred.deletions.is_empty());
            assert!(deferred.seed_notices[0].contains("cargo artifact lock is busy"));
            assert_eq!(std::fs::read(&artifact).unwrap(), b"not a seed");
        });
        drop(cargo_lock);
        let result = if cfg!(any(target_os = "linux", target_os = "macos")) {
            purge()
        } else {
            with_seed_cwd_probe(&profile, Ok(None), purge)
        };
        assert!(
            result.seed_notices.is_empty(),
            "inactive output must not be promoted or deferred: {:?}",
            result.seed_notices
        );
        assert!(!result.retry);
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert!(!target.exists(), "the checkout's target must be purged");
        assert!(
            !f.source.parent().unwrap().exists(),
            "remove the entire owned seed folder"
        );
        assert_eq!(
            std::fs::read(other.join("cache")).unwrap(),
            b"other repository"
        );
    }

    #[test]
    fn rust_seed_disabled_purge_keeps_output_when_cwd_probe_is_unavailable() {
        use crate::worktree_runtime::activity::with_seed_cwd_probe;

        let f = fixture();
        let target = f.worktree.join("target");
        let artifact = target.join("debug/deps/worker.rlib");
        std::fs::create_dir_all(artifact.parent().unwrap()).unwrap();
        std::fs::write(&artifact, b"keep unverified output").unwrap();
        age_tree(&target);

        let result =
            with_seed_cwd_probe(&target.join("debug"), Err("fixture probe failed"), || {
                super::super::purge_task_build_output(
                    &worker(&f),
                    "bg_disabled_unavailable_probe",
                    10,
                    &[("target".into(), target.clone())],
                    false,
                )
            });
        assert!(result.retry);
        assert!(result.deletions.is_empty());
        assert_eq!(
            result.seed_notices,
            ["Rust build seed: promotion deferred: process cwd probe unavailable: fixture probe failed"]
        );
        assert_eq!(std::fs::read(artifact).unwrap(), b"keep unverified output");
        assert!(!f.source.parent().unwrap().exists());
    }

    // Cloning and promotion require the process working-directory probe, unavailable on Windows.
    #[cfg(unix)]
    #[test]
    fn rust_seed_purge_promotes_newest_finished_target_and_new_worktrees_clone_it() {
        let f = fixture();
        let wt = worker(&f);
        assert!(run(&f).0);
        age_tree(&f.worktree.join("target"));
        let directories = [("target".into(), f.worktree.join("target"))];
        let result = super::super::purge_task_build_output(&wt, "bg_old", 10, &directories, true);
        assert_eq!(result.deletions, vec![("target".into(), 0)]);
        assert!(!f.worktree.join("target").exists());
        let store = super::super::rust_seed::SeedStore::lock(&f.repo, &f.worktree).unwrap();
        let first = store.receipt().unwrap().unwrap();
        assert_eq!(first.source_task, "bg_old");
        assert_eq!(first.base_commit, wt.base_sha);
        assert_eq!(
            first.lock_digest,
            super::super::rust_seed::lock_digest(&f.worktree)
        );
        let seed_path = store.target();
        drop(store);
        // The newly promoted output replaces the initial fixture seed.
        let (seeded, notice) = run(&f);
        assert!(seeded, "{notice}");
        assert!(notice.contains("source task bg_old"), "{notice}");
        std::fs::write(
            f.worktree.join("target/debug/deps/dependency.rlib"),
            "newest worker",
        )
        .unwrap();
        age_tree(&f.worktree.join("target"));
        let result = super::super::purge_task_build_output(&wt, "bg_new", 20, &directories, true);
        assert_eq!(result.deletions.len(), 1);
        let store = super::super::rust_seed::SeedStore::lock(&f.repo, &f.worktree).unwrap();
        assert_eq!(store.receipt().unwrap().unwrap().source_task, "bg_new");
        assert_eq!(
            std::fs::read(seed_path.join("debug/deps/dependency.rlib")).unwrap(),
            b"newest worker"
        );
        drop(store);
        assert!(run(&f).0);
        std::fs::write(
            f.worktree.join("target/debug/deps/dependency.rlib"),
            "older finished worker",
        )
        .unwrap();
        age_tree(&f.worktree.join("target"));
        let result =
            super::super::purge_task_build_output(&wt, "bg_late_old", 15, &directories, true);
        assert_eq!(result.deletions.len(), 1);
        assert!(!f.worktree.join("target").exists());
        assert_eq!(
            std::fs::read(seed_path.join("debug/deps/dependency.rlib")).unwrap(),
            b"newest worker"
        );
        let (seeded, notice) = run(&f);
        assert!(seeded && notice.contains("source task bg_new"), "{notice}");
        assert_eq!(
            std::fs::read(f.worktree.join("target/debug/deps/dependency.rlib")).unwrap(),
            b"newest worker"
        );
    }

    /// A sweep that runs while a promotion is in flight must leave its folders
    /// alone: the `incoming` folder the worker's target was moved into, and the
    /// old seed the retire thread has renamed to `retired` and not yet deleted.
    /// Promotion requires the process working-directory probe, unavailable on Windows.
    #[cfg(unix)]
    #[test]
    fn an_in_flight_promotion_keeps_its_folders_through_a_concurrent_seed_sweep() {
        use super::super::rust_seed::{promotion_hooks, sweep, SeedStore};

        let f = fixture();
        let wt = worker(&f);
        let seeds = f._temp.path().join(".rust-build-seeds");
        let physical = f._temp.path().canonicalize().unwrap();
        let containers = [(physical.clone(), physical.clone())];
        let folders = |seeds: &Path, kind: &str| -> Vec<String> {
            let mut names: Vec<_> = std::fs::read_dir(seeds)
                .unwrap()
                .filter_map(Result::ok)
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .filter(|name| name.contains(kind))
                .collect();
            names.sort();
            names
        };
        let staged = std::sync::Arc::new(std::sync::Mutex::new(None));
        {
            let (staged, hook_seeds, containers) =
                (staged.clone(), seeds.clone(), containers.clone());
            promotion_hooks::on_staged(&seeds, move || {
                sweep(&containers[0].1, &containers, crate::clock::now_ms());
                *staged.lock().unwrap() = Some(folders(&hook_seeds, ".incoming-"));
            });
        }
        let release_retire = promotion_hooks::gate_retire(&seeds);

        // A finished worker's own build output, newer than the fixture's seed.
        std::fs::create_dir_all(f.worktree.join("target/debug/deps")).unwrap();
        std::fs::write(f.worktree.join("target/debug/deps/worker.rlib"), "finished").unwrap();
        age_tree(&f.worktree.join("target"));
        let directories = [("target".into(), f.worktree.join("target"))];
        let result =
            super::super::purge_task_build_output(&wt, "bg_in_flight", 10, &directories, true);
        assert!(
            result
                .seed_notices
                .iter()
                .any(|notice| notice.contains("promoted task bg_in_flight")),
            "{result:?}"
        );
        let incoming = staged.lock().unwrap().take().expect("the staged hook ran");
        assert_eq!(
            incoming.len(),
            1,
            "a sweep during publication keeps the incoming folder"
        );

        let retired = folders(&seeds, ".retired-");
        assert_eq!(retired.len(), 1, "the retire thread is still held");
        sweep(&physical, &containers, crate::clock::now_ms());
        assert_eq!(
            folders(&seeds, ".retired-"),
            retired,
            "a sweep keeps the folder the retire thread is deleting"
        );

        drop(release_retire);
        let deadline = Instant::now() + Duration::from_secs(30);
        while !folders(&seeds, ".retired-").is_empty() {
            assert!(Instant::now() < deadline, "the retire thread finished");
            std::thread::sleep(Duration::from_millis(10));
        }
        let store = SeedStore::lock(&f.repo, &f.worktree).unwrap();
        assert_eq!(
            store.receipt().unwrap().unwrap().source_task,
            "bg_in_flight"
        );
    }

    #[test]
    fn rust_seed_saved_output_requires_a_debug_profile() {
        let f = fixture();
        std::fs::remove_dir_all(f.source.join("debug")).unwrap();
        std::fs::remove_dir_all(f.source.join("aarch64-apple-darwin")).unwrap();
        std::fs::create_dir_all(f.source.join("release/deps")).unwrap();
        std::fs::write(f.source.join("release/deps/library.rlib"), "release").unwrap();
        let (seeded, notice) = run(&f);
        assert!(!seeded, "{notice}");
        assert!(notice.contains("no Cargo debug profile output"), "{notice}");
        assert!(!f.worktree.join("target").exists());
    }

    // The initial clone requires the process working-directory probe, unavailable on Windows.
    #[cfg(unix)]
    #[test]
    fn rust_seed_clone_and_promotion_share_one_nonblocking_lock() {
        let f = fixture();
        assert!(run(&f).0);
        age_tree(&f.worktree.join("target"));
        let store = super::super::rust_seed::SeedStore::lock(&f.repo, &f.worktree).unwrap();
        let wt = worker(&f);
        let result = super::super::purge_task_build_output(
            &wt,
            "bg_busy",
            10,
            &[("target".into(), f.worktree.join("target"))],
            true,
        );
        assert!(result.deletions.is_empty());
        assert!(result.seed_notices[0].contains("repository seed is busy"));
        assert!(f.worktree.join("target").exists());
        std::fs::remove_dir_all(f.worktree.join("target")).unwrap();
        let (seeded, notice) = run(&f);
        assert!(
            !seeded && notice.contains("repository seed is busy"),
            "{notice}"
        );
        assert_eq!(
            store.receipt().unwrap().unwrap().source_task,
            "fixture-worker"
        );
    }

    // The initial clone requires the process working-directory probe, unavailable on Windows.
    #[cfg(unix)]
    #[test]
    fn rust_seed_recent_worker_activity_is_not_promoted_or_purged() {
        let f = fixture();
        assert!(run(&f).0);
        age_tree(&f.worktree.join("target"));
        std::fs::write(
            f.worktree.join("target/debug/deps/dependency.rlib"),
            "active worker build",
        )
        .unwrap();
        let result = super::super::purge_task_build_output(
            &worker(&f),
            "bg_active",
            10,
            &[("target".into(), f.worktree.join("target"))],
            true,
        );
        assert!(result.deletions.is_empty());
        assert!(result.seed_notices[0].contains("recent write"));
        assert!(f.worktree.join("target").exists());
        let store = super::super::rust_seed::SeedStore::lock(&f.repo, &f.worktree).unwrap();
        assert_eq!(
            store.receipt().unwrap().unwrap().source_task,
            "fixture-worker"
        );
    }

    #[cfg(unix)]
    #[test]
    fn rust_seed_live_worker_cargo_is_not_promoted_or_purged() {
        use std::io::BufRead;
        use std::os::fd::AsRawFd;
        let f = fixture();
        assert!(run(&f).0);
        age_tree(&f.worktree.join("target"));
        let lock = std::fs::File::open(f.worktree.join("target/debug/.cargo-build-lock")).unwrap();
        assert_eq!(
            unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
            0
        );
        let mut child = std::process::Command::new("cargo")
            .args(["check", "--locked", "--offline", "--manifest-path"])
            // The readiness probe below reads Cargo's text, not terminal escapes.
            .env("CARGO_TERM_COLOR", "never")
            .env("RUSTC_WRAPPER", "")
            .env("CARGO_BUILD_RUSTC_WRAPPER", "")
            // An inherited build-dir setting moves Cargo's build lock out of the fixture's
            // target/debug, so the child would never wait on the lock this test holds.
            .env_remove("CARGO_BUILD_BUILD_DIR")
            .arg(f.worktree.join("Cargo.toml"))
            .arg("--target-dir")
            .arg(f.worktree.join("target"))
            .stderr(std::process::Stdio::piped())
            .current_dir(f.worktree.join("target/debug"))
            .spawn()
            .unwrap();
        let stderr = child.stderr.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(std::io::BufReader::new(stderr).lines().any(|line| {
                line.is_ok_and(|line| line.contains("Blocking waiting for file lock"))
            }));
        });
        let blocked = rx.recv_timeout(Duration::from_secs(5));
        let result = super::super::purge_task_build_output(
            &worker(&f),
            "bg_live",
            10,
            &[("target".into(), f.worktree.join("target"))],
            true,
        );
        let _ = child.kill();
        let _ = child.wait();
        assert_eq!(blocked, Ok(true));
        assert!(result.deletions.is_empty());
        assert!(
            result.seed_notices[0].contains("live cargo/compiler")
                || result.seed_notices[0].contains("recent write")
                || result.seed_notices[0].contains("artifact lock is busy"),
            "{}",
            result.seed_notices[0]
        );
        assert!(f.worktree.join("target").exists());
        let store = super::super::rust_seed::SeedStore::lock(&f.repo, &f.worktree).unwrap();
        assert_eq!(
            store.receipt().unwrap().unwrap().source_task,
            "fixture-worker"
        );
    }

    // Cloning requires the process working-directory probe, unavailable on Windows.
    #[cfg(unix)]
    #[test]
    fn rust_seed_different_lockfile_is_reusable_and_digest_is_reported() {
        let f = fixture();
        std::fs::write(f.worktree.join("Cargo.lock"), "version = 3\n").unwrap();
        let (seeded, notice) = run(&f);
        assert!(seeded, "{notice}");
        assert!(
            notice.contains(&super::super::rust_seed::lock_digest(&f.repo).unwrap()),
            "{notice}"
        );
        assert!(f
            .worktree
            .join("target/debug/deps/dependency.rlib")
            .exists());
    }

    // The process working-directory probe must succeed before the recent-write check.
    #[cfg(unix)]
    #[test]
    fn rust_seed_recent_nested_write_starts_empty() {
        let f = fixture();
        std::fs::write(f.source.join("debug/deps/dependency.rlib"), "new output").unwrap();
        let (seeded, notice) = run(&f);
        assert!(!seeded, "{notice}");
        assert!(notice.contains("recent write under"), "{notice}");
        assert!(!f.worktree.join("target").exists());
    }

    #[cfg(unix)]
    #[test]
    fn rust_seed_unrelated_target_activity_is_excluded_but_debug_activity_blocks() {
        let f = fixture();
        for relative in [
            "role-material-fixtures/debug",
            "sibling-target/debug",
            "test-rig/debug",
        ] {
            std::fs::create_dir_all(f.source.join(relative)).unwrap();
            std::fs::write(f.source.join(relative).join("fresh"), "unrelated activity").unwrap();
        }
        let (seeded, notice) = run(&f);
        if !seeded && notice.contains("CoW unavailable") && !cfg!(target_os = "macos") {
            assert!(!f.worktree.join("target").exists());
            return;
        }
        assert!(seeded, "unrelated target activity must not block: {notice}");
        for relative in ["role-material-fixtures", "sibling-target", "test-rig"] {
            assert!(!f.worktree.join("target").join(relative).exists());
        }
        let purged = super::super::purge_terminal_worktree_caches(&[(
            "target".into(),
            f.worktree.join("target"),
        )]);
        assert!(purged.errors.is_empty());
        std::fs::write(
            f.source.join("debug/deps/dependency.rlib"),
            "active debug build",
        )
        .unwrap();
        let (seeded, notice) = run(&f);
        assert!(!seeded, "{notice}");
        assert!(notice.contains("recent write under"), "{notice}");
        assert!(!f.worktree.join("target").exists());
    }

    #[cfg(unix)]
    #[test]
    fn rust_seed_live_saved_output_cargo_starts_empty_with_reason() {
        use std::io::BufRead;
        use std::os::fd::AsRawFd;
        let f = fixture();
        let lock = std::fs::File::open(f.source.join("debug/.cargo-build-lock")).unwrap();
        assert_eq!(
            unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
            0
        );
        let mut child = std::process::Command::new("cargo")
            .args(["check", "--locked", "--offline", "--manifest-path"])
            .env("CARGO_TERM_COLOR", "never")
            .env("RUSTC_WRAPPER", "")
            .env("CARGO_BUILD_RUSTC_WRAPPER", "")
            // See rust_seed_live_worker_cargo_is_not_promoted_or_purged: keep Cargo's build
            // lock in the fixture's target/debug.
            .env_remove("CARGO_BUILD_BUILD_DIR")
            .arg(f.repo.join("Cargo.toml"))
            .arg("--target-dir")
            .arg(&f.source)
            .stderr(std::process::Stdio::piped())
            .current_dir(f.source.join("debug"))
            .spawn()
            .unwrap();
        let stderr = child.stderr.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let blocked = std::io::BufReader::new(stderr)
                .lines()
                .any(|line| line.is_ok_and(|line| line.contains("Blocking waiting for file lock")));
            let _ = tx.send(blocked);
        });
        let blocked = rx.recv_timeout(Duration::from_secs(5));
        let result = run(&f);
        let _ = child.kill();
        let _ = child.wait();
        assert_eq!(
            blocked,
            Ok(true),
            "cargo must be alive and waiting on the fixture lock"
        );
        assert!(!result.0, "{}", result.1);
        assert!(
            result.1.contains("live cargo/compiler")
                || result.1.contains("recent write")
                || result.1.contains("artifact lock is busy"),
            "{}",
            result.1
        );
        assert!(!f.worktree.join("target").exists());
    }

    #[cfg(unix)]
    #[test]
    fn rust_seed_busy_artifact_lock_starts_empty() {
        use std::os::fd::AsRawFd;
        let f = fixture();
        let lock = std::fs::File::open(f.source.join("debug/.cargo-build-lock")).unwrap();
        assert_eq!(
            unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
            0
        );
        let (seeded, notice) = run(&f);
        assert!(!seeded, "{notice}");
        assert!(notice.contains("artifact lock is busy"), "{notice}");
        assert!(!f.worktree.join("target").exists());
    }

    #[test]
    fn rust_seed_deadline_cannot_publish_late_output() {
        let f = fixture();
        let start = Instant::now();
        let (seeded, notice) = seed_with_budget(
            f.repo.to_str().unwrap(),
            f.worktree.to_str().unwrap(),
            "target",
            Duration::ZERO,
            None,
        );
        assert!(!seeded, "{notice}");
        assert!(notice.contains("deadline"), "{notice}");
        assert!(start.elapsed() < Duration::from_secs(1));
        assert!(!f.worktree.join("target").exists());
    }

    #[cfg(unix)]
    #[test]
    fn rust_seed_cow_clone_prunes_run_state_and_purge_leaves_saved_output_intact() {
        use std::os::unix::fs::MetadataExt;
        let f = fixture();
        #[cfg(target_os = "macos")]
        let clone_probe = {
            let original = f.source.join("debug/deps/cow-probe.rlib");
            let mut state = 0x1234_5678u32;
            let data = (0..256 * 1024)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 17;
                    state ^= state << 5;
                    state as u8
                })
                .collect::<Vec<_>>();
            std::fs::write(&original, data).unwrap();
            assert!(
                super::super::apfs_private_bytes(&original).unwrap() > 0,
                "probe must own physical blocks before cloning"
            );
            age_tree(&f.source);
            f.worktree.join("target/debug/deps/cow-probe.rlib")
        };
        let (seeded, notice) = run(&f);
        if !seeded && notice.contains("CoW unavailable") && !cfg!(target_os = "macos") {
            // Filesystems without FICLONE must start empty, never byte-copy.
            assert!(!f.worktree.join("target").exists());
            eprintln!("CoW unsupported on test filesystem: {notice}");
            return;
        }
        assert!(seeded, "{notice}");
        #[cfg(target_os = "macos")]
        assert_eq!(
            super::super::apfs_private_bytes(&clone_probe),
            Some(0),
            "APFS clone must share data blocks, not byte-copy them"
        );
        let backend = if cfg!(target_os = "macos") {
            "apfs"
        } else {
            "linux-reflink"
        };
        assert!(notice.contains(&format!("via {backend}")), "{notice}");
        let original = f.source.join("debug/deps/dependency.rlib");
        let cloned = f.worktree.join("target/debug/deps/dependency.rlib");
        assert_eq!(std::fs::read(&cloned).unwrap(), b"cached dependency");
        assert_ne!(
            original.metadata().unwrap().ino(),
            cloned.metadata().unwrap().ino(),
            "must not hard-link the saved seed"
        );
        std::fs::write(&cloned, "worker output").unwrap();
        assert_eq!(std::fs::read(&original).unwrap(), b"cached dependency");
        assert!(!f.worktree.join("target/debug/incremental").exists());
        assert!(!f
            .worktree
            .join("target/aarch64-apple-darwin/debug/incremental")
            .exists());
        assert!(!f.worktree.join("target/rust-test-gate").exists());
        assert!(!f
            .worktree
            .join("target/debug/deps/test-bin.codesign-stamp")
            .exists());
        assert!(!f
            .worktree
            .join("target/debug/deps/test-bin.codesign-stamp.lock")
            .exists());
        assert!(f.source.join("debug/deps/test-bin.codesign-stamp").exists());
        assert!(f.source.join("rust-test-gate/warmed-cdhashes").exists());
        let purged = super::super::purge_terminal_worktree_caches(&[(
            "target".into(),
            f.worktree.join("target"),
        )]);
        assert!(purged.errors.is_empty(), "{:?}", purged.errors);
        assert_eq!(purged.deletions.len(), 1);
        assert!(!f.worktree.join("target").exists());
        assert_eq!(std::fs::read(original).unwrap(), b"cached dependency");
    }
}
