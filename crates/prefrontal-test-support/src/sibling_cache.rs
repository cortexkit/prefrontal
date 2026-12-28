//! Shared executable cache for real-sibling integration tests.

use crate::test_daemon::is_under_mounted_volume;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;

fn git(repo: &Path, args: &[&str]) -> Vec<u8> {
    let output = crate::snapshot_git_command(repo)
        .args(args)
        .output()
        .expect("run git for sibling identity");
    assert!(
        output.status.success(),
        "git {args:?} failed in {} ({}):\n{}",
        repo.display(),
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

/// Content identity, independent of the prefrontal checkout invoking the build.
/// Include untracked, non-ignored files as well as staged and unstaged changes:
/// a dirty boolean alone would reuse a binary after a second local edit.
pub fn sibling_revision(repo: &Path) -> String {
    let head = String::from_utf8(git(repo, &["rev-parse", "HEAD"])).unwrap();
    let mut contents = git(repo, &["diff", "HEAD", "--binary", "--no-ext-diff"]);
    for name in git(repo, &["ls-files", "--others", "--exclude-standard", "-z"])
        .split(|byte| *byte == 0)
        .filter(|name| !name.is_empty())
    {
        let name = std::str::from_utf8(name).expect("UTF-8 sibling file name");
        let bytes = std::fs::read(repo.join(name)).expect("read untracked sibling file");
        contents.extend_from_slice(&(name.len() as u64).to_le_bytes());
        contents.extend_from_slice(name.as_bytes());
        contents.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        contents.extend(bytes);
    }
    if contents.is_empty() {
        return head.trim().to_owned();
    }
    format!("{}-dirty-{}", head.trim(), hash_contents(&contents))
}

fn hash_contents(contents: &[u8]) -> String {
    let mut child = prefrontal_process::native_git_command()
        .args(["hash-object", "--stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("hash sibling changes");
    child.stdin.take().unwrap().write_all(contents).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

/// A user-owned cache outside all checkouts. Pin source materialization continues
/// to use its existing layout; only compiled executables are shared here.
pub fn sibling_cache_root() -> PathBuf {
    let root = std::env::var_os("PREFRONTAL_TEST_SIBLING_CACHE_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var_os("HOME").expect("HOME for sibling build cache"))
                .join(".cache/prefrontal/sibling-target")
        });
    ensure_sibling_cache_is_internal(&root);
    root
}

/// Resolve an immutable executable, building only on a cache miss. `revision`
/// may be an explicit pin rather than the live checkout's HEAD. The builder
/// receives a staging Cargo target directory and must produce `debug/<bin>`.
/// A sibling-wide OS lock protects published targets from pruning while readers
/// stage them. Only publication and pruning need exclusive access.
pub fn cached_sibling_binary(
    sibling: &str,
    revision: &str,
    bin: &str,
    builder: impl FnOnce(&Path),
) -> PathBuf {
    cached_sibling_binary_with_target(sibling, revision, bin, builder).executable
}

/// A published Cargo target and its separately staged execution placement.
/// The ckdev copy is not evidence of where Cargo wrote its build output.
pub struct CachedSiblingBinary {
    pub executable: PathBuf,
    pub target_dir: PathBuf,
}

/// Resolve both paths for callers that fence the build as well as its execution.
pub fn cached_sibling_binary_with_target(
    sibling: &str,
    revision: &str,
    bin: &str,
    builder: impl FnOnce(&Path),
) -> CachedSiblingBinary {
    let root = sibling_cache_root();
    resolve_with_target(&root, sibling, revision, bin, builder)
}

fn ensure_sibling_cache_is_internal(root: &Path) {
    let mut missing = Vec::new();
    let mut existing = root;
    while !existing.exists() {
        missing.push(
            existing
                .file_name()
                .expect("sibling cache path has components")
                .to_os_string(),
        );
        existing = existing
            .parent()
            .expect("sibling cache path has an existing ancestor");
    }
    let mut projected = std::fs::canonicalize(existing)
        .unwrap_or_else(|error| panic!("resolve sibling cache {}: {error}", existing.display()));
    for component in missing.iter().rev() {
        projected.push(component);
    }
    assert!(
        !is_under_mounted_volume(&projected),
        "sibling build cache must be on the internal drive: {}",
        projected.display()
    );
    std::fs::create_dir_all(root)
        .unwrap_or_else(|error| panic!("create sibling cache {}: {error}", root.display()));
    let resolved = std::fs::canonicalize(root)
        .unwrap_or_else(|error| panic!("resolve sibling cache {}: {error}", root.display()));
    assert!(
        !is_under_mounted_volume(&resolved),
        "sibling build cache must be on the internal drive: {}",
        resolved.display()
    );
}

#[cfg(test)]
fn resolve(
    root: &Path,
    sibling: &str,
    revision: &str,
    bin: &str,
    builder: impl FnOnce(&Path),
) -> PathBuf {
    resolve_with_target(root, sibling, revision, bin, builder).executable
}

fn resolve_with_target(
    root: &Path,
    sibling: &str,
    revision: &str,
    bin: &str,
    builder: impl FnOnce(&Path),
) -> CachedSiblingBinary {
    for component in [sibling, revision, bin] {
        assert!(
            !component.is_empty()
                && component
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
            "invalid sibling cache component"
        );
    }
    let root = root.join(sibling);
    std::fs::create_dir_all(&root).unwrap();
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join("build.lock"))
        .unwrap();
    let revision_dir = root.join(revision);
    let destination = revision_dir.join(bin);
    let executable = destination
        .join("debug")
        .join(format!("{bin}{}", std::env::consts::EXE_SUFFIX));

    // Independent test processes verify the executable bytes even on a hit.
    // Let those readers run in parallel, but keep the target pinned against pruning.
    lock.lock_shared().expect("lock sibling cache for reading");
    if !executable.is_file() {
        lock.unlock().expect("release sibling cache read lock");
        lock.lock().expect("lock sibling cache for building");
    }
    // A competing builder may have published while we acquired the exclusive lock.
    let published = !executable.is_file();
    if published {
        eprintln!("sibling cache: miss, building {sibling}/{revision}/{bin}");
        let staging = root.join("building");
        if staging.exists() {
            std::fs::remove_dir_all(&staging).unwrap();
        }
        std::fs::create_dir_all(&staging).unwrap();
        builder(&staging);
        let built = staging
            .join("debug")
            .join(format!("{bin}{}", std::env::consts::EXE_SUFFIX));
        assert!(
            built.is_file(),
            "builder did not produce {}",
            built.display()
        );
        std::fs::create_dir_all(&revision_dir).unwrap();
        std::fs::rename(&staging, &destination).expect("publish sibling executable atomically");
        super::warm_exec_fenced(&executable);
    } else {
        eprintln!("sibling cache: hit {}", executable.display());
    }
    // Refresh recency on reuse too, so pruning keeps the actively used pins.
    std::fs::write(revision_dir.join("last-used"), []).unwrap();
    if published {
        prune_revisions(&root, &revision_dir);
    }
    // Stage under the lock: even on a hit, pruning must wait for the execution copy.
    CachedSiblingBinary {
        target_dir: destination,
        executable: super::stage_test_binary(&executable),
    }
}

fn prune_revisions(root: &Path, active_revision: &Path) {
    let mut revisions: Vec<_> = std::fs::read_dir(root)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| {
            entry.file_type().is_ok_and(|kind| kind.is_dir()) && entry.file_name() != "building"
        })
        .map(|entry| {
            (
                std::fs::metadata(entry.path().join("last-used"))
                    .and_then(|m| m.modified())
                    .ok(),
                entry.path(),
            )
        })
        .collect();
    revisions.sort_by(|a, b| b.0.cmp(&a.0));
    for (_, old) in revisions
        .into_iter()
        .filter(|(_, path)| path != active_revision)
        .skip(3)
    {
        std::fs::remove_dir_all(old).unwrap();
    }
}

/// Identity for an archived source tree and its explicitly pinned dependencies.
/// Names and full revisions are hashed together so changing any pin invalidates
/// both the executable cache and the caller's source materialization directory.
pub fn pinned_sibling_build_revision(revision: &str, dependencies: &[(&str, &str)]) -> String {
    let mut key = revision.to_owned();
    for (name, sha) in dependencies {
        assert_eq!(sha.len(), 40, "dependency pin must be a full commit SHA");
        assert!(sha.bytes().all(|b| b.is_ascii_hexdigit()));
        key.push_str(&format!("-{name}-{sha}"));
    }
    format!("{revision}-pins-{}", hash_contents(key.as_bytes()))
}

/// Include live path-dependency checkouts in the executable identity.
pub fn sibling_build_revision(repo: &Path, revision: &str) -> String {
    let mut key = revision.to_owned();
    for name in ["commons", "subconscious"] {
        let dependency = repo.parent().unwrap().join(name);
        if dependency.join(".git").exists()
            && dependency.canonicalize().ok() != repo.canonicalize().ok()
        {
            key.push('-');
            key.push_str(&sibling_revision(&dependency));
        }
    }
    format!("{revision}-deps-{}", hash_contents(key.as_bytes()))
}

/// Build an unpinned sibling at its current content identity.
pub fn build_sibling_binary(repo: &Path, sibling: &str, bin: &str) -> PathBuf {
    let revision = sibling_build_revision(repo, &sibling_revision(repo));
    cached_sibling_binary(sibling, &revision, bin, |target| {
        let status = super::sibling_cargo_build(repo, target, bin)
            .status()
            .expect("build sibling binary");
        assert!(status.success(), "building {bin} failed");
        assert_eq!(
            sibling_build_revision(repo, &sibling_revision(repo)),
            revision,
            "sibling changed during build; retry with the new revision"
        );
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Barrier,
    };

    fn fake_build(target: &Path) {
        std::fs::create_dir_all(target.join("debug")).unwrap();
        std::fs::write(
            target.join(format!("debug/probe{}", std::env::consts::EXE_SUFFIX)),
            b"fake executable",
        )
        .unwrap();
    }

    #[test]
    fn cached_binary_keeps_build_target_separate_from_ckdev_execution() {
        let scratch = crate::ScratchDir::new("sibling-cache-build-and-exec");
        let cache = scratch.path().join("cache");
        let built_name = format!("ck-probe{}", std::env::consts::EXE_SUFFIX);
        let first = resolve_with_target(&cache, "example", "revision", "ck-probe", |target| {
            std::fs::create_dir_all(target.join("debug")).unwrap();
            std::fs::copy(
                crate::current_test_exe().unwrap(),
                target.join("debug").join(&built_name),
            )
            .unwrap();
        });
        let published_target = cache.join("example/revision/ck-probe");
        assert_eq!(first.target_dir, published_target);
        assert!(first.target_dir.join("debug").join(built_name).is_file());
        assert_eq!(
            first.executable.file_name().unwrap().to_string_lossy(),
            format!("ckdev-probe{}", std::env::consts::EXE_SUFFIX)
        );
        #[cfg(unix)]
        assert!(first.executable.starts_with(
            crate::executable_staging_root()
                .parent()
                .unwrap()
                .join(format!("cortexkit-ckdev-{}", unsafe { libc::getuid() }))
        ));
        assert!(!first.executable.starts_with(&cache));
        let reused = resolve_with_target(&cache, "example", "revision", "ck-probe", |_| {
            panic!("cache hit must not build")
        });
        assert_eq!(reused.target_dir, first.target_dir);
        assert_eq!(reused.executable, first.executable);
    }

    #[test]
    fn sibling_cache_path_recognizes_mounted_volume_roots() {
        assert!(is_under_mounted_volume(Path::new(
            "/Volumes/ExampleDrive/targets/prefrontal"
        )));
        assert!(is_under_mounted_volume(Path::new(
            "/volumes/exampledrive/targets/prefrontal"
        )));
        assert!(!is_under_mounted_volume(Path::new(
            "/Users/example/.cache/prefrontal/sibling-target"
        )));
        assert!(!is_under_mounted_volume(Path::new(
            "/Volumes-copy/ExampleDrive/targets/prefrontal"
        )));
    }

    fn git_ok(repo: &Path, args: &[&str]) {
        assert!(prefrontal_process::native_git_command()
            .current_dir(repo)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .status()
            .unwrap()
            .success());
    }

    #[test]
    fn git_failure_reports_stderr_for_missing_worktree_gitdir() {
        let scratch = crate::ScratchDir::new("missing-sibling-gitdir");
        std::fs::write(
            scratch.path().join(".git"),
            format!("gitdir: {}\n", scratch.path().join("not-synced").display()),
        )
        .unwrap();
        let panic = std::panic::catch_unwind(|| git(scratch.path(), &["rev-parse", "HEAD"]))
            .expect_err("missing sibling Git metadata must fail");
        let message = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .expect("Git failure panic contains text");
        assert!(message.contains("rev-parse"), "{message}");
        // Git versions describe a missing gitdir differently; prove stderr is
        // preserved without depending on the diagnostic's exact wording.
        assert!(message.contains("fatal:"), "{message}");
        assert!(
            message.contains(&scratch.path().display().to_string()),
            "{message}"
        );
    }

    #[test]
    fn pinned_identity_includes_every_dependency() {
        let pin = "a".repeat(40);
        let next = "b".repeat(40);
        let baseline =
            pinned_sibling_build_revision(&pin, &[("commons", &pin), ("subconscious", &pin)]);
        for dependencies in [
            [("commons", next.as_str()), ("subconscious", pin.as_str())],
            [("commons", pin.as_str()), ("subconscious", next.as_str())],
        ] {
            assert_ne!(baseline, pinned_sibling_build_revision(&pin, &dependencies));
        }
        assert_ne!(
            baseline,
            pinned_sibling_build_revision(&next, &[("commons", &pin), ("subconscious", &pin)])
        );
        assert_eq!(
            baseline,
            pinned_sibling_build_revision(&pin, &[("commons", &pin), ("subconscious", &pin)])
        );
    }

    #[test]
    fn same_revision_from_different_checkout_roots_reuses_path_and_changes_get_new_paths() {
        let scratch = crate::ScratchDir::new("sibling-cache-identity");
        let first = scratch.path().join("first");
        let second = scratch.path().join("second");
        std::fs::create_dir_all(&first).unwrap();
        git_ok(&first, &["init"]);
        std::fs::write(first.join("source"), "one").unwrap();
        git_ok(&first, &["add", "source"]);
        git_ok(&first, &["commit", "-m", "first"]);
        git_ok(
            scratch.path(),
            &["clone", first.to_str().unwrap(), second.to_str().unwrap()],
        );
        let cache = scratch.path().join("cache");
        let a = resolve(
            &cache,
            "example",
            &sibling_revision(&first),
            "probe",
            fake_build,
        );
        let b = resolve(
            &cache,
            "example",
            &sibling_revision(&second),
            "probe",
            |_| panic!("cache hit must not build"),
        );
        assert_eq!(a, b);
        std::fs::write(second.join("source"), "two").unwrap();
        let dirty = resolve(
            &cache,
            "example",
            &sibling_revision(&second),
            "probe",
            fake_build,
        );
        assert_ne!(a, dirty);
        std::fs::write(second.join("source"), "three").unwrap();
        assert_ne!(
            dirty,
            resolve(
                &cache,
                "example",
                &sibling_revision(&second),
                "probe",
                fake_build
            )
        );
        git_ok(&second, &["add", "source"]);
        git_ok(&second, &["commit", "-m", "second"]);
        assert_ne!(
            a,
            resolve(
                &cache,
                "example",
                &sibling_revision(&second),
                "probe",
                fake_build
            )
        );
        let clean_revision = sibling_revision(&second);
        std::fs::write(second.join("untracked"), "new source").unwrap();
        assert_ne!(clean_revision, sibling_revision(&second));
        let dirty_revision = sibling_revision(&second);
        std::fs::write(second.join("untracked"), "edited source").unwrap();
        assert_ne!(dirty_revision, sibling_revision(&second));
    }

    #[test]
    fn concurrent_resolution_builds_once() {
        let scratch = crate::ScratchDir::new("sibling-cache-concurrent");
        let root = scratch.path().to_owned();
        let count = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(8));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let root = root.clone();
                let count = count.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    resolve(&root, "example", "revision", "probe", |target| {
                        count.fetch_add(1, Ordering::SeqCst);
                        std::thread::sleep(std::time::Duration::from_millis(30));
                        fake_build(target);
                    })
                })
            })
            .collect();
        let paths: Vec<_> = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(paths.iter().all(|path| path == &paths[0]));
    }

    #[test]
    fn warm_resolution_can_stage_while_another_reader_holds_the_lock() {
        let scratch = crate::ScratchDir::new("sibling-cache-shared-hit");
        let root = scratch.path().to_owned();
        let expected = resolve(&root, "example", "revision", "probe", fake_build);
        let reader = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join("example/build.lock"))
            .unwrap();
        reader.lock_shared().unwrap();

        let (send, receive) = std::sync::mpsc::channel();
        let lookup = std::thread::spawn(move || {
            let hit = resolve(&root, "example", "revision", "probe", |_| {
                panic!("a warm lookup must not build")
            });
            send.send(hit).unwrap();
        });
        let hit = receive.recv_timeout(std::time::Duration::from_secs(10));
        drop(reader);
        lookup.join().unwrap();
        assert_eq!(
            hit.expect("a cache hit must not wait for readers"),
            expected
        );
    }

    #[test]
    fn cache_prunes_to_four_revisions() {
        let scratch = crate::ScratchDir::new("sibling-cache-prune");
        for revision in 0..6 {
            resolve(
                scratch.path(),
                "example",
                &format!("rev-{revision}"),
                "probe",
                fake_build,
            );
        }
        let count = std::fs::read_dir(scratch.path().join("example"))
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().unwrap().is_dir())
            .count();
        assert_eq!(count, 4);
    }

    /// Warm the same build cache that the real-service rigs read, outside their
    /// individual test deadlines. `PREFRONTAL_GATE_SIBLING_PREBUILD` is a comma-separated list of
    /// `sibling:bin[:checkout]`; without a checkout the sibling is found the way
    /// `SubcDaemonBinary` finds it. `subconscious:ck-subc-under-test` builds the
    /// scripted service using its separate cache. Without the variable this does nothing.
    #[test]
    #[ignore = "prebuilds the real-service suite's sibling binaries"]
    fn gate_prebuild_siblings() {
        let Some(spec) = std::env::var_os("PREFRONTAL_GATE_SIBLING_PREBUILD") else {
            return;
        };
        let spec = spec.into_string().expect("UTF-8 sibling pre-build list");
        for entry in spec.split(',').filter(|entry| !entry.is_empty()) {
            let mut parts = entry.splitn(3, ':');
            let (Some(sibling), Some(bin)) = (parts.next(), parts.next()) else {
                panic!("sibling pre-build entry must be sibling:bin[:checkout], got {entry}");
            };
            if sibling == "subconscious" && bin == crate::SUBC_TEST_DAEMON_BIN {
                assert!(
                    parts.next().is_none(),
                    "the scripted service uses the sibling checkout"
                );
                crate::SubcDaemonBinary::build_with_test_support();
                continue;
            }
            let repo = match parts.next() {
                Some(checkout) => Path::new(checkout)
                    .canonicalize()
                    .unwrap_or_else(|error| panic!("sibling checkout {checkout}: {error}")),
                None => match crate::sibling_checkout(sibling) {
                    Ok(repo) => repo,
                    Err(reason) => {
                        // The rigs that need this sibling fail on their own.
                        eprintln!("sibling cache: skipping {sibling}: {reason}");
                        continue;
                    }
                },
            };
            build_sibling_binary(&repo, sibling, bin);
            // The rigs compute this same key from the same checkout. A builder
            // that runs here means the pre-build published somewhere the rigs
            // will not look, and the rigs would build again inside a test.
            let revision = sibling_build_revision(&repo, &sibling_revision(&repo));
            let reused = cached_sibling_binary(sibling, &revision, bin, |_| {
                panic!("pre-built {sibling}/{bin} is not where the e2e rigs look it up")
            });
            eprintln!(
                "sibling cache: {sibling}/{bin} ready for the e2e rigs at {}",
                reused.display()
            );
        }
    }
}
