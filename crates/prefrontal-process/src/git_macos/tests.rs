use super::*;
use prefrontal_test_support::{write_fake_tool, ScratchDir};
use std::{
    cell::RefCell,
    fs,
    os::unix::{fs::symlink, process::ExitStatusExt},
    path::PathBuf,
    process::ExitStatus,
};

struct TestProbe {
    shim: PathBuf,
    cache: ProbeCache,
    run: Box<dyn Fn() -> io::Result<Output>>,
}

thread_local! {
    static PROBE: RefCell<Option<TestProbe>> = const { RefCell::new(None) };
}

pub(super) fn check(executable: &Path) -> Option<io::Result<()>> {
    PROBE.with_borrow(|probe| {
        probe.as_ref().map(|probe| {
            assert_ne!(executable, Path::new(SYSTEM_GIT));
            probe.cache.check(executable, &probe.shim, &probe.run)
        })
    })
}

fn with_probe(shim: PathBuf, run: impl Fn() -> io::Result<Output> + 'static, test: impl FnOnce()) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            PROBE.take();
        }
    }
    let old = PROBE.replace(Some(TestProbe {
        shim,
        cache: ProbeCache::default(),
        run: Box::new(run),
    }));
    assert!(old.is_none());
    let _reset = Reset;
    test();
}

fn xcode_output(status: i32, path: &Path) -> io::Result<Output> {
    let mut stdout = path.as_os_str().as_bytes().to_vec();
    stdout.push(b'\n');
    Ok(Output {
        status: ExitStatus::from_raw(status << 8),
        stdout,
        stderr: Vec::new(),
    })
}

const MARKER_SCRIPT: &str = "#!/bin/sh\nprintf ran > \"$GIT_TEST_MARKER\"\n";

fn assert_shim_refused(error: io::Error, marker: &Path) {
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    assert!(error
        .get_ref()
        .unwrap()
        .is::<crate::GitDeveloperToolsUnavailable>());
    assert!(!marker.exists());
}

#[test]
fn refuses_shim_before_exec_when_probe_fails_or_selected_git_is_missing() {
    let root = ScratchDir::new("git-shim-refusal");
    let shim = write_fake_tool(&root, "git", MARKER_SCRIPT).unwrap();
    let marker = root.join("ran");
    let selected = root.join("Developer Tools");
    let absent = selected.clone();
    for run in [
        Box::new(|| Err(io::Error::from(io::ErrorKind::NotFound)))
            as Box<dyn Fn() -> io::Result<Output>>,
        Box::new(move || xcode_output(1, &selected)),
        Box::new(move || xcode_output(0, &absent)),
    ] {
        with_probe(shim.clone(), run, || {
            let error = crate::Command::git_with_executable(&shim)
                .env("GIT_TEST_MARKER", &marker)
                .output()
                .unwrap_err();
            assert_shim_refused(error, &marker);
        });
    }
}

#[tokio::test]
async fn refuses_shim_found_on_child_path_by_async_spawn() {
    let root = ScratchDir::new("git-shim-child-path");
    let bin = root.join("bin");
    fs::create_dir(&bin).unwrap();
    let shim = write_fake_tool(&bin, "git", MARKER_SCRIPT).unwrap();
    let marker = root.join("ran");
    with_probe(
        shim,
        || Err(io::ErrorKind::NotFound.into()),
        || {
            let error = crate::AsyncCommand::with_search_path("git")
                .current_dir(root.path())
                .env("PATH", "bin")
                .env("GIT_TEST_MARKER", &marker)
                .spawn()
                .unwrap_err();
            assert_shim_refused(error, &marker);
        },
    );
}

#[test]
fn allows_shim_when_selected_developer_tools_contain_git() {
    let root = ScratchDir::new("git-shim-available");
    let shim = write_fake_tool(&root, "git", MARKER_SCRIPT).unwrap();
    let selected = root.join("Developer Tools");
    fs::create_dir_all(selected.join("usr/bin")).unwrap();
    fs::write(selected.join("usr/bin/git"), []).unwrap();
    let marker = root.join("ran");
    with_probe(
        shim,
        move || xcode_output(0, &selected),
        || {
            let status = crate::Command::with_search_path("git")
                .env("PATH", root.path())
                .env("GIT_TEST_MARKER", &marker)
                .status()
                .unwrap();
            assert!(status.success());
            assert_eq!(fs::read(&marker).unwrap(), b"ran");
        },
    );
}

#[test]
fn allows_other_git_on_child_path_without_probing_developer_tools() {
    let root = ScratchDir::new("git-from-child-path");
    let alternative = root.join("alternative");
    fs::create_dir(&alternative).unwrap();
    let shim = write_fake_tool(&root, "git", "#!/bin/sh\nexit 1\n").unwrap();
    write_fake_tool(&alternative, "git", MARKER_SCRIPT).unwrap();
    let marker = root.join("ran");
    let path = std::env::join_paths([alternative.as_path(), root.path()]).unwrap();
    with_probe(
        shim,
        || panic!("probed developer tools for a different Git"),
        || {
            let status = crate::Command::with_search_path("git")
                .env("PATH", &path)
                .env("GIT_TEST_MARKER", &marker)
                .status()
                .unwrap();
            assert!(status.success());
            assert_eq!(fs::read(&marker).unwrap(), b"ran");
        },
    );
}

#[test]
fn refuses_an_explicit_alias_of_the_shim() {
    let root = ScratchDir::new("git-shim-alias");
    let shim = write_fake_tool(&root, "git", MARKER_SCRIPT)
        .unwrap()
        .canonicalize()
        .unwrap();
    let alias = root.join("other-name");
    symlink(&shim, &alias).unwrap();
    let marker = root.join("ran");
    with_probe(
        shim,
        || Err(io::ErrorKind::NotFound.into()),
        || {
            let error = crate::Command::git_with_executable(&alias)
                .env("GIT_TEST_MARKER", &marker)
                .spawn()
                .unwrap_err();
            assert_shim_refused(error, &marker);
        },
    );
}

#[test]
fn probe_cache_expires_both_missing_and_available_results() {
    let cache = ProbeCache::default();
    let now = Instant::now();
    assert!(!cache.available(now, || false));
    assert!(!cache.available(now + Duration::from_secs(29), || panic!("cache miss")));
    assert!(cache.available(now + Duration::from_secs(30), || true));
    assert!(cache.available(now + Duration::from_secs(59), || panic!("cache miss")));
    assert!(!cache.available(now + Duration::from_secs(60), || false));
}
