use super::*;
use serde::Deserialize;
use std::{collections::BTreeMap, path::PathBuf};

fn git(root: &Path, args: &[&str]) {
    let output = prefrontal_process::native_git_command()
        .current_dir(root)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn link_directory(target: &Path, link: &Path) {
    #[cfg(unix)]
    std::os::unix::fs::symlink(target, link).unwrap();
    #[cfg(windows)]
    hydration_fs::junction_for_test(&link.parent().unwrap().join(target), link);
}

fn put(root: &Path, path: &str, bytes: impl AsRef<[u8]>) {
    let path = root.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

struct Repo {
    _scratch: tempfile::TempDir,
    root: PathBuf,
    worker: PathBuf,
}

impl Repo {
    fn new() -> Self {
        let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let root = scratch.path().join("root");
        fs::create_dir(&root).unwrap();
        git(&root, &["init", "-q"]);
        let worker = scratch.path().join("worker");
        Self {
            _scratch: scratch,
            root,
            worker,
        }
    }

    fn checkout(&self, tracked: &[&str]) {
        let mut add = vec!["add", "-f", "--"];
        add.extend(tracked);
        git(&self.root, &add);
        git(
            &self.root,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.test",
                "commit",
                "-qm",
                "fixture",
            ],
        );
        git(
            &self.root,
            &["worktree", "add", "--quiet", "--detach", self.worker_str()],
        );
    }

    fn worker_str(&self) -> &str {
        self.worker.to_str().unwrap()
    }

    fn hydrate(&self) -> Hydration {
        hydrate(self.root.to_str().unwrap(), self.worker_str()).unwrap()
    }
}

#[derive(Deserialize)]
struct Fixture {
    files: BTreeMap<String, String>,
    #[serde(default)]
    links: BTreeMap<String, String>,
    #[serde(default)]
    tracked: Vec<String>,
}

#[derive(Deserialize)]
struct Expected {
    selected: Vec<ExpectedFile>,
    skipped: Vec<ExpectedSkip>,
}

#[derive(Deserialize)]
struct ExpectedFile {
    path: String,
    bytes: usize,
}

#[derive(Deserialize)]
struct ExpectedSkip {
    path: String,
    reason: String,
}

#[test]
fn hydration_matches_published_worktree_include_vectors() {
    let vectors =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/worktree-include-v1");
    for name in ["basic", "folders", "links"] {
        let vector = vectors.join(name);
        let Fixture {
            files,
            links,
            tracked,
        } = serde_json::from_slice(&fs::read(vector.join("fixture.json")).unwrap()).unwrap();
        let invocations: Vec<serde_json::Value> =
            serde_json::from_slice(&fs::read(vector.join("expected.json")).unwrap()).unwrap();
        let expected: Expected = serde_json::from_value(
            invocations
                .into_iter()
                .find(|value| value.get("options").is_none())
                .unwrap(),
        )
        .unwrap();
        let repo = Repo::new();
        let mut staged = tracked.iter().map(String::as_str).collect::<Vec<_>>();
        for name in [".gitignore", ".worktreeinclude", "config/.gitignore"] {
            if let Ok(bytes) = fs::read(vector.join(name)) {
                put(&repo.root, name, bytes);
                staged.push(name);
            }
        }
        for (path, contents) in &files {
            put(&repo.root, path, contents);
        }
        for (path, target) in &links {
            link_directory(Path::new(target), &repo.root.join(path));
        }
        repo.checkout(&staged);
        for path in &tracked {
            put(
                &repo.root,
                path,
                "tracked root edit that must not be copied",
            );
        }
        let report = repo.hydrate();
        assert_eq!(report.copy_failure_notice(), None, "{name}: {report:?}");
        assert_eq!(
            report.copied,
            expected
                .selected
                .iter()
                .map(|file| file.path.as_str())
                .collect::<Vec<_>>(),
            "{name}"
        );
        for (path, contents) in &files {
            let target = repo.worker.join(path);
            let selected = expected.selected.iter().find(|file| &file.path == path);
            if let Some(file) = selected {
                let bytes = fs::read(&target).unwrap();
                assert_eq!(bytes.len(), file.bytes, "{name}: {path}");
                assert_eq!(bytes, contents.as_bytes(), "{name}: {path}");
            } else if tracked.contains(path) {
                assert_eq!(
                    fs::read_to_string(&target).unwrap(),
                    *contents,
                    "{name}: {path}"
                );
            } else {
                assert!(!target.exists(), "{name}: unexpected path {path}");
            }
        }
        for path in links.keys() {
            assert!(
                fs::symlink_metadata(repo.worker.join(path)).is_err(),
                "{name}: link {path} was copied"
            );
        }
        for skip in expected.skipped {
            assert!(
                report
                    .notice()
                    .contains(&format!("{:?} ({})", skip.path, skip.reason)),
                "{name}: {report:?}"
            );
        }
    }
}

#[test]
fn hydration_uses_root_list_even_when_worker_commits_a_wider_one() {
    let repo = Repo::new();
    put(&repo.root, ".gitignore", ".env*\nconfig/\n");
    put(&repo.root, LIST, ".env\nconfig/\n");
    repo.checkout(&[".gitignore", LIST]);
    put(&repo.worker, LIST, ".env*\nconfig/\n");
    git(
        &repo.worker,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.test",
            "commit",
            "-qam",
            "broaden list",
        ],
    );
    put(&repo.root, ".env", "env");
    put(&repo.root, ".env.other", "not selected");
    put(&repo.root, "config/nested/config.ini", "config");

    let report = repo.hydrate();
    assert_eq!(report.copied, [".env", "config/nested/config.ini"]);
    assert_eq!(fs::read_to_string(repo.worker.join(".env")).unwrap(), "env");
    assert_eq!(
        fs::read_to_string(repo.worker.join("config/nested/config.ini")).unwrap(),
        "config"
    );
    assert!(!repo.worker.join(".env.other").exists());
    assert_eq!(
        fs::read_to_string(repo.worker.join(LIST)).unwrap(),
        ".env*\nconfig/\n"
    );
}

#[test]
fn hydration_never_follows_a_source_parent_swapped_to_a_link_after_selection() {
    let repo = Repo::new();
    put(&repo.root, ".gitignore", "config/\n");
    put(&repo.root, LIST, "config/\n");
    put(&repo.root, "config/settings.ini", "selected bytes");
    repo.checkout(&[".gitignore", LIST]);
    let snapshot = select(&repo.root, &Options::default()).unwrap();
    assert_eq!(snapshot.selected[0].path, "config/settings.ini");
    fs::remove_dir_all(repo.root.join("config")).unwrap();
    let outside = repo._scratch.path().join("outside");
    put(&outside, "settings.ini", "outside bytes");
    link_directory(&outside, &repo.root.join("config"));

    let mut outcome = Hydration::default();
    copy_selected(&repo.root, repo.worker_str(), &snapshot, &mut outcome).unwrap();
    assert!(outcome.copied.is_empty());
    assert_eq!(outcome.failed, 1);
    assert!(!repo.worker.join("config").exists());
}

#[test]
fn hydration_does_not_copy_into_a_path_tracked_only_by_the_worker() {
    let repo = Repo::new();
    put(&repo.root, ".gitignore", ".env\nother.conf\n");
    put(&repo.root, LIST, ".env\nother.conf\n");
    repo.checkout(&[".gitignore", LIST]);
    put(&repo.root, ".env", "private");
    put(&repo.root, "other.conf", "copy me");
    put(&repo.worker, ".env", "tracked worker bytes");
    git(&repo.worker, &["add", "-f", "--", ".env"]);
    fs::remove_file(repo.worker.join(".env")).unwrap();

    let report = repo.hydrate();
    assert_eq!(report.copied, ["other.conf"]);
    assert!(report.copy_failure_notice().unwrap().contains(".env"));
    assert!(
        !repo.worker.join(".env").exists(),
        "private bytes would modify the tracked file"
    );
}

#[test]
fn hydration_config_digest_includes_list_contents_but_ignores_the_removed_hook() {
    let temp = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let root = temp.path();
    let digest =
        || hydration_config_digest(&WorktreesConfig::default(), root.to_str().unwrap()).unwrap();
    let absent = digest();
    for hook in [
        ".cortexkit/alfonso-hydrate.json",
        ".cortexkit/alfonso-hydrate",
    ] {
        put(root, hook, "old hook contents");
        assert_eq!(absent, digest());
    }
    put(root, LIST, "a\n");
    let first = digest();
    assert_ne!(absent, first);
    put(root, LIST, "b\n");
    assert_ne!(first, digest());
    fs::remove_file(root.join(LIST)).unwrap();
    assert_eq!(absent, digest());
}
