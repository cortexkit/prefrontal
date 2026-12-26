use super::*;

/// A worker's checkout, cut from a repository with one commit.
pub(super) struct Fixture {
    _scratch: prefrontal_test_support::ScratchDir,
    root: PathBuf,
    pub(super) wt: TaskWorktree,
}

impl Fixture {
    pub(super) fn new(name: &str) -> Self {
        let scratch = prefrontal_test_support::ScratchDir::new(name);
        let root = scratch.path().canonicalize().unwrap();
        let repo = root.join("repo");
        std::fs::create_dir(&repo).unwrap();
        init_repo(&repo);
        let cfg = WorktreesConfig {
            root: Some(root.join("worktrees").to_string_lossy().into_owned()),
            hydrate_enabled: false,
            ..Default::default()
        };
        let wt = create_task_worktree(&cfg, "bg_kept", "kept", repo.to_str().unwrap())
            .unwrap()
            .unwrap();
        Self {
            _scratch: scratch,
            root,
            wt,
        }
    }

    pub(super) fn checkout(&self) -> &Path {
        Path::new(&self.wt.path)
    }

    pub(super) fn add_submodule(&self) {
        let library = self.root.join("library");
        std::fs::create_dir(&library).unwrap();
        init_repo(&library);
        fixture_git(
            self.checkout(),
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "--quiet",
                "add",
                &prefrontal_process::git_path_str(library.to_str().unwrap()),
                "library",
            ],
        );
        fixture_git(self.checkout(), &["commit", "-qm", "add the library"]);
    }
}

#[test]
fn a_patch_leaves_out_a_second_staged_version_and_a_submodules_own_changes() {
    let fixture = Fixture::new("patch-omissions");
    fixture.add_submodule();
    let readme = fixture.checkout().join("README.md");
    let omits = || patch_omits_changes(&fixture.wt).unwrap();

    std::fs::write(&readme, "on disk\n").unwrap();
    std::fs::write(fixture.checkout().join("draft.txt"), "draft\n").unwrap();
    assert!(!omits());
    fixture_git(fixture.checkout(), &["add", "README.md"]);
    assert!(!omits(), "the staged version is the one on disk");
    std::fs::write(&readme, "on disk, later\n").unwrap();
    assert!(omits());

    fixture_git(fixture.checkout(), &["add", "README.md"]);
    assert!(!omits());
    std::fs::write(fixture.checkout().join("library/README.md"), "changed\n").unwrap();
    assert!(omits());
}
