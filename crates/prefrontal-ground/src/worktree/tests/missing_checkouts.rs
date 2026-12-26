//! Git drops the registration of every missing checkout at once (`git worktree prune`). A missing
//! folder can be the person's own checkout on a disk that isn't connected right now.

use super::*;

struct Fixture {
    _scratch: prefrontal_test_support::ScratchDir,
    root: PathBuf,
    repo: PathBuf,
    sha: String,
    cfg: WorktreesConfig,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let scratch = prefrontal_test_support::ScratchDir::new(name);
        let root = scratch.path().canonicalize().unwrap();
        let repo = root.join("repo");
        std::fs::create_dir(&repo).unwrap();
        let sha = init_repo(&repo);
        let cfg = WorktreesConfig {
            root: Some(root.join("worktrees").to_string_lossy().into_owned()),
            hydrate_enabled: false,
            ..Default::default()
        };
        Self {
            _scratch: scratch,
            root,
            repo,
            sha,
            cfg,
        }
    }

    fn repo(&self) -> &str {
        self.repo.to_str().unwrap()
    }

    fn plan(&self, task: &str) -> TaskWorktree {
        plan_task_worktree(&self.cfg, task, task, self.repo())
            .unwrap()
            .unwrap()
    }
}

#[test]
fn our_checkouts_come_and_go_without_touching_one_whose_disk_is_away() {
    let fixture = Fixture::new("checkout-disk-away");
    let disk = fixture.root.join("disk");
    let own = disk.join("own");
    let own_git = prefrontal_process::git_path_str(own.to_str().unwrap());
    git(
        fixture.repo(),
        &["worktree", "add", "--detach", &own_git, &fixture.sha],
    )
    .unwrap();
    std::fs::write(own.join("staged.txt"), "staged\n").unwrap();
    fixture_git(&own, &["add", "staged.txt"]);
    let unplugged = fixture.root.join("unplugged");
    std::fs::rename(&disk, &unplugged).unwrap();

    let worker = materialize_task_worktree(&fixture.cfg, fixture.plan("bg_disk_away")).unwrap();
    assert!(remove_task_worktree(&worker, true).removed);
    let gone = materialize_task_worktree(&fixture.cfg, fixture.plan("bg_disk_gone")).unwrap();
    std::fs::remove_dir_all(&gone.path).unwrap();
    assert!(remove_task_worktree(&gone, true).removed);
    let slot = fixture.root.join("worktrees").join("pool-0");
    let slot = slot.to_str().unwrap();
    materialize_pool_worktree(fixture.repo(), slot, "alfonso/pool/0", &fixture.sha).unwrap();
    remove_pool_worktree(fixture.repo(), slot, "alfonso/pool/0").unwrap();
    with_materialized_evidence_worktree(
        &fixture.cfg,
        "consult_disk_away",
        fixture.repo(),
        &fixture.sha,
        |_| (),
    )
    .unwrap();

    std::fs::rename(&unplugged, &disk).unwrap();
    assert_eq!(
        git(own.to_str().unwrap(), &["status", "--porcelain"]).unwrap(),
        "A  staged.txt"
    );
}

#[test]
fn a_checkout_of_ours_whose_folder_is_gone_starts_again_at_its_path() {
    let fixture = Fixture::new("checkout-folder-gone");
    let first = materialize_task_worktree(&fixture.cfg, fixture.plan("bg_folder_gone")).unwrap();
    std::fs::remove_dir_all(&first.path).unwrap();
    // A crash between Git's step and the record leaves a plan without Git's id.
    let planned_again = |worktree: &TaskWorktree| TaskWorktree {
        pending_create: true,
        git_admin_id: None,
        ..worktree.clone()
    };
    let again = planned_again(&first);
    let again = materialize_task_worktree(&fixture.cfg, again).unwrap();
    assert_eq!(again.path, first.path);
    assert_eq!(
        git(&again.path, &["symbolic-ref", "--short", "HEAD"]).unwrap(),
        first.branch
    );

    // The branch still belongs to a missing checkout at another path.
    std::fs::remove_dir_all(&again.path).unwrap();
    let mut moved = planned_again(&again);
    moved.path = format!("{}-moved", again.path);
    let moved = materialize_task_worktree(&fixture.cfg, moved).unwrap();
    assert_eq!(
        git(&moved.path, &["symbolic-ref", "--short", "HEAD"]).unwrap(),
        first.branch
    );

    let slot = fixture.root.join("worktrees").join("pool-0");
    let slot_path = slot.to_str().unwrap();
    materialize_pool_worktree(fixture.repo(), slot_path, "alfonso/pool/0", &fixture.sha).unwrap();
    std::fs::remove_dir_all(&slot).unwrap();
    git(
        fixture.repo(),
        &["update-ref", "-d", "refs/heads/alfonso/pool/0"],
    )
    .unwrap();
    materialize_pool_worktree(fixture.repo(), slot_path, "alfonso/pool/0", &fixture.sha).unwrap();
    assert!(slot.join("README.md").is_file());
}

#[test]
fn a_pool_slot_whose_folder_is_gone_is_removed_without_touching_another_missing_checkout() {
    let fixture = Fixture::new("pool-folder-gone");
    let own = fixture.root.join("own");
    let own = own.to_str().unwrap();
    git(
        fixture.repo(),
        &[
            "worktree",
            "add",
            "--detach",
            &prefrontal_process::git_path_str(own),
            &fixture.sha,
        ],
    )
    .unwrap();
    let slot = fixture.root.join("worktrees").join("pool-0");
    let slot = slot.to_str().unwrap();
    materialize_pool_worktree(fixture.repo(), slot, "alfonso/pool/0", &fixture.sha).unwrap();
    std::fs::remove_dir_all(own).unwrap();
    std::fs::remove_dir_all(slot).unwrap();

    remove_pool_worktree(fixture.repo(), slot, "alfonso/pool/0").unwrap();

    assert!(branch_head_sha(fixture.repo(), "alfonso/pool/0").is_none());
    assert!(!is_registered_worktree_path(fixture.repo(), slot).unwrap());
    assert!(is_registered_worktree_path(fixture.repo(), own).unwrap());
}
