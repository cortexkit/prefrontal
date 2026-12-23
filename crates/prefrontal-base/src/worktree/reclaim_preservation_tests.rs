use super::{test_counts, *};
use crate::worktree::{
    configure_fixture_owner, hydration_content_digest, hydration_manifest_path, hydration_stamp,
    isolated_git_identity_process, write_hydration_manifest, HYDRATION_MANIFEST_VERSION,
    PARTIALLY_TRACKED_HYDRATE_DIR,
};
use std::cell::Cell;
use std::fs::{self, File, FileTimes};
use std::os::unix::fs::MetadataExt;
use std::time::{Duration, UNIX_EPOCH};

const COPIED: &str = ".cortexkit/prefrontal/drafts/copied.md";
const EDITED: &str = ".cortexkit/prefrontal/drafts/edited.md";
const GENERATED: &str = ".cortexkit/prefrontal/task-outputs/generated.md";

thread_local! {
    static INTERRUPT: Cell<bool> = const { Cell::new(false) };
}

pub(super) fn interrupt_before_staging() {
    if INTERRUPT.take() {
        panic!("interrupted reclaim before staging");
    }
}

fn fixture() -> (prefrontal_core_store::ScratchDir, PathBuf) {
    let scratch = prefrontal_core_store::ScratchDir::new("reclaim-preservation-pass");
    let root = scratch.path().join("checkout");
    fs::create_dir(&root).unwrap();
    let cwd = root.to_str().unwrap();
    git(cwd, &["init", "-b", "main"]).unwrap();
    configure_fixture_owner(&root);
    fs::write(root.join(".gitignore"), ".cortexkit/prefrontal/\n").unwrap();
    fs::write(root.join("tracked.txt"), "original").unwrap();
    git(cwd, &["add", ".gitignore", "tracked.txt"]).unwrap();
    let output = core_commit_git_raw(cwd, &["commit", "-m", "initial"]).unwrap();
    assert!(output.status.success(), "{}", git_failure(&output));

    let mut manifest = HydrationManifest {
        version: HYDRATION_MANIFEST_VERSION,
        roots: [PARTIALLY_TRACKED_HYDRATE_DIR.to_owned()].into(),
        ..Default::default()
    };
    for name in [COPIED, EDITED] {
        let path = root.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, "original").unwrap();
        manifest
            .file_stamps
            .insert(name.into(), hydration_stamp(&path).unwrap());
        manifest
            .content_digests
            .insert(name.into(), hydration_content_digest(&root, &path).unwrap());
    }
    write_hydration_manifest(cwd, &manifest).unwrap();
    (scratch, root)
}

fn change_checkout(root: &Path) {
    fs::write(root.join(EDITED), "authored").unwrap();
    fs::write(root.join("tracked.txt"), "tracked edit").unwrap();
    fs::write(root.join("worker.txt"), "new file").unwrap();
    let generated = root.join(GENERATED);
    fs::create_dir_all(generated.parent().unwrap()).unwrap();
    fs::write(generated, "generated").unwrap();
    for name in [COPIED, EDITED] {
        File::open(root.join(name))
            .unwrap()
            .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(60)))
            .unwrap();
    }
}

fn settle(cwd: &str) -> WipCommitOutcome {
    commit_reclaim_changes(cwd, "bg_preserve", None, ReclaimPreservation::Settled)
}

fn assert_changed_stamps(root: &Path) {
    let manifest = read_hydration_manifest(root.to_str().unwrap()).unwrap();
    assert_eq!(
        manifest.file_stamps.get(COPIED),
        hydration_stamp(&root.join(COPIED)).as_ref()
    );
    assert_eq!(
        manifest.compared_stamps.get(EDITED),
        hydration_stamp(&root.join(EDITED)).as_ref()
    );
    assert_ne!(
        manifest.file_stamps.get(EDITED),
        manifest.compared_stamps.get(EDITED)
    );
}

fn assert_archived_files(cwd: &str) {
    assert_eq!(
        git(cwd, &["show", &format!("HEAD:{EDITED}")]).unwrap(),
        "authored"
    );
    assert_eq!(
        git(cwd, &["show", "HEAD:tracked.txt"]).unwrap(),
        "tracked edit"
    );
    assert_eq!(git(cwd, &["show", "HEAD:worker.txt"]).unwrap(), "new file");
    for excluded in [COPIED, GENERATED] {
        assert!(git(cwd, &["cat-file", "-e", &format!("HEAD:{excluded}")]).is_err());
    }
}

#[test]
fn clean_reclaim_lists_once_and_does_not_rewrite_manifest() {
    if !isolated_git_identity_process(
        "worktree::reclaim_preservation::tests::clean_reclaim_lists_once_and_does_not_rewrite_manifest",
    ) {
        return;
    }
    let (_scratch, root) = fixture();
    let cwd = root.to_str().unwrap();
    let sidecar = hydration_manifest_path(cwd);
    let before = fs::metadata(&sidecar).unwrap();
    test_counts::take();

    assert_eq!(settle(cwd), WipCommitOutcome::Clean);
    assert_eq!(
        test_counts::take(),
        test_counts::Counts {
            ignored_listings: 1,
            tracked_listings: 1,
            manifest_reads: 1,
            manifest_writes: 0,
        }
    );
    let after = fs::metadata(sidecar).unwrap();
    assert_eq!(after.ino(), before.ino());
    assert_eq!(after.modified().unwrap(), before.modified().unwrap());
}

#[test]
fn dirty_reclaim_archives_worker_files_and_persists_changed_stamps() {
    if !isolated_git_identity_process(
        "worktree::reclaim_preservation::tests::dirty_reclaim_archives_worker_files_and_persists_changed_stamps",
    ) {
        return;
    }
    let (_scratch, root) = fixture();
    let cwd = root.to_str().unwrap();
    change_checkout(&root);
    test_counts::take();

    let outcome = settle(cwd);
    assert!(
        matches!(outcome, WipCommitOutcome::Committed(_)),
        "{outcome:?}"
    );
    assert_eq!(
        test_counts::take(),
        test_counts::Counts {
            ignored_listings: 1,
            tracked_listings: 1,
            manifest_reads: 1,
            manifest_writes: 1,
        }
    );
    assert_changed_stamps(&root);
    assert_archived_files(cwd);
}

#[test]
fn interrupted_reclaim_keeps_a_consistent_manifest_and_can_retry() {
    if !isolated_git_identity_process(
        "worktree::reclaim_preservation::tests::interrupted_reclaim_keeps_a_consistent_manifest_and_can_retry",
    ) {
        return;
    }
    let (_scratch, root) = fixture();
    let cwd = root.to_str().unwrap();
    change_checkout(&root);
    let tip = git(cwd, &["rev-parse", "HEAD"]).unwrap();
    INTERRUPT.set(true);

    let error = std::panic::catch_unwind(|| settle(cwd)).unwrap_err();
    assert_eq!(
        error.downcast_ref::<&str>(),
        Some(&"interrupted reclaim before staging")
    );
    assert_changed_stamps(&root);
    assert_eq!(git(cwd, &["rev-parse", "HEAD"]).unwrap(), tip);
    assert!(git(cwd, &["diff", "--cached", "--name-only"])
        .unwrap()
        .is_empty());

    test_counts::take();
    let outcome = settle(cwd);
    assert!(
        matches!(outcome, WipCommitOutcome::Committed(_)),
        "{outcome:?}"
    );
    assert_eq!(test_counts::take().manifest_writes, 0);
    assert_archived_files(cwd);
}
