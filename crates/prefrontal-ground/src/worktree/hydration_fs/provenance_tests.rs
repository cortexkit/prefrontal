use super::{leaf_fingerprint, recorded_owner_execute, Root};
use crate::worktree::{
    hydrate_worktree_with_refresh, hydration_context, hydration_stamp, node_hydration,
    read_hydration_manifest, record_hydrated_leaf, HydrationManifest, WorktreesConfig,
};
use std::cell::Cell;
use std::fs;
use std::path::Path;

thread_local! {
    pub(super) static PARENT_LOOKUPS: Cell<usize> = const { Cell::new(0) };
    pub(super) static LINK_READS: Cell<usize> = const { Cell::new(0) };
}

const FOLDER: &str = ".cortexkit/internal-docs/investigations/launch-inputs";

fn hydrate_named_folder(repo: &Path, worker: &Path, keep_going: &mut dyn FnMut() -> bool) -> usize {
    let repo = repo.to_str().unwrap();
    let worker = worker.to_str().unwrap();
    let selected = hydration_context::launch_paths(
        repo,
        Some(&format!("Read {FOLDER}/ before starting.")),
        None,
        &Default::default(),
        Some(crate::worktree::LAUNCH_INPUT_TOTAL_CAP),
    )
    .unwrap();
    let sizes = selected.named_files.into_iter().collect();
    let mut omissions = selected.skipped;
    let config = WorktreesConfig {
        hydrate_copy: selected.copy,
        hydrate_exclude: Vec::new(),
        ..Default::default()
    };
    PARENT_LOOKUPS.set(0);
    let (paths, errors) = hydrate_worktree_with_refresh(
        repo,
        worker,
        None,
        &config,
        None,
        false,
        node_hydration::ExistingDependencies::Keep,
        &mut Default::default(),
        Some(&mut omissions),
        false,
        Some(&sizes),
        keep_going,
    );
    assert!(errors.is_empty(), "{errors:?}");
    assert!(omissions.is_empty(), "{omissions:?}");
    paths.len()
}

#[test]
fn launch_hydration_walks_named_folder_once_regardless_of_file_count() {
    let mut counts = Vec::new();
    for files in [20, 300] {
        let scratch = prefrontal_test_support::ScratchDir::new("launch-hydration-walks");
        let repo = scratch.path().join("repo");
        let worker = scratch.path().join("worker");
        fs::create_dir(&worker).unwrap();
        fs::create_dir_all(repo.join(FOLDER)).unwrap();
        for index in 0..files {
            fs::write(repo.join(FOLDER).join(format!("{index}.md")), b"report").unwrap();
        }
        assert_eq!(hydrate_named_folder(&repo, &worker, &mut || true), files);
        counts.push(PARENT_LOOKUPS.get());
        let manifest = read_hydration_manifest(worker.to_str().unwrap()).unwrap();
        assert_eq!(manifest.content_digests.len(), files);
        let path = format!("{FOLDER}/{}.md", files - 1);
        assert_eq!(fs::read(worker.join(&path)).unwrap(), b"report");
        assert_eq!(
            manifest.files[&path],
            leaf_fingerprint(&Root::open(&worker).unwrap(), &worker.join(&path)).unwrap()
        );
    }
    assert_eq!(
        counts[0], counts[1],
        "rooted walks grew with the file count"
    );
    assert!(counts[1] <= 8, "walks should be per directory: {counts:?}");
}

#[test]
fn launch_hydration_pinned_parents_do_not_follow_a_replaced_ancestor() {
    let scratch = prefrontal_test_support::ScratchDir::new("launch-hydration-swapped-ancestor");
    let repo = scratch.path().join("repo");
    let worker = scratch.path().join("worker");
    let outside = scratch.path().join("outside");
    let saved = worker.join("saved");
    fs::create_dir(&worker).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::create_dir_all(repo.join(FOLDER)).unwrap();
    for name in ["a.md", "b.md"] {
        fs::write(repo.join(FOLDER).join(name), name).unwrap();
    }
    let mut swapped = false;
    let copied = hydrate_named_folder(&repo, &worker, &mut || {
        if !swapped && worker.join(FOLDER).join("a.md").is_file() {
            fs::rename(worker.join(FOLDER), &saved).unwrap();
            std::os::unix::fs::symlink(&outside, worker.join(FOLDER)).unwrap();
            swapped = true;
        }
        true
    });
    assert!(swapped);
    assert_eq!(copied, 2);
    assert_eq!(fs::read(saved.join("b.md")).unwrap(), b"b.md");
    assert!(!outside.join("b.md").exists());
}

#[test]
fn a_fingerprint_reads_back_the_owner_execute_bit() {
    use std::os::unix::fs::PermissionsExt;
    let scratch = prefrontal_test_support::ScratchDir::new("fingerprint-mode");
    let script = scratch.path().join("run.sh");
    fs::write(&script, "exit 0\n").unwrap();
    std::os::unix::fs::symlink("run.sh", scratch.path().join("link")).unwrap();
    let root = Root::open(scratch.path()).unwrap();
    // Only the owner's bit counts, so 0o611 must read as not executable.
    for (mode, executable) in [(0o755, true), (0o100, true), (0o611, false), (0o644, false)] {
        fs::set_permissions(&script, fs::Permissions::from_mode(mode)).unwrap();
        let written = leaf_fingerprint(&root, &script).unwrap();
        assert_eq!(
            recorded_owner_execute(&written),
            Some(executable),
            "{written}"
        );
    }
    let link = leaf_fingerprint(&root, &scratch.path().join("link")).unwrap();
    for unreadable in [link.as_str(), "", "metadata-v1:file:1:2:3", "old-format"] {
        assert_eq!(recorded_owner_execute(unreadable), None, "{unreadable}");
    }
}

#[test]
fn record_hydrated_leaf_inspects_each_nested_leaf_once() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let nested = scratch.path().join("context/notes");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::write(nested.join("first.md"), "first").unwrap();
    std::fs::write(nested.join("second.md"), "second").unwrap();
    std::os::unix::fs::symlink("missing-target", nested.join("link")).unwrap();
    let root = Root::open(scratch.path()).unwrap();
    let mut manifest = HydrationManifest::default();

    for (relative, expected_digest, expected_target) in [
        (
            "context/notes/first.md",
            "file:a7937b64b8caa58f03721bb6bacf5c78cb235febe0e70b1b84cd99541461a08e",
            None,
        ),
        (
            "context/notes/second.md",
            "file:16367aacb67a4a017c8da8ab95682ccb390863780f7114dda0a0e0c55644c7c4",
            None,
        ),
        (
            "context/notes/link",
            "symlink:b8abc156514f90734512db29fc73063a442613dc9aae4dce9a39470905fb6fc6",
            Some(b"missing-target".as_slice()),
        ),
    ] {
        let path = root.path().join(relative);
        let fingerprint = leaf_fingerprint(&root, &path).unwrap();
        PARENT_LOOKUPS.with(|count| count.set(0));
        LINK_READS.with(|count| count.set(0));
        record_hydrated_leaf(&mut manifest, &root, relative, fingerprint.clone()).unwrap();
        assert_eq!(PARENT_LOOKUPS.with(Cell::get), 1, "{relative}");
        assert_eq!(
            LINK_READS.with(Cell::get),
            usize::from(expected_target.is_some()),
            "{relative}"
        );
        assert_eq!(manifest.content_digests[relative], expected_digest);
        assert_eq!(manifest.files[relative], fingerprint);
        assert_eq!(
            manifest.file_stamps[relative],
            hydration_stamp(&path).unwrap()
        );
        assert_eq!(
            manifest.link_targets.get(relative).map(Vec::as_slice),
            expected_target
        );
    }
}
