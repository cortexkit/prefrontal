use super::*;
use crate::git_policy::worker::seal::Fingerprints;
use prefrontal_core::manager::{
    store::WorktreePoolState, task_record::RecordTaskInput, ManagerTaskStore,
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

const NOW: i64 = 10 * ABSENT_TASK_MIN_AGE_MS;
const FLOOR: i64 = NOW - ABSENT_TASK_MIN_AGE_MS;

fn store(scratch: &ScratchDir) -> AlfonsoCoreStore {
    open_migrated_for_tests(&dev_descriptor(
        "worker-git-seal-cleanup",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap()
}

fn write_pair(dir: &Path, checkout: &Path, admin: &Path, legacy: bool, mtime: i64) -> PathBuf {
    let path = dir.join(seal_filename(checkout));
    let seal = Seal {
        common: admin.parent().unwrap().to_path_buf(),
        admin: admin.to_path_buf(),
        checkout: (!legacy).then(|| checkout.to_path_buf()),
        source: None,
        base: None,
        fingerprints: Fingerprints {
            config: None,
            commondir: String::new(),
            gitdir: String::new(),
        },
    };
    let mut json = serde_json::to_value(seal).unwrap();
    if legacy {
        json.as_object_mut().unwrap().remove("checkout");
    }
    fs::write(&path, serde_json::to_vec(&json).unwrap()).unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(SystemTime::UNIX_EPOCH + Duration::from_millis(mtime as u64))
        .unwrap();
    fs::write(path.with_extension("known"), "worker\n").unwrap();
    path
}

fn assert_pair(path: &Path, present: bool) {
    assert_eq!(path.is_file(), present, "seal: {}", path.display());
    assert_eq!(
        path.with_extension("known").is_file(),
        present,
        "marker: {}",
        path.display()
    );
}

#[test]
fn worker_git_seal_sweep_ages_and_proves_both_paths_absent() {
    let scratch = ScratchDir::new("worker-git-seal-sweep");
    let store = store(&scratch);
    let dir = scratch.join("seals");
    fs::create_dir(&dir).unwrap();
    let mut fixtures = Vec::new();
    for (name, mtime, checkout_present, admin_present) in [
        ("orphan", FLOOR - 1_000, false, false),
        ("young", FLOOR + 1_000, false, false),
        ("at-floor", FLOOR, false, false),
        ("checkout-present", FLOOR - 1_000, true, false),
        ("admin-present", FLOOR - 1_000, false, true),
    ] {
        let checkout = scratch.join(name);
        let admin = scratch.join(format!("admin-{name}"));
        if checkout_present {
            fs::create_dir(&checkout).unwrap();
        }
        if admin_present {
            fs::create_dir(&admin).unwrap();
        }
        fixtures.push((name, write_pair(&dir, &checkout, &admin, false, mtime)));
    }
    let refused = dir
        .join(seal_filename(&scratch.join("refused")))
        .with_extension("known");
    fs::write(&refused, "worker\n").unwrap();
    Sweep::default().run(&store, &dir, NOW);
    for (name, seal) in fixtures {
        assert_pair(&seal, name != "orphan");
    }
    assert!(refused.is_file(), "a refused enrollment has no seal");
}

#[test]
fn worker_git_seal_sweep_maps_legacy_seals_from_retained_checkout_paths() {
    let scratch = ScratchDir::new("worker-git-legacy-seal-sweep");
    let store = store(&scratch);
    let dir = scratch.join("seals");
    fs::create_dir(&dir).unwrap();
    let repo = scratch.join("repo");
    let root = scratch.join("checkouts");
    let path = root.join("task");
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_sealed".to_owned(),
                status_snapshot: "completed".to_owned(),
                task_state: Some("completed".to_owned()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    let worktree = serde_json::json!({"path": path, "repoRoot": repo, "cleanupCompletedAt": 2});
    store
        .set_worktree(
            &task.background_task_id,
            &worktree.to_string(),
            task.worktree_version,
            2,
        )
        .unwrap();

    let reserve = |token| {
        store
            .reserve_worktree_pool_slot(
                &repo.to_string_lossy(),
                &root.to_string_lossy(),
                "pool-",
                token,
                1,
            )
            .unwrap()
    };
    let retained = reserve("retained");
    let deleted = reserve("deleted");
    store
        .delete_worktree_pool_slot(
            deleted.pool_id,
            deleted.row_version,
            WorktreePoolState::Reserved,
        )
        .unwrap();

    let pairs: Vec<_> = [
        path.as_path(),
        Path::new(&retained.path),
        Path::new(&deleted.path),
    ]
    .into_iter()
    .map(|checkout| {
        write_pair(
            &dir,
            checkout,
            &repo.join(".git/worktrees/missing"),
            true,
            FLOOR - 1_000,
        )
    })
    .collect();
    Sweep::default().run(&store, &dir, NOW);
    assert_pair(&pairs[0], false);
    assert_pair(&pairs[1], false);
    assert_pair(&pairs[2], true);
}
