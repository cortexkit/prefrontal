use super::tests::{fixture, hydrate_worker, install_trace, worker};
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[test]
fn hydration_skips_a_reclaimed_registered_source_without_a_git_refusal() {
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args([
            "--exact",
            "worktree::node_hydration::source_tests::reclaimed_source_fixture",
            "--ignored",
            "--nocapture",
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "child fixture failed:\n{stderr}");
}

#[test]
#[ignore = "subprocess fixture isolates the installed source owner lookup"]
fn reclaimed_source_fixture() {
    let fixture = fixture();
    let registry = admin(&fixture.primary).unwrap().join(SOURCES);
    std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
    let source = worker(&fixture, "bg_node_reclaimed_source");
    let fingerprint = hydrate_worker(&fixture, &source);
    let source_root = Path::new(&source.path);
    assert!(super::super::remove_task_worktree(&source, true).removed);
    assert_eq!(
        std::fs::symlink_metadata(source_root).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    assert!(read_state::<Vec<Source>>(&registry)
        .unwrap()
        .iter()
        .any(|entry| entry.worktree == source.path && entry.fingerprint == fingerprint));

    let owner_reads = Arc::new(AtomicUsize::new(0));
    let reads = Arc::clone(&owner_reads);
    install_source_state_lookup(Arc::new(move |_| {
        reads.fetch_add(1, Ordering::Relaxed);
        Vec::new()
    }));
    let next = worker(&fixture, "bg_node_after_reclaim");
    let lookups = || super::super::git_discovery::common_directory_lookups_for_test(source_root);
    let before = lookups();
    hydrate_worker(&fixture, &next);
    assert_eq!(
        lookups(),
        before,
        "hydration must not attempt Git discovery at the reclaimed source"
    );
    // Verify the counter catches a lookup even after the checkout and its seal are gone.
    assert!(super::super::discover_git_common_directory(source_root).is_err());
    assert_eq!(lookups(), before + 1);

    assert_eq!(
        install_trace(&next).as_deref(),
        Some("install --frozen-lockfile --ignore-scripts\n")
    );
    let sources = read_state::<Vec<Source>>(&registry).unwrap();
    assert!(sources.iter().any(|entry| entry.worktree == next.path));
    assert!(!sources.iter().any(|entry| entry.worktree == source.path));
    assert_eq!(owner_reads.load(Ordering::Relaxed), 0);

    assert!(super::super::remove_task_worktree(&next, true).removed);
}

#[test]
fn registry_write_prunes_missing_sources_before_the_cap() {
    let fixture = fixture();
    let live = worker(&fixture, "bg_node_oldest_live_source");
    let fingerprint = hydrate_worker(&fixture, &live);
    let registry = admin(&fixture.primary).unwrap().join(SOURCES);
    let mut sources = vec![Source {
        worktree: live.path.clone(),
        fingerprint: fingerprint.clone(),
    }];
    // The live checkout is oldest, so it would be evicted if the cap came first.
    sources.extend((0..31).map(|index| {
        Source {
            worktree: fixture
                .primary
                .join(format!("missing-checkout-{index}"))
                .to_string_lossy()
                .into_owned(),
            fingerprint: fingerprint.clone(),
        }
    }));
    atomic_state(&registry, &sources).unwrap();

    record(&fixture.primary, fingerprint, &BTreeMap::new()).unwrap();

    let remaining: Vec<_> = read_state::<Vec<Source>>(&registry)
        .unwrap()
        .into_iter()
        .map(|entry| PathBuf::from(entry.worktree))
        .collect();
    assert_eq!(remaining, [PathBuf::from(&live.path), fixture.primary]);
    assert!(super::super::remove_task_worktree(&live, true).removed);
}
