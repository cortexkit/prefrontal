use super::*;
use std::os::unix::fs::symlink;

#[test]
fn cleanup_unlinks_target_without_deleting_external_output() {
    let scratch = prefrontal_core_store::ScratchDir::new("build-output-unlink");
    let worktree = scratch.path().join("checkout");
    let external = scratch.path().join("output/checkout");
    std::fs::create_dir(&worktree).unwrap();
    std::fs::create_dir_all(&external).unwrap();
    std::fs::write(external.join("CACHEDIR.TAG"), "cache marker").unwrap();
    let output = external.join("output.bin");
    std::fs::write(&output, "build output").unwrap();
    let target = worktree.join("target");
    symlink(&external, &target).unwrap();

    assert!(remove(&worktree, &target).unwrap());
    assert_eq!(
        target.symlink_metadata().unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert_eq!(std::fs::read_to_string(output).unwrap(), "build output");
}

#[test]
fn reclaim_link_walk_reads_each_cargo_config_once_and_keeps_unrelated_links() {
    let scratch = prefrontal_core_store::ScratchDir::new("build-output-walk-owners");
    let worktree = scratch.path().join("checkout");
    let member = worktree.join("crates/member");
    for (owner, config, contents) in [
        (
            &worktree,
            "config.toml",
            "[build]\ntarget-dir = 'build/root'",
        ),
        (
            &member,
            "config",
            "[env]\nCARGO_TARGET_DIR = { value = 'build/member', relative = true }",
        ),
    ] {
        std::fs::create_dir_all(owner.join(".cargo")).unwrap();
        std::fs::create_dir_all(owner.join("build")).unwrap();
        std::fs::create_dir_all(owner.join("src")).unwrap();
        std::fs::write(owner.join("Cargo.toml"), "").unwrap();
        std::fs::write(owner.join(".cargo").join(config), contents).unwrap();
        for i in 0..128 {
            std::fs::write(owner.join("src").join(format!("file-{i}.rs")), "").unwrap();
        }
    }
    let external = scratch.path().join("output");
    std::fs::create_dir(&external).unwrap();
    std::fs::write(external.join("artifact"), "keep").unwrap();
    let caches = [
        "target",
        "build/root",
        "crates/member/build/member",
        "node_modules",
    ];
    for path in caches {
        symlink(&external, worktree.join(path)).unwrap();
    }
    symlink("src/file-0.rs", worktree.join("source-alias")).unwrap();
    symlink(&external, worktree.join("unrelated")).unwrap();

    CARGO_CONFIG_READS.with(|reads| reads.set(0));
    remove_links_before_reclaim(&worktree).unwrap();

    assert_eq!(CARGO_CONFIG_READS.with(|reads| reads.get()), 2);
    for path in caches {
        assert_eq!(
            worktree.join(path).symlink_metadata().unwrap_err().kind(),
            io::ErrorKind::NotFound,
            "{path}"
        );
    }
    assert!(worktree.join("source-alias").is_symlink());
    assert!(worktree.join("unrelated").is_symlink());
    assert!(external.join("artifact").is_file());
}

#[test]
fn ignored_reclaim_walk_reads_cargo_config_once() {
    use super::super::{
        authored_leftovers_from_status_listing, classify_reclaim_status_listing,
        WorktreeDirtyClassification,
    };

    let scratch = prefrontal_core_store::ScratchDir::new("ignored-reclaim-cargo-config");
    let checkout = scratch.path().join("checkout");
    let primary = scratch.path().join("primary");
    let docs = ".cortexkit/internal-docs";
    for root in [&checkout, &primary] {
        std::fs::create_dir_all(root.join(docs)).unwrap();
        for i in 0..8 {
            std::fs::write(root.join(docs).join(format!("note-{i}")), "hydrated").unwrap();
        }
    }
    std::fs::create_dir(checkout.join(".cargo")).unwrap();
    std::fs::write(checkout.join("Cargo.toml"), "").unwrap();
    std::fs::write(
        checkout.join(".cargo/config.toml"),
        "[build]\ntarget-dir = '.cortexkit/cache'",
    )
    .unwrap();
    std::fs::create_dir(checkout.join(".cortexkit/cache")).unwrap();
    std::fs::write(checkout.join(".cortexkit/cache/artifact"), "build output").unwrap();
    let status = "!! .cortexkit/\0";
    let checkout_path = checkout.to_str().unwrap();
    let primary_path = primary.to_str().unwrap();

    CARGO_CONFIG_READS.with(|reads| reads.set(0));
    assert_eq!(
        classify_reclaim_status_listing(checkout_path, primary_path, status).unwrap(),
        WorktreeDirtyClassification::Droppings
    );
    assert_eq!(CARGO_CONFIG_READS.with(|reads| reads.get()), 1);

    let edited = format!("{docs}/note-0");
    std::fs::write(checkout.join(&edited), "edited").unwrap();
    CARGO_CONFIG_READS.with(|reads| reads.set(0));
    let leftovers =
        authored_leftovers_from_status_listing(checkout_path, primary_path, status).unwrap();
    assert_eq!(leftovers.len(), 1);
    assert_eq!(leftovers[0].path, edited);
    assert_eq!(CARGO_CONFIG_READS.with(|reads| reads.get()), 1);
}

#[cfg(target_os = "macos")]
#[test]
fn checkout_removal_uses_background_qos_and_restores_the_thread() {
    use super::background_qos::darwin;
    use std::sync::atomic::{AtomicBool, Ordering};

    static OBSERVED: AtomicBool = AtomicBool::new(false);
    let scratch = prefrontal_core_store::ScratchDir::new("checkout-removal-qos");
    let checkout = scratch.path().join("checkout");
    std::fs::create_dir(&checkout).unwrap();
    let path = checkout.to_str().unwrap();

    // Use a dedicated thread because the test sets a non-default relative priority.
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                // SAFETY: these QoS APIs read or change the calling thread only.
                assert_eq!(
                    unsafe { darwin::pthread_set_qos_class_self_np(darwin::UTILITY, -2) },
                    0
                );
                super::super::set_reclaim_remove_hook_for_test(
                    Some(path.into()),
                    Some(|_| {
                        // SAFETY: qos_class_self reads the calling thread's class.
                        assert_eq!(unsafe { darwin::qos_class_self() }, darwin::BACKGROUND);
                        OBSERVED.store(true, Ordering::Relaxed);
                    }),
                );
                let result = super::super::remove_directory_after_teardown(path, None, None);
                super::super::set_reclaim_remove_hook_for_test(None, None);
                assert!(result.removed, "{result:?}");
                assert!(OBSERVED.load(Ordering::Relaxed));

                let mut class = darwin::UNSPECIFIED;
                let mut priority = 0;
                // SAFETY: this reads the current thread and writes to local out parameters.
                assert_eq!(
                    unsafe {
                        darwin::pthread_get_qos_class_np(
                            libc::pthread_self(),
                            &mut class,
                            &mut priority,
                        )
                    },
                    0
                );
                assert_eq!((class, priority), (darwin::UTILITY, -2));
            })
            .join()
            .unwrap();
    });
}
