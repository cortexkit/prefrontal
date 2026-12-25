//! Test seams that edit a reclaim candidate between the sweep's witness and its
//! removal, to prove the sweep notices work written in that window. Expanded
//! beside `worktree_runtime_items!` at the composition root, so the
//! `#[cfg(test)]` items compile with the crate whose tests use them.

#[macro_export]
macro_rules! worktree_reclaim_test_seam_items {
    () => {
        #[cfg(any(test, feature = "test-support"))]
        pub static RECLAIM_POST_CACHE_PURGE_EDIT: Mutex<Option<String>> = Mutex::new(None);

        /// Task id whose candidate gets a transient immediate entry (created, then deleted) after the
        /// sweep's witness, the way macOS Spotlight's importer touches a freshly written directory.
        #[cfg(any(test, feature = "test-support"))]
        pub static RECLAIM_POST_WITNESS_TRANSIENT_ENTRY: Mutex<Option<String>> = Mutex::new(None);

        #[cfg(any(test, feature = "test-support"))]
        fn inject_post_witness_transient_entry(
            candidates: &[crate::disk_truth::DiskTruthCandidate],
        ) {
            let mut target = RECLAIM_POST_WITNESS_TRANSIENT_ENTRY.lock().unwrap();
            let Some(candidate) = candidates
                .iter()
                .find(|candidate| target.as_deref() == Some(&candidate.task_id))
            else {
                return;
            };
            target.take();
            // Deliberately not an `mds` tracking name: this proves the directory's own mtime is not part
            // of the witness, independently of the name exclusion for those files.
            let transient = candidate.path.join("transient-entry.tmp");
            std::fs::write(&transient, b"").unwrap();
            std::fs::remove_file(&transient).unwrap();
            // Move the directory's own mtime past the witness even on a same-millisecond run, so the
            // directory-mtime signal this transient produces is guaranteed to be visible.
            prefrontal_test_support::set_fixture_modified(
                &candidate.path,
                std::time::UNIX_EPOCH
                    + Duration::from_millis((candidate.newest_mtime_ms + 1_000) as u64),
            )
            .unwrap();
            assert_ne!(
                crate::disk_truth::newest_immediate_entry_mtime_ms(&candidate.path).unwrap(),
                candidate.newest_mtime_ms,
                "the transient entry must move the newest immediate-entry mtime"
            );
        }

        #[cfg(any(test, feature = "test-support"))]
        fn inject_post_cache_purge_edit(candidates: &[crate::disk_truth::DiskTruthCandidate]) {
            let mut target = RECLAIM_POST_CACHE_PURGE_EDIT.lock().unwrap();
            let Some(candidate) = candidates
                .iter()
                .find(|candidate| target.as_deref() == Some(&candidate.task_id))
            else {
                return;
            };
            target.take();
            let path = candidate.path.join("post-purge-edit.txt");
            std::fs::write(&path, "work written after cache purge\n").unwrap();
            // Force a distinct immediate-entry mtime even on a fast, same-millisecond sweep.
            prefrontal_test_support::set_fixture_modified(
                &path,
                std::time::UNIX_EPOCH
                    + Duration::from_millis((candidate.newest_mtime_ms + 1_000) as u64),
            )
            .unwrap();
        }
    };
}

pub use crate::worktree_reclaim_test_seam_items;
