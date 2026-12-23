use crate::ScratchDir;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use rusqlite::{Connection, OpenFlags};
use std::path::Path;

/// Keep the fixture files alive without holding the old writer lease. Drop all
/// old store handles before calling the returned opener.
pub fn prepare_store_restart(
    store: &AlfonsoCoreStore,
    owner: &str,
    path: &Path,
) -> impl FnOnce() -> AlfonsoCoreStore {
    let scratch = store.test_scratch_guard();
    let descriptor = dev_descriptor(owner, path.to_string_lossy());
    move || {
        let reopened = open_migrated_for_tests(&descriptor).expect("reopen durable store");
        match scratch {
            Some(scratch) => reopened.with_test_scratch(scratch),
            None => reopened,
        }
    }
}

/// Reopen a committed snapshot in an independent lease directory when a test
/// also needs to keep using the original writer.
pub fn copy_store_for_restart(path: &Path, owner: &str) -> AlfonsoCoreStore {
    let scratch = ScratchDir::new("store-restart-copy");
    let copy = scratch.join("store.db");
    let archive = path.with_file_name("archive.db");
    for (source, destination) in [(path, copy.clone()), (&archive, scratch.join("archive.db"))] {
        if source == path || source.exists() {
            Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .expect("open the fixture snapshot source")
                .execute("VACUUM INTO ?1", [destination.to_string_lossy().as_ref()])
                .expect("make a standalone snapshot of the fixture");
        }
    }
    open_migrated_for_tests(&dev_descriptor(owner, copy.to_string_lossy()))
        .expect("open the durable fixture copy")
        .with_test_scratch(scratch)
}
