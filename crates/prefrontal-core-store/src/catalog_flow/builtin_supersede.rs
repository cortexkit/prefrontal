//! Records which Basal templates replace built-in flows.
//!
//! The supersede table was added by migration 4 of the catalog pack migration series.

use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, OptionalExtension};

impl AlfonsoCoreStore {
    pub fn builtin_flow_replacement(
        &self,
        package: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT replacement FROM builtin_flow_supersede WHERE package=?1",
                [package],
                |row| row.get(0),
            )
            .optional()
        })
    }

    pub fn record_builtin_flow_supersede(
        &self,
        package: &str,
        replacement: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT INTO builtin_flow_supersede VALUES (?1,?2)
                 ON CONFLICT(package) DO UPDATE SET replacement=excluded.replacement",
                params![package, replacement],
            )?;
            Ok(())
        })
    }

    /// Seeds a catalog flow pack row of the kind an earlier release wrote at prefetch.
    #[cfg(any(test, feature = "test-support"))]
    pub fn seed_legacy_catalog_flow_pack(
        &self,
        package: &str,
        flow_version: i64,
        name: &str,
        version: &str,
        hash: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT INTO catalog_flow_pack(package,flow_version,name,version,archive_sha256,manifest_sha256,prefetched_at_ms) \
                 VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![package, flow_version, name, version, hash, hash, now],
            )?;
            Ok(())
        })
    }
}

#[cfg(test)]
#[test]
fn builtin_flow_replacement_reads_while_the_writer_is_held() {
    let scratch = crate::ScratchDir::new("builtin-flow-replacement-reader");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "builtin-flow-replacement-reader",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.record_builtin_flow_supersede("old", "new").unwrap();
    std::thread::scope(|scope| {
        let held = store.write_ledger_gate.lock().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let store = &store;
        scope.spawn(move || {
            let _ = done_tx.send(store.builtin_flow_replacement("old"));
        });
        let replacement = done_rx.recv_timeout(std::time::Duration::from_secs(5));
        drop(held);
        assert_eq!(
            replacement
                .expect("read must not queue for the writer")
                .unwrap()
                .as_deref(),
            Some("new")
        );
    });
}
