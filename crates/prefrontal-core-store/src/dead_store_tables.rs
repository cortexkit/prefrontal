//! Retired tables whose former feature or migration consumer no longer exists.

// Historical migration 169_gh_route_speech_receipt.sql is kept unchanged as
// shipped migration history, but its removed store module no longer registers
// it for replay. Migration 317 below drops its retired table from existing
// stores; new stores do not need to create that table.
#[cfg(test)]
mod tests {
    #[test]
    fn retired_tables_are_absent_after_store_open() {
        // A per-test scratch store: the store opens its path as a file, so a
        // literal ":memory:" would be a shared file in the crate directory.
        let dir = crate::ScratchDir::new("dead-store-tables");
        let descriptor =
            crate::dev_descriptor("dead-store-tables", dir.join("store.db").to_string_lossy());
        let store = crate::open_migrated_for_tests(&descriptor)
            .unwrap()
            .with_test_scratch(dir);
        const TABLES: &[&str] = &[
            "gh_route_speech_receipt",
            "room_meeting_hand_wake",
            "bus_peer_legacy_cutover",
            "board_projection_rooms",
            "hire_identity_mapping",
            "org_ask",
            "org_ask_annotation",
            "org_effect_ledger",
            "org_acting_for_record",
            "org_jti_replay",
            "org_subject_fact",
            "org_bundle",
            "org_snapshot",
            "provider_registry",
        ];
        store
            .with_conn(|conn| {
                for table in TABLES {
                    let present: bool = conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
                        [table],
                        |row| row.get(0),
                    )?;
                    assert!(!present, "retired table {table} survived store open");
                }
                Ok(())
            })
            .unwrap();
    }
}
