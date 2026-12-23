#[cfg(test)]
mod tests {
    use crate::{dev_descriptor, open_migrated_for_tests};

    #[test]
    fn migration_307_drops_only_core_github_wake_storage() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "prefrontal-github-wake-retirement-{}-{nonce}.db",
            std::process::id(),
        ));
        let _ = std::fs::remove_file(&path);
        let store = open_migrated_for_tests(&dev_descriptor(
            "github-wake-retirement",
            path.to_string_lossy(),
        ))
        .unwrap();
        store
            .with_conn(|connection| {
                for table in [
                    "external_event_pending",
                    "external_event_seen",
                    "external_event_reaction_marker",
                ] {
                    let exists: bool = connection.query_row(
                        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
                        [table],
                        |row| row.get(0),
                    )?;
                    assert!(!exists, "retired table {table} still exists");
                }
                for index in [
                    "idx_wake_fire_external_event_item_identity",
                    "idx_wake_fire_external_event_reaction_window",
                    "idx_wake_fire_external_event_first_delivery",
                ] {
                    let exists: bool = connection.query_row(
                        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name=?1)",
                        [index],
                        |row| row.get(0),
                    )?;
                    assert!(!exists, "retired index {index} still exists");
                }
                let wake_fire_exists: bool = connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='wake_fire')",
                    [],
                    |row| row.get(0),
                )?;
                assert!(wake_fire_exists, "shared wake-fire storage was removed");
                let retired_policy_rows: i64 = connection.query_row(
                    "SELECT COUNT(*) FROM wake_policy WHERE created_by='migration:external_event_update_debounce'",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(retired_policy_rows, 0);
                let retired_config_rows: i64 = connection.query_row(
                    "SELECT COUNT(*) FROM module_config WHERE key='events_suppress_actors' OR key GLOB 'events_suppress_actors:*'",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(retired_config_rows, 0);
                let foreign_key_violations: i64 = connection.query_row(
                    "SELECT COUNT(*) FROM pragma_foreign_key_check",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(foreign_key_violations, 0);
                Ok(())
            })
            .unwrap();
        drop(store);
        let _ = std::fs::remove_file(path);
    }
}
