//! The tables and the trigger that the OpenCode and Pi plugin heads used. Every
//! head now runs on a runner, so nothing reads or writes them.
//!
//! Their creating migrations still run when a new store opens: a released
//! migration never changes, and `299_remove_filesystem_root_providers.sql`
//! deletes from one of these tables. [`drop_retired`] then removes all of them
//! on every open, after every migration that could create them has run, so a
//! new store and an upgraded one end with the same schema.

#[cfg(test)]
mod tests {
    use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
    use rusqlite::params;

    const RETIRED: [(&str, &str); 4] = [
        ("trigger", "ask_pi_answer_landed"),
        ("index", "pi_plugin_released_registration_released_at_idx"),
        ("table", "pi_plugin_released_registration"),
        ("table", "head_tool_snapshot"),
    ];

    fn present(store: &AlfonsoCoreStore) -> Vec<String> {
        store
            .with_conn(|conn| {
                let mut found = Vec::new();
                for (kind, name) in RETIRED {
                    let exists: bool = conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type=?1 AND name=?2)",
                        params![kind, name],
                        |row| row.get(0),
                    )?;
                    if exists {
                        found.push(name.to_owned());
                    }
                }
                Ok(found)
            })
            .unwrap()
    }

    /// The schema checks every test below ends with: nothing retired is left,
    /// the ask delivery trigger that stays is still there, no foreign key is
    /// broken, and every view still answers.
    fn assert_clean(store: &AlfonsoCoreStore) {
        assert!(present(store).is_empty(), "{:?}", present(store));
        store
            .with_conn(|conn| {
                let kept: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema
                     WHERE type='trigger' AND name='ask_answer_intent_delivered')",
                    [],
                    |row| row.get(0),
                )?;
                assert!(kept);
                let broken: i64 =
                    conn.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |row| {
                        row.get(0)
                    })?;
                assert_eq!(broken, 0);
                let views = conn
                    .prepare("SELECT name FROM sqlite_schema WHERE type='view'")?
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for view in views {
                    conn.prepare(&format!("SELECT * FROM \"{view}\" LIMIT 1"))?
                        .query([])?
                        .next()?;
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn a_new_store_ends_without_the_plugin_tables() {
        let dir = crate::ScratchDir::new("retired-plugin-tables-new");
        let store = open_migrated_for_tests(&dev_descriptor(
            "retired-plugin-tables-new",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(dir);
        assert_clean(&store);
    }
}
