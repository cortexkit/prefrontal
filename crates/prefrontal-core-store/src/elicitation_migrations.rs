//! Migration history only; the retired card plane has no store API.

#[cfg(test)]
mod tests {
    #[test]
    fn retired_card_tables_are_absent_after_store_open() {
        let dir = crate::ScratchDir::new("retired-card-migration");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "retired-card-migration",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store.with_conn(|conn| {
            let tables: i64 = conn.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name IN ('elicitation_records','elicitation_answers')",
                [], |row| row.get(0),
            )?;
            assert_eq!(tables, 0);
            Ok(())
        }).unwrap();
    }
}
