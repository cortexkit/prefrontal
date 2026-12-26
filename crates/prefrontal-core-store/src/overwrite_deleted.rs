use rusqlite::Connection;

/// Let SQLite write zeros over what a statement deletes. Without it, a text that is
/// gone from every table stays readable in the file until its page is used again,
/// which can take months in a large store: deleting a chat or a finished worker's
/// texts would only hide them.
///
/// A long text's pages are written once more when they are freed. That is about as
/// much as the text itself, and rare beside what the store writes all day.
///
/// Switch it on after the open's schema steps. A step that drops or rebuilds a large
/// table would otherwise write that whole table a second time before the module can
/// answer its first health check.
pub(crate) fn enable(conn: &Connection) -> rusqlite::Result<()> {
    conn.pragma_update(None, "secure_delete", "ON")
}

#[cfg(test)]
mod tests {
    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    fn holds(path: &std::path::Path, text: &str) -> bool {
        std::fs::read(path)
            .unwrap()
            .windows(text.len())
            .any(|bytes| bytes == text.as_bytes())
    }

    #[test]
    fn a_deleted_text_is_gone_from_the_store_file() {
        let scratch = ScratchDir::new("overwrite-deleted");
        let file = scratch.path().join("store.db");
        let store =
            open_migrated_for_tests(&dev_descriptor("overwrite-deleted", file.to_string_lossy()))
                .unwrap();
        // Long enough to need pages of its own, which a deletion only marks as free.
        let text = "what the person deleted ".repeat(1_000);
        let checkpoint = || {
            store
                .with_conn(|conn| {
                    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                        row.get::<_, i64>(0)
                    })
                })
                .unwrap()
        };
        store
            .with_conn(|conn| {
                conn.execute_batch("CREATE TABLE deleted_text_fixture(body TEXT)")?;
                conn.execute("INSERT INTO deleted_text_fixture VALUES(?1)", [&text])
            })
            .unwrap();
        assert_eq!(checkpoint(), 0);
        assert!(holds(&file, "what the person deleted"));
        store
            .with_conn(|conn| conn.execute("DELETE FROM deleted_text_fixture", []))
            .unwrap();
        assert_eq!(checkpoint(), 0);
        assert!(!holds(&file, "what the person deleted"));
    }
}
