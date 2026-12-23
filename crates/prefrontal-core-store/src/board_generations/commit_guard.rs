use rusqlite::Connection;

pub(crate) fn install(conn: &Connection) -> rusqlite::Result<()> {
    if !super::agent::installed(conn)? {
        return Ok(());
    }
    // ChangeFeed owns sqlite3_commit_hook, and SQLite forbids that callback
    // from querying its connection. A deferred foreign key checks the real
    // transaction instead, including implicit commits and savepoint rollback.
    conn.execute_batch(
        "CREATE TEMP TABLE IF NOT EXISTS board_queue_drained(name TEXT PRIMARY KEY);
         CREATE TEMP TABLE IF NOT EXISTS board_queue_not_drained(
             name TEXT PRIMARY KEY REFERENCES board_queue_drained(name) DEFERRABLE INITIALLY DEFERRED
         );",
    )?;
    for queue in [
        "board_change_pending",
        "board_generation_pending",
        "board_generation_dirty_owner",
    ] {
        for (suffix, op) in [("i", "INSERT"), ("u", "UPDATE"), ("d", "DELETE")] {
            let trigger = format!("guard_{queue}_{suffix}");
            conn.execute_batch(&format!(
                "CREATE TEMP TRIGGER IF NOT EXISTS {trigger} AFTER {op} ON main.{queue} BEGIN
                 DELETE FROM board_queue_not_drained WHERE name='{queue}';
                 INSERT INTO board_queue_not_drained SELECT '{queue}' WHERE EXISTS(SELECT 1 FROM main.{queue});
                 END;",
            ))?;
        }
    }
    Ok(())
}
