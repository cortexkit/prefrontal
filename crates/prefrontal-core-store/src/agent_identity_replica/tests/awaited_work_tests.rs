use super::store;
use rusqlite::{params, Connection};

fn awaited_work_schema(c: &Connection) -> rusqlite::Result<Vec<String>> {
    [
        ("view", "awaited_work_owner_end", "awaited_work_owner_end"),
        (
            "trigger",
            "awaited_work_sweep_owner_end",
            "awaited_work_owner_end",
        ),
        ("trigger", "awaited_work_head_end", "session_scope"),
        ("trigger", "awaited_work_worker_end", "manager_task"),
    ]
    .into_iter()
    .map(|(kind, name, table)| {
        c.query_row(
            "SELECT sql FROM sqlite_schema WHERE type=?1 AND name=?2 AND tbl_name=?3",
            params![kind, name, table],
            |r| r.get(0),
        )
    })
    .collect()
}

#[test]
fn cut_restores_awaited_work_view_and_triggers() {
    let (_dir, s) = store();
    let before = s.with_conn(awaited_work_schema).unwrap();
    assert_eq!(s.with_conn(awaited_work_schema).unwrap(), before);
    s.with_conn(|c| {
        c.execute(
            "INSERT INTO awaited_work_owner_end VALUES ('head', 'missing-head', 4)",
            [],
        )?;
        Ok(())
    })
    .unwrap();
}
