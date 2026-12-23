use rusqlite::Connection;

fn first(conn: &Connection, id: &str) -> Option<i64> {
    conn.query_row(
        "SELECT first_started_at FROM manager_task WHERE background_task_id=?1",
        [id],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn work_graph_first_start_is_written_once_on_initial_start() {
    let conn = crate::baseline::test_connection();
    conn.execute_batch(
        "INSERT INTO manager_task(background_task_id,task_state,started_at,status_snapshot,time_created,time_updated)
             VALUES ('new','pending',NULL,'pending',1,1);
         UPDATE manager_task SET task_state='running',started_at=500 WHERE background_task_id='new';
         UPDATE manager_task SET task_state='completed' WHERE background_task_id='new';
         UPDATE manager_task SET task_state='running',started_at=700 WHERE background_task_id='new';
         INSERT INTO manager_task(background_task_id,task_state,started_at,status_snapshot,time_created,time_updated)
             VALUES ('already_started','running',600,'running',1,1),
                    ('split_start','pending',NULL,'pending',1,1);
         UPDATE manager_task SET task_state='running' WHERE background_task_id='split_start';
         UPDATE manager_task SET started_at=800 WHERE background_task_id='split_start';",
    ).unwrap();

    assert_eq!(first(&conn, "new"), Some(500));
    assert_eq!(first(&conn, "already_started"), Some(600));
    assert_eq!(first(&conn, "split_start"), Some(800));
    for attempted in [Some(700_i64), None] {
        let error = conn
            .execute(
                "UPDATE manager_task SET first_started_at=?1 WHERE background_task_id='new'",
                [attempted],
            )
            .unwrap_err();
        assert_eq!(error.to_string(), "manager_task first start is immutable");
    }
    assert_eq!(first(&conn, "new"), Some(500));
}
