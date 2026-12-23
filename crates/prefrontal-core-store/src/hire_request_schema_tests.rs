use rusqlite::{ffi, params, Connection};

use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

fn insert(conn: &Connection, key: &str, placement: &str) -> rusqlite::Result<usize> {
    conn.execute(
        "INSERT INTO hire_requests(request_key, params_json, placement, project_id,
                                   workspace_id, created_at_ms, updated_at_ms)
         VALUES (?1, '{}', ?2, ?3, ?4, 1, 1)",
        params![
            key,
            placement,
            (!matches!(placement, "workspace_head" | "cto")).then_some("same-id"),
            matches!(placement, "workspace_head" | "cto").then_some("same-id")
        ],
    )
}

fn assert_claim_taken(conn: &Connection, key: &str, placement: &str) {
    let error = insert(conn, key, placement).unwrap_err();
    assert_eq!(
        error.sqlite_error().unwrap().extended_code,
        ffi::SQLITE_CONSTRAINT_UNIQUE
    );
}

#[test]
fn hire_requests_hold_one_claim_per_project_head_until_release() {
    let dir = ScratchDir::new("hire-request-schema");
    let store = open_migrated_for_tests(&dev_descriptor(
        "hire-request-schema",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_conn(|conn| {
            insert(conn, "head-1", "head")?;
            insert(conn, "workspace-1", "workspace_head")?;
            assert_claim_taken(conn, "head-2", "head");
            insert(conn, "workspace-2", "workspace_head")?;
            insert(conn, "hiree-1", "hiree")?;
            insert(conn, "hiree-2", "hiree")?;

            conn.execute(
                "UPDATE hire_requests SET state = 'failed' WHERE request_key = 'head-1'",
                [],
            )?;
            assert_claim_taken(conn, "head-2", "head");
            conn.execute(
                "UPDATE hire_requests SET state = 'started' WHERE request_key = 'head-1'",
                [],
            )?;
            assert_claim_taken(conn, "head-2", "head");
            conn.execute(
                "UPDATE hire_requests SET claim_released_at_ms = 2 WHERE request_key = 'head-1'",
                [],
            )?;
            insert(conn, "head-2", "head")?;

            let keys: Vec<Option<String>> = conn.prepare(
            "SELECT claim_key FROM hire_requests WHERE request_key IN ('workspace-1', 'head-1', 'hiree-1')
             ORDER BY request_key",
        )?.query_map([], |row| row.get(0))?.collect::<rusqlite::Result<_>>()?;
            assert_eq!(
                keys,
                [
                    Some("head:same-id".into()),
                    None,
                    None,
                ]
            );
            Ok(())
        })
        .unwrap();
}
