use super::{catalog_sends_sql, CATALOG_SENDS_BY_RUN_SQL, CATALOG_SENDS_SQL};
use rusqlite::{params, types::Value, Connection};

#[test]
fn one_run_costs_the_newest_sends_and_the_open_ones() {
    let scratch = crate::ScratchDir::new("head-catalog-sends");
    let path = scratch.join("store.db");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "head-catalog-sends",
        path.to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    store
        .with_conn(|c| {
            c.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<599)
                 INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,
                    address_json,residence_epoch,delivery_mode,phase,created_at_ms,sending_at_ms,
                    settled_at_ms,runner_run_id,runner_submission_id,wire_request_json)
                 SELECT printf('inbox-%03d',i),printf('send-%03d',i),'head','agent','wake','runner',
                    '{\"runner_module\":\"broca\",\"session\":\"chat\",\"harness\":\"broca\",\"project_root\":\"/p\"}',
                    1,'plain',CASE WHEN i IN (3,599) THEN 'sending' ELSE 'settled' END,i,i,
                    CASE WHEN i NOT IN (3,599) THEN i END,
                    CASE WHEN i<>3 THEN printf('run-%d',i) END,
                    printf('submission-%d',i),
                    json_object('pad',printf('%.*c',3500,'p'),'_core_media',json('{\"fallback_reason\":\"text\"}'))
                 FROM n;",
            )?;
            assert_eq!(catalog_sends_sql(c)?, CATALOG_SENDS_SQL);
            Ok(())
        })
        .unwrap();
    let sends = |sql: &str, run: &str| -> (Vec<Vec<Value>>, i32) {
        let c =
            Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let mut stmt = c.prepare(sql).unwrap();
        crate::cold_read_test::count(&c, || {
            stmt.query_map(
                params!["agent", 1, "runner", "broca", "chat", "broca", "/p", run],
                |row| (0..5).map(|i| row.get::<_, Value>(i)).collect(),
            )
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
        })
    };
    let cases: [(&str, &[&str]); 5] = [
        ("run-599", &["inbox-599", "inbox-003"]),
        ("run-100", &["inbox-100", "inbox-003"]),
        ("run-99", &["inbox-003"]),
        ("run-4", &["inbox-003"]),
        ("started by the person", &["inbox-003"]),
    ];
    let before: Vec<_> = cases
        .iter()
        .map(|(run, _)| sends(CATALOG_SENDS_SQL, run))
        .collect();
    store.prepare_deferred_migration_indexes().unwrap();
    let actual_sql = store.with_read(catalog_sends_sql).unwrap();
    assert_eq!(actual_sql, CATALOG_SENDS_BY_RUN_SQL);
    for ((run, expected), (original, pages_before)) in cases.into_iter().zip(before) {
        let (actual, pages_after) = sends(actual_sql, run);
        assert_eq!(original, actual, "{run}");
        assert_eq!(
            original
                .iter()
                .map(|row| row[0].clone())
                .collect::<Vec<_>>(),
            expected
                .iter()
                .map(|id| Value::Text((*id).into()))
                .collect::<Vec<_>>(),
            "{run}"
        );
        assert_eq!(
            actual.last().unwrap()[1],
            Value::Text("send-003-text".into())
        );
        eprintln!("catalog sends {run}: {pages_before} -> {pages_after} cold pages");
        assert!(pages_after * 4 < pages_before);
    }
}
