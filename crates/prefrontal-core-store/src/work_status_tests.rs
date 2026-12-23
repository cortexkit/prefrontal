use super::*;
use rusqlite::{types::Value, StatementStatus};

const OWNER: &str = "agent_aaaaaaaa";

fn work_id(row: &[Value]) -> &str {
    let Value::Text(id) = &row[0] else {
        panic!("expected a text work ID: {row:?}");
    };
    id
}

fn candidate_rows(store: &AlfonsoCoreStore) -> (Vec<Vec<Value>>, i32) {
    store
        .with_read(|conn| {
            let sql = OPEN_WORK_STATUS_CREATOR.sql(conn, WORK_STATUS_SQL)?;
            let mut statement = conn.prepare(&sql)?;
            let columns = statement.column_count();
            let mut rows = statement
                .query_map([OWNER], |row| (0..columns).map(|i| row.get(i)).collect())?
                .collect::<rusqlite::Result<Vec<Vec<Value>>>>()?;
            rows.sort_by(|a, b| work_id(a).cmp(work_id(b)));
            Ok((rows, statement.get_status(StatementStatus::VmStep)))
        })
        .unwrap()
}

#[test]
fn work_status_creator_seek_does_not_read_closed_history() {
    let scratch = crate::ScratchDir::new("work-status-creator-history");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "work-status-creator-history",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    crate::agent_details_fixtures::seed(&store).unwrap();
    // Give each open row just one ownership path, and leave the launch and
    // campaign arms a closed row so they still exercise the outer state gate.
    store.with_board_write_for_test(|conn| conn.execute_batch(
        "UPDATE manager_task SET parent_session_id='head-b' WHERE background_task_id='bg_broca';
         UPDATE work_items SET created_by='head-b' WHERE id='wi_bg_native';
         UPDATE manager_task SET parent_session_id='head-a' WHERE background_task_id='bg_foreign';
         UPDATE work_items SET status='done' WHERE id='wi_bg_foreign';
         INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,campaign_id,campaign_role) VALUES
           ('slice','task','Slice','open','head-b',1,1,'ct_spec','s1'),
           ('closed-slice','task','Closed','cancelled','head-b',1,1,'ct_spec','s2');"
    )).unwrap();

    let (before_build, _) = candidate_rows(&store);
    assert_eq!(
        before_build.iter().map(|r| work_id(r)).collect::<Vec<_>>(),
        ["slice", "wi_bg_broca", "wi_bg_native"]
    );
    store.prepare_deferred_migration_indexes().unwrap();
    let (before_history, baseline_steps) = candidate_rows(&store);
    assert_eq!(before_history, before_build);

    store.with_board_write_for_test(|conn| conn.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<5000)
         INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at)
         SELECT 'history-'||i,'task','History','History',
           CASE i%3 WHEN 0 THEN 'done' WHEN 1 THEN 'cancelled' ELSE 'settled' END,'head-a',1,1 FROM n;"
    )).unwrap();

    let plan = store.work_status_explain_for_tests(OWNER).unwrap();
    assert!(
        plan.iter().any(|line| {
            line.starts_with("SEARCH ") && line.contains("work_items_work_status_open_creator_idx")
        }),
        "{plan:#?}"
    );
    let (after_history, steps) = candidate_rows(&store);
    assert_eq!(after_history, before_history);
    assert!(
        steps <= baseline_steps + 100,
        "closed history increased VM steps from {baseline_steps} to {steps}"
    );
}

#[test]
fn work_status_campaign_arm_uses_open_work_index() {
    const INDEX: &str = "board_open_campaign_work_idx";
    let scratch = crate::ScratchDir::new("work-status-campaign-history");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "work-status-campaign-history",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    crate::agent_details_fixtures::seed(&store).unwrap();
    // Broca is owned through its creator, native through its launch, and the
    // unexecuted slice through its campaign. The standalone item needs an execution.
    store
        .with_board_write_for_test(|conn| {
            conn.execute_batch(
                "UPDATE manager_task SET parent_session_id='head-b' WHERE background_task_id='bg_broca';
                 UPDATE work_items SET created_by='session-bg_native' WHERE id='wi_bg_broca';
                 UPDATE work_items SET created_by='head-b' WHERE id='wi_bg_native';
                 UPDATE consult SET caller_session='head-b', consult_kind='spec' WHERE consult_id='ct_athena';
                 INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,campaign_id,campaign_revision,campaign_role) VALUES
                   ('slice','task','Slice','open','head-b',1,1,'ct_spec',0,'s1'),
                   ('settled-slice','task','Settled','settled','head-b',1,1,'ct_spec',0,'s2'),
                   ('other-slice','task','Other slice','open','head-b',1,1,'ct_athena',0,'s1'),
                   ('no-execution','task','No execution','open','head-a',1,1,NULL,NULL,NULL);
                 WITH RECURSIVE n(i) AS (VALUES(3) UNION ALL SELECT i+1 FROM n WHERE i<622)
                 INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,campaign_id,campaign_revision,campaign_role)
                 SELECT 'history-'||i,'task','History',CASE i%2 WHEN 0 THEN 'done' ELSE 'cancelled' END,
                   'head-b',1,1,'ct_spec',0,'s'||i FROM n;",
            )
        })
        .unwrap();

    assert!(!store
        .with_read(|conn| crate::startup_indexes::index_present(conn, INDEX))
        .unwrap());
    let (before_build, _) = candidate_rows(&store);
    assert_eq!(
        before_build.iter().map(|r| work_id(r)).collect::<Vec<_>>(),
        ["slice", "wi_bg_broca", "wi_bg_native"]
    );

    store.prepare_deferred_migration_indexes().unwrap();
    store
        .with_board_write_for_test(|conn| conn.execute_batch("ANALYZE work_items"))
        .unwrap();
    let plan = store.work_status_explain_for_tests(OWNER).unwrap();
    assert!(
        plan.iter()
            .any(|line| line.starts_with("SEARCH work_items ")
                && line.contains(INDEX)
                && line.contains("(campaign_id=?)")),
        "{plan:#?}"
    );
    let (after_build, _) = candidate_rows(&store);
    assert_eq!(after_build, before_build);
}
