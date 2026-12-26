use super::*;
use crate::{AlfonsoCoreStore, ScratchDir};
use rusqlite::{params, types::Value};

const LEGACY: &str = include_str!("../tests/fixtures/legacy_agent_details_work.sql");
const OWNED: &str = concat!(
    include_str!("agent_details_owned_candidates.sql"),
    include_str!("agent_details_work_states.sql")
);

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("stored-ownership");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "ownership",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    crate::agent_details_fixtures::seed(&store).unwrap();
    (dir, store)
}

fn task(c: &Connection, id: &str, parent: &str, session: Option<&str>, at: i64) {
    c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,task_state,status_snapshot,time_created,time_updated) VALUES(?1,?2,?3,'running','running',?4,?4)", params![id,parent,session,at]).unwrap();
}

fn item(c: &Connection, id: &str, creator: &str, campaign: Option<&str>) {
    c.execute("INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,campaign_id,campaign_role) VALUES(?1,'task',?1,'open',?2,100,100,?3,'s1')", params![id,creator,campaign]).unwrap();
}

fn consult(c: &Connection, id: &str, caller: &str) {
    c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES(?1,'verdict','primary',?2,'/fixture','{}','{}','fanout',0,-1,100,100,'/fixture','project_fixture',0)",params![id,caller]).unwrap();
}

fn execution(c: &Connection, id: &str, work: &str, task: &str, at: i64) {
    c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES(?1,?2,?3,?4,'/fixture')", params![id,work,task,at]).unwrap();
}

fn owner(c: &Connection, table: &str, key: &str, id: &str) -> Option<String> {
    let kind = match table {
        "manager_task" => "task",
        "work_items" => "item",
        "consult" => "consult",
        _ => panic!("unknown owner kind: {table}.{key}"),
    };
    c.query_row(
        "SELECT (SELECT agent_id FROM work_owner WHERE kind=?1 AND id=?2)",
        [kind, id],
        |r| r.get(0),
    )
    .unwrap()
}

fn assert_owner(c: &Connection, table: &str, key: &str, id: &str, expected: Option<&str>) {
    assert_eq!(
        owner(c, table, key, id).as_deref(),
        expected,
        "{table}: {id}"
    );
}

#[test]
fn boot_keeps_current_revision_and_ownership_triggers_and_repairs_changed_ones() {
    use crate::read_input_revisions as revisions;

    fn catalog(conn: &Connection) -> rusqlite::Result<std::collections::BTreeMap<String, String>> {
        conn.prepare(
            "SELECT name,sql FROM sqlite_schema WHERE type='trigger'
                       AND (name GLOB 'read_input_revision_*' OR name GLOB 'ownership_*')",
        )?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect()
    }
    fn schema_version(conn: &Connection) -> rusqlite::Result<i64> {
        conn.query_row("PRAGMA schema_version", [], |row| row.get(0))
    }

    let scratch = ScratchDir::new("boot-trigger-repair");
    let path = scratch.join("store.db");
    let desc = crate::dev_descriptor("boot-trigger-repair", path.to_string_lossy());
    let store = crate::open_migrated_for_tests(&desc).unwrap();
    crate::agent_details_fixtures::seed(&store).unwrap();
    drop(store);
    let conn = Connection::open(path).unwrap();
    let expected = catalog(&conn).unwrap();
    let version = schema_version(&conn).unwrap();
    let reopened = crate::open_migrated_for_tests(&desc).unwrap();
    assert_eq!(catalog(&conn).unwrap(), expected);
    assert_eq!(
        schema_version(&conn).unwrap(),
        version,
        "clean reopen must not run trigger DDL"
    );
    drop(reopened);

    // Measure only the trigger installers, not other writable boot work.
    conn.execute_batch("PRAGMA wal_autocheckpoint=0; PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    revisions::install(&tx).unwrap();
    tx.commit().unwrap();
    install_bindings(&conn).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    revisions::install_late_inputs(&tx).unwrap();
    tx.commit().unwrap();
    let wal_frames: i64 = conn
        .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| row.get(1))
        .unwrap();
    assert_eq!(
        wal_frames, 0,
        "current trigger installs must not generate WAL frames"
    );

    conn.execute_batch(
        "DROP TRIGGER read_input_revision_manager_task_u;
        DROP TRIGGER ownership_scope_UPDATE;
        CREATE TRIGGER ownership_scope_UPDATE AFTER UPDATE ON session_scope BEGIN SELECT 1; END;",
    )
    .unwrap();
    drop(conn);
    let repaired = crate::open_migrated_for_tests(&desc).unwrap();
    repaired.with_conn(|conn| {
        assert_eq!(catalog(conn)?, expected, "missing and stale definitions must both be repaired");
        conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,created_at,updated_at)
                      VALUES('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'broca','agent_aaaaaaaa',100,100)", [])?;
        task(conn, "late-worker", "late-head", None, 101);
        assert_owner(conn, "manager_task", "background_task_id", "late-worker", None);
        conn.execute("UPDATE session_scope SET bound_session='late-head' WHERE agent_id='agent_aaaaaaaa'", [])?;
        assert_owner(conn, "manager_task", "background_task_id", "late-worker", Some("agent_aaaaaaaa"));

        let before = revisions::read(conn)?;
        conn.execute("UPDATE manager_task SET task_state='completed' WHERE background_task_id='late-worker'", [])?;
        assert!(!before.same(&revisions::read(conn)?, &["manager_task"]));
        Ok(())
    }).unwrap();
}

#[test]
fn work_authority_accepts_the_launcher_and_the_campaign_owner() {
    let (_dir, store) = fixture();
    store
        .with_board_write_for_test(|c| {
            consult(c, "ct_owned", "head-b");
            item(c, "wi_slice", "head-b", Some("ct_owned"));
            task(c, "bg_slice", "head-a", None, 101);
            execution(c, "slice-execution", "wi_slice", "bg_slice", 102);
            Ok(())
        })
        .unwrap();
    for target in [
        WorkControlTarget::Task("bg_slice"),
        WorkControlTarget::Item("wi_slice"),
    ] {
        assert!(store.can_control_work("agent_aaaaaaaa", target).unwrap());
        assert!(store.can_control_work("agent_bbbbbbbb", target).unwrap());
        assert!(!store.can_control_work("agent_foreign", target).unwrap());
    }
    assert!(store
        .can_control_work("agent_bbbbbbbb", WorkControlTarget::Campaign("ct_owned"))
        .unwrap());
    assert!(!store
        .can_control_work("agent_aaaaaaaa", WorkControlTarget::Campaign("ct_owned"))
        .unwrap());
}

#[test]
fn an_item_with_workers_of_two_agents_stays_with_its_recorded_owner() {
    let (_dir, store) = fixture();
    store
        .with_board_write_for_test(|c| {
            item(c, "wi_shared", "head-a", None);
            task(c, "bg_first", "head-a", None, 101);
            execution(c, "first-execution", "wi_shared", "bg_first", 102);
            task(c, "bg_second", "head-b", None, 103);
            execution(c, "second-execution", "wi_shared", "bg_second", 104);
            assert_owner(c, "work_items", "id", "wi_shared", Some("agent_aaaaaaaa"));
            Ok(())
        })
        .unwrap();
    let controls = |agent: &str| {
        store
            .can_control_work(agent, WorkControlTarget::Item("wi_shared"))
            .unwrap()
    };
    assert!(controls("agent_aaaaaaaa"));
    assert!(!controls("agent_bbbbbbbb"));
}

#[test]
fn ownership_insert_stamps_nested_tasks_consults_items_and_first_execution() {
    let (_dir, store) = fixture();
    store
        .with_board_write_for_test(|c| {
            let triggers=c.prepare("SELECT sql FROM sqlite_master WHERE type='trigger' AND name GLOB 'ownership_*'")?.query_map([],|r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?;
            for sql in triggers {
                for table in ["manager_task","work_items","consult"] {
                    assert!(!sql.contains(&format!("UPDATE {table} SET")),"{sql}");
                }
            }
            task(c, "nested-1", "head-a", Some("worker-1"), 101);
            task(c, "nested-2", "worker-1", Some("worker-2"), 102);
            task(c, "nested-3", "worker-2", Some("worker-3"), 103);
            for id in ["nested-1", "nested-2", "nested-3"] {
                assert_owner(
                    c,
                    "manager_task",
                    "background_task_id",
                    id,
                    Some("agent_aaaaaaaa"),
                );
            }
            consult(c, "nested-consult", "worker-3");
            item(c, "creator-item", "worker-3", None);
            item(c, "campaign-item", "unknown", Some("nested-consult"));
            item(c, "execution-item", "unknown", None);
            assert_owner(c, "work_items", "id", "execution-item", None);
            execution(c, "first", "execution-item", "nested-3", 104);
            // A later execution must not reassign an already stored owner.
            task(
                c,
                "foreign-later",
                "head-b",
                Some("foreign-later-worker"),
                105,
            );
            execution(c, "later", "execution-item", "foreign-later", 105);
            for id in ["creator-item", "campaign-item", "execution-item"] {
                assert_owner(c, "work_items", "id", id, Some("agent_aaaaaaaa"));
            }
            assert_owner(
                c,
                "consult",
                "consult_id",
                "nested-consult",
                Some("agent_aaaaaaaa"),
            );
            task(c, "historical", "missing-head", Some("missing-worker"), 1);
            consult(c, "historical-consult", "missing-worker");
            item(c, "historical-item", "missing-worker", None);
            assert_owner(c, "manager_task", "background_task_id", "historical", None);
            assert_owner(c, "consult", "consult_id", "historical-consult", None);
            assert_owner(c, "work_items", "id", "historical-item", None);
            c.execute("INSERT OR REPLACE INTO work_items(id,type,title,status,created_by,created_at,updated_at) VALUES('historical-item','task','Historical','open','missing-worker',1,1)",[])?;
            assert_owner(c,"work_items","id","historical-item",None);
            c.execute("INSERT OR REPLACE INTO work_items(id,type,title,status,created_by,created_at,updated_at) VALUES('creator-item','task','Replaced','open','head-b',1,1)",[])?;
            assert_owner(c,"work_items","id","creator-item",Some("agent_aaaaaaaa"));
            c.execute("DELETE FROM work_items WHERE id='creator-item'",[])?;
            let dangling:i64=c.query_row("SELECT count(*) FROM work_owner WHERE kind='item' AND id='creator-item'",[],|r|r.get(0))?;
            assert_eq!(dangling,0);
            Ok(())
        })
        .unwrap();
}

#[test]
fn ownership_late_scope_binding_stamps_descendants_and_dependents() {
    let (_dir, store) = fixture();
    store.with_conn(|c| {
        c.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,created_at,updated_at) VALUES('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'broca','agent_aaaaaaaa',100,100)",[])?;
        task(c,"late-1","late-head",Some("late-worker-1"),101);
        task(c,"late-2","late-worker-1",Some("late-worker-2"),102);
        task(c,"late-3","late-worker-2",None,103);
        consult(c,"late-consult","late-worker-2");
        consult(c,"late-head-consult","late-head");
        item(c,"late-creator","late-worker-2",None);
        item(c,"late-campaign","unknown",Some("late-consult"));
        item(c,"late-execution","unknown",None);
        execution(c,"late-x","late-execution","late-3",104);
        c.execute("UPDATE session_scope SET bound_session='late-head' WHERE agent_id='agent_aaaaaaaa'",[])?;
        for id in ["late-1","late-2","late-3"] {
            assert_owner(c,"manager_task","background_task_id",id,Some("agent_aaaaaaaa"));
        }
        for id in ["late-consult","late-head-consult"] {
            assert_owner(c,"consult","consult_id",id,Some("agent_aaaaaaaa"));
        }
        for id in ["late-creator","late-campaign","late-execution"] {
            assert_owner(c,"work_items","id",id,Some("agent_aaaaaaaa"));
        }
        // A worker's session may arrive after the task's owner was stamped.
        task(c,"after-bind","eventual-session",Some("eventual-child"),105);
        c.execute("UPDATE manager_task SET session_id='eventual-session' WHERE background_task_id='late-3'",[])?;
        assert_owner(c,"manager_task","background_task_id","after-bind",Some("agent_aaaaaaaa"));
        Ok(())
    }).unwrap();
}

#[test]
fn ownership_late_residence_and_lineage_binding_survives_identity_cut() {
    let (_dir, store) = fixture();
    store.with_board_write_for_test(|c| {
        task(c,"residence-late","new-residence",Some("new-worker"),101);
        consult(c,"lineage-consult","old-lineage");
        item(c,"residence-item","new-residence",None);
        c.execute(r#"UPDATE agent SET residence_address_json='{"session":"new-residence","lineage":"old-lineage"}' WHERE agent_id='agent_aaaaaaaa'"#,[])?;
        assert_owner(c,"manager_task","background_task_id","residence-late",Some("agent_aaaaaaaa"));
        assert_owner(c,"consult","consult_id","lineage-consult",Some("agent_aaaaaaaa"));
        assert_owner(c,"work_items","id","residence-item",Some("agent_aaaaaaaa"));
        Ok(())
    }).unwrap();
    store.with_board_write_for_test(|c| {

        task(c,"cut-late","cut-residence",Some("cut-worker"),1001);
        c.execute(r#"UPDATE agent_residence SET residence_address_json='{"session":"cut-residence","lineage":"new-residence"}' WHERE agent_id='agent_aaaaaaaa'"#,[])?;
        assert_owner(c,"manager_task","background_task_id","cut-late",Some("agent_aaaaaaaa"));
        // Moving the residence never erases or changes historical ownership.
        assert_owner(c,"manager_task","background_task_id","residence-late",Some("agent_aaaaaaaa"));
        Ok(())
    }).unwrap();
}

fn rows(c: &Connection, sql: &str, mode: Option<&str>) -> Vec<Vec<Value>> {
    let mut stmt = c.prepare(sql).unwrap();
    let width = stmt.column_count();
    let mut values: Vec<Value> = vec![Value::Text(
        "[\"agent_aaaaaaaa\",\"agent_bbbbbbbb\",\"agent_cccccccc\",\"agent_dddddddd\"]".into(),
    )];
    values.extend([
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
    ]);
    if stmt.parameter_count() == 7 {
        values.push(mode.map_or(Value::Null, |s| Value::Text(s.into())));
    }
    stmt.query_map(rusqlite::params_from_iter(values), |r| {
        (0..width).map(|i| r.get(i)).collect()
    })
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

#[test]
fn ownership_counts_and_paged_history_match_frozen_recursive_sql() {
    let (_dir, store) = fixture();
    crate::agent_details_fixtures::seed_running(&store).unwrap();
    crate::agent_details_fixtures::seed_busy(&store).unwrap();
    store.with_board_write_for_test(|c| {
        // Keep the old reference query unchanged: supply the legacy ledger rows it
        // used, alongside the equivalent rows in today's ledger.
        c.execute_batch("CREATE TEMP TABLE sidekick_detached_request(
            request_id TEXT PRIMARY KEY, state TEXT, finished_at_ms INTEGER);
          INSERT INTO sidekick_detached_request VALUES
            ('sk_d_live','running',NULL),('sk_d_short_00','answered',2000);
          INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms,ended_at_ms)
            VALUES ('prefrontal','sk_d_live','head','scope-d','Review','open','prefrontal',3000,NULL),
                   ('prefrontal','sk_d_short_00','head','scope-d','Review','done','prefrontal',1000,2000);")?;
        task(c,"nested","head-a",Some("nested-worker"),500);
        task(c,"nested-child","nested-worker",Some("nested-child-worker"),501);
        item(c,"nested-item","nested-child-worker",None);
        execution(c,"nested-x","nested-item","nested-child",502);
        consult(c,"nested-consult","nested-child-worker");
        consult(c,"terminal-consult","head-a");
        consult(c,"waiting-consult","head-a");
        c.execute_batch("UPDATE consult SET phase='done' WHERE consult_id='terminal-consult';
          UPDATE consult SET consult_kind='spec',phase='clarify' WHERE consult_id='waiting-consult';
          UPDATE consult SET phase='merge' WHERE consult_id='ct_spec';
          INSERT INTO campaign(campaign_id,phase,round_cursor,holding_reason,created_at,updated_at) VALUES('ct_spec','merge',-1,'escalation_parked',100,100);")?;
        c.execute_batch("UPDATE agent SET residence_address_json=json_set(residence_address_json,'$.lineage','shared-head') WHERE agent_id IN ('agent_aaaaaaaa','agent_bbbbbbbb');")?;
        for (suffix,mode) in [
            (include_str!("agent_details_running_counts.sql"),Some("running")),
            (include_str!("agent_details_active_counts.sql"),Some("active")),
        ] {
            assert_eq!(rows(c,&format!("{LEGACY}{suffix}"),None),rows(c,&format!("{OWNED}{suffix}"),mode));
        }
        Ok(())
    }).unwrap();
    for agent in [
        "agent_aaaaaaaa",
        "agent_bbbbbbbb",
        "agent_cccccccc",
        "agent_dddddddd",
    ] {
        let expected_counts = store
            .with_conn(|c| {
                c.prepare(&format!(
                    "{LEGACY} SELECT kind,count(*) FROM work GROUP BY kind"
                ))?
                .query_map(
                    params![
                        serde_json::to_string(&[agent]).unwrap(),
                        None::<i64>,
                        None::<String>,
                        None::<String>,
                        None::<i64>,
                        None::<String>
                    ],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
                )?
                .collect::<Result<std::collections::BTreeMap<_, _>, _>>()
            })
            .unwrap();
        assert_eq!(
            store.agent_details_work_counts(agent).unwrap(),
            expected_counts
        );
        for kinds in [
            None,
            Some(vec!["sidekick".to_string(), "spec_campaign".to_string()]),
        ] {
            let expected = store.with_conn(|c| {
                let sql=format!("{LEGACY} SELECT kind,id,status,sort_at FROM work ORDER BY sort_at DESC,kind DESC,id DESC");
                let result=c.prepare(&sql)?.query_map(params![serde_json::to_string(&[agent]).unwrap(),None::<i64>,None::<String>,None::<String>,None::<i64>,kinds.as_ref().map(|k|serde_json::to_string(k).unwrap())],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,i64>(3)?)))?.collect::<Result<Vec<_>,_>>()?;
                Ok(result)
            }).unwrap();
            let mut actual = Vec::new();
            let mut cursor: Option<(i64, String, String)> = None;
            loop {
                let page = store
                    .agent_details_work_filtered(
                        agent,
                        kinds.as_deref(),
                        cursor.as_ref().map(|c| (c.0, c.1.as_str(), c.2.as_str())),
                        3,
                    )
                    .unwrap();
                assert!(page.len() <= 3);
                if page.is_empty() {
                    break;
                }
                let last = page.last().unwrap();
                cursor = Some((last.sort_at, last.kind.clone(), last.id.clone()));
                actual.extend(
                    page.into_iter()
                        .map(|r| (r.kind, r.id, r.status, r.sort_at)),
                );
            }
            assert_eq!(actual, expected, "{agent}, kinds={kinds:?}");
        }
    }
}

#[test]
fn ownership_history_and_session_lookup_plans_use_bounded_indexes() {
    let (_dir, store) = fixture();
    store
        .with_conn(|c| {
            let sql = concat!(
                include_str!("agent_details_history_candidates.sql"),
                include_str!("agent_details_owned_work.sql"),
                include_str!("agent_details_work_page.sql")
            );
            assert!(!sql.contains("RECURSIVE"));
            let plan = c
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map(
                    params![
                        "[\"agent_aaaaaaaa\"]",
                        None::<i64>,
                        None::<String>,
                        None::<String>,
                        10,
                        None::<String>
                    ],
                    |r| r.get::<_, String>(3),
                )?
                .collect::<Result<Vec<_>, _>>()?
                .join("\n");
            for index in [
                "work_owner_agent",
                "ownership_item_visibility",
                "ownership_consult_visibility",
                "agent_sidekick_owner_history",
            ] {
                assert!(
                    plan.lines()
                        .any(|l| l.contains("SEARCH ") && l.contains(index)),
                    "{index}:\n{plan}"
                );
            }
            let lookup = c
                .prepare("EXPLAIN QUERY PLAN SELECT agent_id FROM session_owner WHERE session=?1")?
                .query_map(["head-a"], |r| r.get::<_, String>(3))?
                .collect::<Result<Vec<_>, _>>()?
                .join("\n");
            let count_sql = include_str!("agent_details_history_counts.sql");
            assert!(!count_sql.contains("RECURSIVE"));
            let counts_plan = c
                .prepare(&format!("EXPLAIN QUERY PLAN {count_sql}"))?
                .query_map(["[\"agent_aaaaaaaa\"]"], |r| r.get::<_, String>(3))?
                .collect::<Result<Vec<_>, _>>()?
                .join("\n");
            for index in [
                "work_owner_agent",
                "ownership_item_visibility",
                "ownership_consult_visibility",
            ] {
                assert!(
                    counts_plan
                        .lines()
                        .any(|l| l.contains("SEARCH ") && l.contains(index)),
                    "{index}:\n{counts_plan}"
                );
            }
            for index in ["session_scope_bound_owner"] {
                assert!(
                    lookup
                        .lines()
                        .any(|l| l.contains("SEARCH ") && l.contains(index)),
                    "{index}:\n{lookup}"
                );
            }
            assert!(
                lookup
                    .lines()
                    .any(|l| l.starts_with("SEARCH t ") && l.contains("session_id=?")),
                "{lookup}"
            );
            Ok(())
        })
        .unwrap();
}

fn launch_ownership_history(c: &Connection, parent: &str) {
    c.execute(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<5000)
         INSERT INTO manager_task(background_task_id,parent_session_id,session_id,task_state,status_snapshot,time_created,time_updated)
         SELECT 'history-task-'||i,?1,'history-session-'||i,'completed','completed',1,1 FROM n",
        [parent],
    ).unwrap();
    c.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2000)
         INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at)
         SELECT 'history-item-'||i,'task','history','done','unknown',1,1 FROM n;
         WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2000)
         INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
         SELECT 'history-execution-'||i,'history-item-'||i,'history-task-'||i,1 FROM n;",
    )
    .unwrap();
}

#[test]
fn ownership_same_session_residence_update_does_not_revisit_history() {
    let (_dir, store) = fixture();
    store.with_conn(|c| {
        c.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2000)
             INSERT INTO manager_task(background_task_id,parent_session_id,session_id,task_state,status_snapshot,time_created,time_updated)
             SELECT 'owned-task-'||i,'head-a','owned-session-'||i,'completed','completed',1,1 FROM n;"
        )?;
        assert_owner(c, "manager_task", "background_task_id", "owned-task-2000", Some("agent_aaaaaaaa"));
        Ok(())
    }).unwrap();
    store.with_board_write_for_test(|c| {
        let mut update = c.prepare(
            "UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.server','new-server') WHERE agent_id='agent_aaaaaaaa'"
        )?;
        assert_eq!(update.execute([])?, 1);
        let steps = update.get_status(rusqlite::StatementStatus::VmStep);
        let scans = update.get_status(rusqlite::StatementStatus::FullscanStep);
        assert!(steps < 5000 && scans < 100,
            "unchanged session revisited owned history: {steps} VM steps, {scans} fullscan steps");
        assert_owner(c, "manager_task", "background_task_id", "owned-task-2000", Some("agent_aaaaaaaa"));
        Ok(())
    }).unwrap();
}

#[test]
fn launch_ownership_unbound_task_does_not_walk_history() {
    let (_dir, store) = fixture();
    store.with_conn(|c| {
        use rusqlite::StatementStatus::VmStep;
        let measure = |id| -> rusqlite::Result<[i32; 3]> {
            let mut task = c.prepare(
                "INSERT INTO manager_task(background_task_id,parent_session_id,task_state,status_snapshot,time_created,time_updated)
                 VALUES(?1,'head-a','pending','pending',200,200)",
            )?;
            let mut consult = c.prepare(MOVE_FENCE_CONSULT_INSERT)?;
            let mut sidekick = c.prepare(AlfonsoCoreStore::SIDEKICK_MOVE_FENCE_SQL)?;
            assert_eq!(task.execute([id])?, 1);
            assert_eq!(consult.execute([id, "head-a", "fanout"])?, 1);
            assert!(!sidekick.query_row(["head-a"], |r| r.get::<_, bool>(0))?);
            Ok([task.get_status(VmStep), consult.get_status(VmStep), sidekick.get_status(VmStep)])
        };
        let before = measure("launch-before-history")?;
        launch_ownership_history(c, "head-a");
        assert_owner(c, "manager_task", "background_task_id", "history-task-5000", Some("agent_aaaaaaaa"));
        let after = measure("launch-unbound")?;
        for (i, label) in ["task", "consult", "sidekick"].into_iter().enumerate() {
            assert!(after[i] <= before[i] + 100,
                "{label} launch walked owned task history: {} -> {} VM steps", before[i], after[i]);
        }
        assert_owner(c, "manager_task", "background_task_id", "launch-unbound", Some("agent_aaaaaaaa"));
        assert_owner(c, "work_items", "id", "history-item-1", Some("agent_aaaaaaaa"));
        Ok(())
    }).unwrap();
}

const MOVE_FENCE_CONSULT_INSERT: &str = "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
     VALUES(?1,'verdict','primary',?2,'/fixture','{}','{}',?3,0,-1,100,100,'/fixture','project_fixture',0)";

#[test]
fn move_fences_match_the_original_owner_check() {
    let (_dir, store) = fixture();
    store.with_conn(|c| {
        task(c, "move-worker", "head-a", Some("move-worker-session"), 100);
        let mut task = c.prepare("INSERT INTO manager_task(background_task_id,parent_session_id,task_state,status_snapshot,time_created,time_updated) VALUES(?1,?2,?3,?3,1,1)")?;
        let mut consult = c.prepare(MOVE_FENCE_CONSULT_INSERT)?;
        let mut sidekick = c.prepare(AlfonsoCoreStore::SIDEKICK_MOVE_FENCE_SQL)?;
        let mut original = c.prepare("SELECT EXISTS(SELECT 1 FROM session_owner s JOIN agent_move_freeze f USING(agent_id) WHERE s.session=?1)")?;
        for (when, is_frozen) in [("before", false), ("during", true)] {
            if is_frozen {
                c.execute_batch("INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms) VALUES('cut-test','agent_aaaaaaaa','[]','prepared',1);
                                 INSERT INTO agent_move_freeze VALUES('agent_aaaaaaaa','cut-test',0,1);")?;
            }
            for session in ["head-a", "head-b", "move-worker-session", "unknown"] {
                let expected = is_frozen && matches!(session, "head-a" | "move-worker-session");
                assert_eq!(original.query_row([session], |r| r.get::<_, bool>(0))?, expected);
                assert_eq!(sidekick.query_row([session], |r| r.get::<_, bool>(0))?, expected);
                let id = format!("{when}-{session}");
                for result in [task.execute([&id, session, "pending"]), consult.execute([&id, session, "fanout"])] {
                    if expected {
                        assert_eq!(result.unwrap_err().to_string(), "agent_move_frozen");
                    } else {
                        assert_eq!(result?, 1);
                    }
                }
            }
        }
        assert_eq!(task.execute(["terminal-task", "head-a", "completed"])?, 1);
        assert_eq!(consult.execute(["terminal-consult", "head-a", "done"])?, 1);
        Ok(())
    }).unwrap();
}

#[test]
fn launch_ownership_bound_candidates_use_existing_indexes_and_preserve_owners() {
    let (_dir, store) = fixture();
    store.with_board_write_for_test(|c| {
        launch_ownership_history(c, "unknown");
        task(c, "late-root", "unknown", Some("late-worker"), 101);
        task(c, "late-child", "late-worker", Some("late-child-worker"), 102);
        consult(c, "late-consult", "late-child-worker");
        item(c, "late-created", "late-worker", None);
        item(c, "late-campaign", "unknown", Some("late-consult"));
        item(c, "late-direct-execution", "unknown", None);
        item(c, "late-child-execution", "unknown", None);
        item(c, "first-owner-wins", "head-b", Some("late-consult"));
        execution(c, "late-direct", "late-direct-execution", "late-root", 103);
        execution(c, "late-child-x", "late-child-execution", "late-child", 104);
        let mut insert = c.prepare(
            "INSERT INTO work_owner(kind,id,agent_id,created_at) VALUES('task','late-root','agent_aaaaaaaa',101)",
        )?;
        assert_eq!(insert.execute([])?, 1);
        let steps = insert.get_status(rusqlite::StatementStatus::VmStep);
        let scans = insert.get_status(rusqlite::StatementStatus::FullscanStep);
        assert!(steps < 5000 && scans < 100,
            "bound launch walked retained history: {steps} VM steps, {scans} fullscan steps");
        for id in ["late-root", "late-child"] {
            assert_owner(c, "manager_task", "background_task_id", id, Some("agent_aaaaaaaa"));
        }
        assert_owner(c, "consult", "consult_id", "late-consult", Some("agent_aaaaaaaa"));
        for id in ["late-created", "late-campaign", "late-direct-execution", "late-child-execution"] {
            assert_owner(c, "work_items", "id", id, Some("agent_aaaaaaaa"));
        }
        assert_owner(c, "work_items", "id", "first-owner-wins", Some("agent_bbbbbbbb"));
        assert_owner(c, "work_items", "id", "history-item-1", None);
        Ok(())
    }).unwrap();
}
