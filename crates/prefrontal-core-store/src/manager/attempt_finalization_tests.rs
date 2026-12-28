use super::*;

fn store() -> AlfonsoCoreStore {
    let scratch = crate::ScratchDir::new("attempt-finalization");
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "attempt-finalization",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch)
}

#[test]
fn attempt_queries_use_indexes_without_analyze() {
    let store = store();
    let explain = |sql: &str, values: &[&dyn rusqlite::ToSql]| {
        store
            .with_read(|conn| {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(values, |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
            .join("\n")
    };
    let attempts = explain(ITEM_ATTEMPTS, &[&"item"]);
    assert!(
        attempts.contains("(work_item_id=?)") && attempts.contains("(item_id=?)"),
        "{attempts}"
    );
    let limit = PAGE_KEYS as i64;
    for sql in [
        CLOSED_ATTEMPT.as_str(),
        OLD_END_TIME.as_str(),
        OLD_PAGE.as_str(),
    ] {
        let bindings: Vec<&dyn rusqlite::ToSql> = if sql == OLD_PAGE.as_str() {
            vec![&"task", &1, &1, &limit]
        } else if sql == OLD_END_TIME.as_str() {
            vec![&"task", &1, &1]
        } else {
            vec![&"task"]
        };
        let plan = explain(sql, &bindings);
        assert!(
            plan.contains(
                "SEARCH t USING INDEX sqlite_autoindex_manager_task_1 (background_task_id=?)"
            ),
            "{plan}"
        );
        assert!(plan.contains("SEARCH x USING INDEX work_item_executions_background_task_id_idx (background_task_id=?)"), "{plan}");
        assert!(
            plan.contains(
                "SEARCH d USING INDEX sqlite_autoindex_work_dispatch_intent_2 (bg_task_id=?)"
            ),
            "{plan}"
        );
        assert!(
            plan.contains("SEARCH w USING INDEX sqlite_autoindex_work_items_1 (id=?)"),
            "{plan}"
        );
        assert!(plan.contains("work_settlement_saga_settling_idx"), "{plan}");
        assert!(
            !plan.contains("SCAN t")
                && !plan.contains("SCAN x")
                && !plan.contains("SCAN d")
                && !plan.contains("SCAN w"),
            "{plan}"
        );
        if sql == OLD_PAGE.as_str() {
            assert!(plan.contains("SEARCH manager_task USING COVERING INDEX manager_task_owned_stall_source_idx (background_task_id>?)"), "{plan}");
        }
    }
}

#[test]
fn an_old_worker_without_a_recorded_substrate_finishes_after_its_checkout_went() {
    let store = store();
    store
        .with_conn(|c| {
            c.execute_batch(
                "INSERT INTO manager_task(background_task_id,task_state,status_snapshot,
                   worktree_reclaimed_at,time_created,time_updated)
                 VALUES('bg_old','completed','completed',1,1,1)",
            )
        })
        .unwrap();
    assert_eq!(
        store.finish_old_attempts_page("", 40 * DAY_MS).unwrap(),
        (1, None)
    );
}

#[test]
fn backfill_resumes_after_bounded_writes() {
    let store = store();
    let total = PAGE_KEYS + PAGE_WRITES;
    store.with_conn(|c| {
        c.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
             INSERT INTO manager_task(background_task_id,task_state,status_snapshot,time_created,time_updated)
             SELECT printf('bg_%03d',i),'error','error',1,1 FROM n",
            [total as i64],
        )
    }).unwrap();
    let now = 40 * DAY_MS;
    let mut after = String::new();
    let mut finished = 0;
    loop {
        let (changed, next) = store.finish_old_attempts_page(&after, now).unwrap();
        assert!((1..=PAGE_WRITES).contains(&changed));
        finished += changed;
        let Some(next) = next else { break };
        assert!(next > after);
        after = next;
    }
    assert_eq!(finished, total);
    // Finished tasks aren't visited again, however many there are.
    assert_eq!(store.finish_old_attempts_page("", now).unwrap(), (0, None));
}

#[test]
fn a_page_of_tasks_still_needed_is_bounded() {
    let store = store();
    store.with_conn(|c| {
        c.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
             INSERT INTO manager_task(background_task_id,task_state,status_snapshot,time_created,time_updated)
             SELECT printf('bg_%03d',i),'running','running',1,1 FROM n",
            [PAGE_KEYS as i64 + 1],
        )
    }).unwrap();
    assert_eq!(
        store.finish_old_attempts_page("", 40 * DAY_MS).unwrap(),
        (0, Some("bg_128".into()))
    );
}
