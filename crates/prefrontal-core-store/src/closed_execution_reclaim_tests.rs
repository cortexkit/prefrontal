use super::*;
use rusqlite::StatementStatus;

#[test]
fn closed_older_reclaim_candidates_use_both_eligibility_indexes() {
    let scratch = crate::ScratchDir::new("closed-reclaim-candidates");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "closed-reclaim-candidates",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_conn(|conn| conn.execute_batch(
        "WITH cases(id,state,checkout,reclaimed,finalized) AS (VALUES
           ('live',NULL,NULL,NULL,NULL),
           ('checkout','completed','{}',NULL,NULL),
           ('overlap','running','{}',NULL,NULL),
           ('reclaimed','completed','{}',2,NULL),
           ('finalized','running','{}',NULL,2),
           ('empty-checkout','completed','',NULL,NULL),
           ('accepted','running',NULL,NULL,NULL),
           ('adopted-older','running',NULL,NULL,NULL),
           ('adopted-newer','running',NULL,NULL,NULL),
           ('open-item','running',NULL,NULL,NULL),
           ('latest-tie','running',NULL,NULL,NULL)
         )
         INSERT INTO manager_task(background_task_id,description,substrate,task_state,status_snapshot,
           time_created,time_updated,worktree_json,worktree_reclaimed_at,finalized_at)
         SELECT id,id,'opencode',state,coalesce(state,'running'),1,2,checkout,reclaimed,finalized FROM cases;

         INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at,delivery_execution_id)
         SELECT background_task_id,'task',description,description,
           CASE background_task_id WHEN 'open-item' THEN 'open' WHEN 'checkout' THEN 'cancelled' ELSE 'done' END,
           'head',1,2, CASE WHEN background_task_id='accepted' THEN 'accepted' END
         FROM manager_task WHERE background_task_id!='latest-tie';

         INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory,adoption_state)
         SELECT 'a-'||id,id,id,1,'/fixture', CASE WHEN id='adopted-older' THEN 'superseded_by_adoption' END FROM work_items;
         INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory,adoption_state)
         SELECT 'z-'||id,id,CASE WHEN id='live' THEN 'latest-tie' ELSE 'later-'||id END,
           CASE WHEN id='live' THEN 1 ELSE 2 END,'/fixture',
           CASE WHEN id='adopted-newer' THEN 'superseded_by_adoption' END FROM work_items;"
    )).unwrap();

    let candidates = || {
        let mut candidates = store.closed_older_reclaim_candidates().unwrap();
        candidates.sort_unstable();
        candidates
    };
    assert_eq!(candidates(), ["checkout", "live", "overlap"]);

    let sql = closed_older_reclaim_sql();
    let vm_steps = || {
        store
            .with_read(|conn| {
                let mut statement = conn.prepare(&sql)?;
                let mut rows = statement.query([])?;
                while rows.next()?.is_some() {}
                drop(rows);
                Ok(statement.get_status(StatementStatus::VmStep))
            })
            .unwrap()
    };
    let baseline_steps = vm_steps();
    store.with_conn(|conn| conn.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<5000)
         INSERT INTO manager_task(background_task_id,description,substrate,task_state,status_snapshot,time_created,time_updated)
         SELECT 'history-'||i,'History','opencode','completed','completed',1,1 FROM n;"
    )).unwrap();

    let plan = store
        .with_read(|conn| {
            conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map([], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    for index in [
        "ownership_live_tasks",
        "manager_task_unfinalized_worktree_idx",
    ] {
        assert!(
            plan.iter().any(|line| line.contains(index)),
            "missing {index}: {plan:#?}"
        );
    }
    assert_eq!(candidates(), ["checkout", "live", "overlap"]);
    let steps = vm_steps();
    assert!(
        steps <= baseline_steps + 100,
        "ineligible history increased VM steps from {baseline_steps} to {steps}"
    );
}
