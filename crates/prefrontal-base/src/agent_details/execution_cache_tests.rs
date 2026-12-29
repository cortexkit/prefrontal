use super::*;
use prefrontal_core_store::{agent_details_fixtures, measure_pooled_reads_for_test};
use rusqlite::params;

#[test]
fn retained_details_match_a_fresh_reply_after_random_commits() {
    let dir = prefrontal_test_support::ScratchDir::new("details-retained-random");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "details-retained-random",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
    agent_details_fixtures::seed(&store).unwrap();
    agent_details_fixtures::seed_executions(&store).unwrap();
    agent_details_fixtures::seed_tree(&store).unwrap();
    store.with_board_write_for_test(|c| c.execute_batch(
        "UPDATE work_items SET status='done',completed_at=500 WHERE id='wi_bg_broca';
         UPDATE manager_task SET task_state='completed',status_snapshot='completed',completed_at=500,finalized_at=500
            WHERE background_task_id='bg_broca';"
    )).unwrap();
    store
        .record_runner_session_release("/fixture", "session-bg_broca", "test", 500)
        .unwrap();

    let cache = ExecutionCache::default();
    let rows = store
        .agent_details_work("agent_aaaaaaaa", None, 50)
        .unwrap()
        .into_iter()
        .filter(|row| row.id == "wi_bg_broca")
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].ended_at_ms.is_some());
    cache.read(&store, "agent_aaaaaaaa", &rows).unwrap();
    store.with_board_write_for_test(|c| c.execute(
        "UPDATE manager_task SET substrate_run_json='{\"run_id\":\"unrelated-live\"}' WHERE background_task_id='bg_native'",
        [],
    )).unwrap();
    let (_, retained) =
        measure_pooled_reads_for_test(|| cache.read(&store, "agent_aaaaaaaa", &rows).unwrap());
    assert_eq!(
        retained.statements, 0,
        "an unrelated live task must not reread ended runs"
    );

    let mut random = 0x5586_e4a7_u32;
    for step in 1..=300 {
        random = random.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let change = (random >> 16) % 8;
        store.with_board_write_for_test(|c| {
            let statement = match change {
                0 => "UPDATE manager_task SET substrate_run_json=json_object('run_id','live-'||?1) WHERE background_task_id='bg_native'",
                1 => "UPDATE manager_task SET substrate_run_json=json_object('run_id','old-'||?1) WHERE background_task_id='bg_broca_first'",
                2 => "INSERT INTO manager_task_run_heartbeat(background_task_id,time_updated,run_observation_json)
                      VALUES('bg_broca',?1,json_object('active_run_id','late-'||?1))
                      ON CONFLICT(background_task_id) DO UPDATE SET run_observation_json=excluded.run_observation_json",
                3 => "UPDATE work_item_executions SET created_at=100 + ?1 % 500 WHERE id='x_bg_broca_first'",
                4 => "UPDATE runner_session_release SET finished_at_ms=?1,outcome=CASE WHEN ?1 % 2=0 THEN 'pending' ELSE 'cancelled' END WHERE session_id='session-bg_broca'",
                5 => "UPDATE agent_sidekick_work SET session_id='sidekick-'||?1 WHERE request_id='sk_research'",
                6 => "UPDATE consult SET phase='done',updated_at=?1 WHERE consult_id='ct_athena'",
                _ => "UPDATE llm_attempt SET registry_context_json=json_object('brocaSend',json_object('receipt',json_object('run_id','consult-'||?1))) WHERE attempt_id='athena-seat-2'",
            };
            c.execute(statement, params![500 + step])?;
            Ok(())
        }).unwrap();
        // The narrow request changes which ended rows and off-page parents are selected.
        let request = if step % 5 == 0 {
            json!({"agentId":"agent_tree","limit":1,"kinds":["mason"]})
        } else {
            json!({"agentId":"agent_aaaaaaaa","limit":50})
        };
        let harnesses = RunnerHarnesses::new();
        let packages = InstalledPackages::default();
        let now = 1_000 + i64::from(step);
        let fresh = build(&store, request.clone(), now, &harnesses, &packages).unwrap();
        let held = build_retained(&store, request, now, &harnesses, &packages, &cache).unwrap();
        assert_eq!(
            serde_json::to_vec(&held).unwrap(),
            serde_json::to_vec(&fresh).unwrap(),
            "commit {step}, action {change}"
        );
    }
}
