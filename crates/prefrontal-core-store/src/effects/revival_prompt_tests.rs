use super::*;

#[test]
fn revival_prompt_reads_one_task_run_in_effect_id_order_without_a_writer() {
    let dir = crate::ScratchDir::new("revival-prompt-lookup");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "revival-prompt-lookup",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let seed = "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2500)
         INSERT INTO effect_intent(effect_id,task_id,effect_type,owner_provider,intent_epoch,payload_json,status,created_at)
         SELECT 'unrelated-'||i,'task-'||i,'prompt_session','provider',1,'{}','completed',100 FROM n;
         INSERT INTO effect_intent(effect_id,task_id,effect_type,owner_provider,intent_epoch,payload_json,status,created_at,error_code)
         VALUES
           ('initial-prompt-bg_target','bg_target','prompt_session','provider',1,'{}','completed',100,NULL),
           ('account-reprobe-bg_target-1','bg_target','prompt_session','provider',1,'{}','completed',100,NULL),
           ('before-revival-non-prompt','bg_target','discover_orphan','provider',1,'{}','completed',100,NULL),
           ('revival-z','bg_target','prompt_session','provider',1,'{}','sent_pending',100,NULL),
           ('revival-a','bg_target','prompt_session','provider',1,'{}','terminal',100,'account_selection_refused'),
           ('revival-in-flight','bg_target','prompt_session','provider',1,'{}','sent_pending',200,NULL);";
    store.with_conn(|conn| conn.execute_batch(seed)).unwrap();

    let assert_lookup = || {
        let before = store.writer_access_call_count();
        let refusal = store
            .revival_prompt_intent("bg_target", 100)
            .unwrap()
            .unwrap();
        assert_eq!(refusal.effect_id, "revival-a");
        assert_eq!(refusal.status, EffectStatus::Terminal);
        assert_eq!(
            refusal.error_code.as_deref(),
            Some("account_selection_refused")
        );
        let pending = store
            .revival_prompt_intent("bg_target", 200)
            .unwrap()
            .unwrap();
        assert_eq!(pending.effect_id, "revival-in-flight");
        assert_eq!(pending.status, EffectStatus::SentPending);
        assert!(store
            .revival_prompt_intent("bg_target", 101)
            .unwrap()
            .is_none());
        assert_eq!(store.writer_access_call_count(), before);
    };
    assert_lookup();
    store.prepare_deferred_migration_indexes().unwrap();
    assert_lookup();

    store
        .with_read(|conn| {
            let sql = format!("EXPLAIN QUERY PLAN {}", revival_prompt_intent_sql());
            let mut explain = conn.prepare(&sql)?;
            for timestamp in [100, 101] {
                let plan = explain
                    .query_map(params!["bg_target", timestamp], |row| {
                        row.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?
                    .join("\n");
                assert!(
                    plan.contains(concat!(
                        "SEARCH effect_intent USING INDEX effect_intent_revival_prompt_idx ",
                        "(task_id=? AND created_at=?)"
                    )),
                    "{plan}"
                );
                assert!(!plan.contains("TEMP B-TREE"), "{plan}");
            }
            Ok(())
        })
        .unwrap();
}
