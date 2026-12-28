#[test]
fn spec_refire_history_reads_once_for_a_lineage_without_entering_writer() {
    let db = TestDb::new("spec-refire-history");
    let store = db.open();
    for (id, created) in [
        ("ct_both", 21),
        ("ct_current", 20),
        ("ct_legacy", 20),
        ("ct_other", 20),
        ("source_0", 20),
    ] {
        store.seed_spec_campaign(&input(id), created).unwrap();
    }
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "UPDATE consult SET phase='done';
                 UPDATE campaign SET refired_from='source_0' WHERE campaign_id IN ('ct_current','ct_both','source_0');
                 UPDATE campaign SET refired_from='source_1' WHERE campaign_id='ct_other';
                 UPDATE consult SET prompt_json='not JSON' WHERE consult_id='ct_current';
                 UPDATE consult SET prompt_json='{\"refiredFrom\":\"source_0\"}' WHERE consult_id='ct_both';
                 UPDATE consult SET prompt_json='{\"refiredFrom\":\"source_1\"}' WHERE consult_id='ct_legacy';
                 UPDATE consult SET prompt_json='{\"refiredFrom\":\"source_0\"}' WHERE consult_id='ct_other';
                 DELETE FROM campaign WHERE campaign_id='ct_legacy';
                 UPDATE consult SET phase='failed' WHERE consult_id='ct_legacy';
                 INSERT INTO spec_ruling_application(campaign_id,outcome,applied_sections_json,reason,created_at_ms)
                 VALUES('ct_both','fallback','[]','refused',22);",
            )
        })
        .unwrap();

    let sources = ["source_0", "source_1", "source_2", "source_0"];
    let connections = store.connection_access_call_count();
    let writers = store.writer_access_call_count();
    let rows = store.list_spec_refire_successors_for_sources(&sources).unwrap();
    assert_eq!(store.writer_access_call_count() - writers, 0);
    assert_eq!(store.connection_access_call_count() - connections, 1);
    assert_eq!(
        rows["source_0"]
            .iter()
            .map(|s| (s.campaign_id.as_str(), s.created_at_ms, s.ruling_application_failed))
            .collect::<Vec<_>>(),
        [("ct_current", 20, false), ("ct_both", 21, true)],
    );
    assert_eq!(
        rows["source_1"].iter().map(|s| s.campaign_id.as_str()).collect::<Vec<_>>(),
        ["ct_legacy", "ct_other"],
    );
    assert!(!rows.contains_key("source_2"));

    assert_eq!(store.list_spec_refire_successors("source_0").unwrap(), rows["source_0"]);
    store.list_spec_decisions("source_0").unwrap();
    assert_eq!(store.writer_access_call_count() - writers, 0);

    // The prompts are the bulk of the consult table, so no plan may walk it whole.
    store
        .with_read(|conn| {
            let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {SPEC_REFIRE_SUCCESSORS_SQL}"))?;
            let plan = statement
                .query_map([json!(sources).to_string()], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(!plan.iter().any(|detail| detail == "SCAN consult"), "{plan:?}");
            let covering = "SCAN consult USING COVERING INDEX board_version_consult_owner_idx";
            assert_eq!(plan.iter().filter(|detail| *detail == covering).count(), 1, "{plan:?}");
            Ok(())
        })
        .unwrap();
}

/// A fire that was refused after it was stored never ran, so none of the rulings it
/// brought may bind the next refire.
#[test]
fn a_refused_fire_is_a_successor_whose_rulings_never_applied() {
    let db = TestDb::new("spec-refire-refused-fire");
    let store = db.open();
    for id in ["source", "ct_ran", "ct_refused"] {
        store.seed_spec_campaign(&input(id), 20).unwrap();
    }
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "UPDATE campaign SET refired_from='source' WHERE campaign_id!='source';
                 UPDATE consult SET phase='failed',prompt_json='{\"refiredFrom\":\"source\"}'
                 WHERE consult_id!='source';
                 UPDATE consult SET fire_state='committed',fire_completion_json='{}'
                 WHERE consult_id='ct_refused';",
            )
        })
        .unwrap();
    assert_eq!(
        store
            .list_spec_refire_successors("source")
            .unwrap()
            .iter()
            .map(|s| (s.campaign_id.as_str(), s.ruling_application_failed))
            .collect::<Vec<_>>(),
        [("ct_ran", false), ("ct_refused", true)],
    );
}
