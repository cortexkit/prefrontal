use super::*;

#[test]
fn consult_evidence_candidates_match_before_and_after_deferred_index() {
    let scratch = crate::ScratchDir::new("consult-proof-index");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "consult-proof-index",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO consult (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
         VALUES ('due','verdict','test','/tmp',replace(hex(zeroblob(32768)),'00','xx'),'{}','done',1,1,'/tmp','fixture-project',0),
                ('live','verdict','test','/tmp','{}','{}','fanout',1,1,'/tmp','fixture-project',0),
                ('recent','verdict','test','/tmp','{}','{}','done',1,8640000000,'/tmp','fixture-project',0);
         INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
         SELECT consult_id,'unit',1,'snippet','{}','producer','fingerprint',1 FROM consult;"
    )).unwrap();
    let candidates = || {
        store
            .with_read(|conn| {
                let indexed = consult_evidence_candidates_sql();
                let sql = crate::startup_indexes::CONSULT_RETENTION_PROOF.sql(conn, &indexed)?;
                conn.prepare(&sql)?
                    .query_map(params![86_400_000_i64 * 86, 128], |row| {
                        row.get::<_, String>(0)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    assert_eq!(candidates(), vec!["due"]);
    assert_eq!(
        store
            .prune_consult_evidence(86_400_000_i64 * 100, 14, 128)
            .unwrap(),
        1
    );
    assert!(candidates().is_empty());
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
         VALUES ('due','unit',1,'snippet','{}','producer','fingerprint',1)"
    )).unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    assert_eq!(candidates(), vec!["due"]);
    assert_eq!(
        store
            .prune_consult_evidence(86_400_000_i64 * 100, 14, 128)
            .unwrap(),
        1
    );
    assert!(candidates().is_empty());
}
