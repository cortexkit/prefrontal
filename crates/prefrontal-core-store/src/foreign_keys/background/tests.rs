use super::*;

const GLOBAL: &str = "SELECT \"table\", rowid, parent, fkid FROM pragma_foreign_key_check";

fn assert_parity(conn: &Connection) -> Vec<Finding> {
    let mut sqlite = Vec::new();
    collect(conn, GLOBAL, [], &mut sqlite).unwrap();
    let mut actual = scan(conn).unwrap();
    sqlite.sort_unstable();
    actual.sort_unstable();
    assert_eq!(actual, sqlite);
    actual
}

fn plan(conn: &Connection, sql: &str) -> Vec<String> {
    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap()
        .query_map([], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

#[test]
fn covered_probes_match_sqlite_for_clean_keys_nulls_and_orphans() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "PRAGMA foreign_keys=OFF;
         CREATE TABLE inbox_attempt(attempt_id TEXT PRIMARY KEY);
         CREATE TABLE inbox_item(insert_seq INTEGER PRIMARY KEY, item_id TEXT UNIQUE,
             attempt_id TEXT REFERENCES inbox_attempt(attempt_id),
             notice_attempt_id TEXT REFERENCES inbox_attempt(attempt_id), state TEXT);
         CREATE INDEX inbox_item_attempt ON inbox_item(attempt_id, state);
         CREATE INDEX inbox_item_by_notice_attempt ON inbox_item(notice_attempt_id)
             WHERE notice_attempt_id IS NOT NULL;
         CREATE TABLE inbox_receipt(item_id TEXT NOT NULL REFERENCES inbox_item(item_id), delegated_source TEXT);
         CREATE INDEX inbox_receipt_item ON inbox_receipt(item_id, delegated_source);
         CREATE TABLE llm_attempt(attempt_id TEXT PRIMARY KEY);
         CREATE TABLE llm_attempt_body(attempt_id TEXT PRIMARY KEY NOT NULL
             REFERENCES llm_attempt(attempt_id), send_payload_json TEXT);
         CREATE TABLE agent_sidekick_work(request_id TEXT PRIMARY KEY);
         CREATE TABLE agent_sidekick_task_session(request_id TEXT NOT NULL
               REFERENCES agent_sidekick_work(request_id), session_id TEXT NOT NULL,
             model_json TEXT, PRIMARY KEY(request_id, session_id)) WITHOUT ROWID;
         CREATE INDEX agent_sidekick_task_session_by_session ON agent_sidekick_task_session(session_id);
         INSERT INTO inbox_attempt VALUES('ok');
         INSERT INTO inbox_item VALUES(1,'item-1',NULL,NULL,'landed'), (2,'item-2','ok','ok','landed');
         INSERT INTO inbox_receipt VALUES('item-2','room_post');
         INSERT INTO llm_attempt VALUES('ok');
         INSERT INTO llm_attempt_body VALUES('ok','{}');
         INSERT INTO agent_sidekick_work VALUES('ok');
         INSERT INTO agent_sidekick_task_session VALUES('ok','session-1','{}');",
    ).unwrap();

    for (table, indexes) in [
        (
            "inbox_item",
            &["inbox_item_by_notice_attempt", "inbox_item_attempt"][..],
        ),
        ("inbox_receipt", &["inbox_receipt_item"][..]),
        (
            "llm_attempt_body",
            &["sqlite_autoindex_llm_attempt_body_1"][..],
        ),
        (
            "agent_sidekick_task_session",
            &["agent_sidekick_task_session_by_session"][..],
        ),
    ] {
        let queries = covered_queries(&conn, table).unwrap().expect(table);
        assert_eq!(queries.len(), indexes.len());
        for (sql, index) in queries.into_iter().zip(indexes) {
            let plan = plan(&conn, &sql);
            assert!(
                plan.iter()
                    .any(|line| line.contains(&format!("USING COVERING INDEX {index}"))),
                "{table}: {plan:?}"
            );
        }
    }
    assert!(assert_parity(&conn).is_empty());

    conn.execute_batch(
        "INSERT INTO inbox_item VALUES(3,'item-3','orphan','also-orphan','landed'),
                                       (4,'item-4',NULL,'orphan','landed');
         INSERT INTO inbox_receipt VALUES('missing-item','worker_notice');
         INSERT INTO llm_attempt_body VALUES('missing-attempt','{}');
         INSERT INTO agent_sidekick_task_session VALUES('missing-work','session-2','{}');",
    )
    .unwrap();
    let finding =
        |table: &str, rowid, parent: &str, id| (table.to_owned(), rowid, parent.to_owned(), id);
    assert_eq!(
        assert_parity(&conn),
        [
            finding(
                "agent_sidekick_task_session",
                None,
                "agent_sidekick_work",
                0
            ),
            finding("inbox_item", Some(3), "inbox_attempt", 0),
            finding("inbox_item", Some(3), "inbox_attempt", 1),
            finding("inbox_item", Some(4), "inbox_attempt", 0),
            finding("inbox_receipt", Some(2), "inbox_item", 0),
            finding("llm_attempt_body", Some(2), "llm_attempt", 0),
        ]
    );

    // A changed partial predicate can omit a non-NULL FK. The same index name
    // and columns are not enough to prove coverage.
    conn.execute_batch(
        "DROP INDEX inbox_item_by_notice_attempt;
         CREATE INDEX inbox_item_by_notice_attempt ON inbox_item(notice_attempt_id) WHERE notice_attempt_id='ok';",
    ).unwrap();
    assert!(covered_queries(&conn, "inbox_item").unwrap().is_none());
    assert_eq!(assert_parity(&conn).len(), 6);
}

#[test]
fn member_and_attribution_probes_cover_children_and_seek_parents() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "PRAGMA foreign_keys=OFF;
         CREATE TABLE inbox_attempt(attempt_id TEXT PRIMARY KEY);
         CREATE TABLE inbox_item(item_id TEXT UNIQUE);
         CREATE TABLE inbox_attempt_member(
             attempt_id TEXT NOT NULL REFERENCES inbox_attempt(attempt_id),
             item_id TEXT NOT NULL REFERENCES inbox_item(item_id), ordinal INTEGER NOT NULL,
             PRIMARY KEY (attempt_id, item_id), UNIQUE (attempt_id, ordinal));
         CREATE TABLE attribution_fact(seq INTEGER PRIMARY KEY, fact_id TEXT NOT NULL UNIQUE,
             supersedes TEXT REFERENCES attribution_fact(fact_id), body_json TEXT NOT NULL);
         CREATE UNIQUE INDEX attribution_fact_supersedes ON attribution_fact(supersedes)
             WHERE supersedes IS NOT NULL;
         INSERT INTO inbox_attempt VALUES('attempt');
         INSERT INTO inbox_item VALUES('item');
         INSERT INTO inbox_attempt_member VALUES
             ('attempt','item',1), ('attempt','missing-item',2), ('missing-attempt','item',1);
         INSERT INTO attribution_fact VALUES
             (1,'attr:1',NULL,'{}'), (2,'attr:2','attr:1','{}'), (3,'attr:3','missing-fact','{}');",
    )
    .unwrap();

    let finding = |table: &str, rowid, parent: &str, id| {
        (table.to_owned(), Some(rowid), parent.to_owned(), id)
    };
    let violations = [
        finding("attribution_fact", 3, "attribution_fact", 0),
        finding("inbox_attempt_member", 2, "inbox_item", 0),
        finding("inbox_attempt_member", 3, "inbox_attempt", 1),
    ];
    assert!(covered_queries(&conn, "inbox_attempt_member")
        .unwrap()
        .is_none());
    assert_eq!(assert_parity(&conn), violations);

    conn.execute_batch(
        "CREATE INDEX inbox_attempt_member_by_item ON inbox_attempt_member(item_id, attempt_id);",
    )
    .unwrap();
    for (table, edges) in [
        (
            "inbox_attempt_member",
            &[
                (
                    "inbox_attempt_member_by_item",
                    "sqlite_autoindex_inbox_item_1",
                    "item_id",
                ),
                (
                    "sqlite_autoindex_inbox_attempt_member_1",
                    "sqlite_autoindex_inbox_attempt_1",
                    "attempt_id",
                ),
            ][..],
        ),
        (
            "attribution_fact",
            &[(
                "attribution_fact_supersedes",
                "sqlite_autoindex_attribution_fact_1",
                "fact_id",
            )][..],
        ),
    ] {
        let queries = covered_queries(&conn, table).unwrap().expect(table);
        assert_eq!(queries.len(), edges.len());
        for (sql, (child, parent, key)) in queries.into_iter().zip(edges) {
            let plan = plan(&conn, &sql);
            for step in [
                format!("c USING COVERING INDEX {child}"),
                format!("SEARCH p USING COVERING INDEX {parent} ({key}=?)"),
            ] {
                assert!(
                    plan.iter().any(|line| line.contains(&step)),
                    "{table}: expected {step} in {plan:?}"
                );
            }
        }
    }
    assert_eq!(assert_parity(&conn), violations);
}

#[test]
fn inbox_attempt_probe_preserves_findings_and_skips_wide_history() {
    let dir = crate::ScratchDir::new("inbox-attempt-fk-pages");
    let path = dir.join("store.db");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "inbox-attempt-fk-pages",
        path.to_string_lossy(),
    ))
    .unwrap();
    let writer = Connection::open(&path).unwrap();
    writer.execute_batch(
        "PRAGMA foreign_keys=OFF;
         INSERT INTO inbox_dnd_interval(episode_id,agent_id,started_at_ms,ended_at_ms)
         VALUES(1,'head',0,1);
         INSERT INTO inbox_release(release_id,agent_id,episode_id,episode_end_ms,state,created_at_ms)
         VALUES('release','head',1,1,'closed',1);
         WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4096)
         INSERT INTO inbox_attempt(rowid,attempt_id,send_id,target_kind,target_id,trigger,
             adapter,address_json,residence_epoch,delivery_mode,phase,fold_snapshot_json,
             release_id,created_at_ms)
         SELECT i,'inbox-'||i,'send-'||i,'head','head','wake','pi','{}',1,'idle','settled',
             json_object('body',printf('%03550d',0)),
             CASE WHEN i=2 THEN 'missing-release' WHEN i%64=1 THEN 'release' END,1 FROM n;",
    ).unwrap();
    drop(writer);

    let reader = || {
        let conn =
            Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        conn.execute_batch(
            "PRAGMA mmap_size=0; PRAGMA cache_size=512; SELECT count(*) FROM sqlite_schema;",
        )
        .unwrap();
        conn
    };
    let mut expected = Vec::new();
    collect(
        &reader(),
        "SELECT \"table\", rowid, parent, fkid FROM pragma_foreign_key_check(?1,'main')",
        ["inbox_attempt"],
        &mut expected,
    )
    .unwrap();
    assert_eq!(
        expected,
        [("inbox_attempt".into(), Some(2), "inbox_release".into(), 0)]
    );
    let check = |conn: &Connection| {
        let mut findings = Vec::new();
        scan_table(conn, "inbox_attempt", &mut findings).unwrap();
        assert_eq!(findings, expected);
    };

    let fallback_pages = crate::store_snapshot_tests::cold_pages(&reader(), check);
    assert!(
        fallback_pages > 2_000,
        "fallback read {fallback_pages} pages"
    );
    let before = reader();
    before.execute_batch("BEGIN").unwrap();
    assert!(covered_queries(&before, "inbox_attempt").unwrap().is_none());
    store.prepare_inbox_delivery_retention_indexes().unwrap();
    assert!(covered_queries(&before, "inbox_attempt").unwrap().is_none());
    check(&before);
    before.execute_batch("COMMIT").unwrap();

    let after = reader();
    assert!(covered_queries(&after, "inbox_attempt").unwrap().is_some());
    let indexed_pages = crate::store_snapshot_tests::cold_pages(&after, check);
    assert!(
        indexed_pages < fallback_pages / 16,
        "indexed check read {indexed_pages} pages vs {fallback_pages} for fallback"
    );
}

#[test]
fn changed_fk_definitions_use_sqlites_pragma() {
    for ddl in [
        "CREATE TABLE llm_attempt(attempt_id TEXT, part TEXT, PRIMARY KEY(attempt_id,part));
         CREATE TABLE llm_attempt_body(attempt_id TEXT PRIMARY KEY, part TEXT,
             FOREIGN KEY(attempt_id,part) REFERENCES llm_attempt(attempt_id,part));
         INSERT INTO llm_attempt VALUES('ok','one');
         INSERT INTO llm_attempt_body VALUES('ok','two'),('ignored',NULL);",
        "CREATE TABLE llm_attempt(attempt_id TEXT COLLATE NOCASE PRIMARY KEY);
         CREATE TABLE llm_attempt_body(attempt_id TEXT PRIMARY KEY REFERENCES llm_attempt(attempt_id));
         INSERT INTO llm_attempt VALUES('ok');
         INSERT INTO llm_attempt_body VALUES('OK'),('orphan');",
        "CREATE TABLE llm_attempt(attempt_id TEXT PRIMARY KEY);
         CREATE TABLE llm_attempt_body(attempt_id TEXT PRIMARY KEY REFERENCES llm_attempt(attempt_id), _rowid_ TEXT);
         INSERT INTO llm_attempt VALUES('ok');
         INSERT INTO llm_attempt_body VALUES('ok','shadow'),('orphan','also-shadow');",
    ] {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
        conn.execute_batch(ddl).unwrap();
        assert!(covered_queries(&conn, "llm_attempt_body").unwrap().is_none(), "{ddl}");
        assert_eq!(assert_parity(&conn).len(), 1, "{ddl}");
    }
}

#[test]
fn evidence_and_render_probes_cover_migrated_keys_and_preserve_violations() {
    let dir = crate::ScratchDir::new("wide-fk-probes");
    let path = dir.path().join("store.sqlite");
    let _store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "wide-fk-probes",
        path.to_string_lossy(),
    ))
    .unwrap();
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(
        "PRAGMA foreign_keys=ON;
         INSERT INTO consult(consult_id,caller_kind,caller_directory,caller_origin_dir,caller_project_id,
           caller_project_id_provisional,prompt_json,resolved_scope_json,phase,created_at,updated_at)
           VALUES ('consult','agent','/scratch/project','/scratch/project','project',0,'{}','{}','done',0,0);
         INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,replacement_n,
           phase_epoch,input_evidence_watermark,payload_digest,session_id,send_id,state,next_action_at,created_at)
           SELECT 'attempt',consult_id,consult_kind,'gather',0,'-',1,0,0,0,'digest','session','send','replied',0,0
           FROM consult;
         INSERT INTO evidence_staging(attempt_id,staging_seq,consult_id,unit_json,tool_call_key,created_at)
           VALUES ('attempt',1,'consult',json_object('body',printf('%03600d',0)),'call',0);
         INSERT INTO persona_source_content(digest,source_utf8) VALUES ('source','test source');
         INSERT INTO persona_source_revision(source_revision_hash,role,payload_json,template_bundle_digest,created_at)
           VALUES ('rev','mason','{}','source',0);
         INSERT INTO persona_render_cache(source_revision_hash,context_hash,material_hash,bytes_utf8,created_at)
           VALUES ('rev','context','material',printf('%03600d',0),0);",
    ).unwrap();
    let tables = [
        (
            "evidence_staging",
            &[
                (
                    "idx_evidence_staging_consult_cascade",
                    "sqlite_autoindex_consult_1",
                    "consult_id",
                ),
                (
                    "sqlite_autoindex_evidence_staging_1",
                    "sqlite_autoindex_llm_attempt_1",
                    "attempt_id",
                ),
            ][..],
        ),
        (
            "persona_render_cache",
            &[(
                "sqlite_autoindex_persona_render_cache_1",
                "sqlite_autoindex_persona_source_revision_1",
                "source_revision_hash",
            )][..],
        ),
    ];
    for (table, edges) in tables {
        let queries = covered_queries(&conn, table).unwrap().expect(table);
        assert_eq!(queries.len(), edges.len());
        for (sql, (child, parent, key)) in queries.into_iter().zip(edges) {
            let plan = plan(&conn, &sql);
            for step in [
                format!("c USING COVERING INDEX {child}"),
                format!("SEARCH p USING COVERING INDEX {parent} ({key}=?)"),
            ] {
                assert!(
                    plan.iter().any(|line| line.contains(&step)),
                    "{table}: expected {step} in {plan:?}"
                );
            }
        }
    }
    assert!(assert_parity(&conn).is_empty());

    conn.execute_batch(
        "PRAGMA foreign_keys=OFF;
         INSERT INTO evidence_staging(rowid,attempt_id,staging_seq,consult_id,unit_json,tool_call_key,created_at)
           VALUES (50,'attempt',2,'missing-consult','{}','other',0),
                  (51,'missing-attempt',1,'consult','{}','other',0);
         INSERT INTO persona_render_cache(rowid,source_revision_hash,context_hash,material_hash,bytes_utf8,created_at)
           VALUES (52,'missing-rev','context','material','test',0);",
    ).unwrap();
    let finding = |table: &str, rowid, parent: &str, id| {
        (table.to_owned(), Some(rowid), parent.to_owned(), id)
    };
    let violations = [
        finding("evidence_staging", 50, "consult", 0),
        finding("evidence_staging", 51, "llm_attempt", 1),
        finding("persona_render_cache", 52, "persona_source_revision", 0),
    ];
    assert_eq!(assert_parity(&conn), violations);
    conn.execute_batch("DROP INDEX idx_evidence_staging_consult_cascade")
        .unwrap();
    assert!(covered_queries(&conn, "evidence_staging")
        .unwrap()
        .is_none());
    assert_eq!(assert_parity(&conn), violations);
}

#[test]
fn an_invalid_parent_key_still_errors_instead_of_reporting_orphans() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "PRAGMA foreign_keys=OFF;
         CREATE TABLE llm_attempt(attempt_id TEXT);
         CREATE UNIQUE INDEX changed ON llm_attempt(attempt_id COLLATE NOCASE);
         CREATE TABLE llm_attempt_body(attempt_id TEXT PRIMARY KEY REFERENCES llm_attempt(attempt_id));
         INSERT INTO llm_attempt_body VALUES('valid-under-the-wrong-index');",
    ).unwrap();
    assert!(covered_queries(&conn, "llm_attempt_body")
        .unwrap()
        .is_none());
    let pragma_err = collect(&conn, GLOBAL, [], &mut Vec::new()).unwrap_err();
    assert_eq!(scan(&conn).unwrap_err().to_string(), pragma_err.to_string());
}
