use super::*;
use crate::{dev_descriptor, open_cut_migrated_for_tests, ScratchDir};

fn store(name: &str) -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new(name);
    let store = open_cut_migrated_for_tests(&dev_descriptor(
        name,
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_board_write_for_test(|c| {
        c.execute("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
                   VALUES('test-board-review','local','local')", [])?;
        for (agent, session, terminal) in [
            ("one", "launch-one", None),
            ("two", "launch-two", None),
            ("idle", "launch-idle", None),
            ("ambiguous", "launch-shared", None),
            ("duplicate", "launch-shared", None),
            ("terminal", "launch-two", Some("deleted")),
        ] {
            c.execute(
                "INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,
                 tag,labels_json,role,project_id,created_at_ms,updated_at_ms,terminal_reason,terminal_at_ms,generation,row_json)
                 VALUES(?1,?1,1,1,?1,'[]','head',?1,1,1,?2,?3,1,'{}')",
                params![agent, terminal, terminal.map(|_| 2)],
            )?;
            c.execute(
                "INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,
                 residence_address_json,residence_epoch,residence_state,updated_at_ms)
                 VALUES(?1,(SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1),
                 'opencode',json_object('server','server','session',?2,'version',1),0,'live',1)",
                params![agent, session],
            )?;
        }
        Ok(())
    }).unwrap();
    store.with_conn(|c| {
        for item in ["item-one", "item-two", "item-conflict", "item-empty", "item-history"] {
            c.execute("INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                       VALUES(?1,'task',?1,'open',1,1)", [item])?;
        }
        for (task, item, session, finished, finalized, directory) in [
            ("bg_late", "item-one", "launch-one", 30, None, "/local"),
            ("bg_first", "item-one", "launch-one", 10, None, "/local"),
            ("bg_next", "item-history", "launch-one", 20, None, "/local"),
            ("bg_two", "item-two", "launch-two", 10, Some(11), "/other"),
            ("bg_conflict", "item-conflict", "launch-shared", 10, None, "/local"),
            ("bg_empty", "item-empty", "", 10, None, "/local"),
        ] {
            c.execute("INSERT INTO manager_task(background_task_id,session_id,parent_session_id,
                       description,prompt,agent,task_state,status_snapshot,completed_at,finalized_at,time_created,time_updated)
                       VALUES(?1,'worker-'||?1,?2,'review','review','mason','completed','completed',?3,?4,1,?3)",
                      params![task, session, finished, finalized])?;
            c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
                       VALUES(?1,?2,?1,?3,?4)", params![task, item, finished, directory])?;
            c.execute("INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,
                       snapshotted_at,source_session_id) VALUES(?1,1,'delivered',?2,'worker-'||?1)",
                      params![task, finished])?;
        }
        Ok(())
    }).unwrap();
    (scratch, store)
}

fn legacy_rows(store: &AlfonsoCoreStore, owner: &str) -> Vec<BoardReviewExecution> {
    store
        .with_read(|c| read_unsettled_work_executions_conn(c, None, None, true, Some(owner)))
        .unwrap()
        .into_iter()
        .map(|row| BoardReviewExecution {
            work_item_id: row.work_item_id,
            background_task_id: row.background_task_id,
            task_state: row.task_state,
            finalized_at: row.finalized_at,
            terminal_at: row.terminal_at,
            worktree_json: row.worktree_json,
        })
        .collect()
}

fn scans(store: &AlfonsoCoreStore) -> usize {
    store.board_review_cache.lock().unwrap().scans
}

#[test]
fn unsettled_review_round_reuses_one_scan_and_preserves_owned_pages() {
    let (_scratch, store) = store("unsettled-review-round");
    let owners = [
        "one",
        "two",
        "idle",
        "ambiguous",
        "duplicate",
        "terminal",
        "missing",
    ];
    let legacy: Vec<_> = owners
        .iter()
        .map(|owner| legacy_rows(&store, owner))
        .collect();
    let access_before = store.connection_access_call_count();
    for (owner, expected) in owners.into_iter().zip(&legacy) {
        let page = store.board_review_page(Some(owner), None, 1).unwrap();
        assert_eq!(&page.executions, expected, "owner {owner}");
        let on_page = expected.iter().find(|row| row.is_page_candidate(None));
        assert_eq!(page.contexts.len(), usize::from(on_page.is_some()));
        if let Some(row) = on_page {
            let context = &page.contexts[&row.background_task_id];
            assert_eq!(context.context.title, row.work_item_id);
            assert_eq!(context.agent_id.as_deref(), Some(owner));
        }
    }
    assert_eq!(
        store.connection_access_call_count() - access_before,
        owners.len()
    );
    assert_eq!(
        scans(&store),
        1,
        "every head must share the same reviewable-index scan"
    );
    assert_eq!(
        legacy[0]
            .iter()
            .map(|row| row.background_task_id.as_str())
            .collect::<Vec<_>>(),
        ["bg_next", "bg_late"]
    );
    assert_eq!(legacy[1][0].background_task_id, "bg_two");
    assert!(legacy[2..].iter().all(Vec::is_empty));
    let next = store
        .board_review_page(Some("one"), Some((20, "bg_next")), 1)
        .unwrap();
    assert_eq!(next.executions, legacy[0]);
    assert_eq!(
        next.contexts.keys().map(String::as_str).collect::<Vec<_>>(),
        ["bg_late"]
    );

    store.with_board_write_for_test(|c| c.execute(
        "UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.session','moved')
          WHERE agent_id='duplicate'", []
    )).unwrap();
    let unambiguous = store.board_review_page(Some("ambiguous"), None, 1).unwrap();
    assert_eq!(unambiguous.executions[0].background_task_id, "bg_conflict");
    assert_eq!(
        scans(&store),
        1,
        "residence changes are checked without rebuilding the list"
    );
}

#[test]
fn unsettled_review_invalidates_on_every_input_and_expires_other_task_fields() {
    let (_scratch, store) = store("unsettled-review-invalidation");
    let page = |owner| {
        store
            .board_review_page(Some(owner), None, 1)
            .unwrap()
            .executions
    };
    let initial = page("one");
    store.with_conn(|c| c.execute(
        "UPDATE manager_task SET progress_json='{}',time_updated=100 WHERE background_task_id='bg_next'", []
    )).unwrap();
    assert_eq!(page("one"), initial);
    assert_eq!(scans(&store), 1, "progress alone must not rebuild the list");

    for (n, (owner, sql, changes_page)) in [
        ("one", "DELETE FROM work_item_executions WHERE id='bg_late'", true),
        ("one", "UPDATE work_items SET created_at=9 WHERE id='item-history'", false),
        ("one", "UPDATE manager_task_result SET result_text='revised' WHERE background_task_id='bg_next'", false),
        ("two", "INSERT INTO manager_task_evaluation(background_task_id,outcome,created_at) VALUES('bg_two','accepted',11)", true),
        ("one", "INSERT INTO work_dispatch_intent(intent_id,item_id,campaign_id,bg_task_id,launch_payload_json,
                 launch_payload_hash,state,created_at) VALUES('attempt','item-history','campaign','bg_next','{}','hash','launched',1)", false),
        ("one", "UPDATE manager_task SET task_state='running',status_snapshot='running' WHERE background_task_id='bg_next'", true),
    ].into_iter().enumerate() {
        let before = page(owner);
        store.with_conn(|c| c.execute(sql, [])).unwrap();
        let after = page(owner);
        assert_eq!(before != after, changes_page, "unexpected row change after {sql}");
        assert_eq!(after, legacy_rows(&store, owner), "stale rows after {sql}");
        assert_eq!(scans(&store), n + 2, "expected one fresh scan after {sql}");
    }

    assert_eq!(page("one")[0].background_task_id, "bg_first");
    store.with_conn(|c| c.execute(
        "UPDATE manager_task SET parent_session_id='launch-two',completed_at=40 WHERE background_task_id='bg_first'", []
    )).unwrap();
    assert!(
        page("one").is_empty(),
        "a cached launch session must not grant access"
    );
    assert_eq!(scans(&store), 7);
    store
        .board_review_cache
        .lock()
        .unwrap()
        .held
        .as_mut()
        .unwrap()
        .loaded_at -= BOARD_REVIEW_MAX_AGE;
    let fresh = page("two");
    assert_eq!(fresh, legacy_rows(&store, "two"));
    assert_eq!(fresh[0].terminal_at, 40);
    assert_eq!(scans(&store), 8);
}

#[test]
fn unsettled_review_reads_the_current_snapshot_before_feed_publication() {
    let (_scratch, store) = store("unsettled-review-feed-fence");
    let page = || {
        store
            .board_review_page(Some("one"), None, 1)
            .unwrap()
            .executions
    };
    assert_eq!(page()[0].background_task_id, "bg_next");
    store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM manager_task_result WHERE background_task_id='bg_next'",
                [],
            )?;
            assert!(!page().iter().any(|row| row.background_task_id == "bg_next"));
            Ok(())
        })
        .unwrap();
    assert!(!page().iter().any(|row| row.background_task_id == "bg_next"));
}

#[test]
fn unsettled_review_fills_pages_without_reading_result_text() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let (_scratch, store) = store("unsettled-review-no-result-text");
    // Pin the item with two attempts so choosing its delivery does not require
    // provenance. The authorizer checks the review projection, not selection.
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE work_items SET delivery_execution_id='bg_late' WHERE id='item-one'",
                [],
            )
        })
        .unwrap();
    let feed = store.change_feed();
    store
        .with_conn_mut(|connection| {
            let authorize = |context: AuthContext<'_>| {
                if matches!(
                    context.action,
                    AuthAction::Read {
                        table_name: "manager_task_result",
                        column_name: "result_text",
                        ..
                    }
                ) {
                    Authorization::Deny
                } else {
                    Authorization::Allow
                }
            };
            connection.authorizer(Some(authorize))?;
            let verify = || -> rusqlite::Result<()> {
                let denied =
                    read_unsettled_work_executions_conn(connection, None, None, true, None)
                        .unwrap_err();
                assert!(
                    denied
                        .to_string()
                        .contains("manager_task_result.result_text"),
                    "{denied}"
                );
                let global = read_board_review_executions(connection, None)?;
                assert!(global.iter().any(|row| row.background_task_id == "bg_next"));
                let mut cache = BoardReviewCache::default();
                let owned = cache.executions(
                    connection,
                    "one",
                    feed,
                    feed.board_review_revision(),
                    feed.manager_task_revision(),
                )?;
                assert_eq!(owned[0].background_task_id, "bg_next");
                assert!(cache.held.is_some(), "exercise the fleet-wide cache fill");
                Ok(())
            };
            let result = verify();
            connection.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            result
        })
        .unwrap();
}

#[test]
fn review_context_only_reads_work_linked_to_the_item() {
    let (_scratch, store) = store("review-context-reachable-only");
    store.with_conn_mut(|conn| {
        let tx = conn.transaction()?;
        tx.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<600)
             INSERT INTO work_items(id,type,title,description,status,created_at,updated_at,campaign_id,campaign_role)
             SELECT 'unrelated-'||i,'task','Other',printf('%04500d',0),'open',i,i,'campaign','s9' FROM n;
             INSERT INTO work_items(id,type,title,status,created_at,updated_at,campaign_id,campaign_role)
             VALUES ('source','task','Source','open',1,1,'campaign','s0'),
                    ('child','task','Child','open',1,1,'campaign','s1'),
                    ('grandchild','task','Grandchild','open',1,1,'campaign','s2'),
                    ('held','task','Held','open',1,1,'campaign','s3');
             INSERT INTO work_item_deps(id,from_id,to_id,type,created_at)
             VALUES ('a','source','child','blocks',1),('b','child','grandchild','blocks',1),
                    ('c','child','held','blocks',1),('d','unrelated-1','held','blocks',1);",
        )?;
        tx.commit()?;
        conn.execute_batch("ANALYZE work_items")
    }).unwrap();
    store
        .with_read(|conn| {
            let misses = || {
                let (mut current, mut high) = (0, 0);
                // The borrowed connection owns this SQLite handle throughout the call.
                let code = unsafe {
                    rusqlite::ffi::sqlite3_db_status(
                        conn.handle(),
                        rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                        &mut current,
                        &mut high,
                        0,
                    )
                };
                assert_eq!(code, rusqlite::ffi::SQLITE_OK);
                current
            };
            conn.execute_batch("PRAGMA shrink_memory")?;
            let before = misses();
            let result = unsettled_work_context_conn(conn, "source", "missing-task")?.unwrap();
            let pages = misses() - before;
            assert_eq!(result.blocks, [("child".into(), "Child".into())]);
            assert_eq!(result.unblocks, 2);
            assert_eq!(result.unblocks_aliases, ["s1", "s2"]);
            assert!(
                pages < 100,
                "reviewing one item loaded {pages} pages of unrelated work"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn unsettled_read_for_one_item_matches_the_filtered_directory_list() {
    let (_scratch, store) = store("unsettled-read-one-item");
    for (item, directory, execution) in [
        ("item-one", "/local", None),
        ("item-one", "/local", Some("bg_late")),
        ("item-one", "/local", Some("bg_next")),
        ("item-one", "/other", None),
        ("item-two", "/other/", Some("bg_two")),
        ("missing", "/local", None),
    ] {
        let expected = store
            .list_unsettled_work_executions(None, Some(directory))
            .unwrap()
            .into_iter()
            .find(|row| {
                row.work_item_id == item && execution.is_none_or(|id| id == row.background_task_id)
            });
        assert_eq!(
            store
                .unsettled_work_execution_for_item(item, directory, execution)
                .unwrap(),
            expected
        );
    }
    let first = store
        .unsettled_work_execution_for_item("item-one", "/local", None)
        .unwrap()
        .unwrap();
    assert_eq!(first.background_task_id, "bg_first");
}
