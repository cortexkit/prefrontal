use crate::AlfonsoCoreStore;
use rusqlite::{params, Connection, Params};

fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new("slow-read-plans");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "slow-read-plans",
        scratch.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

fn plan(c: &Connection, sql: &str, parameters: impl Params) -> rusqlite::Result<String> {
    c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
        .query_map(parameters, |r| r.get::<_, String>(3))?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map(|lines| lines.join("\n"))
}

#[test]
fn campaign_view_scope_seeks_children_by_parent() {
    let (_scratch, store) = fixture();
    store
        .with_read(|c| {
            let sql = format!(
                "{} SELECT id FROM attached",
                crate::work_graph::CAMPAIGN_VIEW_SCOPE_SQL
            );
            let details = plan(c, &sql, ["ct_fixture"])?;
            assert!(
                details.contains("SEARCH child USING INDEX work_items_parent_idx (parent_id=?)"),
                "{details}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn campaign_view_settlements_seek_done_items_by_campaign_membership() {
    let (_scratch, store) = fixture();
    store
        .with_read(|c| {
            let details = plan(
                c,
                &crate::work_graph::campaign_view::campaign_view_settlements_sql(),
                ["ct_fixture"],
            )?;
            assert!(
                details.contains("SEARCH item USING INDEX sqlite_autoindex_work_items_1 (id=?)"),
                "the settlement query should seek each campaign item by id:\n{details}"
            );
            assert!(!details.contains("work_items_status_idx"), "{details}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn campaign_view_execution_does_not_decode_launch_payload() {
    let (_scratch, store) = fixture();
    store
        .with_board_write_for_test(|c| {
            // Use a non-text value so the test fails if the view decodes system_content.
            c.execute_batch(
                r#"INSERT INTO work_items(id,type,title,status,created_at,updated_at,campaign_id,campaign_revision,campaign_role)
                 VALUES('wi_slice','task','slice','done',1,1,'ct_fixture',1,'s1');
                 INSERT INTO manager_task(background_task_id,task_state,status_snapshot,model_json,routing_scan_json,system_content,finalized_at,time_created,time_updated)
                 VALUES('bg_slice','completed','completed','{"model":"fixture/model"}','{"decisionID":"fixture-decision"}',X'FF',2,1,2);
                 INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
                 VALUES('we_slice','wi_slice','bg_slice',1);"#,
            )
        })
        .unwrap();
    let view = store.campaign_view_snapshot("ct_fixture").unwrap();
    let (id, task) = view.rows[0].newest_execution.as_ref().unwrap();
    let task = task.as_ref().unwrap();
    assert_eq!(id, "bg_slice");
    assert_eq!(task.public_state_token(), "completed");
    assert_eq!(task.finalized_at, Some(2));
    assert!(task
        .model_json
        .as_deref()
        .unwrap()
        .contains("fixture/model"));
    assert!(task
        .routing_json
        .as_deref()
        .unwrap()
        .contains("fixture-decision"));
}

#[test]
fn campaign_view_snapshot_does_not_read_standalone_history() {
    use prefrontal_core::write_ledger::{registry, with_store_label};

    const CAMPAIGN: &str = "ct_fixture";
    let (_scratch, store) = fixture();
    store.with_board_write_for_test(|c| {
        c.execute(
            "INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,campaign_id,campaign_revision,campaign_role)
             VALUES('wi_root','task','root','done','head',1,1,?1,1,'s1')", [CAMPAIGN])?;
        c.execute_batch(
            "INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,parent_id) VALUES
               ('wi_child','task','child','done','head',2,2,'wi_root'),
               ('wi_grandchild','task','grandchild','done','head',3,3,'wi_child');")?;
        Ok(())
    }).unwrap();

    // Measure the whole view after a write commit, which clears the readers' page caches.
    let view_pages = |label: &str| {
        let view = with_store_label(label, || store.campaign_view_snapshot(CAMPAIGN)).unwrap();
        assert_eq!(view.items.len(), 1);
        let ids = view
            .rows
            .iter()
            .map(|row| row.item.id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["wi_root", "wi_child", "wi_grandchild"]);
        let domain = format!("store:{label}");
        let row = registry()
            .pending()
            .into_iter()
            .find(|row| row.domain == domain)
            .expect("the view credited page misses");
        row.read_bytes / 4096
    };
    let before = view_pages("campaign-view-pages:before");
    store.with_board_write_for_test(|c| {
        let text = "d".repeat(3_073);
        let mut insert = c.prepare(
            "INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at)
             VALUES(?1,'task','standalone',?2,'done','head',4,4)")?;
        for i in 0..10_000 {
            insert.execute(params![format!("wi_standalone_{i:05}"), text])?;
        }
        Ok(())
    }).unwrap();
    let after = view_pages("campaign-view-pages:after");
    // Larger B-trees can add a page to a lookup even without reading any added rows.
    assert!(
        after <= before + 8,
        "the campaign view grew from {before} to {after} page misses"
    );
}

#[test]
fn agent_details_executions_seek_releases_by_session() {
    let (_scratch, store) = fixture();
    store
        .with_read(|c| {
            let details = plan(
                c,
                include_str!("agent_details_executions.sql"),
                [r#"[{"source":"work_item","id":"wi_bg_broca"},{"source":"sidekick","id":"sk_lanes"},{"source":"verdict","id":"ct_athena"}]"#],
            )?;
            assert!(
                details.lines().any(|line| line.starts_with("SEARCH release ")
                    && line.contains("USING INDEX runner_session_release_by_session (session_id=?)")),
                "{details}"
            );
            assert!(details.contains("SEARCH c USING INDEX"), "{details}");
            assert!(!details.contains("SCAN release"), "{details}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn completed_delivery_checks_valid_keys_without_reading_result_bodies() {
    let (_scratch, store) = fixture();
    store
        .with_read(|c| {
            let backstop = plan(
                c,
                crate::LIST_COMPLETED_WORK_MISSING_DELIVERY_SQL,
                [32, 6000, 5000, 6],
            )?;
            assert!(!backstop.contains("manager_task_result"), "{backstop}");
            let sql = &*crate::manager::delivery_backfill::COMPLETED_TASK_MISSING_DELIVERY_SQL;
            let args = rusqlite::params![1, 6000, 5000, 6, "bg_plan"];
            let details = plan(c, sql, args)?;
            assert!(
                details.contains("manager_task_result_valid_delivery_idx"),
                "{details}"
            );
            // Column 2 is result_text. An index-only validity probe must not fetch it.
            let result_root: i64 = c.query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name='manager_task_result'",
                [],
                |r| r.get(0),
            )?;
            let program = c
                .prepare(&format!("EXPLAIN {sql}"))?
                .query_map(args, |row| {
                    Ok((
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let result_cursors: Vec<_> = program
                .iter()
                .filter_map(|(op, cursor, root)| {
                    (op == "OpenRead" && *root == result_root).then_some(*cursor)
                })
                .collect();
            assert!(
                !program.iter().any(|(op, cursor, column)| op == "Column"
                    && result_cursors.contains(cursor)
                    && *column == 2),
                "{program:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn closed_ask_page_seeks_owner_indexes_before_hydrating_bodies() {
    let (_scratch, store) = fixture();
    store
        .with_read(|c| {
            let details = plan(
                c,
                include_str!("agent_details_closed_asks.sql"),
                params!["agent_aaaaaaaa", None::<i64>, None::<String>, 10],
            )?;
            for index in [
                "agent_details_closed_ask_head_idx",
                "agent_details_closed_ask_session_idx",
                "manager_task_child_session_idx",
            ] {
                assert!(
                    details
                        .lines()
                        .any(|line| line.contains("SEARCH ") && line.contains(index)),
                    "{details}"
                );
            }
            assert!(
                !details.contains("ask_requests_list_asker_idx"),
                "{details}"
            );
            assert!(details.contains("MATERIALIZE page"), "{details}");
            let ownership = plan(
                c,
                "SELECT session FROM session_owner WHERE agent_id=?1",
                ["agent_aaaaaaaa"],
            )?;
            assert!(
                ownership.contains("SEARCH o USING COVERING INDEX work_owner_agent (agent_id=?"),
                "{ownership}"
            );
            // Every new task, consult and work item looks its owner up by session
            // while it holds the writer, so this one may never walk all tasks.
            let owner = plan(
                c,
                "SELECT agent_id FROM session_owner WHERE session=?1 LIMIT 1",
                ["ses_example"],
            )?;
            for seek in [
                "SEARCH session_scope USING COVERING INDEX session_scope_bound_owner (bound_session=?",
                "SEARCH t USING INDEX sqlite_autoindex_manager_task_2 (session_id=?)",
                "SEARCH o USING PRIMARY KEY (kind=? AND id=?)",
            ] {
                assert!(owner.contains(seek), "{owner}");
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn closed_ask_page_preserves_attribution_outcomes_and_tied_cursor() {
    let (_scratch, store) = fixture();
    crate::agent_details_fixtures::seed(&store).unwrap();
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,task_state,status_snapshot,time_created,time_updated)
            VALUES('bg_grandchild','session-bg_native','grandchild','grandchild','completed','completed',100,100)", [])?;
        for (id, asker, head, answered, canceled, expired) in [
            ("ask_explicit", "unrelated", Some("agent_aaaaaaaa"), Some(700), None, None::<i64>),
            ("ask_grandchild", "grandchild", None, None, Some(650), None),
            ("ask_other_head", "grandchild", Some("agent_bbbbbbbb"), Some(1000), None, None),
            ("ask_open", "head-a", None, None, None, None),
        ] {
            c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,head_agent_id,answered_at,canceled_at,auto_proceeded_at,answer)
                VALUES(?1,'user',?2,?1,100,?3,?4,?5,?6,'answer')", params![id,asker,head,answered,canceled,expired])?;
        }
        Ok(())
    }).unwrap();
    let rows = store
        .agent_details_closed_asks("agent_aaaaaaaa", None, 20)
        .unwrap();
    assert_eq!(
        rows.iter().map(|r| r.ask_id.as_str()).collect::<Vec<_>>(),
        [
            "ask_explicit",
            "ask_grandchild",
            "ask_text",
            "ask_answered",
            "ask_dismissed",
            "ask_expired"
        ]
    );
    assert_eq!(
        (rows[0].outcome.as_str(), rows[0].answer.as_deref()),
        ("answered", Some("answer"))
    );
    assert_eq!(
        (rows[1].outcome.as_str(), rows[1].answer.as_deref()),
        ("dismissed", None)
    );
    assert_eq!(rows.last().unwrap().outcome, "expired");
    let page = store
        .agent_details_closed_asks("agent_aaaaaaaa", Some((600, "ask_text")), 20)
        .unwrap();
    assert_eq!(
        page.iter().map(|r| r.ask_id.as_str()).collect::<Vec<_>>(),
        ["ask_answered", "ask_dismissed", "ask_expired"]
    );
}

#[test]
fn parent_terminal_cancel_pages_seek_clock_without_sorting_history() {
    let (_scratch, store) = fixture();
    store
        .with_read(|c| {
            for (suffix, search) in [
                (
                    crate::consult::parent_stop::PARENT_TERMINAL_CANCEL_SUFFIX,
                    "SEARCH llm_attempt USING INDEX llm_attempt_parent_cancel_idx (settled_at>?)",
                ),
                (
                    crate::consult::parent_stop::UNACKNOWLEDGED_SUFFIX,
                    "SEARCH llm_attempt USING INDEX llm_attempt_seat_failure_settled_idx (<expr>>?)",
                ),
            ] {
                let sql = format!("{} {suffix}", crate::consult::SELECT_ATTEMPT_LEAN);
                let details = plan(c, &sql, params![1000, 100])?;
                assert!(details.contains(search), "{details}");
                assert!(!details.contains("TEMP B-TREE"), "{details}");
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn unreviewed_deliveries_compute_delivery_clocks_once_per_candidate() {
    let (_scratch, store) = fixture();
    store
        .with_read(|c| {
            let details = plan(
                c,
                crate::work_graph::LIST_UNREVIEWED_DELIVERIES_SQL,
                params!["/project", 0, 1000],
            )?;
            assert!(details.contains("MATERIALIZE candidates"), "{details}");
            assert_eq!(
                details
                    .lines()
                    .filter(|line| line.contains("SEARCH result ")
                        && line.contains("manager_task_result_newest_declaration_idx"))
                    .count(),
                1,
                "{details}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn board_summary_enters_only_unsettled_directory_executions() {
    let (_scratch, store) = fixture();
    store.prepare_deferred_migration_indexes().unwrap();
    store
        .with_conn(|c| {
            // Exercise the pin when estimates favor the broader history index.
            c.execute_batch("ANALYZE;
                DELETE FROM sqlite_stat1 WHERE idx IN ('board_version_unsettled_directory_idx','work_list_execution_origin_idx');
                INSERT INTO sqlite_stat1(tbl,idx,stat) VALUES
                  ('work_item_executions','board_version_unsettled_directory_idx','1000000 1000000 1'),
                  ('work_item_executions','work_list_execution_origin_idx','1000000 1 1');
                ANALYZE sqlite_schema;")?;
            let details = plan(
                c,
                &crate::work_graph::board_work_summary_sql(),
                ["/project"],
            )?;
            assert!(
                details.contains(
                    "SEARCH work_item_executions USING INDEX board_version_unsettled_directory_idx"
                ),
                "{details}"
            );
            assert!(
                details.lines().any(|line| line.starts_with("SEARCH wi ")
                    && line.contains("board_open_campaign_work_idx (campaign_id=?)")),
                "{details}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn board_summary_reads_no_other_open_work() {
    let (_scratch, store) = fixture();
    store.prepare_deferred_migration_indexes().unwrap();
    let sql = crate::work_graph::board_work_summary_sql();
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<20)
                 INSERT INTO manager_task(background_task_id,task_state,status_snapshot,time_created,time_updated)
                 SELECT 'bg_'||i,'running','running',1,1 FROM n;
                 WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<20)
                 INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                 SELECT 'wi_'||i,'task','running','open',1,1 FROM n;
                 WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<20)
                 INSERT INTO work_item_executions(id,work_item_id,background_task_id,origin_directory,created_at)
                 SELECT 'we_'||i,'wi_'||i,'bg_'||i,'/project',1 FROM n;",
            )
        })
        .unwrap();
    let measure = || {
        store
            .with_read(|c| {
                let mut statement = c.prepare(&sql)?;
                let counts = statement.query_row(["/project"], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                })?;
                Ok((
                    counts,
                    statement.get_status(rusqlite::StatementStatus::VmStep),
                ))
            })
            .unwrap()
    };
    let (counts, before) = measure();
    assert_eq!(counts, (20, 0));
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000)
                 INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                 SELECT 'other_'||i,'task','not started','open',1,1 FROM n;",
            )
        })
        .unwrap();
    let (counts, after) = measure();
    assert_eq!(counts, (20, 0));
    // Longer index searches may add a few steps, but no step per open item.
    assert!(
        after <= before + 200,
        "1000 other open items grew the summary from {before} to {after} steps"
    );
}

#[test]
fn scope_deadlines_read_live_covering_keys_and_seek_running_clocks() {
    let (_scratch, store) = fixture();
    store.with_read(|c| {
        let details = plan(c, crate::session_scope::SESSION_DEADLINE_SQL, [86_400_000])?;
        assert_eq!(details.lines().filter(|line| line.contains("COVERING INDEX session_scope_live_deadline_idx")).count(), 2, "{details}");
        let details = plan(c, crate::session_scope::OTHER_DEADLINE_SQL, [1000])?;
        assert!(details.contains("SEARCH codemode_run_scope USING COVERING INDEX codemode_run_scope_deadline_idx (expires_at_ms>?)"), "{details}");
        assert!(!details.contains("SCAN codemode_run_scope"), "{details}");
        Ok(())
    }).unwrap();
}

#[test]
fn consult_snapshot_attempts_bound_page_reads_and_preserve_drive_rows() {
    use prefrontal_core::consult::{ConsultPhase, ConsultStore, PrepareLlmAttemptInput};

    let (_scratch, store) = fixture();
    crate::agent_details_fixtures::seed(&store).unwrap();
    let payload = serde_json::json!({
        "method": "session.send", "params": {"prompt": "x".repeat(512 * 1024)}
    })
    .to_string();
    let digest = prefrontal_core::consult::evidence::payload_digest(&payload).unwrap();
    let ids = [
        "z-first",
        "a-second",
        "other-epoch",
        "old-round",
        "old-phase",
    ];
    for id in ids {
        store.prepare_llm_attempt(&PrepareLlmAttemptInput {
            attempt_id: id.into(), consult_id: "ct_athena".into(),
            phase: ConsultPhase::Classify, round: -1, subject_key: id.into(), attempt_n: 1,
            input_evidence_watermark: 0, payload_digest: digest.clone(), send_payload_json: payload.clone(),
            registry_context_json: Some(serde_json::json!({"member":{"family":"fixture"},"routeKey":"provider/model"}).to_string()),
            session_id: format!("session-{id}"), send_id: format!("send-{id}"),
            next_action_at: 100,
        }, 100).unwrap();
    }
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE llm_attempt SET phase_epoch=1 WHERE attempt_id='other-epoch'",
                [],
            )?;
            c.execute(
                "UPDATE llm_attempt SET round=0 WHERE attempt_id='old-round'",
                [],
            )?;
            c.execute(
                "UPDATE llm_attempt SET phase='gather' WHERE attempt_id='old-phase'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let expected = ids
        .iter()
        .map(|id| {
            let mut attempt = store.get_llm_attempt(id).unwrap().unwrap();
            attempt.send_payload_json.clear();
            attempt
        })
        .collect::<Vec<_>>();
    let snapshot = store.get_consult_snapshot("ct_athena").unwrap().unwrap();
    assert_eq!(snapshot.attempts, expected);
    let drive = store
        .get_consult_drive_snapshot("ct_athena")
        .unwrap()
        .unwrap();
    assert_eq!(drive.attempts, expected[..2]);
    assert_eq!(drive.consult, snapshot.consult);
    assert_eq!(drive.panel_round, snapshot.panel_round);
    assert_eq!(drive.member_verdicts, snapshot.member_verdicts);
    assert_eq!(drive.synthesis_result, snapshot.synthesis_result);
    assert_eq!(drive.plan_view, snapshot.plan_view);
    assert!(!store.consult_snapshot_indexes_ready().unwrap());
    store.prepare_consult_snapshot_indexes().unwrap();
    assert_eq!(
        store.get_consult_snapshot("ct_athena").unwrap(),
        Some(snapshot)
    );
    assert_eq!(
        store.get_consult_drive_snapshot("ct_athena").unwrap(),
        Some(drive)
    );
    store.with_read(|c| {
        for phase in [None, Some("classify")] {
            let suffix = if phase.is_some() { crate::consult::DRIVE_SNAPSHOT_ATTEMPTS_SUFFIX }
                else { crate::consult::SNAPSHOT_ATTEMPTS_SUFFIX };
            let sql = format!("{} {suffix}", crate::consult::SELECT_SNAPSHOT_ATTEMPTS);
            let mut parameters = vec![rusqlite::types::Value::from("ct_athena".to_string())];
            if let Some(phase) = phase {
                parameters.extend([rusqlite::types::Value::from(phase.to_string()), (-1_i64).into(), 0_i64.into()]);
            }
            let details = plan(c, &sql, rusqlite::params_from_iter(parameters.iter()))?;
            assert!(details.contains("COVERING INDEX llm_attempt_snapshot_static_idx"), "{details}");
            assert!(details.contains("COVERING INDEX llm_attempt_snapshot_state_idx"), "{details}");
            if phase.is_some() {
                assert!(details.contains("consult_id=? AND phase=? AND round=? AND phase_epoch=?"), "{details}");
            }
            c.execute_batch("PRAGMA shrink_memory")?;
            let (mut misses, mut high) = (0, 0);
            // The connection is held for this closure; SQLite owns the live handle.
            let rc = unsafe { rusqlite::ffi::sqlite3_db_status(c.handle(),
                rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS, &mut misses, &mut high, 1) };
            assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
            let rows = c.prepare(&sql)?.query_map(rusqlite::params_from_iter(parameters.iter()), |row| {
                (0..row.as_ref().column_count()).map(|n| row.get::<_, rusqlite::types::Value>(n))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })?.collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(rows.len(), if phase.is_some() {2} else {5});
            let rc = unsafe { rusqlite::ffi::sqlite3_db_status(c.handle(),
                rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS, &mut misses, &mut high, 0) };
            assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
            assert!(misses < 64, "snapshot read {misses} pages for five attempts with 2.5 MiB of unused request bodies");
        }
        Ok(())
    }).unwrap();
}

#[test]
fn refresh_attempt_does_not_rewrite_payload_adjacent_snapshot_index() {
    let (_scratch, store) = fixture();
    store.prepare_consult_snapshot_indexes().unwrap();
    store
        .with_read(|c| {
            let root = |name| {
                c.query_row(
                    "SELECT rootpage FROM sqlite_schema WHERE name=?1",
                    [name],
                    |r| r.get::<_, i64>(0),
                )
            };
            let stable = root("llm_attempt_snapshot_static_idx")?;
            let hot = root("llm_attempt_snapshot_state_idx")?;
            let writes = c
                .prepare(&format!("EXPLAIN {}", crate::consult::REFRESH_ATTEMPT_SQL))?
                .query_map(params!["attempt", 1000, "sent", 999, 1], |r| {
                    Ok((r.get::<_, String>(1)?, r.get::<_, i64>(3)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                !writes
                    .iter()
                    .any(|(op, page)| op == "OpenWrite" && *page == stable),
                "{writes:?}"
            );
            assert!(
                writes
                    .iter()
                    .any(|(op, page)| op == "OpenWrite" && *page == hot),
                "{writes:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn narrow_runner_head_binding_reads_never_touch_the_row_and_its_plan() {
    // The binding row stores plan_identity, adopted_at_ms and the later columns
    // after plan_json, so reading them from the row walks every overflow page of
    // the plan. These readers must answer from the covering narrow index.
    let (_scratch, store) = fixture();
    store
        .with_read(|c| {
            let binding_root: i64 = c.query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name='runner_head_binding'",
                [],
                |r| r.get(0),
            )?;
            // The subscription and diagnostics reads walk every binding, so the
            // narrow index may be scanned; the point reads seek it by agent.
            for (sql, seeks) in [
                (crate::runner_head::DIAGNOSTICS_RUNNER_HEADS_SQL, false),
                (crate::runner_head::LIVE_RUNNER_HEAD_SUBSCRIPTION_SQL, false),
                (crate::runner_head::RUNNER_HEAD_PLAN_KEY_SQL, true),
                (
                    crate::runner_head::RUNNER_HEAD_OBSERVATION_CURRENT_SQL,
                    true,
                ),
                (crate::inbox::HEAD_RESIDENCE_SQL.as_str(), true),
            ] {
                let mut statement = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let nulls = vec![rusqlite::types::Null; statement.parameter_count()];
                let details = statement
                    .query_map(rusqlite::params_from_iter(nulls.iter()), |r| {
                        r.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?
                    .join("\n");
                let covering = if seeks {
                    "USING COVERING INDEX runner_head_binding_narrow (agent_id=?"
                } else {
                    "USING COVERING INDEX runner_head_binding_narrow"
                };
                assert!(details.contains(covering), "{details}\n{sql}");
                let program = c
                    .prepare(&format!("EXPLAIN {sql}"))?
                    .query_map(rusqlite::params_from_iter(nulls.iter()), |r| {
                        Ok((r.get::<_, String>(1)?, r.get::<_, i64>(3)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    !program
                        .iter()
                        .any(|(op, root)| op == "OpenRead" && *root == binding_root),
                    "the binding table is opened:\n{sql}"
                );
            }
            Ok(())
        })
        .unwrap();
}

/// The head residence read answers from the narrow binding index with the same
/// rows the table read gave: the agent's own residence for a head with no
/// binding, one not yet adopted, or a Broca binding whose first send is not the
/// awaited one; the runner adapter and the binding's address for an adopted
/// binding, or a Broca binding awaiting this plan's first send.
#[test]
fn head_residence_from_the_narrow_index_matches_the_table_read() {
    let (_scratch, store) = fixture();
    let plan = serde_json::json!({"text": "p".repeat(70_000)}).to_string();
    // (agent, residence harness, binding harness, adopted, awaited first send)
    let heads: [(&str, &str, Option<&str>, bool, Option<&str>); 6] = [
        ("head_plain", "opencode", None, false, None),
        ("head_adopted", "opencode", Some("opencode"), true, None),
        ("head_planned", "opencode", Some("opencode"), false, None),
        (
            "head_broca_awaiting",
            "broca",
            Some("broca"),
            false,
            Some("plan-head_broca_awaiting"),
        ),
        (
            "head_broca_other_send",
            "broca",
            Some("broca"),
            false,
            Some("an older plan"),
        ),
        ("head_broca_no_send", "broca", Some("broca"), false, None),
    ];
    for (agent, harness, binding, adopted, awaited) in heads {
        let session = format!("ses_{agent}");
        store
            .register_inbox_test_head(agent, harness, &session)
            .unwrap();
        let Some(binding) = binding else { continue };
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
                        model_json,plan_json,plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
                     VALUES (?1,'thalamus',?2,?3,'/project','{\"model\":\"m\"}',?4,?5,1,?6,1,1)",
                    params![agent, binding, session, plan, format!("plan-{agent}"), adopted.then_some(2)],
                )?;
                if let Some(awaited) = awaited {
                    c.execute(
                        "INSERT INTO runner_head_first_send(agent_id,awaited_identity) VALUES (?1,?2)",
                        params![agent, awaited],
                    )?;
                }
                Ok(())
            })
            .unwrap();
    }
    let indexed = crate::inbox::HEAD_RESIDENCE_SQL.as_str();
    let table_read = indexed.replace(" INDEXED BY runner_head_binding_narrow", "");
    assert_ne!(table_read, indexed);
    let rows = |sql: &str| {
        store
            .with_read(|c| {
                let mut statement = c.prepare(sql)?;
                heads
                    .iter()
                    .map(|(agent, ..)| {
                        statement.query_row([agent], |r| {
                            (0..5)
                                .map(|n| r.get::<_, rusqlite::types::Value>(n))
                                .collect::<rusqlite::Result<Vec<_>>>()
                        })
                    })
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    let from_index = rows(indexed);
    assert_eq!(from_index, rows(&table_read));
    let harnesses = from_index
        .iter()
        .map(|row| match &row[1] {
            rusqlite::types::Value::Text(harness) => harness.as_str(),
            other => panic!("harness {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        harnesses,
        [
            "opencode",
            crate::inbox::RUNNER_HEAD_ADAPTER,
            "opencode",
            crate::inbox::RUNNER_HEAD_ADAPTER,
            "broca",
            "broca"
        ]
    );
    let rusqlite::types::Value::Text(address) = &from_index[1][2] else {
        panic!("address {:?}", from_index[1][2]);
    };
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(address).unwrap(),
        serde_json::json!({
            "runner_module": "thalamus", "harness": "opencode", "session": "ses_head_adopted",
            "project_root": "/project", "plan_identity": "plan-head_adopted"
        })
    );
}

#[test]
fn catalog_use_incoming_check_seeks_the_open_incoming_index() {
    let (_scratch, store) = fixture();
    store
        .with_read(|c| {
            let details = plan(
                c,
                crate::catalog_reconcile::INCOMING_INSTALLED_SQL,
                ["agent"],
            )?;
            assert!(
                details.contains(
                    "SEARCH agent_move_incoming USING INDEX agent_move_one_incoming (agent_id=?)"
                ),
                "{details}"
            );
            assert!(!details.contains("SCAN agent_move_incoming"), "{details}");
            Ok(())
        })
        .unwrap();
}

/// The live store holds a million inbox rows and tens of thousands of work
/// items, and the unshipped-work pass asks these for every case.
#[test]
fn unshipped_work_notices_seek_every_large_table() {
    use crate::unshipped_work_notices::{
        FORGET_SQL, LAST_NOTICE_SQL, OWNER_SQL, SETTLED_COMMIT_SQL, TOLD_SQL, TOLD_TO_AGENT_SQL,
    };
    let (_scratch, store) = fixture();
    store
        .with_read(|c| {
            let told = "SEARCH unshipped_work_told USING PRIMARY KEY (agent_id=?";
            for (sql, seeks) in [
                (
                    OWNER_SQL,
                    &[
                        "SEARCH w USING INDEX sqlite_autoindex_work_items_1 (id=?)",
                        "SEARCH o USING PRIMARY KEY (kind=? AND id=?)",
                    ][..],
                ),
                (
                    SETTLED_COMMIT_SQL,
                    &[
                        "SEARCH w USING INDEX sqlite_autoindex_work_items_1 (id=?)",
                        "SEARCH c USING COVERING INDEX work_stamp_correction",
                        "SEARCH c USING INDEX work_stamp_correction_latest_idx (item_id=?)",
                        "SEARCH s USING INDEX work_settlement_saga_item_idx (item_id=?)",
                    ],
                ),
                (
                    LAST_NOTICE_SQL,
                    &["SEARCH inbox_item USING INDEX inbox_item_editions (principal=? AND delegated_source=? AND target_kind=? AND target_id=? AND replace_key=?)"],
                ),
                (TOLD_SQL, &[told]),
                (TOLD_TO_AGENT_SQL, &[told]),
                (FORGET_SQL, &[told]),
            ] {
                let nulls = vec![rusqlite::types::Null; c.prepare(sql)?.parameter_count()];
                let details = plan(c, sql, rusqlite::params_from_iter(nulls.iter()))?;
                for seek in seeks {
                    assert!(details.contains(seek), "{details}\n{sql}");
                }
                assert!(
                    !details
                        .lines()
                        .any(|line| line.starts_with("SCAN ") && line != "SCAN CONSTANT ROW"),
                    "{details}\n{sql}"
                );
                assert!(!details.contains("TEMP B-TREE"), "{details}\n{sql}");
            }
            Ok(())
        })
        .unwrap();
}
