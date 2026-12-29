use std::{fs, path::Path};

use proc_macro2::{TokenStream, TokenTree};
use rusqlite::Connection;

fn literals(tokens: TokenStream, candidate: fn(&str) -> bool, visit: &mut impl FnMut(String)) {
    for token in tokens {
        match token {
            TokenTree::Group(group) => literals(group.stream(), candidate, visit),
            TokenTree::Literal(lit) => {
                let token = lit.to_string();
                if candidate(&token) {
                    if let Ok(text) = syn::parse_str::<syn::LitStr>(&token) {
                        visit(text.value());
                    }
                }
            }
            _ => {}
        }
    }
}

fn scan(root: &Path, relative: &Path, visit: &mut impl FnMut(&Path, &str)) {
    scan_sql_literals(
        root,
        relative,
        |source| source.contains("INDEXED BY"),
        |token| token.contains("INDEXED BY") || token.contains("{}"),
        &mut |file, text| {
            if text.contains("INDEXED BY")
                || (file == Path::new("inbox/fold.rs") && text.contains("{}"))
            {
                visit(file, text);
            }
        },
    );
}

pub(crate) fn scan_sql_literals(
    root: &Path,
    relative: &Path,
    candidate_file: fn(&str) -> bool,
    candidate_literal: fn(&str) -> bool,
    visit: &mut impl FnMut(&Path, &str),
) {
    for entry in fs::read_dir(root.join(relative)).unwrap() {
        let entry = entry.unwrap();
        let file = relative.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            scan_sql_literals(root, &file, candidate_file, candidate_literal, visit);
            continue;
        }
        let path = root.join(&file);
        let extension = path.extension().and_then(|ext| ext.to_str());
        if !matches!(extension, Some("rs" | "sql")) {
            continue;
        }
        let source = fs::read_to_string(&path).unwrap();
        if !candidate_file(&source) {
            continue;
        }
        if extension == Some("rs") {
            literals(source.parse().unwrap(), candidate_literal, &mut |text| {
                visit(&file, &text)
            });
        } else {
            visit(&file, &source);
        }
    }
}

fn plan(
    conn: &Connection,
    source: &Path,
    sql: &str,
    expected: &[&[&str]],
    errors: &mut Vec<String>,
) {
    let explain = || -> rusqlite::Result<()> {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let binds = vec![rusqlite::types::Null; stmt.parameter_count()];
        let steps = stmt
            .query_map(rusqlite::params_from_iter(binds), |row| {
                row.get::<_, String>(3)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(!steps.is_empty(), "empty query plan for {sql}");
        for &sequence in expected {
            assert!(
                steps.windows(sequence.len()).any(|window| window
                    .iter()
                    .zip(sequence)
                    .all(|(step, &seek)| step.contains(seek))),
                "missing plan sequence {sequence:?}: {steps:#?}\n{sql}"
            );
        }
        if source == Path::new("user_notice/push.rs") {
            let receipt_steps: Vec<_> = steps
                .iter()
                .filter(|step| step.contains("ask_push_delivery_by_key"))
                .collect();
            let expected_lookups = if sql.starts_with("SELECT EXISTS") {
                1
            } else {
                2
            };
            assert_eq!(receipt_steps.len(), expected_lookups, "{sql}: {steps:?}");
            assert!(
                receipt_steps.iter().all(|step| step.starts_with("SEARCH ")
                    && step.ends_with("(ask_id=? AND delivery_key=?)")),
                "receipt lookups must seek both keys: {steps:?}"
            );
        }
        if source == Path::new("stranded_execution_candidates.sql") {
            assert!(steps.iter().any(|step| step.contains(
                "SEARCH tf USING COVERING INDEX manager_task_stranded_repair_source_idx (<expr>>?)"
            )), "the task-source range must not scan historical tasks or read their payloads: {steps:?}");
            assert!(
                steps
                    .iter()
                    .any(|step| step.starts_with("MATERIALIZE candidates")),
                "the state filter must run before the item and detail joins: {steps:?}"
            );
        }
        if source == Path::new("persona_flow_binding.rs") {
            assert!(
                steps
                    .iter()
                    .all(|step| !step.contains("AUTOMATIC") && !step.contains("MATERIALIZE agent")),
                "unexpected identity plan: {steps:?}"
            );
        }
        if source == Path::new("retention_prune/raw_attempt_candidates.sql") {
            assert!(
                steps.first().is_some_and(|step| step.contains(
                    "SEARCH t USING INDEX sqlite_autoindex_consult_terminal_tombstone_1 (consult_id>?)"
                )),
                "the cursor must seek tombstones before probing attempts: {steps:?}"
            );
            assert!(
                steps.iter().all(|step| !step.contains("TEMP B-TREE")),
                "the tombstone seek must supply consult ID order: {steps:?}"
            );
            let at = |wanted: &str| steps.iter().position(|step| step.contains(wanted)).unwrap();
            let consult = at("SEARCH c USING INDEX sqlite_autoindex_consult_1");
            assert!(
                at("SEARCH a USING COVERING INDEX") < consult && at("SEARCH successor") < consult,
                "the large consult row must be read after the two index probes: {steps:?}"
            );
        }
        Ok(())
    };
    if let Err(err) = explain() {
        errors.push(format!("{}: {err}\n{sql}", source.display()));
    }
}

#[test]
fn persona_flow_bindings_due_cover_plan() {
    let scratch = crate::ScratchDir::new("persona-flow-due-plan");
    let store = crate::open_cut_migrated_for_tests(&crate::dev_descriptor(
        "persona-flow-due-plan",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    store.with_read(|conn| {
        let mut errors = Vec::new();
        plan(conn, Path::new("persona_flow_binding.rs"), crate::persona_flow_binding::COVERED_DUE_SQL,
            &[&["SEARCH a USING COVERING INDEX replica_agent_list_cover (agent_id=?) LEFT-JOIN"],
              &["SCAN a USING COVERING INDEX replica_agent_list_cover"]], &mut errors);
        assert!(errors.is_empty(), "{errors:?}");
        Ok(())
    }).unwrap();
}

#[test]
fn live_agent_by_session_uses_residence_session_index() {
    let scratch = crate::ScratchDir::new("live-agent-by-session-plan");
    let store = crate::open_cut_migrated_for_tests(&crate::dev_descriptor(
        "live-agent-by-session-plan",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_read(|conn| {
            let mut errors = Vec::new();
            plan(
                conn,
                Path::new("agent_registry.rs"),
                crate::agent_registry::resolve_live_agent_by_session_sql(true),
                &[
                    &["SEARCH d USING INDEX agent_residence_session (residence_harness=? AND <expr>=?)"],
                ],
                &mut errors,
            );
            assert!(errors.is_empty(), "{errors:?}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn announcement_backfill_plans_only_walk_pending_indexes() {
    use crate::bus_outbox::BACKFILL_ROOM_SQL;

    let scratch = crate::ScratchDir::new("announcement-backfill-plans");
    let store = crate::open_cut_migrated_for_tests(&crate::dev_descriptor(
        "announcement-backfill-plans",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_read(|conn| {
            let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {BACKFILL_ROOM_SQL}"))?;
            let steps = stmt
                .query_map([0_i64], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                steps
                    .iter()
                    .any(|step| step == "SCAN i USING INDEX inbox_item_pending_targets"),
                "{steps:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn unsettled_execution_lists_walk_only_open_executions() {
    // Without the named index, SQLite walked the adoption-owner index, which
    // keeps every settled execution, so each list read grew with history.
    let scratch = crate::ScratchDir::new("unsettled-execution-plans");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "unsettled-execution-plans",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_read(|conn| {
            let variants = crate::work_graph::unsettled_executions_sql_variants();
            assert_eq!(variants.len(), 19);
            for (variant, sql) in variants.into_iter().enumerate() {
                let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let binds = vec![rusqlite::types::Null; stmt.parameter_count()];
                let steps = stmt
                    .query_map(rusqlite::params_from_iter(binds), |row| {
                        row.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    steps
                        .iter()
                        .any(|step| step
                            .contains(" x USING INDEX work_item_executions_reviewable_idx")),
                    "{steps:#?}\n{sql}"
                );
                if variant == 16 {
                    assert!(
                        steps.iter().any(|step| {
                            step.contains(
                        "SEARCH x USING INDEX work_item_executions_reviewable_idx (work_item_id=?)"
                    )
                        }),
                        "{steps:#?}\n{sql}"
                    );
                }
                assert!(
                    !steps
                        .iter()
                        .any(|step| step.contains("work_item_executions_background_owner_unique")),
                    "{steps:#?}\n{sql}"
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn worktree_reclaim_path_owners_scan_reads_only_the_path_index() {
    let scratch = crate::ScratchDir::new("worktree-owner-plan");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "worktree-owner-plan",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_read(|conn| {
            let sql = crate::AlfonsoCoreStore::WORKTREE_RECLAIM_PATH_OWNERS_SQL;
            let index = "manager_task_worktree_owned_paths_idx";
            let steps = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map([], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(steps.len(), 1, "unexpected steps: {steps:?}");
            assert!(steps[0].contains(index), "{steps:?}");

            // SQLite may open a table cursor for an expression index even when all reads use the index.
            let index_root: i64 = conn.query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name = ?1",
                [index],
                |row| row.get(0),
            )?;
            let ops = conn
                .prepare(&format!("EXPLAIN {sql}"))?
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let (_, index_cursor, _) = ops
                .iter()
                .find(|(op, _, root)| op == "OpenRead" && *root == index_root)
                .expect("an open cursor for the path index");
            assert!(
                ops.iter().all(|(op, cursor, _)| {
                    !matches!(op.as_str(), "Column" | "Rowid") || cursor == index_cursor
                }),
                "scan reads outside the path index: {ops:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn full_migration_chain_supports_forced_indexes_and_result_sweep() {
    let scratch = crate::ScratchDir::new("forced-index-plans");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "forced-index-plans",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO inbox_item(
        item_id,principal,delegated_source,target_kind,target_id,family,
        idempotency_key,notice_json,attention,deliver_after_ms,created_at_ms,
        state,terminal_at_ms,result_source_stub_json,result_notice_stub_json)
        VALUES('swept','core','worker_completion','head','agent_test','worker_completion',
        'key','{}','wake',0,0,'delivered_remote',1,'{}','{}');",
            )
        })
        .unwrap();
    assert_eq!(
        store
            .sweep_relay_results(1 + crate::relay_record::RELAY_RESULT_REPLAY_WINDOW_MS)
            .unwrap(),
        1
    );
    // A few production queries only use their forced indexes after the
    // background index builders have published readiness.
    store.prepare_consult_snapshot_indexes().unwrap();
    store.prepare_archive_payload_indexes().unwrap();
    store.prepare_inbox_delivery_retention_indexes().unwrap();
    store.prepare_room_unread_index().unwrap();
    store.prepare_sidekick_journal_retention_indexes().unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    store
        .with_read(|conn| {
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
            let listable_seek = "INDEX inbox_item_listable_target_idx (target_kind=? AND target_id=?)";
            let pinned: [(&str, &str, &[&[&str]]); 27] = [
                (
                    "ask/projection.rs", "SELECT MIN(delivered_at) FROM (",
                    &[
                        &["SEARCH i USING INDEX inbox_item_source_key (<expr>=?)"],
                        &["SEARCH e USING INDEX effect_intent_target_type_status_idx (target_session=?)"],
                    ],
                ),
                (
                    "fed_handoff.rs", "WITH candidates AS MATERIALIZED (",
                    &[
                        &["SEARCH i USING INDEX inbox_item_pending_targets (target_kind=? AND target_id=? AND rowid>?)"],
                        &["SEARCH i USING INTEGER PRIMARY KEY (rowid=?)"],
                    ],
                ),
                (
                    "agent_move/membership.rs", "SELECT source_json FROM inbox_item",
                    &[&["SCAN inbox_item USING INDEX inbox_item_files_idx"]],
                ),
                (
                    "routing_wait.rs", "SELECT c.consult_id, COALESCE(o.agent_id, po.agent_id),",
                    &[&["SEARCH c USING INDEX consult_routing_retry (routing_retry_at>?)"]],
                ),
                (
                    "entorhinal_session_sync.rs", "SELECT sync.background_task_id FROM entorhinal_session_sync sync",
                    &[&["SEARCH sync USING INDEX entorhinal_session_sync_open_end (op=?)", "CORRELATED SCALAR SUBQUERY", "SEARCH runner USING COVERING INDEX manager_task_entorhinal_candidates_idx"]],
                ),
                (
                    "diagnostics.rs", crate::diagnostics::SETTLED_WORK_SQL.trim(),
                    &[&["SEARCH c USING COVERING INDEX campaign_settled_work_cover (campaign_id=?)"]],
                ),
                (
                    "diagnostics.rs", crate::diagnostics::CORRECTED_SETTLED_WORK_SQL.trim(),
                    &[&["SEARCH c USING COVERING INDEX campaign_settled_work_cover (campaign_id=?)"]],
                ),
                (
                    "work_graph.rs",
                    crate::work_graph::BOARD_SUMMARY_WORK_SQL.trim(),
                    &[
                        &["SEARCH work_item_executions USING INDEX board_version_unsettled_directory_idx (origin_directory=?)"],
                        &[
                            "SCAN scoped",
                            "SEARCH x USING INDEX work_item_executions_reviewable_idx (work_item_id=?)",
                            "SEARCH wi USING INDEX sqlite_autoindex_work_items_1 (id=?)",
                        ],
                    ],
                ),
                (
                    "effects.rs",
                    "DELETE FROM effect_intent ",
                    &[&["SEARCH effect_intent USING INDEX effect_intent_prunable_settled_idx (settled_at>? AND settled_at<?)"]],
                ),
                (
                    "foreign_keys/background.rs",
                    "SELECT 'inbox_attempt',",
                    &[&["SEARCH c USING COVERING INDEX inbox_attempt_release (release_id>?)"],
                      &["SEARCH p USING COVERING INDEX sqlite_autoindex_inbox_release_1 (release_id=?)"]],
                ),
                (
                    "consult/late_verdict_sql.rs",
                    "SELECT attempt_id, consult_id, phase, round",
                    &[&["USING INDEX idx_llm_attempt_late_verdict_eligible"]],
                ),
                (
                    "consult/late_verdict_sql.rs",
                    "SELECT MIN(due) FROM (",
                    &[&["USING INDEX idx_llm_attempt_late_verdict_eligible"]],
                ),
                ("user_notice/push.rs", "SELECT EXISTS", &[]),
                ("user_notice/push.rs", "SELECT 'notice-'", &[]),
                (
                    "inbox/adopt_a.rs", "SELECT EXISTS(SELECT 1 FROM inbox_item i\n",
                    &[&["SEARCH i USING COVERING INDEX inbox_item_undelivered_state_idx (state=? AND target_kind=?)"]],
                ),
                (
                    "inbox/read.rs", "SELECT item_id FROM inbox_item ",
                    &[&[listable_seek, "UNION ALL", listable_seek]],
                ),
                (
                    "inbox/unconfirmed.rs", "SELECT i.item_id FROM inbox_item i",
                    &[&["SEARCH i USING INDEX inbox_item_undelivered_state_idx (state=?)"]],
                ),
                (
                    "inbox/unconfirmed.rs", "SELECT DISTINCT a.attempt_id\n    FROM inbox_item i",
                    &[&["SEARCH i USING COVERING INDEX inbox_item_undelivered_state_idx (state=? AND target_kind=?)"]],
                ),
                (
                    "inbox/unconfirmed.rs", "SELECT DISTINCT a.attempt_id FROM inbox_item i",
                    &[&["SEARCH i USING INDEX inbox_item_undelivered_state_idx (state=? AND target_kind=?)"]],
                ),
                (
                    "inbox/scan.rs", "SELECT MIN(at) FROM (",
                    &[&["SEARCH i USING COVERING INDEX inbox_item_undelivered_state_idx (state=?)"]],
                ),
                (
                    "inbox/scan.rs", "SELECT EXISTS(SELECT 1 FROM inbox_attempt WHERE phase IN ('claimed','ready')",
                    &[&["SEARCH i USING COVERING INDEX inbox_item_undelivered_state_idx (state=?)"]],
                ),
                (
                    "retention_prune.rs", "WITH diagnostics AS MATERIALIZED",
                    &[&["MATERIALIZE diagnostics", "CO-ROUTINE x", "SCAN llm_attempt USING COVERING INDEX idx_llm_attempt_consult_created"],
                      &["SEARCH a USING INDEX llm_attempt_consult_session_idx (consult_id=?)"]],
                ),
                (
                    "retention_prune.rs", "SELECT rowid FROM codemode_run_scope",
                    &[&["INDEX codemode_run_scope_catalog_retention_idx (expires_at_ms<?)"]],
                ),
                (
                    "retention_prune/raw_attempt_candidates.sql", "SELECT t.consult_id,",
                    &[&["SEARCH referenced USING INDEX llm_attempt_consult_session_idx (consult_id=?)",
                        "SEARCH send USING COVERING INDEX sqlite_autoindex_campaign_fanout_send_2 (attempt_id=?)"],
                      &["SEARCH a USING COVERING INDEX llm_attempt_consult_session_idx (consult_id=?)"]],
                ),
                (
                    "runner_head_typed/journal.rs", "SELECT MAX(generation),COUNT(*)",
                    &[&["USING COVERING INDEX runner_head_journal_pending (agent_id=? AND generation>?)"]],
                ),
                (
                    "runner_head_typed/journal.rs", "SELECT MAX(j.generation),COUNT(*)",
                    &[&["USING COVERING INDEX runner_head_journal_pending (agent_id=? AND generation>?)"]],
                ),
                (
                    "runner_head_typed/pending.rs", "SELECT s.agent_id FROM runner_head_state s",
                    &[&["USING COVERING INDEX runner_head_journal_pending (agent_id=? AND generation>?)"]],
                ),
            ];
            let mut seen = vec![false; pinned.len()];
            let mut errors = Vec::new();
            let mut count = 0;
            scan(&root, Path::new(""), &mut |source, sql| {
                let start = sql.trim_start();
                let first = start.split_whitespace().next().unwrap_or_default();
                if !matches!(
                    first,
                    "SELECT"
                        | "WITH"
                        | "UPDATE"
                        | "DELETE"
                        | "INSERT"
                        | "REPLACE"
                        | "FROM"
                        | "INDEXED"
                ) {
                    return;
                }
                for rendered in variants(conn, source, sql) {
                    // The development migration chain lacks agent_residence.
                    // live_agent_by_session_uses_residence_session_index plans
                    // this lookup on the release schema that creates the table.
                    if source == Path::new("agent_registry.rs")
                        && rendered == crate::agent_registry::resolve_live_agent_by_session_sql(true)
                    {
                        continue;
                    }
                    count += 1;
                    let expected = pinned
                        .iter()
                        .enumerate()
                        .find(|(_, (file, prefix, _))| source == Path::new(file) && rendered.starts_with(prefix))
                        .map_or(&[] as &[&[&str]], |(index, (_, _, steps))| {
                            seen[index] = true;
                            *steps
                        });
                    plan(conn, source, &rendered, expected, &mut errors);
                }
            });
            plan(
                conn,
                Path::new("consult.rs"),
                &crate::consult::overdue_canceling_attempts_sql(),
                &[],
                &mut errors,
            );
            plan(
                conn,
                Path::new("awaited_work/sidekick.rs"),
                crate::AlfonsoCoreStore::SIDEKICK_MOVE_FENCE_SQL,
                &[&["SCAN agent_move_freeze", "SCALAR SUBQUERY", "CO-ROUTINE session_owner"]],
                &mut errors,
            );
            plan(
                conn,
                Path::new("replaced_executions.rs"),
                crate::replaced_executions::replaced_executions_sql(Some("item")),
                &[&[
                    "SEARCH w USING INDEX sqlite_autoindex_work_items_1 (id=?)",
                    "SEARCH x USING INDEX board_version_latest_execution_idx (work_item_id=?)",
                ]],
                &mut errors,
            );
            pin_ask_answer_plans(conn, &mut errors);
            pin_inbox_read_ownership_plans(conn, &mut errors);
            pin_recovery_retention_plans(conn, &mut errors);
            plan(
                conn,
                Path::new("retention_prune.rs"),
                &crate::retention_prune::consult_evidence_candidates_sql(),
                      &[&["CO-ROUTINE x", "SCAN consult_evidence USING COVERING INDEX"],
                        &["SCAN x"],
                        &["SEARCH c USING COVERING INDEX consult_retention_proof_idx (consult_id=?)"],
                        &["SEARCH successor USING COVERING INDEX idx_campaign_refired_from (refired_from=?)"]],
                &mut errors,
            );
            plan(conn, Path::new("consult_usage.rs"), crate::consult_usage::BACKFILL_COMPLETE_SQL,
                &[&["SEARCH consult_usage_backfill USING INTEGER PRIMARY KEY (rowid=?)"]], &mut errors);
            assert!(seen.iter().all(|&found| found), "missing pinned query: {seen:?}");
            assert!(count >= 100, "only {count} forced-index plans found");
            eprintln!("checked {count} forced-index query plans");
            assert!(
                errors.is_empty(),
                "{} failing plans:\n{}",
                errors.len(),
                errors.join("\n\n")
            );
            Ok(())
        })
        .unwrap();
}

fn pin_inbox_read_ownership_plans(conn: &Connection, errors: &mut Vec<String>) {
    use crate::inbox;

    let owned = inbox::owned_by_reader();
    let queries = [
        inbox::reads_task_sql().to_owned(),
        format!("SELECT EXISTS(SELECT 1 FROM inbox_item WHERE item_id=?1 AND {owned})"),
        format!(
            "UPDATE inbox_item SET read_at_ms=COALESCE(read_at_ms,?3) WHERE item_id=?1 AND {owned}"
        ),
    ];
    for sql in queries {
        plan(
            conn,
            Path::new("inbox/read.rs"),
            &sql,
            &[
                &["SEARCH w USING INDEX session_scope_task_idx (task_id=?)"],
                &["SEARCH t USING INDEX sqlite_autoindex_manager_task_1 (background_task_id=?)"],
                &["SEARCH s USING COVERING INDEX session_scope_task_idx (task_id=?)"],
            ],
            errors,
        );
    }
}

fn pin_ask_answer_plans(conn: &Connection, errors: &mut Vec<String>) {
    use crate::{ask, inbox, worker_pause};

    let delivery_range =
        &["SEARCH ask_requests USING INDEX idx_ask_delivery_candidates (answered_at>?)"];
    let pause_lookup =
        &["SEARCH p USING INDEX sqlite_autoindex_manager_task_pause_1 (background_task_id=?)"];
    let queries: [(&str, &str, &[&[&str]]); 6] = [
        ("ask.rs", ask::ANSWERED_FOR_OWNER_SQL, &[delivery_range]),
        ("ask.rs", ask::ANSWERED_UNCONSUMED_SQL, &[delivery_range]),
        (
            "ask.rs",
            ask::ANSWERED_FOR_RECIPIENT_SQL,
            &[delivery_range, pause_lookup],
        ),
        (
            "ask.rs",
            ask::PARENT_DELIVERY_PAGE_SQL,
            &[
                &["INDEX ask_parent_answer_revival_candidates_idx (answered_at>?)"],
                pause_lookup,
            ],
        ),
        (
            "worker_pause.rs",
            worker_pause::PAUSED_TASK_ANSWER_IDS_SQL,
            &[&["SEARCH ask_requests USING INDEX ask_requests_task_history_idx (task_id=?)"]],
        ),
        (
            "inbox/adopt_b.rs",
            inbox::adopt_b::ASK_TOOL_ANSWER_OWNED_SQL,
            &[&["SEARCH i USING INDEX inbox_item_source_key (<expr>=?)"]],
        ),
    ];
    for (source, sql, expected) in queries {
        plan(conn, Path::new(source), sql, expected, errors);
    }
}

fn pin_recovery_retention_plans(conn: &Connection, errors: &mut Vec<String>) {
    use crate::{agent_details, attribution, diagnostics, observe, retention_prune};

    let running_range = &["INDEX observe_runs_stale_running_idx (started_at_ms<?)"];
    let queries: [(&str, &str, &[&[&str]]); 7] = [
        (
            "retention_prune.rs",
            retention_prune::TERMINAL_PAYLOAD_AGING_CANDIDATES_SQL,
            &[&["SEARCH a USING INDEX idx_llm_attempt_pending_payload_aging (created_at<?)"]],
        ),
        (
            "diagnostics.rs",
            diagnostics::CORRECTED_SETTLED_WORK_SQL,
            &[
                &["SEARCH s USING INDEX work_settlement_saga_settled_time_idx (created_at>?"],
                &["work_stamp_correction_latest_idx (item_id=?)"],
            ],
        ),
        (
            "agent_details.rs",
            agent_details::LOSE_RUNNING_SIDEKICKS_SQL,
            &[&["INDEX ownership_live_sidekicks (status=?)"]],
        ),
        (
            "attribution.rs",
            attribution::RECORDED_RUN_KEYS_SQL,
            &[&["INDEX attribution_fact_subject (subject_key=?)"]],
        ),
        (
            "observe.rs",
            observe::HAS_PRUNABLE_FINISHED_RUNS_SQL,
            &[&["INDEX observe_runs_retention_idx (finished_at_ms>? AND finished_at_ms<?)"]],
        ),
        (
            "observe.rs",
            observe::HAS_PRUNABLE_RUNNING_RUNS_SQL,
            &[running_range],
        ),
        (
            "observe.rs",
            observe::PRUNE_STALE_RUNNING_OBSERVE_RUNS_SQL,
            &[running_range],
        ),
    ];
    for (source, sql, expected) in queries {
        plan(conn, Path::new(source), sql, expected, errors);
    }
}

pub(crate) fn variants(conn: &Connection, file: &Path, sql: &str) -> Vec<String> {
    use crate::{ask::list, content_lists, inbox, provisional_identity::ProvisionalIdentityRole};
    let file = file
        .to_str()
        .unwrap()
        .replace(std::path::MAIN_SEPARATOR, "/");
    let sql = sql.trim();
    let one = |sql| vec![sql];
    match file.as_str() {
        "entorhinal_session_sync.rs" if sql.starts_with("SELECT sync.background_task_id FROM entorhinal_session_sync sync") => one(crate::entorhinal_session_sync::orphan_end_candidates_sql()),
        "entorhinal_session_sync.rs" if sql.starts_with("WITH selected AS MATERIALIZED") && sql.contains("INDEXED BY entorhinal_session_sync_open_end") => one(crate::entorhinal_session_sync::end_candidates_sql()),
        "agent_registry.rs" if sql.starts_with("SELECT d.agent_id FROM agent_residence d ") && sql.contains("{harnesses}") => one(crate::agent_registry::resolve_live_agent_by_session_sql(true).to_owned()),
        "agent_details_owned_candidates.sql" => vec![
            concat!(include_str!("agent_details_owned_candidates.sql"), include_str!("agent_details_work_states.sql"), include_str!("agent_details_active_counts.sql")).into(),
            concat!(include_str!("agent_details_owned_candidates.sql"), include_str!("agent_details_work_states.sql"), include_str!("agent_details_running_counts.sql")).into(),
            concat!(include_str!("agent_details_owned_candidates.sql"), include_str!("agent_details_owned_work.sql"), include_str!("agent_details_running_page.sql")).into(),
        ],
        "routing_launch_wait_candidates.sql" => [crate::agent_details::WAITING_COUNTS_SQL, crate::agent_details::WAITING_PAGE_SQL, crate::user_notice::system::quota_wait::PAID_LAUNCH_WAIT_SQL].map(str::to_owned).to_vec(),
        "agent_details_paused_candidates.sql" => [crate::agent_details::PAUSED_COUNTS_SQL, crate::agent_details::PAUSED_PAGE_SQL].map(str::to_owned).to_vec(),
        "work_list.sql" => crate::work_list::forced_index_plan_sql(sql).to_vec(),
        "work_waiting.sql" => one(format!("WITH review_owner(agent_id) AS (VALUES (?1)), waiting AS ({sql}) SELECT * FROM waiting")),
        "ask/list.rs" if sql.contains("{index}") => [list::AskListScope::User { session: "probe" }, list::AskListScope::Session { session: "probe", is_head: false }, list::AskListScope::Session { session: "probe", is_head: true }, list::AskListScope::HeadUser { session: "probe", agent: "agent-probe" }].into_iter().flat_map(|scope| ["open", "answered", "all"].map(|state| list::selection(scope, state))).chain(list::earlier_sessions_queries()).collect(),
        "board_versions.rs" if sql.contains("{index}") => [
            ("from_session_id", "board_version_pm_from_idx"),
            ("to_session_id", "board_version_pm_to_idx"),
            ("sender_agent_id", "board_version_pm_sender_idx"),
            ("recipient_agent_id", "board_version_pm_recipient_idx"),
        ].map(|(col, idx)| crate::board_versions::peer_sql(col, idx)).to_vec(),
        "board_versions.rs" if sql.starts_with("WITH RECURSIVE visible AS MATERIALIZED ({})") => {
            one(crate::board_versions::WORK_SQL.clone())
        },
        // These two are joined from literals around the mark of a message that a restore ended:
        // plan the whole statement once, from its first literal.
        "bus_peer.rs" if sql.starts_with("UPDATE bus_outbox SET published_at=NULL") => one(crate::bus_peer::REANNOUNCE_EXPIRED_PEER_SQL.to_owned()),
        // Joined from literals around `unfiled_peer!()`: plan it whole, from its first literal.
        "inbox/peer_repair.rs" if sql.contains("INDEXED BY idx_agent_delivery_recovery") => one(inbox::peer_repair::UNFILED_SQL.to_owned()),
        "peer_messages.rs" if sql.contains("INDEXED BY peer_messages_settled_retention_idx") => one(crate::peer_messages::PRUNE_SETTLED_PEER_MESSAGES_SQL.to_owned()),
        "restored/workers.rs" if sql.contains("{LIVE_TASK}") => one(sql.replace("{LIVE_TASK}", crate::restored::LIVE_TASK)),
        "restored/accepted_before/carry/queries.rs" if sql.contains("{sent}") || sql.contains("{SEND_STARTED}") => {
            if sql.starts_with("WITH sent_attempt") { vec![] } else { one(crate::restored::accepted_before::plan_variant(sql)) }
        }
        "bus_outbox.rs" if sql.contains("{COLUMNS}") => one(crate::bus_outbox::pending_family_sql()),
        "closed_execution_reclaim.rs" if sql.contains("{CLOSED_OLDER}") => one(crate::closed_execution_reclaim::closed_older_reclaim_sql()),
        "reply_receipt_retention.rs" if sql.contains("{table}") => crate::reply_receipt_retention::candidate_sqls(),
        // The candidate query is joined from literals around `receipt_spent!()`: render it whole once,
        // from its first literal; the second literal is part of the same statement.
        "room_hub/request_retention.rs" if sql.contains("room_hub_request_finished_at") => {
            if sql.starts_with("SELECT") { one(crate::room_hub::request_retention::CANDIDATES_SQL.to_owned()) } else { vec![] }
        }
        // `with_post_authors!` joins its author walk to each query: plan the two whole
        // statements once, from the walk's literal; the query literals are their tails.
        "rooms/hub_apply.rs" if sql.starts_with("WITH RECURSIVE authors AS") => {
            [crate::rooms::hub_apply::CHANNEL_POST_HISTORY_SQL, crate::rooms::hub_apply::DRIVER_EVENTS_SQL].map(str::to_owned).to_vec()
        }
        "rooms/hub_apply.rs" if sql.starts_with(", post_seqs") || sql.contains("FROM authors a CROSS JOIN") => vec![],
        "consult.rs" if sql.contains("llm_attempt_parent_cancel_idx") => one(format!("{} {sql}", crate::consult::SELECT_ATTEMPT_LEAN)),
        "consult/parent_stop.rs" if sql.contains("INDEXED BY") => one(format!("{} {sql}", crate::consult::SELECT_ATTEMPT_LEAN)),
        "consult.rs" if sql == crate::consult::SELECT_SNAPSHOT_ATTEMPTS => [crate::consult::SNAPSHOT_ATTEMPTS_SUFFIX, crate::consult::DRIVE_SNAPSHOT_ATTEMPTS_SUFFIX].map(|suffix| format!("{sql} {suffix}")).to_vec(),
        "consult/late_verdict_sql.rs" => crate::consult::late_verdict_sql::forced_index_plans(),
        "consult/list.rs" => [false, true].map(crate::consult::list::page_sql).to_vec(),
        "content_lists.rs" if sql.contains("{columns}") => {
            let mut variants = Vec::new();
            for artifact in [false, true] {
                for cursor in [false, true] {
                    for flags in 0..16 {
                        variants.push(content_lists::page_sql(artifact, &content_lists::ContentListFilter {
                            workspace_id: (flags & 1 != 0).then(|| "workspace".into()),
                            project_id: (flags & 2 != 0).then(|| "project".into()),
                            agent_id: (flags & 4 != 0).then(|| "agent".into()),
                        }, cursor, flags & 8 != 0));
                    }
                }
            }
            variants
        }
        "delivery_scope_retention.rs" if sql.starts_with("FROM agent_delivery ") => {
            crate::delivery_scope_retention::DELIVERY_PAGE.map(str::to_owned).to_vec()
        }
        "delivery_scope_retention.rs" if sql.starts_with("FROM session_scope ") => {
            crate::delivery_scope_retention::SCOPE_PAGE.into_iter()
                .chain([crate::delivery_scope_retention::SCOPE_CAN_DELETE])
                .map(str::to_owned).collect()
        }
        "effects.rs" if sql.contains("{DUE_QUIET_HELD_INDEX}") => one(format!("{} INDEXED BY {} WHERE {} ORDER BY next_reconcile_at ASC LIMIT ?2", crate::effects::SELECT_INTENT, crate::effects::DUE_QUIET_HELD_INDEX, crate::effects::DUE_QUIET_HELD_CLAUSE)),
        "effects.rs" if sql.contains("{UNDELIVERED_WAKE_PREDICATE}") => one(sql.replace("{UNDELIVERED_WAKE_PREDICATE}", crate::effects::UNDELIVERED_WAKE_PREDICATE)),
        "foreign_keys/background.rs" if sql.contains("INDEXED BY {}") => crate::foreign_keys::covered_probe_plan_sql(conn),
        "folder_change/rewrite/seek.rs" if sql.contains("INDEXED BY {}") => crate::folder_change::forced_index_plan_sql(),
        "manager/slot_prompt.rs" if sql.trim_start().starts_with("FROM manager_task ") => one(format!("SELECT * {sql}")),
        "inbox/adopt_a.rs" if sql.starts_with("FROM inbox_item ") && sql.contains("inbox_worktree_overflow_notice_idx") => vec![
            format!("SELECT EXISTS(SELECT 1 {sql})"),
            format!("SELECT item_id {sql} ORDER BY insert_seq DESC LIMIT 1"),
            format!("SELECT item_id {sql} ORDER BY insert_seq LIMIT 1"),
        ],
        "inbox/read.rs" if sql.starts_with("SELECT item_id FROM inbox_item ") && sql.contains("{listable}") => one(inbox::inbox_listable_items_sql().to_owned()),
        "inbox/adopt_b.rs" if sql.contains("{RETIRE_ANSWER_PREDICATE}") => one(sql.replace("{RETIRE_ANSWER_PREDICATE}", inbox::adopt_b::RETIRE_ANSWER_PREDICATE).replace("{RETIRE_ANSWER_BATCH}", "200")),
        "inbox/adopt_b.rs" if sql == "INDEXED BY ask_requests_inbox_open" => one(inbox::adopt_b::retire_answer_update_sql(false)),
        "inbox/claim.rs" if sql.contains("{RUNNER_HEAD_ADAPTER}") => one(inbox::claim::HEAD_RESIDENCE_SQL.clone()),
        "inbox/delivery_retention.rs" if sql.contains("{SENT_UNPINNED}") => one(inbox::delivery_retention::sent_copy_candidate_sql()),
        "inbox/delivery_retention/items.rs" if sql.contains("{FINISHED}") && sql.contains("{unpinned}") => one(inbox::delivery_retention::finished_item_candidate_sql()),
        "inbox/fold.rs" if sql.starts_with("FROM ") => vec![], // free_post_query supplies the FROM clause for the SELECT templates.
        "inbox/fold.rs" if sql.contains(" {}") => {
            let rendered = sql.replacen("{}", &inbox::fold::free_post_query(), 1).replace("{{}}", "{}");
            if rendered.contains("{order}") {
                ["ASC", "DESC"].map(|order| rendered.replace("{order}", order)).to_vec()
            } else { one(rendered) }
        }
        "inbox/fold.rs" if !sql.contains("INDEXED BY") => vec![],
        "manager/attempt_finalization.rs" if sql.contains("CASE WHEN {}") => one(crate::manager::attempt_finalization::OLD_PAGE.clone()),
        "provisional_identity.rs" if sql.contains("{table}") => ProvisionalIdentityRole::ALL.map(ProvisionalIdentityRole::load_sql).to_vec(),
        "relay_record/late_results.rs" if sql.starts_with("INDEXED BY") => one(format!("{} {sql}", crate::relay_record::SELECT)),
        "role_good_revision_retention.rs" if sql.starts_with("FROM role_newest_good ") => {
            one(crate::role_good_revision_retention::POINTER_PAGE.to_owned())
        }
        "retention_prune.rs" if sql.contains("idx_{table}_retention") => [
            ("synthesis_result", "consult_id"), ("evidence_staging", "consult_id"),
            ("member_verdict", "consult_id"), ("spec_round", "campaign_id"),
        ].into_iter().map(|(table, parent)| {
            let (warning, select) = crate::retention_prune::child_retention_queries(table, parent, "created_at");
            if sql.contains("{eligible}") { select } else { warning }
        }).collect(),
        "session_scope.rs" if sql.contains("{keeps}") => [None, Some(crate::session_scope::IdleExpiry { now: 0, window_ms: 0 })].map(crate::session_scope::reconcile_task_candidates_sql).to_vec(),
        "task_read.rs" if sql.starts_with("WITH task AS") && sql.contains("t.{}=+?1") => {
            use crate::task_read::TaskReadKey;
            [TaskReadKey::Id(""), TaskReadKey::Session("")].map(|key| key.revision_sql().to_owned()).to_vec()
        },
        "task_run_heartbeat.rs" if sql.starts_with("FROM manager_task t JOIN manager_task_run_observation") => [
            crate::task_run_heartbeat::TASK_RUN_STATE_BY_SESSION_SQL,
            crate::task_run_heartbeat::TASK_RUN_PROJECTION_BY_SESSION_SQL,
        ].map(str::to_owned).to_vec(),
        "wake_delivery.rs" if sql.contains("room_hand_obligation_pending") && sql.starts_with("FROM ") => vec![format!("SELECT * {}", sql.replace("{filter}", "")), format!("SELECT * {}", sql.replace("{filter}", " AND room_id=?1"))],
        "work_graph/board_summary.rs" if sql.contains("{UNSETTLED_EXECUTION_PREDICATE}") => one(crate::work_graph::board_work_summary_sql()),
        "work_graph.rs" if sql.contains("{READY_PREDICATE}") => one(sql.replace("{READY_PREDICATE}", crate::work_graph::READY_PREDICATE)),
        // The campaign view's scope CTE is a prefix every view query extends.
        "work_graph.rs" if sql.starts_with("WITH RECURSIVE attached(id) AS (") => one(format!("{sql} SELECT id FROM attached")),
        "work_unsettled_executions.sql" => crate::work_graph::unsettled_executions_sql_variants(),
        // `agent_residence` exists only after the identity cut, which this dev chain doesn't run;
        // `rooms/board_agent_read/cover_tests.rs` pins this plan on a cut schema.
        "residence_session.rs" if sql.contains("FROM agent_residence") => vec![],
        // The dev chain has no identity replica. `board_identity_cover_uses_covering_seeks_for_points_sessions_and_roster`
        // pins the covered roster plan on a cut schema.
        "rooms/board_agent_read.rs" if sql.contains("agent_identity_replica_agent") && sql.contains("INDEXED BY replica_agent_list_cover") => vec![],
        // The development migration chain lacks the identity replica; the separate
        // persona_flow_bindings_due_cover_plan test checks it on the replica schema.
        "persona_flow_binding.rs" if sql.contains("INDEXED BY replica_agent_list_cover") => vec![],
        // The stranded sweep splices the ended-worker predicate in with a macro; check the finished statement.
        "inbox/stranded.rs" if sql.contains("i.created_at_ms <= ?1") && !sql.contains("ORDER BY") => one(crate::inbox::STRANDED_CANDIDATES_SQL.to_owned()),
        // Hub replay's presence seeks are built by a macro; check the finished statements.
        "rooms/presence_read.rs" if sql.starts_with("SELECT seq,kind='enter' FROM room_events") => vec![
            crate::rooms::presence_read::PRESENCE_BY_AUTHOR_SQL.to_owned(),
            crate::rooms::presence_read::PRESENCE_BY_AGENT_KEY_SQL.to_owned(),
            crate::rooms::presence_read::PRESENCE_BY_RESIDENCE_KEY_SQL.to_owned(),
        ],
        // These unit-test literals match plan text, not runnable SQL.
        _ if sql.starts_with("INDEXED BY") && sql.split_whitespace().count() <= 3 => vec![],
        _ => one(sql.to_owned()),
    }
}
