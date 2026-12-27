use prefrontal_core::consult::{ConsultStore, CreateConsultInput};
use prefrontal_core::manager::RecordTaskInput;
use prefrontal_core::rooms::types::RoomIdentity;

use super::*;
use crate::hire_request::{HireLaunch, HirePlacement, HireReply};
use crate::import_run::{FrozenPick, FrozenProject, ImportChat, ImportRowState, NewImportRun};
use crate::runner_head::{switch_harness::StartSwitch, RunnerHeadBinding};
use rusqlite::params;

const WORK_AREAS: &[Area] = &[
    Area::Workers,
    Area::Reviews,
    Area::Sidekicks,
    Area::Hires,
    Area::Imports,
    Area::Moves,
    Area::Switches,
];

#[test]
fn restore_ends_work_without_resuming_or_rewriting_finished_work() {
    let root = ScratchDir::new("restore-work");
    let backup = store(&root.join("store.db"));
    seed_work(&backup);
    let finished = finished_rows(&backup);
    let adoption = adopting_rows(&backup);
    let notices = scalar::<i64>(&backup, "SELECT count(*) FROM user_notice");
    assert_eq!(backup.boot_completing_tasks().unwrap().len(), 1);
    assert_eq!(
        backup
            .list_due_attempts("ct_review", 40, 100)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        backup.running_import_id().unwrap().as_deref(),
        Some("import")
    );
    assert!(backup.agent_move_leaving("leaving").unwrap());

    let mut settled = 0;
    let report = backup
        .put_to_rest_areas(&restored(true, None), WORK_AREAS, &mut |steps| {
            settled = steps
        })
        .unwrap_or_else(|e| {
            panic!(
                "restore failed after {settled} steps, next area {:?}: {e}",
                WORK_AREAS.get(settled as usize)
            )
        });
    for (kind, id) in [
        (CutOffKind::Worker, "bg_active"),
        (CutOffKind::Review, "ct_review"),
        (CutOffKind::Plan, "ct_plan"),
        (CutOffKind::Sidekick, "sk_active"),
        (CutOffKind::Hire, "hire"),
        (CutOffKind::Import, "head-row"),
        (CutOffKind::Move, "11111111111111111111111111111111"),
        (CutOffKind::Switch, "switch"),
    ] {
        assert!(
            report
                .cut_off
                .iter()
                .any(|entry| (entry.kind, entry.id.as_str()) == (kind, id)),
            "{report:?}"
        );
    }
    let worker = report
        .cut_off
        .iter()
        .find(|row| row.id == "bg_active")
        .unwrap();
    assert_eq!(worker.agent_id.as_deref(), Some("switching"));
    assert_eq!(worker.branch.as_deref(), Some("feature"));
    assert_eq!(worker.last_commit.as_deref(), Some("last"));
    assert_eq!(
        report
            .awaiting_review
            .iter()
            .map(|r| r.id.as_str())
            .collect::<Vec<_>>(),
        ["bg_delivered"]
    );
    assert_eq!(
        scalar::<String>(
            &backup,
            "SELECT status FROM work_items WHERE id='active-item'"
        ),
        "cancelled"
    );
    assert_eq!(
        scalar::<String>(
            &backup,
            "SELECT status FROM work_items WHERE id='delivered-item'"
        ),
        "in_progress"
    );
    assert!(backup.boot_completing_tasks().unwrap().is_empty());
    assert!(backup.settled_create_recovery_tasks().unwrap().is_empty());
    assert!(backup
        .list_due_attempts("ct_review", 40, 100)
        .unwrap()
        .is_empty());
    assert!(backup.sidekick_items_to_recover().unwrap().is_empty());
    assert!(backup.active_owned_run_scopes().unwrap().is_empty());
    assert!(backup.unsettled_owned_run_scopes().unwrap().is_empty());
    assert!(backup.pending_work_settlements().unwrap().is_empty());
    assert!(backup.pending_catalog_hires().unwrap().is_empty());
    assert!(backup.deferred_catalog_hire_starts().unwrap().is_empty());
    assert!(backup.due_hire_decisions(40).unwrap().is_empty());
    assert_eq!(backup.running_import_id().unwrap(), None);
    assert!(!backup.agent_move_leaving("leaving").unwrap());
    assert!(backup.agent_move_incoming("staged").unwrap().is_none());
    assert_eq!(adopting_rows(&backup), adoption);
    assert!(backup
        .list_nonterminal_residence_flips()
        .unwrap()
        .is_empty());
    assert_eq!(
        backup.app_runner_head_switches_needing_driver().unwrap(),
        ["switch"]
    );
    let progress = backup
        .app_runner_head_switch("switch")
        .unwrap()
        .unwrap()
        .app
        .unwrap();
    let abort = progress.abort.unwrap();
    assert_eq!(progress.point_of_no_return_at_ms, Some(17));
    assert_eq!(abort.reason.code.as_str(), "cancelled");
    assert_eq!(abort.reason.detail.unwrap()["reason"], REASON);
    assert!(
        matches!(backup.hire_request("hire").unwrap().unwrap().reply,
        Some(HireReply::Failed { code, .. }) if code == REASON)
    );
    assert_eq!(
        backup
            .import_row("import", "head-row")
            .unwrap()
            .unwrap()
            .state,
        ImportRowState::Failed
    );
    assert_eq!(scalar::<i64>(&backup, "SELECT count(*) FROM bus_outbox"), 0);
    assert_eq!(
        scalar::<i64>(&backup, "SELECT count(*) FROM user_notice"),
        notices
    );
    assert_eq!(finished_rows(&backup), finished);
    let another = import();
    let pick = another.projects[0].head.as_ref().unwrap();
    assert!(backup
        .preflight_import_start("new-import", "digest", &["import-project"], &[&pick.chat])
        .unwrap()
        .is_ok());
    backup.enqueue_terminal_runner_cleanup(40).unwrap();
    let releases = backup.list_runner_session_releases().unwrap();
    for session in ["worker-chat", "sidekick-chat", "seat-chat"] {
        assert!(
            releases.iter().any(|entry| entry.session_id == session),
            "{releases:?}"
        );
    }

    assert_eq!(
        backup
            .put_to_rest_areas(&restored(true, None), WORK_AREAS, &mut |_| panic!(
                "repeated pass wrote"
            ))
            .unwrap(),
        PutToRest::default()
    );
    assert!(backup
        .confirm_move_adopt("adopting", "source-plan", 2, 45)
        .unwrap());
    assert!(backup
        .finish_move_activation("adopting", &json!({}), &json!({}), 46)
        .unwrap());
}

fn seed_work(store: &AlfonsoCoreStore) {
    let source = head(store, "switching", "head", "opencode2", "thalamus-harness");
    head(store, "leaving", "leaving-chat", "broca", "broca");
    head(store, "arriving", "arriving-chat", "broca", "broca");
    head(store, "flipping", "flip-source", "broca", "broca");
    let switch = store
        .start_app_runner_head_switch(
            "switch",
            "switching",
            Some(&source),
            "claude-code",
            &source.model,
            10,
        )
        .unwrap();
    assert_eq!(switch, StartSwitch::Held);
    let cut = "11111111111111111111111111111111";
    let request = json!({"cutId":cut,"refs":[{"ref_kind":"agent","ref":"leaving"}]});
    let moving = store
        .begin_agent_move("leaving", cut, &request["refs"], &request, 10)
        .unwrap();
    assert!(
        matches!(moving, crate::agent_move::PrepareSource::Frozen(_)),
        "{moving:?}"
    );

    for (id, session, state) in [
        ("bg_active", "worker-chat", "completing"),
        ("bg_delivered", "delivery-chat", "completed"),
        ("bg_finished", "finished-chat", "completed"),
    ] {
        let task = store
            .record_task_with_parent_identity(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    parent_session_id: Some("head".into()),
                    parent_directory: Some("/repo".into()),
                    description: Some(id.into()),
                    task_state: Some(state.into()),
                    status_snapshot: state.into(),
                    worktree_json: Some(json!({"path":"/repo/feature","repoRoot":"/repo","branch":"feature","tipSha":"last"}).to_string()),
                    ..Default::default()
                },
                Some(&crate::ProjectIdentitySnapshot::new("/repo", "project", false, None).unwrap()),
                12,
            )
            .unwrap();
        store
            .set_task_session(id, session, task.row_version, 12)
            .unwrap();
    }
    store
        .observe_owned_runner("worker-chat", "worker-run", "active", None, 12)
        .unwrap();
    store
        .record_agent_sidekick_work("sk_active", "switching", "Check this", 13)
        .unwrap();
    store
        .record_agent_sidekick_work("sk_finished", "switching", "Already checked", 13)
        .unwrap();
    store
        .finish_agent_sidekick_work("sk_finished", "answered", 14)
        .unwrap();
    store
        .bind_agent_sidekick_task_session("sk_active", 1, "sidekick-chat", "{}")
        .unwrap();
    store
        .observe_owned_runner("sidekick-chat", "sk-run", "active", None, 13)
        .unwrap();

    store
        .create_consult_with_project_identity(
            &CreateConsultInput {
                consult_id: "ct_review".into(),
                caller_kind: "athena".into(),
                caller_session: Some("head".into()),
                caller_directory: "/repo".into(),
                prompt_json: json!({"prompt":"Review this"}).to_string(),
                panel_context: None,
                resolved_scope_json: "{}".into(),
                roster_json: "[]".into(),
                selection_mode: "roster".into(),
                effective_config_json: None,
                available_models_json: "[]".into(),
                exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(),
                caller_provider_id: "provider".into(),
                evidence_head_sha: String::new(),
                evidence_ref: None,
                evidence_includes_json: "[]".into(),
                spec_draft_snapshot: None,
            },
            &crate::ProjectIdentitySnapshot::new("/repo", "project", false, None).unwrap(),
            11,
        )
        .unwrap();
    store
        .register_hire_request(
            "hire",
            &json!({"name":"New hire"}),
            &HirePlacement::Head("hire-project".into()),
            Ok(&HireLaunch {
                runner_module: "broca".into(),
                harness: "broca".into(),
                model: json!({"provider":"p","model":"m"}),
                bound_folder: "/repo".into(),
            }),
            15,
        )
        .unwrap();
    store.start_import_run(&import()).unwrap().unwrap();
    seed_checkpoints(store);
}

fn head(
    store: &AlfonsoCoreStore,
    id: &str,
    session: &str,
    harness: &str,
    runner: &str,
) -> RunnerHeadBinding {
    store
        .seed_board_agent_for_tests(
            id,
            &RoomIdentity::new(harness, session),
            crate::agent_registry::AgentRole::Head,
        )
        .unwrap_or_else(|e| panic!("head {id}: {e}"));
    let binding = RunnerHeadBinding {
        agent_id: id.into(),
        runner_module: runner.into(),
        harness: harness.into(),
        native_session: session.into(),
        project_root: "/repo".into(),
        model: json!({"provider":"p","model":"m"}),
        plan: json!({}),
        plan_identity: "source-plan".into(),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    store.with_conn(|c| {
        c.execute("INSERT OR IGNORE INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms,holder_box)
            VALUES(?1,'held_here',1,1,'box')", [id])
    }).unwrap_or_else(|e| panic!("observation for {id}: {e}"));
    store.with_conn(|c| {
        c.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,
             plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
              VALUES(?1,?4,?5,?2,'/repo',?3,'{}','source-plan',1,1,1,1)",
             params![id,session,binding.model.to_string(),runner,harness])
    }).unwrap_or_else(|e| panic!("runner receipt for {id}: {e}"));
    binding
}

fn seed_checkpoints(store: &AlfonsoCoreStore) {
    // These are receipts that would otherwise require a live runner or another
    // module. The requests themselves, where possible, use the public writers.
    let checkpoints = r#"INSERT INTO work_items(id,type,title,status,created_at,updated_at) VALUES
               ('active-item','task','Active','in_progress',12,12),
               ('delivered-item','task','Delivered','in_progress',12,12),
               ('finished-item','task','Finished','done',12,12);
           INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at) VALUES
               ('execution-live','active-item','bg_active',12),('execution-delivered','delivered-item','bg_delivered',12);
           INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
             VALUES ('bg_delivered',1,'Finished implementation',16,'delivery-chat');
           INSERT INTO codemode_run_scope(run_id,agent_id,invoking_ref,invoking_epoch,scope_ref,scope_epoch,
                   expires_at_ms,catalog_json,lifecycle) VALUES ('code','switching','parent-ref',1,'run:code',1,100,'[]','running');
           INSERT INTO work_settlement_saga(operation_id,idempotency_key,item_id,expected_state_version,state_version,
                   phase,outcome,resolved_merged_ref,provenance_ref,affected_items_json,created_at,updated_at,notes)
             VALUES ('settlement','settlement-key','active-item',1,1,'settling','settling','merged','ref','["active-item"]',15,15,'old receipt');
           UPDATE agent_sidekick_task_session SET resume_json='{"root":"/repo"}' WHERE request_id='sk_active';
           INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,caller_origin_dir,
                   caller_project_id,caller_project_id_provisional,prompt_json,resolved_scope_json,phase,created_at,updated_at)
             SELECT 'ct_plan','spec',caller_kind,caller_session,caller_directory,caller_origin_dir,
                   caller_project_id,caller_project_id_provisional,'{"prompt":"Plan the work"}','{}','classify',13,13
             FROM consult WHERE consult_id='ct_review';
           INSERT INTO campaign(campaign_id,phase,created_at,updated_at) VALUES('ct_plan','classify',13,13);
           INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,caller_origin_dir,
                   caller_project_id,caller_project_id_provisional,prompt_json,resolved_scope_json,phase,created_at,updated_at)
             SELECT 'ct_finished','verdict',caller_kind,caller_session,caller_directory,caller_origin_dir,
                   caller_project_id,caller_project_id_provisional,'{"prompt":"Reviewed"}','{}','done',13,13
             FROM consult WHERE consult_id='ct_review';
           UPDATE work_items SET campaign_id='ct_plan',campaign_revision=1,campaign_role='s1' WHERE id='finished-item';
           UPDATE import_run_row SET state='done' WHERE import_id='import' AND row_id='knowledge';
           UPDATE import_run_row SET state='pending',waiting_on=NULL WHERE import_id='import' AND row_id='head-row';
           INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
                   payload_digest,session_id,send_id,state,next_action_at,created_at,sent_at)
             VALUES('seat','ct_review','verdict','classify',-1,'classify',1,0,'digest','seat-chat','send','sent',14,14,14);
           INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms) VALUES
                ('adopting','arriving','{}','none',16),('staged','waiting','{}','none',16),
                ('departed','departed-agent','{}','exported',16);
           INSERT INTO agent_move_tombstone(agent_id,cut_id,destination_machine_id) VALUES('departed-agent','departed','far');
           INSERT INTO agent_move_release VALUES('departed',0,0);
           INSERT INTO agent_move_incoming(cut_id,agent_id,phase,plan_json,plan_identity,project_root,staged_name) VALUES
                ('adopting','arriving','adopting','{}','source-plan','/repo','adopting-file'),
                ('staged','waiting','staged','{}','other-plan','/repo','staged-file');
           INSERT INTO agent_move_incoming_fence SELECT 'arriving','adopting',residence_machine_id,residence_epoch
                FROM agent_residence WHERE agent_id='arriving';
           UPDATE agent_residence SET residence_state='migrating' WHERE agent_id='arriving';
           UPDATE runner_head_binding SET adopted_at_ms=NULL,host_started_at_ms=NULL WHERE agent_id='arriving';
           UPDATE runner_head_harness_switch SET point_of_no_return_at_ms=17 WHERE switch_id='switch';
           INSERT INTO residence_flip(agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,
                 source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,
                 mode,phase,started_at_ms,updated_at_ms)
             SELECT agent_id,'flip',lower(hex(zeroblob(32))),residence_epoch,residence_machine_id,residence_harness,
                 residence_address_json,residence_machine_id,'broca','{"session":"other"}','graceful','prepared',18,18
             FROM agent_residence WHERE agent_id='flipping';
           UPDATE agent_residence SET residence_state='migrating' WHERE agent_id='flipping';"#;
    store
        .with_conn(|c| {
            // These receipts replace several module and runner transactions.
            // Validate the completed snapshot before re-enabling foreign keys.
            c.pragma_update(None, "foreign_keys", false)?;
            let tx = c.unchecked_transaction()?;
            for statement in checkpoints.split_terminator(';') {
                tx.execute(statement, [])
                    .unwrap_or_else(|e| panic!("checkpoint {statement}: {e}"));
            }
            let missing_parents = tx
                .prepare("PRAGMA foreign_key_check")
                .expect("prepare fixture FK check")
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<i64>>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                missing_parents.is_empty(),
                "fixture foreign keys: {missing_parents:?}"
            );
            tx.commit().expect("commit completed fixture");
            c.pragma_update(None, "foreign_keys", true)
        })
        .unwrap();
}

fn finished_rows(store: &AlfonsoCoreStore) -> Vec<Vec<rusqlite::types::Value>> {
    snapshot(
        store,
        &[
            ("manager_task", "background_task_id='bg_finished'"),
            ("work_items", "id='finished-item'"),
            ("manager_task_result", "background_task_id='bg_delivered'"),
            ("consult", "consult_id='ct_finished'"),
            ("agent_sidekick_work", "request_id='sk_finished'"),
            (
                "import_run_row",
                "import_id='import' AND row_id='knowledge'",
            ),
            ("agent_move_tombstone", "cut_id='departed'"),
            ("agent_move_cut", "cut_id='departed'"),
        ],
    )
}

fn adopting_rows(store: &AlfonsoCoreStore) -> Vec<Vec<rusqlite::types::Value>> {
    snapshot(
        store,
        &[
            ("agent_move_cut", "cut_id='adopting'"),
            ("agent_move_incoming", "cut_id='adopting'"),
            ("agent_move_incoming_fence", "cut_id='adopting'"),
            ("agent_residence", "agent_id='arriving'"),
            ("runner_head_binding", "agent_id='arriving'"),
        ],
    )
}

fn snapshot(store: &AlfonsoCoreStore, rows: &[(&str, &str)]) -> Vec<Vec<rusqlite::types::Value>> {
    store
        .with_read(|conn| {
            rows.iter()
                .map(|(table, predicate)| {
                    let mut statement =
                        conn.prepare(&format!("SELECT * FROM {table} WHERE {predicate}"))?;
                    let columns = statement.column_count();
                    statement.query_row([], |row| (0..columns).map(|i| row.get(i)).collect())
                })
                .collect()
        })
        .unwrap()
}

fn import() -> NewImportRun {
    NewImportRun {
        import_id: "import".into(),
        request_key: "import-key".into(),
        body_digest: "digest".into(),
        started_at_ms: 20,
        projects: vec![FrozenProject {
            row_id: "knowledge".into(),
            project_id: "import-project".into(),
            workspace_id: "workspace".into(),
            roots: vec!["/repo".into()],
            old_projects: vec![],
            hires: vec![],
            head: Some(FrozenPick {
                row_id: "head-row".into(),
                chat: ImportChat {
                    harness: "opencode2".into(),
                    session: "old-chat".into(),
                },
                name: "Imported name".into(),
                tag: "TAG".into(),
                model: json!({"provider":"p","model":"m"}),
                persona: "alfonso".into(),
                avatar: None,
                folder: "/repo".into(),
                project_root: "/repo".into(),
            }),
        }],
    }
}
