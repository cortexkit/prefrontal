//! Worker tasks in the states that tests start from.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use prefrontal_base::clock::now_ms;
use prefrontal_base::task_lifecycle::work_test_support::BrocaWorkerTest;
use prefrontal_base::work_run_state::parse_llm_runner_run_state;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::manager::canonical::CanonicalMessage;
use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
use prefrontal_core::manager::task_record::{ManagerTaskRecord, RecordTaskInput};
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::{MintGraphInput, MintSliceInput, RigorLevel};
use serde_json::json;

use crate::manager_runtime::ManagerRuntime;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::test_runtime::evidence::assistant_message;
use crate::test_runtime::git::init_git_repo;
use crate::test_runtime::head_notices::register_parent_head;
use crate::test_runtime::runtime::runtime;

/// Script the runner's plan composition and first send so launches need no daemon.
pub fn script_broca_masons(rt: &ManagerRuntime, launches: usize) {
    *rt.work.broca_worker_test.lock().unwrap() = Some(BrocaWorkerTest {
        allow_paths: vec![],
        compositions: (0..launches).map(|_| Ok(mason_plan_spec())).collect(),
        sends: vec![mason_send_ok(); launches].into(),
    });
}

pub async fn wait_project_cap_running(rt: &ManagerRuntime, id: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let task = rt.store.get_task(id).unwrap().unwrap();
            if task.task_state.as_deref() == Some("running") {
                break;
            }
            assert!(
                !task
                    .task_state
                    .as_deref()
                    .is_some_and(is_terminal_state_token),
                "{task:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("worker did not start: {:?}", rt.store.get_task(id).unwrap()));
}

pub fn broca_mason_first_send_fixture() -> (Arc<ManagerRuntime>, &'static str) {
    let rt = runtime();
    let task_id = "bg_mason_first_send";
    let now = now_ms();
    let task = rt.store.record_task(&RecordTaskInput {
            background_task_id: task_id.into(), parent_session_id: Some("parent".into()),
            parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into_owned()),
            agent: Some("mason".into()), substrate: Some("broca".into()),
            owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
            task_state: Some("running".into()), status_snapshot: "running".into(),
            model_json: Some(r#"{"providerID":"openai","modelID":"gpt-5"}"#.into()),
            initial_prompt_json: Some(json!({"agent":"mason","workload":"mason","parts":[{"type":"text","text":"brief"}]}).to_string()),
            ..Default::default()
        }, now).unwrap();
    assert!(matches!(
        rt.store
            .set_task_session(task_id, "broca:ses_first_send", task.row_version, now)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(matches!(
        rt.store
            .update_task_state(
                task_id,
                &TaskStateUpdate {
                    started_at: Some(now),
                    ..Default::default()
                },
                task.row_version,
                now
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let send_id = format!("initial-prompt-{task_id}");
    let run_state = json!({
        "plan": {"identity":"plan", "composition_digest":"digest", "send_id":send_id},
        "mason_initial_send_id": send_id,
        "unknown_send_ids": [send_id],
        "send_requests": {send_id.clone(): {"send_id":send_id, "request":{"plan":{}}}},
    });
    rt.store
        .set_task_substrate_run_json(task_id, Some(&run_state.to_string()), now)
        .unwrap();
    (rt, task_id)
}

pub fn record_bound_manager_task(
    runtime: &ManagerRuntime,
    task_id: &str,
    parent_session_id: Option<&str>,
    session_id: &str,
    state: &str,
    created_at: i64,
) {
    runtime
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.to_string(),
                parent_session_id: parent_session_id.map(str::to_string),
                agent: Some("explore".to_string()),
                status_snapshot: state.to_string(),
                task_state: Some(state.to_string()),
                owner_provider_id: Some("prov".to_string()),
                ..Default::default()
            },
            created_at,
        )
        .unwrap();
    let task = runtime.store.get_task(task_id).unwrap().unwrap();
    assert!(matches!(
        runtime
            .store
            .set_task_session(task_id, session_id, task.row_version, created_at + 1)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
}

pub fn seed_finalize_rejection_campaign(runtime: &ManagerRuntime, campaign_id: &str) -> String {
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
        .execute(
            "INSERT INTO consult
             (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, panel_context, resolved_scope_json, roster_json, selection_mode, effective_config_json, available_models_json, exclude_route_keys_json, subscription_keys_json, caller_provider_id, caller_harness, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
             VALUES (?1, 'spec', 'standalone', 'primary', 'ses-test', ?2, '{}', NULL, '{}', '[]', 'roster', NULL, '[]', '[]', '[]', 'provider-test', NULL, 'dispatch', 0, 1, 0, 0, ?2, 'fixture-project', 0, NULL)",
            rusqlite::params![
                campaign_id,
                runtime.core_ctx.project_root.to_string_lossy().to_string()
            ],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO campaign
             (campaign_id,phase,phase_epoch,spec_draft_path,spec_rounds_used,spec_round_cap,
              spec_document_json,clarifications_json,workspace_profile_json,gate_schema_json,
              objective_json,panel_policy_json,budget_json,frozen_base_sha,current_best_sha,
              authority_revision,authority_plan_hash,authority_decision,round_cursor,epoch_counter,
              created_at,updated_at)
             VALUES (?1,'dispatch',0,'/tmp/draft.md',0,1,'{}','[]','{}','{}','{}','{}','{}','','',
              1,'hash','operator_raw',1,0,0,0)",
            rusqlite::params![campaign_id],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO spec_decision
             (campaign_id,round_index,seq,kind,verdict,trigger,trajectory_json,
              novelty_rate,chair_supply_ids_json,payload_text,actor,created_at_ms,edition)
             VALUES (?1,0,0,'verdict','FOLD_AND_MINT',NULL,'[]',NULL,'[]',
                     'FOLD_AND_MINT','module',0,'test-edition-000')",
            rusqlite::params![campaign_id],
        )
        .unwrap();
    drop(connection);
    runtime
        .store
        .mint_graph(&MintGraphInput {
            campaign_id: campaign_id.to_string(),
            revision: 1,
            rigor: RigorLevel::R1,
            epic_title: "atomic rejection campaign".into(),
            spec_document_ref: "test://atomic-rejection".into(),
            slices: vec![MintSliceInput {
                title: "reject incomplete delivery".into(),
                acceptance_criteria: vec!["negative finalization is atomic".into()],
                dependencies: Vec::new(),
                file_fence: vec!["src/**".into()],
                description: None,
            }],
        })
        .unwrap();
    format!("wi:{campaign_id}:1:s1")
}

pub fn poison_manager_task_row_version(runtime: &ManagerRuntime, task_id: &str) -> i64 {
    let original = runtime
        .store
        .get_task(task_id)
        .unwrap()
        .expect("task to poison")
        .row_version;
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
        .execute(
            "UPDATE manager_task SET row_version = X'00' WHERE background_task_id = ?1",
            rusqlite::params![task_id],
        )
        .unwrap();
    original
}

pub fn restore_manager_task_row_version(runtime: &ManagerRuntime, task_id: &str, row_version: i64) {
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
        .execute(
            "UPDATE manager_task SET row_version = ?2 WHERE background_task_id = ?1",
            rusqlite::params![task_id, row_version],
        )
        .unwrap();
}

pub fn record_cancel_test_task(
    runtime: &ManagerRuntime,
    task_id: &str,
    state: &str,
    session_id: Option<&str>,
) -> crate::worktree::TaskWorktree {
    record_cancel_test_task_with_repo(runtime, task_id, state, session_id, |repo| {
        init_git_repo(repo);
    })
}

pub fn record_cancel_test_task_with_repo(
    runtime: &ManagerRuntime,
    task_id: &str,
    state: &str,
    session_id: Option<&str>,
    init_repo: impl FnOnce(&Path),
) -> crate::worktree::TaskWorktree {
    // Git's commit subprocess uses `.git/worktrees/<task_id>` inside the
    // primary checkout. Keep the fixture's primary leaf short so the task
    // ID does not also make that part of the path long.
    #[cfg(windows)]
    let repo_leaf = format!("r-{}", crate::worktree::sha256_hex16(task_id));
    #[cfg(not(windows))]
    let repo_leaf = format!("{task_id}-repo");
    let repo = runtime.core_ctx.project_root.join(repo_leaf);
    init_repo(&repo);
    let mut config = crate::worktree::WorktreesConfig::default();
    config.root = Some(
        runtime
            .core_ctx
            .project_root
            .join("cancel-test-worktrees")
            .to_string_lossy()
            .into_owned(),
    );
    config.hydrate_enabled = false;
    let mut worktree = crate::worktree::create_task_worktree(
        &config,
        task_id,
        "cancel cleanup test",
        repo.to_string_lossy().as_ref(),
    )
    .unwrap()
    .unwrap();
    let authority = crate::execution_binding::tests::bind(&mut worktree);
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(crate::execution_binding::tests::Authority(
            authority,
        )));
    runtime
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.to_string(),
                parent_session_id: Some("ses_cancel_parent".to_string()),
                parent_directory: Some(repo.to_string_lossy().into_owned()),
                agent: Some("mason".to_string()),
                status_snapshot: state.to_string(),
                task_state: Some(state.to_string()),
                owner_provider_id: Some("provider_cancel_test".to_string()),
                worktree_json: Some(serde_json::to_string(&worktree).unwrap()),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    // Every fixture state past `pending` models a worker that ran, so the row records a
    // start; a `pending` row is a task that never started, which cancel treats as having
    // no delivery to observe.
    if state != "pending" {
        mark_cancel_test_task_started(runtime, task_id);
    }
    if let Some(session_id) = session_id {
        let task = runtime.store.get_task(task_id).unwrap().unwrap();
        assert!(matches!(
            runtime
                .store
                .set_task_session(task_id, session_id, task.row_version, 1_001)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
    }
    worktree
}

pub fn mark_cancel_test_task_started(runtime: &ManagerRuntime, task_id: &str) {
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE manager_task SET started_at=1000 WHERE background_task_id=?1",
            rusqlite::params![task_id],
        )
        .unwrap();
}

pub fn record_answered_parent_ask(
    rt: &Arc<ManagerRuntime>,
    request_id: &str,
    task_id: &str,
    owner: Option<&str>,
) {
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};
    use rusqlite::OptionalExtension;
    let (session, parent): (Option<String>, Option<String>) =
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .query_row(
                "SELECT session_id,parent_session_id FROM manager_task WHERE background_task_id=?1",
                [task_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .unwrap()
            .unwrap_or((None, None));
    AskStore::record(
        rt.store.as_ref(),
        &RecordAskInput {
            request_id: Some(request_id.into()),
            recipient_kind: AskRecipientKind::ParentSession,
            asker_session_id: session.unwrap_or_else(|| "ses_child".into()),
            task_id: Some(task_id.into()),
            parent_session_id: Some(parent.unwrap_or_else(|| "ses_parent".into())),
            owner_instance_id: owner.map(str::to_string),
            question: "Proceed?".into(),
            context: None,
            why_it_matters: None,
            reversibility: None,
            scope: None,
            material_damage: None,
            refs: None,
            default_decision: None,
            silence_policy: None,
            options: None,
            answer_kind: None,
            urgency: None,
            blocking: Some(true),
            asked_at: Some(1_000),
        },
    )
    .unwrap();
    AskStore::persist_answer(rt.store.as_ref(), request_id, "yes", 2_000).unwrap();
}

pub fn record_pending_user_clarification_ask(
    rt: &Arc<ManagerRuntime>,
    request_id: &str,
    asker_session_id: &str,
    owner: &str,
) {
    register_parent_head(rt, asker_session_id);
    AskStore::record(
        rt.store.as_ref(),
        &RecordAskInput {
            request_id: Some(request_id.into()),
            recipient_kind: AskRecipientKind::User,
            asker_session_id: asker_session_id.into(),
            task_id: None,
            parent_session_id: None,
            owner_instance_id: Some(owner.into()),
            question: "Which implementation should ship?".into(),
            context: None,
            why_it_matters: None,
            reversibility: None,
            scope: None,
            material_damage: None,
            refs: None,
            default_decision: None,
            silence_policy: None,
            options: None,
            answer_kind: None,
            urgency: None,
            blocking: Some(false),
            asked_at: Some(1_000),
        },
    )
    .unwrap();
}

pub fn unconditional_sweep_message(text: &str, created_at: i64, closed: bool) -> CanonicalMessage {
    let mut message = assistant_message(text);
    message.created_at = created_at;
    message.completed_at = closed.then_some(created_at + 1);
    message.seq = Some(format!("msg-{created_at}").into());
    message
}

pub fn unconditional_sweep_declaration(task_id: &str) -> String {
    format!(
            "<alfonso_background_result>{{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[],\"commit_sha\":\"\",\"verified\":[],\"artifacts\":{{}},\"notes\":[\"{task_id}\"]}}</alfonso_background_result>"
        )
}

pub fn task_with_parent() -> ManagerTaskRecord {
    ManagerTaskRecord {
        background_task_id: "bg_1".into(),
        session_id: Some("ses_child".into()),
        root_session_id: None,
        parent_session_id: Some("ses_parent".into()),
        parent_message_id: None,
        parent_tool_call_id: None,
        parent_directory: Some("/work/dir".into()),
        description: None,
        prompt: None,
        agent: Some("explore".into()),
        parent_agent: Some("build".into()),
        task_state: Some("completing".into()),
        status_snapshot: "completing".into(),
        terminal_reason: None,
        last_error: None,
        progress_json: None,
        row_version: 3,
        worktree_version: 1,
        owner_provider_id: Some("prov".into()),
        parent_provider_id: Some("prov".into()),
        recovery_state: "live".into(),
        detach_reason: None,
        resume_kind: None,
        shutdown_kind: None,
        resume_allowed: false,
        manual_resume_required: false,
        resume_nudge_attempts: 0,
        resume_nudged_at: None,
        resume_nudge_claim_id: None,
        resume_nudge_claimed_at: None,
        parent_model_json: Some(r#"{"providerID":"anthropic","modelID":"claude-opus-4-8"}"#.into()),
        parent_tools_json: Some(r#"{"read":true}"#.into()),
        model_json: None,
        fallback_chain_json: None,
        system_content: None,
        session_permission_json: None,
        initial_prompt_json: None,
        worktree_json: None,
        internal_doc_launch_hashes_json: None,
        routing_json: None,
        concurrency_group: None,
        spawn_depth: None,
        ttl: None,
        write_output_to_file: false,
        output_file_path: None,
        retain_until: None,
        memory_evicted_at: None,
        queued_at: None,
        started_at: Some(1000),
        completed_at: None,
        finalized_at: None,
        time_created: 1000,
        time_updated: 1000,
        ..Default::default()
    }
}

pub fn seed_admitted_mason_plan(rt: &ManagerRuntime, task_id: &str) {
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    state.plan = Some(crate::fetch_plan::admission::PlanRecord {
        identity: "fixture".into(),
        composition_digest: "fixture".into(),
        send_id: "initial".into(),
        baseline: Some(json!({"state": "loaded"})),
        granted_capabilities: vec![],
    });
    rt.store
        .set_task_substrate_run_json(
            task_id,
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
}

pub fn visibility_work_item(runtime: &ManagerRuntime, title: &str) -> String {
    runtime
        .store
        .create_item(
            &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                prefrontal_core::work_graph::types::WorkItemType::Task,
                title,
            ),
        )
        .unwrap()
        .id
}

pub const PARKED_TASK_STARTED_AT: i64 = 1_000;

pub fn seed_running_broca_task(rt: &ManagerRuntime, task_id: &str, session_id: &str) {
    register_parent_head(rt, "ses_broca_parent");
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses_broca_parent".into()),
                parent_provider_id: Some("prov".into()),
                agent: Some("explore".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some(
                    prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER.into(),
                ),
                substrate: Some("broca".into()),
                model_json: Some(r#"{"providerID":"openai","modelID":"gpt-5"}"#.into()),
                ..Default::default()
            },
            PARKED_TASK_STARTED_AT,
        )
        .unwrap();
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    rt.store
        .set_task_session(
            task_id,
            session_id,
            task.row_version,
            PARKED_TASK_STARTED_AT + 1,
        )
        .unwrap();
    // Match the launch path: running tasks are registered for status polling.
    rt.work
        .working_set
        .remember(&rt.store.get_task(task_id).unwrap().unwrap());
}

pub const PAUSED_SEND_ID: &str = "initial-bg_broca_resend";

/// Give the task a recorded send, as the Broca effect executor leaves it after sending.
pub fn seed_recorded_send(
    rt: &ManagerRuntime,
    task_id: &str,
) -> crate::llm_runner_consumer::RecordedSend {
    let recorded = crate::llm_runner_consumer::RecordedSend {
        scope: None,
        project_root: None,
        send_id: PAUSED_SEND_ID.to_string(),
        request: json!({
            "prompt": "do the work",
            "send_id": PAUSED_SEND_ID,
            "model": {"provider": "openai", "model": "gpt-5"},
            "tools": [{"name": "ask"}],
            "stop_when": [{"type": "loop_finished"}],
        })
        .into(),
    };
    let state = crate::llm_runner_consumer::LlmRunnerRunState {
        latest_run_id: Some("run-sid-paused".into()),
        last_send: Some(recorded.clone()),
        run_sends: std::collections::BTreeMap::from([("run-sid-paused".into(), recorded.clone())]),
        ..Default::default()
    };
    rt.store
        .set_task_substrate_run_json(
            task_id,
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    recorded
}

pub fn mason_plan_spec() -> crate::fetch_plan::plan::PlanSpec {
    use crate::fetch_plan::plan::*;
    session_spec(
        SessionKind::Worker,
        worker_role_item("mason"),
        &Manifests {
            core: vec![ComposedTool::new("ask", &[])],
            aft: Some(vec![
                ComposedTool::new("edit", &[]),
                ComposedTool::new("bash", &[]),
            ]),
            ..Default::default()
        },
        RunnerCapabilities::default(),
    )
}

pub fn mason_send_ok() -> DispatchOutcome {
    DispatchOutcome::Result {
        result_json: "{}".into(),
    }
}
