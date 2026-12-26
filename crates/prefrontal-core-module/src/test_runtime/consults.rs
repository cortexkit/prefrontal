//! Consults in the states that tests start from, and how to drive them.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use prefrontal_base::clock::now_ms;
use prefrontal_base::llm_runner_consumer::LlmRunnerLineageRunState;
use prefrontal_campaign::consult::runtime::seeded_envelope_from_plan_view;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{
    ConsultCasOutcome, ConsultKind, ConsultPhase, ConsultSnapshot, CreateConsultInput,
    CreatePartitionChildInput, LlmAttemptRecord, LlmAttemptState, MergeRoundInput, PanelRoundInput,
    PartitionCreateOutcome, PrepareLlmAttemptInput, RequestContribution, RequestExecutionInput,
    RequestKind, RequestPriority, ResolvedRequest, ResolvedRequestKind,
};
use prefrontal_core::consult::{payload_digest, PartitionPlanningDecision};
use serde_json::{json, Value};

use crate::manager_runtime::ManagerRuntime;
use crate::test_runtime::route_cooldowns::FakeRouteCooldownRecorder;
use crate::test_runtime::runtime::runtime;

pub fn pause_consult_routing_clock(
    runtime: &mut Arc<ManagerRuntime>,
) -> (i64, Arc<std::sync::atomic::AtomicI64>) {
    use std::sync::atomic::{AtomicI64, Ordering};
    let now = now_ms();
    let clock = Arc::new(AtomicI64::new(now));
    let reader = clock.clone();
    Arc::get_mut(runtime)
        .unwrap()
        .set_consult_recovery_clock_for_tests(Arc::new(move || reader.load(Ordering::SeqCst)));
    (now, clock)
}

pub fn repository_scope_fixture(
    kind: ConsultKind,
    phase: ConsultPhase,
    subject: &str,
) -> (Arc<ManagerRuntime>, LlmAttemptRecord, Value) {
    let rt = runtime();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute_batch("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('scope-machine','local','local');
        INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
        VALUES('repository-owner','repository-owner','t','head','fixture-project','scope-machine','opencode','{\"version\":1,\"server\":\"srv\",\"session\":\"parent\"}',0,'live',1,1);").unwrap();
    create_runtime_consult(&rt, "ct-repository-scope", &[]);
    let core_tools = match phase {
        ConsultPhase::Merge if kind == ConsultKind::Spec => {
            vec![crate::spec::emit_section_tool_declaration()]
        }
        _ => vec![],
    };
    let mut tools = vec![
        json!({"name":"read","description":"provider read description","input_schema":{"type":"object"},"module":"aft"}),
    ];
    tools.extend(core_tools);
    let round = if matches!(phase, ConsultPhase::Merge | ConsultPhase::Fanout) {
        0
    } else {
        -1
    };
    conn.execute("UPDATE consult SET consult_kind=?1,phase=?2,round=?3,fire_state='ready' WHERE consult_id='ct-repository-scope'", rusqlite::params![kind.token(), phase.token(), round]).unwrap();
    if kind == ConsultKind::Verdict && phase == ConsultPhase::Merge {
        conn.execute("INSERT INTO merge_round(consult_id,round,resolved_requests_json,budget_json,input_evidence_watermark,created_at) VALUES('ct-repository-scope',0,'[]','{}',0,1)", []).unwrap();
        conn.execute("INSERT INTO request_execution(consult_id,round,request_key,kind,state,input_evidence_watermark,created_at) VALUES('ct-repository-scope',0,?1,'interpretive','pending',0,1)", [subject]).unwrap();
    }
    let consult = rt
        .store
        .get_consult("ct-repository-scope")
        .unwrap()
        .unwrap();
    let input = rt
        .campaign
        .consult_attempt_input(
            rt.campaign_ports(),
            &consult,
            phase,
            round,
            subject,
            1,
            "mock/model",
            &json!({}),
            "existing prompt".into(),
            Some("existing role system text\nwith unchanged bytes".into()),
            None,
            Value::Array(tools),
            None,
            None,
        )
        .unwrap();
    let payload = serde_json::from_str(&input.send_payload_json).unwrap();
    rt.store
        .prepare_llm_attempt(&input, input.next_action_at)
        .unwrap();
    *rt.campaign.consult_probe_script.lock().unwrap() = None;
    let attempt = rt
        .store
        .get_llm_attempt(&input.attempt_id)
        .unwrap()
        .unwrap();
    (rt, attempt, payload)
}

pub fn repository_scope_broca(
    pending: bool,
) -> Arc<prefrontal_base::test_support::runner::ScriptedBroca> {
    let sends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let broca =
        prefrontal_base::test_support::runner::ScriptedBroca::new(Arc::new(move |_, request| {
            let sends = sends.clone();
            Box::pin(async move {
                match request["method"].as_str().unwrap() {
                    "session.send" => Ok(if pending && sends.fetch_add(1, Ordering::SeqCst) == 0 {
                        json!({"state":"pending","submission_id":"pending-repository"})
                    } else {
                        json!({"state":"active","run_id":"repository-run"})
                    }),
                    "session.baseline" => Ok(json!({"state":"not_yet"})),
                    other => panic!("unexpected repository session call {other}"),
                }
            })
        }));
    *broca.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1","ops":["session.send","session.baseline"]}],"capabilities":["plans"]});
    broca
}

pub async fn assert_vault_wait_follows_non_delivery_ladder(
    rt: &Arc<ManagerRuntime>,
    attempt: LlmAttemptRecord,
    now: i64,
) {
    use crate::llm_runner_consumer::{
        first_send_probe::test_broca::{Answer, FirstSendBroca},
        send_terminal_0853_tests::vault_wait_v1_tests as vault,
        LlmRunnerSendResponse,
    };
    *rt.campaign.consult_probe_script.lock().unwrap() = None;
    let deadline = now + 300_000;
    let [initial, held] = vault::pending().map(|mut reply| {
        reply["send_awaits"]["since_ms"] = json!(now);
        reply["send_awaits"]["deadline_ms"] = json!(deadline);
        reply
    });
    let [_, terminal] = vault::not_delivered();
    let broca = FirstSendBroca::new([], [Answer::Reply(held), Answer::Reply(terminal)], None);
    let consumer = broca.consumer();
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    let receipt: LlmRunnerSendResponse = serde_json::from_value(initial).unwrap();
    rt.campaign
        .record_consult_send_receipt(
            rt.campaign_ports(),
            &rt.core_ctx.project_root,
            &consumer,
            &attempt,
            &receipt,
        )
        .await
        .unwrap();
    let read = || {
        rt.store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
    };
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &read(), deadline + 1)
        .await;
    let held = read();
    assert_eq!(held.state, LlmAttemptState::Prepared);
    assert_eq!(held.next_action_at, deadline + 2_000);
    assert!(held.sent_at.is_none());
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &held, deadline + 2_000)
        .await;
    let acknowledged = read();
    assert_eq!(acknowledged.state, LlmAttemptState::Sent);
    let status = rt
        .campaign
        .consult_send_status(
            rt.campaign_ports(),
            &rt.core_ctx.project_root,
            Some(&consumer),
            None,
            &acknowledged,
        )
        .await
        .unwrap();
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Unknown));
    assert!(status.run_id.is_none());
    rt.campaign
        .drive_due_consult_attempt(
            rt.owned_campaign_ports(),
            &acknowledged,
            acknowledged.next_action_at,
        )
        .await;
    assert_eq!(read().state, LlmAttemptState::Canceling);
    assert!(broca.send_params().is_empty());
    assert!(broca
        .calls()
        .iter()
        .all(|(op, _)| op == "session.send_status"));
}

pub fn artifact_child(runtime: &ManagerRuntime, id: &str) -> ConsultSnapshot {
    use prefrontal_core::consult::splitter::{
        split_partition_scope, PartitionFileInput, PartitionFileStatus, PartitionScope,
        PartitionTunables, SplitterDecision, SplitterInput,
    };
    create_runtime_consult(runtime, id, &[]);
    let paths = vec!["src/one.rs".to_string(), "src/two.rs".to_string()];
    let SplitterDecision::Promoted(plan) = split_partition_scope(&SplitterInput {
        scope: PartitionScope::FileList {
            paths: paths.clone(),
        },
        files: paths
            .iter()
            .map(|path| PartitionFileInput {
                path: path.clone(),
                status: PartitionFileStatus::Modified,
                estimated_input_tokens: 80,
                content_identity: format!("blob:{path}"),
            })
            .collect(),
        changed_file_edges: Vec::new(),
        path_families: Vec::new(),
        must_links: Vec::new(),
        smallest_usable_capacity_tokens: 100,
        tunables: PartitionTunables {
            partition_threshold: 0.5,
            max_partitions: 2,
            max_files_per_partition: 1,
            max_estimated_input_tokens: 100,
        },
    })
    .unwrap() else {
        panic!("fixture must promote")
    };
    let plan_json = json!({
        "schema": 1, "class": "AUDIT", "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted", "gather": false,
        "panel_spec": {"size": 3, "iq_floor": 0, "diversity": "family", "class": "AUDIT"},
    });
    let qualified = json!({"requestedPlan": plan_json, "executedPlan": plan_json,
            "requestedPanelOfOne": false, "clamps": []})
    .to_string();
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
        .execute(
            "UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, qualified],
        )
        .unwrap();
    let qualified: Value = serde_json::from_str(&qualified).unwrap();
    connection.execute("INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at) VALUES (?1,?2,NULL,0,?3,?4)",
            rusqlite::params![id, qualified["executedPlan"].to_string(), format!("classify-{id}"), now_ms()]).unwrap();
    runtime
        .store
        .record_partition_planning_decision(
            id,
            &PartitionPlanningDecision::Promoted { plan: plan.clone() },
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .promote_to_partition_parent(id, 0, now_ms())
        .unwrap();
    let parent = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let envelope =
        seeded_envelope_from_plan_view(parent.plan_view.as_ref().unwrap(), &plan.plan_digest)
            .unwrap();
    let partition = &plan.partitions[0];
    let PartitionCreateOutcome::Created(child) = runtime
        .store
        .create_partition_child(
            &CreatePartitionChildInput {
                parent_consult_id: id.into(),
                partition_id: partition.partition_id,
                generation: partition.generation,
                envelope,
            },
            now_ms(),
        )
        .unwrap()
    else {
        panic!("fixture child must be new")
    };
    runtime
        .store
        .get_consult_snapshot(&child.consult.consult_id)
        .unwrap()
        .unwrap()
}

pub fn create_runtime_consult(
    runtime: &ManagerRuntime,
    id: &str,
    exclude_route_keys: &[&str],
) -> prefrontal_core::consult::ConsultRecord {
    { let input = &CreateConsultInput {
                    consult_id: id.to_string(),
                    caller_kind: "primary".into(),
                    caller_session: Some("parent".into()),
                    caller_directory: runtime.core_ctx.project_root.to_string_lossy().into_owned(),
                    prompt_json: json!({ "prompt": "inspect the consult" }).to_string(),
                    panel_context: None,
                    resolved_scope_json: json!({ "root": runtime.core_ctx.project_root }).to_string(),
                    roster_json: json!([{ "model": "mock/member", "promptParams": {} }])
                        .to_string(),
                    selection_mode: "roster".into(),
                    effective_config_json: Some(serde_json::json!({"maxPanelSize":5,"iqFloor":{"audit":70.0,"designReview":70.0,"diagnose":80.0,"evaluate":60.0,"explain":50.0},"proMemberMaxPackageTokens":12000,"gather":{"maxPackageTokens":{"audit":48000,"designReview":40000,"diagnose":32000,"evaluate":24000,"explain":12000},"maxSteps":80}}).to_string()),
                    available_models_json: json!(["mock/model", "mock/member"]).to_string(),
                    exclude_route_keys_json: serde_json::to_string(exclude_route_keys).unwrap(),
                    subscription_keys_json: "[]".into(),
                    caller_provider_id: "provider".into(),
                    evidence_head_sha: String::new(),
                    evidence_ref: None,
                    evidence_includes_json: "[]".into(),
                    spec_draft_snapshot: None,
                }; runtime
            .store.create_consult_with_project_identity(input, &prefrontal_core_store::ProjectIdentitySnapshot::new(input.caller_directory.clone(), "pj-single-fixture", false, None).unwrap(), 1) }
            .unwrap()
}

pub fn seed_canceling_attempt_for_sweep(
    runtime: &ManagerRuntime,
    consult_id: &str,
    attempt_id: &str,
    cancel_requested_at: i64,
    cancel_grace_at: Option<i64>,
    sent: bool,
    attempt_n: i64,
    now: i64,
) {
    let consult = create_runtime_consult(runtime, consult_id, &[]);
    let input = PrepareLlmAttemptInput {
        attempt_id: attempt_id.to_owned(),
        consult_id: consult.consult_id,
        phase: ConsultPhase::Classify,
        round: -1,
        subject_key: "classifier".to_owned(),
        attempt_n,
        input_evidence_watermark: 0,
        payload_digest: payload_digest("{}").unwrap(),
        send_payload_json: "{}".to_owned(),
        registry_context_json: None,
        session_id: format!("session-{attempt_id}"),
        send_id: format!("send-{attempt_id}"),
        next_action_at: now,
    };
    runtime
        .store
        .prepare_llm_attempt(&input, cancel_requested_at)
        .unwrap();
    if sent {
        runtime
            .store
            .transition_llm_attempt(
                attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                cancel_requested_at,
            )
            .unwrap();
    }
    runtime
        .store
        .begin_canceling(
            &runtime.store.get_llm_attempt(attempt_id).unwrap().unwrap(),
            cancel_requested_at,
        )
        .unwrap();
    if let Some(cancel_grace_at) = cancel_grace_at {
        runtime
            .store
            .mark_cancel_attempted(attempt_id, cancel_grace_at, cancel_grace_at, now)
            .unwrap();
    }
}

pub fn verdict_classification_reply() -> String {
    json!({
        "schema": 1,
        "route": "verdict",
        "class": "EVALUATE",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": { "size": 1, "iq_floor": 50, "diversity": "family" },
        "gather": false,
    })
    .to_string()
}

/// Two subject keys that slug to the same text must each mint their own
/// attempt row through the strict first-write store guard. Before the
/// fingerprint suffix, the second mint collided onto the first id:
/// INSERT OR IGNORE kept the original row, the guard logged
/// 'strict first-write mismatch ... preserving original', and the second
/// request stalled pending forever.
pub fn merge_round_with_slug_identical_subjects_fixture(
    runtime: &ManagerRuntime,
    consult_id: &str,
    round: i64,
    subjects: [&str; 2],
    now: i64,
) -> i64 {
    let requests: Vec<ResolvedRequest> = subjects
        .iter()
        .map(|subject| ResolvedRequest {
            key: (*subject).to_string(),
            kind: ResolvedRequestKind::Search {
                path_filter: None,
                offset: 0,
                lane: "semantic".to_string(),
                query: format!("query for {subject}"),
            },
            contributions: vec![RequestContribution {
                member_id: "slot0".to_string(),
                ordinal: 1,
                priority: RequestPriority::Blocking,
                expected_discriminant: None,
                max_tokens: None,
            }],
        })
        .collect();
    let resolved_requests_json = serde_json::to_string(&requests).unwrap();
    let created = create_runtime_consult(runtime, consult_id, &[]);
    let panel = PanelRoundInput {
        consult_id: consult_id.to_string(),
        round: 0,
        panel_json: "[]".to_string(),
        runner_up_json: "[]".to_string(),
        admission_snapshot_ref: "slug-collision".to_string(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    let phase_epoch = match runtime
        .store
        .enter_fanout(ConsultPhase::Classify, created.phase_epoch, &panel, now)
        .unwrap()
    {
        ConsultCasOutcome::Applied { phase_epoch } => phase_epoch,
        ConsultCasOutcome::Lost => panic!("fixture must enter fanout"),
    };
    let mut now = now + 1;
    match runtime.store.transition_consult(
        consult_id,
        ConsultPhase::Fanout,
        phase_epoch,
        ConsultPhase::Merge,
        round,
        now,
    ) {
        Ok(ConsultCasOutcome::Applied { .. }) => {}
        Ok(ConsultCasOutcome::Lost) => panic!("fixture must enter merge"),
        Err(error) => panic!("fixture transition failed: {error}"),
    }
    now += 1;
    assert!(runtime
        .store
        .record_merge_round(
            &MergeRoundInput {
                consult_id: consult_id.to_string(),
                round,
                resolved_requests_json,
                budget_json: "{}".to_string(),
                requests: subjects
                    .iter()
                    .map(|subject| RequestExecutionInput {
                        request_key: (*subject).to_string(),
                        kind: RequestKind::Interpretive,
                    })
                    .collect(),
            },
            now,
        )
        .unwrap());
    now + 1
}

pub async fn drive_failed_consult_through_route_retries(
    runtime: &ManagerRuntime,
    recorder: &FakeRouteCooldownRecorder,
    consult_id: &str,
    phase: ConsultPhase,
    mut current: LlmAttemptRecord,
) -> LlmAttemptRecord {
    for (attempt_n, route) in [(2, "mock/two"), (3, "mock/three")] {
        runtime
            .store
            .fail_llm_attempt_send(&current.attempt_id, "{}", 10 + attempt_n)
            .unwrap();
        *recorder.select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectResult {
                decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                selected: crate::routing_cooldown::SelectedRoute {
                    model: Value::Null,
                    route_key: route.into(),
                    capacity_key: "mock".into(),
                    prompt_params: json!({}),
                },
                decision_id: format!("route-{attempt_n}"),
            }));
        let snapshot = runtime
            .store
            .get_consult_snapshot(consult_id)
            .unwrap()
            .unwrap();
        let advanced = match phase {
            ConsultPhase::Gather => {
                runtime
                    .campaign
                    .drive_consult_gather(
                        Arc::new(runtime.clone()).owned_campaign_ports(),
                        &snapshot,
                    )
                    .await
            }
            ConsultPhase::Classify => {
                runtime
                    .campaign
                    .drive_consult_classify(
                        Arc::new(runtime.clone()).owned_campaign_ports(),
                        &snapshot,
                    )
                    .await
            }
            other => panic!("route retry helper does not support {other:?}"),
        };
        assert!(!advanced.unwrap());
        current = runtime
            .store
            .get_consult_snapshot(consult_id)
            .unwrap()
            .unwrap()
            .attempts
            .into_iter()
            .find(|attempt| attempt.phase == phase && attempt.attempt_n == attempt_n)
            .unwrap();
    }
    current
}

/// A second runtime over `previous`'s durable store, as after a core
/// restart: none of the first runtime's in-memory state carries over, and
/// its routing fake has no facts, so any panel selection it was asked for
/// would fail. (The store itself is shared because the test store's lease
/// admits one writer per process.)
pub fn restarted_spare_runtime(
    previous: &ManagerRuntime,
) -> (Arc<ManagerRuntime>, Arc<FakeRouteCooldownRecorder>) {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let runtime = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
        previous.store.clone(),
        previous.core_ctx.project_root.join("conn.json"),
        previous.core_ctx.sqlite_path.clone(),
        previous.core_ctx.project_root.clone(),
        recorder.clone(),
    ));
    runtime.core_ctx.projects_consumer.store(Arc::new(
        crate::task_lifecycle::launch_admission::tests::SingleRootAuthority,
    ));
    (runtime, recorder)
}

/// Records every write to a consult's routing-wait columns in a side table,
/// so a test can count the writes a drive pass made. A write that leaves no
/// stored wait is a clear.
pub fn record_routing_wait_writes(runtime: &ManagerRuntime) {
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE test_routing_wait_writes(consult_id TEXT NOT NULL, wait_json TEXT); \
             CREATE TRIGGER test_record_routing_wait_writes AFTER UPDATE OF routing_wait_json, routing_retry_at ON consult \
             BEGIN INSERT INTO test_routing_wait_writes VALUES (NEW.consult_id, NEW.routing_wait_json); END;",
        )
        .unwrap();
}

/// (all routing-wait writes, writes that cleared the wait) for `id`.
pub fn routing_wait_writes(runtime: &ManagerRuntime, id: &str) -> (i64, i64) {
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
        .unwrap()
        .query_row(
            "SELECT COUNT(*), COUNT(*) FILTER (WHERE wait_json IS NULL) FROM test_routing_wait_writes WHERE consult_id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}
