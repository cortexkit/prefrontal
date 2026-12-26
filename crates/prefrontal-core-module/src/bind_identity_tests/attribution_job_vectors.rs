use super::{full_request_route_bind, initialized_handler_at, FrameType, ModuleHarness};
use prefrontal_core::consult::{
    payload_digest, AttemptTrigger, ConsultPhase, ConsultStore, CreateConsultInput,
    PrepareLlmAttemptInput,
};
use prefrontal_core::manager::{
    ManagerTaskStore, RecordTaskInput, TaskCasOutcome, TaskStateUpdate,
};
use prefrontal_core::work_graph::{
    store::WorkGraphStore,
    types::{CreateWorkItemInput, WorkItemType},
};
use prefrontal_core_store::{AlfonsoCoreStore, ProjectIdentitySnapshot};
use serde_json::{json, Value};
use std::path::Path;

fn set_worker_state(store: &AlfonsoCoreStore, id: &str, state: &str, now: i64) {
    let task = store.get_task(id).unwrap().unwrap();
    let changed = store
        .update_task_state(
            id,
            &TaskStateUpdate {
                task_state: Some(state.into()),
                status_snapshot: Some(state.into()),
                completed_at: matches!(state, "completed" | "error").then_some(now),
                ..Default::default()
            },
            task.row_version,
            now,
        )
        .unwrap();
    assert!(matches!(changed, TaskCasOutcome::Applied { .. }));
}

fn worker(store: &AlfonsoCoreStore, id: &str, item: &str, start: i64, run: &str) {
    store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: id.into(),
                task_state: Some("pending".into()),
                status_snapshot: "pending".into(),
                substrate: Some("broca".into()),
                routing_json: Some(r#"{"consumer":"prefrontal.mason"}"#.into()),
                ..Default::default()
            },
            item,
            start - 1,
        )
        .unwrap();
    set_worker_state(store, id, "starting", start);
    let task = store.get_task(id).unwrap().unwrap();
    store
        .set_task_session(id, id, task.row_version, start + 1)
        .unwrap();
    set_worker_state(store, id, "running", start + 2);
    store
        .set_task_substrate_run_json(
            id,
            Some(&json!({"mason_initial_run_id": run}).to_string()),
            start + 3,
        )
        .unwrap();
}

fn mason_follow_up(store: &AlfonsoCoreStore) {
    let item = store
        .create_item(&CreateWorkItemInput::new(
            WorkItemType::Task,
            "Update fixture docs",
        ))
        .unwrap();
    worker(store, "bg_mason_sample", &item.id, 100, "run_mason_initial");
    // The follow-up adds another run ID without changing the worker execution ID.
    store
        .set_task_substrate_run_json(
            "bg_mason_sample",
            Some(
                &json!({
                    "mason_initial_run_id":"run_mason_initial",
                    "mason_run_anchors":{"run_mason_follow_up":110}
                })
                .to_string(),
            ),
            110,
        )
        .unwrap();
    set_worker_state(store, "bg_mason_sample", "completed", 120);
}

fn worker_retry(store: &AlfonsoCoreStore) {
    let item = store
        .create_item(&CreateWorkItemInput::new(
            WorkItemType::Task,
            "Retry a fixture task",
        ))
        .unwrap();
    worker(store, "bg_worker_first", &item.id, 100, "run_worker_first");
    set_worker_state(store, "bg_worker_first", "error", 110);
    worker(store, "bg_worker_retry", &item.id, 120, "run_worker_retry");
    set_worker_state(store, "bg_worker_retry", "completed", 130);
}

fn athena_seat(store: &AlfonsoCoreStore) {
    let consult = "ct_attribution_sample";
    let attempt = "attempt_attribution_sample";
    store
        .create_consult_with_project_identity(
            &CreateConsultInput {
                consult_id: consult.into(),
                caller_kind: "athena".into(),
                caller_session: Some("fixture-head".into()),
                caller_directory: "/synthetic/project".into(),
                prompt_json:
                    json!({"title":"Compare fixture documents", "prompt":"Synthetic prompt"})
                        .to_string(),
                panel_context: None,
                resolved_scope_json: "{}".into(),
                roster_json: "[]".into(),
                selection_mode: "roster".into(),
                effective_config_json: None,
                available_models_json: "[]".into(),
                exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(),
                caller_provider_id: "fixture".into(),
                evidence_head_sha: String::new(),
                evidence_ref: None,
                evidence_includes_json: "[]".into(),
                spec_draft_snapshot: None,
            },
            &ProjectIdentitySnapshot::new("/synthetic/project", "fixture-project", false, None)
                .unwrap(),
            90,
        )
        .unwrap();
    let payload =
        json!({"method":"session.send","params":{"prompt":"Synthetic prompt"}}).to_string();
    let seat = PrepareLlmAttemptInput {
        attempt_id: attempt.into(),
        consult_id: consult.into(),
        phase: ConsultPhase::Classify,
        round: -1,
        subject_key: String::new(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest(&payload).unwrap(),
        send_payload_json: payload,
        registry_context_json: None,
        session_id: "seat_sample".into(),
        send_id: "send_seat_sample".into(),
        next_action_at: 95,
    };
    store.prepare_llm_attempt(&seat, 95).unwrap();
    store
        .record_attempt_pending_broca_request(&seat.session_id, &seat.send_id, "{}")
        .unwrap();
    store
        .record_attempt_broca_receipt(
            attempt,
            &seat.send_id,
            r#"{"run_id":"run_seat_sample"}"#,
            None,
        )
        .unwrap();
    store
        .transition_llm_attempt(
            attempt,
            AttemptTrigger::SendAcknowledged,
            crate::now_ms() as i64,
        )
        .unwrap();
    store
        .record_classify_result(attempt, Some("{}"), None, false, crate::now_ms() as i64)
        .unwrap();
}

fn sidekick_lanes(store: &AlfonsoCoreStore) {
    let id = "sk_attribution_sample";
    store
        .record_agent_sidekick_request(
            id,
            "fixture-agent",
            "Inspect fixture files",
            Some("Inspect fixture files"),
            r#"[{"explore":"Synthetic lookup"},{"map":"Synthetic map"}]"#,
            100,
        )
        .unwrap();
    store
        .bind_agent_sidekick_work(id, "sidekick-lead", "{}")
        .unwrap();
    for (pos, session, run) in [
        (1, "sidekick-lane-one", "run_lane_one"),
        (2, "sidekick-lane-two", "run_lane_two"),
    ] {
        store
            .bind_agent_sidekick_task_session(id, pos, session, "{}")
            .unwrap();
        store
            .save_sidekick_lane_journal(
                id,
                session,
                &json!({"turns":[{"send_id":format!("send_lane_{pos}"),"run_id":run}]}).to_string(),
                false,
            )
            .unwrap();
    }
    store
        .finish_agent_sidekick_work(id, "answered", 190)
        .unwrap();
}

/// `log` holds the number of every stored fact. The samples number the facts 1, 2, 3 in that
/// order, because the real numbers come from the writer's clock.
fn normalize(body: &mut Value, log: &[i64]) {
    let place = |seq: i64| 1 + log.iter().position(|known| *known == seq).unwrap() as i64;
    let result = &mut body["result"];
    result["next"] = json!(place(result["next"].as_str().unwrap().parse().unwrap()).to_string());
    result["through"] = json!(place(result["through"].as_i64().unwrap()));
    for fact in result["facts"].as_array_mut().unwrap() {
        let seq = place(fact["seq"].as_i64().unwrap());
        fact["seq"] = json!(seq);
        fact["fact_id"] = json!(format!("attr:fixture:{seq}"));
        if let Some(id) = fact["supersedes"].as_str() {
            let (_, seq) = id.rsplit_once(':').unwrap();
            let seq = place(seq.parse().unwrap());
            fact["supersedes"] = json!(format!("attr:fixture:{seq}"));
        }
        // The fixture uses small clocks; only the writer's wall clock is replaced.
        let job_start =
            fact["subject"]["kind"] == "job" && fact.get("supersedes").is_none_or(Value::is_null);
        for field in [
            "started_at_ms",
            "effective_from_ms",
            "recorded_at_ms",
            "ended_at_ms",
        ] {
            if fact[field]
                .as_i64()
                .is_some_and(|time| time >= 1_000_000_000_000)
            {
                fact[field] = json!(if field == "started_at_ms" || job_start {
                    100
                } else {
                    100 + seq * 10
                });
            }
        }
    }
}

fn sample(name: &str, body: &mut Value, log: &[i64]) {
    normalize(body, log);
    let output = format!("{}\n", serde_json::to_string_pretty(body).unwrap());
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    if let Some(dir) = std::env::var_os("ATTRIBUTION_FACT_VECTOR_OUTPUT") {
        let dir = root.join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), output).unwrap();
    } else {
        let previous =
            std::fs::read_to_string(root.join("test-vectors/attribution-facts-v2").join(name))
                .unwrap();
        assert_eq!(output, previous, "{name}");
    }
}

#[tokio::test]
async fn attribution_job_read_vectors() {
    for (name, seed, expected_jobs) in [
        (
            "mason-follow-up.json",
            mason_follow_up as fn(&AlfonsoCoreStore),
            2,
        ),
        ("athena-seat.json", athena_seat, 2),
        ("sidekick-lanes.json", sidekick_lanes, 2),
        ("worker-retry.json", worker_retry, 4),
    ] {
        let (handler, _) = initialized_handler_at();
        let store = handler.state().unwrap().store.clone();
        seed(&store);
        let log: Vec<_> = store
            .attribution_read_with_job_facts(0, 1000, true)
            .unwrap()
            .facts
            .iter()
            .map(|fact| fact.seq)
            .collect();
        let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
        let route = module
            .bind_route(full_request_route_bind(
                321,
                "external-reader",
                "attribution-reader",
                subc_protocol::Principal::Reserved {
                    module_id: "astrocyte".into(),
                },
            ))
            .await;
        let calls = if name == "mason-follow-up.json" {
            vec![
                ("mason-follow-up-legacy.json", json!({}), 0),
                ("", json!({"limit":1}), 0),
                (name, json!({"job_facts":true}), expected_jobs),
            ]
        } else {
            vec![(name, json!({"job_facts":true}), expected_jobs)]
        };
        for (file, params, count) in calls {
            let corr = module
                .send_request(
                    route,
                    serde_json::to_vec(&json!({"method":"attribution.read","params":params}))
                        .unwrap(),
                )
                .await;
            let reply = module.read_reply(route, corr).await;
            assert_ne!(
                reply.header.ty,
                FrameType::Error,
                "{}",
                String::from_utf8_lossy(&reply.body)
            );
            let mut body: Value = serde_json::from_slice(&reply.body).unwrap();
            let facts = body["result"]["facts"].as_array().unwrap();
            assert_eq!(
                facts
                    .iter()
                    .filter(|fact| fact["subject"]["kind"] == "job")
                    .count(),
                count,
                "{name}"
            );
            if file.is_empty() {
                assert!(facts.is_empty());
                assert_eq!(body["result"]["next"], log[0].to_string());
            } else {
                for fact in facts.iter().filter(|fact| fact["subject"]["kind"] != "job") {
                    assert!(fact["job"]["id"].is_string(), "{file}: {fact}");
                }
                sample(file, &mut body, &log);
            }
        }
        module.shutdown().await;
    }
}
