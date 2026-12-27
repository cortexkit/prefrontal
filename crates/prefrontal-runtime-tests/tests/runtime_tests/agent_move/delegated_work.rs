use super::*;
use cortexkit_role_agent_data::busy::BusyReply;
use prefrontal_base::agent_details::build_open_work;
use sha2::{Digest, Sha256};
use std::{fs, path::PathBuf};

const HEAD_SCOPE: &str = "dddddddddddddddddddddddddddddddd";

async fn busy(rig: &Rig) -> Value {
    rig.call(
        &Door::default(),
        "agent_data.busy",
        &json!({"refs": [
            {"ref_kind": "agent", "ref": AGENT},
            {"ref_kind": "agent", "ref": "other"}
        ]}),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn queued_workers_are_reported_as_open_move_work() {
    let rig = Rig::new();
    rig.sql("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
         VALUES('dddddddddddddddddddddddddddddddd','head',1,'pi','head','session',1,1);
         INSERT INTO manager_task(background_task_id,parent_session_id,task_state,status_snapshot,time_created,time_updated)
         VALUES('queued','session','pending','pending',10,10),
               ('detached','session','detached_pending','detached_pending',11,11);");
    let reply = busy(&rig).await;
    assert_eq!(reply["refs"][0]["reason_code"], "delegated_work_open");
    assert_eq!(reply["refs"][0]["detail"]["total"], 2);
}

#[tokio::test]
async fn delegated_work_takes_precedence_over_a_reported_account_pause() {
    let rig = Rig::new();
    rig.sql("INSERT OR IGNORE INTO runner_head_observation(agent_id) VALUES('head')");
    let binding = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    rig.store
        .record_runner_head_observation(
            &binding,
            &prefrontal_core_store::runner_head::RunnerHeadObservation {
                paused_run: Some(prefrontal_core_store::runner_head::RunnerHeadPause {
                    waiting_send: None,
                    run_id: "paused-run".into(),
                    reason: "account_limit".into(),
                    since_ms: 10,
                    next_ms: None,
                }),
                ..Default::default()
            },
        )
        .unwrap();
    rig.sql("INSERT INTO entorhinal_head_registration
        (agent_id,harness,native_session,project_root,residence_epoch,registered_at_ms,last_attempt_at_ms)
        SELECT agent_id,'pi','session','/fixture',residence_epoch,10,10 FROM agent WHERE agent_id='head'");
    let sample: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/end-account-wait-v1/agent-data-busy.json"
    ))
    .unwrap();
    let reply = rig
        .call(
            &Door::default(),
            "agent_data.busy",
            &sample["request"]["params"],
        )
        .await
        .unwrap();
    assert_eq!(reply, sample["reply"]);
    let error = rig
        .call(&Door::default(), "agent_data.prepare", &request(CUT))
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::Busy);
    rig.sql(
        "INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms)
        VALUES('sk_started','head','New research','running',10);",
    );
    assert_eq!(
        busy(&rig).await["refs"][0]["reason_code"],
        "delegated_work_open"
    );
}

#[tokio::test]
async fn prepare_refuses_delegated_work_opened_since_busy_check() {
    let rig = Rig::new();
    let door = Door::default();
    assert_eq!(busy(&rig).await["refs"][0]["state"], "idle");
    rig.sql(
        "INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms)
         VALUES('sk_started','head','New research','running',10);",
    );
    let error = rig
        .call(&door, "agent_data.prepare", &request(CUT))
        .await
        .expect_err("prepare must recheck open work before freezing the source");
    assert_eq!(error.code, RefusalCode::Busy);
    assert!(serde_json::to_string(&error)
        .unwrap()
        .contains("delegated_work_open"));
    assert!(rig.store.agent_move_cut(CUT).unwrap().is_none());
}

#[test]
fn frozen_agents_cannot_record_a_new_worker_launch() {
    use prefrontal_core::manager::{store::ManagerTaskStore, RecordTaskInput};

    let rig = Rig::new();
    rig.freeze();
    let input = RecordTaskInput {
        background_task_id: "bg_frozen_launch".into(),
        parent_session_id: Some("session".into()),
        task_state: Some("pending".into()),
        status_snapshot: "pending".into(),
        ..Default::default()
    };
    let result = rig.store.record_task(&input, 30);
    assert!(
        matches!(result, Err(error) if prefrontal_core_store::CoreStoreError::is_move_frozen_message(&error.0)),
        "a worker launch must be refused while its head is frozen"
    );
    assert!(rig
        .store
        .get_task(&input.background_task_id)
        .unwrap()
        .is_none());
}

#[test]
fn frozen_agents_cannot_start_a_new_consult() {
    use prefrontal_base::op_error::ManagerOpError;
    use prefrontal_core::consult::types::CreateConsultInput;

    let rig = Rig::new();
    rig.freeze();
    let input = CreateConsultInput {
        consult_id: "ct_frozen_launch".into(),
        caller_kind: "primary".into(),
        caller_session: Some("session".into()),
        caller_directory: "/fixture".into(),
        prompt_json: r#"{"prompt":"check the plan"}"#.into(),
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
    };
    let project = prefrontal_core_store::ProjectIdentitySnapshot::new(
        "/fixture",
        "project-head",
        false,
        None,
    )
    .unwrap();
    let error = rig
        .store
        .create_prompt_consult(&input, &project, &json!({}), &Default::default(), 30)
        .map_err(ManagerOpError::delegated_launch_store)
        .expect_err("the freeze must prevent consult creation");
    assert_eq!(error.code, "agent_move_frozen");
}

#[tokio::test]
async fn each_open_delegation_refuses_its_owners_move_until_closed() {
    let rig = Rig::new();
    rig.sql(&format!(
        "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
         VALUES('{HEAD_SCOPE}','head',1,'pi','head','session',1,1);"
    ));

    let cases = [
        (
            "worker: Check the fixtures",
            "INSERT INTO manager_task(background_task_id,parent_session_id,description,task_state,status_snapshot,time_created,time_updated)
             VALUES('worker','session','Check the fixtures','running','running',10,10)",
            "UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled' WHERE background_task_id='worker'",
        ),
        (
            "worker question: Which fixture should I use?",
            "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,question,asked_at)
             VALUES('question','parent_session','worker-session','worker','session','Which fixture should I use?',11)",
            "UPDATE ask_requests SET answered_at=20 WHERE request_id='question'",
        ),
        (
            "delivery review: Review the patch",
            "INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at)
             VALUES('patch','task','Review the patch','in_progress','session',12,12);
             INSERT INTO manager_task(background_task_id,parent_session_id,task_state,status_snapshot,time_created,time_updated,completed_at)
             VALUES('patch-run','session','completed','completed',12,14,14);
             INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
             VALUES('patch-link','patch','patch-run',12);
             INSERT INTO manager_task_result(background_task_id,declaration_ordinal,snapshotted_at,source_session_id,result_text)
             VALUES('patch-run',1,14,'patch-worker','Delivered')",
            "UPDATE work_items SET status='done',delivery_execution_id='patch-run' WHERE id='patch'",
        ),
        (
            "sidekick: Read the design note",
            "INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms)
             VALUES('research','head','Read the design note','running',14)",
            "UPDATE agent_sidekick_work SET status='cancelled',ended_at_ms=20 WHERE request_id='research'",
        ),
        (
            "consult: Check the design",
            "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,
                                 phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
             VALUES('ct_verdict','verdict','primary','session','/fixture','{\"prompt\":\"Check the design\"}','{}',
                    'fanout',0,-1,15,15,'/fixture','project-head',0)",
            "UPDATE consult SET phase='done' WHERE consult_id='ct_verdict'",
        ),
        (
            "campaign: Ship the design",
            "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,
                                 phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
             VALUES('ct_spec','spec','primary','session','/fixture','{\"prompt\":\"Ship the design\"}','{}',
                    'dispatch',0,-1,16,16,'/fixture','project-head',0)",
            "UPDATE consult SET phase='superseded' WHERE consult_id='ct_spec'",
        ),
        (
            "module work: Reindex fixtures",
            "INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms)
             VALUES('indexer','refresh','head','dddddddddddddddddddddddddddddddd','Reindex fixtures','open','fixture',17)",
            "UPDATE awaited_work SET state='cancelled',ended_at_ms=20 WHERE module_id='indexer'",
        ),
    ];
    for (name, open, close) in cases {
        rig.sql(open);
        let reply = busy(&rig).await;
        let owner = &reply["refs"][0];
        assert_eq!(owner["state"], "busy", "{name}: {reply}");
        assert_eq!(owner["reason_code"], "delegated_work_open", "{name}");
        let reason = owner["reason"].as_str().unwrap();
        assert!(reason.contains("(1)") && reason.contains(name), "{reason}");
        assert_eq!(reply["refs"][1], json!({"state": "idle"}), "{name}");

        rig.sql(close);
        assert_eq!(
            busy(&rig).await["refs"][0],
            json!({"state": "idle"}),
            "{name}"
        );
    }
}

#[tokio::test]
async fn delegated_work_takes_precedence_over_a_queued_send_and_names_newest_items() {
    let rig = Rig::new();
    let _answer = rig.store.begin_move_sensitive_answer("head-ask").unwrap();
    assert_eq!(busy(&rig).await["refs"][0]["reason_code"], "send_queued");

    rig.sql(
        "INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms) VALUES
         ('sk_1','head','Oldest only','running',1),('sk_2','head','Old project','running',2),
         ('sk_3','head','Recent project','running',3),('sk_4','head','New project','running',4);",
    );
    let reply = busy(&rig).await;
    let owner = &reply["refs"][0];
    assert_eq!(owner["reason_code"], "delegated_work_open");
    let reason = owner["reason"].as_str().unwrap();
    assert!(reason.contains("(4)"));
    assert!(!reason.contains("Oldest only"));
    assert!(
        reason.contains("sidekick: New project; sidekick: Recent project; sidekick: Old project")
    );
}

#[tokio::test]
async fn agent_data_busy_detail_vectors_match_open_work_and_respect_entry_limit() {
    let rig = Rig::new();
    let door = Door::default();
    let method = "agent_data.busy";
    let params = json!({"refs": [{"ref_kind": "agent", "ref": AGENT}]});
    rig.sql(
        "INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms)
         VALUES('sk_01','head','Check the fixtures','running',1);",
    );
    let one = rig.call(&door, method, &params).await.unwrap();
    let open_work = || build_open_work(&rig.store, json!({"agentId": AGENT})).unwrap();
    assert_eq!(one["refs"][0]["detail"], open_work());
    assert_eq!(one["refs"][0]["detail"]["total"], 1);
    assert_eq!(
        one["refs"][0]["detail"]["open_work"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let title = r#"Inspect "résumé" in \fixtures. "#.repeat(14);
    for i in 2..=55 {
        rig.conn()
            .execute(
                "INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms)
                 VALUES(?1,?2,?3,'running',?4)",
                rusqlite::params![format!("sk_{i:02}"), AGENT, title, i],
            )
            .unwrap();
    }
    let capped = rig.call(&door, method, &params).await.unwrap();
    let app = open_work();
    let app_items = app["open_work"].as_array().unwrap();
    let entry = &capped["refs"][0];
    let detail = &entry["detail"];
    let items = detail["open_work"].as_array().unwrap();
    assert!(!items.is_empty() && items.len() < app_items.len());
    assert_eq!(items, &app_items[..items.len()]);
    assert_eq!(detail["total"], 55);
    assert_eq!(detail["total"], app["total"]);
    assert_eq!(detail["truncated"], true);
    assert!(serde_json::to_vec(entry).unwrap().len() < 6 * 1024);
    let mut over = entry.clone();
    over["detail"]["open_work"]
        .as_array_mut()
        .unwrap()
        .push(app_items[items.len()].clone());
    assert!(serde_json::to_vec(&over).unwrap().len() >= 6 * 1024);

    let samples: Vec<_> = [("one-item", one), ("truncated", capped)]
        .into_iter()
        .map(|(name, result)| {
            serde_json::from_value::<BusyReply>(result.clone()).unwrap();
            json!({
                "name": name,
                "request": {"method": method, "params": params},
                "reply": {"result": result},
            })
        })
        .collect();
    pin_busy_detail_vectors(&samples);
}

fn pin_busy_detail_vectors(samples: &[Value]) {
    let checked_in = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/agent-data-busy-detail-v1");
    let update = std::env::var_os("UPDATE_AGENT_DATA_BUSY_DETAIL_VECTORS").is_some();
    let root = if update {
        let output = std::env::var_os("AGENT_DATA_BUSY_DETAIL_VECTORS_OUTPUT")
            .map(PathBuf::from)
            .unwrap_or(checked_in);
        fs::create_dir_all(&output).unwrap();
        output
    } else {
        checked_in
    };
    let replies = format!("{}\n", serde_json::to_string_pretty(samples).unwrap());
    let sums = format!("{:x}  replies.json\n", Sha256::digest(replies.as_bytes()));
    for (name, bytes) in [("replies.json", replies), ("SHA256SUMS", sums)] {
        let path = root.join(name);
        if update {
            fs::write(&path, &bytes).unwrap();
        }
        assert_eq!(fs::read_to_string(path).unwrap(), bytes, "{name}");
    }
}
