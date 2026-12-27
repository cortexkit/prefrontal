use crate::manager_runtime::quota_wait_notice::parsed;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use prefrontal_core_store::{user_notice::UserNotice, ScratchDir};
use rusqlite::{params, Connection};
use serde_json::json;
use std::sync::Arc;

async fn scan(
    store: &AlfonsoCoreStore,
    now: i64,
) -> Result<(), prefrontal_core_store::CoreStoreError> {
    crate::manager_runtime::quota_wait_notice::scan(store, now, async {
        store.list_non_terminal_tasks()
    })
    .await
}

fn fixture(label: &str) -> (ScratchDir, Arc<AlfonsoCoreStore>, Connection) {
    let dir = ScratchDir::new(label);
    let path = dir.join("store.sqlite");
    let store = prefrontal_core_store::open_migrated_for_tests(
        &prefrontal_core_store::dev_descriptor(label, path.to_string_lossy()),
    )
    .unwrap();
    let conn = Connection::open(path).unwrap();
    (dir, Arc::new(store), conn)
}

/// The part of the notice that names the next check.
fn tried_again(next: i64, now: i64) -> String {
    format!(
        "The next try is at {}, and the work goes on by itself.",
        prefrontal_core_store::local_time::dated_time(next, now)
    )
}

fn rows(store: &AlfonsoCoreStore, conn: &Connection) -> Vec<UserNotice> {
    let ids: Vec<i64> = conn
        .prepare("SELECT id FROM user_notice WHERE key GLOB 'quota-wait:*' ORDER BY id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    ids.into_iter()
        .map(|id| store.get_user_notice(id).unwrap().unwrap())
        .collect()
}

fn evidence(reason: &str, next: i64, model: Option<&str>) -> String {
    let mut wait = json!({"reason":reason,"retry_at":next,"deadline":i64::MAX});
    if let Some(route) = model {
        wait["pinned_route"] = json!({"route":route,"resets_at_ms":next,"started_at_ms":100});
    }
    json!({"routingWait":wait}).to_string()
}

fn consult(conn: &Connection, id: &str, kind: &str, reason: &str, model: Option<&str>) {
    conn.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,
        resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional,routing_wait_json,routing_retry_at)
        VALUES(?1,?2,'primary','head','/fixture','{}','{}','classify',0,-1,100,100,'/fixture','fixture',0,?3,500000)",
        params![id, kind, evidence(reason, 2_000_000, model)]).unwrap();
}

fn launch(conn: &Connection, id: &str, reason: &str, model: &str) {
    let wait = parsed(&evidence(reason, 1_800_000, None))["routingWait"].clone();
    let progress = json!({"masonAccountLaunchWait":{"since":100,"wait":wait,"params":{"model":model,"routing":{"modelPin":model}}}});
    conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,agent,substrate,task_state,status_snapshot,progress_json,model_json,time_created,time_updated)
        VALUES(?1,'head','mason','broca','pending','pending',?2,?3,100,100)", params![id,progress.to_string(),json!(model).to_string()]).unwrap();
}

#[tokio::test]
async fn quota_wait_scan_reads_durable_models_kinds_and_excludes_capacity_and_cooldowns() {
    let (_dir, store, conn) = fixture("quota-wait-sources");
    launch(&conn, "worker", "accounts_blocked", "provider/model");
    launch(&conn, "slots", "concurrency_full", "provider/slots");
    launch(&conn, "cooldown", "cooldown", "provider/cooldown");
    for reason in ["catalog_withdrawn", "routing_not_ready"] {
        launch(&conn, reason, reason, &format!("provider/{reason}"));
        consult(&conn, &format!("{reason}-seat"), "verdict", reason, None);
    }
    consult(
        &conn,
        "consult",
        "verdict",
        "quota_exhausted",
        Some("provider/model/high"),
    );
    consult(
        &conn,
        "spec",
        "spec",
        "account_pool_reserve_limited",
        Some("provider/other"),
    );
    consult(&conn, "unknown", "verdict", "account_pool_exhausted", None);
    launch(
        &conn,
        "unselected",
        "account_pool_exhausted",
        "provider/unselected",
    );
    conn.execute("UPDATE manager_task SET progress_json=json_remove(progress_json,'$.masonAccountLaunchWait.params.routing.modelPin') WHERE background_task_id='unselected'", []).unwrap();
    consult(
        &conn,
        "mixed",
        "verdict",
        "quota_or_cooldown_exhausted",
        None,
    );
    consult(
        &conn,
        "cool-pin",
        "verdict",
        "cooldown",
        Some("provider/cool"),
    );
    consult(
        &conn,
        "slot-pin",
        "verdict",
        "concurrency_full",
        Some("provider/slot"),
    );
    scan(&store, 900_099).await.unwrap();
    assert!(rows(&store, &conn).is_empty());
    scan(&store, 900_100).await.unwrap();
    let found = rows(&store, &conn);
    assert_eq!(found.len(), 4);
    let model = found
        .iter()
        .find(|n| n.title.contains("provider/model"))
        .unwrap();
    assert!(model
        .body
        .as_deref()
        .unwrap()
        .contains("2 tasks have waited since "));
    assert!(model
        .body
        .as_deref()
        .unwrap()
        .contains(&tried_again(1_800_000, 900_100)));
    assert!(found.iter().any(|n| n.title.contains("provider/other")));
    assert!(found
        .iter()
        .any(|n| n.title == "Work waits for room on a model."));
    assert!(!found
        .iter()
        .any(|n| n.title.contains("provider/unselected")));
    assert!(found.iter().all(|n| n.delivered_severity == "attention"
        && n.title.starts_with("Work waits for room on ")
        && n.body.as_ref().unwrap().contains(" waited since ")));
    scan(&store, 960_100).await.unwrap();
    assert_eq!(rows(&store, &conn), found);
}

#[tokio::test]
async fn quota_wait_periodic_pass_restart_updates_same_notice_then_resolves() {
    let (dir, store, conn) = fixture("quota-wait-restart");
    launch(&conn, "first", "account_pool_exhausted", "p/m");
    let runtime = crate::manager_runtime::ManagerRuntime::new_for_tests(
        store.clone(),
        dir.join("subc.json"),
        dir.join("store.sqlite"),
        dir.join("project"),
    );
    runtime.run_user_notice_push_pass_when_due(|| 900_100).await;
    let first = rows(&store, &conn).pop().unwrap();
    drop(runtime);
    let restarted = crate::manager_runtime::ManagerRuntime::new_for_tests(
        store.clone(),
        dir.join("subc.json"),
        dir.join("store.sqlite"),
        dir.join("project"),
    );
    restarted
        .run_user_notice_push_pass_when_due(|| 900_101)
        .await;
    assert_eq!(rows(&store, &conn), vec![first.clone()]);
    launch(&conn, "second", "account_limit_exhausted", "p/m");
    restarted
        .run_user_notice_push_pass_when_due(|| 960_101)
        .await;
    let update = rows(&store, &conn).pop().unwrap();
    assert_eq!(update.id, first.id);
    assert_eq!(update.key, first.key);
    assert_eq!(update.update_count, 2);
    assert!(update.body.unwrap().contains("2 tasks have waited"));
    conn.execute("UPDATE manager_task SET finalized_at=1000000,task_state='completed',recovery_state='terminal'", []).unwrap();
    restarted
        .run_user_notice_push_pass_when_due(|| 1_020_101)
        .await;
    assert_eq!(rows(&store, &conn)[0].resolved_at, Some(1_020_101));
    launch(&conn, "third", "accounts_blocked", "p/m");
    conn.execute("UPDATE manager_task SET progress_json=json_set(progress_json,'$.masonAccountLaunchWait.since',1100000) WHERE background_task_id='third'", []).unwrap();
    restarted
        .run_user_notice_push_pass_when_due(|| 1_100_101)
        .await;
    assert!(rows(&store, &conn)[0].resolved_at.is_some());
    restarted
        .run_user_notice_push_pass_when_due(|| 2_000_000)
        .await;
    let reopened = rows(&store, &conn).pop().unwrap();
    assert_eq!(reopened.id, first.id);
    assert_eq!(reopened.resolved_at, None);
    assert_eq!(reopened.update_count, 3);
}

#[tokio::test]
async fn quota_wait_retained_send_effect_and_pause_count_once_and_later_admission_resolves() {
    let (_dir, store, conn) = fixture("quota-wait-retained");
    launch(&conn, "worker", "account_pool_exhausted", "p/m");
    let progress = json!({"slot_prompt":{
        "text":"work", "effect_id":"send", "queued_at":100, "run_started_at":null,
        "refused_sends":[{"effect_id":"send", "session_id":"session",
            "recorded":{"send_id":"send", "request":{"account_route":{"provider":"p","model":"m"}}},
            "first_refused_at":100,"retry_at":2_000_000,"attempts":0,
            "refusal":{"code":"account_limit_exhausted","detail":{}}}]}});
    conn.execute("UPDATE manager_task SET task_state='running',status_snapshot='running',session_id='session',progress_json=?1", [progress.to_string()]).unwrap();
    conn.execute("INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,error_json,created_at,next_reconcile_at,hold_reason)
        VALUES('send','worker','prompt_session','session','broca',0,'{}','outcome_unknown',?1,100,1900000,'account_wait')",
        [evidence("account_limit_exhausted", 1_900_000, None)]).unwrap();
    assert!(store
        .record_task_account_pause("worker", "head", "fixture", "account_limit_exhausted", 200)
        .unwrap());
    scan(&store, 900_100).await.unwrap();
    let notice = rows(&store, &conn).pop().unwrap();
    assert!(notice
        .body
        .as_ref()
        .unwrap()
        .contains("One task has waited since "));
    assert!(notice
        .body
        .as_ref()
        .unwrap()
        .contains(&tried_again(900_200, 900_100)));
    conn.execute(
        "UPDATE manager_task SET substrate_run_json=?1",
        [json!({"last_account_admission_at":300,"latest_run_id":"new-run"}).to_string()],
    )
    .unwrap();
    scan(&store, 960_100).await.unwrap();
    assert_eq!(rows(&store, &conn)[0].resolved_at, Some(960_100));
}

#[tokio::test]
async fn quota_wait_prepared_attempt_and_head_continuation_join_same_model() {
    let (_dir, store, conn) = fixture("quota-wait-attempt-head");
    consult(&conn, "consult", "verdict", "account_limit_exhausted", None);
    conn.execute(
        "UPDATE consult SET routing_wait_json=NULL,routing_retry_at=NULL",
        [],
    )
    .unwrap();
    conn.execute("INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
        payload_digest,registry_context_json,session_id,send_id,state,next_action_at,created_at,error_json)
        VALUES('attempt','consult','verdict','classify',-1,'classify',1,0,?1,?2,'attempt-session','attempt-send','prepared',1800000,100,?3)",
        params!["0".repeat(64),json!({"routeKey":"p/m/high"}).to_string(),evidence("account_limit_exhausted",1_800_000,None)]).unwrap();
    store
        .register_inbox_test_head("head", "broca", "head-session")
        .unwrap();
    conn.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
        VALUES('head','broca','broca','head-session','/fixture',?1,?2,'fixture',0,0,0)",
        params![json!({"provider":"p","model":"old"}).to_string(),json!({"model":{"provider":"p","model":"m"}}).to_string()]).unwrap();
    conn.execute("INSERT INTO runner_head_observation(agent_id,observation_json) VALUES('head',?1)",
        [json!({"last_turn_end_ms":100,"latest_started_run":"old-run",
            "account_wait_continuation":{"run_id":"old-run","due_at_ms":2_000_000,"provider_code":"account_limit_exhausted","account_ref":null}}).to_string()]).unwrap();
    scan(&store, 900_100).await.unwrap();
    let found = rows(&store, &conn);
    assert_eq!(found.len(), 1);
    assert!(found[0].title.contains("p/m"));
    assert!(found[0]
        .body
        .as_ref()
        .unwrap()
        .contains("2 tasks have waited since "));
    assert!(found[0]
        .body
        .as_ref()
        .unwrap()
        .contains(&tried_again(1_800_000, 900_100)));
    conn.execute("UPDATE llm_attempt SET state='sent'", [])
        .unwrap();
    conn.execute("UPDATE runner_head_observation SET observation_json=json_set(observation_json,'$.latest_started_run','new-run')", []).unwrap();
    scan(&store, 960_100).await.unwrap();
    assert_eq!(rows(&store, &conn)[0].resolved_at, Some(960_100));
}

#[tokio::test]
async fn quota_wait_of_a_head_names_a_next_check_that_is_still_to_come() {
    let (_dir, store, conn) = fixture("quota-wait-head-next-check");
    store
        .register_inbox_test_head("head", "opencode", "head-session")
        .unwrap();
    conn.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
        VALUES('head','runner','opencode','head-session','/fixture',?1,'{}','plan',0,0)",
        [json!({"provider":"p","model":"m"}).to_string()]).unwrap();
    conn.execute(
        "INSERT INTO runner_head_observation(agent_id,observation_json) VALUES('head',?1)",
        [json!({"last_turn_end_ms":0,"account_wait_continuation":{
            "run_id":"run","provider_code":"account_limit_exhausted","due_at_ms":900_000}})
        .to_string()],
    )
    .unwrap();
    for (now, next, updates) in [
        (900_000, 1_800_000, 1),
        (1_799_999, 1_800_000, 1),
        (1_800_000, 2_700_000, 2),
    ] {
        scan(&store, now).await.unwrap();
        let notice = rows(&store, &conn).pop().unwrap();
        let expected = tried_again(next, now);
        assert!(notice.body.unwrap().contains(&expected), "at {now}");
        assert_eq!(notice.update_count, updates, "at {now}");
    }
}

#[tokio::test]
async fn quota_wait_head_scan_loads_models_only_for_current_quota_waits() {
    let (_dir, store, conn) = fixture("quota-wait-narrow-heads");
    let wait = |run: &str, code: &str| {
        json!({
            "run_id": run, "provider_code": code, "due_at_ms": 1_800_000,
        })
    };
    for (id, observation) in [
        ("ordinary", json!({"last_turn_end_ms":100})),
        (
            "stale",
            json!({"last_turn_end_ms":100,"latest_started_run":"new","account_wait_continuation":wait("old", "quota_exhausted")}),
        ),
        (
            "capacity",
            json!({"last_turn_end_ms":100,"account_wait_continuation":wait("run", "concurrency_full")}),
        ),
        (
            "no-turn-end",
            json!({"account_wait_continuation":wait("run", "quota_exhausted")}),
        ),
        (
            "waiting",
            json!({"last_turn_end_ms":100,"account_wait_continuation":wait("run", "quota_exhausted")}),
        ),
    ] {
        let session = format!("session-{id}");
        store
            .register_inbox_test_head(id, "opencode", &session)
            .unwrap();
        // A BLOB in a TEXT column fails a Rust String read. The plans of
        // ignored heads must not be fetched at all, even if unreadable.
        conn.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
            VALUES(?1,'runner','opencode',?2,'/fixture',CASE WHEN ?1='waiting' THEN ?3 ELSE x'ff' END,
                CASE WHEN ?1='waiting' THEN '{}' ELSE x'ff' END,'plan',0,0)",
            params![id, session, json!({"provider":"p","model":"fallback"}).to_string()]).unwrap();
        conn.execute(
            "INSERT INTO runner_head_observation(agent_id,observation_json) VALUES(?1,?2)",
            params![id, observation.to_string()],
        )
        .unwrap();
    }
    scan(&store, 900_100).await.unwrap();
    let found = rows(&store, &conn);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].title, "Work waits for room on p/fallback.");
    assert!(found[0]
        .body
        .as_deref()
        .unwrap()
        .contains("One task has waited since "));
    conn.execute("UPDATE runner_head_observation SET observation_json=json_set(observation_json,'$.latest_started_run','next') WHERE agent_id='waiting'", []).unwrap();
    scan(&store, 960_100).await.unwrap();
    assert_eq!(rows(&store, &conn)[0].resolved_at, Some(960_100));
}
