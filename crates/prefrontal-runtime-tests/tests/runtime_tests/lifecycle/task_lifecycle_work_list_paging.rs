use std::collections::HashSet;
use std::sync::Arc;

use rusqlite::{params, Connection};
use serde_json::{json, Value};

use crate::manager_runtime::ManagerRuntime;
use crate::work_view_render;

fn fixture(count: usize) -> (prefrontal_test_support::ScratchDir, Arc<ManagerRuntime>) {
    let scratch = prefrontal_test_support::ScratchDir::new("work-list-paging");
    let db = scratch.path().join("store.db");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "work-list-paging",
            db.to_string_lossy().into_owned(),
        ))
        .unwrap();
    let connection = Connection::open(&db).unwrap();
    let now = crate::clock::now_ms();
    connection
        .execute_batch(
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
        VALUES ('host-a','remote','paired'),('host-b','remote','paired');",
        )
        .unwrap();
    connection.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
        residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
        VALUES ('paging-head','Paging head','t','head','paging-project','host-a','pi',
          '{\"connection_epoch\":1,\"generation\":1,\"project_root\":\"/project\",\"registration_id\":\"reg-a\",\"route\":\"pi_plugin\",\"session\":\"owner\",\"v\":1}',0,'live',1,1)", []).unwrap();
    let declaration = format!(
        "<alfonso_background_result>{}</alfonso_background_result>",
        json!({"status":"completed","changed_files":[],"commit_sha":"","verified":[],
            "notes":[format!("history-only-secret:{}", "x".repeat(16_000))]})
    );
    for n in 0..count {
        let item = format!("wi_page_{n:04}");
        let task = format!("bg_page_{n:04}");
        connection.execute(
            "INSERT INTO work_items (id,type,title,status,origin_directory,created_at,updated_at)
             VALUES (?1,'task',?2,'in_progress','/project',?3,?3)",
            params![item, format!("Finished report {n}"), now],
        ).unwrap();
        connection
            .execute(
                "INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,
             task_state,status_snapshot,time_created,time_updated,started_at,completed_at)
             VALUES (?1,'owner','/project','completed','completed',?2,?2,?2,?2)",
                params![task, now],
            )
            .unwrap();
        connection.execute(
            "INSERT INTO work_item_executions (id,work_item_id,background_task_id,created_at,origin_directory)
             VALUES (?1,?2,?3,?4,'/project')",
            params![format!("wex_page_{n:04}"), item, task, now],
        ).unwrap();
        connection.execute(
            "INSERT INTO manager_task_result (background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
             VALUES (?1,1,?2,?3,'worker')",
            params![task, declaration, now],
        ).unwrap();
    }
    let runtime = Arc::new(ManagerRuntime::new_for_tests(
        Arc::new(store),
        scratch.path().join("connection.json"),
        db,
        scratch.path().to_path_buf(),
    ));
    (scratch, runtime)
}

async fn list(runtime: &Arc<ManagerRuntime>, filters: &Value, after: Option<&str>) -> Value {
    let mut params = filters.clone();
    params["callerDirectory"] = json!("/project");
    params["callerSessionID"] = json!("owner");
    if let Some(after) = after {
        params["after"] = json!(after);
    }
    runtime.dispatch("work.list_scoped", params).await.unwrap()
}

#[tokio::test]
async fn work_list_pauses_are_batched_and_rendered() {
    let (scratch, runtime) = fixture(4);
    Connection::open(scratch.path().join("store.db"))
        .unwrap()
        .execute_batch(
            "UPDATE manager_task SET completed_at=NULL, task_state='running', status_snapshot='running';
             INSERT INTO manager_task_pause (background_task_id,paused_by,paused_at,reason,resumed_at)
               VALUES ('bg_page_0000','owner',1234,'Hold',NULL),
                      ('bg_page_0002','owner',1000,'Resumed',1100),
                      ('bg_page_0003','owner',1200,'Hold',NULL);
             INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,task_id,
               parent_session_id,question,asked_at)
               VALUES ('ask_paused','parent_session','worker','bg_page_0003','owner','Choose?',1);",
        )
        .unwrap();
    let before = runtime.store.task_pause_read_count();
    let page = list(&runtime, &json!({}), None).await;
    assert_eq!(runtime.store.task_pause_read_count() - before, 1);
    let entries = page["entries"].as_array().unwrap();
    let entry = |id: &str| entries.iter().find(|entry| entry["id"] == id).unwrap();
    assert_eq!(
        entry("wi_page_0000")["pause"],
        json!({
            "backgroundTaskId":"bg_page_0000", "pausedAt":1234
        })
    );
    assert!(entry("wi_page_0001").get("pause").is_none());
    assert!(entry("wi_page_0002").get("pause").is_none());
    assert_eq!(entry("wi_page_0003")["pause"]["pausedAt"], 1200);
    let rendered = work_view_render::dispatch(
        work_view_render::OP_RENDER_SCOPED_LIST,
        &json!({"value":page,"now_ms":crate::clock::now_ms()}),
    )
    .unwrap();
    let text = rendered["rendered_text"].as_str().unwrap();
    let line = |id: &str| text.lines().find(|line| line.contains(id)).unwrap();
    assert!(line("wi_page_0000").contains("running · paused"));
    assert!(!line("wi_page_0001").contains("paused"));
    assert!(!line("wi_page_0002").contains("paused"));
    assert!(line("wi_page_0003").contains("paused"));
}

#[tokio::test]
async fn waiting_status_and_list_follow_launch_owner_across_host_and_session_change() {
    let (scratch, runtime) = fixture(3);
    let c = Connection::open(scratch.path().join("store.db")).unwrap();
    c.execute_batch("UPDATE manager_task SET task_state='error',status_snapshot='error'
        WHERE background_task_id='bg_page_0001';
        UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled'
        WHERE background_task_id='bg_page_0002';
        DELETE FROM manager_task_result WHERE background_task_id IN ('bg_page_0001','bg_page_0002');
        UPDATE agent SET residence_machine_id='host-b',residence_address_json=json_set(residence_address_json,'$.session','new-owner')
        WHERE agent_id='paging-head';").unwrap();
    let page = runtime
        .dispatch(
            "work.list_scoped",
            json!({"callerDirectory":"/project",
        "callerSessionID":"new-owner","waiting":true}),
        )
        .await
        .unwrap();
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(
        entries.len(),
        3,
        "completed, failed and cancelled launches all require their owner's decision"
    );
    let now = (crate::clock::now_ms() + 3 * 60 * 60 * 1_000) as u64;
    assert_eq!(
        crate::status_line::agent_review_status_token(&runtime.store, "paging-head", now).unwrap(),
        "WK R3"
    );
    assert!(entries
        .iter()
        .any(|entry| entry["kind"] == "failed, nothing to merge"));
    assert!(entries.iter().any(|entry| entry["kind"] == "cancelled"));
    let rendered = work_view_render::dispatch(
        work_view_render::OP_RENDER_SCOPED_LIST,
        &json!({"value":page,"now_ms":now}),
    )
    .unwrap();
    assert!(rendered["rendered_text"]
        .as_str()
        .unwrap()
        .contains("cancelled"));
}

#[tokio::test]
async fn waiting_status_and_list_do_not_share_counts_between_agents_in_one_root() {
    let (scratch, runtime) = fixture(1);
    let c = Connection::open(scratch.path().join("store.db")).unwrap();
    c.execute_batch("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
        residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
        VALUES ('second-head','Second head','t','head','second-project','host-a','pi',
          '{\"connection_epoch\":1,\"generation\":1,\"project_root\":\"/project\",\"registration_id\":\"reg-b\",\"route\":\"pi_plugin\",\"session\":\"second-owner\",\"v\":1}',0,'live',1,1);
        INSERT INTO work_items(id,type,title,status,created_at,updated_at)
          VALUES ('wi_second','task','Second head work','in_progress',1,100);
        INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,
          task_state,status_snapshot,time_created,time_updated,completed_at)
          VALUES ('bg_second','second-owner','/project','error','error',1,100,100);
        INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
          VALUES ('wex_second','wi_second','bg_second',1,'/project');").unwrap();
    let now = (crate::clock::now_ms() + 3 * 60 * 60 * 1_000) as u64;
    for (agent, session, id) in [
        ("paging-head", "owner", "wi_page_0000"),
        ("second-head", "second-owner", "wi_second"),
    ] {
        let page = runtime
            .dispatch(
                "work.list_scoped",
                json!({"callerDirectory":"/project",
            "callerSessionID":session,"waiting":true}),
            )
            .await
            .unwrap();
        assert_eq!(page["entries"].as_array().unwrap().len(), 1);
        assert_eq!(page["entries"][0]["id"], id);
        assert_eq!(
            crate::status_line::agent_review_status_token(&runtime.store, agent, now).unwrap(),
            "WK R1"
        );
    }
}

#[tokio::test]
async fn default_work_list_pages_only_open_items_and_asks() {
    let (scratch, runtime) = fixture(60);
    Connection::open(scratch.path().join("store.db"))
        .unwrap()
        .execute_batch(
            "UPDATE work_items SET status='done' WHERE id='wi_page_0000';
             UPDATE work_items SET status='cancelled', cancellation_reason=CASE id
               WHEN 'wi_page_0001' THEN 'cancelled'
               WHEN 'wi_page_0002' THEN 'rejected' ELSE 'discarded' END
               WHERE id IN ('wi_page_0001','wi_page_0002','wi_page_0003');
             INSERT INTO work_items (id,type,title,status,origin_directory,created_at,updated_at)
               VALUES ('wi_legacy_settled','task','Legacy settled','settled','/project',1,1);
             UPDATE manager_task SET completed_at=NULL, task_state=CASE background_task_id
               WHEN 'bg_page_0005' THEN 'pending' ELSE 'running' END
               WHERE background_task_id BETWEEN 'bg_page_0004' AND 'bg_page_0007';
             INSERT INTO manager_task_pause (background_task_id,paused_by,paused_at,reason)
               VALUES ('bg_page_0006','owner',1,'Hold');
             INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,
               status_snapshot,time_created,time_updated)
               VALUES ('bg_standalone_ask','owner','/project','running',1,1);
             INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,task_id,
                parent_session_id,question,asked_at)
                VALUES ('ask_attached','parent_session','worker','bg_page_0007','owner','Choose?',1),
                       ('ask_standalone','parent_session','worker','bg_standalone_ask','owner','Choose?',1);
             DELETE FROM manager_task_result WHERE background_task_id IN
               ('bg_page_0054','bg_page_0056','bg_page_0057');
             UPDATE manager_task SET finalized_at=time_updated WHERE background_task_id='bg_page_0055';
             UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled'
               WHERE background_task_id='bg_page_0056';
             UPDATE manager_task SET task_state='error',status_snapshot='error'
               WHERE background_task_id='bg_page_0057';
             UPDATE work_item_executions SET terminal_state='settled'
               WHERE background_task_id='bg_page_0058';
             UPDATE manager_task SET finalized_at=time_updated,
               progress_json='{\"follow_up_failure\":{\"reason\":\"module_warming\"}}'
               WHERE background_task_id='bg_page_0059';",
        )
        .unwrap();

    let page = list(&runtime, &json!({}), None).await;
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 50);
    assert_eq!(page["remaining"], 1, "terminal rows must not count as more");
    let rendered = work_view_render::dispatch(
        work_view_render::OP_RENDER_SCOPED_LIST,
        &json!({"value":page,"now_ms":crate::clock::now_ms()}),
    )
    .unwrap();
    assert!(rendered["rendered_text"]
        .as_str()
        .unwrap()
        .contains("50 shown, 1 more."));
    let mut expected = (4..54)
        .map(|n| format!("wi_page_{n:04}"))
        .collect::<HashSet<_>>();
    expected.insert("ask_standalone".to_owned());
    for (entry, status) in entries.iter().zip([
        "answer_ask",
        "running",
        "pending",
        "running",
        "answer_ask",
        "delivered",
    ]) {
        assert_eq!(entry["status"], status, "{entry}");
    }
    let after = page["continuation"].as_str().unwrap();
    let tail = list(&runtime, &json!({}), Some(after)).await;
    let tail_entries = tail["entries"].as_array().unwrap();
    assert_eq!(tail_entries.len(), 1);
    assert_eq!(tail["remaining"], 0);
    assert!(tail["continuation"].is_null());
    for entry in entries.iter().chain(tail_entries) {
        assert!(expected.remove(entry["id"].as_str().unwrap()), "{entry}");
    }
    assert!(expected.is_empty(), "missing items: {expected:?}");

    let history = list(&runtime, &json!({"all":true}), None).await;
    assert_eq!(history["remaining"], 10);
    let after = history["continuation"].as_str().unwrap();
    let rendered = work_view_render::dispatch(
        work_view_render::OP_RENDER_SCOPED_LIST,
        &json!({"value":history,"now_ms":crate::clock::now_ms()}),
    )
    .unwrap();
    assert!(rendered["rendered_text"]
        .as_str()
        .unwrap()
        .lines()
        .last()
        .unwrap()
        .contains("\"all\":true"));
    let tail = list(&runtime, &json!({"all":true}), Some(after)).await;
    assert_eq!(tail["remaining"], 0);
    assert!(tail["continuation"].is_null());
    let entries = tail["entries"].as_array().unwrap();
    let status = |id: &str| {
        entries.iter().find(|row| row["id"] == id).unwrap()["status"]
            .as_str()
            .unwrap()
    };
    assert_eq!(status("wi_page_0000"), "done");
    assert_eq!(status("wi_page_0054"), "completed");
    assert_eq!(status("wi_page_0055"), "completed");
    assert_eq!(status("wi_page_0056"), "cancelled");
    assert_eq!(status("wi_page_0057"), "error");
    assert!(entries.iter().all(|row| row["id"] != "wi_legacy_settled"));
    let mismatched = runtime
        .dispatch(
            "work.list_scoped",
            json!({"callerDirectory":"/project","callerSessionID":"owner","after":after}),
        )
        .await
        .unwrap_err();
    assert_eq!(mismatched.code, "invalid_request");

    let waiting = list(&runtime, &json!({"waiting":true}), None).await;
    let waiting_entries = waiting["entries"].as_array().unwrap();
    assert_eq!(waiting["remaining"], 0);
    assert_eq!(waiting_entries.len(), 49);
    for (entry, (id, kind)) in waiting_entries.iter().zip([
        ("wi_page_0057", "failed, nothing to merge"),
        ("wi_page_0056", "cancelled"),
        ("wi_page_0054", "finished without a delivery"),
    ]) {
        assert_eq!(entry["id"], id);
        assert_eq!(entry["kind"], kind);
    }
    for (entry, n) in waiting_entries[3..].iter().zip((8..54).rev()) {
        assert_eq!(entry["id"], format!("wi_page_{n:04}"));
        assert_eq!(entry["status"], "delivered");
    }
}

#[tokio::test]
async fn default_work_list_shows_a_queued_campaign_retry_before_its_execution_links() {
    let (scratch, runtime) = fixture(4);
    let connection = Connection::open(scratch.path().join("store.db")).unwrap();
    connection.execute_batch(
        "INSERT INTO consult (consult_id,caller_kind,caller_session,caller_directory,
           prompt_json,resolved_scope_json,phase,created_at,updated_at,
           caller_origin_dir,caller_project_id,caller_project_id_provisional)
           VALUES ('ct_retry','session','owner','/project','{}','{}','done',1,1,'/project','pj_page',0);
         UPDATE work_items SET campaign_id='ct_retry',campaign_revision=1;
         UPDATE manager_task SET finalized_at=time_updated WHERE background_task_id<>'bg_page_0003';
         UPDATE manager_task SET task_state='running',status_snapshot='running',completed_at=NULL
           WHERE background_task_id='bg_page_0003';
         INSERT INTO work_dispatch_intent (intent_id,item_id,campaign_id,campaign_revision,ordinal,
           bg_task_id,launch_payload_json,launch_payload_hash,state,created_at,superseded_at)
           SELECT id, id, 'ct_retry', 1, 2, 'bg_retry_' || id, '{}', 'hash', 'pending',
             created_at + CASE WHEN id='wi_page_0002' THEN -1 ELSE 1 END,
             CASE WHEN id='wi_page_0001' THEN created_at + 2 ELSE NULL END
           FROM work_items;",
    ).unwrap();

    let page = list(&runtime, &json!({}), None).await;
    assert_eq!(page["remaining"], 0);
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2, "{page}");
    assert_eq!(entries[0]["id"], "wi_page_0003");
    assert_eq!(entries[0]["status"], "running");
    assert_eq!(entries[1]["id"], "wi_page_0000");
    assert_eq!(entries[1]["status"], "pending");
    assert_eq!(entries[1]["executionId"], "bg_retry_wi_page_0000");
}

#[tokio::test]
async fn list_paging_500_finished_items_fits_and_visits_every_item_once() {
    let (scratch, runtime) = fixture(500);
    for filters in [
        json!({}),
        json!({"waiting":true}),
        json!({"waiting":false}),
        json!({"all":true}),
        json!({"blocked":false}),
    ] {
        let mut after = None;
        let mut seen = HashSet::new();
        loop {
            let reply = list(&runtime, &filters, after.as_deref()).await;
            let bytes = serde_json::to_vec(&reply).unwrap().len();
            if after.is_none() {
                eprintln!("500 finished items filters={filters} reply_bytes={bytes}");
            }
            assert!(bytes < 64 * 1024, "list reply is {bytes} bytes");
            let rendered = work_view_render::dispatch(
                work_view_render::OP_RENDER_SCOPED_LIST,
                &json!({"value":reply,"now_ms":crate::clock::now_ms()}),
            )
            .unwrap();
            assert!(rendered["rendered_text"].as_str().unwrap().len() < 64 * 1024);
            if after.is_none() {
                eprintln!(
                    "500 finished items filters={filters} rendered_text_bytes={}",
                    rendered["rendered_text"].as_str().unwrap().len()
                );
            }
            let entries = reply["entries"].as_array().expect("compact list entries");
            assert!(!entries.is_empty());
            assert!(entries.len() < 500, "store must return only one page");
            for entry in entries {
                assert!(
                    seen.insert(entry["id"].as_str().unwrap().to_owned()),
                    "duplicate entry"
                );
            }
            assert_eq!(
                reply["remaining"].as_u64().unwrap() as usize,
                500 - seen.len()
            );
            after = reply["continuation"].as_str().map(str::to_owned);
            if after.is_none() {
                break;
            }
        }
        assert_eq!(seen.len(), 500);
    }
    let connection = Connection::open(scratch.path().join("store.db")).unwrap();
    let sql = format!(
        "EXPLAIN QUERY PLAN {} SELECT * FROM remaining ORDER BY priority,at DESC,key DESC LIMIT 50",
        include_str!("../../../../prefrontal-core-store/src/work_list.sql")
    );
    let plan = connection
        .prepare(&sql)
        .unwrap()
        .query_map(
            params![
                "/project",
                "owner",
                None::<&str>,
                None::<bool>,
                None::<i64>,
                false,
                None::<i64>,
                None::<i64>,
                None::<i64>
            ],
            |row| row.get::<_, String>(3),
        )
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join("\n");
    for index in [
        "work_list_item_origin_idx",
        "work_list_execution_origin_idx",
        "work_list_consult_directory_idx",
        "work_list_campaign_idx",
        "work_list_latest_execution_idx",
    ] {
        assert!(plan.contains(index), "missing {index}: {plan}");
    }
    connection
        .execute(
            "INSERT INTO consult (consult_id,caller_kind,caller_session,caller_directory,
        prompt_json,resolved_scope_json,phase,created_at,updated_at,
        caller_origin_dir,caller_project_id,caller_project_id_provisional)
        VALUES ('ct_page','session','owner','/project','{}','{}','done',1,1,'/project','pj_page',0)",
            [],
        )
        .unwrap();
    connection
        .execute_batch(
            "UPDATE work_items SET campaign_id='ct_page';
             UPDATE work_items SET status='done' WHERE id='wi_page_0000';",
        )
        .unwrap();
    let mut after = None;
    let mut seen = HashSet::new();
    loop {
        let reply = list(&runtime, &json!({"campaignID":"ct_page"}), after.as_deref()).await;
        assert!(serde_json::to_vec(&reply).unwrap().len() < 64 * 1024);
        for entry in reply["entries"].as_array().unwrap() {
            if entry["id"] == "wi_page_0000" {
                assert_eq!(entry["status"], "done");
            }
            assert!(seen.insert(entry["id"].as_str().unwrap().to_owned()));
        }
        after = reply["continuation"].as_str().map(str::to_owned);
        if after.is_none() {
            break;
        }
    }
    assert_eq!(seen.len(), 500);
}

#[tokio::test]
async fn list_paging_never_returns_or_renders_full_execution_history() {
    let (scratch, runtime) = fixture(4);
    let reply = list(&runtime, &json!({}), None).await;
    let wire = serde_json::to_string(&reply).unwrap();
    assert!(
        !wire.contains("history-only-secret"),
        "list returned a full declaration"
    );
    assert!(reply.get("standaloneLeaves").is_none());
    let rendered = work_view_render::dispatch(
        work_view_render::OP_RENDER_SCOPED_LIST,
        &json!({"value":reply,"now_ms":crate::clock::now_ms()}),
    )
    .unwrap();
    let text = rendered["rendered_text"].as_str().unwrap();
    assert!(!text.contains("history-only-secret"));
    assert_eq!(
        text.lines()
            .filter(|line| line.contains("wi_page_0000"))
            .count(),
        1
    );
    let connection = Connection::open(scratch.path().join("store.db")).unwrap();
    connection.execute("UPDATE manager_task SET task_state='running',status_snapshot='running',completed_at=NULL
        WHERE background_task_id IN ('bg_page_0001','bg_page_0003')", []).unwrap();
    connection.execute("UPDATE manager_task SET finalized_at=time_updated WHERE background_task_id='bg_page_0002'", []).unwrap();
    connection
        .execute(
            "UPDATE work_items SET updated_at=CASE id WHEN 'wi_page_0001' THEN 10
        WHEN 'wi_page_0003' THEN 11 ELSE 1000 END",
            [],
        )
        .unwrap();
    connection.execute("INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,task_id,
        parent_session_id,question,asked_at) VALUES ('acc_page','parent_session','worker','bg_page_0003','owner','Choose?',11)", []).unwrap();
    let reply = list(&runtime, &json!({}), None).await;
    let entries = reply["entries"].as_array().unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["wi_page_0003", "wi_page_0001", "wi_page_0000"]
    );
    assert_eq!(entries[0]["status"], "answer_ask");
    assert_eq!(entries[0]["promptId"], "wi_page_0003");
    assert_eq!(entries[2]["status"], "delivered");
    let waiting = list(&runtime, &json!({"waiting":true}), None).await;
    assert_eq!(waiting["entries"].as_array().unwrap().len(), 1);
    assert_eq!(waiting["entries"][0]["id"], "wi_page_0000");
    connection.execute("UPDATE work_item_executions SET origin_directory='/foreign' WHERE work_item_id='wi_page_0000'", []).unwrap();
    assert_eq!(
        list(&runtime, &json!({}), None).await["entries"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let invalid = runtime
        .dispatch(
            "work.list_scoped",
            json!({"callerDirectory":"/project","after":"not-a-cursor"}),
        )
        .await
        .unwrap_err();
    assert_eq!(invalid.code, "invalid_request");
    connection
        .execute(
            "UPDATE work_items SET title=?1",
            ["\u{0001}\"\n😀".repeat(50_000)],
        )
        .unwrap();
    let bounded = list(&runtime, &json!({}), None).await;
    let rendered = work_view_render::dispatch(
        work_view_render::OP_RENDER_SCOPED_LIST,
        &json!({"value":bounded,"now_ms":crate::clock::now_ms()}),
    )
    .unwrap();
    assert!(serde_json::to_vec(&bounded).unwrap().len() < 64 * 1024);
    assert!(
        crate::tool_result_pages::model_visible_bytes(
            &json!({"content":[{"type":"text","text":rendered["rendered_text"]}]})
        ) < 64 * 1024
    );
}

#[tokio::test]
async fn list_page_preserves_merged_delivery_and_transitive_unblock_facts() {
    let (scratch, runtime) = fixture(1);
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .current_dir(&repo)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["config", "user.name", "Test"]);
    git(&["config", "user.email", "test@example.test"]);
    git(&["commit", "-q", "--allow-empty", "-m", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    git(&["checkout", "-q", "-b", "delivered"]);
    std::fs::write(repo.join("delivery.txt"), "delivered\n").unwrap();
    git(&["add", "delivery.txt"]);
    git(&["commit", "-q", "-m", "report"]);
    git(&["checkout", "-q", "main"]);
    git(&["merge", "-q", "--ff-only", "delivered"]);
    let worktree = crate::worktree::TaskWorktree {
        path: repo.join("reclaimed").to_string_lossy().into_owned(),
        branch: "delivered".into(),
        base_sha: base,
        repo_root: repo.to_string_lossy().into_owned(),
        hydrated_paths: Vec::new(),
        hydration_errors: Vec::new(),
        launch_hydration_omissions: Vec::new(),
        hydration_pending: false,
        pending_create: false,
        project_id_hint: None,
        execution_binding: None,
        uncommitted_parent_entries: Vec::new(),
        build_output_removed: None,
        checkout_sha: None,
        git_admin_id: None,
    };
    let connection = Connection::open(scratch.path().join("store.db")).unwrap();
    connection
        .execute(
            "UPDATE manager_task SET worktree_json=?1 WHERE background_task_id='bg_page_0000'",
            [serde_json::to_string(&worktree).unwrap()],
        )
        .unwrap();
    connection.execute("INSERT INTO consult (consult_id,caller_kind,caller_session,caller_directory,
        prompt_json,resolved_scope_json,phase,created_at,updated_at,
        caller_origin_dir,caller_project_id,caller_project_id_provisional)
        VALUES ('ct_facts','session','owner','/project','{}','{}','done',1,1,'/project','pj_page',0)", []).unwrap();
    connection.execute("UPDATE work_items SET campaign_id='ct_facts',campaign_role='s1' WHERE id='wi_page_0000'", []).unwrap();
    for (id, role) in [
        ("wi_dependent_1", "s2"),
        ("wi_dependent_2", "s3"),
        ("wi_still_blocked", "s4"),
        ("wi_other_blocker", "s9"),
        ("wi_done_bridge", "s5"),
        ("wi_already_ready", "s6"),
    ] {
        connection.execute("INSERT INTO work_items (id,type,title,status,campaign_id,campaign_role,created_at,updated_at)
            VALUES (?1,'task',?1,'open','ct_facts',?2,1,1)",params![id,role]).unwrap();
    }
    connection
        .execute(
            "UPDATE work_items SET status='done' WHERE id='wi_done_bridge'",
            [],
        )
        .unwrap();
    for (n, from, to) in [
        (0, "wi_page_0000", "wi_dependent_1"),
        (1, "wi_dependent_1", "wi_dependent_2"),
        (2, "wi_page_0000", "wi_still_blocked"),
        (3, "wi_other_blocker", "wi_still_blocked"),
        (4, "wi_page_0000", "wi_done_bridge"),
        (5, "wi_done_bridge", "wi_already_ready"),
    ] {
        connection
            .execute(
                "INSERT INTO work_item_deps (id,from_id,to_id,type,created_at)
            VALUES (?1,?2,?3,'blocks',1)",
                params![format!("dep_facts_{n}"), from, to],
            )
            .unwrap();
    }
    for waiting in [false, true] {
        let reply = list(&runtime, &json!({"waiting":waiting}), None).await;
        let entry = reply["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["id"] == "wi_page_0000")
            .unwrap();
        assert_eq!(entry["delivery"], "merged");
        assert_eq!(entry["readyToSettle"], true);
        assert_eq!(entry["branch"], "delivered");
        assert_eq!(entry["unblocks"], 2);
        assert_eq!(entry["unblocksAliases"], json!(["s2", "s3"]));
        let rendered = work_view_render::dispatch(
            work_view_render::OP_RENDER_SCOPED_LIST,
            &json!({"value":reply,"now_ms":crate::clock::now_ms()}),
        )
        .unwrap();
        let text = rendered["rendered_text"].as_str().unwrap();
        let line = text
            .lines()
            .find(|line| line.contains("wi_page_0000"))
            .unwrap();
        assert!(line.contains("merged · ready to settle"), "{text}");
        assert!(
            line.contains("settling unblocks 2 slices (s2, s3)"),
            "{text}"
        );
        assert!(line.contains("branch delivered"), "{text}");
        assert!(
            line.contains("bg_page_0000") && line.contains("age "),
            "{text}"
        );
    }
    connection
        .execute(
            "UPDATE manager_task SET task_state='error',status_snapshot='error',
        terminal_reason='worker_unresponsive' WHERE background_task_id='bg_page_0000'",
            [],
        )
        .unwrap();
    let failed = list(&runtime, &json!({"waiting":true}), None).await;
    assert_eq!(failed["entries"][0]["errorClass"], "worker_unresponsive");
    let text = work_view_render::dispatch(
        work_view_render::OP_RENDER_SCOPED_LIST,
        &json!({"value":failed,"now_ms":crate::clock::now_ms()}),
    )
    .unwrap();
    assert!(text["rendered_text"]
        .as_str()
        .unwrap()
        .contains("execution failure: worker_unresponsive"));

    // A failed worker can commit without ever submitting a declaration. The
    // waiting row must still inspect its branch instead of treating no result
    // snapshot as evidence that there is nothing to salvage.
    git(&["reset", "--hard", &worktree.base_sha]);
    connection
        .execute(
            "DELETE FROM manager_task_result WHERE background_task_id='bg_page_0000'",
            [],
        )
        .unwrap();
    let stranded = list(&runtime, &json!({"waiting":true}), None).await;
    assert_eq!(stranded["entries"][0]["delivery"], "unmerged");
    assert_eq!(stranded["entries"][0]["commitsAhead"], 1);
    assert_eq!(
        stranded["entries"][0]["kind"],
        "failed, with unmerged commits"
    );

    connection
        .execute(
            "UPDATE manager_task SET progress_json=?1 WHERE background_task_id='bg_page_0000'",
            [json!({"follow_up_failure":{"reason":"module_warming"}}).to_string()],
        )
        .unwrap();
    let follow_up = list(&runtime, &json!({"waiting":true}), None).await;
    assert_eq!(follow_up["entries"][0]["status"], "follow_up_not_delivered");
    assert_eq!(follow_up["entries"][0]["followUpFailure"], "module_warming");
    let text = work_view_render::dispatch(
        work_view_render::OP_RENDER_SCOPED_LIST,
        &json!({"value":follow_up,"now_ms":crate::clock::now_ms()}),
    )
    .unwrap();
    assert!(text["rendered_text"]
        .as_str()
        .unwrap()
        .contains("follow-up not delivered: module_warming"));

    connection.execute("UPDATE manager_task SET task_state='running',status_snapshot='running',
        completed_at=NULL,terminal_reason=NULL,progress_json=NULL WHERE background_task_id='bg_page_0000'", []).unwrap();
    connection.execute("INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,task_id,
        parent_session_id,question,asked_at) VALUES ('ask_facts','parent_session','worker','bg_page_0000',
        'owner','Pick the next slice?',1)", []).unwrap();
    let asking = list(&runtime, &json!({}), None).await;
    assert_eq!(asking["entries"][0]["status"], "answer_ask");
    assert_eq!(asking["entries"][0]["promptId"], "wi_page_0000");
    assert_eq!(asking["entries"][0]["title"], "Pick the next slice?");
    let text = work_view_render::dispatch(
        work_view_render::OP_RENDER_SCOPED_LIST,
        &json!({"value":asking,"now_ms":crate::clock::now_ms()}),
    )
    .unwrap();
    assert!(text["rendered_text"]
        .as_str()
        .unwrap()
        .contains("wi_page_0000: \"Pick the next slice?\""));
}

#[cfg(unix)]
#[tokio::test]
async fn waiting_list_gives_later_branches_their_own_probe_budget() {
    const PROBE_DIR: &str = "PREFRONTAL_WAITING_LIST_PROBE_DIR";
    let Some(probe_dir) = std::env::var_os(PROBE_DIR) else {
        // Isolate the fake Git executable from the other tests' environment.
        let scratch = prefrontal_test_support::ScratchDir::new("waiting-list-probe-log");
        let fake_git = br#"#!/bin/sh
printf '%s\n' "$*" >> "$TMPDIR/git.log"
read -r slow < "$TMPDIR/slow-tip"
case "$*" in
  *"rev-list --count "*"..$slow") /bin/sleep 3 ;;
esac
exec /usr/bin/git "$@"
"#;
        let bin = prefrontal_test_support::stable_executable_dir(&[("git", fake_git)]);
        let path = std::env::var_os("PATH").unwrap_or_default();
        let path =
            std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(&path))).unwrap();
        let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
            .args([
                "--exact",
                "runtime_tests::lifecycle::task_lifecycle_work_list_paging::waiting_list_gives_later_branches_their_own_probe_budget",
                "--nocapture",
            ])
            .env(PROBE_DIR, scratch.path())
            .env("TMPDIR", scratch.path())
            .env("PATH", path)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        print!("{stdout}");
        return;
    };

    let probe_dir = std::path::PathBuf::from(probe_dir);
    const SLOW: usize = 8;
    let (scratch, runtime) = fixture(SLOW + 2);
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let git = |args: &[&str]| {
        let output = std::process::Command::new("/usr/bin/git")
            .current_dir(&repo)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["config", "user.name", "Test"]);
    git(&["config", "user.email", "test@example.test"]);
    git(&["commit", "-q", "--allow-empty", "-m", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    git(&["checkout", "-q", "-b", "slow"]);
    git(&["commit", "-q", "--allow-empty", "-m", "slow"]);
    let slow = git(&["rev-parse", "HEAD"]);
    std::fs::write(probe_dir.join("slow-tip"), format!("{slow}\n")).unwrap();
    git(&["checkout", "-q", "main"]);
    git(&["commit", "-q", "--allow-empty", "-m", "integrated"]);
    let integrated = git(&["rev-parse", "HEAD"]);
    git(&["checkout", "-q", "-b", "unmerged"]);
    std::fs::write(repo.join("delivery.txt"), "not yet integrated\n").unwrap();
    git(&["add", "delivery.txt"]);
    git(&["commit", "-q", "-m", "unmerged"]);
    let unmerged = git(&["rev-parse", "HEAD"]);
    git(&["checkout", "-q", "main"]);

    let connection = Connection::open(scratch.path().join("store.db")).unwrap();
    for n in 0..SLOW + 2 {
        let (branch, anchor) = match n {
            SLOW => ("main".to_owned(), &base),
            n if n == SLOW + 1 => ("unmerged".to_owned(), &integrated),
            _ => {
                let branch = format!("slow-{n}");
                git(&["branch", &branch, &slow]);
                (branch, &base)
            }
        };
        let worktree = json!({
            "path": repo.join("reclaimed").join(&branch),
            "repoRoot": repo,
            "branch": branch,
            "baseSha": anchor,
        });
        connection
            .execute(
                "UPDATE manager_task SET worktree_json=?1 WHERE background_task_id=?2",
                params![worktree.to_string(), format!("bg_page_{n:04}")],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE work_items SET updated_at=updated_at-?2 WHERE id=?1",
                params![format!("wi_page_{n:04}"), n as i64],
            )
            .unwrap();
    }

    let log = probe_dir.join("git.log");
    std::fs::write(&log, "").unwrap();
    let started = std::time::Instant::now();
    let page = list(&runtime, &json!({"waiting":true}), None).await;
    let elapsed = started.elapsed();
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), SLOW + 2);
    for (n, entry) in entries.iter().enumerate() {
        assert_eq!(entry["id"], format!("wi_page_{n:04}"));
    }
    assert_eq!(entries[SLOW]["delivery"], "merged", "{page}");
    assert_eq!(entries[SLOW + 1]["delivery"], "unmerged", "{page}");
    for entry in &entries[..SLOW] {
        assert_eq!(entry["delivery"], "unknown", "{entry}");
        assert!(entry["deliveryDetail"]
            .as_str()
            .unwrap()
            .starts_with("the branch check takes longer"));
    }
    // Each slow branch is tried once. The first may be in work again, in the background.
    let calls = std::fs::read_to_string(log).unwrap();
    let tried = calls
        .matches(&format!("rev-list --count {base}..{slow}"))
        .count();
    assert!((SLOW..=SLOW + 1).contains(&tried), "{tried}");
    println!(
        "waiting list: elapsed_ms={} git_calls={} rev_list_counts={} repeated_unmerged_range={}",
        elapsed.as_millis(),
        calls.lines().count(),
        calls.matches("rev-list --count").count(),
        calls
            .matches(&format!("rev-list --count {integrated}..{unmerged}"))
            .count(),
    );

    // What takes longer than a listing gives it is worked out afterwards, so a later one
    // has it, although Git is as slow as before.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let page = list(&runtime, &json!({"waiting":true}), None).await;
        let entries = page["entries"].as_array().unwrap();
        if entries[0]["delivery"] == "merged" {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "{page}");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}
