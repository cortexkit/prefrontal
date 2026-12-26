//! Deterministic inputs shared by store tests and the app's served-vector builder.

use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::params;
use serde_json::json;

pub fn seed(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        c.execute("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('details-local','local','local')", [])?;
        let machine: String = c.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1", [], |r| r.get(0))?;
        for (agent, session) in [("agent_aaaaaaaa", "head-a"), ("agent_bbbbbbbb", "head-b")] {
            c.execute("INSERT INTO agent(agent_id, name, tag, role, project_id, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms)
              VALUES(?1,?1,'fixture','head',?1,?3,'opencode',?2,0,'live',100,100)",
              params![agent,format!(r#"{{"server":"server","session":"{session}","version":1}}"#),machine])?;
        }
        // Work runs store the caller's title, or the brief's first six words
        // when the caller gave none (bg_native), and the full brief.
        for (id, owner, substrate, at, title, brief) in [
            ("bg_broca","head-a","broca",300,"Fix retry handling","Fix retry handling in the provider client. Keep the public API unchanged."),
            ("bg_native","head-a","opencode",200,"Repository worktree: /fixture/worktrees/bg_native Port the timeline","Repository worktree: /fixture/worktrees/bg_native\nPort the timeline cursor tests to the shared scratch root. Keep the test names."),
            ("bg_foreign","head-b","opencode",400,"bg_foreign","bg_foreign"),
        ] {
            c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,model_json)
              VALUES(?1,?2,?3,?1,?4,'running','running',?5,?5,?5,'{\"providerID\":\"fixture\",\"modelID\":\"worker\"}')",
              params![id,owner,format!("session-{id}"),substrate,at])?;
            c.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES(?1,'task',?4,?5,'in_progress',?2,?3,?3)",params![format!("wi_{id}"),owner,at,title,brief])?;
            c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES(?1,?2,?3,?4,'/fixture')",params![format!("x_{id}"),format!("wi_{id}"),id,at])?;
        }
        for (id, kind, at, prompt) in [
            ("ct_athena", "verdict", 150, "Design review of the rich UI design note (docs/example-design.md). Focus on the phone layout."),
            ("ct_spec", "spec", 100, "draft: /fixture/specs/example.md"),
        ] {
            c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
              VALUES(?1,?2,'primary','head-a','/fixture',?4,'{}','classify',0,-1,?3,?3,'/fixture','project_fixture',0)",params![id,kind,at,json!({"prompt":prompt}).to_string()])?;
        }
        // The spec campaign's title comes from the draft bytes core stored when it fired.
        c.execute("INSERT INTO spec_draft_snapshot(consult_id,draft_path,draft_digest,draft_bytes,created_at)
          VALUES('ct_spec','/fixture/specs/example.md',?1,?2,100)",
          params!["0".repeat(64),b"# Example library refire\n\nRefire the example library campaign.\n".to_vec()])?;
        for (id, asker, answer, answered, canceled, expired) in [
            ("ask_answered", "head-a", Some("Ship it"), Some(600), None, None),
            ("ask_text", "head-a", Some("Use the smaller design"), Some(600), None, None),
            ("ask_dismissed", "head-a", None, None, Some(500), None),
            ("ask_expired", "head-a", None, None, None, Some(400)),
            ("ask_foreign", "head-b", Some("Secret"), Some(900), None, None),
        ] {
            c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,options_json,asked_at,answer,answered_at,canceled_at,auto_proceeded_at)
              VALUES(?1,'user',?2,'Which design?','[{\"label\":\"Ship it\"}]',100,?3,?4,?5,?6)",params![id,asker,answer,answered,canceled,expired])?;
        }
        Ok(())
    })?;
    store.record_agent_sidekick_request(
        "sk_research",
        "agent_aaaaaaaa",
        "Find the design constraints for the agent page.",
        None,
        "Repository worktree: /fixture/repo\nFind the design constraints for the agent page. Cite the files you read.",
        250,
    )?;
    store.bind_agent_sidekick_work("sk_research", "sidekick-lead", "\"fixture/reader\"")?;
    store.record_entorhinal_ephemeral_session(
        "alfonso:sidekick-lead",
        crate::entorhinal_session_sync::EphemeralSessionKind::Sidekick,
        "fixture",
        250,
    )?;
    store.finish_agent_sidekick_work("sk_research", "answered", 350)?;
    store.record_agent_work_session("alfonso:session-bg_broca", 300)?;
    Ok(())
}

/// Recorded run receipts and worker-owned waits, shared by the real-handler samples.
pub fn seed_run_state(
    store: &AlfonsoCoreStore,
    task: &str,
    state: &str,
    at: i64,
) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|conn| {
        let run = if state == "running" {
            json!({"active_run_id":"activity-live","latest_run_id":"activity-live"})
        } else {
            json!({"active_run_id":null,"latest_run_id":"activity-ended","ended_run":{"runId":"activity-ended","state":"completed","sinceMs":at}})
        };
        conn.execute("UPDATE manager_task SET substrate='broca',substrate_run_json=?2 WHERE background_task_id=?1", params![task, run.to_string()])?;
        if state == "running" {
            conn.execute("INSERT INTO manager_task_run_heartbeat(background_task_id,active_run_id,active_at,time_updated) VALUES(?1,'activity-live',?2,?2)
                ON CONFLICT(background_task_id) DO UPDATE SET active_run_id=excluded.active_run_id,active_at=excluded.active_at,time_updated=excluded.time_updated", params![task,at])?;
        }
        if state == "research" {
            conn.execute("INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms)
                VALUES ('prefrontal','activity-research-'||?1,'worker',?1,'Research','open','prefrontal',?2-10)", params![task,at])?;
        }
        if state == "answer" {
            conn.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,question,asked_at,blocking)
                SELECT 'activity-answer-'||background_task_id,'parent_session',session_id,background_task_id,parent_session_id,'Which approach?',?2-10,1 FROM manager_task WHERE background_task_id=?1", params![task,at])?;
        }
        if state == "waiting" {
            conn.execute("UPDATE ask_requests SET answered_at=?2 WHERE request_id='activity-answer-'||?1", params![task,at])?;
            conn.execute("UPDATE awaited_work SET state='done',ended_at_ms=?2,summary='Research ready' WHERE module_id='prefrontal' AND work_key='activity-research-'||?1", params![task,at])?;
        }
        Ok(())
    })
}

/// Execution history without changing the existing work rows' display fields.
pub fn seed_executions(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,substrate_run_json)
          VALUES('bg_broca_first','head-a','bg_broca_first','First retry attempt','broca','completed','completed',290,290,290,?1)",
          params![json!({"mason_initial_run_id":"run-sid-first-1","latest_run_id":"run-sid-first-2"}).to_string()])?;
        c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
          VALUES('x_bg_broca_first','wi_bg_broca','bg_broca_first',290,'/fixture')", [])?;
        c.execute("UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='bg_broca'",
          params![json!({
              "mason_initial_run_id":"run-sid-current-1",
              "active_run_id":"run-sid-current-3",
              "latest_run_id":"run-sid-current-3",
              "mason_run_anchors":{"run-sid-current-2":310},
              "run_sends":{"run-sid-current-3":{},"run-sid-current-1":{},"run-sid-current-2":{}}
          }).to_string()])?;
        for (id, phase, at, run) in [
            ("athena-classify", "classify", 151, Some("run-sid-consult-classify")),
            ("athena-seat-1", "fanout", 152, Some("run-sid-consult-seat")),
            ("athena-seat-2", "fanout", 153, None),
        ] {
            c.execute("INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,registry_context_json,session_id,send_id,state,next_action_at,created_at)
              VALUES(?1,'ct_athena','verdict',?2,-1,?1,1,0,'digest',?3,?4,?5,'prepared',1000,?6)",
              params![id,phase,json!({"brocaSend":{"receipt":run.map(|run| json!({"state":"active","run_id":run})).unwrap_or(json!({"state":"pending","submission_id":"not-a-run"}))}}).to_string(),format!("consult-{id}"),format!("send-{id}"),at])?;
        }
        Ok(())
    })
}

/// A head's campaign slices and an independent Mason's research, with one
/// retried slice. The oldest campaign stays off the one-row work page.
pub fn seed_tree(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        let machine: String = c.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1", [], |r| r.get(0))?;
        c.execute("INSERT INTO agent(agent_id, name, tag, role, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms)
          VALUES('agent_tree','Tree head','fixture','assistant',?1,'opencode',?2,0,'live',100,100)",
          params![machine, r#"{"server":"server","session":"head-tree","version":1}"#])?;
        c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
          VALUES('ct_tree','spec','primary','head-tree','/fixture',?1,'{}','dispatch',0,1,100,100,'/fixture','project_fixture',0)",
          params![json!({"prompt":"draft: /fixture/tree.md"}).to_string()])?;
        c.execute("INSERT INTO spec_draft_snapshot(consult_id,draft_path,draft_digest,draft_bytes,created_at)
          VALUES('ct_tree','/fixture/tree.md',?1,?2,100)",params!["0".repeat(64),b"# Delegation tree\n\nShow stored parentage.\n".to_vec()])?;
        c.execute("INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,campaign_id,campaign_role)
          VALUES('tree-epic','epic','Tree campaign','open','head-tree',100,100,'ct_tree','root')",[])?;
        for (id, title, role, at) in [("tree-slice-a","Render work tree",Some("s1"),300),("tree-slice-b","Render run chart",Some("s2"),400),("tree-mason","Research the tree UI",None,200)] {
            c.execute("INSERT INTO work_items(id,type,title,description,status,parent_id,created_by,created_at,updated_at,campaign_id,campaign_role)
              VALUES(?1,'task',?2,?2,'in_progress',?3,'head-tree',?4,?4,?5,?6)",
              params![id,title,role.map(|_| "tree-epic"),at,role.map(|_| "ct_tree"),role])?;
        }
        for (id, item, at, state) in [("tree-worker","tree-mason",200,"running"),("tree-a-first","tree-slice-a",310,"error"),("tree-a-retry","tree-slice-a",320,"running"),("tree-b","tree-slice-b",400,"running")] {
            c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,completed_at)
              VALUES(?1,'head-tree',?2,?1,'opencode',?3,?3,?4,?4,?4,?5)", params![id,format!("session-{id}"),state,at,(state=="error").then_some(at+5)])?;
            c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
              VALUES(?1,?2,?3,?4,'/fixture')",params![format!("x-{id}"),item,id,at])?;
        }
        c.execute("INSERT INTO worker_tool_call(session_id,call_key,tool,request_id,admitted_at_ms)
          VALUES('session-tree-worker','tree-call','sidekick','tree-ledger',250)",[])?;
        c.execute("INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms)
          VALUES('prefrontal','tree-detached','worker','tree-worker','Research','open','prefrontal',260)",[])?;
        Ok(())
    })?;
    for (id, title, at) in [
        ("tree-ledger", "Map parent links", 250),
        ("tree-detached", "Review tree layout", 260),
    ] {
        store.record_agent_sidekick_request(id, "agent_tree", title, Some(title), title, at)?;
    }
    Ok(())
}

/// A running worker whose original session was replaced after context overflow.
/// Only the original session has a registration receipt until sync catches up.
pub fn seed_revived(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::FinalizationIntentSpec;
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
          SELECT 'agent_ffffffff','Revived worker owner','fixture','assistant',machine_id,'opencode','{\"server\":\"server\",\"session\":\"head-f\",\"version\":1}',0,'live',100,100
          FROM machine_binding WHERE binding_kind='local' LIMIT 1", [])?;
        c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,substrate_run_json)
          VALUES('bg_revived','head-f','bg_revived','Continue the provider retry repair','broca','running','running',400,400,400,?1)",
          params![json!({"mason_initial_run_id":"run-sid-before-1","latest_run_id":"run-sid-before-2"}).to_string()])?;
        c.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at)
          VALUES('wi_bg_revived','task','Continue the provider retry repair','Continue the provider retry repair after preserving the handoff.','in_progress','head-f',400,400)", [])?;
        c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
          VALUES('x_bg_revived','wi_bg_revived','bg_revived',400,'/fixture')", [])?;
        Ok(())
    })?;
    store.record_agent_work_session("alfonso:bg_revived", 400)?;
    let task = store
        .get_task("bg_revived")
        .map_err(|e| CoreStoreError::new(e.to_string()))?
        .unwrap();
    let session = "bg_revived-context-revival-run-sid-before-2";
    let intent = FinalizationIntentSpec {
        effect_id: "broca-context-overflow-revive-bg_revived-run-sid-before-2".into(),
        effect_type: "prompt_session".into(),
        target_session: Some(session.into()),
        owner_provider: "broca".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: json!({"sessionID":session}).to_string(),
        next_reconcile_at: 500,
        reconcile_deadline: None,
    };
    store.replace_running_task_session("bg_revived", task.row_version, "bg_revived", "{}",
        &json!({"brocaContextOverflowRevival":{"oldSession":"bg_revived","newSession":session}}).to_string(), &intent, 500)
        .map_err(|e| CoreStoreError::new(e.to_string()))?;
    let task = store
        .get_task("bg_revived")
        .map_err(|e| CoreStoreError::new(e.to_string()))?
        .unwrap();
    let mut run: serde_json::Value =
        serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
    run["mason_initial_run_id"] = json!("run-sid-after-1");
    run["active_run_id"] = json!("run-sid-after-2");
    run["latest_run_id"] = json!("run-sid-after-2");
    run["last_send"] = json!({"send_id":intent.effect_id,"request":{},"project_root":"/fixture"});
    // Session replacement stores an empty heartbeat observation object, which
    // overrides retained active/latest run IDs. Publish the new IDs with
    // set_task_substrate_run_json instead of leaving them only in the task JSON.
    store
        .set_task_substrate_run_json("bg_revived", Some(&run.to_string()), 500)
        .map_err(|e| CoreStoreError::new(e.to_string()))
}

/// A worker revived before session history and retirement queues were recorded.
pub fn seed_legacy_revived(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    seed_revived(store)?;
    store.with_board_write_for_test(|conn| {
        conn.execute("UPDATE manager_task SET substrate_run_json=json_remove(substrate_run_json,'$.session_executions') WHERE background_task_id='bg_revived'", [])?;
        conn.execute("DELETE FROM entorhinal_session_sync WHERE background_task_id='alfonso:bg_revived'", [])?;
        Ok(())
    })
}

/// A single registered lane and two lane tasks with a retry and a pending receipt.
pub fn seed_sidekick_lanes(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
          SELECT 'agent_eeeeeeee','Lane researcher','fixture','assistant',machine_id,'opencode','{\"server\":\"server\",\"session\":\"head-e\",\"version\":1}',0,'live',100,100
          FROM machine_binding WHERE binding_kind='local' LIMIT 1", [])?;
        Ok(())
    })?;
    store.record_agent_sidekick_request(
        "sk_lane_executions",
        "agent_eeeeeeee",
        "Map the reader and explore its retry policy.",
        Some("Reader lane sessions"),
        r#"[{"map":"Map the reader."},{"explore":"Explore its retry policy."}]"#,
        500,
    )?;
    for (position, session) in [
        (2, "sidekick-explore-first"),
        (1, "sidekick-map-z-first"),
        (1, "sidekick-map-a-retry"),
    ] {
        store.bind_agent_sidekick_task_session(
            "sk_lane_executions",
            position,
            session,
            "\"fixture/reader\"",
        )?;
    }
    for session in ["sidekick-map-z-first", "sidekick-map-a-retry"] {
        store.record_entorhinal_ephemeral_session(
            &format!("alfonso:{session}"),
            crate::entorhinal_session_sync::EphemeralSessionKind::Sidekick,
            "fixture",
            500,
        )?;
    }
    store.record_agent_sidekick_request(
        "sk_lane_single",
        "agent_eeeeeeee",
        "Review the staged changes.",
        None,
        r#"[{"review":"staged"}]"#,
        600,
    )?;
    store.bind_agent_sidekick_task_session(
        "sk_lane_single",
        1,
        "sidekick-review-single",
        "\"fixture/reader\"",
    )?;
    store.record_entorhinal_ephemeral_session(
        "alfonso:sidekick-review-single",
        crate::entorhinal_session_sync::EphemeralSessionKind::Sidekick,
        "fixture",
        600,
    )?;
    Ok(())
}

/// A third agent whose unfinished work is mostly not executing, so its
/// `activeCounts` and `runningCounts` differ: one Mason running, one idle on an
/// open ask to its parent, one launch queued for a model slot, a minted campaign
/// slice and verify leaf with no execution, a running sidekick request, a spec
/// campaign dispatching its slices.
pub fn seed_running(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        let machine: String = c.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1", [], |r| r.get(0))?;
        c.execute("INSERT INTO agent(agent_id, name, tag, role, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms)
          VALUES('agent_cccccccc','agent_cccccccc','fixture','assistant',?1,'opencode',?2,0,'live',100,100)",
          params![machine, r#"{"server":"server","session":"head-c","version":1}"#])?;
        for (id, state, started, at, title) in [
            ("bg_c_running", "running", Some(300), 300, "Port the cursor tests"),
            ("bg_c_asking", "running", Some(310), 310, "Rename the retry helper"),
            ("bg_c_queued", "pending", None, 320, "Split the store module"),
        ] {
            c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at)
              VALUES(?1,'head-c',?2,?1,'opencode',?3,?4,?5,?5,?6)",
              params![id, format!("session-{id}"), state, if state == "running" { "running" } else { "pending" }, at, started])?;
            c.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES(?1,'task',?2,?2,'in_progress','head-c',?3,?3)",
              params![format!("wi_{id}"), title, at])?;
            c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES(?1,?2,?3,?4,'/fixture')",
              params![format!("x_{id}"), format!("wi_{id}"), id, at])?;
        }
        c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,options_json,asked_at)
          VALUES('ask_c_open','parent_session','session-bg_c_asking','Keep the old name as an alias?','[]',330)", [])?;
        c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
          VALUES('ct_c_spec','spec','primary','head-c','/fixture',?1,'{}','dispatch',0,-1,200,200,'/fixture','project_fixture',0)",
          params![json!({"prompt":"Split the store into smaller modules."}).to_string()])?;
        for (id, role, title) in [("wi_c_s1", "s1", "Slice one"), ("wi_c_s1v", "s1v", "Verify slice one")] {
            c.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at,campaign_id,campaign_role)
              VALUES(?1,'task',?3,?3,'open','head-c',210,210,'ct_c_spec',?2)", params![id, role, title])?;
        }
        Ok(())
    })?;
    store.record_agent_sidekick_request(
        "sk_c_running",
        "agent_cccccccc",
        "Find every caller of the store module.",
        None,
        "Find every caller of the store module.",
        340,
    )
}

/// A fourth agent with an app-sized problem: three Masons run while the twenty
/// newest work rows are already answered sidekick requests. A work page of any
/// ordinary size therefore holds only finished work, and only the running list
/// can show the Masons. One of the sidekick requests is still running, so a
/// `kinds` filter on `sidekick` shows it too.
pub fn seed_busy(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        let machine: String = c.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1", [], |r| r.get(0))?;
        c.execute("INSERT INTO agent(agent_id, name, tag, role, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms)
          VALUES('agent_dddddddd','agent_dddddddd','fixture','assistant',?1,'opencode',?2,0,'live',100,100)",
          params![machine, r#"{"server":"server","session":"head-d","version":1}"#])?;
        for (i, title) in [
            "Port the retry tests",
            "Rewrite the store query",
            "Wire the details page",
        ]
        .into_iter()
        .enumerate()
        {
            let id = format!("bg_d_running_{i}");
            c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,model_json)
              VALUES(?1,'head-d',?2,?1,'opencode','running','running',?3,?3,?3,'{\"providerID\":\"fixture\",\"modelID\":\"worker\"}')",
              params![id, format!("session-{id}"), 300 + i as i64])?;
            c.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES(?1,'task',?2,?2,'in_progress','head-d',?3,?3)",
              params![format!("wi_{id}"), title, 300 + i as i64])?;
            c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES(?1,?2,?3,?4,'/fixture')",
              params![format!("x_{id}"), format!("wi_{id}"), id, 300 + i as i64])?;
        }
        Ok(())
    })?;
    for i in 0..20 {
        let id = format!("sk_d_short_{i:02}");
        store.record_agent_sidekick_work(&id, "agent_dddddddd", "Review a comment", 1_000 + i)?;
        store.finish_agent_sidekick_work(&id, "answered", 2_000 + i)?;
    }
    store.record_agent_sidekick_work("sk_d_live", "agent_dddddddd", "Read the design note", 3_000)
}

/// An agent with three finished workers: one that failed with an error text, one
/// that failed without any, and one that delivered.
pub fn seed_failed(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        let machine: String = c.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1", [], |r| r.get(0))?;
        c.execute("INSERT INTO agent(agent_id, name, tag, role, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms)
          VALUES('agent_99999999','agent_99999999','fixture','assistant',?1,'opencode',?2,0,'live',100,100)",
          params![machine, r#"{"server":"server","session":"head-failed","version":1}"#])?;
        for (at, id, title, state, reason, error, progress) in [
            (300, "bg_f_refused", "Port the parser", "error", Some("provider_policy_refusal"), Some("provider_policy_refusal: provider openai: cyber_policy in run run-sid-refused (HTTP 400); reword the brief"),
                Some(r#"{"providerPolicyRefusal":{"provider":"openai","providerCode":"cyber_policy","refusedAt":350}}"#)),
            (400, "bg_f_silent", "Rename the module", "error", Some("work_execution_reconciled_error_without_delivery"), None, None),
            (500, "bg_f_delivered", "Update the readme", "completed", Some("completed"), None, None),
        ] {
            c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,completed_at,model_json,terminal_reason,last_error,progress_json)
              VALUES(?1,'head-failed',?2,?1,'broca',?3,?3,?4,?4,?4,?4+50,'{\"providerID\":\"fixture\",\"modelID\":\"worker\"}',?5,?6,?7)",
              params![id, format!("session-{id}"), state, at, reason, error, progress])?;
            c.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES(?1,'task',?2,?2,'in_progress','head-failed',?3,?3)",
              params![format!("wi_{id}"), title, at])?;
            c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES(?1,?2,?3,?4,'/fixture')",
              params![format!("x_{id}"), format!("wi_{id}"), id, at])?;
        }
        Ok(())
    })
}

/// Durable owner operations with fixed clocks relative to the sample anchor.
pub fn seed_timeline(store: &AlfonsoCoreStore, anchor: i64) -> Result<(), CoreStoreError> {
    crate::board_records::with_fixture_ids(|| seed_timeline_with_owner(store, anchor))
}

fn seed_timeline_with_owner(store: &AlfonsoCoreStore, anchor: i64) -> Result<(), CoreStoreError> {
    use prefrontal_core::rooms::{BoardPostInput, BoardUpdateInput, BoardWriteLane, RoomIdentity};
    let owner = RoomIdentity::new("opencode", "head-a");
    let post = |text, send: &str, now| {
        store
            .board_owner_post(
                &owner,
                &BoardPostInput {
                    lane: BoardWriteLane::Status,
                    block_type: Some("status".into()),
                    rev: None,
                    props: Some(json!({"text":text,"state":"working"})),
                    text: None,
                    block_id: Some("status.main".into()),
                    send_id: send.into(),
                    now: Some(now),
                },
            )
            .map_err(|e| CoreStoreError::new(e.to_string()))
    };
    let op = |value, now| {
        let result = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![value],
                    now: Some(now),
                },
            )
            .map_err(|e| CoreStoreError::new(e.to_string()))?;
        if result.refused_count != 0 {
            return Err(CoreStoreError::new(format!(
                "timeline fixture refused: {:?}",
                result.results
            )));
        }
        Ok(result.results.into_iter().next().unwrap())
    };
    post(
        "An early status post",
        "early",
        anchor - 180 * 24 * 60 * 60 * 1000,
    )?;
    let lane = |title, items, now| {
        op(
            json!({"op":"lane","lane":{"title":title,"status":"Working","items":items}}),
            now,
        )
    };
    let ship = json!({"text":"Ship the app","state":"active"});
    let review = json!({"text":"Review the app","state":"active"});
    lane("App delivery", json!([ship]), anchor - 1000)?;
    lane("App delivery", json!([ship, review]), anchor - 900)?;
    let mut done = ship.clone();
    done["state"] = json!("done");
    lane("App delivery", json!([done, review]), anchor - 800)?;
    for (check, at) in [
        ("first review", anchor - 700),
        ("second review", anchor - 600),
    ] {
        op(
            json!({"op":"item","lane":"App delivery","item":"Review the app","state":"blocked",
            "wait":{"ref":format!("external:{check}")},"eta_ms":anchor+1000}),
            at,
        )?;
    }
    lane("App delivery", json!([done]), anchor - 500)?;
    op(
        json!({"op":"item","lane":"App delivery","item":"Ship the app","state":"active","reopen":true}),
        anchor - 400,
    )?;
    op(
        json!({"op":"retire_lane","title":"App delivery"}),
        anchor - 300,
    )?;
    lane("Next release", json!([]), anchor - 200)?;
    post("Starting the next release", "next-release", anchor - 200)?;
    Ok(())
}
