use rusqlite::{params, Connection};
use serde_json::json;

use crate::{AlfonsoCoreStore, ScratchDir};

use super::*;

pub(super) fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new("folder-change");
    let store = open(&scratch);
    (scratch, store)
}

fn open(scratch: &ScratchDir) -> AlfonsoCoreStore {
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "prefrontal",
        scratch.path().join("core.db").display().to_string(),
    ))
    .unwrap()
}

fn hold(store: &AlfonsoCoreStore, project: &str, path: &str, key: &str, now: i64) -> FolderChange {
    let HoldProjectFolder::Held(change) =
        store.hold_project_folder(project, path, key, now).unwrap()
    else {
        panic!("expected a hold for {project}");
    };
    change
}

fn quick(conn: &Connection, id: &str, project: &str, path: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO quick_session_names(id,session) VALUES(?1,?1)",
        [id],
    )?;
    conn.execute(
        "INSERT INTO quick_sessions(id,session,project_id,folder,persona,persona_version,persona_incarnation,
          persona_revision_json,persona_templates_json,model_provider,model_id,runner,harness,scope,created_at_ms,open_request_key,opened)
         VALUES(?1,?1,?2,?3,'persona','1','inc','{}','{}','provider','model','broca','broca','scope-'||?1,1,'open-'||?1,1)",
        params![id,project,path],
    )?;
    Ok(())
}

fn head(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
            VALUES('old-machine','local','local');
        INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,
            role,project_id,workspace_id,created_at_ms,updated_at_ms,generation,row_json)
            VALUES ('head','Head',1,1,'head','[]','head','project',NULL,1,1,1,'{}');
        INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,residence_address_json,
            residence_epoch,residence_state,updated_at_ms)
            VALUES ('head','old-machine','opencode2','{\"project_root\":\"/a/b/head\",\"session\":\"ses_head\"}',1,'live',10);
        INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES('head','held_here',1,10);
        INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
            model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
            VALUES('head','thalamus-harness','opencode2','ses_head','/a/b/head','{}','{}','plan',10,10,10);
        INSERT INTO entorhinal_head_registration(agent_id,harness,native_session,project_root,residence_epoch,registered_at_ms,last_attempt_at_ms)
            VALUES('head','opencode2','ses_head','/a/b/head',1,10,10);
        INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
            VALUES('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'opencode2','head','ses_head',1,1);")
}

fn finish_rewrite(store: &AlfonsoCoreStore, id: i64, binding: Option<&FolderChangeBinding>) {
    for now in 100..120 {
        if store
            .rewrite_project_folder_step(id, binding, now)
            .unwrap()
            .done
        {
            return;
        }
    }
    panic!("rewrite did not finish");
}

#[cfg(unix)]
#[test]
fn hold_follow_moves_only_the_held_chat_paths_and_keeps_scope_references() {
    let (_scratch, store) = fixture();
    store
        .with_board_write_for_test(|conn| {
            head(conn)?;
            quick(conn, "quick", "project", "/a/b/sub")?;
            quick(conn, "similar", "project", "/a/bc")?;
            quick(conn, "restore", "project", "/a/b/restore")?;
            quick(conn, "other-project", "other", "/a/b")?;
            conn.execute(
                "UPDATE quick_sessions SET restore_folder='project' WHERE id='restore'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let change = hold(&store, "project", "/a/b", "hold", 20);
    assert_eq!(change.chat_count, 2);
    assert_eq!(change.held_until_ms, 60_020);
    assert_eq!(hold(&store, "project", "/a/b", "hold", 21), change);
    assert_eq!(hold(&store, "project", "/a/b", "join", 22), change);
    assert!(store.restored_head_waits_for_folder("head").unwrap());
    assert!(store.restored_head_folders().unwrap().is_empty());
    let held = store.folder_change_quick_scopes().unwrap();
    assert_eq!(
        (held[0].scope.as_str(), held[0].scope_epoch),
        ("scope-quick", 2)
    );
    assert_eq!(store.restored_quick_folders().unwrap()[0].id, "restore");
    store
        .with_read(|conn| {
            assert_eq!(
                conn.query_row(
                    "SELECT scope_epoch FROM session_scope WHERE agent_id='head'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                2
            );
            Ok(())
        })
        .unwrap();

    let followed = store.follow_project_folder(change.id, "/new", 24).unwrap();
    assert_eq!(followed.outcome, Some(FolderChangeOutcome::Followed));
    assert!(!store.restored_head_waits_for_folder("head").unwrap());
    assert!(store.folder_change_quick_scopes().unwrap().is_empty());
    let quick = store.quick_session("quick").unwrap().unwrap();
    assert_eq!(
        (
            quick.folder.as_str(),
            quick.scope.as_str(),
            quick.scope_epoch
        ),
        ("/new/sub", "scope-quick", 3)
    );
    for (id, folder) in [
        ("similar", "/a/bc"),
        ("restore", "/a/b/restore"),
        ("other-project", "/a/b"),
    ] {
        let session = store.quick_session(id).unwrap().unwrap();
        assert_eq!((session.folder.as_str(), session.scope_epoch), (folder, 1));
    }
    store.with_read(|conn| {
        let head = conn.query_row("SELECT s.scope_ref,s.scope_epoch,s.bound_session,b.project_root,
                   json_extract(d.residence_address_json,'$.project_root'),e.project_root,e.registered_at_ms
               FROM session_scope s JOIN agent_residence d USING(agent_id) JOIN runner_head_binding b USING(agent_id)
               JOIN entorhinal_head_registration e USING(agent_id) WHERE s.agent_id='head'", [], |r| {
                   Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,
                       r.get::<_,String>(4)?,r.get::<_,String>(5)?,r.get::<_,Option<i64>>(6)?))
               })?;
        assert_eq!(head,("a".repeat(32),3,"ses_head".into(),"/new/head".into(),"/new/head".into(),"/new/head".into(),None));
        Ok(())
    }).unwrap();
    assert_eq!(hold(&store, "project", "/a/b", "join", 30).id, change.id);
}

#[cfg(unix)]
#[test]
fn an_open_send_keeps_its_answer_when_the_folder_moves() {
    let (_scratch, store) = fixture();
    store
        .with_board_write_for_test(|conn| {
            head(conn)?;
            for (id, phase) in [("inbox-open", "sending"), ("inbox-done", "settled")] {
                conn.execute(
                    "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
                         residence_epoch,delivery_mode,phase,created_at_ms)
                     VALUES(?1,?1,'head','head','wake','runner_head',
                         '{\"session\":\"ses_head\",\"project_root\":\"/a/b/head\"}',1,'wake',?2,1)",
                    params![id, phase],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let change = hold(&store, "project", "/a/b", "hold", 20);
    store.follow_project_folder(change.id, "/new", 21).unwrap();
    let addresses: Vec<(String, String, String)> = store
        .with_read(|conn| {
            conn.prepare(
                "SELECT attempt_id,json_extract(address_json,'$.project_root'),json_extract(address_json,'$.session')
                   FROM inbox_attempt ORDER BY attempt_id",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect()
        })
        .unwrap();
    assert_eq!(
        addresses,
        [
            ("inbox-done".into(), "/a/b/head".into(), "ses_head".into()),
            ("inbox-open".into(), "/new/head".into(), "ses_head".into()),
        ]
    );
}

#[cfg(unix)]
#[test]
fn hold_confirmation_and_refusal_survive_reopen() {
    let (scratch, store) = fixture();
    store
        .with_board_write_for_test(|conn| quick(conn, "quick", "project", "/a/b"))
        .unwrap();
    let change = hold(&store, "project", "/a/b", "hold", 20);
    drop(store);

    let store = open(&scratch);
    let prepared = store
        .folder_change_for_request("project", "/a/b", "hold")
        .unwrap()
        .unwrap();
    assert_eq!(prepared.confirmed_at_ms, None);
    assert_eq!(prepared.held_until_ms, 60_020);
    let refusal = json!({"ready": false, "blocked": [{"id": "quick"}]});
    let refused = store
        .refuse_project_folder(change.id, 30, &refusal)
        .unwrap();
    drop(store);

    let store = open(&scratch);
    let replay = hold(&store, "project", "/a/b", "hold", 31);
    assert_eq!(replay, refused);
    assert_eq!(replay.refusal, Some(refusal));
    assert!(store.folder_change_chats(change.id).unwrap().is_empty());
    assert!(store.confirm_project_folder(change.id, 32).is_err());

    let next = hold(&store, "project", "/a/b", "new-key", 33);
    let confirmed = store.confirm_project_folder(next.id, 90).unwrap();
    assert_eq!(confirmed.confirmed_at_ms, Some(90));
    assert_eq!(confirmed.held_until_ms, 60_090);
    assert_eq!(
        store.confirm_project_folder(next.id, 100).unwrap(),
        confirmed
    );
}

#[cfg(unix)]
#[test]
fn folder_hold_and_worker_reservation_are_fenced_in_both_orders() {
    let (_scratch, store) = fixture();
    use prefrontal_core::manager::{store::ManagerTaskStore, RecordTaskInput};
    let worker = RecordTaskInput {
        background_task_id: "bg_orchard".into(),
        parent_directory: Some("/a/b/tools".into()),
        task_state: Some("pending".into()),
        status_snapshot: "pending".into(),
        ..Default::default()
    };
    let change = hold(&store, "project", "/a/b", "hold", 20);
    assert!(matches!(
        crate::StoreFailure::decode(&store.record_task(&worker, 21).unwrap_err().to_string()),
        crate::StoreFailure::Refusal("project_folder_changing")
    ));
    store.release_project_folder(change.id, 22).unwrap();
    store.record_task(&worker, 23).unwrap();
    assert_eq!(
        store
            .hold_project_folder("project", "/a/b", "new", 24)
            .unwrap(),
        HoldProjectFolder::WorkRunning { count: 1 }
    );
}

#[cfg(unix)]
#[test]
fn folder_hold_prevents_both_chat_moves() {
    let (_scratch, store) = fixture();
    store.with_board_write_for_test(head).unwrap();
    let change = hold(&store, "project", "/a/b", "hold", 20);
    let refused = Some(crate::StoreRefusal::ProjectFolderChanging);
    assert_eq!(
        store
            .begin_agent_move("head", "cut", &json!({}), &json!({}), 21)
            .unwrap_err()
            .refusal(),
        refused
    );
    assert_eq!(
        store
            .start_app_runner_head_switch("switch", "head", None, "broca", &json!({}), 22)
            .unwrap_err()
            .refusal(),
        refused
    );
    store.release_project_folder(change.id, 23).unwrap();
    assert_eq!(
        store
            .start_app_runner_head_switch("switch", "head", None, "broca", &json!({}), 24)
            .unwrap(),
        crate::runner_head::switch_harness::StartSwitch::NoSource
    );
}

#[cfg(unix)]
#[test]
fn folder_hold_refuses_an_open_harness_switch() {
    let (_scratch, store) = fixture();
    store.with_board_write_for_test(|conn| {
        head(conn)?;
        conn.execute("INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,target_harness,target_model_json,started_at_ms)
            VALUES('switch','head','{}',1,'broca','{}',1)", [])?;
        Ok(())
    }).unwrap();
    let HoldProjectFolder::ChatsMoving { chats } = store
        .hold_project_folder("project", "/a/b", "hold", 20)
        .unwrap()
    else {
        panic!("a switch was not reported");
    };
    assert_eq!(chats[0].id, "head");
    assert!(store.pending_folder_changes().unwrap().is_empty());
}

#[cfg(unix)]
#[test]
fn folder_hold_refuses_an_agent_move_freeze() {
    let (_scratch, store) = fixture();
    store
        .with_board_write_for_test(|conn| {
            head(conn)?;
            conn.execute(
                "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
            VALUES('cut','head','{}','prepared',1)",
                [],
            )?;
            conn.execute(
                "INSERT INTO agent_move_freeze(agent_id,cut_id,inbox_cutoff,entorhinal_epoch)
            VALUES('head','cut',0,1)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let HoldProjectFolder::ChatsMoving { chats } = store
        .hold_project_folder("project", "/a/b", "hold", 20)
        .unwrap()
    else {
        panic!("a source freeze was not reported");
    };
    assert_eq!(chats[0].id, "head");
    assert!(store.pending_folder_changes().unwrap().is_empty());
}

#[test]
fn folder_launch_reservations_census() {
    // The durable writers for each launch class either use the common check
    // directly or create a non-executable row whose later writer checks it.
    for (source, writer, reservation, fence) in [
        (
            include_str!("../manager/task_record_sql.rs"),
            "fn insert_task_row(",
            "INSERT INTO manager_task (",
            "admit_new_work(connection, input",
        ),
        (
            include_str!("../manager.rs"),
            "fn record_task_with_parent_identity(",
            "INSERT INTO manager_task (",
            "task_record_sql::admit_new_work(",
        ),
        (
            include_str!("../consult/insert.rs"),
            "fn insert_consult_row_tx(",
            "INSERT INTO consult\n",
            "folder_change::admit_folder(",
        ),
        (
            include_str!("../session_scope/sidekick.rs"),
            "fn register_placed_sidekick_session_scope(",
            "INSERT INTO sidekick_session_binding",
            "folder_change::admit_folder(",
        ),
        (
            include_str!("../reviews.rs"),
            "fn create_tx(",
            "INSERT INTO review(",
            "folder_change::admit_agent(",
        ),
        (
            include_str!("../quick_sessions.rs"),
            "fn reserve_quick_session(",
            "INSERT INTO quick_sessions(",
            "folder_change::admit_folder(",
        ),
        (
            include_str!("../hire_request.rs"),
            "fn register_hire_with_configuration(",
            "INSERT INTO hire_requests(",
            "folder_change::admit_folder(",
        ),
        (
            include_str!("../agent_move.rs"),
            "fn begin(",
            "INSERT INTO agent_move_freeze",
            "folder_change::admit_agent(",
        ),
        (
            include_str!("../runner_head/switch_harness.rs"),
            "fn start_app_switch(",
            "INSERT INTO runner_head_harness_switch(",
            "folder_change::admit_agent(",
        ),
    ] {
        let (_, definition) = source
            .split_once(writer)
            .unwrap_or_else(|| panic!("missing reservation writer {writer}"));
        let (before, _) = definition
            .split_once(reservation)
            .unwrap_or_else(|| panic!("missing reservation in {writer}"));
        assert!(
            before.contains(fence),
            "{writer} can reserve without checking for a hold"
        );
    }
    // Work graph intents, sidekick request rows and review rounds do not reserve
    // an executable folder. Worker, consult and sidekick session reservation do.
}

#[cfg(unix)]
#[test]
fn release_publishes_the_old_folder_at_a_new_epoch() {
    let (_scratch, store) = fixture();
    store
        .with_board_write_for_test(|conn| {
            head(conn)?;
            quick(conn, "quick", "project", "/a/b")
        })
        .unwrap();
    let change = hold(&store, "project", "/a/b", "hold", 20);
    let released = store.release_project_folder(change.id, 21).unwrap();
    assert_eq!(released.outcome, Some(FolderChangeOutcome::Released));
    assert_eq!(
        store.release_project_folder(change.id, 22).unwrap(),
        released
    );
    let quick = store.quick_session("quick").unwrap().unwrap();
    assert_eq!((quick.folder.as_str(), quick.scope_epoch), ("/a/b", 3));
    store.with_read(|conn| {
        let (epoch, root): (i64,String) = conn.query_row("SELECT s.scope_epoch,b.project_root
               FROM session_scope s JOIN runner_head_binding b USING(agent_id) WHERE s.agent_id='head'", [], |r| Ok((r.get(0)?,r.get(1)?)))?;
        assert_eq!((epoch,root),(3,"/a/b/head".into()));
        Ok(())
    }).unwrap();
    assert_ne!(hold(&store, "project", "/a/b", "new-key", 23).id, change.id);
}

#[cfg(unix)]
#[test]
fn rewrite_resumes_then_a_second_move_leaves_the_reused_old_path_alone() {
    let (scratch, store) = fixture();
    store
        .with_board_write_for_test(|conn| {
            quick(conn, "chat", "project", "/a/b")?;
            conn.execute_batch(
                "UPDATE quick_sessions SET person_title='Moved chat' WHERE id='chat';
               WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<68)
              INSERT INTO work_items(id,type,title,status,created_at,updated_at,origin_directory)
              SELECT printf('item-%03d',i),'item','test','open',1,1,
                CASE WHEN i<67 THEN '/a/b' WHEN i=67 THEN '/a/b/sub' ELSE '/a/bc' END FROM n;",
            )
        })
        .unwrap();
    let first = hold(&store, "project", "/a/b", "first", 20);
    store.follow_project_folder(first.id, "/new", 21).unwrap();
    let initial = store
        .rewrite_project_folder_step(first.id, None, 22)
        .unwrap();
    assert!(!initial.done && initial.visited > 0);
    assert_eq!(
        store
            .hold_project_folder("project", "/new", "second", 23)
            .unwrap(),
        HoldProjectFolder::StillRewriting { id: first.id }
    );
    drop(store);

    let store = open(&scratch);
    assert!(store.folder_change(first.id).unwrap().unwrap().rewriting);
    finish_rewrite(&store, first.id, None);
    store
        .with_board_write_for_test(|conn| {
            quick(conn, "reused", "other", "/a/b")?;
            conn.execute(
                "INSERT INTO work_items(id,type,title,created_at,updated_at,origin_directory)
                    VALUES('reused','item','different project',30,30,'/a/b')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let second = hold(&store, "project", "/new", "second", 31);
    store
        .follow_project_folder(second.id, "/final", 32)
        .unwrap();
    finish_rewrite(&store, second.id, None);
    let chat = store.quick_session("chat").unwrap().unwrap();
    assert_eq!(chat.person_title.as_deref(), Some("Moved chat"));
    assert_eq!((chat.folder.as_str(), chat.scope_epoch), ("/final", 5));
    assert_eq!(
        store.quick_session("reused").unwrap().unwrap().folder,
        "/a/b"
    );
    let counts: Vec<(String,i64)> = store.with_read(|conn| conn.prepare(
        "SELECT origin_directory,count(*) FROM work_items GROUP BY origin_directory ORDER BY origin_directory")?
        .query_map([], |r| Ok((r.get(0)?,r.get(1)?)))?.collect()).unwrap();
    assert_eq!(
        counts,
        vec![
            ("/a/b".into(), 1),
            ("/a/bc".into(), 1),
            ("/final".into(), 66),
            ("/final/sub".into(), 1)
        ]
    );
}

#[cfg(unix)]
#[test]
fn rewrite_keeps_settled_and_other_clone_bindings_but_updates_live_work_and_listing_folders() {
    let (_scratch, store) = fixture();
    let change = hold(&store, "project", "/a/b", "hold", 20);
    // Inject legacy work after the hold to exercise the rewriter independently
    // of admission, which normally refuses a hold while this consult runs.
    store.with_board_write_for_test(|conn| {
        conn.execute_batch("INSERT INTO consult(consult_id,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,
                   caller_project_id,caller_origin_dir,caller_project_id_provisional)
                   VALUES('consult','user','/a/b/caller','{}','{\"root\":\"/a/b\"}','gather',1,1,'project','/a/b/caller',0);
              INSERT INTO work_items(id,type,title,status,created_at,updated_at,origin_directory)
                   VALUES('item','item','test','in_progress',1,1,'/a/b');
              INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional)
                   VALUES('evidence','/a/b/evidence',1,'/a/b/evidence','project',0);")?;
        for (id, token, terminal) in [("live","clone",None),("settled","clone",Some("settled")),("other","other",None)] {
            let tree = json!({"path":"/checkout", "repoRoot":"/a/b", "projectId":"project", "otherField":42,
                "executionBinding":{"projectId":"project","root":"/a/b","incarnation":{"kind":"token","value":token},
                    "registrationEpoch":"old","commonDir":"/a/b/.git"}}).to_string();
            conn.execute("INSERT INTO manager_task(background_task_id,status_snapshot,parent_directory,worktree_json,time_created,time_updated)
                          VALUES(?1,'completed','/a/b/owner',?2,1,1)", params![id,tree])?;
            conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,terminal_state,origin_directory)
                          VALUES(?1,'item',?1,1,?2,'/a/b/exec')", params![id,terminal])?;
        }
        Ok(())
    }).unwrap();
    assert!(store.folder_checkout_repair_pending("live").unwrap());
    store.follow_project_folder(change.id, "/new", 21).unwrap();
    finish_rewrite(
        &store,
        change.id,
        Some(&FolderChangeBinding {
            incarnation_token: "clone".into(),
            common_dir: "/new/.git".into(),
            registration_epoch: "new".into(),
        }),
    );
    let repairs = store.due_folder_checkout_repairs(100).unwrap();
    assert_eq!(repairs.len(), 1);
    assert_eq!(repairs[0].task_id, "live");
    assert!(store.folder_checkout_repair_pending("live").unwrap());
    assert!(!store.folder_checkout_repair_pending("settled").unwrap());
    assert!(!store.folder_checkout_repair_pending("other").unwrap());
    store
        .finish_folder_checkout_repair(change.id, "live", None)
        .unwrap();
    assert!(!store.folder_checkout_repair_pending("live").unwrap());
    store.with_read(|conn| {
        for id in ["live","settled","other"] {
            let (origin, exec_origin, tree): (String,String,String) = conn.query_row(
                "SELECT t.parent_directory,x.origin_directory,t.worktree_json FROM manager_task t
                    JOIN work_item_executions x ON x.background_task_id=t.background_task_id WHERE t.background_task_id=?1",
                [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
            assert_eq!((origin.as_str(),exec_origin.as_str()),("/new/owner","/new/exec"));
            let tree: serde_json::Value = serde_json::from_str(&tree).unwrap();
            if id == "live" {
                assert_eq!(tree["repoRoot"],"/new");
                assert_eq!(tree["executionBinding"]["root"],"/new");
                assert_eq!(tree["executionBinding"]["registrationEpoch"],"new");
                assert_eq!(tree["executionBinding"]["commonDir"],"/new/.git");
                assert_eq!(tree["path"],"/checkout");
                assert_eq!(tree["otherField"],42);
            } else {
                assert_eq!(tree["repoRoot"],"/a/b");
                assert_eq!(tree["executionBinding"]["registrationEpoch"],"old");
            }
        }
        assert_eq!(conn.query_row("SELECT caller_directory||' '||json_extract(resolved_scope_json,'$.root') FROM consult", [], |r| r.get::<_, String>(0))?, "/new/caller /new");
        assert_eq!(conn.query_row("SELECT directory||' '||origin_dir FROM primary_session_evidence", [], |r| r.get::<_, String>(0))?, "/new/evidence /a/b/evidence");
        Ok(())
    }).unwrap();
}

#[cfg(unix)]
#[test]
fn rewrite_counts_bad_rows_and_keeps_moving_other_work() {
    let (_scratch, store) = fixture();
    store.with_board_write_for_test(|conn| conn.execute_batch(
        "INSERT INTO work_items(id,type,title,created_at,updated_at,origin_directory,run_defaults_json)
            VALUES('bad','item','bad row',1,1,'/a/b','{'),('good','item','good row',1,1,'/a/b',NULL);"
    )).unwrap();
    let change = hold(&store, "project", "/a/b", "hold", 20);
    store.follow_project_folder(change.id, "/new", 21).unwrap();
    finish_rewrite(&store, change.id, None);
    assert_eq!(
        store
            .folder_change(change.id)
            .unwrap()
            .unwrap()
            .rewrite_left,
        1
    );
    store
        .with_read(|conn| {
            assert_eq!(
                conn.query_row("SELECT row_key FROM folder_change_rewrite_skip", [], |r| {
                    r.get::<_, String>(0)
                })?,
                "bad"
            );
            assert_eq!(
                conn.query_row(
                    "SELECT origin_directory FROM work_items WHERE id='good'",
                    [],
                    |r| r.get::<_, String>(0)
                )?,
                "/new"
            );
            Ok(())
        })
        .unwrap();
}

#[cfg(unix)]
#[test]
fn only_open_folder_questions_linked_to_unsettled_work_follow() {
    let (_scratch, store) = fixture();
    store.with_board_write_for_test(|conn| conn.execute_batch(
        "INSERT INTO manager_task(background_task_id,status_snapshot,parent_directory,parent_project_id,time_created,time_updated,
                                  parent_origin_dir,parent_project_id_provisional)
            VALUES('task','completed','/a/b','project',1,1,'/a/b',0);
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,question,asked_at)
            VALUES('linked','user','session','task','question',1),('unlinked','user','session',NULL,'question',1);
         INSERT INTO policy_parked_ask(ask_id,domain,gate_id,subject_agent_id,project_root,created_at_ms)
            VALUES('linked','approval','linked','head','/a/b',1),('unlinked','approval','unlinked','head','/a/b',1);
         INSERT INTO worker_escape_request(request_id,worker_scope_ref,request_key,task_id,shell,command,folder,reason,state,
                   created_at_ms,resolved_at_ms)
            VALUES('pending','scope','pending','task','bash','true','/a/b/sub','request','pending',1,NULL),
                  ('declined','scope','declined','task','bash','true','/a/b/sub','request','declined',1,2),
                  ('unlinked','scope','unlinked',NULL,'bash','true','/a/b/sub','request','pending',1,NULL);
         INSERT INTO policy_domain_rule(domain,gate_id,scope_kind,scope_id,verdict,authored_by,created_at_ms,revision_at_write)
            VALUES('approval','linked','project','project','deny','person',1,1);"
    )).unwrap();
    let change = hold(&store, "project", "/a/b", "hold", 20);
    store.follow_project_folder(change.id, "/new", 21).unwrap();
    finish_rewrite(&store, change.id, None);
    store
        .with_read(|conn| {
            let paths: Vec<String> = conn
                .prepare("SELECT project_root FROM policy_parked_ask ORDER BY ask_id")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            assert_eq!(paths, ["/new", "/a/b"]);
            let paths: Vec<String> = conn
                .prepare("SELECT folder FROM worker_escape_request ORDER BY request_id")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            assert_eq!(paths, ["/a/b/sub", "/new/sub", "/a/b/sub"]);
            let decision: (String, String) =
                conn.query_row("SELECT scope_id,verdict FROM policy_domain_rule", [], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?;
            assert_eq!(decision, ("project".into(), "deny".into()));
            Ok(())
        })
        .unwrap();
}

#[cfg(unix)]
#[test]
fn work_already_in_a_nested_destination_is_not_rewritten() {
    let (_scratch, store) = fixture();
    store
        .with_board_write_for_test(|conn| {
            quick(conn, "chat", "project", "/a/b/new/sub")?;
            conn.execute_batch(
                "INSERT INTO work_items(id,type,title,created_at,updated_at,origin_directory)
            VALUES('old','item','old',1,1,'/a/b'),('already','item','there',1,1,'/a/b/new/sub');",
            )
        })
        .unwrap();
    let change = hold(&store, "project", "/a/b", "hold", 20);
    assert!(store.project_folder_is_held("project", "/a/b/new").unwrap());
    assert!(!store.project_folder_is_held("project", "/a/bc").unwrap());
    assert!(!store.project_folder_is_held("other", "/a/b").unwrap());
    store
        .follow_project_folder(change.id, "/a/b/new", 21)
        .unwrap();
    finish_rewrite(&store, change.id, None);
    let chat = store.quick_session("chat").unwrap().unwrap();
    assert_eq!(chat.folder, "/a/b/new/new/sub");
    let paths = store
        .with_read(|conn| {
            conn.prepare("SELECT origin_directory FROM work_items ORDER BY id")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(paths, ["/a/b/new/sub", "/a/b/new"]);
}

/// The other tests here name folders the way macOS and Linux do. None of those
/// names is a whole path on Windows, so Windows moves a folder of its own.
#[cfg(windows)]
#[test]
fn a_folder_moves_to_another_drive_on_windows() {
    const OLD: &str = r"C:\work\orchard";
    const SIMILAR: &str = r"C:\work\orchard2";
    const NEW: &str = r"D:\moved\orchard";
    let (_scratch, store) = fixture();
    let old_head = format!(r"{OLD}\head");
    let old_sub = format!(r"{OLD}\sub");
    store
        .with_board_write_for_test(|conn| {
            head(conn)?;
            conn.execute(
                "UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.project_root',?1)",
                [&old_head],
            )?;
            conn.execute("UPDATE runner_head_binding SET project_root=?1", [&old_head])?;
            conn.execute(
                "UPDATE entorhinal_head_registration SET project_root=?1",
                [&old_head],
            )?;
            quick(conn, "quick", "project", &old_sub)?;
            quick(conn, "similar", "project", SIMILAR)?;
            for (id, folder) in [("root", OLD), ("sub", old_sub.as_str()), ("similar", SIMILAR)] {
                conn.execute(
                    "INSERT INTO work_items(id,type,title,created_at,updated_at,origin_directory)
                        VALUES(?1,'item','test',1,1,?2)",
                    params![id, folder],
                )?;
            }
            let tree = json!({"path":r"C:\checkout", "repoRoot":OLD, "projectId":"project",
                "executionBinding":{"projectId":"project","root":OLD,
                    "incarnation":{"kind":"token","value":"clone"},"registrationEpoch":"old",
                    "commonDir":format!(r"{OLD}\.git")}})
            .to_string();
            conn.execute(
                "INSERT INTO manager_task(background_task_id,status_snapshot,parent_directory,worktree_json,time_created,time_updated)
                    VALUES('live','completed',?1,?2,1,1)",
                params![OLD, tree],
            )?;
            conn.execute(
                "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,terminal_state,origin_directory)
                    VALUES('live','root','live',1,NULL,?1)",
                [OLD],
            )?;
            Ok(())
        })
        .unwrap();
    let change = hold(&store, "project", OLD, "hold", 20);
    assert_eq!(change.chat_count, 2);
    store.follow_project_folder(change.id, NEW, 21).unwrap();
    finish_rewrite(
        &store,
        change.id,
        Some(&FolderChangeBinding {
            incarnation_token: "clone".into(),
            common_dir: format!(r"{NEW}\.git"),
            registration_epoch: "new".into(),
        }),
    );
    for (id, folder) in [
        ("quick", format!(r"{NEW}\sub")),
        ("similar", SIMILAR.to_owned()),
    ] {
        assert_eq!(store.quick_session(id).unwrap().unwrap().folder, folder);
    }
    store
        .with_read(|conn| {
            let head: (String, String) = conn.query_row(
                "SELECT json_extract(d.residence_address_json,'$.project_root'),b.project_root
                   FROM agent_residence d JOIN runner_head_binding b USING(agent_id)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let new_head = format!(r"{NEW}\head");
            assert_eq!(head, (new_head.clone(), new_head));
            let folders: Vec<String> = conn
                .prepare("SELECT origin_directory FROM work_items ORDER BY id")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            assert_eq!(folders, [NEW, SIMILAR, &format!(r"{NEW}\sub")]);
            let tree: String = conn.query_row(
                "SELECT worktree_json FROM manager_task WHERE background_task_id='live'",
                [],
                |r| r.get(0),
            )?;
            let tree: serde_json::Value = serde_json::from_str(&tree).unwrap();
            assert_eq!(tree["repoRoot"], NEW);
            assert_eq!(tree["executionBinding"]["root"], NEW);
            assert_eq!(tree["path"], r"C:\checkout");
            Ok(())
        })
        .unwrap();
}
