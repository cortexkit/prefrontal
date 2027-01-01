use super::*;
use rusqlite::params;

fn quick(store: &AlfonsoCoreStore, id: &str, name: &str, project: Option<&str>, folder: &str) {
    store.with_conn(|conn| {
        conn.execute("INSERT INTO quick_session_names VALUES(?1,?2)", [name,id])?;
        conn.execute(
            "INSERT INTO quick_session_requests(request_key,method,fingerprint) VALUES(?1,'session.open','saved')", [name],
        )?;
        conn.execute(
            "INSERT INTO quick_sessions(id,session,project_id,folder,persona,persona_version,persona_incarnation,
              persona_revision_json,persona_templates_json,model_provider,model_id,runner,harness,scope,created_at_ms,
              open_request_key,first_send_json,run_epoch,run_seq)
             VALUES(?1,?2,?3,?4,'persona','1','I','{}','{}','provider','model','broca','broca',?2,1,?2,
                    '{\"prompt\":\"saved message\",\"plan\":{}}','run',17)", params![id,name,project,folder],
        )?;
        conn.execute(
            "INSERT INTO session_description(scope_ref,plan_id,scope_epoch,read_only,step_transforms_json,recorded_at_ms)
             VALUES(?1,?2,1,0,'[]',1)", params![name,"a".repeat(64)],
        )?;
        Ok(())
    }).unwrap();
}

#[test]
fn an_open_from_the_previous_store_replays_with_the_id_of_the_quick_session() {
    use crate::quick_sessions::RequestState;

    let root = ScratchDir::new("restored-open-receipt");
    let here_path = root.join("here/store.db");
    let here = store(&here_path);
    quick(&here, "qs_here", "request-id", None, "/srv/here/workspace");
    here.save_quick_session_reply(
        "request-id",
        r#"{"Ok":{"session":{"id":"qs_here","folder":"/srv/here/workspace"}}}"#,
    )
    .unwrap();
    let backup = store(&root.join("copy/store.db"));
    backup
        .put_to_rest_areas(
            &restored(false, Some(&here_path)),
            &[Area::QuickSessions],
            &mut |_| {},
        )
        .unwrap();
    let RequestState::Replay(reply) = backup
        .claim_quick_session_request("request-id", "session.open", "saved")
        .unwrap()
    else {
        panic!("the same request should replay its saved receipt");
    };
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&reply).unwrap(),
        json!({"Ok":{"id":"qs_here"}})
    );
}

#[test]
fn cross_computer_restore_keeps_both_titles_from_here_when_present() {
    let root = ScratchDir::new("restored-quick-titles");
    for (schema, expected_title) in [("current", Some("Title I chose")), ("older", None)] {
        let here_path = root.join(format!("{schema}/here/store.db"));
        let here = store(&here_path);
        let backup = store(&root.join(format!("{schema}/backup/store.db")));
        quick(&here, "qs_shared", "same-chat", None, "/srv/here");
        quick(&backup, "qs_shared", "same-chat", None, "/srv/backup");
        here.with_conn(|conn| {
            conn.execute_batch(
                "UPDATE quick_sessions SET opened=1,title='Automatic title',person_title='Title I chose';",
            )?;
            if expected_title.is_none() {
                conn.execute_batch("ALTER TABLE quick_sessions DROP COLUMN person_title;")?;
            }
            Ok(())
        })
        .unwrap();
        backup
            .put_to_rest_areas(
                &restored(false, Some(&here_path)),
                &[Area::QuickSessions],
                &mut |_| {},
            )
            .unwrap();

        let rows = backup.list_quick_sessions(None, None, 10).unwrap();
        assert_eq!(rows.len(), 1, "{schema}");
        assert_eq!(
            rows[0].title.as_deref(),
            Some("Automatic title"),
            "{schema}"
        );
        assert_eq!(
            rows[0].person_title.as_deref(),
            expected_title,
            "{schema}: carried person title"
        );
    }
}

#[test]
fn restore_carries_quick_session_and_queues_only_named_fonsos_chats() {
    let root = ScratchDir::new("restored-quick-sessions");
    let local = ScratchDir::new("restored-quick-sessions-here");
    let here_path = local.join("store.db");
    let here = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "restored-here",
        here_path.to_string_lossy(),
    ))
    .unwrap();
    let backup = store(&root.join("copy.db"));
    quick(
        &backup,
        "qs_collision",
        "old-name",
        None,
        "/srv/old/workspace",
    );
    quick(
        &backup,
        "qs_project",
        "project-chat",
        Some("project"),
        "/srv/old/project",
    );
    quick(
        &backup,
        "qs_own",
        "own-chat",
        None,
        "/srv/old/quick-sessions/qs_own",
    );
    quick(
        &backup,
        "qs_delete",
        "deleting-chat",
        Some("project"),
        "/srv/old/project",
    );
    backup
        .with_conn(|conn| {
            conn.execute(
        "UPDATE quick_sessions SET opened=1,delete_request_key='delete' WHERE id='qs_delete'",[],
    )
        })
        .unwrap();
    quick(
        &here,
        "qs_collision",
        "here-name",
        None,
        "/srv/here/workspace",
    );
    for (agent, chat) in [("gone", "gone-chat"), ("kept", "kept-chat")] {
        here.register_inbox_test_head(agent, "broca", chat).unwrap();
    }
    here.with_board_write_for_test(|conn| conn.execute_batch(
        "UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.project_root','/srv/here/project');
         INSERT INTO manager_task(background_task_id,session_id,parent_session_id,parent_directory,status_snapshot,substrate,time_created,time_updated)
         VALUES('task','worker-chat','gone-chat','/srv/here/project','{}','broca',1,1);",
    )).unwrap();
    here.with_conn(|conn| {
        conn.execute_batch(
            "UPDATE quick_session_version SET version=71;
         DROP TRIGGER quick_session_scope_relocated;
         ALTER TABLE quick_sessions DROP COLUMN restore_folder;
         ALTER TABLE quick_sessions DROP COLUMN scope_epoch;
         ALTER TABLE quick_sessions DROP COLUMN last_turn_failure_json;",
        )
    })
    .unwrap();
    let gone_fonsos = ["gone".to_owned()];
    backup
        .put_to_rest_areas(
            &Restored {
                gone_fonsos: &gone_fonsos,
                ..restored(false, Some(&here_path))
            },
            &[Area::QuickSessions],
            &mut |_| {},
        )
        .unwrap();

    let kept = backup
        .pending_quick_session_open("here-name")
        .unwrap()
        .unwrap();
    assert_eq!(kept.id, "qs_collision");
    assert_eq!(kept.folder, "/srv/here/workspace");
    assert_eq!(kept.restore_folder, None);
    assert!(backup
        .pending_quick_session_open("old-name")
        .unwrap()
        .is_none());
    assert_eq!(backup.quick_session_version().unwrap(), 72);
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT run_seq FROM quick_sessions WHERE id='qs_collision'"
        ),
        17
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT count(*) FROM session_description WHERE scope_ref='here-name'"
        ),
        1
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT count(*) FROM session_description WHERE scope_ref='old-name'"
        ),
        0
    );
    let send = backup
        .saved_quick_session_first_send("qs_collision")
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&send).unwrap()["prompt"],
        "saved message"
    );

    let rows = backup.restored_quick_folders().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| (row.id.as_str(), row.own))
            .collect::<Vec<_>>(),
        [
            ("qs_delete", false),
            ("qs_own", true),
            ("qs_project", false)
        ]
    );
    assert_eq!(backup.live_quick_session_scopes().unwrap().len(), 1);
    assert_eq!(
        backup
            .bind_restored_quick_folder(&rows[2], "/srv/here/project")
            .unwrap(),
        Some(73)
    );
    let project = backup
        .pending_quick_session_open("project-chat")
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            project.folder.as_str(),
            project.scope_epoch,
            project.restore_folder
        ),
        ("/srv/here/project", 2, None)
    );
    assert_eq!(
        backup
            .bind_restored_quick_folder(&rows[2], "/elsewhere")
            .unwrap(),
        None
    );
    assert_eq!(
        backup
            .bind_restored_quick_folder(&rows[0], "/srv/here/project")
            .unwrap(),
        Some(74)
    );
    assert_eq!(
        backup.pending_quick_session_deletes().unwrap()[0].0,
        "delete"
    );

    assert_eq!(scalar::<String>(&backup,"SELECT group_concat(session_id) FROM (SELECT session_id FROM runner_session_release ORDER BY session_id)"),"gone-chat,worker-chat");
    assert!(backup.get_agent_row("gone").unwrap().is_none());
    assert!(here.get_agent_row("gone").unwrap().is_some());
}

#[test]
fn repeated_same_computer_restore_keeps_the_newer_scope_epoch() {
    let root = ScratchDir::new("restored-quick-epoch");
    let local = ScratchDir::new("restored-quick-epoch-here");
    let here_path = local.join("store.db");
    let here = store(&here_path);
    let backup = store(&root.join("copy.db"));
    quick(&backup, "qs_own", "same-chat", None, "/srv/old/workspace");
    quick(&here, "qs_own", "same-chat", None, "/srv/here/workspace");
    here.with_conn(|conn| conn.execute("UPDATE quick_sessions SET scope_epoch=5", []))
        .unwrap();

    backup
        .put_to_rest_areas(
            &restored(true, Some(&here_path)),
            &[Area::QuickSessions],
            &mut |_| {},
        )
        .unwrap();
    let row = backup.restored_quick_folders().unwrap().pop().unwrap();
    assert_eq!(row.scope_epoch, 5);
    assert_eq!(
        backup.reserve_restored_quick_epoch(&row, 0).unwrap(),
        Some(6)
    );
    assert_eq!(
        backup.reserve_restored_quick_epoch(&row, 6).unwrap(),
        Some(7)
    );
    assert_eq!(
        backup.reserve_restored_quick_epoch(&row, 0).unwrap(),
        Some(7)
    );
    assert!(backup
        .bind_restored_quick_folder(&row, "/srv/new/workspace")
        .unwrap()
        .is_some());
    assert_eq!(
        backup
            .pending_quick_session_open("same-chat")
            .unwrap()
            .unwrap()
            .scope_epoch,
        7
    );
}

#[test]
fn restore_refuses_missing_required_here_column_without_a_partial_copy() {
    let root = ScratchDir::new("restored-quick-schema");
    let local = ScratchDir::new("restored-quick-schema-here");
    let here_path = local.join("store.db");
    let here = store(&here_path);
    let backup = store(&root.join("copy.db"));
    quick(&backup, "qs_before", "old", None, "/srv/old/workspace");
    here.with_conn(|conn| {
        conn.execute_batch(
            "ALTER TABLE quick_sessions RENAME COLUMN first_send_json TO cannot_read",
        )
    })
    .unwrap();
    let error = backup
        .put_to_rest_areas(
            &restored(false, Some(&here_path)),
            &[Area::QuickSessions],
            &mut |_| {},
        )
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("restore_here_missing_column:quick_sessions.first_send_json"),
        "{error}"
    );
    assert_eq!(
        backup
            .pending_quick_session_open("old")
            .unwrap()
            .unwrap()
            .restore_folder,
        None
    );
    assert!(backup.restored_marker().unwrap().is_none());
}
