use super::*;

#[tokio::test]
async fn quick_sessions_delete_leaves_the_persons_picked_folder_and_its_files() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let picked = root.join("picked");
    std::fs::create_dir(&picked).unwrap();
    let file = picked.join("design-tokens.css");
    std::fs::write(&file, b"created in chat").unwrap();

    let fixture = Fixture {
        scope_release_file: Some(file.clone()),
        ..Default::default()
    };
    let service = service(&state);
    let opened = service
        .open(picked_request("chosen", &picked), &fixture, Some(&catalog))
        .await
        .unwrap();
    let value = &opened["session"];
    assert!(value.get("project_id").is_none());
    assert!(value.get("own_folder").is_none());
    let id = "qs_chosen";
    let row = state.store.quick_session(id).unwrap().unwrap();
    assert!(!row.own_folder);
    assert_eq!(row.project_id, None);
    assert_eq!(
        Path::new(&row.folder).canonicalize().unwrap(),
        picked.canonicalize().unwrap()
    );
    let scope = prefrontal_base::scope_owner::quick_sessions::quick_session_scope(&row);
    assert_eq!(scope.project_id, None);
    assert_eq!(scope.workdir.as_deref(), Some(row.folder.as_str()));
    let facts = state.store.attribution_read(0, 100).unwrap().facts;
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].project_id, None);
    assert!(!own_folder::root(&state.store)
        .unwrap()
        .join("quick-sessions")
        .exists());

    fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));
    service
        .delete(json!({"request_key":"delete-chosen","id":id}), &fixture)
        .await
        .unwrap();
    service.cleanup_delete(id, &fixture).await;
    assert!(state.store.quick_session(id).unwrap().is_none());
    assert_eq!(std::fs::read(&file).unwrap(), b"created in chat");
}

#[tokio::test]
async fn quick_sessions_retry_an_unavailable_picked_folder_with_the_same_key() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let fixture = Fixture {
        picked_unavailable: true.into(),
        ..Default::default()
    };
    let service = service(&state);
    let picked = root.join("picked-later");
    std::fs::create_dir(&picked).unwrap();
    let request = picked_request("choose-after-allow", &picked);
    assert_eq!(
        service
            .open(request.clone(), &fixture, Some(&catalog))
            .await
            .unwrap_err()
            .code,
        "folder_unavailable"
    );
    assert!(state
        .store
        .pending_quick_session_open("choose-after-allow")
        .unwrap()
        .is_none());
    assert!(fixture.sent.lock().unwrap().is_empty());
    service
        .open(request, &fixture, Some(&catalog))
        .await
        .unwrap();
    assert_eq!(fixture.sent.lock().unwrap().len(), 1);

    let missing = root.join("missing-when-picked");
    let request = picked_request("choose-while-missing", &missing);
    assert_eq!(
        service
            .open(request.clone(), &fixture, Some(&catalog))
            .await
            .unwrap_err()
            .code,
        "folder_not_found"
    );
    std::fs::create_dir(&missing).unwrap();
    assert_eq!(
        service
            .open(request, &fixture, Some(&catalog))
            .await
            .unwrap_err()
            .code,
        "folder_not_found"
    );
    assert_eq!(fixture.sent.lock().unwrap().len(), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn quick_sessions_delete_retries_instead_of_following_a_workspace_link() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let service = service(&state);
    let fixture = Fixture::default();
    fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));
    let opened = service
        .open(without_project("linked"), &fixture, Some(&catalog))
        .await
        .unwrap();
    let folder = Path::new(opened["session"]["folder"].as_str().unwrap());
    let parent = folder.parent().unwrap();
    let backup = root.join("workspace-backup");
    std::fs::rename(parent, &backup).unwrap();
    let outside = root.join("outside");
    std::fs::create_dir_all(outside.join("qs_linked")).unwrap();
    std::os::unix::fs::symlink(&outside, parent).unwrap();
    service
        .delete(
            json!({"request_key":"delete-linked","id":"qs_linked"}),
            &fixture,
        )
        .await
        .unwrap();
    service.cleanup_delete("qs_linked", &fixture).await;
    assert!(outside.join("qs_linked").is_dir());
    assert_eq!(
        state.store.quick_session_delete_step("qs_linked").unwrap(),
        Some(DeleteStep::ReleaseScope)
    );

    std::fs::remove_file(parent).unwrap();
    std::fs::rename(backup, parent).unwrap();
    service.cleanup_delete("qs_linked", &fixture).await;
    assert!(!folder.exists());
    assert!(state.store.quick_session("qs_linked").unwrap().is_none());
}

#[tokio::test]
async fn quick_sessions_refused_open_removes_its_workspace() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let fixture = Fixture {
        omit_keep: true,
        ..Default::default()
    };
    let service = service(&state);
    let params = without_project("refused");
    for _ in 0..2 {
        assert_eq!(
            service
                .open(params.clone(), &fixture, Some(&catalog))
                .await
                .unwrap_err()
                .code,
            "persona_unavailable"
        );
        assert!(state
            .store
            .pending_quick_session_open("refused")
            .unwrap()
            .is_none());
        assert!(!own_folder::root(&state.store)
            .unwrap()
            .join("quick-sessions/qs_refused")
            .exists());
    }
    assert!(fixture.sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn quick_sessions_reopen_a_pending_workspace_with_the_saved_send() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let fixture = Fixture {
        lose_first_reply: true.into(),
        ..Default::default()
    };
    let params = without_project("replayed");
    // The running handler keeps its own store open in background tasks. Use a
    // separate database so dropping the service also ends its writer lease.
    let descriptor = prefrontal_core_store::dev_descriptor(
        "quick-session-replay-test",
        root.join("replay.sqlite").to_string_lossy(),
    );
    let open_store =
        || Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
    let folder = {
        let store = open_store();
        let service = Service::new(Arc::clone(&store));
        assert!(service
            .open(params.clone(), &fixture, Some(&catalog))
            .await
            .is_err());
        let row = store
            .pending_quick_session_open("replayed")
            .unwrap()
            .unwrap();
        assert!(Path::new(&row.folder).is_dir());
        row.folder
    };
    // Replay the saved send without preparing a new plan. The folder still
    // has to be opened first, even if it went missing between processes.
    std::fs::remove_dir(&folder).unwrap();
    let store = open_store();
    let resumed = Service::new(Arc::clone(&store));
    let reply = resumed.open(params, &fixture, None).await.unwrap();
    assert_eq!(reply["session"]["folder"], folder);
    assert!(Path::new(&folder).is_dir());
    assert!(store
        .pending_quick_session_open("replayed")
        .unwrap()
        .is_none());
    let sent = fixture.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1]);
}

#[tokio::test]
async fn quick_sessions_delete_workspace_only_after_releasing_the_scope() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let service = service(&state);
    let opened = service
        .open(
            without_project("removed"),
            &Fixture::default(),
            Some(&catalog),
        )
        .await
        .unwrap();
    let folder = Path::new(opened["session"]["folder"].as_str().unwrap());
    let file = folder.join("design-tokens.css");
    std::fs::write(&file, b"created in chat").unwrap();
    let fixture = Fixture {
        scope_release_file: Some(file),
        ..Default::default()
    };
    fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));
    let id = "qs_removed";
    service
        .delete(json!({"request_key":"delete-own-folder","id":id}), &fixture)
        .await
        .unwrap();
    assert!(folder.is_dir());
    service.cleanup_delete(id, &fixture).await;
    assert!(!folder.exists());
    assert!(state.store.quick_session(id).unwrap().is_none());
    assert_eq!(
        fixture.cleanup.lock().unwrap().as_slice(),
        [
            "chats.forget",
            "session.release",
            "chat.erase",
            "scope.release",
            "chats.forget"
        ]
    );
}

/// A person can go on in the folder of an earlier session by picking it for a new one.
#[tokio::test]
async fn quick_sessions_delete_leaves_a_workspace_that_another_session_works_in() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let service = service(&state);
    let fixture = Fixture::default();
    let first = service
        .open(without_project("first"), &fixture, Some(&catalog))
        .await
        .unwrap();
    let folder = PathBuf::from(first["session"]["folder"].as_str().unwrap());
    let site = folder.join("site");
    std::fs::create_dir(&site).unwrap();
    service
        .open(picked_request("second", &site), &fixture, Some(&catalog))
        .await
        .unwrap();
    std::fs::write(site.join("index.html"), b"made in the second session").unwrap();

    for id in ["qs_first", "qs_second"] {
        fixture
            .erase_samples
            .lock()
            .unwrap()
            .push_back(EraseSample(ERASED));
        service
            .delete(
                json!({"request_key":format!("delete-{id}"),"id":id}),
                &fixture,
            )
            .await
            .unwrap();
        service.cleanup_delete(id, &fixture).await;
        assert!(state.store.quick_session(id).unwrap().is_none());
        // The second session's folder was picked, so it stays with its files.
        assert!(site.join("index.html").is_file(), "after {id}");
    }
}

#[tokio::test]
async fn quick_sessions_delete_leaves_a_folder_not_assigned_to_the_session() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let fixture = Fixture::default();
    let mut row = fixture
        .resolve_open(
            &state.store,
            "mismatch",
            &serde_json::from_value(without_project("mismatch")).unwrap(),
        )
        .await
        .unwrap();
    let expected = PathBuf::from(&row.folder);
    std::fs::create_dir_all(&expected).unwrap();
    let other = root.join("unrelated-folder");
    std::fs::create_dir(&other).unwrap();
    row.folder = other.to_str().unwrap().to_owned();
    row.context_provider = Some(CONTEXT.into());
    assert!(state.store.reserve_quick_session(&row, "mismatch").unwrap());
    state
        .store
        .finish_quick_session_open(&row.open_request_key, &row, "{}", NOW)
        .unwrap();
    fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));
    let service = service(&state);
    service
        .delete(
            json!({"request_key":"delete-mismatch","id":row.id}),
            &fixture,
        )
        .await
        .unwrap();
    service.cleanup_delete(&row.id, &fixture).await;
    assert!(other.is_dir());
    assert!(expected.is_dir());
    assert!(state.store.quick_session(&row.id).unwrap().is_none());
}

#[tokio::test]
async fn a_restored_chat_whose_project_is_missing_here_can_be_deleted() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let fixture = Fixture::default();
    let service = service(&state);
    service
        .open(open(SESSION_CHAT), &fixture, Some(&catalog))
        .await
        .unwrap();
    let id = "qs_chat";
    let old = "/srv/old/project";
    let occupied = PathBuf::from(own_folder::spelling(&state.store, "qs_chat-restored-2").unwrap());
    std::fs::create_dir_all(&occupied).unwrap();
    let file = occupied.join("notes.md");
    std::fs::write(&file, b"from the last restore").unwrap();
    let empty = occupied.with_file_name("qs_chat-restored-3");
    std::fs::create_dir(&empty).unwrap();
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE quick_sessions SET folder=?2,restore_folder='project' WHERE id=?1",
                [id, old],
            )
        })
        .unwrap();
    fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));

    let request = json!({"request_key":"delete-restored","id":id});
    assert_eq!(
        service.delete(request, &fixture).await.unwrap(),
        json!({"deleted":true})
    );
    let row = state.store.quick_session(id).unwrap().unwrap();
    assert_eq!((row.project_id, row.scope_epoch), (None, 4));
    assert!(row.own_folder && Path::new(&row.folder).is_dir());
    service.cleanup_delete(id, &fixture).await;
    assert!(state.store.quick_session(id).unwrap().is_none());
    assert!(!Path::new(&row.folder).exists());
    assert!(!Path::new(old).exists());
    assert_eq!(std::fs::read(&file).unwrap(), b"from the last restore");
    assert!(empty.is_dir());
}
