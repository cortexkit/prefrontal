pub(super) fn request(rt: &ManagerRuntime, task: &str, item: &str, attach: Value) -> Value {
    json!({
        "backgroundTaskId": task, "workItemId": item, "launchIdempotencyKey": task,
        "workItemCreate": {"id": item, "type": "task", "title": "Read private evidence"},
        "providerId": "prov", "parentSessionId": "parent", "agent": "mason",
        "directory": rt.core_ctx.project_root, "model": "mock/model",
        "initialPrompt": {"parts": [{"type": "text", "text": "Read private evidence"}]},
        "attach": attach,
    })
}

pub(super) fn assert_not_recorded(rt: &ManagerRuntime, trees: &Path, task: &str, item: &str) {
    assert!(rt.store.get_task(task).unwrap().is_none());
    assert!(rt.store.get_item(item).unwrap().is_none());
    assert!(std::fs::read_dir(trees).unwrap().next().is_none());
    assert!(retry_fixture_git(
        rt.core_ctx.project_root.to_str().unwrap(),
        &["branch", "--list", &format!("alfonso/task/{task}-*"),]
    )
    .is_empty());
}

fn nested_attachment(rt: &ManagerRuntime) -> std::path::PathBuf {
    let root = &rt.core_ctx.project_root;
    init_git_repo(root);
    std::fs::create_dir(root.join("notes")).unwrap();
    std::fs::write(
        root.join("notes/.gitignore"),
        "/private.md\n/prepared-input\n",
    )
    .unwrap();
    retry_fixture_git(root.to_str().unwrap(), &["add", "notes/.gitignore"]);
    retry_fixture_git(
        root.to_str().unwrap(),
        &["commit", "-qm", "ignore private notes"],
    );
    let source = root.join("notes/private.md");
    std::fs::write(&source, "before saving").unwrap();
    source
}

#[tokio::test]
async fn work_attach_records_pending_item_before_checkout_and_copies_after_restart() {
    let trees = prefrontal_test_support::ScratchDir::new("attach-before-checkout");
    let rt = work_attachment_runtime(trees.path());
    let source = nested_attachment(&rt);
    let held = crate::manager_runtime::tests::hold_fixture_project_pools(&rt);
    let id = "bg_attach_pending_before_checkout";
    let item = "wi_attach_pending_before_checkout";
    let reply = rt
        .launch(request(&rt, id, item, json!([source, source])))
        .await
        .unwrap();
    assert_eq!(reply["state"], "queued", "{reply}");
    assert_eq!(
        reply["hydrationNotice"], "Copied into the worker's checkout: 1 file (13 B).",
        "{reply}"
    );
    let task = rt.store.get_task(id).unwrap().unwrap();
    let tree = parse_worktree(&task).unwrap();
    assert_eq!(rt.store.executions(item).unwrap(), [id]);
    assert!(rt.store.get_item(item).unwrap().is_some());
    assert!(
        tree.pending_create,
        "the launch must be durable before checkout starts"
    );
    assert!(!Path::new(&tree.path).exists());
    assert!(retry_fixture_git(&tree.repo_root, &["branch", "--list", &tree.branch]).is_empty());

    std::fs::write(&source, "read after restart").unwrap();
    let restarted = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
        Arc::clone(&rt.store),
        rt.core_ctx.connection_file.clone(),
        rt.core_ctx.sqlite_path.clone(),
        rt.core_ctx.project_root.clone(),
        Arc::new(FakeRouteCooldownRecorder::default()),
    ));
    restarted.core_ctx.projects_consumer.store(Arc::new(
        crate::task_lifecycle::launch_admission::tests::SingleRootAuthority,
    ));
    *restarted.core_ctx.worktrees.lock().unwrap() = rt.core_ctx.worktrees.lock().unwrap().clone();
    restarted.core_ctx.worktrees.lock().unwrap().prepare = Some(vec![
        "cat notes/private.md > notes/prepared-input; printf ' prepared' >> notes/private.md"
            .into(),
    ]);
    script_broca_masons(&restarted, 1);
    assert_eq!(restarted.rehydrate_on_boot().unwrap(), (0, 1));
    assert_eq!(
        restarted
            .work
            .promote_queued(restarted.owned_work_ports())
            .await,
        1
    );
    wait_project_cap_running(&restarted, id).await;
    let task = restarted.store.get_task(id).unwrap().unwrap();
    let tree = parse_worktree(&task).unwrap();
    assert!(!tree.pending_create);
    assert_eq!(
        std::fs::read_to_string(Path::new(&tree.path).join("notes/prepared-input")).unwrap(),
        "read after restart"
    );
    assert_eq!(
        std::fs::read_to_string(Path::new(&tree.path).join("notes/private.md")).unwrap(),
        "read after restart prepared"
    );
    assert!(restarted
        .work
        .broca_worker_test
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .sends
        .is_empty());
    drop(held);
}

#[tokio::test]
async fn work_attach_failed_copy_marks_saved_execution_and_removes_checkout() {
    let trees = prefrontal_test_support::ScratchDir::new("attach-copy-failed");
    let rt = work_attachment_runtime(trees.path());
    let source = nested_attachment(&rt);
    let id = "bg_attach_copy_failed";
    let item = "wi_attach_copy_failed";
    let held = crate::manager_runtime::tests::hold_fixture_project_pools(&rt);
    script_broca_masons(&rt, 1);
    let reply = rt
        .launch(request(&rt, id, item, json!([source])))
        .await
        .unwrap();
    assert_eq!(reply["state"], "queued", "{reply}");
    std::fs::remove_file(source).unwrap();
    drop(held);
    assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 1);
    let task = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let task = rt.store.get_task(id).unwrap().unwrap();
            if task
                .task_state
                .as_deref()
                .is_some_and(is_terminal_state_token)
            {
                break task;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("failed attachment restore was not recorded");
    assert_eq!(rt.store.executions(item).unwrap(), [id]);
    assert_eq!(
        task.terminal_reason.as_deref(),
        Some("worktree_create_failed")
    );
    assert!(task
        .last_error
        .as_deref()
        .unwrap()
        .starts_with("attach_missing:"));
    assert!(!Path::new(&parse_worktree(&task).unwrap().path).exists());
    assert_eq!(
        rt.work
            .broca_worker_test
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .sends
            .len(),
        1
    );
}

#[tokio::test]
async fn work_attach_cancelled_during_commit_check_leaves_no_launch() {
    let trees = prefrontal_test_support::ScratchDir::new("attach-cancelled");
    let rt = work_attachment_runtime(trees.path());
    let source = nested_attachment(&rt);
    let id = "bg_attach_cancelled";
    let item = "wi_attach_cancelled";
    let (release, wait_for_release) = std::sync::mpsc::channel::<()>();
    let wait_for_release = std::sync::Mutex::new(wait_for_release);
    let entered = Arc::new(tokio::sync::Notify::new());
    let left = Arc::new(tokio::sync::Notify::new());
    let _observe = crate::task_lifecycle::work_attachments::observe_commit_check_for_tests(
        &rt.core_ctx.project_root,
        {
            let (entered, left) = (entered.clone(), left.clone());
            move || {
                entered.notify_one();
                let _ = wait_for_release.lock().unwrap().recv();
                left.notify_one();
            }
        },
    );
    let launch = tokio::spawn({
        let rt = rt.clone();
        async move { rt.launch(request(&rt, id, item, json!([source]))).await }
    });
    tokio::time::timeout(Duration::from_secs(10), entered.notified())
        .await
        .unwrap();
    launch.abort();
    assert!(launch.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), left.notified())
        .await
        .unwrap();
    assert_not_recorded(&rt, trees.path(), id, item);
}
