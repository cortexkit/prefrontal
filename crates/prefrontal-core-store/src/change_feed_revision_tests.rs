use super::*;

#[test]
fn inbox_pending_fence_tracks_both_sides_of_a_target_change() {
    let feed = ChangeFeed::new();
    let mut conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE inbox_item (target_kind TEXT, target_id TEXT, state TEXT);
         INSERT INTO inbox_item VALUES ('head', 'a', 'pending');
         CREATE TABLE unrelated (id INTEGER);
         CREATE TABLE wake_policy (id INTEGER);",
    )
    .unwrap();
    feed.install(
        &mut conn,
        &BTreeSet::from(["inbox_item", "unrelated", "wake_policy"]),
    )
    .unwrap();
    let token = |target| feed.inbox_pending_revision(target).unwrap();
    let (a, b, c) = (token("head:a"), token("head:b"), token("head:c"));

    conn.execute_batch("BEGIN; DELETE FROM inbox_item; ROLLBACK;")
        .unwrap();
    feed.publish_committed(&conn);
    assert_eq!(feed.inbox_input_revision(), Some(0));
    assert!(Arc::ptr_eq(&a, &token("head:a")));

    conn.execute_batch("INSERT INTO unrelated VALUES (1);")
        .unwrap();
    feed.publish_committed(&conn);
    assert_eq!(feed.inbox_input_revision(), Some(0));
    assert!(Arc::ptr_eq(&a, &token("head:a")));

    conn.execute_batch("UPDATE inbox_item SET target_id='b';")
        .unwrap();
    assert_eq!(feed.inbox_input_revision(), None);
    assert!(feed.inbox_pending_revision("head:a").is_none());
    assert!(feed.inbox_pending_revision("head:b").is_none());
    assert!(Arc::ptr_eq(&c, &token("head:c")));
    feed.publish_committed(&conn);
    assert_eq!(feed.inbox_input_revision(), Some(1));
    assert!(!Arc::ptr_eq(&a, &token("head:a")));
    assert!(!Arc::ptr_eq(&b, &token("head:b")));
    assert!(Arc::ptr_eq(&c, &token("head:c")));

    conn.execute_batch("INSERT INTO wake_policy VALUES (1);")
        .unwrap();
    feed.publish_committed(&conn);
    assert_eq!(feed.inbox_input_revision(), Some(2));
    assert!(Arc::ptr_eq(&c, &token("head:c")));
}

#[test]
fn manager_task_cache_fence_is_unavailable_until_commit_is_confirmed() {
    let feed = ChangeFeed::new();
    let mut conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE manager_task (id INTEGER); CREATE TABLE unrelated (id INTEGER);",
    )
    .unwrap();
    feed.install(&mut conn, &BTreeSet::from(["manager_task", "unrelated"]))
        .unwrap();
    assert_eq!(feed.manager_task_revision(), Some(0));

    conn.execute("INSERT INTO manager_task VALUES (1)", [])
        .unwrap();
    assert_eq!(feed.current_seq(), 0);
    assert_eq!(feed.manager_task_revision(), None);
    feed.publish_committed(&conn);
    assert_eq!(feed.manager_task_revision(), Some(1));

    conn.execute("INSERT INTO unrelated VALUES (1)", [])
        .unwrap();
    assert_eq!(feed.manager_task_revision(), Some(1));
    feed.publish_committed(&conn);
    assert_eq!(feed.current_seq(), 2);
    assert_eq!(feed.manager_task_revision(), Some(1));

    conn.execute_batch("BEGIN; INSERT INTO manager_task VALUES (2); ROLLBACK;")
        .unwrap();
    feed.publish_committed(&conn);
    assert_eq!(feed.manager_task_revision(), Some(1));
}

#[test]
fn details_execution_fence_covers_heartbeat_only_commits_before_they_are_published() {
    let feed = ChangeFeed::new();
    let mut conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE manager_task_run_heartbeat(background_task_id TEXT,run_observation_json TEXT);
         INSERT INTO manager_task_run_heartbeat VALUES('a','{}');",
    ).unwrap();
    // Heartbeats can change the runs an execution shows even when no watch observes them.
    feed.install(&mut conn, &BTreeSet::new()).unwrap();
    let at = feed.with_execution_fence(|fence| fence.revision()).unwrap();
    let holds = |id| feed.with_execution_fence(|fence| fence.holds(at, "task", id, &[]));
    conn.execute_batch("BEGIN; DELETE FROM manager_task_run_heartbeat; ROLLBACK;")
        .unwrap();
    feed.publish_committed(&conn);
    assert_eq!(holds("a"), Some(true));

    conn.execute_batch("UPDATE manager_task_run_heartbeat SET background_task_id='b';")
        .unwrap();
    assert_eq!(holds("a"), None);
    feed.publish_committed(&conn);
    assert_eq!(feed.current_seq(), 0, "there was no watch input");
    assert_eq!(holds("a"), Some(false));
    assert_eq!(holds("b"), Some(false));
    assert_eq!(holds("other"), Some(true));
}

#[test]
fn worktree_launch_fence_covers_visible_commits_before_publication() {
    use prefrontal_core::manager::ManagerTaskStore;

    let scratch = crate::ScratchDir::new("launch-fence");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "launch-fence",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let feed = store.change_feed();
    let seq = feed.current_seq();
    assert_eq!(feed.worktree_launch_revision(), Some(0));
    store
        .with_conn(|writer| {
            writer.execute_batch(
                r#"INSERT INTO manager_task
                    (background_task_id, status_snapshot, worktree_json, time_created, time_updated)
                    VALUES ('bg_launch_fence', 'running', '{"repoRoot":"/repo"}', 1, 1);"#,
            )?;
            assert_eq!(feed.current_seq(), seq);
            assert_eq!(feed.worktree_launch_revision(), None);
            let rows = store.list_worktree_pool_recent_launch_repos(0).unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].repo_root, "/repo");
            Ok(())
        })
        .unwrap();
    assert_eq!(feed.worktree_launch_revision(), Some(1));

    let write = |sql| store.with_conn(|writer| writer.execute_batch(sql)).unwrap();
    write(
        r#"UPDATE manager_task SET worktree_json='{"repoRoot":"/repo","path":"/other"}'
             WHERE background_task_id='bg_launch_fence';"#,
    );
    write("BEGIN; DELETE FROM manager_task WHERE background_task_id='bg_launch_fence'; ROLLBACK;");
    assert_eq!(feed.worktree_launch_revision(), Some(1));

    write("UPDATE manager_task SET time_created=2 WHERE background_task_id='bg_launch_fence';");
    assert_eq!(feed.worktree_launch_revision(), Some(2));
    assert_eq!(
        store.list_worktree_pool_recent_launch_repos(0).unwrap()[0].last_launched_at,
        2
    );

    write("UPDATE manager_task SET worktree_json=NULL WHERE background_task_id='bg_launch_fence';");
    assert_eq!(feed.worktree_launch_revision(), Some(3));
    assert!(store
        .list_worktree_pool_recent_launch_repos(0)
        .unwrap()
        .is_empty());

    write(
        r#"UPDATE manager_task SET worktree_json='{"repoRoot":"/repo"}'
             WHERE background_task_id='bg_launch_fence';"#,
    );
    assert_eq!(feed.worktree_launch_revision(), Some(4));
    write("DELETE FROM manager_task WHERE background_task_id='bg_launch_fence';");
    assert_eq!(feed.worktree_launch_revision(), Some(5));
}

#[test]
fn waiting_review_cache_fence_covers_commits_before_they_are_published() {
    let feed = ChangeFeed::new();
    let mut conn = Connection::open_in_memory().unwrap();
    let tables = [
        "work_item_executions",
        "work_items",
        "work_owner",
        "manager_task",
        "manager_task_result",
        "work_dispatch_intent",
        "effect_intent",
    ];
    for table in tables.into_iter().chain(["unrelated"]) {
        conn.execute_batch(&format!("CREATE TABLE {table} (id INTEGER);"))
            .unwrap();
    }
    let observed = crate::change_journal::feed_observed_tables();
    assert!(tables.iter().all(|table| observed.contains(table)));
    feed.install(&mut conn, &observed).unwrap();

    assert_eq!(feed.waiting_review_revision(), Some(0));
    for (revision, table) in (1u64..).zip(tables) {
        conn.execute_batch(&format!("INSERT INTO {table} VALUES (1);"))
            .unwrap();
        assert_eq!(feed.waiting_review_revision(), None, "{table}");
        feed.publish_committed(&conn);
        assert_eq!(feed.waiting_review_revision(), Some(revision), "{table}");
    }
    conn.execute_batch(
        "BEGIN; INSERT INTO work_owner VALUES (2); ROLLBACK;
         INSERT INTO unrelated VALUES (1);",
    )
    .unwrap();
    feed.publish_committed(&conn);
    assert_eq!(feed.waiting_review_revision(), Some(tables.len() as u64));
}
