use super::*;
use prefrontal_core_store::awaited_work::sidekick::SidekickItem;

fn item(fixture: &Fixture, key: &str) -> SidekickItem {
    let (SidekickRead::Owned(item), false) = fixture
        .runtime
        .store
        .read_sidekick_item(key, SESSION, None)
        .unwrap()
    else {
        panic!("expected sidekick item {key} for the head");
    };
    item
}

async fn ended(fixture: &Fixture, key: &str) -> SidekickItem {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let item = item(fixture, key);
            if item.state != ItemState::Open {
                return item;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the sidekick item never settled")
}

fn head_caller(fixture: &Fixture) -> SidekickToolCaller {
    SidekickToolCaller {
        directory: fixture.root.clone(),
        ..head(SESSION)
    }
}

fn pending_key(reply: SidekickToolReply) -> String {
    let SidekickToolReply::Pending { handle, .. } = reply else {
        panic!("{reply:?}")
    };
    handle["requestId"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn frozen_head_cannot_launch_sidekick() {
    let fixture = fixture();
    let agent = crate::entorhinal_sessions::initiating_agent(&fixture.runtime.store, SESSION)
        .expect("registered head owns the sidekick call");
    let db = rusqlite::Connection::open(fixture.root.join("store.sqlite")).unwrap();
    db.execute(
        "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
        VALUES('fixture-cut',?1,'[]','none',1)",
        [&agent],
    )
    .unwrap();
    db.execute(
        "INSERT INTO agent_move_freeze(agent_id,cut_id,inbox_cutoff,entorhinal_epoch)
        VALUES(?1,'fixture-cut',0,1)",
        [&agent],
    )
    .unwrap();
    for background in [false, true] {
        let reply = fixture
            .runtime
            .serve_sidekick_tool_with(
                engine(|_| async { completed("the engine should not have started") }),
                FOREGROUND_WAIT,
                json!({"background":background,"tasks":[{"explore":"read"}]}),
                head_caller(&fixture),
                std::future::pending(),
            )
            .await
            .to_tool_result();
        assert_eq!(reply["errorCode"], "agent_move_frozen", "{reply}");
    }
    for sql in [
        "SELECT count(*) FROM agent_sidekick_work",
        "SELECT count(*) FROM awaited_work WHERE module_id='prefrontal'",
    ] {
        let count: i64 = db.query_row(sql, [], |row| row.get(0)).unwrap();
        assert_eq!(count, 0, "refusal left a record counted by {sql}");
    }
}

#[tokio::test]
async fn foreground_deadline_opens_a_worker_item_that_holds_its_reminders() {
    let fixture = fixture();
    let task = "bg_sidekick_deadline";
    let session = "sidekick-deadline-worker";
    seed_broca_worker(&fixture, task, session, "running");
    let release = Arc::new(tokio::sync::Notify::new());
    let finish = release.clone();
    let key = pending_key(
        fixture
            .runtime
            .serve_sidekick_tool_with(
                engine(move |_| {
                    let finish = finish.clone();
                    async move {
                        finish.notified().await;
                        completed("after foreground budget")
                    }
                }),
                Duration::from_millis(50),
                json!({"tasks":[{"explore":"read"}]}),
                SidekickToolCaller {
                    directory: fixture.root.clone(),
                    ..worker(session)
                },
                std::future::pending(),
            )
            .await,
    );
    let store = &fixture.runtime.store;
    assert!(store.awaited_work_holds_reminders(task, now_ms()).unwrap());
    assert!(matches!(
        store.read_sidekick_item(&key, SESSION, None).unwrap(),
        (SidekickRead::Forbidden, false)
    ));
    assert!(
        matches!(store.read_sidekick_item(&key, session, None).unwrap(), (SidekickRead::Owned(row), false) if row.state == ItemState::Open)
    );
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if store
                .read_sidekick_item(&key, session, Some(now_ms()))
                .unwrap()
                .1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the owning worker must be able to claim its answer");
    assert!(!store.awaited_work_holds_reminders(task, now_ms()).unwrap());
}

#[tokio::test]
async fn background_answer_error_and_failed_combined_answer_take_the_right_outcome() {
    let fixture = fixture();
    for (outcome, state, summary) in [
        (
            completed("a successful answer"),
            ItemState::Done,
            "a successful answer",
        ),
        (
            LeadOutcome::Partial {
                text: "combined answer with no successful readers".into(),
                report: crate::sidekick::lanes::LaneReport {
                    lanes: vec![crate::sidekick::lanes::TaskResult::failed(
                        "reader_error",
                        "cannot read",
                    )],
                    full_map_answer: None,
                },
            },
            ItemState::Failed,
            "combined answer with no successful readers",
        ),
        (
            LeadOutcome::Error {
                cause: "invalid_tasks: no tasks".into(),
                report: crate::sidekick::lanes::LaneReport {
                    lanes: vec![],
                    full_map_answer: None,
                },
            },
            ItemState::Failed,
            "invalid_tasks: no tasks",
        ),
    ] {
        let result = Mutex::new(Some(outcome));
        let store = fixture.runtime.store.clone();
        let runner = engine(move |call| {
            let pending = store.sidekick_items_to_recover().unwrap();
            let record = pending
                .iter()
                .find(|row| row.key == call.request_id)
                .expect("open committed before engine starts");
            assert_eq!(record.session.as_deref(), Some(SESSION));
            assert_eq!(
                record.caller_directory.as_deref(),
                call.request.caller_directory.to_str()
            );
            assert_eq!(
                serde_json::from_str::<Value>(record.request_json.as_deref().unwrap()).unwrap(),
                json!([{"explore":"read"}])
            );
            let outcome = result.lock().unwrap().take().unwrap();
            async { outcome }
        });
        let key = pending_key(
            fixture
                .runtime
                .serve_sidekick_tool_with(
                    runner,
                    FOREGROUND_WAIT,
                    json!({"background": true, "tasks":[{"explore":"read"}]}),
                    head_caller(&fixture),
                    std::future::pending(),
                )
                .await,
        );
        let result = ended(&fixture, &key).await;
        assert_eq!(result.state, state);
        assert!(result.summary.unwrap().ends_with(summary));
    }
}

#[tokio::test]
async fn cap_refuses_explicit_background_and_keeps_foreground_and_manual_detach_inline() {
    let fixture = fixture();
    for i in 0..32 {
        fixture
            .runtime
            .store
            .open_sidekick_item(&format!("cap-{i}"), SESSION, None, now_ms())
            .unwrap()
            .unwrap();
    }
    let explicit = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(|_| async { panic!("refused background request must not start") }),
            FOREGROUND_WAIT,
            json!({"background": true, "tasks":[{"explore":"read"}]}),
            head_caller(&fixture),
            std::future::pending(),
        )
        .await;
    assert!(
        matches!(explicit, SidekickToolReply::Error(ref text) if text.starts_with("Prefrontal could not record this sidekick request"))
    );

    let runtime = fixture.runtime.clone();
    let (id, started) = tokio::sync::oneshot::channel();
    let (release, held) = tokio::sync::oneshot::channel();
    let signals = Mutex::new(Some((id, held)));
    let runner = engine(move |call| {
        let (id, held) = signals.lock().unwrap().take().unwrap();
        async move {
            id.send(call.request_id).unwrap();
            held.await.unwrap();
            completed("still inline")
        }
    });
    let caller = head_caller(&fixture);
    let reply = tokio::spawn(async move {
        runtime
            .serve_sidekick_tool_with(
                runner,
                Duration::from_millis(100),
                json!({"tasks":[{"explore":"read"}]}),
                caller,
                std::future::pending(),
            )
            .await
    });
    let key = started.await.unwrap();
    let manual = fixture.runtime.sidekick_detach(&key, Some(SESSION));
    assert_eq!(manual["detached"], false);
    assert!(manual.get("requestId").is_none());
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        !reply.is_finished(),
        "the elapsed foreground wait must not return an error or id"
    );
    release.send(()).unwrap();
    assert!(
        matches!(reply.await.unwrap(), SidekickToolReply::Completed(text) if text.starts_with("still inline"))
    );
    assert_eq!(
        fixture
            .runtime
            .store
            .sidekick_items_to_recover()
            .unwrap()
            .len(),
        32
    );
}

#[tokio::test]
async fn wait_and_notice_deliver_at_most_once_and_show_is_an_owner_only_reread() {
    let fixture = fixture();
    let mut stream = fixture.stream();
    let text = "🦀".repeat(2_070);
    let outcome = text.clone();
    let key = pending_key(
        fixture
            .runtime
            .serve_sidekick_tool_with(
                engine(move |_| {
                    let outcome = outcome.clone();
                    async move { completed(&outcome) }
                }),
                FOREGROUND_WAIT,
                json!({"background": true, "tasks":[{"explore":"read"}]}),
                head_caller(&fixture),
                std::future::pending(),
            )
            .await,
    );
    assert_eq!(
        ended(&fixture, &key).await.summary.unwrap(),
        "🦀".repeat(2_000)
    );
    for show in [false, true] {
        let reply = fixture
            .runtime
            .sidekick_result_status(&key, &key, Some("not-the-owner"), show)
            .unwrap();
        assert_eq!(reply["kind"], "forbidden");
    }
    let show = fixture
        .runtime
        .sidekick_result_status(&key, &key, Some(SESSION), true)
        .unwrap();
    assert_eq!(show["task"]["researchResult"], text);
    assert_eq!(item(&fixture, &key).delivered_at_ms, None);
    let wait = fixture
        .runtime
        .sidekick_wait_status(&key, &key, Some(SESSION))
        .unwrap();
    assert_eq!(wait["task"]["researchResult"], text);
    let stamp = item(&fixture, &key).delivered_at_ms.unwrap();
    assert!(item(&fixture, &key).inline);
    assert!(fixture
        .runtime
        .sidekick_wait_status(&key, &key, Some(SESSION))
        .unwrap()["task"]["researchResult"]
        .as_str()
        .unwrap()
        .contains("already delivered inline"));
    assert_eq!(
        fixture
            .runtime
            .sidekick_result_status(&key, &key, Some(SESSION), true)
            .unwrap()["task"]["researchResult"],
        text
    );
    assert_eq!(item(&fixture, &key).delivered_at_ms, Some(stamp));
    fixture.tick().await;
    assert!(
        stream.try_recv().is_err(),
        "inline winner must not also get a notice"
    );

    let notice_key = pending_key(
        fixture
            .runtime
            .serve_sidekick_tool_with(
                engine(|_| async { completed("notice wins") }),
                FOREGROUND_WAIT,
                json!({"background": true, "tasks":[{"explore":"read"}]}),
                head_caller(&fixture),
                std::future::pending(),
            )
            .await,
    );
    let _ = ended(&fixture, &notice_key).await;
    let wake = tokio::time::timeout(Duration::from_secs(4), fixture.next_send(&mut stream))
        .await
        .unwrap()
        .unwrap();
    assert!(wake.text.contains("notice wins"));
    let wait = fixture
        .runtime
        .sidekick_wait_status(&notice_key, &notice_key, Some(SESSION))
        .unwrap();
    assert_ne!(wait["task"]["researchResult"], "notice wins");
    assert!(!item(&fixture, &notice_key).inline);
}

#[test]
fn scalar_bound_and_locator_fallback_never_discard_the_kept_answer() {
    let dir = ScratchDir::new("sidekick-result-bounds");
    let answer = "界".repeat(2_008);
    for directory in [
        dir.join("okay"),
        dir.join("node\u{2028}name"),
        dir.join("a".repeat(200)),
    ] {
        let (finish, show_more, not_kept) = sidekick_completion(
            "sk_bounds",
            DetachedResult::WorkerAnswered(&answer),
            None,
            &directory,
            &AnswerTarget::default(),
        );
        assert_eq!(finish.summary, "界".repeat(2_000));
        assert!(!not_kept);
        let saved = directory.join("sk_bounds.md");
        assert_eq!(std::fs::read_to_string(&saved).unwrap(), answer);
        if directory.ends_with("okay") {
            assert!(!show_more);
            assert_eq!(PathBuf::from(finish.more.unwrap()), saved);
        } else {
            assert!(show_more);
            assert!(finish.more.is_none());
        }
    }
    let blocked = dir.join("file-not-directory");
    std::fs::write(&blocked, b"file").unwrap();
    let (finish, show_more, not_kept) = sidekick_completion(
        "sk_bounds",
        DetachedResult::WorkerAnswered(&answer),
        None,
        &blocked,
        &AnswerTarget::default(),
    );
    assert_eq!(finish.summary, "界".repeat(2_000));
    assert!(finish.more.is_none() && !show_more && not_kept);
}

#[tokio::test]
async fn crash_after_advertising_resumes_at_boot_and_only_orphan_readers_close() {
    use prefrontal_core_store::session_scope::NewSidekickScope;
    let fixture = fixture();
    let mut stream = fixture.stream();
    let key = "sk_advertised";
    let guard = fixture
        .runtime
        .sidekick_inflight_begin_with_payload(
            key,
            SESSION,
            Some("pi"),
            None,
            Some((r#"[{"map":""}]"#.into(), fixture.root.display().to_string())),
        )
        .unwrap();
    assert_eq!(
        fixture.runtime.sidekick_detach(key, Some(SESSION))["requestId"],
        key
    );
    assert!(
        guard.settle().unwrap().detached,
        "drop the in-process handler without a result"
    );
    let store = fixture.runtime.store.clone();
    let parent = store
        .session_scope_for_agent(&format!("head-{SESSION}"))
        .unwrap()
        .unwrap()
        .scope_ref;
    for (reader, request) in [
        ("sidekick-orphan", "sk_unrecoverable"),
        ("sidekick-resumable", key),
    ] {
        assert!(store
            .register_sidekick_session_scope(
                &NewSidekickScope {
                    session: reader.into(),
                    request_id: request.into(),
                    task_position: 1,
                    binding_root: fixture.root.display().to_string(),
                    tools_json: "{}".into(),
                    parent_ref: Some(parent.clone()),
                    expires_at_ms: None,
                },
                now_ms()
            )
            .unwrap()
            .is_some());
    }
    store
        .open_sidekick_item("sk_unrecoverable", SESSION, None, now_ms())
        .unwrap()
        .unwrap();
    store
        .record_agent_sidekick_work("sk_unrecoverable", "backend-agent", "reader", now_ms())
        .unwrap();
    store
        .bind_agent_sidekick_task_session("sk_unrecoverable", 1, "sidekick-orphan", "{}")
        .unwrap();
    store
        .save_sidekick_lane_journal(
            "sk_unrecoverable",
            "sidekick-orphan",
            &serde_json::json!({"root": fixture.root}).to_string(),
            false,
        )
        .unwrap();
    store
        .record_owned_run_start("sidekick-orphan", "orphan-run", now_ms())
        .unwrap();
    assert!(store.list_runner_session_releases().unwrap().is_empty());
    let boot = Arc::new(ManagerRuntime::new_for_tests(
        store.clone(),
        fixture.root.join("subc.json"),
        fixture.root.join("store.sqlite"),
        fixture.root.clone(),
    ));
    assert_eq!(boot.recover_sidekick_items_on_boot().unwrap(), (1, 1));
    assert!(!store
        .sidekick_session_scope_is_live("sidekick-orphan")
        .unwrap());
    assert!(store
        .sidekick_session_scope_is_live("sidekick-resumable")
        .unwrap());
    assert_eq!(item(&fixture, "sk_unrecoverable").state, ItemState::Lost);
    let status: String = store
        .with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT status FROM agent_sidekick_work WHERE request_id='sk_unrecoverable'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(status, "lost");
    assert!(store
        .list_runner_session_releases()
        .unwrap()
        .iter()
        .any(|intent| {
            intent.session_id == "sidekick-orphan"
                && intent.run_id == "orphan-run"
                && intent.reason == "request_finished"
                && intent.finished_at_ms.is_none()
        }));
    // The runner validates the recovered empty map task without opening a route.
    assert_eq!(ended(&fixture, key).await.state, ItemState::Failed);
    assert_eq!(boot.recover_sidekick_items_on_boot().unwrap(), (0, 0));
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut text = String::new();
        while !(text.contains(key) && text.contains("sk_unrecoverable")) {
            text.push_str(&fixture.next_send(&mut stream).await.unwrap().text);
        }
        assert_eq!(
            text.matches(key).count(),
            1,
            "repeat boot must not duplicate the resumed result"
        );
        assert_eq!(
            text.matches("sk_unrecoverable").count(),
            1,
            "repeat boot must not duplicate the loss"
        );
    })
    .await
    .expect("boot results were not delivered");
    fixture.tick().await;
    assert!(stream.try_recv().is_err());
}

#[tokio::test]
async fn late_finish_and_cancel_callbacks_cannot_settle_a_boot_owned_item() {
    let fixture = fixture();
    let key = "sk_shutdown";
    let guard = fixture
        .runtime
        .sidekick_inflight_begin(key, &caller(SESSION))
        .unwrap()
        .unwrap();
    assert_eq!(
        fixture.runtime.sidekick_detach(key, Some(SESSION))["detached"],
        true
    );
    let entry = guard.settle().unwrap();
    assert_eq!(
        fixture.runtime.interrupt_detached_sidekick_for_shutdown(),
        1
    );
    fixture
        .runtime
        .finish_detached_sidekick(key, &entry, DetachedResult::WorkerAnswered("late"));
    fixture.runtime.cancel_sidekick_callback(key);
    let row = item(&fixture, key);
    assert_eq!(row.state, ItemState::Open);
    assert_eq!(row.ended_at_ms, None);
    assert_eq!(row.summary, None);
    assert!(fixture
        .runtime
        .store
        .awaited_work_pending_admissions()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn store_error_during_finish_is_retried_without_rerunning_research() {
    let fixture = fixture();
    let key = "sk_retry";
    let conn = rusqlite::Connection::open(fixture.root.join("store.sqlite")).unwrap();
    // Reject the result write, not its open, to model a transient writer failure.
    conn.execute_batch("CREATE TRIGGER fail_finish BEFORE UPDATE OF state ON awaited_work
        WHEN NEW.work_key='sk_retry' AND NEW.state='done' BEGIN SELECT RAISE(ABORT,'finish unavailable'); END;").unwrap();
    let guard = fixture
        .runtime
        .sidekick_inflight_begin(key, &caller(SESSION))
        .unwrap()
        .unwrap();
    assert_eq!(
        fixture.runtime.sidekick_detach(key, Some(SESSION))["detached"],
        true
    );
    fixture.runtime.finish_detached_sidekick(
        key,
        &guard.settle().unwrap(),
        DetachedResult::WorkerAnswered("only run"),
    );
    assert_eq!(item(&fixture, key).state, ItemState::Open);
    conn.execute_batch("DROP TRIGGER fail_finish").unwrap();
    assert_eq!(
        ended(&fixture, key).await.summary.as_deref(),
        Some("only run")
    );
}

#[tokio::test]
async fn recovery_write_error_rolls_back_open_and_refuses_the_id() {
    let fixture = fixture();
    let key = "sk_atomic";
    let conn = rusqlite::Connection::open(fixture.root.join("store.sqlite")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_recovery BEFORE UPDATE OF request_json ON awaited_work
        WHEN NEW.work_key='sk_atomic' BEGIN SELECT RAISE(ABORT,'recovery unavailable'); END;",
    )
    .unwrap();
    let _guard = fixture
        .runtime
        .sidekick_inflight_begin_with_payload(
            key,
            SESSION,
            Some("pi"),
            None,
            Some(("[]".into(), fixture.root.display().to_string())),
        )
        .unwrap();
    let reply = fixture.runtime.sidekick_detach(key, Some(SESSION));
    assert_eq!(reply["detached"], false);
    assert!(reply.get("requestId").is_none());
    assert!(matches!(
        fixture
            .runtime
            .store
            .read_sidekick_item(key, SESSION, None)
            .unwrap(),
        (SidekickRead::Missing, false)
    ));
}
