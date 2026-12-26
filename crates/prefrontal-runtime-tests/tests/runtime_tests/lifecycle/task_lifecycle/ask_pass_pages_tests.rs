use crate::manager_runtime::work_launch_items::ASK_DELIVERY_PASS_LIMIT;

/// Add a whole page of open asks, older than every ask the tests record through the store.
fn fill_a_page(rt: &Arc<ManagerRuntime>, kind: &str, policy: Option<&str>) {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?1)
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
                 parent_session_id,question,blocking,asked_at,silence_policy_json)
             SELECT 'stuck-'||i,?2,'ses_stuck',
                 CASE ?2 WHEN 'parent_session' THEN 'bg_detached_'||i END,
                 CASE ?2 WHEN 'parent_session' THEN 'ses_a_head' END,'Which?',1,1,?3 FROM n",
            rusqlite::params![ASK_DELIVERY_PASS_LIMIT as i64, kind, policy],
        )
        .unwrap();
}

/// Add a detached worker for each parent question of `fill_a_page`: a task has at most one
/// open question.
fn add_detached_workers(rt: &Arc<ManagerRuntime>) {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?1)
             INSERT INTO manager_task(background_task_id,parent_session_id,task_state,
                 status_snapshot,time_created,time_updated)
             SELECT 'bg_detached_'||i,'ses_a_head','detached_running','running',1,1 FROM n",
            [ASK_DELIVERY_PASS_LIMIT as i64],
        )
        .unwrap();
}

fn stuck_asks_touched(rt: &Arc<ManagerRuntime>) -> i64 {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM ask_requests WHERE request_id LIKE 'stuck-%'
               AND (canceled_at IS NOT NULL OR auto_proceeded_at IS NOT NULL
                    OR last_reminded_at IS NOT NULL OR last_renudged_at IS NOT NULL)",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

/// Questions of detached workers can't move. A full page of them must not keep a later
/// question from its turn: here one whose worker is gone, which the pass closes.
#[tokio::test]
async fn a_page_of_stuck_parent_questions_does_not_hide_a_later_one() {
    let rt = runtime();
    let now = now_ms();
    add_detached_workers(&rt);
    fill_a_page(&rt, "parent_session", None);
    record_pi_head_ask(&rt, "ask-later", "bg_gone", "ses_z_head", "Continue?", now);
    let closed = || {
        AskStore::get(rt.store.as_ref(), "ask-later")
            .unwrap()
            .unwrap()
            .canceled_at
            .is_some()
    };

    let reads = prefrontal_core_store::AlfonsoCoreStore::ask_body_reads_for_test();
    rt.work
        .run_parent_renudge(rt.work_context().ports, now)
        .await;
    assert_eq!(
        prefrontal_core_store::AlfonsoCoreStore::ask_body_reads_for_test() - reads,
        ASK_DELIVERY_PASS_LIMIT,
        "a pass reads one page of questions, not all of them"
    );
    assert!(!closed(), "the first page ends before the later question");
    rt.work
        .run_parent_renudge(rt.work_context().ports, now)
        .await;
    assert!(closed(), "the next pass goes on after the first page");
    assert_eq!(stuck_asks_touched(&rt), 0);
}

/// The store can't tell whether an asker's project folder is known, so the pass has to move on
/// over the asks without one.
#[tokio::test]
async fn a_page_of_vetoes_without_a_project_does_not_hide_a_later_one() {
    use prefrontal_core::ask::AskSilencePolicy;
    let (rt, _stream) = runner_enqueue_operation_runtime("ses_answered_user");
    let now = now_ms();
    let policy = AskSilencePolicy {
        mode: SilencePolicyMode::VetoWindow,
        wait_until: Some(now - 1),
        effective_autonomy: 0.5,
    };
    let stored = serde_json::to_string(&policy).unwrap();
    fill_a_page(&rt, "user", Some(&stored));
    record_runtime_form(&rt, "veto-later", Some(policy));
    let proceeded = || {
        rt.store
            .get("veto-later")
            .unwrap()
            .unwrap()
            .auto_proceeded_at
            .is_some()
    };

    rt.proceed_elapsed_user_asks(now).await;
    assert!(!proceeded(), "the first page ends before the later request");
    rt.proceed_elapsed_user_asks(now).await;
    assert!(proceeded(), "the next pass goes on after the first page");
    assert_eq!(stuck_asks_touched(&rt), 0);
}

/// Silence still answers a head's question after the head went on in another session. The
/// question of a worker that stands under that head is not the head's own.
#[tokio::test]
async fn an_elapsed_veto_follows_its_head_to_another_session() {
    use prefrontal_core::ask::AskSilencePolicy;
    let (rt, _stream) = runner_enqueue_operation_runtime("ses_answered_user");
    let now = now_ms();
    let policy = AskSilencePolicy {
        mode: SilencePolicyMode::VetoWindow,
        wait_until: Some(now - 1),
        effective_autonomy: 0.5,
    };
    let mut binding = rt
        .store
        .live_runner_head_bindings()
        .unwrap()
        .into_iter()
        .find(|binding| binding.native_session == "ses_answered_user")
        .unwrap();
    let head = binding.agent_id.clone();

    record_runtime_form(&rt, "veto-head", Some(policy));
    record_bound_manager_task(
        &rt,
        "bg_veto_worker",
        Some("ses_answered_user"),
        "ses_veto_worker",
        "running",
        now,
    );
    let worker_ask: RecordAskInput = serde_json::from_value(json!({
        "requestID": "veto-worker", "recipientKind": "user", "askerSessionID": "ses_veto_worker",
        "question": "Which?", "askedAt": 1000, "silencePolicy": policy,
    }))
    .unwrap();
    AskStore::record(rt.store.as_ref(), &worker_ask).unwrap();
    for id in ["veto-head", "veto-worker"] {
        assert!(rt.store.bind_ask_head_agent(id, &head).unwrap());
    }

    rt.store
        .register_inbox_test_head(&head, "broca", "ses_after_move")
        .unwrap();
    binding.runner_module = "broca".into();
    binding.harness = "broca".into();
    binding.native_session = "ses_after_move".into();
    rt.store.record_runner_head_plan(&binding, now).unwrap();

    rt.proceed_elapsed_user_asks(now).await;
    let proceeded = |id| rt.store.get(id).unwrap().unwrap().auto_proceeded_at;
    assert_eq!(proceeded("veto-head"), Some(now));
    assert_eq!(proceeded("veto-worker"), None);
    assert_eq!(
        group_b_notice(&rt, "ask_auto_resolved", "veto-head").target,
        prefrontal_core_store::inbox::InboxTarget::Head(head)
    );
}

/// A computer can wake by itself while nobody is there to see the question.
#[tokio::test]
async fn a_veto_window_that_ended_while_the_computer_slept_waits_for_the_time_it_had_left() {
    const MINUTE: i64 = 60_000;
    let (rt, _stream) = runner_enqueue_operation_runtime("ses_answered_user");
    let asked = now_ms();
    record_runtime_form(
        &rt,
        "veto-slept",
        Some(prefrontal_core::ask::AskSilencePolicy {
            mode: SilencePolicyMode::VetoWindow,
            wait_until: Some(asked + 240 * MINUTE),
            effective_autonomy: 0.5,
        }),
    );
    let read = || {
        let ask = rt.store.get("veto-slept").unwrap().unwrap();
        (
            ask.silence_policy.unwrap().wait_until,
            ask.auto_proceeded_at,
        )
    };
    let awake = &rt.work.awake;
    awake.note_pass(&rt.store, asked + 10 * MINUTE);

    let woke = asked + 540 * MINUTE;
    let deadline = woke + 230 * MINUTE;
    rt.proceed_elapsed_user_asks(woke).await;
    assert_eq!(read(), (Some(deadline), None));
    for at in (woke..=deadline).step_by(MINUTE as usize) {
        awake.note_pass(&rt.store, at);
    }
    rt.proceed_elapsed_user_asks(deadline - 1).await;
    assert_eq!(read(), (Some(deadline), None));
    rt.proceed_elapsed_user_asks(deadline).await;
    assert_eq!(read(), (Some(deadline), Some(deadline)));
}
