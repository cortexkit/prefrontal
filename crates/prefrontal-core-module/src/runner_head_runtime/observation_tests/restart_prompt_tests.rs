use super::*;
use cortexkit_role_agent_inbox::{
    post::{Attention, Content},
    read::ItemState,
};
use prefrontal_core_store::inbox::{restart_cut::FAMILY, InboxItem, InboxTarget};
use prefrontal_core_store::runner_head::{
    RunnerHeadObservation, RunnerHeadRestartCut, RunnerHeadRestartCuts,
};

const TEXT: &str = "Your last turn was cut off by a restart. If a tool call was running, it may still have taken effect: check before you repeat it. Then go on with what you were doing.";

struct Head {
    store: Arc<AlfonsoCoreStore>,
    binding: RunnerHeadBinding,
    port: Arc<ScriptedPort>,
    subscription: RunnerHeadSubscription,
    rt: Arc<ManagerRuntime>,
    position: std::cell::Cell<u64>,
    _scratch: prefrontal_core_store::ScratchDir,
}

fn head() -> Head {
    let (scratch, store, binding) = fixture_on_runner("opencode2", "thalamus-harness");
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    Head {
        store,
        binding,
        port,
        subscription,
        rt,
        position: Default::default(),
        _scratch: scratch,
    }
}

impl Head {
    async fn boundary(&self, kind: &str, run: &str) {
        self.position.set(self.position.get() + 1);
        self.subscription
            .consume(
                serde_json::from_value(json!({
                    "kind":"control", "cursor":{"position":self.position.get()},
                    "event":{"type":kind, "run_id":run, "reason":"interrupted"},
                }))
                .unwrap(),
            )
            .await
            .unwrap();
    }

    /// The runner's two answers about its last run. `session.head` and
    /// `run.result` both name the cause in `reason`, and an interrupted run
    /// carries no error.
    fn answers(&self, run: &str, state: &str, reason: Option<&str>, active_at: Option<i64>) {
        *self.port.head_response.lock().unwrap() = Ok(json!({
            "history_version":0, "incarnation":"runner-one", "updated_at":active_at,
            "last_run_state":{"run_id":run, "state":state, "reason":reason},
        }));
        *self.port.result_response.lock().unwrap() =
            Some(json!({"run_id":run, "state":state, "reason":reason}));
    }

    async fn end(&self, via_stream: bool, run: &str, state: &str, reason: Option<&str>) {
        self.answers(run, state, reason, Some(crate::clock::now_ms()));
        self.observe(via_stream, run).await;
    }

    async fn observe(&self, via_stream: bool, run: &str) {
        if via_stream {
            self.boundary("run_started", run).await;
            self.boundary("run_finished", run).await;
        } else {
            self.subscription.reconcile_activity().await.unwrap();
        }
    }

    fn prompts(&self) -> Vec<InboxItem> {
        self.store
            .inbox_pending_signals(&InboxTarget::Head(self.binding.agent_id.clone()))
            .unwrap()
            .into_iter()
            .filter(|signal| signal.family == FAMILY)
            .map(|signal| self.store.inbox_get(&signal.item_id).unwrap().unwrap())
            .collect()
    }

    fn sql(&self, sql: &str) {
        rusqlite::Connection::open(Path::new(&self.binding.project_root).join("core.sqlite"))
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    }

    /// The head had the waiting prompt: its delivery started the next turn.
    fn deliver(&self) {
        assert_eq!(self.prompts().len(), 1);
        self.sql("UPDATE inbox_item SET state='landed',terminal_at_ms=1 WHERE state='pending'");
    }

    fn alert(&self) -> Option<String> {
        self.store
            .get_user_notice_by_key(
                "system",
                "system",
                &format!("head-turn-failures:{}", self.binding.agent_id),
            )
            .unwrap()
            .filter(|notice| notice.resolved_at.is_none())
            .map(|notice| notice.title)
    }
}

#[tokio::test]
async fn every_restart_cut_gets_the_prompt_from_the_stream_and_from_a_head_read() {
    for via_stream in [true, false] {
        for reason in [
            "runner_shutdown",
            "runner_crash",
            "host_exited",
            "host_interrupted",
            "host_gone_at_start",
            "outcome_unknown",
            "restart_resume_expired",
            "restart_loop",
        ] {
            let head = head();
            head.end(via_stream, "cut", "interrupted", Some(reason))
                .await;
            let prompts = head.prompts();
            assert_eq!(prompts.len(), 1, "{reason}, via_stream={via_stream}");
            let prompt = &prompts[0];
            assert_eq!(prompt.notice.content, Content::text(TEXT));
            assert_eq!(prompt.notice.attention, Attention::Wake);
            assert!(
                !prompt.dnd_exempt
                    && !prompt.passes_dnd(prefrontal_core_store::inbox::DndHold::AgentSelf)
            );
            assert_eq!(prompt.source["run_id"], "cut");
            let due = prompt.notice.deliver_after_ms.unwrap() as i64;
            assert!((0..=10_000).contains(&(due - prompt.created_at_ms)));
            assert!(due - prompt.created_at_ms > 5_000);
        }
    }
}

#[tokio::test]
async fn a_code_on_the_runs_error_counts_like_the_reason() {
    let head = head();
    head.answers("cut", "interrupted", None, Some(crate::clock::now_ms()));
    let error = json!({"class":"transient", "provider_code":"outcome_unknown"});
    head.port.head_response.lock().unwrap().as_mut().unwrap()["last_run_error"] = error.clone();
    head.port.result_response.lock().unwrap().as_mut().unwrap()["error"] = error;
    head.observe(true, "cut").await;
    assert_eq!(head.prompts().len(), 1);
}

#[tokio::test]
async fn a_stop_or_any_other_end_gets_no_prompt() {
    for via_stream in [true, false] {
        for (state, reason) in [
            ("cancelled", None),
            ("cancelled", Some("runner_shutdown")),
            ("completed", None),
            ("error", Some("runner_shutdown")),
            ("max_steps", None),
            ("interrupted", None),
            ("interrupted", Some("interrupted")),
            // The person stopped a turn whose host did not answer.
            ("interrupted", Some("host_unknown")),
            ("interrupted", Some("superseded_by_new_run")),
        ] {
            let head = head();
            head.end(via_stream, "ended", state, reason).await;
            assert!(
                head.prompts().is_empty(),
                "{state} {reason:?}, via_stream={via_stream}"
            );
        }
    }
}

#[tokio::test]
async fn both_paths_a_replay_and_a_core_restart_send_one_prompt() {
    for stream_first in [true, false] {
        let head = head();
        let reason = Some("host_gone_at_start");
        head.end(stream_first, "cut", "interrupted", reason).await;
        let first = head.prompts();
        assert_eq!(first.len(), 1);
        head.observe(!stream_first, "cut").await;
        head.observe(stream_first, "cut").await;
        // The next core reads the head again, with only the store to go by.
        let next = chat_subscription(&head.rt, &head.binding, &head.port);
        next.reconcile_activity().await.unwrap();
        assert_eq!(head.prompts(), first, "stream_first={stream_first}");
        head.deliver();
        next.reconcile_activity().await.unwrap();
        head.observe(true, "cut").await;
        assert!(
            head.prompts().is_empty(),
            "a delivered prompt is not repeated"
        );
    }
}

#[tokio::test]
async fn a_crash_between_the_reservation_and_the_post_still_sends_the_same_prompt() {
    let head = head();
    let reading = RunnerHeadObservation {
        latest_started_run: Some("cut".into()),
        restart_cuts: Some(RunnerHeadRestartCuts {
            last_run: Some("cut".into()),
            prompted: vec![RunnerHeadRestartCut {
                run_id: "cut".into(),
                reason: "runner_crash".into(),
                active_at_ms: 5,
                due_at_ms: 77,
            }],
        }),
        ..Default::default()
    };
    assert!(head
        .store
        .record_runner_head_observation(&head.binding, &reading)
        .unwrap());
    let now = Some(crate::clock::now_ms());
    head.answers("cut", "interrupted", Some("runner_crash"), now);
    let next = chat_subscription(&head.rt, &head.binding, &head.port);
    next.reconcile_activity().await.unwrap();
    let prompts = head.prompts();
    assert_eq!(prompts.len(), 1);
    assert_eq!(prompts[0].notice.deliver_after_ms, Some(77));
}

#[tokio::test]
async fn a_newer_turn_withdraws_the_prompt_and_a_late_report_does_not_restore_it() {
    for via_stream in [true, false] {
        let head = head();
        let reason = Some("outcome_unknown");
        head.end(via_stream, "cut", "interrupted", reason).await;
        let prompt = head.prompts().remove(0);
        head.answers("newer", "active", None, None);
        if via_stream {
            head.boundary("run_started", "newer").await;
        } else {
            head.subscription.reconcile_activity().await.unwrap();
        }
        let item = head.store.inbox_get(&prompt.item_id).unwrap().unwrap();
        assert_eq!(item.state, ItemState::Retired);
        *head.port.result_response.lock().unwrap() =
            Some(json!({"run_id":"cut", "state":"interrupted", "reason":reason}));
        head.boundary("run_finished", "cut").await;
        assert!(head.prompts().is_empty());
    }
}

#[tokio::test]
async fn a_cut_the_stream_reports_after_the_head_moved_on_gets_no_prompt() {
    let head = head();
    let now = Some(crate::clock::now_ms());
    head.answers("newer", "active", None, now);
    *head.port.result_response.lock().unwrap() =
        Some(json!({"run_id":"cut", "state":"interrupted", "reason":"runner_shutdown"}));
    head.observe(true, "cut").await;
    assert!(head.prompts().is_empty());
}

#[tokio::test]
async fn an_old_cut_or_one_from_before_this_core_gets_no_prompt() {
    const DAY: i64 = 24 * 60 * 60_000;
    const AGE: i64 = prefrontal_core_store::inbox::restart_cut::MAX_AGE_MS;
    let now = crate::clock::now_ms();
    for via_stream in [true, false] {
        for (active_at, since, prompts) in [
            (Some(now - AGE + 60_000), now - AGE - DAY, 1),
            (Some(now - AGE - 60_000), now - AGE - DAY, 0),
            (Some(now - 60_000), now - 120_000, 1),
            (Some(now - 120_000), now - 60_000, 0),
            // Without a time nothing shows that the turn is recent.
            (None, now - 2 * DAY, 0),
        ] {
            let head = head();
            head.sql(&format!(
                "UPDATE cortexkit_schema_version SET applied_at_unix={}
                 WHERE namespace='runner_head_restart_prompt'",
                since / 1000
            ));
            head.answers("cut", "interrupted", Some("runner_shutdown"), active_at);
            head.observe(via_stream, "cut").await;
            assert_eq!(
                head.prompts().len(),
                prompts,
                "active_at={active_at:?} since={since} now={now}, via_stream={via_stream}"
            );
        }
    }
}

#[tokio::test]
async fn a_canary_gets_no_prompt() {
    for via_stream in [true, false] {
        let head = head();
        head.sql("INSERT INTO runner_head_canary(agent_id,runner_module) VALUES('head-observed','thalamus-harness')");
        head.end(via_stream, "cut", "interrupted", Some("runner_shutdown"))
            .await;
        assert!(head.prompts().is_empty(), "via_stream={via_stream}");
    }
}

/// Core cannot save what it observes about a head that no longer lives in the
/// observed session. It retries the report, so a move that is called off still
/// ends with the prompt.
#[tokio::test]
async fn a_head_that_was_retired_is_moving_or_left_the_session_gets_no_prompt() {
    for sql in [
        "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=125 WHERE agent_id='head-observed'",
        "UPDATE agent_residence SET residence_state='migrating' WHERE agent_id='head-observed'",
        "UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.session','ses_other')
         WHERE agent_id='head-observed'",
    ] {
        let head = head();
        let now = crate::clock::now_ms();
        head.answers("cut", "interrupted", Some("runner_shutdown"), Some(now));
        head.sql(sql);
        // The retry finds the reservation the refused save left in memory.
        for _ in 0..2 {
            assert!(head.subscription.reconcile_activity().await.is_err(), "{sql}");
        }
        assert!(head.prompts().is_empty(), "{sql}");
    }

    let head = head();
    let now = crate::clock::now_ms();
    head.answers("cut", "interrupted", Some("runner_shutdown"), Some(now));
    head.sql(
        "UPDATE agent_residence SET residence_state='migrating' WHERE agent_id='head-observed'",
    );
    assert!(head.subscription.reconcile_activity().await.is_err());
    head.sql("UPDATE agent_residence SET residence_state='live' WHERE agent_id='head-observed'");
    head.subscription.reconcile_activity().await.unwrap();
    assert_eq!(head.prompts().len(), 1);
}

#[tokio::test]
async fn after_two_prompts_without_a_completed_turn_the_person_hears_instead() {
    for via_stream in [true, false] {
        let head = head();
        let reason = Some("runner_crash");
        for run in ["one", "two"] {
            head.end(via_stream, run, "interrupted", reason).await;
            assert!(head.alert().is_none());
            head.deliver();
        }
        head.end(via_stream, "three", "interrupted", reason).await;
        assert!(head.prompts().is_empty(), "via_stream={via_stream}");
        let alert = head.alert().expect("the person hears about the head");
        assert!(
            alert.ends_with("its last 3 turns ended with an error."),
            "{alert}"
        );
        // The same end seen again counts once.
        head.observe(!via_stream, "three").await;
        assert_eq!(head.alert(), Some(alert));

        head.end(via_stream, "four", "completed", None).await;
        assert!(head.alert().is_none());
        head.end(via_stream, "five", "interrupted", reason).await;
        assert_eq!(head.prompts().len(), 1, "a completed turn starts over");
    }
}

#[tokio::test]
async fn a_completed_turn_between_two_cuts_starts_the_count_over() {
    for via_stream in [true, false] {
        let head = head();
        for round in 0..4 {
            let run = format!("cut-{round}");
            head.end(via_stream, &run, "interrupted", Some("host_exited"))
                .await;
            head.deliver();
            let run = format!("done-{round}");
            head.end(via_stream, &run, "completed", None).await;
        }
        assert!(head.alert().is_none());
    }
}

#[tokio::test]
async fn a_prompt_the_head_never_had_does_not_count() {
    for via_stream in [true, false] {
        let head = head();
        // Each cut turn's successor was started by something else.
        for round in 0..4 {
            let run = format!("cut-{round}");
            head.end(via_stream, &run, "interrupted", Some("host_exited"))
                .await;
            assert_eq!(head.prompts().len(), 1, "round {round}");
        }
        assert!(head.alert().is_none());
    }
}

#[tokio::test]
async fn the_scheduler_delivers_the_prompt_as_a_system_reminder() {
    let head = head();
    head.end(true, "cut", "interrupted", Some("runner_shutdown"))
        .await;
    let prompt = head.prompts().remove(0);
    let at = prompt.created_at_ms + 120_000;
    let receipt = Arc::new(PeerReceipt {
        store: head.store.clone(),
        sent: Mutex::default(),
        at,
    });
    let scheduler = crate::inbox::scheduler::InboxScheduler::new(
        head.store.clone(),
        Arc::new(crate::inbox::scheduler::SessionActivityObserver::new(
            head.rt.core_ctx.session_activity.clone(),
        )),
        Arc::new(crate::inbox::family_a::CoreTemplates::new(
            head.store.clone(),
        )),
        Arc::new(crate::inbox::scheduler::NoFamilyRules),
    )
    .with_adapter(
        crate::inbox::scheduler::TargetKind::Head,
        crate::inbox::runner_head::RUNNER_HEAD_ADAPTER,
        receipt.clone(),
    );
    let target = InboxTarget::Head(head.binding.agent_id.clone());
    assert!(!scheduler
        .has_claimable_target(&target, prompt.created_at_ms + 5_000)
        .unwrap());
    scheduler.run_pass(at).unwrap();
    let sent = receipt.sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 1);
    let attempt = head.store.inbox_attempt(&sent[0]).unwrap().unwrap();
    let text = attempt.wire_request.unwrap()["prompt"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(text.contains(TEXT), "{text}");
    assert!(text.contains("<system-reminder>"), "{text}");
}
