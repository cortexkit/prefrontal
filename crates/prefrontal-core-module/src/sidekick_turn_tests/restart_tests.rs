use super::*;
use crate::sidekick::lanes::{LaneRequest, Task, TaskReport};
use std::sync::atomic::AtomicBool;

#[derive(Default)]
pub(super) struct State {
    pub running: AtomicBool,
    pub gone: Mutex<HashSet<String>>,
    pub status_reads: AtomicU64,
}

struct Backend(BrocaLanesBackend);

fn route() -> RouteChoice {
    RouteChoice {
        spend: Default::default(),
        decision_expires_at_ms: None,
        runner: None,
        account_route: None,
        service_tier: None,
        model: ResearchModel {
            provider: "openai".into(),
            model: "gpt-6-luna".into(),
            variant: Some("xhigh".into()),
        },
        family: None,
        decision_id: None,
    }
}

#[async_trait]
impl LaneBackend for Backend {
    async fn select_route(&self, slot: Slot, _: Vec<String>) -> Result<RouteChoice, String> {
        Ok(self
            .0
            .shared
            .recovery
            .as_ref()
            .unwrap()
            .route(slot)
            .unwrap_or_else(route))
    }
    async fn open_session(&self, spec: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        self.0.open_session(spec).await
    }
    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        vec![]
    }
    async fn run_task(&self, _: TaskContext) -> TaskResult {
        unreachable!()
    }
}

fn context(root: &Path, position: usize) -> TaskContext {
    TaskContext {
        position,
        task: Task::Review {
            review: "staged".into(),
            root: None,
            files: None,
        },
        binding: root.to_owned(),
        limits: LEAD_LIMITS,
    }
}

async fn run(backend: Arc<Backend>, position: usize) -> String {
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(backend.0.shared.call_id.clone());
    crate::sidekick::lanes::run_session(
        &*backend,
        &context(&backend.0.shared.caller_directory, position),
        Some(1),
        "plan".into(),
        &mut TaskReport::default(),
    )
    .await
    .unwrap()
}

async fn wait_sends(probe: &Probe, count: usize) {
    for _ in 0..1000 {
        if probe
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| *call == "session.send")
            .count()
            == count
        {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!(
        "expected {count} sends, got {:?}",
        probe.calls.lock().unwrap()
    );
}

async fn reboot(probe: &Probe) -> Arc<Backend> {
    let old = &probe.shared.manager;
    let root = old.core_ctx.project_root.clone();
    let manager = Arc::new(ManagerRuntime::new_for_tests(
        old.store.clone(),
        root.join("conn.json"),
        root.join("store.db"),
        root.clone(),
    ));
    manager
        .work
        .set_llm_runner_consumer_for_test(old.work.llm_runner_consumer().await.unwrap());
    let (stop, cancellation) = tokio::sync::watch::channel(false);
    let call = SidekickCall {
        request_id: "sk_poll_probe".into(),
        module: None,
        review_inputs: Default::default(),
        request: LaneRequest {
            tasks: vec![
                Task::Review {
                    review: "staged".into(),
                    root: None,
                    files: None
                };
                2
            ],
            caller_directory: root,
            today: "2026-11-06".into(),
        },
        caller_session: "poll-probe-caller".into(),
        cancellation,
        progress: SidekickProgress::new("sk_poll_probe", "poll-probe-caller"),
    };
    Arc::new(Backend(BrocaLanesBackend::new(
        manager,
        &call,
        "restarted-poll-probe".into(),
        ToolModules::Fixed(vec![]),
        Arc::new(stop),
    )))
}

fn shutdown(probe: &Probe) -> super::super::super::sidekick_detach::SidekickInflightGuard {
    let manager = &probe.shared.manager;
    let guard = manager
        .sidekick_inflight_begin_call("sk_poll_probe", "poll-probe-caller", None, None)
        .unwrap();
    let detached = manager.sidekick_detach("sk_poll_probe", Some("poll-probe-caller"));
    assert_eq!(detached["detached"], true, "{detached}");
    assert_eq!(manager.interrupt_detached_sidekick_for_shutdown(), 1);
    guard
}

async fn restart_case(finish_during_restart: bool, gone: bool) {
    let state = Arc::new(State::default());
    state.running.store(true, Ordering::SeqCst);
    let probe = probe(Replies {
        restart: Some(state.clone()),
        ..Replies::default()
    })
    .await;
    let backend = Arc::new(Backend(BrocaLanesBackend {
        routing_root: None,
        shared: probe.shared.clone(),
    }));
    let first = tokio::spawn(run(backend.clone(), 1));
    let sibling = if gone {
        Some(tokio::spawn(run(backend, 2)))
    } else {
        None
    };
    let original_sends = if gone { 2 } else { 1 };
    wait_sends(&probe, original_sends).await;
    let journals = probe
        .shared
        .manager
        .store
        .sidekick_lane_journals("sk_poll_probe")
        .unwrap();
    assert_eq!(journals.len(), original_sends);
    for (session, raw) in &journals {
        let journal: lane_resume::Journal = serde_json::from_str(raw).unwrap();
        assert_eq!(journal.turns[0].send_id, format!("send-{session}"));
        assert!(!journal.turns[0].run_id.is_empty());
    }
    let submitted = finish_during_restart && !gone;
    if submitted {
        probe
            .shared
            .manager
            .store
            .save_sidekick_lane_submit(
                &journals[0].0,
                "{\"flags\":[],\"notes\":[\"submitted before restart\"]}",
            )
            .unwrap();
    }
    let guard = shutdown(&probe);
    first.abort();
    let _ = first.await;
    if let Some(sibling) = sibling {
        sibling.abort();
        let _ = sibling.await;
    }
    let _ = guard.settle();
    assert!(!probe
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call == "run.cancel" || call == "session.retract"));
    if gone {
        let session = journals
            .iter()
            .find(|(_, raw)| raw.contains("task 1 group 1"))
            .unwrap()
            .0
            .clone();
        state.gone.lock().unwrap().insert(session);
    }
    if finish_during_restart {
        state.running.store(false, Ordering::SeqCst);
    }
    let resumed = reboot(&probe).await;
    let previous_status_reads = state.status_reads.load(Ordering::SeqCst);
    let first = tokio::spawn(run(resumed.clone(), 1));
    let sibling = if gone {
        Some(tokio::spawn(run(resumed, 2)))
    } else {
        None
    };
    if !finish_during_restart {
        for _ in 0..1000 {
            if state.status_reads.load(Ordering::SeqCst) > previous_status_reads {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            state.status_reads.load(Ordering::SeqCst) > previous_status_reads,
            "the reattached run must be observed before completion"
        );
        assert!(!first.is_finished(), "a still-running run must be awaited");
        assert_eq!(
            probe
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| *call == "session.send")
                .count(),
            original_sends
        );
        state.running.store(false, Ordering::SeqCst);
    }
    assert_eq!(
        first.await.unwrap(),
        if submitted {
            "{\"flags\":[],\"notes\":[\"submitted before restart\"]}"
        } else {
            "{\"flags\":[]}"
        }
    );
    if let Some(sibling) = sibling {
        assert_eq!(sibling.await.unwrap(), "{\"flags\":[]}");
    }
    wait_sends(&probe, original_sends + usize::from(gone)).await;
    assert_eq!(
        probe
            .shared
            .manager
            .store
            .sidekick_lane_journals("sk_poll_probe")
            .unwrap()
            .len(),
        original_sends + usize::from(gone)
    );
    let store = &probe.shared.manager.store;
    store
        .record_sidekick_lane_answer(
            "sk_poll_probe",
            1,
            &lane_resume::encode_answer(&TaskResult::answered("recorded once")),
        )
        .unwrap();
    store
        .record_sidekick_lane_answer(
            "sk_poll_probe",
            1,
            &lane_resume::encode_answer(&TaskResult::answered("duplicate")),
        )
        .unwrap();
    let another_boot = reboot(&probe).await;
    let answer = another_boot
        .0
        .run_task(context(&probe.shared.caller_directory, 1))
        .await;
    assert_eq!(answer.text, "recorded once");
    assert_eq!(
        probe
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| *call == "session.send")
            .count(),
        original_sends + usize::from(gone)
    );
}

#[tokio::test(start_paused = true)]
async fn restart_reattaches_a_running_lane_without_a_second_run() {
    restart_case(false, false).await;
}

#[tokio::test(start_paused = true)]
async fn sidekick_review_reopens_on_its_journaled_route() {
    let probe = probe(Replies {
        answer_after_status: true,
        ..Replies::default()
    })
    .await;
    let backend = BrocaLanesBackend {
        routing_root: None,
        shared: probe.shared.clone(),
    };
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(probe.shared.call_id.clone());
    let kind = SessionKind {
        slot: Slot {
            task: 1,
            lane: Lane::Review,
            group: Some(1),
        },
        attempt: 1,
    };
    let root = probe.shared.caller_directory.clone();
    let mut review = backend.open(kind, &route(), root.clone()).await.unwrap();
    let scope = review.scope.as_ref().expect("a new review has a scope");
    let store = &probe.shared.manager.store;
    let row = store
        .session_scope_for_ref(&scope.selector.scope_ref)
        .unwrap()
        .unwrap();
    let parent = store
        .session_scope_for_ref(&row.parent.unwrap().scope_ref)
        .unwrap()
        .unwrap();
    assert_eq!(parent.agent_id.as_deref(), Some("poll-agent"));
    assert_eq!(
        store
            .session_scope_workdir(&row.scope_ref)
            .unwrap()
            .as_deref(),
        root.to_str()
    );
    assert!(review.plan.is_none());
    assert!(review.tools.is_empty());

    // Record a first send as an older Core would, without a scope or plan.
    drop(review.scope.take());
    let session = review.session_id.clone();
    review.send("Review the change.".into()).await.unwrap();
    drop(review);
    let resumed = reboot(&probe).await;
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(resumed.0.shared.call_id.clone());
    let review = resumed.0.open(kind, &route(), root).await.unwrap();
    assert_eq!(review.session_id, session);
    assert!(review.scope.is_none());
    assert!(review.plan.is_none());
}

#[tokio::test(start_paused = true)]
async fn restart_harvests_a_lane_finished_while_core_was_down() {
    restart_case(true, false).await;
}

#[tokio::test(start_paused = true)]
async fn restart_reruns_only_the_gone_lane_and_reattaches_its_sibling() {
    restart_case(true, true).await;
}

#[tokio::test(start_paused = true)]
async fn explicit_caller_cancellation_still_cancels_the_broca_run() {
    let state = Arc::new(State::default());
    state.running.store(true, Ordering::SeqCst);
    let mut probe = probe(Replies {
        restart: Some(state),
        ..Replies::default()
    })
    .await;
    let calls = probe.calls.clone();
    let cancel = probe._cancel.clone();
    let task = tokio::spawn(async move { probe.session.send("plan".into()).await });
    for _ in 0..1000 {
        if calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call == "session.send")
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    cancel.send(true).unwrap();
    assert_eq!(task.await.unwrap().unwrap_err().code, "cancelled");
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| *call == "run.cancel")
            .count(),
        1
    );
}
