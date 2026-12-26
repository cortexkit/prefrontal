use super::*;
use crate::runtime_tests::lifecycle::task_lifecycle::seed_running_broca_task;
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca;
use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core_store::awaited_work::sidekick::{ItemState, SidekickCallerState, SidekickRead};
use prefrontal_core_store::session_scope::SessionScopeRow;

const OWNER: &str = "bg_sidekick_owner";
const CALLER: &str = "ses_sidekick_owner";
const REQUEST: &str = "sk_worker_owner_end";
const STOP_BOUND: Duration = Duration::from_secs(5);

struct Fixture {
    repo: LaneRepo,
    manager: Arc<ManagerRuntime>,
    runner: Arc<EventBroca>,
    routing: Arc<BackendRouting>,
    placement: WorkerPlacement,
    caller: &'static str,
}

impl Fixture {
    fn new(retry_workload: Option<&'static str>) -> Self {
        let fixture = Self::with_caller(retry_workload, CALLER);
        seed_running_broca_task(&fixture.manager, OWNER, CALLER);
        assert!(fixture
            .manager
            .store
            .session_scope_for_task(OWNER)
            .unwrap()
            .unwrap()
            .removed_at
            .is_none());
        fixture
    }

    fn with_caller(retry_workload: Option<&'static str>, caller: &'static str) -> Self {
        let repo = LaneRepo::new("owner-end");
        repo.write("a.rs", "/// Changed comment\nfn a() {}\n");
        repo.git(&["add", "a.rs"]);
        let runner = sidekick_event_runner(Duration::ZERO, Duration::ZERO, r#"{"flags":[]}"#);
        runner.description.lock().unwrap()["majors"][0]["ops"] =
            json!(["session.baseline", "session.subscribe"]);
        runner.pause_runs.store(true, Ordering::SeqCst);
        runner.subscribe_end.store(true, Ordering::SeqCst);
        let placement = WorkerPlacement::new("thalamus-harness", Some("opencode2"));
        let routing = Arc::new(BackendRouting {
            placement: Some(placement.clone()),
            retry_workload,
            ..Default::default()
        });
        let manager = routed_manager(&runner, routing.clone());
        manager
            .work
            .set_worker_runner_for_test(runner.placed_consumer(placement.clone()));
        Self {
            repo,
            manager,
            runner,
            routing,
            placement,
            caller,
        }
    }

    fn start(
        &self,
        tasks: Vec<Task>,
        detached: bool,
    ) -> (
        crate::manager_runtime::sidekick_detach::SidekickInflightGuard,
        tokio::task::JoinHandle<LeadOutcome>,
    ) {
        let root = self.repo.root();
        let guard = self
            .manager
            .sidekick_inflight_begin_with_payload(
                REQUEST,
                self.caller,
                Some("opencode"),
                None,
                Some((
                    serde_json::to_string(&tasks).unwrap(),
                    root.display().to_string(),
                )),
            )
            .unwrap();
        if detached {
            assert_eq!(
                self.manager.sidekick_detach(REQUEST, Some(self.caller))["requestId"],
                REQUEST
            );
        }
        self.manager
            .store
            .record_agent_sidekick_work(REQUEST, "backend-agent", "owner end test", now_ms())
            .unwrap();
        let call = SidekickCall {
            request_id: REQUEST.into(),
            caller_session: self.caller.into(),
            progress: SidekickProgress::new(REQUEST, self.caller),
            cancellation: guard.cancellation(),
            request: LaneRequest {
                tasks,
                caller_directory: root,
                today: "2026-10-25".into(),
            },
            module: None,
            review_inputs: Default::default(),
        };
        let engine = LanesEngine::for_test(self.manager.clone(), LEAD_LIMITS, Vec::new());
        (guard, tokio::spawn(async move { engine.run(call).await }))
    }

    fn status_reads(&self) -> Vec<String> {
        self.runner
            .bindings
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, method)| method == "run.status")
            .map(|(_, identity, _)| identity.session.clone())
            .collect()
    }

    fn admitted_readers(&self) -> usize {
        self.manager
            .store
            .sidekick_lane_journals(REQUEST)
            .unwrap()
            .iter()
            .filter(|(_, raw)| {
                let journal: lane_resume::Journal = serde_json::from_str(raw).unwrap();
                // The runner's admitted id replaces the deterministic id saved before sending.
                journal.turns.iter().any(|turn| turn.run_id == "run-1")
            })
            .count()
    }

    fn wire_session(&self, child: &SessionScopeRow) -> String {
        crate::llm_runner_consumer::worker_bind_identity(
            &self.placement,
            &self.repo.root(),
            child.bound_session.as_deref().unwrap(),
        )
        .session
    }

    fn children(&self) -> Vec<SessionScopeRow> {
        let parent = self
            .manager
            .store
            .session_scope_for_task(OWNER)
            .unwrap()
            .unwrap();
        self.children_of(&parent.scope_ref)
    }

    fn children_of(&self, parent_ref: &str) -> Vec<SessionScopeRow> {
        self.manager
            .store
            .list_live_session_scopes()
            .unwrap()
            .into_iter()
            .filter(|row| {
                row.parent
                    .as_ref()
                    .is_some_and(|p| p.scope_ref == parent_ref)
            })
            .collect()
    }

    fn cancel_owner(&self) {
        let store = &self.manager.store;
        let version = store.get_task(OWNER).unwrap().unwrap().row_version;
        let now = now_ms();
        let update = TaskStateUpdate {
            task_state: Some("cancelled".into()),
            status_snapshot: Some("cancelled".into()),
            terminal_reason: Some("owner_action".into()),
            recovery_state: Some("terminal".into()),
            completed_at: Some(now),
            ..Default::default()
        };
        assert!(matches!(
            store
                .terminalize_with_intents(OWNER, &update, version, &[], false, false, now)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        assert!(store
            .session_scope_for_task(OWNER)
            .unwrap()
            .unwrap()
            .removed_at
            .is_some());
    }

    fn assert_durable_owner_end(&self) {
        let SidekickRead::Owned(item) = self
            .manager
            .store
            .show_sidekick_item(REQUEST, CALLER)
            .unwrap()
        else {
            panic!("the worker's durable request must still exist");
        };
        assert_eq!(item.state, ItemState::SessionEnded);
        assert!(item.summary.is_none());
    }

    /// The request's detail row: its status and when it ended.
    fn detail(&self) -> (String, Option<i64>) {
        self.manager
            .store
            .with_board_write_for_test(|conn| {
                conn.query_row(
                    "SELECT status,ended_at_ms FROM agent_sidekick_work WHERE request_id=?1",
                    [REQUEST],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .unwrap()
    }

    fn item_state(&self) -> ItemState {
        let SidekickRead::Owned(item) = self
            .manager
            .store
            .show_sidekick_item(REQUEST, CALLER)
            .unwrap()
        else {
            panic!("the worker's durable request must still exist");
        };
        item.state
    }

    fn assert_release(&self, child: &SessionScopeRow) {
        let session = child.bound_session.as_deref().unwrap();
        let release = self
            .manager
            .store
            .runner_session_release(self.repo.root().to_str().unwrap(), session)
            .unwrap()
            .expect("the admitted reader needs a placed release");
        assert_eq!(release.placement, self.placement);
    }

    fn enable_immediate_release(&self) {
        crate::core_config::applied::fixtures::publish_process_project(
            &self.repo.root(),
            json!({"session_retention":{"sidekicks":0}}),
        );
    }

    fn scope_removed(&self, scope: &SessionScopeRow) -> bool {
        self.manager
            .store
            .session_scope_for_ref(&scope.scope_ref)
            .unwrap()
            .unwrap()
            .removed_at
            .is_some()
    }

    async fn interrupt_reader_for_restart(&self) -> SessionScopeRow {
        let (guard, run) = self.start(vec![review_task()], true);
        wait_for(Duration::from_secs(15), || self.admitted_readers() == 1)
            .await
            .unwrap();
        let mut children = self.children();
        assert_eq!(children.len(), 1);
        assert_eq!(self.manager.interrupt_detached_sidekick_for_shutdown(), 1);
        run.abort();
        assert!(run.await.unwrap_err().is_cancelled());
        guard.settle().unwrap();
        assert_eq!(
            self.children().len(),
            1,
            "shutdown must preserve the reader scope for reattach"
        );
        children.pop().unwrap()
    }

    async fn resume_reader_at_boot(&self, child: &SessionScopeRow) -> ManagerRuntime {
        let session = self.wire_session(child);
        let before = self.status_reads().len();
        let mut boot = self.manager.as_ref().clone();
        boot.sidekick_inflight = Arc::default();
        assert_eq!(boot.recover_sidekick_items_on_boot().unwrap(), (1, 0));
        wait_for(Duration::from_secs(15), || {
            self.status_reads()[before..]
                .iter()
                .any(|read| read == &session)
        })
        .await
        .expect("boot must reattach and observe the original admitted run");
        assert_eq!(self.runner.count("session.send"), 1);
        boot
    }
}

async fn wait_for(
    bound: Duration,
    mut ready: impl FnMut() -> bool,
) -> Result<(), tokio::time::error::Elapsed> {
    tokio::time::timeout(bound, async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
}

#[tokio::test]
async fn cancelled_worker_stops_paused_readers_and_retryable_sibling() {
    let fixture = Fixture::new(Some("sidekick.map"));
    fixture.enable_immediate_release();
    let (guard, run) = fixture.start(
        vec![
            review_task(),
            review_task(),
            Task::Map {
                map: "Map the reader code".into(),
                root: None,
            },
        ],
        true,
    );
    wait_for(Duration::from_secs(15), || {
        fixture.admitted_readers() == 2
            && fixture
                .routing
                .inputs
                .lock()
                .unwrap()
                .iter()
                .any(|input| input.workload.as_deref() == Some("sidekick.map"))
    })
    .await
    .expect("two readers must be admitted and paused while the map can retry");
    let children = fixture.children();
    assert_eq!(children.len(), 2);
    let picks = fixture.routing.inputs.lock().unwrap().len();

    fixture.cancel_owner();
    let outcome = tokio::time::timeout(STOP_BOUND, run)
        .await
        .expect("committed owner cancellation must stop the request before scope setup times out")
        .unwrap();
    assert!(matches!(outcome, LeadOutcome::Error { cause, .. } if cause == "caller_ended"));
    assert!(
        !*guard.cancellation().borrow(),
        "the explicit cancellation watch did not fire"
    );
    fixture.assert_durable_owner_end();
    assert_eq!(fixture.runner.count("session.send"), 2);
    assert_eq!(fixture.routing.inputs.lock().unwrap().len(), picks);
    for child in &children {
        fixture.assert_release(child);
    }
    wait_for(STOP_BOUND, || {
        children.iter().all(|child| fixture.scope_removed(child))
    })
    .await
    .unwrap();
    guard.settle().unwrap();
}

#[tokio::test]
async fn a_finished_sibling_does_not_end_a_live_workers_request() {
    let fixture = Fixture::new(None);
    let (guard, run) = fixture.start(vec![review_task(), review_task()], false);
    wait_for(Duration::from_secs(15), || fixture.admitted_readers() == 2)
        .await
        .unwrap();
    let children = fixture.children();
    assert_eq!(children.len(), 2);
    fixture
        .runner
        .finish_session(&fixture.wire_session(&children[0]));
    wait_for(STOP_BOUND, || fixture.children().len() != 2)
        .await
        .unwrap();
    assert_eq!(fixture.children().len(), 1);
    assert!(
        !run.is_finished(),
        "one sibling finished but the owner is live"
    );
    fixture
        .runner
        .finish_session(&fixture.wire_session(&children[1]));
    let outcome = tokio::time::timeout(STOP_BOUND, run)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(outcome, LeadOutcome::Completed { .. }),
        "{outcome:?}"
    );
    assert_eq!(fixture.runner.count("session.send"), 2);
    guard.settle().unwrap();
}

#[tokio::test]
async fn replacing_a_head_scope_does_not_stop_its_research() {
    let fixture = Fixture::with_caller(None, "ses_sidekick_head");
    let store = &fixture.manager.store;
    let agent = "head_sidekick_owner";
    store
        .register_inbox_test_head(agent, "opencode", fixture.caller)
        .unwrap();
    store.register_head_session_scope(agent, now_ms()).unwrap();
    let original = store.session_scope_for_agent(agent).unwrap().unwrap();
    let (guard, run) = fixture.start(vec![review_task()], true);
    wait_for(Duration::from_secs(15), || fixture.admitted_readers() == 1)
        .await
        .unwrap();
    let readers = fixture.children_of(&original.scope_ref);
    assert_eq!(readers.len(), 1);
    let reader = fixture.wire_session(&readers[0]);
    assert!(matches!(
        store
            .sidekick_caller_state(REQUEST, fixture.caller, None)
            .unwrap(),
        SidekickCallerState::Unbound
    ));

    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE session_scope SET removed_at=?2, updated_at=?2 WHERE scope_ref=?1",
                rusqlite::params![original.scope_ref, now_ms()],
            )
        })
        .unwrap();
    assert!(fixture.scope_removed(&original));
    store.register_head_session_scope(agent, now_ms()).unwrap();
    let replacement = store.session_scope_for_agent(agent).unwrap().unwrap();
    assert!(replacement.removed_at.is_none());
    assert!(replacement.scope_epoch > original.scope_epoch);
    assert!(matches!(
        store.show_sidekick_item(REQUEST, fixture.caller).unwrap(),
        SidekickRead::Owned(item) if item.state == ItemState::SessionEnded
    ));

    fixture.runner.finish_session(&reader);
    let outcome = tokio::time::timeout(STOP_BOUND, run)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(outcome, LeadOutcome::Completed { .. }),
        "{outcome:?}"
    );
    assert_eq!(fixture.runner.count("session.send"), 1);
    guard.settle().unwrap();
}

#[tokio::test]
async fn cancelled_worker_stops_a_reader_reattached_at_boot() {
    let fixture = Fixture::new(None);
    fixture.enable_immediate_release();
    let child = fixture.interrupt_reader_for_restart().await;
    let boot = fixture.resume_reader_at_boot(&child).await;

    fixture.cancel_owner();
    wait_for(STOP_BOUND, || !boot.sidekick_inflight.contains(REQUEST))
        .await
        .expect("the boot-resumed request must stop before another setup attempt");
    fixture.assert_release(&child);
    fixture.assert_durable_owner_end();
    assert_eq!(fixture.runner.count("session.send"), 1);
    wait_for(STOP_BOUND, || fixture.detail().1.is_some())
        .await
        .expect("the detail row must end with the request");
    assert_eq!(fixture.detail().0, "cancelled");
    wait_for(STOP_BOUND, || fixture.scope_removed(&child))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_request_resumed_at_boot_ends_its_detail_row_with_the_outcome_that_won() {
    for (cancelled_first, state, status) in [
        (false, ItemState::Done, "answered"),
        (true, ItemState::Cancelled, "cancelled"),
    ] {
        let fixture = Fixture::new(None);
        let child = fixture.interrupt_reader_for_restart().await;
        let boot = fixture.resume_reader_at_boot(&child).await;
        assert_eq!(fixture.detail(), ("running".into(), None));
        if cancelled_first {
            // A cancellation is stored before the running reader hears of it, so
            // the answer can still arrive in between.
            assert!(boot.store.cancel_sidekick_item(REQUEST, now_ms()).unwrap());
        }
        fixture.runner.finish_session(&fixture.wire_session(&child));
        wait_for(Duration::from_secs(30), || fixture.detail().1.is_some())
            .await
            .expect("the answer must end the detail row");
        assert_eq!(fixture.detail().0, status);
        assert_eq!(fixture.item_state(), state);
    }
}

#[tokio::test]
async fn boot_queues_no_cleanup_for_a_reader_it_reattaches() {
    let fixture = Fixture::new(None);
    fixture.enable_immediate_release();
    let child = fixture.interrupt_reader_for_restart().await;
    let session = child.bound_session.as_deref().unwrap();
    let store = &fixture.manager.store;
    // The test runner has no worker store to record the admitted run.
    store
        .record_owned_run_start(session, "run-1", now_ms())
        .unwrap();
    assert!(store.list_runner_session_releases().unwrap().is_empty());

    let boot = fixture.resume_reader_at_boot(&child).await;
    let pending = store.list_runner_session_releases().unwrap();
    boot.work.run_runner_session_release_pass().await;

    assert!(
        pending.is_empty(),
        "boot queued cleanup for the reattached run: {pending:?}"
    );
    assert_eq!(fixture.detail(), ("running".into(), None));
    assert_eq!(fixture.runner.count("run.cancel"), 0);
    assert_eq!(fixture.runner.count("session.release"), 0);
    assert_eq!(
        store.owned_unended_run(session).unwrap().as_deref(),
        Some("run-1")
    );
}
