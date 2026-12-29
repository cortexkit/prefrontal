use crate::peer_presence::BoxFuture;
use crate::routing_cooldown::{
    concurrency_full_tests, LazyRoutingCooldownRecorder, RouteModuleCatalog, RoutingCallError,
    RoutingDialer, RoutingLink,
};
use crate::task_lifecycle::launch_admission::tests::Fixture;
use crate::test_support::runner::ScriptedBroca;
use cortexkit_role_routing::errors::Refusal;
use cortexkit_role_routing::select::{RouteRef, RunnerRef, SelectAnswer};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const HELD: &str = "bg_host_listed";
const READY: &str = "bg_ready";
const PROJECT: &str = "pj-openai-auth";

/// Routing that refuses at first and then keeps every selection waiting until it is opened.
struct GatedRouting {
    describe: Arc<concurrency_full_tests::RefusingLink>,
    refuses: AtomicBool,
    open: tokio::sync::watch::Sender<bool>,
    selects: AtomicUsize,
}

impl RoutingLink for GatedRouting {
    fn call(&self, bytes: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&bytes).unwrap();
            if request["method"] == "role.describe" {
                return self.describe.call(bytes).await;
            }
            assert_eq!(request["method"], "route.select");
            self.selects.fetch_add(1, Ordering::SeqCst);
            if self.refuses.load(Ordering::SeqCst) {
                let refusal: Refusal = serde_json::from_value(
                    crate::routing_wait::refusal_fixture("routing_not_ready"),
                )
                .unwrap();
                return Err(RoutingCallError::Module {
                    code: refusal.code.to_string(),
                    message: refusal.message,
                    detail: Some(json!(refusal.detail)),
                });
            }
            self.open.subscribe().wait_for(|open| *open).await.unwrap();
            let route = RouteRef::new("meta", "muse-spark-1.3-contributor");
            let answer = SelectAnswer::new(
                "dec_gated",
                route.clone(),
                RunnerRef::new("broca", route),
                200_000,
                32_000,
                1,
                "chosen",
            );
            Ok(cortexkit_role_routing::wire::reply_body(&answer).unwrap())
        })
    }

    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        self.describe.catalog_list()
    }
}

struct Dialer(Arc<GatedRouting>);

impl RoutingDialer for Dialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        let link: Arc<dyn RoutingLink> = self.0.clone();
        Box::pin(async move { Ok(link) })
    }
}

struct Rig {
    rt: Arc<ManagerRuntime>,
    routing: Arc<GatedRouting>,
    fixture: Fixture,
}

impl Rig {
    /// A queue whose first launch is held and due, with Routing's next answer kept back, and a
    /// second launch behind it that has its route. `cap` is the project's worker limit.
    async fn new(cap: Option<u32>) -> Self {
        let (_, describe) = concurrency_full_tests::recorder();
        let routing = Arc::new(GatedRouting {
            describe,
            refuses: AtomicBool::new(true),
            open: tokio::sync::watch::Sender::new(true),
            selects: AtomicUsize::new(0),
        });
        let rt = runtime_with_cooldown_recorder(Arc::new(
            LazyRoutingCooldownRecorder::with_dialer(Arc::new(Dialer(routing.clone()))),
        ));
        let fixture = Fixture::new();
        rt.core_ctx
            .projects_consumer
            .store(fixture.authority.clone());
        rt.set_substrate_config_op(json!({"substrates":{"workloads":{"mason":"broca"}}}))
            .unwrap();
        rt.core_ctx.worktrees.lock().unwrap().hydrate_enabled = false;
        let broca = ScriptedBroca::new(Arc::new(|_, request| {
            panic!("the scripted first send must not call Broca: {request}")
        }));
        *broca.description.lock().unwrap() = serde_json::from_slice(include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-role-describe-v1/role_describe.json"
        )))
        .unwrap();
        rt.work
            .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
        script_broca_masons(&rt, 2);

        let held = rt
            .launch(host_listed_mason_launch_params(&fixture.home))
            .await
            .unwrap();
        assert_eq!(held["state"], "waiting", "{held}");
        routing.refuses.store(false, Ordering::SeqCst);
        let places = crate::manager_runtime::tests::hold_fixture_project_pools(&rt);
        let mut params = host_listed_mason_launch_params(&fixture.home);
        params["backgroundTaskId"] = json!(READY);
        let ready = rt.launch(params).await.unwrap();
        assert_eq!(ready["state"], "queued", "{ready}");
        rt.core_config_files()
            .publish(crate::core_config::applied::fixtures::view(
                Some(cap.map_or(json!({}), |cap| json!({"workers":{"max_running":cap}}))),
                None,
            ));
        drop(places);

        // Make the stored check due without waiting for the real-time backoff.
        let task = rt.store.get_task(HELD).unwrap().unwrap();
        let mut progress: Value =
            serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
        let mut hold = progress["masonAccountLaunchWait"].take();
        hold["wait"]["retry_at"] = json!(now_ms());
        assert!(rt.work.persist_launch_hold(HELD, Some(hold), now_ms()));
        rt.work.queued.lock().unwrap().insert(
            HELD.into(),
            QueuedTask::from_record(&rt.store.get_task(HELD).unwrap().unwrap(), 1),
        );
        routing.open.send_replace(false);
        routing.selects.store(0, Ordering::SeqCst);
        Self {
            rt,
            routing,
            fixture,
        }
    }

    /// One pass, which must not wait for Routing.
    async fn pass(&self) -> usize {
        tokio::time::timeout(
            Duration::from_secs(10),
            self.rt.work.promote_queued_now(self.rt.owned_work_ports()),
        )
        .await
        .expect("a pass over the queue waited for Routing")
    }

    /// An explicit retry of the launch that has its route.
    fn retry_ready(&self) -> impl std::future::Future<Output = Value> + '_ {
        let item = self
            .rt
            .store
            .create_item(
                &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                    WorkItemType::Task,
                    "Queued launch",
                ),
            )
            .unwrap();
        self.rt.store.link_execution(&item.id, READY).unwrap();
        async move {
            self.rt.retry_queued_launch_op(json!({
                "parentSessionId": "parent",
                "callerDirectory": self.fixture.home,
                "workItemId": item.id,
            }))
                .await
                .unwrap()
        }
    }

    async fn until_asked(&self) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while self.routing.selects.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("Routing was not asked");
    }

    fn state(&self, id: &str) -> String {
        let task = self.rt.store.get_task(id).unwrap().unwrap();
        task.task_state.unwrap()
    }

    fn running(&self) -> u32 {
        self.rt.work.project_slots.project_running(PROJECT)
    }
}

#[tokio::test]
async fn a_slow_routing_answer_holds_up_no_other_launch() {
    let rig = Rig::new(None).await;
    assert_eq!(rig.pass().await, 1, "the launch that is ready starts");
    wait_project_cap_running(&rig.rt, READY).await;
    rig.until_asked().await;
    assert_eq!(rig.state(HELD), "pending");
    assert_eq!(rig.running(), 1, "a question to Routing takes no place");
    assert_eq!(rig.pass().await, 0);
    assert_eq!(rig.routing.selects.load(Ordering::SeqCst), 1);

    rig.routing.open.send_replace(true);
    // Waits for the answer and uses it in the next pass.
    assert_eq!(
        rig.rt.work.promote_queued(rig.rt.owned_work_ports()).await,
        1
    );
    wait_project_cap_running(&rig.rt, HELD).await;
    assert_eq!(rig.pass().await, 0, "one start per launch");
    assert_eq!(rig.routing.selects.load(Ordering::SeqCst), 1);
    assert_eq!(rig.running(), 2);
    drop(rig.fixture);
}

#[tokio::test]
async fn a_held_launch_keeps_its_turn_while_routing_is_asked() {
    let rig = Rig::new(Some(1)).await;
    assert_eq!(rig.pass().await, 0, "the later launch waits for its turn");
    rig.until_asked().await;
    assert_eq!(rig.running(), 0);
    assert_eq!(
        (rig.state(HELD), rig.state(READY)),
        ("pending".into(), "pending".into())
    );

    rig.routing.open.send_replace(true);
    assert_eq!(
        rig.rt.work.promote_queued(rig.rt.owned_work_ports()).await,
        1
    );
    wait_project_cap_running(&rig.rt, HELD).await;
    assert_eq!(rig.state(READY), "pending");
    assert_eq!(rig.running(), 1);
}

#[tokio::test]
async fn due_account_hold_does_not_read_the_whole_row_under_a_full_cap() {
    let rig = Rig::new(Some(1)).await;
    let full = rig.rt.work.project_slots.reserve(PROJECT, Some(1)).unwrap();
    let reads = AtomicUsize::new(0);
    for _ in 0..10 {
        assert_eq!(rig.rt.work.promote_queued_with_task_reader(rig.rt.owned_work_ports(), |id| {
            reads.fetch_add(1, Ordering::SeqCst);
            rig.rt.store.get_task(id)
        }).await, 0);
    }
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    assert_eq!(rig.routing.selects.load(Ordering::SeqCst), 0);
    drop(full);
    rig.routing.open.send_replace(true);
    assert_eq!(rig.rt.work.promote_queued(rig.rt.owned_work_ports()).await, 1);
    wait_project_cap_running(&rig.rt, HELD).await;
    assert_eq!(rig.state(READY), "pending");
}

#[tokio::test]
async fn a_selection_that_aged_while_promotion_waited_is_refreshed_before_admission() {
    let rig = Rig::new(Some(1)).await;
    assert_eq!(rig.pass().await, 0);
    rig.until_asked().await;
    rig.routing.open.send_replace(true);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !rig.rt.work.age_launch_answer_for_test(HELD) {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    assert_eq!(rig.rt.work.promote_queued(rig.rt.owned_work_ports()).await, 1);
    assert_eq!(rig.routing.selects.load(Ordering::SeqCst), 2);
    wait_project_cap_running(&rig.rt, HELD).await;
    assert_eq!(rig.state(READY), "pending");
}

#[tokio::test]
async fn an_answer_for_a_cancelled_launch_starts_nothing() {
    let rig = Rig::new(Some(1)).await;
    assert_eq!(rig.pass().await, 0);
    rig.until_asked().await;
    let task = rig.rt.store.get_task(HELD).unwrap().unwrap();
    assert!(rig
        .rt
        .work
        .finalize_terminal(
            rig.rt.work_context().ports,
            &task,
            TaskTransitionEvent::CancelTask,
            "cancelled",
            None,
            false
        )
        .await
        .unwrap());

    rig.routing.open.send_replace(true);
    assert_eq!(
        rig.rt.work.promote_queued(rig.rt.owned_work_ports()).await,
        1,
        "only the launch behind the cancelled one starts"
    );
    wait_project_cap_running(&rig.rt, READY).await;
    assert_eq!(
        rig.running(),
        1,
        "the cancelled launch gives back what it held"
    );
    let cancelled = rig.rt.store.get_task(HELD).unwrap().unwrap();
    assert_eq!(cancelled.task_state.as_deref(), Some("cancelled"));
    assert_eq!(cancelled.terminal_reason.as_deref(), Some("cancelled"));
    assert!(cancelled.session_id.is_none());
}

/// The retried launch is the earlier one and has a place. Routing's answer about the later one
/// can't change anything for it.
#[tokio::test]
async fn an_explicit_retry_does_not_wait_for_a_later_launch() {
    for cap in [None, Some(2)] {
        let rig = Rig::new(cap).await;
        rig.rt
            .work
            .queued
            .lock()
            .unwrap()
            .get_mut(READY)
            .unwrap()
            .queued_at = 0;
        let reply = tokio::time::timeout(Duration::from_secs(10), rig.retry_ready())
            .await
            .expect("the retry waited for the later launch's route");
        assert_eq!(reply["retried"], true, "{reply}");
        assert_ne!(reply["state"], "queued", "{reply}");
        wait_project_cap_running(&rig.rt, READY).await;
        rig.until_asked().await;
        assert_eq!(rig.state(HELD), "pending", "its answer is still kept back");
    }
}

/// Under a worker limit the earlier launch goes first, so the retry waits for its answer, but no
/// longer than it stands in the way.
#[tokio::test]
async fn an_explicit_retry_waits_for_an_earlier_launch_only_while_it_stands_in_the_way() {
    let rig = Rig::new(Some(1)).await;
    let retry = rig.retry_ready();
    tokio::pin!(retry);
    tokio::select! {
        reply = &mut retry => panic!("the retry overtook the earlier launch: {reply}"),
        () = rig.until_asked() => {}
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut retry)
            .await
            .is_err(),
        "the earlier launch may still take the only place"
    );
    assert_eq!(rig.state(READY), "pending");

    let earlier = rig.rt.store.get_task(HELD).unwrap().unwrap();
    assert!(rig
        .rt
        .work
        .finalize_terminal(
            rig.rt.work_context().ports,
            &earlier,
            TaskTransitionEvent::CancelTask,
            "cancelled",
            None,
            false
        )
        .await
        .unwrap());
    // The timer's next pass starts the retried launch. Routing still hasn't answered.
    assert_eq!(rig.pass().await, 1);
    let reply = tokio::time::timeout(Duration::from_secs(10), retry)
        .await
        .expect("the retry waited for the cancelled launch's route");
    assert_ne!(reply["state"], "queued", "{reply}");
    wait_project_cap_running(&rig.rt, READY).await;
}

/// A launch that waits for its campaign can't use a place. It must neither keep other work
/// waiting nor lose its turn.
#[tokio::test]
async fn a_launch_of_a_paused_campaign_lets_later_ones_pass_and_keeps_its_time() {
    use prefrontal_core_store::work_graph_fixtures as campaign;
    let rig = Rig::new(Some(1)).await;
    let store = &rig.rt.store;
    campaign::seed_campaign(store).unwrap();
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
                 VALUES('x_held','wi:ct_wg_campaign:0:s1v',?1,1,'/fixture')",
                [HELD],
            )
        })
        .unwrap();
    let pause = |id: &str| {
        assert!(store
            .record_consult_pause(campaign::CAMPAIGN, id, "parent", "hold", now_ms())
            .unwrap());
    };
    let ready = store.get_task(READY).unwrap().unwrap();
    let position = || rig.rt.work.queued_launch_status(&ready).unwrap()["position"].clone();
    let queued = |id: &str| rig.rt.work.queued.lock().unwrap()[id].clone();
    let admitted = || rig.rt.work.try_task_slot(READY, &queued(READY)).is_ok();
    let held = queued(HELD);
    assert_eq!(position(), 2);

    pause("pause-1");
    assert_eq!(position(), 1);
    assert!(admitted());

    // The campaign's pause ends only after its stopped workers have resumed, so a resume keeps
    // its turn during the pause.
    let resume = QueuedTask {
        resume: true,
        ..held.clone()
    };
    let queue = &rig.rt.work.queued;
    queue.lock().unwrap().insert(HELD.into(), resume);
    assert!(!admitted());
    queue.lock().unwrap().insert(HELD.into(), held.clone());

    assert!(store
        .complete_consult_resume("pause-1", &[], now_ms())
        .unwrap());
    assert_eq!(position(), 2);
    assert!(!admitted());
    assert_eq!(rig.pass().await, 0, "the older launch has its turn back");
    rig.until_asked().await;

    pause("pause-2");
    assert_eq!(rig.pass().await, 1, "only the launch behind it starts");
    wait_project_cap_running(&rig.rt, READY).await;
    assert_eq!(rig.state(HELD), "pending");
    assert_eq!(queued(HELD), held, "it keeps its time in the queue");
}
