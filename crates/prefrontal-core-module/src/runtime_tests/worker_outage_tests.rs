use crate::llm_runner_consumer::{LlmRunnerConsumer, RawCallTransport};
use prefrontal_base::test_support::runner::consumer_with_raw_call_transport;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};
use tokio::time::Instant;

pub(crate) struct DrainingRunner {
    resumes_at: Instant,
    /// Let earlier calls, such as capability discovery, succeed until this method is called.
    first_refusal: Option<&'static str>,
    began: Mutex<bool>,
    gone: bool,
    deadline_before_send: AtomicBool,
    pub accepted: Mutex<Vec<Value>>,
    pub refused: Mutex<Vec<String>>,
}

impl DrainingRunner {
    pub(crate) fn new(minutes: u64, first_refusal: Option<&'static str>) -> Arc<Self> {
        Arc::new(Self {
            resumes_at: Instant::now() + Duration::from_secs(minutes * 60),
            first_refusal,
            began: Mutex::new(false),
            gone: false,
            deadline_before_send: AtomicBool::new(false),
            accepted: Mutex::default(),
            refused: Mutex::default(),
        })
    }

    pub(crate) fn gone(first_refusal: Option<&'static str>) -> Arc<Self> {
        let mut runner = Self::new(0, first_refusal);
        Arc::get_mut(&mut runner).unwrap().gone = true;
        runner
    }

    pub(crate) fn consumer(self: &Arc<Self>) -> LlmRunnerConsumer {
        consumer_with_raw_call_transport(self.clone())
    }
}

impl RawCallTransport for DrainingRunner {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let call: Value = serde_json::from_slice(&body).unwrap();
            let method = call["method"].as_str().unwrap();
            if method == "session.send" && self.deadline_before_send.swap(false, Ordering::SeqCst) {
                self.refused.lock().unwrap().push(method.into());
                return Err(CallError::NotSent(
                    "the request deadline passed before the request was sent".into(),
                ));
            }
            let mut began = self.began.lock().unwrap();
            *began |= self.first_refusal.is_none_or(|first| method == first);
            if *began && (self.gone || Instant::now() < self.resumes_at) {
                self.refused.lock().unwrap().push(method.into());
                if self.gone {
                    let mut error = ErrorBody::new("target_unavailable", "runner stopped");
                    error.detail = Some(json!({"expected_back": false}));
                    return Err(CallError::Module(error));
                }
                return Err(CallError::Module(ErrorBody::new(
                    "module_reloading",
                    "scripted drain",
                )));
            }
            let reply = match method {
                "role.describe" => serde_json::from_slice(
                    crate::runtime_tests::runner::llm_runner_consumer::BROCA_ROLE_DESCRIBE_0_3_214,
                )
                .unwrap(),
                "run.status" => json!({"state":"active","run_id":"live-run"}),
                "session.read" | "session.read_page" => {
                    json!({"messages":[],"lineage_state":{"state":"active","run_id":"live-run"}})
                }
                "session.baseline" => json!({"state":"ready","baseline":{}}),
                "session.send_status" => json!({"state":"unknown"}),
                "session.send" => {
                    self.accepted.lock().unwrap().push(call["params"].clone());
                    json!({"state":"active","run_id":"live-run"})
                }
                "session.release" | "session.retract" | "run.cancel" => json!({}),
                _ => panic!("unexpected scripted runner call {call}"),
            };
            Ok(serde_json::to_vec(&json!({"result":reply})).unwrap())
        })
    }
}

#[tokio::test(start_paused = true)]
async fn worker_outage_confirmed_mason_steer_not_sent_can_retry() {
    use crate::llm_runner_consumer::SendDelivery;
    use crate::runtime_tests::lifecycle::task_lifecycle::broca_mason_first_send_fixture;
    use crate::work_run_state::parse_llm_runner_run_state;
    use prefrontal_base::task_lifecycle::work_delivery_items::startup_steer_records;
    use prefrontal_core::effects::{store::EffectStore, types::EffectStatus};
    use prefrontal_core::manager::ManagerTaskStore;

    let (rt, id) = broca_mason_first_send_fixture();
    let task = rt.store.get_task(id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    let baseline = json!({"state":"loaded"});
    state.plan.as_mut().unwrap().baseline = Some(baseline.clone());
    state.mason_initial_run_id = Some("live-run".into());
    state.active_run_id = Some("live-run".into());
    state.unknown_send_ids.clear();
    rt.store
        .set_task_substrate_run_json(
            id,
            Some(&serde_json::to_string(&state).unwrap()),
            crate::clock::now_ms(),
        )
        .unwrap();

    let wire = DrainingRunner::new(0, None);
    wire.deadline_before_send.store(true, Ordering::SeqCst);
    rt.work.set_llm_runner_consumer_for_test(Arc::new(
        wire.consumer().with_worker_store(rt.store.clone()),
    ));
    let key = "mason-outage-steer";
    let input = json!({"backgroundTaskId":id,"prompt":"inspect the parser first","idempotencyKey":key,"steerOnly":true});
    let prompt = || {
        rt.work
            .task_lifecycle_prompt_op(rt.owned_work_ports(), input.clone())
    };

    let failure = prompt().await.unwrap();
    assert_eq!(*wire.refused.lock().unwrap(), ["session.send"]);
    assert_eq!(failure["ok"], false, "{failure}");
    assert_eq!(failure["code"], "runner_unavailable", "{failure}");
    assert!(wire.accepted.lock().unwrap().is_empty());
    let intent = rt.store.get_intent(key).unwrap().unwrap();
    assert_eq!(intent.status, EffectStatus::Superseded);
    assert!(intent.next_reconcile_at.is_none());
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert!(startup_steer_records(&task).is_empty());
    let state = parse_llm_runner_run_state(&task);
    assert_eq!(state.plan.unwrap().baseline, Some(baseline));
    assert!(!state.pending_steers.contains_key(key));
    assert!(!state.queued_send_ids.iter().any(|id| id == key));
    assert!(!state.completed_steers.iter().any(|id| id == key));

    let retry = prompt().await.unwrap();
    assert_eq!(retry["ok"], true, "{retry}");
    assert_eq!(retry["action"], "steered", "{retry}");
    let accepted = wire.accepted.lock().unwrap();
    assert_eq!(accepted.len(), 1, "{accepted:?}");
    assert_eq!(accepted[0]["send_id"], key);
    assert_eq!(SendDelivery::of_request(&accepted[0]), SendDelivery::Steer);
}

async fn steer_during_drain(reloads_for: Option<u64>) {
    use crate::manager_runtime::tests::runtime;
    use crate::runtime_tests::lifecycle::task_lifecycle::seed_running_broca_task;
    use prefrontal_base::task_lifecycle::work_delivery_items::startup_steer_records;
    use prefrontal_core::manager::ManagerTaskStore;

    let rt = runtime();
    let id = "bg_draining_steer";
    seed_running_broca_task(&rt, id, "ses_draining_steer");
    let wire = reloads_for.map_or_else(
        || DrainingRunner::gone(Some("session.send")),
        |minutes| DrainingRunner::new(minutes, Some("session.send")),
    );
    rt.work.set_llm_runner_consumer_for_test(Arc::new(
        wire.consumer().with_worker_store(rt.store.clone()),
    ));
    let input = json!({"backgroundTaskId":id,"prompt":"keep this instruction","idempotencyKey":"outage-steer"});
    let reply = rt
        .work
        .task_lifecycle_prompt_op(rt.owned_work_ports(), input.clone())
        .await
        .unwrap();
    let record = || {
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("running"));
        startup_steer_records(&task).into_iter().next().unwrap()
    };
    if let Some(minutes) = reloads_for {
        assert_eq!(reply["state"], "delivery_pending", "{reply}");
        for _ in 0..minutes {
            assert_eq!(record()["state"], "queued");
            tokio::time::advance(Duration::from_secs(60)).await;
            rt.work
                .drain_startup_steers(rt.work_context().ports, id)
                .await;
        }
        rt.work
            .drain_startup_steers(rt.work_context().ports, id)
            .await;
        assert_eq!(wire.accepted.lock().unwrap().len(), 1);
        assert_eq!(wire.accepted.lock().unwrap()[0]["send_id"], "outage-steer");
    } else {
        assert_eq!(record()["state"], "dropped");
        assert_eq!(
            record()["reason"],
            prefrontal_base::task_lifecycle::runner_wait::OUTAGE_FAILURE
        );
        let failure = rt
            .work
            .task_lifecycle_prompt_op(rt.owned_work_ports(), input)
            .await
            .unwrap();
        assert_eq!(failure["code"], "runner_unavailable", "{failure}");
        tokio::time::advance(Duration::from_secs(60)).await;
        rt.work
            .drain_startup_steers(rt.work_context().ports, id)
            .await;
        assert!(wire.accepted.lock().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn worker_outage_steer_survives_twenty_minute_drain() {
    steer_during_drain(Some(20)).await;
}

#[tokio::test(start_paused = true)]
async fn worker_outage_steer_drops_when_daemon_says_runner_is_gone() {
    steer_during_drain(None).await;
}

/// A steer queued during a runner restart waits for the runner however long the
/// outage lasts; it is dropped only when the daemon reports the runner gone. Its
/// reply therefore names no deadline, and the steer still lands after an outage far
/// longer than any bound the reply could have named.
#[tokio::test(start_paused = true)]
async fn worker_outage_steer_reply_names_no_drop_deadline_and_delivers_after_a_long_drain() {
    use crate::manager_runtime::tests::runtime;
    use crate::runtime_tests::lifecycle::task_lifecycle::seed_running_broca_task;
    use prefrontal_base::task_lifecycle::work_delivery_items::startup_steer_records;
    use prefrontal_core::manager::ManagerTaskStore;

    let rt = runtime();
    let id = "bg_long_outage_steer";
    seed_running_broca_task(&rt, id, "ses_long_outage_steer");
    let wire = DrainingRunner::new(40, Some("session.send"));
    rt.work.set_llm_runner_consumer_for_test(Arc::new(
        wire.consumer().with_worker_store(rt.store.clone()),
    ));
    let reply = rt
        .work
        .task_lifecycle_prompt_op(
            rt.owned_work_ports(),
            json!({"backgroundTaskId":id,"prompt":"stop editing the parser","idempotencyKey":"long-outage-steer"}),
        )
        .await
        .unwrap();
    // The reply is a pending delivery that names no time of any kind: no field holds a
    // deadline or a moment after which the message would stop waiting.
    let timed: Vec<&String> = reply
        .as_object()
        .unwrap()
        .keys()
        .filter(|key| {
            let key = key.to_ascii_lowercase();
            key.ends_with("ms") || key.contains("deadline") || key.contains("expire")
        })
        .collect();
    assert!(timed.is_empty(), "{timed:?} in {reply}");
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["state"], "delivery_pending", "{reply}");
    for _ in 0..41 {
        tokio::time::advance(Duration::from_secs(60)).await;
        rt.work
            .drain_startup_steers(rt.work_context().ports, id)
            .await;
    }
    let task = rt.store.get_task(id).unwrap().unwrap();
    let record = startup_steer_records(&task).into_iter().next().unwrap();
    assert_eq!(record["state"], "accepted_into_run", "{record}");
    let accepted = wire.accepted.lock().unwrap();
    assert_eq!(accepted.len(), 1, "{accepted:?}");
    assert_eq!(accepted[0]["send_id"], "long-outage-steer");
}

#[tokio::test(start_paused = true)]
async fn status_sweep_skips_empty_startup_steers_and_recovers_queued_ones() {
    use crate::manager_runtime::{tests::runtime, ManagerRuntime};
    use crate::runtime_tests::lifecycle::task_lifecycle::seed_running_broca_task;
    use prefrontal_base::task_lifecycle::work_delivery_items::startup_steer_records;
    use prefrontal_core::manager::ManagerTaskStore;

    let rt = runtime();
    let ids = (0..10)
        .map(|i| format!("bg_sweep_steer_{i}"))
        .collect::<Vec<_>>();
    for (i, id) in ids.iter().enumerate() {
        seed_running_broca_task(&rt, id, &format!("ses_sweep_steer_{i}"));
    }
    assert_eq!(rt.work.working_set.status_targets().len(), ids.len());
    let before = rt.work.startup_steer_progress_reads_for_test();
    rt.run_status_sweep().await.unwrap();
    assert_eq!(
        rt.work.startup_steer_progress_reads_for_test(),
        before,
        "no per-task progress reads when no startup steers are queued"
    );

    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let queue = json!({"startupSteers":[
        {"state":"queued", "effectId":"sweep-first", "text":"first", "boundSession":"ses_sweep_steer_0"},
        {"state":"queued", "effectId":"sweep-second", "text":"second", "boundSession":"ses_sweep_steer_0"},
        {"state":"queued", "effectId":"sweep-stale", "text":"stale", "boundSession":"ses_replaced"}
    ]});
    conn.execute(
        "UPDATE manager_task SET progress_json=?1 WHERE background_task_id=?2",
        rusqlite::params![queue.to_string(), &ids[0]],
    )
    .unwrap();
    drop(conn);

    let restarted = Arc::new(ManagerRuntime::new_for_tests(
        rt.store.clone(),
        rt.core_ctx.connection_file.clone(),
        rt.core_ctx.sqlite_path.clone(),
        rt.core_ctx.project_root.clone(),
    ));
    for id in &ids {
        restarted
            .work
            .working_set
            .remember(&restarted.store.get_task(id).unwrap().unwrap());
    }
    let wire = DrainingRunner::new(0, None);
    restarted.work.set_llm_runner_consumer_for_test(Arc::new(
        wire.consumer().with_worker_store(restarted.store.clone()),
    ));
    restarted.run_status_sweep().await.unwrap();
    let task = restarted.store.get_task(&ids[0]).unwrap().unwrap();
    let states = startup_steer_records(&task)
        .into_iter()
        .map(|record| record["state"].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        states,
        ["accepted_into_run", "accepted_into_run", "dropped"].map(|state| json!(state))
    );
    let before = restarted.work.startup_steer_progress_reads_for_test();
    restarted.run_status_sweep().await.unwrap();
    assert_eq!(
        restarted.work.startup_steer_progress_reads_for_test(),
        before
    );
    let accepted = wire.accepted.lock().unwrap();
    let sent = accepted
        .iter()
        .map(|params| params["send_id"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(sent, ["sweep-first", "sweep-second"]);
}
