use crate::runtime_tests::runner::llm_runner_consumer_stream::{
    project_root, FakeSubcDaemon, StreamEndStep, StreamScript,
};
use crate::subscription_hub::{
    SubscriptionConsumer, SubscriptionContext, SubscriptionEligibility, SubscriptionFuture,
    SubscriptionHub,
};
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::canonical::CanonicalEvent;
use prefrontal_core::manager::session_status::CanonicalStatus;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Default)]
struct Worker {
    subscriptions_queued: AtomicUsize,
    terminal_replays: AtomicUsize,
    cursors: Mutex<Vec<Value>>,
    resumed_bound_cursor: Notify,
    terminal_replayed: Notify,
    events: Mutex<Vec<CanonicalEvent>>,
    observations: Mutex<Vec<HarnessRunObservation>>,
}

impl SubscriptionConsumer for Worker {
    fn worker_subscription_queued_for_test(&self) {
        self.subscriptions_queued.fetch_add(1, Ordering::Release);
    }

    fn subscription_context(&self, _: &str) -> SubscriptionEligibility<SubscriptionContext> {
        if self.cursors.lock().unwrap().len() >= 3 {
            SubscriptionEligibility::Ineligible
        } else {
            SubscriptionEligibility::Ready(SubscriptionContext {
                project_root: project_root().into(),
                abort_initiated: false,
            })
        }
    }
    fn consume_display(&self, _: &str, _: crate::llm_runner_consumer::LlmRunnerDisplayEvent) {}
    fn flush_display(&self, _: &str) {}
    fn reattach_display(&self, _: &str) {}
    fn reconcile_run<'a>(
        &'a self,
        _: &'a str,
        event: &'a crate::llm_runner_consumer::LlmRunnerSubscriptionEvent,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
        Box::pin(async move {
            if event.cursor.is_some()
                && event.run_observation == Some(HarnessRunObservation::Completed)
            {
                self.terminal_replays.fetch_add(1, Ordering::AcqRel);
                self.terminal_replayed.notify_one();
            }
            if let Some(cursor) = &event.cursor {
                let mut cursors = self.cursors.lock().unwrap();
                cursors.push(serde_json::to_value(cursor).unwrap());
                if cursors.len() == 3 {
                    self.resumed_bound_cursor.notify_one();
                }
            }
            true
        })
    }
    fn observe_run(&self, _: &str, _: Option<&str>, observation: HarnessRunObservation) {
        self.observations.lock().unwrap().push(observation);
    }
    fn record_usage<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a str>,
        _: crate::llm_runner_consumer::BrocaUsage,
    ) -> SubscriptionFuture<'a> {
        Box::pin(async {})
    }
    fn ingest_canonical<'a>(&'a self, event: CanonicalEvent) -> SubscriptionFuture<'a> {
        Box::pin(async move {
            self.events.lock().unwrap().push(event);
        })
    }
}

#[test]
fn broca_contract_0811_worker_refusal_reopens_live_then_resumes_bound_cursor() {
    let legacy = include_bytes!(
        "../../../../../test-vectors/broca-llm-runner-0811-v1/before/subscribe.0.json"
    );
    let bound = include_bytes!(
        "../../../../../test-vectors/broca-llm-runner-0811-v1/after/subscribe.0.json"
    );
    let next = include_bytes!(
        "../../../../../test-vectors/broca-llm-runner-0811-v1/after/subscribe.1.json"
    );
    let refusals: Vec<_> = crate::llm_runner_consumer::broca_contract_0811_tests::CAPTURES
        .iter()
        .filter(|(path, _)| path.contains("/session.subscribe."))
        .collect();
    assert_eq!(refusals.len(), 4);
    for (name, refusal) in refusals {
        let script = |frames, end| StreamScript {
            frames,
            frames_per_tick: 1,
            end,
        };
        let daemon = FakeSubcDaemon::start(
            "broca-0811-worker-reset",
            vec![
                script(vec![legacy.to_vec()], StreamEndStep::StreamEnd),
                script(vec![], StreamEndStep::ModuleError(refusal.to_vec())),
                script(vec![bound.to_vec()], StreamEndStep::StreamEnd),
                script(vec![next.to_vec()], StreamEndStep::StreamEnd),
            ],
        );
        let head = json!({
            "history_version":1,
            "incarnation":"00000000-0000-4000-8000-0000000003e8",
            "head":{"wal_seq":0,"sub_index":0,"incarnation":"00000000-0000-4000-8000-0000000003e8","digest":"reset-head"},
            "last_run_state":{"run_id":"sample-run","state":"completed","reason":"completed"}
        });
        daemon.set_session_head(head.clone());
        daemon.set_prompt_status(
            json!({"run_id":"sample-run","state":"completed","reason":"completed"}),
            json!({"state":"completed"}),
        );
        let worker = Arc::new(Worker::default());
        let queued_at_status = Arc::new(Mutex::new(Vec::new()));
        // The two connections can reach the daemon in either order. Force status to
        // overtake the recovery attach even though the hub already queued the subscribe.
        daemon.hold_subscribe_until_status(3, {
            let worker = worker.clone();
            let queued_at_status = queued_at_status.clone();
            move || {
                queued_at_status
                    .lock()
                    .unwrap()
                    .push(worker.subscriptions_queued.load(Ordering::Acquire));
            }
        });
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let hub = SubscriptionHub::new(daemon.connection_file.clone());
            hub.ensure_task_lifecycle_subscription("sample", worker.clone());
            tokio::time::timeout(
                Duration::from_secs(15),
                worker.resumed_bound_cursor.notified(),
            )
            .await
            .unwrap_or_else(|_| {
                panic!("{name}: the worker must recover its expired cursor and resume again")
            });
            hub.stop_subscription_and_wait("sample").await;
            assert!(worker
                .observations
                .lock()
                .unwrap()
                .contains(&HarnessRunObservation::Completed));
            assert!(worker
                .events
                .lock()
                .unwrap()
                .contains(&CanonicalEvent::SessionStatus {
                    session_id: "sample".into(),
                    status: CanonicalStatus::Idle,
                }));
        });
        let legacy: Value = serde_json::from_slice(legacy).unwrap();
        let bound: Value = serde_json::from_slice(bound).unwrap();
        assert_eq!(
            daemon.subscribe_froms(),
            vec![
                json!("live"),
                legacy["cursor"].clone(),
                head["head"].clone(),
                bound["cursor"].clone()
            ]
        );
        assert_eq!(
            *queued_at_status.lock().unwrap(),
            [3],
            "{name}: status must be read once, after queueing the recovery subscribe"
        );
        assert_eq!(
            daemon.state.lock().unwrap().status_subscribe_counts,
            [2],
            "{name}: the fake daemon must handle status before attaching the recovery stream"
        );
        assert_eq!(
            daemon.state.lock().unwrap().head_subscribe_counts,
            [2],
            "{name}: the fake daemon must serve the head before attaching its recovery stream"
        );
    }
}

fn sample_cursor(wal_seq: u64) -> Value {
    json!({"wal_seq":wal_seq,"sub_index":0,"incarnation":"00000000-0000-4000-8000-0000000003e8","digest":"sample-digest"})
}

fn sample_control(wal_seq: u64, unit: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"kind":"control","cursor":sample_cursor(wal_seq),"unit":unit}))
        .unwrap()
}

fn terminal_recovery_daemon(label: &str, head: Value) -> FakeSubcDaemon {
    let daemon = FakeSubcDaemon::start(
        label,
        vec![
            StreamScript {
                frames: vec![sample_control(1, json!({"type":"run_started","run_id":"sample-run"}))],
                frames_per_tick: 1,
                end: StreamEndStep::StreamEnd,
            },
            StreamScript {
                frames: vec![],
                frames_per_tick: 1,
                end: StreamEndStep::ModuleError(
                    include_bytes!(
                        "../../../../../test-vectors/broca-llm-runner-0811-v1/core-before/session.subscribe.cursor_expired.error.json"
                    )
                    .to_vec(),
                ),
            },
        ],
    );
    daemon.set_session_head(head);
    daemon.set_prompt_status(
        json!({"run_id":"sample-run","state":"completed","reason":"completed"}),
        json!({"state":"completed"}),
    );
    daemon.state.lock().unwrap().replay_controls = Some(vec![sample_control(
        2,
        json!({"type":"run_finished","run_id":"sample-run","reason":"completed"}),
    )]);
    daemon.hold_subscribe_until_status(3, || {});
    daemon
}

fn drive_terminal_recovery(daemon: &FakeSubcDaemon) -> Arc<Worker> {
    let worker = Arc::new(Worker::default());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let hub = SubscriptionHub::new(daemon.connection_file.clone());
        hub.ensure_task_lifecycle_subscription("sample", worker.clone());
        tokio::time::timeout(Duration::from_secs(15), worker.terminal_replayed.notified())
            .await
            .expect("the terminal control must arrive on the recovery stream, without polling");
        hub.stop_subscription_and_wait("sample").await;
    });
    worker
}

#[test]
fn worker_reset_replays_a_run_that_ends_between_head_and_attach() {
    let mut head_cursor = sample_cursor(1);
    head_cursor["opaque"] = json!({"runner-owned":"position"});
    let head = json!({
        "history_version":1,
        "incarnation":"00000000-0000-4000-8000-0000000003e8",
        "head":head_cursor,
        "last_run_state":{"run_id":"sample-run","state":"active"}
    });
    let daemon = terminal_recovery_daemon("worker-reset-terminal-after-head", head.clone());
    let agent_runner: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/template-datetime-v1/role-describe-opencode2.json"
    ))
    .unwrap();
    daemon.set_describe_result(agent_runner);

    let worker = drive_terminal_recovery(&daemon);

    assert_eq!(worker.terminal_replays.load(Ordering::Acquire), 1);
    assert_eq!(
        daemon.subscribe_froms(),
        vec![json!("live"), sample_cursor(1), head["head"].clone()]
    );
    assert_eq!(daemon.state.lock().unwrap().head_subscribe_counts, [2]);
    assert_eq!(daemon.state.lock().unwrap().status_subscribe_counts, [2]);
}

#[test]
fn worker_reset_without_declared_head_support_keeps_live_path() {
    let daemon = terminal_recovery_daemon(
        "worker-reset-head-unadvertised",
        json!({
            "history_version":1,
            "incarnation":"00000000-0000-4000-8000-0000000003e8",
            "head":sample_cursor(1),
            "last_run_state":{"run_id":"sample-run","state":"active"}
        }),
    );
    let mut description = FakeSubcDaemon::role_describe_fixture();
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|capability| capability != "transcript_reads");
    daemon.set_describe_result(description);
    let status_read = Arc::new(Notify::new());
    daemon.hold_subscribe_until_status(3, {
        let status_read = status_read.clone();
        move || status_read.notify_one()
    });
    let worker = Arc::new(Worker::default());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let hub = SubscriptionHub::new(daemon.connection_file.clone());
        hub.ensure_task_lifecycle_subscription("sample", worker);
        tokio::time::timeout(Duration::from_secs(15), status_read.notified())
            .await
            .expect("the legacy path must still read status after queueing live");
        tokio::time::timeout(Duration::from_secs(15), async {
            while daemon.subscribe_froms().len() < 3 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the legacy live subscription must attach");
        hub.stop_subscription_and_wait("sample").await;
    });
    assert_eq!(
        daemon.subscribe_froms()[..3],
        [json!("live"), sample_cursor(1), json!("live")]
    );
    assert!(daemon
        .state
        .lock()
        .unwrap()
        .head_subscribe_counts
        .is_empty());
    assert_eq!(daemon.state.lock().unwrap().status_subscribe_counts, [2]);
}

#[test]
fn worker_reset_without_a_head_subscribes_from_start() {
    let legacy = include_bytes!(
        "../../../../../test-vectors/broca-llm-runner-0811-v1/before/subscribe.0.json"
    );
    let bound = include_bytes!(
        "../../../../../test-vectors/broca-llm-runner-0811-v1/after/subscribe.0.json"
    );
    let next = include_bytes!(
        "../../../../../test-vectors/broca-llm-runner-0811-v1/after/subscribe.1.json"
    );
    let refusal = include_bytes!(
        "../../../../../test-vectors/broca-llm-runner-0811-v1/core-before/session.subscribe.cursor_expired.error.json"
    );
    let script = |frames, end| StreamScript {
        frames,
        frames_per_tick: 1,
        end,
    };
    let daemon = FakeSubcDaemon::start(
        "worker-reset-empty-head",
        vec![
            script(vec![legacy.to_vec()], StreamEndStep::StreamEnd),
            script(vec![], StreamEndStep::ModuleError(refusal.to_vec())),
            script(vec![bound.to_vec()], StreamEndStep::StreamEnd),
            script(vec![next.to_vec()], StreamEndStep::StreamEnd),
        ],
    );
    daemon.set_session_head(json!({
        "history_version":0,
        "incarnation":"00000000-0000-4000-8000-0000000003e8",
        "head":null,
        "last_run_state":null
    }));
    daemon.set_prompt_status(json!({"state":"idle"}), json!({"state":"idle"}));
    daemon.hold_subscribe_until_status(3, || {});
    let worker = Arc::new(Worker::default());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let hub = SubscriptionHub::new(daemon.connection_file.clone());
        hub.ensure_task_lifecycle_subscription("sample", worker.clone());
        tokio::time::timeout(
            Duration::from_secs(15),
            worker.resumed_bound_cursor.notified(),
        )
        .await
        .expect("the empty session must attach from start and resume");
        hub.stop_subscription_and_wait("sample").await;
    });
    let legacy: Value = serde_json::from_slice(legacy).unwrap();
    let bound: Value = serde_json::from_slice(bound).unwrap();
    assert_eq!(
        daemon.subscribe_froms(),
        vec![
            json!("live"),
            legacy["cursor"].clone(),
            json!("start"),
            bound["cursor"].clone()
        ]
    );
    assert_eq!(daemon.state.lock().unwrap().head_subscribe_counts, [2]);
    assert_eq!(daemon.state.lock().unwrap().status_subscribe_counts, [2]);
}
