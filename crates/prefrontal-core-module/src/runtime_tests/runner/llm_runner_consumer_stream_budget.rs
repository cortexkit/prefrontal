use crate::llm_runner_consumer::stream::BROCA_STREAM_BACKLOG_BYTES;
use crate::llm_runner_consumer::{parse_subscription_event, LlmRunnerStreamCursor};
use crate::llm_runner_consumer::{
    LlmRunnerConsumer, LlmRunnerSubscribeFrom, ResumableSubscription,
};
use crate::runtime_tests::runner::llm_runner_consumer_stream::{
    control_frame, frame_is_run_finished, project_root, FakeSubcDaemon, StreamEndStep, StreamScript,
};
use prefrontal_core::manager::canonical::CanonicalEvent;
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn controls() -> Vec<Vec<u8>> {
    controls_with_padding(BROCA_STREAM_BACKLOG_BYTES as usize / 8)
}

fn controls_with_padding(padding: usize) -> Vec<Vec<u8>> {
    (0..24)
        .map(|index| {
            let mut frame: Value = serde_json::from_slice(&control_frame(
                index / 2 + 1,
                if index == 23 {
                    json!({"type": "run_finished", "reason": "stop"})
                } else {
                    json!({"type": "step_started"})
                },
            ))
            .unwrap();
            frame["cursor"]["sub_index"] = json!(index % 2);
            if padding > 0 {
                frame["padding"] = json!("x".repeat(padding));
            }
            serde_json::to_vec(&frame).unwrap()
        })
        .collect()
}

fn cursor(bytes: &[u8]) -> (u64, u32) {
    let frame: Value = serde_json::from_slice(bytes).unwrap();
    (
        frame["cursor"]["wal_seq"].as_u64().unwrap(),
        frame["cursor"]["sub_index"].as_u64().unwrap() as u32,
    )
}

#[test]
fn text_with_state_control_units_survive_live_and_attach_replay() {
    let units = [
        json!({"type":"assistant_message", "message":{"role":"assistant", "content":[
            {"type":"text_with_state", "text":"answer", "provider_state":{"format":"gemini", "data":"opaque-provider-state"}}
        ]}}),
        json!({"type":"assistant_message", "message":{"role":"assistant", "content":[
            {"type":"text", "text":"answer"}
        ]}}),
    ];
    let frames: Vec<_> = units
        .iter()
        .enumerate()
        .map(|(i, unit)| control_frame(i as u64 + 1, unit.clone()))
        .collect();
    let daemon = FakeSubcDaemon::start(
        "text-with-state-replay",
        vec![StreamScript {
            frames: frames.clone(),
            frames_per_tick: 1,
            end: StreamEndStep::StreamEnd,
        }],
    );
    daemon.state.lock().unwrap().replay_controls = Some(frames);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        for from in [
            LlmRunnerSubscribeFrom::Live,
            LlmRunnerSubscribeFrom::Start,
            LlmRunnerSubscribeFrom::After(LlmRunnerStreamCursor {
                wal_seq: 0,
                sub_index: 0,
                incarnation: None,
                digest: None,
            }),
        ] {
            let subscription = consumer
                .subscribe(project_root(), "text-with-state", from)
                .await
                .unwrap();
            let mut stream = ResumableSubscription::new(subscription);
            for expected in &units {
                let bytes = tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                    .await
                    .unwrap()
                    .unwrap();
                stream.observe(&bytes);
                let frame: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(&frame["unit"], expected);
                let parsed = parse_subscription_event("text-with-state", &bytes, false).unwrap();
                assert!(parsed.display.is_none());
                assert!(parsed.display_flush);
                assert!(matches!(
                    &parsed.events[..],
                    [CanonicalEvent::SessionActivity { .. }]
                ));
            }
        }
    });
    assert_eq!(
        daemon.subscribe_froms(),
        vec![
            json!("live"),
            json!("start"),
            json!({"wal_seq":0,"sub_index":0})
        ]
    );
}

async fn wait_for_overflow(stream: &crate::llm_runner_consumer::DrainedSubscription) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !stream.overflowed() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("a stopped consumer must saturate the byte backlog");
}

async fn take_prefix(stream: &mut ResumableSubscription) -> Vec<(u64, u32)> {
    let mut seen = Vec::new();
    while let Some(bytes) = stream.events().recv().await {
        stream.observe(&bytes);
        seen.push(cursor(&bytes));
    }
    assert!(!seen.is_empty() && seen.len() < 24);
    seen
}

async fn take_to_terminal(
    consumer: &LlmRunnerConsumer,
    stream: &mut ResumableSubscription,
    seen: &mut Vec<(u64, u32)>,
) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match stream.events().recv().await {
                Some(bytes) => {
                    stream.observe(&bytes);
                    seen.push(cursor(&bytes));
                    if frame_is_run_finished(&bytes) {
                        break;
                    }
                }
                None => {
                    stream
                        .resume_after_close(consumer, project_root(), "budget")
                        .await
                        .unwrap();
                }
            }
        }
    })
    .await
    .expect("replay must reach the terminal control");
}

#[test]
fn ordered_controls_replay_the_saturated_prefix_once_including_sub_indices() {
    let log = controls();
    let daemon = FakeSubcDaemon::start(
        "budget-order",
        vec![StreamScript {
            frames: log.clone(),
            frames_per_tick: 1,
            end: StreamEndStep::StreamEnd,
        }],
    );
    daemon.state.lock().unwrap().replay_controls = Some(log);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        let subscription = consumer
            .subscribe(project_root(), "budget", LlmRunnerSubscribeFrom::Live)
            .await
            .unwrap();
        wait_for_overflow(&subscription).await;
        let mut stream = ResumableSubscription::new(subscription);
        let mut seen = take_prefix(&mut stream).await;
        let prefix_end = *seen.last().unwrap();
        stream
            .resume_after_close(&consumer, project_root(), "budget")
            .await
            .unwrap();
        take_to_terminal(&consumer, &mut stream, &mut seen).await;
        assert_eq!(
            seen,
            (0..24)
                .map(|i| (i / 2 + 1, (i % 2) as u32))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            daemon.subscribe_froms()[1],
            json!({"wal_seq": prefix_end.0, "sub_index": prefix_end.1})
        );
    });
    assert_eq!(daemon.egress_overflows(), 0);
}

#[test]
fn reconnect_after_overflow_then_connection_loss_preserves_every_control() {
    let log = controls();
    let daemon = FakeSubcDaemon::start(
        "budget-reconnect",
        vec![StreamScript {
            frames: log.clone(),
            frames_per_tick: 1,
            end: StreamEndStep::StreamEnd,
        }],
    );
    daemon.state.lock().unwrap().replay_controls = Some(log.clone());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        let subscription = consumer
            .subscribe(project_root(), "budget", LlmRunnerSubscribeFrom::Live)
            .await
            .unwrap();
        wait_for_overflow(&subscription).await;
        let mut stream = ResumableSubscription::new(subscription);
        let mut seen = take_prefix(&mut stream).await;
        let prefix_len = seen.len();
        daemon
            .state
            .lock()
            .unwrap()
            .scripts
            .push_back(StreamScript {
                frames: log[prefix_len..prefix_len + 2].to_vec(),
                frames_per_tick: 1,
                end: StreamEndStep::DropConnection,
            });
        stream
            .resume_after_close(&consumer, project_root(), "budget")
            .await
            .unwrap();
        take_to_terminal(&consumer, &mut stream, &mut seen).await;
        assert_eq!(
            seen,
            (0..24)
                .map(|i| (i / 2 + 1, (i % 2) as u32))
                .collect::<Vec<_>>()
        );
        assert!(
            daemon.subscribe_froms().len() >= 3,
            "overflow recovery must also survive the subsequent connection loss"
        );
        let last_before_disconnect = cursor(&log[prefix_len + 1]);
        assert_eq!(
            daemon.subscribe_froms()[2],
            json!({"wal_seq": last_before_disconnect.0, "sub_index": last_before_disconnect.1})
        );
    });
    assert_eq!(daemon.egress_overflows(), 0);
}

struct SlowHubConsumer {
    gate: Arc<(Mutex<bool>, std::sync::Condvar)>,
    seen: Mutex<Vec<(u64, u32)>>,
    gaps: std::sync::atomic::AtomicUsize,
}

impl crate::subscription_hub::SubscriptionConsumer for SlowHubConsumer {
    fn subscription_context(
        &self,
        _: &str,
    ) -> crate::subscription_hub::SubscriptionEligibility<
        crate::subscription_hub::SubscriptionContext,
    > {
        use crate::subscription_hub::{SubscriptionContext, SubscriptionEligibility};
        if self.seen.lock().unwrap().len() == 24 {
            SubscriptionEligibility::Ineligible
        } else {
            SubscriptionEligibility::Ready(SubscriptionContext {
                project_root: project_root().into(),
                abort_initiated: false,
            })
        }
    }

    fn consume_display(&self, _: &str, _: crate::llm_runner_consumer::LlmRunnerDisplayEvent) {
        let (lock, condition) = &*self.gate;
        let released = lock.lock().unwrap();
        // Bound the test's blocking stand-in for synchronous consumer work even if its
        // driving task panics. The daemon and stream runtime must keep progressing.
        let _ = condition
            .wait_timeout_while(released, Duration::from_secs(10), |ready| !*ready)
            .unwrap();
    }

    fn flush_display(&self, _: &str) {}

    fn reconcile_run<'a>(
        &'a self,
        _: &'a str,
        event: &'a crate::llm_runner_consumer::LlmRunnerSubscriptionEvent,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
        Box::pin(async move {
            let cursor = event.cursor.as_ref().unwrap();
            self.seen
                .lock()
                .unwrap()
                .push((cursor.wal_seq, cursor.sub_index));
            true
        })
    }

    fn observe_run(
        &self,
        _: &str,
        _: Option<&str>,
        _: prefrontal_core::harness::HarnessRunObservation,
    ) {
    }

    fn record_usage<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a str>,
        _: crate::llm_runner_consumer::BrocaUsage,
    ) -> crate::subscription_hub::SubscriptionFuture<'a> {
        Box::pin(async {})
    }

    fn ingest_canonical<'a>(
        &'a self,
        _: prefrontal_core::manager::canonical::CanonicalEvent,
    ) -> crate::subscription_hub::SubscriptionFuture<'a> {
        Box::pin(async {})
    }

    fn reattach_display(&self, _: &str) {
        self.gaps.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn slow_subscription_consumer_marks_display_gap_and_replays_before_first_control() {
    // Display frames must overflow the blocked consumer before it can process
    // a control. The controls themselves only need to exercise cursor replay.
    let log = controls_with_padding(0);
    let display = serde_json::to_vec(&json!({
        "kind": "display", "event": {"type": "text_delta", "message_id": "msg", "delta": "x".repeat(BROCA_STREAM_BACKLOG_BYTES as usize / 8)}
    })).unwrap();
    let mut frames = vec![display; 24];
    frames.extend(log.clone());
    let daemon = FakeSubcDaemon::start(
        "budget-hub",
        vec![StreamScript {
            frames,
            frames_per_tick: 1,
            end: StreamEndStep::StreamEnd,
        }],
    );
    daemon.state.lock().unwrap().replay_controls = Some(log);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let consumer = Arc::new(SlowHubConsumer {
            gate: Arc::clone(&gate),
            seen: Mutex::new(Vec::new()),
            gaps: std::sync::atomic::AtomicUsize::new(0),
        });
        let hub = crate::subscription_hub::SubscriptionHub::new(daemon.connection_file.clone());
        hub.ensure_task_lifecycle_subscription("budget", consumer.clone());
        let cancelled =
            tokio::time::timeout(Duration::from_secs(5), daemon.subscription_cancelled()).await;
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        cancelled.expect("a slow consumer must close only its saturated subscription");
        tokio::time::timeout(Duration::from_secs(10), async {
            while hub.active_subscriptions() != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the lifecycle consumer must reach all replayed controls");
        assert_eq!(
            *consumer.seen.lock().unwrap(),
            (0..24)
                .map(|i| (i / 2 + 1, (i % 2) as u32))
                .collect::<Vec<_>>()
        );
        let froms = daemon.subscribe_froms();
        assert_eq!(
            consumer.gaps.load(Ordering::SeqCst),
            froms.len() - 1,
            "each reattachment must explicitly reset live-only display continuity"
        );
        assert_eq!(
            &froms[..2],
            &[json!("live"), json!("start")],
            "overflow with no processed cursor must not reattach live"
        );
    });
    assert_eq!(daemon.egress_overflows(), 0);
}
