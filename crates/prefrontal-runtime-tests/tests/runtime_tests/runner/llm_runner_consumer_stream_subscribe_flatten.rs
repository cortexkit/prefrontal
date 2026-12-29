use crate::broca_subscribe_flatten_samples::SAMPLES;
use crate::llm_runner_consumer::{parse_subscription_event, LlmRunnerStreamCursor};
use crate::llm_runner_consumer::{
    LlmRunnerConsumer, LlmRunnerSubscribeFrom, ResumableSubscription,
};
use crate::runtime_tests::runner::llm_runner_consumer_stream::{
    control_frame, project_root, FakeSubcDaemon, StreamEndStep, StreamScript,
};
use prefrontal_core::manager::canonical::CanonicalEvent;
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[test]
fn subscribe_flatten_raw_live_and_start_transport_preserve_every_byte() {
    for (name, bytes) in SAMPLES {
        let daemon = FakeSubcDaemon::start(
            &format!("subscribe-flatten-raw-{name}"),
            vec![StreamScript {
                frames: vec![bytes.to_vec()],
                frames_per_tick: 1,
                end: StreamEndStep::StreamEnd,
            }],
        );
        daemon.state.lock().unwrap().replay_controls = Some(vec![bytes.to_vec()]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
                .await
                .unwrap();
            for from in [LlmRunnerSubscribeFrom::Live, LlmRunnerSubscribeFrom::Start] {
                let subscription = consumer
                    .subscribe(project_root(), name, from)
                    .await
                    .unwrap();
                let mut stream = ResumableSubscription::new(subscription);
                let received = tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(received.as_slice(), *bytes, "{name}");
                stream.observe(&received);
                let parsed = parse_subscription_event(name, &received, false).unwrap();
                assert!(parsed.display.is_none(), "{name}");
                assert!(parsed.display_flush, "{name}");
            }
        });
        assert_eq!(
            daemon.subscribe_froms(),
            vec![json!("live"), json!("start")],
            "{name}"
        );
    }
}

#[test]
fn subscribe_flatten_cursor_resume_after_close_preserves_every_byte() {
    for (name, bytes) in SAMPLES {
        // A separate prefix establishes a real processed cursor before replaying
        // the unchanged captured frame at cursor 3.
        let prefix = control_frame(2, json!({"type":"step_started"}));
        let daemon = FakeSubcDaemon::start(
            &format!("subscribe-flatten-resume-{name}"),
            vec![StreamScript {
                frames: vec![prefix],
                frames_per_tick: 1,
                end: StreamEndStep::StreamEnd,
            }],
        );
        daemon.state.lock().unwrap().replay_controls = Some(vec![bytes.to_vec()]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
                .await
                .unwrap();
            let subscription = consumer
                .subscribe(project_root(), name, LlmRunnerSubscribeFrom::Live)
                .await
                .unwrap();
            let mut stream = ResumableSubscription::new(subscription);
            let prefix = tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                .await
                .unwrap()
                .unwrap();
            stream.observe(&prefix);
            assert!(
                tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                    .await
                    .unwrap()
                    .is_none()
            );
            stream
                .resume_after_close(&consumer, project_root(), name)
                .await
                .unwrap();
            let received = tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(received.as_slice(), *bytes, "{name}");
            stream.observe(&received);
            assert_eq!(
                parse_subscription_event(name, &received, false)
                    .unwrap()
                    .cursor,
                Some(LlmRunnerStreamCursor {
                    wal_seq: 3,
                    sub_index: 0,
                    incarnation: None,
                    digest: None,
                })
            );
        });
        assert_eq!(
            daemon.subscribe_froms(),
            vec![json!("live"), json!({"wal_seq":2,"sub_index":0})],
            "{name}"
        );
    }
}

#[derive(Default)]
struct RecordingHubConsumer {
    end_cursor: Option<(u64, u32)>,
    fail_after_first: std::sync::atomic::AtomicBool,
    tool_changes: std::sync::atomic::AtomicUsize,
    cursors: Mutex<Vec<(u64, u32)>>,
    events: Mutex<Vec<CanonicalEvent>>,
    display: std::sync::atomic::AtomicUsize,
    flushes: std::sync::atomic::AtomicUsize,
    usage: std::sync::atomic::AtomicUsize,
    reattachments: std::sync::atomic::AtomicUsize,
    retiring: Option<RetiringSubscription>,
}

struct RetiringSubscription {
    entered: tokio::sync::Notify,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    disconnected: tokio::sync::Notify,
}

impl crate::subscription_hub::SubscriptionConsumer for RecordingHubConsumer {
    fn observe_control(
        &self,
        _: &str,
        _: Option<&std::path::Path>,
        event: &crate::llm_runner_consumer::LlmRunnerSubscriptionEvent,
    ) {
        if event.tool_changed.is_some() {
            self.tool_changes.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn subscription_context(
        &self,
        _: &str,
    ) -> crate::subscription_hub::SubscriptionEligibility<
        crate::subscription_hub::SubscriptionContext,
    > {
        use crate::subscription_hub::{SubscriptionContext, SubscriptionEligibility};
        if let Some(retiring) = &self.retiring {
            retiring.entered.notify_one();
            retiring
                .release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            return SubscriptionEligibility::Ineligible;
        }
        if self.cursors.lock().unwrap().len() == 1
            && self.fail_after_first.swap(false, Ordering::SeqCst)
        {
            return SubscriptionEligibility::Unknown("task temporarily unreadable".into());
        }
        if self
            .cursors
            .lock()
            .unwrap()
            .contains(&self.end_cursor.unwrap_or((3, 0)))
        {
            SubscriptionEligibility::Ineligible
        } else {
            SubscriptionEligibility::Ready(SubscriptionContext {
                project_root: project_root().into(),
                abort_initiated: false,
            })
        }
    }

    fn consume_display(&self, _: &str, _: crate::llm_runner_consumer::LlmRunnerDisplayEvent) {
        self.display.fetch_add(1, Ordering::SeqCst);
    }

    fn flush_display(&self, _: &str) {
        self.flushes.fetch_add(1, Ordering::SeqCst);
    }

    fn reconcile_run<'a>(
        &'a self,
        _: &'a str,
        event: &'a crate::llm_runner_consumer::LlmRunnerSubscriptionEvent,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
        Box::pin(async move {
            let cursor = event.cursor.as_ref().unwrap();
            self.cursors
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
        Box::pin(async move {
            self.usage.fetch_add(1, Ordering::SeqCst);
        })
    }

    fn ingest_canonical<'a>(
        &'a self,
        event: CanonicalEvent,
    ) -> crate::subscription_hub::SubscriptionFuture<'a> {
        Box::pin(async move {
            self.events.lock().unwrap().push(event);
        })
    }

    fn reattach_display(&self, _: &str) {
        self.reattachments.fetch_add(1, Ordering::SeqCst);
    }

    fn subscription_disconnected(&self, _: &str) {
        if let Some(retiring) = &self.retiring {
            retiring.disconnected.notify_one();
        }
    }
}

#[test]
fn broca_media_raw_live_start_and_cursor_resume_preserve_every_frame() {
    use crate::broca_media_samples as samples;
    for (name, _) in samples::SAMPLES
        .iter()
        .filter(|(name, _)| name.contains("subscribe-"))
    {
        let frames: Vec<_> = samples::frames()
            .filter(|(file, _)| file == name)
            .map(|(_, bytes)| bytes.to_vec())
            .collect();
        let first_control = frames
            .iter()
            .position(|bytes| serde_json::from_slice::<Value>(bytes).unwrap()["kind"] == "control")
            .unwrap();
        let daemon = FakeSubcDaemon::start(
            &format!("media-raw-{name}"),
            vec![
                StreamScript {
                    frames: frames.clone(),
                    frames_per_tick: frames.len(),
                    end: StreamEndStep::StreamEnd,
                },
                StreamScript {
                    frames: frames.clone(),
                    frames_per_tick: frames.len(),
                    end: StreamEndStep::StreamEnd,
                },
                StreamScript {
                    frames: frames[..=first_control].to_vec(),
                    frames_per_tick: frames.len(),
                    end: StreamEndStep::StreamEnd,
                },
            ],
        );
        daemon.state.lock().unwrap().replay_controls = Some(frames.clone());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
                .await
                .unwrap();
            for from in [LlmRunnerSubscribeFrom::Live, LlmRunnerSubscribeFrom::Start] {
                let subscription = consumer
                    .subscribe(project_root(), name, from)
                    .await
                    .unwrap();
                let mut stream = ResumableSubscription::new(subscription);
                for expected in &frames {
                    let received =
                        tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                            .await
                            .unwrap()
                            .unwrap();
                    assert_eq!(&received, expected, "{name}");
                    stream.observe(&received);
                    parse_subscription_event(name, &received, false).unwrap();
                }
                assert!(
                    tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            let subscription = consumer
                .subscribe(project_root(), name, LlmRunnerSubscribeFrom::Live)
                .await
                .unwrap();
            let mut stream = ResumableSubscription::new(subscription);
            for expected in &frames[..=first_control] {
                let received = tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(&received, expected);
                stream.observe(&received);
            }
            assert!(
                tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                    .await
                    .unwrap()
                    .is_none()
            );
            daemon.state.lock().unwrap().replay_controls =
                Some(frames[first_control + 1..].to_vec());
            stream
                .resume_after_close(&consumer, project_root(), name)
                .await
                .unwrap();
            // Cursor replay replays durable controls; the capture's final display
            // reset has no cursor and was already checked by Live and Start above.
            for expected in frames[first_control + 1..].iter().filter(|bytes| {
                serde_json::from_slice::<Value>(bytes).unwrap()["kind"] == "control"
            }) {
                let received = tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                    .await
                    .unwrap()
                    .unwrap_or_else(|| {
                        panic!(
                            "{name}: resume ended before {}; subscriptions: {:?}",
                            String::from_utf8_lossy(expected),
                            daemon.subscribe_froms()
                        )
                    });
                assert_eq!(&received, expected);
                stream.observe(&received);
            }
        });
        let cursor =
            serde_json::from_slice::<Value>(&frames[first_control]).unwrap()["cursor"].clone();
        assert_eq!(
            daemon.subscribe_froms(),
            vec![json!("live"), json!("start"), json!("live"), cursor]
        );
    }
}

#[test]
fn broca_media_subscription_hub_ingests_all_live_and_replay_controls() {
    use crate::broca_media_samples as samples;
    for (name, _) in samples::SAMPLES
        .iter()
        .filter(|(name, _)| name.contains("subscribe-"))
    {
        let frames: Vec<_> = samples::frames()
            .filter(|(file, _)| file == name)
            .map(|(_, bytes)| bytes.to_vec())
            .collect();
        let cursors: Vec<_> = frames
            .iter()
            .filter_map(|bytes| {
                let value: Value = serde_json::from_slice(bytes).unwrap();
                Some((
                    value["cursor"]["wal_seq"].as_u64()?,
                    u32::try_from(value["cursor"]["sub_index"].as_u64()?).unwrap(),
                ))
            })
            .collect();
        let resets = frames
            .iter()
            .filter(|bytes| {
                serde_json::from_slice::<Value>(bytes).unwrap()["event"]["type"] == "display_reset"
            })
            .count();
        let daemon = FakeSubcDaemon::start(
            &format!("media-hub-{name}"),
            vec![StreamScript {
                frames: frames.clone(),
                frames_per_tick: frames.len(),
                end: StreamEndStep::StreamEnd,
            }],
        );
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let consumer = Arc::new(RecordingHubConsumer {
                end_cursor: cursors.last().copied(),
                ..Default::default()
            });
            let hub = crate::subscription_hub::SubscriptionHub::new(daemon.connection_file.clone());
            hub.ensure_task_lifecycle_subscription(name, consumer.clone());
            tokio::time::timeout(Duration::from_secs(10), async {
                while hub.active_subscriptions() != 0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the hub must consume the complete captured stream");
            assert_eq!(*consumer.cursors.lock().unwrap(), cursors, "{name}");
            assert!(!consumer.events.lock().unwrap().is_empty());
            assert_eq!(consumer.display.load(Ordering::SeqCst), resets);
            assert_eq!(consumer.usage.load(Ordering::SeqCst), 0);
            assert!(consumer.flushes.load(Ordering::SeqCst) > 0);
        });
    }
}

#[test]
fn worker_subscription_retries_the_unreadable_middle_control() {
    let daemon = FakeSubcDaemon::start(
        "worker-control-retry",
        vec![StreamScript {
            frames: vec![
                control_frame(12, json!({"type":"step_started"})),
                include_bytes!(
                    "../../../../../test-vectors/broca-tool-changed-1121/tool_changed.frame.json"
                )
                .to_vec(),
                control_frame(14, json!({"type":"step_started"})),
            ],
            frames_per_tick: 3,
            end: StreamEndStep::StreamEnd,
        }],
    );
    let consumer = Arc::new(RecordingHubConsumer {
        end_cursor: Some((14, 0)),
        fail_after_first: true.into(),
        ..Default::default()
    });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let hub = crate::subscription_hub::SubscriptionHub::new(daemon.connection_file.clone());
        hub.ensure_task_lifecycle_subscription("worker", consumer.clone());
        tokio::time::timeout(Duration::from_secs(5), async {
            while hub.active_subscriptions() != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    });
    assert_eq!(
        *consumer.cursors.lock().unwrap(),
        [(12, 0), (13, 1), (14, 0)]
    );
    assert_eq!(consumer.tool_changes.load(Ordering::SeqCst), 1);
}

#[test]
fn worker_subscription_exit_leaves_its_replacement_registered() {
    let daemon = FakeSubcDaemon::start(
        "worker-subscription-replacement",
        vec![StreamScript {
            frames: vec![control_frame(12, json!({"type":"step_started"}))],
            frames_per_tick: 1,
            end: StreamEndStep::StreamEnd,
        }],
    );
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let hub = crate::subscription_hub::SubscriptionHub::new(daemon.connection_file.clone());
        let (release, rx) = std::sync::mpsc::channel();
        let old = Arc::new(RecordingHubConsumer {
            retiring: Some(RetiringSubscription {
                entered: tokio::sync::Notify::new(),
                release: Mutex::new(rx),
                disconnected: tokio::sync::Notify::new(),
            }),
            ..Default::default()
        });
        let retiring = old.retiring.as_ref().unwrap();
        hub.ensure_task_lifecycle_subscription("worker", old.clone());
        tokio::time::timeout(Duration::from_secs(5), retiring.entered.notified())
            .await
            .unwrap();
        hub.stop_subscription("worker");
        let replacement = Arc::new(RecordingHubConsumer::default());
        hub.ensure_task_lifecycle_subscription("worker", replacement.clone());
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), retiring.disconnected.notified())
            .await
            .unwrap();
        assert!(hub.has_task_lifecycle_subscription("worker"));
        hub.ensure_task_lifecycle_subscription("worker", Arc::new(RecordingHubConsumer::default()));
        tokio::time::timeout(Duration::from_secs(5), async {
            while replacement.cursors.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        hub.stop_subscription("worker");
    });
}

#[test]
fn subscribe_flatten_hub_ingests_all_captures_live_and_after_cursor_replay() {
    for (name, bytes) in SAMPLES {
        for replay in [false, true] {
            let initial = if replay {
                control_frame(2, json!({"type":"step_started"}))
            } else {
                bytes.to_vec()
            };
            let daemon = FakeSubcDaemon::start(
                &format!("subscribe-flatten-hub-{name}-{replay}"),
                vec![StreamScript {
                    frames: vec![initial],
                    frames_per_tick: 1,
                    end: StreamEndStep::StreamEnd,
                }],
            );
            daemon.state.lock().unwrap().replay_controls = Some(vec![bytes.to_vec()]);
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let consumer = Arc::new(RecordingHubConsumer::default());
                let hub = crate::subscription_hub::SubscriptionHub::new(daemon.connection_file.clone());
                hub.ensure_task_lifecycle_subscription(name, consumer.clone());
                tokio::time::timeout(Duration::from_secs(10), async {
                    while hub.active_subscriptions() != 0 {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }).await.expect("the hub must ingest the captured assistant message");
                assert_eq!(*consumer.cursors.lock().unwrap(), if replay { vec![(2, 0), (3, 0)] } else { vec![(3, 0)] }, "{name}, replay={replay}");
                let events = consumer.events.lock().unwrap();
                assert_eq!(events.len(), if replay { 2 } else { 1 }, "{name}");
                assert!(events.iter().all(|event| matches!(event, CanonicalEvent::SessionActivity { session_id } if session_id.as_str() == *name)), "{name}");
                assert_eq!(consumer.display.load(Ordering::SeqCst), 0, "{name}");
                assert_eq!(consumer.flushes.load(Ordering::SeqCst), 1, "{name}");
                assert_eq!(consumer.usage.load(Ordering::SeqCst), 0, "{name}");
                assert_eq!(consumer.reattachments.load(Ordering::SeqCst), usize::from(replay), "{name}");
            });
            let expected_froms = if replay {
                vec![json!("live"), json!({"wal_seq":2,"sub_index":0})]
            } else {
                vec![json!("live")]
            };
            assert_eq!(daemon.subscribe_froms(), expected_froms, "{name}");
        }
    }
}
