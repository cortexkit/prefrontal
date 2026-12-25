use crate::broca_held_calls_status_samples::{frames, SAMPLES};
use crate::llm_runner_consumer::parse_subscription_event;
use crate::llm_runner_consumer::{
    LlmRunnerConsumer, LlmRunnerSubscribeFrom, ResumableSubscription,
};
use crate::runtime_tests::runner::llm_runner_consumer_stream::{
    project_root, FakeSubcDaemon, StreamEndStep, StreamScript,
};
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::canonical::CanonicalEvent;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[test]
fn held_calls_status_raw_live_and_start_transport_preserve_every_frame() {
    for (name, bytes) in SAMPLES {
        let expected = frames(bytes).map(<[u8]>::to_vec).collect::<Vec<_>>();
        let daemon = FakeSubcDaemon::start(
            &format!("held-status-raw-{name}").replace('/', "-"),
            vec![StreamScript {
                frames: expected.clone(),
                frames_per_tick: 1,
                end: StreamEndStep::StreamEnd,
            }],
        );
        daemon.state.lock().unwrap().replay_controls = Some(expected.clone());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
                .await
                .unwrap();
            let from = if name.contains("-live") {
                LlmRunnerSubscribeFrom::Live
            } else {
                LlmRunnerSubscribeFrom::Start
            };
            let subscription = consumer
                .subscribe(project_root(), name, from)
                .await
                .unwrap();
            let mut stream = ResumableSubscription::new(subscription);
            for bytes in &expected {
                let received = tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(&received, bytes, "{name}");
                stream.observe(&received);
                parse_subscription_event(name, &received, false).unwrap();
            }
        });
        assert_eq!(
            daemon.subscribe_froms(),
            vec![if name.contains("-live") {
                json!("live")
            } else {
                json!("start")
            }],
            "{name}"
        );
    }
}

#[test]
fn held_calls_status_eventless_cursor_resumes_without_repeating_the_wait() {
    for (name, bytes) in SAMPLES.iter().filter(|(name, _)| {
        name.starts_with("after/") && name.contains("settled-replay") && !name.contains("ordinary")
    }) {
        let all = frames(bytes).map(<[u8]>::to_vec).collect::<Vec<_>>();
        let status_index = all
            .iter()
            .position(|bytes| {
                let frame: serde_json::Value = serde_json::from_slice(bytes).unwrap();
                frame["unit"]["type"] == "status"
            })
            .unwrap();
        let daemon = FakeSubcDaemon::start(
            &format!("held-status-resume-{name}").replace('/', "-"),
            vec![StreamScript {
                frames: all[..=status_index].to_vec(),
                frames_per_tick: 1,
                end: StreamEndStep::StreamEnd,
            }],
        );
        daemon.state.lock().unwrap().replay_controls = Some(all.clone());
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
            for _ in 0..=status_index {
                let received = tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                    .await
                    .unwrap()
                    .unwrap();
                stream.observe(&received);
            }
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
            for expected in &all[status_index + 1..] {
                let received = tokio::time::timeout(Duration::from_secs(5), stream.events().recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(&received, expected, "{name}");
                stream.observe(&received);
                parse_subscription_event(name, &received, false).unwrap();
            }
        });
        assert_eq!(
            daemon.subscribe_froms(),
            vec![json!("live"), json!({"wal_seq":7,"sub_index":0})],
            "{name}"
        );
    }
}

struct HeldStatusHubConsumer {
    expected_controls: usize,
    controls: Mutex<Vec<crate::llm_runner_consumer::LlmRunnerSubscriptionEvent>>,
    observations: Mutex<Vec<HarnessRunObservation>>,
    events: Mutex<Vec<CanonicalEvent>>,
}

impl crate::subscription_hub::SubscriptionConsumer for HeldStatusHubConsumer {
    fn subscription_context(
        &self,
        _: &str,
    ) -> crate::subscription_hub::SubscriptionEligibility<
        crate::subscription_hub::SubscriptionContext,
    > {
        use crate::subscription_hub::{SubscriptionContext, SubscriptionEligibility};
        if self.controls.lock().unwrap().len() == self.expected_controls {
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
    fn reconcile_run<'a>(
        &'a self,
        _: &'a str,
        event: &'a crate::llm_runner_consumer::LlmRunnerSubscriptionEvent,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
        Box::pin(async move {
            self.controls.lock().unwrap().push(event.clone());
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
    ) -> crate::subscription_hub::SubscriptionFuture<'a> {
        Box::pin(async {})
    }
    fn ingest_canonical<'a>(
        &'a self,
        event: CanonicalEvent,
    ) -> crate::subscription_hub::SubscriptionFuture<'a> {
        Box::pin(async move {
            self.events.lock().unwrap().push(event);
        })
    }
    fn reattach_display(&self, _: &str) {}
}

#[test]
fn held_calls_status_hub_reconciles_every_live_and_replayed_control() {
    for (name, bytes) in SAMPLES {
        let all = frames(bytes).map(<[u8]>::to_vec).collect::<Vec<_>>();
        let controls = all
            .iter()
            .filter(|bytes| serde_json::from_slice::<Value>(bytes).unwrap()["kind"] == "control")
            .count();
        let replay = name.contains("-replay");
        let daemon = FakeSubcDaemon::start(
            &format!("held-status-hub-{name}").replace('/', "-"),
            vec![StreamScript {
                frames: if replay {
                    vec![all[0].clone()]
                } else {
                    all.clone()
                },
                frames_per_tick: 1,
                end: StreamEndStep::StreamEnd,
            }],
        );
        daemon.state.lock().unwrap().replay_controls = Some(all);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let consumer = Arc::new(HeldStatusHubConsumer {
                expected_controls: controls,
                controls: Mutex::new(Vec::new()),
                observations: Mutex::new(Vec::new()),
                events: Mutex::new(Vec::new()),
            });
            let hub = crate::subscription_hub::SubscriptionHub::new(daemon.connection_file.clone());
            hub.ensure_task_lifecycle_subscription(name, consumer.clone());
            tokio::time::timeout(Duration::from_secs(10), async {
                while hub.active_subscriptions() != 0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("all captured controls must be reconciled");
            let seen = consumer.controls.lock().unwrap();
            assert_eq!(seen.len(), controls, "{name}");
            let statuses = seen
                .iter()
                .filter(|event| event.status_changed)
                .collect::<Vec<_>>();
            let after_held = name.starts_with("after/") && !name.contains("ordinary");
            assert_eq!(
                statuses.len(),
                if after_held {
                    if name.contains("settled") {
                        2
                    } else {
                        1
                    }
                } else {
                    0
                },
                "{name}"
            );
            for status in statuses {
                assert_eq!(
                    status.run_observation,
                    Some(HarnessRunObservation::Active),
                    "{name}"
                );
                assert!(status.run_outcome.is_none(), "{name}");
            }
            let observations = consumer.observations.lock().unwrap();
            if name.starts_with("after/") {
                assert!(
                    !observations.contains(&HarnessRunObservation::Paused),
                    "{name}"
                );
            }
            assert_eq!(
                observations
                    .iter()
                    .filter(|observation| **observation == HarnessRunObservation::Completed)
                    .count(),
                usize::from(name.contains("settled")),
                "{name}"
            );
            assert!(
                !consumer
                    .events
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|event| matches!(event, CanonicalEvent::SessionError { .. })),
                "{name}"
            );
        });
        assert_eq!(
            daemon.subscribe_froms(),
            if replay {
                vec![json!("live"), json!({"wal_seq":1,"sub_index":0})]
            } else {
                vec![json!("live")]
            },
            "{name}"
        );
    }
}
