use super::*;
use crate::llm_runner_consumer::DrainedSubscription;
use cortexkit_role_llm_runner::subscribe::SubscribeEvent;
use serde_json::json;
use tokio::sync::{mpsc, oneshot, Notify};

struct Head {
    cursor: std::sync::Mutex<Option<Value>>,
    opens: mpsc::UnboundedSender<(Option<Value>, mpsc::UnboundedSender<Vec<u8>>)>,
    received: Notify,
    calls: AtomicU64,
}

impl HeadSubscriptionStream for Head {
    fn set_eligible(&self, _: bool) {}
    fn flush(&self, _: bool) -> Result<(), String> {
        Ok(())
    }
    fn flush_after(&self) -> Option<Duration> {
        None
    }
    fn cursor(&self) -> Result<Option<Value>, String> {
        Ok(self.cursor.lock().unwrap().clone())
    }
    fn forget_cursor(&self) -> Result<(), String> {
        self.cursor.lock().unwrap().take();
        Ok(())
    }
    fn read_access_refused(&self) {}
    fn read_access_succeeded(&self) {}

    fn open(
        &self,
        cursor: Option<Value>,
    ) -> Pin<Box<dyn Future<Output = Result<DrainedSubscription, ErrorBody>> + Send + '_>> {
        Box::pin(async move {
            let (send, recv) = mpsc::unbounded_channel();
            self.opens.send((cursor, send)).unwrap();
            if self.calls.fetch_add(1, Ordering::SeqCst) == 1 {
                return Err(ErrorBody::new(
                    "cursor_expired",
                    "runner restored its store",
                ));
            }
            Ok(DrainedSubscription::from_test_channel_with_close(
                recv,
                Ok(()),
            ))
        })
    }

    fn ingest(
        &self,
        _: SubscribeEvent,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(async {
            self.received.notify_one();
            Ok(())
        })
    }
}

impl SubscriptionConsumer for Head {
    fn head_stream(&self) -> Option<&dyn HeadSubscriptionStream> {
        Some(self)
    }
    fn subscription_context(&self, _: &str) -> SubscriptionEligibility<SubscriptionContext> {
        SubscriptionEligibility::Ready(SubscriptionContext {
            project_root: PathBuf::new(),
            abort_initiated: false,
        })
    }
    fn consume_display(&self, _: &str, _: LlmRunnerDisplayEvent) {}
    fn flush_display(&self, _: &str) {}
    fn reconcile_run<'a>(
        &'a self,
        _: &'a str,
        _: &'a LlmRunnerSubscriptionEvent,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
        unreachable!()
    }
    fn observe_run(&self, _: &str, _: Option<&str>, _: HarnessRunObservation) {
        unreachable!()
    }
    fn record_usage<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a str>,
        _: BrocaUsage,
    ) -> SubscriptionFuture<'a> {
        unreachable!()
    }
    fn ingest_canonical(&self, _: CanonicalEvent) -> SubscriptionFuture<'_> {
        unreachable!()
    }
    fn reattach_display(&self, _: &str) {}
}

#[test]
fn runner_head_read_access_returns_to_live_baseline_after_session_replacement() {
    let hub = SubscriptionHub::new(PathBuf::new());
    let live = [["head", "broca", "broca", "live-session", "/project"]];
    let baseline_access =
        hub.runner_head_read_access("head", "broca", "broca", "live-session", "/project");
    baseline_access.refused();
    let baseline = hub.head_read_access.lock().unwrap().len();

    for generation in 0..128 {
        let session = format!("replaced-{generation}");
        let access = hub.runner_head_read_access("head", "broca", "broca", &session, "/project");
        hub.retain_runner_head_read_access(live);
        assert_eq!(hub.head_read_access.lock().unwrap().len(), baseline + 1);
        drop(access);
        hub.retain_runner_head_read_access(live);
        assert_eq!(hub.head_read_access.lock().unwrap().len(), baseline);
    }

    drop(baseline_access);
    hub.retain_runner_head_read_access(live);
    assert!(hub
        .runner_head_read_access("head", "broca", "broca", "live-session", "/project")
        .episode());
}

#[tokio::test]
async fn runner_reopens_only_after_primary_ready_and_resets_a_cursor_refused_at_open() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let path = PathBuf::from("runner-reopen-test-connection");
        let primary = connection::Registration::new(path.clone());
        let (end, closed) = oneshot::channel();
        primary.ready(
            0,
            connection::closed(async {
                let _ = closed.await;
            }),
        );
        let (opens, mut attempts) = mpsc::unbounded_channel();
        let retained = Some(json!({"failed_on_replacement": 1}));
        let head = Arc::new(Head {
            cursor: std::sync::Mutex::new(retained.clone()),
            opens,
            received: Notify::new(),
            calls: AtomicU64::new(0),
        });
        let hub = SubscriptionHub::new(path);
        hub.ensure_task_lifecycle_subscription("head", head.clone());
        let (cursor, old) = attempts.recv().await.unwrap();
        assert_eq!(cursor, retained);
        end.send(()).unwrap();
        old.closed().await;
        assert!(
            attempts.try_recv().is_err(),
            "the subscription must not reopen in the gap"
        );

        primary.ready(1, connection::closed(std::future::pending()));
        assert_eq!(
            attempts.recv().await.unwrap().0,
            retained,
            "try the saved cursor once"
        );
        let (cursor, replacement) = attempts.recv().await.unwrap();
        assert_eq!(
            cursor, None,
            "the head must install a fresh watch before its baseline read"
        );
        let mut control: Value = serde_json::from_slice(include_bytes!(
            "../../../../test-vectors/broca-llm-runner-0811-v1/after/subscribe.1.json"
        ))
        .unwrap();
        control["seq"] = json!(1);
        replacement
            .send(serde_json::to_vec(&control).unwrap())
            .unwrap();
        head.received.notified().await;
        assert_eq!(hub.active_subscriptions(), 1);
        assert!(attempts.try_recv().is_err());
        hub.stop_subscription_and_wait("head").await;
    })
    .await
    .unwrap();
}
