use super::runtime_behavior_tests::{prepare_spec_aggregator_attempt, seed_spec_merge_shape};
use crate::clock::now_ms;
use crate::manager_runtime::{tests::runtime, ManagerRuntime};
use crate::test_support::runner::ScriptedBroca;
use prefrontal_base::bus::broca_run_events::{worker_session_ref, RunEventKind, RunEventNotice};
use prefrontal_campaign::campaign::CampaignService;
use prefrontal_campaign::consult::service_items::consult_attempt_session_bind;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::{
    AttemptTrigger, FenceOutcome, LlmAttemptRecord, LlmAttemptState, ProbeDisposition,
};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{advance, Instant};

const RUN: &str = "watched-run";

struct WatchFixture {
    rt: Arc<ManagerRuntime>,
    attempt: LlmAttemptRecord,
    wall_start: i64,
    start: Instant,
    status_calls: Arc<AtomicUsize>,
    completed: Arc<AtomicBool>,
}

impl WatchFixture {
    fn new(id: &str) -> Self {
        Self::with_spend_pause(id, None)
    }

    fn with_spend_pause(id: &str, pause: Option<&'static str>) -> Self {
        let rt = runtime();
        // Drive only attempts that the store reports due, at the injected clock,
        // rather than running the background kick loop on the real wall clock.
        rt.campaign.consult.use_manual_drives_for_test();
        let wall_start = now_ms();
        seed_spec_merge_shape(&rt, id, wall_start);
        let attempt = prepare_spec_aggregator_attempt(&rt, id, wall_start, wall_start);
        rt.store
            .record_attempt_broca_receipt(
                &attempt.attempt_id,
                &attempt.send_id,
                &json!({"state":"active","run_id":RUN}).to_string(),
                None,
            )
            .unwrap();
        let FenceOutcome::Applied(attempt) = rt
            .store
            .transition_llm_attempt(
                &attempt.attempt_id,
                AttemptTrigger::SendAcknowledged,
                wall_start,
            )
            .unwrap()
        else {
            panic!("expected a sent attempt");
        };
        let status_calls = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicBool::new(false));
        let broca = ScriptedBroca::new(Arc::new({
            let status_calls = status_calls.clone();
            let completed = completed.clone();
            move |_, request| {
                let status_calls = status_calls.clone();
                let completed = completed.clone();
                Box::pin(async move {
                    assert_eq!(request["params"]["run_id"], RUN);
                    match request["method"].as_str().unwrap() {
                        "run.status" => {
                            status_calls.fetch_add(1, Ordering::SeqCst);
                            if completed.load(Ordering::SeqCst) {
                                Ok(json!({"state":"completed"}))
                            } else if let Some(reason @ ("spend_check" | "spending_unsettled")) =
                                pause
                            {
                                let deadline = (reason == "spending_unsettled").then_some(30_123);
                                Ok(json!({"state":"paused", "reason":reason,
                                    "awaits":{"party":"runner", "reason":reason, "since_ms":123, "deadline_ms":deadline}}))
                            } else if let Some(pause) = pause {
                                Ok(json!({"state":"paused", "pause_reason":pause}))
                            } else {
                                Ok(json!({"state":"active"}))
                            }
                        }
                        "run.result" => Ok(json!({"run_id":RUN,"state":"completed"})),
                        method => {
                            panic!("unexpected call while watching a consult attempt: {method}")
                        }
                    }
                })
            }
        }));
        *broca.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1"}]});
        *rt.campaign.consult_probe_script.lock().unwrap() = None;
        rt.work.set_llm_runner_consumer_for_test(broca.consumer());
        rt.core_ctx.broca_run_events.attached();
        let fixture = Self {
            rt,
            attempt,
            wall_start,
            start: Instant::now(),
            status_calls,
            completed,
        };
        fixture.publish(RunEventKind::Started, 1);
        fixture
    }

    fn publish(&self, kind: RunEventKind, seq: u64) {
        let consult = self
            .rt
            .store
            .get_consult(&self.attempt.consult_id)
            .unwrap()
            .unwrap();
        let root = consult_attempt_session_bind(&self.attempt, &consult.caller_directory);
        assert!(self.rt.core_ctx.broca_run_events.apply(&RunEventNotice {
            kind,
            run_id: RUN.into(),
            session_ref: worker_session_ref(
                &CampaignService::consult_worker_placement(&self.attempt),
                &root,
                &self.attempt.session_id
            ),
            epoch: "feed-epoch".into(),
            seq,
            event_key: format!("watch-event-{seq}"),
        }));
    }

    async fn drive_due(&self) {
        let now = self.wall_start + self.start.elapsed().as_millis() as i64;
        let due = self
            .rt
            .store
            .list_due_attempts(&self.attempt.consult_id, now, 1)
            .unwrap();
        if let Some(attempt) = due.first() {
            self.rt
                .campaign
                .drive_due_consult_attempt(self.rt.owned_campaign_ports(), attempt, now)
                .await;
        }
    }

    fn status_calls(&self) -> usize {
        self.status_calls.load(Ordering::SeqCst)
    }

    fn row(&self) -> LlmAttemptRecord {
        self.rt
            .store
            .get_llm_attempt(&self.attempt.attempt_id)
            .unwrap()
            .unwrap()
    }
}

async fn tick(secs: u64) {
    tokio::task::yield_now().await;
    advance(Duration::from_secs(secs)).await;
    tokio::task::yield_now().await;
}

#[tokio::test(start_paused = true)]
async fn consult_run_watch_wakes_a_runner_wait_on_end_before_the_backstop() {
    consult_run_watch_spending_pause("ct-watch-spend-pause", "spend_limit").await;
}

#[tokio::test(start_paused = true)]
async fn spending_wait_keeps_the_consult_seat_on_its_paused_run_until_it_resumes() {
    for reason in ["spend_check", "spending_unsettled"] {
        consult_run_watch_spending_pause("ct-watch-spend-check", reason).await;
    }
}

async fn consult_run_watch_spending_pause(id: &str, reason: &'static str) {
    let f = WatchFixture::with_spend_pause(id, Some(reason));
    f.drive_due().await;
    assert_eq!(f.status_calls(), 1);
    assert_eq!(f.row().state, LlmAttemptState::Sent);
    assert_eq!(f.row().next_action_at, f.wall_start + 120_000);

    tick(10).await;
    f.drive_due().await;
    assert_eq!(f.status_calls(), 1);
    f.completed.store(true, Ordering::SeqCst);
    f.publish(RunEventKind::Ended, 2);
    tick(0).await;
    f.drive_due().await;
    assert_eq!(f.status_calls(), 2);
    assert_eq!(f.row().state, LlmAttemptState::Canceling);
}

#[tokio::test(start_paused = true)]
async fn consult_run_watch_leaves_the_attached_status_deadline_to_the_store() {
    let f = WatchFixture::new("ct-watch-backstop");
    let hub = &f.rt.core_ctx.broca_run_events;
    f.drive_due().await;
    assert_eq!(f.status_calls(), 1);
    let writes = f.rt.store.writer_access_call_count();
    let deadline = f.wall_start + 120_000;
    assert_eq!(f.row().next_action_at, deadline);

    for polls in 1..=3 {
        tick(30).await;
        f.drive_due().await;
        assert_eq!(hub.health()["attached_polls"], polls);
        assert_eq!(f.rt.store.writer_access_call_count(), writes);
        assert_eq!(f.status_calls(), 1);
        assert_eq!(f.row().next_action_at, deadline);
    }
    tick(29).await;
    f.drive_due().await;
    assert_eq!(f.status_calls(), 1);

    tick(1).await;
    f.drive_due().await;
    assert_eq!(f.status_calls(), 2);
    assert_eq!(f.rt.store.writer_access_call_count(), writes + 1);
    assert_eq!(f.row().next_action_at, deadline + 120_000);
    assert_eq!(
        hub.health()["waiters"],
        1,
        "the backstop must not duplicate the watch"
    );

    f.completed.store(true, Ordering::SeqCst);
    f.publish(RunEventKind::Ended, 2);
    tick(0).await;
    f.drive_due().await;
    assert_eq!(
        f.status_calls(),
        3,
        "the end must not wait for the next deadline"
    );
    assert_eq!(f.row().state, LlmAttemptState::Canceling);
    assert_eq!(hub.health()["waiters"], 0);
}

#[tokio::test(start_paused = true)]
async fn consult_run_watch_releases_its_claim_after_a_silent_settlement() {
    let f = WatchFixture::new("ct-watch-silent-settlement");
    let hub = &f.rt.core_ctx.broca_run_events;
    f.drive_due().await;
    let key = format!("consult-attempt:{}", f.attempt.attempt_id);
    assert!(hub.claim_watch(&key).is_none());

    f.completed.store(true, Ordering::SeqCst);
    for _ in 0..4 {
        tick(30).await;
    }
    f.drive_due().await;
    assert_eq!(f.status_calls(), 2);
    // A completed run with no reply enters cancel grace. Settle that row as
    // recovery would after confirming the outcome, without publishing an end.
    let settled =
        f.rt.store
            .settle_canceling(
                &f.attempt.attempt_id,
                ProbeDisposition::ConfirmedTerminal,
                f.wall_start + 120_000,
            )
            .unwrap();
    assert_eq!(settled.state, LlmAttemptState::Failed);

    let writes = f.rt.store.writer_access_call_count();
    tick(30).await;
    assert_eq!(f.rt.store.writer_access_call_count(), writes);
    assert_eq!(hub.health()["waiters"], 0);
    assert!(hub.claim_watch(&key).is_some());
}

#[tokio::test(start_paused = true)]
async fn consult_run_watch_polls_while_detached_and_reconciles_on_reattach() {
    let f = WatchFixture::new("ct-watch-reconcile");
    let hub = &f.rt.core_ctx.broca_run_events;
    f.drive_due().await;
    hub.detached("test transport disconnected");
    tick(59).await;
    f.drive_due().await;
    assert_eq!(f.status_calls(), 1);
    tick(1).await;
    f.drive_due().await;
    assert_eq!(
        f.status_calls(),
        2,
        "detached fallback probes before the old deadline"
    );
    assert_eq!(hub.health()["waiters"], 0);
    assert_eq!(f.row().next_action_at, f.wall_start + 61_000);

    hub.attached();
    tick(1).await;
    f.drive_due().await;
    assert_eq!(hub.health()["waiters"], 1);
    hub.detached("test transport disconnected again");
    hub.attached();
    tick(0).await;
    f.drive_due().await;
    assert_eq!(
        f.status_calls(),
        4,
        "reattach asks for immediate reconciliation"
    );
    assert_eq!(hub.health()["waiters"], 1);

    f.completed.store(true, Ordering::SeqCst);
    f.publish(RunEventKind::Ended, 2);
    tick(0).await;
    f.drive_due().await;
    assert_eq!(f.status_calls(), 5);
    assert_eq!(f.row().state, LlmAttemptState::Canceling);
    assert_eq!(hub.health()["waiters"], 0);
}
