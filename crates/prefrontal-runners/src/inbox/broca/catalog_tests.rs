//! Worker deliveries held for a withdrawn model catalog, from the scheduler
//! through the adapter to real store transactions. The runner is scripted with
//! the published refusal shapes and panics on any call the script leaves out.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
    withdraw::WithdrawRequest,
};
use prefrontal_core_store::inbox::worker_catalog::{
    WorkerCatalogHold, WorkerCatalogProof, WorkerCatalogState,
};
use prefrontal_core_store::inbox::{
    InboxContext, InboxTemplate, REFUSAL_RETRY_MS, UNCONFIRMED_BOUND_MS,
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use rusqlite::Connection;

use super::*;
use crate::inbox::follow_up::FollowUpLauncher;
use crate::inbox::recovery::recover_on_boot;
use crate::inbox::render::EmptyTemplateCatalog;
use crate::inbox::runner_head::catalog_snapshot;
use crate::inbox::scheduler::{FamilyReadiness, InboxScheduler, Readiness, TargetKind};
use crate::llm_runner_consumer::catalog_policy::{
    CatalogContinuationTexts, CatalogHold, CatalogHoldState, CatalogTrust, CatalogTrustReader,
};

const TASK: &str = "worker";
const SESSION: &str = "worker-session";
const OTHER: &str = "other-worker";
const START: i64 = 1_000_000;
/// The worker's task state before a follow-up launch.
const ENDED: &str = r#"{"turns":3}"#;

type SendAnswer = Result<LlmRunnerSendReply, LlmRunnerConsumerError>;
type StatusAnswer = Result<Option<LlmRunnerSendFollow>, LlmRunnerConsumerError>;

fn wire_examples() -> Value {
    serde_json::from_str(include_str!(
        "../../../test-vectors/runner-catalog-withdrawn.json"
    ))
    .unwrap()
}

fn reply(value: Value) -> LlmRunnerSendReply {
    serde_json::from_value(value).unwrap()
}

fn refused() -> SendAnswer {
    let error = wire_examples()["refused_sends"][0].clone();
    Err(LlmRunnerConsumerError::Module {
        method: OP_SESSION_SEND.into(),
        code: error["code"].as_str().unwrap().into(),
        message: error["name"].as_str().unwrap().into(),
        detail: Some(error["detail"].clone()),
    })
}

fn not_delivered() -> LlmRunnerSendReply {
    reply(wire_examples()["runs"][0]["send_status"].clone())
}

fn queued() -> LlmRunnerSendReply {
    reply(json!({"state":"pending","submission_id":"sub-31","run_id":"run-31"}))
}

fn turn(run: &str) -> LlmRunnerSendReply {
    reply(json!({"state":"active","run_id":run,"delivered":{"as":"turn","ref":run}}))
}

fn lost() -> SendAnswer {
    Err(LlmRunnerConsumerError::Message("connection lost".into()))
}

fn status(reply: LlmRunnerSendReply) -> StatusAnswer {
    Ok(Some(LlmRunnerSendFollow::Reply(reply)))
}

fn no_record() -> StatusAnswer {
    Ok(Some(LlmRunnerSendFollow::UnknownSend))
}

#[derive(Default)]
struct Runner {
    sends: Mutex<Vec<(String, Value)>>,
    answers: Mutex<VecDeque<SendAnswer>>,
    statuses: Mutex<VecDeque<StatusAnswer>>,
    /// Answer `unknown_send` once the scripted statuses run out.
    forgets: std::sync::atomic::AtomicBool,
    /// The read used without a trust reader, which may repeat the send.
    legacy_follows: Mutex<VecDeque<LlmRunnerSendFollow>>,
}

impl Runner {
    fn answer(&self, answer: SendAnswer) {
        self.answers.lock().unwrap().push_back(answer);
    }

    fn status(&self, answer: StatusAnswer) {
        self.statuses.lock().unwrap().push_back(answer);
    }

    fn sent(&self) -> Vec<Value> {
        let sends = self.sends.lock().unwrap();
        sends.iter().map(|(_, request)| request.clone()).collect()
    }

    fn send_ids(&self) -> Vec<String> {
        self.sent()
            .iter()
            .map(|request| request["send_id"].as_str().unwrap().to_owned())
            .collect()
    }
}

#[async_trait]
impl BrocaWire for Runner {
    fn request(
        &self,
        _: &str,
        _: &str,
        send_id: &str,
        prompt: &str,
        _: SendDelivery,
    ) -> Result<Value, String> {
        Ok(json!({"send_id":send_id,"prompt":prompt,"delivery":"steer"}))
    }

    fn capabilities(&self) -> Value {
        json!({"steer":true,"delivery_order":true})
    }

    async fn send(&self, task: &str, request: &Value) -> SendAnswer {
        self.sends
            .lock()
            .unwrap()
            .push((task.to_owned(), request.clone()));
        self.answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected session.send")
    }

    async fn follow(
        &self,
        _: &str,
        _: &Value,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        Ok(self
            .legacy_follows
            .lock()
            .unwrap()
            .pop_front()
            .expect("a follow that can repeat the send"))
    }

    async fn read_status(&self, _: &str, session: &str, _: &Value, _: bool) -> StatusAnswer {
        assert_eq!(session, SESSION);
        let next = self.statuses.lock().unwrap().pop_front();
        next.unwrap_or_else(|| {
            if self.forgets.load(Ordering::Relaxed) {
                no_record()
            } else {
                Ok(None)
            }
        })
    }
}

struct Trust {
    reads: AtomicUsize,
    answer: Mutex<CatalogTrust>,
}

impl CatalogTrustReader for Trust {
    fn read(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>> {
        Box::pin(async {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.answer.lock().unwrap().clone()
        })
    }

    fn is_missing(&self) -> bool {
        *self.answer.lock().unwrap() == CatalogTrust::Absent
    }
}

struct Busy;

impl InboxObserver for Busy {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        None
    }
}

struct AllReady;

impl FamilyReadiness for AllReady {
    fn readiness(&self, _: &prefrontal_core_store::inbox::InboxItem, _: i64) -> Readiness {
        Readiness::Ready
    }
}

struct Rig {
    dir: ScratchDir,
    db: Connection,
    store: Arc<AlfonsoCoreStore>,
    runner: Arc<Runner>,
    adapter: Arc<BrocaWorkerAdapter>,
    policy: Option<Arc<CatalogPolicy>>,
    trust: Arc<Trust>,
    clock: Arc<AtomicI64>,
}

fn open(dir: &ScratchDir) -> Arc<AlfonsoCoreStore> {
    Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "worker-catalog",
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    )
}

impl Rig {
    /// A worker in a running turn.
    fn running() -> Self {
        Self::new("running")
    }

    /// A worker whose last run completed, which its parent may resume.
    fn completed() -> Self {
        Self::new("completed")
    }

    fn new(state: &str) -> Self {
        let dir = ScratchDir::new("worker-catalog");
        let store = open(&dir);
        let db = Connection::open(dir.join("store.sqlite")).unwrap();
        for (task, session, state, scope) in [
            (TASK, SESSION, state, "a"),
            (OTHER, "other-session", "running", "b"),
        ] {
            db.execute(
                "INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,substrate,
                    task_state,status_snapshot,recovery_state,session_id,started_at,completed_at,
                    progress_json,row_version,time_created,time_updated)
                 VALUES(?1,'parent','/test','broca',?3,?3,CASE ?3 WHEN 'running' THEN 'live' ELSE 'terminal' END,
                    ?2,100,CASE ?3 WHEN 'running' THEN NULL ELSE 500 END,?4,4,1,1)",
                rusqlite::params![task, session, state, ENDED],
            )
            .unwrap();
            store
                .register_inbox_test_worker_scope(task, &scope.repeat(32), BROCA_ADAPTER, 7)
                .unwrap();
        }
        let trust = Arc::new(Trust {
            reads: AtomicUsize::new(0),
            answer: Mutex::new(CatalogTrust::Unavailable),
        });
        let runner = Arc::new(Runner::default());
        let mut rig = Self {
            adapter: BrocaWorkerAdapter::new(store.clone(), runner.clone()),
            dir,
            db,
            store,
            runner,
            policy: None,
            trust,
            clock: Arc::new(AtomicI64::new(START)),
        };
        rig.compose(true);
        rig
    }

    fn compose(&mut self, enabled: bool) {
        self.adapter = BrocaWorkerAdapter::new(self.store.clone(), self.runner.clone());
        self.policy = enabled.then(|| {
            let clock = self.clock.clone();
            Arc::new(CatalogPolicy::with_clock(
                self.trust.clone(),
                CatalogContinuationTexts::standard(),
                move || clock.load(Ordering::Relaxed),
            ))
        });
        if let Some(policy) = &self.policy {
            self.adapter.set_catalog_policy(policy.clone());
        }
    }

    /// The process ended. Only the store and the runner's records remain.
    fn restart(&mut self, enabled: bool) {
        // The store admits one writer, so the old one closes first. Another
        // store stands in for it until then.
        static CLOSED: std::sync::OnceLock<(ScratchDir, Arc<AlfonsoCoreStore>)> =
            std::sync::OnceLock::new();
        let (_, closed) = CLOSED.get_or_init(|| {
            let dir = ScratchDir::new("worker-catalog-closed");
            let store = open(&dir);
            (dir, store)
        });
        self.store = closed.clone();
        self.compose(false);
        self.store = open(&self.dir);
        self.compose(enabled);
        let report = recover_on_boot(&self.store, self.now()).unwrap();
        self.adapter.recover(&report);
    }

    fn now(&self) -> i64 {
        self.clock.load(Ordering::Relaxed)
    }

    fn at(&self, now: i64) {
        self.clock.store(now, Ordering::Relaxed);
    }

    /// Claim, render and hand over, but do not let the adapter call the runner.
    fn schedule(&self) {
        let now = self.now();
        InboxScheduler::new(
            self.store.clone(),
            self.adapter.observer(Arc::new(Busy)),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(AllReady),
        )
        .with_adapter(TargetKind::Worker, BROCA_ADAPTER, self.adapter.clone())
        .with_head_catalog(self.policy.clone())
        .run_pass(now)
        .unwrap();
        FollowUpLauncher::new(
            self.store.clone(),
            self.runner.clone(),
            self.adapter.clone(),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(AllReady),
        )
        .run_pass(now)
        .unwrap();
    }

    async fn pass(&self) {
        self.schedule();
        self.adapter.tick(self.now()).await.unwrap();
    }

    async fn pass_at(&self, now: i64) {
        self.at(now);
        self.pass().await;
    }

    fn post_to(&self, task: &str, key: &str, expires_at_ms: Option<i64>) -> String {
        let mut notice = Notice::new(
            key,
            Content::text(format!("body of {key}")),
            Attention::Wake,
        );
        notice.expires_at_ms = expires_at_ms.map(|at| at as u64);
        self.store
            .inbox_insert(
                &InboxContext::core("parent_answer_to_worker", Attention::Wake),
                &InboxTarget::Worker(task.into()),
                &notice,
                &[] as &[InboxTemplate],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    fn post(&self, key: &str) -> String {
        self.post_to(TASK, key, None)
    }

    fn state(&self, item: &str) -> ItemState {
        self.store.inbox_get(item).unwrap().unwrap().state
    }

    fn attempt_by_send(&self, send: &str) -> InboxAttempt {
        self.store.inbox_attempt_by_send_id(send).unwrap().unwrap()
    }

    fn hold(&self) -> Option<WorkerCatalogHold> {
        self.store.inbox_worker_catalog_hold(TASK).unwrap()
    }

    fn policy_hold(&self) -> CatalogHold {
        catalog_snapshot(&self.hold().expect("a catalog hold").policy).unwrap()
    }

    fn trust(&self, answer: CatalogTrust) {
        *self.trust.answer.lock().unwrap() = answer;
    }

    /// Move to the hold's next check and let `answer` decide it.
    async fn check(&self, answer: CatalogTrust) {
        self.trust(answer);
        let due = self.policy_hold().next_check_at_ms().unwrap();
        self.pass_at(due).await;
    }

    async fn release(&self) {
        self.check(CatalogTrust::Verified { id: "new".into() })
            .await;
    }

    fn scalar<T: rusqlite::types::FromSql>(&self, sql: &str) -> T {
        self.db.query_row(sql, [], |r| r.get(0)).unwrap()
    }

    /// The fields a refused launch must put back.
    fn task_fields(&self) -> (String, String, String, Option<i64>, i64, Value) {
        self.db
            .query_row(
                "SELECT task_state,status_snapshot,recovery_state,completed_at,started_at,progress_json
                 FROM manager_task WHERE background_task_id='worker'",
                [],
                |r| {
                    let mut progress: Value =
                        serde_json::from_str(&r.get::<_, String>(5)?).unwrap();
                    progress
                        .as_object_mut()
                        .unwrap()
                        .remove("workerInboxCatalog");
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, progress))
                },
            )
            .unwrap()
    }
}

#[tokio::test]
async fn worker_catalog_refusal_waits_for_trust_and_sends_the_same_items_once() {
    for queued_first in [false, true] {
        for crash in [false, true] {
            let mut rig = Rig::running();
            let items = [rig.post("first"), rig.post("second")];
            if queued_first {
                rig.runner.answer(Ok(queued()));
                rig.pass().await;
                assert!(rig.hold().is_none(), "a queued send is not refused yet");
                if crash {
                    rig.restart(true);
                }
                rig.runner.status(status(not_delivered()));
                rig.pass_at(START + FOLLOW_AFTER_SILENCE_MS).await;
            } else {
                rig.runner.answer(refused());
                rig.pass().await;
            }
            let first = rig.runner.send_ids()[0].clone();
            let original = rig.attempt_by_send(&first);
            let proof = rig
                .store
                .inbox_worker_catalog_attempt_proof(&original.attempt_id)
                .unwrap()
                .expect("the attempt keeps its proof");
            assert_eq!(proof.send_id, first);
            assert_eq!(
                matches!(proof.proof, WorkerCatalogProof::Queued { .. }),
                queued_first
            );
            for item in &items {
                assert_eq!(rig.state(item), ItemState::Pending);
            }
            let hold = rig.policy_hold();
            assert_eq!(
                (hold.state(), hold.backoff_step()),
                (CatalogHoldState::Waiting, 0)
            );
            assert_eq!(hold.next_check_at_ms(), Some(rig.now() + 30_000));
            let progress: String = rig
                .scalar("SELECT progress_json FROM manager_task WHERE background_task_id='worker'");
            assert!(!progress.contains("body of"), "the hold copies no message");

            if crash {
                rig.restart(true);
            }
            for early in [1_000, 29_999] {
                rig.pass_at(hold.waiting_since_ms() + early).await;
            }
            assert_eq!(rig.trust.reads.load(Ordering::Relaxed), 0);
            rig.check(CatalogTrust::Withdrawn { id: "old".into() })
                .await;
            assert_eq!(rig.policy_hold().backoff_step(), 1);
            rig.check(CatalogTrust::Verified { id: "old".into() }).await;
            assert_eq!(rig.policy_hold().backoff_step(), 2, "that ID was withdrawn");
            assert_eq!(rig.runner.sent().len(), 1, "a hold sends nothing");

            rig.release().await;
            assert_eq!(rig.policy_hold().state(), CatalogHoldState::Released);
            if crash {
                rig.restart(true);
            }
            rig.runner.answer(refused());
            rig.pass().await;
            let again = rig.policy_hold();
            assert_eq!(again.id, hold.id, "one episode spans both attempts");
            assert_eq!(again.backoff_step(), 1, "new trust restarts the backoff");

            rig.release().await;
            rig.runner.answer(Ok(turn("run-40")));
            rig.pass().await;
            rig.pass_at(rig.now() + 1).await;
            let ids = rig.runner.send_ids();
            assert_eq!(ids.len(), 3);
            assert_eq!(
                ids.iter().collect::<std::collections::HashSet<_>>().len(),
                3
            );
            for item in &items {
                assert_eq!(rig.state(item), ItemState::Landed);
            }
            for request in rig.runner.sent() {
                let prompt = request["prompt"].as_str().unwrap();
                assert!(prompt.find("body of first") < prompt.find("body of second"));
            }
            let unchanged = rig.attempt_by_send(&first);
            assert_eq!(unchanged.wire_request, original.wire_request);
            assert_eq!(
                rig.store
                    .inbox_worker_catalog_attempt_proof(&original.attempt_id)
                    .unwrap(),
                Some(proof)
            );
            assert!(rig.hold().is_none(), "delivery ends the hold");
            let episode = rig
                .store
                .inbox_worker_catalog_episode(TASK)
                .unwrap()
                .unwrap();
            let episode = catalog_snapshot(&episode.policy).unwrap();
            assert_eq!(episode.state(), CatalogHoldState::Episode);
            assert_eq!(episode.backoff_step(), 1, "the started turn keeps its step");
            assert_eq!(
                episode.active_send().unwrap().run_id.as_deref(),
                Some("run-40")
            );
        }
    }
}

#[tokio::test]
async fn worker_catalog_answer_about_the_older_send_leaves_the_newer_one_alone() {
    let rig = Rig::running();
    let item = rig.post("message");
    rig.runner.answer(refused());
    rig.pass().await;
    let first = rig.attempt_by_send(&rig.runner.send_ids()[0]);
    rig.release().await;
    rig.schedule();
    let hold = rig.hold().unwrap();
    let second = hold.claimed_attempt_id.clone().unwrap();

    // Late answers for the refused send, while its successor is on its way.
    rig.store
        .inbox_receipt(&first.attempt_id, &ReceiptOutcome::Landed, rig.now())
        .unwrap();
    rig.adapter
        .catalog_reply(&first, &turn("run-9"), rig.now())
        .unwrap();
    rig.adapter
        .catalog_send_error(&first, &refused().unwrap_err(), false)
        .unwrap();
    assert_eq!(rig.hold(), Some(hold));
    let row = rig.store.inbox_get(&item).unwrap().unwrap();
    assert_eq!(row.state, ItemState::InFlight);
    assert_eq!(row.attempt_id.as_deref(), Some(second.as_str()));
}

#[tokio::test]
async fn worker_catalog_no_record_repeats_the_same_request() {
    // The late original may land before the repeat or after it.
    for repeat_lands in [false, true] {
        for restart in [false, true] {
            let mut rig = Rig::running();
            let item = rig.post("message");
            rig.runner.answer(lost());
            rig.pass().await;
            if restart {
                rig.restart(true);
            }
            rig.runner.status(no_record());
            rig.runner.answer(if repeat_lands {
                Ok(turn("run-1"))
            } else {
                lost()
            });
            rig.pass_at(START + FOLLOW_AFTER_SILENCE_MS).await;
            if !repeat_lands {
                assert_eq!(rig.state(&item), ItemState::InFlight);
                rig.runner.status(status(turn("run-1")));
                rig.pass_at(rig.now() + FOLLOW_AFTER_SILENCE_MS).await;
            }
            assert_eq!(rig.state(&item), ItemState::Landed);
            let sent = rig.runner.sent();
            assert_eq!(sent.len(), 2);
            assert_eq!(sent[0], sent[1], "the recorded request, under its own ID");
            assert_eq!(rig.scalar::<i64>("SELECT count(*) FROM inbox_attempt"), 1);
            assert!(rig.hold().is_none());
            assert_eq!(
                rig.trust.reads.load(Ordering::Relaxed),
                0,
                "a lost call alone does not consult trust"
            );
        }
    }
}

#[tokio::test]
async fn worker_catalog_repeat_refused_keeps_the_first_call_open_under_its_id() {
    for original_lands in [false, true] {
        let mut rig = Rig::running();
        let item = rig.post("message");
        rig.runner.answer(lost());
        rig.pass().await;
        rig.runner.status(no_record());
        rig.runner.answer(refused());
        rig.pass_at(START + FOLLOW_AFTER_SILENCE_MS).await;
        let send = rig.runner.send_ids()[0].clone();
        let attempt = rig.attempt_by_send(&send);
        assert_eq!(attempt.phase, AttemptPhase::Sending);
        assert_eq!(
            rig.store
                .inbox_worker_catalog_attempt_proof(&attempt.attempt_id)
                .unwrap(),
            None,
            "the refusal is about the repeat"
        );
        let hold = rig.hold().unwrap();
        assert_eq!(
            hold.claimed_attempt_id.as_deref(),
            Some(&*attempt.attempt_id)
        );
        rig.restart(true);
        rig.runner.forgets.store(true, Ordering::Relaxed);

        // Far past the silence limit: waiting for trust is not a stuck send.
        for _ in 0..6 {
            rig.check(CatalogTrust::Unavailable).await;
        }
        assert!(rig.now() > START + UNCONFIRMED_AFTER_SILENCE_MS);
        assert_eq!(rig.attempt_by_send(&send).phase, AttemptPhase::Sending);
        assert_eq!(rig.runner.sent().len(), 2);

        if original_lands {
            rig.runner.status(status(turn("run-1")));
            rig.pass_at(rig.now() + FOLLOW_AFTER_SILENCE_MS).await;
        } else {
            rig.runner.answer(Ok(turn("run-1")));
            rig.release().await;
        }
        assert_eq!(rig.state(&item), ItemState::Landed);
        assert!(rig.hold().is_none());
        assert_eq!(rig.scalar::<i64>("SELECT count(*) FROM inbox_attempt"), 1);
        let ids = rig.runner.send_ids();
        assert_eq!(ids.len(), if original_lands { 2 } else { 3 });
        assert!(ids.iter().all(|id| *id == send));
        assert_eq!(
            rig.store
                .inbox_worker_catalog_episode(TASK)
                .unwrap()
                .unwrap()
                .policy
                .state,
            WorkerCatalogState::Episode
        );
    }
}

#[tokio::test]
async fn worker_catalog_unknown_outcomes_never_start_another_attempt() {
    for unknown_receipt in [false, true] {
        let mut rig = Rig::running();
        let item = rig.post("message");
        // The runner accepted the send before it lost the record.
        rig.runner.answer(Ok(queued()));
        rig.pass().await;
        rig.restart(true);
        let answer = || {
            if unknown_receipt {
                status(reply(json!({"state":"unknown"})))
            } else {
                no_record()
            }
        };
        rig.runner.status(answer());
        rig.pass_at(START + FOLLOW_AFTER_SILENCE_MS).await;
        let mut now = START + UNCONFIRMED_AFTER_SILENCE_MS;
        rig.runner.status(answer());
        rig.pass_at(now).await;
        assert_eq!(rig.state(&item), ItemState::Unconfirmed);
        let settled: i64 = rig.scalar("SELECT settled_at_ms FROM inbox_attempt");
        while now < settled + UNCONFIRMED_BOUND_MS {
            assert_eq!(rig.state(&item), ItemState::Unconfirmed);
            now = (now + 10 * 60_000).min(settled + UNCONFIRMED_BOUND_MS);
            rig.runner.status(answer());
            rig.pass_at(now).await;
        }
        assert_eq!(rig.state(&item), ItemState::Retired);
        rig.pass_at(now + REFUSAL_RETRY_MS).await;
        assert_eq!(rig.runner.sent().len(), 1);
        assert_eq!(rig.scalar::<i64>("SELECT count(*) FROM inbox_attempt"), 1);
        assert!(rig.hold().is_none());
        assert_eq!(rig.trust.reads.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn final_unknown_send_worker_stops_at_the_answer_and_stays_settled_after_restart() {
    use crate::llm_runner_consumer::{
        first_send_probe::test_broca::FINAL_UNKNOWN_SEND_ERROR, mapped_module_error,
    };
    let refusal = |method| {
        mapped_module_error(
            method,
            serde_json::from_str(FINAL_UNKNOWN_SEND_ERROR).unwrap(),
        )
    };
    for after_lost_reply in [false, true] {
        let mut rig = Rig::running();
        let first = rig.post("uncertain");
        if after_lost_reply {
            rig.runner.answer(lost());
            rig.runner.status(Err(refusal("session.send_status")));
        } else {
            rig.runner.answer(Err(refusal(OP_SESSION_SEND)));
        }
        rig.pass().await;
        if after_lost_reply && rig.state(&first) == ItemState::InFlight {
            rig.pass_at(START + FOLLOW_AFTER_SILENCE_MS).await;
        }
        assert_eq!(rig.state(&first), ItemState::Unconfirmed);
        let id = rig.attempt_by_send(&rig.runner.send_ids()[0]).attempt_id;
        assert!(!rig.adapter.follows(&id));
        let next_poll = rig.now() + FOLLOW_AFTER_SILENCE_MS;
        rig.runner.status(no_record());
        rig.restart(true);
        rig.pass_at(next_poll).await;
        assert_eq!(rig.runner.statuses.lock().unwrap().len(), 1);
        assert_eq!(rig.runner.sent().len(), 1);
        let next = rig.post("next");
        rig.runner.answer(Ok(turn("next-turn")));
        rig.pass_at(next_poll + 10).await;
        assert_eq!(rig.state(&next), ItemState::Landed);
        assert_eq!(rig.runner.sent().len(), 2);
        assert_ne!(rig.runner.send_ids()[0], rig.runner.send_ids()[1]);
    }
}

#[tokio::test]
async fn spend_declined_worker_inbox_does_not_retry_the_message() {
    let rig = Rig::running();
    let item = rig.post("worker-spending-declined");
    let sample: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("other-key-at-limit.json").unwrap(),
    )
    .unwrap();
    let mut refused = sample["send_status"].clone();
    refused["detail"]["limit"]["reason"] = json!("declined");
    rig.runner.answer(Ok(reply(refused)));
    rig.pass().await;
    rig.runner.answer(Ok(turn("would-be-retry")));
    rig.pass_at(START + 3_600_000).await;
    assert_eq!(rig.runner.sent().len(), 1);
    assert_ne!(rig.state(&item), ItemState::Landed);
    let code: String = rig.scalar("SELECT code FROM inbox_target_refusal WHERE permanent=1");
    assert_eq!(code, "spend_limit_declined");
}

#[tokio::test]
async fn worker_catalog_status_that_does_not_match_the_send_settles_nothing() {
    let rig = Rig::running();
    let item = rig.post("message");
    rig.runner.answer(Ok(queued()));
    rig.pass().await;
    let mut now = START;
    let mut other = wire_examples()["runs"][0]["send_status"].clone();
    other["submission_id"] = json!("sub-other");
    // A failed run is not a receipt, even when it carries the same code.
    let failed =
        json!({"state":"finished","run_id":"run-31","reason":"error","submission_id":"sub-other"});
    for mismatch in [status(reply(other)), status(reply(failed)), Ok(None)] {
        now += FOLLOW_AFTER_SILENCE_MS;
        rig.runner.status(mismatch);
        rig.pass_at(now).await;
        assert_eq!(rig.state(&item), ItemState::InFlight);
        assert!(rig.hold().is_none());
    }
    assert_eq!(rig.runner.sent().len(), 1);
}

#[tokio::test]
async fn worker_catalog_refused_launch_returns_the_task_and_starts_one_run_later() {
    for queued_first in [false, true] {
        let mut rig = Rig::completed();
        let item = rig.post("answer");
        let before = rig.task_fields();
        if queued_first {
            rig.runner.answer(Ok(queued()));
            rig.pass().await;
            assert_eq!(rig.task_fields().0, "running");
            rig.runner.status(status(not_delivered()));
            rig.pass_at(START + FOLLOW_AFTER_SILENCE_MS).await;
        } else {
            rig.runner.answer(refused());
            rig.pass().await;
        }
        assert_eq!(rig.task_fields(), before);
        assert_eq!(rig.store.inbox_follow_up_cutoff(TASK).unwrap(), None);
        assert_eq!(rig.state(&item), ItemState::Pending);
        let hold = rig.hold().expect("the hold outlives the restored progress");
        assert_eq!(hold.policy.state, WorkerCatalogState::Waiting);

        rig.restart(true);
        rig.pass_at(rig.now() + 1_000).await;
        assert_eq!(rig.runner.sent().len(), 1);
        assert_eq!(rig.task_fields(), before);

        rig.release().await;
        // The process ends between the claim and the send. Boot abandons the
        // claim, which must leave the release for the next one.
        let target = rig.store.inbox_follow_up_targets().unwrap().remove(0);
        let claim = FollowUpLauncher::new(
            rig.store.clone(),
            rig.runner.clone(),
            rig.adapter.clone(),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(AllReady),
        )
        .claim_task(&target, rig.now())
        .unwrap();
        assert!(claim.is_ok());
        assert!(rig.hold().unwrap().claimed_attempt_id.is_some());
        rig.restart(true);
        assert_eq!(rig.task_fields(), before);
        let released = rig.hold().unwrap();
        assert_eq!(released.policy.state, WorkerCatalogState::Released);
        assert_eq!(released.claimed_attempt_id, None);

        rig.runner.answer(Ok(turn("run-2")));
        rig.pass().await;
        rig.pass_at(rig.now() + 1).await;
        assert_eq!(rig.runner.sent().len(), 2);
        assert_eq!(rig.state(&item), ItemState::Landed);
        assert_eq!(rig.task_fields().0, "running");
        assert!(rig.hold().is_none());
    }
}

#[tokio::test]
async fn worker_catalog_launch_refused_after_a_held_repeat_still_restores_the_task() {
    let rig = Rig::completed();
    let item = rig.post("answer");
    let before = rig.task_fields();
    rig.runner.answer(lost());
    rig.pass().await;
    rig.runner.status(no_record());
    rig.runner.answer(refused());
    rig.pass_at(START + FOLLOW_AFTER_SILENCE_MS).await;
    assert_eq!(
        rig.task_fields().0,
        "running",
        "the first launch is still open"
    );
    let step = rig.policy_hold().backoff_step();
    let due = rig.policy_hold().next_check_at_ms();

    // Writing the hold changed the task's row. The refusal of the launch
    // itself must still recognize the task it started.
    let attempt = rig.hold().unwrap().claimed_attempt_id.unwrap();
    rig.adapter.follow_now(&attempt);
    rig.runner.status(status(not_delivered()));
    rig.adapter.tick(rig.now() + 1_000).await.unwrap();
    assert_eq!(rig.task_fields(), before);
    assert_eq!(rig.store.inbox_follow_up_cutoff(TASK).unwrap(), None);
    assert_eq!(rig.state(&item), ItemState::Pending);
    let hold = rig.policy_hold();
    assert_eq!((hold.backoff_step(), hold.next_check_at_ms()), (step, due));
    assert_eq!(rig.hold().unwrap().claimed_attempt_id, None);
}

#[tokio::test]
async fn worker_catalog_expired_or_withdrawn_items_end_the_hold_and_other_workers_continue() {
    for expires in [false, true] {
        let rig = Rig::running();
        let item = rig.post_to(TASK, "short-lived", expires.then_some(START + 10_000));
        rig.runner.answer(refused());
        rig.pass().await;
        assert!(rig.hold().is_some());
        let other = rig.post_to(OTHER, "other", None);
        rig.runner.answer(Ok(turn("run-other")));
        rig.pass_at(START + 1_000).await;
        assert_eq!(rig.state(&other), ItemState::Landed);
        assert_eq!(rig.state(&item), ItemState::Pending);

        if !expires {
            rig.store
                .inbox_withdraw(
                    &InboxContext::core("parent_answer_to_worker", Attention::Wake),
                    &InboxTarget::Worker(TASK.into()),
                    &WithdrawRequest::idempotency("short-lived"),
                    START + 2_000,
                )
                .unwrap();
        }
        rig.pass_at(START + 10_000).await;
        assert_eq!(rig.state(&item), ItemState::Retired);
        assert!(rig.hold().is_none());
        rig.trust(CatalogTrust::Verified { id: "new".into() });
        rig.pass_at(START + 60_000).await;
        assert_eq!(rig.runner.sent().len(), 2, "one send per worker");
        assert_eq!(rig.trust.reads.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn worker_catalog_hold_stops_a_message_prepared_before_it() {
    let rig = Rig::running();
    let first = rig.post("first");
    rig.schedule();
    let second = rig.post("second");
    rig.schedule();
    rig.runner.answer(refused());
    rig.adapter.tick(START).await.unwrap();
    assert_eq!(
        rig.runner.sent().len(),
        1,
        "the second attempt was not sent"
    );
    assert_eq!(rig.state(&first), ItemState::Pending);
    assert_eq!(rig.state(&second), ItemState::Pending);
    rig.release().await;
    rig.runner.answer(Ok(turn("run-1")));
    rig.pass().await;
    assert_eq!(rig.state(&first), ItemState::Landed);
    assert_eq!(rig.state(&second), ItemState::Landed);
}

#[tokio::test]
async fn without_a_trust_reader_worker_sends_keep_their_handling_and_holds_stay_put() {
    let mut rig = Rig::running();
    rig.restart(false);
    let item = rig.post("message");
    rig.runner.answer(lost());
    rig.pass().await;
    rig.runner
        .legacy_follows
        .lock()
        .unwrap()
        .push_back(LlmRunnerSendFollow::UnknownSend);
    rig.pass_at(START + FOLLOW_AFTER_SILENCE_MS).await;
    assert_eq!(
        rig.state(&item),
        ItemState::Pending,
        "unknown_send means unsent"
    );
    rig.runner.answer(Ok(turn("run-1")));
    rig.pass_at(rig.now() + REFUSAL_RETRY_MS).await;
    assert_eq!(rig.state(&item), ItemState::Landed);
    assert_eq!(rig.scalar::<i64>("SELECT count(*) FROM inbox_attempt"), 2);

    // A hold from an earlier process waits for the reader to come back.
    let mut rig = Rig::running();
    let item = rig.post("held");
    rig.runner.answer(refused());
    rig.pass().await;
    let hold = rig.hold();
    rig.restart(false);
    rig.trust(CatalogTrust::Verified { id: "new".into() });
    for minutes in [1, 10, 90] {
        rig.pass_at(START + minutes * 60_000).await;
    }
    assert_eq!(rig.runner.sent().len(), 1);
    assert_eq!(rig.hold(), hold);
    rig.restart(true);
    rig.runner.answer(Ok(turn("run-1")));
    rig.pass().await;
    rig.pass_at(rig.now() + 1).await;
    assert_eq!(rig.state(&item), ItemState::Landed);

    // The same for an attempt whose first call is still unresolved.
    let mut rig = Rig::running();
    let item = rig.post("unresolved");
    rig.runner.answer(lost());
    rig.pass().await;
    rig.runner.status(no_record());
    rig.runner.answer(refused());
    rig.pass_at(START + FOLLOW_AFTER_SILENCE_MS).await;
    rig.restart(false);
    for minutes in [2, 20, 90] {
        rig.pass_at(START + minutes * 60_000).await;
    }
    assert_eq!(rig.state(&item), ItemState::InFlight);
    assert_eq!(rig.runner.sent().len(), 2);
}

#[tokio::test]
async fn without_a_trust_file_worker_messages_keep_their_ordinary_retry() {
    for queued_refusal in [false, true] {
        // A refusal takes no hold.
        let refuse = async |rig: &Rig| {
            if queued_refusal {
                rig.runner.answer(Ok(queued()));
                rig.runner.status(status(not_delivered()));
                rig.pass().await;
            } else {
                rig.runner.answer(refused());
                rig.pass().await;
                rig.runner.status(no_record());
            }
            rig.pass_at(rig.now() + FOLLOW_AFTER_SILENCE_MS).await;
        };
        let rig = Rig::running();
        rig.trust(CatalogTrust::Absent);
        let item = rig.post("message");
        refuse(&rig).await;
        assert!(rig.hold().is_none(), "queued_refusal={queued_refusal}");
        assert_eq!(rig.state(&item), ItemState::Pending);

        // The file goes missing while a message is held. The message goes out
        // once more, and another refusal leaves it to the ordinary retry.
        let rig = Rig::running();
        let item = rig.post("held");
        rig.runner.answer(refused());
        rig.pass().await;
        assert_eq!(rig.policy_hold().state(), CatalogHoldState::Waiting);
        rig.check(CatalogTrust::Absent).await;
        refuse(&rig).await;
        assert_eq!(rig.runner.sent().len(), 2);
        assert!(rig.hold().is_none(), "queued_refusal={queued_refusal}");
        assert_eq!(rig.state(&item), ItemState::Pending);
        rig.runner.answer(Ok(turn("run-1")));
        rig.pass_at(rig.now() + 60 * 60_000).await;
        assert_eq!(rig.state(&item), ItemState::Landed);
    }
}

fn refusal(code: &str) -> SendAnswer {
    Err(LlmRunnerConsumerError::Module {
        method: "session.send".into(),
        code: code.into(),
        message: String::new(),
        detail: None,
    })
}

/// A refusal by the runner and no record of the send prove together that the
/// message was not delivered. After a refusal by the daemon it may still arrive.
#[tokio::test]
async fn worker_catalog_returns_a_message_the_runner_refused_and_has_no_record_of() {
    for (code, returned) in [("future_refusal", true), ("module_timeout", false)] {
        let rig = Rig::running();
        let item = rig.post("message");
        rig.runner.answer(refusal(code));
        rig.pass().await;
        rig.runner.status(no_record());
        rig.runner.answer(lost());
        rig.pass_at(START + FOLLOW_AFTER_SILENCE_MS).await;
        let sends = rig.runner.sent().len();
        if returned {
            assert_eq!((rig.state(&item), sends), (ItemState::Pending, 1));
        } else {
            assert_eq!((rig.state(&item), sends), (ItemState::InFlight, 2));
        }
    }
}

/// A computer that stands still for a minute loses the message and its repeat as well.
#[tokio::test]
async fn worker_catalog_repeats_until_the_runner_has_the_message() {
    for arrives in [true, false] {
        let rig = Rig::running();
        let item = rig.post("message");
        rig.runner.answer(lost());
        rig.pass().await;
        rig.runner.forgets.store(true, Ordering::Relaxed);
        for _ in 0..3 {
            rig.runner.answer(lost());
            rig.pass_at(rig.now() + FOLLOW_AFTER_SILENCE_MS).await;
            assert_eq!(rig.state(&item), ItemState::InFlight);
        }
        assert_eq!(rig.runner.sent().len(), 4);
        if arrives {
            rig.runner.answer(Ok(turn("run-1")));
            rig.pass_at(rig.now() + FOLLOW_AFTER_SILENCE_MS).await;
            assert_eq!(rig.state(&item), ItemState::Landed);
        } else {
            let first_repeat = START + FOLLOW_AFTER_SILENCE_MS;
            while rig.now() < first_repeat + UNCONFIRMED_AFTER_SILENCE_MS {
                rig.runner.answer(lost());
                rig.pass_at(rig.now() + FOLLOW_AFTER_SILENCE_MS).await;
            }
            assert_eq!(rig.state(&item), ItemState::Unconfirmed);
        }
        let ids = rig.runner.send_ids();
        assert!(ids.iter().all(|id| *id == ids[0]), "one send ID: {ids:?}");
    }
}

/// The restart that loses a message often refuses its repeat as well.
#[tokio::test]
async fn worker_catalog_repeats_a_lost_message_again_after_a_refusal_for_now() {
    // Without a trust file, the withdrawal is a refusal for now as well.
    for (code, trust, repeated_again) in [
        ("module_warming", CatalogTrust::Unavailable, true),
        ("catalog_withdrawn", CatalogTrust::Absent, true),
        ("invalid_params", CatalogTrust::Unavailable, false),
    ] {
        let rig = Rig::running();
        rig.trust(trust);
        let item = rig.post("message");
        rig.runner.answer(lost());
        rig.pass().await;
        rig.runner.forgets.store(true, Ordering::Relaxed);
        rig.runner.answer(refusal(code));
        rig.pass_at(START + FOLLOW_AFTER_SILENCE_MS).await;
        assert_eq!(rig.runner.sent().len(), 2, "{code}: the first repeat");
        assert_eq!(rig.state(&item), ItemState::InFlight, "{code}");
        if repeated_again {
            rig.runner.answer(Ok(turn("run-1")));
        }
        rig.pass_at(rig.now() + FOLLOW_AFTER_SILENCE_MS).await;
        let ids = rig.runner.send_ids();
        assert_eq!(ids.len(), if repeated_again { 3 } else { 2 }, "{code}");
        assert!(ids.iter().all(|id| *id == ids[0]), "{code}: one send ID");
        let landed = rig.state(&item) == ItemState::Landed;
        assert_eq!(landed, repeated_again, "{code}");
    }
}
