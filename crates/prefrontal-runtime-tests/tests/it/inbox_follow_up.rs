//! The follow-up claim for Broca workers with no running turn, against real
//! store transactions and Broca's real reply shapes: the claim rides inside
//! the task's row-version compare-and-set, every launch that ends without
//! reaching the worker restores the task's terminal fields, and a failed
//! launch's cutoff keeps the same items from starting another run.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use prefrontal_core::manager::store::{ManagerTaskStore, TaskStateUpdate};
use prefrontal_core_module::inbox::broca::{BrocaWire, BrocaWorkerAdapter};
use prefrontal_core_module::inbox::follow_up::{FollowUpLauncher, NoFollowUp};
use prefrontal_core_module::inbox::recovery::recover_on_boot;
use prefrontal_core_module::inbox::render::EmptyTemplateCatalog;
use prefrontal_core_module::inbox::scheduler::{
    DeliveryOutcome, FamilyReadiness, InboxAdapter, InboxObserver, InboxScheduler, Readiness,
    TargetActivity, TargetKind,
};
use prefrontal_core_module::llm_runner_consumer::{
    decode_send_reply_envelope, LlmRunnerConsumerError, LlmRunnerSendFollow, LlmRunnerSendReply,
    SendDelivery,
};
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

const TASK: &str = "worker";
const SESSION: &str = "worker-session";
const TURN_GOLDEN: &[u8] = include_bytes!(
    "../../../prefrontal-core-module/tests/fixtures/broca/send_reply.ordered_resend_turn.json"
);

/// A Broca reply body, wrapped and decoded as Broca's RPC envelope.
fn reply(result: Value) -> LlmRunnerSendReply {
    let envelope = serde_json::to_vec(&json!({ "result": result })).unwrap();
    decode_send_reply_envelope("session.send", &envelope).unwrap()
}

/// The pinned golden for a send rendered as a new turn: a delivered receipt.
fn landed_turn() -> LlmRunnerSendReply {
    let text = std::str::from_utf8(TURN_GOLDEN)
        .unwrap()
        .replace("@RUN_ID@", "run-2");
    decode_send_reply_envelope("session.send", text.as_bytes()).unwrap()
}

fn pending() -> LlmRunnerSendReply {
    reply(json!({"state":"pending","submission_id":"sub-1"}))
}

type SendAnswer = Result<LlmRunnerSendReply, LlmRunnerConsumerError>;
type FollowAnswer = Result<LlmRunnerSendFollow, LlmRunnerConsumerError>;

/// A scripted Broca for one worker task. Every request is built for the
/// task's bound session; it records what was sent and followed and answers
/// from queues. An unscripted send fails the test.
#[derive(Default)]
struct Wire {
    sends: Mutex<Vec<Value>>,
    send_answers: Mutex<VecDeque<SendAnswer>>,
    follow_answers: Mutex<VecDeque<FollowAnswer>>,
    capabilities: Mutex<Value>,
    refuse_requests: Mutex<bool>,
    /// The session requests must be built for, when not [`SESSION`]: the task moved
    /// to another session.
    expected_session: Mutex<Option<String>>,
}

impl Wire {
    fn new(capabilities: Value) -> Arc<Self> {
        let wire = Self::default();
        *wire.capabilities.lock().unwrap() = capabilities;
        Arc::new(wire)
    }
    fn answer_send(&self, answer: SendAnswer) {
        self.send_answers.lock().unwrap().push_back(answer);
    }
    fn answer_follow(&self, answer: FollowAnswer) {
        self.follow_answers.lock().unwrap().push_back(answer);
    }
    fn sends(&self) -> Vec<Value> {
        self.sends.lock().unwrap().clone()
    }
}

#[async_trait]
impl BrocaWire for Wire {
    fn request(
        &self,
        task: &str,
        session: &str,
        send_id: &str,
        prompt: &str,
        delivery: SendDelivery,
    ) -> Result<Value, String> {
        // Every request goes to the task's bound session, never another.
        let expected = self.expected_session.lock().unwrap().clone();
        assert_eq!(
            (task, session),
            (TASK, expected.as_deref().unwrap_or(SESSION))
        );
        if *self.refuse_requests.lock().unwrap() {
            return Err("the task's model cannot be resolved".into());
        }
        let modes = match delivery {
            SendDelivery::Steer => json!(["steer", "idle_start"]),
            SendDelivery::Queue => json!(["idle_start"]),
            SendDelivery::Interrupt => panic!("the inbox does not interrupt a worker"),
        };
        Ok(json!({"send_id": send_id, "prompt": prompt,
            "model": {"provider":"xai","model":"grok-test"}, "delivery": modes}))
    }
    fn capabilities(&self) -> Value {
        self.capabilities.lock().unwrap().clone()
    }
    async fn send(&self, task: &str, request: &Value) -> SendAnswer {
        assert_eq!(task, TASK);
        self.sends.lock().unwrap().push(request.clone());
        self.send_answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("an unscripted send")
    }
    async fn follow(&self, task: &str, _: &Value) -> FollowAnswer {
        assert_eq!(task, TASK);
        self.follow_answers
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(LlmRunnerSendFollow::TimedOut))
    }
}

/// The worker's session as the module last saw it.
struct Observed {
    idle: bool,
}

impl InboxObserver for Observed {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        Some(TargetActivity {
            idle: self.idle,
            boot_id: "boot".into(),
            sequence: 3,
            capabilities: json!({}),
        })
    }
}

/// Family readiness the test can change: items listed as held are not
/// policy-ready.
#[derive(Default)]
struct Held(Mutex<HashSet<String>>);

impl Held {
    fn hold(&self, id: &str) {
        self.0.lock().unwrap().insert(id.to_owned());
    }
    fn release(&self, id: &str) {
        self.0.lock().unwrap().remove(id);
    }
}

impl FamilyReadiness for Held {
    fn readiness(&self, item: &InboxItem, _: i64) -> Readiness {
        if self.0.lock().unwrap().contains(&item.item_id) {
            Readiness::NotReady
        } else {
            Readiness::Ready
        }
    }
}

/// The task fields the follow-up compare-and-set changes, read raw.
type TerminalFields = (
    Option<String>,
    String,
    String,
    Option<i64>,
    Option<String>,
    Option<String>,
    Option<i64>,
);

struct Fixture {
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
    dir: ScratchDir,
    wire: Arc<Wire>,
    adapter: Arc<BrocaWorkerAdapter>,
    held: Arc<Held>,
}

fn worker() -> InboxTarget {
    InboxTarget::Worker(TASK.into())
}

fn open(dir: &ScratchDir) -> Arc<AlfonsoCoreStore> {
    Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "inbox-follow-up",
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    )
}

impl Fixture {
    /// A worker whose run completed (resumable), bound to a Broca session.
    fn new() -> Self {
        Self::with(|_| {})
    }

    fn with(setup: impl FnOnce(&Connection)) -> Self {
        let dir = ScratchDir::new("inbox-follow-up");
        let store = open(&dir);
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,substrate,
            task_state,status_snapshot,recovery_state,session_id,started_at,completed_at,last_error,progress_json,row_version,time_created,time_updated)
            VALUES('worker','parent','/test','test','broca','completed','completed','terminal','worker-session',100,500,'last run error',
            '{\"turns\":3}',4,1,1)", []).unwrap();
        conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,created_at,updated_at)
            VALUES('0123456789abcdef0123456789abcdef','worker',7,'broca','worker','worker-session',1,1)", []).unwrap();
        setup(&conn);
        let wire = Wire::new(json!({"steer": false, "delivery_order": false}));
        let adapter = BrocaWorkerAdapter::new(Arc::clone(&store), wire.clone());
        Self {
            store,
            conn,
            dir,
            wire,
            adapter,
            held: Arc::new(Held::default()),
        }
    }

    /// The module restarted: new store handle and adapter, the same Broca.
    /// Startup recovery runs and hands `sending` attempts to the adapter.
    fn restart(self, now: i64) -> Self {
        let Self {
            store,
            conn,
            dir,
            wire,
            adapter,
            held,
        } = self;
        drop(adapter);
        drop(store);
        let store = open(&dir);
        let adapter = BrocaWorkerAdapter::new(Arc::clone(&store), wire.clone());
        let report = recover_on_boot(&store, now).unwrap();
        adapter.recover(&report);
        Self {
            store,
            conn,
            dir,
            wire,
            adapter,
            held,
        }
    }

    fn launcher(&self) -> FollowUpLauncher {
        FollowUpLauncher::new(
            Arc::clone(&self.store),
            self.wire.clone(),
            Arc::clone(&self.adapter),
            Arc::new(EmptyTemplateCatalog),
            self.held.clone(),
        )
    }

    /// The generic scheduler, observing the worker as idle or running.
    fn scheduler(&self, idle: bool) -> InboxScheduler {
        let adapter: Arc<dyn InboxAdapter> = self.adapter.clone();
        InboxScheduler::new(
            Arc::clone(&self.store),
            self.adapter.observer(Arc::new(Observed { idle })),
            Arc::new(EmptyTemplateCatalog),
            self.held.clone(),
        )
        .with_adapter(TargetKind::Worker, "broca", adapter)
    }

    /// One production-shaped pass: the generic scheduler (which also sweeps
    /// stale attempts), the follow-up launcher, then one adapter tick.
    async fn step(&self, now: i64) {
        self.scheduler(true).run_pass(now).unwrap();
        self.launcher().run_pass(now).unwrap();
        self.adapter.tick(now).await.unwrap();
    }

    /// Admit a notice for the worker under the family it stands for. The
    /// fixture's worker is completed, so only a family that may revive it is
    /// admitted at all; every other family is retired as `target_terminal`.
    fn post_as(&self, family: &str, notice: Notice, source: Value) -> String {
        self.store
            .inbox_insert(
                &InboxContext::core(family, Attention::Wake).with_source(source, false),
                &worker(),
                &notice,
                &[InboxTemplate {
                    id: "core.missing.v1",
                    principals: &["core"],
                }],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    /// The fixture's worker is completed; these notices stand for a parent's
    /// answer, the one family that may revive it.
    fn post_notice(&self, notice: Notice, source: Value) -> String {
        self.post_as("parent_answer_to_worker", notice, source)
    }

    fn post(&self, key: &str, attention: Attention) -> String {
        self.post_notice(
            Notice::new(key, Content::text(format!("body of {key}")), attention),
            json!({}),
        )
    }

    fn state(&self, id: &str) -> ItemState {
        self.store.inbox_get(id).unwrap().unwrap().state
    }

    fn item(&self, id: &str) -> InboxItem {
        self.store.inbox_get(id).unwrap().unwrap()
    }

    fn task_fields(&self) -> TerminalFields {
        self.conn
            .query_row(
                "SELECT task_state,status_snapshot,recovery_state,completed_at,last_error,progress_json,started_at
                 FROM manager_task WHERE background_task_id='worker'",
                [],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )
            .unwrap()
    }

    fn row_version(&self) -> i64 {
        self.conn
            .query_row(
                "SELECT row_version FROM manager_task WHERE background_task_id='worker'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }

    fn count(&self, sql: &str) -> i64 {
        self.conn.query_row(sql, [], |r| r.get(0)).unwrap()
    }

    fn attempts(&self) -> i64 {
        self.count("SELECT count(*) FROM inbox_attempt")
    }

    /// Effect intents for the task: prompt intents, stall notices or any
    /// other notice a revival or rollback could write.
    fn intents(&self) -> i64 {
        self.count("SELECT count(*) FROM effect_intent WHERE task_id='worker'")
    }

    /// Claim a follow-up run for the worker, without launching it.
    fn claim(&self, now: i64) -> prefrontal_core_module::inbox::scheduler::PendingDelivery {
        let target = self
            .store
            .inbox_follow_up_targets()
            .unwrap()
            .into_iter()
            .find(|target| target.task_id == TASK)
            .expect("the worker is a follow-up target");
        self.launcher()
            .claim_task(&target, now)
            .unwrap()
            .expect("a follow-up claim")
    }
}

fn prior_fields() -> TerminalFields {
    (
        Some("completed".into()),
        "completed".into(),
        "terminal".into(),
        Some(500),
        Some("last run error".into()),
        Some("{\"turns\":3}".into()),
        Some(100),
    )
}

#[tokio::test]
async fn the_follow_up_claim_rides_inside_the_task_cas_and_writes_no_prompt_intent() {
    let f = Fixture::with(|conn| {
        // The previous run's completion notice, still unsettled. The legacy
        // follow-up claim retired it; the inbox claim leaves it alone.
        conn.execute("INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,created_at)
            VALUES('notify-worker-r100','worker','notify_parent','parent','provider',0,'{}','sent_pending',1)", []).unwrap();
    });
    let wake = f.post("wake", Attention::Wake);
    let ride = f.post("ride", Attention::Ride);
    let pending = f.claim(1_000);
    let attempt = &pending.claimed.attempt;
    assert_eq!(attempt.trigger, ClaimTrigger::FollowUp);
    assert_eq!(attempt.phase, AttemptPhase::Claimed);
    assert_eq!(attempt.delivery_mode, FOLLOW_UP_LAUNCH_MODE);
    assert_eq!(attempt.address["session"], SESSION);
    assert_eq!(
        pending
            .claimed
            .items
            .iter()
            .map(|item| item.item_id.clone())
            .collect::<Vec<_>>(),
        [wake.clone(), ride.clone()],
        "the ride item joins beside the wake anchor"
    );
    assert_eq!(f.state(&wake), ItemState::InFlight);
    assert_eq!(f.state(&ride), ItemState::InFlight);
    // The task moved to running in the same commit, with fresh run fields.
    assert_eq!(
        f.task_fields(),
        (
            Some("running".into()),
            "running".into(),
            "live".into(),
            None,
            None,
            Some("{\"turns\":3}".into()),
            Some(1_000)
        )
    );
    assert_eq!(f.row_version(), 5);
    // The attempt keeps the terminal fields the CAS cleared and the row
    // version it left.
    let (prior, row_version) = f
        .store
        .inbox_follow_up_claimed_task(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(row_version, 5);
    assert_eq!(prior.task_state.as_deref(), Some("completed"));
    assert_eq!(prior.completed_at, Some(500));
    assert_eq!(prior.last_error.as_deref(), Some("last run error"));
    assert_eq!(prior.started_at, Some(100));
    // No prompt intent was written and the prior notice was not retired.
    assert_eq!(f.intents(), 1);
    assert_eq!(
        f.count("SELECT count(*) FROM effect_intent WHERE effect_id='notify-worker-r100' AND status='sent_pending'"),
        1
    );
}

#[test]
fn a_lost_task_cas_claims_nothing() {
    let f = Fixture::new();
    let wake = f.post("wake", Attention::Wake);
    let reply = f
        .store
        .inbox_follow_up_claim(&FollowUpClaim {
            task_id: TASK.into(),
            expected_row_version: 3,
            expected_residence_epoch: Some(7),
            candidate_ids: vec![wake.clone()],
            ride_only_ids: vec![],
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            now_ms: 1_000,
        })
        .unwrap();
    assert_eq!(reply, FollowUpReply::Lost);
    assert_eq!(f.state(&wake), ItemState::Pending);
    assert_eq!(f.attempts(), 0);
    assert_eq!(f.task_fields(), prior_fields());
    assert_eq!(f.row_version(), 4);
}

#[test]
fn without_a_claimable_wake_item_the_task_does_not_move() {
    let f = Fixture::new();
    let ride = f.post("ride", Attention::Ride);
    let wake = f.post("held-wake", Attention::Wake);
    let request = |candidates: Vec<String>, ride_only: Vec<String>| FollowUpClaim {
        task_id: TASK.into(),
        expected_row_version: 4,
        expected_residence_epoch: Some(7),
        candidate_ids: candidates,
        ride_only_ids: ride_only,
        observation: ActivityObservation {
            boot_id: "boot".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        now_ms: 1_000,
    };
    // Only a ride item, or a wake item that may only ride: no anchor.
    for (candidates, ride_only) in [
        (vec![ride.clone()], vec![]),
        (vec![ride.clone(), wake.clone()], vec![wake.clone()]),
    ] {
        let reply = f
            .store
            .inbox_follow_up_claim(&request(candidates, ride_only))
            .unwrap();
        assert_eq!(reply, FollowUpReply::NothingClaimable);
        assert_eq!(f.attempts(), 0);
        assert_eq!(f.task_fields(), prior_fields());
        assert_eq!(f.row_version(), 4);
        assert_eq!(f.state(&ride), ItemState::Pending);
        assert_eq!(f.state(&wake), ItemState::Pending);
    }
    // A stale epoch is refused before anything moves.
    let mut stale = request(vec![wake.clone()], vec![]);
    stale.expected_residence_epoch = Some(6);
    assert_eq!(
        f.store.inbox_follow_up_claim(&stale).unwrap(),
        FollowUpReply::EpochMismatch
    );
    assert_eq!(f.row_version(), 4);
}

#[tokio::test]
async fn repeated_passes_start_exactly_one_follow_up_run() {
    let f = Fixture::new();
    let wake = f.post("wake", Attention::Wake);
    let ride = f.post("ride", Attention::Ride);
    f.wire.answer_send(Ok(landed_turn()));
    for now in [1_000, 1_500, 2_000, 30_000, 61_000, 120_000] {
        f.step(now).await;
    }
    let sends = f.wire.sends();
    assert_eq!(
        sends.len(),
        1,
        "one launch under repeated passes: {sends:?}"
    );
    let launch = &sends[0];
    // A plain send: a session with no run starts a turn from it.
    assert!(launch.get("delivery").is_none(), "{launch}");
    let prompt = launch["prompt"].as_str().unwrap();
    assert!(prompt.contains("body of wake") && prompt.contains("body of ride"));
    assert_eq!(f.attempts(), 1);
    let attempt = f
        .store
        .inbox_attempt(&f.item(&wake).attempt_id.unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(attempt.trigger, ClaimTrigger::FollowUp);
    assert_eq!(launch["send_id"], attempt.send_id);
    assert_eq!(f.state(&wake), ItemState::Landed);
    assert_eq!(f.state(&ride), ItemState::Landed);
    // The run is live: no rollback, and no prompt intent was ever written.
    assert_eq!(f.task_fields().0.as_deref(), Some("running"));
    assert_eq!(f.intents(), 0);
}

#[tokio::test]
async fn broca_session_change_follow_up_send_waits_for_a_delivery_receipt() {
    for (name, bytes) in super::broca_session_change_fixtures::SENDS {
        let f = Fixture::new();
        let wake = f.post("wake", Attention::Wake);
        let ride = f.post("ride", Attention::Ride);
        let reply = decode_send_reply_envelope(
            "session.send",
            &super::broca_session_change_fixtures::envelope(bytes),
        )
        .unwrap();
        f.wire.answer_send(Ok(reply));
        f.step(1_000).await;
        assert_eq!(f.state(&wake), ItemState::InFlight, "{name}");
        assert_eq!(f.state(&ride), ItemState::InFlight, "{name}");
        assert_eq!(f.task_fields().0.as_deref(), Some("running"), "{name}");
        let attempt_id = f.item(&wake).attempt_id.unwrap();
        let attempt = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
        assert_eq!(attempt.delivery_mode, "launch");
        f.store
            .record_owned_send_refusal(
                attempt.address["session"].as_str().unwrap(),
                &attempt.send_id,
                &json!({"code":"old-refusal"}),
            )
            .unwrap();
        assert_eq!(
            f.count("SELECT count(*) FROM owned_execution_pending_send"),
            1
        );
        f.wire
            .answer_follow(Ok(LlmRunnerSendFollow::Reply(landed_turn())));
        f.step(65_000).await;
        assert_eq!(f.state(&wake), ItemState::Landed, "{name}");
        assert_eq!(f.state(&ride), ItemState::Landed, "{name}");
        assert_eq!(
            f.count("SELECT count(*) FROM owned_execution_pending_send"),
            0
        );
        assert_eq!(
            f.count("SELECT count(*) FROM owned_execution_send_refusal"),
            0
        );
        assert_eq!(f.wire.sends().len(), 1, "{name}");
        assert_eq!(f.attempts(), 1, "{name}");
        assert_eq!(f.intents(), 0, "{name}");
    }
}

#[tokio::test]
async fn a_wake_failing_currentness_at_bytes_commit_makes_no_launch() {
    let f = Fixture::new();
    f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
        VALUES('room-a','pi','session-a','head-a','member','accepted',1,1,'agent:6:head-a')", []).unwrap();
    let wake = f.post_notice(
        Notice::new("wake", Content::text("room says hello"), Attention::Wake),
        json!({"currentness":{"kind":"room_fold","room_id":"room-a","agent_id":"head-a"}}),
    );
    let ride = f.post("ride", Attention::Ride);
    let pending = f.claim(1_000);
    assert_eq!(f.task_fields().0.as_deref(), Some("running"));
    // The wake item's source goes away between claim and bytes commit.
    f.conn.execute("DELETE FROM room_members", []).unwrap();
    let outcome = f.launcher().launch(pending, 1_100).unwrap();
    assert_eq!(outcome, DeliveryOutcome::Abandoned);
    f.adapter.tick(1_200).await.unwrap();
    assert!(f.wire.sends().is_empty());
    let item = f.item(&wake);
    assert_eq!(
        (item.state, item.retired_reason.as_deref()),
        (ItemState::Retired, Some("obsolete"))
    );
    assert_eq!(f.state(&ride), ItemState::Pending);
    assert_eq!(f.task_fields(), prior_fields());
    assert_eq!(f.intents(), 0);
    // The ride item alone starts nothing.
    f.step(70_000).await;
    assert!(f.wire.sends().is_empty());
    assert_eq!(f.task_fields(), prior_fields());
}

/// How an abandoned follow-up attempt came to be abandoned.
#[derive(Clone, Copy, Debug)]
enum Cause {
    RenderFailure,
    AnchorLoss,
    Sweep,
    RestartRecovery,
}

#[tokio::test]
async fn every_abandonment_restores_the_terminal_fields_and_a_later_insert_starts_a_run() {
    for cause in [
        Cause::RenderFailure,
        Cause::AnchorLoss,
        Cause::Sweep,
        Cause::RestartRecovery,
    ] {
        let mut f = Fixture::new();
        f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
            VALUES('room-a','pi','session-a','head-a','member','accepted',1,1,'agent:6:head-a')", []).unwrap();
        let first = match cause {
            Cause::RenderFailure => f.post_notice(
                Notice::new(
                    "template",
                    Content::template("core.missing.v1", Default::default()),
                    Attention::Wake,
                ),
                json!({}),
            ),
            Cause::AnchorLoss => f.post_notice(
                Notice::new("wake", Content::text("room says hello"), Attention::Wake),
                json!({"currentness":{"kind":"room_fold","room_id":"room-a","agent_id":"head-a"}}),
            ),
            Cause::Sweep | Cause::RestartRecovery => f.post("wake", Attention::Wake),
        };
        let pending = f.claim(1_000);
        assert_eq!(f.task_fields().0.as_deref(), Some("running"), "{cause:?}");
        match cause {
            Cause::RenderFailure => {
                assert_eq!(
                    f.launcher().launch(pending, 1_100).unwrap(),
                    DeliveryOutcome::Abandoned
                );
                assert_eq!(
                    f.item(&first).retired_reason.as_deref(),
                    Some("undeliverable")
                );
            }
            Cause::AnchorLoss => {
                f.conn.execute("DELETE FROM room_members", []).unwrap();
                assert_eq!(
                    f.launcher().launch(pending, 1_100).unwrap(),
                    DeliveryOutcome::Abandoned
                );
            }
            Cause::Sweep => {
                // The renderer stalled; the sweep abandons the attempt and a
                // late renderer is refused at bytes commit.
                f.held.hold(&first);
                f.step(61_000).await;
                assert_eq!(f.state(&first), ItemState::Pending);
                assert_eq!(
                    f.launcher().launch(pending, 61_100).unwrap(),
                    DeliveryOutcome::Refused
                );
                f.held.release(&first);
            }
            Cause::RestartRecovery => {
                drop(pending);
                f.held.hold(&first);
                f = f.restart(2_000);
                assert_eq!(f.state(&first), ItemState::Pending);
                f.held.release(&first);
            }
        }
        assert!(f.wire.sends().is_empty(), "{cause:?}");
        assert_eq!(f.task_fields(), prior_fields(), "{cause:?}");
        assert_eq!(f.intents(), 0, "no stall notice or other intent: {cause:?}");
        // A later insert starts exactly one run.
        f.post("later", Attention::Wake);
        f.wire.answer_send(Ok(landed_turn()));
        for now in [62_000, 63_000, 64_000] {
            f.step(now).await;
        }
        assert_eq!(f.wire.sends().len(), 1, "{cause:?}");
        assert_eq!(f.task_fields().0.as_deref(), Some("running"), "{cause:?}");
    }
}

#[tokio::test]
async fn a_launch_not_delivered_after_sending_rolls_back_and_a_restart_does_not_relaunch() {
    let f = Fixture::new();
    let wake = f.post("wake", Attention::Wake);
    // Broca holds the launch, then the module restarts.
    f.wire.answer_send(Ok(pending()));
    f.step(1_000).await;
    assert_eq!(f.wire.sends().len(), 1);
    assert_eq!(f.state(&wake), ItemState::InFlight);
    assert_eq!(f.task_fields().0.as_deref(), Some("running"));
    let mut f = f.restart(5_000);
    // Recovery follows the send by its id; Broca no longer knows it.
    f.wire.answer_follow(Ok(LlmRunnerSendFollow::UnknownSend));
    f.adapter.tick(5_000).await.unwrap();
    assert_eq!(f.state(&wake), ItemState::Pending);
    assert_eq!(f.task_fields(), prior_fields());
    assert_eq!(f.intents(), 0);
    let cutoff = f.store.inbox_follow_up_cutoff(TASK).unwrap().unwrap();
    assert_eq!(cutoff.failed_at_ms, 5_000);
    assert!(cutoff.insert_seq >= f.item(&wake).insert_seq);
    // Another restart and many passes, long past the item's backoff: nothing.
    f = f.restart(10_000);
    for now in [10_000, 20_000, 70_000, 400_000, 1_000_000] {
        f.step(now).await;
    }
    assert_eq!(f.wire.sends().len(), 1, "no relaunch");
    assert_eq!(f.task_fields(), prior_fields());
    assert_eq!(f.state(&wake), ItemState::Pending);
    assert_eq!(f.intents(), 0);
}

#[tokio::test]
async fn a_launch_request_that_cannot_be_built_fails_before_the_wire_and_records_the_cutoff() {
    let f = Fixture::new();
    let wake = f.post("wake", Attention::Wake);
    *f.wire.refuse_requests.lock().unwrap() = true;
    for now in [1_000, 2_000, 70_000] {
        f.step(now).await;
    }
    assert!(f.wire.sends().is_empty());
    assert_eq!(f.attempts(), 1, "the failed launch is not retried");
    assert_eq!(f.state(&wake), ItemState::Pending);
    assert_eq!(f.task_fields(), prior_fields());
    assert_eq!(
        f.store
            .inbox_follow_up_cutoff(TASK)
            .unwrap()
            .map(|c| c.failed_at_ms),
        Some(1_000)
    );
}

#[tokio::test]
async fn after_a_failed_launch_only_a_later_insert_starts_a_run() {
    let f = Fixture::new();
    let first = f.post("first", Attention::Wake);
    // Not policy-ready when the launch fails, ready afterwards.
    let waiting = f.post("waiting", Attention::Wake);
    f.held.hold(&waiting);
    f.wire
        .answer_send(Ok(reply(json!({"state":"not_delivered"}))));
    f.step(1_000).await;
    assert_eq!(f.state(&first), ItemState::Pending);
    assert_eq!(f.task_fields(), prior_fields());
    f.held.release(&waiting);
    for now in [2_000, 10_000, 70_000] {
        f.step(now).await;
    }
    let f = f.restart(80_000);
    for now in [80_000, 90_000, 400_000] {
        f.step(now).await;
    }
    assert_eq!(
        f.wire.sends().len(),
        1,
        "items waiting at the failure start nothing"
    );
    assert_eq!(f.task_fields(), prior_fields());
    // A new item starts exactly one run, and the waiting items join it.
    let later = f.post("later", Attention::Wake);
    f.wire.answer_send(Ok(landed_turn()));
    for now in [500_000, 501_000, 600_000] {
        f.step(now).await;
    }
    let sends = f.wire.sends();
    assert_eq!(sends.len(), 2);
    for id in [&first, &waiting, &later] {
        assert_eq!(f.state(id), ItemState::Landed);
    }
    assert_eq!(
        f.store.inbox_follow_up_cutoff(TASK).unwrap(),
        None,
        "a landed launch clears the cutoff"
    );
}

#[tokio::test]
async fn after_a_failed_launch_a_timer_due_later_starts_exactly_one_run() {
    let f = Fixture::new();
    f.post("first", Attention::Wake);
    let timer = f.post_notice(
        Notice::new("timer", Content::text("wake up"), Attention::Wake)
            .with_deliver_after_ms(50_000),
        json!({}),
    );
    f.wire
        .answer_send(Ok(reply(json!({"state":"not_delivered"}))));
    f.step(1_000).await;
    assert_eq!(f.task_fields(), prior_fields());
    for now in [2_000, 20_000, 49_999] {
        f.step(now).await;
    }
    assert_eq!(f.wire.sends().len(), 1);
    f.wire.answer_send(Ok(landed_turn()));
    for now in [50_000, 51_000, 120_000] {
        f.step(now).await;
    }
    assert_eq!(f.wire.sends().len(), 2, "the timer starts one run");
    assert_eq!(f.state(&timer), ItemState::Landed);
}

/// Make the fixture's worker a running task.
fn running(conn: &Connection) {
    conn.execute(
        "UPDATE manager_task SET task_state='running',status_snapshot='running',recovery_state='live',
         completed_at=NULL,last_error=NULL WHERE background_task_id='worker'",
        [],
    )
    .unwrap();
}

/// One pass with the worker observed running.
async fn running_step(f: &Fixture, now: i64) {
    f.scheduler(false).run_pass(now).unwrap();
    f.launcher().run_pass(now).unwrap();
    f.adapter.tick(now).await.unwrap();
}

fn terminal(state: &str, reason: Option<&str>) -> TaskStateUpdate {
    TaskStateUpdate {
        task_state: Some(state.into()),
        status_snapshot: Some(state.into()),
        recovery_state: Some("terminal".into()),
        terminal_reason: reason.map(Into::into),
        completed_at: Some(5_000),
        ..TaskStateUpdate::default()
    }
}

#[tokio::test]
async fn a_running_worker_without_steer_keeps_its_items_for_the_next_follow_up_launch() {
    let f = Fixture::with(running);
    // The runner advertises neither steer nor delivery_order.
    let wake = f.post("wake", Attention::Wake);
    let ride = f.post("ride", Attention::Ride);
    for now in [1_000, 2_000, 61_000, 120_000] {
        running_step(&f, now).await;
    }
    assert_eq!(f.attempts(), 0, "no claim");
    assert!(f.wire.sends().is_empty(), "no queued send");
    let listed = f.store.inbox_pending_items(&worker()).unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|item| item.item_id.clone())
            .collect::<Vec<_>>(),
        [wake.clone(), ride.clone()]
    );
    // The run ends resumably; the pending items survive the transition.
    let rv = f.row_version();
    f.store
        .terminalize_with_intents(
            TASK,
            &terminal("completed", None),
            rv,
            &[],
            false,
            false,
            130_000,
        )
        .unwrap();
    assert_eq!(f.state(&wake), ItemState::Pending);
    assert_eq!(f.state(&ride), ItemState::Pending);
    // They go out once, with the follow-up launch.
    f.wire.answer_send(Ok(landed_turn()));
    for now in [131_000, 132_000, 200_000] {
        f.step(now).await;
    }
    let sends = f.wire.sends();
    assert_eq!(sends.len(), 1);
    assert!(sends[0].get("delivery").is_none());
    let prompt = sends[0]["prompt"].as_str().unwrap();
    assert!(prompt.contains("body of wake") && prompt.contains("body of ride"));
    assert_eq!(f.state(&wake), ItemState::Landed);
    assert_eq!(f.state(&ride), ItemState::Landed);
}

#[tokio::test]
async fn a_non_resumable_terminal_retires_pending_items_into_the_completion_notice_counts() {
    let f = Fixture::with(running);
    *f.wire.capabilities.lock().unwrap() = json!({"steer": true, "delivery_order": false});
    // One item stays in Broca's custody, one ends unconfirmed.
    let in_flight = f.post("in-flight", Attention::Wake);
    f.wire.answer_send(Ok(pending()));
    running_step(&f, 1_000).await;
    let unconfirmed = f.post("unconfirmed", Attention::Wake);
    f.wire.answer_send(Ok(reply(
        json!({"state":"finished","run_id":"r","reason":"completed"}),
    )));
    running_step(&f, 2_000).await;
    assert_eq!(f.state(&in_flight), ItemState::InFlight);
    assert_eq!(f.state(&unconfirmed), ItemState::Unconfirmed);
    // One more stays pending: the runner stopped advertising steer.
    *f.wire.capabilities.lock().unwrap() = json!({});
    let waiting = f.post("waiting", Attention::Wake);
    running_step(&f, 3_000).await;
    assert_eq!(f.state(&waiting), ItemState::Pending);
    // The worker is cancelled: it can never resume. Its completion notice for the
    // parent head is committed with the terminal row and carries the counts.
    f.store
        .register_inbox_test_head("head-parent", "opencode", "parent")
        .unwrap();
    let completion = WorkerCompletionNotice {
        notice: CoreNotice {
            family: WORKER_COMPLETION,
            idempotency_key: "worker_completion:worker:100".into(),
            text: "Worker task worker was cancelled.".into(),
            read_more: "work(\"show\", id=worker)".into(),
            source: worker_completion_source(TASK, 100),
            template: None,
            slots: Default::default(),
            replace_key: None,
            attention: Attention::Wake,
        },
        parent_session_id: "parent".into(),
    };
    let rv = f.row_version();
    let (_, outcome) = f
        .store
        .terminalize_with_completion(
            TASK,
            &terminal("cancelled", Some("cancelled_by_parent")),
            rv,
            &[],
            Some(&completion),
            false,
            false,
            4_000,
        )
        .unwrap();
    let item = f.item(&waiting);
    assert_eq!(
        (item.state, item.retired_reason.as_deref()),
        (ItemState::Retired, Some("target_terminal"))
    );
    let Some(CoreNoticeOutcome::Inserted {
        item_id, target, ..
    }) = outcome
    else {
        panic!("the completion notice is inserted: {outcome:?}");
    };
    assert_eq!(target, InboxTarget::Head("head-parent".into()));
    let notice = f.item(&item_id);
    assert_eq!(
        notice.notice.content,
        Content::text(
            "Worker task worker was cancelled.\nMessages for worker worker when it ended: 1 never delivered, 1 still being sent, 1 with delivery unknown."
        )
    );
    // A later definite not-sent for the in-flight item retires it; it never
    // returns to pending.
    f.wire.answer_follow(Ok(LlmRunnerSendFollow::Reply(reply(
        json!({"state":"not_delivered"}),
    ))));
    f.adapter.tick(70_000).await.unwrap();
    let item = f.item(&in_flight);
    assert_eq!(
        (item.state, item.retired_reason.as_deref()),
        (ItemState::Retired, Some("target_terminal"))
    );
    assert_eq!(f.state(&unconfirmed), ItemState::Unconfirmed);
}

#[tokio::test]
async fn a_worker_bound_to_another_residence_keeps_its_items_pending() {
    for harness in ["opencode", "pi"] {
        let f = Fixture::with(|conn| {
            conn.execute(
                "UPDATE session_scope SET harness=?1 WHERE task_id='worker'",
                params![harness],
            )
            .unwrap();
            conn.execute(
                "UPDATE manager_task SET substrate=?1 WHERE background_task_id='worker'",
                params![harness],
            )
            .unwrap();
        });
        let wake = f.post("wake", Attention::Wake);
        let target = f
            .store
            .inbox_follow_up_targets()
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        assert_eq!(
            f.launcher()
                .claim_task(&target, 1_000)
                .unwrap()
                .unwrap_err(),
            NoFollowUp::NoDeliveryDriver
        );
        for now in [1_000, 70_000] {
            f.step(now).await;
        }
        assert_eq!(f.attempts(), 0, "{harness}");
        assert_eq!(f.state(&wake), ItemState::Pending, "{harness}");
        assert_eq!(f.task_fields(), prior_fields(), "{harness}");
    }
}

/// The progress record core leaves when it stops a Broca worker whose session ran out of
/// context: the session named in it can never take another message.
fn context_overflow_stop(conn: &Connection) {
    let progress = json!({"turns": 3, "brocaContextOverflowRevival": {
        "handoff": "saved handoff", "runId": "run-overflowed", "previousRunId": "run-first",
        "failure": "context overflow twice", "overflowedSession": SESSION}});
    conn.execute(
        "UPDATE manager_task SET task_state='error',status_snapshot='error',terminal_reason='context_overflow',
         progress_json=?1 WHERE background_task_id='worker'",
        params![progress.to_string()],
    )
    .unwrap();
}

/// A worker core stopped because its session ran out of context gets no follow-up run in
/// that session: a run there would overflow again at once. Its items stay pending until
/// an owner prompt moves the worker to a fresh session; when that session's run ends,
/// they go out with the next follow-up launch, built for the fresh session.
#[tokio::test]
async fn a_worker_stopped_for_context_overflow_keeps_its_items_until_a_fresh_session() {
    use prefrontal_core::manager::task_record::FinalizationIntentSpec;
    let f = Fixture::with(context_overflow_stop);
    let wake = f.post("wake", Attention::Wake);
    let target = f
        .store
        .inbox_follow_up_targets()
        .unwrap()
        .into_iter()
        .find(|target| target.task_id == TASK)
        .expect("the stopped worker is still a follow-up target");
    assert_eq!(
        f.launcher()
            .claim_task(&target, 1_000)
            .unwrap()
            .unwrap_err(),
        NoFollowUp::ContextOverflowSession
    );
    for now in [1_000, 70_000] {
        f.step(now).await;
    }
    assert_eq!(
        f.attempts(),
        0,
        "no follow-up run in the overflowed session"
    );
    assert!(
        f.wire.sends().is_empty(),
        "nothing sent to the overflowed session"
    );
    assert_eq!(f.state(&wake), ItemState::Pending);

    // The owner's prompt moves the worker to a fresh session, as core claims it.
    const FRESH: &str = "worker-fresh";
    let progress = json!({"turns": 3, "brocaContextOverflowRevival": {
        "runId": "run-overflowed", "oldSession": SESSION, "newSession": FRESH,
        "effectId": "owner-prompt", "handoff": "saved handoff", "deliveryPending": false,
        "cause": {"kind": "context_overflow_owner_prompt", "provider": "broca",
            "evidence": "owner prompt", "interruptionReason": "context_overflow", "providerHealth": null}}});
    let progress = progress.to_string();
    let claimed = f
        .store
        .claim_follow_up_in_fresh_session(
            TASK,
            f.row_version(),
            &prefrontal_core_store::FreshSessionFollowUp {
                session_id: FRESH,
                substrate_run_json: "{}",
                progress_json: &progress,
            },
            &FinalizationIntentSpec {
                effect_id: "owner-prompt".into(),
                effect_type: "prompt_session".into(),
                target_session: Some(FRESH.into()),
                owner_provider: "broca".into(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: json!({"target_session_id": FRESH}).to_string(),
                next_reconcile_at: 80_000,
                reconcile_deadline: None,
            },
            80_000,
        )
        .unwrap();
    assert!(
        matches!(
            claimed,
            prefrontal_core::manager::store::TaskCasOutcome::Applied { .. }
        ),
        "{claimed:?}"
    );
    assert_eq!(f.state(&wake), ItemState::Pending);
    // The fresh session's run ends resumably; the item goes out with the next launch.
    let rv = f.row_version();
    f.store
        .terminalize_with_intents(
            TASK,
            &terminal("completed", None),
            rv,
            &[],
            false,
            false,
            90_000,
        )
        .unwrap();
    *f.wire.expected_session.lock().unwrap() = Some(FRESH.into());
    f.wire.answer_send(Ok(landed_turn()));
    for now in [91_000, 92_000, 160_000] {
        f.step(now).await;
    }
    let sends = f.wire.sends();
    assert_eq!(sends.len(), 1, "{sends:?}");
    assert!(sends[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("body of wake"));
    let attempt = f
        .store
        .inbox_attempt(&f.item(&wake).attempt_id.unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(attempt.address["session"], FRESH);
    assert_eq!(f.state(&wake), ItemState::Landed);
}
