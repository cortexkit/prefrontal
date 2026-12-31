//! What a switch does with messages that the inbox sent to the old session and
//! has no receipt for.

use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicI64, Ordering},
        Mutex, MutexGuard,
    },
};

use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use cortexkit_role_llm_runner::errors;
use prefrontal_core_store::inbox::{
    InboxContext, InboxResidence, InboxTarget, RUNNER_HEAD_ADAPTER,
};
use serde_json::Value;
use subc_protocol::ErrorBody;
use tokio::sync::Notify;

use super::{
    sealed::world::{self, Rig, Stop, FIRST},
    *,
};
use crate::inbox::{
    family_a::CoreTemplates,
    runner_head::{RunnerHeadAdapter, RunnerHeadSender, RETRACT_UNAVAILABLE},
    scheduler::{InboxObserver, InboxScheduler, NoFamilyRules, TargetActivity, TargetKind},
};
use crate::llm_runner_consumer::catalog_policy::{
    CatalogContinuationTexts, CatalogPolicy, CatalogTrust, CatalogTrustReader,
};

const TEXT: &str = "Sample message";
const MINUTE_MS: i64 = 60_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fate {
    Waiting,
    /// It started a run, whose receipt isn't there yet.
    Started,
    Received,
    Retracted,
}

/// A send as the runner recorded it, under the session it was made in.
#[derive(Clone, Debug)]
pub struct Send {
    session: String,
    send_id: String,
    prompt: String,
    fate: Fate,
}

#[derive(Default)]
pub struct Record {
    /// Whether the runner has `session.send_status`, and `session.retract`.
    status: bool,
    retract: bool,
    /// Whether new sends wait instead of starting a turn.
    busy: bool,
    sends: Vec<Send>,
    asked: usize,
    /// Refuse the next send because the model catalog is withdrawn.
    catalog_withdrawn: bool,
    status_failure: Option<ErrorBody>,
    retract_failure: Option<ErrorBody>,
    /// Stop the driver once the runner took a send back, so that nobody reads
    /// the answer.
    stop_after_retract: bool,
    /// Start a waiting send just before the next retract reaches it.
    starts_before_retract: bool,
    /// Hold the next answer about a send until the test lets it go.
    gate: Option<Arc<Notify>>,
}

/// The runner's side of the inbox. Like the runtime's own sender it reaches
/// whatever session the head's binding names at the time of the call.
pub struct Sends {
    store: Arc<AlfonsoCoreStore>,
    record: Mutex<Record>,
    stopped: Arc<Notify>,
}

impl Sends {
    pub fn new(store: Arc<AlfonsoCoreStore>, stopped: Arc<Notify>) -> Arc<Self> {
        Arc::new(Self {
            store,
            record: Mutex::default(),
            stopped,
        })
    }

    fn record(&self) -> MutexGuard<'_, Record> {
        self.record.lock().unwrap()
    }

    /// The runner declares both calls and is busy, so that sends wait.
    fn hold_sends(&self) {
        let mut record = self.record();
        (record.status, record.retract, record.busy) = (true, true, true);
    }

    fn fates(&self) -> Vec<(String, Fate)> {
        self.record()
            .sends
            .iter()
            .map(|send| (send.session.clone(), send.fate))
            .collect()
    }

    /// The sessions that received the message `name`, once for each time.
    fn receivers(&self, name: &str) -> Vec<String> {
        self.record()
            .sends
            .iter()
            .filter(|send| send.fate == Fate::Received && send.prompt.contains(name))
            .map(|send| send.session.clone())
            .collect()
    }

    fn session(&self, head: &str) -> String {
        let binding = self.store.runner_head_binding(head).unwrap();
        binding.unwrap().native_session
    }
}

fn received() -> Value {
    json!({"state":"active", "run_id":"run", "delivered":{"as":"turn", "ref":"run"}})
}

fn waiting(send_id: &str) -> Value {
    json!({"state":"pending", "submission_id": format!("submission-{send_id}")})
}

#[async_trait::async_trait]
impl RunnerHeadSender for Sends {
    async fn send(&self, head: &str, request: Value) -> Result<Value, ErrorBody> {
        let prompt = request["prompt"].as_str().unwrap().to_owned();
        assert!(prompt.contains(TEXT));
        let session = self.session(head);
        let send_id = request["send_id"].as_str().unwrap().to_owned();
        let mut record = self.record();
        if std::mem::take(&mut record.catalog_withdrawn) {
            return Err(ErrorBody::new(errors::CATALOG_WITHDRAWN, "withdrawn"));
        }
        let (fate, reply) = if record.busy {
            (Fate::Waiting, waiting(&send_id))
        } else {
            (Fate::Received, received())
        };
        record.sends.push(Send {
            session,
            send_id,
            prompt,
            fate,
        });
        Ok(reply)
    }

    async fn queued_status(&self, head: &str, send_id: &str) -> Result<Option<Value>, ErrorBody> {
        let session = self.session(head);
        let gate = {
            let mut record = self.record();
            record.asked += 1;
            record.gate.take()
        };
        if let Some(gate) = gate {
            gate.notified().await;
        }
        let record = self.record();
        if !record.status {
            return Ok(None);
        }
        if let Some(failure) = &record.status_failure {
            return Err(failure.clone());
        }
        let send = record
            .sends
            .iter()
            .find(|send| send.session == session && send.send_id == send_id);
        match send.map(|send| send.fate) {
            None => Err(ErrorBody::new(errors::UNKNOWN_SEND, "no such send")),
            Some(Fate::Waiting) => Ok(Some(waiting(send_id))),
            Some(Fate::Started) => Ok(Some(json!({"state":"active", "run_id":"run"}))),
            Some(Fate::Received) => Ok(Some(received())),
            Some(Fate::Retracted) => Err(ErrorBody::new(errors::SEND_RETRACTED, "taken back")),
        }
    }

    async fn retract(
        &self,
        head: &str,
        submission: &str,
        send_id: &str,
    ) -> Result<Value, ErrorBody> {
        assert_eq!(submission, format!("submission-{send_id}"));
        let session = self.session(head);
        let stop = {
            let mut record = self.record();
            if !record.retract {
                return Err(ErrorBody::new(RETRACT_UNAVAILABLE, "not declared"));
            }
            if let Some(failure) = &record.retract_failure {
                return Err(failure.clone());
            }
            let started = std::mem::take(&mut record.starts_before_retract);
            let send = record
                .sends
                .iter_mut()
                .find(|send| send.session == session && send.send_id == send_id)
                .expect("a send of this session");
            if started {
                send.fate = Fate::Received;
            }
            if send.fate != Fate::Waiting {
                return Ok(json!("already_started"));
            }
            send.fate = Fate::Retracted;
            std::mem::take(&mut record.stop_after_retract)
        };
        if stop {
            self.stopped.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(json!("retracted"))
    }
}

struct Idle;

impl InboxObserver for Idle {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        Some(TargetActivity {
            idle: true,
            boot_id: "test".into(),
            sequence: 1,
            capabilities: json!({}),
        })
    }
}

/// The inbox of one head, delivering through the adapter its driver shares.
struct Inbox<'a> {
    store: &'a Arc<AlfonsoCoreStore>,
    adapter: &'a RunnerHeadAdapter,
    head: &'a str,
    catalog: Option<Arc<CatalogPolicy>>,
}

impl Inbox<'_> {
    fn post(&self) -> String {
        self.post_named("sample")
    }

    fn post_named(&self, name: &str) -> String {
        self.store
            .inbox_insert(
                &InboxContext::core("test", Attention::Wake),
                &InboxTarget::Head(self.head.into()),
                &Notice::new(
                    name,
                    Content::text(format!("{TEXT} {name}")),
                    Attention::Wake,
                ),
                &[],
                crate::clock::now_ms(),
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    /// Send what is due `minutes` from now and let the runner's replies arrive.
    async fn pass(&self, minutes: i64) {
        InboxScheduler::new(
            self.store.clone(),
            Arc::new(Idle),
            Arc::new(CoreTemplates::new(self.store.clone())),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(
            TargetKind::Head,
            RUNNER_HEAD_ADAPTER,
            Arc::new(self.adapter.clone()),
        )
        .with_head_catalog(self.catalog.clone())
        .run_pass(crate::clock::now_ms() + minutes * MINUTE_MS)
        .unwrap();
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
    }

    /// A message that the runner first refused because the model catalog was
    /// withdrawn. The catalog is trusted again, so the message went out a second
    /// time and waits in the session, still bound to the hold of the refusal.
    async fn released_message(&self, sends: &Sends, clock: &AtomicI64) -> String {
        sends.hold_sends();
        sends.record().catalog_withdrawn = true;
        let item = self.post();
        self.pass(2).await;
        assert_eq!(self.state(&item), ItemState::Pending);
        assert_eq!(sends.fates(), []);

        let later = crate::clock::now_ms() + 5 * MINUTE_MS;
        clock.store(later, Ordering::Relaxed);
        let (_, released) = self
            .adapter
            .reconcile_catalog_input(later, None)
            .await
            .unwrap();
        assert!(released, "the catalog hold is released");
        self.pass(10).await;
        assert_eq!(self.state(&item), ItemState::InFlight);
        assert_eq!(sends.fates(), [(FIRST.into(), Fate::Waiting)]);
        let holds = self.store.inbox_head_catalog_holds().unwrap();
        let attempt = self.store.inbox_get(&item).unwrap().unwrap().attempt_id;
        assert!(attempt.is_some());
        assert_eq!(holds.len(), 1);
        assert_eq!(holds[0].claimed_attempt_id, attempt);
        item
    }

    fn state(&self, item: &str) -> ItemState {
        self.store.inbox_get(item).unwrap().unwrap().state
    }
}

#[derive(Clone, Copy, Debug)]
enum History {
    Sealed,
    Copy,
}

const BOTH: [History; 2] = [History::Sealed, History::Copy];

struct NoTrust;

impl CatalogTrustReader for NoTrust {
    fn read(&self) -> Pin<Box<dyn Future<Output = CatalogTrust> + std::marker::Send + '_>> {
        Box::pin(async { CatalogTrust::Unavailable })
    }
}

struct Trusted;

impl CatalogTrustReader for Trusted {
    fn read(&self) -> Pin<Box<dyn Future<Output = CatalogTrust> + std::marker::Send + '_>> {
        Box::pin(async {
            CatalogTrust::Verified {
                id: "trusted".into(),
            }
        })
    }
}

/// A policy whose catalog is trusted at every check, and the clock that says
/// when a check is due.
fn trusted_catalog() -> (Arc<CatalogPolicy>, Arc<AtomicI64>) {
    let clock = Arc::new(AtomicI64::new(crate::clock::now_ms()));
    let now = clock.clone();
    let policy = CatalogPolicy::with_clock(
        Arc::new(Trusted),
        CatalogContinuationTexts::standard(),
        move || now.load(Ordering::Relaxed),
    );
    (Arc::new(policy), clock)
}

/// Both kinds of switch, with and without the catalog policy, which reads a
/// runner's answers its own way first.
fn every_rig() -> Vec<(History, Rig)> {
    let policy = || {
        Arc::new(CatalogPolicy::new(
            Arc::new(NoTrust),
            CatalogContinuationTexts::standard(),
        ))
    };
    BOTH.into_iter()
        .flat_map(|history| {
            [None, Some(policy())].map(|catalog| (history, Rig::with_catalog("opencode2", catalog)))
        })
        .collect()
}

impl Rig {
    fn inbox(&self) -> Inbox<'_> {
        Inbox {
            store: &self.store,
            adapter: &self.adapter,
            head: world::HEAD,
            catalog: self.catalog.clone(),
        }
    }

    /// A message that the old session accepted and that waits there.
    async fn waiting_message(&self) -> String {
        self.sends.hold_sends();
        let item = self.inbox().post();
        self.inbox().pass(2).await;
        assert_eq!(self.sends.fates(), [(FIRST.into(), Fate::Waiting)]);
        assert_eq!(self.inbox().state(&item), ItemState::InFlight);
        item
    }

    fn begin(&self, history: History) {
        self.begin_as(ID, history);
    }

    fn begin_as(&self, id: &str, history: History) {
        let binding = self.binding();
        let now = self.registry.now();
        let started = match history {
            History::Sealed => self.store.start_sealed_runner_head_switch(
                id,
                world::HEAD,
                Some(&binding),
                "claude-code",
                &model(),
                now,
            ),
            History::Copy => self.store.start_app_runner_head_switch(
                id,
                world::HEAD,
                Some(&binding),
                "claude-code",
                &model(),
                now,
            ),
        };
        assert!(matches!(
            started.unwrap(),
            StartSwitch::Sealing | StartSwitch::Held
        ));
    }

    fn ended(&self) -> HarnessSwitch {
        self.store.runner_head_switch(ID).unwrap().unwrap()
    }

    fn calls(&self, name: &str) -> usize {
        let state = self.world.state();
        state.calls.iter().filter(|call| *call == name).count()
    }

    /// The first call of a switch after its hold step.
    fn left_hold(&self) -> bool {
        self.calls("export") + self.calls("wrap_up") + self.calls("translate") > 0
    }
}

#[tokio::test(start_paused = true)]
async fn a_message_received_in_the_last_turn_is_not_sent_again() {
    for (history, rig) in every_rig() {
        let item = rig.waiting_message().await;
        rig.sends.record().sends[0].fate = Fate::Received;
        rig.sends.record().busy = false;
        rig.begin(history);
        rig.drive(ID, |_| {}).await;
        // The old chat had it before it was frozen, so it moves with the chat.
        assert_eq!(rig.ended().state, SwitchState::Done, "{history:?}");
        rig.inbox().pass(60).await;
        assert_eq!(rig.inbox().state(&item), ItemState::Landed);
        assert_eq!(rig.sends.fates(), [(FIRST.into(), Fate::Received)]);
        assert_eq!(rig.alarms(), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_waiting_message_goes_to_the_new_session_exactly_once() {
    for (history, rig) in every_rig() {
        let item = rig.waiting_message().await;
        rig.begin(history);
        rig.drive(ID, |_| {}).await;
        let row = rig.ended();
        assert_eq!(row.state, SwitchState::Done, "{history:?}");
        assert_eq!(rig.sends.fates(), [(FIRST.into(), Fate::Retracted)]);
        assert_eq!(rig.inbox().state(&item), ItemState::Pending);

        rig.sends.record().busy = false;
        rig.inbox().pass(60).await;
        rig.inbox().pass(120).await;
        let new = row.destination.unwrap().native_session;
        assert_eq!(
            rig.sends.fates(),
            [(FIRST.into(), Fate::Retracted), (new, Fate::Received)],
            "{history:?}"
        );
        assert_eq!(rig.inbox().state(&item), ItemState::Landed);
        assert_eq!(rig.alarms(), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_message_posted_during_the_second_preparation_goes_only_to_the_new_session() {
    let configure = |rig: &Rig| {
        rig.world
            .state()
            .checks
            .push_back(MoveCheck::Refused(MoveCheckRefusal {
                obstacles: vec![json!({"code": "first_request_too_large"})],
                truncated: false,
            }));
        rig.begin(History::Sealed);
    };
    let baseline = Rig::new();
    configure(&baseline);
    baseline.drive(ID, |_| {}).await;
    let second_import = baseline
        .world
        .state()
        .calls
        .iter()
        .rposition(|call| call == "import")
        .unwrap()
        + 1;

    let rig = Rig::new();
    configure(&rig);
    rig.world.state().stop = Some((second_import, Stop::BeforeTheReplyArrived));
    let item = std::cell::OnceCell::new();
    rig.drive(ID, |rig| {
        assert!(rig.held());
        let id = rig.inbox().post();
        assert_eq!(rig.inbox().state(&id), ItemState::Pending);
        item.set(id).unwrap();
    })
    .await;
    let row = rig.ended();
    assert_eq!(row.state, SwitchState::Done);
    let destination = row.destination.unwrap().native_session;
    rig.inbox().pass(60).await;
    rig.inbox().pass(120).await;
    assert_eq!(rig.sends.fates(), [(destination, Fate::Received)]);
    assert_eq!(rig.inbox().state(item.get().unwrap()), ItemState::Landed);
}

#[tokio::test(start_paused = true)]
async fn after_an_abort_a_waiting_message_goes_to_the_old_session_exactly_once() {
    let rig = Rig::new();
    let item = rig.waiting_message().await;
    rig.world.state().import_refusal = Some("sealed_part_unreadable");
    rig.begin(History::Sealed);
    rig.drive(ID, |_| {}).await;
    assert_eq!(rig.ended().state, SwitchState::Aborted);
    rig.sends.record().busy = false;
    rig.inbox().pass(60).await;
    rig.inbox().pass(120).await;
    assert_eq!(
        rig.sends.fates(),
        [
            (FIRST.into(), Fate::Retracted),
            (FIRST.into(), Fate::Received)
        ]
    );
    assert_eq!(rig.inbox().state(&item), ItemState::Landed);
}

#[tokio::test(start_paused = true)]
async fn an_unsealed_freeze_thaws_the_old_chat_and_delivers_waiting_messages_once() {
    let rig = Rig::new();
    let item = rig.waiting_message().await;
    rig.world.state().size = 0;
    rig.begin(History::Sealed);
    rig.drive(ID, |_| {}).await;

    let row = rig.ended();
    assert_eq!(row.state, SwitchState::Aborted);
    let stop = row.app.unwrap().stopped.unwrap();
    assert_eq!(stop.code, SwitchStopCode::SealedHistoryUnavailable);
    assert!(stop.message.contains("the Fonso stays where it is"));
    assert_eq!(rig.calls("abort"), 1);
    assert_eq!(rig.calls("copy_freeze") + rig.calls("translate"), 0);
    rig.assert_running_only(FIRST);

    rig.sends.record().busy = false;
    rig.inbox().pass(60).await;
    rig.inbox().pass(120).await;
    assert_eq!(
        rig.sends.fates(),
        [
            (FIRST.into(), Fate::Retracted),
            (FIRST.into(), Fate::Received)
        ]
    );
    assert_eq!(rig.inbox().state(&item), ItemState::Landed);
    assert_eq!(rig.alarms(), 0);
}

/// Two messages that went out one after the other, both without a receipt.
#[tokio::test(start_paused = true)]
async fn every_open_send_is_settled_and_not_only_the_oldest() {
    use Fate::*;
    for fates in [[Waiting, Waiting], [Received, Waiting], [Waiting, Received]] {
        for (history, rig) in every_rig() {
            let case = format!("{fates:?} {history:?}");
            let names = ["older", "newer"];
            rig.sends.hold_sends();
            let mut items = Vec::new();
            // The second one may pass the first only after a quarter of an hour.
            for (name, minutes) in names.into_iter().zip([2, 20]) {
                items.push(rig.inbox().post_named(name));
                rig.inbox().pass(minutes).await;
            }
            assert_eq!(rig.sends.fates().len(), 2, "{case}");
            for (send, fate) in rig.sends.record().sends.iter_mut().zip(fates) {
                send.fate = fate;
            }

            rig.begin(history);
            rig.drive(ID, |_| {}).await;
            for ((item, (_, now)), was) in items.iter().zip(rig.sends.fates()).zip(fates) {
                let (fate, state) = match was {
                    Received => (Received, ItemState::Landed),
                    _ => (Retracted, ItemState::Pending),
                };
                assert_eq!((now, rig.inbox().state(item)), (fate, state), "{case}");
            }
            assert_eq!(rig.ended().state, SwitchState::Done, "{case}");
            let new = rig.binding().native_session;
            assert_ne!(new, FIRST, "{case}");

            rig.sends.record().busy = false;
            rig.inbox().pass(60).await;
            rig.inbox().pass(120).await;
            for (name, was) in names.into_iter().zip(fates) {
                let session = if was == Received { FIRST } else { &new };
                assert_eq!(rig.sends.receivers(name), [session], "{case} {name}");
            }
            assert_eq!(rig.alarms(), 0, "{case}");
        }
    }
}

/// A hold that stays bound to the settled send would keep the head's inbox
/// closed after the abort.
#[tokio::test(start_paused = true)]
async fn a_send_that_returns_gives_up_its_catalog_hold() {
    for known in [true, false] {
        let (policy, clock) = trusted_catalog();
        let rig = Rig::with_catalog("opencode2", Some(policy));
        let item = rig.inbox().released_message(&rig.sends, &clock).await;
        if !known {
            rig.sends.record().sends.clear();
        }
        rig.world.state().import_refusal = Some("sealed_part_unreadable");
        rig.begin(History::Sealed);
        rig.drive(ID, |_| {}).await;
        assert_eq!(rig.ended().state, SwitchState::Aborted);
        assert!(rig.left_hold());
        rig.sends.record().busy = false;
        rig.inbox().pass(60).await;
        rig.inbox().pass(120).await;
        assert_eq!(rig.inbox().state(&item), ItemState::Landed, "{known}");
        assert_eq!(rig.sends.receivers(TEXT), [FIRST], "{known}");
        assert_eq!(rig.alarms(), 0);
    }
}

/// Without a catalog policy the hold can't be given up, and it keeps the head's
/// inbox closed. A message taken back now would stay there after an abort, while
/// the old session still delivers it.
#[tokio::test(start_paused = true)]
async fn a_send_bound_to_a_catalog_hold_stays_where_it_is_without_a_policy() {
    for history in BOTH {
        let rig = Rig::new();
        let (policy, clock) = trusted_catalog();
        let earlier = Inbox {
            store: &rig.store,
            adapter: &RunnerHeadAdapter::new(rig.store.clone(), rig.sends.clone())
                .with_head_catalog(Some(policy.clone())),
            head: world::HEAD,
            catalog: Some(policy),
        };
        let item = earlier.released_message(&rig.sends, &clock).await;
        rig.begin(history);
        rig.drive(ID, |_| {}).await;
        let row = rig.ended();
        assert_eq!(rig.sends.fates(), [(FIRST.into(), Fate::Waiting)]);
        assert_eq!(rig.inbox().state(&item), ItemState::InFlight);
        assert_eq!(row.state, SwitchState::Aborted, "{history:?}");
        let stopped = row.app.unwrap().stopped.unwrap();
        assert_eq!(stopped.code, SwitchStopCode::OwnerUnreachable);
        assert!(!rig.left_hold(), "{history:?}");
    }
}

/// The new session answers the same way for every send of the old one, so this
/// answer counts only while the binding is still the old one.
#[tokio::test(start_paused = true)]
async fn a_send_the_old_session_does_not_know_returns_to_the_inbox() {
    for (history, rig) in every_rig() {
        let item = rig.waiting_message().await;
        rig.sends.record().sends.clear();
        rig.begin(history);
        rig.drive(ID, |_| {}).await;
        let row = rig.ended();
        assert_eq!(row.state, SwitchState::Done, "{history:?}");
        assert_eq!(rig.inbox().state(&item), ItemState::Pending);
        rig.sends.record().busy = false;
        rig.inbox().pass(60).await;
        let new = row.destination.unwrap().native_session;
        assert_eq!(rig.sends.fates(), [(new, Fate::Received)], "{history:?}");
        assert_eq!(rig.alarms(), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn an_answer_that_proves_nothing_keeps_the_switch_waiting() {
    for (history, rig) in every_rig() {
        let item = rig.waiting_message().await;
        rig.sends.record().sends[0].fate = Fate::Started;
        rig.begin(history);
        let task = rig.registry.spawn_or_signal(ID).unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(rig.ended().app.unwrap().step, SwitchStep::Hold);
        assert!(!rig.left_hold(), "{history:?}");
        assert_eq!(rig.inbox().state(&item), ItemState::InFlight);
        rig.sends.record().sends[0].fate = Fate::Received;
        task.await.unwrap();
        assert_eq!(rig.ended().state, SwitchState::Done, "{history:?}");
        assert_eq!(rig.inbox().state(&item), ItemState::Landed);
    }
}

/// A turn that waits for its account's quota has notices queued behind it, and the
/// switch ends that turn. The notices have to be back before that: otherwise the old
/// chat begins its next turn with them.
#[tokio::test(start_paused = true)]
async fn queued_messages_come_back_before_a_turn_that_waits_for_quota_is_ended() {
    let begin = |rig: &Rig| {
        rig.world.state().account_pause = Some(SealedFreeze::Paused("account_limit".into()));
        rig.begin(History::Sealed);
    };
    let baseline = Rig::new();
    begin(&baseline);
    baseline.drive(ID, |_| {}).await;
    let ends_the_turn = baseline
        .world
        .state()
        .calls
        .iter()
        .position(|call| call == "end_account_wait")
        .unwrap()
        + 1;

    let rig = Rig::new();
    let item = rig.waiting_message().await;
    begin(&rig);
    rig.world.state().stop = Some((ends_the_turn, Stop::BeforeTheOwnerActed));
    let checked = std::cell::Cell::new(false);
    rig.drive(ID, |rig| {
        assert_eq!(rig.sends.fates(), [(FIRST.into(), Fate::Retracted)]);
        checked.set(true);
    })
    .await;
    assert!(checked.get());
    let row = rig.ended();
    assert_eq!(row.state, SwitchState::Done);
    let new = row.destination.unwrap().native_session;
    rig.sends.record().busy = false;
    rig.inbox().pass(60).await;
    rig.inbox().pass(120).await;
    assert_eq!(rig.sends.receivers(TEXT), [new.as_str()]);
    assert_eq!(rig.inbox().state(&item), ItemState::Landed);
}

/// The runner reported the send as waiting and then started it before the
/// retract arrived.
#[tokio::test(start_paused = true)]
async fn a_message_the_runner_does_not_give_back_is_not_sent_again() {
    for (history, rig) in every_rig() {
        let item = rig.waiting_message().await;
        rig.sends.record().starts_before_retract = true;
        rig.begin(history);
        rig.drive(ID, |_| {}).await;
        assert_eq!(rig.ended().state, SwitchState::Done, "{history:?}");
        rig.sends.record().busy = false;
        rig.inbox().pass(60).await;
        assert_eq!(rig.sends.fates(), [(FIRST.into(), Fate::Received)]);
        assert_eq!(rig.inbox().state(&item), ItemState::Landed);
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_answer_is_asked_for_again_and_the_switch_waits() {
    for (history, status) in BOTH.into_iter().zip([true, false]) {
        let rig = Rig::new();
        let item = rig.waiting_message().await;
        let failure = ErrorBody::new("open_failed", "nothing was written");
        if status {
            rig.sends.record().status_failure = Some(failure);
        } else {
            rig.sends.record().retract_failure = Some(failure);
        }
        rig.sends.record().asked = 0;
        rig.begin(history);
        let task = rig.registry.spawn_or_signal(ID).unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        let row = rig.ended();
        let app = row.app.unwrap();
        assert_eq!(app.step, SwitchStep::Hold, "{history:?}");
        assert_eq!(app.steps[&SwitchStep::Hold], SwitchStepState::Waiting);
        let transport = &app.progress.unwrap()["owner_transport"];
        assert_eq!(transport["call"], "settle_sends");
        assert_eq!(transport["module"], "thalamus-harness");
        assert_eq!(transport["owner_code"], "open_failed");
        assert!(rig.sends.record().asked > 2, "{history:?}");
        assert!(!rig.left_hold(), "{history:?}");
        assert_eq!(rig.inbox().state(&item), ItemState::InFlight);

        rig.sends.record().status_failure = None;
        rig.sends.record().retract_failure = None;
        task.await.unwrap();
        assert_eq!(rig.ended().state, SwitchState::Done, "{history:?}");
        assert_eq!(rig.sends.fates(), [(FIRST.into(), Fate::Retracted)]);
        assert_eq!(rig.inbox().state(&item), ItemState::Pending);
    }
}

#[tokio::test(start_paused = true)]
async fn a_runner_that_never_answers_stops_the_switch_after_ten_minutes() {
    for history in BOTH {
        let rig = Rig::new();
        let item = rig.waiting_message().await;
        rig.sends.record().status_failure = Some(ErrorBody::new("restarting", "not now"));
        rig.begin(history);
        let started = tokio::time::Instant::now();
        rig.drive(ID, |_| {}).await;
        let minutes = started.elapsed().as_secs() / 60;
        assert_eq!(minutes, 10, "{history:?}");
        let row = rig.ended();
        assert_eq!(row.state, SwitchState::Aborted);
        let stopped = row.app.unwrap().stopped.unwrap();
        assert_eq!(stopped.code, SwitchStopCode::OwnerUnreachable);
        assert_eq!(stopped.detail.unwrap()["call"], "settle_sends");
        assert!(!rig.left_hold() && !rig.held(), "{history:?}");
        // The send is as open as before, for the followers to settle.
        assert_eq!(rig.sends.fates(), [(FIRST.into(), Fate::Waiting)]);
        assert_eq!(rig.inbox().state(&item), ItemState::InFlight);
    }
}

#[tokio::test(start_paused = true)]
async fn a_runner_without_these_calls_switches_as_before() {
    for history in BOTH {
        for status in [false, true] {
            let rig = Rig::new();
            let item = rig.waiting_message().await;
            rig.sends.record().status = status;
            rig.sends.record().retract = false;
            rig.begin(history);
            rig.drive(ID, |_| {}).await;
            assert_eq!(rig.ended().state, SwitchState::Done, "{history:?} {status}");
            assert_eq!(rig.sends.fates(), [(FIRST.into(), Fate::Waiting)]);
            assert_eq!(rig.inbox().state(&item), ItemState::InFlight);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_restart_after_the_retract_still_delivers_exactly_once() {
    for answer_lost in [true, false] {
        let rig = Rig::new();
        let item = rig.waiting_message().await;
        if answer_lost {
            rig.sends.record().stop_after_retract = true;
        } else {
            // The source answers the freeze four times; the export is next.
            rig.world.state().stop = Some((6, Stop::BeforeTheOwnerActed));
        }
        rig.begin(History::Sealed);
        rig.drive(ID, |rig| {
            assert_eq!(rig.sends.fates(), [(FIRST.into(), Fate::Retracted)]);
            let state = rig.store.inbox_get(&item).unwrap().unwrap().state;
            let expected = if answer_lost {
                ItemState::InFlight
            } else {
                ItemState::Pending
            };
            assert_eq!(state, expected);
            assert_eq!(rig.binding().native_session, FIRST);
        })
        .await;
        assert!(!rig.sends.record().stop_after_retract);
        assert!(rig.world.state().stop.is_none());
        let row = rig.ended();
        assert_eq!(row.state, SwitchState::Done);
        rig.sends.record().busy = false;
        rig.inbox().pass(60).await;
        let new = row.destination.unwrap().native_session;
        assert_eq!(
            rig.sends.fates(),
            [(FIRST.into(), Fate::Retracted), (new, Fate::Received)],
            "{answer_lost}"
        );
        assert_eq!(rig.inbox().state(&item), ItemState::Landed);
    }
}

/// The follower has asked and the switch wants the send: the switch waits for
/// it. While the switch works, a follower's pass leaves the send alone.
#[tokio::test(start_paused = true)]
async fn a_switch_and_a_follower_never_work_on_a_send_at_once() {
    let rig = Rig::new();
    let item = rig.waiting_message().await;
    let epoch = 1;
    let now = crate::clock::now_ms() + MINUTE_MS;
    rig.sends.record().asked = 0;

    let gate = Arc::new(Notify::new());
    rig.sends.record().gate = Some(gate.clone());
    let settle = || rig.adapter.settle_open_sends(world::HEAD, epoch, now);
    let (followed, ()) = tokio::join!(biased; rig.adapter.reconcile_queued(now), async {
        assert_eq!(rig.sends.record().asked, 1);
        let waited = tokio::time::timeout(Duration::from_secs(5), settle()).await;
        assert!(waited.is_err(), "the switch overtook a follower");
        assert_eq!(rig.sends.record().asked, 1);
        gate.notify_one();
    });
    followed.unwrap();

    let gate = Arc::new(Notify::new());
    rig.sends.record().gate = Some(gate.clone());
    let (settled, ()) = tokio::join!(biased; settle(), async {
        assert_eq!(rig.sends.record().asked, 2);
        rig.adapter.reconcile_queued(now + MINUTE_MS).await.unwrap();
        assert_eq!(rig.sends.record().asked, 2, "a follower joined the switch");
        gate.notify_one();
    });
    assert_eq!(settled.unwrap(), None);
    assert_eq!(rig.sends.fates(), [(FIRST.into(), Fate::Retracted)]);
    assert_eq!(rig.inbox().state(&item), ItemState::Pending);
}

/// A message that stays in the old chat's queue would start its next turn there, and
/// some runners report themselves busy for as long as it waits.
#[tokio::test(start_paused = true)]
async fn a_message_that_waits_in_the_old_chat_is_taken_back_before_its_turn_ends() {
    let mut f = Fixture::new();
    f.sends.hold_sends();
    let item = f.inbox().post();
    f.inbox().pass(2).await;
    let task = f.start("claude-code");
    let busy = |code: &str| {
        Ok(Freeze::Busy(Some(FreezeBlocker {
            code: code.into(),
            ..tool_call_blocker()
        })))
    };
    f.freeze(busy("tool_call_in_flight")).await;
    let next = f.call().await;
    assert_eq!(f.sends.fates(), [(OLD.into(), Fate::Retracted)]);
    assert_eq!(f.inbox().state(&item), ItemState::Pending);
    let Call::Freeze(reply) = next else {
        panic!("expected the next freeze")
    };
    assert!(reply.send(Ok(Freeze::Frozen)).is_ok());
    f.anchor().await;
    assert!(!f.app().attempted_calls.contains(&SwitchCall::SettleSends));
    crash(task).await;
}

/// Until the call returns, the runner may not know the send yet, and its
/// `unknown_send` would bring the message back while it is still on its way.
#[tokio::test(start_paused = true)]
async fn a_send_whose_call_has_not_returned_is_not_asked_about() {
    let mut f = Fixture::new();
    f.sends.hold_sends();
    f.in_flight_send();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Busy(Some(FreezeBlocker {
        code: "send_queued".into(),
        ..tool_call_blocker()
    }))))
    .await;
    let Call::Freeze(_) = f.call().await else {
        panic!("expected the next freeze")
    };
    assert_eq!(f.sends.record().asked, 0);
    crash(task).await;
}

impl Fixture {
    fn inbox(&self) -> Inbox<'_> {
        Inbox {
            store: &self.store,
            adapter: &self.adapter,
            head: HEAD,
            catalog: None,
        }
    }
}
