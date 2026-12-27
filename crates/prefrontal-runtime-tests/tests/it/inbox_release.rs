//! Release records and turns after a runner head's do-not-disturb episode.
//! The real runner adapter sends to a scripted transport; tests settle pending
//! queue receipts explicitly so delivery and acceptance remain distinct.

use super::runner_head_fixture::{adopt, flush, Runner};
use async_trait::async_trait;
use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core_module::inbox::recovery::recover_on_boot;
use prefrontal_core_module::inbox::release::{
    render_release, NoQuietHours, ReleaseDriver, RELEASE_CAP_BYTES, RELEASE_COUNT_LINES,
};
use prefrontal_core_module::inbox::render::EmptyTemplateCatalog;
use prefrontal_core_module::inbox::runner_head::RunnerHeadAdapter;
use prefrontal_core_module::inbox::scheduler::{
    DeliveryOutcome, InboxAdapter, InboxObserver, InboxScheduler, NoFamilyRules, TargetActivity,
    TargetKind,
};
use prefrontal_core_store::{
    flow_install::FlowBoardStamp, inbox::*, open_migrated_for_tests, production_descriptor,
    AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

const HEAD: &str = "head-a";
const T0: i64 = 1_000_000;

fn head() -> InboxTarget {
    InboxTarget::Head(HEAD.into())
}

fn own() -> DndLayerKey {
    DndLayerKey::AgentSelf(HEAD.into())
}

fn core(family: &str) -> InboxContext {
    InboxContext::core(family, Attention::Wake)
}

/// A user message: the trusted route marks it DND-exempt.
fn user() -> InboxContext {
    InboxContext::core("user_message", Attention::Wake).with_source(json!({}), true)
}

fn notice(key: &str, attention: Attention) -> Notice {
    Notice::new(key, Content::text(format!("body of {key}")), attention)
}

/// Adopted runner heads do not expose local activity to the scheduler.
struct Observer;
impl Observer {
    fn new() -> Arc<Self> {
        Arc::new(Self)
    }
}
impl InboxObserver for Observer {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        None
    }
}

/// Records every rendering the driver hands to the adapter, then delegates.
struct Recording {
    inner: Arc<RunnerHeadAdapter>,
    renders: Mutex<Vec<String>>,
}

impl InboxAdapter for Recording {
    fn wire_request(&self, attempt: &InboxAttempt, bytes: &[u8]) -> Value {
        self.renders
            .lock()
            .unwrap()
            .push(String::from_utf8(bytes.to_vec()).unwrap());
        self.inner.wire_request(attempt, bytes)
    }

    fn send(&self, attempt: &InboxAttempt) {
        self.inner.send(attempt)
    }
}

fn open(dir: &ScratchDir) -> Arc<AlfonsoCoreStore> {
    Arc::new(
        open_migrated_for_tests(&production_descriptor(
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    )
}

struct Fixture {
    dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
    observer: Arc<Observer>,
    runner: Arc<Runner>,
    answers: Mutex<VecDeque<Option<ReceiptOutcome>>>,
    handled: Mutex<usize>,
    adapter: Arc<RunnerHeadAdapter>,
}

impl Fixture {
    fn new(harness: &str) -> Self {
        let dir = ScratchDir::new("inbox-release");
        let store = open(&dir);
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        conn.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('test-machine','local','local')", []).unwrap();
        let _ = harness;
        adopt(&store, HEAD, "session-a", dir.path().to_str().unwrap());
        store
            .record_runner_head_observation(
                &store.runner_head_binding(HEAD).unwrap().unwrap(),
                &prefrontal_core_store::runner_head::RunnerHeadObservation {
                    busy: Some(true),
                    ..Default::default()
                },
            )
            .unwrap();
        Self::assemble(dir, store, conn, Observer::new())
    }

    fn assemble(
        dir: ScratchDir,
        store: Arc<AlfonsoCoreStore>,
        conn: Connection,
        observer: Arc<Observer>,
    ) -> Self {
        let runner = Arc::new(Runner::default());
        let adapter = Arc::new(RunnerHeadAdapter::new(store.clone(), runner.clone()));
        Self {
            dir,
            store,
            conn,
            observer,
            runner,
            answers: Default::default(),
            handled: Default::default(),
            adapter,
        }
    }

    /// A module restart: every in-memory executor is gone, a new store handle
    /// is opened, and startup recovery runs before any pass.
    fn restart(self, now: i64) -> Self {
        let Self {
            dir,
            store,
            conn,
            observer,
            runner,
            adapter,
            ..
        } = self;
        drop(adapter);
        drop(runner);
        drop(store);
        let store = open(&dir);
        let f = Self::assemble(dir, store, conn, observer);
        recover_on_boot(&f.store, now).unwrap();
        f
    }

    fn driver_with(&self, adapter: Arc<dyn InboxAdapter>) -> ReleaseDriver {
        ReleaseDriver::new(
            Arc::clone(&self.store),
            self.observer.clone(),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(NoQuietHours),
        )
        .with_adapter(RUNNER_HEAD_ADAPTER, adapter)
    }

    fn driver(&self) -> ReleaseDriver {
        self.driver_with(self.adapter.clone())
    }

    fn scheduler(&self) -> InboxScheduler {
        let adapter: Arc<dyn InboxAdapter> = self.adapter.clone();
        InboxScheduler::new(
            Arc::clone(&self.store),
            self.observer.clone(),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(TargetKind::Head, RUNNER_HEAD_ADAPTER, adapter)
    }

    /// One production-shaped pass: the release driver (which commits due
    /// expiry writes first), the generic scheduler, then the head adapter's
    /// dispatch and status mapping.
    async fn pass(&self, now: i64) {
        self.driver().run_pass(now).unwrap();
        self.scheduler().run_pass(now).unwrap();
        self.tick(now).await;
    }

    fn runner_busy(&self, busy: bool) {
        self.store
            .record_runner_head_observation(
                &self.store.runner_head_binding(HEAD).unwrap().unwrap(),
                &prefrontal_core_store::runner_head::RunnerHeadObservation {
                    busy: Some(busy),
                    ..Default::default()
                },
            )
            .unwrap();
    }

    fn answer(&self, outcome: Option<ReceiptOutcome>) {
        self.answers.lock().unwrap().push_back(outcome);
    }

    fn lands(&self) {
        self.answer(Some(ReceiptOutcome::Landed));
    }

    async fn tick(&self, now: i64) {
        let ids: Vec<_> = self
            .attempts()
            .into_iter()
            .filter(|a| a.phase == AttemptPhase::Sending)
            .map(|a| a.attempt_id)
            .collect();
        flush(&self.store, &ids).await;
        let calls = self.calls();
        let mut handled = self.handled.lock().unwrap();
        for (attempt, _) in &calls[*handled..] {
            if let Some(Some(outcome)) = self.answers.lock().unwrap().pop_front() {
                self.store.inbox_receipt(attempt, &outcome, now).unwrap();
            }
        }
        *handled = calls.len();
    }

    fn calls(&self) -> Vec<(String, Value)> {
        self.runner
            .sends
            .lock()
            .unwrap()
            .iter()
            .map(|(_, request)| {
                let attempt = self
                    .store
                    .inbox_attempt_by_send_id(request["send_id"].as_str().unwrap())
                    .unwrap()
                    .unwrap();
                (attempt.attempt_id, request.clone())
            })
            .collect()
    }

    fn post_at(&self, context: InboxContext, notice: Notice, now: i64) -> String {
        self.store
            .inbox_insert(&context, &head(), &notice, &[], now)
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    fn post(&self, family: &str, key: &str, attention: Attention) -> String {
        self.post_at(core(family), notice(key, attention), T0)
    }

    fn set(&self, key: &DndLayerKey, until: i64, now: i64) -> DndSetReply {
        self.store.inbox_dnd_set(key, until, now).unwrap().unwrap()
    }

    fn clear(&self, key: &DndLayerKey, now: i64) -> DndChange {
        self.store.inbox_dnd_clear(key, now).unwrap()
    }

    fn releases(&self) -> Vec<InboxRelease> {
        self.store.inbox_releases(HEAD).unwrap()
    }

    fn release(&self, id: &str) -> InboxRelease {
        self.store.inbox_release(id).unwrap().unwrap()
    }

    fn item(&self, id: &str) -> InboxItem {
        self.store.inbox_get(id).unwrap().unwrap()
    }

    fn attempt(&self, id: &str) -> InboxAttempt {
        self.store.inbox_attempt(id).unwrap().unwrap()
    }

    fn attempts(&self) -> Vec<InboxAttempt> {
        let ids = self
            .conn
            .prepare("SELECT attempt_id FROM inbox_attempt ORDER BY created_at_ms,rowid")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        ids.iter().map(|id| self.attempt(id)).collect()
    }

    fn release_attempts(&self) -> Vec<InboxAttempt> {
        self.attempts()
            .into_iter()
            .filter(|attempt| attempt.trigger == ClaimTrigger::Release)
            .collect()
    }

    fn text(&self, attempt_id: &str) -> String {
        String::from_utf8(self.attempt(attempt_id).bytes.unwrap()).unwrap()
    }

    fn alarms(&self) -> i64 {
        self.conn
            .query_row(
                "SELECT count(*) FROM inbox_alarm WHERE kind='stale_release_receipt'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }

    fn receipt(&self, attempt_id: &str, outcome: ReceiptOutcome, now: i64) {
        self.store.inbox_receipt(attempt_id, &outcome, now).unwrap();
    }

    /// The single open record of the head, claimed for an idle head.
    fn claim_open(&self, now: i64) -> ClaimedInbox {
        let open = self.store.inbox_open_releases().unwrap();
        assert_eq!(open.len(), 1, "{open:?}");
        match self.driver().claim(&open[0], now).unwrap() {
            Ok(claimed) => claimed,
            Err(reason) => panic!("no release claim: {reason:?}"),
        }
    }

    fn ready(&self, now: i64) -> InboxAttempt {
        let claimed = self.claim_open(now);
        self.driver().commit(claimed, now).unwrap().expect("ready")
    }
}

fn landing(item: &InboxItem) -> (ItemState, Option<&str>) {
    (item.state.clone(), item.landing_kind.as_deref())
}

mod quiet_release_regressions {
    use super::*;

    async fn ordinary_ride(f: &Fixture, now: i64) {
        f.post("completion", "ordinary-wake", Attention::Wake);
        let pending = f
            .scheduler()
            .claim_target(&head(), false, now)
            .unwrap()
            .unwrap();
        assert_eq!(pending.claimed.attempt.trigger, ClaimTrigger::Wake);
        let outcome = f.scheduler().deliver(pending, now).unwrap();
        let DeliveryOutcome::Sent { attempt_id } = outcome else {
            panic!("ordinary delivery was not sent: {outcome:?}");
        };
        f.tick(now).await;
        f.receipt(&attempt_id, ReceiptOutcome::Landed, now + 1);
    }

    async fn quiet_episode(key: DndLayerKey) {
        let f = Fixture::new(RUNNER_HEAD_ADAPTER);
        f.set(&key, T0 + 1_000, T0);
        let ride = f.post("status", "ride", Attention::Ride);
        let silent = f.post("status", "silent", Attention::Silent);
        f.clear(&key, T0 + 10);
        assert!(
            f.releases().is_empty(),
            "quiet items must not reserve a release"
        );
        f.pass(T0 + 20).await;
        assert!(
            f.attempts().is_empty(),
            "quiet items cannot start an idle turn"
        );
        // Reproduce a quiet reservation left by a binary predating the wake gate.
        f.conn.execute("INSERT INTO inbox_release(release_id,agent_id,episode_id,episode_end_ms,state,created_at_ms)
            SELECT 'legacy-quiet',agent_id,episode_id,ended_at_ms,'pending',ended_at_ms FROM inbox_dnd_interval", []).unwrap();
        for id in [&ride, &silent] {
            f.conn.execute("INSERT INTO inbox_release_member(release_id,item_id) VALUES('legacy-quiet',?1)", [id]).unwrap();
        }
        assert_eq!(f.driver().run_pass(T0 + 21).unwrap().closed, 1);
        assert_eq!(f.release("legacy-quiet").state, ReleaseState::Closed);
        assert!(f.attempts().is_empty());
        ordinary_ride(&f, T0 + 30).await;
        assert!(f.release_attempts().is_empty());
        for id in [&ride, &silent] {
            assert_eq!(landing(&f.item(id)), (ItemState::Landed, Some("body")));
        }
        assert_eq!(f.attempts().len(), 1);
    }

    #[tokio::test]
    async fn move_hold_quiet_items_return_to_ordinary_delivery() {
        quiet_episode(DndLayerKey::MoveHold(HEAD.into())).await;
    }

    #[tokio::test]
    async fn user_dnd_quiet_items_return_to_ordinary_delivery() {
        quiet_episode(DndLayerKey::UserFleet).await;
    }

    #[tokio::test]
    async fn move_hold_wake_and_two_rides_keep_one_release_and_name_the_ended_layers() {
        for extra in [None, Some(DndLayerKey::UserFleet), Some(own())] {
            let f = Fixture::new(RUNNER_HEAD_ADAPTER);
            let hold = DndLayerKey::MoveHold(HEAD.into());
            f.set(&hold, T0 + 1_000, T0);
            let wake = f.post("completion", "wake", Attention::Wake);
            let rides = ["ride-a", "ride-b"].map(|key| f.post("status", key, Attention::Ride));
            if let Some(key) = &extra {
                f.set(key, T0 + 900, T0 + 1);
                f.clear(key, T0 + 2);
            }
            let f = f.restart(T0 + 3);
            f.clear(&hold, T0 + 10);
            f.lands();
            f.pass(T0 + 20).await;
            f.pass(T0 + 30).await;
            assert_eq!(f.releases().len(), 1);
            assert_eq!(f.release_attempts().len(), 1);
            assert_eq!(f.calls().len(), 1);
            let attempt = f.release_attempts().pop().unwrap();
            let text = f.text(&attempt.attempt_id);
            let expected = if extra.is_none() {
                "Delivery was on hold. 3 messages arrived meanwhile."
            } else {
                "Do-not-disturb has ended. 3 messages arrived while it was on."
            };
            assert_eq!(
                text.lines().find(|line| line.contains("arrived")),
                Some(expected)
            );
            assert_eq!(f.releases()[0].members.len(), 3);
            assert_eq!(landing(&f.item(&wake)), (ItemState::Landed, Some("body")));
            for ride in rides {
                assert_eq!(
                    landing(&f.item(&ride)),
                    (ItemState::Landed, Some("summary"))
                );
            }
        }
        let f = Fixture::new(RUNNER_HEAD_ADAPTER);
        let hold = DndLayerKey::MoveHold(HEAD.into());
        f.set(&hold, T0 + 1_000, T0);
        f.post("completion", "single-wake", Attention::Wake);
        f.clear(&hold, T0 + 10);
        let ready = f.ready(T0 + 20);
        assert_eq!(
            f.text(&ready.attempt_id)
                .lines()
                .find(|line| line.contains("arrived")),
            Some("Delivery was on hold. 1 message arrived meanwhile.")
        );
    }

    #[tokio::test]
    async fn quiet_items_expiring_or_superseded_before_ordinary_delivery_never_land() {
        let f = Fixture::new(RUNNER_HEAD_ADAPTER);
        let hold = DndLayerKey::MoveHold(HEAD.into());
        f.set(&hold, T0 + 1_000, T0);
        let mut expiring = notice("expiring", Attention::Ride);
        expiring.expires_at_ms = Some((T0 + 25) as u64);
        let expired = f.post_at(core("status"), expiring, T0);
        let mut replaceable = notice("old", Attention::Silent);
        replaceable.replace_key = Some("status-slot".into());
        let old = f.post_at(core("status"), replaceable, T0);
        f.clear(&hold, T0 + 10);
        f.pass(T0 + 20).await;
        assert!(
            f.attempts().is_empty(),
            "quiet items wait for ordinary delivery"
        );
        let mut replacement = notice("new", Attention::Ride);
        replacement.replace_key = Some("status-slot".into());
        let new = f.post_at(core("status"), replacement, T0 + 30);
        ordinary_ride(&f, T0 + 40).await;
        let expired = f.item(&expired);
        assert_eq!(
            (expired.state, expired.retired_reason.as_deref()),
            (ItemState::Retired, Some("expired"))
        );
        let old = f.item(&old);
        assert_eq!(
            (old.state, old.retired_reason.as_deref()),
            (ItemState::Retired, Some("replaced"))
        );
        assert_eq!(landing(&f.item(&new)), (ItemState::Landed, Some("body")));
        assert!(f.release_attempts().is_empty());
    }

    #[tokio::test]
    async fn quiet_items_wait_until_every_overlapping_layer_is_off() {
        let f = Fixture::new(RUNNER_HEAD_ADAPTER);
        let hold = DndLayerKey::MoveHold(HEAD.into());
        f.set(&hold, T0 + 1_000, T0);
        f.set(&DndLayerKey::UserFleet, T0 + 1_000, T0 + 1);
        let ride = f.post("status", "ride", Attention::Ride);
        f.clear(&hold, T0 + 10);
        f.pass(T0 + 20).await;
        assert!(f.releases().is_empty());
        assert!(f.attempts().is_empty());
        assert_eq!(f.item(&ride).state, ItemState::Pending);
        f.clear(&DndLayerKey::UserFleet, T0 + 30);
        assert!(
            f.releases().is_empty(),
            "the quiet episode ends without a release"
        );
        ordinary_ride(&f, T0 + 40).await;
        assert_eq!(landing(&f.item(&ride)), (ItemState::Landed, Some("body")));
        assert!(f.release_attempts().is_empty());
    }
}

/// The count lines of a release text, in order.
fn count_lines(text: &str) -> Vec<String> {
    text.lines()
        .filter(|line| line.starts_with("- "))
        .map(str::to_owned)
        .collect()
}

#[test]
fn the_episode_end_creates_one_record_of_the_items_held_pending_non_exempt_unexpired_and_due() {
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&own(), T0 + 1_000, T0);
    let held_wake = f.post("completion", "held-wake", Attention::Wake);
    let held_silent = f.post("status", "held-silent", Attention::Silent);
    let exempt = f.post_at(user(), notice("user", Attention::Wake), T0);
    let delegated = ["worker_completion", "sidekick_answer"]
        .map(|family| f.post(family, family, Attention::Wake));
    let mut expiring = notice("expiring", Attention::Wake);
    expiring.expires_at_ms = Some((T0 + 500) as u64);
    let expiring = f.post_at(core("reminder"), expiring, T0);
    let mut timer = notice("timer", Attention::Wake);
    timer.deliver_after_ms = Some((T0 + 5_000) as u64);
    let timer = f.post_at(core("timer"), timer, T0);
    // Inserted after the layer's until_ms, before its expiry write commits:
    // it is due and pending when the record is made, but it was not held.
    let late = f.post_at(core("late"), notice("late", Attention::Wake), T0 + 1_500);
    assert!(f.releases().is_empty());

    f.store.inbox_dnd_commit_expiries(T0 + 2_000).unwrap();
    let releases = f.releases();
    assert_eq!(releases.len(), 1, "{releases:?}");
    let record = &releases[0];
    assert_eq!(record.state, ReleaseState::Open);
    assert_eq!(record.episode_end_ms, T0 + 1_000);
    assert_eq!(record.members, vec![held_wake, held_silent]);
    for id in [&exempt, &expiring, &timer, &late] {
        assert_eq!(f.item(id).state, ItemState::Pending, "{id}");
    }
    for id in &delegated {
        assert_eq!(f.item(id).state, ItemState::Pending);
    }

    // An episode that ends with no held item creates no record, whatever the
    // exempt traffic during it.
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&own(), T0 + 1_000, T0);
    f.post_at(user(), notice("user", Attention::Wake), T0);
    f.clear(&own(), T0 + 10);
    assert!(f.releases().is_empty());
    assert_eq!(f.store.inbox_dnd_intervals(HEAD).unwrap().len(), 1);
}

#[tokio::test]
async fn the_person_and_new_sidekick_pass_while_earlier_delegated_work_waits_for_release() {
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.store.register_head_session_scope(HEAD, T0).unwrap();
    let scope = f.store.session_scope_for_agent(HEAD).unwrap().unwrap();
    let fleet = DndLayerKey::UserFleet;
    let personal = DndLayerKey::UserAgent(HEAD.into());
    let mut held = vec![
        f.post(
            "worker_completion",
            "earlier-worker-result",
            Attention::Wake,
        ),
        f.post("ask_wake", "earlier-worker-question", Attention::Wake),
    ];
    f.set(&fleet, T0 + 1_000, T0 + 1);
    f.set(&personal, T0 + 1_000, T0 + 5);
    for (context, key, now) in [
        (user(), "person-message", T0 + 10),
        (
            core("user_answer").with_source(json!({}), true),
            "person-answer",
            T0 + 20,
        ),
    ] {
        let id = f.post_at(context, notice(key, Attention::Wake), now);
        f.lands();
        f.pass(now).await;
        assert_eq!(f.item(&id).state, ItemState::Landed, "{key}");
        assert!(held.iter().all(|id| f.item(id).state == ItemState::Pending));
    }

    // Both results enter awaited work during the hold. The older request
    // began before the hold; the new one began at the earlier fleet boundary.
    let older = admit_sidekick_result(&f, &scope.scope_ref, "sk_earlier", T0);
    assert!(!f.item(&older).dnd_exempt);
    held.push(older);
    let item_id = admit_sidekick_result(&f, &scope.scope_ref, "sk_new", T0 + 1);
    assert!(f.item(&item_id).dnd_exempt);
    f.lands();
    f.pass(T0 + 30).await;
    assert_eq!(f.item(&item_id).state, ItemState::Landed);
    assert!(held.iter().all(|id| f.item(id).state == ItemState::Pending));
    assert!(f
        .store
        .diagnostics_stranded_inbox(T0 + 900, T0 + 900)
        .unwrap()
        .is_empty());

    f.lands();
    f.pass(T0 + 1_001).await;
    let records = f.releases();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].members, held);
    assert!(held.iter().all(|id| f.item(id).state == ItemState::Landed));
}

fn admit_sidekick_result(f: &Fixture, owner_scope: &str, key: &str, started_at_ms: i64) -> String {
    f.store
        .record_agent_sidekick_work(key, HEAD, "Sidekick", started_at_ms)
        .unwrap();
    f.conn
        .execute(
            "INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,
                                 opened_at_ms,ended_at_ms,summary)
         VALUES('prefrontal',?1,'head',?2,'Sidekick','done','local',?3,?4,?1)",
            rusqlite::params![key, owner_scope, T0 + 25, T0 + 30],
        )
        .unwrap();
    let pending = f
        .store
        .awaited_work_pending_admissions()
        .unwrap()
        .pop()
        .unwrap();
    let handed = f
        .store
        .hand_off_awaited_work_notice(&pending, None, T0 + 30)
        .unwrap()
        .unwrap();
    let result = CoreNotice {
        family: "awaited_work_result",
        idempotency_key: handed.idempotency_key(),
        text: key.into(),
        read_more: String::new(),
        source: json!({"module": handed.module, "work_key": handed.key, "progress_seq": handed.progress_seq}),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    };
    let Some(CoreNoticeOutcome::Inserted { item_id, .. }) = f
        .store
        .admit_awaited_work_notice(&pending, &handed, None, &result, T0 + 30)
        .unwrap()
    else {
        panic!("the sidekick result should be admitted");
    };
    item_id
}

#[tokio::test]
async fn recovery_after_layers_ending_at_100_and_200_releases_the_item_due_at_150_once_in_either_row_order(
) {
    for order in [[100, 200], [200, 100]] {
        let f = Fixture::new(RUNNER_HEAD_ADAPTER);
        for until in order {
            let key = if until == 100 {
                DndLayerKey::UserAgent(HEAD.into())
            } else {
                own()
            };
            f.set(&key, until, 10);
        }
        let mut timer = notice("due-150", Attention::Wake);
        timer.deliver_after_ms = Some(150);
        let item = f.post_at(core("timer"), timer, 10);
        let f = f.restart(300);
        let spans = f
            .store
            .inbox_dnd_intervals(HEAD)
            .unwrap()
            .into_iter()
            .map(|interval| (interval.started_at_ms, interval.ended_at_ms))
            .collect::<Vec<_>>();
        assert_eq!(spans, vec![(10, Some(200))], "{order:?}");
        let releases = f.releases();
        assert_eq!(releases.len(), 1, "{order:?}");
        assert_eq!(releases[0].episode_end_ms, 200);
        assert_eq!(releases[0].members, vec![item.clone()]);

        f.lands();
        f.pass(300).await;
        f.pass(400).await;
        let attempts = f.release_attempts();
        assert_eq!(attempts.len(), 1, "{order:?}");
        assert_eq!(f.calls().len(), 1);
        assert!(f.text(&attempts[0].attempt_id).contains("body of due-150"));
        assert_eq!(f.item(&item).state, ItemState::Landed);
        assert_eq!(
            f.release(&releases[0].release_id).state,
            ReleaseState::Closed
        );
    }
}

#[tokio::test]
async fn clearing_all_layers_gives_exactly_one_release_turn_under_concurrent_claimers() {
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&DndLayerKey::UserFleet, T0 + 10_000, T0);
    f.set(&own(), T0 + 10_000, T0);
    let items = ["one", "two", "three"]
        .map(|key| f.post("completion", key, Attention::Wake))
        .to_vec();
    f.clear(&own(), T0 + 10);
    assert!(f.releases().is_empty(), "the fleet layer is still active");
    f.clear(&DndLayerKey::UserFleet, T0 + 20);
    let record = f.releases().pop().expect("one record");
    let request = ReleaseClaim {
        release_id: record.release_id.clone(),
        expected_residence_epoch: 1,
        observation: ActivityObservation {
            boot_id: "boot-1".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        now_ms: T0 + 30,
    };
    let store = &f.store;
    let barrier = std::sync::Barrier::new(4);
    let replies = std::thread::scope(|scope| {
        let handles = (0..4)
            .map(|_| {
                let (barrier, request) = (&barrier, &request);
                scope.spawn(move || {
                    barrier.wait();
                    store.inbox_release_claim(request).unwrap()
                })
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut claimed = replies
        .iter()
        .filter_map(|reply| match reply {
            ReleaseClaimReply::Claimed(claimed) => Some(claimed.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(claimed.len(), 1, "{replies:?}");
    assert_eq!(
        replies
            .iter()
            .filter(|reply| **reply == ReleaseClaimReply::NotOpen)
            .count(),
        3
    );
    let outcome = f.driver().deliver(claimed.pop().unwrap(), T0 + 30).unwrap();
    assert!(
        matches!(outcome, DeliveryOutcome::Sent { .. }),
        "{outcome:?}"
    );
    f.lands();
    for now in [T0 + 40, T0 + 50, T0 + 60] {
        f.pass(now).await;
    }
    assert_eq!(f.release_attempts().len(), 1);
    assert_eq!(f.calls().len(), 1);
    for id in &items {
        assert_eq!(landing(&f.item(id)), (ItemState::Landed, Some("body")));
    }
    assert_eq!(f.release(&record.release_id).state, ReleaseState::Closed);
}

#[tokio::test]
async fn overlapping_layer_expiry_yields_one_release() {
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&DndLayerKey::UserFleet, T0 + 100, T0);
    f.set(&own(), T0 + 150, T0);
    let item = f.post("completion", "held", Attention::Wake);
    f.lands();
    f.pass(T0 + 500).await;
    f.pass(T0 + 600).await;
    let releases = f.releases();
    assert_eq!(releases.len(), 1);
    assert_eq!(releases[0].episode_end_ms, T0 + 150);
    assert_eq!(f.release_attempts().len(), 1);
    assert_eq!(f.calls().len(), 1);
    assert_eq!(f.item(&item).state, ItemState::Landed);
}

#[tokio::test]
async fn a_layer_reactivated_before_the_claim_cancels_the_record_and_yields_no_release() {
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&own(), T0 + 1_000, T0);
    let item = f.post("completion", "held", Attention::Wake);
    f.clear(&own(), T0 + 10);
    let record = f.releases().pop().unwrap();
    f.runner_busy(false);
    f.pass(T0 + 20).await;
    assert_eq!(f.release(&record.release_id).state, ReleaseState::Open);
    let reply = f.set(&own(), T0 + 5_000, T0 + 30);
    assert_eq!(reply.cancelled_releases, vec![record.release_id.clone()]);
    f.pass(T0 + 40).await;
    f.pass(T0 + 50).await;
    assert_eq!(f.release(&record.release_id).state, ReleaseState::Cancelled);
    assert!(f.attempts().is_empty());
    assert!(f.calls().is_empty());
    assert_eq!(f.item(&item).state, ItemState::Pending);
}

#[tokio::test]
async fn a_timer_due_after_dnd_ends_fires_at_its_own_time_and_alone_creates_no_release() {
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&own(), T0 + 1_000, T0);
    let mut timer = notice("timer", Attention::Wake);
    timer.deliver_after_ms = Some((T0 + 5_000) as u64);
    let timer = f.post_at(core("timer"), timer, T0);
    f.pass(T0 + 2_000).await;
    f.pass(T0 + 4_999).await;
    assert!(f.releases().is_empty());
    assert!(f.attempts().is_empty());
    assert_eq!(f.item(&timer).state, ItemState::Pending);
    f.lands();
    f.pass(T0 + 5_000).await;
    let attempts = f.attempts();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].trigger, ClaimTrigger::Wake);
    assert_eq!(f.item(&timer).state, ItemState::Landed);
    assert!(f.releases().is_empty());
}

#[tokio::test]
async fn the_release_payload_stays_within_8_kib_for_a_40_source_backlog_and_a_12_kib_wake_item() {
    // A wake anchors the release; forty other sources each contribute one
    // counted ride, in sixteen named lines and one line for the other sources.
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&own(), T0 + 1_000, T0);
    let items = (0..40)
        .map(|n| {
            f.post(
                &format!("source-{n:02}"),
                &format!("ride-{n:02}"),
                Attention::Ride,
            )
        })
        .collect::<Vec<_>>();
    let wake = f.post("completion", "wake", Attention::Wake);
    f.clear(&own(), T0 + 10);
    f.lands();
    f.pass(T0 + 20).await;
    let attempt = f.release_attempts().pop().unwrap();
    let text = f.text(&attempt.attempt_id);
    assert!(text.len() <= RELEASE_CAP_BYTES, "{}", text.len());
    let lines = count_lines(&text);
    assert_eq!(lines.len(), RELEASE_COUNT_LINES + 1, "{text}");
    for (n, line) in lines.iter().take(RELEASE_COUNT_LINES).enumerate() {
        assert_eq!(
            line,
            &format!("- 1 message from prefrontal via source-{n:02}")
        );
    }
    assert_eq!(
        lines[RELEASE_COUNT_LINES],
        "- 24 messages from 24 other sources"
    );
    // The host received exactly these bytes, wrapper included.
    assert_eq!(f.calls()[0].1["prompt"], text.as_str());
    for id in &items {
        assert_eq!(landing(&f.item(id)), (ItemState::Landed, Some("summary")));
    }
    assert_eq!(landing(&f.item(&wake)), (ItemState::Landed, Some("body")));

    // A 12 KiB wake item does not fit and is counted only; a smaller wake
    // item behind it is still tried, and shown in full.
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&own(), T0 + 1_000, T0);
    let big = f.post_at(
        core("big"),
        Notice::new("big", Content::text("x".repeat(12 * 1024)), Attention::Wake),
        T0,
    );
    let small = f.post("small", "small", Attention::Wake);
    f.clear(&own(), T0 + 10);
    f.lands();
    f.pass(T0 + 20).await;
    let attempt = f.release_attempts().pop().unwrap();
    let text = f.text(&attempt.attempt_id);
    assert!(text.len() <= RELEASE_CAP_BYTES, "{}", text.len());
    assert!(!text.contains(&"x".repeat(64)));
    assert!(text.contains("body of small"));
    assert_eq!(
        count_lines(&text),
        vec!["- 1 message from prefrontal via big"]
    );
    assert_eq!(landing(&f.item(&big)), (ItemState::Landed, Some("summary")));
    assert_eq!(landing(&f.item(&small)), (ItemState::Landed, Some("body")));
}

#[test]
fn the_release_layout_keeps_count_lines_notice_and_pointer_within_the_cap() {
    // Built from stored rows so every field is what a claim would return.
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    let members = (0..40)
        .map(|n| {
            let id = f.post(
                &format!("{}-{n}", "s".repeat(300)),
                &format!("k{n}"),
                Attention::Wake,
            );
            let mut item = f.item(&id);
            item.notice.content = Content::text("y".repeat(2_000));
            item
        })
        .collect::<Vec<_>>();
    let bodies: std::collections::HashMap<_, _> = members
        .iter()
        .map(|item| {
            (
                item.item_id.clone(),
                Some(
                    prefrontal_core_module::inbox::render::PreparedItem::prepare(
                        item,
                        None,
                        prefrontal_core_module::inbox::render::RenderMode::Idle,
                        &EmptyTemplateCatalog,
                        None,
                    )
                    .unwrap(),
                ),
            )
        })
        .collect();
    let notice = format!("<system-reminder>\n{}\n</system-reminder>", "n".repeat(980));
    let pointer = "p".repeat(2_000);
    let layout = render_release(
        &members,
        &bodies,
        Some(notice.as_str()),
        Some(pointer.as_str()),
        &EmptyTemplateCatalog,
    );
    assert!(
        layout.bytes.len() <= RELEASE_CAP_BYTES,
        "{}",
        layout.bytes.len()
    );
    assert_eq!(
        layout.full.len(),
        2,
        "two 2 KB bodies fit beside the counts"
    );
    assert_eq!(layout.counted.len(), 38);
    let text = String::from_utf8(layout.bytes).unwrap();
    assert!(
        text.contains(prefrontal_core_module::inbox::render::envelope_body(
            &notice
        ))
    );
    assert_eq!(text.matches("<system-reminder>").count(), 1);
    assert_eq!(count_lines(&text).len(), RELEASE_COUNT_LINES + 1);
}

#[tokio::test]
async fn a_silent_only_cohort_waits_for_an_ordinary_wake() {
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&own(), T0 + 1_000, T0);
    let items = ["a", "b"]
        .map(|key| f.post("status", key, Attention::Silent))
        .to_vec();
    f.clear(&own(), T0 + 10);
    for now in [T0 + 20, T0 + 30, T0 + 40] {
        f.pass(now).await;
    }
    assert!(f.releases().is_empty());
    assert!(f.attempts().is_empty());
    f.post("completion", "ordinary-wake", Attention::Wake);
    f.lands();
    f.pass(T0 + 50).await;
    assert!(f.release_attempts().is_empty());
    assert_eq!(f.calls().len(), 1);
    for id in &items {
        assert_eq!(landing(&f.item(id)), (ItemState::Landed, Some("body")));
    }
}

#[tokio::test]
async fn after_an_unsent_release_passes_before_the_backoff_make_no_wire_call_and_keep_the_record_open(
) {
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&own(), T0 + 1_000, T0);
    let items = ["a", "b"]
        .map(|key| f.post("status", key, Attention::Silent))
        .to_vec();
    f.post("completion", "wake", Attention::Wake);
    f.clear(&own(), T0 + 10);
    let record = f.releases().pop().unwrap();
    // OpenCode answers a busy prompt with a reasonless not_sent.
    f.answer(Some(ReceiptOutcome::Unsent(ReturnCause::Backoff)));
    f.pass(T0 + 20).await;
    let after = f.release(&record.release_id);
    assert_eq!(after.state, ReleaseState::Open);
    let block = after.block.expect("the unsent release blocks its record");
    assert_eq!(
        (block.kind.as_str(), block.retry_at_ms),
        ("backoff", Some(T0 + 5_020))
    );
    for id in &items {
        assert_eq!(f.item(id).state, ItemState::Pending);
    }
    for now in [T0 + 1_000, T0 + 3_000, T0 + 5_019] {
        f.pass(now).await;
        assert_eq!(f.calls().len(), 1, "no wire call before the backoff");
        assert_eq!(f.release(&record.release_id).state, ReleaseState::Open);
    }
    assert_eq!(f.release_attempts().len(), 1);
    f.lands();
    f.pass(T0 + 5_020).await;
    assert_eq!(f.release_attempts().len(), 2);
    assert_eq!(f.calls().len(), 2);
    assert_eq!(f.release(&record.release_id).state, ReleaseState::Closed);
    for id in &items {
        assert_eq!(landing(&f.item(id)), (ItemState::Landed, Some("summary")));
    }
}

#[tokio::test]
async fn members_own_claim_blocks_neither_hold_nor_split_the_release() {
    for mixed in [false, true] {
        let f = Fixture::new(RUNNER_HEAD_ADAPTER);
        f.set(&own(), T0 + 1_000, T0);
        let blocked = f.post("completion", "capability", Attention::Wake);
        // The head refused this item earlier with capability_absent; the
        // block would hold it from any ordinary claim.
        f.conn.execute("INSERT INTO inbox_claim_block(item_id,kind,residence_epoch,capabilities_json,created_at_ms)
            VALUES(?1,'capability',1,'{}',?2)", params![blocked, T0]).unwrap();
        let mut members = vec![blocked];
        if mixed {
            let backoff = f.post("peer", "backoff", Attention::Ride);
            f.conn.execute("INSERT INTO inbox_claim_block(item_id,kind,retry_at_ms,refusal_count,created_at_ms)
                VALUES(?1,'backoff',?2,3,?3)", params![backoff, T0 + 3_600_000, T0]).unwrap();
            members.push(backoff);
            members.push(f.post("status", "plain", Attention::Silent));
        }
        f.clear(&own(), T0 + 10);
        let releases = f.releases();
        assert_eq!(releases.len(), 1);
        assert_eq!(releases[0].members, members);
        f.lands();
        f.pass(T0 + 20).await;
        f.pass(T0 + 30).await;
        assert_eq!(f.release_attempts().len(), 1, "mixed={mixed}");
        assert_eq!(f.calls().len(), 1);
        for id in &members {
            assert_eq!(f.item(id).state, ItemState::Landed, "{id}");
        }
        assert_eq!(
            f.release(&releases[0].release_id).state,
            ReleaseState::Closed
        );
    }
}

#[tokio::test]
async fn a_layer_set_abandons_a_claimed_or_ready_release_and_cancels_its_record_but_not_while_sending(
) {
    for phase in [
        AttemptPhase::Claimed,
        AttemptPhase::Ready,
        AttemptPhase::Sending,
    ] {
        let f = Fixture::new(RUNNER_HEAD_ADAPTER);
        f.set(&own(), T0 + 1_000, T0);
        let item = f.post("completion", "held", Attention::Wake);
        f.clear(&own(), T0 + 10);
        let record = f.releases().pop().unwrap();
        let driver = f.driver();
        let mut claimed = Some(f.claim_open(T0 + 20));
        let attempt_id = claimed.as_ref().unwrap().attempt.attempt_id.clone();
        if phase != AttemptPhase::Claimed {
            let ready = driver
                .commit(claimed.take().unwrap(), T0 + 21)
                .unwrap()
                .unwrap();
            assert_eq!(ready.phase, AttemptPhase::Ready);
        }
        if phase == AttemptPhase::Sending {
            assert!(matches!(
                driver.send(&attempt_id, T0 + 22).unwrap(),
                DeliveryOutcome::Sent { .. }
            ));
        }
        let reply = f.set(&DndLayerKey::UserFleet, T0 + 5_000, T0 + 30);
        if phase == AttemptPhase::Sending {
            assert!(reply.cancelled_releases.is_empty());
            assert_eq!(f.release(&record.release_id).state, ReleaseState::Claimed);
            assert_eq!(f.attempt(&attempt_id).phase, AttemptPhase::Sending);
            f.lands();
            f.tick(T0 + 40).await;
            assert_eq!(f.item(&item).state, ItemState::Landed);
            assert_eq!(f.release(&record.release_id).state, ReleaseState::Closed);
            assert_eq!(f.calls().len(), 1);
            continue;
        }
        assert_eq!(reply.cancelled_releases, vec![record.release_id.clone()]);
        assert_eq!(f.release(&record.release_id).state, ReleaseState::Cancelled);
        assert_eq!(f.attempt(&attempt_id).phase, AttemptPhase::Abandoned);
        assert_eq!(f.item(&item).state, ItemState::Pending);
        // The late renderer or executor is fenced and reaches no wire.
        let late = match claimed.take() {
            Some(claimed) => driver.commit(claimed, T0 + 40).unwrap().unwrap_err(),
            None => driver.send(&attempt_id, T0 + 40).unwrap(),
        };
        assert_eq!(late, DeliveryOutcome::Refused, "{phase:?}");
        f.tick(T0 + 41).await;
        assert!(f.calls().is_empty());
        assert!(f.store.get_intent(&attempt_id).unwrap().is_none());
    }
}

#[tokio::test]
async fn a_ready_mixed_release_fenced_by_a_layer_set_and_clear_never_sends_and_one_release_follows()
{
    for variant in ["running", "restart", "sweep"] {
        let mut f = Fixture::new(RUNNER_HEAD_ADAPTER);
        f.set(&own(), T0 + 1_000, T0);
        let items = ["a", "b"]
            .map(|key| f.post("status", key, Attention::Silent))
            .to_vec();
        let wake = f.post("completion", "wake", Attention::Wake);
        f.clear(&own(), T0 + 10);
        let first = f.releases().pop().unwrap();
        let ready = f.ready(T0 + 20);
        f.set(&own(), T0 + 5_000, T0 + 30);
        f.clear(&own(), T0 + 40);
        match variant {
            "restart" => f = f.restart(T0 + 50),
            "sweep" => {
                assert_eq!(f.store.inbox_sweep_attempts(T0 + 20 + 60_000).unwrap(), 0);
            }
            _ => {}
        }
        // The old executor resumes: its `sending` compare-and-set fails.
        assert_eq!(
            f.driver().send(&ready.attempt_id, T0 + 60).unwrap(),
            DeliveryOutcome::Refused,
            "{variant}"
        );
        f.lands();
        for now in [T0 + 70, T0 + 80] {
            f.pass(now).await;
        }
        let releases = f.releases();
        assert_eq!(releases.len(), 2, "{variant}");
        assert_eq!(releases[0].release_id, first.release_id);
        assert_eq!(releases[0].state, ReleaseState::Cancelled);
        assert_eq!(releases[1].state, ReleaseState::Closed);
        assert_eq!(releases[1].members, [items.clone(), vec![wake]].concat());
        let attempts = f.release_attempts();
        assert_eq!(
            attempts
                .iter()
                .map(|attempt| attempt.phase)
                .collect::<Vec<_>>(),
            vec![AttemptPhase::Abandoned, AttemptPhase::Settled]
        );
        let calls = f.calls();
        assert_eq!(calls.len(), 1, "{variant}");
        assert_eq!(calls[0].0, attempts[1].attempt_id);
        for id in &items {
            assert_eq!(landing(&f.item(id)), (ItemState::Landed, Some("summary")));
        }
    }
}

#[tokio::test]
async fn a_member_obsolete_between_render_and_bytes_commit_is_absent_from_bodies_and_counts() {
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&own(), T0 + 1_000, T0);
    let stamp = FlowBoardStamp {
        flow_id: "flow-a".into(),
        flow_version: 1,
        code_hash: "0".repeat(64),
    };
    let flow = |key: &str, attention| {
        f.post_at(
            InboxContext::flow_sink("reserved:basal", &stamp, Attention::Wake)
                .with_source(json!({"currentness":{"kind":"basal_flow_digest"}}), false),
            notice(key, attention),
            T0,
        )
    };
    let shown = flow("flow-wake", Attention::Wake);
    let counted = flow("flow-ride", Attention::Ride);
    let kept = f.post("status", "kept", Attention::Silent);
    f.clear(&own(), T0 + 10);
    let claimed = f.claim_open(T0 + 20);
    assert_eq!(claimed.items.len(), 3);
    // The marker is lost after the claim; the renderer still has the rows.
    f.conn.execute("UPDATE inbox_item SET source_json=json_remove(source_json,'$.currentness') WHERE family='flow_digest'", []).unwrap();
    let recording = Arc::new(Recording {
        inner: f.adapter.clone(),
        renders: Mutex::default(),
    });
    let driver = f.driver_with(recording.clone());
    let ready = driver.commit(claimed, T0 + 22).unwrap().unwrap();
    let renders = recording.renders.lock().unwrap().clone();
    assert_eq!(renders.len(), 2, "{renders:?}");
    assert!(renders[0].contains("body of flow-wake"));
    assert!(renders[0].contains("- 1 message from flow \"a\""));
    let text = f.text(&ready.attempt_id);
    assert_eq!(text, renders[1]);
    assert!(
        !text.contains("flow-wake") && !text.contains("flow \"a\""),
        "{text}"
    );
    assert!(text.contains("1 message arrived"), "{text}");
    assert_eq!(
        count_lines(&text),
        vec!["- 1 message from prefrontal via status"]
    );
    for id in [&shown, &counted] {
        let item = f.item(id);
        assert_eq!(
            (item.state, item.retired_reason.as_deref()),
            (ItemState::Retired, Some("obsolete"))
        );
    }
    assert!(matches!(
        driver.send(&ready.attempt_id, T0 + 23).unwrap(),
        DeliveryOutcome::Sent { .. }
    ));
    f.lands();
    f.tick(T0 + 24).await;
    assert_eq!(
        landing(&f.item(&kept)),
        (ItemState::Landed, Some("summary"))
    );
}

#[tokio::test]
async fn counted_members_land_as_unread_summaries_and_are_never_sent_again() {
    fn cohort() -> (Fixture, String, String, String) {
        let f = Fixture::new(RUNNER_HEAD_ADAPTER);
        f.set(&own(), T0 + 1_000, T0);
        let full = f.post("completion", "full", Attention::Wake);
        let counted = f.post("peer", "counted", Attention::Ride);
        f.clear(&own(), T0 + 10);
        let record = f.releases().pop().unwrap().release_id;
        (f, record, full, counted)
    }
    fn settled(f: &Fixture, full: &str, counted: &str) {
        assert_eq!(landing(&f.item(full)), (ItemState::Landed, Some("body")));
        let counted = f.item(counted);
        assert_eq!(landing(&counted), (ItemState::Landed, Some("summary")));
        assert_eq!(counted.read_at_ms, None);
    }

    // A plain landing.
    let (f, record, full, counted) = cohort();
    f.lands();
    for now in [T0 + 20, T0 + 30, T0 + 40] {
        f.pass(now).await;
    }
    settled(&f, &full, &counted);
    assert_eq!(f.attempts().len(), 1, "no further turn");
    assert_eq!(f.calls().len(), 1);
    assert_eq!(f.release(&record).state, ReleaseState::Closed);

    // An unknown outcome, then a late landing: the stored classification holds.
    let (f, record, full, counted) = cohort();
    f.answer(None);
    f.pass(T0 + 20).await;
    let attempt = f.release_attempts().pop().unwrap().attempt_id;
    f.receipt(&attempt, ReceiptOutcome::Unknown, T0 + 30);
    for id in [&full, &counted] {
        assert_eq!(f.item(id).state, ItemState::Unconfirmed);
    }
    assert_eq!(f.release(&record).state, ReleaseState::Closed);
    for now in [T0 + 40, T0 + 50] {
        f.pass(now).await;
    }
    assert_eq!(f.calls().len(), 1);
    f.receipt(&attempt, ReceiptOutcome::Landed, T0 + 60);
    settled(&f, &full, &counted);
    assert_eq!(f.attempts().len(), 1);
    assert_eq!(f.release(&record).state, ReleaseState::Closed);
    assert_eq!(f.alarms(), 1, "a landing on a closed record is an alarm");

    // A stale landing of an unsent release attempt closes the record.
    let (f, record, full, counted) = cohort();
    f.answer(Some(ReceiptOutcome::Unsent(ReturnCause::Backoff)));
    f.pass(T0 + 20).await;
    assert_eq!(f.release(&record).state, ReleaseState::Open);
    let first = f.release_attempts().pop().unwrap().attempt_id;
    f.store
        .inbox_receipt(&first, &ReceiptOutcome::Landed, T0 + 30)
        .unwrap();
    settled(&f, &full, &counted);
    assert_eq!(f.release(&record).state, ReleaseState::Closed);
    for now in [T0 + 40, T0 + 10_000] {
        f.pass(now).await;
    }
    assert_eq!(f.attempts().len(), 1);
    assert_eq!(f.calls().len(), 1);
}

fn observation(idle: bool) -> ActivityObservation {
    ActivityObservation {
        boot_id: "boot-1".into(),
        sequence: 1,
        idle,
        capabilities: json!({}),
    }
}

fn store_claim(f: &Fixture, release: &str, idle: bool, now: i64) -> ReleaseClaimReply {
    f.store
        .inbox_release_claim(&ReleaseClaim {
            release_id: release.into(),
            expected_residence_epoch: 1,
            observation: observation(idle),
            now_ms: now,
        })
        .unwrap()
}

fn claimed_attempt(f: &Fixture, release: &str, now: i64) -> String {
    match store_claim(f, release, true, now) {
        ReleaseClaimReply::Claimed(claimed) => claimed.attempt.attempt_id,
        other => panic!("expected a release claim, got {other:?}"),
    }
}

/// A store-level bytes commit keeping every member in full. The wire request
/// carries no effect route, so `sending` inserts no intent and the receipts
/// below are the store's own.
fn commit_all(f: &Fixture, attempt: &str, now: i64) {
    let members = f
        .conn
        .prepare("SELECT item_id FROM inbox_attempt_member WHERE attempt_id=?1 ORDER BY ordinal")
        .unwrap()
        .query_map([attempt], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    let reply = f
        .store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: attempt.into(),
            members: members
                .into_iter()
                .map(|item_id| RenderedMember {
                    item_id,
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                })
                .collect(),
            bytes: b"release".to_vec(),
            bytes_hash: "hash".into(),
            wire_request: json!({}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: now,
        })
        .unwrap();
    assert_eq!(reply, BytesReply::Ready);
}

fn to_sending(f: &Fixture, attempt: &str, now: i64) {
    assert!(f.store.inbox_mark_sending(attempt, now).unwrap());
}

fn receipt(f: &Fixture, attempt: &str, outcome: ReceiptOutcome, now: i64) {
    f.store.inbox_receipt(attempt, &outcome, now).unwrap();
}

/// The rows of the release-record table, plus the variants a cell needs:
/// an open record with an earlier attempt (unsent, or abandoned before
/// sending), an open record whose block holds, and a claimed record whose
/// earlier attempt reached `sending` before it was returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Row {
    Open,
    OpenNothingPending,
    OpenBlocked,
    OpenAfterUnsent,
    OpenAfterAbandon,
    Claimed,
    Ready,
    ClaimedAfterUnsent,
    ReadyAfterUnsent,
    Sending,
    SendingUnderLayer,
    Closed,
    Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    Claim,
    ClaimAfterBackoff,
    Abandon,
    Unsent,
    Landed,
    Unknown,
    LayerSet,
    Recovery,
}

struct Stage {
    f: Fixture,
    release: String,
    current: Option<String>,
    earlier: Option<String>,
    items: Vec<String>,
}

fn stage(row: Row) -> Stage {
    use Row::*;
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&own(), T0 + 1_000, T0);
    let items = vec![
        f.post("completion", "wake", Attention::Wake),
        f.post("status", "silent", Attention::Silent),
    ];
    f.clear(&own(), T0 + 10);
    let release = f.releases().pop().unwrap().release_id;
    let sent_first = || {
        let attempt = claimed_attempt(&f, &release, T0 + 20);
        commit_all(&f, &attempt, T0 + 21);
        to_sending(&f, &attempt, T0 + 22);
        attempt
    };
    let unblocked = || ReceiptOutcome::Unsent(ReturnCause::Unblocked);
    let earlier = match row {
        OpenAfterUnsent | ClaimedAfterUnsent | ReadyAfterUnsent => {
            let attempt = sent_first();
            receipt(&f, &attempt, unblocked(), T0 + 23);
            Some(attempt)
        }
        OpenBlocked => {
            let attempt = sent_first();
            receipt(
                &f,
                &attempt,
                ReceiptOutcome::Unsent(ReturnCause::Backoff),
                T0 + 23,
            );
            Some(attempt)
        }
        OpenAfterAbandon => {
            let attempt = claimed_attempt(&f, &release, T0 + 20);
            assert!(f.store.inbox_abandon(&attempt, T0 + 21).unwrap());
            Some(attempt)
        }
        Closed => {
            let attempt = sent_first();
            receipt(&f, &attempt, ReceiptOutcome::Landed, T0 + 23);
            Some(attempt)
        }
        Cancelled => {
            let attempt = sent_first();
            f.set(&DndLayerKey::UserFleet, T0 + 50_000, T0 + 23);
            receipt(&f, &attempt, unblocked(), T0 + 24);
            Some(attempt)
        }
        _ => None,
    };
    if row == OpenNothingPending {
        for id in &items {
            f.conn
                .execute(
                    "UPDATE inbox_item SET state='retired',retired_reason='withdrawn',terminal_at_ms=?2 WHERE item_id=?1",
                    params![id, T0 + 25],
                )
                .unwrap();
        }
    }
    let current = match row {
        Claimed | ClaimedAfterUnsent => Some(claimed_attempt(&f, &release, T0 + 30)),
        Ready | ReadyAfterUnsent | Sending | SendingUnderLayer => {
            let attempt = claimed_attempt(&f, &release, T0 + 30);
            commit_all(&f, &attempt, T0 + 31);
            if matches!(row, Sending | SendingUnderLayer) {
                to_sending(&f, &attempt, T0 + 32);
            }
            Some(attempt)
        }
        _ => None,
    };
    if row == SendingUnderLayer {
        f.set(&DndLayerKey::UserFleet, T0 + 50_000, T0 + 33);
    }
    let expected = match row {
        Open | OpenNothingPending | OpenBlocked | OpenAfterUnsent | OpenAfterAbandon => {
            ReleaseState::Open
        }
        Claimed | Ready | ClaimedAfterUnsent | ReadyAfterUnsent | Sending | SendingUnderLayer => {
            ReleaseState::Claimed
        }
        Closed => ReleaseState::Closed,
        Cancelled => ReleaseState::Cancelled,
    };
    assert_eq!(f.release(&release).state, expected, "staging {row:?}");
    Stage {
        f,
        release,
        current,
        earlier,
        items,
    }
}

impl Stage {
    /// Receipts go to the attempt that reached `sending`: the current one if
    /// it did, else the earlier one, else the current one.
    fn receipt_target(&self) -> &str {
        let sending = self
            .current
            .as_deref()
            .filter(|id| self.f.attempt(id).phase == AttemptPhase::Sending);
        sending
            .or(self.earlier.as_deref())
            .or(self.current.as_deref())
            .expect("an attempt to receive")
    }

    fn apply(&self, event: Event, now: i64) -> Option<ReleaseClaimReply> {
        let f = &self.f;
        match event {
            Event::Claim => Some(store_claim(f, &self.release, true, now)),
            Event::ClaimAfterBackoff => Some(store_claim(f, &self.release, true, now + 60_000)),
            Event::Abandon => {
                let target = self.current.as_deref().or(self.earlier.as_deref());
                if let Some(target) = target {
                    f.store.inbox_abandon(target, now).unwrap();
                }
                None
            }
            Event::Unsent => {
                receipt(
                    f,
                    self.receipt_target(),
                    ReceiptOutcome::Unsent(ReturnCause::Backoff),
                    now,
                );
                None
            }
            Event::Landed => {
                receipt(f, self.receipt_target(), ReceiptOutcome::Landed, now);
                None
            }
            Event::Unknown => {
                receipt(f, self.receipt_target(), ReceiptOutcome::Unknown, now);
                None
            }
            Event::LayerSet => {
                f.set(&DndLayerKey::UserFleet, T0 + 90_000, now);
                None
            }
            Event::Recovery => {
                f.store.inbox_recover_attempts(now).unwrap();
                None
            }
        }
    }

    fn states(&self) -> Vec<ItemState> {
        self.items.iter().map(|id| self.f.item(id).state).collect()
    }

    fn current_phase(&self) -> AttemptPhase {
        self.f.attempt(self.current.as_deref().unwrap()).phase
    }
}

#[test]
fn every_cell_of_the_release_record_table() {
    use Event::*;
    use ReleaseState as S;
    use Row::*;
    let cells: &[(Row, Event, ReleaseState)] = &[
        // open
        (Open, Claim, S::Claimed),
        (OpenBlocked, Claim, S::Open),
        (OpenBlocked, ClaimAfterBackoff, S::Claimed),
        (OpenNothingPending, Claim, S::Closed),
        (OpenAfterAbandon, Abandon, S::Open),
        (OpenAfterUnsent, Unsent, S::Open),
        (OpenAfterUnsent, Landed, S::Closed),
        (OpenAfterAbandon, Landed, S::Open),
        (OpenAfterUnsent, Unknown, S::Open),
        (Open, LayerSet, S::Cancelled),
        (Open, Recovery, S::Open),
        // claimed, attempt claimed or ready
        (Claimed, Claim, S::Claimed),
        (Ready, Claim, S::Claimed),
        (Claimed, Abandon, S::Open),
        (Ready, Abandon, S::Open),
        (ClaimedAfterUnsent, Unsent, S::Claimed),
        (ClaimedAfterUnsent, Landed, S::Closed),
        (ReadyAfterUnsent, Landed, S::Closed),
        (Claimed, Landed, S::Claimed),
        (Claimed, Unknown, S::Claimed),
        (ReadyAfterUnsent, Unknown, S::Claimed),
        (Claimed, LayerSet, S::Cancelled),
        (Ready, LayerSet, S::Cancelled),
        (Claimed, Recovery, S::Open),
        (Ready, Recovery, S::Open),
        // claimed, attempt sending
        (Sending, Claim, S::Claimed),
        (Sending, Abandon, S::Claimed),
        (Sending, Unsent, S::Open),
        (SendingUnderLayer, Unsent, S::Cancelled),
        (Sending, Landed, S::Closed),
        (Sending, Unknown, S::Closed),
        (Sending, LayerSet, S::Claimed),
        (Sending, Recovery, S::Claimed),
        // closed
        (Closed, Claim, S::Closed),
        (Closed, Abandon, S::Closed),
        (Closed, Unsent, S::Closed),
        (Closed, Landed, S::Closed),
        (Closed, Unknown, S::Closed),
        (Closed, LayerSet, S::Closed),
        (Closed, Recovery, S::Closed),
        // cancelled
        (Cancelled, Claim, S::Cancelled),
        (Cancelled, Abandon, S::Cancelled),
        (Cancelled, Unsent, S::Cancelled),
        (Cancelled, Landed, S::Cancelled),
        (Cancelled, Unknown, S::Cancelled),
        (Cancelled, LayerSet, S::Cancelled),
        (Cancelled, Recovery, S::Cancelled),
    ];
    let alarmed = [
        (OpenAfterAbandon, Landed),
        (OpenAfterUnsent, Unknown),
        (Closed, Unknown),
        (Cancelled, Landed),
        (Cancelled, Unknown),
    ];
    let now = T0 + 100;
    for &(row, event, expected) in cells {
        let s = stage(row);
        let alarms = s.f.alarms();
        let reply = s.apply(event, now);
        let cell = format!("{row:?} x {event:?}");
        let record = s.f.release(&s.release);
        assert_eq!(record.state, expected, "{cell}");
        assert_eq!(
            s.f.alarms() - alarms,
            i64::from(alarmed.contains(&(row, event))),
            "{cell}"
        );
        let in_flight = vec![ItemState::InFlight; 2];
        let pending = vec![ItemState::Pending; 2];
        match (row, event) {
            (Open | OpenBlocked, Claim | ClaimAfterBackoff) => match (expected, reply) {
                (S::Claimed, Some(ReleaseClaimReply::Claimed(claimed))) => {
                    assert_eq!(claimed.attempt.trigger, ClaimTrigger::Release, "{cell}");
                    assert_eq!(
                        record.attempt_id.as_ref(),
                        Some(&claimed.attempt.attempt_id)
                    );
                    assert_eq!(s.states(), in_flight, "{cell}");
                }
                (S::Open, reply) => {
                    assert_eq!(reply, Some(ReleaseClaimReply::Blocked), "{cell}");
                    assert_eq!(s.states(), pending, "{cell}");
                }
                other => panic!("{cell}: {other:?}"),
            },
            (OpenNothingPending, Claim) => {
                assert_eq!(reply, Some(ReleaseClaimReply::Closed));
                assert!(s.f.release_attempts().is_empty(), "{cell}: no turn");
            }
            (_, Claim) => assert_eq!(reply, Some(ReleaseClaimReply::NotOpen), "{cell}"),
            (OpenAfterUnsent | ClaimedAfterUnsent | ReadyAfterUnsent, Landed) => {
                assert_eq!(s.states(), vec![ItemState::Landed; 2], "{cell}");
                if row != OpenAfterUnsent {
                    assert_eq!(s.current_phase(), AttemptPhase::Abandoned, "{cell}");
                }
            }
            (Claimed | Ready, Abandon | Recovery) => {
                assert_eq!(s.current_phase(), AttemptPhase::Abandoned, "{cell}");
                assert_eq!(s.states(), pending, "{cell}");
                assert_eq!(record.attempt_id, None, "{cell}");
                assert_eq!(record.block, None, "{cell}: abandonment records no block");
            }
            (Claimed | Ready, LayerSet) => {
                assert_eq!(s.current_phase(), AttemptPhase::Abandoned, "{cell}");
                assert_eq!(s.states(), pending, "{cell}");
            }
            (Claimed | Ready | ClaimedAfterUnsent | ReadyAfterUnsent, _) => {
                assert_eq!(s.states(), in_flight, "{cell}");
            }
            (Sending, Unsent) => {
                assert_eq!(s.states(), pending, "{cell}");
                let block = record.block.expect("the cause's block is on the record");
                assert_eq!((block.kind.as_str(), block.refusal_count), ("backoff", 1));
            }
            (SendingUnderLayer, Unsent) => assert_eq!(s.states(), pending, "{cell}"),
            (Sending, Landed) => assert_eq!(s.states(), vec![ItemState::Landed; 2], "{cell}"),
            (Closed, Landed) => {
                assert_eq!(s.states(), vec![ItemState::Landed; 2], "{cell}");
                assert!(s
                    .items
                    .iter()
                    .all(|id| s.f.item(id).terminal_at_ms == Some(T0 + 23)));
            }
            (Sending, Unknown) => {
                assert_eq!(s.states(), vec![ItemState::Unconfirmed; 2], "{cell}")
            }
            (Sending, Abandon | LayerSet | Recovery) => {
                assert_eq!(s.current_phase(), AttemptPhase::Sending, "{cell}");
                assert_eq!(s.states(), in_flight, "{cell}");
            }
            (Open | OpenAfterAbandon | OpenAfterUnsent, _) => {
                assert_eq!(s.states(), pending, "{cell}");
            }
            _ => {}
        }
    }
}

#[test]
fn release_record_writes_commit_in_the_transaction_of_the_expiry_abandonment_or_receipt() {
    // The episode end: a refused record insert rolls the clear back with it.
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    f.set(&own(), T0 + 1_000, T0);
    f.post("completion", "held", Attention::Wake);
    f.conn
        .execute_batch(
            "CREATE TRIGGER refuse_release BEFORE INSERT ON inbox_release
             BEGIN SELECT RAISE(ABORT,'refused'); END;",
        )
        .unwrap();
    assert!(f.store.inbox_dnd_clear(&own(), T0 + 10).is_err());
    assert_eq!(f.store.inbox_dnd_layers_for(HEAD).unwrap().len(), 1);
    assert_eq!(
        f.store.inbox_dnd_intervals(HEAD).unwrap()[0].ended_at_ms,
        None
    );
    f.conn.execute_batch("DROP TRIGGER refuse_release").unwrap();
    f.clear(&own(), T0 + 20);
    assert_eq!(f.releases().len(), 1);

    // Abandonment: a refused reopen rolls the abandonment back with it.
    let s = stage(Row::Claimed);
    s.f.conn
        .execute_batch(
            "CREATE TRIGGER refuse_reopen BEFORE UPDATE ON inbox_release
             WHEN OLD.state='in_flight' AND NEW.state='pending'
             BEGIN SELECT RAISE(ABORT,'refused'); END;",
        )
        .unwrap();
    assert!(s
        .f
        .store
        .inbox_abandon(s.current.as_deref().unwrap(), T0 + 100)
        .is_err());
    assert_eq!(s.current_phase(), AttemptPhase::Claimed);
    assert_eq!(s.states(), vec![ItemState::InFlight; 2]);
    assert_eq!(s.f.release(&s.release).state, ReleaseState::Claimed);

    // Receipt: a refused close rolls the landing back with it.
    let s = stage(Row::Sending);
    s.f.conn
        .execute_batch(
            "CREATE TRIGGER refuse_close BEFORE UPDATE ON inbox_release
             WHEN NEW.state='closed' BEGIN SELECT RAISE(ABORT,'refused'); END;",
        )
        .unwrap();
    assert!(s
        .f
        .store
        .inbox_receipt(
            s.current.as_deref().unwrap(),
            &ReceiptOutcome::Landed,
            T0 + 100
        )
        .is_err());
    assert_eq!(s.current_phase(), AttemptPhase::Sending);
    assert_eq!(s.states(), vec![ItemState::InFlight; 2]);
    assert_eq!(s.f.release(&s.release).state, ReleaseState::Claimed);
}

mod runner_release {
    use super::*;
    use prefrontal_core_module::inbox::runner_head::{RunnerHeadAdapter, RunnerHeadSender};
    use prefrontal_core_module::inbox::scheduler::NoClaim;
    use prefrontal_core_store::runner_head::RunnerHeadBinding;
    use subc_protocol::ErrorBody;

    struct NoActivity;

    impl InboxObserver for NoActivity {
        fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
            None
        }
    }

    #[derive(Default)]
    struct Sender(Mutex<Vec<Value>>);

    #[async_trait]
    impl RunnerHeadSender for Sender {
        async fn send(&self, agent_id: &str, request: Value) -> Result<Value, ErrorBody> {
            assert_eq!(agent_id, HEAD);
            self.0.lock().unwrap().push(request);
            Ok(json!({"state":"pending"}))
        }
    }

    fn fixture() -> Fixture {
        let f = Fixture::new(RUNNER_HEAD_ADAPTER);
        f.store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: HEAD.into(),
                    runner_module: "thalamus-harness".into(),
                    harness: "opencode".into(),
                    native_session: "session-a".into(),
                    project_root: "/fixture".into(),
                    model: json!({"provider":"anthropic","id":"claude"}),
                    plan: json!({"identity":"plan-a"}),
                    plan_identity: "plan-a".into(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                T0,
            )
            .unwrap();
        assert!(f
            .store
            .mark_runner_head_adopted(HEAD, "plan-a", T0)
            .unwrap());
        f
    }

    fn driver(f: &Fixture, sender: Arc<Sender>) -> ReleaseDriver {
        ReleaseDriver::new(
            Arc::clone(&f.store),
            Arc::new(NoActivity),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(NoQuietHours),
        )
        .with_adapter(
            RUNNER_HEAD_ADAPTER,
            Arc::new(RunnerHeadAdapter::new(Arc::clone(&f.store), sender)),
        )
    }

    #[tokio::test]
    async fn a_runner_head_releases_its_held_peer_message_without_local_activity() {
        let f = fixture();
        f.set(&own(), T0 + 10, T0);
        f.conn
            .execute(
                "INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id)
            VALUES('pm-held','Peer','Head','held peer message',?1,?2)",
                params![T0, HEAD],
            )
            .unwrap();
        let peer = f.post_at(
            core("peer_message").with_source(
                json!({"currentness": {
                    "kind":"peer","recipient_agent_id":HEAD,"message_ids":["pm-held"]
                }}),
                false,
            ),
            notice("held-peer", Attention::Wake),
            T0,
        );
        f.store.inbox_dnd_commit_expiries(T0 + 10).unwrap();
        let record = f.releases().pop().unwrap();
        assert_eq!(record.members, vec![peer.clone()]);
        let ride = f.post_at(
            core("room_post"),
            notice("later-ride", Attention::Ride),
            T0 + 20,
        );
        let sender = Arc::new(Sender::default());
        let scheduler = InboxScheduler::new(
            Arc::clone(&f.store),
            Arc::new(NoActivity),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(
            TargetKind::Head,
            RUNNER_HEAD_ADAPTER,
            Arc::new(RunnerHeadAdapter::new(Arc::clone(&f.store), sender.clone())),
        );
        assert_eq!(
            scheduler.claim_target(&head(), false, T0 + 20).unwrap(),
            Err(NoClaim::NothingClaimable)
        );

        let driver = driver(&f, sender.clone());
        assert_eq!(driver.run_pass(T0 + 30).unwrap().sent, 0);
        assert_eq!(driver.run_pass(T0 + 60_000).unwrap().sent, 1);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while f.item(&peer).state != ItemState::Landed {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the runner admission settles the release");
        let attempt = f.release_attempts().pop().unwrap();
        assert_eq!(attempt.adapter, RUNNER_HEAD_ADAPTER);
        assert_eq!(attempt.delivery_mode, RUNNER_HEAD_QUEUE);
        assert_eq!(f.release(&record.release_id).state, ReleaseState::Closed);
        assert_eq!(sender.0.lock().unwrap().len(), 1);
        assert_eq!(driver.run_pass(T0 + 60_040).unwrap().sent, 0);
        assert!(scheduler
            .claim_target(&head(), false, T0 + 40)
            .unwrap()
            .is_err());
        assert_eq!(f.item(&ride).state, ItemState::Pending);
        assert_eq!(
            sender.0.lock().unwrap().len(),
            1,
            "an unrelated ride cannot start a turn"
        );
    }

    #[test]
    fn a_runner_release_retires_obsolete_members_and_closes_without_a_send() {
        let f = fixture();
        f.set(&own(), T0 + 10, T0);
        let obsolete = f.post_at(
            core("peer_message").with_source(
                json!({"currentness": {
                    "kind":"peer","recipient_agent_id":HEAD,"message_ids":["pm-discarded"]
                }}),
                false,
            ),
            notice("obsolete-peer", Attention::Wake),
            T0,
        );
        f.conn.execute("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id,discarded_at)
            VALUES('pm-discarded','Peer','Head','discarded',?1,?2,?1)", params![T0, HEAD]).unwrap();
        let report = driver(&f, Arc::new(Sender::default()))
            .run_pass(T0 + 20)
            .unwrap();
        assert_eq!(report.closed, 1);
        assert_eq!(report.sent, 0);
        assert_eq!(f.item(&obsolete).state, ItemState::Retired);
        assert_eq!(
            f.item(&obsolete).retired_reason.as_deref(),
            Some("obsolete")
        );
        assert_eq!(f.releases()[0].state, ReleaseState::Closed);
    }
}
