use crate::inbox::scheduler::DeliveryOutcome;
use crate::runtime_tests::others::inbox_runner_head_queue::Fixture;
use cortexkit_role_agent_inbox::post::Attention;
use cortexkit_role_agent_inbox::read::ItemState;
use cortexkit_role_tool_display::{WakeAgent, WakeItem, WakeWrite};
use prefrontal_core::peer_messages::types::{EnqueueMessageInput, PeerMessageUrgency};
use prefrontal_core::peer_messages::PeerMessageStore;
use prefrontal_core::rooms::RoomIdentity;
use prefrontal_core_store::inbox::{AttemptPhase, InboxContext};
use prefrontal_core_store::inbox::{InboxAttempt, InboxItem, InboxTarget, RUNNER_HEAD_QUEUE};
use prefrontal_core_store::PeerInboxRecipient;
use serde_json::json;

const SENDER: &str = "agent_01234567";
pub(super) const RECIPIENT: &str = "agent_89abcdef";

pub(super) fn peer_fixture() -> Fixture {
    peer_fixture_with_status(false)
}

fn peer_fixture_with_status(supported: bool) -> Fixture {
    let f = Fixture::new(supported);
    f.store
        .register_inbox_test_head(SENDER, "opencode", "inviter-session")
        .unwrap();
    f.conn
        .execute(
            "UPDATE agent SET name='Inviter' WHERE agent_id=?1",
            [SENDER],
        )
        .unwrap();
    f.store
        .register_inbox_test_head(RECIPIENT, "opencode", "recipient-session")
        .unwrap();
    let mut binding = f.store.runner_head_binding("head").unwrap().unwrap();
    binding.agent_id = RECIPIENT.into();
    binding.native_session = "recipient-session".into();
    f.store.record_runner_head_plan(&binding, 1).unwrap();
    assert!(f
        .store
        .mark_runner_head_host_started(RECIPIENT, "test-plan", 1)
        .unwrap());
    assert!(f
        .store
        .mark_runner_head_adopted(RECIPIENT, "test-plan", 1)
        .unwrap());
    f
}

fn enqueue_room_notice(f: &Fixture, id: &str, body: &str, urgency: PeerMessageUrgency) {
    crate::inbox::family_c::enqueue_room_notice(
        &f.store,
        &EnqueueMessageInput {
            send_id: Some(id.into()),
            reply_to_pmid: None,
            one_way: false,
            from_name: "Inviter".into(),
            from_session_id: "inviter-session".into(),
            from_harness: Some("opencode".into()),
            to_name: "Head".into(),
            to_session_id: "recipient-session".into(),
            to_harness: Some("opencode".into()),
            to_directory: "/project".into(),
            body: body.into(),
            urgency: Some(urgency),
            created_at: None,
        },
        &RoomIdentity::new("opencode", "inviter-session"),
    )
    .unwrap();
}

pub(super) fn enqueue_peer(f: &Fixture, id: &str, body: &str) {
    crate::agent_registry_ops::queue_peer_delivery_with_session(
        &f.store,
        RECIPIENT,
        id,
        Some(id),
        None,
        false,
        "Inviter",
        Some(SENDER),
        Some(&RoomIdentity::new("opencode", "inviter-session")),
        body,
        "normal",
        Some("recipient-session"),
    )
    .unwrap();
}

pub(super) fn pending_peer(f: &Fixture, id: &str) -> InboxItem {
    f.store
        .inbox_pending_items(&InboxTarget::Head(RECIPIENT.into()))
        .unwrap()
        .into_iter()
        .find(|item| item.family == "peer_message" && item.source["message_ids"] == json!([id]))
        .expect("queued peer notice")
}

fn mark_peer_read(f: &Fixture, id: &str, agent: &str, session: &str, now: i64) -> bool {
    let reader = f.store.get_agent_row(agent).unwrap().unwrap();
    f.store
        .mark_read_for_recipient(
            id,
            session,
            "pj-queue-test",
            &PeerInboxRecipient {
                agent_id: agent.into(),
                name: reader.name,
            },
            now,
        )
        .unwrap()
}

#[tokio::test]
async fn peer_read_retires_only_the_read_message_before_runner_delivery() {
    let f = peer_fixture();
    let read = "pm_1111111111111111";
    let unread = "pm_2222222222222222";
    enqueue_peer(&f, read, "Already read in the peer inbox");
    enqueue_peer(&f, unread, "Still unread");
    let wake = pending_peer(&f, read);

    let now = crate::clock::now_ms();
    assert!(mark_peer_read(
        &f,
        read,
        RECIPIENT,
        "recipient-session",
        now
    ));
    let retired = f.store.inbox_get(&wake.item_id).unwrap().unwrap();
    assert_eq!(retired.state, ItemState::Retired);
    assert_eq!(
        retired.retired_reason.as_deref(),
        Some("read_in_peer_inbox")
    );
    assert_eq!(retired.terminal_at_ms, Some(now));

    // The real runner adapter writes a wake record with only the unread message.
    assert_peer_wake(f, unread, "Still unread", "Still unread").await;
}

#[test]
fn another_agent_cannot_retire_a_pending_peer_wake() {
    let f = peer_fixture();
    let id = "pm_3333333333333333";
    enqueue_peer(&f, id, "Not for the invoker");
    let wake = pending_peer(&f, id);

    assert!(!mark_peer_read(
        &f,
        id,
        SENDER,
        "inviter-session",
        crate::clock::now_ms(),
    ));
    assert_eq!(f.store.inbox_get(&wake.item_id).unwrap().unwrap(), wake);
}

#[test]
fn peer_read_does_not_retire_an_in_flight_wake() {
    let f = peer_fixture();
    let id = "pm_4444444444444444";
    enqueue_peer(&f, id, "Already claimed by the runner");
    let pending = pending_peer(&f, id);
    let scheduler = f.scheduler();
    let now = peer_wake_ready_at(&f);
    let _claim = scheduler
        .claim_target(&InboxTarget::Head(RECIPIENT.into()), false, now)
        .unwrap()
        .expect("runner peer delivery");
    let in_flight = f.store.inbox_get(&pending.item_id).unwrap().unwrap();
    assert_eq!(in_flight.state, ItemState::InFlight);
    assert!(in_flight.attempt_id.is_some());

    assert!(mark_peer_read(&f, id, RECIPIENT, "recipient-session", now,));
    assert_eq!(
        f.store.inbox_get(&pending.item_id).unwrap().unwrap(),
        in_flight
    );
}

pub(super) fn peer_wake_ready_at(f: &Fixture) -> i64 {
    let now = crate::clock::now_ms();
    let binding = f.store.runner_head_binding(RECIPIENT).unwrap().unwrap();
    f.store
        .record_runner_head_observation(
            &binding,
            &prefrontal_core_store::runner_head::RunnerHeadObservation {
                busy: Some(false),
                last_turn_end_ms: Some(now),
                observed_at_ms: Some(now),
                ..Default::default()
            },
        )
        .unwrap();
    now + 60_001
}

/// A person changes the model of a head without credit. Its waiting notices must not sit out the
/// minute that follows an ordinary turn.
#[tokio::test]
async fn a_turn_that_no_account_could_pay_starts_no_idle_minute() {
    for (account_wait, claimed) in [(None, false), (Some("run-ended"), true)] {
        let f = peer_fixture();
        let id = "pm_1234567890abcdef";
        enqueue_room_notice(&f, id, "Waits for its reader", PeerMessageUrgency::Low);
        let created = pending_peer(&f, id).created_at_ms;
        let binding = f.store.runner_head_binding(RECIPIENT).unwrap().unwrap();
        let ended = created + 50_000;
        assert!(f
            .store
            .record_runner_head_observation(
                &binding,
                &prefrontal_core_store::runner_head::RunnerHeadObservation {
                    busy: Some(false),
                    observed_at_ms: Some(ended),
                    last_turn_end_ms: Some(ended),
                    last_finished_run: Some("run-ended".into()),
                    last_account_wait_run: account_wait.map(str::to_owned),
                    ..Default::default()
                },
            )
            .unwrap());
        let claim = f
            .scheduler()
            .claim_target(
                &InboxTarget::Head(RECIPIENT.into()),
                false,
                created + 60_001,
            )
            .unwrap();
        assert_eq!(claim.is_ok(), claimed, "account wait {account_wait:?}");
    }
}

#[tokio::test]
async fn inbox_scheduler_rearms_runner_coalescing_after_restart() {
    use super::{ManualAdapter, Observer};
    use crate::inbox::scheduler::{InboxScheduler, SchedulerState, TargetKind};
    use crate::session_activity::SessionActivityTracker;
    use prefrontal_core_store::inbox::RUNNER_HEAD_ADAPTER;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
    use std::sync::Arc;

    let f = peer_fixture();
    let id = "pm_1234567890abcdef";
    enqueue_room_notice(&f, id, "Low urgency after restart", PeerMessageUrgency::Low);
    let item = pending_peer(&f, id);
    let idle_at = item.created_at_ms - 600_000;
    let binding = f.store.runner_head_binding(RECIPIENT).unwrap().unwrap();
    assert!(f
        .store
        .record_runner_head_observation(
            &binding,
            &prefrontal_core_store::runner_head::RunnerHeadObservation {
                busy: Some(false),
                observed_at_ms: Some(idle_at),
                last_turn_end_ms: Some(idle_at),
                ..Default::default()
            }
        )
        .unwrap());

    let Fixture {
        _scratch,
        conn,
        store,
        sender,
        adapter,
    } = f;
    drop((conn, store, sender, adapter));
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "queue-test",
            _scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    let old_observation = store.runner_head_observation(RECIPIENT).unwrap();
    assert_eq!(old_observation.busy, Some(false));
    assert_eq!(old_observation.observed_at_ms, Some(idle_at));
    let tracker = Arc::new(SessionActivityTracker::default());
    let ended = serde_json::from_value(json!({
        "type": "turn_ended", "sessionID": binding.native_session, "stop_reason": "stop"
    }))
    .unwrap();
    tracker.observe(&ended, idle_at);
    let scheduler = InboxScheduler::new(
        store.clone(),
        Arc::new(Observer { idle: false }),
        Arc::new(crate::inbox::family_a::CoreTemplates::new(store.clone())),
        Arc::new(crate::inbox::family_f::OperationalReadiness::new(
            store.clone(),
            tracker.clone(),
        )),
    )
    .with_adapter(
        TargetKind::Head,
        RUNNER_HEAD_ADAPTER,
        Arc::new(ManualAdapter(None)),
    );
    let state = SchedulerState::default();
    let due = item.created_at_ms + 60_000;

    let before = scheduler
        .run_shared_pass(&state, &tracker, due - 1)
        .await
        .unwrap();
    assert_eq!(before.sent, 0);
    assert_eq!(
        before.next_due,
        Some(Ok(Some(due))),
        "the boot pass must arm the remaining coalescing window"
    );
    let at_due = scheduler
        .run_shared_pass(&state, &tracker, due)
        .await
        .unwrap();
    assert_eq!(
        at_due.sent, 1,
        "an elapsed deadline must bypass pass coalescing"
    );
    assert_eq!(
        store.runner_head_observation(RECIPIENT).unwrap(),
        old_observation
    );
}

async fn send_peer_bundle(f: &Fixture, now: i64) -> Option<InboxAttempt> {
    let scheduler = f.scheduler();
    let pending = scheduler
        .claim_target(&InboxTarget::Head(RECIPIENT.into()), false, now)
        .unwrap()
        .ok()?;
    let DeliveryOutcome::Sent { attempt_id } = scheduler.deliver(pending, now).unwrap() else {
        panic!("expected runner peer send");
    };
    let attempt = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
    assert_eq!(attempt.delivery_mode, RUNNER_HEAD_QUEUE);
    f.adapter.deliver(attempt).await;
    let attempt = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
    assert_eq!(attempt.phase, AttemptPhase::Sending);
    Some(attempt)
}

const READ_PEER: &str = "pm_5555555555555555";
const OTHER_PEER: &str = "pm_6666666666666666";

async fn queue_two_peers(f: &Fixture) -> (InboxItem, InboxItem, InboxAttempt, i64) {
    enqueue_peer(f, READ_PEER, "Already seen body");
    enqueue_peer(f, OTHER_PEER, "Other peer body");
    let first = pending_peer(f, READ_PEER);
    let second = pending_peer(f, OTHER_PEER);
    let now = peer_wake_ready_at(f);
    let attempt = send_peer_bundle(f, now).await.unwrap();
    for item in [&first, &second] {
        let queued = f.item(&item.item_id);
        assert_eq!(queued.state, ItemState::InFlight);
        assert_eq!(
            queued.attempt_id.as_deref(),
            Some(attempt.attempt_id.as_str())
        );
    }
    (first, second, attempt, now)
}

fn read_peer(f: &Fixture, id: &str, now: i64) {
    assert!(mark_peer_read(f, id, RECIPIENT, "recipient-session", now));
}

fn assert_read_retired(f: &Fixture, item: &InboxItem) {
    let item = f.item(&item.item_id);
    assert_eq!(item.state, ItemState::Retired);
    assert_eq!(item.retired_reason.as_deref(), Some("read_in_peer_inbox"));
}

fn stranded_peer_count(f: &Fixture, now: i64) -> i64 {
    let [stranded, _, _] = crate::diagnostics_findings::inbox_checks(
        f.store.diagnostics_stranded_inbox(now, now).unwrap(),
        now,
        &Default::default(),
    );
    stranded.map_or(0, |finding| {
        assert_eq!(finding.name, "stranded_inbox_items");
        finding.count
    })
}

#[test]
fn stranded_inbox_finding_ignores_runner_peer_under_person_sleep_hold() {
    use prefrontal_core_store::inbox::{DndLayerKey, MoveHoldOwner};
    let f = peer_fixture();
    let id = "pm_1234567890abcdef";
    enqueue_room_notice(
        &f,
        id,
        "Held while the head sleeps",
        PeerMessageUrgency::Low,
    );
    let item = pending_peer(&f, id);
    let now = item.created_at_ms + 3_600_001;
    let hold = DndLayerKey::MoveHold(RECIPIENT.into());
    f.store
        .inbox_dnd_set_for(&hold, None, now - 1, MoveHoldOwner::Person)
        .unwrap()
        .unwrap();
    assert_eq!(stranded_peer_count(&f, now), 0);
    assert_eq!(f.item(&item.item_id).state, ItemState::Pending);

    f.store
        .inbox_dnd_clear_for(&hold, now, MoveHoldOwner::Person)
        .unwrap();
    let [stranded, _, _] = crate::diagnostics_findings::inbox_checks(
        f.store.diagnostics_stranded_inbox(now, now).unwrap(),
        now,
        &Default::default(),
    );
    let finding = stranded.expect("the overdue wake is stranded after the hold clears");
    assert_eq!(finding.samples[0]["item_id"], item.item_id);
    assert_eq!(
        finding.into_finding()["summary"],
        "1 wake inbox item is past its delivery deadline for a live target"
    );
}

#[tokio::test]
async fn queued_peer_read_retracts_once_and_resends_only_unread_members() {
    let f = peer_fixture_with_status(true);
    let (read, unread, original, now) = queue_two_peers(&f).await;
    assert_eq!(stranded_peer_count(&f, now + 3_600_000), 2);

    read_peer(&f, READ_PEER, now + 1);
    f.adapter
        .reconcile_queued_where(now + 2, |_| true)
        .await
        .unwrap();
    assert_eq!(f.item(&read.item_id).state, ItemState::InFlight);
    assert!(f.sender.retracted.lock().unwrap().is_empty());

    f.adapter.reconcile_queued(now + 3).await.unwrap();
    assert_eq!(
        *f.sender.retracted.lock().unwrap(),
        [original.send_id.clone()]
    );
    assert_read_retired(&f, &read);
    assert_eq!(f.item(&unread.item_id).state, ItemState::Pending);
    assert_eq!(stranded_peer_count(&f, now + 3_600_000), 1);

    let new = send_peer_bundle(&f, now + 4).await.unwrap();
    assert_ne!(original.send_id, new.send_id);
    f.adapter.reconcile_queued(now + 60_004).await.unwrap();
    assert_eq!(f.sender.retracted.lock().unwrap().len(), 1);
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    assert!(sends[0]["prompt"].as_str().unwrap().contains(READ_PEER));
    let prompt = sends[1]["prompt"].as_str().unwrap();
    assert!(prompt.contains(OTHER_PEER));
    assert!(!prompt.contains(READ_PEER));
}

#[tokio::test]
async fn negative_receipt_resends_only_unread_peer_members() {
    let f = peer_fixture_with_status(true);
    let (read, unread, original, now) = queue_two_peers(&f).await;
    read_peer(&f, READ_PEER, now + 1);
    assert_eq!(f.item(&read.item_id).state, ItemState::InFlight);

    *f.sender.status.lock().unwrap() = json!({"state":"not_delivered"});
    f.adapter.reconcile_queued(now + 2).await.unwrap();
    assert!(f.sender.retracted.lock().unwrap().is_empty());
    assert_read_retired(&f, &read);
    assert_eq!(f.item(&unread.item_id).state, ItemState::Pending);

    *f.sender.status.lock().unwrap() = json!({"state":"pending", "submission_id":"submission"});
    let new = send_peer_bundle(&f, now + 60_004).await.unwrap();
    assert_ne!(original.send_id, new.send_id);
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    let prompt = sends[1]["prompt"].as_str().unwrap();
    assert!(prompt.contains(OTHER_PEER));
    assert!(!prompt.contains(READ_PEER));
}

#[tokio::test]
async fn all_members_seen_in_peer_inbox_retract_without_a_replacement() {
    let f = peer_fixture_with_status(true);
    let (first, second, original, now) = queue_two_peers(&f).await;
    f.store
        .retire_listed_peer_wakes("recipient-session", &[READ_PEER, OTHER_PEER], now + 1)
        .unwrap();
    assert!(f.sender.retracted.lock().unwrap().is_empty());

    f.adapter.reconcile_queued(now + 2).await.unwrap();
    assert_eq!(*f.sender.retracted.lock().unwrap(), [original.send_id]);
    assert_read_retired(&f, &first);
    assert_read_retired(&f, &second);
    assert_eq!(stranded_peer_count(&f, now + 3_600_000), 0);
    assert!(send_peer_bundle(&f, now + 60_004).await.is_none());
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
    assert_eq!(
        f.store.get_message(READ_PEER).unwrap().unwrap().read_at,
        None
    );
}

#[tokio::test]
async fn queued_peer_retract_refused_as_started_is_not_retried() {
    for refusal in [json!("already_started"), json!({"state":"not_pending"})] {
        let f = peer_fixture_with_status(true);
        let (first, second, original, now) = queue_two_peers(&f).await;
        let owned = [f.item(&first.item_id), f.item(&second.item_id)];
        *f.sender.retract_reply.lock().unwrap() = refusal;

        read_peer(&f, READ_PEER, now + 1);
        f.adapter.reconcile_queued(now + 2).await.unwrap();
        read_peer(&f, OTHER_PEER, now + 3);
        f.adapter.reconcile_queued(now + 120_000).await.unwrap();
        assert_eq!(*f.sender.retracted.lock().unwrap(), [original.send_id]);
        assert_eq!([f.item(&first.item_id), f.item(&second.item_id)], owned);

        *f.sender.status.lock().unwrap() = json!({"state":"active","delivered":{"as":"turn"}});
        f.adapter.reconcile_queued(now + 150_000).await.unwrap();
        assert_eq!(f.item(&first.item_id).state, ItemState::Landed);
        assert_eq!(f.item(&second.item_id).state, ItemState::Landed);
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn runner_without_retract_keeps_its_queued_peer_bundle() {
    let f = peer_fixture_with_status(true);
    let (first, second, _, now) = queue_two_peers(&f).await;
    f.sender.describe.lock().unwrap()["capabilities"] = json!(["send_status"]);
    let owned = [f.item(&first.item_id), f.item(&second.item_id)];

    read_peer(&f, READ_PEER, now + 1);
    f.adapter.reconcile_queued(now + 2).await.unwrap();
    f.adapter.reconcile_queued(now + 120_000).await.unwrap();
    assert!(f.sender.retracted.lock().unwrap().is_empty());
    assert_eq!([f.item(&first.item_id), f.item(&second.item_id)], owned);
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn two_queued_peer_reads_within_a_minute_do_not_repeat_a_failed_retract() {
    let f = peer_fixture_with_status(true);
    let (first, second, original, now) = queue_two_peers(&f).await;
    *f.sender.retract_error.lock().unwrap() = Some(subc_protocol::ErrorBody::new(
        "unavailable",
        "the test runner is temporarily unavailable",
    ));

    read_peer(&f, READ_PEER, now + 1);
    f.adapter.reconcile_queued(now + 2).await.unwrap();
    read_peer(&f, OTHER_PEER, now + 3);
    *f.sender.retract_error.lock().unwrap() = None;
    f.adapter.reconcile_queued(now + 30_002).await.unwrap();
    assert_eq!(
        *f.sender.retracted.lock().unwrap(),
        [original.send_id.clone()]
    );
    assert_eq!(f.item(&first.item_id).state, ItemState::InFlight);
    assert_eq!(f.item(&second.item_id).state, ItemState::InFlight);

    f.adapter.reconcile_queued(now + 90_000).await.unwrap();
    assert_eq!(f.sender.retracted.lock().unwrap().len(), 2);
    assert_read_retired(&f, &first);
    assert_read_retired(&f, &second);
}

#[tokio::test]
async fn reading_a_peer_wake_does_not_retract_a_mixed_bundle() {
    let f = peer_fixture_with_status(true);
    enqueue_peer(&f, READ_PEER, "Already seen body");
    let peer = pending_peer(&f, READ_PEER);
    let notice = f
        .store
        .inbox_insert(
            &InboxContext::core("test", Attention::Wake),
            &InboxTarget::Head(RECIPIENT.into()),
            &cortexkit_role_agent_inbox::post::Notice::new(
                "non-peer",
                cortexkit_role_agent_inbox::post::Content::text(
                    "a notice that isn't a peer message",
                ),
                Attention::Wake,
            ),
            &[],
            peer.created_at_ms,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let now = peer_wake_ready_at(&f);
    let original = send_peer_bundle(&f, now).await.unwrap();
    for id in [&peer.item_id, &notice] {
        assert_eq!(f.item(id).attempt_id.as_ref(), Some(&original.attempt_id));
    }
    read_peer(&f, READ_PEER, now + 1);
    f.adapter.reconcile_queued(now + 2).await.unwrap();
    assert!(f.sender.retracted.lock().unwrap().is_empty());
    assert_eq!(f.item(&peer.item_id).state, ItemState::InFlight);
    assert_eq!(f.item(&notice).state, ItemState::InFlight);
}

async fn assert_peer_wake(f: Fixture, id: &str, body: &str, display_excerpt: &str) {
    let peer = f
        .store
        .inbox_pending_items(&InboxTarget::Head(RECIPIENT.into()))
        .unwrap()
        .into_iter()
        .find(|item| item.family == "peer_message")
        .expect("queued peer notice");
    assert_eq!(peer.source["message_ids"], json!([id]));
    assert_eq!(peer.source["recipient_agent_id"], RECIPIENT);
    assert_eq!(
        f.store.inbox_peer_sender(RECIPIENT, id).unwrap().as_deref(),
        Some(SENDER)
    );

    // Room-removal peer messages have low urgency, so add a wake notice to release them.
    f.store
        .inbox_insert(
            &InboxContext::core("test", Attention::Wake),
            &InboxTarget::Head(RECIPIENT.into()),
            &cortexkit_role_agent_inbox::post::Notice::new(
                "anchor",
                cortexkit_role_agent_inbox::post::Content::text("Wake anchor"),
                Attention::Wake,
            ),
            &[],
            peer.created_at_ms,
        )
        .unwrap()
        .unwrap();
    let now = peer_wake_ready_at(&f);
    let scheduler = f.scheduler();
    let pending = scheduler
        .claim_target(&InboxTarget::Head(RECIPIENT.into()), false, now)
        .unwrap()
        .expect("runner peer delivery");
    let DeliveryOutcome::Sent { attempt_id } = scheduler.deliver(pending, now).unwrap() else {
        panic!("expected runner peer send");
    };
    let attempt = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
    f.adapter.deliver(attempt.clone()).await;
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
    assert!(String::from_utf8(attempt.bytes.clone().unwrap())
        .unwrap()
        .contains(body));
    assert_eq!(
        f.store
            .inbox_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Settled
    );

    let mut expected = WakeItem::new(
        "peer_message",
        json!({"id":id}).as_object().unwrap().clone(),
        peer.created_at_ms,
        display_excerpt,
    );
    expected.from = Some(WakeAgent::new(SENDER));
    expected.to = Some(WakeAgent::new(RECIPIENT));
    let bytes = f
        .store
        .inbox_wake_record(&attempt.attempt_id)
        .unwrap()
        .unwrap_or_else(|| {
            panic!(
                "peer delivery {id} must persist a wake record; writer validation: {:?}",
                expected.check_writer()
            )
        });
    let write: WakeWrite = serde_json::from_slice(&bytes).unwrap();
    write.body.check_writer().unwrap();
    let records = write
        .body
        .items
        .iter()
        .filter(|item| item.kind == "peer_message")
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 1);
    let record = records[0];
    assert_eq!(record.refs, expected.refs);
    assert_eq!(record.excerpt, display_excerpt);
    assert_eq!(record.from.as_ref().unwrap().agent_id, SENDER);
    assert_eq!(
        record.from.as_ref().unwrap().display_name.as_deref(),
        Some("Inviter")
    );
    assert_eq!(record.to.as_ref().unwrap().agent_id, RECIPIENT);
    assert_eq!(f.sender.wake_writes.lock().unwrap().as_slice(), &[bytes]);
}

#[tokio::test]
async fn ordinary_peer_message_persists_and_writes_its_wake_record() {
    let f = peer_fixture();
    let id = "pm_0123456789abcdef";
    let body = "Ordinary peer message";
    enqueue_peer(&f, id, body);
    assert_peer_wake(f, id, body, body).await;
}

#[tokio::test]
async fn room_invite_peer_message_persists_and_writes_its_wake_record() {
    let f = peer_fixture();
    let id = "room-invite-11111111111111111111111111111111";
    let body = "rm_0123456789abcdef invites you: room 'fleet'. Join and read in one call: room_wait(room_id=\"rm_0123456789abcdef\") - it auto-enters you.";
    enqueue_room_notice(&f, id, body, PeerMessageUrgency::Medium);
    assert_peer_wake(
        f,
        id,
        body,
        "invites you: room 'fleet'. Join and read in one call: room_wait - it auto-enters you.",
    )
    .await;
}

#[tokio::test]
async fn room_removal_peer_message_persists_and_writes_its_wake_record() {
    let f = peer_fixture();
    let id = "room-removal-0123456789abcdef0123456789abcdef";
    let body = "The user removed you from room 'fleet' (rm_0123456789abcdef). You get no more posts or wakes from it.";
    enqueue_room_notice(&f, id, body, PeerMessageUrgency::Low);
    assert_peer_wake(
        f,
        id,
        body,
        "The user removed you from room 'fleet'. You get no more posts or wakes from it.",
    )
    .await;
}

#[tokio::test]
async fn scenario_peer_message_persists_and_writes_its_wake_record() {
    let f = peer_fixture();
    let id = "scenario-peer:0123456789abcdef";
    let body = "Scenario peer message";
    enqueue_peer(&f, id, body);
    assert_peer_wake(f, id, body, body).await;
}

#[tokio::test]
async fn generated_delivery_peer_message_persists_and_writes_its_wake_record() {
    let f = peer_fixture();
    let body = "Peer message with an automatically assigned delivery ID";
    let envelope = json!({
        "kind":"peer_message", "from_agent":"Inviter", "content":body,
        "from_session_id":"inviter-session", "from_harness":"opencode",
        "to_session_id":"recipient-session"
    });
    f.store
        .accept_peer_delivery_with_attestation(
            RECIPIENT,
            None,
            &"a".repeat(64),
            envelope.to_string().as_bytes(),
            "normal",
            None,
            Some(SENDER),
            None,
            false,
            Some("recipient-session"),
            &[],
        )
        .unwrap();
    let id: String = f
        .conn
        .query_row("SELECT id FROM peer_messages", [], |row| row.get(0))
        .unwrap();
    assert!(id.starts_with("ad_"));
    assert_eq!(id.len(), 19);
    assert_peer_wake(f, &id, body, body).await;
}

/// A turn can last for hours. A low-urgency message waits its hour for the
/// target to be idle, then rides the next tool result. An earlier message that
/// the runner keeps until the turn ends doesn't hold it back.
#[tokio::test]
async fn an_hour_old_low_message_rides_the_running_turns_next_tool_result() {
    use super::{ManualAdapter, Observer};
    use crate::inbox::scheduler::{InboxAdapter, InboxScheduler, TargetKind};
    use crate::session_activity::SessionActivityTracker;
    use prefrontal_core_store::inbox::runner_delivery::MAX_LOW_DEFER_MS;
    use prefrontal_core_store::inbox::RUNNER_HEAD_ADAPTER;
    use std::sync::Arc;

    const MINUTE: i64 = 60_000;
    let f = peer_fixture();
    let binding = f.store.runner_head_binding(RECIPIENT).unwrap().unwrap();
    let tracker = Arc::new(SessionActivityTracker::default());
    let scheduler = InboxScheduler::new(
        f.store.clone(),
        Arc::new(Observer { idle: false }),
        Arc::new(crate::inbox::family_a::CoreTemplates::new(f.store.clone())),
        Arc::new(crate::inbox::family_f::OperationalReadiness::new(
            f.store.clone(),
            tracker.clone(),
        )),
    )
    .with_adapter(
        TargetKind::Head,
        RUNNER_HEAD_ADAPTER,
        Arc::new(ManualAdapter(Some(f.adapter.clone()))),
    );
    let observe = |busy: bool, at: i64| {
        let event = if busy {
            json!({"type": "session_activity", "sessionID": binding.native_session})
        } else {
            json!({"type": "turn_ended", "sessionID": binding.native_session, "stop_reason": "stop"})
        };
        tracker.observe(&serde_json::from_value(event).unwrap(), at);
        assert!(f
            .store
            .record_runner_head_observation(
                &binding,
                &prefrontal_core_store::runner_head::RunnerHeadObservation {
                    busy: Some(busy),
                    current_run: busy.then(|| "running-turn".into()),
                    last_turn_end_ms: (!busy).then_some(at),
                    observed_at_ms: Some(at),
                    ..Default::default()
                }
            )
            .unwrap());
    };
    let target = InboxTarget::Head(RECIPIENT.into());
    let claim = |at: i64| scheduler.claim_target(&target, false, at).unwrap().ok();
    let marker = |attempt: &InboxAttempt| {
        attempt.wire_request.as_ref().unwrap()["_core_inbox_delivery"].clone()
    };

    let first = "pm_1111111111111111";
    enqueue_room_notice(&f, first, "Read this some time", PeerMessageUrgency::Low);
    let sent = pending_peer(&f, first).created_at_ms;
    observe(false, sent);
    assert!(claim(sent + MINUTE - 1).is_none());
    let pending = claim(sent + MINUTE).expect("idle for a minute");
    let DeliveryOutcome::Sent { attempt_id } = scheduler.deliver(pending, sent + MINUTE).unwrap()
    else {
        panic!("expected a send")
    };
    let idle = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
    assert_eq!(marker(&idle), "q");
    f.adapter.deliver(idle).await;

    observe(true, sent + 2 * MINUTE);
    let second = "pm_2222222222222222";
    enqueue_room_notice(&f, second, "And this", PeerMessageUrgency::Low);
    let item = pending_peer(&f, second);
    let sent = item.source["sent_at_ms"]
        .as_i64()
        .unwrap_or(item.created_at_ms);
    assert!(claim(sent + 59 * MINUTE).is_none());
    assert_eq!(MAX_LOW_DEFER_MS, 60 * MINUTE);
    let at = sent + 60 * MINUTE;
    let pending = claim(at).expect("an hour old");
    let DeliveryOutcome::Sent { attempt_id } = scheduler.deliver(pending, at).unwrap() else {
        panic!("expected a send")
    };
    let busy = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
    assert_eq!(marker(&busy), "r");
    assert_eq!(f.item(&item.item_id).state, ItemState::InFlight);

    // The marker follows the time of the claim, not the time it is asked for.
    let mut earlier = busy.clone();
    let bytes = earlier.bytes.clone().unwrap();
    let again = |attempt: &InboxAttempt| {
        f.adapter
            .wire_request_for_items(attempt, &bytes, std::slice::from_ref(&item))
            ["_core_inbox_delivery"]
            .clone()
    };
    assert_eq!(again(&busy), "r");
    earlier.created_at_ms = at - 1;
    assert_eq!(again(&earlier), "q");
}
