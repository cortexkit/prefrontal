//! Core's one consumer of the ROOM stream. Every committed room event is
//! announced through the outbox; this consumer resolves the announcement to the
//! stored event, checks its digest and runs room delivery for it. The durable
//! cursor, not a spawned task, is what carries an event across a core restart:
//! an announcement is acknowledged only after delivery succeeded, so a crash at
//! any earlier point leaves it to be redelivered.
use super::delivery_retry::{backoff, BODY_ABSENT_DELIVERY_LIMIT};
use super::subject_filter::{CheckedCursor, SubjectFilter};
use crate::manager_runtime::ManagerRuntime;
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::{BusError, StreamCursor, StreamDelivery};
use prefrontal_core::rooms::store::RoomStore;
use prefrontal_core_store::bus_outbox::RoomAnnounceContext;
use std::sync::Arc;
use std::time::Duration;

/// How the consumer paces its cursor while it handles one announcement.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Pacing {
    /// How often a running delivery reports the announcement as still in
    /// progress. The broker hands an announcement out again once its
    /// acknowledgement wait (30 seconds) passes without word from the
    /// consumer, so a slow delivery that sends prompts would otherwise be
    /// redelivered while it is still running.
    pub heartbeat: Duration,
    /// The longest any cursor call (pull, acknowledgement, negative
    /// acknowledgement, termination or progress report) may take. A call that
    /// hangs past it ends the consumer with an error, so the bus serve loop
    /// sees the consumer stop and reconnects instead of waiting on a dead
    /// connection forever.
    pub call_limit: Duration,
}

const PACING: Pacing = Pacing {
    heartbeat: Duration::from_secs(10),
    call_limit: Duration::from_secs(5),
};

/// The consumer's cursor with every call bounded by the pacing's call limit.
struct PacedCursor<'a, C> {
    cursor: &'a mut C,
    pacing: Pacing,
}

impl<C: StreamCursor> PacedCursor<'_, C> {
    async fn bounded<T>(
        limit: Duration,
        call: impl std::future::Future<Output = Result<T, BusError>>,
    ) -> Result<T, BusError> {
        tokio::time::timeout(limit, call)
            .await
            .map_err(|_| BusError::unavailable("room cursor operation timed out"))?
    }

    async fn next(&mut self) -> Result<Option<StreamDelivery>, BusError> {
        Self::bounded(self.pacing.call_limit, self.cursor.next()).await
    }

    async fn ack(&mut self) -> Result<(), BusError> {
        Self::bounded(self.pacing.call_limit, self.cursor.ack()).await
    }

    async fn nak(&mut self, delay: Duration) -> Result<(), BusError> {
        Self::bounded(self.pacing.call_limit, self.cursor.nak(delay)).await
    }

    async fn term(&mut self, reason: Option<&str>) -> Result<(), BusError> {
        Self::bounded(self.pacing.call_limit, self.cursor.term(reason)).await
    }

    async fn in_progress(&mut self) -> Result<(), BusError> {
        Self::bounded(self.pacing.call_limit, self.cursor.in_progress()).await
    }
}

/// What happened to one announcement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoomConsumeOutcome {
    /// Delivery ran and the announcement was acknowledged.
    Delivered,
    /// Delivery or the event lookup failed; the announcement was negatively
    /// acknowledged and will be redelivered after the delay.
    Retried(Duration),
    /// The announcement was recorded in `bus_quarantine` and settled without delivery.
    Quarantined(&'static str),
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default()
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Set by a test to simulate core dying just before room delivery runs:
    /// the next handled announcement returns without being settled.
    pub(crate) static CRASH_BEFORE_DELIVERY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Error returned when the simulated crash point is reached.
#[cfg(any(test, feature = "test-support"))]
pub(crate) const SIMULATED_CRASH: &str = "simulated crash before room delivery";

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Set by a test to make the next room delivery take at least this long,
    /// standing in for a delivery that waits on slow prompt sends.
    pub(crate) static DELIVERY_STALL: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
}

/// Pull and settle at most one announcement. `Ok(None)` means the pull found
/// nothing within the cursor's wait.
pub async fn consume_one<C: StreamCursor>(
    manager: &Arc<ManagerRuntime>,
    cursor: &mut C,
) -> Result<Option<RoomConsumeOutcome>, BusError> {
    consume_one_paced(manager, cursor, PACING).await
}

/// `consume_one` with explicit pacing, so tests can shorten the heartbeat and
/// the cursor call limit.
pub(crate) async fn consume_one_paced<C: StreamCursor>(
    manager: &Arc<ManagerRuntime>,
    cursor: &mut C,
    pacing: Pacing,
) -> Result<Option<RoomConsumeOutcome>, BusError> {
    let cursor = &mut PacedCursor { cursor, pacing };
    let Some(delivery) = cursor.next().await? else {
        return Ok(None);
    };
    let store = &manager.store;
    let msg_id = delivery.message.id.clone();
    let count = delivery.delivery_count;

    let row = match store.bus_lookup(&msg_id) {
        Ok(row) => row,
        Err(error) => {
            eprintln!("[bus] room announcement {msg_id} lookup failed: {error}");
            cursor.nak(backoff(count)).await?;
            return Ok(Some(RoomConsumeOutcome::Retried(backoff(count))));
        }
    };
    let target = row.as_ref().and_then(|row| {
        let seq = row.object_key2.as_deref()?.parse::<i64>().ok()?;
        (row.family == "room" && row.object_kind == "room_events")
            .then(|| (row.object_key.clone(), seq))
    });
    let event_key = target
        .as_ref()
        .map(|(room_id, seq)| (room_id.as_str(), *seq));
    if row.is_some() && target.is_none() {
        // The outbox row names something this consumer cannot deliver.
        return settle_quarantined(
            manager,
            cursor,
            &msg_id,
            None,
            "not_a_room_event",
            None,
            count,
        )
        .await;
    }
    let event = match &target {
        Some((room_id, seq)) => match store.bus_room_event(room_id, *seq) {
            Ok(event) => event,
            Err(error) => {
                eprintln!("[bus] room event for {msg_id} could not be read: {error}");
                cursor.nak(backoff(count)).await?;
                return Ok(Some(RoomConsumeOutcome::Retried(backoff(count))));
            }
        },
        None => None,
    };
    let (Some(row), Some(event)) = (row, event) else {
        // The announcement may have been published by a transaction this store
        // has not yet made visible; give it a few deliveries before giving up.
        if count >= BODY_ABSENT_DELIVERY_LIMIT {
            return settle_quarantined(
                manager,
                cursor,
                &msg_id,
                event_key,
                "body_absent",
                None,
                count,
            )
            .await;
        }
        cursor.nak(backoff(count)).await?;
        return Ok(Some(RoomConsumeOutcome::Retried(backoff(count))));
    };

    let expected = delivery.message.digest.to_string();
    let observed = match store.bus_digest(&row) {
        Ok(digest) => digest,
        Err(error) => {
            eprintln!("[bus] room event digest for {msg_id} failed: {error}");
            cursor.nak(backoff(count)).await?;
            return Ok(Some(RoomConsumeOutcome::Retried(backoff(count))));
        }
    };
    if observed != expected {
        // The stored event is not the one that was announced. Settle any
        // pending hand wake for it so a later room delivery cannot pick it up.
        return settle_quarantined(
            manager,
            cursor,
            &msg_id,
            event_key,
            "digest_mismatch",
            Some((&expected, &observed)),
            count,
        )
        .await;
    }

    let snapshot = match store.get_room(&event.room_id) {
        Ok(Some(snapshot)) => snapshot,
        Ok(None) => {
            return settle_quarantined(
                manager,
                cursor,
                &msg_id,
                event_key,
                "room_absent",
                None,
                count,
            )
            .await;
        }
        Err(error) => {
            eprintln!("[bus] room snapshot for {msg_id} failed: {error}");
            cursor.nak(backoff(count)).await?;
            return Ok(Some(RoomConsumeOutcome::Retried(backoff(count))));
        }
    };
    let caller = announced_caller(&msg_id, row.context_json.as_deref());

    #[cfg(any(test, feature = "test-support"))]
    if CRASH_BEFORE_DELIVERY.with(|crash| crash.replace(false)) {
        return Err(BusError::unavailable(SIMULATED_CRASH));
    }
    let room_id = event.room_id.clone();
    #[cfg(any(test, feature = "test-support"))]
    let stall = DELIVERY_STALL.with(|stall| stall.replace(Duration::ZERO));
    let delivery = async {
        #[cfg(any(test, feature = "test-support"))]
        if !stall.is_zero() {
            tokio::time::sleep(stall).await;
        }
        manager
            .process_room_delivery(caller, room_id, snapshot, vec![event])
            .await
    };
    tokio::pin!(delivery);
    // Report progress while delivery runs so the broker does not hand the
    // announcement out again mid-delivery. If a progress report fails, the
    // delivery is dropped unfinished: every delivery step is idempotent and
    // the unacknowledged announcement is redelivered.
    let delivered = loop {
        tokio::select! {
            result = &mut delivery => break result,
            _ = tokio::time::sleep(pacing.heartbeat) => cursor.in_progress().await?,
        }
    };
    match delivered {
        Ok(()) => {
            cursor.ack().await?;
            Ok(Some(RoomConsumeOutcome::Delivered))
        }
        Err(error) => {
            eprintln!("[bus] room delivery for {msg_id} will be retried: {error}");
            cursor.nak(backoff(count)).await?;
            Ok(Some(RoomConsumeOutcome::Retried(backoff(count))))
        }
    }
}

/// The caller an announcement recorded. A `{"system": ...}` marker (an event
/// appended on nobody's behalf) and the boot re-announcement's empty context
/// both mean "no caller" and are expected, so they are not logged.
fn announced_caller(msg_id: &str, context_json: Option<&str>) -> Option<RoomAnnounceContext> {
    let text = context_json?;
    if let Ok(context) = serde_json::from_str::<RoomAnnounceContext>(text) {
        return Some(context);
    }
    let is_system_marker = serde_json::from_str::<serde_json::Value>(text)
        .is_ok_and(|value| value.get("system").is_some_and(|reason| reason.is_string()));
    if !is_system_marker {
        eprintln!("[bus] room announcement {msg_id} has an unreadable context; delivering without a caller");
    }
    None
}

/// Record the quarantine (settling the named event's pending hand wake in the same
/// transaction) and then settle the delivery: acknowledged for a digest
/// mismatch, terminated otherwise. If the quarantine cannot be recorded the
/// announcement is negatively acknowledged instead, so it is never dropped
/// while its hand wake is still deliverable.
async fn settle_quarantined<C: StreamCursor>(
    manager: &ManagerRuntime,
    cursor: &mut PacedCursor<'_, C>,
    msg_id: &str,
    event: Option<(&str, i64)>,
    reason: &'static str,
    digests: Option<(&str, &str)>,
    count: u64,
) -> Result<Option<RoomConsumeOutcome>, BusError> {
    eprintln!("[bus] room announcement {msg_id} quarantined: {reason}");
    let recorded = manager.store.bus_quarantine_room_event(
        msg_id,
        event,
        reason,
        digests.map(|(expected, _)| expected),
        digests.map(|(_, observed)| observed),
        now_ms(),
    );
    if let Err(error) = recorded {
        eprintln!("[bus] recording quarantine for {msg_id} failed: {error}");
        cursor.nak(backoff(count)).await?;
        return Ok(Some(RoomConsumeOutcome::Retried(backoff(count))));
    }
    if reason == "digest_mismatch" {
        cursor.ack().await?;
    } else {
        cursor.term(Some(reason)).await?;
    }
    Ok(Some(RoomConsumeOutcome::Quarantined(reason)))
}

/// Consume until the cursor fails, returning why; the caller reconnects and binds again.
pub(crate) fn checked_cursor<C: StreamCursor>(
    account: &AccountNames,
    cursor: C,
) -> CheckedCursor<C> {
    SubjectFilter::new(
        format!(
            "{}/{}",
            account.streams().room,
            prefrontal_core::module_name!("m_", "")
        ),
        vec![account.room_binding()],
    )
    .check_cursor(cursor)
}

pub async fn run<C: StreamCursor>(
    manager: Arc<ManagerRuntime>,
    account: AccountNames,
    cursor: C,
) -> String {
    let mut cursor = checked_cursor(&account, cursor);
    loop {
        if let Err(error) = consume_one(&manager, &mut cursor).await {
            return error.to_string();
        }
    }
}

/// Consumer tests that need a full `ManagerRuntime`; expanded inside the
/// manager runtime's test module, where its `runtime()` fixture lives.
#[cfg(test)]
macro_rules! room_consumer_manager_tests_items {
    () => {
        mod room_consumer_tests {
            use super::runtime;
            use crate::bus::publisher::{drain_one, publish_head, tests::MemoryPublisher, Publish};
            use crate::bus::room_consumer::{
                checked_cursor, consume_one, consume_one_paced, Pacing, RoomConsumeOutcome, CRASH_BEFORE_DELIVERY,
                DELIVERY_STALL, SIMULATED_CRASH,
            };
            use prefrontal_core::MODULE_ID as CORE_MODULE_ID;
            use crate::manager_runtime::ManagerRuntime;
            use cortexkit_bus_inmemory::{InMemoryBus, InMemoryConfig, InMemoryStreamCursor};
            use cortexkit_bus_naming::AccountNames;
            use cortexkit_bus_trait::{DurableOwner, Stream, StreamCursor};
            use prefrontal_core::rooms::{
                CreateRoomInput, EnterRoomInput, JoinPolicy, RoomIdentity, RoomInviteeInput,
                RoomKind, RoomMemberRole, RoomPostInput,
            };
            use prefrontal_core_store::agent_registry::{
                AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
            };
            use prefrontal_core_store::bus_outbox::{
                with_room_announce_context, with_room_caller, RoomAnnounceContext,
            };

            use std::sync::Arc;

            const ROOM: &str = "consume-room";


            struct Fixture {
                runtime: Arc<ManagerRuntime>,
                bus: InMemoryBus,
                other_bus: InMemoryBus,
                chair: RoomIdentity,
                alpha: (String, RoomIdentity),
                beta: (String, RoomIdentity),
            }

            // Each in-memory bus has one stream. Keep peer invitation
            // announcements on a separate stream, as production routing does.
            struct RoomStreamPublisher {
                room: MemoryPublisher,
                other: MemoryPublisher,
            }
            #[async_trait::async_trait]
            impl Publish for RoomStreamPublisher {
                async fn publish(&self, row: &prefrontal_core_store::bus_outbox::OutboxRow, digest: &str)
                    -> Result<cortexkit_bus_trait::PublishReceipt, String>
                {
                    if row.family == "room" { self.room.publish(row,digest).await }
                    else { self.other.publish(row,digest).await }
                }
            }

            fn account() -> AccountNames {
                AccountNames::derive("box_test").unwrap()
            }

            /// A channel with a chair and two entered members, all registry agents.
            fn fixture() -> Fixture {
                let runtime = runtime();
                let binding = runtime.store.ensure_local_machine_binding().unwrap();
                let make_agent = |name: &str| {
                    runtime
                        .store
                        .create_agent_row(&CreateAgentRow {
                            name: name.to_owned(),
                            tag: name.to_ascii_lowercase(),
                            role: AgentRole::Head,
                            project_id: Some(format!("consume-{name}")),
                            workspace_id: None,
                            persona_ref: None,
                            residence: AgentResidence {
                                machine_id: binding.machine_id.clone(),
                                harness: ResidenceHarness::OpenCode,
                                address_json: format!(
                                    r#"{{"server":"consume","session":"{name}","version":1}}"#
                                ),
                                epoch: 0,
                                state: ResidenceState::Live,
                            },
                            created_at_ms: 1000,
                        })
                        .unwrap()
                };
                let chair = make_agent("CONSUMECHAIR");
                let alpha = make_agent("CONSUMEALPHA");
                let beta = make_agent("CONSUMEBETA");
                let invitee = |agent: &prefrontal_core_store::agent_registry::AgentRow| {
                    RoomInviteeInput {
                        identity: RoomIdentity::new("opencode", &agent.name),
                        agent_id: Some(agent.agent_id.clone()),
                        display_name: Some(agent.name.clone()),
                        role: RoomMemberRole::Member,
                        last_route: None,
                    }
                };
                let mut create =
                    CreateRoomInput::meeting(ROOM, vec![invitee(&alpha), invitee(&beta)]);
                create.room_id = Some(ROOM.into());
                create.mode = RoomKind::Channel;
                create.join_policy = JoinPolicy::InviteOnly;
                create.chair_agent_id = Some(chair.agent_id.clone());
                create.now = Some(2000);
                let chair_identity = RoomIdentity::new("opencode", "CONSUMECHAIR");
                let alpha_identity = RoomIdentity::new("opencode", "CONSUMEALPHA");
                let beta_identity = RoomIdentity::new("opencode", "CONSUMEBETA");
                with_room_caller(&chair_identity, || {
                    runtime.store.create_room(&chair_identity, &create)
                })
                .unwrap();
                for (identity, now) in [(&alpha_identity, 3_000), (&beta_identity, 4_000)] {
                    runtime
                        .store
                        .enter_with_events(
                            ROOM,
                            identity,
                            &EnterRoomInput {
                                last_route: None,
                                send_id: None,
                                now: Some(now),
                            },
                        )
                        .unwrap();
                }
                let bus = InMemoryBus::new(
                    InMemoryConfig::default().with_durable(DurableOwner::Module(CORE_MODULE_ID)),
                );
                Fixture {
                    runtime,
                    bus,
                    other_bus: InMemoryBus::new(InMemoryConfig::default()),
                    chair: chair_identity,
                    alpha: (alpha.agent_id, alpha_identity),
                    beta: (beta.agent_id, beta_identity),
                }
            }

            impl Fixture {
                /// Post as `author` the way the room op does: inside the caller's
                /// announce context. Returns the post's seq.
                fn post(&self, author: &RoomIdentity, text: &str, now: i64) -> i64 {
                    let context = RoomAnnounceContext {
                        caller: author.clone(),
                        caller_directory: "/consume".into(),
                    };
                    with_room_announce_context(&context, || {
                        self.runtime.store.post_with_events(
                            ROOM,
                            author,
                            &RoomPostInput {
                                text: text.into(),
                                reply_to_seq: None,
                                lease_generation: None,
                                send_id: Some(format!("consume-send-{now}")),
                                now: Some(now),
                            },
                        )
                    })
                    .unwrap()
                    .events
                    .last()
                    .unwrap()
                    .seq
                }

                async fn publish_all(&self) {
                    let publisher = RoomStreamPublisher {
                        room: MemoryPublisher(self.bus.clone()),
                        other: MemoryPublisher(self.other_bus.clone()),
                    };
                    while drain_one(self.runtime.store.clone(), &account(), &publisher, 50_000)
                        .await
                        .unwrap()
                    {}
                }

                async fn cursor(&self) -> InMemoryStreamCursor {
                    self.bus
                        .consumer(DurableOwner::Module(CORE_MODULE_ID))
                        .await
                        .unwrap()
                }

                async fn consume_all(&self) -> Vec<RoomConsumeOutcome> {
                    let mut cursor = self.cursor().await;
                    let mut outcomes = Vec::new();
                    while let Some(outcome) =
                        consume_one(&self.runtime, &mut cursor).await.unwrap()
                    {
                        outcomes.push(outcome);
                    }
                    outcomes
                }

                /// The post seqs this member's room inbox item covers, in
                /// order. Group (d) posts one fold item per member instead
                /// of a wake fire per post, so this is the same "who was
                /// reached" invariant in the inbox representation.
                fn room_post_fires(&self, agent_id: &str) -> Vec<i64> {
                    let mut seqs = self
                        .runtime
                        .store
                        .inbox_pending_items(
                            &prefrontal_core_store::inbox::InboxTarget::Head(agent_id.to_owned()),
                        )
                        .unwrap()
                        .into_iter()
                        .filter(|item| item.family == "room_post")

                        .filter_map(|item| item.source["room_fold"]["generation"].as_i64())
                        .collect::<Vec<_>>();
                    seqs.sort();
                    seqs
                }
            }

            #[tokio::test]
            async fn bus_room_post_produces_one_fire_per_addressed_member_via_consumer() {
                let f = fixture();
                let seq = f.post(&f.chair, "@CONSUMEALPHA @CONSUMEBETA please both look", 10_000);
                // Each addressed member has an inbox item before the announcement
                // is consumed. Consuming it must not mint a second item.
                for agent in [&f.alpha.0, &f.beta.0] {
                    let items = f
                        .runtime
                        .store
                        .inbox_pending_items(
                            &prefrontal_core_store::inbox::InboxTarget::Head(agent.clone()),
                        )
                        .unwrap();
                    assert_eq!(items.len(), 1, "one item per addressed member at commit");
                    assert_eq!(
                        items[0].source["room_fold"]["generation"].as_i64(),
                        Some(seq)
                    );
                }
                f.publish_all().await;
                let outcomes = f.consume_all().await;
                assert!(!outcomes.is_empty());
                assert!(
                    outcomes.iter().all(|o| *o == RoomConsumeOutcome::Delivered),
                    "{outcomes:?}"
                );
                assert_eq!(f.room_post_fires(&f.alpha.0), vec![seq]);
                assert_eq!(f.room_post_fires(&f.beta.0), vec![seq]);
            }

            #[tokio::test]
            async fn bus_room_acks_off_subject_without_delivering_the_post() {
                let f = fixture();
                let seq = f.post(&f.chair, "@CONSUMEALPHA hello", 10_000);
                let row = f.runtime.store.bus_lookup(&format!("room:{ROOM}:{seq}")).unwrap().unwrap();
                let digest: cortexkit_bus_trait::ContentDigest = f.runtime.store.bus_digest(&row).unwrap().parse().unwrap();
                let owner = DurableOwner::Module(CORE_MODULE_ID);
                let bus = InMemoryBus::new(InMemoryConfig::default()
                    .with_durable(owner)
                    .with_deduplication_window(std::time::Duration::ZERO));
                for subject in [format!("ck.box_test.room.{ROOM}.leave"), account().room_post(ROOM).unwrap()] {
                    assert!(!bus.publish(&subject, &row.msg_id, digest, Default::default()).await.unwrap().duplicate());
                }
                let mut cursor = checked_cursor(&account(), bus.consumer(owner).await.unwrap());
                assert_eq!(consume_one(&f.runtime, &mut cursor).await.unwrap(), None);
                assert_eq!(consume_one(&f.runtime, &mut cursor).await.unwrap(), Some(RoomConsumeOutcome::Delivered));
                assert!(cursor.next().await.unwrap().is_none());
                assert!(!bus.events().iter().any(|event| matches!(event, cortexkit_bus_inmemory::BackendEvent::StreamTerminated { .. })));
            }

            #[tokio::test]
            async fn bus_room_digest_mismatch_is_quarantined_with_no_fire() {
                let f = fixture();
                // Deliver the setup events first so the tampered post's
                // announcement is the next one the consumer sees.
                f.publish_all().await;
                f.consume_all().await;
                let seq = f.post(&f.chair, "@CONSUMEALPHA the original text", 10_000);
                f.publish_all().await;
                // The stored event no longer matches what was announced.
                let conn = rusqlite::Connection::open(&f.runtime.core_ctx.sqlite_path).unwrap();
                conn.execute(
                    "UPDATE room_events SET body_json = json_set(body_json, '$.text', 'forged') WHERE room_id = ?1 AND seq = ?2",
                    rusqlite::params![ROOM, seq],
                )
                .unwrap();
                let outcomes = f.consume_all().await;
                assert_eq!(
                    outcomes,
                    vec![RoomConsumeOutcome::Quarantined("digest_mismatch")]
                );
                // Group (d): the inbox item commits with the post, so the
                // member is reached even though the announcement was refused.
                assert_eq!(f.room_post_fires(&f.alpha.0), vec![seq]);
                let quarantined: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM bus_quarantine WHERE reason = 'digest_mismatch' AND msg_id = ?1",
                        [format!("room:{ROOM}:{seq}")],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(quarantined, 1);
                // The mismatched announcement was settled, not left to redeliver.
                assert!(f.consume_all().await.is_empty());
            }

            #[tokio::test]
            async fn bus_room_quarantined_post_is_never_delivered_by_a_later_post() {
                let f = fixture();
                f.publish_all().await;
                f.consume_all().await;
                let forged = f.post(&f.chair, "@CONSUMEALPHA post A", 10_000);
                f.publish_all().await;
                let conn = rusqlite::Connection::open(&f.runtime.core_ctx.sqlite_path).unwrap();
                conn.execute(
                    "UPDATE room_events SET body_json = json_set(body_json, '$.text', 'forged') WHERE room_id = ?1 AND seq = ?2",
                    rusqlite::params![ROOM, forged],
                )
                .unwrap();
                assert_eq!(
                    f.consume_all().await,
                    vec![RoomConsumeOutcome::Quarantined("digest_mismatch")]
                );

                // Production for a clean post B drains the whole room; A must not ride it.
                let clean = f.post(&f.chair, "@CONSUMEALPHA post B", 20_000);
                f.publish_all().await;
                assert_eq!(f.consume_all().await, vec![RoomConsumeOutcome::Delivered]);
                // Both posts' items commit with their posts; A's announcement
                // was quarantined, so nothing re-produces or duplicates them.
                assert_eq!(
                    f.room_post_fires(&f.alpha.0),
                    vec![clean],
                    "the clean post's item replaced the quarantined one's pending edition"
                );
            }

            #[tokio::test]
            async fn bus_room_restart_with_unpublished_rows_produces_each_fire_once() {
                let f = fixture();
                // Publish the registration announcements to their own stream first.
                f.publish_all().await;
                assert!(f.consume_all().await.iter().all(|o| *o == RoomConsumeOutcome::Delivered));
                f.post(&f.chair, "@CONSUMEALPHA first", 10_000);
                let second = f.post(&f.chair, "@CONSUMEALPHA second", 20_000);
                let publisher = RoomStreamPublisher {
                    room: MemoryPublisher(f.bus.clone()),
                    other: MemoryPublisher(f.other_bus.clone()),
                };
                // Core dies after the broker accepted the head row but before the
                // outbox recorded it, so the restarted publisher sends it again.
                // The in-memory stream keeps both copies (no duplicate window).
                loop {
                    let next = f.runtime.store.bus_pending().unwrap().unwrap();
                    let (seq, stream_seq) = publish_head(f.runtime.store.clone(), &account(), &publisher)
                        .await.unwrap().unwrap();
                    assert_eq!(seq, next.outbox_seq);
                    if next.family == "room" {
                        break;
                    }
                    f.runtime.store.bus_stamp(seq, stream_seq, 50_000).unwrap();
                }
                f.publish_all().await;
                let outcomes = f.consume_all().await;
                assert!(outcomes.iter().all(|o| *o == RoomConsumeOutcome::Delivered), "{outcomes:?}");
                // Both items were written by their post commits, and the later
                // post replaced the earlier pending edition; replaying the head
                // announcement must not mint another one.
                assert_eq!(f.room_post_fires(&f.alpha.0), vec![second]);
            }


            #[tokio::test]
            async fn room_post_fire_survives_consumer_crash() {
                let f = fixture();
                f.publish_all().await;
                // Deliver the room's earlier events so the post is the next message.
                f.consume_all().await;
                let seq = f.post(&f.chair, "@CONSUMEALPHA committed, then core died", 10_000);
                f.publish_all().await;

                let mut cursor = f.cursor().await;
                CRASH_BEFORE_DELIVERY.with(|crash| crash.set(true));
                let crashed = consume_one(&f.runtime, &mut cursor).await;
                assert!(
                    matches!(&crashed, Err(error) if error.to_string().contains(SIMULATED_CRASH)),
                    "{crashed:?}"
                );
                drop(cursor);
                // Group (d): the post's inbox item commits with the post, so a
                // crash before delivery loses nothing.
                assert_eq!(f.room_post_fires(&f.alpha.0), vec![seq]);

                // The restarted consumer receives the announcement again without
                // duplicating the post's existing inbox item.
                let outcomes = f.consume_all().await;
                assert_eq!(outcomes, vec![RoomConsumeOutcome::Delivered]);
                assert_eq!(f.room_post_fires(&f.alpha.0), vec![seq]);
            }

            #[tokio::test]
            async fn bus_room_slow_delivery_reports_progress_so_it_is_not_redelivered() {
                use std::time::Duration;
                // The broker hands an unacknowledged announcement out again
                // 200 ms after it last heard from the consumer.
                let short_ack_wait = InMemoryBus::new(
                    InMemoryConfig::default()
                        .with_durable(DurableOwner::Module(CORE_MODULE_ID))
                        .with_stream_ack_wait(Duration::from_millis(200)),
                );
                let f = Fixture { bus: short_ack_wait, ..fixture() };
                f.publish_all().await;
                f.consume_all().await;
                let seq = f.post(&f.chair, "@CONSUMEALPHA a post whose delivery is slow", 10_000);
                f.publish_all().await;

                let mut slow = f.cursor().await;
                let mut other = f.cursor().await;
                // Delivery outlasts the acknowledgement wait three times over.
                DELIVERY_STALL.with(|stall| stall.set(Duration::from_millis(600)));
                let pacing = Pacing {
                    heartbeat: Duration::from_millis(50),
                    call_limit: Duration::from_secs(5),
                };
                let (outcome, redelivered) = tokio::join!(
                    consume_one_paced(&f.runtime, &mut slow, pacing),
                    async {
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        other.next().await
                    }
                );
                assert_eq!(outcome.unwrap(), Some(RoomConsumeOutcome::Delivered));
                let redelivered = redelivered.unwrap().map(|delivery| delivery.message.id);
                assert_eq!(
                    redelivered, None,
                    "an announcement still being delivered was handed out again"
                );
                assert_eq!(f.room_post_fires(&f.alpha.0), vec![seq]);
                assert!(f.consume_all().await.is_empty(), "the delivery was acknowledged");
            }

            #[tokio::test]
            async fn bus_room_hung_cursor_call_ends_the_consumer() {
                use cortexkit_bus_trait::{BusError, StreamDelivery};
                use std::time::Duration;
                /// A cursor whose acknowledgement never returns, like a call
                /// on a connection that died without closing.
                struct HangingAck(InMemoryStreamCursor);
                #[async_trait::async_trait]
                impl StreamCursor for HangingAck {
                    async fn next(&mut self) -> Result<Option<StreamDelivery>, BusError> {
                        self.0.next().await
                    }
                    async fn ack(&mut self) -> Result<(), BusError> {
                        std::future::pending().await
                    }
                    async fn nak(&mut self, delay: Duration) -> Result<(), BusError> {
                        self.0.nak(delay).await
                    }
                    async fn term(&mut self, reason: Option<&str>) -> Result<(), BusError> {
                        self.0.term(reason).await
                    }
                    async fn in_progress(&mut self) -> Result<(), BusError> {
                        self.0.in_progress().await
                    }
                }

                let f = fixture();
                f.publish_all().await;
                let mut cursor = HangingAck(f.cursor().await);
                let pacing = Pacing {
                    heartbeat: Duration::from_secs(10),
                    call_limit: Duration::from_millis(100),
                };
                let result = tokio::time::timeout(
                    Duration::from_secs(5),
                    consume_one_paced(&f.runtime, &mut cursor, pacing),
                )
                .await
                .expect("a hung cursor call must not hang the consumer");
                let error = result.expect_err("a hung acknowledgement is an error");
                assert!(error.to_string().contains("timed out"), "{error}");
            }

            #[tokio::test]
            async fn bus_room_boot_reannounces_rooms_whose_announcements_left_the_stream() {
                let f = fixture();
                let seq = f.post(&f.chair, "@CONSUMEALPHA posted before an outage", 10_000);
                // Group (d): the post's inbox item commits with the post, so
                // the member is reached even before any announcement is drained.
                assert_eq!(f.room_post_fires(&f.alpha.0), vec![seq]);
                // An unpublished announcement already covers the post.
                assert_eq!(f.runtime.store.bus_backfill_room_announcements(50_000).unwrap(), 0);
                f.publish_all().await;
                // The announcement still covers the post at the age cutoff.
                let max_age = prefrontal_core_store::bus_outbox::ROOM_STREAM_MAX_AGE_MS;
                assert_eq!(
                    f.runtime.store.bus_backfill_room_announcements(50_000 + max_age).unwrap(),
                    0
                );
                assert_eq!(
                    f.runtime.store.bus_backfill_room_announcements(50_001 + max_age).unwrap(),
                    1
                );
                let reannounced = f.runtime.store.bus_room_announcements(ROOM).unwrap();
                let row = reannounced.last().unwrap();
                assert_eq!(row.object_key2.as_deref(), Some(seq.to_string().as_str()));
                assert!(row.published_at.is_none());
                assert_ne!(row.msg_id, format!("room:{ROOM}:{seq}"));
                // The fresh announcement covers the room, so a second boot adds none.
                assert_eq!(
                    f.runtime.store.bus_backfill_room_announcements(50_002 + max_age).unwrap(),
                    0
                );

                // The stream dropped the original messages; only the new one is consumed.
                let fresh = InMemoryBus::new(
                    InMemoryConfig::default().with_durable(DurableOwner::Module(CORE_MODULE_ID)),
                );
                let f = Fixture { bus: fresh, ..f };
                f.publish_all().await;
                assert_eq!(f.consume_all().await, vec![RoomConsumeOutcome::Delivered]);
                assert_eq!(f.room_post_fires(&f.alpha.0), vec![seq]);
            }
        }
    };
}
#[cfg(test)]
pub(crate) use room_consumer_manager_tests_items;

#[cfg(test)]
mod tests {
    #[test]
    fn bus_room_stream_age_matches_the_naming_crate() {
        let names = cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
        let room = cortexkit_bus_naming::shipped_streams(&names)
            .into_iter()
            .find(|stream| stream.name == names.streams().room)
            .unwrap();
        assert_eq!(
            room.max_age.as_millis() as i64,
            prefrontal_core_store::bus_outbox::ROOM_STREAM_MAX_AGE_MS
        );
    }
}
