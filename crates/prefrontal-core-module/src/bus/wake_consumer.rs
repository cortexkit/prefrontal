//! An agent's WAKE durable is its retry clock, not its inbox. The planner reads
//! all of the agent's pending fires from SQLite; acknowledging a rider does not
//! delete it, and a later waking fire can carry it in the same digest.
use super::subject_filter::{CheckedCursor, SubjectFilter};
use crate::manager_runtime::ManagerRuntime;
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::{BusError, StreamCursor};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::{sync::Arc, time::Duration};

async fn bus_call<T>(
    call: impl std::future::Future<Output = Result<T, BusError>>,
) -> Result<T, BusError> {
    tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .map_err(|_| BusError::unavailable("wake cursor operation timed out"))?
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WakeDisposition {
    Settled,
    Rider,
    Deferred(i64),
    Blocked,
}

pub fn backoff(count: u64) -> Duration {
    Duration::from_secs(5)
        .saturating_mul(2u32.saturating_pow(count.saturating_sub(1).min(16) as u32))
        .min(Duration::from_secs(300))
}

pub fn delay(disposition: WakeDisposition, count: u64, now: i64) -> Option<Duration> {
    match disposition {
        WakeDisposition::Settled | WakeDisposition::Rider => None,
        WakeDisposition::Deferred(at) => Some(
            Duration::from_millis(at.saturating_sub(now).max(1) as u64)
                .min(Duration::from_secs(300)),
        ),
        WakeDisposition::Blocked => Some(backoff(count)),
    }
}

async fn quarantine<C: StreamCursor>(
    manager: &ManagerRuntime,
    cursor: &mut C,
    id: &str,
    fire: Option<&str>,
    reason: &str,
    digests: Option<(&str, &str)>,
    count: u64,
) -> Result<(), BusError> {
    if manager
        .store
        .bus_quarantine_wake(
            id,
            fire,
            reason,
            digests.map(|d| d.0),
            digests.map(|d| d.1),
            super::time::now_ms(),
        )
        .is_err()
    {
        return bus_call(cursor.nak(backoff(count))).await;
    }
    if reason == "body_absent" {
        bus_call(cursor.term(Some(reason))).await
    } else {
        bus_call(cursor.ack()).await
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    pub(crate) static CRASH_AFTER_PLAN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub async fn consume_one<C: StreamCursor>(
    manager: &Arc<ManagerRuntime>,
    agent_id: &str,
    cursor: &mut C,
) -> Result<Option<WakeDisposition>, BusError> {
    consume_one_at(manager, agent_id, cursor, super::time::now_ms()).await
}

pub(crate) async fn consume_one_at<C: StreamCursor>(
    manager: &Arc<ManagerRuntime>,
    agent_id: &str,
    cursor: &mut C,
    now: i64,
) -> Result<Option<WakeDisposition>, BusError> {
    let Some(delivery) = bus_call(cursor.next()).await? else {
        return Ok(None);
    };
    let id = &delivery.message.id;
    let count = delivery.delivery_count;
    let store = &manager.store;
    let row = match store.bus_lookup(id) {
        Ok(row) => row,
        Err(_) => {
            bus_call(cursor.nak(backoff(count))).await?;
            return Ok(Some(WakeDisposition::Blocked));
        }
    };
    if row.as_ref().is_some_and(|row| {
        row.family != "wake"
            || row.object_kind != "wake_fire"
            || row.object_key2.as_deref() != Some(agent_id)
    }) {
        quarantine(manager, cursor, id, None, "not_an_agent_wake", None, count).await?;
        return Ok(Some(WakeDisposition::Settled));
    }
    let fire = match row
        .as_ref()
        .map(|r| store.bus_wake_fire(&r.object_key))
        .transpose()
    {
        Ok(fire) => fire.flatten(),
        Err(_) => {
            bus_call(cursor.nak(backoff(count))).await?;
            return Ok(Some(WakeDisposition::Blocked));
        }
    };
    if fire.is_none() {
        if let Some(row) = &row {
            match store.bus_wake_deletion_reason(&row.object_key) {
                Ok(Some(reason)) => {
                    bus_call(cursor.ack()).await?;
                    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: dropped retired bus wake msg_id={id} fire_id={} reason={reason}", row.object_key);
                    return Ok(Some(WakeDisposition::Settled));
                }
                Ok(None) => {}
                Err(_) => {
                    bus_call(cursor.nak(backoff(count))).await?;
                    return Ok(Some(WakeDisposition::Blocked));
                }
            }
        }
    }
    let (Some(row), Some(fire)) = (row, fire) else {
        if count >= 5 {
            quarantine(manager, cursor, id, None, "body_absent", None, count).await?;
        } else {
            bus_call(cursor.nak(backoff(count))).await?;
        }
        return Ok(Some(WakeDisposition::Blocked));
    };
    let observed = match store.bus_digest(&row) {
        Ok(digest) => digest,
        Err(_) => {
            bus_call(cursor.nak(backoff(count))).await?;
            return Ok(Some(WakeDisposition::Blocked));
        }
    };
    let expected = delivery.message.digest.to_string();
    if observed != expected {
        quarantine(
            manager,
            cursor,
            id,
            Some(&fire.fire_id),
            "digest_mismatch",
            Some((&expected, &observed)),
            count,
        )
        .await?;
        return Ok(Some(WakeDisposition::Settled));
    }
    if fire.agent_id != agent_id {
        // The stored fire is intact but now names another agent; a matching
        // digest does not let it reach this agent's session.
        quarantine(
            manager,
            cursor,
            id,
            Some(&fire.fire_id),
            "agent_mismatch",
            None,
            count,
        )
        .await?;
        return Ok(Some(WakeDisposition::Settled));
    }
    // Adoption runs before consumers start. A remaining open legacy fire is
    // an incomplete upgrade, not permission to compose a fresh wake digest.
    let disposition =
        if fire.delivered_at.is_some() || fire.acked_at.is_some() || fire.superseded_at.is_some() {
            WakeDisposition::Settled
        } else {
            WakeDisposition::Blocked
        };
    #[cfg(any(test, feature = "test-support"))]
    if CRASH_AFTER_PLAN.with(|crash| crash.replace(false)) {
        return Err(BusError::unavailable(
            "simulated crash after wake claim before ack",
        ));
    }
    if let Some(delay) = delay(disposition, count, now) {
        bus_call(cursor.nak(delay)).await?;
    } else {
        bus_call(cursor.ack()).await?;
    }
    Ok(Some(disposition))
}

pub(crate) fn checked_cursor<C: StreamCursor>(
    account: &AccountNames,
    agent: &str,
    cursor: C,
) -> Result<CheckedCursor<C>, String> {
    let durable = AccountNames::consumer_name(agent).map_err(|e| e.to_string())?;
    let filter = account.wake_fire(agent).map_err(|e| e.to_string())?;
    Ok(SubjectFilter::new(
        format!("{}/{durable}", account.streams().wake),
        vec![filter],
    )
    .check_cursor(cursor))
}

pub async fn run<C: StreamCursor>(
    manager: Arc<ManagerRuntime>,
    agent_id: String,
    account: AccountNames,
    cursor: C,
) -> String {
    let mut cursor = match checked_cursor(&account, &agent_id, cursor) {
        Ok(cursor) => cursor,
        Err(error) => return error,
    };
    let notify = manager.wake_replan_notify(&agent_id);
    loop {
        // A replan signal is memory-only and never entails a bus call on the
        // request path. Delayed messages later observe the committed claim.
        let consuming = consume_one(&manager, &agent_id, &mut cursor);
        tokio::pin!(consuming);
        tokio::select! {
            _ = notify.notified() => {
                // Finish any in-flight claim and settlement before replanning.
                // Cancelling the handler here can leave a cursor with a current
                // message and interrupt the post-claim effect dispatch.
                if let Err(error) = consuming.await { return error.to_string(); }

            }
            result = &mut consuming => {
                if let Err(error) = result { return error.to_string(); }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wake_disposition_table_caps_delays() {
        assert_eq!(delay(WakeDisposition::Settled, 1, 0), None);
        assert_eq!(delay(WakeDisposition::Rider, 1, 0), None);
        assert_eq!(
            delay(WakeDisposition::Deferred(1000), 1, 0),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            delay(WakeDisposition::Deferred(i64::MAX), 1, 0),
            Some(Duration::from_secs(300))
        );
        assert_eq!(backoff(1), Duration::from_secs(5));
        assert_eq!(backoff(2), Duration::from_secs(10));
        assert_eq!(backoff(u64::MAX), Duration::from_secs(300));
    }
}

#[cfg(test)]
macro_rules! wake_consumer_manager_tests_items {
    () => {
        mod wake_consumer_tests {
            use super::runtime;
            use crate::bus::wake_consumer::{checked_cursor, consume_one_at, WakeDisposition};
            use crate::manager_runtime::ManagerRuntime;
            use cortexkit_bus_inmemory::{InMemoryBus, InMemoryConfig};
            use cortexkit_bus_trait::{DurableOwner, Headers, Stream};
            use prefrontal_core_store::{
                agent_registry::{
                    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
                },
                wake_delivery::{CreateWakeFireInput, WakeFireRow},
                wake_policy::{UrgencyAction, WakeSourceKind},
            };
            use serde_json::json;
            use std::sync::Arc;

            pub(super) fn fixture() -> (Arc<ManagerRuntime>, String, InMemoryBus) {
                let runtime = runtime();
                let binding = runtime.store.ensure_local_machine_binding().unwrap();
                let session = "bus-wake-session";
                let agent = runtime
                    .store
                    .create_agent_row(&CreateAgentRow {
                        name: "Bus wake head".into(),
                        tag: "bus-wake".into(),
                        role: AgentRole::WorkspaceHead,
                        project_id: None,
                        workspace_id: Some("workspace-bus-wake".into()),
                        persona_ref: None,
                        residence: AgentResidence {
                            machine_id: binding.machine_id,
                            harness: ResidenceHarness::Pi,
                                address_json: prefrontal_core::rfc8785::canonical_json(&json!({
                                     "v":1,"route":"runner","session":session,
                                     "registration_id":format!("runner:thalamus-harness:{session}"),
                                    "project_root":runtime.core_ctx.project_root.to_string_lossy(),
                                    "project_id":"project-bus-wake","connection_epoch":1,"generation":1
                                })).unwrap(),
                            epoch: 0,
                            state: ResidenceState::Live,
                        },
                        created_at_ms: 1,
                    })
                    .unwrap()
                    .agent_id;
                runtime.store.record_runner_head_plan(&prefrontal_core_store::runner_head::RunnerHeadBinding {
                    agent_id:agent.clone(),runner_module:"thalamus-harness".into(),harness:"pi".into(),native_session:session.into(),
                    project_root:runtime.core_ctx.project_root.to_string_lossy().into_owned(),model:json!({"provider":"test","model":"test"}),
                    plan:json!({"items":[]}),plan_identity:"bus-wake-plan".into(),host_started_at_ms:None,adopted_at_ms:None,
                },1).unwrap();
                assert!(runtime.store.mark_runner_head_host_started(&agent,"bus-wake-plan",1).unwrap());
                assert!(runtime.store.mark_runner_head_adopted(&agent,"bus-wake-plan",1).unwrap());
                let bus = InMemoryBus::new(
                    InMemoryConfig::default().with_durable(DurableOwner::Agent(&agent)),
                );
                (runtime, agent, bus)
            }

            pub(super) fn fire(runtime: &ManagerRuntime, agent: &str) -> WakeFireRow {
                fire_due(runtime, agent, 1)
            }

            fn fire_due(runtime: &ManagerRuntime, agent: &str, due: i64) -> WakeFireRow {
                runtime
                    .store
                    .enqueue_wake_fire(&fire_input(agent, due))
                    .unwrap()
            }

            fn fire_input(agent: &str, due: i64) -> CreateWakeFireInput {
                // Group (e) moved Condition fires to the inbox: bus tests use
                // Idleness, which still goes through the wake planner.
                CreateWakeFireInput {
                        agent_id: agent.into(),
                        source_kind: WakeSourceKind::Idleness,
                        source_key: "bus".into(),
                        input_key: "input".into(),
                        user_prose: "The head is idle".into(),
                        machine_value: json!({}),
                        delivery_directory: None,
                        delivery_action: UrgencyAction::Wake,
                        due_at: due,
                        created_at: 1,
                        episode_key: None,
                        origin_flow_id: None,
                        origin_flow_version: None,
                        claimed_kind: None,
                        requested_action: None,
                        action_cap: None,
                }
            }

            async fn publish(runtime: &ManagerRuntime, bus: &InMemoryBus, fire: &WakeFireRow) {
                let id = format!("wake:{}", fire.fire_id);
                let row = runtime.store.bus_lookup(&id).unwrap().unwrap();
                let digest = runtime.store.bus_digest(&row).unwrap();
                publish_digest(bus, fire, &digest).await;
            }

            async fn publish_digest(bus: &InMemoryBus, fire: &WakeFireRow, digest: &str) {
                let id = format!("wake:{}", fire.fire_id);
                let receipt = bus.publish(
                    &cortexkit_bus_naming::AccountNames::derive("box_test")
                        .unwrap()
                        .wake_fire(&fire.agent_id)
                        .unwrap(),
                    &id,
                    digest.parse().unwrap(),
                    Headers::new(),
                )
                .await
                .unwrap();
                assert!(!receipt.duplicate(), "fixture wake announcement must be stored");
            }

            fn legacy_digest(fire: &WakeFireRow) -> String {
                // Freeze the old wire rule independently of the store's rollout helper.
                prefrontal_core::rfc8785::canonical_digest(&json!({
                    "fire_id":fire.fire_id,"agent_id":fire.agent_id,
                    "source_kind":fire.source_kind.as_str(),"source_key":fire.source_key,
                    "input_key":fire.input_key,"user_prose":fire.user_prose,
                    "machine_value_json":fire.machine_value_json,"due_at":fire.due_at
                })).unwrap()
            }

            pub(super) fn intents(runtime: &ManagerRuntime) -> i64 {
                rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
                    .unwrap()
                    .query_row(
                        "SELECT COUNT(*) FROM effect_intent WHERE effect_type='prompt_session'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap()
            }

            struct RecordingCursor<C> {
                inner: C,
                force_fifth_delivery: bool,
                acks: usize,
                terms: usize,
                naks: usize,
                count: u64,
            }

            impl<C> RecordingCursor<C> {
                fn new(inner: C) -> Self {
                    Self { inner, force_fifth_delivery: true, acks: 0, terms: 0, naks: 0, count: 0 }
                }
            }

            #[async_trait::async_trait]
            impl<C: cortexkit_bus_trait::StreamCursor> cortexkit_bus_trait::StreamCursor for RecordingCursor<C> {
                async fn next(&mut self) -> Result<Option<cortexkit_bus_trait::StreamDelivery>, cortexkit_bus_trait::BusError> {
                    let mut delivery = self.inner.next().await?;
                    if let Some(delivery) = &mut delivery {
                        self.count = delivery.delivery_count;
                        if self.force_fifth_delivery { delivery.delivery_count = 5; }
                    }
                    Ok(delivery)
                }
                async fn ack(&mut self) -> Result<(), cortexkit_bus_trait::BusError> {
                    self.acks += 1;
                    self.inner.ack().await
                }
                async fn nak(&mut self, delay: std::time::Duration) -> Result<(), cortexkit_bus_trait::BusError> {
                    self.naks += 1;
                    self.inner.nak(delay).await
                }
                async fn term(&mut self, reason: Option<&str>) -> Result<(), cortexkit_bus_trait::BusError> {
                    self.terms += 1;
                    self.inner.term(reason).await
                }
                async fn in_progress(&mut self) -> Result<(), cortexkit_bus_trait::BusError> {
                    self.inner.in_progress().await
                }
            }

            fn room_fire(runtime: &ManagerRuntime, agent: &str) -> WakeFireRow {
                use prefrontal_core::rooms::types::{CreateRoomInput, JoinPolicy, RoomIdentity, RoomKind};
                let mut input = CreateRoomInput::meeting("Retired wake", Vec::new());
                input.room_id = Some("retired-wake-room".into());
                input.mode = RoomKind::Channel;
                input.join_policy = JoinPolicy::InviteOnly;
                input.chair_agent_id = Some(agent.into());
                input.now = Some(1);
                runtime.store.create_room(&RoomIdentity::new("pi", "bus-wake-session"), &input).unwrap();
                // A persisted post lets the hold conversion validate its source.
                let c = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
                c.execute("INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at) VALUES ('retired-wake-room',100,'post','system','{}',1)", []).unwrap();
                runtime.store.mint_room_post_wake(agent, "retired-wake-room", 100, 1).unwrap()
            }

            async fn assert_retired_ack(runtime: &Arc<ManagerRuntime>, agent: &str, bus: &InMemoryBus, fire: &WakeFireRow, reason: &str) {
                assert!(runtime.store.bus_wake_fire(&fire.fire_id).unwrap().is_none());
                assert_eq!(runtime.store.bus_wake_deletion_reason(&fire.fire_id).unwrap().as_deref(), Some(reason));
                assert!(runtime.store.bus_lookup(&format!("wake:{}", fire.fire_id)).unwrap().is_some(), "the bus reference outlives the body");
                let mut cursor = RecordingCursor::new(bus.consumer(DurableOwner::Agent(agent)).await.unwrap());
                assert_eq!(consume_one_at(runtime, agent, &mut cursor, 2000).await.unwrap(), Some(WakeDisposition::Settled));
                assert_eq!((cursor.acks,cursor.terms,cursor.naks), (1,0,0), "retirement needs ACK, not TERM or NAK");
                assert_eq!(runtime.store.bus_health().unwrap().quarantined_total, 0);
                assert_eq!(consume_one_at(runtime, agent, &mut cursor, 2001).await.unwrap(), None);
                assert_eq!(intents(runtime), 0);
            }

            #[tokio::test]
            async fn bus_wake_acks_off_subject_without_handling_the_fire() {
                let (runtime, agent, _) = fixture();
                let names = cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
                let owner = DurableOwner::Agent(&agent);
                let bus = InMemoryBus::new(InMemoryConfig::default()
                    .with_durable(owner)
                    .with_deduplication_window(std::time::Duration::ZERO));
                let fire = fire(&runtime, &agent);
                let id = format!("wake:{}", fire.fire_id);
                let row = runtime.store.bus_lookup(&id).unwrap().unwrap();
                let digest: cortexkit_bus_trait::ContentDigest = runtime.store.bus_digest(&row).unwrap().parse().unwrap();
                for subject in [names.wake_fire("other_agent").unwrap(), names.wake_fire(&agent).unwrap()] {
                    assert!(!bus.publish(&subject, &id, digest, Headers::new()).await.unwrap().duplicate());
                }
                let mut cursor = checked_cursor(&names, &agent, bus.consumer(owner).await.unwrap()).unwrap();
                assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 2000).await.unwrap(), None);
                // The first delivery is on another agent's subject, so it is acked and
                // dropped. The second is this agent's own open fire, which still takes
                // the normal blocked path; reaching it proves the first did not NAK.
                assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 2000).await.unwrap(), Some(WakeDisposition::Blocked));
                assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 2001).await.unwrap(), None);
                assert_eq!(intents(&runtime), 0);
                assert!(!bus.events().iter().any(|event| matches!(event, cortexkit_bus_inmemory::BackendEvent::StreamTerminated { .. })));
            }

            #[tokio::test]
            async fn bus_wake_pruned_after_publish_before_ack_is_dropped() {
                let (runtime, agent, bus) = fixture();
                let fire = fire(&runtime, &agent);
                publish(&runtime, &bus, &fire).await;
                runtime.store.mark_wake_fires_delivered(&[fire.fire_id.clone()], "prior-effect", &"a".repeat(64), 2).unwrap();
                assert_eq!(runtime.store.prune_wake_fire_history(32 * 86_400_000, 30, 10).unwrap(), 1);
                assert_retired_ack(&runtime, &agent, &bus, &fire, "history_pruned").await;
            }

            #[tokio::test]
            async fn bus_wake_superseded_fold_after_publish_is_dropped() {
                let (runtime, agent, bus) = fixture();
                let fire = room_fire(&runtime, &agent);
                publish(&runtime, &bus, &fire).await;
                runtime.store.supersede_wake_fire(&fire.fire_id, 2).unwrap();
                assert!(runtime.store.fold_held_room_post(&fire, 3).unwrap());
                assert_eq!(runtime.store.live_fold_generations(&agent).unwrap().len(), 1, "the successor fold still owns the post");
                assert_retired_ack(&runtime, &agent, &bus, &fire, "held_room_post_fold").await;
            }

            #[tokio::test]
            async fn bus_wake_membership_cleanup_after_publish_is_dropped() {
                let (runtime, agent, bus) = fixture();
                let fire = room_fire(&runtime, &agent);
                publish(&runtime, &bus, &fire).await;
                rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().execute("DELETE FROM room_members WHERE room_id='retired-wake-room' AND agent_id=?1", [&agent]).unwrap();
                assert_retired_ack(&runtime, &agent, &bus, &fire, "membership_removed").await;
            }

            #[tokio::test]
            async fn bus_wake_digest_replaced_after_publish_is_acked_as_superseded() {
                // Group (e) moved flow digests to the inbox: the bus no longer
                // carries them. A replaced digest retires the old inbox item
                // and files the new one, with no bus quarantine.
                let (runtime, agent, _bus) = fixture();
                let holder = crate::status_line::StatusLineHolder::default();
                let digest = |position, title, now| {
                    crate::flow_sinks::dispatch_test(&runtime.store, &holder, Some("reserved:basal"), "sink.digest", json!({
                        "flow_id":"bus-digest","flow_version":1,"run_id":"bus-run",
                        "call_position":position,"agent":agent,"action":"wake",
                        "due_at":100,"created_at":90,"replace_key":"board-nudge",
                        "item":{"title":title,"body":"Body"}
                    }), now).unwrap()
                };
                let old = digest(1, "Old", 100);
                let replacement = digest(2, "Newest", 200);
                assert_ne!(old["fire_id"], replacement["fire_id"]);
                let old_item = runtime.store.inbox_get(old["fire_id"].as_str().unwrap()).unwrap().unwrap();
                assert_eq!(old_item.retired_reason.as_deref(), Some("replaced"));
                let pending = runtime.store.inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(agent.clone())).unwrap();
                assert_eq!(pending.len(), 1);
                assert_eq!(pending[0].item_id, replacement["fire_id"].as_str().unwrap());
                let health = runtime.store.bus_health_at(2000).unwrap();
                assert_eq!((health.quarantined, health.quarantined_total), (0,0));
            }

            #[tokio::test]
            async fn bus_wake_silent_digest_replacement_retires_published_pending_wake() {
                // Group (e) moved flow digests to the inbox: a silent refresh
                // retires the old item and files the new one, with no bus
                // quarantine. The new item keeps the newest timing.
                let (runtime, agent, _bus) = fixture();
                let holder = crate::status_line::StatusLineHolder::default();
                let digest = |run, action, title, now| {
                    crate::flow_sinks::dispatch_test(&runtime.store, &holder, Some("reserved:basal"), "sink.digest", json!({
                        "flow_id":"bus-digest","flow_version":1,"run_id":run,
                        "call_position":1,"agent":agent,"action":action,
                        "due_at":now,"created_at":now,"replace_key":"board-nudge",
                        "item":{"title":title,"body":"Body"}
                    }), now).unwrap()
                };
                let old = digest("first-run", "wake", "Old", 100);
                let replacement = digest("next-run", "silent", "Newest", 300_100);
                assert_ne!(old["fire_id"], replacement["fire_id"]);
                let old_item = runtime.store.inbox_get(old["fire_id"].as_str().unwrap()).unwrap().unwrap();
                assert_eq!(old_item.retired_reason.as_deref(), Some("replaced"));
                let pending = runtime.store.inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(agent.clone())).unwrap();
                assert_eq!(pending.len(), 1);
                assert_eq!(pending[0].item_id, replacement["fire_id"].as_str().unwrap());
                let health = runtime.store.bus_health_at(300_200).unwrap();
                assert_eq!((health.quarantined, health.quarantined_total), (0,0));
            }

            #[tokio::test]
            async fn bus_wake_unrecorded_loss_still_quarantines() {
                let (runtime, agent, bus) = fixture();
                let fire = fire(&runtime, &agent);
                publish(&runtime, &bus, &fire).await;
                rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().execute("DELETE FROM wake_fire WHERE fire_id=?1", [&fire.fire_id]).unwrap();
                assert_eq!(runtime.store.bus_wake_deletion_reason(&fire.fire_id).unwrap(), None);
                let mut cursor = RecordingCursor::new(bus.consumer(DurableOwner::Agent(&agent)).await.unwrap());
                assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 2000).await.unwrap(), Some(WakeDisposition::Blocked));
                assert_eq!((cursor.acks,cursor.terms,cursor.naks), (0,1,0));
                assert_eq!(runtime.store.bus_health().unwrap().quarantined_total, 1);
                let reason: String = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().query_row("SELECT reason FROM bus_quarantine", [], |r| r.get(0)).unwrap();
                assert_eq!(reason, "body_absent");
            }

            #[tokio::test]
            async fn bus_wake_malformed_reference_cannot_use_tombstone() {
                let (runtime, agent, bus) = fixture();
                let fire = room_fire(&runtime, &agent);
                publish(&runtime, &bus, &fire).await;
                assert!(runtime.store.fold_held_room_post(&fire, 2).unwrap());
                rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().execute("UPDATE bus_outbox SET object_kind='not_wake_fire' WHERE object_key=?1", [&fire.fire_id]).unwrap();
                let mut cursor = RecordingCursor::new(bus.consumer(DurableOwner::Agent(&agent)).await.unwrap());
                assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 2000).await.unwrap(), Some(WakeDisposition::Settled));
                assert_eq!(runtime.store.bus_health().unwrap().quarantined_total, 1);
                let reason: String = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().query_row("SELECT reason FROM bus_quarantine", [], |r| r.get(0)).unwrap();
                assert_eq!(reason, "not_an_agent_wake");
            }

            #[tokio::test]
            async fn bus_wake_deleted_fire_redelivery_after_nats_restart_is_acked() {
                use cortexkit_bus_trait::StreamCursor;
                use cortexkit_bus_nats::{ConnectConfig, NatsConnection};
                use std::time::Duration;
                use async_nats::jetstream::consumer::{pull, AckPolicy};
                let server = match prefrontal_bus_rig::ServerDiscovery::discover() {
                    prefrontal_bus_rig::ServerDiscovery::Available(server) => server,
                    prefrontal_bus_rig::ServerDiscovery::Skipped(skip) => panic!("NATS restart proof requires nats-server: {}", skip.reason),
                };
                let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
                let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let port = listener.local_addr().unwrap().port();
                drop(listener);
                let spawn = || tokio::process::Command::new(&server.binary)
                    .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
                    .arg(root.path()).kill_on_drop(true)
                    .stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null())
                    .spawn().unwrap();
                let mut child = spawn();
                let url = format!("nats://127.0.0.1:{port}");
                let connect = || async {
                    tokio::time::timeout(Duration::from_secs(10), async {
                        loop {
                            if let Ok(client) = async_nats::connect(&url).await { break client; }
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    }).await.unwrap()
                };
                let client = connect().await;
                let names = cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
                let (runtime, agent, _) = fixture();
                let fire = room_fire(&runtime, &agent);
                let js = async_nats::jetstream::new(client);
                let stream = js.create_stream(async_nats::jetstream::stream::Config {
                    name: names.streams().wake.clone(), subjects: vec![names.wake_fire(&agent).unwrap()],
                    storage: async_nats::jetstream::stream::StorageType::File,
                    ..Default::default()
                }).await.unwrap();
                let durable = cortexkit_bus_naming::AccountNames::consumer_name(&agent).unwrap();
                stream.create_consumer(pull::Config {
                    durable_name: Some(durable.clone()), filter_subject: names.wake_fire(&agent).unwrap(),
                    ack_policy: AckPolicy::Explicit, ack_wait: Duration::from_millis(10),
                    ..Default::default()
                }).await.unwrap();
                let row = runtime.store.bus_lookup(&format!("wake:{}", fire.fire_id)).unwrap().unwrap();
                let mut headers = async_nats::HeaderMap::new();
                headers.insert("Nats-Msg-Id", row.msg_id.as_str());
                headers.insert("Ck-Content-Digest", runtime.store.bus_digest(&row).unwrap());
                headers.insert("Ck-Kind", "wake.fire");
                let ack = js.publish_with_headers(names.wake_fire(&agent).unwrap(), headers, Default::default()).await.unwrap().await.unwrap();
                assert!(!ack.duplicate, "fixture wake announcement must be stored");
                let connection = NatsConnection::connect(url.as_str(), async_nats::ConnectOptions::new().max_reconnects(0), ConnectConfig::new("UPREFRONTALTESTBUS").unwrap()).await.unwrap();
                let mut cursor = connection.stream(&names.streams().wake).consumer(DurableOwner::Agent(&agent)).await.unwrap();
                let first = tokio::time::timeout(Duration::from_secs(5), cursor.next()).await.unwrap().unwrap().unwrap();
                assert_eq!(first.delivery_count, 1);
                // The row is retired after the first broker delivery, with its
                // ACK still absent. Restart with the same JetStream directory.
                assert!(runtime.store.fold_held_room_post(&fire, 2).unwrap());
                drop(cursor);
                drop(connection);
                child.kill().await.unwrap();
                child.wait().await.unwrap();
                child = spawn();
                let client = connect().await;
                let js = async_nats::jetstream::new(client);
                let connection = NatsConnection::connect(url.as_str(), async_nats::ConnectOptions::new().max_reconnects(0), ConnectConfig::new("UPREFRONTALTESTBUS").unwrap()).await.unwrap();
                let mut cursor = RecordingCursor::new(connection.stream(&names.streams().wake).consumer(DurableOwner::Agent(&agent)).await.unwrap());
                cursor.force_fifth_delivery = false;
                assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 2000).await.unwrap(), Some(WakeDisposition::Settled));
                assert!(cursor.count > 1, "the retained broker record must really redeliver");
                assert_eq!((cursor.acks,cursor.terms,cursor.naks), (1,0,0));
                assert_eq!(runtime.store.bus_health().unwrap().quarantined_total, 0);
                let stream = js.get_stream(&names.streams().wake).await.unwrap();
                let mut consumer = stream.get_consumer::<pull::Config>(&durable).await.unwrap();
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let info = consumer.info().await.unwrap();
                        if info.num_pending == 0 && info.num_ack_pending == 0 { break; }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }).await.unwrap();
                assert_eq!(intents(&runtime), 0);
                child.kill().await.unwrap();
            }

            #[tokio::test]
            async fn bus_room_digest_fold_snapshot_grows_after_publish_without_quarantine() {
                let (runtime, agent, bus) = fixture();
                let mut input = fire_input(&agent, 1);
                input.source_kind = WakeSourceKind::RoomPost;
                input.source_key = "rm_digest".into();
                input.input_key = "rm_digest:digest:1616".into();
                input.user_prose = String::new();
                input.delivery_action = UrgencyAction::Piggyback;
                input.machine_value = json!({"roomId":"rm_digest","digestLowSeq":1616});
                let fire = runtime.store.enqueue_wake_fire(&input).unwrap();
                publish(&runtime, &bus, &fire).await;
                let row = runtime.store.bus_lookup(&format!("wake:{}", fire.fire_id)).unwrap().unwrap();
                runtime.store.bus_address(row.outbox_seq, &format!("ck.box_test.wake.{agent}.fire")).unwrap();
                runtime.store.bus_stamp(row.outbox_seq, 1, 1000).unwrap();

                // Posts can join an earlier fold after publish, and SQLite can
                // close that fold before the wake retry consumes it. This is the
                // same JSON update that close_room_fold_conn performs.
                let snapshot = json!({
                    "muted_until":null,"fold_opened_at":1,"fold_flush_at":60001,
                    "digest_low_seq":1616,"digest_high_seq":1622,
                    "digest_folded_seqs":[1616,1618,1622],"digest_addressed_count":0,
                    "folded_through_seq":1622
                });
                let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
                prefrontal_core_store::bus_peer::register_functions(&connection).unwrap();
                connection.execute(
                    "UPDATE wake_fire SET delivered_at=2000,effect_id='room:digest',payload_hash=?2,
                     machine_value_json=json_set(machine_value_json,'$.foldSnapshot',json(?3))
                     WHERE fire_id=?1",
                    rusqlite::params![fire.fire_id,"a".repeat(64),snapshot.to_string()],
                ).unwrap();
                let changed = runtime.store.bus_wake_fire(&fire.fire_id).unwrap().unwrap();
                assert_eq!(changed.machine_value().unwrap()["foldSnapshot"], snapshot);
                assert_ne!(changed.machine_value_json, fire.machine_value_json);
                let mut cursor = bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 3000).await.unwrap(), Some(WakeDisposition::Settled));
                assert_eq!(runtime.store.bus_health().unwrap().quarantined_total, 0);
                assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 3001).await.unwrap(), None);
                assert_eq!(intents(&runtime), 0, "the consumed clock must not redeliver the closed fold");
            }

            #[tokio::test]
            async fn bus_wake_expired_legacy_digest_is_quarantined() {
                for tampered in [false, true] {
                    let (runtime, agent, bus) = fixture();
                    let fire = fire(&runtime, &agent);
                    let legacy = legacy_digest(&fire);
                    let row = runtime.store.bus_lookup(&format!("wake:{}", fire.fire_id)).unwrap().unwrap();
                    assert_ne!(runtime.store.bus_digest(&row).unwrap(), legacy);
                    publish_digest(&bus, &fire, &legacy).await;
                    if tampered {
                        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().execute(
                            "UPDATE wake_fire SET source_key='forged' WHERE fire_id=?1", [&fire.fire_id],
                        ).unwrap();
                    } else {
                        runtime.store.supersede_wake_fire(&fire.fire_id, 2).unwrap();
                    }
                    let mut cursor = bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                    assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 2000).await.unwrap(), Some(WakeDisposition::Settled));
                    assert_eq!(runtime.store.bus_health().unwrap().quarantined_total, 1);
                    assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 2001).await.unwrap(), None);
                    assert_eq!(intents(&runtime), 0);
                }
            }

            #[tokio::test]
            async fn bus_wake_different_agent_is_quarantined_even_with_matching_digest() {
                let (runtime, agent, bus) = fixture();
                let fire = fire(&runtime, &agent);
                let other = runtime.store.create_agent_row(&CreateAgentRow {
                    name: "Other wake head".into(),tag:"other-wake".into(),role:AgentRole::WorkspaceHead,
                    project_id:None,workspace_id:Some("workspace-other-wake".into()),persona_ref:None,
                    residence:runtime.store.get_agent_row(&agent).unwrap().unwrap().residence.unwrap(),
                    created_at_ms:1,
                }).unwrap().agent_id;
                rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().execute(
                    "UPDATE wake_fire SET agent_id=?2 WHERE fire_id=?1", rusqlite::params![fire.fire_id,other],
                ).unwrap();
                // Publish the current row's digest on the original agent's subject:
                // a valid hash alone must not authorize a different recipient.
                publish(&runtime, &bus, &fire).await;
                let mut cursor = bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 2000).await.unwrap(), Some(WakeDisposition::Settled));
                assert_eq!(runtime.store.bus_health().unwrap().quarantined_total, 1);
                // The digest matched, so the quarantine names the recipient
                // mismatch rather than a digest mismatch it never saw.
                let recorded: (String, Option<String>, Option<String>) = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().query_row(
                    "SELECT reason,expected_digest,observed_digest FROM bus_quarantine", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                ).unwrap();
                assert_eq!(recorded, ("agent_mismatch".to_owned(), None, None));
                assert_eq!(intents(&runtime), 0);
                assert!(runtime.store.bus_wake_fire(&fire.fire_id).unwrap().unwrap().superseded_at.is_some());
            }

            #[tokio::test]
            async fn bus_wake_unreadable_agent_row_is_retried_without_delivery() {
                let (runtime, agent, bus) = fixture();
                let fire = fire(&runtime, &agent);
                publish(&runtime, &bus, &fire).await;
                // A tag the registry's own validation rejects (stored with
                // surrounding spaces) makes every read of the agent row fail,
                // as a corrupt or unreadable row would.
                // The row is in the identity replica table once the store has
                // moved agent identity there, and in the writable `agent`
                // table before that move.
                let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
                let replica: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='agent_identity_replica_agent')", [], |r| r.get(0),
                ).unwrap();
                let table = if replica { "agent_identity_replica_agent" } else { "agent" };
                conn.execute(&format!("UPDATE {table} SET tag=' untrimmed ' WHERE agent_id=?1"), [&agent]).unwrap();
                assert!(runtime.store.get_agent_row(&agent).is_err());
                let mut cursor = RecordingCursor::new(bus.consumer(DurableOwner::Agent(&agent)).await.unwrap());
                cursor.force_fifth_delivery = false;
                assert_eq!(consume_one_at(&runtime, &agent, &mut cursor, 2000).await.unwrap(), Some(WakeDisposition::Blocked));
                assert_eq!((cursor.acks,cursor.terms,cursor.naks), (0,0,1), "retried, never acknowledged");
                assert_eq!(intents(&runtime), 0);
                let pending = runtime.store.bus_wake_fire(&fire.fire_id).unwrap().unwrap();
                assert!(pending.delivered_at.is_none() && pending.superseded_at.is_none());
                assert_eq!(runtime.store.bus_health().unwrap().quarantined_total, 0);
            }

            #[tokio::test]
            async fn bus_superseded_wake_is_acked_without_an_effect() {
                let (runtime, agent, bus) = fixture();
                let fire = fire(&runtime, &agent);
                publish(&runtime, &bus, &fire).await;
                runtime.store.supersede_wake_fire(&fire.fire_id, 2).unwrap();
                let mut cursor = bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                assert_eq!(
                    consume_one_at(&runtime, &agent, &mut cursor, 2000)
                        .await
                        .unwrap(),
                    Some(WakeDisposition::Settled)
                );
                assert_eq!(
                    consume_one_at(&runtime, &agent, &mut cursor, 2000)
                        .await
                        .unwrap(),
                    None
                );
                assert_eq!(intents(&runtime), 0);
            }

            #[tokio::test]
            async fn bus_wake_digest_mismatch_never_rides_another_wake() {
                let (runtime, agent, bus) = fixture();
                let fire = fire(&runtime, &agent);
                publish(&runtime, &bus, &fire).await;
                rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
                    .unwrap()
                    .execute(
                        "UPDATE wake_fire SET source_key='forged' WHERE fire_id=?1",
                        [&fire.fire_id],
                    )
                    .unwrap();
                let mut cursor = bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                assert_eq!(
                    consume_one_at(&runtime, &agent, &mut cursor, 2000)
                        .await
                        .unwrap(),
                    Some(WakeDisposition::Settled)
                );
                assert!(runtime
                    .store
                    .list_pending_wake_fires(&agent)
                    .unwrap()
                    .is_empty());

                assert_eq!(intents(&runtime), 0);
                assert_eq!(runtime.store.bus_health().unwrap().quarantined, 1);
            }
        }
    };
}
#[cfg(test)]
pub(crate) use wake_consumer_manager_tests_items;
