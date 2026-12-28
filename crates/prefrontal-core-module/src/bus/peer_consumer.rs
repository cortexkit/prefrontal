//! PEER cursors validate announcements and replay inbox admission. Acceptance
//! already owns the durable item; neither cursor delivery nor ACK presents it.
use super::subject_filter::{CheckedCursor, SubjectFilter};
use crate::manager_runtime::ManagerRuntime;
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::{BusError, StreamCursor};
use prefrontal_core_store::bus_outbox::OutboxDigest;
use std::{sync::Arc, time::Duration};

pub(super) fn backoff(count: u64) -> Duration {
    Duration::from_secs(5)
        .saturating_mul(2u32.saturating_pow(count.saturating_sub(1).min(16) as u32))
        .min(Duration::from_secs(300))
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    pub(crate) static CRASH_AFTER_PRODUCE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    pub(crate) static CRASH_BEFORE_PRODUCE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

async fn call<T>(
    future: impl std::future::Future<Output = Result<T, BusError>>,
) -> Result<T, BusError> {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .map_err(|_| BusError::unavailable("peer cursor timeout"))?
}

pub async fn consume_one<C: StreamCursor>(
    manager: &Arc<ManagerRuntime>,
    agent: &str,
    cursor: &mut C,
) -> Result<(), BusError> {
    consume_one_at(manager, agent, cursor, super::time::now_ms).await
}

pub(crate) async fn consume_one_at<C: StreamCursor>(
    manager: &Arc<ManagerRuntime>,
    agent: &str,
    cursor: &mut C,
    clock: impl FnOnce() -> i64,
) -> Result<(), BusError> {
    let Some(message) = call(cursor.next()).await? else {
        return Ok(());
    };
    let id = &message.message.id;
    let count = message.delivery_count;
    let store = &manager.store;
    let row = match store.bus_lookup(id) {
        Ok(row) => row,
        Err(_) => return call(cursor.nak(backoff(count))).await,
    };
    let identity_ok = row.as_ref().is_some_and(|r| {
        r.family == "peer"
            && r.object_kind == "agent_delivery"
            && r.object_key == agent
            && r.object_key2.is_some()
    });
    let expected = message.message.digest.to_string();
    let mut reason = None;
    let mut observed = String::new();
    if let Some(row) = &row {
        if !identity_ok {
            reason = Some("not_an_agent_peer");
        } else {
            match store.bus_publish_digest(row) {
                Ok(OutboxDigest::Ready(digest)) => {
                    observed = digest;
                    if observed != expected {
                        reason = Some("digest_mismatch");
                    }
                }
                Ok(OutboxDigest::Invalid { .. }) if count >= 5 => {
                    reason = Some("body_absent");
                }
                // A store that can't be read says nothing about the message.
                // Setting it aside would lose it, so it comes again later.
                Ok(OutboxDigest::Invalid { .. }) | Err(_) => {
                    return call(cursor.nak(backoff(count))).await;
                }
            }
        }
    } else if count >= 5 {
        reason = Some("body_absent");
    } else {
        return call(cursor.nak(backoff(count))).await;
    }
    if let Some(reason) = reason {
        let delivery = row
            .as_ref()
            .filter(|_| identity_ok)
            .and_then(|r| r.object_key2.as_deref());
        if store
            .bus_quarantine_peer(
                id,
                agent,
                delivery,
                reason,
                &expected,
                &observed,
                super::time::now_ms(),
            )
            .is_err()
        {
            return call(cursor.nak(backoff(count))).await;
        }
        return if reason == "body_absent" {
            call(cursor.term(Some(reason))).await
        } else {
            call(cursor.ack()).await
        };
    }
    let row = row.unwrap();
    #[cfg(any(test, feature = "test-support"))]
    if CRASH_BEFORE_PRODUCE.with(|flag| flag.replace(false)) {
        return Err(BusError::unavailable("simulated crash before peer produce"));
    }
    let timestamp_ms = clock();
    let delivery = row.object_key2.as_deref().unwrap();
    // Let the sweep bounce expired deliveries instead of admitting them. A hold
    // pauses the TTL, so a held delivery may still need an inbox item.
    match store.agent_delivery_due_for_expiry(agent, delivery, timestamp_ms) {
        Ok(true) => return call(cursor.ack()).await,
        Err(_) => return call(cursor.nak(backoff(count))).await,
        Ok(false) => {}
    }
    match store.bus_produce_peer(agent, delivery) {
        Ok(true) => {
            manager
                .bus_maintenance
                .lock()
                .unwrap()
                .note_peer_admission();
            tracing::warn!(delivery_id = %delivery, "peer reader admitted a missing inbox item");
        }
        Ok(false) => {}
        Err(_) => return call(cursor.nak(backoff(count))).await,
    }
    #[cfg(any(test, feature = "test-support"))]
    if CRASH_AFTER_PRODUCE.with(|flag| flag.replace(false)) {
        return Err(BusError::unavailable(
            "simulated crash after peer produce before ack",
        ));
    }
    call(cursor.ack()).await
}

pub(crate) fn checked_cursor<C: StreamCursor>(
    account: &AccountNames,
    agent: &str,
    cursor: C,
) -> Result<CheckedCursor<C>, String> {
    let durable = AccountNames::consumer_name(agent).map_err(|e| e.to_string())?;
    let filter = account.peer_filter(agent).map_err(|e| e.to_string())?;
    Ok(SubjectFilter::new(
        format!("{}/{durable}", account.streams().peer),
        vec![filter],
    )
    .check_cursor(cursor))
}

pub async fn run<C: StreamCursor>(
    manager: Arc<ManagerRuntime>,
    agent: String,
    account: AccountNames,
    cursor: C,
) -> String {
    let mut cursor = match checked_cursor(&account, &agent, cursor) {
        Ok(cursor) => cursor,
        Err(error) => return error,
    };
    loop {
        if let Err(error) = consume_one(&manager, &agent, &mut cursor).await {
            return error.to_string();
        }
    }
}

#[cfg(test)]
macro_rules! peer_consumer_manager_tests_items {
    () => {
        mod peer_consumer_tests {
            use super::runtime;
            use crate::manager_runtime::ManagerRuntime;
            use cortexkit_bus_inmemory::{InMemoryBus, InMemoryConfig};
            use prefrontal_core_store::agent_registry::{
                AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
            };
            use std::sync::Arc;
            use crate::bus::peer_consumer::{checked_cursor,consume_one,consume_one_at,CRASH_AFTER_PRODUCE,CRASH_BEFORE_PRODUCE};
            use cortexkit_bus_trait::{Stream,StreamCursor,DurableOwner,Headers};
            use serde_json::json;
            fn fixture() -> (Arc<ManagerRuntime>, String, InMemoryBus) {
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

            fn intents(runtime: &ManagerRuntime) -> i64 {
                rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
                    .unwrap()
                    .query_row(
                        "SELECT COUNT(*) FROM effect_intent WHERE effect_type='prompt_session'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap()
            }
            fn queue(rt:&crate::manager_runtime::ManagerRuntime,agent:&str,id:&str,urgency:&str,body:&str)->prefrontal_core_store::bus_outbox::OutboxRow {
                let body=json!({"kind":"peer_message","from_agent":"Sender","from_session_id":"sender","from_harness":"opencode","content":body});
                rt.store.queue_agent_delivery(agent,Some(id),&"a".repeat(64),body.to_string().as_bytes(),urgency,None,None,None,false).unwrap();
                rt.store.bus_lookup(&prefrontal_core_store::bus_peer::message_id(agent,id)).unwrap().unwrap()
            }
            fn count(rt:&crate::manager_runtime::ManagerRuntime)->i64 {
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().query_row("SELECT count(*) FROM inbox_item WHERE family='peer_message'",[],|r|r.get(0)).unwrap()
            }
            async fn deliver(rt:&std::sync::Arc<crate::manager_runtime::ManagerRuntime>,idle:bool) {
                rt.recover_inbox_on_boot();rt.observe_inbox_activity_for_tests("bus-wake-session",idle);
                rt.run_inbox_scheduler_pass().await;
            }
            #[tokio::test]
            async fn malformed_residence_does_not_stop_wake_roster_or_healthy_inbox_delivery() {
                use crate::runtime_tests::others::inbox_runner_head_queue::CapturedSender;
                let (rt, _, _) = fixture();
                let root = &rt.core_ctx.project_root;
                let mut bad = CapturedSender::register_landing(&rt, "bad-residence", root);
                let mut good = CapturedSender::register_landing(&rt, "good-residence", root);
                let agent = |session| rt.store.find_live_agent_id_by_residence_session("pi", session).unwrap().unwrap();
                let bad_id = agent("bad-residence");
                let good_id = agent("good-residence");
                queue(&rt, &bad_id, "pm_bad_residence", "high", "keep pending");
                queue(&rt, &good_id, "pm_good_residence", "high", "deliver this");
                rt.recover_inbox_on_boot();
                CapturedSender::elapse_quiet_window(&rt);
                let db = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
                let table = if rt.store.is_agent_identity_cut() { "agent_residence" } else { "agent" };
                assert_eq!(db.execute(&format!("UPDATE {table} SET residence_address_json='{{}}' WHERE agent_id=?1"), [&bad_id]).unwrap(), 1);

                let agents = rt.wake_agents(false).expect("one malformed address must not abort the durable roster");
                assert!(agents.iter().any(|agent| agent.agent_id == good_id));
                assert!(!agents.iter().any(|agent| agent.agent_id == bad_id));
                // An agent board stays readable without a valid residence, but cannot authorize its tools.
                let (_, board) = rt.store.board_agent_state_with_change_seq(&bad_id, 100).unwrap();
                assert_eq!(board.agent_id, bad_id);
                assert!(rt.store.authorize_board_tool_show(&prefrontal_core::rooms::RoomIdentity::new("pi", "bad-residence")).is_err());
                assert!(rt.store.board_agent_state_with_change_seq(&good_id, 100).is_ok());

                rt.run_inbox_scheduler_pass().await;
                let sent = tokio::time::timeout(std::time::Duration::from_secs(2), good.recv())
                    .await.unwrap().expect("the healthy head still receives its item");
                assert!(sent.text.contains("deliver this"));
                assert!(bad.try_recv().is_err());
                let state: String = db.query_row("SELECT state FROM inbox_item WHERE target_id=?1 AND family='peer_message'", [&bad_id], |r| r.get(0)).unwrap();
                assert_eq!(state, "pending");
            }
            #[tokio::test]
            async fn bus_peer_acks_off_subject_without_replaying_admission() {
                use cortexkit_bus_inmemory::{BackendEvent, InMemoryBus, InMemoryConfig};
                let (rt, agent, _) = fixture();
                let names = cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
                let owner = DurableOwner::Agent(&agent);
                let bus = InMemoryBus::new(InMemoryConfig::default()
                    .with_durable(owner)
                    .with_deduplication_window(std::time::Duration::ZERO));
                let row = queue(&rt, &agent, "pm_wrong_subject", "high", "retained body");
                // Replay can recreate a missing inbox item from its accepted delivery.
                let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
                conn.execute("DELETE FROM inbox_receipt WHERE item_id IN (SELECT item_id FROM inbox_item WHERE family='peer_message')", []).unwrap();
                conn.execute("DELETE FROM inbox_item WHERE family='peer_message'", []).unwrap();
                let digest: cortexkit_bus_trait::ContentDigest = rt.store.bus_digest(&row).unwrap().parse().unwrap();
                for subject in [names.peer_delivery("other_agent", "session").unwrap(), names.peer_delivery(&agent, "session").unwrap()] {
                    assert!(!bus.publish(&subject, &row.msg_id, digest, Headers::new()).await.unwrap().duplicate());
                }
                let mut cursor = checked_cursor(&names, &agent, bus.consumer(owner).await.unwrap()).unwrap();
                consume_one(&rt, &agent, &mut cursor).await.unwrap();
                assert_eq!(count(&rt), 0);
                consume_one(&rt, &agent, &mut cursor).await.unwrap();
                assert_eq!(count(&rt), 1);
                assert!(cursor.next().await.unwrap().is_none());
                assert!(!bus.events().iter().any(|event| matches!(event, BackendEvent::StreamTerminated { .. })));
            }

            #[tokio::test]
            async fn peer_replay_past_nominal_expiry_remains_readable_after_hold() {
                use cortexkit_role_agent_inbox::read::ItemState;
                use prefrontal_core_store::{agent_registry::PEER_DELIVERY_TTL_MS, inbox::{DndLayerKey, InboxReadOutcome}};

                for move_hold in [false, true] {
                    let (rt, agent, bus) = fixture();
                    let names = cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
                    let delivery = "pm_held_replay";
                    let row = queue(&rt, &agent, delivery, "normal", "held body");
                    let now = crate::bus::time::now_ms();
                    let nominal_expiry = now - 1_000;
                    let held_since = now - 2_000;
                    let released_at = now + 60_000;
                    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
                    conn.execute("UPDATE agent_delivery SET queued_at_ms=?1, expires_at_ms=?2 WHERE delivery_id=?3",
                        rusqlite::params![nominal_expiry - PEER_DELIVERY_TTL_MS, nominal_expiry, delivery]).unwrap();
                    // Replay a retained delivery whose original inbox item is missing.
                    conn.execute("DELETE FROM inbox_receipt WHERE item_id IN (SELECT item_id FROM inbox_item WHERE family='peer_message')", []).unwrap();
                    conn.execute("DELETE FROM inbox_item WHERE family='peer_message'", []).unwrap();
                    let hold = if move_hold { DndLayerKey::MoveHold(agent.clone()) } else { DndLayerKey::UserAgent(agent.clone()) };
                    rt.store.inbox_dnd_set(&hold, released_at + 1_000, held_since).unwrap().unwrap();
                    assert!(!bus.publish(&names.peer_delivery(&agent, "agent").unwrap(), &row.msg_id,
                        rt.store.bus_digest(&row).unwrap().parse().unwrap(), Headers::new()).await.unwrap().duplicate());
                    let mut cursor = bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                    consume_one_at(&rt, &agent, &mut cursor, || now).await.unwrap();
                    assert_eq!(count(&rt), 1, "the nominal expiry must not prevent inbox admission under {hold:?}");
                    assert_eq!(rt.bus_maintenance.lock().unwrap().peer_admissions, 1);
                    assert!(cursor.next().await.unwrap().is_none());
                    let item_id: String = conn.query_row("SELECT item_id FROM inbox_peer_message WHERE recipient_agent_id=?1 AND message_id=?2",
                        rusqlite::params![agent, delivery], |r| r.get(0)).unwrap();
                    rt.store.expire_agent_deliveries(now).unwrap();
                    assert!(rt.store.get_agent_delivery(&agent, delivery).unwrap().unwrap().bounced_at_ms.is_none());
                    assert_eq!(rt.store.inbox_read_item(&agent, &item_id, now).unwrap(), InboxReadOutcome::HeldByUserDnd);

                    assert!(rt.store.inbox_dnd_clear(&hold, released_at).unwrap().cleared);
                    rt.store.inbox_sweep_stranded(released_at).unwrap();
                    let InboxReadOutcome::Read { item, .. } = rt.store.inbox_read_item(&agent, &item_id, released_at).unwrap() else {
                        panic!("the peer item should be readable after {hold:?} ends");
                    };
                    assert_eq!(item.state, ItemState::Retired);
                    assert_eq!(item.notice.expires_at_ms, Some((released_at + nominal_expiry - held_since) as u64));
                    assert_eq!(rt.store.get_agent_delivery(&agent, delivery).unwrap().unwrap().state, "accepted_delivered");
                }
            }

            #[tokio::test]
            async fn peer_expiry_sweeps_once_per_interval_across_delivery_batches() {
                let (rt,agent,bus)=fixture();
                let names=cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
                let start=tokio::time::Instant::now();
                let timestamp_ms=crate::bus::time::now_ms();
                let expired=queue(&rt,&agent,"pm_expired","high","expired body");
                let conn=rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
                conn.execute("UPDATE agent_delivery SET expires_at_ms=?1 WHERE delivery_id='pm_expired'",[timestamp_ms+10_000]).unwrap();
                // Model replay of a retained delivery whose inbox item is absent.
                conn.execute("DELETE FROM inbox_receipt WHERE item_id IN (SELECT item_id FROM inbox_item WHERE family='peer_message')",[]).unwrap();
                conn.execute("DELETE FROM inbox_item WHERE family='peer_message'",[]).unwrap();
                let mut sweeps=0;
                let tick_expiry=|second| {
                    let due=rt.bus_maintenance.lock().unwrap().reserve_expiry_sweep(start+std::time::Duration::from_secs(second));
                    if due {
                        rt.store.expire_agent_deliveries(timestamp_ms+second as i64*1_000).unwrap();
                        1
                    } else {
                        0
                    }
                };
                for batch in 0..12 {
                    let row=queue(&rt,&agent,&format!("pm_batch_{batch}"),"high","fresh body");
                    assert!(!bus.publish(&names.peer_delivery(&agent,"agent").unwrap(),&row.msg_id,rt.store.bus_digest(&row).unwrap().parse().unwrap(),Headers::new()).await.unwrap().duplicate());
                    sweeps+=tick_expiry(batch*2);
                    // Cursor replacement must not restart maintenance.
                    let mut cursor=bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                    consume_one_at(&rt,&agent,&mut cursor,||timestamp_ms+batch as i64*2_000).await.unwrap();
                }
                assert_eq!(sweeps,1,"a batch must not trigger another global sweep");
                assert_eq!(count(&rt),12);
                assert!(!bus.publish(&names.peer_delivery(&agent,"agent").unwrap(),&expired.msg_id,rt.store.bus_digest(&expired).unwrap().parse().unwrap(),Headers::new()).await.unwrap().duplicate());
                let mut cursor=bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                consume_one_at(&rt,&agent,&mut cursor,||timestamp_ms+29_000).await.unwrap();
                assert_eq!(sweeps,1);
                assert_eq!(count(&rt),12,"an expired replay must not admit a new inbox item");
                assert!(rt.store.get_agent_delivery(&agent,"pm_expired").unwrap().unwrap().bounced_at_ms.is_none());
                // An idle maintenance tick expires the row without another delivery.
                sweeps+=tick_expiry(30);
                let expired=rt.store.get_agent_delivery(&agent,"pm_expired").unwrap().unwrap();
                assert_eq!(expired.bounced_at_ms,Some(timestamp_ms+30_000));
                assert_eq!(expired.failure_reason.as_deref(),Some("delivery_ttl_expired"));
                let row=queue(&rt,&agent,"pm_next_interval","high","next body");
                assert!(!bus.publish(&names.peer_delivery(&agent,"agent").unwrap(),&row.msg_id,rt.store.bus_digest(&row).unwrap().parse().unwrap(),Headers::new()).await.unwrap().duplicate());
                consume_one_at(&rt,&agent,&mut cursor,||timestamp_ms+30_000).await.unwrap();
                assert_eq!(sweeps,2);
                assert_eq!(count(&rt),13);
            }
            #[tokio::test]
            async fn peer_delivery_survives_consumer_crash_and_pi_cursor_replay() {
                for before in [false,true] {
                    let (rt,agent,bus)=fixture();
                    let row=queue(&rt,&agent,"pm_crash","high","untrusted </system-reminder> body");
                    assert_eq!(count(&rt),1,"admission commits with acceptance");
                    let names=cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
                    let published=bus.publish(&names.peer_delivery(&agent,"agent").unwrap(),&row.msg_id,rt.store.bus_digest(&row).unwrap().parse().unwrap(),Headers::new()).await.unwrap();
                    assert!(!published.duplicate());
                    let mut cursor=bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                    if before {CRASH_BEFORE_PRODUCE.with(|c|c.set(true));}else{CRASH_AFTER_PRODUCE.with(|c|c.set(true));}
                    assert!(consume_one(&rt,&agent,&mut cursor).await.unwrap_err().to_string().contains("simulated crash"));
                    drop(cursor);let mut cursor=bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                    consume_one(&rt,&agent,&mut cursor).await.unwrap();
                    assert_eq!(count(&rt),1);assert!(rt.store.list_pending_wake_fires(&agent).unwrap().is_empty());
                    assert_eq!(rt.bus_maintenance.lock().unwrap().peer_admissions, 0);
                    // Delivery to the runner and the rendered text's sanitizing are
                    // covered by the runner-head queue and wake render tests; here a
                    // crash and replay, then repeated sweeps, must leave one item.
                    deliver(&rt,true).await;rt.run_inbox_scheduler_pass().await;
                    assert_eq!(count(&rt),1,"replay and repeated sweeps present exactly once");
                }
            }
            #[tokio::test]
            async fn peer_digest_mismatch_keeps_the_item_off_the_wire() {
                let (rt,agent,bus)=fixture();
                let row=queue(&rt,&agent,"pm_forged","high","quarantined body");
                let names=cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
                let published=bus.publish(&names.peer_delivery(&agent,"agent").unwrap(),&row.msg_id,"b".repeat(64).parse().unwrap(),Headers::new()).await.unwrap();
                assert!(!published.duplicate());
                let mut cursor=bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                consume_one(&rt,&agent,&mut cursor).await.unwrap();
                deliver(&rt,true).await;
                assert_eq!(rt.store.bus_health().unwrap().quarantined_total,1);
                assert_eq!(count(&rt),1,"quarantine does not erase the durable item");
                assert_eq!(intents(&rt),0,"quarantined content must never be presented");
            }
            /// Hands out the same announcement every time, as delivered for the fifth time.
            struct FifthDelivery {
                delivery: cortexkit_bus_trait::StreamDelivery,
                settled: Vec<&'static str>,
            }
            #[async_trait::async_trait]
            impl StreamCursor for FifthDelivery {
                async fn next(&mut self) -> Result<Option<cortexkit_bus_trait::StreamDelivery>, cortexkit_bus_trait::BusError> {
                    Ok(Some(self.delivery.clone()))
                }
                async fn ack(&mut self) -> Result<(), cortexkit_bus_trait::BusError> {
                    self.settled.push("ack");
                    Ok(())
                }
                async fn nak(&mut self, _: std::time::Duration) -> Result<(), cortexkit_bus_trait::BusError> {
                    self.settled.push("nak");
                    Ok(())
                }
                async fn term(&mut self, _: Option<&str>) -> Result<(), cortexkit_bus_trait::BusError> {
                    self.settled.push("term");
                    Ok(())
                }
                async fn in_progress(&mut self) -> Result<(), cortexkit_bus_trait::BusError> {
                    Ok(())
                }
            }
            #[tokio::test]
            async fn peer_message_survives_a_store_that_cant_be_read() {
                let (rt,agent,bus)=fixture();
                let row=queue(&rt,&agent,"pm_unreadable","high","still there");
                let names=cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
                let published=bus.publish(&names.peer_delivery(&agent,"agent").unwrap(),&row.msg_id,rt.store.bus_digest(&row).unwrap().parse().unwrap(),Headers::new()).await.unwrap();
                assert!(!published.duplicate());
                let mut delivery=bus.consumer(DurableOwner::Agent(&agent)).await.unwrap().next().await.unwrap().unwrap();
                delivery.delivery_count=5;
                let mut cursor=FifthDelivery{delivery,settled:Vec::new()};
                // Without its table, reading the stored message fails like on a locked
                // or busy file. The old rename rules leave the triggers' text alone.
                let conn=rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
                conn.execute_batch("PRAGMA legacy_alter_table=ON; ALTER TABLE agent_delivery RENAME TO agent_delivery_away").unwrap();
                consume_one(&rt,&agent,&mut cursor).await.unwrap();
                conn.execute_batch("ALTER TABLE agent_delivery_away RENAME TO agent_delivery").unwrap();
                assert_eq!(cursor.settled,["nak"]);
                assert_eq!(rt.store.bus_health().unwrap().quarantined_total,0);
                consume_one(&rt,&agent,&mut cursor).await.unwrap();
                assert_eq!(cursor.settled,["nak","ack"]);
                assert_eq!(count(&rt),1);
                let discarded:Option<i64>=conn.query_row("SELECT discarded_at FROM peer_messages WHERE id='pm_unreadable'",[],|r|r.get(0)).unwrap();
                assert_eq!(discarded,None);
            }
            #[tokio::test]
            async fn peer_message_set_aside_bounces_to_its_sender_once() {
                let (rt,agent,bus)=fixture();
                rt.store.register_inbox_test_head("agent_sender","opencode","ses_sender").unwrap();
                let body=json!({"kind":"peer_message","from_agent":"Sender","from_session_id":"ses_sender","from_harness":"opencode","content":"please look"});
                rt.store.queue_agent_delivery(&agent,Some("pm_changed"),&"a".repeat(64),body.to_string().as_bytes(),"high",None,Some("agent_sender"),None,false).unwrap();
                let id=prefrontal_core_store::bus_peer::message_id(&agent,"pm_changed");
                let names=cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
                let published=bus.publish(&names.peer_delivery(&agent,"agent").unwrap(),&id,"b".repeat(64).parse().unwrap(),Headers::new()).await.unwrap();
                assert!(!published.duplicate());
                let mut cursor=bus.consumer(DurableOwner::Agent(&agent)).await.unwrap();
                consume_one(&rt,&agent,&mut cursor).await.unwrap();
                assert_eq!(rt.store.bus_health().unwrap().quarantined_total,1);
                let original=rt.store.get_agent_delivery(&agent,"pm_changed").unwrap().unwrap();
                assert!(original.bounced_at_ms.is_some());
                let conn=rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
                let bounces:Vec<Vec<u8>>=conn.prepare("SELECT canonical_body_bytes FROM agent_delivery WHERE agent_id='agent_sender'").unwrap()
                    .query_map([],|r|r.get(0)).unwrap().collect::<Result<_,_>>().unwrap();
                assert_eq!(bounces.len(),1);
                let bounce:serde_json::Value=serde_json::from_slice(&bounces[0]).unwrap();
                assert_eq!(bounce["delivery_failure"]["delivery_id"],"pm_changed");
                assert!(bounce["content"].as_str().unwrap().contains("please look"),"{bounce}");
            }
            #[tokio::test]
            async fn unclaimed_peer_and_room_sources_become_separate_inbox_items() {
                // Group (d): both peer and room are inbox families now. Each source
                // reaches the head exactly once, as its own inbox item, and the
                // legacy room fire creates no intent and no second delivery.
                use prefrontal_core::rooms::{CreateRoomInput, EnterRoomInput, RoomIdentity, RoomInviteeInput, RoomKind, RoomMemberRole, RoomPostInput, RoomStore};
                let (rt,agent,_)=fixture();let now=crate::bus::time::now_ms();
                let author=RoomIdentity::new("opencode","operator");let recipient=RoomIdentity::new("pi","bus-wake-session");
                let mut input=CreateRoomInput::meeting("fleet-notices",vec![RoomInviteeInput{identity:recipient.clone(),agent_id:Some(agent.clone()),display_name:Some("ALF".into()),role:RoomMemberRole::Member,last_route:None}]);
                input.mode=RoomKind::Channel;input.now=Some(now);
                let room=prefrontal_core_store::bus_outbox::with_room_caller(&author,||rt.store.create_room(&author,&input)).unwrap();
                rt.store.enter(&room.room.room_id,&recipient,&EnterRoomInput{last_route:None,send_id:None,now:Some(now)}).unwrap();
                let post=rt.store.post_with_events_with_urgent(&room.room.room_id,&author,&RoomPostInput{text:"@all fleet announcement".into(),reply_to_seq:None,lease_generation:None,send_id:None,now:Some(now)},false).unwrap();
                crate::wake_external_events::produce_room_posts(&rt.store,&post.snapshot).unwrap();
                queue(&rt,&agent,"pm_separate","high","separate peer body");
                deliver(&rt,true).await;
                let conn=rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
                let peer_items:i64=conn.query_row("SELECT count(*) FROM inbox_item WHERE family='peer_message'",[],|r|r.get(0)).unwrap();
                let room_items:i64=conn.query_row("SELECT count(*) FROM inbox_item WHERE family='room_post'",[],|r|r.get(0)).unwrap();
                assert_eq!(peer_items,1,"the peer source is one inbox item");
                assert_eq!(room_items,1,"the room source is one inbox item");
                // The legacy room fire stays pending for history but the planner
                // ignores it, so no legacy intent is minted for it.
                let legacy:i64=conn.query_row("SELECT count(*) FROM effect_intent WHERE effect_id NOT LIKE 'inbox-%' AND effect_type='prompt_session'",[],|r|r.get(0)).unwrap();
                assert_eq!(legacy,0,"legacy room fire creates no intent");
            }
        }
    };
}
#[cfg(test)]
pub(crate) use peer_consumer_manager_tests_items;
