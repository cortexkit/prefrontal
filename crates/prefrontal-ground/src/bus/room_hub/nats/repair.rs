use super::*;
use async_nats::jetstream::{stream::ConsumerErrorKind, ErrorCode};
use prefrontal_core_store::room_hub::HubRoomRepairJob;

pub(super) async fn run(
    store: &AlfonsoCoreStore,
    hub: &NatsRoomHub,
    vault: &impl RoomHubSeal,
    box_id: &str,
    deliver: &str,
) -> Result<(), String> {
    let name = format!("rooms_{box_id}_repair");
    // The module's grant allows push deliveries anywhere under its inbox
    // prefix. Give replay its own address so the live subscription stays bound.
    let address = format!("{deliver}.repair");
    // A crash or credential rotation may leave the previous consumer behind.
    // Its ack position is not our restart cursor: SQLite is the authority.
    remove(hub, &name).await?;
    let changes = RoomHubChanges::new(store, RoomHubPass::Repair);
    loop {
        changes.begin_pass();
        // A repair that kept this computer's copy leaves its unknown writes to
        // this read of the hub; the backstop retries a read that failed.
        super::super::settle_unknown_room_writes(store, hub, super::super::super::time::now_ms())
            .await?;
        let Some(mut job) = store.hub_room_next_repair().map_err(|e| e.to_string())? else {
            changes
                .wait_until(Instant::now() + RoomHubChanges::BACKSTOP)
                .await;
            continue;
        };
        let result = replay(store, hub, vault, &changes, &name, &address, &mut job).await;
        let removed = remove(hub, &name).await;
        result?;
        removed?;
    }
}

pub(super) async fn remove(hub: &NatsRoomHub, name: &str) -> Result<(), String> {
    match hub.stream.delete_consumer(name).await {
        Ok(_) => Ok(()),
        Err(error)
            if matches!(error.kind(), ConsumerErrorKind::JetStream(e)
            if e.error_code() == ErrorCode::CONSUMER_NOT_FOUND) =>
        {
            Ok(())
        }
        Err(error) => Err(error.to_string()),
    }
}

async fn replay(
    store: &AlfonsoCoreStore,
    hub: &NatsRoomHub,
    vault: &impl RoomHubSeal,
    changes: &RoomHubChanges,
    name: &str,
    address: &str,
    job: &mut HubRoomRepairJob,
) -> Result<(), String> {
    let consumer = hub
        .subject_consumer(
            name,
            address,
            job.received_through,
            &job.subject,
            Duration::from_secs(300),
        )
        .await?;
    let mut messages = consumer.messages().await.map_err(|e| e.to_string())?;
    let codec = RoomHubCodec::default();
    let mut head = 0;
    let mut next_head_check = Instant::now();
    loop {
        changes.begin_pass();
        if Instant::now() >= next_head_check {
            if !store
                .hub_room_refresh_repair_frontier(job)
                .map_err(|e| e.to_string())?
            {
                return Ok(());
            }
            head = hub
                .subject_head(&job.subject, false)
                .await?
                .map_or(0, |head| head.stream_seq);
            next_head_check = Instant::now() + RoomHubChanges::BACKSTOP;
        }
        if store
            .hub_room_finish_repair(job, head, super::super::super::time::now_ms())
            .map_err(|e| e.to_string())?
        {
            return Ok(());
        }
        tokio::select! {
            _ = changes.wait_until(next_head_check) => {},
            message = messages.next() => {
                let message = message.ok_or("the shared-room stream closed while the room's copy was being rebuilt")?.map_err(|e| e.to_string())?;
                let delivery = delivery(&message)?;
                let outcome = receive_repair_room_delivery(store, vault, &codec, job, &delivery, super::super::super::time::now_ms()).await?;
                if outcome == HubIntake::RetryHistory {
                    retry_history(&message).await?;
                    continue;
                }
                message.double_ack().await.map_err(|e| e.to_string())?;
            }
        }
    }
}
