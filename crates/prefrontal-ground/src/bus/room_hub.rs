//! The sealed HUB_ROOMS transport never uses the box event reader or publisher.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialErrorClass, FleetEpochOpenRequest, FleetEpochOpenResult,
    FleetEpochSeal, FleetEpochSealRequest, Secret,
};
use prefrontal_core_store::{
    room_hub::{
        hub_room_message_id, hub_room_subject, HubIntake, HubRoomClear, HubRoomDelivery,
        HubRoomOpen, HubRoomRecord,
    },
    AlfonsoCoreStore,
};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

mod fanout;
mod nats;
mod schedule;
mod wakes;
pub use fanout::{run_fanout, run_fanout_pass};
pub use nats::{run_consumer, run_publisher, run_publisher_reporting, NatsRoomHub};
pub use schedule::RoomHubChanges;

#[async_trait]
pub trait RoomHubSeal: Send + Sync {
    async fn seal(&self, request: FleetEpochSealRequest<'_>) -> Result<FleetEpochSeal, String>;
    async fn open(&self, request: FleetEpochOpenRequest<'_>) -> FleetEpochOpenResult;
}

#[async_trait]
impl RoomHubSeal for ClaustrumCredentialResolver {
    async fn seal(&self, request: FleetEpochSealRequest<'_>) -> Result<FleetEpochSeal, String> {
        self.fleet_epoch_seal(request)
            .await
            .map_err(|e| e.code().to_owned())
    }

    async fn open(&self, request: FleetEpochOpenRequest<'_>) -> FleetEpochOpenResult {
        self.fleet_epoch_open(request).await
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    clear: HubRoomClear,
    nonce: String,
    ciphertext: String,
}

#[derive(Default)]
pub struct RoomHubCodec {
    epoch: AtomicU32,
}

impl RoomHubCodec {
    async fn seal(
        &self,
        vault: &impl RoomHubSeal,
        record: &HubRoomRecord,
        prev: u64,
    ) -> Result<Vec<u8>, String> {
        let mut epoch = self.epoch.load(Ordering::Relaxed);
        let plaintext = Secret::new(serde_json::to_vec(record).map_err(|e| e.to_string())?);
        for _ in 0..3 {
            let clear = record.clear(epoch, prev);
            let aad = serde_json::to_vec(&clear).map_err(|e| e.to_string())?;
            let sealed = vault
                .seal(FleetEpochSealRequest {
                    aad: &aad,
                    plaintext: &plaintext,
                })
                .await?;
            self.epoch.store(sealed.epoch, Ordering::Relaxed);
            if epoch == sealed.epoch && epoch != 0 {
                return serde_json::to_vec(&Envelope {
                    clear,
                    nonce: URL_SAFE_NO_PAD.encode(sealed.nonce),
                    ciphertext: URL_SAFE_NO_PAD.encode(sealed.ciphertext),
                })
                .map_err(|e| e.to_string());
            }
            epoch = sealed.epoch;
        }
        Err("fleet seal epoch changed during publish".into())
    }

    async fn open(&self, vault: &impl RoomHubSeal, delivery: &HubRoomDelivery) -> HubRoomOpen {
        let Ok(envelope) = serde_json::from_slice::<Envelope>(&delivery.wire) else {
            // The decoded room id is only a routing hint; intake checks it against the subject.
            #[derive(Deserialize)]
            struct RoutingEnvelope {
                clear: RoutingRoom,
            }
            #[derive(Deserialize)]
            struct RoutingRoom {
                room_id: String,
            }
            let room_id = serde_json::from_slice::<RoutingEnvelope>(&delivery.wire)
                .ok()
                .map(|envelope| envelope.clear.room_id);
            return HubRoomOpen::Damaged { room_id };
        };
        let clear = envelope.clear;
        if !hub_room_subject(&clear.room_id).is_ok_and(|subject| subject == delivery.subject) {
            return HubRoomOpen::WrongSubject;
        }
        let damaged = || HubRoomOpen::Damaged {
            room_id: Some(clear.room_id.clone()),
        };
        let (Ok(nonce), Ok(ciphertext), Ok(aad)) = (
            URL_SAFE_NO_PAD.decode(envelope.nonce),
            URL_SAFE_NO_PAD.decode(envelope.ciphertext),
            serde_json::to_vec(&clear),
        ) else {
            return damaged();
        };
        if nonce.len() != 24 || clear.epoch == 0 {
            return damaged();
        }
        let opened = vault
            .open(FleetEpochOpenRequest {
                epoch: clear.epoch,
                nonce: &nonce,
                ciphertext: &ciphertext,
                aad: &aad,
            })
            .await;
        match opened {
            Ok(bytes) => match serde_json::from_slice::<HubRoomRecord>(bytes.expose()) {
                Ok(record) if record.matches_clear(&clear) => {
                    HubRoomOpen::Opened(clear, Box::new(record))
                }
                _ => damaged(),
            },
            Err(e) if e.code() == "fleet_epoch_open_failed" => HubRoomOpen::OpenFailed {
                room_id: clear.room_id,
            },
            // A route or vault outage is not evidence of damage to the record.
            Err(e)
                if e.code() == "fleet_epoch_unavailable"
                    || e.class != CredentialErrorClass::Permanent =>
            {
                HubRoomOpen::KeyUnavailable {
                    room_id: clear.room_id,
                }
            }
            Err(_) => damaged(),
        }
    }
}

pub struct HubSubjectHead {
    pub stream_seq: u64,
    pub message_id: Option<String>,
}

pub enum HubPublishAck {
    Stored(u64),
    Conflict,
}

#[async_trait]
pub trait RoomHubPublish: Send + Sync {
    async fn subject_head(
        &self,
        subject: &str,
        first: bool,
    ) -> Result<Option<HubSubjectHead>, String>;
    async fn publish(
        &self,
        subject: &str,
        id: &str,
        prev: u64,
        wire: Vec<u8>,
    ) -> Result<HubPublishAck, String>;
}

#[async_trait]
pub trait RoomHubLookup: Send + Sync {
    /// The stream sequence of each message on `subject` after `after` whose
    /// message id is in `ids`. An id missing from the reply was not on the
    /// subject when the read reached the subject's last message.
    async fn find_messages(
        &self,
        subject: &str,
        after: u64,
        ids: &HashSet<String>,
    ) -> Result<HashMap<String, u64>, String>;
}

/// Settle the writes whose outcome is unknown in rooms whose repair kept this
/// computer's copy: their publish was attempted, but no acknowledgement
/// arrived before the room's fault. Each is settled as sent if the room's hub
/// subject holds its message, and withdrawn if a complete read doesn't find
/// it. A failed read settles nothing; the next pass reads again.
pub async fn settle_unknown_room_writes(
    store: &AlfonsoCoreStore,
    hub: &impl RoomHubLookup,
    now: i64,
) -> Result<(), String> {
    let mut rooms: HashMap<String, Vec<_>> = HashMap::new();
    for write in store.hub_room_unknown_writes().map_err(|e| e.to_string())? {
        rooms.entry(write.room_id.clone()).or_default().push(write);
    }
    for (room_id, writes) in rooms {
        let ids = writes
            .iter()
            .map(|write| hub_room_message_id(&write.event_id))
            .collect::<HashSet<_>>();
        let after = writes.iter().map(|write| write.after).min().unwrap_or(0);
        let found = match hub.find_messages(&writes[0].subject, after, &ids).await {
            Ok(found) => found,
            Err(error) => {
                tracing::warn!(
                    room_id = %room_id,
                    %error,
                    "shared rooms: couldn't read the hub to settle posts whose publish was never acknowledged; they stay pending and the read is retried"
                );
                continue;
            }
        };
        for write in &writes {
            let stored = found.contains_key(&hub_room_message_id(&write.event_id));
            store
                .hub_room_settle_unknown_write(write, stored, now)
                .map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

/// Stage one bounded unit of work to restore rooms on a replacement hub.
async fn room_reseed_tick(
    store: &AlfonsoCoreStore,
    hub: &impl RoomHubPublish,
    now: i64,
) -> Result<bool, String> {
    let Some(candidate) = store
        .hub_room_next_reseed()
        .map_err(|err| err.to_string())?
    else {
        return Ok(false);
    };
    if candidate.rebuilds_copy() {
        return store
            .hub_room_finish_carried_posts(now)
            .map_err(|e| e.to_string());
    }
    if store
        .hub_room_box_id(now)
        .map_err(|err| err.to_string())?
        .is_none()
    {
        return Ok(false);
    }
    let subject = hub_room_subject(&candidate.room_id).map_err(|err| err.to_string())?;
    let last = if candidate.is_new_reseed_claim() {
        // The publisher's compare-and-publish guard, not a preflight lookup,
        // decides who seeds. The consumer verifies a competing claim.
        None
    } else {
        hub.subject_head(&subject, false).await?
    };
    store
        .hub_room_stage_reseed(
            &candidate,
            last.as_ref()
                .map(|head| (head.stream_seq, head.message_id.as_deref())),
            now,
        )
        .map_err(|err| err.to_string())
}

pub async fn publish_room_head(
    store: &AlfonsoCoreStore,
    hub: &impl RoomHubPublish,
    vault: &impl RoomHubSeal,
    codec: &RoomHubCodec,
    now: i64,
) -> Result<bool, String> {
    use prefrontal_core_store::room_hub::HubPublishAdmission;
    if store.automatic_work_wait_until(now).is_some() {
        return Ok(false);
    }
    let Some(entry) = store.hub_room_outbox_head(now).map_err(|e| e.to_string())? else {
        return Ok(false);
    };
    let record = &entry.record;
    let subject = hub_room_subject(&record.room_id).map_err(|e| e.to_string())?;
    let id = hub_room_message_id(&record.event_id);
    if entry.previous_subject_seq.is_none() {
        if let Some(seq) = store
            .hub_room_receipt_seq(&record.room_id, &record.event_id)
            .map_err(|e| e.to_string())?
        {
            store
                .hub_room_stamp(&entry, seq, now)
                .map_err(|e| e.to_string())?;
            return Ok(true);
        }
    }
    for _ in 0..3 {
        let last = hub.subject_head(&subject, false).await?;
        if let Some(head) = last
            .as_ref()
            .filter(|head| head.message_id.as_deref() == Some(&id))
        {
            store
                .hub_room_stamp(&entry, head.stream_seq, now)
                .map_err(|e| e.to_string())?;
            return Ok(true);
        }
        match store
            .admit_hub_room_publish(&entry, now)
            .map_err(|e| e.to_string())?
        {
            HubPublishAdmission::Send => (),
            HubPublishAdmission::Wait => return Ok(false),
            HubPublishAdmission::Retired => return Ok(true),
        }
        let prev = if record.claims_subject()
            && entry.previous_subject_seq == Some(0)
            && record.reseed.is_some()
        {
            if last.is_some() {
                match hub.subject_head(&subject, true).await? {
                    Some(first) if first.message_id.as_deref() == Some(&id) => {
                        store.hub_room_stamp(&entry, first.stream_seq, now)
                    }
                    Some(_) => store.hub_room_wait_for_reseed_claim(&entry, now),
                    None => {
                        return Err("hub subject changed while checking its re-seed claim".into())
                    }
                }
                .map_err(|e| e.to_string())?;
                return Ok(true);
            }
            0
        } else if let Some(expected) = entry.previous_subject_seq {
            if last.as_ref().map_or(0, |head| head.stream_seq) != expected {
                store
                    .hub_room_mark_collision(&entry, now)
                    .map_err(|e| e.to_string())?;
                return Ok(true);
            }
            expected
        } else if record.claims_subject() {
            if last.is_some() {
                match hub.subject_head(&subject, true).await? {
                    Some(first) if first.message_id.as_deref() == Some(&id) => {
                        store
                            .hub_room_stamp(&entry, first.stream_seq, now)
                            .map_err(|e| e.to_string())?;
                    }
                    Some(_) => store
                        .hub_room_mark_collision(&entry, now)
                        .map_err(|e| e.to_string())?,
                    None => return Err("hub subject changed while checking its claim".into()),
                }
                return Ok(true);
            }
            0
        } else {
            let Some(head) = last else {
                store
                    .hub_room_mark_missing_subject(&entry, now)
                    .map_err(|e| e.to_string())?;
                return Ok(true);
            };
            head.stream_seq
        };
        let wire = codec.seal(vault, record, prev).await?;
        if store
            .hub_room_box_id(now)
            .map_err(|e| e.to_string())?
            .as_deref()
            != Some(record.origin_box.as_str())
        {
            return Ok(false);
        }
        if store
            .discard_stale_unpublished_room_seat(&entry, now)
            .map_err(|e| e.to_string())?
        {
            return Ok(true);
        }
        match store
            .admit_hub_room_publish(&entry, now)
            .map_err(|e| e.to_string())?
        {
            HubPublishAdmission::Send => (),
            HubPublishAdmission::Wait => return Ok(false),
            HubPublishAdmission::Retired => return Ok(true),
        }
        // A publish whose acknowledgement is lost may still be stored. The
        // attempt count lets a later room fault tell this write, whose outcome
        // is then unknown, from one that was never sent.
        store
            .bus_attempt(entry.outbox_seq, None)
            .map_err(|e| e.to_string())?;
        match hub.publish(&subject, &id, prev, wire).await? {
            HubPublishAck::Stored(seq) => {
                store
                    .hub_room_stamp(&entry, seq, now)
                    .map_err(|e| e.to_string())?;
                return Ok(true);
            }
            HubPublishAck::Conflict => {
                store
                    .hub_room_publish_refused(&entry)
                    .map_err(|e| e.to_string())?;
                continue;
            }
        }
    }
    Err("hub subject changed repeatedly during publish".into())
}

const STORAGE_ATTEMPTS: usize = 3;
const QUEUE_RETRY_DELAY: Duration = Duration::from_secs(5);

async fn receive_repair_room_delivery(
    store: &AlfonsoCoreStore,
    vault: &impl RoomHubSeal,
    codec: &RoomHubCodec,
    job: &prefrontal_core_store::room_hub::HubRoomRepairJob,
    delivery: &HubRoomDelivery,
    now: i64,
) -> Result<HubIntake, String> {
    receive_delivery(store, vault, codec, delivery, now, Some(job)).await
}

pub async fn receive_room_delivery(
    store: &AlfonsoCoreStore,
    vault: &impl RoomHubSeal,
    codec: &RoomHubCodec,
    delivery: &HubRoomDelivery,
    now: i64,
) -> Result<HubIntake, String> {
    if delivery.stream_seq <= store.hub_room_checkpoint().map_err(|e| e.to_string())? {
        return Ok(HubIntake::Ignored);
    }
    receive_delivery(store, vault, codec, delivery, now, None).await
}

async fn receive_delivery(
    store: &AlfonsoCoreStore,
    vault: &impl RoomHubSeal,
    codec: &RoomHubCodec,
    delivery: &HubRoomDelivery,
    now: i64,
    job: Option<&prefrontal_core_store::room_hub::HubRoomRepairJob>,
) -> Result<HubIntake, String> {
    let opened = codec.open(vault, delivery).await;
    let intake = |stuck| match job {
        Some(job) => store.hub_room_replay_intake(job, delivery, &opened, now, stuck),
        None if stuck => store.hub_room_hold_stuck(delivery, &opened, now),
        None => store.hub_room_intake(delivery, &opened, now),
    };
    for attempt in 1..=STORAGE_ATTEMPTS {
        match intake(false) {
            Ok(outcome) => return Ok(outcome),
            Err(_) if attempt < STORAGE_ATTEMPTS => {
                tokio::time::sleep(Duration::from_millis(25)).await
            }
            Err(_) => break,
        }
    }
    intake(true).map_err(|e| e.to_string())
}

// Return the next retry deadline even if no store change arrives.
async fn retry_room_queues(
    store: &AlfonsoCoreStore,
    vault: &impl RoomHubSeal,
    codec: &RoomHubCodec,
    retry_after: &mut HashMap<u64, Instant>,
) -> Result<Option<Instant>, String> {
    loop {
        let mut progressed = false;
        let mut held = false;
        retry_after.retain(|_, deadline| *deadline > Instant::now());
        let heads = store.hub_room_queue_heads().map_err(|e| e.to_string())?;
        // A release or repair can retire a failed head without restarting the consumer.
        let live: HashSet<_> = heads.iter().map(|head| head.delivery.stream_seq).collect();
        retry_after.retain(|seq, _| live.contains(seq));
        for head in heads {
            if retry_after.contains_key(&head.delivery.stream_seq) {
                continue;
            }
            let opened = codec.open(vault, &head.delivery).await;
            let was_stuck = store
                .hub_room_queue_is_stuck(head.delivery.stream_seq)
                .map_err(|e| e.to_string())?;
            let attempts = if was_stuck { 1 } else { STORAGE_ATTEMPTS };
            for attempt in 1..=attempts {
                match store.hub_room_apply_queued(&head, &opened, super::time::now_ms()) {
                    Ok(HubIntake::RetryHistory) => {
                        retry_after
                            .insert(head.delivery.stream_seq, Instant::now() + QUEUE_RETRY_DELAY);
                        break;
                    }
                    Ok(HubIntake::Held) => {
                        held = true;
                        break;
                    }
                    Ok(_) => {
                        progressed = true;
                        break;
                    }
                    Err(_) if attempt < attempts => {
                        tokio::time::sleep(Duration::from_millis(25)).await
                    }
                    Err(_) => {
                        store
                            .hub_room_hold_queued(&head, super::time::now_ms())
                            .map_err(|e| e.to_string())?;
                        retry_after
                            .insert(head.delivery.stream_seq, Instant::now() + QUEUE_RETRY_DELAY);
                    }
                }
            }
        }
        if !progressed {
            return Ok(retry_after
                .values()
                .copied()
                .chain(held.then(|| Instant::now() + QUEUE_RETRY_DELAY))
                .min());
        }
    }
}

#[cfg(test)]
mod tests;
