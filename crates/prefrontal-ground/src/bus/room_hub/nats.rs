use super::*;
use async_nats::jetstream::{
    consumer::{push, AckPolicy, Consumer, DeliverPolicy},
    context::PublishErrorKind,
    stream::{DirectGetErrorKind, Stream},
    AckKind,
};
use cortexkit_bus_naming::federation::{HUB_DOMAIN, HUB_ROOMS_STREAM, HUB_ROOMS_SUBJECT};
use futures_util::StreamExt;
use prefrontal_core_store::room_hub::RoomHubPass;

mod repair;

#[derive(Clone)]
pub struct NatsRoomHub {
    context: async_nats::jetstream::Context,
    stream: Stream,
}

impl NatsRoomHub {
    pub async fn connect(client: async_nats::Client) -> Result<Self, String> {
        let context = async_nats::jetstream::with_domain(client, HUB_DOMAIN);
        let stream = context
            .get_stream(HUB_ROOMS_STREAM)
            .await
            .map_err(|e| e.to_string())?;
        Ok(Self { context, stream })
    }

    async fn stream_head(&self) -> Result<u64, String> {
        self.stream
            .get_info()
            .await
            .map(|info| info.state.last_sequence)
            .map_err(|e| e.to_string())
    }

    async fn consumer(
        &self,
        box_id: &str,
        deliver: &str,
        checkpoint: u64,
    ) -> Result<Consumer<push::Config>, String> {
        let name = format!("rooms_{box_id}");
        let open = || {
            self.subject_consumer(
                &name,
                deliver,
                checkpoint,
                HUB_ROOMS_SUBJECT,
                Duration::ZERO,
            )
        };
        let consumer = open().await?;
        // An existing consumer goes on after the last message it saw confirmed.
        // A store restored from a backup, or one that lost its last commits,
        // lacks some of those, and the hub wouldn't send them again. Messages
        // the stream no longer holds are no reason to start over: a new
        // consumer couldn't read them either.
        let confirmed = consumer.cached_info().ack_floor.stream_sequence;
        let dropped = self
            .stream
            .cached_info()
            .state
            .first_sequence
            .saturating_sub(1);
        if confirmed <= checkpoint.max(dropped) {
            return Ok(consumer);
        }
        tracing::warn!(
            confirmed,
            checkpoint,
            "shared rooms: this computer's store is behind what it confirmed to the hub; reading the missing messages again"
        );
        repair::remove(self, &name).await?;
        open().await
    }

    async fn subject_consumer(
        &self,
        durable: &str,
        deliver: &str,
        checkpoint: u64,
        subject: &str,
        inactive_threshold: Duration,
    ) -> Result<Consumer<push::Config>, String> {
        let config = push::Config {
            name: Some(durable.to_owned()),
            durable_name: Some(durable.to_owned()),
            deliver_subject: deliver.to_owned(),
            deliver_policy: if checkpoint == 0 {
                DeliverPolicy::All
            } else {
                DeliverPolicy::ByStartSequence {
                    start_sequence: checkpoint.saturating_add(1),
                }
            },
            ack_policy: AckPolicy::Explicit,
            ack_wait: Duration::from_secs(60),
            max_ack_pending: 1,
            max_deliver: -1,
            filter_subject: subject.to_owned(),
            inactive_threshold,
            idle_heartbeat: Duration::from_secs(5),
            flow_control: true,
            ..Default::default()
        };
        let consumer = self
            .stream
            .get_or_create_consumer(durable, config)
            .await
            .map_err(|e| e.to_string())?;
        let bound = &consumer.cached_info().config;
        if bound.max_ack_pending != 1
            || bound.ack_policy != AckPolicy::Explicit
            || bound.deliver_subject.as_deref() != Some(deliver)
            || bound.filter_subject != subject
            || bound.max_deliver != -1
        {
            return Err("hub room durable configuration mismatch".into());
        }
        Ok(consumer)
    }
}

#[async_trait]
impl RoomHubPublish for NatsRoomHub {
    async fn subject_head(
        &self,
        subject: &str,
        first: bool,
    ) -> Result<Option<HubSubjectHead>, String> {
        let raw = if first {
            self.stream.direct_get_first_for_subject(subject).await
        } else {
            self.stream.direct_get_last_for_subject(subject).await
        };
        match raw {
            Ok(raw) => Ok(Some(HubSubjectHead {
                stream_seq: raw.sequence,
                message_id: raw
                    .headers
                    .get("Nats-Msg-Id")
                    .map(|id| id.as_str().to_owned()),
            })),
            Err(error) if error.kind() == DirectGetErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.to_string()),
        }
    }

    async fn publish(
        &self,
        subject: &str,
        id: &str,
        prev: u64,
        wire: Vec<u8>,
    ) -> Result<HubPublishAck, String> {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("Nats-Msg-Id", id);
        headers.insert("Nats-Expected-Last-Subject-Sequence", prev.to_string());
        headers.insert("Nats-Expected-Stream", HUB_ROOMS_STREAM);
        let ack = self
            .context
            .publish_with_headers(subject.to_owned(), headers, wire.into())
            .await
            .map_err(|e| e.to_string())?
            .await;
        match ack {
            Ok(ack) => Ok(HubPublishAck::Stored(ack.sequence)),
            Err(error) if error.kind() == PublishErrorKind::WrongLastSequence => {
                Ok(HubPublishAck::Conflict)
            }
            Err(error) => Err(error.to_string()),
        }
    }
}

#[async_trait]
impl RoomHubLookup for NatsRoomHub {
    async fn find_messages(
        &self,
        subject: &str,
        after: u64,
        ids: &HashSet<String>,
    ) -> Result<HashMap<String, u64>, String> {
        // Direct gets are the reads the module's grant already allows for
        // the subject head. Each returns the subject's next message at or
        // after the requested sequence.
        let mut found = HashMap::new();
        let mut next = after.saturating_add(1);
        while found.len() < ids.len() {
            let message = match self
                .stream
                .direct_get_next_for_subject(subject, Some(next))
                .await
            {
                Ok(message) => message,
                Err(error) if error.kind() == DirectGetErrorKind::NotFound => break,
                Err(error) => return Err(error.to_string()),
            };
            if message.sequence < next {
                return Err("hub returned a message before the requested sequence".into());
            }
            if let Some(id) = message.headers.get("Nats-Msg-Id").map(|id| id.as_str()) {
                if ids.contains(id) {
                    found.insert(id.to_owned(), message.sequence);
                }
            }
            next = message.sequence.saturating_add(1);
        }
        Ok(found)
    }
}

pub async fn run_consumer(
    store: &AlfonsoCoreStore,
    hub: &NatsRoomHub,
    vault: &impl RoomHubSeal,
    box_id: &str,
    deliver: &str,
    service: &dyn crate::entorhinal_session_service::SessionService,
    ready: impl FnOnce(),
) -> Result<(), String> {
    wakes::start(store, hub.stream_head()).await?;
    tokio::select! {
        result = run_inbox(store, hub, vault, box_id, deliver, ready) => result,
        result = repair::run(store, hub, vault, box_id, deliver) => result,
        result = wakes::run(store, service, || hub.stream_head()) => result,
    }
}

async fn run_inbox(
    store: &AlfonsoCoreStore,
    hub: &NatsRoomHub,
    vault: &impl RoomHubSeal,
    box_id: &str,
    deliver: &str,
    ready: impl FnOnce(),
) -> Result<(), String> {
    let codec = RoomHubCodec::default();
    let consumer = hub
        .consumer(
            box_id,
            deliver,
            store.hub_room_checkpoint().map_err(|e| e.to_string())?,
        )
        .await?;
    let mut messages = consumer.messages().await.map_err(|e| e.to_string())?;
    store
        .hub_room_repair_pending_seats(super::super::time::now_ms())
        .map_err(|e| e.to_string())?;
    ready();
    let mut retry_after = HashMap::new();
    let changes = RoomHubChanges::new(store, RoomHubPass::InboxRetry);
    let mut next_retry = Instant::now();
    loop {
        tokio::select! {
            _ = changes.wait_until(next_retry) => {
                next_retry = retry_room_queues(store, vault, &codec, &mut retry_after).await?
                    .unwrap_or_else(|| Instant::now() + RoomHubChanges::BACKSTOP);
                store.hub_room_repair_pending_seats(super::super::time::now_ms()).map_err(|e| e.to_string())?;
            }
            message = messages.next() => {
                let message = message.ok_or("hub room consumer closed")?.map_err(|e| e.to_string())?;
                let delivery = delivery(&message)?;
                let outcome = receive_room_delivery(store, vault, &codec, &delivery, super::super::time::now_ms()).await?;
                if outcome == HubIntake::RetryHistory {
                    retry_history(&message).await?;
                    continue;
                }
                if message.info().map_err(|e| e.to_string())?.pending == 0 {
                    store.hub_room_repair_pending_seats(super::super::time::now_ms()).map_err(|e| e.to_string())?;
                }
                if outcome == HubIntake::Held && store.hub_room_queue_is_stuck(delivery.stream_seq).map_err(|e| e.to_string())? {
                    let deadline = Instant::now() + QUEUE_RETRY_DELAY;
                    retry_after.insert(delivery.stream_seq, deadline);
                    next_retry = next_retry.min(deadline);
                }
                // On ack failure, leave the durable consumer's message unsettled. A redelivery at
                // or below the committed checkpoint cannot repeat any effect.
                message.double_ack().await.map_err(|e| e.to_string())?;
            }
        }
    }
}

async fn retry_history(message: &async_nats::jetstream::Message) -> Result<(), String> {
    // Both consumers permit just one unsettled message. A delayed redelivery
    // retries the same position instead of advancing past the contended post.
    message
        .ack_with(AckKind::Nak(Some(Duration::from_millis(25))))
        .await
        .map_err(|error| error.to_string())
}

fn delivery(message: &async_nats::jetstream::Message) -> Result<HubRoomDelivery, String> {
    Ok(HubRoomDelivery {
        stream_seq: message.info().map_err(|e| e.to_string())?.stream_sequence,
        subject: message.subject.to_string(),
        wire: message.payload.to_vec(),
    })
}

pub async fn run_publisher(
    store: &AlfonsoCoreStore,
    hub: &impl RoomHubPublish,
    vault: &impl RoomHubSeal,
) -> Result<(), String> {
    run_publisher_reporting(store, hub, vault, || {}).await
}

/// Report successful passes, not just socket connects: a connected publisher
/// still cannot deliver if the vault refuses to seal its first queued post.
pub async fn run_publisher_reporting(
    store: &AlfonsoCoreStore,
    hub: &impl RoomHubPublish,
    vault: &impl RoomHubSeal,
    ready: impl Fn(),
) -> Result<(), String> {
    let codec = RoomHubCodec::default();
    let changes = RoomHubChanges::new(store, RoomHubPass::Publisher);
    loop {
        changes.begin_pass();
        let pass_started = Instant::now();
        let now = super::super::time::now_ms();
        if publish_room_head(store, hub, vault, &codec, now).await?
            || super::room_reseed_tick(store, hub, now).await?
        {
            ready();
            continue;
        }
        let (staged, next_deadline) = store
            .hub_room_stage_deadlines_and_next(now)
            .map_err(|e| e.to_string())?;
        ready();
        if staged != 0 {
            continue;
        }
        let wake_at = match next_deadline {
            Some(at) if at < now => Instant::now() + Duration::from_millis(250),
            // Room deadlines expire strictly after the stored timestamp.
            Some(at) => {
                let delay = Duration::from_millis(at.saturating_sub(now).saturating_add(1) as u64);
                pass_started + delay.min(RoomHubChanges::BACKSTOP)
            }
            None => pass_started + RoomHubChanges::BACKSTOP,
        };
        changes.wait_until(wake_at).await;
    }
}
