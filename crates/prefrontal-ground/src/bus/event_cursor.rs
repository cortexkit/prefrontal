use super::{event_readers::EventCursor, subject_filter::SubjectFilter};
use async_nats::jetstream::{
    consumer::{pull, Consumer},
    message::AckKind,
};
use async_trait::async_trait;
use cortexkit_bus_naming::{event_consumer_specs, AccountNames};
use cortexkit_bus_trait::{
    BusError, BusResult, ContentDigest, Message, StreamCursor, StreamDelivery,
};
use futures_util::StreamExt;
use std::time::Duration;

// Unlike the shared metadata-only cursor, this adapter keeps the current
// delivery's bytes until settlement so readers can verify notice bodies.
pub struct NatsEventCursor {
    consumer: Consumer<pull::Config>,
    subjects: SubjectFilter,
    in_flight: Option<async_nats::jetstream::Message>,
}

pub fn core_event_filter(account: &AccountNames) -> Result<SubjectFilter, String> {
    let durable = AccountNames::module_consumer_name(prefrontal_core::MODULE_ID)
        .map_err(|e| e.to_string())?;
    let mut spec = event_consumer_specs(account)
        .map_err(|e| e.to_string())?
        .into_iter()
        .find(|spec| spec.consumer.durable == durable)
        .ok_or_else(|| format!("EVENT filters are missing for {durable}"))?;
    // Accept these exact subjects when the broker starts delivering them.
    // NatsEventCursor::bind does not change the broker's filter.
    for (module, event) in [
        ("basal", super::event_readers::FLOW_COPY_CHANGED),
        ("basal", super::event_readers::FLOW_OWNER_CARDS),
        ("plexus", super::event_readers::PLUGIN_ACCESS_CHANGED),
        ("plexus", super::event_readers::PLUGIN_SKILLS_CHANGED),
        (
            super::run_activity::HARNESS_MODULE,
            super::run_activity::TURN_STARTED,
        ),
        (
            super::run_activity::HARNESS_MODULE,
            super::run_activity::TURN_ENDED,
        ),
    ] {
        let subject = account
            .event_subject(module, event, 1)
            .map_err(|e| e.to_string())?;
        if !spec.consumer.filter_subjects.contains(&subject) {
            spec.consumer.filter_subjects.push(subject);
        }
    }
    Ok(SubjectFilter::for_consumer(&spec.consumer))
}

impl NatsEventCursor {
    pub fn supports_flow_version_changes(&self, account: &AccountNames) -> bool {
        account
            .event_subject("basal", crate::flow_approvals::VERSION_EVENT, 1)
            .is_ok_and(|subject| {
                let config = &self.consumer.cached_info().config;
                self.subjects.contains_exact(&subject)
                    && (config.filter_subject == subject
                        || config.filter_subjects.contains(&subject))
            })
    }

    pub async fn bind(
        context: async_nats::jetstream::Context,
        stream: &str,
        subjects: SubjectFilter,
    ) -> Result<Self, String> {
        let durable = AccountNames::module_consumer_name(prefrontal_core::MODULE_ID)
            .map_err(|e| e.to_string())?;
        let consumer = tokio::time::timeout(
            Duration::from_secs(2),
            context.get_consumer_from_stream::<pull::Config, _, _>(durable, stream),
        )
        .await
        .map_err(|_| "the event stream's consumer didn't answer within 2 s".to_owned())?
        .map_err(|e| e.to_string())?;
        Ok(Self {
            consumer,
            subjects,
            in_flight: None,
        })
    }

    async fn settle(&mut self, kind: AckKind) -> BusResult<()> {
        self.in_flight
            .as_ref()
            .ok_or_else(|| BusError::absent("no event delivery is in flight"))?
            .double_ack_with(kind)
            .await
            .map_err(|e| BusError::unavailable(e.to_string()))?;
        self.in_flight = None;
        Ok(())
    }
}

fn metadata(message: &async_nats::Message) -> Message {
    let mut headers = cortexkit_bus_trait::Headers::new();
    if let Some(raw) = &message.headers {
        for (name, values) in raw.iter() {
            let name: &str = name.as_ref();
            // Multiple digest values cannot authenticate an owner notice.
            let value = if name.eq_ignore_ascii_case("Ck-Content-Digest") && values.len() != 1 {
                String::new()
            } else {
                values
                    .last()
                    .map(|v| v.as_str().to_owned())
                    .unwrap_or_default()
            };
            let key = if name.eq_ignore_ascii_case("Ck-Content-Digest") {
                "Ck-Content-Digest"
            } else {
                name
            };
            headers.insert(key.into(), value);
        }
    }
    Message {
        subject: message.subject.to_string(),
        id: headers.remove("Nats-Msg-Id").unwrap_or_default(),
        // A wake deliberately accepts a missing or invalid digest. Owner notices
        // check the original header, not this metadata placeholder.
        digest: headers
            .get("Ck-Content-Digest")
            .and_then(|d| d.parse().ok())
            .unwrap_or_else(|| ContentDigest::of_bytes(&[])),
        headers,
    }
}

#[async_trait]
impl StreamCursor for NatsEventCursor {
    async fn next(&mut self) -> BusResult<Option<StreamDelivery>> {
        if self.in_flight.is_some() {
            return Err(BusError::unavailable(
                "the previous event delivery isn't settled yet",
            ));
        }
        let mut messages = self
            .consumer
            .fetch()
            .max_messages(1)
            .expires(Duration::from_secs(2))
            .messages()
            .await
            .map_err(|e| BusError::unavailable(e.to_string()))?;
        let Some(message) = messages.next().await else {
            return Ok(None);
        };
        let message = message.map_err(|e| BusError::unavailable(e.to_string()))?;
        if !self.subjects.accepts(message.subject.as_str()) {
            self.in_flight = Some(message);
            self.ack().await?;
            return Ok(None);
        }
        let info = message
            .info()
            .map_err(|e| BusError::unavailable(e.to_string()))?;
        let delivery = StreamDelivery {
            stream_seq: info.stream_sequence,
            delivery_count: u64::try_from(info.delivered).unwrap_or(0),
            message: metadata(&message),
        };
        self.in_flight = Some(message);
        Ok(Some(delivery))
    }
    async fn ack(&mut self) -> BusResult<()> {
        self.settle(AckKind::Ack).await
    }
    async fn nak(&mut self, delay: Duration) -> BusResult<()> {
        self.settle(AckKind::Nak(Some(delay))).await
    }
    async fn term(&mut self, _reason: Option<&str>) -> BusResult<()> {
        self.settle(AckKind::Term).await
    }
    async fn in_progress(&mut self) -> BusResult<()> {
        self.in_flight
            .as_ref()
            .ok_or_else(|| BusError::absent("no event delivery is in flight"))?
            .double_ack_with(AckKind::Progress)
            .await
            .map_err(|e| BusError::unavailable(e.to_string()))
    }
}
impl EventCursor for NatsEventCursor {
    fn payload(&self) -> Option<&[u8]> {
        self.in_flight.as_ref().map(|m| m.payload.as_ref())
    }

    fn single_header(&self, name: &str) -> Option<&str> {
        single_nats_header(self.in_flight.as_ref()?.headers.as_ref()?, name)
    }

    fn published_at_ms(&self) -> Option<i64> {
        let published = self.in_flight.as_ref()?.info().ok()?.published;
        i64::try_from(published.unix_timestamp_nanos().div_euclid(1_000_000)).ok()
    }
}

pub(super) fn single_nats_header<'a>(
    headers: &'a async_nats::HeaderMap,
    name: &str,
) -> Option<&'a str> {
    let mut values = headers
        .iter()
        .filter(|(key, _)| {
            let key: &str = (*key).as_ref();
            key.eq_ignore_ascii_case(name)
        })
        .flat_map(|(_, values)| values);
    let value = values.next()?.as_str();
    values.next().is_none().then_some(value)
}

pub struct MetadataCursor<'a, C>(pub &'a mut C);

#[async_trait]
impl<C: StreamCursor> StreamCursor for MetadataCursor<'_, C> {
    async fn next(&mut self) -> BusResult<Option<StreamDelivery>> {
        self.0.next().await
    }
    async fn ack(&mut self) -> BusResult<()> {
        self.0.ack().await
    }
    async fn nak(&mut self, delay: Duration) -> BusResult<()> {
        self.0.nak(delay).await
    }
    async fn term(&mut self, reason: Option<&str>) -> BusResult<()> {
        self.0.term(reason).await
    }
    async fn in_progress(&mut self) -> BusResult<()> {
        self.0.in_progress().await
    }
}
impl<C: StreamCursor> EventCursor for MetadataCursor<'_, C> {}
