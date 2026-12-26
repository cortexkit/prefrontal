use async_trait::async_trait;
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::{BusResult, Message, StreamCursor, StreamDelivery};
use prefrontal_core_store::catalog_flow::CopyChanged;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

pub const READ_BOUND: Duration = Duration::from_secs(10);
pub const RETRY_DELAY: Duration = Duration::from_secs(30);
pub const FLOW_COPY_CHANGED: &str = "flow_copy_changed";
pub const FLOW_OWNER_CARDS: &str = "flow_owner_cards";
pub const PLUGIN_ACCESS_CHANGED: &str = "plugin_access_changed";
pub const PLUGIN_SKILLS_CHANGED: &str = "plugin_skills_changed";
const MAX_ATTEMPTS: u64 = 3;
/// How long a message about an agent's automations is tried again.
const OWNER_CARDS_RETRY_MS: i64 = 24 * 60 * 60 * 1000;
const LOG_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadFailure {
    Permanent,
    Retry(String),
    Skipped(&'static str),
}

mod hints;
pub use hints::{bounded, Hint, Hints};
mod plugin_access;
pub use plugin_access::{
    PluginAccessCause, PluginAccessChange, PluginAccessRequest, PluginAccessState,
};

#[derive(Default)]
pub struct DeliveryFailures {
    counts: Mutex<BTreeMap<(String, &'static str), (u64, Option<Instant>)>>,
}

impl DeliveryFailures {
    fn record(&self, reader: &str, action: &'static str, subject: &str, reason: &str) {
        let mut counts = self.counts.lock().unwrap();
        let (count, last_log) = counts.entry((reader.to_owned(), action)).or_default();
        *count += 1;
        let now = Instant::now();
        if last_log.is_none_or(|last| now.duration_since(last) >= LOG_INTERVAL) {
            *last_log = Some(now);
            tracing::warn!(
                reader,
                action,
                subject,
                reason,
                count = *count,
                "event reader couldn't handle an event: action says whether it was skipped, retried later (nak) or dropped after its retries (terminated); the reader's backstop poll covers dropped ones; count is cumulative since start"
            );
        }
    }

    pub async fn retry_or_term<C: StreamCursor>(
        &self,
        cursor: &mut C,
        delivery: &StreamDelivery,
        reader: &'static str,
        delay: Duration,
        reason: &str,
    ) -> BusResult<()> {
        // A delayed NAK still owns a slot in MaxAckPending. Give up after two
        // retries so unavailable readers cannot starve the shared durable.
        let retry = (delivery.delivery_count < MAX_ATTEMPTS).then_some(delay);
        self.settle(cursor, delivery, reader, retry, reason).await
    }

    /// Nak with the delay in `retry`, or end the event if there is none.
    async fn settle<C: StreamCursor>(
        &self,
        cursor: &mut C,
        delivery: &StreamDelivery,
        reader: &'static str,
        retry: Option<Duration>,
        reason: &str,
    ) -> BusResult<()> {
        let Some(delay) = retry else {
            cursor.term(Some("event_retry_limit")).await?;
            self.record(reader, "terminated", &delivery.message.subject, reason);
            return Ok(());
        };
        cursor.nak(delay).await?;
        self.record(reader, "nak", &delivery.message.subject, reason);
        Ok(())
    }
}

/// When a message about an agent's automations is tried again, or `None` once it is too
/// old. It waits for the agent's move to end, which can take much longer than the other
/// events' two retries. Automations sends it only once and nothing polls for it, so giving
/// up loses it. A few of them can't fill the consumer's 1,000 open deliveries.
fn owner_cards_retry(attempts: u64, published_at_ms: Option<i64>, now_ms: i64) -> Option<Duration> {
    let old = published_at_ms
        .is_none_or(|published| now_ms.saturating_sub(published) >= OWNER_CARDS_RETRY_MS);
    // One that was sent while this program was stopped gets its first retries all the same.
    if old && attempts >= MAX_ATTEMPTS {
        return None;
    }
    let seconds = match attempts {
        0 | 1 => 30,
        2 => 60,
        3 => 2 * 60,
        4 => 5 * 60,
        _ => 10 * 60,
    };
    Some(Duration::from_secs(seconds))
}

#[async_trait]
pub trait EventReader: Send + Sync {
    /// Only note that the provider has something new: see [`Hints`].
    async fn late_result_ready(&self, provider: &str) -> Result<(), ReadFailure>;
    async fn catalog_changed(&self) -> Result<(), ReadFailure>;
    async fn flow_owner_notice(&self, params: Value) -> Result<(), ReadFailure>;
    async fn flow_owner_cards(&self, _params: Value) -> Result<(), ReadFailure> {
        Err(ReadFailure::Permanent)
    }
    async fn flow_version_changed(
        &self,
        _message: &Message,
        _payload: Option<&[u8]>,
    ) -> Result<(), ReadFailure> {
        Ok(())
    }
    async fn flow_copy_changed(&self, _event: CopyChanged) -> Result<(), ReadFailure> {
        Ok(())
    }
    async fn plugin_access_changed(&self, _event: PluginAccessChange) -> Result<(), ReadFailure> {
        Err(ReadFailure::Permanent)
    }
    async fn plugin_skills_changed(&self, _payload: &[u8]) -> Result<(), ReadFailure> {
        Err(ReadFailure::Permanent)
    }
    /// Only note that a card was settled: see [`Hints`].
    async fn card_settled(&self) -> Result<(), ReadFailure>;
}

// Successful wakes replace each provider's five-second late-result poll with a
// five-minute backstop, and the thirty-second consent pass with ten minutes.
#[derive(Default)]
pub struct EventCadence {
    handled: Mutex<BTreeMap<String, Instant>>,
    failures: DeliveryFailures,
    /// Providers with late results to pull.
    pub late_results: Hints,
    /// The feed of settled consent cards.
    pub settled_cards: Hints,
}

impl EventCadence {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("bus.event_cadence", &self.handled);
    }
}

impl EventCadence {
    pub fn handled(&self, key: &str) {
        self.handled
            .lock()
            .unwrap()
            .insert(key.into(), Instant::now());
    }

    pub fn has_handled(&self, key: &str) -> bool {
        self.handled.lock().unwrap().contains_key(key)
    }

    /// Check eligibility before a fallible lookup without advancing the clock.
    pub fn backstop_due(&self, key: &str, backstop: Duration) -> bool {
        self.handled
            .lock()
            .unwrap()
            .get(key)
            .is_none_or(|last| last.elapsed() >= backstop)
    }

    pub fn poll_due(&self, key: &str, backstop: Duration) -> bool {
        let mut handled = self.handled.lock().unwrap();
        let Some(last) = handled.get_mut(key) else {
            return true;
        };
        if last.elapsed() < backstop {
            return false;
        }
        *last = Instant::now();
        true
    }
}

pub struct Readers {
    pub handler: Arc<dyn EventReader>,
    pub cadence: Arc<EventCadence>,
}

// NatsEventCursor exposes the original delivery for readers that verify a body.
// A subject-only reader such as late_result_ready does not need it.
pub trait EventCursor: StreamCursor {
    fn payload(&self) -> Option<&[u8]> {
        None
    }

    /// Read from the original header set; flattened metadata cannot prove uniqueness.
    fn single_header(&self, _name: &str) -> Option<&str> {
        None
    }

    fn published_at_ms(&self) -> Option<i64> {
        None
    }
}

pub async fn consume<C: EventCursor>(
    cursor: &mut C,
    delivery: &StreamDelivery,
    account: &AccountNames,
    readers: &Readers,
) -> Option<BusResult<()>> {
    let message = &delivery.message;
    let subject = account.parse_event_subject(&message.subject).ok()?;
    if subject.version != 1
        || subject
            .reader
            .as_deref()
            .is_some_and(|r| !prefrontal_core::is_self(&r))
    {
        return None;
    }
    let key = match (subject.module.as_str(), subject.event.as_str()) {
        ("aft", "late_result_ready") => "aft",
        ("basal", "late_result_ready") => "basal",
        ("cerebellum", "late_result_ready") => "cerebellum",
        // A change of trust is only a hint to read the trust file again. The
        // refresh does that before it asks Fusiform for anything.
        ("fusiform", "catalog_changed" | "catalog_trust") => "catalog",
        ("basal", "flow_owner_notice") => "owner_notice",
        ("basal", FLOW_OWNER_CARDS) if subject.reader.is_none() => FLOW_OWNER_CARDS,
        ("basal", crate::flow_approvals::VERSION_EVENT) => "flow_version_changed",
        ("basal", FLOW_COPY_CHANGED) if subject.reader.is_none() => FLOW_COPY_CHANGED,
        ("plexus", event @ (PLUGIN_ACCESS_CHANGED | PLUGIN_SKILLS_CHANGED))
            if subject.reader.is_none()
                && account.event_subject("plexus", event, 1).as_deref().ok()
                    == Some(message.subject.as_str()) =>
        {
            if event == PLUGIN_ACCESS_CHANGED {
                PLUGIN_ACCESS_CHANGED
            } else {
                PLUGIN_SKILLS_CHANGED
            }
        }
        ("cingulate", "card_settled") => "consent",
        _ => return None,
    };
    let read = async {
        match key {
            "catalog" => readers.handler.catalog_changed().await,
            "consent" => readers.handler.card_settled().await,
            "owner_notice" => {
                let params = inline_event_params(message, cursor.payload())?;
                readers.handler.flow_owner_notice(params).await
            }
            FLOW_OWNER_CARDS => {
                let params = inline_event_params(message, cursor.payload())?;
                readers.handler.flow_owner_cards(params).await
            }
            "flow_version_changed" => {
                readers
                    .handler
                    .flow_version_changed(message, cursor.payload())
                    .await
            }
            FLOW_COPY_CHANGED => {
                let body = inline_event_params(message, cursor.payload())?;
                let event: CopyChanged =
                    serde_json::from_value(body).map_err(|_| ReadFailure::Permanent)?;
                if event.agent_id.is_empty()
                    || event.package.is_empty()
                    || event.flow_id.is_empty()
                    || i64::try_from(event.seq).is_err()
                {
                    return Err(ReadFailure::Permanent);
                }
                readers.handler.flow_copy_changed(event).await
            }
            PLUGIN_ACCESS_CHANGED => {
                let event = plugin_access::read(cursor)?;
                readers.handler.plugin_access_changed(event).await
            }
            PLUGIN_SKILLS_CHANGED => {
                // This hint invalidates the inventory, never grants access or wakes a chat.
                let payload = cursor.payload().ok_or(ReadFailure::Permanent)?;
                let digest = cursor
                    .single_header("Ck-Content-Digest")
                    .ok_or(ReadFailure::Permanent)?;
                if payload.len() > 4096
                    || digest != cortexkit_bus_trait::ContentDigest::of_bytes(payload).to_string()
                {
                    return Err(ReadFailure::Permanent);
                }
                readers.handler.plugin_skills_changed(payload).await
            }
            provider => readers.handler.late_result_ready(provider).await,
        }
    };
    Some(match bounded(read).await {
        Ok(()) => {
            // These were only noted. The loop that reads them says when it has.
            if !matches!(key, "aft" | "basal" | "cerebellum" | "consent") {
                readers.cadence.handled(key);
            }
            cursor.ack().await
        }
        Err(ReadFailure::Permanent) => {
            tracing::warn!(subject = %message.subject, "event reader refused the message; terminated, not retried");
            cursor
                .term(Some("refused by prefrontal's event reader"))
                .await
        }
        Err(ReadFailure::Skipped(reason)) => cursor.ack().await.map(|()| {
            readers
                .cadence
                .failures
                .record(key, "skipped", &message.subject, reason);
        }),
        Err(ReadFailure::Retry(reason)) if key == FLOW_OWNER_CARDS => {
            let retry = owner_cards_retry(
                delivery.delivery_count,
                cursor.published_at_ms(),
                crate::clock::now_ms(),
            );
            readers
                .cadence
                .failures
                .settle(cursor, delivery, key, retry, &reason)
                .await
        }
        Err(ReadFailure::Retry(reason)) => {
            readers
                .cadence
                .failures
                .retry_or_term(cursor, delivery, key, RETRY_DELAY, &reason)
                .await
        }
    })
}

fn inline_event_params(message: &Message, payload: Option<&[u8]>) -> Result<Value, ReadFailure> {
    verified_inline_params(
        payload,
        message.headers.get("Ck-Content-Digest").map(String::as_str),
    )
}

fn verified_inline_params(
    payload: Option<&[u8]>,
    digest: Option<&str>,
) -> Result<Value, ReadFailure> {
    let bad = |_| ReadFailure::Permanent;
    let payload = payload.ok_or(ReadFailure::Permanent)?;
    if payload.len() > 4096 {
        return Err(ReadFailure::Permanent);
    }
    let digest = digest.ok_or(ReadFailure::Permanent)?;
    if digest != cortexkit_bus_trait::ContentDigest::of_bytes(payload).to_string() {
        return Err(ReadFailure::Permanent);
    }
    let params: Value = serde_json::from_slice(payload).map_err(bad)?;
    let canonical = prefrontal_core_store::bus_outbox::canonical_body_bytes(&params)
        .map_err(|_| ReadFailure::Permanent)?;
    if canonical != payload {
        return Err(ReadFailure::Permanent);
    }
    Ok(params)
}

#[cfg(test)]
mod tests;
