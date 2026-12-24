//! Module events carry body identities and digests on the bus, not bodies.
//! Fetch content through the publisher's core-only events_get query and verify
//! it before any domain consumer may apply it.
use async_trait::async_trait;
use cortexkit_bus_naming::{AccountNames, TokenKind};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EventBody {
    pub body: String,
    pub digest: String,
    pub event_key: String,
    pub event_name: String,
    pub published_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventsGetRequest {
    pub event_key: String,
    pub event_name: String,
}

#[derive(Debug, Clone)]
pub struct Notice {
    pub module_id: String,
    pub event_name: String,
    pub version: u32,
    pub event_key: String,
    pub digest: String,
    pub headers: async_nats::HeaderMap,
}

impl Notice {
    pub fn header(&self, name: &str) -> Result<&str, String> {
        single_header(&self.headers, name)
    }
}

fn single_header<'a>(headers: &'a async_nats::HeaderMap, name: &str) -> Result<&'a str, String> {
    let values = headers.get_all(name).collect::<Vec<_>>();
    if values.len() != 1 || values[0].as_str().is_empty() {
        return Err(format!(
            "module event notice requires one non-empty {name} header"
        ));
    }
    Ok(values[0].as_str())
}

/// Nats-Msg-Id identifies a notice and Ck-Content-Digest binds it to published
/// content, matching core's room-event and wake publishers. Message payloads
/// are never used as fetched event bodies. A valid notice addressed to another
/// reader is ignored rather than fetched.
pub fn decode_notice(
    message: &async_nats::Message,
    module_id: &str,
    account: &AccountNames,
) -> Result<Option<Notice>, String> {
    if !message.payload.is_empty() {
        return Err("module event notice payload must be empty".into());
    }
    let subject = account
        .parse_event_subject(message.subject.as_str())
        .map_err(|error| match error.kind() {
            TokenKind::EventVersion => "module event notice has invalid version",
            _ => "module event notice has the wrong subject",
        })?;
    if subject.module != module_id {
        return Err("module event notice has the wrong subject".into());
    }
    if subject
        .reader
        .as_deref()
        .is_some_and(|reader| !prefrontal_core::is_self(&reader))
    {
        tracing::debug!(subject=%message.subject, "bus.event.other_reader_ignored");
        return Ok(None);
    }
    let headers = message
        .headers
        .clone()
        .ok_or("module event notice has no headers")?;
    let event_key = single_header(&headers, "Nats-Msg-Id")?.to_owned();
    let digest = single_header(&headers, "Ck-Content-Digest")?.to_owned();
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err("module event digest must be bare lowercase SHA-256 hex".into());
    }
    Ok(Some(Notice {
        module_id: subject.module,
        event_name: subject.event,
        version: subject.version,
        event_key,
        digest,
        headers,
    }))
}

/// Implementations authenticate as core when querying the publishing module's
/// events_get operation. The request identifies an event, not an agent or a
/// recipient whose authority could be borrowed.
#[async_trait]
pub trait BodyFetcher: Send + Sync {
    async fn events_get(
        &self,
        module_id: &str,
        request: &EventsGetRequest,
    ) -> Result<EventBody, FetchError>;
}

#[derive(Debug, Clone, PartialEq)]
pub enum FetchError {
    Refused(subc_protocol::ErrorBody),
    Unavailable(String),
}

#[derive(Debug, PartialEq)]
pub enum ReadError {
    Fetch(FetchError),
    IdentityMismatch,
    DigestMismatch {
        notice: String,
        reply: String,
        body: String,
    },
    Canonicalization(String),
    Content(String),
}
impl ReadError {
    pub fn is_name_mismatch(&self) -> bool {
        matches!(self, Self::Fetch(FetchError::Refused(error)) if error.code == "event_name_mismatch")
    }
}
impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

/// The publisher returns a digest, but echoing the notice's digest does not
/// prove that the fetched content matches. Recompute it from the canonical
/// body and require all three digests to agree before exposing that body.
pub async fn fetch_verified(
    fetcher: &dyn BodyFetcher,
    notice: &Notice,
) -> Result<EventBody, ReadError> {
    let request = EventsGetRequest {
        event_key: notice.event_key.clone(),
        event_name: notice.event_name.clone(),
    };
    let reply = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fetcher.events_get(&notice.module_id, &request),
    )
    .await
    .map_err(|_| ReadError::Fetch(FetchError::Unavailable("events_get timed out".into())))?
    .map_err(ReadError::Fetch)?;
    if reply.event_key != notice.event_key || reply.event_name != notice.event_name {
        return Err(ReadError::IdentityMismatch);
    }
    let body: serde_json::Value =
        serde_json::from_str(&reply.body).map_err(|error| ReadError::Content(error.to_string()))?;
    let canonical = prefrontal_core_store::bus_outbox::canonical_body_bytes(&body)
        .map_err(|error| ReadError::Canonicalization(error.to_string()))?;
    if canonical != reply.body.as_bytes() {
        return Err(ReadError::Content(
            "event body is not exact canonical JSON".into(),
        ));
    }
    let body_digest = prefrontal_core_store::bus_outbox::canonical_body_digest(&body)
        .map_err(|error| ReadError::Canonicalization(error.to_string()))?;
    if reply.digest != notice.digest || body_digest != notice.digest {
        return Err(ReadError::DigestMismatch {
            notice: notice.digest.clone(),
            reply: reply.digest,
            body: body_digest,
        });
    }
    Ok(reply)
}

/// Reuse the room-event body's lookup budget and backoff. When fetching still
/// fails after this budget, consumers rebuild from the publisher's current
/// state instead of trusting a missing or mismatched event body.
pub const FETCH_ATTEMPT_LIMIT: u64 = super::delivery_retry::BODY_ABSENT_DELIVERY_LIMIT;
pub fn retry_delay(attempt: u64) -> std::time::Duration {
    super::delivery_retry::backoff(attempt)
}

#[cfg(test)]
mod tests;
