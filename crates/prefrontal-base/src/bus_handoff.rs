use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use crate::bus::{
    event_cursor::NatsEventCursor, event_readers::EventCursor, subject_filter::SubjectFilter,
};
use cortexkit_bus_naming::ConsumerSpec;
use cortexkit_bus_trait::{BusError, BusResult};
use prefrontal_core_store::{
    change_feed::ChangeSubscription,
    fed_handoff::{
        has_file_parts, valid_box, Custody, Family, Frame, HoldReason, PortableItem, Receive,
        SendOutcome, MAX_BODY_BYTES, RETENTION_MS, SEND_PEER_V2,
    },
    AlfonsoCoreStore,
};
use tokio::time::Instant;

const NAK_DELAY: Duration = Duration::from_secs(30);
const FIRST_DELIVERIES: u64 = 10;

#[derive(PartialEq)]
enum Ingress {
    Stored(Receive),
    Unreadable,
}

fn residence_retry_delay(delivery_count: u64) -> Duration {
    let exponent = delivery_count.saturating_sub(FIRST_DELIVERIES).min(6) as u32;
    (NAK_DELAY * (1 << exponent)).min(Duration::from_secs(30 * 60))
}

pub async fn read_loop(
    context: async_nats::jetstream::Context,
    store: Arc<AlfonsoCoreStore>,
    account: String,
    spec: ConsumerSpec,
    received: Arc<AtomicBool>,
) {
    let subjects = SubjectFilter::for_consumer(&spec);
    loop {
        match NatsEventCursor::bind(context.clone(), &spec.stream, subjects.clone()).await {
            Ok(mut cursor) => loop {
                if let Err(error) = consume(
                    &store,
                    &account,
                    &mut cursor,
                    &received,
                    crate::bus::time::now_ms,
                )
                .await
                {
                    tracing::warn!(%error, "hand-off receiver could not read its durable consumer; retrying");
                    break;
                }
            },
            Err(error) => {
                tracing::warn!(%error, "hand-off receiver could not bind its durable consumer; retrying")
            }
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn consume(
    store: &AlfonsoCoreStore,
    account: &str,
    cursor: &mut impl EventCursor,
    received: &AtomicBool,
    clock: impl FnOnce() -> i64,
) -> BusResult<()> {
    let Some(message) = cursor.next().await? else {
        return Ok(());
    };
    let now = clock();
    let decision = ingest(
        store,
        account,
        &message.message.subject,
        cursor.payload().unwrap_or_default(),
        now,
    );
    let settle = async {
        match decision {
            Ok(Some(Ingress::Stored(Receive::Ack))) => {
                // A refusal may only have written the custody outbox row.
                // Wake after ingest commits, even if acknowledging the bus fails.
                received.store(true, Ordering::Release);
                cursor.ack().await
            }
            Ok(Some(reason @ (Ingress::Stored(Receive::Delay) | Ingress::Unreadable))) => {
                let msg_id = &message.message.id;
                let remaining = cursor.published_at_ms().map_or(RETENTION_MS, |at| {
                    at.saturating_add(RETENTION_MS).saturating_sub(now)
                });
                let unreadable = reason == Ingress::Unreadable;
                if unreadable && message.delivery_count == 1 {
                    tracing::warn!(%msg_id, "could not decode a local hand-off; the bus will keep it for retry");
                }
                if remaining <= 0 {
                    if unreadable {
                        return cursor.term(None).await;
                    }
                    cursor
                        .term(Some("hand-off dropped: this computer didn't learn where its agent lives within the 7-day hand-off retention"))
                        .await?;
                    tracing::warn!(%msg_id, "dropped a hand-off after 7 days: this computer never learned where its agent lives, so it could neither deliver it nor name the agent's computer; the sending computer expires its copy on the same schedule");
                } else {
                    let delay = residence_retry_delay(message.delivery_count)
                        .min(Duration::from_millis(remaining as u64));
                    cursor.nak(delay).await?;
                    if !unreadable && message.delivery_count == 1 {
                        // INFO tracing is filtered out of prefrontal's log, so write this one line directly.
                        eprintln!("[prefrontal] INFO: hand-off {msg_id} arrived before this computer knew where its agent lives; it stays on the bus and is retried, every 30 s at first and then less often");
                    }
                }
                Ok(())
            }
            Ok(None) => {
                cursor
                    .term(Some(
                        "hand-off frame is malformed or not for an agent held on this computer",
                    ))
                    .await
            }
            Err(error) => {
                tracing::warn!(%error, "storing a received hand-off failed; the bus will redeliver it");
                cursor.nak(NAK_DELAY).await
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), settle)
        .await
        .map_err(|_| BusError::unavailable("settling a received hand-off timed out"))?
}

fn ingest(
    store: &AlfonsoCoreStore,
    account: &str,
    subject: &str,
    payload: &[u8],
    now: i64,
) -> Result<Option<Ingress>, prefrontal_core_store::CoreStoreError> {
    if payload.len() > MAX_BODY_BYTES {
        return Ok(None);
    }
    let pieces = subject.split('.').collect::<Vec<_>>();
    match pieces.as_slice() {
        ["ck", acct, "peer", "fed", origin, "custody"] if *acct == account && valid_box(origin) => {
            let Ok(answer) = serde_json::from_slice::<Custody>(payload) else {
                return Ok(None);
            };
            if answer.v != 1 || !valid_delivery_id(&answer.delivery_id) {
                return Ok(None);
            }
            store.fed_custody(account, origin, &answer, now)?;
            Ok(Some(Ingress::Stored(Receive::Ack)))
        }
        ["ck", acct, family, "fed", origin, agent, "handoff"]
            if *acct == account
                && matches!(*family, "peer" | "wake")
                && valid_box(origin)
                && crate::bus::tokens::validate_agent(agent).is_ok() =>
        {
            let frame = match serde_json::from_slice::<Frame>(payload) {
                Ok(frame) if matches!(frame.v, 1 | 2) => frame,
                _ => {
                    let local = store
                        .entorhinal_residence(agent)?
                        .is_some_and(|claim| claim.status == "held_here");
                    return Ok(local.then_some(Ingress::Unreadable));
                }
            };
            if !frame.valid_payload()
                || !valid_delivery_id(&frame.delivery_id)
                || frame.gen < 1
                || frame.agent_id != *agent
                || frame.family.as_str() != *family
            {
                return Ok(None);
            }
            store
                .fed_receive(account, origin, &frame, now)
                .map(|result| Some(Ingress::Stored(result)))
        }
        _ => Ok(None),
    }
}

fn valid_delivery_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

use crate::inbox::{
    family_a::CoreTemplates,
    render::{render_body, RenderMode},
};

const MIN_PASS_INTERVAL: Duration = Duration::from_secs(1);
// The backstop catches elapsed deadlines that cannot emit a store change:
// seven-day custody expiry and items with a future deliver_after_ms.
const PASS_BACKSTOP: Duration = Duration::from_secs(10);
/// How long this computer has to be online before a hand-off may expire: the other
/// computer's answer can still wait in the stream after a time offline.
const EXPIRY_GRACE: Duration = Duration::from_secs(10 * 60);

pub struct PassSchedule {
    changes: ChangeSubscription,
    received: Arc<AtomicBool>,
    last_pass: Option<Instant>,
    online_since: Instant,
    after: i64,
}

impl PassSchedule {
    /// `online_since` is when the connection was last made after a failure, not after a
    /// planned reconnect: those come at least as often as the grace is long.
    pub fn new(store: &AlfonsoCoreStore, online_since: Instant) -> Self {
        Self {
            changes: store.change_feed().subscribe(Some(&[
                "inbox_item",
                "entorhinal_residence",
                "fed_handoff",
                "fed_supervisor_route",
                "ask_requests",
            ])),
            received: Arc::default(),
            last_pass: None,
            online_since,
            after: 0,
        }
    }

    pub fn received_signal(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.received)
    }

    pub fn expiry_allowed(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.online_since) >= EXPIRY_GRACE
    }

    pub fn due(&mut self, now: Instant) -> Option<i64> {
        let elapsed = self.last_pass.map(|last| now - last);
        if elapsed.is_some_and(|elapsed| elapsed < MIN_PASS_INTERVAL) {
            return None;
        }
        // Finish paging before taking a wake. A concurrent commit may have
        // changed a row behind the cursor, so it needs a fresh scan afterwards.
        if self.after == 0 {
            let changed = self.changes.take().is_some();
            let received = self.received.swap(false, Ordering::AcqRel);
            if !changed && !received && elapsed.is_some_and(|elapsed| elapsed < PASS_BACKSTOP) {
                return None;
            }
        }
        self.last_pass = Some(now);
        Some(self.after)
    }

    pub fn completed(&mut self, after: i64) {
        self.after = after;
    }
}

pub fn pass(
    store: Arc<AlfonsoCoreStore>,
    account: &str,
    after: i64,
    now: i64,
) -> Result<i64, String> {
    connected_pass(store, account, after, now, true)
}

pub fn connected_pass(
    store: Arc<AlfonsoCoreStore>,
    account: &str,
    after: i64,
    now: i64,
    expire: bool,
) -> Result<i64, String> {
    run_pass(store, account, after, now, SEND_PEER_V2, expire)
}

#[cfg(test)]
fn pass_with_peer_v2(
    store: Arc<AlfonsoCoreStore>,
    account: &str,
    after: i64,
    now: i64,
    send_peer_v2: bool,
) -> Result<i64, String> {
    run_pass(store, account, after, now, send_peer_v2, true)
}

fn run_pass(
    store: Arc<AlfonsoCoreStore>,
    account: &str,
    after: i64,
    now: i64,
    send_peer_v2: bool,
    expire: bool,
) -> Result<i64, String> {
    store
        .fed_reconcile(account, now, expire)
        .map_err(|e| e.to_string())?;
    let candidates = store
        .fed_candidates(after, now)
        .map_err(|e| e.to_string())?;
    let next = if candidates.len() == 64 {
        candidates.last().map_or(0, |c| c.item.insert_seq)
    } else {
        0
    };
    let catalog = CoreTemplates::new(Arc::clone(&store));
    for candidate in candidates {
        if !valid_box(&candidate.dest_box)
            || account.strip_prefix("box_") == Some(candidate.dest_box.as_str())
            || crate::bus::tokens::validate_agent(&candidate.agent_id).is_err()
        {
            continue;
        }
        let (family, sender, text, peer_messages) = if candidate.item.family == "peer_message" {
            let Some(peer) = store
                .fed_peer_projection(&candidate.item, send_peer_v2)
                .map_err(|e| e.to_string())?
            else {
                continue;
            };
            if peer.has_files {
                store
                    .fed_hold_item(&candidate, HoldReason::Files, Some(&peer.sender), now)
                    .map_err(|e| e.to_string())?;
                continue;
            }
            (
                Family::Peer,
                Some(peer.sender),
                peer.text,
                peer.peer_messages,
            )
        } else {
            if has_file_parts(&candidate.item.source) {
                store
                    .fed_hold_item(&candidate, HoldReason::Files, None, now)
                    .map_err(|e| e.to_string())?;
                continue;
            }
            let text = match render_body(&candidate.item, None, RenderMode::Idle, &catalog) {
                Ok(text) => text,
                Err(error) => {
                    tracing::warn!(item_id=%candidate.item.item_id, ?error, "rendering an item for another computer failed; it stays queued here");
                    continue;
                }
            };
            (Family::Wake, None, text, None)
        };
        let sent = if let Some(messages) = peer_messages {
            store.fed_send_peer_v2(account, &candidate, messages, now)
        } else {
            let item = PortableItem {
                kind: candidate.item.family.clone(),
                attention: candidate.item.notice.attention,
                title: None,
                text,
                created_at_ms: candidate.item.created_at_ms,
            };
            store.fed_send(account, &candidate, family, sender.clone(), item, now)
        };
        match sent {
            Ok(SendOutcome::TooLarge) => {
                store
                    .fed_hold_item(&candidate, HoldReason::TooLarge, sender.as_ref(), now)
                    .map_err(|e| e.to_string())?;
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(item_id=%candidate.item.item_id, ?error, "queuing a hand-off to another computer failed; the next pass retries")
            }
        }
    }
    Ok(next)
}

#[cfg(test)]
mod tests;
