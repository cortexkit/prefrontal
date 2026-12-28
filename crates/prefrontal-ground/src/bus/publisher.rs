//! One serial drain: retry availability failures in order, but retire poison
//! announcements so they cannot starve unrelated room and peer traffic.
use async_trait::async_trait;
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::PublishReceipt;
use prefrontal_core_store::{
    bus_outbox::{payload_family, OutboxDigest, OutboxRow},
    AlfonsoCoreStore,
};
use std::sync::Arc;

#[async_trait]
pub trait Publish: Send + Sync {
    async fn publish(&self, row: &OutboxRow, digest: &str) -> Result<PublishReceipt, String>;
}
pub struct NatsPublisher(pub async_nats::jetstream::Context);
enum PrepareError {
    Permanent {
        reason: &'static str,
        detail: String,
    },
    Retry(String),
}
impl PrepareError {
    fn address(detail: impl ToString) -> Self {
        Self::Permanent {
            reason: "outbox_invalid_address",
            detail: detail.to_string(),
        }
    }
}
pub fn kind(family: &str) -> Result<&'static str, String> {
    match family {
        "room" => Ok("room.event.committed"),
        "peer" => Ok("peer.delivery"),
        "event" => Ok("digest_delivered"),
        "board" => Ok("board_changed.v1"),
        "agent" => Ok("agent_changed.v1"),
        "flow_install" => Ok("flow_install_changed.v1"),
        "route_fact" => Ok("route_fact.v1"),
        "late_result" => Ok("late_result_ready.v1"),
        "attribution" => Ok("attribution_fact.v1"),
        "fed_handoff" => Ok("fed_handoff.v1"),
        _ => Err(format!("unknown bus family {family}")),
    }
}
#[async_trait]
impl Publish for NatsPublisher {
    async fn publish(&self, row: &OutboxRow, digest: &str) -> Result<PublishReceipt, String> {
        let headers = notice_headers(row, digest)?;
        let payload = notice_payload(row)?;
        let subject = row
            .subject
            .clone()
            .ok_or_else(|| format!("outbox row {} has no subject", row.msg_id))?;
        let ack = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            self.0
                .publish_with_headers(subject, headers, payload.into())
                .await
                .map_err(|e| e.to_string())?
                .await
                .map_err(|e| e.to_string())
        })
        .await
        .map_err(|_| "bus publish timeout".to_owned())??;
        Ok(PublishReceipt::new(ack.sequence, ack.duplicate))
    }
}
fn notice_payload(row: &OutboxRow) -> Result<Vec<u8>, String> {
    if payload_family(&row.family) {
        row.payload_json
            .as_ref()
            .map(|payload| payload.as_bytes().to_vec())
            .ok_or_else(|| {
                format!(
                    "outbox row {} of family {} has no payload_json body",
                    row.msg_id, row.family
                )
            })
    } else {
        Ok(Vec::new())
    }
}
fn notice_headers(row: &OutboxRow, digest: &str) -> Result<async_nats::HeaderMap, String> {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", row.msg_id.as_str());
    headers.insert("Ck-Content-Digest", digest);
    headers.insert("Ck-Kind", kind(&row.family)?);
    if row.family == "event" {
        let context: serde_json::Value = serde_json::from_str(
            row.context_json
                .as_deref()
                .ok_or("event announcement has no headers")?,
        )
        .map_err(|e| e.to_string())?;
        for name in ["flow_id", "agent"] {
            let value = context[name]
                .as_str()
                .filter(|value| !value.is_empty() && !value.contains(['\r', '\n']))
                .ok_or_else(|| format!("event announcement has invalid {name}"))?;
            headers.insert(name, value);
        }
    }
    Ok(headers)
}
/// The subject an unaddressed row is published on. Room rows are written before
/// core knows its bus account, so the subject is built here from the live
/// account and the room token recorded with the row, then stored with it.
fn address(
    store: &AlfonsoCoreStore,
    account: &AccountNames,
    row: &OutboxRow,
) -> Result<String, PrepareError> {
    if let Some(subject) = &row.subject {
        return Ok(subject.clone());
    }
    let subject = match row.family.as_str() {
        "room" => {
            let token = store
                .bus_subject_token("room", &row.object_key)
                .map_err(|e| PrepareError::Retry(e.to_string()))?
                .ok_or_else(|| {
                    PrepareError::address(format!("room {} has no subject token", row.object_key))
                })?;
            account.room_post(&token).map_err(PrepareError::address)?
        }
        "peer" => {
            super::tokens::validate_agent(&row.object_key).map_err(PrepareError::address)?;
            // A malformed context is durable bad data, unlike a failed token
            // lookup/write. Classify it before the store erases the error type.
            if let Some(context) = &row.context_json {
                serde_json::from_str::<serde_json::Value>(context)
                    .map_err(PrepareError::address)?;
            }
            let session = store
                .bus_peer_session_token(row.context_json.as_deref())
                .map_err(|e| PrepareError::Retry(e.to_string()))?;
            account
                .peer_delivery(&row.object_key, &session)
                .map_err(PrepareError::address)?
        }
        "event" if row.object_kind == prefrontal_core_store::digest_events::EVENT_NAME => {
            notice_headers(row, "").map_err(PrepareError::address)?;
            account
                .event_subject(
                    prefrontal_core::MODULE_ID,
                    prefrontal_core_store::digest_events::EVENT_NAME,
                    1,
                )
                .map_err(PrepareError::address)?
        }
        family if payload_family(family) => {
            let kind = kind(family).map_err(PrepareError::address)?;
            let (name, _) = kind.rsplit_once('.').ok_or_else(|| {
                PrepareError::address(format!(
                    "event kind {kind} of family {family} has no version suffix"
                ))
            })?;
            if family == "late_result" {
                account
                    .event_subject_with_reader(prefrontal_core::MODULE_ID, name, 1, "broca")
                    .map_err(PrepareError::address)?
            } else {
                account
                    .event_subject(prefrontal_core::MODULE_ID, name, 1)
                    .map_err(PrepareError::address)?
            }
        }
        family => {
            return Err(PrepareError::address(format!(
                "{family} outbox row {} has no subject",
                row.msg_id
            )))
        }
    };
    store
        .bus_address(row.outbox_seq, &subject)
        .map_err(|e| PrepareError::Retry(e.to_string()))
}

enum HeadOutcome {
    Empty,
    Quarantined,
    Retired,
    Deferred,
    Published {
        seq: i64,
        stream_seq: u64,
        family: String,
    },
}

/// Retry only new payload families independently. Legacy families retain their
/// ordered retry behaviour, including stopping a batch on an availability error.
#[derive(Default)]
pub struct FamilyRetries(std::collections::HashMap<String, (i64, i64)>);

impl FamilyRetries {
    /// Earliest retry excluded by a drain at `checked_at`, if any.
    pub fn next_deferred_after(&self, checked_at: i64) -> Option<i64> {
        self.0
            .values()
            .map(|(at, _)| *at)
            .filter(|at| *at > checked_at)
            .min()
    }

    fn deferred(&self, now: i64) -> Vec<String> {
        self.0
            .iter()
            .filter(|(_, (at, _))| *at > now)
            .map(|(family, _)| family.clone())
            .collect()
    }

    fn failed(&mut self, family: &str, now: i64) -> bool {
        if !payload_family(family) {
            return false;
        }
        let retry = self.0.entry(family.to_owned()).or_insert((0, 0));
        let delay = (retry.1 * 2).clamp(1_000, 300_000);
        *retry = (now.saturating_add(delay), delay);
        true
    }

    fn succeeded(&mut self, family: &str) {
        self.0.remove(family);
    }
}
/// Return the broker acknowledgement without stamping SQLite, so a test can simulate
/// a crash after publication but before the outbox's published marker is committed.
/// An empty or quarantined head has no broker acknowledgement.
pub async fn publish_head(
    store: Arc<AlfonsoCoreStore>,
    account: &AccountNames,
    publisher: &impl Publish,
) -> Result<Option<(i64, u64)>, String> {
    match publish_one(
        store,
        account,
        publisher,
        super::time::now_ms(),
        &mut FamilyRetries::default(),
    )
    .await?
    {
        HeadOutcome::Published {
            seq, stream_seq, ..
        } => Ok(Some((seq, stream_seq))),
        HeadOutcome::Empty
        | HeadOutcome::Quarantined
        | HeadOutcome::Retired
        | HeadOutcome::Deferred => Ok(None),
    }
}

#[cfg(debug_assertions)]
fn assert_publish_identity(store: &Arc<AlfonsoCoreStore>, row: &OutboxRow, digest: &str) {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock, Weak};
    use std::time::{Duration, Instant};

    struct Owner {
        store: Weak<AlfonsoCoreStore>,
        ids: HashMap<String, ((i64, Option<String>, String), Instant)>,
    }
    prefrontal_core::held_bytes!(Owner { ids });
    static OWNERS: OnceLock<Mutex<Vec<Owner>>> = OnceLock::new();
    let mut owners = prefrontal_core::held_memory::once("bus.publisher_ids", &OWNERS)
        .lock()
        .unwrap();
    owners.retain(|owner| owner.store.strong_count() > 0);
    let weak = Arc::downgrade(store);
    let index = owners
        .iter()
        .position(|owner| owner.store.ptr_eq(&weak))
        .unwrap_or_else(|| {
            owners.push(Owner {
                store: weak,
                ids: HashMap::new(),
            });
            owners.len() - 1
        });
    let ids = &mut owners[index].ids;
    // Independent stores in tests have independent streams. Keep each live
    // store's observed ownership for the broker's two-minute duplicate window.
    ids.retain(|_, (_, observed)| observed.elapsed() <= Duration::from_secs(120));
    let identity = (row.outbox_seq, row.subject.clone(), digest.to_owned());
    let (original, observed) = ids
        .entry(row.msg_id.clone())
        .or_insert_with(|| (identity.clone(), Instant::now()));
    let original = original.clone();
    *observed = Instant::now();
    drop(owners);
    debug_assert_eq!(
        original, identity,
        "outbox_id_collision: one broker id must name one row, subject and digest"
    );
}

async fn publish_one(
    store: Arc<AlfonsoCoreStore>,
    account: &AccountNames,
    publisher: &impl Publish,
    now: i64,
    retries: &mut FamilyRetries,
) -> Result<HeadOutcome, String> {
    let started = std::time::Instant::now();
    let read_store = store.clone();
    let account = account.clone();
    let deferred = retries.deferred(now);
    /// Why the head row was not published this time.
    enum NotReady {
        Quarantined,
        Retired,
        Retry { family: String, error: String },
    }
    let pending = tokio::task::spawn_blocking(move || {
        prefrontal_core::write_ledger::with_store_label("bus.outbox_publish", || {
            let deferred: Vec<&str> = deferred.iter().map(String::as_str).collect();
            let Some(mut row) = read_store
                .bus_pending_excluding(&deferred)
                .map_err(|e| e.to_string())?
            else {
                return Ok::<_, String>(None);
            };
            if row.family == "wake" {
                // Startup files any legacy wake in the inbox from SQLite. An
                // announcement left by an older version need not go to the hub.
                read_store
                    .bus_retire_local_wake(row.outbox_seq, now)
                    .map_err(|e| e.to_string())?;
                return Ok(Some(Err(NotReady::Retired)));
            }
            // Each preparation read can see its own committed snapshot. The
            // outbox row and its body were committed together, and token mappings are immutable.
            let prepared = address(&read_store, &account, &row).and_then(|subject| {
                row.subject = Some(subject);
                match read_store
                    .bus_publish_digest(&row)
                    .map_err(|e| PrepareError::Retry(e.to_string()))?
                {
                    OutboxDigest::Ready(digest) => Ok(digest),
                    OutboxDigest::Invalid { reason, detail } => {
                        Err(PrepareError::Permanent { reason, detail })
                    }
                }
            });
            let digest = match prepared {
                Ok(digest) => digest,
                Err(PrepareError::Permanent { reason, detail }) => {
                    read_store
                        .bus_local_quarantine(row.outbox_seq, reason, &detail, now)
                        .map_err(|e| e.to_string())?;
                    tracing::warn!(
                        msg_id = row.msg_id,
                        reason,
                        error = detail,
                        "bus.outbox.quarantined"
                    );
                    return Ok(Some(Err(NotReady::Quarantined)));
                }
                Err(PrepareError::Retry(error)) => {
                    read_store
                        .bus_local_record_error(row.outbox_seq, &error)
                        .map_err(|e| e.to_string())?;
                    return Ok(Some(Err(NotReady::Retry {
                        family: row.family,
                        error,
                    })));
                }
            };
            Ok(Some(Ok((row, digest))))
        })
    })
    .await
    .map_err(|e| e.to_string())??;
    let (row, digest) = match pending {
        None => return Ok(HeadOutcome::Empty),
        Some(Err(NotReady::Quarantined)) => return Ok(HeadOutcome::Quarantined),
        Some(Err(NotReady::Retired)) => return Ok(HeadOutcome::Retired),
        // A payload family whose row can't be prepared backs off on its own,
        // as after a failed publish, so it can't hold up every other family.
        Some(Err(NotReady::Retry { family, error })) => {
            return if retries.failed(&family, now) {
                Ok(HeadOutcome::Deferred)
            } else {
                Err(error)
            };
        }
        Some(Ok(ready)) => ready,
    };
    #[cfg(debug_assertions)]
    assert_publish_identity(&store, &row, &digest);
    match publisher.publish(&row, &digest).await {
        Ok(receipt) => {
            retries.succeeded(&row.family);
            // Enqueue binds each id to one immutable outbox identity, so a
            // duplicate is that row retried after a lost acknowledgement or
            // an uncommitted update to its SQLite published marker.
            if receipt.duplicate() {
                tracing::info!(
                    msg_id = row.msg_id,
                    outbox_seq = row.outbox_seq,
                    subject = row.subject,
                    stream_sequence = receipt.stream_sequence(),
                    "bus.outbox.idempotent_retry"
                );
            }
            Ok(HeadOutcome::Published {
                seq: row.outbox_seq,
                stream_seq: receipt.stream_sequence(),
                family: row.family,
            })
        }
        Err(error) => {
            // A publish timeout may outlast the first retry interval. Start the
            // delay after the failed attempt, not before its network wait.
            let failed_at = now.saturating_add(started.elapsed().as_millis() as i64);
            let deferred = retries.failed(&row.family, failed_at);
            let saved = error.clone();
            tokio::task::spawn_blocking(move || {
                prefrontal_core::write_ledger::with_store_label("bus.outbox_publish", || {
                    store.bus_local_record_error(row.outbox_seq, &saved)
                })
            })
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
            if deferred {
                Ok(HeadOutcome::Deferred)
            } else {
                Err(error)
            }
        }
    }
}
pub async fn drain_one(
    store: Arc<AlfonsoCoreStore>,
    account: &AccountNames,
    publisher: &impl Publish,
    now: i64,
) -> Result<bool, String> {
    drain_one_with_retries(
        store,
        account,
        publisher,
        now,
        &mut FamilyRetries::default(),
    )
    .await
}

pub async fn drain_one_with_retries(
    store: Arc<AlfonsoCoreStore>,
    account: &AccountNames,
    publisher: &impl Publish,
    now: i64,
    retries: &mut FamilyRetries,
) -> Result<bool, String> {
    let (seq, stream_seq, family) =
        match publish_one(store.clone(), account, publisher, now, retries).await? {
            HeadOutcome::Empty => return Ok(false),
            HeadOutcome::Quarantined | HeadOutcome::Retired | HeadOutcome::Deferred => {
                return Ok(true)
            }
            HeadOutcome::Published {
                seq,
                stream_seq,
                family,
            } => (seq, stream_seq, family),
        };
    tokio::task::spawn_blocking(move || {
        prefrontal_core::write_ledger::with_store_label("bus.outbox_publish", || {
            store.bus_local_stamp(seq, &family, stream_seq, now)
        })
    })
    .await
    .map_err(|e| e.to_string())?
    .map_err(|e| e.to_string())?;
    Ok(true)
}

#[cfg(any(test, feature = "test-support"))]
pub mod tests {
    use super::*;
    use cortexkit_bus_inmemory::InMemoryBus;
    #[cfg(test)]
    use cortexkit_bus_inmemory::InMemoryConfig;
    use cortexkit_bus_trait::{ContentDigest, Headers, Stream};
    use prefrontal_core_store::bus_outbox::{write_outbox, OutboxRow};
    use prefrontal_core_store::dev_descriptor;
    use rusqlite::Connection;
    #[cfg(test)]
    use std::time::Duration;
    pub struct Fixture {
        pub store: Arc<AlfonsoCoreStore>,
        pub _root: tempfile::TempDir,
    }
    impl Fixture {
        pub fn new() -> Self {
            let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
            let path = root.path().join("store.db");
            let store = Arc::new(
                prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
                    prefrontal_core::MODULE_ID,
                    path.display().to_string(),
                ))
                .unwrap(),
            );
            let mut conn = Connection::open(path).unwrap();
            let tx = conn.transaction().unwrap();
            for seq in 1..=2 {
                tx.execute("INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at) VALUES ('r',?1,'post','system','{}',1)",[seq]).unwrap();
                write_outbox(
                    &tx,
                    &OutboxRow {
                        outbox_seq: 0,
                        msg_id: format!("room:r:{seq}"),
                        family: "room".into(),
                        subject: Some("ck.box_test.room.r.post".into()),
                        object_kind: "room_events".into(),
                        object_key: "r".into(),
                        object_key2: Some(seq.to_string()),
                        context_json: None,
                        payload_json: None,
                        created_at: 1,
                        published_at: None,
                        stream_seq: None,
                        attempts: 0,
                        last_error: None,
                    },
                )
                .unwrap();
            }
            tx.commit().unwrap();
            Self { store, _root: root }
        }
    }
    #[cfg(test)]
    fn account() -> AccountNames {
        AccountNames::derive("box_test").unwrap()
    }

    #[cfg(test)]
    #[test]
    fn payload_family_notices_use_exact_headers_body_and_naming_subjects() {
        use sha2::{Digest, Sha256};
        let f = Fixture::new();
        let conn = Connection::open(f._root.path().join("store.db")).unwrap();
        for (family, event, suffix) in [
            ("board", "board_changed", ""),
            ("agent", "agent_changed", ""),
            ("flow_install", "flow_install_changed", ""),
            ("route_fact", "route_fact", ""),
            ("late_result", "late_result_ready", ".broca"),
            ("attribution", "attribution_fact", ""),
        ] {
            let mut row = f.store.bus_lookup("room:r:1").unwrap().unwrap();
            row.msg_id = format!("{family}:test");
            row.family = family.into();
            row.subject = None;
            row.context_json = Some(r#"{"unused_metadata":"not a header"}"#.into());
            row.payload_json = Some(r#"{"agent_id":"a","seq":2}"#.into());
            row.outbox_seq = write_outbox(&conn, &row).unwrap();
            let subject = address(&f.store, &account(), &row)
                .unwrap_or_else(|_| panic!("new family must be addressable"));
            assert_eq!(
                subject,
                format!(
                    "ck.box_test.event.{}.{event}.v1{suffix}",
                    prefrontal_core::MODULE_ID
                )
            );
            let digest = f.store.bus_digest(&row).unwrap();
            let body = notice_payload(&row).unwrap();
            assert_eq!(body, br#"{"agent_id":"a","seq":2}"#);
            assert_eq!(digest, format!("{:x}", Sha256::digest(&body)));
            let headers = notice_headers(&row, &digest).unwrap();
            assert_eq!(headers.iter().count(), 3);
            assert_eq!(headers.get("Nats-Msg-Id").unwrap().as_str(), row.msg_id);
            assert_eq!(headers.get("Ck-Content-Digest").unwrap().as_str(), digest);
            assert_eq!(
                headers.get("Ck-Kind").unwrap().as_str(),
                format!("{event}.v1")
            );
        }
        let mut legacy = f.store.bus_lookup("room:r:1").unwrap().unwrap();
        for family in ["room", "wake", "peer", "event"] {
            legacy.family = family.into();
            legacy.payload_json = Some("{}".into());
            assert!(notice_payload(&legacy).unwrap().is_empty());
        }
    }

    #[cfg(test)]
    #[test]
    fn family_backoff_doubles_from_one_second_to_five_minutes_and_resets() {
        let mut retries = FamilyRetries::default();
        let mut now = 0;
        for delay in [
            1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 64_000, 128_000, 256_000, 300_000, 300_000,
        ] {
            assert!(retries.failed("board", now));
            assert_eq!(retries.deferred(now + delay - 1), ["board"]);
            assert!(retries.deferred(now + delay).is_empty());
            now += delay;
        }
        assert!(retries.failed("agent", now));
        retries.succeeded("board");
        assert_eq!(retries.deferred(now), ["agent"]);
        assert!(retries.failed("board", now));
        assert!(retries.deferred(now + 1_000).is_empty());
        for family in ["room", "wake", "peer", "event"] {
            assert!(!retries.failed(family, now));
        }
    }
    #[cfg(test)]
    #[tokio::test]
    async fn publish_preparation_and_consumer_reads_do_not_touch_writer() {
        let f = Fixture::new();
        let conn = Connection::open(f._root.path().join("store.db")).unwrap();
        conn.execute("UPDATE bus_outbox SET subject=NULL", [])
            .unwrap();
        prefrontal_core_store::bus_outbox::subject_token(&conn, "room", "r", 1).unwrap();
        prefrontal_core_store::bus_outbox::subject_token(&conn, "session", "s", 1).unwrap();
        let before = f.store.writer_access_call_count();
        let row = f.store.bus_pending().unwrap().unwrap();
        let digest = "4ad3ae66fdc66d677e6bab4be15aa471b4de27ab3cc96c2386ba5ac4f7aacb0b";
        assert_eq!(f.store.bus_digest(&row).unwrap(), digest);
        assert!(
            matches!(f.store.bus_publish_digest(&row).unwrap(), OutboxDigest::Ready(value) if value == digest)
        );
        assert_eq!(
            f.store.bus_subject_token("room", "r").unwrap().as_deref(),
            Some("r")
        );
        assert!(f.store.bus_room_event("r", 1).unwrap().is_some());
        assert_eq!(f.store.bus_room_announcements("r").unwrap().len(), 2);
        assert_eq!(f.store.bus_peer_session_token(None).unwrap(), "agent");
        assert_eq!(
            f.store
                .bus_peer_session_token(Some(r#"{"session":"s"}"#))
                .unwrap(),
            "s"
        );
        assert_eq!(
            f.store.writer_access_call_count(),
            before,
            "pure publish/consumer reads must not enter the writer"
        );

        let publisher = MemoryPublisher::new(InMemoryConfig::default());
        assert!(drain_one(f.store.clone(), &account(), &publisher, 10)
            .await
            .unwrap());
        assert_eq!(
            f.store.writer_access_call_count() - before,
            2,
            "only subject persistence and the outcome stamp need the writer"
        );
        let published = f.store.bus_lookup(&row.msg_id).unwrap().unwrap();
        assert_eq!(
            published.subject.as_deref(),
            Some("ck.box_test.room.r.post")
        );
        assert_eq!(published.attempts, 1);
        assert_eq!(published.published_at, Some(10));
        assert_eq!(
            f.store
                .bus_address(row.outbox_seq, "other.subject")
                .unwrap(),
            "ck.box_test.room.r.post",
            "a stale unaddressed row must keep the first committed subject"
        );
    }
    #[cfg(test)]
    #[test]
    fn digest_delivery_notice_uses_event_subject_headers_and_existing_publish_grant() {
        use cortexkit_bus_naming::{delivery_authority_permissions, Operation};
        let f = Fixture::new();
        let row = OutboxRow {
            outbox_seq: 0,
            msg_id: "b".repeat(64),
            family: "event".into(),
            subject: None,
            object_kind: "digest_delivered".into(),
            object_key: "b".repeat(64),
            object_key2: None,
            context_json: Some(r#"{"flow_id":"flow_a","agent":"agent_digest"}"#.into()),
            payload_json: None,
            created_at: 200,
            published_at: None,
            stream_seq: None,
            attempts: 0,
            last_error: None,
        };
        let conn = Connection::open(f._root.path().join("store.db")).unwrap();
        let seq = write_outbox(&conn, &row).unwrap();
        let row = f.store.bus_lookup(&row.msg_id).unwrap().unwrap();
        assert_eq!(row.outbox_seq, seq);
        let subject = address(&f.store, &account(), &row)
            .unwrap_or_else(|_| panic!("event must be addressable"));
        assert_eq!(
            subject,
            prefrontal_core::module_name!("ck.box_test.event.", ".digest_delivered.v1")
        );
        let headers = notice_headers(&row, &"a".repeat(64)).unwrap();
        for (name, value) in [
            ("Nats-Msg-Id", "b".repeat(64)),
            ("Ck-Content-Digest", "a".repeat(64)),
            ("flow_id", "flow_a".into()),
            ("agent", "agent_digest".into()),
        ] {
            assert_eq!(headers.get(name).unwrap().as_str(), value);
        }
        let grants = delivery_authority_permissions(
            &account(),
            prefrontal_core::MODULE_ID,
            prefrontal_core::MODULE_ID,
            &[],
        )
        .unwrap();
        assert!(grants
            .iter()
            .any(|grant| grant.operation == Operation::Publish
                && grant.subject == prefrontal_core::module_name!("ck.box_test.event.", ".>")));
    }
    pub struct MemoryPublisher(pub InMemoryBus);
    impl MemoryPublisher {
        #[cfg(test)]
        fn new(config: InMemoryConfig) -> Self {
            Self(InMemoryBus::new(config))
        }
    }
    #[async_trait]
    impl Publish for MemoryPublisher {
        async fn publish(&self, row: &OutboxRow, digest: &str) -> Result<PublishReceipt, String> {
            let mut h = Headers::new();
            h.insert("Ck-Kind".into(), kind(&row.family)?.into());
            self.0
                .publish(
                    row.subject.as_deref().unwrap(),
                    &row.msg_id,
                    digest.parse::<ContentDigest>().unwrap(),
                    h,
                )
                .await
                .map_err(|e| e.to_string())
        }
    }
    #[cfg(test)]
    #[tokio::test]
    async fn bus_publisher_drains_in_order_and_stamps_stream_seq() {
        let f = Fixture::new();
        let conn = Connection::open(f._root.path().join("store.db")).unwrap();
        let busy: i64 = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
            .unwrap();
        assert_eq!(busy, 0);
        let p = MemoryPublisher::new(Default::default());
        assert!(drain_one(f.store.clone(), &account(), &p, 100)
            .await
            .unwrap());
        let wal = std::fs::read(f._root.path().join("store.db-wal")).unwrap();
        let page_size = u32::from_be_bytes(wal[8..12].try_into().unwrap()) as usize;
        // A WAL frame with a nonzero database size is the last frame of a commit.
        let frames = wal[32..].chunks_exact(24 + page_size);
        assert!(frames.remainder().is_empty());
        assert_eq!(
            frames.filter(|frame| frame[4..8] != [0; 4]).count(),
            1,
            "an already-addressed local row commits exactly once"
        );
        assert!(drain_one(f.store.clone(), &account(), &p, 101)
            .await
            .unwrap());
        assert!(!drain_one(f.store.clone(), &account(), &p, 102)
            .await
            .unwrap());
        let first = f.store.bus_lookup("room:r:1").unwrap().unwrap();
        let second = f.store.bus_lookup("room:r:2").unwrap().unwrap();
        assert_eq!(first.stream_seq, Some(1));
        assert_eq!(second.stream_seq, Some(2));
        assert_eq!(first.published_at, Some(100));
        assert_eq!(first.attempts, 1);
    }
    #[cfg(test)]
    #[tokio::test]
    async fn bus_publisher_stamps_a_legacy_wake_without_sending_it() {
        struct NoSend;
        #[async_trait]
        impl Publish for NoSend {
            async fn publish(&self, _: &OutboxRow, _: &str) -> Result<PublishReceipt, String> {
                panic!("a legacy local wake must not reach the hub")
            }
        }
        let f = Fixture::new();
        let conn = Connection::open(f._root.path().join("store.db")).unwrap();
        conn.execute_batch(
            "DELETE FROM bus_outbox;
            INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,object_key2,created_at)
            VALUES('wake:wf_legacy','wake','wake_fire','wf_legacy','agent',1)",
        )
        .unwrap();
        assert!(drain_one(f.store.clone(), &account(), &NoSend, 100)
            .await
            .unwrap());
        let retired = f.store.bus_lookup("wake:wf_legacy").unwrap().unwrap();
        assert_eq!(retired.published_at, Some(100));
        assert_eq!(retired.stream_seq, Some(0));
        assert_eq!(f.store.bus_health_at(100).unwrap().quarantined, 0);
        assert!(!drain_one(f.store.clone(), &account(), &NoSend, 101)
            .await
            .unwrap());
    }

    #[cfg(test)]
    #[tokio::test]
    async fn bus_down_leaves_rows_waiting_in_order() {
        struct Down;
        #[async_trait]
        impl Publish for Down {
            async fn publish(&self, _: &OutboxRow, _: &str) -> Result<PublishReceipt, String> {
                Err("unavailable".into())
            }
        }
        let f = Fixture::new();
        let before = f.store.writer_access_call_count();
        assert!(drain_one(f.store.clone(), &account(), &Down, 100)
            .await
            .is_err());
        assert_eq!(f.store.writer_access_call_count() - before, 1);
        let row = f.store.bus_pending().unwrap().unwrap();
        assert_eq!(row.msg_id, "room:r:1");
        assert_eq!(row.attempts, 1);
        assert_eq!(row.last_error.as_deref(), Some("unavailable"));
        assert_eq!(f.store.bus_lookup("room:r:2").unwrap().unwrap().attempts, 0);
    }
    #[cfg(test)]
    #[tokio::test]
    async fn poison_outbox_heads_are_quarantined_and_later_rows_publish() {
        for (poison, reason) in [
            (
                "UPDATE bus_outbox SET subject=NULL WHERE msg_id='room:r:1'",
                "outbox_invalid_address",
            ),
            (
                "UPDATE room_events SET body_json='not json' WHERE room_id='r' AND seq=1",
                "outbox_invalid_body",
            ),
            (
                "DELETE FROM room_events WHERE room_id='r' AND seq=1",
                "outbox_body_absent",
            ),
        ] {
            let f = Fixture::new();
            let conn = Connection::open(f._root.path().join("store.db")).unwrap();
            conn.execute_batch(poison).unwrap();
            let p = MemoryPublisher::new(Default::default());
            assert!(drain_one(f.store.clone(), &account(), &p, 100)
                .await
                .unwrap());
            let retired = f.store.bus_lookup("room:r:1").unwrap().unwrap();
            assert_eq!(retired.published_at, None);
            assert_eq!(retired.stream_seq, None);
            assert_eq!(retired.attempts, 1);
            assert!(retired
                .last_error
                .unwrap()
                .starts_with(&format!("quarantined:{reason}:")));
            let label: String = conn
                .query_row(
                    "SELECT reason FROM bus_quarantine WHERE msg_id='room:r:1'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(label, reason);
            assert_eq!(f.store.bus_pending().unwrap().unwrap().msg_id, "room:r:2");
            assert!(drain_one(f.store.clone(), &account(), &p, 101)
                .await
                .unwrap());
            assert_eq!(
                f.store.bus_lookup("room:r:2").unwrap().unwrap().stream_seq,
                Some(1)
            );
            assert!(!drain_one(f.store.clone(), &account(), &p, 102)
                .await
                .unwrap());
            let health = f.store.bus_health_at(102).unwrap();
            assert_eq!(health.unpublished, 0);
            assert_eq!(health.quarantined, 1);
            assert_eq!(health.quarantined_total, 1);
        }
    }
    #[cfg(test)]
    #[tokio::test]
    async fn a_payload_row_that_cant_be_prepared_backs_off_without_blocking_other_families() {
        let f = Fixture::new();
        let p = MemoryPublisher::new(Default::default());
        // Publish the fixture's room rows, so the payload rows lead the outbox.
        for now in [100, 101] {
            assert!(drain_one(f.store.clone(), &account(), &p, now)
                .await
                .unwrap());
        }
        let conn = Connection::open(f._root.path().join("store.db")).unwrap();
        for family in ["board", "agent"] {
            let mut row = f.store.bus_lookup("room:r:1").unwrap().unwrap();
            row.msg_id = format!("{family}:test");
            row.family = family.into();
            row.subject = None;
            row.published_at = None;
            row.stream_seq = None;
            row.attempts = 0;
            row.last_error = None;
            row.context_json = None;
            row.payload_json = Some(r#"{"agent_id":"a","seq":2}"#.into());
            row.outbox_seq = write_outbox(&conn, &row).unwrap();
        }
        // Recording the board row's subject fails, as a busy store would.
        conn.execute_batch(
            "CREATE TRIGGER board_unaddressable BEFORE UPDATE OF subject ON bus_outbox
             WHEN NEW.family='board' BEGIN SELECT RAISE(ABORT,'store unavailable'); END;",
        )
        .unwrap();
        let mut retries = FamilyRetries::default();
        assert!(
            drain_one_with_retries(f.store.clone(), &account(), &p, 200, &mut retries)
                .await
                .unwrap(),
            "the board row backs off instead of ending the batch"
        );
        assert!(
            drain_one_with_retries(f.store.clone(), &account(), &p, 201, &mut retries)
                .await
                .unwrap()
        );
        assert!(f
            .store
            .bus_lookup("agent:test")
            .unwrap()
            .unwrap()
            .stream_seq
            .is_some());
        let board = f.store.bus_lookup("board:test").unwrap().unwrap();
        assert_eq!(board.published_at, None);
        assert_eq!(board.attempts, 1);
        assert!(board.last_error.unwrap().contains("store unavailable"));
    }
    #[cfg(test)]
    #[tokio::test]
    async fn durable_lookup_failure_retries_without_quarantining() {
        let f = Fixture::new();
        let conn = Connection::open(f._root.path().join("store.db")).unwrap();
        conn.execute_batch("ALTER TABLE room_events RENAME TO temporarily_unavailable_events")
            .unwrap();
        let p = MemoryPublisher::new(Default::default());
        assert!(drain_one(f.store.clone(), &account(), &p, 100)
            .await
            .is_err());
        let row = f.store.bus_pending().unwrap().unwrap();
        assert_eq!(row.msg_id, "room:r:1");
        assert_eq!(row.attempts, 1);
        assert!(row.last_error.unwrap().contains("no such table"));
        assert_eq!(f.store.bus_health_at(100).unwrap().quarantined_total, 0);
        conn.execute_batch("ALTER TABLE temporarily_unavailable_events RENAME TO room_events")
            .unwrap();
        assert!(drain_one(f.store.clone(), &account(), &p, 101)
            .await
            .unwrap());
        assert_eq!(f.store.bus_lookup("room:r:1").unwrap().unwrap().attempts, 2);
        assert!(drain_one(f.store.clone(), &account(), &p, 102)
            .await
            .unwrap());
    }
    #[cfg(test)]
    #[tokio::test]
    async fn stamp_failure_retries_with_the_same_broker_identity() {
        #[derive(Default)]
        struct Recording(std::sync::Mutex<Vec<(String, Option<String>, String)>>);
        #[async_trait]
        impl Publish for Recording {
            async fn publish(
                &self,
                row: &OutboxRow,
                digest: &str,
            ) -> Result<PublishReceipt, String> {
                let mut publications = self.0.lock().unwrap();
                publications.push((row.msg_id.clone(), row.subject.clone(), digest.into()));
                Ok(PublishReceipt::new(7, publications.len() > 1))
            }
        }
        let f = Fixture::new();
        let conn = Connection::open(f._root.path().join("store.db")).unwrap();
        conn.execute_batch("CREATE TRIGGER fail_stamp BEFORE UPDATE OF published_at ON bus_outbox BEGIN SELECT RAISE(FAIL,'stamp unavailable'); END").unwrap();
        let p = Recording::default();
        assert!(drain_one(f.store.clone(), &account(), &p, 100)
            .await
            .is_err());
        let pending = f.store.bus_pending().unwrap().unwrap();
        assert_eq!(pending.msg_id, "room:r:1");
        assert_eq!(pending.attempts, 0, "the failed stamp recorded no outcome");
        conn.execute_batch("DROP TRIGGER fail_stamp").unwrap();
        assert!(drain_one(f.store.clone(), &account(), &p, 101)
            .await
            .unwrap());
        let row = f.store.bus_lookup("room:r:1").unwrap().unwrap();
        assert_eq!(row.stream_seq, Some(7));
        assert_eq!(row.attempts, 1);
        let publications = p.0.lock().unwrap();
        assert_eq!(publications.len(), 2);
        assert_eq!(
            publications[0], publications[1],
            "retry must preserve message id, subject and digest"
        );
    }

    #[cfg(test)]
    fn clock_publisher() -> (MemoryPublisher, Arc<std::sync::atomic::AtomicU64>) {
        let elapsed = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let clock = elapsed.clone();
        let start = std::time::Instant::now();
        let bus = InMemoryBus::new_with_deduplication_clock(InMemoryConfig::default(), move || {
            start + Duration::from_secs(clock.load(std::sync::atomic::Ordering::SeqCst))
        });
        (MemoryPublisher(bus), elapsed)
    }

    #[cfg(debug_assertions)]
    #[cfg(test)]
    #[test]
    #[should_panic(expected = "outbox_id_collision")]
    fn debug_publish_identity_detects_a_different_row_using_the_same_id() {
        let f = Fixture::new();
        let mut row = f.store.bus_pending().unwrap().unwrap();
        let digest = f.store.bus_digest(&row).unwrap();
        assert_publish_identity(&f.store, &row, &digest);
        assert_publish_identity(&f.store, &row, &digest);
        row.outbox_seq += 1;
        assert_publish_identity(&f.store, &row, &digest);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn duplicate_retry_inside_window_is_stamped_sent() {
        struct LoseAck<'a>(&'a MemoryPublisher);
        #[async_trait]
        impl Publish for LoseAck<'_> {
            async fn publish(
                &self,
                row: &OutboxRow,
                digest: &str,
            ) -> Result<PublishReceipt, String> {
                assert!(!self.0.publish(row, digest).await?.duplicate());
                Err("acknowledgement lost".into())
            }
        }
        let f = Fixture::new();
        let (p, clock) = clock_publisher();
        assert!(drain_one(f.store.clone(), &account(), &LoseAck(&p), 0)
            .await
            .is_err());
        let pending = f.store.bus_lookup("room:r:1").unwrap().unwrap();
        assert_eq!(pending.published_at, None);
        assert_eq!(pending.attempts, 1);
        assert_eq!(pending.last_error.as_deref(), Some("acknowledgement lost"));
        assert_eq!(
            p.0.events().len(),
            1,
            "the broker accepted the first publish"
        );
        clock.store(119, std::sync::atomic::Ordering::SeqCst);
        assert!(drain_one(f.store.clone(), &account(), &p, 119_000)
            .await
            .unwrap());
        let sent = f.store.bus_lookup("room:r:1").unwrap().unwrap();
        assert_eq!(sent.outbox_seq, pending.outbox_seq);
        assert_eq!(sent.stream_seq, Some(1));
        assert_eq!(sent.published_at, Some(119_000));
        assert_eq!(sent.attempts, 2);
        assert_eq!(sent.last_error, None);
        assert_eq!(
            p.0.events().len(),
            1,
            "the retry must not append a second message"
        );
        assert_eq!(f.store.bus_health_at(119_000).unwrap().quarantined_total, 0);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn outbox_id_collision_is_rejected_at_enqueue_before_publish() {
        for collision in ["event", "subject", "context"] {
            let f = Fixture::new();
            let (p, clock) = clock_publisher();
            let row = f.store.bus_pending().unwrap().unwrap();
            let conn = Connection::open(f._root.path().join("store.db")).unwrap();
            let mut conflicting = row.clone();
            conflicting.outbox_seq = 0;
            match collision {
                "event" => conflicting.object_key2 = Some("2".into()),
                "subject" => conflicting.subject = Some("ck.box_test.room.other.post".into()),
                "context" => {
                    conflicting.context_json = Some(r#"{"system":"different-notice"}"#.into())
                }
                _ => unreachable!(),
            }
            let error = write_outbox(&conn, &conflicting)
                .expect_err("a distinct announcement cannot reuse an id");
            assert!(error.to_string().contains("outbox_id_collision"), "{error}");
            assert_eq!(f.store.bus_lookup(&row.msg_id).unwrap().unwrap(), row);
            assert!(
                p.0.events().is_empty(),
                "enqueue must reject the collision before any bus publish"
            );
            publish_head(f.store.clone(), &account(), &p)
                .await
                .unwrap()
                .unwrap();
            clock.store(119, std::sync::atomic::Ordering::SeqCst);
            assert!(drain_one(f.store.clone(), &account(), &p, 119_000)
                .await
                .unwrap());
            assert_eq!(
                f.store
                    .bus_lookup(&row.msg_id)
                    .unwrap()
                    .unwrap()
                    .published_at,
                Some(119_000)
            );
            assert_eq!(p.0.events().len(), 1);
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn retry_after_deduplication_window_stores_a_new_message() {
        let f = Fixture::new();
        let (p, clock) = clock_publisher();
        let row = f.store.bus_pending().unwrap().unwrap();
        let first = p
            .publish(&row, &f.store.bus_digest(&row).unwrap())
            .await
            .unwrap();
        assert!(!first.duplicate());
        clock.store(121, std::sync::atomic::Ordering::SeqCst);
        assert!(drain_one(f.store.clone(), &account(), &p, 121_000)
            .await
            .unwrap());
        let sent = f.store.bus_lookup(&row.msg_id).unwrap().unwrap();
        assert_eq!(sent.published_at, Some(121_000));
        assert_eq!(sent.stream_seq, Some(2));
        assert_eq!(p.0.events().len(), 2);
        assert_eq!(f.store.bus_health_at(121_000).unwrap().quarantined_total, 0);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn crash_between_publish_and_stamp_publishes_once() {
        use prefrontal_bus_rig::ServerDiscovery;
        let server = match ServerDiscovery::discover() {
            ServerDiscovery::Available(s) => s,
            ServerDiscovery::Skipped(s) => {
                panic!("publish replay test needs nats-server: {}", s.reason)
            }
        };
        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let mut child = tokio::process::Command::new(server.binary)
            .args([
                "-js",
                "-a",
                "127.0.0.1",
                "-p",
                &port.to_string(),
                "-sd",
                root.path().to_str().unwrap(),
            ])
            .kill_on_drop(true)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let url = format!("nats://127.0.0.1:{port}");
        let client = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(c) = async_nats::connect(&url).await {
                    break c;
                }
                tokio::time::sleep(Duration::from_millis(20)).await
            }
        })
        .await
        .unwrap();
        let js = async_nats::jetstream::new(client);
        let mut stream = js
            .create_stream(async_nats::jetstream::stream::Config {
                name: "CK_BOX_TEST_ROOM".into(),
                subjects: vec!["ck.box_test.room.*.post".into()],
                duplicate_window: Duration::from_secs(120),
                ..Default::default()
            })
            .await
            .unwrap();
        let f = Fixture::new();
        let p = NatsPublisher(js.clone());
        let first = publish_head(f.store.clone(), &account(), &p)
            .await
            .unwrap()
            .unwrap();
        // Close and reopen SQLite after the broker ack, without writing the published marker.
        let descriptor = dev_descriptor(
            prefrontal_core::MODULE_ID,
            f._root.path().join("store.db").display().to_string(),
        );
        drop(f.store);
        let store = Arc::new(AlfonsoCoreStore::open(&descriptor).unwrap());
        assert_eq!(
            store.bus_lookup("room:r:1").unwrap().unwrap().attempts,
            0,
            "a crash before recording an outcome does not count as a local attempt"
        );
        let retry = publish_head(store.clone(), &account(), &p)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            first, retry,
            "dedup must preserve the original stream sequence"
        );
        store
            .bus_local_stamp(retry.0, "room", retry.1, 100)
            .unwrap();
        assert_eq!(store.bus_lookup("room:r:1").unwrap().unwrap().attempts, 1);
        assert_eq!(stream.info().await.unwrap().state.messages, 1);
        let message = stream.get_raw_message(1).await.unwrap();
        assert!(message.payload.is_empty());
        assert_eq!(
            message.headers.get("Ck-Kind").unwrap().as_str(),
            "room.event.committed"
        );
        assert_eq!(
            message.headers.get("Ck-Content-Digest").unwrap().as_str(),
            store
                .bus_digest(&store.bus_lookup("room:r:1").unwrap().unwrap())
                .unwrap()
        );
        child.kill().await.unwrap();
    }
}
