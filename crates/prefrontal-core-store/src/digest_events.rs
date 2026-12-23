//! Immutable delivery receipts for flow-triggered reactions, independent of bus availability.
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const EVENT_NAME: &str = "digest_delivered";
pub const RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;

#[derive(Debug, Serialize, Deserialize)]
pub struct DeliveredEvent {
    pub body: Value,
    pub digest: String,
    pub event_key: String,
    pub event_name: String,
    pub published_at: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wake_delivery::{ClaimWakeDeliveryInput, CreateWakeFireInput};
    use crate::wake_policy::{UrgencyAction, WakeSourceKind};
    use serde_json::json;
    use sha2::{Digest, Sha256};

    pub(crate) fn setup() -> (crate::ScratchDir, AlfonsoCoreStore) {
        let dir = crate::ScratchDir::new("digest-events");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "digest-events",
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
             VALUES('agent_digest','DIGEST','digest','assistant',1,1)",
                    [],
                )
            })
            .unwrap();
        (dir, store)
    }

    fn fire(input_key: &str) -> CreateWakeFireInput {
        CreateWakeFireInput {
            agent_id: "agent_digest".into(),
            source_kind: WakeSourceKind::Flow,
            source_key: "flow:flow_a".into(),
            input_key: input_key.into(),
            episode_key: None,
            origin_flow_id: Some("flow_a".into()),
            origin_flow_version: Some(1),
            claimed_kind: None,
            requested_action: Some(UrgencyAction::Wake),
            action_cap: Some(UrgencyAction::Wake),
            user_prose: String::new(),
            machine_value: json!({"title":"review","data":{}}),
            delivery_directory: None,
            delivery_action: UrgencyAction::Wake,
            due_at: 100,
            created_at: 100,
        }
    }

    fn claim(fire_id: String) -> ClaimWakeDeliveryInput {
        ClaimWakeDeliveryInput {
            fire_ids: vec![fire_id],
            effect_id: "digest-effect".into(),
            payload_hash: "a".repeat(64),
            target_session: "session".into(),
            owner_provider: "provider".into(),
            intent_epoch: 1,
            transport: "live_server".into(),
            payload_json: "{}".into(),
            claimed_at: 200,
        }
    }

    fn event_count(store: &AlfonsoCoreStore, table: &str) -> i64 {
        store
            .with_conn(|conn| {
                conn.query_row(
                    &format!(
                        "SELECT count(*) FROM {table} {}",
                        if table == "bus_outbox" {
                            "WHERE family='event'"
                        } else {
                            ""
                        }
                    ),
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap()
    }

    #[test]
    fn flow_delivery_enqueues_one_immutable_event_and_retry_keeps_identity() {
        let (_dir, store) = setup();
        let row = store.enqueue_wake_fire(&fire("flow_a:run:2")).unwrap();
        assert_eq!(
            event_count(&store, "bus_outbox"),
            0,
            "routing is not delivery"
        );
        let claim = claim(row.fire_id.clone());
        assert_eq!(
            store
                .mark_wake_fires_delivered(
                    &claim.fire_ids,
                    &claim.effect_id,
                    &claim.payload_hash,
                    claim.claimed_at
                )
                .unwrap(),
            1
        );
        let key = format!(
            "{:x}",
            Sha256::digest(br#"["flow_a","flow_a:run:2","agent_digest"]"#)
        );
        let notice = store.bus_lookup(&key).unwrap().unwrap();
        assert_eq!(notice.family, "event");
        assert_eq!(notice.object_key, key);
        assert_eq!(notice.object_kind, EVENT_NAME);
        assert_eq!(
            serde_json::from_str::<Value>(notice.context_json.as_deref().unwrap()).unwrap(),
            json!({"flow_id":"flow_a","agent":"agent_digest"})
        );
        assert!(
            notice.subject.is_none(),
            "delivery needs no bus configuration"
        );
        let event = store
            .digest_delivered_event(&key, "flow_a")
            .unwrap()
            .unwrap();
        assert_eq!(
            event.body,
            json!({"flow_id":"flow_a","idempotency_key":"flow_a:run:2","agent_id":"agent_digest","delivered_at":200})
        );
        let bytes = br#"{"agent_id":"agent_digest","delivered_at":200,"flow_id":"flow_a","idempotency_key":"flow_a:run:2"}"#;
        assert_eq!(event.digest, format!("{:x}", Sha256::digest(bytes)));
        assert_eq!(store.bus_digest(&notice).unwrap(), event.digest);
        assert!(event.published_at.is_none());
        assert_eq!(
            store
                .mark_wake_fires_delivered(
                    &claim.fire_ids,
                    &claim.effect_id,
                    &claim.payload_hash,
                    claim.claimed_at
                )
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .mark_wake_fires_delivered(&[row.fire_id], "retry", &"b".repeat(64), 300)
                .unwrap(),
            0
        );
        assert_eq!(event_count(&store, "bus_outbox"), 1);
        assert_eq!(event_count(&store, "digest_delivered_event"), 1);
        assert_eq!(store.bus_lookup(&key).unwrap().unwrap(), notice);
        store
            .bus_address(
                notice.outbox_seq,
                "ck.box_test.event.prefrontal-core.digest_delivered.v1",
            )
            .unwrap();
        store.bus_stamp(notice.outbox_seq, 42, 250).unwrap();
        store.bus_stamp(notice.outbox_seq, 43, 300).unwrap();
        assert_eq!(
            store
                .digest_delivered_event(&key, "flow_a")
                .unwrap()
                .unwrap()
                .published_at,
            Some(250)
        );
    }

    #[test]
    fn flow_delivery_notice_failure_rolls_back_delivery_and_body() {
        let (_dir, store) = setup();
        let row = store.enqueue_wake_fire(&fire("flow_a:run:2")).unwrap();
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER reject_delivery_notice BEFORE INSERT ON bus_outbox
             WHEN NEW.family='event' BEGIN SELECT RAISE(ABORT,'notice unavailable'); END;",
                )
            })
            .unwrap();
        assert!(store
            .mark_wake_fires_delivered(&[row.fire_id], "digest-effect", &"a".repeat(64), 200)
            .is_err());
        assert_eq!(
            store.list_pending_wake_fires("agent_digest").unwrap().len(),
            1
        );
        assert_eq!(event_count(&store, "bus_outbox"), 0);
        assert_eq!(event_count(&store, "digest_delivered_event"), 0);
    }

    #[test]
    fn digest_delivery_retention_prunes_old_bodies_even_without_bus() {
        let (_dir, store) = setup();
        for (key, at) in [("old", 100), ("boundary", 200), ("new", 300)] {
            let row = store.enqueue_wake_fire(&fire(key)).unwrap();
            store
                .mark_wake_fires_delivered(&[row.fire_id], key, &"a".repeat(64), at)
                .unwrap();
        }
        assert_eq!(
            store
                .prune_digest_delivered_events(RETENTION_MS + 200)
                .unwrap(),
            1
        );
        assert_eq!(event_count(&store, "digest_delivered_event"), 2);
        let old_key = format!(
            "{:x}",
            Sha256::digest(br#"["flow_a","old","agent_digest"]"#)
        );
        assert!(store
            .digest_delivered_event(&old_key, "flow_a")
            .unwrap()
            .is_none());
    }
}

impl AlfonsoCoreStore {
    /// Apply the caller's attested flow before returning any event content.
    pub fn digest_delivered_event(
        &self,
        event_key: &str,
        flow_id: &str,
    ) -> Result<Option<DeliveredEvent>, CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT body_json,digest,published_at FROM digest_delivered_event
                 WHERE event_key=?1 AND flow_id=?2",
                params![event_key, flow_id],
                |row| {
                    let raw: String = row.get(0)?;
                    let body = serde_json::from_str(&raw).map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            0,
                            rusqlite::types::Type::Text,
                            Box::new(error),
                        )
                    })?;
                    Ok(DeliveredEvent {
                        body,
                        digest: row.get(1)?,
                        event_key: event_key.to_owned(),
                        event_name: EVENT_NAME.to_owned(),
                        published_at: row.get(2)?,
                    })
                },
            )
            .optional()
        })
    }

    /// Unpublished bodies expire too, so bus-free installs do not retain them forever.
    pub fn prune_digest_delivered_events(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM digest_delivered_event WHERE created_at < ?1",
                [now.saturating_sub(RETENTION_MS)],
            )
        })
    }
}
