//! Peer announcements replay durable inbox admission; receipts settle delivery.
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{functions::FunctionFlags, params, Connection, OptionalExtension};
#[cfg(test)]
use serde_json::json;
use serde_json::Value;
use sha2::{Digest, Sha256};

pub const RETENTION_MS: i64 = 48 * 60 * 60 * 1000;
pub const STREAM_MAX_AGE_MS: i64 = 24 * 60 * 60 * 1000;

pub fn message_id(agent: &str, delivery: &str) -> String {
    format!(
        "peer:{agent}:{}",
        &format!("{:x}", Sha256::digest(delivery.as_bytes()))[..32]
    )
}

/// Register the deterministic id codec before writing through the store's
/// triggers. Raw SQLite fixture writers need the same codec as the owner.
pub fn register_functions(conn: &Connection) -> rusqlite::Result<()> {
    conn.create_scalar_function(
        "ck_bus_canonical",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let value: Value = serde_json::from_str(&ctx.get::<String>(0)?)
                .map_err(|e| rusqlite::Error::UserFunctionError(Box::new(e)))?;
            serde_jcs::to_string(&value)
                .map_err(|e| rusqlite::Error::UserFunctionError(Box::new(e)))
        },
    )?;
    conn.create_scalar_function(
        "ck_bus_digest",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let value: Value = serde_json::from_str(&ctx.get::<String>(0)?)
                .map_err(|e| rusqlite::Error::UserFunctionError(Box::new(e)))?;
            let canonical = serde_jcs::to_vec(&value)
                .map_err(|e| rusqlite::Error::UserFunctionError(Box::new(e)))?;
            Ok(format!("{:x}", Sha256::digest(canonical)))
        },
    )?;
    conn.create_scalar_function(
        "ck_peer_msg_id",
        2,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| Ok(message_id(&ctx.get::<String>(0)?, &ctx.get::<String>(1)?)),
    )
}

/// A completed delivery effect whose peer message is still unread and has no
/// full-render record. Deliveries made before the planner kept those records
/// are judged again from the text the host acknowledged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerFullRenderCandidate {
    pub effect_id: String,
    pub recipient_agent_id: String,
    pub message_id: String,
    pub machine_value_json: String,
    pub delivered_text: String,
}

// Every peer announcement row carries object_kind 'agent_delivery' (the
// producer trigger, this backfill and the digest check all use that pair).
// Peer queries name it so SQLite can seek the whole
// bus_outbox_object(family, object_kind, object_key) index instead of
// stopping at its family prefix.

/// Clears the publish stamp of a still-queued peer announcement whose stream
/// copy has expired. Start with queued deliveries so settled peer history does
/// not have to be visited at boot. `?1` is the publish cutoff. Health measures
/// the age of this new publication from `?2`, not the original message time
/// (which stays in agent_delivery.queued_at_ms).
pub(crate) const REANNOUNCE_EXPIRED_PEER_SQL: &str = concat!(
    "UPDATE bus_outbox SET published_at=NULL,stream_seq=NULL,created_at=?2
    WHERE rowid IN (
        SELECT b.rowid FROM agent_delivery d INDEXED BY idx_agent_delivery_expiry
        CROSS JOIN bus_outbox b INDEXED BY bus_outbox_object
            ON b.family='peer' AND b.object_kind='agent_delivery'
            AND b.object_key=d.agent_id AND b.object_key2=d.delivery_id
        WHERE d.state='accepted_queued' AND d.bounced_at_ms IS NULL AND b.published_at<=?1
          AND NOT ",
    crate::peer_messages::ended_by_restore!("d", receipt),
    "
    )"
);

/// Writes the missing announcement of every queued peer delivery. `?1` is now.
pub(crate) const BACKFILL_PEER_SQL: &str = concat!("INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,object_key2,created_at)
    SELECT ck_peer_msg_id(d.agent_id,d.delivery_id),'peer','agent_delivery',d.agent_id,d.delivery_id,?1
    FROM agent_delivery d WHERE d.state='accepted_queued' AND d.bounced_at_ms IS NULL
    AND NOT ", crate::peer_messages::ended_by_restore!("d", receipt), "
    AND NOT EXISTS(SELECT 1 FROM bus_outbox b WHERE b.family='peer' AND b.object_kind='agent_delivery'
        AND b.object_key=d.agent_id AND b.object_key2=d.delivery_id)
    ORDER BY d.agent_id,d.committed_order");

pub(crate) fn backfill(conn: &Connection, now: i64) -> rusqlite::Result<usize> {
    // After 24 hours the announcement is outside both stream retention and its
    // two-minute duplicate window. Reset its stamp and reuse the fixed peer id;
    // never put a reannouncement suffix or raw delivery id into the header.
    let reset = conn.execute(REANNOUNCE_EXPIRED_PEER_SQL, [now - STREAM_MAX_AGE_MS, now])?;
    let inserted = conn.execute(BACKFILL_PEER_SQL, [now])?;
    Ok(reset + inserted)
}

impl AlfonsoCoreStore {
    /// Inbox reads and old committed notices are receipts, not permission to
    /// inject again. Absorb those receipts before either cursor plans a prompt.
    pub fn bus_close_settled_peer(
        &self,
        agent: &str,
        delivery: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx=conn.unchecked_transaction()?;
            let receipt=tx.query_row(concat!("SELECT delivered_at IS NOT NULL OR read_at IS NOT NULL, discarded_at IS NOT NULL,
                ", crate::peer_messages::ended_by_restore!("p"), " FROM peer_messages p WHERE id=?2 AND recipient_agent_id=?1"),params![agent,delivery],|r|Ok((r.get::<_,bool>(0)?,r.get::<_,bool>(1)?,r.get::<_,bool>(2)?))).optional()?;
            if let Some((delivered,discarded,restored))=receipt {
                if restored {
                    tx.commit()?;
                    return Ok(true);
                }
                if delivered {
                    tx.execute("UPDATE agent_delivery SET state='accepted_delivered',accepted_disposition='delivered' WHERE agent_id=?1 AND delivery_id=?2 AND state='accepted_queued' AND bounced_at_ms IS NULL",params![agent,delivery])?;
                }
                if delivered || discarded {
                    tx.execute("UPDATE wake_fire SET superseded_at=?3 WHERE agent_id=?1 AND source_kind='peer_message' AND input_key=?2 AND delivered_at IS NULL AND acked_at IS NULL AND superseded_at IS NULL",params![agent,delivery,now])?;
                    tx.commit()?;
                    return Ok(true);
                }
            }
            tx.commit()?;
            Ok(false)
        })
    }
    pub fn bus_peer_session_token(&self, context: Option<&str>) -> Result<String, CoreStoreError> {
        let invalid = || CoreStoreError::new(rusqlite::Error::InvalidQuery.to_string());
        let value: Value = context
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| invalid())?
            .unwrap_or(Value::Null);
        let Some(session) = value.get("session").and_then(Value::as_str) else {
            return Ok("agent".into());
        };
        let token =
            crate::bus_outbox::subject_token_value("session", session).map_err(|_| invalid())?;
        let stored = match self.bus_subject_token("session", session)? {
            Some(stored) => stored,
            None => {
                let now = crate::now_ms();
                // The mapping may have been inserted after the read snapshot.
                // Return that winner without replacing its immutable token.
                self.with_conn(|conn| conn.query_row(
                    "INSERT INTO bus_subject_token(kind,raw_id,token,created_at) VALUES ('session',?1,?2,?3)
                     ON CONFLICT(kind,raw_id) DO UPDATE SET token=bus_subject_token.token RETURNING token",
                    params![session,token,now], |r| r.get(0)))?
            }
        };
        if stored != token {
            return Err(invalid());
        }
        Ok(stored)
    }
    /// Returns true only for the transaction that creates inbox membership.
    pub fn bus_produce_peer(&self, agent: &str, delivery: &str) -> Result<bool, CoreStoreError> {
        if self.bus_close_settled_peer(agent, delivery, crate::now_ms())? {
            return Ok(false);
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let mut item = tx.prepare_cached(crate::inbox::PEER_EXISTING_SQL)?;
            let key = params![agent, delivery];
            let already_present = item.exists(key)?;
            let admitted = !already_present
                && crate::inbox::record_delivery_conn(&tx, agent, delivery, crate::now_ms())?
                    .is_some()
                && item.exists(key)?;
            drop(item);
            tx.commit()?;
            Ok(admitted)
        })
    }

    /// Record that delivery `effect` shows these peer messages' whole bodies
    /// with no request to read the full text. Write it before dispatch: the
    /// store marks the messages read in the same transaction that settles the
    /// effect 'completed', or at once if the effect already completed. A claim
    /// or dispatch alone never marks anything read. Returns the rows inserted.
    pub fn bus_record_peer_full_render(
        &self,
        agent: &str,
        effect: &str,
        messages: &[String],
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let mut inserted = 0;
            for message in messages {
                inserted += tx.execute(
                    "INSERT OR IGNORE INTO peer_full_render(effect_id,recipient_agent_id,message_id,recorded_at)
                     VALUES(?1,?2,?3,?4)",
                    params![effect, agent, message, now],
                )?;
            }
            tx.commit()?;
            Ok(inserted)
        })
    }

    /// Unread, delivered peer messages whose wake delivery effect completed
    /// without a full-render record: deliveries made before those records
    /// existed, which the module judges from the acknowledged prompt text.
    pub fn bus_peer_full_render_candidates(
        &self,
    ) -> Result<Vec<PeerFullRenderCandidate>, CoreStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT f.effect_id, f.agent_id, f.input_key, f.machine_value_json,
                        CASE WHEN json_valid(e.payload_json)
                             THEN json_extract(e.payload_json, '$.parts[0].text') END
                 FROM peer_messages p
                 JOIN wake_fire f ON f.input_key = p.id AND f.agent_id = p.recipient_agent_id
                 JOIN effect_intent e ON e.effect_id = f.effect_id
                 WHERE p.read_at IS NULL AND p.delivered_at IS NOT NULL AND p.discarded_at IS NULL
                   AND f.source_kind = 'peer_message' AND e.status = 'completed'
                   AND NOT EXISTS (SELECT 1 FROM peer_full_render r
                       WHERE r.effect_id = f.effect_id AND r.recipient_agent_id = f.agent_id
                         AND r.message_id = f.input_key)
                 ORDER BY f.agent_id, f.input_key, f.effect_id",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ))
            })?;
            let mut candidates = Vec::new();
            for row in rows {
                let (effect_id, recipient_agent_id, message_id, machine_value_json, text) = row?;
                // Without the acknowledged text there is no evidence of what the
                // recipient saw, so the message stays unread.
                if let Some(delivered_text) = text {
                    candidates.push(PeerFullRenderCandidate {
                        effect_id,
                        recipient_agent_id,
                        message_id,
                        machine_value_json,
                        delivered_text,
                    });
                }
            }
            Ok(candidates)
        })
    }

    pub fn bus_quarantine_peer(
        &self,
        id: &str,
        agent: &str,
        delivery: Option<&str>,
        reason: &str,
        expected: &str,
        observed: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            tx.execute("INSERT INTO bus_quarantine(msg_id,family,reason,expected_digest,observed_digest,created_at) VALUES(?1,'peer',?2,?3,?4,?5)",params![id,reason,expected,observed,now])?;
            if let Some(delivery) = delivery {
                crate::agent_registry::bounce_set_aside_delivery(&tx, agent, delivery, now)?;
                tx.execute("UPDATE peer_messages SET discarded_at=coalesce(discarded_at,?3) WHERE id=?2 AND recipient_agent_id=?1 AND delivered_at IS NULL",params![agent,delivery,now])?;
                tx.execute("UPDATE wake_fire SET superseded_at=?3 WHERE agent_id=?1 AND source_kind='peer_message' AND input_key=?2 AND delivered_at IS NULL AND acked_at IS NULL",params![agent,delivery,now])?;
            }
            tx.commit_input()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_registry::{
        AgentResidence, AgentRole, BeginDelivery, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    fn fixture() -> (AlfonsoCoreStore, String) {
        let root = crate::ScratchDir::new("peer-bus");
        let descriptor =
            crate::dev_descriptor("peer-bus", root.path().join("store.db").to_string_lossy());
        let (store, agent) = fixture_at(&descriptor);
        (store.with_test_scratch(root), agent)
    }
    fn fixture_at(
        descriptor: &cortexkit_store_types::StorageDescriptor,
    ) -> (AlfonsoCoreStore, String) {
        let store = crate::open_migrated_for_tests(descriptor).unwrap();
        let agent = store
            .create_agent_row(&CreateAgentRow {
                name: "Peer bus recipient".into(),
                tag: "peer-bus".into(),
                role: AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: store.ensure_local_machine_binding().unwrap().machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: r#"{"server":"test","session":"peer-target","version":1}"#.into(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        (store, agent)
    }
    fn queue(store: &AlfonsoCoreStore, agent: &str, id: &str) -> BeginDelivery {
        store
            .queue_agent_delivery(
                agent,
                Some(id),
                &"a".repeat(64),
                br#"{"message":"hello"}"#,
                "high",
                None,
                None,
                None,
                false,
            )
            .unwrap()
    }
    #[test]
    fn peer_session_token_only_writes_to_register_a_missing_mapping() {
        let (store, _) = fixture();
        let before = store.writer_access_call_count();
        assert_eq!(store.bus_peer_session_token(None).unwrap(), "agent");
        assert!(store.bus_peer_session_token(Some("{")).is_err());
        assert_eq!(store.writer_access_call_count(), before);
        let context = Some(r#"{"session":"agent"}"#);
        let expected = "x-b946fbfaf4d27ad216aaf3d3";
        assert_eq!(store.bus_peer_session_token(context).unwrap(), expected);
        assert_eq!(store.writer_access_call_count() - before, 1);
        assert_eq!(store.bus_peer_session_token(context).unwrap(), expected);
        assert_eq!(store.writer_access_call_count() - before, 1);
        store.with_conn(|conn| {
            conn.execute("UPDATE bus_subject_token SET token='wrong' WHERE kind='session' AND raw_id='agent'", [])?;
            Ok(())
        }).unwrap();
        let before = store.writer_access_call_count();
        assert!(
            store.bus_peer_session_token(context).is_err(),
            "a mismatched stored token is not a valid lookup"
        );
        assert_eq!(store.writer_access_call_count(), before);
    }

    #[test]
    fn peer_outbox_is_atomic_replayed_once_and_order_is_store_owned() {
        let (store, agent) = fixture();
        assert!(matches!(
            queue(&store, &agent, "z\r\n.*"),
            BeginDelivery::Queued { committed_order: 0 }
        ));
        assert!(matches!(
            queue(&store, &agent, "a"),
            BeginDelivery::Queued { committed_order: 1 }
        ));
        assert!(matches!(
            queue(&store, &agent, "z\r\n.*"),
            BeginDelivery::Recorded {
                committed_order: 0,
                ..
            }
        ));
        let id = message_id(&agent, "z\r\n.*");
        assert!(!id.contains('\r') && !id.contains('\n') && !id.contains('*'));
        let row = store.bus_lookup(&id).unwrap().unwrap();
        assert_eq!(row.object_key, agent);
        assert_eq!(row.object_key2.as_deref(), Some("z\r\n.*"));
        store.with_conn(|c| {
            assert_eq!(c.query_row::<i64,_,_>("SELECT count(*) FROM bus_outbox WHERE family='peer'",[],|r|r.get(0))?,2);
            c.execute_batch("CREATE TRIGGER reject_peer_outbox BEFORE INSERT ON bus_outbox WHEN NEW.family='peer' BEGIN SELECT RAISE(ABORT,'outbox refused'); END;")
        }).unwrap();
        assert!(store
            .queue_agent_delivery(
                &agent,
                Some("rollback"),
                &"a".repeat(64),
                b"{}",
                "high",
                None,
                None,
                None,
                false
            )
            .is_err());
        assert!(store
            .get_agent_delivery(&agent, "rollback")
            .unwrap()
            .is_none());
    }
    #[test]
    fn peer_reannouncement_ages_from_backfill_without_changing_the_message_time() {
        let (store, agent) = fixture();
        queue(&store, &agent, "sleeping");
        let id = message_id(&agent, "sleeping");
        let original = store.bus_lookup(&id).unwrap().unwrap();
        let now = original.created_at + STREAM_MAX_AGE_MS + 1;
        let message_time = || {
            store
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT queued_at_ms FROM agent_delivery WHERE agent_id=?1 AND delivery_id='sleeping'",
                        [&agent],
                        |r| r.get::<_, i64>(0),
                    )
                })
                .unwrap()
        };
        let queued = message_time();
        store
            .with_conn(|conn| {
                // Fixture setup may have queued unrelated announcements. Simulate
                // a fully drained outbox before the peer copy expires.
                conn.execute(
                    "UPDATE bus_outbox SET subject=COALESCE(subject,'fixture'),published_at=?1,stream_seq=outbox_seq WHERE published_at IS NULL AND msg_id<>?2",
                    params![original.created_at, id],
                )?;
                assert_eq!(
                    conn.execute(
                        "UPDATE bus_outbox SET subject='peer',published_at=?1,stream_seq=10 WHERE msg_id=?2",
                        params![original.created_at, id]
                    )?,
                    1
                );
                assert_eq!(backfill(conn, now)?, 1);
                Ok(())
            })
            .unwrap();
        assert_eq!(store.bus_lookup(&id).unwrap().unwrap().created_at, now);
        assert_eq!(
            store.bus_health_at(now).unwrap().oldest_unpublished_at,
            Some(now)
        );
        // A restart while this announcement is still pending must not reset
        // the clock a second time and hide a genuine publisher outage.
        let later = now + 6 * 60_000;
        assert_eq!(store.with_conn(|c| backfill(c, later)).unwrap(), 0);
        assert_eq!(
            store.bus_health_at(later).unwrap().oldest_unpublished_at,
            Some(now)
        );
        assert_eq!(message_time(), queued);
        assert_eq!(
            store.bus_lookup(&id).unwrap().unwrap().outbox_seq,
            original.outbox_seq
        );
    }

    #[test]
    fn peer_boot_reannounces_after_stream_expiry_only_once() {
        let (store, agent) = fixture();
        let cases = [
            ("before", Some(1), None),
            ("at", Some(2), None),
            ("after", Some(3), Some(3)),
            ("unstamped", None, None),
            ("bounced", Some(1), Some(1)),
            ("settled", Some(1), Some(1)),
        ];
        for (id, _, _) in cases {
            queue(&store, &agent, id);
        }
        store
            .with_conn(|c| {
                c.execute("UPDATE agent_delivery SET bounced_at_ms=1, failure_reason='delivery_ttl_expired' WHERE agent_id=?1 AND delivery_id='bounced'", [&agent])?;
                c.execute("UPDATE agent_delivery SET state='accepted_delivered',accepted_disposition='delivered' WHERE agent_id=?1 AND delivery_id='settled'", [&agent])?;
                for (id, stamp, _) in cases {
                    c.execute("UPDATE bus_outbox SET subject='peer', published_at=?2, stream_seq=?2 WHERE msg_id=?1",
                        params![message_id(&agent, id), stamp])?;
                }
                c.execute(
                    "INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,object_key2,created_at,subject,published_at,stream_seq)
                     VALUES('absent-delivery','peer','agent_delivery',?1,'absent',0,'peer',1,1),
                           ('wrong-kind','peer','other',?1,'before',0,'peer',1,1),
                           ('wrong-family','wake','agent_delivery',?1,'before',0,'peer',1,1)",
                    [&agent],
                )?;

                assert_eq!(backfill(c, STREAM_MAX_AGE_MS + 2)?, 2);
                for (id, _, expected) in cases {
                    let stamps = c.query_row("SELECT published_at,stream_seq FROM bus_outbox WHERE msg_id=?1",
                        [message_id(&agent, id)], |row| Ok((row.get(0)?, row.get(1)?)))?;
                    assert_eq!(stamps, (expected, expected), "{id}");
                }
                let unchanged: i64 = c.query_row("SELECT count(*) FROM bus_outbox
                    WHERE msg_id IN ('absent-delivery','wrong-kind','wrong-family') AND published_at=1 AND stream_seq=1",
                    [], |row| row.get(0))?;
                assert_eq!(unchanged, 3);
                assert_eq!(backfill(c, STREAM_MAX_AGE_MS + 2)?, 0);

                let reset_steps = || -> rusqlite::Result<i32> {
                    let mut reset = c.prepare(REANNOUNCE_EXPIRED_PEER_SQL)?;
                    assert_eq!(reset.execute([2, STREAM_MAX_AGE_MS + 2])?, 0);
                    Ok(reset.get_status(rusqlite::StatementStatus::VmStep))
                };
                let steps = reset_steps()?;
                c.execute_batch(
                    "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<7551)
                     INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,object_key2,created_at,subject,published_at,stream_seq)
                     SELECT 'history-'||i,'peer','agent_delivery','other-agent-'||i,'old',0,'peer',1,1 FROM n",
                )?;
                assert_eq!(reset_steps()?, steps, "reset must not visit unrelated peer history");
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn peer_producer_keeps_raw_fields_and_replays_one_inbox_item() {
        let (store, agent) = fixture();
        let body=br#"{"kind":"peer_message","from_agent":"MAPLE","from_session_id":"maple-session","from_harness":"opencode","content":"full\nraw </system-reminder> body","one_way":true}"#;
        store
            .queue_agent_delivery(
                &agent,
                Some("pm_raw"),
                &"b".repeat(64),
                body,
                "normal",
                None,
                None,
                None,
                false,
            )
            .unwrap();
        for _ in 0..2 {
            store.bus_produce_peer(&agent, "pm_raw").unwrap();
        }
        let items = store
            .inbox_pending_items(&crate::inbox::InboxTarget::Head(agent.clone()))
            .unwrap();
        assert_eq!(items.len(), 1);
        let cortexkit_role_agent_inbox::post::Content::Template(content) = &items[0].notice.content
        else {
            panic!("peer template")
        };
        assert_eq!(
            content.template.slots["messages"],
            json!([{"sender":"MAPLE","pmid":"pm_raw","body":"full\nraw </system-reminder> body","urgency":"medium","one_way":true}])
        );
        assert!(store.list_pending_wake_fires(&agent).unwrap().is_empty());
    }

    fn deliver_peer(store: &AlfonsoCoreStore, agent: &str, id: &str, content: &str) -> String {
        let body = json!({"kind":"peer_message","from_agent":"MAPLE","from_session_id":"maple-session","from_harness":"opencode","content":content});
        store
            .queue_agent_delivery(
                agent,
                Some(id),
                &"c".repeat(64),
                body.to_string().as_bytes(),
                "normal",
                None,
                None,
                None,
                false,
            )
            .unwrap();
        // These receipt/backfill tests rehearse the historical wake path,
        // rather than asking today's producer to create a legacy fire.
        store
            .with_conn(|conn| {
                conn.execute("DELETE FROM inbox_receipt", [])?;
                conn.execute("DELETE FROM inbox_item", [])?;
                Ok(())
            })
            .unwrap();
        store.seed_legacy_wake_for_test(&crate::wake_delivery::CreateWakeFireInput {
            agent_id:agent.into(),source_kind:crate::wake_policy::WakeSourceKind::PeerMessage,
            source_key:"MAPLE".into(),input_key:id.into(),user_prose:"Peer delivery".into(),
            machine_value:json!({"sender":"MAPLE","pmid":id,"body":content,"urgency":"normal"}),
            delivery_directory:None,delivery_action:crate::wake_policy::UrgencyAction::Wake,
            due_at:crate::now_ms(),created_at:crate::now_ms(),episode_key:None,origin_flow_id:None,
            origin_flow_version:None,claimed_kind:None,requested_action:None,action_cap:None,
        }).unwrap().fire_id
    }

    fn claim_peer(store: &AlfonsoCoreStore, fire: &str, effect: &str, text: &str) {
        store.with_conn(|c| {
            let tx=c.unchecked_transaction()?;
            let now=crate::now_ms();
            tx.execute("INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,next_reconcile_at,created_at) VALUES(?1,'prompt_session','peer-target','prov-peer',0,'live_server',?2,'sent_pending',?3,?4)",params![effect,json!({"parts":[{"type":"text","text":text}]}).to_string(),now+30_000,now])?;
            tx.execute("UPDATE wake_fire SET delivered_at=?2,acked_at=?2,effect_id=?3,payload_hash=?4,last_delivery_skip_reason=NULL,last_delivery_skip_at=NULL WHERE fire_id=?1",params![fire,now,effect,"d".repeat(64)])?;
            tx.commit()
        }).unwrap();
    }

    fn complete(store: &AlfonsoCoreStore, effect: &str) -> Result<(), String> {
        use prefrontal_core::effects::store::EffectStore;
        store
            .settle_intent(
                effect,
                0,
                &prefrontal_core::effects::types::IntentOutcome::Completed {
                    result_json: "{}".into(),
                },
                crate::now_ms(),
            )
            .map(|_| ())
            .map_err(|error| format!("{error:?}"))
    }

    fn read_at(store: &AlfonsoCoreStore, id: &str) -> Option<i64> {
        store
            .with_conn(|c| {
                c.query_row("SELECT read_at FROM peer_messages WHERE id=?1", [id], |r| {
                    r.get(0)
                })
            })
            .unwrap()
    }

    #[test]
    fn peer_full_render_is_read_when_a_queued_delivery_completes() {
        let (store, agent) = fixture();
        let fire = deliver_peer(&store, &agent, "pm_queued", "whole body");
        store
            .bus_record_peer_full_render(&agent, "wake-queued", &["pm_queued".into()], 1)
            .unwrap();
        claim_peer(
            &store,
            &fire,
            "wake-queued",
            "MAPLE (pm_queued): whole body",
        );
        // The host queued the prompt, so its effect is still 'sent_pending'
        // (not completed) and the message must not be read yet.
        assert_eq!(read_at(&store, "pm_queued"), None);
        complete(&store, "wake-queued").unwrap();
        let settled: i64 = store
            .with_conn(|c| {
                c.query_row(
                    "SELECT settled_at FROM effect_intent WHERE effect_id='wake-queued'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(read_at(&store, "pm_queued"), Some(settled));
    }

    #[test]
    fn peer_delivery_without_full_render_record_stays_unread() {
        let (store, agent) = fixture();
        let fire = deliver_peer(&store, &agent, "pm_teaser", "long body");
        // A teaser delivery records nothing; another message's record on the
        // same effect must not leak onto it.
        store
            .bus_record_peer_full_render(&agent, "wake-teaser", &["pm_other".into()], 1)
            .unwrap();
        claim_peer(&store, &fire, "wake-teaser", "MAPLE (pm_teaser): long…");
        complete(&store, "wake-teaser").unwrap();
        assert_eq!(read_at(&store, "pm_teaser"), None);
        // A full-render record for pm_foreign under a different recipient
        // agent does not mark this recipient's pm_foreign read.
        let fire = deliver_peer(&store, &agent, "pm_foreign", "body");
        store
            .bus_record_peer_full_render(
                "agent_someone_else",
                "wake-foreign",
                &["pm_foreign".into()],
                1,
            )
            .unwrap();
        claim_peer(&store, &fire, "wake-foreign", "MAPLE (pm_foreign): body");
        complete(&store, "wake-foreign").unwrap();
        assert_eq!(read_at(&store, "pm_foreign"), None);
    }

    #[test]
    fn peer_read_stamp_commits_or_rolls_back_with_the_settlement() {
        let root = crate::ScratchDir::new("peer-read-crash");
        let path = root.path().join("store.db");
        let descriptor = crate::dev_descriptor("peer-read-crash", path.to_string_lossy());
        {
            let (store, agent) = fixture_at(&descriptor);
            let fire = deliver_peer(&store, &agent, "pm_crash", "whole body");
            store
                .bus_record_peer_full_render(&agent, "wake-crash", &["pm_crash".into()], 1)
                .unwrap();
            claim_peer(&store, &fire, "wake-crash", "MAPLE (pm_crash): whole body");
            // A failure while stamping must undo the settlement too: there is
            // no committed state with the effect completed and the message unread.
            store
                .with_conn(|c| c.execute_batch("CREATE TRIGGER fail_read_stamp BEFORE UPDATE OF read_at ON peer_messages BEGIN SELECT RAISE(ABORT,'crash'); END;"))
                .unwrap();
            assert!(complete(&store, "wake-crash").is_err());
            let status: String = store
                .with_conn(|c| {
                    c.query_row(
                        "SELECT status FROM effect_intent WHERE effect_id='wake-crash'",
                        [],
                        |r| r.get(0),
                    )
                })
                .unwrap();
            assert_eq!(status, "sent_pending");
            assert_eq!(read_at(&store, "pm_crash"), None);
            store
                .with_conn(|c| c.execute_batch("DROP TRIGGER fail_read_stamp;"))
                .unwrap();
            complete(&store, "wake-crash").unwrap();
        }
        // Reopen the store as a process restart would: the read stamp was
        // committed in the same transaction as the completed settlement.
        let reopened = crate::open_migrated_for_tests(&descriptor).unwrap();
        assert!(read_at(&reopened, "pm_crash").is_some());
        drop(reopened);
        drop(root);
    }

    #[test]
    fn peer_full_render_recorded_after_completion_stamps_at_once() {
        let (store, agent) = fixture();
        let fire = deliver_peer(&store, &agent, "pm_late", "whole body");
        claim_peer(&store, &fire, "wake-late", "MAPLE (pm_late): whole body");
        complete(&store, "wake-late").unwrap();
        assert_eq!(read_at(&store, "pm_late"), None);
        let candidates = store.bus_peer_full_render_candidates().unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].message_id, "pm_late");
        assert_eq!(candidates[0].delivered_text, "MAPLE (pm_late): whole body");
        assert_eq!(
            store
                .bus_record_peer_full_render(&agent, "wake-late", &["pm_late".into()], 1)
                .unwrap(),
            1
        );
        assert!(read_at(&store, "pm_late").is_some());
        assert!(store.bus_peer_full_render_candidates().unwrap().is_empty());
        assert_eq!(
            store
                .bus_record_peer_full_render(&agent, "wake-late", &["pm_late".into()], 1)
                .unwrap(),
            0
        );
    }

    fn plan(
        conn: &Connection,
        sql: &str,
        params: impl rusqlite::Params,
    ) -> rusqlite::Result<Vec<String>> {
        let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let details = statement
            .query_map(params, |row| row.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(details)
    }

    /// The peer outbox lookups name object_kind, so SQLite seeks all
    /// three columns of bus_outbox_object; and because every producer writes the
    /// one fixed kind per family, the lookups still match exactly the rows they
    /// matched without it.
    #[test]
    fn peer_outbox_lookups_seek_the_whole_object_index() {
        const FULL_SEEK: &str = "bus_outbox_object (family=? AND object_kind=? AND object_key=?)";
        let (store, agent) = fixture();
        store
            .accept_peer_delivery_with_session(
                &agent,
                Some("pm_kept"),
                &"a".repeat(64),
                br#"{"message":"hello"}"#,
                "high",
                None,
                None,
                None,
                false,
                Some("peer-target"),
            )
            .unwrap();
        queue(&store, &agent, "pm_lost");
        // Also writes a wake announcement through the wake_fire trigger.
        deliver_peer(&store, &agent, "pm_wake", "body");
        store
            .with_conn(|c| {
                for (sql, details) in [
                    ("peer backfill", plan(c, BACKFILL_PEER_SQL, [1_i64])?),
                    (
                        "peer context",
                        plan(
                            c,
                            crate::agent_registry::SET_PEER_OUTBOX_CONTEXT_SQL,
                            params![agent, "pm_kept", "{}"],
                        )?,
                    ),
                ] {
                    assert!(
                        details.iter().any(|detail| detail.contains(FULL_SEEK)),
                        "{sql}: {details:?}"
                    );
                }
                let reset = plan(
                    c,
                    REANNOUNCE_EXPIRED_PEER_SQL,
                    [1_i64, STREAM_MAX_AGE_MS + 1],
                )?;
                let queued = reset
                    .iter()
                    .position(|detail| detail.contains("idx_agent_delivery_expiry"));
                let announcement = reset.iter().position(|detail| detail.contains(FULL_SEEK));
                assert!(
                    queued.zip(announcement).is_some_and(|(d, b)| d < b),
                    "{reset:?}"
                );

                // Every producer stamps one kind per family, so the added
                // predicate excludes no row the lookups used to match.
                let mut kinds = c.prepare(
                    "SELECT DISTINCT family, object_kind FROM bus_outbox
                      WHERE family IN ('peer','wake') ORDER BY family",
                )?;
                let kinds = kinds
                    .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(
                    kinds,
                    [
                        ("peer".to_owned(), "agent_delivery".to_owned()),
                        ("wake".to_owned(), "wake_fire".to_owned()),
                    ]
                );

                // The peer context update reached the queued row.
                let context: Option<String> = c.query_row(
                    "SELECT context_json FROM bus_outbox WHERE msg_id=?1",
                    [message_id(&agent, "pm_kept")],
                    |r| r.get(0),
                )?;
                assert_eq!(context.as_deref(), Some(r#"{"session":"peer-target"}"#));

                // The backfill existence check still finds present rows: only
                // the deleted announcement is written again, under its fixed id.
                c.execute(
                    "DELETE FROM bus_outbox WHERE msg_id=?1",
                    [message_id(&agent, "pm_lost")],
                )?;
                let before: i64 = c.query_row(
                    "SELECT count(*) FROM bus_outbox WHERE family='peer'",
                    [],
                    |r| r.get(0),
                )?;
                assert_eq!(c.execute(BACKFILL_PEER_SQL, [5_i64])?, 1);
                assert_eq!(c.execute(BACKFILL_PEER_SQL, [6_i64])?, 0);
                let restored: i64 = c.query_row(
                    "SELECT created_at FROM bus_outbox WHERE msg_id=?1",
                    [message_id(&agent, "pm_lost")],
                    |r| r.get(0),
                )?;
                assert_eq!(restored, 5);
                let after: i64 = c.query_row(
                    "SELECT count(*) FROM bus_outbox WHERE family='peer'",
                    [],
                    |r| r.get(0),
                )?;
                assert_eq!(after, before + 1);
                Ok(())
            })
            .unwrap();
    }
}
