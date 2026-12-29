//! Delivery decisions are durable; the presence that produced them is not.

use std::sync::Arc;

use rusqlite::{functions::FunctionFlags, params, Connection, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub type PresenceRouter = Arc<dyn Fn(&str, &str) -> String + Send + Sync>;

#[derive(Debug, serde::Serialize)]
pub struct PresenceDelivery {
    pub id: String,
    pub deliver: String,
    pub decided_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AskPresenceTarget {
    ThreadEntry(usize),
    Revision(i64),
    /// The round of a card that the decision is for. A decision for an earlier
    /// round than the card's newest one comes too late and isn't recorded.
    CardRound(u32),
    /// An ask's review notice already has a committed presence decision.
    ReviewNotice(i64),
}

const ASK_OWNER: &str = "SELECT COALESCE(q.head_agent_id, (
    SELECT CASE WHEN count(*)=1 THEN min(a.agent_id) END FROM agent a
    WHERE a.terminal_reason IS NULL AND json_extract(a.residence_address_json,'$.session') =
        COALESCE((SELECT t.parent_session_id FROM manager_task t WHERE t.session_id=q.asker_session_id), q.asker_session_id)
)) FROM ask_requests q WHERE q.request_id=?1";

pub(crate) fn register(conn: &Connection, router: PresenceRouter) -> rusqlite::Result<()> {
    conn.create_scalar_function(
        "ck_presence_delivery",
        2,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let kind = ctx.get::<String>(0)?;
            let agent = ctx.get::<Option<String>>(1)?.unwrap_or_default();
            let delivery = router(&kind, &agent);
            if !matches!(delivery.as_str(), "desktop" | "phone" | "none") {
                return Err(rusqlite::Error::InvalidQuery);
            }
            Ok(delivery)
        },
    )
}

pub(crate) fn register_unknown(conn: &Connection) -> rusqlite::Result<()> {
    register(conn, Arc::new(|_, _| "phone".into()))
}

pub(crate) fn install_triggers(conn: &Connection) -> rusqlite::Result<()> {
    // The router belongs to the single writer connection, not the schema. Raw
    // migration/fixture connections have no runtime router and retain phone.
    let owner = ASK_OWNER.replace("?1", "NEW.request_id");
    conn.execute_batch(&format!(
        r#"
        CREATE TEMP TRIGGER IF NOT EXISTS ask_presence_insert AFTER INSERT ON main.ask_requests
        WHEN NEW.recipient_kind='user'
        BEGIN
            UPDATE ask_requests SET deliver=ck_presence_delivery('ask',
                ({owner}))
            WHERE request_id=NEW.request_id AND deliver IS NOT ck_presence_delivery('ask', ({owner}));
        END;
        CREATE TEMP TRIGGER IF NOT EXISTS ask_presence_update
        AFTER UPDATE OF updated_at,head_agent_id,question ON main.ask_requests
        WHEN NEW.recipient_kind='user'
        BEGIN
            UPDATE ask_requests SET deliver=ck_presence_delivery('ask',
                ({owner}))
            WHERE request_id=NEW.request_id AND deliver IS NOT ck_presence_delivery('ask', ({owner}));
        END;
    "#
    ))
}

fn record_delivery_in(
    conn: &Connection,
    kind: &str,
    item: &str,
    agent: &str,
    deliver: &str,
    now_ms: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO push_presence_delivery(kind,item_id,agent_id,deliver,decided_at_ms)
         VALUES (?1,?2,?3,?4,?5) ON CONFLICT(kind,item_id) DO UPDATE SET
         agent_id=excluded.agent_id,deliver=excluded.deliver,decided_at_ms=excluded.decided_at_ms",
        params![kind, item, agent, deliver, now_ms],
    )?;
    Ok(())
}

pub(crate) fn record_ask_delivery_in(
    conn: &Connection,
    item: &str,
    agent: &str,
    deliver: &str,
    now_ms: i64,
) -> rusqlite::Result<()> {
    record_delivery_in(conn, "ask", item, agent, deliver, now_ms)?;
    conn.execute(
        "UPDATE ask_requests SET deliver=?2 WHERE request_id=?1 AND deliver IS NOT ?2",
        params![item, deliver],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Read the recorded destinations, not a new decision from current presence.
    pub fn presence_deliveries(
        &self,
        kind: &str,
        ids: &[String],
    ) -> Result<Vec<PresenceDelivery>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT item_id,deliver,decided_at_ms FROM push_presence_delivery
                 WHERE kind=?1 AND item_id=?2",
            )?;
            let mut seen = std::collections::HashSet::new();
            let mut deliveries = Vec::new();
            for id in ids {
                if !seen.insert(id) {
                    continue;
                }
                if let Some(delivery) = query
                    .query_row(params![kind, id], |row| {
                        Ok(PresenceDelivery {
                            id: row.get(0)?,
                            deliver: row.get(1)?,
                            decided_at_ms: row.get(2)?,
                        })
                    })
                    .optional()?
                {
                    deliveries.push(delivery);
                }
            }
            Ok(deliveries)
        })
    }

    pub fn ask_presence_agent(&self, id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(ASK_OWNER, [id], |row| row.get(0))
                .optional()
                .map(Option::flatten)
        })
    }

    /// The runtime owns the memory-only router. SQLite calls it while stamping
    /// new records, before a watch can read the transaction's committed rows.
    pub fn set_presence_router(&self, router: PresenceRouter) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| register(conn, router))
    }

    pub fn record_presence_delivery(
        &self,
        kind: &str,
        item: &str,
        agent: &str,
        deliver: &str,
        now_ms: i64,
        ask_target: Option<&AskPresenceTarget>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if let Some(AskPresenceTarget::CardRound(round)) = ask_target {
                let late: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM tool_permission_notice
                     WHERE elicitation_id=?1 AND round>?2)",
                    params![item, round],
                    |row| row.get(0),
                )?;
                if late {
                    return Ok(());
                }
            }
            if kind == "ask" {
                record_ask_delivery_in(&tx, item, agent, deliver, now_ms)?;
                match ask_target {
                    Some(AskPresenceTarget::ThreadEntry(index)) => {
                        let path = format!("$[{index}].deliver");
                        let who_path = format!("$[{index}].who");
                        let changed = tx.execute(
                            "UPDATE ask_requests SET thread_json=json_set(thread_json,?2,?3)
                             WHERE request_id=?1 AND json_extract(thread_json,?4)='agent'",
                            params![item, path, deliver, who_path],
                        )?;
                        if changed == 0 {
                            tracing::warn!(item, index, "ask push decision not recorded on the thread: the captured entry is not an agent entry");
                        }
                    }
                    Some(AskPresenceTarget::Revision(revision)) => {
                        tx.execute(
                            "UPDATE ask_requests SET revision_deliver_revision=?2,revision_deliver=?3
                             WHERE request_id=?1 AND revision>=?2
                               AND (revision_deliver_revision IS NULL OR revision_deliver_revision<=?2)",
                            params![item, revision, deliver],
                        )?;
                    }
                    Some(AskPresenceTarget::CardRound(_) | AskPresenceTarget::ReviewNotice(_)) | None => {}
                }
            } else {
                record_delivery_in(&tx, kind, item, agent, deliver, now_ms)?;
            }
            tx.commit_input()
        })
    }

    pub fn record_room_mention_delivery(
        &self,
        room: &str,
        seq: i64,
        deliver: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
            "UPDATE room_events SET deliver=?3 WHERE room_id=?1 AND seq=?2 AND deliver IS NOT ?3",
            params![room, seq, deliver],
        ).map(|_| ())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::ask::store::AskStore;
    use serde_json::json;

    #[test]
    fn notice_presence_kinds_are_durable_through_store_accessors() {
        let scratch = crate::ScratchDir::new("notice-presence-delivery");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "notice-presence-delivery",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        for (kind, item) in [("notice", "notice-1"), ("notice_summary", "notice-summary")] {
            store
                .record_presence_delivery(kind, item, "head", "desktop", 100, None)
                .unwrap();
            store
                .record_presence_delivery(kind, item, "head", "phone", 200, None)
                .unwrap();
            let rows = store
                .presence_deliveries(kind, &[item.into(), item.into()])
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].id, item);
            assert_eq!(rows[0].deliver, "phone");
            assert_eq!(rows[0].decided_at_ms, 200);
        }
    }

    #[test]
    fn presence_ask_decision_is_visible_in_snapshots_and_durable_push_records() {
        let scratch = crate::ScratchDir::new("presence-delivery");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "presence-delivery",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .set_presence_router(Arc::new(|kind, agent| {
                assert_eq!(kind, "ask");
                if agent == "head" { "none" } else { "phone" }.into()
            }))
            .unwrap();
        let input = serde_json::from_value(json!({
            "requestID":"ask_presence", "recipientKind":"user", "askerSessionID":"native",
            "question":"Proceed?", "askedAt":1000,
        }))
        .unwrap();
        let ask = store.record(&input).unwrap();
        store.bind_ask_head_agent(&ask.request_id, "head").unwrap();
        let projection = store
            .with_snapshot(|snapshot| snapshot.ask_wire_projection(&ask))
            .unwrap()
            .unwrap();
        assert_eq!(projection["deliver"], "none");
        store
            .record_presence_delivery("ask", &ask.request_id, "head", "desktop", 2000, None)
            .unwrap();
        assert_eq!(
            store.ask_wire_projection(&ask).unwrap()["deliver"],
            "desktop"
        );
        store.with_read(|conn| {
            let record: (String, String) = conn.query_row(
                "SELECT agent_id,deliver FROM push_presence_delivery WHERE item_id='ask_presence' AND kind='ask'",
                [], |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            assert_eq!(record, ("head".into(), "desktop".into()));
            Ok(())
        }).unwrap();
    }

    #[test]
    fn ask_presence_decisions_are_atomic_and_agent_only() {
        let scratch = crate::ScratchDir::new("ask-presence-atomic");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "ask-presence-atomic",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let input = serde_json::from_value(json!({"requestID":"ask-atomic","recipientKind":"user",
            "askerSessionID":"session-placeholder","question":"placeholder-question","askedAt":1000})).unwrap();
        let ask = store.record(&input).unwrap();
        store
            .request_ask_clarification(&ask.request_id, "placeholder-user", 2000)
            .unwrap();
        store
            .append_ask_context_with_artifacts(
                &ask.request_id,
                "placeholder-agent",
                &[],
                &[],
                0,
                2000,
            )
            .unwrap();
        store
            .record_presence_delivery(
                "ask",
                &ask.request_id,
                "head",
                "desktop",
                3000,
                Some(&AskPresenceTarget::ThreadEntry(0)),
            )
            .unwrap();
        let before = store.ask_wire_projection(&ask).unwrap();
        assert!(before["thread"][0].get("deliver").is_none());
        store.with_conn(|conn| conn.execute_batch("CREATE TEMP TRIGGER fail_thread_delivery
            BEFORE UPDATE OF thread_json ON ask_requests BEGIN SELECT RAISE(ABORT,'test_failure'); END;")).unwrap();
        assert!(store
            .record_presence_delivery(
                "ask",
                &ask.request_id,
                "head",
                "phone",
                4000,
                Some(&AskPresenceTarget::ThreadEntry(1))
            )
            .is_err());
        assert_eq!(store.ask_wire_projection(&ask).unwrap(), before);
        let saved = store
            .presence_deliveries("ask", &[ask.request_id.clone()])
            .unwrap();
        assert_eq!(saved[0].deliver, "desktop");
        assert_eq!(saved[0].decided_at_ms, 3000);
        store
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_thread_delivery;"))
            .unwrap();
        store
            .record_presence_delivery(
                "ask",
                &ask.request_id,
                "head",
                "none",
                5000,
                Some(&AskPresenceTarget::ThreadEntry(1)),
            )
            .unwrap();
        let row = store.ask_wire_projection(&ask).unwrap();
        assert_eq!(row["thread"][1]["deliver"], "none");
        assert_eq!(row["deliver"], "none");
        assert!(row["thread"][0].get("deliver").is_none());
        assert!(row.get("revisionDeliver").is_none());
    }
}
