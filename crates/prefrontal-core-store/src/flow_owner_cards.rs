//! File what Automations says about a local head's approval cards, without attributing it to a
//! single flow.
use crate::inbox::{CoreNoticeOutcome, InboxTarget, HEAD_ROLE_SQL};
use crate::{AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::json;

#[derive(Debug, PartialEq, Eq)]
pub enum OwnerCardsOutcome {
    Recorded,
    UnknownAgent,
    Moving,
    Retired,
    NotLocal,
    InboxRefused(String),
}

fn unavailable(conn: &Connection, agent_id: &str) -> rusqlite::Result<Option<OwnerCardsOutcome>> {
    let agent = conn
        .prepare_cached(&format!(
            "SELECT terminal_reason IS NOT NULL, {HEAD_ROLE_SQL},
                COALESCE(residence_state IN ('migrating','forced_flip_pending'), 0)
                OR EXISTS(SELECT 1 FROM residence_flip WHERE agent_id=?1
                    AND phase NOT IN ('completed','quarantined','failed'))
                OR EXISTS(SELECT 1 FROM entorhinal_residence WHERE agent_id=?1 AND moving=1)
             FROM agent WHERE agent_id=?1"
        ))?
        .query_row([agent_id], |row| {
            Ok((
                row.get::<_, bool>(0)?,
                row.get::<_, bool>(1)?,
                row.get::<_, bool>(2)?,
            ))
        })
        .optional()?;
    let Some((retired, head, moving)) = agent else {
        return Ok(Some(OwnerCardsOutcome::UnknownAgent));
    };
    if retired {
        return Ok(Some(OwnerCardsOutcome::Retired));
    }
    if moving
        || crate::agent_move::reserved(conn, agent_id)?
        || crate::agent_move::frozen(conn, agent_id)?
    {
        return Ok(Some(OwnerCardsOutcome::Moving));
    }
    if !head
        || !crate::residence_session::board_resides_locally(conn, agent_id)?
        || crate::entorhinal_residence::not_held_here(conn, agent_id)?
    {
        return Ok(Some(OwnerCardsOutcome::NotLocal));
    }
    Ok(None)
}

impl AlfonsoCoreStore {
    pub fn commit_flow_owner_cards(
        &self,
        notice_id: &str,
        agent_id: &str,
        text: String,
        attention: Attention,
        now: i64,
    ) -> Result<OwnerCardsOutcome, CoreStoreError> {
        self.with_conn(|conn| {
            // Residence can change concurrently with delivery. Check it in the same
            // transaction as the inbox item and the durable delivery receipt.
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let key = json!(["flow.owner_cards", notice_id]).to_string();
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM flow_sink_receipt WHERE request_key=?1)",
                [&key],
                |row| row.get::<_, bool>(0),
            )? {
                return Ok(OwnerCardsOutcome::Recorded);
            }
            if let Some(outcome) = unavailable(&tx, agent_id)? {
                return Ok(outcome);
            }
            let digest = blake3::hash(text.as_bytes()).to_hex().to_string();
            let source = json!({
                "notice_id": notice_id,
                "full_text": text,
                "wake_policy": {"source_kind": "flow", "source_key": "flow_owner_notice"},
            });
            let result = crate::inbox::adopt_e::insert_owner_notice_tx(
                &tx,
                &InboxTarget::Head(agent_id.to_owned()),
                format!("flow_owner_cards:{notice_id}"),
                None,
                text,
                r#"flow(action="list")"#.into(),
                source,
                attention,
                now,
            )?;
            match result {
                CoreNoticeOutcome::Inserted { .. } => {}
                CoreNoticeOutcome::Refused { code } => {
                    return Ok(OwnerCardsOutcome::InboxRefused(code));
                }
                CoreNoticeOutcome::Unresolved { reason } => {
                    return Ok(OwnerCardsOutcome::InboxRefused(reason.into()));
                }
            }
            tx.execute(
                "INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at)
                 VALUES(?1,?2,'{\"accepted\":true}',?3)",
                params![key, digest, now],
            )?;
            tx.commit()?;
            Ok(OwnerCardsOutcome::Recorded)
        })
    }
}
