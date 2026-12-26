//! A Fonso that the person took back to this computer. That happens when the
//! computer it had moved to is lost, so no package brings its data here.

use rusqlite::{params, OptionalExtension, Transaction};

use crate::inbox::{insert_core_notice_tx, CoreNotice, InboxTarget};
use crate::runner_head_typed::discard_candidates_conn;
use crate::{AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_agent_inbox::post::Attention;

impl AlfonsoCoreStore {
    /// End the departure of `agent` from this computer, so that it can start
    /// here with a new chat. `epoch` is the generation of the claim that took
    /// the Fonso back. Nothing changes when it isn't above the one at which the
    /// Fonso left, or while a package is being taken in.
    pub(crate) fn end_departure_on_take(
        &self,
        tx: &Transaction<'_>,
        agent: &str,
        epoch: i64,
        now: i64,
    ) -> rusqlite::Result<()> {
        let departure: Option<(String, Option<String>)> = tx
            .prepare_cached(
                "SELECT t.cut_id, nullif(t.destination_machine_id,'') FROM agent_move_tombstone t
                 JOIN agent_move_cut c ON c.cut_id=t.cut_id
                 WHERE t.agent_id=?1 AND json_extract(c.header_json,'$.entorhinal_epoch')<?2
                   AND NOT EXISTS(SELECT 1 FROM agent_move_incoming WHERE agent_id=?1 AND phase<>'done')",
            )?
            .query_row(params![agent, epoch], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        let Some((cut, destination)) = departure else {
            return Ok(());
        };
        // An archive, or a change during the move, leaves the binding of the old
        // chat here. Its runner refuses that chat since the Fonso left.
        let candidates = discard_candidates_conn(tx, agent)?;
        tx.execute("DELETE FROM runner_head_binding WHERE agent_id=?1", [agent])?;
        candidates.collect_unreferenced(tx)?;
        // The items that stayed were also carried away, and may have been
        // delivered there. Only the departure kept them from being sent here.
        let retired = tx.prepare_cached(
             "UPDATE inbox_item SET state='retired', retired_reason='obsolete', terminal_at_ms=?2
             WHERE target_kind='head' AND target_id=?1 AND state='pending'
               AND EXISTS(SELECT 1 FROM agent_move_kept k
                    WHERE k.table_name='inbox_item' AND k.row_key=json_array(inbox_item.item_id))
             RETURNING item_id",
        )?.query_map(params![agent, now], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        tx.execute(
            "DELETE FROM agent_move_tombstone WHERE agent_id=?1",
            [agent],
        )?;
        self.reconcile_catalog_move(tx, agent, now)?;
        if !retired.is_empty() {
            let computer = if let Some(destination) = destination {
                crate::entorhinal_residence::computer_names(tx)?
                    .remove(&destination)
                    .unwrap_or(destination)
            } else {
                "the other computer".into()
            };
            let mut text = format!(
                "{} messages that waited for you on {computer} may have been delivered there before you came back here. If something seems to be missing, ask the senders.",
                retired.len()
            );
            let items = serde_json::json!(retired).to_string();
            let names = tx
                .prepare_cached(
                    "WITH items AS (SELECT value AS item_id FROM json_each(?1)), senders AS (
                        SELECT i.principal FROM items JOIN inbox_item i USING(item_id)
                        UNION
                        SELECT p.sender_agent_id FROM items JOIN inbox_peer_message m USING(item_id)
                            JOIN peer_messages p ON p.id=m.message_id AND p.recipient_agent_id=m.recipient_agent_id
                     ) SELECT DISTINCT a.name FROM senders s JOIN agent a ON a.agent_id=s.principal
                       WHERE a.name<>'' ORDER BY a.name LIMIT 5",
                )?
                .query_map([items], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if !names.is_empty() {
                text.push_str(&format!(" ({})", names.join(", ")));
            }
            let notice = CoreNotice {
                family: "agent_move_taken_back",
                idempotency_key: format!("agent_move_taken_back:{cut}"),
                text,
                read_more: String::new(),
                source: serde_json::json!({"cut_id": cut}),
                template: None,
                slots: Default::default(),
                replace_key: None,
                attention: Attention::Wake,
            };
            insert_core_notice_tx(tx, &InboxTarget::Head(agent.into()), &notice, now)?;
        }
        Ok(())
    }

    /// The cut with which the agent last left this computer.
    pub fn agent_move_last_departure(&self, agent: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT r.cut_id FROM agent_move_release r JOIN agent_move_cut c ON c.cut_id=r.cut_id
                 WHERE c.agent_id=?1 ORDER BY r.rowid DESC LIMIT 1",
                [agent],
                |row| row.get(0),
            )
            .optional()
        })
    }
}
