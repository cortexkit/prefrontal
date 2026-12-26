//! The peer messages behind the wakes that a moving Fonso still has to get.
//!
//! A wake shows a preview, and tells the Fonso to read or answer the message by its
//! id. That needs the message itself, which only the computer that accepted it has.
//! The other messages the Fonso ever got stay there.

use std::collections::BTreeSet;

use rusqlite::{params, Connection, Transaction};

use super::MoveHeader;
use crate::fed_handoff::{self, PortablePeerMessage};
use crate::inbox::PEER_MESSAGE;

#[cfg(test)]
mod tests;

/// The messages that the inbox items among the carried `members` name.
pub(super) fn export(
    c: &Connection,
    agent: &str,
    members: &[(&'static str, String)],
) -> rusqlite::Result<Vec<PortablePeerMessage>> {
    let mut ids = BTreeSet::new();
    let mut named = c.prepare_cached(
        "SELECT m.value FROM inbox_item i, json_each(i.source_json,'$.message_ids') m
         WHERE i.item_id=json_extract(?1,'$[0]') AND i.family=?2 AND m.type='text'",
    )?;
    for (_, item) in members.iter().filter(|(table, _)| *table == "inbox_item") {
        for id in named.query_map(params![item, PEER_MESSAGE], |r| r.get::<_, String>(0))? {
            ids.insert(id?);
        }
    }
    let mut messages = Vec::new();
    for id in ids {
        // A notice can use the same form without a stored message behind it.
        if let Some((message, _)) = fed_handoff::portable_peer_message(c, agent, &id)? {
            messages.push(message);
        }
    }
    Ok(messages)
}

/// Store the messages whose wake waits here now. One that this computer already has
/// stays as it is, with what is known here about its delivery.
pub(super) fn arrive(tx: &Transaction<'_>, header: &MoveHeader) -> rusqlite::Result<()> {
    let agent = &header.agent_id;
    let mut waits = tx.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM inbox_peer_message m JOIN inbox_item i USING(item_id)
            WHERE m.recipient_agent_id=?1 AND m.message_id=?2 AND i.state='pending')",
    )?;
    for message in &header.peer_messages {
        if waits.query_row(params![agent, message.pmid], |r| r.get(0))? {
            fed_handoff::insert_peer_message(tx, agent, message)?;
        }
    }
    Ok(())
}

/// Both computers keep the header of a package for good. The messages in it must not
/// outlive their own retention that way.
pub(super) fn forget(tx: &Transaction<'_>, cut: &str) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE agent_move_cut SET header_json=json_remove(header_json,'$.peer_messages') WHERE cut_id=?1",
        [cut],
    )?;
    Ok(())
}
