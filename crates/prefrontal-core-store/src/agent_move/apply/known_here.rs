//! What this computer holds of a Fonso that lives on another one.
//!
//! Others go on writing to such a Fonso here. A computer keeps the messages it
//! accepted for the Fonso, and the person can turn on its do not disturb from any
//! computer. None of this is the Fonso's own state, so it doesn't stand in the way
//! when the Fonso moves here: the import makes room for the carried rows.
//! No message may get lost by that, and none may arrive twice.

use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::Value;

use super::{invalid, key, matches, null, text, CarriedRow};
use crate::{agent_move::remove, fed_handoff, inbox::PEER_MESSAGE};

#[cfg(test)]
mod tests;

/// What the rows already here change about the carried ones.
#[derive(Default)]
pub(super) struct KnownHere {
    /// Carried items that the Fonso has read on this computer.
    pub read: BTreeSet<String>,
    /// Carried items of which a newer edition waits here.
    pub outdated: BTreeSet<String>,
    /// When the open do-not-disturb episode here began, if there is one. It
    /// takes the place of the carried episode.
    pub dnd_started_at_ms: Option<i64>,
}

/// Make room for the carried `rows` of `agent`, before any of them is written.
pub(super) fn make_room(
    tx: &Transaction<'_>,
    agent: &str,
    rows: &[CarriedRow],
    now: i64,
) -> rusqlite::Result<KnownHere> {
    let mut known = KnownHere::default();
    let of = |table: &'static str| rows.iter().filter(move |row| row.table.name == table);
    for item in of("inbox_item") {
        fed_handoff::settle_carried_copy(tx, text(&item.values, "idempotency_key")?, now)?;
    }
    for receipt in of("inbox_receipt") {
        if read_here(tx, receipt, now)? {
            known
                .read
                .insert(text(&receipt.values, "item_id")?.to_owned());
        }
    }
    for item in of("inbox_item").filter(|item| !null(&item.values, "replace_key")) {
        let id = text(&item.values, "item_id")?;
        if !known.read.contains(id) && newer_edition_waits(tx, item, now)? {
            known.outdated.insert(id.to_owned());
        }
    }
    deliveries(tx, agent, of("agent_delivery"), now)?;
    if unused_configuration(tx, agent)? {
        tx.execute("DELETE FROM agent_configuration WHERE agent_id=?1", [agent])?;
    }

    // The Fonso's home knows its settings best.
    for row in of("inbox_dnd_layer").chain(of("inbox_move_hold_claim")) {
        tx.execute(
            &format!(
                "DELETE FROM {} WHERE {}",
                row.table.name,
                row.table.key_predicate()
            ),
            [&row.key],
        )?;
    }
    for policy in of("wake_policy") {
        tx.execute(
            "DELETE FROM wake_policy WHERE json_array(scope_kind,scope_key,source_kind,source_key)=?1
               AND scope_kind='agent' AND scope_key=?2",
            params![
                key(&policy.values, "scope_kind,scope_key,source_kind,source_key")?,
                agent
            ],
        )?;
    }
    for episode in of("inbox_dnd_interval") {
        let started = episode.values["started_at_ms"]
            .as_i64()
            .ok_or_else(|| invalid("missing start of the carried do-not-disturb episode"))?;
        // Messages get back the time an episode took from them. The earlier start
        // is right for those of both computers; the later one would let some
        // expire too early.
        known.dnd_started_at_ms = tx
            .query_row(
                "UPDATE inbox_dnd_interval SET started_at_ms=min(started_at_ms,?2),move_hold_only=0
                 WHERE agent_id=?1 AND ended_at_ms IS NULL RETURNING started_at_ms",
                params![agent, started],
                |r| r.get(0),
            )
            .optional()?;
    }
    Ok(known)
}

/// Whether this computer has a configuration for the Fonso that nobody chose and
/// nothing depends on. An older version converted the personas of all Fonsos in
/// the shared registry and wrote such a row for those that live elsewhere too. A
/// choice of the person, or a flow that may be on because of the row, still
/// refuses the move.
pub(super) fn unused_configuration(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_configuration WHERE agent_id=?1 AND updated_by='system')
            AND NOT EXISTS(SELECT 1 FROM agent_configuration_item WHERE agent_id=?1)
            AND NOT EXISTS(SELECT 1 FROM agent_configuration_request WHERE agent_id=?1)
            AND NOT EXISTS(SELECT 1 FROM agent_catalog_flow_desired WHERE agent_id=?1)
            AND NOT EXISTS(SELECT 1 FROM agent_catalog_flow_outcome WHERE agent_id=?1)",
        [agent],
        |r| r.get(0),
    )
}

/// Settle the case that an earlier post here used the key of a carried item.
/// `true` when both are the same post and the Fonso has read it here. Otherwise
/// the receipt is free for the carried item, which still waits.
fn read_here(tx: &Transaction<'_>, receipt: &CarriedRow, now: i64) -> rusqlite::Result<bool> {
    let predicate = receipt.table.key_predicate();
    let earlier: Option<(String, String)> = tx
        .query_row(
            &format!("SELECT item_id,equality_hash FROM inbox_receipt WHERE {predicate}"),
            [&receipt.key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((item, hash)) = earlier else {
        return Ok(false);
    };
    let (state, family): (String, String) = tx.query_row(
        "SELECT state,family FROM inbox_item WHERE item_id=?1",
        [&item],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    // The key of a peer message names the message. Its hash also covers the time
    // it was accepted, which differs when a sender repeated it here.
    if family == PEER_MESSAGE || hash == text(&receipt.values, "equality_hash")? {
        if state == "landed" {
            return Ok(true);
        }
        withdraw(tx, &item, &state, now)?;
    }
    tx.execute(
        &format!("DELETE FROM inbox_receipt WHERE {predicate}"),
        [&receipt.key],
    )?;
    Ok(false)
}

/// Of two waiting items with the same replace key only the newer one counts, as
/// if both had been posted on one computer.
fn newer_edition_waits(
    tx: &Transaction<'_>,
    carried: &CarriedRow,
    now: i64,
) -> rusqlite::Result<bool> {
    let waiting: Option<(String, i64)> = tx
        .query_row(
            "SELECT item_id,created_at_ms FROM inbox_item
             WHERE principal=json_extract(?1,'$[0]') AND delegated_source=json_extract(?1,'$[1]')
               AND target_kind=json_extract(?1,'$[2]') AND target_id=json_extract(?1,'$[3]')
               AND replace_key=json_extract(?1,'$[4]') AND state='pending'",
            [key(
                &carried.values,
                "principal,delegated_source,target_kind,target_id,replace_key",
            )?],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((item, created)) = waiting else {
        return Ok(false);
    };
    if carried.values["created_at_ms"]
        .as_i64()
        .is_some_and(|carried| carried < created)
    {
        return Ok(true);
    }
    retire_replaced(tx, &item, now)?;
    Ok(false)
}

/// Keep an item from reaching the Fonso, because the carried rows already have it.
fn withdraw(tx: &Transaction<'_>, item: &str, state: &str, now: i64) -> rusqlite::Result<()> {
    match state {
        "pending" => retire_replaced(tx, item, now),
        "handed_off" => fed_handoff::settle_carried_item(tx, item, now),
        _ => Ok(()),
    }
}

fn retire_replaced(tx: &Transaction<'_>, item: &str, now: i64) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE inbox_item SET state='retired',retired_reason='replaced',terminal_at_ms=?2
         WHERE item_id=?1 AND state='pending'",
        params![item, now],
    )?;
    Ok(())
}

/// Every computer numbers the messages it accepts for a Fonso from zero, so the
/// numbers of two computers overlap. The carried rows keep theirs, and those
/// accepted here follow in their order. A message that both know is one message;
/// the row of the Fonso's home says what became of it.
fn deliveries<'a>(
    tx: &Transaction<'_>,
    agent: &str,
    carried: impl Iterator<Item = &'a CarriedRow>,
    now: i64,
) -> rusqlite::Result<()> {
    let mut last_carried: Option<i64> = None;
    for row in carried {
        let message = text(&row.values, "delivery_id")?;
        if tx.execute(
            "DELETE FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
            params![agent, message],
        )? != 0
        {
            remove::clear_local_dependents(tx, row.table.name, &row.values, now)?;
            if matches(&row.values, "state", "accepted_delivered") {
                delivered_at_home(tx, agent, message, now)?;
            }
        }
        last_carried = last_carried.max(row.values.get("committed_order").and_then(Value::as_i64));
    }
    let last_here: Option<i64> = tx.query_row(
        "SELECT max(committed_order) FROM agent_delivery WHERE agent_id=?1",
        [agent],
        |r| r.get(0),
    )?;
    if let (Some(carried), Some(here)) = (last_carried, last_here) {
        // Above every number in use, so that no two rows share one in between.
        tx.execute(
            "UPDATE agent_delivery SET committed_order=committed_order+?2
             WHERE agent_id=?1 AND committed_order IS NOT NULL",
            params![agent, carried.max(here) + 1],
        )?;
    }
    Ok(())
}

/// A sender repeated a message here that the Fonso already got at its home. An
/// older item that bundles several messages stays: the others may be new.
fn delivered_at_home(
    tx: &Transaction<'_>,
    agent: &str,
    message: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let waiting = tx
        .prepare_cached(
            "SELECT i.item_id,i.state FROM inbox_peer_message m JOIN inbox_item i USING(item_id)
             WHERE m.recipient_agent_id=?1 AND m.message_id=?2
               AND json_array_length(i.source_json,'$.message_ids')=1",
        )?
        .query_map([agent, message], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<Vec<(String, String)>>>()?;
    for (item, state) in waiting {
        withdraw(tx, &item, &state, now)?;
    }
    tx.execute(
        "UPDATE peer_messages SET delivered_at=coalesce(delivered_at,?3)
         WHERE id=?2 AND recipient_agent_id=?1 AND discarded_at IS NULL",
        params![agent, message, now],
    )?;
    Ok(())
}
