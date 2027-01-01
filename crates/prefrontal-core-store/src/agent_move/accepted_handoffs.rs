//! The hand-offs from other computers that a moving Fonso has already accepted.
//!
//! A computer that hands a message over repeats it until it hears that it was
//! accepted. If that answer is late and the Fonso moves, the message goes to the
//! new computer under the same id. So the new computer has to know the id, also
//! when the message was finished long before the move. Otherwise it would wake the
//! Fonso a second time for one request.
//!
//! The receiving ledger keeps an ID and last use, but not the Fonso's identity.
//! The inbox items tie each ID to the Fonso and say when its wake was last open.

use std::collections::BTreeMap;

use rusqlite::{params, Connection, Transaction};

use super::MoveHeader;
use crate::fed_handoff;

#[cfg(test)]
pub(super) mod tests;

/// A sender gives up after `RETENTION_MS`. The day more covers clocks that differ
/// and answers that were on their way.
const KEEP_MS: i64 = fed_handoff::RETENTION_MS + 24 * 60 * 60 * 1000;

/// The ids that the agent accepted here or brought along when it moved here, each
/// with the last time its item was still open. An item that waits is open `now`.
pub(super) fn export(
    c: &Connection,
    agent: &str,
    now: i64,
) -> rusqlite::Result<BTreeMap<String, i64>> {
    let accepted: BTreeMap<String, i64> = c
        .prepare_cached(
            // The key of the item names the hand-off, for peer messages after a prefix.
            // The header of the package that brought the agent here is kept.
            "SELECT id,max(at) FROM (
            SELECT h.delivery_id AS id,coalesce(i.terminal_at_ms,?2) AS at
            FROM inbox_item i CROSS JOIN fed_handoff_received h
            WHERE i.target_kind='head' AND i.target_id=?1
              AND h.delivery_id=CASE WHEN substr(i.idempotency_key,1,13)='peer_message:'
                  THEN substr(i.idempotency_key,14) ELSE i.idempotency_key END
            UNION ALL
            SELECT brought.key,brought.value
            FROM agent_move_incoming m JOIN agent_move_cut c USING(cut_id),
                json_each(c.header_json,'$.accepted_handoffs') brought
            WHERE m.agent_id=?1
         ) WHERE at>=?3 GROUP BY id",
        )?
        .query_map(params![agent, now, now.saturating_sub(KEEP_MS)], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    for id in accepted.keys() {
        fed_handoff::remember_received(c, id, now)?;
    }
    Ok(accepted)
}

/// Make a repeated hand-off find its id here. If this computer sent it, it knows
/// now that it was accepted, and must not put the message in its own inbox again.
pub(super) fn arrive(tx: &Transaction<'_>, header: &MoveHeader, now: i64) -> rusqlite::Result<()> {
    for id in header.accepted_handoffs.keys() {
        fed_handoff::remember_received(tx, id, now)?;
        fed_handoff::settle_carried_copy(tx, id, now)?;
    }
    Ok(())
}
