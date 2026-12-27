//! A purpose that this computer kept when the Fonso moved away.
//!
//! The person can clear it on the Fonso's next computer. Some versions then leave
//! the purpose out of the package instead of saying that it was cleared, so on the
//! way back the old text would still be here, and the Fonso would be told it again.

use rusqlite::Transaction;

use super::{MoveHeader, FORMAT_V3, FORMAT_V4};

#[cfg(test)]
mod tests;

/// Clear the kept purpose of a Fonso that arrives without one. The row stays, as
/// when the person clears a purpose: it tells the next computer the same.
pub(super) fn clear_left_out(tx: &Transaction<'_>, header: &MoveHeader) -> rusqlite::Result<()> {
    if source_knew_purposes(header) && !header.counts.contains_key("agent_purpose") {
        tx.execute(
            "UPDATE agent_purpose SET purpose=NULL WHERE agent_id=?1",
            [&header.agent_id],
        )?;
    }
    Ok(())
}

/// Versions from before format 4 wrote format 3 and dropped the purpose without a
/// word. Those up to 0.1.4 wrote format 3 only for a Fonso without a purpose, and
/// always said how far it had read its rooms.
fn source_knew_purposes(header: &MoveHeader) -> bool {
    header.format == FORMAT_V4 || header.format == FORMAT_V3 && header.rooms_told.is_some()
}
