use rusqlite::{Connection, OptionalExtension};
use sha2::{Digest, Sha256};

use super::InboxItem;

/// The send ID of a new attempt for `items`, in the order they are sent.
///
/// The first attempt takes its ID from the items, not from chance. A store that was put
/// back from an older copy knows nothing of what it sent after that copy, so it sends the
/// same items again. The runner keeps the ID of every send in the chat, so it recognizes
/// this one and answers for the message it already has.
///
/// An item that was part of an earlier attempt comes back on purpose: that send was
/// refused or taken back. The runner answers the old ID with the old outcome for good, so
/// only a new ID can deliver the items.
pub(super) fn mint(conn: &Connection, items: &[InboxItem]) -> rusqlite::Result<String> {
    const PREFIX: &str = "inbox-send";
    let mut tried =
        conn.prepare_cached("SELECT 1 FROM inbox_attempt_member WHERE item_id=?1 LIMIT 1")?;
    for item in items {
        if tried
            .query_row([&item.item_id], |_| Ok(()))
            .optional()?
            .is_some()
        {
            return crate::mint_id(conn, PREFIX);
        }
    }
    let mut digest = Sha256::new();
    for item in items {
        digest.update(item.item_id.as_bytes());
        digest.update(b"\n");
    }
    let hex = format!("{:x}", digest.finalize());
    let id = format!("{PREFIX}_{}", &hex[..16]);
    // An agent that moved away and came back brings its items, but not their attempts. The
    // attempt that this computer made before the move may still be here.
    let taken = conn
        .prepare_cached("SELECT 1 FROM inbox_attempt WHERE send_id=?1")?
        .query_row([&id], |_| Ok(()))
        .optional()?
        .is_some();
    if taken {
        crate::mint_id(conn, PREFIX)
    } else {
        Ok(id)
    }
}
