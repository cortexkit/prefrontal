use rusqlite::Connection;
use sha2::{Digest, Sha256};

use super::InboxItem;

/// The send ID of a new attempt for `items`, in the order they are sent.
///
/// The ID comes from the items and the number of attempts they already had, not from
/// chance. A store that was put back from an older copy knows nothing of what it sent after
/// that copy, so it sends the same items again. The runner keeps the ID of every send in the
/// chat, so it recognizes this one and answers for the message it already has.
///
/// An item that was part of an earlier attempt comes back on purpose: that send was refused
/// or taken back, or the chat moved to a runner that never heard of it. The runner answers an
/// old ID with the old outcome for good, so each attempt has its own. A store put back to a
/// point between two attempts counts the same ones and arrives at the same IDs.
pub(super) fn mint(conn: &Connection, items: &[InboxItem]) -> rusqlite::Result<String> {
    let mut attempts =
        conn.prepare_cached("SELECT count(*) FROM inbox_attempt_member WHERE item_id=?1")?;
    let mut attempt = 0_i64;
    for item in items {
        attempt = attempt.max(attempts.query_row([&item.item_id], |row| row.get(0))?);
    }
    let mut taken = conn.prepare_cached("SELECT 1 FROM inbox_attempt WHERE send_id=?1")?;
    loop {
        let id = derive(items, attempt);
        // An agent that moved away and came back brings its items, but not their attempts.
        // The attempts that this computer made before the move may still be here.
        if !taken.exists([&id])? {
            return Ok(id);
        }
        attempt += 1;
    }
}

fn derive(items: &[InboxItem], attempt: i64) -> String {
    let mut digest = Sha256::new();
    for item in items {
        digest.update(item.item_id.as_bytes());
        digest.update(b"\n");
    }
    if attempt > 0 {
        digest.update(format!("attempt {attempt}").as_bytes());
    }
    let hex = format!("{:x}", digest.finalize());
    format!("inbox-send_{}", &hex[..16])
}
