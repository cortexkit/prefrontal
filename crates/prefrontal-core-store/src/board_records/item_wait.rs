use std::sync::Arc;

use rusqlite::{params, Connection, OptionalExtension};

use super::{resolve_item, Item};

pub(super) fn item_wait_parts(target: &str) -> Option<(&str, &str)> {
    target
        .split_once('/')
        .filter(|(agent, id)| !agent.is_empty() && !id.is_empty() && !id.contains('/'))
}

#[derive(Clone)]
pub(crate) enum ItemWaitTarget {
    Present(Arc<Item>),
    Removed(i64),
    Unknown,
}

/// A drop is evidence for an existing wait, not a target for admitting a new wait.
pub(crate) fn resolve_item_wait(
    conn: &Connection,
    target: &str,
) -> rusqlite::Result<ItemWaitTarget> {
    let Some((agent, id)) = item_wait_parts(target) else {
        return Ok(ItemWaitTarget::Unknown);
    };
    if let Some(item) = resolve_item(conn, target)? {
        return Ok(ItemWaitTarget::Present(Arc::new(item)));
    }
    let dropped: Option<i64> = conn
        .prepare_cached(
            "SELECT occurred_at FROM board_change_log
             WHERE agent=?1 AND subject_kind='item' AND subject_id=?2 AND after_value IS NULL
             AND EXISTS (SELECT 1 FROM json_each(aspects) WHERE value='dropped')
             AND NOT EXISTS (SELECT 1 FROM board_item WHERE agent=?1 AND id=?2)
             ORDER BY seq DESC, ordinal DESC LIMIT 1",
        )?
        .query_row(params![agent, id], |row| row.get(0))
        .optional()?;
    Ok(dropped.map_or(ItemWaitTarget::Unknown, ItemWaitTarget::Removed))
}

#[derive(Default)]
pub(crate) struct ItemWaitHops(Vec<String>);

impl ItemWaitHops {
    pub(crate) fn follow(&mut self, link: &str) -> bool {
        if self.0.len() >= 64 || self.0.iter().any(|seen| seen == link) {
            return false;
        }
        self.0.push(link.to_owned());
        true
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
}
