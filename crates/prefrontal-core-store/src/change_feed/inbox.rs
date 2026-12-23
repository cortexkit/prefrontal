use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Weak};

use rusqlite::Connection;

use super::ChangeFeed;
use crate::background_pass::PassOwner;

const ITEM_TOUCH: &str = "core_change_feed_inbox_item";
const MAX_TARGETS_PER_COMMIT: usize = 128;

#[derive(Default)]
pub(super) struct InboxCapture {
    revision: u64,
    // Keep only weak references: tokens are held by the pending-row cache.
    watched: HashMap<String, Weak<()>>,
    open_targets: HashSet<String>,
    all_targets: bool,
}

fn is_inbox_input(tables: &HashSet<String>) -> bool {
    PassOwner::Inbox
        .input_tables()
        .iter()
        .any(|table| tables.contains(*table))
}

impl InboxCapture {
    fn touch(&mut self, target: &str) {
        if !self.all_targets && !self.open_targets.contains(target) {
            // A bulk update must not make the writer retain an unbounded set.
            if self.open_targets.len() == MAX_TARGETS_PER_COMMIT {
                self.all_targets = true;
                self.open_targets.clear();
            } else {
                self.open_targets.insert(target.to_owned());
            }
        }
    }

    pub(super) fn commit(&mut self, tables: &HashSet<String>) {
        if is_inbox_input(tables) {
            self.revision += 1;
        }
        if self.all_targets {
            self.watched.clear();
        } else {
            for target in self.open_targets.drain() {
                self.watched.remove(&target);
            }
        }
        self.discard_open();
    }

    pub(super) fn discard_open(&mut self) {
        self.all_targets = false;
        self.open_targets.clear();
    }
}

impl ChangeFeed {
    pub(crate) fn captured_commit_revision(&self) -> Option<u64> {
        let capture = self.capture.lock().ok()?;
        // SQLite can expose the commit before its target tokens are retired.
        (!capture.commit_requested).then_some(capture.committed_revision)
    }

    pub(crate) fn inbox_input_revision(&self) -> Option<u64> {
        let capture = self.capture.lock().ok()?;
        // A commit can reach SQLite readers before the writer publishes it.
        if capture.commit_requested && is_inbox_input(&capture.open) {
            return None;
        }
        Some(capture.inbox.revision)
    }

    pub(crate) fn prune_inbox_pending_watches(&self) {
        if let Ok(mut capture) = self.capture.lock() {
            capture
                .inbox
                .watched
                .retain(|_, token| token.strong_count() > 0);
        }
    }

    pub(crate) fn inbox_pending_revision(&self, target: &str) -> Option<Arc<()>> {
        let mut capture = self.capture.lock().ok()?;
        if capture.commit_requested
            && (capture.inbox.all_targets || capture.inbox.open_targets.contains(target))
        {
            return None;
        }
        if let Some(token) = capture.inbox.watched.get(target).and_then(Weak::upgrade) {
            return Some(token);
        }
        let token = Arc::new(());
        capture
            .inbox
            .watched
            .insert(target.to_owned(), Arc::downgrade(&token));
        Some(token)
    }

    pub(super) fn install_inbox_item_function(&self, conn: &Connection) -> rusqlite::Result<()> {
        let capture = Arc::clone(&self.capture);
        conn.create_scalar_function(
            ITEM_TOUCH,
            2,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            move |ctx| {
                let mut capture = capture.lock().unwrap_or_else(|e| e.into_inner());
                capture.finish_requested_commit();
                if !capture.open.contains("inbox_item") {
                    capture.open.insert("inbox_item".to_owned());
                }
                for arg in 0..2 {
                    if let rusqlite::types::ValueRef::Text(target) = ctx.get_raw(arg) {
                        if let Ok(target) = std::str::from_utf8(target) {
                            capture.inbox.touch(target);
                        }
                    }
                }
                Ok(rusqlite::types::Null)
            },
        )
    }
}

pub(super) fn item_touch_sql(event: &str) -> String {
    let target = |row| {
        format!(
            "CASE WHEN {row}.state='pending' THEN {row}.target_kind || ':' || {row}.target_id END"
        )
    };
    let old = if event == "INSERT" {
        "NULL".into()
    } else {
        target("OLD")
    };
    let new = if event == "DELETE" {
        "NULL".into()
    } else {
        target("NEW")
    };
    format!("{ITEM_TOUCH}({old}, {new})")
}
