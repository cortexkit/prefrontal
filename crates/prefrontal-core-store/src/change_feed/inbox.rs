use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Weak};

use rusqlite::Connection;

use super::{app_keys, ChangeFeed};
use crate::background_pass::PassOwner;
use crate::inbox::InboxTarget;

const INBOX_TOUCH: &str = "core_change_feed_inbox_target";
const MAX_TARGETS: usize = 512;

// These writes can invalidate a parked plan without naming its target. The
// owner also watches inputs to claims, releases and sweeps; those do not need
// to unpark a head that never reached the claim.
const EVERYBODY_INPUTS: &[&str] = &[
    "agent",
    "agent_identity_replica_agent",
    "agent_move_freeze",
    "agent_move_incoming",
    "agent_move_tombstone",
    "agent_placement",
    "agent_residence",
    "agent_runtime",
    "entorhinal_residence",
    "inbox_claim_block",
    "inbox_dnd_interval",
    "inbox_dnd_layer",
    "inbox_move_hold_claim",
    "inbox_release",
    "inbox_release_member",
    "inbox_target_refusal",
    "module_config",
    "primary_session_evidence",
    "runner_head_binding",
    "runner_head_delivery_refusals",
    "runner_head_first_send",
    "session_scope",
    "wake_policy",
];

#[derive(Default, Debug, PartialEq, Eq)]
pub struct InboxMarks {
    /// Keys in the form `head:<id>` or `worker:<id>`.
    pub targets: HashSet<String>,
    pub everybody: bool,
}

impl InboxMarks {
    fn everybody() -> Self {
        Self {
            everybody: true,
            ..Self::default()
        }
    }

    fn touch(&mut self, target: &str) {
        if !self.everybody && !self.targets.contains(target) {
            if self.targets.len() == MAX_TARGETS {
                *self = Self::everybody();
            } else {
                self.targets.insert(target.to_owned());
            }
        }
    }
}

#[derive(Default)]
pub(super) struct InboxCapture {
    revision: u64,
    // Keep only weak references: tokens are held by the pending-row cache.
    watched: HashMap<String, Weak<()>>,
    open: InboxMarks,
    committed: InboxMarks,
}

fn is_inbox_input(tables: &HashSet<String>) -> bool {
    PassOwner::Inbox
        .input_tables()
        .iter()
        .any(|table| tables.contains(*table))
}

impl InboxCapture {
    pub(super) fn commit(&mut self, tables: &HashSet<String>) {
        let inbox_input = is_inbox_input(tables);
        if inbox_input {
            self.revision += 1;
        }
        if self.open.everybody {
            self.watched.clear();
        }
        if self.open.everybody
            || (inbox_input && EVERYBODY_INPUTS.iter().any(|table| tables.contains(*table)))
        {
            self.committed = InboxMarks::everybody();
        }
        for target in self.open.targets.drain() {
            self.watched.remove(&target);
            self.committed.touch(&target);
        }
        self.open.everybody = false;
    }

    pub(super) fn discard_open(&mut self) {
        self.open.everybody = false;
        self.open.targets.clear();
    }
}

impl ChangeFeed {
    /// Drain committed hints before reading any plan inputs. SQLite can make a
    /// commit readable before the writer publishes it; neither consume existing
    /// hints nor assume any parked decision is current during that window.
    pub fn take_inbox_marks(&self) -> InboxMarks {
        let mut capture = self.capture.lock().unwrap_or_else(|e| e.into_inner());
        if capture.commit_requested {
            InboxMarks::everybody()
        } else {
            std::mem::take(&mut capture.inbox.committed)
        }
    }

    pub(crate) fn mark_inbox_changed(&self, target: Option<&InboxTarget>) {
        let mut capture = self.capture.lock().unwrap_or_else(|e| e.into_inner());
        let marks = &mut capture.inbox.committed;
        match target {
            Some(target) => {
                let (kind, id) = target.parts();
                marks.touch(&format!("{kind}:{id}"));
            }
            None => *marks = InboxMarks::everybody(),
        }
    }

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
            && (capture.inbox.open.everybody || capture.inbox.open.targets.contains(target))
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

    pub(super) fn install_inbox_target_function(&self, conn: &Connection) -> rusqlite::Result<()> {
        for args in [3, 5] {
            let capture = Arc::clone(&self.capture);
            conn.create_scalar_function(
                INBOX_TOUCH,
                args,
                rusqlite::functions::FunctionFlags::SQLITE_UTF8,
                move |ctx| {
                    let mut capture = capture.lock().unwrap_or_else(|e| e.into_inner());
                    let table = ctx
                        .get_raw(0)
                        .as_str()
                        .map_err(|error| rusqlite::Error::UserFunctionError(Box::new(error)))?;
                    capture.touch_table(table);
                    for arg in 1..3 {
                        if let rusqlite::types::ValueRef::Text(target) = ctx.get_raw(arg) {
                            if let Ok(target) = std::str::from_utf8(target) {
                                capture.inbox.open.touch(target);
                            }
                        }
                    }
                    if args == 5 {
                        capture
                            .app
                            .touch(table, || (ctx.get_raw(3), ctx.get_raw(4)));
                    }
                    Ok(rusqlite::types::Null)
                },
            )?;
        }
        Ok(())
    }
}

pub(super) fn target_touch_sql(table: &str, event: &str) -> Option<String> {
    let target = |row| match table {
        "inbox_item" => {
            // Removing the latest landed item can shorten a sender's cooldown;
            // a new landing only postpones it, so its early wake is harmless.
            let states = if row == "OLD" {
                "('pending','landed')"
            } else {
                "('pending')"
            };
            format!("CASE WHEN {row}.state IN {states} THEN {row}.target_kind || ':' || {row}.target_id END")
        }
        "room_members" => {
            // An unfinished range makes room backfill ineligible for parking.
            // Ordinary acknowledgments on finished ranges don't change that.
            format!("CASE WHEN {row}.inbox_backfill_seq<{row}.inbox_backfill_through_seq THEN 'head:' || {row}.agent_id END")
        }
        _ => unreachable!(),
    };
    if !matches!(table, "inbox_item" | "room_members") {
        return None;
    }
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
    let app = app_keys::app_columns(table, event)
        .map_or_else(String::new, |(old, new)| format!(", {old}, {new}"));
    Some(format!("{INBOX_TOUCH}('{table}', {old}, {new}{app})"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inbox_change_feed_rollback_publication_and_target_overflow() {
        let feed = ChangeFeed::new();
        let mut c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE inbox_item(id INTEGER PRIMARY KEY,target_kind TEXT,target_id TEXT,state TEXT);").unwrap();
        feed.install(&mut c, &crate::change_journal::feed_observed_tables())
            .unwrap();
        let insert =
            "INSERT INTO inbox_item(target_kind,target_id,state) VALUES ('head','a','pending');";
        c.execute_batch(&format!("BEGIN; {insert} ROLLBACK;"))
            .unwrap();
        feed.publish_committed(&c);
        assert_eq!(feed.take_inbox_marks(), InboxMarks::default());

        feed.mark_inbox_changed(Some(&InboxTarget::Head("earlier".into())));
        c.execute_batch(insert).unwrap();
        assert!(
            feed.take_inbox_marks().everybody,
            "unpublished commit must not serve stale marks"
        );
        feed.publish_committed(&c);
        assert_eq!(
            feed.take_inbox_marks().targets,
            HashSet::from(["head:a".into(), "head:earlier".into()])
        );

        let insert_many = |count: usize| {
            format!("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<{count})
             INSERT INTO inbox_item(target_kind,target_id,state) SELECT 'head', 'a'||i, 'pending' FROM n;")
        };
        c.execute_batch(&insert_many(512)).unwrap();
        feed.publish_committed(&c);
        let marks = feed.take_inbox_marks();
        assert!(!marks.everybody);
        assert_eq!(marks.targets.len(), 512);
        c.execute_batch(&insert_many(513)).unwrap();
        feed.publish_committed(&c);
        assert_eq!(feed.take_inbox_marks(), InboxMarks::everybody());
    }

    #[test]
    fn inbox_change_feed_everybody_tables_include_trigger_and_cascade_writes() {
        let scratch = crate::ScratchDir::new("inbox-parking-triggers");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "inbox-parking-triggers",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store.with_conn(|c| {
            for table in EVERYBODY_INPUTS.iter().copied().chain(["inbox_item", "inbox_receipt", "room_members", "room_hub_store"]) {
                let kind: String = c.query_row("SELECT type FROM sqlite_schema WHERE name=?1", [table], |r| r.get(0))?;
                let triggers: u32 = c.query_row("SELECT count(*) FROM sqlite_temp_schema WHERE type='trigger' AND tbl_name=?1 AND name GLOB 'core_change_feed_touch_*'", [table], |r| r.get(0))?;
                let expected = match table {
                    // The fleet watches a few of its rows with triggers of their own.
                    "module_config" => 6,
                    _ if kind == "view" => 0,
                    _ => 3,
                };
                assert_eq!(triggers, expected, "{table}");
            }
            Ok(())
        }).unwrap();

        let feed = ChangeFeed::new();
        let mut c = Connection::open_in_memory().unwrap();
        c.execute_batch("PRAGMA foreign_keys=ON; CREATE TABLE root(id INTEGER PRIMARY KEY); INSERT INTO root VALUES(1);").unwrap();
        for table in EVERYBODY_INPUTS {
            let key = if *table == "module_config" {
                ",key TEXT DEFAULT 'settings'"
            } else {
                ""
            };
            c.execute_batch(&format!("CREATE TABLE {table}(id INTEGER REFERENCES root(id) ON DELETE CASCADE {key});
                CREATE TRIGGER copy_{table} AFTER INSERT ON root WHEN new.id=2 BEGIN INSERT INTO {table}(id) VALUES(new.id); END;")).unwrap();
        }
        feed.install(&mut c, &crate::change_journal::feed_observed_tables())
            .unwrap();
        for table in EVERYBODY_INPUTS {
            c.execute_batch(&format!("INSERT INTO {table}(id) VALUES(1);"))
                .unwrap();
            feed.publish_committed(&c);
            assert_eq!(feed.take_inbox_marks(), InboxMarks::everybody(), "{table}");
        }
        c.execute_batch("DELETE FROM root WHERE id=1;").unwrap();
        feed.publish_committed(&c);
        assert_eq!(feed.take_inbox_marks(), InboxMarks::everybody());
        c.execute_batch("INSERT INTO root VALUES(2);").unwrap();
        feed.publish_committed(&c);
        assert_eq!(feed.take_inbox_marks(), InboxMarks::everybody());
    }
}
