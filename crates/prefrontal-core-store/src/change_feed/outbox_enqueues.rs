use super::{AppCommitIds, ChangeEvent, ChangeSubscription, Subscribers};
use rusqlite::{hooks::Action, Connection};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::Relaxed};
use std::sync::Arc;

#[derive(Default)]
pub(super) struct OutboxEnqueues {
    inserted: Arc<AtomicBool>,
    high_water: AtomicI64,
    subscribers: Subscribers,
}

impl OutboxEnqueues {
    pub(super) fn subscribe(&self) -> ChangeSubscription {
        self.subscribers.subscribe(None)
    }

    pub(super) fn install(&self, conn: &mut Connection) -> rusqlite::Result<()> {
        self.high_water.store(high_water(conn)?, Relaxed);
        let inserted = Arc::clone(&self.inserted);
        conn.update_hook(Some(move |action, database: &str, table: &str, _| {
            if action == Action::SQLITE_INSERT && database == "main" && table == "bus_outbox" {
                inserted.store(true, Relaxed);
            }
        }))
    }

    pub(super) fn publish_committed(&self, conn: &Connection) {
        if !self.inserted.load(Relaxed) || !conn.is_autocommit() {
            return;
        }
        // The hook sees trigger inserts too, but also sees writes undone by
        // statement, savepoint or transaction rollback. Check the right edge of
        // the AUTOINCREMENT rowid table only after returning to autocommit.
        let Ok(seq) = high_water(conn) else {
            // Retry validation on the next writer callback. The publisher has
            // a timed backstop if SQLite stays unavailable or no writes follow.
            return;
        };
        self.inserted.store(false, Relaxed);
        if seq > self.high_water.fetch_max(seq, Relaxed) {
            self.subscribers.offer(
                &ChangeEvent {
                    seq: seq as u64,
                    tables: Arc::new(BTreeSet::from(["bus_outbox".to_owned()])),
                },
                &AppCommitIds::default(),
            );
        }
    }
}

fn high_water(conn: &Connection) -> rusqlite::Result<i64> {
    conn.prepare_cached("SELECT coalesce(max(outbox_seq), 0) FROM bus_outbox")?
        .query_row([], |row| row.get(0))
}
