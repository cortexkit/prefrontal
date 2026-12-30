//! Put a backup copy to rest before that copy is placed into service.

pub mod accepted_before;
mod chats;
mod classes;
mod empty;
mod folders;
mod gone_fonsos;
mod hires;
mod imports;
mod inbox;
mod machine;
mod marker;
mod messages;
mod moves;
mod notices;
mod questions;
mod quick_sessions;
mod reviews;
mod rooms;
mod session_lists;
mod sidekicks;
mod switches;
mod workers;

pub use session_lists::{RestoreSession, RestoreSessionLists};

#[cfg(test)]
pub(crate) use workers::LIVE_TASK;
#[cfg(test)]
mod tests;

use std::{collections::BTreeMap, path::Path};

use rusqlite::{Connection, Transaction, TransactionBehavior};

use crate::{AlfonsoCoreStore, CoreConnection, CoreStoreError, CoreStoreErrorKind};

pub(crate) use crate::folder_binding::forget_head_folder;
pub use chats::{RestoreChatAgent, RestoreChatRoute};
pub use folders::{RestoredHeadFolder, RestoredQuickFolder};
pub(crate) use marker::read as read_marker;
pub(crate) use marker::{
    adopting_cut, home_wait, restored_move_chat_recovered, stationary_home_waits,
};
pub(crate) use marker::{forget_arriving_fonso, forget_confirmed_residence_deletion};
pub use marker::{
    RestoreAbortAnswer, RestoreMarker, RestoreScopeHolds, RestoreStep, RestoredSwitch,
};
pub use notices::{INBOX_FAMILY, INBOX_TITLE};
pub use rooms::{DroppedRoomPost, DroppedRoomWrite};

pub(crate) fn has_marker(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM module_config WHERE key=?1)",
        [crate::change_feed::RESTORED_KEY],
        |row| row.get(0),
    )
}

pub struct Restored<'a> {
    pub run: &'a str,
    pub document_sha256: Option<&'a str>,
    pub old_name: &'a str,
    pub old_machine_id: &'a str,
    pub copied_at_ms: i64,
    pub this_computer: bool,
    /// Path to the existing store database, not its parent directory.
    pub here: Option<&'a Path>,
    pub gone_fonsos: &'a [String],
    pub now: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Area {
    Workers,
    Reviews,
    Sidekicks,
    Hires,
    Imports,
    Moves,
    Switches,
    Questions,
    Inbox,
    Messages,
    Rooms,
    Machine,
    QuickSessions,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct PutToRest {
    pub counts: BTreeMap<Area, u64>,
    pub dropped_room_posts: Vec<DroppedRoomPost>,
    pub dropped_room_writes: Vec<DroppedRoomWrite>,
    pub cut_off: Vec<CutOffWork>,
    pub awaiting_review: Vec<AwaitingReview>,
    closed_questions: Vec<questions::ClosedQuestion>,
    retired_items: Vec<inbox::RetiredItem>,
    undelivered_messages: Vec<messages::UndeliveredMessage>,
    fonsos: Vec<inbox::Fonso>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct CutOffWork {
    pub agent_id: Option<String>,
    pub id: String,
    pub title: String,
    pub kind: CutOffKind,
    pub branch: Option<String>,
    pub last_commit: Option<String>,
    pub at_ms: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum CutOffKind {
    Worker,
    Review,
    Plan,
    Sidekick,
    Hire,
    Import,
    Move,
    Switch,
}

#[derive(Debug, PartialEq, Eq)]
pub struct AwaitingReview {
    pub agent_id: Option<String>,
    pub id: String,
    pub title: String,
    pub branch: Option<String>,
    pub at_ms: i64,
}

impl CutOffWork {
    fn read(kind: CutOffKind, row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            kind,
            agent_id: row.get(0)?,
            id: row.get(1)?,
            title: row.get(2)?,
            at_ms: row.get(3)?,
            branch: None,
            last_commit: None,
        })
    }
}

impl PutToRest {
    fn collect<P: rusqlite::Params>(
        &mut self,
        tx: &Transaction<'_>,
        kind: CutOffKind,
        sql: &str,
        params: P,
    ) -> rusqlite::Result<u64> {
        let rows = tx
            .prepare(sql)?
            .query_map(params, |row| CutOffWork::read(kind, row))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let count = rows.len() as u64;
        self.cut_off.extend(rows);
        Ok(count)
    }
}

pub(crate) const REASON: &str = "computer_replaced";
pub(crate) const MESSAGE: &str = "This was cut off when the computer was lost.";

const AREAS: &[Area] = &[
    Area::Workers,
    Area::Reviews,
    Area::Sidekicks,
    Area::Hires,
    Area::Imports,
    Area::Moves,
    Area::Machine,
    Area::Switches,
    Area::Questions,
    Area::Inbox,
    Area::Messages,
    Area::Rooms,
    Area::QuickSessions,
];

type Settle = fn(&Transaction<'_>, &Restored<'_>, &mut PutToRest) -> rusqlite::Result<u64>;

impl Area {
    fn settle(self) -> Settle {
        match self {
            Self::Workers => workers::settle,
            Self::Reviews => reviews::settle,
            Self::Sidekicks => sidekicks::settle,
            Self::Hires => hires::settle,
            Self::Imports => imports::settle,
            Self::Moves => moves::settle,
            Self::Switches => switches::settle,
            Self::Questions => questions::settle,
            Self::Inbox => inbox::settle,
            Self::Messages => messages::settle,
            Self::Rooms => rooms::settle,
            Self::Machine => machine::settle,
            Self::QuickSessions => quick_sessions::settle,
        }
    }
}

impl AlfonsoCoreStore {
    /// Run on the offline copy only. Progress counts steps executed within the pass;
    /// none of those steps is durable until the transaction commits.
    pub fn put_to_rest(
        &self,
        restored: &Restored<'_>,
        progress: &mut dyn FnMut(u64),
    ) -> Result<PutToRest, CoreStoreError> {
        self.put_to_rest_areas(restored, AREAS, progress)
    }

    fn put_to_rest_areas(
        &self,
        restored: &Restored<'_>,
        areas: &[Area],
        progress: &mut dyn FnMut(u64),
    ) -> Result<PutToRest, CoreStoreError> {
        // The normal writer wrapper samples the write ledger and publishes changes
        // after the transaction. An offline pass must do neither.
        let _writer = self.write_ledger_gate.lock().unwrap();
        let CoreConnection::ReadWrite(store) = &self.store else {
            return Err(CoreStoreError::new("restore_store_read_only".into()));
        };
        if self.is_read_only() {
            return Err(CoreStoreError::new("restore_store_read_only".into()));
        }
        let mut kind = None;
        store
            .with_conn_mut(|conn| {
                let result = pass(conn, restored, areas, progress);
                if result
                    .as_ref()
                    .is_ok_and(|report| !report.counts.is_empty())
                {
                    // The restore cleared the persisted assignment view. A
                    // replay of the same restore did not clear it again.
                    self.mail_assignments_current
                        .store(false, std::sync::atomic::Ordering::Release);
                }
                kind = result
                    .as_ref()
                    .err()
                    .map(CoreStoreErrorKind::of_driver_error);
                result
            })
            .map_err(|error| CoreStoreError::from_connection(error, kind))
    }
}

fn pass(
    conn: &mut Connection,
    restored: &Restored<'_>,
    areas: &[Area],
    progress: &mut dyn FnMut(u64),
) -> rusqlite::Result<PutToRest> {
    if marker::read(conn)?.is_some_and(|marker| {
        marker.run == restored.run && marker.document_sha256.as_deref() == restored.document_sha256
    }) {
        return Ok(PutToRest::default());
    }
    let attached = restored.here.is_some();
    if let Some(here) = restored.here {
        empty::attach_here(conn, here)?;
    }
    let result = (|| {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut report = PutToRest::default();
        let mut steps = 0;
        let mut advance = || {
            steps += 1;
            progress(steps);
        };

        for &area in areas {
            let count = area.settle()(&tx, restored, &mut report)?;
            report.counts.insert(area, count);
            advance();
        }
        folders::seed_heads(&tx, restored.now)?;
        empty::gone(&tx, restored.this_computer)?;
        advance();
        empty::here(&tx, attached, restored.this_computer)?;
        if areas.contains(&Area::Inbox) && crate::replaced_computer::active(&tx)? {
            crate::inbox::dnd::restored_replacement_sleep(&tx, restored.now)?;
        }
        advance();
        if notices::write(&tx, restored, &report)? != 0 {
            advance();
        }
        marker::start(
            &tx,
            restored,
            report.fonsos.iter().map(|head| head.id.clone()).collect(),
        )?;
        advance();
        check_foreign_keys(&tx)?;
        tx.commit()?;
        advance();
        Ok(report)
    })();
    if attached {
        let detached = empty::detach_here(conn);
        if result.is_ok() {
            detached?;
        }
    }
    result
}

fn check_foreign_keys(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    let mut check = tx.prepare("PRAGMA main.foreign_key_check")?;
    if let Some(row) = check.query([])?.next()? {
        let table: String = row.get(0)?;
        let parent: String = row.get(2)?;
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY),
            Some(format!("restore_foreign_key_check:{table}:{parent}")),
        ));
    }
    Ok(())
}
