//! Store readers bound to one open read transaction.
//!
//! The ordinary readers each open their own snapshot. A watch that must read
//! its baseline in exactly the state a journal evaluation saw instead receives
//! a [`StoreSnapshot`] from that evaluation and reads through it. Each method
//! runs the same SQL and projection code as the ordinary reader of the same
//! name, so the rows are byte-identical to what that reader would return in
//! the same database state.

use prefrontal_core::ask::store::AskStoreError;
use prefrontal_core::ask::types::AskRequest;
use prefrontal_core::rooms::store::RoomStoreError;
use prefrontal_core::rooms::types::{RoomEventRecord, RoomIdentity, RoomKind, UserRoomListRow};
use rusqlite::Connection;
use std::cell::RefCell;

use crate::rooms::{ListedRoom, RoomListAttribution};
use crate::{AlfonsoCoreStore, CoreStoreError, RoomPermissions};

/// One committed read snapshot of the store. It lives only inside the
/// callback that received it; the transaction closes when that callback
/// returns.
pub struct StoreSnapshot<'a> {
    conn: &'a Connection,
    room_lists: RefCell<Vec<Option<RoomKind>>>,
}

fn ask_error(error: rusqlite::Error) -> AskStoreError {
    AskStoreError(error.to_string())
}

impl<'a> StoreSnapshot<'a> {
    pub(crate) fn user_notice_journal_bytes(&self) -> rusqlite::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        let mut q = self.conn.prepare_cached("SELECT * FROM user_notice WHERE expired_at IS NULL AND state IN ('unread','read','resolved') ORDER BY updated_at DESC,id DESC")?;
        for row in q.query_map([], crate::user_notice::row_to_user_notice)? {
            serde_json::to_writer(&mut bytes, &row?)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        }
        // Include mutes without joining notices: forever mutes outlive their rows.
        let mut q = self.conn.prepare_cached(
            "SELECT sender_kind,sender_id,scope,prefix,until,id FROM user_notice_mute ORDER BY id",
        )?;
        for row in q.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, i64>(5)?,
            ))
        })? {
            serde_json::to_writer(&mut bytes, &row?)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        }
        let mut q = self
            .conn
            .prepare_cached("SELECT agent_id,name FROM agent ORDER BY agent_id")?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            serde_json::to_writer(&mut bytes, &row?)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        }
        Ok(bytes)
    }

    pub(crate) fn new(conn: &'a Connection) -> Self {
        Self {
            conn,
            room_lists: RefCell::new(Vec::new()),
        }
    }

    /// The pending asks `AskStore::list_pending_for_user` returns for this
    /// asker-session filter, read in this snapshot.
    pub fn pending_asks_for_user(
        &self,
        asker_session_id: Option<&str>,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        crate::ask::pending_for_user_in(self.conn, asker_session_id).map_err(ask_error)
    }

    /// Every pending ask that `list_pending_for_user` returns under some
    /// filter: addressed to the user or to a parent session.
    pub fn pending_asks_for_any_user_filter(&self) -> Result<Vec<AskRequest>, AskStoreError> {
        crate::ask::pending_for_any_user_filter_in(self.conn).map_err(ask_error)
    }

    /// One ask by id in any state, for the terminal record of an ask that
    /// left the pending set.
    pub fn ask(&self, request_id: &str) -> Result<Option<AskRequest>, AskStoreError> {
        crate::ask::ask_by_id_in(self.conn, request_id).map_err(ask_error)
    }

    /// `ask_wire_projection` in this snapshot: the served ask record.
    pub fn ask_wire_projection(
        &self,
        request: &AskRequest,
    ) -> Result<serde_json::Value, AskStoreError> {
        crate::ask::ask_wire_projection_in(self.conn, request, false).map_err(ask_error)
    }

    /// Project a list on this snapshot with one capability query for the set.
    pub fn ask_wire_projections(
        &self,
        requests: &[AskRequest],
    ) -> Result<Vec<serde_json::Value>, AskStoreError> {
        crate::ask::ask_wire_projections_in(self.conn, requests, false).map_err(ask_error)
    }

    pub fn ask_wire_projections_with_hire_titles(
        &self,
        requests: &[AskRequest],
        include_hire_change_titles: bool,
    ) -> Result<Vec<serde_json::Value>, AskStoreError> {
        crate::ask::ask_wire_projections_in(self.conn, requests, include_hire_change_titles)
            .map_err(ask_error)
    }

    /// Pending asks and their change tokens, from the same rows.
    pub(crate) fn pending_asks_with_tokens(
        &self,
    ) -> rusqlite::Result<Vec<(AskRequest, blake3::Hash)>> {
        crate::change_journal::pending_asks_with_tokens_in(self.conn)
    }

    /// One of those asks, or None when it is no longer pending.
    pub(crate) fn pending_ask_with_token(
        &self,
        request_id: &str,
    ) -> rusqlite::Result<Option<(AskRequest, blake3::Hash)>> {
        crate::change_journal::pending_ask_with_token_in(self.conn, request_id)
    }

    pub(crate) fn resolve_review_ask_ids(
        &self,
        reviews: &std::collections::BTreeSet<String>,
    ) -> rusqlite::Result<Option<std::collections::BTreeSet<String>>> {
        crate::change_journal::app_rows::resolve_review_ask_ids_in(self.conn, reviews)
    }

    /// `list_rooms_for_user` in this snapshot, board choice included.
    pub fn rooms_for_user(
        &self,
        kind: Option<RoomKind>,
    ) -> Result<Vec<UserRoomListRow>, RoomStoreError> {
        self.room_lists.borrow_mut().push(kind);
        crate::rooms::list_rooms_for_user_in(self.conn, kind)
            .map_err(crate::rooms::room_store_error)
    }

    /// The room-list fingerprints for `kind` in this snapshot; see
    /// `rooms::room_list_fingerprints_in`.
    #[cfg(test)]
    pub(crate) fn room_list_fingerprints(
        &self,
        kind: Option<RoomKind>,
    ) -> Result<Vec<ListedRoom>, RoomStoreError> {
        crate::rooms::room_list_fingerprints_in(self.conn, kind)
            .map_err(crate::rooms::room_store_error)
    }

    /// Both room lists' fingerprints, in the same snapshot and sort order.
    pub(crate) fn all_room_list_fingerprints(&self) -> Result<Vec<ListedRoom>, RoomStoreError> {
        crate::rooms::all_room_list_fingerprints_in(self.conn)
            .map_err(crate::rooms::room_store_error)
    }

    pub(crate) fn named_room_list_fingerprints(
        &self,
        ids: &std::collections::BTreeSet<String>,
    ) -> Result<Vec<ListedRoom>, RoomStoreError> {
        crate::rooms::listing::named_room_list_fingerprints_in(self.conn, ids)
            .map_err(crate::rooms::room_store_error)
    }

    pub(crate) fn board_list_fingerprints(&self) -> Result<Vec<ListedRoom>, RoomStoreError> {
        crate::rooms::listing::board_list_fingerprints_in(self.conn)
            .map_err(crate::rooms::room_store_error)
    }

    /// Each named room's member-list digest in this snapshot; see
    /// `rooms::room_member_digests_in`.
    pub(crate) fn room_member_digests(
        &self,
        room_ids: &[&str],
    ) -> Result<std::collections::HashMap<String, blake3::Hash>, RoomStoreError> {
        crate::rooms::room_member_digests_in(self.conn, room_ids)
            .map_err(crate::rooms::room_store_error)
    }

    /// Project the listing keys returned by `room_list_fingerprints` in this snapshot.
    pub(crate) fn rooms_from_attribution(
        &self,
        kind: Option<RoomKind>,
        attribution: &[RoomListAttribution],
    ) -> Result<Vec<UserRoomListRow>, RoomStoreError> {
        self.room_lists.borrow_mut().push(kind);
        crate::rooms::list_rooms_from_attribution_in(self.conn, attribution)
            .map_err(crate::rooms::room_store_error)
    }

    /// The canPost/canAck `AlfonsoCoreStore::room_permissions` computes for
    /// `caller` in `room_id`, read in this snapshot.
    pub fn room_permissions(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        operator: bool,
    ) -> Result<RoomPermissions, RoomStoreError> {
        crate::rooms::room_permissions_in(self.conn, room_id, caller, operator)
            .map_err(crate::rooms::room_store_error)
    }

    /// The events `rooms.read_for_user` pages: after `since_seq`, oldest
    /// first, at most `limit`. A missing room is the read's not-found error.
    pub fn room_events_after(
        &self,
        room_id: &str,
        since_seq: i64,
        limit: usize,
    ) -> Result<Vec<RoomEventRecord>, RoomStoreError> {
        crate::rooms::room_events_after_in(self.conn, room_id, since_seq, limit)
            .map_err(crate::rooms::room_store_error)
    }
}

impl AlfonsoCoreStore {
    /// Validate a multi-read replay without waiting for the writer. A reader
    /// can see a commit before its writer publishes the change-feed event.
    pub fn replay_observation_unchanged(&self, before: u64) -> bool {
        let Ok(_writer) = self.write_ledger_gate.try_lock() else {
            return false;
        };
        self.change_feed().current_seq() == before
    }

    /// Run `read` inside one committed read snapshot. Do not start another
    /// transaction inside it.
    pub fn with_snapshot<T>(
        &self,
        read: impl FnOnce(&StoreSnapshot<'_>) -> T,
    ) -> Result<T, CoreStoreError> {
        let mut read = Some(read);
        let mut out = None;
        let mut room_lists = Vec::new();
        self.with_read(|conn| {
            open_snapshot(conn)?;
            let snapshot = StoreSnapshot::new(conn);
            out = Some((read.take().expect("read runs once"))(&snapshot));
            room_lists = snapshot.room_lists.into_inner();
            Ok(())
        })?;
        // Pooled snapshots are query-only. Populate derived facts only after the
        // snapshot closes; its cold result was computed by the original reader.
        for kind in room_lists {
            self.warm_room_person_mentions(kind)?;
        }
        Ok(out.expect("read ran"))
    }
}

/// A deferred transaction takes its snapshot at its first read, not at BEGIN.
/// Reading the schema version forces that read now, so whatever runs next (a
/// counter read, for instance) is ordered after the snapshot was taken. The
/// version sits in the database header, so this reads one page; counting the
/// rows of `sqlite_schema` would pin the snapshot too, but walks every page of
/// the schema (well over a hundred) after each commit.
pub(crate) fn open_snapshot(conn: &Connection) -> rusqlite::Result<()> {
    conn.query_row("PRAGMA schema_version", [], |row| row.get::<_, i64>(0))
        .map(|_| ())
}
