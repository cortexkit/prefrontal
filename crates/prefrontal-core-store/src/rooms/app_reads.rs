pub use super::listing::room_list_rows_listed;
use super::*;
use crate::room_hub::{outbox, pending, HubRoomPayload, RoomPendingCreate, RoomPendingWrite};
use std::collections::{BTreeSet, HashMap};

mod post_computers;
use post_computers::PostComputers;
pub use post_computers::RoomPostComputer;

/// An admitted app can read every room that the user-scoped listing can show.
/// Management route admission checks access before dispatch; there is no extra
/// membership check here. A phone install is not itself a room member.
pub(super) fn require_observer_room(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<RoomRecord> {
    conn.prepare_cached("SELECT * FROM rooms WHERE room_id = ?1")?
        .query_row([room_id], row_to_room)
        .optional()?
        .ok_or_else(|| missing_room(room_id))
}

// Repair clears the intake fault so hub history can replay. Keep showing the
// original fault on the replayed room row until the rebuild finishes.
pub(super) const ROOM_HUB_FAULT_SQL: &str =
    "CASE WHEN r.hub_mode IN ('collided','gapped') THEN r.hub_mode
     ELSE (SELECT original_fault FROM room_hub_repair WHERE room_id=r.room_id AND active=1) END";

pub(super) fn decode_room_hub_fault(
    fault: Option<String>,
) -> rusqlite::Result<Option<RoomHubFault>> {
    match fault.as_deref() {
        Some("collided") => Ok(Some(RoomHubFault::Collided)),
        Some("gapped") => Ok(Some(RoomHubFault::Gapped)),
        None => Ok(None),
        Some(other) => Err(json_err(format!("bad room hub fault: {other}"))),
    }
}

pub(crate) fn room_permissions_in(
    conn: &Connection,
    room_id: &str,
    caller: &RoomIdentity,
    operator: bool,
) -> rusqlite::Result<RoomPermissions> {
    let room = require_observer_room(conn, room_id)?;
    // The room row exists here, so only a damaged mode or an active repair can
    // block writes. This reads `rooms` and `room_hub_repair` only, which the
    // room list declares as inputs; `hub_write_mode` also reads pending writes
    // to recognise a room that is still being created.
    let damaged: bool = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM room_hub_repair WHERE room_id=?1 AND active=1)
                 OR EXISTS(SELECT 1 FROM rooms WHERE room_id=?1 AND hub_mode IN ('gapped','collided'))",
        )?
        .query_row([room_id], |row| row.get(0))?;
    if damaged {
        return Ok(RoomPermissions {
            can_post: false,
            can_ack: false,
        });
    }
    if operator {
        let allowed = |action| match authorize_operator_participation(conn, &room, action) {
            Ok(()) => Ok(true),
            Err(error) if err(&error).code == RoomStoreErrorCode::Storage => Err(error),
            Err(_) => Ok(false),
        };
        return Ok(RoomPermissions {
            can_post: allowed(OperatorRoomAction::Post)?,
            can_ack: allowed(OperatorRoomAction::Ack)?,
        });
    }
    let mut permissions = RoomPermissions {
        can_post: false,
        can_ack: false,
    };
    let Some(member) = load_member(conn, room_id, caller)? else {
        return Ok(permissions);
    };
    permissions.can_ack = true;
    if room.mode == RoomKind::Board || ensure_room_active_for_post(&room).is_err() {
        return Ok(permissions);
    }
    if room.mode == RoomKind::Channel {
        // The observer listing asks this for every room it returns; a channel's
        // answer depends on presence alone, not on its whole post history.
        let presence_events = load_presence_events(conn, room_id)?;
        permissions.can_post = identity_is_present(conn, room_id, &presence_events, caller)?;
    } else if member.role.can_post_without_stage() {
        permissions.can_post = true;
    } else {
        let events = load_read_snapshot_events(conn, room_id)?;
        let snapshot = snapshot_from_records(conn, room, load_members(conn, room_id)?, &events)?;
        permissions.can_post = match snapshot.stage {
            Some(stage) => stage_holder_matches_member(conn, room_id, &stage.holder, &member)?,
            None => false,
        };
    }
    Ok(permissions)
}

pub struct AppRoomRead {
    pub read: RoomRead,
    pub event_ids: BTreeMap<i64, String>,
    /// The computers of the posts by an agent, where they are known.
    pub computers: BTreeMap<i64, RoomPostComputer>,
    pub seat_agent_names: BTreeMap<String, String>,
    pub pending: Vec<RoomPendingWrite>,
    pub hub_room: bool,
    pub hub_fault: Option<RoomHubFault>,
    pub permissions: RoomPermissions,
}

/// A full posts-only page for comparing against bounded watch reads in tests.
#[cfg(any(test, feature = "test-support"))]
pub struct AppRoomPostsRead {
    pub mode: RoomKind,
    pub members: Vec<RoomMemberRecord>,
    pub events: Vec<RoomEventRecord>,
    pub served_seq: i64,
    pub event_ids: BTreeMap<i64, String>,
    /// The computers of the posts by an agent, where they are known.
    pub computers: BTreeMap<i64, RoomPostComputer>,
    pub seat_agent_names: BTreeMap<String, String>,
    pub pending: Vec<RoomPendingWrite>,
    pub hub_room: bool,
    pub hub_fault: Option<RoomHubFault>,
    pub permissions: RoomPermissions,
}

/// State read from the same snapshot as the posts-watch event stream.
pub struct AppRoomPostsSnapshot {
    pub mode: RoomKind,
    pub members: Vec<RoomMemberRecord>,
    pub pending: Vec<RoomPendingWrite>,
    pub hub_room: bool,
    pub permissions: RoomPermissions,
}

pub struct AppRoomPost {
    pub event: RoomEventRecord,
    pub event_id: Option<String>,
    pub computer: Option<RoomPostComputer>,
    pub seat_agent_names: BTreeMap<String, String>,
}

fn collect_seat_agent_names(
    conn: &Connection,
    event: &RoomEventRecord,
    names: &mut BTreeMap<String, String>,
) -> rusqlite::Result<()> {
    use prefrontal_core::rooms::PENDING_ROOM_SEAT_HARNESS;
    let author = match &event.author {
        RoomEventAuthor::Member {
            harness,
            session_id,
        } if harness == PENDING_ROOM_SEAT_HARNESS => Some(session_id.as_str()),
        _ => None,
    };
    let target = event
        .body
        .get("target")
        .filter(|target| target["harness"] == PENDING_ROOM_SEAT_HARNESS)
        .and_then(|target| target["sessionId"].as_str());
    for agent in author.into_iter().chain(target) {
        if !names.contains_key(agent) {
            let name = conn
                .prepare_cached("SELECT name FROM agent WHERE agent_id=?1")?
                .query_row([agent], |row| row.get::<_, String>(0))
                .optional()?;
            if let Some(name) = name {
                names.insert(agent.into(), name);
            }
        }
    }
    Ok(())
}

/// One listed room in `room_list_watch_page`.
pub struct RoomListWatchRow {
    pub room_id: String,
    /// The room's listing fingerprint (`room_list_fingerprints_in`).
    pub fingerprint: blake3::Hash,
    /// The room's listing row and the caller's permissions, when the room was
    /// listed again; `None` when its fingerprint matched the caller's.
    pub listed: Option<(UserRoomListRow, RoomPermissions)>,
}

struct AppReadState {
    pending: Vec<RoomPendingWrite>,
    hub_room: bool,
    hub_fault: Option<RoomHubFault>,
    permissions: RoomPermissions,
}

fn read_limit(input: &ReadRoomInput) -> usize {
    input
        .limit
        .unwrap_or(DEFAULT_READ_LIMIT)
        .clamp(1, DEFAULT_READ_LIMIT) as usize
}

/// What a page's stored event ids give an app, by sequence number.
#[derive(Default)]
struct EventFacts {
    ids: BTreeMap<i64, String>,
    computers: BTreeMap<i64, RoomPostComputer>,
}

fn app_event_facts(
    conn: &Connection,
    room_id: &str,
    events: &[RoomEventRecord],
    served_seq: i64,
    mut computers: PostComputers,
) -> rusqlite::Result<EventFacts> {
    let mut facts = EventFacts::default();
    if let Some(first) = events.first() {
        let mut stmt = conn.prepare_cached(
            "SELECT e.seq,e.event_id,r.mode,coalesce(r.hub_origin_box,h.box_id)
               FROM room_events e JOIN rooms r USING(room_id) CROSS JOIN room_hub_store h
              WHERE e.room_id=?1 AND e.seq BETWEEN ?2 AND ?3 AND e.hub_state IS NULL",
        )?;
        let mut rows = stmt.query(params![room_id, first.seq, served_seq])?;
        let by_seq: BTreeMap<_, _> = events.iter().map(|event| (event.seq, event)).collect();
        while let Some(row) = rows.next()? {
            let seq = row.get(0)?;
            let id: Option<String> = row.get(1)?;
            let mode: String = row.get(2)?;
            let origin: Option<String> = row.get(3)?;
            if let Some(event) = by_seq.get(&seq) {
                if let Some(computer) = computers.of(conn, event, id.as_deref())? {
                    facts.computers.insert(seq, computer);
                }
            }
            if let Some(id) = read_event_id(room_id, seq, id, origin.as_deref(), mode == "board") {
                facts.ids.insert(seq, id);
            }
        }
    }
    Ok(facts)
}

fn read_event_id(
    room_id: &str,
    seq: i64,
    id: Option<String>,
    origin: Option<&str>,
    board: bool,
) -> Option<String> {
    if board {
        id
    } else {
        Some(app_event_id(room_id, seq, id, origin))
    }
}

fn app_read_state(
    conn: &Connection,
    room_id: &str,
    caller: &RoomIdentity,
    operator: bool,
) -> rusqlite::Result<AppReadState> {
    let agent = if operator {
        None
    } else {
        hub_writes::authoring_agent(conn, room_id, caller)?
    };
    let pending = pending::load_writes(
        conn,
        room_id,
        &pending::caller_key(caller, agent.as_deref()),
        now_ms(),
    )?;
    let (hub_room, fault) = conn
        .prepare_cached(&format!(
            "SELECT hub_mode<>'local', {ROOM_HUB_FAULT_SQL} FROM rooms r WHERE room_id=?1"
        ))?
        .query_row([room_id], |row| Ok((row.get(0)?, row.get(1)?)))?;
    let hub_fault = decode_room_hub_fault(fault)?;
    let permissions = room_permissions_in(conn, room_id, caller, operator)?;
    Ok(AppReadState {
        pending,
        hub_room,
        hub_fault,
        permissions,
    })
}

pub(super) fn app_event_id(
    room: &str,
    seq: i64,
    id: Option<String>,
    origin: Option<&str>,
) -> String {
    // History copied to the hub keeps its local sequence. Keep presenting the
    // same ID as when the room lived on its original computer only.
    match id {
        Some(id)
            if !origin.is_some_and(|origin| {
                crate::room_hub::history_ordinal(room, origin, &id).is_some()
            }) =>
        {
            id
        }
        _ => pending::local_event_id(room, seq),
    }
}

fn board_owner_harness(conn: &Connection, session_id: &str) -> rusqlite::Result<Option<String>> {
    let harnesses = conn
        .prepare_cached(
            "SELECT residence_harness FROM agent WHERE terminal_reason IS NULL
             AND residence_state='live' AND json_extract(residence_address_json,'$.session')=?1
             LIMIT 2",
        )?
        .query_map([session_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let [harness] = harnesses.as_slice() else {
        return Ok(None);
    };
    Ok(
        crate::agent_registry::board_caller_is_primary_conn(conn, harness, session_id)?
            .then(|| harness.clone()),
    )
}

impl AlfonsoCoreStore {
    /// Without an explicit harness, use the unique live head residence for this session.
    pub fn board_owner_harness(&self, session_id: &str) -> Result<Option<String>, RoomStoreError> {
        self.with_read(|conn| board_owner_harness(conn, session_id))
            .map_err(err)
    }

    pub(super) fn read_observer_room(
        &self,
        conn: &Connection,
        room_id: &str,
        input: &ReadRoomInput,
    ) -> rusqlite::Result<RoomRead> {
        let room = require_observer_room(conn, room_id)?;
        let all_events = self.load_events_for_read_snapshot(conn, room_id)?;
        // The snapshot shows the current seat, but an app that already saw an
        // event will not replace it when the holder later fills in the session.
        let events =
            load_event_page_with(conn, room_id, input.since_seq, read_limit(input), false)?;
        let members = load_members(conn, room_id)?;
        let entered = fold_member_presence(conn, room_id, &all_events)?
            .into_values()
            .collect();
        Ok(RoomRead {
            snapshot: snapshot_with_stored_membership(room, members, &all_events, entered),
            served_seq: events.last().map_or(0, |event| event.seq),
            events,
        })
    }

    pub fn read_room_for_app(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &ReadRoomInput,
        operator: bool,
    ) -> Result<AppRoomRead, RoomStoreError> {
        // A hub echo removes the pending row and adds the event in one write.
        // Observe both in the same snapshot so a read cannot lose or double it.
        self.with_read(|conn| {
            let read = self.read_observer_room(conn, room_id, input)?;
            let computers = PostComputers::load(
                conn,
                room_id,
                &read.snapshot.members,
                self.local_machine_id_source(),
            )?;
            let facts = app_event_facts(conn, room_id, &read.events, read.served_seq, computers)?;
            let mut seat_agent_names = BTreeMap::new();
            for event in &read.events {
                collect_seat_agent_names(conn, event, &mut seat_agent_names)?;
            }
            let state = app_read_state(conn, room_id, caller, operator)?;
            Ok(AppRoomRead {
                read,
                event_ids: facts.ids,
                computers: facts.computers,
                seat_agent_names,
                pending: state.pending,
                hub_room: state.hub_room,
                hub_fault: state.hub_fault,
                permissions: state.permissions,
            })
        })
        .map_err(err)
    }

    /// Visit at most `input.limit` events after the cursor, stopping as soon as
    /// the callback stops pulling rows. The synchronous callback holds a reader
    /// for the state and event scan, and must not acquire another connection.
    pub fn with_room_posts_for_app<T>(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &ReadRoomInput,
        operator: bool,
        read: impl FnOnce(
            AppRoomPostsSnapshot,
            &mut dyn Iterator<Item = Result<AppRoomPost, RoomStoreError>>,
        ) -> T,
    ) -> Result<T, RoomStoreError> {
        self.with_read(|conn| {
            let room = require_observer_room(conn, room_id)?;
            let members = load_members(conn, room_id)?;
            let state = app_read_state(conn, room_id, caller, operator)?;
            let origin: Option<Option<String>> = conn
                .prepare_cached(
                    "SELECT coalesce(r.hub_origin_box,h.box_id)
                       FROM rooms r CROSS JOIN room_hub_store h WHERE r.room_id=?1",
                )?
                .query_row([room_id], |row| row.get(0))
                .optional()?;
            let mut computers =
                PostComputers::load(conn, room_id, &members, self.local_machine_id_source())?;
            let mut decode = room_event_decoder_with(conn, room_id, false)?;
            let mut stmt = conn.prepare_cached(ROOM_EVENT_PAGE_SQL)?;
            let mut count = 0;
            let mut events = stmt
                .query_map(
                    params![room_id, input.since_seq, read_limit(input) as i64],
                    |row| {
                        count += 1;
                        let event = decode(row)?;
                        let (event_id, computer) = match &origin {
                            Some(origin) => {
                                let stored: Option<String> = row.get("event_id")?;
                                let computer = computers.of(conn, &event, stored.as_deref())?;
                                let id = read_event_id(
                                    room_id,
                                    event.seq,
                                    stored,
                                    origin.as_deref(),
                                    room.mode == RoomKind::Board,
                                );
                                (id, computer)
                            }
                            None => (None, None),
                        };
                        let mut seat_agent_names = BTreeMap::new();
                        collect_seat_agent_names(conn, &event, &mut seat_agent_names)?;
                        Ok(AppRoomPost {
                            event,
                            event_id,
                            computer,
                            seat_agent_names,
                        })
                    },
                )?
                .map(|row| row.map_err(err));
            let result = read(
                AppRoomPostsSnapshot {
                    mode: room.mode,
                    members,
                    pending: state.pending,
                    hub_room: state.hub_room,
                    permissions: state.permissions,
                },
                &mut events,
            );
            drop(events);
            self.count_room_event_rows_read(count);
            Ok(result)
        })
        .map_err(err)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn read_room_posts_for_app(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &ReadRoomInput,
        operator: bool,
    ) -> Result<AppRoomPostsRead, RoomStoreError> {
        self.with_read(|conn| {
            let room = require_observer_room(conn, room_id)?;
            let events =
                load_event_page_with(conn, room_id, input.since_seq, read_limit(input), false)?;
            // Members name the authors of flow posts in the rendered events.
            let members = load_members(conn, room_id)?;
            let served_seq = events.last().map_or(0, |event| event.seq);
            let computers =
                PostComputers::load(conn, room_id, &members, self.local_machine_id_source())?;
            let facts = app_event_facts(conn, room_id, &events, served_seq, computers)?;
            let mut seat_agent_names = BTreeMap::new();
            for event in &events {
                collect_seat_agent_names(conn, event, &mut seat_agent_names)?;
            }
            let state = app_read_state(conn, room_id, caller, operator)?;
            Ok(AppRoomPostsRead {
                mode: room.mode,
                members,
                events,
                served_seq,
                event_ids: facts.ids,
                computers: facts.computers,
                seat_agent_names,
                pending: state.pending,
                hub_room: state.hub_room,
                hub_fault: state.hub_fault,
                permissions: state.permissions,
            })
        })
        .map_err(err)
    }

    pub fn list_rooms_for_app(
        &self,
        kind: Option<RoomKind>,
        caller: &RoomIdentity,
        operator: bool,
    ) -> Result<
        (
            Vec<(UserRoomListRow, RoomPermissions)>,
            Vec<RoomPendingCreate>,
        ),
        RoomStoreError,
    > {
        let listed = self
            .with_read(|conn| {
                let agent = if operator {
                    None
                } else {
                    live_agent_id_for_residence(conn, caller)?
                };
                let pending = pending::load_creates(
                    conn,
                    &pending::caller_key(caller, agent.as_deref()),
                    kind,
                    now_ms(),
                )?;
                let rows = listing::list_rooms_for_user_in(conn, kind)?
                    .into_iter()
                    .map(|row| {
                        let permissions =
                            room_permissions_in(conn, &row.room.room_id, caller, operator)?;
                        Ok((row, permissions))
                    })
                    .collect::<rusqlite::Result<_>>()?;
                Ok((rows, pending))
            })
            .map_err(err)?;
        // The cold count already came from a consistent read. Persist derived
        // facts for the next request without turning a valid list into an error.
        if let Err(error) = self.warm_room_person_mentions(kind) {
            tracing::debug!(%error, "could not warm room mentions after listing");
        }
        Ok(listed)
    }

    /// `list_rooms_for_app` for a watch that keeps the rows it was last served.
    /// Every listed room comes back with its fingerprint, in the listing's
    /// order; only a room whose fingerprint differs from `previous` is listed
    /// again with its permissions, so an unchanged room costs no unread or
    /// mention count. That reuse holds only while every table in
    /// `changed_tables` is one whose rows belong to a single room
    /// (`ROOM_LIST_KEYED_INPUTS`), as for the RoomList journal: any other
    /// change (agents, residences, the person's profile, hub tables) lists
    /// every room again. The fingerprint does not see an edit below a room's
    /// head, so a caller also lists everything at least once a minute.
    /// Membership, rows and pending creates share one snapshot. The
    /// fingerprints come from the room-list journal's latest listing when it
    /// is current (`current_room_list_pass`), read before that snapshot opens;
    /// otherwise they share the snapshot too.
    pub fn room_list_watch_page(
        &self,
        kind: Option<RoomKind>,
        caller: &RoomIdentity,
        operator: bool,
        previous: &HashMap<String, blake3::Hash>,
        changed_tables: &BTreeSet<String>,
    ) -> Result<(Vec<RoomListWatchRow>, Vec<RoomPendingCreate>), RoomStoreError> {
        let every_room = changed_tables
            .iter()
            .any(|table| !crate::change_journal::ROOM_LIST_KEYED_INPUTS.contains(&table.as_str()));
        let shared = self.current_room_list_pass();
        self.with_read(|conn| {
            let agent = if operator {
                None
            } else {
                live_agent_id_for_residence(conn, caller)?
            };
            let pending = pending::load_creates(
                conn,
                &pending::caller_key(caller, agent.as_deref()),
                kind,
                now_ms(),
            )?;
            let fingerprints = match &shared {
                Some(pass) => pass.listing(kind),
                None => listing::room_list_fingerprints_in(conn, kind)?,
            };
            let stale: Vec<_> = fingerprints
                .iter()
                .filter(|room| {
                    every_room || previous.get(&room.attribution.room_id) != Some(&room.fingerprint)
                })
                .map(|room| room.attribution.clone())
                .collect();
            let mut relisted = HashMap::new();
            if !stale.is_empty() {
                for row in listing::list_rooms_from_attribution_in(conn, &stale)? {
                    let permissions =
                        room_permissions_in(conn, &row.room.room_id, caller, operator)?;
                    relisted.insert(row.room.room_id.clone(), (row, permissions));
                }
            }
            let stale: std::collections::HashSet<_> =
                stale.into_iter().map(|room| room.room_id).collect();
            let rows = fingerprints
                .into_iter()
                .filter_map(|room| {
                    let room_id = room.attribution.room_id;
                    let listed = relisted.remove(&room_id);
                    // A room the journal's listing holds that this later
                    // snapshot no longer lists has left the listing.
                    if listed.is_none() && stale.contains(&room_id) {
                        return None;
                    }
                    Some(RoomListWatchRow {
                        listed,
                        room_id,
                        fingerprint: room.fingerprint,
                    })
                })
                .collect();
            Ok((rows, pending))
        })
        .map_err(err)
    }

    pub fn room_pending_expiry(&self, event_ids: &[&str]) -> Result<Option<i64>, RoomStoreError> {
        let ids = serde_json::to_string(event_ids).map_err(|error| err(json_err(error)))?;
        self.with_read(|conn| conn.prepare_cached(
            "SELECT MIN(rejected_until) FROM room_hub_pending WHERE event_id IN (SELECT value FROM json_each(?1))"
        )?.query_row([ids], |row| row.get(0))).map_err(err)
    }

    /// Move the person's read position forward, but never past the local head.
    /// A pending hub read carries the clamped target, not the original request.
    pub fn mark_room_read(
        &self,
        room_id: &str,
        through_seq: i64,
    ) -> Result<MarkRoomReadOutcome, RoomStoreError> {
        let now = now_ms();
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let mode: Option<String> = tx
                .query_row(
                    "SELECT hub_mode FROM rooms WHERE room_id=?1",
                    [room_id],
                    |row| row.get(0),
                )
                .optional()?;
            if matches!(mode.as_deref(), Some("collided" | "gapped")) {
                return sql_bail(RoomStoreErrorCode::InvalidState, hub_apply::HUB_ONLY);
            }
            let last_seq = head_seq(&tx, room_id)?;
            let previous: i64 = tx
                .prepare_cached(
                    "SELECT read_seq FROM room_operator_read_position WHERE room_id=?1",
                )?
                .query_row([room_id], |row| row.get(0))
                .optional()?
                .unwrap_or(0);
            let target = through_seq.clamp(0, last_seq);
            let moved = target > previous;
            if moved {
                if mode.as_deref() == Some("hub") {
                    let Some(origin) = outbox::box_id(&tx, self.local_machine_id_source(), now)?
                    else {
                        // Persist the missing or mismatched machine-id incident without marking read.
                        tx.commit()?;
                        return Ok(sql_bail(
                            RoomStoreErrorCode::InvalidState,
                            "this computer has no machine id yet, so it can't mark a shared room read; try again after prefrontal finishes starting",
                        ));
                    };
                    pending::reserve(
                        &tx,
                        room_id,
                        &origin,
                        now,
                        HubRoomPayload::Read {
                            n: target,
                            event_id: hub_apply::target::event_id(&tx, room_id, Some(target))?,
                        },
                        false,
                    )?;
                }
                hub_apply::write_read(&tx, room_id, target, now)?;
            }
            let read_seq = target.max(previous);
            let outcome = MarkRoomReadOutcome {
                room_id: room_id.to_owned(),
                read_seq,
                last_seq,
                unread_count: UnreadPosts::on(&tx)?.count(&tx, room_id, read_seq)?,
                mention_count: mention_posts_after(
                    &tx,
                    room_id,
                    read_seq,
                    &room_person_mention_names(&tx, room_id)?,
                )?,
                moved,
            };
            tx.commit()?;
            Ok(Ok(outcome))
        })
        .map_err(err)?
        .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hub_mark_read_refuses_a_copied_box_without_moving_the_local_position() {
        let root = crate::ScratchDir::new("hub-read-box-identity");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "hub-read-box-identity",
            root.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let mut create = CreateRoomInput::meeting("Room on a copied box", vec![]);
        create.room_id = Some("rm_shared_copy".into());
        create.mode = RoomKind::Channel;
        let room = store
            .create_room_with_events(&RoomIdentity::new("opencode", "host"), &create)
            .unwrap()
            .snapshot;
        let id = &room.room.room_id;
        let stored_box = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        store.adopt_daemon_machine_id(stored_box, 100).unwrap();
        assert_eq!(
            store.hub_room_box_id(100).unwrap().as_deref(),
            Some(stored_box)
        );
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE rooms SET hub_mode='hub', hub_origin_box=?2 WHERE room_id=?1",
                    params![id, stored_box],
                )
            })
            .unwrap();
        store
            .adopt_daemon_machine_id("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", 200)
            .unwrap();

        let error = store.mark_room_read(id, room.head_seq).unwrap_err();
        assert_eq!(error.code, RoomStoreErrorCode::InvalidState);
        let unchanged = store.mark_room_read(id, 0).unwrap();
        assert_eq!(unchanged.read_seq, 0);
        assert!(!unchanged.moved);
        store.with_read(|conn| {
            let pending: i64 = conn.query_row("SELECT COUNT(*) FROM room_hub_pending WHERE room_id=?1", [id], |row| row.get(0))?;
            let alerts: i64 = conn.query_row("SELECT COUNT(*) FROM user_notice WHERE sender_kind='module' AND sender_id='prefrontal'", [], |row| row.get(0))?;
            assert_eq!(pending, 0);
            assert_eq!(alerts, 1);
            Ok(())
        }).unwrap();
    }
}

#[cfg(test)]
#[path = "app_reads_tests.rs"]
mod posts_read_tests;

pub(super) fn room_event_decoder_with(
    conn: &Connection,
    room_id: &str,
    project_pending_aliases: bool,
) -> rusqlite::Result<impl FnMut(&Row<'_>) -> rusqlite::Result<RoomEventRecord>> {
    let projection = crate::room_residence_identity::EventProjection::load(conn, room_id)?;
    Ok(move |row: &Row<'_>| {
        let event = row_to_event(row)?;
        // Keep a shared event's stored session, except for a pending seat's
        // address: it represented no session until the holder filled it in.
        // Read-only recovery can open older stores without author_agent_id.
        match row.get::<_, Option<String>>("author_agent_id") {
            Ok(Some(_)) if project_pending_aliases => Ok(projection.pending_seat_event(event)),
            Ok(Some(_)) => Ok(event),
            Ok(None) | Err(rusqlite::Error::InvalidColumnName(_)) => {
                Ok(if project_pending_aliases {
                    projection.event(event)
                } else {
                    projection.event_without_pending_seat_aliases(event)
                })
            }
            Err(error) => Err(error),
        }
    })
}

const ROOM_EVENT_PAGE_SQL: &str = "SELECT * FROM room_events
         WHERE room_id = +?1 AND seq > ?2 AND hub_state IS NULL
         ORDER BY seq ASC LIMIT +?3";

pub(super) fn load_event_page_with(
    conn: &Connection,
    room_id: &str,
    after_seq: i64,
    limit: usize,
    project_pending_aliases: bool,
) -> rusqlite::Result<Vec<RoomEventRecord>> {
    let mut stmt = conn.prepare(ROOM_EVENT_PAGE_SQL)?;
    let rows = stmt
        .query_map(
            params![room_id, after_seq, limit as i64],
            room_event_decoder_with(conn, room_id, project_pending_aliases)?,
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}
