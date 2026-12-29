use super::*;

impl AlfonsoCoreStore {
    /// Of `room_ids`, the rooms whose newest post was made at or after `since_ms`.
    pub fn rooms_posted_since<'a>(
        &self,
        room_ids: impl IntoIterator<Item = &'a str>,
        since_ms: i64,
    ) -> Result<std::collections::HashSet<String>, crate::CoreStoreError> {
        self.with_read(|c| {
            let mut newest = c.prepare(
                "SELECT created_at FROM room_events WHERE room_id=?1 AND kind='post'
                  ORDER BY seq DESC LIMIT 1",
            )?;
            let mut posted = std::collections::HashSet::new();
            for room_id in room_ids {
                let at: Option<i64> = newest.query_row([room_id], |row| row.get(0)).optional()?;
                if at.is_some_and(|at| at >= since_ms) {
                    posted.insert(room_id.to_owned());
                }
            }
            Ok(posted)
        })
    }
}

/// `list_rooms_for_user`'s rows read on `c`, board choice included.
pub(crate) fn list_rooms_for_user_in(
    c: &Connection,
    kind: Option<RoomKind>,
) -> rusqlite::Result<Vec<UserRoomListRow>> {
    list_rooms_for_user_rows(c, &list_rooms_for_user_sql(), kind.map(RoomKind::as_str))
}

/// The listing keys selected by the fingerprint query, including the board
/// winner and its attribution. Use them only within that same snapshot.
#[derive(Clone, serde::Serialize)]
pub(crate) struct RoomListAttribution {
    pub(crate) room_id: String,
    agent_id: Option<String>,
    is_current_residence_board: i64,
}

pub(crate) fn list_rooms_from_attribution_in(
    c: &Connection,
    attribution: &[RoomListAttribution],
) -> rusqlite::Result<Vec<UserRoomListRow>> {
    let keys = serde_json::to_string(attribution).map_err(json_err)?;
    list_rooms_for_user_rows(
        c,
        &room_list_projection_sql(
            "SELECT json_extract(value, '$.room_id') AS room_id,
                    json_extract(value, '$.agent_id') AS agent_id,
                    json_extract(value, '$.is_current_residence_board') AS is_current_residence_board
               FROM json_each(?1)",
        ),
        Some(&keys),
    )
}

/// One room `room_list_fingerprints_in` lists, with what a reader compares to
/// decide whether its previous row still holds.
#[derive(Clone)]
pub(crate) struct ListedRoom {
    pub(crate) attribution: RoomListAttribution,
    /// The room's `mode`, so a channel or meeting list can be cut from the
    /// listing of both.
    pub(crate) mode: String,
    pub(crate) updated_at: i64,
    pub(crate) fingerprint: blake3::Hash,
    /// The digest of the member list folded into `fingerprint`
    /// (`room_member_digests_in`): while only member rows change, the
    /// fingerprint moves only if this does.
    pub(crate) members: blake3::Hash,
}
prefrontal_core::held_bytes!(RoomListAttribution { room_id, agent_id });
prefrontal_core::held_bytes!(ListedRoom { attribution, mode });

/// The member list a fingerprint folds in for the room `room_id` names: every
/// member's identity, role, RSVP and name. The listing shows the count and the
/// owner seat's name, and the operator's permissions follow their role. A role
/// change need not move updated_at, so the columns themselves are compared.
/// Read cursors and their update timestamp are left out: serving or
/// acknowledging a page changes neither the member list nor its permissions.
fn member_list_sql(room_id: &str) -> String {
    format!(
        "(SELECT COUNT(*) || ':' || COALESCE(group_concat(
             quote(m.harness) || quote(m.session_id) || quote(m.agent_id) || quote(m.role)
                  || quote(m.rsvp) || quote(m.display_name),
             ',' ORDER BY m.harness, m.session_id), '')
           FROM room_members m WHERE m.room_id = {room_id})"
    )
}

/// One fingerprint per room the listing shows for `kind`, from a single
/// query: the room row, its attribution, head seq, its member list
/// (`member_list_sql`), the operator's read position and the mention index
/// state. While only values associated with individual rooms change, a room
/// whose fingerprint is unchanged has an unchanged listing row and operator
/// permissions, so a reader can reuse its previous row instead of running the
/// per-room queries again. Rooms come in the listing's order
/// (`room_list_projection_sql`).
pub(crate) fn room_list_fingerprints_in(
    c: &Connection,
    kind: Option<RoomKind>,
) -> rusqlite::Result<Vec<ListedRoom>> {
    read_room_list_fingerprints(
        c,
        &listed_rooms_sql(ROOM_LIST_KIND_FILTER),
        [kind.map(RoomKind::as_str)],
    )
}

pub(crate) fn all_room_list_fingerprints_in(c: &Connection) -> rusqlite::Result<Vec<ListedRoom>> {
    read_room_list_fingerprints(c, &listed_rooms_sql(""), [])
}

pub(crate) fn board_list_fingerprints_in(c: &Connection) -> rusqlite::Result<Vec<ListedRoom>> {
    read_room_list_fingerprints(c, &listed_rooms_sql("WHERE r.mode = 'board'"), [])
}

/// Attribute just the named channel and meeting rows, starting at their keys
/// so SQLite need not scan rooms without planner statistics. A board row from
/// this query identifies its kind only; ranking boards needs the other boards.
pub(crate) fn named_room_list_fingerprints_in(
    c: &Connection,
    ids: &std::collections::BTreeSet<String>,
) -> rusqlite::Result<Vec<ListedRoom>> {
    let ids = serde_json::to_string(ids).map_err(json_err)?;
    read_room_list_fingerprints(
        c,
        "SELECT value AS room_id, NULL AS agent_id, 0 AS is_current_residence_board FROM json_each(?1)",
        [ids],
    )
}

fn read_room_list_fingerprints(
    c: &Connection,
    listed: &str,
    params: impl rusqlite::Params,
) -> rusqlite::Result<Vec<ListedRoom>> {
    let sql = format!(
        "SELECT listed.room_id, listed.agent_id, listed.is_current_residence_board, r.*,
                {ROOM_HUB_FAULT_SQL},
                (SELECT MAX(seq) FROM room_events e WHERE e.room_id = r.room_id) AS head_seq,
                {} AS members,
                (SELECT p.read_seq FROM room_operator_read_position p WHERE p.room_id = r.room_id) AS read_seq,
                (SELECT s.through_seq FROM room_person_mention_state s WHERE s.room_id = r.room_id) AS mention_through_seq,
                (SELECT s.complete FROM room_person_mention_state s WHERE s.room_id = r.room_id) AS mention_complete,
                (SELECT s.names_json FROM room_person_mention_state s WHERE s.room_id = r.room_id) AS mention_names
           FROM ({listed}) listed CROSS JOIN rooms r ON r.room_id = listed.room_id
          ORDER BY r.updated_at DESC, r.room_id ASC",
        member_list_sql("r.room_id"),
    );
    let mut stmt = c.prepare_cached(&sql)?;
    #[cfg(test)]
    room_list_counters::count_fingerprint_pass();
    let columns = stmt.column_count();
    let members = stmt.column_index("members")?;
    let rows = stmt.query_map(params, |row| {
        Ok(ListedRoom {
            attribution: RoomListAttribution {
                room_id: row.get(0)?,
                agent_id: row.get(1)?,
                is_current_residence_board: row.get(2)?,
            },
            mode: row.get("mode")?,
            updated_at: row.get("updated_at")?,
            fingerprint: crate::change_journal::hash_row_values(row, columns)?,
            members: blake3::hash(row.get::<_, String>(members)?.as_bytes()),
        })
    })?;
    let collected = rows.collect::<rusqlite::Result<Vec<_>>>();
    collected
}

/// The member-list digest `room_list_fingerprints_in` takes for each room in
/// `room_ids`, read without the rest of the fingerprint.
pub(crate) fn room_member_digests_in(
    c: &Connection,
    room_ids: &[&str],
) -> rusqlite::Result<std::collections::HashMap<String, blake3::Hash>> {
    let ids = serde_json::to_string(room_ids).map_err(json_err)?;
    let mut stmt = c.prepare_cached(&format!(
        "SELECT listed.value, {} FROM json_each(?1) listed",
        member_list_sql("listed.value")
    ))?;
    let rows = stmt.query_map([ids], |row| {
        Ok((
            row.get::<_, String>(0)?,
            blake3::hash(row.get::<_, String>(1)?.as_bytes()),
        ))
    })?;
    let collected = rows.collect::<rusqlite::Result<std::collections::HashMap<_, _>>>();
    collected
}

/// Counts listing rows computed on this thread: each one costs the per-room
/// unread and mention queries. Also counts fingerprint queries, whether they
/// enumerate the listing or read named rooms.
#[cfg(test)]
pub(crate) mod room_list_counters {
    use std::cell::Cell;

    thread_local! {
        static ROWS_COMPUTED: Cell<usize> = const { Cell::new(0) };
        static FINGERPRINT_PASSES: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn reset() {
        ROWS_COMPUTED.with(|count| count.set(0));
        FINGERPRINT_PASSES.with(|count| count.set(0));
    }

    pub(crate) fn rows_computed() -> usize {
        ROWS_COMPUTED.with(Cell::get)
    }

    pub(crate) fn fingerprint_passes() -> usize {
        FINGERPRINT_PASSES.with(Cell::get)
    }

    pub(super) fn count_row() {
        ROWS_COMPUTED.with(|count| count.set(count.get() + 1));
    }

    pub(super) fn count_fingerprint_pass() {
        FINGERPRINT_PASSES.with(|count| count.set(count.get() + 1));
    }
}

/// Listing rows computed in this process, from any thread: each one costs the
/// per-room unread and mention queries. One relaxed add per row; tests of the
/// watches that reuse rows read it.
static ROWS_LISTED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[doc(hidden)]
pub fn room_list_rows_listed() -> usize {
    ROWS_LISTED.load(std::sync::atomic::Ordering::Relaxed)
}

fn list_rooms_for_user_rows(
    c: &Connection,
    sql: &str,
    param: Option<&str>,
) -> rusqlite::Result<Vec<UserRoomListRow>> {
    // `rooms.list_for_user` lists rooms for the person, so every row
    // is theirs: each carries what that person has not read yet and, among
    // those posts, the ones that name them. The SQL already keeps only each
    // agent's chosen board, so no other board pays for the per-room queries.
    // The names that mention the person come from their profile, the same for
    // every room, so they are read once per listing.
    let person_names = room_person_mention_names(c, "")?;
    let unread = UnreadPosts::on(c)?;
    let mut stmt = c.prepare_cached(sql)?;
    let rows = stmt.query_map([param], |row| {
        ROWS_LISTED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        #[cfg(test)]
        room_list_counters::count_row();
        let room = row_to_room(row)?;
        let head_seq: i64 = row.get("head_seq")?;
        let member_count: i64 = row.get("member_count")?;
        let display_name: Option<String> = row
            .get::<_, Option<String>>("display_name")?
            .filter(|name| !name.trim().is_empty());
        let project_root: Option<String> = row
            .get::<_, Option<String>>("project_root")?
            .filter(|root| !root.trim().is_empty());
        let agent_id: Option<String> = row
            .get::<_, Option<String>>("agent_id")?
            .filter(|agent_id| !agent_id.trim().is_empty());
        let operator_read_seq: i64 = row.get("operator_read_seq")?;
        let unread_count = unread.count(c, &room.room_id, operator_read_seq)?;
        let mention_count =
            mention_posts_after(c, &room.room_id, operator_read_seq, &person_names)?;
        Ok(UserRoomListRow {
            room,
            hub_fault: decode_room_hub_fault(row.get("hub_fault")?)?,
            head_seq,
            member_count,
            display_name,
            project_root,
            agent_id,
            unread_count,
            mention_count,
        })
    })?;
    let collected = rows.collect::<rusqlite::Result<Vec<_>>>();
    collected
}

/// The observer listing's SQL. Its `agent` lookups compare the owner session
/// as `+r.created_by_session_id`: the unary plus drops the column's TEXT
/// affinity, without which SQLite cannot use the expression index
/// `agent_live_residence_session_idx` and scans every live agent once per
/// listed room.
pub(crate) fn list_rooms_for_user_sql() -> String {
    room_list_projection_sql(&listed_rooms_sql(ROOM_LIST_KIND_FILTER))
}

const ROOM_LIST_KIND_FILTER: &str = "WHERE (?1 IS NULL AND r.mode != 'board') OR r.mode = ?1";

/// Select room IDs and their board attribution, optionally for just one kind.
/// Every channel and meeting is listed. The phone's board surface belongs to
/// registry agents, not sessions, so a board is listed only as its agent's
/// chosen board: the one in the agent's current residence session if there
/// is one, otherwise the most recently updated. A rotated or ephemeral
/// session's board stays readable but is not listed, and a board no agent can
/// be attributed to is never listed. Only `rooms` and the attribution lookups
/// run here, so a board that is not chosen costs no per-room work.
fn listed_rooms_sql(filter: &str) -> String {
    let project_fallback_leg = "(
                                SELECT CASE WHEN COUNT(DISTINCT a2.agent_id) = 1 THEN MIN(a2.agent_id) END
                                  FROM agent a2
                                 WHERE a2.terminal_reason IS NULL
                                   AND a2.project_id IS NOT NULL
                                   AND a2.project_id = (
                                       SELECT n2.project_id FROM primary_session_evidence n2
                                        WHERE n2.session_id = r.created_by_session_id
                                   )
                                )";
    format!(
        "SELECT room_id, agent_id, is_current_residence_board FROM (
            SELECT owner.*, ROW_NUMBER() OVER (
                       PARTITION BY owner.agent_id
                       ORDER BY owner.is_current_residence_board DESC,
                                owner.updated_at DESC, owner.room_id ASC
                   ) AS board_rank
              FROM (
                SELECT r.room_id, r.mode, r.updated_at,
                       CASE WHEN r.mode = 'board' THEN COALESCE(
                           (
                           SELECT CASE WHEN COUNT(*) = 1 THEN MIN(a.agent_id) END
                             FROM agent a
                            WHERE a.terminal_reason IS NULL
                              AND a.residence_harness = r.created_by_harness
                              AND json_extract(a.residence_address_json, '$.session') = +r.created_by_session_id
                           ),
                           -- Session rotation fallback: a residence points at the
                           -- CURRENT session only, so every host restart orphans the
                           -- previous session's board (measured 19 of 40 rows bare on
                           -- the phone). The owner session's project still names its
                           -- head agent uniquely; attribute through it, still
                           -- refusing when the project maps to several agents.
                           {project_fallback_leg}
                       ) END AS agent_id,
                       CASE WHEN r.mode = 'board' THEN (
                           SELECT COUNT(*) = 1
                             FROM agent a
                            WHERE a.terminal_reason IS NULL
                              AND a.residence_harness = r.created_by_harness
                              AND json_extract(a.residence_address_json, '$.session') = +r.created_by_session_id
                       ) ELSE 0 END AS is_current_residence_board
                  FROM rooms r
                  {filter}
              ) owner
          )
          WHERE mode != 'board' OR (agent_id IS NOT NULL AND board_rank = 1)"
    )
}

/// Hydrate the selected rooms without repeating board choice when the
/// fingerprint query already produced their attribution.
fn room_list_projection_sql(listed: &str) -> String {
    format!(
                    "SELECT resolved.*,
                            CASE WHEN resolved.mode = 'board' THEN COALESCE(
                                NULLIF(TRIM(resolved.owner_seat_display_name), ''),
                                (SELECT registry_agent.name FROM agent registry_agent
                                  WHERE registry_agent.agent_id = resolved.agent_id)
                            ) END AS display_name
                       FROM (
                     SELECT r.*, {ROOM_HUB_FAULT_SQL} AS hub_fault,
                            COALESCE((SELECT MAX(seq) FROM room_events e WHERE e.room_id = r.room_id), 0) AS head_seq,
                            COALESCE((SELECT COUNT(*) FROM room_members m WHERE m.room_id = r.room_id), 0) AS member_count,
                            -- The person's read position and the posts after it that name
                            -- them: the phone shows these beside every room.
                            COALESCE((SELECT p.read_seq FROM room_operator_read_position p WHERE p.room_id = r.room_id), 0) AS operator_read_seq,
                            CASE WHEN r.mode = 'board' THEN (
                                SELECT board_member.display_name
                                  FROM room_members board_member
                                 WHERE board_member.room_id = r.room_id
                                    AND board_member.harness = r.created_by_harness
                                    AND board_member.session_id = r.created_by_session_id
                                  LIMIT 1
                             ) END AS owner_seat_display_name,
                            -- Project attribution for observer surfaces (the phone groups
                            -- boards by project). Rooms carry no project column of their own,
                            -- so resolve the OWNER SESSION's directory: primary_session_evidence is the
                            -- live primary-session registry (authoritative, one row per
                            -- live primary-session registry (one row per verified primary).
                            -- NULL when none knows the session, which readers must treat as
                            -- unattributed rather than as a project named 'unknown'.
                            (SELECT n.directory FROM primary_session_evidence n
                              WHERE n.session_id = r.created_by_session_id) AS project_root,
                            listed.agent_id AS agent_id,
                            listed.is_current_residence_board AS is_current_residence_board
                        FROM ({listed}) listed CROSS JOIN rooms r ON r.room_id = listed.room_id
                       ) AS resolved
                       ORDER BY resolved.updated_at DESC, resolved.room_id ASC",
                )
}
