//! Read-only classification of legacy boards before their one-time boot import.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection};

mod inventory;
mod persisted;
pub use inventory::{Disposition, InventoryEntry};
pub use persisted::load_persisted;

pub const NAMESPACE: &str = "board_boot";
pub const VERSION: u32 = 1;
pub const RECEIPT_WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1_000;

#[cfg(test)]
thread_local! {
    pub(crate) static CLASSIFICATION_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Manifest {
    pub rooms: BTreeMap<String, RoomManifest>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct RoomManifest {
    /// `None` denotes an orphan, even if the room has blocks or held events.
    pub agent: Option<String>,
    pub cutoff: i64,
    pub has_blocks: bool,
    pub historical: Option<HistoricalRoom>,
    pub inventory: Vec<InventoryEntry>,
    pub opaque_lane_revisions: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub struct HistoricalRoom {
    pub seq_base: i64,
    pub closed_at: i64,
}

impl RoomManifest {
    pub fn is_held(&self) -> bool {
        self.inventory
            .iter()
            .any(|entry| entry.disposition == Disposition::Held)
    }
}

pub fn boot_applied(conn: &Connection) -> rusqlite::Result<bool> {
    if !relation_exists(conn, "cortexkit_schema_version")? {
        return Ok(false);
    }
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM cortexkit_schema_version
                       WHERE namespace = ?1 AND version >= ?2)",
        params![NAMESPACE, VERSION],
        |row| row.get(0),
    )
}

/// Classify all board rooms and validate that their records can be merged.
/// The caller holds a snapshot (precheck) or the boot migration transaction.
pub fn classify(conn: &Connection, now: i64) -> rusqlite::Result<Manifest> {
    classify_rooms(conn, now, true)
}

fn classify_rooms(conn: &Connection, now: i64, inventory: bool) -> rusqlite::Result<Manifest> {
    #[cfg(test)]
    CLASSIFICATION_CALLS.set(CLASSIFICATION_CALLS.get() + 1);
    let mut rooms = conn
        .prepare("SELECT room_id FROM rooms WHERE mode = 'board'")?
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, RoomManifest::default()))
        })?
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
    if rooms.is_empty() {
        return Ok(Manifest { rooms });
    }

    for (room, claim) in claims(conn)? {
        if claim.agents.len() > 1 {
            return Err(refusal(format!(
                "room {room:?} is claimed by agents {:?}",
                claim.agents
            )));
        }
        if let Some(entry) = rooms.get_mut(&room) {
            entry.agent = claim.agents.into_iter().next();
            // A room alias can outlast a session. When session history also
            // names that room, only a live residence or a current runner
            // binding for the same harness and session makes it current.
            if claim.historical && !claim.current {
                entry.historical = Some(HistoricalRoom {
                    seq_base: 0,
                    closed_at: now,
                });
            }
        }
    }
    let mut block_rooms = BTreeMap::new();
    let mut next_history_base = BTreeMap::<&str, i64>::new();
    let projection_exists = relation_exists(conn, "board_live_blocks")?;
    for (room, entry) in &mut rooms {
        if inventory || !projection_exists {
            inventory::load(conn, room, entry, projection_exists)?;
        } else {
            // Refusal only needs to know whether two rooms have blocks. The
            // boot migration builds the history inventory at its cutoff.
            entry.has_blocks = conn
                .prepare_cached("SELECT EXISTS(SELECT 1 FROM board_live_blocks WHERE room_id=?1)")?
                .query_row([room], |row| row.get(0))?;
        }
        if let Some(agent) = entry.agent.as_deref().filter(|_| entry.has_blocks) {
            if entry.historical.is_some() {
                continue;
            }
            if let Some(previous) = block_rooms.insert(agent, room) {
                return Err(refusal(format!(
                    "agent {agent:?} has blocks in rooms {previous:?} and {room:?}"
                )));
            }
        }
    }
    if inventory {
        for (room, entry) in &mut rooms {
            if let (Some(agent), Some(history)) = (entry.agent.as_deref(), &mut entry.historical) {
                let base = next_history_base.entry(agent).or_insert(-1);
                // Each old room gets its own negative range of board operation
                // IDs. Use the first half for source events and the second
                // for closing each live block, keyed by its last source event.
                *base = entry
                    .cutoff
                    .checked_mul(2)
                    .and_then(|span| base.checked_sub(span))
                    .filter(|_| entry.cutoff >= 0)
                    .ok_or_else(|| {
                        refusal(format!(
                            "room {room:?} cannot allocate historical sequences"
                        ))
                    })?;
                history.seq_base = *base;
            }
        }
    }
    Ok(Manifest { rooms })
}

#[derive(Default)]
struct Claims {
    agents: BTreeSet<String>,
    current: bool,
    historical: bool,
}

#[derive(Clone, Copy)]
enum ClaimKind {
    Current,
    Alias,
    Historical,
}

fn claims(conn: &Connection) -> rusqlite::Result<BTreeMap<String, Claims>> {
    use ClaimKind::{Alias, Current, Historical};
    let mut claims = BTreeMap::<String, Claims>::new();
    if !relation_exists(conn, "agent")? {
        return Ok(claims);
    }
    let has_primary = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('rooms') WHERE name = 'is_primary')",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    let primary = if has_primary {
        "AND r.is_primary = 1"
    } else {
        ""
    };
    for (kind, source, join) in [
        (
            Current,
            "agent_residence",
            "c.residence_harness = r.created_by_harness
             AND c.residence_state = 'live'
             AND json_extract(c.residence_address_json, '$.session') = r.created_by_session_id",
        ),
        (
            Alias,
            "room_residence_alias",
            "c.harness = r.created_by_harness AND c.session_id = r.created_by_session_id",
        ),
        (
            Current,
            "runner_head_binding",
            "c.harness = r.created_by_harness AND c.native_session = r.created_by_session_id",
        ),
        (
            Historical,
            "entorhinal_head_session_end",
            "c.harness = r.created_by_harness AND c.native_session = r.created_by_session_id",
        ),
        (
            Historical,
            "entorhinal_head_registration",
            "c.harness = r.created_by_harness AND c.native_session = r.created_by_session_id",
        ),
        (
            Historical,
            "runner_head_probe_broca_session",
            "r.created_by_harness = 'broca' AND c.native_session = r.created_by_session_id",
        ),
    ] {
        if !relation_exists(conn, source)? {
            continue;
        }
        let mut stmt = conn.prepare(&format!(
            "SELECT r.room_id, c.agent_id FROM rooms AS r
             JOIN {source} AS c ON {join}
             JOIN agent AS a ON a.agent_id = c.agent_id
             WHERE r.mode = 'board' {primary}"
        ))?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let claim = claims.entry(row.get(0)?).or_default();
            claim.agents.insert(row.get(1)?);
            claim.current |= matches!(kind, Current);
            claim.historical |= matches!(kind, Historical);
        }
    }
    Ok(claims)
}

fn refusal(detail: String) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(format!("board boot precheck refused: {detail}"))
}

fn relation_exists(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = ?1 AND type IN ('table', 'view'))",
        [name],
        |row| row.get(0),
    )
}
