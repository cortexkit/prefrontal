use rusqlite::Connection;

use super::{Disposition, HistoricalRoom, InventoryEntry, Manifest, RoomManifest};

impl Disposition {
    fn read(value: String) -> rusqlite::Result<Self> {
        match value.as_str() {
            "converted" => Ok(Self::Converted),
            "folded" => Ok(Self::Folded),
            "dropped" => Ok(Self::Dropped),
            "held" => Ok(Self::Held),
            _ => Err(rusqlite::Error::InvalidParameterName(format!(
                "invalid board inventory disposition {value:?}"
            ))),
        }
    }
}

/// Read the recorded cutoffs and dispositions without reclassifying source rooms.
pub fn load_persisted(conn: &Connection) -> rusqlite::Result<Manifest> {
    let mut rooms = conn.prepare(
        "SELECT room_id, agent, cutoff, has_blocks, opaque_lane_revisions,
                history_seq_base, history_closed_at FROM board_cutover_room",
    )?;
    let mut inventory = conn.prepare(
        "SELECT event_kind, lane, block_kind, disposition, render_visible
         FROM board_cutover_inventory WHERE room_id = ?1 ORDER BY ordinal",
    )?;
    let rooms = rooms
        .query_map([], |row| {
            let room: String = row.get(0)?;
            let entries = inventory.query_map([&room], |row| {
                Ok(InventoryEntry {
                    event_kind: row.get(0)?,
                    lane: row.get(1)?,
                    block_kind: row.get(2)?,
                    disposition: Disposition::read(row.get(3)?)?,
                    render_visible: row.get(4)?,
                })
            })?;
            Ok((
                room,
                RoomManifest {
                    agent: row.get(1)?,
                    cutoff: row.get(2)?,
                    has_blocks: row.get(3)?,
                    opaque_lane_revisions: crate::sql_int::get(row, 4)?,
                    historical: row
                        .get::<_, Option<i64>>(5)?
                        .map(|seq_base| {
                            Ok::<_, rusqlite::Error>(HistoricalRoom {
                                seq_base,
                                closed_at: row.get(6)?,
                            })
                        })
                        .transpose()?,
                    inventory: entries.collect::<rusqlite::Result<_>>()?,
                },
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(Manifest { rooms })
}
