use rusqlite::{params, Connection};

use crate::board_manifest::RoomManifest;
use crate::board_records::Origin;

use super::{
    diff::{EventDiff, RoomDiff},
    failure,
};

pub(super) fn room(
    conn: &Connection,
    room: &str,
    manifest: &RoomManifest,
    agent: &str,
) -> rusqlite::Result<()> {
    let mut ledger = conn.prepare_cached(
        "SELECT seq, entry_count FROM board_history_ledger WHERE room_id = ?1 ORDER BY seq",
    )?;
    let mut ledger = ledger.query([room])?;
    let base = manifest.historical.as_ref().map_or(0, |room| room.seq_base);
    let mut entries = conn.prepare_cached(
        "SELECT coalesce(source_seq, seq - ?3) AS progress, count(*), count(DISTINCT ordinal),
                min(ordinal), max(ordinal), min(agent = ?2), min(seq), max(seq), count(source_seq)
         FROM board_change_log WHERE source_room_id = ?1 GROUP BY progress ORDER BY progress",
    )?;
    let mut entries = entries.query(params![room, agent, base])?;

    // Walk source independently of the conversion cursor. Comparing sorted
    // streams detects omissions, extra keys, duplicates and incorrect counts.
    let mut diff = RoomDiff::new(room, manifest, 0);
    while let Some(page) = diff.page(conn)? {
        for event in page {
            let EventDiff::Changes(op) = event else {
                return Err(failure(format!("cannot verify opaque room {room:?}")));
            };
            let expected = op.changes.len() as i64;
            let (seq, source_count) = match op.origin {
                Origin::Legacy { seq, .. } => (seq, expected),
                Origin::SessionCutoff { .. } => (op.seq - base, 0),
                Origin::Native => unreachable!("room conversion emits only legacy history"),
            };
            let fail = |detail: &str| {
                failure(format!(
                    "verification failed for room {room:?}, source seq {seq}: {detail}"
                ))
            };
            let row = ledger
                .next()?
                .ok_or_else(|| fail("missing conversion ledger row"))?;
            if row.get::<_, i64>(0)? != seq || row.get::<_, i64>(1)? != expected {
                return Err(fail("ledger seq or count differs from the recomputed diff"));
            }
            let row = entries
                .next()?
                .ok_or_else(|| fail("missing change log entries"))?;
            if row.get::<_, i64>(0)? != seq || row.get::<_, i64>(1)? != expected {
                return Err(fail("entry seq or count differs from the recomputed diff"));
            }
            if row.get::<_, i64>(2)? != expected
                || row.get::<_, i64>(3)? != 0
                || row.get::<_, i64>(4)? != expected - 1
                || !row.get::<_, bool>(5)?
                || row.get::<_, i64>(6)? != op.seq
                || row.get::<_, i64>(7)? != op.seq
                || row.get::<_, i64>(8)? != source_count
            {
                return Err(fail("invalid or repeated entry keys"));
            }
        }
    }
    if ledger.next()?.is_some() || entries.next()?.is_some() {
        return Err(failure(format!(
            "verification failed for room {room:?}: unexpected conversion ledger or entry key"
        )));
    }
    Ok(())
}
