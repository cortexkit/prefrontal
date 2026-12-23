use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension};

use crate::board_boot::source::LegacyItem;
use crate::board_manifest::RoomManifest;
use crate::board_records::{reserve_history_item_id, OccurrenceKey};

use super::{failure, source, Batch, Run, PLAN_BATCH_ROWS};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct CopyKey(pub String, pub i64);

pub(super) fn copies(items: Vec<LegacyItem>) -> impl Iterator<Item = (CopyKey, LegacyItem)> {
    let mut ordinals = BTreeMap::<String, i64>::new();
    items.into_iter().map(move |item| {
        let key = item.legacy_key();
        let ordinal = ordinals.entry(key.clone()).or_default();
        let coordinate = CopyKey(key, *ordinal);
        *ordinal += 1;
        (coordinate, item)
    })
}

struct Occurrence {
    copy: CopyKey,
    start: i64,
    last_seen: i64,
    end: Option<i64>,
    cutoff_id: Option<String>,
}

pub(super) fn room(
    run: &mut Run<'_>,
    room: &str,
    manifest: &RoomManifest,
    agent: &str,
) -> super::Result<()> {
    let blocks = run.store.with_read(|conn| {
        let mut stmt = conn.prepare_cached(
            "SELECT block_id FROM board_history_plan WHERE room_id = ?1 AND complete = 1",
        )?;
        let complete = stmt
            .query_map([room], |row| row.get(0))?
            .collect::<rusqlite::Result<BTreeSet<String>>>()?;
        Ok(source::block_ids(conn, room, manifest.cutoff)?
            .into_iter()
            .filter(|id| !complete.contains(id))
            .collect::<Vec<_>>())
    })?;
    for block in blocks {
        let (pending, tip) = run
            .store
            .with_read(|conn| read_block(conn, room, manifest, agent, &block))?;
        // Each occurrence can add both a reservation and a plan row. Leave a
        // row for the progress marker, even on a block with no items at all.
        let per_batch = (PLAN_BATCH_ROWS - 1) / 2;
        let mut pending = pending.as_slice();
        loop {
            let (written, complete) = run.write(Batch::Plan, |tx, expired| {
                let mut insert = tx.prepare_cached("INSERT INTO board_history_occurrence VALUES (?1,?2,?3,?4,?5,?6,?7,?8)")?;
                let mut written = 0;
                for occurrence in pending.iter().take(per_batch) {
                    if written != 0 && expired() {
                        break;
                    }
                    let CopyKey(key, ordinal) = &occurrence.copy;
                    let id = match &occurrence.cutoff_id {
                        Some(id) => id.clone(),
                        None => reserve_history_item_id(tx, agent, OccurrenceKey {
                            room_id: room, block_id: &block, legacy_key: key,
                            start_ordinal: *ordinal, start_seq: occurrence.start,
                        })?,
                    };
                    insert.execute(params![room, block, key, ordinal, occurrence.start, occurrence.last_seen, occurrence.end, id])?;
                    written += 1;
                }
                let complete = written == pending.len();
                let seq = if complete { tip } else { progress(&pending[written - 1]) };
                // The resume scan can find more unpersisted rows at the same
                // seq. Only a complete block can be skipped on the next run.
                tx.execute("INSERT INTO board_history_plan VALUES (?1,?2,?3,?4)
                    ON CONFLICT(room_id,block_id) DO UPDATE SET
                      last_planned_seq = max(last_planned_seq, excluded.last_planned_seq), complete = excluded.complete",
                    params![room, block, seq, complete])?;
                Ok((written, complete))
            })?;
            if complete {
                break;
            }
            pending = &pending[written..];
        }
    }
    Ok(())
}

fn progress(occurrence: &Occurrence) -> i64 {
    occurrence.end.unwrap_or(occurrence.last_seen)
}

fn read_block(
    conn: &Connection,
    room: &str,
    manifest: &RoomManifest,
    agent: &str,
    block: &str,
) -> rusqlite::Result<(Vec<Occurrence>, i64)> {
    let revisions = source::block_events(conn, room, block, manifest.cutoff)?;
    let mut persisted = conn.prepare_cached("SELECT legacy_key,start_ordinal,start_seq FROM board_history_occurrence WHERE room_id = ?1 AND block_id = ?2")?;
    let persisted = persisted
        .query_map(params![room, block], |row| {
            Ok((CopyKey(row.get(0)?, row.get(1)?), row.get::<_, i64>(2)?))
        })?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    let mut identity = conn.prepare_cached(
        "SELECT assigned_id FROM board_cutover_identity
        WHERE agent = ?1 AND room_id = ?2 AND block_id = ?3 AND legacy_key = ?4 AND ordinal = ?5",
    )?;

    // If the cutoff revises a lane to an unconverted kind (such as chat),
    // boot imports no items from that block into the identity map.
    let tip = revisions
        .iter()
        .rev()
        .find(|event| {
            event.body().is_some_and(|body| {
                body.kind().is_some()
                    && event
                        .lane
                        .as_deref()
                        .and_then(prefrontal_core::rooms::BoardLane::parse)
                        .is_some()
            })
        })
        .map_or(0, |event| event.seq);
    let mut open = BTreeMap::<CopyKey, Occurrence>::new();
    let mut done = Vec::new();
    for event in &revisions {
        let Some(body) = event.body().filter(|body| event.eligible(manifest, body)) else {
            continue;
        };
        let mut next = BTreeMap::new();
        let revision = event.revision(&body);
        let retired = revision
            .as_ref()
            .is_some_and(|revision| revision.block.retired_at.is_some());
        if let Some(payload) = revision.and_then(|revision| revision.lane) {
            for (copy, _) in copies(payload.items) {
                let mut occurrence = open.remove(&copy).unwrap_or_else(|| Occurrence {
                    copy: copy.clone(),
                    start: event.seq,
                    last_seen: event.seq,
                    end: None,
                    cutoff_id: None,
                });
                occurrence.last_seen = event.seq;
                if event.seq == tip && manifest.historical.is_none() {
                    occurrence.cutoff_id = Some(identity.query_row(params![agent, room, block, copy.0, copy.1], |row| row.get(0)).optional()?
                        .ok_or_else(|| failure(format!("missing cutoff identity in room {room:?}, block {block:?}, copy {copy:?}")))?);
                }
                if retired {
                    occurrence.end = Some(event.seq);
                    done.push(occurrence);
                } else {
                    next.insert(copy, occurrence);
                }
            }
        }
        // Missing copies, a switch away from a lane, and opaque revisions all
        // end the previous occurrences. Never infer continuity across opacity.
        done.extend(open.into_values().map(|mut occurrence| {
            occurrence.end = Some(event.seq);
            occurrence
        }));
        open = next;
    }
    done.extend(open.into_values().map(|mut occurrence| {
        if manifest.historical.is_some() {
            occurrence.end = Some(manifest.cutoff);
        }
        occurrence
    }));
    done.retain(|occurrence| !persisted.contains(&(occurrence.copy.clone(), occurrence.start)));
    done.sort_unstable_by(|a, b| {
        (progress(a), a.start, &a.copy).cmp(&(progress(b), b.start, &b.copy))
    });
    Ok((done, tip))
}

pub(super) struct Assigned(BTreeMap<CopyKey, Vec<(i64, i64, String)>>);

impl Assigned {
    pub fn load(conn: &Connection, room: &str, block: &str) -> rusqlite::Result<Self> {
        let mut stmt = conn.prepare_cached("SELECT legacy_key,start_ordinal,start_seq,last_seen_seq,assigned_id
            FROM board_history_occurrence WHERE room_id = ?1 AND block_id = ?2 ORDER BY legacy_key,start_ordinal,start_seq")?;
        let mut rows = stmt.query(params![room, block])?;
        let mut by_copy = BTreeMap::<_, Vec<_>>::new();
        while let Some(row) = rows.next()? {
            by_copy
                .entry(CopyKey(row.get(0)?, row.get(1)?))
                .or_default()
                .push((row.get(2)?, row.get(3)?, row.get(4)?));
        }
        Ok(Self(by_copy))
    }

    pub fn id(&self, copy: &CopyKey, seq: i64) -> rusqlite::Result<String> {
        let find = || {
            let history = self.0.get(copy)?;
            let index = history
                .partition_point(|(start, _, _)| *start <= seq)
                .checked_sub(1)?;
            let (_, last_seen, id) = &history[index];
            (*last_seen >= seq).then(|| id.clone())
        };
        find().ok_or_else(|| {
            failure(format!(
                "missing planned occurrence {copy:?} at source seq {seq}"
            ))
        })
    }
}
