use std::collections::{BTreeMap, BTreeSet};

use rusqlite::Connection;

use crate::board_manifest::RoomManifest;
use crate::board_records::{
    item_change, Actor, Block, BlockAspect, Change, ChangeOp, Item, ItemAspect, Lane, LaneAspect,
    LaneValue, Origin, Revision,
};

use super::{plan, source};

enum Snapshot {
    Lane(LaneValue, Vec<Item>),
    Block(Block),
}

impl Snapshot {
    fn read(revision: source::Revision, assigned: &plan::Assigned) -> rusqlite::Result<Self> {
        let block = revision.block;
        let Some(payload) = revision.lane else {
            return Ok(Self::Block(block));
        };
        let attachments = payload.attachments();
        let items = plan::copies(payload.items)
            .enumerate()
            .map(|(position, (copy, item))| {
                let id = assigned.id(&copy, block.last_seq)?;
                Ok(item.into_record(id, &block, position))
            })
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let lane = Lane {
            owning_flow: block
                .block_id
                .strip_prefix("virtual:flow:")
                .map(str::to_owned),
            id: block.block_id,
            title: payload.title,
            status: payload.status,
            rev: block.rev,
            // Legacy revisions do not store a lane position. The old reader
            // computed display order from the current set of lanes.
            position: 0,
            updated_at: block.updated_at,
            last_seq: block.last_seq,
            retired_at: block.retired_at,
        };
        Ok(Self::Lane(LaneValue { lane, attachments }, items))
    }

    fn map_seq(&mut self, base: i64) {
        match self {
            Self::Lane(lane, _) => lane.lane.last_seq += base,
            Self::Block(block) => block.last_seq += base,
        }
    }
}

struct BlockState {
    assigned: plan::Assigned,
    previous: Option<Snapshot>,
}

pub(super) enum EventDiff {
    Changes(ChangeOp),
    Opaque(i64),
}

pub(super) struct RoomDiff<'a> {
    room: &'a str,
    manifest: &'a RoomManifest,
    after: i64,
    after_tip: i64,
    blocks: BTreeMap<String, BlockState>,
}

impl<'a> RoomDiff<'a> {
    pub fn new(room: &'a str, manifest: &'a RoomManifest, after: i64) -> Self {
        Self {
            room,
            manifest,
            after,
            after_tip: after.saturating_sub(manifest.cutoff).max(0),
            blocks: BTreeMap::new(),
        }
    }

    pub fn page(&mut self, conn: &Connection) -> rusqlite::Result<Option<Vec<EventDiff>>> {
        let events = source::page(conn, self.room, self.manifest.cutoff, self.after)?;
        if events.is_empty() {
            return self.cutoff_page(conn);
        }
        let mut diffs = Vec::new();
        for event in events {
            self.after = event.seq;
            let Some(body) = event
                .body()
                .filter(|body| event.eligible(self.manifest, body))
            else {
                continue;
            };
            let Some(revision) = event.revision(&body) else {
                diffs.push(EventDiff::Opaque(event.seq));
                break;
            };
            let base = self
                .manifest
                .historical
                .as_ref()
                .map_or(0, |room| room.seq_base);
            let supersedes = revision.supersedes.map(|seq| seq.saturating_add(base));
            let block = &revision.block.block_id;
            let state = match self.blocks.entry(block.clone()) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let assigned = plan::Assigned::load(conn, self.room, block)?;
                    // After a restart, the previous block revision can be in
                    // an already committed batch. Seek it by the block index.
                    let previous =
                        source::previous(conn, self.room, self.manifest, block, event.seq)?
                            .map(|old| {
                                let mut snapshot = Snapshot::read(old, &assigned)?;
                                snapshot.map_seq(base);
                                Ok::<_, rusqlite::Error>(snapshot)
                            })
                            .transpose()?;
                    entry.insert(BlockState { assigned, previous })
                }
            };
            let mut current = Snapshot::read(revision, &state.assigned)?;
            current.map_seq(base);
            let changes = diff(state.previous.as_ref(), &current, supersedes);
            state.previous = Some(current);
            diffs.push(EventDiff::Changes(ChangeOp {
                seq: event.seq + base,
                origin: Origin::Legacy {
                    room_id: self.room.to_owned(),
                    seq: event.seq,
                },
                actor: event.actor(&body),
                occurred_at: event.at,
                changes,
            }));
        }
        Ok(Some(diffs))
    }

    fn cutoff_page(&mut self, conn: &Connection) -> rusqlite::Result<Option<Vec<EventDiff>>> {
        let Some(history) = &self.manifest.historical else {
            return Ok(None);
        };
        let tips = source::live_tips(conn, self.room, self.after_tip, self.manifest.cutoff)?;
        if tips.is_empty() {
            return Ok(None);
        }
        let mut diffs = Vec::new();
        for event in tips {
            self.after_tip = event.seq;
            let Some(body) = event
                .body()
                .filter(|body| event.eligible(self.manifest, body))
            else {
                continue;
            };
            let Some(revision) = event.revision(&body) else {
                diffs.push(EventDiff::Opaque(event.seq));
                break;
            };
            if revision.block.retired_at.is_some() {
                continue;
            }
            let id = &revision.block.block_id;
            let assigned = plan::Assigned::load(conn, self.room, id)?;
            let mut prior = Snapshot::read(revision, &assigned)?;
            prior.map_seq(history.seq_base);
            let seq = history.seq_base + self.manifest.cutoff + event.seq;
            let closed = close(&prior, seq, history.closed_at);
            diffs.push(EventDiff::Changes(ChangeOp {
                seq,
                origin: Origin::SessionCutoff {
                    room_id: self.room.to_owned(),
                },
                actor: Actor::System,
                occurred_at: history.closed_at,
                changes: diff(Some(&prior), &closed, Some(history.seq_base + event.seq)),
            }));
        }
        Ok(Some(diffs))
    }
}

fn close(prior: &Snapshot, seq: i64, at: i64) -> Snapshot {
    match prior {
        Snapshot::Block(block) => {
            let mut block = block.clone();
            block.rev = block.rev.saturating_add(1);
            block.last_seq = seq;
            block.updated_at = at;
            block.retired_at = Some(at);
            Snapshot::Block(block)
        }
        Snapshot::Lane(lane, items) => {
            let mut lane = lane.clone();
            lane.lane.rev = lane.lane.rev.saturating_add(1);
            lane.lane.last_seq = seq;
            lane.lane.updated_at = at;
            lane.lane.retired_at = Some(at);
            let mut items = items.clone();
            for item in &mut items {
                item.retired_at = Some(at);
                item.changed_at = at;
            }
            Snapshot::Lane(lane, items)
        }
    }
}

fn diff(previous: Option<&Snapshot>, current: &Snapshot, supersedes: Option<i64>) -> Vec<Change> {
    let (old_lane, old_items) = match previous {
        Some(Snapshot::Lane(lane, items)) => (Some(lane), items.as_slice()),
        _ => (None, &[][..]),
    };
    let mut changes = Vec::new();
    let mut ids = BTreeSet::new();
    match current {
        Snapshot::Lane(lane, items) => {
            changes.push(Change::Lane {
                aspects: lane_aspects(old_lane, lane),
                before: old_lane.cloned(),
                after: Revision {
                    value: lane.clone(),
                    supersedes,
                },
            });
            let before = old_items
                .iter()
                .map(|item| (item.id.as_str(), item))
                .collect::<BTreeMap<_, _>>();
            for item in items {
                ids.insert(item.id.as_str());
                changes.extend(item_change(before.get(item.id.as_str()).copied(), item));
            }
        }
        Snapshot::Block(block) => {
            let before = match previous {
                Some(Snapshot::Block(old)) => Some(old.clone()),
                _ => None,
            };
            let aspect = if block.retired_at.is_some() {
                BlockAspect::Retired
            } else {
                BlockAspect::Posted
            };
            changes.push(Change::Block {
                aspects: [aspect].into(),
                before,
                after: Revision {
                    value: block.clone(),
                    supersedes,
                },
            });
        }
    }
    for item in old_items {
        // A retired occurrence already ended in its retirement revision, so
        // the next post does not also drop it.
        if item.retired_at.is_none() && !ids.contains(item.id.as_str()) {
            changes.push(Change::Item {
                aspects: [ItemAspect::Dropped].into(),
                before: Some(item.clone()),
                after: None,
            });
        }
    }
    changes
}

fn lane_aspects(before: Option<&LaneValue>, after: &LaneValue) -> BTreeSet<LaneAspect> {
    let Some(before) = before else {
        return [LaneAspect::Created].into();
    };
    let mut aspects = [
        (before.lane.title != after.lane.title, LaneAspect::Title),
        (before.lane.status != after.lane.status, LaneAspect::Status),
        (
            before.attachments != after.attachments,
            LaneAspect::Attachments,
        ),
        (
            before.lane.retired_at != after.lane.retired_at && after.lane.retired_at.is_some(),
            LaneAspect::Retired,
        ),
    ]
    .into_iter()
    .filter_map(|(changed, aspect)| changed.then_some(aspect))
    .collect::<BTreeSet<_>>();
    if aspects.is_empty() {
        aspects.insert(LaneAspect::Revised);
    }
    aspects
}
