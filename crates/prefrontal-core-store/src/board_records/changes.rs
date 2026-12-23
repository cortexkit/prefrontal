use std::collections::{BTreeSet, HashSet};
use std::io::{Error, ErrorKind};

use prefrontal_core::rooms::BoardLane;
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::{invalid_enum, Block, Item, Lane, Wait};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Origin {
    Native,
    Legacy { room_id: String, seq: i64 },
    SessionCutoff { room_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Actor {
    Agent {
        agent: String,
        session: String,
    },
    Flow {
        flow_id: String,
    },
    System,
    Legacy {
        author_kind: String,
        author_harness: Option<String>,
        author_session_id: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemAspect {
    Created,
    Text,
    State,
    Wait,
    Decline,
    Eta,
    FollowUp,
    Note,
    Position,
    Dropped,
    Retired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaneAspect {
    Created,
    Title,
    Status,
    Position,
    Attachments,
    Retired,
    Revised,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockAspect {
    Posted,
    Retired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaneValue {
    pub lane: Lane,
    pub attachments: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision<T> {
    pub value: T,
    pub supersedes: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Item {
        aspects: BTreeSet<ItemAspect>,
        before: Option<Item>,
        after: Option<Item>,
    },
    Lane {
        aspects: BTreeSet<LaneAspect>,
        before: Option<LaneValue>,
        after: Revision<LaneValue>,
    },
    Block {
        aspects: BTreeSet<BlockAspect>,
        before: Option<Block>,
        after: Revision<Block>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SubjectKind {
    Item,
    Lane,
    Block,
}

impl SubjectKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Item => "item",
            Self::Lane => "lane",
            Self::Block => "block",
        }
    }
}

impl Change {
    fn subject(&self) -> rusqlite::Result<(SubjectKind, &str)> {
        match self {
            Self::Item {
                aspects,
                before,
                after,
            } => {
                let item = after
                    .as_ref()
                    .or(before.as_ref())
                    .ok_or_else(|| invalid_change("item change has no value"))?;
                if aspects.is_empty()
                    || aspects.contains(&ItemAspect::Dropped) != after.is_none()
                    || before.as_ref().is_some_and(|old| old.id != item.id)
                {
                    return Err(invalid_change("invalid item change"));
                }
                Ok((SubjectKind::Item, &item.id))
            }
            Self::Lane {
                aspects,
                before,
                after,
            } => {
                let id = &after.value.lane.id;
                if aspects.is_empty() || before.as_ref().is_some_and(|old| old.lane.id != *id) {
                    return Err(invalid_change("invalid lane change"));
                }
                Ok((SubjectKind::Lane, id))
            }
            Self::Block {
                aspects,
                before,
                after,
            } => {
                let id = &after.value.block_id;
                if aspects.is_empty()
                    || before.as_ref().is_some_and(|old| old.block_id != *id)
                    || !matches!(after.value.lane, BoardLane::Status | BoardLane::Artifacts)
                {
                    return Err(invalid_change("invalid block change"));
                }
                Ok((SubjectKind::Block, id))
            }
        }
    }

    fn order(&self) -> (u8, i64) {
        match self {
            Self::Lane { .. } => (0, 0),
            Self::Item {
                after: Some(item), ..
            } => (1, item.position),
            Self::Item { before, .. } => (2, before.as_ref().expect("validated drop").position),
            Self::Block { aspects, after, .. } => (
                if after.value.lane == BoardLane::Status {
                    3
                } else {
                    4
                },
                i64::from(!aspects.contains(&BlockAspect::Retired)),
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeOp {
    pub seq: i64,
    pub origin: Origin,
    pub actor: Actor,
    pub occurred_at: i64,
    pub changes: Vec<Change>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeEntry {
    pub seq: i64,
    pub ordinal: i64,
    pub origin: Origin,
    pub actor: Actor,
    pub occurred_at: i64,
    pub change: Change,
}

struct PreparedEntry {
    kind: SubjectKind,
    id: String,
    values: (String, Option<String>, Option<String>),
}

pub(crate) struct PreparedChanges {
    pub seq: i64,
    occurred_at: i64,
    actor: String,
    source_room: Option<String>,
    source_seq: Option<i64>,
    entries: Vec<PreparedEntry>,
}

impl PreparedChanges {
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn source_seq(&self) -> Option<i64> {
        self.source_seq
    }
}

pub(crate) fn prepare_changes(op: ChangeOp) -> rusqlite::Result<PreparedChanges> {
    let (source_room, source_seq) = match &op.origin {
        Origin::Native => (None, None),
        Origin::SessionCutoff { room_id } => (Some(room_id.clone()), None),
        Origin::Legacy { room_id, seq } if *seq == op.seq || op.seq < 0 => {
            (Some(room_id.clone()), Some(*seq))
        }
        Origin::Legacy { .. } => {
            return Err(invalid_change("legacy seq does not match the op seq"))
        }
    };
    let mut seen = HashSet::with_capacity(op.changes.len());
    let mut ordered = Vec::with_capacity(op.changes.len());
    for change in &op.changes {
        let (kind, id) = change.subject()?;
        if !seen.insert((kind, id)) {
            return Err(invalid_change("duplicate subject in board op"));
        }
        ordered.push((change.order(), kind, id, change));
    }
    ordered.sort_unstable_by(|left, right| (left.0, left.2).cmp(&(right.0, right.2)));

    let mut entries = Vec::with_capacity(ordered.len());
    for (_, kind, id, change) in ordered {
        let values = match change {
            Change::Item {
                aspects,
                before,
                after,
            } => encode(aspects, before.as_ref(), after.as_ref())?,
            Change::Lane {
                aspects,
                before,
                after,
            } => encode(aspects, before.as_ref(), Some(after))?,
            Change::Block {
                aspects,
                before,
                after,
            } => encode(aspects, before.as_ref(), Some(after))?,
        };
        entries.push(PreparedEntry {
            kind,
            id: id.to_owned(),
            values,
        });
    }
    Ok(PreparedChanges {
        seq: op.seq,
        occurred_at: op.occurred_at,
        actor: to_json(&op.actor)?,
        source_room,
        source_seq,
        entries,
    })
}

/// Append one op's changes in subject order. The caller's transaction covers
/// the log writes and their corresponding board rows or conversion ledger row.
pub fn append_changes(conn: &Connection, agent: &str, op: ChangeOp) -> rusqlite::Result<()> {
    append_prepared(conn, agent, &prepare_changes(op)?)
}

pub(crate) fn append_prepared(
    conn: &Connection,
    agent: &str,
    op: &PreparedChanges,
) -> rusqlite::Result<()> {
    let mut stmt = conn.prepare_cached(
        "INSERT INTO board_change_log (agent, seq, ordinal, subject_kind, subject_id, aspects,
              before_value, after_value, source_room_id, source_seq, actor, occurred_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
    )?;
    for (ordinal, entry) in op.entries.iter().enumerate() {
        let (aspects, before, after) = &entry.values;
        stmt.execute(params![
            agent,
            op.seq,
            crate::sql_int::bind(ordinal)?,
            entry.kind.as_str(),
            entry.id,
            aspects,
            before,
            after,
            op.source_room,
            op.source_seq,
            op.actor,
            op.occurred_at
        ])?;
    }
    Ok(())
}

pub(crate) fn item_change(before: Option<&Item>, after: &Item) -> Option<Change> {
    let aspects = if let Some(before) = before {
        [
            (before.text != after.text, ItemAspect::Text),
            (before.state != after.state, ItemAspect::State),
            (
                before.wait.as_ref().map(wait_content) != after.wait.as_ref().map(wait_content),
                ItemAspect::Wait,
            ),
            (
                decline_fields(before) != decline_fields(after),
                ItemAspect::Decline,
            ),
            (before.eta_ms != after.eta_ms, ItemAspect::Eta),
            (before.follow_up != after.follow_up, ItemAspect::FollowUp),
            (before.note_ref != after.note_ref, ItemAspect::Note),
            (before.position != after.position, ItemAspect::Position),
            (before.retired_at != after.retired_at, ItemAspect::Retired),
        ]
        .into_iter()
        .filter_map(|(changed, aspect)| changed.then_some(aspect))
        .collect::<BTreeSet<_>>()
    } else {
        [ItemAspect::Created].into()
    };
    (!aspects.is_empty()).then(|| Change::Item {
        aspects,
        before: before.cloned(),
        after: Some(after.clone()),
    })
}

fn wait_content(
    wait: &Wait,
) -> (
    Option<&str>,
    &str,
    i64,
    Option<&str>,
    Option<&str>,
    Option<i64>,
) {
    (
        wait.reference.as_deref(),
        &wait.on,
        wait.since,
        wait.resolution.as_deref(),
        wait.resolution_note.as_deref(),
        wait.resolved_at,
    )
}

fn decline_fields(item: &Item) -> (Option<&str>, Option<i64>, Option<&str>) {
    item.wait.as_ref().map_or((None, None, None), |wait| {
        (
            wait.declined_by.as_deref(),
            wait.declined_at,
            wait.declined_reason.as_deref(),
        )
    })
}

fn invalid_change(message: &'static str) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(Error::new(ErrorKind::InvalidInput, message)))
}

fn to_json<T: Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}

fn encode<A: Serialize, B: Serialize, C: Serialize>(
    aspects: &A,
    before: Option<&B>,
    after: Option<&C>,
) -> rusqlite::Result<(String, Option<String>, Option<String>)> {
    Ok((
        to_json(aspects)?,
        before.map(to_json).transpose()?,
        after.map(to_json).transpose()?,
    ))
}

fn from_json<T: DeserializeOwned>(row: &Row<'_>, idx: usize) -> rusqlite::Result<T> {
    from_json_text(&row.get::<_, String>(idx)?, idx)
}

fn optional_json<T: DeserializeOwned>(row: &Row<'_>, idx: usize) -> rusqlite::Result<Option<T>> {
    row.get::<_, Option<String>>(idx)?
        .map(|json| from_json_text(&json, idx))
        .transpose()
}

fn from_json_text<T: DeserializeOwned>(json: &str, idx: usize) -> rusqlite::Result<T> {
    serde_json::from_str(json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(idx, rusqlite::types::Type::Text, Box::new(e))
    })
}

fn change_row(row: &Row<'_>) -> rusqlite::Result<ChangeEntry> {
    let kind: String = row.get(2)?;
    let change = match kind.as_str() {
        "item" => Change::Item {
            aspects: from_json(row, 3)?,
            before: optional_json(row, 4)?,
            after: optional_json(row, 5)?,
        },
        "lane" => Change::Lane {
            aspects: from_json(row, 3)?,
            before: optional_json(row, 4)?,
            after: from_json(row, 5)?,
        },
        "block" => Change::Block {
            aspects: from_json(row, 3)?,
            before: optional_json(row, 4)?,
            after: from_json(row, 5)?,
        },
        _ => return Err(invalid_enum(2, "change subject", &kind)),
    };
    let origin = match row.get(6)? {
        None => Origin::Native,
        Some(room_id) => match row.get::<_, Option<i64>>(7)? {
            Some(seq) => Origin::Legacy { room_id, seq },
            None => Origin::SessionCutoff { room_id },
        },
    };
    Ok(ChangeEntry {
        seq: row.get(0)?,
        ordinal: row.get(1)?,
        origin,
        actor: from_json(row, 8)?,
        occurred_at: row.get(9)?,
        change,
    })
}

const CHANGE_COLUMNS: &str = "seq, ordinal, subject_kind, aspects, before_value, after_value,
    source_room_id, source_seq, actor, occurred_at";

pub(crate) fn visit_item_changes_since(
    conn: &Connection,
    agent: &str,
    after_seq: i64,
    through_seq: i64,
    mut visit: impl FnMut(ChangeEntry),
) -> rusqlite::Result<()> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {CHANGE_COLUMNS} FROM board_change_log
         WHERE agent = ?1 AND seq > ?2 AND seq <= ?3 AND subject_kind = 'item'
         ORDER BY seq, ordinal"
    ))?;
    let mut rows = stmt.query(params![agent, after_seq, through_seq])?;
    while let Some(row) = rows.next()? {
        visit(change_row(row)?);
    }
    Ok(())
}

pub(crate) fn visit_changes_backwards(
    conn: &Connection,
    agent: &str,
    before_seq: Option<i64>,
    mut visit: impl FnMut(ChangeEntry) -> rusqlite::Result<bool>,
) -> rusqlite::Result<()> {
    // The public cursor carries an operation ID, not a timestamp. Re-read its
    // time so page boundaries still work when source room clocks interleave.
    let anchor = before_seq
        .map(|seq| {
            conn.prepare_cached(
                "SELECT occurred_at FROM board_change_log
            WHERE agent = ?1 AND seq = ?2 ORDER BY ordinal LIMIT 1",
            )?
            .query_row(params![agent, seq], |row| row.get::<_, i64>(0))
            .optional()
        })
        .transpose()?
        .flatten();
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {CHANGE_COLUMNS} FROM board_change_log
         WHERE agent = ?1 AND (occurred_at, seq) <= (?2, ?3) AND seq <= ?4
         ORDER BY occurred_at DESC, seq DESC, ordinal DESC"
    ))?;
    let seq = before_seq.unwrap_or(i64::MAX);
    let (time, time_tie, max_seq) = match anchor {
        Some(time) => (time, seq, i64::MAX),
        None => (i64::MAX, i64::MAX, seq),
    };
    let mut rows = stmt.query(params![agent, time, time_tie, max_seq])?;
    while let Some(row) = rows.next()? {
        if !visit(change_row(row)?)? {
            break;
        }
    }
    Ok(())
}

pub fn read_changes(conn: &Connection, agent: &str) -> rusqlite::Result<Vec<ChangeEntry>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {CHANGE_COLUMNS} FROM board_change_log WHERE agent = ?1 ORDER BY seq, ordinal"
    ))?;
    let rows = stmt.query_map([agent], change_row)?;
    rows.collect()
}

pub fn read_subject_changes(
    conn: &Connection,
    agent: &str,
    kind: SubjectKind,
    id: &str,
) -> rusqlite::Result<Vec<ChangeEntry>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {CHANGE_COLUMNS} FROM board_change_log
         WHERE agent = ?1 AND subject_kind = ?2 AND subject_id = ?3 ORDER BY seq, ordinal"
    ))?;
    let rows = stmt.query_map(params![agent, kind.as_str(), id], change_row)?;
    rows.collect()
}
