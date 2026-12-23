//! Durable, disposable acceleration for the authoritative room transcript folds.
use super::*;
use prefrontal_core::rooms::folds::{advance_board, advance_open_poll, advance_stage_holder};
use serde::{Deserialize, Serialize};

// Bump whenever a snapshot fold, event format, or the logic mapping historical
// authors to current room members changes.
const FOLD_VERSION: i64 = 1;
const CHECKPOINT_INTERVAL_MS: i64 = 60 * 60 * 1000;

// JSON objects cannot represent RoomIdentity keys. Persist those maps as ordered pairs.
mod pairs {
    use super::*;
    pub fn serialize<S: serde::Serializer, K: Serialize + Ord, V: Serialize>(
        map: &BTreeMap<K, V>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        map.iter().collect::<Vec<_>>().serialize(s)
    }
    pub fn deserialize<
        'de,
        D: serde::Deserializer<'de>,
        K: Deserialize<'de> + Ord,
        V: Deserialize<'de>,
    >(
        d: D,
    ) -> Result<BTreeMap<K, V>, D::Error> {
        Ok(Vec::<(K, V)>::deserialize(d)?.into_iter().collect())
    }
}

#[derive(Serialize, Deserialize)]
struct Poll {
    poll_id: String,
    question: String,
    options: Vec<String>,
    opened_seq: i64,
    #[serde(with = "pairs")]
    votes: BTreeMap<RoomIdentity, String>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Checkpoint {
    room_id: String,
    mode: RoomKind,
    identities: Vec<(RoomIdentity, Option<String>)>,
    aliases: Vec<(RoomIdentity, RoomIdentity, String)>,
    head_seq: i64,
    #[serde(skip)]
    written_at: i64,
    #[serde(with = "pairs")]
    board: BTreeMap<RoomIdentity, BoardCell>,
    board_started: bool,
    board_anchor: i64,
    #[serde(with = "pairs")]
    meeting_board: BTreeMap<RoomIdentity, BoardCell>,
    meeting_started: bool,
    meeting_anchor: i64,
    presence: BTreeMap<String, RoomIdentity>,
    stage: Option<StageLease>,
    generation: i64,
    poll: Option<Poll>,
    minutes: Option<RoomMinutes>,
    unserved: Vec<RaiseQueueEntry>,
}

fn identities(members: &[RoomMemberRecord]) -> Vec<(RoomIdentity, Option<String>)> {
    members
        .iter()
        .map(|m| (m.identity.clone(), m.agent_id.clone()))
        .collect()
}

fn aliases(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<Vec<(RoomIdentity, RoomIdentity, String)>> {
    conn.prepare_cached(
        "SELECT a.harness, a.session_id, m.harness, m.session_id, a.agent_id
         FROM room_members m JOIN room_residence_alias a
           ON a.agent_id = m.agent_id AND (a.session_id = m.session_id OR a.harness=?2)
         WHERE m.room_id = ?1
         ORDER BY a.harness, a.session_id, m.harness, m.session_id, a.agent_id",
    )?
    .query_map(
        params![room_id, prefrontal_core::rooms::PENDING_ROOM_SEAT_HARNESS],
        |r| {
            Ok((
                RoomIdentity::new(r.get::<_, String>(0)?, r.get::<_, String>(1)?),
                RoomIdentity::new(r.get::<_, String>(2)?, r.get::<_, String>(3)?),
                r.get(4)?,
            ))
        },
    )?
    .collect()
}

fn queue(board: &BTreeMap<RoomIdentity, BoardCell>) -> Vec<RaiseQueueEntry> {
    let mut queue: Vec<_> = board
        .iter()
        .filter_map(|(member, cell)| {
            cell.floor_request_seq.map(|requested_seq| RaiseQueueEntry {
                member: member.clone(),
                requested_seq,
            })
        })
        .collect();
    queue.sort_by(|a, b| {
        a.requested_seq
            .cmp(&b.requested_seq)
            .then_with(|| a.member.cmp(&b.member))
    });
    queue
}

impl Checkpoint {
    pub(super) fn new(
        conn: &Connection,
        room: &RoomRecord,
        members: &[RoomMemberRecord],
    ) -> rusqlite::Result<Self> {
        Ok(Self {
            room_id: room.room_id.clone(),
            mode: room.mode,
            identities: identities(members),
            aliases: aliases(conn, &room.room_id)?,
            head_seq: 0,
            written_at: 0,
            board: BTreeMap::new(),
            board_started: room.mode != RoomKind::Meeting,
            board_anchor: 0,
            meeting_board: BTreeMap::new(),
            meeting_started: false,
            meeting_anchor: 0,
            presence: BTreeMap::new(),
            stage: None,
            generation: 0,
            poll: None,
            minutes: None,
            unserved: Vec::new(),
        })
    }

    pub(super) fn advance(
        &mut self,
        conn: &Connection,
        events: &[RoomEventRecord],
    ) -> rusqlite::Result<()> {
        let mut keys = PresenceKeys::new(conn, &self.room_id);
        for event in events {
            if matches!(event.kind, RoomEventKind::Enter | RoomEventKind::Leave) {
                if let Some(member) = event.author.as_member_key() {
                    let key = keys.key(event, &member)?;
                    if event.kind == RoomEventKind::Enter {
                        self.presence.insert(key, member);
                    } else {
                        self.presence.remove(&key);
                    }
                }
            }
            if event.kind == RoomEventKind::Adjourn {
                self.minutes = event
                    .body
                    .get("minutes")
                    .cloned()
                    .and_then(|v| serde_json::from_value(v).ok());
                self.unserved = queue(&self.meeting_board);
            }
            let one = std::slice::from_ref(event);
            advance_board(
                self.mode,
                one,
                &mut self.board,
                &mut self.board_started,
                &mut self.board_anchor,
            );
            advance_board(
                RoomKind::Meeting,
                one,
                &mut self.meeting_board,
                &mut self.meeting_started,
                &mut self.meeting_anchor,
            );
        }
        let mut poll = self.poll.take().map(|p| OpenPoll {
            poll_id: p.poll_id,
            question: p.question,
            options: p.options,
            opened_seq: p.opened_seq,
            votes: p.votes,
        });
        advance_open_poll(&mut poll, events);
        self.poll = poll.map(|p| Poll {
            poll_id: p.poll_id,
            question: p.question,
            options: p.options,
            opened_seq: p.opened_seq,
            votes: p.votes,
        });
        advance_stage_holder(&mut self.generation, &mut self.stage, events);
        if let Some(last) = events.last() {
            self.head_seq = last.seq;
        }
        Ok(())
    }

    pub(super) fn snapshot(
        &self,
        room: RoomRecord,
        members: Vec<RoomMemberRecord>,
    ) -> RoomSnapshot {
        let adjourned = room.state == RoomState::Adjourned;
        RoomSnapshot {
            room,
            members,
            entered_members: self.presence.values().cloned().collect(),
            head_seq: self.head_seq,
            board: self.board.clone(),
            stage: if adjourned { None } else { self.stage.clone() },
            lease_generation: self.generation,
            open_poll: self.poll.as_ref().map(|p| OpenPoll {
                poll_id: p.poll_id.clone(),
                question: p.question.clone(),
                options: p.options.clone(),
                opened_seq: p.opened_seq,
                votes: p.votes.clone(),
            }),
            raise_queue: if adjourned {
                Vec::new()
            } else {
                queue(&self.meeting_board)
            },
            minutes: if adjourned {
                self.minutes.clone()
            } else {
                None
            },
            unserved_at_adjourn: if adjourned {
                self.unserved.clone()
            } else {
                Vec::new()
            },
        }
    }
}

pub(super) fn load(
    conn: &Connection,
    room: &RoomRecord,
    members: &[RoomMemberRecord],
    head: i64,
) -> rusqlite::Result<Option<Checkpoint>> {
    let row = conn.query_row(
        "SELECT head_seq, fold_version, payload, updated_at FROM room_snapshot_checkpoints WHERE room_id = ?1",
        [&room.room_id], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?, r.get::<_, i64>(3)?)),
    ).optional()?;
    let Some((seq, version, payload, written_at)) = row else {
        return Ok(None);
    };
    if version != FOLD_VERSION || seq > head {
        return Ok(None);
    }
    // The alias table maps old transport harnesses to current room members.
    // Changes to that mapping or membership can reinterpret historical authors
    // and presence events without a stored member key. Rebuild on either change.
    let current_aliases = aliases(conn, &room.room_id)?;
    Ok(serde_json::from_str::<Checkpoint>(&payload)
        .ok()
        .filter(|c| {
            c.room_id == room.room_id
                && c.mode == room.mode
                && c.head_seq == seq
                && c.identities == identities(members)
                && c.aliases == current_aliases
        })
        .map(|mut c| {
            c.written_at = written_at;
            c
        }))
}

impl AlfonsoCoreStore {
    pub(super) fn get_room_checkpoint(
        &self,
        conn: &Connection,
        room: RoomRecord,
        members: Vec<RoomMemberRecord>,
        head: i64,
    ) -> rusqlite::Result<(RoomSnapshot, Option<Checkpoint>)> {
        let stored = load(conn, &room, &members, head)?;
        let previous_head = stored.as_ref().map(|c| c.head_seq);
        let mut checkpoint = match stored {
            Some(checkpoint) => checkpoint,
            None => Checkpoint::new(conn, &room, &members)?,
        };
        let events = self.load_events_for_get_room(conn, &room.room_id, previous_head)?;
        checkpoint.advance(conn, &events)?;
        let snapshot = checkpoint.snapshot(room, members);
        // Initial backfill is lazy. Subsequent checkpoints need both progress and
        // an hour since the last write; recheck under the writer lock to arbitrate races.
        let due = previous_head.is_none()
            || (previous_head != Some(checkpoint.head_seq)
                && now_ms() - checkpoint.written_at >= CHECKPOINT_INTERVAL_MS);
        Ok((snapshot, due.then_some(checkpoint)))
    }

    pub(super) fn save_room_checkpoint(&self, checkpoint: Checkpoint) {
        // Release the read connection before taking the writer. This disposable
        // optimization must not turn a successful room read into an error.
        let _ = self.with_conn(|conn| {
            let now = now_ms();
            let Some(room) = load_room(conn, &checkpoint.room_id)? else { return Ok(()); };
            let members = load_members(conn, &checkpoint.room_id)?;
            if room.mode != checkpoint.mode || identities(&members) != checkpoint.identities || aliases(conn, &checkpoint.room_id)? != checkpoint.aliases { return Ok(()); }
            if let Some(current) = load(conn, &room, &members, head_seq(conn, &checkpoint.room_id)?)? {
                if current.head_seq >= checkpoint.head_seq || now - current.written_at < CHECKPOINT_INTERVAL_MS { return Ok(()); }
            }
            let payload = serde_json::to_string(&checkpoint).map_err(json_err)?;
            conn.execute(
                "INSERT INTO room_snapshot_checkpoints(room_id, head_seq, fold_version, payload, updated_at) VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(room_id) DO UPDATE SET head_seq = excluded.head_seq, fold_version = excluded.fold_version, payload = excluded.payload, updated_at = excluded.updated_at
                ",
                params![checkpoint.room_id, checkpoint.head_seq, FOLD_VERSION, payload, now],
            )?;
            Ok(())
        });
    }
}

#[cfg(test)]
mod tests;
