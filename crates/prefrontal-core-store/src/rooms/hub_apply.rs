use super::*;
use crate::room_hub::{
    history_ordinal, inbox::mark_fault, pending, HubIntake, HubRoomCommand, HubRoomMember,
    HubRoomPayload, HubRoomRecord, HubRoomReseed, HubRoomSnapshot,
};
use crate::room_residence_identity::EventProjection;
use std::cell::Cell;
use target::Target;

pub(crate) mod moved_head;
#[cfg(test)]
mod replay_vector_tests;
pub(crate) mod target;
#[cfg(test)]
mod target_tests;
#[cfg(test)]
mod tests;

/// Refusal for a direct local write to a room that is on the hub: such changes are
/// published to the hub and applied from there, so every computer sees the same order.
pub(super) const HUB_ONLY: &str = "this room is shared across computers, so this change has to go through the hub; it can't be written here directly";

/// A replayed event at least this old may have been told already: the receipt
/// that would stop a second notice can be gone. The day less than the receipts'
/// life allows for computers whose clocks differ, and for a recipient that is
/// decided only some time after the replay.
const TOLD_BEFORE_MS: i64 =
    crate::inbox::delivery_retention::ITEM_RETENTION_MS - 24 * 60 * 60 * 1000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Replay {
    No,
    Tell,
    /// The event goes into the room, but nobody gets a notice of it.
    ToldBefore,
}

thread_local! {
    static REPLAYING: Cell<Replay> = const { Cell::new(Replay::No) };
}

pub(super) fn is_replaying() -> bool {
    REPLAYING.with(Cell::get) != Replay::No
}

/// Whether the event being applied is an old one of a room under repair. Its
/// notice was sent when it first arrived.
pub(super) fn told_before() -> bool {
    REPLAYING.with(Cell::get) == Replay::ToldBefore
}

/// The least time between two posts of one author in a shared channel.
pub(super) const CHANNEL_POST_RATE_LIMIT_MS: i64 = 2_000;

/// How long a post that came back from the hub is too early, or `None` when it
/// counts. Every version must judge a record alike, so this rule can't change;
/// `post_rate` dates the posts written here so that they pass it.
pub(super) fn channel_post_retry_after(
    tx: &Connection,
    room_id: &str,
    author: &RoomIdentity,
    created_at: i64,
) -> rusqlite::Result<Option<i64>> {
    // Posts can arrive in another order than they were written, so look at the
    // accepted ones on both sides of the time that this post's record names.
    let radius = CHANNEL_POST_RATE_LIMIT_MS - 1;
    let distance: Option<i64> = tx.query_row(
        "SELECT MIN(abs(created_at - ?4))
         FROM room_events INDEXED BY room_events_author_signal_idx
         WHERE room_id=?1 AND author_harness=?2 AND author_session_id=?3
           AND kind='post' AND author_kind='member' AND hub_state IS NULL
           AND created_at BETWEEN ?5 AND ?6",
        params![
            room_id,
            author.harness,
            author.session_id,
            created_at,
            created_at.saturating_sub(radius),
            created_at.saturating_add(radius),
        ],
        |row| row.get(0),
    )?;
    Ok(distance.map(|distance| CHANNEL_POST_RATE_LIMIT_MS - distance))
}

/// Refuse to append an event here to a room whose order the hub decides. An event
/// written on one computer only shifts every later sequence number there, so
/// replies and read positions stop naming the same post on the others.
pub(super) fn refuse_local_append(
    conn: &Connection,
    room_id: &str,
    kind: RoomEventKind,
) -> rusqlite::Result<()> {
    if is_replaying() {
        return Ok(());
    }
    let shared = conn
        .prepare_cached("SELECT hub_mode='hub' FROM rooms WHERE room_id=?1")?
        .query_row([room_id], |row| row.get::<_, bool>(0))
        .optional()?;
    if shared != Some(true) {
        return Ok(());
    }
    tracing::warn!(
        room_id,
        kind = kind.as_str(),
        "shared rooms: refused an event that was written here instead of through the hub"
    );
    sql_bail(RoomStoreErrorCode::InvalidState, HUB_ONLY)
}

struct ReplayScope(Replay);

impl ReplayScope {
    fn enter(replay: Replay) -> Self {
        Self(REPLAYING.with(|slot| slot.replace(replay)))
    }
}

/// Outside a repair every event is new to this computer, however old it is.
fn replay_of(
    tx: &Connection,
    record: &HubRoomRecord,
    received_at: i64,
) -> rusqlite::Result<Replay> {
    let old = record.created_at < received_at.saturating_sub(TOLD_BEFORE_MS);
    Ok(
        if old && crate::room_hub::repair::active(tx, &record.room_id)? {
            Replay::ToldBefore
        } else {
            Replay::Tell
        },
    )
}

impl Drop for ReplayScope {
    fn drop(&mut self) {
        REPLAYING.with(|slot| slot.set(self.0));
    }
}

// Seek to the next raw author tuple, skipping the rest of the current author's
// posts. Try advancing session, then harness, then kind in index order. NULL
// sorts first but `> NULL` never matches, so leaving a NULL key needs its own
// range seek. The chosen rowid supplies the next tuple, not the visible post.
macro_rules! with_post_authors {
    ($query:literal) => {
        concat!("WITH RECURSIVE authors AS (
         SELECT * FROM (
             SELECT author_kind,author_harness,author_session_id
             FROM room_events INDEXED BY room_events_last_post_idx WHERE room_id=?1 AND kind='post'
             ORDER BY author_kind,author_harness,author_session_id LIMIT 1
         )
         UNION ALL
         SELECT e.author_kind,e.author_harness,e.author_session_id
         FROM authors a CROSS JOIN room_events e
         WHERE e.rowid=coalesce(
             CASE WHEN a.author_session_id IS NULL THEN (
                 SELECT rowid FROM room_events INDEXED BY room_events_last_post_idx
                 WHERE room_id=?1 AND kind='post' AND author_kind IS a.author_kind
                   AND author_harness IS a.author_harness AND author_session_id IS NOT NULL
                 ORDER BY author_session_id LIMIT 1
             ) ELSE (
                 SELECT rowid FROM room_events INDEXED BY room_events_last_post_idx
                 WHERE room_id=?1 AND kind='post' AND author_kind IS a.author_kind
                   AND author_harness IS a.author_harness AND author_session_id>a.author_session_id
                 ORDER BY author_session_id LIMIT 1
             ) END,
             CASE WHEN a.author_harness IS NULL THEN (
                 SELECT rowid FROM room_events INDEXED BY room_events_last_post_idx
                 WHERE room_id=?1 AND kind='post' AND author_kind IS a.author_kind
                   AND author_harness IS NOT NULL
                 ORDER BY author_harness,author_session_id LIMIT 1
             ) ELSE (
                 SELECT rowid FROM room_events INDEXED BY room_events_last_post_idx
                 WHERE room_id=?1 AND kind='post' AND author_kind IS a.author_kind
                   AND author_harness>a.author_harness
                 ORDER BY author_harness,author_session_id LIMIT 1
             ) END,
             (SELECT rowid FROM room_events INDEXED BY room_events_last_post_idx
              WHERE room_id=?1 AND kind='post' AND author_kind>a.author_kind
              ORDER BY author_kind,author_harness,author_session_id LIMIT 1)
         )
      ) ", $query)
    };
}

pub(crate) const CHANNEL_POST_HISTORY_SQL: &str = with_post_authors!(
    ", post_seqs(seq) AS (
         SELECT (SELECT e.seq FROM room_events e INDEXED BY room_events_last_post_idx
                 WHERE e.room_id=?1 AND e.kind='post' AND e.author_kind IS authors.author_kind
                   AND e.author_harness IS authors.author_harness
                   AND e.author_session_id IS authors.author_session_id AND e.hub_state IS NULL
                 ORDER BY e.seq DESC LIMIT 1)
         FROM authors
         UNION SELECT ?2
     )
     SELECT room_id,seq,kind,author_kind,author_harness,author_session_id,
            body_json,created_at,lane,deliver,author_agent_id
     FROM room_events INDEXED BY room_events_control_idx
     WHERE room_id=?1 AND kind!='post' AND hub_state IS NULL
     UNION ALL
     SELECT e.room_id,e.seq,e.kind,e.author_kind,e.author_harness,e.author_session_id,
            '{}',e.created_at,e.lane,e.deliver,e.author_agent_id
     FROM post_seqs CROSS JOIN room_events e
     WHERE e.room_id=?1 AND e.seq=post_seqs.seq AND e.kind='post' AND e.hub_state IS NULL
      ORDER BY seq"
);

// The driver needs control events and the time of each author's newest visible
// post for the adjourn deadline. Seek by created_at, not seq: replay can apply
// posts in a different order than they were written.
pub(crate) const DRIVER_EVENTS_SQL: &str = with_post_authors!(
    "SELECT room_id,seq,kind,author_kind,author_harness,author_session_id,
            body_json,created_at,lane,deliver,author_agent_id
     FROM room_events INDEXED BY room_events_control_idx
     WHERE room_id=?1 AND kind!='post' AND hub_state IS NULL
     UNION ALL
     SELECT e.room_id,e.seq,e.kind,e.author_kind,e.author_harness,e.author_session_id,
            '{}',e.created_at,e.lane,e.deliver,e.author_agent_id
     FROM authors a CROSS JOIN room_events e WHERE e.rowid=(
         SELECT p.rowid FROM room_events p INDEXED BY room_events_author_signal_idx
         WHERE p.room_id=?1 AND p.author_harness IS a.author_harness
           AND p.author_session_id IS a.author_session_id AND p.kind='post'
           AND p.author_kind IS a.author_kind AND p.hub_state IS NULL
         ORDER BY p.created_at DESC LIMIT 1
     ) ORDER BY seq"
);

const CONTROL_HISTORY_SQL: &str = "SELECT * FROM room_events INDEXED BY room_events_control_idx
     WHERE room_id=?1 AND seq>0 AND kind!='post' AND hub_state IS NULL ORDER BY seq";

const POST_ANCHOR_SQL: &str =
    "SELECT room_id,seq,kind,author_kind,author_harness,author_session_id,
        '{}' AS body_json,created_at,lane,deliver,author_agent_id
     FROM room_events INDEXED BY room_events_room_kind_idx
     WHERE room_id=?1 AND kind='post' AND seq>?2 AND seq<=?3
        AND hub_state IS NULL ORDER BY seq DESC LIMIT 1";

// SQLite still checks each post for a reply link, but only posts with an
// integer link cross into Rust. Text, mentions and other post fields are not
// needed by ThreadRoots or by the participant scan.
const MEETING_REPLY_LINKS_SQL: &str = "SELECT room_id,seq,kind,author_kind,author_harness,
        author_session_id,json_object('replyToSeq',json_extract(body_json,'$.replyToSeq')) AS body_json,
        created_at,lane,deliver,author_agent_id
     FROM room_events WHERE room_id=?1 AND seq>0 AND kind='post' AND hub_state IS NULL
       AND json_type(body_json,'$.replyToSeq')='integer'
       AND typeof(json_extract(body_json,'$.replyToSeq'))='integer' ORDER BY seq";

fn sparse_post_history(
    conn: &Connection,
    room: &str,
    head: i64,
    meeting_reply: Option<i64>,
    mut decode: impl FnMut(&Row<'_>) -> rusqlite::Result<RoomEventRecord>,
) -> rusqlite::Result<Vec<RoomEventRecord>> {
    let mut anchors = conn.prepare_cached(POST_ANCHOR_SQL)?;
    let mut controls = conn.prepare_cached(CONTROL_HISTORY_SQL)?;
    let mut controls = controls.query([room])?;
    let mut events = BTreeMap::new();
    let mut last_anchor = 0;
    while let Some(row) = controls.next()? {
        let event = decode(row)?;
        if event.kind.is_beat_anchor() {
            last_anchor = event.seq;
        } else if event.kind == RoomEventKind::Signal
            && event.body["kind"]
                .as_str()
                .and_then(SignalKind::parse)
                .is_some_and(SignalKind::is_reaction)
            && last_anchor < event.seq - 1
        {
            // The board fold needs only the most recent beat anchor at each
            // reaction. A later control anchor makes earlier posts irrelevant.
            if let Some(post) = anchors
                .query_row(params![room, last_anchor, event.seq - 1], &mut decode)
                .optional()?
            {
                last_anchor = post.seq;
                events.insert(post.seq, post);
            }
        }
        events.insert(event.seq, event);
    }
    // Keep the snapshot's last visible sequence even when it ends in a post.
    let last = events.last_key_value().map_or(0, |(&seq, _)| seq);
    if last < head {
        if let Some(post) = anchors
            .query_row(params![room, last, head], &mut decode)
            .optional()?
        {
            events.insert(post.seq, post);
        }
    }
    if let Some(reply) = meeting_reply {
        for event in conn
            .prepare_cached(MEETING_REPLY_LINKS_SQL)?
            .query_map([room], &mut decode)?
        {
            let event = event?;
            // A post already read as a beat anchor can also carry a reply link.
            events.insert(event.seq, event);
        }
        let parents = events
            .values()
            .filter_map(|event| Some((event.seq, Some(event.body["replyToSeq"].as_i64()?))))
            .collect();
        let root = crate::wake_delivery::ThreadRoots::new(&parents)
            .root_of(head.saturating_add(1), Some(reply))
            .expect("a reply has a thread root");
        // A root without its own reply link was not in the link scan. Its
        // author participates alongside all the posts that lead back to it.
        if root > 0 && !events.contains_key(&root) {
            if let Some(post) = anchors
                .query_row(params![room, root - 1, root], &mut decode)
                .optional()?
            {
                events.insert(post.seq, post);
            }
        }
    }
    Ok(events.into_values().collect())
}

pub(crate) struct PreparedHubPost {
    revision: i64,
    history: Option<PreparedPostHistory>,
    fingerprint: String,
    event_projection: Option<EventProjection>,
    meeting_driver: Option<MeetingPostDriver>,
}

struct MeetingPostDriver {
    caller: RoomIdentity,
    latest_by_author: BTreeMap<RoomIdentity, i64>,
    extension: Option<RoomEventRecord>,
    stage_granted_at: Option<i64>,
}

impl MeetingPostDriver {
    fn read(conn: &Connection, room: &str, caller: RoomIdentity) -> rusqlite::Result<Self> {
        let mut decode = room_event_decoder(conn, room)?;
        let events = conn
            .prepare_cached(DRIVER_EVENTS_SQL)?
            .query_map([room], |row| {
                let event = decode(row)?;
                let replaced = event.kind == RoomEventKind::Post
                    && row.get::<_, String>("author_kind")? == "member"
                    && row.get::<_, Option<String>>("author_harness")?.as_deref()
                        == Some(caller.harness.as_str())
                    && row
                        .get::<_, Option<String>>("author_session_id")?
                        .as_deref()
                        == Some(caller.session_id.as_str());
                Ok((!replaced).then_some(event))
            })?
            .filter_map(Result::transpose)
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut latest_by_author = BTreeMap::<_, i64>::new();
        for event in &events {
            if event.kind.resets_adjourn_deadline_when_chair_authored() {
                if let Some(author) = event.author.as_member_key() {
                    latest_by_author
                        .entry(author)
                        .and_modify(|at| *at = (*at).max(event.created_at))
                        .or_insert(event.created_at);
                }
            }
        }
        Ok(Self {
            caller,
            latest_by_author,
            extension: adjourn_deadline_extension(&events).cloned(),
            stage_granted_at: fold_stage_holder(&events).map(|holder| holder.granted_at),
        })
    }

    fn refresh(&self, tx: &Connection, room: &str, now: i64) -> rusqlite::Result<()> {
        refresh_next_driver_at_with(tx, room, now, |room| {
            let mut anchor = room.adjourn_deadline_anchor_at.or(room.meeting_started_at);
            if let Some(chair) =
                load_member_by_residence(tx, &room.room_id, &room.created_by, false)?
            {
                // Only the posting author's latest row can have changed.
                // Keep the driver's time ordering and decode the chosen row:
                // it can have a different author projection from the new post.
                let latest_post = tx.query_row(
                    "SELECT room_id,seq,kind,author_kind,author_harness,author_session_id,
                            '{}' AS body_json,created_at,lane,deliver,author_agent_id
                     FROM room_events INDEXED BY room_events_author_signal_idx
                     WHERE room_id=?1 AND author_harness IS ?2 AND author_session_id IS ?3
                       AND kind='post' AND author_kind='member' AND hub_state IS NULL
                     ORDER BY created_at DESC LIMIT 1",
                    params![room.room_id, self.caller.harness, self.caller.session_id],
                    room_event_decoder(tx, &room.room_id)?,
                )?;
                for (author, at) in self
                    .latest_by_author
                    .iter()
                    .map(|(author, at)| (RoomEventAuthor::member(author), *at))
                    .chain(std::iter::once((
                        latest_post.author,
                        latest_post.created_at,
                    )))
                {
                    if anchor.is_none_or(|anchor| at > anchor)
                        && event_author_matches_member(tx, &room.room_id, &author, &chair)?
                    {
                        anchor = Some(at);
                    }
                }
            }
            let ordinary = anchor.map(|at| at.saturating_add(room.adjourn_deadline_ms));
            let extended = self
                .extension
                .as_ref()
                .map(|event| extended_adjourn_deadline(event, room.adjourn_deadline_ms));
            Ok((ordinary.max(extended), self.stage_granted_at))
        })
    }
}

impl PreparedHubPost {
    pub(crate) fn read(
        conn: &Connection,
        record: &HubRoomRecord,
    ) -> rusqlite::Result<Option<Self>> {
        Self::read_with_history(conn, record, |conn, room, head, mode, reply, decode| {
            if mode == Some("channel") {
                conn.prepare_cached(CHANNEL_POST_HISTORY_SQL)?
                    .query_map(params![room, reply], decode)?
                    .collect()
            } else {
                let meeting_reply = reply.filter(|_| mode == Some("meeting"));
                sparse_post_history(conn, room, head, meeting_reply, decode)
            }
        })
    }

    fn read_with_history(
        conn: &Connection,
        record: &HubRoomRecord,
        read_events: impl FnOnce(
            &Connection,
            &str,
            i64,
            Option<&str>,
            Option<i64>,
            &mut dyn FnMut(&Row<'_>) -> rusqlite::Result<RoomEventRecord>,
        ) -> rusqlite::Result<Vec<RoomEventRecord>>,
    ) -> rusqlite::Result<Option<Self>> {
        let HubRoomPayload::Post {
            author,
            input,
            operator,
            urgent,
            verified,
            ..
        } = &record.payload
        else {
            return Ok(None);
        };
        if input.text.len() > POST_TEXT_MAX_BYTES {
            // The writer records the refusal without consulting post history.
            return Ok(None);
        }
        let room = &record.room_id;
        let revision = Self::revision(conn)?;
        let head = head_seq(conn, room)?;
        let mode = conn
            .query_row("SELECT mode FROM rooms WHERE room_id=?1", [room], |r| {
                r.get::<_, String>(0)
            })
            .optional()?;
        let mut projection = None;
        let events = read_events(
            conn,
            room,
            head,
            mode.as_deref(),
            target::resolve(conn, record)?.seq(),
            &mut |row| {
                let event = row_to_event(row)?;
                if row.get::<_, Option<String>>("author_agent_id")?.is_some() {
                    return Ok(event);
                }
                // Only events without an author_agent_id use current seat aliases.
                if projection.is_none() {
                    projection = Some(EventProjection::load(conn, room)?);
                }
                Ok(projection
                    .as_ref()
                    .expect("legacy event projection")
                    .event(event))
            },
        )?;
        let meeting_driver = if mode.as_deref() == Some("meeting") {
            // The driver resolves an old pending-seat author to its current
            // room identity even if the event already carries an agent ID.
            if projection.is_none() {
                projection = Some(EventProjection::load(conn, room)?);
            }
            let caller = if operator.is_some() {
                operator_identity()
            } else {
                author.clone()
            };
            Some(MeetingPostDriver::read(conn, room, caller)?)
        } else {
            None
        };
        Ok(Some(Self {
            revision,
            history: Some(PreparedPostHistory { head, events }),
            fingerprint: super::post_mutation::post_fingerprint(input, *urgent, verified),
            event_projection: projection,
            meeting_driver,
        }))
    }

    fn revision(conn: &Connection) -> rusqlite::Result<i64> {
        conn.query_row(
            "SELECT revision FROM room_wake_read_revision WHERE singleton=1",
            [],
            |r| r.get(0),
        )
    }

    pub(crate) fn is_current(&self, tx: &Connection, room: &str) -> rusqlite::Result<bool> {
        // A repair may replace history and reach the same head again. The
        // revision tracks edits and deletions as well as many seat changes.
        if self.revision != Self::revision(tx)?
            || head_seq(tx, room)? != self.history.as_ref().expect("prepared hub history").head
        {
            return Ok(false);
        }
        // A seat can change without rewriting any event or obligation rows.
        match &self.event_projection {
            Some(prepared) => Ok(*prepared == EventProjection::load(tx, room)?),
            None => Ok(true),
        }
    }
}

pub(crate) fn apply(
    tx: &Connection,
    record: &HubRoomRecord,
    hub_seq: u64,
    received_at: i64,
    mut post: Option<&mut PreparedHubPost>,
) -> rusqlite::Result<HubIntake> {
    let room_id = record.room_id.as_str();
    let keys = params![room_id, record.event_id];
    let receipt: Option<Option<u64>> = tx
        .query_row(
            "SELECT hub_seq FROM room_hub_receipt WHERE room_id=?1 AND event_id=?2",
            keys,
            |row| crate::sql_int::get_optional(row, 0),
        )
        .optional()?;
    if receipt.flatten().is_some() {
        return Ok(HubIntake::Ignored);
    }
    if receipt.is_some()
        || tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM room_events WHERE room_id=?1 AND event_id=?2)",
            keys,
            |row| row.get::<_, bool>(0),
        )?
    {
        tx.execute(
            "UPDATE room_events SET hub_seq=?3 WHERE room_id=?1 AND event_id=?2 AND hub_seq IS NULL",
            params![room_id, record.event_id, crate::sql_int::bind(hub_seq)?],
        )?;
        save_receipt(tx, record, hub_seq, "origin")?;
        return Ok(HubIntake::Ignored);
    }

    let before = head_seq(tx, room_id)?;
    if let HubRoomPayload::History {
        event,
        author_agent_id,
    } = &record.payload
    {
        let id = record.history_event_id();
        if record.reseed.is_some()
            && tx.execute(
                "UPDATE room_events SET hub_seq=?4 WHERE room_id=?1 AND seq=?2 AND event_id=?3
             AND (SELECT box_id=?5 FROM room_hub_store)",
                params![
                    room_id,
                    event.seq,
                    id,
                    crate::sql_int::bind(hub_seq)?,
                    record.origin_box
                ],
            )? != 0
        {
            save_receipt(tx, record, hub_seq, "origin")?;
            return Ok(HubIntake::Ignored);
        }
        if event.seq <= before || !follows_history(tx, record, before)? {
            mark_fault(tx, room_id, "gapped", received_at)?;
            save_receipt(tx, record, hub_seq, "ignored")?;
            return Ok(HubIntake::Gapped);
        }
        insert_verbatim(
            tx,
            record,
            hub_seq,
            event,
            author_agent_id.as_deref(),
            matches!(
                record.reseed,
                Some(HubRoomReseed::History { inert: true, .. })
            ),
        )?;
        if record.reseed.is_some() {
            tx.execute(
                "UPDATE room_hub_subject SET history_seen=?2 WHERE room_id=?1",
                params![room_id, record.history_ordinal()],
            )?;
        }
        save_receipt(tx, record, hub_seq, "applied")?;
        return Ok(HubIntake::Applied);
    }

    let mode: Option<String> = tx
        .query_row(
            "SELECT hub_mode FROM rooms WHERE room_id=?1",
            [room_id],
            |r| r.get(0),
        )
        .optional()?;
    let lifecycle = matches!(&record.payload, HubRoomPayload::State { command }
        if matches!(command.as_ref(), HubRoomCommand::Seed { .. } | HubRoomCommand::Switched { .. } | HubRoomCommand::Create { .. }));
    if !lifecycle && mode.as_deref() != Some("hub") {
        save_receipt(tx, record, hub_seq, "ignored")?;
        pending::finish(
            tx,
            record,
            Some(RoomStoreErrorCode::InvalidState.as_str()),
            received_at,
        )?;
        tracing::warn!(
            room_id,
            hub_seq,
            "shared rooms: ignored a hub event for a room that isn't on the hub here"
        );
        return Ok(HubIntake::Ignored);
    }
    if record.claims_subject() && mode.is_some() {
        mark_fault(tx, room_id, "collided", received_at)?;
        save_receipt(tx, record, hub_seq, "ignored")?;
        return Ok(HubIntake::Gapped);
    }

    let replay = replay_of(tx, record, received_at)?;
    let target = target::resolve(tx, record)?;
    target::note_difference(tx, record, &target, hub_seq)?;
    tx.execute_batch("SAVEPOINT hub_room_mutation")?;
    let changes_before = tx.total_changes();
    let result = {
        let _scope = ReplayScope::enter(replay);
        let _announcement = crate::bus_outbox::RoomAnnounceScope::system("hub");
        apply_mutation(
            tx,
            record,
            before,
            hub_seq,
            received_at,
            &target,
            post.as_deref_mut(),
        )
    };
    if let Err(error) = result {
        let Some(code) =
            sql_room_error_code(&error).filter(|code| *code != RoomStoreErrorCode::Storage)
        else {
            return Err(error);
        };
        tx.execute_batch("ROLLBACK TO hub_room_mutation; RELEASE hub_room_mutation")?;
        if let HubRoomPayload::Post {
            author,
            author_agent_id,
            input,
            operator,
            urgent,
            deliver,
            lane,
            ..
        } = &record.payload
        {
            let event = RoomEventRecord {
                room_id: room_id.to_owned(),
                seq: next_seq(tx, room_id)?,
                kind: RoomEventKind::Post,
                author: RoomEventAuthor::member(&if operator.is_some() {
                    operator_identity()
                } else {
                    author.clone()
                }),
                lane: *lane,
                deliver: deliver.clone(),
                body: json!({"text": input.text, "replyToSeq": target.seq(), "urgent": urgent}),
                created_at: record.created_at,
            };
            insert_verbatim(
                tx,
                record,
                hub_seq,
                &event,
                author_agent_id.as_deref(),
                true,
            )?;
            crate::room_hub::wakes::advance_below_floor(tx, room_id, event.seq, hub_seq)?;
            crate::room_hub::notices::notice_refused_post(
                tx,
                room_id,
                &record.event_id,
                code,
                &err(&error).message,
                received_at,
            )?;
        }
        save_receipt(tx, record, hub_seq, "rejected")?;
        pending::finish(tx, record, Some(code.as_str()), received_at)?;
        tracing::warn!(
            room_id,
            hub_seq,
            event_id = record.event_id.as_str(),
            code = code.as_str(),
            "shared rooms: rejected a hub event that failed the room's checks"
        );
        return Ok(HubIntake::Rejected);
    }

    let after = head_seq(tx, room_id)?;
    if after == before
        && tx.total_changes() != changes_before
        && matches!(record.payload, HubRoomPayload::State { .. })
    {
        tx.execute(
            "UPDATE room_wake_read_revision SET revision=revision+1 WHERE singleton=1",
            [],
        )?;
    }
    if after > before
        || matches!(&record.payload, HubRoomPayload::State { command }
        if matches!(command.as_ref(), HubRoomCommand::Switched { .. }))
    {
        if let Some(driver) = post.and_then(|post| post.meeting_driver.as_ref()) {
            driver.refresh(tx, room_id, record.created_at)?;
        } else {
            refresh_next_driver_at(tx, room_id, record.created_at, None)?;
        }
    }
    for seq in before + 1..=after {
        let event_id = if seq == before + 1 {
            record.event_id.clone()
        } else {
            framed_room_effect_id("ev", &[&record.event_id, &(seq - before - 1).to_string()])
        };
        tx.execute(
            "UPDATE room_events SET event_id=?3,hub_seq=?4 WHERE room_id=?1 AND seq=?2",
            params![room_id, seq, event_id, crate::sql_int::bind(hub_seq)?],
        )?;
    }
    if after > before {
        if mode.as_deref() == Some("hub") {
            crate::room_hub::wakes::advance_below_floor(tx, room_id, after, hub_seq)?;
        }
        super::hub_push::record(tx, record, before + 1, after, received_at)?;
    }
    tx.execute_batch("RELEASE hub_room_mutation")?;
    save_receipt(tx, record, hub_seq, "applied")?;
    pending::finish(tx, record, None, received_at)?;
    Ok(HubIntake::Applied)
}

fn follows_history(tx: &Connection, record: &HubRoomRecord, head: i64) -> rusqlite::Result<bool> {
    if let Some(HubRoomReseed::History { ordinal, .. }) = record.reseed {
        return tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM rooms JOIN room_hub_subject USING(room_id)
             WHERE room_id=?1 AND hub_mode='seeding' AND hub_origin_box=?2 AND history_seen=?3-1)",
            params![record.room_id, record.origin_box, ordinal],
            |r| r.get(0),
        );
    }
    let previous: Option<Option<String>> = tx.query_row(
        "SELECT e.event_id FROM rooms r LEFT JOIN room_events e ON e.room_id=r.room_id AND e.seq=?3
         WHERE r.room_id=?1 AND r.hub_mode='seeding' AND r.hub_origin_box=?2",
        params![record.room_id, record.origin_box, head],
        |row| row.get(0),
    ).optional()?;
    let next = match previous {
        Some(None) if head == 0 => Some(1),
        Some(Some(id)) => {
            history_ordinal(&record.room_id, &record.origin_box, &id).and_then(|n| n.checked_add(1))
        }
        _ => None,
    };
    Ok(next.is_some_and(|n| record.history_ordinal() == Some(n)))
}

pub(crate) fn capture_snapshot(
    tx: &Connection,
    room_id: &str,
) -> rusqlite::Result<HubRoomSnapshot> {
    let room = require_room(tx, room_id)?;
    let head = head_seq(tx, room_id)?;
    let operator_read = tx
        .query_row(
            "SELECT read_seq FROM room_operator_read_position WHERE room_id=?1",
            [room_id],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    let mut stmt = tx.prepare_cached(
        "SELECT *,display_name AS registry_display_name FROM room_members WHERE room_id=?1 ORDER BY member_key",
    )?;
    let members = stmt
        .query_map([room_id], |row| {
            let member = row_to_member(row)?;
            Ok(HubRoomMember {
                identity: member.identity,
                agent_id: member.agent_id,
                display_name: member.display_name,
                role: member.role,
                rsvp: member.rsvp,
                last_route: member.last_route,
                created_at: member.created_at,
                updated_at: member.updated_at,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(HubRoomSnapshot {
        room,
        members,
        head,
        operator_read,
    })
}

pub(crate) fn valid_snapshot(record: &HubRoomRecord, snapshot: &HubRoomSnapshot) -> bool {
    let room = &snapshot.room;
    room.room_id == record.room_id
        && !room.is_primary
        && room.mode != RoomKind::Board
        && !room.room_id.starts_with("rm_board_")
        && snapshot.head >= 0
        && (0..=snapshot.head).contains(&snapshot.operator_read)
}

pub(crate) fn apply_snapshot(
    tx: &Connection,
    record: &HubRoomRecord,
    snapshot: &HubRoomSnapshot,
    before: i64,
    switched: bool,
) -> rusqlite::Result<()> {
    let room = &snapshot.room;
    if !valid_snapshot(record, snapshot) {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            "the hub seed for this room is invalid: it names a board or primary room, another room, or read positions past its last message",
        );
    }
    if switched {
        let seeded = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id=?1 AND hub_mode='seeding' AND hub_origin_box=?2)",
            params![record.room_id, record.origin_box], |row| row.get::<_, bool>(0),
        )?;
        if !seeded || before != snapshot.head {
            return sql_bail(
                RoomStoreErrorCode::InvalidState,
                "the room's hub snapshot doesn't match the seed this computer recorded for it",
            );
        }
    }
    tx.execute(
        "INSERT INTO rooms(room_id,mode,join_policy,title,created_by_harness,created_by_session_id,
           state,agenda_json,min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,
           adjourn_deadline_ms,max_meeting_lifetime_ms,start_policy,created_at,updated_at,
           state_changed_at,starting_at,meeting_started_at,adjourn_deadline_anchor_at,hub_mode,hub_origin_box)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23)
         ON CONFLICT(room_id) DO UPDATE SET join_policy=excluded.join_policy,title=excluded.title,
           state=excluded.state,agenda_json=excluded.agenda_json,min_quorum=excluded.min_quorum,
           start_deadline_at=excluded.start_deadline_at,entry_grace_ms=excluded.entry_grace_ms,
           stage_timeout_ms=excluded.stage_timeout_ms,adjourn_deadline_ms=excluded.adjourn_deadline_ms,
           max_meeting_lifetime_ms=excluded.max_meeting_lifetime_ms,start_policy=excluded.start_policy,
           updated_at=excluded.updated_at,state_changed_at=excluded.state_changed_at,starting_at=excluded.starting_at,
           meeting_started_at=excluded.meeting_started_at,adjourn_deadline_anchor_at=excluded.adjourn_deadline_anchor_at,
           hub_mode=excluded.hub_mode",
        params![room.room_id, room.mode.as_str(), room.join_policy.as_str(), room.title,
            room.created_by.harness, room.created_by.session_id, room.state.as_str(), room.agenda_json,
            room.min_quorum, room.start_deadline_at, room.entry_grace_ms, room.stage_timeout_ms,
            room.adjourn_deadline_ms, room.max_meeting_lifetime_ms, room.start_policy.as_str(),
            room.created_at, room.updated_at, room.state_changed_at, room.starting_at,
            room.meeting_started_at, room.adjourn_deadline_anchor_at,
            if switched { "hub" } else { "seeding" }, record.origin_box],
    )?;
    tx.execute("DELETE FROM room_members WHERE room_id=?1", [&room.room_id])?;
    let cursor = if switched { before } else { 0 };
    if switched {
        tx.execute(
            "UPDATE rooms SET hub_history_through_seq=?2 WHERE room_id=?1",
            params![room.room_id, cursor],
        )?;
    }
    for member in &snapshot.members {
        let key = match &member.agent_id {
            Some(agent) => framed_room_effect_id("agent", &[agent]),
            None => framed_room_effect_id(
                "session",
                &[&member.identity.harness, &member.identity.session_id],
            ),
        };
        tx.execute(
            "INSERT INTO room_members(room_id,member_key,harness,session_id,agent_id,display_name,role,rsvp,
             last_route,created_at,updated_at,ack_cursor,signal_watermark,served_seq,
             folded_through_seq,inbox_delivered_seq,inbox_backfill_seq,inbox_backfill_through_seq)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?12,?12,nullif(?12,0),?12,?12,?12)",
            params![room.room_id,key,member.identity.harness,member.identity.session_id,member.agent_id,
                 member.display_name,member.role.as_str(),member.rsvp.as_str(),
                member.last_route,member.created_at,member.updated_at,cursor],
        )?;
    }
    write_read(tx, &room.room_id, snapshot.operator_read, record.created_at)?;
    if switched {
        pending::release(tx, &room.room_id)?;
    }
    Ok(())
}

pub(crate) fn save_receipt(
    tx: &Connection,
    record: &HubRoomRecord,
    hub_seq: u64,
    outcome: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO room_hub_receipt(room_id,event_id,hub_seq,outcome) VALUES (?1,?2,?3,?4)
         ON CONFLICT(room_id,event_id) DO UPDATE SET hub_seq=excluded.hub_seq WHERE hub_seq IS NULL",
        params![record.room_id, record.event_id, crate::sql_int::bind(hub_seq)?, outcome],
    )?;
    Ok(())
}

pub(crate) fn insert_verbatim(
    tx: &Connection,
    record: &HubRoomRecord,
    hub_seq: u64,
    event: &RoomEventRecord,
    author_agent_id: Option<&str>,
    inert: bool,
) -> rusqlite::Result<()> {
    let (author, harness, session) = match &event.author {
        RoomEventAuthor::System => ("system", None, None),
        RoomEventAuthor::Member {
            harness,
            session_id,
        } => ("member", Some(harness), Some(session_id)),
    };
    tx.execute(
        "INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,
           created_at,lane,deliver,event_id,hub_seq,hub_state,author_agent_id)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
        params![record.room_id, event.seq, event.kind.as_str(), author, harness, session,
            body_to_text(&event.body)?,event.created_at,event.lane.map(BoardLane::as_str),event.deliver,
            record.history_event_id(),crate::sql_int::bind(hub_seq)?,inert.then_some("inert"),author_agent_id.unwrap_or("")],
    )?;
    if !inert && event.kind == RoomEventKind::Post {
        person_mentions::record(tx, &record.room_id, event.seq, &event.author, &event.body)?;
    }
    Ok(())
}

fn apply_mutation(
    tx: &Connection,
    record: &HubRoomRecord,
    before: i64,
    hub_seq: u64,
    received_at: i64,
    target: &Target,
    post: Option<&mut PreparedHubPost>,
) -> rusqlite::Result<()> {
    let room_id = record.room_id.as_str();
    let now = record.created_at;
    match &record.payload {
        HubRoomPayload::Read { .. } => match target.seq() {
            Some(n) => write_read(tx, room_id, n, now),
            None => Ok(()),
        },
        HubRoomPayload::Post {
            author,
            author_agent_id,
            input,
            operator,
            urgent,
            deliver,
            lane,
            verified,
            via_flow,
            ..
        } => {
            if crate::room_hub::reseed::apply_post(tx, record, before + 1, hub_seq)? {
                return Ok(());
            }
            let caller = if operator.is_some() {
                operator_identity()
            } else {
                author.clone()
            };
            let _announcement = crate::bus_outbox::RoomAnnounceScope::system("hub");
            ensure_payload_bytes(&input.text, POST_TEXT_MAX_BYTES, "post text")?;
            let post = post.expect("opened hub posts prepare history before taking the writer");
            let snapshot = match via_flow {
                Some(flow) => super::flow_post::hub::apply(
                    tx,
                    room_id,
                    author_agent_id.as_deref(),
                    &input.text,
                    flow,
                    now,
                    &mut post.history,
                )?,
                None => {
                    // The fingerprint was taken from the input as it was sent,
                    // so a repeated send is still recognised.
                    let mut input = input.clone();
                    input.reply_to_seq = target.seq();
                    AlfonsoCoreStore::post_in_tx(
                        tx,
                        room_id,
                        &caller,
                        &input,
                        *urgent,
                        operator.as_ref(),
                        verified,
                        now,
                        &post.fingerprint,
                        &mut post.history,
                        author_agent_id.as_deref(),
                    )?
                }
            };
            let changes = tx.execute(
                "UPDATE room_events SET deliver=?3,lane=?4,author_agent_id=?5
                 WHERE room_id=?1 AND seq=?2 AND kind='post'",
                params![
                    room_id,
                    before + 1,
                    deliver,
                    lane.map(BoardLane::as_str),
                    author_agent_id.as_deref().unwrap_or("")
                ],
            )?;
            if changes != 1 || head_seq(tx, room_id)? != before + 1 {
                return sql_bail(
                    RoomStoreErrorCode::Storage,
                    "hub post must append exactly one row",
                );
            }
            let events = post.history.as_ref().expect("hub post history prepared");
            if let Some(commit) = snapshot.filter(|_| !told_before()) {
                crate::slow_room_write::step(crate::slow_room_write::Step::HubFanout);
                let mut snapshot = commit.snapshot;
                // Wake fanout is local to the residence holder. It can use the
                // current registry names without changing the shared post.
                snapshot.members = load_registry_named_members(tx, room_id)?;
                let event = tx.query_row(
                    "SELECT * FROM room_events WHERE room_id=?1 AND seq=?2",
                    params![room_id, before + 1],
                    room_event_decoder(tx, room_id)?,
                )?;
                crate::wake_delivery::enqueue_hub_room_post_conn(
                    tx,
                    &snapshot,
                    &commit.departed,
                    &events.events,
                    &event,
                    hub_seq,
                    received_at,
                )?;
                crate::slow_room_write::step(crate::slow_room_write::Step::HubApply);
            }
            Ok(())
        }
        HubRoomPayload::State { command } => match command.as_ref() {
            HubRoomCommand::Create {
                chair,
                input,
                operator,
            } => {
                if room_id.starts_with("rm_board_") {
                    return sql_bail(
                        RoomStoreErrorCode::WrongKind,
                        "board rooms are never shared through the hub",
                    );
                }
                let mut input = input.clone();
                input.room_id = Some(room_id.into());
                let _announcement = crate::bus_outbox::RoomAnnounceScope::caller(
                    &crate::bus_outbox::RoomAnnounceContext {
                        caller: chair.clone(),
                        caller_directory: String::new(),
                    },
                );
                AlfonsoCoreStore::create_room_in_tx(tx, chair, &input, now, operator.as_ref())?;
                tx.execute(
                    "UPDATE rooms SET hub_mode='hub',hub_origin_box=?2 WHERE room_id=?1",
                    params![room_id, record.origin_box],
                )?;
                Ok(())
            }
            HubRoomCommand::Adjourn { chair, input } => {
                AlfonsoCoreStore::adjourn_in_tx(tx, room_id, chair, input, now, false)
            }
            HubRoomCommand::Remove { target, operator } => AlfonsoCoreStore::remove_member_in_tx(
                tx,
                room_id,
                &RemoveRoomMemberInput {
                    target: target.clone(),
                    send_id: None,
                    now: Some(now),
                },
                operator,
                now,
            ),
            HubRoomCommand::Role {
                member,
                previous,
                role,
            } => {
                if let Some(seat) = load_member_by_residence(tx, room_id, member, false)? {
                    if seat.role == *previous {
                        tx.execute("UPDATE room_members SET role=?3,updated_at=?4 WHERE room_id=?1 AND member_key=?2",
                            params![room_id, stored_seat_key(tx, &seat)?, role.as_str(), now])?;
                    }
                }
                Ok(())
            }
            HubRoomCommand::Seed { snapshot } => {
                apply_snapshot(tx, record, snapshot, before, false)
            }
            HubRoomCommand::Switched { snapshot } => {
                apply_snapshot(tx, record, snapshot, before, true)
            }
            HubRoomCommand::Signal {
                caller,
                input,
                operator,
                ..
            } => match target {
                Target::At(seq) => AlfonsoCoreStore::signal_in_tx(
                    tx,
                    room_id,
                    caller,
                    input,
                    *seq,
                    now,
                    operator.as_ref(),
                ),
                Target::Unknown => Ok(()),
            },
            command => super::hub_writes::apply_state(tx, room_id, now, &record.event_id, command),
        },
        HubRoomPayload::History { .. } => unreachable!("history is inserted without validation"),
    }
}

pub(crate) fn write_read(tx: &Connection, room_id: &str, n: i64, now: i64) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO room_operator_read_position(room_id,read_seq,updated_at) VALUES (?1,?2,?3)
         ON CONFLICT(room_id) DO UPDATE SET read_seq=excluded.read_seq,updated_at=excluded.updated_at
         WHERE excluded.read_seq>room_operator_read_position.read_seq",
        params![room_id, n, now],
    )?;
    Ok(())
}
