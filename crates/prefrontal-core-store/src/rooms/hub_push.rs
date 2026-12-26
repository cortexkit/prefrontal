//! The person's room-mention push outbox.
//!
//! An intent row is written in the same transaction that commits a post naming
//! the person, or a meeting stage grant to the person, so no commit path can
//! skip the push and a crash between the commit and the send loses nothing. The
//! module's push loop drains the rows; reading a room never writes one.
//!
//! Local rooms write the intent when the post is appended. A shared room's
//! posts are written by the hub apply path instead, and only on the computer
//! that wrote the post, so one phone gets one push for a post every computer
//! applies, and the computer that must send it is running. A computer that can't
//! ring a phone, numbers the room differently or has an older version leaves the
//! push to the computer that created the room. That one sends it for every post
//! whose record doesn't say that its writer does. If
//! both send, the pushes carry the same id and the phone shows one. The row is
//! keyed by room and sequence, so a repeated commit or a hub re-delivery can
//! never queue a second push for the same post.

use super::*;
use crate::room_hub::{HubRoomPayload, HubRoomRecord};

const MAX_AGE_MS: i64 = 60 * 60 * 1000;
const MIN_RETRY_MS: i64 = 30 * 1000;
const MAX_RETRY_MS: i64 = 5 * 60 * 1000;

/// Queue the pushes for the events `first` to `last` that a hub record appended,
/// if this computer has to send them.
pub(super) fn record(
    tx: &Connection,
    record: &HubRoomRecord,
    first: i64,
    last: i64,
    received_at: i64,
) -> rusqlite::Result<()> {
    let room = record.room_id.as_str();
    let writer_leaves_it = matches!(
        &record.payload,
        HubRoomPayload::Post {
            writer_sends_alerts: false,
            ..
        }
    );
    let sends: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM room_hub_store WHERE singleton=1 AND (box_id=?1
            OR (?2 AND box_id=(SELECT hub_origin_box FROM rooms WHERE room_id=?3))))",
        params![record.origin_box, writer_leaves_it, room],
        |row| row.get(0),
    )?;
    if !sends {
        return Ok(());
    }
    let mut stmt = tx.prepare_cached(
        "SELECT * FROM room_events WHERE room_id=?1 AND seq BETWEEN ?2 AND ?3
        AND kind IN ('post','stage_grant') AND hub_state IS NULL ORDER BY seq",
    )?;
    let events = stmt
        .query_map(params![room, first, last], room_event_decoder(tx, room)?)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if events.is_empty() {
        return Ok(());
    }
    // A post written without a connection reaches everybody only when it comes back
    // from the hub, so its push ages from then. An invitation to speak ages from when
    // it was given, and so do the old posts that a repair or a new hub sends again.
    let first_arrival = matches!(record.payload, HubRoomPayload::Post { .. })
        && record.reseed.is_none()
        && !crate::room_hub::repair::active(tx, room)?;
    let person = room_person_mention_names(tx, room)?;
    for event in events {
        if pushes_person(tx, room, event.seq, event.kind, &event.author, &event.body)? {
            let since = if first_arrival {
                received_at
            } else {
                event.created_at
            };
            insert(tx, room, &event, &person, since)?;
        }
    }
    Ok(())
}

/// Queue the push for the event `append_event` just wrote at `seq`, in the
/// transaction that commits it, so every path that appends a post (wire,
/// agent tool, codemode, flow, room driver) pushes once. The caller has
/// already checked `pushes_person`.
pub(super) fn record_committed(tx: &Connection, room: &str, seq: i64) -> rusqlite::Result<()> {
    let event = tx
        .prepare_cached("SELECT * FROM room_events WHERE room_id=?1 AND seq=?2")?
        .query_row(params![room, seq], room_event_decoder(tx, room)?)?;
    let person = room_person_mention_names(tx, room)?;
    insert(tx, room, &event, &person, now_ms())
}

/// Whether the event at `seq` pushes to the person: a post by someone else
/// that writes one of the person's `@`-names, or a stage grant to the person.
/// The names are the session id, `User`, and the profile's `address_as` and
/// `name`. They include the person's display name as a room member too,
/// because rooms always show the person under `address_as`, else `name`, else
/// `User` (`room_person_display_name`), whatever name their seat was stored with.
pub(super) fn pushes_person(
    tx: &Connection,
    room: &str,
    seq: i64,
    kind: RoomEventKind,
    author: &RoomEventAuthor,
    body: &Value,
) -> rusqlite::Result<bool> {
    let person = operator_identity();
    match kind {
        RoomEventKind::Post => {
            let Some(text) = body["text"].as_str() else {
                return Ok(false);
            };
            if author.as_member_key().as_ref() == Some(&person) {
                return Ok(false);
            }
            // A local post's mention index row was written with these names a
            // moment ago; a hub copy has none, so match them here.
            let indexed: Option<bool> = tx
                .query_row(
                    "SELECT mentions FROM room_person_mention WHERE room_id=?1 AND seq=?2",
                    params![room, seq],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(match indexed {
                Some(mentions) => mentions,
                None => room_person_mention_names(tx, room)?
                    .iter()
                    .any(|name| names_person_by_name(text, name)),
            })
        }
        RoomEventKind::StageGrant => Ok(body["target"]["harness"].as_str()
            == Some(person.harness.as_str())
            && body["target"]["sessionId"].as_str() == Some(person.session_id.as_str())),
        _ => Ok(false),
    }
}

/// The payload is the room reply shape the module's mention planner reads:
/// the room, its members, the one event, and the person's names at commit.
fn insert(
    tx: &Connection,
    room: &str,
    event: &RoomEventRecord,
    person: &[String],
    enqueued_at: i64,
) -> rusqlite::Result<()> {
    let room_record = require_room(tx, room)?;
    let members = load_members(tx, room)?;
    let payload = json!({"snapshot": {"room": room_record, "members": members}, "events": [event], "personNames": person});
    tx.execute(
        "INSERT INTO room_hub_push_intent(room_id,seq,payload_json,enqueued_at) VALUES (?1,?2,?3,?4)
         ON CONFLICT(room_id,seq) DO NOTHING",
        params![room, event.seq, payload.to_string(), enqueued_at],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Note whether an alert of this computer can ring on a phone, as Connected Devices said last.
    pub fn note_phone_rings(&self, rings: bool) {
        self.phone_rings
            .store(rings, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether this computer sends the alerts for a post that it writes to a shared room, or
    /// leaves them to the computer that created the room. It has to reach a phone. It also has
    /// to number the room's events like the others: an alert is known by its post's number, so
    /// alerts of two computers with different numbers could replace each other.
    pub(crate) fn alerts_about_own_posts(
        &self,
        tx: &Connection,
        room: &str,
    ) -> rusqlite::Result<bool> {
        if !self.phone_rings.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(false);
        }
        tx.prepare_cached(
            "SELECT NOT EXISTS(SELECT 1 FROM room_hub_subject
                WHERE room_id=?1 AND numbering_json IS NOT NULL)",
        )?
        .query_row([room], |row| row.get(0))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn hub_room_push_intents(
        &self,
        limit: u32,
    ) -> Result<Vec<(String, i64, Value)>, crate::CoreStoreError> {
        Ok(self
            .hub_room_push_intents_due(limit, i64::MAX)?
            .into_iter()
            .map(|(room, seq, payload, _)| (room, seq, payload))
            .collect())
    }

    /// Intents due for an attempt or expiry. A shared room's are drained only by the
    /// computer that this store joined the hub as.
    pub fn hub_room_push_intents_due(
        &self,
        limit: u32,
        now: i64,
    ) -> Result<Vec<(String, i64, Value, i64)>, crate::CoreStoreError> {
        let local_box = match self.local_machine_id_source() {
            crate::agent_registry::LocalMachineIdSource::Daemon(local_box) => Some(local_box),
            _ => None,
        };
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT p.room_id,p.seq,p.payload_json,p.enqueued_at FROM room_hub_push_intent p
                 JOIN rooms r USING(room_id)
                 WHERE p.retry_at<=?3 AND (r.hub_mode='local'
                    OR EXISTS(SELECT 1 FROM room_hub_store h
                        WHERE h.singleton=1 AND h.box_id=+?1))
                 ORDER BY p.room_id,p.seq LIMIT +?2",
            )?;
            let rows = stmt
                .query_map(params![local_box, limit, now], |row| {
                    let payload = serde_json::from_str(&row.get::<_, String>(2)?).map_err(|e| {
                        rusqlite::Error::FromSqlConversionFailure(
                            2,
                            rusqlite::types::Type::Text,
                            Box::new(e),
                        )
                    })?;
                    let enqueued_at: i64 = row.get(3)?;
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        payload,
                        enqueued_at.saturating_add(MAX_AGE_MS),
                    ))
                })?
                .collect();
            rows
        })
    }

    pub fn hub_room_retry_push(
        &self,
        room: &str,
        seq: i64,
        now: i64,
    ) -> Result<(), crate::CoreStoreError> {
        self.with_conn(|conn| {
            // Make the row due at its expiry even when the next retry would be later.
            conn.execute(
                "UPDATE room_hub_push_intent
                 SET retry_delay=min(max(retry_delay*2,?4),?5),
                     retry_at=min(?3 + min(max(retry_delay*2,?4),?5), enqueued_at + ?6)
                 WHERE room_id=?1 AND seq=?2",
                params![room, seq, now, MIN_RETRY_MS, MAX_RETRY_MS, MAX_AGE_MS],
            )?;
            Ok(())
        })
    }

    pub fn hub_room_finish_push(&self, room: &str, seq: i64) -> Result<(), crate::CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM room_hub_push_intent WHERE room_id=?1 AND seq=?2",
                params![room, seq],
            )?;
            Ok(())
        })
    }

    /// Whether the invitation to speak at `seq` is over: the person gave the floor
    /// back, someone else got it, or the meeting ended.
    pub fn room_floor_invitation_is_over(
        &self,
        room: &str,
        seq: i64,
    ) -> Result<bool, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM room_events WHERE room_id=?1 AND seq>?2
                    AND kind IN ('stage_grant','stage_release','adjourn','cancelled')
                    AND hub_state IS NULL)",
                params![room, seq],
                |row| row.get(0),
            )
        })
    }

    /// The sequence the person has read a room through: the position
    /// `rooms.mark_read` moves, shared by the phone and the desktop app, and
    /// which the person's own posts also advance. Zero when nothing is read.
    pub fn room_person_read_seq(&self, room: &str) -> Result<i64, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT coalesce((SELECT read_seq FROM room_operator_read_position WHERE room_id=?1),0)",
                [room],
                |row| row.get(0),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Appending a post that names the person queues exactly its push, in
    /// the same commit, and that commit wakes the push loop's change watch.
    /// Other posts, and the person's own, queue nothing.
    #[test]
    fn a_local_mention_queues_one_push_with_the_commit_and_wakes_the_push_loop() {
        let (store, _path) = super::super::tests::presence_test_store("local-mention-intent");
        let owner = RoomIdentity::new("opencode", "mention-owner");
        let mut input = CreateRoomInput::meeting("Mention intents", vec![]);
        input.mode = RoomKind::Channel;
        let room = store
            .create_room_with_events(&owner, &input)
            .unwrap()
            .snapshot
            .room
            .room_id;
        let watch = store.change_feed().subscribe(Some(
            crate::room_hub::RoomHubPass::PushRecovery.input_tables(),
        ));
        watch.take();
        let author = RoomEventAuthor::member(&owner);
        let own = RoomEventAuthor::member(&operator_identity());
        let named = store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let mut named = 0;
                for (who, text) in [
                    (&author, "no name here"),
                    (&author, "@User the notice is out"),
                    (&own, "@User my own note"),
                ] {
                    let event = append_event(
                        &tx,
                        &room,
                        RoomEventKind::Post,
                        who.clone(),
                        json!({"text": text}),
                        100,
                    )?;
                    if text.starts_with("@User the") {
                        named = event.seq;
                    }
                }
                tx.commit()?;
                Ok(named)
            })
            .unwrap();
        assert!(watch.take().is_some(), "the commit must wake the push loop");
        let queued = store.hub_room_push_intents(32).unwrap();
        assert_eq!(queued.len(), 1, "{queued:?}");
        assert_eq!((queued[0].0.as_str(), queued[0].1), (room.as_str(), named));
        assert_eq!(
            queued[0].2["events"][0]["body"]["text"],
            "@User the notice is out"
        );
    }

    const HERE: &str = "00000000000000000000000000000001";
    const ELSEWHERE: &str = "00000000000000000000000000000002";
    const SHARED: &str = "rm_shared_mentions";
    const HOUR: i64 = 60 * 60 * 1000;
    const NOW: i64 = 1_800_000_000_000;

    /// A store of the computer `HERE`, with a shared channel that `HERE` created.
    fn shared_room() -> (AlfonsoCoreStore, std::path::PathBuf) {
        let (store, path) = super::super::tests::presence_test_store("shared-mention-intent");
        store.adopt_daemon_machine_id(HERE, 1).unwrap();
        store.hub_room_box_id(1).unwrap();
        let mut input = CreateRoomInput::meeting("Shared mentions", vec![]);
        input.mode = RoomKind::Channel;
        let create = HubRoomPayload::State {
            command: Box::new(crate::room_hub::HubRoomCommand::Create {
                chair: RoomIdentity::new("opencode", "mention-owner"),
                input,
                operator: None,
            }),
        };
        receive(&store, 1, HERE, NOW - 24 * HOUR, create);
        (store, path)
    }

    /// Apply the hub's record `seq`, written by `writer` at `created_at`, at `NOW`.
    fn receive(
        store: &AlfonsoCoreStore,
        seq: u64,
        writer: &str,
        created_at: i64,
        payload: HubRoomPayload,
    ) {
        use crate::room_hub::{
            hub_room_event_id, hub_room_subject, HubIntake, HubRoomDelivery, HubRoomOpen,
        };
        let record = HubRoomRecord {
            event_id: hub_room_event_id(SHARED, writer, "l", &seq.to_string()),
            room_id: SHARED.into(),
            origin_box: writer.into(),
            created_at,
            payload,
            reseed: None,
        };
        let delivery = HubRoomDelivery {
            stream_seq: seq,
            subject: hub_room_subject(SHARED).unwrap(),
            wire: vec![],
        };
        let opened = HubRoomOpen::Opened(record.clear(1, seq - 1), Box::new(record));
        assert_eq!(
            store.hub_room_intake(&delivery, &opened, NOW).unwrap(),
            HubIntake::Applied
        );
    }

    fn mention(writer_sends_alerts: bool) -> HubRoomPayload {
        HubRoomPayload::Post {
            author: RoomIdentity::new("opencode", "mention-owner"),
            author_agent_id: None,
            input: RoomPostInput {
                text: "@User can you look at this?".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: None,
            },
            operator: None,
            urgent: false,
            deliver: None,
            lane: None,
            verified: vec![],
            via_flow: None,
            reply_event_id: None,
            writer_sends_alerts,
        }
    }

    /// Without the member that says so, nobody knows that the writing computer sends
    /// the push, so the computer that created the room does.
    #[test]
    fn a_mention_from_an_older_version_is_queued_where_the_room_was_created() {
        let (store, _path) = shared_room();
        receive(&store, 2, ELSEWHERE, NOW - 10_000, mention(true));
        assert!(store.hub_room_push_intents(32).unwrap().is_empty());

        assert!(!serde_json::to_string(&mention(false))
            .unwrap()
            .contains("writer_sends_alerts"));
        receive(&store, 3, ELSEWHERE, NOW - 5_000, mention(false));
        assert_eq!(store.hub_room_push_intents(32).unwrap().len(), 1);
    }

    /// The alert of a computer that reaches no phone would ring nowhere, and one with other
    /// numbers could take the place of another post's alert.
    #[test]
    fn a_computer_alerts_about_its_own_posts_only_if_it_can_and_counts_alike() {
        let (store, _path) = shared_room();
        let alerts = || {
            store
                .with_conn(|conn| store.alerts_about_own_posts(conn, SHARED))
                .unwrap()
        };
        assert!(!alerts(), "nobody has asked about the phones yet");
        store.note_phone_rings(true);
        assert!(alerts());
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE room_hub_subject SET numbering_json=?2 WHERE room_id=?1",
                    params![SHARED, r#"{"first":2,"last":2,"difference":1}"#],
                )
            })
            .unwrap();
        assert!(!alerts());
    }

    /// The hour of a push counts from when its post reached the others. A repair
    /// brings old posts back, and those must not ring again.
    #[test]
    fn a_mention_written_offline_ages_from_its_arrival_but_a_repaired_one_does_not() {
        let (store, _path) = shared_room();
        receive(&store, 2, HERE, NOW - 2 * HOUR, mention(true));
        let expiries = |store: &AlfonsoCoreStore| {
            let due = store.hub_room_push_intents_due(32, NOW).unwrap();
            due.iter().map(|intent| intent.3).collect::<Vec<_>>()
        };
        assert_eq!(expiries(&store), [NOW + HOUR]);

        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO room_hub_repair(room_id,title,origin_box,generation,active)
                     VALUES (?1,'Shared mentions',?2,1,1)",
                    params![SHARED, HERE],
                )?;
                let tx = conn.unchecked_transaction()?;
                let again = HubRoomRecord {
                    event_id: "again".into(),
                    room_id: SHARED.into(),
                    origin_box: HERE.into(),
                    created_at: NOW - 2 * HOUR,
                    payload: mention(true),
                    reseed: None,
                };
                tx.execute("DELETE FROM room_hub_push_intent", [])?;
                let head = head_seq(&tx, SHARED)?;
                record(&tx, &again, head, head, NOW)?;
                tx.commit()
            })
            .unwrap();
        assert_eq!(expiries(&store), [NOW - HOUR]);
    }
}
