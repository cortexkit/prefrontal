//! Durable room-post inbox work. Post-time addressing is frozen in the post
//! transaction; each recipient's inbox update and queue removal commit together.

use crate::slow_room_write::{step, Step};
use crate::AlfonsoCoreStore;
use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, OptionalExtension};

impl AlfonsoCoreStore {
    /// Resume interrupted fanout, yielding the writer after every recipient.
    /// FIFO order prevents an older inbox update from replacing a newer one.
    pub fn drain_room_post_fanout(&self, limit: usize) -> Result<usize, crate::CoreStoreError> {
        self.drain_room_post_fanout_through(None, None, limit)
    }

    pub(super) fn drain_room_post_fanout_through(
        &self,
        room_id: Option<&str>,
        through_seq: Option<i64>,
        limit: usize,
    ) -> Result<usize, crate::CoreStoreError> {
        // The normal recovery tick is idle. Do not acquire the writer merely
        // to discover an empty queue; the transaction below rechecks the row.
        let pending = self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM room_post_fanout WHERE
             (?1 IS NULL OR room_id=?1) AND (?2 IS NULL OR seq<=?2))",
                params![room_id, through_seq],
                |r| r.get::<_, bool>(0),
            )
        })?;
        if !pending {
            return Ok(0);
        }
        let mut drained = 0;
        while drained < limit {
            let found = self.with_conn(|conn| {
                let tx = crate::board_generations::transaction(conn)?;
                let found = drain_one_conn(&tx, room_id, through_seq)?;
                tx.commit()?;
                Ok(found)
            })?;
            if !found {
                break;
            }
            drained += 1;
        }
        Ok(drained)
    }
}

pub(crate) fn drain_one_conn(
    conn: &rusqlite::Connection,
    room_id: Option<&str>,
    through_seq: Option<i64>,
) -> rusqlite::Result<bool> {
    step(Step::FanoutLoad);
    let next = conn
        .prepare_cached(
            "SELECT id,room_id,seq,agent_id,posted_at,wake,urgent,
         urgent_user_mention FROM room_post_fanout
         WHERE (?1 IS NULL OR room_id=?1) AND (?2 IS NULL OR seq<=?2)
         ORDER BY id LIMIT 1",
        )?
        .query_row(params![room_id, through_seq], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, bool>(5)?,
                r.get::<_, bool>(6)?,
                r.get::<_, bool>(7)?,
            ))
        })
        .optional()?;
    let Some((id, room, seq, agent, now, wake, urgent, user_mention)) = next else {
        return Ok(false);
    };
    // The caller owns a transaction: an error rolls back admission and dequeue.
    // The inbox receipt is keyed by room, recipient and post sequence, so a
    // replay cannot create a second notice for the same recipient and post.
    step(Step::Inbox);
    crate::inbox::adopt_d::insert_room_fold_conn(
        conn,
        &room,
        &agent,
        seq,
        now,
        if wake {
            Attention::Wake
        } else {
            Attention::Ride
        },
        urgent,
        user_mention,
    )?;
    step(Step::FanoutDequeue);
    conn.execute("DELETE FROM room_post_fanout WHERE id=?1", [id])?;
    Ok(true)
}

#[cfg(test)]
#[path = "room_post_fanout/tests/board_proposals_tests.rs"]
mod board_proposals_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use crate::rooms::FlowBoardOperation;
    use crate::slow_room_write;
    use prefrontal_core::rooms::*;
    use rusqlite::hooks::{AuthAction, Authorization};
    use serde_json::json;

    pub(super) fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore, String, RoomIdentity) {
        let dir = crate::ScratchDir::new("room-post-fanout");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "room-post-fanout",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let machine = store.ensure_local_machine_binding().unwrap();
        let agent = store
            .create_agent_row(&CreateAgentRow {
                name: "Recipient".into(),
                tag: "head".into(),
                role: AgentRole::Head,
                project_id: Some("project-a".into()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: r#"{"server":"server","session":"recipient","version":1}"#.into(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        let author = RoomIdentity::new("opencode", "author");
        crate::bus_outbox::set_test_thread_room_caller(&author);
        let mut create = CreateRoomInput::meeting(
            "Fanout",
            vec![RoomInviteeInput {
                identity: RoomIdentity::new("opencode", "recipient"),
                agent_id: Some(agent.clone()),
                display_name: Some("Recipient".into()),
                role: RoomMemberRole::Member,
                last_route: None,
            }],
        );
        create.room_id = Some("rm_fanout".into());
        create.mode = RoomKind::Channel;
        create.now = Some(1_000);
        store.create_room(&author, &create).unwrap();
        store
            .enter(
                "rm_fanout",
                &RoomIdentity::new("opencode", "recipient"),
                &EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: Some(2_000),
                },
            )
            .unwrap();
        (dir, store, agent, author)
    }

    pub(super) fn post(now: i64, text: &str) -> RoomPostInput {
        RoomPostInput {
            text: text.into(),
            reply_to_seq: None,
            lease_generation: None,
            send_id: Some(format!("post-{now}")),
            now: Some(now),
        }
    }

    #[test]
    fn room_post_history_includes_meeting_reply_committed_after_reader_snapshot() {
        use std::sync::{Arc, Mutex};

        let (_dir, store, agent, author) = fixture();
        let store = Arc::new(store);
        let room_id = "rm_meeting_history_tail";
        let recipient = RoomIdentity::new("opencode", "recipient");
        let mut create = CreateRoomInput::meeting(
            "Meeting history",
            vec![RoomInviteeInput {
                identity: recipient.clone(),
                agent_id: Some(agent.clone()),
                display_name: Some("Recipient".into()),
                role: RoomMemberRole::Member,
                last_route: None,
            }],
        );
        create.room_id = Some(room_id.into());
        create.min_quorum = Some(2);
        create.now = Some(3_000);
        store.create_room(&author, &create).unwrap();
        store
            .rsvp(
                room_id,
                &recipient,
                &RsvpRoomInput {
                    rsvp: RoomRsvp::Accepted,
                    now: Some(3_001),
                },
            )
            .unwrap();
        for (identity, now) in [(&author, 3_002), (&recipient, 3_003)] {
            store
                .enter(
                    room_id,
                    identity,
                    &EnterRoomInput {
                        last_route: None,
                        send_id: None,
                        now: Some(now),
                    },
                )
                .unwrap();
        }
        let grant = store
            .grant_stage_with_events(
                room_id,
                &author,
                &GrantStageInput {
                    target: recipient.clone(),
                    send_id: None,
                    expected_lease_generation: None,
                    ack_seq: None,
                    watermark_seq: None,
                    now: Some(4_000),
                },
            )
            .unwrap()
            .grant
            .unwrap();
        let root = store
            .post_with_events(room_id, &author, &post(5_000, "root"))
            .unwrap()
            .events
            .into_iter()
            .find(|e| e.kind == RoomEventKind::Post)
            .unwrap();

        let late_seq = Arc::new(Mutex::new(None));
        let observed = late_seq.clone();
        let concurrent = store.clone();
        // Commit the other participant's reply after the outer post's reader
        // closes but before it acquires the writer. No scheduling sleep is used.
        crate::rooms::post_history_test_hook::after_read(move || {
            let mut reply = post(6_000, "late participant");
            reply.reply_to_seq = Some(root.seq);
            reply.lease_generation = Some(grant.generation);
            let outcome = concurrent
                .post_with_events(room_id, &recipient, &reply)
                .unwrap();
            *observed.lock().unwrap() = outcome
                .events
                .iter()
                .find(|e| e.kind == RoomEventKind::Post)
                .map(|e| e.seq);
            interrupt_delivery(&concurrent);
        });
        let mut reply = post(7_000, "reply to root, not to the late participant");
        reply.reply_to_seq = Some(root.seq);
        let outcome = store.post_with_events(room_id, &author, &reply).unwrap();
        let posted = outcome
            .events
            .iter()
            .find(|e| e.kind == RoomEventKind::Post)
            .unwrap();
        assert!(late_seq.lock().unwrap().unwrap() < posted.seq);
        let wake: bool = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT wake FROM room_post_fanout WHERE room_id=?1 AND seq=?2 AND agent_id=?3",
                    params![room_id, posted.seq, agent],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert!(
            wake,
            "the late reply makes its author a meeting thread participant"
        );
        assert_eq!(outcome.snapshot, store.get_room(room_id).unwrap().unwrap());
    }

    #[test]
    fn slow_room_post_names_the_slow_step_once_at_threshold() {
        let (_dir, store, _agent, author) = fixture();
        let lines = slow_room_write::capture(&[(Step::EventInsert, 500)], || {
            store
                .post_with_events("rm_fanout", &author, &post(4_000, "hello"))
                .unwrap();
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].starts_with("slow_room_post room=rm_fanout members=2 total_ms=500 steps="));
        let steps = lines[0].split_once(" steps=").unwrap().1;
        for expected in [
            "event_insert:500",
            "history:0",
            "snapshot:0",
            "recipients:0",
            "fanout_queue:0",
            "board_gen:0",
            "commit:0",
            "ledger:0",
            "publish:0",
        ] {
            assert!(steps.split(',').any(|step| step == expected), "{steps}");
        }
    }

    #[test]
    fn slow_room_post_fast_holds_log_nothing() {
        let (_dir, store, _agent, author) = fixture();
        // The post and recipient delivery use different writer holds. Their
        // combined duration must not trigger the per-hold threshold.
        let lines =
            slow_room_write::capture(&[(Step::EventInsert, 499), (Step::InboxAdmit, 499)], || {
                store
                    .post_with_events("rm_fanout", &author, &post(4_000, "hello"))
                    .unwrap();
            });
        assert!(lines.is_empty(), "{lines:?}");
        assert_eq!(counts(&store), (0, 1, 1));
    }

    #[test]
    fn slow_room_post_names_the_recipient_inbox_step() {
        let (_dir, store, _agent, author) = fixture();
        let lines = slow_room_write::capture(&[(Step::InboxAdmit, 750)], || {
            store
                .post_with_events("rm_fanout", &author, &post(4_000, "hello"))
                .unwrap();
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].starts_with("slow_room_post room=rm_fanout members=2 total_ms=750 steps="));
        assert!(lines[0].contains("inbox_admit:750"), "{}", lines[0]);
        assert!(lines[0].contains("inbox_count:0"), "{}", lines[0]);
        assert!(lines[0].contains("fanout_dequeue:0"), "{}", lines[0]);
        assert!(lines[0].contains("publish:0"), "{}", lines[0]);
        assert!(!lines[0].contains("event_insert:"), "{}", lines[0]);
    }

    fn board_stamp() -> crate::flow_install::FlowBoardStamp {
        crate::flow_install::FlowBoardStamp {
            flow_id: "timed-board".into(),
            flow_version: 1,
            code_hash: "0".repeat(64),
        }
    }

    #[test]
    fn slow_board_write_names_generation_work_once() {
        let (_dir, store, agent, _author) = fixture();
        let stamp = board_stamp();
        let lines = slow_room_write::capture(&[(Step::BoardGen, 800)], || {
            let reply = store
                .commit_flow_board_with_authority(
                    &stamp,
                    &agent,
                    "append",
                    &"a".repeat(64),
                    &FlowBoardOperation::Append {
                        text: "hello".into(),
                    },
                    4_000,
                    crate::flow_install::test_basal_authority(None, None),
                )
                .unwrap();
            assert_eq!(reply["disposition"], "appended");
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with(&format!(
                "slow_board_write room=unresolved agent={agent} members=0 total_ms=800 steps="
            )),
            "{}",
            lines[0]
        );
        for expected in [
            "flow_auth:0",
            "flow_load:0",
            "flow_edit:0",
            "board_gen:800",
            "receipt:0",
            "commit:0",
            "publish:0",
        ] {
            assert!(
                lines[0]
                    .split_once(" steps=")
                    .unwrap()
                    .1
                    .split(',')
                    .any(|step| step == expected),
                "{}",
                lines[0]
            );
        }
    }

    #[test]
    fn slow_board_write_fast_append_state_and_retire_log_nothing() {
        let (_dir, store, agent, _author) = fixture();
        let stamp = board_stamp();
        let lines = slow_room_write::capture(&[(Step::BoardGen, 499)], || {
            let reply = store
                .commit_flow_board_with_authority(
                    &stamp,
                    &agent,
                    "append",
                    &"a".repeat(64),
                    &FlowBoardOperation::Append {
                        text: "hello".into(),
                    },
                    4_000,
                    crate::flow_install::test_basal_authority(None, None),
                )
                .unwrap();
            let reply = store
                .commit_flow_board_with_authority(
                    &stamp,
                    &agent,
                    "state",
                    &"b".repeat(64),
                    &FlowBoardOperation::SetState {
                        item_id: reply["item_id"].as_str().unwrap().into(),
                        state: BoardLaneItemState::Done,
                        wait: None,
                        eta_ms: None,
                    },
                    5_000,
                    crate::flow_install::test_basal_authority(None, None),
                )
                .unwrap();
            assert_eq!(reply["disposition"], "state_changed");
            let reply = store
                .commit_flow_board_with_authority(
                    &stamp,
                    &agent,
                    "retire",
                    &"c".repeat(64),
                    &FlowBoardOperation::Retire {},
                    6_000,
                    crate::flow_install::test_basal_authority(None, None),
                )
                .unwrap();
            assert_eq!(reply["disposition"], "retired");
        });
        assert!(lines.is_empty(), "{lines:?}");
    }

    fn counts(store: &AlfonsoCoreStore) -> (i64, i64, i64) {
        store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT (SELECT count(*) FROM room_post_fanout),
                    (SELECT count(*) FROM inbox_item WHERE family='room_post'),
                    (SELECT count(*) FROM inbox_receipt WHERE delegated_source='room_post')",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
            })
            .unwrap()
    }

    fn interrupt_delivery(store: &AlfonsoCoreStore) {
        store
            .with_conn_mut(|conn| {
                conn.authorizer(Some(|context: rusqlite::hooks::AuthContext<'_>| {
                    if matches!(
                        context.action,
                        AuthAction::Insert {
                            table_name: "inbox_item"
                        }
                    ) {
                        Authorization::Deny
                    } else {
                        Authorization::Allow
                    }
                }))?;
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn local_channel_post_folds_unkeyed_presence_once_for_reply_and_fanout() {
        use crate::rooms::presence_fold_counters;

        let (_dir, store, agent, author) = fixture();
        let room_id = "rm_fanout";
        let old_recipient = RoomIdentity::new("opencode2", "recipient");
        store.with_conn(|conn| {
            // Legacy events must resolve their keys, including an old residence
            // that left and then reentered before its alias was registered.
            conn.execute("UPDATE room_events SET body_json='{}' WHERE room_id=?1 AND kind='enter'", [room_id])?;
            for (kind, at) in [(RoomEventKind::Leave, 3_000), (RoomEventKind::Enter, 3_100)] {
                super::super::append_event(conn, room_id, kind,
                    RoomEventAuthor::member(&old_recipient), json!({}), at)?;
            }
            conn.execute("INSERT INTO room_residence_alias(harness,session_id,agent_id) VALUES (?1,?2,?3)",
                params![old_recipient.harness, old_recipient.session_id, agent])?;
            Ok(())
        }).unwrap();

        presence_fold_counters::reset();
        let text = "@Recipient inspect this, @Unknown";
        let outcome = store
            .post_with_events(room_id, &author, &post(5_000, text))
            .unwrap();
        assert_eq!(
            presence_fold_counters::key_lookups(),
            2,
            "one legacy key lookup for each of the two projected authors"
        );
        assert_eq!(
            outcome.snapshot,
            store
                .with_read(|conn| super::super::snapshot(conn, room_id))
                .unwrap()
        );
        let [event] = outcome.events.as_slice() else {
            panic!("expected one post event")
        };
        assert_eq!(event.seq, outcome.snapshot.head_seq);
        assert_eq!(event.kind, RoomEventKind::Post);
        assert_eq!(event.author, RoomEventAuthor::member(&author));
        assert_eq!(event.body["text"], text);
        assert_eq!(
            event.body["mentions"],
            json!([{"harness":"opencode", "sessionId":"recipient"}])
        );
        let delivery = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT target_id,attention FROM inbox_item WHERE family='room_post'",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
            })
            .unwrap();
        assert_eq!(delivery, (agent, "wake".into()));
        assert_eq!(counts(&store), (0, 1, 1));
    }

    #[test]
    fn post_fanout_recovers_after_commit_without_losing_or_duplicating_notices() {
        let (dir, store, agent, author) = fixture();
        interrupt_delivery(&store);
        let input = post(5_000, "@Recipient please inspect");
        let outcome = store
            .post_with_events("rm_fanout", &author, &input)
            .unwrap();
        assert_eq!(outcome.events.len(), 1);
        assert_eq!(
            counts(&store),
            (1, 0, 0),
            "post commits durable work before inbox admission"
        );
        drop(store);

        // Reopening discards all process state, as a crash after the post commit
        // would. Recovery needs neither a caller retry nor a new room post.
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "room-post-fanout",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        assert_eq!(store.drain_room_post_fanout(64).unwrap(), 1);
        assert_eq!(counts(&store), (0, 1, 1));
        store
            .with_read(|conn| {
                let (target, attention): (String, String) = conn.query_row(
                    "SELECT target_id,attention FROM inbox_item WHERE family='room_post'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                assert_eq!(target, agent);
                assert_eq!(attention, "wake");
                Ok(())
            })
            .unwrap();
        assert_eq!(store.drain_room_post_fanout(64).unwrap(), 0);
        assert!(store
            .post_with_events("rm_fanout", &author, &input)
            .unwrap()
            .events
            .is_empty());
        assert_eq!(counts(&store), (0, 1, 1));
    }

    #[test]
    fn post_fanout_keeps_fifo_attention_and_dequeues_atomically() {
        let (_dir, store, _agent, author) = fixture();
        interrupt_delivery(&store);
        store
            .post_with_events("rm_fanout", &author, &post(5_000, "@Recipient inspect"))
            .unwrap();
        store
            .post_with_events("rm_fanout", &author, &post(10_000, "unaddressed update"))
            .unwrap();
        assert_eq!(counts(&store), (2, 0, 0));
        store.with_conn_mut(|conn| {
            conn.authorizer(None::<fn(rusqlite::hooks::AuthContext<'_>) -> Authorization>)?;
            conn.execute_batch("CREATE TEMP TRIGGER interrupt_dequeue BEFORE DELETE ON room_post_fanout BEGIN SELECT RAISE(ABORT,'interrupted dequeue'); END")
        }).unwrap();
        assert!(store.drain_room_post_fanout(1).is_err());
        assert_eq!(
            counts(&store),
            (2, 0, 0),
            "admission rolls back if dequeue fails"
        );
        store
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER interrupt_dequeue"))
            .unwrap();
        assert_eq!(store.drain_room_post_fanout(1).unwrap(), 1);
        assert_eq!(counts(&store), (1, 1, 1));
        assert_eq!(store.drain_room_post_fanout(1).unwrap(), 1);
        assert_eq!(counts(&store), (0, 2, 2));
        store.with_read(|conn| {
            let (pending, wake): (i64, i64) = conn.query_row(
                "SELECT count(*),sum(attention='wake') FROM inbox_item WHERE family='room_post' AND state='pending'", [],
                |r| Ok((r.get(0)?,r.get(1)?)),
            )?;
            assert_eq!((pending,wake), (1,1), "newer unaddressed post preserves the pending wake");
            Ok(())
        }).unwrap();
    }

    #[test]
    fn room_post_history_discards_events_rolled_back_to_operation_savepoint() {
        let (_dir, store, _agent, author) = fixture();
        let mut prepared = store
            .prepare_post_history("rm_fanout", &author, &post(4_000, "prepared update"))
            .unwrap();
        store
            .with_conn(|conn| {
                conn.execute_batch("SAVEPOINT room_operation")?;
                let event = super::super::append_event(
                    conn,
                    "rm_fanout",
                    RoomEventKind::Enter,
                    RoomEventAuthor::member(&author),
                    json!({}),
                    4_000,
                )?;
                let events = super::super::post_history_in_tx(conn, "rm_fanout", &mut prepared)?;
                assert_eq!(events.last().unwrap().seq, event.seq);
                conn.execute_batch("ROLLBACK TO room_operation; RELEASE room_operation")?;
                let events = super::super::post_history_in_tx(conn, "rm_fanout", &mut prepared)?;
                assert_eq!(events, super::super::load_events(conn, "rm_fanout")?);
                assert!(events.iter().all(|candidate| candidate.seq < event.seq));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn channel_post_preflight_rechecks_head_and_projects_current_aliases() {
        let (_dir, store, agent, author) = fixture();
        let old = RoomIdentity::new("opencode2", "recipient");
        store
            .with_conn(|conn| {
                super::super::append_event(
                    conn,
                    "rm_fanout",
                    RoomEventKind::Enter,
                    RoomEventAuthor::member(&old),
                    serde_json::json!({}),
                    3_000,
                )?;
                Ok(())
            })
            .unwrap();
        let mut prepared = store
            .prepare_post_history("rm_fanout", &author, &post(4_000, "prepared update"))
            .unwrap();
        store.with_conn(|conn| {
            conn.execute("INSERT INTO room_residence_alias(harness,session_id,agent_id) VALUES (?1,?2,?3)",
                params![old.harness, old.session_id, agent])?;
            let events = super::super::post_history_in_tx(conn, "rm_fanout", &mut prepared)?;
            assert_eq!(events.last().unwrap().author.as_member_key(),
                Some(RoomIdentity::new("opencode", "recipient")));
            Ok(())
        }).unwrap();
        let posted = store
            .post_with_events("rm_fanout", &author, &post(5_000, "update"))
            .unwrap();
        store
            .with_conn(|conn| {
                let events = super::super::post_history_in_tx(conn, "rm_fanout", &mut prepared)?;
                assert_eq!(
                    events.last().unwrap().seq,
                    posted.snapshot.head_seq,
                    "a post racing the preflight must be appended to its history"
                );
                assert_eq!(events, super::super::load_events(conn, "rm_fanout")?);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn inline_flow_post_cannot_be_replaced_by_older_deferred_fanout() {
        let (_dir, store, agent, author) = fixture();
        interrupt_delivery(&store);
        let first = store
            .post_with_events("rm_fanout", &author, &post(5_000, "@Recipient inspect"))
            .unwrap();
        store
            .with_conn_mut(|conn| {
                conn.authorizer(None::<fn(rusqlite::hooks::AuthContext<'_>) -> Authorization>)?;
                let tx = crate::board_generations::transaction(conn)?;
                let history = super::super::load_events(&tx, "rm_fanout")?;
                let event = super::super::append_event(
                    &tx,
                    "rm_fanout",
                    RoomEventKind::Post,
                    RoomEventAuthor::member(&author),
                    serde_json::json!({"text":"flow update","via_flow":true,"mentions":[]}),
                    10_000,
                )?;
                crate::wake_delivery::record_room_post_delivery_conn(
                    &tx,
                    &first.snapshot,
                    &history,
                    &event,
                )?;
                tx.commit()?;
                Ok(())
            })
            .unwrap();
        assert_eq!(counts(&store), (0, 2, 2));
        store
            .with_read(|conn| {
                let (seq, attention): (i64, String) = conn.query_row(
                    "SELECT json_extract(source_json,'$.room_fold.generation'),attention
                 FROM inbox_item WHERE target_id=?1 AND family='room_post' AND state='pending'",
                    [agent],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                assert_eq!(seq, first.snapshot.head_seq + 1);
                assert_eq!(attention, "wake");
                Ok(())
            })
            .unwrap();
    }
}
