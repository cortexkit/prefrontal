use super::*;
use crate::room_hub::{
    hub_room_subject, inbox::mark_fault, pending, HubIntake, HubRoomCommand, HubRoomDelivery,
    HubRoomOpen, HubRoomPayload, HubRoomRecord,
};
use std::sync::Mutex;

const ROOM: &str = "rm_shared_flow";
const AUTHOR: &str = "agent_author";
const MENTIONED: &str = "agent_mentioned";
const OTHER: &str = "agent_other";
const HERE: &str = "00000000000000000000000000000001";
const THERE: &str = "00000000000000000000000000000002";
const NOW: i64 = 1_000_000;

/// Two computers sharing one hub. `stores[0]` runs the flow.
struct Fleet {
    _dir: crate::ScratchDir,
    stores: [AlfonsoCoreStore; 2],
    /// The hub's own sequence. One room uses it, so it is also the last
    /// sequence on that room's subject.
    hub_seq: u64,
}

impl Fleet {
    /// A fleet whose shared channel is still on its way to the hub.
    fn creating(label: &str) -> Self {
        let dir = crate::ScratchDir::new(label);
        let stores = [HERE, THERE].map(|computer| {
            // Each computer has its own folder; a folder takes one live writer.
            let folder = dir.join(computer);
            std::fs::create_dir(&folder).unwrap();
            let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
                &format!("{label}-{computer}"),
                folder.join("store.db").to_string_lossy(),
            ))
            .unwrap();
            store.adopt_daemon_machine_id(computer, 1).unwrap();
            store
                .with_board_write_for_test(|conn| {
                    for agent in [AUTHOR, MENTIONED, OTHER] {
                        conn.execute(
                            "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
                             VALUES(?1,?2,?1,'assistant',1,1)",
                            [agent, &agent["agent_".len()..]],
                        )?;
                    }
                    Ok(())
                })
                .unwrap();
            store.set_room_hub_unavailable(None);
            store
        });
        let invitee = |agent: &str| {
            let mut seat = RoomInviteeInput::member("opencode", format!("ses-{agent}"));
            seat.agent_id = Some(agent.into());
            seat
        };
        let mut input =
            CreateRoomInput::meeting("shared", vec![invitee(MENTIONED), invitee(AUTHOR)]);
        input.room_id = Some(ROOM.into());
        input.mode = RoomKind::Channel;
        input.chair_agent_id = Some(OTHER.into());
        input.now = Some(1_000);
        stores[0].admit_room_create(&chair(), &input).unwrap();
        Self {
            _dir: dir,
            stores,
            hub_seq: 0,
        }
    }

    fn new(label: &str) -> Self {
        let mut fleet = Self::creating(label);
        assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);
        fleet
    }

    /// Publish the oldest write waiting on `from`, and deliver it everywhere.
    fn pass_hub(&mut self, from: usize) -> [HubIntake; 2] {
        let entry = self.stores[from]
            .hub_room_outbox_head(NOW)
            .unwrap()
            .expect("a write is waiting for the hub");
        let previous = self.hub_seq;
        self.hub_seq += 1;
        self.stores[from]
            .hub_room_stamp(&entry, self.hub_seq, NOW)
            .unwrap();
        let delivery = HubRoomDelivery {
            stream_seq: self.hub_seq,
            subject: hub_room_subject(ROOM).unwrap(),
            wire: vec![],
        };
        let opened = HubRoomOpen::Opened(
            entry.record.clear(1, previous),
            Box::new(entry.record.clone()),
        );
        [0, 1].map(|computer| {
            self.stores[computer]
                .hub_room_intake(&delivery, &opened, NOW)
                .unwrap()
        })
    }

    fn post(&self, key: &str, text: &str, now: i64) -> Result<FlowRoomPost, FlowBoardStoreError> {
        let stamp = stamp("flow-x");
        self.stores[0].commit_flow_room_post_with_authority(
            &stamp,
            ROOM,
            text,
            &[MENTIONED.into()],
            key,
            &digest(text),
            now,
            FlowSinkAuthority::Basal {
                agent_id: Some(AUTHOR),
                code_hash: Some(&stamp.code_hash),
                basal_owned_scope: true,
            },
        )
    }

    fn command(&self, command: HubRoomCommand) {
        self.stores[0]
            .admit_room_state(ROOM, command, NOW)
            .unwrap()
            .expect("the room is shared");
    }

    fn on_both<T: PartialEq + std::fmt::Debug>(&self, read: impl Fn(&AlfonsoCoreStore) -> T) -> T {
        let [here, there] = [0, 1].map(|computer| read(&self.stores[computer]));
        assert_eq!(here, there, "the two computers disagree");
        here
    }
}

fn author() -> RoomIdentity {
    RoomIdentity::new("opencode", format!("ses-{AUTHOR}"))
}

fn chair() -> RoomIdentity {
    RoomIdentity::new("opencode", format!("ses-{OTHER}"))
}

fn stamp(flow: &str) -> FlowBoardStamp {
    FlowBoardStamp {
        flow_id: flow.into(),
        flow_version: 7,
        code_hash: "0".repeat(64),
    }
}

fn digest(text: &str) -> String {
    blake3::hash(text.as_bytes()).to_hex().to_string()
}

fn number(store: &AlfonsoCoreStore, sql: &str) -> i64 {
    store
        .with_read(|conn| conn.query_row(sql, [], |row| row.get(0)))
        .unwrap()
}

fn visible_posts(store: &AlfonsoCoreStore) -> Vec<(i64, Value)> {
    store
        .with_read(|conn| {
            conn.prepare(
                "SELECT seq,body_json FROM room_events
                 WHERE kind='post' AND hub_state IS NULL ORDER BY seq",
            )?
            .query_map([], |row| {
                let body: String = row.get(1)?;
                Ok((row.get(0)?, serde_json::from_str(&body).unwrap()))
            })?
            .collect()
        })
        .unwrap()
}

fn head(store: &AlfonsoCoreStore) -> i64 {
    store.with_read(|conn| head_seq(conn, ROOM)).unwrap()
}

fn refusal(result: Result<FlowRoomPost, FlowBoardStoreError>) -> &'static str {
    result.unwrap_err().code()
}

#[test]
fn a_flow_post_and_a_reply_to_it_have_the_same_place_on_every_computer() {
    let mut fleet = Fleet::new("flow-post-order");
    let before = fleet.on_both(head);
    let sent = fleet.post("first", "Daily total for @other", NOW).unwrap();
    assert_eq!(sent, FlowRoomPost::Sent { replayed: false });
    assert_eq!(
        fleet.on_both(head),
        before,
        "nothing is written before the hub"
    );
    assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);
    let seq = fleet.stores[0]
        .flow_room_post_answer("first")
        .unwrap()
        .expect("the post is back")["seq"]
        .as_i64()
        .unwrap();
    assert_eq!(seq, before + 1);

    // The person answers on the other computer, by the number shown there.
    let reply = RoomPostInput {
        text: "Thanks".into(),
        reply_to_seq: Some(seq),
        lease_generation: None,
        send_id: None,
        now: Some(NOW + 60_000),
    };
    let device = OperatorRoomCaller {
        display_name: "User".into(),
        device: RoomIdentity::new("ck-app", "phone"),
    };
    fleet.stores[1]
        .admit_room_post(
            ROOM,
            &operator_identity(),
            &reply,
            false,
            Some(&device),
            &[],
        )
        .unwrap();
    assert_eq!(fleet.pass_hub(1), [HubIntake::Applied; 2]);

    let posts = fleet.on_both(visible_posts);
    assert_eq!(posts.len(), 2);
    assert_eq!(
        posts[0],
        (
            seq,
            json!({
                "text": "Daily total for @other",
                "mentions": [{"harness":"opencode","sessionId":"ses-agent_mentioned"}],
                "urgent": false,
                "via_flow": {"flow_id":"flow-x","version":7},
            })
        )
    );
    assert_eq!(posts[1].0, seq + 1);
    assert_eq!(posts[1].1["replyToSeq"], seq);

    // Only the listed mention wakes; a name in the text adds none.
    let wakes = fleet.on_both(|store| {
        store
            .with_read(|conn| {
                conn.prepare(
                    "SELECT agent_id,wake,urgent FROM room_hub_recipient WHERE seq=?1 ORDER BY agent_id",
                )?
                .query_map([seq], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                .collect::<rusqlite::Result<Vec<(String, bool, bool)>>>()
            })
            .unwrap()
    });
    assert_eq!(
        wakes,
        [
            (MENTIONED.into(), true, false),
            (OTHER.into(), false, false)
        ]
    );
}

#[test]
fn a_repeated_request_finds_the_post_it_already_sent() {
    let mut fleet = Fleet::new("flow-post-repeat");
    assert_eq!(
        fleet.post("key", "Once", NOW).unwrap(),
        FlowRoomPost::Sent { replayed: false }
    );
    assert_eq!(
        fleet.post("key", "Once", NOW + 1).unwrap(),
        FlowRoomPost::Sent { replayed: true }
    );
    assert_eq!(
        refusal(fleet.post("key", "Changed", NOW + 1)),
        "receipt_mismatch"
    );
    assert_eq!(fleet.stores[0].flow_room_post_answer("key").unwrap(), None);
    assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);
    assert!(
        fleet.stores[0].hub_room_outbox_head(NOW).unwrap().is_none(),
        "one request, one record"
    );
    let first = fleet.stores[0]
        .flow_room_post_answer("key")
        .unwrap()
        .unwrap();
    let FlowRoomPost::Answered(second) = fleet.post("key", "Once", NOW + 2).unwrap() else {
        panic!("the post is back");
    };
    assert_eq!(
        second,
        json!({"room_id":ROOM,"seq":first["seq"],"replayed":true})
    );
    assert_eq!(fleet.on_both(visible_posts).len(), 1);
}

#[test]
fn an_author_that_leaves_before_the_post_lands_gets_a_final_refusal() {
    let leave = HubRoomCommand::Leave {
        caller: author(),
        agent_id: Some(AUTHOR.into()),
        operator: None,
    };
    let remove = HubRoomCommand::Remove {
        target: crate::RoomMemberTarget::AgentId(AUTHOR.into()),
        operator: OperatorRoomCaller {
            display_name: "User".into(),
            device: RoomIdentity::new("ck-app", "phone"),
        },
    };
    let close = HubRoomCommand::Adjourn {
        chair: chair(),
        input: AdjournRoomInput {
            minutes: None,
            now: Some(NOW),
        },
    };
    for (label, command, code) in [
        ("left", leave, "room_author_not_member"),
        ("removed", remove, "room_author_not_member"),
        ("closed", close, "room_closed"),
    ] {
        let mut fleet = Fleet::new(&format!("flow-post-{label}"));
        // Another member must remain, or the last one can't leave.
        let enter = HubRoomCommand::Enter {
            caller: RoomIdentity::new("opencode", format!("ses-{MENTIONED}")),
            input: EnterRoomInput {
                send_id: None,
                last_route: None,
                now: None,
            },
        };
        fleet.command(enter);
        assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);
        fleet.command(command);
        assert_eq!(
            fleet.post("late", "Too late", NOW).unwrap(),
            FlowRoomPost::Sent { replayed: false },
            "{label}: this computer can't know yet"
        );
        assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2], "{label}");
        assert_eq!(fleet.pass_hub(0), [HubIntake::Rejected; 2], "{label}");
        for _ in 0..2 {
            assert_eq!(
                refusal(fleet.post("late", "Too late", NOW)),
                code,
                "{label}"
            );
            assert_eq!(
                fleet.stores[0]
                    .flow_room_post_answer("late")
                    .unwrap_err()
                    .code(),
                code
            );
        }
        assert_eq!(fleet.on_both(visible_posts), []);
        let from_flows = "SELECT count(*) FROM room_events
            WHERE json_extract(body_json,'$.via_flow') IS NOT NULL";
        assert_eq!(
            fleet.on_both(|store| number(store, from_flows)),
            0,
            "{label}"
        );
        fleet.on_both(head);
    }
}

#[test]
fn the_flows_limit_counts_posts_still_on_their_way_and_the_channels_pace_does_not_apply() {
    let mut fleet = Fleet::new("flow-post-limits");
    for n in 0..4 {
        fleet
            .post(&format!("post-{n}"), &format!("Post {n}"), NOW)
            .unwrap();
    }
    let over = |fleet: &Fleet| {
        assert_eq!(
            fleet.post("over", "One too many", NOW + 10).unwrap_err(),
            FlowBoardStoreError::Refusal {
                code: "room_post_rate_limited",
                detail: Some("3599990".into()),
            }
        );
    };
    over(&fleet);
    // All four were written in the same millisecond, which an agent's own
    // posts to a channel may not be.
    for _ in 0..4 {
        assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);
        over(&fleet);
    }
    assert_eq!(fleet.on_both(visible_posts).len(), 4);
}

#[test]
fn a_room_on_its_way_to_the_hub_takes_a_flow_post_after_its_own_create() {
    let mut fleet = Fleet::creating("flow-post-creating");
    assert_eq!(
        fleet.post("early", "First words", NOW).unwrap(),
        FlowRoomPost::Sent { replayed: false }
    );
    assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);
    assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);
    let posts = fleet.on_both(visible_posts);
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0].1["text"], "First words");
}

#[test]
fn a_room_being_moved_to_the_hub_keeps_a_flow_post_until_the_move_is_done() {
    let fleet = Fleet::new("flow-post-seeding");
    let store = &fleet.stores[0];
    store
        .with_conn(|conn| conn.execute("UPDATE rooms SET hub_mode='seeding'", []))
        .unwrap();
    let before = head(store);
    fleet.post("moving", "Not yet", NOW).unwrap();
    assert_eq!(head(store), before);
    assert!(store.hub_room_outbox_head(NOW).unwrap().is_none());
    store
        .with_conn(|conn| pending::release(conn, ROOM))
        .unwrap();
    let entry = store.hub_room_outbox_head(NOW).unwrap().unwrap();
    assert!(matches!(
        entry.record.payload,
        HubRoomPayload::Post {
            via_flow: Some(_),
            ..
        }
    ));
}

#[test]
fn a_faulted_room_refuses_retryably_and_a_withdrawn_post_can_be_sent_again() {
    let fleet = Fleet::new("flow-post-fault");
    let store = &fleet.stores[0];
    fleet.post("key", "Withdrawn", NOW).unwrap();
    store
        .with_conn(|conn| mark_fault(conn, ROOM, "gapped", NOW))
        .unwrap();
    // The post never reached the hub, so no later answer can exist for it.
    assert_eq!(
        store.flow_room_post_answer("key").unwrap_err().code(),
        "sink_store_failed"
    );
    assert_eq!(
        refusal(fleet.post("key", "Withdrawn", NOW)),
        "sink_store_failed"
    );
    store
        .with_conn(|conn| {
            conn.execute("UPDATE rooms SET hub_mode='hub'", [])?;
            conn.execute("UPDATE room_hub_subject SET fault=NULL", [])
        })
        .unwrap();
    assert_eq!(
        fleet.post("key", "Withdrawn", NOW).unwrap(),
        FlowRoomPost::Sent { replayed: false }
    );
}

#[test]
fn a_receipt_saved_before_posts_went_to_the_hub_still_answers() {
    let fleet = Fleet::new("flow-post-old-receipt");
    fleet.stores[0]
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at)
                 VALUES('old',?1,?2,1)",
                params![
                    digest("Old"),
                    json!({"room_id":ROOM,"seq":2,"replayed":false}).to_string()
                ],
            )
        })
        .unwrap();
    assert_eq!(
        fleet.post("old", "Old", NOW).unwrap(),
        FlowRoomPost::Answered(json!({"room_id":ROOM,"seq":2,"replayed":true}))
    );
    assert_eq!(refusal(fleet.post("old", "Other", NOW)), "receipt_mismatch");
}

/// The post record as builds without `via_flow` declare it.
#[derive(serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum OlderPayload {
    Post {
        author: RoomIdentity,
        author_agent_id: Option<String>,
        input: RoomPostInput,
        operator: Option<OperatorRoomCaller>,
        urgent: bool,
        deliver: Option<String>,
        lane: Option<BoardLane>,
        #[serde(default)]
        verified: Vec<prefrontal_core::attestation::VerifiedWords>,
    },
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct OlderRecord {
    #[serde(rename = "event_id")]
    _event_id: String,
    #[serde(rename = "room_id")]
    _room_id: String,
    #[serde(rename = "origin_box")]
    _origin_box: String,
    #[serde(rename = "created_at")]
    _created_at: i64,
    payload: OlderPayload,
}

#[test]
fn an_older_build_reads_a_flow_post_as_an_ordinary_one() {
    let mut fleet = Fleet::new("flow-post-older-build");
    fleet.stores[0].note_phone_rings(true);
    fleet.post("key", "Hello", NOW).unwrap();
    let record = fleet.stores[0]
        .hub_room_outbox_head(NOW)
        .unwrap()
        .unwrap()
        .record;
    let wire = serde_json::to_string(&record).unwrap();
    assert!(wire
        .contains(r#""via_flow":{"flow_id":"flow-x","version":7,"mentions":["agent_mentioned"]}"#));
    assert!(wire.contains(r#""writer_sends_alerts":true"#));
    let OlderPayload::Post {
        author: seat,
        author_agent_id,
        input,
        operator,
        urgent,
        deliver,
        lane,
        verified,
    } = serde_json::from_str::<OlderRecord>(&wire).unwrap().payload;
    assert_eq!(seat, author());
    assert_eq!(author_agent_id.as_deref(), Some(AUTHOR));
    assert_eq!(input.text, "Hello");
    assert!(operator.is_none() && !urgent && deliver.is_none() && lane.is_none());
    assert!(verified.is_empty());

    // An ordinary post doesn't name the member at all.
    assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);
    let plain = RoomPostInput {
        text: "Mine".into(),
        reply_to_seq: None,
        lease_generation: None,
        send_id: None,
        now: Some(NOW + 60_000),
    };
    fleet.stores[0]
        .admit_room_post(ROOM, &author(), &plain, false, None, &[])
        .unwrap();
    let record: HubRoomRecord = fleet.stores[0]
        .hub_room_outbox_head(NOW)
        .unwrap()
        .unwrap()
        .record;
    assert!(!serde_json::to_string(&record).unwrap().contains("via_flow"));
}

/// A flow writes in its agent's name, and every computer refuses two posts of
/// one author that are less than two seconds apart.
#[test]
fn an_agents_own_post_right_after_its_flows_post_counts_on_every_computer() {
    let mut fleet = Fleet::new("flow-post-then-agent");
    // The author's own post names its agent, which this computer knows by the session.
    fleet.stores[0]
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent SET residence_machine_id=?2,residence_harness=?3,
                    residence_address_json=json_object('session',?4),residence_epoch=1,
                    residence_state='live' WHERE agent_id=?1",
                [AUTHOR, HERE, &author().harness, &author().session_id],
            )
        })
        .unwrap();
    fleet.command(HubRoomCommand::Enter {
        caller: author(),
        input: EnterRoomInput {
            last_route: None,
            send_id: None,
            now: Some(NOW),
        },
    });
    assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);
    let own = |fleet: &Fleet, text: &str| {
        let input = RoomPostInput {
            text: text.into(),
            reply_to_seq: None,
            lease_generation: None,
            send_id: None,
            now: Some(NOW + 100),
        };
        fleet.stores[0]
            .admit_room_post(ROOM, &author(), &input, false, None, &[])
            .unwrap();
    };

    fleet.post("total", "Daily total", NOW).unwrap();
    own(&fleet, "While the total is on its way");
    for _ in 0..2 {
        assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);
    }
    fleet.post("late", "Late total", NOW + 5_000).unwrap();
    assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);
    own(&fleet, "After the late total arrived");
    assert_eq!(fleet.pass_hub(0), [HubIntake::Applied; 2]);

    let times = fleet.on_both(|store| {
        store
            .with_read(|conn| {
                conn.prepare(
                    "SELECT created_at FROM room_events
                     WHERE kind='post' AND hub_state IS NULL ORDER BY seq",
                )?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<i64>>>()
            })
            .unwrap()
    });
    assert_eq!(times, [NOW, NOW + 2_000, NOW + 5_000, NOW + 7_000]);
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Logs {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{}={value:?} ", field.name()));
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

#[test]
fn the_log_line_of_a_rejected_event_says_which_and_why_without_its_text() {
    let mut fleet = Fleet::new("flow-post-rejection-log");
    fleet.command(HubRoomCommand::Adjourn {
        chair: chair(),
        input: AdjournRoomInput {
            minutes: None,
            now: Some(NOW),
        },
    });
    fleet.post("late", "Private words", NOW).unwrap();
    fleet.pass_hub(0);
    let event_id = fleet.stores[0]
        .hub_room_outbox_head(NOW)
        .unwrap()
        .unwrap()
        .record
        .event_id;
    let logs = Logs::default();
    tracing::subscriber::with_default(logs.clone(), || {
        assert_eq!(fleet.pass_hub(0), [HubIntake::Rejected; 2]);
    });
    let lines = logs.0.lock().unwrap();
    let rejected: Vec<_> = lines
        .iter()
        .filter(|line| line.contains("rejected a hub event"))
        .collect();
    assert_eq!(rejected.len(), 2);
    for line in rejected {
        assert!(line.contains(&format!("event_id={event_id:?}")), "{line}");
        assert!(line.contains("code=\"terminal\""), "{line}");
        assert!(!line.contains("Private words"), "{line}");
    }
}
