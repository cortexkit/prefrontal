//! The published request and reply samples for a room on this computer only.
use super::*;
use prefrontal_core::rooms::{store::RoomStore, types::*};

const AUTHOR: &str = "agent_0123456789abcdef";
const OTHER: &str = "agent_fedcba9876543210";

fn setup() -> (
    ScratchDir,
    AlfonsoCoreStore,
    rusqlite::Connection,
    StatusLineHolder,
) {
    let fixture = fixture(true);
    let mut other = RoomInviteeInput::member("opencode", "ses-other");
    other.agent_id = Some(OTHER.into());
    let mut room = CreateRoomInput::meeting("fleet-notices", vec![other]);
    room.room_id = Some("rm_fleet".into());
    room.mode = RoomKind::Channel;
    room.chair_agent_id = Some(AUTHOR.into());
    room.now = Some(1);
    let caller = RoomIdentity::new("opencode", "ses-test");
    prefrontal_core_store::bus_outbox::with_room_announce_context(
        &prefrontal_core_store::bus_outbox::RoomAnnounceContext {
            caller: caller.clone(),
            caller_directory: fixture.0.join("").to_string_lossy().into_owned(),
        },
        || fixture.1.create_room(&caller, &room),
    )
    .unwrap();
    fixture
}

#[test]
fn a_local_room_answers_the_published_room_post_samples() {
    let samples: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../../test-vectors/flow-room-post-v1/vectors.json"
    ))
    .unwrap();
    let mut compared = Vec::new();
    for sample in &samples {
        let name = sample["name"].as_str().unwrap();
        let (_dir, store, conn, holder) = setup();
        let mut author = Some(AUTHOR);
        let send = |params: Value, author| {
            dispatch_test_as(
                &store,
                &holder,
                sample["request"]["principal"].as_str(),
                ROOM_POST_OP,
                params,
                100,
                author,
            )
        };
        let request = |change: &dyn Fn(&mut Value)| {
            let mut params = samples[0]["request"]["params"].clone();
            change(&mut params);
            params
        };
        match name {
            "receipt_replay" | "receipt_mismatch" => {
                send(request(&|_| ()), author).unwrap();
            }
            "room_post_rate_limited" => {
                for n in 0..4 {
                    send(
                        request(&|params| params["receipt_key"] = json!(format!("earlier-{n}"))),
                        author,
                    )
                    .unwrap();
                }
            }
            "room_post_requires_agent_flow" => author = None,
            "room_author_not_member" => {
                conn.execute("DELETE FROM room_members WHERE agent_id=?1", [AUTHOR])
                    .unwrap();
            }
            "room_not_found" => {
                conn.execute_batch("PRAGMA foreign_keys=OFF; DELETE FROM rooms;")
                    .unwrap();
            }
            "room_closed" => {
                conn.execute("UPDATE rooms SET state='adjourned'", [])
                    .unwrap();
            }
            "storage_failure" => {
                conn.execute_batch("DROP TABLE flow_sink_receipt").unwrap();
            }
            // Basal checks a flow's approval and code before it calls core.
            "sink_flow_hash_mismatch" | "sink_flow_not_installed" => continue,
            _ => {}
        }
        let reply = match send(sample["request"]["params"].clone(), author) {
            Ok(result) => json!({"result": result}),
            Err(error) => {
                json!({"error": serde_json::to_value(subc_protocol::ErrorBody::from(error)).unwrap()})
            }
        };
        assert_eq!(reply, sample["reply"], "{name}");
        compared.push(name);
    }
    assert_eq!(compared.len(), samples.len() - 2, "{compared:?}");
}
