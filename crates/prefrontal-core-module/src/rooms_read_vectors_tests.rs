//! Tagged vectors for the person's room read position and for the
//! `room_mention` phone push (`test-vectors/rooms-operator-read-v1`).
//!
//! The samples are produced through the real serving path: the same operator
//! route admission, room dispatch and store the phone and the desktop app use.
//! The list rows, the `rooms.mark_read` request and reply, and the push
//! plaintext are compared byte for byte with the committed files, and the
//! `SHA256SUMS` manifest covers every JSON file.
//!
//! The push plaintext is the value `room_mention_push_plaintext` builds, before
//! the v2 seal. Ciphertext is not pinned because sealing uses a fresh nonce;
//! the stable plaintext lets both sides check the same banner fields.
//!
//! Regenerate with `UPDATE_ROOMS_READ_VECTORS=1` locally, or print the files
//! from a remote run with `PRINT_ROOMS_READ_VECTORS=1` and `--no-capture`.

use super::*;
use base64::Engine;
use prefrontal_core::rooms::types::{CreateRoomInput, RoomKind, RoomSignalInput, SignalKind};
use prefrontal_core::rooms::RoomStore;
use prefrontal_core_store::InjectedClock;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const ROOT: &str = "../../test-vectors/rooms-operator-read-v1";
const CHANNEL: &str = "rm_read_vector_channel";
const HOST_HARNESS: &str = "opencode";
const HOST_SESSION: &str = "ses_room_host";

fn host() -> RoomIdentity {
    RoomIdentity::new(HOST_HARNESS, HOST_SESSION)
}

/// The channel the samples read: an active room where the person posted once
/// (seating them), the host wrote before and after, and one post names the
/// person while another is an `@all` broadcast. Two seconds apart is the
/// store's per-author channel rate limit. An injected store clock spaces the
/// wire calls without trusting request timestamps or waiting on real time.
fn seed_channel(handler: &CoreHandler, phone: &RouteContext, clock: &InjectedClock) -> Vec<i64> {
    let state = handler.state().unwrap();
    let mut input = CreateRoomInput::meeting("Release planning", vec![]);
    input.room_id = Some(CHANNEL.into());
    input.mode = RoomKind::Channel;
    input.chair_display_name = Some("Host".into());
    input.now = Some(1_799_999_990_000);
    state
        .store
        .create_room_with_events(&host(), &input)
        .unwrap();
    // The person writes through the operator wire op, the way their phone does.
    person_call(
        handler,
        phone,
        "rooms.post",
        json!({"roomId": CHANNEL, "text": "I will read this tonight"}),
    )
    .unwrap();
    for (text, at) in [
        ("Kickoff notes, no decisions yet", 1_800_000_000_000),
        (
            "The deploy window moved @Operator, please confirm",
            1_800_000_002_000,
        ),
        ("@all standup in ten minutes", 1_800_000_004_000),
    ] {
        clock.set_now(at);
        dispatch_room(crate::operations::Op::RoomsPost, json!({"harness": HOST_HARNESS, "sessionId": HOST_SESSION, "callerDirectory": phone.route_origin_path, "roomId": CHANNEL, "text": text}), &state.store, Some(&phone.route_origin_path), None).unwrap();
    }
    // A signal is not a post and never counts as unread.
    state
        .store
        .signal_with_events(
            CHANNEL,
            &host(),
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::Ack,
                note: None,
                send_id: None,
                now: Some(1_800_000_006_000),
            },
        )
        .unwrap();
    state
        .store
        .list_room_events(CHANNEL)
        .unwrap()
        .iter()
        .filter(|event| event.kind == prefrontal_core::rooms::types::RoomEventKind::Post)
        .map(|event| event.seq)
        .collect()
}

/// One room op as the person's phone sends it.
fn person_call(
    handler: &CoreHandler,
    route: &RouteContext,
    method: &str,
    mut params: Value,
) -> Result<Value, String> {
    params["callerDirectory"] = json!(route.route_origin_path.to_string_lossy().to_string());
    crate::bind_identity_tests::session_state_admit(handler, Some(route), method, &mut params)
        .map_err(|e| e.code)?;
    let state = handler.state().unwrap();
    dispatch_room(
        crate::operations::Op::from_name(method).unwrap(),
        params,
        &state.store,
        Some(&route.route_origin_path),
        None,
    )
    .map(|reply| reply.value)
    .map_err(|e| e.code.to_string())
}

fn person_row(handler: &CoreHandler, route: &RouteContext) -> Value {
    let reply = match person_call(handler, route, "rooms.list_for_user", json!({})) {
        Ok(reply) => reply,
        Err(error) => panic!("rooms.list_for_user refused: {error:?}"),
    };
    reply["rooms"]
        .as_array()
        .and_then(|rows| {
            rows.iter()
                .find(|row| row["room"]["roomId"] == json!(CHANNEL))
                .cloned()
        })
        .unwrap_or_else(|| panic!("no list row for {CHANNEL}, rows: {reply}"))
}

async fn operator_route() -> (CoreHandler, RouteContext) {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        harness: "ck-app".into(),
        session: "ckios-vector-device".into(),
        ..route
    };
    (handler, phone)
}

/// The list rows the person sees, the `rooms.mark_read` calls they make, and
/// the push plaintext one named post produces.
#[tokio::test]
async fn rooms_read_vectors_match_real_replies() {
    let (handler, phone) = operator_route().await;
    let clock = InjectedClock::set(1_800_000_000_000);
    let posts = seed_channel(&handler, &phone, &clock);
    assert_eq!(posts.len(), 4, "one person post and three host posts");
    let (before_join, named, broadcast) = (posts[1], posts[2], posts[3]);
    let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut record = |name: &str, value: &Value| {
        files.insert(
            name.to_string(),
            format!("{}\n", serde_json::to_string_pretty(value).unwrap()).into_bytes(),
        );
    };
    record("rooms-list-unread.json", &person_row(&handler, &phone));
    let read = person_call(
        &handler,
        &phone,
        "rooms.read_for_user",
        json!({"roomId":CHANNEL,"sinceSeq":0}),
    )
    .unwrap();
    let mention_event = read["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["seq"] == named)
        .unwrap();
    assert_eq!(mention_event["deliver"], "phone");
    record("rooms-read-mention-event.json", mention_event);
    let member_rows = person_call(&handler, &phone, "rooms.list", json!({})).unwrap();
    record(
        "rooms-list-member-unread.json",
        member_rows
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["room"]["roomId"] == CHANNEL)
            .unwrap(),
    );
    let mark = person_call(
        &handler,
        &phone,
        "rooms.mark_read",
        json!({"roomId": CHANNEL, "throughSeq": named}),
    )
    .unwrap();
    record(
        "mark-read.json",
        &json!({"request": {"method": "rooms.mark_read", "params": {"roomId": CHANNEL, "throughSeq": named}}, "reply": mark}),
    );
    record(
        "rooms-list-after-mark-read.json",
        &person_row(&handler, &phone),
    );
    let older = person_call(
        &handler,
        &phone,
        "rooms.mark_read",
        json!({"roomId": CHANNEL, "throughSeq": before_join}),
    )
    .unwrap();
    record(
        "mark-read-older-through-seq.json",
        &json!({"request": {"method": "rooms.mark_read", "params": {"roomId": CHANNEL, "throughSeq": before_join}}, "reply": older}),
    );
    let mention = prefrontal_core_module::push_sender::PlannedRoomMentionPush {
        room_id: CHANNEL.into(),
        room_title: "Release planning".into(),
        post_seq: named,
        post_text: "The deploy window moved @Operator, please confirm".into(),
        event_at_ms: 1_800_000_002_000,
        author_agent_id: Some("agent_host".into()),
        author_name: "Host".into(),
        reason: None,
    };
    record(
        "room-mention-push-plaintext.json",
        &prefrontal_core_module::push_sender::room_mention_push_plaintext(&mention),
    );
    let floor = prefrontal_core_module::push_sender::PlannedRoomMentionPush {
        room_id: "rm_read_vector_meeting".into(),
        post_seq: 7,
        post_text: "You have the floor".into(),
        reason: Some("floor"),
        ..mention
    };
    record(
        "room-floor-push-plaintext.json",
        &prefrontal_core_module::push_sender::room_mention_push_plaintext(&floor),
    );
    assert!(broadcast > named);
    let state = handler.state().unwrap();
    state
        .store
        .cache_user_profile("", &json!({"token":"fixture", "user":{"name":"Robin"}}))
        .unwrap();
    clock.set_now(1_800_000_010_000);
    let posted = dispatch_room(crate::operations::Op::RoomsPost, json!({"harness":HOST_HARNESS,"sessionId":HOST_SESSION,"callerDirectory":phone.route_origin_path,"roomId":CHANNEL,"text":"@Robin Please confirm","sendId":"stored-name-mention"}), &state.store, Some(&phone.route_origin_path), None).unwrap().value;
    assert_eq!(dispatch::room_mention_pushes(&posted).len(), 1);
    record(
        "rooms-list-stored-name-unread.json",
        &person_row(&handler, &phone),
    );
    let member_rows = person_call(&handler, &phone, "rooms.list", json!({})).unwrap();
    record(
        "rooms-list-member-stored-name.json",
        member_rows
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["room"]["roomId"] == CHANNEL)
            .unwrap(),
    );
    let rendered = prefrontal_core_module::rooms_render::render_member_table(&posted).unwrap();
    assert!(rendered.contains("Robin [human]"), "{rendered}");
    record(
        "room-members-stored-name-rendered.json",
        &json!({"rendered_text":rendered}),
    );
    write_or_compare(&files);
}

fn write_or_compare(files: &BTreeMap<String, Vec<u8>>) {
    let directory = std::env::var_os("ROOMS_READ_VECTOR_OUTPUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(ROOT));
    let mut sums = String::new();
    for (name, bytes) in files {
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes)));
    }
    let update = std::env::var_os("UPDATE_ROOMS_READ_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&directory).unwrap();
        for (name, bytes) in files {
            std::fs::write(directory.join(name), bytes).unwrap();
        }
        std::fs::write(directory.join("SHA256SUMS"), &sums).unwrap();
    }
    if std::env::var_os("PRINT_ROOMS_READ_VECTORS").is_some() {
        let mut printable = files.clone();
        printable.insert("SHA256SUMS".into(), sums.clone().into_bytes());
        println!(
            "ROOMS_READ_VECTORS={}",
            base64::engine::general_purpose::STANDARD.encode(
                serde_json::to_vec(
                    &printable
                        .iter()
                        .map(|(name, bytes)| (name, String::from_utf8_lossy(bytes)))
                        .collect::<BTreeMap<_, _>>()
                )
                .unwrap()
            )
        );
    }
    for (name, bytes) in files {
        assert_eq!(
            std::fs::read(directory.join(name)).unwrap(),
            *bytes,
            "served reply drifted: {name}; regenerate with UPDATE_ROOMS_READ_VECTORS=1"
        );
    }
    assert_eq!(
        std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
        sums
    );
}
