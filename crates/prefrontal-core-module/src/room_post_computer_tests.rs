// `author.computer` of a room post, in the app's read and its posts watch.

use super::*;
use prefrontal_core::rooms::{EnterRoomInput, RoomInviteeInput, RoomMemberRole};
use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

const HERE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const THERE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

/// The computer each post of `room` names, by its text. The watch must send
/// the same events as the read.
async fn computers(rig: &mut Rig, phone: RouteHandle, room: &str) -> Vec<(String, Value)> {
    let page = json!({"roomId":room,"sinceSeq":0});
    let read = rig
        .read(phone, "rooms.read_for_user", page.clone())
        .await
        .unwrap();
    let watch = rig.send(phone, "rooms.posts_watch", page).await;
    let notice = rig.next(phone, watch).await.notice();
    rig.cancel(phone, watch).await;
    assert_eq!(notice["events"], read["events"]);

    let events = read["events"].as_array().unwrap();
    events
        .iter()
        .filter_map(|event| {
            let computer = event["author"]["computer"].clone();
            if event["kind"] != "post" {
                assert!(computer.is_null(), "only a post names a computer: {event}");
                return None;
            }
            Some((event["body"]["text"].as_str().unwrap().into(), computer))
        })
        .collect()
}

#[tokio::test]
async fn a_shared_room_post_names_the_computer_that_wrote_it() {
    let (mut a, mut b) = (Rig::new().await, Rig::new().await);
    let clock = prefrontal_core_store::InjectedClock::set(AT);
    let (a_state, b_state) = (a.state(), b.state());
    let (a_store, b_store) = (&a_state.store, &b_state.store);
    a_store.adopt_daemon_machine_id(THERE, AT).unwrap();
    b_store.adopt_daemon_machine_id(HERE, AT).unwrap();
    a_store.set_room_hub_unavailable(None);
    b_store.set_room_hub_unavailable(None);
    // This computer knows the other one's name from an agent that lives there,
    // and has no name for itself.
    b_store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: "agent_elsewhere".into(),
            status: "held_elsewhere".into(),
            holder: Some(THERE.into()),
            holder_box: Some(THERE.into()),
            holder_name: Some("Studio".into()),
            epoch: 1,
            observed_at_ms: AT,
        })
        .unwrap();

    let host = RoomIdentity::new("opencode", "shared-room-host");
    let mut input = CreateRoomInput::meeting("Signs", vec![]);
    input.room_id = Some(ROOM.into());
    input.mode = RoomKind::Channel;
    input.now = Some(AT);
    a_store.admit_room_create(&host, &input).unwrap();
    let hub = Hub::default();
    hub.send(a_store).await;
    for store in [a_store, b_store] {
        assert_eq!(hub.catch_up(store).await, [HubIntake::Applied]);
    }

    // The same Fonso posts on one computer and, after a move, on the other.
    post_from(a_store, &host, "written there", AT + 10_000);
    hub.send(a_store).await;
    post_from(b_store, &host, "written here", AT + 20_000);
    hub.send(b_store).await;
    let phone = b.phone(1).await;
    clock.set_now(AT + 30_000);
    b.read(
        phone,
        "rooms.post",
        json!({"roomId":ROOM,"text":"from the person"}),
    )
    .await
    .unwrap();
    hub.send(b_store).await;
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Applied; 3]);

    assert_eq!(
        computers(&mut b, phone, ROOM).await,
        [
            (
                "written there".to_owned(),
                json!({"id":THERE,"name":"Studio"})
            ),
            ("written here".to_owned(), json!({"id":HERE})),
            ("from the person".to_owned(), Value::Null),
        ]
    );
    a.module.shutdown().await;
    b.module.shutdown().await;
}

#[tokio::test]
async fn a_local_room_post_names_this_computer_unless_the_store_was_copied_here() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    let clock = prefrontal_core_store::InjectedClock::set(AT);
    let phone = rig.phone(1).await;
    let room = "rm_local_signs";
    let host = RoomIdentity::new("opencode", "local-room-host");
    let guest = RoomIdentity::new("opencode", "a-persons-own-session");
    let mut input = CreateRoomInput::meeting(
        "Signs",
        vec![RoomInviteeInput {
            identity: guest.clone(),
            agent_id: None,
            display_name: None,
            role: RoomMemberRole::Human,
            last_route: None,
        }],
    );
    input.room_id = Some(room.into());
    input.mode = RoomKind::Channel;
    input.now = Some(AT);
    prefrontal_core_store::bus_outbox::with_room_caller(&host, || {
        store.create_room_with_events(&host, &input)
    })
    .unwrap();
    let enter = EnterRoomInput {
        last_route: None,
        send_id: None,
        now: Some(AT + 1_000),
    };
    store.enter(room, &guest, &enter).unwrap();
    for (author, text) in [(&host, "from the Fonso"), (&guest, "from a guest")] {
        store
            .post_with_events(
                room,
                author,
                &serde_json::from_value(json!({"text":text,"now":AT + 10_000})).unwrap(),
            )
            .unwrap();
    }
    clock.set_now(AT + 20_000);
    rig.read(
        phone,
        "rooms.post",
        json!({"roomId":room,"text":"from the person"}),
    )
    .await
    .unwrap();
    let posts = |computer: Value| {
        [
            ("from the Fonso".to_owned(), computer),
            ("from a guest".to_owned(), Value::Null),
            ("from the person".to_owned(), Value::Null),
        ]
    };

    // The daemon hasn't said yet which computer this is.
    assert_eq!(computers(&mut rig, phone, room).await, posts(Value::Null));
    store.adopt_daemon_machine_id(HERE, AT).unwrap();
    assert_eq!(
        computers(&mut rig, phone, room).await,
        posts(json!({"id":HERE}))
    );
    // The store records its computer's id when it first uses the hub. Under
    // another daemon it is a copy, and its posts weren't written here.
    assert_eq!(store.hub_room_box_id(AT).unwrap().as_deref(), Some(HERE));
    store.adopt_daemon_machine_id(THERE, AT).unwrap();
    assert_eq!(computers(&mut rig, phone, room).await, posts(Value::Null));
    rig.module.shutdown().await;
}
