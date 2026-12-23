use super::*;
use sha2::{Digest, Sha256};

#[tokio::test]
async fn rooms_repair_operator_admission_and_vectors() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    attach_hub(&state.store);
    let phone = operator_phone_route(&route);
    let method = "rooms.repair";
    let owner = "rm_damaged_owner";
    let copy = "rm_damaged_copy";
    let healthy = "rm_healthy";
    for room in [owner, copy, healthy] {
        seed_operator_room(&state, room, RoomKind::Channel);
    }
    let db = rusqlite::Connection::open(route.route_origin_path.join("store.sqlite")).unwrap();
    db.execute(
        "UPDATE rooms SET hub_origin_box='fedcba9876543210fedcba9876543210' WHERE room_id=?1",
        [copy],
    )
    .unwrap();
    for (seq, room) in [(1, owner), (2, copy)] {
        let delivery = HubRoomDelivery {
            stream_seq: seq,
            subject: hub_room_subject(room).unwrap(),
            wire: vec![],
        };
        assert_eq!(
            state
                .store
                .hub_room_intake(
                    &delivery,
                    &HubRoomOpen::OpenFailed {
                        room_id: room.into()
                    },
                    1
                )
                .unwrap(),
            HubIntake::Gapped
        );
    }
    let forged = exchange(
        &handler,
        &route,
        method,
        json!({"roomId":owner,"callerOperatorAuthenticated":true,"callerOperatorDevice":{"harness":"ck-app","sessionId":"forged"}}),
    );
    assert_eq!(forged["error"]["code"], "operator_route_required");
    assert!(state.store.get_room(owner).unwrap().is_none());
    let gapped_list = exchange(&handler, &phone, "rooms.list_for_user", json!({}));
    let rows = gapped_list["reply"]["rooms"].as_array().unwrap();
    for id in [owner, copy] {
        let row = rows.iter().find(|row| row["room"]["roomId"] == id).unwrap();
        assert_eq!(row["hubFault"], "gapped");
        assert_eq!(row["canPost"], false);
        assert_eq!(row["canAck"], false);
    }
    let read = |room| {
        exchange(
            &handler,
            &phone,
            "rooms.read_for_user",
            json!({"roomId":room,"sinceSeq":0}),
        )
    };
    let gapped_read = read(owner);
    assert_eq!(
        gapped_read["reply"]["snapshot"]["room"]["hubFault"],
        "gapped"
    );
    assert!(!gapped_read["reply"]["events"]
        .as_array()
        .unwrap()
        .is_empty());
    let post = |room| {
        exchange(
            &handler,
            &phone,
            "rooms.post",
            json!({"roomId":room,"text":"Do not post"}),
        )
    };
    assert_eq!(post(owner)["error"]["code"], "invalid_state");
    let owner_reply = exchange(&handler, &phone, method, json!({"roomId":owner}));
    assert_eq!(
        owner_reply["reply"],
        json!({"roomId":owner,"outcome":"kept_local"})
    );
    assert!(read(owner)["reply"]["snapshot"]["room"]
        .get("hubFault")
        .is_none());
    let copy_reply = exchange(&handler, &phone, method, json!({"roomId":copy}));
    assert_eq!(
        copy_reply["reply"],
        json!({"roomId":copy,"outcome":"rebuilding_copy"})
    );
    let healthy_reply = exchange(&handler, &phone, method, json!({"roomId":healthy}));
    assert_eq!(healthy_reply["error"]["code"], "room_not_damaged");
    let retry = exchange(&handler, &phone, method, json!({"roomId":copy}));
    assert_eq!(retry["error"]["code"], "room_repair_in_progress");

    let collided = "rm_collided";
    seed_operator_room(&state, collided, RoomKind::Channel);
    let subject = hub_room_subject(collided).unwrap();
    db.execute(
        "INSERT INTO room_hub_subject(room_id,subject,fault) VALUES (?1,?2,'collided')",
        [collided, &subject],
    )
    .unwrap();
    db.execute(
        "UPDATE rooms SET hub_mode='collided' WHERE room_id=?1",
        [collided],
    )
    .unwrap();
    let hub_mode: String = db
        .query_row(
            "SELECT hub_mode FROM rooms WHERE room_id=?1",
            [collided],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(hub_mode, "collided");
    let collided_read = exchange(
        &handler,
        &phone,
        "rooms.read_for_user",
        json!({"roomId":collided,"sinceSeq":0}),
    );
    assert_eq!(
        collided_read["reply"]["snapshot"]["room"]["roomId"], collided,
        "{collided_read}"
    );
    assert_eq!(
        collided_read["reply"]["snapshot"]["room"]["hubFault"],
        "collided"
    );
    assert_eq!(collided_read["reply"]["canPost"], false);
    assert_eq!(collided_read["reply"]["canAck"], false);
    assert_eq!(post(collided)["error"]["code"], "invalid_state");

    let root = std::env::var_os("ROOM_REPAIR_VECTOR_OUTPUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/room-repair-v1")
        });
    let update = std::env::var_os("UPDATE_ROOM_REPAIR_VECTORS").is_some();
    let write_or_compare = |file, text: &str| {
        if update {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join(file), text).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join(file)).unwrap(),
            text,
            "{file}"
        );
    };
    let mut sums = String::new();
    for (file, sample) in [
        ("collided-read.json", collided_read),
        ("gapped-list.json", gapped_list),
        ("gapped-read.json", gapped_read),
        ("healthy-refusal.json", healthy_reply),
        ("in-progress.json", retry),
        ("kept-local.json", owner_reply),
        ("operator-required.json", forged),
        ("rebuilding-copy.json", copy_reply),
    ] {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        write_or_compare(file, &bytes);
        sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
    }
    write_or_compare("SHA256SUMS", &sums);
}

#[tokio::test]
async fn rooms_release_held_requires_an_attested_operator_and_gaps_the_room() {
    use prefrontal_core_store::room_hub::{
        hub_room_subject, HubIntake, HubRoomDelivery, HubRoomOpen,
    };

    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = operator_phone_route(&route);
    let room = "rm_operator_release_held";
    seed_operator_room(&state, room, prefrontal_core::rooms::RoomKind::Channel);
    let before = || state.store.get_room(room).unwrap();
    let delivery = HubRoomDelivery {
        stream_seq: 1,
        subject: hub_room_subject(room).unwrap(),
        wire: b"damaged".to_vec(),
    };
    assert_eq!(
        state
            .store
            .hub_room_intake(
                &delivery,
                &HubRoomOpen::Damaged {
                    room_id: Some(room.into())
                },
                1
            )
            .unwrap(),
        HubIntake::Held,
    );
    let method = "rooms.release_held";
    assert_eq!(
        operator_room_call(
            &handler,
            &route,
            method,
            json!({
                "roomId": room, "callerOperatorAuthenticated": true,
                "callerOperatorDevice": {"harness": "ck-app", "sessionId": "ckios-pretend"},
            })
        ),
        Err("operator_route_required".into())
    );
    assert!(before().is_some());
    assert_eq!(
        operator_room_call(&handler, &phone, method, json!({"roomId": room})).unwrap(),
        json!({"released": true})
    );
    assert!(before().is_none());
    assert_eq!(
        operator_room_call(&handler, &phone, method, json!({"roomId": room})).unwrap(),
        json!({"released": false})
    );
}
