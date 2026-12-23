//! Rooms operator invite vectors, including the remote-invite repair path:
//! an invite for an Alfonso held on another computer stays pending until that
//! computer's Seat echo re-keys the seat, and the served vectors pin each step.

use super::*;

#[tokio::test]
async fn rooms_operator_invite_vectors_match_real_replies() {
    use prefrontal_core::rooms::types::RoomKind;
    use sha2::{Digest, Sha256};
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = RouteContext {
        session: "ckios-vector-device".into(),
        ..operator_phone_route(&route)
    };
    let channel = "rm_operator_invite_vector";
    seed_operator_room(&state, channel, RoomKind::Channel);
    let meeting = "rm_operator_invite_vector_meeting";
    seed_convened_operator_meeting(&state, meeting, false);
    let scout = seed_room_invitee_agent(&state, "Scout", "ses_vector_scout");
    let root = rooms_operator_vector_root().join("invite");
    let update = std::env::var_os("UPDATE_ROOMS_OPERATOR_VECTORS").is_some();
    let mut sums = String::new();
    // Later replies repeat rows the earlier calls stamped, so the window of
    // server time opens before the first call.
    let from = now_ms() as i64;
    for (file, room, invitee, outcome) in [
        ("success.json", channel, json!({"agent":"Scout"}), "reply"),
        (
            "already-member.json",
            channel,
            json!({"agent":"Scout"}),
            "error",
        ),
        (
            "not-a-member.json",
            meeting,
            json!({"agent":"Scout"}),
            "error",
        ),
        (
            "unknown-agent.json",
            channel,
            json!({"agent":"Nobody"}),
            "error",
        ),
    ] {
        let mut sample =
            operator_invite_exchange(&handler, &phone, json!({"roomId":room,"invitee":invitee}));
        let to = now_ms() as i64;
        assert!(sample.get(outcome).is_some(), "{file}: {sample}");
        mark_served_times(&mut sample, from, to);
        let text = serde_json::to_string_pretty(&sample)
            .unwrap()
            .replace(&scout, "<scout-agent-id>");
        let bytes = format!("{text}\n");
        if update {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join(file), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(root.join(file)).unwrap(),
            bytes.as_bytes(),
            "served reply drifted: {file}; regenerate with UPDATE_ROOMS_OPERATOR_VECTORS=1"
        );
        sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
    }
    crate::room_hub_test_support::attach(&state.store);
    state.store.inbox_test_mark_not_live(&scout).unwrap();
    let remote_box = "abcdef0123456789abcdef0123456789";
    state
        .store
        .record_entorhinal_residence(
            &prefrontal_core_store::entorhinal_residence::EntorhinalResidence {
                agent_id: scout.clone(),
                status: "held_elsewhere".into(),
                holder: Some(remote_box.into()),
                holder_box: Some(remote_box.into()),
                holder_name: None,
                epoch: 1,
                observed_at_ms: now_ms() as i64,
            },
        )
        .unwrap();
    for (file, invitee) in [
        ("remote-agent-name.json", json!({"agent":"Scout"})),
        ("remote-agent-id.json", json!({"agent_id":scout})),
    ] {
        let created =
            operator_room_call(&handler, &phone, "rooms.create", json!({"title":"Shared"}))
                .unwrap();
        let room = created["roomId"].as_str().unwrap();
        assert_eq!(
            crate::room_hub_test_support::echo(
                &state.store,
                &route.route_origin_path.join("store.sqlite")
            ),
            prefrontal_core_store::room_hub::HubIntake::Applied
        );
        let sample =
            operator_invite_exchange(&handler, &phone, json!({"roomId":room,"invitee":invitee}));
        assert_eq!(sample["reply"]["state"], "sending", "{file}: {sample}");
        let event_id = sample["reply"]["eventId"].as_str().unwrap();
        let text = serde_json::to_string_pretty(&sample)
            .unwrap()
            .replace(event_id, "<invite-event-id>")
            .replace(room, "<shared-room-id>")
            .replace(&scout, "<scout-agent-id>");
        let bytes = format!("{text}\n");
        if update {
            std::fs::write(root.join(file), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(root.join(file)).unwrap(),
            bytes.as_bytes(),
            "served reply drifted: {file}; regenerate with UPDATE_ROOMS_OPERATOR_VECTORS=1"
        );
        sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
        assert_eq!(
            crate::room_hub_test_support::echo(
                &state.store,
                &route.route_origin_path.join("store.sqlite")
            ),
            prefrontal_core_store::room_hub::HubIntake::Applied
        );
        if file == "remote-agent-id.json" {
            use prefrontal_core::rooms::{RoomIdentity, PENDING_ROOM_SEAT_HARNESS};
            use prefrontal_core_store::room_hub::HubRoomCommand;
            let pending = RoomIdentity::new(PENDING_ROOM_SEAT_HARNESS, &scout);
            let ready = RoomIdentity::new("opencode", "ses_remote_holder");
            let mut pending_events = None;
            for (file, identity, rekey, since) in [
                ("remote-member-pending.json", &pending, false, 0),
                ("remote-member-seated.json", &ready, true, 0),
                ("remote-member-seated-since.json", &ready, false, 3),
            ] {
                if rekey {
                    state
                        .store
                        .admit_room_state(
                            room,
                            HubRoomCommand::Seat {
                                from: pending.clone(),
                                to: ready.clone(),
                                agent_id: scout.clone(),
                                promote: false,
                            },
                            now_ms() as i64,
                        )
                        .unwrap()
                        .unwrap();
                    assert_eq!(
                        crate::room_hub_test_support::echo(
                            &state.store,
                            &route.route_origin_path.join("store.sqlite")
                        ),
                        prefrontal_core_store::room_hub::HubIntake::Applied
                    );
                }
                let params = json!({"roomId":room,"sinceSeq":since});
                let mut reply =
                    operator_room_call(&handler, &phone, "rooms.read_for_user", params.clone())
                        .unwrap();
                let member = room_member(&reply, &scout).unwrap();
                let identity = serde_json::to_value(identity).unwrap();
                assert_eq!(member["identity"], identity);
                assert_eq!(member["rsvp"], "accepted");
                assert!(reply["snapshot"]["enteredMembers"]
                    .as_array()
                    .unwrap()
                    .contains(&identity));
                assert_eq!(reply["snapshot"]["headSeq"], 3);
                if since == 3 {
                    assert_eq!(reply["events"], json!([]));
                } else if let Some(before) = &pending_events {
                    assert_eq!(
                        &reply["events"], before,
                        "Seat must not change served events"
                    );
                } else {
                    assert_eq!(reply["events"][1]["kind"], "invite");
                    assert_eq!(
                        reply["events"][1]["body"]["target"],
                        json!({"harness":PENDING_ROOM_SEAT_HARNESS,"sessionId":scout,"agentId":scout})
                    );
                    assert_eq!(reply["events"][1]["targetLabel"], "Scout");
                    assert_eq!(reply["events"][2]["kind"], "enter");
                    assert_eq!(
                        reply["events"][2]["author"],
                        json!({"kind":"member","harness":PENDING_ROOM_SEAT_HARNESS,"sessionId":scout,"agentId":scout})
                    );
                    assert_eq!(reply["events"][2]["authorLabel"], "Scout");
                    pending_events = Some(reply["events"].clone());
                }
                for event in reply["events"].as_array_mut().unwrap() {
                    if event.get("eventId").is_some() {
                        event["eventId"] = json!(format!("<room-event-{}>", event["seq"]));
                    }
                }
                let mut sample = json!({"request":{"method":"rooms.read_for_user","params":params},"reply":reply});
                sample["reply"]["snapshot"]["room"]["startDeadlineAt"] =
                    json!(1_800_001_800_000_i64);
                mark_served_times(&mut sample, from, now_ms() as i64);
                let text = serde_json::to_string_pretty(&sample)
                    .unwrap()
                    .replace("\"<served-at>\"", "1800000000000")
                    .replace(room, "<shared-room-id>")
                    .replace(&scout, "<scout-agent-id>");
                let bytes = format!("{text}\n");
                if update {
                    std::fs::write(root.join(file), &bytes).unwrap();
                }
                assert_eq!(
                    std::fs::read(root.join(file)).unwrap(),
                    bytes.as_bytes(),
                    "served reply drifted: {file}; regenerate with UPDATE_ROOMS_OPERATOR_VECTORS=1"
                );
                sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
            }
        }
    }
    for (file, sample) in
        crate::phone_watch::shared_room_app_reads::remote_seat_watch_samples().await
    {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        if update {
            std::fs::write(root.join(file), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(root.join(file)).unwrap(),
            bytes.as_bytes(),
            "served notice drifted: {file}; regenerate with UPDATE_ROOMS_OPERATOR_VECTORS=1"
        );
        sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}
