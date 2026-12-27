use super::*;

#[tokio::test]
async fn rooms_operator_remove_vectors_match_real_replies() {
    use prefrontal_core::rooms::types::{CreateRoomInput, RoomKind};
    use sha2::{Digest, Sha256};
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = RouteContext {
        session: "ckios-vector-device".into(),
        ..operator_phone_route(&route)
    };
    let channel = "rm_operator_remove_vector";
    seed_operator_room(&state, channel, RoomKind::Channel);
    let host_channel = "rm_operator_remove_vector_agent_chair";
    let host = seed_room_invitee_agent(&state, "Host", "ses_vector_host");
    let mut input = CreateRoomInput::meeting("Agent channel", vec![]);
    input.room_id = Some(host_channel.into());
    input.mode = RoomKind::Channel;
    input.chair_display_name = Some("Host".into());
    input.chair_agent_id = Some(host.clone());
    input.now = Some(1_800_000_000_000);
    state
        .store
        .create_room_with_events(&RoomIdentity::new("opencode", "ses_vector_host"), &input)
        .unwrap();
    let scout = seed_room_invitee_agent(&state, "Scout", "ses_vector_scout");
    let meeting = "rm_operator_remove_vector_meeting";
    seed_convened_operator_meeting(&state, meeting, false);
    let root = rooms_operator_vector_root().join("remove");
    let update = std::env::var_os("UPDATE_ROOMS_OPERATOR_VECTORS").is_some();
    let mut sums = String::new();
    let from = now_ms() as i64;
    operator_room_call(
        &handler,
        &phone,
        "rooms.invite",
        json!({"roomId":channel,"invitee":{"agent":"Scout"}}),
    )
    .unwrap();
    let operator = json!({"harness":"ck-operator","sessionId":"operator"});
    for (file, params, outcome) in [
        (
            "success.json",
            json!({"roomId":channel,"member":{"agent":"Scout"},"sendId":"remove-scout"}),
            "reply",
        ),
        (
            "repeat-send-id.json",
            json!({"roomId":channel,"member":{"agent":"Scout"},"sendId":"remove-scout"}),
            "reply",
        ),
        (
            "not-a-member.json",
            json!({"roomId":channel,"member":{"agent":"Scout"}}),
            "error",
        ),
        (
            "caller-not-a-member.json",
            json!({"roomId":meeting,"member":{"agent":"Scout"}}),
            "error",
        ),
        (
            "chair.json",
            json!({"roomId":host_channel,"member":{"agent":"Host"}}),
            "error",
        ),
        (
            "self.json",
            json!({"roomId":channel,"member":{"identity":operator}}),
            "error",
        ),
        (
            "person.json",
            json!({"roomId":channel,"member":{"agent":"Scout","role":"human"}}),
            "error",
        ),
    ] {
        let mut sample = operator_remove_exchange(&handler, &phone, params);
        let to = now_ms() as i64;
        assert!(sample.get(outcome).is_some(), "{file}: {sample}");
        if let Some(who) = match file {
            "chair.json" => Some("leader"),
            "self.json" => Some("you"),
            "person.json" => Some("person"),
            _ => None,
        } {
            let cause = &sample["error"]["detail"]["causes"][0];
            assert_eq!(cause["code"], "room_member_stays", "{file}: {sample}");
            assert_eq!(cause["values"]["who"], who);
        }
        mark_served_times(&mut sample, from, to);
        let text = serde_json::to_string_pretty(&sample)
            .unwrap()
            .replace(&scout, "<scout-agent-id>")
            .replace(&host, "<host-agent-id>");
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
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}
