use super::*;

#[tokio::test]
async fn room_create_refuses_until_the_hub_is_ready_then_retries_the_same_request() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let store = &state.store;
    crate::room_hub_test_support::attach_daemon_id(store);
    let phone = operator_phone_route(&route);
    let room_count = store.list_rooms_for_user(None).unwrap().len();
    let create = || {
        exchange(
            &handler,
            &phone,
            "rooms.create",
            json!({"title":"Ready channel","sendId":"create-when-ready"}),
        )
    };
    for reason in [None, Some("not_set_up"), Some("unreachable")] {
        if let Some(reason) = reason {
            store.set_room_hub_unavailable(Some(reason.into()));
        }
        let reply = create();
        assert_eq!(reply["error"]["code"], "invalid_state", "{reply}");
        assert!(reply["error"]["message"]
            .as_str()
            .unwrap()
            .contains("retry_after_ms="));
        assert_eq!(store.list_rooms_for_user(None).unwrap().len(), room_count);
        assert!(store.hub_room_outbox_head(1).unwrap().is_none());
    }
    attach_hub(store);
    let pending = create();
    assert_eq!(pending["reply"]["state"], "sending", "{pending}");
    let room = room_id(&pending["reply"]);
    assert!(store.get_room(&room).unwrap().is_none());
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    let committed = create();
    assert_eq!(committed["reply"]["state"], "committed", "{committed}");
    assert_eq!(committed["reply"]["eventId"], pending["reply"]["eventId"]);
}

/// The refusal text the store gives every shared-room create while the hub is not serving.
const HUB_NOT_READY: &str = "Rooms can't be created yet because this computer isn't connected to the shared rooms hub. Try again in a moment. If it stays like this, `ck hub status` shows what's missing.";

/// App creates of a channel and of a meeting, sent before this computer's rooms hub is
/// serving, recorded through the same admission and room dispatch as the other
/// lifecycle samples. The retry delay is a number in `error.detail.retry_after_ms`;
/// the message also still ends with it as "(retry_after_ms=1000)" text.
pub(super) async fn hub_not_ready_samples() -> Vec<(&'static str, Value)> {
    let (handler, phone) = hub_not_ready_fixture().await;
    let store = &handler.state().unwrap().store;
    let room_count = store.list_rooms_for_user(None).unwrap().len();
    let samples: Vec<_> = HUB_NOT_READY_CASES
        .into_iter()
        .map(|(file, params)| {
            let params: Value = serde_json::from_str(params).unwrap();
            let sample = exchange(&handler, &phone, "rooms.create", params);
            assert_hub_not_ready_refusal(file, &sample);
            (file, sample)
        })
        .collect();
    // The refusal creates nothing and queues no hub work.
    assert_eq!(store.list_rooms_for_user(None).unwrap().len(), room_count);
    assert!(store.hub_room_outbox_head(1).unwrap().is_none());
    samples
}

const HUB_NOT_READY_CASES: [(&str, &str); 2] = [
    (
        "refused-create-hub-not-ready.json",
        r#"{"title":"Channel before the hub","sendId":"create-hub-not-ready"}"#,
    ),
    (
        "refused-meeting-create-hub-not-ready.json",
        r#"{"title":"Meeting before the hub","mode":"meeting","invitees":[{"agent":"Scout"}],"sendId":"meeting-create-hub-not-ready"}"#,
    ),
];

/// A store with a daemon id attached but no hub connection (this computer's hub
/// isn't serving yet), an invitable registry agent, and the vector phone route.
async fn hub_not_ready_fixture() -> (CoreHandler, RouteContext) {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    crate::room_hub_test_support::attach_daemon_id(&state.store);
    seed_room_invitee_agent(&state, "Scout", "ses_hub_not_ready_scout");
    let phone = RouteContext {
        session: "ckios-vector-device".into(),
        ..operator_phone_route(&route)
    };
    (handler, phone)
}

fn assert_hub_not_ready_refusal(file: &str, sample: &Value) {
    assert_eq!(
        sample["error"],
        json!({
            "code": "invalid_state",
            "message": format!("{HUB_NOT_READY} (retry_after_ms=1000)"),
            "detail": {"retry_after_ms": 1000,
                "causes":[{"code":"rooms_not_connected", "group":"connection", "started":"no"}]},
        }),
        "{file}: {sample}"
    );
    assert!(sample.get("reply").is_none(), "{file}: {sample}");
}

/// Replays the request in each committed hub-not-ready sample and requires the
/// same refusal, with the delay as the number 1000 in `error.detail.retry_after_ms`.
#[tokio::test]
async fn hub_not_ready_create_samples_replay_with_a_numeric_retry_delay() {
    let (handler, phone) = hub_not_ready_fixture().await;
    let root = rooms_operator_vector_root().join("lifecycle");
    for (file, _) in HUB_NOT_READY_CASES {
        let stored: Value =
            serde_json::from_slice(&std::fs::read(root.join(file)).unwrap()).unwrap();
        assert_eq!(stored["error"]["detail"]["retry_after_ms"], 1000, "{file}");
        assert_hub_not_ready_refusal(file, &stored);
        let replayed = exchange(
            &handler,
            &phone,
            stored["request"]["method"].as_str().unwrap(),
            stored["request"]["params"].clone(),
        );
        assert_eq!(replayed, stored, "{file}");
    }
}
