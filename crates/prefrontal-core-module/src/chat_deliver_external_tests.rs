//! `chat.deliver` with external room refs, driven by Chat Bots' recorded
//! requests in `test-vectors/wernicke-external-rooms-v1/chat-deliver.json`.

use super::*;

const FONSO: &str = "agent_fonso00000000000000";

fn sample(name: &str) -> Value {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/wernicke-external-rooms-v1/chat-deliver.json");
    let samples: Value = serde_json::from_slice(&std::fs::read(root).unwrap()).unwrap();
    let sample = samples["samples"]
        .as_array()
        .unwrap()
        .iter()
        .find(|sample| sample["name"] == name)
        .unwrap()
        .clone();
    assert_eq!(sample["request"]["method"], OP);
    sample["request"]["params"].clone()
}

async fn rig() -> (Rig, RouteHandle, SharedStore) {
    let mut rig = Rig::new().await;
    let store = rig.store();
    store
        .register_inbox_test_head(FONSO, "opencode", "ses_fonso")
        .unwrap();
    let gateway = rig.gateway(GATEWAY).await;
    (rig, gateway, store)
}

fn rendered(store: &SharedStore, item_id: &str) -> String {
    let item = store.inbox_get(item_id).unwrap().unwrap();
    assert_eq!(item.family, FAMILY);
    render_item(&item, None, RenderMode::Idle, &EmptyTemplateCatalog).unwrap()
}

fn whole_inbox() -> prefrontal_core::peer_messages::types::ListInboxInput {
    serde_json::from_value(json!({ "toSessionID": "", "limit": 100 })).unwrap()
}

#[tokio::test]
async fn a_channel_mention_wakes_the_head_in_its_external_room() {
    let (mut rig, gateway, store) = rig().await;
    let params = sample("channel_wake");
    let accepted = rig.call(gateway, OP, &params).await.unwrap();
    assert_eq!(accepted["duplicate"], false);
    let item_id = accepted["item_id"].as_str().unwrap();
    let item = store.inbox_get(item_id).unwrap().unwrap();
    assert_eq!(item.source["room"], params["room"]);
    assert_eq!(item.source["message"], params["message"]);
    assert_eq!(item.source["place"], json!({"kind": "channel"}));
    let text = rendered(&store, item_id);
    // The wake names the room to read and the message to reply to.
    let room = "ext:wernicke:sampleroomaaaaaaaaaaaaaaaa";
    assert!(
        text.contains(&format!("room_wait(room_id=\"{room}\")"))
            && text.contains(&format!(
                "room(action=\"post\", room_id=\"{room}\", reply_to=\"{room}.1797000500.000800\""
            )),
        "{text}"
    );
    // The platform's mention markup is outside text: `<` can't open a tag.
    assert!(
        text.contains("«\u{2039}@U0FONSOBOT> did the deploy go out?»"),
        "{text}"
    );
    assert!(!text.contains("chat_reply"), "{text}");
    // The display source the inbox row and the wake record share names the
    // room by its ref, since the platform's channel id never reaches core.
    let families = manifest::rows()
        .iter()
        .map(|row| row.family)
        .collect::<Vec<_>>();
    let list = InboxTools::new(&store, &EmptyTemplateCatalog, &families)
        .call(
            &InboxToolRoute {
                session: "ses_fonso",
                worker_route: false,
            },
            INBOX,
            &json!({"action":"list","family":FAMILY}),
            now_ms() as i64,
        )
        .unwrap();
    assert_eq!(
        list["items"][0]["chat"],
        json!({
            "platform": "slack",
            "place": {"kind": "channel", "id": room},
            "sender": params["sender"],
            "thread_id": params["thread_id"],
            "turn_id": params["turn_id"],
        })
    );
    // A channel mention is not a direct message: no peer message.
    assert!(store
        .list_peer_messages_for_agent(FONSO, &whole_inbox(), "all")
        .unwrap()
        .is_empty());
    let replay = rig.call(gateway, OP, &params).await.unwrap();
    assert_eq!(replay, json!({"item_id": item_id, "duplicate": true}));
}

#[tokio::test]
async fn a_direct_message_is_a_peer_message_from_an_external_sender() {
    let (mut rig, gateway, store) = rig().await;
    let params = sample("direct_wake");
    let accepted = rig.call(gateway, OP, &params).await.unwrap();
    let item_id = accepted["item_id"].as_str().unwrap().to_owned();
    let messages = store
        .list_peer_messages_for_agent(FONSO, &whole_inbox(), "all")
        .unwrap();
    assert_eq!(messages.len(), 1, "{messages:?}");
    let message = &messages[0];
    assert!(message.id.starts_with("pm_"), "{}", message.id);
    assert_eq!(message.body, "Can you check the build?");
    // Named as the linked person on Slack, outside the fleet.
    assert!(
        message.from_name.contains("01KYACCOUNTALICE0000000000")
            && message.from_name.contains("slack"),
        "{}",
        message.from_name
    );
    assert!(message.delivered_at.is_some() && message.read_at.is_none());
    assert!(!message.one_way);
    let external = store.external_direct_message(&message.id).unwrap().unwrap();
    assert_eq!(external.agent_id, FONSO);
    assert_eq!(external.room_ref, params["room"]["ref"]);
    assert_eq!(external.message_ref.as_deref(), params["message"].as_str());
    assert_eq!(external.gateway, GATEWAY);
    assert_eq!(external.platform, "slack");
    let text = rendered(&store, &item_id);
    // The wake names the call that answers it and the conversation read.
    assert!(
        text.contains(&format!("peer_send(reply_to_pmid=\"{}\"", message.id))
            && text.contains(&format!(
                "peer_inbox(action=\"conversation\", pmid=\"{}\")",
                message.id
            )),
        "{text}"
    );
    // Idempotency stays keyed by turn id: a replay adds no second message.
    let replay = rig.call(gateway, OP, &params).await.unwrap();
    assert_eq!(replay, json!({"item_id": item_id, "duplicate": true}));
    assert_eq!(
        store
            .list_peer_messages_for_agent(FONSO, &whole_inbox(), "all")
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn external_refs_come_together_and_name_their_room() {
    let (mut rig, gateway, _store) = rig().await;
    let base = sample("channel_wake");
    let cases: Vec<(&str, Box<dyn Fn(&mut Value)>)> = vec![
        (
            "message",
            Box::new(|p| drop(p.as_object_mut().unwrap().remove("message"))),
        ),
        (
            "room",
            Box::new(|p| drop(p.as_object_mut().unwrap().remove("room"))),
        ),
        (
            "room.kind",
            Box::new(|p| p["room"]["kind"] = json!("group")),
        ),
        (
            "room.ref",
            Box::new(|p| p["room"]["ref"] = json!("C0GENERAL")),
        ),
        ("room.extra", Box::new(|p| p["room"]["extra"] = json!(1))),
        (
            "message",
            Box::new(|p| {
                p["message"] = json!("ext:wernicke:sampleroomaaaaaaaaaaaaaaab.1797000500.000800")
            }),
        ),
    ];
    for (index, (field, change)) in cases.into_iter().enumerate() {
        let mut params = base.clone();
        params["turn_id"] = json!(format!("turn_invalid_{index}"));
        change(&mut params);
        refusal(
            rig.call(gateway, OP, &params).await,
            "request_invalid",
            json!({"field": field}),
        );
    }
}

#[tokio::test]
async fn a_delivery_without_refs_keeps_the_chat_message_path() {
    let (mut rig, gateway, store) = rig().await;
    let mut params = sample("channel_wake");
    let fields = params.as_object_mut().unwrap();
    fields.remove("room");
    fields.remove("message");
    // Without refs, a place must carry its id, as before.
    let missing = rig.call(gateway, OP, &params).await;
    refusal(missing, "request_invalid", json!({"field": "place.id"}));
    params["place"]["id"] = json!("C0GENERAL");
    let accepted = rig.call(gateway, OP, &params).await.unwrap();
    let text = rendered(&store, accepted["item_id"].as_str().unwrap());
    assert!(
        text.contains(r#"chat_reply(intent_id="01M9JS74S09S74JV3GKQJN6AFS", text=…)"#),
        "{text}"
    );
    let item = store
        .inbox_get(accepted["item_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert!(item.source.get("room").is_none() && item.source.get("message").is_none());
}
