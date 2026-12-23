use super::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const LOCAL: &str = "rm_local_hub_state";
const LIST: &str = "rooms.list_for_user";
const READ: &str = "rooms.read_for_user";
const LIST_WATCH: &str = "rooms.watch_for_user";
const POSTS_WATCH: &str = "rooms.posts_watch";

fn sending<'a>(value: &'a Value, waiting: Option<&str>) -> &'a Value {
    let pending = value["pending"].as_array().unwrap();
    assert_eq!(pending.len(), 1, "{value}");
    let entry = &pending[0];
    assert_eq!(entry["state"], "sending");
    assert_eq!(entry.get("waiting").and_then(Value::as_str), waiting);
    if waiting.is_none() {
        assert!(entry.get("waiting").is_none(), "{entry}");
    }
    entry
}

fn assert_hub(value: &Value, state: Option<&str>) {
    assert_eq!(
        value.get("hub").cloned(),
        state.map(|state| json!({"state":state})),
        "{value}"
    );
}

#[tokio::test]
async fn room_hub_state_vectors_match_real_replies() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    let _clock = prefrontal_core_store::InjectedClock::set(AT);
    let phone = rig.phone(1).await;
    let desktop = bind_desktop(&mut rig.module, 2, Principal::Direct).await;
    let host = RoomIdentity::new("opencode", "hub-state-host");
    let mut seed = CreateRoomInput::meeting("Release check", vec![]);
    seed.room_id = Some(LOCAL.into());
    seed.mode = RoomKind::Channel;
    seed.now = Some(AT);
    store.create_room_with_events(&host, &seed).unwrap();

    crate::room_hub_test_support::attach(store);
    seed.room_id = Some(ROOM.into());
    store.admit_room_create(&host, &seed).unwrap();
    let hub = Hub::default();
    hub.send(store).await;
    assert_eq!(hub.catch_up(store).await, [HubIntake::Applied]);

    let pending_create = rig
        .read(
            desktop,
            "rooms.create",
            json!({
                "title":"Hub move plan", "sendId":"hub-state-create"
            }),
        )
        .await
        .unwrap();
    let pending_post = rig
        .read(
            phone,
            "rooms.post",
            json!({
                "roomId":ROOM, "text":"Posting while the hub is away.", "sendId":"hub-state-post"
            }),
        )
        .await
        .unwrap();
    assert_eq!(pending_create["state"], "sending");
    assert_eq!(pending_post["state"], "sending");

    let room = json!({"roomId":ROOM,"sinceSeq":0});
    let local = json!({"roomId":LOCAL,"sinceSeq":0});
    let healthy = rig.read(desktop, READ, room.clone()).await.unwrap();
    let healthy_list = rig.read(desktop, LIST, json!({})).await.unwrap();
    assert_hub(&healthy, None);
    assert_hub(&healthy_list, None);
    sending(&healthy, None);
    sending(&healthy_list, None);

    let list_watch = rig.send(phone, LIST_WATCH, json!({})).await;
    let first_list = rig.next(phone, list_watch).await.notice();
    assert_eq!(first_list["kind"], "resync");
    let mut last_cursor = cursor_seq(&first_list);
    let posts_watch = rig.send(phone, POSTS_WATCH, room.clone()).await;
    let first_posts = rig.next(phone, posts_watch).await.notice();
    assert!(!first_posts["events"].as_array().unwrap().is_empty());
    sending(&first_posts, None);
    let local_watch = rig.send(phone, POSTS_WATCH, local.clone()).await;
    let first_local = rig.next(phone, local_watch).await.notice();
    assert_hub(&first_local, None);

    let reply = |method, params, body| json!({"request":{"method":method,"params":params},"reply":{"result":body}});
    let notice =
        |method, params, body| json!({"request":{"method":method,"params":params},"notice":body});
    let mut samples = BTreeMap::new();
    samples.insert(
        "healthy-read.json".into(),
        reply(READ, room.clone(), healthy.clone()),
    );
    for (index, word) in ["not_set_up", "unreachable", "moving"]
        .into_iter()
        .enumerate()
    {
        // Only link state changes here: no write to a room, pending row or request receipt.
        store.set_room_hub_unavailable(Some(word.into()));
        let page = rig.read(desktop, LIST, json!({})).await.unwrap();
        let read = rig.read(desktop, READ, room.clone()).await.unwrap();
        let mut list_notice = rig.next(phone, list_watch).await.notice();
        let posts_notice = rig.next(phone, posts_watch).await.notice();
        for value in [&page, &read, &list_notice, &posts_notice] {
            assert_hub(value, Some(word));
            sending(value, Some(word));
        }
        assert_eq!(page["pending"], list_notice["pending"]);
        assert_eq!(read["pending"], posts_notice["pending"]);
        assert_eq!(list_notice["kind"], "changes");
        assert_eq!(list_notice["changed"], json!([]));
        assert_eq!(list_notice["removed"], json!([]));
        assert_eq!(posts_notice["events"], json!([]));
        assert_eq!(posts_notice["servedSeq"], first_posts["servedSeq"]);
        let next_cursor = cursor_seq(&list_notice);
        assert!(next_cursor > last_cursor, "{list_notice}");
        last_cursor = next_cursor;
        list_notice["cursor"]["seq"] = json!(index + 1);

        assert_hub(&rig.read(desktop, READ, local.clone()).await.unwrap(), None);
        samples.insert(
            format!("{word}-pending-create.json"),
            sending(&page, Some(word)).clone(),
        );
        samples.insert(
            format!("{word}-pending-post.json"),
            sending(&read, Some(word)).clone(),
        );
        samples.insert(format!("{word}-list.json"), reply(LIST, json!({}), page));
        samples.insert(format!("{word}-read.json"), reply(READ, room.clone(), read));
        samples.insert(
            format!("{word}-list-watch.json"),
            notice(LIST_WATCH, json!({}), list_notice),
        );
        samples.insert(
            format!("{word}-read-watch.json"),
            notice(POSTS_WATCH, room.clone(), posts_notice),
        );
    }

    store.set_room_hub_unavailable(None);
    let list_notice = rig.next(phone, list_watch).await.notice();
    let posts_notice = rig.next(phone, posts_watch).await.notice();
    for value in [&list_notice, &posts_notice] {
        assert_hub(value, None);
        sending(value, None);
    }
    assert_eq!(
        rig.read(desktop, READ, room.clone()).await.unwrap(),
        healthy
    );
    assert_eq!(
        rig.read(desktop, LIST, json!({})).await.unwrap(),
        healthy_list
    );
    rig.quiet(phone, local_watch, Duration::from_millis(100))
        .await;

    let mut unknown = reply(READ, room, healthy);
    unknown["fixture"] = json!("handler-independent");
    unknown["reply"]["result"]["hub"] = json!({"state":"fictional"});
    unknown["reply"]["result"]["pending"][0]["waiting"] = json!("fictional");
    samples.insert("unknown-state-fixture.json".into(), unknown);
    let replacements = [
        (&pending_create["roomId"], "<pending-room-id>"),
        (&pending_create["eventId"], "<pending-create-event-id>"),
        (&pending_post["eventId"], "<pending-post-event-id>"),
        (
            &first_posts["events"][0]["eventId"],
            "<hub-create-event-id>",
        ),
        (&first_list["cursor"]["incarnation"], "<incarnation>"),
    ];
    rig.module.shutdown().await;
    write_or_compare(samples, &replacements);
}

/// The app reads a shared room while the hub is unreachable, so the read
/// carries `hub: {state: unreachable}`. The hub comes back before the app's
/// posts watch makes its first read. The watch's first notice must have no
/// `hub`, clearing the outage the app's read showed.
#[tokio::test]
async fn posts_watch_reports_a_hub_recovery_between_read_and_subscribe() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    let _clock = prefrontal_core_store::InjectedClock::set(AT);
    let phone = rig.phone(1).await;
    let host = RoomIdentity::new("opencode", "hub-state-host");
    let mut seed = CreateRoomInput::meeting("Release check", vec![]);
    seed.room_id = Some(ROOM.into());
    seed.mode = RoomKind::Channel;
    seed.now = Some(AT);
    crate::room_hub_test_support::attach(store);
    store.admit_room_create(&host, &seed).unwrap();
    let hub = Hub::default();
    hub.send(store).await;
    assert_eq!(hub.catch_up(store).await, [HubIntake::Applied]);

    store.set_room_hub_unavailable(Some("unreachable".into()));
    let read = rig
        .read(phone, READ, json!({"roomId": ROOM, "sinceSeq": 0}))
        .await
        .unwrap();
    assert_hub(&read, Some("unreachable"));
    store.set_room_hub_unavailable(None);
    let params = json!({"roomId": ROOM, "sinceSeq": read["servedSeq"]});
    let now = rig.read(phone, READ, params.clone()).await.unwrap();
    assert_hub(&now, None);
    assert_eq!(now["events"], json!([]));

    let posts_watch = rig.send(phone, POSTS_WATCH, params).await;
    let notice = rig
        .next_within(phone, posts_watch, Duration::from_secs(3))
        .await
        .expect("the watch must clear the outage the app's read showed")
        .notice();
    assert_hub(&notice, None);
    rig.module.shutdown().await;
}

fn write_or_compare(samples: BTreeMap<String, Value>, replacements: &[(&Value, &str)]) {
    let root = std::env::var_os("ROOMS_HUB_VECTOR_OUTPUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/rooms-operator-hub-v1"));
    let update = std::env::var_os("UPDATE_ROOMS_HUB_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (file, sample) in samples {
        let mut text = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        for (id, label) in replacements {
            text = text.replace(
                id.as_str().unwrap_or_else(|| panic!("missing {label}")),
                label,
            );
        }
        let path = root.join(&file);
        if update {
            std::fs::write(&path, &text).unwrap();
        }
        assert_eq!(
            std::fs::read(&path).unwrap(),
            text.as_bytes(),
            "served sample drifted: {file}"
        );
        sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(text.as_bytes())));
    }
    let path = root.join("SHA256SUMS");
    if update {
        std::fs::write(&path, &sums).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), sums);
}
