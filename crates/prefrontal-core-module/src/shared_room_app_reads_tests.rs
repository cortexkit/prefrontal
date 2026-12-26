use super::*;
use crate::desktop_operator_vectors::{bind as bind_desktop, exchange};
use prefrontal_base::bus::room_hub::{
    publish_room_head, receive_room_delivery, HubPublishAck, HubSubjectHead, RoomHubCodec,
    RoomHubPublish,
};
use prefrontal_core::rooms::{
    CreateRoomInput, RoomEventRecord, RoomIdentity, RoomKind, RoomPostInput, RoomStore,
};
use prefrontal_core_store::room_hub::{
    HubIntake, HubRoomDelivery, HubRoomPayload, RoomPostAdmission,
};
use prefrontal_core_store::{operator_identity, AlfonsoCoreStore, OperatorRoomCaller};
use std::sync::Mutex;

use prefrontal_core_module::scratch_seal::ScratchSeal;

mod hub_state_vectors {
    include!("room_hub_state_vectors_tests.rs");
}

mod post_computers {
    include!("room_post_computer_tests.rs");
}

const ROOM: &str = "rm_shared_release";
const AT: i64 = 1_800_000_000_000;

#[derive(Default)]
struct Hub(Mutex<Vec<(String, HubRoomDelivery)>>);

#[async_trait::async_trait]
impl RoomHubPublish for Hub {
    async fn subject_head(
        &self,
        subject: &str,
        first: bool,
    ) -> Result<Option<HubSubjectHead>, String> {
        let frames = self.0.lock().unwrap();
        let mut on_subject = frames.iter().filter(|(_, frame)| frame.subject == subject);
        Ok((if first {
            on_subject.next()
        } else {
            on_subject.next_back()
        })
        .map(|(id, frame)| HubSubjectHead {
            stream_seq: frame.stream_seq,
            message_id: Some(id.clone()),
        }))
    }

    async fn publish(
        &self,
        subject: &str,
        id: &str,
        prev: u64,
        wire: Vec<u8>,
    ) -> Result<HubPublishAck, String> {
        let (clear, _) = ScratchSeal
            .inspect(&wire)
            .expect("publisher sealed a valid envelope");
        assert_eq!(clear.prev, prev);
        let mut frames = self.0.lock().unwrap();
        let last = frames
            .iter()
            .rev()
            .find(|(_, frame)| frame.subject == subject);
        if prev != last.map_or(0, |(_, frame)| frame.stream_seq) {
            return Ok(HubPublishAck::Conflict);
        }
        let stream_seq = frames.len() as u64 + 1;
        frames.push((
            id.into(),
            HubRoomDelivery {
                stream_seq,
                subject: subject.into(),
                wire,
            },
        ));
        Ok(HubPublishAck::Stored(stream_seq))
    }
}

impl Hub {
    async fn send(&self, store: &AlfonsoCoreStore) {
        assert!(
            publish_room_head(store, self, &ScratchSeal, &RoomHubCodec::default(), AT)
                .await
                .unwrap()
        );
    }

    async fn catch_up(&self, store: &AlfonsoCoreStore) -> Vec<HubIntake> {
        let after = store.hub_room_checkpoint().unwrap();
        let deliveries: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|(_, frame)| HubRoomDelivery {
                stream_seq: frame.stream_seq,
                subject: frame.subject.clone(),
                wire: frame.wire.clone(),
            })
            .filter(|frame| frame.stream_seq > after)
            .collect();
        let mut results = Vec::new();
        for delivery in &deliveries {
            results.push(
                receive_room_delivery(store, &ScratchSeal, &RoomHubCodec::default(), delivery, AT)
                    .await
                    .unwrap(),
            );
        }
        results
    }
}

fn post_from(store: &AlfonsoCoreStore, author: &RoomIdentity, text: &str, now: i64) -> String {
    let post = store
        .admit_room_post(
            ROOM,
            author,
            &RoomPostInput {
                text: text.into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: Some(now),
            },
            false,
            None,
            &[],
        )
        .unwrap();
    let RoomPostAdmission::Pending { event_id } = post else {
        panic!("expected pending post, got {post:?}")
    };
    event_id
}

fn result(sample: &Value) -> &Value {
    assert_eq!(sample["frame"], "response", "{sample}");
    &sample["reply"]["result"]
}

#[tokio::test]
async fn hub_seat_rekey_invalidates_open_room_watches() {
    remote_seat_watch_samples().await;
}

pub(crate) async fn remote_seat_watch_samples() -> [(&'static str, Value); 2] {
    use prefrontal_core::rooms::{
        InviteRoomInput, RoomInviteeInput, RoomMemberRole, PENDING_ROOM_SEAT_HARNESS,
    };
    use prefrontal_core_store::{entorhinal_residence::EntorhinalResidence, OperatorRoomMutationAction};

    const ROOM: &str = "rm_remote_seat_watch";
    const AGENT: &str = "agent_aaaaaaaa";
    const HOLDER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let (mut a, mut b) = (Rig::new().await, Rig::new().await);
    let _clock = prefrontal_core_store::InjectedClock::set(AT);
    let (a_state, b_state) = (a.state(), b.state());
    let (a_store, b_store) = (&a_state.store, &b_state.store);
    a_store.adopt_daemon_machine_id("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", AT).unwrap();
    b_store.adopt_daemon_machine_id(HOLDER, AT).unwrap();
    a_store.set_room_hub_unavailable(None);
    b_store.register_inbox_test_head(AGENT, "opencode", "ses_on_holder").unwrap();
    b_store.record_entorhinal_residence(&EntorhinalResidence {
        agent_id: AGENT.into(), status: "held_here".into(), holder: Some(HOLDER.into()),
        holder_box: Some(HOLDER.into()), holder_name: None, epoch: 1, observed_at_ms: AT,
    }).unwrap();

    let operator = OperatorRoomCaller {
        device: RoomIdentity::new("ck-app", "watch-test-desktop"),
        display_name: "User".into(),
    };
    let mut create = CreateRoomInput::meeting("Seat watch", vec![]);
    create.room_id = Some(ROOM.into());
    create.mode = RoomKind::Channel;
    let hub = Hub::default();
    a_store.mutate_operator_room(OperatorRoomMutationAction::Create(&create), None, &operator).unwrap();
    hub.send(a_store).await;
    assert_eq!(hub.catch_up(a_store).await, [HubIntake::Applied]);
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Applied]);
    let pending = RoomIdentity::new(PENDING_ROOM_SEAT_HARNESS, AGENT);
    let invite = InviteRoomInput {
        invitee: RoomInviteeInput {
            identity: pending.clone(), agent_id: Some(AGENT.into()), display_name: Some("Scout".into()),
            role: RoomMemberRole::Member, last_route: None,
        },
        request_id: None, now: None,
    };
    a_store.mutate_operator_room(OperatorRoomMutationAction::Invite(ROOM, &invite), None, &operator).unwrap();
    hub.send(a_store).await;
    assert_eq!(hub.catch_up(a_store).await, [HubIntake::Applied]);
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Applied]);
    for store in [a_store, b_store] {
        let snapshot = store.get_room(ROOM).unwrap().unwrap();
        assert_eq!(snapshot.head_seq, 3);
        assert!(snapshot.members.iter().any(|member| member.identity == pending));
    }

    let a_desktop = bind_desktop(&mut a.module, 91, Principal::Direct).await;
    let b_phone = b.phone(92).await;
    let list = a.send(a_desktop, "rooms.watch_for_user", json!({})).await;
    let initial_list = a.next(a_desktop, list).await.notice();
    assert_eq!(initial_list["kind"], "resync");
    let params = json!({"roomId":ROOM, "sinceSeq":3});
    let a_posts = a.send(a_desktop, "rooms.posts_watch", params.clone()).await;
    let b_full = json!({"roomId":ROOM,"sinceSeq":0});
    let b_posts = b.send(b_phone, "rooms.posts_watch", b_full.clone()).await;
    let a_initial = a.next(a_desktop, a_posts).await.notice();
    assert_eq!(a_initial["kind"], "changes");
    assert_eq!(a_initial["events"], json!([]));
    assert_eq!(a_initial["servedSeq"], 3);
    let b_initial = b.next(b_phone, b_posts).await.notice();
    assert_eq!(b_initial["kind"], "changes");
    assert_eq!(b_initial["servedSeq"], 3);
    let before = b.read(b_phone, "rooms.read_for_user", b_full.clone()).await.unwrap();
    assert_eq!(b_initial["events"], before["events"]);
    assert_eq!(b_initial["events"][1]["body"]["target"]["agentId"], AGENT);
    assert_eq!(b_initial["events"][2]["author"]["agentId"], AGENT);
    let member = before["snapshot"]["members"].as_array().unwrap().iter()
        .find(|member| member["agentId"] == AGENT).unwrap();
    assert_eq!(b_initial["events"][1]["targetLabel"], member["displayName"]);
    assert_eq!(b_initial["events"][2]["authorLabel"], member["displayName"]);
    assert_eq!(member["rsvp"], "accepted");
    assert!(before["snapshot"]["enteredMembers"].as_array().unwrap().contains(&member["identity"]));

    hub.send(b_store).await;
    assert_eq!(hub.catch_up(a_store).await, [HubIntake::Applied]);
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Applied]);
    let mut list_notice = a.next_within(a_desktop, list, Duration::from_secs(5)).await
        .expect("a Seat's member row change must wake the room list").notice();
    assert_eq!(list_notice["kind"], "changes");
    assert_eq!(list_notice["changed"], json!([]));
    assert_eq!(list_notice["removed"], json!([]));
    assert_eq!(list_notice["ids"], json!([ROOM]));
    assert!(cursor_seq(&list_notice) > cursor_seq(&initial_list));
    list_notice["cursor"]["incarnation"] = json!("<incarnation>");
    list_notice["cursor"]["seq"] = json!(2);

    let expected = json!({"kind":"resync","servedSeq":3});
    let mut notices = Vec::new();
    for (rig, route, corr) in [(&mut a, a_desktop, a_posts), (&mut b, b_phone, b_posts)] {
        let notice = rig.next_within(route, corr, Duration::from_secs(5)).await
            .expect("the holder and mirror must both signal the re-key without a new event").notice();
        assert_eq!(notice, expected);
        notices.push(notice);
        let read = rig.read(route, "rooms.read_for_user", params.clone()).await.unwrap();
        assert_eq!(read["snapshot"]["headSeq"], 3);
        assert_eq!(read["events"], json!([]));
        let real = json!({"harness":"opencode", "sessionId":"ses_on_holder"});
        let joined = read["snapshot"]["enteredMembers"].as_array().unwrap();
        assert!(joined.contains(&real));
        let member = read["snapshot"]["members"].as_array().unwrap().iter()
            .find(|member| member["agentId"] == AGENT).unwrap();
        assert_eq!(member["identity"], real);
    }
    let after = b.read(b_phone, "rooms.read_for_user", b_full).await.unwrap();
    assert_eq!(after["events"], b_initial["events"], "old events in the watch must stay equal to a fresh read");
    a.module.shutdown().await;
    b.module.shutdown().await;
    [
        ("remote-seat-list-watch.json", json!({"request":{"method":"rooms.watch_for_user","params":{}},"notice":list_notice})),
        ("remote-seat-posts-watch.json", json!({"request":{"method":"rooms.posts_watch","params":params},"notice":notices.remove(0)})),
    ]
}

#[tokio::test]
async fn room_list_watch_delivers_pending_creates_before_there_is_a_row() {
    pending_create_watch_samples().await;
}

#[tokio::test]
async fn local_room_post_receipt_matches_read_and_posts_watch() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    crate::room_hub_test_support::attach(&state.store);
    let phone = rig.phone(1).await;
    let created = rig.read(phone, "rooms.create", json!({"title":"Local room"})).await.unwrap();
    assert_eq!(created["state"], "sending");
    let id = created["roomId"].as_str().unwrap();
    crate::room_hub_test_support::make_local_fixture(&state.store, &rig.root.join("store.sqlite"), id);
    let watch = rig.send(phone, "rooms.posts_watch", json!({"roomId":id})).await;
    let first = rig.next(phone, watch).await.notice();
    assert_eq!(first["events"][0]["eventId"], created["eventId"]);

    let posted = rig.read(phone, "rooms.post", json!({"roomId":id,"text":"Local post","sendId":"watch-post"})).await.unwrap();
    assert_eq!(posted["state"], "committed");
    let noticed = rig.next(phone, watch).await.notice();
    let event = &noticed["events"][0];
    assert_eq!(event["kind"], "post");
    assert_eq!(event["eventId"], posted["eventId"]);
    let read = rig.read(phone, "rooms.read_for_user", json!({"roomId":id,"sinceSeq":first["servedSeq"]})).await.unwrap();
    assert_eq!(read["events"], noticed["events"]);
    rig.module.shutdown().await;
}

pub(crate) async fn pending_create_watch_samples() -> (
    [(&'static str, Value); 3],
    [(String, &'static str); 4],
) {
    use crate::room_hub_test_support::{attach, duplicate_create_chair, echo_at_with};

    let mut rig = Rig::new().await;
    let state = rig.state();
    let db_path = rig.root.join("store.sqlite");
    attach(&state.store);
    let clock = prefrontal_core_store::InjectedClock::set(AT);
    let phone = rig.phone(1).await;
    let method = "rooms.watch_for_user";
    let params = json!({});
    let watch = rig.send(phone, method, params.clone()).await;
    let first = rig.next(phone, watch).await.notice();
    assert_eq!(first["kind"], "resync");
    assert!(first.get("pending").is_none());

    let host = RoomIdentity::new("opencode", "shared-room-host");
    let mut existing = CreateRoomInput::meeting("Existing shared room", vec![]);
    existing.room_id = Some(ROOM.into());
    existing.mode = RoomKind::Channel;
    existing.now = Some(AT);
    state.store.admit_room_create(&host, &existing).unwrap();
    let hub = Hub::default();
    hub.send(&state.store).await;
    assert_eq!(hub.catch_up(&state.store).await, [HubIntake::Applied]);
    let baseline = rig.next(phone, watch).await.notice();
    assert_eq!(baseline["kind"], "changes");
    assert_eq!(changed_ids(&baseline), [ROOM]);
    assert_eq!(baseline["ids"], json!([ROOM]));

    let title = "Pending room";
    let create = |send_id| json!({"title": title, "sendId": send_id});
    let assert_pending_only = |notice: &Value, previous: &Value| {
        assert_eq!(notice["kind"], "changes");
        for field in ["changed", "removed"] {
            assert_eq!(notice[field], json!([]), "{field}: {notice}");
        }
        assert_eq!(notice["ids"], baseline["ids"]);
        assert!(cursor_seq(notice) > cursor_seq(previous), "{notice}");
    };
    let rejected_create = rig
        .read(phone, "rooms.create", create("phone-create"))
        .await
        .unwrap();
    let sending = rig.next(phone, watch).await.notice();
    assert_pending_only(&sending, &baseline);
    assert_eq!(sending["pending"].as_array().unwrap().len(), 1);
    assert_eq!(sending["pending"][0]["eventId"], rejected_create["eventId"]);
    assert_eq!(sending["pending"][0]["roomId"], rejected_create["roomId"]);
    assert_eq!(sending["pending"][0]["sendId"], "phone-create");
    assert_eq!(sending["pending"][0]["state"], "sending");
    let listed = rig
        .read(phone, "rooms.list_for_user", json!({}))
        .await
        .unwrap();
    assert_eq!(listed["rooms"].as_array().unwrap().len(), 1);
    assert_eq!(listed["rooms"][0]["room"]["roomId"], ROOM);
    assert_eq!(listed["pending"], sending["pending"]);

    assert_eq!(
        echo_at_with(&state.store, &db_path, AT, duplicate_create_chair),
        HubIntake::Rejected
    );
    let rejected = rig.next(phone, watch).await.notice();
    assert_pending_only(&rejected, &sending);
    assert_eq!(rejected["pending"].as_array().unwrap().len(), 1);
    assert_eq!(rejected["pending"][0]["eventId"], rejected_create["eventId"]);
    assert_eq!(rejected["pending"][0]["roomId"], rejected_create["roomId"]);
    assert_eq!(rejected["pending"][0]["state"], "rejected");
    assert_eq!(rejected["pending"][0]["reason"], "already_exists");
    assert_eq!(rejected["pending"][0]["sendId"], "phone-create");

    // A fresh key for the same intent clears the old rejection at commit.
    clock.set_now(AT + 1_000);
    let committed_create = rig
        .read(phone, "rooms.create", create("phone-create-fresh"))
        .await
        .unwrap();
    assert_ne!(committed_create["roomId"], rejected_create["roomId"]);
    let fresh = rig.next(phone, watch).await.notice();
    assert_pending_only(&fresh, &rejected);
    let pending = fresh["pending"].as_array().unwrap();
    assert_eq!(pending.len(), 2);
    assert!(pending.contains(&rejected["pending"][0]));
    assert!(pending.iter().any(|entry| {
        entry["eventId"] == committed_create["eventId"] && entry["state"] == "sending"
    }));

    assert_eq!(
        echo_at_with(&state.store, &db_path, AT + 1_000, |_| {}),
        HubIntake::Applied
    );
    let committed = rig.next(phone, watch).await.notice();
    assert_eq!(committed["kind"], "changes");
    assert_eq!(
        changed_ids(&committed),
        [committed_create["roomId"].as_str().unwrap()]
    );
    let ids = committed["ids"].as_array().unwrap();
    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&json!(ROOM)));
    assert!(ids.contains(&committed_create["roomId"]));
    assert_eq!(committed["removed"], json!([]));
    assert!(committed.get("pending").is_none());
    rig.module.shutdown().await;

    let sample = |notice| json!({"request": {"method": method, "params": params}, "notice": notice});
    let marker = |value: &Value| value.as_str().unwrap().to_owned();
    (
        [
            ("watch-create-sending.json", sample(sending)),
            ("watch-create-rejected.json", sample(rejected)),
            ("watch-create-committed.json", sample(committed)),
        ],
        [
            (marker(&rejected_create["eventId"]), "<watch-create-event-id>"),
            (marker(&rejected_create["roomId"]), "<watch-rejected-room-id>"),
            (marker(&committed_create["roomId"]), "<watch-committed-room-id>"),
            (marker(&first["cursor"]["incarnation"]), "<incarnation>"),
        ],
    )
}

#[tokio::test]
async fn room_watches_drop_dismissed_rejections_without_new_events() {
    room_dismiss_rejected_samples(false).await;
}

#[test]
fn rooms_dismiss_rejected_manifest_advertises_one_mutation() {
    use subc_protocol::manifest::ManagementOperationKind;

    let operations = crate::served_operations();
    let mut matching = operations
        .iter()
        .filter(|op| op.name == "rooms.dismiss_rejected");
    assert_eq!(
        matching.next().unwrap().kind,
        ManagementOperationKind::Mutate
    );
    assert!(matching.next().is_none());
}

pub(crate) async fn room_dismiss_rejected_samples(on_desktop: bool) -> Vec<(&'static str, Value)> {
    use crate::room_hub_test_support::{
        attach, duplicate_create_chair, echo_at_with, reply_to_missing_message,
    };

    const DISMISS: &str = "rooms.dismiss_rejected";
    const POST: &str = "dismiss-post";
    const CREATE: &str = "dismiss-create";
    let clock = prefrontal_core_store::InjectedClock::set(AT);
    let mut writer = Rig::new().await;
    let state = writer.state();
    let store = &state.store;
    let db = writer.root.join("store.sqlite");
    attach(store);
    let mut observer = Rig::start(writer.handler.clone(), writer.root.clone()).await;
    let (write_route, watch_route, route_label) = if on_desktop {
        (
            bind_desktop(&mut writer.module, 1, Principal::Direct).await,
            observer.phone(2).await,
            json!({"principal":"direct","harness":"ck-desktop","session":"ckdesk-install","scope":null}),
        )
    } else {
        (
            writer.phone(1).await,
            bind_desktop(&mut observer.module, 2, Principal::Direct).await,
            json!({"principal":"reserved:callosum","harness":"fed-phone:00f1e2d3c4b5a697","session":"ckios-install","scope":null}),
        )
    };

    let host = RoomIdentity::new("opencode", "shared-room-host");
    let mut input = CreateRoomInput::meeting("Shared release planning", vec![]);
    input.room_id = Some(ROOM.into());
    input.mode = RoomKind::Channel;
    input.now = Some(AT);
    store.admit_room_create(&host, &input).unwrap();
    assert_eq!(echo_at_with(store, &db, AT, |_| {}), HubIntake::Applied);
    let first = json!({"roomId": ROOM, "text": "First post", "sendId": "first-post"});
    assert_eq!(
        writer.read(write_route, "rooms.post", first).await.unwrap()["state"],
        "sending"
    );
    assert_eq!(echo_at_with(store, &db, AT, |_| {}), HubIntake::Applied);
    let committed_post = json!({"roomId": ROOM, "sendId": "first-post"});
    assert_eq!(
        writer
            .read(write_route, DISMISS, committed_post)
            .await
            .unwrap(),
        json!({"dismissed": false})
    );

    let post = json!({"roomId": ROOM, "text": "Refused post", "sendId": POST});
    assert_eq!(
        writer
            .read(write_route, "rooms.post", post.clone())
            .await
            .unwrap()["state"],
        "sending"
    );
    let post_key = json!({"roomId": ROOM, "sendId": POST});
    assert_eq!(
        writer
            .read(write_route, DISMISS, post_key.clone())
            .await
            .unwrap(),
        json!({"dismissed": false})
    );
    assert_eq!(
        echo_at_with(store, &db, AT, reply_to_missing_message),
        HubIntake::Rejected
    );

    let create = json!({"title": "Refused create", "sendId": CREATE});
    let creating = writer
        .read(write_route, "rooms.create", create.clone())
        .await
        .unwrap();
    let create_room = creating["roomId"].as_str().unwrap();
    let pending_read = exchange(
        &mut writer.module,
        write_route,
        &route_label,
        "rooms.read_for_user",
        json!({"roomId": create_room, "sinceSeq": 0}),
    )
    .await;
    assert_eq!(pending_read["frame"], "error");
    assert_eq!(pending_read["reply"]["code"], "not_found", "{pending_read}");
    assert_eq!(
        echo_at_with(store, &db, AT, duplicate_create_chair),
        HubIntake::Rejected
    );

    let spoofed = writer.spoofed_phone(3).await;
    let mut forged = post_key.clone();
    forged["callerOperatorAuthenticated"] = json!(true);
    assert_eq!(
        writer.read(spoofed, DISMISS, forged).await.unwrap_err(),
        "operator_carrier_required"
    );
    for params in [
        json!([]),
        json!({"roomId":ROOM}),
        json!({"roomId":" ","sendId":POST}),
    ] {
        assert_eq!(
            writer.read(write_route, DISMISS, params).await.unwrap_err(),
            "invalid_params"
        );
    }
    let invalid = exchange(
        &mut writer.module,
        write_route,
        &route_label,
        DISMISS,
        json!({"roomId": ROOM, "sendId": 7}),
    )
    .await;
    assert_eq!(invalid["frame"], "error");
    assert_eq!(invalid["reply"]["code"], "invalid_params");

    let since = store.get_room(ROOM).unwrap().unwrap().head_seq;
    let page = json!({"roomId": ROOM, "sinceSeq": since});
    let posts = observer
        .send(watch_route, "rooms.posts_watch", page.clone())
        .await;
    let before_post = observer.next(watch_route, posts).await.notice();
    assert_eq!(before_post["pending"][0]["sendId"], POST);
    assert_eq!(before_post["pending"][0]["state"], "rejected");

    let dismissed_post = exchange(
        &mut writer.module,
        write_route,
        &route_label,
        DISMISS,
        post_key.clone(),
    )
    .await;
    assert_eq!(*result(&dismissed_post), json!({"dismissed": true}));
    let after_post = observer.next(watch_route, posts).await.notice();
    assert_eq!(after_post["kind"], "changes");
    assert_eq!(after_post["servedSeq"], since);
    assert_eq!(after_post["events"], json!([]));
    assert!(after_post.get("pending").is_none());
    let read = observer
        .read(watch_route, "rooms.read_for_user", page.clone())
        .await
        .unwrap();
    assert!(read.get("pending").is_none());
    let gone = exchange(
        &mut writer.module,
        write_route,
        &route_label,
        DISMISS,
        post_key,
    )
    .await;
    assert_eq!(*result(&gone), json!({"dismissed": false}));
    assert_eq!(
        writer.read(write_route, "rooms.post", post).await.unwrap()["state"],
        "rejected"
    );

    // The room list also wakes on post dismissals. Subscribe after the post
    // checks so the next list notice observes the create dismissal alone.
    let list = observer
        .send(watch_route, "rooms.watch_for_user", json!({}))
        .await;
    let before_create = observer.next(watch_route, list).await.notice();
    assert_eq!(before_create["pending"][0]["sendId"], CREATE);
    assert_eq!(before_create["pending"][0]["state"], "rejected");
    let create_key = json!({"roomId": create_room, "sendId": CREATE});
    let dismissed_create = exchange(
        &mut writer.module,
        write_route,
        &route_label,
        DISMISS,
        create_key,
    )
    .await;
    assert_eq!(*result(&dismissed_create), json!({"dismissed": true}));
    let after_create = observer.next(watch_route, list).await.notice();
    assert_eq!(after_create["kind"], "changes");
    assert_eq!(after_create["changed"], json!([]));
    assert_eq!(after_create["removed"], json!([]));
    assert_eq!(after_create["ids"], json!([ROOM]));
    assert!(cursor_seq(&after_create) > cursor_seq(&before_create));
    assert!(after_create.get("pending").is_none());
    let listed = exchange(
        &mut writer.module,
        write_route,
        &route_label,
        "rooms.list_for_user",
        json!({}),
    )
    .await;
    assert!(result(&listed).get("pending").is_none());
    let other_list = observer
        .read(watch_route, "rooms.list_for_user", json!({}))
        .await
        .unwrap();
    assert_eq!(&other_list, result(&listed));
    assert_eq!(
        writer
            .read(write_route, "rooms.create", create)
            .await
            .unwrap()["state"],
        "rejected"
    );
    assert!(store.hub_room_outbox_head(AT).unwrap().is_none());

    let stranger = RoomIdentity::new("opencode", "not-a-room-member");
    let rejected = store
        .admit_room_post(
            ROOM,
            &stranger,
            &RoomPostInput {
                text: "Another sender used the same key".into(),
                send_id: Some(POST.into()),
                reply_to_seq: None,
                lease_generation: None,
                now: Some(AT),
            },
            false,
            None,
            &[],
        )
        .unwrap();
    assert!(matches!(rejected, RoomPostAdmission::Pending { .. }));
    assert_eq!(echo_at_with(store, &db, AT, |_| {}), HubIntake::Rejected);
    assert_eq!(
        writer
            .read(write_route, DISMISS, json!({"roomId":ROOM,"sendId":POST}))
            .await
            .unwrap(),
        json!({"dismissed":false})
    );
    assert_eq!(
        store.room_pending_writes(ROOM, &stranger).unwrap()[0].state,
        prefrontal_core_store::room_hub::HubWriteState::Rejected
    );

    observer.module.shutdown().await;
    writer.module.shutdown().await;
    drop(clock);
    let sample = |value: Value| {
        if on_desktop {
            value
        } else if value["frame"] == "error" {
            json!({"request":value["request"], "error":value["reply"]})
        } else {
            json!({"request":value["request"], "reply":result(&value)})
        }
    };
    let notice = |method, params, notice| json!({"request":{"method": method, "params": params}, "notice": notice});
    let samples = vec![
        ("rooms-dismiss-rejected-post.json", sample(dismissed_post)),
        (
            "rooms-dismiss-rejected-create.json",
            sample(dismissed_create),
        ),
        ("rooms-dismiss-rejected-gone.json", sample(gone)),
        (
            "rooms-dismiss-rejected-invalid-params.json",
            sample(invalid),
        ),
        ("rooms-list-after-dismiss.json", sample(listed)),
        (
            "rooms-watch-after-dismiss.json",
            notice("rooms.watch_for_user", json!({}), after_create),
        ),
        (
            "rooms-posts-watch-after-dismiss.json",
            notice("rooms.posts_watch", page, after_post),
        ),
        ("rooms-read-create-pending.json", sample(pending_read)),
    ];
    let incarnation = before_create["cursor"]["incarnation"].as_str().unwrap();
    samples
        .into_iter()
        .map(|(name, value)| {
            let text = value
                .to_string()
                .replace(create_room, "<rejected-room-id>")
                .replace(incarnation, "<incarnation>");
            (name, serde_json::from_str(&text).unwrap())
        })
        .collect()
}

pub(crate) async fn shared_room_app_vectors() -> Vec<(&'static str, Value)> {
    let _clock = prefrontal_core_store::InjectedClock::set(AT + 4_000);
    let (mut a, mut b) = (Rig::new().await, Rig::new().await);
    let (a_state, b_state) = (a.state(), b.state());
    let (a_store, b_store) = (&a_state.store, &b_state.store);
    a_store
        .adopt_daemon_machine_id("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", AT)
        .unwrap();
    b_store
        .adopt_daemon_machine_id("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", AT)
        .unwrap();
    a_store.set_room_hub_unavailable(None);
    let a_desk = bind_desktop(&mut a.module, 91, Principal::Direct).await;
    let b_desk = bind_desktop(&mut b.module, 92, Principal::Direct).await;
    let phone = b.phone(93).await;
    let route = json!({"principal":"direct","harness":"ck-desktop","session":"ckdesk-install","scope":null});
    let host = RoomIdentity::new("opencode", "shared-room-host");
    let mut input = CreateRoomInput::meeting("Shared release planning", vec![]);
    input.room_id = Some(ROOM.into());
    input.mode = RoomKind::Channel;
    input.now = Some(AT);
    a_store.admit_room_create(&host, &input).unwrap();
    let hub = Hub::default();
    hub.send(a_store).await;
    assert_eq!(hub.catch_up(a_store).await, [HubIntake::Applied]);
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Applied]);
    let head = a_store.get_room(ROOM).unwrap().unwrap().head_seq;
    let page = json!({"roomId":ROOM,"sinceSeq":head});

    let post_params = json!({
        "roomId":ROOM,"sendId":"desk-offline","text":"From desktop while offline"
    });
    let post = exchange(
        &mut a.module,
        a_desk,
        &route,
        "rooms.post",
        post_params.clone(),
    )
    .await;
    let a_event = result(&post)["eventId"].as_str().unwrap();
    assert_eq!(
        *result(&post),
        json!({"roomId":ROOM,"eventId":a_event,"state":"sending"})
    );
    let offline = exchange(
        &mut a.module,
        a_desk,
        &route,
        "rooms.read_for_user",
        page.clone(),
    )
    .await;
    assert_eq!(result(&offline)["pending"][0]["eventId"], a_event);
    assert_eq!(result(&offline)["pending"][0]["sendId"], "desk-offline");
    assert_eq!(result(&offline)["pending"][0]["state"], "sending");
    assert_eq!(result(&offline)["snapshot"]["headSeq"], head);
    assert_eq!(result(&offline)["events"], json!([]));
    assert_eq!(result(&offline)["servedSeq"], 0);
    let remote = b
        .read(phone, "rooms.read_for_user", page.clone())
        .await
        .unwrap();
    assert!(remote.get("pending").is_none());

    let b_event = post_from(b_store, &host, "From B before A reconnects", AT + 3_000);
    let keyless = serde_json::to_value(b_store.room_pending_writes(ROOM, &host).unwrap()).unwrap();
    assert_eq!(keyless[0]["eventId"], b_event);
    assert!(keyless[0].get("sendId").is_none());
    hub.send(b_store).await;
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Applied]);
    let stranger = RoomIdentity::new("opencode", "not-a-room-member");
    post_from(
        b_store,
        &stranger,
        "@operator this post is inert",
        AT + 6_000,
    );
    hub.send(b_store).await;
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Rejected]);
    hub.send(a_store).await;
    assert_eq!(
        hub.catch_up(a_store).await,
        [HubIntake::Applied, HubIntake::Rejected, HubIntake::Applied]
    );
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Applied]);

    let committed_a = exchange(
        &mut a.module,
        a_desk,
        &route,
        "rooms.read_for_user",
        page.clone(),
    )
    .await;
    let committed_b = exchange(
        &mut b.module,
        b_desk,
        &route,
        "rooms.read_for_user",
        page.clone(),
    )
    .await;
    let committed_phone = b.read(phone, "rooms.read_for_user", page).await.unwrap();
    let a_events = &result(&committed_a)["events"];
    assert_eq!(a_events, &result(&committed_b)["events"]);
    assert_eq!(a_events, &committed_phone["events"]);
    let legacy_events: Vec<RoomEventRecord> = serde_json::from_value(a_events.clone()).unwrap();
    assert_eq!(legacy_events.len(), 2);
    let ordered: Vec<_> = a_events
        .as_array()
        .unwrap()
        .iter()
        .map(|event| {
            (
                event["seq"].as_i64().unwrap(),
                event["eventId"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(ordered, [(head + 1, b_event.as_str()), (head + 3, a_event)]);
    let resend = exchange(
        &mut a.module,
        a_desk,
        &route,
        "rooms.post",
        post_params,
    )
    .await;
    assert_eq!(
        *result(&resend),
        json!({"roomId":ROOM,"eventId":a_events[1]["eventId"],"state":"committed"})
    );
    assert_eq!(result(&resend)["eventId"], result(&offline)["pending"][0]["eventId"]);
    let a_head = head + 3;
    for read in [result(&committed_a), result(&committed_b)] {
        assert!(read.get("pending").is_none());
        assert_eq!(read["servedSeq"], a_head);
    }
    let after_gap = b
        .read(
            phone,
            "rooms.read_for_user",
            json!({"roomId":ROOM,"sinceSeq":head+1,"limit":1}),
        )
        .await
        .unwrap();
    assert_eq!(after_gap["events"], json!([a_events[1]]));
    assert_eq!(after_gap["servedSeq"], a_head);
    let no_reply_to_inert = b
        .read(
            phone,
            "rooms.post",
            json!({
                "roomId":ROOM,"text":"Reply to a hidden post", "replyToSeq":head+2,
            }),
        )
        .await;
    assert_eq!(no_reply_to_inert.unwrap_err(), "invalid_request");
    for store in [a_store, b_store] {
        let row = store
            .list_rooms_for_user(None)
            .unwrap()
            .into_iter()
            .find(|r| r.room.room_id == ROOM)
            .unwrap();
        assert_eq!((row.unread_count, row.mention_count), (1, 0));
        let member = store
            .list_rooms_for_member_kind(&host, None)
            .unwrap()
            .into_iter()
            .find(|r| r.room.room_id == ROOM)
            .unwrap();
        assert_eq!(
            member.unread_count, 1,
            "only the desktop's visible post is unread for the host"
        );
    }

    post_from(b_store, &host, "New on B, not yet visible on A", AT + 9_000);
    hub.send(b_store).await;
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Applied]);
    let watch = b.send(phone, "rooms.watch_for_user", json!({})).await;
    let before = b.next(phone, watch).await.notice();
    assert_eq!(before["kind"], "resync");
    let before_row = b
        .read(phone, "rooms.list_for_user", json!({}))
        .await
        .unwrap();
    assert_eq!(before_row["rooms"][0]["unreadCount"], 2);

    let mark = exchange(
        &mut a.module,
        a_desk,
        &route,
        "rooms.mark_read",
        json!({"roomId":ROOM,"throughSeq":99_999}),
    )
    .await;
    assert_eq!(
        *result(&mark),
        json!({"roomId":ROOM,"readSeq":a_head,"lastSeq":a_head,
        "unreadCount":0,"mentionCount":0,"moved":true})
    );
    let read_a = a.read(a_desk, "rooms.list", json!({})).await.unwrap();
    assert_eq!(read_a[0]["unreadCount"], 0);
    let queued = a_store.hub_room_outbox_head(AT).unwrap().unwrap();
    assert!(matches!(queued.record.payload, HubRoomPayload::Read { n, .. } if n == a_head));
    for through in [head + 1, a_head] {
        let stale = a
            .read(
                a_desk,
                "rooms.mark_read",
                json!({"roomId":ROOM,"throughSeq":through}),
            )
            .await
            .unwrap();
        assert_eq!(stale["moved"], false);
        assert_eq!(stale["readSeq"], a_head);
    }
    hub.send(a_store).await;
    assert!(
        a_store.hub_room_outbox_head(AT).unwrap().is_none(),
        "stale and repeat marks must not publish"
    );
    assert_eq!(
        hub.catch_up(a_store).await,
        [HubIntake::Applied, HubIntake::Applied]
    );
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Applied]);
    let after = b.next(phone, watch).await.notice();
    assert_eq!(after["kind"], "changes");
    assert_eq!(changed_ids(&after), [ROOM]);
    assert_eq!(after["changed"][0]["row"]["unreadCount"], 1);
    assert_eq!(after["changed"][0]["row"]["headSeq"], a_head + 1);
    let read_a = a.read(a_desk, "rooms.list", json!({})).await.unwrap();
    assert_eq!(
        read_a[0]["unreadCount"], 1,
        "the concurrent post is still unread after A's echo"
    );
    vector(WatchOp::RoomList, "shared-room-after-mark-read", &after);

    // The room's checks refuse a post on arrival. The rejection is local to the
    // sending store, not to one device.
    let cursor = json!({"roomId": ROOM, "sinceSeq": a_head + 1});
    let posts_watch = b.send(phone, "rooms.posts_watch", cursor.clone()).await;
    let rejected = b_store
        .admit_room_post(
            ROOM,
            &operator_identity(),
            &RoomPostInput {
                text: "Refused operator post".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some("refused-post".into()),
                now: a_events[1]["createdAt"].as_i64(),
            },
            false,
            Some(&OperatorRoomCaller {
                display_name: "User".into(),
                device: RoomIdentity::new("ck-app", "phone"),
            }),
            &[],
        )
        .unwrap();
    let RoomPostAdmission::Pending { event_id } = rejected else {
        panic!("expected to queue the operator post")
    };
    let sending_notice = b.next(phone, posts_watch).await.notice();
    assert_eq!(sending_notice["pending"][0]["state"], "sending");
    assert_eq!(sending_notice["events"], json!([]));
    // Admission checks the message a post replies to, so name a missing one in
    // the record that is already on its way.
    raw_sql(
        &b,
        "UPDATE bus_outbox SET payload_json=json_set(payload_json,'$.payload.input.replyToSeq',999)
         WHERE family='hub_room' AND published_at IS NULL",
    );
    hub.send(b_store).await;
    assert_eq!(hub.catch_up(a_store).await, [HubIntake::Rejected]);
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Rejected]);
    b.read(phone, "rooms.list_for_user", json!({}))
        .await
        .unwrap();
    let rejected_notice = b.next(phone, posts_watch).await.notice();
    assert_eq!(rejected_notice["pending"][0]["reason"], "invalid_request");
    let other_store = a
        .read(a_desk, "rooms.read_for_user", cursor.clone())
        .await
        .unwrap();
    assert!(other_store.get("pending").is_none());
    let author = b
        .read(phone, "rooms.read_for_user", cursor.clone())
        .await
        .unwrap();
    assert_eq!(author["pending"][0]["state"], "rejected");
    assert_eq!(author["pending"][0]["kind"], "post");
    assert_eq!(author["pending"][0]["reason"], "invalid_request");
    assert_eq!(author["pending"][0]["eventId"], event_id);
    assert_eq!(author["pending"][0]["sendId"], "refused-post");
    assert_eq!(author["events"], json!([]));
    let after_read = exchange(&mut b.module, b_desk, &route, "rooms.read_for_user", cursor.clone()).await;
    assert_eq!(result(&after_read)["pending"], author["pending"]);
    assert_eq!(rejected_notice["pending"], author["pending"]);
    let retry = json!({"roomId":ROOM,"sendId":"refused-post","text":"Refused operator post"});
    let same_key = b.read(phone, "rooms.post", retry.clone()).await.unwrap();
    assert_eq!(same_key["state"], "rejected");
    assert_eq!(same_key["reason"], "invalid_request");
    assert_eq!(same_key["eventId"], event_id);
    let mut fresh = retry;
    fresh["sendId"] = json!("fresh-post");
    _clock.set_now(AT + 16_000);
    assert_eq!(b.read(phone, "rooms.post", fresh).await.unwrap()["state"], "sending");
    let queued_retry = b.next(phone, posts_watch).await.notice();
    assert_eq!(queued_retry["pending"].as_array().unwrap().len(), 2);
    hub.send(b_store).await;
    assert_eq!(hub.catch_up(b_store).await, [HubIntake::Applied]);
    let committed_retry = b.next(phone, posts_watch).await.notice();
    assert!(committed_retry.get("pending").is_none());
    assert_eq!(committed_retry["events"].as_array().unwrap().len(), 1);
    assert!(b.read(phone, "rooms.read_for_user", cursor.clone()).await.unwrap().get("pending").is_none());

    let gap = HubRoomDelivery {
        stream_seq: b_store.hub_room_checkpoint().unwrap() + 1,
        subject: prefrontal_core_store::room_hub::hub_room_subject(ROOM).unwrap(),
        wire: vec![],
    };
    assert_eq!(b_store.hub_room_intake(&gap, &prefrontal_core_store::room_hub::HubRoomOpen::OpenFailed { room_id: ROOM.into() }, AT).unwrap(), HubIntake::Gapped);
    loop {
        let fault = b.next(phone, watch).await.notice();
        if fault["changed"][0]["row"]["hubFault"] == "gapped" {
            assert_eq!(fault["removed"], json!([]));
            assert_eq!(fault["changed"][0]["row"]["canPost"], false);
            break;
        }
    }
    a.module.shutdown().await;
    b.module.shutdown().await;
    vec![
        ("rooms-post-shared-sending.json", post),
        ("rooms-post-shared-resend-committed.json", resend),
        ("rooms-read-shared-offline.json", offline),
        ("rooms-read-shared-committed-a.json", committed_a),
        ("rooms-read-shared-committed-b.json", committed_b),
        ("rooms-mark-shared-read-offline.json", mark),
        ("rooms-read-rejected-post.json", after_read),
        ("rooms-posts-watch-pending.json", json!({"method":"rooms.posts_watch", "params":cursor, "notice":rejected_notice})),
    ]
}
