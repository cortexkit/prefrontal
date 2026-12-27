//! Room mentions and the person's read position through the wire ops: what
//! `rooms.list_for_user` counts, what `rooms.mark_read` stores, and which posts
//! plan a `room_mention` push.
//!
//! Every room call goes through the same operator admission and dispatch the
//! phone and the desktop app use, so the tests exercise the served contract, not
//! a re-implementation of it.

use super::*;
use prefrontal_core::rooms::types::{CreateRoomInput, RoomKind, RoomSignalInput};
use prefrontal_core::rooms::RoomStore;
use prefrontal_core_store::{operator_identity, InjectedClock};
use serde_json::json;

const PHONE_HARNESS: &str = "ck-app";
const PHONE_SESSION: &str = "ckios-room-read";

// Public test keys, never production keys.
const SENDER_PK: &str = "7b4e909bbe7ffe44c465a220037d608ee35897d31ef972f07f74892cb0f73f13";
const PHONE_PK: &str = "0faa684ed28867b97f4a6a2dee5df8ce974e76b7018e3f22a1c4cf2678570f20";

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

struct MentionVault;
impl prefrontal_core_module::push_auth::SenderKeyVault for MentionVault {
    fn public_key<'a>(
        &'a self,
        _: &'a str,
    ) -> prefrontal_core_module::push_sender::PushFuture<
        'a,
        Result<cortexkit_claustrum_client::CredentialPublicKey, String>,
    > {
        Box::pin(async {
            Ok(cortexkit_claustrum_client::CredentialPublicKey {
                algorithm: cortexkit_claustrum_client::PublicKeyAlgorithm::X25519,
                key_id: "d19bf3f082782c87".into(),
                public_key_hex: SENDER_PK.into(),
            })
        })
    }
    fn seal<'a>(
        &'a self,
        request: cortexkit_claustrum_client::SealRequest<'a>,
    ) -> prefrontal_core_module::push_sender::PushFuture<
        'a,
        Result<
            cortexkit_claustrum_client::CredentialSeal,
            cortexkit_claustrum_client::CredentialResolverError,
        >,
    > {
        Box::pin(async move {
            let sealed = cortexkit_push_seal::seal_auth(
                &[0x11; 32],
                &unhex(SENDER_PK),
                request.recipient_public_key,
                request.plaintext,
            )
            .unwrap();
            Ok(cortexkit_claustrum_client::CredentialSeal {
                key_id: "d19bf3f082782c87".into(),
                enc: sealed[9..41].to_vec(),
                ciphertext: sealed[41..].to_vec(),
            })
        })
    }
}

struct MentionPhone;
impl prefrontal_core_module::callosum_consumer::PushTargetsLookup for MentionPhone {
    fn read(&self) -> prefrontal_core_module::callosum_consumer::PushTargetsLookupFuture<'_> {
        use prefrontal_core_module::callosum_consumer::*;
        Box::pin(async {
            Ok(vec![PushTarget {
                fingerprint: "mention-phone".into(),
                name: "Mention phone".into(),
                target_x25519_pubkey_hex: "11".repeat(32),
                push: PushDeviceReadResult::Ready {
                    push_seal_pubkey: PHONE_PK.into(),
                    routes: vec![PushDeviceRoute {
                        environment: PushRouteEnvironment::Sandbox,
                        platform_token: "mention-token".into(),
                    }],
                },
            }])
        })
    }
}

#[derive(Default)]
struct MentionCapture(
    std::sync::Mutex<Vec<prefrontal_core_module::push_sender::PushSubmission>>,
    tokio::sync::Notify,
);
impl prefrontal_core_module::push_sender::PushTransport for MentionCapture {
    fn submit<'a>(
        &'a self,
        submission: prefrontal_core_module::push_sender::PushSubmission,
    ) -> prefrontal_core_module::push_sender::PushFuture<'a, Value> {
        self.0.lock().unwrap().push(submission);
        self.1.notify_one();
        Box::pin(async { json!({"ok": true}) })
    }
}

fn save_person_name(state: &CoreState, name: &str) {
    let user = if name.trim().is_empty() {
        json!({})
    } else {
        json!({"name":name.trim()})
    };
    state
        .store
        .cache_user_profile("", &json!({"token":"fixture", "user":user}))
        .unwrap();
}

async fn fixture() -> (CoreHandler, RouteContext) {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        harness: PHONE_HARNESS.into(),
        session: PHONE_SESSION.into(),
        ..route
    };
    (handler, phone)
}

/// One room op as the person's phone sends it: the route gate stamps the
/// operator fields, and the request names no caller of its own.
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

fn open_channel(state: &CoreState, id: &str) {
    let mut input = CreateRoomInput::meeting("Release planning", vec![]);
    input.room_id = Some(id.into());
    input.mode = RoomKind::Channel;
    input.chair_display_name = Some("Host".into());
    input.now = Some(1_800_000_000_000);
    state
        .store
        .create_room_with_events(&RoomIdentity::new("opencode", "ses_room_host"), &input)
        .unwrap();
}

/// One host wire post. The store clock, not a caller-supplied timestamp or a
/// real sleep, spaces the posts past the channel's rate limit.
fn host_post_reply(
    state: &CoreState,
    clock: &InjectedClock,
    phone: &RouteContext,
    id: &str,
    text: &str,
    at: i64,
) -> Value {
    clock.set_now(at);
    dispatch_room(
        crate::operations::Op::RoomsPost,
        json!({"roomId": id, "harness": "opencode", "sessionId": "ses_room_host", "callerDirectory": phone.route_origin_path, "text": text, "sendId": format!("host-{at}")}),
        &state.store,
        Some(&phone.route_origin_path),
        None,
    )
    .unwrap()
    .value
}

fn host_post(
    state: &CoreState,
    clock: &InjectedClock,
    phone: &RouteContext,
    id: &str,
    text: &str,
    at: i64,
) -> i64 {
    host_post_reply(state, clock, phone, id, text, at)["events"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["seq"]
        .as_i64()
        .unwrap()
}

/// The person's row from `rooms.list_for_user`, their observer listing.
fn person_row(handler: &CoreHandler, phone: &RouteContext, id: &str) -> Value {
    let reply = match person_call(handler, phone, "rooms.list_for_user", json!({})) {
        Ok(reply) => reply,
        Err(error) => panic!("rooms.list_for_user refused: {error:?}"),
    };
    reply["rooms"]
        .as_array()
        .and_then(|rows| {
            rows.iter()
                .find(|row| row["room"]["roomId"] == json!(id))
                .cloned()
        })
        .unwrap_or_else(|| panic!("no list row for {id}, rows: {reply}"))
}

#[tokio::test]
async fn presence_delivery_is_on_the_committed_room_mention_record() {
    let (handler, phone) = fixture().await;
    let clock = InjectedClock::set(1_800_000_000_000);
    let state = handler.state().unwrap();
    state
        .store
        .cache_user_profile(
            "",
            &json!({"token":"fixture", "user":{"name":"Robin Example", "address_as":"robin-example"}}),
        )
        .unwrap();
    open_channel(&state, "rm_presence");
    state
        .store
        .set_presence_router(Arc::new(|kind, _| {
            assert_eq!(kind, "mention");
            "none".into()
        }))
        .unwrap();
    let reply = host_post_reply(
        &state,
        &clock,
        &phone,
        "rm_presence",
        "@robin-example please read",
        1_800_000_001_000,
    );
    let event = reply["events"].as_array().unwrap().last().unwrap();
    assert_eq!(event["deliver"], "none");
    let seq = event["seq"].as_i64().unwrap();
    let stored = state.store.room_event("rm_presence", seq).unwrap().unwrap();
    assert_eq!(stored.deliver.as_deref(), Some("none"));
}

#[tokio::test]
async fn person_rows_count_unread_and_named_mentions() {
    let (handler, phone) = fixture().await;
    let clock = InjectedClock::set(1_800_000_000_000);
    let state = handler.state().unwrap();
    let id = "rm_mention_counts";
    open_channel(&state, id);

    // The person's own post, through the operator wire op, seats them in the
    // channel. It is never unread and never a mention.
    let own = person_call(
        &handler,
        &phone,
        "rooms.post",
        json!({"roomId": id, "text": "I will read the notes @operator", "harness": "opencode", "session": "ses_room_host"}),
    )
    .unwrap();
    assert_eq!(own["state"], "committed", "{own}");
    let read = person_call(
        &handler,
        &phone,
        "rooms.read_for_user",
        json!({"roomId":id,"sinceSeq":0}),
    )
    .unwrap();
    let own_event = read["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["eventId"] == own["eventId"])
        .unwrap();
    assert_eq!(own_event["kind"], "post");
    assert_eq!(own_event["author"]["harness"], "ck-operator");
    assert_eq!(own_event["author"]["sessionId"], "operator");
    let own_seq = own_event["seq"].as_i64().unwrap();
    let row = person_row(&handler, &phone, id);
    assert_eq!(row["unreadCount"], 0, "{row}");
    assert_eq!(row["mentionCount"], 0, "{row}");
    let position = person_call(
        &handler,
        &phone,
        "rooms.mark_read",
        json!({"roomId": id, "throughSeq": 0}),
    )
    .unwrap();
    assert_eq!(
        position["readSeq"], own_seq,
        "sending advances the read position"
    );
    assert_eq!(position["moved"], false);

    let before_join = host_post(
        &state,
        &clock,
        &phone,
        id,
        "Kickoff notes, no decisions yet",
        1_800_000_000_000,
    );
    let named = host_post(
        &state,
        &clock,
        &phone,
        id,
        "Deploy window moved @operator, please confirm",
        1_800_000_002_000,
    );
    let broadcast = host_post(
        &state,
        &clock,
        &phone,
        id,
        "@all standup in ten",
        1_800_000_004_000,
    );
    // A signal is not a post and does not change unread.
    state
        .store
        .signal_with_events(
            id,
            &RoomIdentity::new("opencode", "ses_room_host"),
            &RoomSignalInput {
                seq: None,
                kind: prefrontal_core::rooms::types::SignalKind::Ack,
                note: None,
                send_id: None,
                now: Some(1_800_000_006_000),
            },
        )
        .unwrap();
    assert!(before_join < named && named < broadcast);

    let row = person_row(&handler, &phone, id);
    assert_eq!(row["unreadCount"], 3, "{row}");
    assert_eq!(row["mentionCount"], 1, "{row}");
    let member_rows = person_call(&handler, &phone, "rooms.list", json!({})).unwrap();
    let member_row = member_rows
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["room"]["roomId"] == id)
        .unwrap();
    assert_eq!(member_row["unreadCount"], 3, "{member_row}");
    assert_eq!(member_row["mentionCount"], 1, "{member_row}");
}

#[tokio::test]
async fn person_mark_read_moves_forward_only_and_clamps() {
    let (handler, phone) = fixture().await;
    let clock = InjectedClock::set(1_800_000_000_000);
    let state = handler.state().unwrap();
    let id = "rm_mention_mark_read";
    open_channel(&state, id);
    let mut untrusted = phone.clone();
    untrusted.fed_operator = false;
    untrusted.harness = "opencode".into();
    untrusted.carrier = None;
    assert_eq!(
        person_call(
            &handler,
            &untrusted,
            "rooms.mark_read",
            json!({"roomId": id, "throughSeq": 1})
        )
        .unwrap_err(),
        prefrontal_core_module::carrier_ops::NOT_PERMITTED
    );
    person_call(
        &handler,
        &phone,
        "rooms.post",
        json!({"roomId": id, "text": "I am reading along"}),
    )
    .unwrap();
    let named = host_post(
        &state,
        &clock,
        &phone,
        id,
        "Ping @operator about the deploy",
        1_800_000_002_000,
    );
    let broadcast = host_post(
        &state,
        &clock,
        &phone,
        id,
        "@all standup in ten",
        1_800_000_004_000,
    );

    // Marking read through the named post leaves the broadcast unread.
    let mark = person_call(
        &handler,
        &phone,
        "rooms.mark_read",
        json!({"roomId": id, "throughSeq": named}),
    )
    .unwrap();
    assert_eq!(mark["readSeq"], named);
    assert_eq!(mark["moved"], true);
    assert_eq!(mark["unreadCount"], 1, "{mark}");
    assert_eq!(mark["mentionCount"], 0, "{mark}");

    // An older `throughSeq` is a no-op, not an error.
    let older = person_call(
        &handler,
        &phone,
        "rooms.mark_read",
        json!({"roomId": id, "throughSeq": 1}),
    )
    .unwrap();
    assert_eq!(older["readSeq"], named);
    assert_eq!(older["moved"], false);
    assert_eq!(older["unreadCount"], 1, "{older}");

    // So is a repeat of the stored position: idempotent.
    let repeat = person_call(
        &handler,
        &phone,
        "rooms.mark_read",
        json!({"roomId": id, "throughSeq": named}),
    )
    .unwrap();
    assert_eq!(repeat["readSeq"], named);
    assert_eq!(repeat["moved"], false);

    // Past the last sequence the position is clamped, so a later post still
    // counts as unread.
    let ahead = person_call(
        &handler,
        &phone,
        "rooms.mark_read",
        json!({"roomId": id, "throughSeq": broadcast + 50}),
    )
    .unwrap();
    assert_eq!(ahead["readSeq"], broadcast);
    assert_eq!(ahead["moved"], true);
    assert_eq!(ahead["unreadCount"], 0, "{ahead}");
    host_post(
        &state,
        &clock,
        &phone,
        id,
        "One more thing @operator",
        1_800_000_006_000,
    );
    let row = person_row(&handler, &phone, id);
    assert_eq!(row["unreadCount"], 1, "{row}");
    assert_eq!(row["mentionCount"], 1, "{row}");
}

/// Reading a room is not acknowledging it: the two positions are separate, so
/// the delivery cursor never moves when the person marks a room read.
#[tokio::test]
async fn reading_a_room_never_moves_the_delivery_cursor() {
    let (handler, phone) = fixture().await;
    let clock = InjectedClock::set(1_800_000_000_000);
    let state = handler.state().unwrap();
    let id = "rm_mention_cursor";
    open_channel(&state, id);
    person_call(
        &handler,
        &phone,
        "rooms.post",
        json!({"roomId": id, "text": "I am reading along"}),
    )
    .unwrap();
    let named = host_post(
        &state,
        &clock,
        &phone,
        id,
        "Ping @operator about the deploy",
        1_800_000_002_000,
    );
    person_call(
        &handler,
        &phone,
        "rooms.ack",
        json!({"roomId": id, "ackSeq": named}),
    )
    .unwrap();
    let ack_cursor = |handler: &CoreHandler| {
        handler
            .state()
            .unwrap()
            .store
            .get_room(id)
            .unwrap()
            .unwrap()
            .members
            .into_iter()
            .find(|member| member.identity == operator_identity())
            .map(|member| member.ack_cursor)
    };
    assert_eq!(ack_cursor(&handler), Some(named));
    let mark = person_call(
        &handler,
        &phone,
        "rooms.mark_read",
        json!({"roomId": id, "throughSeq": named + 50}),
    )
    .unwrap();
    assert_eq!(mark["readSeq"], named, "{mark}");
    assert_eq!(
        ack_cursor(&handler),
        Some(named),
        "reading a room never moves the delivery cursor"
    );
}

fn read_receipted_post(handler: &CoreHandler, route: &RouteContext, receipt: &Value) -> Value {
    let mut read = person_call(
        handler,
        route,
        "rooms.read_for_user",
        json!({"roomId":receipt["roomId"],"sinceSeq":0}),
    )
    .unwrap();
    let post = read["events"]
        .as_array_mut()
        .unwrap()
        .drain(..)
        .find(|event| event["eventId"] == receipt["eventId"] && event["kind"] == "post")
        .expect("the receipt names the post seen on read");
    read["events"] = json!([post]);
    read
}

#[tokio::test]
async fn only_other_peoples_named_posts_plan_a_mention_push() {
    let (handler, phone) = fixture().await;
    let clock = InjectedClock::set(1_800_000_000_000);
    let state = handler.state().unwrap();
    let id = "rm_mention_plans";
    open_channel(&state, id);

    // The person's own post through the operator wire op seats them and names
    // them; it must never plan a push.
    let own = person_call(
        &handler,
        &phone,
        "rooms.post",
        json!({"roomId": id, "text": "Mentioning myself @operator"}),
    )
    .unwrap();
    assert!(
        dispatch::room_mention_pushes(&read_receipted_post(&handler, &phone, &own)).is_empty(),
        "the person's own post must not push: {own}"
    );

    // A host post that names them does plan one.
    let value = host_post_reply(
        &state,
        &clock,
        &phone,
        id,
        "Callback in ten @Operator",
        1_800_000_008_000,
    );
    let plans = dispatch::room_mention_pushes(&value);
    assert_eq!(plans.len(), 1, "{value}");
    assert_eq!(plans[0].room_id, id);
    assert_eq!(plans[0].post_text, "Callback in ten @Operator");
    let replay = host_post_reply(
        &state,
        &clock,
        &phone,
        id,
        "Callback in ten @Operator",
        1_800_000_008_000,
    );
    assert!(
        dispatch::room_mention_pushes(&replay).is_empty(),
        "replaying a post never plans another push"
    );

    // `@all` is a broadcast, never a mention.
    let value = host_post_reply(&state, &clock, &phone, id, "@all lunch", 1_800_000_010_000);
    assert!(
        dispatch::room_mention_pushes(&value).is_empty(),
        "@all must not push"
    );

    // Meetings use the same mention/read rules. Their chair can also hand the
    // floor to the human member, even though humans may post without a lease.
    let meeting = "rm_mention_meeting";
    let human = operator_identity();
    let host = RoomIdentity::new("opencode", "ses_room_host");
    let mut input = CreateRoomInput::meeting(
        "Release meeting",
        vec![prefrontal_core::rooms::types::RoomInviteeInput {
            identity: human.clone(),
            agent_id: None,
            display_name: Some("User".into()),
            role: prefrontal_core::rooms::types::RoomMemberRole::Human,
            last_route: None,
        }],
    );
    input.room_id = Some(meeting.into());
    input.min_quorum = Some(1);
    let context = prefrontal_core_store::bus_outbox::RoomAnnounceContext {
        caller: host.clone(),
        caller_directory: phone.route_origin_path.to_string_lossy().into_owned(),
    };
    prefrontal_core_store::bus_outbox::with_room_announce_context(&context, || {
        state.store.create_room_with_events(&host, &input)
    })
    .unwrap();
    state
        .store
        .rsvp_with_events(
            meeting,
            &human,
            &serde_json::from_value(json!({"rsvp": "accepted"})).unwrap(),
        )
        .unwrap();
    for member in [&host, &human] {
        state
            .store
            .enter_with_events(meeting, member, &serde_json::from_value(json!({})).unwrap())
            .unwrap();
    }
    let named = host_post_reply(
        &state,
        &clock,
        &phone,
        meeting,
        "Your decision @operator",
        1_800_000_012_000,
    );
    assert_eq!(dispatch::room_mention_pushes(&named).len(), 1);
    let row = person_row(&handler, &phone, meeting);
    assert_eq!(row["unreadCount"], 1);
    assert_eq!(row["mentionCount"], 1);
    let own = person_call(
        &handler,
        &phone,
        "rooms.post",
        json!({"roomId": meeting, "text": "Thanks @operator"}),
    )
    .unwrap();
    assert!(dispatch::room_mention_pushes(&read_receipted_post(&handler, &phone, &own)).is_empty());
    assert_eq!(person_row(&handler, &phone, meeting)["unreadCount"], 0);
    let grant_params = json!({"roomId": meeting, "harness": "opencode", "sessionId": "ses_room_host", "callerDirectory": phone.route_origin_path, "target": {"harness": "ck-operator", "sessionId": "operator"}, "sendId": "floor-to-human"});
    let grant = dispatch_room(
        crate::operations::Op::RoomsGrantStage,
        grant_params.clone(),
        &state.store,
        Some(&phone.route_origin_path),
        None,
    )
    .unwrap()
    .value;
    let plans = dispatch::room_mention_pushes(&grant);
    assert_eq!(plans.len(), 1, "{grant}");
    assert_eq!(plans[0].reason, Some("floor"));
    assert_eq!(plans[0].post_text, "You have the floor");
    assert_eq!(
        plans[0].post_seq,
        grant["grant"]["grantSeq"].as_i64().unwrap()
    );
    let replay = dispatch_room(
        crate::operations::Op::RoomsGrantStage,
        grant_params,
        &state.store,
        Some(&phone.route_origin_path),
        None,
    )
    .unwrap()
    .value;
    assert!(dispatch::room_mention_pushes(&replay).is_empty());
}

/// A registered primary agent's wire post queues its room-mention push in the
/// transaction that commits it, and the push loop sends it once.
/// The request uses the primary agent's scoped route: the current admission
/// rules refuse an unscoped transport shared by many sessions before a post commits.
#[tokio::test]
async fn head_rooms_post_reaches_room_mention_push_with_current_and_legacy_names() {
    use prefrontal_core_module::push_sender::PushKind;
    use subc_client_rs::test_support::{FrameType, ModuleHarness};
    let capture = Arc::new(MentionCapture::default());
    let (handler, head) = crate::bind_identity_tests::session_state_fixture_with_manager(
        "opencode",
        true,
        |manager| {
            manager
                .configure_push_sender_transport_for_test(Arc::new(MentionPhone), capture.clone());
            manager
                .push_auth()
                .replace_vault_for_test(Arc::new(MentionVault));
        },
    )
    .await;
    let clock = InjectedClock::set(1_800_000_000_000);
    let state = handler.state().unwrap();
    state
        .store
        .replace_push_sender_key_acks(
            "mention-phone",
            &["d19bf3f082782c87".into()],
            None,
            &Default::default(),
            1,
        )
        .unwrap();
    let id = "rm_head_mention_push";
    let mut input = CreateRoomInput::meeting("Fleet notices", vec![]);
    input.room_id = Some(id.into());
    input.mode = RoomKind::Channel;
    state
        .store
        .create_room_with_events(&RoomIdentity::new("opencode", "ses_caller"), &input)
        .unwrap();
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        harness: PHONE_HARNESS.into(),
        session: PHONE_SESSION.into(),
        ..head.clone()
    };
    let own = person_call(
        &handler,
        &phone,
        "rooms.post",
        json!({"roomId": id, "text": "@robin-example @User @operator my own note"}),
    )
    .unwrap();
    assert!(dispatch::room_mention_pushes(&read_receipted_post(&handler, &phone, &own)).is_empty());
    state
        .store
        .cache_user_profile(
            "",
            &json!({"token":"fixture", "user":{"name":"Robin Example", "address_as":"robin-example"}}),
        )
        .unwrap();
    assert_eq!(person_row(&handler, &phone, id)["mentionCount"], 0);

    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(219, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("opencode", "ses_caller"),
            )
            .with_principal(subc_protocol::Principal::Direct)
            .with_scope(head.scope.clone().unwrap()),
        )
        .await;
    for (index, text) in [
        "@operator Test mention from CEDAR: tapping this notification should open this room at this post.",
        "@rObIn-ExAmPlE Please check the fleet notice.",
        "@robin-example The usual casing works too.",
        "@User This older spelling still addresses the person.",
    ].iter().enumerate() {
        clock.set_now(1_800_000_000_000 + (index as i64 + 1) * 3000);
        let now = 1_800_000_000_000 + (index as i64 + 1) * 3000;
        let request = serde_json::to_vec(&json!({"method":"rooms.post", "params": {
            "roomId":id, "harness":"opencode", "sessionId":"ses_caller",
            "callerDirectory": head.route_origin_path, "text":text, "sendId":format!("head-mention-{index}"),
        }})).unwrap();
        let corr = module.send_request(route, request.clone()).await;
        let reply = module.read_reply(route, corr).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(reply.header.ty, FrameType::Response, "{body}");
        let result = &body["result"];
        let plans = prefrontal_core_module::room_mention::room_mention_pushes_with_person_names(result, &state.store.user_profile_mention_names().unwrap());
        assert_eq!(plans.len(), 1, "{body}");
        let seq = plans[0].post_seq;
        assert_eq!(result["events"].as_array().unwrap().last().unwrap()["author"]["sessionId"], "ses_caller");
        let queued = state.store.hub_room_push_intents(32).unwrap();
        assert_eq!(queued.iter().map(|(room, seq, _)| (room.as_str(), *seq)).collect::<Vec<_>>(), [(id, seq)]);
        prefrontal_core_module::bus::dispatch_hub_pushes(&state.store, &state.manager, now).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), capture.1.notified()).await
            .expect("the queued room-mention push must reach the phone transport");
        let pushed = capture.0.lock().unwrap();
        assert_eq!(pushed.len(), index + 1);
        let submission = pushed.last().unwrap();
        assert_eq!(submission.kind, PushKind::RoomMention);
        assert_eq!(submission.collapse_id, format!("{id}:{seq}"));
        let plaintext: Value = serde_json::from_slice(&cortexkit_push_seal::open_auth(&[0x22; 32], &unhex(SENDER_PK), &submission.sealed_payload).unwrap()).unwrap();
        assert_eq!(plaintext["roomId"], id);
        assert_eq!(plaintext["postSeq"], seq);
        assert_eq!(plaintext["kind"], "room_mention");
        drop(pushed);
        let key = format!("room_mention:{id}:{seq}");
        assert!(state.store.ask_accepted_push_devices_for_key(&key, &key).unwrap().contains("mention-phone"));
        assert_eq!(person_row(&handler, &phone, id)["mentionCount"], index + 1);
        let rendered = prefrontal_core_module::rooms_render::render_member_table(result).unwrap();
        assert!(rendered.contains("robin-example [human]"), "{rendered}");
        assert!(!rendered.contains("operator [human]"), "{rendered}");
        let corr = module.send_request(route, request).await;
        let replay = module.read_reply(route, corr).await;
        let replay: Value = serde_json::from_slice(&replay.body).unwrap();
        assert!(replay["result"]["events"].as_array().unwrap().is_empty(), "{replay}");
        assert!(state.store.hub_room_push_intents(32).unwrap().is_empty());
        prefrontal_core_module::bus::dispatch_hub_pushes(&state.store, &state.manager, now).await.unwrap();
        assert_eq!(capture.0.lock().unwrap().len(), index + 1);
    }
    save_person_name(&state, "  ");
    let updated = person_call(
        &handler,
        &phone,
        "rooms.ack",
        json!({"roomId": id, "ackSeq": 0}),
    )
    .unwrap();
    let rendered = prefrontal_core_module::rooms_render::render_member_table(&updated).unwrap();
    assert!(rendered.contains("User [human]"), "{rendered}");
    module.shutdown().await;
}

struct EmptyMentionRoster;
impl prefrontal_core_module::callosum_consumer::PushTargetsLookup for EmptyMentionRoster {
    fn read(&self) -> prefrontal_core_module::callosum_consumer::PushTargetsLookupFuture<'_> {
        Box::pin(async { Ok(vec![]) })
    }
}

#[test]
fn room_mention_silent_stops_log_room_seq_and_reason_once_per_post() {
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args([
            "--exact",
            "rooms_read_tests::room_mention_logging_fixture",
            "--ignored",
            "--nocapture",
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{stderr}");
    let lines = stderr
        .lines()
        .filter(|line| line.starts_with("[push] room mention room=rm_log_mention"))
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), 5, "{stderr}");
    for (room, seq, reason) in [
        ("rm_log_mention", "1", "no_plan:self_authored"),
        ("rm_log_mention", "2", "empty_roster"),
        (
            "rm_log_mention",
            "3",
            "seal_unavailable:sender_key_unacknowledged",
        ),
        ("rm_log_mention", "4", "receipt_read_failed"),
        // The fixture reads this room through its one post, whatever its seq.
        ("rm_log_mention_read", "", "already_read"),
    ] {
        let matching = lines
            .iter()
            .filter(|line| line.contains(&format!("room={room} seq={seq}")))
            .collect::<Vec<_>>();
        assert_eq!(matching.len(), 1, "{stderr}");
        assert!(matching[0].contains(reason), "{stderr}");
    }
}

#[tokio::test]
#[ignore = "subprocess fixture for stderr assertions"]
async fn room_mention_logging_fixture() {
    static DENIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let own = json!({"snapshot":{"room":{"roomId":"rm_log_mention"}}, "events":[{
        "roomId":"rm_log_mention", "seq":1, "kind":"post",
        "author":{"harness":"ck-operator", "sessionId":"operator"}, "body":{"text":"@operator my own note"}
    }]});
    for _ in 0..2 {
        assert!(dispatch::room_mention_pushes(&own).is_empty());
    }
    for seq in 2..=4 {
        let (handler, _) = crate::bind_identity_tests::session_state_fixture_with_manager(
            "opencode",
            true,
            |manager| {
                let roster: Arc<dyn prefrontal_core_module::callosum_consumer::PushTargetsLookup> =
                    if seq == 2 {
                        Arc::new(EmptyMentionRoster)
                    } else {
                        Arc::new(MentionPhone)
                    };
                manager.configure_push_sender_transport_for_test(
                    roster,
                    Arc::new(MentionCapture::default()),
                );
            },
        )
        .await;
        let state = handler.state().unwrap();
        if seq == 4 {
            state
                .store
                .deny_sql_table_read("ask_push_delivery", &DENIED);
        }
        let mention = prefrontal_core_module::push_sender::PlannedRoomMentionPush {
            room_id: "rm_log_mention".into(),
            room_title: "Fleet notices".into(),
            post_seq: seq,
            post_text: "@User Please check".into(),
            author_agent_id: None,
            author_name: "Host".into(),
            event_at_ms: 1000,
            reason: None,
        };
        for now in [1000, 2000] {
            state.manager.push_room_mention(&mention, now).await;
        }
    }
    let (handler, phone) = fixture().await;
    let state = handler.state().unwrap();
    let room = "rm_log_mention_read";
    open_channel(&state, room);
    let clock = InjectedClock::set(1_800_000_001_000);
    let seq = host_post(
        &state,
        &clock,
        &phone,
        room,
        "@User Please check",
        1_800_000_001_000,
    );
    person_call(
        &handler,
        &phone,
        "rooms.mark_read",
        json!({"roomId": room, "throughSeq": seq}),
    )
    .unwrap();
    for now in [1_800_000_002_000, 1_800_000_003_000] {
        prefrontal_core_module::bus::dispatch_hub_pushes(&state.store, &state.manager, now)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn room_hub_wire_create_and_offline_post_return_sending_and_read_lists_the_post() {
    use prefrontal_core_store::room_hub::{
        hub_room_subject, HubIntake, HubRoomDelivery, HubRoomOpen,
    };
    let (handler, route) = fixture().await;
    let state = handler.state().unwrap();
    let now = 1_800_000_000_000;
    if !matches!(
        state.store.local_machine_id_source(),
        prefrontal_core_store::agent_registry::LocalMachineIdSource::Daemon(_)
    ) {
        state
            .store
            .adopt_daemon_machine_id("0123456789abcdef0123456789abcdef", now)
            .unwrap();
    }
    state.store.set_room_hub_unavailable(None);
    let room = "rm_wire_offline";
    let call = |method, mut input: Value| {
        input["harness"] = json!("opencode");
        input["sessionId"] = json!("ses_room_host");
        input["callerDirectory"] = json!(route.route_origin_path);
        dispatch_room(
            crate::operations::Op::from_name(method).unwrap(),
            input,
            &state.store,
            Some(&route.route_origin_path),
            None,
        )
        .unwrap()
        .value
    };
    let created = call(
        "rooms.create",
        json!({"roomId":room,"mode":"channel","title":"Offline wire","invitees":[]}),
    );
    assert_eq!(created["roomId"], room);
    assert_eq!(created["state"], "sending");
    let entry = state.store.hub_room_outbox_head(now).unwrap().unwrap();
    assert_eq!(created["eventId"], entry.record.event_id);
    let delivery = HubRoomDelivery {
        stream_seq: 1,
        subject: hub_room_subject(room).unwrap(),
        wire: Vec::new(),
    };
    let opened = HubRoomOpen::Opened(entry.record.clear(1, 0), Box::new(entry.record));
    assert_eq!(
        state
            .store
            .hub_room_intake(&delivery, &opened, now)
            .unwrap(),
        HubIntake::Applied
    );
    let posted = call(
        "rooms.post",
        json!({"roomId":room,"text":"Offline message","sendId":"offline-1"}),
    );
    assert_eq!(posted["state"], "sending");
    assert_eq!(
        posted,
        call(
            "rooms.post",
            json!({"roomId":room,"text":"Offline message","sendId":"offline-1"})
        )
    );
    let read = call("rooms.read", json!({"roomId":room,"sinceSeq":0}));
    assert_eq!(read["pending"][0]["eventId"], posted["eventId"]);
    assert_eq!(read["pending"][0]["text"], "Offline message");
    assert_eq!(read["pending"][0]["state"], "sending");
}

/// A handler whose push transport captures what reaches the person's phone,
/// with the sender key acknowledged so a mention can be sealed, and a channel
/// `id` whose chair is the head the returned route speaks for.
async fn mention_push_fixture(id: &str) -> (CoreHandler, RouteContext, Arc<MentionCapture>) {
    let capture = Arc::new(MentionCapture::default());
    let (handler, head) = crate::bind_identity_tests::session_state_fixture_with_manager(
        "opencode",
        true,
        |manager| {
            manager
                .configure_push_sender_transport_for_test(Arc::new(MentionPhone), capture.clone());
            manager
                .push_auth()
                .replace_vault_for_test(Arc::new(MentionVault));
        },
    )
    .await;
    let state = handler.state().unwrap();
    state
        .store
        .replace_push_sender_key_acks(
            "mention-phone",
            &["d19bf3f082782c87".into()],
            None,
            &Default::default(),
            1,
        )
        .unwrap();
    let mut input = CreateRoomInput::meeting("Fleet notices", vec![]);
    input.room_id = Some(id.into());
    input.mode = RoomKind::Channel;
    state
        .store
        .create_room_with_events(&RoomIdentity::new("opencode", "ses_caller"), &input)
        .unwrap();
    (handler, head, capture)
}

fn phone_route(head: &RouteContext) -> RouteContext {
    RouteContext {
        fed_operator: true,
        scope: None,
        harness: PHONE_HARNESS.into(),
        session: PHONE_SESSION.into(),
        ..head.clone()
    }
}

/// The room-mention pushes the store has queued, as (room, seq).
fn queued_mentions(state: &CoreState) -> Vec<(String, i64)> {
    state
        .store
        .hub_room_push_intents(32)
        .unwrap()
        .into_iter()
        .map(|(room, seq, _)| (room, seq))
        .collect()
}

/// One pass of the push loop the daemon runs whenever a commit queues a push.
async fn drain_mentions(state: &CoreState, now: i64) {
    prefrontal_core_module::bus::dispatch_hub_pushes(&state.store, &state.manager, now)
        .await
        .unwrap();
}

/// One post by the head through the wire op, as its plugin sends it.
fn head_wire_post(state: &CoreState, head: &RouteContext, id: &str, text: &str, key: &str) -> i64 {
    dispatch_room(
        crate::operations::Op::RoomsPost,
        json!({"roomId": id, "harness": "opencode", "sessionId": "ses_caller", "callerDirectory": head.route_origin_path, "text": text, "sendId": key}),
        &state.store,
        Some(&head.route_origin_path),
        None,
    )
    .unwrap()
    .value["events"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["seq"]
        .as_i64()
        .unwrap()
}

/// A served module with the head's scoped route and the desktop app's direct
/// operator route, so each room read goes through `handle_request` exactly as
/// the plugin's and the app's do.
struct Served {
    module: subc_client_rs::test_support::ModuleHarness,
    head: RouteHandle,
    desktop: RouteHandle,
}

async fn served(handler: &CoreHandler, head: &RouteContext) -> Served {
    let mut module =
        subc_client_rs::test_support::ModuleHarness::start(|_| handler.clone(), std::iter::empty())
            .await;
    let target = || RouteTarget::ManagementSurface {
        module_id: prefrontal_core::MODULE_ID.into(),
    };
    let head = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(219, 1),
                target(),
                subc_protocol::BindIdentity::new("opencode", "ses_caller"),
            )
            .with_principal(subc_protocol::Principal::Direct)
            .with_scope(head.scope.clone().unwrap()),
        )
        .await;
    // The desktop app's local route, stamped by the daemon as the trusted
    // CortexKit desktop app, which serves as the person's operator carrier.
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            946,
            "ck-desktop",
            "ckdesk-install",
        ))
        .await;
    Served {
        module,
        head,
        desktop,
    }
}

/// Every room read that returns `events`: the head's member read and the
/// desktop app's observer read, both served, and the phone's observer read
/// through the admission and dispatch the phone uses.
async fn read_room_every_way(
    handler: &CoreHandler,
    head: &RouteContext,
    served: &mut Served,
    id: &str,
    seq: i64,
) {
    let mut reads = Vec::new();
    for (route, method, params) in [
        (
            served.head,
            "rooms.read",
            json!({"roomId": id, "harness": "opencode", "sessionId": "ses_caller", "callerDirectory": head.route_origin_path, "sinceSeq": 0}),
        ),
        (
            served.desktop,
            "rooms.read_for_user",
            json!({"roomId": id, "sinceSeq": 0}),
        ),
    ] {
        let request = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        let corr = served.module.send_request(route, request).await;
        let reply = served.module.read_reply(route, corr).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(
            reply.header.ty,
            subc_client_rs::test_support::FrameType::Response,
            "{method}: {body}"
        );
        reads.push(body["result"].clone());
    }
    reads.push(
        person_call(
            handler,
            &phone_route(head),
            "rooms.read_for_user",
            json!({"roomId": id, "sinceSeq": 0}),
        )
        .unwrap(),
    );
    for read in reads {
        assert!(
            read["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["seq"] == seq),
            "the read returns the mention post: {read}"
        );
    }
}

/// An agent's `room` tool post that names the person is queued in the
/// transaction that commits it and pushed once. Programs reach the same
/// `room_tool` handler, so this also covers a codemode post.
#[tokio::test]
async fn agent_tool_post_naming_the_person_pushes_once_at_commit() {
    let id = "rm_tool_mention_push";
    let (handler, head, capture) = mention_push_fixture(id).await;
    let state = handler.state().unwrap();
    let _clock = InjectedClock::set(1_800_000_010_000);
    let args = json!({"action": "post", "room_id": id, "text": "@User the fleet notice is out"});
    crate::runner_head_rooms::room_tool(
        &state,
        &head,
        "room",
        &args,
        "tool-mention-1",
        1_800_000_010_000,
        &[],
    )
    .unwrap();
    let queued = queued_mentions(&state);
    assert_eq!(queued.len(), 1, "the commit queues the push: {queued:?}");
    let (room, seq) = queued[0].clone();
    assert_eq!(room, id);
    assert!(capture.0.lock().unwrap().is_empty());
    for now in [1_800_000_010_100, 1_800_000_010_200] {
        drain_mentions(&state, now).await;
    }
    {
        let pushed = capture.0.lock().unwrap();
        assert_eq!(pushed.len(), 1);
        assert_eq!(pushed[0].collapse_id, format!("{id}:{seq}"));
    }
    // The host retrying the same tool call commits nothing new.
    crate::runner_head_rooms::room_tool(
        &state,
        &head,
        "room",
        &args,
        "tool-mention-1",
        1_800_000_010_300,
        &[],
    )
    .unwrap();
    assert!(queued_mentions(&state).is_empty());
    drain_mentions(&state, 1_800_000_010_400).await;
    assert_eq!(capture.0.lock().unwrap().len(), 1);
}

/// The person is invited to speak only while the floor is still theirs.
#[tokio::test]
async fn an_invitation_to_speak_is_dropped_once_the_floor_or_the_meeting_is_gone() {
    use prefrontal_core::rooms::types::{
        AdjournRoomInput, GrantStageInput, ReleaseStageInput, RoomInviteeInput, RoomMemberRole,
    };
    let (handler, _, capture) = mention_push_fixture("rm_floor_channel").await;
    let state = handler.state().unwrap();
    let now = 1_800_000_030_000;
    let _clock = InjectedClock::set(now);
    let meeting = "rm_floor_meeting";
    let host = RoomIdentity::new("opencode", "ses_caller");
    let human = operator_identity();
    let mut input = CreateRoomInput::meeting(
        "Release meeting",
        vec![RoomInviteeInput {
            identity: human.clone(),
            agent_id: None,
            display_name: Some("User".into()),
            role: RoomMemberRole::Human,
            last_route: None,
        }],
    );
    input.room_id = Some(meeting.into());
    input.min_quorum = Some(1);
    let context = prefrontal_core_store::bus_outbox::RoomAnnounceContext {
        caller: host.clone(),
        caller_directory: "/project".into(),
    };
    prefrontal_core_store::bus_outbox::with_room_announce_context(&context, || {
        state.store.create_room_with_events(&host, &input)
    })
    .unwrap();
    state
        .store
        .rsvp_with_events(
            meeting,
            &human,
            &serde_json::from_value(json!({"rsvp": "accepted"})).unwrap(),
        )
        .unwrap();
    for member in [&host, &human] {
        state
            .store
            .enter_with_events(meeting, member, &serde_json::from_value(json!({})).unwrap())
            .unwrap();
    }
    let grant = || {
        let input = GrantStageInput {
            target: human.clone(),
            send_id: None,
            expected_lease_generation: None,
            ack_seq: None,
            watermark_seq: None,
            now: None,
        };
        state
            .store
            .grant_stage_with_events(meeting, &host, &input)
            .unwrap();
        assert_eq!(queued_mentions(&state).len(), 1);
    };
    let release = || {
        let input = ReleaseStageInput {
            reason: "done".into(),
            expected_generation: None,
            now: None,
        };
        state
            .store
            .release_stage_with_events(meeting, &host, &input)
            .unwrap();
    };
    grant();
    drain_mentions(&state, now + 100).await;
    assert_eq!(capture.0.lock().unwrap().len(), 1, "the floor is theirs");
    release();

    grant();
    release();
    drain_mentions(&state, now + 200).await;
    assert_eq!(
        capture.0.lock().unwrap().len(),
        1,
        "the floor was given back"
    );
    assert!(queued_mentions(&state).is_empty());

    grant();
    let end = AdjournRoomInput {
        minutes: None,
        now: None,
    };
    state
        .store
        .adjourn_with_events(meeting, &host, &end)
        .unwrap();
    drain_mentions(&state, now + 300).await;
    assert_eq!(capture.0.lock().unwrap().len(), 1, "the meeting is over");
    assert!(queued_mentions(&state).is_empty());
}

/// Reading a room never plans or sends a mention push, including for a post
/// that was never pushed when it was committed, and a read after the push
/// does not send it again.
#[tokio::test]
async fn room_reads_never_push_a_mention() {
    let id = "rm_read_never_pushes";
    let (handler, head, capture) = mention_push_fixture(id).await;
    let state = handler.state().unwrap();
    let mut served = served(&handler, &head).await;
    let clock = InjectedClock::set(1_800_000_020_000);
    let unpushed = head_wire_post(&state, &head, id, "@User first notice", "read-never-1");
    // A post committed while nothing drained its push, such as one written
    // before this queue existed: reading it must not push it late.
    state.store.hub_room_finish_push(id, unpushed).unwrap();
    for _ in 0..2 {
        read_room_every_way(&handler, &head, &mut served, id, unpushed).await;
    }
    assert!(queued_mentions(&state).is_empty());
    drain_mentions(&state, 1_800_000_020_100).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(capture.0.lock().unwrap().is_empty());

    clock.set_now(1_800_000_023_000);
    let pushed = head_wire_post(&state, &head, id, "@User second notice", "read-never-2");
    drain_mentions(&state, 1_800_000_023_100).await;
    assert_eq!(capture.0.lock().unwrap().len(), 1);
    for _ in 0..2 {
        read_room_every_way(&handler, &head, &mut served, id, pushed).await;
    }
    assert!(queued_mentions(&state).is_empty());
    drain_mentions(&state, 1_800_000_023_200).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    {
        let pushed_now = capture.0.lock().unwrap();
        assert_eq!(
            pushed_now.len(),
            1,
            "a read after the push must not push again"
        );
        assert_eq!(pushed_now[0].collapse_id, format!("{id}:{pushed}"));
    }
    served.module.shutdown().await;
}

/// A mention the person marked read before its push went out is dropped
/// without a push; a later mention past the read mark still pushes.
#[tokio::test]
async fn a_mention_already_read_before_the_push_does_not_push() {
    let id = "rm_read_before_push";
    let (handler, head, capture) = mention_push_fixture(id).await;
    let state = handler.state().unwrap();
    let clock = InjectedClock::set(1_800_000_030_000);
    let read = head_wire_post(
        &state,
        &head,
        id,
        "@User seen on the desktop",
        "read-first-1",
    );
    assert_eq!(queued_mentions(&state), [(id.to_owned(), read)]);
    person_call(
        &handler,
        &phone_route(&head),
        "rooms.mark_read",
        json!({"roomId": id, "throughSeq": read}),
    )
    .unwrap();
    drain_mentions(&state, 1_800_000_030_100).await;
    assert!(capture.0.lock().unwrap().is_empty());
    assert!(queued_mentions(&state).is_empty());
    let key = format!("room_mention:{id}:{read}");
    assert!(state
        .store
        .ask_accepted_push_devices_for_key(&key, &key)
        .unwrap()
        .is_empty());

    clock.set_now(1_800_000_033_000);
    let unread = head_wire_post(&state, &head, id, "@User not read yet", "read-first-2");
    drain_mentions(&state, 1_800_000_033_100).await;
    let pushed = capture.0.lock().unwrap();
    assert_eq!(pushed.len(), 1);
    assert_eq!(pushed[0].collapse_id, format!("{id}:{unread}"));
}

/// A post that addresses the person only by the name the room shows for them
/// as a member pushes once. That name follows the profile's `address_as`, not
/// the name their seat was stored with, so the post names neither `@User`,
/// the session id, nor the stored seat name.
#[tokio::test]
async fn a_mention_by_the_persons_member_display_name_pushes_once() {
    let id = "rm_display_name_mention";
    let (handler, head, capture) = mention_push_fixture(id).await;
    let state = handler.state().unwrap();
    let clock = InjectedClock::set(1_800_000_040_000);
    let note = prefrontal_core::rooms::RoomPostInput {
        text: "Joining in".into(),
        reply_to_seq: None,
        lease_generation: None,
        send_id: None,
        now: None,
    };
    let seat = prefrontal_core_store::OperatorRoomCaller {
        display_name: "Seat Name".into(),
        device: RoomIdentity::new(PHONE_HARNESS, PHONE_SESSION),
    };
    state
        .store
        .post_with_operator(id, &operator_identity(), &note, false, Some(&seat))
        .unwrap();
    state
        .store
        .cache_user_profile(
            "",
            &json!({"token":"fixture", "user":{"address_as":"Sammy"}}),
        )
        .unwrap();
    let room = state.store.get_room(id).unwrap().unwrap();
    let shown = room
        .members
        .iter()
        .find(|member| member.identity == operator_identity())
        .and_then(|member| member.display_name.clone());
    assert_eq!(shown.as_deref(), Some("Sammy"));
    clock.set_now(1_800_000_043_000);
    let seq = head_wire_post(
        &state,
        &head,
        id,
        "@Sammy can you confirm?",
        "display-name-1",
    );
    assert_eq!(queued_mentions(&state), [(id.to_owned(), seq)]);
    for now in [1_800_000_043_100, 1_800_000_043_200] {
        drain_mentions(&state, now).await;
    }
    let pushed = capture.0.lock().unwrap();
    assert_eq!(pushed.len(), 1);
    assert_eq!(pushed[0].collapse_id, format!("{id}:{seq}"));
}
