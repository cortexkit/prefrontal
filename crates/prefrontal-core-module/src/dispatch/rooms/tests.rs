use super::*;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::dev_descriptor;
use rusqlite::{params, Connection};
use std::path::Path;
use std::sync::Arc;

fn temp_path(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    prefrontal_test_support::scratch_root().join(format!(
        "alfonso_rooms_dispatch_{name}_{}_{nanos}.sqlite",
        std::process::id()
    ))
}

fn fresh_store_with_path(name: &str) -> (SharedStore, PathBuf) {
    let path = temp_path(name);
    (open_test_store(name, &path), path)
}

fn open_test_store(name: &str, path: &Path) -> SharedStore {
    let module_id = format!("prefrontal-core-rooms-test-{name}-{}", std::process::id());
    Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            module_id.as_str(),
            path.to_string_lossy().to_string(),
        ))
        .unwrap(),
    )
}

#[test]
fn a_decoded_room_id_resolves_to_its_stored_encoded_form() {
    let minted = encoded_resource_id("rm", Some("11111111111111111111111111111111:1")).unwrap();
    assert_eq!(minted, "rm_11111111111111111111111111111111%3A1");
    assert_eq!(
        canonical_room_id("rm_11111111111111111111111111111111:1"),
        minted
    );
    assert_eq!(canonical_room_id(&minted), minted);
    assert_eq!(
        canonical_room_id("rm_toolu_Example0000000000000001"),
        "rm_toolu_Example0000000000000001"
    );
}

fn fresh_store(name: &str) -> SharedStore {
    fresh_store_with_path(name).0
}

fn caller_params() -> Value {
    json!({ "harness": "opencode", "sessionId": "chair", "callerDirectory": prefrontal_test_support::scratch_root().to_string_lossy().to_string() })
}

fn seed_local_create(store: &SharedStore, mut params: Value, last_route: Option<String>) {
    let chair = caller(&params).unwrap();
    let directory = caller_directory(&params, None).unwrap();
    params.as_object_mut().unwrap().remove("callerDirectory");
    let (mut input, _) = decode_create_input(params, store, &chair).unwrap();
    input.now = None;
    input.chair_agent_id = current_agent_id(store, &chair).unwrap();
    input.chair_last_route = normalize_last_route(last_route, &directory);
    with_room_announce_context(
        &RoomAnnounceContext {
            caller: chair.clone(),
            caller_directory: directory,
        },
        || {
            store.create_room_with_events(&chair, &input).unwrap();
        },
    );
}

/// The room tool accepts any session spelling for its caller, so the
/// operation it runs underneath must act as that same caller. A caller
/// spelling its session `sessionID` creates a room it chairs.
#[test]
fn room_tool_create_acts_as_a_caller_whose_session_is_spelled_session_id_upper() {
    let (store, db_path) = fresh_store_with_path("tool_session_spelling");
    crate::room_hub_test_support::attach(&store);
    let params = json!({
        "harness": "opencode",
        "sessionID": "chair",
        "callerDirectory": prefrontal_test_support::scratch_root().to_string_lossy().to_string(),
        "logicalCallId": "spelling",
        "input": {"action": "create", "title": "spelling", "invitees": []},
    });
    let outcome = dispatch(Op::RoomsTool, params, &store, None, None);
    let text = outcome
        .as_ref()
        .map(|out| out.value["rendered_text"].clone());
    assert!(
        text.as_ref().is_ok_and(|text| text
            .as_str()
            .unwrap_or_default()
            .contains("rm_spelling is being created")),
        "{text:?}"
    );
    assert_eq!(
        crate::room_hub_test_support::echo(&store, &db_path),
        prefrontal_core_store::room_hub::HubIntake::Applied
    );
    let snapshot = store.get_room("rm_spelling").unwrap().unwrap();
    assert!(snapshot
        .members
        .iter()
        .any(|member| member.identity == RoomIdentity::new("opencode", "chair")));
}

/// Two tool calls without a call id that land in the same clock tick
/// must still mint different room and poll ids.
#[test]
fn nonces_minted_in_the_same_clock_tick_differ() {
    assert_ne!(nonce_at(1_000), nonce_at(1_000));
}

#[test]
fn rooms_ops_require_explicit_identity() {
    let store = fresh_store("validation");
    let err = dispatch(
        Op::RoomsList,
        json!({ "sessionId": "chair", "callerDirectory": "/tmp" }),
        &store,
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(err.code, "invalid_request");
    assert!(err.message.contains("harness"));
}

#[test]
fn observer_read_is_registered_and_has_no_delivery_side_effects() {
    let store = fresh_store("observer_read");
    assert!(crate::served_operations()
        .iter()
        .any(|operation| operation.name == "rooms.read_for_user"));
    let mut create = caller_params();
    create["roomId"] = json!("rm_dispatch_observer");
    create["title"] = json!("dispatch observer");
    create["mode"] = json!("channel");
    create["invitees"] = json!([]);
    seed_local_create(&store, create, None);

    let mut post = caller_params();
    post["roomId"] = json!("rm_dispatch_observer");
    post["text"] = json!("wire transcript");
    dispatch(Op::RoomsPost, post, &store, None, None).unwrap();
    let announced_before = store
        .bus_room_announcements("rm_dispatch_observer")
        .unwrap()
        .len();

    let out = dispatch(
        Op::RoomsReadForUser,
        json!({
            "harness": "opencode",
            "session": "chair",
            "roomId": "rm_dispatch_observer",
            "sinceSeq": 0,
            "callerDirectory": "/tmp"
        }),
        &store,
        None,
        Some("stale-route-that-must-not-refresh".to_string()),
    )
    .unwrap();
    assert!(out.value["events"].as_array().is_some_and(|events| events
        .iter()
        .any(|event| { event["body"]["text"].as_str() == Some("wire transcript") })));
    assert_eq!(
        store
            .bus_room_announcements("rm_dispatch_observer")
            .unwrap()
            .len(),
        announced_before,
        "reading a room announces nothing new"
    );
    assert!(out.retire_hint.is_none());
}

#[test]
fn flow_room_post_is_attributed_in_phone_read_and_wait_transcript() {
    let (store, path) = fresh_store_with_path("flow_room_attribution");
    rusqlite::Connection::open(path).unwrap().execute_batch("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('ag_flow_author','CLOUD','cloud','assistant',1,1);").unwrap();
    let mut input = CreateRoomInput::meeting("fleet-notices", vec![]);
    input.room_id = Some("rm_flow_phone".into());
    input.mode = RoomKind::Channel;
    input.chair_agent_id = Some("ag_flow_author".into());
    input.chair_display_name = Some("CLOUD".into());
    input.now = Some(1);
    store
        .create_room(&RoomIdentity::new("opencode", "dormant-cloud"), &input)
        .unwrap();
    prefrontal_core_module::flow_sinks::dispatch_test_as(
        &store,
        &Default::default(),
        Some("reserved:basal"),
        prefrontal_core_module::flow_sinks::ROOM_POST_OP,
        json!({
            "stamp":{"flow_id":"garden-report","flow_version":1,"code_hash":"0".repeat(64)},
            "room_id":"rm_flow_phone","text":"Garden report: 12 tulips","receipt_key":"daily"
        }),
        100,
        Some("ag_flow_author"),
    )
    .unwrap();
    let read = dispatch(
        Op::RoomsReadForUser,
        json!({"roomId":"rm_flow_phone","sinceSeq":0,"harness":"opencode","sessionId":"dormant-cloud","callerDirectory":prefrontal_test_support::scratch_root().to_string_lossy()}),
        &store,
        None,
        None,
    )
    .unwrap()
    .value;
    let post = read["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["kind"] == "post")
        .unwrap();
    assert_eq!(post["authorLabel"], "CLOUD (flow garden-report)");
    assert_eq!(
        post["body"]["via_flow"],
        json!({"flow_id":"garden-report","version":1})
    );
    let rendered = rooms_render::render(&json!({"operation":"wait","now_ms":100,"view":{
        "snapshot":read["snapshot"],"member":read["snapshot"]["members"][0],"events":read["events"],"immediate":true
    }})).unwrap();
    assert!(
        rendered.contains("CLOUD (flow garden-report): Garden report: 12 tulips"),
        "{rendered}"
    );
}

#[test]
fn phone_meeting_operations_keep_their_serialized_shape() {
    let store = fresh_store("phone_vectors");
    let mut input = CreateRoomInput::meeting("phone fixture", vec![]);
    input.room_id = Some("rm_phone_fixture".into());
    input.min_quorum = Some(1);
    input.now = Some(1_000);
    store
        .create_room(&RoomIdentity::new("opencode", "chair"), &input)
        .unwrap();
    let read = dispatch(Op::RoomsReadForUser, json!({
        "harness": "opencode", "sessionId": "chair", "callerDirectory": "/tmp", "roomId": "rm_phone_fixture", "sinceSeq": 0
    }), &store, None, None).unwrap();
    let list = dispatch(
        Op::RoomsListForUser,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": "/tmp"
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    // The phone reads these bodies as they are. These observer operations serialize store data, not room-tool text.
    let expected: Value = serde_json::from_str(r#"[{"events":[{"actionable":false,"author":{"harness":"opencode","kind":"member","sessionId":"chair"},"body":{"createFingerprint":"{\"adjournDeadlineMs\":1800000,\"agendaJson\":null,\"chairDisplayName\":null,\"entryGraceMs\":600000,\"invitees\":[],\"joinPolicy\":\"invite_only\",\"maxMeetingLifetimeMs\":7200000,\"memberCap\":null,\"minQuorum\":1,\"mode\":\"meeting\",\"stageTimeoutMs\":300000,\"startDeadlineMs\":1800000,\"startPolicy\":\"start_without\",\"title\":\"phone fixture\"}","implicitChairAccept":true,"rsvp":"accepted"},"createdAt":1000,"kind":"rsvp","roomId":"rm_phone_fixture","seq":1},{"actionable":true,"author":{"kind":"system"},"body":{"reason":"rsvps_resolved"},"createdAt":1000,"kind":"starting","roomId":"rm_phone_fixture","seq":2},{"actionable":true,"author":{"kind":"system"},"body":{"reason":"rsvps_resolved"},"createdAt":1000,"kind":"meeting_started","roomId":"rm_phone_fixture","seq":3}],"servedSeq":3,"snapshot":{"board":[],"enteredMembers":[],"headSeq":3,"leaseGeneration":0,"members":[{"ackCursor":0,"createdAt":1000,"displayName":null,"identity":{"harness":"opencode","sessionId":"chair"},"lastRoute":null,"role":"chair","roomId":"rm_phone_fixture","rsvp":"accepted","servedSeq":0,"signalWatermark":0,"updatedAt":1000}],"minutes":null,"openPoll":null,"raiseQueue":[],"room":{"adjournDeadlineAnchorAt":1000,"adjournDeadlineMs":1800000,"agendaJson":null,"createdAt":1000,"createdBy":{"harness":"opencode","sessionId":"chair"},"entryGraceMs":600000,"isPrimary":false,"joinPolicy":"invite_only","maxMeetingLifetimeMs":7200000,"meetingStartedAt":1000,"minQuorum":1,"mode":"meeting","roomId":"rm_phone_fixture","stageTimeoutMs":300000,"startDeadlineAt":1801000,"startPolicy":"start_without","startingAt":1000,"state":"active","stateChangedAt":1000,"title":"phone fixture","updatedAt":1000},"stage":null,"unservedAtAdjourn":[]}},[{"headSeq":3,"memberCount":1,"room":{"adjournDeadlineAnchorAt":1000,"adjournDeadlineMs":1800000,"agendaJson":null,"createdAt":1000,"createdBy":{"harness":"opencode","sessionId":"chair"},"entryGraceMs":600000,"isPrimary":false,"joinPolicy":"invite_only","maxMeetingLifetimeMs":7200000,"meetingStartedAt":1000,"minQuorum":1,"mode":"meeting","roomId":"rm_phone_fixture","stageTimeoutMs":300000,"startDeadlineAt":1801000,"startPolicy":"start_without","startingAt":1000,"state":"active","stateChangedAt":1000,"title":"phone fixture","updatedAt":1000}}]]"#).unwrap();
    // Add the fields that later versions send: app event IDs and access flags.
    let mut expected = expected;
    let fingerprint = &mut expected[0]["events"][0]["body"]["createFingerprint"];
    *fingerprint = json!(fingerprint
        .as_str()
        .unwrap()
        .replace(",\"memberCap\":null", ""));
    for (index, id) in [
        "local-ev:16:rm_phone_fixture:1:1",
        "local-ev:16:rm_phone_fixture:1:2",
        "local-ev:16:rm_phone_fixture:1:3",
    ]
    .into_iter()
    .enumerate()
    {
        expected[0]["events"][index]["eventId"] = json!(id);
    }
    expected[0]["canPost"] = json!(true);
    expected[1][0]["canPost"] = json!(true);
    expected[0]["canAck"] = json!(true);
    expected[1][0]["canAck"] = json!(true);
    expected[1][0]["unreadCount"] = json!(0);
    expected[1][0]["mentionCount"] = json!(0);
    assert_eq!(
        json!([read.value, list.value]),
        json!([expected[0], {"rooms": expected[1]}])
    );
    assert!(read.retire_hint.is_none());
    assert!(list.retire_hint.is_none());
}

#[test]
fn room_store_errors_preserve_code_and_retry() {
    let err = room_err(RoomStoreError::rate_limited("slow down", 1234));
    assert_eq!(err.code, "rate_limited");
    assert_eq!(err.retry_after_ms, Some(1234));
}

mod remote_invite_tests;
mod shared_hub_tests;
mod wait_reads_tests;

/// An acknowledgement can only cover what the member has been served,
/// and the store clamps it there. A step that keeps asking for the
/// unserved value emits the same acknowledgement on every pass and the
/// caller's bounded loop gives up; a seat that had fallen behind could
/// then neither read nor acknowledge. The step now asks for what the
/// store can grant, and the next pass sees nothing left to emit.
#[test]
fn wait_step_ack_beyond_served_converges_to_the_served_cursor() {
    let store = fresh_store("wait_step_ack_clamp");
    let directory = active_meeting(&store, "rm_ack_clamp");
    for n in 0..6 {
        dispatch(
            Op::RoomsPost,
            json!({
                "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
                "roomId": "rm_ack_clamp", "text": format!("post {n}")
            }),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    // Served through a small page only; the head is well past it.
    dispatch(
        Op::RoomsRead,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_ack_clamp", "sinceSeq": 0, "limit": 2
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    let served = store
        .get_room("rm_ack_clamp")
        .unwrap()
        .unwrap()
        .members
        .iter()
        .find(|member| member.identity.session_id == "chair")
        .unwrap()
        .served_seq;
    let head = store.get_room("rm_ack_clamp").unwrap().unwrap().head_seq;
    assert!(served < head, "the fixture needs an unserved tail");
    let params = |continuation: Option<serde_json::Value>| {
        let mut params = json!({
            "harness": "opencode", "sessionId": "chair",
            "callerDirectory": directory, "roomId": "rm_ack_clamp",
            "nowMs": 10_000, "budgetMs": 0, "deadlineMs": 10_000,
            "immediate": true, "ackThrough": head
        });
        if let Some(continuation) = continuation {
            params["continuation"] = continuation;
        }
        params
    };
    let first = dispatch(Op::RoomsWaitStep, params(None), &store, None, None).unwrap();
    let effects = first.value["emitted_effects"].as_array().unwrap();
    let ack = effects
        .iter()
        .find(|effect| effect["operation"] == "rooms.ack")
        .expect("an acknowledgement is emitted");
    assert_eq!(
        ack["params"]["ackSeq"].as_i64().unwrap(),
        served,
        "the step asks for the served cursor, not the unserved request"
    );
    for effect in effects {
        let operation = Op::from_name(effect["operation"].as_str().unwrap()).unwrap();
        let mut effect_params = effect["params"].clone();
        effect_params["harness"] = json!("opencode");
        effect_params["sessionId"] = json!("chair");
        effect_params["callerDirectory"] = json!(directory);
        dispatch(operation, effect_params, &store, None, None).unwrap();
    }
    let second = dispatch(
        Op::RoomsWaitStep,
        params(Some(first.value["continuation"].clone())),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        second.value["emitted_effects"],
        json!([]),
        "the same request emits nothing once the served cursor is acknowledged"
    );
    assert!(
        second.value["rendered_text"].as_str().is_some(),
        "the wait serves"
    );
}

/// Drive one immediate `room_wait` the way the tool does: apply every
/// emitted effect and step again with the returned continuation.
fn immediate_room_wait(
    store: &SharedStore,
    directory: &str,
    room_id: &str,
    ack_through: Option<i64>,
    since_seq: Option<i64>,
) -> String {
    immediate_room_wait_as(store, "chair", directory, room_id, ack_through, since_seq)
}

fn immediate_room_wait_as(
    store: &SharedStore,
    session: &str,
    directory: &str,
    room_id: &str,
    ack_through: Option<i64>,
    since_seq: Option<i64>,
) -> String {
    let mut continuation: Option<Value> = None;
    for _ in 0..8 {
        let mut params = json!({
            "harness": "opencode", "sessionId": session,
            "callerDirectory": directory, "roomId": room_id,
            "nowMs": 10_000, "budgetMs": 0, "deadlineMs": 10_000,
            "immediate": true
        });
        if let Some(ack) = ack_through {
            params["ackThrough"] = json!(ack);
        }
        if let Some(since) = since_seq {
            params["sinceSeq"] = json!(since);
        }
        if let Some(continuation) = &continuation {
            params["continuation"] = continuation.clone();
        }
        let step = dispatch(Op::RoomsWaitStep, params, store, None, None).unwrap();
        if let Some(text) = step.value["rendered_text"].as_str() {
            return text.to_string();
        }
        for effect in step.value["emitted_effects"].as_array().unwrap() {
            let operation = Op::from_name(effect["operation"].as_str().unwrap()).unwrap();
            let mut effect_params = effect["params"].clone();
            effect_params["harness"] = json!("opencode");
            effect_params["sessionId"] = json!(session);
            effect_params["callerDirectory"] = json!(directory);
            dispatch(operation, effect_params, store, None, None).unwrap();
        }
        continuation = step.value.get("continuation").cloned();
    }
    panic!("room_wait did not render within its effect loop");
}

fn composite_tool(
    store: &SharedStore,
    tool: Option<&str>,
    meetings: bool,
    call_id: &str,
    input: Value,
) -> String {
    let mut params = caller_params();
    params["input"] = input;
    params["logicalCallId"] = json!(call_id);
    if let Some(tool) = tool {
        params["tool"] = json!(tool);
    }
    if meetings {
        params["meetings"] = json!(true);
    }
    dispatch(Op::RoomsTool, params, store, None, None)
        .unwrap()
        .value["rendered_text"]
        .as_str()
        .unwrap()
        .to_string()
}

fn meeting_read(store: &SharedStore, room: &str) -> String {
    let mut params = caller_params();
    params["tool"] = json!("meeting");
    params["meetings"] = json!(true);
    params["roomId"] = json!(room);
    params["immediate"] = json!(true);
    params["budgetMs"] = json!(0);
    for _ in 0..8 {
        let step = dispatch(Op::RoomsWaitStep, params.clone(), store, None, None).unwrap();
        if let Some(text) = step.value["rendered_text"].as_str() {
            return text.to_string();
        }
        for effect in step.value["emitted_effects"].as_array().unwrap() {
            let mut wire = caller_params();
            for (key, value) in effect["params"].as_object().unwrap() {
                wire[key] = value.clone();
            }
            dispatch(
                Op::from_name(effect["operation"].as_str().unwrap()).unwrap(),
                wire,
                store,
                None,
                None,
            )
            .unwrap();
        }
        params["continuation"] = step.value["continuation"].clone();
    }
    panic!("meeting_wait did not finish");
}

#[test]
fn composite_meeting_cycle_through_adjourn_and_post_adjourn_read() {
    let store = fresh_store("meeting_cycle");
    let call = |tool, id, input| composite_tool(&store, Some(tool), true, id, input);
    let room = "rm_meeting-cycle";
    let mut fixture = caller_params();
    fixture["roomId"] = json!(room);
    fixture["title"] = json!("cycle");
    fixture["invitees"] = json!([]);
    fixture["minQuorum"] = json!(1);
    fixture["agendaJson"] = json!("Decision");
    seed_local_create(&store, fixture, None);
    meeting_read(&store, room);
    call(
        "meeting",
        "grant",
        json!({"action": "grant_stage", "room_id": room, "target_external": {"harness": "opencode", "session_id": "chair"}}),
    );
    let post = json!({"action": "post", "room_id": room, "text": "stage post"});
    call("room", "post", post.clone());
    call("room", "post", post);
    call(
        "meeting",
        "poll",
        json!({"action": "poll_open", "room_id": room, "question": "Ready?", "options": ["yes", "no"]}),
    );
    let vote =
        json!({"action": "poll_vote", "room_id": room, "poll_id": "pl_poll", "option": "yes"});
    call("meeting", "vote", vote.clone());
    call("meeting", "vote", vote);
    let open = meeting_read(&store, room);
    assert!(
        open.contains("open_poll:") && open.contains("stage:"),
        "{open}"
    );
    call(
        "meeting",
        "close",
        json!({"action": "poll_close", "room_id": room, "poll_id": "pl_poll"}),
    );
    let read = meeting_read(&store, room);
    assert!(
        read.contains("meetings:\n- stage: meeting signal REQUEST_STAGE"),
        "{read}"
    );
    assert!(
        read.contains("meeting poll_open") && read.contains("meeting adjourn"),
        "{read}"
    );
    let no_footer = immediate_room_wait(
        &store,
        &prefrontal_test_support::scratch_root().to_string_lossy(),
        room,
        None,
        Some(1),
    );
    assert!(!no_footer.contains("meetings:"), "{no_footer}");
    assert!(
        no_footer.contains("stage:") && no_footer.contains("agenda:"),
        "{no_footer}"
    );
    call(
        "meeting",
        "adjourn",
        json!({"action": "adjourn", "room_id": room, "minutes": {"summary": "Decision made", "decisions": [{"text": "Ship", "poll_id": "pl_poll"}], "action_items": [], "open_questions": ["Follow up"]}}),
    );
    let read = meeting_read(&store, room);
    assert!(
        read.contains("minutes:") && read.contains("Decision made") && !read.contains("meetings:"),
        "{read}"
    );
    let events = store
        .read_for_user(
            room,
            &RoomIdentity::new("opencode", "chair"),
            &ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
        )
        .unwrap()
        .events;
    for kind in ["post", "poll_vote"] {
        assert_eq!(
            events
                .iter()
                .filter(|event| event.kind.as_str() == kind)
                .count(),
            1
        );
    }
}

#[test]
fn meeting_release_without_reason_uses_board_fences_and_empty_reason() {
    let store = fresh_store("empty_release");
    active_meeting(&store, "rm_empty_release");
    immediate_room_wait(
        &store,
        &prefrontal_test_support::scratch_root().to_string_lossy(),
        "rm_empty_release",
        None,
        None,
    );
    let before = store.get_room("rm_empty_release").unwrap().unwrap();
    composite_tool(
        &store,
        Some("meeting"),
        true,
        "grant",
        json!({"action": "grant_stage", "room_id": "rm_empty_release", "target_external": {"harness": "opencode", "session_id": "chair"}}),
    );
    let after = store.get_room("rm_empty_release").unwrap().unwrap();
    assert!(after.stage.is_some());
    assert_eq!(after.members[0].ack_cursor, before.members[0].ack_cursor);
    assert_eq!(
        after.members[0].signal_watermark,
        before.members[0].signal_watermark
    );
    composite_tool(
        &store,
        Some("meeting"),
        true,
        "release",
        json!({"action": "release_stage", "room_id": "rm_empty_release"}),
    );
    assert!(store
        .get_room("rm_empty_release")
        .unwrap()
        .unwrap()
        .stage
        .is_none());
    let read = store
        .read_for_user(
            "rm_empty_release",
            &RoomIdentity::new("opencode", "chair"),
            &ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
        )
        .unwrap();
    assert!(
        read.events.iter().any(|event| event.body["reason"] == ""),
        "{:?}",
        read.events
    );
}

#[test]
fn running_bundle_requests_keep_channels_live_and_meetings_read_only() {
    let (store, path) = fresh_store_with_path("running_bundle");
    crate::room_hub_test_support::attach(&store);
    let sent = composite_tool(
        &store,
        None,
        false,
        "channel",
        json!({"action": "create", "title": "channel", "invitees": []}),
    );
    assert!(sent.contains("rm_channel is being created"), "{sent}");
    crate::room_hub_test_support::make_local_fixture(&store, &path, "rm_channel");
    assert_eq!(
        store.get_room("rm_channel").unwrap().unwrap().room.mode,
        RoomKind::Channel
    );
    store
        .register_inbox_test_head("running-bundle-peer", "opencode", "peer")
        .unwrap();
    let invite = json!({"action": "invite", "room_id": "rm_channel", "invitee": {"agent_id": "running-bundle-peer"}});
    assert!(
        composite_tool(&store, None, false, "old-invite", invite.clone()).contains("0: invited")
    );
    assert!(composite_tool(&store, Some("room"), false, "new-invite", invite).contains("invitees"));
    let directory = active_meeting(&store, "rm_old_meeting");
    let before = store.get_room("rm_old_meeting").unwrap().unwrap().head_seq;
    for input in [
        json!({"action": "poll_open", "room_id": "rm_old_meeting"}),
        json!({"action": "post", "room_id": "rm_old_meeting", "text": "no"}),
        json!({"action": "create", "mode": "meeting", "title": "no", "invitees": []}),
    ] {
        assert!(composite_tool(&store, None, false, "off", input).contains(MEETINGS_NOT_SELECTED));
    }
    for (tool, input) in [
        (
            None,
            json!({"action": "signal", "room_id": "rm_channel", "kind": "ACK_AGREE"}),
        ),
        (
            Some("room"),
            json!({"action": "poll_open", "room_id": "rm_old_meeting"}),
        ),
    ] {
        assert!(composite_tool(&store, tool, false, "removed", input).contains(ROOM_ACTIONS));
    }
    composite_tool(
        &store,
        None,
        false,
        "post-channel",
        json!({"action": "post", "room_id": "rm_channel", "text": "still live"}),
    );
    assert_eq!(
        store.get_room("rm_old_meeting").unwrap().unwrap().head_seq,
        before
    );
    let read = immediate_room_wait(&store, &directory, "rm_old_meeting", None, None);
    assert!(
        !read.contains("meetings:") && read.contains("stage:"),
        "{read}"
    );
    immediate_room_wait(&store, &directory, "rm_old_meeting", Some(before), None);
    let snapshot = store.get_room("rm_old_meeting").unwrap().unwrap();
    assert_eq!(
        snapshot
            .members
            .iter()
            .find(|member| member.identity.session_id == "chair")
            .unwrap()
            .ack_cursor,
        before
    );
    assert!(
        immediate_room_wait(&store, &directory, "rm_channel", None, None).contains("still live")
    );
    let events = store
        .read_for_user(
            "rm_channel",
            &RoomIdentity::new("opencode", "chair"),
            &ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
        )
        .unwrap()
        .events;
    let invites = events
        .iter()
        .filter(|event| event.kind.as_str() == "invite")
        .collect::<Vec<_>>();
    assert_eq!(invites.len(), 1);
    assert!(
        invites[0].body["requestID"] == "old-invite:0",
        "{}",
        invites[0].body
    );
}

#[test]
fn meetings_off_pre_cutover_open_and_adjourned_fixtures() {
    let store = fresh_store("meeting_off");
    let directory = active_meeting(&store, "rm_open_fixture");
    let before = store.get_room("rm_open_fixture").unwrap().unwrap().head_seq;
    for action in ["invite", "join", "post", "leave", "adjourn"] {
        assert!(composite_tool(
            &store,
            Some("room"),
            false,
            action,
            json!({"action": action, "room_id": "rm_open_fixture"})
        )
        .contains(MEETINGS_NOT_SELECTED));
    }
    assert!(composite_tool(
        &store,
        Some("meeting"),
        false,
        "off",
        json!({"action": "create"})
    )
    .contains(MEETINGS_NOT_SELECTED));
    assert!(composite_tool(
        &store,
        Some("room"),
        true,
        "adjourn",
        json!({"action": "adjourn", "room_id": "rm_open_fixture"})
    )
    .contains("meeting adjourn"));
    let mut wait = caller_params();
    wait["tool"] = json!("meeting");
    wait["roomId"] = json!("rm_open_fixture");
    assert!(dispatch(Op::RoomsWaitStep, wait, &store, None, None)
        .unwrap()
        .value["rendered_text"]
        .as_str()
        .unwrap()
        .contains(MEETINGS_NOT_SELECTED));
    assert_eq!(
        store.get_room("rm_open_fixture").unwrap().unwrap().head_seq,
        before
    );
    immediate_room_wait(&store, &directory, "rm_open_fixture", None, None);
    immediate_room_wait(&store, &directory, "rm_open_fixture", Some(before), None);
    let snapshot = store.get_room("rm_open_fixture").unwrap().unwrap();
    assert_eq!(
        snapshot
            .members
            .iter()
            .find(|member| member.identity.session_id == "chair")
            .unwrap()
            .ack_cursor,
        before
    );
    active_meeting(&store, "rm_adjourned_fixture");
    let mut open = caller_params();
    open["roomId"] = json!("rm_adjourned_fixture");
    open["pollId"] = json!("pl_fixture");
    open["question"] = json!("Ready?");
    open["options"] = json!(["yes", "no"]);
    dispatch(Op::RoomsPollOpen, open, &store, None, None).unwrap();
    let mut adjourn = caller_params();
    adjourn["roomId"] = json!("rm_adjourned_fixture");
    adjourn["minutes"] = json!({"summary": "Historical minutes", "decisions": [], "actionItems": [], "openQuestions": []});
    dispatch(Op::RoomsAdjourn, adjourn, &store, None, None).unwrap();
    let read = immediate_room_wait(&store, &directory, "rm_adjourned_fixture", None, None);
    assert!(
        read.contains("minutes:")
            && read.contains("Historical minutes")
            && read.contains("poll_open")
            && read.contains("transcript:"),
        "{read}"
    );
    assert!(!read.contains("meetings:"), "{read}");
}

#[test]
fn meeting_actions_and_wait_refuse_channels_without_events() {
    let (store, path) = fresh_store_with_path("meeting_channel");
    crate::room_hub_test_support::attach(&store);
    let sent = composite_tool(
        &store,
        Some("room"),
        true,
        "channel",
        json!({"action": "create", "title": "channel", "invitees": []}),
    );
    assert!(sent.contains("rm_channel is being created"), "{sent}");
    crate::room_hub_test_support::make_local_fixture(&store, &path, "rm_channel");
    let head = store.get_room("rm_channel").unwrap().unwrap().head_seq;
    for action in [
        "signal",
        "poll_open",
        "poll_vote",
        "poll_close",
        "grant_stage",
        "release_stage",
        "agenda_advance",
        "adjourn",
    ] {
        let text = composite_tool(
            &store,
            Some("meeting"),
            true,
            action,
            json!({"action": action, "room_id": "rm_channel"}),
        );
        assert!(
            text.contains(&format!("meeting {action}")) && text.contains("requires a meeting room"),
            "{text}"
        );
    }
    let text = meeting_read(&store, "rm_channel");
    assert!(
        text.contains("meeting_wait requires a meeting room"),
        "{text}"
    );
    assert_eq!(
        store.get_room("rm_channel").unwrap().unwrap().head_seq,
        head
    );
    for action in [
        "create",
        "signal",
        "poll_open",
        "poll_vote",
        "poll_close",
        "grant_stage",
        "release_stage",
        "agenda_advance",
        "adjourn",
    ] {
        let text = composite_tool(
            &store,
            Some("meeting"),
            true,
            "missing",
            json!({"action": action}),
        );
        assert!(text.starts_with("Error: meeting"), "{text}");
    }
}

#[test]
fn composite_channel_posts_preserve_urgent_and_default_to_folded_broadcasts() {
    let (store, path) = fresh_store_with_path("composite_urgent");
    crate::room_hub_test_support::attach(&store);
    let sent = composite_tool(
        &store,
        Some("room"),
        false,
        "channel",
        json!({"action": "create", "title": "channel", "invitees": []}),
    );
    assert!(sent.contains("rm_channel is being created"), "{sent}");
    crate::room_hub_test_support::make_local_fixture(&store, &path, "rm_channel");
    for (call_id, urgent) in [("plain", None), ("urgent", Some(true))] {
        let mut input = json!({"action": "post", "room_id": "rm_channel", "text": "@all act now"});
        if let Some(value) = urgent {
            input["urgent"] = json!(value);
        }
        store.reset_room_event_rows_read();
        let text = composite_tool(&store, Some("room"), false, call_id, input);
        assert!(!text.starts_with("Error:"), "{text}");
        assert_eq!(
            store.room_event_rows_read(),
            0,
            "a channel post must not load room history during its mode or stage preflight"
        );
    }
    let events = store
        .read_for_user(
            "rm_channel",
            &RoomIdentity::new("opencode", "chair"),
            &ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
        )
        .unwrap()
        .events;
    let posts: Vec<_> = events
        .iter()
        .filter(|event| event.kind.as_str() == "post")
        .collect();
    assert_eq!(posts.len(), 2);
    assert_ne!(posts[0].body["urgent"].as_bool(), Some(true));
    assert_eq!(posts[1].body["urgent"], json!(true));
}

#[test]
fn agent_room_create_is_invite_only() {
    let (store, path) = fresh_store_with_path("agent_room_invite_only");
    crate::room_hub_test_support::attach(&store);
    for tool in [None, Some("room")] {
        let refused = composite_tool(
            &store,
            tool,
            false,
            "requested_open",
            json!({"action": "create", "title": "Open", "invitees": [], "join_policy": "open"}),
        );
        assert!(
            refused.contains("room does not take join_policy"),
            "{refused}"
        );
    }
    let sent = composite_tool(
        &store,
        Some("room"),
        false,
        "private",
        json!({"action": "create", "title": "Private", "invitees": []}),
    );
    assert!(sent.contains("rm_private is being created"), "{sent}");
    crate::room_hub_test_support::make_local_fixture(&store, &path, "rm_private");
    let mut join = caller_params();
    join["sessionId"] = json!("uninvited");
    join["roomId"] = json!("rm_private");
    let refused = dispatch(Op::RoomsJoin, join, &store, None, None).unwrap_err();
    assert_eq!(refused.code, "join_policy_denied");
}

#[test]
fn rooms_wire_refuses_external_invitees_by_parameter_name() {
    let store = fresh_store("retired-external-invitees");
    let external = json!({"external": {"harness": "opencode", "session_id": "raw"}});
    let mut create = caller_params();
    create["roomId"] = json!("rm_retired_external");
    create["title"] = json!("External invite refused");
    create["invitees"] = json!([external.clone()]);
    let mut invite = caller_params();
    invite["roomId"] = create["roomId"].clone();
    invite["invitee"] = external;
    for (operation, params) in [("create", create), ("invite", invite)] {
        let error = dispatch(
            Op::from_name(&format!("rooms.{operation}")).unwrap(),
            params,
            &store,
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(error.code, "invalid_request");
        assert!(error.message.contains("invitees do not take external"));
    }
    assert!(store.get_room("rm_retired_external").unwrap().is_none());
}

#[test]
fn composite_tools_refuse_removed_keys_actions_and_signal_values() {
    let store = fresh_store("removed_keys");
    for (action, key) in [
        ("adjourn", "minutes"),
        ("invite", "invitee"),
        ("create", "mode"),
        ("create", "chair_display_name"),
        ("create", "member_cap"),
    ] {
        let mut input = json!({"action": action});
        input[key] = json!("removed");
        let text = composite_tool(&store, Some("room"), true, "removed", input);
        assert!(
            text.contains(&format!("room does not take {key}. {action} takes:")),
            "{text}"
        );
    }
    for tool in ["room", "meeting"] {
        for key in [
            "lease_generation",
            "expected_lease_generation",
            "expected_generation",
            "ack_seq",
            "watermark_seq",
        ] {
            let mut input = json!({"action": "create"});
            input[key] = json!(99);
            assert!(composite_tool(&store, Some(tool), true, "removed", input)
                .contains(&format!("does not take {key}")));
        }
    }
    let item = composite_tool(
        &store,
        Some("room"),
        true,
        "item",
        json!({"action": "invite", "room_id": "none", "invitees": [{"session_id": "bare"}]}),
    );
    assert!(
        item.contains("An item takes: agent, agent_id, display_name, role"),
        "{item}"
    );
    for action in ["mute", "unmute"] {
        let text = composite_tool(
            &store,
            Some("room"),
            true,
            "removed",
            json!({"action": action}),
        );
        assert!(
            text.contains(&format!("unknown room action {action}")),
            "{text}"
        );
    }
    for (tool, input) in [
        (
            Some("room"),
            json!({"action": "create", "invitees": [{"external": {"session_id": "raw"}}]}),
        ),
        (
            Some("room"),
            json!({"action": "invite", "invitees": [{"external": {"session_id": "raw"}}]}),
        ),
        (
            None,
            json!({"action": "invite", "invitee": {"external": {"session_id": "raw"}}}),
        ),
    ] {
        let text = composite_tool(&store, tool, true, "removed", input);
        assert!(
            text.contains("invitees item does not take external"),
            "{text}"
        );
    }
    assert!(composite_tool(
        &store,
        Some("meeting"),
        true,
        "signal",
        json!({"action": "signal", "kind": "ACK_AGREE"})
    )
    .contains("REQUEST_STAGE, RAISE_WITHDRAW"));
}

#[test]
fn invite_fanout_replays_two_items_and_resumes_three_item_partial_failure() {
    let (store, path) = fresh_store_with_path("invite_fanout");
    crate::room_hub_test_support::attach(&store);
    for id in ["first", "second", "third"] {
        store.register_inbox_test_head(id, "opencode", id).unwrap();
    }
    let sent = composite_tool(
        &store,
        Some("room"),
        false,
        "two",
        json!({"action": "create", "title": "two", "invitees": []}),
    );
    assert!(sent.contains("rm_two is being created"), "{sent}");
    crate::room_hub_test_support::make_local_fixture(&store, &path, "rm_two");
    let two = json!({"action": "invite", "room_id": "rm_two", "invitees": [{"agent_id": "first"}, {"agent_id": "second"}]});
    assert_eq!(
        composite_tool(&store, Some("room"), false, "two-invite", two.clone()),
        "0: invited\n1: invited"
    );
    composite_tool(&store, Some("room"), false, "two-invite", two);
    let snapshot = store.get_room("rm_two").unwrap().unwrap();
    assert_eq!(snapshot.members.len(), 3);
    let read = store
        .read_for_user(
            "rm_two",
            &RoomIdentity::new("opencode", "chair"),
            &ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
        )
        .unwrap();
    let events = read
        .events
        .iter()
        .filter(|event| event.kind.as_str() == "invite")
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 2);
    for (index, event) in events.iter().enumerate() {
        assert!(
            event.body["requestID"] == format!("two-invite:{index}"),
            "{}",
            event.body
        );
    }
    let sent = composite_tool(
        &store,
        Some("room"),
        false,
        "three",
        json!({"action": "create", "title": "three", "invitees": []}),
    );
    assert!(sent.contains("rm_three is being created"), "{sent}");
    crate::room_hub_test_support::make_local_fixture(&store, &path, "rm_three");
    let three = json!({"action": "invite", "room_id": "rm_three", "invitees": [{"agent_id": "first"}, {"agent": "late-agent"}, {"agent_id": "third"}]});
    let text = composite_tool(&store, Some("room"), false, "three-invite", three.clone());
    assert!(
        text.starts_with("0: invited\n1: refused:") && text.ends_with("\n2: not attempted"),
        "{text}"
    );
    assert_eq!(
        store.get_room("rm_three").unwrap().unwrap().members.len(),
        2
    );
    let now = now_ms();
    store
        .create_agent_row(&CreateAgentRow {
            name: "late-agent".into(),
            tag: "room test".into(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: store.ensure_local_machine_binding().unwrap().machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: r#"{"server":"rooms-dispatch","session":"late","version":1}"#.into(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: now,
        })
        .unwrap();
    let text = composite_tool(&store, Some("room"), false, "three-invite", three);
    assert!(text.contains("1: invited\n2: invited"), "{text}");
    assert_eq!(
        store.get_room("rm_three").unwrap().unwrap().members.len(),
        4
    );
    let read = store
        .read_for_user(
            "rm_three",
            &RoomIdentity::new("opencode", "chair"),
            &ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
        )
        .unwrap();
    assert_eq!(
        read.events
            .iter()
            .filter(|event| event.kind.as_str() == "invite")
            .count(),
        3
    );
    // Joining and posting retain their call-id replay tokens too.
    let mut create = caller_params();
    create["roomId"] = json!("rm_joinable");
    create["title"] = json!("joinable");
    create["mode"] = json!("channel");
    create["joinPolicy"] = json!("open");
    create["invitees"] = json!([]);
    seed_local_create(&store, create, None);
    let before_join = store.get_room("rm_joinable").unwrap().unwrap().head_seq;
    let mut join = caller_params();
    join["sessionId"] = json!("new-joiner");
    join["tool"] = json!("room");
    join["logicalCallId"] = json!("join-once");
    join["input"] = json!({"action": "join", "room_id": "rm_joinable"});
    dispatch(Op::RoomsTool, join.clone(), &store, None, None).unwrap();
    dispatch(Op::RoomsTool, join, &store, None, None).unwrap();
    let read = store
        .read_for_user(
            "rm_joinable",
            &RoomIdentity::new("opencode", "chair"),
            &ReadRoomInput {
                since_seq: before_join,
                limit: None,
            },
        )
        .unwrap();
    assert_eq!(
        read.events
            .iter()
            .filter(|event| event.kind.as_str() == "enter")
            .count(),
        1
    );
    let already = composite_tool(
        &store,
        Some("room"),
        false,
        "already",
        json!({"action": "invite", "room_id": "rm_two", "invitees": [{"agent_id": "first"}]}),
    );
    assert_eq!(already, "0: already member");
}

/// Read, acknowledge through the head, read again: the second read
/// serves nothing already acknowledged. Before the fix the pass after
/// the ack resumed from a scan cursor minted before the ack landed and
/// re-served the same window.
#[test]
fn an_acknowledged_window_is_not_served_again() {
    let store = fresh_store("wait_step_ack_then_read");
    let directory = active_meeting(&store, "rm_ack_read");
    for n in 0..6 {
        dispatch(
            Op::RoomsPost,
            json!({
                "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
                "roomId": "rm_ack_read", "text": format!("backlog post {n}")
            }),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    let first = immediate_room_wait(&store, &directory, "rm_ack_read", None, None);
    assert!(first.contains("backlog post 5"), "{first}");
    let head = store.get_room("rm_ack_read").unwrap().unwrap().head_seq;
    let second = immediate_room_wait(&store, &directory, "rm_ack_read", Some(head), None);
    assert!(
        !second.contains("backlog post"),
        "no acknowledged post is served again: {second}"
    );
    assert!(
        second.contains(&format!("no new posts since seq {head}")),
        "{second}"
    );

    // A new post after the ack is served, with the acknowledged posts
    // before it marked as already-read context (at most three).
    dispatch(
        Op::RoomsPost,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_ack_read", "text": "fresh post"
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    let third = immediate_room_wait(&store, &directory, "rm_ack_read", None, None);
    let (context, transcript) = third
        .split_once("\ntranscript:\n")
        .unwrap_or_else(|| panic!("{third}"));
    assert!(context.contains("context (already read"), "{third}");
    assert_eq!(context.matches("backlog post").count(), 3, "{third}");
    assert!(context.contains("backlog post 5"), "{third}");
    assert!(transcript.contains("fresh post"), "{third}");
    assert!(!transcript.contains("backlog post"), "{third}");
}

#[test]
fn room_wait_ack_retires_unclaimed_fold_and_a_later_post_delivers() {
    use cortexkit_role_agent_inbox::read::ItemState;
    use prefrontal_core_module::inbox::{family_a::CoreTemplates, render, scheduler::*};
    use prefrontal_core_store::inbox::*;

    struct Unobserved;
    impl InboxObserver for Unobserved {
        fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
            None
        }
    }

    for sweep in [false, true] {
        let (store, path) = fresh_store_with_path(if sweep {
            "ack_fold_sweep"
        } else {
            "ack_fold_claim"
        });
        let agent = "agent_9000000000000102";
        store
            .register_inbox_test_head(agent, "opencode", "member")
            .unwrap();
        let room = "rm_ack_fold";
        let directory = active_meeting(&store, room);
        let conn = Connection::open(&path).unwrap();
        // The meeting helper invites external sessions; bind this member to its registry head.
        conn.execute(
            "UPDATE room_members SET agent_id=?1 WHERE room_id=?2 AND session_id='member'",
            params![agent, room],
        )
        .unwrap();
        let target = InboxTarget::Head(agent.into());
        let post = |text: &str| {
            dispatch(
                Op::RoomsPost,
                json!({"harness":"opencode", "sessionId":"chair",
                    "callerDirectory":directory, "roomId":room, "text":format!("@all {text}"), "urgent":true}),
                &store,
                None,
                None,
            )
            .unwrap();
            let seq = store.get_room(room).unwrap().unwrap().head_seq;
            seq
        };
        let pending_fold = || {
            let folds: Vec<_> = store
                .inbox_pending_items(&target)
                .unwrap()
                .into_iter()
                .filter(|item| item.family == "room_post")
                .collect();
            assert_eq!(folds.len(), 1);
            folds.into_iter().next().unwrap()
        };
        let claim = |id: &str| {
            store
                .inbox_claim(&InboxClaim {
                    target: target.clone(),
                    candidate_ids: vec![id.into()],
                    trigger: ClaimTrigger::Wake,
                    expected_residence_epoch: 1,
                    observation: ActivityObservation {
                        boot_id: "boot".into(),
                        sequence: 1,
                        idle: true,
                        capabilities: json!({}),
                    },
                    ride_only_ids: vec![],
                    now_ms: i64::MAX / 2,
                })
                .unwrap()
        };

        post("already read first");
        let head = post("already read second");
        let old = pending_fold();
        assert!(old.attempt_id.is_none());
        let read = immediate_room_wait_as(&store, "member", &directory, room, None, None);
        assert!(read.contains("already read second"), "{read}");
        immediate_room_wait_as(&store, "member", &directory, room, Some(head), None);
        let snapshot = store.get_room(room).unwrap().unwrap();
        assert_eq!(
            snapshot
                .members
                .iter()
                .find(|m| m.agent_id.as_deref() == Some(agent))
                .unwrap()
                .ack_cursor,
            head
        );

        if sweep {
            // With no adapter or activity observation, only the pass's sweep can retire it.
            InboxScheduler::new(
                store.clone(),
                Arc::new(Unobserved),
                Arc::new(render::EmptyTemplateCatalog),
                Arc::new(NoFamilyRules),
            )
            .run_pass(i64::MAX / 2)
            .unwrap();
            assert_eq!(
                store.inbox_get(&old.item_id).unwrap().unwrap().state,
                ItemState::Retired
            );
        }
        assert!(matches!(claim(&old.item_id), ClaimReply::NothingClaimable));
        let retired = store.inbox_get(&old.item_id).unwrap().unwrap();
        assert_eq!(
            (retired.state, retired.retired_reason.as_deref()),
            (ItemState::Retired, Some("read_in_room"))
        );
        assert_eq!(
            conn.query_row::<i64, _, _>(
                "SELECT count(*) FROM inbox_attempt_member WHERE item_id=?1",
                [&old.item_id],
                |r| r.get(0)
            )
            .unwrap(),
            0
        );

        let later_seq = post("new unread post");
        let fresh = pending_fold();
        assert_ne!(fresh.item_id, old.item_id);
        let ClaimReply::Claimed(claimed) = claim(&fresh.item_id) else {
            panic!("later post must be claimable")
        };
        assert_eq!(
            claimed.folds[0]
                .posts
                .iter()
                .map(|p| p.seq)
                .collect::<Vec<_>>(),
            vec![later_seq]
        );
        let text = render::render_item(
            &claimed.items[0],
            Some(&claimed.folds[0]),
            render::RenderMode::Idle,
            &CoreTemplates::without_store(),
        )
        .unwrap();
        assert!(text.contains("new unread post"), "{text}");
        assert!(!text.contains("already read"), "{text}");
        assert_eq!(
            store
                .inbox_commit_bytes(&BytesCommit {
                    attempt_id: claimed.attempt.attempt_id.clone(),
                    members: vec![RenderedMember {
                        item_id: fresh.item_id.clone(),
                        kept: true,
                        render_failed: false,
                        counted_only: false
                    }],
                    bytes: text.into_bytes(),
                    bytes_hash: "hash".into(),
                    wire_request: json!({}),
                    named_unconfirmed: vec![],
                    ride_only_ids: vec![],
                    now_ms: i64::MAX / 2,
                })
                .unwrap(),
            BytesReply::Ready
        );
        assert!(store
            .inbox_mark_sending(&claimed.attempt.attempt_id, i64::MAX / 2)
            .unwrap());
        store
            .inbox_receipt(
                &claimed.attempt.attempt_id,
                &ReceiptOutcome::Landed,
                i64::MAX / 2,
            )
            .unwrap();
        assert_eq!(
            store.inbox_get(&fresh.item_id).unwrap().unwrap().state,
            ItemState::Landed
        );
        assert!(matches!(
            claim(&fresh.item_id),
            ClaimReply::NothingClaimable
        ));
    }
}

/// The one-line summary decision is the wake path's addressing, not a
/// second matcher: an `@` mention that differs from the registry name
/// only by non-ASCII case addresses the reader. Combining marks end
/// the shared mention span, a bare name without `@` does not address
/// the reader, and only direct replies
/// count even when their parent is outside the served window.
#[test]
fn addressed_posts_follow_the_wake_path_addressing_rules() {
    let (store, _path) = fresh_store_with_path("wait_step_addressing");
    let binding = store.ensure_local_machine_binding().unwrap();
    let reader_session = "addressing-reader";
    store
        .create_agent_row(&CreateAgentRow {
            name: "Zo\u{eb}".into(),
            tag: "room test".into(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: binding.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: format!(
                    r#"{{"server":"rooms-dispatch","session":"{reader_session}","version":1}}"#
                ),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    let directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    let room = "rm_addressing";
    seed_local_create(
        &store,
        json!({
            "harness": "opencode", "sessionId": reader_session, "callerDirectory": directory,
            "roomId": room, "mode": "channel", "title": "addressing",
            "invitees": [{"identity": {"harness": "opencode", "sessionId": "poster"}, "role": "member"}]
        }),
        None,
    );
    for session in [reader_session, "poster"] {
        dispatch(
            Op::RoomsEnter,
            json!({"harness": "opencode", "sessionId": session, "callerDirectory": directory, "roomId": room}),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    let reader = RoomIdentity::new("opencode", reader_session);
    let poster = RoomIdentity::new("opencode", "poster");
    // Channel posts are rate limited per author on the post clock, so
    // each post carries its own clock two seconds past the last.
    let mut clock = now_ms();
    let mut post = |author: &RoomIdentity, text: &str, reply: Option<i64>| {
        clock += 2_100;
        store
            .post(
                room,
                author,
                &RoomPostInput {
                    text: text.to_string(),
                    reply_to_seq: reply,
                    lease_generation: None,
                    send_id: None,
                    now: Some(clock),
                },
            )
            .unwrap()
            .head_seq
    };
    let question = post(&reader, "my question", None);
    let other_root = post(&poster, "unrelated topic", None);
    immediate_room_wait_as(&store, reader_session, &directory, room, None, None);
    let head = store.get_room(room).unwrap().unwrap().head_seq;
    immediate_room_wait_as(&store, reader_session, &directory, room, Some(head), None);

    let answer = post(&poster, "direct answer", Some(question));
    let follow_up = post(&poster, "follow-up in your thread", Some(answer));
    let upper = post(&poster, "@ZO\u{cb} upper-case non-ASCII mention", None);
    let decomposed = post(&poster, "@zoe\u{308} decomposed mention", None);
    let bare = post(&poster, "Zo\u{eb} bare name without an at sign", None);
    let elsewhere = post(
        &poster,
        "reply in a thread you never joined",
        Some(other_root),
    );
    for n in 0..20 {
        post(&poster, &format!("filler {n}"), None);
    }
    let text = immediate_room_wait_as(&store, reader_session, &directory, room, None, None);
    for seq in [answer, upper] {
        assert!(
            text.lines()
                .any(|line| line.starts_with(&format!("[{seq}] poster: "))
                    && line.ends_with(" [addresses you]")),
            "older post {seq} addresses the reader and gets a marked summary:\n{text}"
        );
    }
    for seq in [follow_up, decomposed, bare, elsewhere] {
        assert!(
            !text.contains(&format!("[{seq}]")),
            "older post {seq} does not address the reader and folds into the count:\n{text}"
        );
    }
    assert!(
        text.contains(&format!(
            "4 older unread posts (seq {follow_up}-{elsewhere}) not shown"
        )),
        "{text}"
    );
}

/// A channel backlog with forty old broadcasts must not turn a bounded
/// read into a historical dump. Paging still recovers every hidden body,
/// even after acknowledging the entire served backlog.
#[test]
fn room_wait_bounds_a_200_post_backlog_and_pages_hidden_posts_in_full() {
    let (store, db_path) = fresh_store_with_path("wait_step_broadcast_backlog");
    crate::room_hub_test_support::attach(&store);
    let binding = store.ensure_local_machine_binding().unwrap();
    store
        .create_agent_row(&CreateAgentRow {
            name: "BacklogReader".into(),
            tag: "room test".into(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: binding.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: r#"{"server":"rooms-dispatch","session":"chair","version":1}"#.into(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    let directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    let room = "rm_broadcast_backlog";
    let created = dispatch(
        Op::RoomsCreate,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": room, "mode": "channel", "title": "broadcast backlog",
            "invitees": [{"identity": {"harness": "opencode", "sessionId": "poster"}, "role": "member"}]
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(created.value["state"], "sending");
    crate::room_hub_test_support::make_local_fixture(&store, &db_path, room);
    for session in ["chair", "poster"] {
        dispatch(
            Op::RoomsEnter,
            json!({"harness": "opencode", "sessionId": session, "callerDirectory": directory, "roomId": room}),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    let before = store.get_room(room).unwrap().unwrap().head_seq;
    immediate_room_wait(&store, &directory, room, None, None);
    immediate_room_wait(&store, &directory, room, Some(before), None);
    let poster = RoomIdentity::new("opencode", "poster");
    let bodies = (0..200)
        .map(|n| {
            let mention = if (10..50).contains(&n) { "@all " } else { "" };
            format!(
                "{mention}backlog post {n}\nbody {n}: {}",
                "historical instruction ".repeat(20)
            )
        })
        .collect::<Vec<_>>();
    let clock = now_ms();
    for (n, body) in bodies.iter().enumerate() {
        store
            .post(
                room,
                &poster,
                &RoomPostInput {
                    text: body.clone(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: None,
                    now: Some(clock + (n as i64 + 1) * 2_100),
                },
            )
            .unwrap();
    }
    let head = before + 200;
    let text = immediate_room_wait(&store, &directory, room, None, None);
    let full = text
        .lines()
        .filter(|line| line.contains("] post poster: "))
        .count();
    assert_eq!(
        full, 20,
        "only the newest twenty posts may be whole:\n{text}"
    );
    let rows = text
        .lines()
        .filter(|line| line.contains("] poster: "))
        .collect::<Vec<_>>();
    assert_eq!(
        rows.len(),
        20,
        "only the newest twenty older addressed posts get rows:\n{text}"
    );
    for (n, body) in bodies.iter().enumerate() {
        let seq = before + n as i64 + 1;
        if n >= 180 {
            assert!(
                text.contains(&format!("[{seq}] post poster: {body}")),
                "{text}"
            );
        } else {
            assert!(
                !text.contains(&format!("body {n}:")),
                "no older body is dumped: {text}"
            );
            if (30..50).contains(&n) {
                assert!(
                    rows.contains(
                        &format!("[{seq}] poster: @all backlog post {n} [addresses you]").as_str()
                    ),
                    "{text}"
                );
            } else {
                assert!(
                    !text.contains(&format!("[{seq}]")),
                    "hidden post {seq} has no row: {text}"
                );
            }
        }
    }
    assert!(text.contains(&format!(
        "160 older unread posts (seq {}-{}) not shown; room_wait(room_id=\"{room}\", since_seq={}) pages them.",
        before + 1, before + 180, before + 1
    )), "the count and range exclude every rendered row: {text}");
    assert!(text.contains(&format!("ack_through={head}")), "{text}");
    let member = store
        .get_room(room)
        .unwrap()
        .unwrap()
        .members
        .into_iter()
        .find(|member| member.identity.session_id == "chair")
        .unwrap();
    assert_eq!(member.served_seq, head);
    assert_eq!(member.ack_cursor, before, "serving does not acknowledge");
    let caught_up = immediate_room_wait(&store, &directory, room, Some(head), None);
    assert!(
        caught_up.contains(&format!("no new posts since seq {head}")),
        "{caught_up}"
    );

    for start in (0..180).step_by(20) {
        let page = immediate_room_wait(
            &store,
            &directory,
            room,
            None,
            Some(before + start as i64 + 1),
        );
        assert_eq!(
            page.lines()
                .filter(|line| line.contains("] post poster: "))
                .count(),
            20,
            "{page}"
        );
        for (n, body) in bodies.iter().enumerate().skip(start).take(20) {
            assert!(
                page.contains(&format!("[{}] post poster: {body}", before + n as i64 + 1)),
                "paged bodies stay whole: {page}"
            );
        }
        assert!(
            !page.contains("older unread post") && !page.contains("[addresses you]"),
            "{page}"
        );
        assert!(
            page.contains(&format!(
                "page continues: room_wait(room_id=\"{room}\", since_seq={})",
                before + start as i64 + 21
            )),
            "{page}"
        );
    }
}

#[test]
fn room_wait_serves_the_newest_posts_across_a_3000_post_backlog() {
    let (store, db_path) = fresh_store_with_path("wait_step_long_backlog");
    let binding = store.ensure_local_machine_binding().unwrap();
    store
        .create_agent_row(&CreateAgentRow {
            name: "BacklogReader".into(),
            tag: "room test".into(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: binding.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: r#"{"server":"rooms-dispatch","session":"chair","version":1}"#.into(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    let directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .into_owned();
    let room = "rm_long_backlog";
    seed_local_create(
        &store,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": room, "mode": "channel", "title": "long backlog",
            "invitees": [{"identity": {"harness": "opencode", "sessionId": "poster"}, "role": "member"}]
        }),
        None,
    );
    immediate_room_wait(&store, &directory, room, None, None);
    let before = store.get_room(room).unwrap().unwrap().head_seq;
    immediate_room_wait(&store, &directory, room, Some(before), None);

    // Seed the transcript directly: posting rate limits and wake delivery
    // are unrelated to selecting a window from committed history.
    let connection = Connection::open(db_path).unwrap();
    connection.execute(
        "WITH RECURSIVE posts(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM posts WHERE n<3000)
         INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
         SELECT ?1,?2+n,'post','member','opencode','poster',
           json_object('text', CASE WHEN n=50 THEN '@BacklogReader deep mention' ELSE 'backlog post '||n END), n FROM posts",
        params![room, before],
    ).unwrap();
    // A sequence gap and a control event must not count as posts.
    let head = before + 3002;
    connection.execute(
        "INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
         VALUES (?1,?2,'signal','member','opencode','poster','{\"kind\":\"PASS\"}',3002)",
        params![room, head],
    ).unwrap();

    let newest = immediate_room_wait(&store, &directory, room, None, None);
    let expected_full = (2981..=3000)
        .map(|n| format!("[{}] post poster: backlog post {n}", before + n))
        .collect::<Vec<_>>();
    assert_eq!(
        newest
            .lines()
            .filter(|line| line.contains("] post poster: "))
            .collect::<Vec<_>>(),
        expected_full
    );
    assert!(
        newest.contains(&format!(
            "[{}] poster: @BacklogReader deep mention [addresses you]",
            before + 50
        )),
        "{newest}"
    );
    assert!(
        newest.contains(&format!(
            "2979 older unread posts (seq {}-{}) not shown",
            before + 1,
            before + 2980
        )),
        "{newest}"
    );
    assert!(newest.contains(&format!("served_seq: {head}")), "{newest}");
    assert!(newest.contains(&format!("ack_through={head}")), "{newest}");
    let page_at_head = immediate_room_wait(&store, &directory, room, None, Some(head));
    assert!(
        page_at_head.contains(&format!("no posts at or after seq {head}")),
        "{page_at_head}"
    );
    assert!(!page_at_head.contains("ack_through="), "{page_at_head}");
    assert!(
        !newest.contains("behind head by"),
        "nothing trails the offered head ack: {newest}"
    );

    let early_ack = before + 20;
    let page = immediate_room_wait(&store, &directory, room, None, Some(before + 1));
    let expected_page = (1..=20)
        .map(|n| format!("[{}] post poster: backlog post {n}", before + n))
        .collect::<Vec<_>>();
    assert_eq!(
        page.lines()
            .filter(|line| line.contains("] post poster: "))
            .collect::<Vec<_>>(),
        expected_page
    );
    assert!(!page.contains("ack_through="), "{page}");
    assert_eq!(room_member(&store, room, "chair").ack_cursor, before);
    let empty_page = immediate_room_wait(&store, &directory, room, Some(early_ack), Some(head + 1));
    assert!(
        empty_page.contains(&format!("no posts at or after seq {}", head + 1)),
        "{empty_page}"
    );
    assert_eq!(room_member(&store, room, "chair").ack_cursor, early_ack);

    let caught_up = immediate_room_wait(&store, &directory, room, Some(head), None);
    assert!(
        caught_up.contains(&format!("no new posts since seq {head}")),
        "{caught_up}"
    );
}

/// `sinceSeq` pages an older range in full even when it is already
/// acknowledged, and says where the page continues.
#[test]
fn since_seq_pages_an_older_range() {
    let store = fresh_store("wait_step_page");
    let directory = active_meeting(&store, "rm_page");
    let before = store.get_room("rm_page").unwrap().unwrap().head_seq;
    for n in 0..30 {
        dispatch(
            Op::RoomsPost,
            json!({
                "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
                "roomId": "rm_page", "text": format!("paged post {n}")
            }),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    let head = store.get_room("rm_page").unwrap().unwrap().head_seq;
    immediate_room_wait(&store, &directory, "rm_page", None, None);
    immediate_room_wait(&store, &directory, "rm_page", Some(head), None);
    let text = immediate_room_wait(&store, &directory, "rm_page", None, Some(before + 1));
    assert!(text.contains("paged post 0"), "{text}");
    assert!(text.contains("paged post 19"), "{text}");
    assert!(!text.contains("paged post 20"), "{text}");
    assert!(
        text.contains(&format!(
            "page continues: room_wait(room_id=\"rm_page\", since_seq={})",
            before + 21
        )),
        "{text}"
    );
}

#[test]
fn room_wait_since_seq_serves_local_posts_past_controls_and_reports_head() {
    let (store, db_path) = fresh_store_with_path("local_wait_page_head");
    let room = "rm_local_wait_page_head";
    let directory = prefrontal_test_support::scratch_root();
    let directory = directory.to_str().unwrap();
    seed_local_create(
        &store,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": room, "mode": "channel", "title": "local page head", "invitees": [],
        }),
        None,
    );
    immediate_room_wait(&store, directory, room, None, None);
    let old_head = store.get_room(room).unwrap().unwrap().head_seq;
    immediate_room_wait(&store, directory, room, Some(old_head), None);

    let conn = Connection::open(db_path).unwrap();
    let from = old_head + 1;
    let first_post = from + 20;
    let last_post = first_post + 1;
    let head = last_post + 1;
    conn.execute(
        "WITH RECURSIVE suffix(seq) AS (VALUES(?2) UNION ALL SELECT seq+1 FROM suffix WHERE seq<?5)
         INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
         SELECT ?1,seq,CASE WHEN seq BETWEEN ?3 AND ?4 THEN 'post' ELSE 'signal' END,
                'member','opencode','chair',
                CASE WHEN seq BETWEEN ?3 AND ?4 THEN '{\"text\":\"local range body\"}' ELSE '{\"kind\":\"PASS\"}' END,
                seq FROM suffix",
        params![room, from, first_post, last_post, head],
    ).unwrap();

    let text = immediate_room_wait(&store, directory, room, None, Some(from));
    for seq in [first_post, last_post] {
        assert!(
            text.contains(&format!("[{seq}] post chair: local range body")),
            "{text}"
        );
    }
    assert!(
        text.contains(&format!("page: posts {first_post}..={last_post}")),
        "{text}"
    );
    assert!(text.contains(&format!("head: {head}")), "{text}");
    assert!(
        !text.contains("ack_through=") && !text.contains("page continues"),
        "{text}"
    );
    let member = room_member(&store, room, "chair");
    assert_eq!(member.served_seq, last_post);
    assert_eq!(member.ack_cursor, old_head);
}

#[test]
fn room_wait_since_seq_empty_page_reports_head_not_persisted_member_cursors() {
    let name = "empty_page_after_reopen";
    let (store, db_path) = fresh_store_with_path(name);
    let room = "rm_empty_page_after_reopen";
    let directory = prefrontal_test_support::scratch_root();
    let directory = directory.to_str().unwrap();
    seed_local_create(
        &store,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": room, "mode": "channel", "title": "empty page", "invitees": [],
        }),
        None,
    );
    immediate_room_wait(&store, directory, room, None, None);

    let (ack, served, from, head) = (18_160, 21_989, 22_039, 22_040);
    // The visible head is a control event. The gap after the acknowledged
    // post leaves 3,864 newer posts, all before the requested sequence.
    Connection::open(&db_path)
        .unwrap()
        .execute(
            "WITH RECURSIVE suffix(seq) AS (VALUES(?2 + 15) UNION ALL SELECT seq+1 FROM suffix WHERE seq < ?3 - 1)
             INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
             SELECT ?1,seq,'post','member','opencode','chair','{\"text\":\"earlier post\"}',seq FROM suffix
             UNION ALL SELECT ?1,?2,'post','member','opencode','chair','{\"text\":\"acked post\"}',?2
             UNION ALL SELECT ?1,?4,'signal','member','opencode','chair','{\"kind\":\"PASS\"}',?4",
            params![room, ack, from, head],
        )
        .unwrap();
    store
        .read_room_wait_page(room, &RoomIdentity::new("opencode", "chair"), served, 1)
        .unwrap();
    dispatch(
        Op::RoomsAck,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": room, "ackSeq": ack, "watermarkSeq": ack,
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    drop(store);

    let store = open_test_store(name, &db_path);
    let member = room_member(&store, room, "chair");
    assert_eq!((member.ack_cursor, member.served_seq), (ack, served));

    let page = immediate_room_wait(&store, directory, room, None, Some(from));
    assert!(page.lines().any(|line| line == "head: 22040"), "{page}");
    assert!(
        page.lines()
            .any(|line| line == "no posts at or after seq 22039"),
        "{page}"
    );
    for label in [
        "served_seq:",
        "ack_cursor=",
        "signal_watermark=",
        "saved ack",
        "behind head by",
        "ack_through=",
        "page: posts",
        "page continues",
    ] {
        assert!(!page.contains(label), "unexpected {label}: {page}");
    }
    let after = room_member(&store, room, "chair");
    assert_eq!((after.ack_cursor, after.served_seq), (ack, served));
}

/// Enter and leave events the given session authored in a room, in
/// seq order: `true` for an enter, `false` for a leave.
fn presence_history(store: &SharedStore, room_id: &str, session: &str) -> Vec<bool> {
    use prefrontal_core::rooms::types::RoomEventKind;
    let identity = RoomIdentity::new("opencode", session);
    store
        .list_room_events(room_id)
        .unwrap()
        .into_iter()
        .filter(|event| matches!(event.kind, RoomEventKind::Enter | RoomEventKind::Leave))
        .filter(|event| event.author.as_member_key().as_ref() == Some(&identity))
        .map(|event| event.kind == RoomEventKind::Enter)
        .collect()
}

fn room_member(store: &SharedStore, room_id: &str, session: &str) -> RoomMemberRecord {
    store
        .get_room(room_id)
        .unwrap()
        .unwrap()
        .members
        .into_iter()
        .find(|member| member.identity.session_id == session)
        .unwrap()
}

/// A member who left a channel reads it without coming back: the
/// posts are served, the reply opens with the left-room notice, and
/// there is no enter event and no acknowledgement. Only join brings
/// the member back.
#[test]
fn room_wait_reads_a_left_channel_without_re_entering() {
    let (store, db_path) = fresh_store_with_path("wait_step_left_channel");
    crate::room_hub_test_support::attach(&store);
    let directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    let room = "rm_left_channel";
    let created = dispatch(
        Op::RoomsCreate,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": room, "mode": "channel", "title": "left channel",
            "invitees": [{"identity": {"harness": "opencode", "sessionId": "member"}, "role": "member"}]
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(created.value["state"], "sending");
    crate::room_hub_test_support::make_local_fixture(&store, &db_path, room);
    for session in ["chair", "member"] {
        dispatch(
            Op::RoomsEnter,
            json!({"harness": "opencode", "sessionId": session, "callerDirectory": directory, "roomId": room}),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    dispatch(
        Op::RoomsLeave,
        json!({"harness": "opencode", "sessionId": "member", "callerDirectory": directory, "roomId": room}),
        &store,
        None,
        None,
    )
    .unwrap();
    store
        .post(
            room,
            &RoomIdentity::new("opencode", "chair"),
            &RoomPostInput {
                text: "posted after you left".to_string(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: Some(now_ms()),
            },
        )
        .unwrap();
    let head = store.get_room(room).unwrap().unwrap().head_seq;
    let before = room_member(&store, room, "member");
    let board_before = store.get_room(room).unwrap().unwrap().board;
    assert_eq!(presence_history(&store, room, "member"), vec![true, false]);

    // Read twice, the second time asking to acknowledge everything.
    let first = immediate_room_wait_as(&store, "member", &directory, room, None, None);
    let second = immediate_room_wait_as(&store, "member", &directory, room, Some(head), None);

    for text in [&first, &second] {
        assert_eq!(
            text.lines().next(),
            Some(LEFT_ROOM_READ_NOTICE),
            "the reply opens with the left-room notice:\n{text}"
        );
    }
    assert!(first.contains("posted after you left"), "{first}");
    assert_eq!(
        presence_history(&store, room, "member"),
        vec![true, false],
        "reading appends no enter event"
    );
    let after = room_member(&store, room, "member");
    assert_eq!(after.ack_cursor, before.ack_cursor, "no acknowledgement");
    assert_eq!(after.rsvp, before.rsvp);
    assert!(store.room_member_has_left(room, &after).unwrap());
    let snapshot = store.get_room(room).unwrap().unwrap();
    assert!(!snapshot
        .entered_members
        .contains(&RoomIdentity::new("opencode", "member")));
    assert_eq!(
        snapshot.board, board_before,
        "reading leaves the board as it was"
    );

    dispatch(
        Op::RoomsJoin,
        json!({"harness": "opencode", "sessionId": "member", "callerDirectory": directory, "roomId": room}),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        presence_history(&store, room, "member"),
        vec![true, false, true]
    );
    let back = immediate_room_wait_as(&store, "member", &directory, room, None, None);
    assert_ne!(back.lines().next(), Some(LEFT_ROOM_READ_NOTICE), "{back}");
}

/// An invited channel member who never entered is still entered by
/// its first `room_wait`.
#[test]
fn room_wait_still_auto_enters_an_invited_member_who_never_entered() {
    let (store, db_path) = fresh_store_with_path("wait_step_invited_enter");
    crate::room_hub_test_support::attach(&store);
    let directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    let room = "rm_invited_enter";
    let created = dispatch(
        Op::RoomsCreate,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": room, "mode": "channel", "title": "invited enter",
            "invitees": [{"identity": {"harness": "opencode", "sessionId": "member"}, "role": "member"}]
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(created.value["state"], "sending");
    crate::room_hub_test_support::make_local_fixture(&store, &db_path, room);
    assert!(presence_history(&store, room, "member").is_empty());
    let text = immediate_room_wait_as(&store, "member", &directory, room, None, None);
    assert_ne!(text.lines().next(), Some(LEFT_ROOM_READ_NOTICE), "{text}");
    assert_eq!(presence_history(&store, room, "member"), vec![true]);
    assert!(store
        .get_room(room)
        .unwrap()
        .unwrap()
        .entered_members
        .contains(&RoomIdentity::new("opencode", "member")));
}

/// The same rule holds in a meeting: a member who left reads without
/// re-entering, and room(action="join") brings them back.
#[test]
fn room_wait_reads_a_left_meeting_without_re_entering_and_join_brings_the_member_back() {
    let (store, db_path) = fresh_store_with_path("wait_step_left_meeting");
    crate::room_hub_test_support::attach(&store);
    let room = "rm_left_meeting";
    let directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    // Three members over a quorum of two, so one of them may leave.
    let created = dispatch(
        Op::RoomsCreate,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": room, "title": "left meeting", "minQuorum": 2,
            "invitees": [
                {"identity": {"harness": "opencode", "sessionId": "member"}, "role": "member"},
                {"identity": {"harness": "opencode", "sessionId": "member-2"}, "role": "member"}
            ]
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(created.value["state"], "sending");
    crate::room_hub_test_support::make_local_fixture(&store, &db_path, room);
    for session in ["member", "member-2"] {
        dispatch(
            Op::RoomsRsvp,
            json!({"harness": "opencode", "sessionId": session, "callerDirectory": directory, "roomId": room, "rsvp": "accepted"}),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    for session in ["chair", "member", "member-2"] {
        dispatch(
            Op::RoomsEnter,
            json!({"harness": "opencode", "sessionId": session, "callerDirectory": directory, "roomId": room}),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    dispatch(
        Op::RoomsLeave,
        json!({"harness": "opencode", "sessionId": "member", "callerDirectory": directory, "roomId": room}),
        &store,
        None,
        None,
    )
    .unwrap();
    let text = immediate_room_wait_as(&store, "member", &directory, room, None, None);
    assert_eq!(text.lines().next(), Some(LEFT_ROOM_READ_NOTICE), "{text}");
    assert_eq!(presence_history(&store, room, "member"), vec![true, false]);

    dispatch(
        Op::RoomsJoin,
        json!({"harness": "opencode", "sessionId": "member", "callerDirectory": directory, "roomId": room}),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        presence_history(&store, room, "member"),
        vec![true, false, true]
    );
    let back = immediate_room_wait_as(&store, "member", &directory, room, None, None);
    assert_ne!(back.lines().next(), Some(LEFT_ROOM_READ_NOTICE), "{back}");
}

#[test]
fn wait_step_marks_mid_wait_starting_auto_enter_for_suppression() {
    let store = fresh_store("wait_step_starting");
    let directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    seed_local_create(
        &store,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_wait_starting", "title": "starting", "minQuorum": 3,
            "invitees": [
                {"identity": {"harness": "opencode", "sessionId": "member"}, "role": "member"},
                {"identity": {"harness": "opencode", "sessionId": "member-2"}, "role": "member"}
            ]
        }),
        None,
    );
    for member in ["member", "member-2"] {
        dispatch(
            Op::RoomsRsvp,
            json!({"harness": "opencode", "sessionId": member, "callerDirectory": directory, "roomId": "rm_wait_starting", "rsvp": "accepted"}),
            &store,
            None,
            None,
        ).unwrap();
    }
    let history = dispatch(
        Op::RoomsRead,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_wait_starting", "sinceSeq": 0, "limit": 500
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    let starting_seq = history.value["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["kind"] == "starting")
        .and_then(|event| event["seq"].as_i64())
        .unwrap();
    let first = dispatch(
        Op::RoomsWaitStep,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_wait_starting", "nowMs": 10_000, "budgetMs": 5,
            "deadlineMs": 10_005,
            "continuation": {"scanCursor": starting_seq - 1, "pendingEvents": [], "hasWaited": true, "attemptedLiveAutoEnter": false}
        }),
        &store,
        None,
        None,
    ).unwrap();
    assert_eq!(
        first.value["emitted_effects"][0]["operation"],
        "rooms.enter"
    );
    assert_eq!(first.value["continuation"]["suppressStarting"], true);
    let mut enter = first.value["emitted_effects"][0]["params"].clone();
    enter["harness"] = json!("opencode");
    enter["sessionId"] = json!("chair");
    enter["callerDirectory"] = json!(directory);
    dispatch(Op::RoomsEnter, enter, &store, None, None).unwrap();
    let second = dispatch(
        Op::RoomsWaitStep,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_wait_starting", "nowMs": 10_005, "budgetMs": 5,
            "deadlineMs": 10_005, "finish": true, "continuation": first.value["continuation"]
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    let starting_id = format!("event:{starting_seq}");
    assert!(!second.value["selected_ids"]
        .as_array()
        .unwrap()
        .iter()
        .any(|id| id.as_str() == Some(&starting_id)));
    assert!(second.value["rendered_text"]
        .as_str()
        .unwrap()
        .contains("meeting_started"));
}

#[test]
fn rotated_member_post_commits_and_returns_the_resolved_caller_member() {
    let (store, path) = fresh_store_with_path("rotated_post_caller");
    let binding = store.ensure_local_machine_binding().unwrap();
    let original_session = "rotated-post-session-a";
    let agent_id = store
        .create_agent_row(&CreateAgentRow {
            name: "Rotated Post Chair".into(),
            tag: "room test".into(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: binding.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: format!(
                    r#"{{"server":"rooms-dispatch","session":"{original_session}","version":1}}"#
                ),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id;
    let caller = |session: &str| {
        json!({
            "harness": "opencode",
            "sessionId": session,
            "callerDirectory": prefrontal_test_support::scratch_root().to_string_lossy().to_string(),
        })
    };
    let mut create = caller(original_session);
    create["roomId"] = json!("rm_rotated_post_caller");
    create["mode"] = json!("channel");
    create["title"] = json!("rotated post");
    create["invitees"] = json!([]);
    seed_local_create(&store, create, Some("route-a".into()));

    let rotated_session = "rotated-post-session-b";
    Connection::open(path)
        .unwrap()
        .execute(
            "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
            params![
                agent_id,
                format!(
                    r#"{{"server":"rooms-dispatch","session":"{rotated_session}","version":1}}"#
                )
            ],
        )
        .unwrap();
    // Channel posts require presence: enter first (from the rotated
    // session, which itself exercises rotated-caller resolution), then
    // post. Creation alone does not seat presence in a channel.
    let mut enter = caller(rotated_session);
    enter["roomId"] = json!("rm_rotated_post_caller");
    dispatch(Op::RoomsEnter, enter, &store, None, Some("route-b".into())).unwrap();
    let mut post = caller(rotated_session);
    post["roomId"] = json!("rm_rotated_post_caller");
    post["text"] = json!("committed after rotation");
    let out = dispatch(Op::RoomsPost, post, &store, None, Some("route-b".into())).unwrap();

    assert_eq!(out.value["snapshot"]["callerMember"]["agentId"], agent_id);
    assert_eq!(
        out.value["snapshot"]["callerMember"]["identity"]["sessionId"],
        original_session
    );
    assert_eq!(out.value["events"].as_array().unwrap().len(), 1);
    assert_eq!(
        store
            .list_room_events("rm_rotated_post_caller")
            .unwrap()
            .iter()
            .filter(|event| event.body["text"] == "committed after rotation")
            .count(),
        1
    );
}

#[test]
fn post_ignores_a_caller_supplied_timestamp() {
    let store = fresh_store("post_server_clock");
    let mut create = caller_params();
    create["roomId"] = json!("rm_post_server_clock");
    create["mode"] = json!("channel");
    create["title"] = json!("server clock");
    create["invitees"] = json!([]);
    seed_local_create(&store, create, None);

    let mut post = caller_params();
    post["roomId"] = json!("rm_post_server_clock");
    post["text"] = json!("clock-owned");
    post["now"] = json!(1);
    dispatch(Op::RoomsPost, post, &store, None, None).unwrap();

    let event = store
        .list_room_events("rm_post_server_clock")
        .unwrap()
        .into_iter()
        .find(|event| event.kind == prefrontal_core::rooms::types::RoomEventKind::Post)
        .unwrap();
    assert_ne!(event.created_at, 1);
}

#[test]
fn ack_retire_hint_uses_the_committed_served_clamp() {
    let store = fresh_store("ack_clamp");
    let mut create = caller_params();
    create["roomId"] = json!("rm_ack_clamp");
    create["title"] = json!("ack clamp");
    create["minQuorum"] = json!(1);
    create["invitees"] = json!([]);
    seed_local_create(&store, create, None);

    let mut enter = caller_params();
    enter["roomId"] = json!("rm_ack_clamp");
    dispatch(Op::RoomsEnter, enter, &store, None, None).unwrap();

    let mut read = caller_params();
    read["roomId"] = json!("rm_ack_clamp");
    read["sinceSeq"] = json!(0);
    let served = dispatch(Op::RoomsRead, read, &store, None, None)
        .unwrap()
        .value["servedSeq"]
        .as_i64()
        .unwrap();

    let mut ack = caller_params();
    ack["roomId"] = json!("rm_ack_clamp");
    ack["ackSeq"] = json!(i64::MAX);
    ack["watermarkSeq"] = json!(i64::MAX);
    let outcome = dispatch(Op::RoomsAck, ack, &store, None, None).unwrap();
    assert_eq!(outcome.retire_hint.unwrap().watermark_seq, served);
    assert_eq!(outcome.value["snapshot"]["members"][0]["ackCursor"], served);
}

#[test]
fn grant_stage_accepts_external_and_refuses_session_targets() {
    let store = fresh_store("addressed-grant-stage");
    let directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    seed_local_create(
        &store,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_addressed_grant", "title": "addressed stage", "minQuorum": 2,
            "invitees": [{
                 "identity": {"sessionId": "ext-stage", "harness": "opencode"},
                "role": "member"
            }]
        }),
        None,
    );
    dispatch(
        Op::RoomsRsvp,
        json!({
            "harness": "opencode", "sessionId": "ext-stage", "callerDirectory": directory,
            "roomId": "rm_addressed_grant", "rsvp": "accepted"
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    for session_id in ["chair", "ext-stage"] {
        dispatch(
            Op::RoomsEnter,
            json!({
                "harness": "opencode", "sessionId": session_id, "callerDirectory": directory,
                "roomId": "rm_addressed_grant"
            }),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    let external = dispatch(
        Op::RoomsGrantStage,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_addressed_grant",
            "target_external": {"session_id": "ext-stage", "harness": "opencode"},
            "expectedLeaseGeneration": 0
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(external.value["addressing"]["outcome"], "granted");
    dispatch(
        Op::RoomsReleaseStage,
        json!({
            "harness": "opencode", "sessionId": "ext-stage", "callerDirectory": directory,
            "roomId": "rm_addressed_grant", "reason": "rotate", "expectedGeneration": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    let retired = dispatch(
        Op::RoomsGrantStage,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_addressed_grant", "target_session_id": "ext-stage",
            "expectedLeaseGeneration": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap_err();
    assert!(retired.message.contains("target_session_id is retired"));
    assert!(retired.message.contains("target_agent"));
}

#[test]
fn grant_stage_follows_a_rotated_registered_member_by_agent_id() {
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };

    let store = fresh_store("rotated-grant-stage");
    let directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    seed_local_create(
        &store,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_rotated_grant", "title": "rotated stage", "minQuorum": 2,
            "invitees": [{"identity": {"harness": "opencode", "sessionId": "ses_before_flip"}, "role": "member"}]
        }),
        None,
    );
    dispatch(
        Op::RoomsRsvp,
        json!({
            "harness": "opencode", "sessionId": "ses_before_flip", "callerDirectory": directory,
            "roomId": "rm_rotated_grant", "rsvp": "accepted"
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    for session_id in ["chair", "ses_before_flip"] {
        dispatch(
            Op::RoomsEnter,
            json!({
                "harness": "opencode", "sessionId": session_id, "callerDirectory": directory,
                "roomId": "rm_rotated_grant"
            }),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    let machine = store.ensure_local_machine_binding().unwrap();
    let agent = store
        .create_agent_row(&CreateAgentRow {
            name: "Rotated Member".to_string(),
            tag: "rotated-member".to_string(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: r#"{"server":"local","session":"ses_after_flip","version":1}"#
                    .to_string(),
                epoch: 1,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    store
        .set_room_member_agent_id(
            "rm_rotated_grant",
            &RoomIdentity::new("opencode", "ses_before_flip"),
            Some(&agent.agent_id),
        )
        .unwrap();
    let grant = dispatch(
        Op::RoomsGrantStage,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_rotated_grant", "target_agent_id": agent.agent_id,
            "expectedLeaseGeneration": 0
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(grant.value["target"]["sessionId"], "ses_after_flip");
    assert_eq!(grant.value["addressing"]["outcome"], "granted");
}

#[test]
fn grant_replay_returns_the_original_wire_outcome() {
    let store = fresh_store("grant_replay");
    let caller_directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    seed_local_create(
        &store,
        json!({
            "harness": "opencode",
            "sessionId": "chair",
            "callerDirectory": caller_directory,
            "roomId": "rm_grant_replay",
            "title": "grant replay",
            "minQuorum": 2,
            "invitees": [{
                "identity": {"harness": "opencode", "sessionId": "member"},
                "role": "member"
            }]
        }),
        None,
    );
    dispatch(
        Op::RoomsRsvp,
        json!({
            "harness": "opencode",
            "sessionId": "member",
            "callerDirectory": caller_directory,
            "roomId": "rm_grant_replay",
            "rsvp": "accepted"
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    for session_id in ["chair", "member"] {
        dispatch(
            Op::RoomsEnter,
            json!({
                "harness": "opencode",
                "sessionId": session_id,
                "callerDirectory": caller_directory,
                "roomId": "rm_grant_replay"
            }),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    let grant_params = json!({
        "harness": "opencode",
        "sessionId": "chair",
        "callerDirectory": caller_directory,
        "roomId": "rm_grant_replay",
        "target": {"harness": "opencode", "sessionId": "member"},
        "sendId": "grant-send",
        "expectedLeaseGeneration": 0
    });
    let first = dispatch(
        Op::RoomsGrantStage,
        grant_params.clone(),
        &store,
        None,
        None,
    )
    .unwrap();
    let original_seq = first.value["grantSeq"].as_i64().unwrap();
    assert_eq!(first.value["generation"], 1);
    assert_eq!(first.value["deduped"], false);
    assert_eq!(first.value["target"]["sessionId"], "member");

    dispatch(
        Op::RoomsReleaseStage,
        json!({
            "harness": "opencode",
            "sessionId": "member",
            "callerDirectory": caller_directory,
            "roomId": "rm_grant_replay",
            "reason": "done",
            "expectedGeneration": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    let mut replay_params = grant_params;
    replay_params["expectedLeaseGeneration"] = json!(1);
    let replay = dispatch(Op::RoomsGrantStage, replay_params, &store, None, None).unwrap();
    assert_eq!(replay.value["grantSeq"], original_seq);
    assert_eq!(replay.value["generation"], 1);
    assert_eq!(replay.value["deduped"], true);
    assert!(replay.value["snapshot"]["stage"].is_null());
    assert_eq!(
        store
            .bus_room_announcements("rm_grant_replay")
            .unwrap()
            .len() as i64,
        replay.value["snapshot"]["headSeq"].as_i64().unwrap(),
        "a deduped replay appends and announces nothing"
    );
}

fn active_meeting(store: &SharedStore, room_id: &str) -> String {
    let directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    let chair = RoomIdentity::new("opencode", "chair");
    let mut input = CreateRoomInput::meeting(
        "active meeting",
        vec![prefrontal_core::rooms::RoomInviteeInput::member(
            "opencode", "member",
        )],
    );
    input.room_id = Some(room_id.into());
    input.min_quorum = Some(2);
    with_room_announce_context(
        &RoomAnnounceContext {
            caller: chair.clone(),
            caller_directory: directory.clone(),
        },
        || {
            store.create_room_with_events(&chair, &input).unwrap();
        },
    );
    dispatch(
        Op::RoomsRsvp,
        json!({
            "harness": "opencode", "sessionId": "member",
            "callerDirectory": directory, "roomId": room_id, "rsvp": "accepted"
        }),
        store,
        None,
        None,
    )
    .unwrap();
    for session_id in ["chair", "member"] {
        dispatch(
            Op::RoomsEnter,
            json!({
                "harness": "opencode", "sessionId": session_id,
                "callerDirectory": directory, "roomId": room_id
            }),
            store,
            None,
            None,
        )
        .unwrap();
    }
    directory
}

#[test]
fn read_wire_marks_seat_failed_actionable_from_the_hint_classifier() {
    let value = read_event_value(
        RoomKind::Meeting,
        RoomEventRecord {
            deliver: None,
            room_id: "rm_test".to_string(),
            seq: 170,
            kind: prefrontal_core::rooms::types::RoomEventKind::SeatFailed,
            author: prefrontal_core::rooms::types::RoomEventAuthor::System,
            lane: None,
            body: json!({ "reason": "provider_failed" }),
            created_at: 1,
        },
    )
    .unwrap();

    assert_eq!(value["kind"], "seat_failed");
    assert_eq!(value["actionable"], true);
}

fn assert_server_timestamp(out: &RoomDispatchResult, kind: &str) {
    let event = out.value["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["kind"] == kind)
        .unwrap_or_else(|| panic!("missing {kind} event in {:?}", out.value["events"]));
    assert_ne!(event["createdAt"], 1);
}

#[test]
fn signal_mutations_ignore_caller_clocks() {
    let store = fresh_store("signal_server_clock");
    let directory = active_meeting(&store, "rm_signal_clock");
    let signal = dispatch(
        Op::RoomsSignal,
        json!({
            "harness": "opencode", "sessionId": "member",
            "callerDirectory": directory, "roomId": "rm_signal_clock",
            "kind": "ACK", "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_server_timestamp(&signal, "signal");
}

#[test]
fn poll_mutations_ignore_caller_clocks() {
    let store = fresh_store("poll_server_clocks");
    let directory = active_meeting(&store, "rm_poll_clocks");
    let open = dispatch(
        Op::RoomsPollOpen,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_poll_clocks", "pollId": "clock-poll", "question": "Ready?",
            "options": ["yes", "no"], "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_server_timestamp(&open, "poll_open");
    let vote = dispatch(
        Op::RoomsPollVote,
        json!({
            "harness": "opencode", "sessionId": "member", "callerDirectory": directory,
            "roomId": "rm_poll_clocks", "pollId": "clock-poll", "option": "yes", "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_server_timestamp(&vote, "poll_vote");
    let close = dispatch(
        Op::RoomsPollClose,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_poll_clocks", "pollId": "clock-poll", "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_server_timestamp(&close, "poll_close");
}

#[test]
fn stage_mutations_ignore_caller_clocks() {
    let store = fresh_store("stage_server_clocks");
    let directory = active_meeting(&store, "rm_stage_clocks");
    let grant = dispatch(
        Op::RoomsGrantStage,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_stage_clocks", "target": {"harness": "opencode", "sessionId": "member"},
            "expectedLeaseGeneration": 0, "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_server_timestamp(&grant, "stage_grant");
    let release = dispatch(
        Op::RoomsReleaseStage,
        json!({
            "harness": "opencode", "sessionId": "member", "callerDirectory": directory,
            "roomId": "rm_stage_clocks", "reason": "done", "expectedGeneration": 1, "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_server_timestamp(&release, "stage_release");
}

#[test]
fn agenda_adjourn_and_ack_mutations_ignore_caller_clocks() {
    let store = fresh_store("lifecycle_server_clocks");
    let directory = active_meeting(&store, "rm_lifecycle_clocks");
    let agenda = dispatch(
        Op::RoomsAgendaAdvance,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_lifecycle_clocks", "item": "next", "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_server_timestamp(&agenda, "agenda_advance");
    let ack = dispatch(
        Op::RoomsAck,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_lifecycle_clocks", "ackSeq": 0, "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    let chair = ack.value["snapshot"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|member| member["identity"]["sessionId"] == "chair")
        .unwrap();
    assert_ne!(chair["updatedAt"], 1);
    let adjourn = dispatch(
        Op::RoomsAdjourn,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_lifecycle_clocks", "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_server_timestamp(&adjourn, "adjourn");
}

#[test]
fn rooms_decode_reports_unknown_keys_without_rejecting_them() {
    let params = json!({
        "harness": "opencode", "sessionId": "chair", "callerDirectory": "/tmp",
        "roomId": "rm_unknown", "text": "hello", "futureOption": true
    });
    assert_eq!(unknown_keys(Op::RoomsPost, &params), vec!["futureOption"]);
}

/// The list names the rooms in use, counts the rest, and `all` names every one.
#[test]
fn room_list_leaves_out_quiet_rooms_unless_all_is_asked() {
    let (store, path) = fresh_store_with_path("recent_rooms");
    let day = 24 * 60 * 60 * 1000;
    let now = now_ms();
    let invitee =
        json!({"identity": {"harness": "opencode", "sessionId": "helper"}, "role": "member"});
    for (room, invitees) in [
        ("rm_quiet", json!([])),
        ("rm_recent", json!([])),
        ("rm_unread", json!([invitee])),
    ] {
        let mut create = caller_params();
        create["roomId"] = json!(room);
        create["title"] = json!(room);
        create["mode"] = json!("channel");
        create["invitees"] = invitees;
        seed_local_create(&store, create, None);
        let mut post = caller_params();
        post["roomId"] = json!(room);
        if room == "rm_unread" {
            post["sessionId"] = json!("helper");
            dispatch(Op::RoomsEnter, post.clone(), &store, None, None).unwrap();
        }
        post["text"] = json!("a post");
        dispatch(Op::RoomsPost, post, &store, None, None).unwrap();
    }
    let db = rusqlite::Connection::open(&path).unwrap();
    // Every room and post is 20 days old, except one post 13 days old.
    db.execute("UPDATE rooms SET created_at=?1", [now - 20 * day])
        .unwrap();
    db.execute(
        "UPDATE room_events SET created_at=CASE room_id WHEN 'rm_recent' THEN ?1 ELSE ?2 END",
        [now - 13 * day, now - 20 * day],
    )
    .unwrap();
    let list = |input: Value| {
        let mut params = caller_params();
        params["tool"] = json!("room");
        params["nowMs"] = json!(now);
        params["input"] = input;
        dispatch(Op::RoomsTool, params, &store, None, None)
            .unwrap()
            .value["rendered_text"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let ids = |text: &str| {
        text.lines()
            .filter_map(|line| line.split(" · ").nth(1))
            .filter(|id| id.starts_with("rm_"))
            .map(str::to_owned)
            .collect::<std::collections::BTreeSet<_>>()
    };
    let recent = list(json!({"action": "list"}));
    assert_eq!(
        ids(&recent),
        ["rm_recent", "rm_unread"].map(str::to_owned).into(),
        "{recent}"
    );
    let left_out = recent.lines().last().unwrap();
    assert!(left_out.contains(" 1 "), "{left_out}");
    assert!(left_out.contains("all=true"), "{left_out}");
    let all = list(json!({"action": "list", "all": true}));
    assert_eq!(
        ids(&all),
        ["rm_quiet", "rm_recent", "rm_unread"]
            .map(str::to_owned)
            .into(),
        "{all}"
    );
    assert!(!all.contains("all=true"), "{all}");
}
