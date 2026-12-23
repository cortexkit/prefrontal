#![forbid(unsafe_code)]

//! Room and Board driver contracts. The retired host plugin called these
//! methods directly; a runner head uses the tools, which drive the same store
//! transitions. Keep the driver assertions here without granting a runner
//! access to the old management route.

use crate::{bind_identity_tests::initialized_handler_at, dispatch, CoreHandler};

use prefrontal_core::ask::store::AskStore;
use prefrontal_core::rooms::RoomStore;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use rusqlite::Connection;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::Duration;

const HARNESS: &str = "opencode";
// Board user asks are answered from the board owner's own bound route.
const MANAGEMENT_ROUTE_SESSION: &str = "session-1";

struct Rig {
    handler: CoreHandler,
    project_root: PathBuf,
    cadence: Vec<tokio::task::JoinHandle<()>>,
}

impl Rig {
    fn new() -> Self {
        let (handler, project_root) = initialized_handler_at();
        crate::room_hub_test_support::attach(&handler.state().unwrap().store);
        Self {
            handler,
            project_root,
            cadence: Vec::new(),
        }
    }

    fn core_store_path(&self) -> PathBuf {
        self.project_root.join("store.sqlite")
    }

    fn seed_head(&self, session: &str, role: AgentRole, workspace_id: Option<String>) -> String {
        let state = self.handler.state().unwrap();
        let store = &state.store;
        if let Some(agent) = store
            .agent_for_host_session(ResidenceHarness::OpenCode, session)
            .unwrap()
        {
            return agent;
        }
        let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
        store
            .create_agent_row(&CreateAgentRow {
                name: format!("Room {}", &blake3::hash(session.as_bytes()).to_hex()[..12]),
                tag: "room driver".into(),
                role,
                project_id: None,
                workspace_id,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id,
                    harness: ResidenceHarness::OpenCode,
                    epoch: 1,
                    state: ResidenceState::Live,
                    address_json: json!({"version":1,"server":"room-driver","session":session})
                        .to_string(),
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id
    }

    fn ensure_head(&self, session: &str) {
        self.seed_head(session, AgentRole::Assistant, None);
    }

    async fn op_as(&mut self, harness: &str, session: &str, method: &str, params: Value) -> Value {
        self.try_op_as(harness, session, method, params)
            .await
            .unwrap_or_else(|error| panic!("{method}: {error}"))
    }

    async fn try_op_as(
        &mut self,
        harness: &str,
        session: &str,
        method: &str,
        mut params: Value,
    ) -> Result<Value, Value> {
        let state = self.handler.state().unwrap();
        params["harness"] = json!(harness);
        if method.starts_with("rooms.") {
            params["sessionId"] = json!(session);
        } else {
            params["session"] = json!(session);
        }
        params["callerDirectory"] = json!(self.project_root);
        let result = if method.starts_with("rooms.") {
            dispatch::dispatch_room(method, params, &state.store, Some(&self.project_root), None)
                .map(|reply| reply.value)
        } else {
            dispatch::dispatch(method, params, &state.store, Some(&self.project_root))
        };
        let value = result.map_err(|error| json!({"code":error.code, "message":error.message}))?;
        if method != "rooms.create" {
            return Ok(value);
        }
        // These tests exercise the local deadline driver, including copies kept local by repair.
        let room = value["roomId"]
            .as_str()
            .expect("hub create reserved a room ID");
        crate::room_hub_test_support::make_local_fixture(
            &state.store,
            &self.core_store_path(),
            room,
        );
        Ok(json!({
            "snapshot": state.store.get_room(room).unwrap().unwrap(),
            "events": state.store.list_room_events(room).unwrap(),
        }))
    }

    async fn wait_for_recovery_event(&mut self, room_id: &str, kind: &str, reason: Option<&str>) {
        let (fast, slow, drains, recovery) = self.handler.state().unwrap().manager.spawn_cadence();
        self.cadence.extend([fast, slow, drains, recovery]);
        // A raw store read cannot advance deadlines as a room operation can.
        let db = Connection::open(self.core_store_path()).unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(35);
        loop {
            let recorded: bool = db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM room_events WHERE room_id=?1 AND kind=?2
                 AND (?3 IS NULL OR json_extract(body_json,'$.reason')=?3))",
                    rusqlite::params![room_id, kind, reason],
                    |row| row.get(0),
                )
                .unwrap();
            if recorded {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "room {room_id} recovery did not record {kind} ({reason:?})"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        for task in self.cadence.drain(..) {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        for task in self.cadence.drain(..) {
            task.abort();
        }
    }
}

fn identity(session: &str) -> Value {
    json!({ "harness": HARNESS, "sessionId": session })
}

fn invitee(session: &str) -> Value {
    json!({
        "identity": identity(session),
        "displayName": null,
        "role": "member",
        "lastRoute": null,
    })
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn with_caller(rig: &Rig, session: &str, mut params: Value) -> Value {
    let object = params
        .as_object_mut()
        .expect("rooms params must be an object");
    object.insert("harness".to_string(), Value::String(HARNESS.to_string()));
    object.insert("sessionId".to_string(), Value::String(session.to_string()));
    object.insert(
        "callerDirectory".to_string(),
        Value::String(rig.project_root.to_string_lossy().to_string()),
    );
    params
}

fn registered_invitee(rig: &Rig, invitee: &mut Value) {
    let Some(session) = invitee["identity"]["sessionId"].as_str() else {
        return;
    };
    rig.ensure_head(session);
    let agent: String = Connection::open(rig.core_store_path()).unwrap().query_row(
        "SELECT agent_id FROM agent WHERE residence_harness=?1 AND json_extract(residence_address_json,'$.session')=?2 AND terminal_reason IS NULL",
        rusqlite::params![HARNESS, session], |row| row.get(0),
    ).unwrap();
    // Registered hosts invite registry agents, not anonymous residence members.
    // A stage lease must resolve the same agent key as the invited member.
    let object = invitee.as_object_mut().unwrap();
    object.remove("identity");
    object.insert("agent_id".into(), json!(agent));
}

async fn room_op(rig: &mut Rig, session: &str, method: &str, mut params: Value) -> Value {
    // Room participants must be registered before they can be invited by agent ID.
    let mut hosted_sessions = vec![session.to_string()];
    if let Some(invitees) = params.get("invitees").and_then(Value::as_array) {
        hosted_sessions.extend(
            invitees
                .iter()
                .filter_map(|row| row["identity"]["sessionId"].as_str())
                .map(str::to_string),
        );
    }
    for hosted_session in hosted_sessions {
        rig.ensure_head(&hosted_session);
    }
    if let Some(invitees) = params.get_mut("invitees").and_then(Value::as_array_mut) {
        for invitee in invitees {
            registered_invitee(rig, invitee);
        }
    }
    if let Some(invitee) = params.get_mut("invitee") {
        registered_invitee(rig, invitee);
    }
    let params = with_caller(rig, session, params);
    rig.op_as(HARNESS, session, method, params).await
}

async fn try_room_op(
    rig: &mut Rig,
    session: &str,
    method: &str,
    params: Value,
) -> Result<Value, Value> {
    let params = with_caller(rig, session, params);
    rig.try_op_as(HARNESS, session, method, params).await
}

// Room creation also sends lifecycle notices. Require the expected event text so
// a starting notice still in flight cannot satisfy the terminal-event assertion.

async fn read_room(rig: &mut Rig, session: &str, room_id: &str) -> Value {
    room_op(
        rig,
        session,
        "rooms.read",
        json!({ "roomId": room_id, "sinceSeq": 0, "limit": null }),
    )
    .await
}

async fn drain_and_ack_room(rig: &mut Rig, session: &str, room_id: &str) -> i64 {
    let read = read_room(rig, session, room_id).await;
    let served_seq = read["servedSeq"].as_i64().expect("servedSeq should be i64");
    room_op(
        rig,
        session,
        "rooms.ack",
        json!({ "roomId": room_id, "ackSeq": served_seq, "watermarkSeq": null }),
    )
    .await;
    served_seq
}

fn snapshot_state(value: &Value) -> &str {
    value["snapshot"]["room"]["state"]
        .as_str()
        .expect("room state should be a string")
}

fn event_kind(event: &Value) -> &str {
    event["kind"]
        .as_str()
        .expect("event kind should be a string")
}

fn last_event(read: &Value) -> &Value {
    read["events"].as_array().unwrap().last().unwrap()
}

fn board_cell<'a>(board: &'a Value, session: &str) -> &'a Value {
    board["board"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["identity"]["sessionId"] == session)
        .unwrap_or_else(|| panic!("missing board cell for {session}: {board}"))
        .get("cell")
        .unwrap()
}

async fn create_active_two_person_room(
    rig: &mut Rig,
    room_id: &str,
    chair: &str,
    member: &str,
    now: i64,
    stage_timeout_ms: i64,
) {
    room_op(
        rig,
        chair,
        "rooms.create",
        json!({
            "roomId": room_id,
            "title": format!("room {room_id}"),
            "invitees": [invitee(member)],
            "minQuorum": 2,
            "stageTimeoutMs": stage_timeout_ms,
            "now": now,
        }),
    )
    .await;
    room_op(
        rig,
        member,
        "rooms.rsvp",
        json!({ "roomId": room_id, "rsvp": "accepted", "now": now + 1 }),
    )
    .await;
    room_op(
        rig,
        chair,
        "rooms.enter",
        json!({ "roomId": room_id, "lastRoute": null, "now": now + 2 }),
    )
    .await;
    let active = room_op(
        rig,
        member,
        "rooms.enter",
        json!({ "roomId": room_id, "lastRoute": null, "now": now + 3 }),
    )
    .await;
    assert_eq!(
        active["snapshot"]["room"]["state"], "active",
        "room should be active after both members enter"
    );
}

async fn create_active_three_person_room(
    rig: &mut Rig,
    room_id: &str,
    chair: &str,
    member: &str,
    spare: &str,
    now: i64,
) {
    room_op(
        rig,
        chair,
        "rooms.create",
        json!({
            "roomId": room_id,
            "title": format!("room {room_id}"),
            "invitees": [invitee(member), invitee(spare)],
            "minQuorum": 2,
            "now": now,
        }),
    )
    .await;
    for (session, at) in [(member, now + 1), (spare, now + 2)] {
        room_op(
            rig,
            session,
            "rooms.rsvp",
            json!({ "roomId": room_id, "rsvp": "accepted", "now": at }),
        )
        .await;
    }
    for (session, at) in [(chair, now + 3), (member, now + 4), (spare, now + 5)] {
        room_op(
            rig,
            session,
            "rooms.enter",
            json!({ "roomId": room_id, "lastRoute": null, "now": at }),
        )
        .await;
    }
}

#[tokio::test]
async fn poll_lifecycle_vote_read_and_send_id_dedupe() {
    let mut rig = Rig::new();
    let room_id = "room_wire_poll";
    let base = now_ms();
    create_active_two_person_room(
        &mut rig,
        room_id,
        "poll_wire_chair",
        "poll_wire_member",
        base,
        300_000,
    )
    .await;

    let opened = room_op(
        &mut rig,
        "poll_wire_chair",
        "rooms.poll_open",
        json!({
            "roomId": room_id,
            "pollId": "pl_wire",
            "question": "Ship?",
            "options": ["Ship it", "Hold"],
            "now": base + 10,
        }),
    )
    .await;
    assert_eq!(event_kind(last_event(&opened)), "poll_open");
    assert_eq!(opened["snapshot"]["openPoll"]["pollId"], "pl_wire");

    drain_and_ack_room(&mut rig, "poll_wire_chair", room_id).await;
    let first_vote = room_op(
        &mut rig,
        "poll_wire_member",
        "rooms.poll_vote",
        json!({
            "roomId": room_id,
            "pollId": "pl_wire",
            "option": "Ship it",
            "sendId": "vote-wire-1",
            "now": base + 20,
        }),
    )
    .await;
    assert_eq!(event_kind(last_event(&first_vote)), "poll_vote");
    let vote_seq = last_event(&first_vote)["seq"].as_i64().unwrap();
    let page = read_room(&mut rig, "poll_wire_chair", room_id).await;
    assert_eq!(last_event(&page)["seq"].as_i64(), Some(vote_seq));

    let retry = room_op(
        &mut rig,
        "poll_wire_member",
        "rooms.poll_vote",
        json!({
            "roomId": room_id,
            "pollId": "pl_wire",
            "option": "Ship it",
            "sendId": "vote-wire-1",
            "now": base + 21,
        }),
    )
    .await;
    assert!(retry["events"].as_array().unwrap().is_empty());
    assert_eq!(retry["snapshot"]["headSeq"].as_i64(), Some(vote_seq));

    let closed = room_op(
        &mut rig,
        "poll_wire_chair",
        "rooms.poll_close",
        json!({ "roomId": room_id, "pollId": "pl_wire", "now": base + 5_030 }),
    )
    .await;
    assert_eq!(event_kind(last_event(&closed)), "poll_close");
    assert!(closed["snapshot"]["openPoll"].is_null());
    assert_eq!(
        last_event(&closed)["body"]["tally"]["options"][0]["voters"][0],
        "poll_wire_member"
    );

    // Channel polls remain a driver contract; the meeting tool cannot open them.
    let room_id = "rm_channel_poll_vote_hint";
    let base = base + 10_000;
    create_active_channel(&mut rig, room_id, "vote_author", "vote_recipient", base).await;
    room_op(
        &mut rig,
        "vote_author",
        "rooms.poll_open",
        json!({
            "roomId": room_id,
            "pollId": "pl_channel_hint",
            "question": "Ship?",
            "options": ["yes", "no"],
            "now": base + 10,
        }),
    )
    .await;
    drain_and_ack_room(&mut rig, "vote_recipient", room_id).await;
    let vote = room_op(
        &mut rig,
        "vote_author",
        "rooms.poll_vote",
        json!({
            "roomId": room_id,
            "pollId": "pl_channel_hint",
            "option": "yes",
            "sendId": "channel-vote-hint",
            "now": base + 20,
        }),
    )
    .await;
    let vote_seq = last_event(&vote)["seq"].as_i64().unwrap();
    let page = read_room(&mut rig, "vote_recipient", room_id).await;
    assert_eq!(last_event(&page)["seq"].as_i64(), Some(vote_seq));
}

#[tokio::test]
async fn poll_vote_survives_leave_before_close_mutation_proof() {
    let mut rig = Rig::new();
    let room_id = "room_wire_vote_leave_close";
    let chair = "vote_leave_chair";
    let voter = "vote_leave_voter";
    let spare = "vote_leave_spare";
    create_active_three_person_room(&mut rig, room_id, chair, voter, spare, now_ms()).await;

    room_op(
        &mut rig,
        chair,
        "rooms.poll_open",
        json!({
            "roomId": room_id,
            "pollId": "poll_vote_leave_close",
            "question": "Count the durable vote?",
            "options": ["yes", "no"],
        }),
    )
    .await;
    room_op(
        &mut rig,
        voter,
        "rooms.poll_vote",
        json!({
            "roomId": room_id,
            "pollId": "poll_vote_leave_close",
            "option": "yes",
        }),
    )
    .await;
    room_op(&mut rig, voter, "rooms.leave", json!({ "roomId": room_id })).await;
    let closed = room_op(
        &mut rig,
        chair,
        "rooms.poll_close",
        json!({ "roomId": room_id, "pollId": "poll_vote_leave_close" }),
    )
    .await;
    let close = closed["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event_kind(event) == "poll_close")
        .expect("poll close event");
    assert_eq!(close["body"]["tally"]["options"][0]["count"], 1);
    assert_eq!(close["body"]["tally"]["options"][0]["voters"][0], voter);
}

#[tokio::test]
async fn full_meeting_lifecycle_uses_room_driver_transitions() {
    let mut rig = Rig::new();
    let room_id = "room_wire_full";
    let chair = "rooms_chair";
    let members = ["rooms_a", "rooms_b", "rooms_c"];
    let base = now_ms();

    let created = room_op(
        &mut rig,
        chair,
        "rooms.create",
        json!({
            "roomId": room_id,
            "title": "wire lifecycle",
            "invitees": members.iter().map(|member| invitee(member)).collect::<Vec<_>>(),
            "minQuorum": 4,
            "now": base,
        }),
    )
    .await;
    assert!(
        created["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| event_kind(e) == "rsvp"),
        "create should append the chair's accepted RSVP event"
    );

    assert_eq!(
        created["snapshot"]["members"].as_array().unwrap().len(),
        4,
        "create should invite the three members plus the chair"
    );
    let extra_invite = room_op(
        &mut rig,
        chair,
        "rooms.invite",
        json!({ "roomId": room_id, "invitee": invitee("rooms_observer"), "now": base + 5 }),
    )
    .await;
    assert!(
        extra_invite["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| event_kind(e) == "invite"),
        "rooms.invite should append an invite event"
    );
    // The automatic runner RSVP only accepts. The driver still understands
    // a declined invitation from older callers.
    room_op(
        &mut rig,
        "rooms_observer",
        "rooms.rsvp",
        json!({ "roomId": room_id, "rsvp": "declined", "now": base + 6 }),
    )
    .await;

    for (i, member) in members.iter().enumerate() {
        let rsvp = room_op(
            &mut rig,
            member,
            "rooms.rsvp",
            json!({ "roomId": room_id, "rsvp": "accepted", "now": base + 20 + i as i64 }),
        )
        .await;
        if *member == "rooms_c" {
            assert_eq!(
                rsvp["snapshot"]["room"]["state"], "active",
                "final RSVP should activate a fully answered room"
            );
            assert!(rsvp["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| event_kind(e) == "meeting_started"));
        }
    }

    let started = read_room(&mut rig, chair, room_id).await;
    assert_eq!(snapshot_state(&started), "active");
    assert!(
        started["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| event_kind(e) == "starting"),
        "rooms.read should surface the driver-appended starting event"
    );
    assert!(started["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| event_kind(e) == "meeting_started"));

    for (i, session) in [chair, members[0], members[1]].iter().enumerate() {
        let entered = room_op(
            &mut rig,
            session,
            "rooms.enter",
            json!({ "roomId": room_id, "lastRoute": null, "now": base + 40 + i as i64 }),
        )
        .await;
        assert!(
            entered["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| event_kind(e) == "enter"),
            "each enter should append an enter event"
        );
    }
    let entered = room_op(
        &mut rig,
        members[2],
        "rooms.enter",
        json!({ "roomId": room_id, "lastRoute": null, "now": base + 50 }),
    )
    .await;
    assert_eq!(entered["snapshot"]["room"]["state"], "active");
    assert!(entered["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| event_kind(e) == "enter"));

    let signal = room_op(
        &mut rig,
        members[0],
        "rooms.signal",
        json!({ "roomId": room_id, "kind": "REQUEST_STAGE", "note": null, "now": base + 60 }),
    )
    .await;
    assert!(signal["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| event_kind(e) == "signal"));
    let board = room_op(&mut rig, chair, "rooms.board", json!({ "roomId": room_id })).await;
    assert_eq!(
        board_cell(&board, members[0])["floorRequest"],
        true,
        "REQUEST_STAGE should stick on the board"
    );

    let grant = room_op(
        &mut rig,
        chair,
        "rooms.grant_stage",
        json!({ "roomId": room_id, "target": identity(members[0]), "now": base + 70 }),
    )
    .await;
    let generation = grant["snapshot"]["stage"]["generation"].as_i64().unwrap();
    assert_eq!(generation, 1, "first grant has generation 1");

    let post = room_op(
        &mut rig,
        members[0],
        "rooms.post",
        json!({ "roomId": room_id, "text": "proposal", "replyToSeq": null, "leaseGeneration": generation, "now": base + 80 }),
    )
    .await;
    assert!(post["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| event_kind(e) == "post"));

    let released = room_op(
        &mut rig,
        members[0],
        "rooms.release_stage",
        json!({ "roomId": room_id, "reason": "done", "now": base + 90 }),
    )
    .await;
    assert!(
        released["snapshot"]["stage"].is_null(),
        "release_stage should clear the stage lease"
    );

    room_op(
        &mut rig,
        members[1],
        "rooms.signal",
        json!({ "roomId": room_id, "kind": "REQUEST_STAGE", "now": base + 95 }),
    )
    .await;
    let adjourned = room_op(
        &mut rig,
        chair,
        "rooms.adjourn",
        json!({
            "roomId": room_id,
            "minutes": {
                "summary": "agreed on the wire contract",
                "decisions": [{ "text": "serve closeout state", "pollId": "pl_close" }],
                "actionItems": [{ "title": "render minutes", "assignee": "rooms_b", "workItemId": "wi_closeout" }],
                "openQuestions": ["when should history prune?"]
            },
            "now": base + 100,
        }),
    )
    .await;
    assert_eq!(adjourned["snapshot"]["room"]["state"], "adjourned");

    let read = read_room(&mut rig, chair, room_id).await;
    assert_eq!(snapshot_state(&read), "adjourned");
    assert_eq!(
        last_event(&read)["body"]["minutes"]["summary"],
        "agreed on the wire contract"
    );
    assert_eq!(
        read["snapshot"]["minutes"]["summary"],
        "agreed on the wire contract"
    );
    assert_eq!(
        read["snapshot"]["minutes"]["decisions"][0]["text"],
        "serve closeout state"
    );
    assert!(read["snapshot"]["raiseQueue"]
        .as_array()
        .unwrap()
        .is_empty());
    assert_eq!(
        read["snapshot"]["unservedAtAdjourn"][0]["member"],
        identity(members[1])
    );
    assert!(read["snapshot"]["stage"].is_null());
}

#[tokio::test]
async fn convened_room_post_refusal_is_typed_and_unrecorded() {
    let mut rig = Rig::new();
    let room_id = "room_wire_post_refusal";
    let chair = "post_refusal_chair";
    let base = now_ms();
    room_op(
        &mut rig,
        chair,
        "rooms.create",
        json!({
            "roomId": room_id,
            "title": "wire post refusal",
            "invitees": [invitee("post_refusal_member")],
            "minQuorum": 2,
            "now": base,
        }),
    )
    .await;
    let before = read_room(&mut rig, chair, room_id).await;
    let events_before = before["events"].as_array().unwrap().len();

    let error = try_room_op(
        &mut rig,
        chair,
        "rooms.post",
        json!({ "roomId": room_id, "text": "opening statement", "now": base + 1 }),
    )
    .await
    .expect_err("a convened room must refuse posts with a typed error");
    assert_eq!(error["code"], "invalid_state");
    let message = error["message"].as_str().unwrap();
    assert!(message.contains("state convened"));
    assert!(message.contains("room_wait"));
    assert!(message.ends_with("your post was NOT recorded"));

    let after = read_room(&mut rig, chair, room_id).await;
    assert_eq!(after["events"].as_array().unwrap().len(), events_before);
    assert!(!after["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|event| event_kind(event) == "post"));
}

// Registry recovery runs at startup and blocks in place, which needs the
// multi-threaded runtime production uses.
#[tokio::test(flavor = "multi_thread")]
async fn recovery_sweep_fires_stage_timeout_without_client_ops() {
    let mut rig = Rig::new();
    let room_id = "room_wire_timeout";
    let base = now_ms();
    create_active_two_person_room(
        &mut rig,
        room_id,
        "timeout_chair",
        "timeout_member",
        base,
        5,
    )
    .await;
    let granted = room_op(
        &mut rig,
        "timeout_chair",
        "rooms.grant_stage",
        json!({ "roomId": room_id, "target": identity("timeout_member"), "now": base + 10 }),
    )
    .await;
    assert_eq!(
        granted["snapshot"]["stage"]["holder"]["sessionId"],
        "timeout_member"
    );

    rig.wait_for_recovery_event(room_id, "stage_release", Some("timeout"))
        .await;
    let read = read_room(&mut rig, "timeout_chair", room_id).await;
    assert!(
        read["snapshot"]["stage"].is_null(),
        "recovery sweep should clear the timed-out stage"
    );
    assert!(
        read["events"].as_array().unwrap().iter().any(|event| {
            event_kind(event) == "stage_release" && event["body"]["reason"] == "timeout"
        }),
        "transcript should include a timeout stage_release from the sweep"
    );
}

#[tokio::test]
async fn quarantine_cancelled_room_persists_cancel() {
    let mut rig = Rig::new();
    // Both heads have runner residences before room creation enqueues notices.
    for session in ["quarantine_chair", "quarantine_member"] {
        rig.ensure_head(session);
    }
    let room_id = "room_wire_quarantine";
    let base_now = now_ms();
    create_active_two_person_room(
        &mut rig,
        room_id,
        "quarantine_chair",
        "quarantine_member",
        base_now,
        300_000,
    )
    .await;

    let db = rig.core_store_path();
    rusqlite::Connection::open(&db)
        .unwrap_or_else(|e| panic!("open rooms store sqlite {}: {e}", db.display()))
        .execute(
            "UPDATE rooms SET test_extra_due_stage_releases = ?2 WHERE room_id = ?1",
            rusqlite::params![room_id, 9_i64],
        )
        .expect("seed forced due transitions");

    // The third cap failure commits cancelled{reason:quarantined} while returning
    // an error. The room must still wake participants because due-deadline scans
    // will never select a terminal quarantined room again.
    for expected in ["driver_cap_exceeded", "driver_cap_exceeded", "quarantined"] {
        let err = try_room_op(
            &mut rig,
            "quarantine_chair",
            "rooms.ack",
            json!({ "roomId": room_id, "ackSeq": 0, "watermarkSeq": null, "now": base_now + 100 }),
        )
        .await
        .expect_err("forced driver cap should surface as a typed error");
        assert_eq!(
            err["code"], expected,
            "dispatch error code should preserve the store code"
        );
    }

    let conn = rusqlite::Connection::open(&db)
        .unwrap_or_else(|e| panic!("open rooms store sqlite {}: {e}", db.display()));
    let state: String = conn
        .query_row(
            "SELECT state FROM rooms WHERE room_id = ?1",
            rusqlite::params![room_id],
            |row| row.get(0),
        )
        .unwrap();
    let (kind, reason): (String, String) = conn
        .query_row(
            "SELECT kind, json_extract(body_json, '$.reason') FROM room_events WHERE room_id = ?1 ORDER BY seq DESC LIMIT 1",
            rusqlite::params![room_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, "cancelled");
    assert_eq!(kind, "cancelled");
    assert_eq!(reason, "quarantined");
}

#[tokio::test]
async fn lifecycle_event_committed_before_op_error_is_still_persisted() {
    let mut rig = Rig::new();
    // Both heads have runner residences before room creation enqueues notices.
    for session in ["error_delivery_chair", "error_delivery_member"] {
        rig.ensure_head(session);
    }
    let room_id = "room_wire_error_delivery";
    let base_now = now_ms();
    create_active_two_person_room(
        &mut rig,
        room_id,
        "error_delivery_chair",
        "error_delivery_member",
        base_now,
        300_000,
    )
    .await;
    // The expired deadline commits an adjourn event before the post validates and
    // returns a terminal error; reading the room must still show the committed
    // transition, even though no successful post receipt was returned.

    let db = rig.core_store_path();
    rusqlite::Connection::open(&db)
        .unwrap_or_else(|e| panic!("open rooms store sqlite {}: {e}", db.display()))
        .execute(
            "UPDATE rooms SET meeting_started_at = ?2, max_meeting_lifetime_ms = ?3 WHERE room_id = ?1",
            rusqlite::params![room_id, 1_i64, 1_i64],
        )
        .expect("make the active room immediately exceed max lifetime");

    let err = try_room_op(
        &mut rig,
        "error_delivery_chair",
        "rooms.post",
        json!({ "roomId": room_id, "text": "too late", "now": base_now + 100 }),
    )
    .await
    .expect_err("the op should see the terminal state committed by the deadline driver");
    assert_eq!(err["code"], "terminal");

    let read = read_room(&mut rig, "error_delivery_chair", room_id).await;
    assert_eq!(snapshot_state(&read), "adjourned");
    assert_eq!(last_event(&read)["kind"], "adjourn");
}

async fn create_active_channel(
    rig: &mut Rig,
    room_id: &str,
    author: &str,
    recipient: &str,
    now: i64,
) {
    room_op(
        rig,
        author,
        "rooms.create",
        json!({
            "roomId": room_id,
            "mode": "channel",
            "joinPolicy": "invite_only",
            "title": format!("channel {room_id}"),
            "invitees": [{
                "identity": identity(recipient),
                "displayName": "Recipient",
                "role": "member",
                "lastRoute": null,
            }],
            "now": now,
        }),
    )
    .await;
    room_op(
        rig,
        recipient,
        "rooms.enter",
        json!({ "roomId": room_id, "now": now + 1 }),
    )
    .await;
}

async fn activate_meeting_with_accepted_absent_members(
    rig: &mut Rig,
    room_id: &str,
    base: i64,
) -> i64 {
    let chair = "meeting_wake_chair";
    let entered = "meeting_wake_entered";
    let absent = "meeting_wake_absent";
    room_op(
        rig,
        chair,
        "rooms.create",
        json!({
            "roomId": room_id,
            "title": "Absent member wake",
            "invitees": [invitee(entered), invitee(absent)],
            "minQuorum": 2,
            "entryGraceMs": 1_000,
            "now": base,
        }),
    )
    .await;
    room_op(
        rig,
        entered,
        "rooms.rsvp",
        json!({ "roomId": room_id, "rsvp": "accepted", "now": base + 1 }),
    )
    .await;
    let active = room_op(
        rig,
        absent,
        "rooms.rsvp",
        json!({ "roomId": room_id, "rsvp": "accepted", "now": base + 2 }),
    )
    .await;
    assert_eq!(snapshot_state(&active), "active");
    active["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event_kind(event) == "meeting_started")
        .and_then(|event| event["seq"].as_i64())
        .expect("the final RSVP should start the meeting")
}

#[tokio::test]
async fn grant_stage_refuses_absent_target_mutation_proof() {
    let mut rig = Rig::new();
    let room_id = "room_wire_grant_absent";
    activate_meeting_with_accepted_absent_members(&mut rig, room_id, now_ms()).await;

    let error = try_room_op(
        &mut rig,
        "meeting_wake_chair",
        "rooms.grant_stage",
        json!({ "roomId": room_id, "target": identity("meeting_wake_absent") }),
    )
    .await
    .expect_err("an accepted member who never entered cannot receive the stage");
    assert_eq!(error["code"], "target_not_present");
    assert!(error["message"].as_str().unwrap().contains("not_entered"));

    room_op(
        &mut rig,
        "meeting_wake_entered",
        "rooms.enter",
        json!({ "roomId": room_id }),
    )
    .await;
    let granted = room_op(
        &mut rig,
        "meeting_wake_chair",
        "rooms.grant_stage",
        json!({ "roomId": room_id, "target": identity("meeting_wake_entered") }),
    )
    .await;
    assert_eq!(
        granted["snapshot"]["stage"]["holder"]["sessionId"],
        "meeting_wake_entered"
    );
}

#[tokio::test]
async fn board_flow_refuses_chat_and_is_atomic_folded_and_answered_through_the_ask_row() {
    let mut rig = Rig::new();
    let session = MANAGEMENT_ROUTE_SESSION;
    let caller_directory = rig.project_root.to_string_lossy().to_string();
    let agent = rig.seed_head(
        session,
        AgentRole::WorkspaceHead,
        Some("board-workspace".into()),
    );
    // Primary registration and Board.ask are compatibility contracts at this
    // layer; runner heads use Board state and the separate ask tool.
    let registered = rig
        .op_as(
            "opencode",
            session,
            "board.register_primary",
            json!({
                "harness": "opencode",
                "session": session,
                "callerDirectory": caller_directory,
            }),
        )
        .await;
    assert_eq!(registered["applied"], json!(true));
    let board_params = |mut value: Value| {
        let object = value.as_object_mut().unwrap();
        object.insert("harness".to_string(), json!("opencode"));
        object.insert("session".to_string(), json!(session));
        object.insert(
            "callerDirectory".to_string(),
            json!(caller_directory.clone()),
        );
        value
    };

    let chat_error = rig
        .try_op_as(
            "opencode",
            session,
            "board.post",
            board_params(json!({
                "lane": "chat",
                "text": "A retired chat write",
                "sendId": "board-chat-refusal-1",
            })),
        )
        .await
        .expect_err("the retired chat lane must refuse writes");
    assert_eq!(chat_error["code"], "chat_lane_retired");
    assert!(chat_error["message"]
        .as_str()
        .is_some_and(|message| message.contains("chat lane is retired")));

    let first_status = rig
        .op_as(
            "opencode",
            session,
            "board.post",
            board_params(json!({
                "lane": "status",
                "blockType": "status",
                "props": { "text": "first" },
                "blockId": "status",
                "sendId": "board-status-1",
            })),
        )
        .await;
    let second_status = rig
        .op_as(
            "opencode",
            session,
            "board.post",
            board_params(json!({
                "lane": "status",
                "blockType": "status",
                "props": { "text": "second" },
                "blockId": "status",
                "sendId": "board-status-2",
            })),
        )
        .await;
    assert!(second_status["seq"].as_i64() > first_status["seq"].as_i64());

    let malformed_lane = rig
        .try_op_as(
            "opencode",
            session,
            "board.update",
            board_params(json!({ "ops": [{ "op": "lane", "lane": {} }] })),
        )
        .await
        .expect_err("lane writes teach all required fields at once");
    let malformed_message = malformed_lane["message"].as_str().unwrap();
    for field in ["title", "status", "items"] {
        assert!(
            malformed_message.contains(field),
            "missing {field}: {malformed_message}"
        );
    }
    assert!(malformed_message.contains("expected shape"));

    let missing_wait = rig
        .try_op_as(
            "opencode",
            session,
            "board.update",
            board_params(json!({ "ops": [
                { "op": "lane", "lane": {
                    "title": "invalid release", "status": "waiting for answer",
                    "items": [{ "text": "read operator answer", "state": "blocked",
                        "wait": { "ref": "ask:ask_absent" } }]
                } }
            ] })),
        )
        .await
        .expect_err("a flow wait must name an existing ask, not a fabricated target");
    assert_eq!(missing_wait["code"], "invalid_request");
    assert!(missing_wait["message"]
        .as_str()
        .unwrap()
        .contains("unknown wait.ref"));
    let unchanged = rig
        .op_as(
            "opencode",
            session,
            "board.state",
            json!({ "agentId":agent, "includeRetired": false }),
        )
        .await;
    assert_eq!(unchanged["servedSeq"], second_status["seq"]);
    assert_eq!(unchanged["laneBlocks"], json!([]));

    let asked = rig
        .op_as(
            "opencode",
            session,
            "board.ask",
            board_params(json!({
                "sendId": "board-ask-1",
                "question": "May I proceed?",
                "context": "The e2e flow needs a durable answer.",
                "whyItMatters": "This proves the Board reads the ask row.",
                "reversibility": 0.9,
                "materialDamage": false,
                "blocking": false,
            })),
        )
        .await;
    let request_id = asked["requestID"].as_str().unwrap().to_string();

    let lane_created = rig.op_as("opencode", session, "board.update", board_params(json!({
        "ops": [{
            "op": "lane",
            "lane": {
                "title": "release",
                "status": "waiting for answer",
                "items": std::iter::once(json!({
                    "text": "read operator answer",
                    "state": "blocked",
                    "wait": { "ref": format!("ask:{request_id}"), "since_ms": 1 }
                })).chain((1..25).map(|i| json!({"text":format!("slice {i}"),"state":"done"}))).collect::<Vec<_>>()
            }
        }]
    })))
        .await;
    let lane_id = lane_created["results"][0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(lane_id.starts_with("ln_"));

    let lane_state = rig
        .op_as(
            "opencode",
            session,
            "board.state",
            json!({ "agentId":agent, "includeRetired": false }),
        )
        .await;
    let lane = &lane_state["laneBlocks"][0];
    assert_eq!(lane["id"], lane_id);
    assert_eq!(
        lane["items"].as_array().unwrap().len(),
        25,
        "the board state carries every slice"
    );
    assert_eq!(lane["items"][0]["wait"]["ref_state"], "pending");
    assert_ne!(lane["items"][0]["wait"]["since_ms"], 1);

    let asked_replay = rig
        .op_as(
            "opencode",
            session,
            "board.ask",
            board_params(json!({
                "sendId": "board-ask-1",
                "question": "May I proceed?",
                "context": "The e2e flow needs a durable answer.",
                "whyItMatters": "This proves the Board reads the ask row.",
                "reversibility": 0.9,
                "materialDamage": false,
                "blocking": false,
            })),
        )
        .await;
    assert_eq!(asked_replay, asked);
    let before_answer = rig
        .op_as(
            "opencode",
            session,
            "board.state",
            json!({ "agentId":agent, "includeRetired": false }),
        )
        .await;
    let head_before_answer = before_answer["servedSeq"].as_i64().unwrap();

    rig.handler
        .state()
        .unwrap()
        .store
        .persist_answer(&request_id, "Proceed", now_ms())
        .unwrap();
    let answered = rig
        .op_as(
            "opencode",
            session,
            "board.state",
            json!({ "agentId":agent, "includeRetired": false }),
        )
        .await;
    assert_eq!(answered["servedSeq"].as_i64(), Some(head_before_answer));
    let blocks = answered["blocks"].as_array().unwrap();
    let status = blocks
        .iter()
        .find(|block| block["blockId"] == "status")
        .unwrap();
    assert_eq!(status["props"]["text"], "second");
    let ask = blocks.iter().find(|block| block["kind"] == "ask").unwrap();
    assert_eq!(ask["props"]["status"], "answered");
    assert_eq!(ask["props"]["answer"], "Proceed");
    assert_eq!(
        answered["laneBlocks"][0]["items"][0]["wait"]["ref_state"],
        "terminal"
    );

    let retired = rig
        .op_as(
            "opencode",
            session,
            "board.retire",
            board_params(json!({
                "blockId": "status",
                "sendId": "board-retire-1",
            })),
        )
        .await;
    let retire_replay = rig
        .op_as(
            "opencode",
            session,
            "board.retire",
            board_params(json!({
                "blockId": "status",
                "sendId": "board-retire-1",
            })),
        )
        .await;
    assert_eq!(retire_replay, retired);
    let final_state = rig
        .op_as(
            "opencode",
            session,
            "board.state",
            json!({ "agentId":agent, "includeRetired": false }),
        )
        .await;
    assert!(final_state["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .all(|block| block["blockId"] != "status"));

    rig.op_as(
        "opencode",
        session,
        "board.update",
        board_params(json!({ "ops": [{ "op": "retire_lane", "id": lane_id }] })),
    )
    .await;
    let no_lanes = rig
        .op_as(
            "opencode",
            session,
            "board.state",
            json!({ "agentId":agent, "includeRetired": false }),
        )
        .await;
    assert_eq!(no_lanes["laneBlocks"], json!([]));
}

async fn activate_hand_meeting(rig: &mut Rig, room_id: &str, chair: &str, raiser: &str) {
    let base = now_ms();
    room_op(
        rig,
        chair,
        "rooms.create",
        json!({
            "roomId": room_id,
            "title": "Chair hand wake",
            "invitees": [invitee(raiser)],
            "minQuorum": 2,
            "now": base,
        }),
    )
    .await;
    let activated = room_op(
        rig,
        raiser,
        "rooms.rsvp",
        json!({ "roomId": room_id, "rsvp": "accepted", "now": base + 1 }),
    )
    .await;
    assert_eq!(snapshot_state(&activated), "active");
    room_op(
        rig,
        chair,
        "rooms.enter",
        json!({ "roomId": room_id, "now": base + 2 }),
    )
    .await;
    room_op(
        rig,
        raiser,
        "rooms.enter",
        json!({ "roomId": room_id, "now": base + 3 }),
    )
    .await;
}

// Registry recovery runs at startup and blocks in place, which needs the
// multi-threaded runtime production uses.
#[tokio::test(flavor = "multi_thread")]
async fn queued_hand_deadline_extends_once_then_adjourns_over_driver_mutation_proof() {
    let mut rig = Rig::new();
    let room_id = "rm_meeting_hand_deadline";
    let chair = "hand_deadline_chair";
    let raiser = "hand_deadline_raiser";
    activate_hand_meeting(&mut rig, room_id, chair, raiser).await;
    room_op(
        &mut rig,
        raiser,
        "rooms.signal",
        json!({ "roomId": room_id, "kind": "REQUEST_STAGE" }),
    )
    .await;

    let db = rig.core_store_path();
    let conn = rusqlite::Connection::open(&db).unwrap();
    let adjourn_window_ms = 300_000_i64;
    let expired_anchor = now_ms().saturating_sub(adjourn_window_ms + 1);
    conn.execute(
        "UPDATE rooms
            SET adjourn_deadline_anchor_at = ?2, adjourn_deadline_ms = ?3,
                next_driver_at = 1
          WHERE room_id = ?1",
        rusqlite::params![room_id, expired_anchor, adjourn_window_ms],
    )
    .unwrap();
    drop(conn);

    rig.wait_for_recovery_event(room_id, "minutes", Some("adjourn_deadline_extension"))
        .await;
    let extended = read_room(&mut rig, chair, room_id).await;
    assert_eq!(snapshot_state(&extended), "active");
    let extension = extended["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["body"]["reason"] == "adjourn_deadline_extension")
        .expect("the first expiry should append a durable extension marker");
    assert_eq!(
        extension["body"]["queuedHands"][0]["raiser"]["sessionId"],
        raiser
    );
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute(
        "UPDATE room_events
            SET created_at = 1, body_json = json_set(body_json, '$.extendedUntil', 1)
          WHERE room_id = ?1 AND kind = 'minutes'
            AND json_extract(body_json, '$.reason') = 'adjourn_deadline_extension'",
        [room_id],
    )
    .unwrap();
    conn.execute(
        "UPDATE rooms SET next_driver_at = 1 WHERE room_id = ?1",
        [room_id],
    )
    .unwrap();
    drop(conn);

    rig.wait_for_recovery_event(room_id, "adjourn", None).await;
    let adjourned = read_room(&mut rig, chair, room_id).await;
    assert_eq!(snapshot_state(&adjourned), "adjourned");
    let adjourn = adjourned["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event_kind(event) == "adjourn")
        .expect("the second expiry should adjourn");
    assert_eq!(
        adjourn["body"]["minutes"]["unservedHands"][0]["raiser"]["sessionId"],
        raiser
    );
}
