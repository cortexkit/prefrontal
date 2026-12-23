use super::*;
use prefrontal_core::rooms::{CreateRoomInput, InviteRoomInput, JoinPolicy, RoomInviteeInput};
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::bus_outbox::{with_room_announce_context, RoomAnnounceContext};

const PROBE_ROOM: &str = "rm_probe_scratch";
const REAL_ROOM: &str = "rm_probe_real";
const LEGACY_ROOM: &str = "rm_probe_legacy_mix";
const PROBE_NAME: &str = "TRIALPROBE-B";
const PROBE_PROJECT: &str = "pj-probe";

struct Fixture {
    handler: CoreHandler,
    route: RouteContext,
    probe: String,
}

impl Fixture {
    async fn new() -> Self {
        let (handler, route) = session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        let machine = state.store.ensure_local_machine_binding().unwrap();
        let probe = state
            .store
            .create_agent_row(&CreateAgentRow {
                name: PROBE_NAME.into(),
                tag: PROBE_NAME.to_lowercase(),
                role: AgentRole::Head,
                project_id: Some(PROBE_PROJECT.into()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: json!({"version":1,"server":"srv","session":"ses_trial_probe"})
                        .to_string(),
                    epoch: 1,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        let chair = RoomIdentity::new("opencode", "ses_trial_probe");
        let mut input = CreateRoomInput::meeting("Scratch room", vec![]);
        input.room_id = Some(PROBE_ROOM.into());
        input.mode = RoomKind::Channel;
        input.join_policy = JoinPolicy::Open;
        input.chair_agent_id = Some(probe.clone());
        state.store.create_room_with_events(&chair, &input).unwrap();
        seed_operator_room(&state, REAL_ROOM, RoomKind::Channel);

        // A room seated before this agent became a probe still reaches the post backstop.
        input.room_id = Some(LEGACY_ROOM.into());
        let mut person = RoomInviteeInput::member("ck-operator", "operator");
        person.role = RoomMemberRole::Human;
        input.invitees.push(person);
        with_room_announce_context(
            &RoomAnnounceContext {
                caller: chair.clone(),
                caller_directory: String::new(),
            },
            || state.store.create_room_with_events(&chair, &input),
        )
        .unwrap();
        let db = rusqlite::Connection::open(route.route_origin_path.join("store.sqlite")).unwrap();
        db.execute(
            "INSERT INTO agent_placement (project_id,workspace_id,roots_json) VALUES (?1,'probe-scratch','[]')",
            [PROBE_PROJECT],
        )
        .unwrap();
        db.execute(
            "INSERT INTO runner_head_probe_retry (agent_id,binding_json,threads) VALUES (?1,'{}',0)",
            [&probe],
        )
        .unwrap();
        Self {
            handler,
            route,
            probe,
        }
    }

    fn call(&self, method: &str, params: Value) -> Value {
        exchange(
            &self.handler,
            &operator_phone_route(&self.route),
            method,
            params,
        )
    }

    fn assert_refused(&self, sample: &Value) {
        assert_eq!(sample["error"]["code"], "forbidden", "{sample}");
        assert_eq!(
            sample["error"]["detail"],
            json!({
                "reason":"probe_room_mix", "probe":PROBE_NAME, "probe_agent_id":self.probe,
            })
        );
    }
}

#[tokio::test]
async fn probe_room_mix_refuses_inviting_a_probe_to_a_real_room() {
    let fixture = Fixture::new().await;
    let state = fixture.handler.state().unwrap();
    let before = state.store.get_room(REAL_ROOM).unwrap().unwrap().head_seq;
    let params = json!({"roomId":REAL_ROOM,"invitee":{"agent":PROBE_NAME},"sendId":"probe-invite"});
    let local = fixture.call("rooms.invite", params.clone());
    fixture.assert_refused(&local);
    assert_eq!(fixture.call("rooms.invite", params), local);
    let after = state.store.get_room(REAL_ROOM).unwrap().unwrap();
    assert_eq!(after.head_seq, before);
    assert_eq!(after.members.len(), 1);
}

#[tokio::test]
async fn probe_room_mix_refuses_inviting_an_outsider_to_a_probe_room() {
    let fixture = Fixture::new().await;
    let state = fixture.handler.state().unwrap();
    let outsider = seed_room_invitee_agent(&state, "Real", "ses_real");
    let mut seat = RoomInviteeInput::member("opencode", "ses_real");
    seat.agent_id = Some(outsider);
    let chair = RoomIdentity::new("opencode", "ses_trial_probe");
    let before = state.store.get_room(PROBE_ROOM).unwrap().unwrap().head_seq;
    let error = with_room_announce_context(
        &RoomAnnounceContext {
            caller: chair.clone(),
            caller_directory: String::new(),
        },
        || {
            state.store.invite_with_events(
                PROBE_ROOM,
                &chair,
                &InviteRoomInput {
                    invitee: seat,
                    request_id: None,
                    now: None,
                },
            )
        },
    )
    .unwrap_err();
    assert_eq!(error.error.code.as_str(), "forbidden");
    assert!(error.error.message.contains(PROBE_NAME));
    let after = state.store.get_room(PROBE_ROOM).unwrap().unwrap();
    assert_eq!(after.head_seq, before);
    assert_eq!(after.members.len(), 1);
}

pub(super) async fn samples() -> Vec<(&'static str, Value)> {
    let fixture = Fixture::new().await;
    let state = fixture.handler.state().unwrap();
    let mut create = CreateRoomInput::meeting("Shared real room", vec![]);
    create.mode = RoomKind::Channel;
    create.room_id = Some("rm_probe_shared_real".into());
    attach_hub(&state.store);
    state
        .store
        .admit_room_create(&RoomIdentity::new("opencode", "ses_room_host"), &create)
        .unwrap();
    assert_eq!(echo(&state, &fixture.route), HubIntake::Applied);
    // The inviting computer may still have the probe marker after a move.
    state
        .store
        .inbox_test_mark_not_live(&fixture.probe)
        .unwrap();
    let remote_box = "abcdef0123456789abcdef0123456789";
    state
        .store
        .record_entorhinal_residence(
            &prefrontal_core_store::entorhinal_residence::EntorhinalResidence {
                agent_id: fixture.probe.clone(),
                status: "held_elsewhere".into(),
                holder: Some(remote_box.into()),
                holder_box: Some(remote_box.into()),
                holder_name: None,
                epoch: 1,
                observed_at_ms: prefrontal_base::bus::time::now_ms(),
            },
        )
        .unwrap();
    let cases = [
        (
            "invite-probe-room-mix.json",
            "rooms.invite",
            json!({"roomId":"rm_probe_shared_real","invitee":{"agent":PROBE_NAME},"sendId":"probe-shared-invite"}),
        ),
        (
            "join-probe-room-mix.json",
            "rooms.join",
            json!({"roomId":PROBE_ROOM,"sendId":"probe-join"}),
        ),
        (
            "create-probe-room-mix.json",
            "rooms.create",
            json!({"title":"Refused mixed room","invitees":[{"agent":PROBE_NAME}],"sendId":"probe-create"}),
        ),
        (
            "post-probe-room-mix.json",
            "rooms.post",
            json!({"roomId":LEGACY_ROOM,"text":"Refused mixed room post","sendId":"probe-post"}),
        ),
    ];
    let samples = cases
        .into_iter()
        .map(|(file, method, params)| {
            let mut sample = fixture.call(method, params);
            fixture.assert_refused(&sample);
            sample["error"]["detail"]["probe_agent_id"] = json!("<probe-agent-id>");
            (file, sample)
        })
        .collect();
    assert!(state
        .store
        .hub_room_outbox_head(prefrontal_base::bus::time::now_ms())
        .unwrap()
        .is_none());
    samples
}
