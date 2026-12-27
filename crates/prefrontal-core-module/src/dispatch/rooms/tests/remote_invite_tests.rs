use super::*;
use crate::room_hub_test_support::{attach, echo, keep_fixture_local};
use prefrontal_core::rooms::RoomRsvp;
use prefrontal_core_store::{entorhinal_residence::EntorhinalResidence, room_hub::HubIntake};

const AGENT: &str = "agent_remote";
const HOLDER: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const EPOCH: i64 = 7;

fn fixture() -> (SharedStore, PathBuf) {
    let path = temp_path("remote_invite");
    prefrontal_core_store::enable_test_ambient_root();
    let store = Arc::new(
        prefrontal_core_store::open_cut_migrated_for_tests(&dev_descriptor(
            "remote-invite",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    attach(&store);
    // The inviting computer knows the agent's name and which box holds it,
    // but has no local record of its harness or session.
    Connection::open(&path).unwrap().execute(
        "INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,
            tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
         VALUES(?1,'Remote Head',1,1,'remote','[]','head','remote-project',1,1,1,'{}')",
        [AGENT],
    ).unwrap();
    store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: AGENT.into(),
            status: "held_elsewhere".into(),
            holder: Some(HOLDER.into()),
            holder_box: Some(HOLDER.into()),
            holder_name: None,
            epoch: EPOCH,
            observed_at_ms: 10,
        })
        .unwrap();
    (store, path)
}

fn as_operator(params: Value) -> Value {
    let mut admitted = caller_params();
    admitted["callerOperatorAuthenticated"] = json!(true);
    admitted["callerOperatorDevice"] = json!({"harness":"ck-app", "sessionId":"desktop"});
    admitted
        .as_object_mut()
        .unwrap()
        .extend(params.as_object().unwrap().clone());
    admitted
}

fn operator_room(store: &SharedStore, path: &Path) -> String {
    let created = dispatch(
        Op::RoomsCreate,
        as_operator(json!({"title":"Shared"})),
        store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(echo(store, path), HubIntake::Applied);
    created.value["roomId"].as_str().unwrap().into()
}

fn assert_remote_pending(store: &SharedStore, room: &str) {
    let snapshot = store.get_room(room).unwrap().unwrap();
    assert_eq!(snapshot.members.len(), 2);
    let member = snapshot
        .members
        .iter()
        .find(|member| member.agent_id.as_deref() == Some(AGENT))
        .unwrap();
    assert!(member.identity.is_pending_seat());
    assert_eq!(member.identity.session_id, AGENT);
    assert_eq!(member.role, RoomMemberRole::Member);
    assert_eq!(member.rsvp, RoomRsvp::Invited);
    assert!(!snapshot.entered_members.contains(&member.identity));
    assert!(store.hub_room_outbox_head(0).unwrap().is_none());
}

fn operator_invite(room: &str, agent_id: &str) -> Value {
    as_operator(json!({"roomId":room,"invitee":{"agent_id":agent_id}}))
}

#[test]
fn operator_invites_a_remote_agent_by_name_or_id_into_a_shared_room() {
    for invitee in [json!({"agent":"Remote Head"}), json!({"agent_id":AGENT})] {
        let (store, path) = fixture();
        let room = operator_room(&store, &path);
        let params = as_operator(json!({"roomId":room,"invitee":invitee}));
        let result = dispatch(Op::RoomsInvite, params, &store, None, None).unwrap();
        assert_eq!(result.value["state"], "sending");
        assert_eq!(echo(&store, &path), HubIntake::Applied);
        assert_remote_pending(&store, &room);
    }
}

#[test]
fn agent_room_tool_invites_a_remote_agent_into_a_shared_room() {
    let (store, path) = fixture();
    let room = "rm_remote_tool";
    let mut create = caller_params();
    create["roomId"] = json!(room);
    create["title"] = json!("Shared");
    create["mode"] = json!("channel");
    create["invitees"] = json!([]);
    dispatch(Op::RoomsCreate, create, &store, None, None).unwrap();
    assert_eq!(echo(&store, &path), HubIntake::Applied);

    let mut tool = caller_params();
    tool["tool"] = json!("room");
    tool["input"] = json!({"action":"invite","room_id":room,"invitees":[{"agent_id":AGENT}]});
    let result = dispatch(Op::RoomsTool, tool, &store, None, None).unwrap();
    assert_eq!(result.value["rendered_text"], "Invited.");
    assert_eq!(echo(&store, &path), HubIntake::Applied);
    assert_remote_pending(&store, room);
}

#[test]
fn local_room_refuses_remote_invitee() {
    let (store, path) = fixture();
    let room = operator_room(&store, &path);
    keep_fixture_local(&path, &room);
    let result = dispatch(
        Op::RoomsInvite,
        operator_invite(&room, AGENT),
        &store,
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(result.code, "remote_invite_requires_shared_room");
    assert!(
        result.message.contains("kept on this computer only"),
        "{}",
        result.message
    );
    assert_eq!(store.get_room(&room).unwrap().unwrap().members.len(), 1);
}

#[test]
fn operator_create_hub_room_with_remote_invitee() {
    let (store, path) = fixture();
    let created = dispatch(
        Op::RoomsCreate,
        as_operator(json!({"title":"Shared","invitees":[{"agent_id":AGENT}]})),
        &store,
        None,
        None,
    )
    .unwrap();
    let room = created.value["roomId"].as_str().unwrap();
    assert_eq!(echo(&store, &path), HubIntake::Applied);
    assert_remote_pending(&store, room);
}

#[test]
fn invite_distinguishes_unknown_holder_from_unknown_agent() {
    let (store, path) = fixture();
    let room = operator_room(&store, &path);
    Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE entorhinal_residence SET holder_box=NULL WHERE agent_id=?1",
            [AGENT],
        )
        .unwrap();
    let remote = dispatch(
        Op::RoomsInvite,
        operator_invite(&room, AGENT),
        &store,
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(remote.code, "remote_invite_unavailable");
    assert!(
        remote.message.contains("isn't known yet"),
        "{}",
        remote.message
    );
    let unknown = dispatch(
        Op::RoomsInvite,
        operator_invite(&room, "agent_missing"),
        &store,
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(unknown.code, "agent_unknown");
    assert_eq!(
        unknown.message,
        "Only registry agents can be invited, by agent name or agent id."
    );
    assert!(store.hub_room_outbox_head(0).unwrap().is_none());
}
