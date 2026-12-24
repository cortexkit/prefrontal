use super::*;
use crate::flow_approvals::{fixture::ready_cache, VersionChange, VersionKind, VersionState};
use crate::projects_consumer::DisabledProjectsConsumer;
use prefrontal_core::rooms::{store::RoomStore, types::*};
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};

const BASAL: Option<&str> = Some("reserved:basal");
const NOW: u64 = 1_777_593_600_000;
const VERSION: u32 = 1;

struct Identity {
    flow: &'static str,
    install: &'static str,
    hash: &'static str,
    agent: Option<&'static str>,
}

const AGENT: Identity = Identity {
    flow: "agent-flow",
    install: "install-agent-flow",
    hash: "0078bbf5dd9ece5fb1b16043d644b1a43b0b2b0c539a29f466c5ff3d89c04fd9",
    agent: Some("ag_synapse"),
};
const INSTANCE: Identity = Identity {
    flow: "instance-flow",
    install: "install-instance-flow",
    hash: "0d2bb2c406b6482b98076bbc8e4d76e54a833f89d2420bb6954e107185cb0d13",
    agent: Some("ag_synapse"),
};
const OPERATOR: Identity = Identity {
    flow: "operator-flow",
    install: "install-operator-flow",
    hash: "1f5a19fe1ff6eb8c85b17c7a5ed332673dedf0e0d2ac313798a5410a41b15b7c",
    agent: None,
};
const STATUS: Identity = Identity {
    flow: "workspace-flow",
    install: "install-workspace-flow",
    hash: "d6830555ad1866669df38053761b3260da229fa3925bde3e3f3a6d35127959ba",
    agent: None,
};
const WORKSPACE_BOARD: Identity = Identity {
    flow: "workspace-board-flow",
    install: "install-workspace-board-flow",
    hash: "444890d7eba9ceb757754ff63d5675749883479dcd8b5889feb3c2de8b0709bc",
    agent: None,
};
const GLOBAL_BOARD: Identity = Identity {
    flow: "global-board-flow",
    install: "install-global-board-flow",
    hash: "a9bfa052b7503b907f90f8b1bbd8244de9210a0cf3dae47406cf49633308a2ed",
    agent: None,
};

impl Identity {
    fn stamp(&self) -> ScopeStamp {
        ScopeStamp::new(
            subc_protocol::Principal::Reserved {
                module_id: "basal".into(),
            },
            "0123456789abcdef0123456789abcdef",
            1,
            ScopeKind::Head,
        )
        .with_attributes(
            ScopeAttributes::new()
                .with_flow_id(Some(self.flow.into()))
                .with_flow_version(Some(VERSION.into()))
                .with_flow_install_id(Some(self.install.into()))
                .with_flow_code_hash(Some(self.hash.into()))
                .with_agent_id(self.agent.map(str::to_owned))
                .with_delegates(self.agent.is_some()),
        )
        .with_owner_authorized(true)
    }

    fn revoked(&self) -> VersionChange {
        VersionChange {
            kind: VersionKind::Flow,
            flow_id: self.flow.into(),
            version: VERSION,
            code_hash: self.hash.into(),
            install_id: self.install.into(),
            state: VersionState::Revoked,
            at_ms: NOW as i64,
            seq: 1,
        }
    }
}

enum Placement {
    TopLevel,
    Stamp,
}

struct Sample {
    name: &'static str,
    method: &'static str,
    bytes: &'static [u8],
    identity: Identity,
    placement: Placement,
}

macro_rules! sample {
    ($name:literal, $method:literal, $identity:ident, $placement:ident) => {
        Sample {
            name: $name,
            method: $method,
            bytes: include_bytes!(concat!(
                "../../../../../test-vectors/flow-sink-identity-v1/",
                $name,
                ".json"
            )),
            identity: $identity,
            placement: Placement::$placement,
        }
    };
}

const SAMPLES: &[Sample] = &[
    sample!("digest", "sink.digest", AGENT, TopLevel),
    sample!("digest-withdraw", "sink.digest", AGENT, TopLevel),
    sample!("board-write", "sink.board", INSTANCE, Stamp),
    sample!("board-read", "board.read", AGENT, Stamp),
    sample!("board-read-workspace", "board.read", WORKSPACE_BOARD, Stamp),
    sample!("board-read-global", "board.read", GLOBAL_BOARD, Stamp),
    sample!("wait-resolve", "sink.wait_resolve", OPERATOR, Stamp),
    sample!("room-post", "sink.room.post", AGENT, Stamp),
    sample!("notice-send", "sink.notice.send", AGENT, Stamp),
    sample!("notice-resolve", "sink.notice.resolve", AGENT, Stamp),
    sample!("status", "sink.status", STATUS, TopLevel),
    sample!("work-unsettled", "work.unsettled", OPERATOR, Stamp),
];

const LISTED_BOARDS: &[&str] = &["ag_synapse", "agent_alpha", "agent_zeta"];

fn seed_targets(dir: &ScratchDir, store: &AlfonsoCoreStore, conn: &rusqlite::Connection) {
    for (agent, name) in [
        ("ag_synapse", "SYNAPSE"),
        ("agent_alpha", "ALPHA"),
        ("agent_zeta", "ZETA"),
    ] {
        let session = format!("ses_{agent}");
        conn.execute(
            "INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms,
                 residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state)
             VALUES(?1,?2,?1,'head','board-project-' || ?1,1,1,'sink_local','opencode',
                 json_object('server','srv_test','session',?3,'version',1),1,'live')",
            (agent, name, &session),
        )
        .unwrap();
        conn.execute(
            "INSERT INTO primary_session_evidence
                (session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional)
             VALUES (?1,'/project/flow-board',1,'/project/flow-board','flow-project',0)",
            [&session],
        )
        .unwrap();
        let reply = store
            .board_owner_update(
                &RoomIdentity::new("opencode", session),
                &BoardUpdateInput {
                    ops: vec![json!({"op":"lane","lane":{
                        "title":"Seeded board",
                        "status":"Working",
                        "items":[{"text":"Review the release","state":"active"}]
                    }})],
                    now: Some(10),
                },
            )
            .unwrap();
        assert_eq!(
            reply.refused_count, 0,
            "could not seed board for {agent}: {:?}",
            reply.results
        );
    }
    assert_eq!(store.flow_board_agents().unwrap(), LISTED_BOARDS);

    // Basal's digest targets the agent by name rather than by stable ID.
    conn.execute(
        "INSERT INTO agent_name_claim
            (agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms)
         VALUES('ag_synapse','assistant','sink-test','synapse','SYNAPSE',1)",
        [],
    )
    .unwrap();

    let mut other = RoomInviteeInput::member("opencode", "ses_other");
    other.agent_id = Some("ag_other".into());
    let mut room = CreateRoomInput::meeting("fleet-notices", vec![other]);
    room.room_id = Some("rm_fleet".into());
    room.mode = RoomKind::Channel;
    room.chair_agent_id = Some("ag_synapse".into());
    room.chair_display_name = Some("SYNAPSE".into());
    room.now = Some(1);
    let caller = RoomIdentity::new("opencode", "ses_ag_synapse");
    prefrontal_core_store::bus_outbox::with_room_announce_context(
        &prefrontal_core_store::bus_outbox::RoomAnnounceContext {
            caller: caller.clone(),
            caller_directory: dir.join("").to_string_lossy().into_owned(),
        },
        || store.create_room(&caller, &room),
    )
    .unwrap();
}

fn assert_body_identity(sample: &Sample, body: &Value, stamp: &ScopeStamp) {
    let wire = match sample.placement {
        Placement::TopLevel => body,
        Placement::Stamp => &body["stamp"],
    };
    let attrs = &stamp.attributes;
    for (key, expected) in [
        ("flow_id", attrs.flow_id.as_ref().map(|value| json!(value))),
        ("flow_version", attrs.flow_version.map(|value| json!(value))),
        (
            "flow_install_id",
            attrs.flow_install_id.as_ref().map(|value| json!(value)),
        ),
        (
            "code_hash",
            attrs.flow_code_hash.as_ref().map(|value| json!(value)),
        ),
        (
            "agent_id",
            attrs.agent_id.as_ref().map(|value| json!(value)),
        ),
    ] {
        assert_eq!(
            wire.get(key),
            expected.as_ref(),
            "{}.json: {key}",
            sample.name
        );
    }
}

fn assert_board_page(reply: &Value, expected: &[&str]) {
    let boards = reply["boards"].as_array().unwrap();
    let agents: Vec<_> = boards
        .iter()
        .map(|entry| entry["agent_id"].as_str().unwrap())
        .collect();
    assert_eq!(agents, expected);
    for (entry, agent) in boards.iter().zip(expected) {
        assert_eq!(entry["board"]["agentId"], *agent);
        assert!(entry["board"].get("sessionId").is_none());
    }
    assert_eq!(reply.get("next_cursor"), Some(&Value::Null));
}

fn assert_reply(sample: &Sample, reply: &Value, store: &AlfonsoCoreStore) {
    match sample.name {
        "digest" => assert_eq!(reply["disposition"], "stored"),
        "digest-withdraw" => assert_eq!(reply["disposition"], "not_found"),
        "board-write" => assert_eq!(reply["disposition"], "appended"),
        "board-read" => {
            assert_eq!(reply["agentId"], "ag_synapse");
            assert!(reply.get("sessionId").is_none());
            assert!(reply["laneBlocks"].as_array().unwrap().iter().any(|lane| {
                lane["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|item| item["text"] == "Example task")
            }));
        }
        "board-read-workspace" => assert_board_page(reply, &["agent_alpha", "agent_zeta"]),
        "board-read-global" => assert_board_page(reply, LISTED_BOARDS),
        "wait-resolve" => assert_eq!(*reply, json!({"resolved":0,"replayed":false})),
        "room-post" => {
            assert_eq!(reply["room_id"], "rm_fleet");
            assert_eq!(reply["replayed"], false);
            let event = store
                .room_event("rm_fleet", reply["seq"].as_i64().unwrap())
                .unwrap()
                .unwrap();
            assert_eq!(event.body["text"], "Example post");
        }
        "notice-send" => assert_eq!(reply["deliveredSeverity"], "attention"),
        "notice-resolve" => assert_eq!(reply["resolution"], "Done"),
        "status" => assert_eq!(reply["disposition"], "published"),
        "work-unsettled" => assert_eq!(reply["items"], json!([])),
        name => panic!("missing reply assertion for {name}.json"),
    }
}

#[tokio::test]
async fn basal_sink_identity_vectors_bind_on_daemon_stamps() {
    let (dir, store, conn, holder) = fixture(false);
    seed_targets(&dir, &store, &conn);
    let (store, holder) = (Arc::new(store), Arc::new(holder));

    for sample in SAMPLES {
        let name = sample.name;
        let body: Value = serde_json::from_slice(sample.bytes)
            .unwrap_or_else(|error| panic!("{name}.json: invalid JSON: {error}"));
        let stamp = sample.identity.stamp();
        assert_body_identity(sample, &body, &stamp);

        let (revocations, _delivery) = ready_cache().await;
        let dispatch = |params| {
            dispatch_live_with_revocations(
                &store,
                &holder,
                &DisabledProjectsConsumer,
                BASAL,
                sample.method,
                params,
                NOW,
                Some(Arc::clone(&revocations)),
                Some(&stamp),
            )
        };
        let reply = dispatch(body.clone()).await.unwrap_or_else(|error| {
            panic!("{name}.json: unrevoked flow dispatch failed: {error:?}")
        });
        assert_reply(sample, &reply, &store);
        revocations.apply(&sample.identity.revoked());
        let refused = dispatch(body)
            .await
            .expect_err("revoked dispatch must fail");
        assert_eq!(
            refused.code, "sink_install_revoked",
            "{name}.json: {refused:?}"
        );
    }
}

/// The request as the flow service records it, title included. A build without
/// `flow-digest-title/v1` gets the same request without the title, so both must
/// count as one.
#[tokio::test]
async fn the_recorded_digest_names_its_flow_and_repeats_without_the_title() {
    const TITLED: Identity = Identity {
        flow: "titled-flow",
        install: "install-titled-flow",
        hash: "c20ffe902d99ce55f3b9b83a349f75726cd8c61e9b34a67a518821a1ed3b8686",
        agent: Some("ag_synapse"),
    };
    let (dir, store, conn, holder) = fixture(false);
    seed_targets(&dir, &store, &conn);
    let (store, holder) = (Arc::new(store), Arc::new(holder));
    let body: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/flow-digest-title-v1/request.json"
    ))
    .unwrap();
    let mut untitled = body.clone();
    untitled.as_object_mut().unwrap().remove("flow_title");
    let stamp = TITLED.stamp();
    let (revocations, _delivery) = ready_cache().await;
    for (request, replayed) in [(body, false), (untitled, true)] {
        let reply = dispatch_live_with_revocations(
            &store,
            &holder,
            &DisabledProjectsConsumer,
            BASAL,
            "sink.digest",
            request,
            NOW,
            Some(Arc::clone(&revocations)),
            Some(&stamp),
        )
        .await
        .unwrap();
        assert_eq!(reply["replayed"], replayed);
    }
    let items = store
        .inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(
            "ag_synapse".into(),
        ))
        .unwrap();
    let digests: Vec<_> = items
        .iter()
        .filter(|item| item.family == "flow_digest")
        .collect();
    assert_eq!(digests.len(), 1);
    assert_eq!(digests[0].source["flow_name"], "Board reminders");
}
