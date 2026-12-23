#[tokio::test]
async fn fleet_released_here_vectors_follow_local_retirement_and_readoption() {
    use prefrontal_core_store::agent_identity_replica::{IdentityAgent, IdentitySnapshot};
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core_store::entorhinal_residence::{EntorhinalResidence, RemoteHeadEnd};
    use sha2::{Digest, Sha256};

    const ID: &str = "agent_00000001";
    const HERE: &str = "11111111111111111111111111111111";
    const ELSEWHERE: &str = "22222222222222222222222222222222";
    const AT: i64 = 1_700_000_000_100;
    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    store.ensure_local_machine_binding().unwrap();
    store.adopt_daemon_machine_id(HERE, 1).unwrap();
    let sync = store.begin_agent_identity_sync("release-fixture").unwrap();
    let mut identity = IdentityAgent {
        agent_id: ID.into(),
        name: "Release Example".into(),
        name_version: 1,
        name_normalization_version: 1,
        tag: "release-example".into(),
        labels: vec![],
        role: AgentRole::Head,
        project_id: Some("project-team".into()),
        workspace_id: None,
        avatar: None,
        github_identity: None,
        status: "live".into(),
        merged_into: None,
        supervisor_agent_id: None,
        request_key: None,
        created_at_ms: 1,
        updated_at_ms: 2,
        terminal_at_ms: None,
        agent_generation: 1,
    };
    let snapshot = |identity: &IdentityAgent| IdentitySnapshot {
        incarnation: "0123456789abcdef".into(),
        generation: identity.agent_generation,
        claims: vec![],
        agents: vec![identity.clone()],
    };
    store
        .replace_agent_identity_snapshot(&snapshot(&identity), sync, 3)
        .unwrap();
    store.activate_agent_identity_replica(4).unwrap();
    let placement: Value = serde_json::from_str(include_str!(
        "../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    let residence = AgentResidence {
        machine_id: HERE.into(),
        harness: ResidenceHarness::OpenCode,
        address_json: json!({"version":1,"server":"fixture","session":"ses_release_example"})
            .to_string(),
        epoch: 0,
        state: ResidenceState::Live,
    };
    assert!(store
        .bind_agent_first_residence(ID, &residence, None, 5)
        .unwrap());
    store.with_board_write_for_test(|c| c.execute(
        "INSERT INTO entorhinal_head_session_end(agent_id,residence_epoch,harness,native_session,queued_at_ms,outcome,ended_at_ms)
         VALUES(?1,0,'opencode','ses_old_unknown',6,'ended',7)", [ID],
    )).unwrap();

    let route = rig
        .bind(
            186,
            "fed-phone:release-fixture",
            "ckios-install",
            Principal::Reserved {
                module_id: "callosum".into(),
            },
            None,
        )
        .await;
    let watch = rig.send(route, "fleet.status_watch", json!({})).await;
    let initial = rig.next(route, watch).await.notice();
    assert_eq!(initial["agents"][0]["agentId"], ID);
    assert!(initial["agents"][0].get("releasedHere").is_none());
    let params = json!({"agentId":ID});
    assert!(rig
        .read(route, "agent.details", params.clone())
        .await
        .unwrap()
        .get("releasedHere")
        .is_none());
    store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: ID.into(),
            status: "held_elsewhere".into(),
            holder: Some("fixture-peer".into()),
            holder_box: Some(ELSEWHERE.into()),
            holder_name: Some("Example Laptop".into()),
            epoch: 4,
            observed_at_ms: AT - 20,
        })
        .unwrap();
    assert!(
        store.released_here(ID).unwrap().is_none(),
        "remote claim is not a release"
    );
    let heads = store.remote_head_retirements().unwrap();
    assert_eq!(heads.len(), 1);
    assert!(store
        .finish_remote_head_retirement(&heads[0], Some(RemoteHeadEnd::NotFound), AT)
        .unwrap());

    let release = json!({"atMs":AT,"reason":"held_elsewhere","endConfirmed":false,"detail":{"holderBox":ELSEWHERE}});
    let patch = rig.next(route, watch).await.notice();
    assert_eq!(patch["agents"][0]["releasedHere"], release);
    let details = rig
        .read(route, "agent.details", params.clone())
        .await
        .unwrap();
    assert_eq!(details["releasedHere"], release);
    let fleet = rig.read(route, "fleet.status", json!({})).await.unwrap();
    let retired = &fleet["agents"][0];
    assert_eq!(retired["residence"], Value::Null);
    assert_eq!(retired["releasedHere"], release);

    store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: ID.into(),
            status: "held_here".into(),
            holder: Some("fixture-local".into()),
            holder_box: Some(HERE.into()),
            holder_name: None,
            epoch: 5,
            observed_at_ms: AT + 10,
        })
        .unwrap();
    assert!(store
        .bind_agent_first_residence(ID, &residence, None, AT + 20)
        .unwrap());
    let patch = rig.next(route, watch).await.notice();
    assert_eq!(patch["agents"][0].get("releasedHere"), Some(&Value::Null));
    let fleet = rig.read(route, "fleet.status", json!({})).await.unwrap();
    let live = &fleet["agents"][0];
    assert_eq!(live["residence"]["session"], "ses_release_example");
    assert!(live.get("releasedHere").is_none());
    assert!(rig
        .read(route, "agent.details", params.clone())
        .await
        .unwrap()
        .get("releasedHere")
        .is_none());
    rig.cancel(route, watch).await;

    let unregistered = AgentResidence {
        address_json: json!({"version":1,"server":"fixture","session":"ses_never_registered"})
            .to_string(),
        epoch: residence.epoch + 1,
        ..residence.clone()
    };
    store
        .set_runner_head_residence(ID, Some(&residence), &unregistered, AT + 21)
        .unwrap();
    identity.status = "retired".into();
    identity.terminal_at_ms = Some(AT + 25);
    identity.updated_at_ms = AT + 30;
    identity.agent_generation = 2;
    store
        .replace_agent_identity_snapshot(&snapshot(&identity), sync, AT + 30)
        .unwrap();
    let deleted = rig
        .read(route, "agent.details", params.clone())
        .await
        .unwrap();
    assert_eq!(
        deleted["releasedHere"],
        json!({"atMs":AT+30,"reason":"deleted","endConfirmed":false})
    );
    store
        .queue_entorhinal_head_ends(AT + 31, Some(ID), 10)
        .unwrap();
    assert!(store
        .entorhinal_head_end_candidates(AT + 31, Some(ID), 10)
        .unwrap()
        .is_empty());

    let root = std::env::var_os("RELEASED_HERE_VECTORS_OUTPUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/session-ended-v1"));
    let update = std::env::var_os("UPDATE_RELEASED_HERE_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let route = json!({"principal":"reserved:callosum","harness":"fed-phone:release-fixture"});
    let mut sums = String::new();
    for (name, value) in [
        (
            "agent-details-held-elsewhere.json",
            json!({"route":route,"request":{"method":"agent.details","params":params},"reply":{"result":details}}),
        ),
        (
            "fleet-held-elsewhere.json",
            json!({"route":route,"request":{"method":"fleet.status","params":{}},"row":retired}),
        ),
        (
            "fleet-live-again.json",
            json!({"route":route,"request":{"method":"fleet.status","params":{}},"row":live}),
        ),
    ] {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        if update {
            std::fs::write(root.join(name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join(name)).unwrap(),
            bytes,
            "{name}"
        );
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}
