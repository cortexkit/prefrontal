#[tokio::test]
async fn agent_probe_vectors_and_fleet_watch() {
    use prefrontal_core_store::agent_identity_replica::{IdentityAgent, IdentitySnapshot};
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, ResidenceHarness, ResidenceState,
    };
    use sha2::{Digest, Sha256};

    const PROBE: &str = "agent_aabb0001";
    const NORMAL: &str = "agent_aabb0002";
    const HERE: &str = "11111111111111111111111111111111";
    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    store.ensure_local_machine_binding().unwrap();
    store.adopt_daemon_machine_id(HERE, 1).unwrap();
    let sync = store.begin_agent_identity_sync("probe-fixture").unwrap();
    let identity = |id: &str, name: &str, tag: &str| IdentityAgent {
        agent_id: id.into(),
        name: name.into(),
        name_version: 1,
        name_normalization_version: 1,
        tag: tag.into(),
        labels: vec![],
        role: AgentRole::Head,
        project_id: Some(
            if id == PROBE {
                "project-team"
            } else {
                "project-other"
            }
            .into(),
        ),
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
    store
        .replace_agent_identity_snapshot(
            &IdentitySnapshot {
                incarnation: "0123456789abcdef".into(),
                generation: 1,
                claims: vec![],
                agents: vec![
                    identity(PROBE, "Probe Example", "probe-example"),
                    identity(NORMAL, "Normal Example", "normal-example"),
                ],
            },
            sync,
            3,
        )
        .unwrap();
    store.activate_agent_identity_replica(4).unwrap();
    let placement: Value = serde_json::from_str(include_str!(
        "../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    for (id, session) in [(PROBE, "ses_probe"), (NORMAL, "ses_normal")] {
        let residence = AgentResidence {
            machine_id: HERE.into(),
            harness: ResidenceHarness::OpenCode,
            address_json: json!({"version":1,"server":"fixture","session":session}).to_string(),
            epoch: 0,
            state: ResidenceState::Live,
        };
        assert!(store
            .bind_agent_first_residence(id, &residence, None, 5)
            .unwrap());
    }
    let route = rig
        .bind(
            187,
            "fed-phone:probe-fixture",
            "ckios-install",
            Principal::Reserved {
                module_id: "callosum".into(),
            },
            None,
        )
        .await;
    let watch = rig.send(route, "fleet.status_watch", json!({})).await;
    let initial = rig.next(route, watch).await.notice();
    assert!(initial["agents"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row.get("probe").is_none()));
    store.with_board_write_for_test(|c| c.execute(
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms,probe) VALUES(?1,'runner','opencode','ses_probe','/fixture',?2,'{}','fixture',1,1,1)", [PROBE, r#"{"provider":"example","model":"example"}"#],
    )).unwrap();
    let patch = rig.next(route, watch).await.notice();
    assert_eq!(patch["agents"][0]["agentId"], PROBE);
    assert_eq!(patch["agents"][0]["probe"], true);
    let list = rig.read(route, "agent.list", json!({})).await.unwrap();
    let fleet = rig.read(route, "fleet.status", json!({})).await.unwrap();
    let details_probe = rig
        .read(route, "agent.details", json!({"agentId":PROBE}))
        .await
        .unwrap();
    let details_normal = rig
        .read(route, "agent.details", json!({"agentId":NORMAL}))
        .await
        .unwrap();
    assert_eq!(details_probe["probe"], true);
    assert!(details_normal.get("probe").is_none());
    for (rows, key) in [(&list["agents"], "agent_id"), (&fleet["agents"], "agentId")] {
        let rows = rows.as_array().unwrap();
        assert_eq!(
            rows.iter().find(|r| r[key] == PROBE).unwrap()["probe"],
            true
        );
        assert!(rows
            .iter()
            .find(|r| r[key] == NORMAL)
            .unwrap()
            .get("probe")
            .is_none());
    }
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE runner_head_binding SET probe=0 WHERE agent_id=?1",
                [PROBE],
            )
        })
        .unwrap();
    let patch = rig.next(route, watch).await.notice();
    assert_eq!(patch["agents"][0]["agentId"], PROBE);
    assert_eq!(patch["agents"][0].get("probe"), Some(&Value::Null));
    store.with_board_write_for_test(|c| {
        c.execute("DELETE FROM runner_head_binding WHERE agent_id=?1", [PROBE])?;
        c.execute("INSERT INTO runner_head_probe_retry(agent_id,binding_json,threads) VALUES(?1,'{}',0)", [PROBE])
    }).unwrap();
    let patch = rig.next(route, watch).await.notice();
    assert_eq!(patch["agents"][0]["agentId"], PROBE);
    assert_eq!(patch["agents"][0]["probe"], true);
    let list = rig.read(route, "agent.list", json!({})).await.unwrap();
    assert_eq!(
        list["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["agent_id"] == PROBE)
            .unwrap()["probe"],
        true
    );
    assert_eq!(
        rig.read(route, "agent.details", json!({"agentId":PROBE}))
            .await
            .unwrap()["probe"],
        true
    );
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "DELETE FROM runner_head_probe_retry WHERE agent_id=?1",
                [PROBE],
            )
        })
        .unwrap();
    let patch = rig.next(route, watch).await.notice();
    assert_eq!(patch["agents"][0]["agentId"], PROBE);
    assert_eq!(patch["agents"][0].get("probe"), Some(&Value::Null));
    rig.cancel(route, watch).await;

    let root = std::env::var_os("AGENT_PROBE_VECTOR_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/agent-probe-v1")
        });
    let update = std::env::var_os("UPDATE_AGENT_PROBE_VECTORS").is_some();
    let route = json!({"principal":"reserved:callosum","harness":"fed-phone:probe-fixture"});
    let mut sums = String::new();
    for (name, value) in [
        (
            "agent-list.json",
            json!({"route":route,"request":{"method":"agent.list","params":{}},"reply":{"result":list}}),
        ),
        (
            "fleet-rows.json",
            json!({"route":route,"request":{"method":"fleet.status","params":{}},"rows":fleet["agents"]}),
        ),
        (
            "agent-details.json",
            json!({"route":route,"requests":[{"method":"agent.details","params":{"agentId":PROBE}},{"method":"agent.details","params":{"agentId":NORMAL}}],"replies":[{"result":details_probe},{"result":details_normal}]}),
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
