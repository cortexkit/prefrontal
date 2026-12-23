use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, runner_head::RunnerHeadBinding, ScratchDir,
};
use serde_json::{json, Value};

fn check_converted_head(block_peer: bool) -> Value {
    let dir = ScratchDir::new("runner-head-rehearsal-schema");
    let store = open_migrated_for_tests(&dev_descriptor(
        "runner-head-rehearsal-schema",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .register_inbox_test_head("head", "broca", "session")
        .unwrap();
    let binding = RunnerHeadBinding {
        agent_id: "head".into(),
        runner_module: "runner".into(),
        harness: "broca".into(),
        native_session: "session".into(),
        project_root: "/project".into(),
        model: json!({}),
        plan: json!({"senders":[{"templates":[{"n":1}]}]}),
        plan_identity: "first-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    let plan = json!({"senders":[{"templates":[{"n":1.0}]}]});
    let first = json!({"send_id":"initial","plan":binding.plan,"text":"hello"});
    store.seed_runner_head_conversion_fixture(&binding, &json!({
        "generation":1,"outcome":"unknown","policy":"on_prefix_rebuild","plan":plan,
        "applied_generation":0,"applied_plan":binding.plan,"awaiting_first_send":binding.plan_identity,
        "first_send":first,"requested_at_ms":12,
    }), 1).unwrap();
    if block_peer {
        store
            .register_inbox_test_head("peer", "broca", "peer-session")
            .unwrap();
        store
            .seed_raw_runner_head_conversion_fixture(
                &RunnerHeadBinding {
                    agent_id: "peer".into(),
                    native_session: "peer-session".into(),
                    ..binding.clone()
                },
                "{",
                0,
            )
            .unwrap();
    }
    let pass = store
        .runner_head_converter()
        .run_pending()
        .unwrap()
        .unwrap();
    assert_eq!(pass.converted, ["head"]);
    assert_eq!(pass.finalized, !block_peer);
    if block_peer {
        assert_eq!(pass.blocked, ["peer"]);
        assert_eq!(store.runner_head_legacy_bytes("peer").unwrap(), "{");
        assert_eq!(store.runner_head_legacy_bytes("head").unwrap(), "{}");
    } else {
        assert!(pass.blocked.is_empty());
        assert!(store.runner_head_legacy_bytes("head").is_err());
    }

    let reserved = store
        .typed_runner_head_reserved_refresh(&binding, 1)
        .unwrap()
        .unwrap();
    let key = reserved.entry.plan_key.as_deref().unwrap();
    super::parity::assert_wire_bytes(key, &plan, &reserved.plan);
    let replay = store
        .replay_typed_runner_head_first_send(&binding, "initial")
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_vec(&replay).unwrap(),
        serde_json::to_vec(&first).unwrap()
    );
    let list = crate::runner_head_refresh::status(&store, json!({}), 13).unwrap();
    let agents = list["agents"].as_array().unwrap();
    assert_eq!(agents.len(), if block_peer { 2 } else { 1 });
    if block_peer {
        assert_eq!(agents[1]["conversion"], "blocked");
    }
    let detail =
        crate::runner_head_refresh::status(&store, json!({"agent_id":"head"}), 13).unwrap();
    assert_eq!(detail["agent"], agents[0]);
    assert_eq!(detail["agent"]["applied_generation"], 0);
    assert_eq!(detail["agent"]["in_flight_generation"], 1);
    assert_eq!(detail["history"], json!([]));
    detail
}

#[test]
fn converted_head_status_and_replay_do_not_depend_on_drop() {
    assert_eq!(check_converted_head(true), check_converted_head(false));
}
