use super::carried_content::export;
use super::release::{release_request, BOX_B};
use super::*;
use prefrontal_base::inbox::phone::dispatch;
use prefrontal_core_store::agent_move::{released_refusal, FROZEN_REFUSAL};

/// The person turns Sleep on or off from the phone while the head moves. The
/// reply must say that it moves, not show the store's own words.
#[tokio::test]
async fn sleep_of_a_moving_or_moved_head_says_that_it_moves() {
    let rig = Rig::new();
    let scope = json!({"kind": "agent", "agent_id": AGENT});
    let set = json!({"scope": scope, "until_ms": 1_000_000});
    let clear = json!({"scope": scope});
    let send = |method: &str, params: &Value| dispatch(method, params.clone(), &rig.store, true, 9);
    send("dnd.set", &set).unwrap();

    let (_, door) = export(&rig, CUT).await;
    for (method, params) in [("dnd.set", &set), ("dnd.clear", &clear)] {
        let refused = send(method, params).unwrap_err();
        assert_eq!(refused.code, "agent_move_frozen", "{method}: {refused:?}");
        assert_eq!(refused.message, FROZEN_REFUSAL);
    }

    rig.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    let holder = rig.store.agent_move_destination(AGENT).unwrap().unwrap();
    for (method, params) in [("dnd.set", &set), ("dnd.clear", &clear)] {
        let refused = send(method, params).unwrap_err();
        assert_eq!(refused.code, "agent_move_released", "{method}: {refused:?}");
        assert_eq!(refused.message, released_refusal(&holder));
    }
}

/// The same for a new model, which is refused before anything is asked of the
/// head's runner.
#[tokio::test]
async fn a_new_model_for_a_moving_or_moved_head_says_that_it_moves() {
    let rig = Rig::new();
    let manager = crate::manager_runtime::ManagerRuntime::new_for_tests(
        rig.store.clone(),
        rig.dir.join("no-connection"),
        rig.dir.join("store.db"),
        rig.dir.to_path_buf(),
    );
    let set = json!({"agent_id": AGENT, "model": {"provider": "anthropic", "model": "opus"}});

    let (_, door) = export(&rig, CUT).await;
    let refused = manager.runner_head_set_model(set.clone(), true).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused.code, "agent_move_frozen", "{refused:?}");
    assert_eq!(refused.message, FROZEN_REFUSAL);

    rig.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    let holder = rig.store.agent_move_destination(AGENT).unwrap().unwrap();
    let refused = manager.runner_head_set_model(set, true).await.unwrap_err();
    assert_eq!(refused.code, "agent_move_released", "{refused:?}");
    assert_eq!(refused.message, released_refusal(&holder));
}
