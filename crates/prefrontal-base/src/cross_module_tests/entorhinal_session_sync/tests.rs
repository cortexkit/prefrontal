use crate::entorhinal_session_sync::tests::{
    end_session_request, runner_backfill_done, store, Fake, NOW,
};
use crate::entorhinal_session_sync::*;
use crate::entorhinal_sessions::{END, REGISTER};
use prefrontal_core_store::entorhinal_session_sync::{EntorhinalSyncOp, EntorhinalSyncOutcome};
use prefrontal_test_support::test_absolute_path;
use serde_json::json;

#[tokio::test]
async fn already_revived_negatively_cached_worker_registers_on_next_sync_and_ends_old_session() {
    use crate::entorhinal_sessions::{Advertised, BrocaRegistrations};
    let (_scratch, store) = store("entorhinal-revived-sync");
    prefrontal_core_store::agent_details_fixtures::seed(&store).unwrap();
    let fresh = "bg_revived-context-revival-run-sid-before-2";
    let bound = format!("alfonso:{fresh}");
    let sessions = BrocaRegistrations::default();
    let fake = Fake {
        binding_root: Some(test_absolute_path!("/fixture").into()),
        ..Default::default()
    };
    let identity = crate::llm_runner_consumer::bind_identity(
        std::path::Path::new(test_absolute_path!("/fixture")),
        fresh,
    );
    sessions
        .before_send_using(
            Some(&store),
            &identity,
            std::path::Path::new(test_absolute_path!("/fixture")),
            &fake,
            Advertised { network: false },
            None,
        )
        .await;
    assert_eq!(sessions.unattributed_counts().get("oneshot"), Some(&1));
    assert!(fake.calls(REGISTER).is_empty());

    prefrontal_core_store::agent_details_fixtures::seed_legacy_revived(&store).unwrap();
    // Keep the legacy row shape, but use the same native root as the fake runner.
    #[cfg(windows)]
    rusqlite::Connection::open(_scratch.path().join("store.sqlite"))
        .unwrap()
        .execute(
            "UPDATE manager_task SET substrate_run_json = json_set(substrate_run_json, '$.last_send.project_root', ?1) WHERE background_task_id = 'bg_revived'",
            [test_absolute_path!("/fixture")],
        )
        .unwrap();
    runner_backfill_done(&store);
    // Reproduce a worker revived before session history and retirement queues
    // were recorded, with a settled runner-backfill receipt for the old task.
    store
        .record_entorhinal_sync_outcome(
            "bg_revived",
            EntorhinalSyncOp::Runner,
            &EntorhinalSyncOutcome::Registered,
            None,
            NOW - 10,
        )
        .unwrap();
    let reply = crate::agent_details::build(
        &store,
        json!({"agentId":"agent_ffffffff"}),
        NOW,
        &Default::default(),
        &Default::default(),
    )
    .unwrap();
    assert!(reply["running"][0].get("session").is_none());
    sessions
        .before_send_using(
            Some(&store),
            &identity,
            std::path::Path::new(test_absolute_path!("/fixture")),
            &fake,
            Advertised { network: false },
            None,
        )
        .await;
    assert!(
        fake.calls(REGISTER).is_empty(),
        "the send cache is still negative"
    );

    let report = run_pass(&store, &fake, true, NOW, 20).await;
    assert_eq!(report.registered, 1, "{report:?}");
    assert!(store.agent_work_session_registered(&bound).unwrap());
    let reply = crate::agent_details::build(
        &store,
        json!({"agentId":"agent_ffffffff"}),
        NOW,
        &Default::default(),
        &Default::default(),
    )
    .unwrap();
    for section in ["work", "running"] {
        let row = &reply[section][0];
        assert_eq!(
            row["session"],
            json!({"runner":"broca","harness":"broca","session":bound})
        );
        assert_eq!(
            row["session"]["session"],
            row["executions"].as_array().unwrap().last().unwrap()["session"]
        );
    }
    let ended = fake.calls(END);
    assert!(ended.contains(&end_session_request("alfonso:bg_revived")));
    assert!(!ended.iter().any(|call| call.contains(fresh)));
    assert!(!fake
        .calls("session.head")
        .iter()
        .any(|call| call.contains(fresh)));
    let registered = fake.calls(REGISTER).len();
    run_pass(&store, &fake, true, NOW + 1, 20).await;
    assert_eq!(fake.calls(REGISTER).len(), registered);
    assert_eq!(fake.calls(END).len(), ended.len());
}
