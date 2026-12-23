use super::*;
use crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon;
use prefrontal_base::broca_plan_notes_samples as notes;

#[test]
fn broca_plan_notes_scoped_head_describe_and_capability_retry() {
    const CHILD: &str = "CORE_BROCA_PLAN_NOTES_DESCRIBE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // A child keeps the process-wide launch nonce and scope owner isolated.
        let output =
            prefrontal_process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args([
                    "--exact",
                    concat!(
                        module_path!(),
                        "::broca_plan_notes_scoped_head_describe_and_capability_retry"
                    )
                    .split_once("::")
                    .unwrap()
                    .1,
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }

    install_isolated_fixture_nonce("plan-notes-reader-check");
    let daemon = FakeSubcDaemon::for_refused_send_tests("plan-notes-head-describe");
    let (scratch, store, binding) = fixture_on_runner_with_plan(
        "broca",
        "broca",
        json!({
            "model":{"provider":"anthropic","model":"claude-test"},
            "system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{"options":{}}}]
        }),
        "plan-one".into(),
    );
    store
        .register_head_session_scope(&binding.agent_id, 1)
        .unwrap();
    let manager = ManagerRuntime::new_for_tests(
        store.clone(),
        daemon.connection_file().to_owned(),
        scratch.path().join("core.sqlite"),
        scratch.path().to_owned(),
    );
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        use crate::flow_relay::test_support::{scope_owner, ScopeDaemon};
        use crate::scope_owner::{clear_current_scope_owner, set_current_scope_owner, RunScopeOwner};
        let owner: Arc<dyn RunScopeOwner> = scope_owner(&store, Arc::new(ScopeDaemon::default())).await;
        set_current_scope_owner(owner.clone());

        let fresh = notes::result(notes::DESCRIBE);
        let without_notes = notes::describe_without_plan_notes();
        assert_eq!(runner_capabilities(&without_notes), runner_capabilities(&fresh));
        let mut before = without_notes;
        // The cached runner still used per-send cache options. Its replacement
        // refuses one, so core has to discover the new describe on the same route.
        before["capabilities"].as_array_mut().unwrap().retain(|value| value != "cache_policy");
        daemon.set_describe_result(before.clone());
        let (mut port, _) = manager.runner_head_port(&binding.agent_id, &binding.harness, &binding.native_session, scratch.path(), &binding.runner_module).await.unwrap();
        assert_eq!(check_runner_head_describe("broca", port.describe().await).unwrap(), before);
        assert!(!port.declares_plan_notes());

        daemon.set_describe_result(fresh.clone());
        daemon.refuse_next_send(json!({"code":"invalid_params", "message":"unsupported cache member", "detail":{"field":"cache"}}));
        let answer = manager.runner_head_send(&binding.agent_id, json!({"send_id":"plan-notes-head", "prompt":"Continue"})).await.unwrap();
        assert_eq!(answer["run_id"], "run-plan-notes-head");
        let sends = daemon.sends();
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0]["send_id"], sends[1]["send_id"]);
        assert!(sends[0].get("cache").is_some());
        assert!(sends[1].get("cache").is_none());
        assert_eq!(port.describe().await.unwrap(), fresh);
        assert!(port.declares_plan_notes());
        assert!(port.declared_capabilities().unwrap().iter().any(|group| group == "plan_notes"));
        assert!(clear_current_scope_owner(&owner));
    });
}
