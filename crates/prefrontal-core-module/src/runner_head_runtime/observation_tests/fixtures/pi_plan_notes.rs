use super::*;
use crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon;

#[test]
fn pi_plan_notes_scoped_head_reads_describe_capabilities() {
    const CHILD: &str = "CORE_PI_PLAN_NOTES_DESCRIBE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // The launch nonce and scope owner live for the process, not the test.
        let name = concat!(
            module_path!(),
            "::pi_plan_notes_scoped_head_reads_describe_capabilities"
        )
        .split_once("::")
        .unwrap()
        .1;
        let output =
            prefrontal_process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args(["--exact", name, "--nocapture"])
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

    install_isolated_fixture_nonce("pi-plan-notes-reader");
    use crate::flow_relay::test_support::{scope_owner, ScopeDaemon};
    use crate::scope_owner::{clear_current_scope_owner, set_current_scope_owner, RunScopeOwner};

    let daemon = FakeSubcDaemon::for_refused_send_tests("pi-plan-notes-head-describe");
    let (scratch, store, binding) = fixture_on_runner("pi", "thalamus-harness");
    store
        .register_head_session_scope(&binding.agent_id, 1)
        .unwrap();
    let manager = ManagerRuntime::new_for_tests(
        store.clone(),
        daemon.connection_file().to_owned(),
        scratch.path().join("core.sqlite"),
        scratch.path().to_owned(),
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let owner: Arc<dyn RunScopeOwner> =
                scope_owner(&store, Arc::new(ScopeDaemon::default())).await;
            set_current_scope_owner(owner.clone());

            // The shipping Pi description lists plan_notes alongside the limits.
            let describe: Value = serde_json::from_slice(include_bytes!(
                "../../../../../../test-vectors/pi-plan-notes-v1/pi-describe.reply.json"
            ))
            .unwrap();
            let mut without_notes = describe.clone();
            without_notes["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|group| group != "plan_notes");
            daemon.set_describe_result(without_notes.clone());
            let (mut port, _) = manager
                .runner_head_port(
                    &binding.agent_id,
                    &binding.harness,
                    &binding.native_session,
                    scratch.path(),
                    &binding.runner_module,
                )
                .await
                .unwrap();
            assert_eq!(port.describe().await.unwrap(), without_notes);
            assert!(!port.declares_plan_notes());

            daemon.set_describe_result(describe.clone());
            assert!(port.forget_cached_describe());
            assert_eq!(port.describe().await.unwrap(), describe);
            assert!(port.declares_plan_notes());
            let groups = port.declared_capabilities().unwrap();
            for group in ["plan_notes", "max_steps", "max_output_tokens"] {
                assert!(
                    groups.iter().any(|declared| declared == group),
                    "pi-describe.reply.json: {group}"
                );
            }
            assert!(clear_current_scope_owner(&owner));
        });
}
