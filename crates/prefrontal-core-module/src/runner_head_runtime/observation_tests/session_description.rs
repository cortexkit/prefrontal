//! What a Fonso's runner receives is what the description's record names.

use super::*;
use prefrontal_base::fetch_plan::plan::plan_identity;

#[test]
fn a_fonsos_plan_is_on_record_under_the_identity_its_runner_receives() {
    const CHILD: &str = "CORE_DESCRIBED_HEAD_PLAN_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // The launch nonce is process-cached; isolate the fake daemon's nonce.
        let output = prefrontal_process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
            .args(["--exact", "runner_head_runtime::observation_tests::session_description::a_fonsos_plan_is_on_record_under_the_identity_its_runner_receives", "--nocapture"])
            .env(CHILD, "1")
            .env(subc_protocol::SUBC_LAUNCH_NONCE_ENV, "described-head-plan")
            .env_remove("SUBC_LAUNCH_NONCE_FD")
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
    use crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon;
    let daemon = FakeSubcDaemon::for_refused_send_tests("described-head-plan");
    let (scratch, store, binding) = fixture_on_runner("opencode", "thalamus");
    store
        .register_head_session_scope(&binding.agent_id, 1)
        .unwrap();
    let manager = runtime(store.clone(), scratch.path());
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let head_scope = store.resolve_head_scope(&binding.native_session).unwrap();
        let scope_ref = head_scope.scope_ref.clone();
        let selector = crate::outbound_scope::core_scope_selector(
            &head_scope.scope_ref,
            head_scope.scope_epoch,
            &head_scope.attributes,
            "thalamus",
        )
        .unwrap();
        let port = SubcRunnerHeadPort {
            switching: false,
            manager: (*manager).clone(),
            read_access: manager.subscription_hub().runner_head_read_access(
                &binding.agent_id,
                "thalamus",
                "opencode",
                &binding.native_session,
                &binding.project_root,
            ),
            consumer: Arc::new(
                CatalogConsumer::connect(daemon.connection_file(), Default::default())
                    .await
                    .unwrap(),
            ),
            cached: None,
            module: "thalamus".into(),
            identity: BindIdentity::new("opencode".to_owned(), binding.native_session.clone()),
            selector,
            refresh_relaunch: false,
            plan_notes: false,
            capabilities: None,
            service_tiers: Value::Null,
            text_port: crate::fetch_plan::production::SubcPreflightPort::new(
                daemon.connection_file(),
            )
            .with_head_scope(head_scope.clone()),
            head_scope,
            root: scratch.path().to_path_buf(),
        };
        let method = crate::runner_head::OP_SESSION_SEND;
        let send = |name: &str| {
            json!({"send_id":name,"prompt":"hello",
                   "plan":{"tool_items":[],"composition":{"providers":[]},"name":name}})
        };
        let recorded = |plan: &Value| {
            store
                .session_description(&scope_ref, &plan_identity(plan).unwrap())
                .unwrap()
        };

        port.call(method, send("ordinary")).await.unwrap();
        let received = daemon.sends().pop().unwrap();
        let description = recorded(&received["plan"]).expect("the received plan is on record");
        assert_eq!(
            description.role_contract.as_deref(),
            Some("prefrontal/persona@1")
        );
        assert_eq!(
            description.agent_id.as_deref(),
            Some(binding.agent_id.as_str())
        );
        assert!(description.read_only);

        // Imports and moves to another harness send on this path instead.
        let staged = serde_json::to_vec(&json!({"method":method,"params":send("staged")})).unwrap();
        port.request_staged_history(method, staged, CallOptions::default())
            .await
            .unwrap();
        let received = daemon.sends().pop().unwrap();
        assert_eq!(received["send_id"], "staged");
        assert!(recorded(&received["plan"]).is_some());

        // The record comes before the send, so also a refused plan has one.
        daemon.refuse_next_send(json!({"code":"plan_drift","message":"another plan"}));
        port.call(method, send("refused")).await.unwrap_err();
        assert!(recorded(&send("refused")["plan"]).is_some());
    });
}
