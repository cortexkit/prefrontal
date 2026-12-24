use super::*;
use crate::runner_head_refresh::RefetchClaim;
use crate::runtime_tests::runner::llm_runner_consumer_stream::{FakeSubcDaemon, SyncedScopeOwner};
use crate::scope_owner::{self, RunScopeOwner, SyncedView};
use crate::subscription_hub::HeadSubscriptionStream;
use std::time::Duration;

const LIMIT: Duration = Duration::from_secs(10);

struct HeldScope(Arc<dyn RunScopeOwner>);

impl Drop for HeldScope {
    fn drop(&mut self) {
        scope_owner::clear_current_scope_owner(&self.0);
    }
}

struct Rig {
    runtime: Arc<ManagerRuntime>,
    binding: RunnerHeadBinding,
    _scope: HeldScope,
    _scratch: prefrontal_core_store::ScratchDir,
}

impl Rig {
    fn new(daemon: &FakeSubcDaemon, runner: &str, tool_versions: bool) -> Self {
        let mut describe = FakeSubcDaemon::role_describe_fixture();
        describe["capabilities"] = if tool_versions {
            json!(["session_change", "tool_versions"])
        } else {
            json!(["session_change"])
        };
        daemon.set_describe_result(describe);

        let plan = json!({"composition":{"providers":[]}});
        let identity = crate::fetch_plan::plan::plan_identity(&plan).unwrap();
        let (scratch, store, binding) = fixture_on_runner_with_plan("pi", runner, plan, identity);
        store
            .register_head_session_scope(&binding.agent_id, 3)
            .unwrap();
        let scope = store.resolve_head_scope(&binding.native_session).unwrap();
        let mut view = SyncedView::default();
        view.scopes.insert(scope.scope_ref, scope.scope_epoch);
        let owner: Arc<dyn RunScopeOwner> = Arc::new(SyncedScopeOwner::new(view));
        scope_owner::set_current_scope_owner(owner.clone());
        let runtime = Arc::new(ManagerRuntime::new_for_tests(
            store,
            daemon.connection_file().into(),
            scratch.path().join("core.sqlite"),
            scratch.path().into(),
        ));
        Self {
            runtime,
            binding,
            _scope: HeldScope(owner),
            _scratch: scratch,
        }
    }

    fn params(&self) -> Value {
        json!({"agent_id": self.binding.agent_id, "refetch": "aft"})
    }

    fn assert_one_refetch(&self, daemon: &FakeSubcDaemon) {
        assert_eq!(
            daemon.refreshes(),
            vec![json!({
                "plan": self.binding.plan, "generation": 1,
                "policy": "immediately", "refetch": ["aft"],
            })]
        );
    }
}

fn executor() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn runner_head_refresh_cues_a_provider_refetch() {
    let daemon = FakeSubcDaemon::start("head-cue-refetch", vec![]);
    executor().block_on(async {
        let rig = Rig::new(&daemon, "head-cue-runner", true);
        let reply = rig.runtime.runner_head_refresh(rig.params()).await.unwrap();
        rig.assert_one_refetch(&daemon);
        assert_eq!(reply["agent_id"], rig.binding.agent_id);
        assert_eq!(reply["refresh"]["outcome"], "accepted");
        assert_eq!(reply["refresh"]["generation"], 1);
    });
}

#[test]
fn runner_head_refresh_refetch_requires_tool_versions() {
    let daemon = FakeSubcDaemon::start("head-cue-refetch-unsupported", vec![]);
    executor().block_on(async {
        let rig = Rig::new(&daemon, "head-unsupported-runner", false);
        let error = rig
            .runtime
            .runner_head_refresh(rig.params())
            .await
            .unwrap_err();
        assert_eq!(error.code, "runner_head_tool_versions_unadvertised");
        assert!(daemon.refreshes().is_empty());
    });
}

#[tokio::test]
async fn runner_head_refresh_refetch_refuses_incompatible_options() {
    let (scratch, store, binding) = fixture();
    let runtime = runtime(store, scratch.path());
    for (field, value) in [
        ("flush", json!(true)),
        ("policy", json!("notes_until_rebuild")),
        ("enroll_compaction", json!(true)),
    ] {
        let mut request = json!({"agent_id": binding.agent_id, "refetch": "aft"});
        request[field] = value;
        let error = runtime.runner_head_refresh(request).await.unwrap_err();
        assert_eq!(error.code, "invalid_params", "{field}");
        assert!(error.message.contains("immediately"), "{field}: {error:?}");
    }
}

#[test]
fn runner_head_refresh_cue_coalesces_with_in_flight_tool_changed_refetch() {
    let daemon = FakeSubcDaemon::start("head-cue-coalescing", vec![]);
    executor().block_on(async {
        let rig = Rig::new(&daemon, "head-coalescing-runner", true);
        let lock = crate::runner_head_refresh::head_lock(&rig.binding.agent_id).await;
        let (port, _) = port();
        let subscription = chat_subscription(&rig.runtime, &rig.binding, &port);
        subscription
            .ingest(
                serde_json::from_slice(include_bytes!(
            "../../../../../test-vectors/agent-runner-tool-versions-v1/pi/tool-changed.json"
        ))
                .unwrap(),
            )
            .await
            .unwrap();
        let mut request = rig.params();
        request["policy"] = json!("immediately");
        let error = tokio::time::timeout(LIMIT, rig.runtime.runner_head_refresh(request))
            .await
            .expect("the cue must not wait behind the observed refetch")
            .unwrap_err();
        assert_eq!(error.code, "runner_head_refetch_in_flight");

        drop(lock);
        let binding = &rig.binding;
        wait_for(|| {
            RefetchClaim::acquire(
                &binding.runner_module,
                &binding.harness,
                &binding.native_session,
                "aft",
            )
            .is_some()
        })
        .await;
        // The queued tool_changed refetch claims provider `aft`, but the applied
        // plan has no tools from it. Taking the lock must not lead to a refresh.
        assert!(daemon.refreshes().is_empty());
    });
}

/// A `room` pin from before its argument schema changed incompatibly.
const OLD_ROOM_PIN: &str =
    "tp2:room:a4f504bc99cfb94cfaf9d92dd031a3dc059de7808a977be04f5886baa5332a0b:1";

/// A call to core's own `room` tool with an older major's pin is refused, and the
/// runner reports that refusal as `tool_changed`. Core must then refetch its own
/// catalog for this head once, although the plan itself has not changed: a plan
/// names its tools, never their versions.
#[test]
fn an_owned_tool_major_refusal_refetches_cores_catalog_once() {
    use crate::fetch_plan::plan::CORE_PROVIDER;
    use crate::persona_selection_test_support::{package_pin, publish_catalog};
    use cortexkit_role_tool_provider::call::VersionedSchemaPin;
    use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;

    let daemon = FakeSubcDaemon::start("owned-tool-major", vec![]);
    // The daemon answers `session.baseline` and `route.close` only with a catalog set.
    daemon.set_refetch_catalog(json!({}), json!({}));
    daemon.set_tool_provider(
        "aft",
        json!([{"name": "read", "capabilities": ["code.read/v1"], "input_schema": {"type": "object"}}]),
    );
    let mut describe = FakeSubcDaemon::role_describe_fixture();
    describe["capabilities"] = json!(["plans", "session_change", "live_events", "tool_versions"]);
    daemon.set_describe_result(describe);

    let scratch = prefrontal_core_store::ScratchDir::new("owned-tool-major");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "owned-tool-major",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    let mut binding = RunnerHeadBinding {
        agent_id: "head-owned-tool".into(),
        runner_module: "owned-tool-runner".into(),
        harness: "pi".into(),
        native_session: "ses_owned_tool".into(),
        project_root: scratch.path().to_string_lossy().into_owned(),
        model: json!({"provider":"p","model":"m"}),
        plan: Value::Null,
        plan_identity: String::new(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store
        .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
        .unwrap();
    store
        .register_head_session_scope(&binding.agent_id, 1)
        .unwrap();
    let scope = store.resolve_head_scope(&binding.native_session).unwrap();
    let mut view = SyncedView::default();
    view.scopes.insert(scope.scope_ref, scope.scope_epoch);
    let owner: Arc<dyn RunScopeOwner> = Arc::new(SyncedScopeOwner::new(view));
    scope_owner::set_current_scope_owner(owner.clone());
    let _scope = HeldScope(owner);
    let runtime = Arc::new(ManagerRuntime::new_for_tests(
        store.clone(),
        daemon.connection_file().into(),
        scratch.path().join("core.sqlite"),
        scratch.path().into(),
    ));

    executor().block_on(async {
        // The head's persona decides which of core's tools it has.
        let persona = package_pin(
            scratch.path(),
            json!({
                "schema":"ck-package/v1", "name":DEFAULT_HEAD_PERSONA, "version":"1.0.0",
                "kind":"persona", "summary":"Test persona with rooms", "license":"MIT",
                "source":"https://example.test/personas",
                "requires":{"capabilities":[],"packages":{}},
                "body":{"prompt":"prompt.jinja", "skills":[], "flows":[], "capabilities":[
                    {"capability":"prefrontal:rooms/v1", "need":"mandatory"}
                ]}
            }),
            None,
            "Use rooms.",
            true,
        );
        publish_catalog(&runtime, scratch.path(), &[persona]).await;
        assert!(runtime
            .installed_packages()
            .persona(DEFAULT_HEAD_PERSONA)
            .is_some());

        // Bind the plan core composes for this head, with the older `room` in the
        // definitions the runner applied.
        let request = AdoptRequest {
            agent_id: binding.agent_id.clone(),
            runner_module: binding.runner_module.clone(),
            project_root: binding.project_root.clone(),
            model: crate::runner_head::binding_model(&binding).unwrap(),
        };
        let target = runtime.runner_head_plan_target(&request).await.unwrap();
        let plan = runtime
            .compose_refresh(&request, &target, false, false)
            .await
            .unwrap();
        let mut applied = plan.tool_definitions;
        let room = applied.get_mut("room").expect("the head has `room`");
        assert_eq!(room["module"], CORE_PROVIDER);
        room["version"] = json!("1.0.0");
        room["input_schema"] = json!({"type": "object"});
        binding.plan = plan.value;
        binding.plan_identity = plan.identity;
        runtime
            .record_composed_runner_head_plan(
                &binding,
                &plan.app_server_state,
                &applied,
                2,
                plan.catalog_guard.as_ref(),
                plan.head_route_projection,
                None,
            )
            .await
            .unwrap();
        assert!(store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 3)
            .unwrap());
        let binding = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();

        // The runner copies `expected` and `current` into its event only when the
        // refusal names the called tool and the pin the call carried.
        let tool = crate::runner_head_tools::catalog_tool("room").unwrap();
        let refusal = crate::forwarding_provider::check_owned_call_pin(&json!(OLD_ROOM_PIN), &tool)
            .unwrap_err();
        assert_eq!(refusal.code, "tool_major_changed");
        let detail = refusal.detail.unwrap();
        assert_eq!(detail["tool"], "room");
        assert_eq!(detail["expected"], OLD_ROOM_PIN);
        assert!(matches!(
            VersionedSchemaPin::parse(detail["current"].as_str().unwrap()).unwrap(),
            VersionedSchemaPin::Tp2(pin) if pin.tool == "room" && pin.major != 1
        ));

        let logs = crate::log_capture::LogCapture::default();
        let _logs = tracing::subscriber::set_default(logs.clone());
        let (port, _) = port();
        let subscription = chat_subscription(&runtime, &binding, &port);
        // The model may repeat the call: the runner reports every refusal.
        for position in 1..=2 {
            subscription
                .ingest(
                    serde_json::from_value(json!({
                        "kind": "control", "cursor": {"opaque_position": position},
                        "event": {
                            "type": "tool_changed", "provider": CORE_PROVIDER,
                            "tool": detail["tool"], "expected": detail["expected"],
                            "current": detail["current"],
                        },
                    }))
                    .unwrap(),
                )
                .await
                .unwrap();
            wait_for(|| {
                RefetchClaim::acquire(
                    &binding.runner_module,
                    &binding.harness,
                    &binding.native_session,
                    CORE_PROVIDER,
                )
                .is_some()
            })
            .await;
            assert_eq!(
                daemon.refreshes(),
                vec![json!({
                    "plan": binding.plan, "generation": 1,
                    "policy": "immediately", "refetch": [CORE_PROVIDER],
                })],
                "after refusal {position}: {:?}",
                logs.entries()
            );
        }
    });
}

async fn wait_for(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(LIMIT, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("observed refetch did not reach the expected stage");
}
