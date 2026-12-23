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

async fn wait_for(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(LIMIT, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("observed refetch did not reach the expected stage");
}
