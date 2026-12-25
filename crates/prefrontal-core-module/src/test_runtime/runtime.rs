//! The runtime that tests start from, on a store of its own.

use std::sync::Arc;

use prefrontal_base::routing_cooldown::{PanelMember, RouteCooldownRecorder, RouteModelFact};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core_store::dev_descriptor;
use serde_json::json;

use crate::manager_runtime::ManagerRuntime;
use crate::test_runtime::route_cooldowns::FakeRouteCooldownRecorder;

pub fn runtime() -> Arc<ManagerRuntime> {
    let scratch = prefrontal_test_support::ScratchDir::new("alfonso-mgr");
    let dir = scratch.path().to_path_buf();
    let desc = dev_descriptor(
        "alfonso-mgr-test",
        dir.join("store.db").to_string_lossy().to_string(),
    );
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&desc)
            .expect("open store")
            .with_test_scratch(scratch),
    );
    let runtime = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
        store,
        dir.join("conn.json"),
        dir.join("store.db"),
        dir,
        Arc::new(FakeRouteCooldownRecorder::default()),
    ));
    runtime.core_ctx.projects_consumer.store(Arc::new(
        crate::task_lifecycle::launch_admission::tests::SingleRootAuthority,
    ));
    runtime
}

/// Hold the running budget of the fake project authorities used by launch fixtures.
pub fn hold_fixture_project_pools(
    rt: &ManagerRuntime,
) -> Vec<crate::project_worker_slots::ProjectSlot> {
    rt.core_config_files()
        .publish(crate::core_config::applied::fixtures::view(
            Some(json!({"workers":{"max_running":1}})),
            None,
        ));
    ["pj-single-fixture", "pj-openai-auth", "pj-foreign"]
        .into_iter()
        .map(|project| rt.work.project_slots.reserve(project, None).unwrap())
        .collect()
}

pub fn hold_task_project_pool(
    rt: &ManagerRuntime,
    task: &ManagerTaskRecord,
) -> crate::project_worker_slots::ProjectSlot {
    rt.core_config_files()
        .publish(crate::core_config::applied::fixtures::view(
            Some(json!({"workers":{"max_running":1}})),
            None,
        ));
    let project = crate::task_lifecycle::work_delivery_items::QueuedTask::from_record(task, 0)
        .project
        .unwrap();
    rt.work.project_slots.reserve(&project, Some(1)).unwrap()
}

pub fn runtime_with_cooldown_recorder(
    recorder: Arc<dyn RouteCooldownRecorder>,
) -> Arc<ManagerRuntime> {
    let scratch = prefrontal_test_support::ScratchDir::new("mgr-cd");
    let dir = scratch.path().to_path_buf();
    let desc = dev_descriptor(
        "alfonso-mgr-cooldown-test",
        dir.join("store.db").to_string_lossy().to_string(),
    );
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&desc)
            .expect("open store")
            .with_test_scratch(scratch),
    );
    let runtime = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
        store,
        dir.join("conn.json"),
        dir.join("store.db"),
        dir,
        recorder,
    ));
    runtime.core_ctx.projects_consumer.store(Arc::new(
        crate::task_lifecycle::launch_admission::tests::SingleRootAuthority,
    ));
    runtime
}

/// A runtime whose routing seats `members` (route key, context window) on every
/// panel selection and describes each by its own catalog fact, so a consult can
/// select its panel and size its evidence package without a routing module.
pub fn runtime_with_seated_panel(
    members: &[(&str, Option<u64>)],
) -> (Arc<ManagerRuntime>, Arc<FakeRouteCooldownRecorder>) {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    *recorder.panel_select_result.lock().unwrap() =
        Some(Ok(crate::routing_cooldown::RouteSelectPanelResult {
            members: members
                .iter()
                .map(|(route_key, context_window)| PanelMember {
                    seat_variant: None,
                    route_key: (*route_key).to_string(),
                    prompt_params: json!({}),
                    family: None,
                    temperature: None,
                    max_output_tokens: Some(64_000),
                    context_window: *context_window,
                })
                .collect(),
            runner_up: Vec::new(),
            shortfall: None,
            policy: None,
            decision_id: "dec-test-panel".to_string(),
        }));
    {
        let mut facts = recorder.model_facts_by_route.lock().unwrap();
        for (route_key, context_window) in members {
            facts.insert(
                (*route_key).to_string(),
                RouteModelFact {
                    known: true,
                    supports_vision: None,
                    family: None,
                    family_source: None,
                    max_output_tokens: Some(64_000),
                    context_window: *context_window,
                },
            );
        }
    }
    let runtime = runtime_with_cooldown_recorder(recorder.clone());
    let worktree_root = runtime.core_ctx.project_root.join("worktrees");
    std::fs::create_dir_all(&worktree_root).unwrap();
    runtime.core_ctx.worktrees.lock().unwrap().root =
        Some(worktree_root.to_string_lossy().into_owned());
    (runtime, recorder)
}
