//! A head bound to a runner and adopted, for the observation tests.

use super::*;

mod broca_plan_notes;
mod pi_plan_notes;

pub(super) fn fixture() -> (
    prefrontal_core_store::ScratchDir,
    Arc<AlfonsoCoreStore>,
    RunnerHeadBinding,
) {
    fixture_on_runner("opencode", "thalamus-harness")
}

pub(super) fn fixture_on_runner(
    harness: &str,
    runner: &str,
) -> (
    prefrontal_core_store::ScratchDir,
    Arc<AlfonsoCoreStore>,
    RunnerHeadBinding,
) {
    fixture_on_runner_with_plan(harness, runner, json!({}), "plan-one".into())
}

pub(super) fn fixture_on_runner_with_plan(
    harness: &str,
    runner: &str,
    plan: Value,
    plan_identity: String,
) -> (
    prefrontal_core_store::ScratchDir,
    Arc<AlfonsoCoreStore>,
    RunnerHeadBinding,
) {
    let scratch = prefrontal_core_store::ScratchDir::new("runner-head-observation");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "runner-head-observation",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    let binding = RunnerHeadBinding {
        agent_id: "head-observed".into(),
        runner_module: runner.into(),
        harness: harness.into(),
        native_session: "ses_observed".into(),
        project_root: scratch.path().to_string_lossy().into_owned(),
        model: json!({"provider":"p","model":"m"}),
        plan,
        plan_identity,
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    let binding = adopt_fixture_head(&store, &binding);
    (scratch, store, binding)
}

pub(super) fn adopt_fixture_head(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
) -> RunnerHeadBinding {
    store
        .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
        .unwrap();
    store.record_runner_head_plan(binding, 1).unwrap();
    store
        .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
        .unwrap();
    store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap()
}
