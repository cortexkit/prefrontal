//! Verify the fast launch reply delivered to the head through its work tool.

use crate::common;

use std::time::{Duration, Instant};

use super::manager_llm_runner_substrate_e2e::{init_git_project_at, start_mason_rig};
use common::host_rig::Rig;
use serde_json::json;

async fn prepare_launch_route(rig: &mut Rig) -> common::TestRoute {
    let store = rig.core_store_path();
    common::ensure_head(&store, "opencode", "ses_parent");
    // Scope publication and route binding are fixture setup, not part of the
    // launch RPC's reply budget. Finish both before starting either stopwatch.
    common::head_tool_route_open(&mut rig.consumer, &store, 70_000, "opencode", "ses_parent").await
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn fast_runner_send_keeps_full_launch_reply() {
    let wt_root = common::unique_temp_dir("launch-budget-worktrees");
    let (mut rig, _runner, _stop, _aft) =
        start_mason_rig("launch-budget-fast", false, Some(&wt_root), |root| {
            init_git_project_at(root);
        })
        .await;

    let launch_route = prepare_launch_route(&mut rig).await;
    let begun = Instant::now();
    let reply = common::head_tool_call(
        &mut rig.consumer,
        launch_route,
        70_001,
        "work",
        "launch-budget-fast",
        json!({"action":"run","prompt":"Do the work", "title":"Fast worker launch", "iq":50, "eq":50}),
    )
    .await;
    let elapsed = begun.elapsed();

    assert!(
        elapsed < Duration::from_secs(5),
        "fast path must not wait the budget out, got {elapsed:?}: {reply}"
    );
    let launch = common::head_runner::WorkLaunch::from_tool_reply(reply);
    assert!(
        launch.text.lines().any(|line| line == "Status: running"),
        "fast path reports a bound running execution: {}",
        launch.text,
    );
    let task = rig.task_state(&launch.task_id).await;
    assert!(
        task["sessionId"].as_str().is_some_and(|id| !id.is_empty()),
        "{task}"
    );
    let _ = std::fs::remove_dir_all(&wt_root);
}
