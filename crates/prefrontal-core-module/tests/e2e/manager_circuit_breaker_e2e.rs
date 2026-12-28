#![forbid(unsafe_code)]

//! E2E for the circuit breaker: 20 CONSECUTIVE identical tool calls (same name + input) trip
//! the death-loop breaker, and the slow-cadence drain terminalizes the task as `circuit_breaker`
//! (failed, so the parent can revive it with a follow-up prompt). Diverse inputs / distinct
//! calls must NOT trip it.
//!
//! To reproduce with the sibling service checkout:
//!   cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --test e2e --run-ignored all manager_circuit_breaker_e2e::

use crate::manager_llm_runner_substrate_e2e::{
    init_git_project_at, llm_control, start_mason_rig, wait_for_llm_subscription,
};
use serde_json::json;
use tokio::time::{Duration, Instant};

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn diverse_tool_calls_do_not_trip_the_breaker() {
    let worktrees = crate::common::unique_temp_dir("circuit-breaker-worktrees");
    let (mut rig, llm, _runner, _aft) =
        start_mason_rig("prefrontal-core-cb-b", false, Some(&worktrees), |root| {
            init_git_project_at(root);
        })
        .await;
    let launched = rig
        .launch_work(
            "parent-opencode",
            "Inspect the files",
            "Circuit breaker worker",
        )
        .await;
    rig.launch_wait_running(&launched.task_id).await;
    let stream = wait_for_llm_subscription(&llm, 1).await;
    let before = rig.status().await["lastEventSeq"].as_u64().unwrap();

    // 30 calls but each with a DISTINCT input → the consecutive-identical window keeps resetting,
    // so the breaker never trips (genuine exploration, not a death loop).
    for i in 1..=30 {
        stream
            .send(llm_control(
                i,
                0,
                json!({
                    "type": "tool_call",
                    "call": {
                        "tool_name": "bash",
                        "input": {"command": format!("ls dir_{i}")},
                        "tool_call_id": format!("part_{i}")
                    }
                }),
            ))
            .unwrap();
    }
    // Wait for Core to process all 30 tool calls before checking the breaker.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status = rig.status().await;
        if status["lastEventSeq"].as_u64().unwrap() >= before + 30
            && status["lastEventType"] == "tool_call"
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "tool calls were not observed: {status}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    rig.sweep().await;

    let st = rig.task_state(&launched.task_id).await;
    assert_eq!(
        st["taskState"], "running",
        "diverse inputs are not a death loop"
    );
    let _ = std::fs::remove_dir_all(&worktrees);
}
