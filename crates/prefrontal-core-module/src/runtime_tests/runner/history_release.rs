//! The release of sealed parts over the runners' real wire bodies.

use std::sync::Arc;

use prefrontal_core::manager::substrate::WorkerPlacement;
use serde_json::{json, Value};
use subc_protocol::RouteTarget;

use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBrocaRuntime as _;
use crate::test_support::runner::ScriptedBroca;

const RELEASE_PART: &str = "sealed_history.release_part";

fn runner(store: &str) -> Arc<ScriptedBroca> {
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            assert_eq!(request["method"], RELEASE_PART);
            Ok(json!({"released": true}))
        })
    }));
    *runner.description.lock().unwrap() = json!({
        "majors": [{"version": "llm-runner/v1"}],
        "capabilities": ["session_retention", "sealed_history"],
        "sealed_history": {"store": store, "reads": [store]},
    });
    runner
}

fn part_calls(runner: &ScriptedBroca) -> Vec<(RouteTarget, Value)> {
    let calls = runner.calls.lock().unwrap();
    calls
        .iter()
        .filter(|(_, _, request)| request["method"] == RELEASE_PART)
        .map(|(target, _, request)| (target.clone(), request["params"].clone()))
        .collect()
}

/// The stores deliberately don't have the modules' names: only the runner's own
/// declaration says whose store is whose.
#[tokio::test]
async fn a_part_goes_to_the_runner_that_declares_its_store_and_others_wait() {
    let (maple, cedar) = (runner("maple"), runner("cedar"));
    let rt = cedar.runtime();
    for (runner, placement) in [
        (
            &maple,
            WorkerPlacement::new("thalamus-harness", Some("opencode2")),
        ),
        (&cedar, WorkerPlacement::new("broca", Some("broca"))),
    ] {
        rt.work
            .set_worker_runner_for_test(runner.placed_consumer(rt.store.clone(), placement));
    }
    rt.store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "INSERT INTO runner_history_part_release(store,locator,incarnation,agent_id,request_key,
                    requested_at_ms,next_attempt_at_ms)
                 VALUES('maple','part-1-of-chat-a','generation-1','agent','release-one',1,1),
                       ('birch','part-2-of-chat-a','generation-1','agent','release-two',1,1);",
            )
        })
        .unwrap();

    rt.work.run_runner_session_release_pass_at(10).await;
    assert!(part_calls(&cedar).is_empty());
    let calls = part_calls(&maple);
    assert_eq!(calls.len(), 1);
    assert!(matches!(
        &calls[0].0,
        RouteTarget::ManagementSurface { module_id } if module_id == "thalamus-harness"
    ));
    assert_eq!(
        calls[0].1,
        json!({
            "part": {"store": "maple", "locator": "part-1-of-chat-a", "incarnation": "generation-1"},
            "request_key": "release-one",
        })
    );
    let rows = rt.store.list_history_part_releases().unwrap();
    let state: Vec<_> = rows
        .iter()
        .map(|row| (row.part.store.as_str(), row.outcome.as_deref()))
        .collect();
    assert_eq!(state, [("birch", None), ("maple", Some("released"))]);

    // The missing runner comes up later, and its part goes then.
    cedar.description.lock().unwrap()["sealed_history"]["store"] = json!("birch");
    rt.work
        .run_runner_session_release_pass_at(10 + 3_600_000)
        .await;
    assert_eq!(part_calls(&cedar).len(), 1);
    assert_eq!(part_calls(&maple).len(), 1);
}
