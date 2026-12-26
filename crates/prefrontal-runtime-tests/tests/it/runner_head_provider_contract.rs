//! Exercise the provider-refresh contract without compiling core's unrelated unit fixtures.

use async_trait::async_trait;
use prefrontal_core_module as core_module;
use prefrontal_core_module::fetch_plan;
use prefrontal_core_module::runner_head::RunnerHeadPort;
use prefrontal_core_module::runner_head_refresh::{refresh_composed, Policy, RefreshAction};
use prefrontal_core_module::runner_head_tools::*;
use prefrontal_core_store::{runner_head::RunnerHeadBinding, AlfonsoCoreStore};
use serde_json::{json, Value};
use std::collections::{BTreeSet, VecDeque};
use std::sync::Mutex;
use subc_protocol::ErrorBody;

#[path = "../../../prefrontal-runners/src/runner_head_provider_refresh_tests.rs"]
mod provider_flaps;
#[path = "../../../prefrontal-runners/src/runner_head_tools_tests.rs"]
mod runner_tools;

#[test]
fn captured_mixed_role_describe_confirms_tool_provider() {
    use sha2::{Digest, Sha256};
    let bytes = include_bytes!(
        "../../../prefrontal-core-module/tests/fixtures/role_describe.magic_context.8dc42c6d.json"
    );
    assert_eq!(bytes.len(), 70_799);
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "df661a34dc93d5134db1487da5240b484fc5ca1f504deb66b866b4905e847af2"
    );
    let description = serde_json::from_slice(bytes).unwrap();
    assert!(fetch_plan::preflight::describe_confirms_tool_provider(
        &description
    ));
}

struct Runner {
    calls: Mutex<Vec<(String, Value)>>,
    replies: Mutex<VecDeque<Result<Value, ErrorBody>>>,
}

#[async_trait]
impl RunnerHeadPort for Runner {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.calls.lock().unwrap().push((method.to_owned(), params));
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected runner call")
    }
}

fn runner(replies: Vec<Result<Value, ErrorBody>>) -> Runner {
    Runner {
        calls: Mutex::new(vec![]),
        replies: Mutex::new(replies.into()),
    }
}

fn setup() -> (AlfonsoCoreStore, RunnerHeadBinding) {
    setup_with_scratch(prefrontal_core_store::ScratchDir::new(
        "runner-head-provider-contract",
    ))
}

fn setup_with_scratch(
    scratch: prefrontal_core_store::ScratchDir,
) -> (AlfonsoCoreStore, RunnerHeadBinding) {
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "head-provider-contract",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
    store
        .register_inbox_test_head("head", "opencode", "session")
        .unwrap();
    let binding = RunnerHeadBinding {
        agent_id: "head".into(),
        runner_module: "runner".into(),
        harness: "opencode".into(),
        native_session: "session".into(),
        project_root: "/project".into(),
        model: json!({}),
        plan: json!({}),
        plan_identity: "initial".into(),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    store.record_runner_head_plan(&binding, 1).unwrap();
    store
        .mark_runner_head_adopted("head", "initial", 1)
        .unwrap();
    (store, binding)
}

fn accepted(generation: u64, policy: Policy) -> Result<Value, ErrorBody> {
    Ok(
        json!({"accepted_generation":generation, "pending":{"generation":generation, "policy":policy},
        "run_in_progress":false, "applies_from_next_run":policy == Policy::Immediately}),
    )
}

fn pending(generation: u64) -> Result<Value, ErrorBody> {
    Ok(json!({"state":"ready", "baseline":{
        "accepted_generation":generation, "applied_generation":0,
        "pending":{"generation":generation, "policy":"on_prefix_rebuild"}
    }}))
}

fn tools(plan: &Value) -> BTreeSet<(String, String)> {
    plan["composition"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|provider| {
            provider["tools"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|tool| {
                    (
                        provider["provider"].as_str().unwrap().to_owned(),
                        tool["name"].as_str().unwrap().to_owned(),
                    )
                })
        })
        .collect()
}
