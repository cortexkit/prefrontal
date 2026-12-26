use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use prefrontal_core_store::{runner_head::RunnerHeadSubscriptionBinding, AlfonsoCoreStore};
use subc_protocol::ErrorBody;

use crate::manager_runtime::ManagerRuntime;
use crate::runner_head::RunnerHeadPort;
use crate::tool_result_diagnostics::{RunnerSource, RUNNER_PASS_BYTES};

const HEAD_BYTES: u64 = 3 * 1024 * 1024;

impl ManagerRuntime {
    pub(crate) async fn diagnostics_scan_runner_heads(&self, now: i64) -> Result<(), String> {
        static NEXT_START: AtomicUsize = AtomicUsize::new(0);
        let bindings = self
            .store
            .diagnostics_runner_head_bindings()
            .map_err(|error| error.to_string())?;
        scan_heads(
            &self.store,
            bindings,
            &NEXT_START,
            now,
            |binding| async move {
                self.runner_head_port(
                    &binding.agent_id,
                    &binding.harness,
                    &binding.native_session,
                    Path::new(&binding.project_root),
                    &binding.runner_module,
                )
                .await
                .map(|(port, _)| port)
            },
        )
        .await;
        Ok(())
    }
}

async fn scan_heads<P, F>(
    store: &AlfonsoCoreStore,
    mut bindings: Vec<RunnerHeadSubscriptionBinding>,
    next_start: &AtomicUsize,
    now: i64,
    mut port_for: impl FnMut(RunnerHeadSubscriptionBinding) -> F,
) where
    P: RunnerHeadPort,
    F: Future<Output = Result<P, ErrorBody>>,
{
    if bindings.is_empty() {
        return;
    }
    // Move the start before scanning, so a canceled pass cannot pin the order.
    let start = next_start.fetch_add(1, Ordering::Relaxed) % bindings.len();
    bindings.rotate_left(start);
    let mut bytes = RUNNER_PASS_BYTES;
    for binding in bindings {
        if bytes == 0 {
            break;
        }
        let session_id = binding.native_session.clone();
        let key = format!("runner:{}:{session_id}", binding.runner_module);
        let mut used = 0;
        let scan = async {
            let port = port_for(binding).await.map_err(|error| error.code)?;
            RunnerSource {
                session_id,
                source_key: key.clone(),
                port: &port,
                max_bytes: bytes.min(HEAD_BYTES),
            }
            .collect(store, now, &mut used)
            .await
        };
        let result = tokio::time::timeout(Duration::from_secs(5), scan).await;
        // A refusal before reading history costs no bytes; a partial scan that
        // fails or times out still costs the bytes it already read.
        bytes = bytes.saturating_sub(used);
        match result {
            Ok(Ok(())) => {}
            // The chat moved on to a new session, which gets its own source once
            // the binding names it.
            Ok(Err(error)) if error == cortexkit_role_llm_runner::errors::SESSION_LEFT => {}
            Ok(Err(error)) => {
                tracing::warn!(source = %key, %error, "tool-result diagnostics source skipped")
            }
            Err(_) => {
                tracing::warn!(source = %key, "tool-result diagnostics source timed out; skipped")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_test_support::ScratchDir;
    use serde_json::{json, Value};

    enum HeadPort {
        Malformed,
        Empty,
    }

    #[async_trait::async_trait]
    impl RunnerHeadPort for HeadPort {
        async fn call(&self, method: &str, _: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, "session.head");
            Ok(match self {
                Self::Malformed => json!("x".repeat(HEAD_BYTES as usize - 2)),
                Self::Empty => json!({}),
            })
        }
    }

    fn binding(id: usize) -> RunnerHeadSubscriptionBinding {
        RunnerHeadSubscriptionBinding {
            agent_id: format!("head-{id}"),
            runner_module: "thalamus-harness".into(),
            harness: "opencode".into(),
            native_session: format!("session-{id}"),
            project_root: String::new(),
            plan_identity: String::new(),
            adopted_at_ms: Some(1),
        }
    }

    #[test]
    fn diagnostics_lists_its_heads_without_loading_their_plans() {
        use prefrontal_core_store::runner_head::{
            binding_payload_reads_on_this_thread, RunnerHeadBinding,
        };

        let scratch = ScratchDir::new("runner-head-diagnostics-list");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "runner-head-diagnostics-list",
                scratch.path().join("store.sqlite").to_string_lossy(),
            ))
            .unwrap();
        // Recorded out of order: the answer is ordered by agent id. The third
        // head was never adopted, and diagnostics doesn't scan the last one's runner.
        for (agent, runner, adopted) in [
            ("head-b", "thalamus-pi", true),
            ("head-a", "thalamus-harness", true),
            ("head-c", "thalamus-harness", false),
            ("head-d", "broca", true),
        ] {
            let session = format!("session-{agent}");
            store
                .register_inbox_test_head(agent, "opencode", &session)
                .unwrap();
            store
                .record_runner_head_plan(
                    &RunnerHeadBinding {
                        agent_id: agent.into(),
                        runner_module: runner.into(),
                        harness: "opencode".into(),
                        native_session: session,
                        project_root: format!("/project/{agent}"),
                        model: json!({"provider":"p","model":"m"}),
                        plan: json!({"large_member":"x".repeat(80_000)}),
                        plan_identity: format!("plan-{agent}"),
                        host_started_at_ms: None,
                        adopted_at_ms: None,
                    },
                    1,
                )
                .unwrap();
            if adopted {
                assert!(store
                    .mark_runner_head_adopted(agent, &format!("plan-{agent}"), 2)
                    .unwrap());
            }
        }

        let before = binding_payload_reads_on_this_thread();
        let heads = store.diagnostics_runner_head_bindings().unwrap();
        assert_eq!(binding_payload_reads_on_this_thread(), before);
        let expected = ["head-a", "head-b"]
            .map(|agent| (&store.runner_head_binding(agent).unwrap().unwrap()).into());
        assert_eq!(heads, expected);
    }

    #[tokio::test]
    async fn failed_diagnostics_heads_refund_unused_bytes_and_rotate_past_expensive_failures() {
        let scratch = ScratchDir::new("runner-head-diagnostics");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "runner-head-diagnostics",
                scratch.path().join("store.sqlite").to_string_lossy(),
            ))
            .unwrap();
        let heads = (0..7).map(binding).collect::<Vec<_>>();
        let next_start = AtomicUsize::new(0);
        let mut attempted = Vec::new();
        let mut port_for = |binding: RunnerHeadSubscriptionBinding| {
            let id = binding.agent_id;
            let result = match id.as_str() {
                "head-0" | "head-1" | "head-2" => Err(ErrorBody::new("unreachable", "offline")),
                "head-3" | "head-4" | "head-5" => Ok(HeadPort::Malformed),
                _ => Ok(HeadPort::Empty),
            };
            attempted.push(id);
            std::future::ready(result)
        };
        let healthy = "runner:thalamus-harness:session-6";

        scan_heads(&store, heads.clone(), &next_start, 1, &mut port_for).await;
        assert!(store.diagnostics_tool_cursor(healthy).unwrap().is_none());
        for now in 2..=5 {
            scan_heads(&store, heads.clone(), &next_start, now, &mut port_for).await;
        }

        assert!(
            attempted
                .iter()
                .map(String::as_str)
                .take(6)
                .eq(["head-0", "head-1", "head-2", "head-3", "head-4", "head-5"]),
            "offline heads leave enough budget for the next three reads"
        );
        assert_eq!(
            store.diagnostics_tool_cursor(healthy).unwrap().as_deref(),
            Some(r#"{"next_ordinal":0}"#),
            "rotation reaches the healthy head after expensive failures fill the first pass"
        );
    }
}
