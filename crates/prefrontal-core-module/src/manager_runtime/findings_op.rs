use std::sync::Arc;

use prefrontal_core::ask::store::AskStore;
use prefrontal_core::manager::store::ManagerTaskStore;
use serde_json::{json, Value};

use super::{is_terminal_state_token, memory_report, ManagerRuntime};
use crate::clock::now_ms;
use crate::diagnostics_findings::{self, IdleChecks, Inputs};
use crate::op_error::ManagerOpError;

const WRITES_CENSUS: &str = "diagnostics.writes_census";

/// The operations that report on this process itself.
pub(super) fn handles(method: &str) -> bool {
    matches!(
        method,
        WRITES_CENSUS | diagnostics_findings::OP | memory_report::OP
    )
}

impl ManagerRuntime {
    pub(super) async fn diagnostics_op(
        self: &Arc<Self>,
        method: &str,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        match method {
            WRITES_CENSUS => {
                crate::diagnostics_writes::writes_census(Arc::clone(&self.store), params).await
            }
            // A request reaches the report only after its route was checked, and
            // this dispatch has none.
            memory_report::OP => Err(memory_report::refused()),
            _ => self.diagnostics_findings_op(params).await,
        }
    }

    /// Serve `diagnostics.findings` for an already-admitted caller.
    ///
    /// Use the runtime's own views so the idle rule matches the liveness passes.
    /// The process health probe adds bus and lock details to the domain report.
    pub(super) async fn diagnostics_findings_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let now = now_ms();
        diagnostics_findings::window_ms(&params).map_err(|message| ManagerOpError {
            code: diagnostics_findings::INVALID_WINDOW,
            message,
        })?;
        // Serialize cursor movement, including concurrent flow and interactive reads.
        let scan = crate::tool_result_diagnostics::SCAN_LOCK.lock().await;
        if let Err(error) = self.diagnostics_scan_runner_heads(now).await {
            tracing::warn!(%error, "tool-result diagnostics runner bindings unavailable");
        }
        let runtime = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let _scan = scan;
            runtime.diagnostics_findings_reply(params, now)
        })
        .await
        .map_err(|error| ManagerOpError::executor(error.to_string()))?
    }

    fn diagnostics_findings_reply(&self, params: Value, now: i64) -> Result<Value, ManagerOpError> {
        let report = self.domain_health();
        let candidacy = self
            .work
            .candidacy
            .lock()
            .expect("candidacy poisoned")
            .clone();
        let mut standing = self.work.unshipped_settled_work.findings();
        let settings = &self.core_ctx.core_config;
        standing.extend(diagnostics_findings::refused_user_settings(settings, now));
        standing.extend(diagnostics_findings::refused_project_settings(
            settings, now,
        ));
        let mut reply = diagnostics_findings::reply(
            Inputs {
                store: &self.store,
                activity: &self.core_ctx.session_activity,
                report: &report,
                now,
                candidacy: &candidacy,
                unshipped_settled_work: &standing,
            },
            params,
            &IdleChecks {
                // Treat a failed ask read as waiting so a store hiccup does not
                // report a Mason as abandoned.
                awaiting: &|session: &str| match self.store.get_task_by_session(session) {
                    Ok(Some(task)) => {
                        !is_terminal_state_token(
                            task.task_state.as_deref().unwrap_or(&task.status_snapshot),
                        ) && (self
                            .store
                            .task_has_held_worker_ask(&task.background_task_id)
                            .unwrap_or(true)
                            || matches!(
                                AskStore::get_active_for_task(
                                    self.store.as_ref(),
                                    &task.background_task_id
                                ),
                                Ok(Some(_)) | Err(_)
                            ))
                    }
                    Ok(None) => false,
                    Err(_) => true,
                },
                paused: &|session: &str| self.work.worker_session_is_paused(session),
            },
        )
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.message,
        })?;
        let holds = self
            .store
            .inbox_head_catalog_holds()
            .map_err(ManagerOpError::store)?;
        let mut reported = std::collections::BTreeSet::new();
        for hold in holds {
            use prefrontal_core_store::inbox::head_catalog::HeadCatalogState;
            let readable = hold.snapshot_supported()
                && (hold.policy.state == HeadCatalogState::Unverified
                    || crate::inbox::runner_head::head_catalog_snapshot(&hold).is_some());
            if readable || !reported.insert(hold.scope.agent_id.clone()) {
                continue;
            }
            reply["findings"]
                .as_array_mut()
                .expect("findings array")
                .push(json!({
                    "check": "head_catalog_snapshot_unreadable",
                    "key": format!("head_catalog_snapshot_unreadable:{}", hold.scope.agent_id),
                    "severity": "warning",
                    "count": 1,
                    "first_seen_ms": hold.created_at_ms,
                    "last_seen_ms": now,
                    "summary": "An agent's messages have waited since the model list was withdrawn, and this Prefrontal build can't read the saved reason. They stay queued and don't start again by themselves.",
                    "hint": "No message is lost. This happens when a newer build wrote the record and an older one runs now: put the newer build back. If no newer build ran here, report the hold_id to Prefrontal's owner.",
                    "samples": [{"agent_id": hold.scope.agent_id, "hold_id": hold.policy.hold_id,
                        "age_ms": now.saturating_sub(hold.created_at_ms)}],
                }));
        }
        reply["findings"]
            .as_array_mut()
            .expect("findings array")
            .extend(self.module_permission_findings(now));
        diagnostics_findings::attach_tool_call_latency(&mut reply, &self.request_liveness);
        diagnostics_findings::fit_reply(&mut reply, diagnostics_findings::REPLY_BUDGET_BYTES);
        Ok(reply)
    }
}
