use std::sync::Arc;

use serde_json::{json, Value};

use super::{memory_report, ManagerRuntime};
use crate::clock::now_ms;
use crate::diagnostics_findings::{self, Inputs};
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
        let scan_unread = self
            .diagnostics_scan_runner_heads(now)
            .await
            .err()
            .is_some_and(|error| {
                tracing::warn!(%error, "tool-result diagnostics runner bindings unavailable");
                true
            });
        let runtime = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let _scan = scan;
            runtime.diagnostics_findings_reply(params, now, scan_unread)
        })
        .await
        .map_err(|error| ManagerOpError::executor(error.to_string()))?
    }

    fn diagnostics_findings_reply(
        &self,
        params: Value,
        now: i64,
        scan_unread: bool,
    ) -> Result<Value, ManagerOpError> {
        let report = self.domain_health();
        let mut standing = self.work.unshipped_settled_work.findings();
        let settings = &self.core_ctx.core_config;
        standing.extend(diagnostics_findings::refused_user_settings(settings, now));
        standing.extend(diagnostics_findings::refused_project_settings(
            settings, now,
        ));
        let mut reply = diagnostics_findings::collect_reply(
            Inputs {
                store: &self.store,
                activity: &self.core_ctx.session_activity,
                report: &report,
                now,
                unshipped_settled_work: &standing,
            },
            params,
        )
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.message,
        })?;
        if scan_unread {
            diagnostics_findings::note_unread(&mut reply, "tool_result_json_dump");
        }
        let holds = self.store.inbox_head_catalog_holds().unwrap_or_else(|_| {
            diagnostics_findings::note_unread(&mut reply, "head_catalog_snapshot_unreadable");
            Vec::new()
        });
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
        diagnostics_findings::finish_reply(&mut reply, diagnostics_findings::REPLY_BUDGET_BYTES);
        Ok(reply)
    }
}
