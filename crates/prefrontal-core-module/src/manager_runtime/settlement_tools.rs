use super::*;
use prefrontal_core_store::{CorrectionError, RescoreRefusal};

/// The reply code and text for a score correction that recorded nothing.
fn rescore_error(error: CorrectionError<RescoreRefusal>) -> ManagerOpError {
    let refusal = match error {
        CorrectionError::Refused(refusal) => refusal,
        fault @ CorrectionError::Fault(_) => return ManagerOpError::store(fault),
    };
    // Keep the `work-graph store:` prefixes: this text is what agents and apps read.
    let message = match &refusal {
        RescoreRefusal::Incomplete => format!("work-graph store: {refusal}"),
        RescoreRefusal::UnknownItem => {
            "work-graph store: prefrontal store: storage backend: Query returned no rows".into()
        }
        _ => format!(
            "work-graph store: prefrontal store: storage backend: Invalid parameter name: {refusal}"
        ),
    };
    ManagerOpError {
        code: match refusal {
            RescoreRefusal::NotOwner => "permission_denied",
            _ => "rescore_refused",
        },
        message,
    }
}

impl ManagerRuntime {
    /// Explicitly FINALIZE a terminal task (the primary declares no further continuation): the
    /// `background_finalize(accept)` path. For a worktree task, REQUIRES the commits to be
    /// integrated into the parent HEAD (or no changes) and the worktree clean: else returns a
    /// typed code directing the caller to `reject`. On success, stamp `finalized_at` to refuse future prompts,
    /// schedule the heavy worktree+branch removal in the background (the caller is not blocked on
    /// rm -rf of GBs), and record the evaluation. Mirrors TS `finalizeTask`.
    pub async fn work_settle_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.work_settle_as(params, None).await
    }

    pub(super) async fn work_settle_as(
        &self,
        params: Value,
        scorer_agent_id: Option<String>,
    ) -> Result<Value, ManagerOpError> {
        let id = opt_str(&params, "id")
            .or_else(|| opt_str(&params, "work_id"))
            .unwrap_or_default();
        let mut timing = crate::task_lifecycle::settlement_timing::SettlementTiming::new(&id);
        let writer_wait = timing.writer_wait.clone();
        let result = writer_wait
            .scope(self.work_settle_timed_op(params, scorer_agent_id, &mut timing))
            .await;
        timing.complete(match &result {
            Ok(value) if value["ok"] == false => "refused",
            Ok(_) => "success",
            Err(_) => "error",
        });
        result
    }

    async fn work_settle_timed_op(
        &self,
        params: Value,
        scorer_agent_id: Option<String>,
        timing: &mut crate::task_lifecycle::settlement_timing::SettlementTiming,
    ) -> Result<Value, ManagerOpError> {
        let result = self
            .work
            .task_lifecycle_work_settle_op(
                self.work_context().ports,
                params,
                scorer_agent_id,
                timing,
            )
            .await
            .map_err(|error| error.work_refusal("settle"))?;

        Ok(result)
    }

    pub(super) async fn work_rescore_op(
        &self,
        params: Value,
        scorer_agent_id: Option<String>,
    ) -> Result<Value, ManagerOpError> {
        let item_id = string_param(&params, &["id", "workId", "work_id"])?;
        let idempotency_key = string_param(&params, &["idempotencyKey", "idempotency_key"])?;
        let notes = string_param(&params, &["notes"])?;
        let caller_session_id = string_param(&params, &["callerSessionID", "callerSession"])?;
        let score = params
            .get("score")
            .and_then(Value::as_i64)
            .filter(|score| (0..=100).contains(score))
            .ok_or_else(|| ManagerOpError::invalid("score must be an integer in 0..=100"))?;
        let correction = self
            .store
            .rescore_work_item(&RescoreWorkItemInput {
                scorer_agent_id,
                item_id,
                idempotency_key,
                score,
                notes,
                caller_session_id,
            })
            .map_err(rescore_error)?;
        serde_json::to_value(correction).map_err(ManagerOpError::store)
    }

    /// Discard a terminal task the owner does not want to keep. This removes its
    /// checkout and branch, including unmerged commits, and prevents new prompts.
    /// The evaluation and result snapshot remain available.
    pub async fn discard_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.discard_as(params, None).await
    }

    pub(super) async fn discard_as(
        &self,
        params: Value,
        scorer_agent_id: Option<String>,
    ) -> Result<Value, ManagerOpError> {
        self.work
            .task_lifecycle_discard_as(self.work_context().ports, params, scorer_agent_id)
            .await
    }

    pub async fn work_restamp_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.work
            .task_lifecycle_work_restamp_op(self.work_context().ports, params)
            .await
            .map_err(|failure| {
                if failure.advise_review {
                    failure.error.work_refusal("restamp")
                } else {
                    failure.error
                }
            })
    }

    pub(super) async fn work_integrate_op_scoped(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        if !crate::call_keepalive::is_tool_work() {
            return self
                .campaign
                .work_integrate_op(self.campaign_ports(), params);
        }
        let runtime = Arc::clone(self);
        crate::call_keepalive::blocking::run_until_cancel(
            crate::call_keepalive::work_sender(),
            move || {
                runtime
                    .campaign
                    .work_integrate_op(runtime.campaign_ports(), params)
            },
        )
        .await
        .map_err(ManagerOpError::store)?
    }
}

impl ManagerRuntime {
    pub async fn tool_work_show(
        self: &Arc<Self>,
        show_params: Value,
        render_params: Value,
    ) -> Result<(Value, Value, Option<Value>), ManagerOpError> {
        heap_future(|| {
            self.work
                .task_lifecycle_tool_show(self.owned_work_ports(), show_params, render_params)
        })
        .await
    }
}
