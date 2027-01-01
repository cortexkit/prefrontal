use super::*;
use crate::runner_head_refresh::{
    declares_tool_versions, head_lock, refetch_provider, schema_change, tool_refetch as fleet,
    RefetchClaim, RefreshAction, RefreshOutcome,
};
use cortexkit_role_llm_runner::{capabilities::TOOL_VERSIONS, live::ToolChanged};
use futures_util::{stream, StreamExt};
use prefrontal_core::manager::{substrate::WorkerPlacement, ManagerTaskStore};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use std::{collections::BTreeMap, time::Instant};

enum RefetchPass {
    Skipped(fleet::Skip),
    Refreshed(RefreshOutcome),
}

enum Target {
    Head(RunnerHeadBinding),
    Worker {
        task_id: String,
        session: String,
        placement: WorkerPlacement,
    },
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RefetchAllRequest {
    provider: String,
}

fn claim_refetch(binding: &RunnerHeadBinding, provider: &str) -> Option<RefetchClaim> {
    // Both triggers claim before waiting on the head lock so a duplicate cannot queue another send.
    RefetchClaim::acquire(
        &binding.runner_module,
        &binding.harness,
        &binding.native_session,
        provider,
    )
}

impl ManagerRuntime {
    pub(super) async fn cue_head_tool_refetch(
        &self,
        agent_id: &str,
        provider: &str,
    ) -> Result<RefreshOutcome, ErrorBody> {
        let binding = self.adopted_refetch_binding(agent_id)?.ok_or_else(|| {
            refuse(
                "runner_head_not_adopted",
                format!("{agent_id} has no adopted runner session, so there is nothing to refetch. Start it, then retry."),
            )
        })?;
        let claim = claim_refetch(&binding, provider).ok_or_else(|| {
            refuse(
                "runner_head_refetch_in_flight",
                "A refetch of this provider's tools is already in progress for this head. Retry after it ends.",
            )
        })?;
        match self.refetch_head_tools(&binding, provider, claim, false).await? {
            RefetchPass::Skipped(fleet::Skip::BindingChanged) => Err(refuse(
                "runner_head_scope_mismatch",
                "This head's runner session changed while the refetch waited, so nothing was sent. Retry to refetch on the current session.",
            )),
            RefetchPass::Skipped(fleet::Skip::Parked) => Err(refuse(
                "runner_head_scope_parked",
                "This head's session scope is parked, so nothing was sent. Retry once its scope is live again.",
            )),
            RefetchPass::Skipped(fleet::Skip::Unsupported) => Err(refuse(
                "runner_head_tool_versions_unadvertised",
                "This head's runner doesn't support tool versions, so it can't refetch one provider's tools. Send a refresh without refetch instead.",
            )),
            RefetchPass::Refreshed(outcome) => Ok(outcome),
            RefetchPass::Skipped(skip) => Err(refuse(skip.code(), "The refetch was skipped for this head, and nothing was sent. The code says why.")),
        }
    }

    pub(super) fn schedule_head_tool_refetch(
        self: &Arc<Self>,
        observed: &RunnerHeadBinding,
        change: &ToolChanged,
    ) {
        let Some(claim) = claim_refetch(observed, &change.provider) else {
            return;
        };
        let (runtime, observed, change) = (Arc::clone(self), observed.clone(), change.clone());
        tokio::spawn(async move {
            let _claim = claim;
            if let Err(error) = runtime.refresh_after_tool_change(&observed, &change).await {
                if !scope_parking::is_scope_fetch_refusal(&error) {
                    tracing::warn!(agent_id = %observed.agent_id, session = %observed.native_session,
                        provider = %change.provider, tool = %change.tool, code = %error.code,
                        "head tool refetch after a tool change did not complete; the head keeps the old tool definitions until its next plan refresh");
                }
            }
        });
    }

    async fn refresh_after_tool_change(
        &self,
        observed: &RunnerHeadBinding,
        change: &ToolChanged,
    ) -> Result<bool, ErrorBody> {
        use schema_change::Prepared;
        let agent_id = &observed.agent_id;
        let marked = {
            let _lock = head_lock(agent_id).await;
            let mut prepared = schema_change::prepare(&self.store, observed, change)?;
            if let Prepared::SettleFirst(binding) = prepared {
                self.check_binding_residence(&binding)?;
                let (mut port, _) = self
                    .runner_head_port(
                        agent_id,
                        &binding.harness,
                        &binding.native_session,
                        Path::new(&binding.project_root),
                        &binding.runner_module,
                    )
                    .await?;
                port.describe().await?;
                crate::runner_head_refresh::reconcile_status_only(
                    &self.store,
                    &binding,
                    &port,
                    crate::clock::now_ms(),
                )
                .await?;
                prepared = schema_change::prepare(&self.store, observed, change)?;
            }
            let Prepared::Compose(marked) = prepared else {
                return Ok(false);
            };
            marked
        };

        let outcome = self.preflight_tool_change(&marked, change).await;
        if !matches!(&outcome, Ok(true)) {
            let _lock = head_lock(agent_id).await;
            schema_change::delay_failed_preflight(&self.store, &marked, crate::clock::now_ms())?;
        }
        outcome
    }

    async fn preflight_tool_change(
        &self,
        marked: &schema_change::Marked,
        change: &ToolChanged,
    ) -> Result<bool, ErrorBody> {
        // Catalog preflights can take the launch deadline. Do not block deliveries on them.
        let binding = &marked.binding;
        let agent_id = &binding.agent_id;
        self.check_binding_residence(binding)?;
        let request = AdoptRequest {
            agent_id: agent_id.clone(),
            runner_module: binding.runner_module.clone(),
            project_root: binding.project_root.clone(),
            model: crate::runner_head::binding_model(binding)?,
        };
        let target = self.runner_head_plan_target(&request).await?;
        if target.native_session != binding.native_session
            || !declares_group(&target.describe, TOOL_VERSIONS)
        {
            return Ok(false);
        }
        let probe = self
            .store
            .runner_head_is_probe(agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        crate::fetch_plan::production::with_head_refresh_routes(
            self.connection_file(),
            &target.head_scope,
            prefrontal_base::heap_future::heap_future(|| async {
                let plan = self
                    .compose_refresh(
                        &request,
                        &target,
                        !binding.plan["compaction_item"].is_null(),
                        probe,
                    )
                    .await?;
                let _lock = head_lock(agent_id).await;
                schema_change::apply_composed(
                    &self.store,
                    marked,
                    change,
                    target.port.as_ref(),
                    &plan,
                )
                .await
            }),
        )
        .await
    }

    fn adopted_refetch_binding(
        &self,
        agent_id: &str,
    ) -> Result<Option<RunnerHeadBinding>, ErrorBody> {
        self.store
            .runner_head_binding(agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))
            .map(|binding| binding.filter(|binding| binding.adopted_at_ms.is_some()))
    }

    async fn refetch_head_tools(
        &self,
        observed: &RunnerHeadBinding,
        provider: &str,
        claim: RefetchClaim,
        bulk: bool,
    ) -> Result<RefetchPass, ErrorBody> {
        let _lock = head_lock(&observed.agent_id).await;
        let Some(binding) = self
            .adopted_refetch_binding(&observed.agent_id)?
            .filter(|binding| {
                binding.runner_module == observed.runner_module
                    && binding.harness == observed.harness
                    && binding.native_session == observed.native_session
                    && (!bulk
                        || binding.adopted_at_ms == observed.adopted_at_ms
                            && binding.project_root == observed.project_root)
            })
        else {
            return Ok(RefetchPass::Skipped(fleet::Skip::BindingChanged));
        };
        if scope_parking::parked(&self.store, &binding.agent_id)? {
            return Ok(RefetchPass::Skipped(fleet::Skip::Parked));
        }
        let item = if bulk {
            let Some(item) = fleet::plan_item(&binding.plan, provider) else {
                return Ok(RefetchPass::Skipped(fleet::Skip::ProviderNotInPlan));
            };
            if !self.fleet_head_still_live(&binding)? {
                return Ok(RefetchPass::Skipped(fleet::Skip::BindingChanged));
            }
            Some(item)
        } else {
            self.check_binding_residence(&binding)?;
            None
        };
        let root = Path::new(&binding.project_root);
        let (mut port, scope) = self
            .runner_head_port(
                &binding.agent_id,
                &binding.harness,
                &binding.native_session,
                root,
                &binding.runner_module,
            )
            .await?;
        port.describe().await?;
        if !declares_tool_versions(&port) {
            return Ok(RefetchPass::Skipped(fleet::Skip::Unsupported));
        }
        let digest = if let Some(item) = item {
            let digest =
                fleet::scoped_catalog_digest(self.connection_file(), scope, root, provider, item)
                    .await?;
            if !self.fleet_head_still_live(&binding)?
                || self.adopted_refetch_binding(&binding.agent_id)?.as_ref() != Some(&binding)
            {
                return Ok(RefetchPass::Skipped(fleet::Skip::BindingChanged));
            }
            if self
                .work
                .fleet_refetch_catalogs
                .already_refreshed(&claim, &digest)
            {
                return Ok(RefetchPass::Skipped(fleet::Skip::AlreadyRefreshed));
            }
            Some(digest)
        } else {
            None
        };
        let outcome = refetch_provider(
            &self.store,
            &binding,
            &port,
            provider,
            crate::clock::now_ms(),
        )
        .await?;
        if let (Some(digest), Some(outcome)) = (digest, &outcome) {
            if outcome.action == RefreshAction::Sent {
                self.work.fleet_refetch_catalogs.record(&claim, digest);
            }
        }
        Ok(outcome.map_or(
            RefetchPass::Skipped(fleet::Skip::Unsupported),
            RefetchPass::Refreshed,
        ))
    }

    fn fleet_head_still_live(&self, binding: &RunnerHeadBinding) -> Result<bool, ErrorBody> {
        use prefrontal_core_store::agent_registry::ResidenceState;
        let agent = self
            .store
            .get_agent_row(&binding.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        Ok(agent.is_some_and(|agent| {
            agent.terminal.is_none()
                && agent.residence.is_some_and(|residence| {
                    residence.state == ResidenceState::Live
                        && movable_session(&binding.agent_id, &residence).is_ok_and(
                            |(harness, session)| {
                                harness == binding.harness && session == binding.native_session
                            },
                        )
                })
        }))
    }

    /// Cue the adopted heads and running manager-task workers. This does not
    /// refresh Athena consult or spec campaign attempt sessions. Let those
    /// attempts finish before the provider's planned tool upgrade.
    pub async fn runner_head_refetch_all(&self, params: Value) -> Result<Value, ErrorBody> {
        let start = Instant::now();
        let RefetchAllRequest { provider } = serde_json::from_value(params).map_err(|error| {
            refuse(
                "invalid_params",
                format!("Send exactly {{\"provider\": \"<module id>\"}}: {error}"),
            )
        })?;
        if provider.trim().is_empty() || provider.chars().any(char::is_whitespace) {
            return Err(refuse(
                "invalid_params",
                "provider must be one module id, with no spaces.",
            ));
        }
        let heads = self.store.live_runner_head_bindings().map_err(|error| {
            refuse(
                "runner_head_store",
                format!("The live heads couldn't be read, so nothing was refreshed: {error}"),
            )
        })?;
        let workers = self.store.list_non_terminal_tasks().map_err(|error| {
            refuse(
                "store_error",
                format!("The running workers couldn't be read, so nothing was refreshed: {error}"),
            )
        })?;
        let targets = heads
            .into_iter()
            .map(Target::Head)
            .chain(workers.into_iter().filter_map(|task| {
                if task.task_state.as_deref() != Some("running")
                    || !crate::work_run_state::runs_on_llm_runner(&task)
                {
                    return None;
                }
                let placement = task.worker_placement();
                let session = task.session_id.filter(|session| !session.is_empty())?;
                Some(Target::Worker {
                    task_id: task.background_task_id,
                    session,
                    placement,
                })
            }));
        let provider = provider.as_str();
        let mut results =
            stream::iter(targets.map(|target| self.refetch_fleet_target(target, provider)))
                .buffer_unordered(fleet::FLEET_LIMIT);
        let mut refreshed = 0;
        let mut skipped = BTreeMap::<_, usize>::new();
        let mut failed = BTreeMap::<_, usize>::new();
        while let Some(outcome) = results.next().await {
            match outcome {
                Ok(fleet::Pass::Refreshed) => refreshed += 1,
                Ok(fleet::Pass::Skipped(reason)) => *skipped.entry(reason.code()).or_default() += 1,
                Err(error) => *failed.entry(error.code).or_default() += 1,
            }
        }
        Ok(json!({
            "provider": provider,
            "refreshed": refreshed,
            "skipped": skipped.values().sum::<usize>(),
            "skipped_by_reason": skipped,
            "failed": failed.values().sum::<usize>(),
            "failed_by_code": failed,
            "elapsed_ms": start.elapsed().as_millis(),
            "message": "Covers live heads and running workers. Athena and spec campaign seats aren't covered: let them finish. The record of what was refreshed lasts only while this process runs and doesn't see launches or other refreshes, so run this once per tool window."
        }))
    }

    async fn refetch_fleet_target(
        &self,
        target: Target,
        provider: &str,
    ) -> Result<fleet::Pass, ErrorBody> {
        match target {
            Target::Head(binding) => {
                let Some(claim) = claim_refetch(&binding, provider) else {
                    return Ok(fleet::Pass::Skipped(fleet::Skip::InFlight));
                };
                let _slot = fleet::FLEET_SLOTS
                    .acquire()
                    .await
                    .expect("fleet semaphore is never closed");
                match self
                    .refetch_head_tools(&binding, provider, claim, true)
                    .await?
                {
                    RefetchPass::Skipped(skip) => Ok(fleet::Pass::Skipped(skip)),
                    RefetchPass::Refreshed(outcome) if outcome.action == RefreshAction::Sent => {
                        Ok(fleet::Pass::Refreshed)
                    }
                    RefetchPass::Refreshed(_) => Err(refuse(
                        "runner_head_refetch_not_sent",
                        "The refresh reached this head but sent no refetch. Retry for this head.",
                    )),
                }
            }
            Target::Worker {
                task_id,
                session,
                placement,
            } => {
                self.work
                    .refetch_worker_for_fleet(&task_id, &session, &placement, provider)
                    .await
            }
        }
    }
}
