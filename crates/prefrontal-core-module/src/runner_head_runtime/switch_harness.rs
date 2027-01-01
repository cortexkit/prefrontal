use super::*;
use crate::runner_head::{self, StartFailure};
use prefrontal_core_store::agent_registry::AgentRegistryError;
use prefrontal_core_store::runner_head::switch_harness::{
    switched_address, HarnessSwitch, PlanPin, SwitchHistory, SwitchPhase,
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::AlfonsoCoreStore;

mod app_start;
#[cfg(test)]
mod tests;

const RUNNER: &str = "thalamus-harness";
const MEMORY_LEFT_BEHIND: &str = "runner_head_switch_memory_left_behind";

#[async_trait]
trait SwitchRunner: Sync {
    async fn compose(
        &self,
        binding: &mut RunnerHeadBinding,
    ) -> Result<Option<prefrontal_core_store::runner_head_typed::RouteProjection>, ErrorBody>;
    async fn host_start(&self, binding: &RunnerHeadBinding) -> Result<Value, StartFailure>;
    async fn adopt(&self, binding: &RunnerHeadBinding) -> Result<(), ErrorBody>;
    async fn register(&self, binding: &RunnerHeadBinding) -> Result<(), ErrorBody>;
    async fn end_binding(&self, source: &RunnerHeadBinding, epoch: i64) -> Result<(), ErrorBody>;
}

/// Thalamus's part of the app switch's start, called by its driver once the
/// switch is past the point of no return. Recovery can finish an old copy here
/// without deleting the source. A sealed switch closes the source separately.
async fn commit(
    store: &AlfonsoCoreStore,
    runner: &dyn SwitchRunner,
    id: &str,
    session: &str,
) -> Result<Value, ErrorBody> {
    if session.trim().is_empty() || session.trim() != session {
        return Err(invalid_request());
    }
    let first = load(store, id)?;
    let _guard = crate::runner_head_refresh::head_lock(&first.source.agent_id).await;
    let mut switch = load(store, id)?;
    if switch
        .destination
        .as_ref()
        .is_some_and(|b| b.native_session != session)
    {
        return Err(refuse("runner_head_switch_session_changed", "This switch is already tied to a different destination session. Commit with that session, or abort."));
    }
    match switch.phase {
        SwitchPhase::Committed => return Ok(json!({})),
        SwitchPhase::Aborted => return Err(aborted()),
        SwitchPhase::Open => {}
    }
    if !switch
        .app
        .as_ref()
        .is_some_and(|app| app.point_of_no_return_at_ms.is_some())
    {
        return Err(switch_changed());
    }
    let without_list = switch.imported_without_list();
    let mut destination = switch.destination.unwrap_or_else(|| RunnerHeadBinding {
        agent_id: switch.source.agent_id.clone(),
        runner_module: RUNNER.into(),
        harness: switch.target_harness,
        native_session: session.into(),
        project_root: switch.source.project_root.clone(),
        model: switch.target_model,
        plan: Value::Null,
        plan_identity: String::new(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    });
    let harness =
        prefrontal_core_store::agent_registry::ResidenceHarness::parse(&destination.harness)
            .ok_or_else(invalid_request)?;
    // Check the address in the form the adoption writes. Pi's has more members.
    prefrontal_core_store::agent_registry::validate_residence_address(
        harness,
        &switched_address(json!({}), &destination).to_string(),
    )
    .map_err(|_| {
        refuse(
            "invalid_params",
            format!(
                "session_id isn't a {} session name this head can live in; an OpenCode 2 session starts with ses_.",
                destination.harness
            ),
        )
    })?;
    if destination.adopted_at_ms.is_none() {
        changed(store.stage_runner_head_switch(id, &destination, now()))?;
        // A stale plan is composed again once for each commit.
        let mut composed_again = false;
        let host_start = loop {
            if let Some(reply) = switch.host_start_reply.take() {
                break reply;
            }
            if destination.plan_identity.is_empty() {
                let routes = match runner.compose(&mut destination).await {
                    Ok(routes)
                        if !destination.plan_identity.is_empty()
                            && (destination.harness != "antigravity"
                                || destination.plan["compaction_item"]["preset"] == "head"
                                || without_list) =>
                    {
                        routes
                    }
                    failure => {
                        // Retries reuse the pinned plan. Antigravity requires the
                        // head compaction preset to resume a translated chat, but a
                        // chat that came without a move list never had one.
                        let reason = match failure {
                            Err(error) => error.code,
                            Ok(_) if destination.plan_identity.is_empty() => {
                                "empty_plan_identity".into()
                            }
                            Ok(_) => "missing_head_compaction".into(),
                        };
                        tracing::warn!(switch_id = id, harness = %destination.harness, %reason, "destination plan not pinned");
                        return Err(refuse("runner_head_switch_plan_failed", format!("Could not prepare the destination plan ({reason}). The new host has not started.")));
                    }
                };
                match store
                    .pin_runner_head_switch_route_plan(id, &destination, routes)
                    .map_err(store_error)?
                {
                    PlanPin::Pinned => {}
                    PlanPin::SwitchChanged => return Err(switch_changed()),
                    // The driver tells the person.
                    PlanPin::MemoryLeftBehind => {
                        return Err(refuse(
                            MEMORY_LEFT_BEHIND,
                            "The new plan names a compaction provider, but the chat was imported without a move list.",
                        ))
                    }
                }
            }
            if !store
                .authorize_runner_head_switch_start(id)
                .map_err(store_error)?
            {
                return Err(switch_changed());
            }
            match runner.host_start(&destination).await {
                Ok(reply) => {
                    changed(store.record_runner_head_switch_host_start(id, &reply, now()))?;
                    break reply;
                }
                Err(failure) => {
                    if failure.host_start_refused && runner_head::plan_stale(&failure.error) {
                        // The runner wrote nothing, and it would refuse this
                        // plan every time. Let the next try start with a new one.
                        changed(store.unpin_runner_head_switch_plan(id, now()))?;
                        destination.plan = Value::Null;
                        destination.plan_identity.clear();
                        if !composed_again {
                            composed_again = true;
                            continue;
                        }
                    }
                    return Err(failure.error);
                }
            }
        };
        runner_head::check_applied(
            runner_head::OP_HOST_START,
            &host_start,
            &destination.plan_identity,
        )
        .map_err(|_| {
            refuse(
                "runner_head_switch_host_plan_mismatch",
                "The runner didn't confirm that it applied the expected plan. Commit again.",
            )
        })?;
        runner.adopt(&destination).await?;
        if !store
            .adopt_runner_head_switch(id, now())
            .map_err(store_error)?
            .map_err(residence_refused)?
        {
            return Err(switch_changed());
        }
        destination = load(store, id)?.destination.ok_or_else(switch_changed)?;
    }
    runner.register(&destination).await?;
    runner
        .end_binding(&switch.source, switch.source_epoch)
        .await?;
    if switch.history == SwitchHistory::Sealed {
        // The driver still closes the old session for good, and then finishes.
        return Ok(json!({}));
    }
    changed(store.finish_runner_head_switch(id, now()))?;
    Ok(json!({}))
}

fn now() -> i64 {
    crate::clock::now_ms()
}

fn load(store: &AlfonsoCoreStore, id: &str) -> Result<HarnessSwitch, ErrorBody> {
    store
        .runner_head_switch(id)
        .map_err(store_error)?
        .ok_or_else(|| {
            refuse(
                "runner_head_switch_unknown",
                "No harness switch has this id.",
            )
        })
}

fn changed(result: Result<bool, prefrontal_core_store::CoreStoreError>) -> Result<(), ErrorBody> {
    if result.map_err(store_error)? {
        Ok(())
    } else {
        Err(switch_changed())
    }
}

fn invalid_request() -> ErrorBody {
    refuse("invalid_params", "Expected action prepare {agent_id, harness, model}, commit {switch_id, session_id} or abort {switch_id}; harness is opencode2 or claude-code.")
}

fn switch_changed() -> ErrorBody {
    refuse(
        "runner_head_switch_changed",
        "The switch or the agent's residence changed while commit ran. Commit again.",
    )
}

fn residence_refused(error: AgentRegistryError) -> ErrorBody {
    refuse(
        "runner_head_switch_residence_refused",
        format!("The new chat is ready, but this Fonso couldn't be moved to it: {error}."),
    )
    .with_detail(json!({"reason": error.code()}))
}

fn store_error<T>(_: T) -> ErrorBody {
    refuse(
        "runner_head_switch_store",
        "Couldn't read or write this switch's local state. Try again.",
    )
}

fn host_start_not_sent<T>(_: T) -> StartFailure {
    refuse(
        "runner_head_not_sent",
        "The runner or the head's plan wasn't available, so no host start was sent. Commit again.",
    )
    .into()
}

fn aborted() -> ErrorBody {
    refuse(
        "runner_head_switch_aborted",
        "This switch was aborted. Prepare a new one.",
    )
}

#[async_trait]
impl SwitchRunner for ManagerRuntime {
    async fn compose(
        &self,
        binding: &mut RunnerHeadBinding,
    ) -> Result<Option<prefrontal_core_store::runner_head_typed::RouteProjection>, ErrorBody> {
        let composed = self
            .compose_moving_head(binding, true)
            .await
            .map_err(|error| {
                tracing::warn!(?error, agent_id = %binding.agent_id, "harness switch destination plan could not be composed");
                store_error(error)
            })?;
        binding.plan = composed.plan;
        binding.plan_identity = composed.identity;
        Ok(composed.route_projection)
    }

    async fn host_start(&self, binding: &RunnerHeadBinding) -> Result<Value, StartFailure> {
        let (port, _, _) = self
            .move_runner_port(binding, true)
            .await
            .map_err(host_start_not_sent)?;
        let model = runner_head::binding_model(binding).map_err(host_start_not_sent)?;
        RunnerHeadStartBackend::sync_binding(self)
            .await
            .map_err(host_start_not_sent)?;
        port.host_start(runner_head::host_start_request(
            &binding.plan,
            &binding.plan_identity,
            &model,
        ))
        .await
    }

    async fn adopt(&self, binding: &RunnerHeadBinding) -> Result<(), ErrorBody> {
        let (port, _, describe) = self
            .move_runner_port(binding, true)
            .await
            .map_err(store_error)?;
        runner_head::adopt_started(
            &port,
            &describe,
            &binding.plan,
            &binding.plan_identity,
            false,
        )
        .await?;
        self.hold_staged_chat(binding, &port).await;
        Ok(())
    }

    async fn register(&self, binding: &RunnerHeadBinding) -> Result<(), ErrorBody> {
        use crate::entorhinal_sessions::{register_switched_head_and_record, Registration};
        register_switched_head_and_record(
            &self.store,
            &self.session_service(),
            &Registration::runner_head(binding),
        )
        .await
    }

    async fn end_binding(&self, source: &RunnerHeadBinding, epoch: i64) -> Result<(), ErrorBody> {
        use crate::entorhinal_sessions::{end_session, EndOutcome, EndSession};
        use prefrontal_core_store::entorhinal_head_registration::HeadSessionEnd;
        use prefrontal_core_store::entorhinal_session_sync::EntorhinalSyncOutcome;
        let outcome = end_session(
            &self.session_service(),
            &EndSession {
                harness: source.harness.clone(),
                session: source.native_session.clone(),
                runner: Some(source.runner_module.clone()),
            },
        )
        .await?;
        let outcome = match outcome {
            EndOutcome::Ended { ended_at_ms } => EntorhinalSyncOutcome::Ended { ended_at_ms },
            EndOutcome::NotFound => EntorhinalSyncOutcome::NotFound,
            EndOutcome::RunnerMismatch { .. } => {
                return Err(refuse("runner_head_switch_end_failed", "Entorhinal names a different runner for the old session, so its binding wasn't ended. Check the agent's sessions, then commit again."));
            }
        };
        self.store
            .record_entorhinal_head_end(
                &HeadSessionEnd {
                    agent_id: source.agent_id.clone(),
                    residence_epoch: epoch,
                    harness: source.harness.clone(),
                    native_session: source.native_session.clone(),
                    runner: Some(source.runner_module.clone()),
                    attempts: 0,
                },
                now(),
                Some(&outcome),
                None,
            )
            .map_err(store_error)
    }
}
