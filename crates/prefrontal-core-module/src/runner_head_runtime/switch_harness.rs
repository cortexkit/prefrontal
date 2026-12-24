use super::*;
use crate::runner_head::{self, ModelRef, StartFailure};
use prefrontal_core_store::agent_registry::AgentRegistryError;
use prefrontal_core_store::runner_head::switch_harness::{
    switched_address, HarnessSwitch, PlanPin, StartSwitch, SwitchHistory, SwitchOrigin, SwitchPhase,
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;

mod app_start;
#[cfg(test)]
mod tests;

const RUNNER: &str = "thalamus-harness";
const ABORT_OP: &str = "harness_move.abort";
const MEMORY_LEFT_BEHIND: &str = "runner_head_switch_memory_left_behind";
/// How long prepare waits for a delivery already mid-send to the old session.
const PREPARE_DRAIN_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Prepare {
        agent_id: String,
        harness: String,
        model: ModelRef,
    },
    Commit {
        switch_id: String,
        session_id: String,
    },
    Abort {
        switch_id: String,
    },
}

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
    async fn abort_translation(&self, source: &RunnerHeadBinding) -> Result<(), ErrorBody>;
}

impl ManagerRuntime {
    pub async fn runner_head_switch_harness(
        &self,
        params: Value,
        operator: bool,
    ) -> Result<Value, ErrorBody> {
        switch_harness(&self.store, self, params, operator).await
    }
}

async fn switch_harness(
    store: &AlfonsoCoreStore,
    runner: &dyn SwitchRunner,
    params: Value,
    operator: bool,
) -> Result<Value, ErrorBody> {
    if !operator {
        return Err(refuse(
            "operator_required",
            "Only the operator can switch a head's harness.",
        ));
    }
    let request = serde_json::from_value(params).map_err(|_| invalid_request())?;
    match request {
        Request::Prepare {
            agent_id,
            harness,
            model,
        } => prepare(store, &agent_id, &harness, &model).await,
        Request::Commit {
            switch_id,
            session_id,
        } => {
            require_operator_switch(store, &switch_id)?;
            commit(store, runner, &switch_id, &session_id).await
        }
        Request::Abort { switch_id } => {
            require_operator_switch(store, &switch_id)?;
            abort(store, runner, &switch_id).await
        }
    }
}

fn require_operator_switch(store: &AlfonsoCoreStore, id: &str) -> Result<(), ErrorBody> {
    if store
        .runner_head_switch(id)
        .map_err(store_error)?
        .is_some_and(|row| row.origin == SwitchOrigin::App)
    {
        return Err(refuse(
            "runner_head_switch_app_owned",
            "This switch was started from the app and runs on its own. Watch it with agent.switch_status, or cancel it with agent.switch_harness_cancel.",
        ));
    }
    Ok(())
}

async fn prepare(
    store: &AlfonsoCoreStore,
    agent: &str,
    harness: &str,
    model: &ModelRef,
) -> Result<Value, ErrorBody> {
    let source_harness = match harness {
        "opencode2" => "claude-code",
        "claude-code" => "opencode2",
        _ => return Err(invalid_request()),
    };
    if !model.is_valid() || agent.trim().is_empty() {
        return Err(invalid_request());
    }
    if harness == "claude-code" && model.provider != "anthropic" {
        return Err(refuse(
            "runner_head_switch_model_provider",
            "Claude Code serves only Anthropic models. Switch with an anthropic model.",
        ));
    }
    let guard = crate::runner_head_refresh::head_lock(agent).await;
    let source = store
        .runner_head_binding(agent)
        .map_err(store_error)?
        .filter(|b| {
            b.harness == source_harness && b.runner_module == RUNNER && b.adopted_at_ms.is_some()
        });
    let id = crate::scenario::nonce().map_err(store_error)?;
    let model = serde_json::to_value(model).map_err(store_error)?;
    let id = match store
        .start_runner_head_switch(&id, agent, source.as_ref(), harness, &model, now())
        .map_err(store_error)?
    {
        StartSwitch::Busy(switch_id) => {
            let mut error = refuse(
                "runner_head_switch_busy",
                "This agent already has an open move or harness switch. Finish or abort it first; for a harness switch, detail.switch_id names it.",
            );
            if let Some(switch_id) = switch_id {
                error = error.with_detail(json!({"switch_id":switch_id}));
            }
            return Err(error);
        }
        StartSwitch::NoSource => return Err(no_source()),
        StartSwitch::DependsOnParts => {
            return Err(refuse(
                "runner_head_switch_depends_on_parts",
                "This Fonso's older messages are stored with the harnesses it used before, and this kind of switch would leave them behind. Start the move in the Alfonso app instead.",
            ))
        }
        StartSwitch::Held | StartSwitch::Sealing => id,
        StartSwitch::AlreadyHeld(id) => id,
    };
    // Let a delivery that already acquired its send slot finish under the old
    // head lock. The persisted hold now prevents claiming another delivery.
    drop(guard);
    // Wait a bounded time for that delivery to finish. If it is still sending,
    // answer anyway: the hold already stops new deliveries, and commit refuses
    // with `runner_head_switch_draining` until this mark lands, so the operator
    // retries commit instead of this call hanging on a stuck send.
    let deadline = std::time::Instant::now() + PREPARE_DRAIN_WAIT;
    while !store
        .mark_runner_head_switch_drained(&id, now())
        .map_err(store_error)?
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    Ok(json!({"switch_id":id}))
}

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
    let app = switch.origin == SwitchOrigin::App;
    if app
        && !switch
            .app
            .as_ref()
            .is_some_and(|app| app.point_of_no_return_at_ms.is_some())
    {
        return Err(switch_changed());
    }
    if switch.held_at_ms.is_none() {
        // Prepare answers after a bounded drain wait even while an old-session
        // send is still running, so the mark may simply never have landed. Try
        // the same drain check once now that the send may have returned, and
        // refuse only while one is genuinely still sending.
        if store
            .mark_runner_head_switch_drained(id, now())
            .map_err(store_error)?
        {
            switch = load(store, id)?;
        }
        if switch.held_at_ms.is_none() {
            return Err(refuse(
                "runner_head_switch_draining",
                "A delivery to the old session is still finishing. Commit again in a moment.",
            ));
        }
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
        if !app && !switch.host_start_requested && switch.source_received {
            return Err(source_received());
        }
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
                        if !app {
                            changed(store.roll_back_runner_head_switch_scope(id, now()))?;
                        }
                        return Err(refuse("runner_head_switch_plan_failed", format!("Could not prepare the destination plan ({reason}). The new host has not started.")));
                    }
                };
                match store
                    .pin_runner_head_switch_route_plan(id, &destination, routes)
                    .map_err(store_error)?
                {
                    PlanPin::Pinned => {}
                    PlanPin::SwitchChanged => return Err(switch_changed()),
                    // The app's driver tells the person; no other caller's
                    // switch can have such a chat.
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
                if app {
                    return Err(switch_changed());
                }
                changed(store.roll_back_runner_head_switch_scope(id, now()))?;
                return Err(source_received());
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
                    if app {
                        return Err(failure.error);
                    }
                    // Transport errors may hide a successful host start. Keep its
                    // scope and repeat the same request, or let Thalamus arbitrate abort.
                    if !app
                        && (failure.host_start_refused
                            || (!switch.host_start_requested
                                && failure.error.code == "runner_head_not_sent"))
                    {
                        changed(store.roll_back_runner_head_switch_scope(id, now()))?;
                    }
                    return Err(refuse(
                        "runner_head_switch_host_start_failed",
                        "The new host didn't confirm that it started. Commit again; if it keeps failing, abort.",
                    ));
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
        runner.adopt(&destination).await.map_err(|error| {
            if app { return error; }
            refuse("runner_head_switch_adopt_failed", "Adopting the new session isn't confirmed yet. Commit again; the switch can only go forward now.")
        })?;
        if !store
            .adopt_runner_head_switch(id, now())
            .map_err(store_error)?
            .map_err(residence_refused)?
        {
            return Err(switch_changed());
        }
        destination = load(store, id)?.destination.ok_or_else(switch_changed)?;
    }
    runner.register(&destination).await.map_err(|error| {
        if app {
            return error;
        }
        refuse(
            "runner_head_switch_register_failed",
            "Entorhinal hasn't confirmed the new session binding. Commit again.",
        )
    })?;
    runner
        .end_binding(&switch.source, switch.source_epoch)
        .await
        .map_err(|error| {
            if app {
                return error;
            }
            refuse(
                "runner_head_switch_end_failed",
                "Entorhinal hasn't ended the old session binding. Commit again.",
            )
        })?;
    if switch.history == SwitchHistory::Sealed {
        // The driver still closes the old session for good, and then finishes.
        return Ok(json!({}));
    }
    changed(store.finish_runner_head_switch(id, now()))?;
    Ok(json!({}))
}

async fn abort(
    store: &AlfonsoCoreStore,
    runner: &dyn SwitchRunner,
    id: &str,
) -> Result<Value, ErrorBody> {
    let first = load(store, id)?;
    let _guard = crate::runner_head_refresh::head_lock(&first.source.agent_id).await;
    let switch = load(store, id)?;
    if switch.phase == SwitchPhase::Committed
        || switch.host_start_reply.is_some()
        || switch
            .app
            .as_ref()
            .is_some_and(|app| app.point_of_no_return_at_ms.is_some())
    {
        return Err(committed());
    }
    if switch.phase == SwitchPhase::Aborted {
        return Ok(json!({}));
    }
    runner
        .abort_translation(&switch.source)
        .await
        .map_err(|error| {
            if error.code == "harness_move_committed" {
                committed()
            } else {
                refuse(
                    "runner_head_switch_abort_failed",
                    "Thalamus didn't confirm the abort. The hold stays; abort again.",
                )
            }
        })?;
    changed(store.abort_runner_head_switch(id, now()))?;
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

fn no_source() -> ErrorBody {
    refuse("runner_head_switch_no_source", "Only an agent whose head is live on this computer, adopted, and on the other harness can switch.")
}

fn source_received() -> ErrorBody {
    refuse("runner_head_switch_source_received", "A delivery reached the old session after the hold. Abort, wrap up again and translate again.")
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

fn committed() -> ErrorBody {
    refuse(
        "runner_head_switch_committed",
        "The new host has started, so this switch can only go forward. Commit to finish it.",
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
        Ok(())
    }

    async fn register(&self, binding: &RunnerHeadBinding) -> Result<(), ErrorBody> {
        use crate::entorhinal_sessions::{register_head_and_record, Registration};
        register_head_and_record(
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

    async fn abort_translation(&self, source: &RunnerHeadBinding) -> Result<(), ErrorBody> {
        let session_ref = crate::session_ref::hosted(
            &source.runner_module,
            &source.harness,
            &source.native_session,
        );
        let consumer =
            subc_client_rs::SubcConsumer::connect(self.connection_file(), Default::default())
                .await
                .map_err(store_error)?;
        let body =
            serde_json::to_vec(&json!({"method":ABORT_OP,"params":{"session_ref":session_ref}}))
                .map_err(store_error)?;
        let reply = prefrontal_base::route_open::call(
            &consumer,
            RouteTarget::ManagementSurface {
                module_id: RUNNER.into(),
            },
            BindIdentity::new(prefrontal_core::MODULE_ID, "runner-head-switch"),
            body,
            CallOptions::default(),
        )
        .await
        .map_err(|error| call_error(ABORT_OP, error))?;
        let reply: Value = serde_json::from_slice(&reply).map_err(store_error)?;
        if let Some(error) = reply.get("error") {
            return Err(serde_json::from_value(error.clone()).map_err(store_error)?);
        }
        if !reply["result"]["aborted"].is_boolean() {
            return Err(refuse(
                "runner_head_switch_abort_invalid_reply",
                "Thalamus answered the abort with a reply prefrontal doesn't recognize. The hold stays; abort again.",
            ));
        }
        Ok(())
    }
}
