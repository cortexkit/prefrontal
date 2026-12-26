use super::{head_lock, schedule, scope_parking, ManagerRuntime};
use crate::runner_head_runtime::AdoptRequest;
use prefrontal_core_store::{runner_head::RunnerHeadBinding, runner_head_typed::Outcome};
use subc_protocol::ErrorBody;

pub(super) async fn watch(manager: &ManagerRuntime) {
    let mut interval = tokio::time::interval(schedule::RECONCILE);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        manager
            .run_cadence_pass("runner_head_reconcile", pass(manager))
            .await;
    }
}

async fn pass(manager: &ManagerRuntime) {
    let heads = match manager.store.live_runner_head_binding_summaries() {
        Ok(heads) => heads,
        Err(error) => {
            tracing::warn!(%error, "Cannot list runner heads for reconciliation");
            return;
        }
    };
    manager.say_reply_tags.retain_live_bindings(&heads);
    for head in heads {
        let agent = &head.agent_id;
        if !has_reservation(manager, agent) {
            continue;
        }
        let _guard = head_lock(agent).await;
        // Few heads have a reservation, so only those load their plan.
        let binding = match manager.store.runner_head_binding(agent) {
            Ok(Some(binding)) if binding.native_session == head.native_session => binding,
            // The head left or moved to another session after the list was read.
            Ok(_) => continue,
            Err(error) => {
                tracing::warn!(agent, %error, "Cannot read a runner head for reconciliation");
                continue;
            }
        };
        if let Err(error) = reconcile(manager, &binding).await {
            tracing::debug!(agent, code = %error.code, "Runner head reconciliation did not complete");
        }
    }
}

fn has_reservation(manager: &ManagerRuntime, agent: &str) -> bool {
    manager
        .store
        .typed_runner_head_has_reservation(agent)
        .unwrap_or(false)
}

async fn reconcile(manager: &ManagerRuntime, binding: &RunnerHeadBinding) -> Result<(), ErrorBody> {
    let agent = &binding.agent_id;
    if !has_reservation(manager, agent) || scope_parking::parked(&manager.store, agent)? {
        return Ok(());
    }
    manager.check_binding_residence(binding)?;
    let target = manager
        .runner_head_plan_target(&AdoptRequest {
            agent_id: agent.clone(),
            runner_module: binding.runner_module.clone(),
            project_root: binding.project_root.clone(),
            model: crate::runner_head::binding_model(binding)?,
        })
        .await?;
    if target.native_session == binding.native_session {
        let uncertain = manager.last_refresh_outcome(agent) == Some(Outcome::Unknown);
        // This path checks the runner's baseline and pending policy. It
        // neither composes a new plan nor renders provider catalogs or text.
        crate::runner_head_refresh::reconcile_pending_plans(
            &manager.store,
            binding,
            target.port.as_ref(),
            crate::clock::now_ms(),
            manager.head_plan_wait(),
        )
        .await?;
        if uncertain {
            manager.recompose_if_refresh_given_up(agent);
        }
    }
    Ok(())
}
