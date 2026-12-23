use super::{head_lock, schedule, scope_parking, ManagerRuntime};
use crate::runner_head_runtime::AdoptRequest;
use prefrontal_core_store::runner_head::{RunnerHeadBinding, RunnerHeadBindingCache};
use subc_protocol::ErrorBody;

pub(super) async fn watch(manager: &ManagerRuntime) {
    let mut interval = tokio::time::interval(schedule::RECONCILE);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut cache = RunnerHeadBindingCache::default();
    loop {
        interval.tick().await;
        manager
            .run_cadence_pass("runner_head_reconcile", pass(manager, &mut cache))
            .await;
    }
}

async fn pass(manager: &ManagerRuntime, cache: &mut RunnerHeadBindingCache) {
    let bindings = match manager.store.live_runner_head_bindings_cached(cache) {
        Ok(bindings) => bindings,
        Err(error) => {
            tracing::warn!(%error, "Cannot list runner heads for reconciliation");
            return;
        }
    };
    manager.say_reply_tags.retain_live_bindings(&bindings);
    for binding in bindings {
        let agent = &binding.agent_id;
        if !has_reservation(manager, agent) {
            continue;
        }
        let _guard = head_lock(agent).await;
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
    }
    Ok(())
}
