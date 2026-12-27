use super::ManagerRuntime;
use crate::{clock::now_ms, op_error::ManagerOpError, push_sender::PushKind};
use prefrontal_base::harness_move::{
    ports::{Answer, CallFailure},
    DriverRegistry,
};
use prefrontal_core::ask::types::ResolveUserAskResult;
use prefrontal_core_store::agent_move::{RetiredAgentCleanup, RetiredWork, RetiredWorkAction};
use prefrontal_core_store::runner_head::switch_harness::app::RetiredSwitchCleanup;
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::Notify;

/// Shown on each withdrawn ask and in each cancelled worker's notice.
const RETIRE_REASON: &str = "The Fonso that owned this was retired.";

impl ManagerRuntime {
    pub async fn run_retired_agent_cleanup(
        self: &Arc<Self>,
        identity_applied: &Notify,
        drivers: &DriverRegistry,
    ) {
        self.run_retired_agent_cleanup_with_shutdown(
            identity_applied,
            drivers,
            std::future::pending(),
        )
        .await;
    }

    /// Stop between cleanup passes, after any in-flight blocking receipt write has finished.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn run_retired_agent_cleanup_until(
        self: &Arc<Self>,
        identity_applied: &Notify,
        drivers: &DriverRegistry,
        stopped: tokio::sync::oneshot::Receiver<()>,
    ) {
        self.run_retired_agent_cleanup_with_shutdown(identity_applied, drivers, async move {
            let _ = stopped.await;
        })
        .await;
    }

    async fn run_retired_agent_cleanup_with_shutdown(
        self: &Arc<Self>,
        identity_applied: &Notify,
        drivers: &DriverRegistry,
        stopped: impl std::future::Future<Output = ()> + Send,
    ) {
        let mut stopped = std::pin::pin!(stopped);
        let mut logged_wait = false;
        loop {
            let ready = self.store.retired_agent_cleanup_indexes_ready();
            if matches!(ready, Ok(true)) {
                break;
            }
            if !logged_wait {
                tracing::info!(error = ?ready.err(), "retired agent cleanup is waiting for its startup indexes");
                logged_wait = true;
            }
            // The index builder finishes independently of identity updates.
            tokio::select! {
                _ = &mut stopped => return,
                _ = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
        }
        let mut pending = self.sweep_retired_agents(drivers).await.unwrap_or_default();
        loop {
            if pending.is_empty() {
                tokio::select! {
                    _ = &mut stopped => return,
                    _ = identity_applied.notified() => {}
                    _ = drivers.switch_stopped() => {}
                }
            } else {
                let retry = tokio::select! {
                    _ = &mut stopped => return,
                    _ = identity_applied.notified() => false,
                    _ = drivers.switch_stopped() => false,
                    _ = tokio::time::sleep(Duration::from_secs(5)) => true,
                };
                if retry {
                    pending = self.cleanup_retired_agents(pending, drivers).await;
                    continue;
                }
            }
            if let Some(discovered) = self.sweep_retired_agents(drivers).await {
                pending = discovered;
            }
        }
    }

    pub async fn sweep_retired_agents(
        self: &Arc<Self>,
        drivers: &DriverRegistry,
    ) -> Option<Vec<String>> {
        let mut agents = match self.store.retired_agents_for_cleanup() {
            Ok(agents) => agents,
            Err(error) => {
                tracing::warn!(%error, "could not read agent retirement receipts; will check again on the next identity wake");
                return None;
            }
        };
        match self.store.locally_retired_hire_targets() {
            Ok(hire_targets) => {
                for agent in hire_targets {
                    self.reconcile_terminal_identity(&agent);
                    if !agents.contains(&agent) {
                        agents.push(agent);
                    }
                }
            }
            Err(error) => tracing::warn!(%error, "could not read pending hire retirements"),
        }
        Some(self.cleanup_retired_agents(agents, drivers).await)
    }

    pub async fn cleanup_retired_agents(
        self: &Arc<Self>,
        agents: Vec<String>,
        drivers: &DriverRegistry,
    ) -> Vec<String> {
        let mut pending = Vec::new();
        for agent in agents {
            let result = self.store.settle_retired_hire_requests(&agent, now_ms());
            if let Err(error) = result {
                tracing::warn!(%agent, %error, "could not settle retired hire requests");
                pending.push(agent);
                continue;
            }
            let CleanupOutcome::Complete(receipt) =
                self.cleanup_retired_agent(&agent, drivers).await
            else {
                pending.push(agent);
                continue;
            };
            if let Err(error) = self.store.complete_hire_retire_cleanup(&agent) {
                tracing::warn!(%agent, %error, "could not confirm hire retirement cleanup");
                pending.push(agent);
                continue;
            }
            if let Some(recorded_at_ms) = receipt {
                let store = Arc::clone(&self.store);
                let receipt_agent = agent.clone();
                let recorded = tokio::task::spawn_blocking(move || {
                    crate::agent_move::left_files::tell_retired(&store, &receipt_agent, now_ms());
                    store.record_retired_agent_cleanup(&receipt_agent, recorded_at_ms)
                })
                .await;
                match recorded {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => {
                        tracing::warn!(%agent, %error, "could not record completed retirement cleanup");
                        pending.push(agent);
                    }
                    Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                    Err(error) => {
                        tracing::warn!(%agent, %error, "retirement cleanup receipt worker did not finish");
                        pending.push(agent);
                    }
                }
            }
        }
        pending
    }

    async fn cleanup_retired_agent(
        self: &Arc<Self>,
        agent: &str,
        drivers: &DriverRegistry,
    ) -> CleanupOutcome {
        let mut pending = match self.store.retired_agent_cleanup(agent) {
            Ok(pending) => pending,
            Err(error) => {
                tracing::warn!(%agent, %error, "could not read retired agent work; will retry");
                return CleanupOutcome::Pending;
            }
        };
        let receipt = pending.receipt_recorded_at_ms;
        let had_open_work = has_open_retired_work(&pending);
        let mut counts = BTreeMap::<&str, usize>::new();
        let mut defer_owner_cancels = false;
        // Give asks a dismissal reason before worker or campaign cancellation can close them.
        for (id, asker) in pending.user_asks {
            match self
                .store
                .resolve_user_ask_by(&id, &asker, false, Some(RETIRE_REASON), now_ms())
            {
                Ok(ResolveUserAskResult::Ok(_)) => {
                    *counts.entry("user_asks").or_default() += 1;
                    self.take_ask_alert_away(id);
                }
                Ok(_) => {}
                Err(error) => {
                    defer_owner_cancels = true;
                    tracing::warn!(%agent, %id, %error, "could not withdraw retired agent ask; will retry")
                }
            }
        }
        // Worker and campaign cancellation can end dependent waits. Cancel awaits
        // and discard deliveries explicitly first; close leftover questions last.
        pending.work.sort_by_key(|work| cleanup_order(&work.action));
        for work in pending.work {
            let phase = cleanup_order(&work.action);
            if defer_owner_cancels && matches!(phase, CleanupPhase::Delivery | CleanupPhase::Owner)
            {
                continue;
            }
            match self.cancel_retired_work(&work).await {
                Ok(Some(kind)) => *counts.entry(kind).or_default() += 1,
                Ok(None) => {}
                Err(error) => {
                    // Closing the owner would erase an open await before a retry could cancel it.
                    defer_owner_cancels |= phase == CleanupPhase::Await;
                    tracing::warn!(%agent, id = work.id, code = error.code, error = error.message, "could not cancel retired agent work; will retry")
                }
            }
        }
        if !counts.is_empty() {
            tracing::info!(%agent, ?counts, "cleaned up retired agent work");
        }
        let release_pending = self.cleanup_retired_harness_switches(agent, drivers).await;
        if release_pending {
            return CleanupOutcome::Pending;
        }
        if !had_open_work {
            return CleanupOutcome::Complete(receipt);
        }
        // A no-op reply can mean another update won a race, not that the work ended.
        match self.store.retired_agent_cleanup(agent) {
            Ok(remaining) if !has_open_retired_work(&remaining) => {
                CleanupOutcome::Complete(receipt)
            }
            Ok(_) => CleanupOutcome::Pending,
            Err(error) => {
                tracing::warn!(%agent, %error, "could not check remaining retired agent work; will retry");
                CleanupOutcome::Pending
            }
        }
    }

    /// The store withdrew this question itself, so no operation reply plans the
    /// push that takes its alert off the phones. The cleanup doesn't wait for it.
    fn take_ask_alert_away(self: &Arc<Self>, id: String) {
        // After a failed read, send it: a push too many is silent, but an alert
        // for a question that is gone stays on the phone.
        let shown = [PushKind::Delivery, PushKind::ThreadUpdate]
            .into_iter()
            .any(|kind| {
                self.store
                    .ask_has_accepted_push(&id, kind.as_str())
                    .unwrap_or(true)
            });
        if shown {
            let manager = Arc::clone(self);
            tokio::spawn(async move { manager.retract_if_settled(&id, now_ms()).await });
        }
    }

    async fn cleanup_retired_harness_switches(
        self: &Arc<Self>,
        agent: &str,
        drivers: &DriverRegistry,
    ) -> bool {
        let switches = match self.store.end_retired_app_switches(agent, now_ms()) {
            Ok(switches) => switches,
            Err(error) => {
                tracing::warn!(%agent, %error, event = "retired_switch_read_failed", "could not read the retired Alfonso's stopped harness switch; its unused destination is not released this pass");
                return true;
            }
        };
        let mut pending = false;
        for action in switches {
            let (switch_id, destination) = match action {
                RetiredSwitchCleanup::AbortSource { switch_id } => {
                    drivers.signal(&switch_id);
                    pending = true;
                    continue;
                }
                RetiredSwitchCleanup::StartAttempted { switch_id } => {
                    tracing::info!(%agent, %switch_id, event = "retired_switch_destination_may_have_started", "the retired Alfonso's harness switch may have started its destination, so it is not released; release it by hand if it is unused");
                    continue;
                }
                RetiredSwitchCleanup::Release {
                    switch_id,
                    destination,
                } => (switch_id, destination),
            };
            let outcome = match crate::harness_move_clients::release_retired_destination(
                self,
                &switch_id,
                &destination,
            )
            .await
            {
                Ok(Answer::Accepted(result)) => json!({"status":"accepted", "result":result}),
                Ok(Answer::Refused(_)) => json!({"status":"refused"}),
                Err(CallFailure::OwnerRefused { code, .. }) => {
                    json!({"status":"refused", "code":code})
                }
                Err(CallFailure::UnreadableReply) => json!({"status":"unreadable"}),
                Err(CallFailure::RefusedForNow { .. }) => {
                    pending = true;
                    continue;
                }
                Err(CallFailure::Transport { code, .. }) => {
                    tracing::warn!(%agent, %switch_id, code, event = "retired_switch_release_transport", "could not reach the destination's runner to release the retired Alfonso's unused session; retrying");
                    pending = true;
                    continue;
                }
            };
            if let Err(error) =
                self.store
                    .record_retired_switch_release(&switch_id, &outcome, now_ms())
            {
                tracing::warn!(%agent, %switch_id, %error, event = "retired_switch_release_write_failed", "released the retired Alfonso's unused destination but could not record it; the release is sent again next pass");
                pending = true;
            }
        }
        pending
    }

    async fn cancel_retired_work(
        self: &Arc<Self>,
        work: &RetiredWork,
    ) -> Result<Option<&'static str>, ManagerOpError> {
        let id = &work.id;
        let (kind, changed) = match &work.action {
            RetiredWorkAction::CancelWorker => {
                let reply = self
                    .cancel_op(json!({"backgroundTaskId":id,"reason":RETIRE_REASON}))
                    .await?;
                (
                    "worker",
                    check_worker_reply(&reply)? && reply["transition"] == "cancelled",
                )
            }
            RetiredWorkAction::CloseWorkerQuestion { task_id } => (
                "worker_question",
                self.store
                    .close_retired_worker_question(id, task_id, now_ms())
                    .map_err(ManagerOpError::store)?,
            ),
            RetiredWorkAction::DiscardDelivery { task_id } => {
                let reply = self.discard_op(json!({"backgroundTaskId":task_id,"outcome":"discarded","workQuality":null})).await?;
                ("delivery_review", check_worker_reply(&reply)?)
            }
            RetiredWorkAction::CancelSidekick => ("sidekick", self.cancel_retired_sidekick(id)?),
            RetiredWorkAction::StopEndedHeadSidekick => {
                ("sidekick", self.sidekick_inflight.cancel_once(id))
            }
            RetiredWorkAction::CancelConsult | RetiredWorkAction::CancelCampaign => {
                let reply = self
                    .campaign
                    .athena_cancel_op(self.owned_campaign_ports(), json!({"consultId":id}))
                    .await?;
                let kind = if matches!(work.action, RetiredWorkAction::CancelCampaign) {
                    "campaign"
                } else {
                    "consult"
                };
                (kind, reply["state"] == "canceled")
            }
            RetiredWorkAction::CancelModuleWork {
                module_id,
                instance,
            } => (
                "module_work",
                self.store
                    .cancel_retired_module_work(module_id, instance, id, now_ms())
                    .map_err(ManagerOpError::store)?,
            ),
        };
        Ok(changed.then_some(kind))
    }
}

enum CleanupOutcome {
    Pending,
    Complete(Option<i64>),
}

fn has_open_retired_work(cleanup: &RetiredAgentCleanup) -> bool {
    !cleanup.user_asks.is_empty()
        || cleanup.work.iter().any(|work| {
            // Ended awaits remain in the store, even after the live handler was signalled.
            !matches!(work.action, RetiredWorkAction::StopEndedHeadSidekick)
        })
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum CleanupPhase {
    Await,
    Delivery,
    Owner,
    Question,
}

fn cleanup_order(action: &RetiredWorkAction) -> CleanupPhase {
    match action {
        RetiredWorkAction::CancelSidekick
        | RetiredWorkAction::StopEndedHeadSidekick
        | RetiredWorkAction::CancelModuleWork { .. } => CleanupPhase::Await,
        RetiredWorkAction::DiscardDelivery { .. } => CleanupPhase::Delivery,
        RetiredWorkAction::CloseWorkerQuestion { .. } => CleanupPhase::Question,
        _ => CleanupPhase::Owner,
    }
}

fn check_worker_reply(reply: &Value) -> Result<bool, ManagerOpError> {
    if reply["ok"] == false {
        return Err(ManagerOpError::invalid(reply.to_string()));
    }
    Ok(reply["ok"] == true)
}
