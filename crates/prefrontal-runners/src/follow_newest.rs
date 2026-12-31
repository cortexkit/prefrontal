//! Follow Entorhinal's registered chat without replaying a message the old chat ran.

use crate::entorhinal_session_sync::{newest_registered_local_head, RegisteredHead};
use crate::entorhinal_sessions::SessionService;
use cortexkit_role_llm_runner::read::HeadMeta;
use prefrontal_core_store::{
    inbox::FollowNewestReceipt,
    runner_head::{
        follow_newest::{Attempt, Phase},
        RunnerHeadBinding,
    },
    AlfonsoCoreStore,
};
use serde_json::Value;
use subc_protocol::ErrorBody;

mod rollback;

#[cfg(test)]
mod tests;

pub struct ComposedPlan {
    pub value: Value,
    pub identity: String,
    pub guard: Option<prefrontal_core_store::catalog_plan::Guard>,
    pub routes: Option<prefrontal_core_store::runner_head_typed::RouteProjection>,
}

pub enum Adoption {
    Adopted { generation: i64 },
    StalePlan,
    MissingSession,
}

#[async_trait::async_trait]
pub trait Runner: Send + Sync {
    async fn read(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
        method: &'static str,
        params: Value,
    ) -> Result<Value, ErrorBody>;
    async fn publish_scope(&self) -> Result<(), ErrorBody>;
    async fn adopt(&self, binding: &RunnerHeadBinding) -> Result<Adoption, ErrorBody>;
}

#[async_trait::async_trait]
pub trait Compose: Send + Sync {
    async fn compose(&self, binding: &RunnerHeadBinding) -> Result<ComposedPlan, ErrorBody>;
}

pub async fn run_due(
    store: &AlfonsoCoreStore,
    sessions: &dyn SessionService,
    inbox: &crate::inbox::runner_head::RunnerHeadQueueState,
    runner: &dyn Runner,
    composer: &dyn Compose,
    now: i64,
) {
    let agents = match store.follow_newest_due(now, 10) {
        Ok(agents) => agents,
        Err(error) => {
            tracing::warn!(%error, "Newest-chat attempts unavailable");
            return;
        }
    };
    for agent in agents {
        let Some(_inbox) = inbox.try_follow_newest_locks(&agent) else {
            continue;
        };
        let _lock = crate::runner_head_refresh::head_lock(&agent).await;
        let Ok(Some(attempt)) = store.follow_newest_attempt(&agent) else {
            continue;
        };
        if attempt.retry_at_ms > now {
            continue;
        }
        if let Err(error) = advance(store, sessions, runner, composer, &agent, &attempt, now).await
        {
            tracing::warn!(agent_id = %agent, code = %error.code, "Newest-chat attempt will retry");
            if let Err(error) = store.postpone_follow_newest(&agent, &attempt, now) {
                tracing::warn!(agent_id = %agent, %error, "Could not schedule newest-chat retry");
            }
        }
    }
}

async fn advance(
    store: &AlfonsoCoreStore,
    sessions: &dyn SessionService,
    runner: &dyn Runner,
    composer: &dyn Compose,
    agent: &str,
    attempt: &Attempt,
    now: i64,
) -> Result<(), ErrorBody> {
    if !prefrontal_ground::entorhinal_session_service::read_held_here(sessions, agent).await?
        || store.runner_head_switch_open(agent).map_err(store_error)?
    {
        return store
            .forget_follow_newest(agent, attempt, now)
            .map_err(store_error);
    }
    let Some(binding) = store
        .runner_head_binding(agent)
        .map_err(store_error)?
        .filter(|binding| attempt.matches_binding(binding))
    else {
        return store
            .forget_follow_newest(agent, attempt, now)
            .map_err(store_error);
    };
    match attempt.phase {
        Phase::Find => find(store, sessions, runner, binding, attempt, now).await,
        Phase::CheckRollback => {
            rollback::check(store, sessions, runner, binding, attempt, now).await
        }
        Phase::UseNewer => {
            rollback::use_newer(store, sessions, runner, binding, attempt, now).await
        }
        Phase::AwaitChoice => Ok(()),
        Phase::Adopt => {
            runner.publish_scope().await?;
            if binding.plan_identity.is_empty() {
                let plan = composer.compose(&binding).await?;
                let pinned = RunnerHeadBinding {
                    plan: plan.value,
                    plan_identity: plan.identity,
                    ..binding
                };
                if !store
                    .pin_follow_newest_plan(&pinned, attempt, plan.guard.as_ref(), plan.routes, now)
                    .map_err(store_error)?
                {
                    return Err(retry("follow_newest_plan_changed"));
                }
            } else {
                match runner.adopt(&binding).await? {
                    Adoption::Adopted { generation } => {
                        if !store
                            .finish_follow_newest(&binding, attempt, generation, now)
                            .map_err(store_error)?
                        {
                            return Err(retry("follow_newest_binding_changed"));
                        }
                    }
                    Adoption::StalePlan => {
                        store
                            .unpin_follow_newest_plan(&binding, attempt, now)
                            .map_err(store_error)?;
                        return Err(retry("plan_stale"));
                    }
                    Adoption::MissingSession => {
                        read_again_and_wait(store, sessions, agent, attempt, now).await?;
                    }
                }
            }
            Ok(())
        }
    }
}

async fn find(
    store: &AlfonsoCoreStore,
    sessions: &dyn SessionService,
    runner: &dyn Runner,
    binding: RunnerHeadBinding,
    attempt: &Attempt,
    now: i64,
) -> Result<(), ErrorBody> {
    let agent = &binding.agent_id;
    let Some(candidate) = newest_other_head(store, sessions, &binding).await? else {
        return store
            .no_newest_chat_yet(agent, attempt, now)
            .map_err(store_error);
    };
    settle_and_bind(
        store, sessions, runner, binding, attempt, candidate, None, now,
    )
    .await
}

async fn newest_other_head(
    store: &AlfonsoCoreStore,
    sessions: &dyn SessionService,
    binding: &RunnerHeadBinding,
) -> Result<Option<RegisteredHead>, ErrorBody> {
    let machine = store.ensure_local_machine_binding().map_err(store_error)?;
    newest_registered_local_head(sessions, &binding.agent_id, &machine.machine_id)
        .await
        .map_err(store_error)
        .map(|latest| {
            latest.filter(|row| {
                row.session != binding.native_session
                    || row.harness != binding.harness
                    || row.runner != binding.runner_module
            })
        })
}

async fn settle_and_bind(
    store: &AlfonsoCoreStore,
    sessions: &dyn SessionService,
    runner: &dyn Runner,
    binding: RunnerHeadBinding,
    attempt: &Attempt,
    candidate: RegisteredHead,
    source: Option<&HeadMeta>,
    now: i64,
) -> Result<(), ErrorBody> {
    use cortexkit_role_llm_runner::ops::{SESSION_HEAD, SESSION_SEND_STATUS};
    use serde_json::json;

    let agent = &binding.agent_id;
    let sends = store
        .inbox_follow_newest_sends(&binding)
        .map_err(store_error)?;
    let mut receipts = Vec::with_capacity(sends.len());
    for send in sends {
        let reply = runner
            .read(
                &binding.runner_module,
                &binding.harness,
                &binding.native_session,
                SESSION_SEND_STATUS,
                json!({"send_id":send.send_id}),
            )
            .await;
        if attempt.phase == Phase::UseNewer && reply.as_ref().is_ok_and(rollback::send_unsettled) {
            return Err(retry("follow_newest_old_send_pending"));
        }
        receipts.push((send, read_receipt(reply)?));
    }

    let head = match runner
        .read(
            &candidate.runner,
            &candidate.harness,
            &candidate.session,
            SESSION_HEAD,
            json!({}),
        )
        .await
    {
        Ok(head) => head,
        Err(error) if error.code == "session_left" && attempt.phase == Phase::Find => {
            return read_again_and_wait(store, sessions, agent, attempt, now).await;
        }
        Err(error) if attempt.phase != Phase::Find && rollback::unusable(&error) => {
            return store
                .complete_follow_newest_check(agent, attempt, now)
                .map_err(store_error);
        }
        Err(error) => return Err(error),
    };
    let meta: HeadMeta =
        serde_json::from_value(head.clone()).map_err(|_| retry("follow_newest_head_unreadable"))?;
    if !meta.incarnation_valid() {
        return Err(retry("follow_newest_head_unreadable"));
    }
    if attempt.phase != Phase::Find && !rollback::has_transcript(&meta) {
        return store
            .complete_follow_newest_check(agent, attempt, now)
            .map_err(store_error);
    }
    if attempt.phase == Phase::Find
        && meta.head.is_none()
        && meta.updated_at.is_none()
        && meta.last_run_state.is_none()
    {
        return Err(retry("follow_newest_head_unreadable"));
    }
    let old_model = crate::runner_head::binding_model(&binding)?;
    let mut model = if let Some(selected) = head.get("model").filter(|value| !value.is_null()) {
        serde_json::from_value::<crate::runner_head::ModelRef>(selected.clone())
            .map_err(|_| retry("follow_newest_model_unreadable"))?
    } else {
        old_model.clone()
    };
    model.variant = model.variant.or(old_model.variant);
    if let Some(tier) = head.get("service_tier").filter(|value| !value.is_null()) {
        model.service_tier = Some(
            serde_json::from_value(tier.clone())
                .map_err(|_| retry("follow_newest_model_unreadable"))?,
        );
    }
    model.service_tier = model.service_tier.or(old_model.service_tier);
    if !model.is_valid() {
        return Err(retry("follow_newest_model_unreadable"));
    }
    let destination = RunnerHeadBinding {
        agent_id: agent.clone(),
        runner_module: candidate.runner,
        harness: candidate.harness,
        native_session: candidate.session,
        project_root: candidate
            .project_root
            .filter(|root| std::path::Path::new(root).is_absolute())
            .ok_or_else(|| retry("follow_newest_folder_unreadable"))?,
        model: serde_json::to_value(model).expect("head model serializes"),
        plan: Value::Null,
        plan_identity: String::new(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    if !prefrontal_ground::entorhinal_session_service::read_held_here(sessions, agent).await? {
        return store
            .forget_follow_newest(agent, attempt, now)
            .map_err(store_error);
    }
    if let Some(source) = source {
        rollback::recheck_source(runner, &binding, source).await?;
    } else if attempt.phase == Phase::UseNewer {
        let latest = newest_other_head(store, sessions, &binding).await?;
        let Some(latest) = latest.filter(|row| rollback::chosen(attempt, row)) else {
            return store
                .complete_follow_newest_check(agent, attempt, now)
                .map_err(store_error);
        };
        if latest.project_root.as_deref() != Some(destination.project_root.as_str()) {
            return Err(retry("follow_newest_folder_changed"));
        }
        rollback::check_source_idle(runner, &binding).await?;
    }
    if !store
        .bind_follow_newest(&binding, attempt, &destination, &receipts, now)
        .map_err(store_error)?
    {
        return Err(retry("follow_newest_binding_changed"));
    }
    Ok(())
}

async fn read_again_and_wait(
    store: &AlfonsoCoreStore,
    sessions: &dyn SessionService,
    agent: &str,
    attempt: &Attempt,
    now: i64,
) -> Result<(), ErrorBody> {
    let machine = store.ensure_local_machine_binding().map_err(store_error)?;
    newest_registered_local_head(sessions, agent, &machine.machine_id)
        .await
        .map_err(store_error)?;
    store
        .no_newest_chat_yet(agent, attempt, now)
        .map_err(store_error)
}

fn read_receipt(reply: Result<Value, ErrorBody>) -> Result<FollowNewestReceipt, ErrorBody> {
    use crate::inbox::runner_head::{delivery_receipt, unreceipted_failed_run};
    use prefrontal_core_store::inbox::ReceiptOutcome;
    match reply {
        Err(error) if error.code == cortexkit_role_llm_runner::errors::UNKNOWN_SEND => {
            Ok(FollowNewestReceipt::UnknownSend)
        }
        Err(error)
            if error.code == crate::llm_runner_consumer::SEND_OUTCOME_UNKNOWN
                || crate::llm_runner_consumer::refusal_rule::send_retracted(&error.code) =>
        {
            Ok(FollowNewestReceipt::Closed)
        }
        Err(error) => Err(error),
        Ok(status) => match delivery_receipt(&status) {
            Some(ReceiptOutcome::Landed) => Ok(FollowNewestReceipt::Landed),
            None if unreceipted_failed_run(&status)
                || (status["state"] == "not_delivered" && status["reason"].is_string()) =>
            {
                Ok(FollowNewestReceipt::Closed)
            }
            _ => Err(retry("follow_newest_send_status_unreadable")),
        },
    }
}

fn store_error(error: impl std::fmt::Display) -> ErrorBody {
    tracing::warn!(%error, "Newest-chat state unavailable");
    retry("follow_newest_store_unavailable")
}

fn retry(code: &str) -> ErrorBody {
    ErrorBody::new(code, "the change to the newest chat will be tried again")
}
