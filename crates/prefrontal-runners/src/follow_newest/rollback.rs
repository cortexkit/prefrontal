use super::*;
use cortexkit_role_llm_runner::ops::SESSION_HEAD;
use prefrontal_core_store::runner_head::follow_newest::Chat;
use serde_json::json;

pub(super) async fn check(
    store: &AlfonsoCoreStore,
    sessions: &dyn SessionService,
    runner: &dyn Runner,
    binding: RunnerHeadBinding,
    attempt: &Attempt,
    now: i64,
) -> Result<(), ErrorBody> {
    let agent = &binding.agent_id;
    let complete = || {
        store
            .complete_follow_newest_check(agent, attempt, now)
            .map_err(store_error)
    };
    let Some(newer) = newest_other_head(store, sessions, &binding).await? else {
        return complete();
    };
    let next_head = match head(runner, &newer.runner, &newer.harness, &newer.session).await {
        Ok(meta) if has_transcript(&meta) => meta,
        Ok(_) => return complete(),
        Err(error) if unusable(&error) => return complete(),
        Err(error) => return Err(error),
    };
    let old = match source_head(runner, &binding).await {
        Ok(meta) => meta,
        Err(error) if missing(&error) => {
            return store
                .follow_newest_source_missing(agent, attempt, now)
                .map_err(store_error);
        }
        Err(error) => return Err(error),
    };
    if active(&old)
        || old.updated_at.is_none_or(|at| {
            u64::try_from(newer.registered_at_ms).map_or(true, |registered| at > registered)
        })
    {
        return store
            .ask_follow_newest_choice(
                agent,
                attempt,
                old.updated_at,
                Chat {
                    harness: &newer.harness,
                    runner: &newer.runner,
                    session: &newer.session,
                    updated_at: next_head.updated_at,
                },
                now,
            )
            .map_err(store_error);
    }
    settle_and_bind(
        store,
        sessions,
        runner,
        binding,
        attempt,
        newer,
        Some(&old),
        now,
    )
    .await
}

pub(super) async fn use_newer(
    store: &AlfonsoCoreStore,
    sessions: &dyn SessionService,
    runner: &dyn Runner,
    binding: RunnerHeadBinding,
    attempt: &Attempt,
    now: i64,
) -> Result<(), ErrorBody> {
    let candidate = newest_other_head(store, sessions, &binding).await?;
    let Some(newer) = candidate.filter(|row| chosen(attempt, row)) else {
        return store
            .complete_follow_newest_check(&binding.agent_id, attempt, now)
            .map_err(store_error);
    };
    match head(runner, &newer.runner, &newer.harness, &newer.session).await {
        Ok(meta) if has_transcript(&meta) => {}
        Ok(_) => {
            return store
                .complete_follow_newest_check(&binding.agent_id, attempt, now)
                .map_err(store_error);
        }
        Err(error) if unusable(&error) => {
            return store
                .complete_follow_newest_check(&binding.agent_id, attempt, now)
                .map_err(store_error);
        }
        Err(error) => return Err(error),
    }
    settle_and_bind(store, sessions, runner, binding, attempt, newer, None, now).await
}

pub(super) fn chosen(attempt: &Attempt, row: &RegisteredHead) -> bool {
    attempt.choice.as_ref().is_some_and(|choice| {
        choice.newer_harness == row.harness
            && choice.newer_runner == row.runner
            && choice.newer_session == row.session
    })
}

async fn head(
    runner: &dyn Runner,
    runner_module: &str,
    harness: &str,
    session: &str,
) -> Result<HeadMeta, ErrorBody> {
    let reply = runner
        .read(runner_module, harness, session, SESSION_HEAD, json!({}))
        .await?;
    let meta: HeadMeta =
        serde_json::from_value(reply).map_err(|_| retry("follow_newest_head_unreadable"))?;
    if !meta.incarnation_valid() {
        return Err(retry("follow_newest_head_unreadable"));
    }
    Ok(meta)
}

async fn source_head(
    runner: &dyn Runner,
    binding: &RunnerHeadBinding,
) -> Result<HeadMeta, ErrorBody> {
    head(
        runner,
        &binding.runner_module,
        &binding.harness,
        &binding.native_session,
    )
    .await
}

fn missing(error: &ErrorBody) -> bool {
    matches!(
        error.code.as_str(),
        "session_left" | "session_unknown" | "unknown_session"
    )
}

pub(super) fn unusable(error: &ErrorBody) -> bool {
    missing(error) || error.code == "session_moving"
}

pub(super) fn has_transcript(meta: &HeadMeta) -> bool {
    meta.last_ordinal.is_some_and(|ordinal| ordinal > 0) || meta.head.is_some()
}

fn active(meta: &HeadMeta) -> bool {
    use cortexkit_role_llm_runner::run::states;
    meta.waiting_send.is_some()
        || meta.last_run_state.as_ref().is_some_and(|run| {
            !matches!(
                run.state.as_str(),
                states::COMPLETED
                    | states::MAX_STEPS
                    | states::BUDGET_EXHAUSTED
                    | states::CONTEXT_CEILING
                    | states::CANCELLED
                    | states::ERROR
                    | states::INTERRUPTED
            )
        })
}

pub(super) fn send_unsettled(reply: &Value) -> bool {
    use cortexkit_role_llm_runner::send::states;
    matches!(
        reply["state"].as_str(),
        Some(states::ACTIVE | states::PENDING | states::PAUSED | "queued" | "waiting")
    )
}

pub(super) async fn recheck_source(
    runner: &dyn Runner,
    binding: &RunnerHeadBinding,
    old: &HeadMeta,
) -> Result<(), ErrorBody> {
    let new = source_head(runner, binding).await?;
    if active(&new)
        || new.updated_at != old.updated_at
        || new.history_version != old.history_version
        || new.incarnation != old.incarnation
        || new.last_ordinal != old.last_ordinal
    {
        return Err(retry("follow_newest_old_chat_changed"));
    }
    Ok(())
}

pub(super) async fn check_source_idle(
    runner: &dyn Runner,
    binding: &RunnerHeadBinding,
) -> Result<(), ErrorBody> {
    match source_head(runner, binding).await {
        Ok(meta) if active(&meta) => Err(retry("follow_newest_old_chat_busy")),
        Ok(_) => Ok(()),
        Err(error) if missing(&error) => Ok(()),
        Err(error) => Err(error),
    }
}
