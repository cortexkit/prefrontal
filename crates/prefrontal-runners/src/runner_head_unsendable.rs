//! A saved refresh that the runner didn't accept and can't be sent any more.
//!
//! A refresh is saved before it is sent, and it is repeated unchanged when its
//! reply was lost. A runner that was replaced meanwhile may no longer declare a
//! capability that the saved request uses. Repeating it is then impossible for
//! good, so waiting for it would hold back every later change of the head.

use super::*;

/// What the pass does with a saved refresh that the runner's baseline shows as
/// not accepted.
pub(super) enum Unaccepted {
    /// The runner still takes the saved request: repeat it unchanged.
    Repeat,
    /// The saved request is given up. The next composed plan carries whatever
    /// of it is still wanted.
    GivenUp,
    /// A required change went out again in a form that the runner takes.
    Replaced(FinishedPass),
}

/// The refusal for a saved request that uses something the runner doesn't
/// declare. Such a request must never be sent.
pub(super) fn undeclared_use(row: &JournalEntry, port: &dyn RunnerHeadPort) -> Option<ErrorBody> {
    let saved = row.request.as_ref()?;
    if saved.model_from.is_some() && !model_moment::port_declares(port) {
        return Some(error(model_moment::GROUP));
    }
    if saved.refetch.is_some() && !declares_tool_versions(port) {
        return Some(error("the runner no longer declares tool_versions, so it can't fetch a provider's tools again on request; the refresh is not sent"));
    }
    // The fallback policy goes out as soon as the runner refuses the first one.
    if [row.policy, saved.internal_only_fallback].contains(&Some(Policy::NotesUntilRebuild))
        && !port.declares_plan_notes()
    {
        return Some(ErrorBody::new(
            "runner_head_plan_notes_unadvertised",
            "The runner does not declare support for plan notes; the change was not sent.",
        ));
    }
    if saved.required.is_some() && !port.declares_refresh_relaunch() {
        return Some(ErrorBody::new(
            "runner_head_refresh_relaunch_unadvertised",
            "cannot repeat a relaunch refresh after the runner stopped declaring refresh_relaunch",
        ));
    }
    None
}

/// Decide about the unknown reservation `generation`. Call this only after a
/// baseline read in this pass showed a lower accepted generation: without that
/// proof the runner may hold the change, and its reservation has to stay.
#[allow(clippy::too_many_arguments)]
pub(super) async fn settle_unaccepted(
    pass: &mut Pass<'_>,
    port: &dyn RunnerHeadPort,
    generation: i64,
    has_composed_plan: bool,
    force_immediate: bool,
    wait: PlanWait,
    reply_mode: ReplyMode,
    now: i64,
) -> Result<Unaccepted, ErrorBody> {
    let Some(refusal) = pass.row.as_ref().and_then(|row| undeclared_use(row, port)) else {
        return Ok(Unaccepted::Repeat);
    };
    // The repeat gives up a plan of an older configuration by itself and reports that.
    if !pass
        .store
        .catalog_refresh_current(&pass.binding.agent_id, generation)
        .map_err(error)?
    {
        return Ok(Unaccepted::Repeat);
    }
    let ReservedRefresh { entry, plan } = pass
        .store
        .typed_runner_head_reserved_refresh(&pass.binding, generation)
        .map_err(error)?
        .ok_or_else(stale_binding)?;
    let saved = entry.request.clone().unwrap_or_default();
    let lost_model_moment = saved.model_from.is_some() && !model_moment::port_declares(port);
    // The caller's own composed plan already carries a required change, and
    // `required_generation` still marks that plan as required.
    let required = saved.required == Some(true);
    // An ordinary recompose reads the last accepted model. If the choice was
    // never accepted, recompose from the saved plan unless the caller has a newer one.
    let replace_model = lost_model_moment && !has_composed_plan;
    if !replace_model && (!required || (has_composed_plan && port.declares_refresh_relaunch())) {
        give_up(pass, &entry, now)?;
        return Ok(Unaccepted::GivenUp);
    }
    // Without refresh_relaunch the runner can't be told that a change is
    // required, and sending it as an ordinary one would weaken a restriction.
    if required && !port.declares_refresh_relaunch() {
        return Err(refusal);
    }
    // Compose first: if that fails, the reservation stays and keeps the change in force.
    let Some(replacement) = port.recompose_plan(&pass.binding, &plan, true).await? else {
        return Err(refusal);
    };
    give_up(pass, &entry, now)?;
    let immediate = force_immediate || entry.policy == Some(Policy::Immediately);
    let enroll =
        pass.binding.plan["compaction_item"].is_null() && !plan["compaction_item"].is_null();
    let moment = model_moment::port_declares(port)
        .then(|| ModelMoment::saved(&saved))
        .flatten();
    Box::pin(refresh_inner(
        pass.store,
        &pass.binding,
        port,
        Some(&replacement.value),
        Some(&replacement),
        immediate.then_some(Policy::Immediately),
        saved.flush == Some(true),
        now,
        false,
        enroll,
        false,
        None,
        None,
        saved.option_only == Some(true),
        wait,
        reply_mode,
        moment.as_ref(),
    ))
    .await
    .map(Unaccepted::Replaced)
}

fn give_up(pass: &mut Pass<'_>, row: &JournalEntry, now: i64) -> Result<(), ErrorBody> {
    pass.row.as_mut().expect("active row").outcome = Some(Outcome::Superseded);
    pass.observe_wait_clock()?;
    pass.acknowledge(row, Outcome::Superseded, None, None, None, now)
}
