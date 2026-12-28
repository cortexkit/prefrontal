//! A live tool change spends one immediate refresh attempt for this head and
//! definition while the same plan stays applied. A later plan can bring the old
//! definition back, and the same change is then a new one.

use super::*;
use crate::fetch_plan::{head_selection::applied_head_plan_generation, plan::FetchPlan};
use cortexkit_role_llm_runner::live::ToolChanged;
use cortexkit_role_tool_provider::{
    call::VersionedSchemaPin,
    catalog::{is_schema_digest, schema_digest, ToolVersion},
};

fn serves_tool(plan: &Value, change: &ToolChanged) -> bool {
    let has_item = plan["tool_items"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|item| item["provider"] == change.provider);
    has_item
        && plan["composition"]["providers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|provider| provider["provider"] == change.provider)
            .flat_map(|provider| provider["tools"].as_array().into_iter().flatten())
            .any(|tool| tool["name"] == change.tool)
}

fn matches_current(definition: &Value, change: &ToolChanged) -> bool {
    if definition["module"] != change.provider {
        return false;
    }
    let Some(digest) = crate::fetch_plan::tool_definitions::input_schema(definition)
        .and_then(|schema| schema_digest(schema).ok())
    else {
        return false;
    };
    match VersionedSchemaPin::parse(&change.current) {
        Ok(VersionedSchemaPin::Tp2(pin)) => {
            pin.tool == change.tool
                && pin.schema_digest == digest
                && definition["version"]
                    .as_str()
                    .and_then(|version| version.parse::<ToolVersion>().ok())
                    .is_some_and(|version| version.major == pin.major)
        }
        // A legacy tp1 pin's semantics number is not kept in the tool definition,
        // so it matches on the tool name and schema digest, as a bare digest does.
        Ok(VersionedSchemaPin::Tp1(pin)) => pin.tool == change.tool && pin.schema_digest == digest,
        Ok(_) => false,
        Err(_) => digest == change.current,
    }
}

pub enum Prepared {
    Skip,
    /// Resolve an uncertain earlier send before checking the applied plan.
    SettleFirst(RunnerHeadBinding),
    Compose(Marked),
}

fn attempted(state: &HeadState, key: &str) -> bool {
    let applied = state.observed_applied_generation().to_string();
    state
        .details
        .schema_change_attempts
        .as_ref()
        .and_then(|attempts| attempts.get(key)?.as_ref())
        == Some(&applied)
}

/// Attempts made under an earlier applied plan no longer count, so drop them.
fn record_attempt(state: &mut HeadState, key: &str) {
    let applied = Some(state.observed_applied_generation().to_string());
    let attempts = state
        .details
        .schema_change_attempts
        .get_or_insert_with(Default::default);
    attempts.retain(|_, generation| *generation == applied);
    attempts.insert(key.to_owned(), applied);
}

/// The refresh reads the runner's baseline before it sends, and can learn there
/// that an earlier plan was applied in the meantime. The attempt was made under
/// that plan. Without this, a repeated notice would send the change again.
fn keep_attempt(store: &AlfonsoCoreStore, marked: &Marked) -> Result<(), ErrorBody> {
    let Some(binding) = store
        .runner_head_binding(&marked.binding.agent_id)
        .map_err(error)?
        .filter(|binding| same_incarnation(binding, &marked.binding))
    else {
        return Ok(());
    };
    let state = head_for(store, &binding)?.state;
    if !attempted(&state, &marked.attempt_key) {
        let mut next = state.clone();
        record_attempt(&mut next, &marked.attempt_key);
        store
            .record_typed_runner_head_state(&binding, &state, &next, None, crate::clock::now_ms())
            .map_err(error)?;
    }
    Ok(())
}

/// Compare these rows again before publishing the plan composed outside the lock.
pub struct Marked {
    pub binding: RunnerHeadBinding,
    state: TypedHead,
    app_server: Option<crate::fetch_plan::app_server::State>,
    attempt_key: String,
}

/// The caller holds the head's refresh lock. Record the attempt before catalog
/// or runner I/O so that a failure or a replay cannot keep refreshing the head.
pub fn prepare(
    store: &AlfonsoCoreStore,
    observed: &RunnerHeadBinding,
    change: &ToolChanged,
) -> Result<Prepared, ErrorBody> {
    if !is_schema_digest(&change.current)
        && !VersionedSchemaPin::parse(&change.current).is_ok_and(|pin| pin.tool() == change.tool)
    {
        return Ok(Prepared::Skip);
    }
    let Some(binding) = store
        .runner_head_binding(&observed.agent_id)
        .map_err(error)?
        .filter(|binding| binding.adopted_at_ms.is_some() && same_incarnation(binding, observed))
    else {
        return Ok(Prepared::Skip);
    };
    if scope_parking::parked(store, &binding.agent_id)? {
        return Ok(Prepared::Skip);
    }
    let state = head_for(store, &binding)?;
    let attempt_key = format!("{}/{}@{}", change.provider, change.tool, change.current);
    if attempted(&state.state, &attempt_key) {
        return Ok(Prepared::Skip);
    }
    if state
        .state
        .reservation
        .as_ref()
        .is_some_and(|reservation| reservation.outcome == Outcome::Unknown)
    {
        return Ok(Prepared::SettleFirst(binding));
    }
    let (applied, generation) = applied_head_plan_generation(store, &binding).map_err(error)?;
    if !serves_tool(&applied, change)
        || store
            .runner_head_tool_snapshot(&binding.agent_id, generation)
            .map_err(error)?
            .and_then(|mut tools| tools.remove(&change.tool))
            .is_some_and(|definition| matches_current(&definition, change))
    {
        return Ok(Prepared::Skip);
    }

    let mut next = state.state.clone();
    record_attempt(&mut next, &attempt_key);
    let app_server = store
        .typed_runner_head_app_server(&binding)
        .map_err(error)?;
    if !store
        .record_typed_runner_head_state(&binding, &state.state, &next, None, crate::clock::now_ms())
        .map_err(error)?
    {
        return Err(stale_binding());
    }
    Ok(Prepared::Compose(Marked {
        state: head_for(store, &binding)?,
        binding,
        app_server,
        attempt_key,
    }))
}

/// Send only if the binding and plan state still match the marked inputs.
/// The caller holds the head's refresh lock.
pub async fn apply_composed(
    store: &AlfonsoCoreStore,
    marked: &Marked,
    change: &ToolChanged,
    port: &dyn RunnerHeadPort,
    plan: &FetchPlan,
) -> Result<bool, ErrorBody> {
    let agent_id = &marked.binding.agent_id;
    let binding = store.runner_head_binding(agent_id).map_err(error)?;
    let state = store.typed_runner_head(agent_id).map_err(error)?;
    let app_server = store
        .typed_runner_head_app_server(&marked.binding)
        .map_err(error)?;
    if binding.as_ref() != Some(&marked.binding)
        || state.as_ref() != Some(&marked.state)
        || app_server != marked.app_server
    {
        // No plan was sent. Drop the attempt so a later tool_changed notice can
        // refresh against the new head state.
        if let (Some(binding), Some(state)) = (
            binding.filter(|binding| same_incarnation(binding, &marked.binding)),
            state,
        ) {
            let mut next = state.state.clone();
            if let Some(attempts) = next.details.schema_change_attempts.as_mut() {
                if attempts.remove(&marked.attempt_key).is_some() {
                    if attempts.is_empty() {
                        next.details.schema_change_attempts = None;
                    }
                    store
                        .record_typed_runner_head_state(
                            &binding,
                            &state.state,
                            &next,
                            None,
                            crate::clock::now_ms(),
                        )
                        .map_err(error)?;
                }
            }
        }
        return Ok(false);
    }
    if !declares_tool_versions(port)
        || !serves_tool(&plan.value, change)
        || !plan
            .tool_definitions
            .get(&change.tool)
            .is_some_and(|definition| matches_current(definition, change))
    {
        return Ok(false);
    }
    let result = refresh_inner(
        store,
        &marked.binding,
        port,
        Some(&plan.value),
        Some(plan),
        Some(Policy::Immediately),
        false,
        crate::clock::now_ms(),
        false,
        false,
        false,
        None,
        Some(&change.provider),
        false,
        PlanWait::FreePoints,
        ReplyMode::Full,
        None,
    )
    .await;
    keep_attempt(store, marked)?;
    let outcome = result?.into_reply();
    Ok(outcome.status["outcome"] == "accepted" && outcome.status["policy"] == "immediately")
}
