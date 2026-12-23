use super::{
    error, head_for, AlfonsoCoreStore, ErrorBody, HeadState, RunnerHeadBinding, Value,
    PREFRONTAL_MODULE_ID,
};
use prefrontal_core_store::runner_head_typed::{conversion::ConversionState, ScopePark};
use std::future::Future;

pub static SCOPE_RETURNED: tokio::sync::Notify = tokio::sync::Notify::const_new();
static RETURNED_HEADS: std::sync::Mutex<std::collections::BTreeSet<String>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

pub fn take_returned_heads() -> std::collections::BTreeSet<String> {
    std::mem::take(&mut *RETURNED_HEADS.lock().unwrap())
}

#[derive(Debug, PartialEq)]
pub(super) struct ScopeEvidence {
    scope: Option<(String, u64)>,
    latest_started_run: Option<String>,
}

impl ScopeEvidence {
    // Sample before the fetch: registration or a run start during the request
    // must be able to wake the refresh that this refusal parks.
    pub(super) fn read(store: &AlfonsoCoreStore, agent_id: &str) -> Result<Self, ErrorBody> {
        Ok(Self {
            scope: store
                .session_scope_for_agent(agent_id)
                .map_err(error)?
                .filter(|row| row.removed_at.is_none())
                .map(|row| (row.scope_ref, row.scope_epoch)),
            latest_started_run: store
                .runner_head_observation(agent_id)
                .map_err(error)?
                .latest_started_run,
        })
    }

    fn returned(&self, current: &Self, held: impl FnOnce(&str, u64) -> bool) -> bool {
        (current.latest_started_run.is_some()
            && current.latest_started_run != self.latest_started_run)
            || (current.scope != self.scope
                && current
                    .scope
                    .as_ref()
                    .is_some_and(|(scope, epoch)| held(scope, *epoch)))
    }
}

pub fn is_scope_fetch_refusal(error: &ErrorBody) -> bool {
    if error.code != "fetch_unavailable" {
        return false;
    }
    error.detail.as_ref().is_some_and(|detail| {
        detail["reason"] == "refused"
            && matches!(
                detail["provider_code"].as_str(),
                Some("scope_not_live" | "scope_ended" | "scope_changed" | "scope_unknown")
            )
    })
}

fn has_returned(
    store: &AlfonsoCoreStore,
    agent: &str,
    parked_at: &ScopeEvidence,
) -> Result<bool, ErrorBody> {
    let current = ScopeEvidence::read(store, agent)?;
    Ok(parked_at.returned(&current, |scope, epoch| {
        crate::scope_owner::current_scope_owner()
            .is_some_and(|owner| owner.synced_view().borrow().scopes.get(scope) == Some(&epoch))
    }))
}

fn park_status(store: &AlfonsoCoreStore, agent: &str) -> Result<Option<bool>, ErrorBody> {
    let Some(park) = store
        .typed_runner_head(agent)
        .map_err(error)?
        .and_then(|head| head.state.details.scope_park)
    else {
        return Ok(None);
    };
    let parked_at = ScopeEvidence {
        scope: park.scope,
        latest_started_run: park.latest_started_run,
    };
    has_returned(store, agent, &parked_at).map(|returned| Some(!returned))
}

pub fn parked(store: &AlfonsoCoreStore, agent: &str) -> Result<bool, ErrorBody> {
    Ok(park_status(store, agent)? == Some(true))
}

/// The caller holds the head lock; a parked pass never polls the runner or providers.
pub async fn run_automatic<T>(
    store: &AlfonsoCoreStore,
    agent: &str,
    refresh: impl Future<Output = Result<T, ErrorBody>>,
) -> Result<Option<T>, ErrorBody> {
    if store.runner_head_conversion_state(agent).map_err(error)? == Some(ConversionState::Blocked) {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: runner-head refresh agent_id={agent:?} refresh_attempted=false action=skipped reason=runner_head_conversion_blocked: the stored plan state could not be converted, so the agent keeps its current plan");
        return Ok(None);
    }
    match park_status(store, agent)? {
        Some(true) => return Ok(None),
        Some(false) => {
            if let Some(binding) = store.runner_head_binding(agent).map_err(error)? {
                let head = head_for(store, &binding)?;
                let mut next = head.state.clone();
                next.details.scope_park = None;
                store
                    .record_typed_runner_head_state(
                        &binding,
                        &head.state,
                        &next,
                        None,
                        crate::clock::now_ms(),
                    )
                    .map_err(error)?;
            }
        }
        None => {}
    }
    refresh.await.map(Some)
}

pub fn wake_if_ready(store: &AlfonsoCoreStore, agent: &str) {
    if matches!(park_status(store, agent), Ok(Some(false))) {
        RETURNED_HEADS.lock().unwrap().insert(agent.into());
        SCOPE_RETURNED.notify_one();
    }
}

pub(super) fn update(
    state: &mut HeadState,
    before_fetch: ScopeEvidence,
    reply: &Result<Value, ErrorBody>,
) -> bool {
    match reply {
        Ok(_) => {
            state.details.scope_park = None;
        }
        Err(refusal) if is_scope_fetch_refusal(refusal) => {
            let evidence = Some(ScopePark {
                scope: before_fetch.scope,
                latest_started_run: before_fetch.latest_started_run,
            });
            let newly_parked = state.details.scope_park != evidence;
            state.details.scope_park = evidence;
            return newly_parked;
        }
        _ => {}
    }
    false
}

pub(super) fn log_parked(binding: &RunnerHeadBinding, result: &Result<Value, ErrorBody>) {
    let Err(error) = result else { return };
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] WARN: runner-head refresh agent_id={:?} refresh_attempted=true action=parked reason={:?} detail={}: the head's session scope isn't live, so automatic plan refreshes stop until the scope registers again or the head starts a run; an operator refresh still tries once",
        binding.agent_id,
        error.code,
        error.detail.as_ref().unwrap_or(&Value::Null),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refresh_scope_park_requires_daemon_acceptance_of_a_new_epoch() {
        let parked = ScopeEvidence {
            scope: Some(("head".into(), 4)),
            latest_started_run: None,
        };
        let staged = ScopeEvidence {
            scope: Some(("head".into(), 5)),
            latest_started_run: None,
        };
        assert!(!parked.returned(&parked, |_, _| true));
        assert!(!parked.returned(&staged, |_, epoch| epoch == 4));
        assert!(parked.returned(&staged, |scope, epoch| scope == "head" && epoch == 5));
    }
}
