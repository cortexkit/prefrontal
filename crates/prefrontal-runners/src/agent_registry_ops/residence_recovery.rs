use super::{now_ms, recover_flip, registry_error, RegistryOpError, ResidenceEnvironment};
use prefrontal_core_store::agent_registry::ResidenceFlipRow;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use std::ops::Deref;

const PREPARED_DEADLINE_MS: i64 = 10 * 60_000;
const FIRST_RETRY_MS: i64 = 30_000;
const DEADLINE_STATUS: &str = "prepared_deadline_exceeded";

pub fn recover_residence_work<T: ResidenceEnvironment, P: Deref<Target = T>>(
    store: &AlfonsoCoreStore,
    build_environment: impl FnOnce() -> Option<P>,
) -> Result<usize, RegistryOpError> {
    recover_at(store, build_environment, now_ms())
}

fn recover_at<T: ResidenceEnvironment, P: Deref<Target = T>>(
    store: &AlfonsoCoreStore,
    build_environment: impl FnOnce() -> Option<P>,
    now: i64,
) -> Result<usize, RegistryOpError> {
    let mut recovered = store
        .expire_agent_deliveries(now)
        .map_err(registry_error)?
        .len();
    let mut build_environment = Some(build_environment);
    let mut environment = None;
    for flip in store
        .list_nonterminal_residence_flips()
        .map_err(registry_error)?
    {
        if let Some(saved) = expire_prepared(store, &flip, now)? {
            recovered += usize::from(saved.terminal_status.as_deref() == Some(DEADLINE_STATUS));
            continue;
        }
        if flip.phase == "prepared" && !probe_due(&flip, now) {
            continue;
        }
        if let Some(build) = build_environment.take() {
            environment = build();
        }
        let Some(environment) = environment.as_deref() else {
            continue;
        };
        match recover_flip(store, environment, flip.clone()) {
            Ok(_) => recovered += 1,
            Err(error) if flip.phase == "prepared" && error.code == "source_active" => {
                let saved = fail_prepared(
                    store,
                    &flip,
                    error.code,
                    json!({ "code": error.code, "message": error.message }),
                    now,
                )?;
                recovered += usize::from(saved.terminal_status.as_deref() == Some(error.code));
            }
            Err(_) => {}
        }
    }
    Ok(recovered)
}

pub(super) fn expire_prepared(
    store: &AlfonsoCoreStore,
    flip: &ResidenceFlipRow,
    now: i64,
) -> Result<Option<ResidenceFlipRow>, RegistryOpError> {
    if flip.phase != "prepared" || now < flip.started_at_ms.saturating_add(PREPARED_DEADLINE_MS) {
        return Ok(None);
    }
    // A live destination does not prove that the source has stopped or has
    // no tail to preserve. Leave the residence pointer untouched.
    fail_prepared(
        store,
        flip,
        DEADLINE_STATUS,
        json!({ "code": DEADLINE_STATUS }),
        now,
    )
    .map(Some)
}

fn probe_due(flip: &ResidenceFlipRow, now: i64) -> bool {
    // A known active source is not an unreachable probe. Keep the next-pass
    // recheck that can fail the flip immediately if the run is still active.
    if matches!(
        flip.last_refusal_code.as_deref(),
        None | Some("source_active")
    ) {
        return true;
    }
    // Measure the retry ramp from the first preparation, not the last pass.
    // Both timestamps survive restart; no counter or migration is needed.
    let age = flip.updated_at_ms.saturating_sub(flip.started_at_ms);
    let delay = if age >= 3 * FIRST_RETRY_MS {
        4 * FIRST_RETRY_MS
    } else if age >= FIRST_RETRY_MS {
        2 * FIRST_RETRY_MS
    } else {
        FIRST_RETRY_MS
    };
    now >= flip.updated_at_ms.saturating_add(delay)
}

fn fail_prepared(
    store: &AlfonsoCoreStore,
    flip: &ResidenceFlipRow,
    status: &str,
    payload: Value,
    now: i64,
) -> Result<ResidenceFlipRow, RegistryOpError> {
    let payload = prefrontal_core::rfc8785::canonical_json(&payload).map_err(|error| {
        RegistryOpError::storage(format!("encode terminal flip status: {error}"))
    })?;
    store
        .terminalize_prepared_residence_flip(
            &flip.agent_id,
            &flip.flip_id,
            "failed",
            status,
            Some(&payload),
            None,
            now,
        )
        .map_err(registry_error)
}

#[cfg(test)]
mod tests;
