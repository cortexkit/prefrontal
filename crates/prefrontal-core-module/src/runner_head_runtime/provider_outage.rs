//! When a head goes on after a provider that was overloaded or out of reach ended its turn.
//!
//! The runner has already repeated the request for about a minute by then, and nothing else wakes
//! the head once the provider is back. So core lets it try again, at a pace that slows down.

use super::RunnerHeadSubscription;
use cortexkit_role_llm_runner::errors;
use prefrontal_core_store::runner_head::{RunnerHeadObservation, RunnerHeadOutage};
use serde_json::Value;

const MINUTE_MS: i64 = 60_000;
/// The waits before each try. The last one repeats.
const TRY_AFTER_MS: [i64; 4] = [
    5 * MINUTE_MS,
    15 * MINUTE_MS,
    30 * MINUTE_MS,
    60 * MINUTE_MS,
];
/// How long the tries go on, without the time that the computer slept.
const LIMIT_MS: i64 = 12 * 60 * MINUTE_MS;
/// An end that was recorded longer ago than this is no news. Without the bound, the first start
/// of a version that knows these tries would wake every chat whose last turn once ended this way.
const FRESH_END_MS: i64 = 10 * MINUTE_MS;

/// Whether `error` ended the turn for a reason that may clear by itself. The runner contract names
/// that by the error's class. A wait for an account or for a free place has a class of the same
/// name but its own rules, and so does a withdrawn model list. A head read can come before the
/// error's code, and then it doesn't say yet which of them it is.
pub(super) fn ended_turn(error: Option<&Value>) -> bool {
    error.is_some_and(|error| {
        error["class"] == errors::TRANSIENT
            && error["provider_code"].as_str().is_some_and(|code| {
                !code.is_empty() && !errors::is_wait(code) && code != errors::CATALOG_WITHDRAWN
            })
    })
}

impl RunnerHeadSubscription {
    /// When to try again after `run`, or `None` once the outage has lasted too long. It counts the
    /// try, so ask once per run.
    pub(super) fn next_outage_try(
        &self,
        reading: &mut RunnerHeadObservation,
        run: &str,
        now: i64,
    ) -> Result<Option<i64>, String> {
        if super::turn_failures::matches_recorded_turn(reading, run)
            && reading
                .last_turn_end_ms
                .is_none_or(|at| now.saturating_sub(at) > FRESH_END_MS)
        {
            return Ok(None);
        }
        let runtime = self.runtime()?;
        let outage = reading.outage.get_or_insert(RunnerHeadOutage {
            since_ms: now,
            tries: 0,
        });
        if runtime.work.awake.awake_between(outage.since_ms, now) >= LIMIT_MS {
            return Ok(None);
        }
        let step = (outage.tries as usize).min(TRY_AFTER_MS.len() - 1);
        outage.tries = outage.tries.saturating_add(1);
        Ok(Some(now.saturating_add(TRY_AFTER_MS[step])))
    }
}
