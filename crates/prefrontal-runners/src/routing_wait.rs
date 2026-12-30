//! Routing refusals postpone the same request, not the selected model's health.

#[path = "routing_selection_readiness.rs"]
mod selection_readiness;
pub(crate) use selection_readiness::is_reason as selection_readiness_reason;
pub use selection_readiness::{CATALOG_WITHDRAWN, PROJECT_SETTINGS, ROUTING_NOT_READY};

use crate::llm_runner_consumer::run_awaits::LlmRunnerRunAwaits;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
#[cfg(test)]
mod broca_samples {
    use super::*;

    #[test]
    fn runner_length_refusal_is_not_an_account_wait() {
        let body = crate::llm_runner_consumer::runner_length_refusal_tests::sample();
        let error = &body["error"];
        assert!(mason_run_wait(error, None, 1_000).is_none());
        assert!(!terminal_account_limit(error));
        // Send refusals have an outer code, unlike run.status errors. Check the
        // shared code discriminator without presenting the capture as a send reply.
        assert!(refusal_account_wait(
            error["provider_code"].as_str().unwrap(),
            Some(error),
            1_000,
            0
        )
        .is_none());
    }

    #[test]
    fn broca_samples_concurrency_runner_account_wait() {
        let body = crate::broca_refusal_samples::CONCURRENCY.body();
        let now = 1_794_700_000_000;
        let reset = 1_794_700_030_000;
        let code = body["code"].as_str().unwrap();
        let send = refusal_account_wait(code, body.get("detail"), now, 0);
        let resume = mason_run_wait(&body, None, now);
        let bounded = RoutingWait::account(code, body.get("detail"), now, now + 60_000, 0);
        assert_eq!(bounded.as_ref().map(|wait| wait.retry_at), Some(reset));
        assert_eq!(
            send.as_ref().map(|wait| wait.retry_at),
            Some(reset),
            "creating send: {send:?}"
        );
        assert_eq!(
            resume.as_ref().map(|wait| wait.retry_at),
            Some(reset),
            "resume: {resume:?}"
        );
    }

    #[test]
    fn broca_samples_concurrency_timing_and_reason_boundaries() {
        let body = crate::broca_refusal_samples::CONCURRENCY.body();
        let now = 1_794_700_000_000 - 60_000;
        let detail = body.get("detail").unwrap();
        let wait = refusal_account_wait("account_selection_refused", Some(detail), now, 0).unwrap();
        assert_eq!(
            wait.retry_at, 1_794_700_030_000,
            "reset wins over the shorter relative delay"
        );
        let mut no_reset = detail.clone();
        no_reset.as_object_mut().unwrap().remove("resets_at_ms");
        no_reset["routing_detail"]
            .as_object_mut()
            .unwrap()
            .remove("reset_at_ms");
        assert_eq!(
            refusal_account_wait("account_selection_refused", Some(&no_reset), now, 0)
                .unwrap()
                .retry_at,
            now + 30_000
        );
        for reason in [
            "no_eligible_route",
            "account_not_authorized",
            "unknown_reason",
        ] {
            let mut other = body.clone();
            other["detail"]["routing_detail"]["reason"] = json!(reason);
            assert!(
                refusal_account_wait("account_selection_refused", other.get("detail"), now, 0)
                    .is_none()
            );
            assert!(mason_run_wait(&other, None, now).is_none());
        }
        assert!(refusal_account_wait("session_unconverted", Some(detail), now, 0).is_none());
    }

    #[test]
    fn terminal_concurrency_full_prefers_the_absolute_reset_over_other_hints() {
        let now = 1_000;
        let error = json!({"provider_code":"concurrency_full", "class":"permanent",
            "resets_at_ms":60_000, "retry_after_secs":1});
        let awaits = LlmRunnerRunAwaits {
            party: "caller".into(),
            reason: None,
            since_ms: 1_000,
            next_ms: Some(30_000),
            deadline_ms: None,
        };
        let wait = mason_run_wait(&error, Some(&awaits), now).unwrap();
        assert_eq!(wait.reason, CONCURRENCY_FULL);
        assert_eq!(wait.retry_at, 60_000);
        assert_eq!(wait.provider_resets_at_ms, Some(60_000));
    }

    #[test]
    fn each_wait_with_words_of_its_own_names_them_in_its_cause() {
        let words = |reason: &str| {
            let cause = prefrontal_core::causes::task::task_waits_for_model(reason);
            serde_json::to_value(cause).unwrap()["values"]["waits_for"].clone()
        };
        for reason in [PAID_CHOICE, CONCURRENCY_FULL, ROUTING_OUTAGE] {
            assert_eq!(words(reason), reason);
        }
        assert_eq!(words("no_route"), Value::Null);
    }
}

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Long enough for routing's default fifteen-minute short hold, but finite even
/// when the allocator remains unavailable. A caller's shorter deadline wins.
pub const MAX_ROUTING_WAIT_MS: i64 = 30 * 60_000;

/// Bound on waiting for capacity before a send is admitted, not on the run it starts.
pub fn admission_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + std::time::Duration::from_millis(MAX_ROUTING_WAIT_MS as u64)
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

/// The older route.select's code for a selection the allocator cannot make
/// right now. routing/v1 names the same condition
/// `account_selection_unavailable` ([`RefusalCode::AccountSelectionUnavailable`]).
const SELECTION_UNAVAILABLE: &str = "selection_unavailable";

/// Broca's code for a run that ended on a named account's quota or billing
/// limit. It is Broca's, not routing's, so routing/v1's codes do not name it.
const ACCOUNT_LIMIT_EXHAUSTED: &str = "account_limit_exhausted";

/// Broca's refusal of a send because routing would not choose a provider
/// account for it. `detail.class` says whether routing may choose one later.
const ACCOUNT_SELECTION_REFUSED: &str = "account_selection_refused";

/// The older route.select's code for a selection every route's quota or
/// cooldown wall blocks.
const QUOTA_OR_COOLDOWN_EXHAUSTED: &str = "quota_or_cooldown_exhausted";

/// What follows the refusal code in the message of a spent routing wait
/// ([`RoutingWait::expired_json`], [`retry_read`]).
const WAIT_CAP_REACHED: &str = ": routing wait cap reached";

/// routing/v1's `no_route` reason when every eligible account of the adequate
/// routes is running as many calls as its concurrency cap allows. Routing names
/// when a slot frees (`detail.reset_at_ms`), so core waits for that time and
/// selects again instead of failing the work. A wait for it is recorded under
/// this reason, not the outer `no_route`, so stored waits name what they wait on.
pub const CONCURRENCY_FULL: &str = "concurrency_full";
pub const ROUTING_OUTAGE: &str = "routing_outage";
pub const ROUTING_OUTAGE_LIMIT_MS: i64 = 15 * 60_000;
/// The reason of a launch that only a pay-per-use key could run while the person hasn't said
/// yet whether it may be used.
pub const PAID_CHOICE: &str = "paid_choice";

pub struct LaunchRoutingWait {
    pub reason: String,
    pub since_ms: i64,
    pub next_try_at_ms: Option<i64>,
    pub evidence: Option<String>,
}

/// A durable hold only describes a launch that has not created a session yet.
pub fn launch_routing_wait(
    task: &prefrontal_core::manager::ManagerTaskRecord,
) -> Option<LaunchRoutingWait> {
    if task.task_state.as_deref() != Some("pending")
        || task.session_id.is_some()
        || task.started_at.is_some()
        || task.finalized_at.is_some()
        || task.recovery_state == "terminal"
    {
        return None;
    }
    let progress: Value = serde_json::from_str(task.progress_json.as_deref()?).ok()?;
    let hold = &progress["masonAccountLaunchWait"];
    Some(LaunchRoutingWait {
        reason: hold["wait"]["reason"].as_str()?.to_owned(),
        since_ms: hold["since"].as_i64().unwrap_or(task.time_created),
        next_try_at_ms: hold["wait"]["retry_at"].as_i64(),
        evidence: hold["params"]["_routing_launch_error"]
            .as_str()
            .map(str::to_owned),
    })
}

pub fn is_routing_outage(error: &str) -> bool {
    outage_since(error).is_some()
}

/// Since when Routing hasn't answered, if `error` says that.
pub fn outage_since(error: &str) -> Option<i64> {
    let refusal = crate::routing_cooldown::v1_select_refusal(error)?;
    crate::routing_cooldown::routing_outage_since(&refusal)
}

pub fn held_routing_readiness(
    task: &prefrontal_core::manager::ManagerTaskRecord,
) -> Option<RoutingWait> {
    if task.finalized_at.is_some() || task.session_id.is_some() {
        return None;
    }
    let progress: Value = serde_json::from_str(task.progress_json.as_deref()?).ok()?;
    let wait: RoutingWait =
        serde_json::from_value(progress["masonAccountLaunchWait"]["wait"].clone()).ok()?;
    (wait.reason == ROUTING_OUTAGE || wait.is_selection_readiness_wait()).then_some(wait)
}

/// When a routing/v1 refusal that is a capacity wait ends: the reset the pinned
/// routing contract reads from it ([`Refusal::wait_until_ms`]), for a refusal
/// whose `detail.reason` is [`CONCURRENCY_FULL`]. `None` for every other refusal,
/// and for a capacity refusal that names no reset.
///
/// [`Refusal::wait_until_ms`]: cortexkit_role_routing::errors::Refusal::wait_until_ms
pub fn concurrency_full_reset(refusal: &cortexkit_role_routing::errors::Refusal) -> Option<i64> {
    if refusal.detail.get("reason").and_then(Value::as_str) != Some(CONCURRENCY_FULL) {
        return None;
    }
    refusal
        .wait_until_ms()
        .map(|at| i64::try_from(at).unwrap_or(i64::MAX))
}

/// [`concurrency_full_reset`] for a selection error that carries routing's typed
/// refusal ([`crate::routing_cooldown::v1_select_refusal`]).
pub fn concurrency_full_error_reset(error: &str) -> Option<i64> {
    crate::routing_cooldown::v1_select_refusal(error)
        .as_ref()
        .and_then(concurrency_full_reset)
}

/// Absolute reset of a terminal runner capacity error, not a selection refusal.
pub fn terminal_concurrency_full_reset(error: &Value) -> Option<i64> {
    let code = ["provider_code", "providerCode", "code"]
        .into_iter()
        .find_map(|key| error[key].as_str())?;
    if code != CONCURRENCY_FULL {
        return None;
    }
    error["resets_at_ms"]
        .as_u64()
        .map(|reset| i64::try_from(reset).unwrap_or(i64::MAX))
}

/// Whether `code` is one of routing's account refusals, decided by its typed
/// [`RefusalCode`], or one of the two account codes routing/v1 does not name
/// (the older op's `selection_unavailable`, Broca's `account_limit_exhausted`).
/// Broca's `account_selection_refused` is not included; [`account_refusal_text`]
/// adds it.
pub fn account_refusal_code(code: &str) -> bool {
    use cortexkit_role_routing::errors::RefusalCode;
    match RefusalCode::parse(code) {
        RefusalCode::AccountHold
        | RefusalCode::AccountPoolExhausted
        | RefusalCode::AccountPoolReserveLimited
        | RefusalCode::AccountQuotaUnknown
        | RefusalCode::AccountSelectionUnavailable => true,
        _ => code == SELECTION_UNAVAILABLE || code == ACCOUNT_LIMIT_EXHAUSTED,
    }
}

/// Account availability is infrastructure, not a failed mason attempt. Keep its
/// clock separate from bounded consult and research sends, which retain their
/// caller's deadline.
///
/// This reads routing's own selection refusals (route.select), whose `detail.class`
/// belongs to routing's contract. A runner's refusal of a send goes through
/// [`refusal_account_wait`] instead, where no `detail` member decides whether to wait.
pub fn mason_account_wait(
    code: &str,
    detail: Option<&Value>,
    now: i64,
    failures: i64,
) -> Option<RoutingWait> {
    if detail.is_some_and(|detail| detail["class"] == "permanent") {
        return None;
    }
    let reason = if account_availability_code(code) {
        code
    } else if code == ACCOUNT_SELECTION_REFUSED {
        match nested_routing_code(detail) {
            Some(code) if account_availability_code(code) => code,
            None if detail.is_some_and(|detail| detail["class"] == "transient") => {
                ACCOUNT_SELECTION_REFUSED
            }
            _ => return None,
        }
    } else {
        return None;
    };
    Some(mason_wait_timing(reason, detail, now, failures))
}

/// The account wait for a runner's refusal of a send, or `None` when the refusal's outer
/// code is not a work hold ([`crate::llm_runner_consumer::refusal_rule::wait_refusal_code`]).
/// The outer code alone decides whether to hold; `detail.class` does not. Once it is a hold,
/// the nested `routing_code` of an `account_selection_refused` names which wait it is,
/// and the retry hints and reset times set when it ends. An `account_selection_refused`
/// whose nested code names no account condition is still retried, on the refused-send
/// backoff rather than an account wait.
pub fn refusal_account_wait(
    code: &str,
    detail: Option<&Value>,
    now: i64,
    failures: i64,
) -> Option<RoutingWait> {
    if !crate::llm_runner_consumer::refusal_rule::wait_refusal_code(code) {
        return None;
    }
    if let Some(wait) = runner_concurrency_wait(code, detail, now, failures) {
        return Some(wait);
    }
    if code == ACCOUNT_SELECTION_REFUSED {
        if let Some(reset) = detail.and_then(ordered_admission_reset) {
            let wait = wait_for_account_reset(code, reset, now, failures);
            return Some(without_pool_recheck_as_reset(wait, detail));
        }
    }
    let reason = if account_availability_code(code) {
        code
    } else if code == ACCOUNT_SELECTION_REFUSED {
        match nested_routing_code(detail) {
            Some(code) if account_availability_code(code) || account_refusal_code(code) => code,
            None => ACCOUNT_SELECTION_REFUSED,
            Some(_) => return None,
        }
    } else {
        return None;
    };
    let wait = mason_wait_timing(reason, detail, now, failures);
    Some(without_pool_recheck_as_reset(wait, detail))
}

fn without_pool_recheck_as_reset(mut wait: RoutingWait, detail: Option<&Value>) -> RoutingWait {
    const POOL_EXHAUSTED: &str = "account_pool_exhausted";
    if wait.reason == POOL_EXHAUSTED
        || nested_routing_code(detail) == Some(POOL_EXHAUSTED)
        || detail.is_some_and(|detail| {
            ["/routing_detail/code", "/detail/routing_detail/code"]
                .iter()
                .any(|path| detail.pointer(path).and_then(Value::as_str) == Some(POOL_EXHAUSTED))
        })
    {
        // Keep the admission clock. Routing's pool refusal does not establish
        // a provider refill time, even when Broca copies it into resets_at_ms.
        wait.provider_resets_at_ms = None;
        wait.provider_gave_no_reset = false;
    }
    wait
}

/// The runner may use the capacity code directly or wrap routing's `no_route`
/// in an account refusal. Other `no_route` reasons do not name a slot wait.
fn runner_concurrency_wait(
    code: &str,
    detail: Option<&Value>,
    now: i64,
    failures: i64,
) -> Option<RoutingWait> {
    let detail = detail.unwrap_or(&Value::Null);
    let reset = if code == CONCURRENCY_FULL {
        detail["resets_at_ms"].as_i64()
    } else if code == ACCOUNT_SELECTION_REFUSED
        && detail["routing_detail"]["reason"] == CONCURRENCY_FULL
    {
        detail["routing_detail"]["reset_at_ms"]
            .as_i64()
            .or_else(|| detail["resets_at_ms"].as_i64())
    } else {
        return None;
    };
    Some(concurrency_wait_timing(detail, reset, now, failures))
}

/// A failed ordered submission carries the admission code and absolute reset,
/// but not the original routing reason. It has not delivered a turn.
pub fn ordered_admission_reset(error: &Value) -> Option<i64> {
    match error["provider_code"].as_str().or(error["code"].as_str())? {
        CONCURRENCY_FULL => error["resets_at_ms"].as_i64(),
        ACCOUNT_SELECTION_REFUSED if error["class"] == "transient" => {
            let routing = &error["detail"]["routing_detail"];
            (routing["reason"] == CONCURRENCY_FULL)
                .then(|| routing["reset_at_ms"].as_i64())
                .flatten()
                .or_else(|| error["resets_at_ms"].as_i64())
        }
        _ => None,
    }
}

/// A terminal quota error whose same-run continuation found no route. Broca may
/// omit the routing reset, leaving only the provider reset. A caller awaits hint is not a live wait.
pub fn refused_account_continuation_reset(error: &Value) -> Option<i64> {
    (error["class"] == "transient"
        && error["provider_code"] == ACCOUNT_LIMIT_EXHAUSTED
        && error["account_continue"]["routing_code"] == "no_route")
        .then(|| {
            let continuation = &error["account_continue"];
            (continuation["reason"] == CONCURRENCY_FULL)
                .then(|| continuation["until_ms"].as_i64())
                .flatten()
                .or_else(|| error["resets_at_ms"].as_i64())
        })
        .flatten()
}

fn wait_for_account_reset(reason: &str, reset: i64, now: i64, failures: i64) -> RoutingWait {
    let mut wait = concurrency_wait_timing(&Value::Null, Some(reset), now, failures);
    wait.reason = reason.to_owned();
    wait
}

fn concurrency_wait_timing(
    detail: &Value,
    reset: Option<i64>,
    now: i64,
    failures: i64,
) -> RoutingWait {
    let mut wait = mason_wait_timing(CONCURRENCY_FULL, Some(detail), now, failures);
    if let Some(reset) = reset {
        wait.retry_at = if reset > now {
            reset
        } else {
            account_recheck_at(now, i64::MAX, failures)
        };
        wait.provider_resets_at_ms = Some(reset);
        wait.provider_gave_no_reset = false;
    }
    wait
}

/// The account conditions a mason waits out with no deadline of its own.
pub fn account_availability_code(code: &str) -> bool {
    matches!(
        code,
        "account_pool_reserve_limited"
            | "account_pool_exhausted"
            | "accounts_blocked"
            | "account_selection_unavailable"
            | "selection_unavailable"
            | "account_limit_exhausted"
    )
}

/// Routing's own code inside an `account_selection_refused` refusal's detail.
fn nested_routing_code(detail: Option<&Value>) -> Option<&str> {
    detail
        .and_then(|d| d.get("routing_code").or_else(|| d.get("reason")))
        .and_then(Value::as_str)
}

/// When a mason's account wait for `reason` ends: the retry delay the refusal names
/// (`retry_after_secs`, which can be earlier than the walled account's own reset because
/// routing may free another account first), else the reset time, else a doubling
/// re-probe backoff bounded at fifteen minutes. A reset that has already passed
/// uses the shorter account recheck backoff instead of replaying a stale delay.
fn mason_wait_timing(reason: &str, detail: Option<&Value>, now: i64, failures: i64) -> RoutingWait {
    let reset = detail
        .and_then(|d| d.get("reset_at_ms").or_else(|| d.get("resets_at_ms")))
        .and_then(Value::as_i64);
    let delay = detail.and_then(runner_retry_after_ms).or_else(|| {
        detail
            .and_then(|d| d.get("retry_after"))
            .and_then(Value::as_u64)
            .map(|s| i64::try_from(s).unwrap_or(i64::MAX).saturating_mul(1_000))
            .or_else(|| {
                detail
                    .and_then(|d| d.get("retry_after_ms"))
                    .and_then(Value::as_i64)
            })
    });
    let retry_at = if reset.is_some_and(|at| at <= now) {
        account_recheck_at(now, i64::MAX, failures)
    } else {
        delay
            .map(|delay| now.saturating_add(delay))
            .or_else(|| reset.filter(|at| *at > now))
            .unwrap_or_else(|| {
                now.saturating_add(
                    {
                        (2 * 60_000_i64)
                            .saturating_mul(1_i64 << failures.clamp(0, 4))
                            .min(15 * 60_000)
                    }
                    .max(1_000),
                )
            })
    };
    RoutingWait {
        reason: reason.into(),
        refused_probes: failures.saturating_add(1),
        retry_at,
        deadline: i64::MAX,
        provider_gave_no_reset: reset.is_none() && delay.is_none(),
        reading_resets_at_ms: None,
        provider_resets_at_ms: reset,
        pinned_route: None,
        review_hold: None,
    }
}

pub fn mason_selection_wait(error: &str, now: i64, failures: i64) -> Option<RoutingWait> {
    if let Some(refusal) = crate::routing_cooldown::v1_select_refusal(error) {
        if let Some(wait) = selection_readiness::wait(&refusal, now, i64::MAX, failures) {
            return Some(wait);
        }
        let body = serde_json::to_value(&refusal).ok()?;
        // A full concurrency cap is held like an account wait, with no deadline of
        // its own, until routing's reset. It is a selection reason only: a runner's
        // refusal or run error naming it is not classified here.
        if let Some(reset) = concurrency_full_reset(&refusal) {
            return Some(wait_for_account_reset(
                CONCURRENCY_FULL,
                reset,
                now,
                failures,
            ));
        }
        let code = if refusal.code.to_string() == "no_route" {
            body["detail"]["reason"].as_str()
        } else {
            body["code"].as_str()
        };
        return code
            .and_then(|code| mason_account_wait(code, body.get("detail"), now, failures))
            .or_else(|| paid_choice_wait(&refusal, now, failures));
    }
    rendered_refusal_codes(error)
        .into_iter()
        .find_map(|code| mason_account_wait(code, None, now, failures))
}

/// The person's yes or no reaches a held launch through routing's notice of a change. That
/// notice isn't sent again to a core that was off, so the launch also asks from time to time.
fn paid_choice_wait(
    refusal: &cortexkit_role_routing::errors::Refusal,
    now: i64,
    failures: i64,
) -> Option<RoutingWait> {
    refusal.detail.get(PAID_CHOICE)?["plans"]
        .as_array()
        .filter(|plans| !plans.is_empty())?;
    Some(RoutingWait {
        reason: PAID_CHOICE.into(),
        refused_probes: failures.saturating_add(1),
        retry_at: now.saturating_add(ACCOUNT_WAIT_RECHECK_MS),
        deadline: i64::MAX,
        provider_gave_no_reset: false,
        reading_resets_at_ms: None,
        provider_resets_at_ms: None,
        pinned_route: None,
        review_hold: None,
    })
}

pub fn mason_run_wait(
    error: &Value,
    awaits: Option<&LlmRunnerRunAwaits>,
    now: i64,
) -> Option<RoutingWait> {
    let code = error["provider_code"]
        .as_str()
        .or_else(|| error["code"].as_str())?;
    // The capacity code decides whether to wait. Only an awaits record whose
    // party is `caller` can supply a retry time when the error omits its reset.
    if code == CONCURRENCY_FULL {
        let reset = error["resets_at_ms"]
            .as_u64()
            .or_else(|| awaits.filter(|wait| wait.party == "caller")?.next_ms)
            .map(|at| i64::try_from(at).unwrap_or(i64::MAX));
        return Some(concurrency_wait_timing(error, reset, now, 0));
    }
    if error["class"] == "permanent" || error["detail"]["class"] == "permanent" {
        return None;
    }
    if let Some(wait) = runner_concurrency_wait(code, error.get("detail"), now, 0) {
        return Some(wait);
    }
    if let Some(reset) =
        ordered_admission_reset(error).or_else(|| refused_account_continuation_reset(error))
    {
        let wait = wait_for_account_reset(code, reset, now, 0);
        return Some(without_pool_recheck_as_reset(wait, Some(error)));
    }
    mason_account_wait(code, error.get("detail").or(Some(error)), now, 0).or_else(|| {
        if code != ACCOUNT_SELECTION_REFUSED {
            return None;
        }
        let message = error["message"].as_str()?;
        rendered_refusal_codes(message)
            .into_iter()
            .find_map(|reason| {
                mason_account_wait(reason, error.get("detail").or(Some(error)), now, 0)
            })
    })
}

pub fn mason_account_admitted_at(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    task: &prefrontal_core::manager::ManagerTaskRecord,
) -> Result<Option<i64>, prefrontal_core_store::CoreStoreError> {
    let state: crate::llm_runner_consumer::LlmRunnerRunState = task
        .substrate_run_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    mason_account_admitted_at_for(store, &state)
}

/// [`mason_account_admitted_at`] for a caller that already holds the task's decoded run.
fn mason_account_admitted_at_for(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> Result<Option<i64>, prefrontal_core_store::CoreStoreError> {
    if let Some(at) = state.last_account_admission_at {
        return Ok(Some(at));
    }
    // A legacy snapshot's run-to-send mapping proves a run actually started.
    // Its request's creation time is a conservative lower bound on that start;
    // settlement can happen much later and cannot date the admission.
    if let Some(send) = state
        .status_run_id()
        .and_then(|run| state.run_sends.get(run))
    {
        use prefrontal_core::effects::store::EffectStore;
        return store
            .get_intent(&send.send_id)
            .map(|intent| intent.map(|intent| intent.created_at))
            .map_err(|error| prefrontal_core_store::CoreStoreError::new(error.to_string()));
    }
    Ok(None)
}

/// Whether [`mason_task_wait`] reads the run document's admission and refusal
/// records for `task`. It does only while a refused send waits in the task's
/// queue, its progress records a launch wait, or an unsettled request carries
/// an account wait; otherwise its answer comes from progress and intents alone,
/// so a task read without its run document gets the same answer. A failed
/// intent read counts as needing the run, so the caller reads the task in full.
pub fn mason_wait_reads_run(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    task: &prefrontal_core::manager::ManagerTaskRecord,
) -> bool {
    if task.finalized_at.is_some() {
        return false;
    }
    if crate::llm_runner_consumer::refused_send::read_slot_prompt(task)
        .is_some_and(|queue| !queue.refused_sends.is_empty())
    {
        return true;
    }
    let progress: Value = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    progress.get("masonAccountLaunchWait").is_some()
        || !matches!(
            store.mason_routing_wait_after(&task.background_task_id, None),
            Ok(None)
        )
}

/// The durable request queues are authoritative even when Broca still reports
/// the failed run, or has no run to report because admission was refused.
pub fn mason_task_wait(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    task: &prefrontal_core::manager::ManagerTaskRecord,
) -> Option<(String, i64, i64)> {
    if task.finalized_at.is_some() {
        return None;
    }
    let state: crate::llm_runner_consumer::LlmRunnerRunState = task
        .substrate_run_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    mason_task_wait_for(store, task, &state)
}

/// [`mason_task_wait`] for a caller that already holds `task`'s decoded run, so the
/// whole run document is not decoded again just to read the admission time.
pub fn mason_task_wait_for(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    task: &prefrontal_core::manager::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> Option<(String, i64, i64)> {
    if task.finalized_at.is_some() {
        return None;
    }
    let admitted_at = mason_account_admitted_at_for(store, state).ok().flatten();
    if let Some(wait) = crate::llm_runner_consumer::refused_send::waiting_account(task, admitted_at)
    {
        return Some(wait);
    }
    let progress: Value = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    if let Some(wait) = progress.get("masonAccountLaunchWait").filter(|wait| {
        admitted_at.is_none_or(|at| at <= wait["since"].as_i64().unwrap_or(task.time_created))
    }) {
        let routing: RoutingWait = serde_json::from_value(wait["wait"].clone()).ok()?;
        return Some((
            routing.reason,
            wait["since"].as_i64().unwrap_or(task.time_created),
            routing.retry_at,
        ));
    }
    let (raw, since) = store
        .mason_routing_wait_after(&task.background_task_id, admitted_at)
        .ok()
        .flatten()?;
    let wait = RoutingWait::from_error_json(Some(&raw))?;
    (wait.deadline == i64::MAX).then(|| (wait.reason, since, wait.retry_at))
}

/// Releasing a stored hold needs positive admission evidence and readable wait
/// records. A failed read is not proof that an outage ended.
pub fn mason_account_pause_obsolete(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    task: &prefrontal_core::manager::ManagerTaskRecord,
) -> bool {
    let Ok(Some(admitted)) = mason_account_admitted_at(store, task) else {
        return false;
    };
    let prior_send =
        crate::llm_runner_consumer::refused_send::waiting_account(task, None).is_some();
    if crate::llm_runner_consumer::refused_send::waiting_account(task, Some(admitted)).is_some() {
        return false;
    }
    let progress: Value = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    let launch = progress.get("masonAccountLaunchWait");
    if launch.is_some_and(|wait| wait["since"].as_i64().unwrap_or(task.time_created) >= admitted) {
        return false;
    }
    let Ok(fresh) = store.mason_routing_wait_after(&task.background_task_id, Some(admitted)) else {
        return false;
    };
    if fresh.is_some() {
        return false;
    }
    let Ok(prior) = store.mason_routing_wait_after(&task.background_task_id, None) else {
        return false;
    };
    let state: crate::llm_runner_consumer::LlmRunnerRunState = task
        .substrate_run_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    let prior_quota = progress["brocaQuotaExhausted"]["run"]
        .as_str()
        .is_some_and(|run| state.status_run_id().is_some_and(|latest| latest != run));
    prior_send || launch.is_some() || prior.is_some() || prior_quota
}

/// Retire requests disproved by an actual later admission, not merely by an
/// owner's resume request. Run-scoped quota continuations also carry proof in
/// their identity, even if their durable write happened after the newer run.
pub fn mason_obsolete_account_progress(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    task: &prefrontal_core::manager::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> Option<(Value, Vec<String>)> {
    let admitted = mason_account_admitted_at_for(store, state).ok()?;
    state.status_run_id()?;
    let mut effects = store
        .mason_account_continuation_effects(&task.background_task_id)
        .ok()?
        .into_iter()
        .filter_map(|(id, raw)| {
            let payload = serde_json::from_str(&raw).ok()?;
            mason_account_continuation_obsolete(task, &id, &payload).then_some(id)
        })
        .collect::<Vec<_>>();
    let mut progress: Value =
        serde_json::from_str(task.progress_json.as_deref().unwrap_or("{}")).ok()?;
    let original = progress.clone();
    if let Some(run) = progress["brocaQuotaExhausted"]["run"]
        .as_str()
        .filter(|run| state.status_run_id().is_some_and(|latest| latest != *run))
    {
        effects.push(format!("account-reprobe-{}-{run}", task.background_task_id));
        let mut quota = progress.as_object_mut()?.remove("brocaQuotaExhausted")?;
        quota.as_object_mut()?.remove("runnerCauses");
        // Only a fresh terminal account error may consult this history to
        // recognize repeated admission onto the same exhausted credential.
        progress["brocaAccountQuotaHistory"] = quota;
    }
    if admitted.is_some_and(|at| {
        progress
            .get("masonAccountLaunchWait")
            .is_some_and(|wait| wait["since"].as_i64().unwrap_or(task.time_created) < at)
    }) {
        progress.as_object_mut()?.remove("masonAccountLaunchWait");
    }
    if let Some(mut queue) = crate::llm_runner_consumer::refused_send::read_slot_prompt(task) {
        let before = queue.refused_sends.len();
        queue.refused_sends.retain(|send| {
            let obsolete = effects.contains(&send.effect_id)
                || mason_account_continuation_obsolete(task, &send.effect_id, &json!({}));
            if obsolete && !effects.contains(&send.effect_id) {
                effects.push(send.effect_id.clone());
            }
            !obsolete
        });
        if queue.refused_sends.len() != before {
            if queue.refused_sends.is_empty() {
                progress.as_object_mut()?.remove("slot_prompt");
            } else {
                progress["slot_prompt"] = serde_json::to_value(queue).ok()?;
            }
        }
    }
    (progress != original || !effects.is_empty()).then_some((progress, effects))
}

/// Legacy named continuations used the failed run as their ID suffix; unnamed
/// ones used its send ID. Resolve either form without treating a send as a run.
pub fn mason_account_continuation_obsolete(
    task: &prefrontal_core::manager::ManagerTaskRecord,
    effect_id: &str,
    payload: &Value,
) -> bool {
    let Some(suffix) =
        effect_id.strip_prefix(&format!("account-reprobe-{}-", task.background_task_id))
    else {
        return false;
    };
    let state: crate::llm_runner_consumer::LlmRunnerRunState = task
        .substrate_run_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    let progress: Value = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    let quota = progress
        .get("brocaQuotaExhausted")
        .or_else(|| progress.get("brocaAccountQuotaHistory"))
        .unwrap_or(&Value::Null);
    let run = payload["broca_account_retry_run"]
        .as_str()
        .or_else(|| quota["run"].as_str().filter(|run| *run == suffix))
        .or_else(|| {
            state.run_sends.iter().find_map(|(run, send)| {
                (run == suffix || send.send_id == suffix).then_some(run.as_str())
            })
        })
        .or_else(|| {
            quota["run"].as_str().filter(|_| {
                quota["accountRef"].is_null()
                    && state
                        .last_send
                        .as_ref()
                        .is_some_and(|send| send.send_id == suffix)
            })
        });
    run.is_some_and(|run| state.status_run_id().is_some_and(|latest| latest != run))
}

/// Make the retained admission requests due without changing the provider's
/// reset evidence or the frozen send identities and payloads.
pub fn mason_account_reprobe_progress(
    task: &prefrontal_core::manager::ManagerTaskRecord,
    now: i64,
) -> Option<Value> {
    let mut progress: Value = serde_json::from_str(task.progress_json.as_deref()?).ok()?;
    if let Some(sends) = progress
        .pointer_mut("/slot_prompt/refused_sends")
        .and_then(Value::as_array_mut)
    {
        for send in sends {
            // Judge a retained refusal by its code, as the refused-send reader does.
            let account_wait = send["refusal"]["code"].as_str().is_some_and(|code| {
                refusal_account_wait(code, send["refusal"].get("detail"), now, 0).is_some()
            });
            if account_wait {
                if let Some(retry) = send["retry_at"].as_i64() {
                    send["retry_at"] = json!(retry.min(now));
                }
            }
        }
    }
    if let Some(wait) = progress.pointer_mut("/masonAccountLaunchWait/wait") {
        if !wait["reason"]
            .as_str()
            .is_some_and(selection_readiness_reason)
        {
            if let Some(retry) = wait.get_mut("retry_at") {
                *retry = json!(retry.as_i64()?.min(now));
            }
        }
    }
    progress.as_object_mut()?.remove("masonAccountPauseAt");
    Some(progress)
}

/// The refusal codes an error string names, read only where a code is
/// written when a refusal is rendered as text:
///
/// - the leading `code` of a `code: message` rendering;
/// - the code after each `handler error ` or `module error `, as in
///   `{method}: handler error {code}: {message}`;
/// - the code before each `: routing wait cap reached`, the message of a
///   spent routing wait, which some errors carry inside their own message;
/// - the cause of a refused pin ([`pinned_route_rejection_cause`]), which is
///   routing's refusal code when routing refused the pinned request.
///
/// Words anywhere else, such as in a provider's or routing's message text,
/// are never read as a code, so rewording a message cannot change how its
/// refusal is classified, and a message that merely mentions a code does not
/// take that code's meaning.
pub fn rendered_refusal_codes(error: &str) -> Vec<&str> {
    fn is_code_char(c: char) -> bool {
        c.is_ascii_alphanumeric() || c == '_'
    }
    // A code written before a ':' at `text`'s start.
    fn leading(text: &str) -> Option<&str> {
        let end = text.find(|c: char| !is_code_char(c))?;
        (end > 0 && text[end..].starts_with(':')).then(|| &text[..end])
    }
    let mut codes = Vec::new();
    codes.extend(leading(error));
    for marker in ["handler error ", "module error "] {
        for (at, _) in error.match_indices(marker) {
            codes.extend(leading(&error[at + marker.len()..]));
        }
    }
    for (at, _) in error.match_indices(WAIT_CAP_REACHED) {
        let before = &error[..at];
        let start = before
            .rfind(|c: char| !is_code_char(c))
            .map_or(0, |i| i + 1);
        if start < at {
            codes.push(&before[start..]);
        }
    }
    codes.extend(
        pinned_route_rejection_cause(error)
            .filter(|cause| !cause.is_empty() && cause.chars().all(is_code_char)),
    );
    codes
}

/// Whether a selection error reports a spent routing wait: it carries the
/// wait-cap marker and names one of the refusals core waits on (the older
/// op's quota or cooldown wall, a timed routing/v1 selection refusal, or an
/// account refusal).
pub fn wait_cap_error(error: &str) -> bool {
    error.contains(WAIT_CAP_REACHED)
        && rendered_refusal_codes(error).into_iter().any(|code| {
            code == QUOTA_OR_COOLDOWN_EXHAUSTED
                || v1_timed_select_refusal(&cortexkit_role_routing::errors::RefusalCode::parse(
                    code,
                ))
                || code == CONCURRENCY_FULL
                || account_refusal_code(code)
        })
}

/// The routing/v1 selection refusals that can be timed, and so can end in a
/// spent wait ([`RoutingWait::select`]).
fn v1_timed_select_refusal(code: &cortexkit_role_routing::errors::RefusalCode) -> bool {
    use cortexkit_role_routing::errors::RefusalCode;
    matches!(code, RefusalCode::NoRoute | RefusalCode::PinUnavailable)
}

pub fn terminal_account_limit(error: &Value) -> bool {
    ["provider_code", "class", "code"]
        .iter()
        .any(|key| error[*key] == "account_limit_exhausted")
}

/// Runner delays are fractional seconds; a missing or invalid hint falls back
/// to the reset timestamp or the caller's backoff, never an invented zero.
pub fn runner_retry_after_ms(error: &Value) -> Option<i64> {
    error
        .get("retry_after_secs")
        .or_else(|| error.get("retry_after_s"))
        .and_then(Value::as_f64)
        .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
        .map(|seconds| (seconds * 1_000.0).ceil() as i64)
}

/// A millisecond timestamp may reach us as a JSON integer or decimal number.
pub fn routing_timestamp_ms(value: &Value) -> Option<i64> {
    value.as_i64().or_else(|| {
        value
            .as_f64()
            .filter(|at| at.is_finite() && *at >= i64::MIN as f64 && *at < i64::MAX as f64)
            .map(|at| at as i64)
    })
}

/// The earliest positive time in a panel seat refusal's reset or retry fields.
pub fn panel_cause_reset_ms(cause: &Value) -> Option<i64> {
    ["reset_at_ms", "resetAtMs", "retryAtMs"]
        .into_iter()
        .filter_map(|field| routing_timestamp_ms(&cause[field]))
        .filter(|at| *at > 0)
        .min()
}

pub fn terminal_admission_wall(error: &Value) -> bool {
    terminal_account_limit(error)
        || ["provider_code", "class", "code"].iter().any(|key| {
            error[*key]
                .as_str()
                .is_some_and(crate::llm_runner_consumer::is_billing_wall_code)
        })
}

/// Sample wire bodies from Routing's account selection and the 0.10.4 routing/v1
/// refusal vectors. The account samples replace decision and account identifiers.
#[cfg(any(test, feature = "test-support"))]
pub fn refusal_fixture(code: &str) -> Value {
    let values: Vec<Value> = serde_json::from_str(include_str!(
        "../../prefrontal-core-module/src/routing_wait_refusals.json"
    ))
    .unwrap();
    values.into_iter().find(|v| v["code"] == code).unwrap()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingWait {
    pub reason: String,
    pub retry_at: i64,
    pub deadline: i64,
    /// Refused selections retained by callers that have no attempt counter.
    #[serde(default)]
    pub refused_probes: i64,
    #[serde(default)]
    pub provider_gave_no_reset: bool,
    #[serde(default)]
    pub reading_resets_at_ms: Option<i64>,
    #[serde(default)]
    pub provider_resets_at_ms: Option<i64>,
    /// Set when the wait holds a pinned route (a configuration pin that may
    /// not fall back) until routing can admit it again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_route: Option<PinnedRouteHold>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_hold: Option<ReviewModelHold>,
}

/// The reason of a wait for the project registry or Git, without which a campaign's
/// citations can't be checked. Its stored message names which of the two.
pub const CITATIONS_UNCHECKED: &str = "citations_unchecked";

/// A review keeps the advertised horizon and notice identity while it retries
/// selection more often than that horizon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewModelHold {
    pub started_at_ms: i64,
    pub owner_notified: bool,
    pub routing_expected_at_ms: Option<i64>,
    /// Models that suit an empty panel seat but whose accounts have no room now.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocked_models: Vec<String>,
}

/// A routing cause that can clear without changing the model requirements.
pub fn cause_ends_by_itself(reason: &str) -> bool {
    matches!(
        reason,
        "subscription_reserve"
            | "quota_exhausted"
            | "cooldown_active"
            | "backoff_active"
            | "concurrency_full"
    )
}

const REVIEW_PANEL_SHORTFALL: &str = "review_panel_shortfall";
const REVIEW_PANEL_ACCOUNT_RESET: &str = "reviewPanelAccountResetAtMs";
const REVIEW_PANEL_BLOCKED_MODELS: &str = "reviewPanelBlockedModels";

/// Keep an undated panel blocker distinct from an undated selection refusal:
/// the panel cause need not carry `adequateRoutes` as a no-route refusal does.
pub fn review_panel_shortfall_error(
    reason: &str,
    refusal: Option<cortexkit_role_routing::errors::Refusal>,
    retry_at_ms: Option<u64>,
    expected_at_ms: Option<u64>,
    blocked_models: &[String],
) -> Option<String> {
    use cortexkit_role_routing::errors::{NoRouteReason, Refusal, RefusalCode};
    let mut refusal = match (refusal, retry_at_ms) {
        (Some(refusal), Some(_)) if refusal.wait_until_ms().is_some() => refusal,
        (_, Some(at)) => Refusal::no_route(NoRouteReason::QuotaOrCooldown, Some(at)),
        (_, None) if cause_ends_by_itself(reason) => Refusal::with(
            RefusalCode::parse(REVIEW_PANEL_SHORTFALL),
            "",
            &json!({"reason":reason}),
        ),
        _ => return None,
    };
    if let Some(at) = expected_at_ms {
        refusal
            .detail
            .insert(REVIEW_PANEL_ACCOUNT_RESET.into(), json!(at));
    }
    if !blocked_models.is_empty() {
        refusal
            .detail
            .insert(REVIEW_PANEL_BLOCKED_MODELS.into(), json!(blocked_models));
    }
    Some(crate::routing_cooldown::v1_select_refusal_error(&refusal))
}

fn adequate_review_blockers(
    refusal: &cortexkit_role_routing::errors::Refusal,
) -> impl Iterator<Item = &Value> {
    refusal
        .detail
        .get("blockingCauses")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|cause| {
            cause["reason"].as_str().is_some_and(cause_ends_by_itself)
                && cause["adequateRoutes"]
                    .as_array()
                    .is_some_and(|routes| !routes.is_empty())
        })
}

fn undated_review_blocker(refusal: &cortexkit_role_routing::errors::Refusal) -> bool {
    use cortexkit_role_routing::errors::RefusalCode;
    match refusal.code {
        RefusalCode::NoRoute => adequate_review_blockers(refusal).next().is_some(),
        _ => {
            refusal.code.as_str() == REVIEW_PANEL_SHORTFALL
                && refusal
                    .detail
                    .get("reason")
                    .and_then(Value::as_str)
                    .is_some_and(cause_ends_by_itself)
        }
    }
}

pub fn review_account_reset_at(refusal: &cortexkit_role_routing::errors::Refusal) -> Option<u64> {
    adequate_review_blockers(refusal)
        .filter_map(|cause| cause["adequateRoutes"].as_array())
        .flatten()
        .filter_map(|route| {
            routing_timestamp_ms(&route["resetAtMs"])
                .filter(|at| *at > 0)
                .map(|at| at as u64)
        })
        .chain(
            refusal
                .detail
                .get(REVIEW_PANEL_ACCOUNT_RESET)
                .and_then(Value::as_u64),
        )
        .min()
}

#[cfg(test)]
mod review_model_wait_tests {
    use super::*;
    use cortexkit_role_routing::errors::{Refusal, RefusalCode};

    #[test]
    fn routing_timestamp_reads_decimal_milliseconds() {
        assert_eq!(
            routing_timestamp_ms(&json!(1_800_001_800_000.0)),
            Some(1_800_001_800_000)
        );
        assert_eq!(
            routing_timestamp_ms(&json!(1_800_001_800_000.75)),
            Some(1_800_001_800_000)
        );
        assert_eq!(routing_timestamp_ms(&json!("1800001800000.0")), None);
    }

    #[test]
    fn panel_cause_reset_uses_the_earliest_including_decimal_milliseconds() {
        let cause = json!({"reset_at_ms": 1_800_001_900_000_i64, "resetAtMs": 1_800_001_800_000.0, "retryAtMs": 1_800_002_000_000_i64});
        assert_eq!(panel_cause_reset_ms(&cause), Some(1_800_001_800_000));
    }

    #[test]
    fn review_uses_the_retry_hint_but_only_adequate_account_resets_for_the_notice() {
        let now = 60_000;
        let retry = now + 240_000;
        let account_reset = now + 6 * 86_400_000;
        let mut detail = json!({
            "reason":"quota_or_cooldown", "reset_at_ms":retry,
            "blockingCauses":[
                {"reason":"excluded", "adequateRoutes":[{"routeKey":"lab/excluded","resetAtMs":retry + 1}]},
                {"reason":"subscription_reserve", "adequateRoutes":[{"routeKey":"lab/first","resetAtMs":account_reset as f64}]},
                {"reason":"quota_exhausted", "adequateRoutes":[{"routeKey":"lab/second","resetAtMs":account_reset + 300_000}]},
            ],
        });
        let select = |detail: &Value| {
            let refusal = Refusal::with(RefusalCode::NoRoute, "", detail);
            let error = crate::routing_cooldown::v1_select_refusal_error(&refusal);
            RoutingWait::select_for_review(&error, now, None).unwrap()
        };
        let wait = select(&detail);
        assert_eq!(wait.retry_at, retry);
        assert_eq!(wait.deadline, i64::MAX);
        assert_eq!(
            wait.review_hold.unwrap().routing_expected_at_ms,
            Some(account_reset)
        );
        detail.as_object_mut().unwrap().remove("blockingCauses");
        let hint_only = select(&detail);
        assert_eq!(hint_only.retry_at, retry);
        assert_eq!(hint_only.review_hold.unwrap().routing_expected_at_ms, None);
        detail["reset_at_ms"] = json!(account_reset);
        assert_eq!(select(&detail).retry_at, now + ACCOUNT_WAIT_RECHECK_MS);
    }
}

/// A pinned route's reset or bounded recheck, retained across drive passes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedRouteHold {
    pub route: String,
    pub resets_at_ms: i64,
    #[serde(default)]
    pub started_at_ms: i64,
    #[serde(default)]
    pub owner_notified: bool,
}

/// Recheck held accounts at least every fifteen minutes so newly available
/// quota can release them before the provider's advertised reset.
pub const ACCOUNT_WAIT_RECHECK_MS: i64 = 15 * 60_000;
pub const PINNED_ACCOUNT_RECHECK_MS: i64 = 10 * 60_000;
pub const PINNED_ACCOUNT_NOTICE_MS: i64 = 2 * 3_600_000;

/// A passed reset is not evidence that routing can admit the account. Space
/// refused probes out without extending the caller's existing wait budget.
pub fn account_recheck_at(now: i64, deadline: i64, probes: i64) -> i64 {
    let delay = 15_000_i64
        .saturating_mul(1_i64 << probes.clamp(0, 5))
        .min(5 * 60_000);
    now.saturating_add(delay).min(deadline)
}

/// The error code of a configuration pin refused for a timed wall or account
/// limit. The drive loop holds the work instead of counting a failed drive pass
/// (see [`RoutingWait::pinned_route_after`]).
pub const PINNED_ROUTE_WAITING: &str = "pinned_route_waiting";

/// How long after routing's named reset a held pin is retried, so the retry
/// does not land on the wall's last millisecond.
pub const PINNED_ROUTE_RETRY_MARGIN_MS: i64 = 30_000;

/// The message of a [`PINNED_ROUTE_WAITING`] error: the refused pin, routing's
/// cause, and the time routing can admit it again.
pub fn pinned_route_waiting_message(route: &str, cause: &str, until_ms: i64) -> String {
    format!(
        "{PINNED_ROUTE_REJECTED}{route}{REJECTED_BY_ROUTING}{cause}) until_ms={until_ms}; no fallback permitted"
    )
}

/// How the message of a pin routing refused begins, before the pin's route.
const PINNED_ROUTE_REJECTED: &str = "pinned_route_unavailable: ";

/// What follows the pin's route in a refused pin's message, before routing's
/// cause.
const REJECTED_BY_ROUTING: &str = " rejected by routing (";

/// The message of a pin routing refused without naming when it can admit it:
/// the refused pin and routing's cause, which is routing's refusal code when
/// routing refused the request itself. [`pinned_route_rejection_cause`] reads
/// the cause back.
pub fn pinned_route_rejected_message(route: &str, cause: &str) -> String {
    format!("{PINNED_ROUTE_REJECTED}{route}{REJECTED_BY_ROUTING}{cause}); no fallback permitted")
}

/// The cause routing gave for a refused pin, read from a message built by
/// [`pinned_route_rejected_message`] or [`pinned_route_waiting_message`].
pub fn pinned_route_rejection_cause(message: &str) -> Option<&str> {
    let rest = message.strip_prefix(PINNED_ROUTE_REJECTED)?;
    let (_, rest) = rest.split_once(REJECTED_BY_ROUTING)?;
    rest.split_once(')').map(|(cause, _)| cause)
}

impl RoutingWait {
    /// Old consult rows had a deadline even for a timed selection or a catalog
    /// wait. Recheck that expired budget once under the current review policy.
    pub fn is_legacy_review_selection(&self) -> bool {
        self.review_hold.is_none()
            && self.pinned_route.is_none()
            && (self.is_selection_readiness_wait()
                || matches!(
                    self.reason.as_str(),
                    CONCURRENCY_FULL | QUOTA_OR_COOLDOWN_EXHAUSTED
                )
                || v1_timed_select_refusal(&cortexkit_role_routing::errors::RefusalCode::parse(
                    &self.reason,
                )))
    }

    pub fn routing_outage(error: &str, now: i64, deadline: i64, probes: i64) -> Option<Self> {
        let since = outage_since(error)?;
        let deadline = deadline.min(since.saturating_add(ROUTING_OUTAGE_LIMIT_MS));
        if now >= deadline {
            return None;
        }
        let mut wait = Self::retry_after(ROUTING_OUTAGE, None, now, deadline, probes);
        wait.retry_at = wait.retry_at.min(deadline);
        Some(wait)
    }

    pub fn terminal_concurrency_full(
        error: &Value,
        now: i64,
        deadline: i64,
        failures: i64,
    ) -> Option<Self> {
        let reset = terminal_concurrency_full_reset(error)?;
        let mut wait = concurrency_wait_timing(error, Some(reset), now, failures);
        wait.deadline = deadline;
        Some(wait)
    }

    /// Whether a route is available can change before the advertised horizon: a
    /// person signs in to another account, or a different model becomes free.
    /// Keep that horizon for pause and deadline decisions, but schedule another
    /// check within fifteen minutes.
    pub fn next_recheck_at(&self, now: i64) -> i64 {
        if self.review_hold.is_some()
            || account_refusal_code(&self.reason)
            || v1_timed_select_refusal(&cortexkit_role_routing::errors::RefusalCode::parse(
                &self.reason,
            ))
            || account_availability_code(&self.reason)
            || self.reason == ACCOUNT_SELECTION_REFUSED
            || self.reason == CONCURRENCY_FULL
            || self.is_pinned_account_wait()
        {
            self.retry_at
                .min(now.saturating_add(ACCOUNT_WAIT_RECHECK_MS))
        } else {
            self.retry_at
        }
    }

    /// This wait with its retry time moved to the next recheck, for a hold that
    /// keeps no separate schedule beside the wait.
    pub fn retry_at_next_recheck(mut self, now: i64) -> Self {
        self.retry_at = self.next_recheck_at(now);
        self
    }

    /// The persisted schedule, unlike the horizon, can authorize an earlier
    /// account admission check. Missing schedules retain the horizon guard.
    pub fn recheck_due(&self, scheduled: Option<i64>, now: i64) -> bool {
        now >= scheduled.unwrap_or(self.retry_at).min(self.retry_at)
    }

    /// Routing may report a pinned model's account limit as `quota_exhausted`.
    /// Treat that code as an account wait only for pins; an unpinned
    /// `quota_exhausted` still follows the ordinary route-wide policy.
    pub fn is_pinned_account_wait(&self) -> bool {
        self.pinned_route.is_some()
            && (account_refusal_code(&self.reason) || self.reason == "quota_exhausted")
    }

    /// Consult admission probes must not wait for a distant provider reset.
    /// The reset remains evidence; only the next admission time is bounded.
    pub fn recheck_consult_account(&mut self, now: i64) {
        if account_refusal_code(&self.reason) || self.is_pinned_account_wait() {
            self.retry_at = self
                .retry_at
                .min(now.saturating_add(ACCOUNT_WAIT_RECHECK_MS));
            if let Some(reset) = self.provider_resets_at_ms.filter(|at| *at > now) {
                self.retry_at = self.retry_at.min(reset);
            }
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn account(
        code: &str,
        detail: Option<&Value>,
        now: i64,
        deadline: i64,
        failures: i64,
    ) -> Option<Self> {
        Self::account_with_reading(code, detail, None, now, deadline, failures)
    }

    pub fn account_with_reading(
        code: &str,
        detail: Option<&Value>,
        reading_reset: Option<i64>,
        now: i64,
        deadline: i64,
        failures: i64,
    ) -> Option<Self> {
        if let Some(mut wait) = runner_concurrency_wait(code, detail, now, failures) {
            wait.deadline = deadline;
            return Some(wait);
        }
        // Whether to wait is the outer code's to decide; a provider code inside the
        // detail only chooses the account-limit timing below, and routing's own code
        // inside an `account_selection_refused` only names which account wait it is.
        let code = if detail
            .and_then(|v| v.get("provider_code"))
            .and_then(Value::as_str)
            == Some(ACCOUNT_LIMIT_EXHAUSTED)
        {
            ACCOUNT_LIMIT_EXHAUSTED
        } else if code == ACCOUNT_SELECTION_REFUSED {
            nested_routing_code(detail)
                .filter(|nested| account_refusal_code(nested))
                .unwrap_or(code)
        } else {
            code
        };
        if !account_refusal_code(code) && code != ACCOUNT_SELECTION_REFUSED {
            return None;
        }
        if code == ACCOUNT_LIMIT_EXHAUSTED {
            let provider_reset = detail
                .and_then(|v| v.get("resets_at_ms"))
                .and_then(Value::as_i64);
            let reading_resets_at_ms = reading_reset.filter(|at| *at > now);
            let retry_at = if provider_reset.or(reading_reset).is_some_and(|at| at <= now)
                && reading_resets_at_ms.is_none()
            {
                account_recheck_at(now, deadline, failures)
            } else {
                detail
                    .and_then(runner_retry_after_ms)
                    .map(|delay| now.saturating_add(delay))
                    .or_else(|| {
                        provider_reset
                            .filter(|at| *at > now)
                            .or(reading_resets_at_ms)
                    })
                    .unwrap_or_else(|| {
                        now.saturating_add(
                            (15 * 60_000_i64)
                                .saturating_mul(1_i64 << failures.clamp(0, 5))
                                .min(6 * 60 * 60_000),
                        )
                    })
            };
            // A provider reset time or the next re-probe may be later than the
            // caller's deadline. Then the run fails with this wait recorded,
            // real date included, instead of holding a worker slot for hours;
            // a retry of the work later continues from where it stopped.
            return Some(Self {
                reason: code.into(),
                refused_probes: failures.saturating_add(1),
                retry_at,
                deadline,
                provider_gave_no_reset: provider_reset.is_none(),
                reading_resets_at_ms,
                provider_resets_at_ms: provider_reset,
                pinned_route: None,
                review_hold: None,
            });
        }
        let mut wait = Self::retry_after(code, detail, now, deadline, failures);
        // A runner's account refusal can carry routing's capacity refusal as its
        // detail. Its reset is when a concurrency slot frees, so the retry waits
        // for it rather than re-sending on the short backoff.
        if let Some(reset) = detail
            .filter(|_| nested_routing_code(detail) == Some(CONCURRENCY_FULL))
            .and_then(|v| v.get("reset_at_ms"))
            .and_then(Value::as_i64)
            .filter(|at| *at > now)
        {
            wait.retry_at = reset;
            wait.provider_resets_at_ms = Some(reset);
        }
        if let Some(reset) = detail
            .and_then(|v| v.get("resets_at_ms"))
            .and_then(Value::as_i64)
            .filter(|at| *at <= now)
        {
            wait.retry_at = account_recheck_at(now, deadline, failures);
            wait.provider_resets_at_ms = Some(reset);
        }
        Some(wait)
    }

    fn retry_after(
        code: &str,
        detail: Option<&Value>,
        now: i64,
        deadline: i64,
        failures: i64,
    ) -> Self {
        // These are routing's wire fields, not the provider's quota/reset hints.
        let delay = detail
            .and_then(|d| d.get("retry_after_s"))
            .and_then(Value::as_u64)
            .map(|s| i64::try_from(s).unwrap_or(i64::MAX).saturating_mul(1_000))
            .unwrap_or_else(|| 1_000_i64.saturating_mul(1_i64 << failures.clamp(0, 6)));
        Self {
            reason: code.into(),
            refused_probes: failures.saturating_add(1),
            // Preserve routing's horizon: clipping it to the budget would turn
            // a week-long pool wall into a silent wait until the cap.
            retry_at: now.saturating_add(delay.max(1_000)),
            deadline,
            provider_gave_no_reset: false,
            reading_resets_at_ms: None,
            provider_resets_at_ms: None,
            pinned_route: None,
            review_hold: None,
        }
    }

    pub fn select(error: &str, now: i64, deadline: i64) -> Option<Self> {
        Self::select_after(error, now, deadline, 0)
    }

    pub fn select_after(error: &str, now: i64, deadline: i64, probes: i64) -> Option<Self> {
        Self::routing_outage(error, now, deadline, probes)
            .or_else(|| Self::select_refusal_after(error, now, deadline, probes))
    }

    /// Only refusals that can change without altering the request give a
    /// review an open-ended hold. Attempt admission keeps its own budget.
    pub fn select_for_review(error: &str, now: i64, prior: Option<&Self>) -> Option<Self> {
        let probes = prior.map_or(0, |wait| wait.refused_probes);
        let previous_hold = prior.and_then(|wait| wait.review_hold.as_ref());
        if is_routing_outage(error) {
            let mut wait = Self::routing_outage(error, now, i64::MAX, probes)?;
            wait.review_hold = previous_hold.cloned();
            return Some(wait);
        }
        let mut blocked_models = Vec::new();
        let (mut wait, expected) =
            if let Some(refusal) = crate::routing_cooldown::v1_select_refusal(error) {
                blocked_models = refusal
                    .detail
                    .get(REVIEW_PANEL_BLOCKED_MODELS)
                    .and_then(|models| serde_json::from_value(models.clone()).ok())
                    .unwrap_or_default();
                let expected = review_account_reset_at(&refusal)
                    .map(|at| i64::try_from(at).unwrap_or(i64::MAX));
                if let Some(wait) = Self::v1_select(&refusal, now, i64::MAX, probes) {
                    (wait, expected)
                } else if undated_review_blocker(&refusal) {
                    let mut wait =
                        Self::retry_after(refusal.code.as_str(), None, now, i64::MAX, probes);
                    wait.retry_at = now.saturating_add(ACCOUNT_WAIT_RECHECK_MS);
                    (wait, expected)
                } else {
                    return None;
                }
            } else {
                let wait = Self::select_refusal_after(error, now, i64::MAX, probes)?;
                if wait.reason == QUOTA_OR_COOLDOWN_EXHAUSTED {
                    (wait, None)
                } else {
                    let deadline = prior
                        .filter(|wait| wait.review_hold.is_none())
                        .map_or(now.saturating_add(MAX_ROUTING_WAIT_MS), |wait| {
                            wait.deadline
                        });
                    return Self::select_refusal_after(error, now, deadline, probes);
                }
            };
        wait.review_hold = Some(ReviewModelHold {
            started_at_ms: previous_hold.map_or(now, |hold| hold.started_at_ms),
            owner_notified: previous_hold.is_some_and(|hold| hold.owner_notified),
            routing_expected_at_ms: expected,
            blocked_models,
        });
        wait.retry_at = wait.next_recheck_at(now);
        Some(wait)
    }

    fn select_refusal_after(error: &str, now: i64, deadline: i64, probes: i64) -> Option<Self> {
        // A routing/v1 refusal carries its typed body; it alone decides
        // whether to wait, and the older op's codes below never apply to it.
        if let Some(refusal) = crate::routing_cooldown::v1_select_refusal(error) {
            return Self::v1_select(&refusal, now, deadline, probes);
        }
        // The older op's refusal reaches core only as text, so it is decided
        // by the code written in it, never by words in its message.
        let codes = rendered_refusal_codes(error);
        for code in [SELECTION_UNAVAILABLE, "account_selection_unavailable"] {
            if codes.contains(&code) {
                return Some(Self {
                    reason: code.into(),
                    refused_probes: probes.saturating_add(1),
                    retry_at: now.saturating_add(1_000).min(deadline),
                    deadline,
                    provider_gave_no_reset: false,
                    reading_resets_at_ms: None,
                    provider_resets_at_ms: None,
                    pinned_route: None,
                    review_hold: None,
                });
            }
        }
        if !codes.contains(&QUOTA_OR_COOLDOWN_EXHAUSTED) {
            return None;
        }
        // The older op sends its earliest wall as a top-level `earliestReset`
        // beside `code`, which the daemon's error body does not carry, so the
        // time is read from the labelled expiry routing writes in the message.
        let retry_at = route_wall_expiry_ms(error)?;
        Some(Self {
            reason: QUOTA_OR_COOLDOWN_EXHAUSTED.into(),
            refused_probes: probes.saturating_add(1),
            retry_at: (if retry_at > now {
                retry_at
            } else {
                account_recheck_at(now, deadline, probes)
            })
            .min(deadline),
            deadline,
            provider_gave_no_reset: false,
            reading_resets_at_ms: None,
            provider_resets_at_ms: None,
            pinned_route: None,
            review_hold: None,
        })
    }

    /// Ask again on core's backoff when Routing can't use its model list yet.
    /// For `no_route` and `pin_unavailable`, only a `reset_at_ms` times the wait.
    /// Both waits stop at the caller's deadline. Other refusals, including
    /// `account_selection_unavailable`, are untimed and are not waited on.
    fn v1_select(
        refusal: &cortexkit_role_routing::errors::Refusal,
        now: i64,
        deadline: i64,
        probes: i64,
    ) -> Option<Self> {
        if let Some(wait) = selection_readiness::wait(refusal, now, deadline, probes) {
            return Some(wait);
        }
        if !v1_timed_select_refusal(&refusal.code) {
            return None;
        }
        let reset_at = i64::try_from(refusal.wait_until_ms()?).unwrap_or(i64::MAX);
        Some(Self {
            reason: if concurrency_full_reset(refusal).is_some() {
                CONCURRENCY_FULL.to_owned()
            } else {
                refusal.code.to_string()
            },
            refused_probes: probes.saturating_add(1),
            retry_at: if reset_at > now {
                reset_at.min(deadline)
            } else {
                account_recheck_at(now, deadline, probes)
            },
            deadline,
            provider_gave_no_reset: false,
            reading_resets_at_ms: None,
            provider_resets_at_ms: None,
            pinned_route: None,
            review_hold: None,
        })
    }

    /// Hold a refused configuration pin until routing's reset plus a margin.
    /// Account refusals without a reset use a bounded recheck, not an invented
    /// reset. Neither kind of pinned hold has a failure deadline of its own.
    #[cfg(any(test, feature = "test-support"))]
    pub fn pinned_route(code: &str, message: &str, now: i64) -> Option<Self> {
        Self::pinned_route_after(code, message, now, 0)
    }

    pub fn pinned_route_after(code: &str, message: &str, now: i64, probes: i64) -> Option<Self> {
        if code != PINNED_ROUTE_WAITING {
            return None;
        }
        let rest = message.strip_prefix(PINNED_ROUTE_REJECTED)?;
        let (route, rest) = rest.split_once(REJECTED_BY_ROUTING)?;
        let (cause, rest) = rest.split_once(')')?;
        let reset = rest.strip_prefix(" until_ms=").and_then(|rest| {
            rest.chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse::<i64>()
                .ok()
        });
        let account_wait = account_refusal_code(cause) || cause == "quota_exhausted";
        let elapsed_account_reset = account_wait && reset.is_some_and(|at| at <= now);
        let resets_at_ms = match reset {
            Some(_) if elapsed_account_reset => account_recheck_at(now, i64::MAX, probes),
            Some(reset) => reset,
            None if account_wait => now.saturating_add(PINNED_ACCOUNT_RECHECK_MS),
            None => return None,
        };
        Some(Self {
            reason: cause.to_string(),
            refused_probes: probes.saturating_add(1),
            retry_at: if elapsed_account_reset {
                resets_at_ms
            } else if reset.is_some() {
                resets_at_ms
                    .max(now)
                    .saturating_add(PINNED_ROUTE_RETRY_MARGIN_MS)
            } else {
                resets_at_ms
            },
            deadline: i64::MAX,
            provider_gave_no_reset: reset.is_none(),
            reading_resets_at_ms: None,
            provider_resets_at_ms: reset,
            pinned_route: Some(PinnedRouteHold {
                route: route.to_string(),
                resets_at_ms,
                started_at_ms: now,
                owner_notified: false,
            }),
            review_hold: None,
        })
    }

    pub fn from_error_json(raw: Option<&str>) -> Option<Self> {
        let value: Value = serde_json::from_str(raw?).ok()?;
        serde_json::from_value(value.get("routingWait")?.clone()).ok()
    }

    /// Read the review-specific message from storage rather than render the
    /// account reason as if it were an exact model pin.
    pub fn review_model_wait_message(raw: &str) -> Option<String> {
        let value: Value = serde_json::from_str(raw).ok()?;
        let hold = value.get("routingWait")?.get("review_hold")?;
        if !hold.is_object() {
            return None;
        }
        value["message"].as_str().map(str::to_owned)
    }

    pub fn review_or_pin_hold_message(raw: Option<&str>) -> Option<String> {
        let raw = raw?;
        Self::review_model_wait_message(raw).or_else(|| {
            let wait = Self::from_error_json(Some(raw))?;
            if wait.reason == CITATIONS_UNCHECKED {
                let stored: Value = serde_json::from_str(raw).ok()?;
                return stored["message"].as_str().map(str::to_owned);
            }
            wait.pinned_route.is_some().then(|| wait.message())
        })
    }

    pub fn from_budget_context(raw: Option<&str>) -> Option<Self> {
        let value: Value = serde_json::from_str(raw?).ok()?;
        serde_json::from_value(value.get("routingWaitBudget")?.clone()).ok()
    }

    pub fn error_json(&self) -> String {
        json!({"code": self.reason, "message": self.message(), "routingWait": self}).to_string()
    }

    pub fn message(&self) -> String {
        if self.reason == ROUTING_OUTAGE {
            return "Routing is unreachable, probably restarting. Prefrontal is holding this and asks again on its own; it gives up only if routing stays unreachable for 15 minutes.".into();
        }
        if let Some(message) = self.readiness_message() {
            return message;
        }
        // Routing's reset_at_ms names when to ask again, which can be well before
        // the account's own reset, so these texts never call it a reset time.
        if let Some(hold) = &self.pinned_route {
            let next = chrono::DateTime::from_timestamp_millis(self.retry_at)
                .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                .unwrap_or_else(|| self.retry_at.to_string());
            if account_refusal_code(&self.reason) {
                return format!(
                    "Waiting for an account for {} ({}). Prefrontal asks routing again at {next} and resumes by itself.",
                    hold.route, self.reason
                );
            }
            return format!(
                "Waiting for {}: routing reports it unavailable ({}). Prefrontal asks routing again at {next} and resumes by itself.",
                hold.route, self.reason
            );
        }
        let until = chrono::DateTime::from_timestamp_millis(self.retry_at)
            .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
            .unwrap_or_else(|| self.retry_at.to_string());
        let qualifier = if self.provider_gave_no_reset {
            " (re-probe; provider gave no reset)"
        } else if self
            .provider_resets_at_ms
            .is_some_and(|at| at < self.retry_at)
        {
            " (re-probe; provider reset already elapsed)"
        } else {
            ""
        };
        format!(
            "waiting for {}; asking again at {until}{qualifier}",
            self.reason
        )
    }

    pub fn expired_json(&self) -> String {
        let reading = self
            .reading_resets_at_ms
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        let mut detail = reading.as_ref().map_or(String::new(), |at| {
            format!("; routing reading resets_at {at}")
        });
        if let Some(at) = self
            .provider_resets_at_ms
            .and_then(chrono::DateTime::from_timestamp_millis)
        {
            detail.push_str(&format!(
                "; provider resets_at {}",
                at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
            ));
        }
        if self.provider_gave_no_reset {
            detail.push_str("; re-probe; provider gave no reset");
        }
        if matches!(
            self.reason.as_str(),
            "account_pool_exhausted" | "account_pool_reserve_limited" | "account_hold"
        ) {
            let retry = chrono::DateTime::from_timestamp_millis(self.retry_at)
                .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
                .unwrap_or_else(|| self.retry_at.to_string());
            detail.push_str(&format!("; routing retry_at {retry}"));
        }
        json!({"code": self.reason, "message": format!("{}: routing wait cap reached{detail}", self.reason), "reading_resets_at": reading, "provider_gave_no_reset": self.provider_gave_no_reset, "provider_resets_at_ms": self.provider_resets_at_ms, "routingWait": self}).to_string()
    }
}

/// Group diagnostics can contain several deadlines. Only the labelled earliest
/// wall controls a selection wait; unlabelled legacy errors retain their meaning.
pub fn route_wall_expiry_ms(error: &str) -> Option<i64> {
    let evidence = error
        .split_once("Earliest route wall expiry")
        .map(|(_, tail)| tail)
        .unwrap_or(error);
    let tail = evidence.split("until_ms=").nth(1)?;
    tail.chars()
        .take_while(|ch| ch.is_ascii_digit())
        .collect::<String>()
        .parse()
        .ok()
}

/// The wait for an account or capacity refusal, or `None` when `code` is not a
/// work hold ([`crate::llm_runner_consumer::refusal_rule::wait_refusal_code`]).
/// The outer code decides before any `detail` member is read: a nested
/// `provider_code`, an account ref or a reset time only shape the wait of a refusal
/// that already qualifies, so they cannot turn a final refusal into a wait.
pub async fn account_wait_with_routing(
    recorder: Option<&dyn crate::routing_cooldown::RouteCooldownRecorder>,
    provider: &str,
    code: &str,
    detail: Option<&Value>,
    now: i64,
    deadline: i64,
    failures: i64,
) -> Option<RoutingWait> {
    if !crate::llm_runner_consumer::refusal_rule::wait_refusal_code(code) {
        return None;
    }
    let is_limit = code == ACCOUNT_LIMIT_EXHAUSTED
        || (code == ACCOUNT_SELECTION_REFUSED
            && detail
                .and_then(|v| v.get("provider_code"))
                .and_then(Value::as_str)
                == Some(ACCOUNT_LIMIT_EXHAUSTED));
    let missing_reset = detail
        .and_then(|v| v.get("resets_at_ms"))
        .and_then(Value::as_i64)
        .is_none_or(|at| at <= now);
    let account = detail
        .and_then(|v| v.get("account_ref"))
        .and_then(Value::as_str);
    let reading = match (is_limit && missing_reset, recorder, account) {
        (true, Some(recorder), Some(account)) => {
            match recorder.account_reset(provider, account).await {
                Ok(reading) => reading,
                // Without routing's reading the wait falls back to the bounded
                // re-probe backoff. That is still the right wait, but the
                // operator must be able to see why it was chosen.
                Err(error) => {
                    log_wait_line(&format!(
                        "[{PREFRONTAL_MODULE_ID}] routing account reading failed for provider {provider} account {account}: {error}; waiting on the re-probe backoff instead"
                    ));
                    None
                }
            }
        }
        _ => None,
    };
    RoutingWait::account_with_reading(code, detail, reading, now, deadline, failures)
}

#[cfg(test)]
thread_local! {
    /// Lines written by [`log_wait_line`] on this thread, so tests can read them.
    static WAIT_LOG_LINES: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Write an operator-facing line to stderr.
fn log_wait_line(line: &str) {
    eprintln!("{line}");
    #[cfg(test)]
    WAIT_LOG_LINES.with(|lines| lines.borrow_mut().push(line.to_string()));
}

/// After a model run ends on a named account's quota error, request one new run
/// so routing can choose another credential. Repeated exhaustion must retain
/// the provider's reset date, not immediately resend against the exhausted account.
pub async fn terminal_account_wait_with_routing(
    recorder: Option<&dyn crate::routing_cooldown::RouteCooldownRecorder>,
    provider: &str,
    error: &Value,
    now: i64,
    deadline: i64,
    failures: i64,
) -> RoutingWait {
    if failures == 0
        && terminal_admission_wall(error)
        && ["account_ref", "credential_id"].iter().any(|key| {
            error[*key]
                .as_str()
                .is_some_and(|account| !account.trim().is_empty())
        })
    {
        return RoutingWait {
            reason: "account_limit_exhausted".into(),
            refused_probes: 0,
            retry_at: now,
            deadline,
            provider_gave_no_reset: error["resets_at_ms"].as_i64().is_none(),
            reading_resets_at_ms: None,
            provider_resets_at_ms: error["resets_at_ms"].as_i64(),
            pinned_route: None,
            review_hold: None,
        };
    }
    account_wait_with_routing(
        recorder,
        provider,
        "account_limit_exhausted",
        Some(error),
        now,
        deadline,
        failures,
    )
    .await
    .expect("typed account limit")
}

/// A synchronous reader owns no durable job. Wait within its existing call
/// budget; cancellation drops this future without changing route health.
pub async fn retry_read<T, F, Fut>(deadline: tokio::time::Instant, call: F) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    retry_read_with_preferences(deadline, None, call, || async { false }).await
}

pub fn timed_no_available_model(error: &str) -> bool {
    use cortexkit_role_routing::errors::RefusalCode;

    crate::routing_cooldown::v1_select_refusal(error).is_some_and(|refusal| {
        refusal.code == RefusalCode::NoRoute
            && refusal.detail.get("reason").and_then(Value::as_str) == Some("no_available_model")
            && refusal.wait_until_ms().is_some()
    })
}

pub async fn retry_read_with_preferences<T, F, Fut, Check, Checked>(
    deadline: tokio::time::Instant,
    preferences: Option<&tokio::sync::watch::Sender<i64>>,
    mut call: F,
    mut may_expedite: Check,
) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
    Check: FnMut() -> Checked,
    Checked: std::future::Future<Output = bool>,
{
    let started = tokio::time::Instant::now();
    let deadline =
        deadline.min(started + std::time::Duration::from_millis(MAX_ROUTING_WAIT_MS as u64));
    let hint_deadline =
        now_ms().saturating_add(deadline.saturating_duration_since(started).as_millis() as i64);
    let mut last = None;
    let mut probes = 0;
    loop {
        let result = tokio::time::timeout_at(deadline, call()).await;
        let error = match result {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error)) => error,
            Err(_) => return Err(last.unwrap_or_else(|| "routing request deadline reached".into())),
        };
        let now = now_ms();
        let remaining = deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .as_millis()
            .min(MAX_ROUTING_WAIT_MS as u128) as i64;
        let Some(wait) =
            RoutingWait::select_refusal_after(&error, now, now.saturating_add(remaining), probes)
        else {
            return Err(error);
        };
        probes = probes.saturating_add(1);
        let readiness = wait.is_selection_readiness_wait();
        last = Some(if readiness {
            error.clone()
        } else {
            format!("{}: routing wait cap reached", wait.reason)
        });
        let wake = if readiness && wait.retry_at == wait.deadline {
            deadline
        } else {
            tokio::time::Instant::now()
                + std::time::Duration::from_millis(wait.retry_at.saturating_sub(now) as u64)
        };
        let timer = tokio::time::sleep_until(wake.min(deadline));
        if let Some(preferences) = preferences.filter(|_| timed_no_available_model(&error)) {
            // A hint that arrived before this refusal was being waited on must
            // not spend another probe. Each refusal starts a fresh subscription.
            let mut changed = preferences.subscribe();
            let registered_at = now_ms();
            tokio::pin!(timer);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut timer => break,
                    Ok(()) = changed.changed() => {
                        let hint_at = *changed.borrow_and_update();
                        if hint_at < registered_at || hint_at >= hint_deadline {
                            continue;
                        }
                        tokio::select! {
                            biased;
                            _ = &mut timer => break,
                            allowed = may_expedite() => if allowed { break },
                        }
                    },
                }
            }
        } else {
            timer.await;
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(last.unwrap());
        }
    }
}

#[cfg(test)]
mod routing_preferences_tests {
    use super::*;
    use cortexkit_role_routing::errors::{NoRouteReason, Refusal};
    use std::{cell::Cell, future::ready, pin::pin, time::Duration};
    use tokio::{sync::watch, time::Instant};

    fn timed_error(reason: NoRouteReason, delay: i64) -> String {
        crate::routing_cooldown::v1_select_refusal_error(&Refusal::no_route(
            reason,
            Some((now_ms() + delay) as u64),
        ))
    }

    #[tokio::test(start_paused = true)]
    async fn routing_preferences_ignore_prior_and_unrelated_hints_until_an_eligible_wait() {
        let (preferences, _) = watch::channel(i64::MIN);
        let (other, _) = watch::channel(i64::MIN);
        let calls = Cell::new(0);
        let owner_awake = Cell::new(true);
        let error = timed_error(NoRouteReason::NoAvailableModel, 60_000);
        let mut retry = pin!(retry_read_with_preferences(
            Instant::now() + Duration::from_secs(30),
            Some(&preferences),
            || {
                calls.set(calls.get() + 1);
                if calls.get() == 1 {
                    // This hint is sent while selection is still outstanding.
                    preferences.send_replace(now_ms());
                }
                ready(if calls.get() < 3 {
                    Err(error.clone())
                } else {
                    Ok(())
                })
            },
            || ready(owner_awake.get()),
        ));
        preferences.send_replace(now_ms());
        assert!(futures_util::poll!(&mut retry).is_pending());
        other.send_replace(now_ms());
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert_eq!(calls.get(), 1);
        preferences.send_replace(now_ms());
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert_eq!(calls.get(), 2);
        // The bus delivers an older edit after the next refusal has registered.
        preferences.send_replace(now_ms() - 75);
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert_eq!(calls.get(), 2);
        owner_awake.set(false);
        preferences.send_replace(now_ms());
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert_eq!(calls.get(), 2);
        owner_awake.set(true);
        preferences.send_replace(now_ms());
        assert!(futures_util::poll!(&mut retry).is_ready());
        assert_eq!(calls.get(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn routing_preferences_and_the_retry_timer_spend_only_one_probe() {
        let (preferences, _) = watch::channel(i64::MIN);
        let calls = Cell::new(0);
        let mut retry = pin!(retry_read_with_preferences(
            Instant::now() + Duration::from_secs(30),
            Some(&preferences),
            || {
                calls.set(calls.get() + 1);
                ready(Err::<(), _>(timed_error(
                    NoRouteReason::NoAvailableModel,
                    if calls.get() == 1 { 10_000 } else { 60_000 },
                )))
            },
            || ready(true),
        ));
        assert!(futures_util::poll!(&mut retry).is_pending());
        tokio::time::advance(Duration::from_secs(11)).await;
        preferences.send_replace(now_ms());
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert_eq!(calls.get(), 2);
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert_eq!(calls.get(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn routing_preferences_do_not_win_the_deadline_or_wake_wrong_reasons() {
        let (preferences, _) = watch::channel(i64::MIN);
        let cases = [
            timed_error(NoRouteReason::NoAvailableModel, 60_000),
            timed_error(NoRouteReason::QuotaOrCooldown, 60_000),
            timed_error(NoRouteReason::AllInadequate, 60_000),
        ];
        for (index, error) in cases.into_iter().enumerate() {
            let calls = Cell::new(0);
            let delay = Duration::from_secs(30);
            let mut retry = pin!(retry_read_with_preferences(
                Instant::now() + delay,
                Some(&preferences),
                || {
                    calls.set(calls.get() + 1);
                    ready(Err::<(), _>(error.clone()))
                },
                || ready(true),
            ));
            assert!(futures_util::poll!(&mut retry).is_pending());
            if index != 0 {
                preferences.send_replace(now_ms());
                assert!(futures_util::poll!(&mut retry).is_pending());
            } else {
                preferences.send_replace(now_ms() + 30_000);
                assert!(futures_util::poll!(&mut retry).is_pending());
            }
            tokio::time::advance(delay).await;
            preferences.send_replace(now_ms());
            assert_eq!(
                retry.await,
                Err("no_route: routing wait cap reached".into())
            );
            assert_eq!(calls.get(), 1);
        }
        assert!(!timed_no_available_model("no_route: no_available_model"));
        assert!(!timed_no_available_model(
            &crate::routing_cooldown::v1_select_refusal_error(&Refusal::no_route(
                NoRouteReason::NoAvailableModel,
                None
            ))
        ));
    }
}

/// Retry only unanswered routing calls; routing's own admission refusals go to
/// the caller unchanged. The caller may impose a shorter setup deadline.
pub async fn retry_selection_outage<T, F, Fut>(
    deadline: tokio::time::Instant,
    mut call: F,
) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    let mut deadline = deadline;
    let mut last = None;
    let mut probes = 0;
    loop {
        let error = match tokio::time::timeout_at(deadline, call()).await {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error)) => error,
            Err(_) => {
                return Err(last.unwrap_or_else(|| {
                    "routing did not answer before this request's deadline".into()
                }))
            }
        };
        let now = now_ms();
        let Some(wait) = RoutingWait::routing_outage(&error, now, i64::MAX, probes) else {
            return Err(error);
        };
        let instant = tokio::time::Instant::now();
        let after =
            |at: i64| instant + std::time::Duration::from_millis(at.saturating_sub(now) as u64);
        deadline = deadline.min(after(wait.deadline));
        let wake = after(wait.retry_at).min(deadline);
        tokio::time::sleep_until(wake).await;
        if wake >= deadline {
            return Err(error);
        }
        probes = wait.refused_probes;
        last = Some(error);
    }
}

#[cfg(any(test, feature = "test-support"))]
pub async fn retry_send<T, F, Fut>(
    deadline: tokio::time::Instant,
    call: F,
) -> Result<T, crate::llm_runner_consumer::LlmRunnerConsumerError>
where
    F: FnMut() -> Fut,
    Fut:
        std::future::Future<Output = Result<T, crate::llm_runner_consumer::LlmRunnerConsumerError>>,
{
    retry_send_routed(deadline, None, "", call).await
}

pub async fn retry_send_routed<T, F, Fut>(
    deadline: tokio::time::Instant,
    recorder: Option<&dyn crate::routing_cooldown::RouteCooldownRecorder>,
    provider: &str,
    mut call: F,
) -> Result<T, crate::llm_runner_consumer::LlmRunnerConsumerError>
where
    F: FnMut() -> Fut,
    Fut:
        std::future::Future<Output = Result<T, crate::llm_runner_consumer::LlmRunnerConsumerError>>,
{
    use crate::llm_runner_consumer::{refusal_rule, LlmRunnerConsumerError};
    let deadline = deadline.min(
        tokio::time::Instant::now() + std::time::Duration::from_millis(MAX_ROUTING_WAIT_MS as u64),
    );
    let mut failures = 0;
    let mut last_wait: Option<RoutingWait> = None;
    loop {
        let error = match tokio::time::timeout_at(deadline, call()).await {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error)) => error,
            Err(_) => {
                if let Some(wait) = last_wait {
                    let detail: Value =
                        serde_json::from_str(&wait.expired_json()).expect("routing error JSON");
                    return Err(LlmRunnerConsumerError::Module {
                        method: "session.send".into(),
                        code: wait.reason,
                        message: detail["message"].as_str().unwrap().into(),
                        detail: Some(detail),
                    });
                }
                return Err(LlmRunnerConsumerError::Message(
                    "send deadline reached".into(),
                ));
            }
        };
        let LlmRunnerConsumerError::Module {
            method,
            code,
            detail,
            ..
        } = &error
        else {
            return Err(error);
        };
        // The refusal's code alone permits sending the same request again. A daemon
        // route refusal is the transport's to judge, and its caller's.
        if refusal_rule::daemon_route_refusal(method, code)
            || !refusal_rule::retryable_refusal_code(code)
        {
            return Err(error);
        }
        let now = now_ms();
        // The detail shapes only the timing of a wait the code already allows.
        let wait = match account_wait_with_routing(
            recorder,
            provider,
            code,
            detail.as_ref(),
            now,
            i64::MAX,
            failures,
        )
        .await
        {
            Some(wait) => wait,
            None => RoutingWait::retry_after(code, detail.as_ref(), now, i64::MAX, failures),
        };
        let wake = tokio::time::Instant::now()
            + std::time::Duration::from_millis(wait.retry_at.saturating_sub(now) as u64);
        if wake >= deadline {
            if !matches!(
                wait.reason.as_str(),
                "account_limit_exhausted"
                    | "account_pool_exhausted"
                    | "account_pool_reserve_limited"
                    | "account_hold"
            ) {
                tokio::time::sleep_until(deadline).await;
            }
            return Err(LlmRunnerConsumerError::Module {
                method: "session.send".into(),
                code: wait.reason.clone(),
                message: serde_json::from_str::<Value>(&wait.expired_json()).unwrap()["message"]
                    .as_str()
                    .unwrap()
                    .into(),
                detail: detail.clone(),
            });
        }
        last_wait = Some(wait);
        tokio::time::sleep_until(wake).await;
        failures += 1;
    }
}

/// A terminal run's receipt is immutable. The caller supplies a new episode's
/// send identity; admission retries inside this helper retain that new identity.
pub async fn retry_terminal_send<T, F, Fut>(
    deadline: tokio::time::Instant,
    recorder: &dyn crate::routing_cooldown::RouteCooldownRecorder,
    provider: &str,
    error: &Value,
    budget: &mut Option<i64>,
    failures: i64,
    call: F,
) -> Result<T, crate::llm_runner_consumer::LlmRunnerConsumerError>
where
    F: FnMut() -> Fut,
    Fut:
        std::future::Future<Output = Result<T, crate::llm_runner_consumer::LlmRunnerConsumerError>>,
{
    let now = now_ms();
    let remaining = deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .as_millis()
        .min(MAX_ROUTING_WAIT_MS as u128) as i64;
    let cap = *budget.get_or_insert(now.saturating_add(remaining));
    let wait =
        terminal_account_wait_with_routing(Some(recorder), provider, error, now, cap, failures)
            .await;
    if now >= cap || wait.retry_at > cap {
        let expired: Value =
            serde_json::from_str(&wait.expired_json()).expect("routing error JSON");
        let reset = error["resets_at_ms"]
            .as_i64()
            .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis)
            .map(|date| format!(" (routing's next check {})", date.format("%Y-%m-%dT%H:%MZ")))
            .unwrap_or_default();
        let code = error["provider_code"]
            .as_str()
            .unwrap_or(&wait.reason)
            .to_string();
        let kind = if crate::llm_runner_consumer::is_billing_wall_code(&code) {
            "billing"
        } else {
            "quota"
        };
        return Err(crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
            method: "run.status".into(),
            code,
            message: format!(
                "{provider}: account {kind} exhausted{reset}; {}; provider evidence: {error}",
                expired["message"].as_str().unwrap()
            ),
            detail: Some(json!({"routingWait": expired, "provider": error})),
        });
    }
    tokio::time::sleep(std::time::Duration::from_millis(
        wait.retry_at.saturating_sub(now) as u64,
    ))
    .await;
    let cap_deadline = tokio::time::Instant::now()
        + std::time::Duration::from_millis(cap.saturating_sub(now_ms()).max(0) as u64);
    retry_send_routed(deadline.min(cap_deadline), Some(recorder), provider, call).await
}

#[cfg(test)]
mod tests {
    /// The status poll already holds the worker's decoded run; the variant that takes it
    /// must give the same answer without decoding the run document again.
    #[test]
    fn mason_task_wait_for_answers_from_the_decoded_run_without_decoding_it_again() {
        use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        use serde_json::json;
        let scratch = ScratchDir::new("mason-task-wait-for");
        let store = open_migrated_for_tests(&dev_descriptor(
            "mason-task-wait-for",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "worker".into(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        let send = json!({"send_id": "send-1", "request": {"send_id": "send-1", "prompt": "x".repeat(600_000)}});
        for run in [
            json!({"latest_run_id": "run-1", "last_account_admission_at": 5, "run_sends": {"run-1": send.clone()}}),
            // A legacy run without an admission clock dates admission from its send.
            json!({"latest_run_id": "run-1", "run_sends": {"run-1": send}}),
        ] {
            store
                .set_task_substrate_run_json("worker", Some(&run.to_string()), 2)
                .unwrap();
            let task = store.get_task("worker").unwrap().unwrap();
            let state: crate::llm_runner_consumer::LlmRunnerRunState =
                serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
            let (shared, shared_peak) = crate::test_heap::peak_heap_bytes(|| {
                super::mason_task_wait_for(&store, &task, &state)
            });
            let (decoded, decoded_peak) =
                crate::test_heap::peak_heap_bytes(|| super::mason_task_wait(&store, &task));
            assert_eq!(shared, decoded, "{run}");
            assert!(
                decoded_peak > 600_000,
                "the decoding form holds the whole run: {decoded_peak} bytes"
            );
            assert!(
                shared_peak < 100_000,
                "the variant decoded the run again: {shared_peak} bytes"
            );
        }
    }

    #[test]
    fn mason_account_reprobe_makes_only_account_admission_clocks_due() {
        let future = 10_000_000;
        let original = serde_json::json!({
            "masonAccountPauseAt":1_000,"masonAccountPauseCause":"account_limit_exhausted",
            "unrelatedProgress":1_000,
            "masonAccountLaunchWait":{"wait":{"retry_at":future,"provider_resets_at_ms":future},"params":{"prompt":"retained launch"},"since":1_000},
            "slot_prompt":{"refused_sends":[
                {"effect_id":"account","recorded":{"send_id":"same-send"},"retry_at":future,
                 "refusal":{"code":"account_limit_exhausted","detail":{"class":"transient","reset_at_ms":future}}},
                {"effect_id":"transport","retry_at":future,"refusal":{"code":"open_failed"}},
                // Retryability is judged by code alone; a final account refusal
                // has its own code, so its clock is left alone.
                {"effect_id":"permanent","retry_at":future,"refusal":{"code":"account_selection_final"}}
            ]}
        });
        let task = prefrontal_core::manager::ManagerTaskRecord {
            progress_json: Some(original.to_string()),
            ..Default::default()
        };
        let mut expected = original;
        expected
            .as_object_mut()
            .unwrap()
            .remove("masonAccountPauseAt");
        expected["masonAccountLaunchWait"]["wait"]["retry_at"] = serde_json::json!(2_000);
        expected["slot_prompt"]["refused_sends"][0]["retry_at"] = serde_json::json!(2_000);
        assert_eq!(
            super::mason_account_reprobe_progress(&task, 2_000),
            Some(expected)
        );
    }

    #[tokio::test]
    async fn mason_account_wait_retry_delay_precedes_reset() {
        let now = 1_000_000;
        // No account is named, so routing can't simply pick another one: the wait
        // honours the retry delay ahead of the reset. (A named account's run end is
        // readmitted at once instead; the time binds only that account.)
        let detail = serde_json::json!({"provider_code":"account_limit_exhausted",
            "retry_after_secs":600.0, "resets_at_ms":now + 9_000_000});
        let wait =
            terminal_account_wait_with_routing(None, "provider", &detail, now, i64::MAX, 0).await;
        assert_eq!(wait.retry_at, now + 600_000);
        assert_eq!(wait.provider_resets_at_ms, Some(now + 9_000_000));
        for detail in [
            serde_json::json!({"retry_after_secs":1.5,"retry_after_s":600,"resets_at_ms":now + 9_000_000}),
            serde_json::json!({"retry_after_s":1.5,"resets_at_ms":now + 9_000_000}),
        ] {
            let wait =
                mason_account_wait("account_limit_exhausted", Some(&detail), now, 0).unwrap();
            assert_eq!(wait.retry_at, now + 1_500);
        }
    }

    #[tokio::test]
    async fn kimi_limit_credential_only_samples_readmit_once_then_use_bounded_wait() {
        use crate::llm_runner_consumer::kimi_limit_tests::{error, PAIRS};
        for (before, after) in PAIRS {
            assert!(!super::terminal_admission_wall(&error(before)));
            let error = error(after);
            let first = super::terminal_account_wait_with_routing(
                None,
                "kimi-for-coding",
                &error,
                1_000,
                61_000,
                0,
            )
            .await;
            assert_eq!(
                first.retry_at, 1_000,
                "the frozen credential names the exhausted account"
            );
            assert!(first.provider_gave_no_reset);
            assert_eq!(first.provider_resets_at_ms, None);
            let repeated = super::terminal_account_wait_with_routing(
                None,
                "kimi-for-coding",
                &error,
                1_000,
                61_000,
                1,
            )
            .await;
            assert_eq!(repeated.retry_at, 1_000 + 30 * 60_000);
            assert!(repeated.retry_at > repeated.deadline);
            assert!(repeated.expired_json().contains("account_limit_exhausted"));
            assert!(repeated.expired_json().contains("provider gave no reset"));
        }
    }
    #[test]
    fn mason_account_wait_honors_hints_and_bounds_only_the_reprobe_backoff() {
        let now = 10_000;
        for code in [
            "account_pool_reserve_limited",
            "account_pool_exhausted",
            "accounts_blocked",
            "account_selection_unavailable",
        ] {
            let wait = super::mason_account_wait(
                code,
                Some(&serde_json::json!({"reset_at_ms":now + 7 * 24 * 60 * 60_000})),
                now,
                0,
            )
            .unwrap();
            assert_eq!(wait.retry_at, now + 7 * 24 * 60 * 60_000);
            assert_eq!(wait.provider_resets_at_ms, Some(now + 7 * 24 * 60 * 60_000));
            assert_eq!(wait.deadline, i64::MAX);
            for (attempts, delay) in [
                (0, 120_000),
                (1, 240_000),
                (2, 480_000),
                (3, 900_000),
                (20, 900_000),
            ] {
                assert_eq!(
                    super::mason_account_wait(code, None, now, attempts)
                        .unwrap()
                        .retry_at,
                    now + delay
                );
            }
        }
        let wire = serde_json::json!({"class":"transient","routing_code":"account_pool_reserve_limited","retry_after_s":7200});
        assert_eq!(
            super::mason_account_wait("account_selection_refused", Some(&wire), now, 0)
                .unwrap()
                .retry_at,
            now + 7200_000
        );
        assert!(super::mason_account_wait(
            "account_selection_refused",
            Some(&serde_json::json!({"class":"permanent","routing_code":"admission_conflict"})),
            now,
            0
        )
        .is_none());
        let error = "no_route routing_v1_refusal={\"code\":\"no_route\",\"message\":\"unavailable\",\"detail\":{\"reason\":\"accounts_blocked\",\"reset_at_ms\":99999999}}";
        assert_eq!(
            super::mason_selection_wait(error, now, 0).unwrap().retry_at,
            99999999
        );
    }

    #[test]
    fn account_wait_preserves_multi_day_horizon_and_caps_recheck() {
        let now = 1_000_000;
        let reset = now + 236_099_000;
        for detail in [
            json!({"retry_after_secs":236099,"resets_at_ms":reset}),
            json!({"retry_after_s":236099,"reset_at_ms":reset}),
            json!({"retry_after":236099}),
            json!({"retry_after_ms":236099000}),
        ] {
            let wait =
                mason_account_wait("account_pool_reserve_limited", Some(&detail), now, 0).unwrap();
            assert_eq!(wait.retry_at, reset, "{detail}");
            assert_eq!(wait.next_recheck_at(now), now + 900_000, "{detail}");
        }
        let detail = json!({"routing_code":"no_route", "routing_detail":{"reason":"concurrency_full", "reset_at_ms":reset}});
        let wait =
            refusal_account_wait("account_selection_refused", Some(&detail), now, 0).unwrap();
        assert_eq!(wait.retry_at, reset);
        assert_eq!(wait.next_recheck_at(now), now + 900_000);
        assert_eq!(wait.provider_resets_at_ms, Some(reset));
        assert!(!wait.recheck_due(Some(now + 900_000), now + 899_999));
        assert!(wait.recheck_due(Some(now + 900_000), now + 900_000));
        assert!(!wait.recheck_due(None, now + 900_000));
    }

    #[test]
    fn a_refused_selection_is_asked_again_before_a_distant_reset() {
        use cortexkit_role_routing::errors::{NoRouteReason, Refusal, RefusalCode};
        let now = 1_000_000;
        let reset = now + 6 * 24 * 3_600_000;
        let mut pin = Refusal::no_route(NoRouteReason::NoAvailableModel, Some(reset as u64));
        pin.code = RefusalCode::PinUnavailable;
        for refusal in [
            Refusal::no_route(NoRouteReason::NoAvailableModel, Some(reset as u64)),
            pin,
        ] {
            let error = crate::routing_cooldown::v1_select_refusal_error(&refusal);
            let wait = RoutingWait::select_after(&error, now, i64::MAX, 0).unwrap();
            assert_eq!(wait.retry_at, reset, "{error}");
            assert_eq!(wait.next_recheck_at(now), now + 900_000, "{error}");
            assert_eq!(wait.next_recheck_at(reset - 1), reset, "{error}");
            assert_eq!(wait.retry_at_next_recheck(now).retry_at, now + 900_000);
        }
    }

    #[test]
    fn signed_reasoning_cause_mason_run_wait_reader() {
        for (name, error) in crate::broca_run_error_cause_samples::errors() {
            assert!(
                super::mason_run_wait(&error, None, 1_000).is_none(),
                "{name}"
            );
            assert!(!super::terminal_account_limit(&error), "{name}");
        }
    }
    use super::*;
    use crate::llm_runner_consumer::LlmRunnerConsumerError;
    use std::cell::RefCell;
    use tokio::time::{Duration, Instant};

    /// A fixed anthropic-platform cooldown reset, 2026-10-24T01:18:05Z.
    const LIVE_RESET_MS: i64 = 1_792_804_685_000;

    #[test]
    fn a_pin_refused_until_a_named_time_holds_until_then_plus_the_margin() {
        let route = "anthropic-platform/claude-opus-5-5";
        let message = pinned_route_waiting_message(route, "cooldown_active", LIVE_RESET_MS);
        let now = LIVE_RESET_MS - 6 * 3_600_000;
        let wait = RoutingWait::pinned_route(PINNED_ROUTE_WAITING, &message, now).unwrap();
        assert_eq!(wait.retry_at, LIVE_RESET_MS + PINNED_ROUTE_RETRY_MARGIN_MS);
        assert_eq!(
            wait.deadline,
            i64::MAX,
            "a pinned hold has no wait cap of its own"
        );
        assert_eq!(
            wait.message(),
            format!(
                "Waiting for anthropic-platform/claude-opus-5-5: routing reports it unavailable (cooldown_active). Prefrontal asks routing again at {} and resumes by itself.",
                chrono::DateTime::from_timestamp_millis(wait.retry_at)
                    .unwrap()
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            )
        );
        // The stored hold reads back the same.
        assert_eq!(
            RoutingWait::from_error_json(Some(&wait.error_json())),
            Some(wait)
        );
        // A reset already behind us retries a margin from now.
        let late =
            RoutingWait::pinned_route(PINNED_ROUTE_WAITING, &message, LIVE_RESET_MS + 5).unwrap();
        assert_eq!(
            late.retry_at,
            LIVE_RESET_MS + 5 + PINNED_ROUTE_RETRY_MARGIN_MS
        );
        // Only the typed code holds; the same words under another code, or a
        // refusal that names no time, do not.
        assert!(RoutingWait::pinned_route("executor_error", &message, now).is_none());
        assert!(RoutingWait::pinned_route(
            PINNED_ROUTE_WAITING,
            "pinned_route_unavailable: synth/x rejected by routing (caller_excluded); no fallback permitted",
            now
        )
        .is_none());
    }

    #[test]
    fn routing_wire_refusals_use_relative_seconds_not_reset_at_or_static_fallback() {
        for (code, delay) in [
            ("account_hold", 120_000),
            ("account_pool_exhausted", 300_000),
            ("account_pool_reserve_limited", 300_000),
            ("account_quota_unknown", 60_000),
            ("account_selection_unavailable", 1_000),
        ] {
            let wire = refusal_fixture(code);
            let wait = RoutingWait::account(code, wire.get("detail"), 5_000, 2_000_000, 0).unwrap();
            assert_eq!(wait.retry_at, 5_000 + delay, "{code}");
            assert_eq!(wait.reason, code);
        }
        assert!(RoutingWait::account("auth_required", None, 0, 1000, 0).is_none());
        assert!(
            RoutingWait::select("quota_or_cooldown_exhausted: unknown horizon", 0, 1000).is_none()
        );
    }

    #[test]
    fn exhausted_pool_refusal_keeps_the_recheck_without_claiming_a_refill() {
        let now = 1_796_187_405_099;
        let recheck = 1_796_188_287_503_i64;
        for (code, expected_retry_at) in [
            ("account_limit_exhausted", now + 883_000),
            (ACCOUNT_SELECTION_REFUSED, recheck),
        ] {
            let detail = json!({
                "class":"transient", "provider_code":code,
                "detail":{"routing_detail":{"code":"account_pool_exhausted","exclusions":[],"reset_at_ms":recheck}},
                "resets_at_ms":recheck, "retry_after_secs":883.0,
            });
            let wait = refusal_account_wait(code, Some(&detail), now, 0).unwrap();
            let saved = RoutingWait::from_error_json(Some(&wait.error_json())).unwrap();
            assert_eq!(saved.retry_at, expected_retry_at);
            assert_eq!(saved.provider_resets_at_ms, None);
            assert_eq!(saved.reading_resets_at_ms, None);
            assert!(saved.message().contains("asking again at"));
            assert!(!saved.message().contains("reset"), "{}", saved.message());
            if code == ACCOUNT_SELECTION_REFUSED {
                let status_wait = mason_run_wait(&detail, None, now).unwrap();
                assert_eq!(status_wait.retry_at, expected_retry_at);
                assert_eq!(status_wait.provider_resets_at_ms, None);
            }
        }
    }

    #[tokio::test]
    async fn terminal_named_account_wall_tries_admission_before_waiting_for_its_reset() {
        for reset in [None, Some(7 * 24 * 60 * 60_000)] {
            let error = json!({"provider_code":"account_limit_exhausted","account_ref":"acct-example-0001","resets_at_ms":reset});
            let wait = terminal_account_wait_with_routing(
                None,
                "any-provider",
                &error,
                10_000,
                1_810_000,
                0,
            )
            .await;
            assert_eq!(wait.retry_at, 10_000);
            assert_eq!(wait.provider_resets_at_ms, reset);
            assert_eq!(wait.deadline, 1_810_000);
        }
        let unnamed =
            json!({"provider_code":"account_limit_exhausted","resets_at_ms":7*24*60*60_000});
        let wait = terminal_account_wait_with_routing(
            None,
            "any-provider",
            &unnamed,
            10_000,
            1_810_000,
            0,
        )
        .await;
        assert!(
            wait.retry_at > wait.deadline,
            "unidentified account keeps its existing bounded policy"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn exhausted_pool_beyond_cap_fails_immediately_instead_of_waiting_silently() {
        let wire = refusal_fixture("account_pool_exhausted");
        let wait = RoutingWait::account(
            "account_pool_exhausted",
            wire.get("detail"),
            10_000,
            30_000,
            0,
        )
        .unwrap();
        assert_eq!(
            wait.retry_at, 310_000,
            "routing's horizon must not be clipped to the cap"
        );
        let start = Instant::now();
        let error = retry_send::<(), _, _>(start + Duration::from_secs(20), || async {
            Err(LlmRunnerConsumerError::Module {
                method: "session.send".into(),
                code: "account_selection_refused".into(),
                message: wire["message"].as_str().unwrap().into(),
                detail: Some(broca_account_detail(&wire)),
            })
        })
        .await
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("account_pool_exhausted: routing wait cap reached"));
        assert_eq!(Instant::now().duration_since(start), Duration::ZERO);
    }

    #[test]
    fn account_limit_without_reset_uses_reading_or_bounded_reprobe_never_invents_reset() {
        // Broca's ProviderError shape, with the prospective Kimi weekly-limit
        // 403: the provider_code is typed but resets_at_ms is absent.
        let error = json!({"class":"transient","status":403,"provider_code":"account_limit_exhausted","account_ref":"acct-example-0002","limit_window":"seven_day","message":"weekly usage limit exhausted"});
        assert!(
            crate::llm_runner_consumer::broca_quota_exhaustion(&error, 10_000)
                .unwrap()
                .resets_at_ms
                .is_none()
        );
        let mut hinted = error.clone();
        hinted["retry_after_secs"] = json!(300);
        assert!(
            crate::llm_runner_consumer::broca_quota_exhaustion(&hinted, 10_000)
                .unwrap()
                .resets_at_ms
                .is_none(),
            "a retry hint is not a provider refill time"
        );
        for (failures, delay) in [
            (0, 900_000),
            (1, 1_800_000),
            (2, 3_600_000),
            (5, 21_600_000),
            (20, 21_600_000),
        ] {
            let wait = RoutingWait::account_with_reading(
                "account_limit_exhausted",
                Some(&error),
                None,
                10_000,
                i64::MAX,
                failures,
            )
            .unwrap();
            assert_eq!(wait.retry_at, 10_000 + delay);
            assert!(wait.provider_gave_no_reset);
            assert!(wait.reading_resets_at_ms.is_none());
            assert!(wait
                .message()
                .ends_with("(re-probe; provider gave no reset)"));
        }
        let reset = 1_791_000_000_000;
        let wait = RoutingWait::account_with_reading(
            "account_limit_exhausted",
            Some(&error),
            Some(reset),
            10_000,
            1_810_000,
            0,
        )
        .unwrap();
        assert_eq!(
            wait.retry_at, reset,
            "a real routing reading wins over the guessed backoff"
        );
        assert!(
            wait.retry_at > wait.deadline,
            "a weekly wall fails resumably rather than holding a slot for hours"
        );
        assert!(wait.expired_json().contains("routing reading resets_at"));
        assert!(
            wait.provider_gave_no_reset,
            "the routing reading is not relabeled as a provider reset"
        );
    }

    #[test]
    fn elapsed_account_reset_backs_off_refused_probes_within_the_deadline() {
        let now = LIVE_RESET_MS + 1;
        let detail = json!({"resets_at_ms":LIVE_RESET_MS,"retry_after_secs":0});
        for (probes, delay) in [
            (0, 15_000),
            (1, 30_000),
            (2, 60_000),
            (3, 120_000),
            (4, 240_000),
            (5, 300_000),
            (516, 300_000),
        ] {
            let wait = RoutingWait::account(
                "account_limit_exhausted",
                Some(&detail),
                now,
                i64::MAX,
                probes,
            )
            .unwrap();
            assert_eq!(wait.retry_at, now + delay);
            assert_eq!(wait.provider_resets_at_ms, Some(LIVE_RESET_MS));
            assert_eq!(wait.message(), format!("waiting for account_limit_exhausted; asking again at {} (re-probe; provider reset already elapsed)", chrono::DateTime::from_timestamp_millis(now + delay).unwrap().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)));
            let mason =
                mason_account_wait("account_limit_exhausted", Some(&detail), now, probes).unwrap();
            assert_eq!(mason.retry_at, now + delay);
            let capped = RoutingWait::account(
                "account_limit_exhausted",
                Some(&detail),
                now,
                now + 10_000,
                probes,
            )
            .unwrap();
            assert_eq!(capped.retry_at, capped.deadline);
            let reading = RoutingWait::account_with_reading(
                "account_limit_exhausted",
                None,
                Some(LIVE_RESET_MS),
                now,
                i64::MAX,
                probes,
            )
            .unwrap();
            assert_eq!(reading.retry_at, now + delay);
        }
        let future = json!({"resets_at_ms":now + 60_000});
        let wait =
            RoutingWait::account("account_limit_exhausted", Some(&future), now, i64::MAX, 516)
                .unwrap();
        assert_eq!(
            wait.retry_at,
            now + 60_000,
            "a future reset is not postponed by the probe count"
        );
    }

    #[test]
    fn elapsed_selection_and_pinned_resets_share_the_account_recheck_backoff() {
        let now = LIVE_RESET_MS + 1;
        let legacy = format!(
            "quota_or_cooldown_exhausted: Earliest route wall expiry (until_ms={LIVE_RESET_MS})."
        );
        let v1 = format!("no_route routing_v1_refusal={{\"code\":\"no_route\",\"message\":\"unavailable\",\"detail\":{{\"reset_at_ms\":{LIVE_RESET_MS}}}}}");
        let pin = pinned_route_waiting_message(
            "google/gemini-4-carbon",
            "account_limit_exhausted",
            LIVE_RESET_MS,
        );
        for probes in 0..=6 {
            let delay =
                [15_000, 30_000, 60_000, 120_000, 240_000, 300_000, 300_000][probes as usize];
            for error in [&legacy, &v1] {
                let wait = RoutingWait::select_after(error, now, i64::MAX, probes).unwrap();
                assert_eq!(wait.retry_at, now + delay);
                assert_eq!(wait.refused_probes, probes + 1);
                assert_eq!(
                    RoutingWait::from_error_json(Some(&wait.error_json()))
                        .unwrap()
                        .refused_probes,
                    probes + 1
                );
                assert_eq!(
                    RoutingWait::select_after(error, now, now + 1, probes)
                        .unwrap()
                        .retry_at,
                    now + 1
                );
            }
            let wait =
                RoutingWait::pinned_route_after(PINNED_ROUTE_WAITING, &pin, now, probes).unwrap();
            assert_eq!(wait.retry_at, now + delay);
            assert_eq!(wait.provider_resets_at_ms, Some(LIVE_RESET_MS));
            assert_eq!(wait.pinned_route.unwrap().resets_at_ms, now + delay);
        }
        let mut legacy_wait: Value = serde_json::from_str(
            &RoutingWait::select(&legacy, now, i64::MAX)
                .unwrap()
                .error_json(),
        )
        .unwrap();
        legacy_wait["routingWait"]
            .as_object_mut()
            .unwrap()
            .remove("refused_probes");
        assert_eq!(
            RoutingWait::from_error_json(Some(&legacy_wait.to_string()))
                .unwrap()
                .refused_probes,
            0,
            "stored waits from before the backoff remain readable"
        );
    }

    /// BROCA's pinned `routing_unavailable` refusal goldens
    /// (`test-vectors/broca-routing-unavailable-v1/`): each file is a whole
    /// error object, decoded here the way core receives it from the subc call.
    /// The first element names the `detail.reason` the file pins.
    const ROUTING_UNAVAILABLE_VECTORS: &[(&str, &str)] = &[
        (
            "unreachable",
            include_str!(
                "../../../test-vectors/broca-routing-unavailable-v1/routing_unavailable.unreachable.json"
            ),
        ),
        (
            "no_decision_within_budget",
            include_str!(
                "../../../test-vectors/broca-routing-unavailable-v1/routing_unavailable.no_decision_within_budget.json"
            ),
        ),
        (
            "invalid_pick",
            include_str!(
                "../../../test-vectors/broca-routing-unavailable-v1/routing_unavailable.invalid_pick.json"
            ),
        ),
    ];

    /// One pinned golden as the subc error body core receives from BROCA.
    fn broca_routing_unavailable_body(reason: &str) -> subc_protocol::ErrorBody {
        let (_, bytes) = ROUTING_UNAVAILABLE_VECTORS
            .iter()
            .find(|(name, _)| *name == reason)
            .expect("pinned routing_unavailable reason");
        serde_json::from_str(bytes).expect("pinned vector decodes as an error body")
    }

    /// Broca wraps a routing refusal as `account_selection_refused`, preserving the
    /// routing reply's detail and adding its original code as `detail.routing_code`.
    fn broca_account_detail(wire: &Value) -> Value {
        let mut detail = wire["detail"].clone();
        detail["routing_code"] = wire["code"].clone();
        detail["class"] = json!("transient");
        detail
    }

    fn routing_unavailable_refusal(reason: &str) -> LlmRunnerConsumerError {
        let body = broca_routing_unavailable_body(reason);
        LlmRunnerConsumerError::Module {
            method: "session.send".into(),
            code: body.code,
            message: body.message,
            detail: body.detail,
        }
    }

    #[test]
    fn broca_routing_unavailable_vectors_pin_transient_retries_on_both_send_paths() {
        use sha2::{Digest, Sha256};
        // The bytes core retries are BROCA's own, pinned by the capture's sums.
        let sums = include_str!("../../../test-vectors/broca-routing-unavailable-v1/SHA256SUMS");
        assert_eq!(ROUTING_UNAVAILABLE_VECTORS.len(), 3);
        assert_eq!(sums.lines().count(), 3);
        for (reason, bytes) in ROUTING_UNAVAILABLE_VECTORS {
            let file = format!("routing_unavailable.{reason}.json");
            let expected = sums
                .lines()
                .filter_map(|line| line.split_once("  "))
                .find(|(_, name)| *name == file)
                .expect("vector pinned in SHA256SUMS")
                .0;
            assert_eq!(
                format!("{:x}", Sha256::digest(bytes.as_bytes())),
                expected,
                "{reason}"
            );
            let body: subc_protocol::ErrorBody = serde_json::from_str(bytes).unwrap();
            assert_eq!(body.code, "routing_unavailable", "{reason}");
            let detail = body.detail.as_ref().expect("refusal carries detail");
            assert_eq!(detail["reason"].as_str(), Some(*reason), "{reason}");
            assert_eq!(detail["class"].as_str(), Some("transient"), "{reason}");
            if *reason == "no_decision_within_budget" {
                assert_eq!(detail["budget_ms"].as_u64(), Some(1_500), "{reason}");
            } else {
                assert!(detail.get("budget_ms").is_none(), "{reason}");
            }
            for body in [
                body,
                // Core matches on code and detail.class, never on the
                // human-readable message: a reworded BROCA release keeps the
                // same verdict on both send paths.
                serde_json::from_value({
                    let mut wire: Value = serde_json::from_str(bytes).unwrap();
                    wire["message"] = json!("a future BROCA release reworded this text");
                    wire
                })
                .unwrap(),
            ] {
                assert!(
                    !crate::llm_runner_consumer::is_permanent_send_refusal(
                        &LlmRunnerConsumerError::Module {
                            method: "session.send".into(),
                            code: body.code.clone(),
                            message: body.message.clone(),
                            detail: body.detail.clone(),
                        }
                    ),
                    "{reason}: the launch retry keeps the refusal"
                );
                assert!(
                    crate::llm_runner_consumer::refused_send::retryable_send_refusal(&body),
                    "{reason}: the worker resend check keeps the refusal"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn send_retries_transient_routing_unavailable_with_each_reason_and_fallback() {
        for reason in ["unreachable", "no_decision_within_budget", "invalid_pick"] {
            let start = Instant::now();
            let calls = RefCell::new(Vec::new());
            let result = retry_send(start + Duration::from_secs(300), || {
                let n = calls.borrow().len();
                calls.borrow_mut().push((
                    Instant::now().duration_since(start),
                    "same-send-id",
                    "same-payload",
                ));
                async move {
                    if n < 8 {
                        Err(routing_unavailable_refusal(reason))
                    } else {
                        Ok("answer")
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(result, "answer", "{reason}");
            let expected: Vec<_> = [0, 1, 3, 7, 15, 31, 63, 127, 191]
                .into_iter()
                .map(|s| (Duration::from_secs(s), "same-send-id", "same-payload"))
                .collect();
            assert_eq!(*calls.borrow(), expected, "{reason}");
        }
    }

    /// The refusal's code alone decides: a code the runner contract does not list as
    /// retryable is final whatever `detail.class` says, including an `open_failed`, a
    /// code this build does not know and the retired `credentials_unavailable`.
    #[tokio::test(start_paused = true)]
    async fn send_does_not_retry_final_codes_whatever_their_class() {
        for (code, detail) in [
            ("delivery_unsupported", json!({"class": "transient"})),
            ("fork_unsupported", json!({"class": "transient"})),
            ("template_part_gone", json!({"class": "transient"})),
            ("open_failed", json!({"class": "transient"})),
            ("open_failed", json!({})),
            ("variant_unsupported", json!({"class": "transient"})),
            ("credentials_unavailable", json!({"class": "transient"})),
            (
                "future_transient_refusal",
                json!({"class": "transient", "retry_after_s": 9}),
            ),
        ] {
            let start = Instant::now();
            let calls = std::cell::Cell::new(0);
            let error = retry_send::<(), _, _>(start + Duration::from_secs(20), || {
                calls.set(calls.get() + 1);
                let detail = detail.clone();
                async move {
                    Err(LlmRunnerConsumerError::Module {
                        method: "session.send".into(),
                        code: code.into(),
                        message: "refused".into(),
                        detail: Some(detail),
                    })
                }
            })
            .await
            .unwrap_err();
            assert_eq!(calls.get(), 1, "{code}");
            assert_eq!(Instant::now().duration_since(start), Duration::ZERO);
            let LlmRunnerConsumerError::Module {
                code: actual_code,
                message,
                detail: actual_detail,
                ..
            } = error
            else {
                panic!("expected the original refusal");
            };
            assert_eq!(actual_code, code);
            assert_eq!(message, "refused");
            assert_eq!(actual_detail, Some(detail));
        }
    }

    /// A retryable code waits the runner's retry hint, whether `detail.class` is absent,
    /// the opposite of the code or a value this build does not know.
    #[tokio::test(start_paused = true)]
    async fn send_retries_transient_refusal_at_retry_after_seconds_whatever_its_class() {
        for class in [
            json!("transient"),
            json!("permanent"),
            json!("sideways"),
            Value::Null,
        ] {
            let start = Instant::now();
            let calls = RefCell::new(Vec::new());
            let result = retry_send(start + Duration::from_secs(20), || {
                let n = calls.borrow().len();
                calls
                    .borrow_mut()
                    .push(Instant::now().duration_since(start));
                let mut detail = json!({"retry_after_s": 9});
                if !class.is_null() {
                    detail["class"] = class.clone();
                }
                async move {
                    if n == 0 {
                        Err(LlmRunnerConsumerError::Module {
                            method: "session.send".into(),
                            code: "transient".into(),
                            message: "try later".into(),
                            detail: Some(detail),
                        })
                    } else {
                        Ok("answer")
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(result, "answer");
            assert_eq!(
                calls.borrow().as_slice(),
                &[Duration::ZERO, Duration::from_secs(9)],
                "{class}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn send_transient_refusal_is_preserved_at_deadline_and_thirty_minute_cap() {
        for (deadline_s, elapsed_s, attempts, last_attempt_s) in
            [(20, 20, 5, 15), (31 * 60, 30 * 60, 34, 1791)]
        {
            let start = Instant::now();
            let calls = RefCell::new(Vec::new());
            let error = retry_send::<(), _, _>(start + Duration::from_secs(deadline_s), || {
                calls
                    .borrow_mut()
                    .push(Instant::now().duration_since(start));
                async { Err(routing_unavailable_refusal("no_decision_within_budget")) }
            })
            .await
            .unwrap_err();
            assert_eq!(
                Instant::now().duration_since(start),
                Duration::from_secs(elapsed_s)
            );
            assert_eq!(calls.borrow().len(), attempts);
            assert_eq!(
                calls.borrow().last(),
                Some(&Duration::from_secs(last_attempt_s))
            );
            let LlmRunnerConsumerError::Module {
                code,
                message,
                detail,
                ..
            } = error
            else {
                panic!("expected a routing refusal at the retry bound");
            };
            assert_eq!(code, "routing_unavailable");
            assert_eq!(message, "routing_unavailable: routing wait cap reached");
            assert_eq!(
                detail,
                Some(json!({
                    "reason": "no_decision_within_budget", "class": "transient", "budget_ms": 1_500
                }))
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn sidekick_reader_retries_same_send_at_account_retry_time_and_names_cap() {
        let wire = refusal_fixture("account_quota_unknown");
        let start = Instant::now();
        let calls = RefCell::new(Vec::new());
        let result = retry_send(start + Duration::from_secs(121), || {
            let n = calls.borrow().len();
            calls.borrow_mut().push((
                Instant::now().duration_since(start),
                "same-send-id",
                "same-payload",
            ));
            let wire = wire.clone();
            async move {
                if n == 0 {
                    Err(LlmRunnerConsumerError::Module {
                        method: "session.send".into(),
                        code: "account_selection_refused".into(),
                        message: wire["message"].as_str().unwrap().into(),
                        detail: Some(broca_account_detail(&wire)),
                    })
                } else {
                    Ok("answer")
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(result, "answer");
        assert_eq!(
            calls.borrow().as_slice(),
            &[
                (Duration::ZERO, "same-send-id", "same-payload"),
                (Duration::from_secs(60), "same-send-id", "same-payload")
            ]
        );
        let start = Instant::now();
        let error = retry_send::<(), _, _>(start + Duration::from_secs(20), || async {
            Err(LlmRunnerConsumerError::Module {
                method: "session.send".into(),
                code: "account_selection_refused".into(),
                message: wire["message"].as_str().unwrap().into(),
                detail: Some(broca_account_detail(&wire)),
            })
        })
        .await
        .unwrap_err();
        assert_eq!(
            Instant::now().duration_since(start),
            Duration::from_secs(20)
        );
        assert!(error
            .to_string()
            .contains("account_quota_unknown: routing wait cap reached"));
    }

    #[tokio::test(start_paused = true)]
    async fn send_timeout_after_an_account_wait_keeps_the_refusal_named_and_neutral() {
        let wire = refusal_fixture("account_quota_unknown");
        let calls = std::cell::Cell::new(0);
        let error = retry_send::<(), _, _>(
            tokio::time::Instant::now() + Duration::from_secs(61),
            || {
                let n = calls.get();
                calls.set(n + 1);
                let wire = wire.clone();
                async move {
                    if n == 0 {
                        Err(LlmRunnerConsumerError::Module {
                            method: "session.send".into(),
                            code: "account_selection_refused".into(),
                            message: wire["message"].as_str().unwrap().into(),
                            detail: Some(broca_account_detail(&wire)),
                        })
                    } else {
                        std::future::pending().await
                    }
                }
            },
        )
        .await
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("account_quota_unknown: routing wait cap reached"));
    }
}

#[cfg(test)]
mod terminal_loop_tests {
    use super::*;
    use crate::routing_cooldown::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Recorder;

    #[tokio::test(start_paused = true)]
    async fn kimi_limit_short_call_samples_send_once_then_return_named_cap() {
        use crate::llm_runner_consumer::kimi_limit_tests::{error, CREDENTIAL, PAIRS};
        for (_, after) in PAIRS {
            let error = error(after);
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(75);
            let sends = AtomicUsize::new(0);
            let mut budget = None;
            let mut refused = None;
            for episode in 0..2 {
                let result = retry_terminal_send(
                    deadline,
                    &Recorder,
                    "kimi-for-coding",
                    &error,
                    &mut budget,
                    episode,
                    || {
                        sends.fetch_add(1, Ordering::SeqCst);
                        std::future::ready(Ok(()))
                    },
                )
                .await;
                if let Err(error) = result {
                    refused = Some(error);
                    break;
                }
            }
            assert_eq!(sends.load(Ordering::SeqCst), 1);
            let refused = refused.unwrap().to_string();
            assert!(refused.contains("account_limit_exhausted"), "{refused}");
            assert!(refused.contains(CREDENTIAL), "{refused}");
            assert!(refused.contains("provider gave no reset"), "{refused}");
        }
    }
    impl RouteCooldownRecorder for Recorder {
        fn record_cooldown<'a>(
            &'a self,
            _: RouteCooldownUpdate,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>>
        {
            Box::pin(async { Ok(()) })
        }
        fn select_route<'a>(
            &'a self,
            _: RouteSelectInput,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<RouteSelectResult, String>> + Send + 'a>,
        > {
            Box::pin(async { Err("no route".into()) })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn typed_account_wall_cannot_resend_same_account_until_reader_timeout() {
        let error = crate::llm_runner_consumer::code_assist_account_limit_error();
        assert_eq!(error["class"], "transient");
        assert_eq!(error["provider_code"], "account_limit_exhausted");
        assert!(terminal_admission_wall(&error));
        let started = tokio::time::Instant::now();
        let deadline = started + std::time::Duration::from_secs(75);
        let sends = AtomicUsize::new(0);
        let mut budget = None;
        let mut refused = None;
        for episode in 0..10 {
            let result = retry_terminal_send(
                deadline,
                &Recorder,
                "google",
                &error,
                &mut budget,
                episode,
                || {
                    sends.fetch_add(1, Ordering::SeqCst);
                    std::future::ready(Ok(()))
                },
            )
            .await;
            if let Err(error) = result {
                refused = Some(error);
                break;
            }
        }
        assert_eq!(
            sends.load(Ordering::SeqCst),
            1,
            "a named wall permits one fresh-account admission, not an unbounded resend loop"
        );
        let refused = refused.unwrap().to_string();
        assert!(refused.contains("account_limit_exhausted"), "{refused}");
        assert!(
            refused.contains("account quota exhausted (routing's next check 2027-01-17T07:12Z)"),
            "{refused}"
        );
        assert!(refused.contains("1800169950500"), "{refused}");
        assert!(refused.contains("acct-g"), "{refused}");
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);
    }

    /// A routing that cannot read an account's reset.
    struct UnreadableAccounts;
    impl RouteCooldownRecorder for UnreadableAccounts {
        fn record_cooldown<'a>(
            &'a self,
            _: RouteCooldownUpdate,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>>
        {
            Box::pin(async { Ok(()) })
        }
        fn select_route<'a>(
            &'a self,
            _: RouteSelectInput,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<RouteSelectResult, String>> + Send + 'a>,
        > {
            Box::pin(async { Err("no route".into()) })
        }
        fn account_reset<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Option<i64>, String>> + Send + 'a>,
        > {
            Box::pin(async { Err("outcome unknown: connection reset".into()) })
        }
    }

    /// A failed account reading still yields the bounded re-probe wait, and
    /// the failure is written for the operator instead of vanishing.
    #[tokio::test]
    async fn an_unreadable_account_reading_is_logged_and_the_reprobe_wait_is_kept() {
        let error = json!({"provider_code": "account_limit_exhausted", "account_ref": "acct-k"});
        let wait = account_wait_with_routing(
            Some(&UnreadableAccounts),
            "kimi",
            "account_limit_exhausted",
            Some(&error),
            10_000,
            i64::MAX,
            0,
        )
        .await
        .unwrap();
        assert_eq!(wait.retry_at, 10_000 + 900_000);
        assert!(wait.provider_gave_no_reset);
        assert_eq!(wait.reading_resets_at_ms, None);
        let lines = WAIT_LOG_LINES.with(|lines| lines.borrow().clone());
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].contains("provider kimi account acct-k")
                && lines[0].contains("outcome unknown: connection reset"),
            "{lines:?}"
        );
    }

    #[tokio::test]
    async fn named_billing_wall_also_stops_repeated_account_admissions() {
        let error = crate::llm_runner_consumer::billing_exhausted_xai_account_error();
        assert!(terminal_admission_wall(&error));
        let first =
            terminal_account_wait_with_routing(None, "xai", &error, 10_000, 75_000, 0).await;
        let repeated =
            terminal_account_wait_with_routing(None, "xai", &error, 10_000, 75_000, 1).await;
        assert_eq!(first.retry_at, 10_000);
        assert!(repeated.retry_at > repeated.deadline);
        let named = crate::llm_runner_consumer::broca_quota_exhaustion(&error, 10_000).unwrap();
        assert!(crate::llm_runner_consumer::provider_billing_wall_update(
            &named,
            "xai",
            "xai/grok".into(),
            "xai/grok".into(),
            10_000
        )
        .is_none());
        let provider = crate::llm_runner_consumer::broca_quota_exhaustion(
            &crate::llm_runner_consumer::billing_exhausted_xai_no_account_error(),
            10_000,
        )
        .unwrap();
        let update = crate::llm_runner_consumer::provider_billing_wall_update(
            &provider,
            "xai",
            "xai/grok".into(),
            "xai/grok".into(),
            10_000,
        )
        .unwrap();
        assert!(update.provider_wide);
        assert_eq!(
            update.wall_class,
            Some(prefrontal_core::manager::rate_limit::ProviderWallClass::Billing)
        );
    }
}

#[cfg(test)]
mod grouped_refusal_tests {
    use super::*;

    #[test]
    fn selection_wait_uses_attributed_earliest_wall_not_group_order() {
        let groups = "out of credit: 1 (xai/grok, until_ms=9000); cooldown active: 1 (google/model, until_ms=7000)";
        let earliest =
            "Earliest route wall expiry: google/model (until_ms=7000); other fences may remain.";
        for message in [
            format!("{groups}. {earliest}"),
            format!("{earliest} {groups}"),
        ] {
            let error = format!("quota_or_cooldown_exhausted: {message}");
            let wait = RoutingWait::select(&error, 1000, 10000).unwrap();
            assert_eq!(wait.retry_at, 7000);
        }
        assert_eq!(
            route_wall_expiry_ms(
                "quota_or_cooldown_exhausted: Earliest route wall expiry (until_ms=8000)."
            ),
            Some(8000)
        );
    }
}

#[cfg(test)]
mod v1_select_refusal_tests {
    use super::*;
    use crate::routing_cooldown::v1_select_refusal_error;
    use cortexkit_role_routing::errors::{
        NoRouteReason, PinUnavailableReason, Refusal, RefusalCode,
    };

    const NOW: i64 = 1_000_000;
    const DEADLINE: i64 = NOW + MAX_ROUTING_WAIT_MS;

    #[test]
    fn a_timed_no_route_waits_until_routing_s_reset() {
        let reset = NOW + 600_000;
        let error = v1_select_refusal_error(&Refusal::no_route(
            NoRouteReason::QuotaOrCooldown,
            Some(reset as u64),
        ));
        let wait = RoutingWait::select(&error, NOW, DEADLINE).unwrap();
        assert_eq!(wait.retry_at, reset);
        assert_eq!(wait.reason, "no_route");
        assert_eq!(wait.deadline, DEADLINE);
        // A reset past the caller's deadline waits only until the deadline.
        let late = v1_select_refusal_error(&Refusal::no_route(
            NoRouteReason::AccountsBlocked,
            Some((DEADLINE + 1) as u64),
        ));
        assert_eq!(
            RoutingWait::select(&late, NOW, DEADLINE).unwrap().retry_at,
            DEADLINE
        );
    }

    #[test]
    fn a_timed_pin_refusal_waits_until_routing_s_reset() {
        let reset = NOW + 90_000;
        let error = v1_select_refusal_error(&Refusal::pin_unavailable(
            "prov/model:high",
            PinUnavailableReason::Cooldown,
            Some(reset as u64),
        ));
        let wait = RoutingWait::select(&error, NOW, DEADLINE).unwrap();
        assert_eq!(wait.retry_at, reset);
        assert_eq!(wait.reason, "pin_unavailable");
    }

    #[test]
    fn untimed_v1_refusals_do_not_wait() {
        for refusal in [
            Refusal::no_route(NoRouteReason::AccountsBlocked, None),
            Refusal::no_route(NoRouteReason::AllInadequate, None),
            Refusal::pin_unavailable("prov/model", PinUnavailableReason::UnknownModel, None),
            Refusal::new(
                RefusalCode::AccountSelectionUnavailable,
                "the allocator cannot choose right now",
            ),
            Refusal::consumer_not_owned("mason"),
        ] {
            let error = v1_select_refusal_error(&refusal);
            assert_eq!(RoutingWait::select(&error, NOW, DEADLINE), None, "{error}");
        }
        // The older op's word still waits when the older op says it.
        assert!(RoutingWait::select(
            "route.select handler error account_selection_unavailable: busy",
            NOW,
            DEADLINE
        )
        .is_some());
    }

    /// Only the typed body decides: a v1 refusal whose text reads like the
    /// older op's timed wall, or whose unknown code carries a reset, is not
    /// waited on.
    #[test]
    fn v1_refusal_text_is_never_read_for_a_wait() {
        let mut refusal = Refusal::no_route(NoRouteReason::NoAvailableModel, None);
        refusal.message = format!(
            "quota_or_cooldown_exhausted: Earliest route wall expiry (until_ms={})",
            NOW + 5_000
        );
        let error = v1_select_refusal_error(&refusal);
        assert_eq!(RoutingWait::select(&error, NOW, DEADLINE), None);
        let mut unknown = Refusal::new(RefusalCode::parse("future_code"), "later");
        unknown
            .detail
            .insert("reset_at_ms".into(), serde_json::json!(NOW + 5_000));
        let error = v1_select_refusal_error(&unknown);
        assert_eq!(RoutingWait::select(&error, NOW, DEADLINE), None);
    }

    #[test]
    fn a_spent_v1_wait_is_a_wait_cap_error() {
        let error = v1_select_refusal_error(&Refusal::no_route(
            NoRouteReason::QuotaOrCooldown,
            Some((NOW + 1) as u64),
        ));
        let wait = RoutingWait::select(&error, NOW, DEADLINE).unwrap();
        let expired: serde_json::Value = serde_json::from_str(&wait.expired_json()).unwrap();
        assert!(wait_cap_error(expired["message"].as_str().unwrap()));
        assert!(wait_cap_error("pin_unavailable: routing wait cap reached"));
        assert!(!wait_cap_error("no_route: no route meets the request"));
    }
}

#[cfg(test)]
mod rendered_refusal_code_tests {
    use super::*;

    const NOW: i64 = 1_000_000;
    const DEADLINE: i64 = NOW + MAX_ROUTING_WAIT_MS;

    /// The older route.select's refusal is decided by its code. A refusal
    /// whose message merely mentions a waitable code is not waited on, and a
    /// reworded message under a waitable code still is.
    #[test]
    fn the_older_selection_refusal_waits_by_its_code_not_its_words() {
        let until = NOW + 60_000;
        for error in [
            format!("route.select handler error invalid_requirements: requirements name quota_or_cooldown_exhausted. Earliest route wall expiry: lab/model (until_ms={until})"),
            "route.select handler error no_adequate_route: lab/model was rejected (account_selection_unavailable)".to_string(),
            "route.select handler error all_routes_inadequate: selection_unavailable for every candidate".to_string(),
        ] {
            assert_eq!(RoutingWait::select(&error, NOW, DEADLINE), None, "{error}");
        }
        let walled = RoutingWait::select(
            &format!("route.select handler error quota_or_cooldown_exhausted: every route rests. Earliest route wall expiry: lab/model (until_ms={until})"),
            NOW,
            DEADLINE,
        )
        .unwrap();
        assert_eq!(walled.reason, "quota_or_cooldown_exhausted");
        assert_eq!(walled.retry_at, until);
        let busy = RoutingWait::select(
            "route.select: module error selection_unavailable: the allocator is busy",
            NOW,
            DEADLINE,
        )
        .unwrap();
        assert_eq!(busy.reason, "selection_unavailable");
    }

    /// A spent wait is recognised by the code it names, not by an account
    /// code mentioned elsewhere in the text.
    #[test]
    fn a_spent_wait_is_named_by_its_code() {
        assert!(wait_cap_error(
            "account_hold: routing wait cap reached; routing retry_at 2026-10-08T04:00:00.000Z"
        ));
        assert!(!wait_cap_error(
            "provider_error: routing wait cap reached while upstream said account_hold"
        ));
    }
}
