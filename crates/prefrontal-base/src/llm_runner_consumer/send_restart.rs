use super::*;

/// Deadline for one `session.send` to a runner, covering the worker launch's
/// first send and later sends. A runner may spend its full 10 s plan fetch
/// before answering with a typed refusal (for example `fetch_unavailable`),
/// so the send deadline adds margin above that fetch: firing at 10 s turns
/// that refusal into `outcome_unknown (Deadline)` instead of letting it land.
/// The `session.send_status` probe fallback keeps the shorter `CALL_TIMEOUT`.
pub(crate) const SESSION_SEND_TIMEOUT: Duration = Duration::from_secs(15);

/// Budget for retrying a `scope_freeze_busy` send with unchanged bytes. It
/// comfortably exceeds one `SESSION_SEND_TIMEOUT` send attempt.
pub(crate) const SCOPE_FREEZE_BUSY_BUDGET: Duration = Duration::from_secs(300);

/// Per-attempt call deadline: sends get the longer `SESSION_SEND_TIMEOUT`,
/// every other call keeps `CALL_TIMEOUT`.
pub(crate) fn timeout_for_send(is_send: bool) -> Duration {
    if is_send {
        SESSION_SEND_TIMEOUT
    } else {
        CALL_TIMEOUT
    }
}

/// Whether a failed send may be made again with the same bytes inside the restart retry
/// budget. Only the transport's cases qualify: a daemon route refusal it classes
/// retryable, a lost receipt, a stale route handle. A runner's own refusal is never
/// retried here, whatever its message says; the caller decides it by its code.
pub(super) fn retryable(error: &CallError) -> bool {
    // A daemon-upgrade refusal waits for connection readiness, not the
    // ordinary runner restart delay. The request keeps its own deadline.
    if crate::scope_owner::upgrade_readiness::is_upgrade_call_refusal(error) {
        return false;
    }
    if let Some(body) = crate::route_open::refusal_body(error) {
        return subc_client_rs::is_retryable_route_open_code(&body.code);
    }
    match error {
        CallError::OutcomeUnknown(_) | CallError::StaleRouteHandle(_) => true,
        CallError::Module(body) => subc_client_rs::is_retryable_route_open_code(&body.code),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn broca_restart_retry_preserves_unknown_over_a_later_not_sent() {
        let mut calls = 0;
        let result = retry_keyed_send(
            PLAN_ADMISSION_RETRY_BUDGET,
            PLAN_ADMISSION_RETRY_BACKOFF,
            false,
            || {
                calls += 1;
                std::future::ready(Err(if calls == 1 {
                    CallError::OutcomeUnknown("lost receipt".into())
                } else {
                    CallError::NotSent("cannot reach the replacement".into())
                }))
            },
        )
        .await;
        assert!(matches!(result, Err(CallError::OutcomeUnknown(_))));
        assert_eq!(calls, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn broca_restart_retry_does_not_retry_unrelated_open_failures() {
        let mut calls = 0;
        let result = retry_keyed_send(
            PLAN_ADMISSION_RETRY_BUDGET,
            PLAN_ADMISSION_RETRY_BACKOFF,
            false,
            || {
                calls += 1;
                std::future::ready(Err(CallError::Module(
                    serde_json::from_value(json!({
                        "code":"open_failed", "message":"open failed: permission denied"
                    }))
                    .unwrap(),
                )))
            },
        )
        .await;
        assert!(matches!(result, Err(CallError::Module(_))));
        assert_eq!(calls, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn upgrade_refusal_never_uses_restart_backoff_or_erases_a_lost_receipt() {
        use crate::scope_owner::upgrade_readiness::tests::upgrade_refusal;

        for first_lost in [false, true] {
            let mut calls = 0;
            let result = retry_keyed_send(
                PLAN_ADMISSION_RETRY_BUDGET,
                PLAN_ADMISSION_RETRY_BACKOFF,
                false,
                || {
                    calls += 1;
                    std::future::ready(Err(if first_lost && calls == 1 {
                        CallError::OutcomeUnknown("lost receipt".into())
                    } else {
                        CallError::Module(upgrade_refusal())
                    }))
                },
            )
            .await;
            assert_eq!(calls, if first_lost { 2 } else { 1 });
            assert_eq!(
                matches!(result, Err(CallError::OutcomeUnknown(_))),
                first_lost
            );
            if !first_lost {
                assert!(
                    matches!(result, Err(CallError::Module(body)) if body == upgrade_refusal())
                );
            }
        }
        let mut ordinary = upgrade_refusal();
        ordinary.detail = Some(json!({"reason":"module_restart"}));
        assert!(retryable(&CallError::Module(ordinary)));
    }

    /// Pin the send-deadline ordering: one `session.send` waits out the runner's
    /// full 10 s plan fetch (plus margin) so a typed refusal such as
    /// `fetch_unavailable` can land instead of `outcome_unknown (Deadline)`, and
    /// every budget that wraps a send stays larger than that send deadline. The
    /// 6 s launch/prompt reply budgets are deliberately excluded: they reply
    /// `starting`/`delivering` and detach, so the send continues in the
    /// background rather than being cancelled by them.
    #[test]
    fn send_deadline_stays_above_plan_fetch_and_below_outer_budgets() {
        use crate::inbox::broca::{FOLLOW_AFTER_SILENCE_MS, UNCONFIRMED_AFTER_SILENCE_MS};
        use crate::task_lifecycle::work_launch_items::INITIAL_PROMPT_RECONCILE_DEADLINE_MS;
        use std::time::Duration;

        // A runner may spend its full 10 s plan fetch before refusing.
        let plan_fetch = Duration::from_secs(10);
        assert!(
            SESSION_SEND_TIMEOUT > plan_fetch,
            "session.send must outlast the runner plan fetch: {SESSION_SEND_TIMEOUT:?}"
        );
        assert!(
            SESSION_SEND_TIMEOUT > CALL_TIMEOUT,
            "the send deadline keeps its margin above the probe call timeout"
        );
        // Each budget that wraps a send must still enclose one send attempt.
        assert!(
            PLAN_ADMISSION_RETRY_BUDGET > SESSION_SEND_TIMEOUT,
            "restart retry budget must enclose a send: {:?}",
            PLAN_ADMISSION_RETRY_BUDGET
        );
        assert!(
            SCOPE_FREEZE_BUSY_BUDGET > SESSION_SEND_TIMEOUT,
            "scope-freeze retry budget must enclose a send: {:?}",
            SCOPE_FREEZE_BUSY_BUDGET
        );
        assert!(
            Duration::from_millis(INITIAL_PROMPT_RECONCILE_DEADLINE_MS as u64)
                > SESSION_SEND_TIMEOUT,
            "initial-prompt reconcile window must enclose a send"
        );
        assert!(
            Duration::from_millis(FOLLOW_AFTER_SILENCE_MS as u64) > SESSION_SEND_TIMEOUT,
            "inbox follow silence clock must exceed one send"
        );
        assert!(
            Duration::from_millis(UNCONFIRMED_AFTER_SILENCE_MS as u64) > SESSION_SEND_TIMEOUT,
            "inbox unconfirmed clock must exceed one send"
        );
    }
}

/// Worker requests are journaled with a stable send_id before entering here.
/// Reuse their exact bytes through a Broca restart: a lost reply may already
/// have admitted the send, so a fresh identity could inject the message twice.
pub(super) async fn retry_keyed_send<F, Fut>(
    budget: Duration,
    backoff: Duration,
    owner_waits_for_outage: bool,
    mut call: F,
) -> Result<Vec<u8>, CallError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, CallError>>,
{
    let deadline = tokio::time::Instant::now() + budget;
    let mut result = call().await;
    let mut unknown = None;
    loop {
        let error = match result {
            Ok(bytes) => return Ok(bytes),
            Err(error) => error,
        };
        // Return proof of non-delivery to the workflow before its shorter RPC
        // timeout can mask it. A lost receipt from an earlier try still wins.
        let retry = retryable(&error)
            && !(owner_waits_for_outage && refusal_rule::daemon_call_refusal(&error).is_some());
        if matches!(error, CallError::OutcomeUnknown(_)) {
            unknown = Some(error);
        } else if !retry {
            return Err(unknown.unwrap_or(error));
        } else if deadline.saturating_duration_since(tokio::time::Instant::now()) <= backoff {
            return Err(unknown.unwrap_or(error));
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining <= backoff {
            return Err(unknown.expect("an ambiguous attempt exhausted the retry budget"));
        }
        tokio::time::sleep(backoff).await;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        result = match tokio::time::timeout(remaining, call()).await {
            Ok(result) => result,
            Err(_) => {
                return Err(unknown.unwrap_or_else(|| {
                    CallError::OutcomeUnknown(
                        "Broca send receipt timed out during restart retry".into(),
                    )
                }))
            }
        };
    }
}
