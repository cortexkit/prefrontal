use super::{subscription_retry_jitter, SubscriptionFuture, SubscriptionRetries};
use std::time::Duration;
use tokio::time::Instant;

const REFUSAL_BASE_MS: u64 = 120_000;
const REFUSAL_CAP_MS: u64 = 600_000;
const REFUSAL_REPORT_INTERVAL: Duration = Duration::from_secs(600);

pub(super) enum RetryPolicy<'a> {
    Fast(u64),
    Refusal(SubscriptionFuture<'a>),
}

impl From<u64> for RetryPolicy<'_> {
    fn from(max_ms: u64) -> Self {
        Self::Fast(max_ms)
    }
}

impl<'a> RetryPolicy<'a> {
    pub(super) fn for_result(
        code: Option<&str>,
        fast_max_ms: u64,
        scope_wake: Option<SubscriptionFuture<'a>>,
    ) -> Self {
        match (code, scope_wake) {
            // These refusals describe admission or ownership, not a dropped
            // connection. An unresolved caller (store read failure) still
            // uses the fast path, as does a refused cursor after resetting it.
            (
                Some(
                    "flow_caller_no_scope"
                    | "flow_caller_not_registered"
                    | "flow_caller_not_head"
                    | "flow_caller_ambiguous"
                    | "flow_caller_residence_not_live"
                    | "runner_head_scope_mismatch"
                    | "runner_head_residence_changed"
                    | "session_held_elsewhere",
                ),
                Some(wake),
            ) => Self::Refusal(wake),
            _ => Self::Fast(fast_max_ms),
        }
    }

    /// Return true when the binding changed rather than the retry timer expiring.
    pub(super) async fn wait(self, delay: Duration) -> bool {
        match self {
            Self::Fast(_) => {
                tokio::time::sleep(delay).await;
                false
            }
            Self::Refusal(wake) => tokio::select! {
                () = wake => true,
                () = tokio::time::sleep(delay) => false,
            },
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct RefusalRetries {
    failures: u32,
    last_report: Option<Instant>,
    unreported: u32,
}

impl SubscriptionRetries {
    pub(super) fn record_failure(
        &mut self,
        policy: &RetryPolicy<'_>,
    ) -> (Duration, Option<String>) {
        let jitter = subscription_retry_jitter();
        match policy {
            RetryPolicy::Fast(max_ms) => {
                self.refusal = RefusalRetries::default();
                let delay = self.next_delay(jitter, *max_ms);
                (delay, Some(format!("retry {}", self.failures)))
            }
            RetryPolicy::Refusal(_) => self.refusal.record(Instant::now(), jitter),
        }
    }
}

impl RefusalRetries {
    fn record(&mut self, now: Instant, jitter: u64) -> (Duration, Option<String>) {
        self.failures = self.failures.saturating_add(1);
        self.unreported = self.unreported.saturating_add(1);
        let base = (REFUSAL_BASE_MS << self.failures.saturating_sub(1).min(3)).min(REFUSAL_CAP_MS);
        let delay = Duration::from_millis((base * (200 + jitter) / 250).min(REFUSAL_CAP_MS));
        let report = if self
            .last_report
            .is_none_or(|last| now - last >= REFUSAL_REPORT_INTERVAL)
        {
            let report = if self.last_report.is_none() {
                "scope or residence refused; retry".to_owned()
            } else {
                format!("{} refusals since the last warning; retry", self.unreported)
            };
            self.last_report = Some(now);
            self.unreported = 0;
            Some(report)
        } else {
            None
        };
        (delay, report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runner_head_scope_refusal_logs_first_then_a_periodic_summary_and_caps_delay() {
        let mut retries = RefusalRetries::default();
        let now = Instant::now();
        let (first, report) = retries.record(now, 50);
        assert_eq!(first, Duration::from_secs(120));
        assert!(report.is_some());
        let (second, report) = retries.record(now + first, 50);
        assert_eq!(second, Duration::from_secs(240));
        assert!(report.is_none());
        let (_, report) = retries.record(now + first + second, 50);
        assert!(report.is_none());
        let (capped, report) = retries.record(now + REFUSAL_REPORT_INTERVAL, 100);
        assert_eq!(capped, Duration::from_secs(600));
        assert_eq!(
            report.as_deref(),
            Some("3 refusals since the last warning; retry")
        );
    }
}
