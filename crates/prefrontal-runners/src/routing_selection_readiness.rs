use super::RoutingWait;
use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use serde_json::Value;

pub const CATALOG_WITHDRAWN: &str = "catalog_withdrawn";
pub const ROUTING_NOT_READY: &str = "routing_not_ready";
/// The `detail.reason` of a `routing_not_ready` that comes because Routing can't read
/// the project's settings, which may forbid a provider. A wait keeps it as its own
/// reason: Routing itself is running, so "just starting" would be wrong.
pub const PROJECT_SETTINGS: &str = "project_settings";

pub(super) fn wait(refusal: &Refusal, now: i64, deadline: i64, probes: i64) -> Option<RoutingWait> {
    // Retry these two codes explicitly: Transient also includes
    // account_selection_unavailable, which a v1 selection returns immediately.
    let (first_ms, cap_ms): (i64, i64) = match refusal.code {
        RefusalCode::CatalogWithdrawn => (60_000, 900_000),
        RefusalCode::RoutingNotReady => (5_000, 60_000),
        _ => return None,
    };
    let retry_at = named_retry_at(refusal, now)
        .unwrap_or_else(|| now.saturating_add((first_ms << probes.clamp(0, 4)).min(cap_ms)));
    let unreadable_settings = refusal.code == RefusalCode::RoutingNotReady
        && refusal.detail.get("reason").and_then(Value::as_str) == Some(PROJECT_SETTINGS);
    Some(RoutingWait {
        reason: if unreadable_settings {
            PROJECT_SETTINGS.to_owned()
        } else {
            refusal.code.to_string()
        },
        refused_probes: probes.saturating_add(1),
        retry_at: retry_at.min(deadline),
        deadline,
        provider_gave_no_reset: false,
        reading_resets_at_ms: None,
        provider_resets_at_ms: None,
        pinned_route: None,
        review_hold: None,
    })
}

fn named_retry_at(refusal: &Refusal, now: i64) -> Option<i64> {
    refusal
        .detail
        .get("retry_after_s")
        .and_then(Value::as_u64)
        .filter(|s| *s > 0)
        .map(|s| now.saturating_add(i64::try_from(s).unwrap_or(i64::MAX).saturating_mul(1_000)))
        .or_else(|| {
            refusal
                .detail
                .get("reset_at_ms")
                .and_then(Value::as_u64)
                .map(|at| i64::try_from(at).unwrap_or(i64::MAX))
                .filter(|at| *at > now)
        })
}

pub(crate) fn is_reason(reason: &str) -> bool {
    matches!(
        reason,
        CATALOG_WITHDRAWN | ROUTING_NOT_READY | PROJECT_SETTINGS
    )
}

impl RoutingWait {
    pub fn is_selection_readiness_wait(&self) -> bool {
        is_reason(&self.reason)
    }

    /// The wait message for the readiness reasons. It names no model or
    /// account, because Routing hasn't chosen one yet.
    pub(super) fn readiness_message(&self) -> Option<String> {
        let why = match self.reason.as_str() {
            CATALOG_WITHDRAWN => {
                "The model list isn't trusted right now, so no model can be chosen."
            }
            ROUTING_NOT_READY => "Routing is just starting and can't choose a model yet.",
            PROJECT_SETTINGS => {
                "The project's settings can't be read right now, so no model can be chosen."
            }
            _ => return None,
        };
        let next = chrono::DateTime::from_timestamp_millis(self.retry_at)
            .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .unwrap_or_else(|| self.retry_at.to_string());
        Some(format!(
            "{why} Prefrontal asks again at {next} and continues by itself."
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing_cooldown::v1_select_refusal_error;
    use crate::routing_wait::{
        held_routing_readiness, mason_account_reprobe_progress, mason_selection_wait,
        refusal_fixture, retry_read, ROUTING_OUTAGE,
    };
    use prefrontal_core::manager::ManagerTaskRecord;
    use serde_json::json;
    use std::{future, time::Duration};
    use tokio::time::Instant;

    fn sample(code: &str) -> Refusal {
        serde_json::from_value(refusal_fixture(code)).unwrap()
    }

    #[test]
    fn held_launch_reader_returns_outage_and_readiness_but_not_quota() {
        for (reason, deadline, returned) in [
            (ROUTING_OUTAGE, 901_000, true),
            (CATALOG_WITHDRAWN, i64::MAX, true),
            (ROUTING_NOT_READY, i64::MAX, true),
            ("account_pool_exhausted", i64::MAX, false),
        ] {
            let wait = RoutingWait {
                reason: reason.into(),
                retry_at: 61_000,
                deadline,
                refused_probes: 2,
                provider_gave_no_reset: false,
                reading_resets_at_ms: None,
                provider_resets_at_ms: None,
                pinned_route: None,
                review_hold: None,
            };
            let task = ManagerTaskRecord {
                task_state: Some("pending".into()),
                progress_json: Some(json!({"masonAccountLaunchWait":{"wait":wait}}).to_string()),
                ..Default::default()
            };
            assert_eq!(
                held_routing_readiness(&task),
                returned.then_some(wait),
                "{reason}"
            );
        }
    }

    #[test]
    fn selection_readiness_backoff_matches_for_launch_and_lookup() {
        let now = 1_000_000;
        for (code, seconds) in [
            (CATALOG_WITHDRAWN, [60, 120, 240, 480, 900, 900]),
            (ROUTING_NOT_READY, [5, 10, 20, 40, 60, 60]),
        ] {
            let error = v1_select_refusal_error(&sample(code));
            let mut probes = 0;
            for seconds in seconds {
                let launch = mason_selection_wait(&error, now, probes).unwrap();
                let lookup =
                    RoutingWait::select_after(&error, now, now + 1_800_000, probes).unwrap();
                assert_eq!(launch.reason, code);
                assert_eq!(launch.deadline, i64::MAX);
                assert_eq!(launch.retry_at, now + seconds * 1_000);
                assert_eq!(lookup.retry_at, launch.retry_at);
                assert_eq!(launch.refused_probes, probes + 1);
                probes = RoutingWait::from_error_json(Some(&launch.error_json()))
                    .unwrap()
                    .refused_probes;
            }
        }
    }

    #[test]
    fn unreadable_project_settings_wait_like_a_starting_router_and_say_why() {
        let now = 1_000_000;
        let mut refusal = sample(ROUTING_NOT_READY);
        refusal
            .detail
            .insert("reason".into(), json!(PROJECT_SETTINGS));
        let wait = mason_selection_wait(&v1_select_refusal_error(&refusal), now, 0).unwrap();
        assert_eq!((wait.retry_at, wait.deadline), (now + 5_000, i64::MAX));
        assert!(wait.is_selection_readiness_wait());
        assert!(wait
            .message()
            .starts_with("The project's settings can't be read right now"));

        refusal
            .detail
            .insert("reason".into(), json!("something_new"));
        let wait = mason_selection_wait(&v1_select_refusal_error(&refusal), now, 0).unwrap();
        assert_eq!(wait.reason, ROUTING_NOT_READY);
    }

    #[test]
    fn selection_readiness_detail_wins_without_an_account_recheck() {
        let now = 1_000_000;
        for code in [CATALOG_WITHDRAWN, ROUTING_NOT_READY] {
            let mut refusal = sample(code);
            if code == CATALOG_WITHDRAWN {
                refusal.detail.insert("state".into(), json!("unknown"));
            }
            refusal.detail.insert("retry_after_s".into(), json!(3_600));
            let error = v1_select_refusal_error(&refusal);
            let launch = mason_selection_wait(&error, now, 0).unwrap();
            assert_eq!(launch.next_recheck_at(now), now + 3_600_000);
            let progress = json!({"masonAccountLaunchWait":{"wait":launch}});
            let task = ManagerTaskRecord {
                progress_json: Some(progress.to_string()),
                ..Default::default()
            };
            assert_eq!(mason_account_reprobe_progress(&task, now), Some(progress));
            let deadline = now + 1_800_000;
            let mut lookup = RoutingWait::select(&error, now, deadline).unwrap();
            lookup.recheck_consult_account(now);
            assert_eq!(lookup.retry_at, deadline);
            assert!(!lookup.is_pinned_account_wait());
            assert!(!launch.message().contains("quota"));

            refusal.detail.remove("retry_after_s");
            refusal
                .detail
                .insert("reset_at_ms".into(), json!(now + 250));
            let error = v1_select_refusal_error(&refusal);
            assert_eq!(
                mason_selection_wait(&error, now, 1).unwrap().retry_at,
                now + 250
            );
            assert_eq!(
                RoutingWait::select(&error, now, deadline).unwrap().retry_at,
                now + 250
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn lookup_waits_for_selection_readiness_then_gets_its_model() {
        for (code, seconds) in [(CATALOG_WITHDRAWN, 60), (ROUTING_NOT_READY, 5)] {
            let error = v1_select_refusal_error(&sample(code));
            let began = Instant::now();
            let mut asks = 0;
            let model = retry_read(began + Duration::from_secs(120), || {
                asks += 1;
                future::ready(if asks == 1 {
                    Err(error.clone())
                } else {
                    Ok("provider/model")
                })
            })
            .await
            .unwrap();
            assert_eq!(model, "provider/model");
            assert_eq!(asks, 2);
            assert_eq!(began.elapsed(), Duration::from_secs(seconds));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn lookup_selection_readiness_deadline_returns_the_refusal() {
        let budget = Duration::from_secs(2);
        for code in [CATALOG_WITHDRAWN, ROUTING_NOT_READY] {
            let error = v1_select_refusal_error(&sample(code));
            let began = Instant::now();
            let mut asks = 0;
            let result = retry_read(began + budget, || {
                asks += 1;
                future::ready(Err::<(), _>(error.clone()))
            })
            .await;
            assert_eq!(result, Err(error));
            assert_eq!(began.elapsed(), budget);
            assert_eq!(asks, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn lookup_does_not_wait_on_an_unknown_selection_readiness_code() {
        let mut refusal = Refusal::new(RefusalCode::parse("future_code"), "not yet");
        refusal.detail.insert("retry_after_s".into(), json!(5));
        let error = v1_select_refusal_error(&refusal);
        let began = Instant::now();
        assert!(mason_selection_wait(&error, 1_000_000, 0).is_none());
        let result = retry_read(began + Duration::from_secs(60), || {
            future::ready(Err::<(), _>(error.clone()))
        })
        .await;
        assert_eq!(result, Err(error));
        assert_eq!(began.elapsed(), Duration::ZERO);
    }
}
