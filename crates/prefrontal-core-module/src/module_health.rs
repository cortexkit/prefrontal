use crate::boot_breaker::BreakerEvidence;
use crate::{
    live_upgrade, now_ms, startup, AlfonsoCoreStore, CoreHandler, CoreState, PREFRONTAL_MODULE_ID,
};
use prefrontal_core::causes::health as cause;
use prefrontal_core_module::health_report::HealthAssessment;
use serde_json::json;
#[cfg(target_os = "macos")]
use serde_json::Value;
use std::sync::{atomic::Ordering, Arc};

/// Health answers come from this cache, refreshed once a second by a
/// dedicated OS thread. Computing the report takes several in-memory locks
/// that request handlers also hold, and the serve helper's contract forbids
/// blocking on the health path: when a slow handler held one of those locks,
/// health.check missed its 5 s deadline and the supervisor restarted a module
/// that was alive but busy, which made the load worse. A cache that stops
/// refreshing is itself reported as degraded, so a wedged refresher is visible
/// without the probe ever waiting on it.
#[derive(Default)]
pub(super) struct HealthCache {
    pub(super) latest: std::sync::Mutex<Option<(i64, HealthAssessment)>>,
    pub(super) refresher_started: std::sync::atomic::AtomicBool,
}

const HEALTH_CACHE_REFRESH_MS: u64 = 1_000;

impl CoreHandler {
    /// Compute the full report; this may wait on in-memory locks, so it runs
    /// only on the refresher thread, never on the health.check path.
    fn compute_health(state: &CoreState) -> HealthAssessment {
        let mut assessment = match state.breaker.as_ref() {
            Some(evidence) => breaker_health_report(evidence),
            None => state.manager.domain_health_assessment(),
        };
        assessment
            .causes
            .extend(prefrontal_core_module::bus::health::augment(
                &mut assessment.report,
                &state.bus_health,
                now_ms() as i64,
            ));
        augment_spawn_route(&mut assessment.report);
        augment_foreign_key_scan_health(&mut assessment, &state.store);
        assessment
    }

    fn start_health_refresher(&self, state: Arc<CoreState>) {
        if self
            .inner
            .health_cache
            .refresher_started
            .swap(true, Ordering::SeqCst)
        {
            return;
        }
        let inner = Arc::downgrade(&self.inner);
        let runtime_lag = self.inner.runtime_lag.clone();
        let spawned = std::thread::Builder::new()
            .name("core-health".into())
            .spawn(move || loop {
                let Some(inner) = inner.upgrade() else { return };
                let mut assessment = Self::compute_health(&state);
                let metrics = assessment.report.metrics.get_or_insert_with(|| json!({}));
                metrics["runtimeSchedulingLagMax5mMs"] = json!(runtime_lag.max_lag_5m_ms());
                inner
                    .dispatch_markers
                    .augment_health(&mut assessment.report);
                if let Ok(mut latest) = inner.health_cache.latest.lock() {
                    *latest = Some((now_ms() as i64, assessment));
                }
                drop(inner);
                std::thread::sleep(std::time::Duration::from_millis(HEALTH_CACHE_REFRESH_MS));
            });
        if let Err(error) = spawned {
            eprintln!("[{PREFRONTAL_MODULE_ID}] health refresher thread unavailable: {error}");
            self.inner
                .health_cache
                .refresher_started
                .store(false, Ordering::SeqCst);
        }
    }

    /// The report that the service asks for. Every value comes from memory.
    pub(super) fn current_health(&self) -> HealthAssessment {
        if let Some(damage) = self.inner.startup_damage.get() {
            return damage.health();
        }
        let Some(state) = self.state() else {
            let mut assessment =
                HealthAssessment::from(prefrontal_core_module::health_report::healthy_report());
            assessment.report.metrics = Some(
                json!({"bus": prefrontal_core_module::bus::health::BusHealth::default().detail(now_ms() as i64)}),
            );
            if self.inner.waiting_for_store.load(Ordering::Acquire) {
                // Say that another program holds the store, so this start waits.
                live_upgrade::health::raise_to_degraded(
                    &mut assessment,
                    startup::WAITING_FOR_STORE,
                    cause::own_store_in_use(),
                );
                assessment.report.detail = Some(startup::WAITING_FOR_STORE.into());
            }
            return assessment;
        };
        if let Some(evidence) = state.breaker.as_ref() {
            return self
                .inner
                .live_upgrade
                .augment_health(breaker_health_report(evidence));
        }
        self.start_health_refresher(Arc::clone(&state));
        // try_lock: the refresher holds this lock only to swap in a finished
        // report, but the health path must never wait on anything.
        let cached = match self.inner.health_cache.latest.try_lock() {
            Ok(latest) => latest.clone(),
            Err(_) => None,
        };
        let mut assessment = live_upgrade::health::cached_report(cached, now_ms() as i64);
        if let Some(cause) =
            prefrontal_core_module::lock_recovery::process().augment_health(&mut assessment.report)
        {
            assessment.causes.prioritize(cause);
        }
        augment_foreign_key_scan_health(&mut assessment, &state.store);
        self.inner.live_upgrade.augment_health(assessment)
    }
}

pub(super) fn breaker_health_report(evidence: &BreakerEvidence) -> HealthAssessment {
    let now = now_ms();
    let report = subc_client_rs::HealthReport {
        status: subc_client_rs::HealthStatus::Degraded,
        detail: Some(evidence.message(now)),
        metrics: Some(json!({
            "breakerActive": true,
            "bootError": evidence.boot_error,
            "attempts": evidence.attempts,
            "firstFailureAtMs": evidence.first_failure_at_ms,
            "firstFailureAgeMs": now.saturating_sub(evidence.first_failure_at_ms),
            "breakerTrippedAtMs": evidence.tripped_at_ms,
        })),
        summary: None,
    }
    .with_summary(Some(
        if evidence.store_damaged {
            // Say that damage in the store has put the module into read-only mode.
            "Its store is damaged, so it only reads. Run ck doctor to see what is wrong."
        } else {
            // Say that repeated startup failures have put the module into read-only mode.
            "Repeated failed starts tripped a safety stop, so it only reads. Run ck doctor or install a newer version; restarting alone doesn't help."
        }
        .into(),
    ));
    let mut assessment = HealthAssessment::from(report);
    assessment.causes.push(if evidence.store_damaged {
        cause::own_store_damaged()
    } else {
        cause::starts_failed()
    });
    assessment
}

pub(super) fn augment_foreign_key_scan_health(
    assessment: &mut HealthAssessment,
    store: &AlfonsoCoreStore,
) {
    use prefrontal_core_store::foreign_keys::BackgroundOutcome;
    let Some(check) = store.background_foreign_key_report() else {
        return;
    };
    if !matches!(check.outcome, BackgroundOutcome::Incomplete(_)) {
        return;
    }
    let summary = check
        .failure_summary()
        .expect("incomplete scan has an error");
    // Say that the background check of saved data could not finish.
    live_upgrade::health::raise_to_degraded(
        assessment,
        "Its data check didn't finish.",
        cause::data_check_unfinished(),
    );
    match &mut assessment.report.detail {
        Some(detail) if !detail.contains(&summary) => {
            detail.push_str("; ");
            detail.push_str(&summary);
        }
        None => assessment.report.detail = Some(summary),
        _ => {}
    }
}

/// Informational: whether this process creates children with posix_spawn
/// (no fork of core) while disclaiming core's macOS TCC permission
/// responsibility for them (true), or every spawn takes prefrontal-process's
/// forking fallback because its once-per-process binding check or a later
/// child check failed (false). Both routes make each child responsible for
/// its own permission requests, so this never changes the health status. It
/// reads the answer cached at boot and never runs the check itself, so the
/// health path spawns nothing; before the check has run it reports "unknown".
pub(super) fn augment_spawn_route(report: &mut subc_client_rs::HealthReport) {
    #[cfg(target_os = "macos")]
    {
        let metrics = report.metrics.get_or_insert_with(|| json!({}));
        metrics["disclaimed_spawn"] = json!({
            "native_route_verified": spawn_route_value(prefrontal_process::native_route_status())
        });
    }
    #[cfg(not(target_os = "macos"))]
    let _ = report;
}

#[cfg(target_os = "macos")]
fn spawn_route_value(status: Option<bool>) -> Value {
    status.map_or_else(|| json!("unknown"), |verified| json!(verified))
}

#[cfg(test)]
#[path = "spawn_route_health_tests.rs"]
mod spawn_route_health_tests;
