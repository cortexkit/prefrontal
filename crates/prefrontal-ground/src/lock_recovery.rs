//! Fail closed when session coordination state may have been interrupted mid-update.
//!
//! This is a process-lifetime latch: successful acquisitions never clear it. Only
//! a new core process, rebuilt from the store, returns to OK.

use std::fmt;
use std::future::Future;
use std::sync::{Mutex, MutexGuard, OnceLock};
use tokio::sync::Notify;

// The family name predates the plugin removal; candidacy coordination is the
// only lock left in it.
pub const FAMILY: &str = "plugin-session/candidacy";
// Say that the process cannot safely handle requests and must restart.
const LOCK_FAILURE_SUMMARY: &str = "Prefrontal needs a restart to recover.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockName {
    Candidacy,
}

impl LockName {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Candidacy => "candidacy",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LockRecoveryError {
    pub lock: LockName,
    pub acquisition: &'static std::panic::Location<'static>,
}

impl fmt::Display for LockRecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "lock_poisoned: family={FAMILY} lock={}; core restart required",
            self.lock.as_str()
        )
    }
}

impl std::error::Error for LockRecoveryError {}

impl From<LockRecoveryError> for String {
    fn from(error: LockRecoveryError) -> Self {
        error.to_string()
    }
}

#[derive(Default)]
pub struct LockRecovery {
    failure: OnceLock<LockRecoveryError>,
    shutdown: Notify,
}

impl LockRecovery {
    #[track_caller]
    pub fn lock<'a, T>(
        &self,
        mutex: &'a Mutex<T>,
        name: LockName,
    ) -> Result<MutexGuard<'a, T>, LockRecoveryError> {
        let acquisition = std::panic::Location::caller();
        mutex.lock().map_err(|_| {
            let error = LockRecoveryError {
                lock: name,
                acquisition,
            };
            if self.failure.set(error.clone()).is_ok() {
                // std mutex poison records no panic location; report the detecting acquisition.
                eprintln!(
                    "[lock-recovery] {error} acquisition={} panic_site=unknown",
                    error.acquisition
                );
                self.shutdown.notify_one();
            }
            error
        })
    }

    pub fn failure(&self) -> Option<&LockRecoveryError> {
        self.failure.get()
    }

    pub async fn shutdown_requested(&self) -> LockRecoveryError {
        loop {
            let notified = self.shutdown.notified();
            if let Some(error) = self.failure() {
                return error.clone();
            }
            notified.await;
        }
    }

    pub fn augment_health(
        &self,
        report: &mut subc_client_rs::HealthReport,
    ) -> Option<prefrontal_core::causes::Cause> {
        if let Some(error) = self.failure() {
            report.status = subc_client_rs::HealthStatus::Failing;
            report.summary = Some(LOCK_FAILURE_SUMMARY.into());
            report.detail = Some(error.to_string());
            let metrics = report.metrics.get_or_insert_with(|| serde_json::json!({}));
            metrics["lock_recovery"] = serde_json::json!({
                "code": "lock_poisoned", "family": FAMILY, "lock": error.lock.as_str(),
                "reason": error.to_string(), "recovery": "new_core_process",
            });
            return Some(prefrontal_core::causes::health::internal_fault());
        }
        None
    }
}

pub fn process() -> &'static LockRecovery {
    static RECOVERY: OnceLock<LockRecovery> = OnceLock::new();
    RECOVERY.get_or_init(LockRecovery::default)
}

/// Let the binary's existing bounded teardown own process exit, not a lock caller.
pub async fn serve_until_shutdown<T, E>(
    recovery: &LockRecovery,
    serving: impl Future<Output = Result<T, E>>,
) -> Result<Result<T, E>, LockRecoveryError> {
    tokio::select! {
        biased;
        error = recovery.shutdown_requested() => Err(error),
        result = serving => Ok(result),
    }
}

/// Probes without an error channel return no observation (`None`, `false`, or
/// zero); callers needing a different refusal must supply it at the acquisition.
/// Request paths return a typed error; the binary checks the latch before replying.
pub trait RefuseLock {
    fn refuse(error: LockRecoveryError) -> Self;
}

impl<T, E: From<LockRecoveryError>> RefuseLock for Result<T, E> {
    fn refuse(error: LockRecoveryError) -> Self {
        Err(error.into())
    }
}

impl<T> RefuseLock for Option<T> {
    fn refuse(_: LockRecoveryError) -> Self {
        None
    }
}

impl RefuseLock for () {
    fn refuse(_: LockRecoveryError) -> Self {}
}

impl RefuseLock for bool {
    fn refuse(_: LockRecoveryError) -> Self {
        false
    }
}

impl RefuseLock for usize {
    fn refuse(_: LockRecoveryError) -> Self {
        0
    }
}

impl RefuseLock for serde_json::Value {
    fn refuse(error: LockRecoveryError) -> Self {
        serde_json::json!({"error": {"code": "lock_poisoned", "family": FAMILY,
            "lock": error.lock.as_str(), "message": error.to_string()}})
    }
}

impl RefuseLock for subc_client_rs::HealthReport {
    fn refuse(error: LockRecoveryError) -> Self {
        let mut report = Self::ok();
        report.status = subc_client_rs::HealthStatus::Failing;
        report.detail = Some(error.to_string());
        report.with_summary(Some(LOCK_FAILURE_SUMMARY.into()))
    }
}

impl RefuseLock for subc_client_rs::HandlerOutcome {
    fn refuse(error: LockRecoveryError) -> Self {
        Self::ErrorWithDetail {
            code: "lock_poisoned".into(),
            message: error.to_string(),
            detail: serde_json::json!({"family": FAMILY, "lock": error.lock.as_str()}),
        }
    }
}

impl From<LockRecoveryError> for crate::op_error::ManagerOpError {
    fn from(error: LockRecoveryError) -> Self {
        Self {
            code: "lock_poisoned",
            message: error.to_string(),
        }
    }
}

impl From<LockRecoveryError> for crate::residence::ResidenceError {
    fn from(error: LockRecoveryError) -> Self {
        Self {
            code: "lock_poisoned",
            reason: error.to_string(),
            active_run: None,
        }
    }
}

impl From<LockRecoveryError> for subc_protocol::ErrorBody {
    fn from(error: LockRecoveryError) -> Self {
        Self {
            code: "lock_poisoned".into(),
            message: error.to_string(),
            detail: Some(serde_json::json!({"family": FAMILY, "lock": error.lock.as_str()})),
        }
    }
}

#[macro_export]
macro_rules! session_lock {
    ($mutex:expr, $name:ident) => {
        $crate::session_lock!($mutex, $name, error => $crate::lock_recovery::RefuseLock::refuse(error))
    };
    ($mutex:expr, $name:ident, $error:ident => $refusal:expr) => {{
        match $crate::lock_recovery::process().lock(
            &$mutex,
            $crate::lock_recovery::LockName::$name,
        ) {
            Ok(guard) => guard,
            Err($error) => return $refusal,
        }
    }};
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    use std::sync::Arc;

    fn poison<T: Send + 'static>(mutex: &Arc<Mutex<T>>) {
        let held = Arc::clone(mutex);
        assert!(std::thread::spawn(move || {
            let _guard = held.lock().unwrap();
            panic!("intentional lock recovery poison");
        })
        .join()
        .is_err());
        assert!(mutex.is_poisoned());
    }

    #[tokio::test]
    async fn lock_recovery_latches_health_and_requests_shutdown_exactly_once() {
        let recovery = LockRecovery::default();
        let sessions = Arc::new(Mutex::new(()));
        poison(&sessions);
        let first = recovery.lock(&sessions, LockName::Candidacy).unwrap_err();
        assert_eq!(first.lock, LockName::Candidacy);
        assert!(recovery.shutdown.notified().now_or_never().is_some());

        // A different successful acquisition must not heal interrupted session state.
        let healthy = Mutex::new(7);
        assert_eq!(*recovery.lock(&healthy, LockName::Candidacy).unwrap(), 7);
        assert_eq!(recovery.failure(), Some(&first));
        let mut report = subc_client_rs::HealthReport::ok();
        assert_eq!(
            recovery.augment_health(&mut report).unwrap().code,
            "internal_fault"
        );
        assert_eq!(report.status, subc_client_rs::HealthStatus::Failing);
        assert!(report.detail.unwrap().contains("candidacy"));
        assert_eq!(report.summary.as_deref(), Some(LOCK_FAILURE_SUMMARY));
        let refused = subc_client_rs::HealthReport::refuse(first.clone());
        assert_eq!(refused.summary, report.summary);

        let candidates = Arc::new(Mutex::new(std::collections::HashMap::<
            String,
            prefrontal_core::manager::candidacy::SessionCandidacy,
        >::new()));
        poison(&candidates);
        assert_eq!(
            recovery
                .lock(&candidates, LockName::Candidacy)
                .unwrap_err()
                .lock,
            LockName::Candidacy
        );
        assert!(recovery.lock(&sessions, LockName::Candidacy).is_err());
        assert!(recovery.shutdown.notified().now_or_never().is_none());
        assert_eq!(recovery.failure(), Some(&first));
        assert_eq!(recovery.shutdown_requested().await, first);
        let mut fresh_report = subc_client_rs::HealthReport::ok();
        assert!(LockRecovery::default()
            .augment_health(&mut fresh_report)
            .is_none());
        assert_eq!(fresh_report.status, subc_client_rs::HealthStatus::Ok);
    }

    #[tokio::test]
    async fn lock_recovery_shutdown_select_returns_named_error() {
        let recovery = LockRecovery::default();
        let candidates = Arc::new(Mutex::new(std::collections::HashMap::<
            String,
            prefrontal_core::manager::candidacy::SessionCandidacy,
        >::new()));
        let serving = async {
            poison(&candidates);
            assert!(recovery.lock(&candidates, LockName::Candidacy).is_err());
            std::future::pending::<Result<(), String>>().await
        };
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            serve_until_shutdown(&recovery, serving),
        )
        .await
        .expect("shutdown select must wake")
        .unwrap_err();
        assert_eq!(error.lock, LockName::Candidacy);
        assert!(error.to_string().contains(FAMILY));
        assert!(error.to_string().contains("candidacy"));
    }

    #[tokio::test]
    async fn lock_recovery_shutdown_select_preserves_normal_serving_result() {
        let recovery = LockRecovery::default();
        assert_eq!(
            serve_until_shutdown(&recovery, async { Ok::<_, String>(42) })
                .await
                .unwrap(),
            Ok(42)
        );
        assert!(recovery.failure().is_none());
    }
}
