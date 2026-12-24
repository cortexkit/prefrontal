//! Persistent boot breaker for the module's hard SQLite read-only rung.
//!
//! The rung is intentionally unconditional. Its value is that
//! SQLite read-only enforcement makes "no code path writes" structural; allowing even
//! one write exemption would turn it back into a convention every caller must
//! remember. Coordination about an outage travels through the `breaker_active`
//! refusal itself: every attempted write receives the boot error, failed-attempt
//! count, and age. Cross-seat discussion is accepted degradation; the supervisor,
//! not a hole in this rung, is the layer that can contact seats while the module's
//! store cannot boot cleanly.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// The lifecycle supervisor imports this exact function to keep process and
/// boot failure signatures on one UTF-8-safe 120-byte boundary.
pub use prefrontal_core::harness::error_prefix_text as error_prefix;

/// Keep the strike ledger bounded at 32 entries while retaining recent history for failure matching.
const MAX_RETAINED_STRIKES: usize = 32;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct StrikeLedger {
    #[serde(default)]
    pub attempts: Vec<BootStrike>,
    #[serde(default)]
    pub breaker_tripped_at_ms: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct BootStrike {
    pub at_ms: u64,
    pub phase: String,
    pub error: String,
    /// Retain the first failure's timestamp after its strike is pruned from the ledger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_at_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BreakerEvidence {
    pub boot_error: String,
    pub attempts: usize,
    pub first_failure_at_ms: u64,
    pub tripped_at_ms: u64,
}

impl BreakerEvidence {
    pub fn message(&self, now_ms: u64) -> String {
        let age_ms = now_ms.saturating_sub(self.first_failure_at_ms);
        format!(
            "prefrontal is serving reads only after {} failed boots; writes refuse until the boot failure is fixed and the module restarts cleanly; boot error: {}; first_failure_at_ms: {}; first_failure_age_ms: {}",
            self.attempts,
            self.boot_error,
            self.first_failure_at_ms,
            age_ms,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BootDecision {
    Normal,
    Breaker(BreakerEvidence),
}

#[derive(Debug)]
pub struct BootAttempt {
    path: PathBuf,
    decision: BootDecision,
}

impl BootAttempt {
    /// Record entry before migration or runtime rehydration starts. Ledger I/O is
    /// an economics guard and therefore fails open: an unreadable or unwritable
    /// sidecar never prevents a normal store boot.
    pub fn begin(path: PathBuf, at_ms: u64) -> Self {
        let mut ledger = read_ledger(&path);
        let decision = trip_evidence(&ledger.attempts, at_ms)
            .map(BootDecision::Breaker)
            .unwrap_or(BootDecision::Normal);
        let (phase, error, first_failure_at_ms) = match &decision {
            BootDecision::Normal => ("boot_entry", String::new(), None),
            BootDecision::Breaker(evidence) => {
                ledger.breaker_tripped_at_ms = Some(at_ms);
                (
                    "breaker",
                    evidence.boot_error.clone(),
                    Some(evidence.first_failure_at_ms),
                )
            }
        };
        push_strike(
            &mut ledger,
            BootStrike {
                at_ms,
                phase: phase.to_string(),
                error,
                first_failure_at_ms,
            },
        );
        if let Err(error) = write_ledger(&path, &ledger) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: boot strike ledger write failed open at {}: {error}",
                path.display()
            );
        }
        Self { path, decision }
    }

    pub fn decision(&self) -> &BootDecision {
        &self.decision
    }

    pub fn record_failure(&self, phase: &str, error: &str) {
        let mut ledger = read_ledger(&self.path);
        if let Some(attempt) = ledger.attempts.last_mut() {
            if attempt.phase != "breaker" {
                attempt.phase = phase.to_string();
                attempt.error = error.to_string();
            }
        } else {
            push_strike(
                &mut ledger,
                BootStrike {
                    at_ms: 0,
                    phase: phase.to_string(),
                    error: error.to_string(),
                    first_failure_at_ms: None,
                },
            );
        }
        if let Err(write_error) = write_ledger(&self.path, &ledger) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: boot strike failure could not be recorded at {}: {write_error}",
                self.path.display()
            );
        }
    }

    pub fn clear_after_healthy_boot(&self) {
        if let Err(error) = write_ledger(&self.path, &StrikeLedger::default()) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: healthy boot could not clear strike ledger at {}: {error}",
                self.path.display()
            );
        }
    }
}

/// Persist an integrity trip discovered after serving starts. A breaker strike
/// is sticky across restarts just like the rung reached by repeated boot failures.
pub fn trip_after_start(path: &Path, error: &str, at_ms: u64) -> BreakerEvidence {
    let mut ledger = read_ledger(path);
    ledger.breaker_tripped_at_ms = Some(at_ms);
    push_strike(
        &mut ledger,
        BootStrike {
            at_ms,
            phase: "breaker".into(),
            error: error.to_owned(),
            first_failure_at_ms: Some(at_ms),
        },
    );
    if let Err(error) = write_ledger(path, &ledger) {
        tracing::error!(%error, path = %path.display(), "could not save the tripped breaker to the boot-strikes ledger; the next start won't know the store has broken references");
    }
    BreakerEvidence {
        boot_error: error.to_owned(),
        attempts: 1,
        first_failure_at_ms: at_ms,
        tripped_at_ms: at_ms,
    }
}

/// Inspect the decision the next boot would take without appending a strike.
/// Like boot itself, an absent or unreadable ledger fails open.
pub fn inspect(path: &Path, at_ms: u64) -> Option<BreakerEvidence> {
    trip_evidence(&read_ledger(path).attempts, at_ms)
}

/// Clear a tripped ledger after repairing the failure recorded in its last
/// strike. The caller holds the store's single-writer lease for this write, so
/// a running module cannot record another failure at the same time.
pub fn clear(path: &Path) -> std::io::Result<()> {
    write_ledger(path, &StrikeLedger::default())
}

pub fn ledger_path_for_store(store_path: &Path) -> PathBuf {
    store_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("boot-strikes.json")
}

fn push_strike(ledger: &mut StrikeLedger, strike: BootStrike) {
    ledger.attempts.push(strike);
    if ledger.attempts.len() > MAX_RETAINED_STRIKES {
        let excess = ledger.attempts.len() - MAX_RETAINED_STRIKES;
        drop(ledger.attempts.drain(..excess));
    }
}

fn read_ledger(path: &Path) -> StrikeLedger {
    std::fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn write_ledger(path: &Path, ledger: &StrikeLedger) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(ledger).map_err(std::io::Error::other)?;
    crate::private_state::write_private_atomic(path, &bytes)
}

fn trip_evidence(attempts: &[BootStrike], tripped_at_ms: u64) -> Option<BreakerEvidence> {
    if let Some(breaker) = attempts
        .last()
        .filter(|strike| strike.phase == "breaker" && !strike.error.is_empty())
    {
        return Some(BreakerEvidence {
            boot_error: breaker.error.clone(),
            attempts: 2,
            first_failure_at_ms: breaker.first_failure_at_ms.unwrap_or(breaker.at_ms),
            tripped_at_ms,
        });
    }
    let [.., first, second] = attempts else {
        return None;
    };
    if first.error.is_empty()
        || second.error.is_empty()
        || first.phase != second.phase
        || error_prefix(&first.error) != error_prefix(&second.error)
    {
        return None;
    }
    Some(BreakerEvidence {
        boot_error: second.error.clone(),
        attempts: 2,
        first_failure_at_ms: first.at_ms,
        tripped_at_ms,
    })
}

#[cfg(test)]
pub fn load_for_test(path: &Path) -> StrikeLedger {
    read_ledger(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(name: &str) -> PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        prefrontal_test_support::scratch_root()
            .join(format!(
                "boot-breaker-{name}-{}-{nonce}",
                std::process::id()
            ))
            .join("boot-strikes.json")
    }

    fn fail(path: &Path, at_ms: u64, phase: &str, error: &str) {
        let attempt = BootAttempt::begin(path.to_path_buf(), at_ms);
        assert_eq!(attempt.decision(), &BootDecision::Normal);
        attempt.record_failure(phase, error);
    }

    #[test]
    fn third_boot_trips_after_two_same_signature_failures() {
        let path = path("trip");
        let error = "migration 115 refused stored spec prose verbatim";
        fail(&path, 10, "store_open", error);
        fail(&path, 20, "store_open", error);

        let third = BootAttempt::begin(path.clone(), 30);
        let BootDecision::Breaker(evidence) = third.decision() else {
            panic!("third same-signature boot must enter breaker mode");
        };
        assert_eq!(evidence.boot_error, error);
        assert_eq!(evidence.attempts, 2);
        assert_eq!(evidence.first_failure_at_ms, 10);
        assert_eq!(load_for_test(&path).breaker_tripped_at_ms, Some(30));
    }

    #[test]
    fn breaker_boot_retains_evidence_retrips_and_bounds_strikes() {
        let path = path("sticky-breaker");
        let error = "migration 115 refused stored spec prose verbatim";
        fail(&path, 10, "store_open", error);
        fail(&path, 20, "store_open", error);

        let third = BootAttempt::begin(path.clone(), 30);
        assert!(matches!(third.decision(), BootDecision::Breaker(_)));
        let marker = load_for_test(&path).attempts.pop().unwrap();
        assert_eq!(marker.phase, "breaker");
        assert_eq!(marker.error, error);
        assert_eq!(marker.first_failure_at_ms, Some(10));

        let after_manual_restart = BootAttempt::begin(path.clone(), 31);
        let BootDecision::Breaker(evidence) = after_manual_restart.decision() else {
            panic!("a recorded breaker boot must remain in breaker mode after restart");
        };
        assert_eq!(evidence.boot_error, error);
        assert_eq!(evidence.first_failure_at_ms, 10);

        for at_ms in 32..(MAX_RETAINED_STRIKES as u64 + 64) {
            let attempt = BootAttempt::begin(path.clone(), at_ms);
            assert!(matches!(attempt.decision(), BootDecision::Breaker(_)));
        }
        let ledger = load_for_test(&path);
        assert_eq!(ledger.attempts.len(), MAX_RETAINED_STRIKES);
        let marker = ledger.attempts.last().unwrap();
        assert_eq!(marker.phase, "breaker");
        assert_eq!(marker.error, error);
        assert_eq!(marker.first_failure_at_ms, Some(10));
    }

    #[test]
    fn breaker_boot_failure_keeps_sticky_evidence_for_next_restart() {
        let path = path("breaker-failure");
        let original_error = "migration 115 refused stored spec prose verbatim";
        fail(&path, 10, "store_open", original_error);
        fail(&path, 20, "store_open", original_error);

        let breaker = BootAttempt::begin(path.clone(), 30);
        assert!(matches!(breaker.decision(), BootDecision::Breaker(_)));
        breaker.record_failure("store_open", "other error");

        let marker = load_for_test(&path).attempts.pop().unwrap();
        assert_eq!(marker.phase, "breaker");
        assert_eq!(marker.error, original_error);
        assert_eq!(marker.first_failure_at_ms, Some(10));

        let after_manual_restart = BootAttempt::begin(path, 40);
        let BootDecision::Breaker(evidence) = after_manual_restart.decision() else {
            panic!("a breaker boot failure must not clear breaker mode after restart");
        };
        assert_eq!(evidence.boot_error, original_error);
        assert_eq!(evidence.first_failure_at_ms, 10);
    }

    #[test]
    fn breaker_message_is_actionable_without_duplicate_attempt_count() {
        let evidence = BreakerEvidence {
            boot_error: "migration refused".to_string(),
            attempts: 2,
            first_failure_at_ms: 10,
            tripped_at_ms: 30,
        };

        assert_eq!(
            evidence.message(150),
            "prefrontal is serving reads only after 2 failed boots; writes refuse until the boot failure is fixed and the module restarts cleanly; boot error: migration refused; first_failure_at_ms: 10; first_failure_age_ms: 140"
        );
    }

    #[test]
    fn different_error_signatures_receive_a_normal_third_attempt() {
        let path = path("different");
        fail(&path, 10, "store_open", "migration refused");
        fail(&path, 20, "serve_bind", "port conflict");
        assert_eq!(
            BootAttempt::begin(path, 30).decision(),
            &BootDecision::Normal
        );
    }

    #[test]
    fn healthy_boot_clears_attempts_and_trip_timestamp() {
        let path = path("clear");
        fail(&path, 10, "store_open", "migration refused");
        let healthy = BootAttempt::begin(path.clone(), 20);
        healthy.clear_after_healthy_boot();
        assert_eq!(load_for_test(&path), StrikeLedger::default());
    }

    #[test]
    fn corrupt_ledger_fails_open_and_is_rewritten() {
        let path = path("corrupt");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"not json at all").unwrap();

        let attempt = BootAttempt::begin(path.clone(), 10);
        assert_eq!(attempt.decision(), &BootDecision::Normal);
        let rewritten = load_for_test(&path);
        assert_eq!(rewritten.attempts.len(), 1);
        assert_eq!(rewritten.attempts[0].phase, "boot_entry");
    }

    #[test]
    fn signature_uses_only_the_first_120_bytes() {
        let path = path("prefix");
        let prefix = "x".repeat(prefrontal_core::harness::FAILURE_ERROR_PREFIX_BYTES);
        fail(&path, 10, "store_open", &format!("{prefix}-first"));
        fail(&path, 20, "store_open", &format!("{prefix}-second"));
        assert!(matches!(
            BootAttempt::begin(path, 30).decision(),
            BootDecision::Breaker(_)
        ));
    }
}
