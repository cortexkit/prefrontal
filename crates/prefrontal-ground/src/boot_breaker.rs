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

const FAILURE_ERROR_PREFIX_BYTES: usize = 120;

/// Truncate boot failure signatures without splitting a UTF-8 character.
pub fn error_prefix(error: &str) -> &str {
    let mut end = error.len().min(FAILURE_ERROR_PREFIX_BYTES);
    while !error.is_char_boundary(end) {
        end -= 1;
    }
    &error[..end]
}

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
    /// The program that wrote this strike (see [`program_build`]). A strike
    /// says nothing about another program, which may carry the fix. Strikes
    /// written before this field existed count as another program's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<String>,
    /// The store itself was found damaged while it was serving. No other
    /// program repairs that, so the marker holds for every one of them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub store_damaged: bool,
}

/// Which program this is: the same after a restart, another after an update.
pub fn program_build() -> &'static str {
    static BUILD: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    BUILD.get_or_init(|| {
        let committed = format!(
            "{}:{}",
            env!("PREFRONTAL_BUILD_GIT_SHA"),
            env!("PREFRONTAL_BUILD_LOCK_DIGEST")
        );
        if env!("PREFRONTAL_BUILD_GIT_SHA") != "unknown"
            && env!("PREFRONTAL_BUILD_GIT_DIRTY") == "false"
        {
            return committed;
        }
        // Builds with uncommitted changes share a revision. Hashing the whole
        // program to tell them apart would delay every start, so its size and
        // the time it was written stand in for its contents.
        let file = std::env::current_exe().and_then(std::fs::metadata);
        let written = file
            .as_ref()
            .ok()
            .and_then(|file| file.modified().ok())
            .and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |at| at.as_millis());
        format!(
            "{committed}:{}:{written}",
            file.map_or(0, |file| file.len())
        )
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BreakerEvidence {
    pub boot_error: String,
    pub attempts: usize,
    pub first_failure_at_ms: u64,
    pub tripped_at_ms: u64,
    pub store_damaged: bool,
}

impl BreakerEvidence {
    pub fn message(&self, now_ms: u64) -> String {
        let age_ms = now_ms.saturating_sub(self.first_failure_at_ms);
        if self.store_damaged {
            // Neither the number of starts nor the hint at a newer version is
            // true for damage found while prefrontal was serving.
            return format!(
                "prefrontal only reads now, because the check of its store found damage, so it refuses every change. Neither a restart nor a newer version ends this. Run `ck doctor`: it says what is damaged, and it clears the stop once the store is whole again. The error: {}. Found {} ago.",
                self.boot_error.trim_end_matches('.'),
                human_duration(i64::try_from(age_ms).unwrap_or(i64::MAX)),
            );
        }
        format!(
            "prefrontal only reads now: {} starts in a row failed with the same error, so it refuses every change. Restarting alone doesn't end this. Run `ck doctor`: it checks the store and clears the stop. A newer version also gets one normal start by itself. The error: {}. First failure {} ago.",
            self.attempts,
            self.boot_error.trim_end_matches('.'),
            human_duration(i64::try_from(age_ms).unwrap_or(i64::MAX)),
        )
    }
}

/// Compact human age: "45s", "4m", "2h". The reader needs magnitude, not
/// precision: rendering an age instead of a timestamp does the arithmetic the
/// reader will not do.
pub fn human_duration(ms: i64) -> String {
    let secs = ms.max(0) / 1_000;
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3_600 {
        format!("{}m", secs / 60)
    } else {
        format!("{}h", secs / 3_600)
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
    build: String,
}

impl BootAttempt {
    /// Record entry before migration or runtime rehydration starts. Ledger I/O is
    /// an economics guard and therefore fails open: an unreadable or unwritable
    /// sidecar never prevents a normal store boot.
    pub fn begin(path: PathBuf, at_ms: u64) -> Self {
        Self::begin_as(path, at_ms, program_build())
    }

    fn begin_as(path: PathBuf, at_ms: u64, build: &str) -> Self {
        let mut ledger = read_ledger(&path);
        let decision = trip_evidence(&ledger.attempts, at_ms, build)
            .map(BootDecision::Breaker)
            .unwrap_or(BootDecision::Normal);
        let (phase, error, first_failure_at_ms, store_damaged) = match &decision {
            BootDecision::Normal => {
                // This start isn't read-only, even if another program's marker is
                // still in the ledger.
                ledger.breaker_tripped_at_ms = None;
                ("boot_entry", String::new(), None, false)
            }
            BootDecision::Breaker(evidence) => {
                ledger.breaker_tripped_at_ms = Some(at_ms);
                (
                    "breaker",
                    evidence.boot_error.clone(),
                    Some(evidence.first_failure_at_ms),
                    evidence.store_damaged,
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
                build: Some(build.to_owned()),
                store_damaged,
            },
        );
        if let Err(error) = write_ledger(&path, &ledger) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: boot strike ledger write failed open at {}: {error}",
                path.display()
            );
        }
        Self {
            path,
            decision,
            build: build.to_owned(),
        }
    }

    pub fn decision(&self) -> &BootDecision {
        &self.decision
    }

    /// Note where a start failed for a reason that says nothing about the store,
    /// such as another program holding it or a full disk. The entry keeps no
    /// error, so it isn't a strike and ends a row of them.
    pub fn record_passing_failure(&self, phase: &str) {
        self.record_failure(phase, "");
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
                    build: Some(self.build.clone()),
                    store_damaged: false,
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

/// Persist an integrity trip discovered after serving starts. It is sticky
/// across restarts, and unlike the rung reached by repeated boot failures it
/// also holds for a newer program: the damage is in the store.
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
            build: Some(program_build().to_owned()),
            store_damaged: true,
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
        store_damaged: true,
    }
}

/// Inspect the decision the next boot would take without appending a strike.
/// Like boot itself, an absent or unreadable ledger fails open.
pub fn inspect(path: &Path, at_ms: u64) -> Option<BreakerEvidence> {
    trip_evidence(&read_ledger(path).attempts, at_ms, program_build())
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

/// Only this program's own strikes count, and the store's damage.
fn trip_evidence(
    attempts: &[BootStrike],
    tripped_at_ms: u64,
    build: &str,
) -> Option<BreakerEvidence> {
    let own: Vec<&BootStrike> = attempts
        .iter()
        .filter(|strike| strike.store_damaged || strike.build.as_deref() == Some(build))
        .collect();
    if let Some(breaker) = own
        .last()
        .filter(|strike| strike.phase == "breaker" && !strike.error.is_empty())
    {
        return Some(BreakerEvidence {
            boot_error: breaker.error.clone(),
            attempts: 2,
            first_failure_at_ms: breaker.first_failure_at_ms.unwrap_or(breaker.at_ms),
            tripped_at_ms,
            store_damaged: breaker.store_damaged,
        });
    }
    let [.., first, second] = own.as_slice() else {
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
        store_damaged: false,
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
            store_damaged: false,
        };

        assert_eq!(
            evidence.message(240_010),
            "prefrontal only reads now: 2 starts in a row failed with the same error, so it refuses every change. Restarting alone doesn't end this. Run `ck doctor`: it checks the store and clears the stop. A newer version also gets one normal start by itself. The error: migration refused. First failure 4m ago."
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

    fn fail_as(path: &Path, at_ms: u64, build: &str, error: &str) {
        let attempt = BootAttempt::begin_as(path.to_path_buf(), at_ms, build);
        assert_eq!(attempt.decision(), &BootDecision::Normal);
        attempt.record_failure("store_open", error);
    }

    #[test]
    fn another_version_gets_a_normal_start_of_its_own() {
        let path = path("other-version");
        let error = "migration 115 refused stored spec prose verbatim";
        fail_as(&path, 10, "old", error);
        fail_as(&path, 20, "old", error);
        let tripped = BootAttempt::begin_as(path.clone(), 30, "old");
        assert!(matches!(tripped.decision(), BootDecision::Breaker(_)));

        // The new version starts normally. It fails too, and its second failure
        // in a row makes the start after it read-only again.
        fail_as(&path, 40, "new", error);
        assert_eq!(load_for_test(&path).breaker_tripped_at_ms, None);
        fail_as(&path, 50, "new", error);
        assert!(matches!(
            BootAttempt::begin_as(path.clone(), 60, "new").decision(),
            BootDecision::Breaker(evidence) if evidence.first_failure_at_ms == 40
        ));
        // The old version's own marker still holds for the old version.
        assert!(matches!(
            BootAttempt::begin_as(path, 70, "old").decision(),
            BootDecision::Breaker(evidence) if evidence.first_failure_at_ms == 10
        ));
    }

    #[test]
    fn a_marker_from_a_version_that_didnt_name_itself_allows_one_normal_start() {
        let path = path("unnamed-version");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            &path,
            r#"{"attempts":[{"at_ms":20,"phase":"breaker","error":"migration refused","first_failure_at_ms":10}],"breaker_tripped_at_ms":20}"#,
        )
        .unwrap();
        assert!(inspect(&path, 30).is_none());
        assert_eq!(
            BootAttempt::begin(path, 30).decision(),
            &BootDecision::Normal
        );
    }

    #[test]
    fn a_damaged_store_stays_read_only_under_every_version() {
        let path = path("damaged-store");
        trip_after_start(&path, "row 1 points nowhere", 10);
        for (at_ms, build) in [(20, "new"), (30, "newer"), (40, "new")] {
            let attempt = BootAttempt::begin_as(path.clone(), at_ms, build);
            let BootDecision::Breaker(evidence) = attempt.decision() else {
                panic!("{build} started normally on a damaged store");
            };
            assert_eq!(evidence.first_failure_at_ms, 10);
        }
    }

    #[test]
    fn a_failure_that_says_nothing_about_the_store_is_no_strike() {
        let path = path("passing");
        let error = "migration refused";
        fail(&path, 10, "store_open", error);
        for at_ms in [20, 30, 40] {
            let attempt = BootAttempt::begin(path.clone(), at_ms);
            assert_eq!(attempt.decision(), &BootDecision::Normal);
            attempt.record_passing_failure("store_open");
        }
        fail(&path, 50, "store_open", error);
        fail(&path, 60, "store_open", error);
        assert!(matches!(
            BootAttempt::begin(path, 70).decision(),
            BootDecision::Breaker(_)
        ));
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
        let prefix = "x".repeat(FAILURE_ERROR_PREFIX_BYTES);
        fail(&path, 10, "store_open", &format!("{prefix}-first"));
        fail(&path, 20, "store_open", &format!("{prefix}-second"));
        assert!(matches!(
            BootAttempt::begin(path, 30).decision(),
            BootDecision::Breaker(_)
        ));
    }
}
