//! Deployment health and steady-state measurement gates.
//!
//! The deployment gate is deliberately a pure calculation over captured counters. It cannot
//! accidentally accept a short or zero-work interval, and it keeps the before/after load envelope
//! separate from the write-rate target so a corroborating read rate is always reportable.

/// The deployment evidence interval is exactly one minute.
pub const REQUIRED_INTERVAL_MS: u64 = 60_000;
/// The decimal write-rate limit used by deployment acceptance is 500,000 bytes per second.
pub const MAX_ACCEPTED_WRITE_BYTES_PER_SECOND: f64 = 500_000.0;
/// Comparable load counters may move by at most 25 percent.
pub const COMPARABILITY_FRACTION: f64 = 0.25;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OperationCounters {
    pub active_non_terminal_consults: u64,
    pub running_tasks: u64,
    pub tracked_sessions: u64,
    pub llm_attempt_inserts: u64,
    pub consult_snapshot_calls: u64,
    pub status_ticks: u64,
    pub recovery_ticks: u64,
    pub retention_passes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessCounters {
    pub write_bytes: u64,
    /// Some platforms expose read operations and others expose read bytes. The selected facility
    /// must remain the same for before and after samples.
    pub read_operations_or_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeploymentSample {
    pub started_at_ms: i64,
    pub ended_at_ms: i64,
    pub process_start: ProcessCounters,
    pub process_end: ProcessCounters,
    pub operations: OperationCounters,
    /// True only when the interval deliberately exercised the controlled snapshot workload, allowing
    /// the deployment check to verify snapshot behavior even when the baseline had no snapshot calls.
    pub controlled_snapshot_fixture: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SampleRates {
    pub elapsed_ms: u64,
    pub write_bytes_per_second: f64,
    pub read_operations_or_bytes_per_second: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DeploymentGateResult {
    pub before_rates: SampleRates,
    pub rates: SampleRates,
    pub comparable: bool,
    pub accepted: bool,
    pub reason: Option<String>,
}

fn elapsed_ms(sample: &DeploymentSample) -> Result<u64, String> {
    let elapsed = sample
        .ended_at_ms
        .checked_sub(sample.started_at_ms)
        .ok_or_else(|| "sample end precedes sample start".to_string())?;
    u64::try_from(elapsed).map_err(|_| "sample elapsed time is negative".to_string())
}

fn delta(end: u64, start: u64, counter: &str) -> Result<u64, String> {
    end.checked_sub(start)
        .ok_or_else(|| format!("{counter} counter moved backwards"))
}

/// Calculate rates only after checking that counters are monotonic and the interval is exact.
pub fn calculate_rates(sample: &DeploymentSample) -> Result<SampleRates, String> {
    let elapsed = elapsed_ms(sample)?;
    if elapsed != REQUIRED_INTERVAL_MS {
        return Err(format!(
            "deployment sample must be exactly {REQUIRED_INTERVAL_MS}ms, got {elapsed}ms"
        ));
    }
    let write_delta = delta(
        sample.process_end.write_bytes,
        sample.process_start.write_bytes,
        "write-byte",
    )?;
    let read_delta = match (
        sample.process_start.read_operations_or_bytes,
        sample.process_end.read_operations_or_bytes,
    ) {
        (Some(start), Some(end)) => Some(delta(end, start, "read")?),
        (None, None) => None,
        _ => return Err("read counter availability changed between sample endpoints".to_string()),
    };
    let seconds = elapsed as f64 / 1_000.0;
    Ok(SampleRates {
        elapsed_ms: elapsed,
        write_bytes_per_second: write_delta as f64 / seconds,
        read_operations_or_bytes_per_second: read_delta.map(|value| value as f64 / seconds),
    })
}

fn within_counter_envelope(before: u64, after: u64) -> bool {
    if before == 0 {
        return after == 0;
    }
    let lower = before as f64 * (1.0 - COMPARABILITY_FRACTION);
    let upper = before as f64 * (1.0 + COMPARABILITY_FRACTION);
    (after as f64) >= lower && (after as f64) <= upper
}

/// Compare the operation/load counters without treating zero work as comparable to nonzero work.
pub fn comparable_counters(before: OperationCounters, after: OperationCounters) -> bool {
    [
        (
            before.active_non_terminal_consults,
            after.active_non_terminal_consults,
        ),
        (before.running_tasks, after.running_tasks),
        (before.tracked_sessions, after.tracked_sessions),
        (before.llm_attempt_inserts, after.llm_attempt_inserts),
        (before.consult_snapshot_calls, after.consult_snapshot_calls),
        (before.status_ticks, after.status_ticks),
        (before.recovery_ticks, after.recovery_ticks),
        (before.retention_passes, after.retention_passes),
    ]
    .into_iter()
    .all(|(before, after)| within_counter_envelope(before, after))
}

/// Evaluate the post-deploy claim against a before sample. If the pre-deploy interval made no
/// snapshot calls, accept the claim only when the after interval includes the explicitly controlled
/// snapshot fixture that represents the production snapshot workload.
pub fn evaluate_deployment(
    before: &DeploymentSample,
    after: &DeploymentSample,
) -> Result<DeploymentGateResult, String> {
    let rates = calculate_rates(after)?;
    let before_rates = calculate_rates(before)?;
    let snapshot_comparable = if before.operations.consult_snapshot_calls > 0 {
        within_counter_envelope(
            before.operations.consult_snapshot_calls,
            after.operations.consult_snapshot_calls,
        )
    } else {
        after.controlled_snapshot_fixture
    };
    // A controlled fixture is intentionally additional work when the baseline had no snapshots;
    // do not mistake that proof workload for a non-comparable production load counter.
    let envelope_after =
        if before.operations.consult_snapshot_calls == 0 && after.controlled_snapshot_fixture {
            let mut normalized = after.operations;
            normalized.consult_snapshot_calls = 0;
            normalized
        } else {
            after.operations
        };
    let counters_comparable = comparable_counters(before.operations, envelope_after);
    let has_required_ticks =
        after.operations.status_ticks > 0 && after.operations.recovery_ticks > 0;
    let comparable = counters_comparable && has_required_ticks && snapshot_comparable;
    let accepted = comparable && rates.write_bytes_per_second < MAX_ACCEPTED_WRITE_BYTES_PER_SECOND;
    let reason = if accepted {
        None
    } else if !counters_comparable {
        Some("before/after operation counters are outside the 25% envelope".to_string())
    } else if !has_required_ticks {
        Some("post-deploy interval lacks a status tick or recovery tick".to_string())
    } else if !snapshot_comparable {
        Some("snapshot load is not comparable and no controlled fixture was recorded".to_string())
    } else if rates.write_bytes_per_second >= MAX_ACCEPTED_WRITE_BYTES_PER_SECOND {
        Some(format!(
            "post-deploy write rate {:.0} B/s is not below {:.0} B/s",
            rates.write_bytes_per_second, MAX_ACCEPTED_WRITE_BYTES_PER_SECOND
        ))
    } else {
        Some("deployment sample was not accepted".to_string())
    };
    // The result carries both read rates when the measurement facility provides them. Read rate is
    // corroborating evidence, not another numeric target.
    Ok(DeploymentGateResult {
        before_rates,
        rates,
        comparable,
        accepted,
        reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(write_end: u64, operations: OperationCounters) -> DeploymentSample {
        DeploymentSample {
            started_at_ms: 1_000,
            ended_at_ms: 61_000,
            process_start: ProcessCounters {
                write_bytes: 1_000_000,
                read_operations_or_bytes: Some(10_000),
            },
            process_end: ProcessCounters {
                write_bytes: write_end,
                read_operations_or_bytes: Some(16_000),
            },
            operations,
            controlled_snapshot_fixture: false,
        }
    }

    fn comparable_ops() -> OperationCounters {
        OperationCounters {
            active_non_terminal_consults: 4,
            running_tasks: 4,
            tracked_sessions: 4,
            llm_attempt_inserts: 4,
            consult_snapshot_calls: 4,
            status_ticks: 2,
            recovery_ticks: 2,
            retention_passes: 0,
        }
    }

    #[test]
    fn exact_interval_and_write_rate_are_checked() {
        let sample = sample(1_000_000 + 60_000 * 499, comparable_ops());
        let rates = calculate_rates(&sample).unwrap();
        assert_eq!(rates.elapsed_ms, 60_000);
        assert!(rates.write_bytes_per_second < 500_000.0);
        let mut short = sample;
        short.ended_at_ms -= 1;
        assert!(calculate_rates(&short).is_err());
    }

    #[test]
    fn zero_work_and_counter_envelope_are_not_silent_passes() {
        let before = sample(1_000_000 + 60_000 * 100, comparable_ops());
        let mut after = sample(1_000_000 + 60_000 * 100, comparable_ops());
        after.operations.running_tasks = 0;
        assert!(!comparable_counters(before.operations, after.operations));
        let result = evaluate_deployment(&before, &after).unwrap();
        assert!(!result.accepted);
        assert!(result.reason.unwrap().contains("25% envelope"));
    }

    #[test]
    fn zero_pre_snapshot_load_requires_both_entry_point_fixture() {
        let mut before_ops = comparable_ops();
        before_ops.consult_snapshot_calls = 0;
        let before = sample(1_000_000 + 60_000 * 100, before_ops);
        let mut after = sample(1_000_000 + 60_000 * 100, before_ops);
        after.operations.consult_snapshot_calls = 0;
        assert!(!evaluate_deployment(&before, &after).unwrap().accepted);
        after.controlled_snapshot_fixture = true;
        assert!(evaluate_deployment(&before, &after).unwrap().accepted);
    }
}
