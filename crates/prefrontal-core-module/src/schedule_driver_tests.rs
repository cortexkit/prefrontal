//! Census-level tests for product recovery scheduler composition.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use super::schedule_driver_contract::{
    spawn_due_single_flight_recovery_drivers, DomainDriver, RecoveryBudget, RecoveryClock,
    RecoveryPassResult, RecoveryWake, ScheduledDomainDriver,
};
use super::{
    recovery_sleep_plan, recovery_wake_runs_full_cadence, DerivedRecoveryDriver,
    ProductRecoverySchedule, RECOVERY_OWNER_WAKE_FLOOR_MS,
};

#[test]
fn derived_scheduler_registers_only_residual_recovery_owners() {
    let owners = DerivedRecoveryDriver::ALL.map(DerivedRecoveryDriver::owner_name);

    assert_eq!(owners, ["spec", "wake-external-events", "attachments",]);
    assert!(
        !owners.contains(&"consult"),
        "consult has its own feed/deadline owner"
    );
    assert!(
        !owners.contains(&"gather-evidence") && !owners.contains(&"subscription-hub"),
        "ownership units without a scheduled recovery pass must not receive ceremonial drivers"
    );
}

struct TestClock(i64);

impl RecoveryClock for TestClock {
    fn now_ms(&self) -> i64 {
        self.0
    }
}

struct CountingDriver {
    invocations: Arc<AtomicUsize>,
    result: RecoveryPassResult,
}

impl DomainDriver for CountingDriver {
    fn domain_name(&self) -> &'static str {
        "campaign"
    }

    async fn run_recovery_pass(&mut self, _budget: RecoveryBudget) -> RecoveryPassResult {
        self.invocations.fetch_add(1, Ordering::SeqCst);
        self.result
    }
}

fn budget() -> RecoveryBudget {
    RecoveryBudget::new(NonZeroUsize::new(1).unwrap())
}

async fn invoke_owner_if_due(
    schedule: &ProductRecoverySchedule,
    owner: DerivedRecoveryDriver,
    now: i64,
    invocations: Arc<AtomicUsize>,
    result: RecoveryPassResult,
) -> Option<RecoveryPassResult> {
    let due = schedule.due(owner);
    // A fresh in-flight set per call: each call awaits its own run to completion, so
    // the single-flight guard never skips an owner here.
    let in_flight = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
    let mut handles = spawn_due_single_flight_recovery_drivers(
        &TestClock(now),
        &in_flight,
        [ScheduledDomainDriver::new(
            CountingDriver {
                invocations,
                result,
            },
            due.due_at_ms,
            budget(),
        )],
    );
    let handle = handles.pop()?;
    Some(handle.await.unwrap().result)
}

#[tokio::test]
async fn complete_owner_is_not_invoked_on_the_next_cadence_tick() {
    let mut schedule = ProductRecoverySchedule::default();
    let invocations = Arc::new(AtomicUsize::new(0));
    let first = invoke_owner_if_due(
        &schedule,
        DerivedRecoveryDriver::Spec,
        1_000,
        Arc::clone(&invocations),
        RecoveryPassResult::complete(),
    )
    .await
    .unwrap();
    schedule.record_result(DerivedRecoveryDriver::Spec, 0, first, 1_000, 300_000);

    assert!(invoke_owner_if_due(
        &schedule,
        DerivedRecoveryDriver::Spec,
        31_000,
        Arc::clone(&invocations),
        RecoveryPassResult::complete(),
    )
    .await
    .is_none());
    assert_eq!(invocations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn wake_schedule_set_rearms_a_parked_producer_for_the_next_tick() {
    let source = include_str!("manager_runtime.rs");
    assert_eq!(
        source.matches("RecoveryRearmSite::WakeFireInsert").count(),
        0,
        "fire delivery is driven only by agent WAKE cursors, never the producer timer"
    );

    let mut schedule = ProductRecoverySchedule::default();
    schedule.record_result(
        DerivedRecoveryDriver::WakeExternalEvents,
        0,
        RecoveryPassResult::complete(),
        1_000,
        300_000,
    );
    assert!(
        schedule
            .due(DerivedRecoveryDriver::WakeExternalEvents)
            .due_at_ms
            > 31_000
    );
    schedule.mark_due_now(DerivedRecoveryDriver::WakeExternalEvents, 2_000);
    let invocations = Arc::new(AtomicUsize::new(0));
    assert!(invoke_owner_if_due(
        &schedule,
        DerivedRecoveryDriver::WakeExternalEvents,
        31_000,
        Arc::clone(&invocations),
        RecoveryPassResult::complete(),
    )
    .await
    .is_some());
    assert_eq!(invocations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn parked_owner_runs_when_the_fail_open_backstop_expires() {
    let mut schedule = ProductRecoverySchedule::default();
    let invocations = Arc::new(AtomicUsize::new(0));
    schedule.record_result(
        DerivedRecoveryDriver::Spec,
        0,
        RecoveryPassResult::complete(),
        1_000,
        60_000,
    );

    assert!(invoke_owner_if_due(
        &schedule,
        DerivedRecoveryDriver::Spec,
        60_999,
        Arc::clone(&invocations),
        RecoveryPassResult::complete(),
    )
    .await
    .is_none());
    assert!(invoke_owner_if_due(
        &schedule,
        DerivedRecoveryDriver::Spec,
        61_000,
        Arc::clone(&invocations),
        RecoveryPassResult::complete(),
    )
    .await
    .is_some());
    assert_eq!(invocations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn more_work_two_second_wake_runs_before_the_thirty_second_cadence() {
    let mut schedule = ProductRecoverySchedule::default();
    for owner in DerivedRecoveryDriver::ALL {
        schedule.record_result(owner, 0, RecoveryPassResult::complete(), 1_000, 300_000);
    }
    schedule.record_result(
        DerivedRecoveryDriver::Spec,
        0,
        RecoveryPassResult::more_work(NonZeroUsize::new(1).unwrap(), RecoveryWake::WakeAt(3_000)),
        1_000,
        300_000,
    );
    assert_eq!(schedule.next_sleep_ms(1_000, 30_000), 2_000);

    let invocations = Arc::new(AtomicUsize::new(0));
    assert!(invoke_owner_if_due(
        &schedule,
        DerivedRecoveryDriver::Spec,
        2_999,
        Arc::clone(&invocations),
        RecoveryPassResult::complete(),
    )
    .await
    .is_none());
    assert!(invoke_owner_if_due(
        &schedule,
        DerivedRecoveryDriver::Spec,
        3_000,
        Arc::clone(&invocations),
        RecoveryPassResult::complete(),
    )
    .await
    .is_some());
}

#[test]
fn immediate_more_work_uses_the_owner_lane_without_accelerating_cadence_phases() {
    let cadence = std::time::Duration::from_millis(30_000);
    let floor = std::time::Duration::from_millis(RECOVERY_OWNER_WAKE_FLOOR_MS);
    let mut elapsed = std::time::Duration::ZERO;
    let mut previous_owner_invocation = None;
    let mut owner_invocations = 0;
    let mut cadence_phase_invocations = 0;

    for _ in 0..20 {
        // Returning WakeAt(now) keeps the owner deadline immediately due on every pass.
        let plan = recovery_sleep_plan(cadence.saturating_sub(elapsed), 0);
        elapsed += plan.delay;
        if recovery_wake_runs_full_cadence(plan, elapsed >= cadence) {
            cadence_phase_invocations += 1;
        } else {
            if let Some(previous) = previous_owner_invocation {
                assert!(elapsed.saturating_sub(previous) >= floor);
            }
            previous_owner_invocation = Some(elapsed);
            owner_invocations += 1;
        }
    }

    assert_eq!(owner_invocations, 20);
    assert!(elapsed >= floor * 20);
    assert!(cadence_phase_invocations <= 1);
}
