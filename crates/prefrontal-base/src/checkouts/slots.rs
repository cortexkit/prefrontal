//! In-process claims over worker checkouts and pool slots, and the guards that release them.

use crate::worktree::op_guard::{WorktreeOpGuard, WorktreeOpInfo};
use prefrontal_core::held_memory::HeldReport;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// When this process began and finished making a task's worktree ready for its worker
/// (re-materializing the directory and running the deferred cache hydration). The
/// initial-prompt give-up reads it: time spent here is the task's own preparation, not
/// a failure to deliver its first prompt, and a preparation that never finishes is
/// named as such instead of as an undeliverable prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorktreePreparation {
    pub started_at: i64,
    pub ready_at: Option<i64>,
}
prefrontal_core::held_bytes!(none: WorktreePreparation);

/// Owns the in-process maps of what is running on checkouts and pool slots in this process.
/// Cloning shares the maps, so guards and spawned work act on the caller's claims.
#[derive(Clone, Default)]
pub struct CheckoutSlots {
    // Task ids whose worktree is currently being operated on (reclaim OR revival hydration).
    // Serializes the inactivity reclaim against a concurrent readiness pass: without
    // this, a revival could re-materialize the directory between the reclaim's staleness check
    // and its delete, and the running worker would lose its tree.
    ops: Arc<Mutex<HashMap<String, WorktreeOpInfo>>>,
    // Per task: when worktree preparation for its first prompt started in this process and
    // when it finished. In-memory like `ops`; after a restart the give-up falls back to
    // the task's start time, as it did before this was tracked.
    preparations: Arc<Mutex<HashMap<String, WorktreePreparation>>>,
    // Locks for pool-slot git/filesystem operations. A blocking job acquires one before changing
    // a slot and takes it after the task lock, so cleanup and launch use one consistent order.
    pool_slots: Arc<Mutex<HashSet<i64>>>,
    // Process-local owners for launches that have claimed a ready slot. The database row remains
    // the owner across restarts; this set only tells this process which rows still have a live launch.
    pool_acquires: Arc<Mutex<HashSet<i64>>>,
}

impl CheckoutSlots {
    pub fn new() -> Self {
        Self::default()
    }

    /// Claim the per-task worktree-op slot; returns None (skip, retry next pass) when the other
    /// path holds it. RAII: dropping the guard releases the slot.
    pub fn claim(&self, task_id: &str, operation: &'static str) -> Option<WorktreeOpGuard> {
        let mut set = self.ops.lock().expect("worktree ops poisoned");
        if set.contains_key(task_id) {
            return None;
        }
        set.insert(
            task_id.to_string(),
            WorktreeOpInfo {
                name: operation,
                started: Instant::now(),
                readers: 0,
                preservation: None,
            },
        );
        Some(self.guard(task_id))
    }

    /// Hold the checkout as one of any number of readers, or None while an operation that
    /// may change it holds the slot.
    fn claim_read(&self, task_id: &str, operation: &'static str) -> Option<WorktreeOpGuard> {
        let mut set = self.ops.lock().expect("worktree ops poisoned");
        match set.get_mut(task_id) {
            Some(op) if op.readers == 0 => return None,
            Some(op) => op.readers += 1,
            None => {
                set.insert(
                    task_id.to_string(),
                    WorktreeOpInfo {
                        name: operation,
                        started: Instant::now(),
                        readers: 1,
                        preservation: None,
                    },
                );
            }
        }
        Some(self.guard(task_id))
    }

    fn guard(&self, task_id: &str) -> WorktreeOpGuard {
        WorktreeOpGuard {
            set: Arc::clone(&self.ops),
            task_id: task_id.to_string(),
        }
    }

    /// Claim the slot under `operation` by `deadline`, or return the busy reason at the deadline.
    /// Polls at most every 25 ms so a short holder does not cost the waiter its whole window.
    pub async fn wait(
        &self,
        task_id: &str,
        deadline: Instant,
        operation: &'static str,
    ) -> Result<WorktreeOpGuard, String> {
        self.wait_with(task_id, deadline, || self.claim(task_id, operation))
            .await
    }

    /// As [`Self::wait`], for a reader, which shares the checkout with other readers.
    pub async fn wait_to_read(
        &self,
        task_id: &str,
        deadline: Instant,
        operation: &'static str,
    ) -> Result<WorktreeOpGuard, String> {
        self.wait_with(task_id, deadline, || self.claim_read(task_id, operation))
            .await
    }

    async fn wait_with(
        &self,
        task_id: &str,
        deadline: Instant,
        claim: impl Fn() -> Option<WorktreeOpGuard>,
    ) -> Result<WorktreeOpGuard, String> {
        if let Some(guard) = claim() {
            return Ok(guard);
        }
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(self.busy_reason(task_id));
            }
            tokio::time::sleep(remaining.min(Duration::from_millis(25))).await;
            if Instant::now() < deadline {
                if let Some(guard) = claim() {
                    return Ok(guard);
                }
            }
        }
    }

    /// Is a worktree operation for this task running right now in this process?
    ///
    /// Preparing a fresh worktree is the heavy part of a launch (the copy-on-write
    /// seed of `target/`, `node_modules/`, and friends; a large tree can take
    /// minutes), and it holds the per-task slot for its whole duration. A caller
    /// that deferred because the slot was taken has learned that work is IN
    /// PROGRESS, which is not the same as learning that its work cannot be done.
    pub fn in_flight(&self, task_id: &str) -> bool {
        self.ops
            .lock()
            .expect("worktree ops poisoned")
            .contains_key(task_id)
    }

    pub fn busy_reason(&self, task_id: &str) -> String {
        let ops = self.ops.lock().expect("worktree ops poisoned");
        match ops.get(task_id) {
            Some(op) => format!(
                "worktree operation '{}' is in progress for {task_id} (age {} ms); {}; retry after it finishes",
                op.name, op.started.elapsed().as_millis(),
                op.preservation.as_ref().map_or_else(|| "worker releases the slot on return or unwind".to_string(), |control| control.busy_detail())
            ),
            None => "worktree operation just finished; retry prompt now".to_string(),
        }
    }

    /// Record that preparing this task's worktree for its first prompt began. The first
    /// call wins: later passes that defer behind the same preparation keep its start.
    pub fn preparation_started(&self, task_id: &str, now: i64) {
        self.preparations
            .lock()
            .expect("worktree preparations poisoned")
            .entry(task_id.to_string())
            .or_insert(WorktreePreparation {
                started_at: now,
                ready_at: None,
            });
    }

    /// Record that the worktree became ready. Only the first readiness counts: it is the
    /// moment from which a failure to deliver the first prompt is the prompt's fault.
    pub fn preparation_ready(&self, task_id: &str, now: i64) {
        let mut preparations = self
            .preparations
            .lock()
            .expect("worktree preparations poisoned");
        let entry = preparations
            .entry(task_id.to_string())
            .or_insert(WorktreePreparation {
                started_at: now,
                ready_at: None,
            });
        entry.ready_at.get_or_insert(now);
    }

    pub fn preparation_of(&self, task_id: &str) -> Option<WorktreePreparation> {
        self.preparations
            .lock()
            .expect("worktree preparations poisoned")
            .get(task_id)
            .copied()
    }

    /// Drop the record once the first prompt is settled either way, so the map only
    /// holds tasks that are still waiting to be prompted.
    pub fn preparation_forget(&self, task_id: &str) {
        self.preparations
            .lock()
            .expect("worktree preparations poisoned")
            .remove(task_id);
    }

    pub fn claim_pool_slot(&self, pool_id: i64) -> Option<PoolSlotOpGuard> {
        let mut set = self.pool_slots.lock().expect("pool slot guards poisoned");
        if !set.insert(pool_id) {
            return None;
        }
        Some(PoolSlotOpGuard {
            set: Arc::clone(&self.pool_slots),
            pool_id,
        })
    }

    pub fn claim_pool_acquire(&self, pool_id: i64) -> Option<PoolAcquireClaim> {
        let mut claims = self
            .pool_acquires
            .lock()
            .expect("pool acquire claims poisoned");
        if !claims.insert(pool_id) {
            return None;
        }
        Some(PoolAcquireClaim {
            claims: Arc::clone(&self.pool_acquires),
            pool_id,
        })
    }

    /// Whether the slot still has a live-launch marker. Recovery can drop the marker while
    /// the launch's guard is still alive, and a late launch checks this after its blocking
    /// git command returns.
    pub fn pool_claim_live(&self, pool_id: i64) -> bool {
        self.pool_acquires
            .lock()
            .expect("pool acquire claims poisoned")
            .contains(&pool_id)
    }

    /// Remove a slot's live-launch marker without its guard, for pool recovery taking over an
    /// acquire that exceeded its window. The launch notices the missing marker after its git command.
    pub fn revoke_pool_claim(&self, pool_id: i64) {
        self.pool_acquires
            .lock()
            .expect("pool acquire claims poisoned")
            .remove(&pool_id);
    }

    /// Only preparations grow with how many tasks wait for a first prompt; live claims
    /// leave their maps when their guards drop.
    pub fn held(&self, report: &mut HeldReport) {
        report.collection("worktree.preparations", &self.preparations);
    }
}

/// Serializes every git/filesystem mutation of one pool slot. The database version check protects
/// against another process or a restart; this in-memory lock prevents the filler and cleanup pass
/// from both inspecting a slot and then mutating it at the same time in this process.
pub struct PoolSlotOpGuard {
    set: Arc<Mutex<HashSet<i64>>>,
    pool_id: i64,
}

impl Drop for PoolSlotOpGuard {
    fn drop(&mut self) {
        self.set
            .lock()
            .expect("pool slot guards poisoned")
            .remove(&self.pool_id);
    }
}

/// In-memory owner for a pool row whose path is being transferred to a task. Restarting the module
/// drops every such owner, so the persisted row becomes eligible for the single recovery routine
/// that inspects git reality and either adopts, restores, or quarantines the path.
pub struct PoolAcquireClaim {
    claims: Arc<Mutex<HashSet<i64>>>,
    pool_id: i64,
}

impl Drop for PoolAcquireClaim {
    fn drop(&mut self) {
        self.claims
            .lock()
            .expect("pool acquire claims poisoned")
            .remove(&self.pool_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worktree::RetryPreservationControl;

    #[test]
    fn two_operations_on_one_task_serialize_while_other_tasks_run() {
        let slots = CheckoutSlots::new();
        let first = slots
            .claim("bg_one", "worktree removal")
            .expect("first claim takes a free slot");
        let shared = slots.clone();
        assert!(slots.in_flight("bg_one"));
        assert!(slots.claim("bg_one", "prompt revival").is_none());
        assert!(
            shared.claim("bg_one", "prompt revival").is_none(),
            "a clone must share the same claims"
        );
        let other = shared.claim("bg_other", "prompt revival");
        assert!(other.is_some());

        drop(first);
        assert!(!slots.in_flight("bg_one"));
        assert!(shared.claim("bg_one", "prompt revival").is_some());
    }

    #[tokio::test]
    async fn readers_share_a_checkout_and_keep_a_change_out_until_the_last_one() {
        let slots = CheckoutSlots::new();
        let read = || slots.wait_to_read("bg_read", Instant::now(), "delivery read");
        let first = read().await.expect("a free checkout can be read");
        let second = read()
            .await
            .expect("a second read doesn't wait for the first");
        assert!(slots.claim("bg_read", "worktree removal").is_none());
        drop(first);
        assert!(slots.claim("bg_read", "worktree removal").is_none());
        drop(second);
        let removal = slots.claim("bg_read", "worktree removal");
        assert!(removal.is_some());
        let refused = read().await.err().expect("a removal keeps readers out");
        assert!(refused.contains("worktree removal"), "{refused}");
    }

    #[test]
    fn busy_reason_names_the_holder_and_preservation_then_clears_on_drop() {
        let slots = CheckoutSlots::new();
        assert_eq!(
            slots.busy_reason("bg_busy"),
            "worktree operation just finished; retry prompt now"
        );

        let guard = slots.claim("bg_busy", "worktree removal").unwrap();
        let reason = slots.busy_reason("bg_busy");
        assert!(
            reason.starts_with(
                "worktree operation 'worktree removal' is in progress for bg_busy (age "
            ),
            "{reason}"
        );
        assert!(
            reason.ends_with(
                "; worker releases the slot on return or unwind; retry after it finishes"
            ),
            "{reason}"
        );
        assert!(!reason.contains("prompt revival"), "{reason}");

        let control = RetryPreservationControl::new();
        guard.set_retry_preservation(control);
        let reason = slots.busy_reason("bg_busy");
        assert!(reason.contains("git command"), "{reason}");
        assert!(reason.contains("deadline in"), "{reason}");
        assert!(!reason.contains("worker releases the slot"), "{reason}");

        drop(guard);
        assert_eq!(
            slots.busy_reason("bg_busy"),
            "worktree operation just finished; retry prompt now"
        );
    }

    #[tokio::test]
    async fn a_wait_ends_when_the_holder_drops_its_guard() {
        let slots = CheckoutSlots::new();
        let guard = slots.claim("bg_wait", "worktree removal").unwrap();
        let waiter_slots = slots.clone();
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let waiter = tokio::spawn(async move {
            let result = waiter_slots
                .wait(
                    "bg_wait",
                    Instant::now() + Duration::from_secs(5),
                    "prompt revival",
                )
                .await;
            let _ = tx.send(result);
        });

        assert!(
            tokio::time::timeout(Duration::from_millis(60), &mut rx)
                .await
                .is_err(),
            "the wait must not finish while the first guard is held"
        );
        drop(guard);
        let claimed = tokio::time::timeout(Duration::from_secs(2), &mut rx)
            .await
            .expect("the waiter claims the slot once it is released")
            .expect("the waiter task sent its result")
            .expect("the waiter got a guard");
        drop(claimed);
        assert!(!slots.in_flight("bg_wait"));
        waiter.await.unwrap();
    }

    #[tokio::test]
    async fn a_wait_that_runs_out_reports_the_holder_without_stealing() {
        let slots = CheckoutSlots::new();
        let _holder = slots.claim("bg_timeout", "worktree removal").unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            slots.wait(
                "bg_timeout",
                Instant::now() + Duration::from_millis(40),
                "prompt revival",
            ),
        )
        .await
        .expect("the wait stops at its deadline");
        let Err(reason) = result else {
            panic!("a held slot cannot be claimed by a second operation");
        };
        assert!(reason.contains("worktree removal"), "{reason}");
        assert!(slots.in_flight("bg_timeout"));

        // A free slot is claimed immediately even when the deadline has already passed.
        assert!(slots
            .wait("bg_free", Instant::now(), "prompt revival")
            .await
            .is_ok());
    }

    #[test]
    fn a_guard_releases_its_slot_when_its_holder_panics() {
        let slots = CheckoutSlots::new();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = slots.claim("bg_panic", "worktree removal").unwrap();
            panic!("holder panicked");
        }));
        assert!(panicked.is_err());
        assert!(!slots.in_flight("bg_panic"));
        assert!(slots.claim("bg_panic", "prompt revival").is_some());

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = slots.claim_pool_slot(42).unwrap();
            panic!("pool holder panicked");
        }));
        assert!(panicked.is_err());
        assert!(slots.claim_pool_slot(42).is_some());
    }

    #[test]
    fn pool_slot_and_pool_acquire_claim_are_separate_claims() {
        let slots = CheckoutSlots::new();
        let slot_guard = slots.claim_pool_slot(7).expect("first slot claimant");
        assert!(slots.claim_pool_slot(7).is_none());
        assert!(slots.claim_pool_slot(8).is_some());

        let acquire = slots
            .claim_pool_acquire(7)
            .expect("an acquire claim does not collide with the slot guard");
        assert!(slots.claim_pool_acquire(7).is_none());

        drop(slot_guard);
        assert!(
            slots.claim_pool_slot(7).is_some(),
            "the slot is free while its acquire claim is still held"
        );
        drop(acquire);
        assert!(slots.claim_pool_acquire(7).is_some());

        let live = slots.claim_pool_acquire(9).unwrap();
        assert!(slots.pool_claim_live(9));
        slots.revoke_pool_claim(9);
        assert!(!slots.pool_claim_live(9));
        drop(live);
        assert!(slots.claim_pool_acquire(9).is_some());
    }

    #[test]
    fn preparation_keeps_first_start_and_ready_until_forgotten_and_is_counted() {
        let slots = CheckoutSlots::new();
        assert_eq!(slots.preparation_of("bg_prep"), None);

        slots.preparation_started("bg_prep", 100);
        slots.preparation_started("bg_prep", 200);
        assert_eq!(
            slots.preparation_of("bg_prep"),
            Some(WorktreePreparation {
                started_at: 100,
                ready_at: None,
            })
        );

        slots.preparation_ready("bg_prep", 150);
        slots.preparation_ready("bg_prep", 300);
        assert_eq!(
            slots.preparation_of("bg_prep"),
            Some(WorktreePreparation {
                started_at: 100,
                ready_at: Some(150),
            })
        );

        // A ready notice arriving before any started notice still starts the record.
        slots.preparation_ready("bg_ready_first", 500);
        assert_eq!(
            slots.preparation_of("bg_ready_first"),
            Some(WorktreePreparation {
                started_at: 500,
                ready_at: Some(500),
            })
        );

        let mut report = HeldReport::default();
        slots.held(&mut report);
        let rows = report.into_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].name, "worktree.preparations");
        assert_eq!(rows[0].entries, 2);
        assert!(!rows[0].busy);

        slots.preparation_forget("bg_prep");
        assert_eq!(slots.preparation_of("bg_prep"), None);
    }
}
