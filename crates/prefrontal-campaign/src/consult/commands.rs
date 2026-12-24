//! Consult-owned command entry points.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::sync::Arc;
use std::time::Duration;

use super::state::ConsultInflightGuard;

use super::{Consult, ConsultDriveSeam};

/// How long the recovery pass waits for one consult's drive before letting it
/// finish on its own task. Ordinary drives end well inside this; a campaign
/// drive that runs lab actions (provision, parity, baseline samples) can take
/// ten minutes, and the pass is also what probes every other consult's sent
/// attempts once a second.
pub const RECOVERY_INLINE_DRIVE_WAIT: Duration = Duration::from_secs(5);

/// Drives a kick worker reruns back to back before it starts waiting between
/// reruns. A kick queued while a drive runs normally means real work arrived
/// (an attempt replied, a phase advanced), and a few prompt reruns keep those
/// cascades fast.
const IMMEDIATE_KICK_RERUNS: u32 = 3;
/// The first wait once a worker keeps being re-kicked; it doubles per rerun.
const KICK_RERUN_BACKOFF_BASE: Duration = Duration::from_millis(100);
/// The longest wait between reruns. A drive that kicks itself on every pass
/// without making progress then runs about once per this interval instead of
/// continuously, which would keep a CPU core busy for nothing.
const KICK_RERUN_BACKOFF_MAX: Duration = Duration::from_secs(2);

/// How long a kick worker waits before its `rerun`-th consecutive rerun.
fn kick_rerun_backoff(rerun: u32) -> Option<Duration> {
    let backed_off = rerun.checked_sub(IMMEDIATE_KICK_RERUNS + 1)?;
    Some(
        KICK_RERUN_BACKOFF_BASE
            .saturating_mul(1u32 << backed_off.min(16))
            .min(KICK_RERUN_BACKOFF_MAX),
    )
}

struct KickWorkerMembershipGuard {
    consult: Consult,
    consult_id: String,
    armed: bool,
}

impl KickWorkerMembershipGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for KickWorkerMembershipGuard {
    fn drop(&mut self) {
        if self.armed {
            // A drive can panic while this worker is awaiting it. Clear its registration
            // so a later kick can start a replacement worker.
            self.consult.release_kick_worker(&self.consult_id);
        }
    }
}

impl Consult {
    /// Coalesce a durable consult wake before invoking the narrowly named drive seam.
    pub fn kick<C>(&self, context: Arc<C>, consult_id: String)
    where
        C: ConsultDriveSeam,
    {
        if !self.queue_kick(consult_id.clone()) {
            return;
        }
        let consult = self.clone();
        tokio::spawn(async move {
            consult.run_kick_worker(context, consult_id).await;
        });
    }

    /// Run a drive the recovery pass has already claimed, waiting at most
    /// `inline_wait` for it. Returns true when the drive finished in that window.
    ///
    /// A drive that runs longer keeps going on its own task and keeps the claim,
    /// so no other drive of the same consult starts meanwhile; when it ends it
    /// rearms the recovery owner, which then re-reads when its next pass is due.
    /// The pass moves on instead of waiting: a serial pass that awaited one
    /// campaign's long drive would leave every other consult's finished run
    /// unharvested for the same interval.
    pub async fn drive_claimed_for_recovery<C>(
        &self,
        context: Arc<C>,
        consult_id: String,
        guard: ConsultInflightGuard,
        inline_wait: Duration,
    ) -> bool
    where
        C: ConsultDriveSeam,
    {
        let drive_context = Arc::clone(&context);
        let drive_consult_id = consult_id.clone();
        let mut drive = tokio::spawn(async move {
            guard
                .run_drive(Box::pin(
                    drive_context.run_consult_drive_seam(drive_consult_id),
                ))
                .await;
        });
        match tokio::time::timeout(inline_wait, &mut drive).await {
            Ok(joined) => {
                if let Err(error) = joined {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: consult recovery drive for {consult_id} ended abnormally: {error}"
                    );
                }
                true
            }
            Err(_) => {
                tokio::spawn(async move {
                    let _ = drive.await;
                    context.rearm_consult_recovery_after_drive();
                });
                false
            }
        }
    }

    async fn run_kick_worker<C>(&self, context: Arc<C>, consult_id: String)
    where
        C: ConsultDriveSeam,
    {
        let mut membership_guard = KickWorkerMembershipGuard {
            consult: self.clone(),
            consult_id: consult_id.clone(),
            armed: true,
        };
        let mut reruns = 0u32;
        loop {
            // Register for the next release before trying the claim: a release
            // that lands between a failed claim and the wait still wakes us.
            let released = self.drive_release_notified();
            let Some(guard) = self.claim_kick_drive(&consult_id) else {
                released.await;
                continue;
            };
            drop(released);
            self.take_queued_kick(&consult_id);
            guard
                .run_drive(Box::pin(context.run_consult_drive_seam(consult_id.clone())))
                .await;
            drop(guard);
            // The recovery pass that queued this kick already armed its next wake
            // from the attempts that existed then; the drive above may have minted
            // and sent new ones with next_action_at = now. Without this rearm the
            // owner would sleep its parked backstop while those attempts were due,
            // delaying the harvest until the backstop expired.
            context.rearm_consult_recovery_after_drive();
            if self.finish_kick(&consult_id) {
                membership_guard.disarm();
                return;
            }
            // Another kick arrived during the drive. The drive itself can be the
            // kicker, so a chain of reruns slows down instead of spinning; the
            // queued kick stays pending and is served after the wait.
            reruns = reruns.saturating_add(1);
            if let Some(wait) = kick_rerun_backoff(reruns) {
                tokio::time::sleep(wait).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::Duration;

    use super::super::{Consult, ConsultDriveSeam};

    /// A drive that blocks until released, like a campaign drive running lab actions.
    struct StallingDriveSeam {
        release: tokio::sync::Notify,
        drives_finished: AtomicUsize,
        rearms: AtomicUsize,
    }

    impl ConsultDriveSeam for StallingDriveSeam {
        async fn run_consult_drive_seam(&self, _consult_id: String) {
            self.release.notified().await;
            self.drives_finished.fetch_add(1, Ordering::SeqCst);
        }

        fn rearm_consult_recovery_after_drive(&self) {
            self.rearms.fetch_add(1, Ordering::SeqCst);
        }
    }

    // The recovery pass that claimed a drive must not wait out a long one: it is the
    // same pass that probes every other consult's sent attempts. The drive keeps its
    // claim while it runs off the pass, and when it ends it rearms the recovery owner
    // so the next pass is scheduled from the attempts the drive left.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_recovery_drive_that_outlasts_the_inline_wait_continues_off_the_pass() {
        let seam = Arc::new(StallingDriveSeam {
            release: tokio::sync::Notify::new(),
            drives_finished: AtomicUsize::new(0),
            rearms: AtomicUsize::new(0),
        });
        let consult = Consult::default();
        let guard = consult.claim_drive("ct_long").expect("first claim");
        let finished_inline = tokio::time::timeout(
            Duration::from_secs(5),
            consult.drive_claimed_for_recovery(
                Arc::clone(&seam),
                "ct_long".to_string(),
                guard,
                Duration::from_millis(50),
            ),
        )
        .await
        .expect("the pass returns while the drive is still running");
        assert!(!finished_inline);
        assert!(
            consult.claim_drive("ct_long").is_none(),
            "the running drive keeps the consult's claim"
        );
        assert_eq!(seam.rearms.load(Ordering::SeqCst), 0);

        seam.release.notify_one();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while seam.rearms.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(seam.drives_finished.load(Ordering::SeqCst), 1);
        assert_eq!(
            seam.rearms.load(Ordering::SeqCst),
            1,
            "the drive rearms the owner when it ends"
        );
        assert!(
            consult.claim_drive("ct_long").is_some(),
            "the claim is released"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_quick_recovery_drive_finishes_inline_and_releases_its_claim() {
        let seam = Arc::new(CountingDriveSeam {
            drives: AtomicUsize::new(0),
            rearms: AtomicUsize::new(0),
        });
        let consult = Consult::default();
        let guard = consult.claim_drive("ct_quick").expect("first claim");
        assert!(
            consult
                .drive_claimed_for_recovery(
                    Arc::clone(&seam),
                    "ct_quick".to_string(),
                    guard,
                    Duration::from_secs(5),
                )
                .await
        );
        assert_eq!(seam.drives.load(Ordering::SeqCst), 1);
        assert_eq!(
            seam.rearms.load(Ordering::SeqCst),
            0,
            "the pass itself arms the next wake after an inline drive"
        );
        assert!(consult.claim_drive("ct_quick").is_some());
    }

    struct CountingDriveSeam {
        drives: AtomicUsize,
        rearms: AtomicUsize,
    }

    struct GatedRearmDriveSeam {
        drives: AtomicUsize,
        rearms: AtomicUsize,
        rearm_started: tokio::sync::Notify,
        allow_rearm: (Mutex<bool>, Condvar),
    }

    impl GatedRearmDriveSeam {
        fn allow_rearm(&self) {
            let (allowed, signal) = &self.allow_rearm;
            *allowed.lock().expect("rearm gate poisoned") = true;
            signal.notify_one();
        }
    }

    struct ReleaseRearmOnDrop<'a>(&'a GatedRearmDriveSeam);

    impl Drop for ReleaseRearmOnDrop<'_> {
        fn drop(&mut self) {
            self.0.allow_rearm();
        }
    }

    impl ConsultDriveSeam for GatedRearmDriveSeam {
        async fn run_consult_drive_seam(&self, _consult_id: String) {
            self.drives.fetch_add(1, Ordering::SeqCst);
        }

        fn rearm_consult_recovery_after_drive(&self) {
            self.rearm_started.notify_one();
            let (allowed, signal) = &self.allow_rearm;
            let mut allowed = allowed.lock().expect("rearm gate poisoned");
            while !*allowed {
                allowed = signal.wait(allowed).expect("rearm gate poisoned");
            }
            self.rearms.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct PanicOnceDriveSeam {
        drives: AtomicUsize,
    }

    impl ConsultDriveSeam for PanicOnceDriveSeam {
        async fn run_consult_drive_seam(&self, _consult_id: String) {
            if self.drives.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("first kick drive panics to exercise worker cleanup");
            }
        }

        fn rearm_consult_recovery_after_drive(&self) {}
    }

    impl ConsultDriveSeam for CountingDriveSeam {
        async fn run_consult_drive_seam(&self, _consult_id: String) {
            self.drives.fetch_add(1, Ordering::SeqCst);
        }

        fn rearm_consult_recovery_after_drive(&self) {
            self.rearms.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Records which consults were driven, in order.
    #[derive(Default)]
    struct RecordingDriveSeam {
        driven: Mutex<Vec<String>>,
    }

    impl RecordingDriveSeam {
        fn driven(&self) -> Vec<String> {
            self.driven
                .lock()
                .expect("driven consults poisoned")
                .clone()
        }
    }

    impl ConsultDriveSeam for RecordingDriveSeam {
        async fn run_consult_drive_seam(&self, consult_id: String) {
            self.driven
                .lock()
                .expect("driven consults poisoned")
                .push(consult_id);
        }

        fn rearm_consult_recovery_after_drive(&self) {}
    }

    /// A drive that queues another kick of its own consult on every pass, like a
    /// seating pass that re-prepares the same seat and kicks after each prepare.
    /// It stops after `limit` drives, so a worker that never waits ends too: it
    /// would otherwise keep the paused clock from moving and hang the test.
    struct SelfKickingDriveSeam {
        consult: Consult,
        limit: usize,
        driven_at: Mutex<Vec<tokio::time::Instant>>,
    }

    impl ConsultDriveSeam for SelfKickingDriveSeam {
        async fn run_consult_drive_seam(&self, consult_id: String) {
            let mut driven_at = self.driven_at.lock().expect("drive times poisoned");
            driven_at.push(tokio::time::Instant::now());
            if driven_at.len() < self.limit {
                self.consult.queue_kick(consult_id);
            }
        }

        fn rearm_consult_recovery_after_drive(&self) {}
    }

    // A drive that kicks itself without making progress must not rerun back to
    // back forever: after a few prompt reruns the worker waits, with a growing
    // bounded backoff, before it serves the next queued kick.
    #[tokio::test(start_paused = true)]
    async fn a_self_kicking_drive_backs_off_instead_of_spinning() {
        let consult = Consult::default();
        let seam = Arc::new(SelfKickingDriveSeam {
            consult: consult.clone(),
            limit: 7,
            driven_at: Mutex::default(),
        });
        consult.kick(Arc::clone(&seam), "ct_spin".to_string());
        // Paused time passes only while every task waits, so this outlasts all
        // the worker's waits however busy the machine is.
        tokio::time::sleep(Duration::from_secs(60)).await;
        let driven_at = seam.driven_at.lock().expect("drive times poisoned");
        let waits: Vec<_> = driven_at
            .windows(2)
            .map(|pair| (pair[1] - pair[0]).as_millis())
            .collect();
        assert_eq!(
            waits,
            [0, 0, 0, 100, 200, 400],
            "three immediate reruns, then a wait that doubles"
        );
    }

    #[test]
    fn kick_rerun_backoff_starts_after_the_immediate_reruns_and_is_bounded() {
        assert_eq!(super::kick_rerun_backoff(1), None);
        assert_eq!(super::kick_rerun_backoff(3), None);
        assert_eq!(
            super::kick_rerun_backoff(4),
            Some(Duration::from_millis(100))
        );
        assert_eq!(
            super::kick_rerun_backoff(5),
            Some(Duration::from_millis(200))
        );
        assert_eq!(super::kick_rerun_backoff(40), Some(Duration::from_secs(2)));
        assert_eq!(
            super::kick_rerun_backoff(u32::MAX),
            Some(Duration::from_secs(2))
        );
    }

    // A release used to wake only the oldest waiting kick worker. With kick
    // workers for two held consults waiting, releasing A woke B's worker, which
    // found B still held and slept again, while A's worker slept on with A free:
    // A's kick then waited for B's unrelated release.
    #[tokio::test(start_paused = true)]
    async fn releasing_a_claim_wakes_its_kick_worker_while_another_consult_waits() {
        let seam = Arc::new(RecordingDriveSeam::default());
        let consult = Consult::default();
        let held_b = consult.claim_drive("ct_b").expect("claim b");
        let held_a = consult.claim_drive("ct_a").expect("claim a");
        // B's kick worker starts waiting first, then A's. Each paused-clock
        // sleep lets the spawned workers run until they wait.
        consult.kick(Arc::clone(&seam), "ct_b".to_string());
        tokio::time::sleep(Duration::from_millis(10)).await;
        consult.kick(Arc::clone(&seam), "ct_a".to_string());
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(seam.driven().is_empty(), "both claims are held");

        drop(held_a);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            seam.driven(),
            ["ct_a"],
            "A's kick drives once A is released"
        );
        assert!(
            consult.claim_drive("ct_b").is_none(),
            "B's claim is still held"
        );

        drop(held_b);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(seam.driven(), ["ct_a", "ct_b"]);
    }

    // A kick worker's drive runs outside the recovery pass, so the attempts it
    // sends are invisible to the wake the pass armed before the kick. Every
    // finished drive must rearm the recovery owner, or the owner sleeps its
    // parked backstop with live attempts due and delays their harvest.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn kick_driven_drive_rearms_the_recovery_owner_when_it_ends() {
        let seam = Arc::new(GatedRearmDriveSeam {
            drives: AtomicUsize::new(0),
            rearms: AtomicUsize::new(0),
            rearm_started: tokio::sync::Notify::new(),
            allow_rearm: (Mutex::new(false), Condvar::new()),
        });
        let consult = Consult::default();
        let _release_rearm_on_exit = ReleaseRearmOnDrop(&seam);
        let rearm_started = seam.rearm_started.notified();
        consult.kick(Arc::clone(&seam), "ct_kick".to_string());
        tokio::time::timeout(Duration::from_secs(5), rearm_started)
            .await
            .expect("the drive reaches the recovery rearm");
        assert_eq!(seam.drives.load(Ordering::SeqCst), 1);

        seam.allow_rearm();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while seam.rearms.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            seam.rearms.load(Ordering::SeqCst),
            1,
            "the test waits for the recovery rearm to finish"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_kick_worker_unwind_releases_membership_for_later_kicks() {
        let seam = Arc::new(PanicOnceDriveSeam {
            drives: AtomicUsize::new(0),
        });
        let consult = Consult::default();
        let consult_id = "ct_panicking_kick";
        consult.kick(Arc::clone(&seam), consult_id.to_string());

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while seam.drives.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline {
            tokio::task::yield_now().await;
        }
        assert_eq!(seam.drives.load(Ordering::SeqCst), 1);

        while consult.has_kick_worker(consult_id) && tokio::time::Instant::now() < deadline {
            tokio::task::yield_now().await;
        }
        assert!(
            !consult.has_kick_worker(consult_id),
            "unwinding must release worker membership"
        );

        consult.kick(Arc::clone(&seam), consult_id.to_string());
        while seam.drives.load(Ordering::SeqCst) < 2 && tokio::time::Instant::now() < deadline {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            seam.drives.load(Ordering::SeqCst),
            2,
            "a later kick must start a worker after the first drive panics"
        );
    }
}
