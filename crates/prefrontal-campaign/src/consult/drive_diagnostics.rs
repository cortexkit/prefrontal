use std::future::Future;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use tokio::time::{self, Instant};

use super::RECOVERY_INLINE_DRIVE_WAIT;

pub(super) const DRIVE_REPORT_INTERVAL: Duration = Duration::from_secs(10 * 60);

#[derive(Clone, Copy)]
pub(super) enum ClaimSource {
    Kick,
    Recovery,
    Other,
}

impl ClaimSource {
    fn name(self) -> &'static str {
        match self {
            Self::Kick => "kick",
            Self::Recovery => "recovery",
            Self::Other => "other",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum MintStep {
    Lease = 1,
    MissingDetails,
    IntegrationRefCheck,
    PlanParse,
    OwnerHold,
    PlanValidation,
    CitationChecks,
    PrepareGraph,
    EvidenceFreeze,
    DraftAndDemandReads,
    StoreMint,
    RecordActivity,
}

fn step_name(step: usize) -> &'static str {
    match step {
        n if n == MintStep::Lease as usize => "mint.lease",
        n if n == MintStep::MissingDetails as usize => "mint.missing_details",
        n if n == MintStep::IntegrationRefCheck as usize => "mint.integration_ref_check",
        n if n == MintStep::PlanParse as usize => "mint.plan_parse",
        n if n == MintStep::OwnerHold as usize => "mint.owner_hold",
        n if n == MintStep::PlanValidation as usize => "mint.plan_validation",
        n if n == MintStep::CitationChecks as usize => "mint.citation_checks",
        n if n == MintStep::PrepareGraph as usize => "mint.prepare_graph",
        n if n == MintStep::EvidenceFreeze as usize => "mint.freeze_for_mint",
        n if n == MintStep::DraftAndDemandReads as usize => "mint.draft_and_demand_reads",
        n if n == MintStep::StoreMint as usize => "mint.store_mint",
        n if n == MintStep::RecordActivity as usize => "mint.record_activity",
        _ => "none",
    }
}

pub(super) struct ClaimDiagnostics {
    pub(super) consult_id: Arc<str>,
    source: ClaimSource,
    claimed_at: Instant,
    step: AtomicUsize,
}

tokio::task_local! {
    static CURRENT_DRIVE: Arc<ClaimDiagnostics>;
}

pub(crate) struct MintProgress(Option<Arc<ClaimDiagnostics>>);

impl MintProgress {
    pub(crate) fn start() -> Self {
        let mint = Self(CURRENT_DRIVE.try_with(Arc::clone).ok());
        mint.step(MintStep::Lease);
        mint
    }

    pub(crate) fn step(&self, step: MintStep) {
        if let Some(diagnostics) = &self.0 {
            diagnostics.step.store(step as usize, Ordering::Relaxed);
        }
    }
}

impl Drop for MintProgress {
    fn drop(&mut self) {
        // A drive may go on to dispatch; do not report Mint once the seam has returned.
        if let Some(diagnostics) = &self.0 {
            diagnostics.step.store(0, Ordering::Relaxed);
        }
    }
}

impl ClaimDiagnostics {
    pub(super) fn new(consult_id: &str, source: ClaimSource) -> Self {
        Self {
            consult_id: consult_id.into(),
            source,
            claimed_at: Instant::now(),
            step: AtomicUsize::new(0),
        }
    }

    pub(super) fn skipped(&self, now: Instant) -> Option<String> {
        let held_for = now - self.claimed_at;
        if held_for < RECOVERY_INLINE_DRIVE_WAIT {
            return None;
        }
        Some(format!(
            "[{PREFRONTAL_MODULE_ID}] WARN: recovery skipped a consult because another drive still holds it; that drive has not returned consult={} source={} held_ms={} step={}",
            self.consult_id,
            self.source.name(),
            held_for.as_millis(),
            step_name(self.step.load(Ordering::Relaxed)),
        ))
    }

    pub(super) async fn run(self: &Arc<Self>, drive: impl Future<Output = ()>) {
        self.run_with_report(drive, |line| eprintln!("{line}"))
            .await;
    }

    async fn run_with_report(
        self: &Arc<Self>,
        drive: impl Future<Output = ()>,
        report: impl Fn(String) + Send + 'static,
    ) {
        // Start the monitor before entering the drive: if the drive blocks in
        // synchronous work, a freshly spawned task could still be queued on its worker.
        let (monitor_ready, ready) = tokio::sync::oneshot::channel();
        let (running, mut finished) = tokio::sync::oneshot::channel::<()>();
        let diagnostics = Arc::clone(self);
        let started = Instant::now();
        tokio::spawn(async move {
            let mut next = started + RECOVERY_INLINE_DRIVE_WAIT;
            let _ = monitor_ready.send(());
            loop {
                tokio::select! {
                    biased;
                    _ = &mut finished => break,
                    _ = time::sleep_until(next) => {
                        let now = Instant::now();
                        let step = step_name(diagnostics.step.load(Ordering::Relaxed));
                        report(format!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: a consult drive is still running and holds the consult until it returns consult={} source={} elapsed_ms={} step={}",
                            diagnostics.consult_id,
                            diagnostics.source.name(),
                            (now - started).as_millis(),
                            step,
                        ));
                        next = now + DRIVE_REPORT_INTERVAL;
                    }
                }
            }
        });
        let _ = ready.await;
        CURRENT_DRIVE.scope(Arc::clone(self), drive).await;
        // Dropping the sender on return or unwind stops the monitor.
        drop(running);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::{mpsc, Notify};

    async fn next_report(lines: &mut mpsc::UnboundedReceiver<String>) -> String {
        time::timeout(Duration::from_secs(1), lines.recv())
            .await
            .expect("the stalled drive reports on time")
            .expect("the stalled drive reports its step")
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_drive_names_its_mint_step_at_five_seconds_and_repeats() {
        let diagnostics = Arc::new(ClaimDiagnostics::new("ct_stalled", ClaimSource::Kick));
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let (report, mut lines) = mpsc::unbounded_channel();
        let drive = tokio::spawn({
            let diagnostics = Arc::clone(&diagnostics);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            async move {
                diagnostics
                    .run_with_report(
                        async {
                            let progress = MintProgress::start();
                            progress.step(MintStep::EvidenceFreeze);
                            entered.notify_one();
                            release.notified().await;
                        },
                        move |line| report.send(line).unwrap(),
                    )
                    .await;
            }
        });
        entered.notified().await;
        time::advance(Duration::from_secs(4)).await;
        assert!(lines.try_recv().is_err(), "no report before five seconds");

        time::advance(Duration::from_secs(1)).await;
        let first = next_report(&mut lines).await;
        assert!(first.contains("consult=ct_stalled source=kick elapsed_ms=5000"));
        assert!(first.contains("step=mint.freeze_for_mint"));

        time::advance(DRIVE_REPORT_INTERVAL - Duration::from_secs(1)).await;
        assert!(lines.try_recv().is_err(), "no report within ten minutes");
        time::advance(Duration::from_secs(1)).await;
        let repeat = next_report(&mut lines).await;
        assert!(repeat.contains("elapsed_ms=605000 step=mint.freeze_for_mint"));

        release.notify_one();
        drive.await.unwrap();
        assert_eq!(step_name(diagnostics.step.load(Ordering::Relaxed)), "none");
        assert_eq!(
            lines.recv().await,
            None,
            "monitor stops on drive completion"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn drive_finishing_under_five_seconds_reports_nothing() {
        let diagnostics = Arc::new(ClaimDiagnostics::new("ct_quick", ClaimSource::Kick));
        let (report, mut lines) = mpsc::unbounded_channel();
        diagnostics
            .run_with_report(time::sleep(Duration::from_secs(4)), move |line| {
                report.send(line).unwrap();
            })
            .await;
        assert_eq!(lines.recv().await, None, "quick drive reports nothing");
    }
}
