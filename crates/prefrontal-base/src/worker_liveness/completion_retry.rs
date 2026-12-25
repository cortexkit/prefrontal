use prefrontal_core::held_memory::HeldBytes;
use std::borrow::Borrow;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use prefrontal_core::effects::{store::EffectStore, types::EffectStatus};
use prefrontal_core::manager::{ManagerTaskRecord, ManagerTaskStore};

use crate::clock::now_ms;
use crate::finalization_contract::mason_submission_report;
use crate::task_lifecycle::{work_ports::WorkPorts, work_service::WorkService};
use crate::work_run_state::{parse_llm_runner_run_state, runs_on_llm_runner};
use crate::worker_liveness::service_items::UnconditionalCompletionSweepGuard;

// Bound both local hold checks per cadence and fresh status reads after a claim loses its
// compare-and-swap (CAS) or a hold releases.
const BATCH_LIMIT: usize = 8;
const PROBE_LIMIT: u8 = 3;

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum RetryWhen {
    Claim,
    AwaitedDelivery(Option<i64>),
    AwaitedFollowup(String),
    RunDelivery,
}

#[derive(Clone, PartialEq, Eq)]
struct Target {
    task: String,
    session: String,
    run: String,
    window: i64,
}
prefrontal_core::held_bytes!(Target { task, session, run });

impl Target {
    fn for_task(task: &ManagerTaskRecord) -> Option<Self> {
        Self::with_run(task, || {
            parse_llm_runner_run_state(task)
                .status_run_id()
                .map(str::to_owned)
        })
    }

    fn with_run(task: &ManagerTaskRecord, run: impl FnOnce() -> Option<String>) -> Option<Self> {
        if !runs_on_llm_runner(task)
            || !matches!(task.task_state.as_deref(), Some("running" | "starting"))
            || task.finalized_at.is_some()
        {
            return None;
        }
        Some(Self {
            task: task.background_task_id.clone(),
            session: task.session_id.clone()?,
            run: run()?,
            window: task.started_at.unwrap_or(task.time_created),
        })
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Retry {
    target: Target,
    when: RetryWhen,
    probes_left: u8,
}

#[derive(Default)]
pub(crate) struct CompletionRetries {
    queue: Mutex<VecDeque<Retry>>,
    seeded: AtomicBool,
    in_flight: Arc<AtomicBool>,
}

impl CompletionRetries {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("work.completion_retries", &self.queue, |queue, meter| {
            let targets = queue.iter().map(|retry| retry.target.held_bytes(meter));
            let targets: usize = targets.sum();
            (
                queue.len(),
                targets + queue.capacity() * std::mem::size_of::<Retry>(),
            )
        });
    }
}

impl WorkService {
    pub(crate) fn retry_completion(&self, task: &ManagerTaskRecord, when: RetryWhen) {
        let state = self.worker_reads.run_state(task);
        self.retry_completion_with_state(task, &state, when);
    }

    pub(crate) fn retry_completion_with_state(
        &self,
        task: &ManagerTaskRecord,
        state: &crate::llm_runner_consumer::LlmRunnerRunState,
        when: RetryWhen,
    ) {
        let Some(target) = Target::with_run(task, || state.status_run_id().map(str::to_owned))
        else {
            return;
        };
        let mut queue = self.completion_retries.queue.lock().unwrap();
        if let Some(retry) = queue.iter_mut().find(|r| r.target == target) {
            // A claim on the retry path can lose too. Do not start a new budget for it,
            // or replace a known hold with an unconditional probe.
            if when != RetryWhen::Claim {
                retry.when = when;
            }
            return;
        }
        queue.push_back(Retry {
            target,
            when,
            probes_left: PROBE_LIMIT,
        });
    }

    /// Recover accepted submissions even if the process restarted after the hold cleared.
    pub fn seed_completion_retries(&self, tasks: &[impl Borrow<ManagerTaskRecord>]) {
        if !self.completion_retries.seeded.swap(true, Ordering::AcqRel) {
            for task in tasks.iter().map(Borrow::borrow) {
                if mason_submission_report(task)
                    .is_some_and(|report| report.submitted_reply().is_some())
                {
                    self.retry_completion(task, RetryWhen::Claim);
                }
            }
        }
    }

    pub fn claim_completion_retry_pass(&self) -> Option<UnconditionalCompletionSweepGuard> {
        let state = &self.completion_retries;
        if state.queue.lock().unwrap().is_empty() || state.in_flight.swap(true, Ordering::AcqRel) {
            return None;
        }
        Some(UnconditionalCompletionSweepGuard {
            in_flight: Arc::clone(&state.in_flight),
        })
    }

    pub async fn run_completion_retries(&self, ports: &dyn WorkPorts) {
        let batch = {
            let mut queue = self.completion_retries.queue.lock().unwrap();
            let batch: Vec<_> = queue.iter().take(BATCH_LIMIT).cloned().collect();
            queue.rotate_left(batch.len());
            batch
        };
        for retry in batch {
            self.run_completion_retry(ports, retry).await;
        }
    }

    async fn run_completion_retry(&self, ports: &dyn WorkPorts, retry: Retry) {
        let store = &self.ctx.store;
        let Ok(current) = store.get_task(&retry.target.task) else {
            return;
        };
        let current = current.filter(|task| Target::for_task(task).as_ref() == Some(&retry.target));
        if current.is_none() || (retry.when == RetryWhen::Claim && retry.probes_left == 0) {
            let mut queue = self.completion_retries.queue.lock().unwrap();
            queue.retain(|item| item != &retry);
            return;
        }
        let current = current.unwrap();
        if !self.completion_retry_ready(&current, &retry.when) {
            return;
        }
        {
            let mut queue = self.completion_retries.queue.lock().unwrap();
            let Some(item) = queue.iter_mut().find(|item| **item == retry) else {
                return;
            };
            if item.when != RetryWhen::Claim {
                // Allow fresh attempts if the task row changes after the hold releases.
                item.probes_left = PROBE_LIMIT;
                item.when = RetryWhen::Claim;
            }
            item.probes_left -= 1;
        }
        let now = now_ms();
        // A queue entry is not proof of completion. Read run.status even if Broca has been
        // sending events recently. The normal terminal path checks the session and transcript,
        // and claims only if the task version, run state, and held-work checks still agree.
        if let Ok(Some((fresh, snapshot))) = self
            .llm_runner_probe_missed_terminal(ports, &current, &retry.target.session, now, true)
            .await
        {
            if Target::for_task(&fresh).as_ref() == Some(&retry.target) {
                Box::pin(
                    self.worker_liveness_apply_broca_terminal(ports, &fresh, &snapshot, now, true),
                )
                .await;
            }
        }
    }

    fn completion_retry_ready(&self, task: &ManagerTaskRecord, when: &RetryWhen) -> bool {
        let store = &self.ctx.store;
        let id = &task.background_task_id;
        match when {
            RetryWhen::Claim => true,
            RetryWhen::AwaitedDelivery(run_start) => {
                matches!(
                    store.awaited_work_is_open_or_undelivered(id, *run_start),
                    Ok(false)
                )
            }
            RetryWhen::AwaitedFollowup(key) => {
                // A pending follow-up owns the next turn. Let its terminal failure release
                // the hold without a turn; a successful send will have its own run to settle.
                matches!(store.get_intent(key), Ok(Some(effect)) if matches!(
                    effect.status, EffectStatus::NotSent | EffectStatus::Terminal | EffectStatus::Superseded
                ))
            }
            RetryWhen::RunDelivery => !parse_llm_runner_run_state(task).holds_ended_run(),
        }
    }
}
