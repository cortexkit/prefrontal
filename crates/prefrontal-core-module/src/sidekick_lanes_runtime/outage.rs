use super::StageError;
use crate::llm_runner_consumer::LlmRunnerConsumer;
use prefrontal_base::task_lifecycle::runner_wait::OUTAGE_FAILURE;
use std::path::Path;

pub(super) async fn check_lane_runner(
    consumer: &LlmRunnerConsumer,
    placement: &prefrontal_core::manager::substrate::WorkerPlacement,
    root: &Path,
    session: &str,
    needs: crate::llm_runner_consumer::WorkerNeeds,
) -> Result<(), StageError> {
    use crate::llm_runner_consumer::WorkerFitError;

    consumer
        .require_worker_fit(placement, root, session, needs)
        .await
        .map_err(|error| match error {
            WorkerFitError::DescribeUnavailable(cause) => match consumer.runner_outage() {
                Some(outage) if outage.is_gone() => runner_gone(),
                Some(_) => restarting_runner(),
                None => runner_admission_unavailable(&cause.to_string()).with_unanswered_describe(),
            },
            WorkerFitError::CapabilityMissing {
                capability: "plans", ..
            } if matches!(needs, crate::llm_runner_consumer::WorkerNeeds::ReaderLane) => StageError { detail: None, code: "lane_plan_unavailable".into(),
            message: "The runner doesn't accept tool plans, which a sidekick reader needs for its repository tools, so the reader didn't start.".into(),
            transient: None, },
            WorkerFitError::CapabilityMissing { message, .. } => StageError { detail: None, code: "runner_capability_missing".into(),
            message,
            transient: None, },
        })
}

pub(super) fn runner_admission_unavailable(cause: &str) -> StageError {
    StageError {
        detail: None,
        code: "runner_unavailable".into(),
        message: cause.into(),
        transient: None,
    }
}

pub(super) fn checked_runner_error(
    consumer: &LlmRunnerConsumer,
    daemon_refusal: bool,
    error: StageError,
) -> StageError {
    // A lost connection carries no verdict of its own, but the daemon may already have
    // said that this runner is gone. Waiting for it would then never end.
    let away = daemon_refusal || (error.runner_interruption() && !error.run_lost());
    if away
        && consumer
            .runner_outage()
            .is_some_and(|outage| outage.is_gone())
    {
        runner_gone()
    } else if !daemon_refusal {
        error
    } else {
        restarting_runner()
    }
}

fn restarting_runner() -> StageError {
    runner_admission_unavailable("The runner is restarting or draining. Prefrontal keeps this reader waiting while the daemon says the runner will come back.")
}

pub(super) fn runner_gone() -> StageError {
    StageError {
        detail: None,
        code: "runner_gone".into(),
        message: OUTAGE_FAILURE.into(),
        transient: None,
    }
}
