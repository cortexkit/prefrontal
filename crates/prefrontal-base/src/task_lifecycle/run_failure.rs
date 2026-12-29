use prefrontal_core::manager::{runner_causes::RunnerCauses, ManagerTaskRecord};
use serde_json::{json, Value};

use crate::work_run_state::parse_llm_runner_run_state;

/// A runner's causes are only valid for the attempt that returned them. The
/// terminal write checks these identifiers against the current attempt and
/// stores only the causes and the runner's module. It is passed around in a box,
/// because the recovery handlers name it at many call sites, and each of them
/// takes its size from the stack in an unoptimized build.
pub struct RunFailure {
    task: String,
    session: Option<String>,
    started_at: Option<i64>,
    run: Option<String>,
    model: Option<String>,
    pub(super) causes: RunnerCauses,
}

impl RunFailure {
    pub(super) fn from_error(task: &ManagerTaskRecord, error: Option<&Value>) -> Option<Box<Self>> {
        let causes = RunnerCauses::from_error(&task.worker_placement().module, error?)?;
        Some(Box::new(Self::new(task, causes)))
    }

    pub(super) fn new(task: &ManagerTaskRecord, causes: RunnerCauses) -> Self {
        Self {
            task: task.background_task_id.clone(),
            session: task.session_id.clone(),
            started_at: task.started_at,
            run: parse_llm_runner_run_state(task)
                .status_run_id()
                .map(str::to_owned),
            model: task.model_json.clone(),
            causes,
        }
    }

    pub(super) fn matches(&self, task: &ManagerTaskRecord) -> bool {
        self.task == task.background_task_id
            && self.session == task.session_id
            && self.started_at == task.started_at
            && self.model == task.model_json
            && self.causes.module == task.worker_placement().module
            && self.run.as_deref() == parse_llm_runner_run_state(task).status_run_id()
    }

    pub(super) fn for_scheduled_resume(&self) -> Option<Value> {
        Some(json!({"run":self.run.as_ref()?, "runnerCauses":self.causes.to_value()}))
    }

    pub(super) fn from_scheduled_resume(
        task: &ManagerTaskRecord,
        pending: &Value,
    ) -> Option<Box<Self>> {
        let run = pending["run"].as_str()?;
        let failure = Self::new(task, RunnerCauses::from_value(&pending["runnerCauses"])?);
        (failure.run.as_deref() == Some(run)).then(|| Box::new(failure))
    }
}
