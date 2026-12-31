use cortexkit_causes::{Cause, StaticCauseDefinition, StaticValueSpec, Value, ValueType};

define_cause!(NO_ACCOUNT_USABLE, no_account_usable, "sign_in", "Every account of a model that could do the task is blocked, for example because its sign-in was refused.");
define_cause!(
    NO_MODEL_AVAILABLE,
    no_model_available,
    "other",
    "No model was available for the task, and nothing more exact is known."
);
define_cause!(NO_MODEL_FITS, no_model_fits, "settings", "None of the models that may be used here can do the task: too weak, a missing ability, or too little room for the text. More models can be allowed.");
define_cause!(
    NO_MODEL_FREE,
    no_model_free,
    "wait",
    "Models that could do the task exist, but all are used up or busy right now."
);
define_cause!(
    NO_PROGRAM_FITS,
    no_program_fits,
    "settings",
    "No program on this computer can run this kind of task."
);
define_cause!(TASK_ACCOUNT_USED_UP, task_account_used_up, "limit", "The account that the task ran on is used up. The work can go on after the reset or with another model.");
/// The stored wait codes that have words of their own. Every other wait goes without one.
const MODEL_WAITS: &[&str] = &["paid_choice", "concurrency_full", "routing_outage"];

pub const TASK_WAITS_FOR_MODEL: StaticCauseDefinition = StaticCauseDefinition::new(
    "task_waits_for_model",
    "wait",
    "The task hasn't started because Routing hasn't selected or admitted a model. `waits_for` says what is missing: the person's decision about a pay-per-use key, a free place at the model's account, or Routing itself. `reason` is the stored wait code, for whoever looks for a fault; no sentence shows it.",
)
.with_values(&[
    StaticValueSpec::new("reason", ValueType::Name),
    StaticValueSpec::choice("waits_for", MODEL_WAITS).optional(),
]);

pub fn task_waits_for_model(reason: &str) -> Cause {
    let cause = super::make(TASK_WAITS_FOR_MODEL).with_value("reason", Value::name(reason));
    if MODEL_WAITS.contains(&reason) {
        cause.with_value("waits_for", Value::choice(reason))
    } else {
        cause
    }
}
define_cause!(
    TASK_CHANGED_AT_START,
    task_changed_at_start,
    "other",
    "The task was changed while a model was being chosen, so this start ended. Nothing ran."
);
define_cause!(TASK_COST_CHANGED, task_cost_changed, "limit", "What the task can cost no longer fits what was approved, so it stopped before the next paid step. Starting it again checks the cost again.");
define_cause!(
    TASK_COST_DECLINED,
    task_cost_declined,
    "limit",
    "The person didn't allow what the task's next step costs, so it ended. Nothing asks again by itself; it goes on only when somebody starts it again."
);
define_cause!(
    TASK_ENDED_WITHOUT_RESULT,
    task_ended_without_result,
    "other",
    "The run ended with an error and nothing was handed over."
);
define_cause!(
    TASK_FAILED,
    task_failed,
    "other",
    "The task failed, and nothing more exact is known."
);
define_cause!(
    TASK_FILES_NOT_COPIED,
    task_files_not_copied,
    "other",
    "Files that the task was given couldn't be copied into its folder."
);
define_cause!(
    TASK_FOLDER_FAILED,
    task_folder_failed,
    "other",
    "The task's own copy of the project couldn't be made or prepared."
);
define_cause!(
    TASK_NEVER_ANSWERED,
    task_never_answered,
    "defect",
    "The run was started and never gave a sign of life."
);
define_cause!(
    TASK_NEVER_STARTED,
    task_never_started,
    "defect",
    "The first instructions didn't arrive at the program that should run the task."
);
define_cause!(
    TASK_NEXT_MESSAGE_LOST,
    task_next_message_lost,
    "defect",
    "The task had begun, but its next instructions didn't arrive."
);
define_cause!(
    TASK_PROGRAM_UNREACHABLE,
    task_program_unreachable,
    "connection",
    "The program that runs the task couldn't be reached."
);
define_cause!(
    TASK_PROGRAM_TOO_OLD,
    task_program_too_old,
    "update",
    "The program that runs the task can't do what the task needs."
);
define_cause!(
    TASK_REFUSED_BY_PROGRAM,
    task_refused_by_program,
    "defect",
    "The program that should run the task refused it."
);

pub const TASK_REFUSED_BY_PROVIDER: StaticCauseDefinition =
    StaticCauseDefinition::new("task_refused_by_provider", "provider", "The model's provider refused the task under its usage rules. Other words or another model can help.")
        .with_values(&[StaticValueSpec::thing("provider", "provider").optional()]);

pub fn task_refused_by_provider(provider: Option<&str>) -> Cause {
    let cause = super::make(TASK_REFUSED_BY_PROVIDER);
    let cause = if let Some(provider) = provider {
        cause.with_value("provider", Value::thing(provider))
    } else {
        cause
    };
    cause
}

define_cause!(
    TASK_RUN_FAILED,
    task_run_failed,
    "other",
    "The model's run ended with an error. The runner's own cause follows if it gave one."
);
define_cause!(
    TASK_STAYED_PAUSED,
    task_stayed_paused,
    "wait",
    "The run was paused and didn't go on in time."
);
define_cause!(
    TASK_STOPPED_FROM_OUTSIDE,
    task_stopped_from_outside,
    "other",
    "The run was stopped by something other than the Fonso, for example a restart."
);
define_cause!(TASK_GOES_ON_WITHOUT_EXTRA_COST, task_goes_on_without_extra_cost, "limit", "A spending limit was reached, so the task goes on with a model that costs nothing extra. Nothing for the person to do.");
define_cause!(
    TASK_WENT_ON_ELSEWHERE,
    task_went_on_elsewhere,
    "other",
    "The account was used up, and the same work went on with another model. Nothing to do."
);
