use cortexkit_causes::{StaticCauseDefinition, StaticValueSpec};

pub const WORKER_ENDED: StaticCauseDefinition =
    StaticCauseDefinition::new("worker_ended", "other", "The task has already ended.");

pub const WORKER_GONE: StaticCauseDefinition = StaticCauseDefinition::new(
    "worker_gone",
    "not_found",
    "The worker isn't on this computer any more.",
);

pub const WORKER_PART_OF_PLAN: StaticCauseDefinition = StaticCauseDefinition::new(
    "worker_part_of_plan",
    "settings",
    "The task is one step of a larger plan, so it can't be paused or stopped alone.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso").optional()]);

pub const WORKER_WAITS_FOR_FONSO: StaticCauseDefinition = StaticCauseDefinition::new(
    "worker_waits_for_fonso",
    "permission",
    "Only the Fonso that gave the task can start it again.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso").optional()]);

pub const WORKER_WITHOUT_PAUSE: StaticCauseDefinition = StaticCauseDefinition::new(
    "worker_without_pause",
    "settings",
    "This kind of work can't be paused.",
);
