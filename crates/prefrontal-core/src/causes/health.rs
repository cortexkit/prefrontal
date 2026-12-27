use cortexkit_causes::{Cause, StaticCauseDefinition, StaticValueSpec, Value, ValueType};

pub const AUTOMATION_CONFLICT: StaticCauseDefinition = StaticCauseDefinition::new(
    "automation_conflict",
    "defect",
    "Two versions of an automation contradict each other, so it is paused.",
)
.with_values(&[StaticValueSpec::new("automations", ValueType::Names).optional()]);

pub fn automation_conflict(automations: Option<&super::phrases::Names>) -> Cause {
    let cause = super::make(AUTOMATION_CONFLICT);
    match automations {
        Some(names) => cause.with_value("automations", names.value()),
        None => cause,
    }
}
define_cause!(BACKGROUND_WORK_FAILING, background_work_failing, "defect", "A task that runs again and again in the background fails each time. It is tried again by itself and can recover.");
define_cause!(
    BUS_UNREACHABLE,
    bus_unreachable,
    "connection",
    "The message bus of this computer hasn't answered for a minute or more."
);
define_cause!(
    CHAT_STATE_UNREADABLE,
    chat_state_unreadable,
    "connection",
    "The program that runs a Fonso's chat doesn't say whether it is busy, so its messages wait."
);
define_cause!(
    DATA_CHECK_UNFINISHED,
    data_check_unfinished,
    "defect",
    "The check of the database in the background didn't finish."
);
define_cause!(
    FINISHED_WORK_WAITING,
    finished_work_waiting,
    "wait",
    "Several finished tasks wait to be recorded."
);
define_cause!(
    HEALTH_OUTDATED,
    health_outdated,
    "defect",
    "The health report hasn't been renewed for a while, so it may not be true any more."
);
define_cause!(
    INTERNAL_FAULT,
    internal_fault,
    "defect",
    "A part of Agent Coordination failed inside and can't go on safely. A restart clears it."
);
define_cause!(
    MESSAGES_WAITING,
    messages_waiting,
    "wait",
    "Important messages to Fonsos have been waiting for minutes."
);
define_cause!(
    NO_PROGRAM_FOR_MESSAGES,
    no_program_for_messages,
    "connection",
    "Messages to a Fonso waited too long for a program that runs its chat."
);
define_cause!(
    OWN_STORE_DAMAGED,
    own_store_damaged,
    "disk",
    "The database is damaged. Agent Coordination only reads, so nothing gets worse."
);
define_cause!(OWN_STORE_IN_USE, own_store_in_use, "wait", "Another program holds the database, often the version before that is still ending. It tries for up to a minute.");
define_cause!(
    OWN_STORE_UNREADABLE,
    own_store_unreadable,
    "disk",
    "Agent Coordination couldn't read its own database at the last check."
);
define_cause!(
    PERMISSION_ANSWERS_SLOW,
    permission_answers_slow,
    "wait",
    "Answers to permission questions are taken in late or can't be read reliably."
);
define_cause!(
    RECORDS_SKIPPED,
    records_skipped,
    "defect",
    "Some stored messages between the parts were invalid and were left out."
);
define_cause!(
    REQUEST_SLOW,
    request_slow,
    "wait",
    "A request has been waiting for its answer much longer than usual."
);
define_cause!(
    ROOM_MESSAGES_STUCK,
    room_messages_stuck,
    "connection",
    "Posts in rooms haven't reached the Fonsos for five minutes or more. They are kept."
);
define_cause!(
    SERVICE_RECONNECTING,
    service_reconnecting,
    "wait",
    "The CortexKit service was updated, and the connection to it is being made again."
);
define_cause!(SHARED_ROOMS_UNREACHABLE, shared_rooms_unreachable, "connection", "The way to the other computers for shared rooms has been down for five minutes or more. Posts wait here.");
define_cause!(STARTS_FAILED, starts_failed, "defect", "Several starts in a row failed, so it only reads. A newer version is needed; a restart alone doesn't help.");
define_cause!(TASK_FOLDER_UNSAVED, task_folder_unsaved, "disk", "The folder of a finished worker couldn't be saved several times in a row. It stays where it is.");
define_cause!(UPDATES_WAITING, updates_waiting, "wait", "Updates to other parts and computers have been waiting for five minutes or more. They go out by themselves.");

pub const WAKE_FONSOS: StaticCauseDefinition = StaticCauseDefinition::new(
    "wake_fonsos", "other", "All Fonsos sleep after a restore, so that none goes on with old work by itself. The person wakes them.",
).with_values(&[StaticValueSpec::new("count", ValueType::Count)]);

pub fn wake_fonsos(count: u64) -> Cause {
    super::make(WAKE_FONSOS).with_value("count", Value::count(count))
}
define_cause!(
    WAKEUPS_STUCK,
    wakeups_stuck,
    "connection",
    "Automations' wake-ups haven't reached the Fonsos for five minutes or more. They are kept."
);
define_cause!(
    WORK_RECORDS_DIFFER,
    work_records_differ,
    "defect",
    "What Agent Coordination knows about running work and what is stored differ."
);
