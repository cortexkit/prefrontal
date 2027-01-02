use cortexkit_causes::{StaticCauseDefinition, StaticValueSpec};

pub const APP_TOO_OLD_FOR_CHANGE: StaticCauseDefinition = StaticCauseDefinition::new(
    "app_too_old_for_change",
    "update",
    "The app has to show what the change does, and this version can't.",
);

pub const CHAT_MODULE_UNUSABLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "chat_module_unusable",
    "settings",
    "A module that may look into chats can't do its work in this one, so the chat isn't started without it.",
).with_values(&[StaticValueSpec::thing("module", "module")]);

pub const OLDER_MESSAGES_CANNOT_MOVE_NOW: StaticCauseDefinition = StaticCauseDefinition::new(
    "older_messages_cannot_move_now",
    "other",
    "The Fonso's chat can't move to another program right now.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso")]);

pub const OLDER_MESSAGES_DAMAGED: StaticCauseDefinition = StaticCauseDefinition::new(
    "older_messages_damaged",
    "other",
    "Part of the Fonso's older messages is missing or damaged, so its chat can't move to another program. The Fonso goes on working where it is.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso")]);

pub const OLDER_MESSAGES_NEED_SUMMARY: StaticCauseDefinition = StaticCauseDefinition::new(
    "older_messages_need_summary",
    "wait",
    "Part of the Fonso's older messages can't move before the chat's history has been summarized again.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso")]);

pub const OLDER_MESSAGES_NEED_UPDATE: StaticCauseDefinition = StaticCauseDefinition::new(
    "older_messages_need_update",
    "update",
    "The older messages can't come along with the installed versions.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso")]);

pub const OLDER_MESSAGES_NOT_READABLE_THERE: StaticCauseDefinition = StaticCauseDefinition::new(
    "older_messages_not_readable_there",
    "settings",
    "The chosen program can't read the Fonso's older messages.",
)
.with_values(&[
    StaticValueSpec::thing("fonso", "fonso"),
    StaticValueSpec::thing("program", "program"),
]);

pub const OLDER_MESSAGES_NOT_READY: StaticCauseDefinition = StaticCauseDefinition::new(
    "older_messages_not_ready",
    "wait",
    "The older messages weren't ready to come along, so the change didn't start.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso")]);

pub const PROGRAM_ALREADY_USED: StaticCauseDefinition = StaticCauseDefinition::new(
    "program_already_used",
    "input",
    "The Fonso already runs on the chosen program.",
)
.with_values(&[
    StaticValueSpec::thing("fonso", "fonso"),
    StaticValueSpec::thing("program", "program"),
]);

pub const PROGRAM_CANNOT_HOST: StaticCauseDefinition = StaticCauseDefinition::new(
    "program_cannot_host",
    "settings",
    "The chosen program can't run a Fonso's chat.",
)
.with_values(&[StaticValueSpec::thing("program", "program")]);

pub const PROGRAM_CHANGE_GONE: StaticCauseDefinition = StaticCauseDefinition::new(
    "program_change_gone",
    "not_found",
    "This change isn't known any more.",
);

pub const PROGRAM_CHANGE_NEEDS_PART: StaticCauseDefinition = StaticCauseDefinition::new(
    "program_change_needs_part",
    "connection",
    "A part of CortexKit that the change needs isn't running.",
)
.with_values(&[StaticValueSpec::thing("module", "module").optional()]);

pub const PROGRAM_CHANGE_PAST_STOP: StaticCauseDefinition = StaticCauseDefinition::new(
    "program_change_past_stop",
    "other",
    "The change has gone too far to be stopped. It finishes, or goes back by itself.",
);

pub const PROGRAM_CHANGE_RUNNING: StaticCauseDefinition = StaticCauseDefinition::new(
    "program_change_running",
    "wait",
    "A change of the program is already running for this Fonso.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso")]);

pub const PROGRAM_CHANGE_UNCHECKED: StaticCauseDefinition = StaticCauseDefinition::new(
    "program_change_unchecked",
    "wait",
    "It couldn't be checked just now whether the Fonso's memory can follow.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso")]);

pub const PROGRAM_KEEPS_MODEL: StaticCauseDefinition = StaticCauseDefinition::new(
    "program_keeps_model",
    "update",
    "The program that runs the chat can't change the model of a running chat.",
);

pub const SPENDING_NOT_CHECKED: StaticCauseDefinition = StaticCauseDefinition::new(
    "spending_not_checked",
    "connection",
    "CortexKit can't check the person's spending limits right now, so nothing was started.",
);

pub const SPENDING_UNSETTLED: StaticCauseDefinition = StaticCauseDefinition::new(
    "spending_unsettled",
    "connection",
    "What was spent so far isn't added up yet, so CortexKit couldn't check the person's spending limits. Nothing was started, and no limit was reached.",
);

pub const PROGRAM_NOT_READY: StaticCauseDefinition = StaticCauseDefinition::new(
    "program_not_ready",
    "connection",
    "The program that should run the chat isn't running, or can't start one now.",
)
.with_values(&[StaticValueSpec::thing("program", "program")]);
