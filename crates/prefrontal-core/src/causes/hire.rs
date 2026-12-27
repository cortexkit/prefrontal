use cortexkit_causes::{Cause, StaticCauseDefinition, StaticValueSpec, Value};

pub const HIRE_CHAT_NOT_STARTED: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_chat_not_started",
    "other",
    "The new Fonso's chat couldn't be started, and nothing more exact is known.",
)
.with_values(&[
    StaticValueSpec::thing("module", "module").optional(),
    StaticValueSpec::choice("again", &["by_itself", "no"]),
]);

pub fn hire_chat_not_started(module: Option<&str>, retrying: bool) -> Cause {
    let cause = super::make(HIRE_CHAT_NOT_STARTED);
    let cause = if let Some(module) = module {
        cause.with_value("module", Value::thing(module))
    } else {
        cause
    };
    cause.with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    )
}

pub const HIRE_FIRST_MESSAGE_UNSENT: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_first_message_unsent",
    "wait",
    "The new Fonso's chat is there, but its first message couldn't be sent. It's tried again.",
)
.with_values(&[
    StaticValueSpec::thing("module", "module").optional(),
    StaticValueSpec::choice("again", &["by_itself", "no"]),
]);

pub fn hire_first_message_unsent(module: Option<&str>, retrying: bool) -> Cause {
    let cause = super::make(HIRE_FIRST_MESSAGE_UNSENT);
    let cause = if let Some(module) = module {
        cause.with_value("module", Value::thing(module))
    } else {
        cause
    };
    cause.with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    )
}

pub const HIRE_FOLDER_LEFT_PROJECT: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_folder_left_project",
    "settings",
    "The folder in which the Fonso should start was taken out of its project.",
)
.with_values(&[StaticValueSpec::choice("again", &["by_itself", "no"])]);

pub fn hire_folder_left_project(retrying: bool) -> Cause {
    let cause = super::make(HIRE_FOLDER_LEFT_PROJECT);
    cause.with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    )
}

pub const HIRE_FOLDER_MISSING: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_folder_missing",
    "not_found",
    "The folder in which the Fonso should start doesn't exist any more.",
)
.with_values(&[StaticValueSpec::choice("again", &["by_itself", "no"])]);

pub fn hire_folder_missing(retrying: bool) -> Cause {
    let cause = super::make(HIRE_FOLDER_MISSING);
    cause.with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    )
}

pub const HIRE_FOLDER_NOT_APPROVED: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_folder_not_approved",
    "permission",
    "The folder in which the Fonso should start isn't approved for its project.",
)
.with_values(&[StaticValueSpec::choice("again", &["by_itself", "no"])]);

pub fn hire_folder_not_approved(retrying: bool) -> Cause {
    let cause = super::make(HIRE_FOLDER_NOT_APPROVED);
    cause.with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    )
}

pub const HIRE_MODEL_NOT_OFFERED: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_model_not_offered",
    "not_found",
    "The model that the Fonso was hired with isn't offered on this computer any more.",
)
.with_values(&[StaticValueSpec::choice("again", &["by_itself", "no"])]);

pub fn hire_model_not_offered(retrying: bool) -> Cause {
    let cause = super::make(HIRE_MODEL_NOT_OFFERED);
    cause.with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    )
}

pub const HIRE_OWN_FOLDER_UNAVAILABLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_own_folder_unavailable",
    "disk",
    "The private folder of a Fonso without a project folder can't be opened.",
)
.with_values(&[StaticValueSpec::choice("again", &["by_itself", "no"])]);

pub fn hire_own_folder_unavailable(retrying: bool) -> Cause {
    let cause = super::make(HIRE_OWN_FOLDER_UNAVAILABLE);
    cause.with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    )
}

pub const HIRE_PERSONA_NOT_READY: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_persona_not_ready",
    "wait",
    "The persona is still being installed or read.",
)
.with_values(&[StaticValueSpec::choice("again", &["by_itself", "no"])]);

pub fn hire_persona_not_ready(retrying: bool) -> Cause {
    let cause = super::make(HIRE_PERSONA_NOT_READY);
    cause.with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    )
}

pub const HIRE_PROGRAM_BUSY: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_program_busy",
    "wait",
    "The program in which the Fonso's chat runs is busy.",
)
.with_values(PROGRAM_VALUES);

pub fn hire_program_busy(retrying: bool, program: Option<&str>) -> Cause {
    with_program(HIRE_PROGRAM_BUSY, retrying, program)
}

pub const HIRE_PROGRAM_TOO_OLD: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_program_too_old",
    "update",
    "The program in which the Fonso's chat should run can't start new chats.",
)
.with_values(PROGRAM_VALUES);

pub fn hire_program_too_old(retrying: bool, program: Option<&str>) -> Cause {
    with_program(HIRE_PROGRAM_TOO_OLD, retrying, program)
}

pub const HIRE_PROGRAM_UNREACHABLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_program_unreachable",
    "connection",
    "The program in which the Fonso's chat runs doesn't answer.",
)
.with_values(PROGRAM_VALUES);

pub fn hire_program_unreachable(retrying: bool, program: Option<&str>) -> Cause {
    with_program(HIRE_PROGRAM_UNREACHABLE, retrying, program)
}

const PROGRAM_VALUES: &[StaticValueSpec] = &[
    StaticValueSpec::choice("again", &["by_itself", "no"]),
    StaticValueSpec::thing("program", "program").optional(),
];

fn with_program(definition: StaticCauseDefinition, retrying: bool, program: Option<&str>) -> Cause {
    let cause = super::make(definition).with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    );
    match program.filter(|program| !program.is_empty()) {
        Some(program) => cause.with_value("program", Value::thing(program)),
        None => cause,
    }
}

pub const HIRE_WORKSPACE_FOLDER_ELSEWHERE: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_workspace_folder_elsewhere",
    "not_found",
    "The workspace's folder isn't on this computer.",
)
.with_values(&[StaticValueSpec::choice("again", &["by_itself", "no"])]);

pub fn hire_workspace_folder_elsewhere(retrying: bool) -> Cause {
    let cause = super::make(HIRE_WORKSPACE_FOLDER_ELSEWHERE);
    cause.with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    )
}

pub const HIRE_WORKSPACE_FOLDER_NOT_APPROVED: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_workspace_folder_not_approved",
    "permission",
    "The workspace's folder isn't approved yet.",
)
.with_values(&[StaticValueSpec::choice("again", &["by_itself", "no"])]);

pub fn hire_workspace_folder_not_approved(retrying: bool) -> Cause {
    let cause = super::make(HIRE_WORKSPACE_FOLDER_NOT_APPROVED);
    cause.with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    )
}

pub const HIRE_WORKSPACE_WITHOUT_FOLDER: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_workspace_without_folder",
    "settings",
    "The Fonso leads a workspace that has no folder yet.",
)
.with_values(&[StaticValueSpec::choice("again", &["by_itself", "no"])]);

pub fn hire_workspace_without_folder(retrying: bool) -> Cause {
    let cause = super::make(HIRE_WORKSPACE_WITHOUT_FOLDER);
    cause.with_value(
        "again",
        Value::choice(if retrying { "by_itself" } else { "no" }),
    )
}
