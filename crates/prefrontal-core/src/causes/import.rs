define_cause!(
    IMPORT_CHAT_TOO_NEW,
    import_chat_too_new,
    "update",
    "The chat was written by a version of its program that can't be read yet. Nothing was created."
);
define_cause!(IMPORT_CHAT_UNREADABLE, import_chat_unreadable, "other", "The chat couldn't be turned into one that CortexKit reads. The converter's own cause follows if it gave one. Nothing was created.");
define_cause!(
    IMPORT_COPY_CHANGED,
    import_copy_changed,
    "input",
    "The chat isn't the same any more as the copy that was checked. Trying again doesn't help."
);
define_cause!(IMPORT_MAIN_FONSO_GONE, import_main_fonso_gone, "not_found", "The chat should have joined as a hire under a Fonso that was retired meanwhile. Nothing was created.");
pub const MODEL_NOT_USABLE_TEXT: &str = "The chat's program can't use the chat's model here.";

pub const IMPORT_MODEL_NOT_USABLE: StaticCauseDefinition =
    StaticCauseDefinition::new("import_model_not_usable", "limit", MODEL_NOT_USABLE_TEXT)
        .with_values(&[StaticValueSpec::thing("model", "model").optional()]);

pub fn import_model_not_usable(model: Option<&str>) -> Cause {
    let cause = super::make(IMPORT_MODEL_NOT_USABLE);
    match model.filter(|model| !model.is_empty()) {
        Some(model) => cause.with_value("model", Value::thing(model)),
        None => cause,
    }
}

define_cause!(
    IMPORT_NOT_ENOUGH_SPACE,
    import_not_enough_space,
    "disk",
    "There isn't enough free space on the disk to convert the chat. Nothing was created."
);
define_cause!(
    IMPORT_OLD_FOLDER,
    import_old_folder,
    "update",
    "The program in which the chat runs still looks for the chat's old folder."
);
define_cause!(
    IMPORT_PERSONA_MISSING,
    import_persona_missing,
    "not_found",
    "The Fonso exists, but its persona isn't installed on this computer."
);
define_cause!(
    IMPORT_PERSONA_NEEDS_CHOICES,
    import_persona_needs_choices,
    "input",
    "The persona asks for choices that an import can't show. Nothing was created yet."
);
define_cause!(IMPORT_PERSONA_NOT_INSTALLED, import_persona_not_installed, "connection", "The persona for the imported chat couldn't be downloaded or installed. Nothing was created yet.");
define_cause!(
    IMPORT_PERSONA_REFUSED,
    import_persona_refused,
    "update",
    "A part of CortexKit refused to install the persona. Nothing was created yet."
);
pub const IMPORT_PROGRAM_MISSING: StaticCauseDefinition = StaticCauseDefinition::new(
    "import_program_missing",
    "not_found",
    "The program that the chat comes from isn't installed here, and it's needed to read the chat. Nothing was created.",
).with_values(&[StaticValueSpec::thing("program", "program").optional()]);

pub fn import_program_missing(program: Option<&str>) -> Cause {
    let cause = super::make(IMPORT_PROGRAM_MISSING);
    match program.filter(|program| !program.is_empty()) {
        Some(program) => cause.with_value("program", Value::thing(program)),
        None => cause,
    }
}
define_cause!(IMPORT_PUBLISHER_UNCONFIRMED, import_publisher_unconfirmed, "permission", "The persona brings skills of a publisher that the person hasn't confirmed. Nothing was created yet.");
define_cause!(
    IMPORT_STOPPED,
    import_stopped,
    "other",
    "The import of the chat stopped, and nothing more exact is known."
);
define_cause!(
    IMPORT_STOPPED_EARLY,
    import_stopped_early,
    "other",
    "The import stopped before a Fonso was created, and nothing more exact is known."
);
define_cause!(
    IMPORT_STOPPED_FOR_GOOD,
    import_stopped_for_good,
    "other",
    "The import stopped after the Fonso was created and can't go on."
);
define_cause!(IMPORT_SUMMARIES_STOPPED, import_summaries_stopped, "wait", "The copy of the chat's summaries stopped. Trying again goes on from there with the same Fonso.");
define_cause!(IMPORT_UNDO_HISTORY_STOPPED, import_undo_history_stopped, "wait", "The copy of the chat's undo history stopped. Trying again goes on from there with the same Fonso.");
define_cause!(
    IMPORT_WAITS_FOR_MAIN_FONSO,
    import_waits_for_main_fonso,
    "wait",
    "The chat waits for the project's main Fonso, whose own import stopped."
);
define_cause!(IMPORT_PROJECT_MEMORIES_STOPPED, import_project_memories_stopped, "other", "The project's memories and notes couldn't be brought over. There is no chat in this row. The cause of the part that keeps them follows if it gave one.");
use cortexkit_causes::{Cause, StaticCauseDefinition, StaticValueSpec, Value};
