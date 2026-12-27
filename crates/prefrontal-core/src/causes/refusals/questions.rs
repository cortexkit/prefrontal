use cortexkit_causes::{StaticCauseDefinition, StaticValueSpec, ValueType};

pub const ANSWER_EMPTY: StaticCauseDefinition =
    StaticCauseDefinition::new("answer_empty", "input", "The answer had no text.");

pub const ANSWER_WITHOUT_PICTURES: StaticCauseDefinition = StaticCauseDefinition::new(
    "answer_without_pictures",
    "input",
    "The answer to a permission question can't carry pictures.",
);

pub const ASKER_GONE: StaticCauseDefinition = StaticCauseDefinition::new(
    "asker_gone",
    "other",
    "The work that asked has ended, so an answer can't reach it any more.",
);

pub const FORM_INCOMPLETE: StaticCauseDefinition = StaticCauseDefinition::new(
    "form_incomplete",
    "input",
    "Some answers of a form are missing or don't fit their question.",
);

pub const PLAN_BEING_REVIEWED: StaticCauseDefinition = StaticCauseDefinition::new(
    "plan_being_reviewed",
    "wait",
    "The plan that the question belongs to is being reviewed again, so the question will change.",
);

pub const QUESTION_ANSWERED: StaticCauseDefinition = StaticCauseDefinition::new(
    "question_answered",
    "other",
    "The question has an answer already, for example from another device. It isn't replaced.",
)
.with_values(&[StaticValueSpec::new("answer", ValueType::Quote).optional()]);

pub const QUESTION_CHANGED: StaticCauseDefinition = StaticCauseDefinition::new(
    "question_changed",
    "input",
    "The question or its choices changed while the person was answering.",
);

pub const QUESTION_CLOSED: StaticCauseDefinition = StaticCauseDefinition::new(
    "question_closed",
    "other",
    "The question was closed meanwhile.",
);

pub const QUESTION_GONE: StaticCauseDefinition = StaticCauseDefinition::new(
    "question_gone",
    "not_found",
    "The question isn't on this computer any more.",
);

pub const QUESTION_NOT_SAVED: StaticCauseDefinition = StaticCauseDefinition::new(
    "question_not_saved",
    "defect",
    "What the person did with the question couldn't be saved.",
);

pub const QUESTION_NOT_YOURS: StaticCauseDefinition = StaticCauseDefinition::new(
    "question_not_yours",
    "permission",
    "The question isn't addressed to the person.",
);

pub const QUESTION_WAITS_FOR_FONSO: StaticCauseDefinition = StaticCauseDefinition::new(
    "question_waits_for_fonso",
    "permission",
    "A worker's or hire's question was sent to a Fonso first. Only that one can answer it, or pass it on to the person.",
).with_values(&[StaticValueSpec::thing("fonso", "fonso").optional()]);

pub const REVIEW_GONE: StaticCauseDefinition = StaticCauseDefinition::new(
    "review_gone",
    "not_found",
    "The review or the note isn't there any more.",
);

pub const REVIEW_NOTE_TOO_LONG: StaticCauseDefinition = StaticCauseDefinition::new(
    "review_note_too_long",
    "input",
    "The note is longer than what can be saved.",
);
