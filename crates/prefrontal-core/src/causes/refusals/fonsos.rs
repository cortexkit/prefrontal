use cortexkit_causes::{StaticCauseDefinition, StaticValueSpec, ValueType};

pub const CHAT_WAS_REPLACED: StaticCauseDefinition = StaticCauseDefinition::new(
    "chat_was_replaced",
    "wait",
    "The Fonso went on in another chat meanwhile, so the change wasn't sent.",
);

pub const FONSO_ARCHIVED: StaticCauseDefinition =
    StaticCauseDefinition::new("fonso_archived", "other", "The Fonso is archived.")
        .with_values(&[StaticValueSpec::thing("fonso", "fonso")]);

pub const FONSO_DATA_MOVING: StaticCauseDefinition = StaticCauseDefinition::new(
    "fonso_data_moving",
    "wait",
    "The Fonso's data is being copied to another computer and can't change for a few seconds.",
);

pub const FONSO_GONE: StaticCauseDefinition = StaticCauseDefinition::new(
    "fonso_gone",
    "not_found",
    "No living Fonso with this id is on this computer.",
);

pub const FONSO_HAS_REPORTS: StaticCauseDefinition = StaticCauseDefinition::new(
    "fonso_has_reports",
    "input",
    "Other Fonsos still report to this one.",
);

pub const FONSO_MOVED_AWAY: StaticCauseDefinition = StaticCauseDefinition::new(
    "fonso_moved_away",
    "other",
    "The Fonso moved to another computer, so this copy of its data takes no changes.",
);

pub const FONSO_MOVING: StaticCauseDefinition = StaticCauseDefinition::new(
    "fonso_moving",
    "wait",
    "The Fonso is moving to another computer.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso")]);

pub const FONSO_ON_OTHER_COMPUTER: StaticCauseDefinition = StaticCauseDefinition::new(
    "fonso_on_other_computer",
    "other",
    "The Fonso lives on another computer, which keeps its settings.",
)
.with_values(&[
    StaticValueSpec::thing("fonso", "fonso"),
    StaticValueSpec::thing("on", "computer").optional(),
]);

pub const FONSO_STILL_STARTING: StaticCauseDefinition = StaticCauseDefinition::new(
    "fonso_still_starting",
    "wait",
    "The Fonso's hire is still being finished.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso")]);

pub const HIRE_CHOICES_OPEN: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_choices_open",
    "input",
    "The card has install choices that aren't made, or don't fit any more.",
);

pub const HIRE_INSTALL_CHANGED: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_install_changed",
    "input",
    "What the persona installs changed after the hire was approved.",
)
.with_values(HIRE_PROPOSER);

pub const HIRE_INSTALL_EXPIRED: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_install_expired",
    "input",
    "The list of what the persona installs couldn't be made in time, or got too old.",
)
.with_values(HIRE_PROPOSER);

pub const HIRE_INSTALL_REFUSED: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_install_refused",
    "other",
    "A part of CortexKit didn't accept something that the persona installs. Its cause follows.",
);

pub const HIRE_PERSONA_CHANGED: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_persona_changed",
    "input",
    "The persona was updated after the hire was proposed, so the card isn't true any more.",
)
.with_values(HIRE_PROPOSER);

const HIRE_PROPOSER: &[StaticValueSpec] = &[StaticValueSpec::thing("by", "fonso").optional()];

pub const HIRE_PERSONA_NOT_ALLOWED: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_persona_not_allowed",
    "permission",
    "A hire can bring only a persona from CortexKit.",
);

pub const HIRE_PLACE_NOT_POSSIBLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_place_not_possible",
    "permission",
    "A Fonso of this kind can't be hired in this project or workspace.",
);

pub const HIRE_PROPOSAL_CLOSED: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_proposal_closed",
    "other",
    "The proposal was answered, withdrawn, or isn't a hire.",
);

pub const HIRE_PUBLISHER_UNCONFIRMED: StaticCauseDefinition = StaticCauseDefinition::new(
    "hire_publisher_unconfirmed",
    "permission",
    "The persona brings skills from a publisher that the person hasn't confirmed.",
);

pub const MODEL_NOT_OFFERED: StaticCauseDefinition = StaticCauseDefinition::new(
    "model_not_offered",
    "not_found",
    "The chosen program doesn't offer this model on this computer.",
)
.with_values(&[StaticValueSpec::thing("model", "model")]);

pub const PURPOSE_MISSING: StaticCauseDefinition =
    StaticCauseDefinition::new("purpose_missing", "input", "The hire has no purpose.");

pub const PURPOSE_TOO_LONG: StaticCauseDefinition = StaticCauseDefinition::new(
    "purpose_too_long",
    "input",
    "The purpose has more characters than allowed.",
)
.with_values(&[StaticValueSpec::new("most", ValueType::Count).optional()]);

pub const REASON_MISSING: StaticCauseDefinition = StaticCauseDefinition::new(
    "reason_missing",
    "input",
    "A note that won't be fixed needs a reason.",
);

pub const REPORTS_TO_NEEDS_UPDATE: StaticCauseDefinition = StaticCauseDefinition::new(
    "reports_to_needs_update",
    "update",
    "Reporting to another Fonso needs a newer version on this computer.",
);

pub const REPORTS_TO_NOT_POSSIBLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "reports_to_not_possible",
    "input",
    "The chosen Fonso can't have others report to it, or belongs to another workspace.",
);

pub const SESSION_CANNOT_GO_ON: StaticCauseDefinition = StaticCauseDefinition::new(
    "session_cannot_go_on",
    "not_found",
    "The files of the session's persona are gone from this computer, so it can't continue.",
);

pub const SESSION_DELETED_LATER: StaticCauseDefinition = StaticCauseDefinition::new(
    "session_deleted_later",
    "wait",
    "The program that runs the chat doesn't answer. The chat is deleted as soon as it does.",
);

pub const SESSION_GONE: StaticCauseDefinition = StaticCauseDefinition::new(
    "session_gone",
    "not_found",
    "The quick session was deleted.",
);

pub const SESSION_STARTS_WITH_TEXT: StaticCauseDefinition = StaticCauseDefinition::new(
    "session_starts_with_text",
    "input",
    "The first message of a quick session has to be text.",
);
