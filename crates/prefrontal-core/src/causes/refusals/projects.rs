use cortexkit_causes::{StaticCauseDefinition, StaticValueSpec, ValueType};

pub const FOLDER_NOT_APPROVED: StaticCauseDefinition = StaticCauseDefinition::new(
    "folder_not_approved",
    "permission",
    "The folder isn't approved for the project.",
)
.with_values(&[StaticValueSpec::new("folder", ValueType::Name).optional()]);

pub const FOLDER_NOT_FOUND: StaticCauseDefinition = StaticCauseDefinition::new(
    "folder_not_found",
    "not_found",
    "The folder doesn't exist, or it isn't a folder.",
)
.with_values(&[StaticValueSpec::new("folder", ValueType::Name).optional()]);

pub const FOLDER_NOT_READABLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "folder_not_readable",
    "permission",
    "The folder can't be opened, often because the system asks whether CortexKit may.",
)
.with_values(&[StaticValueSpec::new("folder", ValueType::Name).optional()]);

pub const FOLDER_TOO_BROAD: StaticCauseDefinition = StaticCauseDefinition::new(
    "folder_too_broad",
    "input",
    "The whole disk or the whole home folder was chosen.",
);

pub const PROJECT_FOLDER_NOT_HERE: StaticCauseDefinition = StaticCauseDefinition::new(
    "project_folder_not_here",
    "not_found",
    "None of the project's folders is on this computer, or the chosen one isn't.",
)
.with_values(&[StaticValueSpec::new("folder", ValueType::Name).optional()]);

pub const PROJECT_GETS_FONSO: StaticCauseDefinition = StaticCauseDefinition::new(
    "project_gets_fonso",
    "wait",
    "Another import is setting up the main Fonso of one of the projects.",
);

pub const PROJECT_FOLDER_CHANGING: StaticCauseDefinition = StaticCauseDefinition::new(
    "project_folder_changing",
    "wait",
    "The project's folder is being moved right now, so nothing new starts in it for a moment.",
);

/// The English words of [`PROJECT_FOLDER_CHANGING`] for whoever asked.
pub const PROJECT_FOLDER_CHANGING_TEXT: &str = "This project's folder is being moved right now, so nothing new starts in it. Try again in a minute.";

pub const PROJECT_HAS_FONSO: StaticCauseDefinition = StaticCauseDefinition::new(
    "project_has_fonso",
    "input",
    "The project already has its first Fonso.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso").optional()]);

pub const PROJECT_HAS_UNFINISHED_HIRE: StaticCauseDefinition = StaticCauseDefinition::new(
    "project_has_unfinished_hire",
    "input",
    "The project has a Fonso whose hire didn't finish.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso")]);

pub const PROJECT_UNKNOWN_HERE: StaticCauseDefinition = StaticCauseDefinition::new(
    "project_unknown_here",
    "not_found",
    "The project isn't known on this computer. If it was just made, it can take a moment.",
);

pub const PROJECT_WITHOUT_FOLDER: StaticCauseDefinition = StaticCauseDefinition::new(
    "project_without_folder",
    "settings",
    "The project or workspace has no folder.",
);

pub const PROJECT_WITHOUT_FONSO: StaticCauseDefinition = StaticCauseDefinition::new(
    "project_without_fonso",
    "input",
    "The hire is to report to the project's first Fonso, and there is none.",
);
