use cortexkit_causes::{StaticCauseDefinition, StaticValueSpec, ValueType};

pub const CHAT_ALREADY_HERE: StaticCauseDefinition = StaticCauseDefinition::new(
    "chat_already_here",
    "other",
    "One of the chosen chats was imported before.",
);

pub const FILE_TOO_LARGE: StaticCauseDefinition = StaticCauseDefinition::new(
    "file_too_large",
    "limit",
    "The file is larger than what can be sent.",
)
.with_values(&[StaticValueSpec::new("most", ValueType::Size)]);

pub const IMPORT_CANNOT_REPEAT: StaticCauseDefinition = StaticCauseDefinition::new(
    "import_cannot_repeat",
    "other",
    "The import stopped for a reason that trying again doesn't cure.",
);

pub const IMPORT_GONE: StaticCauseDefinition = StaticCauseDefinition::new(
    "import_gone",
    "not_found",
    "The import, or the chat in it, isn't there any more.",
);

pub const IMPORT_NOT_STOPPED: StaticCauseDefinition = StaticCauseDefinition::new(
    "import_not_stopped",
    "other",
    "The chat's import hasn't stopped, so there's nothing to try again.",
);

pub const IMPORT_RUNNING: StaticCauseDefinition =
    StaticCauseDefinition::new("import_running", "wait", "Another import is still running.");

pub const TOO_MANY_CHATS: StaticCauseDefinition = StaticCauseDefinition::new(
    "too_many_chats",
    "limit",
    "One import takes only so many chats.",
)
.with_values(&[StaticValueSpec::new("most", ValueType::Count)]);

pub const UPLOAD_DAMAGED: StaticCauseDefinition = StaticCauseDefinition::new(
    "upload_damaged",
    "connection",
    "The file didn't arrive whole.",
);

pub const UPLOAD_GONE: StaticCauseDefinition = StaticCauseDefinition::new(
    "upload_gone",
    "not_found",
    "The upload was cleared away or never arrived whole.",
);
