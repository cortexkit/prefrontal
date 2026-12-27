use cortexkit_causes::StaticCauseDefinition;

pub const APP_REPEATED_WRONGLY: StaticCauseDefinition = StaticCauseDefinition::new(
    "app_repeated_wrongly",
    "defect",
    "The app sent a request again with other content. Nothing was changed.",
);

pub const CHANGE_NOT_CONFIRMED: StaticCauseDefinition = StaticCauseDefinition::new(
    "change_not_confirmed",
    "other",
    "The person said no when the computer asked for a confirmation.",
);

pub const CHANGE_NOT_MADE: StaticCauseDefinition = StaticCauseDefinition::new(
    "change_not_made",
    "connection",
    "A part of CortexKit couldn't be reached, so nothing was changed.",
);

pub const CHANGE_UNKNOWN: StaticCauseDefinition = StaticCauseDefinition::new(
    "change_unknown",
    "connection",
    "No answer came, so nobody knows yet whether the change was made.",
);

pub const COMPUTER_STARTS_NOTHING: StaticCauseDefinition = StaticCauseDefinition::new(
    "computer_starts_nothing",
    "other",
    "Another computer took this one's place, so no Fonso, worker or import starts here.",
);

pub const CONFIRMATION_NOT_READY: StaticCauseDefinition = StaticCauseDefinition::new(
    "confirmation_not_ready",
    "wait",
    "The computer can't show the question for a confirmation yet.",
);

pub const DELIVERY_NOT_POSSIBLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "delivery_not_possible",
    "input",
    "A tool or skill can't be given to the Fonso in the chosen way.",
);

pub const FILE_CHANGED_MEANWHILE: StaticCauseDefinition = StaticCauseDefinition::new(
    "file_changed_meanwhile",
    "input",
    "The file changed while it was being read.",
);

pub const FILE_NOT_PICTURE: StaticCauseDefinition = StaticCauseDefinition::new(
    "file_not_picture",
    "input",
    "Only pictures can go with an answer.",
);

pub const FIRST_MESSAGE_UNKNOWN: StaticCauseDefinition = StaticCauseDefinition::new(
    "first_message_unknown",
    "connection",
    "No answer came, so nobody knows yet whether the first message arrived.",
);

pub const ONLY_FROM_YOUR_APPS: StaticCauseDefinition = StaticCauseDefinition::new(
    "only_from_your_apps",
    "permission",
    "Only the person can do this, from a signed-in app of theirs.",
);

pub const OTHER_COMPUTERS_TOO_OLD: StaticCauseDefinition = StaticCauseDefinition::new(
    "other_computers_too_old",
    "update",
    "Another computer of the person has a version that can't do this yet.",
);

pub const PROJECTS_UNREADABLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "projects_unreadable",
    "connection",
    "The list of projects couldn't be read, so nothing was started.",
);

pub const RECORDS_NOT_READABLE_NOW: StaticCauseDefinition = StaticCauseDefinition::new(
    "records_not_readable_now",
    "disk",
    "Agent Coordination couldn't read or write its database for a moment.",
);

pub const REPORTS_IN_A_CIRCLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "reports_in_a_circle",
    "input",
    "The chosen Fonso already reports to this one, directly or through others.",
);

pub const SETTINGS_CHANGED_MEANWHILE: StaticCauseDefinition = StaticCauseDefinition::new(
    "settings_changed_meanwhile",
    "input",
    "The settings changed since the page was opened, on another device or by an update.",
);

pub const TIME_ALREADY_OVER: StaticCauseDefinition = StaticCauseDefinition::new(
    "time_already_over",
    "input",
    "The chosen end is in the past.",
);
