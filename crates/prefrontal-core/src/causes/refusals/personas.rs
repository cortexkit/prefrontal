use cortexkit_causes::{StaticCauseDefinition, StaticValueSpec, ValueType};

pub const APP_MIXES_UP_SKILLS: StaticCauseDefinition = StaticCauseDefinition::new(
    "app_mixes_up_skills",
    "update",
    "An older app can't tell two skills with the same name apart.",
);

pub const ITEM_NOT_AVAILABLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "item_not_available",
    "not_found",
    "No part of CortexKit on this computer offers what was chosen.",
);

pub const NEEDED_BY_PERSONA: StaticCauseDefinition = StaticCauseDefinition::new(
    "needed_by_persona",
    "settings",
    "The persona needs this item, so it can't be switched off or changed.",
);

pub const PERSONA_BASE_NOT_POSSIBLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_base_not_possible",
    "input",
    "A persona of one's own can't build on the chosen one.",
);

pub const PERSONA_EDITED_MEANWHILE: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_edited_meanwhile",
    "input",
    "The persona was changed since the editor was opened.",
);

pub const PERSONA_IN_MOVE: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_in_move",
    "wait",
    "Fonsos with this persona are moving to another computer.",
)
.with_values(&[StaticValueSpec::new("fonsos", ValueType::Names).optional()]);

pub const PERSONA_IN_USE: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_in_use",
    "settings",
    "Fonsos or quick sessions still use the persona.",
)
.with_values(&[StaticValueSpec::new("fonsos", ValueType::Names).optional()]);

pub const PERSONA_NAME_TAKEN: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_name_taken",
    "input",
    "The person already has a persona with this name.",
)
.with_values(&[StaticValueSpec::new("name", ValueType::Name).optional()]);

pub const PERSONA_NEEDED_FOR_SESSIONS: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_needed_for_sessions",
    "settings",
    "Quick sessions start with this persona, and the changed version can't be used for them.",
);

pub const PERSONA_NOT_INSTALLED: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_not_installed",
    "not_found",
    "The persona isn't installed on this computer.",
);

pub const PERSONA_NOT_TAKEN_YET: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_not_taken_yet",
    "wait",
    "The persona is saved, and the running chat hasn't taken it yet.",
);

pub const PERSONA_ONLY_FOR_FONSOS: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_only_for_fonsos",
    "settings",
    "The persona is made for Fonsos, or uses settings that a quick session doesn't have.",
);

pub const PERSONA_OPTION_FIXED: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_option_fixed",
    "settings",
    "How a Fonso writes to the person can't be changed in a persona of one's own.",
);

pub const PERSONA_OPTION_TAKEN: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_option_taken",
    "input",
    "The persona that this one builds on has an option with the same name.",
);

pub const PERSONA_PART_MISSING: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_part_missing",
    "not_found",
    "Something that the persona needs, a package or a tool, isn't available on this computer.",
)
.with_values(&[StaticValueSpec::new("part", ValueType::Name).optional()]);

pub const PERSONA_TEXT_HAS_ERRORS: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_text_has_errors",
    "input",
    "The persona's instructions use something that doesn't exist, or a bracket is missing. A list of the places comes with the refusal.",
);

pub const PERSONA_TOO_MANY_LAYERS: StaticCauseDefinition = StaticCauseDefinition::new(
    "persona_too_many_layers",
    "limit",
    "The persona builds on one that builds on another, too many times.",
);

pub const PLUGINS_UNREAD: StaticCauseDefinition = StaticCauseDefinition::new(
    "plugins_unread",
    "connection",
    "The part that keeps the plugins didn't answer.",
);

pub const RELEASE_DETAILS_WRONG: StaticCauseDefinition = StaticCauseDefinition::new(
    "release_details_wrong",
    "input",
    "A field of the release has a value that can't be used.",
);

pub const RELEASE_HAS_LOCAL_SKILLS: StaticCauseDefinition = StaticCauseDefinition::new(
    "release_has_local_skills",
    "input",
    "The persona uses skill folders that only this computer has.",
);

pub const RELEASE_NEEDS_CATALOG_BASE: StaticCauseDefinition = StaticCauseDefinition::new(
    "release_needs_catalog_base",
    "input",
    "The persona builds on one that isn't in the Catalog, so others couldn't install it.",
);

pub const RELEASE_NOT_WRITTEN: StaticCauseDefinition = StaticCauseDefinition::new(
    "release_not_written",
    "disk",
    "The folder of the release couldn't be written.",
);

pub const RELEASE_RUNNING: StaticCauseDefinition = StaticCauseDefinition::new(
    "release_running",
    "wait",
    "The same release is already being prepared.",
);

pub const RELEASE_VERSION_TAKEN: StaticCauseDefinition = StaticCauseDefinition::new(
    "release_version_taken",
    "input",
    "This version of the persona was released before.",
);

pub const RELEASE_WITHOUT_CHANGES: StaticCauseDefinition = StaticCauseDefinition::new(
    "release_without_changes",
    "input",
    "The persona is the same as in its last release.",
);

pub const SKILL_UNREADABLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "skill_unreadable",
    "connection",
    "The place that the skill comes from can't be read right now.",
);

pub const TOO_MANY_SKILLS_AT_HAND: StaticCauseDefinition = StaticCauseDefinition::new(
    "too_many_skills_at_hand",
    "limit",
    "A Fonso can have only so many skills in view all the time.",
)
.with_values(&[StaticValueSpec::new("most", ValueType::Count)]);

pub const TOOLS_WITH_SAME_NAME: StaticCauseDefinition = StaticCauseDefinition::new(
    "tools_with_same_name",
    "settings",
    "Two parts of CortexKit offer a tool with the same name, so only one of them can be on.",
)
.with_values(&[StaticValueSpec::new("tool", ValueType::Name).optional()]);
