use cortexkit_causes::StaticCauseDefinition;

pub const AUTOMATION_BEING_SET_UP: StaticCauseDefinition = StaticCauseDefinition::new(
    "automation_being_set_up",
    "wait",
    "An earlier change of this automation is still being set up.",
);

pub const AUTOMATION_CHANGE_OPEN: StaticCauseDefinition = StaticCauseDefinition::new(
    "automation_change_open",
    "wait",
    "The change was saved, and setting it up hasn't finished yet.",
);

pub const AUTOMATION_NEEDS_OWN_CHANGE: StaticCauseDefinition = StaticCauseDefinition::new(
    "automation_needs_own_change",
    "input",
    "An automation that isn't in the Fonso's list has to be turned on in a change of its own.",
);

pub const AUTOMATION_NOT_INSTALLED: StaticCauseDefinition = StaticCauseDefinition::new(
    "automation_not_installed",
    "not_found",
    "The automation isn't installed on this computer.",
);

pub const AUTOMATION_NOT_POSSIBLE_HERE: StaticCauseDefinition = StaticCauseDefinition::new(
    "automation_not_possible_here",
    "other",
    "The automation's package, or something that it needs, isn't available on this computer.",
);

pub const AUTOMATION_REFUSED: StaticCauseDefinition = StaticCauseDefinition::new(
    "automation_refused",
    "other",
    "The automation couldn't be turned on. The cause of the part that runs it follows.",
);
