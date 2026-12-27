use cortexkit_causes::{StaticCauseDefinition, StaticValueSpec, ValueType};

pub const MEETING_NOT_STARTED: StaticCauseDefinition = StaticCauseDefinition::new(
    "meeting_not_started",
    "wait",
    "A meeting begins when enough of the invited are there. Until then nobody can write in it.",
);

pub const ROOM_BEING_CREATED: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_being_created",
    "wait",
    "The room was just created and isn't there yet on every computer.",
);

pub const ROOM_BEING_REPAIRED: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_being_repaired",
    "wait",
    "The room's copy on this computer is being built again.",
);

pub const ROOM_BUSY: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_busy",
    "wait",
    "The room has too many changes to work off at this moment.",
);

pub const ROOM_BY_INVITATION: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_by_invitation",
    "permission",
    "Only members can invite somebody into the room.",
);

pub const ROOM_CANNOT_BE_REPAIRED: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_cannot_be_repaired",
    "defect",
    "It can't be proven which computer has the room's first and true records, so a repair could lose posts.",
);

pub const ROOM_CHANGE_UNSAVED: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_change_unsaved",
    "disk",
    "The room couldn't be read or written. The person can see in the room whether the change is there.",
);

pub const ROOM_CLOSED: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_closed",
    "other",
    "The room was closed. It can be read, and nothing in it can change.",
);

pub const ROOM_DAMAGED: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_damaged",
    "defect",
    "The room's records contradict each other, so nothing is written to it until it's repaired.",
);

pub const ROOM_ENTERED_ALREADY: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_entered_already",
    "other",
    "The person is a member of the room already.",
);

pub const ROOM_FONSO_ALREADY_IN: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_fonso_already_in",
    "other",
    "The Fonso was invited before, or is a member already.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso").optional()]);

pub const ROOM_FONSO_HAS_NO_CHAT: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_fonso_has_no_chat",
    "other",
    "The Fonso has no chat that could take part in a room.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso").optional()]);

pub const ROOM_FONSO_NOT_IN: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_fonso_not_in",
    "other",
    "The Fonso that should be removed isn't a member of the room any more.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso").optional()]);

pub const ROOM_FONSO_PLACE_UNKNOWN: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_fonso_place_unknown",
    "connection",
    "Where the Fonso runs couldn't be read, or its computer doesn't answer.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso").optional()]);

pub const ROOM_GONE: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_gone",
    "not_found",
    "The room isn't on this computer any more.",
);

pub const ROOM_MEMBER_STAYS: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_member_stays",
    "permission",
    "The person, other people and the one who leads the room can't be taken out of it.",
)
.with_values(&[StaticValueSpec::choice("who", &["you", "person", "leader"])]);

pub const ROOM_MEMBERS_ONLY_HERE: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_members_only_here",
    "permission",
    "Members of a meeting can be changed only by somebody who is in it.",
);

pub const ROOM_NOT_DAMAGED: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_not_damaged",
    "other",
    "The room is whole, or was repaired meanwhile.",
);

pub const ROOM_NOT_MEMBER: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_not_member",
    "permission",
    "The person isn't a member of the room, or left it before.",
);

pub const ROOM_ONLY_ON_THIS_COMPUTER: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_only_on_this_computer",
    "settings",
    "An older room that lives on one computer only can't have members from another one.",
)
.with_values(&[StaticValueSpec::thing("fonso", "fonso").optional()]);

pub const ROOM_POST_TOO_LONG: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_post_too_long",
    "input",
    "The post is larger than a room takes.",
);

pub const ROOM_POSTS_TOO_FAST: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_posts_too_fast",
    "limit",
    "Too many posts came in a short time.",
);

pub const ROOM_REPAIR_UNSAVED: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_repair_unsaved",
    "disk",
    "The repair couldn't be written down, and nothing changed.",
);

pub const ROOM_SUMMARY_TOO_LONG: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_summary_too_long",
    "input",
    "The words that sum up a closed room are larger than allowed.",
);

pub const ROOM_TITLE_MISSING: StaticCauseDefinition =
    StaticCauseDefinition::new("room_title_missing", "input", "The room has no title.");

pub const ROOM_TITLE_TOO_LONG: StaticCauseDefinition = StaticCauseDefinition::new(
    "room_title_too_long",
    "input",
    "The title has more characters than allowed.",
)
.with_values(&[StaticValueSpec::new("most", ValueType::Count)]);

pub const ROOMS_NOT_CONNECTED: StaticCauseDefinition = StaticCauseDefinition::new(
    "rooms_not_connected",
    "connection",
    "A room is shared by all computers, and this one has no connection to the place that keeps their order.",
);
