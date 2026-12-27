use super::*;

pub(super) static ROOMS_CREATE: Row = Row {
    shown: Some(Shown::new("Create a room", Group::Rooms, 2)),
    paired: Paired::AppAndPhone(83),
    terminal: Terminal::Served,
    room_params: Some(&[
        "roomId",
        "room_id",
        "mode",
        "joinPolicy",
        "join_policy",
        // Installed phone builds still send this. CreateRoomInput ignores it.
        "member_cap",
        "title",
        "chairDisplayName",
        "chairLastRoute",
        "agendaJson",
        "invitees",
        "minQuorum",
        "startPolicy",
        "startDeadlineMs",
        "entryGraceMs",
        "stageTimeoutMs",
        "adjournDeadlineMs",
        "maxMeetingLifetimeMs",
        "sendId",
        "now",
    ]),
    ..mutate("rooms.create")
};

pub(super) static ROOMS_INVITE: Row = Row {
    shown: Some(Shown::new("Invite an agent to a room", Group::Rooms, 4)),
    paired: Paired::AppAndPhone(85),
    terminal: Terminal::Served,
    room_params: Some(&["roomId", "room_id", "invitee", "sendId", "requestID", "now"]),
    ..mutate("rooms.invite")
};

pub(super) static ROOMS_JOIN: Row = Row {
    shown: Some(Shown::new("Join a room", Group::Rooms, 5)),
    paired: Paired::AppAndPhone(86),
    terminal: Terminal::Served,
    room_params: Some(&["roomId", "room_id", "lastRoute", "sendId", "now"]),
    ..mutate("rooms.join")
};

pub(super) static ROOMS_LEAVE: Row = Row {
    shown: Some(Shown::new("Leave a room", Group::Rooms, 6)),
    paired: Paired::AppAndPhone(87),
    terminal: Terminal::Served,
    room_params: Some(&["roomId", "room_id", "sendId", "now"]),
    ..mutate("rooms.leave")
};

pub(super) static ROOMS_REMOVE: Row = Row {
    shown: Some(Shown::new("Remove a member from a room", Group::Rooms, 12)),
    paired: Paired::AppAndPhone(93),
    terminal: Terminal::Served,
    room_params: Some(&["roomId", "room_id", "member", "sendId", "now"]),
    ..mutate("rooms.remove")
};

pub(super) static ROOMS_POST: Row = Row {
    shown: Some(Shown::new("Post in a room", Group::Rooms, 9)),
    paired: Paired::AppAndPhone(90),
    room_params: Some(&[
        "roomId",
        "room_id",
        "text",
        "replyToSeq",
        "leaseGeneration",
        "urgent",
        "sendId",
        "now",
    ]),
    ..mutate("rooms.post")
};

pub(super) static ROOMS_SIGNAL: Row = Row {
    shown: Some(Shown::new(
        "React or raise your hand in a room",
        Group::Rooms,
        14,
    )),
    paired: Paired::AppAndPhone(95),
    terminal: Terminal::Served,
    room_params: Some(&["roomId", "room_id", "kind", "note", "sendId", "now"]),
    ..mutate("rooms.signal")
};

pub(super) static ROOMS_ADJOURN: Row = Row {
    shown: Some(Shown::new("Close a room", Group::Rooms, 1)),
    paired: Paired::AppAndPhone(82),
    terminal: Terminal::Served,
    room_params: Some(&["roomId", "room_id", "minutes", "sendId", "now"]),
    ..mutate("rooms.adjourn")
};

pub(super) static ROOMS_ACK: Row = Row {
    shown: Some(Shown::new("Confirm room updates arrived", Group::Rooms, 0)),
    paired: Paired::AppAndPhone(81),
    terminal: Terminal::Served,
    room_params: Some(&["roomId", "room_id", "ackSeq", "watermarkSeq", "now"]),
    ..mutate("rooms.ack")
};

pub(super) static ROOMS_MARK_READ: Row = Row {
    shown: Some(Shown::new("Mark a room as read", Group::Rooms, 8)),
    paired: Paired::AppAndPhone(89),
    room_params: Some(&["roomId", "room_id", "throughSeq"]),
    ..mutate("rooms.mark_read")
};

pub(super) static ROOMS_REPAIR: Row = Row {
    shown: Some(Shown::new("Repair a damaged room", Group::Rooms, 13)),
    paired: Paired::AppAndPhone(94),
    room_params: Some(&["roomId", "room_id"]),
    ..mutate("rooms.repair")
};

pub(super) static ROOMS_DISMISS_REJECTED: Row = Row {
    shown: Some(Shown::new(
        "Dismiss a post that wasn't sent",
        Group::Rooms,
        3,
    )),
    paired: Paired::AppAndPhone(84),
    ..mutate("rooms.dismiss_rejected")
};

pub(super) static ROOMS_READ: Row = Row {
    terminal: Terminal::Served,
    room_params: Some(&["roomId", "room_id", "sinceSeq", "limit"]),
    ..query("rooms.read")
};

pub(super) static ROOMS_READ_FOR_USER: Row = Row {
    shown: Some(Shown::new("Read a room", Group::Rooms, 11)),
    paired: Paired::AppAndPhone(92),
    ..query("rooms.read_for_user")
};

pub(super) static ROOMS_LIST: Row = Row {
    terminal: Terminal::Served,
    room_params: Some(&["kind"]),
    ..query("rooms.list")
};

pub(super) static ROOMS_LIST_FOR_USER: Row = Row {
    shown: Some(Shown::new("List your rooms", Group::Rooms, 7)),
    paired: Paired::AppAndPhone(88),
    ..query("rooms.list_for_user")
};

pub(super) static ROOMS_WATCH_FOR_USER: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new("Watch your rooms for changes", Group::Rooms, 15)),
    paired: Paired::AppAndPhone(96),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query("rooms.watch_for_user")
};

pub(super) static ROOMS_POSTS_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new("Watch a room for new posts", Group::Rooms, 10)),
    paired: Paired::AppAndPhone(91),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query("rooms.posts_watch")
};

pub(super) static ROOMS_RSVP: Row = Row {
    published: false,
    room_params: Some(&["roomId", "room_id", "rsvp", "sendId", "now"]),
    ..mutate("rooms.rsvp")
};

pub(super) static ROOMS_ENTER: Row = Row {
    published: false,
    room_params: Some(&["roomId", "room_id", "lastRoute", "sendId", "now"]),
    ..mutate("rooms.enter")
};

pub(super) static ROOMS_POLL_OPEN: Row = Row {
    published: false,
    room_params: Some(&["roomId", "room_id", "question", "options", "pollId", "now"]),
    ..mutate("rooms.poll_open")
};

pub(super) static ROOMS_POLL_VOTE: Row = Row {
    published: false,
    room_params: Some(&["roomId", "room_id", "pollId", "option", "sendId", "now"]),
    ..mutate("rooms.poll_vote")
};

pub(super) static ROOMS_POLL_CLOSE: Row = Row {
    published: false,
    room_params: Some(&["roomId", "room_id", "pollId", "now"]),
    ..mutate("rooms.poll_close")
};

pub(super) static ROOMS_GRANT_STAGE: Row = Row {
    published: false,
    room_params: Some(&[
        "roomId",
        "room_id",
        "target",
        "target_agent",
        "target_agent_id",
        "target_external",
        "target_session_id",
        "target_harness",
        "workspace_id",
        "workspaceId",
        "sendId",
        "expectedLeaseGeneration",
        "ackSeq",
        "watermarkSeq",
        "now",
    ]),
    ..mutate("rooms.grant_stage")
};

pub(super) static ROOMS_RELEASE_STAGE: Row = Row {
    published: false,
    room_params: Some(&["roomId", "room_id", "reason", "expectedGeneration", "now"]),
    ..mutate("rooms.release_stage")
};

pub(super) static ROOMS_AGENDA_ADVANCE: Row = Row {
    published: false,
    room_params: Some(&["roomId", "room_id", "item", "sendId", "now"]),
    ..mutate("rooms.agenda_advance")
};

pub(super) static ROOMS_TOOL: Row = Row {
    published: false,
    ..mutate("rooms.tool")
};

pub(super) static ROOMS_WAIT_STEP: Row = Row {
    published: false,
    ..query("rooms.wait_step")
};
