use super::{content, forms, nonnegative, p, Line, OwnNotice, UserNoticeContent};
use crate::user_notice::{get_by_key_conn, insert_conn, NewUserNotice};
use rusqlite::Connection;

#[derive(Clone, Copy)]
pub(crate) enum RoomRepairWhy {
    Incomplete,
    Gap,
    Unreadable,
    NotReceived,
}

impl RoomRepairWhy {
    fn line(self) -> Line {
        let (why, english) = match self {
            Self::Incomplete => (
                "incomplete",
                "The other computers no longer have all the messages that are needed for it.",
            ),
            Self::Gap => (
                "gap",
                "The shared history has a gap, or two computers have different versions of the same room.",
            ),
            Self::Unreadable => (
                "unreadable",
                "A message in the shared history couldn’t be opened or saved.",
            ),
            Self::NotReceived => (
                "not_received",
                "The shared history arrived incomplete or unreadable.",
            ),
        };
        Line::new(english, p::room_why(why))
    }
}

pub(crate) enum RoomRepairNotice {
    OnlyHere,
    Removed(RoomRepairWhy),
    StillDamaged {
        why: RoomRepairWhy,
        carried: bool,
    },
    PartlyRebuilt {
        why: RoomRepairWhy,
        carried: bool,
        back: i64,
        before: Option<i64>,
    },
    Rebuilt,
}

impl RoomRepairNotice {
    pub(crate) fn for_room(self, room: &str) -> impl OwnNotice {
        (self, p::clean(room, 400))
    }
}

impl OwnNotice for (RoomRepairNotice, String) {
    fn content(&self) -> UserNoticeContent {
        use RoomRepairNotice::*;

        let (repair, room) = self;
        let (title, body) = match *repair {
            OnlyHere => (
                Line::new(format!("Room “{room}” lives only on this computer now, with all its history."), p::room_only_here(room)),
                Line::new("Your other computers don’t get its new posts any more.", p::room_only_here_more()),
            ),
            Removed(why) => (
                Line::new(format!("This computer’s copy of room “{room}” was removed, because it couldn’t be rebuilt."), p::room_copy_removed(room)),
                why.line(),
            ),
            StillDamaged { why, carried } => (
                Line::new(format!("This computer’s copy of room “{room}” is still damaged."), p::room_still_damaged(room)),
                failed_repair(carried, why, Line::new("Its messages here are unchanged.", p::room_still_damaged_more())),
            ),
            PartlyRebuilt { why, carried, back, before } => {
                let back = nonnegative(back);
                let before = before.map(nonnegative);
                let restored = match before {
                    Some(before) => format!("Posts back here: {} of {}.", forms::count(back), forms::count(before)),
                    None => format!("Posts back here: {}.", forms::count(back)),
                };
                (
                    Line::new(format!("This computer’s copy of room “{room}” was only partly rebuilt."), p::room_partly_rebuilt(room)),
                    failed_repair(carried, why, Line::new(format!("{restored} The others can’t be read on this computer any more."), p::room_partly_rebuilt_more(back, before))),
                )
            }
            Rebuilt => (
                Line::new(format!("This computer’s copy of room “{room}” was rebuilt."), p::room_rebuilt(room)),
                Line::new("It has all the posts that your computers share.", p::room_rebuilt_more()),
            ),
        };
        content("attention", title, Some(body))
    }
}

fn failed_repair(carried: bool, why: RoomRepairWhy, more: Line) -> Line {
    let mut lines = Vec::new();
    if carried {
        lines.push(Line::new(
            "The posts that only this computer had are with your other computers now.",
            p::room_posts_carried(),
        ));
    }
    lines.extend([why.line(), more]);
    Line::sentences(lines)
}

pub(crate) enum RoomIncidentNotice {
    Identity,
    NotAllowed,
    Stuck,
    HoldsPosts(String),
    Damaged(String),
    GetsNothing(String),
}

impl OwnNotice for RoomIncidentNotice {
    fn content(&self) -> UserNoticeContent {
        use RoomIncidentNotice::*;

        let (title, body) = match self {
            Identity => (
                Line::new(
                    "Rooms that your computers share are paused on this computer.",
                    p::rooms_paused_identity(),
                ),
                Some(Line::new(
                    "This computer’s identity isn’t the one that the rooms know.",
                    p::rooms_paused_identity_more(),
                )),
            ),
            NotAllowed => (
                Line::new(
                    "This computer isn’t allowed into the rooms that your computers share.",
                    p::rooms_not_allowed(),
                ),
                Some(Line::new(
                    "Its shared rooms get no messages from the others.",
                    p::rooms_not_allowed_more(),
                )),
            ),
            Stuck => (
                Line::new(
                    "Messages in shared rooms don’t leave this computer.",
                    p::rooms_stuck(),
                ),
                Some(Line::new(
                    "The next one to send was written by another computer.",
                    p::rooms_stuck_more(),
                )),
            ),
            HoldsPosts(room) => {
                let room = p::clean(room, 400);
                (
                    Line::new(format!("Room “{room}” holds messages back."), p::room_holds_posts(&room)),
                    Some(Line::new("For ten minutes it couldn’t tell on which computer some of its members are. The messages go out as soon as it knows.", p::room_holds_posts_more())),
                )
            }
            Damaged(room) => {
                let room = p::clean(room, 400);
                (
                    Line::new(
                        format!("Room “{room}” is paused."),
                        p::room_paused_damaged(&room),
                    ),
                    Some(Line::new(
                        "A message from another computer is damaged, and the ones after it wait.",
                        p::room_paused_damaged_more(),
                    )),
                )
            }
            GetsNothing(room) => {
                let room = p::clean(room, 400);
                (
                    Line::new(
                        format!(
                            "Room “{room}” gets no messages from your other computers any more."
                        ),
                        p::room_gets_nothing(&room),
                    ),
                    None,
                )
            }
        };
        content("attention", title, body)
    }
}

/// Room incidents open once and keep their original module sender and key.
pub(crate) fn write_room_notice(
    conn: &Connection,
    key: Option<String>,
    notice: impl OwnNotice,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some(key) = &key {
        if get_by_key_conn(conn, "module", "prefrontal", key)?.is_some() {
            return Ok(());
        }
    }
    let content = notice.content();
    insert_conn(
        conn,
        &NewUserNotice {
            sender_kind: "module".into(),
            sender_id: "prefrontal".into(),
            subject_agent_id: None,
            key,
            requested_severity: content.severity.clone(),
            delivered_severity: content.severity,
            rate_limit_mark: "none".into(),
            title: content.title,
            body: content.body,
            words_json: content.words_json,
            attachments: None,
            now,
        },
    )?;
    Ok(())
}

pub(crate) fn room_resolution() -> (&'static str, p::Text) {
    ("Messages are flowing again.", p::room_flows_again())
}
