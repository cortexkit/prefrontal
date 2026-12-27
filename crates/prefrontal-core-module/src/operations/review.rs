use super::*;

pub(super) static REVIEW_LIST_FOR_USER: Row = Row {
    shown: Some(Shown::new("List reviews for you", Group::Reviews, 4)),
    paired: Paired::App(75),
    ..query(prefrontal_base::content_lists::OP_REVIEW_LIST)
};

pub(super) static REVIEW_CREATE: Row = Row {
    shown: Some(Shown::new("Start a review", Group::Reviews, 0)),
    paired: Paired::AppAndPhone(71),
    ..mutate(prefrontal_base::reviews::OP_CREATE)
};

pub(super) static REVIEW_ROUND: Row = Row {
    shown: Some(Shown::new("Add notes to a review", Group::Reviews, 7)),
    paired: Paired::AppAndPhone(78),
    ..mutate(prefrontal_base::reviews::OP_ROUND)
};

pub(super) static REVIEW_RESPOND: Row = Row {
    shown: Some(Shown::new("Reply on a review", Group::Reviews, 6)),
    paired: Paired::AppAndPhone(77),
    ..mutate(prefrontal_base::reviews::OP_RESPOND)
};

pub(super) static REVIEW_SET_STATE: Row = Row {
    shown: Some(Shown::new(
        "Mark a review note done or open",
        Group::Reviews,
        8,
    )),
    paired: Paired::AppAndPhone(79),
    ..mutate(prefrontal_base::reviews::OP_SET_STATE)
};

pub(super) static REVIEW_GET: Row = Row {
    shown: Some(Shown::new("Show a review", Group::Reviews, 2)),
    paired: Paired::AppAndPhone(73),
    ..query(prefrontal_base::reviews::OP_GET)
};

pub(super) static REVIEW_LIST: Row = Row {
    shown: Some(Shown::new("List reviews", Group::Reviews, 3)),
    paired: Paired::AppAndPhone(74),
    ..query(prefrontal_base::reviews::OP_LIST)
};

pub(super) static REVIEW_WATCH: Row = Row {
    shown: Some(Shown::new("Watch a review for changes", Group::Reviews, 9)),
    paired: Paired::AppAndPhone(80),
    ..query(prefrontal_base::reviews::OP_WATCH)
};

pub(super) static REVIEW_DIFF: Row = Row {
    shown: Some(Shown::new("Show changes under review", Group::Reviews, 1)),
    paired: Paired::AppAndPhone(72),
    ..query(prefrontal_base::reviews::OP_DIFF)
};

pub(super) static REVIEW_LIST_FOR_USER_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new("Watch reviews for you", Group::Reviews, 5)),
    paired: Paired::App(76),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query("review.list_for_user_watch")
};
