use super::*;

pub(super) static ASK_RECORD: Row = Row {
    terminal: Terminal::Served,
    ..mutate("ask.record")
};

pub(super) static ASK_GET: Row = Row {
    shown: Some(Shown::new("Show a question", Group::Questions, 1)),
    paired: Paired::AppAndPhone(22),
    ..query("ask.get")
};

pub(super) static ASK_ATTACHMENT_CONTENT: Row = Row {
    shown: Some(Shown::new(
        "Open a question's attachment",
        Group::Questions,
        0,
    )),
    paired: Paired::AppAndPhone(21),
    terminal: Terminal::Served,
    ..query("ask.attachment_content")
};

pub(super) static ASK_REQUEST_CLARIFICATION: Row = Row {
    shown: Some(Shown::new(
        "Ask an agent about its question",
        Group::Questions,
        5,
    )),
    paired: Paired::AppAndPhone(26),
    ..mutate("ask.request_clarification")
};

pub(super) static ASK_LIST_PENDING_FOR_USER: Row = Row {
    shown: Some(Shown::new(
        "List questions waiting for you",
        Group::Questions,
        3,
    )),
    paired: Paired::AppAndPhone(24),
    ..query("ask.list_pending_for_user")
};

pub(super) static ASK_PERSIST_ANSWER: Row = Row {
    shown: Some(Shown::new("Answer a question", Group::Questions, 4)),
    paired: Paired::AppAndPhone(25),
    ..mutate("ask.persist_answer")
};

pub(super) static ASK_KEEP_FOR_LATER: Row = Row {
    // Keeping a question for later does not require a confirmation card.
    through: Through::Admission,
    shown: Some(Shown::new("Keep a question for later", Group::Questions, 2)),
    paired: Paired::AppAndPhone(23),
    terminal: Terminal::Served,
    ..mutate(crate::ask_operator::KEEP_FOR_LATER)
};

pub(super) static ASK_REOPEN: Row = Row {
    through: Through::Admission,
    shown: Some(Shown::new(
        "Open a closed question again",
        Group::Questions,
        13,
    )),
    paired: Paired::AppAndPhone(116),
    terminal: Terminal::Served,
    ..mutate(crate::ask_operator::REOPEN)
};

pub(super) static ASK_RESOLVE_USER_ASK: Row = Row {
    shown: Some(Shown::new("Close a question", Group::Questions, 6)),
    paired: Paired::AppAndPhone(27),
    ..mutate("ask.resolve_user_ask")
};

pub(super) static ASK_RESOLVE_USER_ASK_CHECKED: Row = Row {
    shown: Some(Shown::new("Close a question", Group::Questions, 7)),
    paired: Paired::AppAndPhone(28),
    ..mutate("ask.resolve_user_ask_checked")
};

pub(super) static ASK_WATCH_PENDING_FOR_USER: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Watch questions waiting for you",
        Group::Questions,
        8,
    )),
    paired: Paired::AppAndPhone(29),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query("ask.watch_pending_for_user")
};
