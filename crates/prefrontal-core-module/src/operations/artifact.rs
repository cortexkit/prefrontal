use super::*;

pub(super) static ARTIFACT_CREATE: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate(prefrontal_base::artifacts_v2::OP_CREATE)
};

pub(super) static ARTIFACT_APPEND: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate(prefrontal_base::artifacts_v2::OP_APPEND)
};

pub(super) static ARTIFACT_SEAL: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate(prefrontal_base::artifacts_v2::OP_SEAL)
};

pub(super) static ARTIFACT_READ: Row = Row {
    shown: Some(Shown::new("Read a file an agent shared", Group::Files, 3)),
    paired: Paired::AppAndPhone(18),
    terminal: Terminal::Served,
    ..query(prefrontal_base::artifacts_v2::OP_READ)
};

pub(super) static ARTIFACT_GET: Row = Row {
    shown: Some(Shown::new("Open a file an agent shared", Group::Files, 0)),
    paired: Paired::AppAndPhone(15),
    terminal: Terminal::Served,
    ..query(prefrontal_base::artifacts_v2::OP_GET)
};

pub(super) static ARTIFACT_LIST_FOR_USER: Row = Row {
    shown: Some(Shown::new("List files agents shared", Group::Files, 1)),
    paired: Paired::AppAndPhone(16),
    ..query(prefrontal_base::content_lists::OP_ARTIFACT_LIST)
};

pub(super) static ARTIFACT_STAT: Row = Row {
    shown: Some(Shown::new("Check a file an agent shared", Group::Files, 5)),
    paired: Paired::AppAndPhone(20),
    terminal: Terminal::Served,
    ..query(crate::dispatch::artifact_range::OP_STAT)
};

pub(super) static ARTIFACT_READ_RANGE: Row = Row {
    shown: Some(Shown::new(
        "Read part of a file an agent shared",
        Group::Files,
        4,
    )),
    paired: Paired::AppAndPhone(19),
    terminal: Terminal::Served,
    ..query(crate::dispatch::artifact_range::OP_READ_RANGE)
};

pub(super) static ARTIFACT_LIST_FOR_USER_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new("Watch files agents shared", Group::Files, 2)),
    paired: Paired::App(17),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query("artifact.list_for_user_watch")
};
