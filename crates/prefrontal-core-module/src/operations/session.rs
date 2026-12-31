use super::*;

pub(super) static SESSION_NOTICE: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::session_notice::auth::OP)
};

pub(super) static SESSION_USER_COMMAND: Row = Row {
    confirm: Confirm::Prompt(6),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::user_commands::INVOKE)
};

pub(super) static SESSION_USER_COMMAND_STATUS: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::ID_LOOKUP),
    ..query(prefrontal_base::user_commands::STATUS)
};

pub(super) static SESSION_OPEN: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new("Start a quick session", Group::QuickSessions, 0)),
    paired: Paired::AppAndPhone(102),
    terminal: Terminal::Served,
    ..mutate("session.open")
};

pub(super) static SESSION_LIST: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new("List quick sessions", Group::QuickSessions, 1)),
    paired: Paired::AppAndPhone(101),
    terminal: Terminal::Served,
    ..query("session.list")
};

pub(super) static SESSION_KEPT_ON_RESTORE: Row = Row {
    through: Through::Nothing,
    terminal: Terminal::Served,
    ..query(crate::restored_start::kept_sessions::METHOD)
};

pub(super) static SESSION_WATCH: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new("Watch quick sessions", Group::QuickSessions, 2)),
    paired: Paired::AppAndPhone(106),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query(crate::app_operation::quick_sessions::WATCH)
};

pub(super) static SESSION_DELETE: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Delete a quick session",
        Group::QuickSessions,
        3,
    )),
    paired: Paired::AppAndPhone(100),
    terminal: Terminal::Served,
    ..mutate("session.delete")
};

pub(super) static SESSION_RENAME: Row = Row {
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Rename a quick session",
        Group::QuickSessions,
        9,
    )),
    paired: Paired::AppAndPhone(119),
    terminal: Terminal::Served,
    ..mutate("session.rename")
};

pub(super) static SESSION_PERSONAS: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Read quick-session personas",
        Group::QuickSessions,
        4,
    )),
    paired: Paired::AppAndPhone(103),
    terminal: Terminal::Served,
    ..query("session.personas")
};

pub(super) static CHAT_HOSTS: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "List the programs that a chat can run on",
        Group::QuickSessions,
        8,
    )),
    paired: Paired::AppAndPhone(113),
    terminal: Terminal::Served,
    ..query(crate::app_operation::chat_hosts::METHOD)
};

pub(super) static SESSION_SET_PERSONAS: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Choose quick-session personas",
        Group::QuickSessions,
        5,
    )),
    paired: Paired::AppAndPhone(105),
    terminal: Terminal::Served,
    ..mutate("session.set_personas")
};

pub(super) static SESSION_SET_MODEL: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Change a quick session's model",
        Group::QuickSessions,
        6,
    )),
    paired: Paired::AppAndPhone(104),
    terminal: Terminal::Served,
    ..mutate("session.set_model")
};

pub(super) static SESSION_MODEL_CHANGE_COSTS: Row = Row {
    through: Through::Nothing,
    paired: Paired::AppAndPhone(115),
    terminal: Terminal::Served,
    ..query(prefrontal_base::runner_head::model_moment::COSTS)
};

pub(super) static SESSION_DESCRIBE: Row = Row {
    description: Some("Describe a session to a module that serves it"),
    terminal: Terminal::Served,
    plain: Some(plain::SESSION_DESCRIPTION),
    ..query(prefrontal_base::session_description::OP)
};
