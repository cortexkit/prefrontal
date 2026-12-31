use super::*;

pub(super) static IMPORT_START: Row = Row {
    shown: Some(Shown::new("Start Import", Group::Agents, 20)),
    terminal: Terminal::Served,
    ..mutate(crate::import_run_app::START)
};

pub(super) static IMPORT_STATUS: Row = Row {
    shown: Some(Shown::new("Import Status", Group::Agents, 21)),
    paired: Paired::AppAndPhone(117),
    terminal: Terminal::Served,
    ..query(crate::import_run_app::STATUS)
};

pub(super) static IMPORT_LIST: Row = Row {
    shown: Some(Shown::new("List Imports", Group::Agents, 18)),
    terminal: Terminal::Served,
    ..query(crate::import_run_app::LIST)
};

pub(super) static IMPORT_WATCH: Row = Row {
    shown: Some(Shown::new("Watch Import", Group::Agents, 22)),
    delivery: Some(&WATCH),
    terminal: Terminal::Served,
    ..query(crate::import_run_app::WATCH)
};

pub(super) static IMPORT_RETRY: Row = Row {
    shown: Some(Shown::new("Retry Import Row", Group::Agents, 19)),
    paired: Paired::AppAndPhone(118),
    terminal: Terminal::Served,
    ..mutate(crate::import_run_app::RETRY)
};
