use super::*;

pub(super) static AWAITED_WORK_APPROVALS: Row = Row {
    shown: Some(Shown::new("Read waiting approvals", Group::Agents, 25)),
    paired: Paired::AppAndPhone(35),
    terminal: Terminal::AwaitedApprovals,
    ..query(prefrontal_base::awaited_work::approvals::READ)
};

pub(super) static AWAITED_WORK_OPEN: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::awaited_work::ops::AWAITED_WORK_OPEN)
};

pub(super) static AWAITED_WORK_FINISH: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::awaited_work::ops::AWAITED_WORK_FINISH)
};

pub(super) static AWAITED_WORK_PROGRESS: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::awaited_work::ops::AWAITED_WORK_PROGRESS)
};

pub(super) static AWAITED_WORK_CANCEL: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::awaited_work::ops::AWAITED_WORK_CANCEL)
};

pub(super) static AWAITED_WORK_SYNC: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::awaited_work::ops::AWAITED_WORK_SYNC)
};

pub(super) static AWAITED_WORK_LIST: Row = Row {
    terminal: Terminal::Served,
    ..query(prefrontal_base::awaited_work::ops::AWAITED_WORK_LIST)
};

pub(super) static AWAITED_WORK_APPROVALS_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new("Watch waiting approvals", Group::Agents, 26)),
    paired: Paired::AppAndPhone(36),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query(prefrontal_base::awaited_work::approvals::WATCH)
};
