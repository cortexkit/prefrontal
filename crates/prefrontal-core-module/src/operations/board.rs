use super::*;

pub(super) static BOARD_POST: Row = Row {
    terminal: Terminal::Served,
    ..mutate("board.post")
};

pub(super) static BOARD_RETIRE: Row = Row {
    terminal: Terminal::Served,
    ..mutate("board.retire")
};

pub(super) static BOARD_UPDATE: Row = Row {
    terminal: Terminal::Served,
    ..mutate("board.update")
};

pub(super) static BOARD_STATE: Row = Row {
    shown: Some(Shown::new("Show an agent's board", Group::Boards, 0)),
    paired: Paired::AppAndPhone(37),
    ..query("board.state")
};

pub(super) static BOARD_VERSIONS: Row = Row {
    shown: Some(Shown::new("Check which boards changed", Group::Boards, 1)),
    paired: Paired::AppAndPhone(38),
    ..query("board.versions")
};

pub(super) static BOARD_REGISTER_PRIMARY: Row = Row {
    terminal: Terminal::Served,
    ..mutate("board.register_primary")
};

pub(super) static BOARD_RENDER: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::board_render::OP_RENDER)
};

pub(super) static BOARD_READ: Row = Row {
    flow: Flow::BasalSink(6),
    terminal: Terminal::Served,
    ..query(prefrontal_base::flow_sinks::BOARD_READ_OP)
};

pub(super) static BOARD_WAITS_ON_ME: Row = Row {
    flow: Flow::BasalSink(7),
    terminal: Terminal::Served,
    ..query(prefrontal_base::flow_sinks::BOARD_WAITS_ON_ME_OP)
};

pub(super) static BOARD_REPORTS_CHECK_IN: Row = Row {
    description: Some(
        "Reads the boards and open questions of the calling flow's own Fonso's direct reports.",
    ),
    flow: Flow::BasalSink(8),
    terminal: Terminal::Served,
    ..query(prefrontal_base::flow_sinks::BOARD_REPORTS_CHECK_IN_OP)
};

pub(super) static BOARD_VERSIONS_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new("Watch boards for changes", Group::Boards, 2)),
    paired: Paired::AppAndPhone(39),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query("board.versions_watch")
};
