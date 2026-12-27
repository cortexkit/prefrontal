use super::*;

pub(super) static FLEET_STATUS: Row = Row {
    shown: Some(Shown::new(
        "List your agents and their state",
        Group::Agents,
        23,
    )),
    paired: Paired::AppAndPhone(42),
    terminal: Terminal::Served,
    plain: Some(plain::MODULE_HEALTH),
    ..query(prefrontal_base::fleet_status::OP_FLEET_STATUS)
};

pub(super) static FLEET_STATUS_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new("Watch your agents' state", Group::Agents, 24)),
    paired: Paired::AppAndPhone(43),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    plain: Some(plain::MODULE_HEALTH),
    ..query("fleet.status_watch")
};

pub(super) static FLEET_BOARD_ITEM: Row = Row {
    description: Some(
        "Read one board item of a Fonso this computer runs, for a wait on another computer.",
    ),
    terminal: Terminal::Served,
    peer_share: true,
    ..query(prefrontal_core_module::fleet_share_client::BOARD_ITEM)
};

pub(super) static FLEET_WAITS_ON: Row = Row {
    description: Some("List the board waits stored on this computer that name a Fonso."),
    terminal: Terminal::Served,
    peer_share: true,
    ..query(prefrontal_core_module::fleet_share_client::WAITS_ON)
};

pub(super) static FLEET_WORKSPACE_READ: Row = Row {
    description: Some("Read the board, work or open questions of a Fonso this computer runs, for a workspace head on another computer."),
    terminal: Terminal::Served,
    peer_share: true,
    ..query(prefrontal_core_module::fleet_share_client::WORKSPACE_READ)
};
