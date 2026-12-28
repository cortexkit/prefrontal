use super::*;

pub(super) static RUNNER_HEAD_ADOPT: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head::OP_ADOPT)
};

pub(super) static RUNNER_HEAD_PREPARE: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head::OP_PREPARE)
};

pub(super) static RUNNER_HEAD_START: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head::OP_START)
};

pub(super) static RUNNER_HEAD_FRESH_SESSION: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head::OP_FRESH_SESSION)
};

pub(super) static RUNNER_HEAD_IMPORT_HISTORY: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head::OP_IMPORT_HISTORY)
};

pub(super) static RUNNER_HEAD_INSTALL_VIEW: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head::OP_INSTALL_VIEW)
};

pub(super) static RUNNER_HEAD_RELEASE: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head::OP_RELEASE)
};

pub(super) static RUNNER_HEAD_ATTACH: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head::OP_ATTACH)
};

pub(super) static RUNNER_HEAD_REFRESH: Row = Row {
    // Try the module route after the breaker; the app path checks the remaining gates.
    through: Through::Breaker,
    description: Some("Refresh a head's plan. Operators can set refetch to one provider module ID with policy omitted or immediately, and flush and enroll_compaction false. A verified chat gateway can send only agent_id and refetch (its own module ID), to recompose the plan at a free point."),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head_refresh::OP_REFRESH)
};

pub(super) static RUNNER_HEAD_REFETCH_ALL: Row = Row {
    description: Some("Operator only. Refetch one provider's tools for every live head and running worker whose plan uses it, during an approved tool window. Each refreshed session rewrites its prompt cache."),
    confirm: Confirm::Routine(4),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head_refresh::OP_REFETCH_ALL)
};

pub(super) static RUNNER_HEAD_SET_MODEL: Row = Row {
    shown: Some(Shown::new("Change an agent's model", Group::Agents, 29)),
    paired: Paired::AppAndPhone(99),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head::OP_SET_MODEL)
};

pub(super) static RUNNER_HEAD_FLUSH: Row = Row {
    description: Some("Apply waiting plan changes, for the operator only: one agent_id or 1 to 50 distinct agent_ids, and optionally when, \"now\" (the default) or \"next_view\" (at the next context reduction). Pass pending_generation from runner_head.pending_changes to refuse a replaced plan; a batch maps agent ids to their generations. A batch replies in request order."),
    shown: Some(Shown::new("Apply waiting plan changes", Group::Agents, 31)),
    paired: Paired::AppAndPhone(97),
    confirm: Confirm::Routine(0),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::runner_head::OP_FLUSH)
};

pub(super) static RUNNER_HEAD_PENDING_CHANGES: Row = Row {
    shown: Some(Shown::new(
        "Show an agent's waiting plan change",
        Group::Agents,
        30,
    )),
    paired: Paired::AppAndPhone(98),
    terminal: Terminal::Served,
    plain: Some(plain::MODULE_HEALTH),
    ..query(prefrontal_base::runner_head::OP_PENDING_CHANGES)
};

pub(super) static RUNNER_HEAD_MODEL_CHANGE_COSTS: Row = Row {
    paired: Paired::AppAndPhone(114),
    terminal: Terminal::Served,
    plain: Some(plain::MODULE_HEALTH),
    ..query(prefrontal_base::runner_head::OP_MODEL_CHANGE_COSTS)
};

pub(super) static RUNNER_HEAD_LOCATE: Row = query(prefrontal_base::runner_head::OP_LOCATE);

pub(super) static RUNNER_HEAD_STATUS: Row = Row {
    terminal: Terminal::Served,
    ..query(prefrontal_base::runner_head_refresh::OP_STATUS)
};
