use super::*;

pub(super) static WORK_CREATE: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate("work.create")
};

pub(super) static WORK_EXECUTIONS: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::ID_LOOKUP),
    ..query("work.executions")
};

pub(super) static WORK_STATUS: Row = Row {
    flow: Flow::Direct(1),
    terminal: Terminal::Served,
    ..query(prefrontal_base::work_status::OP)
};

pub(super) static WORK_ROW: Row = Row {
    shown: Some(Shown::new("Show one piece of work", Group::Work, 2)),
    paired: Paired::AppAndPhone(109),
    terminal: Terminal::ManagerAppOnly,
    ..query(prefrontal_base::agent_details::WORK_ROW_OP)
};

pub(super) static WORK_GRAPH: Row = Row {
    shown: Some(Shown::new("Show an agent's work", Group::Work, 0)),
    paired: Paired::AppAndPhone(107),
    terminal: Terminal::ManagerAppOnly,
    ..query(prefrontal_base::work_graph_read::OP)
};

pub(super) static WORK_SCORE_REPORT: Row = Row {
    description: Some("Who scored whom: for each scoring model and each worker model it scored, the count, rejects, min, max and median score over a half-open time range of at most 366 days. Optional effort (variant) split and project filter. Only the person's desktop or paired phone may read it."),
    shown: Some(Shown::new("Show scores given to workers", Group::Work, 3)),
    ..query(prefrontal_core_module::work_score_report::OP)
};

pub(super) static WORK_UNSETTLED: Row = Row {
    flow: Flow::BasalSink(13),
    terminal: Terminal::Served,
    ..query(prefrontal_base::work_unsettled::OP)
};

pub(super) static WORK_GRAPH_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new("Watch an agent's work", Group::Work, 1)),
    paired: Paired::AppAndPhone(108),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query("work.graph_watch")
};

pub(super) static WORK_SETTLE: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate("work.settle")
};

pub(super) static WORK_RESTAMP: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate("work.restamp")
};

pub(super) static WORK_RESCORE: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate("work.rescore")
};

pub(super) static WORK_INTEGRATE: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..mutate("work.integrate")
};

pub(super) static WORK_LIST_SCOPED: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..query("work.list_scoped")
};

pub(super) static WORK_RENDER_SCOPED_LIST: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..query(prefrontal_base::work_view_render::OP_RENDER_SCOPED_LIST)
};

pub(super) static WORK_RENDER_SHOW: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..query(prefrontal_base::work_view_render::OP_RENDER_SHOW)
};

pub(super) static WORK_RENDER_VALUE: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..query(prefrontal_base::work_view_render::OP_RENDER_VALUE)
};

pub(super) static WORK_RESOLVE_ALIAS: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..query("work.resolve_alias")
};

pub(super) static WORK_SHOW_COMPOSITE: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..query("work.show_composite")
};

pub(super) static WORK_UNBLOCK: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..mutate("work.unblock")
};
