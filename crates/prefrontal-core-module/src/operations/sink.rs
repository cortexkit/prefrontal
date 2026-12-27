use super::*;

pub(super) static SINK_DIGEST: Row = Row {
    flow: Flow::BasalSink(3),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::flow_sinks::DIGEST_OP)
};

pub(super) static SINK_STATUS: Row = Row {
    flow: Flow::BasalSink(4),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::flow_sinks::STATUS_OP)
};

pub(super) static SINK_NOTICE_SEND: Row = Row {
    flow: Flow::BasalSink(10),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::flow_notice::SEND)
};

pub(super) static SINK_NOTICE_RESOLVE: Row = Row {
    flow: Flow::BasalSink(11),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::flow_notice::RESOLVE)
};

pub(super) static SINK_BOARD: Row = Row {
    flow: Flow::BasalSink(5),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::flow_sinks::BOARD_OP)
};

pub(super) static SINK_ROOM_POST: Row = Row {
    flow: Flow::BasalSink(9),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::flow_sinks::ROOM_POST_OP)
};

pub(super) static SINK_WAIT_RESOLVE: Row = Row {
    flow: Flow::BasalSink(12),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::flow_wait_resolve::OP)
};
