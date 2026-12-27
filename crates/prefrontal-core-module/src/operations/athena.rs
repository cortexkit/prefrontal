use super::*;

pub(super) static ATHENA_LIST_CONSULTS: Row = Row {
    shown: Some(Shown::new("List expert panel reviews", Group::Work, 4)),
    paired: Paired::AppAndPhone(30),
    terminal: Terminal::Served,
    ..query("athena.list_consults")
};

pub(super) static ATHENA_CANCEL: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate("athena.cancel")
};

pub(super) static ATHENA_PAUSE: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate("athena.pause")
};

pub(super) static ATHENA_RESUME: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate("athena.resume")
};

pub(super) static ATHENA_CANCEL_VIEW: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..mutate(prefrontal_base::athena_render::OP_CANCEL_VIEW)
};

pub(super) static ATHENA_CONSULT: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..mutate("athena.consult")
};

pub(super) static ATHENA_GET_CONSULT: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..query("athena.get_consult")
};

pub(super) static ATHENA_RENDER_VIEW: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..query(prefrontal_base::athena_render::OP_RENDER_VIEW)
};
