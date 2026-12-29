use super::*;

pub(super) static PERSONA_SAVE: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    shown: Some(Shown::new("Save a private persona", Group::Agents, 40)),
    paired: Paired::AppAndPhone(65),
    terminal: Terminal::Served,
    ..mutate(prefrontal_core_module::persona_authoring::SAVE)
};

pub(super) static PERSONA_SAVE_FOR_AGENT: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    shown: Some(Shown::new(
        "Save a persona and give it to a Fonso",
        Group::Agents,
        48,
    )),
    paired: Paired::AppAndPhone(116),
    terminal: Terminal::Served,
    ..mutate(prefrontal_core_module::persona_authoring::SAVE_FOR_AGENT)
};

pub(super) static PERSONA_DELETE: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    shown: Some(Shown::new("Delete a persona version", Group::Agents, 32)),
    paired: Paired::AppAndPhone(59),
    terminal: Terminal::Served,
    ..mutate(prefrontal_core_module::persona_authoring::DELETE)
};

pub(super) static PERSONA_REQUEST_STATUS: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    shown: Some(Shown::new(
        "Check a persona save or deletion",
        Group::Agents,
        39,
    )),
    paired: Paired::AppAndPhone(64),
    terminal: Terminal::Served,
    ..query(prefrontal_core_module::persona_authoring::REQUEST_STATUS)
};

pub(super) static PERSONA_READ: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    shown: Some(Shown::new("Read a persona version", Group::Agents, 38)),
    paired: Paired::AppAndPhone(63),
    terminal: Terminal::Served,
    ..query(prefrontal_core_module::persona_authoring::READ)
};

pub(super) static PERSONA_LIST: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    shown: Some(Shown::new("List private personas", Group::Agents, 35)),
    paired: Paired::AppAndPhone(61),
    terminal: Terminal::Served,
    ..query(prefrontal_core_module::persona_authoring::LIST)
};

pub(super) static PERSONA_PREVIEW: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    shown: Some(Shown::new("Preview a private persona", Group::Agents, 37)),
    paired: Paired::AppAndPhone(66),
    terminal: Terminal::Served,
    ..query(prefrontal_core_module::persona_authoring::PREVIEW)
};

pub(super) static PERSONA_PUBLISH_PREPARE: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    terminal: Terminal::Served,
    ..mutate(prefrontal_core_module::persona_authoring::PUBLISH_PREPARE)
};

pub(super) static PERSONA_WORKSPACE_DOCUMENT: Row = query(prefrontal_base::workspace_document::OP);

pub(super) static PERSONA_RENDER: Row = Row {
    terminal: Terminal::Served,
    ..query(prefrontal_base::persona::wire::OP_RENDER)
};

pub(super) static PERSONA_CHECK: Row = Row {
    terminal: Terminal::Served,
    ..query(prefrontal_base::persona::wire::OP_CHECK)
};

pub(super) static PERSONA_ACTIVE_REVISION: Row = Row {
    terminal: Terminal::Served,
    ..query(prefrontal_base::persona::wire::OP_ACTIVE_REVISION)
};

pub(super) static PERSONA_FLUSH: Row = Row {
    confirm: Confirm::Prompt(5),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::persona::wire::OP_FLUSH)
};

pub(super) static PERSONA_ROLLBACK: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::persona::wire::OP_ROLLBACK)
};

pub(super) static PERSONA_LIST_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Watch changes to your private personas",
        Group::Agents,
        36,
    )),
    paired: Paired::AppAndPhone(62),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query("persona.list_watch")
};

pub(super) static PERSONA_FLOWS_LIST: Row = Row {
    shown: Some(Shown::new(
        "List a persona's automations",
        Group::Agents,
        33,
    )),
    paired: Paired::App(60),
    terminal: Terminal::Served,
    ..query(prefrontal_base::persona_flows_ops::OP_LIST)
};

pub(super) static PERSONA_FLOWS_OVERRIDE: Row = Row {
    shown: Some(Shown::new(
        "Turn a persona automation on or off",
        Group::Agents,
        34,
    )),
    terminal: Terminal::NoPlainWrite,
    ..mutate(prefrontal_base::persona_flows_ops::OP_OVERRIDE)
};
