use super::*;

pub(super) static AGENT_HIRE: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    shown: Some(Shown::new("Hire an agent", Group::Agents, 4)),
    paired: Paired::AppAndPhone(4),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_hire::OP)
};

pub(super) static AGENT_SET_PURPOSE: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    shown: Some(Shown::new("Change an agent's purpose", Group::Agents, 8)),
    paired: Paired::App(8),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_purpose::OP)
};

pub(super) static AGENT_SET_SUPERVISOR: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    shown: Some(Shown::new(
        "Change who a Fonso reports to",
        Group::Agents,
        9,
    )),
    paired: Paired::AppAndPhone(9),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_supervisor::OP)
};

pub(super) static AGENT_CREATE: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_registry_ops::OP_CREATE)
};

pub(super) static AGENT_RESOLVE: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::AGENT_PROJECT_FACTS),
    ..query(prefrontal_base::agent_registry_ops::OP_RESOLVE)
};

pub(super) static AGENT_RESOLVE_NAME: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::AGENT_PROJECT_FACTS),
    ..query(prefrontal_base::agent_registry_ops::OP_RESOLVE_NAME)
};

pub(super) static AGENT_LIST: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::AGENT_PROJECT_FACTS),
    ..query(prefrontal_base::agent_registry_ops::OP_LIST)
};

pub(super) static AGENT_AVATAR_READ: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::AGENT_PROJECT_FACTS),
    ..query(prefrontal_base::agent_registry_ops::OP_AVATAR_READ)
};

pub(super) static AGENT_PEER_ROSTER: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::AGENT_PROJECT_FACTS),
    ..query(prefrontal_base::agent_registry_ops::OP_PEER_ROSTER)
};

pub(super) static AGENT_DELIVER: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate(prefrontal_base::agent_registry_ops::OP_DELIVER)
};

pub(super) static AGENT_RENAME: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_registry_ops::OP_RENAME)
};

pub(super) static AGENT_UPDATE_TAG: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_registry_ops::OP_UPDATE_TAG)
};

pub(super) static AGENT_SET_LABELS: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_registry_ops::OP_SET_LABELS)
};

pub(super) static AGENT_SET_AVATAR: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_registry_ops::OP_SET_AVATAR)
};

pub(super) static AGENT_SET_GITHUB_IDENTITY: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_registry_ops::OP_SET_GITHUB_IDENTITY)
};

pub(super) static AGENT_GITHUB_IDENTITY: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::AGENT_PROJECT_FACTS),
    ..query(prefrontal_base::agent_registry_ops::OP_GITHUB_IDENTITY)
};

pub(super) static AGENT_DISPOSE: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_registry_ops::OP_DISPOSE)
};

pub(super) static AGENT_MERGE: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_registry_ops::OP_MERGE)
};

pub(super) static AGENT_IMPORT: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_registry_ops::OP_IMPORT)
};

pub(super) static AGENT_DETAILS: Row = Row {
    shown: Some(Shown::new("Show an agent's details", Group::Agents, 3)),
    paired: Paired::AppAndPhone(3),
    terminal: Terminal::ManagerAppOnly,
    ..query(prefrontal_base::agent_details::OP)
};

pub(super) static AGENT_OPEN_WORK: Row = Row {
    shown: Some(Shown::new(
        "List an agent's unfinished work",
        Group::Agents,
        5,
    )),
    paired: Paired::App(5),
    terminal: Terminal::ManagerAppOnly,
    ..query(prefrontal_base::agent_details::OPEN_WORK_OP)
};

pub(super) static AGENT_PERSONA_CHOICES: Row = Row {
    shown: Some(Shown::new(
        "List personas an agent can use",
        Group::Agents,
        6,
    )),
    paired: Paired::AppAndPhone(6),
    terminal: Terminal::ManagerAppOnly,
    ..query(prefrontal_base::agent_persona::CHOICES_OP)
};

pub(super) static AGENT_SET_PERSONA: Row = Row {
    description: Some("Set a head agent's installed persona (agent_id, persona: an installed persona's package name; null restores the default, @cortexkit/persona-swe-head). Operator routes only. apply defaults to next_refresh; use now to flush an adopted head's plan."),
    shown: Some(Shown::new("Change an agent's persona", Group::Agents, 7)),
    paired: Paired::App(7),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::agent_registry_ops::OP_SET_PERSONA)
};

pub(super) static AGENT_FACTS: Row = Row {
    flow: Flow::Direct(2),
    terminal: Terminal::Served,
    ..query(prefrontal_base::agent_facts::OP)
};

pub(super) static AGENT_SWITCH_STATUS_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Watch an agent's harness move",
        Group::Agents,
        16,
    )),
    paired: Paired::AppAndPhone(13),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query(crate::harness_switch_app::WATCH)
};

pub(super) static AGENT_CONFIGURATION_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Watch an agent's configuration",
        Group::Agents,
        1,
    )),
    paired: Paired::AppAndPhone(1),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query(prefrontal_core_module::agent_configuration::WATCH)
};

pub(super) static AGENT_CONFIGURATION: Row = Row {
    // After the breaker, this handler checks the app or module route itself.
    through: Through::Breaker,
    shown: Some(Shown::new(
        "Show an agent's configuration",
        Group::Agents,
        0,
    )),
    paired: Paired::AppAndPhone(0),
    terminal: Terminal::Served,
    ..query(prefrontal_core_module::agent_configuration::READ)
};

pub(super) static AGENT_CONFIGURE: Row = Row {
    // After the breaker, this handler checks the app or module route itself.
    through: Through::Breaker,
    shown: Some(Shown::new(
        "Change an agent's configuration",
        Group::Agents,
        2,
    )),
    paired: Paired::AppAndPhone(2),
    terminal: Terminal::Served,
    ..mutate(prefrontal_core_module::agent_configuration::CONFIGURE)
};

pub(super) static AGENT_CHAT_SWITCHES: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Read a Fonso's changes of harness",
        Group::Agents,
        10,
    )),
    terminal: Terminal::Served,
    ..query("agent.chat_switches")
};

pub(super) static AGENT_SLEEP: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new("Ask whether a Fonso sleeps", Group::Agents, 11)),
    terminal: Terminal::Served,
    ..query("agent.sleep")
};

pub(super) static AGENT_PERSON_WROTE: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Wake a Fonso the person wrote to",
        Group::Agents,
        12,
    )),
    terminal: Terminal::Served,
    ..mutate("agent.person_wrote")
};

pub(super) static AGENT_SWITCH_HARNESS: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Move an agent to another harness",
        Group::Agents,
        13,
    )),
    paired: Paired::AppAndPhone(10),
    terminal: Terminal::Served,
    ..mutate(crate::harness_switch_app::START)
};

pub(super) static AGENT_SWITCH_HARNESS_CANCEL: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Stop moving an agent to another harness",
        Group::Agents,
        14,
    )),
    paired: Paired::AppAndPhone(11),
    terminal: Terminal::Served,
    ..mutate(crate::harness_switch_app::CANCEL)
};

pub(super) static AGENT_SWITCH_STATUS: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Show an agent's harness move",
        Group::Agents,
        15,
    )),
    paired: Paired::AppAndPhone(12),
    terminal: Terminal::Served,
    ..query(crate::harness_switch_app::STATUS)
};

pub(super) static AGENT_SWITCH_TARGETS: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "List harnesses an agent can move to",
        Group::Agents,
        17,
    )),
    paired: Paired::AppAndPhone(14),
    terminal: Terminal::Served,
    ..query(crate::harness_switch_app::TARGETS)
};
