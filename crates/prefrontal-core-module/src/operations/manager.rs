use super::*;

pub(super) static MANAGER_LAUNCH: Row = Row {
    terminal: Terminal::Served,
    ..mutate("manager.launch")
};

pub(super) static MANAGER_DISCARD: Row = Row {
    terminal: Terminal::Served,
    ..mutate("manager.discard")
};

pub(super) static MANAGER_CANCEL: Row = Row {
    terminal: Terminal::Served,
    ..mutate("manager.cancel")
};

pub(super) static MANAGER_RESUME: Row = Row {
    terminal: Terminal::Served,
    ..mutate("manager.resume")
};

#[cfg(feature = "test-support")]
pub(super) static MANAGER_STATUS: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::TEST_SEAMS),
    ..query("manager.status")
};

#[cfg(feature = "test-support")]
pub(super) static MANAGER_TASK_STATE: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::TEST_SEAMS),
    ..query("manager.task_state")
};

#[cfg(feature = "test-support")]
pub(super) static MANAGER_GATE_EVAL: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::TEST_SEAMS),
    ..mutate("manager.gate_eval")
};

#[cfg(feature = "test-support")]
pub(super) static MANAGER_RUN_SWEEP: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::TEST_SEAMS),
    ..mutate("manager.run_sweep")
};

#[cfg(feature = "test-support")]
pub(super) static MANAGER_RUN_INBOX_PASS: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::TEST_SEAMS),
    ..mutate("manager.run_inbox_pass")
};

#[cfg(feature = "test-support")]
pub(super) static MANAGER_FORCE_STATE: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::TEST_SEAMS),
    ..mutate("manager.force_state")
};

#[cfg(feature = "test-support")]
pub(super) static MANAGER_GET_INTENT: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::TEST_SEAMS),
    ..query("manager.get_intent")
};

pub(super) static MANAGER_ADOPT_OPERATOR_LAUNCH: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..mutate("manager.adopt_operator_launch")
};

pub(super) static MANAGER_GET_TASK: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..query("manager.get_task")
};

pub(super) static MANAGER_LIST_TASKS_FOR_PARENT: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..query("manager.list_tasks_for_parent")
};

pub(super) static MANAGER_PAUSE: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..mutate("manager.pause")
};

pub(super) static MANAGER_PROMPT: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..mutate("manager.prompt")
};

pub(super) static MANAGER_RETRY_QUEUED_LAUNCH: Row = Row {
    terminal: Terminal::Served,
    published: false,
    ..mutate("manager.retry_queued_launch")
};
