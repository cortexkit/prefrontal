use super::*;

pub(super) static WORKER_ROLES: Row = Row {
    shown: Some(Shown::new("Worker roles", Group::Agents, 45)),
    paired: Paired::AppAndPhone(110),
    terminal: Terminal::ManagerAppOnly,
    ..query(prefrontal_core_module::worker_roles::OP)
};

pub(super) static WORKER_DESCRIBE: Row = Row {
    description: Some("Name the work behind a daemon scope ref: its kind, title and owning Alfonso (scope_ref). Cingulate only."),
    terminal: Terminal::Served,
    ..query(prefrontal_base::worker_describe::OP)
};

pub(super) static WORKER_ESCAPE_REQUEST: Row = Row {
    description: Some("Shell provider only, on a worker's scope: put a worker's request to run a command outside its sandbox to the Fonso that started it (request_key, command, folder, reason, shell, tool_call_id?). Answers pending with a request_id, or decision forward when no head can be reached."),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::worker_escape::REQUEST_OP)
};

pub(super) static WORKER_ESCAPE_WAIT: Row = Row {
    description: Some("Shell provider only, on the same worker scope: wait up to budget_ms (at most 100000) for the head's answer to request_id. Answers state pending, or decision ran (output), declined (note?) or forward."),
    terminal: Terminal::Served,
    ..query(prefrontal_base::worker_escape::WAIT_OP)
};

pub(super) static WORKER_ESCAPE_CANCEL: Row = Row {
    description: Some("Shell provider only, on the same worker scope: the tool call ended. Supply exactly one of request_id and request_key. A pending request is withdrawn from the head and answers cancelled true; an answered one keeps its answer and returns it with cancelled false. Cancelling by key answers cancelled true even for a key not seen yet, and a later request with that key is refused with request_withdrawn. Repeating a cancel is harmless."),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::worker_escape::CANCEL_OP)
};

pub(super) static WORKER_CONTROL: Row = Row {
    // After the breaker, this handler checks the app or module route itself.
    through: Through::Breaker,
    shown: Some(Shown::new(
        "Pause, resume or cancel a worker",
        Group::Agents,
        46,
    )),
    paired: Paired::AppAndPhone(111),
    terminal: Terminal::Served,
    ..mutate("worker.control")
};

pub(super) static WORKER_CONTROL_STATE: Row = Row {
    // After the breaker, this handler checks the app or module route itself.
    through: Through::Breaker,
    shown: Some(Shown::new(
        "What can be done with a worker now",
        Group::Agents,
        47,
    )),
    paired: Paired::AppAndPhone(112),
    terminal: Terminal::Served,
    ..query("worker.control_state")
};
