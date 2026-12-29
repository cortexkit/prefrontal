//! Why a chat or a project can't follow a moved folder yet.

use super::{make, Cause, StaticCauseDefinition};
use cortexkit_causes::{StaticValueSpec, Value, ValueType};

pub const CHAT_MOVING: StaticCauseDefinition = StaticCauseDefinition::new(
    "chat_moving",
    "wait",
    "The Fonso is moving to another computer or another chat program right now.",
);

pub const CHAT_PROGRAM_NOT_RUNNING: StaticCauseDefinition = StaticCauseDefinition::new(
    "chat_program_not_running",
    "wait",
    "The program that runs the chat doesn't answer right now.",
)
.with_values(&[StaticValueSpec::thing("program", "program").optional()]);

pub const CHAT_PROGRAM_TOO_OLD: StaticCauseDefinition = StaticCauseDefinition::new(
    "chat_program_too_old",
    "update",
    "The installed version of the program that runs the chat can't follow a moved folder.",
)
.with_values(&[StaticValueSpec::thing("program", "program").optional()]);

pub const TURN_RUNNING: StaticCauseDefinition =
    StaticCauseDefinition::new("turn_running", "wait", "The chat is answering right now.");

pub const WORK_RUNNING: StaticCauseDefinition = StaticCauseDefinition::new(
    "work_running",
    "wait",
    "Workers, lookups, reviews or hires are at work in the folder.",
)
.with_values(&[StaticValueSpec::new("count", ValueType::Count)]);

pub fn chat_moving() -> Cause {
    make(CHAT_MOVING)
}

pub fn chat_program_not_running(program: Option<&str>) -> Cause {
    with_program(make(CHAT_PROGRAM_NOT_RUNNING), program)
}

pub fn chat_program_too_old(program: Option<&str>) -> Cause {
    with_program(make(CHAT_PROGRAM_TOO_OLD), program)
}

pub fn turn_running() -> Cause {
    make(TURN_RUNNING)
}

pub fn work_running(count: u64) -> Cause {
    make(WORK_RUNNING).with_value("count", Value::count(count))
}

fn with_program(cause: Cause, program: Option<&str>) -> Cause {
    match program {
        Some(program) => cause.with_value("program", Value::thing(program)),
        None => cause,
    }
}
