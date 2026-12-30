use cortexkit_causes::{Cause, StaticCauseDefinition, StaticValueSpec, Value, ValueType};

define_cause!(
    SWITCH_CHECK_STALLED,
    switch_check_stalled,
    "wait",
    "The check of the Fonso's memory didn't finish within an hour. Nothing changed."
);

pub const SWITCH_NOT_ENOUGH_SPACE: StaticCauseDefinition = StaticCauseDefinition::new(
    "switch_not_enough_space",
    "disk",
    "The change of program needs more free disk space than this computer has. Nothing changed.",
)
.with_values(&[
    StaticValueSpec::new("needed", ValueType::Size).optional(),
    StaticValueSpec::new("free", ValueType::Size).optional(),
]);

pub fn switch_not_enough_space(needed: Option<u64>, free: Option<u64>) -> Cause {
    [("needed", needed), ("free", free)]
        .into_iter()
        .filter_map(|(name, bytes)| Some((name, bytes?)))
        .fold(
            super::make(SWITCH_NOT_ENOUGH_SPACE),
            |cause, (name, bytes)| cause.with_value(name, Value::size(bytes)),
        )
}

pub const SWITCH_PART_NOT_UNDERSTOOD: StaticCauseDefinition = StaticCauseDefinition::new(
    "switch_part_not_understood",
    "update",
    "A part of CortexKit gave an answer that this version can't read.",
)
.with_values(&[StaticValueSpec::thing("module", "module")]);

pub fn switch_part_not_understood(module: &str) -> Cause {
    let cause = super::make(SWITCH_PART_NOT_UNDERSTOOD);
    cause.with_value("module", Value::thing(module))
}

pub const SWITCH_PART_REFUSED: StaticCauseDefinition =
    StaticCauseDefinition::new("switch_part_refused", "other", "A part of CortexKit refused a step of the change. That part's own cause follows if it gave one.")
        .with_values(&[StaticValueSpec::thing("module", "module")]);

pub fn switch_part_refused(module: &str) -> Cause {
    let cause = super::make(SWITCH_PART_REFUSED);
    cause.with_value("module", Value::thing(module))
}

pub const SWITCH_PART_SILENT: StaticCauseDefinition = StaticCauseDefinition::new(
    "switch_part_silent",
    "connection",
    "A part of CortexKit gave no answer for ten minutes.",
)
.with_values(&[StaticValueSpec::thing("module", "module")]);

pub fn switch_part_silent(module: &str) -> Cause {
    let cause = super::make(SWITCH_PART_SILENT);
    cause.with_value("module", Value::thing(module))
}

define_cause!(
    SWITCH_SAVING_STALLED,
    switch_saving_stalled,
    "wait",
    "Saving the older messages made no progress for an hour. Nothing changed."
);
define_cause!(
    SWITCH_STOPPED,
    switch_stopped,
    "other",
    "The change of program stopped, and nothing more exact is known."
);
define_cause!(SWITCH_SUMMARY_STALLED, switch_summary_stalled, "wait", "The summary of the chat made no progress for an hour, so the change was given up. Nothing changed.");
pub const SWITCH_SUMMARY_SPEND_LIMIT: StaticCauseDefinition =
    StaticCauseDefinition::new("switch_summary_spend_limit", "limit", "The chat needed a summary before the change, and a spending limit is reached. Nothing changed.")
        .with_values(&[StaticValueSpec::new("resets", ValueType::Time).optional()]);

pub fn switch_summary_spend_limit(resets_at_ms: Option<u64>) -> Cause {
    let cause = super::make(SWITCH_SUMMARY_SPEND_LIMIT);
    match resets_at_ms {
        Some(resets) => cause.with_value("resets", Value::time(resets)),
        None => cause,
    }
}
define_cause!(
    SWITCH_TURN_PAUSED,
    switch_turn_paused,
    "wait",
    "The Fonso's turn is paused for another reason, and a change can only begin after a turn."
);
define_cause!(
    SWITCH_TURN_TOO_LONG,
    switch_turn_too_long,
    "wait",
    "The Fonso's turn was still running after 15 minutes, so the change was given up."
);
define_cause!(SWITCH_TURN_WAITS_FOR_LIMIT, switch_turn_waits_for_limit, "limit", "The Fonso's turn waits until its account's limit resets, and a change can only begin after a turn.");
define_cause!(
    SWITCH_TURN_WAITS_FOR_SIGN_IN,
    switch_turn_waits_for_sign_in,
    "sign_in",
    "The Fonso's turn waits until the person signs in to its model's account again."
);
define_cause!(
    SWITCH_TURN_WAITS_FOR_SPENDING,
    switch_turn_waits_for_spending,
    "limit",
    "The Fonso's turn waits for the person's answer about a spending limit."
);
