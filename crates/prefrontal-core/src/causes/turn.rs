use cortexkit_causes::{Cause, StaticCauseDefinition, StaticValueSpec, Value, ValueType};

pub const TURN_FAILED: StaticCauseDefinition = StaticCauseDefinition::new(
    "turn_failed",
    "other",
    "The last answer ended with an error. The runner's own cause follows if it gave one.",
)
.with_values(&[StaticValueSpec::new("in_a_row", ValueType::Count)]);

pub fn turn_failed(in_a_row: u64) -> Cause {
    let cause = super::make(TURN_FAILED);
    cause.with_value("in_a_row", Value::count(in_a_row))
}
