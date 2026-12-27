use cortexkit_causes::{Cause, StaticCauseDefinition, StaticValueSpec, Value, ValueType};

define_cause!(
    RESTORE_CUT_OFF,
    restore_cut_off,
    "other",
    "A restore stopped while it put the data in place."
);

define_cause!(
    FONSO_NOT_MADE_HERE,
    fonso_not_made_here,
    "other",
    "Fonsos that moved to this computer would lose their newer data to the backup."
);

pub const WAKE_FONSOS: StaticCauseDefinition = StaticCauseDefinition::new(
    "wake_fonsos",
    "other",
    "Fonsos came back asleep and wait to be woken.",
)
.with_values(&[StaticValueSpec::new("count", ValueType::Count)]);

pub fn wake_fonsos(count: u64) -> Cause {
    super::make(WAKE_FONSOS).with_value("count", Value::count(count))
}
