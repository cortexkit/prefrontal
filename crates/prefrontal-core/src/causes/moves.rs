use cortexkit_causes::{Cause, StaticCauseDefinition, StaticValueSpec, Value};

pub const MOVE_PART_MISSING: StaticCauseDefinition = StaticCauseDefinition::new(
    "move_part_missing",
    "settings",
    "A move to another computer ended, because a plugin that the Fonso needs can't be used on that computer.",
)
.with_values(&[
    StaticValueSpec::thing("module", "module"),
    StaticValueSpec::choice("problem", &["not_installed", "switched_off", "too_old", "not_running"]),
]);

pub fn move_part_missing(module: &str, name: &str, problem: &'static str) -> Cause {
    super::make(MOVE_PART_MISSING)
        .with_value("module", Value::thing_named(module, name))
        .with_value("problem", Value::choice(problem))
}
