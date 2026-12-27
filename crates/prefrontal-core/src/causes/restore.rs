use super::phrases::{forms, Names};
use cortexkit_causes::{Cause, StaticCauseDefinition, StaticValueSpec, Value, ValueType};

define_cause!(
    RESTORE_CUT_OFF,
    restore_cut_off,
    "other",
    "A restore stopped while it put the data in place."
);

pub const FONSO_NOT_MADE_HERE: StaticCauseDefinition = StaticCauseDefinition::new(
    "fonso_not_made_here",
    "other",
    "Fonsos that live on this computer would lose newer data to the backup.",
)
.with_values(&[StaticValueSpec::new("fonsos", ValueType::Names).optional()]);

/// The cause and its English for the terminal, for the Fonsos that live here.
pub fn fonso_not_made_here<'a>(names: impl IntoIterator<Item = &'a str>) -> (Cause, String) {
    let names: Vec<_> = names
        .into_iter()
        .filter(|name| !name.trim().is_empty())
        .collect();
    let cause = super::make(FONSO_NOT_MADE_HERE);
    if names.is_empty() {
        return (cause, "A Fonso that lives on this computer now would lose newer data with this backup, so nothing was changed. Bring the backup back on another computer, or move the Fonso to another computer first.".into());
    }
    let (live, them) = if names.len() == 1 {
        ("lives", "it")
    } else {
        ("live", "them")
    };
    let fonsos = Names::new(&names, names.len());
    let sentence = format!("{} {live} on this computer now and would lose newer data with this backup, so nothing was changed. Bring the backup back on another computer, or move {them} to another computer first.", forms::names(&fonsos));
    (cause.with_value("fonsos", fonsos.value()), sentence)
}

pub const WAKE_FONSOS: StaticCauseDefinition = StaticCauseDefinition::new(
    "wake_fonsos",
    "other",
    "Fonsos came back asleep and wait to be woken.",
)
.with_values(&[StaticValueSpec::new("count", ValueType::Count)]);

pub fn wake_fonsos(count: u64) -> Cause {
    super::make(WAKE_FONSOS).with_value("count", Value::count(count))
}
