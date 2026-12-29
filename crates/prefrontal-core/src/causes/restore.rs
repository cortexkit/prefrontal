use super::phrases::{forms, Names};
use cortexkit_causes::{Cause, StaticCauseDefinition, StaticValueSpec, Value, ValueType};

pub(in crate::causes) const ADMISSION_REASONS: &[&str] = &[
    "computer_replaced",
    "residence_pending",
    "replacement_summary_pending",
    "folder_not_approved",
    "restored_chat_pending",
    "restored_chat_missing",
];

pub const FONSO_ADMISSION_WAIT: StaticCauseDefinition = StaticCauseDefinition::new(
    "fonso_admission_wait",
    "other",
    "A Fonso can't take messages yet, because this computer was replaced by another one, is used again, or has its data from a backup. The reason says what is still missing.",
)
.with_values(&[StaticValueSpec::choice("reason", ADMISSION_REASONS)]);

pub fn fonso_admission_wait(reason: &str) -> Cause {
    super::make(FONSO_ADMISSION_WAIT).with_value("reason", Value::choice(reason))
}

pub fn admission_wait_text(reason: &str) -> &'static str {
    match reason {
        "computer_replaced" => "Another computer took this one's place, so messages are answered there.",
        "residence_pending" => "This computer's data was copied or restored, and CortexKit still has to confirm which Fonsos work here. Messages wait until then. Make sure that this computer is online. If it stays like this, check for updates.",
        "replacement_summary_pending" => "This computer is used again after another one had taken its place, and CortexKit is still finding out which work was cut off. Messages wait until then.",
        "folder_not_approved" => "The data comes from a backup, and the project's folder isn't approved on this computer yet. Approve it, or choose where the folder is now. Messages wait until then.",
        "restored_chat_pending" => "The data comes from a backup, and CortexKit is still checking the chat with the program that runs it. Messages wait until then.",
        "restored_chat_missing" => "There is no chat on this computer, and nobody can answer without one. Bring back a backup that has the chat, or hire a new Fonso for the work.",
        _ => "CortexKit is still checking the data on this computer. Messages wait until then.",
    }
}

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
