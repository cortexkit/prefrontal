//! Decode provider consent outcomes when showing a previously resolved ask.
//! The wire decision enum determines which choices are offered; this table
//! records their meanings, not permission to offer additional choices.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Allowed,
    HandOff,
    Declined,
    Expired,
    NotPutToAnyone,
    Unrecognised,
}

pub const ALLOW_CONVERSATION: &str = "allow_conversation";
pub const ALLOW_ALWAYS: &str = "allow_always";
pub const DENY: &str = "deny";
pub const NO_ANSWER: &str = "no_answer";
pub const NOT_PUT_TO_ANYONE: &str = "not_put_to_anyone";
pub const ALLOW_CONVERSATION_LABEL: &str = "Allow for this conversation";
pub const ALLOW_ALWAYS_LABEL: &str = "Always allow";
pub const DENY_LABEL: &str = "Deny";

/// Decisions for browser origin grants, profile rebinds, login capture, stuck
/// profile clearing, and login import, followed by current and legacy computer
/// grants. `transfer:<browser>` matches a nonempty browser suffix, not a literal
/// browser name. The final two describe relay failures to obtain an answer,
/// rather than choices made by the person.
pub const DECISION_FIXTURE: &[(&str, Outcome)] = &[
    ("allow", Outcome::Allowed),
    (DENY, Outcome::Declined),
    ("clear", Outcome::Allowed),
    ("keep", Outcome::Declined),
    ("transfer:<browser>", Outcome::Allowed),
    ("hand_off", Outcome::HandOff),
    (ALLOW_CONVERSATION, Outcome::Allowed),
    (ALLOW_ALWAYS, Outcome::Allowed),
    ("allow_once", Outcome::Allowed),
    ("allow_10_minutes", Outcome::Allowed),
    (NO_ANSWER, Outcome::Expired),
    (NOT_PUT_TO_ANYONE, Outcome::NotPutToAnyone),
];

pub fn classify(answer: &str) -> Outcome {
    let word = match answer {
        ALLOW_CONVERSATION_LABEL => ALLOW_CONVERSATION,
        ALLOW_ALWAYS_LABEL => ALLOW_ALWAYS,
        DENY_LABEL => DENY,
        other => other,
    };
    DECISION_FIXTURE
        .iter()
        .find(|(pattern, _)| {
            if *pattern == "transfer:<browser>" {
                word.strip_prefix("transfer:")
                    .is_some_and(|browser| !browser.is_empty())
            } else {
                *pattern == word
            }
        })
        .map_or(Outcome::Unrecognised, |(_, outcome)| *outcome)
}
