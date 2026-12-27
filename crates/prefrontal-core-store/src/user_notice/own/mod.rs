//! Facts and English for notices that Agent Coordination files for the person.

use super::UserNoticeContent;
use prefrontal_core::causes::phrases::{self as p, clean, Text};
pub use prefrontal_core::causes::phrases::{Money, Names, Thing};

mod fonsos;
mod imports;
mod system;
pub use fonsos::*;
pub use imports::*;
pub use system::*;

#[cfg(any(test, feature = "test-support"))]
pub mod samples;
#[cfg(test)]
mod tests;

pub trait OwnNotice {
    fn content(&self) -> UserNoticeContent;
}

struct Line(String, Text);

impl Line {
    fn new(english: impl Into<String>, text: Text) -> Self {
        Self(english.into(), text)
    }

    fn joined(join: &str, separator: &str, mut lines: Vec<Self>) -> Self {
        if lines.len() == 1 {
            return lines.pop().unwrap();
        }
        let (english, words): (Vec<_>, Vec<_>) = lines.into_iter().map(|Self(a, b)| (a, b)).unzip();
        Self(english.join(separator), Text::joined(join, words))
    }

    fn paragraphs(lines: Vec<Self>) -> Self {
        Self::joined("paragraphs", "\n\n", lines)
    }

    fn sentences(lines: Vec<Self>) -> Self {
        Self::joined("sentences", " ", lines)
    }

    fn with_outside(self, outside: Option<&str>) -> Self {
        let Some(outside) = outside.map(|s| clean(s, 300)).filter(|s| !s.is_empty()) else {
            return self;
        };
        let written = Text::written(&outside);
        Self::paragraphs(vec![self, Self(outside, written)])
    }
}

fn content(severity: &str, title: Line, body: Option<Line>) -> UserNoticeContent {
    #[derive(serde::Serialize)]
    struct Words<'a> {
        title: &'a Text,
        #[serde(skip_serializing_if = "Option::is_none")]
        body: Option<&'a Text>,
    }
    let words = Words {
        title: &title.1,
        body: body.as_ref().map(|line| &line.1),
    };
    let words_json = if words.title.check().is_ok() && words.body.is_none_or(|b| b.check().is_ok())
    {
        serde_json::to_string(&words).ok()
    } else {
        None
    };
    UserNoticeContent {
        title: title.0,
        body: body.map(|line| line.0),
        severity: severity.into(),
        key: None,
        attachments: None,
        words_json,
    }
}

pub(crate) fn nonnegative(value: i64) -> u64 {
    value.max(0) as u64
}

fn counted_waiting(waiting: u64) -> String {
    if waiting == 1 {
        "The waiting message is kept".into()
    } else {
        format!("All {waiting} waiting messages are kept")
    }
}

fn names_english(names: &Names, and_last: bool, more_noun: &str) -> String {
    let more = names.total.saturating_sub(names.names.len());
    if more > 0 {
        format!("{} and {more} more{more_noun}", names.names.join(", "))
    } else if and_last && names.names.len() > 1 {
        let (last, first) = names.names.split_last().unwrap();
        format!("{} and {last}", first.join(", "))
    } else {
        names.names.join(", ")
    }
}
