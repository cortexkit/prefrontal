//! Facts and English for notices that Agent Coordination files for the person.

use super::UserNoticeContent;
use crate::local_time::dated_time;
use prefrontal_core::causes::phrases::{self as p, clean, forms, Text};
pub use prefrontal_core::causes::phrases::{Money, Names, Thing};

mod changes;
mod fonsos;
mod imports;
mod messages;
mod projects;
mod rooms;
mod system;
pub use changes::*;
pub use fonsos::*;
pub use imports::*;
pub use messages::*;
pub use projects::*;
pub(crate) use rooms::*;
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

fn moment(at: u64, now: i64) -> String {
    i64::try_from(at).map_or_else(|_| at.to_string(), |at| dated_time(at, now))
}

/// Whole minutes, at least one: nobody needs the seconds of a wait.
fn whole_minutes(ms: u64) -> u64 {
    (ms / 60_000).max(1) * 60_000
}

fn counted_waiting(waiting: u64) -> String {
    if waiting == 1 {
        "The waiting message is kept".into()
    } else {
        format!("All {} waiting messages are kept", forms::count(waiting))
    }
}
