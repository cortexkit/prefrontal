//! Core's check of one review reply against the capture it reviewed.

use std::collections::BTreeMap;

use crate::changed_text::{Capture, Delivery};

use super::ReviewReply;

/// What a reply is checked against: the capture, and the session attempt's
/// delivery of each review-eligible file in its filter. The delivery keys are
/// the files the session had to review.
pub struct CheckScope<'a> {
    pub capture: &'a Capture,
    pub delivery: &'a BTreeMap<String, Delivery>,
}

/// One reason a reply failed the check. `path` names the file it concerns;
/// a path outside the session's files is a failure that no file inherits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckFailure {
    pub path: String,
    pub problem: String,
}

impl std::fmt::Display for CheckFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.path, self.problem)
    }
}

/// Check `reply` against `scope`:
/// - every file the session had to review was delivered to it in full; a file
///   with an unread page fails, because its comments were never seen;
/// - each flag's path is one of those files, and its quote occurs verbatim at
///   the flag's line, inside the comment, prose or string span of an added or
///   changed line of a kept hunk. Multi-line quotes must stay in changed spans
///   on consecutive lines; continuation-line indentation may differ. Context
///   lines and the code before a trailing comment carry no span, so a quote
///   of them fails.
///
/// Clear comments carry no entry, so a delivered file with no flags is a
/// reviewed file with nothing to report.
pub fn check_review(reply: &ReviewReply, scope: &CheckScope<'_>) -> Vec<CheckFailure> {
    let mut failures = Vec::new();
    for (path, delivery) in scope.delivery {
        if *delivery != Delivery::Delivered {
            failures.push(CheckFailure {
                path: path.clone(),
                problem: "not every page of this file was read; page it with changed_text and reply again"
                    .into(),
            });
        }
    }
    for flag in &reply.flags {
        if let Err(problem) = quote_check(flag, scope) {
            failures.push(CheckFailure {
                path: flag.path.clone(),
                problem,
            });
        }
    }
    failures.sort_by(|a, b| a.path.cmp(&b.path).then(a.problem.cmp(&b.problem)));
    failures.dedup();
    failures
}

/// Whether `flag` quotes a reviewable span of its file; `Err` says why not.
pub(super) fn quote_check(flag: &super::Flag, scope: &CheckScope<'_>) -> Result<(), String> {
    if !scope.delivery.contains_key(&flag.path) {
        return Err(format!(
            "flag at line {} names a file this session does not review",
            flag.line
        ));
    }
    if scope.delivery.get(&flag.path) != Some(&Delivery::Delivered) {
        return Err(format!(
            "flag at line {} is in a file whose pages were not all delivered",
            flag.line
        ));
    }
    let quote = flag.quote.trim();
    if quote.is_empty() {
        return Err(format!("flag at line {} has an empty quote", flag.line));
    }
    let file = scope
        .capture
        .files
        .iter()
        .find(|f| f.path == flag.path)
        .ok_or_else(|| format!("flag at line {}: file is not in the capture", flag.line))?;
    if file.line(flag.line).is_none() {
        return Err(format!(
            "flag line {} is past the end of the file",
            flag.line
        ));
    }
    let in_span = quote.split('\n').enumerate().all(|(offset, quoted_line)| {
        let Some(number) = flag.line.checked_add(offset) else {
            return false;
        };
        let Some(line) = file.line(number) else {
            return false;
        };
        // Reviewers may re-indent a comment block, but each line must still
        // quote text inside its own changed span, never unchanged context.
        let quoted_line = if offset == 0 {
            quoted_line
        } else {
            quoted_line.trim_start()
        };
        file.hunks
            .iter()
            .flat_map(|h| h.spans.iter())
            .filter(|s| s.line == number)
            .any(|s| {
                let end = s.end.min(line.len());
                let start = s.start.min(end);
                String::from_utf8_lossy(&line[start..end]).contains(quoted_line)
            })
    });
    if in_span {
        Ok(())
    } else {
        Err(format!(
            "quote {:?} does not occur in an added or changed comment or prose span at line {}",
            quote, flag.line
        ))
    }
}
