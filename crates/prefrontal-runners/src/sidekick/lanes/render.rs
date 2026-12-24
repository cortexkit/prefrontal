//! Deterministic rendering of a review call's reply text.

use crate::changed_text::{Capture, Disposition, Subject, UnmatchedPath};
use crate::sidekick::comment_output::{fits_budget, OutputBudget};

use super::{CoverageEntry, CoverageState, Flag, Incomplete, RouteExhaustion};

pub struct RenderInput<'a> {
    pub capture: Option<&'a Capture>,
    /// Reasons the reply is incomplete beyond the files' own coverage states.
    pub incomplete: &'a [String],
    pub subject_drift: &'a [String],
    pub unmatched: &'a [UnmatchedPath],
    pub dropped_flags: usize,
    pub unverified_flags: &'a [Flag],
    pub coverage: &'a [CoverageEntry],
    pub flags: &'a [Flag],
    pub budget: Option<&'a OutputBudget>,
}

pub(super) fn excluded_data_summary(sizes: impl Iterator<Item = u64>) -> Option<String> {
    let (count, bytes) = sizes.fold((0, 0u64), |(count, total), bytes| {
        (count + 1, total.saturating_add(bytes))
    });
    (count != 0).then(|| {
        format!(
            "Not reviewed: {count} generated or data files, {:.3} MB ({bytes} bytes).",
            bytes as f64 / 1_000_000.0,
        )
    })
}

/// Keep findings ahead of unfinished coverage so a clipped notice retains them.
pub fn render_review(input: &RenderInput<'_>) -> String {
    let mut head = vec![summary_line(
        input.capture,
        input.coverage,
        input.flags,
        input.dropped_flags,
    )];
    let data_files = input
        .capture
        .into_iter()
        .flat_map(|capture| &capture.files)
        .filter_map(|file| Some((file.path.as_str(), file.excluded_review_data_bytes?)))
        .collect::<std::collections::BTreeMap<_, _>>();
    head.extend(excluded_data_summary(data_files.values().copied()));
    let coverage = input
        .coverage
        .iter()
        .filter(|entry| !data_files.contains_key(entry.path.as_str()));
    let mut unfinished = Vec::new();
    if let Some(capture) = input
        .capture
        .filter(|capture| !capture.named_paths.is_empty())
    {
        head.extend(named_coverage_lines(
            capture,
            input.coverage,
            &data_files,
            &mut unfinished,
        ));
    } else {
        head.extend(coverage_lines(coverage, &mut unfinished));
    }
    if input.flags.is_empty() && input.dropped_flags == 0 {
        head.extend(compact_unfinished(std::mem::take(&mut unfinished)));
    }
    // A named path the subject doesn't change is already counted as unchanged
    // above, so only paths with no coverage line of their own are named here.
    let unmatched = input
        .unmatched
        .iter()
        .map(|entry| entry.path.as_str())
        .filter(|path| {
            !input
                .coverage
                .iter()
                .any(|entry| entry.path == *path && entry.state == CoverageState::NoChangesInRange)
        })
        .collect::<Vec<_>>();
    if !unmatched.is_empty() {
        head.push(format!("unmatched: {}", unmatched.join(", ")));
    }
    let mut incomplete = input.incomplete.to_vec();
    if input
        .coverage
        .iter()
        .any(|entry| entry.state == CoverageState::Incomplete(Incomplete::ReviewTooLarge))
    {
        incomplete.push("review too large; narrow the review with files".into());
    }
    if !incomplete.is_empty() {
        head.push(format!("incomplete: {}", incomplete.join("; ")));
    } else if input
        .coverage
        .iter()
        .any(|entry| matches!(entry.state, CoverageState::Incomplete(_)))
    {
        head.push("incomplete: some requested files were not reviewed.".into());
    }
    if !input.subject_drift.is_empty() {
        head.push(format!(
            "subject_drift: {}; the review used the captured bytes",
            input.subject_drift.join("; ")
        ));
    }
    if input.flags.is_empty()
        && input.dropped_flags == 0
        && (input
            .coverage
            .iter()
            .any(|entry| entry.state == CoverageState::Reviewed)
            || (!input.coverage.is_empty()
                && input
                    .coverage
                    .iter()
                    .all(|entry| matches!(entry.state, CoverageState::NotReviewed(_)))))
    {
        head.push("No findings.".into());
    }
    // Model notes can contradict the checked inventory or add a second coverage
    // total. TaskReport.notes retains them for sidekick's diagnostic trace, not
    // for a captured review's answer.
    let mut text = render_findings(head, input.flags, input.budget, "flags");
    let unverified = unverified_flag_lines(input.unverified_flags, input.dropped_flags);
    if !unverified.is_empty() {
        text.push('\n');
        text.push_str(&unverified.join("\n"));
    }
    for line in compact_unfinished(unfinished) {
        text.push('\n');
        text.push_str(&line);
    }
    text
}

/// Full coverage remains in TaskReport; notices need only a small path sample.
pub(super) fn compact_unfinished(mut lines: Vec<String>) -> Vec<String> {
    const SHOWN_PATHS: usize = 5;
    if lines.len() > SHOWN_PATHS {
        let count = lines.len();
        lines.truncate(SHOWN_PATHS);
        lines.insert(
            0,
            format!("{count} files were not finished. The first {SHOWN_PATHS}:"),
        );
    }
    lines
}

fn render_findings(
    head: Vec<String>,
    flags: &[Flag],
    budget: Option<&OutputBudget>,
    label: &str,
) -> String {
    let mut flags = flags.to_vec();
    flags.sort_by(|a, b| a.path.cmp(&b.path).then(a.line.cmp(&b.line)));
    let rendered_flags = flags.iter().map(flag_line).collect::<Vec<_>>();

    let assemble = |shown: usize| {
        let mut lines = head.clone();
        if !flags.is_empty() {
            lines.push(format!("{label} ({}):", flags.len()));
            lines.extend(rendered_flags[..shown].iter().cloned());
            if shown < flags.len() {
                let mut omitted = flags[shown..]
                    .iter()
                    .map(|f| f.path.as_str())
                    .collect::<Vec<_>>();
                omitted.dedup();
                lines.push(format!(
                    "{shown} of {} flags shown; omitted in: {}",
                    flags.len(),
                    omitted.join(", ")
                ));
            }
        }
        lines.join("\n")
    };
    let Some(budget) = budget else {
        return assemble(flags.len());
    };
    let mut shown = flags.len().min(budget.findings.unwrap_or(usize::MAX));
    while shown > 0 && !fits_budget(&assemble(shown), budget) {
        shown -= 1;
    }
    assemble(shown)
}

/// The first line: what was reviewed, where, how many files and how many flags.
/// Without a capture there is nothing to count, so only that fact is stated.
fn summary_line(
    capture: Option<&Capture>,
    coverage: &[CoverageEntry],
    flags: &[Flag],
    unverified: usize,
) -> String {
    let Some(c) = capture else {
        return "Comment review: no changes were captured.".into();
    };
    let kind = match &c.subject {
        Subject::Staged => "the staged changes".to_owned(),
        Subject::Uncommitted => "the uncommitted changes".to_owned(),
        Subject::Commit { revision, .. } => format!("commit {}", short_revision(revision)),
        Subject::Range { from, to, .. } => {
            format!("range {}..{}", short_revision(from), short_revision(to))
        }
        Subject::Files { revision: None } => "the named files".to_owned(),
        Subject::Files {
            revision: Some(rev),
        } => format!("the named files at {rev}"),
    };
    let repo = c.repository.toplevel.display();
    let reviewed = coverage
        .iter()
        .filter(|entry| {
            matches!(entry.state, CoverageState::Reviewed)
                && (c.named_paths.is_empty() || c.named_paths.contains(&entry.path))
        })
        .count();
    // With no file reviewed and some left unfinished, "nothing flagged" would
    // read as a clean review, so say plainly that nothing was checked.
    let unfinished = coverage
        .iter()
        .any(|entry| matches!(entry.state, CoverageState::Incomplete(_)));
    let flagged = match (flags.len(), unverified) {
        (0, n) if n > 0 => format!("{n} unverified"),
        (n, u) if u > 0 => format!("{n} flagged, {u} unverified"),
        (0, _) if reviewed == 0 && unfinished => "so nothing was checked".to_owned(),
        (0, _) => "nothing flagged".to_owned(),
        (n, _) => format!("{n} flagged"),
    };
    if c.named_paths.is_empty() {
        format!(
            "Comment review of {kind} in {repo}: {reviewed} {} reviewed, {flagged}.",
            file_word(reviewed),
        )
    } else {
        format!(
            "Comment review of {kind} in {repo}: Reviewed {reviewed} of {} named files, {flagged}.",
            c.named_paths.len(),
        )
    }
}

const STRING_OR_HEREDOC_BODY_ONLY: &str = "changed lines are only inside strings or heredocs";

fn named_coverage_lines(
    capture: &Capture,
    coverage: &[CoverageEntry],
    data_files: &std::collections::BTreeMap<&str, u64>,
    unfinished: &mut Vec<String>,
) -> Vec<String> {
    // A directory can expand to hundreds of unchanged paths. Keep a short
    // selection readable without pushing genuine review gaps out of the notice.
    let unchanged = capture
        .named_paths
        .iter()
        .filter(|path| {
            coverage
                .iter()
                .any(|entry| &entry.path == *path && entry.state == CoverageState::NoChangesInRange)
        })
        .map(String::as_str)
        .collect::<Vec<_>>();
    let mut lines = Vec::new();
    if unchanged.len() > 5 || unchanged.iter().map(|s| s.len()).sum::<usize>() > 240 {
        let n = unchanged.len();
        lines.push(format!("Skipped {n} unchanged {}.", file_word(n)));
    } else if !unchanged.is_empty() {
        let reason = if matches!(&capture.subject, Subject::Commit { .. }) {
            "not changed in this commit"
        } else {
            "no changes in the range"
        };
        lines.push(format!("Not reviewed, {reason}: {}", unchanged.join(", ")));
    }
    lines.extend(capture.named_paths.iter().filter_map(|path| {
        if data_files.contains_key(path.as_str()) {
            return None;
        }
        let state = coverage
            .iter()
            .find(|entry| &entry.path == path)
            .map(|entry| &entry.state)
            .unwrap_or(&CoverageState::Incomplete(Incomplete::NotReached));
        let reason = match state {
            CoverageState::Reviewed | CoverageState::NoChangesInRange => return None,
            CoverageState::NotReviewed(disposition) => match disposition {
                Disposition::NoCommentOrProseChange => "no changed comments or prose in the range",
                Disposition::StringOrHeredocBodyOnly => STRING_OR_HEREDOC_BODY_ONLY,
                Disposition::Binary => "unreadable or binary",
                Disposition::Deleted => "deleted in the range; no readable comments remain",
                Disposition::Generated => "generated file excluded from comment review",
                Disposition::LockOrData => "lock or data file excluded from comment review",
                Disposition::UnsupportedType => "file type not supported by comment review",
                Disposition::OutsidePathsLimit => {
                    "not reached: outside the captured path selection"
                }
                Disposition::HasCommentOrProseHunks => "not reached",
            },
            CoverageState::Incomplete(why) => {
                unfinished.push(format!("Not reviewed: {path}: {}", incomplete_reason(why)));
                return None;
            }
        };
        Some(format!("Not reviewed: {path}: {reason}"))
    }));
    lines
}

/// The refusal code of a review task that ran out of routes before checking any file.
pub(super) const ROUTES_EXHAUSTED_CODE: &str = "review_routes_exhausted";

/// A refusal when every unfinished file ran out of routes and none was reviewed.
/// The retry time is the earliest one routing named across those files.
pub(super) fn routes_exhausted_refusal(
    coverage: &[CoverageEntry],
    terminal_failure: Option<&str>,
) -> Option<String> {
    if coverage
        .iter()
        .any(|entry| entry.state == CoverageState::Reviewed)
    {
        return None;
    }
    let mut unfinished = Vec::new();
    for entry in coverage {
        if let CoverageState::Incomplete(why) = &entry.state {
            let Incomplete::RoutesExhausted(exhaustion) = why else {
                return None;
            };
            unfinished.push((entry.path.as_str(), exhaustion));
        }
    }
    if unfinished.is_empty() {
        return None;
    }
    let earliest = unfinished
        .iter()
        .filter_map(|(_, exhaustion)| exhaustion.retry_at_ms)
        .min();
    let files = unfinished
        .iter()
        .map(|(path, _)| *path)
        .collect::<Vec<_>>()
        .join(", ");
    let opening = if unfinished
        .iter()
        .any(|(_, exhaustion)| exhaustion.last_attempt_failure.is_some())
    {
        "No file was checked: every model attempt failed, so this is not a pass."
    } else {
        "No file was checked: no model could take this review, so this is not a pass."
    };
    let mut reason = match earliest {
        Some(at) => format!(
            "{opening} Retry the review after {}, the earliest time routing named. Files not checked: {files}.",
            retry_time(at)
        ),
        None => format!(
            "{opening} Routing named no retry time, so retry the review later. Files not checked: {files}."
        ),
    };
    let mut shown = std::collections::BTreeSet::new();
    for (_, exhaustion) in unfinished {
        if let Some(cause) = route_exhaustion_cause(exhaustion) {
            if shown.insert(cause) {
                reason.push_str(cause.0);
                reason.push_str(cause.1);
            }
        }
    }
    if let Some(why) = terminal_failure {
        reason.push_str(" Final failure: ");
        reason.push_str(why);
    }
    Some(reason)
}

fn route_exhaustion_cause(exhaustion: &RouteExhaustion) -> Option<(&'static str, &str)> {
    if let Some(why) = &exhaustion.last_attempt_failure {
        Some((" Last model failure: ", why))
    } else {
        exhaustion
            .routing_reason
            .as_deref()
            .map(|why| (" Routing's reason: ", why))
    }
}

pub(super) fn lane_routes_exhausted(exhaustion: &RouteExhaustion, attempts: &[String]) -> String {
    let mut reason = if exhaustion.last_attempt_failure.is_some() {
        "Not settled: every model attempt failed.".to_owned()
    } else {
        "Not settled: no model could take this request.".to_owned()
    };
    if let Some((label, why)) = route_exhaustion_cause(exhaustion) {
        reason.push_str(label);
        reason.push_str(why);
    }
    if let Some(at) = exhaustion.retry_at_ms {
        reason.push_str(&format!(
            " Retry after {}, the earliest time routing named.",
            retry_time(at)
        ));
    }
    if !attempts.is_empty() {
        reason.push(' ');
        reason.push_str(&attempts.join("; "));
    }
    reason
}

/// A routing time in Unix milliseconds as a UTC timestamp, to the second.
fn retry_time(at_ms: u64) -> String {
    i64::try_from(at_ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| format!("{at_ms} ms since the Unix epoch"))
}

pub(super) fn incomplete_reason(why: &Incomplete) -> std::borrow::Cow<'static, str> {
    std::borrow::Cow::Borrowed(match why {
        Incomplete::CaptureLimit => {
            "over budget: the file is too large to review in one pass; ask for it on its own"
        }
        Incomplete::Deadline => "not reached: the review ran out of time",
        Incomplete::RoutesExhausted(exhaustion) => {
            let opening = if exhaustion.last_attempt_failure.is_some() {
                "failed: every model attempt failed"
            } else {
                "not reached: no model could take the review"
            };
            let mut reason = match exhaustion.retry_at_ms {
                Some(at) => format!(
                    "{opening}; this file was not checked, so retry the review after {}",
                    retry_time(at)
                ),
                None => format!("{opening}; this file was not checked, so retry the review later"),
            };
            if let Some((label, why)) = route_exhaustion_cause(exhaustion) {
                reason.push_str(label);
                reason.push_str(why);
            }
            return std::borrow::Cow::Owned(reason);
        }
        Incomplete::CheckFailed {
            routes_tried,
            last_reply,
        } => {
            let reason = match last_reply {
                Some(reply) => format!(
                    "no model returned a review ({routes_tried} tried); the last, {}, replied: \"{}\"",
                    reply.model, reply.opening
                ),
                None => format!("no model returned a review ({routes_tried} tried)"),
            };
            return std::borrow::Cow::Owned(reason);
        }
        Incomplete::NotReached => "not reached: the reader stopped before completing this file",
        Incomplete::Unreadable => "unreadable: the path was not present in the captured subject",
        Incomplete::ReviewTooLarge => "over budget: review too large; narrow the review with files",
    })
}

/// Cut a full or long abbreviated commit id to 9 hex characters. Anything else
/// (a branch name, `HEAD~1`, a short id) is shown exactly as the caller wrote it.
pub(super) fn short_revision(revision: &str) -> &str {
    if revision.len() >= 12 && revision.bytes().all(|b| b.is_ascii_hexdigit()) {
        &revision[..9]
    } else {
        revision
    }
}

fn file_word(count: usize) -> &'static str {
    if count == 1 {
        "file"
    } else {
        "files"
    }
}

fn coverage_lines<'a>(
    coverage: impl Iterator<Item = &'a CoverageEntry> + Clone,
    unfinished: &mut Vec<String>,
) -> Vec<String> {
    let count =
        |want: fn(&CoverageState) -> bool| coverage.clone().filter(|c| want(&c.state)).count();
    let mut lines = Vec::new();
    let mut skipped = Vec::new();
    for (n, describe) in [
        (
            count(|s| {
                matches!(
                    s,
                    CoverageState::NotReviewed(Disposition::OutsidePathsLimit)
                )
            }),
            (|n: usize| format!("{n} {} outside the files you named", file_word(n)))
                as fn(usize) -> String,
        ),
        (
            count(|s| {
                matches!(
                    s,
                    CoverageState::NotReviewed(Disposition::NoCommentOrProseChange)
                )
            }),
            |n| format!("{n} {} with no comment or prose change", file_word(n)),
        ),
        (
            count(|s| {
                matches!(
                    s,
                    CoverageState::NotReviewed(Disposition::StringOrHeredocBodyOnly)
                )
            }),
            |n| format!("{n} {} ({STRING_OR_HEREDOC_BODY_ONLY})", file_word(n)),
        ),
        (
            count(|s| matches!(s, CoverageState::NotReviewed(Disposition::Binary))),
            |n| format!("{n} binary or unreadable {}", file_word(n)),
        ),
        (
            count(|s| matches!(s, CoverageState::NotReviewed(Disposition::Deleted))),
            |n| format!("{n} deleted {}", file_word(n)),
        ),
        (
            count(|s| {
                matches!(
                    s,
                    CoverageState::NotReviewed(Disposition::Generated | Disposition::LockOrData)
                )
            }),
            |n| format!("{n} generated, lock or data {}", file_word(n)),
        ),
        (
            // Name these apart: their comments may have changed, so the caller
            // must read them itself.
            count(|s| matches!(s, CoverageState::NotReviewed(Disposition::UnsupportedType))),
            |n| {
                format!(
                    "{n} {} in a language whose comments the review can't find (read it yourself)",
                    file_word(n)
                )
            },
        ),
    ] {
        if n > 0 {
            skipped.push(describe(n));
        }
    }
    if !skipped.is_empty() {
        lines.push(format!("Not reviewed: {}.", join_phrases(&skipped)));
    }
    for entry in coverage {
        if let CoverageState::Incomplete(why) = &entry.state {
            let reason = match why {
                Incomplete::CaptureLimit => {
                    "the file is too large to review in one pass; ask for it on its own"
                }
                Incomplete::Deadline => "the review ran out of time",
                Incomplete::ReviewTooLarge => "review too large; narrow the review with files",
                Incomplete::NotReached
                | Incomplete::Unreadable
                | Incomplete::CheckFailed { .. }
                | Incomplete::RoutesExhausted(_) => {
                    unfinished.push(format!(
                        "Not finished: {}: {}",
                        entry.path,
                        incomplete_reason(why)
                    ));
                    continue;
                }
            };
            unfinished.push(format!("Not finished: {}: {reason}", entry.path));
        }
    }
    lines
}

fn join_phrases(phrases: &[String]) -> String {
    match phrases {
        [] => String::new(),
        [only] => only.clone(),
        [first, second] => format!("{first} and {second}"),
        many => format!(
            "{}, and {}",
            many[..many.len() - 1].join(", "),
            many.last().unwrap()
        ),
    }
}

#[cfg(test)]
mod tests;

pub(super) fn flag_line(flag: &Flag) -> String {
    let mut line = format!(
        "- {}:{}: \"{}\" - {}",
        flag.path,
        flag.line,
        flag.quote.trim(),
        flag.reason.trim()
    );
    if !flag.suggestion.trim().is_empty() {
        line.push_str(&format!(" Suggestion: {}", flag.suggestion.trim()));
    }
    line
}

pub(super) fn unverified_flag_lines(flags: &[Flag], total: usize) -> Vec<String> {
    if total == 0 {
        return Vec::new();
    }
    let mut lines = vec!["Unverified flags (the reviewer's quote doesn't match the changed comment text, so check the location yourself):".into()];
    let mut flags = flags.to_vec();
    flags.sort_by(|a, b| a.path.cmp(&b.path).then(a.line.cmp(&b.line)));
    for flag in &mut flags {
        let mut chars = flag.quote.trim().chars();
        let mut quote = chars.by_ref().take(160).collect::<String>();
        if chars.next().is_some() {
            quote.push('…');
        }
        flag.quote = quote;
        lines.push(flag_line(flag));
    }
    let omitted = total.saturating_sub(flags.len());
    if omitted > 0 {
        lines.push(format!("… and {omitted} more unverified flags not shown."));
    }
    lines
}
