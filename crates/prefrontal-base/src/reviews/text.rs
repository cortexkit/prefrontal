//! Every string a model reads from reviews: the `review` tool's description
//! and argument descriptions, its refusals, and the messages core sends the
//! review's agent. Each is kept here, in one place, and pinned by a test.

pub const TOOL_DESCRIPTION: &str = "Read and answer reviews: notes the user pinned to a file, a diff or a text ask attachment, each with its own thread and a state (open, done or won't fix).
- read: with `review`, that review's notes and threads, open notes first. Without it, your reviews that still have open notes.
- reply: answer one note. Add `state` to mark it done, won't fix (`reason` required) or open again.
- round: you made a new version of the reviewed file, attachment or diff. Give its `version` (the file or attachment's sha256, or the diff's new head commit) so the user sees what changed since their notes.
- request: ask the user to review a file or a diff you made. This files an ask: the user is notified, and their verdict and notes come back to you as the ask's answer. Its ask carries only the verdict. When the file has open questions for the user, file an ask form with the file attached instead, the verdict first and then one question per open question, so the user answers them in the ask.
Each note quotes the exact text it is about. Read the file, attachment or diff yourself for context. Either side can reopen a note.";

pub const ARG_ACTION: &str = "read, reply, round or request.";
pub const ARG_REVIEW: &str = "The review id, from a review message or an earlier read.";
pub const ARG_NOTE: &str = "reply only: the id of the note you are answering.";
pub const ARG_TEXT: &str =
    "reply: your answer. request: the question the user sees, such as what you want checked.";
pub const ARG_STATE: &str = "reply only: done, wont_fix or open.";
pub const ARG_REASON: &str = "Why the note won't be fixed. Required with state wont_fix.";
pub const ARG_VERSION: &str =
    "round only: the new file or attachment's sha256, or the diff's new head commit.";
pub const ARG_SUBJECT: &str = "request only: {\"kind\": \"file\", \"path\"} or {\"kind\": \"diff\", \"base\", \"head\", \"files\": [{\"path\", \"confidence\", \"reason\"}]}, with absolute paths. confidence is low, medium or high; reason is one line on why.";
pub const ARG_OPTIONS: &str = "request only: the verdicts the user picks from. Defaults to [\"Approve\", \"Request changes\"].";
pub const ARG_DEFAULT_DECISION: &str = "request only: the verdict used if the user doesn't answer; one of options. Defaults to the last option.";

/// The verdicts a review request offers when the agent names none.
pub const DEFAULT_OPTIONS: [&str; 2] = ["Approve", "Request changes"];

pub fn not_party(review: &str) -> String {
    format!("You aren't part of review {review}, so nothing was read or changed.")
}

pub fn review_not_found(review: &str) -> String {
    format!("No review {review} exists.")
}

pub fn note_not_found(review: &str, note: &str) -> String {
    format!("Review {review} has no note {note}.")
}

pub const REASON_REQUIRED: &str =
    "A wont_fix mark needs a reason: say why this note won't be fixed. Nothing was saved.";

pub const INVALID_STATE: &str = "state must be done, wont_fix or open. Nothing was saved.";

pub fn too_large(field: &str, size: usize, limit: usize) -> String {
    format!("{field} is {size} bytes; the limit is {limit} bytes. Nothing was saved.")
}

pub const INVALID_SUBJECT: &str = "subject must be {\"kind\": \"file\", \"path\"} or {\"kind\": \"diff\", \"base\", \"head\", \"files\"}, with absolute paths. Nothing was filed.";

pub fn file_unreadable(path: &str) -> String {
    format!("{path} can't be read, so no review was filed.")
}

pub fn diff_range_unknown(base: &str, head: &str) -> String {
    format!("{base}..{head} isn't a commit range in this repository, so no review was filed.")
}

pub const INVALID_DEFAULT: &str = "default_decision must be one of options. Nothing was filed.";

/// The refusal for a call from a worker's route. Workers do not receive the
/// `review` tool.
pub const WORKER_ROUTE: &str = "Workers have no review tool.";

/// One note's label in a round message.
pub fn kind_label(kind: &str) -> &'static str {
    match kind {
        "question" => "Question",
        "change" => "Change",
        "finding" => "Finding",
        _ => "Comment",
    }
}

/// The header of a round on a file.
pub fn file_round_header(
    review: &str,
    file_name: &str,
    path: &str,
    version: &str,
    notes: usize,
) -> String {
    let short: String = version.chars().take(12).collect();
    format!("Review {review} of [{file_name}]({path}) (version {short}, {notes} notes)")
}

/// Name the document and its source ask without letting either quoted value
/// introduce wake markup. Questions use the same cut as ask summaries.
pub fn artifact_round_header(
    review: &str,
    title: &str,
    version: &str,
    notes: usize,
    ask: &str,
    question: &str,
) -> String {
    use prefrontal_core::wakes::render::sanitize_wake_value;
    let title = sanitize_wake_value(title);
    let question = sanitize_wake_value(&prefrontal_core::wakes::render::truncate_wake_question(
        question,
    ));
    let short: String = version.chars().take(12).collect();
    format!("Review {review} of the attachment \"{title}\" (version {short}, {notes} notes), from your ask {ask}: \"{question}\"")
}

/// The header of a round on a diff.
pub fn diff_round_header(
    review: &str,
    repository: &str,
    base: &str,
    head: &str,
    notes: usize,
) -> String {
    let base: String = base.chars().take(9).collect();
    let head: String = head.chars().take(9).collect();
    format!("Review {review} of {repository} {base}..{head} ({notes} notes)")
}

/// "line N" for one line and "lines N–M" for a range.
pub fn lines(start: i64, end: i64) -> String {
    if start == end {
        format!("line {start}")
    } else {
        format!("lines {start}–{end}")
    }
}

/// Where a note on a file points.
pub fn file_anchor(start: i64, end: i64) -> String {
    format!("on {}", lines(start, end))
}

/// Where a note on a diff points.
pub fn diff_anchor(path: &str, start: i64, end: i64, side: &str) -> String {
    format!("on {path} {} ({side})", lines(start, end))
}

pub const WHOLE_DOCUMENT: &str = "on the whole document";

/// The longest quote a message shows whole. A longer one is cut in the
/// middle with `…`; nothing else in a message is ever cut.
pub const QUOTE_MAX_CHARS: usize = 300;

pub fn quote(exact: &str) -> String {
    let count = exact.chars().count();
    if count <= QUOTE_MAX_CHARS {
        return exact.to_string();
    }
    let head = QUOTE_MAX_CHARS / 2;
    let tail = QUOTE_MAX_CHARS - head - 1;
    let start: String = exact.chars().take(head).collect();
    let end: String = exact.chars().skip(count - tail).collect();
    format!("{start}…{end}")
}

/// The first line of one note: `[n1] Question on lines 3–5: "quote"`, or
/// `[n3] Comment on the whole document:` for a note with no anchor.
pub fn note_line(note: &str, kind: &str, anchor: Option<(&str, &str)>) -> String {
    match anchor {
        Some((place, exact)) => format!(
            "[{note}] {} {place}: \"{}\"",
            kind_label(kind),
            quote(exact)
        ),
        None => format!("[{note}] {} {WHOLE_DOCUMENT}:", kind_label(kind)),
    }
}

pub fn replace_with(replacement: &str) -> String {
    format!("Replace with: \"{replacement}\"")
}

pub const DELETE_IT: &str = "Delete it.";

pub const NO_REVIEW_TOOL: &str = "This session has no review tool yet, so you can't reply to these notes here. Act on them, then tell the user in chat what you changed.";

pub fn round_footer(review: &str, has_review_tool: bool) -> String {
    if !has_review_tool {
        return NO_REVIEW_TOOL.to_string();
    }
    format!(
        "Answer each note with review(action=\"reply\", review=\"{review}\", note=\"<note id>\", text=\"…\")."
    )
}

/// Heads the single agent message that carries several things the person sent at once in a review.
pub fn user_sent_together(review: &str, file_name: &str) -> String {
    format!(
        "The user sent the following together on review {review} ({file_name}). Read every part before you answer."
    )
}

pub fn user_replied(note: &str, review: &str, file_name: &str, text: &str) -> String {
    format!("The user replied on note {note} of review {review} ({file_name}):\n{text}")
}

pub fn user_marked_done(note: &str, review: &str) -> String {
    format!("The user marked note {note} of review {review} done.")
}

pub fn user_reopened(note: &str, review: &str) -> String {
    format!("The user reopened note {note} of review {review}.")
}

pub fn user_marked_wont_fix(note: &str, review: &str, reason: &str) -> String {
    format!("The user marked note {note} of review {review} won't fix: {reason}")
}

pub fn verdict(option: &str) -> String {
    format!("Verdict: {option}.")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn artifact_header_quotes_values_and_cuts_the_question() {
        assert_eq!(artifact_round_header("rv_1", "<Design>\n\"notes\"`", "0123456789abcdef", 1,
            "ask_design", "Is <this>\r\n\"ready\"?"),
            "Review rv_1 of the attachment \"‹Design> 'notes''\" (version 0123456789ab, 1 notes), from your ask ask_design: \"Is ‹this> 'ready'?\"");
        assert_eq!(artifact_round_header("rv_1", "notes.md", "0123456789abcdef", 0,
            "ask_design", &"x".repeat(161)),
            format!("Review rv_1 of the attachment \"notes.md\" (version 0123456789ab, 0 notes), from your ask ask_design: \"{}...\"", "x".repeat(157)));
    }

    #[test]
    fn review_tool_text_is_pinned() {
        assert!(TOOL_DESCRIPTION.starts_with("Read and answer reviews: notes the user pinned"));
        assert!(TOOL_DESCRIPTION.ends_with("Either side can reopen a note."));
        assert_eq!(TOOL_DESCRIPTION.lines().count(), 6);
        assert_eq!(ARG_ACTION, "read, reply, round or request.");
        assert_eq!(ARG_STATE, "reply only: done, wont_fix or open.");
        assert_eq!(
            not_party("rv_1"),
            "You aren't part of review rv_1, so nothing was read or changed."
        );
        assert_eq!(review_not_found("rv_1"), "No review rv_1 exists.");
        assert_eq!(note_not_found("rv_1", "n9"), "Review rv_1 has no note n9.");
        assert_eq!(
            too_large("text", 9000, 8192),
            "text is 9000 bytes; the limit is 8192 bytes. Nothing was saved."
        );
        assert_eq!(
            file_unreadable("/a/b.md"),
            "/a/b.md can't be read, so no review was filed."
        );
        assert_eq!(
            diff_range_unknown("aaa", "bbb"),
            "aaa..bbb isn't a commit range in this repository, so no review was filed."
        );
        assert_eq!(
            INVALID_DEFAULT,
            "default_decision must be one of options. Nothing was filed."
        );
    }

    #[test]
    fn message_pieces_read_as_written() {
        assert_eq!(
            file_round_header("rv_1", "plan.md", "/p/plan.md", "0123456789abcdef", 3),
            "Review rv_1 of [plan.md](/p/plan.md) (version 0123456789ab, 3 notes)"
        );
        assert_eq!(
            diff_round_header("rv_2", "repo", "0123456789", "abcdefabcd", 1),
            "Review rv_2 of repo 012345678..abcdefabc (1 notes)"
        );
        assert_eq!(file_anchor(4, 4), "on line 4");
        assert_eq!(file_anchor(4, 6), "on lines 4–6");
        assert_eq!(
            diff_anchor("src/a.rs", 2, 3, "new"),
            "on src/a.rs lines 2–3 (new)"
        );
        assert_eq!(
            note_line("n1", "question", Some(("on lines 3–5", "abc"))),
            "[n1] Question on lines 3–5: \"abc\""
        );
        assert_eq!(
            note_line("n3", "comment", None),
            "[n3] Comment on the whole document:"
        );
        let long = "x".repeat(150) + &"y".repeat(400);
        let cut = quote(&long);
        assert_eq!(cut.chars().count(), QUOTE_MAX_CHARS);
        assert!(cut.starts_with(&"x".repeat(150)));
        assert!(cut.contains('…'));
        assert_eq!(quote("short"), "short");
        assert_eq!(
            round_footer("rv_1", true),
            "Answer each note with review(action=\"reply\", review=\"rv_1\", note=\"<note id>\", text=\"…\")."
        );
        assert_eq!(
            round_footer("rv_1", false),
            "This session has no review tool yet, so you can't reply to these notes here. Act on them, then tell the user in chat what you changed."
        );
        assert_eq!(
            user_replied("n1", "rv_1", "plan.md", "ok"),
            "The user replied on note n1 of review rv_1 (plan.md):\nok"
        );
        assert_eq!(
            user_marked_wont_fix("n1", "rv_1", "out of scope"),
            "The user marked note n1 of review rv_1 won't fix: out of scope"
        );
        assert_eq!(verdict("Approve"), "Verdict: Approve.");
    }
}
