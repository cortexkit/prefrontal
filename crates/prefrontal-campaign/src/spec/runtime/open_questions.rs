//! Spec open questions.

use super::*;

const SPEC_REFIRE_CLOSURE_LINE_PREFIX: &str = "ruling: closed by chair rulings (refire ";

pub fn open_question_list_item_text(line: &str) -> Option<&str> {
    let trimmed = line.trim_start();
    let marker = trimmed.as_bytes().first().copied()? as char;
    if matches!(marker, '-' | '*' | '+') {
        let remainder = &trimmed[1..];
        if remainder.as_bytes().first() == Some(&(marker as u8)) {
            return None;
        }
        if (marker == '*' || marker == '+')
            && !remainder.chars().next().is_some_and(char::is_whitespace)
        {
            return None;
        }
        let question = remainder.trim_start();
        if question.is_empty() {
            return None;
        }
        if open_question_field_value_start(trimmed, &OPEN_QUESTION_FIELD_NAMES).is_some() {
            return None;
        }
        return Some(question);
    }
    let digits = trimmed.bytes().take_while(u8::is_ascii_digit).count();
    if digits > 0 {
        let after_digits = &trimmed[digits..];
        let punct = after_digits.as_bytes().first().copied()? as char;
        if !matches!(punct, '.' | ')') {
            return None;
        }
        let rest = &after_digits[1..];
        if !rest.chars().next().is_some_and(char::is_whitespace) {
            return None;
        }
        let question = rest.trim_start();
        if question.is_empty() {
            return None;
        }
        if open_question_field_value_start(trimmed, &OPEN_QUESTION_FIELD_NAMES).is_some() {
            return None;
        }
        return Some(question);
    }
    None
}

const OPEN_QUESTION_FIELD_NAMES: [&str; 4] = ["answer", "answered", "resolution", "ruling"];

/// Whether the text only says that nothing is open: "none" or "n/a", alone on its line or
/// followed by a full stop, a dash or a bracket. A question can begin with the same word, such
/// as "None of these fits, which one?", and dropping it would let a draft go on unanswered.
pub fn is_open_question_placeholder(question: &str) -> bool {
    const EMPHASIS: [char; 4] = ['*', '_', '`', '~'];
    if question.contains('?') {
        return false;
    }
    let line = question.trim_start().lines().next().unwrap_or_default();
    let line = line
        .trim_start_matches(|character: char| !character.is_alphanumeric() && character != '/')
        .to_ascii_lowercase();
    ["none", "n/a"].into_iter().any(|word| {
        line.strip_prefix(word).is_some_and(|rest| {
            rest.trim_start_matches(|character: char| {
                character.is_whitespace() || EMPHASIS.contains(&character)
            })
            .chars()
            .next()
            .is_none_or(|next| matches!(next, '.' | '-' | '–' | '—' | '(' | ')' | '[' | ']'))
        })
    })
}

pub fn open_question_record_field_values(item: &str, names: &[&str]) -> Vec<String> {
    item.lines()
        .filter_map(|line| {
            let start = open_question_field_value_start(line, names)?;
            let value = line[start..]
                .to_ascii_lowercase()
                .replace(['"', '\'', '*'], "");
            Some(
                value
                    .split([';', ','])
                    .next()
                    .unwrap_or_default()
                    .trim_matches(|character: char| {
                        character.is_whitespace()
                            || matches!(character, '`' | '_' | '{' | '}' | '[' | ']')
                    })
                    .to_string(),
            )
        })
        .collect()
}

pub fn open_question_field_is_resolved(value: &str) -> bool {
    !value.is_empty()
        && !matches!(
            value,
            "pending" | "tbd" | "unknown" | "unresolved" | "open" | "none" | "n/a" | "?"
        )
}

pub fn open_question_field_closes_question(value: &str) -> bool {
    let value = value.trim_end_matches('.');
    matches!(value, "closed" | "withdrawn" | "dropped")
        || ["closed by ", "withdrawn by "].into_iter().any(|prefix| {
            value
                .strip_prefix(prefix)
                .and_then(|rest| rest.strip_suffix(" ruling"))
                .is_some_and(|owner| !owner.trim().is_empty())
        })
}

fn open_question_line_is_refire_closure(line: &str) -> bool {
    line.trim_start()
        .strip_prefix(SPEC_REFIRE_CLOSURE_LINE_PREFIX)
        .and_then(|rest| rest.strip_suffix(')'))
        .is_some_and(|number| {
            number
                .parse::<usize>()
                .is_ok_and(|ordinal| ordinal.to_string() == number)
        })
}

// Older ruling passes put the decision after a bold item label instead of in
// an answer field. Match the first line's explicit ruling references, not a
// mention of a resolution in the question or its supporting prose.
fn legacy_inline_ruling_answer(item: &str) -> Option<&str> {
    let (_, after_label) = item
        .trim_start()
        .lines()
        .next()?
        .strip_prefix("**")?
        .split_once("**")?;
    let (ids, decision) = after_label
        .trim_start()
        .strip_prefix("Resolved (")?
        .split_once("):")?;
    if !ids.split(',').all(|id| {
        id.trim().strip_prefix('R').is_some_and(|number| {
            !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
        })
    }) {
        return None;
    }
    let decision = decision.trim();
    open_question_field_is_resolved(
        &decision
            .trim_end_matches('.')
            .trim_end()
            .to_ascii_lowercase(),
    )
    .then_some(decision)
}

/// Why an open-question item still blocks a fire. The classification is a pure
/// function of the item text, so refiring the same draft names the same reason.
pub enum OpenQuestionLiveReason {
    /// No answer or ruling value records a decision.
    Unresolved(String),
    /// A field has a value, but its wording hands the decision to someone else or
    /// to a later step. `phrase` is the draft's own wording, quoted back verbatim.
    Deferred { field: &'static str, phrase: String },
}

impl OpenQuestionLiveReason {
    /// One refusal line. `number` is the item's 1-based position in the draft's
    /// open questions; `preview` is its shortened first line.
    pub(super) fn describe(&self, number: usize, preview: &str) -> String {
        match self {
            Self::Unresolved(reason) => format!("{preview}: {reason}"),
            Self::Deferred { field, phrase } => format!(
                "open question {number}: the {field} defers to someone else ('{phrase}'); write the decision itself, or keep it open and move the deferral to constraints (question: {preview})"
            ),
        }
    }
}

pub fn open_question_item_live_reason(item: &str) -> Option<OpenQuestionLiveReason> {
    if is_open_question_placeholder(item) {
        return None;
    }
    // Match the generated ruling before normalizing fields, which can discard trailing prose.
    if item.lines().any(open_question_line_is_refire_closure) {
        return None;
    }
    let rulings = open_question_record_field_values(item, &["ruling"]);
    let answers = open_question_record_field_values(item, &OPEN_QUESTION_ANSWER_FIELDS);
    // An explicit closure is a disposition, not an unanswered request for a decision.
    if rulings
        .iter()
        .chain(answers.iter())
        .any(|value| open_question_field_closes_question(value))
    {
        return None;
    }
    // Either field records a decision; a separate ruling identifier is provenance,
    // not a second mandatory field for an answered question.
    if rulings
        .iter()
        .chain(answers.iter())
        .any(|value| open_question_field_is_resolved(value))
    {
        // Both lines can be present and nonempty while the text still leaves the
        // decision to someone else. Name that wording instead of calling the item
        // unanswered, so the author knows which sentence to rewrite.
        return [
            ("answer", &OPEN_QUESTION_ANSWER_FIELDS[..]),
            ("ruling", &["ruling"][..]),
        ]
        .into_iter()
        .find_map(|(field, names)| {
            open_question_field_texts(item, names)
                .iter()
                .find_map(|text| open_question_deferral_phrase(text))
                .map(|phrase| OpenQuestionLiveReason::Deferred { field, phrase })
        });
    }
    if let Some(decision) =
        legacy_inline_ruling_answer(item).filter(|_| rulings.is_empty() && answers.is_empty())
    {
        return open_question_deferral_phrase(decision).map(|phrase| {
            OpenQuestionLiveReason::Deferred {
                field: "answer",
                phrase,
            }
        });
    }
    let mut reason = "needs a nonempty, resolved answer: or ruling: line".to_string();
    let mut invalid_fields = Vec::new();
    for (name, values) in [("ruling", &rulings), ("answer", &answers)] {
        if let Some(value) = values.first() {
            invalid_fields.push(format!("{name} not recognized: '{value}'"));
        }
    }
    if !invalid_fields.is_empty() {
        reason.push_str(&format!(" ({})", invalid_fields.join("; ")));
    }
    Some(OpenQuestionLiveReason::Unresolved(reason))
}

pub const OPEN_QUESTION_ANSWER_FIELDS: [&str; 3] = ["answer", "answered", "resolution"];

/// The full text of every `name:` or `name=` field in an item, as written, with
/// wrapped continuation lines joined. The value reader above lowercases and stops
/// at the first comma, but deferral wording often follows a comma and is quoted
/// back to the author verbatim.
pub fn open_question_field_texts(item: &str, names: &[&str]) -> Vec<String> {
    let lines = item.lines().collect::<Vec<_>>();
    let mut texts = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        let Some(start) = open_question_field_value_start(line, names) else {
            continue;
        };
        let mut text = line[start..].trim().to_string();
        for continuation in &lines[index + 1..] {
            let trimmed = continuation.trim();
            if trimmed.is_empty()
                || trimmed.starts_with(['-', '*', '+'])
                || open_question_line_starts_field(trimmed)
            {
                break;
            }
            text.push(' ');
            text.push_str(trimmed);
        }
        texts.push(text);
    }
    texts
}

const FIELD_MARKUP: [char; 5] = ['*', '_', '"', '\'', '`'];

fn open_question_field_label(line: &str) -> &str {
    let line = line.trim_start();
    let digits = line.bytes().take_while(u8::is_ascii_digit).count();
    let after_marker = if digits > 0 {
        line[digits..].strip_prefix(['.', ')'])
    } else {
        line.strip_prefix(['-', '+', '*'])
    };
    after_marker
        .filter(|rest| rest.starts_with(char::is_whitespace))
        .unwrap_or(line)
        .trim_start()
        .trim_start_matches(FIELD_MARKUP)
}

/// Byte offset of a field's value. A label starts its line after optional
/// indentation, list markup, or emphasis; occurrences in prose aren't fields.
pub fn open_question_field_value_start(line: &str, names: &[&str]) -> Option<usize> {
    let label = open_question_field_label(line);
    names.iter().find_map(|name| {
        let word = label.get(..name.len())?;
        if !word.eq_ignore_ascii_case(name) {
            return None;
        }
        let value = label[name.len()..]
            .trim_start_matches(FIELD_MARKUP)
            .strip_prefix([':', '='])?
            .trim_start_matches(|character: char| {
                character.is_whitespace() || FIELD_MARKUP.contains(&character)
            });
        Some(line.len() - value.len())
    })
}

/// A short `label:` prefix begins another field, which ends a wrapped value.
pub fn open_question_line_starts_field(line: &str) -> bool {
    let line = open_question_field_label(line);
    line.find([':', '='])
        .filter(|end| *end <= 32)
        .map(|end| &line[..end])
        .is_some_and(|label| {
            !label.trim().is_empty()
                && label.chars().all(|character| {
                    character.is_alphanumeric()
                        || matches!(character, '_' | '-' | ' ' | '*' | '"' | '\'' | '`')
                })
        })
}

/// Word sequences that leave an open question's decision to someone else or to a
/// later step. Slots are `|`-separated lowercase alternatives; `?` marks an optional
/// slot, `*N` skips one to N words, and `^` anchors the match to the first word.
///
/// The list names the deferral itself ("to be decided", "filled in later",
/// "up to X to decide"), not every mention of a person or of a later step, so an
/// answer that states its decision and adds such context still resolves. Words
/// like "supplied later" or "once the server responds" are left out on purpose:
/// specs routinely use them to describe runtime behaviour, not undecided choices.
pub const OPEN_QUESTION_DEFERRAL_PATTERNS: &[&[&str]] = &[
    &["tbd|tbc|tba"],
    &[
        "to",
        "be",
        "determined|decided|confirmed|clarified|finalized|finalised|agreed|settled|answered|filled",
    ],
    &[
        "will",
        "be",
        "decided|confirmed|clarified|finalized|finalised|agreed|settled|answered",
    ],
    &["will", "be", "filled", "in"],
    &[
        "fill|fills|filled|decide|decides|decided|determine|determined|confirm|confirmed|settle|settled|answer|answered|clarify|clarified|finalize|finalized|finalise|finalised|figure|figured|work|worked|sort|sorted|revisit|revisited",
        "?them|it|this|that|these|those",
        "?in|out|up",
        "later|afterwards",
    ],
    &["fill|fills|filled", "?them|it|this|that|these|those", "in", "once|when|after"],
    &["defer|defers|deferred|deferring", "to|until"],
    &["up", "to", "*3", "to", "decide|choose|pick|confirm|answer|rule"],
    &[
        "once|when|after|until",
        "*3",
        "supplies|supply|provides|provide|decides|decide|answers|answer|specifies|specify|clarifies|clarify|sends|send|shares|share",
        "them|it|those|these",
    ],
    &["^", "pending|awaiting|waiting"],
];

/// The deferral wording in a field's text, from the first matched word to the end
/// of its clause, exactly as the author wrote it.
pub fn open_question_deferral_phrase(text: &str) -> Option<String> {
    let mut tokens = Vec::<(usize, usize, String)>::new();
    let mut current = None::<usize>;
    for (index, character) in text.char_indices().chain([(text.len(), ' ')]) {
        match (character.is_alphanumeric(), current) {
            (true, None) => current = Some(index),
            (false, Some(start)) => {
                tokens.push((start, index, text[start..index].to_lowercase()));
                current = None;
            }
            _ => {}
        }
    }
    let (start, end) = (0..tokens.len()).find_map(|start| {
        OPEN_QUESTION_DEFERRAL_PATTERNS
            .iter()
            .find_map(|slots| open_question_deferral_slots_match(&tokens, start, slots))
            .map(|end| (start, end))
    })?;
    let phrase_start = tokens[start].0;
    let match_end = tokens[end - 1].1;
    let clause_end = text[match_end..]
        .find(['.', ';', ',', '!', '?', ')', '\n'])
        .map_or(text.len(), |offset| match_end + offset);
    let phrase = text[phrase_start..clause_end].trim();
    Some(if phrase.chars().count() > 80 {
        format!("{}...", phrase.chars().take(77).collect::<String>())
    } else {
        phrase.to_string()
    })
}

/// Index just past the last token when `slots` match starting at token `at`.
pub fn open_question_deferral_slots_match(
    tokens: &[(usize, usize, String)],
    at: usize,
    slots: &[&str],
) -> Option<usize> {
    let Some((slot, rest)) = slots.split_first() else {
        return Some(at);
    };
    if *slot == "^" {
        return if at == 0 {
            open_question_deferral_slots_match(tokens, at, rest)
        } else {
            None
        };
    }
    if let Some(max_gap) = slot.strip_prefix('*') {
        let max_gap = max_gap.parse::<usize>().unwrap_or(1);
        return (1..=max_gap)
            .filter(|gap| at + gap <= tokens.len())
            .find_map(|gap| open_question_deferral_slots_match(tokens, at + gap, rest));
    }
    let (optional, alternatives) = match slot.strip_prefix('?') {
        Some(alternatives) => (true, alternatives),
        None => (false, *slot),
    };
    let matched = tokens
        .get(at)
        .filter(|token| alternatives.split('|').any(|word| word == token.2))
        .and_then(|_| open_question_deferral_slots_match(tokens, at + 1, rest));
    if matched.is_some() || !optional {
        return matched;
    }
    open_question_deferral_slots_match(tokens, at, rest)
}

pub fn open_question_item_is_live(item: &str) -> bool {
    open_question_item_live_reason(item).is_some()
}

pub fn spec_refire_open_questions(document: &SpecDocument) -> Option<(&String, &String)> {
    document
        .sections
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("open_questions"))
}

pub fn spec_refire_live_open_questions(document: &SpecDocument) -> Vec<String> {
    spec_refire_open_questions(document)
        .map(|(_, body)| {
            parse_open_question_items(body, false)
                .into_iter()
                .filter(|item| open_question_item_is_live(item))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(any(test, feature = "test-support"))]
fn render_spec_refire_question_item(item: &str) -> String {
    let mut lines = item.lines();
    let Some(first) = lines.next() else {
        return String::new();
    };
    let mut rendered = format!("- {}", first.trim());
    for line in lines {
        rendered.push_str("\n  ");
        rendered.push_str(line.trim());
    }
    rendered
}

#[cfg(any(test, feature = "test-support"))]
// Render the closure markers recognized in older refire drafts for test fixtures.
pub fn close_spec_refire_open_questions(
    document: &mut SpecDocument,
    refire_number: usize,
) -> usize {
    let Some((section_name, body)) =
        spec_refire_open_questions(document).map(|(name, body)| (name.clone(), body.clone()))
    else {
        return 0;
    };
    let mut closed = 0;
    let rendered = parse_open_question_items(&body, false)
        .into_iter()
        .map(|item| {
            let mut rendered = render_spec_refire_question_item(&item);
            if open_question_item_is_live(&item) {
                closed += 1;
                rendered.push_str(&format!(
                    "\n  {SPEC_REFIRE_CLOSURE_LINE_PREFIX}{refire_number})\n  answer: See the normative chair rulings in the chair rulings (refire) section."
                ));
            }
            rendered
        })
        .filter(|item| !item.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    if closed > 0 {
        document.sections.insert(section_name, rendered);
    }
    closed
}

// Only ruling application may edit sections on refire. The application guard
// compares unselected sections byte-for-byte against the source campaign's
// stored spec document, so admission must not insert closure markers.
pub fn require_spec_refire_rulings_for_open_questions(
    source_id: &str,
    document: &SpecDocument,
    rulings: Option<&str>,
) -> Result<(), ManagerOpError> {
    let live_questions = spec_refire_live_open_questions(document);
    if !live_questions.is_empty() && rulings.is_none_or(|rulings| rulings.trim().is_empty()) {
        return Err(ManagerOpError::spec_refire_rulings_invalid(format!(
            "source {source_id} has {} live open question item(s); supply rulings by answering the parked ask, or run work(action=\"spec\", id=\"{source_id}\", prompt=\"<rulings>\")",
            live_questions.len()
        )));
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
pub fn fold_spec_refire_open_questions(
    source_id: &str,
    document: &mut SpecDocument,
    refire_number: usize,
    rulings: Option<&str>,
) -> Result<usize, ManagerOpError> {
    require_spec_refire_rulings_for_open_questions(source_id, document, rulings)?;
    Ok(close_spec_refire_open_questions(document, refire_number))
}

/// Parse one Markdown list item through its continuation lines. A wrapped question remains one
/// clarification prompt until a list marker at the same or lesser indentation begins a new
/// question. Markers are `-`, `*`, `+`, and numbered `N.` / `N)` forms; a marker line that names
/// a decision field (`answer:`, `ruling:`, `resolution:`) stays with its question instead of
/// starting a new one. Nested markers belong to their parent question. Question entries
/// that are conventional `None` or `N/A` placeholders are omitted; a question mark is not
/// required because genuine clarifications may be phrased without one.
pub fn parse_open_question_list(text: &str) -> Vec<String> {
    parse_open_question_items(text, true)
}

fn parse_open_question_items(text: &str, include_unlisted: bool) -> Vec<String> {
    // An unbulleted opening declaration describes the whole section. Treat
    // any following list as background rather than questions to resolve.
    if text
        .lines()
        .find(|line| !line.trim().is_empty())
        .is_some_and(|line| {
            open_question_list_item_text(line).is_none() && is_open_question_placeholder(line)
        })
    {
        return Vec::new();
    }
    let mut questions = Vec::new();
    let mut current = None::<String>;
    let mut current_indent = 0;
    let mut saw_list_item = false;
    for line in text.lines() {
        let trimmed = line.trim();
        if is_horizontal_rule(trimmed) {
            if let Some(previous) = current.take() {
                questions.push(previous);
            }
        } else if let Some(question) = open_question_list_item_text(trimmed)
            .filter(|_| current.is_none() || line.len() - line.trim_start().len() <= current_indent)
        {
            saw_list_item = true;
            if let Some(previous) = current.take() {
                questions.push(previous);
            }
            current = Some(question.to_string());
            current_indent = line.len() - line.trim_start().len();
        } else if let Some(question) = current.as_mut().filter(|_| !trimmed.is_empty()) {
            question.push('\n');
            question.push_str(trimmed);
        }
    }
    if let Some(question) = current {
        questions.push(question);
    }
    let questions = questions
        .into_iter()
        .filter(|question| !is_open_question_placeholder(question))
        .collect::<Vec<_>>();
    // A new draft also validates bare question prose. A refire only treats list
    // items as questions, because the stored spec can carry unbulleted context.
    if include_unlisted
        && questions.is_empty()
        && !saw_list_item
        && !text.trim().is_empty()
        && !is_open_question_placeholder(text.trim())
    {
        vec![text.trim().to_string()]
    } else {
        questions
    }
}
