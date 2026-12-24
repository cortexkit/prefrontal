use super::{read_time, RenderError};
use serde_json::{json, Value};

const SHORT_READ_THRESHOLD: usize = 8_000;
const RECENT_ENTRIES: usize = 3;
const PREVIEW_CHARS: usize = 120;

pub(super) struct ThreadView {
    pub entries: Option<Vec<Value>>,
    short: bool,
    no_matches: bool,
}

impl ThreadView {
    pub(super) fn select(thread: Option<&Value>, input: &Value) -> Result<Self, RenderError> {
        let stored = thread.and_then(Value::as_array);
        let entries = stored.map_or(&[][..], Vec::as_slice);
        let selected = input
            .get("entries")
            .map(|value| select_numbers(value, entries.len()))
            .transpose()?;
        let query = input
            .get("query")
            .map(|value| {
                value.as_str().map(str::to_lowercase).ok_or_else(|| {
                    RenderError::invalid(
                        "query must be text: the words to find in the clarification thread.",
                    )
                })
            })
            .transpose()?;
        let filtered = selected.is_some() || query.is_some();
        let short = !filtered
            && entries
                .iter()
                .map(|entry| entry_text(entry).chars().count())
                .sum::<usize>()
                > SHORT_READ_THRESHOLD;
        let recent_start = entries.len().saturating_sub(RECENT_ENTRIES);
        let visible: Vec<_> = entries
            .iter()
            .enumerate()
            .filter(|(i, entry)| {
                !filtered
                    || selected.as_ref().is_some_and(|selected| selected[*i])
                    || query
                        .as_ref()
                        .is_some_and(|query| entry_text(entry).to_lowercase().contains(query))
            })
            .map(|(i, entry)| {
                let is_preview = short && i < recent_start && entry["who"] != "user";
                let mut entry = entry.as_object().cloned().unwrap_or_default();
                entry.insert("number".into(), json!(i + 1));
                if is_preview {
                    let text = entry
                        .get("text")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    entry.insert("text".into(), json!(preview(text)));
                }
                Value::Object(entry)
            })
            .collect();
        Ok(Self {
            short,
            no_matches: query.is_some() && visible.is_empty(),
            entries: (stored.is_some() || query.is_some()).then_some(visible),
        })
    }

    pub(super) fn render(&self, lines: &mut Vec<String>) {
        let Some(entries) = &self.entries else { return };
        lines.push("Clarification thread:".into());
        for entry in entries {
            let who = if entry["who"] == "user" {
                "user"
            } else {
                "asker"
            };
            let at = entry["atMs"].as_i64().map(read_time).unwrap_or_default();
            lines.push(format!(
                "  {} · {who} · {at}: {}",
                entry["number"],
                entry_text(entry)
            ));
        }
        if self.no_matches {
            lines.push("No clarification entries match.".into());
        }
        if self.short {
            lines.push("Older entries are shortened to one line. Read any in full with entries (\"all\", or numbers such as \"12,30-34\"), or find them by text with query.".into());
        }
    }
}

fn entry_text(entry: &Value) -> &str {
    entry["text"].as_str().unwrap_or_default()
}

fn preview(text: &str) -> String {
    let cutoff = text.char_indices().nth(PREVIEW_CHARS);
    let excerpt = match cutoff {
        None => text,
        Some((end, next)) if next.is_whitespace() => &text[..end],
        Some((end, _)) => {
            let prefix = &text[..end];
            &prefix[..prefix.rfind(char::is_whitespace).unwrap_or(0)]
        }
    };
    let mut line = excerpt.split_whitespace().collect::<Vec<_>>().join(" ");
    if cutoff.is_some() {
        line.push('…');
    }
    line
}

fn select_numbers(input: &Value, length: usize) -> Result<Vec<bool>, RenderError> {
    let malformed = || {
        RenderError::invalid(
            "entries takes \"all\" or entry numbers and ascending ranges, such as \"12,30-34\".",
        )
    };
    let out_of_range = |number: &str| {
        RenderError::invalid(format!(
            "This thread has {length} entries, so entry {number} doesn't exist. Use numbers from 1 to {length}, or \"all\"."
        ))
    };
    let input = input.as_str().ok_or_else(malformed)?.trim();
    if input == "all" {
        return Ok(vec![true; length]);
    }
    let number = |text: &str| {
        let text = text.trim();
        if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
            return Err(malformed());
        }
        match text.parse::<usize>() {
            Ok(0) => Err(malformed()),
            Ok(n) if n <= length => Ok(n),
            _ => Err(out_of_range(text)),
        }
    };
    let mut selected = vec![false; length];
    for part in input.split(',') {
        let (start, end) = match part.split_once('-') {
            Some((first, last)) => (number(first)?, number(last)?),
            None => {
                let n = number(part)?;
                (n, n)
            }
        };
        if end < start {
            return Err(malformed());
        }
        selected[start - 1..end].fill(true);
    }
    Ok(selected)
}
