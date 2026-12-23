//! Sentence boundaries shared by the block reviewer and changed-text paging.

use std::ops::Range;

/// Source byte ranges, retaining inter-sentence whitespace for offset mapping.
/// Backtick spans, the listed abbreviations, and punctuation within identifiers
/// or URLs do not split a sentence; closing quotes and brackets stay with their
/// sentence.
pub fn ranges(text: &str) -> Vec<Range<usize>> {
    let mut starts = vec![0];
    let mut in_code = false;
    for (offset, ch) in text.char_indices() {
        if ch == '`' {
            in_code = !in_code;
        }
        if !in_code && matches!(ch, '.' | '!' | '?') {
            let token = text[..=offset]
                .split_whitespace()
                .last()
                .unwrap_or_default();
            if ch == '.'
                && matches!(
                    token,
                    "e.g." | "i.e." | "vs." | "Mr." | "Mrs." | "Dr." | "Fig."
                )
            {
                continue;
            }
            let tail =
                text[offset + ch.len_utf8()..].trim_start_matches(['"', '\'', ')', ']', '”', '’']);
            if tail.starts_with(char::is_whitespace) {
                let next = text.len() - tail.trim_start().len();
                if next < text.len() {
                    starts.push(next);
                }
            }
        }
    }
    starts.push(text.len());
    starts
        .windows(2)
        .filter_map(|pair| {
            (!text[pair[0]..pair[1]].trim_end().is_empty()).then_some(pair[0]..pair[1])
        })
        .collect()
}
