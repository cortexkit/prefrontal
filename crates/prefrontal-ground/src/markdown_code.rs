//! Masking of Markdown code in assistant text.
//!
//! Scanners that look for directives or questions in an agent's visible reply
//! must not react to examples the agent quoted as code. Both fenced code blocks
//! and inline code spans count as code. Masking replaces their bytes with
//! spaces and keeps line breaks, so byte offsets and line structure in the
//! masked text match the original.

/// A half-open byte range `[start, end)` of `text`.
#[derive(Clone, Copy)]
struct CodeRange {
    start: usize,
    end: usize,
}

/// `text` with its fenced code blocks and inline code spans, as recognised by
/// `fenced_ranges` and `inline_code_ranges`, replaced by spaces. Line feeds and
/// carriage returns are kept so offsets stay stable.
pub fn mask_markdown_code(text: &str) -> String {
    let fenced = fenced_ranges(text);
    let inline = inline_code_ranges(text, &fenced);
    mask_ranges(text, fenced.iter().chain(&inline))
}

/// `text` with only its fenced code blocks replaced by spaces, for callers that
/// must tell a fenced block apart from prose; inline code spans stay visible.
pub fn mask_fenced_code(text: &str) -> String {
    mask_ranges(text, &fenced_ranges(text))
}

fn mask_ranges<'a>(text: &str, ranges: impl IntoIterator<Item = &'a CodeRange>) -> String {
    let mut bytes = text.as_bytes().to_vec();
    for range in ranges {
        for byte in &mut bytes[range.start..range.end] {
            if *byte != b'\n' && *byte != b'\r' {
                *byte = b' ';
            }
        }
    }
    String::from_utf8(bytes).expect("masked ranges become ASCII and untouched ranges keep UTF-8")
}

/// Fenced code blocks: a line with at most three leading spaces followed by at
/// least three backticks or tildes opens a block. The first later such line whose
/// marker run uses the same character and is at least as long closes it; any text
/// after the marker run is ignored. An unclosed block runs to the end of the text.
fn fenced_ranges(text: &str) -> Vec<CodeRange> {
    let bytes = text.as_bytes();
    let mut ranges = Vec::new();
    let mut open: Option<(usize, u8, usize)> = None;
    let mut offset = 0;
    while offset < bytes.len() {
        let line_end = bytes[offset..]
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(bytes.len(), |position| offset + position + 1);
        let line = &bytes[offset..line_end];
        let leading_spaces = line.iter().take_while(|byte| **byte == b' ').count();
        if leading_spaces <= 3 {
            if let Some(marker @ (b'`' | b'~')) = line.get(leading_spaces).copied() {
                let marker_len = line[leading_spaces..]
                    .iter()
                    .take_while(|byte| **byte == marker)
                    .count();
                if marker_len >= 3 {
                    match open {
                        None => open = Some((offset, marker, marker_len)),
                        Some((start, open_marker, open_len))
                            if marker == open_marker && marker_len >= open_len =>
                        {
                            ranges.push(CodeRange {
                                start,
                                end: line_end,
                            });
                            open = None;
                        }
                        Some(_) => {}
                    }
                }
            }
        }
        offset = line_end;
    }
    if let Some((start, _, _)) = open {
        ranges.push(CodeRange {
            start,
            end: bytes.len(),
        });
    }
    ranges
}

fn in_ranges(index: usize, ranges: &[CodeRange]) -> bool {
    ranges
        .iter()
        .any(|range| index >= range.start && index < range.end)
}

/// Inline code spans outside fenced blocks: a run of backticks is closed by the
/// next run of the same length before two consecutive line feeds. An unmatched
/// run is ordinary text.
fn inline_code_ranges(text: &str, fenced: &[CodeRange]) -> Vec<CodeRange> {
    let bytes = text.as_bytes();
    let mut ranges = Vec::new();
    let mut cursor = 0;
    while cursor < bytes.len() {
        if bytes[cursor] != b'`' || in_ranges(cursor, fenced) {
            cursor += 1;
            continue;
        }
        let opening_run = bytes[cursor..]
            .iter()
            .take_while(|byte| **byte == b'`')
            .count();
        let mut scan = cursor + opening_run;
        let mut closed = None;
        while scan < bytes.len() {
            if bytes[scan] == b'\n' && bytes.get(scan + 1) == Some(&b'\n') {
                break;
            }
            if bytes[scan] == b'`' && !in_ranges(scan, fenced) {
                let closing_run = bytes[scan..]
                    .iter()
                    .take_while(|byte| **byte == b'`')
                    .count();
                if closing_run == opening_run {
                    closed = Some(scan + closing_run);
                    break;
                }
                scan += closing_run;
            } else {
                scan += 1;
            }
        }
        if let Some(end) = closed {
            ranges.push(CodeRange { start: cursor, end });
            cursor = end;
        } else {
            cursor += opening_run;
        }
    }
    ranges
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fenced_blocks_and_inline_spans_are_blanked_with_line_breaks_kept() {
        let text = "a `b` c\r\n```\nx\n```\nd ``e`f`` g";
        let masked = mask_markdown_code(text);
        assert_eq!(masked, "a     c\r\n   \n \n   \nd         g");
        assert_eq!(masked.len(), text.len());
    }

    #[test]
    fn fence_only_masking_leaves_inline_spans_visible() {
        assert_eq!(
            mask_fenced_code("a `b`\r\n```\nx\n```\n"),
            "a `b`\r\n   \n \n   \n"
        );
    }

    #[test]
    fn unmatched_backticks_and_spans_across_a_blank_line_stay_visible() {
        assert_eq!(mask_markdown_code("a ` b"), "a ` b");
        assert_eq!(mask_markdown_code("`a\n\nb`"), "`a\n\nb`");
    }

    #[test]
    fn closing_fence_must_match_the_marker_and_be_at_least_as_long() {
        // A shorter or different closing marker leaves the block open to the end.
        assert_eq!(mask_markdown_code("~~~~\nx\n~~~\ny"), "    \n \n   \n ");
        assert_eq!(mask_markdown_code("```\nx\n~~~\ny"), "   \n \n   \n ");
        assert_eq!(mask_markdown_code("~~~\nx\n~~~~\ny"), "   \n \n    \ny");
        // Four spaces of indentation make an indented line, not a fence.
        assert_eq!(mask_markdown_code("    ```\nx"), "    ```\nx");
    }

    /// The snooze parser, the turn-final question check and the result-block scanner must
    /// agree on what counts as code, so none of them may grow its own fence scanner again.
    /// Any fence scanner has to recognise tilde fences, which makes the tilde byte literal a
    /// reliable sign of one.
    #[test]
    fn text_scanners_use_this_masker_instead_of_their_own() {
        for (name, source) in [
            ("policy.rs", include_str!("policy.rs")),
            ("status_line.rs", include_str!("status_line.rs")),
            (
                "finalization_contract.rs",
                include_str!("../../prefrontal-runners/src/finalization_contract.rs"),
            ),
        ] {
            assert!(
                !source.contains("b'~'"),
                "{name} scans Markdown fences itself; use crate::markdown_code instead"
            );
        }
    }
}
