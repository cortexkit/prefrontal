//! The changed comments and prose of a capture's kept hunks, as review targets.

use super::{CapturedFile, Flag};
use serde::Serialize;
use std::collections::BTreeSet;

#[derive(Debug, Clone, Serialize)]
pub struct ReviewTarget {
    pub id: String,
    pub start: usize,
    pub end: usize,
    pub text: String,
}

impl ReviewTarget {
    /// Same-line prose sentences share line numbers, so the quoted words must
    /// also overlap this target. Multi-line quotes may be re-indented.
    pub fn contains_flag(&self, flag: &Flag) -> bool {
        let quote = flag.quote.lines().next().unwrap_or("").trim();
        (self.start..=self.end).contains(&flag.line)
            && (self.text.contains(quote) || quote.contains(self.text.trim()))
    }
}

/// Subject lines with their terminators, so byte counts match the capture.
pub(super) fn lines(bytes: &[u8]) -> Vec<&[u8]> {
    bytes.split_inclusive(|b| *b == b'\n').collect()
}

/// One-based line numbers of ATX headings outside fenced code blocks.
pub(super) fn markdown_headings(lines: &[&[u8]]) -> BTreeSet<usize> {
    let mut headings = BTreeSet::new();
    let mut fence: Option<(u8, usize)> = None;
    for (index, line) in lines.iter().enumerate() {
        let indent = line.iter().take_while(|b| **b == b' ').count();
        let tail = &line[indent..];
        if tail.starts_with(b"```") || tail.starts_with(b"~~~") {
            let marker = tail[0];
            let count = tail.iter().take_while(|b| **b == marker).count();
            match fence {
                Some((m, n)) if m == marker && count >= n => fence = None,
                None => fence = Some((marker, count)),
                _ => {}
            }
            continue;
        }
        if fence.is_none() && indent < 4 {
            let hashes = tail.iter().take_while(|b| **b == b'#').count();
            if (1..=6).contains(&hashes) && tail.get(hashes).is_none_or(|b| b.is_ascii_whitespace())
            {
                headings.insert(index + 1);
            }
        }
    }
    headings
}

/// Keep the reviewable spans distinct from source context. Consecutive comment
/// lines form a block; prose sentences are separate targets, even on one source
/// line.
pub(super) fn targets(file: &CapturedFile, hunk_index: usize) -> Vec<ReviewTarget> {
    let Some(hunk) = file.hunks.get(hunk_index) else {
        return Vec::new();
    };
    let mut targets: Vec<ReviewTarget> = Vec::new();
    for span in &hunk.spans {
        let Some(line) = file.line(span.line) else {
            continue;
        };
        let end = span.end.min(line.len());
        let start = span.start.min(end);
        let text = String::from_utf8_lossy(&line[start..end]);
        let text = text.trim_end_matches(['\r', '\n']);
        if let Some(last) = targets.last_mut().filter(|t| t.end + 1 == span.line) {
            last.end = span.line;
            last.text.push('\n');
            last.text.push_str(text);
        } else {
            targets.push(ReviewTarget {
                id: String::new(),
                start: span.line,
                end: span.line,
                text: text.to_owned(),
            });
        }
    }
    if file.prose {
        targets = targets
            .into_iter()
            .flat_map(|target| {
                crate::prose_sentences::ranges(&target.text)
                    .into_iter()
                    .map(|range| {
                        let text = target.text[range.clone()].trim_end();
                        let start = target.start
                            + target.text[..range.start]
                                .bytes()
                                .filter(|byte| *byte == b'\n')
                                .count();
                        let end = if range.end == target.text.len() {
                            target.end
                        } else {
                            start + text.bytes().filter(|byte| *byte == b'\n').count()
                        };
                        ReviewTarget {
                            id: String::new(),
                            start,
                            end,
                            text: text.to_string(),
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
    }
    for (index, target) in targets.iter_mut().enumerate() {
        target.id = format!("{hunk_index}:{}:{index}", hunk.start);
    }
    targets
}
