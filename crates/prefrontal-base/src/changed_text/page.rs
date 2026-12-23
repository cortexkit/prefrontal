//! Paging of the changed comment and prose targets of kept hunks.
//!
//! A file's pieces are a pure function of its captured hunks and the page
//! limits, so every page, retry and resumed cursor sees the same boundaries.

use super::{CapturedFile, Hunk};
use std::collections::BTreeSet;

/// Subject lines with their terminators, so byte counts match the capture.
pub(super) fn lines(bytes: &[u8]) -> Vec<&[u8]> {
    bytes.split_inclusive(|b| *b == b'\n').collect()
}

/// Bytes of subject text a hunk shows, including an out-of-range heading line.
pub(super) fn hunk_bytes(lines: &[&[u8]], hunk: &Hunk) -> u64 {
    range_bytes(lines, hunk.start, hunk.end) + hunk.heading.map_or(0, |h| lines[h - 1].len() as u64)
}

fn range_bytes(lines: &[&[u8]], start: usize, end: usize) -> u64 {
    lines[start - 1..end].iter().map(|l| l.len() as u64).sum()
}

fn blank(line: &[u8]) -> bool {
    line.iter().all(u8::is_ascii_whitespace)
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

/// Size limits a page obeys. Both are byte counts of subject text.
#[derive(Debug, Clone, Copy)]
pub struct PageLimits {
    /// A file whose kept hunks exceed this is paged on its own, at hunk and
    /// then finer boundaries.
    pub per_file_bytes: u64,
    /// Whole files are added to a page until the next one would exceed this.
    pub per_call_bytes: u64,
}

impl PageLimits {
    fn piece_cap(&self) -> u64 {
        self.per_file_bytes.min(self.per_call_bytes)
    }
}

/// A deliverable part of one kept hunk: lines `start..=end`. `bytes` is what
/// the piece costs on a page: the text of its comment and prose targets.
/// Pages carry no surrounding source, so context lines cost nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Piece {
    pub hunk: usize,
    pub start: usize,
    pub end: usize,
    pub bytes: u64,
}

/// Cut a review-eligible file into pieces. A file within the piece cap keeps
/// one piece per hunk. A larger file splits each oversized hunk at heading
/// and paragraph boundaries (prose) or between comment blocks (code), then at
/// line boundaries; a single line above the cap stays one piece on its own.
/// Splitting measures the hunk's whole text, which is never smaller than its
/// targets, so a split piece's targets also fit the cap.
pub(super) fn file_pieces(file: &CapturedFile, limits: PageLimits) -> Vec<Piece> {
    if !file.review_eligible() {
        return Vec::new();
    }
    let lines = file.lines();
    let cap = limits.piece_cap();
    let total: u64 = file.hunks.iter().map(|h| hunk_bytes(&lines, h)).sum();
    let prose = file.prose;
    let headings = &file.headings;
    let mut pieces = Vec::new();
    for (index, hunk) in file.hunks.iter().enumerate() {
        if total <= cap || hunk_bytes(&lines, hunk) <= cap {
            pieces.push((index, hunk.start, hunk.end));
            continue;
        }
        let segments = if prose {
            prose_segments(&lines, hunk, headings)
        } else {
            code_segments(hunk)
        };
        for (start, end, heading) in segments {
            let size =
                range_bytes(&lines, start, end) + heading.map_or(0, |h| lines[h - 1].len() as u64);
            if size <= cap {
                pieces.push((index, start, end));
                continue;
            }
            let mut first = start;
            let mut size = 0;
            for line in start..=end {
                let len = lines[line - 1].len() as u64;
                if line > first && size + len > cap {
                    pieces.push((index, first, line - 1));
                    first = line;
                    size = 0;
                }
                size += len;
            }
            pieces.push((index, first, end));
        }
    }
    pieces
        .into_iter()
        .map(|(hunk, start, end)| {
            let mut piece = Piece {
                hunk,
                start,
                end,
                bytes: 0,
            };
            piece.bytes = targets(file, &file.hunks[hunk], &piece)
                .iter()
                .map(|target| target.text.len() as u64)
                .sum();
            piece
        })
        .collect()
}

/// Partition a prose hunk at headings and at the first line after a blank
/// line. Blank lines stay with the segment before them.
fn prose_segments(
    lines: &[&[u8]],
    hunk: &Hunk,
    headings: &BTreeSet<usize>,
) -> Vec<(usize, usize, Option<usize>)> {
    let mut segments = Vec::new();
    let mut start = hunk.start;
    for line in hunk.start + 1..=hunk.end {
        if headings.contains(&line) || (blank(lines[line - 2]) && !blank(lines[line - 1])) {
            segments.push((start, line - 1));
            start = line;
        }
    }
    segments.push((start, hunk.end));
    segments
        .into_iter()
        .map(|(start, end)| {
            let heading = if headings.contains(&start) {
                None
            } else {
                headings
                    .range(hunk.start..start)
                    .next_back()
                    .copied()
                    .or(hunk.heading)
            };
            (start, end, heading)
        })
        .collect()
}

/// Partition a code hunk between its comment blocks: each boundary sits at
/// the middle of the code gap between two blocks, so every piece holds one
/// comment block with the context nearest to it.
fn code_segments(hunk: &Hunk) -> Vec<(usize, usize, Option<usize>)> {
    let rows = hunk.spans.iter().map(|s| s.line).collect::<BTreeSet<_>>();
    let mut blocks: Vec<(usize, usize)> = Vec::new();
    for row in rows {
        match blocks.last_mut() {
            Some((_, end)) if *end + 1 == row => *end = row,
            _ => blocks.push((row, row)),
        }
    }
    let mut segments = Vec::new();
    let mut start = hunk.start;
    for pair in blocks.windows(2) {
        let gap = pair[1].0 - pair[0].1 - 1;
        let boundary = pair[0].1 + 1 + gap / 2;
        segments.push((start, boundary - 1, None));
        start = boundary;
    }
    segments.push((start, hunk.end, None));
    segments
}

/// Keep the reviewable spans distinct from source context. Consecutive comment
/// lines form a block; prose sentences are separate targets, even on one source
/// line. A page split clips the block to the delivered piece.
pub(super) fn targets(file: &CapturedFile, hunk: &Hunk, piece: &Piece) -> Vec<super::ReviewTarget> {
    let mut targets: Vec<super::ReviewTarget> = Vec::new();
    for span in hunk
        .spans
        .iter()
        .filter(|s| (piece.start..=piece.end).contains(&s.line))
    {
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
            targets.push(super::ReviewTarget {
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
                        super::ReviewTarget {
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
        target.id = format!("{}:{}:{index}", piece.hunk, piece.start);
    }
    targets
}

/// Pieces chosen for one page, as (file index, piece index) pairs, and the
/// position the next page starts from.
pub(super) struct Assembled {
    pub items: Vec<(usize, usize)>,
    pub next: Option<(usize, usize)>,
}

/// Fill one page starting at `(file, piece)`. Whole files are added while the
/// page stays within the per-call cap, and the page stops at a file boundary.
/// A file larger than the piece cap is paged alone. The first piece of a page
/// is always taken, so every page advances.
pub(super) fn assemble(
    pieces: &[&[Piece]],
    start: (usize, usize),
    limits: PageLimits,
) -> Assembled {
    let cap = limits.piece_cap();
    let mut items = Vec::new();
    let mut size = 0u64;
    let (mut file, mut piece) = start;
    while file < pieces.len() {
        let all = pieces[file];
        if piece >= all.len() {
            file += 1;
            piece = 0;
            continue;
        }
        let total: u64 = all.iter().map(|p| p.bytes).sum();
        if piece == 0 && total <= cap {
            if !items.is_empty() && size + total > limits.per_call_bytes {
                return Assembled {
                    items,
                    next: Some((file, 0)),
                };
            }
            items.extend((0..all.len()).map(|p| (file, p)));
            size += total;
            file += 1;
            continue;
        }
        if !items.is_empty() {
            return Assembled {
                items,
                next: Some((file, piece)),
            };
        }
        while piece < all.len() && (items.is_empty() || size + all[piece].bytes <= cap) {
            size += all[piece].bytes;
            items.push((file, piece));
            piece += 1;
        }
        let next = if piece < all.len() {
            Some((file, piece))
        } else {
            (file + 1 < pieces.len()).then_some((file + 1, 0))
        };
        return Assembled { items, next };
    }
    Assembled { items, next: None }
}
