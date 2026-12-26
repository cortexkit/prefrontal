//! What a failed prepare command's log says, read along without holding the log.
//!
//! A command may print for ten minutes, so its log has no size limit. The file stays complete
//! on disk; memory holds the end of the output and a few lines around the first errors.

use std::io::{self, BufRead, BufReader, Read};
use std::path::Path;

/// Enough for the longest tail that a notice shows, plus the carriage returns that the
/// lines lose on the way.
const TAIL_BYTES: usize = 8 * 1024;
/// A line ends the search for errors once this many lines are kept.
const EXCERPT_LINES: usize = 30;
/// How much of the end of one line an excerpt can show.
const EXCERPT_LINE_BYTES: usize = 768;
/// Markers can lie across two reads. This covers all but the last byte of the longest one.
const MARKER_OVERLAP: usize = "panicked".len() - 1;

#[derive(Debug, Default)]
pub(super) struct FailureLog {
    pub(super) total_bytes: u64,
    pub(super) total_lines: usize,
    tail: Vec<u8>,
    /// Line numbers from zero, in order, with the end of each line.
    errors: Vec<(usize, String)>,
}

#[cfg(test)]
thread_local! {
    /// Bytes this thread read from prepare logs.
    pub(super) static LOG_BYTES_READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

impl FailureLog {
    pub(super) fn read(path: &Path) -> io::Result<Self> {
        let file = std::fs::File::open(path)?;
        // A process that outlived the command can still write. Its output comes too late.
        let length = file.metadata()?.len();
        Self::scan(file.take(length))
    }

    fn scan(source: impl Read) -> io::Result<Self> {
        let mut reader = BufReader::with_capacity(64 * 1024, source);
        let mut log = Self::default();
        let mut line = LineScan::default();
        let mut excerpt = Excerpt::default();
        loop {
            let buffer = reader.fill_buf()?;
            if buffer.is_empty() {
                break;
            }
            let read = buffer.len();
            #[cfg(test)]
            LOG_BYTES_READ.with(|bytes| bytes.set(bytes.get() + read as u64));
            log.total_bytes += read as u64;
            keep_end(&mut log.tail, buffer, TAIL_BYTES);
            for piece in buffer.split_inclusive(|byte| *byte == b'\n') {
                line.push(piece, !excerpt.complete);
                if piece.ends_with(b"\n") {
                    excerpt.push(log.total_lines, std::mem::take(&mut line));
                    log.total_lines += 1;
                }
            }
            reader.consume(read);
        }
        if line.started {
            excerpt.push(log.total_lines, line);
            log.total_lines += 1;
        }
        log.errors = excerpt.lines;
        Ok(log)
    }

    /// The last `lines` lines, or as much of their end as `bytes` bytes hold.
    pub(super) fn tail(&self, lines: usize, bytes: usize) -> LogTail {
        debug_assert!(bytes + lines < TAIL_BYTES);
        let text = String::from_utf8_lossy(&self.tail);
        let held: Vec<&str> = text.lines().collect();
        let first = held.len().saturating_sub(lines);
        let joined = held[first..].join("\n");
        let text = super::utf8_tail(&joined, bytes);
        let first_shown = if text.len() == joined.len() {
            self.total_lines - (held.len() - first)
        } else {
            // The first line of a shortened tail has lost its beginning.
            self.total_lines - 1 - text.matches('\n').count()
        };
        LogTail {
            text: text.to_string(),
            first_shown,
        }
    }

    /// The lines around the first errors that lie before line `end`.
    pub(super) fn error_excerpt(&self, end: usize) -> String {
        let mut excerpt = Vec::new();
        let mut last = None;
        for (index, line) in self.errors.iter().take_while(|(index, _)| *index < end) {
            if last.is_some_and(|last| *index > last + 1) {
                excerpt.push("...");
            }
            excerpt.push(line.as_str());
            last = Some(*index);
        }
        super::utf8_tail(&excerpt.join("\n"), EXCERPT_LINE_BYTES).to_string()
    }
}

pub(super) struct LogTail {
    pub(super) text: String,
    /// The number of the first line in `text`, counted from zero.
    pub(super) first_shown: usize,
}

/// One line while it is read, without its beginning if it is long.
#[derive(Default)]
struct LineScan {
    started: bool,
    end: Vec<u8>,
    has_error: bool,
}

impl LineScan {
    fn push(&mut self, piece: &[u8], look_for_error: bool) {
        self.started = true;
        if look_for_error && !self.has_error {
            let overlap = self.end.len().saturating_sub(MARKER_OVERLAP);
            let mut seam = self.end[overlap..].to_vec();
            seam.extend_from_slice(&piece[..piece.len().min(MARKER_OVERLAP)]);
            self.has_error = has_error_marker(&seam) || has_error_marker(piece);
        }
        // A line break and the bytes of a character cut in half still have to go.
        keep_end(&mut self.end, piece, EXCERPT_LINE_BYTES + 8);
    }

    fn text(self) -> String {
        let bytes = self.end.strip_suffix(b"\n").map_or(&self.end[..], |line| {
            line.strip_suffix(b"\r").unwrap_or(line)
        });
        super::utf8_tail(&String::from_utf8_lossy(bytes), EXCERPT_LINE_BYTES).to_string()
    }
}

/// Collects each line with an error, the one before it and the three after it.
#[derive(Default)]
struct Excerpt {
    lines: Vec<(usize, String)>,
    previous: Option<String>,
    wanted_until: usize,
    wanted: usize,
    complete: bool,
}

impl Excerpt {
    fn push(&mut self, index: usize, line: LineScan) {
        if self.complete && index >= self.wanted_until {
            return;
        }
        let has_error = line.has_error;
        let text = line.text();
        if has_error && !self.complete {
            let until = index + 4;
            self.wanted += until - self.wanted_until.max(index.saturating_sub(1));
            if index > self.wanted_until {
                if let Some(previous) = self.previous.take() {
                    self.lines.push((index - 1, previous));
                }
            }
            self.wanted_until = until;
            self.complete = self.wanted >= EXCERPT_LINES;
        }
        if index < self.wanted_until {
            self.lines.push((index, text));
        } else {
            self.previous = Some(text);
        }
    }
}

/// Appends `bytes` to `kept` and drops everything but the last `limit` bytes.
fn keep_end(kept: &mut Vec<u8>, bytes: &[u8], limit: usize) {
    if bytes.len() >= limit {
        kept.clear();
        kept.extend_from_slice(&bytes[bytes.len() - limit..]);
        return;
    }
    let excess = (kept.len() + bytes.len()).saturating_sub(limit);
    kept.drain(..excess);
    kept.extend_from_slice(bytes);
}

/// "error" is wide on purpose: it also finds "error TS2300", compiler messages and even
/// "0 errors". An excerpt with a line too many is better than one without the cause.
fn has_error_marker(bytes: &[u8]) -> bool {
    bytes.iter().enumerate().any(|(index, byte)| {
        let rest = &bytes[index..];
        match byte {
            b'e' => rest.starts_with(b"error"),
            b'E' => rest.starts_with(b"Error:"),
            b'F' => rest.starts_with(b"FAIL"),
            b'p' => rest.starts_with(b"panicked"),
            b'T' => rest.starts_with(b"TS") && rest.get(2).is_some_and(u8::is_ascii_digit),
            _ => false,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scan(text: &str) -> FailureLog {
        FailureLog::scan(text.as_bytes()).unwrap()
    }

    fn held_bytes(log: &FailureLog) -> usize {
        log.tail.capacity()
            + log
                .errors
                .iter()
                .map(|(_, line)| line.capacity())
                .sum::<usize>()
    }

    /// Repeats a piece of output without ever holding all of it.
    struct Repeated {
        piece: &'static [u8],
        left: usize,
        offset: usize,
    }

    impl Read for Repeated {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if self.left == 0 {
                return Ok(0);
            }
            let read = (&self.piece[self.offset..]).read(buffer)?;
            self.offset += read;
            if self.offset == self.piece.len() {
                self.offset = 0;
                self.left -= 1;
            }
            Ok(read)
        }
    }

    #[test]
    fn a_large_log_keeps_its_first_error_and_its_end_in_a_few_kilobytes() {
        const LINES: usize = 2_000_000;
        let source = (&b"start\nerror: first cause\nits place\n"[..])
            .chain(Repeated {
                piece: b"ok\n",
                left: LINES,
                offset: 0,
            })
            .chain(&b"last line"[..]);
        let log = FailureLog::scan(source).unwrap();
        assert_eq!(log.total_lines, LINES + 4);
        let tail = log.tail(20, 1536);
        assert_eq!(tail.text, format!("{}last line", "ok\n".repeat(19)));
        assert_eq!(tail.first_shown, LINES + 4 - 20);
        assert_eq!(
            log.error_excerpt(tail.first_shown),
            "start\nerror: first cause\nits place\nok\nok"
        );
        assert!(held_bytes(&log) < 40 * 1024, "{} bytes", held_bytes(&log));
    }

    #[test]
    fn one_endless_progress_line_does_not_hide_the_error_before_it() {
        let source = (&b"error: first cause\n"[..])
            .chain(Repeated {
                piece: b"\r 42%",
                left: 1_000_000,
                offset: 0,
            })
            .chain(&b" stopped\n"[..]);
        let log = FailureLog::scan(source).unwrap();
        assert_eq!(log.total_lines, 2);
        let tail = log.tail(20, 1536);
        assert_eq!(tail.text.len(), 1536);
        assert!(tail.text.ends_with("42% stopped"));
        assert_eq!(log.error_excerpt(tail.first_shown), "error: first cause");
        assert!(held_bytes(&log) < 40 * 1024, "{} bytes", held_bytes(&log));
    }

    #[test]
    fn an_error_marker_across_two_reads_is_found() {
        for marker in ["error", "Error:", "FAIL", "panicked", "TS2300"] {
            for split in 1..marker.len() {
                let (first, second) = marker.split_at(split);
                let mut line = LineScan::default();
                line.push(first.as_bytes(), true);
                line.push(second.as_bytes(), true);
                assert!(line.has_error, "{first}|{second}");
            }
        }
        assert!(!has_error_marker(b"TSX and Errors: none"));
    }

    #[test]
    fn excerpt_joins_neighbours_marks_gaps_and_stops_after_thirty_lines() {
        let mut text = String::from("a\nerror 1\nb\nFAIL 2\nc\nd\ne\nf\ng\nerror 3\nh\n");
        let log = scan(&text);
        assert_eq!(
            log.error_excerpt(usize::MAX),
            "a\nerror 1\nb\nFAIL 2\nc\nd\ne\n...\ng\nerror 3\nh"
        );
        assert_eq!(log.error_excerpt(3), "a\nerror 1\nb");
        text.clear();
        for number in 0..100 {
            text.push_str(&format!("error {number}\r\n"));
        }
        let log = scan(&text);
        assert_eq!(log.errors.len(), EXCERPT_LINES);
        assert_eq!(log.errors[0].1, "error 0");
    }

    #[test]
    fn a_short_log_is_all_tail() {
        for text in ["", "one", "one\ntwo\n", "one\r\n\r\ntwo"] {
            let log = scan(text);
            let tail = log.tail(40, 6 * 1024);
            assert_eq!(tail.text, text.lines().collect::<Vec<_>>().join("\n"));
            assert_eq!(log.total_lines, text.lines().count());
            assert_eq!(tail.first_shown, 0);
        }
    }
}
