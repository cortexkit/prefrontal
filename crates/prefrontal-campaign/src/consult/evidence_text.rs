//! Reads evidence files without holding more of them than an include may keep.
//!
//! A named log can be larger than memory. Its size and first bytes already decide whether the
//! whole file can be included. A line range is copied out while the file is read along, so a few
//! lines from a very large file still work.

use std::io::Read;
use std::path::Path;
use std::time::Duration;

use prefrontal_base::op_error::ManagerOpError;
use sha2::{Digest, Sha256};

use super::evidence_images::MAX_IMAGE_BYTES;
use super::evidence_intake_items::{
    evidence_intake_error, normalize_evidence_ranges, ATHENA_EVIDENCE_INCLUDE_LIMIT,
};
use super::runtime::{foreign_evidence_git, stream_evidence_blob};
use super::service_items::EvidenceSelection;

/// How much of an oversized file is read to tell text, binary data and pictures apart.
const START_BYTES: usize = 64 * 1024;
const LIMIT: usize = ATHENA_EVIDENCE_INCLUDE_LIMIT as usize;
/// One byte more than the limit proves that selected lines are over it.
const ROOM: usize = LIMIT + 1;
// One limit decides for text and pictures, because the file's kind is only known afterwards.
const _: () = assert!(ATHENA_EVIDENCE_INCLUDE_LIMIT == MAX_IMAGE_BYTES);

#[cfg(test)]
thread_local! {
    /// Bytes this thread read from evidence files on disk.
    static DISK_BYTES_READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Where the bytes of one evidence file come from.
pub(crate) enum EvidenceFile<'a> {
    Blob {
        repository: &'a Path,
        object: &'a str,
        time_limit: Option<Duration>,
    },
    Disk {
        /// The file to open, with links resolved.
        path: &'a Path,
        /// The name that a refusal uses.
        original: &'a Path,
    },
}

pub(crate) enum WholeFile {
    Bytes(Vec<u8>),
    /// More bytes than all includes together may have.
    OverLimit {
        start: Vec<u8>,
        bytes: u64,
    },
}

impl EvidenceFile<'_> {
    pub(crate) fn read_whole(&self) -> Result<WholeFile, ManagerOpError> {
        match self {
            Self::Blob {
                repository,
                object,
                time_limit,
            } => {
                let mut bytes = Vec::new();
                let complete = stream_evidence_blob(repository, object, *time_limit, |piece| {
                    bytes.extend_from_slice(piece);
                    bytes.len() <= LIMIT
                })?;
                if complete {
                    return Ok(WholeFile::Bytes(bytes));
                }
                let size = foreign_evidence_git(repository, &["cat-file", "-s", *object])?;
                let size = String::from_utf8_lossy(&size).trim().parse::<u64>();
                // Git has already sent this many bytes, whatever it reports as the size.
                let size = size.unwrap_or_default().max(bytes.len() as u64);
                bytes.truncate(START_BYTES);
                Ok(WholeFile::OverLimit {
                    start: bytes,
                    bytes: size,
                })
            }
            Self::Disk { path, original } => {
                read_whole_from_disk(path).map_err(|error| unreadable(original, error))
            }
        }
    }

    pub(crate) fn read_lines(&self, ranges: &[(u32, u32)]) -> Result<LineReader, ManagerOpError> {
        let mut lines = LineReader::new(ranges);
        match self {
            Self::Blob {
                repository,
                object,
                time_limit,
            } => {
                stream_evidence_blob(repository, object, *time_limit, |piece| {
                    lines.push(piece);
                    true
                })?;
            }
            Self::Disk { path, original } => {
                let mut file = open(path).map_err(|error| unreadable(original, error))?;
                let mut buffer = vec![0; START_BYTES];
                loop {
                    prefrontal_base::call_keepalive::blocking::check().map_err(|error| {
                        evidence_intake_error("intake_cancelled", error.to_string())
                    })?;
                    match file.read(&mut buffer) {
                        Ok(0) => break,
                        Ok(count) => lines.push(&buffer[..count]),
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                        Err(error) => return Err(unreadable(original, error)),
                    }
                }
            }
        }
        Ok(lines)
    }
}

fn unreadable(original: &Path, error: std::io::Error) -> ManagerOpError {
    evidence_intake_error(
        "evidence_path_refused",
        format!(
            "evidence include {} cannot be read: {error}",
            original.display()
        ),
    )
}

fn open(path: &Path) -> std::io::Result<impl Read> {
    let file = std::fs::File::open(path)?;
    #[cfg(test)]
    let file = tests::Counted(file);
    Ok(file)
}

fn read_whole_from_disk(path: &Path) -> std::io::Result<WholeFile> {
    let size = std::fs::metadata(path)?.len();
    let over_limit = size > LIMIT as u64;
    let read = if over_limit { START_BYTES } else { LIMIT + 1 };
    let mut bytes = Vec::new();
    open(path)?.take(read as u64).read_to_end(&mut bytes)?;
    // A file can grow after its size was read.
    if !over_limit && bytes.len() <= LIMIT {
        return Ok(WholeFile::Bytes(bytes));
    }
    let size = size.max(bytes.len() as u64);
    bytes.truncate(START_BYTES);
    Ok(WholeFile::OverLimit {
        start: bytes,
        bytes: size,
    })
}

/// Whether a file that begins like this can't be text. The cut may lie inside a character.
pub(crate) fn starts_binary(start: &[u8]) -> bool {
    start.contains(&0) || std::str::from_utf8(start).is_err_and(|error| error.error_len().is_some())
}

pub(crate) fn count_lines(bytes: &[u8]) -> u32 {
    let breaks = bytes.iter().filter(|byte| **byte == b'\n').count();
    let unfinished = !bytes.is_empty() && !bytes.ends_with(b"\n");
    u32::try_from(breaks + usize::from(unfinished)).unwrap_or(u32::MAX)
}

/// The selected lines, numbered, or their size if they are more than an include may have.
pub(crate) enum SelectedLines {
    Text(Vec<u8>),
    OverLimit(u64),
}

/// Bytes copied from a file, with their full count in case not all of them were kept.
#[derive(Default)]
struct Copied {
    text: Vec<u8>,
    bytes: u64,
}

impl Copied {
    fn push(&mut self, piece: &[u8], room: usize) {
        self.text.extend_from_slice(&piece[..piece.len().min(room)]);
        self.bytes += piece.len() as u64;
    }

    fn is_cut(&self) -> bool {
        self.bytes > self.text.len() as u64
    }

    fn append(&mut self, other: Self) {
        if !self.is_cut() {
            self.text.extend_from_slice(&other.text);
        }
        self.bytes += other.bytes;
    }

    fn is_binary(&self) -> bool {
        self.text.contains(&0)
            || std::str::from_utf8(&self.text)
                .is_err_and(|error| error.error_len().is_some() || !self.is_cut())
    }
}

/// Collects requested lines from a file that arrives in pieces of any size.
pub(crate) struct LineReader {
    requested: Vec<(u32, u32)>,
    /// The requested ranges in order, joined where they touch. They may end after the file.
    wanted: Vec<(u32, u32)>,
    copied: Vec<Copied>,
    copied_bytes: usize,
    /// The newest line. A range after the end of the file selects its last line.
    last: Copied,
    /// The number of the newest line, from one.
    line: u32,
    line_is_open: bool,
    hash: Sha256,
    file_bytes: u64,
}

impl LineReader {
    fn new(ranges: &[(u32, u32)]) -> Self {
        let wanted = normalize_evidence_ranges(ranges, u32::MAX);
        Self {
            requested: ranges.to_vec(),
            copied: wanted.iter().map(|_| Copied::default()).collect(),
            wanted,
            copied_bytes: 0,
            last: Copied::default(),
            line: 0,
            line_is_open: false,
            hash: Sha256::new(),
            file_bytes: 0,
        }
    }

    fn push(&mut self, bytes: &[u8]) {
        self.hash.update(bytes);
        self.file_bytes += bytes.len() as u64;
        let last_start = self.wanted.last().map_or(0, |(start, _)| *start);
        for piece in bytes.split_inclusive(|byte| *byte == b'\n') {
            if !self.line_is_open {
                self.line = self.line.saturating_add(1);
                self.last.text.clear();
                self.last.bytes = 0;
            }
            self.line_is_open = !piece.ends_with(b"\n");
            let range = self.wanted.partition_point(|(_, end)| *end < self.line);
            if self
                .wanted
                .get(range)
                .is_some_and(|(start, _)| *start <= self.line)
            {
                let copied = &mut self.copied[range];
                let before = copied.text.len();
                copied.push(piece, ROOM - self.copied_bytes);
                self.copied_bytes += copied.text.len() - before;
            }
            if self.line < last_start {
                let room = ROOM - self.last.text.len();
                self.last.push(piece, room);
            }
        }
    }

    pub(crate) fn file_bytes(&self) -> u64 {
        self.file_bytes
    }

    pub(crate) fn file_sha256(&self) -> String {
        format!("{:x}", self.hash.clone().finalize())
    }

    pub(crate) fn select(
        self,
        blob_id: Option<String>,
        freeze: &str,
    ) -> Result<(SelectedLines, EvidenceSelection), ManagerOpError> {
        let total = self.line;
        let notes = self
            .requested
            .iter()
            .filter(|(_, end)| *end > total)
            .map(|(start, end)| format!("range {start}-{end} clamped to {total} lines"))
            .collect();
        let after_end = self.wanted.last().is_some_and(|(start, _)| *start > total);
        let mut selected = self
            .wanted
            .into_iter()
            .zip(self.copied)
            .filter(|((start, _), _)| *start <= total)
            .map(|((start, end), copied)| ((start, end.min(total)), copied))
            .collect::<Vec<_>>();
        if after_end && total > 0 {
            match selected.last_mut() {
                Some(((_, end), _)) if *end == total => {}
                Some(((_, end), copied)) if *end + 1 == total => {
                    *end = total;
                    copied.append(self.last);
                }
                _ => selected.push(((total, total), self.last)),
            }
        }
        let ranges = selected.iter().map(|(range, _)| *range).collect::<Vec<_>>();
        debug_assert_eq!(ranges, normalize_evidence_ranges(&self.requested, total));
        if selected.iter().any(|(_, copied)| copied.is_binary()) {
            return Err(evidence_intake_error(
                "evidence_include_binary",
                "selected evidence lines are binary",
            ));
        }
        let selected_bytes = selected.iter().map(|(_, copied)| copied.bytes).sum::<u64>();
        let lines = if selected_bytes > ATHENA_EVIDENCE_INCLUDE_LIMIT {
            SelectedLines::OverLimit(selected_bytes)
        } else {
            SelectedLines::Text(numbered(&selected))
        };
        Ok((
            lines,
            EvidenceSelection {
                excerpt: true,
                ranges,
                total_lines: total,
                blob_id,
                freeze: freeze.into(),
                notes,
                untracked: false,
            },
        ))
    }
}

fn numbered(selected: &[((u32, u32), Copied)]) -> Vec<u8> {
    let mut excerpt = String::new();
    let mut previous = None;
    for ((start, end), copied) in selected {
        if let Some(previous) = previous {
            excerpt.push_str(&format!(
                "... lines {}-{} omitted ...\n",
                previous + 1,
                start - 1
            ));
        }
        excerpt.push_str(&prefrontal_core::evidence::render::line_numbered_text(
            &String::from_utf8_lossy(&copied.text),
            *start,
        ));
        if !excerpt.ends_with('\n') {
            excerpt.push('\n');
        }
        previous = Some(*end);
    }
    excerpt.into_bytes()
}

/// The numbered lines of a text that is already in memory.
#[cfg(test)]
pub(crate) fn select_lines(
    text: &[u8],
    ranges: &[(u32, u32)],
) -> Result<(Vec<u8>, EvidenceSelection), ManagerOpError> {
    let mut lines = LineReader::new(ranges);
    lines.push(text);
    match lines.select(None, "HEAD")? {
        (SelectedLines::Text(text), selection) => Ok((text, selection)),
        (SelectedLines::OverLimit(bytes), _) => panic!("{bytes} selected bytes"),
    }
}

#[cfg(test)]
mod tests;
