//! Reads the text files that a prompt names, and keeps only what the panel's budget can take.

use std::path::Path;

use prefrontal_base::commit_tree::{read_files, CommitEntry, FilePiece};
use sha2::{Digest, Sha256};

use super::named_paths::{estimated_tokens, share_named_path_budget};

pub(super) struct NamedText {
    pub(super) bytes: u64,
    pub(super) sha256: String,
    /// The contents, or nothing once they can't fit the budget any more.
    pub(super) kept: Vec<u8>,
}

/// Reads `files` at `commit` as a checkout would write them. Files that aren't UTF-8 text, or
/// that Git can't read, are left out.
pub(super) fn read(
    repo_root: &Path,
    commit: &str,
    files: &[(String, CommitEntry)],
    budget_tokens: u64,
) -> Vec<(String, NamedText)> {
    let mut texts = Kept::new(files.len(), budget_tokens);
    read_files(repo_root, commit, files, |index, piece| {
        texts.push(index, piece)
    });
    files
        .iter()
        .zip(texts.finished)
        .filter_map(|((path, _), text)| Some((path.clone(), text?)))
        .collect()
}

struct Kept {
    budget_tokens: u64,
    finished: Vec<Option<NamedText>>,
    reading: Reading,
}

/// The file that is being read.
#[derive(Default)]
struct Reading {
    kept: Vec<u8>,
    bytes: u64,
    hash: Sha256,
    /// The first bytes of a character whose other bytes are still to come.
    open: Vec<u8>,
    is_binary: bool,
}

impl Kept {
    fn new(files: usize, budget_tokens: u64) -> Self {
        Self {
            budget_tokens,
            finished: std::iter::repeat_with(|| None).take(files).collect(),
            reading: Reading::default(),
        }
    }

    fn push(&mut self, index: usize, piece: FilePiece<'_>) {
        match piece {
            FilePiece::Bytes(bytes) => self.reading.push(bytes, self.budget_tokens),
            FilePiece::Unreadable => self.reading = Reading::default(),
            FilePiece::End => {
                self.finished[index] = std::mem::take(&mut self.reading).finish();
                self.drop_what_cannot_fit();
            }
        }
    }

    /// The budget goes to the smallest files first, and each larger file gets its share of what
    /// is left. A file that doesn't fit among the files read so far can't fit among more of
    /// them, so its contents won't be needed.
    fn drop_what_cannot_fit(&mut self) {
        let texts = self.finished.iter_mut().flatten().collect::<Vec<_>>();
        let tokens = texts
            .iter()
            .map(|text| estimated_tokens(text.bytes))
            .collect::<Vec<_>>();
        let shares = share_named_path_budget(&tokens, self.budget_tokens);
        for (text, (_, fits)) in texts.into_iter().zip(shares) {
            if !fits {
                text.kept = Vec::new();
            }
        }
    }
}

impl Reading {
    fn push(&mut self, bytes: &[u8], budget_tokens: u64) {
        if self.is_binary {
            return;
        }
        self.open.extend_from_slice(bytes);
        match std::str::from_utf8(&self.open) {
            Ok(_) => self.open.clear(),
            Err(error) if error.error_len().is_none() => {
                self.open.drain(..error.valid_up_to());
            }
            Err(_) => self.is_binary = true,
        }
        self.is_binary |= bytes.contains(&0);
        if self.is_binary {
            self.kept = Vec::new();
            return;
        }
        self.hash.update(bytes);
        self.bytes += bytes.len() as u64;
        if estimated_tokens(self.bytes) <= budget_tokens {
            self.kept.extend_from_slice(bytes);
        } else {
            self.kept = Vec::new();
        }
    }

    fn finish(self) -> Option<NamedText> {
        (!self.is_binary && self.open.is_empty()).then(|| NamedText {
            bytes: self.bytes,
            sha256: format!("{:x}", self.hash.finalize()),
            kept: self.kept,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(kept: &Kept) -> usize {
        kept.reading.kept.capacity()
            + kept
                .finished
                .iter()
                .flatten()
                .map(|text| text.kept.len())
                .sum::<usize>()
    }

    /// Reading in any order must keep every file that the later sharing calls fitting.
    #[test]
    fn only_contents_that_the_budget_can_take_stay_in_memory() {
        let sizes = [900, 30, 6_000, 299, 300, 301, 60, 150_000, 0, 450];
        for turn in 0..sizes.len() {
            let mut sizes = sizes;
            sizes.rotate_left(turn);
            let mut kept = Kept::new(sizes.len(), 600);
            for (index, size) in sizes.into_iter().enumerate() {
                for piece in vec![b'x'; size].chunks(1000) {
                    kept.push(index, FilePiece::Bytes(piece));
                    assert!(held(&kept) <= 2 * 3 * 600 + 2_000, "{} bytes", held(&kept));
                }
                kept.push(index, FilePiece::End);
            }
            let tokens = sizes.map(|size| estimated_tokens(size as u64));
            let shares = share_named_path_budget(&tokens, 600);
            for ((size, (_, fits)), text) in sizes.iter().zip(shares).zip(&kept.finished) {
                let text = text.as_ref().unwrap();
                assert_eq!(text.bytes, *size as u64);
                assert_eq!(text.kept.len(), if fits { *size } else { 0 }, "{size}");
                assert_eq!(
                    text.sha256,
                    format!("{:x}", Sha256::digest(vec![b'x'; *size]))
                );
            }
        }
    }

    #[test]
    fn text_is_told_from_binary_wherever_the_pieces_are_cut() {
        for (bytes, is_text) in [
            ("grün ✓\n".as_bytes(), true),
            (b"nul\0here", false),
            (b"bad \xff byte", false),
            ("cut ✓".as_bytes().split_last().unwrap().1, false),
        ] {
            for size in 1..=bytes.len() {
                let mut kept = Kept::new(1, 1_000);
                for piece in bytes.chunks(size) {
                    kept.push(0, FilePiece::Bytes(piece));
                }
                kept.push(0, FilePiece::End);
                assert_eq!(
                    kept.finished[0].as_ref().map(|text| text.kept.as_slice()),
                    is_text.then_some(bytes)
                );
            }
        }
    }

    #[test]
    fn an_unreadable_file_leaves_nothing_behind() {
        let mut kept = Kept::new(2, 1_000);
        kept.push(0, FilePiece::Bytes(b"half"));
        kept.push(0, FilePiece::Unreadable);
        kept.push(1, FilePiece::Bytes(b"whole"));
        kept.push(1, FilePiece::End);
        assert!(kept.finished[0].is_none());
        assert_eq!(kept.finished[1].as_ref().unwrap().kept, b"whole");
    }
}
