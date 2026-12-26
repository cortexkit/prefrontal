use super::super::runtime::freeze_evidence_includes;
use super::*;
use prefrontal_test_support::ScratchDir;
use std::io::Write as _;

/// Counts what is read from a file on disk.
pub(super) struct Counted(pub(super) std::fs::File);

impl Read for Counted {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let count = self.0.read(buffer)?;
        DISK_BYTES_READ.with(|bytes| bytes.set(bytes.get() + count as u64));
        Ok(count)
    }
}

fn read_since_last_time() -> u64 {
    DISK_BYTES_READ.with(|bytes| bytes.replace(0))
}

fn git(root: &Path, args: &[&str]) {
    let output = prefrontal_process::Command::git()
        .current_dir(root)
        .args([
            "-c",
            "user.name=Evidence Test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.autocrlf=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A repository with one commit and the untracked folder `logs`.
fn repository(scratch: &ScratchDir) -> std::path::PathBuf {
    let root = scratch.path().canonicalize().unwrap();
    git(&root, &["init", "-q"]);
    std::fs::write(root.join("tracked.txt"), "tracked\n").unwrap();
    git(&root, &["add", "tracked.txt"]);
    git(&root, &["commit", "-qm", "first"]);
    std::fs::create_dir(root.join("logs")).unwrap();
    root
}

fn write_lines(path: &Path, bytes: usize) {
    let mut file = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
    for _ in 0..bytes / 2 {
        file.write_all(b"x\n").unwrap();
    }
    file.flush().unwrap();
}

#[test]
fn an_oversized_text_is_refused_from_its_size_and_its_beginning() {
    let scratch = ScratchDir::new("evidence-oversized-text");
    let root = repository(&scratch);
    let bytes = LIMIT + 2;
    write_lines(&root.join("logs/run.log"), bytes);
    read_since_last_time();
    let error = freeze_evidence_includes(&root, &["logs".into()]).unwrap_err();
    assert_eq!(
        error.code, "evidence_include_too_large",
        "{}",
        error.message
    );
    assert!(
        error.message.contains(&format!("total {bytes} bytes")),
        "{}",
        error.message
    );
    assert!(read_since_last_time() <= START_BYTES as u64);
}

/// The panel must never review without a text that was named, and nobody told.
#[test]
fn an_oversized_text_is_refused_alone_and_beside_a_small_file() {
    let scratch = ScratchDir::new("evidence-oversized-beside");
    let root = repository(&scratch);
    let bytes = LIMIT + 2;
    write_lines(&root.join("logs/run.log"), bytes);
    std::fs::write(root.join("logs/a-small.md"), "small\n").unwrap();
    std::fs::write(root.join("logs/z-small.md"), "small\n").unwrap();
    let refused = |freeze: &str| {
        for (include, total) in [
            ("logs/run.log", bytes),
            ("logs", bytes + 6),
            (format!("logs/run.log:1-{bytes}").as_str(), bytes),
        ] {
            let error = freeze_evidence_includes(&root, &[include.into()]).unwrap_err();
            assert_eq!(
                error.code, "evidence_include_too_large",
                "{freeze} {include}: {}",
                error.message
            );
            for fact in [
                "run.log".to_string(),
                format!("({bytes} bytes"),
                format!("total {total} bytes"),
            ] {
                assert!(
                    error.message.contains(&fact),
                    "{freeze} {include}: {fact}: {}",
                    error.message
                );
            }
        }
    };
    refused("disk");
    git(&root, &["add", "logs"]);
    git(&root, &["commit", "-qm", "logs"]);
    refused("commit");
}

#[test]
fn an_oversized_binary_in_a_folder_is_skipped_from_its_beginning() {
    let scratch = ScratchDir::new("evidence-oversized-binary");
    let root = repository(&scratch);
    std::fs::write(root.join("logs/notes.md"), "kept\n").unwrap();
    std::fs::File::create(root.join("logs/dump.bin"))
        .unwrap()
        .set_len(LIMIT as u64 + 1)
        .unwrap();
    read_since_last_time();
    let frozen = freeze_evidence_includes(&root, &["logs".into()]).unwrap();
    assert!(read_since_last_time() <= START_BYTES as u64 + 5);
    let outcome = frozen
        .iter()
        .map(|file| {
            (
                file.record.path.as_str(),
                file.record.skip_reason.as_deref(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        outcome,
        [
            ("logs/dump.bin", Some("skipped (binary)")),
            ("logs/notes.md", None)
        ]
    );
    let error = freeze_evidence_includes(&root, &["logs/dump.bin".into()]).unwrap_err();
    assert_eq!(error.code, "evidence_include_binary", "{}", error.message);
}

/// The same few lines come out of a large file, whether Git or the disk holds it.
#[test]
fn a_short_range_of_a_large_file_is_copied_without_the_file() {
    let scratch = ScratchDir::new("evidence-large-range");
    let root = repository(&scratch);
    let path = root.join("large.txt");
    write_lines(&path, LIMIT + 2);
    let sha256 = format!("{:x}", Sha256::digest(std::fs::read(&path).unwrap()));
    let from_disk = freeze_evidence_includes(&root, &["large.txt:3-4".into()]).unwrap();
    git(&root, &["add", "large.txt"]);
    git(&root, &["commit", "-qm", "large"]);
    let from_git = freeze_evidence_includes(&root, &["large.txt:3-4".into()]).unwrap();
    for (file, freeze) in [(&from_disk[0], "bytes"), (&from_git[0], "commit")] {
        assert_eq!(file.bytes, b"3: x\n4: x\n");
        assert_eq!(file.record.file_bytes, Some(LIMIT as u64 + 2));
        assert_eq!(file.record.file_sha256.as_deref(), Some(sha256.as_str()));
        let selection = file.record.selection.as_ref().unwrap();
        assert_eq!(selection.total_lines as usize, LIMIT / 2 + 1);
        assert_eq!(selection.freeze, freeze);
    }
    let error = freeze_evidence_includes(&root, &["large.txt".into()]).unwrap_err();
    assert_eq!(error.code, "evidence_include_too_large");
    assert!(
        error
            .message
            .contains(&format!("total {} bytes", LIMIT + 2)),
        "{}",
        error.message
    );

    let mut lines = LineReader::new(&[(3, 4), (10, 10)]);
    for _ in 0..LIMIT / 1024 + 1 {
        lines.push(&b"x\n".repeat(512));
    }
    let held = lines.last.text.capacity()
        + lines
            .copied
            .iter()
            .map(|copied| copied.text.capacity())
            .sum::<usize>();
    assert!(held < 1024, "{held} bytes held for three lines");
}

#[test]
fn selected_lines_over_the_limit_are_counted_but_not_kept() {
    let mut lines = LineReader::new(&[(1, 1), (3, 9)]);
    let piece = vec![b'x'; 1024 * 1024];
    for _ in 0..12 {
        lines.push(&piece);
    }
    lines.push(b"\nsecond\nthird\n");
    let held = lines
        .copied
        .iter()
        .map(|copied| copied.text.len())
        .sum::<usize>();
    assert_eq!(held, ROOM);
    let (selected, selection) = lines.select(None, "bytes").unwrap();
    assert!(
        matches!(selected, SelectedLines::OverLimit(bytes) if bytes == 12 * 1024 * 1024 + 1 + 6)
    );
    assert_eq!(selection.ranges, [(1, 1), (3, 3)]);
}

/// Pieces of every size give the lines that a table of the whole file gives.
#[test]
fn line_ranges_do_not_depend_on_how_the_file_arrives() {
    let text = "eins\nzwei\r\n\ndrei ü\nvier\nfünf";
    let table = text.split_inclusive('\n').collect::<Vec<_>>();
    for ranges in [
        &[(1, 1)][..],
        &[(2, 4), (3, 5)],
        &[(5, 6), (1, 2)],
        &[(1, 2), (9, 12)],
        &[(1, 5), (9, 12)],
        &[(4, 99)],
        &[(7, 7)],
    ] {
        let total = table.len() as u32;
        let selected = normalize_evidence_ranges(ranges, total);
        let mut expected = String::new();
        for (index, (start, end)) in selected.iter().enumerate() {
            if index > 0 {
                let previous = selected[index - 1].1;
                expected.push_str(&format!(
                    "... lines {}-{} omitted ...\n",
                    previous + 1,
                    start - 1
                ));
            }
            for number in *start..=*end {
                let line = table[number as usize - 1];
                let line = line.strip_suffix('\n').unwrap_or(line);
                expected.push_str(&format!("{number}: {line}\n"));
            }
        }
        for size in 1..=text.len() {
            let mut lines = LineReader::new(ranges);
            for piece in text.as_bytes().chunks(size) {
                lines.push(piece);
            }
            let (selected_lines, selection) = lines.select(None, "bytes").unwrap();
            let SelectedLines::Text(excerpt) = selected_lines else {
                panic!("over the limit");
            };
            assert_eq!(String::from_utf8(excerpt).unwrap(), expected, "{ranges:?}");
            assert_eq!(selection.ranges, selected, "{ranges:?}");
            assert_eq!(selection.total_lines, total);
        }
    }
    assert_eq!(count_lines(text.as_bytes()), table.len() as u32);
    let (excerpt, selection) = select_lines(b"", &[(1, 2)]).unwrap();
    assert!(excerpt.is_empty() && selection.ranges.is_empty());
    assert!(!starts_binary(
        "ü".repeat(4).as_bytes().split_last().unwrap().1
    ));
    assert!(starts_binary(b"\xff\xd8\xff"));
}
