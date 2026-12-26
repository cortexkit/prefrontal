use super::*;
use prefrontal_test_support::ScratchDir;
use std::path::PathBuf;

thread_local! {
    pub(super) static GIT_RUNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn git_runs() -> usize {
    GIT_RUNS.with(|runs| runs.replace(0))
}

fn run(root: &Path, args: &[&str]) {
    let output = Command::git()
        .current_dir(root)
        .args([
            "-c",
            "user.name=Tree Test",
            "-c",
            "user.email=tree@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.safecrlf=false",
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

/// A repository whose filters change some files on checkout. One of them always fails.
fn repository(scratch: &ScratchDir) -> PathBuf {
    let root = scratch.path().canonicalize().unwrap();
    run(&root, &["init", "-q"]);
    for (key, value) in [
        ("filter.loud.clean", "cat"),
        ("filter.loud.smudge", "tr a-z A-Z"),
        ("filter.broken.clean", "cat"),
        ("filter.broken.smudge", "false"),
        ("filter.broken.required", "true"),
    ] {
        run(&root, &["config", key, value]);
    }
    std::fs::create_dir_all(root.join("src/deep/[id]")).unwrap();
    for (path, text) in [
        (
            ".gitattributes",
            "* -text\ncrlf.txt text eol=crlf\nloud.txt filter=loud\nbroken.txt filter=broken\n",
        ),
        ("crlf.txt", "one\ntwo\n"),
        ("loud.txt", "quiet\n"),
        ("broken.txt", "never\n"),
        ("empty.txt", ""),
        ("no-end.txt", "no line break"),
        ("blank end.txt", "x\n\n\n"),
        ("src/plain.rs", "fn main() {}\n"),
        ("src/deep/[id]/page.tsx", "page\n"),
        ("grün.txt", "umlaut\n"),
    ] {
        std::fs::write(root.join(path), text).unwrap();
    }
    run(&root, &["add", "."]);
    run(&root, &["commit", "-qm", "files"]);
    root
}

/// The answer that one Git process per file gives.
fn one_by_one(root: &Path, path: &str) -> Option<Vec<u8>> {
    crate::worktree::repository_tree_file_bytes(&root.to_string_lossy(), "HEAD", path)
        .ok()
        .flatten()
}

fn read_all(root: &Path, paths: &[&str]) -> Vec<Option<Vec<u8>>> {
    let entries = find_entries(root, "HEAD", paths.iter().copied());
    let files = paths
        .iter()
        .map(|path| (path.to_string(), entries[*path].clone().unwrap().unwrap()))
        .collect::<Vec<_>>();
    let mut texts = vec![Vec::new(); files.len()];
    let mut complete = vec![None; files.len()];
    read_files(root, "HEAD", &files, |index, piece| {
        assert_eq!(complete[index], None, "{} goes on", paths[index]);
        match piece {
            FilePiece::Bytes(bytes) => texts[index].extend_from_slice(bytes),
            FilePiece::End => complete[index] = Some(true),
            FilePiece::Unreadable => complete[index] = Some(false),
        }
    });
    texts
        .into_iter()
        .zip(complete)
        .map(|(text, complete)| complete.expect("every file ends").then_some(text))
        .collect()
}

#[test]
fn one_lookup_answers_for_files_folders_and_missing_paths() {
    let scratch = ScratchDir::new("commit-tree-lookup");
    let root = repository(&scratch);
    git_runs();
    let found = find_entries(
        &root,
        "HEAD",
        [
            "src",
            "src/plain.rs",
            "src/deep",
            "src/deep/[id]/page.tsx",
            "src/absent.rs",
            "src/plain.rs/below",
            "*.txt",
        ],
    );
    assert_eq!(git_runs(), 1);
    let kind = |path: &str| {
        let entry = found[path].as_ref().unwrap().as_ref()?;
        Some((entry.is_file(), entry.is_folder()))
    };
    for path in ["src", "src/deep"] {
        assert_eq!(kind(path), Some((false, true)), "{path}");
    }
    for path in ["src/plain.rs", "src/deep/[id]/page.tsx"] {
        assert_eq!(kind(path), Some((true, false)), "{path}");
    }
    for path in ["src/absent.rs", "src/plain.rs/below", "*.txt"] {
        assert_eq!(kind(path), None, "{path}");
    }

    let found = find_entries(&root, "HEAD", ["src/", "./src/plain.rs", "grün.txt"]);
    assert!(found["src/"]
        .as_ref()
        .unwrap()
        .as_ref()
        .unwrap()
        .is_folder());
    for path in ["./src/plain.rs", "grün.txt"] {
        assert!(
            found[path].as_ref().unwrap().as_ref().unwrap().is_file(),
            "{path}"
        );
    }
    let found = find_entries(&root, "no-such-commit", ["src", "crlf.txt"]);
    assert_eq!(found.len(), 2);
    for answer in found.values() {
        assert!(answer.as_ref().unwrap_err().contains("no-such-commit"));
    }
}

/// Many paths are cut into lookups that fit a command line, and none gets lost.
#[test]
fn long_path_lists_need_few_lookups() {
    let scratch = ScratchDir::new("commit-tree-long");
    let root = repository(&scratch);
    let absent = (0..700)
        .map(|index| format!("src/{}/{index}.rs", "long-name".repeat(5)))
        .collect::<Vec<_>>();
    git_runs();
    let found = find_entries(
        &root,
        "HEAD",
        absent.iter().map(String::as_str).chain(["src/plain.rs"]),
    );
    let bytes = absent.iter().map(|path| path.len() + 3).sum::<usize>();
    assert_eq!(git_runs(), bytes.div_ceil(LOOKUP_BYTES));
    assert_eq!(found.len(), 701);
    assert_eq!(
        found
            .values()
            .filter(|entry| matches!(entry, Ok(Some(_))))
            .count(),
        1
    );
}

#[test]
fn one_process_reads_what_a_checkout_would_write() {
    let scratch = ScratchDir::new("commit-tree-read");
    let root = repository(&scratch);
    let paths = [
        "crlf.txt",
        "loud.txt",
        "empty.txt",
        "no-end.txt",
        "blank end.txt",
        "src/deep/[id]/page.tsx",
        "crlf.txt",
    ];
    git_runs();
    let texts = read_all(&root, &paths);
    assert_eq!(git_runs(), 2, "one lookup and one read");
    for (path, text) in paths.iter().zip(&texts) {
        assert!(text.is_some(), "{path}");
        assert_eq!(*text, one_by_one(&root, path), "{path}");
    }
    assert_eq!(texts[0].as_deref(), Some(b"one\r\ntwo\r\n".as_slice()));
    assert_eq!(texts[1].as_deref(), Some(b"QUIET\n".as_slice()));
}

#[test]
fn a_file_whose_filter_fails_does_not_hide_the_files_after_it() {
    let scratch = ScratchDir::new("commit-tree-broken-filter");
    let root = repository(&scratch);
    let paths = ["src/plain.rs", "broken.txt", "crlf.txt", "grün.txt"];
    let texts = read_all(&root, &paths);
    assert_eq!(texts[0].as_deref(), Some(b"fn main() {}\n".as_slice()));
    assert_eq!(texts[1], None);
    assert_eq!(texts[1], one_by_one(&root, "broken.txt"));
    assert_eq!(texts[2].as_deref(), Some(b"one\r\ntwo\r\n".as_slice()));
    assert_eq!(texts[3].as_deref(), Some("umlaut\n".as_bytes()));
}

/// Names in any language share the read, so a large text comes in pieces that the reader can
/// refuse to keep.
#[test]
fn files_with_accented_names_are_read_together_and_in_pieces() {
    let scratch = ScratchDir::new("commit-tree-accents");
    let root = repository(&scratch);
    let large = "Zeile für Zeile\n".repeat(20_000);
    std::fs::create_dir(root.join("übersicht")).unwrap();
    std::fs::write(root.join("übersicht/größe 日本.md"), &large).unwrap();
    std::fs::write(root.join("läut.txt"), "quiet\n").unwrap();
    std::fs::write(
        root.join(".gitattributes"),
        "* -text\nläut.txt text eol=crlf filter=loud\n",
    )
    .unwrap();
    run(&root, &["add", "."]);
    run(&root, &["commit", "-qm", "accents"]);

    let paths = ["übersicht/größe 日本.md", "läut.txt", "grün.txt"];
    let entries = find_entries(&root, "HEAD", paths);
    let files = paths.map(|path| (path.to_string(), entries[path].clone().unwrap().unwrap()));
    let mut longest = 0;
    git_runs();
    read_files(&root, "HEAD", &files, |_, piece| {
        if let FilePiece::Bytes(bytes) = piece {
            longest = longest.max(bytes.len());
        }
    });
    assert_eq!(git_runs(), 1, "one process reads all three files");
    assert!(longest < large.len() / 4, "{longest} bytes in one piece");

    let texts = read_all(&root, &paths);
    for (path, text) in paths.iter().zip(&texts) {
        assert_eq!(*text, one_by_one(&root, path), "{path}");
    }
    assert_eq!(texts[0].as_deref(), Some(large.as_bytes()));
    assert_eq!(texts[1].as_deref(), Some(b"QUIET\r\n".as_slice()));

    // macOS finds the file under both spellings of the accent. The filter must apply to both.
    #[cfg(target_os = "macos")]
    assert_eq!(read_all(&root, &["la\u{308}ut.txt"])[0], texts[1]);
}

/// Evidence is stored under the path that was asked for, so it must not climb through `..`.
#[test]
fn a_path_through_a_parent_folder_stays_unreadable() {
    let scratch = ScratchDir::new("commit-tree-parent");
    let root = repository(&scratch);
    let texts = read_all(&root, &["src/../crlf.txt", "crlf.txt"]);
    assert_eq!(texts[0], None);
    assert_eq!(texts[0], one_by_one(&root, "src/../crlf.txt"));
    assert!(texts[1].is_some());
}

/// Git's answer can be cut anywhere, also inside the mark that ends a file.
#[test]
fn files_are_told_apart_however_the_answer_arrives() {
    let expected = [
        Some(b"text\n".to_vec()),
        None,
        Some(Vec::new()),
        Some(b"\nprefrontal.end.0 missing\n\n".to_vec()),
    ];
    let files = [0, 1, 2, 3];
    let end_name = BatchReader::new(&files).end_name;
    let mut answer = Vec::new();
    for text in &expected {
        match text {
            Some(text) => {
                answer.extend_from_slice(b"0123 blob 99\n");
                answer.extend_from_slice(text);
                answer.extend_from_slice(b"\n");
            }
            None => answer.extend_from_slice(b"4567 missing\n"),
        }
        answer.extend_from_slice(format!("{end_name} missing\n").as_bytes());
    }
    for size in 1..=answer.len() {
        let mut reader = BatchReader::new(&files);
        reader.end = format!("\n{end_name} missing\n").into_bytes();
        let mut texts = vec![Vec::new(); files.len()];
        let mut readable = vec![true; files.len()];
        for bytes in answer.chunks(size) {
            assert!(reader.push(
                bytes,
                &mut |index: usize, piece: FilePiece<'_>| match piece {
                    FilePiece::Bytes(bytes) => texts[index].extend_from_slice(bytes),
                    FilePiece::End => {}
                    FilePiece::Unreadable => readable[index] = false,
                }
            ));
        }
        assert_eq!(reader.finished, files.len());
        let got = texts
            .into_iter()
            .zip(readable)
            .map(|(text, readable)| readable.then_some(text))
            .collect::<Vec<_>>();
        assert_eq!(got, expected, "pieces of {size} bytes");
    }
}
