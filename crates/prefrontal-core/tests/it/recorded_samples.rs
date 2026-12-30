use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

/// README files that were edited after they were copied into this repository, to
/// shorten them or to remove private details.
const EDITED: [&str; 4] = [
    "test-vectors/fusiform-first-release-pending-v1/README.md",
    "test-vectors/fusiform-served-1060-v1/README.md",
    "test-vectors/fusiform-served-1070-v1/README.md",
    "test-vectors/tool-permission-notices-v1/README.md",
];

fn find_lists(dir: &Path, lists: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if path.is_dir() {
            if name != "node_modules" && name != "target" {
                find_lists(&path, lists);
            }
        } else if name.ends_with("SHA256SUMS") {
            lists.push(path);
        }
    }
}

/// Most folders of recorded samples have a `SHA256SUMS` file. A sample that is
/// edited by hand no longer shows what the other program really sent, and a
/// test that replays it would pass for the wrong reason.
#[test]
fn every_sample_matches_the_checksum_recorded_beside_it() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut lists = Vec::new();
    for dir in ["test-vectors", "crates"] {
        find_lists(&root.join(dir), &mut lists);
    }
    let mut checked = 0;
    let mut changed = Vec::new();
    let mut empty = Vec::new();
    for list in &lists {
        let folder = list.parent().unwrap();
        let before = checked;
        for line in std::fs::read_to_string(list).unwrap().lines() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (expected, name) = line.split_once(' ').unwrap();
            let file = folder.join(name.trim_start_matches([' ', '*']));
            // A list copied from another program can name files that weren't
            // copied into this repository.
            let Ok(bytes) = std::fs::read(&file) else {
                continue;
            };
            checked += 1;
            let shown = file.strip_prefix(&root).unwrap().display().to_string();
            if format!("{:x}", Sha256::digest(&bytes)) != expected
                && !EDITED.contains(&shown.replace('\\', "/").as_str())
            {
                changed.push(shown);
            }
        }
        // `shasum` without a file name sums its empty input and writes `-` for the name.
        if checked == before {
            empty.push(list.strip_prefix(&root).unwrap().display().to_string());
        }
    }
    assert!(empty.is_empty(), "lists that check nothing: {empty:#?}");
    assert!(checked > 6_000, "only {checked} samples were found");
    assert!(changed.is_empty(), "changed samples: {changed:#?}");
}
