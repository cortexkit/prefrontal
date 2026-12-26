use super::*;
use crate::catalog_github_skill::{entry_from_parts, Bundle, Sources, MARKER};
use prefrontal_test_support::ScratchDir;
use std::path::PathBuf;

const SKILL: &[u8] = b"---\nname: folder-check\ndescription: Check folders\n---\nReview folders\n";
const MEMBER: &[u8] = b"#!/bin/sh\nexit 0\n";

struct Install {
    _scratch: ScratchDir,
    cache: BlobCache,
    marker: Entry,
    root: PathBuf,
    receipt: PathBuf,
}

impl Install {
    fn new() -> Self {
        Self::with(vec![
            File {
                path: "references/check.sh".into(),
                mode: "100755".into(),
                bytes: MEMBER.to_vec(),
            },
            File {
                path: "SKILL.md".into(),
                mode: "100644".into(),
                bytes: SKILL.to_vec(),
            },
        ])
    }

    fn with(files: Vec<File>) -> Self {
        let scratch = ScratchDir::new("github-skill-verify");
        let home = scratch.join("home");
        fs::create_dir(&home).unwrap();
        let source = Sources::test(scratch.join("data"), home.clone(), "http://127.0.0.1:1");
        let root = home.join(".agents/skills/folder-check");
        let bundle = Bundle {
            folder: "skills/folder-check".into(),
            files,
        };
        let marker = entry_from_parts(
            "github:owner/example#folder-check",
            &"1".repeat(40),
            &content_hash(&bundle.files).unwrap(),
        )
        .unwrap();
        source.save(&marker, &bundle).unwrap();
        assert!(source.reconcile(&[&marker]).is_empty());
        let receipt = source.receipt_path(&Marker::Github(marker.clone()));
        let cache = BlobCache::new(scratch.join("blobs")).with_github_skills(source);
        Self {
            _scratch: scratch,
            cache,
            marker,
            root,
            receipt,
        }
    }

    fn verify(&self) -> Option<Entry> {
        Entry::verify_installed(&self.root, Some(self.marker.name()), Some(&self.cache))
    }

    fn still_placed(&self) -> bool {
        self.cache
            .github_skills()
            .still_placed(&self.root, &Marker::Github(self.marker.clone()))
    }

    fn member(&self) -> PathBuf {
        self.root.join("references/check.sh")
    }
}

#[test]
fn verifies_installer_output_and_exact_reference_without_rewriting() {
    let install = Install::new();
    let marker_path = install.root.join(MARKER);
    let marker = fs::read(&marker_path).unwrap();
    let receipt = fs::read(&install.receipt).unwrap();
    assert_eq!(install.verify().as_ref(), Some(&install.marker));
    assert_eq!(
        Entry::verify_installed(&install.root, None, Some(&install.cache)).as_ref(),
        Some(&install.marker)
    );
    assert!(Entry::verify_installed(
        &install.root,
        Some("github:other/example#folder-check"),
        Some(&install.cache)
    )
    .is_none());
    assert_eq!(fs::read(marker_path).unwrap(), marker);
    assert_eq!(fs::read(install.receipt).unwrap(), receipt);
}

#[test]
fn changed_member_stray_file_and_empty_directory_are_unverified() {
    let install = Install::new();
    fs::write(install.member(), b"changed member\n").unwrap();
    assert!(install.verify().is_none());
    fs::write(install.member(), MEMBER).unwrap();
    assert_eq!(install.verify().as_ref(), Some(&install.marker));

    let stray = install.root.join(".DS_Store");
    fs::write(&stray, b"stray").unwrap();
    assert!(install.verify().is_none());
    fs::remove_file(stray).unwrap();

    let empty = install.root.join("references/empty");
    fs::create_dir(&empty).unwrap();
    assert!(install.verify().is_none());
    fs::remove_dir(empty).unwrap();
    assert_eq!(install.verify().as_ref(), Some(&install.marker));
}

#[cfg(unix)]
#[test]
fn symlinks_and_fifo_inside_references_are_unverified() {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::symlink;

    let install = Install::new();
    let added = install.root.join("references/added-link");
    symlink("check.sh", &added).unwrap();
    assert!(install.verify().is_none());
    fs::remove_file(&added).unwrap();

    let pipe = std::ffi::CString::new(added.as_os_str().as_bytes()).unwrap();
    // SAFETY: the path points into the test scratch directory and is NUL-terminated.
    assert_eq!(unsafe { libc::mkfifo(pipe.as_ptr(), 0o600) }, 0);
    assert!(install.verify().is_none());
    fs::remove_file(added).unwrap();

    let member_outside = install._scratch.join("check.sh");
    fs::rename(install.member(), &member_outside).unwrap();
    symlink(member_outside, install.member()).unwrap();
    assert!(install.verify().is_none());
}

#[cfg(unix)]
#[test]
fn unix_verification_uses_installed_modes_and_ignores_the_cache_receipt() {
    use std::os::unix::fs::PermissionsExt;

    let install = Install::new();
    assert_eq!(install.verify().as_ref(), Some(&install.marker));
    fs::set_permissions(install.member(), fs::Permissions::from_mode(0o645)).unwrap();
    assert!(install.verify().is_none(), "other-executable is not 100755");
    fs::set_permissions(install.member(), fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(install.verify().as_ref(), Some(&install.marker));

    fs::write(install.member(), b"updated\n").unwrap();
    assert!(install.verify().is_none());
    fs::remove_file(&install.receipt).unwrap();
    assert!(install.verify().is_none());
    fs::write(install.member(), MEMBER).unwrap();
    assert_eq!(install.verify().as_ref(), Some(&install.marker));
    assert_eq!(
        Entry::verify_installed(&install.root, None, None).as_ref(),
        Some(&install.marker)
    );
}

#[test]
fn receipt_modes_require_an_exact_path_set_and_use_only_installed_bytes() {
    let install = Install::new();
    let cache_path = install.cache.github_skills().cache_path(&install.marker);
    fs::remove_dir_all(cache_path).unwrap();
    // Exercise receipt-mode verification on Unix too, without relying on the
    // host's executable bits or on the cache copy of the bundle.
    let verify = || {
        let marker = Marker::Github(install.marker.clone());
        let modes = Modes::from_receipt(&install.cache.github_skills(), &marker)?;
        verify_content(&install.root, &marker, modes, |_, _| false)
    };
    assert_eq!(verify(), Some(()));
    fs::write(install.member(), b"changed member\n").unwrap();
    assert_eq!(verify(), None);
    fs::write(install.member(), MEMBER).unwrap();

    let original: serde_json::Value =
        serde_json::from_slice(&fs::read(&install.receipt).unwrap()).unwrap();
    for changed in [
        serde_json::json!([["SKILL.md", "100644"]]),
        serde_json::json!([
            ["SKILL.md", "100644"],
            ["references/check.sh", "100755"],
            ["references/absent.md", "100644"]
        ]),
        serde_json::json!([
            ["SKILL.md", "100644"],
            ["references/check.sh", "100755"],
            ["SKILL.md", "100644"]
        ]),
    ] {
        let mut receipt = original.clone();
        receipt["paths"] = changed;
        fs::write(&install.receipt, serde_json::to_vec(&receipt).unwrap()).unwrap();
        assert_eq!(verify(), None);
    }
    fs::remove_file(&install.receipt).unwrap();
    assert_eq!(verify(), None);
}

#[test]
fn files_a_file_manager_or_python_adds_are_no_change() {
    let install = Install::new();
    let references = install.root.join("references");
    for added in [
        install.root.join(".DS_Store"),
        install.root.join("desktop.ini"),
        references.join("Thumbs.db"),
    ] {
        fs::write(added, b"added").unwrap();
    }
    fs::create_dir(references.join("__pycache__")).unwrap();
    fs::write(references.join("__pycache__/check.pyc"), b"added").unwrap();
    assert!(install.still_placed());

    let note = references.join("note.md");
    fs::write(&note, b"mine").unwrap();
    assert!(!install.still_placed(), "a new file");
    fs::remove_file(note).unwrap();
    fs::write(install.member(), b"mine").unwrap();
    assert!(!install.still_placed(), "a changed file");
    fs::remove_file(install.member()).unwrap();
    assert!(!install.still_placed(), "a missing file");
}

#[test]
fn a_skill_that_brings_such_a_file_itself_is_unchanged_with_it() {
    let file = |path: &str, bytes: &[u8]| File {
        path: path.into(),
        mode: "100644".into(),
        bytes: bytes.to_vec(),
    };
    let install = Install::with(vec![
        file("SKILL.md", SKILL),
        file(".DS_Store", b"shipped"),
        file("scripts/__pycache__/check.pyc", b"shipped"),
    ]);
    assert!(install.still_placed());
    fs::write(install.root.join("scripts/.DS_Store"), b"added").unwrap();
    assert!(install.still_placed());
}

#[test]
fn without_readable_modes_the_bytes_decide() {
    let install = Install::with(vec![File {
        path: "SKILL.md".into(),
        mode: "100644".into(),
        bytes: SKILL.to_vec(),
    }]);
    let marker = Marker::Github(install.marker.clone());
    let verify = || verify_content(&install.root, &marker, Modes::Unknown, |_, _| false);
    assert_eq!(verify(), Some(()));
    fs::write(install.root.join("SKILL.md"), b"changed\n").unwrap();
    assert_eq!(verify(), None);
}
