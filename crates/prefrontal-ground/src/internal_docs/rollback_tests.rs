#[cfg(unix)]
use super::test_hooks;
#[cfg(unix)]
use crate::internal_docs::set_copy_before_write_hook_for_test;
use crate::internal_docs::{capture, content_hash, CopiedDocs, PreparedDocs, FILE_CAP};
use prefrontal_test_support::ScratchDir;
use std::collections::BTreeMap;
#[cfg(unix)]
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

const REPORT: &str = ".cortexkit/internal-docs/audits/report.md";
const FOLDER: &str = ".cortexkit/internal-docs/audits";
const KEPT: &str = "report.md.before-settle-";

fn write(root: &Path, path: &str, bytes: &str) {
    let destination = root.join(path);
    fs::create_dir_all(destination.parent().unwrap()).unwrap();
    fs::write(destination, bytes).unwrap();
}

/// Prepare the worker's files; the main checkout still holds what launch copied.
fn prepare(primary: &Path, files: &[(&str, &str)]) -> PreparedDocs {
    let worker = ScratchDir::new("rollback-worker");
    let mut hashes = BTreeMap::new();
    for (path, bytes) in files {
        write(worker.path(), path, bytes);
        if let Ok(launched) = fs::read(primary.join(path)) {
            hashes.insert(path.to_string(), content_hash(&launched));
        }
    }
    let snapshot = capture(worker.path().to_str().unwrap(), None).unwrap();
    PreparedDocs::prepare_with_launch_hashes(
        primary.to_str().unwrap(),
        "wi_0123456789abcdef",
        &[serde_json::to_string(&snapshot).unwrap()],
        Some(hashes),
    )
    .unwrap()
}

fn publish(primary: &Path) -> CopiedDocs {
    let copied = prepare(primary, &[(REPORT, "worker")]).copy().unwrap();
    assert_eq!(fs::read_to_string(primary.join(REPORT)).unwrap(), "worker");
    copied
}

/// Every file in the report's folder, by name.
fn folder(primary: &Path) -> BTreeMap<String, String> {
    fs::read_dir(primary.join(FOLDER))
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                fs::read_to_string(entry.path()).unwrap(),
            )
        })
        .collect()
}

#[test]
fn a_save_after_publication_survives_the_rollback() {
    for replaced in [false, true] {
        if replaced && cfg!(windows) {
            // The rollback guard's open handles refuse such a save on Windows.
            continue;
        }
        for in_place in [true, false] {
            let primary = ScratchDir::new("rollback-newer-save");
            if replaced {
                write(primary.path(), REPORT, "launch");
            }
            let copied = publish(primary.path());
            let report = primary.join(REPORT);
            if in_place {
                fs::write(&report, "owner's save").unwrap();
            } else {
                // Even the published bytes are somebody else's file under a new identity.
                let saved = primary.join("saved.md");
                fs::write(&saved, "worker").unwrap();
                fs::rename(saved, &report).unwrap();
            }
            let newer = fs::read_to_string(&report).unwrap();

            let notes = copied.roll_back();

            let mut files = folder(primary.path());
            assert_eq!(files.remove("report.md").as_ref(), Some(&newer));
            if replaced {
                let (kept, bytes) = files.pop_first().unwrap();
                assert_eq!(kept, format!("{KEPT}89abcdef"));
                assert_eq!(bytes, "launch");
                assert_eq!(notes.len(), 1);
                assert!(notes[0].contains(REPORT), "{notes:?}");
                assert!(notes[0].contains(&format!("{FOLDER}/{kept}")), "{notes:?}");
            } else {
                assert!(notes.is_empty(), "{notes:?}");
            }
            assert!(files.is_empty(), "{files:?}");
        }
    }
}

#[cfg(unix)]
#[test]
fn a_script_made_executable_after_publication_survives_the_rollback() {
    use std::os::unix::fs::PermissionsExt;
    let script = ".cortexkit/scripts/check.sh";
    for replaced in [false, true] {
        let primary = ScratchDir::new("rollback-chmod");
        if replaced {
            write(primary.path(), script, "launch");
        }
        let copied = prepare(primary.path(), &[(script, "worker")])
            .copy()
            .unwrap();
        let mode =
            |bits| fs::set_permissions(primary.join(script), PermissionsExt::from_mode(bits));
        mode(0o700).unwrap();

        let notes = copied.roll_back();

        assert_eq!(fs::read_to_string(primary.join(script)).unwrap(), "worker");
        let metadata = fs::metadata(primary.join(script)).unwrap();
        assert_ne!(metadata.permissions().mode() & 0o100, 0);
        let kept = format!("{script}.before-settle-89abcdef");
        if replaced {
            assert_eq!(fs::read_to_string(primary.join(&kept)).unwrap(), "launch");
            assert!(notes[0].contains(&kept), "{notes:?}");
        } else {
            assert!(notes.is_empty() && !primary.join(&kept).exists());
        }
    }
}

#[cfg(unix)]
#[test]
fn a_file_that_appears_during_the_rollback_is_never_replaced() {
    for saved_before in [false, true] {
        let primary = ScratchDir::new("rollback-third-file");
        write(primary.path(), REPORT, "launch");
        let copied = publish(primary.path());
        let mut versions = BTreeSet::from(["launch".to_string(), "worker".to_string()]);
        if saved_before {
            fs::write(primary.join(REPORT), "first save").unwrap();
            versions = BTreeSet::from(["launch".to_string(), "first save".to_string()]);
        }
        let root = primary.path().to_path_buf();
        test_hooks::set(&test_hooks::AFTER_MOVE_ASIDE, move || {
            // A crash here still leaves every version in the folder.
            assert_eq!(
                folder(&root).into_values().collect::<BTreeSet<_>>(),
                versions
            );
            fs::write(root.join(REPORT), "last save").unwrap();
        });

        let notes = copied.roll_back();

        let mut files = folder(primary.path());
        assert_eq!(files.remove("report.md").as_deref(), Some("last save"));
        assert!(files.keys().all(|name| name.starts_with(KEPT)), "{files:?}");
        for name in files.keys() {
            assert!(notes[0].contains(name.as_str()), "{notes:?}");
        }
        let mut expected = BTreeSet::from(["launch".to_string()]);
        if saved_before {
            expected.insert("first save".into());
        }
        assert_eq!(files.into_values().collect::<BTreeSet<_>>(), expected);
    }
}

/// The worker replaced the launched report by one of `size` bytes. Over `FILE_CAP` it is not
/// stored at delivery and settle takes it from the worker's checkout.
fn prepare_sized(primary: &Path, size: usize) -> PreparedDocs {
    let worker = ScratchDir::new("publication-sized-worker");
    write(worker.path(), REPORT, &"w".repeat(size));
    let snapshot = capture(worker.path().to_str().unwrap(), None).unwrap();
    let snapshot = serde_json::to_string(&snapshot).unwrap();
    let hashes = BTreeMap::from([(REPORT.to_string(), content_hash(b"launch"))]);
    let mut prepared = PreparedDocs::prepare_with_launch_hashes(
        primary.to_str().unwrap(),
        "wi_0123456789abcdef",
        std::slice::from_ref(&snapshot),
        Some(hashes),
    )
    .unwrap();
    prepared
        .prepare_worktree_fallback(worker.path().to_str(), &snapshot)
        .unwrap();
    prepared
}

/// The launch version is unchanged, so every new plan picks its path again, but a program holds
/// it open and Windows won't replace it.
#[test]
fn a_file_held_open_stays_and_the_copy_goes_beside_it() {
    for size in [6, FILE_CAP + 1] {
        let primary = ScratchDir::new("publication-held-open");
        write(primary.path(), REPORT, "launch");
        let prepared = prepare_sized(primary.path(), size);
        #[cfg(windows)]
        let writer = fs::OpenOptions::new()
            .write(true)
            .open(primary.join(REPORT))
            .unwrap();
        #[cfg(unix)]
        test_hooks::HELD_OPEN.set(true);

        let staged = prepared.stage_worktree_fallback().unwrap();
        prepared.publish_worktree_fallback(staged).unwrap().commit();
        prepared.copy().unwrap().commit();

        #[cfg(windows)]
        drop(writer);
        #[cfg(unix)]
        test_hooks::HELD_OPEN.set(false);
        assert_eq!(
            folder(primary.path()),
            BTreeMap::from([
                ("report.md".to_string(), "launch".to_string()),
                (
                    "report.wi_0123456789abcdef.md".to_string(),
                    "w".repeat(size)
                ),
            ])
        );
    }
}

#[cfg(unix)]
#[test]
fn a_completed_append_to_a_displaced_file_is_reported_and_kept() {
    use std::io::Write;

    for from_worktree in [false, true] {
        let primary = ScratchDir::new("publication-appended");
        write(primary.path(), REPORT, "launch");
        let mut writer = fs::OpenOptions::new()
            .append(true)
            .open(primary.join(REPORT))
            .unwrap();
        let size = if from_worktree { FILE_CAP + 1 } else { 6 };
        let prepared = prepare_sized(primary.path(), size);
        let copied = if from_worktree {
            let staged = prepared.stage_worktree_fallback().unwrap();
            prepared.publish_worktree_fallback(staged).unwrap()
        } else {
            prepared.copy().unwrap()
        };
        writer.write_all(b" open writer save").unwrap();
        drop(writer);

        let retained = copied.commit();
        assert_eq!(
            fs::read_to_string(primary.join(REPORT)).unwrap(),
            "w".repeat(size)
        );
        assert_eq!(retained.len(), 1, "{retained:?}");
        assert!(super::super::CARRIED_ROOTS
            .iter()
            .all(|root| !Path::new(&retained[0]).starts_with(root)));
        assert_eq!(
            fs::read_to_string(primary.join(&retained[0])).unwrap(),
            "launch open writer save"
        );
    }
}

/// Two saves while settle replaces the launch version: one before it swaps in the worker's file,
/// one after it noticed the first and before it swaps back.
#[cfg(unix)]
#[test]
fn two_saves_during_a_publication_are_both_kept() {
    for from_worktree in [false, true] {
        for in_place in [true, false] {
            let primary = ScratchDir::new("publication-two-saves");
            write(primary.path(), REPORT, "launch");
            let size = if from_worktree { FILE_CAP + 1 } else { 6 };
            let prepared = prepare_sized(primary.path(), size);
            let save = |bytes: &'static str| {
                let root = primary.path().to_path_buf();
                move || {
                    if in_place {
                        fs::write(root.join(REPORT), bytes).unwrap();
                    } else {
                        fs::write(root.join("editor.tmp"), bytes).unwrap();
                        fs::rename(root.join("editor.tmp"), root.join(REPORT)).unwrap();
                    }
                }
            };
            test_hooks::set(&test_hooks::BEFORE_EXCHANGE, save("first save"));
            test_hooks::set(&test_hooks::BEFORE_EXCHANGE_BACK, save("second save"));

            let staged = prepared.stage_worktree_fallback().unwrap();
            let refusal = if from_worktree {
                prepared.publish_worktree_fallback(staged).err()
            } else {
                prepared.copy().err()
            };

            let message = refusal
                .expect("settle can't take a path that is being edited")
                .message(primary.path().to_str().unwrap());
            let kept = format!("{KEPT}89abcdef");
            assert_eq!(
                folder(primary.path()),
                BTreeMap::from([
                    ("report.md".to_string(), "second save".to_string()),
                    (kept.clone(), "first save".to_string()),
                ]),
                "from_worktree {from_worktree}, in_place {in_place}"
            );
            assert!(
                message.contains(REPORT) && message.contains(&kept),
                "{message}"
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn a_refused_copy_names_the_version_an_earlier_file_left_behind() {
    let primary = ScratchDir::new("rollback-refusal");
    write(primary.path(), REPORT, "launch");
    let blocked = ".cortexkit/internal-docs/audits/summary.md";
    let prepared = prepare(primary.path(), &[(REPORT, "worker"), (blocked, "worker")]);
    let root = primary.path().to_path_buf();
    set_copy_before_write_hook_for_test(
        primary.path(),
        Some(blocked.into()),
        Some(std::sync::Arc::new(move || {
            fs::write(root.join(REPORT), "owner's save").unwrap();
            std::os::unix::fs::symlink("missing", root.join(blocked)).unwrap();
        })),
    );
    let refusal = prepared.copy().err().unwrap();
    set_copy_before_write_hook_for_test(primary.path(), None, None);

    let message = refusal.message(primary.path().to_str().unwrap());
    let kept = format!("{REPORT}.before-settle-89abcdef");
    assert!(message.contains(&kept), "{message}");
    assert_eq!(
        fs::read_to_string(primary.join(REPORT)).unwrap(),
        "owner's save"
    );
    assert_eq!(fs::read_to_string(primary.join(kept)).unwrap(), "launch");
}

#[cfg(unix)]
#[test]
fn a_deleted_publication_gives_the_path_back_to_the_earlier_version() {
    let primary = ScratchDir::new("rollback-deleted");
    write(primary.path(), REPORT, "launch");
    let copied = publish(primary.path());
    fs::remove_file(primary.join(REPORT)).unwrap();
    assert!(copied.roll_back().is_empty());
    assert_eq!(
        folder(primary.path()),
        BTreeMap::from([("report.md".to_string(), "launch".to_string())])
    );
}
