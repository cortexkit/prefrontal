#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::placement::set_after_exchange_hook_for_test;
use super::placement::{
    placeable, read_marker, reserved_on_windows, set_before_exchange_hook_for_test, STAGED_PREFIX,
};
use super::test_computer::*;
use super::*;
use package::PACKAGE_MARKER;
use std::fs;

#[test]
fn a_package_is_placed_with_its_files_modes_and_marker_and_without_its_manifest() {
    let computer = Computer::new("skill-package-place");
    let pin = computer.package(
        PACKAGE,
        "1.2.0",
        &[
            ("SKILL.md", 0o644, SKILL.as_bytes()),
            ("scripts/check.sh", 0o755, b"#!/bin/sh\n"),
            ("references/deep/notes.md", 0o600, b"notes\n"),
        ],
    );
    assert!(computer.pass(&[computer.wanted(&pin)]).is_empty());

    let folder = computer.folder();
    assert_eq!(computer.text(), SKILL);
    assert!(folder.join("references/deep/notes.md").is_file());
    assert!(!folder.join("ck.json").exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &str| {
            fs::metadata(folder.join(path))
                .unwrap()
                .permissions()
                .mode()
                & 0o777
        };
        assert_eq!(mode("scripts/check.sh"), 0o755);
        assert_eq!(mode("references/deep/notes.md"), 0o644);
    }
    let marker: Value =
        serde_json::from_slice(&fs::read(folder.join(PACKAGE_MARKER)).unwrap()).unwrap();
    assert_eq!(marker["package"], PACKAGE);
    assert_eq!(marker["version"], "1.2.0");
    assert_eq!(marker["archive_sha256"], pin.archive_sha256);
    // The marker holds for exactly these files, on every host.
    let verify = || Marker::verify_installed(&folder, Some(PACKAGE), Some(&computer.cache));
    assert!(matches!(verify(), Some(Marker::Package(_))));
    assert_eq!(
        marker_source(&folder, "folder-check").unwrap(),
        "@example/skill-folder-check 1.2.0"
    );
    fs::write(folder.join("references/deep/notes.md"), b"changed\n").unwrap();
    assert!(verify().is_none());
    assert!(
        package_marker(&folder).is_some(),
        "a changed folder still says whose it is"
    );
}

#[test]
fn the_folder_name_is_the_short_name_without_the_kind_prefix() {
    use crate::catalog_skill::folder_name;
    for (package, folder) in [
        ("@cortexkit/skill-work-tool", Some("work-tool")),
        ("@cortexkit/mutation-proof", Some("mutation-proof")),
        ("@cortexkit/skill", Some("skill")),
        ("@cortexkit/skill-", None),
        ("mutation-proof", None),
        ("github:example/demo#folder-check", None),
    ] {
        assert_eq!(folder_name(package), folder, "{package}");
    }
}

#[test]
fn a_foreign_folder_stays_and_is_reported() {
    let computer = Computer::new("skill-package-foreign");
    let pin = computer.simple("1.0.0");
    fs::create_dir_all(computer.folder()).unwrap();
    fs::write(computer.folder().join("SKILL.md"), "hand-written").unwrap();
    let wanted = [computer.wanted(&pin)];
    let failures = computer.pass(&wanted);
    assert_eq!(failures[PACKAGE].code, "skill_placement_conflict");
    assert_eq!(failures[PACKAGE].detail["version"], "1.0.0");
    assert_eq!(computer.text(), "hand-written");
    assert!(computer.pass(&[]).is_empty());
    assert_eq!(computer.text(), "hand-written");

    fs::remove_dir_all(computer.folder()).unwrap();
    assert!(computer.pass(&wanted).is_empty());
    // Removal takes only a folder that still carries our marker.
    fs::remove_file(computer.folder().join(PACKAGE_MARKER)).unwrap();
    assert!(computer.pass(&[]).is_empty());
    assert!(computer.folder().exists());
}

/// A marker alone doesn't make a folder ours: someone may have copied it along
/// with the skill, or restored it from a backup.
#[test]
fn a_package_leaves_a_reference_folder_that_nothing_here_installed() {
    let computer = Computer::new("skill-package-copied-reference");
    let pin = computer.simple("1.0.0");
    let github = Wanted::Github(computer.github(REFERENCE, "from GitHub"));
    assert!(computer.pass(&[github]).is_empty());
    let kept = computer.scratch.join("kept");
    fs::rename(computer.folder(), &kept).unwrap();
    assert!(computer.pass(&[]).is_empty());
    fs::rename(&kept, computer.folder()).unwrap();

    let failures = computer.pass(&[computer.wanted(&pin)]);
    assert_eq!(failures[PACKAGE].code, "skill_placement_conflict");
    assert_eq!(computer.text(), "from GitHub");
}

/// Someone starts a skill of their own from a copy of an installed one. The copy says it is
/// the installed skill, but that skill's folder has another name.
#[test]
fn a_package_leaves_a_copy_of_an_installed_skill_under_another_name() {
    let computer = Computer::new("skill-package-copied-installed");
    let other = "github:example/demo#other-check";
    let github = Wanted::Github(computer.github(other, "from GitHub"));
    assert!(computer.pass(std::slice::from_ref(&github)).is_empty());
    let source = computer.skills().join("other-check");
    fs::create_dir(computer.folder()).unwrap();
    for file in ["SKILL.md", MARKER] {
        fs::copy(source.join(file), computer.folder().join(file)).unwrap();
    }

    let wanted = [computer.wanted(&computer.simple("1.0.0")), github];
    // The copy is safe from the start, not only once it was edited.
    for own_file in [None, Some(computer.folder().join("mine.md"))] {
        if let Some(own_file) = &own_file {
            fs::write(own_file, "mine").unwrap();
        }
        let failures = computer.pass(&wanted);
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert_eq!(failures[PACKAGE].code, "skill_placement_conflict");
        assert_eq!(computer.text(), "from GitHub");
        assert!(own_file.is_none_or(|own_file| own_file.is_file()));
        assert!(source.join("SKILL.md").is_file());
    }
}

/// Someone copied a package's folder over the one of a GitHub skill. Both markers lie in it
/// now, and neither source can claim what the folder holds.
#[test]
fn a_folder_with_both_kinds_of_marker_belongs_to_neither_source() {
    let computer = Computer::new("skill-package-both-markers");
    let package = computer.wanted(&computer.simple("1.0.0"));
    let github = Wanted::Github(computer.github(REFERENCE, "from GitHub"));
    let package_marker = computer.folder().join(PACKAGE_MARKER);
    assert!(computer.pass(&[package]).is_empty());
    let marker = fs::read(&package_marker).unwrap();
    assert!(computer.pass(std::slice::from_ref(&github)).is_empty());
    assert!(!package_marker.exists());
    fs::write(&package_marker, marker).unwrap();

    let failures = computer.pass(&[github]);
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[REFERENCE].code, "skill_placement_conflict");
    computer.pass(&[]);
    assert_eq!(computer.text(), "from GitHub", "a removal leaves it too");
}

#[test]
fn a_package_and_a_reference_for_one_folder_end_up_the_same_in_either_order() {
    for package_first in [true, false] {
        let computer = Computer::new("skill-package-both");
        let pin = computer.simple("1.0.0");
        let entry = computer.github(REFERENCE, "from GitHub");
        let (package, github) = (computer.wanted(&pin), Wanted::Github(entry));
        let both = if package_first {
            assert!(computer.pass(std::slice::from_ref(&package)).is_empty());
            [package.clone(), github.clone()]
        } else {
            assert!(computer.pass(std::slice::from_ref(&github)).is_empty());
            assert_eq!(computer.text(), "from GitHub");
            [github.clone(), package.clone()]
        };
        for _ in 0..2 {
            let reported = computer.pass(&both);
            assert_eq!(reported.len(), 1, "{reported:?}");
            assert_eq!(reported[REFERENCE].code, "skill_placement_replaced");
            assert_eq!(reported[REFERENCE].detail["replaced_by"], PACKAGE);
            assert!(computer.text().ends_with("Version 1.0.0\n"));
            assert!(matches!(
                read_marker(&computer.folder()),
                Some(Marker::Package(_))
            ));
        }
        // The package goes, and the reference gets the folder.
        assert!(computer.pass(std::slice::from_ref(&github)).is_empty());
        assert_eq!(computer.text(), "from GitHub");
        assert!(matches!(
            read_marker(&computer.folder()),
            Some(Marker::Github(_))
        ));
        assert!(computer.pass(&[]).is_empty());
        assert!(!computer.folder().exists());
        assert!(computer.others().is_empty());
    }
}

#[test]
fn a_removed_package_leaves_even_if_the_reference_cannot_be_fetched() {
    let computer = Computer::new("skill-package-reference-offline");
    let pin = computer.simple("1.0.0");
    assert!(computer.pass(&[computer.wanted(&pin)]).is_empty());
    let absent = entry_from_parts(REFERENCE, &"2".repeat(40), &"4".repeat(64)).unwrap();
    let failures = computer.pass(&[Wanted::Github(absent)]);
    assert_eq!(failures[REFERENCE].code, "skill_source_unavailable");
    assert!(!computer.folder().exists());
}

#[test]
fn a_package_that_cannot_be_placed_leaves_the_folder_to_the_reference() {
    let computer = Computer::new("skill-package-unsupported");
    let entry = computer.github(REFERENCE, "from GitHub");
    for files in [
        vec![("GUIDE.md", 0o644, SKILL.as_bytes())],
        // Neither source may bring a file that passes for one of our markers.
        vec![
            ("SKILL.md", 0o644, SKILL.as_bytes()),
            (".prefrontal-github-skill.json", 0o644, b"{}".as_slice()),
        ],
        vec![
            ("SKILL.md", 0o644, SKILL.as_bytes()),
            (".Prefrontal-Skill-Package.json", 0o644, b"{}".as_slice()),
        ],
    ] {
        let pin = computer.package(PACKAGE, "1.0.0", &files);
        let failures = computer.pass(&[computer.wanted(&pin), Wanted::Github(entry.clone())]);
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert_eq!(failures[PACKAGE].code, "skill_package_unsupported");
        assert_eq!(computer.text(), "from GitHub");
    }
    assert!(!placeable(PACKAGE_MARKER));
}

#[test]
fn a_second_package_for_the_same_folder_waits_for_the_first() {
    let computer = Computer::new("skill-package-two-packages");
    let other = "@other/skill-folder-check";
    let first = computer.wanted(&computer.simple("1.0.0"));
    let second = computer.wanted(&computer.package(
        other,
        "2.0.0",
        &[("SKILL.md", 0o644, b"other package")],
    ));
    assert!(computer.pass(std::slice::from_ref(&first)).is_empty());
    let failures = computer.pass(&[second.clone(), first]);
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[other].code, "skill_placement_conflict");
    assert!(computer.text().ends_with("Version 1.0.0\n"));
    assert!(computer.pass(&[second]).is_empty());
    assert_eq!(computer.text(), "other package");
}

/// The states a crash can leave during an update, each repaired by the next pass.
#[test]
fn an_update_cut_off_at_any_step_leaves_a_whole_folder_or_is_finished_by_the_next_pass() {
    let version = |folder: &Path| {
        let text = fs::read_to_string(folder.join("SKILL.md")).unwrap();
        text.lines().last().unwrap().to_owned()
    };
    for step in ["staged", "swapped", "moved_aside", "first_install"] {
        let computer = Computer::new("skill-package-crash");
        let old = computer.wanted(&computer.simple("1.0.0"));
        let new = computer.wanted(&computer.simple("2.0.0"));
        let record = computer.scratch.join("data/placed/folder-check");
        assert!(computer.pass(std::slice::from_ref(&old)).is_empty());
        let old_record = fs::read(&record).unwrap();
        let staged = computer.skills().join(format!("{STAGED_PREFIX}cut"));
        match step {
            // The new folder is written, and the old one still lies in place.
            "staged" => {
                fs::create_dir(&staged).unwrap();
                fs::write(staged.join("SKILL.md"), "half a file").unwrap();
                assert_eq!(version(&computer.folder()), "Version 1.0.0");
            }
            // The folders are exchanged, but the record still names the old one.
            "swapped" => {
                assert!(computer.pass(std::slice::from_ref(&new)).is_empty());
                fs::write(&record, &old_record).unwrap();
                fs::create_dir(&staged).unwrap();
                assert_eq!(version(&computer.folder()), "Version 2.0.0");
            }
            // Only where folders can't be exchanged: the old one is out of the way.
            "moved_aside" => {
                let aside = computer.skills().join(".prefrontal-previous-cut");
                fs::create_dir(&aside).unwrap();
                fs::rename(computer.folder(), aside.join("skill")).unwrap();
            }
            _ => {
                fs::remove_dir_all(computer.folder()).unwrap();
                fs::remove_file(&record).unwrap();
            }
        }
        assert!(
            computer.pass(std::slice::from_ref(&new)).is_empty(),
            "{step}"
        );
        assert_eq!(version(&computer.folder()), "Version 2.0.0", "{step}");
        let marker = read_marker(&computer.folder()).unwrap();
        assert_eq!(
            serde_json::from_slice::<Marker>(&fs::read(&record).unwrap()).unwrap(),
            marker,
            "{step}"
        );
        assert!(computer.pass(&[]).is_empty());
        assert!(!computer.folder().exists(), "{step}");
    }
}

/// While an update is under way, a person moves the old folder away and puts their own in
/// its place. The update must not take that folder for the old version and delete it.
#[test]
fn a_folder_someone_puts_in_place_during_an_update_is_given_back() {
    let computer = Computer::new("skill-package-replaced-midway");
    let old = computer.wanted(&computer.simple("1.0.0"));
    let new = computer.wanted(&computer.simple("2.0.0"));
    assert!(computer.pass(&[old]).is_empty());
    let (folder, moved) = (computer.folder(), computer.scratch.join("moved"));
    set_before_exchange_hook_for_test({
        let (folder, moved) = (folder.clone(), moved.clone());
        move || {
            fs::rename(&folder, moved).unwrap();
            fs::create_dir(&folder).unwrap();
            fs::write(folder.join("SKILL.md"), "hand-written").unwrap();
        }
    });

    let failures = computer.pass(&[new]);
    assert!(moved.is_dir(), "the folder was replaced during the update");
    assert_eq!(computer.text(), "hand-written");
    assert!(read_marker(&folder).is_none());
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[PACKAGE].code, "skill_placement_conflict");
    assert!(computer.others().is_empty(), "no staged copy stays behind");
}

#[test]
fn a_placed_folder_someone_changed_is_neither_replaced_nor_removed() {
    let computer = Computer::new("skill-package-changed");
    let old = computer.wanted(&computer.simple("1.0.0"));
    let new = computer.wanted(&computer.simple("2.0.0"));
    let github = Wanted::Github(computer.github(REFERENCE, "from GitHub"));
    let own_file = computer.folder().join("references/mine.md");
    let record = computer.scratch.join("data/placed/folder-check");
    assert!(computer.pass(&[old]).is_empty());
    fs::create_dir(own_file.parent().unwrap()).unwrap();
    fs::write(&own_file, "mine").unwrap();

    let failures = computer.pass(std::slice::from_ref(&new));
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[PACKAGE].code, "skill_placement_conflict");
    assert_eq!(failures[PACKAGE].detail["reason"], "folder_changed");
    assert!(computer.text().ends_with("Version 1.0.0\n"));
    assert!(own_file.is_file());
    assert!(computer.others().is_empty(), "no staged copy stays behind");

    // Without the change the update goes on by itself.
    fs::remove_dir_all(own_file.parent().unwrap()).unwrap();
    assert!(computer.pass(&[new]).is_empty());
    assert!(computer.text().ends_with("Version 2.0.0\n"));

    // Nor does another skill get the folder when the package goes.
    fs::write(computer.folder().join("SKILL.md"), "edited").unwrap();
    let failures = computer.pass(&[github]);
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[REFERENCE].code, "skill_placement_conflict");
    assert_eq!(computer.text(), "edited");
    assert!(!record.exists(), "the folder is no longer Prefrontal's");
}

#[test]
fn a_changed_folder_of_a_removed_skill_stays_without_a_report() {
    let computer = Computer::new("skill-package-changed-removed");
    assert!(computer
        .pass(&[computer.wanted(&computer.simple("1.0.0"))])
        .is_empty());
    let own_file = computer.folder().join("mine.md");
    fs::write(&own_file, "mine").unwrap();
    assert!(computer.pass(&[]).is_empty());
    assert!(own_file.is_file());
    assert!(!computer.sources.has_placement_records());
}

#[test]
fn a_file_someone_adds_during_an_update_is_given_back() {
    let computer = Computer::new("skill-package-changed-midway");
    let old = computer.wanted(&computer.simple("1.0.0"));
    let new = computer.wanted(&computer.simple("2.0.0"));
    assert!(computer.pass(&[old]).is_empty());
    let own_file = computer.folder().join("mine.md");
    set_before_exchange_hook_for_test({
        let own_file = own_file.clone();
        move || fs::write(own_file, "mine").unwrap()
    });

    let failures = computer.pass(&[new]);
    assert_eq!(failures[PACKAGE].code, "skill_placement_conflict");
    assert!(own_file.is_file());
    assert!(computer.text().ends_with("Version 1.0.0\n"));
    assert!(computer.others().is_empty(), "no staged copy stays behind");
}

/// An edit can come right before the folders change places, and the installed name can be
/// taken or gone before they change back. The person's files stay on the computer either way,
/// and the refusal says where.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_changed_folder_that_cannot_be_given_back_is_kept_and_named() {
    for moved_away in [true, false] {
        let computer = Computer::new("skill-package-kept");
        let old = computer.wanted(&computer.simple("1.0.0"));
        let new = computer.wanted(&computer.simple("2.0.0"));
        assert!(computer.pass(&[old]).is_empty());
        let folder = computer.folder();
        set_before_exchange_hook_for_test({
            let first = folder.join("first.md");
            move || fs::write(first, "first").unwrap()
        });
        set_after_exchange_hook_for_test({
            let (folder, moved) = (folder.clone(), computer.scratch.join("moved"));
            move || {
                if moved_away {
                    fs::rename(folder, moved).unwrap();
                } else {
                    fs::write(folder.join("second.md"), "second").unwrap();
                }
            }
        });

        let failures = computer.pass(std::slice::from_ref(&new));
        assert_eq!(failures[PACKAGE].code, "skill_placement_conflict");
        let others = computer.others();
        assert_eq!(others.len(), 1, "{others:?}");
        assert!(others[0].starts_with("kept-folder-check-"), "{others:?}");
        let kept = computer.skills().join(&others[0]);
        assert_eq!(
            failures[PACKAGE].detail["kept"],
            json!([kept.display().to_string()])
        );
        assert!(failures[PACKAGE]
            .message
            .contains(&kept.display().to_string()));
        let changed = if moved_away {
            kept.join("skill/first.md")
        } else {
            assert!(folder.join("first.md").is_file());
            kept.join("skill/second.md")
        };
        assert!(changed.is_file());

        // The clean-up of folders that a crash left behind passes over it.
        let old = std::time::SystemTime::now() - Duration::from_secs(2 * 60 * 60);
        fs::File::open(&kept).unwrap().set_modified(old).unwrap();
        computer.pass(&[new]);
        assert!(changed.is_file());
        let (skills, _) = crate::knowhow::scan_skill_directory(&computer.skills(), "shared");
        assert!(skills.iter().all(|(skill, _)| skill.id == "folder-check"));
    }
}

#[test]
fn a_folder_left_by_a_crash_is_never_a_skill_and_is_cleared_later() {
    let computer = Computer::new("skill-package-abandoned");
    let wanted = [computer.wanted(&computer.simple("1.0.0"))];
    assert!(computer.pass(&wanted).is_empty());
    let staged = computer.skills().join(format!("{STAGED_PREFIX}left"));
    fs::create_dir(&staged).unwrap();
    fs::write(staged.join("SKILL.md"), SKILL).unwrap();
    let (skills, complete) = crate::knowhow::scan_skill_directory(&computer.skills(), "shared");
    assert!(complete);
    let ids: Vec<_> = skills.iter().map(|(skill, _)| skill.id.as_str()).collect();
    assert_eq!(ids, ["folder-check"]);
    // Another Prefrontal can still be writing a folder this recent.
    computer.pass(&wanted);
    assert!(staged.exists());
    #[cfg(unix)]
    {
        let old = std::time::SystemTime::now() - Duration::from_secs(2 * 60 * 60);
        fs::File::open(&staged).unwrap().set_modified(old).unwrap();
        computer.pass(&wanted);
        assert!(!staged.exists());
    }
}

#[test]
fn packages_from_before_the_standard_folder_are_placed_and_load() {
    use crate::catalog_skill::validate_skill;
    let computer = Computer::new("skill-package-old");
    let scripts = json!([{"path": "scripts/check.sh", "runs_with": "sh"}]);
    for (case, text, title) in [
        (
            "name differs",
            "---\nname: another-name\ndescription: Old style.\n---\nBody\n",
            "another-name",
        ),
        (
            "no front matter",
            "# Folder check\n\nLook twice.\n",
            "folder-check",
        ),
    ] {
        let pin = computer.package_with(
            PACKAGE,
            "0.9.0",
            &[
                ("SKILL.md", 0o644, text.as_bytes()),
                ("scripts/check.sh", 0o755, b"exit 0\n"),
            ],
            scripts.clone(),
        );
        let read = |hash: &str| computer.cache.read(hash).unwrap().unwrap();
        let skill = validate_skill(
            &pin,
            &read(&pin.manifest_sha256),
            &read(&pin.archive_sha256),
        )
        .unwrap();
        assert_eq!(skill.script_paths, ["scripts/check.sh"], "{case}");
        assert!(computer.pass(&[computer.wanted(&pin)]).is_empty(), "{case}");
        assert_eq!(computer.text(), text, "{case}");
        let (skills, _) = crate::knowhow::scan_skill_directory(&computer.skills(), "shared");
        assert_eq!(skills.len(), 1, "{case}");
        let skill = &skills[0].0;
        assert_eq!(
            (skill.id.as_str(), skill.title.as_str()),
            ("folder-check", title)
        );
        assert!(text.ends_with(&skill.body), "{case}");
        computer.pass(&[]);
    }
    // The same text in a folder nobody placed is no skill, as before.
    fs::create_dir_all(computer.folder()).unwrap();
    fs::write(computer.folder().join("SKILL.md"), "# No front matter\n").unwrap();
    let (skills, _) = crate::knowhow::scan_skill_directory(&computer.skills(), "shared");
    assert!(skills.is_empty());
}

#[test]
fn names_windows_cannot_store_are_known() {
    for reserved in [
        "con",
        "NUL",
        "aux.md",
        "com1",
        "LPT9.txt",
        "trailing.",
        "space ",
        "prn .txt",
    ] {
        assert!(reserved_on_windows(reserved), "{reserved}");
    }
    for plain in [
        "console", "com", "com0", "com10", "null.md", "SKILL.md", ".hidden", "é12",
    ] {
        assert!(!reserved_on_windows(plain), "{plain}");
    }
}

#[test]
fn a_package_without_a_verified_publisher_is_not_placed() {
    let computer = Computer::new("skill-package-publisher");
    let mut pin = computer.simple("1.0.0");
    pin.publisher = None;
    let failures = computer.pass(&[computer.wanted(&pin)]);
    assert_eq!(failures[PACKAGE].code, "catalog_publisher_unstated");
    assert!(!computer.folder().exists());
}

#[cfg(unix)]
#[test]
fn a_linked_skills_folder_takes_skills_of_both_kinds() {
    use std::os::unix::fs::symlink;
    for linked in [".agents", ".agents/skills"] {
        let computer = Computer::new("skill-folder-linked");
        let own = computer.scratch.join("dotfiles");
        fs::create_dir(&own).unwrap();
        let link = computer.scratch.join("home").join(linked);
        fs::create_dir_all(link.parent().unwrap()).unwrap();
        symlink(&own, &link).unwrap();

        let other = "@example/skill-other-check";
        let wanted = [
            Wanted::Github(computer.github(REFERENCE, "from GitHub")),
            computer.wanted(&computer.package(
                other,
                "1.0.0",
                &[("SKILL.md", 0o644, SKILL.as_bytes())],
            )),
        ];
        assert!(computer.pass(&wanted).is_empty(), "{linked}");
        assert_eq!(computer.text(), "from GitHub");
        assert!(link.is_symlink() && own.read_dir().unwrap().next().is_some());
        assert_eq!(computer.others(), ["other-check"]);

        let newer = Wanted::Github(computer.github(REFERENCE, "newer"));
        assert!(computer.pass(&[newer]).is_empty(), "{linked}");
        assert_eq!(computer.text(), "newer");
        assert!(computer.others().is_empty(), "the package's skill is gone");
        assert!(computer.pass(&[]).is_empty());
        assert!(!computer.folder().exists(), "{linked}");
        assert!(link.is_symlink());
    }
}

/// What `{reason}` was in the refusal of each wanted skill.
fn unusable(failures: &BTreeMap<String, CatalogRefusal>) -> String {
    let mut reasons: Vec<_> = failures
        .values()
        .map(|failure| {
            assert_eq!(failure.code, "skill_folder_unusable");
            let reason = failure
                .message
                .strip_prefix("Skills can't be placed in ~/.agents/skills: ")
                .and_then(|rest| {
                    rest.strip_suffix(". Check that it is a folder this account can write to.")
                })
                .unwrap_or_else(|| panic!("{}", failure.message));
            assert_eq!(failure.detail["error"], reason);
            reason.to_owned()
        })
        .collect();
    reasons.dedup();
    assert_eq!(reasons.len(), 1, "{reasons:?}");
    reasons.remove(0)
}

#[test]
fn a_skills_folder_that_cannot_be_used_is_named_with_its_cause() {
    let computer = Computer::new("skill-folder-file");
    let wanted = [
        computer.wanted(&computer.simple("1.0.0")),
        Wanted::Github(computer.github("github:example/demo#other-check", "text")),
    ];
    let agents = computer.scratch.join("home/.agents");
    fs::create_dir(&agents).unwrap();
    fs::write(computer.skills(), b"a file").unwrap();
    let failures = computer.pass(&wanted);
    assert_eq!(failures.len(), 2);
    assert_eq!(unusable(&failures), "it is a file, not a folder");

    // A file one level up is not what the message is about, so the system's own
    // error is passed on.
    fs::remove_dir_all(&agents).unwrap();
    fs::write(&agents, b"a file").unwrap();
    let system = fs::create_dir(computer.skills()).unwrap_err().to_string();
    assert_eq!(unusable(&computer.pass(&wanted)), system);

    fs::remove_file(&agents).unwrap();
    assert!(computer.pass(&wanted).is_empty());
}

#[cfg(unix)]
#[test]
fn a_skills_folder_without_write_permission_is_named_with_the_systems_error() {
    use std::os::unix::fs::PermissionsExt;
    let computer = Computer::new("skill-folder-read-only");
    let package = computer.wanted(&computer.simple("1.0.0"));
    let github = Wanted::Github(computer.github(REFERENCE, "from GitHub"));
    fs::create_dir_all(computer.skills()).unwrap();
    let mode = |mode| {
        fs::set_permissions(computer.skills(), fs::Permissions::from_mode(mode)).unwrap();
    };
    mode(0o555);
    let Err(system) = fs::create_dir(computer.skills().join("probe")) else {
        // Permissions don't bind the root user that some build servers run as.
        return;
    };
    let mut failures = computer.pass(&[github, package.clone()]);
    // Prefrontal serves the package without its folder, so it keeps its claim.
    assert_eq!(
        failures.remove(REFERENCE).unwrap().code,
        "skill_placement_replaced"
    );
    assert_eq!(unusable(&failures), system.to_string());
    mode(0o755);
    assert!(computer.pass(&[package]).is_empty());
}
