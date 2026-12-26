use super::*;
use std::fs;

#[test]
fn hydration_windows_relative_walk_and_readonly_round_trip() {
    let (_scratch, scratch) = canonical_hydration_scratch("windows-hydration-readonly");
    let source = scratch.join("source");
    let worker = scratch.join("worker");
    fs::create_dir_all(source.join("cache/nested")).unwrap();
    fs::create_dir(&worker).unwrap();
    let path = source.join("cache/nested/ü𐐀.txt");
    fs::write(&path, b"source contents").unwrap();
    let mut permissions = fs::metadata(&path).unwrap().permissions();
    permissions.set_readonly(true);
    fs::set_permissions(&path, permissions.clone()).unwrap();
    let source_root = Root::open(&source).unwrap();
    let worker_root = Root::open(&worker).unwrap();
    let mut omissions = Vec::new();
    copy(
        &source_root,
        &source.join("cache"),
        &worker_root,
        &worker.join("cache"),
        HydrationStrategy::Copy,
        None,
        FileCopy::Merge,
        &mut omissions,
    )
    .unwrap();
    assert!(omissions.is_empty());
    assert!(complete(&worker_root, &worker.join("cache")).unwrap());
    let destination = worker.join("cache/nested/ü𐐀.txt");
    assert_eq!(fs::read(&destination).unwrap(), b"source contents");
    assert!(fs::metadata(&destination).unwrap().permissions().readonly());
    let mut leaves = BTreeMap::new();
    fingerprints(&worker_root, &worker.join("cache"), true, &mut leaves).unwrap();
    assert!(leaves["cache/nested/ü𐐀.txt"].starts_with("windows-metadata-v1:file:"));
    remove(&worker_root, &worker.join("cache")).unwrap();
    assert!(!worker.join("cache").exists());
    permissions.set_readonly(false);
    fs::set_permissions(&path, permissions).unwrap();
}

#[test]
fn hydration_windows_junction_leaf_is_omitted_and_ancestor_is_refused() {
    let (_scratch, scratch) = canonical_hydration_scratch("windows-hydration-junction");
    let source = scratch.join("source");
    let worker = scratch.join("worker");
    let outside = scratch.join("outside");
    for path in [&source, &worker, &outside] {
        fs::create_dir(path).unwrap();
    }
    fs::write(outside.join("private"), b"must not be copied").unwrap();
    fs::write(source.join("input"), b"must not escape").unwrap();
    junction_for_test(&outside, &source.join("alias"));
    junction_for_test(&outside, &worker.join("alias"));
    let source_root = Root::open(&source).unwrap();
    let worker_root = Root::open(&worker).unwrap();
    let mut omissions = Vec::new();
    let mut run = |input: &str, output: &str| {
        copy(
            &source_root,
            &source.join(input),
            &worker_root,
            &worker.join(output),
            HydrationStrategy::Copy,
            None,
            FileCopy::Merge,
            &mut omissions,
        )
    };
    assert!(run("alias/private", "private")
        .unwrap_err()
        .to_string()
        .contains("refusing unsafe hydration ancestor"));
    assert!(run("input", "alias/input")
        .unwrap_err()
        .to_string()
        .contains("refusing unsafe hydration ancestor"));
    run("alias", "copied-alias").unwrap();
    assert_eq!(omissions.len(), 1);
    assert_eq!(omissions[0].path, "alias");
    assert!(omissions[0].reason.contains("0xa0000003"));
    assert!(!worker.join("copied-alias").exists());
    assert!(!worker.join("private").exists());
    assert!(!outside.join("input").exists());
    remove(&worker_root, &worker.join("alias")).unwrap();
    assert_eq!(
        fs::read(outside.join("private")).unwrap(),
        b"must not be copied"
    );
}

#[test]
fn hydration_windows_pinned_roots_and_swapped_ancestors_do_not_redirect() {
    let (_scratch, scratch) = canonical_hydration_scratch("windows-hydration-pinned");
    let source = scratch.join("source");
    let worker = scratch.join("worker");
    let outside = scratch.join("outside");
    fs::create_dir_all(source.join("nested")).unwrap();
    fs::create_dir_all(worker.join("nested")).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::write(source.join("nested/input"), b"source").unwrap();
    fs::write(outside.join("input"), b"protected").unwrap();
    let source_alias = scratch.join("source-alias");
    let worker_alias = scratch.join("worker-alias");
    junction_for_test(&source, &source_alias);
    junction_for_test(&worker, &worker_alias);
    let source_root = Root::open(&source_alias).unwrap();
    let worker_root = Root::open(&worker_alias).unwrap();
    for alias in [&source_alias, &worker_alias] {
        fs::remove_dir(alias).unwrap();
        junction_for_test(&outside, alias);
    }
    let (source_for_swap, worker_for_swap, outside_for_swap) =
        (source.clone(), worker.clone(), outside.clone());
    BEFORE_COPY.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            for root in [&source_for_swap, &worker_for_swap] {
                let ancestor = root.join("nested");
                fs::rename(&ancestor, root.join("saved")).unwrap();
                junction_for_test(&outside_for_swap, &ancestor);
            }
        }));
    });
    copy(
        &source_root,
        &source_alias.join("nested/input"),
        &worker_root,
        &worker_alias.join("nested/input"),
        HydrationStrategy::Copy,
        None,
        FileCopy::Merge,
        &mut Vec::new(),
    )
    .unwrap();
    assert_eq!(fs::read(worker.join("saved/input")).unwrap(), b"source");
    assert_eq!(fs::read(outside.join("input")).unwrap(), b"protected");
}

#[test]
fn hydration_windows_symlink_is_recreated_or_reported_as_an_omission() {
    use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_PRIVILEGE_NOT_HELD};
    let (_scratch, scratch) = canonical_hydration_scratch("windows-hydration-link");
    let source = scratch.join("source");
    let worker = scratch.join("worker");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&worker).unwrap();
    fs::write(source.join("target.txt"), b"never read as link content").unwrap();
    let source_root = Root::open(&source).unwrap();
    let worker_root = Root::open(&worker).unwrap();
    let source_link = source.join("link");
    let destination = worker.join("link");
    let mut omissions = Vec::new();
    let fixture = std::os::windows::fs::symlink_file("target.txt", &source_link);
    if let Err(error) = fixture {
        assert!(
            matches!(error.raw_os_error(), Some(e) if e == ERROR_PRIVILEGE_NOT_HELD as i32 || e == ERROR_ACCESS_DENIED as i32),
            "unexpected fixture error: {error}"
        );
        // A host that cannot create a source link still exercises the real set-reparse
        // call and omission recording with a valid relative link buffer.
        let outcome =
            windows::relative_symlink_for_test(&worker_root, "link", "target.txt").unwrap();
        record_link_copy(
            outcome,
            &source_link,
            &destination,
            &mut CopyState {
                strategy: HydrationStrategy::Copy,
                whole: false,
                copied_leaves: None,
                source_root: &source_root,
                omissions: &mut omissions,
            },
        )
        .unwrap();
    } else {
        copy(
            &source_root,
            &source_link,
            &worker_root,
            &destination,
            HydrationStrategy::Copy,
            None,
            FileCopy::Merge,
            &mut omissions,
        )
        .unwrap();
    }
    if omissions.is_empty() {
        assert_eq!(
            fs::read_link(&destination).unwrap(),
            Path::new("target.txt")
        );
        assert_eq!(
            read_leaf_link(&worker_root, &destination).unwrap(),
            b"target.txt"
        );
        assert!(fs::symlink_metadata(destination)
            .unwrap()
            .file_type()
            .is_symlink());
        assert!(!worker.join("target.txt").exists());
        eprintln!("Windows symbolic-link outcome: link created");
    } else {
        assert_eq!(omissions.len(), 1);
        assert_eq!(omissions[0].path, "link");
        assert!(omissions[0].reason.contains("refused"));
        assert_eq!(
            fs::read_dir(&worker).unwrap().count(),
            0,
            "refused placeholder must be removed"
        );
        eprintln!(
            "Windows symbolic-link outcome: omission recorded ({})",
            omissions[0].reason
        );
    }
}

#[test]
fn hydration_windows_rejects_unpaired_surrogates() {
    use std::os::windows::ffi::OsStringExt;
    let invalid = OsString::from_wide(&[0xd800]);
    assert_eq!(
        platform::path_bytes(&invalid).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn hydration_windows_no_clobber_publish_preserves_late_destination() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{DELETE, FILE_READ_ATTRIBUTES};
    let (_scratch, scratch) = canonical_hydration_scratch("windows-hydration-no-clobber");
    let temp = scratch.join("temporary");
    let destination = scratch.join("output");
    fs::write(&temp, b"source").unwrap();
    let file = fs::OpenOptions::new()
        .access_mode(DELETE | FILE_READ_ATTRIBUTES)
        .open(&temp)
        .unwrap();
    let root = Root::open(&scratch).unwrap();
    fs::write(&destination, b"worker").unwrap();
    let error = windows::publish(&file, &root.directory, OsStr::new("output"), false).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(fs::read(&destination).unwrap(), b"worker");
    assert_eq!(fs::read(&temp).unwrap(), b"source");
    windows::publish(&file, &root.directory, OsStr::new("output"), true).unwrap();
    assert_eq!(fs::read(&destination).unwrap(), b"source");
    assert!(!temp.exists());
}
