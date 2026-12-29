use super::*;
use std::collections::BTreeSet;
const ROOT: &str = ".cortexkit/internal-docs";

#[test]
fn reason_labels_translate_known_caps_and_preserve_other_reasons() {
    assert_eq!(reason_label(FILE_CAP_REASON), "file over 1 MiB");
    assert_eq!(
        reason_label(TOTAL_CAP_REASON),
        "delivery total reached 8 MiB"
    );
    assert_eq!(
        reason_label("build or scratch directory"),
        "build or scratch directory"
    );
}

fn scratch(label: &str) -> std::path::PathBuf {
    let path = prefrontal_test_support::scratch_root().join(format!(
        "internal-docs-{}-{}-{label}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&path).unwrap();
    path
}

fn write(root: &Path, path: &str, bytes: &[u8]) {
    let destination = root.join(path);
    std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
    std::fs::write(destination, bytes).unwrap();
}

fn snapshot(root: &Path) -> String {
    serde_json::to_string(&capture(root.to_str().unwrap(), None).unwrap()).unwrap()
}

#[test]
fn missing_checkout_is_a_capture_error_not_a_bare_cortexkit_document() {
    let root = scratch("missing-checkout");
    let missing = root.join("absent");
    let error = capture(missing.to_str().unwrap(), None).unwrap_err();
    assert!(
        error.contains("could not capture internal documents"),
        "{error}"
    );
    assert!(error.contains(missing.to_str().unwrap()), "{error}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn settle_temporary_files_are_scratch_not_delivery_documents() {
    let worker = scratch("settle-temp-worker");
    let primary = scratch("settle-temp-primary");
    let path = ".cortexkit/scripts/probe/.settle-internal-doc-crashed.tmp";
    write(&worker, path, b"unpublished bytes");
    let captured = capture(worker.to_str().unwrap(), None).unwrap();
    let doc = captured.iter().find(|doc| doc.path == path).unwrap();
    assert_eq!(doc.skip_reason(), Some("scratch"));
    assert!(doc.content_base64.is_none());
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_temp",
        &[serde_json::to_string(&captured).unwrap()],
    )
    .unwrap();
    prepared.copy().unwrap().commit();
    assert!(!primary.join(path).exists());
    std::fs::remove_dir_all(worker).unwrap();
    std::fs::remove_dir_all(primary).unwrap();
}

#[test]
fn ignored_nested_directory_is_not_captured_as_an_ignored_file() {
    let root = scratch("ignored-directory");
    assert!(std::process::Command::new("git")
        .args(["init", "-q"])
        .arg(&root)
        .status()
        .unwrap()
        .success());
    write(&root, ".git/info/exclude", b".cortexkit/\n");
    write(&root, ".cortexkit/private/report.md", b"ignored report\n");
    let files = capture_uncarried_ignored(root.to_str().unwrap()).unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].path, ".cortexkit/private/report.md");
    assert!(files[0].uncarried);
    assert!(std::process::Command::new("git")
        .args(["init", "-q"])
        .arg(root.join(".cortexkit"))
        .status()
        .unwrap()
        .success());
    let paths = crate::worktree::authored_ignored_cortexkit_paths(root.to_str().unwrap()).unwrap();
    assert_eq!(paths, vec![".cortexkit/"]);
    assert!(capture_uncarried_ignored(root.to_str().unwrap())
        .unwrap()
        .is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

// Injects a dangling Unix symlink while the document is staged.
#[cfg(unix)]
#[test]
fn disposal_copy_failure_keeps_other_valid_documents() {
    let primary = scratch("disposal-copy-failure");
    let first = ".cortexkit/internal-docs/a.md";
    let failing = ".cortexkit/internal-docs/b.md";
    let last = ".cortexkit/internal-docs/c.md";
    let obstruction = primary.join(failing);
    set_copy_before_write_hook_for_test(
        &primary,
        Some(failing.into()),
        Some(std::sync::Arc::new(move || {
            std::os::unix::fs::symlink("missing-report", &obstruction).unwrap();
        })),
    );
    let snapshot = serde_json::json!([
            content_doc(first, b"first"), content_doc(failing, b"blocked"), content_doc(last, b"last"),
            {"path": ".cortexkit/internal-docs/unreadable.md", "refusal": "unreadable captured file", "size": 0}
        ]).to_string();
    let carried = DisposalDocs::carry(
        Ok(primary.to_str().unwrap().into()),
        "/no-worktree",
        "wi_disposal",
        &[snapshot],
        Vec::new(),
        None,
    );
    set_copy_before_write_hook_for_test(&primary, None, None);
    assert_eq!(carried.carried_count, 2);
    assert_eq!(carried.skipped.len(), 2);
    let notes = carried.settlement_notes(None).unwrap();
    assert!(
        notes.contains("Not carried: .cortexkit/internal-docs/b.md (internal_doc_exists:"),
        "{notes}"
    );
    assert!(
        notes.contains(
            "Not carried: .cortexkit/internal-docs/unreadable.md (unreadable captured file)."
        ),
        "{notes}"
    );
    carried.commit();
    assert_eq!(std::fs::read(primary.join(first)).unwrap(), b"first");
    assert_eq!(std::fs::read(primary.join(last)).unwrap(), b"last");
    assert!(std::fs::symlink_metadata(primary.join(failing))
        .unwrap()
        .file_type()
        .is_symlink());
    std::fs::remove_dir_all(primary).unwrap();
}

#[test]
fn retry_continuation_carries_previous_worktree_internal_docs_and_scripts() {
    let previous = scratch("retry-carried-previous");
    let next = scratch("retry-carried-next");
    std::fs::create_dir_all(&previous).unwrap();
    std::fs::create_dir_all(&next).unwrap();
    let report = ".cortexkit/internal-docs/investigations/attempt-report.md";
    let script = ".cortexkit/scripts/check-attempt.sh";
    let answer = ".cortexkit/sidekick-answers/sk_retry.md";
    write(&previous, report, b"previous attempt report\n");
    write(&previous, script, b"#!/bin/sh\nexit 0\n");
    write(&previous, answer, b"research answer\n");
    #[cfg(unix)] // Only Unix carries the owner execute bit.
    std::fs::set_permissions(
        previous.join(script),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    write(
        &previous,
        ".cortexkit/internal-docs/vendor/.git",
        b"gitdir: elsewhere\n",
    );
    write(
        &previous,
        ".cortexkit/internal-docs/vendor/secret.md",
        b"nested checkout\n",
    );

    carry_worktree_documents(
        previous.to_str().unwrap(),
        next.to_str().unwrap(),
        "wi_retry_carry",
    )
    .unwrap();

    assert_eq!(
        std::fs::read(next.join(report)).unwrap(),
        b"previous attempt report\n"
    );
    assert_eq!(
        std::fs::read(next.join(script)).unwrap(),
        b"#!/bin/sh\nexit 0\n"
    );
    #[cfg(unix)]
    assert_eq!(
        std::fs::metadata(next.join(script))
            .unwrap()
            .permissions()
            .mode()
            & 0o111,
        0o100
    );
    assert!(!next
        .join(".cortexkit/internal-docs/vendor/secret.md")
        .exists());
    assert!(!next.join(answer).exists());
    let _ = std::fs::remove_dir_all(previous);
    let _ = std::fs::remove_dir_all(next);
}

#[test]
fn retry_internal_doc_refusal_names_each_destination_rule_and_sizes() {
    let previous = scratch("retry-doc-refusal-previous");
    let next = scratch("retry-doc-refusal-next");
    let large = ".cortexkit/internal-docs/large.log";
    let directory = ".cortexkit/internal-docs/not-a-file.log";
    let unsafe_parent = ".cortexkit/internal-docs/blocked/worker.log";
    for path in [large, directory, unsafe_parent] {
        write(&previous, path, b"worker");
    }
    let large_file = vec![b'x'; FILE_CAP + 1];
    write(&next, large, &large_file);
    write(
        &next,
        ".cortexkit/internal-docs/blocked",
        b"not a parent directory",
    );
    std::fs::create_dir(next.join(directory)).unwrap();

    let refusal = carry_worktree_documents(
        previous.to_str().unwrap(),
        next.to_str().unwrap(),
        "wi_refused",
    )
    .unwrap_err();
    for fact in [
        large,
        directory,
        unsafe_parent,
        "size cap",
        "not a regular file",
        "unsafe or unreadable destination parent",
        "1048577 bytes",
        "carried file: 6 bytes",
    ] {
        assert!(refusal.contains(fact), "missing {fact} in {refusal}");
    }
    assert_eq!(std::fs::read(next.join(large)).unwrap(), large_file);
    let _ = std::fs::remove_dir_all(previous);
    let _ = std::fs::remove_dir_all(next);
}

#[test]
fn captured_internal_docs_copy_frozen_bytes_and_retry_is_noop() {
    let worker = scratch("worker");
    let primary = scratch("primary");
    let path = ".cortexkit/internal-docs/audits/r.md";
    let answer = ".cortexkit/sidekick-answers/sk_settle.md";
    write(&worker, path, b"captured report\n");
    write(&worker, answer, b"research answer\n");
    let frozen = snapshot(&worker);
    assert!(!frozen.contains("sidekick-answers"));
    write(&worker, path, b"changed after review\n");
    let prepared =
        PreparedDocs::prepare(primary.to_str().unwrap(), "wi_test", &[frozen.clone()]).unwrap();
    prepared.copy().unwrap().commit();
    assert!(!primary.join(answer).exists());
    assert_eq!(
        std::fs::read(primary.join(path)).unwrap(),
        b"captured report\n"
    );
    let modified = std::fs::metadata(primary.join(path))
        .unwrap()
        .modified()
        .unwrap();
    PreparedDocs::prepare(primary.to_str().unwrap(), "wi_test", &[frozen])
        .unwrap()
        .copy()
        .unwrap()
        .commit();
    assert_eq!(
        std::fs::metadata(primary.join(path))
            .unwrap()
            .modified()
            .unwrap(),
        modified
    );
}

#[test]
fn unchanged_main_is_fast_forwarded_and_reported_updated() {
    let worker = scratch("fast-forward-worker");
    let primary = scratch("fast-forward-primary");
    let paths = [
        ".cortexkit/internal-docs/designs/approval.md",
        ".cortexkit/scripts/approval.sh",
    ];
    let mut hashes = BTreeMap::new();
    for path in paths {
        write(&primary, path, b"launch contents");
        write(&worker, path, b"worker revision");
        hashes.insert(path.into(), content_hash(b"launch contents"));
    }
    let prepared = PreparedDocs::prepare_with_launch_hashes(
        primary.to_str().unwrap(),
        "wi_ff",
        &[snapshot(&worker)],
        Some(hashes),
    )
    .unwrap();
    let copied = prepared.copy().unwrap();
    let notes = copied.settlement_notes(None).unwrap();
    for path in paths {
        assert_eq!(
            std::fs::read(primary.join(path)).unwrap(),
            b"worker revision"
        );
        assert!(notes.contains(&format!("updated: {path}")), "{notes}");
        assert!(!primary.join(suffixed_path(path, "wi_ff", 1)).exists());
    }
    assert!(!notes.contains("kept both"), "{notes}");
    copied.commit();
    std::fs::remove_dir_all(worker).unwrap();
    std::fs::remove_dir_all(primary).unwrap();
}

#[test]
fn main_edited_since_launch_keeps_both() {
    let worker = scratch("edited-worker");
    let primary = scratch("edited-primary");
    let path = ".cortexkit/internal-docs/designs/approval.md";
    write(&worker, path, b"worker revision");
    write(&primary, path, b"main revision");
    let prepared = PreparedDocs::prepare_with_launch_hashes(
        primary.to_str().unwrap(),
        "wi_edited",
        &[snapshot(&worker)],
        Some(BTreeMap::from([(
            path.into(),
            content_hash(b"launch contents"),
        )])),
    )
    .unwrap();
    let copied = prepared.copy().unwrap();
    let notes = copied.settlement_notes(None).unwrap();
    assert!(notes.contains("kept both:"), "{notes}");
    assert!(!notes.contains("no launch record"), "{notes}");
    copied.commit();
    assert_eq!(std::fs::read(primary.join(path)).unwrap(), b"main revision");
    assert_eq!(
        std::fs::read(primary.join(suffixed_path(path, "wi_edited", 1))).unwrap(),
        b"worker revision"
    );
    std::fs::remove_dir_all(worker).unwrap();
    std::fs::remove_dir_all(primary).unwrap();
}

#[test]
fn new_worker_doc_is_written_and_a_different_new_main_doc_keeps_both() {
    let worker = scratch("new-doc-worker");
    let primary = scratch("new-doc-primary");
    let path = ".cortexkit/internal-docs/designs/new.md";
    write(&worker, path, b"new worker doc");
    let prepared = PreparedDocs::prepare_with_launch_hashes(
        primary.to_str().unwrap(),
        "wi_new",
        &[snapshot(&worker)],
        Some(BTreeMap::new()),
    )
    .unwrap();
    let copied = prepared.copy().unwrap();
    assert!(copied.settlement_notes(None).is_none());
    copied.commit();
    assert_eq!(
        std::fs::read(primary.join(path)).unwrap(),
        b"new worker doc"
    );
    write(&primary, path, b"independently created main doc");
    let copied = prepared.copy().unwrap();
    assert!(copied
        .settlement_notes(None)
        .unwrap()
        .contains("kept both:"));
    copied.commit();
    assert_eq!(
        std::fs::read(primary.join(path)).unwrap(),
        b"independently created main doc"
    );
    assert_eq!(
        std::fs::read(primary.join(suffixed_path(path, "wi_new", 1))).unwrap(),
        b"new worker doc"
    );
    std::fs::remove_dir_all(worker).unwrap();
    std::fs::remove_dir_all(primary).unwrap();
}

#[test]
fn missing_launch_record_keeps_both_and_explains_legacy_behavior() {
    let worker = scratch("legacy-worker");
    let primary = scratch("legacy-primary");
    let path = ".cortexkit/internal-docs/designs/approval.md";
    write(&primary, path, b"launch contents");
    write(&worker, path, b"worker revision");
    let prepared = PreparedDocs::prepare_with_launch_hashes(
        primary.to_str().unwrap(),
        "wi_legacy",
        &[snapshot(&worker)],
        None,
    )
    .unwrap();
    let copied = prepared.copy().unwrap();
    let notes = copied.settlement_notes(None).unwrap();
    assert!(notes.contains("kept both:"), "{notes}");
    assert!(
        notes.contains("no launch record; legacy keep-both behavior"),
        "{notes}"
    );
    copied.commit();
    assert_eq!(
        std::fs::read(primary.join(path)).unwrap(),
        b"launch contents"
    );
    assert_eq!(
        std::fs::read(primary.join(suffixed_path(path, "wi_legacy", 1))).unwrap(),
        b"worker revision"
    );
    std::fs::remove_dir_all(worker).unwrap();
    std::fs::remove_dir_all(primary).unwrap();
}

#[test]
fn fast_forward_rolls_back_until_committed_and_identical_main_is_noop() {
    let worker = scratch("rollback-update-worker");
    let primary = scratch("rollback-update-primary");
    let path = ".cortexkit/internal-docs/designs/approval.md";
    write(&primary, path, b"launch contents");
    write(&worker, path, b"worker revision");
    let prepared = PreparedDocs::prepare_with_launch_hashes(
        primary.to_str().unwrap(),
        "wi_rollback",
        &[snapshot(&worker)],
        Some(BTreeMap::from([(
            path.into(),
            content_hash(b"launch contents"),
        )])),
    )
    .unwrap();
    drop(prepared.copy().unwrap());
    assert_eq!(
        std::fs::read(primary.join(path)).unwrap(),
        b"launch contents"
    );
    prepared.copy().unwrap().commit();
    let modified = std::fs::metadata(primary.join(path))
        .unwrap()
        .modified()
        .unwrap();
    let copied = prepared.copy().unwrap();
    assert!(copied.settlement_notes(None).is_none());
    copied.commit();
    assert_eq!(
        std::fs::metadata(primary.join(path))
            .unwrap()
            .modified()
            .unwrap(),
        modified
    );
    assert_eq!(
        std::fs::read_dir(primary.join(".cortexkit/internal-docs/designs"))
            .unwrap()
            .count(),
        1
    );
    std::fs::remove_dir_all(worker).unwrap();
    std::fs::remove_dir_all(primary).unwrap();
}

#[test]
fn main_edit_during_fast_forward_is_restored_and_kept_both() {
    let worker = scratch("racing-update-worker");
    let primary = scratch("racing-update-primary");
    let path = ".cortexkit/internal-docs/designs/approval.md";
    write(&primary, path, b"launch contents");
    write(&worker, path, b"worker revision");
    let prepared = PreparedDocs::prepare_with_launch_hashes(
        primary.to_str().unwrap(),
        "wi_race",
        &[snapshot(&worker)],
        Some(BTreeMap::from([(
            path.into(),
            content_hash(b"launch contents"),
        )])),
    )
    .unwrap();
    let destination = primary.join(path);
    set_copy_before_write_hook_for_test(
        &primary,
        Some(path.into()),
        Some(std::sync::Arc::new(move || {
            std::fs::write(&destination, b"concurrent main edit").unwrap();
        })),
    );
    let copied = prepared.copy().unwrap();
    set_copy_before_write_hook_for_test(&primary, None, None);
    assert!(copied
        .settlement_notes(None)
        .unwrap()
        .contains("kept both:"));
    copied.commit();
    assert_eq!(
        std::fs::read(primary.join(path)).unwrap(),
        b"concurrent main edit"
    );
    assert_eq!(
        std::fs::read(primary.join(suffixed_path(path, "wi_race", 1))).unwrap(),
        b"worker revision"
    );
    std::fs::remove_dir_all(worker).unwrap();
    std::fs::remove_dir_all(primary).unwrap();
}

#[test]
fn differing_internal_doc_keeps_both_and_reports_the_suffixed_path() {
    let worker = scratch("conflict-worker");
    let primary = scratch("conflict-primary");
    let conflict = ".cortexkit/internal-docs/audits/z.md";
    let new = ".cortexkit/internal-docs/audits/a.md";
    let incoming = ".cortexkit/internal-docs/audits/z.wi_collision.md";
    write(&worker, conflict, b"worker");
    write(&worker, new, b"new document");
    write(&primary, conflict, b"owner");
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_collision",
        &[snapshot(&worker)],
    )
    .unwrap();
    let copied = prepared.copy().unwrap();
    assert_eq!(
            copied.settlement_notes(None).unwrap(),
            format!("Carry baseline: no launch record; legacy keep-both behavior.\nkept both: {conflict} unchanged; incoming written to {incoming}")
        );
    copied.commit();
    assert_eq!(std::fs::read(primary.join(conflict)).unwrap(), b"owner");
    assert_eq!(std::fs::read(primary.join(incoming)).unwrap(), b"worker");
    assert_eq!(std::fs::read(primary.join(new)).unwrap(), b"new document");
}

#[test]
fn second_internal_doc_collision_uses_a_counter() {
    let worker = scratch("counter-worker");
    let primary = scratch("counter-primary");
    let conflict = ".cortexkit/internal-docs/audits/z.md";
    let first = ".cortexkit/internal-docs/audits/z.wi_counter.md";
    let second = ".cortexkit/internal-docs/audits/z.wi_counter.2.md";
    write(&worker, conflict, b"worker");
    write(&primary, conflict, b"owner");
    write(&primary, first, b"another document");
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_counter",
        &[snapshot(&worker)],
    )
    .unwrap();
    let copied = prepared.copy().unwrap();
    assert_eq!(
            copied.settlement_notes(None).unwrap(),
            format!("Carry baseline: no launch record; legacy keep-both behavior.\nkept both: {conflict} unchanged; incoming written to {second}")
        );
    copied.commit();
    assert_eq!(std::fs::read(primary.join(conflict)).unwrap(), b"owner");
    assert_eq!(
        std::fs::read(primary.join(first)).unwrap(),
        b"another document"
    );
    assert_eq!(std::fs::read(primary.join(second)).unwrap(), b"worker");
}

// The fixture substitutes a real file symlink at the destination.
#[cfg(unix)]
#[test]
fn symlink_at_internal_doc_destination_still_refuses() {
    let worker = scratch("symlink-destination-worker");
    let primary = scratch("symlink-destination-primary");
    let outside = scratch("symlink-destination-outside");
    let path = ".cortexkit/internal-docs/audits/report.md";
    write(&worker, path, b"worker");
    write(&outside, "report.md", b"owner");
    let destination = primary.join(path);
    std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(outside.join("report.md"), &destination).unwrap();
    let refusal = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_symlink",
        &[snapshot(&worker)],
    )
    .err()
    .unwrap();
    assert_eq!(refusal.code, "internal_doc_exists");
    assert_eq!(refusal.paths, [path]);
    assert_eq!(std::fs::read(outside.join("report.md")).unwrap(), b"owner");
}

// Checks Unix execute bits on both sides of a script collision.
#[cfg(unix)]
#[test]
fn script_collision_keeps_the_executable_bit() {
    let worker = scratch("script-collision-worker");
    let primary = scratch("script-collision-primary");
    let path = ".cortexkit/scripts/check.sh";
    let incoming = ".cortexkit/scripts/check.wi_script_collision.sh";
    write(&worker, path, b"#!/bin/sh\nexit 0\n");
    let mut mode = std::fs::metadata(worker.join(path)).unwrap().permissions();
    mode.set_mode(0o700);
    std::fs::set_permissions(worker.join(path), mode).unwrap();
    write(&primary, path, b"owner script");
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_script_collision",
        &[snapshot(&worker)],
    )
    .unwrap();
    let copied = prepared.copy().unwrap();
    assert!(copied.settlement_notes(None).unwrap().contains(incoming));
    copied.commit();
    assert_eq!(std::fs::read(primary.join(path)).unwrap(), b"owner script");
    assert_eq!(
        std::fs::read(primary.join(incoming)).unwrap(),
        b"#!/bin/sh\nexit 0\n"
    );
    assert_ne!(
        std::fs::metadata(primary.join(incoming))
            .unwrap()
            .permissions()
            .mode()
            & 0o100,
        0
    );
}

#[test]
fn uncommitted_copy_is_rolled_back_on_refused_settlement() {
    let worker = scratch("rollback-worker");
    let primary = scratch("rollback-primary");
    let path = ".cortexkit/internal-docs/designs/new.md";
    write(&worker, path, b"new");
    let prepared =
        PreparedDocs::prepare(primary.to_str().unwrap(), "wi_test", &[snapshot(&worker)]).unwrap();
    let copied = prepared.copy().unwrap();
    assert!(primary.join(path).exists());
    drop(copied);
    assert!(!primary.join(path).exists());
}

#[test]
fn hydrated_unchanged_internal_docs_are_excluded_but_changed_are_captured() {
    use sha2::{Digest, Sha256};
    let worker = scratch("hydrated");
    let unchanged = ".cortexkit/internal-docs/research/input.md";
    let changed = ".cortexkit/internal-docs/research/changed.md";
    write(&worker, unchanged, b"input");
    write(&worker, changed, b"authored");
    let large = ".cortexkit/internal-docs/research/large-input.md";
    let large_bytes = vec![b'a'; FILE_CAP + 1];
    write(&worker, large, &large_bytes);
    let digest = format!("file:{:x}", Sha256::digest(b"input"));
    std::fs::write(format!("{}.hydrated", worker.display()), serde_json::json!({"version":1,"roots":[unchanged,changed,large],"files":{},"contentDigests":{unchanged:digest,changed:digest,large:format!("file:{:x}", Sha256::digest(&large_bytes))}}).to_string()).unwrap();
    let docs = capture(worker.to_str().unwrap(), None).unwrap();
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0].path, changed);
}

#[test]
fn unchanged_copies_do_not_use_the_delivery_budget() {
    let worker = scratch("copied-budget-worker");
    let primary = scratch("copied-budget-primary");
    let dir = format!("{ROOT}/reports");
    let copied = vec![b'a'; FILE_CAP - 1];
    let copy_count = TOTAL_CAP / copied.len() + 1;
    for index in 0..copy_count {
        let path = format!("{dir}/copied-{index}.md");
        write(&worker, &path, &copied);
        write(&primary, &path, &copied);
    }
    let new = format!("{dir}/new.md");
    write(&worker, &new, &vec![b'b'; FILE_CAP]);

    let docs = capture(worker.to_str().unwrap(), primary.to_str()).unwrap();
    let (references, stored): (Vec<_>, Vec<_>) = docs
        .iter()
        .partition(|doc| doc.main_checkout_sha256.is_some());
    assert_eq!(references.len(), copy_count);
    assert!(references.iter().all(|doc| doc.content_base64.is_none()));
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].path, new);
    assert!(stored[0].content_base64.is_some());
}

#[cfg(unix)]
#[test]
fn capture_does_not_follow_primary_links_or_drop_executable_bit_changes() {
    use std::os::unix::fs::symlink;

    let worker = scratch("copied-modes-worker");
    let primary = scratch("copied-modes-primary");
    let link = ".cortexkit/scripts/linked.sh";
    let script = ".cortexkit/scripts/run.sh";
    for root in [&worker, &primary] {
        write(root, script, b"exit 0\n");
        std::fs::set_permissions(root.join(script), std::fs::Permissions::from_mode(0o600))
            .unwrap();
    }
    std::fs::set_permissions(worker.join(script), std::fs::Permissions::from_mode(0o700)).unwrap();
    write(&worker, link, b"exit 0\n");
    symlink(worker.join(link), primary.join(link)).unwrap();

    let docs = capture(worker.to_str().unwrap(), primary.to_str()).unwrap();
    assert_eq!(docs.len(), 2);
    assert!(docs.iter().all(|doc| doc.content_base64.is_some()));
    assert!(
        docs.iter()
            .find(|doc| doc.path == script)
            .unwrap()
            .executable
    );
}

#[test]
fn build_folders_are_carried_but_regenerable_output_stays_scratch() {
    // A folder named `build` under carried roots holds authored maintainer material, so
    // settle carries it; only real regenerable output stays scratch.
    let worker = scratch("build-folders-carried");
    let design_build = ".cortexkit/internal-docs/designs/x/build/notes.md";
    write(
        &worker,
        design_build,
        b"authored design beside build output",
    );
    let script_build = ".cortexkit/scripts/authored/build/guide.md";
    write(
        &worker,
        script_build,
        b"authored script build documentation",
    );
    let mut paths = Vec::new();
    for root in CARRIED_ROOTS {
        for directory in [
            "tmp",
            "temp",
            "scratch",
            "target",
            "node_modules",
            "dist",
            ".venv",
            "__pycache__",
            ".gradle",
        ] {
            let path = format!("{root}/standalone/{directory}/nested/artifact.bin");
            write(&worker, &path, b"build output");
            paths.push(path);
        }
        let nested_build = format!("{root}/designs/y/build/output.md");
        write(&worker, &nested_build, b"authored notes in a build folder");
        paths.push(nested_build);
    }
    let docs = capture(worker.to_str().unwrap(), None).unwrap();
    for path in &paths {
        let doc = docs.iter().find(|doc| &doc.path == path).unwrap();
        if Path::new(path)
            .components()
            .any(|component| component.as_os_str() == "build")
        {
            assert!(doc.content_base64.is_some(), "{path}");
            assert_eq!(doc.skip_reason(), None, "{path}");
        } else {
            assert_eq!(doc.skip_reason(), Some("scratch"), "{path}");
            assert!(doc.content_base64.is_none());
        }
    }
    for path in [design_build, script_build] {
        assert!(
            docs.iter()
                .any(|doc| doc.path == path && doc.content_base64.is_some()),
            "{path}"
        );
    }
    let primary = scratch("build-folders-carried-primary");
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_build_docs",
        &[serde_json::to_string(&docs).unwrap()],
    )
    .unwrap();
    for path in [design_build, script_build] {
        assert!(prepared.files.contains_key(path), "{path}");
    }
    for path in &paths {
        if Path::new(path)
            .components()
            .any(|component| component.as_os_str() == "build")
        {
            assert!(prepared.files.contains_key(path), "{path}");
        } else {
            assert!(
                prepared
                    .skipped
                    .iter()
                    .any(|doc| &doc.path == path && doc.reason == "scratch"),
                "{path}"
            );
        }
    }
    assert!(
        prepared
            .reclaim_holds()
            .iter()
            .all(|doc| doc.reason != "scratch"),
        "scratch alone must not hold the checkout"
    );
    let rollup = prepared.settlement_display_rollup("wi_build_docs");
    assert!(rollup["carriedCount"].as_u64().unwrap() >= 4, "{rollup}");
}

#[test]
fn scratch_build_hold_and_copy_notes_cap_real_document_lists() {
    let files = (0..100)
        .map(|index| {
            serde_json::json!({
                "path": format!("{ROOT}/research/report-{index:03}.md"),
                "size": FILE_CAP + 1,
                "reason": FILE_CAP_REASON,
            })
        })
        .collect::<Vec<_>>();
    let rendered = render_reclaim_hold(&serde_json::json!({"files": files}));
    assert!(
        rendered.lines().count() <= 23,
        "{} lines",
        rendered.lines().count()
    );
    assert!(rendered.contains("80"), "{rendered}");
    let copied = CopiedDocs {
        #[cfg(unix)]
        backup_root: None,
        published: Vec::new(),
        kept_id: String::new(),
        kept_both: Vec::new(),
        recovered: Vec::new(),
        no_launch_record: false,
        updated: (0..100)
            .map(|index| format!("{ROOT}/research/report-{index:03}.md"))
            .collect(),
    };
    let notes = copied.settlement_notes(None).unwrap();
    assert!(notes.lines().count() <= 21);
    assert!(notes.contains("80"), "{notes}");
    let docs = (0..100)
        .map(|index| InternalDoc {
            path: format!("{ROOT}/research/report-{index:03}.md"),
            size: 6,
            content_base64: Some(STANDARD.encode(b"report")),
            refusal: None,
            skipped: None,
            executable: false,
            uncarried: false,
            main_checkout_sha256: None,
        })
        .collect::<Vec<_>>();
    let rows = crate::delivery_review::render_internal_doc_rows(
        &docs.iter().collect::<Vec<_>>(),
        "",
        &BTreeMap::new(),
        false,
    );
    assert_eq!(rows.len(), 21);
    assert!(rows.last().unwrap().contains("80"));
    let legacy = (0..100)
        .map(|index| {
            format!("Not carried: {ROOT}/research/report-{index:03}.md (file over 1 MiB).")
        })
        .collect::<Vec<_>>()
        .join("\n");
    let rollup = serde_json::json!({"skipped": [{"path": format!("{ROOT}/research/report-000.md"), "size": FILE_CAP + 1, "reason": FILE_CAP_REASON}]});
    let rendered = crate::delivery_review::render_settlement_internal_docs_notes(&legacy, &rollup);
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.starts_with("Not carried: "))
            .count(),
        20
    );
    assert!(rendered.contains("80"));
    let scratch_files = (0..100)
        .map(|index| {
            serde_json::json!({
                "path": format!(".cortexkit/scripts/bench/target/debug/artifact-{index:03}"),
                "size": 16, "reason": "scratch",
            })
        })
        .collect::<Vec<_>>();
    let rendered = render_reclaim_hold(&serde_json::json!({"files": scratch_files}));
    assert!(
        rendered.contains(".cortexkit/scripts/bench/target/ · 100 files · 1600 bytes · scratch"),
        "{rendered}"
    );
    assert!(!rendered.contains("artifact-"));
    let legacy_scratch = (0..4000)
        .map(|index| {
            format!(
                "Not carried: .cortexkit/scripts/bench/target/debug/artifact-{index:04} (scratch)."
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let outcome = serde_json::from_value(serde_json::json!({
            "operationId": "wso_legacy", "outcome": "settled", "phase": "p2", "newStateVersion": 2,
            "resolvedMergedRef": "integration", "provenanceRef": "delivery", "affectedItemIds": ["wi_legacy"],
            "integrated": true, "notes": legacy_scratch,
        })).unwrap();
    let view =
        crate::delivery_review::settled_delivery_view(&outcome, Some(0), Some(90), None, false);
    let notes = view["notes"].as_str().unwrap();
    assert!(notes.len() < 2048);
    assert!(
        notes.contains(".cortexkit/scripts/bench/target/ · 4000 files"),
        "{notes}"
    );
    assert!(!notes.contains("artifact-"));
}

#[test]
fn regenerable_scratch_is_skipped_in_live_capture_and_frozen_settlement() {
    let worker = scratch("regenerable-scratch-worker");
    let primary = scratch("regenerable-scratch-primary");
    let reports = (0..5)
        .map(|index| format!("{ROOT}/reports/report-{index}.md"))
        .collect::<Vec<_>>();
    for path in &reports {
        write(&worker, path, b"authored report");
    }

    let mut scratch_paths = (0..300)
        .map(|index| {
            format!(".cortexkit/internal-docs/agent-data-verification/tmp/store-{index:04}.db")
        })
        .collect::<Vec<_>>();
    for component in ["tmp", "temp", "scratch", "target", "node_modules"] {
        scratch_paths.push(format!(
            ".cortexkit/internal-docs/verification/{component}/artifact.bin"
        ));
    }
    for name in [
        "store.db",
        "store.sqlite",
        "store.db-wal",
        "store.db-shm",
        "store-journal",
    ] {
        scratch_paths.push(format!("{ROOT}/verification/sqlite/{name}"));
    }
    for path in &scratch_paths {
        write(&worker, path, b"regenerable test data");
    }

    let captured = capture(worker.to_str().unwrap(), None).unwrap();
    assert_eq!(
        captured
            .iter()
            .filter(|doc| doc.skip_reason() == Some("scratch"))
            .count(),
        scratch_paths.len()
    );
    assert!(reports.iter().all(|path| captured
        .iter()
        .any(|doc| { doc.path == *path && doc.content_base64.is_some() })));

    let mut frozen_docs = captured.clone();
    for doc in &mut frozen_docs {
        if scratch_paths.contains(&doc.path) {
            doc.content_base64 =
                Some(STANDARD.encode(std::fs::read(worker.join(&doc.path)).unwrap()));
            doc.skipped = None;
        }
    }
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_scratch",
        &[serde_json::to_string(&frozen_docs).unwrap()],
    )
    .unwrap();
    assert_eq!(prepared.files.len(), reports.len());
    assert_eq!(
        prepared
            .skipped
            .iter()
            .filter(|doc| doc.reason == "scratch")
            .count(),
        scratch_paths.len()
    );
    prepared.copy().unwrap().commit();
    for path in &reports {
        assert_eq!(
            std::fs::read(primary.join(path)).unwrap(),
            b"authored report"
        );
    }
    assert!(scratch_paths
        .iter()
        .all(|path| !primary.join(path).exists()));
}

#[test]
fn carry_priority_keeps_reports_then_smallest_other_files_in_live_and_frozen_paths() {
    let worker = scratch("carry-priority-worker");
    let primary = scratch("carry-priority-primary");
    let reports = (0..7)
        .map(|index| format!("{ROOT}/reports/report-{index}.md"))
        .collect::<Vec<_>>();
    for path in &reports {
        write(&worker, path, &vec![b'r'; FILE_CAP]);
    }
    let large = format!("{ROOT}/00-data/large.bin");
    let medium = format!("{ROOT}/00-data/medium.bin");
    let small = format!("{ROOT}/00-data/small.bin");
    write(&worker, &large, &vec![b'l'; FILE_CAP]);
    write(&worker, &medium, &vec![b'm'; 900 * 1024]);
    write(&worker, &small, &vec![b's'; 300 * 1024]);

    let captured = capture(worker.to_str().unwrap(), None).unwrap();
    for path in &reports {
        assert!(captured
            .iter()
            .any(|doc| doc.path == *path && doc.content_base64.is_some()));
    }
    assert!(captured
        .iter()
        .any(|doc| doc.path == small && doc.content_base64.is_some()));
    assert_eq!(
        captured
            .iter()
            .find(|doc| doc.path == medium)
            .unwrap()
            .skip_reason(),
        Some(TOTAL_CAP_REASON)
    );
    assert_eq!(
        captured
            .iter()
            .find(|doc| doc.path == large)
            .unwrap()
            .skip_reason(),
        Some(TOTAL_CAP_REASON)
    );

    let mut frozen_docs = captured;
    for path in [&medium, &large] {
        let doc = frozen_docs
            .iter_mut()
            .find(|doc| doc.path == *path)
            .unwrap();
        doc.content_base64 = Some(STANDARD.encode(std::fs::read(worker.join(path)).unwrap()));
        doc.skipped = None;
    }
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_priority",
        &[serde_json::to_string(&frozen_docs).unwrap()],
    )
    .unwrap();
    assert_eq!(prepared.files.len(), reports.len() + 1);
    assert!(reports.iter().all(|path| prepared.files.contains_key(path)));
    assert!(prepared.files.contains_key(&small));
    assert!(!prepared.files.contains_key(&medium));
    assert!(!prepared.files.contains_key(&large));
    assert!(prepared
        .skipped
        .iter()
        .any(|doc| { doc.path == medium && doc.reason == TOTAL_CAP_REASON }));
    assert!(prepared
        .skipped
        .iter()
        .any(|doc| { doc.path == large && doc.reason == TOTAL_CAP_REASON }));
}

#[test]
fn top_level_review_precedes_nested_evidence_and_node_modules_is_scratch() {
    let worker = scratch("review-priority-worker");
    let primary = scratch("review-priority-primary");
    let report = format!("{ROOT}/reviews/omp-native-text-review.md");
    write(&worker, &report, &vec![b'r'; 768 * 1024]);
    let node_module = format!("{ROOT}/node_modules/@native/package/install.js");
    write(&worker, &node_module, b"reproducible package install");

    let evidence = (0..900)
        .map(|index| format!("{ROOT}/evidence/trace-{index:04}.md"))
        .collect::<Vec<_>>();
    for path in &evidence {
        write(&worker, path, &vec![b'e'; 9 * 1024]);
    }

    let captured = capture(worker.to_str().unwrap(), None).unwrap();
    assert!(captured
        .iter()
        .any(|doc| { doc.path == node_module && doc.skip_reason() == Some("scratch") }));
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_review_priority",
        &[serde_json::to_string(&captured).unwrap()],
    )
    .unwrap();
    assert!(prepared.files.contains_key(&report));
    assert!(prepared.files.contains_key(&evidence[0]));
    assert!(prepared
        .skipped
        .iter()
        .any(|doc| doc.path == node_module && doc.reason == "scratch"));
    assert!(prepared
        .skipped
        .iter()
        .any(|doc| evidence.iter().any(|path| path == &doc.path)));
}

#[test]
fn oversized_internal_doc_is_skipped_and_rest_are_copied() {
    let worker = scratch("file-cap");
    let primary = scratch("file-cap-primary");
    let large = format!("{ROOT}/large.log");
    let report = format!("{ROOT}/report.md");
    write(&worker, &large, &vec![b'a'; FILE_CAP + 1]);
    write(&worker, &report, b"report");
    let docs = capture(worker.to_str().unwrap(), None).unwrap();
    assert_eq!(docs[0].path, large);
    assert_eq!(docs[0].size, 1048577);
    assert_eq!(docs[0].skipped.as_deref(), Some(FILE_CAP_REASON));
    assert!(docs[0].content_base64.is_none());
    assert!(docs[0].refusal.is_none());
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_test",
        &[serde_json::to_string(&docs).unwrap()],
    )
    .unwrap();
    assert_eq!(
        prepared.skipped,
        [SkippedDoc {
            path: large.clone(),
            size: 1048577,
            reason: FILE_CAP_REASON.into()
        }]
    );
    assert_eq!(prepared.reclaim_holds(), prepared.skipped);
    prepared.copy().unwrap().commit();
    assert_eq!(std::fs::read(primary.join(report)).unwrap(), b"report");
    assert!(!primary.join(large).exists());
}

#[test]
fn settle_does_not_carry_a_two_mib_internal_doc() {
    let worker = scratch("launch-sized-worker-doc");
    let primary = scratch("launch-sized-primary-doc");
    let relative = format!("{ROOT}/trace.jsonl");
    write(&worker, &relative, &vec![b'x'; 2 * 1024 * 1024]);
    let captured = capture(worker.to_str().unwrap(), None).unwrap();
    assert_eq!(captured[0].skipped.as_deref(), Some(FILE_CAP_REASON));
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_test",
        &[serde_json::to_string(&captured).unwrap()],
    )
    .unwrap();
    assert_eq!(prepared.skipped[0].path, relative);
    prepared.copy().unwrap().commit();
    assert!(!primary.join(relative).exists());
}

#[test]
fn internal_doc_total_cap_prefers_smallest_files_with_stable_path_ties() {
    let worker = scratch("caps");
    let excess = format!("{ROOT}/a.md");
    write(&worker, &excess, &vec![b'a'; FILE_CAP]);
    // Create in reverse order to prove selection does not use directory order.
    for index in (0..8).rev() {
        write(
            &worker,
            &format!("{ROOT}/a/{index}.md"),
            &vec![b'a'; FILE_CAP],
        );
    }
    let docs = capture(worker.to_str().unwrap(), None).unwrap();
    assert_eq!(
        docs.iter()
            .filter(|doc| doc.content_base64.is_some())
            .count(),
        8
    );
    assert!(docs.iter().all(|doc| doc.refusal.is_none()));
    assert_eq!(docs.iter().filter(|doc| doc.skipped.is_some()).count(), 1);
    assert_eq!(
        docs.iter().map(|doc| doc.path.as_str()).collect::<Vec<_>>(),
        (0..8)
            .map(|index| format!("{ROOT}/a/{index}.md"))
            .chain([excess.clone()])
            .collect::<Vec<_>>()
    );
    assert_eq!(docs[8].skipped.as_deref(), Some(TOTAL_CAP_REASON));
    assert_eq!(docs[8].size, 1048576);
    let primary = scratch("caps-primary");
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_test",
        &[serde_json::to_string(&docs).unwrap()],
    )
    .unwrap();
    assert_eq!(prepared.skipped.len(), 1);
    prepared.copy().unwrap().commit();
    for index in 0..8 {
        assert_eq!(
            std::fs::read(primary.join(format!("{ROOT}/a/{index}.md"))).unwrap(),
            vec![b'a'; FILE_CAP]
        );
    }
    assert!(!primary.join(excess).exists());
}

#[test]
fn stored_oversized_entries_are_skipped_but_unsafe_paths_still_refuse() {
    let primary = scratch("stored-caps");
    let frozen = serde_json::json!([
            {"path": format!("{ROOT}/refused.log"), "size": 1048577, "refusal": "internal_doc_file_cap (1 MiB)"},
            {"path": format!("{ROOT}/oversized.log"), "size": 1048577, "content_base64": STANDARD.encode(vec![b'a'; FILE_CAP + 1])},
            {"path": format!("{ROOT}/excess.log"), "size": 1048576, "refusal": "internal_doc_total_cap (8 MiB)"},
            {"path": format!("{ROOT}/report.md"), "size": 6, "content_base64": "cmVwb3J0"}
        ]).to_string();
    let prepared = PreparedDocs::prepare(primary.to_str().unwrap(), "wi_test", &[frozen]).unwrap();
    assert_eq!(prepared.skipped.len(), 3);
    prepared.copy().unwrap().commit();
    assert_eq!(
        std::fs::read(primary.join(format!("{ROOT}/report.md"))).unwrap(),
        b"report"
    );
    for name in ["refused", "oversized", "excess"] {
        assert!(!primary.join(format!("{ROOT}/{name}.log")).exists());
    }
    let unsafe_snapshot = serde_json::json!([
            {"path": format!("{ROOT}/../escape.log"), "size": 1048577, "refusal": "internal_doc_file_cap (1 MiB)"}
        ]).to_string();
    let refusal = PreparedDocs::prepare(primary.to_str().unwrap(), "wi_test", &[unsafe_snapshot])
        .err()
        .unwrap();
    assert_eq!(refusal.code, "internal_doc_capture_refused");
    assert!(refusal
        .message(primary.to_str().unwrap())
        .contains("Obtain a new delivery"));
    let non_regular = serde_json::json!([
            {"path": format!("{ROOT}/link"), "size": 0, "refusal": "non_regular_or_unreadable: Too many levels of symbolic links (os error 62)"}
        ])
        .to_string();
    let prepared =
        PreparedDocs::prepare(primary.to_str().unwrap(), "wi_test", &[non_regular]).unwrap();
    assert_eq!(prepared.skipped.len(), 1);
    assert_eq!(prepared.skipped[0].path, format!("{ROOT}/link"));
    assert_eq!(
        prepared.skipped[0].reason,
        "non_regular_or_unreadable: Too many levels of symbolic links (os error 62)"
    );
    assert!(prepared
        .settlement_notes(None)
        .unwrap()
        .contains("Internal docs:"));
    prepared.copy().unwrap().commit();
    assert!(!primary.join(format!("{ROOT}/link")).exists());
}

// Exercises Unix FIFOs, non-UTF-8 byte names, and symlink loops.
#[cfg(unix)]
#[test]
fn internal_doc_symlinks_and_fifo_are_summarized_and_never_followed() {
    let worker = scratch("symlinks");
    let outside = scratch("outside");
    write(&outside, "secret.md", b"not a document");
    std::fs::create_dir_all(worker.join(ROOT)).unwrap();
    std::os::unix::fs::symlink(
        outside.join("secret.md"),
        worker.join(format!("{ROOT}/link")),
    )
    .unwrap();
    std::os::unix::fs::symlink("loop", worker.join(format!("{ROOT}/loop"))).unwrap();
    let fifo = CString::new(worker.join(format!("{ROOT}/fifo")).as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    let non_utf8 = worker.join(ROOT).join(OsString::from_vec(vec![b'n', 0xff]));
    let has_non_utf8 = match std::fs::write(non_utf8, b"not named in UTF-8") {
        Ok(()) => true,
        Err(error) if error.raw_os_error() == Some(libc::EILSEQ) => {
            eprintln!(
                "skipped non-UTF-8 filename case: the scratch filesystem requires UTF-8 names"
            );
            false
        }
        Err(error) => panic!("create non-UTF-8 name: {error}"),
    };
    let skipped_count = 3 + usize::from(has_non_utf8);
    write(&worker, &format!("{ROOT}/report.md"), b"captured report");
    let docs = capture(worker.to_str().unwrap(), None).unwrap();
    assert_eq!(docs.len(), skipped_count + 1);
    assert!(docs.iter().all(|doc| doc.refusal.is_none()));
    let captured = docs
        .iter()
        .find(|doc| doc.content_base64.is_some())
        .unwrap();
    assert_eq!(captured.path, format!("{ROOT}/report.md"));
    for (path, reason) in [
        (format!("{ROOT}/link"), "symbolic link (not followed)"),
        (format!("{ROOT}/loop"), "symbolic link (not followed)"),
        (format!("{ROOT}/fifo"), "non-regular file"),
    ] {
        let doc = docs.iter().find(|doc| doc.path == path).unwrap();
        assert_eq!(doc.skipped.as_deref(), Some(reason));
        assert!(doc.content_base64.is_none());
    }
    assert_eq!(
        docs.iter()
            .filter(|doc| doc.skipped.as_deref() == Some("non-UTF-8 name"))
            .count(),
        usize::from(has_non_utf8)
    );
    let primary = scratch("skipped-settlement");
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_test",
        &[serde_json::to_string(&docs).unwrap()],
    )
    .unwrap();
    let notes = prepared.settlement_notes(None).unwrap();
    assert!(
        notes.contains(&format!("{ROOT}/ · {skipped_count} files · 0 bytes")),
        "{notes}"
    );
    assert!(notes.contains("symbolic link (not followed)"), "{notes}");
    assert_eq!(notes.contains("non-UTF-8 name"), has_non_utf8, "{notes}");
    assert!(notes.contains("non-regular file"), "{notes}");
    assert!(!notes.contains(&format!("{ROOT}/link")), "{notes}");
    prepared.copy().unwrap().commit();
    assert_eq!(
        std::fs::read(primary.join(format!("{ROOT}/report.md"))).unwrap(),
        b"captured report"
    );
    assert!(!primary.join(format!("{ROOT}/link")).exists());
    assert!(!primary.join(format!("{ROOT}/loop")).exists());
    assert!(!primary.join(format!("{ROOT}/fifo")).exists());
    let primary = scratch("symlink-destination");
    std::fs::create_dir_all(primary.join(".cortexkit")).unwrap();
    std::os::unix::fs::symlink(&outside, primary.join(ROOT)).unwrap();
    let regular = scratch("regular-source");
    write(&regular, &format!("{ROOT}/new.md"), b"new");
    let refusal =
        PreparedDocs::prepare(primary.to_str().unwrap(), "wi_test", &[snapshot(&regular)])
            .err()
            .unwrap();
    assert_eq!(refusal.code, "internal_doc_exists");
    assert!(!outside.join("new.md").exists());
}

#[test]
fn scripts_share_delivery_cap_with_docs_and_oversized_scripts_are_skipped() {
    let worker = scratch("mixed-caps");
    for index in 0..8 {
        write(
            &worker,
            &format!("{ROOT}/{index}.md"),
            &vec![b'a'; FILE_CAP],
        );
    }
    let script = ".cortexkit/scripts/acceptance.sh";
    let large = ".cortexkit/scripts/large.sh";
    write(&worker, script, b"#!/bin/sh\n");
    write(&worker, large, &vec![b'b'; FILE_CAP + 1]);
    let docs = capture(worker.to_str().unwrap(), None).unwrap();
    assert_eq!(docs.len(), 10);
    assert_eq!(
        docs.iter()
            .find(|doc| doc.path == script)
            .unwrap()
            .skip_reason(),
        None
    );
    assert_eq!(
        docs.iter()
            .find(|doc| doc.path == large)
            .unwrap()
            .skip_reason(),
        Some(FILE_CAP_REASON)
    );
    let primary = scratch("mixed-caps-primary");
    let prepared =
        PreparedDocs::prepare(primary.to_str().unwrap(), "wi_test", &[snapshot(&worker)]).unwrap();
    assert!(prepared.reclaim_holds().iter().any(|doc| doc.path == large));
    prepared.copy().unwrap().commit();
    assert!(primary.join(script).exists());
    assert!(!primary.join(large).exists());
    assert_eq!(std::fs::read(primary.join(script)).unwrap(), b"#!/bin/sh\n");
    assert_eq!(
        std::fs::read(primary.join(format!("{ROOT}/0.md")))
            .unwrap()
            .len(),
        FILE_CAP
    );
    assert!(!primary.join(format!("{ROOT}/7.md")).exists());
}

// Exercises a Unix FIFO and symbolic link alongside the regular scripts.
#[cfg(unix)]
#[test]
fn scripts_skip_symlinks_and_special_files_but_refuse_unsafe_destinations() {
    let worker = scratch("unsafe-scripts");
    let outside = scratch("outside-scripts");
    let primary = scratch("unsafe-script-primary");
    std::fs::create_dir_all(worker.join(".cortexkit/scripts")).unwrap();
    std::os::unix::fs::symlink(&outside, worker.join(".cortexkit/scripts/link")).unwrap();
    let fifo = CString::new(
        worker
            .join(".cortexkit/scripts/fifo")
            .as_os_str()
            .as_bytes(),
    )
    .unwrap();
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    let docs = capture(worker.to_str().unwrap(), None).unwrap();
    assert_eq!(docs.len(), 2);
    assert!(docs.iter().all(|doc| doc.refusal.is_none()));
    assert!(docs
        .iter()
        .any(|doc| doc.skipped.as_deref() == Some("symbolic link (not followed)")));
    assert!(docs
        .iter()
        .any(|doc| doc.skipped.as_deref() == Some("non-regular file")));
    let prepared =
        PreparedDocs::prepare(primary.to_str().unwrap(), "wi_test", &[snapshot(&worker)]).unwrap();
    assert_eq!(prepared.skipped.len(), 2);
    let regular = scratch("regular-scripts");
    write(&regular, ".cortexkit/scripts/new.sh", b"new");
    std::fs::create_dir_all(primary.join(".cortexkit")).unwrap();
    std::os::unix::fs::symlink(&outside, primary.join(".cortexkit/scripts")).unwrap();
    assert_eq!(
        PreparedDocs::prepare(primary.to_str().unwrap(), "wi_test", &[snapshot(&regular)])
            .err()
            .unwrap()
            .code,
        "internal_doc_exists"
    );
    assert!(!outside.join("new.sh").exists());
}

// Checks Unix owner-only permissions and execute mode.
#[cfg(unix)]
#[test]
fn script_nonexecutable_mode_and_rollback_are_owner_only() {
    let worker = scratch("script-mode");
    let primary = scratch("script-mode-primary");
    let path = ".cortexkit/scripts/read-only.sh";
    write(&worker, path, b"script");
    std::fs::set_permissions(worker.join(path), std::fs::Permissions::from_mode(0o664)).unwrap();
    let prepared =
        PreparedDocs::prepare(primary.to_str().unwrap(), "wi_test", &[snapshot(&worker)]).unwrap();
    let copied = prepared.copy().unwrap();
    assert_eq!(
        std::fs::metadata(primary.join(path))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o600
    );
    drop(copied);
    assert!(!primary.join(path).exists());
}

// This fixture creates a file symlink, which is not available to every Windows test user.
#[cfg(unix)]
#[test]
fn prompt_internal_doc_inspection_rejects_links_oversize_and_excess_total() {
    let repo = scratch("prompt-inspection");
    let normal = format!("{ROOT}/00-normal.md");
    let oversized = format!("{ROOT}/designs/oversized.md");
    let linked = format!("{ROOT}/designs/link.md");
    let directory = format!("{ROOT}/designs/not-a-file");
    write(&repo, &normal, b"design");
    write(&repo, &oversized, &vec![b'x'; FILE_CAP + 1]);
    write(&repo, &format!("{ROOT}/outside.md"), b"outside");
    std::fs::create_dir_all(repo.join(&directory)).unwrap();
    std::os::unix::fs::symlink(repo.join(format!("{ROOT}/outside.md")), repo.join(&linked))
        .unwrap();
    let mut paths = (0..8)
        .map(|index| format!("{ROOT}/bulk/{index}.md"))
        .collect::<Vec<_>>();
    for path in &paths {
        write(&repo, path, &vec![b'b'; FILE_CAP]);
    }
    let excess = format!("{ROOT}/zz-excess.md");
    write(&repo, &excess, &vec![b'x'; FILE_CAP]);
    paths.extend([
        normal.clone(),
        oversized.clone(),
        linked.clone(),
        excess.clone(),
        directory.clone(),
    ]);

    let inspected = inspect_prompt_docs(&repo, &paths);
    let result = |path: &str| inspected.iter().find(|doc| doc.path == path).unwrap();
    assert_eq!(result(&normal).reason, None);
    assert_eq!(result(&oversized).reason.as_deref(), Some(FILE_CAP_REASON));
    assert!(
        result(&linked).reason.is_some(),
        "symlink must not be followed"
    );
    assert!(!inspected.iter().any(|doc| doc.path == directory));
    assert_eq!(result(&excess).reason.as_deref(), Some(TOTAL_CAP_REASON));
    let outside = inspect_prompt_docs(&repo, &["outside.md".into()]);
    assert!(outside[0]
        .reason
        .as_deref()
        .unwrap()
        .contains("outside the internal-docs root"));
    let missing = format!("{ROOT}/missing.md");
    let missing_result = inspect_prompt_docs(&repo, std::slice::from_ref(&missing));
    assert_eq!(missing_result[0].size, None);
    assert!(missing_result[0]
        .reason
        .as_deref()
        .unwrap()
        .contains("does not exist"));
    assert_eq!(result(&normal).size, Some(6));
    assert_eq!(result(&oversized).size, Some((FILE_CAP + 1) as u64));
    assert_eq!(result(&excess).size, Some(FILE_CAP as u64));
    let _ = std::fs::remove_dir_all(repo);
}

#[test]
fn prompt_internal_doc_inspection_ignores_directory_citations() {
    let repo = scratch("prompt-directory-inspection");
    let directories = vec![
        format!("{ROOT}/"),
        format!("{ROOT}/investigations/core-crate-split/"),
    ];
    assert!(inspect_prompt_docs(&repo, &directories).is_empty());

    let existing = format!("{ROOT}/investigations/existing");
    write(
        &repo,
        &format!("{existing}/placeholder.md"),
        b"not an input",
    );
    let mut paths = directories;
    paths.push(existing.clone());
    paths.push(format!("{existing}/"));
    assert!(inspect_prompt_docs(&repo, &paths).is_empty());
    let _ = std::fs::remove_dir_all(repo);
}
#[test]
fn suffixing_a_name_without_an_extension_appends_the_work_item_id() {
    assert_eq!(
        suffixed_path(".cortexkit/internal-docs/README", "wi_manual", 1),
        ".cortexkit/internal-docs/README.wi_manual"
    );
    assert_eq!(
        suffixed_path(".cortexkit/internal-docs/README", "wi_manual", 2),
        ".cortexkit/internal-docs/README.wi_manual.2"
    );
}

#[test]
fn oversized_existing_internal_doc_still_refuses() {
    let worker = scratch("oversized-existing-worker");
    let primary = scratch("oversized-existing-primary");
    let path = ".cortexkit/internal-docs/audits/report.md";
    write(&worker, path, b"incoming");
    write(&primary, path, &vec![b'o'; FILE_CAP + 1]);
    let refusal = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_oversized",
        &[snapshot(&worker)],
    )
    .err()
    .unwrap();
    assert_eq!(refusal.code, "internal_doc_exists");
    assert_eq!(refusal.paths, [path]);
    assert_eq!(
        std::fs::metadata(primary.join(path)).unwrap().len(),
        (FILE_CAP + 1) as u64
    );
}

fn content_doc(path: &str, bytes: &[u8]) -> serde_json::Value {
    serde_json::json!({"path": path, "size": bytes.len(), "content_base64": STANDARD.encode(bytes)})
}

/// Every file under the primary checkout's `.cortexkit`, so a test can prove nothing
/// beyond the expected reports was written.
fn cortexkit_files(primary: &Path) -> Vec<String> {
    fn walk(base: &Path, directory: &Path, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(directory) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                out.push(
                    path.strip_prefix(base)
                        .unwrap()
                        .components()
                        .map(|part| part.as_os_str().to_string_lossy())
                        .collect::<Vec<_>>()
                        .join("/"),
                );
            }
        }
    }
    let mut out = Vec::new();
    walk(primary, &primary.join(".cortexkit"), &mut out);
    out.sort();
    out
}

#[test]
fn nested_git_clone_is_neither_captured_nor_carried_but_report_beside_it_is() {
    let worker = scratch("nested-git-worker");
    let primary = scratch("nested-git-primary");
    let clone = format!("{ROOT}/research/clone");
    let worktree = format!("{ROOT}/research/worktree");
    let report = format!("{ROOT}/research/report.md");
    write(
        &worker,
        &format!("{clone}/.git/HEAD"),
        b"ref: refs/heads/main\n",
    );
    write(
        &worker,
        &format!("{clone}/.git/objects/pack/pack-1.pack"),
        b"PACK",
    );
    write(&worker, &format!("{clone}/src/x.rs"), b"fn main() {}\n");
    // A linked worktree marks itself with a `.git` file rather than a directory.
    write(
        &worker,
        &format!("{worktree}/.git"),
        b"gitdir: /elsewhere\n",
    );
    write(&worker, &format!("{worktree}/notes.md"), b"checkout file");
    write(&worker, &report, b"research report");

    let captured = capture(worker.to_str().unwrap(), None).unwrap();
    for directory in [&clone, &worktree] {
        let entries = captured
            .iter()
            .filter(|doc| path_is_within(&doc.path, directory))
            .collect::<Vec<_>>();
        assert_eq!(entries.len(), 1, "{directory}: {entries:?}");
        assert_eq!(entries[0].path, *directory);
        assert!(entries[0].content_base64.is_none());
        assert_eq!(
            entries[0].skip_reason(),
            Some(format!("nested git repository, not carried: {directory}").as_str())
        );
        assert!(settlement_blocking_reason(entries[0]).is_none());
    }
    assert!(captured
        .iter()
        .any(|doc| doc.path == report && doc.content_base64.is_some()));

    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_nested_git",
        &[serde_json::to_string(&captured).unwrap()],
    )
    .unwrap();
    assert_eq!(prepared.files.keys().collect::<Vec<_>>(), [&report]);
    let nested = prepared
        .skipped
        .iter()
        .filter(|doc| doc.reason.starts_with(NESTED_GIT_PREFIX))
        .map(|doc| doc.path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(nested, [clone.as_str(), worktree.as_str()]);
    assert!(prepared.reclaim_holds().is_empty());
    let notes = prepared.settlement_notes(None).unwrap();
    assert!(
        notes.contains(&format!("nested git repository, not carried: {clone}")),
        "{notes}"
    );
    prepared.copy().unwrap().commit();
    assert_eq!(cortexkit_files(&primary), [report.clone()]);
    assert_eq!(
        std::fs::read(primary.join(&report)).unwrap(),
        b"research report"
    );
}

#[test]
fn settlement_drill_in_hint_names_the_stored_campaign_slice_id() {
    // Destination names use a filename-safe id (`:` becomes `_`), but the
    // `work show id=...` hint is for the work tool and must print the id the
    // store knows, so a reader can paste it into any work action.
    let primary = scratch("drill-in-hint-primary");
    let slice = "wi:ct_fa4e0000-0000-4000-8000-000000000020:0:s12";
    let report = format!("{ROOT}/audits/report.md");
    let snapshot = serde_json::json!([
        content_doc(&report, b"report"),
        {"path": format!("{ROOT}/audits/large.md"), "size": 900, "skipped": TOTAL_CAP_REASON},
    ])
    .to_string();
    let prepared = PreparedDocs::prepare(primary.to_str().unwrap(), slice, &[snapshot]).unwrap();
    let notes = prepared.settlement_notes(None).unwrap();
    let hint = notes
        .lines()
        .find(|line| line.starts_with("work show id="))
        .unwrap_or_else(|| panic!("no drill-in hint: {notes}"));
    assert!(
        hint.starts_with(&format!("work show id={slice} paths=")),
        "{hint}"
    );
    assert!(!notes.contains("wi_ct_"), "{notes}");
}

#[test]
fn frozen_snapshot_with_git_contents_carries_only_the_report() {
    // A snapshot frozen before capture skipped nested repositories stores `.git` bytes and
    // checkout files with content; settlement must still carry none of them.
    let primary = scratch("frozen-git-primary");
    let clone = format!("{ROOT}/research/mc-source");
    let report = format!("{ROOT}/research/summary.md");
    let frozen = serde_json::json!([
            content_doc(&format!("{clone}/.git/config"), b"[core]\n"),
            content_doc(&format!("{clone}/.git/objects/pack/pack-1.idx"), b"IDX"),
            content_doc(&format!("{clone}/src/index.ts"), b"export {}\n"),
            {"path": format!("{clone}/.git/objects/pack/pack-1.pack"), "size": 900, "skipped": TOTAL_CAP_REASON},
            content_doc(&report, b"summary"),
        ])
        .to_string();
    let prepared =
        PreparedDocs::prepare(primary.to_str().unwrap(), "wi_frozen_git", &[frozen]).unwrap();
    assert!(prepared.reclaim_holds().is_empty());
    assert_eq!(prepared.files.keys().collect::<Vec<_>>(), [&report]);
    assert_eq!(
        prepared.skipped,
        [SkippedDoc {
            path: clone.clone(),
            size: 7 + 3 + 10 + 900,
            reason: format!("nested git repository, not carried: {clone}"),
        }]
    );
    prepared.copy().unwrap().commit();
    assert_eq!(cortexkit_files(&primary), [report]);
}

#[test]
fn destination_nested_repository_is_never_written_into() {
    let worker = scratch("destination-git-worker");
    let primary = scratch("destination-git-primary");
    let nested = format!("{ROOT}/research/shared/nested/clone");
    let incoming = format!("{nested}/src/new.md");
    let report = format!("{ROOT}/research/shared/00-report.md");
    write(&worker, &incoming, b"incoming");
    write(&worker, &report, b"report");
    let prepare = || {
        PreparedDocs::prepare(
            primary.to_str().unwrap(),
            "wi_destination_git",
            &[snapshot(&worker)],
        )
        .unwrap()
    };
    let prepared = prepare();
    assert_eq!(prepared.files.len(), 2);
    write(&primary, &format!("{nested}/.git"), b"gitdir: /elsewhere\n");

    // The copy must notice a repository that appeared after preparation, even
    // when an earlier file already checked the shared ancestor directories.
    let refusal = prepared.copy().err().expect("copy must refuse");
    assert_eq!(refusal.paths, [incoming.clone()]);
    assert!(refusal.detail.unwrap().contains(&nested));
    assert!(!primary.join(&report).exists(), "refuse before any write");
    assert!(!primary.join(&incoming).exists());

    let prepared = prepare();
    assert_eq!(prepared.files.keys().collect::<Vec<_>>(), [&report]);
    assert!(prepared
        .skipped
        .iter()
        .any(|doc| doc.path == nested && doc.reason.starts_with(NESTED_GIT_PREFIX)));
    prepared.copy().unwrap().commit();
    assert!(!primary.join(&incoming).exists());
    assert_eq!(std::fs::read(primary.join(&report)).unwrap(), b"report");
}

#[test]
fn oversized_directory_is_deferred_and_remaining_files_are_named_individually() {
    let worker = scratch("oversized-directory-worker");
    let primary = scratch("oversized-directory-primary");
    let vendor = format!("{ROOT}/research/vendor");
    let vendored = (0..9)
        .map(|index| format!("{vendor}/lib/part-{index}.md"))
        .collect::<Vec<_>>();
    for path in &vendored {
        write(&worker, path, &vec![b'v'; FILE_CAP]);
    }
    let findings = format!("{vendor}/lib/findings.dat");
    let report = format!("{ROOT}/research/report.md");
    let data = format!("{ROOT}/audits/data.json");
    write(&worker, &findings, b"findings beside generated files");
    write(&worker, &report, b"small report");
    write(&worker, &data, &vec![b'd'; FILE_CAP]);

    let captured = capture(worker.to_str().unwrap(), None).unwrap();
    let expected_carried = [&data, &findings, &report]
        .into_iter()
        .chain(vendored[..6].iter())
        .cloned()
        .collect::<BTreeSet<_>>();
    assert_eq!(
        captured
            .iter()
            .filter(|doc| doc.content_base64.is_some())
            .map(|doc| doc.path.clone())
            .collect::<BTreeSet<_>>(),
        expected_carried,
    );
    let expected_skipped = vendored[6..]
        .iter()
        .map(|path| SkippedDoc {
            path: path.clone(),
            size: FILE_CAP as u64,
            reason: TOTAL_CAP_REASON.into(),
        })
        .collect::<Vec<_>>();
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_oversized_directory",
        &[serde_json::to_string(&captured).unwrap()],
    )
    .unwrap();
    assert_eq!(
        prepared.files.keys().cloned().collect::<BTreeSet<_>>(),
        expected_carried
    );
    assert_eq!(prepared.skipped, expected_skipped);
    assert_eq!(prepared.reclaim_holds(), expected_skipped);
    prepared.copy().unwrap().commit();
    assert_eq!(
        cortexkit_files(&primary)
            .into_iter()
            .collect::<BTreeSet<_>>(),
        expected_carried
    );

    // Older snapshots can contain more content than fits after other reports take precedence.
    let old_primary = scratch("oversized-directory-old-primary");
    let mut frozen = vendored[..8]
        .iter()
        .map(|path| content_doc(path, &vec![b'v'; FILE_CAP]))
        .collect::<Vec<_>>();
    frozen.push(
        serde_json::json!({"path": vendored[8], "size": FILE_CAP, "skipped": TOTAL_CAP_REASON}),
    );
    frozen.push(content_doc(&report, b"small report"));
    frozen.push(content_doc(&data, &vec![b'd'; FILE_CAP]));
    frozen.push(content_doc(&findings, b"findings beside generated files"));
    let prepared = PreparedDocs::prepare(
        old_primary.to_str().unwrap(),
        "wi_oversized_directory",
        &[serde_json::Value::Array(frozen).to_string()],
    )
    .unwrap();
    assert_eq!(
        prepared.files.keys().cloned().collect::<BTreeSet<_>>(),
        expected_carried
    );
    let mut actual_skipped = prepared.skipped.clone();
    actual_skipped.sort_by(|left, right| left.path.cmp(&right.path));
    assert_eq!(actual_skipped, expected_skipped);
}

#[test]
fn small_findings_beside_a_sixteen_mib_log_and_another_report_are_carried() {
    let worker = scratch("large-log-worker");
    let primary = scratch("large-log-primary");
    let findings = format!("{ROOT}/investigations/campaign-flakes/findings.md");
    let log = format!("{ROOT}/investigations/campaign-flakes/raw.log");
    let report = format!("{ROOT}/audits/report.md");
    write(&worker, &findings, b"small findings");
    write(&worker, &log, &vec![b'l'; 16 * FILE_CAP]);
    write(&worker, &report, b"other report");
    let captured = capture(worker.to_str().unwrap(), None).unwrap();
    assert_eq!(captured.len(), 3);
    let prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_large_log",
        &[serde_json::to_string(&captured).unwrap()],
    )
    .unwrap();
    assert_eq!(
        prepared.files.keys().collect::<Vec<_>>(),
        [&report, &findings]
    );
    assert_eq!(
        prepared.skipped,
        [SkippedDoc {
            path: log,
            size: (16 * FILE_CAP) as u64,
            reason: FILE_CAP_REASON.into(),
        }]
    );
    prepared.copy().unwrap().commit();
    assert_eq!(
        std::fs::read(primary.join(&findings)).unwrap(),
        b"small findings"
    );
    assert_eq!(
        std::fs::read(primary.join(&report)).unwrap(),
        b"other report"
    );
}

#[test]
fn many_oversized_internal_docs_settle_notes_use_one_summary_line() {
    let worker = scratch("many-oversized-worker");
    let primary = scratch("many-oversized-primary");
    let paths = (0..5)
        .map(|index| format!("{ROOT}/reports/report-{index}.md"))
        .collect::<Vec<_>>();
    for path in &paths {
        write(&worker, path, &[b'x'; 100]);
    }
    let snapshot = paths
            .iter()
            .map(|path| {
                serde_json::json!({"path": path, "size": FILE_CAP + 1, "skipped": FILE_CAP_REASON})
            })
            .collect::<Vec<_>>();
    let snapshot = serde_json::Value::Array(snapshot).to_string();
    let mut prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_many_oversized",
        &[snapshot.clone()],
    )
    .unwrap();
    assert_eq!(prepared.skipped.len(), 5);
    prepared
        .prepare_worktree_fallback(Some(worker.to_str().unwrap()), &snapshot)
        .unwrap();
    assert_eq!(prepared.files.len(), 5);
    prepared.set_changed_since_delivery(vec![paths[0].clone()]);
    let notes = prepared.settlement_notes(None).unwrap();
    let expected = format!(
            "5 internal docs ({}) were too large to store at delivery and were copied from the worktree instead.",
            crate::delivery_review::internal_doc_size(500)
        );
    assert!(notes.contains(&expected), "{notes}");
    assert!(
        !notes.contains("carried from the worktree (too large to store at delivery)"),
        "{notes}"
    );
    for path in &paths {
        assert!(!notes.contains(&format!("{path} · ")), "{notes}");
    }
    assert!(
        notes.contains(&format!("{}: {CHANGED_SINCE_DELIVERY_NOTE}", paths[0])),
        "{notes}"
    );
    std::fs::remove_dir_all(worker).unwrap();
    std::fs::remove_dir_all(primary).unwrap();
}

#[test]
fn oversized_carried_file_preview_promises_worktree_copy_and_settle_carries_it() {
    let worker = scratch("oversized-preview-worker");
    let primary = scratch("oversized-preview-primary");
    let path = format!("{ROOT}/reports/late-review-red-87c97ba789.log");
    let bytes = vec![b'x'; FILE_CAP + 1024];
    write(&worker, &path, &bytes);
    let captured = capture(worker.to_str().unwrap(), None).unwrap();
    let doc = captured
        .iter()
        .find(|doc| doc.path == path)
        .expect("captured");
    assert_eq!(doc.skip_reason(), Some(FILE_CAP_REASON));
    let frozen = serde_json::to_string(&captured).unwrap();
    let preview = crate::delivery_review::append_internal_docs(
        String::new(),
        &frozen,
        &serde_json::json!({"delivery": "files"}),
        None,
    );
    assert!(
        !preview.contains("not carried"),
        "worktree-recoverable file must not be called not carried: {preview}"
    );
    assert!(
        preview.contains("not stored with the delivery"),
        "{preview}"
    );
    assert!(
        preview.contains("settle copies it from the worktree while the worktree exists"),
        "{preview}"
    );
    let mut prepared = PreparedDocs::prepare(
        primary.to_str().unwrap(),
        "wi_oversized_preview",
        &[frozen.clone()],
    )
    .unwrap();
    assert!(prepared.skipped.iter().any(|doc| doc.path == path));
    prepared
        .prepare_worktree_fallback(Some(worker.to_str().unwrap()), &frozen)
        .unwrap();
    assert!(
        prepared.files.contains_key(&path),
        "settle must carry the worktree copy"
    );
    assert!(
        !prepared.skipped.iter().any(|doc| doc.path == path),
        "recovered file must leave the skipped list"
    );
    std::fs::remove_dir_all(worker).unwrap();
    std::fs::remove_dir_all(primary).unwrap();
}
