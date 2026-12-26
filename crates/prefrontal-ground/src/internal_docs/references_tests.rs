use crate::internal_docs::{capture, DisposalDocs, PreparedDocs, FILE_CAP};
use prefrontal_test_support::ScratchDir;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

const REPORT: &str = ".cortexkit/internal-docs/audits/report.md";

fn write(root: &Path, path: &str, bytes: &str) {
    let destination = root.join(path);
    fs::create_dir_all(destination.parent().unwrap()).unwrap();
    fs::write(destination, bytes).unwrap();
}

/// A worker and a main checkout with the same report, and the snapshot that says so.
fn identical(size: usize) -> (ScratchDir, ScratchDir, String) {
    let worker = ScratchDir::new("reference-worker");
    let main = ScratchDir::new("reference-main");
    let report = "r".repeat(size);
    write(worker.path(), REPORT, &report);
    write(main.path(), REPORT, &report);
    let docs = capture(worker.path().to_str().unwrap(), main.path().to_str()).unwrap();
    assert!(docs[0].main_checkout_sha256.is_some() && docs[0].content_base64.is_none());
    (worker, main, serde_json::to_string(&docs).unwrap())
}

fn prepare(worker: &ScratchDir, main: &ScratchDir, snapshot: &str) -> PreparedDocs {
    let mut prepared = PreparedDocs::prepare_with_launch_hashes(
        main.path().to_str().unwrap(),
        "wi_reference",
        &[snapshot.to_string()],
        Some(BTreeMap::new()),
    )
    .unwrap();
    prepared
        .rely_on_references(snapshot, worker.path().to_str(), &[])
        .unwrap();
    prepared
}

#[test]
fn a_referenced_file_lost_after_the_preparation_comes_from_the_worker() {
    for size in [6, FILE_CAP + 1] {
        let (worker, main, snapshot) = identical(size);
        let prepared = prepare(&worker, &main, &snapshot);
        fs::remove_file(main.join(REPORT)).unwrap();

        let copied = prepared.copy().unwrap();
        assert!(copied.settlement_notes(None).unwrap().contains(REPORT));
        copied.commit();

        assert_eq!(
            fs::read_to_string(main.join(REPORT)).unwrap(),
            "r".repeat(size)
        );
    }
}

#[test]
fn a_referenced_file_edited_in_the_main_checkout_keeps_both_versions() {
    let (worker, main, snapshot) = identical(6);
    let prepared = prepare(&worker, &main, &snapshot);
    write(main.path(), REPORT, "edited");

    prepared.copy().unwrap().commit();

    assert_eq!(fs::read_to_string(main.join(REPORT)).unwrap(), "edited");
    let beside = ".cortexkit/internal-docs/audits/report.wi_reference.md";
    assert_eq!(fs::read_to_string(main.join(beside)).unwrap(), "rrrrrr");
}

#[test]
fn a_referenced_file_gone_from_both_checkouts_refuses() {
    let (worker, main, snapshot) = identical(6);
    let prepared = prepare(&worker, &main, &snapshot);
    fs::remove_file(main.join(REPORT)).unwrap();
    // Other bytes than the delivered ones are no replacement for them.
    write(worker.path(), REPORT, "later!");

    let refusal = prepared.copy().err().unwrap();

    assert_eq!(refusal.code, "internal_doc_reference_lost");
    assert!(refusal.message("/main").contains(REPORT));
    assert!(!main.join(REPORT).exists());
}

#[test]
fn a_discard_copies_a_referenced_file_the_main_checkout_lost() {
    let (worker, main, snapshot) = identical(6);
    let carry = || {
        DisposalDocs::carry(
            Ok(main.path().to_str().unwrap().into()),
            worker.path().to_str().unwrap(),
            "wi_reference",
            std::slice::from_ref(&snapshot),
            Vec::new(),
            Some(BTreeMap::new()),
        )
    };
    let unneeded = carry();
    assert!(!unneeded.has_documents(), "the main checkout still has it");
    unneeded.commit();

    fs::remove_file(main.join(REPORT)).unwrap();
    carry().commit();
    assert_eq!(fs::read_to_string(main.join(REPORT)).unwrap(), "rrrrrr");

    fs::remove_file(main.join(REPORT)).unwrap();
    fs::remove_file(worker.join(REPORT)).unwrap();
    let gone = carry();
    let notes = gone.settlement_notes(None).unwrap();
    assert!(notes.contains(REPORT), "{notes}");
}
