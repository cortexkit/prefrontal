use super::tests::{Rig, T0};
use super::tool::ToolOutcome;
use super::*;

fn create(rig: &Rig, bytes: &[u8]) -> Value {
    std::fs::write(rig.plan_path(), bytes).unwrap();
    rig.op(
        OP_CREATE,
        json!({"agent":"head-a", "sendId":"open",
        "subject":{"kind":"file", "path":rig.plan_path(), "sha256":snapshots::sha256(bytes)},
        "notes":[]}),
        T0,
    )
    .unwrap()["review"]
        .clone()
}

fn artifact_count(rig: &Rig) -> usize {
    rig.store
        .list_artifacts_for_agent("head-a", None)
        .unwrap()
        .len()
}

fn blob_path(rig: &Rig, id: &str) -> std::path::PathBuf {
    let digest = rig.store.artifact(id).unwrap().unwrap().digest.unwrap();
    crate::artifacts_v2::cas_path(&crate::artifacts_v2::artifact_store_location(), &digest)
}

fn stored_bytes(rig: &Rig, round: &Value, expected: &[u8]) -> String {
    let snapshot = &round["snapshot"];
    assert_eq!(snapshot["state"], "stored");
    assert_eq!(round["hasSnapshot"], true);
    assert_eq!(snapshot["sha256"], snapshots::sha256(expected));
    assert_eq!(snapshot["sha256"], round["version"]);
    assert_eq!(snapshot["sizeBytes"], expected.len());
    let id = snapshot["artifactId"].as_str().unwrap();
    let record = rig.store.artifact(id).unwrap().unwrap();
    assert!(record.sealed);
    assert_eq!(
        crate::artifacts_v2::read_core_file(&rig.store, id).unwrap(),
        expected
    );
    id.to_string()
}

#[test]
fn file_versions_store_exact_bytes_and_unchanged_rounds_reuse_the_copy() {
    let rig = Rig::new("review-file-copies");
    let first = create(&rig, b"first\r\n\0\xff");
    let first_id = stored_bytes(&rig, &first["rounds"][0], b"first\r\n\0\xff");
    let second = b"second\n\xe2\x98\x83";
    std::fs::write(rig.plan_path(), second).unwrap();
    let params = json!({"review":first["id"], "sendId":"next", "version":snapshots::sha256(second), "notes":[]});
    let next = rig.op(OP_ROUND, params.clone(), T0 + 1).unwrap();
    let id = stored_bytes(&rig, &next["review"]["rounds"][1], second);
    assert_ne!(id, first_id);
    let count = artifact_count(&rig);
    std::fs::remove_file(rig.plan_path()).unwrap();
    let mut unchanged = params;
    unchanged["sendId"] = json!("unchanged");
    let same = rig.op(OP_ROUND, unchanged, T0 + 2).unwrap();
    assert_eq!(
        same["review"]["rounds"][2]["snapshot"],
        next["review"]["rounds"][1]["snapshot"]
    );
    assert_eq!(artifact_count(&rig), count);
}

#[test]
fn file_request_snapshots_the_hashed_buffer_even_if_the_path_changes() {
    let rig = Rig::new("review-file-read-race");
    let bytes = b"the reviewed bytes\n";
    std::fs::write(rig.plan_path(), bytes).unwrap();
    snapshots::AFTER_FILE_HASH
        .with(|hook| *hook.borrow_mut() = Some(b"an intervening save\n".to_vec()));
    let ToolOutcome::Request(prepared) = rig
        .tool(
            "ses-a",
            json!({"action":"request", "text":"Review it",
        "subject":{"kind":"file", "path":rig.plan_path()}}),
            T0,
        )
        .unwrap()
    else {
        panic!("expected request")
    };
    rig.store.review_create(&prepared.review).unwrap().unwrap();
    let review = rig
        .store
        .review_get(prepared.review.review_id.as_deref().unwrap())
        .unwrap()
        .unwrap();
    let view = review_view(&rig.store, &review, false);
    stored_bytes(&rig, &view["rounds"][0], bytes);
    assert_eq!(
        std::fs::read(rig.plan_path()).unwrap(),
        b"an intervening save\n"
    );
}

#[test]
fn a_file_too_large_for_its_ask_is_refused_before_it_is_hashed() {
    let rig = Rig::new("review-file-over-ask-limit");
    let limit = prefrontal_core_store::ASK_ATTACHMENTS_MAX_BYTES as usize;
    let request = |path: String| {
        rig.tool(
            "ses-a",
            json!({"action":"request", "text":"Review it",
                "subject":{"kind":"file", "path":path}}),
            T0,
        )
    };
    // The hook runs right after the hash and takes the bytes out.
    snapshots::AFTER_FILE_HASH.with(|hook| *hook.borrow_mut() = Some(b"hashed".to_vec()));
    std::fs::write(rig.plan_path(), vec![b'x'; limit + 1]).unwrap();
    let refused = request(rig.plan_path()).unwrap_err();
    assert_eq!(refused.code, "attachment_too_large");
    assert_eq!(
        refused.message,
        "ask attachments exceed the total limit of 262144 raw bytes"
    );
    let folder = request(rig.dir.path().to_string_lossy().into_owned()).unwrap_err();
    assert_eq!(folder.code, "file_unreadable");
    assert!(snapshots::AFTER_FILE_HASH.with(|hook| hook.borrow_mut().take().is_some()));
    assert_eq!(artifact_count(&rig), 0);

    std::fs::write(rig.plan_path(), vec![b'x'; limit]).unwrap();
    assert!(matches!(
        request(rig.plan_path()).unwrap(),
        ToolOutcome::Request(_)
    ));
}

#[test]
fn oversized_file_rounds_store_nothing_and_never_a_partial_copy() {
    let rig = Rig::new("review-file-too-large");
    let bytes = vec![b'x'; snapshots::MAX_FILE_BYTES + 1];
    let before = artifact_count(&rig);
    let review = create(&rig, &bytes);
    assert_eq!(
        review["rounds"][0]["snapshot"],
        json!({"state":"too_large", "sizeBytes":bytes.len()})
    );
    assert_eq!(review["rounds"][0]["hasSnapshot"], false);
    assert_eq!(artifact_count(&rig), before);
}

#[test]
fn remote_or_changed_files_report_why_the_snapshot_is_unavailable() {
    let rig = Rig::new("review-file-unavailable");
    std::fs::write(rig.plan_path(), b"current").unwrap();
    let mut params = json!({"agent":"head-a", "sendId":"remote",
        "subject":{"kind":"file", "computer":"another-machine", "path":rig.plan_path(),
            "sha256":snapshots::sha256(b"current")}, "notes":[]});
    let remote = rig.op(OP_CREATE, params.clone(), T0).unwrap();
    assert_eq!(
        remote["review"]["rounds"][0]["snapshot"],
        json!({"state":"unavailable", "reason":"remote_computer"})
    );
    params["sendId"] = json!("mismatch");
    params["subject"]
        .as_object_mut()
        .unwrap()
        .remove("computer");
    params["subject"]["sha256"] = json!(snapshots::sha256(b"older version"));
    let snapshot = snapshots::capture_file(
        &rig.store,
        "head-a",
        &local_computer(&rig.store).unwrap(),
        &rig.plan_path(),
        params["subject"]["sha256"].as_str().unwrap(),
    )
    .unwrap();
    assert_eq!(
        snapshot,
        ReviewSnapshot::Unavailable {
            reason: "version_mismatch".into()
        }
    );
    assert_eq!(artifact_count(&rig), 0);
}

#[test]
fn discarding_an_unfiled_review_removes_its_snapshot_artifacts() {
    let rig = Rig::new("review-discard-snapshots");
    let review = create(&rig, b"discard me");
    let id = stored_bytes(&rig, &review["rounds"][0], b"discard me");
    let path = blob_path(&rig, &id);
    assert!(path.is_file());
    super::discard_unfiled(&rig.store, review["id"].as_str().unwrap()).unwrap();
    assert!(rig.store.artifact(&id).unwrap().is_none());
    assert!(
        !path.exists(),
        "the last snapshot owner must release disk space"
    );
    assert!(rig.store.artifact_blob_garbage().unwrap().is_empty());
    assert!(rig
        .store
        .review_get(review["id"].as_str().unwrap())
        .unwrap()
        .is_none());
}

#[test]
fn deleting_a_review_removes_snapshots_but_preserves_other_blob_owners() {
    let rig = Rig::new("review-delete-snapshots");
    let review = create(&rig, b"shared content");
    let id = stored_bytes(&rig, &review["rounds"][0], b"shared content");
    let other = crate::artifacts_v2::store_core_file(
        &rig.store,
        "head-a",
        "another owner",
        "text/plain",
        b"shared content",
    )
    .unwrap();
    let digest = rig.store.artifact(&id).unwrap().unwrap().digest.unwrap();
    let path = blob_path(&rig, &id);
    super::delete(&rig.store, review["id"].as_str().unwrap()).unwrap();
    assert!(path.is_file(), "another artifact still owns these bytes");
    assert_eq!(
        rig.store.artifact_blob(&digest).unwrap().unwrap().refcount,
        1
    );
    assert!(rig.store.artifact(&id).unwrap().is_none());
    assert_eq!(
        crate::artifacts_v2::read_core_file(&rig.store, &other).unwrap(),
        b"shared content"
    );
}

#[test]
fn redundant_or_failed_round_writes_release_their_prepared_artifacts() {
    let rig = Rig::new("review-unused-capture");
    let review = create(&rig, b"one version");
    let original = &review["rounds"][0]["snapshot"];
    let extra = snapshots::file_bytes(
        &rig.store,
        "head-a",
        b"one version",
        review["rounds"][0]["version"].as_str().unwrap(),
    )
    .unwrap();
    let unused_id = extra.artifact_id().unwrap().to_string();
    let input = RoundInput {
        review_id: review["id"].as_str().unwrap().into(),
        version: review["rounds"][0]["version"].as_str().unwrap().into(),
        sender: ReviewParty::user(),
        subject: review["subject"].clone(),
        snapshot: Some(extra),
        notes: vec![],
        send: None,
        notify_agent: false,
        now: T0 + 1,
    };
    rig.store.review_round(&input).unwrap().unwrap();
    assert!(rig.store.artifact(&unused_id).unwrap().is_none());
    let saved = rig
        .op(OP_GET, json!({"review":review["id"]}), T0 + 2)
        .unwrap();
    assert_eq!(saved["rounds"][1]["snapshot"], *original);
    let mut failed = input;
    failed.review_id = "missing-review".into();
    failed.snapshot = Some(
        snapshots::store_bytes(
            &rig.store,
            "head-a",
            "unused snapshot",
            "text/plain",
            b"never attached",
        )
        .unwrap(),
    );
    let id = failed
        .snapshot
        .as_ref()
        .unwrap()
        .artifact_id()
        .unwrap()
        .to_string();
    assert_eq!(
        rig.store.review_round(&failed).unwrap(),
        Err(ReviewRefusal::ReviewNotFound)
    );
    assert!(rig.store.artifact(&id).unwrap().is_none());
}

#[test]
fn legacy_diff_rounds_keep_their_artifact_without_outcome_metadata() {
    let rig = Rig::new("review-legacy-diff-copy");
    let repo = rig.dir.join("repo");
    let (base, head) = super::tests::fixture_repository(&repo);
    let created = rig
        .op(
            OP_CREATE,
            super::tests::diff_create_params(&repo, &base, &head),
            T0,
        )
        .unwrap();
    let snapshot = created["review"]["rounds"][0]["snapshot"].clone();
    let mut legacy = rig.store.review_get("rv_t1").unwrap().unwrap();
    legacy.rounds[0].snapshot = None;
    assert_eq!(
        review_view(&rig.store, &legacy, false)["rounds"][0]["snapshot"],
        snapshot
    );
    let next = rig
        .op(
            OP_ROUND,
            json!({"review":"rv_t1", "sendId":"same-diff", "version":head, "notes":[]}),
            T0 + 1,
        )
        .unwrap();
    assert_eq!(next["review"]["rounds"][0]["snapshot"], snapshot);
    assert_eq!(next["review"]["rounds"][1]["snapshot"], snapshot);
    assert_eq!(artifact_count(&rig), 1);
}

#[test]
fn attachment_rounds_reference_the_subject_and_discard_keeps_its_bytes() {
    let rig = Rig::new("review-attachment-snapshot");
    let bytes = b"An attached document\n";
    let id = crate::artifacts_v2::store_core_file(
        &rig.store,
        "head-a",
        "attachment",
        "text/plain",
        bytes,
    )
    .unwrap();
    let record = rig.store.artifact(&id).unwrap().unwrap();
    let created = super::create_artifact(
        &json!({"sendId":"attachment-review", "subject":{
        "kind":"artifact", "artifact":id, "sha256":snapshots::sha256(bytes)}, "notes":[]}),
        &rig.store,
        T0,
        ArtifactSubject {
            record,
            agent: "head-a".into(),
            source: json!({"ask":"ask-source"}),
        },
    )
    .unwrap();
    let view = &created["review"];
    assert_eq!(stored_bytes(&rig, &view["rounds"][0], bytes), id);
    assert_eq!(artifact_count(&rig), 1, "the attachment must not be copied");
    let round = rig.op(OP_ROUND, json!({"review":view["id"], "version":snapshots::sha256(bytes), "sendId":"same-attachment", "notes":[]}), T0+1).unwrap();
    assert_eq!(
        round["review"]["rounds"][1]["snapshot"],
        view["rounds"][0]["snapshot"]
    );
    super::discard_unfiled(&rig.store, view["id"].as_str().unwrap()).unwrap();
    assert_eq!(
        crate::artifacts_v2::read_core_file(&rig.store, &id).unwrap(),
        bytes
    );
    assert_eq!(artifact_count(&rig), 1);
}

/// Apps repeat a read after a store error. When the stored copy of a change is
/// gone, they tell the person instead.
#[test]
fn a_diff_whose_stored_copy_is_gone_is_refused_for_good() {
    let rig = Rig::new("review-diff-copy-gone");
    let repository = rig.dir.join("repo");
    let (base, head) = super::tests::fixture_repository(&repository);
    let params = super::tests::diff_create_params(&repository, &base, &head);
    let created = rig.op(OP_CREATE, params, T0).unwrap();
    let id = created["review"]["rounds"][0]["snapshot"]["artifactId"]
        .as_str()
        .unwrap()
        .to_owned();
    std::fs::remove_file(blob_path(&rig, &id)).unwrap();
    let refused = rig
        .op(OP_DIFF, json!({"review": "rv_t1", "round": 1}), T0)
        .unwrap_err();
    assert_eq!(refused.code, "artifact_not_found");
}

#[test]
fn pending_blob_collection_preserves_a_new_owner_of_the_same_bytes() {
    let rig = Rig::new("review-blob-republication");
    let bytes = b"republished snapshot bytes\n";
    let review = create(&rig, bytes);
    let id = stored_bytes(&rig, &review["rounds"][0], bytes);
    let path = blob_path(&rig, &id);
    rig.store
        .review_discard_unfiled(review["id"].as_str().unwrap())
        .unwrap();
    assert!(
        path.is_file(),
        "store deletion commits before module collection"
    );
    let other = crate::artifacts_v2::store_core_file(
        &rig.store,
        "head-a",
        "new owner",
        "text/plain",
        bytes,
    )
    .unwrap();
    crate::artifacts_v2::collect_unreferenced_blobs(&rig.store).unwrap();
    assert!(path.is_file());
    assert_eq!(
        crate::artifacts_v2::read_core_file(&rig.store, &other).unwrap(),
        bytes
    );
    assert!(rig.store.artifact_blob_garbage().unwrap().is_empty());
}
