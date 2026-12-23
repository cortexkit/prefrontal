use super::*;
use crate::artifact::{ArtifactKind, CreateArtifact};
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

fn fixture(label: &str) -> (ScratchDir, AlfonsoCoreStore, String) {
    let dir = ScratchDir::new(label);
    let store = open_migrated_for_tests(&dev_descriptor(
        label,
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    store
        .register_inbox_test_head("head", "opencode", "ses")
        .unwrap();
    let artifact = store
        .create_artifact(&CreateArtifact {
            owner_agent_id: "head".into(),
            project_id: None,
            title: "review snapshot".into(),
            mime: "text/plain".into(),
            kind: ArtifactKind::File,
            sealed: true,
            digest: Some("a".repeat(64)),
            byte_count: Some(10),
            url: None,
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 1,
            sealed_at: Some(1),
        })
        .unwrap();
    store
        .review_create(&CreateReviewInput {
            review_id: Some("review".into()),
            agent_id: "head".into(),
            opened_by: ReviewParty::user(),
            subject_kind: "diff".into(),
            subject: json!({"kind":"diff"}),
            file_computer: None,
            file_path: None,
            attachment_source: None,
            version: "version".into(),
            snapshot: Some(ReviewSnapshot::Stored {
                artifact_id: artifact.artifact_id.clone(),
                sha256: "b".repeat(64),
                size_bytes: 10,
            }),
            notes: vec![],
            send: None,
            ask_request_id: None,
            notify_agent: false,
            now: 1,
        })
        .unwrap()
        .unwrap();
    (dir, store, artifact.artifact_id)
}

fn unchanged() -> RoundInput {
    RoundInput {
        review_id: "review".into(),
        version: "version".into(),
        sender: ReviewParty::user(),
        subject: json!({"kind":"diff"}),
        snapshot: None,
        notes: vec![],
        send: None,
        notify_agent: false,
        now: 2,
    }
}

#[test]
fn deleting_one_shared_round_keeps_the_snapshot_until_review_deletion() {
    let (_dir, store, artifact) = fixture("store-review-snapshot-pin");
    store.review_round(&unchanged()).unwrap().unwrap();
    store
        .with_conn(|c| {
            assert!(c
                .execute("DELETE FROM artifact WHERE artifact_id=?1", [&artifact])
                .is_err());
            c.execute(
                "DELETE FROM review_round WHERE review_id='review' AND number=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(store.artifact(&artifact).unwrap().is_some());
    store.review_delete("review").unwrap();
    assert!(store.artifact(&artifact).unwrap().is_none());
    assert!(store.artifact_blob(&"a".repeat(64)).unwrap().is_none());
    assert_eq!(store.artifact_blob_garbage().unwrap(), vec!["a".repeat(64)]);
}

#[test]
fn legacy_diff_rounds_reuse_their_pointer_without_typed_metadata() {
    let (_dir, store, artifact) = fixture("store-review-legacy-snapshot");
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE review_round SET snapshot_json=NULL WHERE review_id='review'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    store.review_round(&unchanged()).unwrap().unwrap();
    let review = store.review_get("review").unwrap().unwrap();
    assert_eq!(review.rounds.len(), 2);
    for round in &review.rounds {
        assert!(round.snapshot.is_none());
        assert_eq!(
            round.snapshot_artifact_id.as_deref(),
            Some(artifact.as_str())
        );
    }
}
