use super::*;
use crate::ask::{
    tests::fresh_store, tests::refs_input, UpdateUserAskInput, ASK_ATTACHMENTS_MAX_BYTES,
};
use crate::reviews::{CreateReviewInput, ReviewParty, ReviewSnapshot, RoundInput};
use crate::{AlfonsoCoreStore, ArtifactKind, CreateArtifact};
use prefrontal_core::ask::store::AskStore;

fn file(store: &AlfonsoCoreStore, digest: char, filename: Option<&str>) -> String {
    titled_file(store, digest, filename, "same-title.md")
}

fn titled_file(
    store: &AlfonsoCoreStore,
    digest: char,
    filename: Option<&str>,
    title: &str,
) -> String {
    store
        .create_artifact_with_sha256(
            &CreateArtifact {
                owner_agent_id: "head".into(),
                project_id: None,
                title: title.into(),
                mime: "text/markdown".into(),
                kind: ArtifactKind::File,
                sealed: true,
                digest: Some(digest.to_string().repeat(64)),
                byte_count: Some(10),
                url: None,
                staged_from: None,
                source_path: filename.map(|name| {
                    crate::scratch_root()
                        .join(name)
                        .to_string_lossy()
                        .into_owned()
                }),
                declared_size: None,
                created_at: 1,
                sealed_at: Some(1),
            },
            &digest.to_string().repeat(64),
            None,
        )
        .unwrap()
        .artifact_id
}

fn record(store: &AlfonsoCoreStore, ask: &str, ids: &[String]) {
    store
        .record_with_attachments_and_artifacts(
            &refs_input(ask),
            &[],
            ids,
            ASK_ATTACHMENTS_MAX_BYTES,
        )
        .unwrap();
}

fn update(store: &AlfonsoCoreStore, ask: &str, ids: &[String], at: i64) {
    store
        .update_user_ask(
            &UpdateUserAskInput {
                request_id: ask.into(),
                asker_session_id: "session-a".into(),
                question: "refs cutover".into(),
                context: None,
                why_it_matters: None,
                reversibility: None,
                scope: None,
                material_damage: None,
                default_decision: None,
                options: None,
                answer_kind: None,
                urgency: None,
                silence_policy: None,
                attachments: None,
                artifact_ids: Some(ids.to_vec()),
                at,
            },
            ASK_ATTACHMENTS_MAX_BYTES,
        )
        .unwrap();
}

fn projection(store: &AlfonsoCoreStore, ask: &str) -> Value {
    store
        .ask_wire_projection(&store.get(ask).unwrap().unwrap())
        .unwrap()
}

fn review_rounds(store: &AlfonsoCoreStore, ask: &str) -> [String; 3] {
    store
        .register_inbox_test_head("head", "opencode", "session-a")
        .unwrap();
    let files = [
        file(store, 'a', None),
        file(store, 'b', None),
        file(store, 'c', None),
    ];
    let snapshots = [
        file(store, 'd', None),
        file(store, 'e', None),
        file(store, 'f', None),
    ];
    let snapshot = |i: usize| ReviewSnapshot::Stored {
        artifact_id: snapshots[i].clone(),
        sha256: "d".repeat(64),
        size_bytes: 10,
    };
    record(store, ask, &files[..1]);
    store
        .review_create(&CreateReviewInput {
            review_id: Some("review".into()),
            agent_id: "head".into(),
            opened_by: ReviewParty::agent("head"),
            subject_kind: "file".into(),
            subject: json!({"kind":"file"}),
            file_computer: None,
            file_path: None,
            attachment_source: None,
            version: "first".into(),
            snapshot: Some(snapshot(0)),
            notes: vec![],
            send: None,
            ask_request_id: Some(ask.into()),
            notify_agent: false,
            now: 1000,
        })
        .unwrap()
        .unwrap();
    for i in 1..3 {
        store
            .review_round_with_ask_artifact(
                &RoundInput {
                    review_id: "review".into(),
                    version: format!("version-{i}"),
                    sender: ReviewParty::agent("head"),
                    subject: json!({"kind":"file"}),
                    snapshot: Some(snapshot(i)),
                    notes: vec![],
                    send: None,
                    notify_agent: false,
                    now: 1000 + i as i64 * 1000,
                },
                ask,
                &files[i],
            )
            .unwrap()
            .unwrap();
    }
    files
}

fn attachment_review(
    store: &AlfonsoCoreStore,
    ask: &str,
    artifact: &str,
) -> crate::reviews::ReviewRecord {
    store
        .register_inbox_test_head("head", "opencode", "session-a")
        .unwrap();
    store
        .review_create(&CreateReviewInput {
            review_id: Some("attachment-review".into()),
            agent_id: "head".into(),
            opened_by: ReviewParty::user(),
            subject_kind: "artifact".into(),
            subject: json!({"kind":"artifact", "artifact":artifact, "ask":ask,
                "askRevision":1, "sha256":"a".repeat(64)}),
            file_computer: None,
            file_path: None,
            attachment_source: Some(json!({"ask":ask, "revision":1, "title":"same-title.md"})),
            version: "a".repeat(64),
            snapshot: Some(ReviewSnapshot::Stored {
                artifact_id: artifact.into(),
                sha256: "a".repeat(64),
                size_bytes: 10,
            }),
            notes: vec![],
            send: None,
            ask_request_id: None,
            notify_agent: false,
            now: 1000,
        })
        .unwrap()
        .unwrap();
    store.review_get("attachment-review").unwrap().unwrap()
}

#[test]
fn attachment_review_round_follows_replacements_without_replacing_the_ask() {
    let store = fresh_store("attachment-review-lineage");
    let first = file(&store, 'a', Some("design.md"));
    let second = file(&store, 'b', Some("design.md"));
    let third = file(&store, 'c', Some("design.md"));
    let evidence = file(&store, 'd', Some("evidence.md"));
    record(&store, "ask", &[evidence.clone(), first.clone()]);
    let review = attachment_review(&store, "ask", &first);
    assert!(review.ask_request_id.is_none());
    assert_eq!(review.attachment_ask_id(), Some("ask"));
    assert_eq!(
        store.review_current_ask_artifact(&review).unwrap(),
        Some(first)
    );
    update(&store, "ask", &[evidence.clone(), second.clone()], 2000);
    update(&store, "ask", &[evidence.clone(), third.clone()], 3000);
    assert_eq!(
        store.review_current_ask_artifact(&review).unwrap(),
        Some(third.clone())
    );
    let before = projection(&store, "ask");
    let input = RoundInput {
        review_id: review.review_id.clone(),
        version: "c".repeat(64),
        sender: ReviewParty::agent("head"),
        subject: json!({"kind":"artifact", "artifact":third, "ask":"ask",
            "askRevision":3, "sha256":"c".repeat(64)}),
        snapshot: Some(ReviewSnapshot::Stored {
            artifact_id: third.clone(),
            sha256: "c".repeat(64),
            size_bytes: 10,
        }),
        notes: vec![],
        send: None,
        notify_agent: false,
        now: 4000,
    };
    assert!(store
        .review_round_with_ask_artifact(&input, "other-ask", &third)
        .is_err());
    assert_eq!(
        store
            .review_round_with_ask_artifact(&input, "ask", &second)
            .unwrap(),
        Err(crate::reviews::ReviewRefusal::AttachmentChanged)
    );
    assert_eq!(
        store.review_get(&review.review_id).unwrap().unwrap(),
        review
    );
    store
        .review_round_with_ask_artifact(&input, "ask", &third)
        .unwrap()
        .unwrap();
    let saved = store.review_get(&review.review_id).unwrap().unwrap();
    assert_eq!(saved.rounds.len(), 2);
    assert_eq!(saved.subject["artifact"], third);
    assert_eq!(
        saved.rounds[1].snapshot_artifact_id.as_deref(),
        Some(third.as_str())
    );
    // The round shows only among the ask's reviews; the ask itself stays as it was.
    let without_reviews = |mut ask: Value| {
        ask.as_object_mut().unwrap().remove("reviews");
        ask
    };
    assert_eq!(
        without_reviews(projection(&store, "ask")),
        without_reviews(before)
    );
    assert_eq!(
        store.ask_artifact_pointers("ask").unwrap()[0].artifact_id,
        evidence
    );
}

#[test]
fn attachment_review_round_does_not_infer_lineage_from_a_title_or_digest() {
    let store = fresh_store("attachment-review-no-lineage");
    let first = file(&store, 'a', Some("design.md"));
    let unrelated = file(&store, 'a', Some("other.md"));
    record(&store, "ask", std::slice::from_ref(&first));
    let review = attachment_review(&store, "ask", &first);
    update(&store, "ask", &[unrelated], 2000);
    assert_eq!(store.review_current_ask_artifact(&review).unwrap(), None);
}

#[test]
fn unrevised_asks_do_not_gain_attachment_or_earlier_fields() {
    let store = fresh_store("lineage-unrevised");
    record(&store, "empty", &[]);
    assert!(projection(&store, "empty").get("attachments").is_none());
    record(&store, "file", &[file(&store, 'a', Some("design.md"))]);
    assert!(projection(&store, "file")["attachments"][0]
        .get("earlier")
        .is_none());
}

#[test]
fn current_file_carries_its_sha256_and_original_attachment_time() {
    let store = fresh_store("lineage-current-metadata");
    record(&store, "current", &[file(&store, 'a', Some("design.md"))]);
    let attachment = &projection(&store, "current")["attachments"][0];
    assert_eq!(attachment["sha256"], "a".repeat(64));
    assert_eq!(attachment["attachedAtMs"], 1000);
}

#[test]
fn retitle_only_replaces_current_title_without_an_earlier_version() {
    let store = fresh_store("lineage-retitle");
    let old = titled_file(&store, 'a', Some("design.md"), "Draft");
    let new = titled_file(&store, 'a', Some("design.md"), "Draft, revision 2");
    record(&store, "retitle", &[old]);
    update(&store, "retitle", std::slice::from_ref(&new), 2000);
    let attachment = &projection(&store, "retitle")["attachments"][0];
    assert_eq!(attachment["artifactId"], new);
    assert_eq!(attachment["title"], "Draft, revision 2");
    assert!(attachment.get("earlier").is_none(), "{attachment}");
    assert_eq!(attachment["attachedAtMs"], 1000);
}

#[test]
fn byte_change_then_retitle_adds_exactly_one_earlier_version() {
    let store = fresh_store("lineage-bytes-retitle");
    let old = file(&store, 'a', Some("design.md"));
    let changed = file(&store, 'b', Some("design.md"));
    let retitled = titled_file(&store, 'b', Some("design.md"), "Revised draft");
    record(&store, "bytes", std::slice::from_ref(&old));
    update(&store, "bytes", &[changed], 2000);
    update(&store, "bytes", std::slice::from_ref(&retitled), 3000);
    let attachment = &projection(&store, "bytes")["attachments"][0];
    assert_eq!(attachment["artifactId"], retitled);
    assert_eq!(attachment["attachedAtMs"], 2000);
    assert_eq!(
        attachment["earlier"],
        json!([
            {"artifactId": old, "sha256": "a".repeat(64), "byteCount": 10, "attachedAtMs": 1000}
        ])
    );
}

#[test]
fn read_folds_stored_adjacent_sha_pairs_but_not_a_return_to_older_bytes() {
    let store = fresh_store("lineage-stored-duplicates");
    let files = [
        titled_file(&store, 'a', Some("design.md"), "Original"),
        titled_file(&store, 'b', Some("design.md"), "Changed"),
        titled_file(&store, 'b', Some("design.md"), "Changed, retitled"),
        titled_file(&store, 'a', Some("design.md"), "Original bytes again"),
    ];
    record(&store, "stored", std::slice::from_ref(&files[3]));
    // Seed the raw legacy chain, independent of today's replacement writer.
    store
        .with_conn(|conn| {
            for i in 0..3 {
                conn.execute(
                    "INSERT INTO ask_artifact_replacement
                (request_id,replacing_artifact_id,replaced_artifact_id,revision,attached_at_ms)
                VALUES('stored',?1,?2,?3,?4)",
                    params![files[i + 1], files[i], i as i64 + 2, (i as i64 + 1) * 1000],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let attachment = &projection(&store, "stored")["attachments"][0];
    assert_eq!(
        attachment["earlier"],
        json!([
            {"artifactId": files[0], "sha256": "a".repeat(64), "byteCount": 10, "attachedAtMs": 1000},
            {"artifactId": files[2], "sha256": "b".repeat(64), "byteCount": 10, "attachedAtMs": 2000}
        ])
    );
}

#[test]
fn review_round_lineage_chains_ask_files_oldest_first_not_snapshot_artifacts() {
    let store = fresh_store("lineage-review-rounds");
    let files = review_rounds(&store, "rounds");
    let row = projection(&store, "rounds");
    assert_eq!(row["attachments"][0]["artifactId"], files[2]);
    assert_eq!(
        row["attachments"][0]["earlier"],
        json!([
            {"artifactId":files[0],"sha256":"a".repeat(64),"byteCount":10,"attachedAtMs":1000},
            {"artifactId":files[1],"sha256":"b".repeat(64),"byteCount":10,"attachedAtMs":2000},
        ])
    );
    assert!(store.ask_has_artifact("rounds", &files[0]).unwrap());
}

#[test]
fn update_lineage_matches_source_path_and_leaves_other_attachments_alone() {
    let store = fresh_store("lineage-path-swap");
    let old = file(&store, 'a', Some("design.md"));
    let next = file(&store, 'b', Some("design.md"));
    let last = file(&store, 'c', Some("design.md"));
    let other = file(&store, 'd', Some("other.md"));
    record(&store, "paths", &[old.clone(), other.clone()]);
    update(&store, "paths", &[other.clone(), next.clone()], 2000);
    update(&store, "paths", &[last.clone(), other], 3000);
    let row = projection(&store, "paths");
    assert_eq!(row["attachments"][0]["artifactId"], last);
    assert_eq!(
        row["attachments"][0]["earlier"],
        json!([
            {"artifactId":old,"sha256":"a".repeat(64),"byteCount":10,"attachedAtMs":1000},
            {"artifactId":next,"sha256":"b".repeat(64),"byteCount":10,"attachedAtMs":2000},
        ])
    );
    assert!(row["attachments"][1].get("earlier").is_none());
}

#[test]
fn update_lineage_never_guesses_from_titles_position_or_missing_source_paths() {
    let store = fresh_store("lineage-no-guess");
    let old = file(&store, 'a', None);
    let next = file(&store, 'b', None);
    record(&store, "no-path", &[old]);
    update(&store, "no-path", &[next], 2000);
    assert!(projection(&store, "no-path")["attachments"][0]
        .get("earlier")
        .is_none());
    let old = file(&store, 'c', Some("old.md"));
    let next = file(&store, 'd', Some("new.md"));
    record(&store, "different-path", &[old]);
    update(&store, "different-path", &[next], 2000);
    assert!(projection(&store, "different-path")["attachments"][0]
        .get("earlier")
        .is_none());
}

#[test]
fn update_lineage_does_not_link_removal_readdition_or_coattached_same_path_files() {
    let store = fresh_store("lineage-not-a-swap");
    let a = file(&store, 'a', Some("design.md"));
    let b = file(&store, 'b', Some("design.md"));
    let c = file(&store, 'c', Some("design.md"));
    record(&store, "gaps", std::slice::from_ref(&a));
    update(&store, "gaps", &[], 2000);
    update(&store, "gaps", std::slice::from_ref(&b), 3000);
    assert!(projection(&store, "gaps")["attachments"][0]
        .get("earlier")
        .is_none());
    update(&store, "gaps", std::slice::from_ref(&a), 4000);
    assert!(projection(&store, "gaps")["attachments"][0]
        .get("earlier")
        .is_none());
    record(&store, "coattached", &[a.clone(), b.clone()]);
    update(&store, "coattached", &[a, c], 2000);
    let row = projection(&store, "coattached");
    for attachment in row["attachments"].as_array().unwrap() {
        assert!(attachment.get("earlier").is_none());
    }
}

#[test]
fn legacy_attachment_keeps_exact_edge_but_omits_unknown_attachment_time() {
    let store = fresh_store("lineage-legacy-time");
    let a = file(&store, 'a', Some("design.md"));
    let b = file(&store, 'b', Some("design.md"));
    record(&store, "legacy", std::slice::from_ref(&a));
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE ask_artifact SET added_revision=NULL WHERE request_id='legacy'",
                [],
            )
        })
        .unwrap();
    update(&store, "legacy", &[b], 2000);
    assert_eq!(
        projection(&store, "legacy")["attachments"][0]["earlier"],
        json!([
            {"artifactId":a,"sha256":"a".repeat(64),"byteCount":10}
        ])
    );
}

#[test]
fn folded_legacy_attachment_does_not_substitute_its_retitle_time() {
    let store = fresh_store("lineage-legacy-retitle-time");
    let old = titled_file(&store, 'a', Some("design.md"), "Draft");
    let new = titled_file(&store, 'a', Some("design.md"), "Retitled draft");
    record(&store, "legacy-retitle", &[old]);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE ask_artifact SET added_revision=NULL WHERE request_id='legacy-retitle'",
                [],
            )
        })
        .unwrap();
    update(&store, "legacy-retitle", &[new], 2000);
    let attachment = &projection(&store, "legacy-retitle")["attachments"][0];
    assert!(attachment.get("earlier").is_none());
    assert!(attachment.get("attachedAtMs").is_none());
}

#[test]
fn legacy_blob_omits_unknown_sha256_until_an_artifact_reader_caches_it() {
    let store = fresh_store("lineage-legacy-sha256");
    let a = file(&store, 'a', Some("design.md"));
    let b = file(&store, 'b', Some("design.md"));
    record(&store, "legacy-hash", std::slice::from_ref(&a));
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE artifact_blob SET sha256=NULL WHERE digest=?1",
                ["a".repeat(64)],
            )
        })
        .unwrap();
    update(&store, "legacy-hash", &[b], 2000);
    assert!(
        projection(&store, "legacy-hash")["attachments"][0]["earlier"][0]
            .get("sha256")
            .is_none()
    );
    store
        .cache_artifact_blob_sha256(&"a".repeat(64), &"f".repeat(64))
        .unwrap();
    assert_eq!(
        projection(&store, "legacy-hash")["attachments"][0]["earlier"][0]["sha256"],
        "f".repeat(64)
    );
    assert!(store
        .cache_artifact_blob_sha256(&"a".repeat(64), &"a".repeat(64))
        .is_err());
}

#[test]
fn reply_with_many_asks_and_attachments_executes_one_indexed_lineage_query() {
    let store = fresh_store("lineage-one-query");
    let old = file(&store, 'a', Some("design.md"));
    let new = file(&store, 'b', Some("design.md"));
    let other = file(&store, 'c', Some("other.md"));
    let mut asks = Vec::new();
    for n in 0..8 {
        let id = format!("ask-{n}");
        record(&store, &id, &[old.clone(), other.clone()]);
        update(&store, &id, &[new.clone(), other.clone()], 2000);
        asks.push(store.get(&id).unwrap().unwrap());
    }
    LINEAGE_QUERIES.with(|count| count.set(0));
    let rows = store.ask_wire_projections(&asks).unwrap();
    assert_eq!(LINEAGE_QUERIES.with(|count| count.get()), 1);
    assert_eq!(rows.len(), 8);
    assert!(rows
        .iter()
        .all(|row| row["attachments"][0]["earlier"].as_array().unwrap().len() == 1));
    store.with_read(|c| {
        let plan = c.prepare(&format!("EXPLAIN QUERY PLAN {LINEAGE_SQL}"))?
            .query_map(["[\"ask-0\",\"ask-1\"]"], |row| row.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?.join("\n");
        assert!(plan.contains("SEARCH e USING INDEX sqlite_autoindex_ask_artifact_replacement_1 (request_id=?)"), "{plan}");
        assert!(!plan.contains("SCAN e"), "{plan}");
        Ok(())
    }).unwrap();
}
