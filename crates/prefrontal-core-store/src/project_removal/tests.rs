use super::*;

#[test]
fn migration_keeps_reviews_and_erases_their_items_at_expiry() {
    let scratch = prefrontal_test_support::ScratchDir::new("project-removal-migration");
    let descriptor = crate::dev_descriptor(
        "prefrontal",
        scratch.path().join("core.db").display().to_string(),
    );
    let saved = r#"{"groups":[{"items":[{"revision":{"last_ordinal":17}}]}]}"#;
    let created = 100;
    let expires = created + REVIEW_LIFETIME_MS;
    {
        let store = AlfonsoCoreStore::open(&descriptor).unwrap();
        store
            .keep_project_removal_review("digest", "project", created, created, saved)
            .unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO project_removal_outcomes VALUES ('removal', 0, '{}')",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
    }
    let store = AlfonsoCoreStore::open(&descriptor).unwrap();
    assert_eq!(
        store
            .kept_project_removal_review("digest", "project", expires - 1)
            .unwrap()
            .as_deref(),
        Some(saved)
    );
    assert_eq!(
        store
            .kept_project_removal_review("digest", "other", expires - 1)
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .kept_project_removal_review("digest", "project", expires)
            .unwrap(),
        None
    );
    store.expire_project_removal_reviews(expires).unwrap();
    store.with_read(|conn| {
        assert_eq!(conn.query_row("SELECT count(*) FROM project_removal_reviews", [], |row| row.get::<_, i64>(0))?, 0);
        assert_eq!(conn.query_row("SELECT review_digest,project_id,expired_at_ms FROM project_removal_expired_reviews", [], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?))
        })?, ("digest".into(), "project".into(), expires));
        assert_eq!(conn.query_row("SELECT removal_id FROM project_removal_outcomes", [], |row| row.get::<_, String>(0))?, "removal");
        Ok(())
    }).unwrap();
    store
        .expire_project_removal_reviews(expires + REVIEW_LIFETIME_MS)
        .unwrap();
    assert_eq!(
        store
            .with_read(|conn| conn.query_row(
                "SELECT count(*) FROM project_removal_expired_reviews",
                [],
                |row| row.get::<_, i64>(0)
            ))
            .unwrap(),
        0
    );
}

#[test]
fn removal_records_are_written_once_and_expired_digests_keep_a_marker() {
    let scratch = prefrontal_test_support::ScratchDir::new("project-removal-records");
    let store = AlfonsoCoreStore::open(&crate::dev_descriptor(
        "prefrontal",
        scratch.path().join("core.db").display().to_string(),
    ))
    .unwrap();
    store
        .keep_project_removal_review("digest", "project", 100, 100, "{}")
        .unwrap();
    assert_eq!(
        store.project_removal_review_state("digest", 101).unwrap(),
        ReviewState::Kept {
            project_id: "project".into(),
            review_json: "{}".into()
        }
    );
    assert_eq!(
        store.project_removal_review_state("other", 101).unwrap(),
        ReviewState::Unknown
    );
    // Reading a receipt after the expiry needs no expiry pass first.
    let expires = 100 + REVIEW_LIFETIME_MS;
    assert_eq!(
        store
            .project_removal_review_state("digest", expires)
            .unwrap(),
        ReviewState::Expired {
            project_id: "project".into()
        }
    );
    assert_eq!(
        store
            .project_removal_review_state("digest", expires + REVIEW_LIFETIME_MS)
            .unwrap(),
        ReviewState::Unknown
    );

    assert!(store
        .record_project_removal("removal", "first", true)
        .unwrap());
    assert!(!store
        .record_project_removal("removal", "second", false)
        .unwrap());
    assert_eq!(
        store.project_removal_outcome("removal").unwrap().as_deref(),
        Some("first")
    );
    assert_eq!(
        store.pending_project_removals().unwrap(),
        vec![("removal".to_owned(), "first".to_owned())]
    );
    store
        .update_project_removal("removal", "done", false)
        .unwrap();
    assert!(store.pending_project_removals().unwrap().is_empty());
    assert_eq!(
        store.project_removal_outcome("removal").unwrap().as_deref(),
        Some("done")
    );
}
