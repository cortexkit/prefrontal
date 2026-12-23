use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir};
use prefrontal_core::campaign::{CampaignRolePinRecord, CampaignStore};
use prefrontal_core::store::role_good_revision::{RoleGoodRevisionRecord, RoleGoodRevisionStore};

fn record(hash: &str, source: &str) -> RoleGoodRevisionRecord {
    RoleGoodRevisionRecord {
        role_id: "mason".into(),
        resolution_scope: "scope".into(),
        source_revision_hash: hash.into(),
        tier_hashes: vec![("base".into(), "tier".into())],
        contract_hash: "contract".into(),
        rendered_digest: "rendered".into(),
        composed_source_snapshot: source.into(),
        served_at: 42,
    }
}

fn store(scratch: &ScratchDir) -> AlfonsoCoreStore {
    open_migrated_for_tests(&dev_descriptor(
        "source-content",
        scratch.path().join("core.db").to_string_lossy(),
    ))
    .unwrap()
}

#[test]
fn unchanged_role_publication_preserves_history_rowid_sequence_and_pointer() {
    let scratch = ScratchDir::new("unchanged-role-publication");
    let store = store(&scratch);
    let mut revision = record("first", "source");
    store.persist_role_good_revision(&revision).unwrap();
    let mut other_scope = revision.clone();
    other_scope.resolution_scope = "other".into();
    other_scope.served_at += 1;
    store.persist_role_good_revision(&other_scope).unwrap();
    let state = || {
        store.with_conn(|conn| {
            conn.query_row(
                "SELECT g.rowid, g.served_at, n.updated_at, s.seq
                 FROM role_good_revision g JOIN role_newest_good n USING (role_id, resolution_scope)
                 JOIN sqlite_sequence s ON s.name='role_good_revision'
                 WHERE g.role_id='mason' AND g.resolution_scope='scope' AND g.source_revision_hash='first'",
                [],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?, r.get::<_, i64>(3)?)),
            )
        }).unwrap()
    };
    let (rowid, served_at, updated_at, sequence) = state();
    revision.served_at += 60 * 60 * 1_000 - 1;
    store.persist_role_good_revision(&revision).unwrap();
    assert_eq!(state(), (rowid, served_at, updated_at, sequence));
    assert_eq!(
        store.newest_role_good_any_scope("mason").unwrap(),
        Some(other_scope)
    );

    revision.served_at += 1;
    store.persist_role_good_revision(&revision).unwrap();
    assert_eq!(state(), (rowid, revision.served_at, updated_at, sequence));
    assert_eq!(
        store.newest_role_good_any_scope("mason").unwrap(),
        Some(revision.clone())
    );

    revision.rendered_digest = "updated-render".into();
    revision.served_at += 1;
    store.persist_role_good_revision(&revision).unwrap();
    assert_eq!(
        store.get_newest_role_good("mason", "scope").unwrap(),
        Some(revision.clone())
    );
    let (edited_rowid, _, edited_pointer_at, _) = state();
    assert!(edited_rowid > rowid);
    assert_eq!(edited_pointer_at, revision.served_at);

    let mut replacement = record("second", "different source");
    replacement.served_at = revision.served_at + 1;
    store.persist_role_good_revision(&replacement).unwrap();
    assert_eq!(
        store.get_newest_role_good("mason", "scope").unwrap(),
        Some(replacement)
    );
    revision.served_at += 2;
    store.persist_role_good_revision(&revision).unwrap();
    assert_eq!(
        store.get_newest_role_good("mason", "scope").unwrap(),
        Some(revision)
    );
}

#[test]
fn revisions_share_exact_source_bytes_across_reopen_and_all_readers_refuse_missing_content() {
    let scratch = ScratchDir::new("source-content");
    let store = store(&scratch);
    let source = " \r\nUTF-8: é 🌍\0trailing\n";
    for hash in ["first", "second"] {
        store
            .persist_role_good_revision(&record(hash, source))
            .unwrap();
    }
    store
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT COUNT(*) FROM persona_source_content", [], |r| r
                    .get::<_, i64>(0))?,
                1
            );
            assert_eq!(
                conn.query_row(
                    "SELECT COUNT(DISTINCT composed_source_digest) FROM role_good_revision",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    drop(store);
    let store = self::store(&scratch);
    assert_eq!(
        store
            .get_role_good_revision("mason", "scope", "first")
            .unwrap()
            .unwrap()
            .composed_source_snapshot
            .as_bytes(),
        source.as_bytes()
    );
    assert_eq!(
        store
            .list_role_good_revisions("mason", "scope")
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        store
            .get_newest_role_good("mason", "scope")
            .unwrap()
            .unwrap()
            .source_revision_hash,
        "second"
    );
    store
        .with_conn(|conn| {
            assert!(conn
                .execute("DELETE FROM persona_source_content", [])
                .is_err());
            conn.pragma_update(None, "foreign_keys", false)?;
            conn.execute("DELETE FROM persona_source_content", [])?;
            conn.pragma_update(None, "foreign_keys", true)
        })
        .unwrap();
    for error in [
        store
            .get_role_good_revision("mason", "scope", "first")
            .unwrap_err(),
        store
            .list_role_good_revisions("mason", "scope")
            .unwrap_err(),
        store.get_newest_role_good("mason", "scope").unwrap_err(),
        store.newest_role_good_any_scope("mason").unwrap_err(),
    ] {
        assert!(error.contains("missing persona source digest"), "{error}");
    }
}

#[test]
fn role_pins_share_the_revision_content_and_refuse_missing_digest() {
    let scratch = ScratchDir::new("source-pin-content");
    let store = store(&scratch);
    let source = "abc";
    store
        .persist_role_good_revision(&record("first", source))
        .unwrap();
    let pin = CampaignRolePinRecord {
        campaign_id: "campaign".into(),
        role_id: "mason".into(),
        persona_kind: "role".into(),
        source_revision_hash: "first".into(),
        top_tier: "base".into(),
        context_hash: "context".into(),
        contract_hash: "contract".into(),
        rendered_digest: "rendered".into(),
        bytes_utf8: "rendered bytes".into(),
        pinned_at: 1,
        context_version: Some("v1".into()),
        context_json: Some("{}".into()),
        source_capture_json: Some(source.into()),
    };
    store.persist_campaign_role_pin(&pin).unwrap();
    assert_eq!(
        store
            .get_campaign_role_pin("campaign", "mason")
            .unwrap()
            .unwrap()
            .source_capture_json
            .as_deref(),
        Some(source)
    );
    store
        .with_conn(|conn| {
            let (hash, count): (String, i64) = conn.query_row(
                "SELECT digest, COUNT(*) FROM persona_source_content",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!(count, 1);
            assert_eq!(
                hash,
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
            );
            conn.pragma_update(None, "foreign_keys", false)?;
            conn.execute("DELETE FROM persona_source_content", [])?;
            conn.pragma_update(None, "foreign_keys", true)
        })
        .unwrap();
    assert!(store
        .get_campaign_role_pin("campaign", "mason")
        .unwrap_err()
        .to_string()
        .contains("missing persona source digest"));
    assert!(store.list_campaign_role_pins("campaign").is_err());
}

#[test]
fn writable_open_resumes_background_batches() {
    let scratch = ScratchDir::new("source-background");
    let store = store(&scratch);
    store.with_conn(|conn| {
        for order in 1..=100 {
            conn.execute("INSERT INTO role_good_revision_legacy VALUES (?1,'mason','scope',?1,'[]','contract','rendered','legacy bytes',42)", [order])?;
        }
        Ok(())
    }).unwrap();
    drop(store);
    let store = self::store(&scratch);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let remaining: i64 = store
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM role_good_revision_legacy", [], |r| {
                    r.get(0)
                })
            })
            .unwrap();
        if remaining == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "background backfill did not finish"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let records = store.list_role_good_revisions("mason", "scope").unwrap();
    assert_eq!(records.len(), 100);
    assert!(records
        .iter()
        .all(|r| r.composed_source_snapshot == "legacy bytes"));
}
