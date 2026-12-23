use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use prefrontal_core::store::role_good_revision::{RoleGoodRevisionRecord, RoleGoodRevisionStore};

const FIRST: &str =
    "(base, global, none, project:/data/cortexkit/alfonso/worktrees/repo/head/bg_first)";
const SECOND: &str =
    "(base, global, none, project:/data/cortexkit/alfonso/worktrees/repo/head/bg_second)";
const ORPHAN: &str =
    "(base, global, none, project:/data/cortexkit/alfonso/worktrees/repo/head/bg_00_orphan)";
const PROJECT: &str =
    "(base, global, workspace:/data/cortexkit/alfonso/worktrees/label, project:/repo/bg_service)";

fn publish(store: &AlfonsoCoreStore, role: &str, scope: &str, hash: &str, served_at: i64) {
    store
        .persist_role_good_revision(&RoleGoodRevisionRecord {
            role_id: role.into(),
            resolution_scope: scope.into(),
            source_revision_hash: hash.into(),
            tier_hashes: Vec::new(),
            contract_hash: "contract".into(),
            rendered_digest: "rendered".into(),
            composed_source_snapshot: format!("source-{hash}"),
            served_at,
        })
        .unwrap();
}

#[test]
fn checkout_history_retention_is_bounded_and_preserves_the_any_scope_fallback() {
    let scratch = ScratchDir::new("checkout-role-history-retention");
    let store = open_migrated_for_tests(&dev_descriptor(
        "checkout-role-history-retention",
        scratch.path().join("core.db").to_string_lossy(),
    ))
    .unwrap();

    publish(&store, "mason", PROJECT, "project", 100);
    store.with_conn(|conn| {
        conn.execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<259)
             INSERT INTO role_good_revision(role_id, resolution_scope, source_revision_hash,
                 tier_hashes_json, contract_hash, rendered_digest, composed_source_digest, served_at)
             SELECT role_id, resolution_scope, 'retained-'||i, tier_hashes_json, contract_hash,
                 rendered_digest, composed_source_digest, 1 FROM role_good_revision, n
             WHERE source_revision_hash='project'",
            [],
        )
    }).unwrap();
    publish(&store, "mason", FIRST, "tie-earlier", 200);
    publish(&store, "mason", SECOND, "tie-later", 200);
    publish(&store, "mason", FIRST, "served-before-the-tie", 10);
    publish(&store, "retired", FIRST, "legacy", 90);
    publish(&store, "mason", ORPHAN, "gone", 1);
    store
        .with_conn(|conn| {
            // A pre-content-addressing row can still exist during source backfill.
            conn.execute_batch(
                "INSERT INTO role_good_revision_legacy
                 SELECT * FROM role_good_revision_resolved WHERE role_id = 'retired';
                 DELETE FROM role_good_revision WHERE role_id = 'retired';
                 DELETE FROM role_good_revision WHERE source_revision_hash = 'gone';",
            )
        })
        .unwrap();

    // Index construction is deferred until the store is serving.
    assert_eq!(store.prune_checkout_role_good_revisions(1).unwrap(), 0);
    store.prepare_deferred_migration_indexes().unwrap();
    store
        .with_read(|conn| {
            let mut stmt = conn.prepare(REVISION_PAGE)?;
            let order: i64 = stmt.query_row([0, 1], |row| row.get(0))?;
            assert_eq!(order, 261);
            assert!(stmt.get_status(rusqlite::StatementStatus::VmStep) < 200);
            Ok(())
        })
        .unwrap();

    // The first pointer page repairs an orphan before visiting any revision.
    assert_eq!(store.prune_checkout_role_good_revisions(1).unwrap(), 1);
    assert_eq!(
        store
            .list_role_good_revisions("mason", FIRST)
            .unwrap()
            .len(),
        2
    );
    // The next page retires the first revision without clearing the pointer to
    // a different publication in the same scope.
    assert_eq!(store.prune_checkout_role_good_revisions(1).unwrap(), 1);
    assert_eq!(
        store
            .get_newest_role_good("mason", FIRST)
            .unwrap()
            .unwrap()
            .source_revision_hash,
        "served-before-the-tie"
    );
    assert_eq!(
        store
            .list_role_good_revisions("mason", FIRST)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .list_role_good_revisions("mason", SECOND)
            .unwrap()
            .len(),
        1
    );

    let mut reclaimed = 2;
    for _ in 0..15 {
        let changed = store.prune_checkout_role_good_revisions(1).unwrap();
        assert!(changed <= 2, "one revision and its exact pointer at most");
        reclaimed += changed;
    }
    // Four revisions and four pointers, including the orphan pointer.
    assert_eq!(reclaimed, 8);
    for (role, scope) in [
        ("mason", FIRST),
        ("mason", SECOND),
        ("mason", ORPHAN),
        ("retired", FIRST),
    ] {
        assert!(store
            .list_role_good_revisions(role, scope)
            .unwrap()
            .is_empty());
    }
    let pointers: i64 = store
        .with_read(|conn| {
            conn.query_row("SELECT count(*) FROM role_newest_good", [], |row| {
                row.get(0)
            })
        })
        .unwrap();
    assert_eq!(pointers, 1);
    let live = store
        .get_newest_role_good("mason", PROJECT)
        .unwrap()
        .unwrap();
    assert_eq!(live.source_revision_hash, "project");
    assert_eq!(
        store
            .list_role_good_revisions("mason", PROJECT)
            .unwrap()
            .len(),
        260
    );
    for (role, hash) in [("mason", "tie-later"), ("retired", "legacy")] {
        let retained = store.newest_role_good_any_scope(role).unwrap().unwrap();
        assert_eq!(retained.resolution_scope, ARCHIVED_SCOPE);
        assert_eq!(retained.source_revision_hash, hash);
        assert_eq!(retained.composed_source_snapshot, format!("source-{hash}"));
        assert_eq!(
            store
                .list_role_good_revisions(role, ARCHIVED_SCOPE)
                .unwrap(),
            vec![retained]
        );
    }

    // A second sweep and restarting the cursor have nothing else to reclaim.
    for _ in 0..10 {
        assert_eq!(store.prune_checkout_role_good_revisions(1).unwrap(), 0);
    }
}
