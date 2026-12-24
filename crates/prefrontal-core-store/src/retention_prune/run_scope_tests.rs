use rusqlite::params;

use crate::run_scope::{NewOwnedRunScope, OwnedRunScope, RunScopeLifecycle};
use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir};

const DAY_MS: i64 = 86_400_000;
const NOW: i64 = 10 * DAY_MS;
const CUTOFF: i64 = 3 * DAY_MS;
const CATALOG: &str = r#"[{"tool":"read","module":"fixture","op":"read","capabilities":[]}]"#;

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new("run-scope-catalog-retention");
    let store = open_migrated_for_tests(&dev_descriptor(
        "run-scope-catalog-retention",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

#[test]
fn only_old_settled_catalogs_are_aged_and_replay_stays_terminal() {
    let (_scratch, store) = fixture();
    let rows = [
        ("old-settled", "terminal", true, CUTOFF - 1),
        ("old-unsettled", "terminal", false, CUTOFF - 1),
        ("old-running", "running", true, CUTOFF - 1),
        ("at-cutoff", "terminal", true, CUTOFF),
        ("recent-settled", "terminal", true, CUTOFF + 1),
    ];
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for (id, lifecycle, settled, deadline) in rows {
                tx.execute(
                    "INSERT INTO codemode_run_scope(run_id,agent_id,invoking_ref,invoking_epoch,
                        scope_ref,scope_epoch,expires_at_ms,catalog_json,lifecycle,end_settled,outer_call_key)
                     VALUES(?1,'head','invoking',1,'run:'||?1,1,?2,?3,?4,?5,'outer')",
                    params![id, deadline, CATALOG, lifecycle, settled],
                )?;
            }
            tx.commit()
        })
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE codemode_run_scope SET program_hooks_json='{\"omitted_tools\":[]}'",
                [],
            )
        })
        .unwrap();
    let original = store.owned_run_scope("old-settled").unwrap().unwrap();
    assert!(original.program_hooks_json.is_some());

    assert_eq!(
        store.age_terminal_run_scope_catalogs(NOW, 7, 128).unwrap(),
        1
    );
    let tombstone = store.owned_run_scope("old-settled").unwrap().unwrap();
    assert_eq!(tombstone.catalog_json, "[]");
    let catalog: Vec<serde_json::Value> = serde_json::from_str(&tombstone.catalog_json).unwrap();
    assert!(catalog.is_empty());
    assert_eq!(
        tombstone,
        OwnedRunScope {
            catalog_json: "[]".into(),
            program_hooks_json: None,
            ..original
        }
    );
    for (id, _, _, _) in &rows[1..] {
        let kept = store.owned_run_scope(id).unwrap().unwrap();
        assert_eq!(kept.catalog_json, CATALOG);
        assert!(kept.program_hooks_json.is_some());
    }

    let revision = store.scope_input_revision().unwrap();
    let replay = store
        .insert_owned_run_scope(&NewOwnedRunScope {
            run_id: tombstone.run_id.clone(),
            outer_call_key: tombstone.outer_call_key.clone(),
            owner: tombstone.owner(),
            invoking_ref: tombstone.invoking_ref.clone(),
            invoking_epoch: tombstone.invoking_epoch,
            expires_at_ms: tombstone.expires_at_ms,
            catalog_json: CATALOG.into(),
        })
        .unwrap();
    assert!(!replay.inserted);
    assert_eq!(replay.row.lifecycle, RunScopeLifecycle::Terminal);
    assert!(replay.row.end_settled);
    assert_eq!(replay.row, tombstone);
    assert_eq!(store.scope_input_revision().unwrap(), revision);
}

#[test]
fn catalog_retention_caps_the_batch_and_skips_cleared_rows() {
    let (_scratch, store) = fixture();
    let catalog = format!("[{}]", [CATALOG.trim_matches(['[', ']']); 37].join(","));
    store
        .with_conn(|conn| {
            conn.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1025)
             INSERT INTO codemode_run_scope(run_id,agent_id,invoking_ref,invoking_epoch,
                scope_ref,scope_epoch,expires_at_ms,catalog_json,lifecycle,end_settled)
             SELECT 'id-'||i,'head','invoking',1,'run:'||i,1,i,?1,'terminal',1 FROM n",
                [&catalog],
            )
        })
        .unwrap();
    let revision = store.scope_input_revision().unwrap();
    #[cfg(feature = "test-support")]
    let writer_calls = {
        store.take_max_writer_hold_for_rehearsal();
        store.writer_access_call_count()
    };

    assert_eq!(
        store.age_terminal_run_scope_catalogs(NOW, 7, 1024).unwrap(),
        1024
    );
    #[cfg(feature = "test-support")]
    {
        assert_eq!(store.writer_access_call_count() - writer_calls, 1);
        let hold = store.take_max_writer_hold_for_rehearsal();
        eprintln!(
            "1024 rows, {} catalog bytes/row, writer hold {} us",
            catalog.len(),
            hold.as_micros()
        );
    }
    assert_eq!(store.scope_input_revision().unwrap(), revision + 1024);
    assert_eq!(
        store
            .owned_run_scope("id-1024")
            .unwrap()
            .unwrap()
            .catalog_json,
        "[]"
    );
    assert_eq!(
        store
            .owned_run_scope("id-1025")
            .unwrap()
            .unwrap()
            .catalog_json,
        catalog
    );
    assert_eq!(
        store.age_terminal_run_scope_catalogs(NOW, 7, 1024).unwrap(),
        1
    );
    #[cfg(feature = "test-support")]
    let writer_calls = store.writer_access_call_count();
    assert_eq!(
        store.age_terminal_run_scope_catalogs(NOW, 7, 1024).unwrap(),
        0
    );
    #[cfg(feature = "test-support")]
    assert_eq!(store.writer_access_call_count(), writer_calls);
    assert_eq!(store.scope_input_revision().unwrap(), revision + 1025);
}
