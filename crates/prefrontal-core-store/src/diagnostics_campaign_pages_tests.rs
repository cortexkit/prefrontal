use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use prefrontal_core::write_ledger::with_store_label;

#[test]
fn settled_work_campaign_document_does_not_increase_page_reads() {
    let ledger = crate::write_ledger::IsolatedRegistry::install();
    let dir = ScratchDir::new("diagnostics-campaign-pages");
    let store = open_migrated_for_tests(&dev_descriptor(
        "campaign-pages",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        for campaign in ["big", "small"] {
            tx.execute(
                "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,
                   prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,
                   caller_origin_dir,caller_project_id,caller_project_id_provisional)
                 VALUES(?1,'spec','primary','head','/repository','{}','{}','classify',0,-1,1,1,
                   '/repository','project_fixture',0)", [campaign],
            )?;
            tx.execute(
                "INSERT INTO campaign(campaign_id,phase,created_at,updated_at,integration_ref)
                 VALUES (?1,'done',1,1,?1)", [campaign],
            )?;
        }
        for i in 0..24 {
            let id = format!("wi_{i:02}");
            let campaign = if i % 2 == 0 { "big" } else { "small" };
            tx.execute(
                "INSERT INTO work_items(id,type,title,status,created_at,updated_at,campaign_id)
                 VALUES (?1,'task',?1,'done',?2,?2,?3)",
                rusqlite::params![id, 100 + i, campaign],
            )?;
            tx.execute(
                "INSERT INTO work_settlement_saga(operation_id,idempotency_key,item_id,
                   expected_state_version,state_version,phase,outcome,resolved_merged_ref,
                   provenance_ref,affected_items_json,created_at,updated_at,execution_worktree_json,integrated)
                 VALUES (?1,?1,?1,1,1,'store_completed','settled','before','delivery','[]',?2,?2,
                   '{\"repoRoot\":\"/repository\"}',1)",
                rusqlite::params![id, 100 + i],
            )?;
            if i < 8 && i % 2 == 0 {
                tx.execute(
                    "INSERT INTO work_stamp_correction(item_id,old_ref,new_ref,reason,restamped_at)
                     VALUES (?1,'before','after','merged',300)", [&id],
                )?;
            }
        }
        tx.commit()
    }).unwrap();

    let fallback = store.diagnostics_settled_work(0, 500, 201, None).unwrap();
    assert_eq!(fallback.len(), 24);
    for row in &fallback {
        assert!(matches!(row.campaign_id.as_deref(), Some("big" | "small")));
        assert_eq!(Some(row.holding_ref.as_str()), row.campaign_id.as_deref());
        assert_eq!(row.campaign_closed_at, Some(1));
    }
    store.prepare_deferred_migration_indexes().unwrap();
    let read = |label| {
        let rows =
            with_store_label(label, || store.diagnostics_settled_work(0, 500, 201, None)).unwrap();
        let values = rows
            .into_iter()
            .map(|row| {
                (
                    row.work_item_id,
                    row.merged_ref,
                    row.holding_ref,
                    row.campaign_id,
                    row.campaign_closed_at,
                )
            })
            .collect::<Vec<_>>();
        let pages = ledger
            .registry
            .pending()
            .into_iter()
            .find(|row| row.domain == format!("store:{label}"))
            .unwrap()
            .read_bytes
            / 4096;
        (values, pages)
    };
    let expected = fallback
        .into_iter()
        .map(|row| {
            (
                row.work_item_id,
                row.merged_ref,
                row.holding_ref,
                row.campaign_id,
                row.campaign_closed_at,
            )
        })
        .collect::<Vec<_>>();
    let (small, small_pages) = read("campaign-pages:small");
    assert_eq!(small, expected);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE campaign SET spec_document_json=?1 WHERE campaign_id='big'",
                [format!("\"{}\"", "x".repeat(8 * 1024 * 1024))],
            )?;
            Ok(())
        })
        .unwrap();
    let (large, large_pages) = read("campaign-pages:large");
    assert_eq!(large, expected);
    assert!(
        large_pages <= small_pages + 128,
        "an 8 MiB campaign document grew page misses from {small_pages} to {large_pages}"
    );
}
