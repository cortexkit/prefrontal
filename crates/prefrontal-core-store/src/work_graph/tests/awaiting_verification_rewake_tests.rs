use super::*;

/// Every dispatch drive of a spec campaign waiting for its
/// verification stamps calls `recover_spec_graph_wake_with_saved_work`, which
/// posts the awaiting-verification wake again under the same key and relies
/// on the inbox acceptance receipt to make the repeat a no-op. Receipt
/// retention deletes that receipt seven days after the wake lands, while
/// finished-item retention keeps the item itself (it is still current). The
/// next drive then posts the unchanged wake as a second item, and so on every
/// week the stamps stay missing. Expected: an unchanged projection is
/// surfaced once.
#[test]
fn an_unchanged_awaiting_verification_wake_is_posted_again_after_its_receipt_is_pruned() {
    const DAY: i64 = 24 * 60 * 60 * 1000;
    let (dir, store) = fresh_store();
    let campaign_id = "ct_graph_awaiting_rewake";
    prepare_spec_mint(&store, campaign_id);
    store
        .mint_spec_graph(
            &MintGraphInput {
                campaign_id: campaign_id.to_string(),
                revision: 4,
                rigor: RigorLevel::R2,
                epic_title: "Awaiting graph".to_string(),
                spec_document_ref: "draft.md".to_string(),
                slices: vec![MintSliceInput {
                    title: "first".to_string(),
                    acceptance_criteria: vec!["first".to_string()],
                    dependencies: vec![],
                    file_fence: vec![],
                    description: None,
                }],
            },
            CampaignFence {
                phase: CampaignPhase::Mint,
                round: -1,
                phase_epoch: 7,
                lease_generation: 3,
            },
            now_ms(),
        )
        .unwrap();
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE work_items SET status='done',merged_ref=?1 WHERE campaign_id=?2 AND campaign_role='s1'",
                params!["c".repeat(40), campaign_id],
            )
        })
        .unwrap();
    let wakes = |store: &AlfonsoCoreStore| -> i64 {
        store
            .with_conn(|connection| {
                connection.query_row(
                    "SELECT COUNT(*) FROM inbox_item WHERE family='spec_caller_notice'
                      AND json_extract(source_json,'$.key') LIKE ?1 || '%'",
                    params![format!(
                        "notify-spec-awaiting-verification-v1-{campaign_id}-r4"
                    )],
                    |row| row.get(0),
                )
            })
            .unwrap()
    };
    store
        .recover_spec_graph_wake(campaign_id, 4, now_ms())
        .unwrap();
    assert_eq!(wakes(&store), 1);
    // The wake reached the owner eight days ago.
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE inbox_item SET state='landed',landing_kind='body',terminal_at_ms=?1
                 WHERE family='spec_caller_notice'",
                params![now_ms() - 8 * DAY],
            )
        })
        .unwrap();
    // A drive before the receipt is pruned is a no-op.
    store
        .recover_spec_graph_wake(campaign_id, 4, now_ms())
        .unwrap();
    assert_eq!(wakes(&store), 1);
    assert!(store.prune_inbox_receipts(now_ms()).unwrap() >= 1);
    // The next drive, with the leaf still unstamped and nothing changed.
    store
        .recover_spec_graph_wake(campaign_id, 4, now_ms())
        .unwrap();
    assert_eq!(
        wakes(&store),
        1,
        "an unchanged awaiting-verification wake was posted to the owner again"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
