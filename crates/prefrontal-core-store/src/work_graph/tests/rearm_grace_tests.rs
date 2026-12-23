use super::*;

#[test]
fn partial_closed_campaign_rearm_restarts_grace_and_can_close_again() {
    let (dir, store) = fresh_store();
    let campaign = "ct_partial_rearm_grace";
    let graph = closed_partial_spec_fixture(&store, campaign);
    let slice = format!("wi:{campaign}:4:s2");
    let rearmed = store
        .rearm_slice(&RearmSliceInput {
            item_id: slice.clone(),
            idempotency_key: "grace-rearm".into(),
            caller_session_id: Some("parent".into()),
        })
        .unwrap();
    assert_eq!(
        store.get_item(&graph.epic_id).unwrap().unwrap().updated_at,
        rearmed.rearm_at
    );
    assert_eq!(
        store
            .settle_closable_spec_graph(campaign, 4, rearmed.rearm_at)
            .unwrap(),
        None
    );
    store.cancel_campaign_item(&slice).unwrap();
    let latest: i64 = store
        .with_conn(|c| {
            c.query_row(
                "SELECT MAX(updated_at) FROM work_items WHERE campaign_id=?1",
                [campaign],
                |row| row.get(0),
            )
        })
        .unwrap();
    let cutoff = latest + SPEC_PARTIAL_CLOSE_GRACE_MS;
    assert!(
        matches!(store.settle_closable_spec_graph(campaign, 4, cutoff - 1).unwrap(),
        Some(SettledSpecGraph::GraceHeld { closes_at, .. }) if closes_at == cutoff)
    );
    assert_eq!(consult_phase(&store, campaign), "dispatch");
    assert!(matches!(
        store
            .settle_closable_spec_graph(campaign, 4, cutoff)
            .unwrap(),
        Some(SettledSpecGraph::ClosedPartial { .. })
    ));
    let notices: i64 = store.with_conn(|c| c.query_row(
        "SELECT COUNT(*) FROM inbox_item WHERE family='spec_caller_notice' AND json_extract(source_json,'$.key') LIKE 'notify-spec-closed-partial-' || ?1 || '%'", [campaign], |row| row.get(0)
    )).unwrap();
    assert_eq!(notices, 2);
    let _ = std::fs::remove_dir_all(dir);
}
