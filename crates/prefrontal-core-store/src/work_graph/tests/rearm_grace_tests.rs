use super::*;
use prefrontal_core::consult::ConsultStore;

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

/// Housekeeping seals the usage of a partial close. The seal must not stop the
/// owner from cancelling the campaign after a re-arm, whether or not the raw
/// model calls behind it are still stored.
#[test]
fn a_rearmed_partial_campaign_can_be_cancelled_after_its_usage_was_sealed() {
    const DAY: i64 = 24 * 60 * 60 * 1000;
    for pruned_before_rearm in [false, true] {
        let (dir, store) = fresh_store();
        let campaign = "ct_partial_sealed";
        let graph = closed_partial_spec_fixture(&store, campaign);
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
                         phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at,model_key,usage_json)
                     VALUES ('call',?1,'spec','merge',0,'spec-aggregator',1,0,'d','call','call','replied',1,1,
                         'mock/model','{\"input_tokens\":70,\"output_tokens\":30}')",
                    [campaign],
                )
            })
            .unwrap();
        let first_close = store.get_consult(campaign).unwrap().unwrap().updated_at;
        assert_eq!(store.backfill_terminal_consult_usage(10).unwrap(), 1);
        let sealed = store.get_consult_usage_summary(campaign).unwrap().unwrap();
        assert_eq!(sealed.attempt_count, 1);
        if pruned_before_rearm {
            assert_eq!(
                store
                    .prune_raw_consult_attempts(first_close + 8 * DAY, 7, 128)
                    .unwrap(),
                1
            );
        }

        store
            .rearm_slice(&RearmSliceInput {
                item_id: format!("wi:{campaign}:4:s2"),
                idempotency_key: "sealed-rearm".into(),
                caller_session_id: Some("parent".into()),
            })
            .unwrap();
        let reopened = store.get_consult(campaign).unwrap().unwrap();
        let second_close = first_close + 10 * DAY;
        assert_eq!(
            store
                .cancel_spec(
                    campaign,
                    CampaignPhase::Dispatch,
                    reopened.phase_epoch,
                    "canceled",
                    second_close,
                )
                .unwrap(),
            MutationOutcome::Applied
        );
        assert_eq!(consult_phase(&store, campaign), "failed");
        assert_eq!(
            store.get_campaign(campaign).unwrap().unwrap().phase,
            CampaignPhase::Failed
        );
        assert_eq!(
            store.get_item(&graph.epic_id).unwrap().unwrap().status,
            WorkItemStatus::Done
        );
        assert_eq!(
            store.get_consult_usage_summary(campaign).unwrap().unwrap(),
            sealed
        );
        if !pruned_before_rearm {
            // The first close is old enough by now, but the latest one isn't.
            let prune = |now| store.prune_raw_consult_attempts(now, 7, 128).unwrap();
            assert_eq!(prune(first_close + 9 * DAY), 0);
            assert_eq!(prune(second_close + 8 * DAY), 1);
        }
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// Without a re-arm, a second and different ending contradicts the stored one.
#[test]
fn a_partial_close_that_was_not_rearmed_keeps_refusing_another_ending() {
    let (dir, store) = fresh_store();
    let campaign = "ct_partial_contradicted";
    closed_partial_spec_fixture(&store, campaign);
    assert_eq!(store.backfill_terminal_consult_usage(10).unwrap(), 1);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE consult SET phase='dispatch' WHERE consult_id=?1",
                [campaign],
            )?;
            c.execute(
                "UPDATE campaign SET phase='dispatch' WHERE campaign_id=?1",
                [campaign],
            )
        })
        .unwrap();
    let epoch = store.get_consult(campaign).unwrap().unwrap().phase_epoch;
    let error = store
        .cancel_spec(
            campaign,
            CampaignPhase::Dispatch,
            epoch,
            "canceled",
            now_ms(),
        )
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("terminal proof differs from durable tombstone"),
        "{error}"
    );
    let _ = std::fs::remove_dir_all(dir);
}
