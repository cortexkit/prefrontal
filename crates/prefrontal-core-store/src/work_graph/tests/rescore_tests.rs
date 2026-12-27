use super::*;
use prefrontal_core::work_graph::types::RescoreWorkItemInput;

#[test]
fn rescore_owner_preserves_original_review_and_audits_every_correction() {
    let (dir, store, mut settle) = settle_fixture("bg_rescore_owner");
    settle.work_quality = Some(80);
    settle.evaluator_session_id = Some("ses_owner".into());
    store.with_conn(|c| c.execute(
        "INSERT INTO manager_task_evaluation(background_task_id,outcome,work_quality,notes,evaluator_session_id,created_at) VALUES ('bg_rescore_owner','rejected',30,'earlier rejection','ses_other',1)", []
    )).unwrap();
    store.settle_work_item(&settle).unwrap();
    let original = store.get_evaluation("bg_rescore_owner").unwrap().unwrap();
    assert_eq!(original.evaluator_session_id.as_deref(), Some("ses_owner"));
    let mut input = RescoreWorkItemInput {
        scorer_agent_id: None,
        item_id: settle.item_id.clone(),
        idempotency_key: "rescore-first".into(),
        score: 62,
        notes: "first delivery failed with three blockers".into(),
        caller_session_id: "ses_owner".into(),
    };
    let first = store.rescore_work_item(&input).unwrap();
    assert_eq!((first.old_score, first.new_score), (80, 62));
    assert_eq!(first.corrected_by, "ses_owner");
    assert!(first.corrected_at > 0);
    assert_eq!(store.rescore_work_item(&input).unwrap(), first);
    input.score = 70;
    assert_eq!(
        store.rescore_work_item(&input).unwrap_err(),
        CorrectionError::Refused(RescoreRefusal::KeyReused)
    );
    input.idempotency_key = "rescore-second".into();
    input.notes = "reviewed the remaining issues".into();
    let second = store.rescore_work_item(&input).unwrap();
    assert_eq!((second.old_score, second.new_score), (62, 70));
    let current = store.get_evaluation("bg_rescore_owner").unwrap().unwrap();
    assert_eq!(current.work_quality, Some(70));
    let evaluation_count: i64 = store.with_read(|c| c.query_row(
        "SELECT count(*) FROM manager_task_evaluation WHERE background_task_id='bg_rescore_owner'", [], |row| row.get(0)
    )).unwrap();
    assert_eq!(evaluation_count, 1);
    assert_eq!(current.notes, original.notes);
    assert_eq!(current.created_at, original.created_at);
    assert_eq!(
        store.list_work_score_corrections(&settle.item_id).unwrap(),
        vec![first, second]
    );
    assert_eq!(
        store
            .latest_settlement(&settle.item_id)
            .unwrap()
            .unwrap()
            .notes,
        settle.notes
    );
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rescore_refuses_non_owner_unsettled_unscored_and_rejected_deliveries() {
    let (dir, store, mut settle) = settle_fixture("bg_rescore_refusals");
    let mut input = RescoreWorkItemInput {
        scorer_agent_id: None,
        item_id: settle.item_id.clone(),
        idempotency_key: "rescore-refusals".into(),
        score: 62,
        notes: "correction".into(),
        caller_session_id: "ses_owner".into(),
    };
    let refused = |input: &RescoreWorkItemInput, refusal| {
        assert_eq!(
            store.rescore_work_item(input).unwrap_err(),
            CorrectionError::Refused(refusal)
        );
    };
    refused(&input, RescoreRefusal::NotSettled);
    settle.evaluator_session_id = Some("ses_owner".into());
    store.settle_work_item(&settle).unwrap();
    input.caller_session_id = "ses_other".into();
    refused(&input, RescoreRefusal::NotOwner);
    input.caller_session_id = "ses_owner".into();
    for outcome in ["rejected", "discarded"] {
        store.with_conn(|c| c.execute("UPDATE manager_task_evaluation SET outcome=?1 WHERE background_task_id='bg_rescore_refusals'", [outcome])).unwrap();
        refused(&input, RescoreRefusal::DeliveryNotAccepted);
    }
    store.with_conn(|c| c.execute("DELETE FROM manager_task_evaluation WHERE background_task_id='bg_rescore_refusals'", [])).unwrap();
    refused(&input, RescoreRefusal::NoScoredSettlement);
    let mut unknown = input.clone();
    unknown.item_id = "wi_unknown".into();
    refused(&unknown, RescoreRefusal::UnknownItem);
    input.notes = " ".into();
    refused(&input, RescoreRefusal::Incomplete);
    assert!(store
        .list_work_score_corrections(&settle.item_id)
        .unwrap()
        .is_empty());
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rescore_campaign_slice_requires_campaign_owner_even_after_campaign_closes() {
    let (dir, store) = fresh_store();
    prepare_spec_dispatch(&store, "ct_rescore");
    mint_spec_graph(&store, "ct_rescore");
    let (slice, _) =
        settle_first_slice_and_stamp_verifier(&store, "ct_rescore", "settle-rescore-slice");
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE consult SET phase='done' WHERE consult_id='ct_rescore'",
                [],
            )
        })
        .unwrap();
    let mut input = RescoreWorkItemInput {
        scorer_agent_id: None,
        item_id: slice.clone(),
        idempotency_key: "rescore-slice".into(),
        score: 70,
        notes: "two silent catalog default changes".into(),
        caller_session_id: "other".into(),
    };
    assert_eq!(
        store.rescore_work_item(&input).unwrap_err(),
        CorrectionError::Refused(RescoreRefusal::NotOwner)
    );
    input.caller_session_id = "parent".into();
    assert_eq!(store.rescore_work_item(&input).unwrap().new_score, 70);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

/// `work_owner` can name one agent for a slice or its worker while the campaign
/// belongs to another session. The campaign's owner decides alone.
#[test]
fn an_agent_recorded_for_a_slice_cannot_correct_another_owners_campaign() {
    let (dir, store) = fresh_store();
    prepare_spec_dispatch(&store, "ct_slice_agent");
    mint_spec_graph(&store, "ct_slice_agent");
    let (slice, _) =
        settle_first_slice_and_stamp_verifier(&store, "ct_slice_agent", "settle-slice-agent");
    store
        .register_inbox_test_head("slice-agent", "opencode2", "ses_slice_agent")
        .unwrap();
    store
        .with_conn(|c| {
            let task = review_execution_conn(c, &slice, None)?.expect("the slice has a worker");
            for (kind, id) in [("item", &slice), ("task", &task)] {
                c.execute(
                    "INSERT OR REPLACE INTO work_owner(kind,id,agent_id,created_at)
                     VALUES(?1,?2,'slice-agent',1)",
                    [kind, id.as_str()],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let mut input = RescoreWorkItemInput {
        scorer_agent_id: None,
        item_id: slice.clone(),
        idempotency_key: "rescore-slice-agent".into(),
        score: 70,
        notes: "a defect turned up later".into(),
        caller_session_id: "ses_slice_agent".into(),
    };
    assert_eq!(
        store.rescore_work_item(&input).unwrap_err(),
        CorrectionError::Refused(RescoreRefusal::NotOwner)
    );
    let refusal = store
        .require_restamp_owner(&slice, "ses_slice_agent")
        .unwrap_err()
        .to_string();
    assert!(refusal.contains("not_owner"), "{refusal}");
    // The same agent is accepted once the item stands outside a campaign, so
    // the campaign is what refused it.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE work_items SET campaign_id=NULL WHERE id=?1",
                [&slice],
            )
        })
        .unwrap();
    store
        .require_restamp_owner(&slice, "ses_slice_agent")
        .unwrap();
    // Two agents that claim one session prove nothing about either.
    let claim = |harness: &str, address: serde_json::Value| {
        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE agent SET residence_harness=?1,residence_address_json=?2
                     WHERE agent_id='same-session'",
                    [harness, &address.to_string()],
                )
            })
            .unwrap()
    };
    store
        .register_inbox_test_head("same-session", "opencode2", "ses_other")
        .unwrap();
    // Sorted after the first agent's harness, so the first match is still that agent.
    claim("pi", serde_json::json!({"session":"ses_slice_agent"}));
    let refusal = store
        .require_restamp_owner(&slice, "ses_slice_agent")
        .unwrap_err();
    assert!(refusal.to_string().contains("not_owner"), "{refusal}");
    claim("opencode2", serde_json::json!({"session":"ses_other"}));
    input.idempotency_key = "rescore-standalone".into();
    assert_eq!(store.rescore_work_item(&input).unwrap().new_score, 70);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_store_fault_during_a_rescore_is_not_a_refusal_and_says_whether_to_retry() {
    let (dir, store, mut settle) = settle_fixture("bg_rescore_fault");
    settle.work_quality = Some(80);
    settle.evaluator_session_id = Some("ses_owner".into());
    store.settle_work_item(&settle).unwrap();
    let input = RescoreWorkItemInput {
        scorer_agent_id: None,
        item_id: settle.item_id.clone(),
        idempotency_key: "rescore-fault".into(),
        score: 62,
        notes: "a defect turned up later".into(),
        caller_session_id: "ses_owner".into(),
    };
    let fault = || match store.rescore_work_item(&input).unwrap_err() {
        CorrectionError::Fault(error) => error,
        refused => panic!("a store fault was reported as a refusal: {refused}"),
    };
    let unchanged = || {
        let evaluation = store.get_evaluation("bg_rescore_fault").unwrap().unwrap();
        assert_eq!(evaluation.work_quality, Some(80));
        assert!(store
            .list_work_score_corrections(&settle.item_id)
            .unwrap()
            .is_empty());
    };

    // The second write fails, so the first must roll back too.
    store
        .with_conn(|c| {
            c.busy_timeout(std::time::Duration::from_millis(10))?;
            c.execute_batch(
                "CREATE TRIGGER fail_rescore BEFORE UPDATE OF work_quality ON manager_task_evaluation
                 BEGIN SELECT RAISE(ABORT, 'rescore_refused: not_owner'); END;",
            )
        })
        .unwrap();
    assert!(!fault().can_retry());
    unchanged();
    store
        .with_conn(|c| c.execute_batch("DROP TRIGGER fail_rescore"))
        .unwrap();

    let other = Connection::open(dir.join("wg.db")).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    crate::request::tests::ready(crate::request::scope(async {
        let error = fault();
        assert_eq!(error.kind(), crate::CoreStoreErrorKind::Busy);
        assert!(error.can_retry(), "{error}");
    }));
    other.execute_batch("ROLLBACK").unwrap();
    // Windows deletes no folder with an open file in it.
    drop(other);
    unchanged();
    assert_eq!(store.rescore_work_item(&input).unwrap().new_score, 62);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}
