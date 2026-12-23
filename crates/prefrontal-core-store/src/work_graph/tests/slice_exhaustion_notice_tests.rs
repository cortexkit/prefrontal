//! Owner notices for exhausted spec slices: one per slice, and a new one per
//! attempt series after a re-arm.

use super::*;

fn slice_exhaustion_notices(store: &AlfonsoCoreStore, campaign: &str) -> Vec<(String, String)> {
    store
        .with_conn(|c| {
            c.prepare(
                "SELECT json_extract(source_json,'$.payload.last_rejection_excerpt'), state
                 FROM inbox_item WHERE family='spec_caller_notice'
                   AND json_extract(source_json,'$.payload.campaign_id')=?1
                   AND json_extract(source_json,'$.key') LIKE 'notify-slice-exhausted-%'
                 ORDER BY insert_seq",
            )?
            .query_map([campaign], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
        .unwrap()
}

/// Two slices of one campaign can be exhausted while the owner's head has
/// not taken the first notice yet (it is busy, offline or in quiet hours).
/// Each notice names a different slice, so the second must not retire the
/// first as a replacement.
#[test]
fn a_second_slice_exhaustion_keeps_the_first_slices_pending_notice() {
    let (dir, store) = fresh_store();
    let campaign = "ct_two_exhausted_slices";
    prepare_spec_dispatch(&store, campaign);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                [campaign],
            )
        })
        .unwrap();
    mint_spec_graph(&store, campaign);
    let item = |role: &str| format!("wi:{campaign}:4:{role}");
    store
        .with_conn(|c| {
            let tx =
                rusqlite::Transaction::new_unchecked(c, rusqlite::TransactionBehavior::Immediate)?;
            ensure_slice_exhaustion_wake_tx(&tx, &item("s1"), 3, "slice one rejected", 10)?;
            ensure_slice_exhaustion_wake_tx(&tx, &item("s2"), 3, "slice two rejected", 20)?;
            tx.commit()
        })
        .unwrap();
    assert_eq!(
        slice_exhaustion_notices(&store, campaign),
        [
            ("slice one rejected".to_string(), "pending".to_string()),
            ("slice two rejected".to_string(), "pending".to_string()),
        ],
        "each exhausted slice keeps its own pending owner notice"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Re-arming an exhausted slice starts a new attempt series, so its next
/// exhaustion is again at attempt 3. Its owner must be told about that
/// second exhaustion too, and the newer notice replaces the older one
/// about the same slice.
#[test]
fn a_slice_exhausted_again_after_a_rearm_notifies_its_owner_again() {
    let (dir, store) = fresh_store();
    let campaign = "ct_slice_exhausted_twice";
    prepare_spec_dispatch(&store, campaign);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                [campaign],
            )
        })
        .unwrap();
    mint_spec_graph(&store, campaign);
    let slice = format!("wi:{campaign}:4:s1");
    // The second series follows a re-arm, which stamps the slice's re-arm time.
    for (excerpt, now, rearm_at) in [
        ("first series rejected", 10, None),
        ("second series rejected", 20, Some(15)),
    ] {
        store
            .with_conn(|c| {
                let tx = rusqlite::Transaction::new_unchecked(
                    c,
                    rusqlite::TransactionBehavior::Immediate,
                )?;
                tx.execute(
                    "UPDATE work_items SET rearm_at=?2 WHERE id=?1",
                    params![slice, rearm_at],
                )?;
                ensure_slice_exhaustion_wake_tx(&tx, &slice, 3, excerpt, now)?;
                tx.commit()
            })
            .unwrap();
    }
    assert_eq!(
        slice_exhaustion_notices(&store, campaign),
        [
            ("first series rejected".to_string(), "retired".to_string()),
            ("second series rejected".to_string(), "pending".to_string()),
        ],
        "the second exhaustion's notice must reach the inbox"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// A slice stopped by exhausted attempts was not the owner's choice and can
/// still be re-armed, so it keeps the campaign open however old it is. The
/// graph says it waits on the owner, the owner is told once, and the
/// owner cancelling that slice turns it into an ordinary partial close.
#[test]
fn a_cancelled_slice_its_owner_can_still_rearm_keeps_the_campaign_open() {
    let (dir, store) = fresh_store();
    let campaign = "ct_rearm_wait";
    prepare_spec_dispatch(&store, campaign);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                [campaign],
            )
        })
        .unwrap();
    let graph = mint_spec_graph(&store, campaign);
    let item = |role: &str| format!("wi:{campaign}:4:{role}");
    // Exhaustion cancels the slice and its verifier without an owner reason
    // and records the epic failure.
    store
        .with_conn(|c| {
            c.execute("UPDATE work_items SET status='done' WHERE id IN (?1,?2)", params![item("s1"), item("s1v")])?;
            c.execute("UPDATE work_items SET status='cancelled' WHERE id IN (?1,?2)", params![item("s2"), item("s2v")])?;
            c.execute(
                "INSERT INTO work_epic_failure
                 (epic_id,campaign_id,item_id,campaign_revision,attempt_ordinal,failure_reason,created_at,updated_at)
                 VALUES (?1,?2,?3,4,3,'delivery_rejected',1,1)",
                params![graph.epic_id, campaign, item("s2")],
            )
        })
        .unwrap();
    let notices = || -> i64 {
        store
            .with_conn(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM inbox_item WHERE family='spec_caller_notice' AND json_extract(source_json,'$.key') LIKE 'notify-spec-awaiting-rearm-' || ?1 || '%'",
                    [campaign],
                    |row| row.get(0),
                )
            })
            .unwrap()
    };
    assert_eq!(
        store
            .spec_graph_projection(campaign, 4)
            .unwrap()
            .unwrap()
            .state,
        SpecGraphState::AwaitingOwnerRearm
    );
    let far = now_ms() + 10 * SPEC_PARTIAL_CLOSE_GRACE_MS;
    for at in [far, far + 1] {
        assert_eq!(
            store.settle_closable_spec_graph(campaign, 4, at).unwrap(),
            Some(SettledSpecGraph::AwaitingOwnerRearm {
                slices: vec![item("s2")]
            })
        );
    }
    assert_eq!(consult_phase(&store, campaign), "dispatch");
    assert_eq!(notices(), 1);

    // Model an already-landed notice from before keys described the slice
    // list. Neither retention pass nor a graph clock change should repeat it.
    let legacy_key = format!("notify-spec-awaiting-rearm-{campaign}-4-1");
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='landed',landing_kind='body',terminal_at_ms=?1,
                   source_json=json_set(source_json,'$.key',?2),idempotency_key='spec_caller_notice:'||?2
                 WHERE family='spec_caller_notice' AND json_extract(source_json,'$.payload.kind')='spec_awaiting_owner_rearm'",
                params![far, legacy_key],
            )?;
            c.execute("UPDATE work_items SET updated_at=?1 WHERE id=?2", params![far + 1, graph.epic_id])
        })
        .unwrap();
    let after_retention = far + 32 * SPEC_PARTIAL_CLOSE_GRACE_MS;
    assert!(store.prune_inbox_receipts(after_retention).unwrap() >= 1);
    store.prune_inbox_finished_items(after_retention).unwrap();
    assert_eq!(
        notices(),
        1,
        "the legacy item is kept for the active revision"
    );
    assert_eq!(
        store
            .settle_closable_spec_graph(campaign, 4, after_retention)
            .unwrap(),
        Some(SettledSpecGraph::AwaitingOwnerRearm {
            slices: vec![item("s2")]
        })
    );
    assert_eq!(notices(), 1, "the unchanged text is not posted again");

    // The failed slice changes, so the new list deserves its own notice.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE work_items SET status='cancelled' WHERE id IN (?1,?2)",
                params![item("s1"), item("s1v")],
            )?;
            c.execute(
                "UPDATE work_epic_failure SET item_id=?1 WHERE epic_id=?2",
                params![item("s1"), graph.epic_id],
            )
        })
        .unwrap();
    for now in [after_retention + 1, after_retention + 2] {
        assert_eq!(
            store.settle_closable_spec_graph(campaign, 4, now).unwrap(),
            Some(SettledSpecGraph::AwaitingOwnerRearm {
                slices: vec![item("s1")]
            })
        );
        assert_eq!(notices(), 2);
    }

    // The owner gives the slice up: its stop becomes an owner decision.
    store.cancel_campaign_item(&item("s1")).unwrap();
    assert_eq!(
        store
            .spec_graph_projection(campaign, 4)
            .unwrap()
            .unwrap()
            .state,
        SpecGraphState::Closable
    );
    assert!(matches!(
        store
            .settle_closable_spec_graph(campaign, 4, far + 2 * SPEC_PARTIAL_CLOSE_GRACE_MS)
            .unwrap(),
        Some(SettledSpecGraph::ClosedPartial { .. })
    ));
    assert_eq!(consult_phase(&store, campaign), "done");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_rearmed_slice_that_stops_again_renews_the_cannot_progress_notice() {
    let (dir, store) = fresh_store();
    let campaign = "ct_rearm_twice";
    prepare_spec_dispatch(&store, campaign);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                [campaign],
            )
        })
        .unwrap();
    let graph = mint_spec_graph(&store, campaign);
    let item = |role: &str| format!("wi:{campaign}:4:{role}");
    let exhaust = |at: i64| {
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE work_items SET status='cancelled',updated_at=?3 WHERE id IN (?1,?2)",
                    params![item("s2"), item("s2v"), at],
                )?;
                c.execute(
                    "INSERT INTO work_epic_failure
                     (epic_id,campaign_id,item_id,campaign_revision,attempt_ordinal,failure_reason,created_at,updated_at)
                     VALUES (?1,?2,?3,4,3,'delivery_rejected',?4,?4)",
                    params![graph.epic_id, campaign, item("s2"), at],
                )
            })
            .unwrap();
    };
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE work_items SET status='done' WHERE id IN (?1,?2)",
                params![item("s1"), item("s1v")],
            )
        })
        .unwrap();
    exhaust(1);
    let notices = || -> i64 {
        store
            .with_conn(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM inbox_item WHERE family='spec_caller_notice'
                     AND json_extract(source_json,'$.key') LIKE 'notify-spec-awaiting-rearm-' || ?1 || '%'",
                    [campaign],
                    |row| row.get(0),
                )
            })
            .unwrap()
    };
    let far = now_ms() + 10 * SPEC_PARTIAL_CLOSE_GRACE_MS;
    assert_eq!(
        store.settle_closable_spec_graph(campaign, 4, far).unwrap(),
        Some(SettledSpecGraph::AwaitingOwnerRearm {
            slices: vec![item("s2")]
        })
    );
    assert_eq!(notices(), 1);

    // The owner re-arms the slice (its failure record goes, a new attempt
    // series starts), and the new series is exhausted too.
    store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM work_epic_failure WHERE item_id=?1",
                [item("s2")],
            )?;
            c.execute(
                "UPDATE work_items SET status='open',rearm_at=?3,updated_at=?3 WHERE id IN (?1,?2)",
                params![item("s2"), item("s2v"), far + 1],
            )
        })
        .unwrap();
    exhaust(far + 2);
    assert_eq!(
        store
            .settle_closable_spec_graph(campaign, 4, far + 3)
            .unwrap(),
        Some(SettledSpecGraph::AwaitingOwnerRearm {
            slices: vec![item("s2")]
        })
    );
    assert_eq!(
        notices(),
        2,
        "the campaign is stuck again after the owner's re-arm, so the owner must be told again"
    );
    store
        .settle_closable_spec_graph(campaign, 4, far + 4)
        .unwrap();
    assert_eq!(notices(), 2, "another pass sees the same stop");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_unchanged_epic_failure_notice_is_not_filed_again_after_its_receipt_is_pruned() {
    const DAY: i64 = 24 * 60 * 60 * 1000;
    let (dir, store) = fresh_store();
    let campaign = "ct_epic_failure_refile";
    prepare_spec_dispatch(&store, campaign);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                [campaign],
            )
        })
        .unwrap();
    let graph = mint_spec_graph(&store, campaign);
    let item = format!("wi:{campaign}:4:s2");
    store.with_conn(|c| {
        c.execute(
            "INSERT INTO work_epic_failure
             (epic_id,campaign_id,item_id,campaign_revision,attempt_ordinal,failure_reason,created_at,updated_at)
             VALUES (?1,?2,?3,4,3,'refused',1,1)",
            params![graph.epic_id, campaign, item],
        )
    }).unwrap();
    let current_failure = || store.list_epic_failures(campaign).unwrap().pop().unwrap();
    let pending = || store.list_epic_failures_needing_notice(campaign).unwrap();
    let session: Option<String> = store
        .with_conn(|c| {
            c.query_row(
                "SELECT caller_session FROM consult WHERE consult_id=?1",
                [campaign],
                |r| r.get(0),
            )
        })
        .unwrap();
    let key = format!("notify-epic-failure-{}-1-*", graph.epic_id);
    let payload = |reason: &str| {
        serde_json::json!({
            "target_session_id": session,
            "no_reply": false,
            "transport": "in_process",
            "target_is_subagent": true,
            "resolve_prompt_context": true,
            "campaign_id": campaign,
            "status": "failed",
            "publication_status": "failed",
            "parts": [{"type":"text","text":format!("Spec slice s2 failed after 3 dispatch attempts: {reason}. Inspect with work show.")}],
            "slice_id": item,
            "work_item_id": item,
            "epic_id": graph.epic_id,
            "failure_reason": reason,
        })
    };
    let file = |failure: &WorkEpicFailure, now: i64| {
        store
            .file_epic_failure_notice(
                failure,
                session.as_deref().unwrap_or(""),
                &payload(&failure.failure_reason),
                now,
            )
            .unwrap()
    };
    let items = || -> i64 {
        store
            .with_conn(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM inbox_item WHERE family='spec_caller_notice'
                     AND json_extract(source_json,'$.key') GLOB ?1",
                    [&key],
                    |row| row.get(0),
                )
            })
            .unwrap()
    };
    let failure = current_failure();
    assert_eq!(pending(), vec![failure.clone()]);
    let Some(crate::inbox::CoreNoticeOutcome::Inserted { item_id, .. }) = file(&failure, 10) else {
        panic!("the first notice must be filed");
    };
    file(&failure, 20);
    assert_eq!(items(), 1, "a repeat inside the receipt window is a no-op");
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='landed',landing_kind='body',terminal_at_ms=30
                 WHERE item_id=?1",
                [&item_id],
            )
        })
        .unwrap();
    let week_later = 30 + 8 * DAY;
    assert!(store.prune_inbox_receipts(week_later).unwrap() >= 1);
    assert!(
        pending().is_empty(),
        "the drive must skip rebuilding a filed notice"
    );
    file(&failure, week_later);
    assert_eq!(
        items(),
        1,
        "the drive's next unchanged filing must not wake the owner a second time"
    );
    store
        .with_conn(|c| c.execute("DELETE FROM inbox_item WHERE item_id=?1", [&item_id]))
        .unwrap();
    // Reconciliation can touch the failure without changing the owner-visible reason.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE work_epic_failure SET updated_at=?2 WHERE epic_id=?1",
                params![graph.epic_id, week_later],
            )
        })
        .unwrap();
    assert_eq!(file(&current_failure(), week_later + 1), None);
    assert_eq!(
        items(),
        0,
        "even after the item is gone, the failure remembers its notice"
    );

    store.with_conn(|c| c.execute(
        "UPDATE work_epic_failure SET failure_reason='delivery_rejected', updated_at=?2 WHERE epic_id=?1",
        params![graph.epic_id, week_later + 2],
    )).unwrap();
    assert_eq!(
        file(&failure, week_later + 3),
        None,
        "a stale drive cannot file the old failure"
    );
    let changed = current_failure();
    assert_eq!(
        pending(),
        vec![changed.clone()],
        "an edited reason needs a new notice"
    );
    assert!(matches!(
        file(&changed, week_later + 3),
        Some(crate::inbox::CoreNoticeOutcome::Inserted { .. })
    ));
    assert_eq!(file(&changed, week_later + 4), None);
    assert!(pending().is_empty());
    assert_eq!(items(), 1, "a changed failure gets exactly one new notice");
    let _ = std::fs::remove_dir_all(&dir);
}
