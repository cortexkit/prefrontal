//! One seeded row per self-diagnosis check, and the clean store that reports none.
//!
//! Each test seeds exactly the row its check is meant to find, so a check reads as
//! `yes` on the seeded store and the surrounding tests show the predicates do not
//! fire on an empty or merely-populated one.

use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;

fn fresh_store(label: &str) -> AlfonsoCoreStore {
    let dir = ScratchDir::new(label);
    let descriptor = dev_descriptor(
        "diagnostics-findings-tests",
        dir.join("store.db").to_string_lossy(),
    );
    open_migrated_for_tests(&descriptor)
        .expect("open a migrated store")
        .with_test_scratch(dir)
}

/// Every check against an empty store answers nothing: a clean core must not
/// report a finding for a check with no evidence.
#[test]
fn every_check_is_silent_on_a_fresh_store() {
    let store = fresh_store("diagnostics-clean");
    let now = 1_000_000;
    assert!(store.diagnostics_failed_seats(0).unwrap().is_empty());
    assert!(store
        .diagnostics_stuck_effects(now, 300_000)
        .unwrap()
        .is_empty());
    assert!(store
        .diagnostics_stranded_inbox(now, now)
        .unwrap()
        .is_empty());
    assert!(store.diagnostics_running_masons().unwrap().is_empty());
    assert!(store.diagnostics_terminal_tasks(0).unwrap().is_empty());
    assert!(store.diagnostics_queued_launches(now).unwrap().is_empty());
    assert!(!store.diagnostics_contract_stall_ask("bg_nothing").unwrap());
    assert!(store
        .diagnostics_settled_work(0, now, 201, None)
        .unwrap()
        .is_empty());
}

fn seed_settled_work(store: &AlfonsoCoreStore, id: &str, settled_at: i64, integrated: bool) {
    store.with_conn(|conn| {
        conn.execute("INSERT INTO work_items (id,type,title,status,created_at,updated_at,merged_ref)
            VALUES (?1,'task',?1,'done',?2,?2,'item-ref')", rusqlite::params![id, settled_at])?;
        conn.execute("INSERT INTO work_settlement_saga
            (operation_id,idempotency_key,item_id,expected_state_version,state_version,phase,outcome,
             resolved_merged_ref,provenance_ref,affected_items_json,created_at,updated_at,execution_worktree_json,integrated)
            VALUES (?1,?1,?1,1,1,'store_completed','settled','settled-ref','delivery-ref',json_array(?1),?2,?2,
                json_object('repoRoot','/repository'),?3)", rusqlite::params![id, settled_at, integrated])?;
        Ok(())
    }).unwrap();
}

#[test]
fn settled_work_common_branch_skips_unintegrated_and_corrected_items() {
    let store = fresh_store("diagnostics-settled-common");
    seed_settled_work(&store, "wi_common", 100, true);
    seed_settled_work(&store, "wi_unintegrated", 200, false);
    seed_settled_work(&store, "wi_corrected", 300, true);
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO work_stamp_correction (item_id,old_ref,new_ref,reason,restamped_at)
            VALUES ('wi_corrected','settled-ref',NULL,'accepted without integration',400)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let rows = store.diagnostics_settled_work(0, 500, 201, None).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].work_item_id, "wi_common");
    assert_eq!(
        rows[0].merged_ref, "item-ref",
        "uncorrected stamp behavior is unchanged"
    );
}

#[test]
fn settled_work_corrected_branch_uses_latest_ref_and_shares_the_cursor_and_cap() {
    let store = fresh_store("diagnostics-settled-corrected");
    seed_settled_work(&store, "wi_z", 200, true);
    seed_settled_work(&store, "wi_m", 200, false);
    seed_settled_work(&store, "wi_a", 200, true);
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO work_stamp_correction (item_id,old_ref,new_ref,reason,restamped_at)
            VALUES ('wi_m','settled-ref','corrected-ref','merged after all',300)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let rows = store.diagnostics_settled_work(0, 500, 2, None).unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.work_item_id.as_str())
            .collect::<Vec<_>>(),
        ["wi_z", "wi_m"]
    );
    assert_eq!(
        rows[1].merged_ref, "corrected-ref",
        "the immutable receipt and item row are not the corrected claim"
    );
    assert_eq!(rows[1].holding_ref, "corrected-ref");
    let page = store
        .diagnostics_settled_work(0, 500, 1, Some((200, "wi_z")))
        .unwrap();
    assert_eq!(page[0].work_item_id, "wi_m");
    let page = store
        .diagnostics_settled_work(0, 500, 2, Some((200, "wi_m")))
        .unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].work_item_id, "wi_a");
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO work_stamp_correction (item_id,old_ref,new_ref,reason,restamped_at)
            VALUES ('wi_m','corrected-ref',NULL,'withdraw integration',301)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let rows = store.diagnostics_settled_work(0, 500, 201, None).unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.work_item_id.as_str())
            .collect::<Vec<_>>(),
        ["wi_z", "wi_a"]
    );
}

/// The two branches make one list, newest first, however it is paged and whether or
/// not the corrected branch already has its index.
#[test]
fn settled_work_pages_both_branches_in_one_order() {
    let store = fresh_store("diagnostics-settled-pages");
    for (id, settled_at, integrated) in [
        ("wi_too_old", 99, false),
        ("wi_plain", 100, true),
        ("wi_corrected", 100, true),
        ("wi_merged_later", 200, false),
        ("wi_unmerged", 250, false),
        ("wi_taken_back", 300, true),
        ("wi_reopened", 350, false),
        ("wi_newest", 400, false),
        ("wi_too_new", 500, true),
    ] {
        seed_settled_work(&store, id, settled_at, integrated);
    }
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO work_stamp_correction (item_id,old_ref,new_ref,reason,restamped_at) VALUES
                   ('wi_too_old','settled-ref','landed','merged',600),
                   ('wi_corrected','settled-ref','first','merged',600),
                   ('wi_corrected','first','landed','merged again',601),
                   ('wi_merged_later','settled-ref','landed','merged',600),
                   ('wi_taken_back','settled-ref','landed','merged',600),
                   ('wi_taken_back','landed',NULL,'not merged after all',601),
                   ('wi_reopened','settled-ref','landed','merged',600),
                   ('wi_newest','settled-ref','landed','merged',600),
                   ('wi_too_new','settled-ref','landed','merged',600);
                 UPDATE work_items SET status='open' WHERE id='wi_reopened';",
            )
        })
        .unwrap();
    for _ in 0..2 {
        for limit in [1, 2, 201] {
            let mut listed = Vec::new();
            loop {
                let after = listed
                    .last()
                    .map(|row: &SettledWorkRow| (row.settled_at, row.work_item_id.as_str()));
                let page = store
                    .diagnostics_settled_work(100, 500, limit, after)
                    .unwrap();
                if page.is_empty() {
                    break;
                }
                listed.extend(page);
            }
            assert_eq!(
                listed
                    .iter()
                    .map(|row| (row.work_item_id.as_str(), row.merged_ref.as_str()))
                    .collect::<Vec<_>>(),
                [
                    ("wi_newest", "landed"),
                    ("wi_merged_later", "landed"),
                    ("wi_plain", "item-ref"),
                    ("wi_corrected", "landed"),
                ],
                "limit {limit}"
            );
        }
        store.prepare_deferred_migration_indexes().unwrap();
    }
}

/// A consult seat that exhausted its output budget in the window is found, with
/// the route it ran on, the code, the finish reason and its usage.
#[test]
fn a_failed_seat_is_found_with_its_route_and_finish_reason() {
    let store = fresh_store("diagnostics-seat");
    let now = 5_000_000;
    seed_seat_attempt(
        &store,
        "at_seat",
        "ct_consult",
        Some(r#"{"code":"output_exhausted_without_answer","message":"no answer before the cap"}"#),
        Some(r#"{"total_tokens":32768,"final_step_finish_reason":"length"}"#),
        Some("google/gemini-4-argon"),
        now - 1_000,
    );
    let rows = store.diagnostics_failed_seats(now - 60_000).unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.consult_id, "ct_consult");
    assert_eq!(row.attempt_id, "at_seat");
    assert_eq!(row.code, "output_exhausted_without_answer");
    assert_eq!(row.route_key.as_deref(), Some("google/gemini-4-argon"));
    assert_eq!(
        row.final_step_finish_reason.as_deref(),
        Some("length"),
        "the finish reason is read from the usage block"
    );
    assert!(row.usage_json.is_some());
    // The same row outside the window is not the window's business.
    assert!(store
        .diagnostics_failed_seats(now - 500)
        .unwrap()
        .is_empty());
}

/// A seat still live (sent, not yet settled) is not a failure: the check counts
/// seats that ended without an answer, not ones still working.
#[test]
fn a_live_seat_is_not_a_failure() {
    let store = fresh_store("diagnostics-seat-live");
    seed_seat_attempt(
        &store,
        "at_ok",
        "ct_ok",
        None,
        None,
        Some("anthropic/claude"),
        1_000,
    );
    assert!(store.diagnostics_failed_seats(0).unwrap().is_empty());
}

/// An intent past its own reconcile deadline is stuck; one still inside the
/// reconciler's grace is not yet news.
#[test]
fn only_an_intent_past_its_deadline_is_stuck() {
    let store = fresh_store("diagnostics-effects");
    let now = 10_000_000;
    // Stuck: its deadline passed well before the grace window the read allows.
    seed_effect(
        &store,
        "ef_late",
        "prompt_session",
        "sent_pending",
        Some(now - 400_000),
        now - 900_000,
    );
    // Still inside the grace: its deadline is recent enough not to be news.
    seed_effect(
        &store,
        "ef_fresh",
        "prompt_session",
        "sent_pending",
        Some(now - 60_000),
        now - 400_000,
    );
    let rows = store.diagnostics_stuck_effects(now, 300_000).unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.effect_id.as_str())
            .collect::<Vec<_>>(),
        vec!["ef_late"]
    );
    assert_eq!(rows[0].status, "sent_pending");
    assert_eq!(rows[0].overdue_since_ms, now - 400_000);
}

/// An undelivered item whose head is live is stranded; one addressed to a head
/// that has departed is not, because retirement covers it.
#[test]
fn a_stranded_item_needs_a_live_target() {
    let store = fresh_store("diagnostics-inbox");
    let now = 20_000_000;
    store
        .register_inbox_test_head("agent_live", "opencode", "ses_live")
        .unwrap();
    // Both items are older than the read's ten-minute floor; only the target's
    // liveness separates them.
    seed_inbox_item(&store, "ii_live", "head", "agent_live", now - 1_800_000);
    seed_inbox_item(&store, "ii_gone", "head", "agent_departed", now - 1_800_000);
    let rows = store
        .diagnostics_stranded_inbox(now - 600_000, now)
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.item_id.as_str())
            .collect::<Vec<_>>(),
        vec!["ii_live"],
        "only the item whose head is still live is stranded"
    );
    assert_eq!(rows[0].target_kind, "head");
    assert_eq!(rows[0].family, "ask_answer");
    // The floor is the caller's: asked for a cutoff before either item existed, the
    // read reports none, so a caller that only reports ten-minute strands never
    // reports an item that has just arrived.
    assert!(
        store
            .diagnostics_stranded_inbox(now - 2_400_000, now)
            .unwrap()
            .is_empty(),
        "nothing seeded is older than this caller's floor"
    );
}

#[test]
fn stranded_inbox_preserves_peer_readiness_metadata() {
    let store = fresh_store("diagnostics-inbox-peer-metadata");
    let now = 20_000_000;
    let created = now - 1_800_000;
    let sent = now - 3_660_000;
    store
        .register_inbox_test_head("agent_peer", "opencode", "ses_peer")
        .unwrap();
    for (id, source) in [
        ("ii_peer", json!({"urgency":"low", "sent_at_ms":sent})),
        ("ii_no_sent", json!({"urgency":"low"})),
        ("ii_no_metadata", json!({})),
        ("ii_invalid_types", json!({"urgency":1, "sent_at_ms":"old"})),
    ] {
        seed_inbox_item(&store, id, "head", "agent_peer", created);
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE inbox_item SET family='peer_message',source_json=?2 WHERE item_id=?1",
                    params![id, source.to_string()],
                )
            })
            .unwrap();
    }
    let rows = store
        .diagnostics_stranded_inbox(now - 600_000, now)
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| (
                row.item_id.as_str(),
                row.urgency.as_deref(),
                row.sent_at_ms,
                row.created_at_ms,
            ))
            .collect::<Vec<_>>(),
        vec![
            ("ii_peer", Some("low"), Some(sent), created),
            ("ii_no_sent", Some("low"), None, created),
            ("ii_no_metadata", None, None, created),
            ("ii_invalid_types", None, None, created),
        ],
        "the caller receives the original send clock and can apply the scheduler's fallbacks"
    );
}

#[test]
fn a_stranded_runner_heads_session_follows_the_scheduler_residence() {
    let store = fresh_store("diagnostics-runner-inbox");
    store
        .register_inbox_test_head("agent_runner", "opencode", "ses_old_plugin")
        .unwrap();
    seed_inbox_item(&store, "ii_runner", "head", "agent_runner", 100);
    let mut binding = crate::runner_head::RunnerHeadBinding {
        agent_id: "agent_runner".into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode".into(),
        native_session: "ses_adopted_runner".into(),
        project_root: "/fixture".into(),
        model: json!({}),
        plan: json!({}),
        plan_identity: "plan-a".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store.record_runner_head_plan(&binding, 200).unwrap();
    store
        .mark_runner_head_host_started("agent_runner", "plan-a", 201)
        .unwrap();
    let session = || {
        store.diagnostics_stranded_inbox(1_000, 1_000).unwrap()[0]
            .target_session
            .clone()
    };
    assert_eq!(session().as_deref(), Some("ses_old_plugin"));

    assert!(store
        .mark_runner_head_adopted("agent_runner", "plan-a", 202)
        .unwrap());
    assert_eq!(session().as_deref(), Some("ses_adopted_runner"));

    binding.plan_identity = "plan-b".into();
    store.record_runner_head_plan(&binding, 203).unwrap();
    assert_eq!(session().as_deref(), Some("ses_old_plugin"));
}

#[test]
fn stranded_inbox_ignores_live_ride_items_but_keeps_aged_wake_items() {
    let store = fresh_store("diagnostics-inbox-attention");
    let now = 20_000_000;
    let head = "agent_9000000000000102";
    store
        .register_inbox_test_head(head, "opencode", "ses_live")
        .unwrap();
    for item in ["ii_ride", "ii_wake"] {
        seed_inbox_item(&store, item, "head", head, now - 600_001);
    }
    seed_inbox_item(&store, "ii_fresh", "head", head, now - 599_999);
    // An ended worker's ride item still needs retirement, not delivery.
    seed_inbox_item(
        &store,
        "ii_ended_ride",
        "worker",
        "bg_missing",
        now - 600_001,
    );
    store.with_conn(|c| {
        c.execute("UPDATE inbox_item SET attention='ride' WHERE item_id IN ('ii_ride','ii_ended_ride')", [])
    }).unwrap();
    let rows = store
        .diagnostics_stranded_inbox(now - 600_000, now)
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.item_id.as_str())
            .collect::<Vec<_>>(),
        vec!["ii_wake", "ii_ended_ride"]
    );
    assert!(!rows[0].target_ended);
    assert!(rows[1].target_ended);
}

#[test]
fn a_stranded_item_names_when_the_runner_last_confirmed_an_open_send_to_its_head() {
    let store = fresh_store("diagnostics-inbox-runner-confirmed");
    let now = 20_000_000;
    let (head, other) = ("agent_9000000000000102", "agent_9000000000000103");
    for (agent, session) in [(head, "ses_one"), (other, "ses_two")] {
        store
            .register_inbox_test_head(agent, "opencode2", session)
            .unwrap();
        seed_inbox_item(
            &store,
            &format!("ii_{session}"),
            "head",
            agent,
            now - 700_000,
        );
    }
    let attempt = |id: &str, agent: &str, phase: &str, reported: i64| {
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,
                         adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms,
                         sending_at_ms,last_report_ms)
                     VALUES(?1,?1,'head',?2,'wake','runner_head','{}',1,'queue',?3,1,1,?4)",
                    params![id, agent, phase, reported],
                )
            })
            .unwrap();
    };
    attempt("inbox-older", head, "sending", now - 90_000);
    attempt("inbox-newer", head, "sending", now - 20_000);
    attempt("inbox-settled", head, "settled", now);
    let confirmed = store
        .diagnostics_stranded_inbox(now - 600_000, now)
        .unwrap()
        .into_iter()
        .map(|row| (row.item_id, row.runner_confirmed_ms))
        .collect::<Vec<_>>();
    assert_eq!(
        confirmed,
        [
            ("ii_ses_one".to_owned(), Some(now - 20_000)),
            ("ii_ses_two".to_owned(), None),
        ]
    );
}

#[test]
fn stranded_inbox_ignores_dnd_holds_until_the_last_applicable_layer_ends() {
    use crate::inbox::DndLayerKey;

    let now = 20_000_000;
    for layer in [
        DndLayerKey::UserFleet,
        DndLayerKey::UserAgent("agent_held".into()),
        DndLayerKey::AgentSelf("agent_held".into()),
    ] {
        let store = fresh_store("diagnostics-inbox-dnd");
        for (agent, session) in [("agent_held", "ses_held"), ("agent_other", "ses_other")] {
            store
                .register_inbox_test_head(agent, "opencode", session)
                .unwrap();
        }
        for (id, kind, target) in [
            ("ii_held", "head", "agent_held"),
            ("ii_flow", "head", "agent_held"),
            ("ii_exempt", "head", "agent_held"),
            ("ii_question", "head", "agent_held"),
            ("ii_completion", "head", "agent_held"),
            ("ii_sidekick", "head", "agent_held"),
            ("ii_unanswerable", "head", "agent_held"),
            ("ii_other", "head", "agent_other"),
            ("ii_worker", "worker", "bg_missing"),
        ] {
            seed_inbox_item(&store, id, kind, target, now - 600_001);
        }
        store.with_conn(|conn| {
            for (id, family) in [
                ("ii_held", "peer_message"),
                ("ii_flow", "flow_digest"),
                ("ii_completion", "worker_completion"),
                ("ii_sidekick", "sidekick_answer"),
            ] {
                conn.execute("UPDATE inbox_item SET family=?2 WHERE item_id=?1", [id, family])?;
            }
            conn.execute("UPDATE inbox_item SET dnd_exempt=1 WHERE item_id='ii_exempt'", [])?;
            conn.execute("UPDATE inbox_item SET family='ask_wake' WHERE item_id IN ('ii_question','ii_unanswerable')", [])?;
            conn.execute("UPDATE inbox_item SET source_json='{\"permission_unanswerable\":true}' WHERE item_id='ii_unanswerable'", [])
        }).unwrap();
        let ids = || {
            store
                .diagnostics_stranded_inbox(now - 600_000, now)
                .unwrap()
                .into_iter()
                .map(|row| row.item_id)
                .collect::<Vec<_>>()
        };
        let all = vec![
            "ii_held",
            "ii_flow",
            "ii_exempt",
            "ii_question",
            "ii_completion",
            "ii_sidekick",
            "ii_unanswerable",
            "ii_other",
            "ii_worker",
        ];
        assert_eq!(ids(), all);

        store
            .inbox_dnd_set(&layer, now + 100, now)
            .unwrap()
            .unwrap();
        let mut expected = vec!["ii_exempt"];
        if matches!(layer, DndLayerKey::AgentSelf(_)) {
            expected.extend(["ii_question", "ii_completion", "ii_sidekick"]);
        }
        if layer != DndLayerKey::UserFleet {
            expected.push("ii_other");
        }
        expected.push("ii_worker");
        assert_eq!(
            ids(),
            expected,
            "only scheduler-held items are excluded: {layer:?}"
        );

        let overlapping = DndLayerKey::UserAgent("agent_held".into());
        store
            .inbox_dnd_set(&overlapping, now + 200, now + 1)
            .unwrap()
            .unwrap();
        store.inbox_dnd_commit_expiries(now + 100).unwrap();
        assert!(!ids().iter().any(|id| id == "ii_held"));
        store.inbox_dnd_clear(&overlapping, now + 101).unwrap();
        assert_eq!(ids(), all, "ending DND makes undelivered items count again");
    }
}

/// A head the person put to Sleep keeps its pending wake items: the stranded
/// check leaves out any head with a move-hold claim (person Sleep, a restart
/// window, or a move), whether or not its layer row is present. The same item
/// for a head with no claim is still reported.
#[test]
fn stranded_inbox_ignores_heads_held_by_a_move_hold_claim() {
    use crate::inbox::{DndLayerKey, MoveHoldOwner};

    let store = fresh_store("diagnostics-inbox-move-claims");
    let now = 20_000_000;
    for (agent, session) in [
        ("agent_sleep_claim", "ses_sleep_claim"),
        ("agent_sleep_full", "ses_sleep_full"),
        ("agent_move", "ses_move"),
        ("agent_restart", "ses_restart"),
        ("agent_awake", "ses_awake"),
    ] {
        store
            .register_inbox_test_head(agent, "opencode", session)
            .unwrap();
        seed_inbox_item(
            &store,
            &format!("ii_{agent}"),
            "head",
            agent,
            now - 1_800_000,
        );
    }
    // The person's Sleep as the app sets it: a claim row with no end time plus
    // its move-hold layer. The other held heads carry only the claim row, the
    // state a store shows while a hold is recorded without its layer.
    store
        .inbox_dnd_set_for(
            &DndLayerKey::MoveHold("agent_sleep_full".into()),
            None,
            now,
            MoveHoldOwner::Person,
        )
        .unwrap()
        .unwrap();
    store
        .with_conn(|conn| {
            for (agent, claim, until) in [
                ("agent_sleep_claim", "person", None),
                ("agent_move", "move", None),
                ("agent_restart", "restart", Some(now + 3_600_000)),
            ] {
                conn.execute(
                    "INSERT INTO inbox_move_hold_claim(agent_id,claim,until_ms,created_at_ms)
                     VALUES(?1,?2,?3,?4)",
                    params![agent, claim, until, now],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let rows = store
        .diagnostics_stranded_inbox(now - 600_000, now)
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.item_id.as_str())
            .collect::<Vec<_>>(),
        vec!["ii_agent_awake"],
        "only the head with no move-hold claim is stranded"
    );
}

/// A sleeping head's wake items are held, not stranded — but only while the
/// hold is active. The person's Sleep (an indefinite person claim, its
/// indefinite move-hold layer, and the open move-hold-only episode) and the
/// person's own indefinite Do not disturb keep their items out, while a
/// restart window or DND layer whose deadline already passed counts again
/// even though its rows still block delivery: that hold should have ended.
#[test]
fn stranded_inbox_holds_sleep_but_counts_an_expired_hold() {
    use crate::inbox::{DndLayerKey, MoveHoldOwner};

    let store = fresh_store("diagnostics-inbox-sleep-shape");
    let now = 20_000_000;
    for (agent, session) in [
        ("agent_sleep", "ses_sleep"),
        ("agent_person_dnd", "ses_person_dnd"),
        ("agent_expired_window", "ses_expired_window"),
        ("agent_expired_dnd", "ses_expired_dnd"),
        ("agent_awake", "ses_awake"),
    ] {
        store
            .register_inbox_test_head(agent, "opencode", session)
            .unwrap();
        seed_inbox_item(
            &store,
            &format!("ii_{agent}"),
            "head",
            agent,
            now - 1_800_000,
        );
    }
    // The person's Sleep as the app sets it: a claim row with no end time plus
    // its move-hold layer, which opens a move-hold-only episode.
    store
        .inbox_dnd_set_for(
            &DndLayerKey::MoveHold("agent_sleep".into()),
            None,
            now,
            MoveHoldOwner::Person,
        )
        .unwrap()
        .unwrap();
    // The person's own Do not disturb with no end time, from the trusted app.
    store
        .inbox_dnd_set_for(
            &DndLayerKey::UserAgent("agent_person_dnd".into()),
            None,
            now,
            MoveHoldOwner::Person,
        )
        .unwrap()
        .unwrap();
    // Holds whose deadlines already passed but whose rows still block
    // delivery: their expiry writes never committed. Direct inserts, since the
    // API refuses a deadline in the past.
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO inbox_move_hold_claim(agent_id,claim,until_ms,created_at_ms)
                 VALUES('agent_expired_window','restart',?1,?2)",
                params![now - 1, now - 1_800_000],
            )?;
            conn.execute(
                "INSERT INTO inbox_dnd_layer(layer,agent_id,until_ms,created_at_ms,updated_at_ms)
                 VALUES('move_hold','agent_expired_window',?1,?2,?2)",
                params![now - 1, now - 1_800_000],
            )?;
            conn.execute(
                "INSERT INTO inbox_dnd_layer(layer,agent_id,until_ms,created_at_ms,updated_at_ms)
                 VALUES('user_agent','agent_expired_dnd',?1,?2,?2)",
                params![now - 1, now - 1_800_000],
            )?;
            Ok(())
        })
        .unwrap();
    // The recorded Sleep shape: a person claim with no end, an indefinite
    // layer, and an open move-hold-only episode.
    let shape = store
        .with_read(|conn| {
            let claim: (String, Option<i64>) = conn.query_row(
                "SELECT claim,until_ms FROM inbox_move_hold_claim WHERE agent_id='agent_sleep'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let layer: Option<i64> = conn.query_row(
                "SELECT until_ms FROM inbox_dnd_layer WHERE layer='move_hold' AND agent_id='agent_sleep'",
                [],
                |row| row.get(0),
            )?;
            let episode: (Option<i64>, i64) = conn.query_row(
                "SELECT ended_at_ms,move_hold_only FROM inbox_dnd_interval WHERE agent_id='agent_sleep'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            Ok::<_, rusqlite::Error>((claim, layer, episode))
        })
        .unwrap();
    assert_eq!(
        shape,
        (("person".to_string(), None), None, (None, 1)),
        "the fixture is the reported Sleep shape"
    );
    let rows = store
        .diagnostics_stranded_inbox(now - 600_000, now)
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.item_id.as_str())
            .collect::<Vec<_>>(),
        vec![
            "ii_agent_expired_window",
            "ii_agent_expired_dnd",
            "ii_agent_awake"
        ],
        "Sleep and active person DND hold; an expired hold still counts"
    );
}

/// A busy wait the scheduler recorded carries the head's busy-start clock and
/// the item's deliver-after time, so the stranded check can tell a normal turn
/// wait from a turn that ran too long. A capability block owned by another
/// refusal is left alone: the busy note must not hide it.
#[test]
fn a_busy_note_carries_the_heads_busy_start_clock() {
    use crate::inbox::InboxTarget;
    let store = fresh_store("diagnostics-inbox-busy");
    let now = 20_000_000;
    let busy_since = now - 2_340_000;
    store
        .register_inbox_test_head("agent_busy", "opencode", "ses_busy")
        .unwrap();
    seed_inbox_item(&store, "ii_busy", "head", "agent_busy", now - 1_800_000);
    seed_inbox_item(&store, "ii_caps", "head", "agent_busy", now - 1_800_000);
    let target = InboxTarget::Head("agent_busy".into());
    store
        .inbox_note_head_busy(&target, "boot-1", busy_since, 1, &["ii_busy".into()], now)
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO inbox_claim_block(item_id,kind,capabilities_json,created_at_ms)
                 VALUES('ii_caps','capability','{}',?1)",
                params![now],
            )
        })
        .unwrap();
    // A second pass over the unchanged turn writes nothing but leaves the
    // capability row owned by its own refusal.
    store
        .inbox_note_head_busy(
            &target,
            "boot-1",
            busy_since,
            1,
            &["ii_busy".into(), "ii_caps".into()],
            now + 60_000,
        )
        .unwrap();
    let rows = store
        .diagnostics_stranded_inbox(now - 600_000, now)
        .unwrap();
    let busy = rows
        .iter()
        .find(|row| row.item_id == "ii_busy")
        .expect("the busy item reads back");
    assert_eq!(busy.claim_block_kind.as_deref(), Some("busy"));
    assert_eq!(busy.claim_block_activity_seq, Some(busy_since));
    assert_eq!(busy.deliver_after_ms, 0);
    let caps = rows
        .iter()
        .find(|row| row.item_id == "ii_caps")
        .expect("the capability item reads back");
    assert_eq!(caps.claim_block_kind.as_deref(), Some("capability"));
}

/// A long turn must not hold the store writer on every scheduler pass: once
/// the turn's busy row exists, repeating the note is read-only. A new busy
/// start, the head's next turn, updates the row.
#[test]
fn a_repeated_busy_note_is_read_only_until_a_new_turn_starts() {
    use crate::inbox::InboxTarget;
    let store = fresh_store("diagnostics-inbox-busy-quiet");
    let now = 20_000_000;
    let busy_since = now - 2_340_000;
    store
        .register_inbox_test_head("agent_busy", "opencode", "ses_busy")
        .unwrap();
    seed_inbox_item(&store, "ii_busy", "head", "agent_busy", now - 1_800_000);
    let target = InboxTarget::Head("agent_busy".into());
    let writes = || store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
    let before = writes();
    store
        .inbox_note_head_busy(&target, "boot-1", busy_since, 1, &["ii_busy".into()], now)
        .unwrap();
    assert!(
        writes() - before > 0,
        "the first note of a turn writes its busy row"
    );
    let steady = writes();
    store
        .inbox_note_head_busy(
            &target,
            "boot-1",
            busy_since,
            1,
            &["ii_busy".into()],
            now + 60_000,
        )
        .unwrap();
    assert_eq!(
        writes() - steady,
        0,
        "repeating the same turn writes nothing"
    );
    // Any write to the block table now aborts, so the steady pass must be
    // read-only and never reserve the writer; the row read back below is
    // unchanged.
    store
        .with_conn(|conn| {
            conn.execute_batch("CREATE TEMP TRIGGER busy_note_steady_no_insert BEFORE INSERT ON inbox_claim_block BEGIN SELECT RAISE(ABORT, 'steady busy note must not write'); END; CREATE TEMP TRIGGER busy_note_steady_no_update BEFORE UPDATE ON inbox_claim_block BEGIN SELECT RAISE(ABORT, 'steady busy note must not write'); END; CREATE TEMP TRIGGER busy_note_steady_no_delete BEFORE DELETE ON inbox_claim_block BEGIN SELECT RAISE(ABORT, 'steady busy note must not write'); END;")
        })
        .unwrap();
    store
        .inbox_note_head_busy(
            &target,
            "boot-1",
            busy_since,
            1,
            &["ii_busy".into()],
            now + 120_000,
        )
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER temp.busy_note_steady_no_insert; DROP TRIGGER temp.busy_note_steady_no_update; DROP TRIGGER temp.busy_note_steady_no_delete;")
        })
        .unwrap();
    let row: (String, Option<String>, Option<i64>, i64) = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT kind,boot_id,activity_seq,created_at_ms FROM inbox_claim_block WHERE item_id='ii_busy'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
        })
        .unwrap();
    assert_eq!(
        row,
        (
            "busy".to_string(),
            Some("boot-1".to_string()),
            Some(busy_since),
            now
        ),
        "the steady pass leaves the row untouched"
    );
    let turning = writes();
    store
        .inbox_note_head_busy(
            &target,
            "boot-1",
            busy_since + 1,
            1,
            &["ii_busy".into()],
            now + 120_000,
        )
        .unwrap();
    assert!(writes() - turning > 0, "a new busy start updates the row");
    let seq: Option<i64> = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT activity_seq FROM inbox_claim_block WHERE item_id='ii_busy'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(seq, Some(busy_since + 1));
}

/// A worker item is judged by its task's own state: one for a running task is
/// stranded on a live target, and one for a task that already ended (such as an
/// `ask_auto_resolved` notice for a completed worker) is returned marked as ended, so the
/// finding calls it unretired instead of claiming its target is still live.
#[test]
fn a_worker_item_is_judged_by_its_task_state() {
    let store = fresh_store("diagnostics-inbox-worker");
    let now = 20_000_000;
    seed_pending_launch(&store, "bg_running", now - 3_000_000, "{}");
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE manager_task SET task_state='running',status_snapshot='running'
                 WHERE background_task_id='bg_running'",
                [],
            )
        })
        .unwrap();
    seed_terminal_task(&store, "bg_done", "completed", now - 2_000_000);
    seed_inbox_item(
        &store,
        "ii_running",
        "worker",
        "bg_running",
        now - 1_800_000,
    );
    seed_inbox_item(&store, "ii_done", "worker", "bg_done", now - 1_800_000);
    seed_inbox_item(
        &store,
        "ii_gone",
        "worker",
        "bg_never_existed",
        now - 1_800_000,
    );
    seed_inbox_item(&store, "ii_future", "worker", "bg_running", now - 1_800_000);
    store.with_conn(|conn| {
        conn.execute(
            "UPDATE inbox_item SET deliver_after_ms=?1 WHERE item_id IN ('ii_future','ii_done','ii_gone')",
            [now + 1],
        )
    }).unwrap();
    let rows = store
        .diagnostics_stranded_inbox(now - 600_000, now)
        .unwrap();
    let judged = rows
        .iter()
        .map(|row| (row.item_id.as_str(), row.target_ended))
        .collect::<Vec<_>>();
    assert_eq!(
        judged,
        vec![("ii_running", false), ("ii_done", true), ("ii_gone", true)],
        "a running worker's item is stranded; a finished or missing worker's is unretired"
    );
    // The same item, when its worker ended moments ago: retiring it is still to come.
    for (completed_at, reported) in [(now - 600_000, true), (now - 599_999, false)] {
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE manager_task SET completed_at=?1,finalized_at=NULL
                     WHERE background_task_id='bg_done'",
                    [completed_at],
                )
            })
            .unwrap();
        let rows = store
            .diagnostics_stranded_inbox(now - 600_000, now)
            .unwrap();
        assert_eq!(
            rows.iter().any(|row| row.item_id == "ii_done"),
            reported,
            "{completed_at}"
        );
    }
}

/// A worker's finished build reaches it at its next step, and one long tool call can keep it
/// from taking one. The runner's word that it holds the send belongs to the item, too.
#[test]
fn a_stranded_item_names_when_the_runner_last_confirmed_an_open_send_to_its_worker() {
    let store = fresh_store("diagnostics-inbox-worker-confirmed");
    let now = 20_000_000;
    seed_pending_launch(&store, "bg_working", now - 3_000_000, "{}");
    seed_inbox_item(&store, "ii_build", "worker", "bg_working", now - 1_800_000);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE manager_task SET task_state='running',status_snapshot='running'
                 WHERE background_task_id='bg_working'",
                [],
            )?;
            conn.execute(
                "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,
                     adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms,
                     sending_at_ms,last_report_ms)
                 VALUES('inbox-build','inbox-build','worker','bg_working','wake','broca','{}',1,
                     'steer_idle_start','sending',1,1,?1)",
                [now - 20_000],
            )
        })
        .unwrap();
    let confirmed: Vec<_> = store
        .diagnostics_stranded_inbox(now - 600_000, now)
        .unwrap()
        .into_iter()
        .map(|row| (row.item_id, row.runner_confirmed_ms))
        .collect();
    assert_eq!(confirmed, [("ii_build".to_owned(), Some(now - 20_000))]);
}

/// A paused worker's items wait for its resume by design, so they are not
/// stranded; once the owner resumes the worker, a still-undelivered item is.
#[test]
fn stranded_inbox_ignores_a_paused_workers_items_until_resume() {
    let store = fresh_store("diagnostics-inbox-paused");
    let now = 20_000_000;
    seed_pending_launch(&store, "bg_paused", now - 3_000_000, "{}");
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE manager_task SET task_state='running',status_snapshot='running'
                 WHERE background_task_id='bg_paused'",
                [],
            )?;
            conn.execute(
                "INSERT INTO manager_task_pause(background_task_id,paused_by,paused_at,reason)
                 VALUES('bg_paused','head-session',?1,'waiting on the user')",
                [now - 2_000_000],
            )
        })
        .unwrap();
    seed_inbox_item(&store, "ii_paused", "worker", "bg_paused", now - 1_800_000);
    assert!(
        store
            .diagnostics_stranded_inbox(now - 600_000, now)
            .unwrap()
            .is_empty(),
        "a paused worker's item waits for resume, not stranded"
    );
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE manager_task_pause SET resumed_at=?1 WHERE background_task_id='bg_paused'",
                [now - 1_000_000],
            )
        })
        .unwrap();
    let rows = store
        .diagnostics_stranded_inbox(now - 600_000, now)
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.item_id.as_str())
            .collect::<Vec<_>>(),
        ["ii_paused"],
        "after resume the undelivered item is stranded again"
    );
}

/// A worker whose account has no room can't take its items until the account does.
#[test]
fn stranded_inbox_ignores_a_workers_items_while_its_account_has_no_room() {
    let store = fresh_store("diagnostics-inbox-quota");
    let now = 20_000_000;
    seed_pending_launch(&store, "bg_quota", now - 3_000_000, "{}");
    seed_inbox_item(&store, "ii_quota", "worker", "bg_quota", now - 1_800_000);
    for (retry_at, stranded) in [(now + 60_000, 0), (now - 60_000, 0), (now - 1_000_000, 1)] {
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE manager_task SET task_state='running',status_snapshot='running',
                       progress_json=json_object('brocaQuotaExhausted',
                         json_object('run','run-1','routingWait',json_object('retry_at',?1)))
                     WHERE background_task_id='bg_quota'",
                    [retry_at],
                )
            })
            .unwrap();
        let rows = store
            .diagnostics_stranded_inbox(now - 600_000, now)
            .unwrap();
        assert_eq!(rows.len(), stranded, "recheck at {retry_at}, now {now}");
    }
}

/// A queued launch past the caller's floor is found with its model and position
/// among the other pending launches of that model.
#[test]
fn a_queued_launch_reports_its_model_and_position() {
    let store = fresh_store("diagnostics-queue");
    let now = 40_000_000;
    let model = r#"{"providerID":"anthropic","modelID":"claude"}"#;
    seed_pending_launch(&store, "bg_first", now - 900_000, model);
    seed_pending_launch(&store, "bg_second", now - 700_000, model);
    seed_pending_launch(&store, "bg_young", now - 60_000, model);
    let rows = store.diagnostics_queued_launches(now - 600_000).unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.task_id.as_str())
            .collect::<Vec<_>>(),
        vec!["bg_first", "bg_second"]
    );
    assert_eq!(rows[0].position, 1);
    assert_eq!(rows[1].position, 2);
}

/// Terminal tasks come back with the reason recorded, so the module can tell a
/// machinery failure from a code failure.
#[test]
fn terminal_tasks_carry_their_reason_for_classification() {
    let store = fresh_store("diagnostics-terminal");
    let now = 50_000_000;
    seed_terminal_task(&store, "bg_crashed", "crashed", now - 1_000);
    seed_terminal_task(&store, "bg_done", "completed", now - 2_000);
    let rows = store.diagnostics_terminal_tasks(now - 60_000).unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows
        .iter()
        .any(|row| row.task_id == "bg_crashed" && row.terminal_reason == "crashed"));
}

/// A contract-stall ask names its worker in the request id, so the read answers by
/// task, and a closed ask no longer counts.
#[test]
fn a_contract_stall_ask_is_found_by_its_task() {
    let store = fresh_store("diagnostics-stall-ask");
    let now = 60_000_000;
    seed_open_ask(&store, "contract-stall-bg_stalled-r1000-n2000", now, None);
    seed_open_ask(&store, "contract-stall-bgXother-r1000-n2000", now, None);
    seed_open_ask(&store, "contract-stall-bg_other-s1000-n2000", now, None);
    seed_open_ask(
        &store,
        "contract-stall-bg_closed-r1000-n2000",
        now,
        Some(now),
    );
    assert!(store.diagnostics_contract_stall_ask("bg_stalled").unwrap());
    assert!(!store.diagnostics_contract_stall_ask("bg_closed").unwrap());
    assert!(!store.diagnostics_contract_stall_ask("bg_other").unwrap());
}

fn seed_seat_attempt(
    store: &AlfonsoCoreStore,
    attempt_id: &str,
    consult_id: &str,
    reply_error: Option<&str>,
    usage_json: Option<&str>,
    route_key: Option<&str>,
    settled_at: i64,
) {
    use prefrontal_core::consult::store::ConsultStore;
    use prefrontal_core::consult::transitions::AttemptTrigger;
    use prefrontal_core::consult::types::{
        ConsultCasOutcome, ConsultPhase, CreateConsultInput, PrepareLlmAttemptInput,
    };

    let identity =
        crate::ProjectIdentitySnapshot::new("/fixture", format!("pj-{consult_id}"), false, None)
            .expect("a valid identity");
    store
        .create_consult_fire(
            &CreateConsultInput {
                consult_id: consult_id.into(),
                caller_kind: "test".into(),
                caller_session: None,
                caller_directory: "/fixture".into(),
                prompt_json: "{}".into(),
                panel_context: None,
                resolved_scope_json: "{}".into(),
                roster_json: "[]".into(),
                selection_mode: "roster".into(),
                effective_config_json: None,
                available_models_json: "[]".into(),
                exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(),
                caller_provider_id: String::new(),
                evidence_head_sha: String::new(),
                evidence_ref: None,
                evidence_includes_json: "[]".into(),
                spec_draft_snapshot: None,
            },
            &identity,
            None,
            &Default::default(),
            settled_at - 100,
        )
        .expect("the consult is created");
    // A seat runs inside a live phase: create in Classify, move to Gather, then
    // prepare, exactly as the drive would.
    let moved = store
        .transition_consult(
            consult_id,
            ConsultPhase::Classify,
            0,
            ConsultPhase::Gather,
            -1,
            settled_at - 80,
        )
        .expect("the phase change is legal");
    assert!(
        matches!(moved, ConsultCasOutcome::Applied { .. }),
        "the consult must leave Classify"
    );
    store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: attempt_id.into(),
                consult_id: consult_id.into(),
                phase: ConsultPhase::Gather,
                round: -1,
                subject_key: "seat".into(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                send_payload_json: "{}".into(),
                payload_digest: prefrontal_core::consult::evidence::payload_digest("{}")
                    .expect("the frozen payload digests"),
                registry_context_json: route_key.map(|key| json!({"routeKey": key}).to_string()),
                session_id: "ses_seat".into(),
                send_id: format!("send-{attempt_id}"),
                next_action_at: settled_at,
            },
            settled_at - 100,
        )
        .expect("the attempt is prepared");
    if let Some(usage) = usage_json {
        store
            .record_attempt_usage(attempt_id, Some(usage), settled_at - 50)
            .expect("usage is recorded");
    }
    if let Some(error) = reply_error {
        // A seat that reached the provider and was rejected: acknowledge the send so
        // the attempt is live, then record the rejection that ended it.
        store
            .transition_llm_attempt(
                attempt_id,
                AttemptTrigger::SendAcknowledged,
                settled_at - 40,
            )
            .expect("the send is acknowledged");
        store
            .reject_llm_attempt_reply(attempt_id, error, None, settled_at)
            .expect("the rejection terminalizes the attempt");
    }
}

fn seed_effect(
    store: &AlfonsoCoreStore,
    effect_id: &str,
    effect_type: &str,
    status: &str,
    reconcile_deadline: Option<i64>,
    created_at: i64,
) {
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO effect_intent (effect_id, effect_type, owner_provider,
                    intent_epoch, payload_json, status, reconcile_deadline, created_at)
                 VALUES (?1, ?2, 'prov', 1, '{}', ?3, ?4, ?5)",
                params![
                    effect_id,
                    effect_type,
                    status,
                    reconcile_deadline,
                    created_at
                ],
            )
        })
        .unwrap();
}

fn seed_inbox_item(
    store: &AlfonsoCoreStore,
    item_id: &str,
    target_kind: &str,
    target_id: &str,
    created_at_ms: i64,
) {
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO inbox_item (item_id, principal, delegated_source, target_kind,
                    target_id, family, idempotency_key, notice_json, attention,
                    deliver_after_ms, state, created_at_ms)
                 VALUES (?1, 'reserved:prefrontal-core', 'ask_answer', ?2, ?3, 'ask_answer',
                    ?4, '{}', 'wake', 0, 'pending', ?5)",
                params![
                    item_id,
                    target_kind,
                    target_id,
                    format!("key-{item_id}"),
                    created_at_ms
                ],
            )
        })
        .unwrap();
}

fn seed_pending_launch(store: &AlfonsoCoreStore, task_id: &str, queued_at: i64, model_json: &str) {
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO manager_task (background_task_id, status_snapshot, task_state,
                    recovery_state, queued_at, model_json, parent_session_id, time_created,
                    time_updated)
                 VALUES (?1, 'pending', 'pending', 'live', ?2, ?3, 'ses_parent', ?2, ?2)",
                params![task_id, queued_at, model_json],
            )
        })
        .unwrap();
}

fn seed_terminal_task(store: &AlfonsoCoreStore, task_id: &str, reason: &str, completed_at: i64) {
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO manager_task (background_task_id, status_snapshot, task_state,
                    recovery_state, terminal_reason, completed_at, model_json, time_created,
                    time_updated)
                 VALUES (?1, 'error', 'error', 'terminal', ?2, ?3,
                    '{\"providerID\":\"anthropic\",\"modelID\":\"claude\"}', ?4, ?3)",
                params![task_id, reason, completed_at, completed_at - 1_000],
            )
        })
        .unwrap();
}

fn seed_open_ask(
    store: &AlfonsoCoreStore,
    request_id: &str,
    asked_at: i64,
    answered_at: Option<i64>,
) {
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO ask_requests (request_id, recipient_kind, asker_session_id,
                    question, asked_at, answered_at, blocking)
                 VALUES (?1, 'parent_session', 'ses_worker', 'continue?', ?2, ?3, 1)",
                params![request_id, asked_at, answered_at],
            )
        })
        .unwrap();
}

/// A hired head has its own inbox, so an undelivered item for a live hired
/// head is stranded like one for a project head.
#[test]
fn a_stranded_item_for_a_live_hired_head_is_reported() {
    let store = fresh_store("diagnostics-inbox-hiree");
    let now = 20_000_000;
    store
        .register_inbox_test_head("agent_hired", "opencode", "ses_hired")
        .unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET role='hiree' WHERE agent_id='agent_hired'",
                [],
            )
        })
        .unwrap();
    seed_inbox_item(&store, "ii_hired", "head", "agent_hired", now - 1_800_000);
    let rows = store
        .diagnostics_stranded_inbox(now - 600_000, now)
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.item_id.as_str())
            .collect::<Vec<_>>(),
        vec!["ii_hired"],
        "an item for a live hired head is not reported as stranded"
    );
}

/// The regular retention pass keeps the user page's promise: excerpts from chats go
/// after seven days, also when nobody asks for another diagnosis.
#[test]
fn tool_dump_excerpts_go_after_seven_days_without_another_scan() {
    const DAY: i64 = 24 * 60 * 60 * 1_000;
    let store = fresh_store("diagnostics-excerpt-retention");
    let now = 100 * DAY;
    let hit = |event_id: &str, time_ms| ToolDumpHit {
        event_id: event_id.into(),
        tool: "inbox".into(),
        session_id: "s".into(),
        time_ms,
        excerpt: "private words".into(),
    };
    let hits = [
        hit("old", now - 7 * DAY - 1),
        hit("last day", now - 7 * DAY),
    ];
    store
        .diagnostics_save_tool_scan("fixture", "{}", &hits, 0, false)
        .unwrap();

    assert_eq!(store.prune_tool_dump_excerpts(now).unwrap(), 1);
    let kept = store.diagnostics_tool_dumps(0).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].event_id, "last day");
    assert_eq!(store.prune_tool_dump_excerpts(now).unwrap(), 0);
}
