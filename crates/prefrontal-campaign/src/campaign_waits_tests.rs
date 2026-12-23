use super::*;
use prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use rusqlite::params;

const SINCE: i64 = 10_000;
const NOW: i64 = SINCE + STALL_AFTER_MS + 10_000;
const STALLED: &str = "ct_stalled";

fn store(name: &str) -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new(name);
    let store = open_migrated_for_tests(&dev_descriptor(
        name,
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .register_inbox_test_head("head", "opencode", "ses_owner")
        .unwrap();
    (scratch, store)
}

fn seed(store: &AlfonsoCoreStore, id: &str, updated_at: i64) {
    SpecCampaignFixture {
        campaign_id: id.into(),
        caller_kind: "task".into(),
        caller_session: Some("ses_owner".into()),
        caller_directory: "/tmp/project".into(),
        prompt_json: "{}".into(),
        resolved_scope_json: "{}".into(),
        roster_json: "[]".into(),
        selection_mode: "roster".into(),
        effective_config_json: None,
        available_models_json: "[]".into(),
        exclude_route_keys_json: "[]".into(),
        subscription_keys_json: "[]".into(),
        caller_provider_id: "provider".into(),
        panel_context: None,
        caller_harness: None,
        caller_identity: None,
    }
    .seed(store, updated_at)
    .unwrap();
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE consult SET phase='fanout', updated_at=?2 WHERE consult_id=?1",
                params![id, updated_at],
            )?;
            conn.execute(
                "UPDATE campaign SET phase='fanout' WHERE campaign_id=?1",
                [id],
            )?;
            conn.execute(
                "DELETE FROM work_owner WHERE kind='consult' AND id=?1",
                [id],
            )?;
            Ok(())
        })
        .unwrap();
}

fn assert_only_real_stall_notified(store: &AlfonsoCoreStore) {
    assert_eq!(send_stall_notices(store, NOW), Ok(1));
    let notices = store
        .with_board_write_for_test(|conn| {
            conn.prepare("SELECT consult_id, outcome FROM consult_stall_notice")?
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(notices, [(STALLED.to_string(), "inserted".to_string())]);
}

#[test]
fn owner_parked_campaigns_do_not_fill_the_stall_sweep_window() {
    let (_scratch, store) = store("stall-sweep-owner-parks");
    for i in 0..501 {
        seed(&store, &format!("ct_parked_{i:03}"), SINCE);
    }
    store
        .with_board_write_for_test(|conn| {
            conn.execute_batch(
                "UPDATE campaign SET holding_reason='escalation_parked', round_cursor=1;
                 INSERT INTO spec_decision
                     (campaign_id, round_index, seq, kind, edition, trajectory_json,
                      chair_supply_ids_json, payload_text, actor, created_at_ms)
                 SELECT campaign_id, 0, 0, 'owner_answer', '1234567890123456', '[]',
                        '[]', '{\"decision\":\"park\"}', 'campaign_owner', updated_at FROM campaign;
                 INSERT INTO ask_requests
                     (request_id, recipient_kind, asker_session_id, task_id, parent_session_id,
                      question, asked_at, answered_at, answer)
                 SELECT 'owner-loop-' || campaign_id || '-r0', 'parent_session', campaign_id,
                        campaign_id, 'ses_owner', 'Continue?', updated_at, updated_at, 'park'
                 FROM campaign;",
            )
        })
        .unwrap();
    seed(&store, STALLED, SINCE + 1);
    // Expiry can leave the same holding reason without an owner answer.
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE campaign SET holding_reason='escalation_parked', round_cursor=1 WHERE campaign_id=?1",
                [STALLED],
            )
        })
        .unwrap();

    assert_only_real_stall_notified(&store);
}

#[test]
fn unreadable_campaign_does_not_stop_the_next_consult_stall_notice() {
    let (_scratch, store) = store("stall-sweep-unreadable-campaign");
    let unreadable = "ct_unreadable";
    seed(&store, unreadable, SINCE);
    seed(&store, STALLED, SINCE + 1);
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE campaign SET phase='plan' WHERE campaign_id=?1",
                [unreadable],
            )
        })
        .unwrap();
    assert!(
        store.get_campaign(unreadable).is_err(),
        "legacy plan phase cannot decode"
    );
    let candidates = store
        .stalled_consults(NOW, NOW - STALL_AFTER_MS, STALL_SWEEP_LIMIT)
        .unwrap();
    assert_eq!(candidates[0].consult_id, unreadable);

    assert_only_real_stall_notified(&store);
}
