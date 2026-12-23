//! Operational-family cutover: unfinished legacy units are adopted once;
//! completed history never becomes a new delivery when a read cursor lags.

use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::json;
use std::sync::Arc;

const NOW: i64 = 1_000_000;

struct Fixture {
    _dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
}
impl Fixture {
    fn new(harness: &str) -> Self {
        let dir = ScratchDir::new("inbox-group-f");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "inbox-group-f",
                dir.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        store
            .register_inbox_test_head("head", harness, "session")
            .unwrap();
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        prefrontal_core_store::bus_peer::register_functions(&conn).unwrap();
        conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,substrate,task_state,status_snapshot,recovery_state,session_id,started_at,row_version,owner_provider_id,parent_provider_id,time_created,time_updated) VALUES('worker','session','/test','test','broca','running','running','active','worker-session',100,1,'substrate:broca','provider',1,1)",[]).unwrap();
        Self {
            _dir: dir,
            store,
            conn,
        }
    }
    fn items(&self) -> Vec<InboxItem> {
        self.conn
            .prepare("SELECT item_id FROM inbox_item ORDER BY insert_seq")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|id| self.store.inbox_get(&id.unwrap()).unwrap().unwrap())
            .collect()
    }
    fn effect(&self, key: &str, status: &str, mut payload: serde_json::Value) {
        if let Some(parts) = payload
            .get_mut("parts")
            .and_then(serde_json::Value::as_array_mut)
        {
            for part in parts {
                if let Some(text) = part["text"]
                    .as_str()
                    .filter(|text| !text.starts_with("<system-reminder>"))
                {
                    part["text"] = json!(format!("<system-reminder>\n{text}\n</system-reminder>"));
                }
            }
        }
        self.conn.execute("INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,created_at) VALUES(?1,CASE WHEN ?1 LIKE 'board-rung2-%' OR ?1 LIKE 'reasoning-stop-%' OR ?1 LIKE 'notify-spec-%' OR ?1 LIKE 'notify-consult-%' THEN NULL ELSE 'worker' END,CASE WHEN ?1 LIKE 'undeclared-idle-finalize-%' OR ?1 LIKE 'board-rung2-%' OR ?1 LIKE 'reasoning-stop-%' THEN 'prompt_session' ELSE 'notify_parent' END,CASE WHEN ?1 LIKE 'undeclared-idle-finalize-%' THEN 'worker-session' ELSE 'session' END,CASE WHEN ?1 LIKE 'undeclared-idle-finalize-%' THEN 'substrate:broca' ELSE 'provider' END,1,CASE WHEN ?1 LIKE 'undeclared-idle-finalize-%' THEN 'in_process' ELSE 'live_server' END,?2,?3,500)",params![key,payload.to_string(),status]).unwrap();
        if key.starts_with("slot-prompt-refused-") {
            self.conn
                .execute(
                    "UPDATE manager_task SET last_error=?1 WHERE background_task_id='worker'",
                    [legacy_payload_text(&payload.to_string())],
                )
                .unwrap();
        }
    }
    fn claim(&self, ids: Vec<String>) -> ClaimedInbox {
        match self
            .store
            .inbox_claim(&InboxClaim {
                target: InboxTarget::Head("head".into()),
                candidate_ids: ids,
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: NOW,
            })
            .unwrap()
        {
            ClaimReply::Claimed(c) => c,
            other => panic!(
                "expected claim: {other:?}; items={:?}; worker={:?}",
                self.items(),
                self.store.get_task("worker")
            ),
        }
    }
}

/// Persist the old claim's exact durable shape without retaining its planner:
/// the effect owns a frozen payload and each linked fire is stamped delivered
/// and acked together. These stamps alone are not a host delivery receipt.
pub(super) fn legacy_claim(
    conn: &Connection,
    input: &prefrontal_core_store::wake_delivery::ClaimWakeDeliveryInput,
) {
    let tx = conn.unchecked_transaction().unwrap();
    tx.execute("INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,next_reconcile_at,created_at) VALUES(?1,NULL,'prompt_session',?2,?3,?4,?5,?6,'sent_pending',?7,?8)",params![input.effect_id,input.target_session,input.owner_provider,input.intent_epoch,input.transport,input.payload_json,input.claimed_at+30_000,input.claimed_at]).unwrap();
    for fire in &input.fire_ids {
        assert_eq!(tx.execute("UPDATE wake_fire SET delivered_at=?2,acked_at=?2,effect_id=?3,payload_hash=?4,last_delivery_skip_reason=NULL,last_delivery_skip_at=NULL WHERE fire_id=?1 AND delivered_at IS NULL AND acked_at IS NULL AND superseded_at IS NULL",params![fire,input.claimed_at,input.effect_id,input.payload_hash]).unwrap(),1);
    }
    tx.commit().unwrap();
}

#[test]
fn every_effect_family_is_adopted_once_and_custody_follows_legacy_settlement() {
    let cases = [
        (
            "worker-stall-worker-100-1",
            "worker_stall_notice",
            json!({"worker_stall":["silent"]}),
        ),
        ("revival-generation-worker-100", "revival_notice", json!({})),
        (
            "slot-prompt-refused-attempt",
            "launch_refusal_notice",
            json!({}),
        ),
        (
            "broca-notice-worker-100",
            "broca_worker_notice",
            json!({"broca_notice":"interrupted"}),
        ),
        (
            "undeclared-idle-finalize-worker-100",
            "worker_finalize_nudge",
            json!({}),
        ),
        (
            "undelivered-notice-old",
            "undelivered_notice_followup",
            json!({}),
        ),
        ("board-rung2-session-1", "board_correction_nudge", json!({})),
        ("reasoning-stop-message", "reasoning_stop_nudge", json!({})),
        (
            "worktree-kept-worker",
            "worktree_retention_notice",
            json!({}),
        ),
        (
            "notify-spec-campaign-r1",
            "spec_caller_notice",
            json!({"campaign_id":"campaign"}),
        ),
    ];
    for harness in ["opencode", "pi"] {
        let f = Fixture::new(harness);
        for (key, _, mut payload) in cases.clone() {
            payload["parts"] = json!([{"type":"text","text":format!("legacy {key}")}]);
            f.effect(key, "sent_pending", payload);
        }
        assert_eq!(
            f.store.inbox_adopt_group_f(NOW).unwrap().adopted,
            cases.len()
        );
        assert_eq!(f.store.inbox_adopt_group_f(NOW + 1).unwrap().adopted, 0);
        for (key, family, _) in &cases {
            let item = f.items().into_iter().find(|i| i.family == *family).unwrap();
            assert_eq!(item.state, ItemState::Unconfirmed);
            assert_eq!(item.legacy_effect_id.as_deref(), Some(*key));
        }
        f.conn
            .execute(
                "UPDATE effect_intent SET status='completed',settled_at=?1",
                [NOW + 2],
            )
            .unwrap();
        f.store.inbox_reconcile_adopted_group_a(NOW + 3).unwrap();
        assert!(f.items().iter().all(|i| i.state == ItemState::Landed));
        assert!(f.items().iter().all(|i| i.notice_state == "named"));
    }
}

#[test]
fn delivered_history_with_a_lagging_cursor_never_replays_on_first_delivery() {
    for harness in ["opencode", "pi"] {
        let f = Fixture::new(harness);
        let tx = f.conn.unchecked_transaction().unwrap();
        for n in 0..2_000 {
            tx.execute("INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,settled_at,created_at) VALUES(?1,'notify_parent','session','provider',1,?2,'completed',20,10)",params![format!("slot-prompt-refused-old-{n}"),json!({"parts":[{"type":"text","text":"old delivered history"}]}).to_string()]).unwrap();
        }
        tx.commit().unwrap();
        for n in 0..3 {
            f.effect(
                &format!("slot-prompt-refused-unseen-{n}"),
                "not_sent",
                json!({"parts":[{"type":"text","text":format!("never delivered {n}")}]}),
            );
        }
        assert_eq!(f.store.inbox_adopt_group_f(NOW).unwrap().adopted, 3);
        let items = f.items();
        // Refusals for one task deliberately replace the old pending edition.
        let pending = items
            .iter()
            .filter(|i| i.state == ItemState::Pending)
            .map(|i| i.item_id.clone())
            .collect();
        let claimed = f.claim(pending);
        assert!(claimed
            .items
            .iter()
            .all(|i| !serde_json::to_string(&i.notice)
                .unwrap()
                .contains("old delivered history")));
        assert!(claimed
            .items
            .iter()
            .all(|i| serde_json::to_string(&i.notice)
                .unwrap()
                .contains("never delivered")));
        assert_eq!(items.len(), 3, "completed history is not adopted at all");
    }
}

#[test]
fn newly_registered_default_heads_can_pull_a_counted_only_body_on_both_hosts() {
    use prefrontal_core_module::{
        forwarding_provider::{answer_catalog, ServedTools},
        inbox::{family_a::CoreTemplates, tools::*},
    };
    let catalog = answer_catalog(&json!({}), &ServedTools::from_catalog_modules(&[])).unwrap();
    let catalogs = std::collections::BTreeMap::from([(prefrontal_core::MODULE_ID.into(), catalog)]);
    let granted = prefrontal_core_module::head_tools::granted_tools(&catalogs, &json!({})).unwrap();
    for tool in TOOL_NAMES {
        assert!(
            granted.iter().any(|entry| entry["name"] == tool),
            "{tool} not granted by the real default catalog"
        );
    }
    for harness in ["opencode", "pi"] {
        let f = Fixture::new(harness);
        let outcome = f
            .store
            .inbox_group_f_notice(
                "worktree_retention_notice",
                "worktree-kept-worker",
                Some("worker"),
                "session",
                &json!({"parts":[{"type":"text","text":"counted-only full source body"}]}),
                NOW,
            )
            .unwrap();
        let CoreNoticeOutcome::Inserted { item_id, .. } = outcome else {
            panic!("notice refused");
        };
        f.conn.execute("UPDATE inbox_item SET state='landed',landing_kind='summary',terminal_at_ms=?2 WHERE item_id=?1",params![item_id,NOW]).unwrap();
        let templates = CoreTemplates::new(Arc::clone(&f.store));
        let tools = InboxTools::new(f.store.as_ref(), &templates, GROUP_F_FAMILIES);
        let body = tools
            .call(
                &InboxToolRoute {
                    session: "session",
                    worker_route: false,
                },
                INBOX,
                &json!({"action":"read","item_id":item_id}),
                NOW + 1,
            )
            .unwrap();
        assert!(
            body.to_string().contains("counted-only full source body"),
            "{harness}: {body}"
        );
        assert_eq!(
            f.store.inbox_get(&item_id).unwrap().unwrap().read_at_ms,
            Some(NOW + 1)
        );
    }
}

#[tokio::test]
async fn operational_notices_land_and_only_corrections_expire_after_a_newer_head_turn() {
    super::inbox_head::deliver_group_f_notices_on_both_heads().await;
}

#[test]
fn pi_not_sent_custody_and_a_parked_hold_without_an_effect_are_each_adopted_once() {
    let f = Fixture::new("pi");
    f.effect(
        "slot-prompt-refused-custody",
        "not_sent",
        json!({"parts":[{"type":"text","text":"in Pi custody"}]}),
    );
    f.conn.execute("UPDATE effect_intent SET transport='pi_plugin',owner_provider='pi-plugin:session' WHERE effect_id='slot-prompt-refused-custody'",[]).unwrap();
    f.conn.execute("UPDATE manager_task SET task_state='detached_running',recovery_state='detached',progress_json=?1 WHERE background_task_id='worker'",[json!({"hostCrashHold":{"noticeId":"host-crash-worker-run-1","noticeKind":"host_crash","runStartedAt":100,"runId":"run-1","message":"Worker parked.","evidence":"host reboot"}}).to_string()]).unwrap();
    assert_eq!(f.store.inbox_adopt_group_f(NOW).unwrap().adopted, 2);
    assert_eq!(f.store.inbox_adopt_group_f(NOW + 1).unwrap().adopted, 0);
    let items = f.items();
    let custody = items
        .iter()
        .find(|i| i.family == "launch_refusal_notice")
        .unwrap();
    assert_eq!(custody.state, ItemState::Unconfirmed);
    assert_eq!(
        f.conn
            .query_row::<String, _, _>(
                "SELECT status FROM effect_intent WHERE effect_id='slot-prompt-refused-custody'",
                [],
                |r| r.get(0)
            )
            .unwrap(),
        "not_sent"
    );
    let parked = items
        .iter()
        .find(|i| i.family == "broca_worker_notice")
        .unwrap();
    assert_eq!(parked.state, ItemState::Pending);
    assert!(serde_json::to_string(&parked.notice)
        .unwrap()
        .contains("Worker parked."));
    f.conn.execute("UPDATE effect_intent SET status='superseded' WHERE effect_id='slot-prompt-refused-custody'",[]).unwrap();
    f.store.inbox_reconcile_adopted_group_a(NOW + 2).unwrap();
    assert_eq!(
        f.store.inbox_get(&custody.item_id).unwrap().unwrap().state,
        ItemState::Pending
    );
}

#[test]
fn operational_adoption_queries_seek_open_work_and_source_identity_indexes() {
    let f = Fixture::new("opencode");
    for (sql,parameters,expected) in [
        (GROUP_F_EFFECTS_SQL,Vec::<&dyn rusqlite::ToSql>::new(),"effect_intent_group_f_open"),
        (GROUP_F_HOLDS_SQL,vec![&"" as &dyn rusqlite::ToSql],"manager_task_group_f_hold"),
        ("SELECT item_id FROM inbox_item WHERE json_extract(source_json,'$.key')=?1 AND family=?2",vec![&"source",&"worker_stall_notice"],"inbox_item_source_key"),
    ] {
        let plan=f.conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap().query_map(parameters.as_slice(),|r|r.get::<_,String>(3)).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap().join("\n");
        assert!(plan.contains(expected),"{expected}: {plan}");
    }
}

#[test]
fn a_failed_inbox_insert_rolls_back_the_park_transition_and_nudge_budget() {
    let f = Fixture::new("opencode");
    f.conn.execute_batch("CREATE TRIGGER refuse_test_notice BEFORE INSERT ON inbox_item BEGIN SELECT RAISE(ABORT,'test insert failed'); END;").unwrap();
    assert!(f
        .store
        .inbox_park_interrupted_worker(
            "worker",
            1,
            "{}",
            "host crashed",
            "host-crash-worker-run",
            "session",
            &json!({"broca_notice":"host_crash","parts":[{"type":"text","text":"parked"}]}),
            NOW
        )
        .is_err());
    assert_eq!(
        f.conn
            .query_row::<String, _, _>(
                "SELECT task_state FROM manager_task WHERE background_task_id='worker'",
                [],
                |r| r.get(0)
            )
            .unwrap(),
        "running"
    );
    assert!(f.store.inbox_group_f_notice("worker_finalize_nudge","undeclared-idle-finalize-worker-message",Some("worker"),"worker-session",&json!({"message_id":"message","max_nudges":3,"parts":[{"type":"text","text":"declare your result"}]}),NOW).is_err());
    assert_eq!(f.conn.query_row::<Option<i64>,_,_>("SELECT json_extract(progress_json,'$.undeclaredIdleFinalize.nudgeCount') FROM manager_task WHERE background_task_id='worker'",[],|r|r.get(0)).unwrap(),None);
}

#[test]
fn a_new_head_turn_after_bytes_commit_prevents_a_stale_correction_from_sending() {
    use sha2::{Digest, Sha256};
    let f = Fixture::new("opencode");
    let CoreNoticeOutcome::Inserted { item_id, .. } = f
        .store
        .inbox_group_f_notice(
            "board_correction_nudge",
            "correction-ready",
            None,
            "session",
            &json!({"parts":[{"type":"text","text":"correction"}]}),
            NOW,
        )
        .unwrap()
    else {
        panic!("post refused");
    };
    let claimed = f.claim(vec![item_id.clone()]);
    let bytes = b"correction".to_vec();
    assert_eq!(
        f.store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: claimed.attempt.attempt_id.clone(),
                members: vec![RenderedMember {
                    item_id: item_id.clone(),
                    kept: true,
                    render_failed: false,
                    counted_only: false
                }],
                bytes_hash: format!("{:x}", Sha256::digest(&bytes)),
                bytes,
                wire_request: json!({}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: NOW + 1
            })
            .unwrap(),
        BytesReply::Ready
    );
    f.store
        .inbox_note_correction_turn(
            &InboxTarget::Head("head".into()),
            "boot",
            NOW + 2,
            1,
            NOW + 2,
        )
        .unwrap();
    assert!(!f
        .store
        .inbox_mark_sending(&claimed.attempt.attempt_id, NOW + 3)
        .unwrap());
    assert_eq!(
        f.store
            .inbox_get(&item_id)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("obsolete")
    );
    assert_eq!(
        f.conn
            .query_row::<i64, _, _>("SELECT count(*) FROM effect_intent", [], |r| r.get(0))
            .unwrap(),
        0
    );
}

#[test]
fn finalize_nudge_budget_is_committed_once_with_each_new_message_item() {
    let f = Fixture::new("opencode");
    for n in 0..3 {
        let key = format!("undeclared-idle-finalize-worker-message-{n}");
        let payload = json!({"message_id":format!("message-{n}"),"max_nudges":3,"worker_run":100,"parts":[{"type":"text","text":"declare your result"}]});
        for _ in 0..2 {
            assert!(matches!(
                f.store
                    .inbox_group_f_notice(
                        "worker_finalize_nudge",
                        &key,
                        Some("worker"),
                        "worker-session",
                        &payload,
                        NOW + n
                    )
                    .unwrap(),
                CoreNoticeOutcome::Inserted { .. }
            ));
        }
    }
    assert!(matches!(f.store.inbox_group_f_notice("worker_finalize_nudge","undeclared-idle-finalize-worker-fourth",Some("worker"),"worker-session",&json!({"message_id":"fourth","max_nudges":3,"worker_run":100,"parts":[{"type":"text","text":"declare your result"}]}),NOW+3).unwrap(),CoreNoticeOutcome::Unresolved{reason:"rate_limited"}));
    assert_eq!(f.items().len(), 3);
    assert_eq!(f.conn.query_row::<i64,_,_>("SELECT json_extract(progress_json,'$.undeclaredIdleFinalize.nudgeCount') FROM manager_task WHERE background_task_id='worker'",[],|r|r.get(0)).unwrap(),3);
}

#[test]
fn finalize_nudge_mid_deduplicates_ordinal_shift_and_honors_legacy_sequence() {
    let f = Fixture::new("broca");
    for ordinal in [0, 1] {
        let payload = json!({"message_id":"stable-mid", "legacy_message_id":ordinal.to_string(), "max_nudges":3,"worker_run":100,"parts":[{"type":"text","text":"declare your result"}]});
        assert!(matches!(
            f.store
                .inbox_group_f_notice(
                    "worker_finalize_nudge",
                    "undeclared-idle-finalize-worker-stable-mid",
                    Some("worker"),
                    "worker-session",
                    &payload,
                    NOW + ordinal
                )
                .unwrap(),
            CoreNoticeOutcome::Inserted { .. }
        ));
    }
    assert_eq!(f.items().len(), 1);
    assert_eq!(f.conn.query_row::<i64,_,_>("SELECT json_extract(progress_json,'$.undeclaredIdleFinalize.nudgeCount') FROM manager_task WHERE background_task_id='worker'",[],|r|r.get(0)).unwrap(), 1);
    f.conn.execute("UPDATE manager_task SET progress_json=json_set(progress_json,'$.undeclaredIdleFinalize.lastMessageId','99') WHERE background_task_id='worker'", []).unwrap();
    let payload = json!({"message_id":"another-mid", "legacy_message_id":"99", "max_nudges":3,"worker_run":100,"parts":[{"type":"text","text":"declare your result"}]});
    assert!(matches!(
        f.store
            .inbox_group_f_notice(
                "worker_finalize_nudge",
                "undeclared-idle-finalize-worker-another-mid",
                Some("worker"),
                "worker-session",
                &payload,
                NOW + 2
            )
            .unwrap(),
        CoreNoticeOutcome::Unresolved {
            reason: "rate_limited"
        }
    ));
    assert_eq!(f.items().len(), 1);
}

#[test]
fn a_worker_stall_notice_is_obsolete_after_source_finalization_before_claim() {
    let f = Fixture::new("opencode");
    let CoreNoticeOutcome::Inserted{item_id,..}=f.store.inbox_group_f_notice("worker_stall_notice","worker-stall-worker-episode",Some("worker"),"session",&json!({"worker_stall":["no_progress"],"parts":[{"type":"text","text":"worker stalled"}]}),NOW).unwrap() else { panic!("post refused"); };
    f.conn
        .execute(
            "UPDATE manager_task SET finalized_at=?1 WHERE background_task_id='worker'",
            [NOW + 1],
        )
        .unwrap();
    assert!(matches!(
        f.store
            .inbox_claim(&InboxClaim {
                target: InboxTarget::Head("head".into()),
                candidate_ids: vec![item_id.clone()],
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({})
                },
                ride_only_ids: vec![],
                now_ms: NOW + 2
            })
            .unwrap(),
        ClaimReply::NothingClaimable
    ));
    assert_eq!(
        f.store
            .inbox_get(&item_id)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("obsolete")
    );
}

#[tokio::test]
async fn a_finalize_request_lands_once_through_the_broca_worker_adapter() {
    super::inbox_broca::deliver_group_f_finalize_to_broca().await;
}

#[test]
fn stall_currentness_keeps_actionable_long_calls_but_not_build_backpressure() {
    for (status, claimable) in [
        ("possibly_stalled", true),
        ("progressing", true),
        ("build_slots_idle", true),
        ("tool_call_cut_off", true),
        ("waiting_for_compile_slot", false),
        ("checking_build_slots", false),
    ] {
        let f = Fixture::new("opencode");
        f.conn.execute("UPDATE manager_task SET progress_json=?1 WHERE background_task_id='worker'",[json!({"stallWatch":{"verdict":{"status":status,"kinds":["tool_call"],"toolKey":"call-1","since":100}}}).to_string()]).unwrap();
        let CoreNoticeOutcome::Inserted{item_id,..}=f.store.inbox_group_f_notice("worker_stall_notice","worker-stall-worker-call-1:tool_call.1",Some("worker"),"session",&json!({"worker_stall":["tool_call"],"parts":[{"type":"text","text":"the tool call exceeded its bound"}]}),NOW).unwrap() else { panic!("post refused"); };
        let reply = f
            .store
            .inbox_claim(&InboxClaim {
                target: InboxTarget::Head("head".into()),
                candidate_ids: vec![item_id],
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: NOW + 1,
            })
            .unwrap();
        assert_eq!(
            matches!(reply, ClaimReply::Claimed(_)),
            claimable,
            "{status}: {reply:?}"
        );
    }
}

#[test]
fn adoption_does_not_let_an_old_task_only_key_consume_the_next_runs_notice() {
    let f = Fixture::new("opencode");
    f.conn.execute("UPDATE manager_task SET started_at=2000,worktree_json='{}' WHERE background_task_id='worker'",[]).unwrap();
    f.effect(
        "worktree-kept-worker",
        "sent_pending",
        json!({"parts":[{"type":"text","text":"previous run retention"}]}),
    );
    assert_eq!(f.store.inbox_adopt_group_f(NOW).unwrap().adopted, 1);
    let old = f.items().pop().unwrap();
    assert_eq!(old.state, ItemState::Unconfirmed);
    let CoreNoticeOutcome::Inserted { item_id, .. } = f
        .store
        .inbox_group_f_notice(
            "worktree_retention_notice",
            "worktree-kept-worker",
            Some("worker"),
            "session",
            &json!({"worker_run":2000,"parts":[{"type":"text","text":"current run retention"}]}),
            NOW + 1,
        )
        .unwrap()
    else {
        panic!("new run notice refused");
    };
    assert_ne!(item_id, old.item_id);
    assert_eq!(
        f.store.inbox_get(&item_id).unwrap().unwrap().state,
        ItemState::Pending
    );
    let claimed = f.claim(vec![item_id.clone()]);
    assert!(serde_json::to_string(&claimed.items[0].notice)
        .unwrap()
        .contains("current run retention"));
    assert!(!serde_json::to_string(&claimed.items[0].notice)
        .unwrap()
        .contains("previous run retention"));
    f.conn.execute("UPDATE effect_intent SET status='completed',settled_at=?1 WHERE effect_id='worktree-kept-worker'",[NOW+2]).unwrap();
    f.store.inbox_reconcile_adopted_group_a(NOW + 3).unwrap();
    assert_eq!(
        f.store.inbox_get(&old.item_id).unwrap().unwrap().state,
        ItemState::Landed
    );
    assert_eq!(
        f.store.inbox_get(&item_id).unwrap().unwrap().state,
        ItemState::InFlight
    );
}

#[test]
fn custody_is_adopted_after_worker_terminalization_and_an_unsent_return_retires_it() {
    let f = Fixture::new("opencode");
    f.conn.execute("UPDATE manager_task SET task_state='completed',recovery_state='terminal',finalized_at=?1 WHERE background_task_id='worker'",[NOW-1]).unwrap();
    f.effect(
        "undeclared-idle-finalize-worker-message",
        "sent_pending",
        json!({"parts":[{"type":"text","text":"legacy finalizer"}]}),
    );
    assert_eq!(f.store.inbox_adopt_group_f(NOW).unwrap().adopted, 1);
    let item = f.items().pop().unwrap();
    assert_eq!(item.state, ItemState::Unconfirmed);
    assert_eq!(item.target, InboxTarget::Worker("worker".into()));
    f.conn.execute("UPDATE effect_intent SET status='superseded',settled_at=?1 WHERE effect_id='undeclared-idle-finalize-worker-message'",[NOW+1]).unwrap();
    f.store.inbox_reconcile_adopted_group_a(NOW + 2).unwrap();
    assert_eq!(
        f.store
            .inbox_get(&item.item_id)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("target_terminal")
    );
}

#[test]
fn correction_replace_keys_follow_the_agent_across_residence_sessions() {
    for family in ["board_correction_nudge", "reasoning_stop_nudge"] {
        let f = Fixture::new("opencode");
        let CoreNoticeOutcome::Inserted { item_id: old, .. } = f
            .store
            .inbox_group_f_notice(
                family,
                "old-stop",
                None,
                "session",
                &json!({"parts":[{"type":"text","text":"old correction"}]}),
                NOW,
            )
            .unwrap()
        else {
            panic!("post refused");
        };
        f.store
            .register_inbox_test_head("head", "opencode", "new-session")
            .unwrap();
        let CoreNoticeOutcome::Inserted { item_id: new, .. } = f
            .store
            .inbox_group_f_notice(
                family,
                "new-stop",
                None,
                "new-session",
                &json!({"parts":[{"type":"text","text":"new correction"}]}),
                NOW + 1,
            )
            .unwrap()
        else {
            panic!("post refused");
        };
        assert_eq!(
            f.store
                .inbox_get(&old)
                .unwrap()
                .unwrap()
                .retired_reason
                .as_deref(),
            Some("replaced")
        );
        assert_eq!(
            f.store.inbox_get(&new).unwrap().unwrap().state,
            ItemState::Pending
        );
        assert_eq!(
            f.store.inbox_get(&old).unwrap().unwrap().notice.replace_key,
            f.store.inbox_get(&new).unwrap().unwrap().notice.replace_key
        );
    }
}

#[test]
fn a_spec_notice_already_owned_by_campaign_adoption_is_not_filed_again() {
    let f = Fixture::new("opencode");
    let key = "notify-consult-campaign";
    let payload =
        json!({"campaign_id":"campaign","parts":[{"type":"text","text":"legacy spec body"}]});
    f.effect(key, "sent_pending", payload.clone());
    let notice = campaign_notice("campaign", key, &payload.to_string());
    let CoreNoticeOutcome::Inserted { item_id, .. } = f
        .store
        .inbox_insert_core_notice(&InboxTarget::Head("head".into()), &notice, NOW)
        .unwrap()
    else {
        panic!("fixture notice refused");
    };
    f.conn.execute("UPDATE inbox_item SET legacy_effect_id=?2,state='unconfirmed',notice_state='unnamed' WHERE item_id=?1",params![item_id,key]).unwrap();
    let result = f
        .store
        .inbox_group_f_notice(
            "spec_caller_notice",
            key,
            None,
            "session",
            &payload,
            NOW + 1,
        )
        .unwrap();
    assert!(matches!(result,CoreNoticeOutcome::Inserted{item_id:ref owned,..} if owned==&item_id));
    assert_eq!(f.items().len(), 1);
    assert_eq!(
        f.store.inbox_get(&item_id).unwrap().unwrap().family,
        "campaign_notice"
    );
    assert_eq!(f.store.inbox_adopt_group_f(NOW + 2).unwrap().adopted, 0);
}
