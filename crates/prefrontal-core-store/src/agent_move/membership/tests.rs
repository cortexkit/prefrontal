use super::{answering_agent, answering_agent_sql, moving_agent_asks_sql, select};
use crate::agent_move::{MoveHeader, FORMAT_V3};
use crate::inbox::{head_catalog::HEAD_CATALOG_CONTINUATION, InboxContext, InboxTarget};
use crate::startup_indexes::index_present;
use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use serde_json::json;
use std::collections::BTreeMap;

const SIDEKICK_INDEX: &str = "agent_sidekick_work_session_idx";

fn open_store(scratch: &ScratchDir) -> AlfonsoCoreStore {
    open_migrated_for_tests(&dev_descriptor(
        "head-ask-guard",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap()
}

#[test]
fn head_ask_membership_is_unchanged_when_the_sidekick_index_builds() {
    let scratch = ScratchDir::new("head-ask-membership");
    let store = open_store(&scratch);
    store
        .with_conn(|c| {
            c.execute_batch(
                "INSERT INTO manager_task(background_task_id,session_id,status_snapshot,time_created,time_updated)
                 VALUES ('bg_worker','worker-session','running',1,1),
                        ('bg_no_session',NULL,'running',1,1);
                 INSERT INTO agent_sidekick_work(request_id,module_id,caller_session,session_id,title,status,started_at_ms)
                 VALUES ('sk_bound','test-module','head-session','sidekick-session','Fixture','running',1),
                        ('sk_unbound','test-module','head-session',NULL,'Fixture','running',1);
                 INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,asker_agent_id,question,asked_at)
                 VALUES ('task_session','user','worker-session',NULL,'agent_test','Fixture',1),
                        ('task_id','user','bg_no_session',NULL,'agent_test','Fixture',1),
                        ('prefixed_task_session','user','alfonso:worker-session',NULL,'agent_test','Fixture',1),
                        ('prefixed_task_id','user','alfonso:bg_no_session',NULL,'agent_test','Fixture',1),
                        ('sidekick','user','sidekick-session',NULL,'agent_test','Fixture',1),
                        ('prefixed_sidekick','user','alfonso:sidekick-session',NULL,'agent_test','Fixture',1),
                        ('policy','user','policy-session',NULL,'agent_test','Fixture',1),
                        ('plain','user','head-session',NULL,'agent_test','Fixture',1),
                        ('prefixed_plain','user','alfonso:head-session',NULL,'agent_test','Fixture',1),
                        ('worker','user','different-session','bg_worker','agent_test','Fixture',1);
                 INSERT INTO policy_parked_ask(ask_id,domain,gate_id,subject_agent_id,project_root,created_at_ms)
                 VALUES ('policy','test','gate','agent_test','/fixture',1);",
            )?;
            Ok(())
        })
        .unwrap();

    let check_membership = |indexed| {
        store
            .with_conn(|c| {
                assert_eq!(index_present(c, SIDEKICK_INDEX)?, indexed);
                for (ask, expected) in [
                    ("task_session", None),
                    ("task_id", None),
                    ("prefixed_task_session", None),
                    ("prefixed_task_id", None),
                    ("sidekick", None),
                    ("prefixed_sidekick", None),
                    ("policy", None),
                    ("plain", Some("agent_test")),
                    ("prefixed_plain", Some("agent_test")),
                    ("worker", None),
                ] {
                    assert_eq!(answering_agent(c, ask)?.as_deref(), expected, "{ask}");
                }
                let moved = c
                    .prepare(&moving_agent_asks_sql(c)?)?
                    .query_map(["agent_test"], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(moved, ["plain", "prefixed_plain"]);
                Ok(())
            })
            .unwrap();
    };

    check_membership(false);
    store.prepare_deferred_migration_indexes().unwrap();
    check_membership(true);
}

#[test]
fn head_ask_guard_seeks_both_task_keys_and_the_built_sidekick_index() {
    let scratch = ScratchDir::new("head-ask-plans");
    let store = open_store(&scratch);
    let check_plans = |indexed| {
        store
            .with_conn(|c| {
                for sql in [answering_agent_sql(c)?, moving_agent_asks_sql(c)?] {
                    let plan = c
                        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                        .query_map(["probe"], |row| row.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    for seek in [
                        "SEARCH m USING COVERING INDEX sqlite_autoindex_manager_task_2 (session_id=?)",
                        "SEARCH m USING COVERING INDEX sqlite_autoindex_manager_task_1 (background_task_id=?)",
                    ] {
                        assert!(plan.iter().any(|step| step == seek), "missing {seek}: {plan:?}");
                    }
                    assert!(!plan.iter().any(|step| step.starts_with("SCAN m")), "{plan:?}");
                    let sidekick_seek = "SEARCH s USING COVERING INDEX agent_sidekick_work_session_idx (session_id=?)";
                    assert_eq!(plan.iter().any(|step| step == sidekick_seek), indexed, "{plan:?}");
                    if indexed {
                        assert!(!plan.iter().any(|step| step.starts_with("SCAN s")), "{plan:?}");
                    }
                }
                Ok(())
            })
            .unwrap();
    };

    check_plans(false);
    store.prepare_deferred_migration_indexes().unwrap();
    check_plans(true);
}

/// These messages go on with a turn of the session that stays behind, so the
/// new computer must not receive them.
#[test]
fn only_the_agent_bound_continuation_moves_with_its_head() {
    let scratch = ScratchDir::new("head-catalog-move");
    let store = open_store(&scratch);
    store
        .register_inbox_test_head("head", "broca", "session")
        .unwrap();
    let [notice, _, _, move_wait] = [
        "fixture_notice",
        HEAD_CATALOG_CONTINUATION,
        crate::inbox::restart_cut::FAMILY,
        crate::inbox::move_wait::FAMILY,
    ]
    .map(|family| {
        store
            .inbox_insert(
                &InboxContext::core(family, Attention::Wake),
                &InboxTarget::Head("head".into()),
                &Notice::new(family, Content::text(family), Attention::Wake),
                &[],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    });
    let header = MoveHeader {
        format: FORMAT_V3.into(),
        agent_id: "head".into(),
        cut_id: "cut".into(),
        origin_machine_id: "origin".into(),
        providers: vec![],
        generation: 1,
        project_id: Some("project".into()),
        workspace_id: None,
        runner_module: "runner".into(),
        harness: "broca".into(),
        native_session: "session".into(),
        residence_epoch: 1,
        residence_address: json!({}),
        entorhinal_epoch: 1,
        inbox_cutoff: i64::MAX,
        inbox_hold_started_at_ms: None,
        frozen_at_ms: None,
        counts: BTreeMap::new(),
        rooms_told: None,
        head_scope: None,
        chat_switches: vec![],
        accepted_handoffs: BTreeMap::new(),
        peer_messages: vec![],
        ask_extras: Default::default(),
        tools_chosen: None,
    };
    let moved = store
        .with_conn(|c| select(c, &header))
        .unwrap()
        .unwrap()
        .into_iter()
        .filter(|(table, _)| *table == "inbox_item")
        .map(|(_, key)| key)
        .collect::<Vec<_>>();
    assert_eq!(moved.len(), 2);
    assert!(moved.contains(&json!([notice]).to_string()));
    assert!(moved.contains(&json!([move_wait]).to_string()));
}

/// The card of a call lies in the chat store of the computer that took the
/// call, so only the words move.
#[test]
fn a_calls_words_move_with_their_agent_but_the_pointer_to_the_card_stays() {
    use crate::inbox::voice_call::{Call, Delivery};
    let scratch = ScratchDir::new("voice-call-move");
    let store = open_store(&scratch);
    store
        .register_inbox_test_head("head", "broca", "session")
        .unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO head_reader_lease(agent_id,reader_module,app_route,granted_at,expires_at,
                    runner_module,native_session,residence_epoch,purpose,call_id)
                 VALUES('head','voice','phone',1,9,'runner','session',1,'voice_front','call')",
                [],
            )
        })
        .unwrap();
    let call = Call {
        module: "voice",
        agent_id: "head",
        call_id: "call",
        send_id: "send",
        text: "You: See you there.",
        said_at_ms: 1,
        notice_record: Some(json!({"writer":"voice","id":"card"})),
    };
    assert_eq!(
        store.deliver_voice_call(&call, 2).unwrap(),
        Delivery::Accepted { duplicate: false }
    );
    let item = store
        .inbox_pending_items(&InboxTarget::Head("head".into()))
        .unwrap()
        .pop()
        .unwrap();
    assert!(item.notice.data.is_some());

    let table = super::table("inbox_item").unwrap();
    let key = json!([item.item_id]).to_string();
    let row = store.with_conn(|c| super::project(c, table, &key)).unwrap();
    let moved: Notice = serde_json::from_str(row["notice_json"].as_str().unwrap()).unwrap();
    assert_eq!(moved.data, None);
    assert_eq!(moved.content, item.notice.content);
    assert_eq!(row["family"], "voice_call");
}
