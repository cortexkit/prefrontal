use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, relay_record::RelayContext, ScratchDir};
use cortexkit_role_agent_orchestrator::params::{FinishParams, OpenParams, Outcome, SyncParams};
use serde_json::json;

const FROM: i64 = 1_000;
const TO: i64 = 5_000;
const HEAD_SCOPE: &str = "10000000000000000000000000000001";
const WORKER_SCOPE: &str = "20000000000000000000000000000001";

fn fixture() -> AlfonsoCoreStore {
    let scratch = ScratchDir::new("store-set-back");
    let store = open_migrated_for_tests(&dev_descriptor(
        "store-set-back",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,
                    task_state,status_snapshot,time_created,time_updated,session_id,substrate)
                 VALUES ('task','parent','/worker','running','running',1,1,'session','broca');
                 INSERT INTO session_scope (scope_ref,kind,harness,scope_epoch,agent_id,task_id,
                    bound_session,sidekick_session,created_at,updated_at)
                 VALUES ('{HEAD_SCOPE}','head','broca',1,'head',NULL,'head-session',NULL,1,1),
                        ('{WORKER_SCOPE}','worker','broca',1,NULL,'task','broca:session',NULL,1,1);"
            ))
        })
        .unwrap();
    store
}

fn hold_call(store: &AlfonsoCoreStore, tool: &str, at: i64) {
    let context = RelayContext {
        session: "head-session".into(),
        harness: "broca".into(),
        project_root: "/project".into(),
        project_id: None,
        facts: json!({"agentProjectId":"head"}),
        scope: None,
        origin: None,
    };
    let (record, _) = store
        .begin_relay("cerebellum", tool, &context, &json!({"name":tool}), at)
        .unwrap();
    store
        .finish_relay(&record.id, "held", &json!({"outcome":"reply"}), true)
        .unwrap();
}

/// Every message of this kind, as target and text.
fn told(store: &AlfonsoCoreStore) -> Vec<(String, String)> {
    store
        .with_read(|conn| {
            conn.prepare(
                "SELECT target_id,json_extract(notice_json,'$.content.text') FROM inbox_item
                 WHERE family=?1 ORDER BY insert_seq",
            )?
            .query_map([INBOX_FAMILY], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
        .unwrap()
}

#[test]
fn an_open_result_from_before_the_copy_is_reported_once_and_holds_no_worker() {
    let store = fixture();
    hold_call(&store, "computer_use", FROM);
    hold_call(&store, "browser_use", TO);
    store
        .sync_awaited_work("aft", &SyncParams::new("one", vec![]), FROM)
        .unwrap()
        .unwrap();
    for (scope, key, at) in [
        (WORKER_SCOPE, "tests", FROM),
        (HEAD_SCOPE, "index", FROM),
        (HEAD_SCOPE, "later", TO),
    ] {
        store
            .open_awaited_work("aft", Some(scope), &OpenParams::new("one", key, key), at)
            .unwrap()
            .unwrap();
    }
    assert!(store.awaited_work_holds_reminders("task", TO).unwrap());
    assert!(store
        .worker_has_awaited_work_completion_hold("task", TO)
        .unwrap());

    // A start that ends early is repeated. Nobody may be told twice.
    for now in [TO + 1, TO + 2] {
        store.report_results_missing_since(FROM, TO, now).unwrap();
    }
    let result = |label: &str| {
        format!("aft may have finished \"{label}\" while CortexKit's records were set back. Look at its result there before you wait for it or start it again.")
    };
    let mut told = told(&store);
    told.sort();
    assert_eq!(
        told,
        [
            ("head".to_owned(), "The result of your call computer_use may have arrived while CortexKit's records were set back, and it's gone. Look whether it took effect before you call it again.".to_owned()),
            ("head".to_owned(), result("index")),
            ("task".to_owned(), result("tests")),
        ]
    );
    assert!(!store.awaited_work_holds_reminders("task", TO).unwrap());
    assert!(!store
        .worker_has_awaited_work_completion_hold("task", TO)
        .unwrap());
    assert!(!store
        .awaited_work_is_open_or_undelivered("task", None)
        .unwrap());
    assert!(store.worker_completion_waits("task").unwrap().is_empty());

    // Work that really still ran ends like any other.
    store
        .finish_awaited_work(
            "aft",
            &FinishParams::new("one", "tests", Outcome::Done, "42 passed"),
            TO + 3,
        )
        .unwrap()
        .unwrap();
    assert_eq!(store.awaited_work_pending_admissions().unwrap().len(), 1);
    assert!(store
        .worker_has_awaited_work_completion_hold("task", TO)
        .unwrap());
}

#[test]
fn the_person_hears_once_that_the_records_were_set_back() {
    let store = fixture();
    let names = ["Ada", "Ben", "Cleo", "Dora", "Emil"].map(str::to_owned);
    for now in [TO, TO + 1] {
        store.send_set_back_notice(FROM, TO, &names, now).unwrap();
    }
    let notices = store
        .with_read(|conn| {
            conn.prepare("SELECT title,body FROM user_notice")?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<Vec<(String, String)>>>()
        })
        .unwrap();
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].0, "CortexKit's records were set back");
    assert_eq!(notices[0].1, format!(
        "An update was undone, or a backup was put back. What happened between {} and {} is missing in them: messages may be lost or arrive twice, finished work may look open, and questions that you answered are open again. Ada, Ben, Cleo and 2 more joined after that time, and can't answer now: retire them and hire them again.",
        local_time(FROM, TO),
        local_time(TO, TO),
    ));
    assert_eq!(super::names(&names[..3]).unwrap(), "Ada, Ben and Cleo");
    assert_eq!(super::names(&names[..1]).unwrap(), "Ada");
    assert_eq!(super::names(&[]), None);
}

#[test]
fn only_a_fonso_that_lives_here_without_a_chat_is_named() {
    let store = fixture();
    for id in ["here", "elsewhere", "known"] {
        store
            .seed_board_boot_agent_for_tests(id, id, crate::agent_registry::AgentRole::Head)
            .unwrap();
    }
    store
        .with_board_write_for_test(|conn| {
            conn.execute_batch(
                "DELETE FROM agent_residence WHERE agent_id<>'known';
                 INSERT OR REPLACE INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
                 VALUES('here','held_here',1,1),('elsewhere','held_elsewhere',1,1),('known','held_here',1,1);",
            )
        })
        .unwrap();
    assert_eq!(
        store.fonsos_here_without_chat().unwrap(),
        [("here".to_owned(), "here".to_owned())]
    );
}
