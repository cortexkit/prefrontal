use crate::agent_identity_consumer::{IdentityBinding, IdentityPull, PullError};
use crate::manager_runtime::{tests::runtime, ManagerRuntime};
use crate::test_runtime::push_redispatch::{acknowledge, rig};
use futures_util::FutureExt;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::agent_identity_replica::{
    IdentityAgent, IdentityEntry, IdentityPage, IdentitySnapshot,
};
use prefrontal_core_store::agent_move::seed_open_work;
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::AskPushDelivery;
use serde_json::{json, Value};
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use tokio::sync::Notify;

const OWNER: &str = "agent_aaaaaaaa";
const OTHER: &str = "agent_bbbbbbbb";
const INCARNATION: &str = "0123456789abcdef";

struct ChangePage(IdentityPage);

impl IdentityBinding for ChangePage {
    fn call(
        &self,
        method: &'static str,
        _: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PullError>> + Send + '_>> {
        assert_eq!(method, "agent.changes");
        Box::pin(async { Ok(json!(self.0)) })
    }
}

fn agent(id: &str) -> IdentityAgent {
    IdentityAgent {
        agent_id: id.into(),
        name: id.into(),
        name_version: 1,
        name_normalization_version: 1,
        tag: "fixture".into(),
        labels: vec![],
        role: AgentRole::Head,
        project_id: Some(
            if id == OWNER {
                "project_fixture"
            } else {
                "project_other"
            }
            .into(),
        ),
        workspace_id: None,
        avatar: None,
        github_identity: None,
        status: "live".into(),
        merged_into: None,
        supervisor_agent_id: None,
        request_key: None,
        created_at_ms: 1,
        updated_at_ms: 1,
        terminal_at_ms: None,
        agent_generation: 1,
    }
}

fn setup() -> Arc<ManagerRuntime> {
    let rt = setup_before_indexes();
    rt.store.prepare_deferred_migration_indexes().unwrap();
    rt
}

fn setup_before_indexes() -> Arc<ManagerRuntime> {
    let rt = runtime();
    let store = &rt.store;
    let directory = rt.core_ctx.sqlite_path.parent().unwrap().to_str().unwrap();
    seed_open_work(store, directory).unwrap();
    store.with_board_write_for_test(|conn| conn.execute_batch(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,head_agent_id,question,asked_at) VALUES
            ('ask_person','user','earlier-head-session','agent_aaaaaaaa','Proceed?',20),
            ('ask_legacy','user','work-head',NULL,'Another decision?',21),
            ('ask_other','user','work-head','agent_bbbbbbbb','Other decision?',22);
         INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms) VALUES
            ('sk_other','agent_bbbbbbbb','Other research','running',17);
         INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms) VALUES
            ('prefrontal','sk_detached','head','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','Detached research','open','prefrontal',18),
            ('indexer','refresh_worker','worker','bg_running','Refresh for the worker','open','fixture',19),
            ('indexer','other_refresh','head','bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','Other refresh','open','fixture',20);
         UPDATE awaited_work_instance SET instance='fixture-next' WHERE module_id='indexer';",
    )).unwrap();
    rt
}

async fn apply_terminal(rt: &Arc<ManagerRuntime>, merge: bool) -> Arc<Notify> {
    let store = &rt.store;
    let epoch = store.begin_agent_identity_sync("test").unwrap();
    store
        .replace_agent_identity_snapshot(
            &IdentitySnapshot {
                incarnation: INCARNATION.into(),
                generation: 1,
                agents: vec![agent(OWNER), agent(OTHER)],
                claims: vec![],
            },
            epoch,
            31,
        )
        .unwrap();
    store.activate_agent_identity_replica(32).unwrap();
    let mut row = agent(OWNER);
    row.status = if merge { "merged" } else { "retired" }.into();
    row.merged_into = merge.then(|| OTHER.into());
    row.terminal_at_ms = Some(33);
    row.updated_at_ms = 33;
    row.agent_generation = 2;
    let page = ChangePage(IdentityPage {
        incarnation: INCARNATION.into(),
        generation: 2,
        cursor: 2,
        entries: vec![IdentityEntry {
            seq: 2,
            op: if merge {
                "agent.merge"
            } else {
                "agent.dispose"
            }
            .into(),
            agent_id: OWNER.into(),
            agent_generation: 2,
            row,
            claims: vec![],
            old_display_name: None,
            new_display_name: None,
            status: None,
            merged_into: merge.then(|| OTHER.into()),
        }],
    });
    let wake = Arc::new(Notify::new());
    let pull = IdentityPull::new(store.clone(), Arc::new(Notify::new()), Arc::new(|| Ok(())))
        .with_retirement_wake(wake.clone());
    assert!(pull.page(&page, epoch).await.unwrap());
    wake
}

fn read<T: rusqlite::types::FromSql>(rt: &ManagerRuntime, sql: &str) -> T {
    rt.store
        .with_board_write_for_test(|conn| conn.query_row(sql, [], |row| row.get(0)))
        .unwrap()
}

fn worker_state(rt: &ManagerRuntime) -> String {
    rt.store
        .get_task("bg_running")
        .unwrap()
        .unwrap()
        .task_state
        .unwrap()
}

#[tokio::test]
async fn retirement_skips_completed_cleanup_but_rediscovers_late_worker() {
    let rt = setup();
    let drivers = crate::harness_move_clients::registry(&rt);
    let store = &rt.store;
    apply_terminal(&rt, false).await;
    assert!(rt.sweep_retired_agents(&drivers).await.unwrap().is_empty());
    assert!(store.retired_agents_for_cleanup().unwrap().is_empty());

    let reads = store.connection_access_call_count();
    let writes = store.writer_access_call_count();
    assert!(rt.sweep_retired_agents(&drivers).await.unwrap().is_empty());
    assert_eq!(store.writer_access_call_count() - writes, 0);
    assert_eq!(
        store.connection_access_call_count() - reads,
        2,
        "only the receipt and pending hire target reads run; no per-agent cleanup read"
    );

    store.with_board_write_for_test(|conn| conn.execute_batch(
        "INSERT INTO manager_task(background_task_id,parent_session_id,description,task_state,status_snapshot,time_created,time_updated)
           VALUES('bg_late','work-head','Late work','running','running',34,34);
         INSERT INTO work_owner(kind,id,agent_id,created_at)
           VALUES('task','bg_late','agent_aaaaaaaa',34) ON CONFLICT(kind,id) DO NOTHING;",
    )).unwrap();
    assert_eq!(store.retired_agents_for_cleanup().unwrap(), [OWNER]);
    assert!(rt.sweep_retired_agents(&drivers).await.unwrap().is_empty());
    assert_eq!(
        store
            .get_task("bg_late")
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("cancelled")
    );
    assert!(store.retired_agents_for_cleanup().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn retirement_retries_startup_sweep_when_indexes_arrive_without_an_identity_wake() {
    let rt = setup_before_indexes();
    let drivers = crate::harness_move_clients::registry(&rt);
    let _unforwarded_wake = apply_terminal(&rt, false).await;
    let wake = Notify::new();
    let mut cleanup = std::pin::pin!(rt.run_retired_agent_cleanup(&wake, &drivers));
    let writes = rt.store.writer_access_call_count();
    assert!(cleanup.as_mut().now_or_never().is_none());
    assert_eq!(rt.store.writer_access_call_count(), writes);
    assert_eq!(worker_state(&rt), "running");

    rt.store.prepare_deferred_migration_indexes().unwrap();
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(cleanup.as_mut().now_or_never().is_none());
    assert!(rt
        .store
        .get("ask_person")
        .unwrap()
        .unwrap()
        .canceled_at
        .is_some());
}

#[tokio::test]
async fn retirement_completion_matches_only_the_receipt_it_cleaned() {
    // No open work here: ending it writes in the background, and this test counts
    // the store's writes.
    let rt = runtime();
    rt.store.prepare_deferred_migration_indexes().unwrap();
    let drivers = crate::harness_move_clients::registry(&rt);
    apply_terminal(&rt, false).await;
    assert!(rt.sweep_retired_agents(&drivers).await.unwrap().is_empty());
    assert!(rt.store.retired_agents_for_cleanup().unwrap().is_empty());

    let previous = read::<i64>(
        &rt,
        "SELECT receipt_recorded_at_ms FROM retired_agent_cleanup_done",
    );
    rt.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent_identity_terminal_receipt SET recorded_at_ms=?2 WHERE agent_id=?1",
                rusqlite::params![OWNER, previous + 1],
            )
        })
        .unwrap();
    let writes = rt.store.writer_access_call_count();
    rt.store
        .record_retired_agent_cleanup(OWNER, previous)
        .unwrap();
    assert_eq!(rt.store.writer_access_call_count(), writes);
    assert_eq!(rt.store.retired_agents_for_cleanup().unwrap(), [OWNER]);
    assert!(rt.sweep_retired_agents(&drivers).await.unwrap().is_empty());
    assert_eq!(
        rt.store.writer_access_call_count() - writes,
        1,
        "only the new completion needs a writer"
    );
    assert!(rt.store.retired_agents_for_cleanup().unwrap().is_empty());
}

/// The files in a Fonso's private folder are the person's: a retirement deletes none, and
/// says once where they are.
#[tokio::test]
async fn the_person_hears_of_the_files_that_a_retired_fonso_leaves_behind() {
    for (files, told) in [(false, 0), (true, 1)] {
        let rt = setup();
        let folder = rt
            .store
            .module_data_dir()
            .unwrap()
            .unwrap()
            .join("agents")
            .join(OWNER)
            .join("workspace");
        std::fs::create_dir_all(&folder).unwrap();
        if files {
            std::fs::write(folder.join("list.md"), "milk").unwrap();
        }
        let drivers = crate::harness_move_clients::registry(&rt);
        apply_terminal(&rt, false).await;
        for _ in 0..2 {
            assert!(rt.sweep_retired_agents(&drivers).await.unwrap().is_empty());
        }
        assert_eq!(
            read::<i64>(
                &rt,
                &format!(
                    "SELECT COUNT(*) FROM user_notice WHERE key='left-files:{OWNER}'
                     AND title='{OWNER}’s own files are still on this computer.'
                     AND instr(body,'{}')>0",
                    folder.display()
                )
            ),
            told
        );
        assert_eq!(folder.join("list.md").exists(), files);
    }
}

#[tokio::test]
async fn retirement_takes_the_phone_alerts_of_its_questions_away() {
    let rig = rig("retired-ask-alerts", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let transport = rig.transport.clone();
    let rt = Arc::new(rig.manager);
    let store = &rt.store;
    store.prepare_deferred_migration_indexes().unwrap();
    store
        .with_board_write_for_test(|conn| {
            conn.execute_batch(
                "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,head_agent_id,question,asked_at) VALUES
                    ('ask_shown','user','earlier-head-session','agent_aaaaaaaa','Proceed?',20),
                    ('ask_unseen','user','earlier-head-session','agent_aaaaaaaa','And this?',21);",
            )
        })
        .unwrap();
    store
        .record_ask_push_delivery(&AskPushDelivery {
            ask_id: "ask_shown".into(),
            device: "phone-a".into(),
            sent_at: 22,
            kind: "delivery".into(),
            apns_status: "200".into(),
            ..Default::default()
        })
        .unwrap();
    let drivers = crate::harness_move_clients::registry(&rt);
    apply_terminal(&rt, false).await;
    assert!(rt.sweep_retired_agents(&drivers).await.unwrap().is_empty());
    for id in ["ask_shown", "ask_unseen"] {
        assert!(store.get(id).unwrap().unwrap().canceled_at.is_some());
    }

    let mut sent = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), async {
        while sent.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
            sent = transport.take();
        }
    })
    .await
    .expect("the phone still shows a question that was withdrawn");
    let sent: Vec<_> = sent
        .iter()
        .map(|push| (push.kind.as_str(), push.collapse_id.as_str()))
        .collect();
    assert_eq!(sent, [("ask_resolved", "ask_shown")]);
}

#[tokio::test]
async fn retirement_cancels_delegated_work_and_dismisses_only_its_asks() {
    let rt = setup();
    let drivers = crate::harness_move_clients::registry(&rt);
    let attached = rt
        .sidekick_inflight
        .begin("sk_research", "work-head", Some("opencode"), None)
        .unwrap();
    let detached = rt
        .sidekick_inflight
        .begin("sk_detached", "work-head", Some("opencode"), None)
        .unwrap();
    let foreign = rt
        .sidekick_inflight
        .begin("sk_other", "other-head", Some("opencode"), None)
        .unwrap();

    let wake = apply_terminal(&rt, false).await;
    assert!(
        wake.notified().now_or_never().is_some(),
        "retire should wake cleanup after identity commit"
    );
    assert!(rt.sweep_retired_agents(&drivers).await.unwrap().is_empty());
    assert_eq!(worker_state(&rt), "cancelled");
    assert!(rt
        .store
        .get("ask_worker")
        .unwrap()
        .unwrap()
        .canceled_at
        .is_some());
    assert_eq!(
        read::<String>(
            &rt,
            "SELECT outcome FROM manager_task_evaluation WHERE background_task_id='bg_delivered'"
        ),
        "discarded"
    );
    assert_eq!(read::<Option<i64>>(&rt, "SELECT work_quality FROM manager_task_evaluation WHERE background_task_id='bg_delivered'"), None);
    assert_eq!(read::<i64>(&rt, "SELECT count(*) FROM consult WHERE consult_id IN ('ct_review','ct_campaign') AND phase='failed' AND terminal_reason='canceled'"), 2);
    assert_eq!(
        read::<String>(
            &rt,
            "SELECT phase FROM campaign WHERE campaign_id='ct_campaign'"
        ),
        "failed"
    );
    assert_eq!(
        read::<String>(
            &rt,
            "SELECT status FROM agent_sidekick_work WHERE request_id='sk_research'"
        ),
        "cancelled"
    );
    assert!(
        *attached.borrow() && *detached.borrow(),
        "both live sidekick handlers should be stopped"
    );
    assert_eq!(
        read::<String>(
            &rt,
            "SELECT state FROM awaited_work WHERE work_key='sk_detached'"
        ),
        "session_ended"
    );
    assert_eq!(
        read::<String>(
            &rt,
            "SELECT state FROM awaited_work WHERE work_key='refresh'"
        ),
        "session_ended"
    );
    assert_eq!(
        read::<String>(
            &rt,
            "SELECT state FROM awaited_work WHERE work_key='refresh_worker'"
        ),
        "cancelled"
    );
    assert_eq!(rt.store.agent_move_delegated_work(OWNER).unwrap().total, 0);

    for id in ["ask_person", "ask_legacy"] {
        let ask = rt.store.get(id).unwrap().unwrap();
        assert!(ask.canceled_at.is_some());
        assert_eq!(
            ask.answer.as_deref(),
            Some("The Fonso that owned this was retired.")
        );
    }
    assert_eq!(read::<i64>(&rt, "SELECT count(*) FROM ask_requests WHERE request_id IN ('ask_person','ask_legacy') AND resolution='dismissed'"), 2);
    assert!(!*foreign.borrow());
    assert_eq!(rt.store.agent_move_delegated_work(OTHER).unwrap().total, 2);
    assert!(rt
        .store
        .get("ask_other")
        .unwrap()
        .unwrap()
        .canceled_at
        .is_none());
}

#[tokio::test]
async fn merge_never_wakes_or_sweeps_delegated_work() {
    let rt = setup();
    let drivers = crate::harness_move_clients::registry(&rt);
    let sidekick = rt
        .sidekick_inflight
        .begin("sk_detached", "work-head", Some("opencode"), None)
        .unwrap();
    let wake = apply_terminal(&rt, true).await;
    assert!(wake.notified().now_or_never().is_none());
    assert!(rt.sweep_retired_agents(&drivers).await.unwrap().is_empty());

    assert_eq!(worker_state(&rt), "running");
    assert!(!*sidekick.borrow());
    assert!(rt
        .store
        .get("ask_person")
        .unwrap()
        .unwrap()
        .canceled_at
        .is_none());
    assert!(rt
        .store
        .get("ask_worker")
        .unwrap()
        .unwrap()
        .canceled_at
        .is_none());
    assert_eq!(read::<i64>(&rt, "SELECT count(*) FROM consult WHERE consult_id IN ('ct_review','ct_campaign') AND phase='classify'"), 2);
    assert_eq!(
        read::<String>(
            &rt,
            "SELECT state FROM awaited_work WHERE work_key='refresh_worker'"
        ),
        "open"
    );
}

#[tokio::test(start_paused = true)]
async fn retirement_with_nothing_pending_waits_for_an_identity_wake() {
    let rt = setup();
    let drivers = crate::harness_move_clients::registry(&rt);
    let wake = Notify::new();
    let mut cleanup = std::pin::pin!(rt.run_retired_agent_cleanup(&wake, &drivers));
    assert!(cleanup.as_mut().now_or_never().is_none());

    // Keep this retirement's wake separate so only a timer could start another pass.
    let _unforwarded_wake = apply_terminal(&rt, false).await;
    tokio::time::advance(Duration::from_secs(10)).await;
    assert!(cleanup.as_mut().now_or_never().is_none());
    assert!(rt
        .store
        .get("ask_person")
        .unwrap()
        .unwrap()
        .canceled_at
        .is_none());

    wake.notify_one();
    assert!(cleanup.as_mut().now_or_never().is_none());
    assert!(rt
        .store
        .get("ask_person")
        .unwrap()
        .unwrap()
        .canceled_at
        .is_some());
}

#[tokio::test]
async fn retirement_retries_a_failed_await_cancel_before_ending_its_worker() {
    let rt = setup();
    let drivers = crate::harness_move_clients::registry(&rt);
    apply_terminal(&rt, false).await;
    rt.store
        .with_board_write_for_test(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_one_cancel BEFORE UPDATE OF state ON awaited_work
         WHEN NEW.work_key='refresh_worker' AND NEW.state='cancelled'
         BEGIN SELECT RAISE(ABORT,'test cancellation fault'); END;",
            )
        })
        .unwrap();
    let pending = rt.sweep_retired_agents(&drivers).await.unwrap();
    assert_eq!(pending, [OWNER]);
    assert_eq!(worker_state(&rt), "running");
    assert_eq!(
        read::<String>(
            &rt,
            "SELECT state FROM awaited_work WHERE work_key='refresh_worker'"
        ),
        "open"
    );
    let withdrawn = rt.store.get("ask_person").unwrap().unwrap().canceled_at;
    assert!(withdrawn.is_some());

    rt.store
        .with_board_write_for_test(|conn| conn.execute_batch("DROP TRIGGER fail_one_cancel"))
        .unwrap();
    let pending = rt.cleanup_retired_agents(pending, &drivers).await;
    assert!(pending.is_empty());
    assert_eq!(worker_state(&rt), "cancelled");
    assert_eq!(
        read::<String>(
            &rt,
            "SELECT state FROM awaited_work WHERE work_key='refresh_worker'"
        ),
        "cancelled"
    );
    let ended = read::<i64>(
        &rt,
        "SELECT ended_at_ms FROM awaited_work WHERE work_key='refresh_worker'",
    );

    assert!(rt.sweep_retired_agents(&drivers).await.unwrap().is_empty());
    assert_eq!(
        rt.store.get("ask_person").unwrap().unwrap().canceled_at,
        withdrawn
    );
    assert_eq!(
        read::<i64>(
            &rt,
            "SELECT ended_at_ms FROM awaited_work WHERE work_key='refresh_worker'"
        ),
        ended
    );
    assert_eq!(rt.store.agent_move_delegated_work(OWNER).unwrap().total, 0);
}
