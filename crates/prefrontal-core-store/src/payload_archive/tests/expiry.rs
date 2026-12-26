use super::*;
use crate::payload_archive::{digest, open_archive_for_test, PayloadArchiveMover};
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::store::WorkGraphStore;
use serde_json::Value;
use std::sync::Arc;

const NOW: i64 = 100 * DAY_MS;
const DUE: i64 = NOW - 30 * DAY_MS;
const ROOT: &str = "/repo";
const RUN: &str = r#"{"latest_run_id":"run-1","last_active_status_at":5,"plan":{"p":1},"report":{"body":"run body"}}"#;
const ROUTING: &str =
    r#"{"project_id":"project","decisionID":"d","modelPin":"pin","routeSwitches":[1]}"#;
const PROMPT: &str = r#"{"parts":[{"type":"text","text":"do it"}]}"#;

const BRIEF: &str = "Fix the lamp.\n\nThen say so.";

/// A settlement of item `wi` that has not finished.
const SETTLING: &str = "INSERT INTO work_settlement_saga(operation_id,idempotency_key,item_id,expected_state_version,
        state_version,phase,outcome,resolved_merged_ref,provenance_ref,affected_items_json,created_at,updated_at)
     VALUES('op','key','wi',1,1,'claimed','settling','m','p','[\"wi\"]',1,1);";

/// Stands in for the readers' rule: a title is taken from the brief when the
/// stored one is missing or the start of the brief.
fn stored_title(of: BriefOf, stored: Option<&str>, brief: &str) -> Option<String> {
    let own = stored.is_some_and(|title| !title.is_empty() && !brief.starts_with(title));
    (!own).then(|| format!("{of:?}: {}", brief.lines().next().unwrap()))
}

fn open(scratch: &ScratchDir) -> AlfonsoCoreStore {
    let store = open_migrated_for_tests(&dev_descriptor(
        "task-text-expiry",
        scratch.path().join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.prepare_archive_payload_indexes().unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    store
}

/// A settled task of `ROOT` whose work ended at `ended`.
fn finished(store: &AlfonsoCoreStore, id: &str, ended: i64) {
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO manager_task(background_task_id,session_id,parent_session_id,parent_directory,
                    task_state,status_snapshot,recovery_state,description,time_created,time_updated,
                    started_at,completed_at,finalized_at,substrate_run_json,routing_json,initial_prompt_json,prompt)
                 VALUES(?1,?1,'head',?2,'completed','completed','terminal','title',1,?3,1,?3,?3,?4,?5,?6,?7)",
                params![id, ROOT, ended, RUN, ROUTING, PROMPT, BRIEF],
            )
        })
        .unwrap();
}

fn archive(store: &AlfonsoCoreStore) {
    while store.archive_payload_batch_prepared(NOW).unwrap().moved > 0 {}
}

/// Delete everything due in `ROOT`, page by page.
fn expire(store: &AlfonsoCoreStore, keep_days: u32) -> usize {
    let mut after = TextCursor::default();
    let mut deleted = 0;
    loop {
        let page = store
            .delete_finished_task_texts(ROOT, keep_days, &after, NOW, stored_title)
            .unwrap();
        deleted += page.deleted;
        match page.next {
            Some(next) => after = next,
            None => return deleted,
        }
    }
}

fn execute(store: &AlfonsoCoreStore, sql: &str) {
    store.with_conn(|c| c.execute_batch(sql)).unwrap();
}

fn deleted(store: &AlfonsoCoreStore, id: &str) -> bool {
    let task = store.get_task(id).unwrap().unwrap();
    let marks = [
        task.initial_prompt_deleted_at,
        task.substrate_run_deleted_at,
        task.routing_deleted_at,
        task.prompt_deleted_at,
    ];
    let gone = task.initial_prompt_json.is_none();
    assert_eq!(
        marks,
        [gone.then_some(NOW); 4],
        "{id}: a mark must match its text"
    );
    assert_eq!(task.prompt.as_deref(), (!gone).then_some(BRIEF), "{id}");
    if !gone {
        assert_eq!(task.routing_json.as_deref(), Some(ROUTING), "{id}");
        assert!(
            task.substrate_run_json.unwrap().contains("run body"),
            "{id}"
        );
    }
    gone
}

#[test]
fn texts_are_due_when_the_chat_is_and_not_a_millisecond_sooner() {
    let scratch = ScratchDir::new("task-text-due");
    let store = open(&scratch);
    finished(&store, "bg_due", DUE);
    finished(&store, "bg_early", DUE + 1);
    // The chat's last activity counts, even when it came after the task's end.
    finished(&store, "bg_ran_on", DUE - 5);
    finished(&store, "bg_run_ended_in_time", DUE - 5);
    finished(&store, "bg_active_later", DUE - 5);
    finished(&store, "bg_control_later", DUE - 5);
    finished(&store, "bg_started_later", DUE - 5);
    execute(
        &store,
        &format!(
            "INSERT INTO owned_execution_runner(session_id,run_id,state,ended_at_ms,moved_at_ms,movement)
               VALUES('bg_ran_on','r','cancelled',{0}+1,1,'x'),('bg_run_ended_in_time','r','cancelled',{0},1,'x');
             INSERT INTO manager_task_run_heartbeat(background_task_id,last_active_status_at,last_control_event_at,time_updated)
               VALUES('bg_active_later',{0}+1,NULL,1),('bg_control_later',NULL,{0}+1,1),('bg_due',{0},{0},1);
             UPDATE manager_task SET started_at={0}+1 WHERE background_task_id='bg_started_later';",
            DUE
        ),
    );
    assert_eq!(expire(&store, 30), 2);
    assert!(deleted(&store, "bg_due"));
    assert!(deleted(&store, "bg_run_ended_in_time"));
    for id in [
        "bg_early",
        "bg_ran_on",
        "bg_active_later",
        "bg_control_later",
        "bg_started_later",
    ] {
        assert!(!deleted(&store, id), "{id}");
    }
}

#[test]
fn backfilled_attempt_texts_expire_from_the_end_not_the_pass() {
    let scratch = ScratchDir::new("backfilled-attempt-text-expiry");
    let store = open(&scratch);
    for (id, ended) in [
        ("bg_retry", DUE),
        ("bg_young_retry", DUE + 1),
        ("bg_obsolete", DUE),
        ("bg_young_obsolete", DUE + 1),
        ("bg_manual_promptable", DUE),
        ("bg_manual_no_session", DUE),
        ("bg_linked_open", DUE),
        ("bg_recent", NOW),
    ] {
        finished(&store, id, ended);
    }
    execute(&store, &format!(
        "UPDATE manager_task SET finalized_at=NULL;
         UPDATE manager_task SET substrate='broca' WHERE background_task_id NOT LIKE '%obsolete';
         UPDATE manager_task SET completed_at=NULL,task_state='error',status_snapshot='error'
           WHERE background_task_id IN ('bg_retry','bg_obsolete');
         UPDATE manager_task SET time_updated={DUE}+5 WHERE background_task_id='bg_manual_no_session';
         UPDATE manager_task SET session_id=NULL WHERE background_task_id='bg_manual_no_session';
         INSERT INTO work_items(id,type,title,status,created_at,updated_at) VALUES
           ('closed','task','closed','done',1,1),('open','task','open','open',1,1);
         INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at) VALUES
           ('old','closed','bg_retry',1),('young','closed','bg_young_retry',1),
           ('recent','closed','bg_recent',1),('open','open','bg_linked_open',1);"
    ));

    // A page ends early when its write takes long, as it can on a busy computer.
    let mut finished = 0;
    let mut after = Some(String::new());
    while let Some(from) = after {
        let (changed, next) = store.finish_old_attempts_page(&from, NOW).unwrap();
        finished += changed;
        after = next;
    }
    assert_eq!(finished, 4);
    for id in ["bg_retry", "bg_obsolete", "bg_manual_no_session"] {
        assert_eq!(
            store.get_task(id).unwrap().unwrap().finalized_at,
            Some(DUE),
            "{id}"
        );
    }
    assert_eq!(
        store
            .get_task("bg_young_retry")
            .unwrap()
            .unwrap()
            .finalized_at,
        Some(DUE + 1)
    );
    for id in [
        "bg_young_obsolete",
        "bg_manual_promptable",
        "bg_linked_open",
        "bg_recent",
    ] {
        assert_eq!(
            store.get_task(id).unwrap().unwrap().finalized_at,
            None,
            "{id}"
        );
    }
    store
        .with_read(|c| {
            assert!(!c
                .prepare("SELECT 1 FROM entorhinal_session_sync WHERE op='end'")?
                .exists([])?);
            Ok(())
        })
        .unwrap();
    assert_eq!(expire(&store, 30), 3);
    assert!(deleted(&store, "bg_retry"));
    assert!(deleted(&store, "bg_obsolete"));
    assert!(deleted(&store, "bg_manual_no_session"));
    assert!(!deleted(&store, "bg_young_retry"));
}

#[test]
fn a_setting_of_zero_days_deletes_the_texts_of_settled_work() {
    let scratch = ScratchDir::new("task-text-zero-days");
    let store = open(&scratch);
    finished(&store, "bg_settled", NOW - QUIET_WINDOW_MS);
    // A row written a moment ago waits, whatever the setting.
    finished(&store, "bg_just_written", NOW - QUIET_WINDOW_MS + 1);
    assert_eq!(expire(&store, 1), 0);
    assert_eq!(expire(&store, 0), 1);
    assert!(deleted(&store, "bg_settled"));
    assert!(!deleted(&store, "bg_just_written"));
}

/// Each case alone keeps the texts of a task that is due, and the same task
/// loses them once the case is over.
#[test]
fn every_reason_to_keep_the_texts_holds_on_its_own() {
    let item = |status: &str| {
        format!(
            "INSERT INTO work_items(id,type,title,status,created_at,updated_at) VALUES('wi','task','t','{status}',1,1);
             INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at) VALUES('x','wi','bg_t',1);"
        )
    };
    let campaign = format!(
        "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,
            created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
         VALUES('ct','spec','manager','/tmp','{{}}','{{}}','fanout',1,1,'/tmp','project',0);
         INSERT INTO campaign(campaign_id,phase,created_at,updated_at) VALUES('ct','dispatch',1,1);
         {} UPDATE work_items SET campaign_id='ct',campaign_revision=1,campaign_role='s1';",
        item("cancelled")
    );
    let ask = |task: &str, session: &str| {
        format!(
            "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,question,asked_at)
             VALUES('q','user','{session}',{task},'?',1);"
        )
    };
    let task =
        |set: &str| format!("UPDATE manager_task SET {set} WHERE background_task_id='bg_t';");
    let checkout =
        r#"worktree_json='{"path":"/checkout","repoRoot":"/repo","branch":"b","baseSha":"s"}'"#;
    let cases: Vec<(&str, String, String)> = vec![
        ("not finalized", task("finalized_at=NULL"), task(&format!("finalized_at={DUE}"))),
        ("not terminal", task("task_state='detached_running'"), task("task_state='error'")),
        (
            "checkout kept",
            task(checkout),
            task(r#"worktree_json='{"path":"/checkout","repoRoot":"/repo","branch":"b","baseSha":"s","cleanupCompletedAt":1}'"#),
        ),
        ("checkout kept until reclaimed", task(checkout), task("worktree_reclaimed_at=1")),
        (
            "settlement under way",
            format!("{} {SETTLING}", item("done")),
            "UPDATE work_settlement_saga SET outcome='settled'".into(),
        ),
        ("item open", item("open"), "UPDATE work_items SET status='done'".into()),
        ("item in progress", item("in_progress"), "UPDATE work_items SET status='cancelled'".into()),
        ("campaign running", campaign, "UPDATE campaign SET phase='done'".into()),
        ("open question of the task", ask("'bg_t'", "elsewhere"), "UPDATE ask_requests SET answered_at=2".into()),
        ("open question of the session", ask("NULL", "bg_t"), "UPDATE ask_requests SET canceled_at=2".into()),
        (
            "message under way",
            "INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,created_at)
             VALUES('e','prompt','bg_t','broca',1,'{}','outcome_unknown',1);".into(),
            "UPDATE effect_intent SET status='completed',settled_at=2".into(),
        ),
        (
            "run still going",
            "INSERT INTO owned_execution_runner(session_id,run_id,state,moved_at_ms,movement) VALUES('bg_t','r','paused',1,'x');".into(),
            "UPDATE owned_execution_runner SET state='cancelled',ended_at_ms=2".into(),
        ),
    ];
    for (reason, hold, release) in cases {
        let scratch = ScratchDir::new("task-text-hold");
        let store = open(&scratch);
        finished(&store, "bg_t", DUE);
        archive(&store);
        execute(&store, &hold);
        // Some of these writes are the kind that moves the row's clock. While a
        // settlement is under way, no write to the row is possible at all.
        if !hold.contains(SETTLING) {
            execute(&store, &task(&format!("time_updated={DUE}")));
        }
        assert_eq!(expire(&store, 30), 0, "{reason}");
        assert!(!deleted(&store, "bg_t"), "{reason}");
        execute(&store, &release);
        assert_eq!(expire(&store, 30), 1, "{reason} is over");
        assert!(deleted(&store, "bg_t"), "{reason} is over");
    }
}

#[test]
fn a_reason_to_keep_that_appears_before_the_writer_starts_still_holds() {
    let scratch = ScratchDir::new("task-text-writer-recheck");
    let store = open(&scratch);
    finished(&store, "bg_t", DUE);
    let read = || {
        store
            .with_read(|c| prepare(c, ROOT, &TextCursor::default(), DUE, NOW, 1, stored_title))
            .unwrap()
            .due
    };
    let write = |due: &[Due]| {
        store
            .with_conn(|c| delete(c, &due[0], DUE, NOW, NOW))
            .unwrap()
    };
    let due = read();
    execute(
        &store,
        "INSERT INTO work_items(id,type,title,status,created_at,updated_at) VALUES('wi','task','t','open',1,1);
         INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at) VALUES('x','wi','bg_t',1);",
    );
    assert_eq!(write(&due), 0, "an item opened after the read");
    execute(&store, "UPDATE work_items SET status='done'");
    let due = read();
    execute(&store, "UPDATE manager_task SET description='changed'");
    assert_eq!(write(&due), 0, "the row changed after the read");
    // The index leaves these out too, so only the writer's own check is asked here.
    for (reason, set, back) in [
        (
            "not finalized",
            "finalized_at=NULL".to_owned(),
            format!("finalized_at={DUE}"),
        ),
        (
            "ended later",
            format!("completed_at={DUE}+1"),
            format!("completed_at={DUE}"),
        ),
    ] {
        let mut due = read();
        execute(&store, &format!("UPDATE manager_task SET {set}"));
        due[0].revision = store
            .with_read(|c| {
                c.query_row("SELECT revision FROM manager_task_read_revision", [], |r| {
                    r.get(0)
                })
            })
            .unwrap();
        assert_eq!(write(&due), 0, "{reason}");
        execute(&store, &format!("UPDATE manager_task SET {back}"));
    }
    assert!(!deleted(&store, "bg_t"));
    assert_eq!(write(&read()), 1);
}

#[test]
fn lists_keep_what_they_showed_whether_or_not_the_texts_had_moved() {
    let scratch = ScratchDir::new("task-text-lists");
    let store = open(&scratch);
    finished(&store, "bg_moved", DUE);
    archive(&store);
    finished(&store, "bg_inline", DUE);
    let ids = ["bg_moved".to_owned(), "bg_inline".to_owned()];
    let list = || {
        let mut tasks = store.live_task_projections_by_ids(&ids).unwrap();
        tasks.sort_by(|a, b| b.background_task_id.cmp(&a.background_task_id));
        tasks
    };
    let before = list();
    let routes = store.with_read(|c| c.query_row(
        "SELECT json_extract(COALESCE(routing_json,routing_scan_json),'$.decisionID') FROM manager_task WHERE background_task_id='bg_inline'",
        [], |r| r.get::<_, String>(0))).unwrap();
    assert_eq!(expire(&store, 30), 2);
    let after = list();
    for (id, task) in ["bg_moved", "bg_inline"].iter().zip(&after) {
        assert_eq!(task.background_task_id, *id);
        assert!(deleted(&store, id));
        let run: Value = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
        assert_eq!(run["latest_run_id"], "run-1");
        assert_eq!(run["plan"]["p"], 1);
        assert_eq!(run.get("report"), None);
        let routing: Value = serde_json::from_str(task.routing_json.as_deref().unwrap()).unwrap();
        assert_eq!(routing["decisionID"], routes.as_str());
        assert_eq!(routing["modelPin"], "pin");
        assert_eq!(routing.get("routeSwitches"), None);
        let Some(crate::TaskRunSummary::Reduced(summary)) = store.task_run_summary(id).unwrap()
        else {
            panic!("a finished task's summary restores no archived run");
        };
        assert_eq!(summary.finalized_at, task.finalized_at);
        assert_eq!(summary.substrate_run_json, None);
    }
    assert_eq!(after[0].description.as_deref(), Some("title"));
    // Everything a list reads of a moved task is what it was.
    let mut same = after[0].clone();
    same.substrate_run_deleted_at = None;
    same.routing_deleted_at = None;
    same.initial_prompt_deleted_at = None;
    same.prompt_deleted_at = None;
    same.prompt = Some(BRIEF.into());
    assert_eq!(same, before[0]);
    assert_eq!(after[1].time_updated, before[1].time_updated);
    // The mover must not take the kept summary for a run it still has to move.
    assert_eq!(
        store.archive_payload_batch_prepared(NOW).unwrap().selected,
        0
    );
}

#[test]
fn a_text_that_was_never_recorded_is_not_marked_deleted_and_a_new_one_is_present() {
    let scratch = ScratchDir::new("task-text-marks");
    let store = open(&scratch);
    finished(&store, "bg_t", DUE);
    execute(&store, "UPDATE manager_task SET initial_prompt_json=NULL");
    assert_eq!(expire(&store, 30), 1);
    let task = store.get_task("bg_t").unwrap().unwrap();
    assert_eq!(task.initial_prompt_deleted_at, None);
    assert_eq!(task.substrate_run_deleted_at, Some(NOW));
    assert_eq!(expire(&store, 30), 0, "a task is deleted from once");

    execute(
        &store,
        r#"UPDATE manager_task SET substrate_run_json='{"latest_run_id":"run-2"}',routing_json='{"decisionID":"new"}'"#,
    );
    let task = store.get_task("bg_t").unwrap().unwrap();
    assert_eq!(
        (task.substrate_run_deleted_at, task.routing_deleted_at),
        (None, None)
    );
    assert!(task.substrate_run_json.unwrap().contains("run-2"));
    assert_eq!(
        store
            .live_task_projections_by_ids(&["bg_t".into()])
            .unwrap()[0]
            .routing_json
            .as_deref(),
        Some(r#"{"decisionID":"new"}"#)
    );
}

#[test]
fn messages_to_a_paused_worker_go_once_its_instructions_are_gone() {
    let scratch = ScratchDir::new("expiry-pause-texts");
    let store = open(&scratch);
    for (id, ended) in [
        ("old", NOW - 40 * DAY_MS),
        ("recent", NOW - DAY_MS),
        ("again", NOW - 40 * DAY_MS),
    ] {
        finished(&store, id, ended);
        execute(
            &store,
            &format!(
                "INSERT INTO manager_task_pause(background_task_id,paused_by,paused_at,reason,resumed_at,resume_prompt)
                   VALUES('{id}','head',1,'wait',2,'go on');
                 INSERT INTO manager_task_pause_message VALUES('{id}','m','a note',1);"
            ),
        );
    }
    let texts = |id: &str| {
        store
            .with_read(|c| {
                c.query_row(
                    "SELECT (SELECT count(*) FROM manager_task_pause WHERE background_task_id=?1 AND resume_prompt IS NOT NULL)
                          + (SELECT count(*) FROM manager_task_pause_message WHERE background_task_id=?1)",
                    [id],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap()
    };
    assert_eq!(store.delete_pause_texts_of_finished_tasks().unwrap(), 0);
    assert_eq!(expire(&store, 30), 2);
    execute(
        &store,
        "UPDATE manager_task SET finalized_at=NULL,task_state='running' WHERE background_task_id='again'",
    );
    assert_eq!(store.delete_pause_texts_of_finished_tasks().unwrap(), 1);
    assert_eq!([texts("old"), texts("recent"), texts("again")], [0, 2, 2]);
    // The pause itself stays: readers show who paused the worker and why.
    assert!(store.get_task_pause("old").unwrap().is_some());
}

#[test]
fn a_text_two_tasks_share_stays_until_neither_names_it() {
    let scratch = ScratchDir::new("task-text-shared");
    let store = Arc::new(open(&scratch));
    finished(&store, "bg_old", DUE);
    finished(&store, "bg_new", DUE + 1);
    archive(&store);
    let hash = digest(PROMPT.as_bytes());
    let kept = || {
        store
            .with_read(|c| {
                open_archive_for_test(c)?.query_row(
                    "SELECT EXISTS(SELECT 1 FROM blob WHERE sha256=?1)",
                    [&hash],
                    |r| r.get::<_, bool>(0),
                )
            })
            .unwrap()
    };
    let sweep = |now: i64| {
        let mut sweep = crate::payload_archive::orphan_sweep::Sweep::default();
        // A lap that ended rests for an hour; each call here is a later one.
        execute(
            &store,
            "UPDATE payload_archive_state SET sweep_resume_at_ms=0",
        );
        while sweep.step(&store, now).unwrap() {}
    };
    assert_eq!(expire(&store, 30), 1);
    sweep(NOW);
    sweep(NOW + 8 * DAY_MS);
    assert!(kept(), "the newer task still names it");
    assert!(!deleted(&store, "bg_new"));

    let page = store
        .delete_finished_task_texts(ROOT, 30, &TextCursor::default(), NOW + 1, stored_title)
        .unwrap();
    assert_eq!(page.deleted, 1);
    sweep(NOW + 9 * DAY_MS);
    sweep(NOW + 15 * DAY_MS);
    assert!(kept(), "the sweep's grace isn't over");
    sweep(NOW + 17 * DAY_MS);
    assert!(!kept());
}

#[test]
fn a_restart_in_the_middle_of_a_page_continues_with_the_tasks_left() {
    let scratch = ScratchDir::new("task-text-restart");
    let store = open(&scratch);
    for id in ["bg_a", "bg_b", "bg_c", "bg_d"] {
        finished(&store, id, DUE);
    }
    let first = store
        .delete_finished_task_texts_page(ROOT, 30, &TextCursor::default(), NOW, 1, stored_title)
        .unwrap();
    assert_eq!(first.deleted, 1);
    assert_eq!(first.next.as_ref().unwrap().task_id, "bg_a");
    execute(
        &store,
        "CREATE TRIGGER stop BEFORE UPDATE OF initial_prompt_json ON manager_task
         WHEN OLD.background_task_id='bg_c' BEGIN SELECT RAISE(ABORT,'stopped'); END;",
    );
    assert!(store
        .delete_finished_task_texts(ROOT, 30, &first.next.unwrap(), NOW, stored_title)
        .is_err());
    drop(store);

    let store = open(&scratch);
    execute(&store, "DROP TRIGGER stop");
    let state = ["bg_a", "bg_b", "bg_c", "bg_d"].map(|id| deleted(&store, id));
    assert_eq!(
        state,
        [true, false, false, false],
        "a page commits whole or not at all"
    );
    assert_eq!(expire(&store, 30), 3);
    assert_eq!(store.next_finished_task_root(None).unwrap(), None);
}

#[test]
fn folders_are_visited_once_each_and_nothing_due_takes_no_writer() {
    let scratch = ScratchDir::new("task-text-folders");
    let store = open(&scratch);
    for (id, folder) in [
        ("bg_1", "/a"),
        ("bg_2", "/a"),
        ("bg_3", "/a/b"),
        ("bg_4", "/b"),
    ] {
        finished(&store, id, DUE + 1);
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET parent_directory=?2 WHERE background_task_id=?1",
                    params![id, folder],
                )
            })
            .unwrap();
    }
    // A task with a checkout belongs to the checkout's repository.
    execute(
        &store,
        r#"UPDATE manager_task SET worktree_reclaimed_at=1,worktree_json='{"path":"/gone","repoRoot":"/z"}' WHERE background_task_id='bg_4'"#,
    );
    let writers = store.writer_access_call_count();
    let mut folders = Vec::new();
    while let Some(root) = store
        .next_finished_task_root(folders.last().map(String::as_str))
        .unwrap()
    {
        let page = store
            .delete_finished_task_texts(&root, 30, &TextCursor::default(), NOW, stored_title)
            .unwrap();
        assert_eq!(
            page,
            TextPage {
                deleted: 0,
                next: None
            }
        );
        folders.push(root);
    }
    assert_eq!(folders, ["/a", "/a/b", "/z"]);
    assert_eq!(store.writer_access_call_count(), writers);
}

#[test]
fn more_tasks_than_a_page_holds_take_several_short_writes() {
    let scratch = ScratchDir::new("task-text-backlog");
    let store = open(&scratch);
    store
        .with_conn(|c| {
            c.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<300)
                 INSERT INTO manager_task(background_task_id,parent_directory,task_state,status_snapshot,
                    recovery_state,time_created,time_updated,completed_at,finalized_at,routing_json)
                 SELECT printf('bg_%04d',i),?1,'completed','completed','terminal',1,1,1,1,?2 FROM n",
                params![ROOT, ROUTING],
            )
        })
        .unwrap();
    // The first tasks are kept; a page must get past them.
    execute(&store, "UPDATE manager_task SET finalized_at=1,task_state='detached_running' WHERE background_task_id<='bg_0260'");
    let writers = store.writer_access_call_count();
    let mut after = TextCursor::default();
    let mut pages = Vec::new();
    loop {
        let page = store
            .delete_finished_task_texts(ROOT, 30, &after, NOW, stored_title)
            .unwrap();
        pages.push(page.deleted);
        let Some(next) = page.next else { break };
        after = next;
    }
    assert_eq!(pages.iter().sum::<usize>(), 40);
    assert!(
        pages.iter().all(|deleted| *deleted <= PAGE_TASKS),
        "{pages:?}"
    );
    assert_eq!(pages[0], 0, "a page of kept tasks takes no writer");
    let wrote = pages.iter().filter(|deleted| **deleted > 0).count();
    assert_eq!(store.writer_access_call_count() - writers, wrote);
}

#[test]
fn the_mover_and_the_expiry_agree_on_a_moved_task() {
    let scratch = ScratchDir::new("task-text-mover");
    let store = Arc::new(open(&scratch));
    let mover = PayloadArchiveMover::new(Arc::clone(&store));
    finished(&store, "bg_t", 1);
    mover.run().unwrap();
    assert_eq!(expire(&store, 30), 1);
    assert_eq!(mover.run().unwrap().selected, 0);
    assert!(deleted(&store, "bg_t"));
}

#[test]
fn finding_due_tasks_reads_only_the_index_and_single_rows() {
    let scratch = ScratchDir::new("task-text-plans");
    let store = open(&scratch);
    let plan = |sql: &str| {
        store
            .with_read(|c| {
                let mut statement = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let unbound = vec![rusqlite::types::Null; statement.parameter_count()];
                let steps = statement
                    .query_map(rusqlite::params_from_iter(unbound), |r| {
                        r.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(steps)
            })
            .unwrap()
    };
    for sql in [NEXT_ROOT_SQL, PAGE_SQL] {
        let steps = plan(sql);
        assert_eq!(steps.len(), 1, "{steps:?}");
        assert!(
            steps[0].starts_with("SEARCH manager_task USING"),
            "{steps:?}"
        );
        assert!(
            steps[0].contains("manager_task_text_expiry_idx (<expr>"),
            "{steps:?}"
        );
    }
    assert!(
        plan(PAGE_SQL)[0].contains("<expr>=? AND <expr>>? AND <expr><?"),
        "{:?}",
        plan(PAGE_SQL)
    );
    // The ids of a settlement under way are a JSON list, not a table.
    let scans = |steps: &[String]| {
        steps
            .iter()
            .any(|step| step.starts_with("SCAN") && !step.contains("VIRTUAL TABLE"))
    };
    let steps = plan(ITEM_PAGE_SQL);
    assert!(
        steps[0].contains("work_items_brief_expiry_idx (<expr>>?"),
        "{steps:#?}"
    );
    for sql in [
        ITEM_PAGE_SQL,
        ITEM_DELETABLE_SQL,
        &*ITEM_READ_SQL,
        &*ITEM_DELETE_SQL,
        SLICE_LAUNCHES_SQL,
        SLICE_ADDENDA_SQL,
        MINT_SQL,
    ] {
        let steps = plan(sql);
        assert!(!scans(&steps), "{steps:#?}");
        assert!(
            !steps.iter().any(|step| step.contains("TEMP B-TREE")),
            "{steps:#?}"
        );
    }
    for sql in [&*READ_SQL, &*DELETE_SQL] {
        let steps = plan(sql);
        assert!(!scans(&steps), "{steps:#?}");
        assert!(
            !steps.iter().any(|step| step.contains("TEMP B-TREE")),
            "{steps:#?}"
        );
        let items = steps
            .iter()
            .position(|s| s.starts_with("SEARCH w "))
            .unwrap();
        assert!(
            steps[items - 1].contains("work_item_executions_b"),
            "the item check starts at the task's own links: {steps:#?}"
        );
    }
}

fn item(store: &AlfonsoCoreStore, id: &str, title: &str, closed: i64, task: Option<&str>) {
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO work_items(id,type,title,description,status,created_at,updated_at,completed_at,
                    run_defaults_json,origin_directory)
                 VALUES(?1,'task',?2,?3,'done',1,?4,?4,'{\"root\":\"/repo\"}','/elsewhere')",
                params![id, title, BRIEF, closed],
            )?;
            if let Some(task) = task {
                c.execute(
                    "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
                     VALUES(?1||?2,?1,?2,1)",
                    params![id, task],
                )?;
            }
            Ok(())
        })
        .unwrap();
}

/// Deletes the briefs of the closed items that are due with 30 days everywhere.
fn expire_items(store: &AlfonsoCoreStore) -> usize {
    let mut after = Some(TextCursor::default());
    let mut deleted = 0;
    while let Some(at) = after {
        let (found, next) = store.closed_item_briefs(&at, NOW).unwrap();
        let due: Vec<_> = found
            .into_iter()
            .filter(|item| item.root.is_none() || item.due(30, NOW))
            .collect();
        let mut rest = &due[..];
        while !rest.is_empty() {
            let (count, done) = store
                .delete_closed_item_briefs(rest, NOW, stored_title)
                .unwrap();
            deleted += count;
            rest = &rest[done..];
        }
        after = next;
    }
    deleted
}

/// The title and brief of an item, checked against its mark.
fn brief(store: &AlfonsoCoreStore, id: &str) -> (String, Option<String>) {
    let item = store.get_item(id).unwrap().unwrap();
    assert_eq!(
        item.description_deleted_at,
        item.description.is_none().then_some(NOW),
        "{id}: a mark must match its text"
    );
    (item.title, item.description)
}

fn has_brief(store: &AlfonsoCoreStore, id: &str) -> bool {
    brief(store, id).1.is_some()
}

#[test]
fn an_items_brief_goes_with_the_texts_of_its_last_task() {
    let scratch = ScratchDir::new("item-brief-tasks");
    let store = open(&scratch);
    // Closed a moment ago: the tasks decide, not the day the item closed.
    item(&store, "wi", "Lamp", NOW - QUIET_WINDOW_MS, Some("bg_1"));
    execute(
        &store,
        "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at) VALUES('x2','wi','bg_2',2)",
    );
    finished(&store, "bg_1", DUE);
    finished(&store, "bg_2", DUE + 1);
    assert_eq!(expire(&store, 30), 1);
    assert_eq!(
        expire_items(&store),
        0,
        "the second task still has its texts"
    );
    assert!(has_brief(&store, "wi"));
    execute(&store, "UPDATE manager_task SET completed_at=1");
    assert_eq!(expire(&store, 30), 1);
    assert_eq!(expire_items(&store), 1);
    assert_eq!(brief(&store, "wi"), ("Lamp".into(), None));
    assert_eq!(expire_items(&store), 0, "a brief is deleted once");
}

#[test]
fn an_item_that_never_had_a_task_counts_from_the_day_it_closed() {
    let scratch = ScratchDir::new("item-brief-no-task");
    let store = open(&scratch);
    item(&store, "wi_due", "Lamp", DUE, None);
    item(&store, "wi_early", "Lamp", DUE + 1, None);
    // Cancelling an item doesn't always store when.
    item(&store, "wi_undated", "Lamp", DUE, None);
    execute(
        &store,
        "UPDATE work_items SET completed_at=NULL,status='cancelled' WHERE id='wi_undated'",
    );
    let (found, _) = store
        .closed_item_briefs(&TextCursor::default(), NOW)
        .unwrap();
    assert!(found.iter().all(|item| item.root.as_deref() == Some(ROOT)));
    assert_eq!(expire_items(&store), 2);
    assert!(!has_brief(&store, "wi_due"));
    assert!(!has_brief(&store, "wi_undated"));
    assert!(has_brief(&store, "wi_early"));
}

#[test]
fn every_reason_to_keep_an_items_brief_holds_on_its_own() {
    let campaign = "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,
            created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
         VALUES('ct','spec','manager','/campaign','{}','{}','fanout',1,1,'/campaign','project',0);
         INSERT INTO campaign(campaign_id,phase,created_at,updated_at) VALUES('ct','dispatch',1,1);
         UPDATE work_items SET campaign_id='ct',campaign_revision=1,campaign_role='s1';";
    for (reason, hold, release) in [
        (
            "open",
            "UPDATE work_items SET status='open'",
            "UPDATE work_items SET status='done'",
        ),
        (
            "campaign running",
            campaign,
            "UPDATE campaign SET phase='failed'",
        ),
        (
            "settlement under way",
            SETTLING,
            "UPDATE work_settlement_saga SET outcome='settled'",
        ),
        (
            "written a moment ago",
            "UPDATE work_items SET updated_at=99999999999",
            "UPDATE work_items SET updated_at=1",
        ),
        (
            "an epic",
            "UPDATE work_items SET type='epic'",
            "UPDATE work_items SET type='decision'",
        ),
        (
            "somebody's own plan",
            "UPDATE work_items SET run_defaults_json=NULL",
            "UPDATE work_items SET run_defaults_json='{}'",
        ),
        (
            "a verification item",
            "UPDATE work_items SET campaign_id='gone',campaign_revision=1,campaign_role='s1v'",
            "UPDATE work_items SET campaign_role='s1'",
        ),
    ] {
        let scratch = ScratchDir::new("item-brief-hold");
        let store = open(&scratch);
        item(&store, "wi", "Lamp", DUE, None);
        execute(&store, hold);
        assert_eq!(expire_items(&store), 0, "{reason}");
        assert!(has_brief(&store, "wi"), "{reason}");
        execute(&store, release);
        assert_eq!(expire_items(&store), 1, "{reason} is over");
    }
}

#[test]
fn an_item_reopened_or_rewritten_before_the_writer_starts_keeps_its_brief() {
    let scratch = ScratchDir::new("item-brief-recheck");
    let store = open(&scratch);
    item(&store, "wi", "Lamp", DUE, None);
    let quiet = NOW - QUIET_WINDOW_MS;
    let found = store
        .closed_item_briefs(&TextCursor::default(), NOW)
        .unwrap()
        .0;
    for (reason, change) in [
        ("reopened", "UPDATE work_items SET status='open'"),
        (
            "closed again later",
            "UPDATE work_items SET status='done',completed_at=completed_at+1",
        ),
        (
            "rewritten",
            "UPDATE work_items SET completed_at=completed_at-1,description='new'",
        ),
    ] {
        let read = store
            .with_read(|c| read_brief(c, &found[0], quiet, stored_title))
            .unwrap()
            .unwrap();
        execute(&store, change);
        let deleted = store
            .with_conn(|c| delete_brief(c, &read, quiet, NOW))
            .unwrap();
        assert_eq!(deleted, 0, "{reason}");
        execute(
            &store,
            &format!("UPDATE work_items SET status='done',completed_at={DUE}"),
        );
    }
    assert!(has_brief(&store, "wi"));
}

#[test]
fn a_title_that_came_from_the_brief_is_stored_when_the_brief_goes() {
    let scratch = ScratchDir::new("item-brief-title");
    let store = open(&scratch);
    for (id, title) in [("own", "Lamp"), ("start", "Fix the"), ("none", "")] {
        finished(&store, &format!("bg_{id}"), DUE);
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET description=NULLIF(?2,'') WHERE background_task_id=?1",
                    params![format!("bg_{id}"), title],
                )
            })
            .unwrap();
        item(&store, &format!("wi_{id}"), title, DUE, None);
    }
    assert_eq!(expire(&store, 30), 3);
    assert_eq!(expire_items(&store), 3);
    for (id, task_title, item_title) in [
        ("own", "Lamp", "Lamp"),
        ("start", "Task: Fix the lamp.", "WorkItem: Fix the lamp."),
        ("none", "Task: Fix the lamp.", "WorkItem: Fix the lamp."),
    ] {
        let task = store.get_task(&format!("bg_{id}")).unwrap().unwrap();
        assert_eq!(task.description.as_deref(), Some(task_title), "{id}");
        assert_eq!(brief(&store, &format!("wi_{id}")).0, item_title, "{id}");
    }
}

#[test]
fn a_finished_campaign_keeps_no_copy_of_its_slices_briefs() {
    let scratch = ScratchDir::new("item-brief-campaign");
    let store = open(&scratch);
    item(&store, "wi_1", "Slice one", DUE, Some("bg_1"));
    item(&store, "wi_2", "Slice two", DUE + 1, None);
    execute(
        &store,
        "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,
            created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
         VALUES('ct','spec','manager','/campaign','{}','{}','done',1,1,'/campaign','project',0);
         INSERT INTO campaign(campaign_id,phase,created_at,updated_at) VALUES('ct','done',1,1);
         UPDATE work_items SET campaign_id='ct',campaign_revision=1,campaign_role='s'||substr(id,4),
            run_defaults_json=NULL,origin_directory=NULL;
         INSERT INTO work_graph_mint(campaign_id,revision,epic_id,payload_hash,payload_json,rigor,verifier_inventory,created_at)
         VALUES('ct',1,'wi_e','mint-hash','{\"slices\":1}','R1',0,1);
         INSERT INTO work_slice_owner_addendum(item_id,ordinal,owner_session,text,created_at) VALUES('wi_1',1,'head','more',1);
         INSERT INTO work_dispatch_intent(intent_id,item_id,campaign_id,campaign_revision,bg_task_id,launch_payload_json,launch_payload_hash,state,created_at)
         VALUES('di','wi_1','ct',1,'bg_1','{\"prompt\":1}','launch-hash','settled',1);",
    );
    finished(&store, "bg_1", DUE);
    let copies = || {
        store
            .with_read(|c| {
                c.query_row(
                    "SELECT (SELECT payload_json||payload_hash FROM work_graph_mint),
                        (SELECT launch_payload_json||launch_payload_hash FROM work_dispatch_intent),
                        (SELECT count(*) FROM work_slice_owner_addendum)",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, i64>(2)?,
                        ))
                    },
                )
            })
            .unwrap()
    };
    // The slice without a task has no folder of its own.
    let (found, _) = store
        .closed_item_briefs(&TextCursor::default(), NOW)
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].root.as_deref(), Some("/campaign"));
    assert_eq!(expire(&store, 30), 1);
    assert_eq!(expire_items(&store), 1);
    assert_eq!(
        copies(),
        (r#"{"slices":1}mint-hash"#.into(), "{}launch-hash".into(), 0),
        "the request that made the slices stays until the last brief goes"
    );
    execute(&store, "UPDATE work_items SET completed_at=1");
    assert_eq!(expire_items(&store), 1);
    assert_eq!(copies().0, "{}mint-hash");
}

#[test]
fn a_brief_written_after_the_deletion_is_present_again() {
    let scratch = ScratchDir::new("item-brief-rewritten");
    let store = open(&scratch);
    finished(&store, "bg_t", DUE);
    item(&store, "wi", "Lamp", DUE, Some("bg_t"));
    expire(&store, 30);
    assert_eq!(expire_items(&store), 1);
    execute(
        &store,
        "UPDATE work_items SET description='new'; UPDATE manager_task SET prompt='new';",
    );
    assert_eq!(brief(&store, "wi").1.as_deref(), Some("new"));
    let task = store.get_task("bg_t").unwrap().unwrap();
    assert_eq!(
        (task.prompt.as_deref(), task.prompt_deleted_at),
        (Some("new"), None)
    );
}
