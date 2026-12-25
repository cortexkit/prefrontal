//! The life of one delegated task through the head's own tool, from its launch
//! to the day its chat is deleted: afterwards no table holds its brief.

use super::*;
use crate::payload_archive_worker::expiry::{step, Lap, Step};
use prefrontal_base::task_lifecycle::{
    work_prompt_items::CompletionFreshness,
    work_test_support::{read_only_worker_plan_spec, BrocaWorkerTest},
};
use prefrontal_core::effects::{dispatch::DispatchOutcome, store::EffectStore};
use prefrontal_core_store::payload_archive::PayloadArchiveMover;

const HOUR_MS: i64 = 60 * 60 * 1000;
const DAY_MS: i64 = 24 * HOUR_MS;
const SECRET: &str = "The marmalade lighthouse hums at midnight";
const REPORT: &str = "Parser done and the walrus agrees";

/// Every `table.column` of the database that holds `needle`.
fn holders(path: &Path, needle: &str) -> Vec<String> {
    let db = rusqlite::Connection::open(path).unwrap();
    let names = |sql: &str| -> Vec<String> {
        db.prepare(sql)
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let mut found = Vec::new();
    for table in names("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name") {
        for column in names(&format!("SELECT name FROM pragma_table_info('{table}')")) {
            let sql = format!(
                "SELECT EXISTS(SELECT 1 FROM \"{table}\"
                 WHERE instr(CAST(\"{column}\" AS BLOB),CAST(?1 AS BLOB))>0)"
            );
            if db.query_row(&sql, [needle], |row| row.get(0)).unwrap() {
                found.push(format!("{table}.{column}"));
            }
        }
    }
    found
}

/// What can keep a task's texts, for the message of a failed run.
fn state(path: &Path) -> Vec<String> {
    let db = rusqlite::Connection::open(path).unwrap();
    [
        "SELECT json_array(background_task_id,task_state,finalized_at,time_updated,completed_at,started_at,
            worktree_reclaimed_at,worktree_json) FROM manager_task",
        "SELECT json_array(id,status,completed_at,updated_at) FROM work_items",
        "SELECT json_array(effect_id,effect_type,target_session,status) FROM effect_intent",
        "SELECT json_array(session_id,run_id,state,ended_at_ms) FROM owned_execution_runner",
        "SELECT json_array(request_id,task_id,answered_at,canceled_at) FROM ask_requests",
        "SELECT json_array(background_task_id,last_active_status_at,last_control_event_at)
            FROM manager_task_run_heartbeat",
        "SELECT json_array(outcome,affected_items_json) FROM work_settlement_saga",
    ]
    .iter()
    .flat_map(|sql| {
        db.prepare(sql)
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<String>>>()
            .unwrap()
    })
    .collect()
}

async fn wait_until<T>(what: &str, mut ready: impl FnMut() -> Option<T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            if let Some(value) = ready() {
                break value;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} didn't happen"))
}

#[tokio::test]
async fn nothing_holds_a_finished_workers_brief_once_its_chat_is_gone() {
    let f = queued_launch_fixture_with_routing(Arc::new(ProgramRouting)).await;
    let (store, manager) = (&f.state.store, &f.state.manager);
    let repo = f.head.route_origin_path.clone();
    // The settings that say how long the project keeps its workers' chats.
    prefrontal_core_module::core_config::applied::fixtures::publish_process_project(
        &repo,
        json!({"session_retention":{"masons":30}}),
    );
    let store_file = repo.join("store.sqlite");
    let archive_file = repo.join("archive.db");
    let edit = |sql: &str| {
        rusqlite::Connection::open(&store_file)
            .unwrap()
            .execute_batch(sql)
            .unwrap()
    };
    let git = |dir: &Path, args: &[&str]| {
        let output = prefrontal_core_module::worktree::core_git_command(dir)
            .args(["-c", "user.name=Test", "-c", "user.email=test@example.test"])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    let row = |item: &str| {
        prefrontal_base::agent_details::build_work_row(store, json!({"id": item}), 1).unwrap()
    };
    let sent = || DispatchOutcome::Result {
        result_json: "{}".into(),
    };
    *manager.work.broca_worker_test.lock().unwrap() = Some(BrocaWorkerTest {
        compositions: vec![Ok(read_only_worker_plan_spec("mason")); 4].into(),
        allow_paths: vec![],
        sends: (0..4).map(|_| sent()).collect(),
    });

    // The head starts the worker and gives no title of its own.
    let mut args = launch_args();
    args["prompt"] = json!(format!(
        "# Goal\n\nTeach the parser to skip comments. Keep the tests.\n\n{SECRET}.\n\nReport at the end."
    ));
    args.as_object_mut().unwrap().remove("title");
    let launched = direct_work(&f, args, "life-run").await;
    let item = launched
        .split(|ch: char| !(ch.is_alphanumeric() || ch == '_'))
        .find(|word| word.starts_with("wi_"))
        .unwrap_or_else(|| panic!("{launched}"))
        .to_owned();
    let task = store.executions(&item).unwrap().remove(0);
    manager.work.release_slot("bg_slot_holder");
    manager
        .work
        .promote_prompt_slots_for_test(manager.owned_work_context())
        .await;
    let running = wait_until("the worker's start", || {
        store
            .get_task(&task)
            .unwrap()
            .filter(|task| task.task_state.as_deref() == Some("running"))
    })
    .await;
    // A message to the running worker repeats the sentence.
    store
        .record_worker_prompt(&task, "life-message", &format!("Remember: {SECRET}."), 1)
        .unwrap();
    let held = holders(&store_file, SECRET);
    for column in [
        "effect_intent.payload_json",
        "manager_task.initial_prompt_json",
        "manager_task.prompt",
        "work_items.description",
        "worker_prompt.body",
    ] {
        assert!(held.contains(&column.to_owned()), "{column}: {held:?}");
    }
    let before = row(&item);
    assert!(before["prompt"].as_str().unwrap().contains(SECRET));

    // It commits, writes a report and finishes; the head merges and settles.
    let tree: prefrontal_core_module::worktree::TaskWorktree =
        serde_json::from_str(running.worktree_json.as_deref().unwrap()).unwrap();
    let checkout = PathBuf::from(&tree.path);
    for (file, text) in [
        ("src/parser.txt", "skips comments\n"),
        (".cortexkit/internal-docs/research/parser.md", REPORT),
    ] {
        std::fs::create_dir_all(checkout.join(file).parent().unwrap()).unwrap();
        std::fs::write(checkout.join(file), text).unwrap();
    }
    git(&checkout, &["add", "src/parser.txt"]);
    git(&checkout, &["commit", "-qm", "skip comments"]);
    let tip = git(&checkout, &["rev-parse", "HEAD"]);
    let ports = manager.work_context().ports;
    let gone = CompletionFreshness::ConfirmedGone;
    assert!(
        manager
            .work
            .claim_completion(ports, &running, i64::MAX, gone)
            .await
    );
    let completing = store.get_task(&task).unwrap().unwrap();
    let result = json!({"status":"completed","commit_sha":tip,"changed_files":["src/parser.txt"],
        "verified":[],"notes":[REPORT],"confidence":90,"least_confident":[],"mutation_evidence":[]});
    let session = running.session_id.as_deref().unwrap();
    let text = format!("<alfonso_background_result>{result}</alfonso_background_result>");
    assert!(manager
        .work
        .finalize_completed_task_with_source(ports, &completing, session, Some(text))
        .await
        .unwrap());
    git(&repo, &["merge", "--ff-only", "-q", &tip]);
    let settle = json!({"action":"settle","id":item,"merged_ref":tip,"score":90});
    let settled = direct_work(&f, settle, "life-settle").await;
    let status = store.get_item(&item).unwrap().unwrap().status;
    assert_eq!(status.as_str(), "done", "{settled}");
    let mut later = now_ms() as i64;
    for _ in 0..20 {
        if !checkout.exists() && store.worktree_reclaimed_at(&task).unwrap().is_some() {
            break;
        }
        later += HOUR_MS;
        manager.reclaim_worktrees_for_test(later).await;
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    assert!(!checkout.exists(), "the settled checkout is reclaimed");

    // The runner confirms that the chat has stopped; no runner is connected here.
    edit(
        "UPDATE effect_intent SET status='completed',settled_at=created_at
         WHERE effect_type='abort_session' AND status='sent_pending'",
    );
    // The texts move to the archive once the row has been quiet. The cleanup above
    // may have written a time that is still to come.
    let quiet_since = now_ms() as i64 - 2 * HOUR_MS;
    edit(&format!(
        "UPDATE manager_task SET time_updated={quiet_since}"
    ));
    store.prepare_archive_payload_indexes().unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    let mover = PayloadArchiveMover::new(Arc::clone(store));
    while mover.run().unwrap().moved > 0 {}
    assert_eq!(holders(&archive_file, SECRET), ["blob.bytes"]);

    // A day early nothing happens; on the day everything goes.
    let mut lap = Lap::default();
    let ended = store
        .get_task(&task)
        .unwrap()
        .unwrap()
        .completed_at
        .unwrap();
    let early = step(store, &mut lap, ended + 29 * DAY_MS).await.unwrap();
    assert_eq!(early, Step::LapDone);
    assert_eq!(row(&item)["prompt"], before["prompt"]);
    let day = later + 31 * DAY_MS;
    let first = step(store, &mut lap, day).await.unwrap();
    assert_eq!(first, Step::Deleted(1), "kept: {:#?}", state(&store_file));
    assert_eq!(step(store, &mut lap, day).await.unwrap(), Step::Deleted(1));
    assert_eq!(step(store, &mut lap, day).await.unwrap(), Step::LapDone);

    // Two things delete the rest: the hourly cleanup of sent messages, and the
    // archive's sweep, seven days after nothing names a text any longer.
    store.prune_settled_intents(day - HOUR_MS).unwrap();
    assert_eq!(holders(&store_file, SECRET), Vec::<String>::new());
    // An open store remembers when its next sweep may start, so each sweep here
    // is the first one of a store opened on a copy of the two files.
    let later_on = prefrontal_core_store::ScratchDir::new("worker-text-sweep");
    let copy = later_on.path().join("store.sqlite");
    let archive_copy = later_on.path().join("archive.db");
    for (from, to) in [(&store_file, &copy), (&archive_file, &archive_copy)] {
        rusqlite::Connection::open(from)
            .unwrap()
            .execute("VACUUM INTO ?1", [to.to_str().unwrap()])
            .unwrap();
    }
    assert_eq!(holders(&archive_copy, SECRET), ["blob.bytes"]);
    for _ in 0..2 {
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                // The name that the copied store records as its owner.
                "route-bind-scope-test",
                copy.to_string_lossy(),
            ))
            .unwrap(),
        );
        let mover = PayloadArchiveMover::new(store);
        while mover.run().unwrap().maintenance_pending {}
        drop(mover);
        rusqlite::Connection::open(&copy)
            .unwrap()
            .execute_batch(
                "UPDATE payload_archive_state SET sweep_resume_at_ms=0;
                 UPDATE payload_archive_orphan SET first_seen_ms=first_seen_ms-8*86400000;",
            )
            .unwrap();
    }
    assert_eq!(holders(&copy, SECRET), Vec::<String>::new());
    assert_eq!(holders(&archive_copy, SECRET), Vec::<String>::new());

    // The results stay, and so does the title that the list showed.
    let kept = holders(&store_file, REPORT);
    assert!(
        kept.contains(&"manager_task_result.result_text".to_owned()),
        "{kept:?}"
    );
    let docs = store.get_delivery_snapshot(&item, 1).unwrap().unwrap();
    assert!(docs.internal_docs_json.contains("research/parser.md"));
    let shown = direct_work(&f, json!({"action":"show","id":item}), "life-show").await;
    assert!(
        shown.contains(&format!("{task} deleted with its chat: instructions ")),
        "{shown}"
    );
    let after = row(&item);
    assert_eq!(after["title"], "Goal");
    assert_eq!(after["title"], before["title"]);
    assert!(after.get("prompt").is_none(), "{after}");
}

#[tokio::test]
async fn a_retry_without_the_deleted_brief_needs_the_whole_brief_again() {
    let f = queued_launch_fixture_with_routing(Arc::new(ProgramRouting)).await;
    let store = &f.state.store;
    direct_work(&f, launch_args(), "retry-first").await;
    let item = store.list_items(None).unwrap().remove(0).id;
    let task = store.executions(&item).unwrap().remove(0);
    let store_file = f.head.route_origin_path.join("store.sqlite");
    rusqlite::Connection::open(&store_file)
        .unwrap()
        .execute_batch(
            "UPDATE manager_task SET task_state='error',status_snapshot='error',recovery_state='terminal',
                completed_at=2,finalized_at=2,prompt=NULL,prompt_deleted_at=5,
                initial_prompt_json=NULL,initial_prompt_deleted_at=5
             WHERE background_task_id<>'bg_slot_holder';
             UPDATE work_items SET description=NULL,description_deleted_at=5;",
        )
        .unwrap();
    let refusal = prefrontal_base::task_lifecycle::deleted_texts::retry_refusal(&task);
    for (key, args) in [
        ("retry-bare", json!({})),
        ("retry-lists", json!({"attach":[],"allow_paths":[]})),
        ("retry-brief", json!({"prompt":"Only the lexer now"})),
    ] {
        let mut call = json!({"action":"run","id":item});
        call.as_object_mut()
            .unwrap()
            .extend(args.as_object().unwrap().clone());
        let reply = direct_work(&f, call, key).await;
        assert_eq!(reply, format!("Error: {refusal}"), "{key}");
    }
    assert_eq!(store.executions(&item).unwrap(), [task]);
    let whole = json!({"action":"run","id":item,"prompt":"Only the lexer now","attach":[],"allow_paths":[],"iq":50});
    let reply = direct_work(&f, whole, "retry-whole").await;
    assert!(
        reply.starts_with(&format!("Retried work {item}")),
        "{reply}"
    );
    let retry = store.executions(&item).unwrap().pop().unwrap();
    let prompt = store.get_task(&retry).unwrap().unwrap().prompt.unwrap();
    assert!(prompt.starts_with("Only the lexer now"), "{prompt}");
    assert!(!prompt.contains("Retry addendum"), "{prompt}");
}
