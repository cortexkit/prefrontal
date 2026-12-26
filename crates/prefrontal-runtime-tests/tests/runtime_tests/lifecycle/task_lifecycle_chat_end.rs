//! The passes that look at running workers again and again read only the end of their
//! chats, however long those are.

use super::task_lifecycle::{refused_prompt, revived_follow_up_fixture};
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::work_launch_items::{
    INITIAL_PROMPT_RECONCILE_DEADLINE_MS, REVIVAL_PROMPT_UNDELIVERED,
};
use crate::manager_runtime::ManagerRuntime;
use crate::test_runtime::head_notices::register_parent_heads;
use crate::test_runtime::worker_liveness::{
    script_stall_watch_broca_step, seed_stall_watch_worker, STALL_WATCH_NOW,
};
use crate::test_support::runner::{
    chat_calls, chat_history, chat_reads, chat_result, chat_runner, ScriptedBroca,
};
use crate::worker_liveness::stall_watchdog::{
    stall_watch_state, ProgressProbe, StallKind, StallWatchState, ToolSighting,
};
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::Value;
use std::sync::Arc;

const MINUTE: i64 = 60_000;
/// Model Runner and the runner that hosts other harnesses.
const RUNNERS: [(&str, &str); 2] = [
    ("broca", "broca"),
    ("thalamus-opencode", "thalamus-harness"),
];

fn put_on_runner(
    rt: &ManagerRuntime,
    task: &str,
    (substrate, module): (&str, &str),
    rows: Vec<Value>,
) -> Arc<ScriptedBroca> {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE manager_task SET substrate=?2 WHERE background_task_id=?1",
            [task, substrate],
        )
        .unwrap();
    let runner = chat_runner(rows);
    rt.work
        .set_llm_runner_consumer_for_test(runner.consumer_for_runner(rt.store.clone(), module));
    runner
}

/// A worker that began four hours ago and whose runner serves `rows` as its chat.
fn watched_worker(
    rt: &Arc<ManagerRuntime>,
    task: &str,
    runner: (&str, &str),
    rows: Vec<Value>,
) -> Arc<ScriptedBroca> {
    seed_stall_watch_worker(rt, task, 240 * MINUTE, ProgressProbe::default(), None);
    script_stall_watch_broca_step(rt, task, None);
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .clear();
    put_on_runner(rt, task, runner, rows)
}

async fn watch(rt: &Arc<ManagerRuntime>, now: i64) -> usize {
    rt.work
        .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
        .await
}

fn stall_watch(rt: &ManagerRuntime, task: &str) -> StallWatchState {
    let task = rt.store.get_task(task).unwrap().unwrap();
    stall_watch_state(task.progress_json.as_deref())
}

fn assert_newest_pages(reads: &[Value]) {
    for read in reads {
        assert!(read["from_ordinal"].is_null(), "{read}");
        assert_eq!(read["limit"], 20);
        assert_eq!(read["max_bytes"], 256 * 1024);
    }
}

#[tokio::test]
async fn the_stall_watch_reads_one_small_page_per_pass_and_still_finds_the_running_call() {
    let task = "bg_long_chat";
    for runner in RUNNERS {
        let rt = runtime();
        let began = STALL_WATCH_NOW - 5 * MINUTE;
        let mut rows = chat_history(2_500, began - 1_000);
        rows.push(chat_calls(5_001, began, &["open"]));
        let runner = watched_worker(&rt, task, runner, rows);

        for pass in 0..3 {
            assert_eq!(watch(&rt, STALL_WATCH_NOW + pass * MINUTE).await, 0);
            assert_eq!(chat_reads(&runner).len() as i64, pass + 1);
        }
        assert!(stall_watch(&rt, task).verdict.is_none());

        // The call has now run for 45 minutes. The pass that finds this looks once more
        // before it tells anyone.
        assert_eq!(watch(&rt, began + 45 * MINUTE).await, 1);
        let reads = chat_reads(&runner);
        assert_eq!(reads.len(), 5);
        assert_newest_pages(&reads);
        let verdict = stall_watch(&rt, task).verdict.unwrap();
        assert_eq!(verdict.kinds, [StallKind::ToolCall]);
        assert_eq!(verdict.tool_key.as_deref(), Some("open"));
        assert_eq!(verdict.evidence.tool_name.as_deref(), Some("bash"));
        assert_eq!(verdict.evidence.tool_started_at, Some(began));
        assert_eq!(verdict.evidence.last_worker_activity_at, Some(began));
        let arguments = verdict.evidence.tool_arguments.unwrap();
        assert!(arguments.contains("make check"), "{arguments}");
    }
}

/// A step of 46 calls whose newest pages hold only results. The call `open` gets its
/// result only if `finished`.
fn wide_step(at: i64, finished: bool) -> Vec<Value> {
    let mut ids: Vec<String> = (0..45).map(|call| format!("call-{call}")).collect();
    let mut calls: Vec<&str> = ids.iter().map(String::as_str).collect();
    calls.push("open");
    let mut rows = vec![chat_calls(1, at, &calls)];
    if finished {
        ids.push("open".into());
    }
    for (ordinal, id) in (2..).zip(&ids) {
        rows.push(chat_result(ordinal, at + 1_000, id, "done"));
    }
    rows
}

/// A whole chat is read from its start; the pages of its end start later or say nothing.
fn whole_reads(runner: &ScriptedBroca) -> usize {
    let reads = chat_reads(runner);
    reads
        .iter()
        .filter(|read| read["from_ordinal"] == 0)
        .count()
}

fn remember_sighting(rt: &ManagerRuntime, task: &str, at: i64) -> Option<ToolSighting> {
    let timed = Some(ToolSighting {
        key: "open".into(),
        at,
    });
    assert!(rt.work.persist_stall_watch(
        task,
        |watch| watch.first_sighting = timed.clone(),
        STALL_WATCH_NOW,
    ));
    timed
}

#[tokio::test]
async fn a_timed_call_out_of_reach_is_still_reported_without_a_whole_read_per_pass() {
    let (task, now) = ("bg_wide_step", STALL_WATCH_NOW);
    for runner in RUNNERS {
        let rt = runtime();
        let at = now - 10 * MINUTE;
        let runner = watched_worker(&rt, task, runner, wide_step(at, false));
        let timed = remember_sighting(&rt, task, at);
        assert_eq!(watch(&rt, now).await, 0);
        assert_eq!(chat_reads(&runner).len(), 2);
        assert_eq!(stall_watch(&rt, task).first_sighting, timed);
        assert_eq!(watch(&rt, now + 19 * MINUTE).await, 0);
        assert_eq!(whole_reads(&runner), 0);

        assert_eq!(watch(&rt, now + 20 * MINUTE).await, 1);
        assert_eq!(whole_reads(&runner), 1);
        // The finding stands between two whole reads, and nobody is told twice.
        for (minute, whole) in [(21, 1), (24, 1), (25, 2), (26, 2)] {
            assert_eq!(watch(&rt, now + minute * MINUTE).await, 0);
            assert_eq!(whole_reads(&runner), whole, "minute {minute}");
            let verdict = stall_watch(&rt, task).verdict.unwrap();
            assert_eq!(verdict.kinds, [StallKind::ToolCall]);
            assert_eq!(verdict.tool_key.as_deref(), Some("open"));
            assert_eq!(verdict.evidence.tool_started_at, Some(at));
        }
    }
}

#[tokio::test]
async fn a_call_that_no_pass_ever_saw_is_reported_once_the_gap_has_lasted_as_long() {
    let (rt, task, now) = (runtime(), "bg_unseen_call", STALL_WATCH_NOW);
    let at = now - 10 * MINUTE;
    let runner = watched_worker(&rt, task, RUNNERS[0], wide_step(at, false));
    assert_eq!(watch(&rt, now).await, 0);
    assert_eq!(watch(&rt, now + 29 * MINUTE).await, 0);
    assert_eq!(whole_reads(&runner), 0);
    assert_eq!(watch(&rt, now + 30 * MINUTE).await, 1);
    assert_eq!(whole_reads(&runner), 1);
    let verdict = stall_watch(&rt, task).verdict.unwrap();
    assert_eq!(verdict.tool_key.as_deref(), Some("open"));
    assert_eq!(verdict.evidence.tool_started_at, Some(at));
}

#[tokio::test]
async fn a_call_that_finished_out_of_reach_is_not_reported() {
    let (rt, task, now) = (runtime(), "bg_finished_wide_step", STALL_WATCH_NOW);
    let at = now - 40 * MINUTE;
    let runner = watched_worker(&rt, task, RUNNERS[0], wide_step(at, true));
    remember_sighting(&rt, task, at);
    // The whole chat shows that nothing runs, so the clock starts anew.
    for pass in 0..10 {
        assert_eq!(watch(&rt, now + pass * MINUTE).await, 0);
        assert_eq!(whole_reads(&runner), 1);
    }
    let watched = stall_watch(&rt, task);
    assert!(watched.verdict.is_none() && watched.first_sighting.is_none());
}

async fn check_revived(rt: &Arc<ManagerRuntime>, now: i64) -> usize {
    rt.work
        .task_lifecycle_run_revival_prompt_delivery_checks(rt.work_context().ports, now)
        .await
}

#[tokio::test]
async fn a_revived_prompt_is_looked_up_once_per_run_at_the_end_of_the_chat() {
    let task = "bg_revived_long_chat";
    for runner in RUNNERS {
        let rt = runtime();
        let revived =
            revived_follow_up_fixture(&rt, task, "ses_revived_long_chat", refused_prompt()).await;
        let began = revived.started_at.unwrap();
        // The worker has written 40 messages since, so its prompt is no longer among the
        // newest ones.
        let runner = put_on_runner(&rt, task, runner, chat_history(2_500, began + 40_000));
        let due = began + INITIAL_PROMPT_RECONCILE_DEADLINE_MS;
        for pass in 0..3 {
            assert_eq!(check_revived(&rt, due + pass * 30_000).await, 0);
            assert_eq!(chat_reads(&runner).len(), 1);
        }

        // Another run of the same task needs its own answer.
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE manager_task SET started_at=started_at+1000 WHERE background_task_id=?1",
                [task],
            )
            .unwrap();
        assert_eq!(check_revived(&rt, due + 120_000).await, 0);
        let reads = chat_reads(&runner);
        assert_eq!(reads.len(), 2);
        assert_newest_pages(&reads);
    }
}

#[tokio::test]
async fn a_prompt_missing_at_the_end_of_a_long_chat_still_fails_the_run() {
    let task = "bg_revived_without_prompt";
    for runner in RUNNERS {
        let rt = runtime();
        register_parent_heads(&rt);
        let session = "ses_revived_without_prompt";
        let revived = revived_follow_up_fixture(&rt, task, session, refused_prompt()).await;
        let began = revived.started_at.unwrap();
        let runner = put_on_runner(&rt, task, runner, chat_history(2_500, began - 1_000));
        let due = began + INITIAL_PROMPT_RECONCILE_DEADLINE_MS;
        assert_eq!(check_revived(&rt, due).await, 1);
        let failed = rt.store.get_task(task).unwrap().unwrap();
        assert_eq!(
            failed.terminal_reason.as_deref(),
            Some(REVIVAL_PROMPT_UNDELIVERED)
        );
        // The second read confirms the first before the run is failed.
        assert_newest_pages(&chat_reads(&runner)[..2]);
    }
}
