//! Limits on a worker's silence leave out the time that the computer slept.

use super::*;
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
use crate::worker_liveness::stall_watchdog::{CommitStamp, ProgressProbe};
use prefrontal_core_store::owned_execution_stall::QUIET_MS;

const MINUTE: i64 = 60_000;
const NIGHT: i64 = 8 * 60 * MINUTE;

/// The timer's passes while the computer is awake, one per minute.
fn stay_awake(rt: &ManagerRuntime, from: i64, minutes: i64) {
    for minute in 0..=minutes {
        rt.work.awake.note_pass(&rt.store, from + minute * MINUTE);
    }
}

/// A worker that went quiet before its turn was finished, and when that was.
async fn quiet_worker(task_id: &str) -> (Arc<ManagerRuntime>, String, i64) {
    let (rt, _, session) = declared_uncommitted_fixture(task_id);
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session.clone(),
            vec![unconditional_sweep_message("Halfway there.", 5_000, false)],
        );
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            assert_eq!(request["method"], "session.read");
            Ok(
                json!({"history_version":1,"incarnation":"quiet-worker","messages":[{
                "ordinal":1,"mid":"halfway","created_at_ms":5_000,"message":{"role":"assistant","content":[
                    {"type":"text","text":"Halfway there."}
                ]}}],"lineage_state":{"state":"max_steps"}}),
            )
        })
    }));
    rt.work.set_llm_runner_consumer_for_test(runner.consumer());
    rt.work
        .run_gate_eval(
            rt.work_context().ports,
            &session,
            "prov-probe",
            CandidateReason::Idle,
        )
        .await
        .unwrap();
    let candidate = rt.work.candidacy.lock().unwrap()[&session].clone();
    assert_eq!(
        candidate.soft_gate_reason.as_deref(),
        Some("missing_assistant_stop")
    );
    (rt, session, candidate.soft_gate_since.unwrap())
}

/// One pass of the ladder: the nudges sent so far, and why the worker ended if it did.
async fn ladder(rt: &ManagerRuntime, task_id: &str, at: i64) -> (i64, Option<String>) {
    rt.work
        .worker_liveness_run_stall_ladder(rt.work_context().ports, at)
        .await;
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    (
        effect_type_count(rt, task_id, "prompt_session"),
        task.terminal_reason,
    )
}

#[tokio::test]
async fn sleep_neither_nudges_nor_ends_a_quiet_worker() {
    let id = "bg_quiet_over_night";
    let (rt, _, quiet_since) = quiet_worker(id).await;
    stay_awake(&rt, quiet_since, 1);
    let woke = quiet_since + MINUTE + NIGHT;
    // The ladder can run before the timer notes the sleep.
    assert_eq!(ladder(&rt, id, woke).await, (0, None));
    stay_awake(&rt, woke, 4);
    assert_eq!(ladder(&rt, id, woke + 4 * MINUTE).await, (1, None));

    let woke = woke + 4 * MINUTE + NIGHT;
    assert_eq!(ladder(&rt, id, woke).await, (1, None));
    stay_awake(&rt, woke, 15);
    assert_eq!(ladder(&rt, id, woke + 5 * MINUTE).await, (2, None));
    assert_eq!(
        ladder(&rt, id, woke + 15 * MINUTE).await,
        (2, Some("stalled".into()))
    );
}

#[tokio::test]
async fn a_quiet_worker_is_not_ended_before_a_nudge_had_its_time() {
    let id = "bg_quiet_without_nudge";
    let (rt, _, quiet_since) = quiet_worker(id).await;
    let first = quiet_since + 60 * MINUTE;
    assert_eq!(ladder(&rt, id, first).await, (1, None));
    assert_eq!(ladder(&rt, id, first + 4 * MINUTE).await, (1, None));
    assert_eq!(
        ladder(&rt, id, first + 5 * MINUTE).await,
        (1, Some("stalled".into()))
    );
}

/// A worker that no nudge reaches would keep its place in the project forever.
#[tokio::test]
async fn a_quiet_worker_that_no_nudge_reaches_is_ended_too() {
    for (id, stuck_prompt) in [("bg_quiet_refused", false), ("bg_quiet_stuck", true)] {
        let (rt, session, quiet_since) = quiet_worker(id).await;
        let outcome = |outcome| {
            *rt.work.dispatch_outcome_override.lock().unwrap() = Some(outcome);
        };
        if stuck_prompt {
            // Its run has ended, so this prompt never settles.
            outcome(DispatchOutcome::WaitingOnRun {
                run_id: "ended-run".into(),
            });
            assert!(
                rt.work
                    .send_stall_nudge(rt.work_context().ports, &session, "prov-probe")
                    .await
            );
        }
        outcome(DispatchOutcome::Terminal {
            error_code: Some("session_missing".into()),
            error_json: None,
        });
        for minute in 5..20 {
            let (_, ended) = ladder(&rt, id, quiet_since + minute * MINUTE).await;
            assert_eq!(ended, None, "{id}, minute {minute}");
        }
        let (prompts, ended) = ladder(&rt, id, quiet_since + 20 * MINUTE).await;
        assert_eq!(ended.as_deref(), Some("stalled"), "{id}");
        // One refused try per pass, and none while the older prompt is open.
        let tries = if stuck_prompt { 1..=1 } else { 1..=15 };
        assert!(tries.contains(&prompts), "{id}: {prompts}");
    }
}

/// The first try can come late, for example after a wait of the worker's runner. It starts the
/// time in which a nudge may still get through.
#[tokio::test]
async fn a_refused_first_nudge_after_the_ceiling_ends_no_worker_at_once() {
    let id = "bg_quiet_refused_late";
    let (rt, _, quiet_since) = quiet_worker(id).await;
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::NotSent);
    let first = quiet_since + 60 * MINUTE;
    for minute in [0, 14] {
        assert_eq!(ladder(&rt, id, first + minute * MINUTE).await.1, None);
    }
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    assert_eq!(ladder(&rt, id, first + 14 * MINUTE).await.1, None);
    // This nudge got through and has its own five minutes.
    assert_eq!(ladder(&rt, id, first + 18 * MINUTE).await.1, None);
    assert_eq!(
        ladder(&rt, id, first + 19 * MINUTE).await.1.as_deref(),
        Some("stalled")
    );
}

#[tokio::test]
async fn sleep_makes_no_tool_call_look_stalled() {
    let asleep = STALL_WATCH_NOW;
    let woke = asleep + NIGHT;
    // Minutes in the call and since the last commit when the computer went to sleep, and minutes
    // awake after which the head hears of the call.
    for (in_call, since_commit, told_after) in [(5, 20, 25), (29, 1, 9)] {
        let rt = runtime();
        let id = "bg_call_over_night";
        seed_stall_watch_worker(
            &rt,
            id,
            40 * MINUTE,
            ProgressProbe {
                worktree_present: true,
                last_commit: Some(CommitStamp {
                    at: asleep - since_commit * MINUTE,
                    subject: "mason: a step".into(),
                }),
                ..Default::default()
            },
            None,
        );
        stall_watch_transcript(
            &rt,
            id,
            Some("call_build"),
            Some(asleep - in_call * MINUTE),
            "cargo build",
        );
        stay_awake(&rt, asleep, 0);
        let watch = |at: i64| {
            rt.work
                .worker_liveness_run_stall_watchdog(rt.work_context().ports, at)
        };
        assert_eq!(watch(woke).await, 0);
        stay_awake(&rt, woke, told_after);
        assert_eq!(watch(woke + (told_after - 1) * MINUTE).await, 0);
        assert_eq!(watch(woke + told_after * MINUTE).await, 1);
        assert_eq!(stall_notices(&rt, id).len(), 1);
    }
}

#[tokio::test]
async fn a_quiet_worker_with_an_owner_gets_its_full_time_after_a_sleep() {
    let id = "bg_owned_over_night";
    let rt = owned_runner_stall_fixture(id);
    let asleep = STALL_WATCH_NOW + 5 * MINUTE;
    stay_awake(&rt, STALL_WATCH_NOW, 5);
    let scan = |at: i64| {
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, at)
    };
    let woke = asleep + NIGHT;
    assert_eq!(scan(woke).await, 0);
    stay_awake(&rt, woke, QUIET_MS / MINUTE);
    assert_eq!(scan(woke + QUIET_MS - MINUTE).await, 0);
    let told = woke + QUIET_MS;
    assert_eq!(scan(told).await, 1);
    let stall = rt.store.owned_task_stall(id, told).unwrap().unwrap();
    assert_eq!(stall.since_ms, told);

    // The head knows of this stall. It hears of it again after a sleep, but not that it ended.
    let later = told + 90 * MINUTE;
    assert_eq!(scan(later).await, 1);
    assert_eq!(rt.store.owned_task_stall(id, later).unwrap(), Some(stall));
}
