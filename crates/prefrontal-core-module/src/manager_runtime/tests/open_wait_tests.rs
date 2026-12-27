//! Runner waits that nothing says the end of: the owner hears of one after an
//! hour, again every six hours, and once when it ends.

use super::*;
use crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test as status;

const MINUTE: i64 = 60_000;
const RUN: &str = "run_model_progress";
const WAITING: &[u8] =
    include_bytes!("../../../../../test-vectors/thalamus-held-calls-v1/waiting-run-status.json");
const ANSWERED: &[u8] =
    include_bytes!("../../../../../test-vectors/thalamus-held-calls-v1/answered-run-status.json");

fn at(minute: i64) -> i64 {
    STALL_WATCH_NOW + minute * MINUTE
}

/// The recorded status of a run held in `bash` for consent, held since `minute`.
/// The per-run status call supplies the run ID that the reply leaves out.
fn held_since(minute: i64) -> Value {
    let mut body: Value = serde_json::from_slice(WAITING).unwrap();
    assert_eq!(body["held_calls"][0]["reason"], "consent");
    body["run_id"] = json!(RUN);
    body["awaits"]["since_ms"] = json!(at(minute));
    body["held_calls"][0]["held_at_ms"] = json!(at(minute));
    body
}

fn answered() -> Value {
    let mut body: Value = serde_json::from_slice(ANSWERED).unwrap();
    body["run_id"] = json!(RUN);
    body
}

fn report(rt: &ManagerRuntime, body: Value) {
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(status(body, true));
}

/// Pass once a minute over `minutes`.
async fn passes(rt: &ManagerRuntime, minutes: std::ops::RangeInclusive<i64>) {
    for minute in minutes {
        // A read answers for five minutes. The scripted status changes at once.
        rt.broca_run_status.lock().unwrap().clear();
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, at(minute))
            .await;
    }
}

struct Told {
    minute: i64,
    reason: String,
    ended: bool,
    text: String,
}

fn told(rt: &ManagerRuntime) -> Vec<Told> {
    let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let mut rows = connection
        .prepare(
            "SELECT created_at_ms,source_json,notice_json FROM inbox_item
             WHERE family='owned_execution_stall' ORDER BY insert_seq",
        )
        .unwrap();
    rows.query_map([], |row| {
        let source: String = row.get(1)?;
        let source: Value = serde_json::from_str(&source).unwrap();
        Ok(Told {
            minute: (row.get::<_, i64>(0)? - STALL_WATCH_NOW) / MINUTE,
            reason: source["owned_execution"]["reason"].as_str().unwrap().into(),
            ended: source["moving_again"] == true,
            text: row.get(2)?,
        })
    })
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

/// The owner has got every notice so far.
fn heard(rt: &ManagerRuntime) {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE inbox_item SET state='landed',landing_kind='body',terminal_at_ms=created_at_ms
             WHERE family='owned_execution_stall' AND state='pending'",
            [],
        )
        .unwrap();
}

fn minutes(rt: &ManagerRuntime) -> Vec<i64> {
    told(rt).iter().map(|notice| notice.minute).collect()
}

/// Ten hours in one consent call whose answer was lost.
#[tokio::test]
async fn a_call_held_for_consent_for_ten_hours_tells_its_owner_twice() {
    let rt = owned_runner_stall_fixture("bg_open_wait_incident");
    report(&rt, held_since(0));
    passes(&rt, 0..=600).await;

    let told = told(&rt);
    assert_eq!(
        told.iter().map(|notice| notice.minute).collect::<Vec<_>>(),
        [60, 420],
        "one notice after an hour and one six hours later"
    );
    for (notice, opening) in told.iter().zip(["has been held in", "is still held in"]) {
        assert_eq!(notice.reason, "wait_without_known_end");
        assert!(!notice.ended);
        // STALL_WATCH_NOW is 2026-09-21 14:13 UTC.
        for fact in [
            opening,
            "its bash call",
            "since 2026-09-21 14:13 UTC",
            "reason: consent",
            "cancel it with work(",
        ] {
            assert!(notice.text.contains(fact), "{fact}: {}", notice.text);
        }
    }
}

#[tokio::test]
async fn a_wait_whose_end_is_known_never_reaches_the_owner() {
    let far = at(60 * 24);
    let held = held_since(0);
    let mut held_until = held.clone();
    held_until["awaits"]["deadline_ms"] = json!(far);
    for (name, body) in [
        ("held call with a deadline", held_until),
        ("deadline", json!({"state":"active","deadline_ms":far})),
        (
            "scheduled retry",
            json!({"state":"active","awaits":{
            "party":"runner","reason":"provider_retry","since_ms":at(0),"next_ms":far}}),
        ),
        (
            "account limit",
            json!({"state":"paused","pause_reason":"account_limit",
            "resume_not_before_ms":far,"awaits":{"party":"runner","reason":"account_limit",
            "since_ms":at(0),"next_ms":far}}),
        ),
        (
            "spend limit, which has its own notice",
            json!({"state":"paused",
            "pause_reason":"spend_limit","awaits":{"party":"runner","reason":"spend_limit",
            "since_ms":at(0)}}),
        ),
        (
            "spend_check, which the runner resumes without a notice",
            json!({"state":"paused", "reason":"spend_check",
                "awaits":{"party":"runner", "reason":"spend_check", "since_ms":at(0)}}),
        ),
    ] {
        let rt = owned_runner_stall_fixture("bg_known_end");
        let mut body = body;
        body["run_id"] = json!(RUN);
        report(&rt, body);
        passes(&rt, 0..=100).await;
        assert_eq!(minutes(&rt), Vec::<i64>::new(), "{name}");
    }
}

/// Without a held call the hour counts from the first pass that saw the wait:
/// the owner scan reads a quiet worker's status after 15 minutes.
#[tokio::test]
async fn spending_wait_is_a_worker_pause_until_the_same_run_resumes() {
    use prefrontal_core::manager::ManagerTaskStore;
    for (reason, key, deadline) in [
        ("spend_check", "spend_check_pause", None),
        (
            "spending_unsettled",
            "spending_unsettled_pause",
            Some(at(1) + 30_000),
        ),
    ] {
        let id = "bg_spend_check_run_state";
        let rt = owned_runner_stall_fixture(id);
        let task = rt.store.get_task(id).unwrap().unwrap();
        let paused = status(
            json!({"state":"paused", "run_id":RUN, "pause_reason":reason,
        "awaits":{"party":"runner", "reason":reason, "since_ms":at(1), "deadline_ms":deadline}}),
            true,
        );
        rt.remember_broca_status(&task, &paused, at(2));
        let read = || {
            prefrontal_base::work_run_state::for_task_id(&rt.store, id, None, at(3))
                .unwrap()
                .unwrap()
                .0
                .unwrap()
        };
        let pause = read();
        assert_eq!(pause.state, "paused");
        assert_eq!(pause.waiting_on.as_deref(), Some(reason));
        assert_eq!(pause.since_ms, at(1));
        let task = rt.store.get_task(id).unwrap().unwrap();
        let progress: Value = serde_json::from_str(task.progress_json.as_ref().unwrap()).unwrap();
        assert_eq!(progress[key]["run_id"], RUN);
        assert_eq!(progress[key]["deadline_ms"], json!(deadline));
        rt.remember_broca_status(
            &task,
            &status(json!({"state":"active", "run_id":RUN}), true),
            at(3),
        );
        assert_eq!(read().state, "running");
        assert!(read().waiting_on.is_none());
    }
}

#[tokio::test]
async fn spending_wait_recovery_of_a_delivered_worker_run_schedules_a_neutral_continuation() {
    use prefrontal_base::task_lifecycle::broca_resume::{
        broca_interrupt_resume_state, BrocaResumeCause,
    };
    use prefrontal_core::manager::{ManagerTaskStore, TaskStateUpdate};
    for code in ["spend_check_unavailable", "spending_unsettled"] {
        let id = "bg_spend_check_ended";
        let rt = owned_runner_stall_fixture(id);
        let task = rt.store.get_task(id).unwrap().unwrap();
        let session = task.session_id.as_deref().unwrap();
        let mut resume = broca_interrupt_resume_state(task.progress_json.as_deref());
        resume.record_resume(
            "earlier-run".into(),
            BrocaResumeCause {
                kind: code.into(),
                evidence: code.into(),
                provider: None,
                provider_health: None,
                interruption_reason: None,
            },
            at(0),
        );
        let mut progress = task
            .progress_json
            .as_deref()
            .map(serde_json::from_str::<Value>)
            .transpose()
            .unwrap()
            .unwrap_or_else(|| json!({}));
        progress["brocaInterruptResume"] = resume.to_value();
        rt.store
            .update_task_state(
                id,
                &TaskStateUpdate {
                    progress_json: Some(progress.to_string()),
                    ..Default::default()
                },
                task.row_version,
                at(0),
            )
            .unwrap();
        let terminal = status(
            json!({"state":"error", "run_id":RUN,
        "error":{"provider_code":code}, "usage":{"steps":1}}),
            true,
        );
        let now = at(1);
        for when in [now, now + 1_000] {
            let task = rt.store.get_task(id).unwrap().unwrap();
            assert!(
                rt.work
                    .handle_broca_terminal_status_inner(
                        rt.work_context().ports,
                        &task,
                        session,
                        "broca",
                        &terminal,
                        when
                    )
                    .await
            );
        }
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("running"));
        let state = broca_interrupt_resume_state(task.progress_json.as_deref());
        assert_eq!(state.count, 0);
        let retry = state.admission_retry.unwrap();
        assert_eq!(retry.run_id, RUN);
        assert_eq!(retry.retry_at, now + 2_000);
    }
}

#[tokio::test]
async fn a_wait_without_a_call_or_an_end_is_told_an_hour_after_it_was_seen() {
    let rt = owned_runner_stall_fixture("bg_open_wait_restart");
    report(
        &rt,
        json!({"state":"paused","run_id":RUN,"pause_reason":"restart",
        "awaits":{"party":"runner","reason":"restart","since_ms":at(0)}}),
    );
    passes(&rt, 0..=100).await;
    let told = told(&rt);
    assert_eq!(told.len(), 1);
    assert_eq!(told[0].minute, 75);
    assert!(
        told[0].text.contains("reason is restart"),
        "{}",
        told[0].text
    );
}

#[tokio::test]
async fn another_call_or_another_reason_starts_a_new_wait() {
    let rt = owned_runner_stall_fixture("bg_open_wait_changes");
    report(&rt, held_since(0));
    passes(&rt, 0..=99).await;

    let mut second = held_since(90);
    second["held_calls"][0]["call_key"] = json!("msg_2/call_1");
    report(&rt, second.clone());
    passes(&rt, 100..=169).await;

    // The runner keeps the time it received the call when only the reason changes.
    second["held_calls"][0]["reason"] = json!("login_handoff");
    report(&rt, second);
    passes(&rt, 170..=300).await;

    let told = told(&rt);
    let seen: Vec<_> = told
        .iter()
        .map(|notice| (notice.minute, notice.ended))
        .collect();
    assert_eq!(
        seen,
        [(60, false), (100, true), (150, false), (170, false)],
        "the second call has its own hour, and the new reason its own first notice"
    );
    for notice in [&told[2], &told[3]] {
        assert!(notice.text.contains("has been held in"), "{}", notice.text);
    }
    assert!(
        told[3].text.contains("reason: login_handoff"),
        "{}",
        told[3].text
    );
}

/// The answer to a held question was given, but the call never got it.
#[tokio::test]
async fn a_held_ask_is_told_an_hour_after_its_question_closed() {
    let id = "bg_open_wait_ask";
    let rt = owned_runner_stall_fixture(id);
    let mut ask = held_since(0);
    ask["held_calls"][0]["tool"] = json!("ask");
    ask["held_calls"][0]["provider"] = json!("basal");
    ask["held_calls"][0]["reason"] = json!("running");
    report(&rt, ask);
    record_worker_parent_wait_ask(&rt, id, &format!("ses_{id}"), "ask_open_wait", at(0));
    passes(&rt, 0..=200).await;
    assert_eq!(
        minutes(&rt),
        Vec::<i64>::new(),
        "the open question is the owner's notice"
    );

    AskStore::persist_answer(rt.store.as_ref(), "ask_open_wait", "Yes", at(200)).unwrap();
    passes(&rt, 201..=300).await;
    let told = told(&rt);
    assert_eq!(told.len(), 1);
    assert_eq!(told[0].minute, 260, "the hour counts from the answer");
    assert!(told[0].text.contains("its ask call"), "{}", told[0].text);
}

/// An open question belongs to its own call, not to one beside it.
#[tokio::test]
async fn an_open_question_does_not_hide_a_call_that_waits_for_consent() {
    let id = "bg_open_wait_beside_ask";
    let rt = owned_runner_stall_fixture(id);
    report(&rt, held_since(0));
    record_worker_parent_wait_ask(&rt, id, &format!("ses_{id}"), "ask_beside", at(0));
    passes(&rt, 0..=100).await;
    assert_eq!(minutes(&rt), [60]);
}

#[tokio::test]
async fn the_end_of_a_wait_is_told_only_to_an_owner_who_heard_of_it() {
    for (ended_at, expected) in [(50, vec![]), (70, vec![(60, false), (70, true)])] {
        let rt = owned_runner_stall_fixture("bg_open_wait_ends");
        report(&rt, held_since(0));
        passes(&rt, 0..=ended_at - 1).await;
        heard(&rt);
        report(&rt, answered());
        passes(&rt, ended_at..=ended_at + 10).await;
        let seen: Vec<_> = told(&rt)
            .iter()
            .map(|notice| (notice.minute, notice.ended))
            .collect();
        assert_eq!(seen, expected, "ended after {ended_at} minutes");
    }
}

/// The watchdog has seen the same call run since the start, which alone would be
/// told after 35 minutes.
#[tokio::test]
async fn no_other_stall_is_told_beside_an_open_wait() {
    let id = "bg_open_wait_alone";
    let rt = owned_runner_stall_fixture(id);
    rt.store
        .record_owned_tool_wait(&format!("ses_{id}"), Some(RUN), Some(at(0)), None)
        .unwrap();
    report(&rt, held_since(0));
    passes(&rt, 0..=200).await;
    let told = told(&rt);
    let seen: Vec<_> = told
        .iter()
        .map(|notice| (notice.minute, notice.reason.as_str()))
        .collect();
    assert_eq!(seen, [(60, "wait_without_known_end")]);
}

/// A status the runner didn't tell is no proof that the wait ended.
#[tokio::test]
async fn a_failed_status_read_neither_ends_nor_restarts_a_wait() {
    use prefrontal_base::test_support::runner::ScriptedBroca;
    use std::sync::atomic::{AtomicBool, Ordering};
    let rt = owned_runner_stall_fixture("bg_open_wait_unread");
    *rt.work.llm_runner_status_override.lock().unwrap() = None;
    let fails = Arc::new(AtomicBool::new(false));
    let failing = fails.clone();
    let runner = ScriptedBroca::new(Arc::new(move |_, request| {
        assert_eq!(request["method"], "run.status");
        let reply = if failing.load(Ordering::SeqCst) {
            Err(json!({"code":"transient","message":"busy","detail":{"class":"transient"}}))
        } else {
            Ok(held_since(0))
        };
        Box::pin(async move { reply })
    }));
    *runner.description.lock().unwrap() = json!({
        "majors":[{"version":"llm-runner/v1"}], "capabilities":["run_status","held_calls"]});
    rt.work.set_llm_runner_consumer_for_test(runner.consumer());

    passes(&rt, 0..=70).await;
    assert_eq!(minutes(&rt), [60]);
    fails.store(true, Ordering::SeqCst);
    passes(&rt, 71..=90).await;
    fails.store(false, Ordering::SeqCst);
    passes(&rt, 91..=430).await;
    assert_eq!(minutes(&rt), [60, 420]);
}
