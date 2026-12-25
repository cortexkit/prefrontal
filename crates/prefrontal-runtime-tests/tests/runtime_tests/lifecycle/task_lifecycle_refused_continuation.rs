//! A worker prompt whose first run the runner refuses for a moment goes out again under a
//! new send id. These tests follow the original effect through that second send.

use crate::clock::now_ms;
use crate::effect_dispatch::{EffectDispatchInput, EffectExecutor};
use crate::llm_runner_consumer::refused_send::{read_slot_prompt, SlotPrompt};
use crate::llm_runner_consumer::LlmRunnerRunState;
use crate::manager_runtime::work_settlement_items::run_scoped_finalization_ids;
use crate::manager_runtime::ManagerRuntime;
use crate::runtime_tests::consult_worktree::consult::FakeRouteCooldownRecorder;
use crate::runtime_tests::lifecycle::task_lifecycle::{
    completion_notice, observe_provider_retry_fixture, provider_retry_fixture, register_parent_head,
};
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
use crate::work_run_state::parse_llm_runner_run_state;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::effects::types::{EffectIntent, EffectStatus};
use prefrontal_core::manager::candidacy::CandidateReason;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const TASK: &str = "bg_provider_retry";
const SESSION: &str = "ses_provider_retry";
const PARENT: &str = "ses_refused_continuation_parent";
const EFFECT: &str = "work-prompt-bg_provider_retry:1643204";
const REFUSED: &str = "run-sid-refused-first";
const REFUSED_AGAIN: &str = "run-sid-refused-second";
const LIVE: &str = "run-sid-live";

fn continuation(refused_run: &str) -> String {
    format!("{EFFECT}-account-after-{refused_run}")
}

/// The runner's own record of each send id. A repeated `session.send` answers from it, as
/// Broca does, so a test can only pass by what the runner knows, not by call order.
struct Runner {
    /// The reply to the first `session.send` of an id, then the reply to every later question.
    answers: Mutex<HashMap<String, (Value, Value)>>,
    sends: Mutex<Vec<String>>,
    refusal: Value,
    finished: Mutex<bool>,
    broca: Mutex<Option<Arc<ScriptedBroca>>>,
}

fn refused(run: &str) -> Value {
    json!({"state":"finished", "run_id":run, "reason":"error"})
}

fn active(run: &str) -> Value {
    json!({"state":"active", "run_id":run})
}

fn pending() -> Value {
    json!({"state":"pending", "submission_id":"sub-continuation"})
}

fn unknown() -> Value {
    json!({"state":"active", "run_id":LIVE, "delivered":{"as":"unknown"}})
}

/// `session.send_status` fails with `code` instead of answering.
fn status_error(code: &str) -> Value {
    json!({"status_error":{"code":code, "message":"the runner gave no answer about this send"}})
}

impl Runner {
    fn new(refusal: Value) -> Arc<Self> {
        let runner = Arc::new(Self {
            answers: Mutex::default(),
            sends: Mutex::default(),
            refusal,
            finished: Mutex::new(false),
            broca: Mutex::default(),
        });
        let script = Arc::downgrade(&runner);
        let broca = ScriptedBroca::new(Arc::new(move |_, request| {
            let reply = script.upgrade().unwrap().reply(&request);
            Box::pin(async move { reply })
        }));
        let mut description: Value = serde_json::from_slice(include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-role-describe-v1/role_describe.json"
        )))
        .unwrap();
        description["capabilities"]
            .as_array_mut()
            .unwrap()
            .extend([json!("delivery_order"), json!("send_status")]);
        *broca.description.lock().unwrap() = description;
        *runner.broca.lock().unwrap() = Some(broca);
        runner.answer(EFFECT, refused(REFUSED), refused(REFUSED));
        runner
    }

    fn transient() -> Arc<Self> {
        Self::new(
            json!({"class":"transient", "provider_code":"routing_unavailable",
            "message":"account admission unavailable; nothing was written, retry the send",
            "retry_after_secs":0}),
        )
    }

    fn answer(&self, send_id: &str, first: Value, later: Value) {
        self.answers
            .lock()
            .unwrap()
            .insert(send_id.into(), (first, later));
    }

    fn sends(&self) -> Vec<String> {
        self.sends.lock().unwrap().clone()
    }

    fn reply(&self, request: &Value) -> Result<Value, Value> {
        let params = &request["params"];
        let finished = *self.finished.lock().unwrap();
        let report = json!({"mode":"submit_tool","enforcement":"enforced","validation":"passed","value":{
            "status":"completed","changed_files":[],"commit_sha":"","verified":["fixture passed"],
            "notes":[],"confidence":99,"least_confident":[],"mutation_evidence":[]
        }});
        let send_id = params["send_id"].as_str().unwrap_or_default();
        Ok(match request["method"].as_str().unwrap() {
            "session.send" => {
                let mut sends = self.sends.lock().unwrap();
                let repeated = sends.iter().any(|id| id == send_id);
                sends.push(send_id.into());
                let answers = self.answers.lock().unwrap();
                let (first, later) = answers
                    .get(send_id)
                    .unwrap_or_else(|| panic!("unexpected send {send_id}"));
                if repeated { later } else { first }.clone()
            }
            "session.send_status" => {
                if !self.sends.lock().unwrap().iter().any(|id| id == send_id) {
                    return Err(json!({"code":"unknown_send", "message":"no such send"}));
                }
                let answer = self.answers.lock().unwrap()[send_id].1.clone();
                if let Some(error) = answer.get("status_error") {
                    return Err(error.clone());
                }
                answer
            }
            "run.status" | "run.result" => {
                let run = params["run_id"].as_str().unwrap_or(LIVE);
                if run.starts_with("run-sid-refused-") {
                    json!({"state":"error", "run_id":run, "error":self.refusal, "final_message":null})
                } else if run == LIVE && !finished {
                    active(run)
                } else {
                    json!({"state":"completed", "run_id":run, "structured_output":report,
                        "final_message":{"ordinal":1,"mid":"answer","text":"done"}})
                }
            }
            "session.read" => {
                json!({"history_version":1, "incarnation":"continuation-record", "messages":[],
                "lineage_state":{"state":if finished {"completed"} else {"active"}, "last_run_id":LIVE}})
            }
            "run.cancel" => json!({}),
            method => panic!("unexpected Broca method {method}: {request}"),
        })
    }

    fn install(&self, rt: &ManagerRuntime) {
        let broca = self.broca.lock().unwrap().clone().unwrap();
        rt.work
            .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
        *rt.work.dispatch_outcome_override.lock().unwrap() = None;
        rt.work
            .unconditional_completion_sweep_transcripts
            .lock()
            .unwrap()
            .insert(SESSION.into(), vec![]);
    }
}

fn task(rt: &ManagerRuntime) -> ManagerTaskRecord {
    rt.store.get_task(TASK).unwrap().unwrap()
}

fn intent(rt: &ManagerRuntime) -> EffectIntent {
    rt.store.get_intent(EFFECT).unwrap().unwrap()
}

fn sql(rt: &ManagerRuntime, statement: &str, params: impl rusqlite::Params) {
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    assert_eq!(conn.execute(statement, params).unwrap(), 1, "{statement}");
}

fn save_state(rt: &ManagerRuntime, state: &LlmRunnerRunState) {
    rt.store
        .set_task_substrate_run_json(TASK, Some(&serde_json::to_string(state).unwrap()), now_ms())
        .unwrap();
}

fn edit_queue(rt: &ManagerRuntime, edit: impl FnOnce(&mut SlotPrompt)) {
    let task = task(rt);
    let mut queue = read_slot_prompt(&task).expect("a kept send");
    edit(&mut queue);
    rt.store
        .update_slot_prompt(
            TASK,
            Some(&serde_json::to_string(&queue).unwrap()),
            task.row_version,
            now_ms(),
        )
        .unwrap();
}

/// One pass of the recovery loop, as if every wait it could be under had ended.
async fn tick(rt: &Arc<ManagerRuntime>) {
    let now = now_ms() - 1;
    if read_slot_prompt(&task(rt)).is_some() {
        edit_queue(rt, |queue| {
            for send in &mut queue.refused_sends {
                send.retry_at = send.retry_at.min(now);
            }
        });
    }
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE effect_intent SET next_reconcile_at=?2,
         hold_recheck_at=CASE WHEN hold_recheck_at IS NULL THEN NULL ELSE ?2 END,
         error_json=CASE WHEN json_type(error_json,'$.routingWait')='object'
             THEN json_set(error_json,'$.routingWait.retry_at',?2) ELSE error_json END
         WHERE effect_id=?1 AND status IN ('sent_pending','outcome_unknown')",
        rusqlite::params![EFFECT, now],
    )
    .unwrap();
    drop(conn);
    rt.run_reconcile_tick().await;
}

/// A running worker whose head's follow-up prompt the runner accepted and then refused.
async fn refused_prompt(runner: &Runner) -> Arc<ManagerRuntime> {
    let (rt, _, _) = provider_retry_fixture("transient", false);
    register_parent_head(&rt, PARENT);
    sql(
        &rt,
        "UPDATE manager_task SET parent_session_id=?2,parent_provider_id='prov' WHERE background_task_id=?1",
        [TASK, PARENT],
    );
    // A launched worker negotiated `submit_result` with its first send; its answer is read
    // from that report.
    let mut state = parse_llm_runner_run_state(&task(&rt));
    let mut launched = state.last_send.clone().unwrap();
    let mut request = launched.request.as_ref().clone();
    request[crate::structured_output::SEND_FIELD] =
        crate::finalization_contract::MASON_RESULT_CONTRACT.send_member();
    launched.request = Arc::new(request);
    state
        .run_sends
        .insert("run-provider-1".into(), launched.clone());
    state.last_send = Some(launched);
    state.mason_submit_tool = Some(true);
    save_state(&rt, &state);
    runner.install(&rt);
    let outcome = rt
        .dispatch_effect(
            BROCA_SUBSTRATE_OWNER,
            EffectDispatchInput {
                effect_id: EFFECT.into(),
                task_id: Some(TASK.into()),
                effect_type: "prompt_session".into(),
                target_session: Some(SESSION.into()),
                owner_provider: BROCA_SUBSTRATE_OWNER.into(),
                transport: Some("in_process".into()),
                payload: json!({"target_session_id":SESSION,
                    "parts":[{"type":"text","text":"Also cover the empty list."}]}),
                reconcile_deadline: Some(now_ms() + 1),
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Deferred { .. }),
        "{outcome:?}"
    );
    assert_eq!(runner.sends(), [EFFECT]);
    let queue = read_slot_prompt(&task(&rt)).expect("the refused prompt is kept");
    assert_eq!(queue.refused_sends.len(), 1);
    assert_eq!(
        queue.refused_sends[0].recorded.send_id,
        continuation(REFUSED)
    );
    rt
}

fn assert_delivered_once(rt: &ManagerRuntime, runner: &Runner, sends: &[String]) {
    let intent = intent(rt);
    assert_eq!(intent.status, EffectStatus::Completed, "{intent:?}");
    let result: Value = serde_json::from_str(intent.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        result["prompt_receipt"]["runId"], LIVE,
        "the receipt names the continuation's run: {result}"
    );
    let task = task(rt);
    assert!(
        read_slot_prompt(&task).is_none(),
        "no refused entry remains"
    );
    let state = parse_llm_runner_run_state(&task);
    assert!(state.queued_send_ids.is_empty() && state.unknown_send_ids.is_empty());
    assert!(state.admission_retry_effects.is_empty());
    assert_eq!(
        runner.sends(),
        sends,
        "the prompt went out once per refusal"
    );
}

fn restart(previous: &ManagerRuntime, runner: &Runner) -> Arc<ManagerRuntime> {
    let next = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
        previous.store.clone(),
        previous.core_ctx.project_root.join("conn.json"),
        previous.core_ctx.sqlite_path.clone(),
        previous.core_ctx.project_root.clone(),
        Arc::new(FakeRouteCooldownRecorder::default()),
    ));
    runner.install(&next);
    next
}

/// Send the kept continuation as the retry does, and lose the outcome before it is settled.
async fn land_without_settling(rt: &ManagerRuntime) {
    edit_queue(rt, |queue| {
        queue.refused_sends[0].retry_at = now_ms() - 1;
    });
    let intent = intent(rt);
    let mut payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
    payload["refused_send_retry"] = json!(true);
    let consumer = rt
        .work
        .llm_runner_consumer_for_session(SESSION)
        .await
        .unwrap();
    let (outcome, _) = Box::pin(rt.work.llm_runner_effect_executor(consumer).execute_effect(
        EFFECT,
        "prompt_session",
        payload,
        intent.transport.as_deref(),
    ))
    .await
    .unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Result { .. }),
        "{outcome:?}"
    );
}

fn kept_sends(rt: &ManagerRuntime) -> String {
    serde_json::to_string(&read_slot_prompt(&task(rt)).unwrap()).unwrap()
}

/// Put the row back to what core stores before it sends `retry`: the send is journaled and
/// queued, the refusal before it is still `kept`, and nothing from the reply is recorded.
fn lose_the_reply(rt: &ManagerRuntime, retry: &str, kept: &str) {
    let mut state = parse_llm_runner_run_state(&task(rt));
    state.run_sends.remove(LIVE);
    state.mason_run_anchors.remove(LIVE);
    state.latest_run_id = Some("run-provider-1".into());
    state.active_run_id = None;
    state.queued_send_ids.push(retry.into());
    save_state(rt, &state);
    let row = task(rt).row_version;
    rt.store
        .update_slot_prompt(TASK, Some(kept), row, now_ms())
        .unwrap();
}

async fn follow_queue(rt: &ManagerRuntime) {
    let consumer = rt
        .work
        .llm_runner_consumer_for_session(SESSION)
        .await
        .unwrap();
    // The follower spaces out reads of a pending send.
    consumer.queued_send_polls.lock().unwrap().clear();
    rt.work
        .llm_runner_effect_executor(consumer)
        .follow_queued_sends(SESSION)
        .await
        .unwrap();
}

async fn finish_and_deliver(rt: &Arc<ManagerRuntime>, runner: &Runner) {
    *runner.finished.lock().unwrap() = true;
    runner
        .answers
        .lock()
        .unwrap()
        .values_mut()
        .for_each(|(_, later)| {
            if later["run_id"] == LIVE {
                *later = json!({"state":"finished", "run_id":LIVE, "reason":"completed",
                "delivered":{"as":"turn", "ref":LIVE}});
            }
        });
    observe_provider_retry_fixture(rt, now_ms()).await;
    let done = task(rt);
    assert_eq!(done.task_state.as_deref(), Some("completed"), "{done:?}");
    let (_, notice) = run_scoped_finalization_ids(&done);
    assert!(
        completion_notice(rt, &notice).unwrap().is_some(),
        "the head gets the worker's answer"
    );
}

#[tokio::test]
async fn a_refused_prompt_whose_continuation_lands_settles_once_and_delivers_the_answer() {
    let runner = Runner::transient();
    let rt = refused_prompt(&runner).await;
    assert_eq!(intent(&rt).status, EffectStatus::SentPending);
    runner.answer(&continuation(REFUSED), active(LIVE), active(LIVE));
    let sends = [EFFECT.to_owned(), continuation(REFUSED)];
    tick(&rt).await;
    assert_delivered_once(&rt, &runner, &sends);
    let settled = intent(&rt).settled_at;
    for _ in 0..4 {
        tick(&rt).await;
        assert_delivered_once(&rt, &runner, &sends);
        assert_eq!(intent(&rt).settled_at, settled, "the effect settles once");
    }
    let state = parse_llm_runner_run_state(&task(&rt));
    assert_eq!(state.current_run_id(), Some(LIVE));
    finish_and_deliver(&rt, &runner).await;
    assert_eq!(runner.sends(), sends);
}

/// The runner can take the continuation into its queue first and start the run later.
#[tokio::test]
async fn a_queued_continuation_settles_the_original_prompt_when_its_run_starts() {
    for followed in [true, false] {
        let runner = Runner::transient();
        let rt = refused_prompt(&runner).await;
        let retry = continuation(REFUSED);
        runner.answer(&retry, pending(), pending());
        tick(&rt).await;
        assert!(read_slot_prompt(&task(&rt)).is_none());
        for _ in 0..3 {
            tick(&rt).await;
            assert_eq!(intent(&rt).settled_at, None, "a queued send is not settled");
        }
        runner.answer(&retry, pending(), active(LIVE));
        if followed {
            follow_queue(&rt).await;
        } else {
            tick(&rt).await;
        }
        assert_delivered_once(&rt, &runner, &[EFFECT.into(), retry]);
    }
}

#[tokio::test]
async fn a_restart_between_the_landed_continuation_and_the_settle_does_not_send_again() {
    for reply_lost in [false, true] {
        let runner = Runner::transient();
        let rt = refused_prompt(&runner).await;
        let retry = continuation(REFUSED);
        runner.answer(&retry, active(LIVE), active(LIVE));
        let kept = kept_sends(&rt);
        land_without_settling(&rt).await;
        if reply_lost {
            lose_the_reply(&rt, &retry, &kept);
        }
        assert_eq!(intent(&rt).settled_at, None);
        let rt = restart(&rt, &runner);
        for _ in 0..3 {
            tick(&rt).await;
            assert_delivered_once(&rt, &runner, &[EFFECT.into(), retry.clone()]);
        }
        let state = parse_llm_runner_run_state(&task(&rt));
        assert_eq!(state.current_run_id(), Some(LIVE));
        finish_and_deliver(&rt, &runner).await;
    }
}

#[tokio::test]
async fn a_refused_continuation_keeps_the_first_refusal_time_and_counts_the_attempts() {
    for queued_first in [false, true] {
        let runner = Runner::transient();
        let rt = refused_prompt(&runner).await;
        let first = read_slot_prompt(&task(&rt)).unwrap().refused_sends[0].first_refused_at;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let retry = continuation(REFUSED);
        let reply = if queued_first {
            pending()
        } else {
            refused(REFUSED_AGAIN)
        };
        runner.answer(&retry, reply, refused(REFUSED_AGAIN));
        tick(&rt).await;
        if queued_first {
            tick(&rt).await;
        }
        let queue = read_slot_prompt(&task(&rt)).expect("the wait goes on");
        let [held] = queue.refused_sends.as_slice() else {
            panic!("one kept send, got {}", queue.refused_sends.len());
        };
        assert_eq!(held.effect_id, EFFECT);
        assert_eq!(held.recorded.send_id, continuation(REFUSED_AGAIN));
        assert_eq!(held.first_refused_at, first, "the wait keeps its start");
        assert_eq!(held.attempts, 1);
        assert_eq!(intent(&rt).settled_at, None);

        runner.answer(&continuation(REFUSED_AGAIN), active(LIVE), active(LIVE));
        for _ in 0..3 {
            tick(&rt).await;
            assert_delivered_once(
                &rt,
                &runner,
                &[EFFECT.into(), retry.clone(), continuation(REFUSED_AGAIN)],
            );
        }
    }
}

/// The original id can still be in the run state's queue when its continuation goes out, for
/// example after a lost reply. Reading it again returns the same old refusal.
#[tokio::test]
async fn a_repeated_refusal_of_the_original_does_not_restart_the_wait() {
    let runner = Runner::transient();
    let rt = refused_prompt(&runner).await;
    let first = read_slot_prompt(&task(&rt)).unwrap().refused_sends[0].first_refused_at;
    let retry = continuation(REFUSED);
    runner.answer(&retry, pending(), pending());
    tick(&rt).await;
    assert!(read_slot_prompt(&task(&rt)).is_none());
    let mut state = parse_llm_runner_run_state(&task(&rt));
    assert_eq!(state.queued_send_ids, [retry.clone()]);
    state.queued_send_ids.insert(0, EFFECT.into());
    save_state(&rt, &state);
    follow_queue(&rt).await;
    let after = task(&rt);
    assert!(
        read_slot_prompt(&after).is_none(),
        "the refusal that already sent the prompt again must not keep it a second time"
    );
    assert_eq!(
        parse_llm_runner_run_state(&after).queued_send_ids,
        [retry.clone()],
        "only the continuation is still followed"
    );
    assert_eq!(runner.sends(), [EFFECT.to_owned(), retry.clone()]);

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    runner.answer(&retry, pending(), refused(REFUSED_AGAIN));
    tick(&rt).await;
    let queue = read_slot_prompt(&task(&rt)).expect("the continuation's own refusal waits");
    assert_eq!(
        queue.refused_sends[0].recorded.send_id,
        continuation(REFUSED_AGAIN)
    );
    assert_eq!(queue.refused_sends[0].first_refused_at, first);
    assert_eq!(queue.refused_sends[0].attempts, 1);
}

#[tokio::test]
async fn an_unknown_continuation_is_neither_settled_nor_sent_again_until_it_is_known() {
    let runner = Runner::transient();
    let rt = refused_prompt(&runner).await;
    let retry = continuation(REFUSED);
    runner.answer(&retry, unknown(), unknown());
    let sends = [EFFECT.to_owned(), retry.clone()];
    for _ in 0..5 {
        // The deadline passed long ago, which must not turn "not known" into "lost".
        tick(&rt).await;
        let open = intent(&rt);
        assert_eq!(open.settled_at, None, "{open:?}");
        assert_eq!(runner.sends(), sends);
    }
    runner.answer(&retry, unknown(), active(LIVE));
    tick(&rt).await;
    assert_delivered_once(&rt, &runner, &sends);
}

/// Nothing in the run state marks these sends as unknown. Only the runner's missing answer
/// says so, and sending again on it could run the prompt twice.
#[tokio::test]
async fn a_continuation_the_runner_gives_no_answer_about_is_not_sent_again() {
    for (reply_lost, code) in [
        (false, "internal"),
        (false, "unknown_send"),
        (true, "internal"),
    ] {
        let runner = Runner::transient();
        let mut rt = refused_prompt(&runner).await;
        let retry = continuation(REFUSED);
        if reply_lost {
            runner.answer(&retry, active(LIVE), status_error(code));
            let kept = kept_sends(&rt);
            land_without_settling(&rt).await;
            lose_the_reply(&rt, &retry, &kept);
            rt = restart(&rt, &runner);
        } else {
            runner.answer(&retry, pending(), status_error(code));
            tick(&rt).await;
        }
        assert!(parse_llm_runner_run_state(&task(&rt))
            .unknown_send_ids
            .is_empty());
        let sends = [EFFECT.to_owned(), retry.clone()];
        for _ in 0..3 {
            tick(&rt).await;
            assert_eq!(
                runner.sends(),
                sends,
                "sent again without knowing (reply lost: {reply_lost}, {code})"
            );
            assert_eq!(intent(&rt).settled_at, None);
        }
        runner.answer(&retry, active(LIVE), active(LIVE));
        tick(&rt).await;
        assert_delivered_once(&rt, &runner, &sends);
    }
}

/// After a lost reply the refusal before the continuation is still kept, under the
/// continuation's id. It must not be read as the continuation's own refusal.
#[tokio::test]
async fn the_kept_refusal_is_not_reported_for_a_continuation_already_on_its_way() {
    let runner = Runner::transient();
    let rt = refused_prompt(&runner).await;
    let retry = continuation(REFUSED);
    runner.answer(&retry, active(LIVE), active(LIVE));
    let kept = kept_sends(&rt);
    land_without_settling(&rt).await;
    lose_the_reply(&rt, &retry, &kept);
    // A restart also loses the in-memory note that the send went out.
    let rt = restart(&rt, &runner);
    follow_queue(&rt).await;
    let refusal = parse_llm_runner_run_state(&task(&rt)).last_send_refusal;
    assert!(
        refusal.is_none(),
        "the earlier refusal was reported for the continuation: {refusal:?}"
    );
    assert_delivered_once(&rt, &runner, &[EFFECT.into(), retry]);
}

/// Rows stored before core kept a refused continuation's retry history have none. Core then
/// finds the newest continuation by following each refusal to the send it caused, and the
/// wait counts from the first refusal it finds that way, not from the last.
#[tokio::test]
async fn retry_history_rebuilt_from_old_refusals_keeps_its_first_time() {
    // Named so that the oldest continuation sorts last and is therefore asked about first.
    const SECOND: &str = "run-sid-refused-b";
    const THIRD: &str = "run-sid-refused-a";
    let runner = Runner::transient();
    let rt = refused_prompt(&runner).await;
    runner.answer(&continuation(REFUSED), refused(SECOND), refused(SECOND));
    runner.answer(&continuation(SECOND), refused(THIRD), refused(THIRD));
    runner.answer(&continuation(THIRD), pending(), pending());
    for _ in 0..3 {
        tick(&rt).await;
    }
    assert!(read_slot_prompt(&task(&rt)).is_none());
    let mut state = parse_llm_runner_run_state(&task(&rt));
    state.admission_retry_effects.clear();
    let mut later = state.last_send.clone().unwrap();
    later.send_id = "later-prompt".into();
    state.last_send = Some(later);
    save_state(&rt, &state);

    runner.answer(&continuation(THIRD), pending(), refused(REFUSED_AGAIN));
    tick(&rt).await;
    let first_found_by = now_ms();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    tick(&rt).await;
    tick(&rt).await;
    let queue = read_slot_prompt(&task(&rt)).expect("the newest refusal waits");
    let held = &queue.refused_sends[0];
    assert_eq!(held.recorded.send_id, continuation(REFUSED_AGAIN));
    assert_eq!(held.attempts, 2);
    assert!(
        held.first_refused_at <= first_found_by,
        "the wait started again: {} is after {first_found_by}",
        held.first_refused_at
    );

    runner.answer(&continuation(REFUSED_AGAIN), active(LIVE), active(LIVE));
    tick(&rt).await;
    assert_delivered_once(
        &rt,
        &runner,
        &[
            EFFECT.into(),
            continuation(REFUSED),
            continuation(SECOND),
            continuation(THIRD),
            continuation(REFUSED_AGAIN),
        ],
    );
}

/// The state an earlier build left behind: the continuation ran, but the original effect
/// stayed `sent_pending`, with or without a kept entry for the send that had landed.
#[tokio::test]
async fn a_prompt_left_open_after_its_continuation_landed_heals_on_the_next_pass() {
    for kept_entry in [true, false] {
        for later_turn in [false, true] {
            let runner = Runner::transient();
            let rt = refused_prompt(&runner).await;
            let retry = continuation(REFUSED);
            runner.answer(&retry, active(LIVE), active(LIVE));
            let mut kept = read_slot_prompt(&task(&rt)).unwrap();
            land_without_settling(&rt).await;
            let mut state = parse_llm_runner_run_state(&task(&rt));
            state.admission_retry_effects.clear();
            if later_turn {
                // A later prompt's run replaced the continuation's in the bounded run history.
                let mut later = state.last_send.clone().unwrap();
                later.send_id = "later-prompt".into();
                state.run_sends.clear();
                state.run_sends.insert("run-later".into(), later.clone());
                state.last_send = Some(later);
                state.latest_run_id = Some("run-later".into());
                state.active_run_id = Some("run-later".into());
            }
            save_state(&rt, &state);
            if kept_entry {
                kept.refused_sends[0].first_refused_at = now_ms();
                let row = task(&rt).row_version;
                rt.store
                    .update_slot_prompt(
                        TASK,
                        Some(&serde_json::to_string(&kept).unwrap()),
                        row,
                        now_ms(),
                    )
                    .unwrap();
                // While the entry is there, the completion gate holds a finished worker.
                assert!(rt.work.worker_session_refused_send_due(SESSION).is_some());
            }
            sql(
                &rt,
                "UPDATE effect_intent SET reconcile_attempts=1,reconcile_deadline=?2 WHERE effect_id=?1 AND status='sent_pending'",
                rusqlite::params![EFFECT, now_ms() - 600_000],
            );
            let rt = restart(&rt, &runner);
            tick(&rt).await;
            assert_delivered_once(&rt, &runner, &[EFFECT.into(), retry]);
            assert!(rt.work.worker_session_refused_send_due(SESSION).is_none());
            let state = parse_llm_runner_run_state(&task(&rt));
            let current = if later_turn { "run-later" } else { LIVE };
            assert_eq!(state.current_run_id(), Some(current));
            if !later_turn {
                let _ = rt
                    .work
                    .run_gate_eval(
                        rt.work_context().ports,
                        SESSION,
                        BROCA_SUBSTRATE_OWNER,
                        CandidateReason::Idle,
                    )
                    .await;
                finish_and_deliver(&rt, &runner).await;
            }
        }
    }
}

#[tokio::test]
async fn every_refusal_that_sends_a_continuation_settles_through_the_same_path() {
    let past = now_ms() - 1_000;
    for refusal in [
        json!({"class":"transient", "provider_code":"concurrency_full",
            "message":"the account is at its limit of runs", "resets_at_ms":past}),
        json!({"class":"transient", "provider_code":"account_limit_exhausted",
            "message":"no account is free", "resets_at_ms":past}),
        json!({"class":"transient", "provider_code":"account_selection_refused",
            "message":"routing refused every account",
            "detail":{"routing_code":"account_pool_exhausted", "retry_after_secs":0}}),
    ] {
        for queued_first in [false, true] {
            let runner = Runner::new(refusal.clone());
            let rt = refused_prompt(&runner).await;
            let retry = continuation(REFUSED);
            let reply = if queued_first {
                pending()
            } else {
                active(LIVE)
            };
            runner.answer(&retry, reply, active(LIVE));
            for _ in 0..4 {
                tick(&rt).await;
            }
            assert_delivered_once(&rt, &runner, &[EFFECT.into(), retry]);
        }
    }
}
