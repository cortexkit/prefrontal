//! Review seats while the runner's model catalog is withdrawn, through the real due
//! driver, harvest and store. The runner, the trust record and the clock are stand-ins.

use crate::clock::now_ms;
use crate::llm_runner_consumer::catalog_policy::{
    CatalogContinuationTexts, CatalogPolicy, CatalogTrust, CatalogTrustReader,
};
use crate::manager_runtime::tests::runtime_with_cooldown_recorder;
use crate::manager_runtime::ManagerRuntime;
use crate::runtime_tests::consult_worktree::consult::{
    create_runtime_consult, verdict_classification_reply, FakeRouteCooldownRecorder,
};
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{ConsultPhase, PanelRoundInput, PrepareLlmAttemptInput};
use prefrontal_core::consult::{payload_digest, LlmAttemptRecord, LlmAttemptState};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const CONSULT: &str = "ct_catalog_seat";
const ATTEMPT: &str = "attempt-catalog-seat";
const SESSION: &str = "session-catalog-seat";
const SEND: &str = "send-catalog-seat";
const SECOND: i64 = 1_000;

/// How the runner answers one send it has not seen before.
#[derive(Clone, Copy, PartialEq)]
enum Answer {
    /// The call itself is refused and nothing is recorded.
    Refuse,
    /// The send is queued, then ends without delivery.
    Queue,
    /// The call is lost before the runner records anything.
    Lose,
    /// The call is refused for a reason that has nothing to do with the catalog.
    Deny,
    /// The send starts a turn that stops after `steps`.
    Stop {
        steps: u64,
        cause: Option<&'static str>,
    },
    /// The turn runs until the test ends it.
    Run,
    /// The send stays queued.
    Pend,
    /// The status names a run but no delivery, until the test ends the run.
    Unreceipted,
    /// The runner can't say where the send went, until the test ends the run.
    Vague,
    /// The turn starts and fails before its first step, for its own reason.
    Fail,
    Complete,
}

#[derive(Clone)]
struct Sent {
    id: String,
    status: Value,
    run: Value,
    result: Value,
}

#[derive(Default)]
struct RunnerState {
    answers: VecDeque<Answer>,
    /// Every `session.send` call, refused ones included.
    calls: Vec<Value>,
    sent: Vec<Sent>,
    /// The answer of a turn that completes.
    reply: Value,
    /// The run the session names as its latest, instead of the last one delivered here.
    session_head: Option<String>,
}

type Runner = Arc<Mutex<RunnerState>>;

fn delivered(run: &str, state: &str, reason: &str) -> Value {
    json!({"state":state, "run_id":run, "reason":reason, "delivered":{"as":"turn", "ref":run}})
}

/// A run the withdrawal stopped, as `run.status` or `run.result` reports it.
fn stopped(run: &str, steps: u64, cause: Option<&str>, party: &str) -> Value {
    let mut status = json!({
        "state":"error", "run_id":run,
        "error":{"class":"transient", "message":"The model list was withdrawn.",
            "provider_code":"catalog_withdrawn"},
        "awaits":{"party":party, "since_ms":1_790_000_000_000_i64},
        "usage":{"steps":steps, "input_tokens":400, "output_tokens":20}
    });
    if let Some(cause) = cause {
        status["error"]["cause"] = json!(cause);
    }
    status
}

/// A run its provider refused before the first step.
fn failed_before_a_step(run: &str) -> Value {
    json!({"state":"error", "run_id":run,
        "error":{"class":"permanent", "message":"No such model.",
            "provider_code":"model_not_found"},
        "usage":{"steps":0, "input_tokens":0, "output_tokens":0}})
}

impl RunnerState {
    fn send(&mut self, params: &Value) -> Option<Result<Value, Value>> {
        self.calls.push(params.clone());
        let id = params["send_id"].as_str().unwrap().to_owned();
        if let Some(sent) = self.sent.iter().find(|sent| sent.id == id) {
            return Some(Ok(sent.status.clone()));
        }
        let run = format!("run-{}", self.calls.len());
        let running = json!({"state":"active", "run_id":run});
        let mut sent = Sent {
            id,
            status: delivered(&run, "active", ""),
            run: running.clone(),
            result: running,
        };
        let mut reply = sent.status.clone();
        match self.answers.pop_front().expect("an unexpected send") {
            Answer::Refuse => {
                return Some(Err(
                    json!({"code":"catalog_withdrawn", "message":"withdrawn",
                    "retryable":true, "detail":{}}),
                ))
            }
            Answer::Lose => return None,
            Answer::Deny => {
                return Some(Err(
                    json!({"code":"open_failed", "message":"no such session", "detail":{}}),
                ))
            }
            Answer::Queue => {
                reply = json!({"state":"pending", "submission_id":format!("sub-{run}")});
                sent.status = json!({"state":"not_delivered", "run_id":run,
                    "submission_id":format!("sub-{run}"), "reason":"catalog_withdrawn"});
                sent.run = stopped(&run, 0, None, "caller");
            }
            Answer::Stop { steps, cause } => {
                sent.status = delivered(&run, "finished", "error");
                sent.run = stopped(&run, steps, cause, "caller");
                sent.result = sent.run.clone();
            }
            Answer::Run => {}
            Answer::Pend => {
                reply = json!({"state":"pending", "submission_id":format!("sub-{run}")});
                sent.status = reply.clone();
            }
            Answer::Unreceipted => {
                reply = json!({"state":"active", "run_id":run});
                sent.status = reply.clone();
            }
            Answer::Vague => sent.status = json!({"state":"unknown"}),
            Answer::Fail => {
                sent.status = delivered(&run, "finished", "error");
                sent.run = failed_before_a_step(&run);
                sent.result = sent.run.clone();
            }
            Answer::Complete => self.complete(&mut sent),
        }
        self.sent.push(sent);
        Some(Ok(reply))
    }

    fn complete(&self, sent: &mut Sent) {
        let run = sent.run["run_id"].as_str().unwrap().to_owned();
        sent.status = delivered(&run, "finished", "completed");
        sent.run = json!({"state":"completed", "run_id":run, "finish":{"reason":"stop"},
            "usage":{"steps":1, "input_tokens":30, "output_tokens":5}});
        sent.result = sent.run.clone();
        for (key, value) in self.reply.as_object().unwrap() {
            sent.result[key] = value.clone();
        }
    }

    /// End the turn of the `index`th send with the seat's answer.
    fn finish(&mut self, index: usize) {
        let mut sent = self.sent[index].clone();
        self.complete(&mut sent);
        self.sent[index] = sent;
    }

    fn session(&self) -> Value {
        let last = self
            .sent
            .iter()
            .rev()
            .find(|sent| sent.status["state"] != "not_delivered");
        let run = self
            .session_head
            .as_ref()
            .map(|run| json!({"state":"completed", "last_run_id":run}))
            .or_else(|| {
                last.map(
                    |sent| json!({"state":sent.run["state"], "last_run_id":sent.run["run_id"]}),
                )
            })
            .unwrap_or_else(|| json!({"state":"idle"}));
        let messages: Vec<Value> = last
            .filter(|sent| sent.run["state"] == "completed")
            .map(|_| {
                json!({"ordinal":1, "mid":"final", "created_at_ms":1, "message":{"role":"assistant",
                    "content":[{"type":"text", "text":self.reply["final_message"]["text"]}]}})
            })
            .into_iter()
            .collect();
        json!({"history_version":1, "incarnation":"catalog", "messages":messages, "lineage_state":run})
    }
}

fn runner(answers: &[Answer], reply: Value) -> (Arc<ScriptedBroca>, Runner) {
    let state = Arc::new(Mutex::new(RunnerState {
        answers: answers.iter().copied().collect(),
        reply,
        ..Default::default()
    }));
    let seen = state.clone();
    let broca = ScriptedBroca::new(Arc::new(move |_, request| {
        let seen = seen.clone();
        Box::pin(async move {
            let params = &request["params"];
            let answer = {
                let mut state = seen.lock().unwrap();
                match request["method"].as_str().unwrap() {
                    "session.send" => state.send(params),
                    "session.send_status" => Some(
                        state
                            .sent
                            .iter()
                            .find(|sent| params["send_id"] == sent.id)
                            .map(|sent| sent.status.clone())
                            .ok_or_else(
                                || json!({"code":"unknown_send", "message":"no such send"}),
                            ),
                    ),
                    method @ ("run.status" | "run.result") => Some(Ok(state
                        .sent
                        .iter()
                        .find(|sent| sent.run["run_id"] == params["run_id"])
                        .map_or_else(
                            || json!({"state":"unknown", "run_id":params["run_id"]}),
                            |sent| {
                                if method == "run.status" {
                                    sent.run.clone()
                                } else {
                                    sent.result.clone()
                                }
                            },
                        ))),
                    "session.retract" => Some(Ok(json!("retracted"))),
                    "session.read" => Some(Ok(state.session())),
                    "session.baseline" => Some(Ok(json!({"state":"not_yet"}))),
                    other => panic!("unexpected runner call {other}: {request}"),
                }
            };
            match answer {
                Some(answer) => answer,
                None => std::future::pending().await,
            }
        })
    }));
    advertise_send_status(&broca, true);
    (broca, state)
}

fn advertise_send_status(broca: &ScriptedBroca, advertised: bool) {
    let mut capabilities = vec!["plans", "submit_tool", "structured_output", "retract"];
    if advertised {
        capabilities.push(cortexkit_role_llm_runner::capabilities::SEND_STATUS);
    }
    *broca.description.lock().unwrap() = json!({
        "majors":[{"version":"llm-runner/v1", "ops":["session.baseline", "session.send_status"]}],
        "capabilities":capabilities
    });
}

struct Trust {
    answer: Mutex<CatalogTrust>,
    reads: AtomicUsize,
}

impl CatalogTrustReader for Trust {
    fn read(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let answer = self.answer.lock().unwrap().clone();
        Box::pin(async move { answer })
    }

    fn is_missing(&self) -> bool {
        *self.answer.lock().unwrap() == CatalogTrust::Absent
    }
}

struct Rig {
    rt: Arc<ManagerRuntime>,
    broca: Arc<ScriptedBroca>,
    runner: Runner,
    trust: Arc<Trust>,
    clock: Arc<AtomicI64>,
    recorder: Arc<FakeRouteCooldownRecorder>,
    policy: Option<Arc<CatalogPolicy>>,
}

impl Rig {
    fn new(phase: ConsultPhase, subject: &str, reply: Value, answers: &[Answer]) -> Self {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        rt.store
            .register_inbox_test_head("consult-owner", "opencode", "parent")
            .unwrap();
        let consult = create_runtime_consult(&rt, CONSULT, &[]);
        // Ahead of the store's own clock, so nothing it stamps is in this rig's future.
        let start = now_ms() + 600_000;
        if phase == ConsultPhase::Fanout {
            rt.store
                .enter_fanout(
                    ConsultPhase::Classify,
                    consult.phase_epoch,
                    &PanelRoundInput {
                        consult_id: CONSULT.into(),
                        round: 0,
                        panel_json: json!([{"routeKey":"mock/member", "promptParams":{}}])
                            .to_string(),
                        runner_up_json: "[]".into(),
                        admission_snapshot_ref: "test".into(),
                        shortfall_json: None,
                        selection_meta_json: None,
                    },
                    start,
                )
                .unwrap();
        } else {
            sql(&rt, "UPDATE consult SET phase=?1", &[&phase.token()]);
        }
        let round = rt.store.get_consult(CONSULT).unwrap().unwrap().round;
        let mut payload = json!({"send_id":SEND, "prompt":"The seat's own question.",
            "system":"seat system text", "model":{"provider":"mock", "model":"member"}});
        if phase == ConsultPhase::Fanout {
            payload["tools"] = json!([{"name":"read"}]);
            crate::structured_output::attach_to_send(
                &crate::consult::reply_contracts::ATHENA_PANEL_MEMBER_CONTRACT,
                &mut payload,
            )
            .unwrap();
        }
        let payload = payload.to_string();
        rt.store
            .prepare_llm_attempt(
                &PrepareLlmAttemptInput {
                    attempt_id: ATTEMPT.into(),
                    consult_id: CONSULT.into(),
                    phase,
                    round,
                    subject_key: subject.into(),
                    attempt_n: 1,
                    input_evidence_watermark: 0,
                    payload_digest: payload_digest(&payload).unwrap(),
                    send_payload_json: payload,
                    registry_context_json: None,
                    session_id: SESSION.into(),
                    send_id: SEND.into(),
                    next_action_at: start,
                },
                start,
            )
            .unwrap();
        let (broca, runner) = runner(answers, reply);
        let trust = Arc::new(Trust {
            answer: Mutex::new(CatalogTrust::Unavailable),
            reads: AtomicUsize::new(0),
        });
        let mut rig = Self {
            rt,
            broca,
            runner,
            trust,
            clock: Arc::new(AtomicI64::new(start)),
            recorder,
            policy: None,
        };
        rig.restart(true);
        rig
    }

    /// A classify attempt that has not been sent yet.
    fn first_send(answers: &[Answer]) -> Self {
        let reply = json!({"final_message":
            {"ordinal":0, "mid":"final", "text":verdict_classification_reply()}});
        Self::new(ConsultPhase::Classify, "classifier", reply, answers)
    }

    /// A panel seat whose first turn is `run-0`. `ended` is how that run looks now.
    fn started_seat(ended: Value, answers: &[Answer]) -> Self {
        let reply = json!({"final_message":{"ordinal":0, "mid":"final", "text":"Submitted."},
            "structured_output":submission()});
        let rig = Self::new(ConsultPhase::Fanout, "slot0:mock/member", reply, answers);
        rig.start_first_turn(ended);
        rig
    }

    fn start_first_turn(&self, ended: Value) {
        self.runner.lock().unwrap().sent.push(Sent {
            id: SEND.into(),
            status: delivered("run-0", "finished", ended["state"].as_str().unwrap()),
            run: ended.clone(),
            result: ended,
        });
        let now = self.clock.load(Ordering::SeqCst);
        self.rt
            .store
            .transition_llm_attempt(
                ATTEMPT,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        self.rt
            .store
            .record_attempt_broca_receipt(
                ATTEMPT,
                SEND,
                &json!({"state":"active", "run_id":"run-0"}).to_string(),
                None,
            )
            .unwrap();
    }

    /// Rebuild core on the same store, with or without a trust reader.
    fn restart(&mut self, with_policy: bool) {
        let old = &self.rt;
        let rt = ManagerRuntime::new_with_cooldown_for_tests(
            old.store.clone(),
            old.core_ctx.project_root.join("conn.json"),
            old.core_ctx.sqlite_path.clone(),
            old.core_ctx.project_root.clone(),
            self.recorder.clone(),
        );
        rt.core_ctx.projects_consumer.store(Arc::new(
            crate::task_lifecycle::launch_admission::tests::SingleRootAuthority,
        ));
        self.policy = with_policy.then(|| {
            let clock = self.clock.clone();
            Arc::new(CatalogPolicy::with_clock(
                self.trust.clone(),
                CatalogContinuationTexts::standard(),
                move || clock.load(Ordering::SeqCst),
            ))
        });
        self.rt = Arc::new(match &self.policy {
            Some(policy) => rt.with_catalog_policy(policy.clone()),
            None => rt,
        });
        // Only the attempts the store reports due are driven, on this rig's clock.
        self.rt.campaign.consult.use_manual_drives_for_test();
        self.rt.work.set_llm_runner_consumer_for_test(
            self.broca.consumer_with_store(self.rt.store.clone()),
        );
    }

    async fn pass(&self) {
        let now = self.clock.load(Ordering::SeqCst);
        for attempt in self.rt.store.list_due_attempts(CONSULT, now, 10).unwrap() {
            self.rt
                .campaign
                .drive_due_consult_attempt(self.rt.owned_campaign_ports(), &attempt, now)
                .await;
        }
    }

    /// Drive once a second for `seconds`, starting now.
    async fn drive(&self, seconds: i64) {
        for _ in 0..seconds {
            self.pass().await;
            self.clock.fetch_add(SECOND, Ordering::SeqCst);
        }
    }

    fn trust(&self, answer: CatalogTrust) {
        *self.trust.answer.lock().unwrap() = answer;
    }

    fn verify(&self) {
        self.trust(CatalogTrust::Verified {
            id: "trust-b".into(),
        });
    }

    fn reads(&self) -> usize {
        self.trust.reads.load(Ordering::SeqCst)
    }

    fn attempt(&self) -> LlmAttemptRecord {
        self.rt.store.get_llm_attempt(ATTEMPT).unwrap().unwrap()
    }

    fn context(&self) -> Value {
        serde_json::from_str(&self.attempt().registry_context_json.unwrap()).unwrap()
    }

    fn hold(&self) -> Value {
        self.context()["catalogTurn"]["hold"].clone()
    }

    fn catalog_send(&self) -> Value {
        self.context()["catalogSend"].clone()
    }

    fn finish(&self, index: usize) {
        self.runner.lock().unwrap().finish(index);
    }

    async fn pause(&self) {
        let reply = self
            .rt
            .campaign
            .pause_consult_op(
                self.rt.owned_campaign_ports(),
                json!({"consultId":CONSULT, "callerSessionID":"parent", "reason":"hold on"}),
            )
            .await
            .unwrap();
        assert_eq!(reply["stopOutcomeUnknown"], false, "{reply}");
    }

    async fn resume(&self) {
        self.rt
            .campaign
            .resume_consult_op(
                self.rt.owned_campaign_ports(),
                json!({"consultId":CONSULT, "callerSessionID":"parent"}),
            )
            .await
            .unwrap();
    }

    fn calls(&self) -> Vec<Value> {
        self.runner.lock().unwrap().calls.clone()
    }

    fn sent_ids(&self) -> Vec<String> {
        self.calls()
            .iter()
            .map(|call| call["send_id"].as_str().unwrap().to_owned())
            .collect()
    }

    fn attempts(&self) -> usize {
        self.rt
            .store
            .get_consult_snapshot(CONSULT)
            .unwrap()
            .unwrap()
            .attempts
            .len()
    }

    fn assert_no_cooldown(&self) {
        assert!(self.recorder.calls.lock().unwrap().is_empty());
        assert!(self.recorder.select_calls.lock().unwrap().is_empty());
    }

    fn assert_usage(&self, input: i64, output: i64) {
        let usage: Value = serde_json::from_str(&self.attempt().usage_json.unwrap()).unwrap();
        assert_eq!(usage["input_tokens"], input);
        assert_eq!(usage["output_tokens"], output);
    }
}

fn sql(rt: &ManagerRuntime, statement: &str, params: &[&dyn rusqlite::ToSql]) {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(statement, params)
        .unwrap();
}

fn submission() -> Value {
    json!({"mode":"submit_tool", "enforcement":"enforced", "validation":"passed", "value":{
        "based_on":"P0", "verdict_status":"final", "claims":[], "residual_gaps":[],
        "narrative":"The seat found no blocking issues."}})
}

fn withdrawn(steps: u64) -> Value {
    stopped("run-0", steps, None, "caller")
}

#[tokio::test]
async fn a_refused_first_send_waits_and_goes_out_once_across_a_restart() {
    let mut rig = Rig::first_send(&[Answer::Refuse, Answer::Refuse, Answer::Complete]);
    let start = rig.clock.load(Ordering::SeqCst);
    // The attempt already spent part of a routing wait, which ends while it is held.
    let wait = json!({"reason":"account_wait", "retry_at":start, "deadline":start + 5 * SECOND});
    sql(
        &rig.rt,
        "UPDATE llm_attempt SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),'$.routingWaitBudget',json(?1))",
        &[&wait.to_string()],
    );
    rig.pass().await;
    assert_eq!(rig.sent_ids(), [SEND]);
    assert_eq!(rig.attempt().state, LlmAttemptState::Prepared);
    let hold = rig.hold();
    assert_eq!(hold["state"], "waiting");
    assert_eq!(hold["kind"]["type"], "input");
    assert_eq!(hold["block"]["proof"]["type"], "direct");
    assert!(hold["block"]["send"]["run_id"].is_null(), "no invented run");

    rig.restart(true);
    rig.drive(30).await;
    assert_eq!(
        rig.reads(),
        0,
        "nothing is asked before the first 30 seconds"
    );
    rig.pass().await;
    assert_eq!(rig.reads(), 1);
    assert_eq!(rig.hold()["backoff_step"], 1);
    rig.verify();
    rig.drive(60).await;
    assert_eq!(rig.reads(), 1);
    rig.drive(1).await;
    assert_eq!(rig.sent_ids(), [SEND, SEND]);
    assert_eq!(
        rig.hold()["state"],
        "waiting",
        "refused again after its release"
    );
    // The runner was only a moment behind the new trust, so the backoff restarts.
    assert_eq!(rig.hold()["backoff_step"], 1);
    rig.drive(59).await;
    assert_eq!(rig.calls().len(), 2);
    rig.drive(5).await;
    let calls = rig.calls();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0], calls[2], "the same request goes out again");
    let done = rig.attempt();
    assert_eq!(
        done.state,
        LlmAttemptState::Replied,
        "{:?}",
        done.error_json
    );
    assert_eq!(rig.attempts(), 1);
    assert!(rig.recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_refusal_saved_before_its_hold_keeps_its_id_after_a_crash() {
    let mut rig = Rig::first_send(&[Answer::Refuse, Answer::Complete]);
    // The call journals the refusal; core stops before the driver sees the answer.
    rig.broca
        .consumer_with_store(rig.rt.store.clone())
        .send_frozen(
            &rig.rt.core_ctx.project_root,
            SESSION,
            &rig.attempt().send_payload_json,
        )
        .await
        .unwrap_err();
    assert_eq!(rig.sent_ids(), [SEND]);
    assert!(rig.context()["catalogTurn"].is_null());
    let refusal = rig.context()["brocaSend"]["refusal"].clone();
    assert_eq!(refusal["code"], "catalog_withdrawn");

    rig.restart(true);
    rig.pass().await;
    assert_eq!(
        rig.calls().len(),
        1,
        "the saved refusal becomes a hold first"
    );
    assert_eq!(rig.hold()["block"]["proof"]["type"], "direct");
    rig.verify();
    rig.drive(35).await;
    assert_eq!(rig.sent_ids(), [SEND, SEND]);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
    assert!(rig.context()["catalogSend"].is_null());
}

#[tokio::test]
async fn a_queued_refusal_moves_the_same_input_to_a_new_id() {
    for prepared in [false, true] {
        let mut rig = Rig::first_send(&[Answer::Queue, Answer::Queue, Answer::Complete]);
        rig.pass().await;
        if prepared {
            // Core stopped after the call and before it saved the receipt.
            sql(
                &rig.rt,
                "UPDATE llm_attempt SET state='prepared',sent_at=NULL,
                   registry_context_json=json_remove(registry_context_json,'$.brocaSend.receipt')",
                &[],
            );
            rig.restart(true);
        }
        let payload = rig.attempt().send_payload_json;
        rig.verify();
        rig.drive(2).await;
        assert_eq!(rig.hold()["block"]["proof"]["type"], "queued");
        assert_eq!(
            rig.attempt().state,
            if prepared {
                LlmAttemptState::Prepared
            } else {
                LlmAttemptState::Sent
            }
        );
        rig.drive(35).await;
        rig.restart(true);
        rig.drive(70).await;
        assert_eq!(
            rig.sent_ids(),
            [
                SEND.to_owned(),
                format!("{SEND}-catalog-input-1"),
                format!("{SEND}-catalog-input-2")
            ]
        );
        let calls = rig.calls();
        for call in &calls[1..] {
            let mut call = call.clone();
            call["send_id"] = json!(SEND);
            assert_eq!(call, calls[0], "only the send ID changes");
        }
        let done = rig.attempt();
        assert_eq!(
            done.state,
            LlmAttemptState::Replied,
            "{:?}",
            done.error_json
        );
        assert_eq!(done.send_id, SEND);
        assert_eq!(done.send_payload_json, payload, "the first request is kept");
        let context = rig.context();
        assert_eq!(context["brocaSend"]["sendId"], SEND);
        assert_eq!(
            context["catalogSend"]["digest"],
            payload_digest(&calls[2].to_string()).unwrap()
        );
        let replaced = context["catalogTurn"]["replacedSends"].as_array().unwrap();
        assert_eq!(replaced.len(), 2);
        assert_eq!(
            replaced[0]["proof"]["receipt"]["submission_id"],
            "sub-run-1"
        );
        assert_eq!(rig.attempts(), 1);
    }
}

#[tokio::test]
async fn a_stopped_seat_gets_one_continuation_even_after_its_restart_continuation() {
    for restarted_before in [false, true] {
        let mut rig = Rig::started_seat(withdrawn(2), &[Answer::Complete]);
        if restarted_before {
            // The seat's first turn was interrupted, and its one restart message started
            // the turn that the withdrawal stopped.
            let marker = json!({"attemptId":ATTEMPT, "sendId":format!("{SEND}-runner-continue"),
                "originalRunId":"run-interrupted", "claimedAt":1, "continuationSeq":1,
                "originalUsage":{"input_tokens":1000, "cached_input_tokens":0,
                    "cache_write_tokens":0, "output_tokens":100, "retries_used":0},
                "receipt":{"state":"active", "run_id":"run-0"}});
            rig.runner.lock().unwrap().sent[0].id = format!("{SEND}-runner-continue");
            sql(
                &rig.rt,
                "UPDATE llm_attempt SET registry_context_json=json_set(registry_context_json,'$.runnerContinuation',json(?1))",
                &[&marker.to_string()],
            );
        }
        rig.pass().await;
        let hold = rig.hold();
        assert_eq!(hold["state"], "waiting");
        assert_eq!(hold["kind"]["stopped_run_id"], "run-0");
        assert!(rig.calls().is_empty());
        assert!(rig.attempt().usage_json.is_none());
        rig.verify();
        rig.restart(true);
        rig.drive(35).await;
        assert_eq!(rig.sent_ids(), [format!("{SEND}-catalog-continuation-1")]);
        let call = &rig.calls()[0];
        assert_eq!(call["prompt"], CatalogContinuationTexts::standard().seat);
        assert_eq!(call["model"]["model"], "member");
        for key in ["system", "tools", "dedupe_key", "expires_at_ms"] {
            assert!(call.get(key).is_none(), "{key} is not repeated");
        }
        let done = rig.attempt();
        assert_eq!(
            done.state,
            LlmAttemptState::Replied,
            "{:?}",
            done.error_json
        );
        if restarted_before {
            rig.assert_usage(1430, 125);
        } else {
            rig.assert_usage(430, 25);
        }
        let context = rig.context();
        assert_eq!(
            context["catalogTurn"]["stoppedRuns"][0]["usage"]["input_tokens"],
            400
        );
        assert_eq!(context["brocaSend"]["receipt"]["run_id"], "run-0");
        assert_eq!(rig.attempts(), 1);
        rig.assert_no_cooldown();
    }
}

#[tokio::test]
async fn gather_and_summary_seats_continue_with_their_own_text() {
    let texts = CatalogContinuationTexts::standard();
    for (phase, subject, text) in [
        (
            ConsultPhase::Gather,
            "where is the retry limit?",
            &texts.gather,
        ),
        (ConsultPhase::Synthesize, "aggregator", &texts.summary),
    ] {
        let rig = Rig::new(phase, subject, json!({}), &[Answer::Run]);
        rig.start_first_turn(withdrawn(1));
        rig.verify();
        rig.drive(35).await;
        let calls = rig.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["prompt"], **text);
    }
}

#[tokio::test]
async fn an_accepted_submission_stands_when_its_closing_step_is_withdrawn() {
    let mut run = withdrawn(3);
    run["structured_output"] = submission();
    let mut rig = Rig::started_seat(run, &[]);
    rig.verify();
    rig.pass().await;
    let done = rig.attempt();
    assert_eq!(
        done.state,
        LlmAttemptState::Replied,
        "{:?}",
        done.error_json
    );
    rig.assert_usage(400, 20);
    assert!(rig.context()["catalogTurn"].is_null());
    rig.restart(true);
    rig.drive(40).await;
    assert!(rig.calls().is_empty());
    assert_eq!(rig.reads(), 0);
    rig.assert_no_cooldown();
}

#[tokio::test]
async fn episodes_use_new_ids_and_only_progress_resets_the_backoff() {
    let mut rig = Rig::started_seat(
        withdrawn(1),
        &[
            Answer::Stop {
                steps: 0,
                cause: None,
            },
            Answer::Stop {
                steps: 3,
                cause: None,
            },
            Answer::Complete,
        ],
    );
    rig.verify();
    rig.drive(31).await;
    assert_eq!(rig.calls().len(), 1);
    rig.restart(true);
    rig.pass().await;
    let hold = rig.hold();
    assert_eq!(hold["kind"]["stopped_run_id"], "run-1");
    assert_eq!(
        hold["backoff_step"], 1,
        "a turn without a step continues the episode"
    );
    let episode = hold["id"].clone();
    rig.drive(59).await;
    assert_eq!(rig.calls().len(), 1);
    rig.drive(3).await;
    assert_eq!(rig.calls().len(), 2);
    let hold = rig.hold();
    assert_eq!(hold["kind"]["stopped_run_id"], "run-2");
    assert_eq!(hold["backoff_step"], 0, "a completed step ends the episode");
    assert_ne!(hold["id"], episode);
    rig.restart(true);
    rig.drive(35).await;
    assert_eq!(
        rig.sent_ids(),
        [1, 2, 3].map(|n| format!("{SEND}-catalog-continuation-{n}"))
    );
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
    rig.assert_usage(400 * 3 + 30, 20 * 3 + 5);
}

#[tokio::test]
async fn a_replaced_model_list_starts_at_once_only_the_first_time() {
    let replaced = Some("model_list_replaced");
    let mut rig = Rig::started_seat(
        stopped("run-0", 2, replaced, "caller"),
        &[
            Answer::Stop {
                steps: 0,
                cause: replaced,
            },
            Answer::Complete,
        ],
    );
    rig.verify();
    rig.drive(2).await;
    assert_eq!(rig.calls().len(), 1);
    rig.restart(true);
    rig.pass().await;
    assert_eq!(rig.hold()["immediate_check_used"], true);
    rig.drive(58).await;
    assert_eq!(rig.calls().len(), 1);
    rig.drive(5).await;
    assert_eq!(rig.calls().len(), 2);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}

#[tokio::test]
async fn a_cancellation_during_the_hold_stays_canceled() {
    let mut rig = Rig::started_seat(withdrawn(2), &[]);
    rig.pass().await;
    let held = rig.attempt();
    rig.verify();
    let now = rig.clock.load(Ordering::SeqCst);
    rig.rt.store.begin_canceling(&held, now).unwrap();
    // A pass that still holds the row it read before the cancellation.
    rig.clock.fetch_add(31 * SECOND, Ordering::SeqCst);
    let now = rig.clock.load(Ordering::SeqCst);
    rig.rt
        .campaign
        .drive_due_consult_attempt(rig.rt.owned_campaign_ports(), &held, now)
        .await;
    rig.restart(true);
    rig.drive(40).await;
    let canceled = rig.attempt();
    assert_eq!(canceled.state, LlmAttemptState::Canceling);
    assert!(canceled.cancel_requested_at.is_some());
    assert!(rig.calls().is_empty());
    assert!(rig.context()["catalogSend"].is_null());
}

#[tokio::test]
async fn an_unknown_receipt_is_only_read_again() {
    let mut rig = Rig::started_seat(withdrawn(2), &[Answer::Complete]);
    rig.runner.lock().unwrap().sent[0].status = json!({"state":"unknown"});
    rig.verify();
    rig.drive(10).await;
    rig.restart(true);
    rig.drive(90).await;
    assert!(rig.calls().is_empty());
    assert_eq!(rig.reads(), 0);
    assert!(rig.hold().is_null());
    assert_eq!(rig.attempt().state, LlmAttemptState::Sent);
    // The runner later finds the receipt, so the turn can be continued after all.
    rig.runner.lock().unwrap().sent[0].status = delivered("run-0", "finished", "error");
    rig.drive(110).await;
    assert_eq!(rig.sent_ids(), [format!("{SEND}-catalog-continuation-1")]);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}

#[tokio::test]
async fn a_continuation_refused_for_another_reason_ends_the_attempt() {
    let rig = Rig::started_seat(withdrawn(2), &[Answer::Deny]);
    rig.verify();
    rig.drive(90).await;
    assert_eq!(rig.calls().len(), 1);
    let failed = rig.attempt();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    let error: Value = serde_json::from_str(&failed.error_json.unwrap()).unwrap();
    assert_eq!(error["broca_code"], "open_failed");
    assert!(rig.recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_runner_without_send_status_gets_no_send_until_the_receipt_is_read() {
    let mut rig = Rig::started_seat(withdrawn(2), &[Answer::Complete]);
    advertise_send_status(&rig.broca, false);
    rig.restart(true);
    rig.verify();
    rig.drive(90).await;
    assert!(rig.calls().is_empty());
    assert!(rig.hold().is_null());
    assert_eq!(rig.attempt().state, LlmAttemptState::Sent);
    advertise_send_status(&rig.broca, true);
    rig.restart(true);
    rig.drive(110).await;
    assert_eq!(rig.sent_ids(), [format!("{SEND}-catalog-continuation-1")]);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}

#[tokio::test(start_paused = true)]
async fn a_lost_release_repeats_the_same_request_under_the_same_id() {
    let mut rig = Rig::first_send(&[Answer::Refuse, Answer::Lose, Answer::Complete]);
    rig.pass().await;
    rig.verify();
    rig.drive(31).await;
    assert_eq!(rig.calls().len(), 2);
    assert_eq!(rig.hold()["state"], "released");
    // Without the status call nobody can tell whether the lost call landed.
    advertise_send_status(&rig.broca, false);
    rig.restart(true);
    rig.drive(70).await;
    assert_eq!(rig.calls().len(), 2);
    advertise_send_status(&rig.broca, true);
    rig.restart(true);
    rig.trust(CatalogTrust::Unavailable);
    rig.drive(70).await;
    assert_eq!(rig.sent_ids(), [SEND, SEND, SEND]);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}

#[tokio::test]
async fn an_expired_request_is_retired_without_a_send() {
    for answer in [Answer::Refuse, Answer::Queue] {
        let mut rig = Rig::first_send(&[answer]);
        rig.pass().await;
        let expires = rig.clock.load(Ordering::SeqCst) + 10 * SECOND;
        sql(
            &rig.rt,
            "UPDATE llm_attempt_send_journal SET request_json=json_set(request_json,'$.request.expires_at_ms',?1)",
            &[&expires],
        );
        rig.verify();
        rig.drive(5).await;
        assert_eq!(rig.hold()["state"], "waiting");
        rig.restart(true);
        rig.drive(60).await;
        assert_eq!(rig.calls().len(), 1);
        let retired = rig.attempt();
        assert_eq!(retired.state, LlmAttemptState::Failed);
        let error: Value = serde_json::from_str(&retired.error_json.unwrap()).unwrap();
        assert_eq!(error["code"], "expired");
    }
}

#[tokio::test]
async fn a_stop_that_waits_for_someone_else_is_not_held() {
    let rig = Rig::started_seat(stopped("run-0", 2, None, "provider"), &[]);
    rig.verify();
    rig.drive(3).await;
    assert!(rig.context()["catalogTurn"].is_null());
    assert!(rig.calls().is_empty());
    assert!(rig.recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_answer_about_an_older_send_changes_nothing_about_the_newer_one() {
    let rig = Rig::started_seat(withdrawn(2), &[Answer::Run]);
    rig.verify();
    rig.pass().await;
    rig.clock.fetch_add(30 * SECOND, Ordering::SeqCst);
    // The runner answers the new send with the first send's refusal.
    let late = json!({"state":"not_delivered", "send_id":SEND, "reason":"catalog_withdrawn",
        "submission_id":"sub-old", "run_id":"run-old"});
    let real = {
        rig.pass().await;
        let mut state = rig.runner.lock().unwrap();
        let real = state.sent[1].status.clone();
        state.sent[1].status = late;
        real
    };
    sql(
        &rig.rt,
        "UPDATE llm_attempt SET registry_context_json=json_remove(json_set(registry_context_json,
           '$.catalogTurn.hold.state','released'),'$.catalogSend.receipt')",
        &[],
    );
    let before = rig.context()["catalogTurn"].clone();
    rig.drive(5).await;
    assert_eq!(rig.context()["catalogTurn"], before);
    assert_eq!(rig.calls().len(), 1);
    rig.runner.lock().unwrap().sent[1].status = real;
    rig.drive(70).await;
    assert_eq!(rig.hold()["state"], "episode");
    assert_eq!(rig.calls().len(), 1);
}

#[tokio::test]
async fn a_run_nobody_here_started_takes_over_the_stopped_turn() {
    let rig = Rig::started_seat(withdrawn(2), &[]);
    rig.pass().await;
    rig.runner.lock().unwrap().session_head = Some("run-foreign".into());
    rig.verify();
    rig.drive(35).await;
    assert!(rig.calls().is_empty());
    assert_eq!(rig.attempt().state, LlmAttemptState::Failed);
}

#[tokio::test]
async fn a_hold_stays_silent_until_a_trust_reader_is_composed_again() {
    let mut rig = Rig::started_seat(withdrawn(2), &[Answer::Complete]);
    rig.pass().await;
    let hold = rig.hold();
    rig.verify();
    rig.restart(false);
    rig.drive(120).await;
    assert_eq!(rig.hold(), hold);
    assert!(rig.calls().is_empty());
    assert_eq!(rig.reads(), 0);
    rig.restart(true);
    rig.drive(65).await;
    assert_eq!(rig.sent_ids(), [format!("{SEND}-catalog-continuation-1")]);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}

#[tokio::test]
async fn a_trust_change_lets_a_waiting_seat_ask_early() {
    let rig = Rig::started_seat(withdrawn(2), &[Answer::Complete]);
    rig.pass().await;
    rig.clock.fetch_add(SECOND, Ordering::SeqCst);
    let policy = rig.policy.clone().unwrap();
    policy.hint_changed();
    let due = rig.attempt().next_action_at;
    // The store's clock is behind this rig's, so the wake makes the seat due either way.
    rig.rt.campaign.wake_catalog_seats(&rig.rt.store);
    assert!(rig.attempt().next_action_at < due);
    rig.pass().await;
    assert_eq!(rig.reads(), 1);
    assert_eq!(
        rig.hold()["backoff_step"],
        0,
        "a hinted look spends no step"
    );
    assert!(rig.calls().is_empty());
    rig.verify();
    rig.clock.fetch_add(SECOND, Ordering::SeqCst);
    policy.hint_changed();
    rig.rt.campaign.wake_catalog_seats(&rig.rt.store);
    rig.drive(3).await;
    assert_eq!(rig.reads(), 2);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}

#[tokio::test]
async fn a_withdrawn_trust_id_must_change_before_the_seat_continues() {
    let mut rig = Rig::started_seat(withdrawn(2), &[Answer::Complete]);
    rig.trust(CatalogTrust::Withdrawn {
        id: "trust-a".into(),
    });
    rig.drive(31).await;
    assert_eq!(rig.hold()["withdrawn_id"], "trust-a");
    rig.trust(CatalogTrust::FirstReleasePending);
    rig.drive(60).await;
    rig.restart(true);
    rig.trust(CatalogTrust::Verified {
        id: "trust-a".into(),
    });
    rig.drive(120).await;
    assert_eq!(rig.reads(), 3);
    assert!(rig.calls().is_empty());
    rig.verify();
    rig.drive(245).await;
    assert_eq!(rig.calls().len(), 1);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}

#[tokio::test]
async fn a_paused_consult_keeps_its_held_seat_and_sends_nothing() {
    let rig = Rig::started_seat(withdrawn(2), &[Answer::Complete]);
    rig.pass().await;
    rig.pause().await;
    rig.verify();
    rig.drive(60).await;
    assert!(rig.calls().is_empty());
    rig.resume().await;
    assert!(rig.context()["pauseResume"].is_null());
    rig.drive(90).await;
    assert_eq!(rig.sent_ids(), [format!("{SEND}-catalog-continuation-1")]);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}

#[tokio::test]
async fn a_resumed_pause_is_not_held_by_the_release_it_replaced() {
    let rig = Rig::started_seat(withdrawn(2), &[Answer::Pend, Answer::Complete]);
    rig.verify();
    rig.drive(33).await;
    // The release is queued at the runner when the pause takes it back.
    let hold = rig.hold();
    assert_eq!(hold["state"], "released");
    let released = format!("{SEND}-catalog-continuation-1");
    assert_eq!(hold["active_send"]["send_id"], released);
    rig.pause().await;
    rig.resume().await;
    assert!(rig.context()["pauseResume"]["sendId"].is_string());
    rig.drive(70).await;
    assert_eq!(rig.hold(), hold, "the older hold is left as it was");
    let ids = rig.sent_ids();
    assert_eq!(ids.len(), 2);
    assert!(ids[1].starts_with(&format!("{SEND}-pause-")), "{ids:?}");
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}

#[tokio::test]
async fn a_successor_attempt_is_not_held_by_its_predecessors_hold() {
    let rig = Rig::first_send(&[
        Answer::Stop {
            steps: 2,
            cause: None,
        },
        Answer::Refuse,
        Answer::Complete,
    ]);
    rig.verify();
    rig.drive(5).await;
    assert_eq!(rig.hold()["kind"]["stopped_run_id"], "run-1");
    rig.runner.lock().unwrap().session_head = Some("run-foreign".into());
    rig.drive(35).await;
    rig.runner.lock().unwrap().session_head = None;
    let failed = rig.attempt();
    assert_eq!(failed.state, LlmAttemptState::Failed);

    let consult = rig.rt.store.get_consult(CONSULT).unwrap().unwrap();
    let successor = rig
        .rt
        .campaign
        .create_consult_successor(rig.rt.campaign_ports(), &consult, &failed)
        .unwrap()
        .unwrap();
    let read = || {
        let row = rig
            .rt
            .store
            .get_llm_attempt(&successor.attempt_id)
            .unwrap()
            .unwrap();
        let context: Value =
            serde_json::from_str(row.registry_context_json.as_ref().unwrap()).unwrap();
        (row, context["catalogTurn"].clone())
    };
    assert_eq!(read().1["attemptId"], ATTEMPT, "the context is inherited");
    rig.drive(2).await;
    let (row, turn) = read();
    assert_eq!(row.state, LlmAttemptState::Prepared);
    assert_eq!(rig.calls().len(), 2, "the inherited hold delays nothing");
    assert_eq!(turn["attemptId"], successor.attempt_id);
    assert_eq!(turn["hold"]["state"], "waiting", "it gets its own hold");
    assert_eq!(turn["hold"]["block"]["send"]["send_id"], successor.send_id);
    rig.drive(35).await;
    let (row, _) = read();
    assert_eq!(row.state, LlmAttemptState::Replied, "{:?}", row.error_json);
    assert_eq!(
        rig.sent_ids(),
        [SEND, successor.send_id.as_str(), successor.send_id.as_str()]
    );
    let usage: Value = serde_json::from_str(&row.usage_json.unwrap()).unwrap();
    assert_eq!(usage["input_tokens"], 30, "without the predecessor's 400");
}

#[tokio::test]
async fn words_that_joined_another_turn_are_neither_continued_nor_awaited() {
    let rig = Rig::started_seat(withdrawn(2), &[]);
    rig.runner.lock().unwrap().sent[0].status = json!({"state":"finished", "run_id":"run-0",
        "reason":"error", "delivered":{"as":"step", "ref":"run-0"}});
    rig.verify();
    rig.drive(3).await;
    assert!(rig.calls().is_empty());
    assert!(rig.context()["catalogTurn"].is_null());
    let ended = rig.attempt();
    assert_ne!(ended.state, LlmAttemptState::Sent);
    let error: Value = serde_json::from_str(&ended.error_json.unwrap()).unwrap();
    assert_eq!(error["provider"]["provider_code"], "catalog_withdrawn");
}

#[tokio::test]
async fn an_answer_that_arrives_during_the_hold_is_harvested_without_a_continuation() {
    // In the second case a refused continuation is the attempt's current send by then.
    for (answers, before, after) in [
        (&[][..], 5, 35),
        (&[Answer::Refuse][..], 33, 70),
        (&[Answer::Queue][..], 33, 70),
    ] {
        let rig = Rig::started_seat(withdrawn(2), answers);
        rig.verify();
        rig.drive(before).await;
        assert_eq!(rig.hold()["state"], "waiting");
        assert_eq!(rig.hold()["kind"]["stopped_run_id"], "run-0");
        {
            let mut state = rig.runner.lock().unwrap();
            state.sent[0].run["structured_output"] = submission();
            state.sent[0].result["structured_output"] = submission();
        }
        rig.drive(after).await;
        assert_eq!(rig.calls().len(), answers.len());
        let done = rig.attempt();
        assert_eq!(
            done.state,
            LlmAttemptState::Replied,
            "{:?}",
            done.error_json
        );
        rig.assert_usage(400, 20);
        assert!(rig.hold().is_null());
    }
}

#[tokio::test]
async fn a_run_the_seat_started_itself_is_not_taken_for_a_strangers() {
    let rig = Rig::started_seat(
        withdrawn(1),
        &[
            Answer::Stop {
                steps: 1,
                cause: None,
            },
            Answer::Queue,
            Answer::Queue,
            Answer::Complete,
        ],
    );
    let head = |run: &str| rig.runner.lock().unwrap().session_head = Some(run.into());
    rig.verify();
    rig.drive(33).await;
    assert_eq!(rig.hold()["kind"]["stopped_run_id"], "run-1");
    // The session still names the seat's first turn.
    head("run-0");
    rig.drive(33).await;
    assert_eq!(rig.calls().len(), 2);
    // A refused run can become the head of the session although it never executed.
    head("run-2");
    rig.drive(63).await;
    assert_eq!(rig.calls().len(), 3);
    // It stays the head after the next continuation was refused as well.
    rig.drive(125).await;
    assert_eq!(
        rig.sent_ids(),
        [1, 2, 3, 4].map(|n| format!("{SEND}-catalog-continuation-{n}"))
    );
    let done = rig.attempt();
    assert_eq!(
        done.state,
        LlmAttemptState::Replied,
        "{:?}",
        done.error_json
    );
}

#[tokio::test]
async fn an_accepted_release_is_never_sent_again() {
    for first_send in [true, false] {
        let rig = if first_send {
            Rig::first_send(&[Answer::Refuse, Answer::Pend, Answer::Complete])
        } else {
            Rig::started_seat(withdrawn(2), &[Answer::Pend, Answer::Complete])
        };
        rig.verify();
        rig.drive(33).await;
        let ids = rig.sent_ids();
        assert_eq!(ids.len(), if first_send { 2 } else { 1 });
        // The runner had accepted the send, and now has no record of it.
        let accepted = rig.runner.lock().unwrap().sent.pop().unwrap();
        rig.drive(70).await;
        assert_eq!(rig.sent_ids(), ids);
        assert_eq!(rig.hold()["state"], "released");
        let index = {
            let mut state = rig.runner.lock().unwrap();
            state.sent.push(accepted);
            state.sent.len() - 1
        };
        rig.finish(index);
        rig.drive(70).await;
        assert_eq!(rig.sent_ids(), ids);
        let done = rig.attempt();
        assert_eq!(
            done.state,
            LlmAttemptState::Replied,
            "{:?}",
            done.error_json
        );
    }
}

#[tokio::test]
async fn a_run_id_without_a_receipt_leaves_the_release_open() {
    let rig = Rig::started_seat(withdrawn(2), &[Answer::Unreceipted]);
    rig.verify();
    rig.drive(100).await;
    assert_eq!(rig.calls().len(), 1);
    let hold = rig.hold();
    assert_eq!(hold["state"], "released");
    assert_eq!(
        hold["active_send"]["send_id"],
        format!("{SEND}-catalog-continuation-1")
    );
    assert!(rig.catalog_send()["receipt"].is_null());
    rig.finish(1);
    rig.drive(70).await;
    assert_eq!(rig.hold()["state"], "episode");
    assert_eq!(rig.calls().len(), 1);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}

#[tokio::test]
async fn a_continuation_with_an_unknown_receipt_is_read_until_the_runner_finds_it() {
    let rig = Rig::started_seat(withdrawn(2), &[Answer::Vague, Answer::Complete]);
    rig.verify();
    rig.drive(100).await;
    assert_eq!(rig.calls().len(), 1);
    assert_eq!(rig.catalog_send()["receipt"]["state"], "unknown");
    assert!(rig.hold().is_null());
    assert_eq!(rig.attempt().state, LlmAttemptState::Sent);
    rig.finish(1);
    rig.drive(70).await;
    assert_eq!(rig.calls().len(), 1);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}

/// The turn after a reply that could not be used, after a reply that broke its contract and
/// after a pause are all followed by the same saved receipt.
const LATER_TURNS: [&str; 3] = ["mergeReplyContinuation", "replyRepair", "pauseResume"];

/// Give the seat a later turn whose saved receipt is `unknown`, and return its send ID.
fn later_turn_with_an_unknown_receipt(rig: &Rig, key: &str) -> String {
    let send_id = format!("{SEND}-later-turn");
    let request = crate::llm_runner_consumer::RecordedSend {
        send_id: send_id.clone(),
        project_root: Some(rig.rt.core_ctx.project_root.clone()),
        scope: None,
        request: json!({"send_id":send_id, "prompt":"Go on."}).into(),
    };
    let marker = json!({"attemptId":ATTEMPT, "sendId":send_id, "claimedAt":1,
        "continuationSeq":1, "request":request, "receipt":{"state":"unknown"}});
    sql(
        &rig.rt,
        "UPDATE llm_attempt SET registry_context_json=json_set(registry_context_json,?2,json(?3)) WHERE attempt_id=?1",
        &[&ATTEMPT, &format!("$.{key}"), &marker.to_string()],
    );
    send_id
}

/// A runner that knows the send but can't say where it went may have run it already, so the
/// turn is only read again.
#[tokio::test]
async fn a_later_turn_with_an_unknown_receipt_is_read_again_and_never_sent_twice() {
    for key in LATER_TURNS {
        let mut rig = Rig::started_seat(withdrawn(2), &[]);
        let send_id = later_turn_with_an_unknown_receipt(&rig, key);
        let running = json!({"state":"active", "run_id":"run-later"});
        rig.runner.lock().unwrap().sent.push(Sent {
            id: send_id,
            status: json!({"state":"unknown"}),
            run: running.clone(),
            result: running,
        });
        rig.drive(70).await;
        rig.restart(true);
        assert_eq!(rig.context()[key]["receipt"]["state"], "unknown", "{key}");
        assert_eq!(rig.attempt().state, LlmAttemptState::Sent, "{key}");
        rig.finish(1);
        rig.drive(70).await;
        assert!(rig.calls().is_empty(), "{key}: {:?}", rig.sent_ids());
        let done = rig.attempt();
        assert_eq!(
            done.state,
            LlmAttemptState::Replied,
            "{key}: {:?}",
            done.error_json
        );
    }
}

/// A runner that answers `unknown_send` has no record of the turn, so nothing would ever
/// finish it. It goes out once more under the same ID, which the runner uses to recognise a
/// send that it does have. A seat that is being stopped or has ended starts no new turn.
#[tokio::test]
async fn a_later_turn_the_runner_has_no_record_of_goes_out_again_under_its_own_id() {
    for key in LATER_TURNS {
        let mut rig = Rig::started_seat(withdrawn(2), &[Answer::Run]);
        let send_id = later_turn_with_an_unknown_receipt(&rig, key);
        for state in ["canceling", "failed"] {
            sql(&rig.rt, "UPDATE llm_attempt SET state=?1", &[&state]);
            let answer = rig
                .rt
                .campaign
                .follow_consult_attempt(
                    rig.rt.campaign_ports(),
                    &rig.rt.core_ctx.project_root,
                    &rig.broca.consumer(),
                    &rig.attempt(),
                )
                .await
                .unwrap();
            assert_eq!(answer.run_id(), None, "{key}: {state}");
            assert!(rig.calls().is_empty(), "{key}: {state}");
        }
        sql(&rig.rt, "UPDATE llm_attempt SET state='sent'", &[]);

        rig.drive(10).await;
        assert_eq!(rig.sent_ids(), [send_id.clone()], "{key}");
        assert_eq!(rig.calls()[0]["prompt"], "Go on.", "{key}");
        assert_eq!(rig.context()[key]["receipt"]["run_id"], "run-1", "{key}");
        rig.restart(true);
        rig.drive(70).await;
        rig.finish(1);
        rig.drive(70).await;
        assert_eq!(rig.sent_ids(), [send_id], "{key}");
        let done = rig.attempt();
        assert_eq!(
            done.state,
            LlmAttemptState::Replied,
            "{key}: {:?}",
            done.error_json
        );
    }
}

#[tokio::test]
async fn a_withdrawal_that_is_not_held_cools_no_route() {
    // Synthetic: the runner's recorded withdrawals carry no HTTP status or retry time. The
    // second code shows that the same error cools the route under any other name.
    for (code, cooldowns) in [("catalog_withdrawn", 0), ("rate_limited", 1)] {
        let mut run = stopped("run-0", 2, None, "provider");
        run["error"]["provider_code"] = json!(code);
        run["error"]["status"] = json!(429);
        run["error"]["retry_after_secs"] = json!(60);
        let rig = Rig::started_seat(run, &[]);
        rig.verify();
        rig.pass().await;
        assert!(rig.context()["catalogTurn"].is_null());
        assert_ne!(rig.attempt().state, LlmAttemptState::Sent);
        assert_eq!(
            rig.recorder.calls.lock().unwrap().len(),
            cooldowns,
            "{code}"
        );
    }
}

#[tokio::test]
async fn a_failed_continuation_is_not_a_seat_that_never_started() {
    let mut first = withdrawn(0);
    first["usage"] = json!({"steps":0, "input_tokens":0, "output_tokens":0});
    // The second seat fails the same way on its own first turn.
    for (first, answers, never_started) in [
        (first, &[Answer::Fail][..], false),
        (failed_before_a_step("run-0"), &[][..], true),
    ] {
        let rig = Rig::started_seat(first, answers);
        rig.verify();
        rig.drive(35).await;
        assert_eq!(rig.calls().len(), answers.len());
        let ended = rig.attempt();
        assert_ne!(ended.state, LlmAttemptState::Sent);
        let error: Value = serde_json::from_str(&ended.error_json.unwrap()).unwrap();
        assert_eq!(error["provider"]["provider_code"], "model_not_found");
        assert_eq!(!error["preStartSeatRefusal"].is_null(), never_started);
    }
}

#[tokio::test]
async fn a_pause_keeps_the_answer_of_a_release_that_was_still_open() {
    let rig = Rig::started_seat(withdrawn(2), &[Answer::Unreceipted]);
    rig.verify();
    rig.drive(33).await;
    assert_eq!(rig.hold()["state"], "released");
    // The turn finishes before the drive has read its receipt.
    rig.finish(1);
    rig.pause().await;
    let done = rig.attempt();
    assert_eq!(
        done.state,
        LlmAttemptState::Replied,
        "{:?}",
        done.error_json
    );
    rig.assert_usage(430, 25);
    rig.resume().await;
    rig.drive(70).await;
    assert_eq!(rig.calls().len(), 1);
}

#[tokio::test]
async fn without_a_trust_file_a_refused_seat_ends_as_it_does_without_a_policy() {
    for refusal in [Answer::Refuse, Answer::Queue] {
        let mut plain = Rig::first_send(&[refusal]);
        plain.restart(false);
        plain.drive(90).await;
        let ended = plain.attempt().state;
        assert!(!matches!(
            ended,
            LlmAttemptState::Prepared | LlmAttemptState::Sent
        ));
        for held_before in [false, true] {
            let mut answers = vec![refusal];
            if held_before {
                answers.insert(0, Answer::Refuse);
            }
            let rig = Rig::first_send(&answers);
            if held_before {
                rig.pass().await;
                assert_eq!(rig.hold()["state"], "waiting");
            }
            rig.trust(CatalogTrust::Absent);
            rig.drive(if held_before { 120 } else { 90 }).await;
            assert_eq!(
                rig.calls().len(),
                answers.len(),
                "held_before={held_before}"
            );
            assert_ne!(rig.hold()["state"], "waiting", "held_before={held_before}");
            assert_eq!(rig.attempt().state, ended, "held_before={held_before}");
        }
    }
}

#[tokio::test]
async fn a_stopped_seat_whose_trust_file_went_missing_still_gets_its_continuation() {
    let rig = Rig::started_seat(withdrawn(2), &[Answer::Complete]);
    rig.pass().await;
    assert_eq!(rig.hold()["state"], "waiting");
    rig.trust(CatalogTrust::Absent);
    rig.drive(90).await;
    assert_eq!(rig.sent_ids(), [format!("{SEND}-catalog-continuation-1")]);
    assert_eq!(rig.attempt().state, LlmAttemptState::Replied);
}
