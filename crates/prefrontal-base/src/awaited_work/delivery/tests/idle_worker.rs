use super::*;
use crate::inbox::broca::{BrocaWire, BrocaWorkerAdapter};
use crate::inbox::scheduler::{
    InboxAdapter, InboxObserver, InboxScheduler, TargetActivity, TargetKind,
};
use crate::llm_runner_consumer::{LlmRunnerConsumerError, LlmRunnerSendFollow, LlmRunnerSendReply};
use prefrontal_core::manager::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};

const RUN_ENDED: i64 = 2_000;
const ANSWER: i64 = RUN_ENDED + 1_000;
const IDLE_HOUR: i64 = RUN_ENDED + 60 * 60_000;

struct WorkerRunner {
    refusal: bool,
    sends: Mutex<Vec<serde_json::Value>>,
    status: Mutex<Option<LateStatus>>,
    status_reads: Mutex<Vec<String>>,
}

#[derive(Clone, Copy)]
enum LateStatus {
    Unknown,
    Landed,
    NotSent,
}

impl WorkerRunner {
    fn new(refusal: bool) -> Self {
        Self {
            refusal,
            sends: Mutex::default(),
            status: Mutex::default(),
            status_reads: Mutex::default(),
        }
    }
}

#[async_trait::async_trait]
impl BrocaWire for WorkerRunner {
    fn request(
        &self,
        task_id: &str,
        session: &str,
        send_id: &str,
        prompt: &str,
        _delivery: crate::llm_runner_consumer::SendDelivery,
    ) -> Result<serde_json::Value, String> {
        assert_eq!((task_id, session), (TASK, SESSION));
        Ok(json!({"send_id":send_id,"prompt":prompt,"delivery":"steer"}))
    }

    fn capabilities(&self) -> serde_json::Value {
        json!({"steer":false,"delivery_order":false})
    }

    async fn send(
        &self,
        _: &str,
        request: &serde_json::Value,
    ) -> Result<LlmRunnerSendReply, LlmRunnerConsumerError> {
        assert!(
            request.get("delivery").is_none(),
            "idle workers need no steering capability"
        );
        let mut sends = self.sends.lock().unwrap();
        sends.push(request.clone());
        let reply = if self.refusal {
            json!({"state":"not_delivered","reason":cortexkit_role_llm_runner::send::REASON_HOST_REFUSED})
        } else if sends.len() == 1 && self.status.lock().unwrap().is_some() {
            json!({"state":"finished","run_id":"next-turn","reason":"completed"})
        } else {
            json!({"state":"active","run_id":"next-turn","delivered":{"as":"turn","ref":"next-turn"}})
        };
        Ok(serde_json::from_value(reply).unwrap())
    }

    async fn follow(
        &self,
        _: &str,
        _: &serde_json::Value,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        panic!("an unconfirmed result must not replay the original send")
    }

    async fn follow_status(
        &self,
        task: &str,
        session: &str,
        request: &serde_json::Value,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        assert_eq!((task, session), (TASK, SESSION));
        self.status_reads
            .lock()
            .unwrap()
            .push(request["send_id"].as_str().unwrap().to_owned());
        let reply = match self.status.lock().unwrap().expect("unexpected status read") {
            LateStatus::Unknown => json!({"state":"unknown"}),
            LateStatus::Landed => {
                json!({"state":"finished","run_id":"next-turn","reason":"completed",
                "delivered":{"as":"turn","ref":"next-turn"}})
            }
            LateStatus::NotSent => return Ok(LlmRunnerSendFollow::UnknownSend),
        };
        Ok(LlmRunnerSendFollow::Reply(
            serde_json::from_value(reply).unwrap(),
        ))
    }
}

struct Observer;

impl InboxObserver for Observer {
    fn observe(&self, target: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        matches!(target, InboxTarget::Head(_)).then(|| TargetActivity {
            idle: true,
            boot_id: "fixture".into(),
            sequence: RUN_ENDED,
            capabilities: json!({}),
        })
    }
}

struct HeadReceiver(Arc<AlfonsoCoreStore>, Mutex<Vec<String>>);

impl InboxAdapter for HeadReceiver {
    fn wire_request(&self, _: &InboxAttempt, _: &[u8]) -> serde_json::Value {
        serde_json::Value::Null
    }

    fn send(&self, attempt: &InboxAttempt) {
        self.1
            .lock()
            .unwrap()
            .push(String::from_utf8(attempt.bytes.clone().unwrap()).unwrap());
        self.0
            .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, IDLE_HOUR)
            .unwrap();
    }
}

#[tokio::test]
async fn expired_answer_checks_its_receipt_even_if_it_polled_just_before_the_bound() {
    use prefrontal_core_store::inbox::{REFUSAL_RETRY_MS, UNCONFIRMED_BOUND_MS};

    for final_status in [LateStatus::Landed, LateStatus::NotSent] {
        let rig = Rig::new();
        let store = rig.restart();
        ended_worker(&rig, &store);
        finish_answer(&store);
        let item_id = only_pending(&store, &worker()).item_id;
        let runner = Arc::new(WorkerRunner::new(false));
        *runner.status.lock().unwrap() = Some(LateStatus::Unknown);
        let (scheduler, adapter, _) = scheduler(&store, &runner);
        assert_eq!(scheduler.run_pass(ANSWER).unwrap().claimed, 1);
        adapter.tick(ANSWER).await.unwrap();
        let item = store.inbox_get(&item_id).unwrap().unwrap();
        assert_eq!(item.state, ItemState::Unconfirmed);
        let attempt = store
            .inbox_attempt(&item.attempt_id.unwrap())
            .unwrap()
            .unwrap();

        let bound = ANSWER + UNCONFIRMED_BOUND_MS;
        scheduler.run_pass(bound - 1).unwrap();
        adapter.tick(bound - 1).await.unwrap();
        *runner.status.lock().unwrap() = Some(final_status);
        scheduler.run_pass(bound).unwrap();
        adapter.tick(bound).await.unwrap();
        assert_eq!(
            *runner.status_reads.lock().unwrap(),
            [attempt.send_id.clone(), attempt.send_id.clone()]
        );
        match final_status {
            LateStatus::Landed => assert_eq!(rig.delivered_at(), Some(bound)),
            LateStatus::NotSent => {
                assert_eq!(only_pending(&store, &worker()).item_id, item_id);
                let retry = bound + REFUSAL_RETRY_MS;
                assert_eq!(scheduler.run_pass(retry).unwrap().claimed, 1);
                adapter.tick(retry).await.unwrap();
                assert_eq!(scheduler.run_pass(retry + 1).unwrap().claimed, 0);
                assert_eq!(rig.delivered_at(), Some(retry));
                let sends = runner.sends.lock().unwrap();
                assert_eq!(sends.len(), 2);
                assert_ne!(sends[0]["send_id"], sends[1]["send_id"]);
            }
            LateStatus::Unknown => unreachable!(),
        }
        assert_eq!(
            store.inbox_get(&item_id).unwrap().unwrap().state,
            ItemState::Landed
        );
        assert!(!adapter.follows(&attempt.attempt_id));
    }
}

fn ended_worker(rig: &Rig, store: &AlfonsoCoreStore) {
    rig.worker(store);
    start(store, WORKER_SCOPE);
    let state = json!({"latest_run_id":"first-turn",
        "ended_run":{"runId":"first-turn","state":"completed","sinceMs":RUN_ENDED}});
    store
        .set_task_substrate_run_json(TASK, Some(&state.to_string()), RUN_ENDED)
        .unwrap();
    store
        .observe_owned_runner(SESSION, "first-turn", "completed", None, RUN_ENDED)
        .unwrap();
}

fn finish_answer(store: &AlfonsoCoreStore) {
    let answer: FinishParams = serde_json::from_value(json!({
        "instance":"one","key":KEY,"outcome":"done","summary":"The late sidekick answer."
    }))
    .unwrap();
    store
        .finish_awaited_work(MODULE, &answer, ANSWER)
        .unwrap()
        .unwrap();
    admit_pending(store, ANSWER).unwrap();
}

fn scheduler(
    store: &Arc<AlfonsoCoreStore>,
    runner: &Arc<WorkerRunner>,
) -> (InboxScheduler, Arc<BrocaWorkerAdapter>, Arc<HeadReceiver>) {
    let broca = BrocaWorkerAdapter::new(store.clone(), runner.clone());
    let head = Arc::new(HeadReceiver(store.clone(), Mutex::default()));
    let scheduler = InboxScheduler::new(
        store.clone(),
        broca.observer(Arc::new(Observer)),
        Arc::new(render::EmptyTemplateCatalog),
        Arc::new(PauseAwareReadiness::new(store.clone())),
    )
    .with_adapter(TargetKind::Worker, "broca", broca.clone())
    .with_adapter(TargetKind::Head, "opencode", head.clone());
    (scheduler, broca, head)
}

#[tokio::test]
async fn late_awaited_work_result_starts_one_idle_worker_turn_and_lands() {
    let rig = Rig::new();
    let store = rig.restart();
    ended_worker(&rig, &store);
    let runner = Arc::new(WorkerRunner::new(false));
    let (scheduler, adapter, _) = scheduler(&store, &runner);
    assert_eq!(scheduler.run_pass(RUN_ENDED).unwrap().claimed, 0);
    finish_answer(&store);
    let item = only_pending(&store, &worker());
    assert_eq!(scheduler.run_pass(ANSWER).unwrap().claimed, 1);
    assert_eq!(
        scheduler.run_pass(ANSWER).unwrap().claimed,
        0,
        "in-flight result cannot start another turn"
    );
    assert_eq!(rig.delivered_at(), None, "claim is not delivery");
    adapter.tick(ANSWER).await.unwrap();
    assert_eq!(scheduler.run_pass(ANSWER + 1).unwrap().claimed, 0);
    assert_eq!(
        store.inbox_get(&item.item_id).unwrap().unwrap().state,
        ItemState::Landed
    );
    assert_eq!(rig.delivered_at(), Some(ANSWER));
    let sends = runner.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    let prompt = sends[0]["prompt"].as_str().unwrap();
    assert!(prompt.contains("The late sidekick answer."));
    assert!(prompt.contains("arrived after your last turn ended"));
}

#[tokio::test]
async fn terminal_result_supersedes_pending_progress_when_worker_turn_ends() {
    let rig = Rig::new();
    let store = rig.restart();
    ended_worker(&rig, &store);
    progress(&store, "progress that has not been sent");
    store.set_task_run_value(TASK, json!({
        "latest_run_id":"first-turn",
        "ended_run":{"runId":"first-turn","state":"completed","sinceMs":RUN_ENDED},
        "mason_submissions":{"first-turn":{"run_id":"first-turn","started_at":1,
            "snapshotted_at":RUN_ENDED,"report":{"mode":"submit_tool","enforcement":"enforced",
                "validation":"passed","value":{"status":"completed","commit_sha":""}}}}
    }), RUN_ENDED).unwrap();
    admit_pending(&store, RUN_ENDED).unwrap();
    let progress = only_pending(&store, &worker());
    let runner = Arc::new(WorkerRunner::new(false));
    let (scheduler, adapter, _) = scheduler(&store, &runner);
    assert_eq!(scheduler.run_pass(RUN_ENDED).unwrap().claimed, 0);

    finish_answer(&store);
    assert_eq!(scheduler.run_pass(ANSWER).unwrap().claimed, 1);
    assert_eq!(adapter.tick(ANSWER).await.unwrap().sent, 1);
    assert_eq!(rig.delivered_at(), Some(ANSWER));
    assert_eq!(
        store.inbox_get(&progress.item_id).unwrap().unwrap().state,
        ItemState::Retired
    );
    let sends = runner.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    let prompt = sends[0]["prompt"].as_str().unwrap();
    assert!(prompt.contains("The late sidekick answer."));
    assert!(!prompt.contains("progress that has not been sent"));
}

#[tokio::test]
async fn terminal_result_waits_for_ready_progress_then_starts_the_idle_turn() {
    let rig = Rig::new();
    let store = rig.restart();
    ended_worker(&rig, &store);
    progress(&store, "progress already assigned to an attempt");
    admit_pending(&store, RUN_ENDED).unwrap();
    let progress = only_pending(&store, &worker());
    let attempt = freeze(&store, &progress, RUN_ENDED);

    finish_answer(&store);
    assert!(store.inbox_pending_items(&worker()).unwrap().is_empty());
    assert!(store
        .inbox_mark_sending(&attempt.attempt_id, ANSWER)
        .unwrap());
    store
        .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, ANSWER)
        .unwrap();

    admit_pending(&store, ANSWER + 1).unwrap();
    let runner = Arc::new(WorkerRunner::new(false));
    let (scheduler, adapter, _) = scheduler(&store, &runner);
    assert_eq!(scheduler.run_pass(ANSWER + 1).unwrap().claimed, 1);
    assert_eq!(adapter.tick(ANSWER + 1).await.unwrap().sent, 1);
    assert_eq!(rig.delivered_at(), Some(ANSWER + 1));
}

#[tokio::test]
async fn submitted_worker_unconfirmed_awaited_work_result_resolves_after_restart() {
    use prefrontal_core_store::inbox::{AttemptPhase, REFUSAL_RETRY_MS, UNCONFIRMED_BOUND_MS};

    for recovered_status in [LateStatus::Landed, LateStatus::NotSent, LateStatus::Unknown] {
        let rig = Rig::new();
        let store = rig.restart();
        ended_worker(&rig, &store);
        finish_answer(&store);
        let item_id = only_pending(&store, &worker()).item_id;
        let runner = Arc::new(WorkerRunner::new(false));
        *runner.status.lock().unwrap() = Some(LateStatus::Unknown);
        let (first_scheduler, adapter, _) = scheduler(&store, &runner);
        assert_eq!(first_scheduler.run_pass(ANSWER).unwrap().claimed, 1);
        adapter.tick(ANSWER).await.unwrap();
        let item = store.inbox_get(&item_id).unwrap().unwrap();
        assert_eq!(item.state, ItemState::Unconfirmed);
        let attempt_id = item.attempt_id.unwrap();
        let attempt = store.inbox_attempt(&attempt_id).unwrap().unwrap();
        assert_eq!(attempt.phase, AttemptPhase::Settled);
        assert_eq!(rig.delivered_at(), None);

        let submitted = ANSWER + 10;
        store.set_task_run_value(TASK, json!({
            "latest_run_id":"next-turn",
            "ended_run":{"runId":"next-turn","state":"completed","sinceMs":submitted},
            "mason_submissions":{"next-turn":{"run_id":"next-turn","started_at":1,
                "snapshotted_at":submitted,"report":{"mode":"submit_tool","enforcement":"enforced",
                    "validation":"passed","value":{"status":"completed","commit_sha":""}}}}
        }), submitted).unwrap();
        store
            .observe_owned_runner(SESSION, "next-turn", "completed", None, submitted)
            .unwrap();
        let claim = |store: &AlfonsoCoreStore, now| {
            let task = store.get_task(TASK).unwrap().unwrap();
            store
                .claim_completing_after_completed_run(
                    TASK,
                    &TaskStateUpdate {
                        task_state: Some("completing".into()),
                        ..TaskStateUpdate::default()
                    },
                    task.row_version,
                    now,
                    now,
                )
                .unwrap()
        };
        assert!(!matches!(
            claim(&store, submitted),
            TaskCasOutcome::Applied { .. }
        ));

        let first_poll = ANSWER + crate::inbox::broca::FOLLOW_AFTER_SILENCE_MS;
        adapter.tick(first_poll).await.unwrap();
        assert_eq!(
            runner.status_reads.lock().unwrap().as_slice(),
            std::slice::from_ref(&attempt.send_id)
        );
        assert_eq!(
            store.inbox_get(&item_id).unwrap().unwrap().state,
            ItemState::Unconfirmed
        );
        drop(adapter);
        drop(first_scheduler);
        drop(store);

        let restart_at = ANSWER + UNCONFIRMED_BOUND_MS / 2;
        let store = rig.restart();
        let report = crate::inbox::recovery::recover_on_boot(&store, restart_at).unwrap();
        let (scheduler, adapter, _) = scheduler(&store, &runner);
        adapter.recover(&report);
        assert!(
            store.inbox_has_worker_work().unwrap(),
            "the receipt is the worker's only inbox work"
        );
        assert_eq!(store.inbox_worker_placements().unwrap().len(), 1);
        assert_eq!(
            adapter.next_action_at(restart_at).unwrap(),
            Some(restart_at)
        );
        assert_eq!(scheduler.run_pass(restart_at).unwrap().claimed, 0);
        *runner.status.lock().unwrap() = Some(recovered_status);
        adapter.tick(restart_at).await.unwrap();
        assert_eq!(
            *runner.status_reads.lock().unwrap(),
            [attempt.send_id.clone(), attempt.send_id.clone()]
        );
        assert_eq!(runner.sends.lock().unwrap().len(), 1);

        let resolved_at = match recovered_status {
            LateStatus::Landed => restart_at,
            LateStatus::NotSent => {
                assert_eq!(only_pending(&store, &worker()).item_id, item_id);
                let retry = restart_at + REFUSAL_RETRY_MS;
                assert_eq!(scheduler.run_pass(retry).unwrap().claimed, 1);
                adapter.tick(retry).await.unwrap();
                assert_eq!(scheduler.run_pass(retry + 1).unwrap().claimed, 0);
                let sends = runner.sends.lock().unwrap();
                assert_eq!(sends.len(), 2);
                assert_ne!(sends[0]["send_id"], sends[1]["send_id"]);
                retry
            }
            LateStatus::Unknown => {
                let bound = ANSWER + UNCONFIRMED_BOUND_MS;
                assert_eq!(
                    store.inbox_scheduler_next_action_at(bound - 1).unwrap(),
                    Some(bound)
                );
                scheduler.run_pass(bound - 1).unwrap();
                assert!(!matches!(
                    claim(&store, bound - 1),
                    TaskCasOutcome::Applied { .. }
                ));
                scheduler.run_pass(bound).unwrap();
                adapter.tick(bound).await.unwrap();
                let item = store.inbox_get(&item_id).unwrap().unwrap();
                assert_eq!(item.state, ItemState::Retired);
                assert_eq!(item.retired_reason.as_deref(), Some("undeliverable"));
                assert_eq!(rig.delivered_at(), None);
                assert!(!adapter.follows(&attempt_id));
                assert!(matches!(
                    claim(&store, bound),
                    TaskCasOutcome::Applied { .. }
                ));
                continue;
            }
        };
        assert_eq!(
            store.inbox_get(&item_id).unwrap().unwrap().state,
            ItemState::Landed
        );
        assert_eq!(rig.delivered_at(), Some(resolved_at));
        assert_eq!(
            store
                .acknowledge_awaited_work_turn(TASK, SESSION, resolved_at + 1)
                .unwrap(),
            1
        );
        assert!(matches!(
            claim(&store, resolved_at + 1),
            TaskCasOutcome::Applied { .. }
        ));
    }
}

#[tokio::test]
async fn refused_idle_worker_result_stays_queued_and_owner_receives_stall_at_one_hour() {
    let rig = Rig::new();
    let store = rig.restart();
    ended_worker(&rig, &store);
    store
        .register_inbox_test_head("head", "opencode", "parent")
        .unwrap();
    assert!(store.task_has_stall_owner(TASK).unwrap());
    finish_answer(&store);
    let item = only_pending(&store, &worker());
    let runner = Arc::new(WorkerRunner::new(true));
    let (scheduler, adapter, head) = scheduler(&store, &runner);
    scheduler.run_pass(ANSWER).unwrap();
    assert_eq!(adapter.tick(ANSWER).await.unwrap().sent, 1);
    assert_eq!(only_pending(&store, &worker()).item_id, item.item_id);
    assert!(store
        .awaited_work_holds_reminders(TASK, ANSWER + 10 * 60_000 - 1)
        .unwrap());
    assert!(!store
        .awaited_work_holds_reminders(TASK, ANSWER + 10 * 60_000)
        .unwrap());
    assert_eq!(store.scan_owned_execution_stalls(IDLE_HOUR - 1).unwrap(), 0);
    assert_eq!(store.scan_owned_execution_stalls(IDLE_HOUR).unwrap(), 1);
    assert_eq!(scheduler.run_pass(IDLE_HOUR).unwrap().claimed, 1);
    assert_eq!(store.scan_owned_execution_stalls(IDLE_HOUR + 1).unwrap(), 0);
    assert_eq!(scheduler.run_pass(IDLE_HOUR + 1).unwrap().claimed, 0);
    let notices = head.1.lock().unwrap();
    assert_eq!(notices.len(), 1);
    assert!(
        notices[0].contains(&format!("{MODULE}:{KEY}")),
        "{}",
        notices[0]
    );
    assert_eq!(only_pending(&store, &worker()).item_id, item.item_id);
    assert_eq!(rig.delivered_at(), None);
    assert!(store
        .worker_has_awaited_work_completion_hold(TASK, IDLE_HOUR)
        .unwrap());
}

#[tokio::test]
async fn idle_worker_with_open_work_or_owner_pause_stays_quiet() {
    let rig = Rig::new();
    let store = rig.restart();
    ended_worker(&rig, &store);
    store
        .register_inbox_test_head("head", "opencode", "parent")
        .unwrap();
    assert!(store.task_has_stall_owner(TASK).unwrap());
    let runner = Arc::new(WorkerRunner::new(false));
    let (scheduler, adapter, head) = scheduler(&store, &runner);
    progress(&store, "still researching");
    admit_pending(&store, IDLE_HOUR).unwrap();
    assert!(store.awaited_work_idle_wait(TASK, IDLE_HOUR).unwrap().0);
    assert_eq!(store.scan_owned_execution_stalls(IDLE_HOUR).unwrap(), 0);
    assert_eq!(scheduler.run_pass(IDLE_HOUR).unwrap().claimed, 0);
    assert_eq!(adapter.tick(IDLE_HOUR).await.unwrap().sent, 0);
    assert!(head.1.lock().unwrap().is_empty());

    let rig = Rig::new();
    let store = rig.restart();
    ended_worker(&rig, &store);
    finish_answer(&store);
    assert!(store
        .record_task_pause(TASK, "parent", "hold", None, ANSWER)
        .unwrap());
    let (scheduler, adapter, _) = self::scheduler(&store, &runner);
    assert_eq!(scheduler.run_pass(ANSWER).unwrap().claimed, 0);
    assert_eq!(adapter.tick(ANSWER).await.unwrap().sent, 0);
    assert_eq!(rig.delivered_at(), None);
    assert!(runner.sends.lock().unwrap().is_empty());
}

/// Broca's `session.read` reply for the worker's transcript, with send ids.
fn transcript(messages: serde_json::Value) -> crate::llm_runner_consumer::LlmRunnerReadPage {
    crate::llm_runner_consumer::contract_read_reply(json!({
        "messages": messages,
        "history_version": 1,
        "incarnation": "fixture",
        "lineage_state": {"last_run_id":"next-turn","state":"completed","reason":"completed","usage":{}}
    }))
    .unwrap()
}

fn run() -> serde_json::Value {
    json!({"run_id":"next-turn","episode":"next-turn","final":false})
}

fn transcript_entry(ordinal: u64, role: &str, at: i64) -> serde_json::Value {
    json!({"ordinal":ordinal,"mid":format!("m{ordinal}"),"written_at":at,"run":run(),
        "created_at":at,"part_keys":[format!("m{ordinal}#0")],
        "message":{"role":role,"content":[{"type":"text","text":"working"}]}})
}

/// A tool result that Broca used to carry the notice of `send_id`.
fn carrying_tool_result(ordinal: u64, send_id: &str, at: i64) -> serde_json::Value {
    json!({"ordinal":ordinal,"mid":format!("m{ordinal}"),"written_at":at,"run":run(),
        "created_at":at,"part_keys":[format!("m{ordinal}#0")],
        "delivered_as":{"mode":"tool_result","call_key":"fixture:1"},
        "notices":[{"part":0,"call_key":"fixture:1","send_id":send_id,"sender":"prefrontal",
            "text":"The late sidekick answer.","delivered_as":"tool_result"}],
        "message":{"role":"tool","content":[{"type":"tool_result","tool_call_id":"call-1",
            "output":{"kind":"text","text":"done"},"is_error":false}]}})
}

fn claim_completing(store: &AlfonsoCoreStore, now: i64) -> bool {
    let task = store.get_task(TASK).unwrap().unwrap();
    matches!(
        store
            .claim_completing_after_completed_run(
                TASK,
                &TaskStateUpdate {
                    task_state: Some("completing".into()),
                    ..TaskStateUpdate::default()
                },
                task.row_version,
                now,
                now,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    )
}

/// A late result goes to the worker as a send that Broca reports `finished`
/// without a delivered receipt, so its item is `unconfirmed`. The worker has
/// submitted and its run has completed, so its delivery is held.
async fn held_by_unconfirmed_result(
    rig: &Rig,
    store: &Arc<AlfonsoCoreStore>,
    runner: &Arc<WorkerRunner>,
) -> (
    InboxScheduler,
    Arc<BrocaWorkerAdapter>,
    String,
    InboxAttempt,
) {
    ended_worker(rig, store);
    finish_answer(store);
    let item_id = only_pending(store, &worker()).item_id;
    *runner.status.lock().unwrap() = Some(LateStatus::Unknown);
    let (scheduler, adapter, _) = scheduler(store, runner);
    assert_eq!(scheduler.run_pass(ANSWER).unwrap().claimed, 1);
    adapter.tick(ANSWER).await.unwrap();
    let item = store.inbox_get(&item_id).unwrap().unwrap();
    assert_eq!(item.state, ItemState::Unconfirmed);
    let attempt = store
        .inbox_attempt(&item.attempt_id.unwrap())
        .unwrap()
        .unwrap();
    let submitted = ANSWER + 10;
    store.set_task_run_value(TASK, json!({
        "latest_run_id":"next-turn",
        "ended_run":{"runId":"next-turn","state":"completed","sinceMs":submitted},
        "mason_submissions":{"next-turn":{"run_id":"next-turn","started_at":1,
            "snapshotted_at":submitted,"report":{"mode":"submit_tool","enforcement":"enforced",
                "validation":"passed","value":{"status":"completed","commit_sha":""}}}}
    }), submitted).unwrap();
    store
        .observe_owned_runner(SESSION, "next-turn", "completed", None, submitted)
        .unwrap();
    assert!(
        !claim_completing(store, submitted),
        "the result holds the delivery"
    );
    (scheduler, adapter, item_id, attempt)
}

#[tokio::test]
async fn unconfirmed_late_result_missing_from_the_transcript_wakes_the_submitted_worker_once() {
    let rig = Rig::new();
    let store = rig.restart();
    let runner = Arc::new(WorkerRunner::new(false));
    let (scheduler, adapter, item_id, attempt) =
        held_by_unconfirmed_result(&rig, &store, &runner).await;
    let sends = store.inbox_unconfirmed_worker_result_sends(TASK).unwrap();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].send_id, attempt.send_id);

    // The transcript covers the send's time and never shows it: proven unsent.
    let page = transcript(json!([
        transcript_entry(1, "user", ANSWER - 500),
        transcript_entry(2, "assistant", ANSWER + 5),
    ]));
    let now = ANSWER + 20;
    assert_eq!(
        crate::awaited_work::unconfirmed_results::settle_from_transcript(
            &store, &sends, &page, now, false,
        ),
        1
    );
    assert_eq!(only_pending(&store, &worker()).item_id, item_id);
    assert!(store
        .inbox_unconfirmed_worker_result_sends(TASK)
        .unwrap()
        .is_empty());

    // The inbox delivers it once, under a new send, as an idle-start turn.
    assert_eq!(scheduler.run_pass(now).unwrap().claimed, 1);
    adapter.tick(now).await.unwrap();
    assert_eq!(scheduler.run_pass(now + 1).unwrap().claimed, 0);
    {
        let sends = runner.sends.lock().unwrap();
        assert_eq!(sends.len(), 2);
        assert_ne!(sends[0]["send_id"], sends[1]["send_id"]);
        assert!(sends[1]["prompt"]
            .as_str()
            .unwrap()
            .contains("The late sidekick answer."));
    }
    assert_eq!(
        store.inbox_get(&item_id).unwrap().unwrap().state,
        ItemState::Landed
    );
    assert_eq!(rig.delivered_at(), Some(now));
    // The worker's turn on that wake releases the delivery with no prompt.
    assert_eq!(
        store
            .acknowledge_awaited_work_turn(TASK, SESSION, now + 1)
            .unwrap(),
        1
    );
    assert!(claim_completing(&store, now + 1));
}

#[tokio::test]
async fn unconfirmed_late_result_carried_in_the_transcript_lands_without_a_resend() {
    let rig = Rig::new();
    let store = rig.restart();
    let runner = Arc::new(WorkerRunner::new(false));
    let (_scheduler, _adapter, item_id, attempt) =
        held_by_unconfirmed_result(&rig, &store, &runner).await;
    let sends = store.inbox_unconfirmed_worker_result_sends(TASK).unwrap();

    let presented = ANSWER + 3;
    let page = transcript(json!([
        transcript_entry(1, "user", ANSWER - 500),
        carrying_tool_result(2, &attempt.send_id, presented),
        transcript_entry(3, "assistant", ANSWER + 5),
    ]));
    assert_eq!(
        crate::awaited_work::unconfirmed_results::settle_from_transcript(
            &store,
            &sends,
            &page,
            ANSWER + 20,
            false,
        ),
        1
    );
    assert_eq!(
        store.inbox_get(&item_id).unwrap().unwrap().state,
        ItemState::Landed
    );
    assert_eq!(rig.delivered_at(), Some(presented));
    assert_eq!(runner.sends.lock().unwrap().len(), 1, "never resent");
    // The worker's later turn in that run read it, so the delivery releases.
    assert_eq!(
        store
            .acknowledge_awaited_work_turn(TASK, SESSION, ANSWER + 5)
            .unwrap(),
        1
    );
    assert!(claim_completing(&store, ANSWER + 5));
}

#[tokio::test]
async fn unconfirmed_late_result_stays_held_when_the_transcript_proves_nothing() {
    let rig = Rig::new();
    let store = rig.restart();
    let runner = Arc::new(WorkerRunner::new(false));
    let (_scheduler, _adapter, item_id, _attempt) =
        held_by_unconfirmed_result(&rig, &store, &runner).await;
    let sends = store.inbox_unconfirmed_worker_result_sends(TASK).unwrap();

    // A transcript that starts after the send cannot prove it was never shown.
    let page = transcript(json!([transcript_entry(1, "assistant", ANSWER + 5)]));
    assert_eq!(
        crate::awaited_work::unconfirmed_results::settle_from_transcript(
            &store,
            &sends,
            &page,
            ANSWER + 20,
            false,
        ),
        0
    );
    assert_eq!(
        store.inbox_get(&item_id).unwrap().unwrap().state,
        ItemState::Unconfirmed
    );
    assert_eq!(rig.delivered_at(), None);
    assert!(!claim_completing(&store, ANSWER + 20));
}

#[tokio::test]
async fn worker_catalog_reader_lets_the_transcript_land_a_result_but_never_return_it() {
    for landed in [false, true] {
        let rig = Rig::new();
        let store = rig.restart();
        let runner = Arc::new(WorkerRunner::new(false));
        let (_scheduler, _adapter, item_id, attempt) =
            held_by_unconfirmed_result(&rig, &store, &runner).await;
        let sends = store.inbox_unconfirmed_worker_result_sends(TASK).unwrap();
        let mut entries = vec![transcript_entry(1, "user", ANSWER - 500)];
        if landed {
            entries.push(carrying_tool_result(2, &attempt.send_id, ANSWER + 3));
        }
        entries.push(transcript_entry(3, "assistant", ANSWER + 5));
        let settle = |catalog_enabled| {
            crate::awaited_work::unconfirmed_results::settle_from_transcript(
                &store,
                &sends,
                &transcript(json!(entries)),
                ANSWER + 20,
                catalog_enabled,
            )
        };
        assert_eq!(settle(true), usize::from(landed));
        let state = || store.inbox_get(&item_id).unwrap().unwrap().state;
        if landed {
            assert_eq!(state(), ItemState::Landed);
        } else {
            assert_eq!(state(), ItemState::Unconfirmed);
            assert_eq!(settle(false), 1, "without a reader it is proof as before");
            assert_eq!(state(), ItemState::Pending);
        }
    }
}
