use super::*;
use cortexkit_role_agent_inbox::read::ItemState;
use cortexkit_role_llm_runner::ops::{RUN_TOOL_CALLS, SESSION_SEND_STATUS};
use prefrontal_core_store::{
    inbox::*,
    runner_head::{RunnerHeadBinding, RunnerHeadSubscriptionBinding},
};

use crate::work_tool_runtime::{
    ask_wake::{DeliveryReader, Probe, ProbeCall},
    execute_with_ask_wake_probe,
};

const ASK_ID: &str = "ask_work_tool_seen";
const CALL_KEY: &str = "the-work-prompt-call";
const RUN: &str = "active-head-run";
/// An offered option sent to the worker answers its question only with proof
/// that the head had read it.
const WORKER: &str = "bg_program_starting";
const PROMPT: &str = "Plan A";
/// An answer in the head's own words, which needs proof even when it names the
/// question.
const FREE_TEXT: &str = "Take the safer route, then report";

struct Wake {
    binding: RunnerHeadSubscriptionBinding,
    notice: String,
    now: i64,
}

impl Wake {
    fn new(f: &Fixture, harness: &str, runner: &str) -> Self {
        Self::with_question(f, harness, runner, "Which plan?")
    }

    fn with_question(f: &Fixture, harness: &str, runner: &str, question: &str) -> Self {
        Self::with_ask(f, harness, runner, ASK_ID, || {
            seed_work_tool_question(f, question, true)
        })
    }

    fn with_ask(
        f: &Fixture,
        harness: &str,
        runner: &str,
        ask_id: &str,
        record: impl FnOnce() -> String,
    ) -> Self {
        let agent_id = f
            .head
            .scope
            .as_ref()
            .unwrap()
            .attributes
            .agent_id
            .clone()
            .unwrap();
        f.state
            .store
            .register_inbox_test_head(&agent_id, harness, "ses_caller")
            .unwrap();
        let binding = RunnerHeadBinding {
            agent_id,
            runner_module: runner.into(),
            harness: harness.into(),
            native_session: "ses_caller".into(),
            project_root: f.head.route_origin_path.to_string_lossy().into(),
            model: json!({"provider":"test","model":"test"}),
            plan: json!({"items":[]}),
            plan_identity: "question-probe-plan".into(),
            host_started_at_ms: Some(1),
            adopted_at_ms: Some(1),
        };
        let store = &f.state.store;
        store.record_runner_head_plan(&binding, 1).unwrap();
        assert!(store
            .mark_runner_head_host_started(&binding.agent_id, &binding.plan_identity, 1)
            .unwrap());
        assert!(store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 1)
            .unwrap());
        record();
        let now = now_ms() as i64;
        let target = InboxTarget::Head(binding.agent_id.clone());
        let notice = store
            .inbox_pending_items(&target)
            .unwrap()
            .into_iter()
            .find(|i| i.family == "ask_wake" && i.source["key"] == ask_id)
            .expect("the parked question has a wake queued for its head")
            .item_id;
        Self {
            binding: (&binding).into(),
            notice,
            now,
        }
    }

    fn mark_sending(&self, f: &Fixture) -> InboxAttempt {
        self.mark_sending_as(f, false).0
    }

    fn mark_sending_as(&self, f: &Fixture, counted_only: bool) -> (InboxAttempt, String) {
        use prefrontal_core_module::inbox::render::{
            render_item, EmptyTemplateCatalog, RenderMode,
        };

        let store = &f.state.store;
        let target = InboxTarget::Head(self.binding.agent_id.clone());
        let epoch = store
            .inbox_target_residence(&target)
            .unwrap()
            .unwrap()
            .epoch;
        let ClaimReply::Claimed(claimed) = store
            .inbox_claim(&InboxClaim {
                target,
                candidate_ids: vec![self.notice.clone()],
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: epoch,
                observation: ActivityObservation {
                    boot_id: "busy-head".into(),
                    sequence: 1,
                    idle: false,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: self.now,
            })
            .unwrap()
        else {
            panic!("claim the question wake")
        };
        let attempt = claimed.attempt;
        let text = if counted_only {
            "Inbox: 1 notice (1 wake).".to_owned()
        } else {
            render_item(
                &claimed.items[0],
                None,
                RenderMode::Idle,
                &EmptyTemplateCatalog,
            )
            .unwrap()
        };
        let bytes = text.as_bytes().to_vec();
        assert_eq!(
            store
                .inbox_commit_bytes(&BytesCommit {
                    attempt_id: attempt.attempt_id.clone(),
                    members: vec![RenderedMember {
                        item_id: self.notice.clone(),
                        kept: true,
                        render_failed: false,
                        counted_only,
                    }],
                    bytes_hash: blake3::hash(&bytes).to_hex().to_string(),
                    bytes,
                    wire_request: json!({"send_id":attempt.send_id,"prompt":text}),
                    named_unconfirmed: vec![],
                    ride_only_ids: vec![],
                    now_ms: self.now + 1,
                })
                .unwrap(),
            BytesReply::Ready
        );
        assert!(store
            .inbox_mark_sending(&attempt.attempt_id, self.now + 2)
            .unwrap());
        (attempt, text)
    }

    fn land(&self, f: &Fixture, send: &InboxAttempt) {
        let report = f
            .state
            .store
            .inbox_receipt(&send.attempt_id, &ReceiptOutcome::Landed, self.now + 3)
            .unwrap();
        assert_eq!(report.changed_items, 1);
    }

    fn assert_landing(&self, f: &Fixture, send: &InboxAttempt, kind: &str) {
        let item = f.state.store.inbox_get(&self.notice).unwrap().unwrap();
        assert_eq!(item.state, ItemState::Landed);
        assert_eq!(item.landing_kind.as_deref(), Some(kind));
        assert_eq!(item.attempt_id.as_deref(), Some(send.attempt_id.as_str()));
    }

    fn use_different_framing_hash(&self, f: &Fixture, id: &str) {
        let ask = f.state.store.get(id).unwrap().unwrap();
        let item = f.state.store.inbox_get(&self.notice).unwrap().unwrap();
        let revision = item.source["revision"].as_i64().unwrap();
        let framing = prefrontal_core_store::ask_reminder_framing_key(&ask, revision);
        assert_eq!(item.source["framing_key"], framing);
        // Simulate a queued notice whose fingerprint was written differently.
        // The stored question, ask revision and frozen send address still match.
        let conn =
            rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap();
        assert_eq!(
            conn.execute(
                "UPDATE inbox_item SET source_json=json_set(source_json,'$.framing_key',?1)
                 WHERE item_id=?2",
                rusqlite::params!["0".repeat(64), self.notice],
            )
            .unwrap(),
            1
        );
    }

    async fn prompt_after_receipt(&self, f: &Fixture, prompt: &str) -> ProgramReply {
        crate::work_tool_runtime::execute(
            &f.state,
            &f.head,
            &json!({"action":"prompt","id":ASK_ID,"prompt":prompt}),
            CALL_KEY,
            self.now + 4,
        )
        .await
        .unwrap()
    }

    async fn prompt(&self, f: &Fixture, reader: &Script) -> ProgramReply {
        self.prompt_while(f, reader, &|| true).await
    }

    async fn prompt_while(
        &self,
        f: &Fixture,
        reader: &Script,
        still_waiting: &(dyn Fn() -> bool + Sync),
    ) -> ProgramReply {
        self.prompt_for_call(f, reader, still_waiting, ProbeCall::Direct(CALL_KEY))
            .await
    }

    async fn prompt_for_call(
        &self,
        f: &Fixture,
        reader: &Script,
        still_waiting: &(dyn Fn() -> bool + Sync),
        call: ProbeCall<'_>,
    ) -> ProgramReply {
        self.prompt_to(f, reader, still_waiting, call, WORKER, PROMPT)
            .await
    }

    async fn prompt_to(
        &self,
        f: &Fixture,
        reader: &Script,
        still_waiting: &(dyn Fn() -> bool + Sync),
        call: ProbeCall<'_>,
        target: &str,
        prompt: &str,
    ) -> ProgramReply {
        let mut route = f.head.clone();
        route.harness.clone_from(&self.binding.harness);
        execute_with_ask_wake_probe(
            &f.state,
            &route,
            &json!({"action":"prompt","id":target,"prompt":prompt}),
            CALL_KEY,
            self.now + 3,
            Some(Probe {
                binding: &self.binding,
                reader,
                call,
                deadline: tokio::time::Instant::now()
                    + crate::work_tool_runtime::ask_wake::PROBE_TIMEOUT,
                still_waiting,
            }),
            None,
        )
        .await
        .unwrap()
    }
}

#[derive(Default)]
struct Script {
    reads: Mutex<std::collections::VecDeque<(&'static str, Value, Value)>>,
    pending_send_id: Option<String>,
    pending_reads: std::sync::atomic::AtomicUsize,
    barrier: Option<(tokio::sync::Notify, tokio::sync::Notify)>,
}

impl Script {
    fn with_status(send: &InboxAttempt, status: Value) -> Self {
        Self {
            reads: Mutex::new(
                [(SESSION_SEND_STATUS, json!({"send_id":send.send_id}), status)].into(),
            ),
            ..Self::default()
        }
    }

    fn with_receipt(send: &InboxAttempt) -> Self {
        Self::with_status(
            send,
            json!({"state":"active","run_id":RUN,"delivered":{"as":"step","ref":RUN}}),
        )
    }

    fn calls(&self, request: Value, response: Value) {
        self.reads
            .lock()
            .unwrap()
            .push_back((RUN_TOOL_CALLS, request, response));
    }

    fn completed(&self) {
        assert!(
            self.reads.lock().unwrap().is_empty(),
            "not all delivery evidence was read"
        );
    }
}

#[async_trait::async_trait]
impl DeliveryReader for Script {
    async fn read(
        &self,
        _: &RunnerHeadSubscriptionBinding,
        method: &str,
        request: Value,
    ) -> Result<Option<Value>, ErrorBody> {
        let response = self.reads.lock().unwrap().pop_front();
        let Some((expected, params, response)) = response else {
            assert_eq!(method, SESSION_SEND_STATUS);
            assert_eq!(
                request["send_id"].as_str(),
                self.pending_send_id.as_deref(),
                "unexpected runner read: {method} {request}"
            );
            self.pending_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(Some(json!({"state":"pending","submission_id":"waiting"})));
        };
        assert_eq!(method, expected);
        assert_eq!(request, params);
        if let Some((read_started, release)) = &self.barrier {
            read_started.notify_one();
            release.notified().await;
        }
        Ok(Some(response))
    }
}

fn call_row(outcome: &str) -> Value {
    json!({"tool_call_id":"provider-call-id","call_key":CALL_KEY,"name":"work",
        "args":{"action":"prompt","prompt":PROMPT},"outcome":outcome,"ordinal":2})
}

fn assert_refused(f: &Fixture, reply: ProgramReply) {
    assert!(
        reply
            .text
            .contains("you haven't seen this question yet, so nothing was recorded"),
        "{}",
        reply.text
    );
    assert!(work_tool_ask_wire(f)["answeredAt"].is_null());
    let task = f
        .state
        .store
        .get_task("bg_program_starting")
        .unwrap()
        .unwrap();
    assert!(task
        .progress_json
        .is_none_or(|progress| !progress.contains("startupSteers")));
}

#[tokio::test]
async fn work_prompt_answers_full_ask_wake_landed_in_runner_session() {
    let f = Fixture::with_harness("opencode2", |_| {}).await;
    let wake = Wake::new(&f, "opencode2", "thalamus-harness");
    // The runner delivers to its native session even when the head's registry
    // address still names its previous session.
    f.state
        .store
        .register_inbox_test_head(&wake.binding.agent_id, "opencode2", "ses_previous")
        .unwrap();
    let (send, text) = wake.mark_sending_as(&f, false);
    assert_eq!(send.delivery_mode, "queue");
    assert_eq!(send.address["session"], "ses_caller");
    assert!(
        text.contains("Which plan?\nOptions: \"Plan A\", \"Plan B\""),
        "{text}"
    );
    assert!(text.contains("Reply with work(action=\"prompt\""), "{text}");
    wake.use_different_framing_hash(&f, ASK_ID);
    wake.land(&f, &send);
    wake.assert_landing(&f, &send, "body");

    let reply = wake.prompt_after_receipt(&f, PROMPT).await;
    assert!(
        reply.text.starts_with("Answered parked ask"),
        "{}",
        reply.text
    );
    let ask = work_tool_ask_wire(&f);
    assert_eq!(ask["answer"], PROMPT);
    assert_eq!(ask["ownerSeenAtMs"], wake.now + 3, "{ask}");
    let task = f
        .state
        .store
        .get_task("bg_program_starting")
        .unwrap()
        .unwrap();
    let progress: Value =
        serde_json::from_str(task.progress_json.as_deref().unwrap_or("{}")).unwrap();
    assert!(progress["startupSteers"].is_null(), "{progress}");
}

#[tokio::test]
async fn work_prompt_refuses_answer_after_count_only_ask_wake_lands() {
    let f = Fixture::with_harness("opencode2", |_| {}).await;
    let wake = Wake::new(&f, "opencode2", "thalamus-harness");
    let (send, text) = wake.mark_sending_as(&f, true);
    assert_eq!(send.delivery_mode, "queue");
    assert!(!text.contains("Which plan?"), "{text}");
    wake.land(&f, &send);
    wake.assert_landing(&f, &send, "summary");
    assert_refused(&f, wake.prompt_after_receipt(&f, FREE_TEXT).await);
    assert!(work_tool_ask_wire(&f)["ownerSeenAtMs"].is_null());
}

#[tokio::test]
async fn work_prompt_refuses_answer_after_elided_ask_wake_body_lands() {
    for receipt_recorded in [true, false] {
        let f = Fixture::with_harness("opencode2", |_| {}).await;
        let question = format!("Which plan? {} The final detail.", "detail ".repeat(20_000));
        let wake = Wake::with_question(&f, "opencode2", "thalamus-harness", &question);
        let (send, text) = wake.mark_sending_as(&f, false);
        assert!(text.contains("Which plan?"));
        assert!(!text.contains("The final detail."));
        let reply = if receipt_recorded {
            wake.land(&f, &send);
            wake.assert_landing(&f, &send, "body");
            assert!(work_tool_ask_wire(&f)["ownerSeenAtMs"].is_null());
            wake.prompt_after_receipt(&f, FREE_TEXT).await
        } else {
            let script = Script::with_status(
                &send,
                json!({"state":"active","delivered":{"as":"step","ref":"host-message"}}),
            );
            wake.prompt(&f, &script).await
        };
        assert_refused(&f, reply);
    }
}

#[tokio::test]
async fn work_prompt_answers_mid_turn_ask_wake_before_store_receipt() {
    for receipt_recorded in [false, true] {
        let f = Fixture::with_harness("broca", |_| {}).await;
        let wake = Wake::new(&f, "broca", "broca");
        let send = wake.mark_sending(&f);
        if receipt_recorded {
            f.state
                .store
                .inbox_receipt(&send.attempt_id, &ReceiptOutcome::Landed, wake.now + 4)
                .unwrap();
        }
        let before = work_tool_ask_wire(&f);
        // The receipt is absent or recorded after the prompt arrives. In both
        // cases the runner must confirm it delivered the wake before the prompt.
        assert_eq!(
            before["ownerSeenAtMs"].as_i64(),
            receipt_recorded.then_some(wake.now + 4)
        );
        assert_eq!(
            before["noticeDeliveredAtMs"].as_i64(),
            receipt_recorded.then_some(wake.now + 4)
        );

        let script = Script::with_receipt(&send);
        if !receipt_recorded {
            script.reads.lock().unwrap().push_front((
                SESSION_SEND_STATUS,
                json!({"send_id":send.send_id}),
                json!({"state":"pending","submission_id":"waiting"}),
            ));
        }
        script.calls(
            json!({"run_id":RUN}),
            json!({"run_id":RUN,"calls":[],"next":"page-2"}),
        );
        script.calls(
            json!({"run_id":RUN,"after":"page-2"}),
            json!({"run_id":RUN,"calls":[call_row("indeterminate")]}),
        );
        let reply = wake.prompt(&f, &script).await;
        assert!(
            reply.text.starts_with("Answered parked ask"),
            "{}",
            reply.text
        );
        assert_eq!(work_tool_ask_wire(&f)["answer"], PROMPT);
        script.completed();
    }
}

/// The runner's receipt can come long after the head read the notice. Free text
/// that names the question's id is an answer then, without asking the runner. A
/// notice that hasn't left, or that only said how many questions wait, showed no id.
#[tokio::test]
async fn work_prompt_takes_an_answer_that_names_the_question_before_its_receipt() {
    for (sent, answered) in [(None, false), (Some(true), false), (Some(false), true)] {
        let f = Fixture::new().await;
        let wake = Wake::new(&f, "broca", "broca");
        if let Some(counted_only) = sent {
            wake.mark_sending_as(&f, counted_only);
        }
        let reply = wake
            .prompt_to(
                &f,
                &Script::default(),
                &|| true,
                ProbeCall::Direct(CALL_KEY),
                ASK_ID,
                FREE_TEXT,
            )
            .await;
        if answered {
            assert!(
                reply.text.starts_with("Answered parked ask"),
                "{}",
                reply.text
            );
            assert_eq!(work_tool_ask_wire(&f)["answer"], FREE_TEXT);
        } else {
            assert_refused(&f, reply);
        }
    }
}

#[tokio::test]
async fn work_prompt_refuses_answer_while_ask_wake_is_queued() {
    let f = Fixture::with_harness("broca", |_| {}).await;
    let wake = Wake::new(&f, "broca", "broca");
    assert_refused(&f, wake.prompt(&f, &Script::default()).await);
}

#[tokio::test]
async fn work_prompt_refuses_answer_while_ask_wake_is_pending_at_runner() {
    let f = Fixture::with_harness("broca", |_| {}).await;
    let wake = Wake::new(&f, "broca", "broca");
    let send = wake.mark_sending(&f);
    let script = Script {
        pending_send_id: Some(send.send_id),
        ..Script::default()
    };
    assert_refused(&f, wake.prompt(&f, &script).await);
    assert!(
        script
            .pending_reads
            .load(std::sync::atomic::Ordering::Relaxed)
            > 1
    );
    script.completed();
}

#[tokio::test]
async fn work_prompt_refuses_answer_when_broca_closed_call_before_wake_step() {
    // A recorded outcome makes a later step possible even while core is still
    // serving the call. Indeterminate alone cannot distinguish open from sealed.
    for (cause, outcome, result_ordinal) in [
        ("keepalive timeout", "failed", Some(3)),
        ("call yield", "succeeded", Some(3)),
        ("scope end", "indeterminate", Some(3)),
    ] {
        let f = Fixture::with_harness("broca", |_| {}).await;
        let wake = Wake::new(&f, "broca", "broca");
        let send = wake.mark_sending(&f);
        let script = Script::with_receipt(&send);
        let mut row = call_row(outcome);
        row["result_ordinal"] = json!(result_ordinal);
        row["result_bytes"] = json!(33);
        row["args"]["cause"] = json!(cause);
        script.calls(json!({"run_id":RUN}), json!({"run_id":RUN,"calls":[row]}));
        assert_refused(&f, wake.prompt(&f, &script).await);
        script.completed();
    }
}

#[tokio::test]
async fn work_prompt_checks_the_broca_wake_turn_for_the_open_call() {
    for outcome in ["indeterminate", "succeeded"] {
        let f = Fixture::with_harness("broca", |_| {}).await;
        let wake = Wake::new(&f, "broca", "broca");
        let send = wake.mark_sending(&f);
        let script = Script::with_status(
            &send,
            json!({"state":"active","run_id":RUN,"delivered":{"as":"turn","ref":RUN}}),
        );
        script.calls(
            json!({"run_id":RUN}),
            json!({"run_id":RUN,"calls":[call_row(outcome)]}),
        );
        let reply = wake.prompt(&f, &script).await;
        if outcome == "indeterminate" {
            assert!(
                reply.text.starts_with("Answered parked ask"),
                "{}",
                reply.text
            );
            assert_eq!(work_tool_ask_wire(&f)["answer"], PROMPT);
        } else {
            assert_refused(&f, reply);
        }
        script.completed();
    }
}

#[tokio::test]
async fn work_prompt_refuses_answer_when_unordered_runner_reports_step() {
    let f = Fixture::with_harness("opencode2", |_| {}).await;
    let wake = Wake::new(&f, "opencode2", "agent-runner");
    let send = wake.mark_sending(&f);
    assert_eq!(
        f.state
            .store
            .inbox_runner_head_ask_sends(&wake.binding, ASK_ID, 1, wake.now + 3)
            .unwrap(),
        vec![send.send_id.clone()]
    );
    let script = Script::with_receipt(&send);
    assert_refused(&f, wake.prompt(&f, &script).await);
    assert_eq!(
        script.reads.lock().unwrap().len(),
        1,
        "never probe an unordered runner"
    );
}

#[tokio::test]
async fn work_prompt_refuses_answer_on_mismatched_carried_or_unknown_ask_wake_receipt() {
    for delivered in [
        json!({"as":"turn","ref":"some-other-run"}),
        json!({"as":"step","ref":RUN,"call_key":"a-tool-result-carrier"}),
        json!({"as":"unknown"}),
    ] {
        let f = Fixture::with_harness("broca", |_| {}).await;
        let wake = Wake::new(&f, "broca", "broca");
        let send = wake.mark_sending(&f);
        let script = Script::with_status(
            &send,
            json!({"state":"active","run_id":RUN,"delivered":delivered}),
        );
        assert_refused(&f, wake.prompt(&f, &script).await);
        script.completed();
    }
}

#[tokio::test]
async fn work_prompt_answers_native_agent_runner_steer_after_receipt_lag() {
    let f = Fixture::with_harness("opencode2", |_| {}).await;
    let wake = Wake::new(&f, "opencode2", "thalamus-harness");
    let send = wake.mark_sending(&f);
    let script = Script::with_status(
        &send,
        json!({"state":"active","delivered":{"as":"step","ref":"host-message"}}),
    );
    script.reads.lock().unwrap().push_front((
        SESSION_SEND_STATUS,
        json!({"send_id":send.send_id}),
        json!({"state":"active","run_id":RUN}),
    ));
    script.reads.lock().unwrap().push_front((
        SESSION_SEND_STATUS,
        json!({"send_id":send.send_id}),
        json!({"state":"pending","delivered":{"as":"pending"}}),
    ));
    let reply = wake.prompt(&f, &script).await;
    assert!(
        reply.text.starts_with("Answered parked ask"),
        "{}",
        reply.text
    );
    assert_eq!(work_tool_ask_wire(&f)["answer"], PROMPT);
    script.completed();
}

#[tokio::test]
async fn work_prompt_answers_opencode2_wake_that_started_its_turn_before_inbox_settlement() {
    for (receipt_recorded, state) in [
        (false, "active"),
        (true, "active"),
        (false, "finished"),
        (true, "finished"),
    ] {
        let f = Fixture::with_harness("opencode2", |_| {}).await;
        let wake = Wake::new(&f, "opencode2", "thalamus-harness");
        let (send, text) = wake.mark_sending_as(&f, false);
        assert!(text.contains("Which plan?\nOptions: \"Plan A\", \"Plan B\""));
        f.state
            .store
            .inbox_mark_send_returned(&send.attempt_id, wake.now + 2)
            .unwrap();
        if receipt_recorded {
            // The scheduler may catch up after the tool call was received.
            f.state
                .store
                .inbox_receipt(&send.attempt_id, &ReceiptOutcome::Landed, wake.now + 4)
                .unwrap();
        }
        let script = Script::with_status(
            &send,
            json!({"state":state,"run_id":RUN,"delivered":{"as":"turn","ref":RUN}}),
        );

        let reply = wake.prompt(&f, &script).await;
        assert!(
            reply.text.starts_with("Answered parked ask"),
            "{}",
            reply.text
        );
        assert_eq!(work_tool_ask_wire(&f)["answer"], PROMPT);
        let task = f
            .state
            .store
            .get_task("bg_program_starting")
            .unwrap()
            .unwrap();
        let progress: Value =
            serde_json::from_str(task.progress_json.as_deref().unwrap_or("{}")).unwrap();
        assert!(progress["startupSteers"].is_null(), "{progress}");
        script.completed();
    }
}

const OWNER_CAMPAIGN: &str = "ct_program_owner_loop";
const OWNER_ASK: &str = "owner-loop-ct_program_owner_loop-r1";
const OWNER_QUESTION: &str = "Which direction should the spec take after round 1?";
const OUTER_CALL: &str = "outer-codemode-call";

fn seed_program_owner_loop(f: &Fixture) -> String {
    use prefrontal_core_store::work_graph_fixtures::spec_test::{
        SeedSpecCampaign, SpecCampaignFixture,
    };

    let store = &f.state.store;
    let root = f.head.route_origin_path.to_string_lossy().into_owned();
    store
        .seed_spec_campaign(
            &SpecCampaignFixture {
                campaign_id: OWNER_CAMPAIGN.into(),
                caller_kind: "primary".into(),
                caller_session: Some(f.head.session.clone()),
                caller_directory: root.clone(),
                prompt_json: json!({"prompt":"Draft the campaign"}).to_string(),
                resolved_scope_json: "{}".into(),
                roster_json: "[]".into(),
                selection_mode: "roster".into(),
                effective_config_json: None,
                available_models_json: "[]".into(),
                exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(),
                caller_provider_id: "provider".into(),
                panel_context: None,
                caller_harness: Some(f.head.harness.clone()),
                caller_identity: Some(
                    prefrontal_core_store::ProjectIdentitySnapshot::new(
                        root,
                        "pj-caller",
                        false,
                        None,
                    )
                    .unwrap(),
                ),
            },
            1,
        )
        .unwrap();
    store.record_spec_convergence_ask(&serde_json::from_value(json!({
        "requestID": OWNER_ASK, "recipientKind": "parent_session", "askerSessionID": OWNER_CAMPAIGN,
                "taskID": OWNER_CAMPAIGN, "parentSessionID": f.head.session, "ownerInstanceID": "broca",
                "question": OWNER_QUESTION, "askedAt": 1,
                "options": [{"label":"continue 1 more rounds"}, {"label":"fold and mint as-is"}, {"label":"park for chair rulings"}],
                "defaultDecision": "park for chair rulings", "blocking": true, "urgency": "high",
    })).unwrap(), 1).unwrap();
    OWNER_CAMPAIGN.into()
}

#[tokio::test]
async fn program_work_prompt_answers_owner_loop_after_ordered_queue_receipt() {
    if !in_program_runner_wire_child(
        "program_work_prompt_answers_owner_loop_after_ordered_queue_receipt",
    ) {
        return;
    }
    assert_program_owner_loop_prompt(OwnerWake::Ordered).await;
}

#[tokio::test]
async fn program_work_prompt_answers_owner_loop_after_settled_body() {
    assert_program_owner_loop_prompt(OwnerWake::Settled).await;
}

#[tokio::test]
async fn program_work_prompt_refuses_owner_loop_without_ordered_body() {
    if !in_program_runner_wire_child("program_work_prompt_refuses_owner_loop_without_ordered_body")
    {
        return;
    }
    for delivery in [
        OwnerWake::Pending,
        OwnerWake::CountOnly,
        OwnerWake::ClosedCall,
    ] {
        assert_program_owner_loop_prompt(delivery).await;
    }
}

fn in_program_runner_wire_child(name: &str) -> bool {
    crate::runner_head_tool_runtime::in_runner_wire_child(&format!(
        "codemode_head_runtime::tests::ask_wake::{name}"
    ))
}

#[derive(Clone, Copy, Debug)]
enum OwnerWake {
    Ordered,
    Settled,
    Pending,
    CountOnly,
    ClosedCall,
}

async fn assert_program_owner_loop_prompt(delivery: OwnerWake) {
    let f = Fixture::with_program_key("opencode2", |_| {}, Some(OUTER_CALL)).await;
    let mut wake = Wake::with_ask(&f, "opencode2", "thalamus-harness", OWNER_ASK, || {
        seed_program_owner_loop(&f)
    });
    wake.now -= 10;
    let counted_only = matches!(delivery, OwnerWake::CountOnly);
    let (send, text) = wake.mark_sending_as(&f, counted_only);
    assert_eq!(send.delivery_mode, "queue");
    assert_eq!(
        text.contains(OWNER_ASK) && text.contains(OWNER_QUESTION),
        !counted_only,
        "{text}"
    );
    f.state
        .store
        .inbox_mark_send_returned(&send.attempt_id, wake.now + 3)
        .unwrap();
    let matching = f
        .state
        .store
        .inbox_runner_head_ask_sends(&wake.binding, OWNER_ASK, 1, now_ms() as i64)
        .unwrap();
    assert_eq!(
        matching,
        (!counted_only)
            .then(|| send.send_id.clone())
            .into_iter()
            .collect::<Vec<_>>()
    );
    if matches!(delivery, OwnerWake::Settled) {
        wake.use_different_framing_hash(&f, OWNER_ASK);
    }
    if matches!(delivery, OwnerWake::Settled | OwnerWake::CountOnly) {
        wake.land(&f, &send);
        wake.assert_landing(&f, &send, if counted_only { "summary" } else { "body" });
    }

    let store = f.state.store.clone();
    let _scope =
        crate::runner_head_tool_runtime::hold_runner_wire_scope(f.head.scope.as_ref().unwrap());
    let _runner = crate::runner_head_tool_runtime::RunnerDaemon::start_with_runner_calls(
        &f.handler.inner.connection_file_path, "thalamus-harness", "opencode2",
        Arc::new(move |_, request| match request["method"].as_str().unwrap() {
            "role.describe" => json!({"capabilities":["send_status", "run_tool_calls"]}),
            SESSION_SEND_STATUS => {
                assert_eq!(request["params"]["send_id"], send.send_id);
                if matches!(delivery, OwnerWake::Pending) {
                    return json!({"state":"pending","delivered":{"as":"pending"}});
                }
                assert!(matches!(delivery, OwnerWake::Ordered | OwnerWake::ClosedCall), "{delivery:?} must not need a runner read");
                // The runner already started the wake's turn. The inbox catches up
                // while the prompt handler is waiting for the runner's status.
                store.inbox_receipt(&send.attempt_id, &ReceiptOutcome::Landed, now_ms() as i64).unwrap();
                json!({"state":"active","run_id":RUN,"delivered":{"as":"turn","ref":RUN}})
            }
            RUN_TOOL_CALLS => {
                assert_eq!(request["params"]["run_id"], RUN);
                json!({"run_id":RUN,"calls":[{
                    "tool_call_id":"provider-outer-call", "call_key":OUTER_CALL, "name":"codemode",
                    "args":{}, "ordinal":1,
                    "outcome": if matches!(delivery, OwnerWake::ClosedCall) { "succeeded" } else { "indeterminate" }
                }]})
            }
            method => panic!("unexpected runner request {method}"),
        }),
    ).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module).await;
    let prompt = if matches!(delivery, OwnerWake::Settled | OwnerWake::CountOnly) {
        "Set this aside until the chair reviews the findings."
    } else {
        "park for chair rulings"
    };
    let reply = call(
        &mut module,
        route,
        "work",
        json!({"action":"prompt", "id":OWNER_CAMPAIGN, "prompt":prompt}),
    )
    .await;
    module.shutdown().await;

    let text = result_text(&reply);
    let ask = f.state.store.get(OWNER_ASK).unwrap().unwrap();
    if matches!(delivery, OwnerWake::Ordered | OwnerWake::Settled) {
        assert!(
            text.starts_with(&format!("Answered parked ask {OWNER_ASK}:")),
            "{text}"
        );
        assert_eq!(ask.answer.as_deref(), Some(prompt));
    } else {
        assert!(
            text.contains("you haven't seen this question yet"),
            "{delivery:?}: {text}"
        );
        assert!(ask.answer.is_none(), "{delivery:?}");
    }
    let wire = f.state.store.ask_wire_projection(&ask).unwrap();
    assert_eq!(
        wire["noticeDeliveredAtMs"].is_i64(),
        matches!(
            delivery,
            OwnerWake::Ordered | OwnerWake::Settled | OwnerWake::ClosedCall
        ),
        "{delivery:?}: {wire}"
    );
    match delivery {
        OwnerWake::Settled => assert_eq!(wire["ownerSeenAtMs"], wake.now + 3, "{wire}"),
        OwnerWake::Pending | OwnerWake::CountOnly => {
            assert!(wire["ownerSeenAtMs"].is_null(), "{wire}")
        }
        OwnerWake::Ordered | OwnerWake::ClosedCall => {
            assert_eq!(wire["ownerSeenAtMs"], wire["noticeDeliveredAtMs"], "{wire}")
        }
    }
}

#[tokio::test]
async fn work_prompt_refuses_answer_without_an_ordered_opencode2_turn_receipt() {
    for status in [
        json!({"state":"pending","delivered":{"as":"pending"}}),
        json!({"state":"active","run_id":RUN,"delivered":{"as":"turn","ref":"another-run"}}),
        json!({"state":"finished","run_id":RUN,"delivered":{"as":"turn","ref":"another-run"}}),
    ] {
        let f = Fixture::with_harness("opencode2", |_| {}).await;
        let wake = Wake::new(&f, "opencode2", "thalamus-harness");
        let send = wake.mark_sending(&f);
        f.state
            .store
            .inbox_mark_send_returned(&send.attempt_id, wake.now + 2)
            .unwrap();
        let mut script = Script::with_status(&send, status.clone());
        if status["state"] == "pending" {
            script.pending_send_id = Some(send.send_id);
        }
        assert_refused(&f, wake.prompt(&f, &script).await);
        script.completed();
    }
}

#[tokio::test]
async fn work_prompt_refuses_answer_on_agent_runner_result_ride() {
    let f = Fixture::with_harness("opencode2", |_| {}).await;
    let wake = Wake::new(&f, "opencode2", "thalamus-harness");
    let send = wake.mark_sending(&f);
    let script = Script::with_status(
        &send,
        json!({"state":"active","delivered":{"as":"step","ref":"host-message","call_key":CALL_KEY}}),
    );
    assert_refused(&f, wake.prompt(&f, &script).await);
    script.completed();
}

#[tokio::test]
async fn work_prompt_refuses_answer_if_control_reaches_core_during_agent_runner_probe() {
    use std::sync::atomic::{AtomicBool, Ordering};
    for (control, status) in [
        (
            "tool.yield",
            json!({"state":"active","delivered":{"as":"step","ref":"host-message"}}),
        ),
        (
            "tool.withdraw",
            json!({"state":"active","delivered":{"as":"step","ref":"host-message"}}),
        ),
        (
            "cancel",
            json!({"state":"active","delivered":{"as":"step","ref":"host-message"}}),
        ),
        (
            "cancel",
            json!({"state":"active","run_id":RUN,"delivered":{"as":"turn","ref":RUN}}),
        ),
    ] {
        let f = Fixture::with_harness("opencode2", |_| {}).await;
        let wake = Wake::new(&f, "opencode2", "thalamus-harness");
        let send = wake.mark_sending(&f);
        let mut agent_runner = f.head.clone();
        agent_runner.carrier = Some(Principal::Reserved {
            module_id: "thalamus-harness".into(),
        });
        let open = f
            .state
            .tool_control
            .begin(
                &agent_runner,
                &ToolCallEnvelope {
                    name: "work".into(),
                    arguments: json!({"action":"prompt"}),
                    call_key: Some(CALL_KEY.into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let proof = open.prompt_proof.as_ref().unwrap();
        let cancelled = AtomicBool::new(false);
        let still_waiting = || !cancelled.load(Ordering::Acquire) && proof.load(Ordering::Acquire);
        let script = Script {
            barrier: Some(Default::default()),
            ..Script::with_status(&send, status)
        };
        let (started, release) = script.barrier.as_ref().unwrap();
        let (reply, ()) = tokio::join!(wake.prompt_while(&f, &script, &still_waiting), async {
            tokio::time::timeout(std::time::Duration::from_secs(1), started.notified())
                .await
                .expect("probe read started");
            let call = ToolCallEnvelope {
                name: control.into(),
                arguments: if control == "tool.yield" {
                    json!({"call_key":CALL_KEY,"reason":"person_message"})
                } else {
                    json!({"call_key":CALL_KEY})
                },
                ..Default::default()
            };
            match control {
                "tool.yield" => {
                    crate::session_tool_control::serve(&f.state, &agent_runner, &call).await;
                }
                "tool.withdraw" => {
                    crate::held_worker_asks::serve(&f.state, &agent_runner, &call);
                }
                _ => cancelled.store(true, Ordering::Release),
            }
            assert!(!still_waiting(), "{control} must invalidate the proof");
            release.notify_one();
        });
        assert_refused(&f, reply);
        script.completed();
    }
}

/// The `send-receipts.json` cases of one group (llm-runner 0.10.40 samples).
/// Read here because this module builds into the binary, where the library's
/// `runtime_tests` loaders aren't compiled.
fn send_cases(group: &str) -> Vec<Value> {
    let file: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/llm-runner-reader-checks/0.10.40/send-receipts.json"
    )))
    .unwrap();
    file[group].as_array().unwrap().clone()
}

/// Each THALAMUS turn-receipt file with its replies by step name.
fn thalamus_turn_receipts() -> Vec<(&'static str, Vec<(String, Value)>)> {
    [
        ("first-send.json", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../test-vectors/thalamus-reader-checks/turn-receipt-v1/first-send.json"))),
        ("idle-delivery-list-idle-start.json", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../test-vectors/thalamus-reader-checks/turn-receipt-v1/idle-delivery-list-idle-start.json"))),
        ("legacy-queue-on-idle.json", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../test-vectors/thalamus-reader-checks/turn-receipt-v1/legacy-queue-on-idle.json"))),
    ]
    .into_iter()
    .map(|(name, text)| {
        let file: Value = serde_json::from_str(text).unwrap();
        let steps = file["steps"]
            .as_array()
            .unwrap()
            .iter()
            .map(|step| (step["step"].as_str().unwrap().to_owned(), step["reply"].clone()))
            .collect();
        (name, steps)
    })
    .collect()
}

#[tokio::test]
async fn broca_immediate_turn_ask_wake_checks_the_call_in_the_started_run() {
    for sample in prefrontal_base::broca_immediate_turn_samples::samples()
        .filter(|sample| sample.method == SESSION_SEND_STATUS)
    {
        for call in [
            ProbeCall::Direct(CALL_KEY),
            ProbeCall::ProgramOuter(OUTER_CALL),
        ] {
            let key = match call {
                ProbeCall::Direct(key) | ProbeCall::ProgramOuter(key) => key,
            };
            let f = Fixture::with_harness("broca", |_| {}).await;
            let wake = Wake::new(&f, "broca", "broca");
            let send = wake.mark_sending(&f);
            let script = Script::with_status(&send, sample.body());
            let mut row = call_row("indeterminate");
            row["call_key"] = json!(key);
            let run = sample.run_id;
            script.calls(json!({"run_id":run}), json!({"run_id":run,"calls":[row]}));
            let reply = wake.prompt_for_call(&f, &script, &|| true, call).await;
            assert!(
                reply.text.starts_with("Answered parked ask"),
                "{} ({key}): {}",
                sample.file,
                reply.text
            );
            assert_eq!(
                work_tool_ask_wire(&f)["answer"],
                PROMPT,
                "{} ({key})",
                sample.file
            );
            script.completed();
        }
        println!(
            "{}: PASS (direct and program-outer wake receipt matching)",
            sample.file
        );
    }
}

/// The llm-runner 0.10.40 receipt samples: each `session.send_status` answer
/// read by the probe while the answering call is still open. Broca proves
/// order by finding that call open in the run that carried the wake, which is
/// the turn receipt's `ref` or, for a step receipt, `run_id` (a step's `ref`
/// names a stored message row). Agent Runner proves order by construction.
#[tokio::test(start_paused = true)]
async fn work_prompt_reads_llm_runner_0_10_40_receipt_samples() {
    let mut samples = Vec::new();
    for (group, broca_seen, provider_seen) in [
        ("immediate_starts", true, true),
        ("steer_before_step", false, false),
        ("steer_after_step", true, true),
    ] {
        for case in send_cases(group) {
            let status = case["send_status"].clone();
            // Without `run_id` there is no run for Broca's open-call check.
            let broca_seen = broca_seen && status["run_id"].is_string();
            samples.push((case, status, broca_seen, provider_seen));
        }
    }
    for (case, status, broca_seen, provider_seen) in samples {
        for (harness, runner, seen) in [
            ("broca", "broca", broca_seen),
            ("opencode2", "thalamus-harness", provider_seen),
        ] {
            let name = format!("{harness}: {}", case["name"].as_str().unwrap());
            let f = Fixture::with_harness(harness, |_| {}).await;
            let wake = Wake::new(&f, harness, runner);
            let send = wake.mark_sending(&f);
            let mut script = Script::with_status(&send, status.clone());
            if status["delivered"]["as"].is_null() || status["delivered"]["as"] == "pending" {
                // The runner keeps answering pending until the probe gives up.
                script.pending_send_id = Some(send.send_id.clone());
            }
            let carrier = match status["delivered"]["as"].as_str() {
                Some("turn") => status["delivered"]["ref"].as_str(),
                Some("step") => status["run_id"].as_str(),
                _ => None,
            };
            if let Some(run) = carrier.filter(|_| seen && runner == "broca") {
                script.calls(
                    json!({"run_id":run}),
                    json!({"run_id":run,"calls":[call_row("indeterminate")]}),
                );
            }
            let reply = wake.prompt(&f, &script).await;
            if seen {
                assert!(
                    reply.text.starts_with("Answered parked ask"),
                    "{name}: {}",
                    reply.text
                );
                assert_eq!(work_tool_ask_wire(&f)["answer"], PROMPT, "{name}");
            } else {
                assert_refused(&f, reply);
            }
            script.completed();
        }
    }
}

/// THALAMUS turn-receipt samples (Third-Party Harnesses): the probe reads each
/// `session.send_status` answer. The pending first reply is not proof yet; the
/// turn receipt counts while run R is active and after it ended. Agent Runner
/// can't start R while an earlier call is open, so a direct call needs no
/// open-call read.
#[tokio::test(start_paused = true)]
async fn work_prompt_reads_thalamus_turn_receipt_v1_samples() {
    for (file, steps) in thalamus_turn_receipts() {
        for (step, status) in steps {
            let name = format!("{file} / {step}");
            let seen = step != "send";
            let f = Fixture::with_harness("opencode2", |_| {}).await;
            let wake = Wake::new(&f, "opencode2", "thalamus-harness");
            let send = wake.mark_sending(&f);
            let mut script = Script::with_status(&send, status.clone());
            if !seen {
                // The runner keeps answering pending until the probe gives up.
                script.pending_send_id = Some(send.send_id.clone());
            }
            let reply = wake.prompt(&f, &script).await;
            if seen {
                assert!(
                    reply.text.starts_with("Answered parked ask"),
                    "{name}: {}",
                    reply.text
                );
                assert_eq!(work_tool_ask_wire(&f)["answer"], PROMPT, "{name}");
            } else {
                assert_refused(&f, reply);
            }
            script.completed();
        }
    }
}
