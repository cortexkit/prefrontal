use crate::llm_runner_consumer::{
    RawCallTransport, OP_RUN_CANCEL, OP_RUN_STATUS, OP_SESSION_READ, OP_SESSION_RETRACT,
    OP_SESSION_SEND,
};
use crate::runtime_tests::runner::llm_runner_consumer::{
    one_shot_runtime_with_transport, oneshot_params, BROCA_ROLE_DESCRIBE_0_3_214,
};
use serde_json::{json, Value};
use std::sync::Arc;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const RUN_ID: &str = "run-oneshot-terminal";
const REPLY: &str = r#"{"verdict":"ok"}"#;

#[derive(Clone, Copy)]
enum Scenario {
    Reply,
    PendingWithoutId,
    LaggingTerminalPage,
    Empty,
    IdleBeforeStart,
    IdleAfterStart,
    QueuedRefusal,
    NotDelivered(&'static str),
}

#[derive(Default)]
struct PollState {
    calls: Vec<(String, Value)>,
    statuses: usize,
    reads: usize,
    terminal_reads: usize,
    terminal: bool,
}

struct TerminalRunner {
    scenario: Scenario,
    queued: bool,
    state: std::sync::Mutex<PollState>,
}

impl RawCallTransport for TerminalRunner {
    fn call<'a>(
        &'a self,
        _target: RouteTarget,
        _bind: BindIdentity,
        body: Vec<u8>,
        _options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = request["method"].as_str().unwrap();
            let mut state = self.state.lock().unwrap();
            state
                .calls
                .push((method.to_string(), request["params"].clone()));
            let result = match method {
                "role.describe" if matches!(self.scenario, Scenario::PendingWithoutId) => {
                    serde_json::from_slice(include_bytes!("../../../../../test-vectors/thalamus-reader-checks/antigravity-app-readers-v1/role-describe.json")).unwrap()
                }
                "role.describe" => serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap(),
                OP_SESSION_SEND if matches!(self.scenario, Scenario::QueuedRefusal) => {
                    if state
                        .calls
                        .iter()
                        .filter(|(method, _)| method == OP_SESSION_SEND)
                        .count()
                        == 1
                    {
                        crate::broca_queued_refusal_samples::sample("before.send.status.json")
                    } else {
                        crate::broca_queued_refusal_samples::sample("after.send.status.json")
                    }
                }
                OP_SESSION_SEND
                    if self.queued
                        && state
                            .calls
                            .iter()
                            .filter(|(method, _)| method == OP_SESSION_SEND)
                            .count()
                            == 1 =>
                {
                    if matches!(self.scenario, Scenario::PendingWithoutId) {
                        let sample: Value = serde_json::from_slice(include_bytes!("../../../../../test-vectors/thalamus-reader-checks/antigravity-app-readers-v1/session-send-with-readers.json")).unwrap();
                        sample["answer"].clone()
                    } else {
                        json!({"state":"pending", "submission_id":"sub-queued-not-a-run"})
                    }
                }
                OP_SESSION_SEND if matches!(self.scenario, Scenario::NotDelivered(_)) => {
                    let Scenario::NotDelivered(reason) = self.scenario else {
                        unreachable!()
                    };
                    if reason == "host_unavailable" {
                        crate::llm_runner_consumer::send_terminal_0853_tests::host_unavailable_runner_v1_tests::sample(
                            if self.queued {
                                "05-same-send-id-replay.json"
                            } else {
                                "01-session-send-status.json"
                            },
                        )
                    } else {
                        json!({"state":"not_delivered", "reason":reason})
                    }
                }
                OP_SESSION_SEND => json!({"state":"active", "run_id":RUN_ID}),
                "session.send_status" if matches!(self.scenario, Scenario::PendingWithoutId) => {
                    json!({"state":"active", "run_id":RUN_ID})
                }
                // Session Idle is deliberately uninformative, including before the run starts.
                OP_RUN_STATUS if request["params"]["run_id"].is_null() => json!({"state":"idle"}),
                OP_RUN_STATUS if matches!(self.scenario, Scenario::QueuedRefusal) => {
                    assert_eq!(
                        request["params"]["run_id"],
                        crate::broca_queued_refusal_samples::sample("after.send.status.json")
                            ["run_id"]
                    );
                    state.statuses += 1;
                    state.terminal = true;
                    crate::broca_queued_refusal_samples::sample("after.run.status.json")
                }
                OP_RUN_STATUS => {
                    assert_eq!(request["params"]["run_id"], RUN_ID);
                    state.statuses += 1;
                    let run_state = match (self.scenario, state.statuses) {
                        (Scenario::IdleBeforeStart, 1) => "idle",
                        (Scenario::IdleBeforeStart, 2) | (Scenario::IdleAfterStart, 1) => "active",
                        (Scenario::IdleAfterStart, _) => "idle",
                        _ => "completed",
                    };
                    state.terminal = run_state == "completed"
                        || (matches!(self.scenario, Scenario::IdleAfterStart)
                            && state.statuses > 1);
                    json!({"run_id":RUN_ID, "state":run_state, "final_step_finish_reason":"stop"})
                }
                OP_SESSION_READ => {
                    state.reads += 1;
                    if state.terminal {
                        state.terminal_reads += 1;
                    }
                    // The reply becomes visible only after the fake reports completion,
                    // not after a timer: this deterministically straddles read and status.
                    let has_reply = state.terminal
                        && !matches!(self.scenario, Scenario::Empty)
                        && (!matches!(self.scenario, Scenario::LaggingTerminalPage)
                            || state.terminal_reads > 1);
                    let mut messages = vec![
                        json!({"ordinal":1,"mid":"m1","message":{"role":"user","content":[{"type":"text","text":"review"}]},"created_at_ms":1}),
                    ];
                    if has_reply {
                        messages.push(
                            json!({"ordinal":2,"mid":"m2","message":{"role":"assistant","content":[
                            {"type":"reasoning","text":"encrypted reasoning"},
                            {"type":"text","text":REPLY}
                        ]},"created_at_ms":2}),
                        );
                    }
                    json!({"history_version":1,"incarnation":"terminal-record","messages":messages,"lineage_state":{"last_run_id":RUN_ID,
                        "state":if state.terminal {"completed"} else {"idle"}}})
                }
                OP_RUN_CANCEL | OP_SESSION_RETRACT => json!("ack"),
                other => panic!("unexpected terminal runner call {other}"),
            };
            Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
        })
    }
}

async fn run(scenario: Scenario, queued: bool) -> (Value, Arc<TerminalRunner>) {
    let transport = Arc::new(TerminalRunner {
        scenario,
        queued,
        state: Default::default(),
    });
    let runtime = one_shot_runtime_with_transport(transport.clone());
    let outcome = runtime
        .llm_oneshot(oneshot_params(), std::future::pending::<()>())
        .await;
    let crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(value) = outcome else {
        panic!("one-shot unexpectedly cancelled");
    };
    (value, transport)
}

#[tokio::test(start_paused = true)]
async fn antigravity_oneshot_pending_without_id_follows_status_to_answer() {
    let (value, transport) = run(Scenario::PendingWithoutId, true).await;
    assert_eq!(value["text"], REPLY);
    let state = transport.state.lock().unwrap();
    let methods: Vec<_> = state
        .calls
        .iter()
        .map(|(method, _)| method.as_str())
        .collect();
    assert!(methods.contains(&"session.send_status"), "{methods:?}");
    assert!(methods.contains(&OP_SESSION_READ), "{methods:?}");
    assert!(!methods.contains(&OP_SESSION_RETRACT), "{methods:?}");
}

#[tokio::test(start_paused = true)]
async fn host_unavailable_oneshot_send_and_follow_are_terminal() {
    for reason in ["host_unavailable", "future_host_maintenance"] {
        for queued in [false, true] {
            let (value, transport) = run(Scenario::NotDelivered(reason), queued).await;
            assert_eq!(value["error"]["code"], "finished_run_status", "{value}");
            assert!(
                value["error"]["message"].as_str().unwrap().contains(reason),
                "{value}"
            );
            let state = transport.state.lock().unwrap();
            let sends: Vec<_> = state
                .calls
                .iter()
                .filter(|(method, _)| method == OP_SESSION_SEND)
                .collect();
            assert_eq!(sends.len(), 1 + usize::from(queued));
            assert!(sends
                .iter()
                .all(|(_, request)| request["send_id"] == sends[0].1["send_id"]));
            assert_eq!(state.statuses, 0);
            assert_eq!(state.reads, 0);
            assert!(!state
                .calls
                .iter()
                .any(|(method, _)| method == OP_RUN_CANCEL || method == OP_SESSION_RETRACT));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn queued_refusal_oneshot_returns_routing_code_not_success_or_pending() {
    let (value, transport) = run(Scenario::QueuedRefusal, true).await;
    assert_eq!(value["error"]["code"], "routing_unavailable", "{value}");
    let state = transport.state.lock().unwrap();
    assert_eq!(state.statuses, 1);
    assert_eq!(
        state
            .calls
            .iter()
            .filter(|(method, _)| method == OP_SESSION_SEND)
            .count(),
        2,
        "one admission and one keyed follow, not a fresh retry"
    );
}

/// The run's status is read before the page, so the page always postdates a terminal
/// status: the answer is never taken from a page that predates it, and one read
/// settles the call.
#[tokio::test(start_paused = true)]
async fn completed_status_is_read_before_the_page_that_answers() {
    let (value, transport) = run(Scenario::Reply, false).await;
    assert_eq!(value["text"], REPLY, "{value}");
    let state = transport.state.lock().unwrap();
    assert_eq!(state.reads, 1);
    assert_eq!(state.terminal_reads, 1);
    assert_eq!(state.statuses, 1);
    let polls: Vec<_> = state
        .calls
        .iter()
        .filter(|(method, _)| method == OP_SESSION_READ || method == OP_RUN_STATUS)
        .map(|(method, _)| method.as_str())
        .collect();
    assert_eq!(polls, [OP_RUN_STATUS, OP_SESSION_READ]);
}

#[tokio::test(start_paused = true)]
async fn queued_send_is_followed_before_its_run_status_and_terminal_page() {
    let (value, transport) = run(Scenario::Reply, true).await;
    assert_eq!(value["text"], REPLY, "{value}");
    let state = transport.state.lock().unwrap();
    let calls: Vec<_> = state
        .calls
        .iter()
        .filter(|(method, _)| {
            matches!(
                method.as_str(),
                OP_SESSION_SEND | OP_RUN_STATUS | OP_SESSION_READ
            )
        })
        .collect();
    assert_eq!(
        calls
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        [
            OP_SESSION_SEND,
            OP_SESSION_SEND,
            OP_RUN_STATUS,
            OP_SESSION_READ
        ]
    );
    assert_eq!(
        calls[0].1, calls[1].1,
        "follow-up must repeat the immutable send"
    );
    assert_eq!(calls[2].1["run_id"], RUN_ID);
    assert_eq!(state.reads, 1, "the page is read after terminal run status");
}

#[tokio::test(start_paused = true)]
async fn completed_status_retries_empty_terminal_page() {
    let (value, transport) = run(Scenario::LaggingTerminalPage, false).await;
    assert_eq!(value["text"], REPLY, "{value}");
    let state = transport.state.lock().unwrap();
    assert_eq!(state.terminal_reads, 2);
    assert_eq!(state.statuses, 1);
}

#[tokio::test(start_paused = true)]
async fn genuinely_empty_completed_run_still_has_no_output() {
    let (value, transport) = run(Scenario::Empty, false).await;
    assert_eq!(value["error"]["code"], "no_output", "{value}");
    let state = transport.state.lock().unwrap();
    assert_eq!(state.terminal_reads, 2);
    assert_eq!(state.statuses, 1);
}

#[tokio::test(start_paused = true)]
async fn idle_before_run_started_is_not_terminal() {
    for queued in [false, true] {
        let (value, transport) = run(Scenario::IdleBeforeStart, queued).await;
        assert_eq!(value["text"], REPLY, "queued={queued}: {value}");
        let state = transport.state.lock().unwrap();
        assert_eq!(state.statuses, 3);
        assert!(state
            .calls
            .iter()
            .filter(|(method, _)| method == OP_RUN_STATUS)
            .all(|(_, params)| params["run_id"] == RUN_ID));
    }
}

#[tokio::test(start_paused = true)]
async fn idle_after_run_started_rereads_terminal_reply() {
    let (value, transport) = run(Scenario::IdleAfterStart, false).await;
    assert_eq!(value["text"], REPLY, "{value}");
    let state = transport.state.lock().unwrap();
    assert_eq!(state.statuses, 2);
    assert_eq!(state.terminal_reads, 1);
}
