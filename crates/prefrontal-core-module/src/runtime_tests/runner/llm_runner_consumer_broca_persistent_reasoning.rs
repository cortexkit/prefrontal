use crate::llm_runner_consumer::{
    full_message::message_page, map_status_snapshot, parse_subscription_event,
    read_page_from_wire_value, service_items::runner_transcript_page, LlmRunnerConsumer,
    LlmRunnerDisplayEvent, LlmRunnerLineageRunState, LlmRunnerReadPagePart,
    LlmRunnerSubscriptionEvent, RawCallTransport,
};
use cortexkit_role_llm_runner::live::LiveEvent;
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::canonical::{CanonicalEvent, CanonicalPart};
use prefrontal_core::manager::session_status::{CanonicalStatus, TerminalKind};
use serde_json::{json, Value};
use std::{future::Future, path::Path, pin::Pin, sync::Arc};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

macro_rules! capture {
    ($name:expr) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-persistent-reasoning-v1/",
            $name
        ))
    };
}

pub(crate) struct Capture {
    name: &'static str,
    read: &'static [u8],
    history: Option<&'static [u8]>,
    head: &'static [u8],
    status: &'static [u8],
    result: Option<&'static [u8]>,
    subscribe: &'static [u8],
    pub(crate) answer: &'static str,
}

macro_rules! run_capture {
    ($name:literal, $answer:literal) => {
        Capture {
            name: $name,
            read: capture!(concat!($name, ".session_read.json")),
            history: Some(capture!(concat!($name, ".session_history.json"))),
            head: capture!(concat!($name, ".session_head.json")),
            status: capture!(concat!($name, ".run_status.json")),
            result: Some(capture!(concat!($name, ".run_result.json"))),
            subscribe: capture!(concat!($name, ".subscribe.jsonl")),
            answer: $answer,
        }
    };
}

pub(crate) static API_DEADLINE: Capture = run_capture!("api_deadline", "Partial findings so far");
pub(crate) static CHATGPT: Capture =
    run_capture!("chatgpt", "Measured; the work took under a second.");
static CHATGPT_SLEEPING: Capture = Capture {
    name: "chatgpt_sleeping",
    read: capture!("chatgpt_sleeping.session_read.json"),
    history: None,
    head: capture!("chatgpt_sleeping.session_head.json"),
    status: capture!("chatgpt_sleeping.run_status.json"),
    result: None,
    subscribe: capture!("chatgpt_sleeping.subscribe_baseline.jsonl"),
    answer: "",
};
const RUNS: [&Capture; 2] = [&API_DEADLINE, &CHATGPT];
pub(crate) const SESSION: &str = "captured-reasoning-session";

pub(crate) fn root() -> &'static Path {
    Path::new("/synthetic")
}

impl Capture {
    pub(crate) fn consumer(&'static self) -> LlmRunnerConsumer {
        super::llm_runner_consumer::consumer_with_raw_call_transport(Arc::new(self))
    }
}

impl RawCallTransport for &'static Capture {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        request: Vec<u8>,
        _: CallOptions,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&request).unwrap();
            let reply = match request["method"].as_str().unwrap() {
                "session.read" => self.read,
                "session.history" => {
                    assert_eq!(request["params"]["form"], "raw");
                    self.history.expect("no session.history capture")
                }
                "session.head" => self.head,
                "run.status" => self.status,
                "run.result" => self.result.expect("no run.result capture"),
                "role.describe" => br#"{"result":{"capabilities":[]}}"#,
                method => panic!("{}: unexpected method {method}", self.name),
            };
            Ok(reply.to_vec())
        })
    }
}

#[test]
fn broca_persistent_reasoning_sample_integrity() {
    use sha2::{Digest, Sha256};

    let sums = capture!("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "bb7cf37b3074486358d744c20b2a8d65279087ed13f275aacf39a2f5b371c60e"
    );
    let sums = std::str::from_utf8(sums).unwrap();
    assert_eq!(sums.lines().count(), 16);
    let check = |name, suffix, bytes: &[u8]| {
        let sum = format!("{:x}  {name}.{suffix}", Sha256::digest(bytes));
        assert_eq!(sums.lines().filter(|line| *line == sum).count(), 1, "{sum}");
    };
    for run in RUNS {
        for (suffix, bytes) in [
            ("session_read.json", run.read),
            ("session_history.json", run.history.unwrap()),
            ("session_head.json", run.head),
            ("run_status.json", run.status),
            ("run_result.json", run.result.unwrap()),
            ("subscribe.jsonl", run.subscribe),
        ] {
            check(run.name, suffix, bytes);
        }
    }
    for (suffix, bytes) in [
        ("session_read.json", CHATGPT_SLEEPING.read),
        ("session_head.json", CHATGPT_SLEEPING.head),
        ("run_status.json", CHATGPT_SLEEPING.status),
        ("subscribe_baseline.jsonl", CHATGPT_SLEEPING.subscribe),
    ] {
        check(CHATGPT_SLEEPING.name, suffix, bytes);
    }
}

const CLOCK_RESULTS: [(&str, &str, &str); 2] = [
    (
        "clock.curr_time",
        "clock-1",
        "It is 2026-12-12 21:02:18 UTC.",
    ),
    (
        "clock.sleep",
        "clock-2",
        "Wall time: 0.0230 seconds\nSleep completed.",
    ),
];

fn subscribe_frames(run: &Capture) -> Vec<LlmRunnerSubscriptionEvent> {
    std::str::from_utf8(run.subscribe)
        .unwrap()
        .lines()
        .enumerate()
        .map(|(index, line)| {
            parse_subscription_event(SESSION, line.as_bytes(), true).unwrap_or_else(|error| {
                panic!("{} subscribe line {}: {error}", run.name, index + 1)
            })
        })
        .collect()
}

const CLOCK_LIFECYCLE: [(&str, &str, &str); 4] = [
    ("start", "clock-1", "clock.curr_time"),
    ("finish", "clock-1", "ok"),
    ("start", "clock-2", "clock.sleep"),
    ("finish", "clock-2", "ok"),
];

fn assert_clock_lifecycle(run: &Capture, expected: &[(&str, &str, &str)]) {
    let mut lifecycle = Vec::new();
    for (index, line) in std::str::from_utf8(run.subscribe)
        .unwrap()
        .lines()
        .enumerate()
    {
        let frame: Value = serde_json::from_str(line).unwrap();
        let event = &frame["event"];
        // The subscription mapper exposes calls and results, but not live tool starts and finishes.
        if matches!(
            event["type"].as_str(),
            Some("tool_started" | "tool_finished")
        ) {
            let event = LiveEvent::decode_strict(event).unwrap_or_else(|error| {
                panic!("{} subscribe line {}: {error}", run.name, index + 1)
            });
            match event {
                LiveEvent::ToolStarted(start) => {
                    lifecycle.push(("start", start.tool_call_id, start.name))
                }
                LiveEvent::ToolFinished(finish) => {
                    lifecycle.push(("finish", finish.tool_call_id, finish.outcome))
                }
                _ => panic!("expected a live tool event, got {event:?}"),
            }
        }
    }
    let lifecycle: Vec<_> = lifecycle
        .iter()
        .map(|(kind, id, detail)| (*kind, id.as_str(), detail.as_str()))
        .collect();
    assert_eq!(lifecycle, expected, "{}", run.name);
}

#[tokio::test]
async fn broca_persistent_reasoning_read_history_and_work_show() {
    for (run, calls) in [
        (&API_DEADLINE, &[("work", "call-1", "worked")][..]),
        (&CHATGPT, &CLOCK_RESULTS[..]),
    ] {
        let consumer = run.consumer();
        let page = consumer
            .read_page(root(), SESSION, None, 100)
            .await
            .unwrap();
        let history: Value = consumer
            .call_typed(root(), SESSION, "session.history", json!({"form":"raw"}))
            .await
            .unwrap();
        let history = read_page_from_wire_value(history).unwrap();
        assert_eq!(page.history_version, Some(1));
        assert_eq!(history.history_version, page.history_version);
        assert_eq!(history.incarnation, page.incarnation);
        for read in [&page, &history] {
            assert_eq!(
                read.messages
                    .iter()
                    .map(|message| message.ordinal)
                    .collect::<Vec<_>>(),
                [1, 2, 3, 4]
            );
            assert_eq!(
                read.messages[3].parts,
                vec![LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {
                    text: run.answer.into()
                })]
            );
            let detail = message_page(&read.messages, 2).unwrap();
            assert!(detail.get("fullContentUnavailable").is_none(), "{detail}");
            let parts = detail["messages"][0]["parts"].as_array().unwrap();
            // Timing placeholders must not become assistant text or hide the tool call.
            assert_eq!(parts.len(), calls.len(), "{detail}");
            for (part, (name, _, result)) in parts.iter().zip(calls) {
                assert_eq!(part["tool"], *name);
                assert_eq!(part["content"], *result);
                assert_eq!(part["isError"], false);
            }
        }

        let report = crate::work_view_render::render_show_with_transcript(
            &json!({"value":{"item":{"id":"wi_reasoning"},"executions":[{"sessionId":SESSION}]},
                    "transcript":20,"now_ms":1_797_093_613_000_i64}),
            |_| std::future::ready(Ok(runner_transcript_page(page.clone()))),
        )
        .await
        .unwrap();
        let text = report["rendered_text"].as_str().unwrap();
        assert!(text.contains(&format!("[4] A: {}", run.answer)), "{text}");
        assert!(
            !text.contains("rd_sample") && !text.contains("ckc_sample"),
            "{text}"
        );
        for (name, _, result) in calls {
            assert!(
                text.lines()
                    .any(|line| line.starts_with(&format!("[2] T: {name}"))
                        && line.ends_with(&format!("→ {} bytes", result.len()))),
                "{text}"
            );
        }
    }
}

#[tokio::test]
async fn broca_persistent_reasoning_head_status_and_subscribe() {
    for (run, state, status, frame_count) in [
        (
            &API_DEADLINE,
            LlmRunnerLineageRunState::Error,
            CanonicalStatus::Terminal {
                kind: TerminalKind::Crashed,
            },
            17,
        ),
        (
            &CHATGPT,
            LlmRunnerLineageRunState::Completed,
            CanonicalStatus::Idle,
            19,
        ),
    ] {
        let consumer = run.consumer();
        let head = consumer.session_head(root(), SESSION).await.unwrap();
        let run_id = head["last_run_state"]["run_id"].as_str().unwrap();
        assert_eq!(head["last_ordinal"], 4);
        assert_eq!(head["last_run_state"]["state"], json!(state));
        let snapshot = consumer
            .status_snapshot(root(), SESSION, Some(run_id))
            .await
            .unwrap();
        assert_eq!(snapshot.state, Some(state));
        assert_eq!(map_status_snapshot(&snapshot, true), status);
        assert!(snapshot.pause_reason.is_none());

        let frames = subscribe_frames(run);
        assert_eq!(frames.len(), frame_count);
        assert!(frames[0].run_start);
        assert_eq!(
            frames[0].run_observation,
            Some(HarnessRunObservation::Active)
        );
        assert_eq!(frames[0].run_id.as_deref(), Some(run_id));
        assert!(frames
            .last()
            .is_some_and(|frame| frame.display == Some(LlmRunnerDisplayEvent::Reset)));
        let outcomes: Vec<_> = frames
            .iter()
            .filter_map(|frame| frame.run_outcome.as_ref())
            .collect();
        assert_eq!(outcomes.len(), 1, "{}", run.name);
        assert_eq!(outcomes[0].state, state);
        assert_eq!(outcomes[0].run_id.as_deref(), Some(run_id));
        assert!(outcomes[0].pause_reason.is_none());

        let events: Vec<_> = frames.iter().flat_map(|frame| &frame.events).collect();
        let errors: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                CanonicalEvent::SessionError { name, .. } => Some(name.as_str()),
                _ => None,
            })
            .collect();
        if state == LlmRunnerLineageRunState::Error {
            let error = snapshot.error.as_ref().unwrap();
            assert_eq!(error["class"], "permanent");
            assert_eq!(error["provider_code"], "reasoning_deadline");
            assert_eq!(head["last_run_error"]["class"], "permanent");
            assert_eq!(
                head["last_run_error"]["provider_code"],
                "reasoning_deadline"
            );
            assert!(errors.contains(&"reasoning_deadline"), "{errors:?}");
        } else {
            assert!(errors.is_empty(), "{errors:?}");
            let calls: Vec<_> = events
                .iter()
                .filter_map(|event| match event {
                    CanonicalEvent::ToolCall { name, part_id, .. } => {
                        Some((name.as_str(), part_id.as_deref().unwrap()))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(
                calls,
                [("clock.curr_time", "clock-1"), ("clock.sleep", "clock-2")]
            );
            assert_eq!(
                frames
                    .iter()
                    .filter_map(|frame| frame.tool_result_id.as_deref())
                    .collect::<Vec<_>>(),
                ["clock-1", "clock-2"]
            );
            assert_clock_lifecycle(run, &CLOCK_LIFECYCLE);
        }
    }
}

#[tokio::test]
async fn broca_persistent_reasoning_run_result() {
    for (run, state) in [
        (&API_DEADLINE, LlmRunnerLineageRunState::Error),
        (&CHATGPT, LlmRunnerLineageRunState::Completed),
    ] {
        let consumer = run.consumer();
        let head = consumer.session_head(root(), SESSION).await.unwrap();
        let run_id = head["last_run_state"]["run_id"].as_str().unwrap();
        let result = consumer
            .run_result(root(), SESSION, run_id)
            .await
            .unwrap_or_else(|error| panic!("{} run.result: {error}", run.name));
        assert_eq!(result.run_id, run_id);
        assert_eq!(result.state, state);
        if state == LlmRunnerLineageRunState::Error {
            let error = result.error.as_ref().unwrap();
            assert_eq!(error["class"], "permanent");
            assert_eq!(error["provider_code"], "reasoning_deadline");
            assert!(result.final_message.is_none());

            // Failed runs do not have a run.result final_message; the partial reply stays in the transcript.
            let page = consumer
                .read_page(root(), SESSION, None, 100)
                .await
                .unwrap();
            assert_eq!(page.lineage_state.last_run_id.as_deref(), Some(run_id));
            let partial = page.messages.last().unwrap();
            assert_eq!(partial.role, "assistant");
            assert_eq!(
                partial.parts,
                [LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {
                    text: run.answer.into()
                })]
            );
        } else {
            assert!(result.error.is_none());
            let final_message = result.final_message.unwrap();
            assert_eq!(final_message.ordinal, 4);
            assert_eq!(final_message.text, run.answer);
        }
    }
}

#[tokio::test]
async fn broca_persistent_reasoning_sleep_stays_active() {
    let consumer = CHATGPT_SLEEPING.consumer();
    let head = consumer.session_head(root(), SESSION).await.unwrap();
    let run_id = head["last_run_state"]["run_id"].as_str().unwrap();
    let active = Some(LlmRunnerLineageRunState::Active);
    assert_eq!(head["last_ordinal"], 2);
    assert_eq!(head["last_run_state"]["state"], "active");
    assert!(head.get("last_run_error").is_none());
    let status = consumer
        .status_snapshot(root(), SESSION, Some(run_id))
        .await
        .unwrap();
    assert_eq!(status.run_id.as_deref(), Some(run_id));
    assert_eq!(status.state, active);
    assert_eq!(map_status_snapshot(&status, true), CanonicalStatus::Active);
    assert!(status.pause_reason.is_none());
    assert!(status.error.is_none());
    assert_eq!(status.step.unwrap().step_id, 1);

    let page = consumer
        .read_page(root(), SESSION, None, 100)
        .await
        .unwrap();
    assert_eq!(page.lineage_state.state, active);
    assert_eq!(page.lineage_state.last_run_id.as_deref(), Some(run_id));
    assert!(page.lineage_state.pause_reason.is_none());
    assert!(page.lineage_state.error.is_none());
    assert_eq!(json!(page.head.as_ref().unwrap()), head["head"]);
    assert_eq!(page.messages.len(), 2);
    let assistant = &page.messages[1];
    assert_eq!(assistant.ordinal, 2);
    assert_eq!(assistant.role, "assistant");
    let calls: Vec<_> = assistant
        .parts
        .iter()
        .map(|part| match part {
            LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
                name,
                call_id,
                input,
                ..
            }) => (name.as_str(), call_id.as_deref().unwrap(), input.clone()),
            other => panic!("expected a clock tool call, got {other:?}"),
        })
        .collect();
    assert_eq!(
        calls,
        [
            ("clock.curr_time", "clock-1", json!({})),
            ("clock.sleep", "clock-2", json!({"duration_ms": 4000}))
        ]
    );
}

#[tokio::test]
async fn broca_persistent_reasoning_sleep_subscribe_baseline() {
    let consumer = CHATGPT_SLEEPING.consumer();
    let head = consumer.session_head(root(), SESSION).await.unwrap();
    let run_id = head["last_run_state"]["run_id"].as_str().unwrap();
    let frames = subscribe_frames(&CHATGPT_SLEEPING);
    assert_eq!(frames.len(), 13);
    assert!(frames[0].run_start);
    assert_eq!(frames[0].run_id.as_deref(), Some(run_id));
    assert_eq!(
        frames[0].run_observation,
        Some(HarnessRunObservation::Active)
    );
    for frame in &frames {
        assert!(frame
            .run_observation
            .is_none_or(|observation| observation == HarnessRunObservation::Active));
        assert!(frame.run_outcome.is_none());
        assert!(
            frame
                .events
                .iter()
                .all(|event| !matches!(event, CanonicalEvent::SessionError { .. })),
            "{:?}",
            frame.events
        );
    }
    assert_eq!(
        frames.last().unwrap().display,
        Some(LlmRunnerDisplayEvent::Reset)
    );
    assert_eq!(
        frames
            .iter()
            .filter_map(|frame| frame.tool_result_id.as_deref())
            .collect::<Vec<_>>(),
        ["clock-1"]
    );
    assert_clock_lifecycle(&CHATGPT_SLEEPING, &CLOCK_LIFECYCLE[..3]);
}

#[tokio::test]
async fn broca_persistent_reasoning_sleep_watchdog() {
    use crate::task_lifecycle::worker_visibility::running_tool;
    use crate::worker_liveness::stall_watchdog::{tripped_kinds, StallWatchdogConfig};

    let consumer = CHATGPT_SLEEPING.consumer();
    let head = consumer.session_head(root(), SESSION).await.unwrap();
    let now = head["updated_at"].as_i64().unwrap();
    let snapshot = consumer.read_snapshot(root(), SESSION).await.unwrap();
    let tool = running_tool(None, Some(&snapshot.messages)).expect("the sleep is still in flight");
    // When the transcript gives no start time, the watchdog times the call from first sighting.
    let started = tool.started_at.unwrap_or(now);
    assert!(tripped_kinds(
        &StallWatchdogConfig::default(),
        now,
        Some(started),
        Some(now)
    )
    .is_empty());
    assert_eq!(tool.name, "clock.sleep");
    assert_eq!(tool.key, "clock-2");
}

#[tokio::test]
async fn broca_persistent_reasoning_deadline_fails_task_without_retry() {
    use crate::runtime_tests::lifecycle::task_lifecycle::provider_retry_fixture;
    use crate::task_lifecycle::broca_provider_retry::{
        broca_provider_retry, broca_provider_retry_wait,
    };
    use crate::work_run_state::parse_llm_runner_run_state;
    use prefrontal_core::manager::{store::ManagerTaskStore, BROCA_SUBSTRATE_OWNER};

    let (rt, _, sends) = provider_retry_fixture("permanent", false);
    let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
    let run = parse_llm_runner_run_state(&task);
    // The captured status omits a run ID. Bind it to the fixture's admitted run
    // the same way a real status call binds a reply to the requested run.
    let status = API_DEADLINE
        .consumer()
        .status_snapshot(root(), SESSION, run.status_run_id())
        .await
        .unwrap();
    assert!(
        rt.work
            .handle_broca_terminal_status(
                rt.work_context().ports,
                &task,
                "ses_provider_retry",
                BROCA_SUBSTRATE_OWNER,
                &status,
                crate::clock::now_ms(),
            )
            .await
    );
    let stored = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
    assert_eq!(stored.task_state.as_deref(), Some("error"));
    assert_eq!(stored.terminal_reason.as_deref(), Some("session_error"));
    assert_eq!(stored.session_id.as_deref(), Some("ses_provider_retry"));
    let error = stored.last_error.as_deref().unwrap();
    assert!(
        error.contains("class permanent") && error.contains("provider code reasoning_deadline"),
        "{error}"
    );
    assert_eq!(broca_provider_retry(&stored).attempts, 0);
    assert!(broca_provider_retry_wait(&stored).is_none());
    assert!(sends.lock().unwrap().is_empty());
}
