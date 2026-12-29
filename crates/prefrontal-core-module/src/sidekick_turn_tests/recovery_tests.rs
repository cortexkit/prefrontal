use super::*;
use crate::sidekick::lanes::{execute_task, Task};

/// Reuse the real transport session from the polling fixture, keeping route
/// selection and tool-plan setup out of the no-output recovery regression.
struct OpenedProbe(Mutex<Option<Box<dyn LaneSession>>>);

#[async_trait]
impl LaneBackend for OpenedProbe {
    async fn select_route(&self, slot: Slot, _: Vec<String>) -> Result<RouteChoice, String> {
        assert_eq!(slot.lane, Lane::Map);
        Ok(RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            runner: None,
            account_route: None,
            service_tier: None,
            model: ResearchModel {
                provider: "openai".into(),
                model: "gpt-6-luna".into(),
                variant: Some("xhigh".into()),
            },
            family: None,
            decision_id: None,
        })
    }

    async fn open_session(&self, spec: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        assert_eq!(spec.attempt, 1);
        Ok(self
            .0
            .lock()
            .unwrap()
            .take()
            .expect("must reuse one session"))
    }

    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        vec![]
    }

    async fn run_task(&self, context: TaskContext) -> TaskResult {
        execute_task(self, context).await
    }
}

#[tokio::test(start_paused = true)]
async fn map_no_output_runtime_recovers_once_with_submit_in_the_same_session() {
    let probe = probe(Replies {
        answer_after_no_output: Some(
            r#"{"ranges":[{"path":"seed.rs","start_line":1,"end_line":1,"why":"entry"}]}"#.into(),
        ),
        ..Replies::default()
    })
    .await;
    let root = probe.shared.manager.core_ctx.project_root.clone();
    std::fs::write(root.join("seed.rs"), "fn recovered_seed() {}\n").unwrap();
    let fixture = OpenedProbe(Mutex::new(Some(probe.session)));
    let result = execute_task(
        &fixture,
        TaskContext {
            position: 1,
            task: Task::Map {
                map: "find seed".into(),
                root: None,
            },
            binding: root,
            limits: LEAD_LIMITS,
        },
    )
    .await;
    assert!(result.answered, "{}", result.text);
    assert!(
        result.text.contains("seed.rs:1-1\nfn recovered_seed() {}"),
        "{}",
        result.text
    );
    assert!(!result.text.contains("UNSUBMITTED_RAW_READS"));
    assert_eq!(result.report.sessions_opened, 1);
    let frames = probe.frames.lock().unwrap();
    let sends: Vec<_> = frames
        .iter()
        .filter(|frame| frame["method"] == "session.send")
        .collect();
    assert_eq!(sends.len(), 2, "initial turn plus exactly one recovery");
    assert_eq!(
        sends[1]["params"]["prompt"],
        "Your turn ended without calling submit. Call submit now with the ranges you found so far."
    );
    let trace = BrocaLanesBackend {
        routing_root: None,
        shared: probe.shared.clone(),
    }
    .sessions_trace();
    assert_eq!(trace.as_array().unwrap().len(), 1);
    let session = trace[0]["session"].as_str().unwrap();
    assert_eq!(sends[0]["params"]["send_id"], format!("send-{session}"));
    assert_eq!(
        sends[1]["params"]["send_id"],
        format!("send-{session}-turn-2")
    );
    assert_eq!(trace[0]["turns"], 2);
    assert_eq!(trace[0]["attempt"], 1);
    assert_eq!(trace[0]["outcome"], "answered");
}
