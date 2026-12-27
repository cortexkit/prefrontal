use super::*;
use crate::routing_cooldown::{
    DecisionSurface, RouteCooldownUpdate, RouteSelectResult, SelectedRoute,
};
use cortexkit_role_llm_runner::{
    awaits::{AwaitParty, RunAwaits},
    run::{RunReason, RunStatus},
};

pub(super) struct RetryRouting {
    pub(super) alternative: bool,
    pub(super) provider: &'static str,
    pub(super) inputs: Mutex<Vec<RouteSelectInput>>,
}

impl crate::routing_cooldown::RouteCooldownRecorder for RetryRouting {
    fn record_cooldown<'a>(
        &'a self,
        _: RouteCooldownUpdate,
    ) -> prefrontal_base::peer_presence::BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn select_route<'a>(
        &'a self,
        input: RouteSelectInput,
    ) -> prefrontal_base::peer_presence::BoxFuture<'a, Result<RouteSelectResult, String>> {
        Box::pin(async move {
            self.inputs.lock().unwrap().push(input);
            if !self.alternative {
                return Err("no adequate route".into());
            }
            let route = format!("{}/gpt-6.1-sol", self.provider);
            Ok(RouteSelectResult {
                selected: SelectedRoute {
                    model: json!({"provider":self.provider, "model":"gpt-6.1-sol"}),
                    route_key: route.clone(),
                    capacity_key: route,
                    prompt_params: json!({}),
                },
                decision_id: "reserved-provider-retry".into(),
                decision_surface: DecisionSurface::Legacy,
            })
        })
    }
}

struct RetryRun {
    sessions: usize,
    inputs: Vec<RouteSelectInput>,
    frames: Vec<Value>,
    progress: Value,
    lane: TurnRetryBackend,
}

async fn run_retry(wait_ms: u64, alternative: bool, already_rerouted: usize) -> RetryRun {
    run_retry_at(wait_ms, alternative, already_rerouted, None, "openai").await
}

async fn run_retry_at(
    wait_ms: u64,
    alternative: bool,
    already_rerouted: usize,
    reader_root: Option<PathBuf>,
    provider: &'static str,
) -> RetryRun {
    let routing = Arc::new(RetryRouting {
        alternative,
        provider,
        inputs: Mutex::default(),
    });
    let now = now_ms() as u64;
    let mut wait = RunAwaits::new(AwaitParty::Unknown("provider".into()), now);
    wait.reason = Some(RunReason::ProviderRetry);
    wait.next_ms = Some(now + wait_ms);
    let mut status = RunStatus::new("active");
    status.awaits = Some(wait);
    let probe = probe_with_routing(
        Replies {
            reader_root,
            follow: json!({"state":"active", "run_id":"retry-run"}),
            run_status: serde_json::to_value(status).unwrap(),
            run_status_after_first: Some(json!({"state":"completed", "run_id":"retry-run"})),
            answer_after_status: true,
            ..Replies::default()
        },
        Some(routing.clone()),
    )
    .await;
    let shared = probe.shared.clone();
    shared
        .provider_retry_reroutes
        .lock()
        .unwrap()
        .insert(1, already_rerouted);
    let frames = probe.frames.clone();
    let (lane, report) = run_turn_through_route_plan(probe).await;
    let inputs = routing.inputs.lock().unwrap().clone();
    let frames = frames.lock().unwrap().clone();
    let progress = shared
        .manager
        .sidekick_task_progress(
            &shared.request_id,
            prefrontal_core_store::awaited_work::sidekick::ItemState::Open,
            now_ms(),
        )
        .unwrap();
    RetryRun {
        sessions: report.sessions_opened,
        inputs,
        frames,
        progress,
        lane,
    }
}

#[tokio::test(start_paused = true)]
async fn long_provider_retry_reroutes_after_excluding_the_waiting_model() {
    let run = run_retry(900_000, true, 0).await;
    assert_eq!(run.sessions, 2);
    assert_eq!(run.inputs.len(), 1);
    assert_eq!(
        run.inputs[0].exclude_route_keys,
        ["openai/gpt-6-luna/xhigh", "openai/gpt-6-luna"]
    );
    let cancels: Vec<_> = run
        .frames
        .iter()
        .filter(|frame| frame["method"] == "run.cancel")
        .collect();
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0]["params"]["run_id"], "retry-run");
    assert_eq!(*run.lane.selections.lock().unwrap(), [Vec::<String>::new()]);
    assert_eq!(
        *run.lane.replacements.lock().unwrap(),
        [(
            Slot {
                task: 1,
                lane: Lane::Review,
                group: Some(1)
            },
            2,
            Some("reserved-provider-retry".into()),
        )]
    );
    assert_eq!(
        *run.lane.replacement_questions.lock().unwrap(),
        ["Sample review request"]
    );
    assert_eq!(
        run.progress[0]["provider_retry_reroutes"],
        json!([
            {"from":"openai/gpt-6-luna/xhigh", "to":"openai/gpt-6.1-sol"}
        ])
    );
    let rendered = crate::sidekick_task_progress::render(&run.progress);
    assert!(
        rendered.contains("openai/gpt-6-luna/xhigh → openai/gpt-6.1-sol"),
        "{rendered}"
    );
}

#[tokio::test(start_paused = true)]
async fn sidekick_retry_to_another_provider_keeps_the_reader_project() {
    let sibling = prefrontal_test_support::ScratchDir::new("sidekick-retry-project");
    let root = sibling.path().canonicalize().unwrap();
    crate::persona::workspace_prompt::observe_project_directory("retry-sibling", &root);
    let run = run_retry_at(900_000, true, 0, Some(root.clone()), "other-provider").await;
    assert_eq!(run.sessions, 2);
    assert_eq!(run.inputs.len(), 1);
    assert_eq!(run.inputs[0].project_root.as_deref(), root.to_str());
    assert_eq!(
        run.progress[0]["provider_retry_reroutes"][0]["to"],
        "other-provider/gpt-6.1-sol"
    );
}

#[tokio::test(start_paused = true)]
async fn short_provider_retry_keeps_observing_the_same_run() {
    let run = run_retry(30_000, true, 0).await;
    assert_eq!(run.sessions, 1);
    assert!(run.inputs.is_empty());
    assert!(!run
        .frames
        .iter()
        .any(|frame| frame["method"] == "run.cancel"));
}

#[tokio::test(start_paused = true)]
async fn long_provider_retry_without_an_adequate_model_keeps_observing_the_same_run() {
    let run = run_retry(900_000, false, 0).await;
    assert_eq!(run.sessions, 1);
    assert_eq!(run.inputs.len(), 1);
    assert!(!run
        .frames
        .iter()
        .any(|frame| frame["method"] == "run.cancel"));
}

#[tokio::test(start_paused = true)]
async fn provider_retry_budget_allows_two_reroutes_per_task() {
    assert_eq!(run_retry(900_000, true, 1).await.sessions, 2);
    let run = run_retry(900_000, true, 2).await;
    assert_eq!(run.sessions, 1);
    assert!(run.inputs.is_empty());
    assert!(!run
        .frames
        .iter()
        .any(|frame| frame["method"] == "run.cancel"));
}
