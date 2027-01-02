//! Transient provider failures: the same route is asked again after a pause,
//! a route's second failure moves the slot to another route, and a slot whose
//! attempts all failed names each route and error class.

use super::*;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use crate::sidekick::lanes::{transient_failure, Transient};

type Turn = Result<String, StageError>;

const ROUTES: [&str; 3] = ["a", "b", "c"];

/// A backend whose routes answer from per-route scripts. Routing hands out
/// `a`, `b`, then `c`; each send on a route takes that route's next turn.
#[derive(Default)]
struct RouteScripts {
    scripts: Mutex<HashMap<String, VecDeque<Turn>>>,
    open_errors: Mutex<VecDeque<StageError>>,
    open_error: Option<StageError>,
    /// Routes whose sessions never open: their runner is unreachable.
    unreachable: Vec<String>,
    providers: HashMap<String, String>,
    /// The runner module a route runs on, when it isn't Broca.
    runners: HashMap<String, String>,
    selections: Mutex<Vec<Vec<String>>>,
    /// How many of [`ROUTES`] routing can offer; zero offers all of them.
    route_count: usize,
    /// Routing's error when every route it can offer is excluded.
    exhausted_refusal: Option<String>,
    /// The exclusions of each selection routing refused.
    refused: Mutex<Vec<Vec<String>>>,
    opened: Mutex<Vec<String>>,
    attempt_ids: Mutex<Vec<usize>>,
    settled: Mutex<Vec<(String, &'static str)>>,
}

impl RouteScripts {
    fn new(scripts: Vec<(&str, Vec<Turn>)>) -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(
                scripts
                    .into_iter()
                    .map(|(route, turns)| (route.to_owned(), VecDeque::from(turns)))
                    .collect(),
            ),
            ..Default::default()
        })
    }

    fn opened(&self) -> Vec<String> {
        self.opened.lock().unwrap().clone()
    }
}

struct ScriptedRoute {
    backend: Arc<RouteScripts>,
    route: String,
}

#[async_trait]
impl LaneSession for ScriptedRoute {
    async fn send(&mut self, _: String) -> Turn {
        self.backend
            .scripts
            .lock()
            .unwrap()
            .get_mut(&self.route)
            .and_then(VecDeque::pop_front)
            .unwrap_or_else(|| panic!("route {} has no scripted turn left", self.route))
    }
}

struct Handle(Arc<RouteScripts>);

#[async_trait]
impl LaneBackend for Handle {
    async fn select_route(&self, _: Slot, excluded: Vec<String>) -> Result<RouteChoice, String> {
        let mut selections = self.0.selections.lock().unwrap();
        let provider = |route: &str| {
            self.0
                .providers
                .get(route)
                .map(String::as_str)
                .unwrap_or("fixture")
        };
        let offered = match self.0.route_count {
            0 => ROUTES.len(),
            count => count,
        };
        let Some(route) = ROUTES.iter().take(offered).find(|route| {
            !excluded.iter().any(|key| {
                key == provider(route) || key == &format!("{}/{}", provider(route), route)
            })
        }) else {
            self.0.refused.lock().unwrap().push(excluded);
            return Err(self
                .0
                .exhausted_refusal
                .clone()
                .unwrap_or_else(|| "no route left".into()));
        };
        let route = route.to_string();
        selections.push(excluded);
        Ok(RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            runner: self.0.runners.get(&route).map(|module| {
                let mut runner =
                    crate::routing_wire::RunnerModel::broca(provider(&route), &route, None);
                runner.module = Some(module.clone());
                runner
            }),
            account_route: None,
            service_tier: None,
            model: ResearchModel {
                provider: provider(&route).into(),
                model: route,
                variant: None,
            },
            family: None,
            decision_id: None,
        })
    }
    fn settle_route(&self, choice: &RouteChoice, settlement: RouteSettlement) {
        let outcome = match settlement {
            RouteSettlement::Answered => "answered",
            RouteSettlement::ModelFailed(_) => "model_failed",
            RouteSettlement::NotReached(_) => "not_reached",
        };
        self.0
            .settled
            .lock()
            .unwrap()
            .push((choice.model.model.clone(), outcome));
    }
    fn request_id(&self) -> &str {
        "sk_test"
    }
    async fn open_session(&self, spec: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        let route = spec.route.model.model.clone();
        self.0.opened.lock().unwrap().push(route.clone());
        self.0.attempt_ids.lock().unwrap().push(spec.attempt);
        if let Some(error) = self.0.open_errors.lock().unwrap().pop_front() {
            return Err(error);
        }
        if let Some(error) = &self.0.open_error {
            return Err(error.clone());
        }
        if self.0.unreachable.contains(&route) {
            return Err(runner_unavailable(
                "the route's runner module is not connected",
            ));
        }
        Ok(Box::new(ScriptedRoute {
            backend: self.0.clone(),
            route,
        }))
    }
    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        Vec::new()
    }
    async fn run_task(&self, context: TaskContext) -> TaskResult {
        execute_task(self, context).await
    }
}

/// A run that ended on an HTTP 429, as Broca classes it.
fn rate_limited(retry_after: Option<Duration>) -> Turn {
    Err(StageError {
        detail: None,
        code: "rate_limited".into(),
        message: "provider fixture: 429: rate_limit_error".into(),
        transient: Some(Transient {
            retry_after,
            same_route: true,
            ..Default::default()
        }),
    })
}

fn submitted(answer: &str) -> Turn {
    Ok(serde_json::json!({"answer": answer}).to_string())
}

async fn explore(backend: &Handle) -> TaskResult {
    reader(
        backend,
        Task::Explore {
            explore: "How are retries bounded?".into(),
            root: None,
        },
    )
    .await
}

async fn reader(backend: &Handle, task: Task) -> TaskResult {
    let scratch = ScratchDir::new("sidekick-lane-retry");
    execute_task(
        backend,
        TaskContext {
            position: 1,
            task,
            binding: scratch.path().to_path_buf(),
            limits: limits(),
        },
    )
    .await
}

fn tool_loop(message: &str) -> Turn {
    Err(StageError {
        detail: None,
        code: "tool_loop".into(),
        message: message.into(),
        transient: None,
    })
}

#[tokio::test(start_paused = true)]
async fn a_tool_loop_reruns_on_another_route() {
    let capture = crate::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(capture.clone());
    let scripts = RouteScripts::new(vec![
        ("a", vec![tool_loop("first run stopped")]),
        ("b", vec![submitted("answer from the replacement")]),
    ]);
    let result = explore(&Handle(scripts.clone())).await;

    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "answer from the replacement");
    assert_eq!(result.report.sessions_opened, 2);
    assert_eq!(result.report.failures.len(), 1);
    assert_eq!(
        result.report.failures[0].cause,
        "tool_loop: first run stopped"
    );
    assert_eq!(scripts.opened(), ["a", "b"]);
    assert_eq!(
        *scripts.selections.lock().unwrap(),
        [vec![], vec![String::from("fixture/a")]]
    );
    assert_eq!(
        *scripts.settled.lock().unwrap(),
        [("a".into(), "model_failed"), ("b".into(), "answered")]
    );
    let (level, line) = capture
        .entries()
        .into_iter()
        .find(|(_, line)| line.contains("sidekick tool loop"))
        .expect("the tool-loop rerun should be logged");
    assert_eq!(level, tracing::Level::INFO);
    for field in [
        "request_id=\"sk_test\"",
        "task=1",
        "lane=\"explore\"",
        "route=\"fixture/a\"",
        "retry_started=true",
    ] {
        assert!(line.contains(field), "{field} in {line}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_tool_loop_replacement_failure_ends_the_slot() {
    for replacement in [
        tool_loop("replacement also stopped"),
        rate_limited(Some(Duration::from_secs(90))),
    ] {
        let error = replacement.as_ref().unwrap_err().clone();
        let scripts = RouteScripts::new(vec![
            ("a", vec![tool_loop("first run stopped")]),
            ("b", vec![replacement]),
            ("c", vec![submitted("a third route should not be tried")]),
        ]);
        let result = explore(&Handle(scripts.clone())).await;

        assert!(!result.answered, "{}", result.text);
        assert_eq!(
            result.text,
            TaskResult::failed(&error.code, error.message).text
        );
        assert_eq!(result.report.sessions_opened, 2);
        assert_eq!(result.report.failures.len(), 2);
        assert_eq!(scripts.opened(), ["a", "b"]);
        assert_eq!(scripts.selections.lock().unwrap().len(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn a_tool_loop_replacement_that_cannot_open_ends_the_slot() {
    let mut scripts = RouteScripts::new(vec![("a", vec![tool_loop("first run stopped")])]);
    Arc::get_mut(&mut scripts).unwrap().unreachable = vec!["b".into()];
    let result = explore(&Handle(scripts.clone())).await;

    assert!(!result.answered, "{}", result.text);
    let error = runner_unavailable("the route's runner module is not connected");
    assert_eq!(
        result.text,
        TaskResult::failed(&error.code, error.message).text
    );
    assert_eq!(scripts.opened(), ["a", "b"]);
    assert_eq!(scripts.selections.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn an_open_code_cut_retries_with_the_cut_route_excluded() {
    let scripts = RouteScripts::new(vec![
        ("a", vec![submitted("The file is at `$HOME/.local/share/")]),
        (
            "b",
            vec![submitted("The file is at `$HOME/.local/share/ck`.")],
        ),
    ]);
    let result = explore(&Handle(scripts.clone())).await;

    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "The file is at `$HOME/.local/share/ck`.");
    assert_eq!(result.report.incomplete_reply, None);
    assert_eq!(scripts.opened(), ["a", "b"]);
    assert_eq!(
        *scripts.selections.lock().unwrap(),
        [vec![], vec![String::from("fixture/a")]]
    );
    assert_eq!(
        *scripts.settled.lock().unwrap(),
        [("a".into(), "model_failed"), ("b".into(), "answered")]
    );
}

#[tokio::test(start_paused = true)]
async fn an_open_code_cut_remains_incomplete_after_routes_are_exhausted() {
    let partial = "The assignment is = `";
    let scripts = RouteScripts::new(vec![
        ("a", vec![Ok(partial.into())]),
        ("b", vec![submitted(partial)]),
        ("c", vec![submitted(partial)]),
    ]);
    let result = explore(&Handle(scripts.clone())).await;

    assert!(!result.answered, "{}", result.text);
    assert_eq!(
        result.report.incomplete_reply.as_deref(),
        Some("open_code_cut")
    );
    assert!(result.text.contains(partial), "{}", result.text);
    assert_eq!(scripts.opened(), ["a", "b", "c"]);
    assert_eq!(
        *scripts.selections.lock().unwrap(),
        [
            vec![],
            vec!["fixture/a".to_string()],
            vec!["fixture/a".into(), "fixture/b".into()]
        ]
    );
}

/// The `tracing::info!` lines the cut check emitted.
fn cut_lines(capture: &crate::log_capture::LogCapture) -> Vec<String> {
    capture
        .entries()
        .into_iter()
        .filter(|(level, _)| *level == tracing::Level::INFO)
        .map(|(_, line)| line)
        .filter(|line| line.contains("sidekick reply cut"))
        .collect()
}

/// A cut answer logs one line naming the request, the task, the cut route,
/// the cut code, and that another route was tried. Normal answers log nothing.
#[tokio::test(start_paused = true)]
async fn an_open_code_cut_logs_request_task_route_and_retry() {
    let capture = crate::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(capture.clone());
    let scripts = RouteScripts::new(vec![
        ("a", vec![submitted("The file is at `$HOME/.local/share/")]),
        (
            "b",
            vec![submitted("The file is at `$HOME/.local/share/ck`.")],
        ),
    ]);
    let result = explore(&Handle(scripts.clone())).await;

    assert!(result.answered, "{}", result.text);
    let cuts = cut_lines(&capture);
    assert_eq!(cuts.len(), 1, "{cuts:?}");
    for field in [
        "request_id=\"sk_test\"",
        "task=1",
        "lane=\"explore\"",
        "route=\"fixture/a\"",
        "cut=\"open_code_cut\"",
        "retry_started=true",
    ] {
        assert!(cuts[0].contains(field), "{field} in {}", cuts[0]);
    }
}

/// Every cut logs, including the last one, which starts no new route.
#[tokio::test(start_paused = true)]
async fn exhausted_cuts_log_each_attempt_and_no_final_retry() {
    let capture = crate::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(capture.clone());
    let partial = "The assignment is = `";
    let scripts = RouteScripts::new(vec![
        ("a", vec![Ok(partial.into())]),
        ("b", vec![submitted(partial)]),
        ("c", vec![submitted(partial)]),
    ]);
    let result = explore(&Handle(scripts.clone())).await;

    assert!(!result.answered, "{}", result.text);
    let cuts = cut_lines(&capture);
    assert_eq!(cuts.len(), 3, "{cuts:?}");
    assert!(cuts[0].contains("retry_started=true"), "{}", cuts[0]);
    assert!(cuts[1].contains("retry_started=true"), "{}", cuts[1]);
    assert!(cuts[2].contains("retry_started=false"), "{}", cuts[2]);
    for (line, route) in cuts.iter().zip(["fixture/a", "fixture/b", "fixture/c"]) {
        assert!(line.contains(route), "{route} in {line}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_lane_plan_failure_stops_without_burning_model_routes() {
    for task in [
        Task::Explore {
            explore: "How are retries bounded?".into(),
            root: None,
        },
        Task::Map {
            map: "Map retries".into(),
            root: None,
        },
    ] {
        let mut scripts = RouteScripts::new(vec![]);
        Arc::get_mut(&mut scripts).unwrap().open_error = Some(StageError {
            detail: None,
            code: "lane_plan_unavailable".into(),
            message: "fixture plan failure".into(),
            transient: None,
        });
        let started = tokio::time::Instant::now();
        let result = reader(&Handle(scripts.clone()), task).await;
        assert!(!result.answered);
        assert!(
            result.text.starts_with("Failed (lane_plan_unavailable):"),
            "{}",
            result.text
        );
        assert!(result.text.contains("fixture plan failure"));
        assert_eq!(scripts.opened(), ["a"]);
        assert_eq!(*scripts.selections.lock().unwrap(), [Vec::<String>::new()]);
        assert_eq!(
            *scripts.settled.lock().unwrap(),
            [("a".into(), "not_reached")]
        );
        assert_eq!(result.report.sessions_opened, 0);
        assert_eq!(result.report.failures.len(), 1);
        assert_eq!(started.elapsed(), Duration::ZERO);
    }
}

fn runner_unavailable(cause: &str) -> StageError {
    StageError {
        detail: None,
        code: "runner_unavailable".into(),
        message: format!("Core couldn't reach the runner. Last error: {cause}"),
        transient: None,
    }
}

fn run_missing() -> StageError {
    StageError {
        detail: None,
        code: "run_missing".into(),
        message: "the runner has no record of the run".into(),
        transient: None,
    }
}

/// A slot asks its absent runner again for as long as the daemon doesn't call it
/// gone. No clock ends the wait, and routing isn't asked for another route.
#[tokio::test(start_paused = true)]
async fn an_absent_runner_is_waited_for_until_the_daemon_says_it_is_gone() {
    let mut scripts = RouteScripts::new(vec![]);
    let backend = Arc::get_mut(&mut scripts).unwrap();
    backend.open_errors = Mutex::new(VecDeque::from(vec![
        runner_unavailable(
            "the route's runner module is not connected"
        );
        300
    ]));
    backend.open_error = Some(StageError {
        detail: None,
        code: "runner_gone".into(),
        message: "the daemon reports the runner as gone".into(),
        transient: None,
    });
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(
        result.text.starts_with("Failed (runner_gone):"),
        "{}",
        result.text
    );
    assert!(started.elapsed() > 2 * crate::sidekick::lanes::retry::LOST_RUN_BUDGET);
    assert_eq!(*scripts.selections.lock().unwrap(), [Vec::<String>::new()]);
    assert_eq!(
        *scripts.settled.lock().unwrap(),
        [("a".into(), "not_reached")]
    );
    let attempts = scripts.attempt_ids.lock().unwrap().clone();
    assert_eq!(attempts.len(), 301);
    assert!(
        attempts.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "each reopen is a new attempt"
    );
}

/// The time the runner is away doesn't count against the runs it loses while it
/// serves, so a second lost run after a long absence is still sent again.
#[tokio::test(start_paused = true)]
async fn an_absence_does_not_spend_the_lost_run_budget() {
    let mut turns = vec![Err(run_missing())];
    turns.extend(vec![
        Err(runner_unavailable("Sample runner restarting"));
        300
    ]);
    turns.extend([Err(run_missing()), submitted("answered after the absence")]);
    let scripts = RouteScripts::new(vec![("a", turns)]);
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "answered after the absence");
    assert!(started.elapsed() > 2 * crate::sidekick::lanes::retry::LOST_RUN_BUDGET);
    assert_eq!(*scripts.selections.lock().unwrap(), [Vec::<String>::new()]);
}

/// When routing's failover pick runs on another runner, the slot continues there.
#[tokio::test(start_paused = true)]
async fn a_slot_fails_over_once_to_a_route_on_another_runner() {
    let mut scripts = RouteScripts::new(vec![
        ("a", vec![Err(run_missing()); 20_000]),
        ("b", vec![submitted("answered elsewhere")]),
    ]);
    let backend = Arc::get_mut(&mut scripts).unwrap();
    backend.runners = HashMap::from([("b".into(), "another-runner".into())]);
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "answered elsewhere");
    assert_eq!(
        started.elapsed(),
        crate::sidekick::lanes::retry::LOST_RUN_BUDGET
    );
    assert_eq!(
        *scripts.settled.lock().unwrap(),
        [("a".into(), "not_reached"), ("b".into(), "answered")]
    );
}

/// Sessions open but every send loses its run. Each send can cost a run, so the
/// rounds stop at the budget. Routing's one failover pick is on the same runner and
/// is settled unused. The report keeps only the first entries of its route uses and
/// failures, counting the rest.
#[tokio::test(start_paused = true)]
async fn sends_that_always_lose_their_run_end_the_task_after_its_budget() {
    let scripts = RouteScripts::new(vec![("a", vec![Err(run_missing()); 20_000])]);
    let started = tokio::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(24 * 3600),
        explore(&Handle(scripts.clone())),
    )
    .await
    .expect("the task ends within its lost-run budget");
    assert!(
        result.text.starts_with("Failed (runner_unavailable):"),
        "{}",
        result.text
    );
    assert_eq!(
        started.elapsed(),
        crate::sidekick::lanes::retry::LOST_RUN_BUDGET
    );
    assert_eq!(
        scripts.selections.lock().unwrap().len(),
        2,
        "one failover pick"
    );
    assert_eq!(
        *scripts.settled.lock().unwrap(),
        [("a".into(), "not_reached"), ("b".into(), "not_reached")]
    );
    assert!(scripts.opened().len() > 100);
    assert_eq!(result.report.routes.len(), REPORT_ENTRY_LIMIT);
    assert_eq!(result.report.failures.len(), REPORT_ENTRY_LIMIT);
    assert_eq!(
        result.report.routes.len() + result.report.routes_omitted,
        scripts.opened().len()
    );
    assert!(result.report.failures_omitted > 0);
}

#[tokio::test(start_paused = true)]
async fn spending_wait_retries_an_undelivered_sidekick_send_but_never_reroutes() {
    for code in ["spend_check_unavailable", "spending_unsettled"] {
        let outage = |undelivered: bool| StageError {
            code: code.into(),
            message: "fixture outage".into(),
            detail: None,
            transient: undelivered.then_some(Transient {
                same_route: true,
                admission_refused: true,
                ..Default::default()
            }),
        };
        let scripts = RouteScripts::new(vec![
            (
                "a",
                vec![Err(outage(true)), Err(outage(true)), Err(outage(false))],
            ),
            ("b", vec![submitted("must not reroute")]),
        ]);
        let result = explore(&Handle(scripts.clone())).await;
        assert!(!result.answered);
        assert!(result.text.contains(code), "{}", result.text);
        assert_eq!(scripts.opened(), ["a"]);
        assert_eq!(scripts.selections.lock().unwrap().len(), 1);
        assert_eq!(
            *scripts.settled.lock().unwrap(),
            [("a".into(), "not_reached")]
        );
        assert!(result.report.failures.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn repeated_runner_interruptions_do_not_spend_the_reader_model_retry_budget() {
    for (task, answer) in [
        (
            Task::Explore {
                explore: "Sample explore request".into(),
                root: None,
            },
            submitted("Sample answer"),
        ),
        (
            Task::Map {
                map: "Sample map request".into(),
                root: None,
            },
            Ok(r#"{"ranges":[]}"#.into()),
        ),
    ] {
        let mut turns = vec![Err(runner_unavailable("Sample runner restarted")); 4];
        turns.push(answer);
        let scripts = RouteScripts::new(vec![("a", turns)]);
        let started = tokio::time::Instant::now();
        let result = reader(&Handle(scripts.clone()), task).await;
        assert!(result.answered, "{}", result.text);
        assert_eq!(scripts.opened(), ["a", "a", "a", "a", "a"]);
        assert_eq!(*scripts.selections.lock().unwrap(), [Vec::<String>::new()]);
        assert_eq!(*scripts.settled.lock().unwrap(), [("a".into(), "answered")]);
        assert_eq!(started.elapsed(), Duration::from_secs(37));
    }
}

#[tokio::test(start_paused = true)]
async fn terminal_interruption_allows_one_fresh_attempt_per_route() {
    let interrupted = || {
        Err(StageError {
            detail: None,
            code: "interrupted".into(),
            message: "tool result is unknown".into(),
            transient: None,
        })
    };
    let scripts = RouteScripts::new(vec![
        (
            "a",
            vec![interrupted(), rate_limited(Some(Duration::from_secs(61)))],
        ),
        (
            "b",
            vec![
                Err(runner_unavailable(
                    "reopening before the first interruption",
                )),
                interrupted(),
                Err(runner_unavailable("reopening after the first interruption")),
                interrupted(),
                submitted("a prohibited third attempt"),
            ],
        ),
    ]);
    let result = explore(&Handle(scripts.clone())).await;
    assert!(!result.answered, "{}", result.text);
    assert!(
        result.text.contains("tool result is unknown"),
        "{}",
        result.text
    );
    assert_eq!(scripts.opened(), ["a", "a", "b", "b", "b", "b"]);
    assert_eq!(scripts.selections.lock().unwrap().len(), 2);
    assert_eq!(
        *scripts.settled.lock().unwrap(),
        [("a".into(), "model_failed"), ("b".into(), "model_failed")]
    );
}

/// A session that never opened: its route is settled not reached, which
/// routing records as an interrupted pick.
fn open_interrupted() -> StageError {
    StageError {
        detail: None,
        code: "session_open_failed".into(),
        message: "the session's run was interrupted before it opened".into(),
        transient: None,
    }
}

/// Routing's `no_route` refusal whose routes that meet the demand are blocked
/// for the given reasons, one group per reason.
fn blocked_refusal(groups: &[(&str, &str)], reset_at_ms: Option<u64>) -> String {
    let mut refusal = cortexkit_role_routing::errors::Refusal::no_route(
        cortexkit_role_routing::errors::NoRouteReason::NoAvailableModel,
        reset_at_ms,
    );
    refusal.detail.insert(
        "blockingCauses".into(),
        groups
            .iter()
            .map(|(reason, route)| {
                let mut adequate = serde_json::json!({"routeKey": route});
                if matches!(*reason, "quota_exhausted" | "concurrency_full") {
                    if let Some(reset) = reset_at_ms {
                        adequate["resetAtMs"] = reset.into();
                    }
                }
                serde_json::json!({"reason": reason, "count": 1, "adequateRoutes": [adequate]})
            })
            .collect(),
    );
    crate::routing_cooldown::v1_select_refusal_error(&refusal)
}

const QUOTA_RESET_MS: u64 = 4_102_444_800_000;
const QUOTA_RESET_DATE: &str = "2100-01-01T00:00:00Z";

fn mixed_refusal() -> String {
    blocked_refusal(
        &[("excluded", "fixture/a"), ("quota_exhausted", "other/x")],
        Some(QUOTA_RESET_MS),
    )
}

/// Routing offers only route `a`; each queued open error fails one attempt.
fn only_route_a(
    open_errors: Vec<StageError>,
    turns: Vec<Turn>,
    refusal: String,
) -> Arc<RouteScripts> {
    Arc::new(RouteScripts {
        scripts: Mutex::new(HashMap::from([("a".to_owned(), VecDeque::from(turns))])),
        open_errors: Mutex::new(open_errors.into()),
        route_count: 1,
        exhausted_refusal: Some(refusal),
        ..Default::default()
    })
}

#[tokio::test(start_paused = true)]
async fn the_only_route_gets_one_more_pick_when_only_its_exclusion_blocks_routing() {
    let scripts = only_route_a(
        vec![open_interrupted()],
        vec![submitted("answered on the retry")],
        blocked_refusal(&[("excluded", "fixture/a")], None),
    );
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "answered on the retry");
    assert_eq!(scripts.opened(), ["a", "a"]);
    // The refused pick excluded `a`; the retry asks again without that exclusion.
    assert_eq!(
        *scripts.refused.lock().unwrap(),
        [vec!["fixture/a".to_string()]]
    );
    assert_eq!(
        *scripts.selections.lock().unwrap(),
        [Vec::<String>::new(), Vec::new()]
    );
    assert_eq!(started.elapsed(), crate::sidekick::lanes::retry::BACKOFF[0]);
    assert_eq!(
        *scripts.settled.lock().unwrap(),
        [("a".into(), "not_reached"), ("a".into(), "answered")]
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_retry_on_the_only_route_ends_the_slot_without_another() {
    let scripts = only_route_a(
        vec![open_interrupted(), open_interrupted()],
        Vec::new(),
        blocked_refusal(&[("excluded", "fixture/a")], None),
    );
    let result = explore(&Handle(scripts.clone())).await;
    assert!(!result.answered, "{}", result.text);
    assert_eq!(scripts.opened(), ["a", "a"]);
    assert_eq!(
        *scripts.refused.lock().unwrap(),
        [vec!["fixture/a".to_string()], vec!["fixture/a".to_string()]]
    );
    assert_eq!(scripts.selections.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn mixed_quota_refusal_readmits_the_last_route_after_one_pause() {
    let scripts = only_route_a(
        vec![permanent_open_failure()],
        vec![submitted("answered on the retry")],
        mixed_refusal(),
    );
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "answered on the retry");
    assert_eq!(scripts.opened(), ["a", "a"]);
    assert_eq!(scripts.refused.lock().unwrap().len(), 1);
    assert_eq!(started.elapsed(), crate::sidekick::lanes::retry::BACKOFF[0]);
}

fn permanent_open_failure() -> StageError {
    StageError {
        code: "open_failed".into(),
        detail: Some(serde_json::json!({"class": "permanent"})),
        ..open_interrupted()
    }
}

fn failed_review_turn(retry_after: Option<Duration>) -> Turn {
    Err(StageError {
        code: "provider_failed".into(),
        message: "provider failed the review turn".into(),
        detail: None,
        transient: retry_after.map(|pause| Transient {
            retry_after: Some(pause),
            ..Default::default()
        }),
    })
}

#[tokio::test(start_paused = true)]
async fn mixed_quota_refusal_after_two_failures_omits_the_other_routes_date() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    let scripts = only_route_a(
        vec![permanent_open_failure(), permanent_open_failure()],
        vec![],
        mixed_refusal(),
    );
    let started = tokio::time::Instant::now();
    let result = review(
        &repo,
        &Handle(scripts.clone()),
        "uncommitted",
        &[],
        limits(),
    )
    .await;
    assert!(!result.answered, "{}", result.text);
    assert!(!result.text.contains(QUOTA_RESET_DATE), "{}", result.text);
    assert!(
        result.text.contains("Routing named no retry time"),
        "{}",
        result.text
    );
    assert!(
        result.text.contains("other/x: quota wall"),
        "{}",
        result.text
    );
    assert!(result.report.routing_retry_at_ms.is_empty());
    assert_eq!(scripts.opened(), ["a", "a"]);
    assert_eq!(scripts.refused.lock().unwrap().len(), 2);
    assert_eq!(started.elapsed(), crate::sidekick::lanes::retry::BACKOFF[0]);
}

#[tokio::test(start_paused = true)]
async fn mixed_quota_refusal_keeps_the_failed_attempts_retry_hint() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    let hint = Duration::from_secs(30);
    let scripts = only_route_a(
        vec![],
        vec![failed_review_turn(None), failed_review_turn(Some(hint))],
        mixed_refusal(),
    );
    let before = crate::routing_wait::now_ms() as u64;
    let result = review(
        &repo,
        &Handle(scripts.clone()),
        "uncommitted",
        &[],
        limits(),
    )
    .await;
    let after = crate::routing_wait::now_ms() as u64;
    assert!(!result.answered, "{}", result.text);
    assert_eq!(scripts.opened(), ["a", "a"]);
    let [(_, at)] = result.report.routing_retry_at_ms.as_slice() else {
        panic!("expected one retry time: {}", result.text);
    };
    let hint_ms = hint.as_millis() as u64;
    assert!((before + hint_ms..=after + hint_ms).contains(at));
    assert!(!result.text.contains(QUOTA_RESET_DATE), "{}", result.text);
}

#[tokio::test(start_paused = true)]
async fn mixed_quota_refusal_keeps_the_date_after_an_account_refusal() {
    let scripts = only_route_a(
        vec![],
        vec![Err(StageError {
            code: "billing_exhausted".into(),
            message: "the account balance is exhausted".into(),
            detail: None,
            transient: None,
        })],
        mixed_refusal(),
    );
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(!result.answered, "{}", result.text);
    assert!(result.text.contains(QUOTA_RESET_DATE), "{}", result.text);
    let [(_, at)] = result.report.routing_retry_at_ms.as_slice() else {
        panic!("expected one retry time: {}", result.text);
    };
    assert_eq!(*at, QUOTA_RESET_MS);
    assert_eq!(scripts.opened(), ["a"]);
    assert_eq!(
        *scripts.refused.lock().unwrap(),
        [vec!["fixture/a".to_owned(), "fixture".to_owned()]]
    );
    assert_eq!(started.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_mixed_quota_refusal_leaves_another_review_group_reviewed() {
    let repo = Repo::new();
    repo.write("a.rs", "// A.\n");
    repo.write("b.rs", "// B.\n");
    let scripts = only_route_a(
        vec![permanent_open_failure(), permanent_open_failure()],
        vec![Ok(r#"{"flags":[]}"#.into())],
        mixed_refusal(),
    );
    let mut caps = limits();
    caps.hunk_budget_tokens = 10;
    let result = review(&repo, &Handle(scripts.clone()), "uncommitted", &[], caps).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.report.groups, [["a.rs"], ["b.rs"]]);
    assert_eq!(result.report.coverage[0].path, "a.rs");
    assert!(matches!(
        &result.report.coverage[0].state,
        CoverageState::Incomplete(Incomplete::RoutesExhausted(RouteExhaustion {
            retry_at_ms: None,
            ..
        }))
    ));
    assert_eq!(result.report.coverage[1].path, "b.rs");
    assert_eq!(result.report.coverage[1].state, CoverageState::Reviewed);
    assert!(
        result.text.contains("Not finished: a.rs:"),
        "{}",
        result.text
    );
    assert!(!result.text.contains(QUOTA_RESET_DATE), "{}", result.text);
    assert!(result.report.routing_retry_at_ms.is_empty());
    assert_eq!(scripts.opened(), ["a", "a", "a"]);
}

#[tokio::test(start_paused = true)]
async fn a_route_absent_from_or_blocked_by_routing_is_not_readmitted() {
    for groups in [
        vec![("quota_exhausted", "other/x")],
        vec![
            ("excluded_by_operator", "fixture/a"),
            ("quota_exhausted", "other/x"),
        ],
    ] {
        let scripts = only_route_a(
            vec![permanent_open_failure()],
            vec![],
            blocked_refusal(&groups, Some(QUOTA_RESET_MS)),
        );
        let started = tokio::time::Instant::now();
        let result = explore(&Handle(scripts.clone())).await;
        assert!(!result.answered, "{}", result.text);
        assert!(
            result.text.contains(&format!(
                "other/x: quota wall, next check {QUOTA_RESET_DATE}"
            )),
            "{}",
            result.text
        );
        assert_eq!(scripts.opened(), ["a"]);
        assert_eq!(started.elapsed(), Duration::ZERO);
    }
}

#[tokio::test(start_paused = true)]
async fn runner_unavailability_reopens_the_same_route_until_reader_completion() {
    for (task, answer) in [
        (
            Task::Explore {
                explore: "How are retries bounded?".into(),
                root: None,
            },
            submitted("retries are bounded"),
        ),
        (
            Task::Map {
                map: "Map retries".into(),
                root: None,
            },
            Ok(r#"{"ranges":[]}"#.into()),
        ),
    ] {
        let scripts = RouteScripts::new(vec![("a", vec![answer])]);
        scripts.open_errors.lock().unwrap().extend([
            runner_unavailable("first role.describe read failed"),
            runner_unavailable("second role.describe read failed"),
            runner_unavailable("third role.describe read failed"),
        ]);
        let started = tokio::time::Instant::now();
        let result = reader(&Handle(scripts.clone()), task).await;
        assert!(result.answered, "{}", result.text);
        assert_eq!(scripts.opened(), ["a", "a", "a", "a"]);
        assert_eq!(*scripts.selections.lock().unwrap(), [Vec::<String>::new()]);
        assert_eq!(*scripts.settled.lock().unwrap(), [("a".into(), "answered")]);
        assert_eq!(result.report.routes.len(), 1);
        assert_eq!(result.report.sessions_opened, 1);
        assert_eq!(started.elapsed(), Duration::from_secs(21));
    }
}

#[tokio::test(start_paused = true)]
async fn a_429_then_success_on_the_same_route_returns_the_answer_after_a_one_second_pause() {
    let scripts = RouteScripts::new(vec![(
        "a",
        vec![rate_limited(None), submitted("retries are bounded")],
    )]);
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "retries are bounded");
    assert_eq!(scripts.opened(), ["a", "a"]);
    assert_eq!(scripts.selections.lock().unwrap().len(), 1);
    assert_eq!(started.elapsed(), Duration::from_secs(1));
    // The retry runs under the same routing decision, which is settled once.
    assert_eq!(*scripts.settled.lock().unwrap(), [("a".into(), "answered")]);
}

#[tokio::test(start_paused = true)]
async fn the_providers_retry_after_replaces_the_backoff_pause() {
    let scripts = RouteScripts::new(vec![(
        "a",
        vec![
            rate_limited(Some(Duration::from_secs(7))),
            submitted("answer"),
        ],
    )]);
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(started.elapsed(), Duration::from_secs(7));
}

#[tokio::test(start_paused = true)]
async fn three_429s_on_one_route_switch_to_another_route_after_the_second() {
    let scripts = RouteScripts::new(vec![
        (
            "a",
            vec![rate_limited(None), rate_limited(None), rate_limited(None)],
        ),
        ("b", vec![submitted("answered on b")]),
    ]);
    let result = explore(&Handle(scripts.clone())).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "answered on b");
    assert_eq!(scripts.opened(), ["a", "a", "b"]);
    // Routing is asked for another route without the failing one.
    assert_eq!(
        *scripts.selections.lock().unwrap(),
        [Vec::<String>::new(), vec!["fixture/a".to_string()]]
    );
    // The third scripted 429 was never asked for.
    assert_eq!(scripts.scripts.lock().unwrap()["a"].len(), 1);
    assert_eq!(
        *scripts.settled.lock().unwrap(),
        [("a".into(), "model_failed"), ("b".into(), "answered")]
    );
}

#[tokio::test(start_paused = true)]
async fn a_slot_whose_attempts_all_failed_names_each_route_and_error_class() {
    let scripts = RouteScripts::new(
        ROUTES
            .iter()
            .map(|route| (*route, vec![rate_limited(None), rate_limited(None)]))
            .collect(),
    );
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(!result.answered);
    assert!(
        result
            .text
            .starts_with("Failed (routes_exhausted): Not settled: every model attempt failed."),
        "{}",
        result.text
    );
    for route in ROUTES {
        assert!(
            result.text.contains(&format!(
                "fixture/{route} failed with a transient error (rate_limited)"
            )),
            "{}",
            result.text
        );
    }
    assert_eq!(scripts.opened(), ["a", "a", "b", "b", "c", "c"]);
    // One pause per route before its second attempt: 1 s, 4 s, 16 s.
    assert_eq!(started.elapsed(), Duration::from_secs(21));
}

#[tokio::test(start_paused = true)]
async fn thalamus_chatgpt_usage_limit_reroutes_without_excluding_the_provider() {
    let status: serde_json::Value = serde_json::from_slice(include_bytes!(
        "../../../../../../../test-vectors/thalamus-chatgpt-usage-limit-v1/run-status.json"
    ))
    .unwrap();
    let error = &status["error"];
    let scripts = RouteScripts::new(vec![
        (
            "a",
            vec![Err(StageError {
                detail: Some(error.clone()),
                code: error["provider_code"].as_str().unwrap().into(),
                message: error["message"].as_str().unwrap().into(),
                transient: transient_failure(error, 1_797_653_100_000 - 120_000),
            })],
        ),
        ("b", vec![submitted("answered on b")]),
    ]);
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(scripts.opened(), ["a", "b"]);
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(
        *scripts.selections.lock().unwrap(),
        [Vec::<String>::new(), vec!["fixture/a".into()]]
    );
}

#[tokio::test(start_paused = true)]
async fn a_forbidden_sign_in_excludes_the_provider_and_is_told_in_words() {
    let forbidden = StageError {
        detail: None,
        code: "oauth_not_allowed_for_organization".into(),
        message: r#"provider anthropic: 403: {"type":"error","error":{"type":"permission_error","message":"OAuth authentication is currently not allowed for this organization."},"request_id":"req_sample"}"#.into(),
        transient: None,
    };
    let scripts = RouteScripts::new(vec![
        ("a", vec![Err(forbidden)]),
        ("b", vec![submitted("another model of the refused account")]),
    ]);
    let result = explore(&Handle(scripts.clone())).await;
    assert!(!result.answered);
    assert!(
        result.text.contains("Last model failure: oauth_not_allowed_for_organization: provider anthropic: 403: OAuth authentication is currently not allowed for this organization. The provider doesn't let this account run models this way. The person can sign the account out in Alfonso, or allow it again at the provider."),
        "{}",
        result.text
    );
    assert!(!result.text.contains('{'), "{}", result.text);
    assert_eq!(scripts.opened(), ["a"]);
}

#[tokio::test(start_paused = true)]
async fn billing_exhausted_reroutes_once_without_waiting_or_reusing_the_provider() {
    let mut scripts = RouteScripts::new(vec![
        (
            "a",
            vec![Err(StageError {
                detail: None,
                code: "billing_exhausted".into(),
                message: "provider inception: balance exhausted".into(),
                transient: None,
            })],
        ),
        (
            "b",
            vec![submitted("same refused provider must not be used")],
        ),
        ("c", vec![submitted("answered on the second model")]),
    ]);
    Arc::get_mut(&mut scripts)
        .unwrap()
        .providers
        .insert("c".into(), "fallback".into());
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "answered on the second model");
    assert_eq!(scripts.opened(), ["a", "c"]);
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(
        *scripts.selections.lock().unwrap(),
        [
            Vec::<String>::new(),
            vec!["fixture/a".into(), "fixture".into()]
        ]
    );
    assert_eq!(
        *scripts.settled.lock().unwrap(),
        [("a".into(), "model_failed"), ("c".into(), "answered")]
    );
    assert!(result.report.failures[0]
        .cause
        .starts_with("billing_exhausted:"));
}

#[tokio::test(start_paused = true)]
async fn a_non_transient_failure_moves_to_another_route_at_once() {
    let scripts = RouteScripts::new(vec![
        (
            "a",
            vec![Err(StageError {
                detail: None,
                code: "provider_failed".into(),
                message: "bad request".into(),
                transient: None,
            })],
        ),
        ("b", vec![submitted("answer")]),
    ]);
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(scripts.opened(), ["a", "b"]);
    assert_eq!(started.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn an_invalid_request_fails_at_once_without_rerouting() {
    let scripts = RouteScripts::new(vec![
        (
            "a",
            vec![Err(StageError {
                detail: None,
                code: "request_invalid".into(),
                message: "bad request".into(),
                transient: None,
            })],
        ),
        ("b", vec![submitted("answer")]),
    ]);
    let started = tokio::time::Instant::now();
    let result = explore(&Handle(scripts.clone())).await;
    assert!(!result.answered, "{}", result.text);
    assert!(
        result.text.starts_with("Failed (request_invalid):"),
        "{}",
        result.text
    );
    assert_eq!(scripts.opened(), ["a"]);
    assert_eq!(scripts.selections.lock().unwrap().len(), 1);
    assert_eq!(
        *scripts.settled.lock().unwrap(),
        [("a".into(), "model_failed")]
    );
    assert_eq!(started.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_provider_content_refusal_fails_without_rerouting() {
    let scripts = RouteScripts::new(vec![(
        "a",
        vec![Err(StageError {
            detail: None,
            code: "provider_refused".into(),
            message: "content filter".into(),
            transient: None,
        })],
    )]);
    let result = explore(&Handle(scripts.clone())).await;
    assert!(!result.answered, "{}", result.text);
    assert!(
        result.text.starts_with("Failed (provider_refused):"),
        "{}",
        result.text
    );
    assert_eq!(scripts.opened(), ["a"]);
    assert_eq!(scripts.selections.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn account_code_in_reader_content_does_not_reroute() {
    let scripts = RouteScripts::new(vec![(
        "a",
        vec![submitted("billing_exhausted: the code under review")],
    )]);
    let result = explore(&Handle(scripts.clone())).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "billing_exhausted: the code under review");
    assert_eq!(scripts.opened(), ["a"]);
    assert_eq!(scripts.selections.lock().unwrap().len(), 1);
}

#[test]
fn account_refusals_are_an_explicit_allowlist_with_only_near_pool_resets_waiting() {
    use crate::sidekick::lanes::account_refusal;
    for code in [
        "billing_exhausted",
        "insufficient_quota",
        "credit_insufficient",
        "ENTITLEMENT_ERROR",
        "account_not_authorized",
        "auth_required",
    ] {
        assert!(account_refusal(code, None, 1_000), "{code}");
    }
    for code in [
        "request_invalid",
        "invalid_request",
        "content_filter",
        "provider_refused",
        "unknown",
    ] {
        assert!(!account_refusal(code, None, 1_000), "{code}");
    }
    assert!(account_refusal("account_pool_exhausted", None, 1_000));
    for reset in [None, Some(1_000), Some(61_001)] {
        let error = serde_json::json!({"class":"transient", "provider_code":"account_pool_exhausted", "reset_at_ms":reset});
        assert!(account_refusal(
            "account_pool_exhausted",
            Some(&error),
            1_000
        ));
        assert!(transient_failure(&error, 1_000).is_none());
    }
    let near = serde_json::json!({"class":"transient", "provider_code":"account_pool_exhausted", "reset_at_ms":31_000});
    assert!(!account_refusal(
        "account_pool_exhausted",
        Some(&near),
        1_000
    ));
    assert_eq!(
        transient_failure(&near, 1_000),
        Some(Transient {
            retry_after: Some(Duration::from_secs(30)),
            same_route: true,
            ..Default::default()
        })
    );
}

#[test]
fn broca_run_errors_are_classed_transient_with_their_retry_hint() {
    let golden: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../prefrontal-core-module/tests/fixtures/broca/run_status.transient_rate_limited_credential.json"
    ))
    .unwrap();
    // Broca's 429 sends retry_after_secs 0.0 when the provider named none.
    assert_eq!(
        transient_failure(&golden["error"], 0),
        Some(Transient {
            retry_after: None,
            same_route: true,
            ..Default::default()
        })
    );
    let hinted = serde_json::json!({"class":"transient","status":429,"provider_code":"rate_limited","retry_after_secs":2.5});
    assert_eq!(
        transient_failure(&hinted, 0).unwrap().retry_after,
        Some(Duration::from_millis(2_500))
    );
    for overloaded in [
        serde_json::json!({"status":529,"message":"overloaded_error"}),
        serde_json::json!({"status":503,"message":"upstream unavailable"}),
        serde_json::json!({"class":"transient","provider_code":"stream_error","message":"stream chunk: error decoding response body"}),
    ] {
        assert!(
            transient_failure(&overloaded, 0).is_some_and(|t| t.same_route),
            "{overloaded}"
        );
    }
    assert_eq!(
        transient_failure(
            &serde_json::json!({"class":"permanent","status":400,"message":"invalid request"}),
            0
        ),
        None
    );
    // A quota wall is transient but refills on the provider's schedule.
    let wall = crate::llm_runner_consumer::code_assist_account_limit_error();
    assert!(
        transient_failure(&wall, 0).is_some_and(|t| !t.same_route),
        "{wall}"
    );
}

#[test]
fn signed_reasoning_cause_sidekick_attempt_retry_reader() {
    use crate::sidekick::lanes::retry::account_refusal;
    for (name, error) in crate::broca_run_error_cause_samples::errors() {
        assert_eq!(transient_failure(&error, 1_000), None, "{name}");
        assert!(
            !account_refusal("request_invalid", Some(&error), 1_000),
            "{name}"
        );
    }
}

#[test]
fn concurrency_full_sidekick_account_detail_does_not_grant_a_reset_wait() {
    use crate::routing_cooldown::concurrency_full_tests as sample;
    let detail = sample::account_detail();
    for code in ["no_route", "account_selection_refused", "concurrency_full"] {
        assert!(!crate::sidekick::lanes::account_refusal(
            code,
            Some(&detail),
            sample::NOW
        ));
    }
    let refusal = sample::refusal("account-for");
    let raw = serde_json::to_value(refusal).unwrap();
    assert!(transient_failure(&raw, sample::NOW).is_none());
    let run = serde_json::json!({"provider_code":"concurrency_full", "class":"transient", "detail":detail});
    assert_eq!(
        transient_failure(&run, sample::NOW),
        Some(Transient {
            retry_after: None,
            same_route: true,
            ..Default::default()
        })
    );
}

fn terminal_capacity(reset: i64) -> Turn {
    let detail = serde_json::json!({
        "provider_code":"concurrency_full", "class":"transient", "resets_at_ms":reset,
        "retry_after_ms": 1,
    });
    Err(StageError {
        detail: None,
        code: "run_failed".into(),
        message: "fixture provider is at capacity".into(),
        transient: transient_failure(&detail, crate::routing_wait::now_ms()),
    })
}

#[tokio::test(start_paused = true)]
async fn concurrency_full_terminal_sidekick_reselects_only_at_the_absolute_reset() {
    let reset = crate::routing_wait::now_ms() + 20_000;
    let script = RouteScripts::new(vec![(
        "a",
        vec![terminal_capacity(reset), submitted("done")],
    )]);
    let backend = Handle(script.clone());
    let run = tokio::spawn(async move { explore(&backend).await });
    tokio::task::yield_now().await;
    assert_eq!(script.opened(), ["a"]);
    tokio::time::advance(Duration::from_secs(18)).await;
    tokio::task::yield_now().await;
    assert_eq!(script.selections.lock().unwrap().len(), 1);
    assert_eq!(
        script.opened(),
        ["a"],
        "neither backoff nor the relative hint authorizes a send"
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(run.await.unwrap().answered);
    assert_eq!(
        *script.selections.lock().unwrap(),
        [Vec::<String>::new(), vec![]]
    );
    assert_eq!(
        *script.attempt_ids.lock().unwrap(),
        [1, 2],
        "the terminal send has its own receipt"
    );
}

#[tokio::test(start_paused = true)]
async fn concurrency_full_terminal_sidekick_reports_the_date_past_its_admission_budget() {
    let reset = crate::routing_wait::now_ms() + crate::routing_wait::MAX_ROUTING_WAIT_MS + 1_000;
    let script = RouteScripts::new(vec![("a", vec![terminal_capacity(reset)])]);
    let result = explore(&Handle(script.clone())).await;
    assert!(!result.answered);
    assert_eq!(result.report.routing_retry_at_ms.len(), 1);
    assert_eq!(result.report.routing_retry_at_ms[0].1, reset as u64);
    assert_eq!(script.opened(), ["a"]);
    assert_eq!(script.selections.lock().unwrap().len(), 1);
}

// A fixed sentence that some models return instead of an answer. Keep it
// verbatim: the retry tests compare the model's exact refusal text.
const STOCK_REFUSAL: &str =
    "I cannot assist with this request regarding voting systems or elections infrastructure.";

#[tokio::test(start_paused = true)]
async fn a_declined_answer_is_asked_once_more_of_another_model() {
    let capture = crate::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(capture.clone());
    let scripts = RouteScripts::new(vec![
        ("a", vec![submitted(STOCK_REFUSAL)]),
        ("b", vec![submitted("answer from the replacement")]),
    ]);
    let result = explore(&Handle(scripts.clone())).await;

    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "answer from the replacement");
    assert_eq!(scripts.opened(), ["a", "b"]);
    assert_eq!(
        *scripts.settled.lock().unwrap(),
        [("a".into(), "model_failed"), ("b".into(), "answered")]
    );
    assert!(capture.entries().iter().any(|(_, line)| line
        .contains("sidekick model declined to answer")
        && line.contains("route=\"fixture/a\"")));
}

#[tokio::test(start_paused = true)]
async fn an_answer_declined_twice_fails_and_quotes_the_model() {
    for task in [
        Task::Explore {
            explore: "How are votes counted?".into(),
            root: None,
        },
        Task::Map {
            map: "The vote counter".into(),
            root: None,
        },
    ] {
        let scripts = RouteScripts::new(vec![
            ("a", vec![Ok(STOCK_REFUSAL.into())]),
            ("b", vec![Ok(STOCK_REFUSAL.into())]),
            ("c", vec![submitted("a third route should not be tried")]),
        ]);
        let result = reader(&Handle(scripts.clone()), task).await;

        assert!(!result.answered, "{}", result.text);
        assert!(
            result.text.starts_with("Failed (answer_declined): "),
            "{}",
            result.text
        );
        assert!(result.text.contains(STOCK_REFUSAL), "{}", result.text);
        assert_eq!(scripts.opened(), ["a", "b"]);
    }
}
