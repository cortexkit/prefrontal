//! A send the runner refuses before starting a run, because routing's
//! concurrency cap is full, waits the time the refusal names and goes again on
//! the same session; the request's send gate keeps its sends within what
//! routing admits.

use super::*;
use std::sync::{Arc, Mutex};

use crate::sidekick::lanes::{gate, transient_failure};

const RETRY_AFTER: Duration = Duration::from_secs(30);

/// The runner's refusal of a send for a full concurrency cap, as the lane
/// receives it: routing's `no_route` with reason `concurrency_full`, retryable
/// after [`RETRY_AFTER`].
fn refused_for_capacity() -> StageError {
    let detail = serde_json::json!({
        "routing_code": "no_route",
        "class": "transient",
        "retry_after_secs": RETRY_AFTER.as_secs_f64(),
        "routing_detail": {"reason": "concurrency_full"},
    });
    let mut transient = transient_failure(&detail, crate::routing_wait::now_ms())
        .expect("a transient refusal with a retry time");
    transient.admission_refused = true;
    StageError {
        detail: Some(detail),
        code: "account_selection_refused".into(),
        message: "the routing module refused to choose a provider account for this send (no_route); retry after 30 s".into(),
        transient: Some(transient),
    }
}

fn answer() -> Result<String, StageError> {
    Ok(serde_json::json!({"answer": "done"}).to_string())
}

fn route() -> RouteChoice {
    RouteChoice {
        spend: Default::default(),
        decision_expires_at_ms: None,
        runner: None,
        account_route: None,
        service_tier: None,
        model: ResearchModel {
            provider: "fixture".into(),
            model: "only".into(),
            variant: None,
        },
        family: None,
        decision_id: None,
    }
}

async fn explore_at(backend: &impl LaneBackend, position: usize, root: &Path) -> TaskResult {
    execute_task(
        backend,
        TaskContext {
            position,
            task: Task::Explore {
                explore: "How are retries bounded?".into(),
                root: None,
            },
            binding: root.to_path_buf(),
            limits: limits(),
        },
    )
    .await
}

/// Routing offers one model, and each send on it takes the next scripted turn.
#[derive(Default)]
struct OneModel {
    turns: Mutex<std::collections::VecDeque<Result<String, StageError>>>,
    selections: Mutex<Vec<Vec<String>>>,
    sessions: AtomicUsize,
    sends: AtomicUsize,
    waits: Arc<Mutex<Vec<(i64, String)>>>,
    settled: Mutex<Vec<&'static str>>,
}

struct OneModelSession(Arc<OneModel>);

#[async_trait]
impl LaneSession for OneModelSession {
    async fn send(&mut self, _: String) -> Result<String, StageError> {
        self.0.sends.fetch_add(1, Ordering::SeqCst);
        self.0.turns.lock().unwrap().pop_front().expect("a turn")
    }

    fn note_admission_wait(&mut self, retry_at_ms: i64, reason: &str) {
        self.0
            .waits
            .lock()
            .unwrap()
            .push((retry_at_ms, reason.to_owned()));
    }
}

struct OneModelHandle(Arc<OneModel>);

#[async_trait]
impl LaneBackend for OneModelHandle {
    async fn select_route(&self, _: Slot, excluded: Vec<String>) -> Result<RouteChoice, String> {
        let mut selections = self.0.selections.lock().unwrap();
        selections.push(excluded.clone());
        if excluded.is_empty() {
            Ok(route())
        } else {
            Err("routing offers no other model".into())
        }
    }
    fn settle_route(&self, _: &RouteChoice, settlement: RouteSettlement) {
        self.0.settled.lock().unwrap().push(match settlement {
            RouteSettlement::Answered => "answered",
            RouteSettlement::ModelFailed(_) => "model_failed",
            RouteSettlement::NotReached(_) => "not_reached",
        });
    }
    async fn open_session(&self, _: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        self.0.sessions.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(OneModelSession(self.0.clone())))
    }
    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        Vec::new()
    }
    async fn run_task(&self, context: TaskContext) -> TaskResult {
        execute_task(self, context).await
    }
}

#[tokio::test(start_paused = true)]
async fn admission_refusals_are_waited_out_and_resent_on_the_same_session() {
    let scratch = ScratchDir::new("sidekick-admission-wait");
    let model = Arc::new(OneModel {
        turns: Mutex::new(
            [
                Err(refused_for_capacity()),
                Err(refused_for_capacity()),
                answer(),
            ]
            .into(),
        ),
        ..OneModel::default()
    });
    let started = tokio::time::Instant::now();
    let result = explore_at(&OneModelHandle(model.clone()), 1, scratch.path()).await;

    assert!(result.answered, "{}", result.text);
    assert_eq!(result.text, "done");
    assert!(!result.text.contains("Failed"), "{}", result.text);
    assert_eq!(started.elapsed(), RETRY_AFTER * 2);
    // One session carried all three sends; the slot asked routing once for
    // another model and, offered none, kept its route.
    assert_eq!(model.sessions.load(Ordering::SeqCst), 1);
    assert_eq!(result.report.sessions_opened, 1);
    assert_eq!(model.sends.load(Ordering::SeqCst), 3);
    assert_eq!(
        *model.selections.lock().unwrap(),
        [vec![], vec![String::from("fixture/only")]]
    );
    assert_eq!(*model.settled.lock().unwrap(), ["answered"]);
    let waits = model.waits.lock().unwrap();
    assert_eq!(waits.len(), 2);
    assert!(waits.iter().all(|(_, reason)| reason == "concurrency_full"));
}

/// How many sends the fake runner holds right now, and what it has seen.
#[derive(Default)]
struct Runner {
    /// Sends inside the runner: running, or queued until refused.
    in_send: usize,
    running: usize,
    answers: usize,
    refusals: usize,
    /// Set by a refusal, cleared by an answer: while set, routing's last
    /// word is that the cap is full and nothing has finished since.
    cap_full: bool,
    /// The most sends inside the runner at once among those that started
    /// while `cap_full` was set.
    peak_while_full: usize,
}

/// A runner whose routing admits `CAP` runs at once. A send beyond that
/// queues for a second and is then refused for a full concurrency cap; an
/// admitted send runs for a minute, longer than the refusal's retry time.
struct CappedRunner(Arc<Mutex<Runner>>);

const CAP: usize = 2;

struct CappedSession(Arc<Mutex<Runner>>);

#[async_trait]
impl LaneSession for CappedSession {
    async fn send(&mut self, _: String) -> Result<String, StageError> {
        let admitted = {
            let mut runner = self.0.lock().unwrap();
            runner.in_send += 1;
            if runner.cap_full {
                runner.peak_while_full = runner.peak_while_full.max(runner.in_send);
            }
            let admitted = runner.running < CAP;
            runner.running += usize::from(admitted);
            admitted
        };
        tokio::time::sleep(if admitted {
            Duration::from_secs(60)
        } else {
            Duration::from_secs(1)
        })
        .await;
        let mut runner = self.0.lock().unwrap();
        runner.in_send -= 1;
        if admitted {
            runner.running -= 1;
            runner.answers += 1;
            runner.cap_full = false;
            answer()
        } else {
            runner.refusals += 1;
            runner.cap_full = true;
            Err(refused_for_capacity())
        }
    }
}

#[async_trait]
impl LaneBackend for CappedRunner {
    async fn select_route(&self, _: Slot, _: Vec<String>) -> Result<RouteChoice, String> {
        Ok(route())
    }
    async fn open_session(&self, _: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        Ok(Box::new(CappedSession(self.0.clone())))
    }
    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        Vec::new()
    }
    async fn run_task(&self, context: TaskContext) -> TaskResult {
        execute_task(self, context).await
    }
}

#[tokio::test(start_paused = true)]
async fn a_concurrency_full_storm_keeps_sends_within_the_shrunk_gate_and_every_task_answers() {
    let scratch = ScratchDir::new("sidekick-admission-gate");
    let runner = Arc::new(Mutex::new(Runner::default()));
    let backend = CappedRunner(runner.clone());
    let gate = Arc::new(gate::SendGate::new(MAX_TASKS));
    // Six tasks at once, as one request runs them.
    let results = gate::scoped(
        gate.clone(),
        crate::sidekick::lanes::run::ordered_tasks(
            (1..=MAX_TASKS).map(|position| explore_at(&backend, position, scratch.path())),
            |_| {},
        ),
    )
    .await;

    for result in &results {
        assert!(result.answered, "{}", result.text);
        assert!(!result.text.contains("Failed"), "{}", result.text);
    }
    let runner = runner.lock().unwrap();
    assert_eq!(runner.answers, MAX_TASKS);
    assert!(runner.refusals > 0, "the storm must refuse some sends");
    // After a refusal and before the next answer, routing admits no more than
    // the cap, and the gate lets no send through beyond it: without the gate
    // the four refused tasks all return after the retry time while two runs
    // still hold the cap, putting six sends inside the runner.
    assert!(
        runner.peak_while_full <= CAP,
        "{} sends inside the runner while its cap was full",
        runner.peak_while_full
    );
    assert_eq!(gate.limit(), MAX_TASKS, "answers grow the gate back");
}
