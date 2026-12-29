//! Held launches: what Routing is asked before one starts, and what its answer does.
//!
//! The question is asked in the background, so a slow answer holds up neither the queue's other
//! tasks nor a worker place. The answer waits here for the next pass over the queue, which uses
//! it only if nothing about the launch has changed since the question.

use crate::clock::now_ms;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::BROCA_MASON_WORKLOAD;
use crate::project_worker_slots::ProjectSlot;
use crate::routing_wait::{RoutingWait, ROUTING_OUTAGE};
use crate::task_lifecycle::work_delivery_items::QueuedTask;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_recovery_items::ProgressEdit;
use crate::task_lifecycle::work_service::WorkService;
use crate::work_run_state::worker_substrate;
use futures_util::FutureExt;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::write_ledger::store_labelled;
use serde_json::json;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore};

/// How many launches Routing is asked about at the same time.
const MAX_LAUNCH_QUESTIONS: usize = 4;

/// How long an answer keeps while the launch has no place. After that Routing is asked again,
/// because the route it chose may be full by then.
const LAUNCH_ANSWER_LIFETIME: Duration = Duration::from_secs(60);

/// How long the last question may take whose hold has no time left.
const LAST_QUESTION_MS: i64 = 30_000;

/// The questions about queued tasks that are open: asked, or answered and not used yet.
pub(super) struct LaunchAsks {
    open: Mutex<OpenAsks>,
    /// An answer came, or a pass over the queue ended.
    changed: Notify,
    places: Arc<Semaphore>,
}

impl Default for LaunchAsks {
    fn default() -> Self {
        Self {
            open: Mutex::default(),
            changed: Notify::new(),
            places: Arc::new(Semaphore::new(MAX_LAUNCH_QUESTIONS)),
        }
    }
}

#[derive(Default)]
struct OpenAsks {
    /// Questions to Routing, by task.
    launches: HashMap<String, LaunchAsk>,
    /// Projects whose settings are being fetched.
    settings: HashSet<String>,
    /// How many questions were ever asked.
    started: u64,
}

struct LaunchAsk {
    /// What the question was about. Another queue entry, another hold or other settings make
    /// the answer worthless.
    about: AskedLaunch,
    answer: Option<(Instant, RouteAnswer)>,
}

#[derive(Clone, PartialEq)]
struct AskedLaunch {
    queued: QueuedTask,
    hold: Value,
    settings: Option<Value>,
}

/// What Routing answered for a held launch.
enum RouteAnswer {
    /// The launch's parameters with the chosen model and decision.
    Chosen(Value),
    /// The parameters with Routing's evidence, and the refusal in words.
    Refused(Value, String),
    /// Routing gave no answer by the hold's deadline or to the last question. The time is here.
    DeadlinePassed(i64),
}

/// The task's fresh row, the chosen model and the routing record.
pub(super) type HeldRoute = (ManagerTaskRecord, String, String);

enum TakenAsk {
    None,
    StillAsking,
    Answered(LaunchAsk),
}

impl LaunchAsks {
    fn open(&self) -> MutexGuard<'_, OpenAsks> {
        self.open.lock().expect("launch asks poisoned")
    }

    pub(super) fn started(&self) -> u64 {
        self.open().started
    }

    /// Drop the answers for tasks that have left the queue.
    pub(super) fn keep_queued(&self, queue: &HashMap<String, QueuedTask>) {
        self.open()
            .launches
            .retain(|task_id, ask| ask.answer.is_none() || queue.contains_key(task_id));
    }

    pub(super) fn add_open(&self, tasks: &mut HashSet<String>) {
        tasks.extend(self.open().launches.keys().cloned());
    }

    /// Whether any question is open, or with `unanswered` any without its answer.
    fn any(&self, unanswered: bool) -> bool {
        let open = self.open();
        !open.settings.is_empty() || open.launches.values().any(|ask| ask.counts(unanswered))
    }

    /// The same for the settings of `project` and the questions about `tasks`.
    fn any_of(&self, project: Option<&str>, tasks: &[String], unanswered: bool) -> bool {
        let open = self.open();
        project.is_some_and(|project| open.settings.contains(project))
            || tasks.iter().any(|task_id| {
                open.launches
                    .get(task_id)
                    .is_some_and(|ask| ask.counts(unanswered))
            })
    }

    /// Wait until `done`. It is looked at again after each answer and each pass over the queue.
    pub(super) async fn wait_until(&self, done: impl Fn() -> bool) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            // Listen before looking, so a change in between is not missed.
            changed.as_mut().enable();
            if done() {
                return;
            }
            changed.await;
        }
    }

    /// A pass over the queue has ended, and tasks may have left it.
    pub(super) fn pass_ended(&self) {
        self.changed.notify_waiters();
    }

    fn take(&self, task_id: &str) -> TakenAsk {
        let mut open = self.open();
        match open.launches.get(task_id) {
            None => TakenAsk::None,
            Some(ask) if ask.answer.is_none() => TakenAsk::StillAsking,
            Some(_) => open
                .launches
                .remove(task_id)
                .map_or(TakenAsk::None, TakenAsk::Answered),
        }
    }

    fn put_back(&self, task_id: &str, ask: LaunchAsk) {
        self.open().launches.insert(task_id.to_owned(), ask);
    }
}

impl LaunchAsk {
    fn counts(&self, unanswered: bool) -> bool {
        !unanswered || self.answer.is_none()
    }
}

/// An open question to Routing. Dropping it records the answer, or forgets the question if
/// there is none, so a question that failed or was cancelled can be asked again.
struct Asking {
    asks: Arc<LaunchAsks>,
    task_id: String,
    answer: Option<RouteAnswer>,
}

impl Drop for Asking {
    fn drop(&mut self) {
        let answer = self.answer.take();
        if let Ok(mut open) = self.asks.open.lock() {
            match (answer, open.launches.get_mut(&self.task_id)) {
                (Some(answer), Some(ask)) => ask.answer = Some((Instant::now(), answer)),
                _ => {
                    open.launches.remove(&self.task_id);
                }
            }
        }
        self.asks.changed.notify_waiters();
    }
}

/// A fetch of one project's settings that is under way.
struct Fetching {
    asks: Arc<LaunchAsks>,
    project: String,
}

impl Drop for Fetching {
    fn drop(&mut self) {
        if let Ok(mut open) = self.asks.open.lock() {
            open.settings.remove(&self.project);
        }
        self.asks.changed.notify_waiters();
    }
}

/// The launch that `task` holds until a time: its stored record and when to ask again.
fn held_launch(task: &ManagerTaskRecord) -> Option<(Value, RoutingWait)> {
    let mut progress: Value = serde_json::from_str(task.progress_json.as_deref()?).ok()?;
    let hold = progress.get_mut("masonAccountLaunchWait")?.take();
    let wait = serde_json::from_value(hold["wait"].clone()).ok()?;
    Some((hold, wait))
}

/// Whether the task belongs to a paused campaign, or its campaign can't be read. A queued
/// message to a running worker is not held by its campaign here.
pub(super) fn queued_campaign_paused(
    ports: &dyn WorkPorts,
    task_id: &str,
    queued: &QueuedTask,
) -> bool {
    !queued.prompt
        && ports
            .task_campaign(task_id)
            .map(|campaign| campaign.is_some_and(|id| ports.consult_is_paused(&id)))
            .unwrap_or(true)
}

impl WorkService {
    #[cfg(any(test, feature = "test-support"))]
    pub fn age_launch_answer_for_test(&self, task_id: &str) -> bool {
        let mut open = self.launch_asks.open();
        let Some((at, _)) = open
            .launches
            .get_mut(task_id)
            .and_then(|ask| ask.answer.as_mut())
        else {
            return false;
        };
        *at -= LAUNCH_ANSWER_LIFETIME;
        true
    }

    pub(super) fn held_launch_needs_row(
        &self,
        task_id: &str,
        queued: &QueuedTask,
        now: i64,
    ) -> bool {
        {
            let open = self.launch_asks.open();
            if let Some(ask) = open.launches.get(task_id) {
                match ask.answer.as_ref() {
                    None => return false,
                    Some((_, RouteAnswer::Chosen(_))) => (),
                    Some(_) => return true,
                }
            }
        }
        self.place_in_reach(task_id, queued)
            || queued.routing_outage_deadline.is_some_and(|deadline| {
                self.awake.clock_since(
                    deadline.saturating_sub(crate::routing_wait::ROUTING_OUTAGE_LIMIT_MS),
                    now,
                ) >= deadline
            })
    }

    /// Whether an open question keeps the queued task `task_id` from starting, or with `None`
    /// whether any is open. `unanswered` counts only questions without their answer. A task that
    /// has left the queue waits for nothing.
    pub(super) fn question_holds_up(&self, task_id: Option<&str>, unanswered: bool) -> bool {
        let Some(task_id) = task_id else {
            return self.launch_asks.any(unanswered);
        };
        let queued = {
            let queue = self.queued.lock().expect("queued poisoned");
            queue.get(task_id).cloned()
        };
        let Some(queued) = queued else {
            return false;
        };
        let mut tasks = vec![task_id.to_owned()];
        if let (Some(project), Some(root)) =
            (queued.project.as_deref(), queued.project_root.as_deref())
        {
            // Earlier tasks go first only under a worker limit. While no place is free, their
            // answers can't let this task start either.
            let limit = self.project_worker_limit(project, root).ok().flatten();
            if limit.is_some_and(|limit| self.project_slots.project_running(project) < limit) {
                tasks.extend(self.earlier_ready(task_id, &queued));
            }
        }
        self.launch_asks
            .any_of(queued.project.as_deref(), &tasks, unanswered)
    }

    /// Whether the settings of the task's project are there. If not, they are fetched in the
    /// background, once per project.
    pub(super) fn queued_settings_ready(self: &Arc<Self>, queued: &QueuedTask) -> bool {
        // The first poll answers at once unless the settings have to be waited for.
        if let Some(ready) = self.ensure_queued_project_settings(queued).now_or_never() {
            return ready.is_ok();
        }
        let Some(project) = queued.project.clone() else {
            return true;
        };
        {
            let mut open = self.launch_asks.open();
            if !open.settings.insert(project.clone()) {
                return false;
            }
            open.started += 1;
        }
        let fetching = Fetching {
            asks: Arc::clone(&self.launch_asks),
            project,
        };
        let rt = Arc::clone(self);
        let queued = queued.clone();
        tokio::spawn(async move {
            let _fetching = fetching;
            // The next pass looks at the settings itself, so a refusal needs no record here.
            let _ = rt.ensure_queued_project_settings(&queued).await;
        });
        false
    }

    /// Start or continue the question that a held launch needs, and return its place and route
    /// once Routing has chosen. `None` leaves the launch in the queue, unless Routing's answer
    /// ended it.
    pub(super) async fn admit_held_launch(
        self: &Arc<Self>,
        ports: &Arc<dyn WorkPorts>,
        task: &ManagerTaskRecord,
        queued: &QueuedTask,
        may_ask: bool,
    ) -> Option<(Option<ProjectSlot>, HeldRoute)> {
        let task_id = task.background_task_id.as_str();
        let now = now_ms();
        let taken = self.launch_asks.take(task_id);
        if matches!(taken, TakenAsk::StillAsking) {
            return None;
        }
        let (hold, wait) = held_launch(task)?;
        if now < wait.retry_at {
            return None;
        }
        let about = AskedLaunch {
            queued: queued.clone(),
            hold,
            settings: queued.project_root.as_deref().and_then(|root| {
                let settings = &self.ctx.core_config;
                settings.latest(Some(Path::new(root))).ok()
            }),
        };
        let still_queued =
            self.queued.lock().expect("queued poisoned").get(task_id) == Some(queued);
        match taken {
            TakenAsk::Answered(ask)
                if still_queued
                    && ask.about == about
                    && !ask.answer.as_ref().is_some_and(|(at, answer)| {
                        matches!(answer, RouteAnswer::Chosen(_))
                            && at.elapsed() >= LAUNCH_ANSWER_LIFETIME
                    }) =>
            {
                let (at, answer) = ask.answer?;
                let mut slot = None;
                if matches!(answer, RouteAnswer::Chosen(_)) {
                    match self.try_task_slot(task_id, queued) {
                        Ok(place) => slot = place,
                        Err(()) => {
                            let answer = Some((at, answer));
                            self.launch_asks
                                .put_back(task_id, LaunchAsk { about, answer });
                            return None;
                        }
                    }
                }
                let route = self
                    .apply_route_answer(ports.as_ref(), task, answer, now)
                    .await?;
                Some((slot, route))
            }
            _ => {
                // Past the deadline the answer ends the launch or starts it, so the question
                // doesn't wait for a free place.
                let last_question =
                    crate::routing_wait::held_routing_readiness(task).is_some_and(|wait| {
                        wait.reason == ROUTING_OUTAGE
                            && self.awake.outage_clock(&wait, now) >= wait.deadline
                    });
                if may_ask
                    && still_queued
                    && !queued_campaign_paused(ports.as_ref(), task_id, queued)
                    && (last_question || self.place_in_reach(task_id, queued))
                {
                    self.ask_routing(ports, task.clone(), about);
                }
                None
            }
        }
    }

    fn ask_routing(
        self: &Arc<Self>,
        ports: &Arc<dyn WorkPorts>,
        task: ManagerTaskRecord,
        about: AskedLaunch,
    ) {
        let task_id = task.background_task_id.clone();
        let queued = about.queued.clone();
        {
            let mut open = self.launch_asks.open();
            open.started += 1;
            let ask = LaunchAsk {
                about,
                answer: None,
            };
            open.launches.insert(task_id.clone(), ask);
        }
        let mut asking = Asking {
            asks: Arc::clone(&self.launch_asks),
            task_id,
            answer: None,
        };
        let rt = Arc::clone(self);
        let ports = Arc::clone(ports);
        tokio::spawn(store_labelled("promote_queued", async move {
            let places = Arc::clone(&rt.launch_asks.places);
            let Ok(_place) = places.acquire_owned().await else {
                return;
            };
            // The task may have been cancelled while this question waited for its turn.
            let current = {
                let queue = rt.queued.lock().expect("queued poisoned");
                queue.get(&asking.task_id) == Some(&queued)
            };
            if current {
                asking.answer = heap_future(|| rt.ask_route(ports.as_ref(), &task, now_ms())).await;
            }
            drop(asking);
        }));
    }

    /// Make the held launches due that a change in what Routing can choose from may let start.
    /// A wait for Routing itself keeps its own clock. Returns whether any launch became due.
    pub fn recheck_held_launches(&self) -> bool {
        let now = now_ms();
        let held: Vec<String> = {
            let queue = self.queued.lock().expect("queued poisoned");
            queue
                .iter()
                .filter(|(_, queued)| queued.account_retry_at.is_some_and(|at| at > now))
                .map(|(task_id, _)| task_id.clone())
                .collect()
        };
        let mut any = false;
        for task_id in held {
            let due = self.update_progress_with_retry(&task_id, now, |task| {
                let progress = task.progress_json.as_deref();
                let progress = progress.and_then(|raw| serde_json::from_str::<Value>(raw).ok());
                let Some(mut progress) = progress else {
                    return ProgressEdit::Done(false);
                };
                if crate::routing_wait::held_routing_readiness(task).is_some() {
                    return ProgressEdit::Done(false);
                }
                let Some(at) = progress.pointer_mut("/masonAccountLaunchWait/wait/retry_at") else {
                    return ProgressEdit::Done(false);
                };
                *at = json!(now);
                ProgressEdit::progress(progress.to_string(), true)
            });
            if due != Some(true) {
                continue;
            }
            let mut queue = self.queued.lock().expect("queued poisoned");
            if let Some(queued) = queue.get_mut(&task_id) {
                queued.account_retry_at = Some(now);
                any = true;
            }
        }
        any
    }

    /// Ask Routing about a held launch and use its answer at once.
    pub async fn reprobe_account_launch(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        now: i64,
    ) -> Option<HeldRoute> {
        let answer = self.ask_route(ports, task, now).await?;
        self.apply_route_answer(ports, task, answer, now).await
    }

    /// Ask Routing for a held launch's route. The launch's hold and its place in the queue stay
    /// as they are.
    async fn ask_route(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        now: i64,
    ) -> Option<RouteAnswer> {
        let (hold, wait) = held_launch(task)?;
        if now < wait.retry_at {
            return None;
        }
        let mut params = hold["params"].clone();
        params.as_object_mut()?.remove("_routing_launch_error");
        let workload = crate::work_run_state::task_workload(task)?;
        let substrate = worker_substrate(task)?;
        let item = self
            .ctx
            .store
            .work_item_for_execution(&task.background_task_id)
            .ok()
            .flatten();
        let parent = task.parent_session_id.as_deref().unwrap_or_default();
        let select = async {
            let refusals = self
                .apply_policy_refusal_retry_routing(
                    &mut params,
                    item.as_deref(),
                    &task.background_task_id,
                    &workload,
                    substrate,
                )
                .await?;
            self.complete_mason_launch_pin(
                &mut params,
                &workload,
                substrate,
                &task.background_task_id,
                item.as_deref(),
                parent,
            )
            .await?;
            self.route_unpinned_broca_mason(
                ports,
                &mut params,
                &workload,
                substrate,
                &task.background_task_id,
                item.as_deref(),
                parent,
                &refusals,
            )
            .await?;
            self.complete_frozen_launch_decision(
                &mut params,
                &workload,
                substrate,
                &task.background_task_id,
                item.as_deref(),
                parent,
            )
            .await
        };
        let result = if wait.reason == ROUTING_OUTAGE {
            // The time can run out while core is stopped or without a free place, so Routing may
            // be back although nobody asked it since.
            let left = wait
                .deadline
                .saturating_sub(self.awake.outage_clock(&wait, now));
            let left = left.max(LAST_QUESTION_MS);
            match tokio::time::timeout(Duration::from_millis(left as u64), select).await {
                Ok(result) => result,
                Err(_) => return Some(RouteAnswer::DeadlinePassed(now.saturating_add(left))),
            }
        } else {
            select.await
        };
        Some(match result {
            Ok(()) => RouteAnswer::Chosen(params),
            Err(error) => RouteAnswer::Refused(params, error.message),
        })
    }

    /// Store what Routing answered. A chosen route comes back with the task's fresh row. After a
    /// refusal the launch is held again, or ends if waiting can't help.
    async fn apply_route_answer(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        answer: RouteAnswer,
        now: i64,
    ) -> Option<HeldRoute> {
        let task_id = task.background_task_id.as_str();
        let (hold, wait) = held_launch(task)?;
        let (params, message) = match answer {
            RouteAnswer::Chosen(params) => {
                let fresh = self.ctx.store.get_task(task_id).ok().flatten()?;
                return Some((
                    fresh,
                    params.get("model")?.to_string(),
                    params.get("routing")?.to_string(),
                ));
            }
            RouteAnswer::DeadlinePassed(at) => {
                let evidence = hold["params"]["_routing_launch_error"]
                    .as_str()
                    .unwrap_or("routing stayed unreachable for 15 minutes");
                self.fail_held_routing_launch(ports, task, at, evidence)
                    .await;
                return None;
            }
            RouteAnswer::Refused(params, message) => (params, message),
        };
        let workload = crate::work_run_state::task_workload(task)?;
        let failures = hold["failures"].as_i64().unwrap_or(0).saturating_add(1);
        let evidence = params["_routing_launch_error"].as_str().unwrap_or(&message);
        let now = now.max(now_ms());
        let clock = self.awake.outage_clock(&wait, now);
        let next = super::work_service_launch::worker_spend_fallback_wait(&params, now, failures)
            .or_else(|| {
                RoutingWait::routing_outage(evidence, clock, wait.deadline, failures).map(
                    |mut wait| {
                        wait.retry_at += now - clock;
                        wait
                    },
                )
            })
            .or_else(|| {
                crate::routing_wait::mason_selection_wait(evidence, now, failures).filter(|wait| {
                    workload == BROCA_MASON_WORKLOAD
                        || wait.reason == crate::routing_wait::CONCURRENCY_FULL
                })
            });
        let held_again = next
            .map(|wait| wait.retry_at_next_recheck(now))
            .is_some_and(|wait| {
                let hold = json!({
                    "wait": wait, "params": params, "since": hold["since"], "failures": failures,
                });
                self.persist_launch_hold(task_id, Some(hold), now)
            });
        if held_again {
            if let Ok(Some(fresh)) = self.ctx.store.get_task(task_id) {
                self.queued
                    .lock()
                    .expect("queued poisoned")
                    .insert(task_id.to_owned(), QueuedTask::from_record(&fresh, now));
            }
        } else {
            self.fail_held_routing_launch(ports, task, now, evidence)
                .await;
        }
        None
    }

    async fn fail_held_routing_launch(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        now: i64,
        evidence: &str,
    ) {
        let task_id = &task.background_task_id;
        self.fail_unbound_task(ports, task_id, "routing_launch_refused", evidence)
            .await;
        let _ = self
            .ctx
            .store
            .finalize_unlaunched(task_id, "routing_launch_refused", now);
    }
}
