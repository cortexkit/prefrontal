use super::{
    refresh::RefreshMode, scope_parking, ErrorBody, ManagerRuntime, RunnerHeadStartBackend, Value,
};
use crate::fetch_plan::production::SubcPreflightPort;
use crate::runner_head_refresh::{head_lock, watcher_pass_line, RefreshAction};
use futures_util::{stream, StreamExt};
use plans::{HeadPlans, PlanUse};
use prefrontal_core_store::{runner_head::RunnerHeadBinding, runner_head_typed::Outcome};
use std::time::Duration;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use subc_client_rs::CatalogList;
use tokio::sync::{watch, Notify};
use tokio::time::Instant;

mod catalog;
mod compositions;
mod plans;
mod reactive;
mod reconcile;
pub(super) mod schedule;
mod session_holds;
#[cfg(test)]
mod tests;

pub(super) use compositions::{Compositions, Observation};
pub(crate) use schedule::Returns;

/// One head can wait long for its lock, its runner or a provider. The others in
/// the batch go on meanwhile, but every refresh holds a decoded plan, which can
/// be megabytes large.
const HEADS_AT_ONCE: usize = 4;

static REMOTE_PROVIDERS_CHANGED: Notify = Notify::const_new();

pub fn spawn_watcher(manager: Arc<ManagerRuntime>) -> tokio::task::JoinHandle<()> {
    // Runner-hosted heads receive the status line through their runner's
    // next tool result, without starting a run.
    let runner = Arc::new(super::RuntimeRunnerHeadSender(Arc::clone(&manager)));
    let status = crate::runner_head_status::run(
        Arc::clone(&manager.store),
        manager.status_line_holder(),
        runner.clone(),
        runner,
    );
    tokio::spawn(async move {
        tokio::join!(
            watch(&manager),
            status,
            watch_subscriptions(&manager),
            watch_remote_providers(&manager),
        );
    })
}

#[cfg(any(test, feature = "test-support"))]
pub fn spawn_session_hold_reconcile_for_test(
    manager: Arc<ManagerRuntime>,
    mut catalog: watch::Receiver<Option<CatalogList>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (snapshots, updates) = watch::channel(None);
        let publish = async {
            loop {
                if let Some(list) = catalog.borrow_and_update().clone() {
                    catalog::publish(&snapshots, list);
                }
                if catalog.changed().await.is_err() {
                    break;
                }
            }
        };
        tokio::select! {
            _ = publish => {},
            _ = session_holds::watch(&manager, updates) => {},
        }
    })
}

async fn watch_subscriptions(manager: &Arc<ManagerRuntime>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_failures = Default::default();
    loop {
        interval.tick().await;
        if let Err(error) = manager.reconcile_runner_head_subscriptions(&mut last_failures) {
            tracing::warn!(%error, "Runner head subscription reconciliation failed");
        }
    }
}

async fn watch_remote_providers(manager: &ManagerRuntime) {
    let settings = manager.core_config_files();
    loop {
        settings.wait_for_remote_tools(true).await;
        let follow = async {
            loop {
                if let Err(error) = manager
                    .remote_providers
                    .watch(|| REMOTE_PROVIDERS_CHANGED.notify_one())
                    .await
                {
                    tracing::debug!(%error, "Callosum remote providers watch failed");
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        };
        tokio::select! {
            _ = settings.wait_for_remote_tools(false) => {},
            _ = follow => {},
        }
        manager.remote_providers.clear();
    }
}

async fn watch(manager: &ManagerRuntime) {
    let (snapshots, updates) = watch::channel(None);
    let follow = catalog::follow(manager, snapshots);
    let refresh = async {
        start_provider_spawn_follower(manager);
        let dirty = reactive::Dirty::default();
        tokio::join!(
            watch_refresh(manager, manager, &dirty, updates.clone()),
            crate::module_permissions::watch(manager, updates.clone()),
            session_holds::watch(manager, updates.clone()),
            reactive::collect(&dirty, updates.clone()),
            reconcile::watch(manager),
            watch_imported_chats(manager, updates)
        );
    };
    tokio::select! {
        () = refresh => {},
        () = follow => {},
    }
}

async fn watch_imported_chats(
    manager: &ManagerRuntime,
    mut updates: watch::Receiver<Option<Arc<catalog::Snapshot>>>,
) {
    use prefrontal_core_store::runner_head_typed::ImportAdoptionFilter;

    const BACKSTOP: Duration = Duration::from_secs(10 * 60);
    let mut previous = None;
    let mut previous_sequence = None;
    let mut next = Instant::now() + BACKSTOP;
    loop {
        let snapshot = updates.borrow_and_update().clone();
        let sequence = snapshot.as_ref().map(|snapshot| snapshot.sequence);
        let changed = sequence != previous_sequence;
        let current = snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.model_runner())
            .cloned();
        let due = Instant::now() >= next;
        let filter = if !current.as_ref().is_some_and(|entry| entry.ready) {
            None
        } else if current != previous || (due && changed) {
            Some(ImportAdoptionFilter::All)
        } else if changed {
            Some(ImportAdoptionFilter::CompactionWait)
        } else if due {
            Some(ImportAdoptionFilter::Backstop)
        } else {
            None
        };
        if let Some(filter) = filter {
            if let Err(error) = super::imported_chat::adopt_waiting_imports(
                &manager.store,
                filter,
                |binding| async move { manager.adopt_imported_chat(&binding).await },
            )
            .await
            {
                tracing::warn!(%error, "Could not read the imported chats awaiting plan adoption");
            }
            if !matches!(filter, ImportAdoptionFilter::CompactionWait) {
                next = Instant::now() + BACKSTOP;
            }
        }
        previous = current;
        previous_sequence = sequence;
        tokio::select! {
            result = updates.changed() => {
                if result.is_err() { return; }
            }
            _ = tokio::time::sleep_until(next), if previous.as_ref().is_some_and(|entry| entry.ready) => {}
        }
    }
}

async fn watch_refresh(
    manager: &ManagerRuntime,
    backend: &dyn RunnerHeadStartBackend,
    dirty: &reactive::Dirty,
    updates: watch::Receiver<Option<Arc<catalog::Snapshot>>>,
) {
    let mut schedule = schedule::Schedule::default();
    let mut roster = tokio::time::interval(schedule::RECONCILE);
    roster.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut head_plans = HeadPlans::default();
    let mut compositions = Compositions::new(updates);
    let mut retries = schedule::Retries::default();
    manager.sync_refresh_roster(&mut schedule, &mut head_plans, &mut compositions);
    // A new prefrontal release can change which provider serves a head tool, and no
    // catalog change reports that. Recompose the heads it may affect now,
    // rather than at their hourly backstop.
    dirty.record(reactive::Batch {
        heads: manager.heads_to_recompose_at_start(&mut head_plans),
        ..Default::default()
    });
    loop {
        let deadline = manager.store.head_reader_deadline().ok().flatten();
        let expiry = async {
            if let Some(at) = deadline {
                tokio::time::sleep(Duration::from_millis(
                    at.saturating_sub(crate::clock::now_ms()).max(0) as u64,
                ))
                .await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let next = schedule.next().map(|(agent, at)| (agent.to_owned(), at));
        let due = async {
            if let Some((agent, at)) = next {
                tokio::time::sleep_until(at).await;
                agent
            } else {
                std::future::pending().await
            }
        };
        let retry_at = retries.next();
        let retry = async {
            if let Some(at) = retry_at {
                tokio::time::sleep_until(at).await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let mut ask_left_out = false;
        let scheduled = tokio::select! {
            _ = dirty.ready.notified() => None,
            _ = roster.tick() => {
                manager.sync_refresh_roster(&mut schedule, &mut head_plans, &mut compositions);
                ask_left_out = true;
                None
            },
            _ = schedule::EXPLICIT_REFRESHED.notified() => {
                for (agent, completed) in schedule::take_explicit() {
                    schedule.postpone(&agent, completed);
                }
                None
            },
            agent = due => Some(agent),
            _ = retry => None,
            _ = crate::head_reader::CHANGED.notified() => None,
            _ = expiry => None,
        };
        manager.expire_head_readers(crate::clock::now_ms()).await;
        manager
            .reconcile_head_reader_permissions(crate::clock::now_ms())
            .await;
        let mut batch = dirty.take();
        batch.heads.extend(retries.take_due(Instant::now()));
        if ask_left_out {
            batch
                .heads
                .extend(manager.heads_with_returned_providers(&mut head_plans).await);
        }
        if let Some(agent) = &scheduled {
            // Advance even if this refresh panics. Retrying an overdue timer
            // immediately would turn one broken head into a busy loop.
            schedule.postpone(agent, Instant::now());
            batch.heads.insert(agent.clone());
        }
        if !batch.is_empty() {
            let refreshed = manager
                .run_cadence_pass(
                    "runner_head_refresh",
                    manager.refresh_runner_heads(
                        batch,
                        &mut head_plans,
                        &mut compositions,
                        backend,
                    ),
                )
                .await;
            let passes = refreshed.unwrap_or_default();
            for agent in passes.refreshed {
                if passes.unreachable.contains(&agent) {
                    retries.failed(&agent, Instant::now());
                } else {
                    retries.settled(&agent);
                }
                if scheduled.as_ref() != Some(&agent) {
                    schedule.postpone(&agent, Instant::now());
                }
            }
        }
    }
}

/// What one watched pass did for a head.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchedPass {
    /// The pass did not run: an earlier pass already saw this catalog change,
    /// or the change does not touch the head.
    Skipped,
    Ran,
    /// The pass ran but could not reach the head's runner, or a module that the
    /// person allowed and chats wait for.
    Unreachable,
}

/// The heads one batch refreshed.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Passes {
    /// Every head whose pass ran, whatever its outcome.
    pub(super) refreshed: BTreeSet<String>,
    /// The refreshed heads whose runner, or a module that they wait for, could
    /// not be reached; they are retried.
    pub(super) unreachable: BTreeSet<String>,
}

/// A refusal that says the runner, the daemon's route to it, or the chat's
/// program is off for now, so the same refresh may succeed later. Scope refusals are left out:
/// those park the head until its scope returns.
fn runner_unreachable(error: &ErrorBody) -> bool {
    use crate::llm_runner_consumer::refusal_rule::{
        daemon_route_refusal, retryable_refusal_code, switched_off,
    };
    !scope_parking::is_scope_fetch_refusal(error)
        && (retryable_refusal_code(&error.code)
            || daemon_route_refusal("", &error.code)
            || switched_off(error))
}

pub(super) fn admit_plan(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    probe: bool,
    now: i64,
    guard: Option<&prefrontal_core_store::catalog_plan::Guard>,
    routes: Option<prefrontal_core_store::runner_head_typed::RouteProjection>,
    left_out: Option<BTreeMap<String, prefrontal_core_store::runner_head_typed::ProviderAbsence>>,
) -> Result<prefrontal_core_store::runner_head::RunnerHeadBinding, ErrorBody> {
    store
        .record_started_runner_head_plan(binding, probe, now, guard, routes, left_out)
        .map_err(super::admission_error)
}

impl ManagerRuntime {
    fn sync_refresh_roster(
        &self,
        schedule: &mut schedule::Schedule,
        plans: &mut HeadPlans,
        compositions: &mut Compositions,
    ) {
        match plans.live(&self.store) {
            Ok(heads) => {
                compositions.retain_live(&heads);
                schedule.roster(
                    heads.iter().map(|head| head.summary.agent_id.clone()),
                    Instant::now(),
                );
            }
            Err(error) => tracing::warn!(%error, "Cannot list runner-hosted heads for refresh"),
        }
    }

    async fn heads_with_returned_providers(&self, plans: &mut HeadPlans) -> BTreeSet<String> {
        match plans.live(&self.store) {
            Ok(heads) => {
                let port = SubcPreflightPort::new(self.connection_file());
                catalog::heads_with_returned_providers(&self.store, &port, &heads).await
            }
            Err(error) => {
                tracing::warn!(%error, "Cannot list runner-hosted heads for refresh");
                BTreeSet::new()
            }
        }
    }

    async fn refresh_runner_heads(
        &self,
        mut batch: reactive::Batch,
        plans: &mut HeadPlans,
        compositions: &mut Compositions,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Passes {
        let mut catalog_heads = BTreeSet::new();
        if batch.remote || batch.catalog.is_some() {
            match plans.live(&self.store) {
                Ok(heads) => {
                    if let Some(change) = &mut batch.catalog {
                        change.find_waiting_heads(&self.store);
                        change
                            .describe_new_candidates(
                                &SubcPreflightPort::new(self.connection_file()),
                                &heads,
                            )
                            .await;
                        catalog_heads = catalog_affected_heads(
                            heads
                                .iter()
                                .map(|head| (head.summary.agent_id.as_str(), &head.plan)),
                            change,
                            &self.store,
                        );
                    }
                    if batch.remote {
                        let config = self.core_config_files();
                        for head in heads {
                            // A head can be affected when remote tools become available,
                            // when its prior plan has no remote routes.
                            let enabled = config
                                .latest(Some(std::path::Path::new(&head.summary.project_root)))
                                .is_ok_and(|settings| config.allows_remote_tools(&settings));
                            if enabled || head.plan.remote_routes {
                                batch.heads.insert(head.summary.agent_id.clone());
                            }
                        }
                    }
                }
                Err(error) => tracing::warn!(%error, "Cannot list runner-hosted heads for refresh"),
            }
        }
        let agents: Vec<String> = batch.heads.union(&catalog_heads).cloned().collect();
        let known: &Compositions = compositions;
        let finished = stream::iter(agents.into_iter().map(|agent| {
            // Direct triggers are independent of the catalog, even in a mixed batch.
            let change = batch
                .catalog
                .as_ref()
                .filter(|_| !batch.heads.contains(&agent));
            async move {
                let mut observation = None;
                let pass = self
                    .refresh_watched_head(&agent, change, known, &mut observation, backend)
                    .await;
                (agent, pass, observation)
            }
        }))
        .buffer_unordered(HEADS_AT_ONCE)
        .collect::<Vec<_>>()
        .await;
        let mut passes = Passes::default();
        for (agent, pass, observation) in finished {
            if let Some(observation) = observation {
                compositions.record(agent.clone(), observation);
            }
            match pass {
                WatchedPass::Skipped => continue,
                WatchedPass::Ran => {}
                WatchedPass::Unreachable => {
                    passes.unreachable.insert(agent.clone());
                }
            }
            passes.refreshed.insert(agent);
        }
        passes
    }

    /// Recompose live heads at startup, including heads that already have both
    /// runner-served providers but may have outdated delivery choices. The
    /// watched refresh sends only changed plans and does not force application.
    fn heads_to_recompose_at_start(&self, plans: &mut HeadPlans) -> BTreeSet<String> {
        match plans.live(&self.store) {
            Ok(heads) => heads
                .iter()
                .map(|head| head.summary.agent_id.clone())
                .collect(),
            Err(error) => {
                tracing::warn!(%error, "Cannot list runner-hosted heads for refresh");
                BTreeSet::new()
            }
        }
    }

    async fn refresh_watched_head(
        &self,
        agent: &str,
        change: Option<&catalog::Changes>,
        compositions: &Compositions,
        observation: &mut Option<Observation>,
        backend: &dyn RunnerHeadStartBackend,
    ) -> WatchedPass {
        let _guard = head_lock(agent).await;
        if change.is_some_and(|change| {
            !self
                .store
                .runner_head_binding(agent)
                .ok()
                .flatten()
                .is_some_and(|binding| {
                    !compositions.covers(&binding, change.sequence)
                        && change.affects(agent, &PlanUse::of(&binding.plan), &self.store)
                })
        }) {
            // A previous pass may have seen this change, or the head may no longer use it.
            return WatchedPass::Skipped;
        }
        let result = scope_parking::run_automatic(
            &self.store,
            agent,
            schedule::automatic(self.refresh_runner_head_using(
                agent,
                None,
                false,
                false,
                RefreshMode::Watched {
                    compositions,
                    observation,
                },
                backend,
            )),
        )
        .await;
        let result = match result {
            Ok(Some(outcome)) if outcome.action == RefreshAction::Unchanged => {
                // A resumed archive can already have the provider in its accepted binding.
                // An unchanged refresh won't write the binding again to clear the wait.
                if change.is_some_and(|change| change.wakes_waiting_head(agent)) {
                    if let Err(error) = self.store.clear_admitted_move_tools(agent) {
                        tracing::warn!(agent_id = agent, %error, "could not clear the missing tool providers recorded for a moved Fonso");
                    }
                }
                Ok(outcome)
            }
            Ok(Some(outcome)) if outcome.action != RefreshAction::Sent => Ok(outcome),
            Err(error) if !scope_parking::is_scope_fetch_refusal(&error) => Err(error),
            // Sends and new parks are logged when recorded.
            _ => return WatchedPass::Ran,
        };
        eprintln!("{}", watcher_pass_line(agent, &result));
        match result {
            Err(error)
                if runner_unreachable(&error)
                    || crate::module_permissions::waits_for_module(&error) =>
            {
                WatchedPass::Unreachable
            }
            _ => WatchedPass::Ran,
        }
    }
}

fn start_provider_spawn_follower(manager: &ManagerRuntime) {
    let machine_id = manager
        .store
        .get_local_machine_binding()
        .ok()
        .flatten()
        .map(|binding| binding.machine_id)
        .unwrap_or_default();
    let _ =
        crate::fetch_plan::production::shared_preflighter(manager.connection_file(), &machine_id);
}

fn catalog_affected_heads<'a>(
    heads: impl Iterator<Item = (&'a str, &'a PlanUse)>,
    change: &catalog::Changes,
    store: &prefrontal_core_store::AlfonsoCoreStore,
) -> BTreeSet<String> {
    heads
        .filter(|(agent, plan)| change.affects(agent, plan, store))
        .map(|(agent, _)| agent.to_owned())
        .collect()
}

pub(super) const RESIDENCE_CHANGED: &str = "The agent's session changed while its first message was being prepared, so nothing went to the old session. Send again to reach the current one.";

pub(super) fn admission_error(error: super::RunnerHeadAdmissionError) -> ErrorBody {
    match error {
        super::RunnerHeadAdmissionError::ConfigurationChanged => super::refuse(
            "configuration_changed",
            "The head configuration changed while its plan was prepared; retry with a new plan.",
        ),
        super::RunnerHeadAdmissionError::Backend(error) => {
            super::refuse("runner_head_store", error.to_string())
        }
    }
}

impl crate::manager_runtime::ManagerRuntime {
    /// Ask the plan watcher to recompose `agent_id`'s runner-head plan. The
    /// watcher sends it the way it sends any automatic refresh: no flush, and
    /// no apply policy forced on the runner.
    pub fn request_runner_head_recompose(&self, agent_id: &str) {
        crate::plan_refresh_requests::REQUESTS.enqueue(agent_id);
    }

    /// How the head's newest plan refresh ended, if core sent or saved one.
    pub(super) fn last_refresh_outcome(&self, agent_id: &str) -> Option<Outcome> {
        let head = self.store.typed_runner_head(agent_id).ok().flatten()?;
        head.state.reservation.map(|refresh| refresh.outcome)
    }

    /// Call this after resolving a refresh whose outcome was unknown. When it was
    /// given up, the runner doesn't have its change, so compose a new plan soon
    /// instead of at the head's next hourly refresh.
    pub(super) fn recompose_if_refresh_given_up(&self, agent_id: &str) {
        if self.last_refresh_outcome(agent_id) == Some(Outcome::Superseded) {
            self.request_runner_head_recompose(agent_id);
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn take_runner_head_recompose_requests_for_test(
        &self,
    ) -> std::collections::BTreeSet<String> {
        crate::plan_refresh_requests::REQUESTS.take()
    }
}
