use super::{
    refresh::RefreshMode, scope_parking, ErrorBody, ManagerRuntime, RunnerHeadStartBackend, Value,
};
use crate::fetch_plan::production::SubcPreflightPort;
use crate::runner_head_refresh::{head_lock, watcher_pass_line, RefreshAction};
use prefrontal_core_store::runner_head::{RunnerHeadBinding, RunnerHeadBindingCache};
use std::time::Duration;
use std::{collections::BTreeSet, sync::Arc};
use subc_client_rs::CatalogList;
use tokio::sync::{oneshot, watch, Notify};
use tokio::time::Instant;

mod catalog;
mod compositions;
mod reactive;
mod reconcile;
pub(super) mod schedule;
#[cfg(test)]
mod tests;

pub(super) use compositions::Compositions;

static REMOTE_PROVIDERS_CHANGED: Notify = Notify::const_new();

pub fn spawn_watcher(manager: Arc<ManagerRuntime>) -> tokio::task::JoinHandle<()> {
    let (conversion, initial_pass) = admission_conversion(&manager.store);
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
            watch(&manager, initial_pass),
            status,
            watch_subscriptions(&manager),
            conversion,
            watch_remote_providers(&manager),
        );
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

async fn watch(manager: &ManagerRuntime, initial_pass: oneshot::Receiver<()>) {
    let (snapshots, updates) = watch::channel(None);
    let follow = catalog::follow(manager, snapshots);
    let refresh = async {
        if initial_pass.await.is_err() {
            return;
        }
        start_provider_spawn_follower(manager);
        let dirty = reactive::Dirty::default();
        tokio::join!(
            watch_refresh(manager, manager, &dirty, updates.clone()),
            reactive::collect(&dirty, updates),
            reconcile::watch(manager)
        );
    };
    tokio::select! {
        () = refresh => {},
        () = follow => {},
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
    let mut binding_cache = RunnerHeadBindingCache::default();
    let mut compositions = Compositions::new(updates);
    let mut retries = schedule::Retries::default();
    manager.sync_refresh_roster(&mut schedule, &mut binding_cache, &mut compositions);
    // A new prefrontal release can change which provider serves a head tool, and no
    // catalog change reports that. Recompose the heads it may affect now,
    // rather than at their hourly backstop.
    dirty.record(reactive::Batch {
        heads: manager.heads_to_recompose_at_start(&mut binding_cache),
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
        let scheduled = tokio::select! {
            _ = dirty.ready.notified() => None,
            _ = roster.tick() => {
                manager.sync_refresh_roster(&mut schedule, &mut binding_cache, &mut compositions);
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
                        &mut binding_cache,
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
    /// The pass ran but could not reach the head's runner.
    RunnerUnreachable,
}

/// The heads one batch refreshed.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Passes {
    /// Every head whose pass ran, whatever its outcome.
    pub(super) refreshed: BTreeSet<String>,
    /// The refreshed heads whose runner could not be reached; they are retried.
    pub(super) unreachable: BTreeSet<String>,
}

/// A refusal that says the runner, or the daemon's route to it, is down for
/// now, so the same refresh may succeed later. Scope refusals are left out:
/// those park the head until its scope returns.
fn runner_unreachable(error: &ErrorBody) -> bool {
    use crate::llm_runner_consumer::refusal_rule::{daemon_route_refusal, retryable_refusal_code};
    !scope_parking::is_scope_fetch_refusal(error)
        && (retryable_refusal_code(&error.code) || daemon_route_refusal("", &error.code))
}

pub(super) async fn admit_plan(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    probe: bool,
    now: i64,
    guard: Option<&prefrontal_core_store::catalog_plan::Guard>,
    routes: Option<prefrontal_core_store::runner_head_typed::RouteProjection>,
) -> Result<prefrontal_core_store::runner_head::RunnerHeadBinding, ErrorBody> {
    match store.record_rechecked_runner_head_plan_mode(binding, probe, now, guard, routes.clone()) {
        Err(super::RunnerHeadAdmissionError::InProgress) => {
            if let Err(error) = super::wait_for_conversion(store, &binding.agent_id).await {
                // If conversion failed, admission may still replace the stored
                // binding when the new plan targets a different session.
                if error.code != "runner_head_conversion_blocked" {
                    return Err(error);
                }
            }
            store
                .record_rechecked_runner_head_plan_mode(binding, probe, now, guard, routes)
                .map_err(super::admission_error)
        }
        result => result.map_err(super::admission_error),
    }
}

impl ManagerRuntime {
    fn sync_refresh_roster(
        &self,
        schedule: &mut schedule::Schedule,
        cache: &mut RunnerHeadBindingCache,
        compositions: &mut Compositions,
    ) {
        match self.store.live_runner_head_bindings_cached(cache) {
            Ok(bindings) => {
                compositions.retain_live(&bindings);
                schedule.roster(
                    bindings.iter().map(|head| head.agent_id.clone()),
                    Instant::now(),
                );
            }
            Err(error) => tracing::warn!(%error, "Cannot list runner-hosted heads for refresh"),
        }
    }

    async fn refresh_runner_heads(
        &self,
        mut batch: reactive::Batch,
        cache: &mut RunnerHeadBindingCache,
        compositions: &mut Compositions,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Passes {
        let mut catalog_heads = BTreeSet::new();
        if batch.remote || batch.catalog.is_some() {
            match self.store.live_runner_head_bindings_cached(cache) {
                Ok(bindings) => {
                    if let Some(change) = &mut batch.catalog {
                        change.find_waiting_move_heads(&self.store);
                        change
                            .describe_new_candidates(
                                &SubcPreflightPort::new(self.connection_file()),
                                &bindings,
                            )
                            .await;
                        catalog_heads = catalog_affected_heads(
                            bindings.iter().map(Arc::as_ref),
                            change,
                            &self.store,
                        );
                    }
                    if batch.remote {
                        let config = self.core_config_files();
                        for binding in bindings {
                            // A head can be affected when remote tools become available,
                            // when its prior plan has no remote routes.
                            let enabled = config
                                .latest(Some(std::path::Path::new(&binding.project_root)))
                                .is_ok_and(|settings| config.allows_remote_tools(&settings));
                            if enabled || plan_has_remote_routes(&binding.plan) {
                                batch.heads.insert(binding.agent_id.clone());
                            }
                        }
                    }
                }
                Err(error) => tracing::warn!(%error, "Cannot list runner-hosted heads for refresh"),
            }
        }
        let mut passes = Passes::default();
        for agent in batch.heads.union(&catalog_heads) {
            // Direct triggers are independent of the catalog, even in a mixed batch.
            let change = batch
                .catalog
                .as_ref()
                .filter(|_| !batch.heads.contains(agent));
            match self
                .refresh_watched_head(agent, change, compositions, backend)
                .await
            {
                WatchedPass::Skipped => continue,
                WatchedPass::Ran => {}
                WatchedPass::RunnerUnreachable => {
                    passes.unreachable.insert(agent.clone());
                }
            }
            passes.refreshed.insert(agent.clone());
        }
        passes
    }

    /// Recompose live heads at startup, including heads that already have both
    /// runner-served providers but may have outdated delivery choices. The
    /// watched refresh sends only changed plans and does not force application.
    fn heads_to_recompose_at_start(&self, cache: &mut RunnerHeadBindingCache) -> BTreeSet<String> {
        match self.store.live_runner_head_bindings_cached(cache) {
            Ok(bindings) => bindings
                .iter()
                .map(|binding| binding.agent_id.clone())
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
        compositions: &mut Compositions,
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
                        && change.affects(&binding, &self.store)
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
                RefreshMode::Watched(compositions),
                backend,
            )),
        )
        .await;
        let result = match result {
            Ok(Some(outcome)) if outcome.action == RefreshAction::Unchanged => {
                // A resumed archive can already have the provider in its accepted binding.
                // An unchanged refresh won't write the binding again to clear the wait.
                if change.is_some_and(|change| change.wakes_waiting_move(agent)) {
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
            Err(error) if runner_unreachable(&error) => WatchedPass::RunnerUnreachable,
            _ => WatchedPass::Ran,
        }
    }

    pub async fn dispatch_scope_register(
        &self,
        params: Value,
        caller: Option<crate::host_scope::RegistrationCaller<'_>>,
    ) -> Result<Value, ErrorBody> {
        let registration = crate::host_scope::validate_register(&self.store, params, caller)?;
        let owner = crate::scope_owner::current_scope_owner()
            .ok_or_else(crate::scope_bind_proof::unavailable)?;
        let reply = owner.register_head_scope(registration).await?;
        if let Ok(Some(row)) = self.store.session_scope_for_ref(&reply.scope.scope_ref) {
            if let Some(agent) = row.agent_id {
                scope_parking::wake_if_ready(&self.store, &agent);
            }
        }
        serde_json::to_value(reply).map_err(crate::scope_bind_proof::unavailable_error)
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
    bindings: impl Iterator<Item = &'a RunnerHeadBinding>,
    change: &catalog::Changes,
    store: &prefrontal_core_store::AlfonsoCoreStore,
) -> BTreeSet<String> {
    bindings
        .filter(|binding| change.affects(binding, store))
        .map(|binding| binding.agent_id.clone())
        .collect()
}

fn plan_has_remote_routes(plan: &Value) -> bool {
    plan["tool_items"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|item| item.get("routes").is_some())
}

pub(super) fn admission_conversion(
    store: &Arc<prefrontal_core_store::AlfonsoCoreStore>,
) -> (
    impl std::future::Future<Output = ()> + 'static,
    tokio::sync::oneshot::Receiver<()>,
) {
    let store = Arc::clone(store);
    let wake = Arc::new(tokio::sync::Notify::new());
    let new_converter = {
        let wake = Arc::clone(&wake);
        move || {
            let converter = store.owned_runner_head_converter();
            let notify = Arc::clone(&wake);
            converter.set_waker(Arc::new(move || notify.notify_one()));
            converter
        }
    };
    let (ready, initial_pass) = tokio::sync::oneshot::channel();
    let run = async move {
        let mut ready = Some(ready);
        let mut converter = new_converter();
        // Until conversion finishes, refreshes for unconverted agents fail with a retryable error, so the
        // converter must keep running: a failed pass or a panicked task retries with a growing
        // delay, and a repeated error is logged once rather than on every attempt.
        let mut delay = std::time::Duration::from_secs(1);
        let mut last_error = None;
        loop {
            let job = tokio::task::spawn_blocking(move || {
                let result = converter.run_pending();
                (converter, result)
            });
            let result = match job.await {
                Ok((next, result)) => {
                    converter = next;
                    result.map_err(|error| error.to_string())
                }
                Err(error) => {
                    converter = new_converter();
                    Err(format!("the converter task stopped unexpectedly: {error}"))
                }
            };
            match result {
                Ok(pass) => {
                    delay = std::time::Duration::from_secs(1);
                    last_error = None;
                    if let Some(ready) = ready.take() {
                        let _ = ready.send(());
                    }
                    if pass.is_some_and(|pass| pass.finalized) {
                        return;
                    }
                    wake.notified().await;
                }
                Err(error) => {
                    if last_error.as_ref() != Some(&error) {
                        tracing::error!(%error, retry_in_s = delay.as_secs(), "runner-head conversion failed; retrying");
                        last_error = Some(error);
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(std::time::Duration::from_secs(60));
                }
            }
        }
    };
    (run, initial_pass)
}

pub(super) const RESIDENCE_CHANGED: &str = "The agent's session changed while its first message was being prepared, so nothing went to the old session. Send again to reach the current one.";

pub(super) fn admission_error(error: super::RunnerHeadAdmissionError) -> ErrorBody {
    match error.conversion_code() {
        Some("configuration_changed") => super::refuse(
            "configuration_changed",
            "The head configuration changed while its plan was prepared; retry with a new plan.",
        ),
        Some(code) if code == "runner_head_conversion_blocked" => {
            super::refuse(code, crate::runner_head_refresh::CONVERSION_BLOCKED)
        }
        Some(code) => super::refuse(code, crate::runner_head_refresh::CONVERSION_IN_PROGRESS),
        None => super::refuse("runner_head_store", error.to_string()),
    }
}

impl crate::manager_runtime::ManagerRuntime {
    /// Ask the plan watcher to recompose `agent_id`'s runner-head plan. The
    /// watcher sends it the way it sends any automatic refresh: no flush, and
    /// no apply policy forced on the runner.
    pub fn request_runner_head_recompose(&self, agent_id: &str) {
        crate::plan_refresh_requests::REQUESTS.enqueue(agent_id);
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn take_runner_head_recompose_requests_for_test(
        &self,
    ) -> std::collections::BTreeSet<String> {
        crate::plan_refresh_requests::REQUESTS.take()
    }
}
