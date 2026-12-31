//! Startup prepares the scope owner before it starts recovery or background work.

use super::*;

#[derive(Default)]
pub(super) struct BackgroundTasks {
    pub(crate) quick_sessions: OnceLock<Arc<crate::app_operation::quick_sessions::Service>>,
    pub(crate) quick_session_recovery: OnceLock<tokio::task::JoinHandle<()>>,
    #[cfg(test)]
    pub(crate) project_removal_fixture:
        OnceLock<Arc<dyn crate::app_operation::project_removal::ReviewPort>>,
    pub(super) _handles: Vec<tokio::task::JoinHandle<()>>,
    pub(super) inbox_delivery_retention_indexes: OnceLock<tokio::task::JoinHandle<()>>,
    pub(super) deferred_migration_indexes: OnceLock<tokio::task::JoinHandle<()>>,
    pub(super) runner_head_orphan_sweep: OnceLock<tokio::task::JoinHandle<()>>,
    pub(super) persona_render_age_index: OnceLock<tokio::task::JoinHandle<()>>,
    pub(super) payload_archive_indexes: OnceLock<tokio::task::JoinHandle<()>>,
    pub(super) mason_anchor_index: OnceLock<tokio::task::JoinHandle<()>>,
    pub(super) waiting_review_indexes: OnceLock<tokio::task::JoinHandle<()>>,
    pub(super) room_unread_index: OnceLock<tokio::task::JoinHandle<()>>,
    pub(super) import_runs: OnceLock<crate::import_run_app::Wake>,
    pub(super) sidekick_journal_retention_indexes: OnceLock<tokio::task::JoinHandle<()>>,
}

impl BackgroundTasks {
    /// Stop every background task, including the index builders started after serving.
    pub(super) fn abort_all(&self) {
        for handle in self
            ._handles
            .iter()
            .chain(self.inbox_delivery_retention_indexes.get())
            .chain(self.deferred_migration_indexes.get())
            .chain(self.runner_head_orphan_sweep.get())
            .chain(self.persona_render_age_index.get())
            .chain(self.payload_archive_indexes.get())
            .chain(self.mason_anchor_index.get())
            .chain(self.waiting_review_indexes.get())
            .chain(self.room_unread_index.get())
            .chain(self.sidekick_journal_retention_indexes.get())
            .chain(self.quick_session_recovery.get())
        {
            handle.abort();
        }
    }
}

pub(super) fn spawn_inbox_delivery_retention_indexes(state: &CoreState) {
    state
        ._background_tasks
        .inbox_delivery_retention_indexes
        .get_or_init(|| {
            let store = Arc::clone(&state.store);
            state
                .manager
                .spawn_startup_index_builder("inbox_delivery_retention_indexes", move || {
                    store.prepare_inbox_delivery_retention_indexes()
                })
        });
}

pub(super) fn spawn_deferred_migration_indexes(state: &CoreState) {
    state
        ._background_tasks
        .deferred_migration_indexes
        .get_or_init(|| {
            let store = Arc::clone(&state.store);
            state
                .manager
                // The cadence only schedules this work; CREATE INDEX holds
                // the SQLite writer and must run on the blocking pool.
                .spawn_startup_index_builder("deferred_migration_indexes", move || {
                    store.prepare_deferred_migration_indexes()
                })
        });
}

pub(super) fn spawn_runner_head_orphan_sweep(state: &CoreState) {
    state
        ._background_tasks
        .runner_head_orphan_sweep
        .get_or_init(|| {
            let store = Arc::clone(&state.store);
            state
                .manager
                .spawn_startup_store_worker("runner_head_orphan_sweep", move || {
                    store.sweep_runner_head_orphan_chunk()
                })
        });
}

pub(super) fn spawn_payload_archive_indexes(state: &CoreState) {
    if prefrontal_core_store::payload_archive::MOVEMENT_ENABLED {
        state
            ._background_tasks
            .payload_archive_indexes
            .get_or_init(|| {
                let store = Arc::clone(&state.store);
                state
                    .manager
                    .spawn_startup_index_builder("payload_archive_indexes", move || {
                        if !store.archive_payload_indexes_ready()? {
                            store.prepare_archive_payload_indexes()?;
                        }
                        Ok(())
                    })
            });
    }
}

pub(super) fn spawn_waiting_review_indexes(state: &CoreState) {
    state
        ._background_tasks
        .waiting_review_indexes
        .get_or_init(|| {
            let store = Arc::clone(&state.store);
            state
                .manager
                .spawn_startup_index_builder("waiting_review_indexes", move || {
                    store.prepare_waiting_review_indexes()
                })
        });
}

pub(super) fn spawn_persona_render_age_index(state: &CoreState) {
    state
        ._background_tasks
        .persona_render_age_index
        .get_or_init(|| {
            let store = Arc::clone(&state.store);
            state
                .manager
                .spawn_startup_index_builder("persona_render_age_index", move || {
                    store.prepare_persona_render_age_index()
                })
        });
}

pub(super) fn spawn_mason_anchor_index(state: &CoreState) {
    state._background_tasks.mason_anchor_index.get_or_init(|| {
        let store = Arc::clone(&state.store);
        state
            .manager
            .spawn_startup_index_builder("mason_anchor_index", move || {
                store.prepare_mason_anchor_index()
            })
    });
}

pub(super) fn spawn_room_unread_index(state: &CoreState) {
    state._background_tasks.room_unread_index.get_or_init(|| {
        let store = Arc::clone(&state.store);
        state
            .manager
            .spawn_startup_index_builder("room_unread_index", move || {
                store.prepare_room_unread_index()
            })
    });
}

pub(super) fn spawn_sidekick_journal_retention_indexes(state: &CoreState) {
    state
        ._background_tasks
        .sidekick_journal_retention_indexes
        .get_or_init(|| {
            let store = Arc::clone(&state.store);
            state
                .manager
                .spawn_startup_index_builder("sidekick_journal_retention_indexes", move || {
                    store.prepare_sidekick_journal_retention_indexes()
                })
        });
}

pub(super) fn spawn_harness_switch_recovery(state: &CoreState) {
    let drivers = harness_switch_app::drivers(state).clone();
    state.manager.resume_runner_head_move_waits();
    state
        .manager
        .spawn_startup_store_worker("harness_switch_recovery", move || {
            drivers.start_existing().map(|()| true)
        });
}

use subc_client_rs::ModuleHandle;

mod daemon_ready;
pub(super) use daemon_ready::starting_manifest;

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(super) use tests::StartupHold;

/// The folder that calls without a project of their own name as their root. It's
/// empty, and it's in core's own data folder: a fixed name in the shared temp
/// folder could belong to another person on this computer.
fn rootless_calls_folder(sqlite_path: &Path) -> PathBuf {
    sqlite_path.with_file_name("no-project")
}

#[cfg_attr(test, derive(Clone))]
pub(super) struct PreparedStartup {
    store: SharedStore,
    manager: Arc<ManagerRuntime>,
    breaker: Option<BreakerEvidence>,
    sqlite_path: PathBuf,
    /// This computer's ID, as the daemon named it.
    machine_id: Option<String>,
}

impl PreparedStartup {
    pub(super) fn boot_ledger_path(&self) -> PathBuf {
        boot_breaker::ledger_path_for_store(&self.sqlite_path)
    }
}

impl InitializationFailure {
    pub(super) fn record(&self, attempt: &BootAttempt) {
        let error = self.to_string();
        // The steps after the open report a busy or full store as plain text.
        let passes = matches!(self.error, ModuleError::StoreOutOfReach { .. })
            || OpenObstacle::of_text(&error).is_some();
        if passes {
            attempt.record_passing_failure(self.phase.ledger_key());
        } else {
            attempt.record_failure(self.phase.ledger_key(), &error);
        }
    }
}

impl fmt::Display for InitializationFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}

/// What the daemon said about the person's settings while prefrontal started.
pub(super) enum InitialSettings {
    /// It has no managed settings at all.
    NotOffered,
    Delivered(subc_protocol::config::ConfigView),
    /// It refused the settings file.
    Refused(SettingsRefusal),
}

impl From<Option<subc_protocol::config::ConfigView>> for InitialSettings {
    fn from(view: Option<subc_protocol::config::ConfigView>) -> Self {
        view.map_or(Self::NotOffered, Self::Delivered)
    }
}

/// How long one start waits for another program to let go of the store. The
/// service starts a failed prefrontal again within about a second, so without
/// this wait a backup or an open `sqlite3` would use up several starts.
const STORE_WAIT: std::time::Duration = std::time::Duration::from_secs(60);
const STORE_WAIT_SAID_AFTER: std::time::Duration = std::time::Duration::from_secs(5);
const STORE_WAIT_RETRY: std::time::Duration = std::time::Duration::from_millis(250);
pub(super) const WAITING_FOR_STORE: &str =
    "waiting for the store: another program holds it; prefrontal tries for up to 60 seconds before this start fails";

impl CoreHandler {
    fn open_store_once_free(
        &self,
        descriptor: &StorageDescriptor,
    ) -> Result<SharedStore, ModuleError> {
        let waiting = &self.inner.waiting_for_store;
        let started = std::time::Instant::now();
        let opened = loop {
            let opened = open_store(descriptor);
            let held = matches!(
                opened,
                Err(ModuleError::StoreOutOfReach {
                    obstacle: OpenObstacle::Held,
                    ..
                })
            );
            if !held
                || started.elapsed() >= STORE_WAIT
                || self.inner.live_upgrade.decision().is_some()
            {
                break opened;
            }
            if started.elapsed() >= STORE_WAIT_SAID_AFTER && !waiting.swap(true, Ordering::AcqRel) {
                // Spelled out, because the doctor finds log lines by their literal.
                tracing::warn!("waiting for the store: another program holds it; prefrontal tries for up to 60 seconds before this start fails");
            }
            std::thread::sleep(STORE_WAIT_RETRY);
        };
        waiting.store(false, Ordering::Release);
        opened
    }

    pub(super) fn prepare_startup(
        &self,
        descriptor: &StorageDescriptor,
        sqlite_path: PathBuf,
        decision: &BootDecision,
        acked_machine_id: Option<&str>,
    ) -> Result<PreparedStartup, InitializationFailure> {
        let breaker = match decision {
            BootDecision::Normal => None,
            BootDecision::Breaker(evidence) => Some(evidence.clone()),
        };
        let store = if breaker.is_some() {
            damaged_startup::open_read_only(descriptor)
                .map_err(|e| InitializationPhase::StoreOpen.failure(e))?
        } else {
            let store = self
                .open_store_once_free(descriptor)
                .map_err(|e| InitializationPhase::StoreOpen.failure(e))?;
            // Before anything is served, so no reader ever sees the pre-adoption id.
            adopt_daemon_machine_id(&store, acked_machine_id)
                .map_err(|e| InitializationPhase::MachineIdentity.failure(e))?;
            store
        };
        let mut manager = ManagerRuntime::new_with_sqlite_path(
            Arc::clone(&store),
            self.inner.connection_file_path.clone(),
            sqlite_path.clone(),
            rootless_calls_folder(&sqlite_path),
        );
        if breaker.is_none() {
            // A safe-mode start can't record a hold: its store is read-only.
            manager = manager.with_catalog_trust_file(&sqlite_path);
        }
        let manager = Arc::new(manager);
        manager
            .shared_projects_consumer()
            .set_launch_store(Arc::clone(&store));
        if breaker.is_none() {
            if let Err(error) = store.fed_retry_held_on_start() {
                tracing::warn!(%error, "could not reopen held hand-offs for a portability check");
            }
            manager.prepare_projects_registry_on_boot(self.inner.projects_registry.clone());
            manager.check_routing_before_inbox_retries();
            manager.status_line_holder().presence.await_first_read();
            manager
                .work
                .awake
                .note_start(&store, prefrontal_base::clock::now_ms());
            store.begin_automatic_work_replacement_check(prefrontal_base::clock::now_ms());
        }
        Ok(PreparedStartup {
            store,
            manager,
            breaker,
            sqlite_path,
            machine_id: acked_machine_id.map(str::to_owned),
        })
    }

    pub(super) fn initialize(
        &self,
        prepared: PreparedStartup,
        initial_config: impl Into<InitialSettings>,
        project_delivery: Option<ModuleHandle>,
    ) -> Result<Arc<CoreState>, InitializationFailure> {
        let PreparedStartup {
            store,
            manager,
            breaker,
            sqlite_path,
            machine_id,
        } = prepared;
        let mut store_clock = None;
        if breaker.is_none() {
            // node_modules hydration clones only from checkouts whose tasks the
            // ledger shows as finished; it reads task state through this lookup.
            #[cfg(not(test))]
            {
                let ledger = Arc::clone(&store);
                prefrontal_core_module::worktree::install_node_source_state_lookup(Arc::new(
                    move |paths: &[std::path::PathBuf]| {
                        prefrontal_core_module::worktree::node_source_task_states_from_store(
                            ledger.as_ref(),
                            paths,
                        )
                    },
                ));
            }
        }
        let route_contexts: RouteContexts =
            Arc::new(std::sync::Mutex::new(RouteBindings::default()));
        crate::live_upgrade::routes::report_memory(&route_contexts);

        if breaker.is_none() {
            let _ = std::fs::create_dir_all(rootless_calls_folder(&sqlite_path));
        }
        if let Some(handle) = project_delivery {
            manager
                .core_config_files()
                .enable_projects(handle, manager.shared_projects_consumer());
        }
        if breaker.is_none() {
            #[cfg(not(test))]
            prefrontal_core_module::core_config::applied::install_process_settings(Arc::clone(
                manager.core_config_files(),
            ));
            #[cfg(not(test))]
            prefrontal_core_module::remote_workspaces::install(Arc::clone(&store));
        }
        if let Ok(operator_root) = std::env::current_dir() {
            manager.set_operator_root(operator_root);
        }

        if breaker.is_none() {
            manager.rehydrate_non_registry_config();
            match initial_config.into() {
                InitialSettings::Delivered(view) => {
                    manager.apply_managed_settings(view).map_err(|reasons| {
                        InitializationPhase::CoreConfig
                            .failure(ModuleError::Message(reasons.join("; ")))
                    })?;
                }
                InitialSettings::Refused(refusal) => manager.start_on_last_user_settings(refusal),
                InitialSettings::NotOffered => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: the daemon doesn't offer managed settings (no config.gate), so prefrontal runs on its built-in defaults and ignores prefrontal.jsonc"
                    );
                    manager.core_config_files().use_builtin_defaults();
                }
            }
        }

        if breaker.is_none() {
            #[cfg(test)]
            if let Some(hold) = self.inner.startup_hold.get() {
                hold.before_recovery();
            }
            if let Some(decision) = self.inner.live_upgrade.decision() {
                return Err(InitializationPhase::ManagerRehydrate.failure(decision.into_error()));
            }
            store
                .rehydrate_computer_replacement(now_ms() as i64)
                .map_err(|error| {
                    InitializationPhase::ManagerRehydrate.failure(ModuleError::Message(format!(
                        "rehydrate computer replacement: {error}"
                    )))
                })?;
            store
                .set_cadence_silence_loops_enabled(now_ms() as i64)
                .map_err(|error| {
                    InitializationPhase::ManagerRehydrate.failure(ModuleError::Message(format!(
                        "enable module-owned cadence loops: {error}"
                    )))
                })?;
            manager.reconcile_persona_releases_on_boot().map_err(|e| {
                InitializationPhase::ManagerRehydrate.failure(ModuleError::Message(format!(
                    "reconcile persona releases: {}",
                    e.message
                )))
            })?;
            let (reattached, requeued) = manager.rehydrate_on_boot().map_err(|e| {
                InitializationPhase::ManagerRehydrate.failure(ModuleError::Message(format!(
                    "rehydrate_on_boot failed: {}",
                    e.message
                )))
            })?;
            if reattached + requeued > 0 {
                eprintln!("[{PREFRONTAL_MODULE_ID}] rehydrated {reattached} reattached + {requeued} requeued tasks on boot");
            }
            // Before the timers start, so that none of them takes the default of such a question.
            if let Err(error) = store.stop_countdowns_of_kept_asks() {
                eprintln!("[{PREFRONTAL_MODULE_ID}] the countdowns of questions kept for later still run: {error}");
            }
            // Also before the timers and before any connection: a store that went back must
            // not act on what it only seems to know.
            let folder = sqlite_path.parent().unwrap_or(Path::new("."));
            store_clock = prefrontal_core_module::store_set_back::start(
                &store,
                folder,
                prefrontal_base::store_clock::outside_file(folder),
                machine_id.as_deref(),
                now_ms() as i64,
            )
            .inspect_err(|error| {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: whether the store is an older copy couldn't be checked: {error}");
            })
            .ok();
            if store_clock.is_some()
                && machine_id
                    .as_deref()
                    .is_some_and(|id| crate::MachineId::parse(id).is_ok())
            {
                if let Err(error) = crate::restored_start::machine_done(&store, now_ms() as i64) {
                    tracing::warn!(%error, "restore could not record the adopted machine id");
                }
            }
            prefrontal_core_module::scope_owner::scope_set_changed();
        }

        let mut background_tasks =
            start_background_tasks(&manager, Arc::clone(&store), breaker.is_some());
        let (reader_bus, reader_connection) = tokio::sync::watch::channel(None);
        if let Some(started) = store_clock {
            background_tasks
                ._handles
                .push(prefrontal_core_module::store_set_back::spawn(
                    Arc::clone(&manager),
                    Arc::clone(&store),
                    started,
                    reader_connection,
                ));
        }
        if breaker.is_none() {
            background_tasks
                ._handles
                .push(prefrontal_core_module::work_score_report::spawn_fill(
                    Arc::clone(&store),
                ));
        }
        let bus_health = Arc::new(std::sync::Mutex::new(
            prefrontal_core_module::bus::health::BusHealth::default(),
        ));
        let consent_client = manager.consent_client();
        match &consent_client {
            Some(client) => {
                bus_health.lock().expect("bus health poisoned").consent =
                    Some(Arc::clone(&client.health));
            }
            None => {
                bus_health.lock().expect("bus health poisoned").consent =
                    Some(Arc::new(arc_swap::ArcSwap::from_pointee(
                        prefrontal_core_module::consent_client::ConsentLedger {
                            unavailable_cause: Some("store_unavailable".into()),
                            ..Default::default()
                        },
                    )));
            }
        }
        if breaker.is_none() {
            background_tasks._handles.push(crate::project_folder::spawn(
                Arc::clone(&manager),
                Arc::clone(&store),
            ));
            background_tasks
                ._handles
                .push(crate::app_operation::project_removal::spawn_expiry(
                    &manager,
                    Arc::clone(&store),
                ));
            let (wake, worker) = crate::import_run_app::Wake::start(&manager, Arc::clone(&store));
            let _ = background_tasks.import_runs.set(wake);
            background_tasks._handles.push(worker);
            let quick = background_tasks.quick_sessions.get_or_init(|| {
                Arc::new(crate::app_operation::quick_sessions::Service::new(
                    Arc::clone(&store),
                ))
            });
            quick.follow_runs(prefrontal_core_module::bus::run_events(&manager), &manager);
            background_tasks._handles.push(crate::restored_start::spawn(
                Arc::clone(&store),
                manager.shared_projects_consumer(),
                Arc::clone(quick),
            ));
            background_tasks
                ._handles
                .push(crate::restored_start::spawn_moves(
                    Arc::clone(&store),
                    Arc::clone(&manager),
                ));
            background_tasks
                ._handles
                .push(crate::restored_start::spawn_chats(
                    Arc::clone(&store),
                    prefrontal_core_module::harness_move_clients::restore_chat_client(Arc::clone(
                        &manager,
                    )),
                ));
            background_tasks
                ._handles
                .push(prefrontal_core_module::bus::start(
                    Arc::clone(&store),
                    Arc::clone(&manager),
                    self.inner.connection_file_path.clone(),
                    Arc::clone(&bus_health),
                    reader_bus,
                ));
        }
        let projects_consumer = manager.shared_projects_consumer();
        let catalog = Arc::new(
            prefrontal_core_module::catalog_consumer::CatalogConsumer::new(
                Arc::new(
                    prefrontal_core_module::catalog_consumer::SubcCatalogWire::new(
                        self.inner.connection_file_path.clone(),
                        sqlite_path.parent().unwrap_or(Path::new(".")).to_path_buf(),
                    ),
                ),
                prefrontal_core_module::catalog_blob::BlobCache::for_database(&sqlite_path),
            ),
        );
        let catalog = manager.persona.attach_catalog_consumer(catalog);
        Ok(Arc::new(CoreState {
            tool_control: Default::default(),
            store,
            catalog: Some(catalog),
            manager: Arc::clone(&manager),
            harness_switch_drivers: OnceLock::from(
                prefrontal_core_module::harness_move_clients::registry(&manager),
            ),
            breaker: breaker.into(),
            _background_tasks: background_tasks,
            bus_health,
            projects_consumer,
            route_contexts,
        }))
    }

    pub(super) async fn start_scope_owner(&self, startup: &PreparedStartup, handle: &ModuleHandle) {
        if startup.breaker.is_some() {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] scope.sync skipped: breaker boot; core runs unscoped"
            );
            return;
        }
        let on_behalf_of_agent_supported = handle
            .daemon_supports(prefrontal_core_module::scope_owner::ON_BEHALF_OF_AGENT_CAPABILITY);
        let worker_runs_supported =
            handle.daemon_supports(prefrontal_core_module::scope_owner::WORKER_RUNS_CAPABILITY);
        let bind_proof_supported = handle
            .daemon_supports(prefrontal_core_module::scope_bind_proof::CAP_SCOPE_BIND_PROOF_V2);
        let replace_if_idle_supported =
            handle.daemon_supports(subc_protocol::manifest::CAP_SCOPE_REPLACE_IF_IDLE_V1);
        let scope_workdir_supported =
            handle.daemon_supports(subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY);
        let manager = &startup.manager;
        let mut owner = prefrontal_core_module::scope_owner::ScopeOwner::new(
            Arc::clone(&startup.store),
            handle.clone(),
            self.inner.module_id.clone(),
        )
        .with_scope_workdir(scope_workdir_supported, manager.shared_projects_consumer())
        .with_on_behalf_of_agent_supported(on_behalf_of_agent_supported)
        .with_worker_runs_supported(worker_runs_supported)
        .with_scope_apply_supported(self.inner.scope_apply_supported.load(Ordering::Acquire))
        .with_bind_proof_supported(bind_proof_supported)
        .with_replace_if_idle_supported(replace_if_idle_supported)
        .with_withdraw_port(manager.clone())
        .with_flow_catalog_port(manager.clone())
        .with_session_tools_port(manager.clone());
        if let Some(client) = manager.consent_client() {
            owner = owner.with_consent_client(client);
        }
        // Give the durable scope set the first pass before recovery touches it.
        // If publication is unavailable, normal sync-loop retries take over;
        // a refused or unsupported first pass must not stop core from booting.
        let owner = Arc::new(owner);
        prefrontal_core::held_memory::track(&owner);
        self.register_upgrade_scope_owner(&owner, handle);
        let mut view = owner.synced_view();
        self.start_initial_sync(owner, handle);
        tokio::select! {
            _ = handle.closed() => {}
            _ = view.wait_for(|view| view.passes != 0) => {}
        }
    }

    pub(crate) fn spawn_connection_refreshes(
        &self,
        state: &CoreState,
        closed: prefrontal_base::subscription_hub::connection::Closed,
        import_done: Arc<std::sync::atomic::AtomicBool>,
        location_position: prefrontal_base::entorhinal_residence::WatchPosition,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        if state.breaker.is_some() {
            return Vec::new();
        }
        let spend_limits = tokio::spawn({
            let manager = state.manager.clone();
            let closed = closed.clone();
            async move {
                tokio::select! {
                    _ = closed => {},
                    _ = prefrontal_core_module::spend_limit_notices::follow(manager) => {},
                }
            }
        });
        let ability_automations = tokio::spawn({
            let manager = state.manager.clone();
            let closed = closed.clone();
            async move {
                tokio::select! {
                    _ = closed => {},
                    _ = prefrontal_core_module::ability_automations::follow(manager) => {},
                }
            }
        });
        let project_files = tokio::spawn({
            let connection_file = self.inner.connection_file_path.clone();
            let store = Arc::clone(&state.store);
            let closed = closed.clone();
            async move {
                tokio::select! {
                    _ = closed => {},
                    _ = prefrontal_core_module::project_files_watch::follow(&store, &connection_file) => {},
                }
            }
        });
        let agent_move_sweep = tokio::spawn(prefrontal_core_module::agent_move::sweep_on_timer(
            Arc::clone(&state.store),
            closed.clone(),
        ));
        let sealed_parts = tokio::spawn({
            let store = Arc::clone(&state.store);
            let service = state.manager.session_service();
            let closed = closed.clone();
            async move {
                tokio::select! {
                    _ = closed => {},
                    _ = prefrontal_base::sealed_part_registration::follow(&store, &service) => {},
                }
            }
        });
        let entorhinal_changes = state.manager.entorhinal_changes();
        let mail = tokio::spawn({
            let manager = Arc::clone(&state.manager);
            let marker = entorhinal_changes.mail();
            let closed = closed.clone();
            async move {
                tokio::select! {
                    _ = closed => {},
                    _ = prefrontal_core_module::mail_assignments::follow(Arc::clone(&manager), marker) => {},
                }
                if let Err(error) = manager.store.mark_mail_assignments_unknown() {
                    tracing::warn!(%error, "could not hold Mail notices after disconnect");
                }
            }
        });
        let replacement = tokio::spawn({
            let store = Arc::clone(&state.store);
            let closed = closed.clone();
            let connection_file = self.inner.connection_file_path.clone();
            let catalog = state.manager.catalog_consumer();
            let residence_wake = entorhinal_changes.agent_waiting();
            async move {
                let follow = prefrontal_core_module::callosum_consumer::replacement::follow(
                    &connection_file,
                    &catalog,
                    &store,
                    |row| match store.observe_computer_replacement(row, now_ms() as i64) {
                        Ok(true) => {
                            residence_wake.notify_one();
                            true
                        }
                        Ok(false) => true,
                        Err(error) => {
                            tracing::warn!(%error, "could not record computer replacement");
                            false
                        }
                    },
                );
                tokio::select! { _ = closed => {}, _ = follow => {} }
            }
        });
        let replacement_work = tokio::spawn({
            let manager = Arc::clone(&state.manager);
            let switches = harness_switch_app::drivers(state).clone();
            let closed = closed.clone();
            async move {
                tokio::select! {
                    _ = closed => {},
                    _ = async {
                        let mut interval = tokio::time::interval(std::time::Duration::from_secs(2));
                        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        loop {
                            interval.tick().await;
                            if let Err(error) = manager.sweep_computer_replacement(&switches).await {
                                tracing::warn!(message=%error.message, "could not reconcile work on a replaced computer");
                            }
                        }
                    } => {},
                }
            }
        });
        let project_removal = crate::app_operation::project_removal::spawn_receipts(
            state,
            entorhinal_changes.project_removal(),
            closed.clone(),
        );
        let install_roles = state.catalog.as_ref().map(|catalog| {
            let catalog = Arc::clone(catalog);
            let manager = Arc::clone(&state.manager);
            let store = Arc::clone(&state.store);
            let wake = entorhinal_changes.catalog_install();
            let installed_wake = entorhinal_changes.catalog_installed();
            let closed = closed.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = closed => {},
                    _ = catalog.follow_install_roles(&wake) => {},
                    _ = catalog.follow_installed_flows(&installed_wake) => {},
                    _ = manager.follow_catalog_plan_changes(&catalog) => {},
                    _ = manager.follow_catalog_flows(&catalog) => {},
                    // Use reports are not needed for start-up: leave the
                    // pooled readers to start-up until the first recovery
                    // pass has finished.
                    _ = async {
                        manager.first_recovery_pass_done().await;
                        catalog.follow_catalog_uses(&store, |installed, locked, agent| {
                            prefrontal_core_module::agent_configuration::catalog_use_candidate(&store, installed, locked, agent)
                        }).await
                    } => {},
                }
            })
        });
        let residence = prefrontal_core_module::entorhinal_residence::spawn(
            Arc::clone(&state.store),
            self.inner.connection_file_path.clone(),
            prefrontal_core_module::entorhinal_sessions::SubcSessionService::new(
                &self.inner.connection_file_path,
                state.manager.catalog_consumer(),
            ),
            state.projects_consumer.clone(),
            closed.clone(),
            location_position,
            entorhinal_changes.agent_waiting(),
        );
        let placement_changed = entorhinal_changes.registry().changed();
        let profile = prefrontal_core_module::user_profile::spawn_refresh(
            Arc::clone(&state.store),
            self.inner.connection_file_path.clone(),
            state.manager.catalog_consumer(),
            entorhinal_changes.profile(),
            closed.clone(),
        );
        let placement = prefrontal_core_module::projects_consumer::spawn_agent_placement_refresh(
            Arc::clone(&state.store),
            state.projects_consumer.clone(),
            entorhinal_changes.registry(),
            closed.clone(),
        );
        let manager = Arc::clone(&state.manager);
        let retirement_wake = Arc::new(tokio::sync::Notify::new());
        let pull = prefrontal_core_module::agent_identity_consumer::IdentityPull::new(
            Arc::clone(&state.store),
            placement_changed,
            Arc::new(move || manager.activate_agent_identity_replica()),
        )
        .with_retirement_wake(Arc::clone(&retirement_wake));
        let approval_runner = tokio::spawn({
            let store = Arc::clone(&state.store);
            let manager = Arc::clone(&state.manager);
            let retirement_wake = Arc::clone(&retirement_wake);
            let closed = closed.clone();
            manager.seed_packs_of_recent_hires(crate::now_ms() as i64);
            async move {
                tokio::select! {
                    _ = closed => {},
                    _ = crate::dispatch::agent_hire::run_approval_runner(store, manager, retirement_wake) => {},
                }
            }
        });
        let manager = Arc::clone(&state.manager);
        let cleanup_closed = closed.clone();
        let drivers = harness_switch_app::drivers(state).clone();
        let retirement = tokio::spawn(async move {
            tokio::select! {
                _ = cleanup_closed => {},
                _ = manager.run_retired_agent_cleanup(&retirement_wake, &drivers) => {},
            }
        });
        let store = Arc::clone(&state.store);
        let relay = state.manager.assertion_identity_relay();
        let connection_file = self.inner.connection_file_path.clone();
        let project_root = connection_file
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();
        let identity = tokio::spawn(async move {
            let startup = async {
                // A failure that can't pass by itself ends the import for this
                // process. The pull loop can still observe an operator's later
                // import or adoption of the registry.
                if !import_done.load(Ordering::Acquire) {
                    prefrontal_core_module::manager_runtime::finish_agent_identity_zero_import(
                        &store,
                        relay.as_ref(),
                    )
                    .await;
                    import_done.store(true, Ordering::Release);
                }
                let connector =
                    prefrontal_core_module::agent_identity_consumer::SubcIdentityConnector {
                        connection_file,
                        project_root,
                    };
                tokio::join!(
                    prefrontal_base::agent_identity_relay::remove_adopted_zero_import_file(&store),
                    pull.run(&connector),
                );
            };
            tokio::select! { _=closed=>{}, _=startup=>{} }
        });
        vec![
            agent_move_sweep,
            sealed_parts,
            spend_limits,
            ability_automations,
            project_files,
            replacement,
            replacement_work,
            residence,
            profile,
            placement,
            identity,
            retirement,
            approval_runner,
            project_removal,
            mail,
        ]
        .into_iter()
        .chain(install_roles)
        .collect()
    }
}
