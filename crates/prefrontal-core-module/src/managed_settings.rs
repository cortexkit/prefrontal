//! Startup and delivery for daemon-owned settings.

use super::*;
use crate::startup::{InitialSettings, PreparedStartup};
use prefrontal_core_module::core_config::{self, applied, schema};
use subc_client_rs::{
    config::{ConfigDeclareRequest, ConfigError, ConfigState, ConfigView, CONFIG_GATE_CAPABILITY},
    ModuleHandle, SubcConsumer,
};

const STARTUP_WAIT: std::time::Duration = std::time::Duration::from_secs(15);

pub(super) fn declaration() -> ConfigDeclareRequest {
    ConfigDeclareRequest::new(
        schema::core_config_schema().clone(),
        core_config::global_config_path().to_string_lossy(),
        vec![],
    )
}

/// Settings this start converted in the user file, kept until the one notice
/// that lists every converted settings file is sent.
static USER_FILE_CHANGES: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Convert an old-shape user file once, before the schema is declared, and
/// say in the log what changed or why the file was left alone.
pub(super) fn convert_old_user_settings() {
    let path = core_config::global_config_path();
    let data = core_config::convert::backup_directory();
    match core_config::convert::convert_user_file(&path, &data) {
        Ok(changes) => {
            for pointer in &changes {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] converted {pointer} in {} to the managed settings shape",
                    path.display()
                );
            }
            USER_FILE_CHANGES
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .extend(
                    changes
                        .into_iter()
                        .map(|change| format!("{}: {change}", path.display())),
                );
        }
        Err(reason) => eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: {} was left untouched and still has the old settings shape: {reason}",
            path.display()
        ),
    }
}

/// How long startup keeps trying to reach the projects registry to find the
/// workspace and project settings files.
const REGISTRY_ATTEMPTS: u32 = 30;
const REGISTRY_RETRY: std::time::Duration = std::time::Duration::from_secs(2);

/// Convert the settings file of every registered workspace and project, then
/// send one notice that lists what this start converted, the user file
/// included. Projects whose settings were already requested are asked for
/// again, so a view the old file had refused arrives.
pub(super) fn spawn_settings_conversion(
    manager: &Arc<ManagerRuntime>,
    store: SharedStore,
) -> tokio::task::JoinHandle<()> {
    let manager = Arc::clone(manager);
    tokio::spawn(async move {
        let mut changes = std::mem::take(
            &mut *USER_FILE_CHANGES
                .lock()
                .unwrap_or_else(|error| error.into_inner()),
        );
        let mut found = None;
        for attempt in 1..=REGISTRY_ATTEMPTS {
            match manager.shared_projects_consumer().load().enumerate().await {
                Ok(enumeration) => {
                    found = Some(enumeration);
                    break;
                }
                Err(_) if attempt < REGISTRY_ATTEMPTS => tokio::time::sleep(REGISTRY_RETRY).await,
                Err(cause) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: couldn't list workspaces and projects to convert their settings files ({cause:?}); they are converted at the next start"
                ),
            }
        }
        let mut layer_files_changed = false;
        if let Some(enumeration) = found {
            let data = core_config::convert::backup_directory();
            let roots: std::collections::BTreeSet<String> = enumeration
                .workspaces
                .iter()
                .filter_map(|workspace| workspace.root.clone())
                .chain(
                    enumeration
                        .projects
                        .iter()
                        .flat_map(|project| project.roots.iter().cloned()),
                )
                .collect();
            for root in roots {
                let path = core_config::paths::project_config_path(Path::new(&root));
                match core_config::convert::convert_layer_file(&path, &data) {
                    Ok(converted) => {
                        layer_files_changed |= !converted.is_empty();
                        for change in converted {
                            eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] converted {change} in {} to the current settings",
                                path.display()
                            );
                            changes.push(format!("{}: {change}", path.display()));
                        }
                    }
                    Err(reason) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: {} was left untouched and still has old settings: {reason}",
                        path.display()
                    ),
                }
            }
        }
        if layer_files_changed {
            manager.core_config_files().refresh_bound();
        }
        if let Err(error) = store.raise_settings_conversion_notice(&changes, now_ms() as i64) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: couldn't send the notice about converted settings files: {error}"
            );
        }
    })
}

pub(super) fn log_delivery_error(error: &ConfigError) {
    match error {
        ConfigError::Refused(body) => tracing::warn!(code = %body.code, "Managed settings refused"),
        ConfigError::Protocol(_) => tracing::warn!("Invalid managed settings reply"),
        _ => tracing::warn!(%error, "Managed settings delivery failed"),
    }
}

fn refusal(code: String, reason: String) -> SettingsRefusal {
    SettingsRefusal {
        code,
        reason,
        at_ms: now_ms() as i64,
    }
}

/// The refusal in a delivery state, if it's one that only a changed file or an
/// approval ends. The other states announce a view that follows by itself.
fn refusal_in_state(state: ConfigState) -> Option<SettingsRefusal> {
    match state {
        ConfigState::ConfigGated { refusal: body, .. } => Some(refusal(body.code, body.message)),
        ConfigState::Failed { reasons, .. } => {
            Some(refusal("apply_failed".into(), reasons.join(" ")))
        }
        _ => None,
    }
}

pub(super) fn log_project_config_state(project_id: &str, state: &ConfigState) {
    tracing::info!(
        project_id,
        status = state.as_str(),
        "Managed project settings delivery state"
    );
}

fn stopped() -> Vec<String> {
    vec![
        "prefrontal is restarting and can't apply settings now; it reads them again when it starts."
            .into(),
    ]
}

impl CoreHandler {
    /// The daemon refused the person's settings file. A start that waits for the
    /// settings goes on without them; a running prefrontal keeps what it has.
    pub(super) fn note_user_config_error(&self, error: ConfigError) {
        if let ConfigError::Refused(body) = error {
            self.note_user_refusal(refusal(body.code, body.message));
        }
    }

    fn note_user_refusal(&self, refusal: SettingsRefusal) {
        match self.state() {
            // Read-only prefrontal refuses every view itself; the file is fine.
            Some(state) if state.breaker.is_some() => {}
            Some(state) => state.manager.core_config_files().note_user_refused(refusal),
            None => {
                self.inner.initial_refusal.send_replace(Some(refusal));
            }
        }
    }

    pub(super) fn note_user_config_state(&self, state: ConfigState) {
        if let Some(refusal) = refusal_in_state(state) {
            self.note_user_refusal(refusal);
        }
    }

    pub(super) fn note_project_config_error(&self, project: &str, error: ConfigError) {
        let refusal = match error {
            ConfigError::Refused(body) => Some(refusal(body.code, body.message)),
            _ => None,
        };
        self.note_project_unavailable(project, refusal);
    }

    pub(super) fn note_project_config_state(&self, project: &str, state: ConfigState) {
        // These states come with a view that was applied.
        if !matches!(
            state,
            ConfigState::Unstamped(_) | ConfigState::Pending(_) | ConfigState::Active(_)
        ) {
            self.note_project_unavailable(project, refusal_in_state(state));
        }
    }

    fn note_project_unavailable(&self, project: &str, refusal: Option<SettingsRefusal>) {
        if let Some(state) = self.state().filter(|state| state.breaker.is_none()) {
            state
                .manager
                .core_config_files()
                .note_project_unavailable(project, refusal);
        }
    }

    /// Apply a view to the running prefrontal, or hand it back while it starts.
    fn apply_to_running(
        &self,
        view: ConfigView,
    ) -> Result<Result<Result<(), Vec<String>>, ConfigView>, Vec<String>> {
        self.inner.live_upgrade.apply_settings(view, |view, resumed_user| {
            match self.state() {
                Some(state) if state.breaker.is_some() => Ok(Err(vec![
                    "Prefrontal is serving reads only after a failed start, so it can't apply new settings now.".into(),
                ])),
                Some(state) => {
                    if resumed_user && state.manager.core_config_files().user_view().as_deref() == Some(&view) {
                        return Ok(Ok(()));
                    }
                    Ok(state.manager.apply_managed_settings(view))
                }
                None => Err(view),
            }
        }).map_err(|_| stopped())
    }

    pub(super) async fn apply_daemon_config(&self, view: ConfigView) -> Result<(), Vec<String>> {
        let view = match self.apply_to_running(view)? {
            Ok(applied) => return applied,
            Err(view) => view,
        };
        if view.project_id.is_some() {
            return Err(vec![
                "Prefrontal hasn't applied the user settings yet, so it can't apply a project's settings.".into(),
            ]);
        }
        schema::validate_effective(&view.effective).map_err(|issue| vec![issue.message])?;
        let (ready, initialized) = tokio::sync::oneshot::channel();
        let failure =
            || vec!["Prefrontal didn't finish applying the settings it started with.".into()];
        let Ok(permit) = self
            .inner
            .initial_config
            .get()
            .ok_or_else(failure)?
            .reserve()
            .await
        else {
            // The start finished without waiting for this view.
            return self
                .apply_to_running(view)?
                .unwrap_or_else(|_| Err(failure()));
        };
        self.inner
            .live_upgrade
            .while_running(|| permit.send((view, ready)))
            .map_err(|_| stopped())?;
        initialized.await.map_err(|_| failure())?
    }

    pub(super) async fn startup_with_config(
        &self,
        handle: &ModuleHandle,
        initial: &mut tokio::sync::mpsc::Receiver<InitialConfig>,
    ) -> Result<(), ModuleError> {
        let ack = self.inner.startup_ack.get().ok_or_else(|| {
            ModuleError::Message("Prefrontal started without the daemon's startup reply.".into())
        })?;
        let ack = ack.clone();
        let handler = self.clone();
        let prepare = async {
            let (attempt, prepared) = startup_blocking(move || handler.prepare_hello(&ack)).await?;
            self.start_scope_owner(&prepared, handle).await;
            Ok::<_, ModuleError>((attempt, prepared))
        };
        let ((attempt, prepared), (settings, complete)) =
            tokio::try_join!(prepare, self.receive_initial_config(handle, initial))?;
        let projects = !matches!(settings, InitialSettings::NotOffered)
            && self.daemon_has_project_settings(handle).await;
        let result = self
            .finish_hello(attempt, prepared, handle, settings, projects)
            .await;
        if let Some(complete) = complete {
            let _ = complete.send(
                result
                    .as_ref()
                    .map(|_| ())
                    .map_err(|_| vec!["Prefrontal couldn't start with these settings.".into()]),
            );
        }
        result?;
        // A corrected file can arrive while a start goes on without it. After the
        // close, no view can be left waiting for a start that is over.
        initial.close();
        while let Some((view, complete)) = initial.recv().await {
            let _ = complete.send(self.apply_daemon_config(view).await);
        }
        // The daemon routes to prefrontal from here on. Not earlier: `on_bind`
        // refuses every route until `finish_hello` has published the shared state,
        // which it does after the store steps, and a scoped route needs the scopes
        // that `start_scope_owner` published before those steps. Not later: what
        // still runs now (indexes, recovery passes, the foreign key scan) works
        // beside requests and can take minutes.
        //
        // A start with a tripped breaker comes through here too. It has skipped the
        // store steps and the scope sync, but it answers reads, and its health says
        // what is wrong. A start that fails returns above and ends the process.
        self.declare_ready(handle);
        Ok(())
    }

    async fn receive_initial_config(
        &self,
        handle: &ModuleHandle,
        initial: &mut tokio::sync::mpsc::Receiver<InitialConfig>,
    ) -> Result<
        (
            InitialSettings,
            Option<tokio::sync::oneshot::Sender<Result<(), Vec<String>>>>,
        ),
        ModuleError,
    > {
        if !handle.daemon_supports(CONFIG_GATE_CAPABILITY) {
            return Ok((InitialSettings::NotOffered, None));
        }
        let mut refused = self.inner.initial_refusal.subscribe();
        let answered = tokio::time::timeout(STARTUP_WAIT, async {
            tokio::select! {
                biased;
                delivered = initial.recv() => delivered
                    .map(|(view, complete)| (InitialSettings::Delivered(view), Some(complete))),
                refusal = refused.wait_for(Option::is_some) => refusal
                    .ok()
                    .and_then(|refusal| refusal.clone())
                    .map(|refusal| (InitialSettings::Refused(refusal), None)),
            }
        })
        .await;
        answered.ok().flatten().ok_or_else(|| {
            ModuleError::Message(
                "The daemon didn't deliver prefrontal's user settings within 15 seconds of start, so prefrontal stopped. The settings screen shows whether prefrontal.jsonc was refused."
                    .into(),
            )
        })
    }

    async fn daemon_has_project_settings(&self, handle: &ModuleHandle) -> bool {
        if handle.daemon_supports(applied::PROJECT_SETTINGS) {
            return true;
        }
        tokio::time::timeout(applied::VIEW_WAIT, async {
            let consumer =
                SubcConsumer::connect(&self.inner.connection_file_path, Default::default())
                    .await
                    .ok()?;
            consumer.server_describe().await.ok()
        })
        .await
        .ok()
        .flatten()
        .is_some_and(|reply| {
            reply
                .capabilities
                .iter()
                .any(|capability| capability == applied::PROJECT_SETTINGS)
        })
    }

    fn prepare_hello(
        &self,
        ack: &ModuleHelloAckBody,
    ) -> Result<(BootAttempt, PreparedStartup), ModuleError> {
        let descriptor = resolve_storage_descriptor(&ack.storage)
            .unwrap_or_else(|error| panic!("prefrontal-core storage resolution failed: {error}"));
        let sqlite_path = match &descriptor.backend {
            StorageBackend::Sqlite { path } => PathBuf::from(path),
            _ => panic!("prefrontal-core requires a SQLite store"),
        };
        #[cfg(feature = "heap-profile")]
        if let Some(data_dir) = sqlite_path.parent() {
            if let Err(error) = prefrontal_core_module::heap_profile::start_high_water_monitor(
                data_dir.to_path_buf(),
            ) {
                tracing::warn!(%error, "heap high-water monitor could not start");
            }
        }
        let attempt =
            BootAttempt::begin(boot_breaker::ledger_path_for_store(&sqlite_path), now_ms());
        match self.prepare_startup(
            &descriptor,
            sqlite_path,
            attempt.decision(),
            ack.machine_id.as_deref(),
        ) {
            Ok(prepared) => Ok((attempt, prepared)),
            Err(error) => {
                error.record(&attempt);
                Err(error.error)
            }
        }
    }

    async fn finish_hello(
        &self,
        attempt: BootAttempt,
        prepared: PreparedStartup,
        handle: &ModuleHandle,
        settings: impl Into<InitialSettings>,
        projects: bool,
    ) -> Result<(), ModuleError> {
        let settings = settings.into();
        let handler = self.clone();
        let project_delivery = projects.then(|| handle.clone());
        let ledger_path = prepared.boot_ledger_path();
        let (attempt, state) = startup_blocking(move || {
            let state = handler
                .initialize(prepared, settings, project_delivery)
                .map_err(|error| {
                    let _ = handler
                        .inner
                        .live_upgrade
                        .while_running(|| error.record(&attempt));
                    error.error
                });
            (attempt, state)
        })
        .await;
        let state = self
            .inner
            .live_upgrade
            .while_running(|| {
                let state = state?;
                self.start_scope_dependents(&state, handle);
                let published = self.inner.state.set(Arc::clone(&state)).is_ok();
                if state.breaker.is_none() && published {
                    #[cfg(test)]
                    tests::BOARD_HISTORY_SPAWNS.with(|count| count.set(count.get() + 1));
                    super::startup::spawn_board_history_worker(&state);
                    super::startup::spawn_harness_switch_recovery(&state);
                    super::startup::spawn_runner_head_orphan_sweep(&state);
                    super::app_operation::quick_sessions::resume_deletes(&state);
                    // Deferred schema changes take the writer. Start them only once the
                    // store is serving and initialization needs no more writes.
                    super::startup::spawn_inbox_delivery_retention_indexes(&state);
                    super::startup::spawn_deferred_migration_indexes(&state);
                    super::startup::spawn_legacy_room_post_table_drop(&state);
                    super::startup::spawn_first_send_backfill(&state);
                    super::startup::spawn_persona_render_age_index(&state);
                    super::startup::spawn_payload_archive_indexes(&state);
                    super::startup::spawn_mason_anchor_index(&state);
                    super::startup::spawn_waiting_review_indexes(&state);
                    super::startup::spawn_room_unread_index(&state);
                    super::startup::spawn_sidekick_journal_retention_indexes(&state);
                }
                Ok::<_, ModuleError>(state)
            })
            .map_err(|decision| decision.into_error())??;
        if matches!(attempt.decision(), BootDecision::Normal) {
            startup_blocking(move || attempt.clear_after_healthy_boot()).await;
        }
        if state.breaker.is_none() {
            // The serving state is published first; the scan never delays
            // route admission or health and never borrows the writer.
            let _ = self.inner.live_upgrade.while_running(|| {
                tokio::spawn(async move {
                    run_background_foreign_key_check(&state, &ledger_path).await;
                });
            });
        }
        Ok(())
    }
}

// The SDK's frame reader is polled alongside startup. Blocking there prevents
// it from handling even a bind that only needs a retryable refusal.
async fn startup_blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    match tokio::task::spawn_blocking(work).await {
        Ok(result) => result,
        Err(error) => std::panic::resume_unwind(error.into_panic()),
    }
}

#[cfg(test)]
mod vectors;

#[cfg(test)]
#[path = "runtime_tests/others/harness_switch_wiring.rs"]
mod harness_switch_wiring;

#[cfg(test)]
mod refused_tests;
#[cfg(test)]
mod tests;

/// Validate the user file locally without changing it or connecting.
pub(super) fn check_core_config_files() -> Result<(), ModuleError> {
    use prefrontal_core_module::core_config::paths;
    let path = paths::global_config_path();
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("core config check: no global file at {}", path.display());
            return Ok(());
        }
        Err(error) => {
            return Err(ModuleError::Message(format!(
                "core config check: cannot read {}: {error}",
                path.display()
            )))
        }
    };
    let changed = check_core_config_text(&path, &text).map_err(ModuleError::Message)?;
    if !changed.is_empty() {
        eprintln!(
            "core config check: startup will convert {} once, changing {}",
            path.display(),
            changed.join(", ")
        );
    }
    eprintln!("core config check passed for {}", path.display());
    Ok(())
}

/// Startup converts a legacy user file once before declaring the schema, so the
/// check validates the converted text. Returns the paths that conversion changes.
pub(crate) fn check_core_config_text(
    path: &std::path::Path,
    text: &str,
) -> Result<Vec<String>, String> {
    use prefrontal_core_module::core_config::{self, convert, ConfigRefusal};
    let (text, changed) = match convert::converted(text) {
        Ok(Some((converted, changed))) => (converted, changed),
        Ok(None) => (text.to_owned(), Vec::new()),
        Err(reason) => {
            return Err(format!(
                "core config check: {} can't be converted to the current settings: {reason}",
                path.display()
            ))
        }
    };
    core_config::parse_config_text(&text)
        .map(|_| changed)
        .map_err(|issues| {
            ConfigRefusal {
                file: path.to_owned(),
                issues,
            }
            .message()
        })
}

/// Request an applied view for the bound project. Diagnostic queries still
/// answer even if the daemon refuses the project's first settings view.
pub(super) async fn project_config_refusal(
    manager: &ManagerRuntime,
    route: Option<&RouteContext>,
    method: Option<&str>,
) -> Option<prefrontal_core_module::core_config::ConfigRefusal> {
    let route = route?;
    let caller = route.caller_project_from_stamp_or_unstamped_route();
    let result = match (caller.folder, caller.project_id) {
        (Some(root), None) => manager.core_config_files().ensure_root(root).await,
        (folder, project) => manager.serve_core_config_project(folder, project).await,
    };
    match result {
        Ok(()) => None,
        Err(_) if method.is_some_and(breaker_allows_method) => None,
        Err(refusal) => Some(refusal),
    }
}

/// Resolve the same caller directory the synchronous ask policy code will use.
pub(super) async fn ensure_ask_settings(
    state: &CoreState,
    method: &str,
    params: &Value,
    route_root: Option<&Path>,
) -> Result<(), core_config::ConfigRefusal> {
    if matches!(method, "ask.record" | "ask.update_user_ask") {
        if let Some(root) = dispatch::resolve_caller_directory(params, route_root, &state.store) {
            state
                .manager
                .core_config_files()
                .ensure_root(Path::new(&root))
                .await?;
        }
    }
    Ok(())
}

/// A stored plan or program grant cannot keep a tool enabled after config removes it.
/// Read config without fetching provider catalogs: an unavailable provider must not
/// cause this check to reject tools that the current config still exposes.
pub(super) fn check_current_tool_config(
    state: &CoreState,
    root: &Path,
    name: &str,
) -> Result<(), subc_protocol::ErrorBody> {
    let settings = state.manager.core_config_files();
    let config = settings
        .latest(Some(root))
        .map_err(|error| subc_protocol::ErrorBody::new(error.token(), error.message()))?;
    prefrontal_core_module::persona::tool_surface::check_call_config(settings, &config, name)
}

fn head_settings_root(
    state: &CoreState,
    route: &RouteContext,
    name: &str,
) -> Result<Option<PathBuf>, subc_protocol::ErrorBody> {
    let root = route.caller_project_from_stamp_or_unstamped_route().folder;
    let registered_head = if route.scope.is_none() {
        match prefrontal_core_module::head_directory::HeadDirectory::resolve_head(
            state.store.as_ref(),
            &route.session,
        ) {
            Ok(head) => Some(head),
            Err(
                error @ prefrontal_core_module::head_directory::CallerRefusal::Unresolved { .. },
            ) => {
                return Err(subc_protocol::ErrorBody::new(
                    error.code(),
                    error.message(name),
                ));
            }
            Err(_) => None,
        }
    } else {
        None
    };
    let head = match route.scope.as_ref() {
        Some(stamp) => stamp.kind == subc_protocol::scope::ScopeKind::Head,
        // An unstamped per-session route can still name a registered head.
        None => registered_head.is_some(),
    };
    if head {
        let recorded_root = registered_head.as_ref().and_then(|head| {
            let agent = state.store.get_agent_row(&head.agent_id).ok().flatten()?;
            let scope = state
                .store
                .session_scope_for_agent(&head.agent_id)
                .ok()
                .flatten()?;
            prefrontal_core_module::codemode_scope::project_key(&state.store, &agent, &scope)
                .map(PathBuf::from)
        });
        let root = root
            .or(recorded_root.as_deref())
            .ok_or_else(project_required)?;
        return Ok(Some(root.to_owned()));
    }
    Ok(None)
}

pub(super) fn check_head_tool_config(
    state: &CoreState,
    route: &RouteContext,
    name: &str,
) -> Result<(), subc_protocol::ErrorBody> {
    if let Some(root) = head_settings_root(state, route, name)? {
        check_current_tool_config(state, &root, name)?;
    }
    Ok(())
}

pub(super) async fn ensure_head_tool_settings(
    state: &CoreState,
    route: &RouteContext,
    name: &str,
) -> Result<(), subc_protocol::ErrorBody> {
    if let Some(root) = head_settings_root(state, route, name)? {
        state
            .manager
            .core_config_files()
            .ensure_root(&root)
            .await
            .map_err(|error| subc_protocol::ErrorBody::new(error.token(), error.message()))?;
    }
    Ok(())
}
