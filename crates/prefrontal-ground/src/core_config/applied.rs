//! Last successfully applied daemon views and bindings from served roots to project IDs.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use serde_json::Value;
use subc_client_rs::ModuleHandle;
use subc_protocol::config::ConfigView;
use tokio::{sync::Notify, time::Instant};

use super::ConfigRefusal;
use crate::projects_consumer::{ProjectStampError, ProjectStampOutcome, SharedProjectsConsumer};

static PROCESS_SETTINGS: OnceLock<Arc<AppliedSettings>> = OnceLock::new();

pub fn install_process_settings(settings: Arc<AppliedSettings>) {
    let _ = PROCESS_SETTINGS.set(settings);
}

pub fn installed_settings() -> Option<&'static AppliedSettings> {
    PROCESS_SETTINGS.get().map(Arc::as_ref)
}

pub fn process_settings() -> Option<&'static AppliedSettings> {
    let settings = installed_settings();
    #[cfg(any(test, feature = "test-support"))]
    let settings = settings.or_else(|| fixtures::PROCESS_PROJECTS.get());
    settings
}

pub fn process_effective(root: Option<&Path>) -> Result<Value, ConfigRefusal> {
    #[cfg(any(test, feature = "test-support"))]
    if installed_settings().is_none() && root.is_none() {
        if let Some(user) = fixtures::user_override() {
            return Ok(user);
        }
    }
    match process_settings() {
        Some(settings) => settings.latest(root),
        None => Ok(super::schema::managed_schema().defaults()),
    }
}

/// The settings of the project in `root`, or `None` while they aren't known.
/// [`process_effective`] answers with the user's settings then, which is wrong
/// for a caller that deletes something the project may ask to keep.
pub async fn process_delivered(root: &Path, registered: &mut RegisteredRoots) -> Option<Value> {
    process_settings()?.delivered(root, registered).await
}

pub fn process_delivered_from_blocking(root: &Path) -> Option<Value> {
    match process_settings() {
        Some(settings) => settings.delivered_from_blocking(root, &mut RegisteredRoots::default()),
        None => Some(super::schema::managed_schema().defaults()),
    }
}

/// The folders of the registered projects. They are asked for once, by the
/// first folder that doesn't exist any more, so a caller with many such folders
/// keeps this between its calls. A failure is kept as well: the caller starts
/// anew with its next round.
#[derive(Default)]
pub struct RegisteredRoots(Option<Option<Vec<(PathBuf, String)>>>);

impl RegisteredRoots {
    /// The project whose folder contains `root`, or `None` inside when no
    /// project claims it. `None` while the list can't be read.
    async fn project_of(
        &mut self,
        registry: &SharedProjectsConsumer,
        root: &Path,
    ) -> Option<Option<String>> {
        if self.0.is_none() {
            let census = tokio::time::timeout(VIEW_WAIT, registry.enumerate()).await;
            self.0 = Some(census.ok().and_then(Result::ok).map(|census| {
                let folders = census.projects.into_iter().flat_map(|project| {
                    let id = project.project_id;
                    let roots = project.roots.into_iter();
                    roots.map(move |root| (PathBuf::from(root), id.clone()))
                });
                folders.collect()
            }));
        }
        let folders = self.0.as_ref()?.as_ref()?;
        Some(
            folders
                .iter()
                .filter(|(folder, _)| root.starts_with(folder))
                .max_by_key(|(folder, _)| folder.components().count())
                .map(|(_, project)| project.clone()),
        )
    }
}

pub async fn refresh_process(root: &Path) -> Result<(), ConfigRefusal> {
    if let Some(settings) = process_settings() {
        settings.ensure_root(root).await?;
    }
    Ok(())
}

pub const VIEW_WAIT: Duration = Duration::from_secs(5);
/// How long calls go on without a project's settings, and don't wait for them,
/// after the service refused them or didn't answer.
const QUIET_AFTER_NO_VIEW: Duration = Duration::from_secs(30);
pub const PROJECT_SETTINGS: &str = "config.settings.projects/v1";

/// Why the service delivers no new view of a settings file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsRefusal {
    pub code: String,
    pub reason: String,
    pub at_ms: i64,
}

/// A project whose settings file was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedProject {
    pub project: String,
    pub root: Option<PathBuf>,
    pub refusal: SettingsRefusal,
    /// An earlier version of the file was delivered and stays in force.
    pub keeps_last_view: bool,
}

#[derive(Default)]
pub struct AppliedSettings {
    applied: Mutex<Applied>,
    applying: Mutex<()>,
    delivery: OnceLock<ModuleHandle>,
    registry: OnceLock<SharedProjectsConsumer>,
    changed: Notify,
    built_in_only: std::sync::atomic::AtomicBool,
}

impl AppliedSettings {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("settings.applied", &self.applied, |applied, _| {
            let views = applied.user.iter().chain(applied.projects.values());
            (
                applied.projects.len(),
                views
                    .map(|view| prefrontal_core::held_memory::serialized_bytes(&**view))
                    .sum(),
            )
        });
    }
}

#[derive(Default)]
struct Applied {
    user: Option<Arc<ConfigView>>,
    projects: BTreeMap<String, Arc<ConfigView>>,
    bindings: BTreeMap<PathBuf, String>,
    requested: BTreeSet<String>,
    ignored_consent: BTreeSet<String>,
    /// Projects and folders already logged as running on the user view.
    fallbacks: BTreeSet<String>,
    refused_user: Option<SettingsRefusal>,
    refused_projects: BTreeMap<String, SettingsRefusal>,
    /// Until when nobody asks or waits for a project's view.
    quiet_until: BTreeMap<String, Instant>,
}

impl Applied {
    fn is_quiet(&self, project: &str) -> bool {
        self.quiet_until
            .get(project)
            .is_some_and(|until| Instant::now() < *until)
    }

    fn go_quiet(&mut self, project: &str) {
        self.requested.remove(project);
        self.quiet_until
            .insert(project.into(), Instant::now() + QUIET_AFTER_NO_VIEW);
    }
}

impl AppliedSettings {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn enable_projects(&self, handle: ModuleHandle, registry: SharedProjectsConsumer) {
        let _ = self.registry.set(registry);
        let _ = self.delivery.set(handle);
    }

    pub fn projects_enabled(&self) -> bool {
        self.delivery.get().is_some()
    }

    pub fn use_builtin_defaults(&self) {
        self.built_in_only
            .store(true, std::sync::atomic::Ordering::Release);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn uses_builtin_defaults(&self) -> bool {
        self.built_in_only
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn is_initialized(&self) -> bool {
        self.built_in_only
            .load(std::sync::atomic::Ordering::Acquire)
            || self.user_view().is_some()
    }

    pub fn application(&self) -> std::sync::MutexGuard<'_, ()> {
        self.applying
            .lock()
            .expect("settings application lock poisoned")
    }

    pub fn user_view(&self) -> Option<Arc<ConfigView>> {
        self.applied
            .lock()
            .expect("settings lock poisoned")
            .user
            .clone()
    }

    pub fn user_effective(&self) -> Option<Value> {
        self.user_view().map(|view| view.effective.clone())
    }

    pub fn project_id(&self, root: &Path) -> Option<String> {
        let root = identity_root(root);
        self.applied
            .lock()
            .expect("settings lock poisoned")
            .bindings
            .get(&root)
            .cloned()
    }

    pub fn project_roots(&self, project: &str) -> Vec<PathBuf> {
        self.applied
            .lock()
            .expect("settings lock poisoned")
            .bindings
            .iter()
            .filter(|(_, id)| id.as_str() == project)
            .map(|(root, _)| root.clone())
            .collect()
    }

    pub fn project_view(&self, project: &str) -> Option<Arc<ConfigView>> {
        self.applied
            .lock()
            .expect("settings lock poisoned")
            .projects
            .get(project)
            .cloned()
    }

    /// Rooted reads use the project's last delivered view. A project with no
    /// delivered view (still on its way, never delivered, refused by the daemon,
    /// or a folder no project claims) runs on the user view, exactly what the
    /// daemon itself serves a project with no files, so settings never cut off a
    /// tool call. The fallback keeps remote execution off, because a project can
    /// only turn it off and its own file may be the one that isn't loaded.
    pub fn latest(&self, root: Option<&Path>) -> Result<Value, ConfigRefusal> {
        if let Some(root) = root {
            if let Some(project) = self.project_id(root) {
                return self.effective_for_project(root, &project);
            }
            if self.projects_enabled() {
                return Ok(self.fallback(root, None));
            }
        }
        Ok(self.user_or_defaults())
    }

    /// [`Self::latest`] without its fallback for a project whose view is missing.
    /// A folder that belongs to no project uses the user's settings.
    pub async fn delivered(&self, root: &Path, registered: &mut RegisteredRoots) -> Option<Value> {
        let root = identity_root(root);
        let project = match (self.project_id(&root), self.registry.get()) {
            (Some(project), _) => Some(project),
            (None, None) => None,
            (None, Some(registry)) => {
                match tokio::time::timeout(VIEW_WAIT, registry.stamp_project_id(&root)).await {
                    Ok(Ok(ProjectStampOutcome::Resolved { project_id, .. })) => Some(project_id),
                    // The registry places no folder that isn't there: a renamed or
                    // deleted project, a cleared checkout, or a drive that isn't
                    // connected, whose project is still registered.
                    Ok(Err(ProjectStampError::OriginUnclassifiable)) => {
                        registered.project_of(registry, &root).await?
                    }
                    _ => return None,
                }
            }
        };
        if let Some(project) = project {
            self.ensure_project(&root, &project).await.ok()?;
            if let Some(view) = self.project_view(&project) {
                return Some(view.effective.clone());
            }
            if !crate::projects_consumer::has_implicit_project_id_spelling(&project) {
                return None;
            }
        }
        self.is_initialized().then(|| self.user_or_defaults())
    }

    /// Settings for code already running on a blocking worker, or standalone
    /// when no project registry is configured.
    pub fn delivered_from_blocking(
        &self,
        root: &Path,
        registered: &mut RegisteredRoots,
    ) -> Option<Value> {
        if self.registry.get().is_some() {
            tokio::runtime::Handle::current().block_on(self.delivered(root, registered))
        } else {
            use futures_util::FutureExt;
            self.delivered_or_standalone(root, registered)
                .now_or_never()
                .flatten()
        }
    }

    /// A standalone runtime has no daemon to publish its default user view.
    /// A known project still needs its own view in this mode.
    pub async fn delivered_or_standalone(
        &self,
        root: &Path,
        registered: &mut RegisteredRoots,
    ) -> Option<Value> {
        self.delivered(root, registered).await.or_else(|| {
            (self.registry.get().is_none() && self.project_id(root).is_none())
                .then(|| self.user_or_defaults())
        })
    }

    /// [`Self::delivered_or_standalone`] for what concerns the person, such as the quiet
    /// hours. A settings file that was refused is a known answer here: the person's own
    /// settings apply until it is corrected. Otherwise the project's reminders, defaults and
    /// checks would wait for as long as that takes, and nobody would hear why.
    pub async fn delivered_or_persons(
        &self,
        root: &Path,
        registered: &mut RegisteredRoots,
    ) -> Option<Value> {
        self.delivered_or_standalone(root, registered)
            .await
            .or_else(|| self.persons_while_refused(root))
    }

    /// [`Self::delivered_or_persons`] for code already running on a blocking worker.
    pub fn delivered_or_persons_from_blocking(
        &self,
        root: &Path,
        registered: &mut RegisteredRoots,
    ) -> Option<Value> {
        self.delivered_from_blocking(root, registered)
            .or_else(|| self.persons_while_refused(root))
    }

    fn persons_while_refused(&self, root: &Path) -> Option<Value> {
        let project = self.project_id(&identity_root(root))?;
        self.refused_projects()
            .iter()
            .any(|file| file.project == project)
            .then(|| self.user_or_defaults())
    }

    /// A stale project view cannot keep remote tools enabled after the user opts out.
    pub fn allows_remote_tools(&self, effective: &Value) -> bool {
        let path = super::schema::REMOTE_TOOLS_ENABLED_PATH;
        effective.pointer(path) == Some(&Value::Bool(true))
            && self
                .user_effective()
                .is_some_and(|user| user.pointer(path) == Some(&Value::Bool(true)))
    }

    /// Wait for a published user setting instead of polling Callosum while disabled.
    pub async fn wait_for_remote_tools(&self, enabled: bool) {
        let path = super::schema::REMOTE_TOOLS_ENABLED_PATH;
        loop {
            let changed = self.changed.notified();
            if self
                .user_effective()
                .is_some_and(|user| user.pointer(path) == Some(&Value::Bool(true)))
                == enabled
            {
                return;
            }
            changed.await;
        }
    }

    pub fn effective_for_project(
        &self,
        root: &Path,
        project: &str,
    ) -> Result<Value, ConfigRefusal> {
        Ok(match self.project_view(project) {
            Some(view) => view.effective.clone(),
            None => self.fallback(root, Some(project)),
        })
    }

    fn user_or_defaults(&self) -> Value {
        self.user_effective()
            .unwrap_or_else(|| super::schema::managed_schema().defaults())
    }

    fn fallback(&self, root: &Path, project: Option<&str>) -> Value {
        let mut value = self.user_or_defaults();
        if let Some(settings) = value.as_object_mut() {
            let remote = settings
                .entry("remote_exec")
                .or_insert_with(|| Value::Object(Default::default()));
            if let Some(remote) = remote.as_object_mut() {
                remote.insert("enabled".into(), Value::Bool(false));
            }
            if let Some(remote) = settings
                .get_mut("remote_tools")
                .and_then(Value::as_object_mut)
            {
                remote.insert("enabled".into(), Value::Bool(false));
            }
        }
        let key = project.map_or_else(|| identity_root(root).display().to_string(), str::to_owned);
        if self
            .applied
            .lock()
            .expect("settings lock poisoned")
            .fallbacks
            .insert(key)
        {
            tracing::warn!(
                root = %root.display(),
                project = project.unwrap_or("none"),
                "No project settings delivered for this folder; using the user settings with remote execution off until the daemon delivers them. `ck config status` names a refused file"
            );
        }
        value
    }

    pub async fn wire_effective_for_root(
        &self,
        root: &Path,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        let refused =
            |error: ConfigRefusal| subc_protocol::ErrorBody::new(error.token(), error.message());
        self.ensure_root(root).await.map_err(refused)?;
        self.latest(Some(root)).map_err(refused)
    }

    pub fn decision_wait_delay_ms(&self) -> i64 {
        let user = self.user_view();
        prefrontal_core_store::user_notice::decision_wait_delay_ms(
            user.as_ref().map(|view| &view.effective),
        )
    }

    /// Publish only after the runtime accepts the view. A refusal never changes a slot.
    pub fn publish(&self, view: ConfigView) {
        let mut applied = self.applied.lock().expect("settings lock poisoned");
        let view = Arc::new(view);
        match &view.project_id {
            Some(project) => {
                applied.refused_projects.remove(project);
                applied.quiet_until.remove(project);
                applied.projects.insert(project.clone(), view);
            }
            None => {
                applied.refused_user = None;
                applied.user = Some(view);
            }
        }
        drop(applied);
        self.changed.notify_waiters();
    }

    /// The service refused the person's own settings file. Whatever is in force
    /// stays in force until a view arrives.
    pub fn note_user_refused(&self, refusal: SettingsRefusal) {
        self.applied
            .lock()
            .expect("settings lock poisoned")
            .refused_user = Some(refusal);
    }

    /// The service refused a project's settings, or gave no usable answer
    /// (`None`). Calls that wait for them go on at once.
    pub fn note_project_unavailable(&self, project: &str, refusal: Option<SettingsRefusal>) {
        let mut applied = self.applied.lock().expect("settings lock poisoned");
        if let Some(refusal) = refusal {
            applied.refused_projects.insert(project.into(), refusal);
        }
        applied.go_quiet(project);
        drop(applied);
        self.changed.notify_waiters();
    }

    pub fn refused_user(&self) -> Option<SettingsRefusal> {
        self.applied
            .lock()
            .expect("settings lock poisoned")
            .refused_user
            .clone()
    }

    pub fn refused_projects(&self) -> Vec<RefusedProject> {
        let applied = self.applied.lock().expect("settings lock poisoned");
        applied
            .refused_projects
            .iter()
            .map(|(project, refusal)| RefusedProject {
                project: project.clone(),
                root: applied
                    .bindings
                    .iter()
                    .find(|(_, id)| *id == project)
                    .map(|(root, _)| root.clone()),
                refusal: refusal.clone(),
                keeps_last_view: applied.projects.contains_key(project),
            })
            .collect()
    }

    pub fn bind_project(&self, root: &Path, project: &str) {
        self.applied
            .lock()
            .expect("settings lock poisoned")
            .bindings
            .insert(identity_root(root), project.into());
    }

    pub fn note_ignored_consent(&self, project: &str) {
        if self
            .applied
            .lock()
            .expect("settings lock poisoned")
            .ignored_consent
            .insert(project.into())
        {
            tracing::warn!(
                project,
                "Ignoring project remote execution without explicit user consent"
            );
        }
    }

    /// The initial fetch is shared by concurrent callers; the SDK also coalesces hints.
    pub async fn ensure_project(&self, root: &Path, project: &str) -> Result<(), ConfigRefusal> {
        let Some(handle) = self.delivery.get() else {
            return self.latest(Some(root)).map(|_| ());
        };
        self.bind_project(root, project);
        let (request, refused) = {
            let mut applied = self.applied.lock().expect("settings lock poisoned");
            if applied.projects.contains_key(project) || applied.is_quiet(project) {
                return Ok(());
            }
            (
                applied.requested.insert(project.into()),
                applied.refused_projects.contains_key(project),
            )
        };
        if request && !handle.refresh_project_config(project) {
            self.applied
                .lock()
                .expect("settings lock poisoned")
                .requested
                .remove(project);
            return Ok(());
        }
        if refused {
            // `config.changed` announces a corrected file. Asking again from time
            // to time only covers a lost announcement, so nobody waits for it.
            self.applied
                .lock()
                .expect("settings lock poisoned")
                .go_quiet(project);
            return Ok(());
        }
        let result = tokio::time::timeout(VIEW_WAIT, async {
            loop {
                let changed = self.changed.notified();
                {
                    let applied = self.applied.lock().expect("settings lock poisoned");
                    if applied.projects.contains_key(project) || applied.is_quiet(project) {
                        return;
                    }
                }
                changed.await;
            }
        })
        .await;
        if result.is_err() {
            // Reads fall back to the user view.
            self.applied
                .lock()
                .expect("settings lock poisoned")
                .go_quiet(project);
        }
        Ok(())
    }

    /// Resolve roots used by internal operations that do not carry a route stamp.
    pub async fn ensure_root(&self, root: &Path) -> Result<(), ConfigRefusal> {
        let Some(registry) = self.registry.get() else {
            return Ok(());
        };
        if let Some(project) = self.project_id(root) {
            return self.ensure_project(root, &project).await;
        }
        let root = identity_root(root);
        match tokio::time::timeout(VIEW_WAIT, registry.stamp_project_id(&root)).await {
            Ok(Ok(ProjectStampOutcome::Resolved { project_id, .. })) => {
                self.ensure_project(&root, &project_id).await
            }
            // An unclaimed folder reads the user view through `latest`.
            _ => Ok(()),
        }
    }

    pub fn refresh_bound(&self) {
        if let Some(handle) = self.delivery.get() {
            let bound: BTreeSet<_> = self
                .applied
                .lock()
                .expect("settings lock poisoned")
                .bindings
                .values()
                .cloned()
                .collect();
            for project in bound {
                handle.refresh_project_config(project);
            }
        }
    }
}

fn identity_root(root: &Path) -> PathBuf {
    let root = crate::remote_workspaces::settings_root(root);
    root.canonicalize().unwrap_or(root)
}

#[cfg(any(test, feature = "test-support"))]
pub mod fixtures {
    use super::*;
    use subc_config::LayerValue;
    use subc_protocol::config::{ConfigLayer, ConfigLayerSnapshot, ConfigStatus, Layer};

    thread_local! {
        static USER: std::cell::RefCell<Option<Value>> = const { std::cell::RefCell::new(None) };
    }

    pub struct ScopedUser(Option<Value>, std::marker::PhantomData<std::rc::Rc<()>>);

    impl Drop for ScopedUser {
        fn drop(&mut self) {
            USER.with(|user| user.replace(self.0.take()));
        }
    }

    pub fn scoped_user(value: Value) -> ScopedUser {
        let view = view(Some(value), None);
        ScopedUser(
            USER.with(|user| user.replace(Some(view.effective))),
            std::marker::PhantomData,
        )
    }

    pub(super) fn user_override() -> Option<Value> {
        USER.with(|user| user.borrow().clone())
    }

    // These fixtures use unique scratch roots and never set a process user view.
    pub(super) static PROCESS_PROJECTS: OnceLock<AppliedSettings> = OnceLock::new();

    pub fn bind_process_project(root: &Path) {
        PROCESS_PROJECTS
            .get_or_init(AppliedSettings::new)
            .bind_project(root, &root.to_string_lossy());
    }

    pub fn publish_process_project(root: &Path, value: Value) {
        publish_project(
            PROCESS_PROJECTS.get_or_init(AppliedSettings::new),
            root,
            value,
        );
    }

    pub fn publish_project(settings: &AppliedSettings, root: &Path, value: Value) {
        let id = root.to_string_lossy();
        settings.bind_project(root, &id);
        settings.publish(view(None, Some((&id, value))));
    }

    pub fn view(user: Option<Value>, project: Option<(&str, Value)>) -> ConfigView {
        let mut layers = Vec::new();
        let mut snapshots = Vec::new();
        if let Some(value) = user {
            snapshots.push(ConfigLayerSnapshot::file(
                prefrontal_core::MODULE_ID,
                ConfigLayer::User,
                "fixture-user.jsonc",
                Some(serde_json::to_vec(&value).unwrap()),
            ));
            layers.push(LayerValue::new(Layer::User, value));
        }
        let id = project.as_ref().map(|(id, _)| *id);
        if let Some((id, value)) = project {
            let mut snapshot = ConfigLayerSnapshot::file(
                prefrontal_core::MODULE_ID,
                ConfigLayer::Project,
                "fixture-project.jsonc",
                Some(serde_json::to_vec(&value).unwrap()),
            );
            snapshot.project_id = Some(id.to_owned());
            snapshots.push(snapshot);
            layers.push(LayerValue::new(Layer::Project, value));
        }
        let merged = super::super::schema::review_layers(&layers, id).unwrap();
        let mut view = ConfigView::new(
            0,
            merged.effective,
            merged.sources,
            snapshots,
            ConfigStatus::Unstamped,
        );
        view.project_id = id.map(str::to_owned);
        view
    }
}

#[cfg(test)]
mod tests;
