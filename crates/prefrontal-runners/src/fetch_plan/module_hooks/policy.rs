//! Whose hooks may be in a plan: the person's answers, held against the
//! service's list of modules at the moment the plan is composed.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use prefrontal_core_store::{module_hook_permission::ModuleHookPermission, AlfonsoCoreStore};
use serde_json::Value;
use tokio::time::Instant;

use super::{list::HookList, wire};
use crate::catalog_follower::{read_daemon_catalog_reply, RawCatalog};
use crate::fetch_plan::{
    required::{Unserved, UnservedReason},
    step_transform::{hook_tag, offering, STEP_TRANSFORM_PROVIDES},
};
use crate::op_error::ManagerOpError;

/// CortexKit's own modules that offer hooks.
const OWN: [&str; 1] = ["magic-context"];

/// The service's mark for a module that has just started can come a moment
/// late. Until then nobody knows whose program it is, and chats wait. A module
/// that is still without the mark after this time is somebody else's program.
const MARK_LIMIT: Duration = Duration::from_secs(60);
/// How often a waiting composition looks for the mark.
const MARK_PAUSE: Duration = Duration::from_secs(1);

pub fn is_own(module: &str) -> bool {
    OWN.contains(&module)
}

/// Whether one of our own runs without the service saying that it started it.
/// Another program could have taken the name.
fn lacks_mark(entry: &Value) -> bool {
    entry["module_id"].as_str().is_some_and(is_own)
        && entry["state"] == "running"
        && wire::service_facts(entry).started_by_service != Some(true)
}

/// For how long one of our own has been seen running without the mark. `None`
/// for every other module and state, which also ends the count.
fn unmarked_for(entry: &Value) -> Option<Duration> {
    static SINCE: OnceLock<Mutex<BTreeMap<String, Instant>>> = OnceLock::new();
    let module = entry["module_id"]
        .as_str()
        .filter(|module| is_own(module))?;
    let mut since = SINCE
        .get_or_init(Mutex::default)
        .lock()
        .expect("unmarked modules poisoned");
    if !lacks_mark(entry) {
        since.remove(module);
        return None;
    }
    let first = since.entry(module.to_owned()).or_insert_with(Instant::now);
    Some(first.elapsed())
}

/// A persona names a module's capability with this tag to need all its hooks.
/// An allowed module that chats wait for is required through the same tag.
const REQUIRED_TAG: &str = "step_transform_provider/v2";

pub fn required_tag(module: &str) -> String {
    format!("{module}:{REQUIRED_TAG}")
}

/// The module of a tag from [`required_tag`].
pub fn module_of_required_tag(tag: &str) -> Option<&str> {
    tag.split_once(':')
        .filter(|(_, name)| *name == REQUIRED_TAG)
        .map(|(module, _)| module)
}

/// Where a module is in the service's list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    Running,
    Starting,
    /// Crashed, gone by itself, or not listed yet.
    NotAnswering,
    /// Turned off in the settings or stopped by hand. That was a decision, so no
    /// chat waits for it.
    TurnedOff,
    Uninstalled,
}

impl Presence {
    /// Whether chats go on without the module.
    pub fn is_gone(self) -> bool {
        matches!(self, Self::TurnedOff | Self::Uninstalled)
    }
}

/// What a module's manifest says it does with chats.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Wants {
    Hooks(HookList),
    /// It changes chats, but its manifest has no list or an empty one.
    Nothing,
    /// The service couldn't read the list, or Prefrontal can't.
    Unreadable(String),
    /// The entry doesn't say, as for a module that has never run.
    Unknown,
}

/// A module that isn't CortexKit's own and offers hooks, or had a yes or a no.
#[derive(Debug, Clone, PartialEq)]
pub struct ForeignModule {
    pub wants: Wants,
    pub presence: Presence,
    /// Only the program that the service started itself counts as the module.
    /// Any other program could take the id of a stopped one.
    pub started_by_service: bool,
    pub saved: ModuleHookPermission,
    allowed: Option<(HookList, i64)>,
}

impl ForeignModule {
    /// Whether the person allowed it to hold up chats while it is away.
    pub fn may_hold_up_chats(&self) -> bool {
        self.allowed().is_some_and(|yes| yes.waits(yes))
    }

    /// The list a card may ask about: that of a program the service vouches for.
    pub fn wanted(&self) -> Option<&HookList> {
        match &self.wants {
            Wants::Hooks(hooks) if self.started_by_service => Some(hooks),
            _ => None,
        }
    }

    pub fn allowed(&self) -> Option<&HookList> {
        self.allowed.as_ref().map(|(hooks, _)| hooks)
    }

    /// Whether this is what the person said no to, or took a yes away from.
    pub fn is_declined(&self, hooks: &HookList) -> bool {
        let declined = self.saved.declined.as_ref().map(|no| &no.hooks);
        declined
            .into_iter()
            .chain(&self.saved.removed_hooks)
            .any(|saved| read_saved(saved).as_ref() == Some(hooks))
    }

    /// What plans may hold now, or why they hold nothing.
    fn admit(&self) -> Result<(&HookList, &HookList), UnservedReason> {
        let Some(allowed) = self.allowed() else {
            return Err(match &self.wants {
                Wants::Nothing | Wants::Unreadable(_) => UnservedReason::NothingDeclared,
                _ if self.saved.card.is_none() && self.saved.declined.is_some() => {
                    UnservedReason::NotAllowed
                }
                _ => UnservedReason::WaitingForPermission,
            });
        };
        let manifest = match &self.wants {
            Wants::Hooks(manifest) => manifest,
            // It said so when the person allowed it, and says nothing now.
            Wants::Unknown => allowed,
            Wants::Nothing => return Err(UnservedReason::NothingDeclared),
            // Nobody knows what it does now, as when its answer can't be used.
            Wants::Unreadable(_) if self.is_vouched_for() => {
                return Err(UnservedReason::AnswerUnusable);
            }
            Wants::Unreadable(_) => return Err(UnservedReason::NotAllowed),
        };
        if !self.is_vouched_for() {
            return Err(UnservedReason::NotAllowed);
        }
        Ok((allowed, manifest))
    }

    /// Whether the running program, if there is one, is the module itself.
    fn is_vouched_for(&self) -> bool {
        self.presence != Presence::Running || self.started_by_service
    }
}

fn read_saved(hooks: &str) -> Option<HookList> {
    HookList::read(&serde_json::from_str(hooks).ok()?).ok()
}

/// Whose hooks a plan may hold. The default allows CortexKit's own modules and
/// nobody else, so a composition that forgets to read the answers keeps every
/// other module out.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HookPolicy {
    own: BTreeSet<String>,
    /// Our own that run and wait for the service's mark.
    unmarked: BTreeSet<String>,
    foreign: BTreeMap<String, ForeignModule>,
    /// Tests about something else compose with modules nobody was asked about.
    #[cfg(any(test, feature = "test-support"))]
    everyone: bool,
}

/// What a plan may hold of one module.
pub(in crate::fetch_plan) enum Verdict<'a> {
    /// CortexKit's own: everything that it declares.
    Own,
    Allowed {
        yes: &'a HookList,
        manifest: &'a HookList,
        /// Whether it can be asked what it declares. A program that the service
        /// doesn't vouch for is never asked.
        may_ask: bool,
    },
    Out(UnservedReason),
}

impl HookPolicy {
    #[cfg(any(test, feature = "test-support"))]
    pub fn everyone() -> Arc<Self> {
        Arc::new(Self {
            everyone: true,
            ..Self::default()
        })
    }

    /// Hold the saved answers against the service's whole list.
    pub fn new(saved: Vec<ModuleHookPermission>, catalog: &RawCatalog) -> Self {
        let mut saved: BTreeMap<_, _> = saved
            .into_iter()
            .map(|row| (row.module_id.clone(), row))
            .collect();
        let mut policy = Self::default();
        for entry in &catalog.modules {
            let Some(module) = entry["module_id"].as_str() else {
                continue;
            };
            let facts = wire::service_facts(entry);
            let unmarked_for = unmarked_for(entry);
            let waits_for_mark = unmarked_for.is_some_and(|time| time < MARK_LIMIT);
            let ours = unmarked_for.is_none() && (facts.first_party || is_own(module));
            if waits_for_mark {
                policy.unmarked.insert(module.to_owned());
            } else if ours && facts.first_party {
                policy.own.insert(module.to_owned());
            }
            if waits_for_mark || ours {
                saved.remove(module);
                continue;
            }
            let row = saved.remove(module);
            if row.is_none() && !offers_hooks(entry) && !is_own(module) {
                continue;
            }
            let presence = presence(entry);
            let wants = match wire::hooks(entry) {
                Some(Ok(hooks)) => match HookList::read(hooks) {
                    Ok(hooks) if hooks.is_empty() => Wants::Nothing,
                    Ok(hooks) => Wants::Hooks(hooks),
                    Err(reason) => Wants::Unreadable(reason),
                },
                Some(Err(reason)) => Wants::Unreadable(reason),
                None if presence == Presence::Running => Wants::Nothing,
                None => Wants::Unknown,
            };
            let started = facts.started_by_service == Some(true);
            policy.add(module, wants, presence, started, row);
        }
        // Not listed. Only a complete list says that it isn't installed. A
        // service that doesn't say how complete its list is can't serve a
        // module's hooks either, so nothing waits for it.
        let presence = match catalog.complete {
            Some(false) => Presence::NotAnswering,
            _ => Presence::Uninstalled,
        };
        for (module, row) in saved {
            policy.add(&module, Wants::Unknown, presence, false, Some(row));
        }
        policy
    }

    fn add(
        &mut self,
        module: &str,
        wants: Wants,
        presence: Presence,
        started_by_service: bool,
        row: Option<ModuleHookPermission>,
    ) {
        let saved = row.unwrap_or_else(|| ModuleHookPermission {
            module_id: module.to_owned(),
            ..Default::default()
        });
        let allowed = saved
            .allowed
            .as_ref()
            .and_then(|yes| Some((read_saved(&yes.hooks)?, yes.at_ms)));
        let module_state = ForeignModule {
            wants,
            presence,
            started_by_service,
            saved,
            allowed,
        };
        self.foreign.insert(module.to_owned(), module_state);
    }

    /// The modules that aren't CortexKit's own, by id.
    pub fn foreign(&self) -> impl Iterator<Item = (&str, &ForeignModule)> {
        self.foreign
            .iter()
            .map(|(module, state)| (module.as_str(), state))
    }

    pub(in crate::fetch_plan) fn verdict(&self, module: &str) -> Verdict<'_> {
        #[cfg(any(test, feature = "test-support"))]
        if self.everyone {
            return Verdict::Own;
        }
        if self.unmarked.contains(module) {
            return Verdict::Out(UnservedReason::NotAnswering);
        }
        if self.own.contains(module) {
            return Verdict::Own;
        }
        let Some(foreign) = self.foreign.get(module) else {
            return if is_own(module) {
                Verdict::Own
            } else {
                Verdict::Out(UnservedReason::WaitingForPermission)
            };
        };
        match foreign.admit() {
            Ok(_) | Err(UnservedReason::AnswerUnusable) if foreign.presence.is_gone() => {
                Verdict::Out(UnservedReason::NotInstalled)
            }
            Err(reason) => Verdict::Out(reason),
            Ok((yes, manifest)) => Verdict::Allowed {
                yes,
                manifest,
                may_ask: foreign.started_by_service
                    && matches!(foreign.presence, Presence::Running | Presence::Starting),
            },
        }
    }

    /// The allowed modules that chats can't do without: the yes says "If it isn't
    /// running, your messages can't be sent."
    pub fn waited_for(&self) -> impl Iterator<Item = &str> {
        self.foreign.iter().filter_map(|(module, foreign)| {
            match self.verdict(module) {
                Verdict::Allowed { yes, manifest, .. } => manifest.waits(yes),
                // Its new list can't be read, so what the person allowed counts.
                Verdict::Out(UnservedReason::AnswerUnusable) => foreign.may_hold_up_chats(),
                Verdict::Own | Verdict::Out(_) => false,
            }
            .then_some(module.as_str())
        })
    }

    /// Whether an allowed module concerns a new session: with its hooks, or
    /// because the session waits for a module whose list can't be read. One that
    /// the person stopped or uninstalled doesn't count.
    pub fn concerns_sessions(&self) -> bool {
        self.foreign.keys().any(|module| self.allows(module)) || self.waited_for().next().is_some()
    }

    /// Whether the person allowed this module and didn't stop or uninstall it.
    pub fn allows(&self, module: &str) -> bool {
        matches!(self.verdict(module), Verdict::Allowed { .. })
    }

    /// Whether the person allowed this module, and the list in its manifest can't
    /// be read. No plan asks such a module anything.
    pub fn is_unreadable(&self, module: &str) -> bool {
        matches!(
            self.verdict(module),
            Verdict::Out(UnservedReason::AnswerUnusable)
        )
    }

    /// The allowed modules that run now, so that a plan can ask them.
    pub fn running(&self) -> impl Iterator<Item = &str> {
        self.foreign.iter().filter_map(|(module, foreign)| {
            (self.allows(module) && foreign.presence == Presence::Running)
                .then_some(module.as_str())
        })
    }

    /// When the person allowed the module. CortexKit's own come before all.
    pub(in crate::fetch_plan) fn allowed_at(&self, module: &str) -> Option<i64> {
        self.foreign
            .get(module)?
            .allowed
            .as_ref()
            .map(|(_, at)| *at)
    }

    /// The open card about a module.
    pub fn card(&self, module: &str) -> Option<&str> {
        let card = self.foreign.get(module)?.saved.card.as_ref()?;
        Some(&card.card_id)
    }

    /// Why the person's answer keeps `tag` unmet: it names a foreign module that
    /// they haven't allowed. `modules` are the running ones.
    pub fn missing_permission(&self, modules: &[Value], tag: &str) -> Option<Unserved> {
        let (module, _) = hook_tag(tag)?;
        self.foreign.get(module)?;
        let listed = modules.iter().any(|entry| entry["module_id"] == module);
        if listed && offering(modules, tag).is_none() {
            return None;
        }
        let Verdict::Out(reason) = self.verdict(module) else {
            return None;
        };
        reason.is_permission().then(|| {
            Unserved::new(tag)
                .by(module)
                .because(reason)
                .with_card(self.card(module))
        })
    }

    /// What plans may hold of each foreign module. Plans have to be composed
    /// again when it differs from `previous`, the answer of an earlier call.
    /// An allowed module that crashed or restarts changes nothing: running chats
    /// keep their plan, and the hooks in it refuse by themselves.
    pub fn effect(&self, previous: &BTreeMap<String, Value>) -> BTreeMap<String, Value> {
        self.foreign
            .iter()
            .filter_map(|(module, foreign)| {
                let effect = match self.verdict(module) {
                    Verdict::Own => return None,
                    Verdict::Out(reason) => reason.as_str().into(),
                    Verdict::Allowed { .. } if foreign.presence != Presence::Running => {
                        previous.get(module)?.clone()
                    }
                    Verdict::Allowed { yes, manifest, .. } => {
                        serde_json::json!([yes.to_value(), manifest.to_value()])
                    }
                };
                Some((module.clone(), effect))
            })
            .collect()
    }
}

fn offers_hooks(entry: &Value) -> bool {
    entry
        .pointer("/capabilities/provides")
        .and_then(Value::as_array)
        .is_some_and(|provides| provides.iter().any(|tag| tag == STEP_TRANSFORM_PROVIDES))
}

fn presence(entry: &Value) -> Presence {
    match entry["state"].as_str() {
        // An older service lists only the modules that run, without a state.
        Some("running") | None => Presence::Running,
        // A module that exits cleanly by itself is `stopped`, one that crashes
        // too often is `failed`.
        Some("disabled") => Presence::TurnedOff,
        Some("starting" | "restarting") => Presence::Starting,
        Some(_) if entry["configured_enabled"] == false => Presence::TurnedOff,
        Some(_) => Presence::NotAnswering,
    }
}

/// While a module restarts, the service doesn't say who started it. What it
/// said of the last running program holds until then.
fn keep_started_marks(catalog: &mut RawCatalog) {
    static LAST: OnceLock<Mutex<BTreeSet<String>>> = OnceLock::new();
    let mut last = LAST
        .get_or_init(Mutex::default)
        .lock()
        .expect("started modules poisoned");
    remember_started(&mut last, catalog);
}

fn remember_started(last: &mut BTreeSet<String>, catalog: &mut RawCatalog) {
    let mut now = BTreeSet::new();
    for entry in &mut catalog.modules {
        let Some(module) = entry["module_id"].as_str().map(str::to_owned) else {
            continue;
        };
        let facts = wire::service_facts(entry);
        let starting = matches!(entry["state"].as_str(), Some("starting" | "restarting"));
        if facts.started_by_service == Some(true) {
            now.insert(module);
        } else if starting && facts.started_by_service.is_none() && last.contains(&module) {
            wire::mark_started(entry);
            now.insert(module);
        }
    }
    *last = now;
}

/// Whether a listed module isn't CortexKit's own and offers hooks, or runs under
/// the name of one of our own without the service's mark.
fn offers_foreign_hooks(entry: &Value) -> bool {
    lacks_mark(entry)
        || offers_hooks(entry)
            && !wire::service_facts(entry).first_party
            && !entry["module_id"].as_str().is_some_and(is_own)
}

/// Whether one of the listed modules needs a look at the person's answers.
pub fn any_foreign_hooks(modules: &[Value]) -> bool {
    for entry in modules {
        // A list with the mark ends the count of an earlier one without it.
        unmarked_for(entry);
    }
    modules.iter().any(offers_foreign_hooks)
}

/// The service's whole list, with every member that a policy reads.
pub async fn read_catalog(connection_file: &Path) -> Result<RawCatalog, ManagerOpError> {
    #[cfg(any(test, feature = "test-support"))]
    if let Some(catalog) = test_lists().lock().unwrap().get(connection_file) {
        return Ok(catalog.clone());
    }
    let mut catalog = read_daemon_catalog_reply(connection_file).await?;
    keep_started_marks(&mut catalog);
    Ok(catalog)
}

#[cfg(any(test, feature = "test-support"))]
fn test_lists() -> &'static Mutex<BTreeMap<std::path::PathBuf, RawCatalog>> {
    static LISTS: OnceLock<Mutex<BTreeMap<std::path::PathBuf, RawCatalog>>> = OnceLock::new();
    LISTS.get_or_init(Mutex::default)
}

/// Answer [`read_catalog`] for `connection_file` with `catalog`, in tests that
/// have no service.
#[cfg(any(test, feature = "test-support"))]
pub fn list_for_tests(connection_file: &Path, catalog: RawCatalog) {
    let mut lists = test_lists().lock().unwrap();
    lists.insert(connection_file.to_owned(), catalog);
}

/// The person's answers, held against the service's list, on a computer where
/// at least one module is allowed and listed.
#[derive(Debug, Clone)]
pub struct AllowedInChats {
    pub policy: Arc<HookPolicy>,
    /// The modules of the same list that run or are starting.
    pub modules: Vec<Value>,
}

/// Read the allowed modules for a session that gets step hooks from them alone.
/// Without a yes for any module, the service isn't asked at all.
pub async fn read_allowed(
    store: &AlfonsoCoreStore,
    connection_file: &Path,
) -> Result<Option<AllowedInChats>, ManagerOpError> {
    let saved = store
        .module_hook_permissions()
        .map_err(ManagerOpError::store)?;
    if saved.iter().all(|row| row.allowed.is_none()) {
        return Ok(None);
    }
    let catalog = read_catalog(connection_file).await?;
    let policy = HookPolicy::new(saved, &catalog);
    Ok(policy.concerns_sessions().then(|| AllowedInChats {
        policy: Arc::new(policy),
        modules: catalog.present(),
    }))
}

/// Read the person's answers and the service's whole list for one composition.
/// `modules` is the list the plan is composed from. On a computer without a
/// foreign module that offers hooks, and without a yes for one, nothing more is
/// asked of the service. While one of our own waits for the service's mark, the
/// composition waits, too.
pub async fn read(
    store: &AlfonsoCoreStore,
    connection_file: &Path,
    modules: &[Value],
) -> Result<Arc<HookPolicy>, ManagerOpError> {
    let saved = store
        .module_hook_permissions()
        .map_err(ManagerOpError::store)?;
    if saved.iter().all(|row| row.allowed.is_none()) && !any_foreign_hooks(modules) {
        let own = modules
            .iter()
            .filter(|entry| wire::service_facts(entry).first_party)
            .filter_map(|entry| entry["module_id"].as_str().map(str::to_owned));
        return Ok(Arc::new(HookPolicy {
            own: own.collect(),
            ..HookPolicy::default()
        }));
    }
    loop {
        let catalog = read_catalog(connection_file).await?;
        let policy = HookPolicy::new(saved.clone(), &catalog);
        if policy.unmarked.is_empty() {
            return Ok(Arc::new(policy));
        }
        tokio::time::sleep(MARK_PAUSE).await;
    }
}

#[cfg(test)]
#[path = "policy_tests.rs"]
mod tests;
