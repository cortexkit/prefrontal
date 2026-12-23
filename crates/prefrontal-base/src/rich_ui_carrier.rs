//! The rich-UI carrier on the scopes of core's sessions.
//!
//! The Alfonso apps render an interface view for a tool call by running the
//! view's reads under that session's own scope, through a carrier module, so
//! the operator identity of the phone never reaches the providers. The daemon
//! lets the carrier open those routes only when the session's scope record
//! lists it as a carrier, so core lists it on the scopes it owns (heads,
//! workers and codemode runs) whenever the session holds a
//! tool with an interface view.
//!
//! - **Which module.** Found by capability only, never by module id: the one
//!   module whose `catalog.list` entry declares [`CAPABILITY`] and was
//!   admitted with a verified launch nonce (`nonce_verified: true`). With no
//!   such module nothing is listed; with two or more, none is listed either
//!   ([`choose_carrier`]).
//! - **On which scopes.** A session whose tools include one tagged
//!   [`VIEW_TAG`], or that is granted the [`SHOW_UI_TOOL`] tool.
//! - **Which targets.** The runner module hosting the session (the carrier
//!   reads the session's output refs from it), then the modules serving the
//!   tagged tools and the `show_ui` provider, never the carrier itself
//!   ([`targets`]). Over the daemon's per-carrier limit, or with nothing left
//!   to target, nothing is listed.
//!
//! Tags are compared as plain strings, so this does not depend on the
//! version of the tool-provider crate core is built with.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use prefrontal_core_store::runner_head::RunnerHeadPlanKey;
#[cfg(test)]
use prefrontal_core_store::session_scope::SessionScopeKind;
use prefrontal_core_store::session_scope::{ScopeHarness, SessionScopeRow};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;
use subc_protocol::scope::ScopeCarrier;
use subc_protocol::Principal;

/// The capability a module declares to carry interface-view reads.
pub const CAPABILITY: &str = "rich-ui-carrier/v1";
/// The tag on a tool that has an interface view.
pub const VIEW_TAG: &str = "tool.view/v1";
/// The tool that shows an interface the agent composes itself.
pub const SHOW_UI_TOOL: &str = "show_ui";
/// Most modules one carrier entry may target; the daemon refuses a longer list.
pub use subc_protocol::scope::MAX_CARRIER_TARGETS;

/// The carrier `catalog.list` names, if exactly one module qualifies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CarrierChoice {
    /// No module qualifies.
    None,
    /// Exactly one module qualifies.
    One(String),
    /// Two or more modules qualify, sorted. None of them is listed.
    Ambiguous(Vec<String>),
}

/// Pick the carrier from the daemon's `catalog.list` modules. An entry
/// counts only when it declares [`CAPABILITY`] AND carries
/// `nonce_verified: true`; a claimant the daemon did not verify is ignored.
pub fn choose_carrier(catalog: &[Value]) -> CarrierChoice {
    let mut claimants: Vec<String> = catalog
        .iter()
        .filter(|entry| entry["nonce_verified"] == Value::Bool(true))
        .filter(|entry| {
            entry
                .pointer("/capabilities/provides")
                .and_then(Value::as_array)
                .is_some_and(|caps| caps.iter().any(|cap| cap.as_str() == Some(CAPABILITY)))
        })
        .filter_map(|entry| entry["module_id"].as_str())
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .collect();
    claimants.sort();
    claimants.dedup();
    match claimants.len() {
        0 => CarrierChoice::None,
        1 => CarrierChoice::One(claimants.remove(0)),
        _ => CarrierChoice::Ambiguous(claimants),
    }
}

/// One tool a session holds: the module serving it, its name and its tags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionTool {
    pub provider: String,
    pub name: String,
    pub capabilities: Vec<String>,
}

impl SessionTool {
    pub fn new(provider: &str, name: &str, capabilities: &[&str]) -> Self {
        Self {
            provider: provider.to_owned(),
            name: name.to_owned(),
            capabilities: capabilities.iter().map(|tag| (*tag).to_owned()).collect(),
        }
    }
}

fn tags(value: &Value) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

/// The tools of a frozen fetch plan, read from its composition: each
/// provider entry's `provider` and its tools' `name` and `capabilities`.
pub fn plan_tools(plan: &Value) -> Vec<SessionTool> {
    plan.pointer("/composition/providers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|provider| {
            let id = provider["provider"].as_str()?;
            Some((id, provider["tools"].as_array()?))
        })
        .flat_map(|(id, tools)| {
            tools.iter().filter_map(move |tool| {
                Some(SessionTool {
                    provider: id.to_owned(),
                    name: tool["name"].as_str()?.to_owned(),
                    capabilities: tags(&tool["capabilities"]),
                })
            })
        })
        .collect()
}

/// Read provider membership independently of the tools each provider serves.
pub(crate) fn plan_providers(plan: &Value) -> Result<BTreeSet<String>, String> {
    let providers = plan
        .pointer("/composition/providers")
        .and_then(Value::as_array)
        .ok_or_else(|| "plan has no provider array".to_owned())?;
    providers
        .iter()
        .map(|entry| {
            entry["provider"]
                .as_str()
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| "plan provider has no module id".to_owned())
        })
        .collect()
}

/// The tools of a head's registered catalog, as core projects them:
/// `module_id`, `name` and `capabilities` on each tool.
pub fn catalog_tools(tools: &[Value]) -> Vec<SessionTool> {
    tools
        .iter()
        .filter_map(|tool| {
            Some(SessionTool {
                provider: tool["module_id"].as_str()?.to_owned(),
                name: tool["name"].as_str()?.to_owned(),
                capabilities: tags(&tool["capabilities"]),
            })
        })
        .collect()
}

/// Whether a session holding `tools` needs the carrier: it holds a tool
/// tagged [`VIEW_TAG`] or is granted [`SHOW_UI_TOOL`].
pub fn has_views(tools: &[SessionTool]) -> bool {
    tools.iter().any(is_view_tool)
}

fn is_view_tool(tool: &SessionTool) -> bool {
    tool.name == SHOW_UI_TOOL || tool.capabilities.iter().any(|tag| tag == VIEW_TAG)
}

/// The targets of `carrier` for a session holding `tools`: the hosting
/// runner first when known, then the modules serving a [`VIEW_TAG`] tool or
/// the [`SHOW_UI_TOOL`], sorted and without repeats. The carrier never
/// targets itself, so when it serves `show_ui` (as it does today) a session
/// granted only `show_ui` targets the runner alone. `None` when the session
/// needs no carrier ([`has_views`]); the list can be empty when the runner
/// is unknown and the carrier serves every view tool itself.
pub fn targets(tools: &[SessionTool], runner: Option<&str>, carrier: &str) -> Option<Vec<String>> {
    if !has_views(tools) {
        return None;
    }
    let providers: BTreeSet<&str> = tools
        .iter()
        .filter(|tool| is_view_tool(tool))
        .map(|tool| tool.provider.as_str())
        .filter(|provider| !provider.is_empty())
        .collect();
    let mut targets: Vec<String> = runner
        .filter(|runner| *runner != carrier)
        .into_iter()
        .map(str::to_owned)
        .collect();
    targets.extend(
        providers
            .into_iter()
            .filter(|provider| Some(*provider) != runner && *provider != carrier)
            .map(str::to_owned),
    );
    Some(targets)
}

/// What a scope gets for the rich-UI carrier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Listing {
    /// No carrier, or a session without a view tool or `show_ui`.
    NotListed,
    /// The carrier entry to add. `runner_known` is false when core does not
    /// know the runner hosting the session, so only providers are targeted.
    Listed {
        carrier: ScopeCarrier,
        runner_known: bool,
    },
    /// The session needs more targets than the daemon accepts on one carrier.
    OverLimit { carrier: String, count: usize },
    /// The session needs the carrier, but nothing is left to target: the
    /// runner is unknown and the carrier serves every view tool itself.
    NoTargets { carrier: String },
}

/// The rich-UI carrier entry for one session, given the chosen carrier.
pub fn listing(carrier: Option<&str>, tools: &[SessionTool], runner: Option<&str>) -> Listing {
    let Some(carrier) = carrier else {
        return Listing::NotListed;
    };
    let Some(targets) = targets(tools, runner, carrier) else {
        return Listing::NotListed;
    };
    if targets.is_empty() {
        return Listing::NoTargets {
            carrier: carrier.to_owned(),
        };
    }
    if targets.len() > MAX_CARRIER_TARGETS {
        return Listing::OverLimit {
            carrier: carrier.to_owned(),
            count: targets.len(),
        };
    }
    Listing::Listed {
        carrier: ScopeCarrier::new(Principal::Reserved {
            module_id: carrier.to_owned(),
        })
        .with_targets(Some(targets)),
        runner_known: runner.is_some(),
    }
}

/// Add `entry` to a record's carriers. A record never names one principal
/// twice: when the carrier is already listed for another reason, its targets
/// are widened instead (an untargeted entry already reaches every module).
/// Answers false, changing nothing, when widening would pass the limit.
pub fn add_carrier(carriers: &mut Vec<ScopeCarrier>, entry: ScopeCarrier) -> bool {
    let Some(existing) = carriers
        .iter_mut()
        .find(|carrier| carrier.principal == entry.principal)
    else {
        carriers.push(entry);
        return true;
    };
    let Some(existing_targets) = existing.targets.as_mut() else {
        return true;
    };
    let mut merged = existing_targets.clone();
    for target in entry.targets.into_iter().flatten() {
        if !merged.contains(&target) {
            merged.push(target);
        }
    }
    if merged.len() > MAX_CARRIER_TARGETS {
        return false;
    }
    *existing_targets = merged;
    true
}

/// The runner module hosting a session of `harness`: the same value core
/// sends Entorhinal as the session's `runner`. `None` for sessions no runner
/// module hosts yet (OpenCode and Pi).
pub fn hosting_runner(harness: ScopeHarness) -> Option<&'static str> {
    crate::entorhinal_sessions::hosting_runner(harness.as_str())
}

/// Where the scope owner learns a session's tools: the frozen plan for
/// workers and taskless model sessions, and for heads the tool snapshot that head
/// session itself calls with. An unknown tool set is empty, which lists no
/// carrier.
pub trait SessionToolsPort: Send + Sync {
    fn session_tools(&self, row: &SessionScopeRow) -> Vec<SessionTool>;

    /// Providers of the session's current plan. A failed read is distinct from
    /// a plan with no providers, which withdraws previously listed carriers.
    fn try_session_plan_providers(
        &self,
        _row: &SessionScopeRow,
    ) -> Result<BTreeSet<String>, String> {
        Ok(BTreeSet::new())
    }

    /// Reuse an immutable catalog between scope-input checks. Implementations
    /// without a stable source can still supply a fresh owned vector.
    fn shared_session_tools(&self, row: &SessionScopeRow) -> Arc<Vec<SessionTool>> {
        Arc::new(self.session_tools(row))
    }

    /// Forget whatever is kept for sessions that no longer have a live scope.
    /// `live` is every live session scope.
    fn retain_live(&self, _live: &[SessionScopeRow]) {}
}

/// The tools of the plan each scope's sessions were last sent with, by scope
/// ref. A plan rides only on a session's first `session.send`, so this keeps
/// it for sessions with no task row to read it back from, such as repository
/// readers. It lives in memory only: after a restart such
/// a session's tools are unknown until it is sent a plan again.
fn sent_plans() -> &'static Mutex<HashMap<String, Arc<Vec<SessionTool>>>> {
    static PLANS: OnceLock<Mutex<HashMap<String, Arc<Vec<SessionTool>>>>> = OnceLock::new();
    PLANS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Keep the tools of `plan`, sent under the scope `scope_ref`. Pokes the
/// scope sync when the change can add or drop the carrier.
pub fn remember_sent_plan(scope_ref: &str, plan: &Value) {
    let tools = plan_tools(plan);
    let views = has_views(&tools);
    let previous = sent_plans()
        .lock()
        .expect("sent plan tools poisoned")
        .insert(scope_ref.to_owned(), Arc::new(tools));
    let had_views = previous.is_some_and(|tools| has_views(&tools));
    if views || had_views {
        crate::scope_owner::scope_set_changed();
    }
}

/// The tools of the plan last sent under `scope_ref`, if one was.
pub fn sent_plan_tools(scope_ref: &str) -> Option<Vec<SessionTool>> {
    shared_sent_plan_tools(scope_ref).map(|tools| (*tools).clone())
}

pub fn shared_sent_plan_tools(scope_ref: &str) -> Option<Arc<Vec<SessionTool>>> {
    sent_plans()
        .lock()
        .expect("sent plan tools poisoned")
        .get(scope_ref)
        .cloned()
}

/// Drop the kept plans of scopes that are no longer live.
pub fn forget_sent_plans_except(live: &HashSet<&str>) {
    sent_plans()
        .lock()
        .expect("sent plan tools poisoned")
        .retain(|scope_ref, _| live.contains(scope_ref.as_str()));
    recorded_plans()
        .lock()
        .expect("recorded plan tool cache lock poisoned")
        .retain(|scope_ref, _| live.contains(scope_ref.as_str()));
    head_plan_cache()
        .lock()
        .expect("head plan provider cache lock poisoned")
        .retain(|scope_ref, _| live.contains(scope_ref.as_str()));
}

struct HeadPlanProviders {
    key: RunnerHeadPlanKey,
    providers: BTreeSet<String>,
}

fn head_plan_cache() -> &'static Mutex<HashMap<String, HeadPlanProviders>> {
    static PLANS: OnceLock<Mutex<HashMap<String, HeadPlanProviders>>> = OnceLock::new();
    PLANS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The change tokens of the live session rows, read for all of them in one store
/// read by [`with_session_tokens`] or [`with_derivation_tokens`]. The per-row
/// lookups below use these instead of starting a read of their own for each row.
type SessionTokens = prefrontal_core_store::SessionScopeTokens;

thread_local! {
    static SESSION_TOKENS: std::cell::RefCell<Option<std::rc::Rc<SessionTokens>>> =
        const { std::cell::RefCell::new(None) };
}

/// The token `find` picks from the tokens read up front, or `None` when no read
/// is in progress on this thread or it didn't cover the row.
fn session_token<T>(find: impl FnOnce(&SessionTokens) -> Option<T>) -> Option<T> {
    SESSION_TOKENS.with(|slot| slot.borrow().as_deref().and_then(find))
}

/// Run `f` with the change tokens of every row in `rows` read in one store read
/// beforehand: the task run revision of each task row and the plan key of each
/// head. The tokens are visible only to this thread and only while `f` runs, so
/// `f` must not await. A row the read didn't cover falls back to its own read, and
/// so does every row when the read fails, so one unreadable row fails only its
/// own lookup, as it would without the shared read.
pub fn with_session_tokens<T>(
    store: &AlfonsoCoreStore,
    rows: &[SessionScopeRow],
    f: impl FnOnce() -> T,
) -> T {
    with_tokens(store, rows, false, f)
}

/// [`with_session_tokens`], also reading each head scope's staged registration
/// and bind-proof verifier ([`pending_head_registration`], [`head_bind_proof`]).
/// A scope set derivation needs those for every head; the input snapshots taken
/// around it do not, so they use [`with_session_tokens`].
pub(crate) fn with_derivation_tokens<T>(
    store: &AlfonsoCoreStore,
    rows: &[SessionScopeRow],
    f: impl FnOnce() -> T,
) -> T {
    with_tokens(store, rows, true, f)
}

fn with_tokens<T>(
    store: &AlfonsoCoreStore,
    rows: &[SessionScopeRow],
    head_facts: bool,
    f: impl FnOnce() -> T,
) -> T {
    use prefrontal_core_store::session_scope::SessionScopeKind;
    let tasks: Vec<&str> = rows
        .iter()
        .filter_map(|row| row.task_id.as_deref())
        .collect();
    let heads: Vec<&str> = rows
        .iter()
        .filter(|row| row.kind == SessionScopeKind::Head)
        .filter_map(|row| row.agent_id.as_deref())
        .collect();
    let head_scopes: Vec<(&str, u64)> = if head_facts {
        rows.iter()
            .filter(|row| row.kind == SessionScopeKind::Head)
            .map(|row| (row.scope_ref.as_str(), row.scope_epoch))
            .collect()
    } else {
        Vec::new()
    };
    let Ok(tokens) = store.session_scope_tokens(&tasks, &heads, &head_scopes) else {
        return f();
    };
    struct Restore(Option<std::rc::Rc<SessionTokens>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            SESSION_TOKENS.with(|slot| *slot.borrow_mut() = self.0.take());
        }
    }
    let _restore =
        Restore(SESSION_TOKENS.with(|slot| slot.replace(Some(std::rc::Rc::new(tokens)))));
    f()
}

/// The registration staged for head scope `scope_ref`, from the tokens read up
/// front by [`with_derivation_tokens`], or from its own store read when no such
/// read covered the scope.
pub(crate) fn pending_head_registration(
    store: &AlfonsoCoreStore,
    scope_ref: &str,
) -> Result<
    Option<prefrontal_core_store::session_scope::HeadScopeRegistration>,
    prefrontal_core_store::CoreStoreError,
> {
    session_token(|tokens| tokens.pending_head_registrations.get(scope_ref).cloned())
        .map_or_else(|| store.pending_head_scope_registration(scope_ref), Ok)
}

/// The bind-proof verifier of head scope `scope_ref` at `scope_epoch`, from the
/// tokens read up front by [`with_derivation_tokens`], or from its own store read
/// when no such read covered that scope and epoch.
pub(crate) fn head_bind_proof(
    store: &AlfonsoCoreStore,
    scope_ref: &str,
    scope_epoch: u64,
) -> Result<Option<String>, prefrontal_core_store::CoreStoreError> {
    session_token(|tokens| {
        tokens
            .head_bind_proofs
            .get(&(scope_ref.to_owned(), scope_epoch))
            .cloned()
    })
    .map_or_else(
        || store.head_scope_bind_proof_sha256(scope_ref, scope_epoch),
        Ok,
    )
}

/// Providers from this scope's durable runner-head plan. `None` means there
/// is no binding, so the caller can fall back to the session's tool snapshot.
pub fn head_plan_providers(
    store: &AlfonsoCoreStore,
    row: &SessionScopeRow,
) -> Result<Option<BTreeSet<String>>, String> {
    head_plan_providers_with(store, row, |json| {
        serde_json::from_str(json).map_err(|e| e.to_string())
    })
}

fn head_plan_providers_with(
    store: &AlfonsoCoreStore,
    row: &SessionScopeRow,
    decode: impl FnOnce(&str) -> Result<Value, String>,
) -> Result<Option<BTreeSet<String>>, String> {
    let Some(agent) = row.agent_id.as_deref() else {
        return Ok(None);
    };
    let Some(key) = session_token(|tokens| tokens.head_plan_keys.get(agent).cloned())
        .map_or_else(|| store.runner_head_plan_key(agent), Ok)
        .map_err(|e| e.to_string())?
    else {
        return Ok(None);
    };
    // Never use a plan for a different session, even for the same head.
    let bound = row.bound_session.as_deref().and_then(|s| s.split_once(':'));
    if bound != Some((key.harness.as_str(), key.native_session.as_str())) {
        return Ok(Some(BTreeSet::new()));
    }
    if let Some(previous) = head_plan_cache()
        .lock()
        .expect("head plan provider cache lock poisoned")
        .get(&row.scope_ref)
        .filter(|previous| previous.key == key)
    {
        return Ok(Some(previous.providers.clone()));
    }
    let json = store
        .runner_head_plan_json_for_key(agent, &key)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "runner head plan changed during read".to_owned())?;
    let providers = plan_providers(&decode(&json)?)?;
    head_plan_cache()
        .lock()
        .expect("head plan provider cache lock poisoned")
        .insert(
            row.scope_ref.clone(),
            HeadPlanProviders {
                key,
                providers: providers.clone(),
            },
        );
    Ok(Some(providers))
}

struct RecordedPlanTools {
    task_id: String,
    bound_session: Option<String>,
    session_id: Option<String>,
    revision: Option<Vec<u8>>,
    plan_json: Option<String>,
    projection: Option<Arc<PlanProjection>>,
}

struct PlanProjection {
    tools: Arc<Vec<SessionTool>>,
    providers: Result<BTreeSet<String>, String>,
}

fn recorded_plans() -> &'static Mutex<HashMap<String, RecordedPlanTools>> {
    static PLANS: OnceLock<Mutex<HashMap<String, RecordedPlanTools>>> = OnceLock::new();
    PLANS.get_or_init(|| Mutex::new(HashMap::new()))
}

#[cfg(test)]
fn recorded_tools(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    row: &SessionScopeRow,
) -> Option<Vec<SessionTool>> {
    shared_recorded_tools(store, row).map(|tools| (*tools).clone())
}

pub fn shared_recorded_tools(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    row: &SessionScopeRow,
) -> Option<Arc<Vec<SessionTool>>> {
    recorded_projection(store, row)
        .ok()
        .flatten()
        .map(|plan| plan.tools.clone())
}

pub fn recorded_plan_providers(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    row: &SessionScopeRow,
) -> Result<BTreeSet<String>, String> {
    match recorded_projection(store, row)? {
        Some(plan) => plan.providers.clone(),
        None => Ok(BTreeSet::new()),
    }
}

fn recorded_projection(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    row: &SessionScopeRow,
) -> Result<Option<Arc<PlanProjection>>, String> {
    let Some(task_id) = row.task_id.as_deref() else {
        return Ok(None);
    };
    let revision = session_token(|tokens| tokens.task_revisions.get(task_id).cloned())
        .map_or_else(|| store.task_run_revision(task_id), Ok)
        .map_err(|e| e.to_string())?;
    let revision = {
        let mut cache = recorded_plans()
            .lock()
            .expect("recorded plan tool cache lock poisoned");
        let revision = match revision {
            Some(revision) => revision,
            None => {
                cache.remove(&row.scope_ref);
                return Ok(None);
            }
        };
        // No task-run revision means the cached plan cannot be validated.
        if let Some(previous) = cache.get(&row.scope_ref).filter(|previous| {
            revision.revision.is_some()
                && previous.task_id == task_id
                && previous.bound_session == row.bound_session
                && previous.session_id == revision.session_id
                && previous.revision == revision.revision
        }) {
            return Ok(previous.projection.clone());
        }
        revision
    };
    let snapshot = store
        .task_recorded_plan(task_id)
        .map_err(|e| e.to_string())?;
    let mut cache = recorded_plans()
        .lock()
        .expect("recorded plan tool cache lock poisoned");
    let snapshot = match snapshot {
        Some(snapshot) => snapshot,
        None => {
            cache.remove(&row.scope_ref);
            return Ok(None);
        }
    };
    // A missing plan is stable at this revision too. Updating the task run
    // changes its revision, so the plan is read again on the next lookup.
    let plan_json = snapshot.plan_json;
    let projection = if let Some(previous) = cache.get(&row.scope_ref).filter(|previous| {
        previous.task_id == task_id
            && previous.bound_session == row.bound_session
            && previous.session_id == snapshot.session_id
            && previous.plan_json == plan_json
    }) {
        previous.projection.clone()
    } else {
        plan_json
            .as_deref()
            .map(|json| {
                let plan = serde_json::from_str(json).map_err(|e| e.to_string())?;
                Ok::<_, String>(Arc::new(PlanProjection {
                    tools: Arc::new(plan_tools(&plan)),
                    providers: plan_providers(&plan),
                }))
            })
            .transpose()?
    };
    cache.insert(
        row.scope_ref.clone(),
        RecordedPlanTools {
            task_id: task_id.to_owned(),
            bound_session: row.bound_session.clone(),
            session_id: snapshot.session_id,
            // Read the revision before the plan so a concurrent run-record update
            // cannot tag an older plan with a newer revision.
            revision: revision.revision,
            plan_json,
            projection: projection.clone(),
        },
    );
    Ok(projection)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn unchanged_scope_sync_does_not_decode_head_or_read_worker_plans() {
        use crate::scope_owner::tests::{FakePort, Fixture};
        use crate::scope_owner::SyncOutcome;
        use prefrontal_core::manager::ManagerTaskStore;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Plans {
            store: Arc<AlfonsoCoreStore>,
            head_decodes: AtomicUsize,
        }

        impl SessionToolsPort for Plans {
            fn session_tools(&self, _: &SessionScopeRow) -> Vec<SessionTool> {
                Vec::new()
            }

            fn try_session_plan_providers(
                &self,
                row: &SessionScopeRow,
            ) -> Result<BTreeSet<String>, String> {
                match row.kind {
                    SessionScopeKind::Head => head_plan_providers_with(&self.store, row, |json| {
                        self.head_decodes.fetch_add(1, Ordering::Relaxed);
                        serde_json::from_str(json).map_err(|e| e.to_string())
                    })
                    .map(Option::unwrap_or_default),
                    SessionScopeKind::Worker => recorded_plan_providers(&self.store, row),
                }
            }
        }

        let fixture = Fixture::new("awaited-work-sync-plan-cost");
        fixture.add_head("head", "broca", "ses_head");
        fixture.launch("worker", "ses_head", Some("broca"));
        let plan =
            |provider| json!({"composition":{"providers":[{"provider":provider,"tools":[]}]}});
        let db = rusqlite::Connection::open(fixture.path()).unwrap();
        db.execute(
            "INSERT INTO runner_head_binding (agent_id, runner_module, harness, native_session,
               project_root, model_json, plan_json, plan_identity, created_at_ms, updated_at_ms)
             VALUES ('head','broca','broca','ses_head','/head','{}',?1,'first',1,1)",
            [plan("charts").to_string()],
        )
        .unwrap();
        fixture
            .store()
            .set_task_substrate_run_json(
                "worker",
                Some(&json!({"refreshed_plan":plan("charts")}).to_string()),
                10,
            )
            .unwrap();
        let plans = Arc::new(Plans {
            store: fixture.store().clone(),
            head_decodes: AtomicUsize::new(0),
        });
        let port = Arc::new(FakePort::default());
        let owner = fixture.owner(&port).with_session_tools_port(plans.clone());
        let counts = || {
            (
                plans.head_decodes.load(Ordering::Relaxed),
                fixture.store().task_recorded_plan_read_count(),
            )
        };

        assert!(matches!(
            owner.sync_once(100).await,
            SyncOutcome::Sent { .. }
        ));
        assert_eq!(
            counts(),
            (1, 1),
            "the first pass decodes each new plan once"
        );
        assert_eq!(owner.sync_once(101).await, SyncOutcome::Unchanged);
        assert_eq!(
            counts(),
            (1, 1),
            "an unchanged pass must not reload either plan"
        );

        db.execute(
            "UPDATE runner_head_binding SET plan_identity='second', plan_json=?1 WHERE agent_id='head'",
            [plan("tables").to_string()],
        ).unwrap();
        assert!(matches!(
            owner.sync_once(102).await,
            SyncOutcome::Sent { .. }
        ));
        assert_eq!(counts(), (2, 1), "only the changed head plan is decoded");
        let calls = port.calls();
        let head = calls[1]
            .1
            .iter()
            .find(|record| record.kind == subc_protocol::scope::ScopeKind::Head)
            .unwrap();
        assert!(head
            .carriers
            .iter()
            .any(|c| c.principal == crate::scope_owner::reserved("tables")));
        assert!(!head
            .carriers
            .iter()
            .any(|c| c.principal == crate::scope_owner::reserved("charts")));
    }

    #[test]
    fn recorded_catalog_caches_missing_plans_until_revision_changes() {
        use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
        let scratch = prefrontal_core_store::ScratchDir::new("recorded-catalog-missing");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "recorded-catalog-missing",
                scratch.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
        let task_id = "bg_catalog_missing";
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        let row = SessionScopeRow {
            scope_ref: "catalog-missing-scope".into(),
            kind: SessionScopeKind::Worker,
            scope_epoch: 1,
            harness: ScopeHarness::Broca,
            agent_id: None,
            task_id: Some(task_id.into()),
            bound_session: None,
            parent: None,
            removed_at: None,
        };
        // Each write changes the run revision, including writes that still
        // leave the task with no recorded plan.
        for (index, run) in [
            "{}",
            r#"{"last_send":{"request":{"plan":null}},"run_sends":{}}"#,
            r#"{"refreshed_plan":{"composition":{"providers":[{"provider":"charts","tools":[{"name":"first","capabilities":[]}] }]}}}"#,
            "{}",
        ]
        .into_iter()
        .enumerate()
        {
            store
                .set_task_substrate_run_json(task_id, Some(run), index as i64 + 2)
                .unwrap();
            let expected = (index == 2).then(|| vec![SessionTool::new("charts", "first", &[])]);
            assert_eq!(recorded_tools(&store, &row), expected);
            assert_eq!(
                store.task_recorded_plan_read_count(),
                index + 1,
                "each changed revision must re-read the plan, even when tools remain absent"
            );
            for _ in 0..3 {
                assert_eq!(recorded_tools(&store, &row), expected);
            }
            assert_eq!(
                store.task_recorded_plan_read_count(),
                index + 1,
                "unchanged scope passes must not query tasks with or without a recorded plan"
            );
        }
        recorded_plans().lock().unwrap().remove(&row.scope_ref);
    }

    #[test]
    fn recorded_catalog_queries_plan_only_when_run_or_session_changes() {
        use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
        let scratch = prefrontal_core_store::ScratchDir::new("recorded-catalog-revision");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "recorded-catalog-revision",
                scratch.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
        let task_id = "bg_catalog_revision";
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store.set_task_session(task_id, "session-a", 1, 1).unwrap();
        let mut row = SessionScopeRow {
            scope_ref: "catalog-revision-scope".into(),
            kind: SessionScopeKind::Worker,
            scope_epoch: 1,
            harness: ScopeHarness::Broca,
            agent_id: None,
            task_id: Some(task_id.into()),
            bound_session: Some("session-a".into()),
            parent: None,
            removed_at: None,
        };
        let plan = |name| json!({"composition":{"providers":[{"provider":"charts","tools":[{"name":name,"capabilities":[VIEW_TAG]}]}]}});
        store
            .set_task_substrate_run_json(
                task_id,
                Some(&json!({"last_send":{"request":{"plan":plan("first")}}}).to_string()),
                2,
            )
            .unwrap();
        assert_eq!(store.task_recorded_plan_read_count(), 0);
        assert_eq!(recorded_tools(&store, &row).unwrap()[0].name, "first");
        assert_eq!(store.task_recorded_plan_read_count(), 1);
        for _ in 0..3 {
            assert_eq!(recorded_tools(&store, &row).unwrap()[0].name, "first");
        }
        assert_eq!(
            store.task_recorded_plan_read_count(),
            1,
            "unchanged scope lookups must not query the retained plan again"
        );
        store
            .set_task_substrate_run_json(
                task_id,
                Some(&json!({"refreshed_plan":plan("replacement")}).to_string()),
                3,
            )
            .unwrap();
        assert_eq!(recorded_tools(&store, &row).unwrap()[0].name, "replacement");
        assert_eq!(store.task_recorded_plan_read_count(), 2);
        assert_eq!(recorded_tools(&store, &row).unwrap()[0].name, "replacement");
        assert_eq!(store.task_recorded_plan_read_count(), 2);

        let version = store.get_task(task_id).unwrap().unwrap().row_version;
        store
            .set_task_session(task_id, "session-b", version, 4)
            .unwrap();
        assert_eq!(recorded_tools(&store, &row).unwrap()[0].name, "replacement");
        assert_eq!(store.task_recorded_plan_read_count(), 3);
        row.bound_session = Some("session-b".into());
        assert_eq!(recorded_tools(&store, &row).unwrap()[0].name, "replacement");
        assert_eq!(store.task_recorded_plan_read_count(), 4);
        assert_eq!(recorded_tools(&store, &row).unwrap()[0].name, "replacement");
        assert_eq!(store.task_recorded_plan_read_count(), 4);
        recorded_plans().lock().unwrap().remove(&row.scope_ref);
    }

    #[test]
    fn recorded_catalog_cache_revalidates_plan_and_session_without_hydration() {
        use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
        use std::sync::atomic::{AtomicUsize, Ordering};
        static DENIED: AtomicUsize = AtomicUsize::new(0);
        let scratch = prefrontal_core_store::ScratchDir::new("recorded-catalog-projection");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "recorded-catalog-projection",
                scratch.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_catalog_projection".into(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store
            .set_task_session("bg_catalog_projection", "session-a", 1, 1)
            .unwrap();
        let mut row = SessionScopeRow {
            scope_ref: "catalog-projection-scope".into(),
            kind: SessionScopeKind::Worker,
            scope_epoch: 1,
            harness: ScopeHarness::Broca,
            agent_id: None,
            task_id: Some("bg_catalog_projection".into()),
            bound_session: Some("session-a".into()),
            parent: None,
            removed_at: None,
        };
        assert_eq!(recorded_tools(&store, &row), None);
        let plan = |name| json!({"composition":{"providers":[{"provider":"charts","tools":[{"name":name,"capabilities":[VIEW_TAG]}]}]}});
        store
            .set_task_substrate_run_json(
                "bg_catalog_projection",
                Some(&json!({"refreshed_plan":plan("first")}).to_string()),
                2,
            )
            .unwrap();
        store.deny_sql_table_read("manager_task_run_heartbeat", &DENIED);
        for _ in 0..12 {
            assert_eq!(
                recorded_tools(&store, &row),
                Some(vec![SessionTool::new("charts", "first", &[VIEW_TAG])])
            );
        }
        assert_eq!(
            DENIED.load(Ordering::SeqCst),
            0,
            "twelve scope lookups must do zero full getter hydrations"
        );
        store.clear_sql_fault();
        let version = store
            .get_task("bg_catalog_projection")
            .unwrap()
            .unwrap()
            .row_version;
        store
            .set_task_substrate_run_json(
                "bg_catalog_projection",
                Some(&json!({"refreshed_plan":plan("replacement")}).to_string()),
                3,
            )
            .unwrap();
        assert_eq!(
            store
                .get_task("bg_catalog_projection")
                .unwrap()
                .unwrap()
                .row_version,
            version
        );
        assert_eq!(recorded_tools(&store, &row).unwrap()[0].name, "replacement");
        store
            .set_task_session("bg_catalog_projection", "session-b", version, 4)
            .unwrap();
        row.bound_session = Some("session-b".into());
        assert_eq!(recorded_tools(&store, &row).unwrap()[0].name, "replacement");
        let cache = recorded_plans().lock().unwrap();
        assert_eq!(
            cache[&row.scope_ref].session_id.as_deref(),
            Some("session-b")
        );
        drop(cache);
        store
            .set_task_substrate_run_json("bg_catalog_projection", Some("{}"), 5)
            .unwrap();
        assert_eq!(recorded_tools(&store, &row), None);
        assert!(recorded_plans().lock().unwrap()[&row.scope_ref]
            .projection
            .is_none());
        recorded_plans().lock().unwrap().remove(&row.scope_ref);
    }

    fn module(id: &str, provides: &[&str], verified: Option<bool>) -> Value {
        let mut entry = json!({"module_id": id, "capabilities": {"provides": provides}});
        if let Some(verified) = verified {
            entry["nonce_verified"] = json!(verified);
        }
        entry
    }

    #[test]
    fn the_carrier_is_the_one_verified_claimant_by_capability_not_by_id() {
        let catalog = [
            module("viewer", &[CAPABILITY], Some(true)),
            module("occipital", &["tool-provider/v1"], Some(true)),
            module("pretender", &[CAPABILITY], Some(false)),
            module("silent", &[CAPABILITY], None),
        ];
        assert_eq!(
            choose_carrier(&catalog),
            CarrierChoice::One("viewer".into())
        );
        assert_eq!(choose_carrier(&catalog[1..]), CarrierChoice::None);
        assert_eq!(choose_carrier(&[]), CarrierChoice::None);
    }

    #[test]
    fn two_verified_claimants_choose_neither() {
        let catalog = [
            module("viewer-b", &[CAPABILITY], Some(true)),
            module("viewer-a", &[CAPABILITY], Some(true)),
        ];
        assert_eq!(
            choose_carrier(&catalog),
            CarrierChoice::Ambiguous(vec!["viewer-a".into(), "viewer-b".into()])
        );
    }

    #[test]
    fn targets_name_the_runner_then_view_and_show_ui_providers_never_the_carrier() {
        let tools = [
            SessionTool::new("aft", "read", &["code.read/v1"]),
            SessionTool::new("charts", "plot", &["chart/v1", VIEW_TAG]),
            SessionTool::new("board", "show_ui", &[]),
            SessionTool::new("charts", "table", &[VIEW_TAG]),
            SessionTool::new("viewer", "inspect", &[VIEW_TAG]),
        ];
        assert_eq!(
            targets(&tools, Some("broca"), "viewer"),
            Some(vec!["broca".into(), "board".into(), "charts".into()])
        );
        assert_eq!(
            targets(&tools, None, "viewer"),
            Some(vec!["board".into(), "charts".into()])
        );
        assert_eq!(targets(&tools[..1], Some("broca"), "viewer"), None);
        // The carrier serving show_ui leaves only the runner, or nothing.
        let show_ui = [SessionTool::new("viewer", SHOW_UI_TOOL, &[])];
        assert_eq!(
            targets(&show_ui, Some("broca"), "viewer"),
            Some(vec!["broca".into()])
        );
        assert_eq!(targets(&show_ui, None, "viewer"), Some(Vec::new()));
        assert_eq!(
            listing(Some("viewer"), &show_ui, None),
            Listing::NoTargets {
                carrier: "viewer".into()
            }
        );
        // A prefixed or differently versioned tag is a different string.
        let near = [SessionTool::new(
            "x",
            "y",
            &["x:tool.view/v1", "tool.view/v2"],
        )];
        assert_eq!(targets(&near, Some("broca"), "viewer"), None);
    }

    #[test]
    fn plan_and_catalog_tools_read_providers_names_and_tags() {
        let plan = json!({"composition": {"providers": [
            {"provider": "aft", "tools": [{"name": "read", "capabilities": ["code.read/v1"]}]},
            {"provider": "charts", "tools": [{"name": "plot", "capabilities": [VIEW_TAG]}]}
        ]}});
        assert_eq!(
            plan_tools(&plan),
            vec![
                SessionTool::new("aft", "read", &["code.read/v1"]),
                SessionTool::new("charts", "plot", &[VIEW_TAG]),
            ]
        );
        let catalog = [json!({"module_id": "board", "name": "show_ui", "capabilities": []})];
        assert_eq!(
            catalog_tools(&catalog),
            vec![SessionTool::new("board", "show_ui", &[])]
        );
    }

    #[test]
    fn a_widened_carrier_never_passes_the_target_limit() {
        let reserved = |id: &str| Principal::Reserved {
            module_id: id.into(),
        };
        let full: Vec<String> = (0..MAX_CARRIER_TARGETS).map(|i| format!("m{i}")).collect();
        let mut carriers = vec![ScopeCarrier::new(reserved("viewer")).with_targets(Some(full))];
        let before = carriers.clone();
        assert!(!add_carrier(
            &mut carriers,
            ScopeCarrier::new(reserved("viewer")).with_targets(Some(vec!["extra".into()]))
        ));
        assert_eq!(carriers, before);
        let mut bare = vec![ScopeCarrier::new(reserved("viewer"))];
        assert!(add_carrier(
            &mut bare,
            ScopeCarrier::new(reserved("viewer")).with_targets(Some(vec!["extra".into()]))
        ));
        assert_eq!(bare, vec![ScopeCarrier::new(reserved("viewer"))]);
    }
}
