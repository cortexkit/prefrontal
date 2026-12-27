//! Asks the person about modules that aren't CortexKit's own and want to work
//! in chats, keeps their answers, and lists them for the Permissions page.
//!
//! One loop compares the service's list of modules with the saved answers. It
//! files and withdraws the cards in Approvals and has the plans of all chats
//! composed again when an answer or a module changed what they may hold. When an
//! allowed module comes back, for example in a new version, the running Fonsos
//! that work without its hooks are asked to compose again too. Nothing else
//! waits for the loop: without Approvals a module stays out of the plans.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use prefrontal_core::causes::phrases::{self, Text};
use prefrontal_core_store::module_hook_permission::{HookAnswer, ModuleHookPermission};
use prefrontal_core_store::user_notice::own::{ModuleGoneHow, Thing};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde_json::{json, Value};
use subc_client_rs::async_trait;
use subc_protocol::{ErrorBody, Principal};
use tokio::sync::Notify;

use crate::catalog_follower::RawCatalog;
use crate::consent_client::{ConsentClient, CAP_CONSENT_NO_EXPIRY_V1};
use crate::fetch_plan::module_hooks::{
    self,
    card::{self, Asked},
    list::HookList,
    policy::{self, ForeignModule, HookPolicy, Presence, Wants},
    problems,
};
use crate::fetch_plan::required::Unserved;
use crate::manager_runtime::ManagerRuntime;
use crate::runner_head_runtime::Returns;

/// Prefrontal lists and removes the answers itself.
pub const CAPABILITY: &str = "permissions/v1";
pub const LIST: &str = "permissions.list";
pub const REVOKE: &str = "permissions.revoke";
pub const OPERATOR_REQUIRED: &str = "permissions_operator_required";

/// What Approvals declares when it takes these cards as they are filed.
const NEEDED: [&str; 3] = [
    "card-requester-prefrontal/v1",
    "card-no-answer/v1",
    CAP_CONSENT_NO_EXPIRY_V1,
];
const CARD_WORDS: &str = "card-words/v1";

const SCOPE: &str = "module_hooks";
const ALLOW_ID: &str = "module-hooks:allow:";
const DENY_ID: &str = "module-hooks:deny:";

/// The rest while a module that isn't CortexKit's own offers hooks, or the
/// person answered about one.
const WATCHED: Duration = Duration::from_secs(15);
/// The rest on every other computer. A change of the module list ends it.
const IDLE: Duration = Duration::from_secs(10 * 60);
const DAEMON_WAIT: Duration = Duration::from_secs(5);

/// What the loop knows between its passes.
#[derive(Default)]
pub(crate) struct State {
    known: Mutex<Known>,
    /// Woken when an answer was removed.
    changed: Notify,
    /// Cards in a state that this version doesn't know. Only the next start,
    /// perhaps of a newer version, asks about them again.
    passed_over: Mutex<BTreeSet<String>>,
}

impl State {
    fn passed_over(&self) -> std::sync::MutexGuard<'_, BTreeSet<String>> {
        let cards = self.passed_over.lock();
        cards.expect("passed over cards poisoned")
    }
}

static STATE: LazyLock<State> = LazyLock::new(State::default);

#[derive(Default)]
struct Known {
    policy: HookPolicy,
    effect: BTreeMap<String, Value>,
    /// The service's entry of each allowed module when it last ran and took
    /// requests, or when its list couldn't be read. It names the running
    /// process, so a restart changes it.
    entries: BTreeMap<String, Value>,
    /// Why no card can be filed.
    approvals: Option<String>,
}

/// What a pass found that concerns the plans of running Fonsos.
#[derive(Debug, Default, PartialEq, Eq)]
struct Changed {
    /// What plans may hold is different, so all are composed again.
    policy: bool,
    /// Allowed modules that came back, or whose entry changed otherwise.
    returned: BTreeSet<String>,
}

/// What this computer knows about a module.
#[async_trait]
trait ModuleFacts: Send + Sync {
    /// Where its program is. `None` when the service doesn't say.
    async fn path(&self, module: &str) -> Result<Option<String>, String>;
    /// The names of the live Fonsos whose persona requires it. `None` when that
    /// can't be said of each of them.
    fn required_by(&self, module: &str) -> Option<Vec<String>>;
}

fn unavailable(error: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new("permissions_store_unavailable", error.to_string())
}

/// The name of this computer as people know it from its settings.
fn computer_name() -> String {
    prefrontal_base::host_name::host_name().unwrap_or_else(|| "this computer".into())
}

/// One comparison of the service's list with the saved answers.
struct Pass<'a> {
    store: &'a AlfonsoCoreStore,
    approvals: Option<&'a ConsentClient>,
    known: &'a dyn ModuleFacts,
    computer: &'a str,
    now: i64,
}

impl Pass<'_> {
    /// Bring cards, answers and notices up to date. Answers what changed for the
    /// plans of the chats.
    async fn run(&self, state: &State, catalog: &RawCatalog) -> Result<Changed, CoreStoreError> {
        let mut installed = None;
        if catalog.complete == Some(true) {
            let modules: Vec<String> = catalog
                .modules
                .iter()
                .filter_map(|entry| entry["module_id"].as_str().map(str::to_owned))
                .collect();
            self.store.note_installed_hook_modules(&modules, self.now)?;
            installed = Some(modules.into_iter().collect());
        }
        let mut approvals = Ok(());
        // The answers first: one that was given to a card counts before another
        // card takes its place.
        for row in self.store.module_hook_permissions()? {
            let open = row.card.as_ref().map(|open| &open.card_id);
            if approvals.is_ok() && open.is_some_and(|id| !state.passed_over().contains(id)) {
                approvals = self.read_answer(state, &row).await?;
            }
        }
        let policy = HookPolicy::new(self.store.module_hook_permissions()?, catalog);
        for (module, foreign) in policy.foreign() {
            self.note_gone(module, foreign)?;
            if approvals.is_ok() {
                approvals = self.settle_card(module, foreign).await?;
            }
        }
        let policy = HookPolicy::new(self.store.module_hook_permissions()?, catalog);
        let mut known = state.known.lock().expect("module permissions poisoned");
        let effect = policy.effect(&known.effect);
        let mut entries = std::mem::take(&mut known.entries);
        entries.retain(|module, _| policy.allows(module) || policy.is_unreadable(module));
        let running: BTreeSet<&str> = policy.running().collect();
        let mut returned = BTreeSet::new();
        for entry in &catalog.modules {
            let module = entry["module_id"].as_str().unwrap_or_default();
            let usable = running.contains(module);
            if !(usable || policy.is_unreadable(module)) || entry["ready"] == false {
                continue;
            }
            let before = entries.insert(module.to_owned(), entry.clone());
            // A module that is seen for the first time changes the policy.
            // One whose list can't be read has nothing to come back with.
            if usable && before.is_some_and(|before| before != *entry) {
                returned.insert(module.to_owned());
            }
        }
        for module in &returned {
            problems::forget(module);
        }
        problems::forget_others(&policy, installed.as_ref());
        let changed = Changed {
            policy: effect != known.effect,
            returned,
        };
        *known = Known {
            policy,
            effect,
            entries,
            approvals: approvals.err(),
        };
        Ok(changed)
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        let approvals = self
            .approvals
            .ok_or_else(|| ErrorBody::new("consent_not_bound", "Approvals isn't there"))?;
        approvals.call(method, params, None, self.now).await
    }

    /// Use the answer to a module's open card. The outer error is the store's,
    /// the inner one says why Approvals couldn't be asked.
    async fn read_answer(
        &self,
        state: &State,
        row: &ModuleHookPermission,
    ) -> Result<Result<(), String>, CoreStoreError> {
        let (module, Some(open)) = (&row.module_id, &row.card) else {
            return Ok(Ok(()));
        };
        let id = &open.card_id;
        let card = match self
            .call("consent.get", json!({"elicitation_id": id}))
            .await
        {
            Ok(card) => card,
            Err(error) if is_unknown_card(&error) => {
                self.store.close_module_hook_card(module, id)?;
                return Ok(Ok(()));
            }
            Err(error) => return Ok(Err(error.message)),
        };
        let choice = card["answered_choice_id"].as_str();
        match (card["state"].as_str(), choice) {
            (Some("pending"), _) => {}
            // Approvals asked for "Verify it's you". Without its mark nobody
            // knows that the person was there, so this is no answer.
            (Some("answered"), Some(choice))
                if choice == card::DENY
                    || choice == card::ALLOW && card["presence"] == "verified" =>
            {
                let at_ms = card["answered_at_ms"].as_i64().unwrap_or(self.now);
                self.store
                    .answer_module_hook_card(module, id, choice == card::ALLOW, at_ms)?;
            }
            (Some("answered" | "expired" | "withdrawn"), _) => {
                self.store.close_module_hook_card(module, id)?;
            }
            (Some(word), _) => {
                tracing::warn!(%module, card = %id, state = word, "passed over a card in a state that this version doesn't know");
                state.passed_over().insert(id.clone());
            }
            (None, _) => return Ok(Err("Approvals answered with the state None".into())),
        }
        Ok(Ok(()))
    }

    /// File the card that a module needs, or take away one that it no longer
    /// needs.
    async fn settle_card(
        &self,
        module: &str,
        foreign: &ForeignModule,
    ) -> Result<Result<(), String>, CoreStoreError> {
        let open = foreign.saved.card.as_ref();
        if !matches!(foreign.presence, Presence::Running | Presence::Uninstalled) {
            // It says nothing new until it runs, so its card stays.
            return Ok(Ok(()));
        }
        let wanted = foreign.wanted().filter(|wanted| {
            !foreign
                .allowed()
                .is_some_and(|allowed| wanted.is_inside(allowed))
                && !foreign.is_declined(wanted)
        });
        let Some(wanted) = wanted else {
            let Some(open) = open else {
                return Ok(Ok(()));
            };
            let id = &open.card_id;
            return match self
                .call("consent.withdraw", json!({"elicitation_id": id}))
                .await
            {
                Err(error) if !is_unknown_card(&error) => Ok(Err(error.message)),
                _ => {
                    self.store.close_module_hook_card(module, id)?;
                    Ok(Ok(()))
                }
            };
        };
        let hooks = wanted.to_value().to_string();
        if open.is_some_and(|open| open.hooks == hooks) {
            return Ok(Ok(()));
        }
        match self.file(module, wanted, foreign.allowed()).await {
            Ok(id) => {
                self.store.save_module_hook_card(module, &id, &hooks)?;
                Ok(Ok(()))
            }
            Err(error) => Ok(Err(error)),
        }
    }

    /// File one card. The same filing finds the open card again, so one that
    /// was filed but not saved isn't filed twice.
    async fn file(
        &self,
        module: &str,
        hooks: &HookList,
        allowed: Option<&HookList>,
    ) -> Result<String, String> {
        let approvals = self.approvals.ok_or("Approvals isn't there")?;
        let declared = approvals
            .provider_capabilities(self.now)
            .await
            .map_err(|error| error.message)?;
        if let Some(missing) = NEEDED
            .iter()
            .find(|needed| !declared.iter().any(|declared| declared == *needed))
        {
            return Err(format!("Approvals doesn't declare {missing}"));
        }
        let program = self.known.path(module).await?;
        let asked = Asked {
            module,
            computer: self.computer,
            program: program.as_deref(),
            hooks,
            allowed,
        };
        let with_words = if declared.iter().any(|capability| capability == CARD_WORDS) {
            self.store
                .get_local_machine_binding()
                .ok()
                .flatten()
                .and_then(|binding| asked.filing_with_words(&binding.machine_id))
        } else {
            None
        };
        let reply = match with_words {
            Some(filing) => match self.call("consent.request", filing).await {
                Err(error) if error.code == "elicitation_invalid_request" => {
                    // This is a refusal of the request, not an unknown transport outcome.
                    tracing::warn!(module, code = %error.code, "Approvals refused the card with words; filing in English only");
                    self.call("consent.request", asked.filing()).await
                }
                reply => reply,
            },
            None => self.call("consent.request", asked.filing()).await,
        }
        .map_err(|error| error.message)?;
        reply["elicitation_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| "Approvals filed a card without an id".into())
    }

    /// Chats would wait for this module, but it was stopped or uninstalled, and
    /// they go on unless their persona requires it. The service can't say who
    /// did it, so the person is told.
    fn note_gone(&self, module: &str, foreign: &ForeignModule) -> Result<(), CoreStoreError> {
        let what = match foreign.presence {
            _ if !foreign.may_hold_up_chats() => None,
            Presence::Running => None,
            Presence::TurnedOff => Some(ModuleGoneHow::Stopped),
            Presence::Uninstalled => Some(ModuleGoneHow::Removed),
            // A crash or a restart: the chats wait for it.
            Presence::Starting | Presence::NotAnswering => return Ok(()),
        };
        self.store
            .note_module_gone(module, what, || self.known.required_by(module), self.now)
    }
}

fn is_unknown_card(error: &ErrorBody) -> bool {
    matches!(
        error.code.as_str(),
        "elicitation_not_found" | "elicitation_not_owner"
    )
}

struct Daemon<'a>(&'a ManagerRuntime);

#[async_trait]
impl ModuleFacts for Daemon<'_> {
    async fn path(&self, module: &str) -> Result<Option<String>, String> {
        let slot = self.0.catalog_consumer();
        let read = async {
            let consumer = crate::catalog_follower::shared_daemon_catalog_consumer(
                self.0.connection_file(),
                &slot,
            )
            .await
            .map_err(|error| error.message)?;
            let list = consumer.supervisor_list().await;
            let list = list.map_err(|error| error.to_string())?;
            let entries = serde_json::to_value(list.modules).map_err(|error| error.to_string())?;
            // A script runs in another program. The script is what the person
            // installed.
            let script = entry(&entries, module)["script"]["path"].as_str();
            if let Some(script) = script {
                return Ok(Some(script.to_owned()));
            }
            let provenance = consumer.supervisor_provenance(Some(module.into())).await;
            let provenance = provenance.map_err(|error| error.to_string())?;
            let entries =
                serde_json::to_value(provenance.modules).map_err(|error| error.to_string())?;
            let program = entry(&entries, module)["daemon_observed"]["spawned_from"].as_str();
            Ok(program.map(str::to_owned))
        };
        tokio::time::timeout(DAEMON_WAIT, read)
            .await
            .unwrap_or_else(|_| Err("The service didn't say where the program is".into()))
    }

    fn required_by(&self, module: &str) -> Option<Vec<String>> {
        fonsos_requiring(self.0, module)
    }
}

/// The names of the live Fonsos whose persona requires a capability of
/// `module`, or `None` when one of them can't be read.
pub(crate) fn fonsos_requiring(manager: &ManagerRuntime, module: &str) -> Option<Vec<String>> {
    let store = &manager.store;
    let mut names = Vec::new();
    for head in store.live_runner_head_binding_summaries().ok()? {
        let root = std::path::Path::new(&head.project_root);
        let input = manager.capture_head_plan_input(&head.agent_id, root);
        let Some(input) = input.ok()? else { continue };
        let requires = input
            .mandatory_capabilities()
            .filter_map(|tag| tag.split_once(':'))
            .any(|(owner, _)| owner == module);
        if requires {
            names.push(store.get_agent_row(&head.agent_id).ok()??.name);
        }
    }
    names.sort();
    Some(names)
}

fn entry<'a>(entries: &'a Value, module: &str) -> &'a Value {
    entries
        .as_array()
        .and_then(|entries| entries.iter().find(|entry| entry["module_id"] == module))
        .unwrap_or(&Value::Null)
}

/// The cards whose answer the loop waits for. Each wait takes one of the calls
/// that the connection to the service holds at a time, so there are only a few.
/// The answers to further cards are found by the next pass.
fn open_cards(store: &AlfonsoCoreStore, answered: &BTreeSet<String>) -> Vec<String> {
    let rows = store.module_hook_permissions().unwrap_or_default();
    rows.into_iter()
        .filter_map(|row| Some(row.card?.card_id))
        .filter(|card| !answered.contains(card))
        .take(4)
        .collect()
}

/// Wait until the person answers one of `cards`, and name it. A chat has to get
/// what they allowed before they write their next message. Never ends while all
/// are open or Approvals doesn't answer: the loop's own rest covers that.
async fn next_answer(approvals: Option<&ConsentClient>, cards: &[String]) -> String {
    let Some(approvals) = approvals else {
        return std::future::pending().await;
    };
    let waits = cards.iter().map(|card| {
        Box::pin(async move {
            // The rest ends this wait before Approvals does, and the next pass
            // starts another one.
            let asked = json!({
                "elicitation_id": card,
                "timeout_ms": 2 * WATCHED.as_millis() as u64,
            });
            let now = crate::clock::now_ms();
            match approvals.call("consent.await", asked, None, now).await {
                Ok(reply) if reply["state"] != "pending" => card.clone(),
                _ => std::future::pending().await,
            }
        })
    });
    let waits: Vec<_> = waits.collect();
    if waits.is_empty() {
        return std::future::pending().await;
    }
    futures_util::future::select_all(waits).await.0
}

/// Follow the service's list until the runtime ends.
pub(crate) async fn watch<T>(manager: &ManagerRuntime, mut lists: tokio::sync::watch::Receiver<T>) {
    let computer = computer_name();
    let state = &*STATE;
    let mut returns = Returns::default();
    let mut rest = Duration::ZERO;
    // A card that stays open here after its answer, because the pass failed, is
    // left to the rest. Waiting for it again would end at once each time.
    let mut answered = BTreeSet::new();
    loop {
        let cards = open_cards(&manager.store, &answered);
        let approvals = manager.consent_client();
        tokio::select! {
            () = tokio::time::sleep(rest) => {}
            card = next_answer(approvals.as_deref(), &cards) => {
                answered.insert(card);
            }
            () = state.changed.notified() => {}
            changed = lists.changed() => if changed.is_err() {
                return;
            }
        }
        lists.borrow_and_update();
        rest = match pass(manager, state, &computer, &mut returns).await {
            Ok(rest) => rest,
            Err(error) => {
                tracing::warn!(%error, "couldn't compare the installed modules with the person's answers");
                WATCHED
            }
        };
    }
}

impl ManagerRuntime {
    /// Whose hooks a plan that is composed from `modules` may hold.
    pub async fn module_hook_policy(
        &self,
        modules: &[Value],
    ) -> Result<std::sync::Arc<HookPolicy>, crate::op_error::ManagerOpError> {
        policy::read(&self.store, self.connection_file(), modules).await
    }
}

/// The live Fonsos whose accepted plan has no hooks of one of `modules`.
fn heads_without(
    store: &AlfonsoCoreStore,
    modules: &BTreeSet<String>,
) -> Result<Vec<String>, CoreStoreError> {
    let mut heads = Vec::new();
    for head in store.live_runner_head_binding_summaries()? {
        let Some(binding) = store.runner_head_binding(&head.agent_id)? else {
            continue;
        };
        let items = binding.plan["step_transform_items"].as_array();
        let has = |module: &String| {
            items.is_some_and(|items| items.iter().any(|item| item["provider"] == *module))
        };
        if !modules.iter().all(has) {
            heads.push(head.agent_id);
        }
    }
    Ok(heads)
}

/// Compare once, and ask for new plans where that can change them. `returns`
/// keeps a module that restarts in a loop from asking each time; what it holds
/// back is asked for in a later pass.
pub(crate) async fn pass(
    manager: &ManagerRuntime,
    state: &State,
    computer: &str,
    returns: &mut Returns,
) -> Result<Duration, String> {
    let store = &manager.store;
    let text = |error: CoreStoreError| error.to_string();
    let asked = !store.module_hook_permissions().map_err(text)?.is_empty();
    if !asked {
        let modules = manager.daemon_catalog_modules().await;
        let modules = modules.map_err(|error| error.message)?;
        if !policy::any_foreign_hooks(&modules) {
            return Ok(IDLE);
        }
    }
    let catalog = policy::read_catalog(manager.connection_file())
        .await
        .map_err(|error| error.message)?;
    let approvals = manager.consent_client();
    let changed = Pass {
        store,
        approvals: approvals.as_deref(),
        known: &Daemon(manager),
        computer,
        now: crate::clock::now_ms(),
    }
    .run(state, &catalog)
    .await
    .map_err(text)?;
    let returned = returns.due(changed.returned, tokio::time::Instant::now());
    if changed.policy {
        for head in store.live_runner_head_binding_summaries().map_err(text)? {
            manager.request_runner_head_recompose(&head.agent_id);
        }
    } else if !returned.is_empty() {
        for agent in heads_without(store, &returned).map_err(text)? {
            manager.request_runner_head_recompose(&agent);
        }
    }
    Ok(WATCHED)
}

/// Hold a Fonso whose plan had to go without a module that its persona needs,
/// or end that hold. `missing` says why the module isn't in the plan.
pub(crate) fn settle_hold(
    store: &AlfonsoCoreStore,
    agent: &str,
    missing: Option<&Unserved>,
) -> Result<(), CoreStoreError> {
    let now = crate::clock::now_ms();
    let Some(missing) = missing else {
        return store.release_head_module_hold(agent, now).map(|_| ());
    };
    let module = missing
        .module
        .as_deref()
        .ok_or_else(|| CoreStoreError::new("Missing permission without a module".into()))?;
    store
        .hold_head_for_module(agent, &missing.detail(), Thing::new(module, module), now)
        .map(|_| ())
}

/// Whether a refused plan waits for a module that the person allowed, so that
/// the same plan can work as soon as the module answers.
pub(crate) fn waits_for_module(error: &ErrorBody) -> bool {
    let detail = error.detail.as_ref();
    error.code == crate::fetch_plan::required::UNSERVED_CODE
        && detail.is_some_and(|detail| {
            detail["retryable"] == true
                && detail["capability"]
                    .as_str()
                    .is_some_and(|tag| policy::module_of_required_tag(tag).is_some())
        })
}

impl ManagerRuntime {
    /// Serve the Permissions page. Approvals checks who asks before it passes
    /// anything on, so only Approvals itself is served.
    pub fn dispatch_permissions(
        &self,
        caller: Option<&Principal>,
        method: &str,
        params: &Value,
    ) -> Result<Value, ErrorBody> {
        if !matches!(caller, Some(Principal::Reserved { module_id }) if module_id == "cingulate") {
            return Err(ErrorBody::new(
                OPERATOR_REQUIRED,
                "Only Approvals may read or remove these permissions.",
            ));
        }
        if method == LIST {
            return list(&self.store, &STATE, params);
        }
        let reply = revoke(&self.store, &STATE, params);
        if reply.is_ok() {
            STATE.changed.notify_one();
        }
        reply
    }

    /// Findings for `diagnostics.findings`, from the last comparison. Nothing is
    /// asked here.
    pub(crate) fn module_permission_findings(&self, now: i64) -> Vec<Value> {
        findings(&STATE, now)
    }
}

/// A row's texts for an app that speaks another language. An app shows a row whole in
/// one language, so a row that lacks the words of one of its texts gets none.
struct RowWords(Option<serde_json::Map<String, Value>>);

impl RowWords {
    /// What the contract gives the words of one row.
    const MAX_BYTES: usize = 1024;

    fn new(scope_label: Option<Text>) -> Self {
        let mut row = Self(Some(serde_json::Map::new()));
        row.add("subject_label", Some(phrases::your_chats()));
        row.add("scope_label", scope_label);
        row
    }

    fn add(&mut self, text: &str, words: Option<Text>) {
        match (&mut self.0, words) {
            (Some(row), Some(words)) => {
                row.insert(text.to_owned(), json!(words));
            }
            _ => self.0 = None,
        }
    }

    fn put_on(self, row: &mut Value) {
        let words = self.0.map(Value::Object);
        if let Some(words) = words.filter(|words| words.to_string().len() <= Self::MAX_BYTES) {
            row["words"] = words;
        }
    }
}

fn grant_row(id: &str, module: &str, label: &str, answer: &HookAnswer) -> Value {
    let mut grant = json!({
        "id": format!("{id}{module}"),
        "holder": {"kind": "installed_module", "module_id": module, "label": module},
        "module": prefrontal_core::MODULE_ID,
        "subject_label": "Your chats",
        "scope": SCOPE,
        "scope_label": label,
        "granted_at_ms": answer.at_ms,
        "source": "person",
    });
    if let Some(card) = &answer.card_id {
        grant["card_ref"] = json!(card);
    }
    grant
}

fn allowed_row(
    module: &str,
    yes: &HookAnswer,
    hooks: &HookList,
    problem: Option<problems::Problem>,
) -> Value {
    let (label, words) = card::allowed_label(hooks);
    let mut row = grant_row(ALLOW_ID, module, &label, yes);
    let mut words = RowWords::new(words);
    if let Some((note, note_words)) = card::removal_note(hooks) {
        row["removal_note"] = json!(note);
        words.add("removal_note", note_words);
    }
    if let Some(problem) = problem {
        row["problem"] = json!({"reason": problem.reason.as_str(), "text": problem.text});
        words.add("problem", problem.words);
    }
    words.put_on(&mut row);
    row
}

fn denied_row(module: &str, no: &HookAnswer, allowed_before: bool) -> Value {
    let (label, words) = match allowed_before {
        false => card::denied_label(module),
        true => card::denied_more_label(module),
    };
    let mut row = grant_row(DENY_ID, module, &label, no);
    row["effect"] = json!("deny");
    RowWords::new(words).put_on(&mut row);
    row
}

/// The answers as rows of the Permissions page. What is wrong with a module
/// comes from the last comparison and the last plans: nothing is asked here.
fn list(store: &AlfonsoCoreStore, state: &State, params: &Value) -> Result<Value, ErrorBody> {
    // The answers count for every Fonso, so a list for one has none of them.
    if params.get("agent_id").is_some_and(|agent| !agent.is_null()) {
        return Ok(json!({"grants": []}));
    }
    let mut grants = Vec::new();
    let mut incomplete = false;
    for row in store.module_hook_permissions().map_err(unavailable)? {
        let module = &row.module_id;
        if let Some(yes) = &row.allowed {
            let hooks = serde_json::from_str(&yes.hooks).ok();
            match hooks.and_then(|hooks| HookList::read(&hooks).ok()) {
                Some(hooks) => {
                    let known = state.known.lock().expect("module permissions poisoned");
                    let problem = problems::known(&known.policy, module);
                    grants.push(allowed_row(module, yes, &hooks, problem));
                }
                // Plans don't use it either, so nothing is hidden that applies.
                None => incomplete = true,
            }
        }
        if let Some(no) = &row.declined {
            grants.push(denied_row(module, no, row.allowed.is_some()));
        }
    }
    let mut reply = json!({"grants": grants});
    if incomplete {
        reply["incomplete"] = json!(true);
    }
    Ok(reply)
}

fn revoke(store: &AlfonsoCoreStore, state: &State, params: &Value) -> Result<Value, ErrorBody> {
    let id = params["id"]
        .as_str()
        .ok_or_else(|| ErrorBody::new("invalid_params", "id must name a permission"))?;
    let removed = if let Some(module) = id.strip_prefix(ALLOW_ID) {
        // The person decided about the module as it is now, so neither the old
        // list nor the present one brings a card.
        let manifest = {
            let known = state.known.lock().expect("module permissions poisoned");
            let mut foreign = known.policy.foreign();
            foreign
                .find(|(id, _)| *id == module)
                .and_then(|(_, foreign)| foreign.wanted())
                .map(|hooks| hooks.to_value().to_string())
        };
        store.remove_module_hook_yes(module, manifest.as_deref(), crate::clock::now_ms())
    } else if let Some(module) = id.strip_prefix(DENY_ID) {
        store.remove_module_hook_no(module)
    } else {
        Ok(false)
    }
    .map_err(unavailable)?;
    Ok(json!({"outcome": if removed { "revoked" } else { "not_found" }}))
}

fn findings(state: &State, now: i64) -> Vec<Value> {
    let known = state.known.lock().expect("module permissions poisoned");
    let mut findings = Vec::new();
    let mut push = |check: &str, module: &str, summary: String, hint: &str| {
        findings.push(json!({
            "check": check,
            "key": format!("{check}/{module}"),
            "severity": "info",
            "count": 1,
            "first_seen_ms": now,
            "last_seen_ms": now,
            "summary": summary,
            "hint": hint,
            "samples": [{"module": module}],
        }));
    };
    let mut unasked = false;
    for (module, foreign) in known.policy.foreign() {
        if let Some(card) = &foreign.saved.card {
            push(
                "module_hooks_card_open",
                module,
                format!("The module {module} wants to work in chats and waits for an answer in Approvals. Until then it does only what was allowed before."),
                &format!("The card is {}.", card.card_id),
            );
        } else {
            unasked |= foreign.presence == Presence::Running
                && foreign.wanted().is_some_and(|wanted| {
                    !foreign
                        .allowed()
                        .is_some_and(|allowed| wanted.is_inside(allowed))
                        && !foreign.is_declined(wanted)
                });
        }
        match &foreign.wants {
            Wants::Nothing if foreign.presence == Presence::Running => push(
                "module_hooks_missing",
                module,
                format!("The module {module} changes chats but doesn't say how in its manifest. It needs a version that does."),
                "Update the module.",
            ),
            Wants::Unreadable(reason) => push(
                "module_hooks_unreadable",
                module,
                format!("The list of what the module {module} does with chats can't be read: {reason}. No new chat gets it until it has a version whose list can be read, and chats that wait for it don't start."),
                "Update the module.",
            ),
            _ => {}
        }
        if module_hooks::declares_more_than_its_manifest(module) {
            push(
                "module_hooks_exceeded",
                module,
                format!("The module {module} wants to do more in chats than its manifest says. The rest is left out."),
                "Update the module, or tell its author.",
            );
        }
    }
    if let Some(reason) = known.approvals.as_ref().filter(|_| unasked) {
        push(
            "module_hooks_not_asked",
            "cingulate",
            format!("You can't be asked yet about a module that wants to work in chats: {reason}. Until it can, the module is in no chat."),
            "Update or start Approvals.",
        );
    }
    findings
}

#[cfg(test)]
#[path = "module_permissions_tests.rs"]
mod tests;
