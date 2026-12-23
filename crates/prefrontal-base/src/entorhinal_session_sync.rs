//! Keeps Entorhinal's record of Broca worker sessions in step with core's task
//! states. A worker's binding ends only when core can never revive its
//! session (see [`SESSION_ENDED_PREDICATE`]); a completed worker that is not
//! yet settled stays open, because a follow-up revives it on the same session.
//!
//! The task rows are a durable queue: each pass selects tasks whose end (or
//! one-time runner re-registration) has no settled outcome, so a transient
//! failure is retried on a later pass instead of being dropped. Nothing is
//! sent until Entorhinal advertises `agent.end_session` (see
//! [`crate::entorhinal_sessions::LifecycleGate`]).
//!
//! The one-time runner backfill re-registers each revivable Broca task with
//! `runner`, so bindings written before Entorhinal accepted the field gain it;
//! a task it cannot attribute exactly is settled as skipped instead. Any
//! `agent.register_session` reopens an ended binding, so the backfill
//! registers only tasks that are still revivable, whose bindings are open.
//! Tasks that can never be revived are not registered: their end request
//! carries `runner`, which Entorhinal records on an open binding in the same
//! write that ends it.
//!
//! [`SESSION_ENDED_PREDICATE`]: prefrontal_core_store::entorhinal_session_sync::SESSION_ENDED_PREDICATE
//!
//! Short-lived Broca sessions (sidekick lead, reviewer and reader sessions,
//! gather sessions and consult seats) have no task row. Each successful
//! registration of one is recorded in `entorhinal_ephemeral_session`. Sidekick
//! and gather runs stamp their row finished when they end; a consult seat is
//! over once no attempt on it is in flight or can be continued by the next
//! panel round, or once its consult is terminal. The sync ends each through the same
//! retry rules once its run is over (see [`EPHEMERAL_ENDED_PREDICATE`]). A
//! one-time backfill adds rows for earlier gathers and consult seats from
//! their owner rows; those rows do not prove the session was registered, so
//! some of those ends answer `found: false`. One-shot sessions and Pi workers
//! are never registered, so they are never ended here.
//!
//! A scan of Entorhinal's paginated session list fills gaps in these
//! queues, including sidekick registrations from before core recorded them.
//! When Entorhinal offers a list of open sessions, discovery rotates through
//! the local roster a few agents at a time. Older versions only offer the
//! full session list, which is scanned at most hourly.
//! Discoveries do not overwrite current-process registrations or settled end
//! answers. All ends share a per-pass budget and require a terminal Broca head
//! read under the binding's exact root; an unreadable or busy head retries.
//! Ephemeral ends stop retrying after one week from finish (or registration
//! if the finish was not recorded), even if the binding remains open.
//!
//! [`EPHEMERAL_ENDED_PREDICATE`]: prefrontal_core_store::entorhinal_session_sync::EPHEMERAL_ENDED_PREDICATE
//!
//! A bounded head backfill registers live local OpenCode and Pi residences.
//! Receipts suppress unchanged successful writes; a changed session, root, or
//! hosting runner becomes eligible again, including older runner adoptions.
//! The open-list rotation also ends stale runnerless history for agents with
//! a runner-backed head. A sole runnerless head is checked with its runner
//! before it is ended or registered with that runner.

use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core_store::entorhinal_session_sync::{
    EntorhinalSyncOp, EntorhinalSyncOutcome, EphemeralSessionKind, EPHEMERAL_BACKFILL_PASS,
    RUNNER_BACKFILL_PASS,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use subc_protocol::ErrorBody;

use crate::entorhinal_sessions::{
    end_session, end_session_if_runnerless, initiating_agent, network_for_plan, register,
    register_head_runner, BrocaSessionEndState, EndOutcome, EndSession, Network, Registration,
    SessionService,
};

/// End attempts shared by task, orphan and ephemeral queues in one minute's pass.
pub const PASS_LIMIT: usize = 100;

const DISCOVERY_AGENTS_PER_PASS: usize = 3;
const RUNNERLESS_HEAD_MIN_AGE_MS: i64 = 24 * 60 * 60_000;
/// A head read can wake a held session. Wait before probing again when the
/// runner reports a held record or cannot confirm absence.
const RUNNERLESS_HEAD_PROBE_COOLDOWN_MS: i64 = 24 * 60 * 60_000;

/// How long task ends poll a nonterminal head and ephemeral ends retry errors.
const UNFINISHED_MAX_AGE_MS: i64 = 7 * 24 * 60 * 60_000;

/// How many sessions one pass re-registers under the runner-based reference.
/// The queue is finite, so the pass drains it a batch at a time.
pub const REKEY_PASS_LIMIT: usize = 50;

pub const HEAD_REGISTRATION_PASS_LIMIT: usize = 50;

/// The first Entorhinal release that re-keys a live binding in place when the
/// same session registers again under a new reference. An older one keeps the
/// binding under its first reference and refuses the new one, so the
/// re-registration pass sends it nothing.
pub const RUNNER_REFERENCE_ENTORHINAL: semver::Version = semver::Version::new(0, 1, 43);

/// The harness every Broca worker session is bound under.
const BROCA_HARNESS: &str = "broca";

/// Registration refusals that will not change on a retry.
const SETTLED_REGISTRATION_REFUSALS: &[&str] = &[
    "ref_bound_elsewhere",
    "session_bound_elsewhere",
    "invalid_request",
    "project_root_too_broad",
];

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PassReport {
    pub end_attempts: usize,
    /// Head ends have their own bounded budget, separate from worker ends.
    pub head_end_attempts: usize,
    /// Live sessions registered again under the runner-based reference.
    pub rekeyed: usize,
    /// Sessions whose re-registration is settled without one (a refusal that
    /// cannot change, a task no longer revivable, or no initiating agent).
    pub rekey_skipped: usize,
    pub ended: usize,
    pub not_found: usize,
    pub runner_mismatch: usize,
    pub session_not_finished_expired: usize,
    pub no_run: usize,
    pub registered: usize,
    /// Heads awaiting a matching started or adopted runner binding.
    pub head_no_runner: usize,
    pub skipped: usize,
    pub retried: usize,
    pub runner_backfill_completed: bool,
    /// Rows the one-time backfill added from gather observations and consult
    /// attempts.
    pub ephemeral_backfilled: usize,
}

/// The session string Entorhinal holds for a Broca task: the bind identity's
/// session (`alfonso:<task session>`), which is what registration sent.
pub fn entorhinal_session(task: &ManagerTaskRecord) -> Option<String> {
    let session = task.session_id.as_deref().filter(|s| !s.is_empty())?;
    Some(bind_session(session))
}

fn describe(error: &ErrorBody) -> String {
    format!("{}: {}", error.code, error.message)
}

#[derive(serde::Deserialize)]
struct SessionPage {
    sessions: Vec<ListedSession>,
    next_cursor: Option<String>,
}

#[derive(Clone, serde::Deserialize)]
struct ListedSession {
    harness: String,
    session: String,
    ended_at_ms: Option<i64>,
    registered_at_ms: i64,
    registered_by: Option<String>,
    project_root: Option<String>,
    #[serde(default, rename = "heldOn", deserialize_with = "held_on_present")]
    held_on: bool,
    machine: Option<Value>,
    ref_kind: Option<String>,
    #[serde(rename = "ref")]
    session_ref: Option<String>,
    #[serde(default, deserialize_with = "runner_presence")]
    runner: RunnerPresence,
    role: Option<String>,
}

fn held_on_present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    // Presence is a fence even for an unrecognized or explicitly null value.
    let _ = <Value as serde::Deserialize>::deserialize(deserializer)?;
    Ok(true)
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum RunnerPresence {
    #[default]
    Unknown,
    Runnerless,
    Recorded,
}

fn runner_presence<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<RunnerPresence, D::Error> {
    Ok(
        match <Value as serde::Deserialize>::deserialize(deserializer)? {
            Value::Null => RunnerPresence::Runnerless,
            Value::String(runner) if !runner.is_empty() => RunnerPresence::Recorded,
            _ => RunnerPresence::Unknown,
        },
    )
}

impl ListedSession {
    fn is_head(&self) -> bool {
        self.role.as_deref().is_none_or(|role| role == "head")
    }

    fn is_stale_runnerless(&self, machine: &str, now: i64) -> bool {
        self.ref_kind.as_ref().is_some_and(|kind| !kind.is_empty())
            && self.session_ref.as_ref().is_some_and(|r| !r.is_empty())
            && !self.harness.is_empty()
            && !self.session.is_empty()
            && self.runner == RunnerPresence::Runnerless
            && self.ended_at_ms.is_none()
            && now.saturating_sub(self.registered_at_ms) > RUNNERLESS_HEAD_MIN_AGE_MS
            && !self.held_on
            && self
                .machine
                .as_ref()
                .is_none_or(|host| host.as_str() == Some(machine))
    }

    fn hosting_runner(&self) -> Option<&'static str> {
        use crate::llm_runner_consumer::{MODULE_ID, THALAMUS_MODULE_ID};
        match (self.ref_kind.as_deref()?, self.harness.as_str()) {
            ("opencode2-session", "opencode2") | ("pi-session", "pi") => Some(THALAMUS_MODULE_ID),
            ("broca-session", "broca") => Some(MODULE_ID),
            _ => None,
        }
    }
}

#[derive(Default)]
struct SessionDiscovery {
    roots: BindRoots,
    runnerless_heads: Vec<RunnerlessHead>,
}

struct RunnerlessHead {
    agent: String,
    binding: ListedSession,
    action: RunnerlessAction,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RunnerlessAction {
    EndHistory,
    CheckOnlyHead,
}

#[derive(Default)]
struct OpenHeads {
    count: usize,
    has_runner: bool,
}

impl OpenHeads {
    fn observe(&mut self, binding: &ListedSession) {
        if binding.ended_at_ms.is_none() && binding.is_head() {
            self.count += 1;
            self.has_runner |= binding.runner == RunnerPresence::Recorded;
        }
    }

    fn action_for(&self, binding: &ListedSession) -> Option<RunnerlessAction> {
        if self.has_runner && (binding.is_head() || binding.role.as_deref() == Some("delegated")) {
            Some(RunnerlessAction::EndHistory)
        } else if self.count == 1 && binding.is_head() {
            Some(RunnerlessAction::CheckOnlyHead)
        } else {
            None
        }
    }
}

#[derive(Default)]
struct BindRoots {
    local: HashMap<String, String>,
    held: HashSet<String>,
    runnerless: HashMap<String, HashSet<String>>,
}

impl BindRoots {
    fn runnerless_candidate(&self, harness: &str, session: &str) -> bool {
        self.runnerless
            .get(harness)
            .is_some_and(|sessions| sessions.contains(session))
    }

    fn get(&self, session: &str) -> Option<BindRoot<'_>> {
        if self.held.contains(session) {
            Some(BindRoot::Held)
        } else {
            self.local.get(session).map(|path| BindRoot::Listed(path))
        }
    }
}

#[derive(Clone, Copy)]
enum BindRoot<'a> {
    Listed(&'a str),
    Recorded(&'a str),
    Held,
}

fn ephemeral_kind(name: &str) -> Option<EphemeralSessionKind> {
    if name.starts_with("sidekick-") {
        Some(EphemeralSessionKind::Sidekick)
    } else if name.starts_with("gather-") {
        Some(EphemeralSessionKind::Gather)
    } else if name.starts_with("consult-") {
        Some(EphemeralSessionKind::Consult)
    } else {
        None
    }
}

fn log_unknown_shape(session: &str) {
    static SEEN: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    let shape = session
        .strip_prefix("alfonso:")
        .unwrap_or(session)
        .split(['-', '_', ':'])
        .next()
        .unwrap_or("unknown");
    if SEEN
        .get_or_init(Default::default)
        .lock()
        .expect("session shapes poisoned")
        .insert(shape.to_owned())
    {
        tracing::info!(
            shape,
            "Unrecognized Entorhinal session shape; binding left open"
        );
    }
}

enum RootLookupError {
    NoBinding(ErrorBody),
    Retry(ErrorBody),
}

impl From<ErrorBody> for RootLookupError {
    fn from(error: ErrorBody) -> Self {
        if error.code == "not_found" {
            Self::NoBinding(error)
        } else {
            Self::Retry(error)
        }
    }
}

async fn resolve_root(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    request: &EndSession,
) -> Result<String, RootLookupError> {
    async fn read(
        service: &dyn SessionService,
        method: &str,
        params: Value,
    ) -> Result<Value, ErrorBody> {
        let bytes = service.call(method, params).await?;
        let reply: Value = serde_json::from_slice(&bytes)
            .map_err(|e| ErrorBody::new("invalid_reply", e.to_string()))?;
        reply
            .get("result")
            .filter(|r| r.is_object())
            .cloned()
            .ok_or_else(|| ErrorBody::new("invalid_reply", "Entorhinal binding unreadable"))
    }
    let reference = read(
        service,
        "agent.for_session",
        json!({
            "harness":request.harness, "session_id":request.session,
        }),
    )
    .await
    .map_err(|error| {
        // A session ID Entorhinal rejects at lookup cannot have been registered.
        if error.code == "invalid_request" && error.message.starts_with("session_id ") {
            RootLookupError::NoBinding(error)
        } else {
            error.into()
        }
    })?;
    let kind = reference["ref_kind"].as_str().filter(|s| !s.is_empty());
    let id = reference["ref"].as_str().filter(|s| !s.is_empty());
    let (Some(kind), Some(id)) = (kind, id) else {
        return Err(ErrorBody::new("invalid_reply", "Entorhinal session reference missing").into());
    };
    let binding = read(
        service,
        "agent.session_for_ref",
        json!({"ref_kind":kind,"ref":id}),
    )
    .await?;
    if binding.get("heldOn").is_some()
        || binding.get("machine").is_some_and(|host| {
            !store.get_local_machine_binding().is_ok_and(|local| {
                local.is_some_and(|local| host.as_str() == Some(local.machine_id.as_str()))
            })
        })
    {
        return Err(ErrorBody::new(
            "session_on_other_machine",
            "Entorhinal binding data is held on another machine",
        )
        .into());
    }
    if binding["harness"] != request.harness || binding["session_id"] != request.session {
        return Err(ErrorBody::new("invalid_reply", "Entorhinal session reference changed").into());
    }
    binding["project_root"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| ErrorBody::new("invalid_reply", "Entorhinal exact bind root missing").into())
}

/// Discover from Entorhinal, not from task history: old sidekick runs never
/// had a core row. The durable queues drain independently at the pass budget,
/// so paging through ended history on older Entorhinal versions is needed at
/// most once an hour. Open lists use a rotation because the subscribed
/// registry and identity feeds do not report per-agent session changes.
async fn reconcile(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    now: i64,
) -> SessionDiscovery {
    let mut discovery = SessionDiscovery::default();
    // Read support once for the entire walk: cursors cannot cross filters.
    let open_only = service.open_sessions_advertised().await;
    if !open_only {
        match store.entorhinal_reconcile_due(now) {
            Ok(true) => {}
            Ok(false) => return discovery,
            Err(error) => {
                crate::log_throttle::throttled!(warn, "entorhinal.reconcile_state", error.to_string(); %error, "Entorhinal reconcile state unreadable");
                return discovery;
            }
        }
    }
    if let Err(error) = reconcile_agents(store, service, open_only, now, &mut discovery).await {
        crate::log_throttle::throttled!(warn, "entorhinal.reconcile", error.to_string(); %error, "Entorhinal session reconciliation incomplete; retrying on a later pass");
        return discovery;
    }
    if !open_only {
        if let Err(error) = store.mark_entorhinal_reconciled(now) {
            crate::log_throttle::throttled!(warn, "entorhinal.reconcile_mark", error.to_string(); %error, "Entorhinal reconcile completion not recorded");
        }
    }
    discovery
}

async fn reconcile_agents(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    open_only: bool,
    now: i64,
    discovery: &mut SessionDiscovery,
) -> Result<(), String> {
    let machine = match store
        .get_local_machine_binding()
        .map_err(|e| e.to_string())?
    {
        Some(machine) => machine,
        None => store
            .ensure_local_machine_binding()
            .map_err(|e| e.to_string())?,
    };
    let agents = store
        .session_discovery_agents(
            &machine.machine_id,
            open_only.then_some(DISCOVERY_AGENTS_PER_PASS),
        )
        .map_err(|e| e.to_string())?;
    let mut error = None;
    for agent in agents {
        if let Err(failure) = reconcile_agent(
            store,
            service,
            &agent,
            &machine.machine_id,
            open_only,
            now,
            discovery,
        )
        .await
        {
            error = Some(failure);
        }
    }
    error.map_or(Ok(()), Err)
}

async fn reconcile_agent(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    agent: &str,
    machine: &str,
    open_only: bool,
    now: i64,
    discovery: &mut SessionDiscovery,
) -> Result<(), String> {
    let mut cursor: Option<String> = None;
    let mut seen = HashSet::new();
    let mut open_heads = OpenHeads::default();
    let mut stale = Vec::new();
    loop {
        let page = read_session_page(service, agent, open_only, cursor.as_deref()).await?;
        let mut workers = Vec::new();
        let mut ephemeral = Vec::new();
        for binding in &page.sessions {
            if open_only {
                open_heads.observe(binding);
                if binding.is_stale_runnerless(machine, now) {
                    stale.push(binding.clone());
                }
            }
            if binding.harness != BROCA_HARNESS
                || binding
                    .registered_by
                    .as_deref()
                    .is_some_and(|by| by != "orchestrator")
            {
                continue;
            }
            if binding.held_on
                || binding
                    .machine
                    .as_ref()
                    .is_some_and(|host| host.as_str() != Some(machine))
            {
                discovery.roots.held.insert(binding.session.clone());
                continue;
            }
            if binding.ended_at_ms.is_some() {
                continue;
            }
            let Some(name) = binding.session.strip_prefix("alfonso:") else {
                continue;
            };
            if name.starts_with("bg_") {
                workers.push(name);
            } else if let Some(kind) = ephemeral_kind(name) {
                ephemeral.push((binding.session.as_str(), kind, binding.registered_at_ms));
            } else {
                log_unknown_shape(&binding.session);
                continue;
            }
            if let Some(root) = binding.project_root.as_ref().filter(|r| !r.is_empty()) {
                discovery
                    .roots
                    .local
                    .insert(binding.session.clone(), root.clone());
            }
        }
        store
            .queue_discovered_entorhinal_sessions(&workers, &ephemeral, now)
            .map_err(|e| e.to_string())?;
        match page.next_cursor {
            Some(next) if seen.insert(next.clone()) => cursor = Some(next),
            Some(_) => return Err("Entorhinal repeated a session page cursor".into()),
            None => break,
        }
    }
    // The runner-backed head may be on a different page from its history.
    for binding in stale {
        let Some(action) = open_heads.action_for(&binding) else {
            continue;
        };
        // A legacy Broca binding may also appear in a worker end queue. Let
        // runnerless maintenance be its only cleanup path in this pass.
        discovery
            .roots
            .runnerless
            .entry(binding.harness.clone())
            .or_default()
            .insert(binding.session.clone());
        discovery.runnerless_heads.push(RunnerlessHead {
            agent: agent.to_owned(),
            action,
            binding,
        });
    }
    Ok(())
}

async fn read_session_page(
    service: &dyn SessionService,
    agent: &str,
    open_only: bool,
    cursor: Option<&str>,
) -> Result<SessionPage, String> {
    let mut params = json!({"agent_id":agent,"limit":500});
    if open_only {
        params["open"] = json!(true);
    }
    if let Some(cursor) = cursor {
        params["cursor"] = json!(cursor);
    }
    let bytes = service
        .call("agent.sessions", params)
        .await
        .map_err(|e| describe(&e))?;
    #[derive(serde::Deserialize)]
    struct Reply {
        result: SessionPage,
    }
    serde_json::from_slice::<Reply>(&bytes)
        .map_err(|e| e.to_string())
        .map(|reply| reply.result)
}

impl RunnerlessHead {
    fn no_local_owner(&self, store: &AlfonsoCoreStore) -> bool {
        matches!(
            store.entorhinal_head_has_local_owner(
                &self.agent,
                &self.binding.harness,
                &self.binding.session
            ),
            Ok(false)
        )
    }

    async fn still_eligible(&self, service: &dyn SessionService, machine: &str, now: i64) -> bool {
        let mut cursor = None::<String>;
        let mut seen = HashSet::new();
        let mut open_heads = OpenHeads::default();
        let mut eligible = false;
        loop {
            let Ok(page) = read_session_page(service, &self.agent, true, cursor.as_deref()).await
            else {
                return false;
            };
            for binding in page.sessions {
                open_heads.observe(&binding);
                if binding.ref_kind == self.binding.ref_kind
                    && binding.session_ref == self.binding.session_ref
                {
                    eligible = binding.harness == self.binding.harness
                        && binding.session == self.binding.session
                        && binding.registered_at_ms == self.binding.registered_at_ms
                        && binding.role == self.binding.role
                        && binding.is_stale_runnerless(machine, now);
                }
            }
            match page.next_cursor {
                Some(next) if seen.insert(next.clone()) => cursor = Some(next),
                Some(_) => return false,
                None => break,
            }
        }
        eligible && open_heads.action_for(&self.binding) == Some(self.action)
    }
}

// Store handles have independent cooldowns. A process restart probes again.
type ProbeBackoff = std::sync::Mutex<HashMap<(u64, String, String), i64>>;

fn runnerless_head_probe_backoff() -> &'static ProbeBackoff {
    static BACKOFF: std::sync::OnceLock<ProbeBackoff> = std::sync::OnceLock::new();
    BACKOFF.get_or_init(Default::default)
}

fn runnerless_head_probe_backed_off(
    store: &AlfonsoCoreStore,
    harness: &str,
    session: &str,
    now: i64,
) -> bool {
    let key = (store.instance_id(), harness.to_owned(), session.to_owned());
    let mut backoff = runnerless_head_probe_backoff()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    match backoff.get(&key) {
        Some(expiry) if *expiry > now => true,
        Some(_) => {
            backoff.remove(&key);
            false
        }
        None => false,
    }
}

fn remember_runnerless_head_probe_backoff(
    store: &AlfonsoCoreStore,
    harness: &str,
    session: &str,
    now: i64,
) {
    let key = (store.instance_id(), harness.to_owned(), session.to_owned());
    runnerless_head_probe_backoff()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .insert(key, now.saturating_add(RUNNERLESS_HEAD_PROBE_COOLDOWN_MS));
}

async fn maintain_runnerless_heads(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    candidates: Vec<RunnerlessHead>,
    now: i64,
    limit: usize,
    report: &mut PassReport,
) {
    if candidates.is_empty() || limit == 0 {
        return;
    }
    let Ok(Some(machine)) = store.get_local_machine_binding() else {
        return;
    };
    for head in candidates.into_iter().take(limit) {
        let binding = &head.binding;
        let (Some(ref_kind), Some(session_ref)) = (&binding.ref_kind, &binding.session_ref) else {
            continue;
        };
        let harness = &binding.harness;
        let session = &binding.session;
        let repair_runner = match head.action {
            RunnerlessAction::EndHistory => None,
            RunnerlessAction::CheckOnlyHead => {
                let Some(runner) = binding.hosting_runner() else {
                    crate::log_throttle::throttled!(warn, "entorhinal.runnerless_head.unsupported", format!("{}:{session}", head.agent);
                        agent_id = %head.agent, %session_ref, %ref_kind, "No runner serves the sole runnerless head binding");
                    continue;
                };
                if !head.no_local_owner(store)
                    || runnerless_head_probe_backed_off(store, harness, session, now)
                {
                    continue;
                }
                match service.runner_head_held(runner, harness, session).await {
                    Ok(false) => None,
                    Ok(true) => Some(runner),
                    Err(error) => {
                        remember_runnerless_head_probe_backoff(store, harness, session, now);
                        tracing::warn!(agent_id = %head.agent, %session_ref, %ref_kind, %runner,
                            error = %describe(&error), "Runner could not confirm whether it holds the sole head binding");
                        continue;
                    }
                }
            }
        };
        if !head.still_eligible(service, &machine.machine_id, now).await
            || (head.action == RunnerlessAction::CheckOnlyHead && !head.no_local_owner(store))
        {
            if repair_runner.is_some() {
                remember_runnerless_head_probe_backoff(store, harness, session, now);
            }
            continue;
        }
        if let Some(runner) = repair_runner {
            // Registration has no conditional update. A writer can still race
            // the fresh open-list check, so do not replay this write on failure.
            match register_head_runner(
                service,
                &head.agent,
                ref_kind,
                session_ref,
                harness,
                session,
                runner,
            )
            .await
            {
                Ok(()) => report.registered += 1,
                Err(error) => {
                    remember_runnerless_head_probe_backoff(store, harness, session, now);
                    report.retried += 1;
                    tracing::warn!(agent_id = %head.agent, %session_ref, %ref_kind, %runner,
                        error = %describe(&error), "Could not record the runner on the sole head binding");
                }
            }
            continue;
        }
        report.head_end_attempts += 1;
        match end_session_if_runnerless(service, harness, session).await {
            Ok(Some(EndOutcome::Ended { .. })) => {
                report.ended += 1;
                tracing::info!(agent_id = %head.agent, %session_ref, %ref_kind,
                    "Ended stale runnerless binding in Entorhinal");
            }
            Ok(Some(EndOutcome::NotFound)) => report.not_found += 1,
            Ok(Some(EndOutcome::RunnerMismatch { .. })) => report.runner_mismatch += 1,
            Ok(None) => report.skipped += 1,
            Err(_) => report.retried += 1,
        }
    }
}

/// Every store write that ends a runner session queues its `end` row, and the
/// end candidates are read from those rows alone. Once an hour, queue any ended
/// session that has no row, so a write that ended one without queueing it
/// delays that session's end by at most an hour instead of losing it.
fn sweep_unqueued_ends(store: &AlfonsoCoreStore, now: i64) {
    match store.entorhinal_end_sweep_due(now) {
        Ok(false) => {}
        Ok(true) => match store.sweep_unqueued_entorhinal_ends(now) {
            Ok(0) => {}
            Ok(queued) => tracing::info!(
                queued,
                "Entorhinal end sweep queued ended runner sessions that no write had queued"
            ),
            Err(error) => {
                crate::log_throttle::throttled!(warn, "entorhinal.end_sweep", error.to_string(); %error, "Entorhinal end sweep failed; retrying on a later pass")
            }
        },
        Err(error) => {
            crate::log_throttle::throttled!(warn, "entorhinal.end_sweep_state", error.to_string(); %error, "Entorhinal end sweep state unreadable")
        }
    }
}

/// Run one pass. `lifecycle_advertised` is Entorhinal's catalog answer; when it
/// is false nothing is sent and nothing is recorded.
pub async fn run_pass(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    lifecycle_advertised: bool,
    now: i64,
    limit: usize,
) -> PassReport {
    let mut report = PassReport::default();
    if !lifecycle_advertised {
        return report;
    }
    let limit = limit.min(PASS_LIMIT);
    sync_heads(
        store,
        service,
        now,
        limit.min(HEAD_REGISTRATION_PASS_LIMIT),
        None,
        &mut report,
    )
    .await;
    let SessionDiscovery {
        roots,
        runnerless_heads,
    } = reconcile(store, service, now).await;
    maintain_runnerless_heads(
        store,
        service,
        runnerless_heads,
        now,
        limit
            .min(HEAD_REGISTRATION_PASS_LIMIT)
            .saturating_sub(report.head_end_attempts),
        &mut report,
    )
    .await;
    runner_backfill(store, service, now, limit, &mut report).await;
    sync_revival_sessions(store, service, now, limit, &mut report).await;
    rekey_live_sessions(store, service, now, REKEY_PASS_LIMIT, &mut report).await;
    sweep_unqueued_ends(store, now);
    let tasks = match store.entorhinal_end_candidates(now, limit) {
        Ok(tasks) => tasks,
        Err(error) => {
            crate::log_throttle::throttled!(warn, "entorhinal.end_candidates", error.to_string(); %error, "Entorhinal session end candidates unreadable");
            end_ephemeral_sessions(store, service, &roots, now, limit, &mut report).await;
            return report;
        }
    };
    for task in tasks {
        end_one(store, service, &task, &roots, now, &mut report).await;
    }
    match store.entorhinal_orphan_end_candidates(now, limit.saturating_sub(report.end_attempts)) {
        Ok(ids) => {
            let placement = WorkerPlacement::default();
            for id in ids {
                let session = bind_session(&id);
                if roots.runnerless_candidate(&placement.harness, &session) {
                    continue;
                }
                end_task_session(
                    store,
                    service,
                    &id,
                    &session,
                    &placement,
                    roots.get(&session),
                    None,
                    now,
                    &mut report,
                )
                .await;
            }
        }
        Err(error) => {
            crate::log_throttle::throttled!(warn, "entorhinal.orphan_end_candidates", error.to_string(); %error, "Entorhinal orphan end candidates unreadable")
        }
    }
    end_ephemeral_sessions(
        store,
        service,
        &roots,
        now,
        limit.saturating_sub(report.end_attempts),
        &mut report,
    )
    .await;
    report
}

/// Synchronize head bindings after a residence change or retirement using the
/// periodic pass's receipts and retries. Transport failures cannot undo either.
pub async fn sync_head_bindings(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    lifecycle_advertised: bool,
    now: i64,
    agent_id: Option<&str>,
) -> PassReport {
    let mut report = PassReport::default();
    if lifecycle_advertised {
        sync_heads(
            store,
            service,
            now,
            HEAD_REGISTRATION_PASS_LIMIT,
            agent_id,
            &mut report,
        )
        .await;
    }
    report
}

async fn sync_heads(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    now: i64,
    limit: usize,
    agent_id: Option<&str>,
    report: &mut PassReport,
) {
    let sync = async {
        let machine = store
            .ensure_local_machine_binding()
            .map_err(|error| error.to_string())?;
        let heads = store
            .entorhinal_head_candidates(&machine.machine_id, now, agent_id, limit)
            .map_err(|error| error.to_string())?;
        for head in heads {
            let current = store
                .entorhinal_head_candidates(&machine.machine_id, now, Some(&head.agent_id), 1)
                .map_err(|error| error.to_string())?;
            if current.first() != Some(&head) {
                continue;
            }
            let Some(runner) = head.runner.as_deref() else {
                report.head_no_runner += 1;
                continue;
            };
            let mut request = Registration::head(
                &head.agent_id,
                &head.harness,
                &head.project_root,
                &head.native_session,
            );
            request.runner = Some(runner.to_owned());
            let result = crate::entorhinal_sessions::register_head(service, &request).await;
            let failure = match result {
                Ok(()) => {
                    report.registered += 1;
                    None
                }
                Err(error) if error.code == "agent_archived" => {
                    report.skipped += 1;
                    Some(describe(&error))
                }
                Err(error) => {
                    if error.code == "agent_held_elsewhere" {
                        report.skipped += 1;
                    } else {
                        report.retried += 1;
                    }
                    tracing::warn!(agent_id = %head.agent_id, error = %error.message,
                        "Head Entorhinal registration skipped; session sync will recheck");
                    Some(describe(&error))
                }
            };
            if let Err(error) =
                store.record_entorhinal_head_registration(&head, now, failure.as_deref())
            {
                tracing::warn!(agent_id = %head.agent_id, %error, "Head Entorhinal registration receipt not recorded");
            }
        }
        Ok::<(), String>(())
    };
    if let Err(error) = sync.await {
        tracing::warn!(%error, "Head Entorhinal sync state unreadable; it will retry");
    }
    sync_head_ends(store, service, now, limit, agent_id, report).await;
}

async fn sync_head_ends(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    now: i64,
    limit: usize,
    agent_id: Option<&str>,
    report: &mut PassReport,
) {
    let sync = async {
        store.queue_entorhinal_head_ends(now, agent_id, limit)?;
        let heads = store.entorhinal_head_end_candidates(now, agent_id, limit)?;
        for head in heads {
            // A move back to the old session may have made a queued end unsafe.
            let current = store.entorhinal_head_end_candidates(now, Some(&head.agent_id), limit)?;
            if !current.contains(&head) {
                continue;
            }
            let request = EndSession {
                harness: head.harness.clone(),
                session: head.native_session.clone(),
                runner: head.runner.clone(),
            };
            report.head_end_attempts += 1;
            let (outcome, failure) = match end_session(service, &request).await {
                Ok(EndOutcome::Ended { ended_at_ms }) => {
                    report.ended += 1;
                    (Some(EntorhinalSyncOutcome::Ended { ended_at_ms }), None)
                }
                Ok(EndOutcome::NotFound) => {
                    report.not_found += 1;
                    (Some(EntorhinalSyncOutcome::NotFound), None)
                }
                Ok(EndOutcome::RunnerMismatch { .. }) => {
                    report.runner_mismatch += 1;
                    (Some(EntorhinalSyncOutcome::RunnerMismatch), None)
                }
                Err(error) if error.code == "not_found" => {
                    report.not_found += 1;
                    (
                        Some(EntorhinalSyncOutcome::NotFound),
                        Some(describe(&error)),
                    )
                }
                Err(error) => {
                    report.retried += 1;
                    (None, Some(describe(&error)))
                }
            };
            store.record_entorhinal_head_end(&head, now, outcome.as_ref(), failure.as_deref())?;
        }
        Ok::<(), prefrontal_core_store::CoreStoreError>(())
    };
    if let Err(error) = sync.await {
        tracing::warn!(%error, "Couldn't read which retired head sessions still need ending in Entorhinal; the next pass retries");
    }
}

async fn end_one(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    task: &ManagerTaskRecord,
    roots: &BindRoots,
    now: i64,
    report: &mut PassReport,
) {
    let Some(session) = entorhinal_session(task) else {
        return;
    };
    let placement = task.worker_placement();
    if roots.runnerless_candidate(&placement.harness, &session) {
        return;
    }
    let recorded = recorded_bind_root(task);
    let root = roots.get(&session).or_else(|| {
        recorded
            .as_ref()
            .and_then(|root| root.to_str())
            .map(BindRoot::Recorded)
    });
    end_task_session(
        store,
        service,
        &task.background_task_id,
        &session,
        &placement,
        root,
        task.finalized_at,
        now,
        report,
    )
    .await;
}

async fn end_task_session(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    id: &str,
    session: &str,
    placement: &WorkerPlacement,
    root: Option<BindRoot<'_>>,
    finalized_at: Option<i64>,
    now: i64,
    report: &mut PassReport,
) {
    let request = EndSession::placed(placement, session);
    let (outcome, detail) = match send_end(store, service, &request, root, report).await {
        Ok(settled) => settled,
        Err(error)
            if error.code == "session_not_finished"
                && finalized_at
                    .is_some_and(|at| now.saturating_sub(at) >= UNFINISHED_MAX_AGE_MS) =>
        {
            (
                EntorhinalSyncOutcome::SessionNotFinishedExpired,
                Some(describe(&error)),
            )
        }
        Err(error) => {
            report.retried += 1;
            if let Err(store_error) = store.record_entorhinal_sync_retry(
                id,
                EntorhinalSyncOp::End,
                &describe(&error),
                now,
            ) {
                crate::log_throttle::throttled!(warn, "entorhinal.end_retry_record", format!("{id} {store_error}"); task = %id, error = %store_error, "Entorhinal session end retry not recorded");
            }
            return;
        }
    };
    if let Err(error) = store.record_entorhinal_sync_outcome(
        id,
        EntorhinalSyncOp::End,
        &outcome,
        detail.as_deref(),
        now,
    ) {
        crate::log_throttle::throttled!(warn, "entorhinal.end_outcome_record", format!("{id} {error}"); task = %id, %error, "Entorhinal session end outcome not recorded");
    } else if outcome == EntorhinalSyncOutcome::SessionNotFinishedExpired {
        report.session_not_finished_expired += 1;
        tracing::warn!(task = %id, %session, ?finalized_at,
            "Stopped polling a nonterminal worker session seven days after task finalization; Entorhinal binding left open");
    }
}

/// Send one end and name its settled outcome, counting it in `report`. An
/// error retains its code so the caller can distinguish expiry from a retry.
async fn send_end(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    request: &EndSession,
    root: Option<BindRoot<'_>>,
    report: &mut PassReport,
) -> Result<(EntorhinalSyncOutcome, Option<String>), ErrorBody> {
    report.end_attempts += 1;
    let resolved_root = async {
        // A recorded launch root proves identity, not that data is still local.
        // Without a fresh list row, re-read the binding's holding metadata too.
        let resolved;
        let root = match root {
            Some(BindRoot::Held) => {
                return Err(ErrorBody::new(
                    "session_on_other_machine",
                    "Entorhinal binding data is held on another machine",
                )
                .into())
            }
            Some(BindRoot::Listed(path)) if !path.is_empty() => path,
            _ => {
                resolved = resolve_root(store, service, request).await?;
                if let Some(BindRoot::Recorded(path)) = root {
                    if !path.is_empty() && path != resolved {
                        return Err(ErrorBody::new(
                            "invalid_reply",
                            "Entorhinal binding root changed since launch",
                        )
                        .into());
                    }
                }
                &resolved
            }
        };
        Ok(root.to_owned())
    }
    .await;
    let root = match resolved_root {
        Ok(root) => root,
        // Entorhinal has no binding to end. A Broca not_found is different:
        // it is not evidence that the Entorhinal binding has disappeared.
        Err(RootLookupError::NoBinding(error)) => {
            report.not_found += 1;
            return Ok((EntorhinalSyncOutcome::NotFound, Some(describe(&error))));
        }
        Err(RootLookupError::Retry(error)) => return Err(error),
    };
    let state = service.worker_session_finished(&root, request).await?;
    let detail = if state == BrocaSessionEndState::NoRun {
        report.no_run += 1;
        Some("no_run".to_owned())
    } else {
        None
    };
    match end_session(service, request).await {
        Ok(EndOutcome::Ended { ended_at_ms }) => {
            report.ended += 1;
            Ok((EntorhinalSyncOutcome::Ended { ended_at_ms }, detail))
        }
        Ok(EndOutcome::NotFound) => {
            report.not_found += 1;
            Ok((EntorhinalSyncOutcome::NotFound, detail))
        }
        Ok(EndOutcome::RunnerMismatch { recorded_runner }) => {
            // Entorhinal holds this session under another runner. Ending it as
            // that runner would end a session core does not host, so stop here.
            report.runner_mismatch += 1;
            tracing::warn!(session = %request.session, recorded_runner = ?recorded_runner,
                "Entorhinal records a different runner for this Broca session; not ended");
            Ok((
                EntorhinalSyncOutcome::RunnerMismatch,
                Some(format!(
                    "recorded runner: {}",
                    recorded_runner.as_deref().unwrap_or("unnamed")
                )),
            ))
        }
        Err(error) if error.code == "not_found" => {
            report.not_found += 1;
            Ok((EntorhinalSyncOutcome::NotFound, Some(describe(&error))))
        }
        Err(error) => Err(error),
    }
}

/// The session string core's Broca bind registers for `session`.
pub fn bind_session(session: &str) -> String {
    crate::entorhinal_sessions::registered_session_id("broca", session)
}

/// A token for this core process. Sidekick and gather runs live only inside
/// the process that started them, so the sync treats their rows recorded under
/// another token as ended.
pub fn process_incarnation() -> &'static str {
    static INCARNATION: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    INCARNATION.get_or_init(|| {
        let started = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        format!("{}-{started}", std::process::id())
    })
}

/// Remember a successful registration for app session joins, and queue short-lived
/// sessions for the sync to end once their runs are over.
pub fn record_registration(store: &AlfonsoCoreStore, class: &str, session: &str, now: i64) {
    record_placed_registration(store, class, session, now, &WorkerPlacement::default());
}

pub fn record_placed_registration(
    store: &AlfonsoCoreStore,
    class: &str,
    session: &str,
    now: i64,
    placement: &WorkerPlacement,
) {
    if let Err(error) = store.record_agent_work_session(&bind_session(session), now) {
        tracing::warn!(%session, %error, "successful Entorhinal session registration not recorded");
    }
    let Some(kind) = EphemeralSessionKind::from_class(class) else {
        return;
    };
    let session = bind_session(session);
    if let Err(error) = store.record_placed_entorhinal_ephemeral_session(
        &session,
        kind,
        process_incarnation(),
        now,
        placement,
    ) {
        tracing::warn!(%session, %error, "Entorhinal ephemeral session registration not recorded");
    }
}

/// Record that the in-process run using `session` has ended.
pub fn mark_run_finished(store: &AlfonsoCoreStore, session: &str, now: i64) {
    let session = bind_session(session);
    if let Err(error) = store.mark_entorhinal_ephemeral_finished(&session, now) {
        tracing::warn!(%session, %error, "Entorhinal ephemeral session finish not recorded");
    }
}

/// Run the one-time backfill if it has not run yet, then end up to `limit`
/// short-lived sessions whose run is over.
async fn end_ephemeral_sessions(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    roots: &BindRoots,
    now: i64,
    limit: usize,
    report: &mut PassReport,
) {
    match store.entorhinal_sync_pass_completed(EPHEMERAL_BACKFILL_PASS) {
        Ok(true) => {}
        Ok(false) => match store.backfill_entorhinal_ephemeral_sessions(now) {
            Ok(added) => report.ephemeral_backfilled = added,
            Err(error) => {
                crate::log_throttle::throttled!(warn, "entorhinal.ephemeral_backfill", error.to_string(); %error, "Entorhinal ephemeral session backfill failed");
                return;
            }
        },
        Err(error) => {
            crate::log_throttle::throttled!(warn, "entorhinal.ephemeral_backfill_state", error.to_string(); %error, "Entorhinal ephemeral backfill state unreadable");
            return;
        }
    }
    let candidates = match store.entorhinal_ephemeral_end_candidates(
        process_incarnation(),
        now,
        limit,
    ) {
        Ok(candidates) => candidates,
        Err(error) => {
            crate::log_throttle::throttled!(warn, "entorhinal.ephemeral_end_candidates", error.to_string(); %error, "Entorhinal ephemeral end candidates unreadable");
            return;
        }
    };
    for candidate in candidates {
        let session = &candidate.session;
        let age_start = candidate.finished_at.unwrap_or(candidate.registered_at);
        let request = EndSession::placed(&candidate.placement, session);
        if roots.runnerless_candidate(&request.harness, &request.session) {
            continue;
        }
        let result = send_end(store, service, &request, roots.get(session), report).await;
        let (outcome, detail, expired) = match result {
            Ok((outcome, detail)) => (outcome, detail, false),
            Err(error) if now.saturating_sub(age_start) >= UNFINISHED_MAX_AGE_MS => (
                EntorhinalSyncOutcome::NotFound,
                Some(format!(
                    "end_retry_expired: seven-day limit reached; last error: {}",
                    describe(&error)
                )),
                true,
            ),
            Err(error) => {
                report.retried += 1;
                if let Err(store_error) =
                    store.record_entorhinal_ephemeral_retry(session, &describe(&error), now)
                {
                    crate::log_throttle::throttled!(warn, "entorhinal.ephemeral_end_retry_record", format!("{session} {store_error}"); %session, error = %store_error, "Entorhinal ephemeral end retry not recorded");
                }
                continue;
            }
        };
        if let Err(error) =
            store.record_entorhinal_ephemeral_outcome(session, &outcome, detail.as_deref(), now)
        {
            crate::log_throttle::throttled!(warn, "entorhinal.ephemeral_end_outcome_record", format!("{session} {error}"); %session, %error, "Entorhinal ephemeral end outcome not recorded");
        } else if expired {
            tracing::warn!(%session, age_start,
                "Stopped retrying ephemeral session end after seven days; Entorhinal binding may still be open");
        }
    }
}

/// Register each live session again under the runner-based reference, once.
///
/// The queue is durable: a session is a candidate until its re-registration
/// settles, so a core restart resumes the pass and never repeats a settled
/// session. Because `agent.register_session` reopens an ended binding, only
/// revivable sessions are candidates; ended rows keep their old reference.
/// An Entorhinal older than [`RUNNER_REFERENCE_ENTORHINAL`] cannot re-key a
/// binding in place, so nothing is sent to it.
async fn rekey_live_sessions(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    now: i64,
    limit: usize,
    report: &mut PassReport,
) {
    if !service.runner_reference_advertised().await {
        return;
    }
    let candidates = match store.entorhinal_rekey_candidates(now, limit) {
        Ok(candidates) => candidates,
        Err(error) => {
            tracing::warn!(%error, "Entorhinal session rekey candidates unreadable");
            return;
        }
    };
    for candidate in candidates {
        rekey_one(store, service, &candidate, now, report).await;
    }
}

async fn rekey_one(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    candidate: &prefrontal_core_store::entorhinal_session_sync::RekeyCandidate,
    now: i64,
    report: &mut PassReport,
) {
    let session = &candidate.session;
    let root = std::path::Path::new(&candidate.project_root);
    let placement = match store.task_placement_for_session(&candidate.task) {
        Ok(Some(placement)) => placement,
        Ok(None) => WorkerPlacement::default(),
        Err(_) => return,
    };
    let identity = crate::llm_runner_consumer::worker_bind_identity(&placement, root, session);
    let session_ref =
        crate::session_ref::hosted(&placement.module, &identity.harness, &identity.session);
    let settle = |outcome: &str, detail: Option<&str>| {
        if let Err(error) =
            store.record_entorhinal_rekey_outcome(session, &session_ref, outcome, detail, now)
        {
            tracing::warn!(%session, %error, "Entorhinal session re-registration outcome not recorded");
        }
    };
    // Read the state again just before writing: a registration reopens an
    // ended binding, so a task that stopped being revivable since the
    // candidate read keeps its old reference and is left to the end pass.
    match store.entorhinal_session_revivable(&candidate.task) {
        Ok(Some(true)) => {}
        Ok(_) => {
            report.rekey_skipped += 1;
            settle("skipped", Some("no longer revivable"));
            return;
        }
        Err(error) => {
            tracing::warn!(%session, %error, "Entorhinal session revivability unreadable; re-registration waits");
            return;
        }
    }
    let task = match store.get_task(&candidate.task) {
        Ok(Some(task)) => task,
        Ok(None) => {
            report.rekey_skipped += 1;
            settle("skipped", Some("task row gone"));
            return;
        }
        Err(error) => {
            tracing::warn!(%session, %error, "Entorhinal session re-registration task unreadable; it waits");
            return;
        }
    };
    // The agent and network are read the way the runner backfill reads them,
    // so the re-registration changes the binding's reference and nothing else.
    let Some(agent) = task
        .parent_session_id
        .as_deref()
        .and_then(|parent| initiating_agent(store, parent))
    else {
        report.rekey_skipped += 1;
        settle("skipped", Some("no initiating agent"));
        return;
    };
    let request = Registration::worker(
        &placement.module,
        &agent,
        &identity.harness,
        &root.to_string_lossy(),
        &identity.session,
    )
    .with_network(
        recorded_plan_network(&task),
        service.network_advertised().await,
    );
    match register(service, &request).await {
        Ok(()) => {
            report.rekeyed += 1;
            settle("registered", None);
        }
        Err(error) if SETTLED_REGISTRATION_REFUSALS.contains(&error.code.as_str()) => {
            report.rekey_skipped += 1;
            settle("skipped", Some(&describe(&error)));
        }
        Err(error) => {
            report.retried += 1;
            if let Err(store_error) =
                store.record_entorhinal_rekey_retry(session, &session_ref, &describe(&error), now)
            {
                tracing::warn!(%session, error = %store_error, "Entorhinal session re-registration retry not recorded");
            }
        }
    }
}

async fn runner_backfill(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    now: i64,
    limit: usize,
    report: &mut PassReport,
) {
    match store.entorhinal_sync_pass_completed(RUNNER_BACKFILL_PASS) {
        Ok(false) => {}
        Ok(true) => return,
        Err(error) => {
            crate::log_throttle::throttled!(warn, "entorhinal.runner_backfill_state", error.to_string(); %error, "Entorhinal runner backfill state unreadable");
            return;
        }
    }
    let tasks = match store.entorhinal_runner_candidates(now, limit) {
        Ok(tasks) => tasks,
        Err(error) => {
            crate::log_throttle::throttled!(warn, "entorhinal.runner_backfill_candidates", error.to_string(); %error, "Entorhinal runner backfill candidates unreadable");
            return;
        }
    };
    for task in &tasks {
        register_runner_one(store, service, task, &task.background_task_id, now, report).await;
    }
    // Complete only when no task is left unsettled, including those waiting
    // for a retry.
    if matches!(store.entorhinal_runner_candidates(i64::MAX, 1), Ok(left) if left.is_empty()) {
        match store.mark_entorhinal_sync_pass_completed(RUNNER_BACKFILL_PASS, now) {
            Ok(()) => report.runner_backfill_completed = true,
            Err(error) => {
                crate::log_throttle::throttled!(warn, "entorhinal.runner_backfill_mark", error.to_string(); %error, "Entorhinal runner backfill completion not recorded")
            }
        }
    }
}

async fn sync_revival_sessions(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    now: i64,
    limit: usize,
    report: &mut PassReport,
) {
    let tasks = match store.entorhinal_revival_registration_candidates(now, limit) {
        Ok(tasks) => tasks,
        Err(error) => {
            tracing::warn!(%error, "Entorhinal revival registration candidates unreadable");
            return;
        }
    };
    for task in tasks {
        if let Some(progress) = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        {
            let revival = &progress["brocaContextOverflowRevival"];
            if revival["newSession"].as_str() == task.session_id.as_deref() {
                if let Some(old) = revival["oldSession"].as_str().filter(|old| !old.is_empty()) {
                    let _ = store.discover_entorhinal_task_session(&bind_session(old), now);
                }
            }
        }
        // Use the durable sync path, not the send path's process-local cache:
        // a send that could not find the session's owning agent may have cached
        // the session as one that should never be registered.
        if let Some(session) = entorhinal_session(&task) {
            register_runner_one(store, service, &task, &session, now, report).await;
        }
    }
}

async fn register_runner_one(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    task: &ManagerTaskRecord,
    id: &str,
    now: i64,
    report: &mut PassReport,
) {
    let settle = |outcome: EntorhinalSyncOutcome, detail: Option<&str>| {
        if let Err(error) = store.record_entorhinal_sync_outcome(
            id,
            EntorhinalSyncOp::Runner,
            &outcome,
            detail,
            now,
        ) {
            crate::log_throttle::throttled!(warn, "entorhinal.runner_backfill_outcome_record", format!("{id} {error}"); task = %id, %error, "Entorhinal runner backfill outcome not recorded");
        }
    };
    // Read the state again just before writing: a registration reopens an
    // ended binding, so a task that stopped being revivable since the
    // candidate read is left to the end pass.
    match store.entorhinal_session_revivable(&task.background_task_id) {
        Ok(Some(true)) => {}
        Ok(_) => {
            report.skipped += 1;
            settle(EntorhinalSyncOutcome::Skipped, Some("no longer revivable"));
            return;
        }
        Err(error) => {
            report.retried += 1;
            let _ = store.record_entorhinal_sync_retry(
                id,
                EntorhinalSyncOp::Runner,
                &error.to_string(),
                now,
            );
            return;
        }
    }
    let Some(session) = task.session_id.as_deref().filter(|s| !s.is_empty()) else {
        report.skipped += 1;
        settle(EntorhinalSyncOutcome::Skipped, Some("no bound session"));
        return;
    };
    // The registration carries the bind root as the binding's project root,
    // so only the root the last send actually used is sent; never guess one.
    let Some(root) = recorded_bind_root(task) else {
        report.skipped += 1;
        settle(
            EntorhinalSyncOutcome::Skipped,
            Some("no recorded bind root"),
        );
        return;
    };
    let Some(agent) = task
        .parent_session_id
        .as_deref()
        .and_then(|parent| initiating_agent(store, parent))
    else {
        report.skipped += 1;
        settle(EntorhinalSyncOutcome::Skipped, Some("no initiating agent"));
        return;
    };
    let placement = task.worker_placement();
    let identity = crate::llm_runner_consumer::worker_bind_identity(&placement, &root, session);
    let network = recorded_plan_network(task);
    let request = Registration::worker(
        &placement.module,
        &agent,
        &identity.harness,
        &root.to_string_lossy(),
        &identity.session,
    )
    .with_network(network, service.network_advertised().await);
    match register(service, &request).await {
        Ok(()) => {
            report.registered += 1;
            if let Some(session) = entorhinal_session(task) {
                let _ = store.record_agent_work_session(&session, now);
            }
            settle(EntorhinalSyncOutcome::Registered, None);
        }
        Err(error) if SETTLED_REGISTRATION_REFUSALS.contains(&error.code.as_str()) => {
            report.skipped += 1;
            settle(EntorhinalSyncOutcome::Skipped, Some(&describe(&error)));
        }
        Err(error) => {
            report.retried += 1;
            if let Err(store_error) = store.record_entorhinal_sync_retry(
                id,
                EntorhinalSyncOp::Runner,
                &describe(&error),
                now,
            ) {
                crate::log_throttle::throttled!(warn, "entorhinal.runner_backfill_retry_record", format!("{id} {store_error}"); task = %id, error = %store_error, "Entorhinal runner backfill retry not recorded");
            }
        }
    }
}

/// The project root of the task's most recent Broca send, as recorded with it.
fn recorded_bind_root(task: &ManagerTaskRecord) -> Option<std::path::PathBuf> {
    let state: crate::llm_runner_consumer::LlmRunnerRunState =
        serde_json::from_str(task.substrate_run_json.as_deref()?).ok()?;
    state.last_send?.project_root
}

/// The network reach of the plan the task's session was sent with, read from
/// the recorded sends that carry it. A plan rides only on a session's first
/// send, so a task whose recorded sends no longer include it is
/// [`Network::Unknown`].
fn recorded_plan_network(task: &ManagerTaskRecord) -> Network {
    match recorded_plan(task) {
        Some(plan) => network_for_plan(Some(&plan)),
        None => Network::Unknown,
    }
}

/// The fetch plan the task's session was sent with, read from the recorded
/// sends that carry it. A plan rides only on a session's first send, so this
/// is `None` once the recorded sends no longer include it.
pub fn recorded_plan(task: &ManagerTaskRecord) -> Option<serde_json::Value> {
    let state = task.substrate_run_json.as_deref().and_then(|json| {
        serde_json::from_str::<crate::llm_runner_consumer::LlmRunnerRunState>(json).ok()
    })?;
    if let Some(plan) = state.refreshed_plan {
        return Some(plan);
    }
    state
        .last_send
        .iter()
        .chain(state.run_sends.values())
        .find_map(|send| send.request.get("plan").filter(|plan| !plan.is_null()))
        .cloned()
}

#[cfg(test)]
#[path = "entorhinal_session_sync_tests.rs"]
mod tests;
