//! Owner-side reconciliation of plans for runner-hosted heads.
//!
//! Reads of `session.baseline` recover failed relaunches on refresh and on the
//! periodic pass. Refresh failure recovery still uses those reads while the
//! shared subscription hub follows each adopted head's run activity.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{BTreeMap, BTreeSet};

use cortexkit_role_agent_inbox::post::Attention;
use cortexkit_role_llm_runner::session_change::{
    FlushPrefixReply as FlushReply, FlushPrefixRequest as FlushPrefix,
    RefreshPolicyReply as PolicyReply, RefreshPolicyRequest as RefreshPolicy, RefreshReply,
    RefreshRequest as SessionRefresh, RelaunchRefreshRequest,
};
use prefrontal_core_store::head_reader::{Lease, Purpose};
use prefrontal_core_store::inbox::{CoreNotice, CoreNoticeOutcome, InboxTarget};
pub use prefrontal_core_store::runner_head_typed::Policy;
use prefrontal_core_store::runner_head_typed::{
    changes_model, plan_model, plan_tools as tools, same_system_text, sender_templates,
    Acknowledgement, Baseline, BaselineObservationBinding, CatalogFingerprints, FixedMemberChange,
    HeadState, JournalEntry, Outcome, PendingFailure, PreparedPlan, PreparedText, ProviderAbsence,
    RefreshAmendment, RefreshRequest as SavedRequest, ReservedRefresh, TextSnapshot,
    ToolDefinitions, TypedHead, INTERNAL_ONLY_CAUSE, NEXT_VIEW_CAUSE, SENDERS_ONLY_CAUSE,
};
use prefrontal_core_store::{runner_head::RunnerHeadBinding, AlfonsoCoreStore};
use serde::Deserialize;
use serde_json::{json, Value};

#[path = "runner_head_absent_tools.rs"]
mod absent_tools;
#[path = "runner_head_accepted.rs"]
mod accepted;
pub use accepted::{AcceptedHead, AcceptedProvider};
#[path = "runner_head_next_view.rs"]
mod next_view;
pub use next_view::PlanWait;
#[path = "runner_head_pending.rs"]
mod pending;
#[path = "runner_head_plan_notes.rs"]
mod plan_notes;
pub use pending::pending_model_changes;
pub use pending::{flush_state, pending_changes, pending_changes_with_wait, waiting_generation};
#[path = "runner_head_refresh_pass.rs"]
mod pass;
#[path = "runner_head_provider_refresh.rs"]
mod providers;
pub use providers::started_without_providers;
#[path = "runner_head_schema_refresh.rs"]
pub mod schema_change;
#[path = "runner_head_scope_parking.rs"]
pub mod scope_parking;
#[path = "runner_tool_refetch.rs"]
pub mod tool_refetch;
#[path = "runner_head_unsendable.rs"]
mod unsendable;
use pass::{head_for, stale_binding, FinishedPass, Pass, ReplyMode};
#[path = "runner_head_refresh_status.rs"]
mod typed_status;
use subc_protocol::ErrorBody;
pub use typed_status::{status, NOT_ADOPTED};
use unsendable::Unaccepted;

use crate::runner_head::{
    model_moment::{self, ModelMoment},
    RunnerHeadPort,
};

/// Overlay only permissions on the accepted plan: no provider fetch or text changes.
/// With no new `notice_yield` capability answer from `role.describe`, retain the
/// active voice sender's existing `yields` grant.
pub fn readers_plan(
    plan: &Value,
    leases: &[Lease],
    active: &[Lease],
    modules: &[Value],
    notice_yield: Option<bool>,
) -> Value {
    let mut plan = plan.clone();
    let readers = plan["readers"].as_array().cloned().unwrap_or_default();
    let intrinsic = |reader: &str| {
        crate::fetch_plan::app_server::select(modules) == Some(reader)
            || (modules.iter().any(|module| {
                module["module_id"] == reader && crate::fetch_plan::context_provider::claims(module)
            }) && plan["tool_items"]
                .as_array()
                .is_some_and(|items| items.iter().any(|item| item["provider"] == reader)))
    };
    let mut desired: Vec<Value> = readers
        .into_iter()
        .filter(|reader| {
            reader.as_str().is_none_or(|reader| {
                !leases.iter().any(|lease| lease.reader_module == reader)
                    || active.iter().any(|lease| lease.reader_module == reader)
                    || intrinsic(reader)
            })
        })
        .collect();
    for lease in active {
        let reader = &lease.reader_module;
        if !desired.iter().any(|value| value == reader) {
            desired.push(json!(reader));
        }
    }
    plan["readers"] = json!(desired);
    let voice_modules: std::collections::BTreeSet<_> = leases
        .iter()
        .chain(active)
        .filter(|lease| lease.purpose == Purpose::VoiceFront)
        .map(|lease| lease.reader_module.as_str())
        .collect();
    if !voice_modules.is_empty() {
        let previous = plan["senders"].as_array().into_iter().flatten();
        let mut senders = previous.clone().cloned().collect::<Vec<_>>();
        senders.retain(|sender| {
            !sender["module"]
                .as_str()
                .is_some_and(|id| voice_modules.contains(id))
        });
        let mut callers = plan["fork_callers"].as_array().cloned().unwrap_or_default();
        callers.retain(|caller| !caller.as_str().is_some_and(|id| voice_modules.contains(id)));
        for lease in active
            .iter()
            .filter(|lease| lease.purpose == Purpose::VoiceFront)
        {
            let yields = notice_yield.unwrap_or_else(|| {
                previous.clone().any(|sender| {
                    sender["module"] == lease.reader_module && sender["yields"] == true
                })
            });
            senders.push(json!(voice_sender(&lease.reader_module, yields)));
            if !callers.iter().any(|caller| caller == &lease.reader_module) {
                callers.push(json!(lease.reader_module));
            }
        }
        for (field, values) in [("senders", senders), ("fork_callers", callers)] {
            if values.is_empty() {
                plan.as_object_mut().unwrap().remove(field);
            } else {
                plan[field] = json!(values);
            }
        }
    }
    plan
}

pub fn voice_sender(
    module: &str,
    notice_yield: bool,
) -> cortexkit_role_llm_runner::delivery_order::PlanSender {
    let sender =
        cortexkit_role_llm_runner::delivery_order::PlanSender::new(module).with_idle_start();
    if notice_yield {
        sender.with_yields()
    } else {
        sender
    }
}

pub const OP_REFRESH: &str = "runner_head.refresh";
pub const OP_REFETCH_ALL: &str = "runner_head.refetch_all";

pub const OP_STATUS: &str = "runner_head.status";
const FIXED_MEMBER_GRACE_MS: i64 = 10 * 60 * 1000;
const HISTORY_LIMIT: usize = 32;

/// One lock per head, by agent id. It keeps a head's plan refreshes, sends,
/// reader-lease changes and lifecycle changes from interleaving with each
/// other. Heads never wait on each other's locks: a plan composition can take
/// the whole launch preflight budget when a provider is slow, and deliveries
/// to every other head must keep flowing meanwhile.
static HEAD_LOCKS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<tokio::sync::Mutex<()>>>>,
> = std::sync::LazyLock::new(|| {
    prefrontal_core::held_memory::lazy("runner_head.locks", &HEAD_LOCKS)
});

/// Take `agent_id`'s refresh lock. The lock is not reentrant: never call this
/// again for the same head while holding its guard.
pub async fn head_lock(agent_id: &str) -> tokio::sync::OwnedMutexGuard<()> {
    let lock = {
        let mut locks = HEAD_LOCKS.lock().expect("head lock table poisoned");
        // An entry nobody holds or waits on carries no state, so dropping it
        // keeps the table as small as the set of heads currently locked.
        locks.retain(|_, lock| std::sync::Arc::strong_count(lock) > 1);
        std::sync::Arc::clone(locks.entry(agent_id.to_owned()).or_default())
    };
    lock.lock_owned().await
}
/// How many module spawns (or gaps in the spawn stream) core has seen. Caches
/// of provider answers compare it to tell whether a provider may have
/// changed since they were filled.
static PROVIDER_SPAWNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn provider_spawns() -> u64 {
    PROVIDER_SPAWNS.load(std::sync::atomic::Ordering::SeqCst)
}

/// A module spawned, or spawns may have been missed: cached provider answers
/// may have changed. Runner-head refreshes follow the daemon catalog instead.
pub fn provider_spawned() {
    PROVIDER_SPAWNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefreshRequest {
    pub agent_id: String,
    pub policy: Option<Policy>,
    pub refetch: Option<String>,
    #[serde(default)]
    pub flush: bool,
    /// Compose this refresh with compaction although the session was adopted
    /// without it. A session's compaction is otherwise fixed at adoption, so
    /// this is the operator's one explicit way to switch an existing session
    /// over. Use it only for a runner that can start compacting a session
    /// mid-life (Broca's new storage can); the head still compacts only when
    /// its runner and compaction provider form a benchmarked pair.
    #[serde(default)]
    pub enroll_compaction: bool,
}

fn invalid_reply(error: impl ToString) -> ErrorBody {
    ErrorBody::new("runner_head_reply_invalid", error.to_string())
}

pub fn refresh_request(
    plan: serde_json::Map<String, Value>,
    policy: &str,
    generation: u64,
) -> SessionRefresh {
    SessionRefresh::new(plan, policy, generation)
}

type RefetchKey = (String, String, String, String);
static IN_FLIGHT_REFETCHES: std::sync::LazyLock<std::sync::Mutex<BTreeSet<RefetchKey>>> =
    std::sync::LazyLock::new(Default::default);

pub struct RefetchClaim(RefetchKey);

impl RefetchClaim {
    // Claim before spawning or waiting on a session lock, so duplicates from
    // the stream do not queue another refresh behind the first one.
    pub fn acquire(runner: &str, harness: &str, session: &str, provider: &str) -> Option<Self> {
        let key = (
            runner.into(),
            harness.into(),
            session.into(),
            provider.into(),
        );
        IN_FLIGHT_REFETCHES
            .lock()
            .expect("refetch claims poisoned")
            .insert(key.clone())
            .then(|| Self(key))
    }
}

impl Drop for RefetchClaim {
    fn drop(&mut self) {
        IN_FLIGHT_REFETCHES
            .lock()
            .expect("refetch claims poisoned")
            .remove(&self.0);
    }
}

pub async fn send_tool_refetch(
    port: &dyn RunnerHeadPort,
    session: &str,
    request: &SessionRefresh,
    params: Value,
) -> Result<Value, ErrorBody> {
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] INFO: tool refetch sent session={session:?} refetch={:?} generation={}",
        request.refetch, request.generation
    );
    let result = port.call("session.refresh", params).await;
    if let Err(error) = &result {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: tool refetch refused session={session:?} refetch={:?} generation={} code={:?}: the session keeps the old tool definitions, so calls to the changed tools stay refused", request.refetch, request.generation, error.code);
    }
    result
}

pub fn refresh_send_params(request: SessionRefresh, required: Option<bool>) -> Value {
    match required {
        Some(required) => json!(RelaunchRefreshRequest::from(request).with_required(required)),
        None => json!(request),
    }
}

pub fn refresh_policy_request(generation: u64, policy: &str, send_id: String) -> RefreshPolicy {
    RefreshPolicy::new(generation, policy, send_id)
}

pub fn flush_prefix_request(send_id: String) -> FlushPrefix {
    FlushPrefix::new(send_id)
}

async fn baseline(port: &dyn RunnerHeadPort) -> Result<Baseline, ErrorBody> {
    let reply = port.call("session.baseline", json!({})).await?;
    if reply["state"] != "ready" || !reply["baseline"].is_object() {
        return Err(invalid_reply("session.baseline has no ready baseline"));
    }
    let baseline: Baseline =
        serde_json::from_value(reply["baseline"].clone()).map_err(invalid_reply)?;
    if baseline.accepted_generation.is_none_or(|g| g < 0) || baseline.applied_generation < 0 {
        return Err(invalid_reply("session.baseline has no change generations"));
    }
    Ok(baseline)
}

/// A runner refusal as recorded in the refresh state. `detail` names the
/// failing plan item when the runner sends one, so keep it.
fn error_record(error: &ErrorBody) -> Value {
    let mut record = json!({"code": error.code, "message": error.message});
    if let Some(detail) = &error.detail {
        record["detail"] = detail.clone();
    }
    record
}

/// Whether the runner may hold the change of a refresh that just failed. This
/// reads the outcome that the refresh saved. `newest_before` is the head's newest
/// generation before that refresh; `None` if it couldn't be read.
pub fn change_may_have_arrived(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    newest_before: Option<i64>,
) -> bool {
    let Ok(Some(head)) = store.typed_runner_head(agent_id) else {
        return true;
    };
    let Some(reservation) = head.state.reservation else {
        return false;
    };
    let from_this_refresh = newest_before.is_none_or(|newest| reservation.generation > newest);
    match reservation.outcome {
        Outcome::Unknown => true,
        Outcome::Refused => false,
        Outcome::Accepted => from_this_refresh,
        // Core also gives up a plan that the runner had just accepted, if the head's
        // configuration changed in the meantime. Only then is a reply saved with it.
        Outcome::Superseded => {
            from_this_refresh
                && store
                    .typed_runner_head_journal(agent_id, reservation.generation)
                    .map_or(true, |row| {
                        row.is_some_and(|row| row.effects.reply.is_some())
                    })
        }
    }
}

/// What the runner declared when it refused `plan`, as far as it can explain the
/// refusal. The same plan isn't sent again while this stays the same.
///
/// A runner can start to offer a service tier without a new capability group, so
/// a refused tier also depends on the tiers declared for the model's provider.
fn refusal_grounds(port: &dyn RunnerHeadPort, plan: &Value, refusal: &Value) -> Value {
    let capabilities = json!(port.declared_capabilities());
    if refusal["detail"]["field"] != "plan.model.service_tier" {
        return capabilities;
    }
    let provider = plan["model"]["provider"].as_str().unwrap_or_default();
    json!({
        "capabilities": capabilities,
        "service_tiers": port.declared_service_tiers(provider),
    })
}

/// The generation a recorded `generation_stale` refusal says the runner had
/// already accepted. `None` for any other refusal, or one without that detail.
fn stale_accepted_generation(record: &Value) -> Option<i64> {
    use cortexkit_role_llm_runner::{
        errors::GENERATION_STALE, session_change::GenerationStaleDetail,
    };
    if record["code"] != GENERATION_STALE {
        return None;
    }
    let detail: GenerationStaleDetail =
        serde_json::from_value(record.get("detail")?.clone()).ok()?;
    i64::try_from(detail.accepted).ok()
}

pub fn system_text_preset_refusal(
    store: &AlfonsoCoreStore,
    agent: &str,
) -> Result<Option<String>, ErrorBody> {
    store
        .typed_runner_head_refused_provider(
            agent,
            cortexkit_role_llm_runner::errors::SYSTEM_TEXT_PRESET_REQUIRED,
        )
        .map_err(error)
}

fn fixed_members(old: &Value, new: &Value) -> impl Iterator<Item = (&'static str, Value, Value)> {
    [
        (
            "compaction_item.provider",
            old["compaction_item"]["provider"].clone(),
            new["compaction_item"]["provider"].clone(),
        ),
        (
            "render_tags",
            json!(old["render_tags"].as_bool().unwrap_or(false)),
            json!(new["render_tags"].as_bool().unwrap_or(false)),
        ),
        (
            "interactive",
            json!(old["interactive"].as_bool().unwrap_or(true)),
            json!(new["interactive"].as_bool().unwrap_or(true)),
        ),
    ]
    .into_iter()
    .filter(|(_, old, new)| old != new)
}

fn refresh_system_text_tool_facts(plan: &mut Value) {
    let names = json!(tools(plan)
        .into_iter()
        .map(|(_, name)| name)
        .collect::<BTreeSet<_>>());
    for item in plan["system_text_items"]
        .as_array_mut()
        .into_iter()
        .flatten()
    {
        if let Some(tools) = item
            .get_mut("facts")
            .and_then(|facts| facts.get_mut("tools"))
        {
            *tools = names.clone();
        }
    }
}

fn runner_applied_generation(state: &Value) -> u64 {
    state["baseline"]["applied_generation"]
        .as_u64()
        .or_else(|| state["applied_generation"].as_u64())
        .unwrap_or(0)
}

/// Whether `plan` has the identity of the plan the runner last applied, or
/// `None` when core no longer knows which plan that was. The applied bytes are
/// known once observed, or while the applied generation's accepted plan or
/// history entry is still retained.
fn matches_applied_plan(state: &Value, plan: &Value) -> Option<bool> {
    let applied = runner_applied_generation(state);
    if state["applied_generation"].as_u64() == Some(applied)
        && state["applied_plan"].is_object()
        && state["applied_plan_assumed"] != true
    {
        return Some(state["applied_plan"] == *plan);
    }
    let accepted = &state["accepted_plans"][applied.to_string()];
    if accepted.is_object() {
        return Some(accepted == plan);
    }
    let identity = state["history"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["generation"].as_u64() == Some(applied))?["plan_identity"]
        .as_str()?;
    Some(crate::fetch_plan::plan::plan_identity(plan).ok()? == identity)
}

/// Whether a generation was composed from provider catalogs other than those
/// of the applied generation. The runner freezes each provider's catalog when it
/// accepts a generation, so a changed tool text is a change even when the plan
/// identity is the same. Unknown catalogs are not a change.
fn fingerprints_differ(
    applied: Option<&CatalogFingerprints>,
    pending: Option<&CatalogFingerprints>,
) -> bool {
    match (applied, pending) {
        (Some(applied), Some(pending)) => {
            crate::fetch_plan::provider::catalog_fingerprints_changed(applied, pending)
        }
        _ => false,
    }
}

/// The runner holds one pending generation and an accepted successor replaces
/// it. When the newest accepted generation carries the plan, text and provider
/// catalogs the runner already applied, applying it changes nothing, so nothing
/// is pending.
/// An operator's explicit immediate request stays pending until applied: it
/// asks the runner to rebuild now, which may be the point of sending it.
fn newest_returns_to_applied(state: &Value) -> bool {
    state["outcome"] == "accepted"
        && state["urgency_cause"] != "explicit_override"
        && state["generation"]
            .as_u64()
            .is_some_and(|generation| generation > runner_applied_generation(state))
        && matches_applied_plan(state, &state["plan"]) == Some(true)
        // Text that could not be fetched may differ from the applied text.
        && state["system_text_unavailable"] != true
        && same_system_text(&state["applied_system_text"], &state["system_text"])
        && !fingerprints_differ(
            serde_json::from_value(state["applied_provider_fingerprints"].clone()).ok().as_ref(),
            serde_json::from_value(state["provider_fingerprints"].clone()).ok().as_ref(),
        )
}

/// Generations at or below this number are applied, or were superseded by a
/// generation that returned to the applied plan. Only later ones can still be
/// waiting, so a plan that differs again starts a new wait.
///
/// When the newest generation differs from the applied one only in provider
/// catalogs, that change has waited since the first generation composed from
/// the changed catalogs, not since an earlier plan that has been withdrawn.
fn unapplied_floor(state: &Value) -> u64 {
    let returned = if newest_returns_to_applied(state) {
        state["generation"].as_u64()
    } else {
        state["returned_to_applied_generation"].as_u64()
    };
    let floor = runner_applied_generation(state).max(returned.unwrap_or(0));
    let catalogs_only = matches_applied_plan(state, &state["plan"]) == Some(true)
        && state["system_text_unavailable"] != true
        && same_system_text(&state["applied_system_text"], &state["system_text"])
        && fingerprints_differ(
            serde_json::from_value(state["applied_provider_fingerprints"].clone())
                .ok()
                .as_ref(),
            serde_json::from_value(state["provider_fingerprints"].clone())
                .ok()
                .as_ref(),
        );
    match valid_catalog_change(state, floor) {
        Some((first, _)) if catalogs_only => first - 1,
        _ => floor,
    }
}

/// The first generation after `floor` composed from provider catalogs that
/// differ from the applied ones, and when it was requested.
fn valid_catalog_change(state: &Value, floor: u64) -> Option<(u64, Option<i64>)> {
    let first = state["catalog_change_generation"]
        .as_u64()
        .filter(|first| *first > floor)?;
    Some((first, state["catalog_change_since_ms"].as_i64()))
}

pub fn unapplied_changes(state: &Value) -> impl Iterator<Item = &Value> {
    // The runner can acknowledge a generation whose plan predates the saved
    // plan bytes. Its baseline still retires that generation's policy and clock.
    let floor = unapplied_floor(state);
    let history = if let Some(pending) = state.get("history_pending") {
        std::slice::from_ref(pending)
    } else {
        state["history"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
    };
    history
        .iter()
        .chain(std::iter::once(state))
        .filter(move |change| {
            change["generation"]
                .as_u64()
                .is_some_and(|generation| generation > floor)
                && (change["outcome"] == "accepted" || change["outcome"] == "unknown")
        })
}

pub fn pending_plan_changes(state: &Value) -> (usize, Option<i64>) {
    let changes = unapplied_changes(state).collect::<Vec<_>>();
    let since = changes
        .iter()
        .filter_map(|change| change["requested_at_ms"].as_i64())
        .min();
    let count = changes
        .iter()
        .map(|change| change["count"].as_u64().unwrap_or(1) as usize)
        .sum();
    (count, since)
}

/// The session lists `immediately` as its only policy, so waiting isn't possible.
const NO_LATER_POINT_CAUSE: &str = "no_later_point";

/// Choose the policy for changes that don't use the configured view deadline.
///
/// A plan that returns to the applied one changes nothing the runner applied.
/// It is still sent when another plan is pending, so that the runner drops that
/// plan, but an earlier urgent request does not carry over. An explicit
/// operator request can still send it immediately.
fn send_decision(
    policy: Option<Policy>,
    admission_only: bool,
    returns_to_applied: bool,
    successor: Option<&'static str>,
) -> (Policy, Option<&'static str>) {
    let cause = if policy == Some(Policy::Immediately) {
        Some("explicit_override")
    } else if admission_only {
        Some("admission_only")
    } else if returns_to_applied {
        None
    } else {
        successor
    };
    let effective = if cause.is_some() {
        Policy::Immediately
    } else {
        Policy::OnPrefixRebuild
    };
    (effective, cause)
}

/// Whether a recomposed plan leaves every model-facing surface byte-identical
/// to the applied generation. Catalog identities, pins and other provider
/// bookkeeping may differ, but missing snapshots cannot prove this predicate.
fn internal_only_refresh(
    pass: &Pass<'_>,
    pending_plan_notes: bool,
    applied: &Value,
    candidate: &Value,
    candidate_tools: Option<&ToolDefinitions>,
    candidate_text: Option<&Value>,
) -> Result<bool, ErrorBody> {
    if pass.head.details.applied_plan_unknown
        || pass.head.applied_ref != Some(pass.head.observed_applied_generation())
        || changes_model(
            plan_model(applied, &pass.binding.model),
            plan_model(candidate, &pass.binding.model),
        )
        || sender_templates(applied) != sender_templates(candidate)
        || refresh_required(applied, candidate)
    {
        return Ok(false);
    }
    if pending_plan_notes {
        return Ok(false);
    }
    let Some(candidate_text) = candidate_text else {
        return Ok(false);
    };
    if !same_ordered_system_text(&pass.applied_text, candidate_text) {
        return Ok(false);
    }
    let applied_tools = pass
        .store
        .runner_head_tool_snapshot(
            &pass.binding.agent_id,
            pass.head.observed_applied_generation(),
        )
        .map_err(error)?;
    Ok(ordered_tool_surface(applied, applied_tools.as_ref())
        .zip(ordered_tool_surface(candidate, candidate_tools))
        .is_some_and(|(applied, candidate)| applied == candidate))
}

fn same_ordered_system_text(applied: &Value, candidate: &Value) -> bool {
    let (Some(applied), Some(candidate)) = (applied.as_array(), candidate.as_array()) else {
        return false;
    };
    applied.len() == candidate.len()
        && applied.iter().zip(candidate).all(|(applied, candidate)| {
            crate::fetch_plan::mail::same_text_item(&applied["item"], &candidate["item"])
                && applied["text"]
                    .as_str()
                    .zip(candidate["text"].as_str())
                    .is_some_and(|(applied, candidate)| applied == candidate)
        })
}

/// Project the ordered provider catalog onto exactly the fields the runner
/// freezes for model calls. In particular, a tool's version or catalog digest
/// is deliberately absent, while execution and reply semantics are retained.
fn ordered_tool_surface(plan: &Value, definitions: Option<&ToolDefinitions>) -> Option<Vec<Value>> {
    let providers = plan["composition"]["providers"].as_array()?;
    let mut surface = Vec::new();
    for provider in providers {
        let module = provider["provider"].as_str()?;
        for tool in provider["tools"].as_array()? {
            let name = tool["name"].as_str()?;
            let definition = definitions?.get(name)?;
            if definition["module"] != module || definition["name"] != name {
                return None;
            }
            surface.push(json!({
                "module": module,
                "name": name,
                "description": definition["description"],
                "input_schema": crate::fetch_plan::tool_definitions::input_schema(definition)?,
                "execution_mode": definition["execution_mode"],
                "reply_timeout_ms": definition["reply"]["max_ms"],
            }));
        }
    }
    if definitions.is_some_and(|definitions| definitions.len() != surface.len()) {
        return None;
    }
    Some(surface)
}

fn successor_urgency_cause(
    pass: &Pass<'_>,
    applied: &Value,
    old: &Value,
    new: &Value,
    policy: Option<Policy>,
) -> Result<Option<&'static str>, ErrorBody> {
    // A successor replaces the pending request, not the runner's applied plan,
    // so an earlier immediate request that hasn't been applied yet still holds.
    Ok(if policy == Some(Policy::Immediately) {
        Some("explicit_override")
    } else if changes_model(
        plan_model(applied, &pass.binding.model),
        plan_model(new, &pass.binding.model),
    ) {
        // The new model will write a fresh prompt cache even if the plan waits.
        Some("model_change")
    } else if old["cache"] != new["cache"]
        && same_model_input(old, new)
        && same_model_input(applied, &PreparedPlan::comparison_body(new).map_err(error)?)
    {
        Some("admission_only")
    } else if providers::restores_removed_tools(pass.row.as_ref(), old, new)
        || providers::restores_own_tools(applied, new)
    {
        Some("restored_tools")
    } else if pass.waiting()?.immediate() {
        Some("inherited_immediate")
    } else {
        None
    })
}

fn same_model_input(old: &Value, new: &Value) -> bool {
    // Cache policy changes no model-visible bytes. Do not make an unrelated
    // pending prompt edit immediate merely because its cache policy also changed.
    let without_cache = |plan: &Value| {
        let mut plan = plan.clone();
        if let Some(object) = plan.as_object_mut() {
            object.remove("cache");
        }
        plan
    };
    without_cache(old) == without_cache(new)
}

fn sender_templates_only_policy(binding: &RunnerHeadBinding) -> Option<Policy> {
    match binding.runner_module.as_str() {
        crate::llm_runner_consumer::MODULE_ID | crate::llm_runner_consumer::THALAMUS_MODULE_ID => {
            Some(Policy::NotesUntilRebuild)
        }
        _ => None,
    }
}

fn only_changes_sender_templates(applied: &Value, new: &Value) -> bool {
    if sender_templates(applied) == sender_templates(new) {
        return false;
    }
    let without_templates = |plan: &Value| {
        let mut plan = plan.clone();
        if let Some(senders) = plan.get_mut("senders").and_then(Value::as_array_mut) {
            for sender in senders.iter_mut().filter_map(Value::as_object_mut) {
                sender.remove("templates");
            }
        }
        plan
    };
    without_templates(applied) == without_templates(new)
}

/// A voice front that already sends into this head only gains `yields` (its notices
/// may now cut a running tool short). Let that wait for the next prompt rebuild;
/// granting or revoking the voice sender itself still applies at once.
fn only_adds_voice_yield(old: &Value, new: &Value) -> bool {
    let mut without_grants = new.clone();
    for sender in without_grants["senders"]
        .as_array_mut()
        .into_iter()
        .flatten()
    {
        if sender["yields"] == true
            && old["fork_callers"]
                .as_array()
                .is_some_and(|callers| callers.contains(&sender["module"]))
            && old["senders"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|old| old["module"] == sender["module"] && old.get("yields").is_none())
        {
            sender.as_object_mut().unwrap().remove("yields");
        }
    }
    without_grants != *new && without_grants == *old
}

fn permission_expansion(old: &Value, new: &Value) -> bool {
    // Provider params are opaque. Only these known expansions are safe to run
    // with old definitions; anything not on this list is possibly narrowing.
    let mut expanded = old.clone();
    if old["scope"] == "read" && new["scope"] == "all" {
        expanded["scope"] = new["scope"].clone();
    }
    if let Some(grants) = new["allow_paths"].as_array() {
        let previous = old["allow_paths"].as_array();
        if (old["allow_paths"].is_null() || previous.is_some())
            && previous.into_iter().flatten().all(|grant| {
                grants.iter().any(|next| {
                    let mut widened = grant.clone();
                    if grant["mode"].as_str().unwrap_or("read") == "read" && next["mode"] == "write"
                    {
                        widened["mode"] = json!("write");
                    }
                    widened == *next
                })
            })
        {
            expanded["allow_paths"] = new["allow_paths"].clone();
        }
    }
    if old["remote_exec"]["enabled"] == false && new["remote_exec"]["enabled"] == true {
        let mut remote = old["remote_exec"].clone();
        remote["enabled"] = json!(true);
        if remote == new["remote_exec"] {
            expanded["remote_exec"] = remote;
        }
    }
    expanded == *new
}

/// The runner renders the routing argument and its description, not the table
/// of target names and providers. Adding or removing the argument still changes tools.
fn same_rendered_tool_item(old: &Value, new: &Value) -> bool {
    if old == new {
        return true;
    }
    let without_values = |item: &Value| {
        let mut item = item.clone();
        if let Some(routes) = item.get_mut("routes").and_then(Value::as_object_mut) {
            routes.remove("values");
        }
        item
    };
    without_values(old) == without_values(new)
}

fn same_rendered_tool_items(old: &Value, new: &Value) -> bool {
    match (old.as_array(), new.as_array()) {
        (Some(old), Some(new)) => {
            old.len() == new.len()
                && old
                    .iter()
                    .zip(new)
                    .all(|(old, new)| same_rendered_tool_item(old, new))
        }
        _ => old == new,
    }
}

fn refresh_required(old: &Value, new: &Value) -> bool {
    // A removed tool still needs a refresh; it doesn't need to apply immediately.
    // Every call path checks the current tool set, so a removed tool is refused even
    // while the model can still see it. Opaque edits to existing tool or
    // system-text items can also narrow authority, so they stay required unless
    // the change is a known permission expansion or a pure addition.
    if !tools(old).is_subset(&tools(new)) {
        return true;
    }
    for list in ["tool_items", "system_text_items"] {
        for item in old[list].as_array().into_iter().flatten() {
            let next = new[list]
                .as_array()
                .into_iter()
                .flatten()
                .find(|next| next["provider"] == item["provider"]);
            let Some(next) = next else {
                return true;
            };
            if item == next
                || (list == "tool_items" && same_rendered_tool_item(item, next))
                || (list == "system_text_items"
                    && crate::fetch_plan::mail::same_text_item(item, next))
            {
                continue;
            }
            let mut expanded = item.clone();
            if list == "tool_items" && permission_expansion(&item["params"], &next["params"]) {
                expanded["params"] = next["params"].clone();
            }
            if expanded != *next {
                return true;
            }
        }
    }
    for provider in old["composition"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
    {
        for tool in provider["tools"].as_array().into_iter().flatten() {
            let next = new["composition"]["providers"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|next| next["provider"] == provider["provider"])
                .flat_map(|provider| provider["tools"].as_array().into_iter().flatten())
                .find(|next| next["name"] == tool["name"]);
            if next != Some(tool) {
                return true;
            }
        }
    }
    false
}

fn error(message: impl ToString) -> ErrorBody {
    ErrorBody::new("runner_head_refresh", message.to_string())
}

fn same_incarnation(a: &RunnerHeadBinding, b: &RunnerHeadBinding) -> bool {
    a.runner_module == b.runner_module
        && a.harness == b.harness
        && a.native_session == b.native_session
}

fn current_incarnation(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
) -> Result<RunnerHeadBinding, ErrorBody> {
    store
        .runner_head_binding(&binding.agent_id)
        .map_err(error)?
        .filter(|current| same_incarnation(binding, current))
        .ok_or_else(stale_binding)
}

fn prepare_text(items: &Value) -> Result<PreparedText, ErrorBody> {
    PreparedText::new(items.as_array().expect("prepared text array")).map_err(error)
}

fn record_fixed_members(
    head: &mut HeadState,
    agent: &str,
    old: &Value,
    new: &Value,
    enroll: bool,
    now: i64,
) -> Result<Option<(RefreshAction, Option<String>)>, ErrorBody> {
    let details = &mut head.details;
    let mut changes = BTreeMap::new();
    for (member, old_value, new_value) in fixed_members(old, new)
        .filter(|(member, old_value, _)| !enrolment_exempts(enroll, member, old_value))
    {
        let previous = details
            .fixed_member_changes
            .as_ref()
            .and_then(|changes| changes.get(member));
        let mut change = previous
            .filter(|p| p.old_value == old_value && p.new_value == new_value)
            .cloned()
            .unwrap_or(FixedMemberChange {
                old_value,
                new_value,
                since_ms: now,
                last_seen_ms: None,
                confirmed_at_ms: None,
            });
        change.last_seen_ms = Some(now);
        if now.saturating_sub(change.since_ms) >= FIXED_MEMBER_GRACE_MS
            && change.confirmed_at_ms.is_none()
        {
            change.confirmed_at_ms = Some(now);
        }
        changes.insert(member.to_owned(), change);
    }
    let confirmed = changes
        .iter()
        .find(|(_, change)| change.confirmed_at_ms.is_some());
    if let Some((member, change)) = confirmed.or_else(|| changes.iter().next()) {
        let (action, outcome) = if confirmed.is_some() {
            (RefreshAction::FixedMemberChanged, "fixed_member_changed")
        } else {
            (RefreshAction::FixedMemberPending, "fixed_member_pending")
        };
        // A confirmed change saved before notices were sent is still eligible.
        let notice = (action == RefreshAction::FixedMemberChanged
            && details.fixed_member_notice_sent != Some(true))
        .then(|| {
            format!(
                "{agent} takes no new plan in its present chat: {member} changed, and it is fixed when a chat begins"
            )
        });
        details.fixed_member = Some(member.clone());
        details.fixed_member_since_ms = Some(change.since_ms);
        details.fixed_member_changes = Some(changes);
        details.fixed_member_outcome = Some(outcome.to_owned());
        details.rejected_plan_identity =
            Some(crate::fetch_plan::plan::plan_identity(new).map_err(error)?);
        details.checked_at_ms = Some(now);
        return Ok(Some((action, notice)));
    }
    details.fixed_member = None;
    details.fixed_member_outcome = None;
    details.fixed_member_since_ms = None;
    details.fixed_member_changes = None;
    Ok(None)
}

#[derive(Debug)]
pub struct RefreshOutcome {
    pub status: Value,
    pub owner_notice: Option<String>,
    pub action: RefreshAction,
}

impl RefreshOutcome {
    pub fn fixed_member_retry_at_ms(&self) -> Option<i64> {
        (self.action == RefreshAction::FixedMemberPending)
            .then(|| self.status["fixed_member_since_ms"].as_i64())
            .flatten()
            .map(|since| since.saturating_add(FIXED_MEMBER_GRACE_MS))
    }
}

/// What a refresh pass did. Public for the provider-refresh tests, which the
/// `it` integration binary also compiles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshAction {
    Sent,
    Unchanged,
    AlreadyPending,
    FixedMemberPending,
    FixedMemberChanged,
    Reconciled,
}

pub fn watcher_pass_line(agent_id: &str, result: &Result<RefreshOutcome, ErrorBody>) -> String {
    watcher_result_line(
        agent_id,
        result.as_ref().map(|reply| (reply.action, &reply.status)),
    )
}

fn watcher_result_line(
    agent_id: &str,
    result: Result<(RefreshAction, &Value), &ErrorBody>,
) -> String {
    match result {
        Ok((refresh_action, status)) => {
            let (action, reason) = match refresh_action {
                RefreshAction::Sent => ("sent", "refresh_requested"),
                RefreshAction::Unchanged => ("skipped", "unchanged_plan"),
                RefreshAction::AlreadyPending => ("skipped", "already_pending"),
                RefreshAction::FixedMemberPending => ("skipped", "fixed_member_pending"),
                RefreshAction::FixedMemberChanged => ("skipped", "fixed_member_changed"),
                RefreshAction::Reconciled => ("checked", "reconciled"),
            };
            let recomposed = refresh_action != RefreshAction::Reconciled;
            let fixed_member = if matches!(refresh_action, RefreshAction::FixedMemberPending | RefreshAction::FixedMemberChanged) {
                format!(" fixed_member={} fixed_member_since_ms={}", status["fixed_member"], status["fixed_member_since_ms"])
            } else {
                String::new()
            };
            // A skipped pass reports the previously recorded request, not a
            // policy override made by this pass.
            let policy_fields = if refresh_action == RefreshAction::Sent {
                "policy"
            } else {
                "recorded_policy"
            };
            let urgency_field = if refresh_action == RefreshAction::Sent {
                "urgency_cause"
            } else {
                "recorded_urgency_cause"
            };
            format!(
                "[{PREFRONTAL_MODULE_ID}] INFO: runner-head refresh agent_id={agent_id:?} refresh_attempted=true provider_plan_recomposed={recomposed} action={action} reason={reason} runner_head_generation={} {policy_fields}={} baseline_accepted_generation={} baseline_applied_generation={} baseline_application_pending={} {urgency_field}={} oldest_unapplied_at_ms={}{fixed_member}",
                status["generation"],
                status["policy"],
                status["baseline"]["accepted_generation"],
                status["baseline"]["applied_generation"],
                status["baseline"]["pending"],
                status["urgency_cause"].as_str().unwrap_or("none"),
                status["unapplied_since_ms"],
            )
        }
        Err(error) => format!(
            "[{PREFRONTAL_MODULE_ID}] WARN: runner-head refresh agent_id={agent_id:?} refresh_attempted=true action=failed reason={:?} error={:?} detail={}",
            error.code,
            error.message,
            error.detail.as_ref().map_or_else(|| "null".to_owned(), Value::to_string),
        ),
    }
}

/// Reconcile the previous request before deciding whether another is needed.
/// The caller serializes passes so an operator and the background watcher cannot
/// replace each other's in-flight request.
pub async fn refresh(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    new_plan: &Value,
    policy: Option<Policy>,
    flush: bool,
    now: i64,
) -> Result<RefreshOutcome, ErrorBody> {
    refresh_inner(
        store,
        binding,
        port,
        Some(new_plan),
        None,
        policy,
        flush,
        now,
        false,
        false,
        false,
        None,
        None,
        false,
        PlanWait::FreePoints,
        ReplyMode::Full,
        None,
    )
    .await
    .map(FinishedPass::into_reply)
}

pub enum ChosenModelPlan<'a> {
    Existing(&'a Value),
    Composed(&'a crate::fetch_plan::plan::FetchPlan),
}

/// Send the operator's model choice immediately without asking the runner to rebuild its input.
pub async fn refresh_chosen_model(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    plan: ChosenModelPlan<'_>,
    moment: Option<&ModelMoment>,
    now: i64,
) -> Result<RefreshOutcome, ErrorBody> {
    let (plan, composition) = match plan {
        ChosenModelPlan::Existing(plan) => (plan, None),
        ChosenModelPlan::Composed(plan) => (&plan.value, Some(plan)),
    };
    refresh_inner(
        store,
        binding,
        port,
        Some(plan),
        composition,
        Some(Policy::Immediately),
        false,
        now,
        false,
        false,
        false,
        None,
        None,
        false,
        PlanWait::FreePoints,
        ReplyMode::Full,
        moment,
    )
    .await
    .map(FinishedPass::into_reply)
}

/// Refresh a committed option in place. The journal tracks acceptance and
/// retries, but the operator sees desired and applied values on configuration.
pub async fn refresh_options(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    plan: &Value,
    now: i64,
) -> Result<(), ErrorBody> {
    refresh_inner(
        store,
        binding,
        port,
        Some(plan),
        None,
        Some(Policy::Immediately),
        false,
        now,
        false,
        false,
        false,
        None,
        None,
        true,
        PlanWait::FreePoints,
        ReplyMode::None,
        None,
    )
    .await
    .map(|_| ())
}

/// Refresh a composed plan while retaining accepted provider items after an
/// inconclusive probe. Availability metadata never becomes part of the wire plan.
pub async fn refresh_composed(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    plan: &crate::fetch_plan::plan::FetchPlan,
    policy: Option<Policy>,
    flush: bool,
    now: i64,
) -> Result<RefreshOutcome, ErrorBody> {
    refresh_composed_enrolling(
        store,
        binding,
        port,
        plan,
        policy,
        flush,
        now,
        false,
        PlanWait::FreePoints,
        None,
    )
    .await
}

/// [`refresh_composed`], where `enroll_compaction` lets the plan add a
/// compaction item to a session adopted without one (see
/// [`enrolment_exempts`]).
#[allow(clippy::too_many_arguments)]
pub async fn refresh_composed_enrolling(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    plan: &crate::fetch_plan::plan::FetchPlan,
    policy: Option<Policy>,
    flush: bool,
    now: i64,
    enroll_compaction: bool,
    wait: PlanWait,
    flush_policy: Option<Policy>,
) -> Result<RefreshOutcome, ErrorBody> {
    refresh_inner(
        store,
        binding,
        port,
        Some(&plan.value),
        Some(plan),
        policy,
        flush,
        now,
        false,
        enroll_compaction,
        false,
        None,
        None,
        false,
        wait,
        flush_policy.map_or(ReplyMode::Full, ReplyMode::Flush),
        None,
    )
    .await
    .map(FinishedPass::into_reply)
}

tokio::task_local! {
    static CANDIDATE_PERSONA: (String, prefrontal_core_store::PersonaRevisionWrite);
}

pub fn candidate_persona(agent: &str) -> Option<prefrontal_core_store::PersonaRevisionWrite> {
    CANDIDATE_PERSONA
        .try_with(|(owner, revision)| (owner == agent).then(|| revision.clone()))
        .ok()
        .flatten()
}

/// Run `render` as if the agent's plan already had `revision`, without storing it.
pub fn rendering_candidate_persona<T>(
    agent: &str,
    revision: prefrontal_core_store::PersonaRevisionWrite,
    render: impl FnOnce() -> T,
) -> T {
    CANDIDATE_PERSONA.sync_scope((agent.to_owned(), revision), render)
}

async fn with_candidate_persona<T>(
    agent: &str,
    plan: Option<&crate::fetch_plan::plan::FetchPlan>,
    future: impl std::future::Future<Output = T>,
) -> T {
    match plan
        .and_then(|plan| plan.catalog_guard.as_ref())
        .and_then(|guard| guard.persona.clone())
    {
        Some(revision) => {
            CANDIDATE_PERSONA
                .scope((agent.to_owned(), revision), future)
                .await
        }
        None => future.await,
    }
}

/// A session's compaction provider is a fixed member: changing it needs a new
/// runner session. The one exception is the operator's explicit enrolment of a
/// session that has no compaction yet, for a runner that can start compacting
/// a live session. Enrolment never replaces one provider with another.
fn enrolment_exempts(enroll_compaction: bool, member: &str, old_value: &Value) -> bool {
    enroll_compaction && member == "compaction_item.provider" && old_value.is_null()
}

pub async fn reconcile(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    now: i64,
) -> Result<RefreshOutcome, ErrorBody> {
    reconcile_inner(
        store,
        binding,
        port,
        now,
        PlanWait::FreePoints,
        ReplyMode::Full,
    )
    .await
    .map(FinishedPass::into_reply)
}

/// Reconcile a runner baseline without reading or rendering an operator reply.
pub async fn reconcile_status_only(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    now: i64,
) -> Result<(), ErrorBody> {
    reconcile_pending_plans(store, binding, port, now, PlanWait::FreePoints).await
}

pub async fn reconcile_pending_plans(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    now: i64,
    wait: PlanWait,
) -> Result<(), ErrorBody> {
    reconcile_inner(store, binding, port, now, wait, ReplyMode::None)
        .await
        .map(|_| ())
}

async fn reconcile_inner(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    now: i64,
    wait: PlanWait,
    reply: ReplyMode,
) -> Result<FinishedPass, ErrorBody> {
    let binding = current_incarnation(store, binding)?;
    refresh_inner(
        store, &binding, port, None, None, None, false, now, false, false, false, None, None,
        false, wait, reply, None,
    )
    .await
}

pub async fn flush_current(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    now: i64,
) -> Result<RefreshOutcome, ErrorBody> {
    refresh_inner(
        store,
        binding,
        port,
        Some(&binding.plan),
        None,
        Some(Policy::Immediately),
        false,
        now,
        true,
        false,
        false,
        None,
        None,
        false,
        PlanWait::FreePoints,
        ReplyMode::Flush(Policy::Immediately),
        None,
    )
    .await
    .map(FinishedPass::into_reply)
}

pub async fn flush_next_view(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    now: i64,
) -> Result<RefreshOutcome, ErrorBody> {
    reconcile_inner(
        store,
        binding,
        port,
        now,
        PlanWait::EndNow,
        ReplyMode::Flush(Policy::OnNextView),
    )
    .await
    .map(FinishedPass::into_reply)
}

/// Read the live session's support for applying at the next context reduction
/// without saving the observation or changing the waiting plan.
pub async fn check_next_view_flush(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
) -> Result<Baseline, ErrorBody> {
    let observed = baseline(port).await?;
    next_view::require_declared(&observed)?;
    if head_for(store, binding)?
        .state
        .reservation
        .is_some_and(|row| row.outcome == Outcome::Unknown)
    {
        // Let ordinary reconciliation resolve the earlier send. Replaying it
        // here could apply at the next message instead of the next context reduction.
        return Err(ErrorBody::new(
            "runner_head_outcome_unknown",
            "The outcome of an earlier plan refresh is still unknown. Wait for it to be resolved, then try again.",
        ));
    }
    Ok(observed)
}

/// The caller holds the same lock used by ordinary head refreshes and sends.
/// A runner that doesn't declare tool versions receives no call and returns no outcome.
pub async fn refetch_provider(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    provider: &str,
    now: i64,
) -> Result<Option<RefreshOutcome>, ErrorBody> {
    if !declares_tool_versions(port) {
        return Ok(None);
    }
    refresh_inner(
        store,
        binding,
        port,
        Some(&binding.plan),
        None,
        Some(Policy::Immediately),
        false,
        now,
        false,
        false,
        false,
        None,
        Some(Refetch::Provider(provider)),
        false,
        PlanWait::FreePoints,
        ReplyMode::Full,
        None,
    )
    .await
    .map(|pass| Some(pass.into_reply()))
}

pub fn declares_tool_versions(port: &dyn RunnerHeadPort) -> bool {
    port.declared_capabilities().is_some_and(|groups| {
        groups
            .iter()
            .any(|group| group == cortexkit_role_llm_runner::capabilities::TOOL_VERSIONS)
    })
}

#[derive(Clone, Copy)]
enum Refetch<'a> {
    Provider(&'a str),
    SchemaChange {
        provider: &'a str,
        attempt_key: &'a str,
    },
}

impl<'a> Refetch<'a> {
    fn provider(self) -> &'a str {
        match self {
            Self::Provider(provider) | Self::SchemaChange { provider, .. } => provider,
        }
    }
}

/// One refresh pass. A runner that refuses the send as `generation_stale`
/// names the generation it had already accepted, and recording that refusal
/// raises the local refresh counter to it (a moved or restored session can
/// carry generations this computer never reserved). The pass then reserves
/// above it and sends once more; a second stale refusal is returned as is.
async fn refresh_inner(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    new_plan: Option<&Value>,
    composition: Option<&crate::fetch_plan::plan::FetchPlan>,
    policy: Option<Policy>,
    flush: bool,
    now: i64,
    pending_only: bool,
    enroll_compaction: bool,
    reuse_pending: bool,
    stale: Option<(&Value, &ErrorBody)>,
    refetch: Option<Refetch<'_>>,
    option_only: bool,
    wait: PlanWait,
    reply_mode: ReplyMode,
    moment: Option<&ModelMoment>,
) -> Result<FinishedPass, ErrorBody> {
    let attempt = move || {
        refresh_attempt(
            store,
            binding,
            port,
            new_plan,
            composition,
            policy,
            flush,
            now,
            pending_only,
            enroll_compaction,
            reuse_pending,
            stale,
            refetch,
            option_only,
            wait,
            reply_mode,
            moment,
        )
    };
    match attempt().await {
        Err(refusal) if stale_accepted_generation(&error_record(&refusal)).is_some() => {
            attempt().await
        }
        result => result,
    }
}

async fn refresh_attempt(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    new_plan: Option<&Value>,
    composition: Option<&crate::fetch_plan::plan::FetchPlan>,
    policy: Option<Policy>,
    flush: bool,
    now: i64,
    pending_only: bool,
    enroll_compaction: bool,
    reuse_pending: bool,
    stale: Option<(&Value, &ErrorBody)>,
    refetch: Option<Refetch<'_>>,
    option_only: bool,
    wait: PlanWait,
    reply_mode: ReplyMode,
    moment: Option<&ModelMoment>,
) -> Result<FinishedPass, ErrorBody> {
    let mut pass = Pass::load(store, binding)?;
    let explicit_baseline = if reply_mode.explicit_next_view() {
        Some(check_next_view_flush(store, binding, port).await?)
    } else {
        None
    };
    if let Some(composition) = composition {
        store
            .record_typed_runner_head_app_server(binding, &composition.app_server_state, now)
            .map_err(error)?;
    }
    if let Some(observed) = explicit_baseline {
        // Keep the observation in memory until we know how the waiting plan
        // can apply. In particular, do not resume an older immediate flush here.
        record_baseline(&mut pass, observed)?;
        pass.observe_wait_clock()?;
    } else if let Some(reservation) = pass.head.reservation.clone() {
        let observed = baseline(port).await?;
        let accepted = observed.accepted_generation.expect("validated baseline");
        record_baseline(&mut pass, observed)?;
        if reservation.outcome == Outcome::Unknown {
            match accepted.cmp(&reservation.generation) {
                std::cmp::Ordering::Equal => {
                    infer_acceptance(&mut pass, port, reservation.generation, now)?;
                }
                std::cmp::Ordering::Less => {
                    pass.observe_wait_clock()?;
                    pass.save(None, now)?;
                    let settled = unsendable::settle_unaccepted(
                        &mut pass,
                        port,
                        reservation.generation,
                        composition.is_some(),
                        pending_only,
                        wait,
                        reply_mode,
                        now,
                    )
                    .await?;
                    match settled {
                        Unaccepted::Replaced(finished) => return Ok(finished),
                        Unaccepted::GivenUp => {}
                        Unaccepted::Repeat => {
                            let repeated = send_refresh(
                                pass,
                                port,
                                reservation.generation,
                                now,
                                RefreshAttempt::Replay {
                                    force_immediate: pending_only,
                                    end_wait: matches!(wait, PlanWait::EndNow),
                                },
                                reply_mode,
                            )
                            .await?;
                            if (!pending_only
                                && refetch.is_none()
                                && !matches!(wait, PlanWait::EndNow))
                                || repeated.generation != Some(reservation.generation)
                                || repeated.action != RefreshAction::Sent
                            {
                                return Ok(repeated);
                            }
                            let binding = store
                                .runner_head_binding(&binding.agent_id)
                                .map_err(error)?
                                .filter(|current| same_incarnation(binding, current))
                                .ok_or_else(stale_binding)?;
                            pass = Pass::load(store, &binding)?;
                            if matches!(wait, PlanWait::EndNow) {
                                record_baseline(&mut pass, baseline(port).await?)?;
                                pass.observe_wait_clock()?;
                            }
                        }
                    }
                }
                std::cmp::Ordering::Greater => {
                    let row = pass.row.clone().ok_or_else(stale_binding)?;
                    pass.row.as_mut().expect("active row").outcome = Some(Outcome::Superseded);
                    pass.observe_wait_clock()?;
                    pass.acknowledge(
                        &row,
                        Outcome::Superseded,
                        None,
                        row.effects.reply.clone(),
                        None,
                        now,
                    )?;
                    return Err(error(
                        "runner baseline has superseded the uncertain refresh",
                    ));
                }
            }
        } else {
            pass.observe_wait_clock()?;
            pass.save(None, now)?;
        }
        if let Some(failure) = &pass.head.details.pending_failure {
            notify_pending_failure(store, &pass.binding, failure, now)?;
        }
        pass.observe_wait_clock()?;
        // Schema-refusal recovery can promote the existing generation when it
        // already carries the needed definition. The separate wait policy is
        // checked when reconciling without a replacement plan.
        if reuse_pending && new_plan == Some(&pass.binding.plan) {
            let pending = pass
                .head
                .details
                .baseline
                .as_ref()
                .and_then(|b| b.pending.as_ref());
            if let (Some(row), Some(pending)) = (&pass.row, pending) {
                if row.outcome == Some(Outcome::Accepted)
                    && pending.generation == row.generation
                    && pending
                        .policy
                        .known()
                        .is_some_and(|p| p != Policy::Immediately)
                    && row.policy != Some(Policy::Immediately)
                {
                    pass.save(None, now)?;
                    promote_pending_schema(&mut pass, port).await?;
                }
            }
        }
        if pass.row.as_ref().is_some_and(|row| {
            row.outcome == Some(Outcome::Accepted)
                && row.request.as_ref().and_then(|r| r.flush) == Some(true)
                && row.effects.flush_complete != Some(true)
        }) {
            pass.save(None, now)?;
            flush_prefix(&mut pass, port).await?;
        }
    }

    let Some(new_plan) = new_plan else {
        if matches!(reply_mode, ReplyMode::Flush(_)) {
            let key = PreparedPlan::content_key(&pass.binding.plan).map_err(error)?;
            if let Some(pending) = pass.already_pending(reply_mode, &key, None, now)? {
                return Ok(pending);
            }
        }
        if let Some(promoted) = next_view::promote(&mut pass, port, wait, reply_mode, now).await? {
            return Ok(promoted);
        }
        let action = if matches!(wait, PlanWait::EndNow) {
            RefreshAction::Unchanged
        } else {
            RefreshAction::Reconciled
        };
        return pass.finish(reply_mode, action, None, None, now);
    };
    if pending_only && pass.waiting()?.is_empty() {
        return pass.finish(reply_mode, RefreshAction::Unchanged, None, None, now);
    }
    let old_plan = pass.binding.plan.clone();
    let new_plan = if pending_only || (refetch.is_some() && composition.is_none()) {
        &old_plan
    } else {
        new_plan
    };
    let applied = pass.applied_body()?;
    let retained_plan;
    let mut retained_text = BTreeSet::new();
    let new_plan = if let Some(composition) = composition {
        let before = store
            .typed_runner_head_provider_absence(&binding.agent_id)
            .map_err(error)?;
        let mut after = before.clone();
        let retained = providers::retain_composed(
            &mut after,
            providers::PriorPlans {
                applied: &applied,
                accepted: &old_plan,
                applied_unknown: pass.head.details.applied_plan_unknown,
            },
            new_plan,
            &composition.provider_observations,
            &composition.retained_providers,
            now,
        );
        store
            .record_typed_runner_head_provider_absence(&pass.binding, &before, &after)
            .map_err(error)?;
        let retained = (|| -> Result<_, ErrorBody> {
            let (mut plan, generic_retained_text) = retained?;
            // Retaining a provider's catalog does not retain its old routes to paired computers.
            crate::fetch_plan::plan::apply_tool_routes(&mut plan, &composition.tool_routes);
            retained_text = generic_retained_text;
            retained_text.extend(
                crate::fetch_plan::provider::retain_system_text(
                    &old_plan,
                    &mut plan,
                    &composition.unavailable_system_text,
                )
                .map_err(error)?,
            );
            composition
                .app_server_state
                .apply_session_notices(&mut plan)
                .map_err(error)?;
            // Applied bytes can still contain a reader whose grant has ended. The lease store is authoritative.
            let leases: Vec<_> = store
                .head_reader_reconcile_leases()
                .map_err(error)?
                .into_iter()
                .filter(|lease| lease.agent_id == binding.agent_id)
                .collect();
            if !leases.is_empty() {
                let active = store
                    .head_reader_active_leases(&binding.agent_id, now)
                    .map_err(error)?;
                plan = readers_plan(&plan, &leases, &active, &[], None);
            }
            if let Some(provider) = &composition.system_text_preset_required {
                // Provider retention must not put rejected preset-less text back on the wire.
                if let Some(items) = plan["system_text_items"].as_array_mut() {
                    items.retain(|item| {
                        item["provider"] != provider.as_str() || item["preset"].is_string()
                    });
                }
            }
            composition.module_hooks.enforce(&mut plan).map_err(error)?;
            // The initial system-text facts could not include tools restored from unavailable providers.
            refresh_system_text_tool_facts(&mut plan);
            Ok(plan)
        })();
        retained_plan = match retained {
            Ok(plan) => plan,
            Err(failure) => {
                pass.save(None, now)?;
                return Err(failure);
            }
        };
        &retained_plan
    } else {
        new_plan
    };

    if let Some((refused_plan, refusal)) = stale {
        if refused_plan == new_plan {
            pass.save(None, now)?;
            return Err(refusal.clone());
        }
    }
    let key = PreparedPlan::content_key(new_plan).map_err(error)?;
    if refetch.is_none() {
        if let Some(row) = pass.row.as_ref().filter(|row| {
            row.outcome == Some(Outcome::Refused) && row.plan_key.as_deref() == Some(&key)
        }) {
            if let Some(reply) = &row.effects.reply {
                if reply["code"] == "generation_stale" && stale_accepted_generation(reply).is_none()
                {
                    return pass.finish(reply_mode, RefreshAction::Unchanged, None, None, now);
                }
                if reply["code"] == "plan_model_mismatch"
                    || (reply["code"] == "invalid_params"
                        && reply["detail"]["field"]
                            .as_str()
                            .is_some_and(|f| f.starts_with("plan."))
                        && row
                            .effects
                            .refused_runner_capabilities
                            .as_ref()
                            .unwrap_or(&Value::Null)
                            == &refusal_grounds(port, new_plan, reply))
                {
                    let mut refusal = ErrorBody::new(
                        reply["code"].as_str().unwrap_or_default(),
                        reply["message"].as_str().unwrap_or_default(),
                    );
                    refusal.detail = reply.get("detail").cloned();
                    pass.save(None, now)?;
                    return Err(refusal);
                }
            }
        }
    }

    if let Some((action, notice)) = record_fixed_members(
        &mut pass.head,
        &pass.binding.agent_id,
        &old_plan,
        new_plan,
        enroll_compaction,
        now,
    )? {
        return pass.finish(reply_mode, action, notice, None, now);
    }
    let identity = crate::fetch_plan::plan::plan_identity(new_plan).map_err(error)?;
    let plan_returns = pass.matches_applied(&key, &identity)? == Some(true);
    let comparison = (old_plan != *new_plan)
        .then(|| PreparedPlan::comparison_body(new_plan))
        .transpose()
        .map_err(error)?;
    let admission_only = old_plan != *new_plan
        && comparison.as_ref() != Some(&applied)
        && same_rendered_tool_items(&applied["tool_items"], &new_plan["tool_items"])
        && applied["system_text_items"] == new_plan["system_text_items"]
        && applied["composition"] == new_plan["composition"]
        && applied["composition_digest"] == new_plan["composition_digest"]
        && comparison.as_ref().is_some_and(|new| {
            sender_templates(&applied) == sender_templates(new)
                && !only_adds_voice_yield(&applied, new)
        });
    let fingerprints = composition.map(|c| &c.provider_fingerprints);
    let catalogs_differ = fingerprints_differ(
        pass.head.details.applied_provider_fingerprints.as_ref(),
        fingerprints,
    );
    let returns_to_applied = plan_returns && !catalogs_differ;
    let successor = successor_urgency_cause(&pass, &applied, &old_plan, new_plan, policy)?;
    let (mut effective_policy, mut urgency_cause) =
        send_decision(policy, admission_only, returns_to_applied, successor);
    let last_sent_snapshot = port
        .declares_plan_notes()
        .then(|| pass.last_sent_snapshot())
        .transpose()?;
    let mut text_unavailable = false;
    let prepared = if port.declares_plan_notes()
        && !pending_only
        && (refetch.is_none() || composition.is_some())
    {
        let snapshot = last_sent_snapshot
            .as_ref()
            .expect("runner declares plan notes");
        let last_sent = store
            .read_runner_head_text(snapshot)
            .map_err(error)?
            .unwrap_or(Value::Null);
        match with_candidate_persona(
            &binding.agent_id,
            composition,
            plan_notes::prepare(
                port,
                new_plan,
                &pass.applied_text,
                &last_sent,
                &retained_text,
            ),
        )
        .await
        {
            Ok(prepared) => Some(prepared),
            Err(failure) => {
                let record = json!({"provider":failure.provider,"code":failure.error.code,"message":failure.error.message});
                let details = &mut pass.head.details;
                if details.system_text_fetch_error.as_ref() != Some(&record) {
                    tracing::warn!(agent_id = %binding.agent_id, provider = %failure.provider, code = %failure.error.code,
                        error_message = %failure.error.message, policy = ?effective_policy,
                        "runner head plan refresh could not fetch system text; changes that need change notes wait, others go out without them");
                }
                details.system_text_fetch_failed = Some(true);
                details.system_text_fetch_error = Some(record);
                if effective_policy == Policy::Immediately || wait.starts_at_next_view() {
                    text_unavailable = true;
                    None
                } else {
                    if old_plan != *new_plan {
                        details.system_text_deferred_since_ms.get_or_insert(now);
                        pass.observe_wait_clock()?;
                    }
                    return pass.finish(reply_mode, RefreshAction::Unchanged, None, None, now);
                }
            }
        }
    } else {
        None
    };
    let persona_changed = composition
        .and_then(|plan| plan.catalog_guard.as_ref())
        .is_some_and(|guard| {
            guard.persona.as_ref().is_some_and(|persona| {
                Some(&persona.source_revision_hash) != guard.inputs.applied_revision.as_ref()
            })
        });
    let route_projection = composition.and_then(|plan| plan.head_route_projection.clone());
    let routes_changed = if let Some(projection) = &route_projection {
        use prefrontal_core_store::runner_head_typed::PlanRoutes;
        match store
            .accepted_head_routes(&binding.agent_id)
            .map_err(error)?
        {
            PlanRoutes::Unmarked | PlanRoutes::Legacy if projection.protected => false,
            previous => previous != PlanRoutes::from_projection(Some(projection.clone())),
        }
    } else {
        false
    };
    let composed_tools = composition.and_then(|composition| {
        crate::fetch_plan::tool_definitions::for_plan(new_plan, &composition.tool_definitions)
    });
    let automatic_refetch = if policy.is_none()
        && refetch.is_none()
        && moment.is_none()
        && !pending_only
        && declares_tool_versions(port)
    {
        let mut providers = changed_accepted_providers(&pass, composed_tools.as_ref())?;
        // The definitions cover every tool that the chat can reach, also those that programs
        // call through core. Only a provider with a tool item of its own sends its definitions
        // to the runner, which refuses a refresh as a whole when it names another one.
        providers.retain(|provider| tool_refetch::plan_item(new_plan, provider).is_some());
        if let Some(composition) = composition {
            for provider in absent_tools::answering_again(&pass, composition, new_plan, now) {
                if !providers.contains(&provider) {
                    providers.push(provider);
                }
            }
        }
        providers
    } else {
        Vec::new()
    };
    let changed_definitions = !automatic_refetch.is_empty();
    let changed = changed_definitions
        || persona_changed
        || routes_changed
        || prepared.as_ref().is_some_and(|p| p.changed)
        || old_plan != *new_plan;
    let mut applied_text = None;
    if let Some(prepared) = &prepared {
        pass.head.details.system_text_fetch_failed = None;
        pass.head.details.system_text_fetch_error = None;
        if changed {
            pass.head.details.system_text_fetch_micros = Some(prepared.fetch_micros);
        }
        if !changed
            && !pass.applied_text.is_array()
            && pass
                .row
                .as_ref()
                .is_none_or(|r| r.generation <= pass.head.observed_applied_generation())
        {
            let text = prepare_text(&prepared.items)?;
            pass.head.applied_system_text = text.snapshot();
            applied_text = Some(text);
        }
        if returns_to_applied && !same_system_text(&pass.applied_text, &prepared.items) {
            (effective_policy, urgency_cause) =
                send_decision(policy, admission_only, false, successor);
        }
    }
    // Identical plan bytes do not prove the pending refresh fetched the changed tool.
    if moment.is_none()
        && !changed
        && !text_unavailable
        && (refetch.is_none() || composition.is_none())
    {
        if let Some(pending) = pass.already_pending(reply_mode, &key, fingerprints, now)? {
            return Ok(pending);
        }
    }
    if !changed
        && (policy.is_none()
            || (reuse_pending
                && pass
                    .row
                    .as_ref()
                    .is_some_and(|r| r.outcome == Some(Outcome::Accepted))
                && pass.pending_policy() == Some("immediately")))
    {
        if policy.is_none() {
            pass.head.details.system_text_deferred_since_ms = None;
            pass.observe_wait_clock()?;
        }
        if matches!(wait, PlanWait::EndNow) {
            if let Some(promoted) =
                next_view::promote(&mut pass, port, wait, reply_mode, now).await?
            {
                return Ok(promoted);
            }
        }
        return pass.finish(
            reply_mode,
            RefreshAction::Unchanged,
            None,
            applied_text.as_ref(),
            now,
        );
    }
    if applied_text.is_some() {
        pass.save(applied_text.as_ref(), now)?;
    }
    if pass.head.details.required_generation.is_some() && !port.declares_refresh_relaunch() {
        pass.save(None, now)?;
        return Err(ErrorBody::new("runner_head_refresh_relaunch_unadvertised", "cannot supersede a required change after the runner stopped declaring refresh_relaunch"));
    }
    let waiting = pass.waiting()?;
    let pending_plan_notes = !waiting.is_empty()
        && store
            .runner_head_waiting_sent_plan_notes(&binding.agent_id, &waiting)
            .map_err(error)?;
    let returned = waiting.returned;
    let catalog = waiting.catalog;
    let tool_snapshot = if composition.is_some() {
        composed_tools
    } else if refetch.is_none()
        && old_plan["tool_items"] == new_plan["tool_items"]
        && old_plan["composition"] == new_plan["composition"]
    {
        let accepted = pass
            .head
            .details
            .baseline
            .as_ref()
            .and_then(|b| b.accepted_generation)
            .unwrap_or(0);
        store
            .runner_head_tool_snapshot(&binding.agent_id, accepted)
            .map_err(error)?
    } else {
        None
    };
    let mut policy = if stale.is_some() && policy.is_some() && successor != Some("model_change") {
        if pass
            .row
            .as_ref()
            .and_then(|row| row.request.as_ref()?.urgency_cause.as_deref())
            == Some(NEXT_VIEW_CAUSE)
        {
            urgency_cause = Some(NEXT_VIEW_CAUSE);
        }
        policy.expect("saved stale policy")
    } else if wait.starts_at_next_view()
        && effective_policy != Policy::Immediately
        && (!returns_to_applied
            || prepared
                .as_ref()
                .is_some_and(|p| !same_system_text(&pass.applied_text, &p.items)))
    {
        urgency_cause = Some(NEXT_VIEW_CAUSE);
        next_view::initial_policy(
            &mut pass,
            port,
            &applied,
            new_plan,
            tool_snapshot.as_ref(),
            prepared.as_ref().map(|p| &p.items),
            reply_mode,
        )
        .await?
    } else if let Some(template_policy) = sender_templates_only_policy(&pass.binding).filter(|_| {
        // A runner without plan notes refuses `notes_until_rebuild`, so its
        // template changes keep the ordinary rules.
        port.declares_plan_notes()
            && policy != Some(Policy::Immediately)
            && !flush
            && successor.is_none()
            && !catalogs_differ
            && !pass.head.details.applied_plan_unknown
            && pass.head.applied_ref == Some(pass.head.observed_applied_generation())
            && comparison
                .as_ref()
                .is_some_and(|new| only_changes_sender_templates(&applied, new))
            && prepared.as_ref().is_some_and(|p| {
                !p.changed
                    && (same_system_text(&pass.applied_text, &p.items)
                        || (pass.applied_text.is_null()
                            && p.items.as_array().is_some_and(Vec::is_empty)))
            })
    }) {
        urgency_cause = Some(SENDERS_ONLY_CAUSE);
        template_policy
    } else if effective_policy == Policy::OnPrefixRebuild && port.declares_plan_notes() {
        Policy::NotesUntilRebuild
    } else {
        effective_policy
    };
    let waiting_fallback = if policy.is_free_point() {
        policy
    } else if port.declares_plan_notes() {
        Policy::NotesUntilRebuild
    } else {
        Policy::OnPrefixRebuild
    };
    let internal_only_fallback = (stale.is_none()
        && moment.is_none()
        && composition.is_some()
        && !changed_definitions
        && !flush
        && policy != Policy::OnNextView
        && internal_only_refresh(
            &pass,
            pending_plan_notes,
            &applied,
            new_plan,
            tool_snapshot.as_ref(),
            prepared.as_ref().map(|prepared| &prepared.items),
        )?)
    .then_some(waiting_fallback);
    if internal_only_fallback.is_some() {
        urgency_cause = Some(INTERNAL_ONLY_CAUSE);
        policy = Policy::Immediately;
    } else if !changed_definitions
        && policy != Policy::Immediately
        && next_view::only_at_once(pass.head.details.baseline.as_ref())
    {
        urgency_cause = Some(NO_LATER_POINT_CAUSE);
        policy = Policy::Immediately;
    }
    if changed_definitions && policy == Policy::Immediately {
        // A catalog probe must not interrupt a turn to fetch new definitions.
        urgency_cause = None;
        policy = waiting_fallback;
    }
    let details = &mut pass.head.details;
    let generation = pass
        .expected
        .generation
        .max(details.observed_generation.unwrap_or(0))
        .max(
            details
                .baseline
                .as_ref()
                .and_then(|b| b.accepted_generation)
                .unwrap_or(0),
        )
        .checked_add(1)
        .ok_or_else(|| error("refresh generation exhausted"))?;
    let newly_required = refresh_required(&old_plan, new_plan);
    let required = port
        .declares_refresh_relaunch()
        .then_some(newly_required || details.required_generation.is_some());
    if required.is_some() && newly_required {
        details.required_generation = Some(generation);
    }
    details.returned_to_applied_generation = returned;
    let catalog = catalog
        .or_else(|| (catalogs_differ || changed_definitions).then_some((generation, Some(now))));
    details.catalog_change_generation = catalog.map(|(g, _)| g);
    details.catalog_change_since_ms = catalog.and_then(|(_, since)| since);
    let deferred_at_ms = details.system_text_deferred_since_ms.take();
    details.unapplied_since_ms = Some(details.unapplied_since_ms.unwrap_or(now));
    let text = prepared
        .as_ref()
        .map(|p| prepare_text(&p.items))
        .transpose()?;
    let snapshot = if text_unavailable {
        TextSnapshot::Unavailable
    } else {
        text.as_ref().map_or_else(
            || {
                last_sent_snapshot.unwrap_or_else(|| {
                    pass.row
                        .as_ref()
                        .map_or(TextSnapshot::Absent, |r| r.snapshot.clone())
                })
            },
            PreparedText::snapshot,
        )
    };
    let row = JournalEntry {
        request: Some(SavedRequest {
            option_only: option_only.then_some(true),
            urgency_cause: urgency_cause.map(str::to_owned),
            system_note: prepared
                .and_then(|p| (policy == Policy::NotesUntilRebuild).then_some(p.note))
                .flatten(),
            required,
            newly_required: required.map(|_| newly_required),
            // A newly composed plan can have lost the provider whose tools changed.
            refetch: refetch
                .filter(|refetch| {
                    composition.is_none()
                        || tool_refetch::plan_item(new_plan, refetch.provider()).is_some()
                })
                .map(|refetch| vec![refetch.provider().to_owned()])
                .or_else(|| changed_definitions.then_some(automatic_refetch)),
            flush: Some(flush),
            internal_only_fallback,
            model_from: moment.map(|moment| moment.from.clone()),
            model_basis: moment.and_then(|moment| moment.basis.clone()),
            ..SavedRequest::default()
        }),
        policy: Some(policy),
        original_send_policy: Some(policy),
        fingerprints: fingerprints.cloned(),
        snapshot,
        requested_at_ms: Some(now),
        deferred_at_ms,
        removed_tools: Some(
            tools(&old_plan)
                .difference(&tools(new_plan))
                .cloned()
                .collect(),
        ),
        ..JournalEntry::default()
    };
    let plan = PreparedPlan::new(&identity, new_plan)
        .map_err(error)?
        .with_tool_definitions(tool_snapshot);
    let plan = if composition.is_some() && !pending_only && refetch.is_none() {
        plan.with_route_projection(route_projection)
    } else {
        plan.with_inherited_routes()
    };
    if let Some(Refetch::SchemaChange { attempt_key, .. }) = refetch {
        schema_change::record_attempt(&mut pass.head, attempt_key);
    }
    let generation = store
        .reserve_rechecked_runner_head_refresh(
            &pass.binding,
            &pass.expected,
            &pass.head,
            &plan,
            row,
            text.as_ref(),
            now,
            composition.and_then(|plan| plan.catalog_guard.as_ref()),
        )
        .map_err(error)?
        .ok_or_else(stale_binding)?;
    pass.reload()?;
    let attempt = if stale.is_some() {
        RefreshAttempt::Recomposition
    } else {
        RefreshAttempt::Fresh
    };
    send_refresh(pass, port, generation, now, attempt, reply_mode).await
}

fn changed_accepted_providers(
    pass: &Pass<'_>,
    candidate: Option<&ToolDefinitions>,
) -> Result<Vec<String>, ErrorBody> {
    let Some(candidate) = candidate else {
        return Ok(Vec::new());
    };
    // The accepted snapshot includes a pending plan. Comparing against the
    // applied snapshot would keep replacing that plan until it applied.
    let generation = pass
        .head
        .details
        .baseline
        .as_ref()
        .and_then(|b| b.accepted_generation)
        .unwrap_or(0);
    let Some(accepted) = pass
        .store
        .runner_head_tool_snapshot(&pass.binding.agent_id, generation)
        .map_err(error)?
    else {
        return Ok(Vec::new());
    };
    Ok(
        prefrontal_core_store::runner_head_typed::changed_tool_definitions(&accepted, candidate)
            .filter_map(|(_, old, new)| {
                let provider = new["module"].as_str()?;
                (old["module"] == provider).then_some(provider.to_owned())
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
    )
}

enum RefreshAttempt {
    Fresh,
    Replay {
        force_immediate: bool,
        end_wait: bool,
    },
    Recomposition,
}

async fn send_refresh(
    mut pass: Pass<'_>,
    port: &dyn RunnerHeadPort,
    generation: i64,
    now: i64,
    attempt: RefreshAttempt,
    reply_mode: ReplyMode,
) -> Result<FinishedPass, ErrorBody> {
    let before_fetch = scope_parking::ScopeEvidence::read(pass.store, &pass.binding.agent_id)?;
    let ReservedRefresh {
        entry: mut row,
        plan,
    } = pass
        .store
        .typed_runner_head_reserved_refresh(&pass.binding, generation)
        .map_err(error)?
        .ok_or_else(stale_binding)?;
    if !pass
        .store
        .catalog_refresh_current(&pass.binding.agent_id, generation)
        .map_err(error)?
    {
        pass.row.as_mut().expect("active row").outcome = Some(Outcome::Superseded);
        pass.acknowledge(&row, Outcome::Superseded, None, None, None, now)?;
        return Err(ErrorBody::new(
            "configuration_changed",
            "The head configuration changed while its plan was prepared; retry with a new plan.",
        ));
    }
    let mut policy = row.policy.ok_or_else(|| error("missing refresh policy"))?;
    let mut request = refresh_request(
        plan.as_object()
            .cloned()
            .ok_or_else(|| error("refresh plan must be an object"))?,
        policy.as_str(),
        generation as u64,
    );
    if policy == Policy::OnNextView
        && matches!(attempt, RefreshAttempt::Replay { .. })
        && !next_view::reserved_supports_next_view(&pass, &plan, generation)?
    {
        row = reserve_next_view_fallback(&mut pass, &row)?;
        policy = Policy::Immediately;
        request.policy = policy.as_str().to_owned();
    }
    if let Some(refusal) = unsendable::undeclared_use(&row, port) {
        return Err(refusal);
    }
    let saved = row
        .request
        .as_ref()
        .ok_or_else(|| error("missing refresh request"))?;
    if let Some(providers) = &saved.refetch {
        request = request.with_refetch(providers.clone());
    }
    let params = refresh_params(&request, saved);
    let internal_only_fallback = saved.internal_only_fallback;
    let mut reply = if request.refetch.is_some() {
        send_tool_refetch(port, &pass.binding.native_session, &request, params).await
    } else {
        port.call("session.refresh", params).await
    };
    let refused_internal_only = internal_only_fallback.is_some()
        && policy == Policy::Immediately
        && !reply_reports_relaunch_failure(&reply)
        && reply.as_ref().is_err_and(|error| {
            !matches!(
                error.code.as_str(),
                "runner_head_outcome_unknown" | "runner_head_reply_invalid"
            )
        });
    if refused_internal_only {
        row = reserve_internal_only_fallback(&mut pass, &row)?;
        policy = internal_only_fallback.expect("checked fallback policy");
        request.policy = policy.as_str().to_owned();
        reply = port
            .call(
                "session.refresh",
                refresh_params(&request, row.request.as_ref().expect("reserved request")),
            )
            .await;
    }
    // The runner can detect a text change even when core has no last-sent snapshot.
    let needs_note = policy == Policy::NotesUntilRebuild
        && row
            .request
            .as_ref()
            .is_some_and(|request| request.system_note.is_none())
        && reply.as_ref().is_err_and(|error| {
            error.code == "invalid_params" && error_field(error) == Some("system_note")
        });
    if needs_note {
        if !pass
            .store
            .amend_typed_runner_head_refresh(
                &pass.binding,
                &row,
                RefreshAmendment::SystemNote(plan_notes::UNSEEN_CHANGE_NOTE.to_owned()),
            )
            .map_err(error)?
        {
            return Err(stale_binding());
        }
        row = pass
            .store
            .typed_runner_head_reserved_refresh(&pass.binding, generation)
            .map_err(error)?
            .ok_or_else(stale_binding)?
            .entry;
        reply = port
            .call(
                "session.refresh",
                refresh_params(&request, row.request.as_ref().expect("reserved request")),
            )
            .await;
    }
    let rung_refused =
        policy == Policy::OnNextView && reply.as_ref().is_err_and(next_view::rung_unsupported);
    if rung_refused && !reply_mode.explicit_next_view() {
        // The runner wrote nothing when it refused the next-view policy, so
        // the same generation can be retried. Save the fallback before sending it.
        row = reserve_next_view_fallback(&mut pass, &row)?;
        policy = Policy::Immediately;
        request.policy = policy.as_str().to_owned();
        next_view::log_fallback(&pass.binding.agent_id, generation);
        reply = port
            .call(
                "session.refresh",
                refresh_params(&request, row.request.as_ref().expect("reserved request")),
            )
            .await;
    }
    let failed_relaunch = reply_reports_relaunch_failure(&reply);
    let result = if pass.binding.runner_module == crate::llm_runner_consumer::MODULE_ID {
        validate_model_runner_refresh_reply(&request, reply)
    } else {
        validate_refresh_reply(&request, reply)
    };
    let newly_parked = scope_parking::update(&mut pass.head, before_fetch, &result);
    let outcome = match &result {
        Ok(_) => Outcome::Accepted,
        Err(error)
            if failed_relaunch
                || matches!(
                    error.code.as_str(),
                    "runner_head_outcome_unknown" | "runner_head_reply_invalid"
                ) =>
        {
            Outcome::Unknown
        }
        Err(_) => Outcome::Refused,
    };
    let reply = result.as_ref().cloned().unwrap_or_else(error_record);
    let refused_capabilities =
        (outcome == Outcome::Refused).then(|| refusal_grounds(port, &plan, &reply));
    pass.row.as_mut().expect("active row").outcome = Some(outcome);
    if outcome == Outcome::Accepted
        && row
            .request
            .as_ref()
            .and_then(|request| request.urgency_cause.as_deref())
            == Some(INTERNAL_ONLY_CAUSE)
    {
        pass.head.details.returned_to_applied_generation = Some(generation);
    }
    pass.observe_wait_clock()?;
    pass.acknowledge(
        &row,
        outcome,
        (outcome == Outcome::Accepted).then_some(&plan),
        Some(reply),
        refused_capabilities,
        now,
    )?;
    if newly_parked {
        scope_parking::log_parked(&pass.binding, &result);
        scope_parking::wake_if_ready(pass.store, &pass.binding.agent_id);
    }
    if outcome == Outcome::Accepted {
        port.plan_accepted();
    }
    if failed_relaunch {
        recover_failed_relaunch(pass.store, &pass.binding, port, now).await?;
        if result.is_ok() {
            pass.reload()?;
        }
    }
    if rung_refused && reply_mode.explicit_next_view() {
        return Err(next_view::unsupported(true));
    }
    let flush = row.request.as_ref().and_then(|r| r.flush).unwrap_or(false);
    if let Err(refusal) = &result {
        let retry = match attempt {
            RefreshAttempt::Replay {
                force_immediate,
                end_wait,
            } => Some((force_immediate, end_wait)),
            RefreshAttempt::Fresh if needs_note => Some((false, false)),
            _ => None,
        };
        if let Some((force_immediate, end_wait)) =
            retry.filter(|_| request.refetch.is_none() && crate::runner_head::plan_stale(refusal))
        {
            return retry_stale_refresh(
                &pass,
                port,
                &plan,
                refusal,
                policy,
                flush,
                now,
                force_immediate,
                end_wait,
                reply_mode,
                row.request.as_ref().expect("reserved request"),
            )
            .await;
        }
    }
    result?;
    if flush {
        flush_prefix(&mut pass, port).await?;
    }
    let result = pass.finish(reply_mode, RefreshAction::Sent, None, None, now);
    let agent_id = &pass.binding.agent_id;
    let line = match &result {
        Ok(finished) => {
            let log_fields;
            let status = if let Some(reply) = &finished.reply {
                &reply.status
            } else {
                log_fields = pass.sent_log_fields();
                &log_fields
            };
            watcher_result_line(agent_id, Ok((finished.action, status)))
        }
        Err(error) => watcher_result_line(agent_id, Err(error)),
    };
    eprintln!("{line}");
    result
}

fn reserve_next_view_fallback(
    pass: &mut Pass<'_>,
    row: &JournalEntry,
) -> Result<JournalEntry, ErrorBody> {
    if !pass
        .store
        .amend_typed_runner_head_refresh(&pass.binding, row, RefreshAmendment::NextViewFallback)
        .map_err(error)?
    {
        return Err(stale_binding());
    }
    pass.reload()?;
    pass.row.clone().ok_or_else(stale_binding)
}

fn reserve_internal_only_fallback(
    pass: &mut Pass<'_>,
    row: &JournalEntry,
) -> Result<JournalEntry, ErrorBody> {
    if !pass
        .store
        .amend_typed_runner_head_refresh(&pass.binding, row, RefreshAmendment::InternalOnlyFallback)
        .map_err(error)?
    {
        return Err(stale_binding());
    }
    pass.reload()?;
    pass.row.clone().ok_or_else(stale_binding)
}

async fn retry_stale_refresh(
    pass: &Pass<'_>,
    port: &dyn RunnerHeadPort,
    refused_plan: &Value,
    refusal: &ErrorBody,
    saved_policy: Policy,
    flush: bool,
    now: i64,
    force_immediate: bool,
    end_wait: bool,
    reply: ReplyMode,
    saved: &SavedRequest,
) -> Result<FinishedPass, ErrorBody> {
    let Some(plan) = port
        .recompose_plan(&pass.binding, refused_plan, true)
        .await?
    else {
        return Err(refusal.clone());
    };
    let (policy, wait) = if force_immediate || saved.model_from.is_some() {
        (Some(Policy::Immediately), PlanWait::FreePoints)
    } else if end_wait || saved_policy == Policy::OnNextView {
        // The recomposed plan may touch a different set of surfaces.
        (None, PlanWait::EndNow)
    } else {
        (Some(saved_policy), PlanWait::FreePoints)
    };
    let enroll = pass.binding.plan["compaction_item"].is_null()
        && !refused_plan["compaction_item"].is_null();
    Box::pin(refresh_inner(
        pass.store,
        &pass.binding,
        port,
        Some(&plan.value),
        Some(&plan),
        policy,
        flush,
        now,
        false,
        enroll,
        false,
        Some((refused_plan, refusal)),
        None,
        false,
        wait,
        reply,
        ModelMoment::saved(saved).as_ref(),
    ))
    .await
}

/// The saved system note belongs to the generation; recovery repeats it unchanged.
fn refresh_params(request: &SessionRefresh, saved: &SavedRequest) -> Value {
    let mut params = match &saved.system_note {
        Some(note) => {
            let mut request = cortexkit_role_llm_runner::plan_notes::PlanNotesRefreshRequest::from(
                request.clone(),
            )
            .with_system_note(note);
            request.required = saved.required;
            json!(request)
        }
        None => refresh_send_params(request.clone(), saved.required),
    };
    model_moment::write_params(
        &mut params,
        saved.model_from.as_deref(),
        saved.model_basis.as_deref(),
    );
    params
}

fn error_field(error: &ErrorBody) -> Option<&str> {
    error.detail.as_ref()?.get("field")?.as_str()
}

pub fn validate_refresh_reply(
    request: &SessionRefresh,
    reply: Result<Value, ErrorBody>,
) -> Result<Value, ErrorBody> {
    let value = reply?;
    let reply = serde_json::from_value::<RefreshReply>(value.clone()).map_err(invalid_reply)?;
    if reply.accepted_generation != request.generation
        || reply.pending.generation != request.generation
        || reply.pending.policy != request.policy
    {
        Err(invalid_reply("session.refresh answered for another change"))
    } else {
        Ok(value)
    }
}

fn validate_model_runner_refresh_reply(
    request: &SessionRefresh,
    reply: Result<Value, ErrorBody>,
) -> Result<Value, ErrorBody> {
    let mut reply = reply?;
    let applies_next = reply["pending"]["policy"] == "immediately"
        && reply["effective"]["generation"].as_u64() != Some(request.generation);
    // The pending generation still has to match the request. Only absent timing
    // fields are derived; explicitly malformed fields remain invalid.
    if let Some(fields) = reply.as_object_mut() {
        fields.entry("run_in_progress").or_insert(json!(false));
        fields
            .entry("applies_from_next_run")
            .or_insert(json!(applies_next));
    }
    validate_refresh_reply(request, Ok(reply))
}

async fn flush_prefix(pass: &mut Pass<'_>, port: &dyn RunnerHeadPort) -> Result<(), ErrorBody> {
    let row = pass.row.as_ref().ok_or_else(stale_binding)?;
    if head_for(pass.store, &pass.binding)? != pass.expected {
        return Err(stale_binding());
    }
    let request = flush_prefix_request(format!("head-refresh-flush:{}", row.generation));
    let result = match port.call("session.flush_prefix", json!(request)).await {
        Ok(value) => serde_json::from_value::<FlushReply>(value.clone())
            .map(|_| value)
            .map_err(invalid_reply),
        Err(error) => Err(error),
    };
    let complete = result.is_ok();
    let reply = result.as_ref().cloned().unwrap_or_else(error_record);
    pass.store
        .amend_typed_runner_head_refresh(
            &pass.binding,
            row,
            RefreshAmendment::Flush { reply, complete },
        )
        .map_err(error)?;
    pass.reload()?;
    result.map(|_| ())
}

async fn promote_pending_schema(
    pass: &mut Pass<'_>,
    port: &dyn RunnerHeadPort,
) -> Result<(), ErrorBody> {
    let row = pass.row.as_ref().ok_or_else(stale_binding)?;
    let request = refresh_policy_request(
        row.generation as u64,
        "immediately",
        format!("head-refresh-policy:{}", row.generation),
    );
    let result = match port.call("session.refresh_policy", json!(request)).await {
        Ok(value) => serde_json::from_value::<PolicyReply>(value.clone())
            .map_err(invalid_reply)
            .and_then(|reply| {
                if reply.pending.generation == request.generation
                    && reply.pending.policy == request.policy
                {
                    Ok(value)
                } else {
                    Err(invalid_reply(
                        "session.refresh_policy answered for another change",
                    ))
                }
            }),
        Err(error) => Err(error),
    };
    let accepted = result.is_ok();
    let reply = result.as_ref().cloned().unwrap_or_else(error_record);
    let changed = pass
        .store
        .amend_typed_runner_head_refresh(
            &pass.binding,
            row,
            RefreshAmendment::Escalation { reply, accepted },
        )
        .map_err(error)?;
    pass.reload()?;
    result?;
    if changed {
        let state = pass.status()?;
        let agent_id = &pass.binding.agent_id;
        eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: runner-head refresh agent_id={agent_id:?} action=schema_policy_escalated runner_head_generation={} previous_policy={} policy={} oldest_unapplied_at_ms={} baseline_applied_generation={}",
            state["generation"], state["policy_escalation"]["previous_policy"], state["policy"], state["unapplied_since_ms"], state["baseline"]["applied_generation"]);
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
#[path = "runner_head_refresh_tests.rs"]
pub mod tests;

/// The failure reason on one line, short enough for a notice.
fn failure_reason_excerpt(reason: &str) -> String {
    const MAX_CHARS: usize = 300;
    let line = reason.split_whitespace().collect::<Vec<_>>().join(" ");
    if line.chars().count() <= MAX_CHARS {
        return line;
    }
    let cut: String = line.chars().take(MAX_CHARS).collect();
    format!("{cut}…")
}

fn notify_pending_failure(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    failure: &PendingFailure,
    now: i64,
) -> Result<(), ErrorBody> {
    let generation = failure.generation;
    let notice = CoreNotice {
        family: "runner_head_refresh",
        // Keep the key and payload generation-scoped, so changing attempt counts
        // or reasons during repeated baseline recovery cannot deliver duplicates.
        idempotency_key: format!(
            "head-refresh-failed:{}:{}:{generation}",
            binding.agent_id, binding.native_session
        ),
        text: format!(
            "Your plan change {generation} couldn't be applied to your chat yet: {}. It stays pending, and Agent Coordination retries on its own. Nothing is needed from you.",
            failure_reason_excerpt(&failure.reason)
        ),
        read_more: "runner_head.status".into(),
        source: json!({"agent_id":binding.agent_id,"native_session":binding.native_session,"generation":generation}),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    };
    if store
        .inbox_core_notice_recorded(notice.family, &notice.idempotency_key)
        .map_err(|error| ErrorBody::new("runner_head_notice", error.to_string()))?
    {
        return Ok(());
    }
    match store
        .inbox_insert_core_notice(&InboxTarget::Head(binding.agent_id.clone()), &notice, now)
        .map_err(|error| ErrorBody::new("runner_head_notice", error.to_string()))?
    {
        CoreNoticeOutcome::Inserted { .. } => Ok(()),
        CoreNoticeOutcome::Refused { code } => Err(ErrorBody::new(
            "runner_head_notice",
            format!("inbox refused notice: {code}"),
        )),
        CoreNoticeOutcome::Unresolved { reason } => Err(ErrorBody::new(
            "runner_head_notice",
            format!("inbox target unresolved: {reason}"),
        )),
    }
}

fn record_baseline(pass: &mut Pass<'_>, baseline: Baseline) -> Result<(), ErrorBody> {
    let details = &mut pass.head.details;
    details
        .pending_failure
        .clone_from(&baseline.pending_failure);
    details.observed_generation = baseline.accepted_generation;
    // Older reservations may not have recorded their required generation yet.
    if details.required_generation.is_none() {
        if let Some(row) = pass
            .row
            .as_ref()
            .filter(|r| r.request.as_ref().and_then(|r| r.newly_required) == Some(true))
        {
            details.required_generation = Some(row.generation);
        }
    }
    if details
        .required_generation
        .is_some_and(|g| g <= baseline.applied_generation)
    {
        details.required_generation = None;
    }
    details.baseline = Some(baseline);
    if details.baseline != pass.expected.state.details.baseline || details.applied_plan_unknown {
        let inferred = pass
            .row
            .as_ref()
            .filter(|r| {
                r.outcome == Some(Outcome::Unknown)
                    && Some(r.generation) == details.observed_generation
            })
            .map(|r| r.generation);
        let before = pass.head.applied_system_text.clone();
        pass.store
            .project_typed_runner_head_baseline(&pass.binding.agent_id, &mut pass.head, inferred)
            .map_err(error)?;
        if pass.head.applied_system_text != before {
            pass.applied_text = pass
                .store
                .read_runner_head_text(&pass.head.applied_system_text)
                .map_err(error)?
                .unwrap_or(Value::Null);
        }
    }
    Ok(())
}

fn infer_acceptance(
    pass: &mut Pass<'_>,
    port: &dyn RunnerHeadPort,
    generation: i64,
    now: i64,
) -> Result<(), ErrorBody> {
    let ReservedRefresh { entry: row, plan } = pass
        .store
        .typed_runner_head_reserved_refresh(&pass.binding, generation)
        .map_err(error)?
        .ok_or_else(stale_binding)?;
    pass.row.as_mut().expect("active row").outcome = Some(Outcome::Accepted);
    pass.observe_wait_clock()?;
    pass.acknowledge(
        &row,
        Outcome::Accepted,
        Some(&plan),
        row.effects.reply.clone(),
        None,
        now,
    )?;
    port.plan_accepted();
    Ok(())
}

fn save_observed_baseline(
    pass: &mut Pass<'_>,
    port: &dyn RunnerHeadPort,
    baseline: Baseline,
    now: i64,
) -> Result<(), ErrorBody> {
    let accepted = baseline.accepted_generation;
    record_baseline(pass, baseline)?;
    if let Some(generation) = pass
        .row
        .as_ref()
        .filter(|r| Some(r.generation) == accepted && r.outcome == Some(Outcome::Unknown))
        .map(|r| r.generation)
    {
        infer_acceptance(pass, port, generation, now)
    } else {
        pass.observe_wait_clock()?;
        pass.save(None, now)
    }
}

/// A pending refresh can apply at the start of a run or between model steps.
/// Read the runner's baseline once to learn what applied.
/// The caller must hold [`head_lock`] for the agent.
pub async fn observe_pending_baseline(
    store: &AlfonsoCoreStore,
    observed: &BaselineObservationBinding,
    port: &dyn RunnerHeadPort,
) -> Result<(), ErrorBody> {
    if !store
        .runner_head_needs_baseline_observation(observed)
        .map_err(error)?
    {
        return Ok(());
    }
    let Some(binding) = store
        .runner_head_binding(&observed.agent_id)
        .map_err(error)?
        .filter(|current| observed.matches(current))
    else {
        return Ok(());
    };
    let mut pass = Pass::load(store, &binding)?;
    let baseline = baseline(port).await?;
    if baseline.applied_generation > pass.head.observed_applied_generation() {
        save_observed_baseline(&mut pass, port, baseline, crate::clock::now_ms())?;
    }
    Ok(())
}

pub async fn recover_failed_relaunch(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    port: &dyn RunnerHeadPort,
    now: i64,
) -> Result<(), ErrorBody> {
    let binding = current_incarnation(store, binding)?;
    let mut pass = Pass::load(store, &binding)?;
    let baseline = baseline(port).await?;
    save_observed_baseline(&mut pass, port, baseline, now)?;
    if let Some(failure) = &pass.head.details.pending_failure {
        notify_pending_failure(store, &pass.binding, failure, now)?;
    }
    Ok(())
}

pub fn reply_reports_relaunch_failure(reply: &Result<Value, ErrorBody>) -> bool {
    // Standard send receipts do not carry run errors. Recover immediately if a
    // host supplies one, or includes the durable failure record in its baseline.
    match reply {
        Ok(value) => {
            value["error"]["class"] == "host_relaunch_failed"
                || value["baseline"]["pending_failure"].is_object()
        }
        Err(error) => error.code == "host_relaunch_failed",
    }
}

pub fn pending_failure_samples(
    store: &AlfonsoCoreStore,
) -> Result<Vec<Value>, prefrontal_core_store::CoreStoreError> {
    let mut samples = Vec::new();
    for binding in store.live_runner_head_subscription_bindings()? {
        if let Some(failure) = store
            .typed_runner_head(&binding.agent_id)?
            .and_then(|head| head.state.details.pending_failure)
        {
            samples.push(
                json!({"agent_id": binding.agent_id, "runner_module": binding.runner_module,
                "native_session": binding.native_session, "pending_failure": failure}),
            );
        }
    }
    Ok(samples)
}

pub fn fixed_member_samples(
    store: &AlfonsoCoreStore,
) -> Result<Vec<Value>, prefrontal_core_store::CoreStoreError> {
    let mut samples = Vec::new();
    for binding in store.live_runner_head_subscription_bindings()? {
        if let Some(changes) = store
            .typed_runner_head(&binding.agent_id)?
            .and_then(|head| head.state.details.fixed_member_changes)
        {
            for (member, change) in changes {
                if change.confirmed_at_ms.is_some() {
                    samples.push(
                        json!({"agent_id": binding.agent_id, "runner_module": binding.runner_module,
                        "native_session": binding.native_session, "member": member,
                        "old_value": change.old_value, "new_value": change.new_value,
                        "since_ms": change.since_ms, "last_seen_ms": change.last_seen_ms}),
                    );
                }
            }
        }
    }
    Ok(samples)
}
