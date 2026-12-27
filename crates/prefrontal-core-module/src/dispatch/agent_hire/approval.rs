use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};

use prefrontal_base::agent_hire::{run_approved, try_lock_hire_request};
use prefrontal_base::agent_identity_relay::{
    dispatch_hire_retire, IdentityRelay, RELAY_TIMEOUT_MS,
};
use prefrontal_base::agent_registry_ops::{ApprovedHire, OP_DISPOSE, OP_RESOLVE};
use prefrontal_core_module::CatalogHireRetryDeadline as RetryDeadline;
use prefrontal_core_store::agent_registry::AgentTerminal;
use prefrontal_core_store::hire_request::{
    HireDecision, HireDecisionAction, HireReply, HireRequest, HIRE_APPROVAL_INPUTS,
    HIRE_DECISION_MAX_ATTEMPTS, REVIEW_CHANGED,
};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde_json::json;
use tokio::sync::Notify;

use super::{LiveChecks, ManagerRuntime};

#[cfg(test)]
mod tests;

const SAFETY_PASS: Duration = Duration::from_secs(5 * 60);

fn now_ms() -> i64 {
    crate::now_ms() as i64
}

pub(crate) async fn run_approval_runner(
    store: Arc<AlfonsoCoreStore>,
    manager: Arc<ManagerRuntime>,
    retirement_wake: Arc<Notify>,
) {
    tokio::select! {
        _ = run_approval_loop(&store, &manager, &retirement_wake, now_ms, || {}) => {},
        _ = follow_deferred_starts(&manager) => {},
    }
}

async fn follow_deferred_starts(manager: &ManagerRuntime) {
    let Some(catalog) = manager.persona.catalog_consumer() else {
        return std::future::pending().await;
    };
    let mut changes = catalog.install_selection_changes();
    // The person can choose another persona for a hire that waits, and it may be ready.
    let choices = manager
        .store
        .change_feed()
        .subscribe(Some(&["catalog_hire_deferred_start"]));
    let chosen = Arc::new(Notify::new());
    let wake = Arc::clone(&chosen);
    choices.set_waker(Arc::new(move || wake.notify_one()));
    let checks = LiveChecks(manager);
    let mut retries = HashMap::new();
    loop {
        choices.take();
        let next = manager
            .resume_deferred_catalog_hires(&checks, &mut retries)
            .await;
        let wait = next.map(|at| Duration::from_millis(at.saturating_sub(now_ms()).max(0) as u64));
        tokio::select! {
            changed = changes.changed() => {
                if changed.is_err() { return std::future::pending().await; }
            }
            _ = chosen.notified() => {}
            _ = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => {}
        }
    }
}

async fn run_approval_loop(
    store: &AlfonsoCoreStore,
    manager: &ManagerRuntime,
    retirement_wake: &Notify,
    now: impl Fn() -> i64,
    mut after_drain: impl FnMut(),
) {
    let commits = store.change_feed().subscribe(Some(HIRE_APPROVAL_INPUTS));
    let changed = Arc::new(Notify::new());
    let wake = Arc::clone(&changed);
    commits.set_waker(Arc::new(move || wake.notify_one()));
    let mut retries = HashMap::new();
    let mut replacement_retries = HashMap::new();
    loop {
        // The drain sees earlier commits. Keep any that arrive after a query has read.
        commits.take();
        let cutoff = now();
        finish_edited_hires(store, manager, None);
        match store.due_hire_decisions(cutoff) {
            Ok(decisions) => {
                for decision in decisions {
                    let result = if let Some(key) = &decision.edited_request_key {
                        drive_edited_local_hire(store, manager, key, &now).await
                    } else {
                        drive(store, manager, &decision, retirement_wake).await
                    };
                    if let Err(error) = result {
                        tracing::warn!(ask_id = %decision.ask_id, %error, "could not advance hire decision");
                    }
                }
            }
            Err(error) => tracing::warn!(%error, "could not read due hire decisions"),
        }
        let next_catalog_retry = recover_catalog_hires(
            store,
            &mut retries,
            &now,
            |request, decision| async move {
                resume_catalog_hire(store, manager, request, decision.as_ref()).await
            },
            |decision, reply| {
                let (code, agent) = reply_outcome(reply);
                finish(store, manager, decision, code, agent, false)
            },
        )
        .await;
        let relay = manager.assertion_identity_relay();
        let next_replacement_retry = file_catalog_hire_replacements(
            store,
            relay.as_ref(),
            &mut replacement_retries,
            &now,
            |decision, code| finish(store, manager, decision, code, None, false),
        )
        .await;
        after_drain();
        let until = |at: i64| Duration::from_millis(at.saturating_sub(now()).max(0) as u64);
        let wait = match store.next_hire_decision_at(cutoff) {
            Ok(Some(at)) => SAFETY_PASS.min(until(at)),
            Ok(None) => SAFETY_PASS,
            Err(error) => {
                tracing::warn!(%error, "could not read next hire decision deadline");
                SAFETY_PASS
            }
        };
        let wait = [next_catalog_retry, next_replacement_retry]
            .into_iter()
            .flatten()
            .fold(wait, |wait, at| wait.min(until(at)));
        let _ = tokio::time::timeout(wait, async {
            // A Notify permit can remain after its commit was taken above.
            while commits.take().is_none() {
                changed.notified().await;
            }
        })
        .await;
    }
}

async fn file_catalog_hire_replacements(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    retries: &mut HashMap<String, RetryDeadline>,
    now: impl Fn() -> i64,
    end: impl Fn(&HireDecision, &str) -> Result<(), CoreStoreError>,
) -> Option<i64> {
    let Ok(due) = store.pending_hire_replacements() else {
        return None;
    };
    retries.retain(|ask, _| due.iter().any(|(decision, _)| &decision.ask_id == ask));
    for (decision, session) in due {
        let retry = retries
            .entry(decision.ask_id.clone())
            .or_insert_with(|| RetryDeadline::due(now()));
        if retry.at > now() {
            continue;
        }
        if file_catalog_hire_replacement(store, relay, &decision, session, &now, &end).await {
            retries.remove(&decision.ask_id);
            // Unless a refusal has ended the hire, its new card carries it on.
            if let Err(error) = end(&decision, REVIEW_CHANGED) {
                tracing::warn!(ask_id = %decision.ask_id, %error, "could not end the hire that a replacement card carries on");
            }
        } else {
            *retry = retry.after_failure(now());
        }
    }
    retries.values().map(|retry| retry.at).min()
}

/// `end` ends the hire when no new card can follow the one that the person approved.
async fn file_catalog_hire_replacement(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    decision: &HireDecision,
    session: String,
    now: impl Fn() -> i64,
    end: impl Fn(&HireDecision, &str) -> Result<(), CoreStoreError>,
) -> bool {
    use prefrontal_base::agent_hire::{catalog, parse_placement, persona};
    let discard = || {
        if let Err(error) = store.discard_hire_replacement(&decision.ask_id) {
            tracing::warn!(ask_id = %decision.ask_id, %error, "could not discard replacement catalog hire");
            return false;
        }
        true
    };
    let HireDecisionAction::Hire { mut params } = decision.action.clone() else {
        return discard();
    };
    match store.hire_action_placement_allowed(&decision.proposer, &params) {
        Ok(true) => (),
        Ok(false) => return discard(),
        Err(error) => {
            tracing::warn!(ask_id = %decision.ask_id, %error, "could not check replacement catalog hire placement");
            return false;
        }
    }
    let Some((placement, _)) = parse_placement(&params["placement"]) else {
        return discard();
    };
    let Ok(mut package) = serde_json::from_value::<persona::Package>(params["persona"].clone())
    else {
        return discard();
    };
    package.version = None;
    let prepared = match catalog::prepare(
        relay,
        &package,
        &placement,
        &format!("hire-replacement:{}", decision.ask_id),
        &decision.proposer,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(error) if error.code == catalog::PREPARE_PENDING => return false,
        Err(refusal) => {
            let ended = end(decision, &refusal.code);
            if let Err(error) = &ended {
                tracing::warn!(ask_id = %decision.ask_id, %error, "could not end the hire whose replacement card was refused");
            }
            return ended.is_ok() && discard();
        }
    };
    let object = params
        .as_object_mut()
        .expect("catalog hire parameters object");
    object.remove("catalog_review");
    object.remove("catalog_already");
    object.remove("configuration");
    params["persona"]["version"] = json!(prepared.version());
    let mut context = match prepared {
        catalog::Prepared::Review(review) => {
            params["catalog_review"] = review.frozen();
            format!("{}\n{}", review.subject_label, review.sections)
        }
        catalog::Prepared::Already(already) => {
            params["catalog_already"] = already.frozen();
            "The chosen persona is already installed on this computer.".into()
        }
    };
    crate::runner_head_tool_runtime::hire_tool::append_hire_computer(
        &mut context,
        store,
        &decision.proposer,
    );
    crate::runner_head_tool_runtime::hire_tool::append_start_folder(&mut context, &params);
    let Some(name) = params["name"].as_str() else {
        return discard();
    };
    let (question, why_it_matters, words) = replacement_question(name);
    let Ok(input) = serde_json::from_value(
        json!({"recipientKind":"user", "askerSessionID":session,
            "question":question, "context":context,
            "whyItMatters":why_it_matters, "options":[{"label":"Approve"},{"label":"Decline"}], "askedAt":now()}),
    ) else {
        return discard();
    };
    if let Err(error) = store.file_hire_replacement(decision, &input, params, words) {
        tracing::warn!(ask_id = %decision.ask_id, %error, "could not file replacement catalog hire card");
        return false;
    }
    true
}

pub(super) fn replacement_question(
    name: &str,
) -> (
    String,
    &'static str,
    prefrontal_core_store::hire_request::HireAskWords,
) {
    use prefrontal_core::causes::phrases as p;
    use prefrontal_core_store::hire_request::HireAskWords;

    let name = p::clean(name, 400);
    (
        format!("Hire {name} although what the persona installs has changed?"),
        "What the persona installs changed after your first yes, so the hire waits for a new one.",
        HireAskWords {
            question: p::hire_again_approve(&name),
            context: None,
            why_it_matters: Some(p::hire_changed()),
        },
    )
}

enum CatalogHireRetry {
    Waiting(RetryDeadline),
    Finished(HireReply),
    Settled,
}

/// `resume` answers `None` for a hire that the app's own call still runs.
async fn recover_catalog_hires<Fut: Future<Output = Option<HireReply>>>(
    store: &AlfonsoCoreStore,
    retries: &mut HashMap<String, CatalogHireRetry>,
    now: impl Fn() -> i64,
    mut resume: impl FnMut(HireRequest, Option<HireDecision>) -> Fut,
    mut finish: impl FnMut(&HireDecision, &HireReply) -> Result<(), CoreStoreError>,
) -> Option<i64> {
    let requests = match store.pending_catalog_hires() {
        Ok(requests) => requests,
        Err(error) => {
            tracing::warn!(%error, "could not read pending catalog hires");
            return None;
        }
    };
    retries.retain(|key, _| requests.iter().any(|request| &request.request_key == key));
    let mut next: Option<i64> = None;
    for request in requests {
        if matches!(
            retries.get(&request.request_key),
            Some(CatalogHireRetry::Settled)
        ) {
            continue;
        }
        let decision = match store.catalog_hire_recovery(&request.request_key) {
            Ok(Some(decision)) => decision,
            Ok(None) => continue,
            Err(error) => {
                tracing::warn!(key = %request.request_key, %error, "could not read the catalog hire's decision");
                continue;
            }
        };
        let retry = retries
            .entry(request.request_key.clone())
            .or_insert_with(|| {
                if request.reply.is_some() {
                    // The card driver (or a previous process) already attempted the hire.
                    CatalogHireRetry::Waiting(RetryDeadline::after_first_failure(now()))
                } else {
                    CatalogHireRetry::Waiting(RetryDeadline::due(now()))
                }
            });
        if let Some(reply) = request.reply.as_ref().filter(|reply| !reply.is_retryable()) {
            *retry = CatalogHireRetry::Finished(reply.clone());
        }
        if let CatalogHireRetry::Waiting(deadline) = retry {
            if deadline.at <= now() {
                *retry = if let Some(reply) = resume(request, decision.clone()).await {
                    // Right after a start the installed personas may not be read yet. A
                    // hire that names one by a string is refused until they are.
                    let persona_not_read = matches!(
                        &reply,
                        HireReply::Refused { code, .. } if code == "persona_not_ready"
                    );
                    if reply.is_retryable() || persona_not_read {
                        CatalogHireRetry::Waiting(deadline.after_failure(now()))
                    } else {
                        CatalogHireRetry::Finished(reply)
                    }
                } else {
                    // Look again a little later. Waiting here would hold up every
                    // approval until the app's call is done.
                    CatalogHireRetry::Waiting(RetryDeadline::after_first_failure(now()))
                };
            }
        }
        match retry {
            CatalogHireRetry::Waiting(deadline) => {
                next = Some(next.map_or(deadline.at, |prev| prev.min(deadline.at)))
            }
            CatalogHireRetry::Finished(reply) => {
                if let Some(decision) = &decision {
                    if let Err(error) = finish(decision, reply) {
                        tracing::warn!(ask_id = %decision.ask_id, %error, "could not publish recovered hire outcome");
                        continue;
                    }
                }
                *retry = CatalogHireRetry::Settled;
            }
            CatalogHireRetry::Settled => {}
        }
    }
    next
}

async fn resume_catalog_hire(
    store: &AlfonsoCoreStore,
    manager: &ManagerRuntime,
    request: HireRequest,
    decision: Option<&HireDecision>,
) -> Option<HireReply> {
    if let Some(decision) = decision.filter(|decision| decision.edited_request_key.is_none()) {
        let checks = LiveChecks(manager);
        let relay = manager.assertion_identity_relay();
        let approval = match ApprovedHire::from_recorded_approval(store, &decision.ask_id) {
            Ok(Some(approval)) => approval,
            Ok(None) => return Some(HireReply::refused("caller_not_admitted")),
            Err(_) => return Some(HireReply::refused("store_error")),
        };
        let reply = run_approved(store, relay.as_ref(), &checks, &approval, |request| {
            manager.finish_hire(request, &checks, Some(&decision.proposer))
        })
        .await;
        Some(reply)
    } else {
        resume_operator_hire(store, manager, &request).await
    }
}

/// `None` while the app's own call holds the lock of this hire.
async fn resume_operator_hire(
    store: &AlfonsoCoreStore,
    manager: &ManagerRuntime,
    request: &HireRequest,
) -> Option<HireReply> {
    let lock = try_lock_hire_request(&request.request_key)?;
    let checks = LiveChecks(manager);
    let relay = manager.assertion_identity_relay();
    let reply = lock
        .run_operator(
            store,
            relay.as_ref(),
            &checks,
            "system",
            request.params.clone(),
            |request| manager.finish_hire(request, &checks, None),
        )
        .await;
    Some(reply)
}

pub(super) async fn drive(
    store: &AlfonsoCoreStore,
    manager: &ManagerRuntime,
    decision: &HireDecision,
    retirement_wake: &Notify,
) -> Result<(), CoreStoreError> {
    if decision.decision == "Decline" {
        return finish(store, manager, decision, "declined", None, false);
    }
    let Some(approval) = ApprovedHire::from_recorded_approval(store, &decision.ask_id)? else {
        return Ok(());
    };
    let relay = manager.assertion_identity_relay();
    match &decision.action {
        HireDecisionAction::Hire { .. } => {
            let result = drive_hire(store, decision, now_ms, || async {
                let checks = LiveChecks(manager);
                run_approved(store, relay.as_ref(), &checks, &approval, |request| {
                    manager.finish_hire(request, &checks, Some(&decision.proposer))
                })
                .await
            })
            .await?;
            if let Some((code, agent)) = result {
                finish(store, manager, decision, &code, agent.as_deref(), false)?;
            }
            Ok(())
        }
        HireDecisionAction::Retire { agent_id } => {
            let result =
                drive_retire(store, relay.as_ref(), decision, &approval, agent_id, now_ms).await?;
            if let Some(code) = result {
                finish(
                    store,
                    manager,
                    decision,
                    code,
                    Some(agent_id),
                    code == "retired",
                )?;
                if code == "retired" {
                    retirement_wake.notify_one();
                }
            }
            Ok(())
        }
    }
}

async fn drive_edited_local_hire(
    store: &AlfonsoCoreStore,
    manager: &ManagerRuntime,
    key: &str,
    now: impl Fn() -> i64,
) -> Result<(), CoreStoreError> {
    let Some(lock) = try_lock_hire_request(key) else {
        return Ok(());
    };
    // The app may have recorded its first reply since this hire was selected.
    let Some(decision) = store.active_edited_hire(key)? else {
        return Ok(());
    };
    let Some(request) = store.hire_request(key)? else {
        return Ok(());
    };
    let result = drive_hire_request(store, &decision, Some(&request), now, async || {
        let checks = LiveChecks(manager);
        let relay = manager.assertion_identity_relay();
        lock.run_operator(
            store,
            relay.as_ref(),
            &checks,
            "system",
            request.params.clone(),
            |request| manager.finish_hire(request, &checks, None),
        )
        .await
    })
    .await?;
    if let Some((code, agent)) = result {
        finish(store, manager, &decision, &code, agent.as_deref(), false)?;
    }
    Ok(())
}

async fn drive_hire(
    store: &AlfonsoCoreStore,
    decision: &HireDecision,
    now: impl Fn() -> i64,
    run: impl AsyncFnOnce() -> HireReply,
) -> Result<Option<(String, Option<String>)>, CoreStoreError> {
    let request = store.hire_request(&decision.request_key())?;
    drive_hire_request(store, decision, request.as_ref(), now, run).await
}

async fn drive_hire_request(
    store: &AlfonsoCoreStore,
    decision: &HireDecision,
    request: Option<&HireRequest>,
    now: impl Fn() -> i64,
    run: impl AsyncFnOnce() -> HireReply,
) -> Result<Option<(String, Option<String>)>, CoreStoreError> {
    let outcome =
        |code: &str, agent: Option<&str>| Ok(Some((code.to_owned(), agent.map(str::to_owned))));
    let edited = decision.edited_request_key.is_some();
    if let Some(reply) = request.and_then(|request| {
        if edited {
            edited_hire_outcome(request)
        } else {
            request.terminal_reply()
        }
    }) {
        let (code, agent) = reply_outcome(reply);
        return outcome(code, agent);
    }
    if edited
        && decision.attempts == 0
        && matches!(
            request.and_then(|r| r.reply.as_ref()),
            Some(HireReply::Failed { .. })
        )
    {
        store.count_initial_edited_hire_attempt(&decision.ask_id)?;
        return Ok(None);
    }
    if decision.attempts >= HIRE_DECISION_MAX_ATTEMPTS {
        if !edited
            && request.is_some_and(|request| {
                request
                    .params
                    .pointer("/persona/package")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|package| !package.starts_with("local:"))
            })
        {
            // Catalog work resumes from the durable hire request, independently of
            // the card driver's attempt budget.
            return Ok(None);
        }
        // The last attempt may have committed effects or a failed reply before
        // the process exited. Use the recorded state, never dispatch again.
        let recorded = request.and_then(|r| r.reply.as_ref()).map(reply_outcome);
        let code = recorded.map(|r| r.0).or(decision.last_code.as_deref());
        let agent = request.and_then(|r| r.agent_id.as_deref());
        return outcome(code.unwrap_or("store_error"), agent);
    }
    if !store.begin_hire_decision_attempt(&decision.ask_id, decision.attempts, now())? {
        return Ok(None);
    }
    let reply = run().await;
    let (code, agent) = reply_outcome(&reply);
    if reply.is_retryable() {
        store.record_hire_decision_retry(&decision.ask_id, code, agent, false, now())?;
        if decision.attempts + 1 < HIRE_DECISION_MAX_ATTEMPTS
            || (!edited
                && matches!(&decision.action, HireDecisionAction::Hire { params } if params.pointer("/persona/package")
                .and_then(serde_json::Value::as_str).is_some_and(|package| !package.starts_with("local:"))))
        {
            return Ok(None);
        }
    }
    outcome(code, agent)
}

#[cfg(test)]
pub(super) async fn drive_hire_for_sample(
    store: &AlfonsoCoreStore,
    decision: &HireDecision,
    now: i64,
    run: impl AsyncFnOnce() -> HireReply,
) {
    let (code, agent) = drive_hire(store, decision, || now, run)
        .await
        .unwrap()
        .unwrap();
    store
        .finish_hire_decision(decision, &code, agent.as_deref(), false, now)
        .unwrap();
}

fn reply_outcome(reply: &HireReply) -> (&str, Option<&str>) {
    match reply {
        HireReply::Started { agent_id } => ("started", Some(agent_id)),
        HireReply::Abandoned { code, agent_id } => (code, Some(agent_id)),
        HireReply::Refused { code, .. } => (code, None),
        HireReply::Failed { code, agent_id, .. } => (code, agent_id.as_deref()),
    }
}

fn edited_hire_outcome(request: &HireRequest) -> Option<&HireReply> {
    request
        .terminal_reply()
        .or_else(|| request.reply.as_ref().filter(|reply| !reply.is_retryable()))
}

fn finish(
    store: &AlfonsoCoreStore,
    manager: &ManagerRuntime,
    decision: &HireDecision,
    code: &str,
    agent_id: Option<&str>,
    cleanup_pending: bool,
) -> Result<(), CoreStoreError> {
    if store.finish_hire_decision(decision, code, agent_id, cleanup_pending, now_ms())? {
        if code == "hire_catalog_identity_pending" {
            let reserved_agent_id = match &decision.action {
                HireDecisionAction::Hire { params } => params
                    .pointer("/catalog_review/agent_id")
                    .and_then(serde_json::Value::as_str),
                HireDecisionAction::Retire { .. } => None,
            };
            tracing::warn!(ask_id = %decision.ask_id, agent_id = ?agent_id.or(reserved_agent_id),
                "catalog hire retry limit reached; identity may exist without its persona");
        }
        manager.kick_hire_outcome(&decision.proposer);
    }
    Ok(())
}

pub(super) fn finish_edited_hires(
    store: &AlfonsoCoreStore,
    manager: &ManagerRuntime,
    key: Option<&str>,
) {
    let result = (|| {
        for decision in store.ended_edited_hires(key)? {
            let Some(key) = &decision.edited_request_key else {
                continue;
            };
            if let Some(request) = store.hire_request(key)? {
                if let Some(reply) = edited_hire_outcome(&request) {
                    let (code, agent) = reply_outcome(reply);
                    finish(store, manager, &decision, code, agent, false)?;
                }
            }
        }
        Ok::<(), CoreStoreError>(())
    })();
    if let Err(error) = result {
        tracing::warn!(%error, "could not publish edited hire outcomes");
    }
}

#[derive(Clone, Copy)]
enum AgentState {
    Live,
    Retired,
    Merged,
    Unknown,
}

fn local_retire_outcome(
    store: &AlfonsoCoreStore,
    agent: &str,
) -> Result<Option<&'static str>, CoreStoreError> {
    let row = store
        .get_agent_row(agent)
        .map_err(|error| CoreStoreError::new(error.to_string()))?;
    Ok(match row.and_then(|row| row.terminal) {
        Some(AgentTerminal::Deleted { .. }) => Some("retired"),
        Some(AgentTerminal::Merged { .. }) => Some("retire_target_merged"),
        None => None,
    })
}

async fn remote_agent_state(relay: &dyn IdentityRelay, agent: &str) -> AgentState {
    let reply = tokio::time::timeout(
        Duration::from_millis(RELAY_TIMEOUT_MS),
        relay.call(OP_RESOLVE, json!({"agent_id":agent})),
    )
    .await;
    let Ok(Ok(reply)) = reply else {
        return AgentState::Unknown;
    };
    match (reply.get("agent"), reply.get("gone")) {
        (Some(agent_row), None) if agent_row["agent_id"] == agent => AgentState::Live,
        (None, Some(gone)) => match gone["reason"].as_str() {
            Some("retired" | "deleted") => AgentState::Retired,
            Some("merged") => AgentState::Merged,
            _ => AgentState::Unknown,
        },
        _ => AgentState::Unknown,
    }
}

async fn drive_retire(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    decision: &HireDecision,
    approval: &ApprovedHire,
    agent: &str,
    now: impl Fn() -> i64,
) -> Result<Option<&'static str>, CoreStoreError> {
    if let Some(outcome) = local_retire_outcome(store, agent)? {
        return Ok(Some(outcome));
    }
    let key = decision.request_key();
    let mut attempts = decision.attempts;
    let mut read_only = decision.retire_read_only;
    let body = json!({"agent_id":agent,"request_key":key});
    if attempts > 0 {
        if let Some(intent) = store.agent_identity_relay_intent(&key)? {
            // A frozen relay intent must never redirect an approved disposal.
            if intent.op != OP_DISPOSE || intent.body != body {
                return Ok(Some("request_key_conflict"));
            }
            read_only |= intent.outcome_kind.as_deref() == Some("refusal");
        }
    }
    // If the process stopped before recording the last attempt's read, finish
    // that read before spending another attempt or sending another dispose.
    let reconcile_only =
        attempts >= HIRE_DECISION_MAX_ATTEMPTS || (attempts > 0 && decision.last_code.is_none());
    if !reconcile_only {
        match store.begin_hire_retire_attempt(decision, now())? {
            Ok(true) => attempts += 1,
            Ok(false) => return Ok(None),
            Err(code) => return Ok(Some(code)),
        }
        if !read_only {
            match dispatch_hire_retire(store, relay, body, approval).await {
                Ok(_) => return Ok(Some("retired")),
                Err(error) => read_only = error.upstream_code.is_some(),
            }
        }
    }
    let upstream = remote_agent_state(relay, agent).await;
    if !matches!(upstream, AgentState::Retired) {
        // A receipt may have arrived while either the dispose or read was in flight.
        if let Some(outcome) = local_retire_outcome(store, agent)? {
            return Ok(Some(outcome));
        }
    }
    let last = attempts >= HIRE_DECISION_MAX_ATTEMPTS;
    let outcome = match upstream {
        AgentState::Retired => Some("retired"),
        AgentState::Merged => Some("retire_target_merged"),
        AgentState::Live if read_only => Some("retire_needs_app"),
        AgentState::Live if last => Some("retire_incomplete"),
        AgentState::Unknown if last => Some("retire_outcome_unknown"),
        _ => None,
    };
    if outcome.is_none() {
        store.record_hire_decision_retry(
            &decision.ask_id,
            "retire_pending",
            Some(agent),
            read_only,
            now(),
        )?;
    }
    Ok(outcome)
}
