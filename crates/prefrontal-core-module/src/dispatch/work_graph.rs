mod campaign_waits_view;
use super::*;

pub(crate) mod rearm;

/// Does a work item exist? Used by the referential-integrity guards below.
/// (Read of a never-deleted row, so a check-then-write is race-free here:
/// no op removes a work item, so an id that exists now still exists at write.)
fn item_exists(store: &SharedStore, id: &str) -> Result<bool, OpError> {
    store
        .get_item(id)
        .map(|item| item.is_some())
        .map_err(|e| store_err(e.to_string()))
}

fn mutate_err(error: WorkGraphStoreError) -> OpError {
    // A store refusal travels inside a SQLite InvalidParameterName error, so
    // the raw text reads "storage backend: Invalid parameter name: <refusal>"
    // and every refusal below looked like a database failure to the caller
    // (a settlement generation conflict and a campaign-owned update both
    // arrived that way). The carrier is unwrapped before matching. A driver
    // failure is a store error whatever it mentions: decoding checks exact
    // markers only, so a busy or locked database naming the
    // work_dispatch_intent table comes back as a store failure, never as
    // a bad request.
    use prefrontal_core_store::StoreFailure;
    let error = match StoreFailure::decode(&error.0) {
        StoreFailure::Refusal(refusal) => WorkGraphStoreError(refusal.to_string()),
        StoreFailure::Backend => return store_err(error.to_string()),
        StoreFailure::Unmarked => error,
    };
    // Named refusals map by their exact refusal shape, never by matching
    // words in the message: a backend or busy fault that merely mentions
    // one of these words falls through to a store failure instead.
    match WorkGraphRefusal::decode(&error.0) {
        Some(WorkGraphRefusal::CampaignParentRequiresMint(_)) => OpError {
            detail: None,
            code: "campaign_parent_requires_mint",
            message: error.0,
            retry_after_ms: None,
        },
        Some(WorkGraphRefusal::UnexecutedDiscardRefused(_)) => OpError {
            detail: None,
            code: "unexecuted_discard_refused",
            message: error.0,
            retry_after_ms: None,
        },
        Some(refusal @ WorkGraphRefusal::ExecutionNotDelivering { .. }) => OpError {
            detail: None,
            code: refusal.reply_code(),
            message: error.0,
            retry_after_ms: None,
        },
        Some(_) => invalid(error.0),
        None => store_err(error.to_string()),
    }
}

/// The store tags a rearm refusal inside a SQLite error, so the raw text
/// reads "storage backend: Invalid parameter name: rearm_slice_refused:..."
/// to the caller, a database failure by every appearance. Each tag is
/// rendered as the refusal it is, ending with the item id the tests and
/// callers key on.
fn rearm_err(error: WorkGraphStoreError) -> OpError {
    use prefrontal_core_store::StoreFailure;
    // The tag search is carrier-aware and anchored: only a refusal whose
    // payload starts with the rearm tag parses as one. A driver failure
    // that merely mentioned the tag used to parse as a refusal here.
    let tagged: Option<String> = match StoreFailure::decode(&error.0) {
        StoreFailure::Refusal(refusal) => refusal
            .strip_prefix("rearm_slice_refused:")
            .map(str::to_owned),
        StoreFailure::Backend => return store_err(error.to_string()),
        StoreFailure::Unmarked => error
            .0
            .strip_prefix("rearm_slice_refused:")
            .map(str::to_owned),
    };
    let Some(tagged) = tagged else {
        return mutate_err(error);
    };
    if let Some((id, title)) = tagged
        .strip_prefix("cancelled_blocker:")
        .and_then(|blocker| serde_json::from_str::<(String, String)>(blocker).ok())
    {
        return OpError {
            code: "rearm_slice_refused",
            message: format!("This slice can't start yet, because a slice that it builds on is still cancelled: {title} ({id}). Bring that one back first with work(action=\"run\", id=\"{id}\"), then this one, if it didn't come back with it."),
            detail: Some(json!({"blockerId": id, "blockerTitle": title})),
            retry_after_ms: None,
        };
    }
    let (code, message) = if let Some(item) = tagged.strip_prefix("non_slice_item:") {
        (
            "rearm_slice_non_slice_item",
            format!("work(action=\"run\", id=\"{item}\") with no brief applies to a campaign slice; this item is not one: {item}"),
        )
    } else if let Some(campaign) = tagged.strip_prefix("campaign_closed:") {
        (
            "rearm_slice_campaign_closed",
            format!("Campaign {campaign} is closed and is not eligible for partial-close reopening. Only a campaign closed as partial can reopen by re-arming a cancelled slice. To change the plan instead, start a new campaign from a corrected draft with work(action=\"spec\", draft=\"<path>\"): a closed campaign can't be refired."),
        )
    } else if tagged == "not_owner" {
        (
            "rearm_slice_not_owner",
            "Only the campaign owner can re-arm a slice; ask that owner to run work(action=\"run\", id=<slice>), optionally with prompt or continue_from.".into(),
        )
    } else if let Some(rest) = tagged.strip_prefix("not_cancelled:") {
        let (status, item) = rest.split_once(':').unwrap_or(("unknown", rest));
        (
            "rearm_slice_refused",
            format!(
                "work(action=\"run\", id=\"{item}\") with no brief refused: the slice is {status}; rearm requires an owner-cancelled, strike-cancelled, infrastructure-failed or failed-execution slice. Inspect work show; pending slices dispatch when their dependencies are settled: {item}"
            ),
        )
    } else if tagged.starts_with("missing_idempotency_key") {
        (
            "rearm_slice_refused",
            "Campaign slice retry refused: an internal idempotency key is required".to_string(),
        )
    } else if tagged.starts_with("idempotency_key_belongs_to_another_item") {
        (
            "rearm_slice_refused",
            "Campaign slice retry refused: the internal idempotency key was already used for another item"
                .to_string(),
        )
    } else {
        (
            "rearm_slice_refused",
            format!("Campaign slice retry refused: {tagged}. Inspect work show; ask the campaign owner to settle completed outside work, or refire the campaign to track a successor."),
        )
    };
    OpError {
        detail: None,
        code,
        message,
        retry_after_ms: None,
    }
}

fn campaign_param(params: &Value) -> Option<String> {
    ["campaignID", "campaignId", "campaign_id"]
        .iter()
        .find_map(|key| opt_string_param(params, key))
}

fn alias_param(params: &Value) -> Option<String> {
    ["alias", "id", "workID", "workId", "work_id"]
        .iter()
        .find_map(|key| opt_string_param(params, key))
}

fn campaign_label(epic_title: &str) -> String {
    let first = epic_title
        .split_whitespace()
        .next()
        .unwrap_or("campaign")
        .trim_matches(|c: char| !c.is_ascii_alphanumeric());
    let slug = first
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .collect::<String>()
        .to_ascii_lowercase();
    if slug.is_empty() {
        "campaign".to_string()
    } else {
        slug
    }
}

pub(crate) fn resolve_alias_op(
    params: &Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
) -> Result<Value, OpError> {
    let Some(raw) = alias_param(params) else {
        return Ok(
            json!({ "workItemId": Value::Null, "candidates": [], "reason": "missing_alias" }),
        );
    };
    if raw.starts_with("wi_sk_") {
        return Err(OpError {
            detail: None,
            code: "not_found",
            message: format!("alias '{raw}' did not resolve"),
            retry_after_ms: None,
        });
    }
    if raw.starts_with("bg_") {
        let work_item_id = store
            .work_item_for_execution(&raw)
            .map_err(|error| store_err(error.to_string()))?;
        return work_item_id.map_or_else(
            || {
                Err(not_found(format!(
                    "unknown id {raw}: no work item owns this execution"
                )))
            },
            |work_item_id| {
                Ok(json!({
                    "workItemId": work_item_id,
                    "alias": raw,
                    "campaignLabel": Value::Null,
                }))
            },
        );
    }
    if prefrontal_core_module::work_run_state::is_work_item_id(&raw) {
        return Ok(json!({ "workItemId": raw, "alias": raw, "campaignLabel": Value::Null }));
    }
    let (label, role) = raw
        .split_once(':')
        .map_or((None, raw.as_str()), |(label, role)| {
            (Some(label.trim().to_ascii_lowercase()), role)
        });
    if role.is_empty() {
        return Err(OpError {
            detail: None,
            code: "invalid_request",
            message: "alias role is empty".into(),
            retry_after_ms: None,
        });
    }
    let directory = opt_string_param(params, "callerDirectory")
        .or_else(|| route_project_root.map(|path| path.to_string_lossy().into_owned()));
    let candidates = store
        .resolve_work_alias(
            role,
            campaign_param(params).as_deref(),
            directory.as_deref(),
        )
        .map_err(|e| store_err(e.to_string()))?;
    let mut selected: Vec<prefrontal_core_store::WorkAliasCandidate> = Vec::new();
    for candidate in candidates {
        let candidate_label = campaign_label(&candidate.epic_title);
        if label
            .as_deref()
            .is_none_or(|wanted| wanted == candidate_label)
        {
            if !selected
                .iter()
                .any(|row| row.campaign_id == candidate.campaign_id)
            {
                selected.push(candidate);
            }
        }
    }
    let candidate_labels = selected
        .iter()
        .map(|candidate| format!("{}:{}", campaign_label(&candidate.epic_title), role))
        .collect::<Vec<_>>();
    if selected.len() != 1 {
        if selected.is_empty() {
            return Err(OpError {
                detail: None,
                code: "not_found",
                message: format!("alias '{raw}' did not resolve"),
                retry_after_ms: None,
            });
        }
        return Err(OpError {
            detail: None,
            code: "ambiguous_alias",
            message: format!(
                "alias '{raw}' is ambiguous; candidates: {}",
                candidate_labels.join(", ")
            ),
            retry_after_ms: None,
        });
    }
    let candidate = &selected[0];
    Ok(json!({
        "workItemId": candidate.work_item_id,
        "alias": format!("{}:{}", campaign_label(&candidate.epic_title), role),
        "campaignID": candidate.campaign_id,
        "campaignLabel": campaign_label(&candidate.epic_title),
        "campaignRevision": candidate.campaign_revision,
    }))
}

fn not_found(message: String) -> OpError {
    OpError {
        detail: None,
        code: "not_found",
        message,
        retry_after_ms: None,
    }
}

/// A campaign's readiness facts in one read: the campaign line (phase, round, cap, epic)
/// and one row per item of its newest minted revision, terminal items included. Takes a
/// `ct_` id or a campaign-owned item id (or alias). A consult that has not minted a graph
/// yet reports only its consult phase and round, with no cap, no epic and no rows. An
/// unknown `ct_` is `not_found`; an item outside any campaign is `not_campaign_owned`.
pub(crate) fn campaign_view_op(
    params: &Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
) -> Result<Value, OpError> {
    campaign_view_for_id(
        campaign_view_id(params, store, route_project_root)?,
        store,
        None,
    )
}

pub(crate) async fn checked_campaign_view(
    params: &Value,
    manager: &crate::ManagerRuntime,
    route_project_root: Option<&Path>,
) -> Result<Value, OpError> {
    let store = &manager.store;
    let id = campaign_view_id(params, store, route_project_root)?;
    let consult = ConsultStore::get_consult(store.as_ref(), &id)
        .map_err(|error| store_err(error.to_string()))?;
    let folder = match consult
        .as_ref()
        .filter(|consult| consult.kind == prefrontal_core::consult::types::ConsultKind::Spec)
    {
        Some(consult) => Some(
            manager
                .campaign()
                .report_folder(manager.campaign_ports(), consult)
                .await
                .path,
        ),
        None => None,
    };
    campaign_view_for_id(id, store, folder.as_deref())
}

fn campaign_view_id(
    params: &Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
) -> Result<String, OpError> {
    let requested = ["id", "campaignID", "campaignId", "campaign_id"]
        .iter()
        .find_map(|key| opt_string_param(params, key))
        .ok_or_else(|| invalid("work.campaign_view requires id"))?;
    if requested.starts_with("ct_") {
        Ok(requested)
    } else {
        let resolved = resolve_alias_op(params, store, route_project_root)?;
        let item_id = resolved
            .get("workItemId")
            .and_then(Value::as_str)
            .ok_or_else(|| not_found(format!("work item {requested} was not found")))?;
        if !item_exists(store, item_id)? {
            return Err(not_found(format!("work item {item_id} was not found")));
        }
        store
            .work_item_campaign(item_id)
            .map_err(|e| store_err(e.to_string()))?
            .map(|(campaign_id, _, _)| campaign_id)
            .ok_or_else(|| OpError {
                detail: None,
                code: "not_campaign_owned",
                message: format!("work item {item_id} does not belong to a campaign"),
                retry_after_ms: None,
            })
    }
}

fn campaign_view_for_id(
    campaign_id: String,
    store: &SharedStore,
    task_outputs: Option<&Path>,
) -> Result<Value, OpError> {
    let snapshot = store
        .campaign_view_snapshot(&campaign_id)
        .map_err(|e| store_err(e.to_string()))?;
    let items = &snapshot.items;
    let record = CampaignStore::get_campaign(store.as_ref(), &campaign_id)
        .map_err(|e| store_err(e.to_string()))?;
    let fold_size = record
        .as_ref()
        .and_then(|record| prefrontal_campaign::spec::runtime::stored_spec_document(record).ok())
        .filter(|document| !document.sections.is_empty())
        .map(|document| prefrontal_campaign::spec::runtime::spec_fold_size_line(&document));
    let consult = ConsultStore::get_consult(store.as_ref(), &campaign_id)
        .map_err(|e| store_err(e.to_string()))?;
    // Resume clears this same durable hold only after the campaign can continue.
    let paused = store
        .is_consult_paused(&campaign_id)
        .map_err(|e| store_err(e.to_string()))?;
    let consult_snapshot = ConsultStore::get_consult_snapshot(store.as_ref(), &campaign_id)
        .map_err(|e| store_err(e.to_string()))?;
    let spend_switches = store
        .consult_spend_switches(&campaign_id)
        .map_err(|e| store_err(e.to_string()))?;
    let open_attempts = consult_snapshot
        .as_ref()
        .map(|snapshot| prefrontal_campaign::spec::spec_open_attempt_rows(&snapshot.attempts))
        .unwrap_or_else(|| json!([]));
    let last_refusal_reason = consult_snapshot
        .as_ref()
        .filter(|snapshot| {
            snapshot.consult.kind == prefrontal_core::consult::types::ConsultKind::Spec
        })
        .and_then(|snapshot| {
            prefrontal_core_module::llm_runner_consumer::provider_message::last_provider_refusal_reason(
                &snapshot.attempts,
            )
        });
    let withdrawn_rulings = prefrontal_campaign::spec::runtime::spec_ruling_withdrawal_view(
        store.as_ref(),
        &campaign_id,
    )
    .map_err(|e| store_err(e.message))?;
    let routing_hold = if consult
        .as_ref()
        .is_some_and(|consult| !consult.phase.is_terminal())
    {
        let raw = store
            .consult_routing_wait(&campaign_id)
            .map_err(|e| store_err(e.to_string()))?;
        prefrontal_base::routing_wait::RoutingWait::review_or_pin_hold_message(raw.as_deref())
    } else {
        None
    };
    if items.is_empty() {
        // Pre-mint: the consult carries the only phase and round there are.
        if let Some(consult) = consult.as_ref() {
            let mut view = json!({
                "campaign": {
                    "id": campaign_id,
                    "phase": consult.phase.token(),
                    "round": consult.round,
                    "cap": Value::Null,
                    "epicId": Value::Null,
                },
                "rows": [],
            });
            if !spend_switches.is_empty() {
                view["campaign"]["spendSwitches"] = json!(spend_switches);
            }
            if let Some(size) = fold_size.as_deref() {
                view["campaign"]["foldSizeLine"] = json!(size);
            }
            if paused {
                view["campaign"]["paused"] = json!(true);
            }
            if let Some(reason) = last_refusal_reason.as_deref() {
                view["campaign"]["lastRefusalReason"] = json!(reason);
            }
            if let Some(hold) = routing_hold.as_deref() {
                view["campaign"]["routingHold"] = json!(hold);
            }
            // A campaign that failed before mint has no rows to explain it;
            // the consult's terminal reason is the only account, and it is
            // stored in the same transaction that marks the consult failed.
            if consult.phase == prefrontal_core::consult::LifecyclePhase::Failed {
                if let Some(reason) = consult
                    .terminal_reason
                    .as_deref()
                    .filter(|reason| !reason.trim().is_empty())
                {
                    view["campaign"]["failureReason"] = json!(
                        prefrontal_core::failure_detail::render_failure_detail(reason)
                    );
                }
            }
            if open_attempts != json!([]) {
                view["openAttempts"] = open_attempts;
            }
            if withdrawn_rulings != json!([]) {
                view["campaign"]["withdrawnRulings"] = withdrawn_rulings;
            }
            if consult.kind == prefrontal_core::consult::types::ConsultKind::Spec {
                let prompt: Value =
                    serde_json::from_str(&consult.prompt_json).unwrap_or(Value::Null);
                let included: Vec<Value> =
                    serde_json::from_str::<Vec<Value>>(&consult.evidence_includes_json)
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|r| r["promptNamed"] != true && r["skipReason"].is_null())
                        .collect();
                let mut includes = json!({
                    "paths": included.iter().filter_map(|record| record["path"].as_str()).collect::<Vec<_>>(),
                    "totalBytes": included.iter().filter_map(|record| record.get("bytes").or_else(|| record.get("size")).and_then(Value::as_u64)).sum::<u64>(),
                    "source": prompt.get("evidenceIncludeSource").and_then(Value::as_str).unwrap_or("fire"),
                });
                prefrontal_core_module::athena_render::add_include_counts(
                    &consult.prompt_json,
                    &mut includes,
                );
                let rounds = store
                    .list_spec_rounds(&campaign_id)
                    .map_err(|e| store_err(e.to_string()))?;
                let pending_ask = store
                    .list_pending_owner_loop_asks()
                    .map_err(|e| store_err(e.to_string()))?
                    .into_iter()
                    .rfind(|ask| {
                        ask.asker_session_id == campaign_id
                            || ask.task_id.as_deref() == Some(&campaign_id)
                    });
                let mint_wait = prefrontal_campaign::spec::runtime::spec_owner_mint_wait(
                    store.as_ref(),
                    &campaign_id,
                )
                .map_err(store_err)?;
                if let Some(wait) = &mint_wait {
                    view["campaign"]["phase"] = json!(wait.phase);
                    view["campaign"]["waitsFor"] = json!(wait.line);
                    if let Some(round) = rounds.last() {
                        view["campaign"]["round"] = json!(round.round);
                    }
                } else if record
                    .as_ref()
                    .is_some_and(|record| record.is_escalation_parked())
                {
                    view["campaign"]["phase"] = json!("escalation_parked");
                    if let Some(round) = rounds.last() {
                        view["campaign"]["round"] = json!(round.round);
                    }
                }
                if let Some(record) = record.as_ref() {
                    if let Some(wait) =
                        prefrontal_core_module::campaign_waits::owner_park_wait(store, record)
                            .map_err(store_err)?
                            .filter(|wait| mint_wait.is_none() || wait.wall_question.is_some())
                    {
                        view["campaign"]["waitsFor"] = json!(wait.line(&campaign_id));
                    }
                }
                view["specDetail"] = json!({
                    "consultId": campaign_id,
                    "evidenceIncludes": includes,
                    "specFindingCounts": rounds.iter().map(|round| json!({"round": round.round, "counts": serde_json::from_str::<Value>(&round.finding_counts_json).unwrap_or(Value::Null)})).collect::<Vec<_>>(),
                    "pendingAsk": pending_ask.map(|ask| to_value(ask)).transpose()?,
                });
                campaign_waits_view::add_open_questions(&mut view, store, &campaign_id)?;
            }
            if let Some(artifacts) = campaign_review_artifacts(
                store,
                &campaign_id,
                record.as_ref(),
                Some(consult),
                task_outputs,
            )? {
                view["campaign"]["reviewArtifacts"] = json!(artifacts);
            }
            return Ok(view);
        }
        if record.is_none() {
            return Err(not_found(format!("no campaign {campaign_id}")));
        }
    }
    let mut campaign = match record.as_ref() {
        Some(record) => json!({
            "id": campaign_id,
            "phase": record.presented_phase_token(),
            "round": record.spec_rounds_ran(),
            "cap": record.spec_round_cap,
            "epicId": items
                .iter()
                .find(|entry| entry.item.item_type == WorkItemType::Epic)
                .map(|entry| entry.item.id.clone()),
        }),
        None => return Err(not_found(format!("no campaign {campaign_id}"))),
    };
    if let Some(size) = fold_size.as_deref() {
        campaign["foldSizeLine"] = json!(size);
    }
    if paused {
        campaign["paused"] = json!(true);
    }
    if let Some(reason) = last_refusal_reason.as_deref() {
        campaign["lastRefusalReason"] = json!(reason);
    }
    if let Some(hold) = routing_hold.as_deref() {
        campaign["routingHold"] = json!(hold);
    }
    if let Some(reason) = record
        .as_ref()
        .filter(|record| record.phase == prefrontal_core::campaign::types::CampaignPhase::Failed)
        .and_then(|record| record.terminal_outcome.as_deref())
        .filter(|reason| !reason.trim().is_empty())
    {
        campaign["failureReason"] = json!(prefrontal_core::failure_detail::render_failure_detail(
            reason
        ));
    }
    if withdrawn_rulings != json!([]) {
        campaign["withdrawnRulings"] = withdrawn_rulings;
    }
    if let Some(artifacts) = campaign_review_artifacts(
        store,
        &campaign_id,
        record.as_ref(),
        consult.as_ref(),
        task_outputs,
    )? {
        campaign["reviewArtifacts"] = json!(artifacts);
    }
    let new_project_wait = prefrontal_base::worktree::new_project::first_slice_wait(&campaign_id);
    let mut rows = Vec::with_capacity(snapshot.rows.len());
    for facts in &snapshot.rows {
        let item = &facts.item;
        let blocked_on = &facts.blocked_on;
        let newest_execution = match facts.newest_execution.as_ref() {
            Some((execution_id, task)) => {
                let mut execution = json!({
                    "id": execution_id,
                    "state": task
                        .as_ref()
                        .map_or("unbound", |task| task.public_state_token()),
                    "finalized": task.as_ref().is_some_and(|task| task.finalized_at.is_some()),
                });
                if let Some(task) = task.as_ref() {
                    prefrontal_core_module::add_execution_routing_facts(&mut execution, task);
                    if let Some(status) =
                        prefrontal_core_module::execution_idle_status(task, now_ms())
                    {
                        execution["idleStatus"] = json!(status);
                    }
                    if let Some(reason) = task
                        .progress_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                        .and_then(|progress| progress.pointer("/follow_up_failure/reason").cloned())
                    {
                        execution["followUpFailure"] = reason;
                    }
                }
                execution
            }
            None => Value::Null,
        };
        let mut row = json!({
            "id": item.id,
            "title": item.title,
            "status": item.status.as_str(),
            "legacyParentOnly": facts.legacy_parent_only,
            "strikeCancelled": facts.strike_cancelled,
            "infrastructureFailed": facts.infrastructure_failed,
            "failedExecutionRearmable": facts.failed_execution_rearmable,
            "blockedOn": blocked_on,
            "newestExecution": newest_execution,
        });
        // Keep dependency, execution and owner-verification waits distinct from
        // slices held only by the campaign's pause or by a new project's first slice.
        if item.item_type == WorkItemType::Task
            && item.status == WorkItemStatus::Open
            && !facts.legacy_parent_only
            && !facts.infrastructure_failed
            && !facts.failed_execution_rearmable
            && facts.newest_execution.is_none()
            && facts.verification.is_none()
            && blocked_on.is_empty()
        {
            if paused {
                row["campaignPaused"] = json!(true);
            } else if let Some(first) = new_project_wait
                .as_ref()
                .filter(|first| !item.id.ends_with(&format!(":{first}")))
            {
                row["newProjectWait"] = json!(first);
            }
        }
        if item.status == WorkItemStatus::Done {
            if let Some(settlement) = facts.settlement.as_ref() {
                if settlement.unscored {
                    row["settledDelivery"] = json!({
                        "unscored": true,
                        "mergedRef": settlement.resolved_merged_ref,
                        "notes": settlement.notes,
                    });
                }
            }
        }
        rows.push(row);
        if blocked_on.is_empty() && item.status == WorkItemStatus::Open {
            if let Some(leaf) = facts.verification.as_ref() {
                rows.last_mut().unwrap()["verification"] = json!(leaf.waiting_message());
            }
        }
    }
    let mut view = json!({ "campaign": campaign, "rows": rows });
    if !spend_switches.is_empty() {
        view["campaign"]["spendSwitches"] = json!(spend_switches);
    }
    if let Some(snapshot) = consult_snapshot
        .as_ref()
        .filter(|s| s.consult.kind == prefrontal_core::consult::types::ConsultKind::Spec)
    {
        view["spend"] =
            prefrontal_campaign::spec::spend::campaign_spend(store, snapshot).map_err(store_err)?;
    }
    if open_attempts != json!([]) {
        view["openAttempts"] = open_attempts;
    }
    campaign_waits_view::add_waits(&mut view, store, &campaign_id, items)?;
    Ok(view)
}

fn campaign_review_artifacts(
    store: &SharedStore,
    campaign_id: &str,
    campaign: Option<&prefrontal_core::campaign::types::CampaignRecord>,
    consult: Option<&prefrontal_core::consult::types::ConsultRecord>,
    task_outputs: Option<&Path>,
) -> Result<Option<Vec<String>>, OpError> {
    if consult
        .is_some_and(|consult| consult.kind != prefrontal_core::consult::types::ConsultKind::Spec)
    {
        return Ok(None);
    }
    let pending_owner_ask = AskStore::get_active_for_task(store.as_ref(), campaign_id)
        .map_err(|error| store_err(error.to_string()))?;
    let escalation_parked = campaign
        .is_some_and(prefrontal_core::campaign::types::CampaignRecord::is_escalation_parked);
    // Exclude escalation-parked campaigns from `holding_reason` so they enable review
    // artifacts only through `escalation_parked`. Otherwise the holding reason would
    // also enable them and hide a broken escalation check.
    let holding_reason =
        campaign.is_some_and(|record| record.holding_reason.is_some()) && !escalation_parked;
    let needs_review_artifacts = campaign_review_artifacts_enabled(
        campaign.map(|record| record.phase),
        consult.map(|record| record.phase),
        escalation_parked,
        holding_reason,
        pending_owner_ask.is_some(),
    );
    let (Some(consult), Some(task_outputs)) = (consult, task_outputs) else {
        return Ok(needs_review_artifacts.then(Vec::new));
    };

    // Spec reports use the caller's project task-output directory, with a
    // campaign-specific subdirectory for owner-loop and fold artifacts.
    let campaign_outputs = task_outputs.join(format!("consult-{campaign_id}"));
    let mut paths = Vec::new();
    let mut seen = HashSet::new();
    let mut add_existing = |candidate: &Path| {
        let Ok(path) = candidate.canonicalize() else {
            return;
        };
        if path.is_file() && seen.insert(path.clone()) {
            paths.push(path.to_string_lossy().into_owned());
        }
    };

    if let Some((round, document_json)) = store
        .latest_spec_round_fold(campaign_id)
        .map_err(|error| store_err(error.to_string()))?
    {
        use prefrontal_campaign::spec::runtime::{publish_spec_round_fold, spec_round_fold_path};
        let path = spec_round_fold_path(&campaign_outputs, round);
        if !path.is_file() {
            let result = serde_json::from_str::<prefrontal_core::campaign::spec::SpecDocument>(
                &document_json,
            )
            .map_err(std::io::Error::other)
            .and_then(|document| {
                publish_spec_round_fold(&campaign_outputs, campaign_id, round, &document)
            });
            if let Err(error) = result {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: work show could not write the stored merged spec to {}; the merge is still stored in the campaign, and the next work show tries again: {error}",
                    path.display(),
                );
            }
        }
        add_existing(&path);
    }
    if !needs_review_artifacts {
        return Ok((!paths.is_empty()).then_some(paths));
    }

    use prefrontal_campaign::spec::runtime::{
        latest_owner_loop_reports, owner_loop_fold_sections_path,
    };
    for report in latest_owner_loop_reports(&campaign_outputs) {
        // Rejected slice-plan details are included in this report by the
        // writer; print the path only once when it serves both purposes.
        add_existing(&report);
        add_existing(&owner_loop_fold_sections_path(&report));
    }

    for candidate in [
        campaign_outputs.join("fold-candidate-over-budget.md"),
        campaign_outputs.join("ruling-application.md"),
        task_outputs.join(format!("consult-{campaign_id}.md")),
    ] {
        add_existing(&candidate);
    }

    if let Some(draft) = campaign
        .and_then(|record| record.spec_draft_path.as_deref())
        .filter(|_| {
            task_outputs != prefrontal_campaign::consult::runtime::default_task_output_directory()
        })
    {
        let draft = PathBuf::from(draft);
        let draft = if draft.is_absolute() {
            draft
        } else {
            PathBuf::from(&consult.caller_directory).join(draft)
        };
        add_existing(&draft);
    }
    Ok(Some(paths))
}

fn campaign_review_artifacts_enabled(
    campaign_phase: Option<prefrontal_core::campaign::types::CampaignPhase>,
    consult_phase: Option<prefrontal_core::consult::transitions::LifecyclePhase>,
    escalation_parked: bool,
    holding_reason: bool,
    pending_owner_ask: bool,
) -> bool {
    // Owner-answerable spec decisions happen at synthesize, mint, and merge
    // boundaries; fanout is an escalation only when its typed holding marker
    // says so. SpecRefireParkAsk::parks maps SlicePlanAbsent to Synthesize,
    // FindingDetail to Mint, MergeExhausted to Merge, and RulingApplication
    // `CampaignRecord::is_escalation_parked`/`presented_phase_token` in that
    // file map Fanout + SpecHoldingReason::EscalationParked to `escalation_parked`.
    // The matching LifecyclePhase variants are defined in
    // crates/prefrontal-core/src/consult/transitions.rs.
    let owner_decision_phase = matches!(
        campaign_phase,
        Some(
            prefrontal_core::campaign::types::CampaignPhase::Synthesize
                | prefrontal_core::campaign::types::CampaignPhase::Mint
                | prefrontal_core::campaign::types::CampaignPhase::Merge
        )
    ) || matches!(
        consult_phase,
        Some(
            prefrontal_core::consult::transitions::LifecyclePhase::Synthesize
                | prefrontal_core::consult::transitions::LifecyclePhase::Mint
                | prefrontal_core::consult::transitions::LifecyclePhase::Merge
        )
    );
    // A known owner-decision boundary needs its owner ask; asks in another
    // phase still count as an explicit wait instead of relying on phase text.
    escalation_parked || owner_decision_phase || holding_reason || pending_owner_ask
}

pub(crate) fn create(
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
) -> Result<Value, OpError> {
    // Validate a run's brief before creating its graph item, so an invalid
    // brief does not leave an item behind when launch rejects it.
    if let Some(brief) = params.get("briefValidation") {
        route_checkout::validate_create_brief(brief, route_project_root, store)?;
    }
    let mut input: CreateWorkItemInput = decode(params, "work.create")?;
    input.origin_directory = route_project_root.map(|root| root.to_string_lossy().into_owned());
    // A declared parent must exist. Reject a missing parent as invalid_request,
    // since retrying the same request won't fix the parent id.
    if let Some(parent) = &input.parent_id {
        if !item_exists(store, parent)? {
            return Err(invalid(format!("unknown parent_id {parent}")));
        }
    }
    to_value(store.create_item(&input).map_err(mutate_err)?)
}

pub(crate) fn get(params: Value, store: &SharedStore) -> Result<Value, OpError> {
    let id = string_param(&params, "id")?;
    let item = store.get_item(&id).map_err(|e| store_err(e.to_string()))?;
    let mut value = to_value(&item)?;
    if value.is_object() {
        if let Some(blocker) = item.as_ref().and_then(|item| item.cancelled_blocker_id()) {
            let title = store
                .get_item(blocker)
                .map_err(|error| store_err(error.to_string()))?
                .map_or_else(|| blocker.to_owned(), |item| item.title);
            value["cancellationReason"] = json!(format!(
                "Cancelled, because a slice that it builds on is cancelled: {title}. It comes back together with that one."
            ));
        }
        let refusals = store.work_policy_refusals(&id).map_err(store_err)?;
        value["excludedRouteKeys"] = json!(refusals
            .iter()
            .map(|refusal| &refusal.provider)
            .collect::<Vec<_>>());
    }
    Ok(value)
}

pub(crate) fn set_status(params: Value, store: &SharedStore) -> Result<Value, OpError> {
    let id = string_param(&params, "id")?;
    if params["unexecutedOnly"] != true || params["status"] != "cancelled" {
        return Err(invalid("unexecutedOnly requires cancelled status"));
    }
    store
        .discard_unexecuted_work_item(
            &id,
            &opt_string_param(&params, "notes").unwrap_or_else(|| "discarded (not wanted)".into()),
        )
        .map_err(mutate_err)?;
    Ok(json!({ "ok": true }))
}

pub(crate) fn cancel_campaign_item(params: Value, store: &SharedStore) -> Result<Value, OpError> {
    let item_id = string_param(&params, "itemID")?;
    let outcome = store
        .cancel_campaign_item_closure(&item_id)
        .map_err(mutate_err)?;
    // `cancelled` names the members this call cancelled; `alreadyTerminal` names
    // the rest of the same closure, already done or cancelled, whose workers a
    // caller may still need to stop.
    let none_cancelled = outcome.cancelled.is_empty();
    let mut reply = json!({
        "ok": true,
        "cancelled": outcome.cancelled,
        "alreadyTerminal": outcome.already_terminal,
    });
    if none_cancelled {
        reply["transition"] = json!("noop_already_terminal");
    }
    if !outcome.recoverable_downstream_slices.is_empty() {
        reply["recoverableDownstreamSlices"] = json!(outcome.recoverable_downstream_slices);
    }
    Ok(reply)
}

pub(crate) fn stamp_merged(params: Value, store: &SharedStore) -> Result<Value, OpError> {
    let input: prefrontal_core::work_graph::types::StampMergedInput =
        decode(params, "work.stamp_merged")?;
    store.stamp_merged(&input).map_err(mutate_err)?;
    Ok(json!({ "ok": true }))
}

pub(crate) fn executions(params: Value, store: &SharedStore) -> Result<Value, OpError> {
    let work_item_id = string_param(&params, "workItemID")?;
    to_value(
        store
            .executions(&work_item_id)
            .map_err(|e| store_err(e.to_string()))?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_here(params: Value, store: &SharedStore) -> Result<Value, OpError> {
        create(params, store, None)
    }
    fn resolve_alias_here(params: &Value, store: &SharedStore) -> Result<Value, OpError> {
        resolve_alias_op(params, store, None)
    }

    fn campaign_view_here(params: &Value, store: &SharedStore) -> Result<Value, OpError> {
        campaign_view_op(params, store, None)
    }

    fn rearm_without_slots(params: Value, store: &SharedStore) -> Result<Value, OpError> {
        rearm::rearm_slice(params, store, None, &Default::default())
    }

    mod campaign_view_artifacts;
    mod campaign_view_batch;
    mod campaign_view_spend;
    mod rearm_race_tests;
    mod rearm_slice_tests;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use prefrontal_core_store::dev_descriptor;
    use std::sync::Arc;

    fn temp_path(name: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        prefrontal_test_support::scratch_root().join(format!(
            "alfonso-dispatch-work-{}-{nanos}-{name}",
            std::process::id()
        ))
    }

    fn fresh_store(name: &str) -> SharedStore {
        fresh_store_with_path(name).0
    }

    fn fresh_store_with_path(name: &str) -> (SharedStore, std::path::PathBuf) {
        let path = temp_path(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let module_id = format!("alfonso-dispatch-work-test-{}-{name}", std::process::id());
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
                module_id.as_str(),
                path.to_string_lossy().to_string(),
            ))
            .unwrap(),
        );
        (store, path)
    }

    include!("../work_create_root_tests.rs");

    #[test]
    fn work_run_brief_refs_mint_items_but_invalid_base_refuses() {
        let store = fresh_store("brief-refusal.db");
        let root = temp_path("brief-repo");
        std::fs::create_dir_all(&root).unwrap();
        let git = |args: &[&str]| {
            assert!(std::process::Command::new("git")
                .arg("-C")
                .arg(&root)
                .args(args)
                .output()
                .unwrap()
                .status
                .success());
        };
        git(&["init"]);
        git(&[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "--allow-empty",
            "-m",
            "base",
        ]);
        for explicit_root in [false, true] {
            for prompt in ["Read `git show missing-revision:src/lib.rs`"] {
                let mut brief = json!({"base":"HEAD", "prompt":prompt});
                if explicit_root {
                    brief["root"] = json!(root);
                }
                let params =
                    json!({"type":"task", "title":"advisory ref launch", "briefValidation":brief});
                create(params, &store, Some(&root)).unwrap();
                let item_count = store.list_items(None).unwrap().len();
                let params = json!({"type":"task", "title":"invalid base launch", "briefValidation":{"base":"missing-base", "prompt":prompt}});
                let err = create(params, &store, Some(&root)).unwrap_err();
                assert_eq!(err.code, "brief_references_missing");
                assert_eq!(store.list_items(None).unwrap().len(), item_count);
            }
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn refused_launch_item_uses_route_project_not_target_or_supplied_origin() {
        let store = fresh_store("refused-launch-origin.db");
        let item = create(
            json!({
                "type":"task", "title":"refused launch", "createdBy":"head",
                "originDirectory":"/spoofed", "runDefaults":{"root":"/target", "iq":72},
            }),
            &store,
            Some(Path::new("/caller")),
        )
        .unwrap();
        let id = item["id"].as_str().unwrap();
        assert!(store.work_item_belongs_to_directory(id, "/caller").unwrap());
        for foreign in ["/spoofed", "/target", "/sibling"] {
            assert!(!store.work_item_belongs_to_directory(id, foreign).unwrap());
        }
        assert!(store.executions(id).unwrap().is_empty());
    }

    #[test]
    fn work_create_without_route_project_ignores_supplied_origin() {
        let (store, path) = fresh_store_with_path("unscoped-origin.db");
        let item = create(
            json!({"type":"task", "title":"unscoped item", "originDirectory":"/spoofed"}),
            &store,
            None,
        )
        .unwrap();
        let id = item["id"].as_str().unwrap();
        let origin: Option<String> = rusqlite::Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT origin_directory FROM work_items WHERE id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            origin, None,
            "an unscoped request cannot author project provenance"
        );
        assert!(!store
            .work_item_belongs_to_directory(id, "/spoofed")
            .unwrap());
        assert!(store.executions(id).unwrap().is_empty());
    }

    #[test]
    fn new_work_projections_are_versioned_and_full_ids_pass_through() {
        let store = fresh_store("work-projections.db");
        let resolved = resolve_alias_here(&json!({"alias":"wi:ct_demo:1:s2"}), &store).unwrap();
        assert_eq!(resolved["workItemId"], json!("wi:ct_demo:1:s2"));
        let reserved =
            resolve_alias_here(&json!({"alias":"wi_sk_bg_research"}), &store).unwrap_err();
        assert_eq!(reserved.code, "not_found");
    }

    #[test]
    fn work_alias_resolution_maps_execution_ids_to_campaign_slice_items() {
        // A short campaign id and the UUID-shaped one live campaigns use.
        for (db, slice_id) in [
            (
                "work-execution-aliases.db",
                "wi:ct_demo:2:s1-wire-and-codemode-profile",
            ),
            (
                "campaign-slice-id-resolution.db",
                "wi:ct_00000000-0000-4000-8000-00000000011e:2:s1-wire-and-codemode-profile",
            ),
        ] {
            let store = fresh_store(db);
            create_here(
                json!({"id":slice_id,"type":"task","title":"Wire and codemode profile"}),
                &store,
            )
            .unwrap();
            record_linked_task(&store, slice_id, "bg_execution", "completed");
            record_linked_task(&store, slice_id, "bg_dispatch_live", "running");

            let slice = resolve_alias_here(&json!({"id":slice_id}), &store).unwrap();
            assert_eq!(slice["workItemId"], json!(slice_id));
            for execution_id in ["bg_execution", "bg_dispatch_live"] {
                let execution = resolve_alias_here(&json!({"id":execution_id}), &store).unwrap();
                assert_eq!(execution["workItemId"], slice["workItemId"]);
            }
            let mut executions: Vec<String> = serde_json::from_value(
                executions(json!({"workItemID":slice["workItemId"]}), &store).unwrap(),
            )
            .unwrap();
            executions.sort();
            assert_eq!(executions, vec!["bg_dispatch_live", "bg_execution"]);

            let unknown =
                resolve_alias_here(&json!({"id":"bg_dispatch_missing"}), &store).unwrap_err();
            assert_eq!(unknown.code, "not_found");
            assert_eq!(
                unknown.message,
                "unknown id bg_dispatch_missing: no work item owns this execution"
            );
        }
    }

    mod campaign_wall_waits_tests;
    mod delivery_snapshot_tests;

    // Store refusals ride inside a SQLite InvalidParameterName error; the
    // work surface strips that carrier so a campaign-owned status update
    // reads as the refusal it is, not as a storage failure.
    #[test]
    fn a_campaign_owned_update_refusal_is_not_a_storage_error() {
        let store = fresh_store("work-campaign-owned.db");
        let campaign_id = "ct_00000000-0000-4000-8000-000000000102";
        let minted = mint_graph_fixture(
            &store,
            &prefrontal_core::work_graph::types::MintGraphInput {
                campaign_id: campaign_id.into(),
                revision: 1,
                rigor: prefrontal_core::work_graph::types::RigorLevel::R1,
                epic_title: "Owned contract".into(),
                spec_document_ref: "draft.md".into(),
                slices: vec![prefrontal_core::work_graph::types::MintSliceInput {
                    title: "Slice".into(),
                    acceptance_criteria: vec!["ready".into()],
                    dependencies: vec![],
                    file_fence: vec![],
                    description: None,
                }],
            },
        );
        let slice = minted
            .item_ids
            .iter()
            .find(|id| id.ends_with(":s1"))
            .unwrap();
        let error = mutate_err(store.set_status(slice, WorkItemStatus::Done).unwrap_err());
        assert_eq!(error.code, "invalid_request");
        assert!(
            error.message.starts_with("campaign_owned:"),
            "{}",
            error.message
        );
        assert!(
            !error.message.contains("Invalid parameter name")
                && !error.message.contains("storage backend"),
            "{}",
            error.message
        );
    }

    #[test]
    fn a_database_failure_naming_the_dispatch_table_is_a_store_error() {
        let (store, path) = fresh_store_with_path("work-backend-dispatch-table.db");
        // A real driver failure whose text mentions work_dispatch_intent:
        // the table is gone underneath the running store.
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("DROP TABLE work_dispatch_intent")
            .unwrap();
        let error = mutate_err(store.mark_dispatch_launched("wdi_missing").unwrap_err());
        assert_eq!(
            (error.code, error.message.as_str()),
            (
                "store_error",
                "work-graph store: prefrontal store: storage backend: no such table: work_dispatch_intent"
            )
        );
    }

    #[test]
    fn work_graph_refusals_keep_their_wire_code_and_text() {
        let store = fresh_store("work-refusal-wire-codes.db");
        // The carrier exactly as a refusal raised inside a store transaction
        // reaches this surface, taken from a real refusal.
        let probe = "unknown dispatch intent wdi_probe";
        let real = store.mark_dispatch_launched("wdi_probe").unwrap_err().0;
        let carrier = real
            .strip_suffix(probe)
            .unwrap_or_else(|| panic!("unexpected refusal rendering: {real}"))
            .to_string();
        assert!(carrier.contains("Invalid parameter name: "), "{carrier}");
        let cases: &[(&str, &str, &str)] = &[
            (
                "campaign_parent_requires_mint: ct_x",
                "campaign_parent_requires_mint",
                "campaign_parent_requires_mint: ct_x",
            ),
            (
                "unexecuted_discard_refused: wi_x",
                "unexecuted_discard_refused",
                "unexecuted_discard_refused: wi_x",
            ),
            ("dependency cycle", "invalid_request", "dependency cycle"),
            (
                "unknown work item wi_x",
                "invalid_request",
                "unknown work item wi_x",
            ),
            (
                "unknown background task bg_x",
                "invalid_request",
                "unknown background task bg_x",
            ),
            (
                "campaign_owned: wi_x",
                "invalid_request",
                "campaign_owned: wi_x",
            ),
            (
                "settlement execution generation conflict for wi_x",
                "invalid_request",
                "settlement execution generation conflict for wi_x",
            ),
            (
                "mint payload corruption for ct_x revision 1",
                "invalid_request",
                "mint payload corruption for ct_x revision 1",
            ),
            (
                "requires_merged_ref:wi_x",
                "invalid_request",
                "requires_merged_ref:wi_x",
            ),
            (
                "envelope_exhausted",
                "invalid_request",
                "envelope_exhausted",
            ),
            (
                "unknown dispatch intent wdi_x",
                "invalid_request",
                "unknown dispatch intent wdi_x",
            ),
            (
                "invalid mint graph header",
                "invalid_request",
                "invalid mint graph header",
            ),
            (
                "invalid campaign id for work identity",
                "invalid_request",
                "invalid campaign id for work identity",
            ),
            (
                "slice 1 requires a title and acceptance criteria",
                "invalid_request",
                "slice 1 requires a title and acceptance criteria",
            ),
            (
                "pending dispatch intent wdi_x is unavailable",
                "invalid_request",
                "pending dispatch intent wdi_x is unavailable",
            ),
            (
                "dispatch payload corruption for wdi_x",
                "invalid_request",
                "dispatch payload corruption for wdi_x",
            ),
            (
                "dispatch payload task id differs from wdi_x",
                "invalid_request",
                "dispatch payload task id differs from wdi_x",
            ),
            (
                "dispatch item is not ready: wi_x",
                "invalid_request",
                "dispatch item is not ready: wi_x",
            ),
            (
                "dispatch requires a campaign-owned task wi_x",
                "invalid_request",
                "dispatch requires a campaign-owned task wi_x",
            ),
            (
                "dispatch revision mismatch",
                "invalid_request",
                "dispatch revision mismatch",
            ),
            (
                "dispatch ordinal must be between 1 and 3",
                "invalid_request",
                "dispatch ordinal must be between 1 and 3",
            ),
            (
                "missing preceding dispatch attempt for wdi_x",
                "invalid_request",
                "missing preceding dispatch attempt for wdi_x",
            ),
            (
                "preceding dispatch attempt is not failed for wdi_x",
                "invalid_request",
                "preceding dispatch attempt is not failed for wdi_x",
            ),
            (
                "invalid work dispatch state bad",
                "invalid_request",
                "invalid work dispatch state bad",
            ),
            (
                "dispatch check rearm era changed",
                "invalid_request",
                "dispatch check rearm era changed",
            ),
            (
                "dispatch check changed before refresh",
                "invalid_request",
                "dispatch check changed before refresh",
            ),
            (
                "dispatch check reask lost the unmatched answer",
                "invalid_request",
                "dispatch check reask lost the unmatched answer",
            ),
            (
                "invalid dispatch check reask identity",
                "invalid_request",
                "invalid dispatch check reask identity",
            ),
            (
                "dispatch item has no epic parent: wi_x",
                "invalid_request",
                "dispatch item has no epic parent: wi_x",
            ),
            (
                "stamp_merged refused wi_x: not a campaign verifier leaf (unknown id or requires_merged_ref=0)",
                "invalid_request",
                "stamp_merged refused wi_x: not a campaign verifier leaf (unknown id or requires_merged_ref=0)",
            ),
            // A failure that merely mentions a refusal word is not a
            // refusal: the rearm-refusal tag in the first case appears
            // inside an error message, and the backend text in the second
            // names a dispatch-family word. Both stay store failures.
            (
                "rearm_slice_refused:not_cancelled:open:wi_x",
                "store_error",
                "work-graph store: rearm_slice_refused:not_cancelled:open:wi_x",
            ),
            (
                "merged ref must not be empty",
                "store_error",
                "work-graph store: merged ref must not be empty",
            ),
        ];
        for (refusal, code, message) in cases {
            // Refusals reach this surface both carried out of a transaction
            // and constructed directly by the store; both keep one answer.
            for raw in [format!("{carrier}{refusal}"), refusal.to_string()] {
                let error = mutate_err(WorkGraphStoreError(raw.clone()));
                assert_eq!(
                    (error.code, error.message.as_str()),
                    (*code, *message),
                    "{raw}"
                );
            }
        }
    }

    #[test]
    fn cancelled_rearm_prerequisite_is_carried_as_structured_detail() {
        let error = rearm_err(WorkGraphStoreError(format!(
            "rearm_slice_refused:cancelled_blocker:{}",
            json!(["wi:ct_example:4:s1", "Task: revise the report"]),
        )));
        assert_eq!(error.code, "rearm_slice_refused");
        assert_eq!(
            error.detail,
            Some(json!({
                "blockerId": "wi:ct_example:4:s1",
                "blockerTitle": "Task: revise the report",
            }))
        );
    }

    #[test]
    fn busy_store_faults_naming_dispatch_are_store_errors_not_bad_requests() {
        // A store fault that names the dispatch table but carries no
        // refusal shape and no backend marker (a breaker-path busy or
        // locked database, or a missing table): exact-shape decoding
        // leaves it a store failure instead of misreading the word
        // "dispatch" as a bad request.
        use prefrontal_core_store::{CoreStoreError, CoreStoreErrorKind};
        for (kind, driver) in [
            (
                CoreStoreErrorKind::Busy,
                "database is locked: work_dispatch_intent",
            ),
            (
                CoreStoreErrorKind::Backend,
                "no such table: work_dispatch_intent",
            ),
        ] {
            let fault = CoreStoreError::with_kind(driver.into(), kind);
            // `err` renders every kind the same way, so this is exactly
            // what the store hands this surface for such a fault.
            let raw = WorkGraphStoreError(fault.to_string());
            let message = format!("work-graph store: {fault}");
            for error in [
                mutate_err(WorkGraphStoreError(raw.0.clone())),
                rearm_err(raw),
            ] {
                assert_eq!(error.code, "store_error", "{fault}");
                assert_eq!(error.message, message, "{fault}");
            }
        }
    }

    #[test]
    fn repeated_campaign_item_cancel_reports_terminal_noop() {
        let store = fresh_store("work-cancel-noop.db");
        let campaign_id = "ct_00000000-0000-4000-8000-000000000102";
        let minted = mint_graph_fixture(
            &store,
            &prefrontal_core::work_graph::types::MintGraphInput {
                campaign_id: campaign_id.into(),
                revision: 1,
                rigor: prefrontal_core::work_graph::types::RigorLevel::R1,
                epic_title: "Cancel honesty".into(),
                spec_document_ref: "draft.md".into(),
                slices: vec![prefrontal_core::work_graph::types::MintSliceInput {
                    title: "Slice".into(),
                    acceptance_criteria: vec!["ready".into()],
                    dependencies: vec![],
                    file_fence: vec![],
                    description: None,
                }],
            },
        );
        store.cancel_campaign_item(&minted.epic_id).unwrap();

        let reply = cancel_campaign_item(json!({ "itemID": minted.epic_id }), &store).unwrap();

        assert_eq!(reply["ok"], json!(true));
        assert_eq!(reply["cancelled"], json!([]));
        assert_eq!(reply["transition"], json!("noop_already_terminal"));
        // The repeat still names every member of the closure, now already terminal.
        let already = reply["alreadyTerminal"].as_array().unwrap();
        assert!(already.contains(&json!(minted.epic_id)), "{reply}");
        assert!(already.len() >= 2, "{reply}");
    }

    fn mint_graph_fixture(
        store: &SharedStore,
        input: &prefrontal_core::work_graph::types::MintGraphInput,
    ) -> prefrontal_core::work_graph::types::MintGraphResult {
        if CampaignStore::get_campaign(store.as_ref(), &input.campaign_id)
            .unwrap()
            .is_some()
        {
            prefrontal_core_store::work_graph_fixtures::spec_test::record_fold_and_mint(
                store,
                &input.campaign_id,
                now_ms(),
            )
            .unwrap();
        }
        store.mint_graph(input).unwrap()
    }

    fn mint_two_slice_campaign(
        store: &SharedStore,
        campaign_id: &str,
    ) -> prefrontal_core::work_graph::types::MintGraphResult {
        let slice = |title: &str, dependencies: Vec<usize>| {
            prefrontal_core::work_graph::types::MintSliceInput {
                title: title.into(),
                acceptance_criteria: vec!["ready".into()],
                dependencies,
                file_fence: vec![],
                description: None,
            }
        };
        mint_graph_fixture(
            &store,
            &prefrontal_core::work_graph::types::MintGraphInput {
                campaign_id: campaign_id.into(),
                revision: 1,
                rigor: prefrontal_core::work_graph::types::RigorLevel::R1,
                epic_title: "Readiness view".into(),
                spec_document_ref: "draft.md".into(),
                slices: vec![slice("first", vec![]), slice("second", vec![1])],
            },
        )
    }

    fn campaign_input(
        campaign_id: &str,
    ) -> prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
        prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
campaign_id: campaign_id.to_string(),
caller_kind: "primary".to_string(),
caller_session: Some("parent".to_string()),
caller_directory: "/tmp".to_string(),
prompt_json: "{}".to_string(),
resolved_scope_json: "{}".to_string(),
roster_json: "[]".to_string(),
selection_mode: "roster".to_string(),
effective_config_json: Some(serde_json::json!({"maxPanelSize":5,"iqFloor":{"audit":70.0,"designReview":70.0,"diagnose":80.0,"evaluate":60.0,"explain":50.0},"proMemberMaxPackageTokens":12000,"gather":{"maxPackageTokens":{"audit":48000,"designReview":40000,"diagnose":32000,"evaluate":24000,"explain":12000},"maxSteps":80}}).to_string()),
available_models_json: "[]".to_string(),
exclude_route_keys_json: "[]".to_string(),
subscription_keys_json: "[]".to_string(),
caller_provider_id: "provider".to_string(),
panel_context: None,
caller_harness: None,
caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot {
                origin_dir: "/tmp".to_string(),
                project_id: "fixture-project".into(),
                provisional: false,
                provisional_since: None,
            }),
}
    }

    fn record_linked_task(store: &SharedStore, item_id: &str, task_id: &str, state: &str) {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    task_state: Some(state.into()),
                    status_snapshot: state.into(),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        store.link_execution(item_id, task_id).unwrap();
    }
    #[test]
    fn campaign_view_store_reads_do_not_scale_with_items() {
        let store = fresh_store("work-campaign-read-count.db");
        let mut counts = Vec::new();
        for slice_count in [2, 32] {
            let campaign_id = format!("ct_read_count_{slice_count}");
            mint_graph_fixture(
                &store,
                &prefrontal_core::work_graph::types::MintGraphInput {
                    campaign_id: campaign_id.clone(),
                    revision: 1,
                    rigor: prefrontal_core::work_graph::types::RigorLevel::R2,
                    epic_title: "Read count".into(),
                    spec_document_ref: "draft.md".into(),
                    slices: (0..slice_count)
                        .map(|index| prefrontal_core::work_graph::types::MintSliceInput {
                            title: format!("slice {index}"),
                            acceptance_criteria: vec!["ready".into()],
                            dependencies: if index == 0 { vec![] } else { vec![index] },
                            file_fence: vec![],
                            description: None,
                        })
                        .collect(),
                },
            );
            prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(
                store.as_ref(),
                &campaign_input(&campaign_id),
                now_ms(),
            )
            .unwrap();
            let before = store.connection_access_call_count();
            let view = campaign_view_here(&json!({"id": campaign_id}), &store).unwrap();
            let batched_reads = store.connection_access_call_count() - before;
            let before = store.connection_access_call_count();
            assert_eq!(
                view["rows"],
                campaign_view_batch::legacy_campaign_rows(&store, &campaign_id)
            );
            let legacy_reads = store.connection_access_call_count() - before;
            counts.push((batched_reads, legacy_reads));
        }
        assert_eq!(
            counts[0].0, counts[1].0,
            "store reads grew with item count: {counts:?}"
        );
        assert!(
            counts[1].0 <= 20,
            "campaign read budget exceeded: {counts:?}"
        );
        assert!(
            counts[1].1 > counts[0].1,
            "the counter must detect the former per-item reads: {counts:?}"
        );
    }

    #[test]
    fn infrastructure_rearm_requires_the_campaign_owner_and_projects_eligibility() {
        let (store, path) = fresh_store_with_path("work-infra-rearm.db");
        let campaign_id = "ct_00000000-0000-4000-8000-000000000104";
        mint_two_slice_campaign(&store, campaign_id);
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(campaign_id), now_ms())
            .unwrap();
        let item = format!("wi:{campaign_id}:1:s1");
        rusqlite::Connection::open(&path).unwrap().execute(
            "INSERT INTO work_dispatch_intent
             (intent_id,item_id,campaign_id,campaign_revision,bg_task_id,launch_payload_json,launch_payload_hash,state,failure_reason,created_at,ordinal)
             VALUES ('wdi_infra',?1,?2,1,'bg_infra','{}','h','failed','plan_unavailable: plans_unadvertised',10,1)",
            rusqlite::params![item, campaign_id],
        ).unwrap();
        let view = campaign_view_here(&json!({"id": item}), &store).unwrap();
        let row = view["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == item)
            .unwrap();
        assert_eq!(row["infrastructureFailed"], true);
        assert_eq!(row["strikeCancelled"], false);
        for caller in [None, Some("other")] {
            let refusal = rearm_without_slots(
                json!({"id": item, "idempotencyKey": "owner-rearm", "callerSessionID": caller}),
                &store,
            )
            .unwrap_err();
            assert_eq!(refusal.code, "rearm_slice_not_owner");
        }
        let reply = rearm_without_slots(
            json!({"id": item, "idempotencyKey": "owner-rearm", "callerSessionID": "parent"}),
            &store,
        )
        .unwrap();
        assert_eq!(reply["attemptsSuperseded"], 1);
        assert_eq!(reply["nextOrdinal"], 1);
    }

    #[test]
    fn campaign_show_summarizes_mint_added_waits_but_not_plan_edges() {
        let store = fresh_store("work-campaign-fence-waits.db");
        let campaign_id = "ct_00000000-0000-4000-8000-000000000107";
        let slice = |title: &str, dependencies: Vec<usize>| {
            prefrontal_core::work_graph::types::MintSliceInput {
                title: title.into(),
                acceptance_criteria: vec!["ready".into()],
                dependencies,
                file_fence: vec![],
                description: None,
            }
        };
        mint_graph_fixture(
            &store,
            &prefrontal_core::work_graph::types::MintGraphInput {
                campaign_id: campaign_id.into(),
                revision: 1,
                rigor: prefrontal_core::work_graph::types::RigorLevel::R1,
                epic_title: "Fence waits".into(),
                spec_document_ref: "draft.md".into(),
                slices: vec![
                    slice("alpha", vec![]),
                    slice("beta", vec![1]),
                    slice("gamma", vec![1, 2]),
                ],
            },
        );
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(campaign_id), now_ms())
            .unwrap();
        let item = |role: &str| format!("wi:{campaign_id}:1:{role}");
        let paths = |names: &[&str]| {
            names
                .iter()
                .map(|name| name.to_string())
                .collect::<Vec<_>>()
        };
        // s1 -> s2 stays a plan edge; s1 -> s3 and s2 -> s3 were added at mint.
        store
            .ensure_fence_wait(
                &item("s2"),
                &item("s3"),
                &paths(&["a.rs", "b.rs", "c.rs", "d.rs", "e.rs"]),
                now_ms(),
            )
            .unwrap();
        store
            .ensure_fence_wait(&item("s1"), &item("s3"), &paths(&["Cargo.lock"]), now_ms())
            .unwrap();
        let view = campaign_view_here(&json!({ "id": campaign_id }), &store).unwrap();
        let shown = prefrontal_core_module::work_view_render::dispatch(
            "work.render_show",
            &json!({"value": view, "now_ms": now_ms()}),
        )
        .unwrap();
        let text = shown["rendered_text"].as_str().unwrap();
        let wait_lines = text
            .lines()
            .filter(|line| line.starts_with("Mint "))
            .collect::<Vec<_>>();
        assert_eq!(
            wait_lines,
            vec![
                "Mint ordered s1 and s3 one after another because their fences all include Cargo.lock. The plan did not order them.",
                "Mint ordered s2-s3 one after another because their fences all include a.rs and 4 more paths. The plan did not order them.",
            ],
            "{text}"
        );
    }

    #[test]
    fn campaign_view_pause_markers_follow_the_resume_record() {
        let (store, path) = fresh_store_with_path("work-campaign-paused-view.db");
        let id = "ct_paused_view";
        let minted = mint_two_slice_campaign(&store, id);
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(id), now_ms()).unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='spec',phase='dispatch' WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        conn.execute(
            "UPDATE campaign SET phase='dispatch' WHERE campaign_id=?1",
            [id],
        )
        .unwrap();
        let first = format!("wi:{id}:1:s1");
        let second = format!("wi:{id}:1:s2");
        conn.execute("UPDATE work_items SET status='done' WHERE id=?1", [&first])
            .unwrap();
        let unpaused = campaign_view_here(&json!({"id":id}), &store).unwrap();
        assert!(store
            .record_consult_pause(id, "pause_view", "parent", "Owner hold", now_ms())
            .unwrap());
        let paused = campaign_view_here(&json!({"id":id}), &store).unwrap();
        assert_eq!(paused["campaign"]["paused"], true);
        let row = |id: &str| {
            paused["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["id"] == id)
                .unwrap()
                .clone()
        };
        assert_eq!(row(&second)["blockedOn"], json!([]));
        assert_eq!(row(&second)["campaignPaused"], true);
        assert!(row(&first).get("campaignPaused").is_none());
        assert!(row(&minted.epic_id).get("campaignPaused").is_none());
        let rendered = prefrontal_core_module::work_view_render::dispatch(
            "work.render_show",
            &json!({"value":paused,"now_ms":1}),
        )
        .unwrap();
        let text = rendered["rendered_text"].as_str().unwrap();
        assert!(
            text.lines()
                .next()
                .unwrap()
                .contains(" · dispatch · paused · round "),
            "{text}"
        );
        assert!(
            text.contains(&format!("{second} · second · ready (campaign paused)")),
            "{text}"
        );
        assert!(text.contains(&format!("{first} · first · done")), "{text}");
        store
            .request_consult_resume("pause_view", now_ms())
            .unwrap();
        let resuming = campaign_view_here(&json!({"id":id}), &store).unwrap();
        assert_eq!(resuming, paused);
        assert!(store
            .complete_consult_resume("pause_view", &[], now_ms())
            .unwrap());
        let resumed = campaign_view_here(&json!({"id":id}), &store).unwrap();
        assert_eq!(resumed, unpaused);
    }

    #[test]
    fn campaign_view_reports_the_campaign_line_and_one_row_per_item() {
        let (store, path) = fresh_store_with_path("work-campaign-view.db");
        let campaign_id = "ct_00000000-0000-4000-8000-000000000103";
        let minted = mint_two_slice_campaign(&store, campaign_id);
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(campaign_id), now_ms())
            .unwrap();
        let first = format!("wi:{campaign_id}:1:s1");
        let second = format!("wi:{campaign_id}:1:s2");
        record_linked_task(&store, &second, "bg_view_second", "completed");
        // The first slice was struck out: cancelled with a live failed attempt. Its
        // cancellation cascades over the blocks edge to the second slice, which has no
        // failed attempt of its own and so is cancelled but not strike-cancelled.
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute(
                "INSERT INTO work_dispatch_intent
                   (intent_id,item_id,campaign_id,campaign_revision,bg_task_id,
                    launch_payload_json,launch_payload_hash,state,created_at,ordinal)
                 VALUES ('wdi_view_strike',?1,?2,1,'bg_view_strike','{}','h','failed',10,1)",
                rusqlite::params![first, campaign_id],
            )
            .unwrap();
        store.cancel_campaign_item(&first).unwrap();

        let record = CampaignStore::get_campaign(store.as_ref(), campaign_id)
            .unwrap()
            .unwrap();
        let item_count = store.list_campaign_items(campaign_id).unwrap().len();
        for id in [campaign_id.to_string(), second.clone()] {
            let view = campaign_view_here(&json!({ "id": id }), &store).unwrap();
            assert_eq!(
                view["campaign"],
                json!({
                    "id": campaign_id,
                    "phase": record.presented_phase_token(),
                    "round": record.spec_rounds_ran(),
                    "cap": record.spec_round_cap,
                    "epicId": minted.epic_id,
                })
            );
            let rows = view["rows"].as_array().unwrap();
            let row = |id: &str| {
                rows.iter()
                    .find(|row| row["id"] == json!(id))
                    .unwrap_or_else(|| panic!("no row for {id}: {view}"))
                    .clone()
            };
            assert_eq!(rows.len(), item_count, "{view}");
            let first_row = row(&first);
            assert_eq!(first_row["status"], "cancelled");
            assert_eq!(first_row["strikeCancelled"], true);
            assert_eq!(first_row["blockedOn"], json!([]));
            assert!(first_row["newestExecution"].is_null());
            let second_row = row(&second);
            assert_eq!(second_row["status"], "cancelled");
            assert_eq!(second_row["strikeCancelled"], false);
            assert_eq!(second_row["blockedOn"], json!([first]));
            assert_eq!(
                second_row["newestExecution"],
                json!({ "id": "bg_view_second", "state": "completed", "finalized": true })
            );
            assert!(
                second_row["title"]
                    .as_str()
                    .is_some_and(|title| title.contains("second")),
                "{second_row}"
            );
            assert_eq!(row(&minted.epic_id)["strikeCancelled"], false);
        }

        let unknown = campaign_view_here(
            &json!({ "id": "ct_00000000-0000-4000-98c4-000000000000" }),
            &store,
        )
        .unwrap_err();
        assert_eq!(unknown.code, "not_found");
        assert!(
            unknown.message.contains("no campaign"),
            "{}",
            unknown.message
        );
        let standalone = create_here(json!({"type":"task","title":"standalone"}), &store).unwrap();
        let outside = campaign_view_here(&json!({ "id": standalone["id"] }), &store).unwrap_err();
        assert_eq!(outside.code, "not_campaign_owned");
    }

    #[test]
    fn work_graph_campaign_view_includes_parent_only_children_and_create_refuses_more() {
        let (store, path) = fresh_store_with_path("work-parent-only-view.db");
        let campaign_id = "ct_parent_only_view";
        let minted = mint_two_slice_campaign(&store, campaign_id);
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(campaign_id), now_ms())
            .unwrap();
        let sql =
            "INSERT INTO work_items (id,type,title,status,parent_id,created_at,updated_at) VALUES
             ('wi_fa4e000000000011','task','Legacy parent-only child','open',?1,1,1)";
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute(sql, [&minted.epic_id]).unwrap();
        let view = campaign_view_here(&json!({"id":campaign_id}), &store).unwrap();
        let rows = view["rows"].as_array().unwrap();
        for child in store.children(&minted.epic_id).unwrap() {
            assert!(rows.iter().any(|row| row["id"] == child.id));
        }
        assert_eq!(
            rows.len(),
            store.list_campaign_items(campaign_id).unwrap().len() + 1
        );
        assert_eq!(
            rows.iter()
                .find(|row| row["id"] == "wi_fa4e000000000011")
                .unwrap()["legacyParentOnly"],
            true
        );
        let rendered = prefrontal_core_module::work_view_render::dispatch(
            "work.render_show",
            &json!({"value":view,"now_ms":now_ms()}),
        )
        .unwrap();
        assert!(rendered
            .to_string()
            .contains("not in approved campaign graph"));
        let refused = create_here(
            json!({"id":"wi_refused","type":"task","title":"unapproved","parentID":minted.epic_id}),
            &store,
        )
        .unwrap_err();
        assert_eq!(refused.code, "campaign_parent_requires_mint");
        assert!(store.get_item("wi_refused").unwrap().is_none());
        let standalone =
            create_here(json!({"type":"task","title":"racing launch"}), &store).unwrap();
        let standalone_id = standalone["id"].as_str().unwrap();
        record_linked_task(&store, standalone_id, "bg_discard_race", "running");
        let refused = set_status(
            json!({"id":standalone_id,"status":"cancelled","unexecutedOnly":true}),
            &store,
        )
        .unwrap_err();
        assert_eq!(refused.code, "unexecuted_discard_refused");
        assert_eq!(
            store.get_item(standalone_id).unwrap().unwrap().status,
            WorkItemStatus::Open
        );
        set_status(json!({"id":"wi_fa4e000000000011","status":"cancelled","unexecutedOnly":true,"notes":"re-minted"}), &store).unwrap();
        assert_eq!(
            store
                .get_item("wi_fa4e000000000011")
                .unwrap()
                .unwrap()
                .status,
            WorkItemStatus::Cancelled
        );
    }

    #[test]
    fn campaign_view_of_a_pre_mint_consult_has_no_cap_epic_or_rows() {
        let store = fresh_store("work-campaign-view-premint.db");
        let campaign_id = "ct_00000000-0000-4000-8000-000000000104";
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(campaign_id), now_ms())
            .unwrap();
        let consult = ConsultStore::get_consult(store.as_ref(), campaign_id)
            .unwrap()
            .unwrap();
        let view = campaign_view_here(&json!({ "id": campaign_id }), &store).unwrap();
        assert_eq!(
            view,
            json!({
                "campaign": {
                    "id": campaign_id,
                    "phase": consult.phase.token(),
                    "round": consult.round,
                    "cap": null,
                    "epicId": null,
                },
                "rows": [],
                "specDetail": {
                    "consultId": campaign_id,
                    "pendingAsk": null,
                    "specFindingCounts": [],
                    "evidenceIncludes": {
                        "includeEntries": null,
                        "includedFiles": 0,
                        "paths": [],
                        "source": "fire",
                        "totalBytes": 0,
                    },
                },
            })
        );
    }

    #[test]
    fn campaign_view_of_a_campaign_failed_at_mint_names_the_failure_at_once() {
        let (store, database_path) = fresh_store_with_path("work-campaign-view-failed-mint");
        let campaign_id = "ct_00000000-0000-4000-8000-000000000106";
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(campaign_id), now_ms())
            .unwrap();
        let connection = rusqlite::Connection::open(&database_path).unwrap();
        connection
            .execute(
                "UPDATE consult SET phase='mint', consult_kind='spec' WHERE consult_id=?1",
                [campaign_id],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE campaign SET phase='mint' WHERE campaign_id=?1",
                [campaign_id],
            )
            .unwrap();
        let epoch = ConsultStore::get_consult(store.as_ref(), campaign_id)
            .unwrap()
            .unwrap()
            .phase_epoch;
        let reason = "MINT received an invalid slice plan: fence overlap: crates/a/tests/, crates/b/src/setup/";
        assert_eq!(
            CampaignStore::cancel_spec(
                store.as_ref(),
                campaign_id,
                prefrontal_core::campaign::types::CampaignPhase::Mint,
                epoch,
                reason,
                now_ms(),
            )
            .unwrap(),
            prefrontal_core::campaign::types::MutationOutcome::Applied
        );
        // No wake has run: the view reads the reason the cancellation stored.
        let view = campaign_view_here(&json!({ "id": campaign_id }), &store).unwrap();
        assert_eq!(view["campaign"]["phase"], "failed");
        assert_eq!(view["campaign"]["failureReason"], reason, "{view}");
    }

    fn rendered_review_fixture(
        name: &str,
        campaign_phase: prefrontal_core::campaign::types::CampaignPhase,
        consult_phase: prefrontal_core::consult::transitions::LifecyclePhase,
        holding_reason: Option<&str>,
        pending_owner_ask: Option<&str>,
        consult_kind: prefrontal_core::consult::types::ConsultKind,
    ) -> (Value, String, String) {
        let (store, database_path) = fresh_store_with_path(&format!("work-campaign-review-{name}"));
        let project_root = database_path.with_extension("project");
        std::fs::create_dir_all(&project_root).unwrap();
        let campaign_id = format!("ct_review_{name}");
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(&campaign_id), now_ms())
            .unwrap();

        let connection = rusqlite::Connection::open(&database_path).unwrap();
        connection
            .execute(
                "UPDATE consult SET caller_directory=?1, phase=?2, consult_kind=?3
                 WHERE consult_id=?4",
                rusqlite::params![
                    project_root.to_string_lossy(),
                    consult_phase.token(),
                    consult_kind.token(),
                    campaign_id,
                ],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE campaign SET phase=?1, holding_reason=?2 WHERE campaign_id=?3",
                rusqlite::params![campaign_phase.token(), holding_reason, campaign_id],
            )
            .unwrap();
        if consult_kind == prefrontal_core::consult::types::ConsultKind::Verdict {
            connection
                .execute("DELETE FROM campaign WHERE campaign_id=?1", [&campaign_id])
                .unwrap();
        }
        if let Some(request_id) = pending_owner_ask {
            connection
                .execute(
                    "INSERT INTO ask_requests
                     (request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
                      question,blocking,asked_at)
                     VALUES (?1,'parent_session',?2,?2,'review-owner',
                             'Review the campaign artifacts.',1,?3)",
                    rusqlite::params![request_id, campaign_id, now_ms()],
                )
                .unwrap();
        }
        drop(connection);

        let task_outputs = project_root.join(".cortexkit/prefrontal/task-outputs");
        let report_path = task_outputs
            .join(format!("consult-{campaign_id}"))
            .join("owner-loop-round-0.md");
        std::fs::create_dir_all(report_path.parent().unwrap()).unwrap();
        std::fs::write(&report_path, "owner review report").unwrap();

        let view = campaign_view_for_id(campaign_id.clone(), &store, Some(&task_outputs)).unwrap();
        let rendered = prefrontal_core_module::work_view_render::dispatch(
            prefrontal_core_module::work_view_render::OP_RENDER_SHOW,
            &json!({"value": view.clone(), "now_ms": now_ms()}),
        )
        .unwrap()["rendered_text"]
            .as_str()
            .unwrap()
            .to_string();
        let report = report_path
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let _ = std::fs::remove_dir_all(&project_root);
        let _ = std::fs::remove_file(&database_path);
        (view, rendered, report)
    }

    #[test]
    fn escalation_parked_campaign_shows_artifacts_through_work_show() {
        let (view, rendered, report) = rendered_review_fixture(
            "escalation",
            prefrontal_core::campaign::types::CampaignPhase::Fanout,
            prefrontal_core::consult::transitions::LifecyclePhase::Fanout,
            Some(prefrontal_core::campaign::types::SpecHoldingReason::EscalationParked.token()),
            None,
            prefrontal_core::consult::types::ConsultKind::Spec,
        );
        assert_eq!(view["campaign"]["phase"], "escalation_parked");
        assert!(rendered.contains("review artifacts:"), "{rendered}");
        assert!(rendered.contains(&report), "{rendered}");
    }

    /// A campaign the owner parked by answering its owner-loop ask waits for
    /// the owner's refire; work show names that answer and the refire command.

    #[test]
    fn owner_loop_mint_answer_work_show_names_pending_mint_without_refire() {
        use prefrontal_core_store::{
            InsertSpecDecisionInput, SpecDecisionKind, SpecDecisionVerdict,
        };
        let (store, database_path) = fresh_store_with_path("work-campaign-owner-mint");
        let id = "ct_owner_mint_show";
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(id), now_ms()).unwrap();
        let conn = rusqlite::Connection::open(&database_path).unwrap();
        conn.execute(
            "UPDATE consult SET phase='fanout',round=1,consult_kind='spec' WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        conn.execute("UPDATE campaign SET phase='fanout',round_cursor=1,holding_reason='escalation_parked' WHERE campaign_id=?1", [id]).unwrap();
        conn.execute("INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,question,blocking,asked_at,answer,answered_at)
            VALUES (?1,'user',?2,'Fold, continue or park?',1,1,'fold and mint as-is',2)", rusqlite::params![format!("owner-loop-{id}-r0"), id]).unwrap();
        for phase in [
            "fanout",
            "fanout",
            "synthesize",
            "mint_pending",
            "mint",
            "failed",
        ] {
            if phase != "fanout" {
                conn.execute("UPDATE campaign SET phase=?2,holding_reason=NULL,terminal_outcome=CASE WHEN ?2='failed' THEN 'mint validation failed' END WHERE campaign_id=?1", rusqlite::params![id, phase]).unwrap();
                conn.execute(
                    "UPDATE consult SET phase=?2 WHERE consult_id=?1",
                    rusqlite::params![id, phase],
                )
                .unwrap();
            }
            let view = campaign_view_here(&json!({"id": id}), &store).unwrap();
            let rendered = prefrontal_core_module::work_view_render::dispatch(
                prefrontal_core_module::work_view_render::OP_RENDER_SHOW,
                &json!({"value": view, "now_ms": now_ms()}),
            )
            .unwrap()["rendered_text"]
                .as_str()
                .unwrap()
                .to_string();
            assert!(rendered.contains("Mint"), "{rendered}");
            if phase == "failed" {
                assert!(rendered.contains("mint validation failed"), "{rendered}");
                assert!(rendered.contains("work(action=\"spec\""), "{rendered}");
                assert_eq!(view["campaign"]["phase"], "failed");
            } else {
                assert_eq!(view["campaign"]["phase"], "minting", "{rendered}");
                assert!(
                    rendered.contains("owner chose to mint the current fold"),
                    "{rendered}"
                );
                assert!(!rendered.contains("refire"), "{rendered}");
                assert!(!rendered.contains("work(action=\"spec\""), "{rendered}");
            }
            // The first read precedes answer consumption; the second reads
            // the durable decision while the engine is still parked.
            store
                .insert_spec_decision(&InsertSpecDecisionInput {
                    campaign_id: id.into(),
                    round_index: 0,
                    kind: SpecDecisionKind::OwnerAnswer,
                    verdict: Some(SpecDecisionVerdict::FoldAndMint),
                    trigger: None,
                    trajectory_json: "[]".into(),
                    novelty_rate: None,
                    chair_supply_ids_json: "[]".into(),
                    section_citations_json: "[]".into(),
                    payload_text: json!({"decision": "fold_and_mint"}).to_string(),
                    actor: "campaign_owner".into(),
                    created_at_ms: 2,
                })
                .unwrap();
            conn.execute(
                "UPDATE ask_requests SET consumed_at=3 WHERE request_id=?1",
                [format!("owner-loop-{id}-r0")],
            )
            .unwrap();
            if phase == "mint" {
                let recovery_id = format!("slice-plan-rejected-bad-fence-{id}");
                conn.execute("INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,question,blocking,asked_at)
                    VALUES (?1,'user',?2,'Slice plan rejected: invalid file fence.',1,4)", rusqlite::params![recovery_id, id]).unwrap();
                let refused = campaign_view_here(&json!({"id": id}), &store).unwrap();
                assert_eq!(refused["campaign"]["phase"], "mint_failed", "{refused}");
                let wait = refused["campaign"]["waitsFor"].as_str().unwrap();
                assert!(wait.contains("invalid file fence"), "{wait}");
                assert!(
                    wait.contains(&format!("Resolve recovery ask {recovery_id}")),
                    "{wait}"
                );
                conn.execute(
                    "UPDATE ask_requests SET canceled_at=5 WHERE request_id=?1",
                    [recovery_id],
                )
                .unwrap();
            }
        }
        conn.execute(
            "UPDATE campaign SET phase='dispatch',terminal_outcome=NULL WHERE campaign_id=?1",
            [id],
        )
        .unwrap();
        conn.execute(
            "UPDATE consult SET phase='dispatch' WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        mint_two_slice_campaign(&store, id);
        let view = campaign_view_here(&json!({"id": id}), &store).unwrap();
        assert_eq!(view["rows"].as_array().unwrap().len(), 3, "{view}");
        for role in ["s1", "s2"] {
            let slice = format!("wi:{id}:1:{role}");
            assert!(
                view["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|row| row["id"] == slice),
                "{view}"
            );
        }
        assert!(view["campaign"].get("waitsFor").is_none(), "{view}");
        drop(conn);
        let _ = std::fs::remove_file(&database_path);
    }

    #[test]
    fn owner_decision_phase_shows_artifacts_through_work_show() {
        for (name, campaign_phase, consult_phase) in [
            (
                "synthesize",
                prefrontal_core::campaign::types::CampaignPhase::Synthesize,
                prefrontal_core::consult::transitions::LifecyclePhase::Synthesize,
            ),
            (
                "mint",
                prefrontal_core::campaign::types::CampaignPhase::Mint,
                prefrontal_core::consult::transitions::LifecyclePhase::Mint,
            ),
            (
                "merge",
                prefrontal_core::campaign::types::CampaignPhase::Merge,
                prefrontal_core::consult::transitions::LifecyclePhase::Merge,
            ),
        ] {
            let (_, rendered, report) = rendered_review_fixture(
                name,
                campaign_phase,
                consult_phase,
                None,
                None,
                prefrontal_core::consult::types::ConsultKind::Spec,
            );
            assert!(rendered.contains("review artifacts:"), "{rendered}");
            assert!(rendered.contains(&report), "{rendered}");
        }
    }

    #[test]
    fn holding_reason_shows_artifacts_through_work_show() {
        let (_, rendered, report) = rendered_review_fixture(
            "holding-reason",
            prefrontal_core::campaign::types::CampaignPhase::Classify,
            prefrontal_core::consult::transitions::LifecyclePhase::Classify,
            Some(prefrontal_core::campaign::types::SpecHoldingReason::MintPending.token()),
            None,
            prefrontal_core::consult::types::ConsultKind::Spec,
        );
        assert!(rendered.contains("review artifacts:"), "{rendered}");
        assert!(rendered.contains(&report), "{rendered}");
    }

    #[test]
    fn pending_owner_ask_in_a_non_parked_phase_shows_artifacts_through_work_show() {
        let (_, rendered, report) = rendered_review_fixture(
            "pending-ask",
            prefrontal_core::campaign::types::CampaignPhase::Classify,
            prefrontal_core::consult::transitions::LifecyclePhase::Classify,
            None,
            Some("owner-review-non-parked"),
            prefrontal_core::consult::types::ConsultKind::Spec,
        );
        assert!(rendered.contains("review artifacts:"), "{rendered}");
        assert!(rendered.contains(&report), "{rendered}");
    }

    #[test]
    fn running_campaign_shows_no_artifacts_through_work_show() {
        let (_, rendered, _) = rendered_review_fixture(
            "running",
            prefrontal_core::campaign::types::CampaignPhase::Fanout,
            prefrontal_core::consult::transitions::LifecyclePhase::Fanout,
            None,
            None,
            prefrontal_core::consult::types::ConsultKind::Spec,
        );
        assert!(!rendered.contains("review artifacts"), "{rendered}");
    }

    #[test]
    fn non_spec_consult_shows_no_artifacts_through_work_show() {
        let (_, rendered, _) = rendered_review_fixture(
            "non-spec",
            prefrontal_core::campaign::types::CampaignPhase::Classify,
            prefrontal_core::consult::transitions::LifecyclePhase::Classify,
            Some(prefrontal_core::campaign::types::SpecHoldingReason::MintPending.token()),
            None,
            prefrontal_core::consult::types::ConsultKind::Verdict,
        );
        assert!(!rendered.contains("review artifacts"), "{rendered}");
    }

    #[test]
    fn campaign_view_and_work_show_include_inherited_ruling_withdrawals() {
        let (store, path) = fresh_store_with_path("work-campaign-withdrawal.db");
        let source = "ct_00000000-0000-4000-8000-00000000010c";
        let successor = "ct_00000000-0000-4000-8000-00000000010d";
        for id in [source, successor] {
            prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(id), now_ms())
                .unwrap();
        }
        store
            .insert_spec_decision(&prefrontal_core_store::InsertSpecDecisionInput {
                campaign_id: source.into(),
                round_index: 0,
                kind: prefrontal_core_store::SpecDecisionKind::Override,
                verdict: None,
                trigger: Some("ruling_withdrawal".into()),
                trajectory_json: "[]".into(),
                novelty_rate: None,
                chair_supply_ids_json: "[]".into(),
                section_citations_json: "[]".into(),
                payload_text: json!(["C3"]).to_string(),
                actor: "campaign_owner".into(),
                created_at_ms: 12345,
            })
            .unwrap();
        rusqlite::Connection::open(path)
            .unwrap()
            .execute(
                "UPDATE campaign SET refired_from=?2 WHERE campaign_id=?1",
                rusqlite::params![successor, source],
            )
            .unwrap();
        for minted in [false, true] {
            if minted {
                mint_two_slice_campaign(&store, successor);
            }
            let view = campaign_view_here(&json!({"id": successor}), &store).unwrap();
            assert_eq!(view["campaign"]["withdrawnRulings"][0]["rulingId"], "C3");
            assert_eq!(
                view["campaign"]["withdrawnRulings"][0]["withdrawnAtMs"],
                12345
            );
            let shown = prefrontal_core_module::work_view_render::dispatch(
                "work.render_show",
                &json!({"value": view, "nowMs": now_ms()}),
            )
            .unwrap();
            assert!(
                shown["rendered_text"].as_str().unwrap().contains(&format!(
                    "ruling C3: withdrawn by campaign_owner at 12345 (campaign {source})"
                )),
                "{shown}"
            );
        }
    }

    #[test]
    fn work_show_pre_mint_spec_has_findings_parked_options_report_and_include_counts() {
        let (store, path) = fresh_store_with_path("work-spec-detail.db");
        let id = "ct_00000000-0000-4000-8000-000000000105";
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(id), now_ms()).unwrap();
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute("UPDATE consult SET consult_kind='spec',round=2,prompt_json=?2,evidence_includes_json=?3 WHERE consult_id=?1", rusqlite::params![id,
            json!({"evidenceIncludeEntries": 1, "evidenceIncludeSource": "draft front matter"}).to_string(),
            json!([{"path": "context/one.md", "bytes": 10}, {"path": "context/two.md", "bytes": 20}, {"path": "mentioned.md", "bytes": 50, "promptNamed": true}]).to_string()]).unwrap();
        conn.execute(
            "UPDATE campaign SET holding_reason='escalation_parked' WHERE campaign_id=?1",
            [id],
        )
        .unwrap();
        for (round, count) in [(1, 3), (2, 1)] {
            conn.execute("INSERT INTO spec_round(campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json,created_at) VALUES (?1,?2,?3,'[]','[]','{}','{}',1000)", rusqlite::params![id, round, json!({"coherence": count}).to_string()]).unwrap();
        }
        let ask: RecordAskInput = serde_json::from_value(json!({"requestID": format!("owner-loop-{id}-r2"), "recipientKind": "parent_session", "askerSessionID": id, "taskID": id, "parentSessionID": "parent", "question": "Choose a direction", "context": "Report: reports/spec-review.md", "blocking": true, "options": [{"label": "Keep scope"}, {"label": "Reduce scope"}]})).unwrap();
        AskStore::record(store.as_ref(), &ask).unwrap();
        let view = campaign_view_here(&json!({"id": id}), &store).unwrap();
        assert_eq!(view["rows"], json!([]));
        let text = prefrontal_core_module::work_view_render::dispatch(
            "work.render_show",
            &json!({"value": view, "now_ms": 10_000}),
        )
        .unwrap()["rendered_text"]
            .as_str()
            .unwrap()
            .to_string();
        for expected in ["round 2", "round 1: coherence=3", "round 2: coherence=1", "Choose a direction", "- Keep scope", "- Reduce scope", "report: reports/spec-review.md", "evidence.include: 2 files from draft front matter, 30 bytes frozen; includeEntries 1, includedFiles 2"] { assert!(text.contains(expected), "missing {expected}: {text}"); }
        conn.execute(
            "UPDATE consult SET prompt_json='{}' WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        let historical = campaign_view_here(&json!({"id": id}), &store).unwrap();
        let detail =
            prefrontal_core_module::athena_render::render_spec_detail(&historical["specDetail"]);
        assert!(
            detail.contains("includeEntries unknown, includedFiles 2"),
            "{detail}"
        );
    }

    #[test]
    fn work_show_pre_mint_spec_includes_the_last_provider_refusal_message() {
        let (store, path) = fresh_store_with_path("work-provider-refusal.db");
        let id = "ct_00000000-0000-4000-8000-00000000011d";
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(id), now_ms()).unwrap();
        let error = json!({
            "code": "request_invalid",
            "provider": {
                "class": "permanent",
                "message": "400: {\"error\":{\"message\":\"The compiled grammar is too large, which would cause performance issues. Simplify your tool schemas or reduce the number of strict tools.\"}}",
                "status": 400,
            }
        });
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='spec',phase='merge',round=0 WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO llm_attempt
               (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
                phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at,error_json)
             VALUES (?1,?2,'spec','merge',0,'spec-aggregator',1,1,'d',?3,?4,'failed',10000,1000,?5)",
            rusqlite::params![
                format!("{id}:merge:0:spec-aggregator:1"),
                id,
                format!("session-{id}"),
                format!("send-{id}"),
                error.to_string(),
            ],
        )
        .unwrap();
        drop(conn);

        let view = campaign_view_here(&json!({"id": id}), &store).unwrap();
        assert_eq!(
            view["campaign"]["lastRefusalReason"],
            "request_invalid: provider: The compiled grammar is too large, which would cause performance issues. Simplify your tool schemas or reduce the number of strict tools."
        );
        let rendered = prefrontal_core_module::work_view_render::dispatch(
            "work.render_show",
            &json!({"value": view, "now_ms": 10_000}),
        )
        .unwrap();
        assert!(
            rendered["rendered_text"].as_str().unwrap().contains(
                "last refusal: request_invalid: provider: The compiled grammar is too large"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn work_show_and_list_name_open_attempts_even_when_parked_without_slices() {
        let (store, path) = fresh_store_with_path("work-open-spec-attempts.db");
        let id = "ct_fa4e0000-0000-4000-8000-000000000030";
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(id), now_ms()).unwrap();
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='spec',phase='fanout' WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        conn.execute("UPDATE campaign SET phase='fanout',holding_reason='escalation_parked' WHERE campaign_id=?1", [id]).unwrap();
        for (n, state) in [
            (1, "prepared"),
            (2, "sent"),
            (3, "canceling"),
            (4, "replied"),
        ] {
            let attempt_id = format!("{id}-synthesize-a{n}");
            conn.execute("INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
                VALUES (?1,?2,'spec','synthesize',-1,?7,?3,3,'d',?4,?5,?6,10000,1000)",
                rusqlite::params![attempt_id, id, n.min(3), format!("session-{n}"), format!("send-{n}"), state, if state == "replied" { "prior-aggregator" } else { "spec-aggregator-slice-plan" }]).unwrap();
        }
        let view = campaign_view_here(&json!({"id": id}), &store).unwrap();
        assert_eq!(view["rows"], json!([]));
        assert_eq!(view["campaign"]["phase"], "escalation_parked");
        for operation in ["work.render_show", "work.render_scoped_list"] {
            let rendered = prefrontal_core_module::work_view_render::dispatch(
                operation,
                &json!({"value": view, "now_ms": 61000}),
            )
            .unwrap();
            let text = rendered["rendered_text"].as_str().unwrap();
            for (n, state) in [(1, "prepared"), (2, "sent"), (3, "canceling")] {
                assert!(
                    text.contains(&format!(
                        "{id}-synthesize-a{n} | spec-aggregator-slice-plan | {state} | age 1m"
                    )),
                    "{operation}: {text}"
                );
            }
            assert!(
                !text.contains(&format!("{id}-synthesize-a4")),
                "settled attempts aren't in flight: {text}"
            );
            assert!(!text.to_lowercase().contains("nothing in flight"), "{text}");
        }
    }

    #[test]
    fn unknown_work_mutators_are_invalid_requests() {
        let store = fresh_store("work-mutators.db");
        let err = mutate_err(
            store
                .set_status("wi_nope", WorkItemStatus::Done)
                .unwrap_err(),
        );
        assert_eq!(err.code, "invalid_request");
        assert_eq!(err.message, "unknown work item wi_nope");
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_known".into(),
                    status_snapshot: "pending".into(),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        let err = mutate_err(store.link_execution("wi_nope", "bg_known").unwrap_err());
        assert_eq!(err.code, "invalid_request");
        assert_eq!(err.message, "unknown work item wi_nope");
        let item = create_here(json!({ "type": "task", "title": "Task" }), &store).unwrap();
        let item_id = item["id"].as_str().unwrap();
        let err = mutate_err(store.link_execution(item_id, "bg_missing").unwrap_err());
        assert_eq!(err.code, "invalid_request");
        assert_eq!(err.message, "unknown background task bg_missing");
    }
}
