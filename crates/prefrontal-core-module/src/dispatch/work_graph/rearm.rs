use super::*;
use prefrontal_base::continue_from;
use prefrontal_base::delivery_review::{
    preserve_slice_work_refs, saved_slice_leftovers_patches, saved_slice_work_refs,
    SLICE_WORKTREE_BUSY_PREFIX,
};
use prefrontal_base::worktree_runtime::service_items::claim_named_worktree_op_slot;
use prefrontal_base::worktree_runtime::service_items::WorktreeOpInfo;
use prefrontal_core::work_graph::types::{
    valid_model_pin, SliceWorkerDemand, INVALID_MODEL_PIN_MESSAGE,
};

fn demand_from_params(params: &Value) -> Result<SliceWorkerDemand, OpError> {
    let field = |name| params.get(name).filter(|value| !value.is_null());
    let score = |name| {
        field(name)
            .map(|value| {
                value
                    .as_i64()
                    .filter(|score| (0..=100).contains(score))
                    .ok_or_else(|| invalid(format!("{name} must be an integer 0-100")))
            })
            .transpose()
    };
    let model = field("model")
        .map(|value| {
            value
                .as_str()
                .filter(|model| valid_model_pin(model))
                .map(str::to_owned)
                .ok_or_else(|| OpError {
                    detail: None,
                    code: "invalid_model_pin",
                    message: INVALID_MODEL_PIN_MESSAGE.into(),
                    retry_after_ms: None,
                })
        })
        .transpose()?;
    Ok(SliceWorkerDemand {
        model,
        iq: score("iq")?,
        eq: score("eq")?,
    })
}

fn continuation_error(error: prefrontal_base::op_error::ManagerOpError) -> OpError {
    OpError {
        detail: None,
        code: error.code,
        message: error.message,
        retry_after_ms: None,
    }
}

fn include_leftovers(mut error: OpError, store: &SharedStore, item_id: &str) -> OpError {
    let paths = saved_slice_leftovers_patches(store, item_id);
    if !paths.is_empty() {
        error.message.push_str(&format!(
            "\nUncommitted files from the earlier attempt were saved as a patch: {}",
            paths.join(", ")
        ));
    }
    error
}

pub(in crate::dispatch) fn rearm_slice(
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    worktree_ops: &std::sync::Arc<
        std::sync::Mutex<std::collections::HashMap<String, WorktreeOpInfo>>,
    >,
) -> Result<Value, OpError> {
    let resolved = resolve_alias_op(&params, store, route_project_root)?;
    let item_id = resolved
        .get("workItemId")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("work.rearm_slice requires an item id or alias"))?;
    let idempotency_key = ["idempotencyKey", "idempotency_key"]
        .iter()
        .find_map(|key| opt_string_param(&params, key))
        .ok_or_else(|| invalid("work.rearm_slice requires idempotencyKey"))?;
    let has_receipt = store
        .rearm_receipt_item(&idempotency_key)
        .map_err(rearm_err)?
        .is_some();
    let caller_session_id = opt_string_param(&params, "callerSessionID");
    let claim = |id: &str| claim_named_worktree_op_slot(worktree_ops, id, "inspect slice re-arm");
    let owner_check = || -> Result<i64, OpError> {
        let Some((campaign, revision, _)) = store.work_item_campaign(item_id).map_err(rearm_err)?
        else {
            return Err(rearm_err(WorkGraphStoreError(format!(
                "rearm_slice_refused:non_slice_item:{item_id}"
            ))));
        };
        let owner = store
            .get_consult(&campaign)
            .map_err(|error| store_err(error.to_string()))?
            .and_then(|consult| consult.caller_session);
        if caller_session_id.is_none() || caller_session_id != owner {
            return Err(rearm_err(WorkGraphStoreError(
                "rearm_slice_refused:not_owner".into(),
            )));
        }
        Ok(revision)
    };
    let demand = if has_receipt {
        SliceWorkerDemand::default()
    } else {
        demand_from_params(&params)?
    };
    let continue_from = if has_receipt {
        None
    } else {
        params
            .get("continueFrom")
            .map(|value| {
                let saved = continue_from::validate_slice(
                    store,
                    item_id,
                    value,
                    params.get("base").is_some(),
                    claim,
                )
                .map_err(continuation_error)?;
                saved.map(str::to_owned).ok_or_else(|| OpError { detail: None, code: continue_from::CONTINUE_FROM_REFUSED,
                message: format!("continue_from refused: {value} has no saved work (no commits, no changes and no saved delivery), so there is nothing to continue from. Nothing was re-armed. Retry with only id and prompt; the slice then starts fresh."),
                retry_after_ms: None, })
            })
            .transpose().map_err(|error| include_leftovers(error, store, item_id))?
    };
    // A fresh re-arm advertises saved work without carrying it. Do any necessary
    // checkout preservation before reopening the graph, never on a receipt replay.
    let mut saved_refs = None;
    let mut implicit_source = None;
    if !has_receipt && continue_from.is_none() {
        let cancelled = store
            .get_item(item_id)
            .map_err(rearm_err)?
            .is_some_and(|item| item.status == WorkItemStatus::Cancelled);
        if cancelled
            || store
                .work_item_infrastructure_failed(item_id)
                .map_err(rearm_err)?
        {
            owner_check()?;
            saved_refs = Some(preserve_slice_work_refs(store, item_id, claim).map_err(
                |error| {
                    let error =
                        if let Some(execution) = error.strip_prefix(SLICE_WORKTREE_BUSY_PREFIX) {
                            continuation_error(continue_from::worktree_busy(execution))
                        } else {
                            invalid(error)
                        };
                    include_leftovers(error, store, item_id)
                },
            )?);
        } else if store
            .work_item_failed_execution_rearmable(item_id)
            .map_err(rearm_err)?
        {
            let revision = owner_check()?;
            if let Some(attempt) = store
                .list_spec_dispatch_series(item_id, revision)
                .map_err(rearm_err)?
                .into_iter()
                .rev()
                .find(|attempt| attempt.superseded_at.is_none())
            {
                let source =
                    continue_from::campaign_retry_source(store, &attempt.bg_task_id, claim)
                        .map_err(|error| {
                            include_leftovers(continuation_error(error), store, item_id)
                        })?;
                implicit_source = Some((attempt.bg_task_id, source));
            }
        }
    }
    let continuation = prefrontal_core::work_graph::types::RearmContinuation {
        continue_from,
        addendum: params
            .get("prompt")
            .and_then(Value::as_str)
            .filter(|prompt| !prompt.trim().is_empty())
            .map(str::to_owned),
    };
    let mut outcome = store
        .rearm_slice_with_demand(
            &RearmSliceInput {
                item_id: item_id.to_string(),
                idempotency_key,
                caller_session_id,
            },
            &continuation,
            &demand,
        )
        .map_err(rearm_err)?;
    let inspect_continuation = || -> Result<Option<String>, OpError> {
        let explicit = store
            .rearm_continuation(item_id, outcome.rearm_at)
            .map_err(rearm_err)?
            .and_then(|continuation| continuation.continue_from);
        match (explicit, outcome.continue_bg_task_id.as_deref()) {
            (Some(explicit), _) => Ok(Some(explicit)),
            (None, Some(previous))
                if implicit_source
                    .as_ref()
                    .is_some_and(|(anchor, _)| anchor == previous) =>
            {
                Ok(implicit_source.and_then(|(_, source)| source))
            }
            (None, Some(previous)) => continue_from::campaign_retry_source(store, previous, claim)
                .map_err(continuation_error),
            (None, None) => Ok(None),
        }
    };
    // The graph is committed. A failed advisory read cannot turn its receipt into a refusal.
    let warning = match inspect_continuation() {
        Ok(source) => {
            outcome.continue_bg_task_id = source;
            None
        }
        Err(error) => {
            outcome.continue_bg_task_id = None;
            Some(format!(
                "Which earlier work the next attempt carries couldn't be confirmed: {}",
                error.message
            ))
        }
    };
    let show_refs = outcome.continue_bg_task_id.is_none();
    let mut reply = json!(outcome);
    if show_refs {
        reply["savedWorkRefs"] =
            json!(saved_refs.unwrap_or_else(|| saved_slice_work_refs(store, item_id)));
    }
    if let Some(warning) = warning {
        reply["savedWorkWarning"] = json!(warning);
    }
    let patches = saved_slice_leftovers_patches(store, item_id);
    if !patches.is_empty() {
        reply["savedLeftoversPatches"] = json!(patches);
    }
    Ok(reply)
}
