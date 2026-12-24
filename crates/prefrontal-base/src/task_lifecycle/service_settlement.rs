use crate::clock::now_ms;
use crate::delivery::path_history::{declared_paths, DeliveryPathHistory};
use crate::delivery_review::declaration::is_commit_id_like;
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::comparison_argument;
use crate::task_lifecycle::work_delivery_items::parse_work_quality_param;
use crate::task_lifecycle::work_launch_items::RESTAMP_WRITE_LOCK;
use crate::task_lifecycle::work_params::opt_i64_fence;
use crate::task_lifecycle::work_params::opt_str;
use crate::task_lifecycle::work_params::req_str;
use crate::task_lifecycle::work_params::string_param;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::already_finalized_reply;
use crate::task_lifecycle::work_prompt_items::campaign_recovery_carrier;
use crate::task_lifecycle::work_prompt_items::finalize_precondition;
use crate::task_lifecycle::work_prompt_items::git_probe_off_runtime;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_settlement_items::require_settlement_repository;
use crate::task_lifecycle::work_settlement_items::settlement_claim_owner_is_live;
use crate::task_lifecycle::work_settlement_items::settlement_effect_evidence;
use crate::task_lifecycle::work_settlement_items::settlement_store_refusal;
#[cfg(any(test, feature = "test-support"))]
use crate::task_lifecycle::work_settlement_items::settlement_threads;
use crate::task_lifecycle::work_settlement_items::settlement_worker_session_close_effect_id;
use crate::task_lifecycle::work_settlement_items::SettlementGitInput;
use crate::task_lifecycle::work_settlement_items::SettlementGitPlan;
use crate::task_lifecycle::work_settlement_items::UndeclaredExecutionAttestation;
use crate::task_lifecycle::work_settlement_items::WorkSettlementClaimGuard;
use crate::task_lifecycle::work_settlement_items::{settlement_off_runtime, SettlementPhase};
use crate::work_run_state::worker_substrate;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree::DerivedMergedChanges;
use crate::worktree::TaskWorktree;
use crate::worktree_runtime::service_items::append_removed_checkout_files;
use crate::worktree_runtime::service_items::finalize_validate_worktree;
use crate::worktree_runtime::service_items::leftovers_output_dir;
use crate::worktree_runtime::service_items::settlement_uncarried_deletion_notes;
use crate::worktree_runtime::service_items::uncarried_files_reclaim_hold;
use crate::worktree_runtime::service_items::uncarried_files_retain_checkout;
use crate::worktree_runtime::service_items::worktree_cleanup_completed;
use crate::worktree_runtime::service_items::FinalizeVerdict;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::campaign::CampaignStore;
use prefrontal_core::manager::store::FinalizeDisposition;
use prefrontal_core::manager::store::WorktreeCasOutcome;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::work_graph::types::RestampWorkItemInput;
use prefrontal_core::work_graph::types::SettleWorkItemInput;
use prefrontal_core::work_graph::types::SliceWorkerDemand;
use prefrontal_core::work_graph::types::WorkItemStatus;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use std::path::Path;
use std::sync::Arc;

fn reviewed_run_changed() -> Value {
    json!({"ok": false, "code": "run_changed", "error": "A newer run of this task finished after the one you reviewed. Nothing was closed. Review its delivery with work(action=\"show\") first, then settle, reject or discard again."})
}

fn slice_runs_again(iq: i64) -> String {
    format!("The slice runs again at iq {iq}.")
}

fn automatic_changes_note(paths: &[String]) -> String {
    let preview = paths
        .iter()
        .take(10)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    let mut note = format!("Recorded as merged with changes: {preview}");
    let extra = paths.len().saturating_sub(10);
    if extra > 0 {
        note.push_str(&format!(" and {extra} more"));
    }
    note
}

impl WorkService {
    /// Verify a delivery, reserve its item while applying Git effects, then commit
    /// acceptance and schedule worker cleanup. Failed effects never record acceptance.
    pub async fn task_lifecycle_work_settle_op(
        &self,
        ports: &dyn WorkPorts,
        params: Value,
        scorer_agent_id: Option<String>,
        timing: &mut crate::task_lifecycle::settlement_timing::SettlementTiming,
    ) -> Result<Value, ManagerOpError> {
        let work_id = string_param(&params, &["work_id", "workID", "workId", "id"])?;
        let raw_idempotency_key = string_param(&params, &["idempotency_key", "idempotencyKey"])?;
        let idempotency_key =
            prefrontal_core::work_graph::types::trailer_safe_idempotency_key(&raw_idempotency_key)
                .ok_or_else(|| ManagerOpError::invalid("idempotency_key is required"))?;
        // The CAS fences (state version, generation, integration head) are OPTIONAL:
        // the common settle is {id, merged_ref, work_quality} and the op resolves the
        // fences from the live row itself. Explicitly supplied values still fence
        // (callers who read state earlier can insist on it); required-param versions
        // of these made standalone items unsettleable, since their generation is
        // NULL by construction and no caller-supplied integer can match it.
        let expected_state_version_param =
            opt_i64_fence(&params, &["expected_state_version", "expectedStateVersion"])?;
        let generation_param = opt_i64_fence(&params, &["generation", "executionGeneration"])?;
        // merged_ref is required for a delivery that produced commits. A worker
        // that correctly refused a bad premise delivers ZERO changes (branch tip
        // == base): there is no ref to merge, and demanding one makes accept
        // unreachable, pushing the caller to discard and dropping the very
        // routing signal a correct refusal should earn. When absent, the settle
        // proceeds only if the execution branch is exactly its base; the base is
        // then the merged state by construction.
        let merged_ref_param = opt_str(&params, "merged_ref");
        let expected_integration_head_param = opt_str(&params, "expected_integration_head")
            .or_else(|| opt_str(&params, "expectedIntegrationHead"));
        let mut policy = match opt_str(&params, "git_effect_policy").as_deref()
        {
            None | Some("verify_only") => crate::worktree::GitEffectPolicy::VerifyOnly,
            Some("provenance_merge") => crate::worktree::GitEffectPolicy::ProvenanceMerge,
            Some("accept_unintegrated") => crate::worktree::GitEffectPolicy::AcceptUnintegrated,
            Some("partial") => crate::worktree::GitEffectPolicy::Partial,
            Some(_) => {
                return Err(ManagerOpError::invalid(
                    "unsupported settlement policy; use merged_ref for integration, left_out or merged_with_changes with notes for partial integration, or unintegrated=true with notes",
                ))
            }
        };
        let accept_unintegrated = policy == crate::worktree::GitEffectPolicy::AcceptUnintegrated;
        let mut partial = policy == crate::worktree::GitEffectPolicy::Partial;
        // Preserve field presence: an omitted list may have been dropped by an older host schema.
        let merged_with_changes_param = params.get("merged_with_changes");
        let left_out_param = params.get("left_out");
        let merged_with_changes: Vec<String> = match merged_with_changes_param {
            Some(value) => serde_json::from_value(value.clone()).map_err(|_| {
                ManagerOpError::invalid("merged_with_changes must be a list of paths")
            })?,
            None => Vec::new(),
        };
        let left_out: Vec<String> = match left_out_param {
            Some(value) => serde_json::from_value(value.clone())
                .map_err(|_| ManagerOpError::invalid("left_out must be a list of paths"))?,
            None => Vec::new(),
        };
        // left_out may also name internal documents (ignored files under the
        // carried roots). Those only stop settle from copying them into the main
        // checkout; they are not committed delivery paths, so they never make
        // the Git integration partial.
        let (internal_doc_left_out, left_out): (Vec<String>, Vec<String>) = left_out
            .into_iter()
            .partition(|path| crate::internal_docs::is_internal_doc_left_out(path));
        let comparison = comparison_argument::parse(&params, false)
            .map_err(ManagerOpError::invalid)?
            .map(str::to_owned);
        if comparison.is_some() {
            // Its two lists are filled in once the repository is read.
            policy = crate::worktree::GitEffectPolicy::Partial;
            partial = true;
        } else if partial
            && left_out.is_empty()
            && merged_with_changes.is_empty()
            && !internal_doc_left_out.is_empty()
        {
            // A host that predates this split selects partial for any non-empty
            // left_out; with no committed path named, the settle is a full one.
            policy = crate::worktree::GitEffectPolicy::VerifyOnly;
            partial = false;
        }
        let has_notes = opt_str(&params, "notes").is_some_and(|notes| !notes.trim().is_empty());
        let unintegrated_flag = match params.get("unintegrated") {
            None => false,
            Some(Value::Bool(value)) => *value,
            Some(_) => return Err(ManagerOpError::invalid("unintegrated must be a boolean")),
        };
        let unscored = match params.get("unscored") {
            None => false,
            Some(Value::Bool(value)) => *value,
            Some(_) => return Err(ManagerOpError::invalid("unscored must be a boolean")),
        };
        if unscored && (accept_unintegrated || unintegrated_flag) {
            return Err(ManagerOpError::invalid(
                "unscored cannot be combined with unintegrated",
            ));
        }
        if unscored && !has_notes {
            return Err(ManagerOpError::invalid("unscored settlement requires non-empty notes explaining why the delivery can no longer be judged"));
        }
        if unscored
            && merged_ref_param
                .as_ref()
                .is_none_or(|reference| reference.trim().is_empty())
        {
            return Err(ManagerOpError::invalid(
                "unscored settlement requires merged_ref",
            ));
        }
        if partial && comparison.is_none() {
            let mut failed_rules = Vec::new();
            if merged_ref_param
                .as_ref()
                .is_none_or(|reference| reference.trim().is_empty())
            {
                failed_rules.push("merged_ref must be a non-empty string".to_string());
            }
            if left_out.is_empty() && merged_with_changes.is_empty() {
                failed_rules.push("both lists empty; at least one of left_out and merged_with_changes must be non-empty".to_string());
            }
            let mut path_sets = Vec::new();
            for (name, paths) in [
                ("left_out", &left_out),
                ("merged_with_changes", &merged_with_changes),
            ] {
                let mut seen = std::collections::BTreeSet::new();
                for (index, path) in paths.iter().enumerate() {
                    if path.trim().is_empty() {
                        failed_rules.push(format!("{name}[{index}] is an empty path"));
                    }
                    if !seen.insert(path) {
                        failed_rules.push(format!("duplicate path {path:?} in {name}"));
                    }
                }
                path_sets.push(seen);
            }
            let overlap = path_sets[0]
                .intersection(&path_sets[1])
                .map(|path| format!("{path:?}"))
                .collect::<Vec<_>>();
            if !overlap.is_empty() {
                failed_rules.push(format!(
                    "left_out and merged_with_changes overlap: {}",
                    overlap.join(", ")
                ));
            }
            if !has_notes && !left_out.is_empty() {
                failed_rules.push(
                    "notes must be a non-empty string explaining why files were left out"
                        .to_string(),
                );
            }
            if !failed_rules.is_empty() {
                let string_received = |value: Option<&Value>| match value {
                    None => "missing".to_string(),
                    Some(Value::String(text)) if text.trim().is_empty() => "empty".to_string(),
                    Some(value) => value.to_string(),
                };
                let paths_received = |value: Option<&Value>, count: usize| match value {
                    None => "missing".to_string(),
                    Some(_) if count == 0 => "empty".to_string(),
                    Some(_) => format!("{count} paths"),
                };
                let host_hint = if left_out_param.is_none() && merged_with_changes_param.is_none() {
                    "; if you passed them, your host's work tool may predate these fields; it drops unknown fields before they reach core"
                } else {
                    ""
                };
                return Err(ManagerOpError::invalid(format!(
                    "partial integration refused: received merged_ref={}, left_out={}, merged_with_changes={}, notes={}; failed rules: {}{}",
                    string_received(params.get("merged_ref")),
                    paths_received(left_out_param, left_out.len()),
                    paths_received(merged_with_changes_param, merged_with_changes.len()),
                    string_received(params.get("notes")),
                    failed_rules.join("; "),
                    host_hint,
                )));
            }
        }
        if !partial && (!left_out.is_empty() || !merged_with_changes.is_empty()) {
            return Err(ManagerOpError::invalid("left_out and merged_with_changes belong to a partial settlement: send them with git_effect_policy=\"partial\" and merged_ref, and with notes when files are left out"));
        }
        if accept_unintegrated && !has_notes {
            return Err(ManagerOpError {
                code: "accept_unintegrated_requires_notes",
                message: "unintegrated=true requires notes stating why nothing is merged (for example: a plan kept under a gitignored directory)".into(),
            });
        }
        let superseded_branch =
            opt_str(&params, "superseded_branch").or_else(|| opt_str(&params, "supersededBranch"));
        // work_quality is the single holistic score. Pre-cutover plugins may still
        // send code_quality/correctness during the fleet reload window; fold them in
        // (code_quality was the craft axis, correctness the fallback) so a settle from
        // an unreloaded host is not rejected.
        let work_quality = parse_work_quality_param(&params)?;
        if unscored && work_quality.is_some() {
            return Err(ManagerOpError::invalid(
                "settle cannot combine score and unscored",
            ));
        }
        self.recover_undeclared_delivery_tips(ports, &work_id)
            .await?;
        let context = self
            .ctx
            .store
            .settlement_context(&work_id)
            .map_err(ManagerOpError::store)?;
        let work_id = context.item_id.clone();
        timing.item_id(&work_id);
        if let Some((token, raw)) = self
            .ctx
            .store
            .pending_work_settlement(&work_id)
            .map_err(ManagerOpError::store)?
        {
            let recovery: Value = serde_json::from_str(&raw).map_err(ManagerOpError::store)?;
            if settlement_claim_owner_is_live(&self.ctx.store, &recovery) {
                return Err(ManagerOpError { code: "settlement_in_progress", message: format!("settle, reject and retry are refused for {work_id} while settlement {token} is applying Git effects; retry after it finishes") });
            }
            let evidence = settlement_effect_evidence(
                &recovery,
                "settlement owner exited before recording success",
            );
            self.ctx
                .store
                .fail_work_settlement(&token, &evidence.to_string())
                .map_err(ManagerOpError::store)?;
            return Err(ManagerOpError { code: "settlement_partial_git_effect", message: format!("interrupted settlement {token} was released without recording success; refs were rechecked and retained for idempotent retry: {evidence}. Re-read and retry settle, or review the retained refs before reject/retry") });
        }
        timing.phase("settlement_context");
        let expected_state_version = expected_state_version_param.unwrap_or(context.state_version);
        // A caller-supplied generation must match the row's; absent, the row's own
        // generation (None for standalone items, which have no dispatch ordinal) is
        // authoritative and the store skips the fence.
        let generation = generation_param.or(context.execution_generation);
        if context.status == WorkItemStatus::Done {
            if generation_param.is_some() && generation_param != context.execution_generation {
                return Err(ManagerOpError::invalid(format!(
                    "settlement execution generation conflict: expected {:?}, current {:?}",
                    generation_param, context.execution_generation
                )));
            }
            if let Some(recorded) = self
                .ctx
                .store
                .completed_settlement(&work_id, generation)
                .map_err(ManagerOpError::store)?
            {
                let mut value = serde_json::to_value(recorded)
                    .map_err(|error| ManagerOpError::store(error.to_string()))?;
                value["alreadySettled"] = json!(true);
                if let Some(hold) = context
                    .execution_task_id
                    .as_deref()
                    .and_then(|id| self.ctx.store.get_task(id).ok().flatten())
                    .and_then(|task| uncarried_files_reclaim_hold(self.ctx.store.as_ref(), &task))
                {
                    value["worktreeReclaim"] = hold;
                }
                self.attach_settlement_next_action(&work_id, &mut value)?;
                timing.succeed();
                return Ok(value);
            }
        }
        if context.status == WorkItemStatus::Cancelled && context.campaign_id.is_some() {
            if policy != crate::worktree::GitEffectPolicy::VerifyOnly {
                return Err(ManagerOpError::invalid("outside campaign completion requires merged_ref and verify_only; partial and unintegrated acceptance are unavailable"));
            }
            // The stopped worker is never scored, so a slice completed outside the
            // graph needs no score: without one it is recorded exactly as an
            // unscored acceptance.
            let unscored = unscored || work_quality.is_none();
            return ports
                .spec_settle_outside_graph(
                    &params,
                    &context,
                    idempotency_key,
                    expected_state_version,
                    unscored,
                )
                .await;
        }
        if params.get("replaced_by").is_some() {
            return Err(ManagerOpError::invalid("replaced_by is only for cancelled campaign slices; settle this item's own delivery instead"));
        }
        let task_id = context.execution_task_id.as_deref().ok_or_else(|| {
            ManagerOpError::invalid("settlement requires a linked execution for provenance")
        })?;
        let task = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("linked execution is missing"))?;
        let result = self
            .ctx
            .store
            .get_result(task_id)
            .map_err(ManagerOpError::store)?;
        let progress = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        let cancellation = progress
            .as_ref()
            .and_then(|value| value.get("cancellationObservation"))
            .filter(|value| {
                value["runStartedAt"].as_i64() == Some(task.started_at.unwrap_or(task.time_created))
                    && value["snapshotted_at"]
                        .as_i64()
                        .is_some_and(|at| at >= task.started_at.unwrap_or(task.time_created))
            });
        let delivery_result_text = if let Some(observation) = cancellation {
            Some(format!(
                "<alfonso_background_result>{observation}</alfonso_background_result>"
            ))
        } else {
            result
                .as_ref()
                .filter(|result| {
                    crate::delivery::current_run_delivery(
                        result,
                        task.started_at.unwrap_or(task.time_created),
                    )
                })
                .and_then(|result| result.result_text.clone())
        };
        let delivery_report = delivery_result_text
            .as_deref()
            .map(|text| crate::delivery::work_surface_delivery_value(Some(text)));
        let declared_delivery_paths = delivery_report
            .as_ref()
            // A report without a commit cannot delimit the changes on a delivery branch.
            .filter(|value| {
                value.is_object()
                    && (partial
                        || value["commit_sha"]
                            .as_str()
                            .is_some_and(|sha| !sha.trim().is_empty()))
            })
            .and_then(declared_paths);
        let path_history = if delivery_report.as_ref().is_some_and(Value::is_object) {
            let results = self
                .ctx
                .store
                .list_task_result_declarations(task_id)
                .map_err(ManagerOpError::store)?;
            let executions = self
                .ctx
                .store
                .executions(&work_id)
                .map_err(ManagerOpError::store)?;
            let earlier_count = executions.iter().position(|id| id == task_id).unwrap_or(0);
            DeliveryPathHistory::read(
                &self.ctx.store,
                &results,
                &executions[..earlier_count],
                task.started_at.unwrap_or(task.time_created),
            )
            .map_err(ManagerOpError::store)?
        } else {
            DeliveryPathHistory::default()
        };
        let recorded = delivery_result_text
            .as_deref()
            .map(|text| crate::delivery::work_surface_delivery_header(Some(text)))
            .unwrap_or(Value::Null);
        let cleanup_tip = task
            .worktree_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(|value| {
                value["tipRunStartedAt"].as_i64()
                    == Some(task.started_at.unwrap_or(task.time_created))
                    && value["tipRecordedAt"]
                        .as_i64()
                        .is_some_and(|at| at >= task.started_at.unwrap_or(task.time_created))
            })
            .and_then(|value| {
                value["tipSha"]
                    .as_str()
                    .map(str::trim)
                    .filter(|sha| !sha.is_empty())
                    .map(str::to_owned)
            });
        // A worker can commit reviewed work and still never deliver its declaration
        // to core (a runner that wrapped the final text, for example). Such an
        // execution is settled only as an owner attestation, once its run is over.
        let owner_attestation = self
            .undeclared_execution_attestation(
                ports,
                &task,
                &work_id,
                delivery_result_text.is_some(),
                policy,
                merged_ref_param.as_deref(),
                has_notes,
                work_quality,
                unscored,
            )
            .await?;
        if context.status == WorkItemStatus::Cancelled
            && task.worktree_json.is_none()
            && recorded.get("deliveryObserved").and_then(Value::as_bool) != Some(true)
        {
            return Err(ManagerOpError::invalid(
                "cancelled work item has no captured delivery; there is nothing to settle, use work(discard) with notes",
            ));
        }
        // Every settle of an item's own delivery is judged: refuse it before any
        // Git verification or worktree bookkeeping when it carries no judgment.
        if work_quality.is_none() && !unscored {
            return Err(ManagerOpError::invalid(
                "work settle requires score or unscored=true.",
            ));
        }
        let worktree = parse_worktree(&task)
            .or_else(|| {
                context
                    .execution_worktree_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str(raw).ok())
            })
            .ok_or_else(|| {
                ManagerOpError::invalid(
                    "linked execution has no live or captured worktree provenance",
                )
            })?;
        require_settlement_repository(&context.repo_path, &worktree.repo_root)?;
        crate::execution_binding::verify(
            ports.projects_consumer().as_ref(),
            self.ctx.store.as_ref(),
            &worktree,
            true,
        )
        .await?;
        // Without a delivery declaration, the owner must still name any exceptions
        // to what they attest was integrated.
        let derive_partial_with_notes = ((partial
            || policy == crate::worktree::GitEffectPolicy::VerifyOnly)
            && merged_ref_param.is_some()
            && owner_attestation.is_none()
            && (context.campaign_id.is_some()
                || (context.stamp_item_id.is_none() && context.integration_ref.is_none())))
        .then_some(has_notes);
        // The Git reads that resolve the integration head, the delivery tip and
        // a campaign slice's landing run on the blocking pool, not an async worker.
        let plan = {
            let caller = opt_str(&params, "callerDirectory").filter(|_| !accept_unintegrated);
            let notes_json = json!(opt_str(&params, "notes"));
            let work_quality_json = json!(work_quality);
            let context = context.clone();
            let worktree = worktree.clone();
            let recorded = recorded.clone();
            let cleanup_tip = cleanup_tip.clone();
            let merged_ref_param = merged_ref_param.clone();
            let expected_integration_head_param = expected_integration_head_param.clone();
            let mut declared_delivery_paths = declared_delivery_paths;
            let mut left_out = left_out.clone();
            let mut merged_with_changes = merged_with_changes.clone();
            let records_later_edits = derive_partial_with_notes.is_some();
            let work_id = work_id.clone();
            let task_id = task_id.to_owned();
            let owner_attested = owner_attestation.is_some();
            let task_cancelled = task.task_state.as_deref() == Some("cancelled");
            let delivery_undeclared = delivery_result_text.is_none();
            settlement_off_runtime(timing.writer_wait.clone(), SettlementPhase::Preparing, move || {
                #[cfg(any(test, feature = "test-support"))]
                settlement_threads::record(&task_id, "plan");
                // Linked worktrees share refs; separate clones do not. Never interpret a
                // caller's branch name silently in another clone's ref namespace. A commit
                // id names the same object in every clone, and settle resolves it in the
                // recorded repository, so a head settling an item from another root of its
                // project may pass the merge commit's id.
                if let Some(caller) = caller {
                    let caller_common = crate::worktree::discover_git_common_directory(Path::new(&caller))
                        .map_err(ManagerOpError::invalid)?;
                    let recorded_common = crate::worktree::discover_git_common_directory(Path::new(&context.repo_path))
                        .map_err(ManagerOpError::invalid)?;
                    // Only a branch name is read in a repository; with no merged_ref
                    // (unintegrated, or a zero-commit delivery) nothing is resolved in
                    // the caller's checkout, so a different root is no hazard.
                    let names_a_branch = merged_ref_param
                        .as_deref()
                        .is_some_and(|reference| !is_commit_id_like(reference));
                    if caller_common != recorded_common && names_a_branch {
                        return Err(ManagerOpError::invalid(format!(
                            "settlement_repository_mismatch: caller checkout {caller} (Git common directory {caller_common}) differs from recorded repository {} (Git common directory {recorded_common}). A branch name would be read in the wrong repository: merge the delivery in the recorded repository, then settle with the merge commit's id as merged_ref.",
                            context.repo_path
                        )));
                    }
                }
                let campaign_branch = context.campaign_id.as_ref().map(|_| {
                    crate::worktree::campaign_branch(&context.repo_path, context.integration_ref.as_deref())
                        .map_err(|error| ManagerOpError { code: error.code, message: error.message })
                }).transpose()?;
                let campaign_branch_ref = campaign_branch.as_ref().map(|branch| format!("refs/heads/{branch}"));
                let effective_integration_ref = campaign_branch_ref.as_deref().or(context.integration_ref.as_deref());
                // Undeclared deliveries are anchored to core's failure observation.
                // Otherwise prefer live Git, then the pre-deletion tip or declaration.
                // Never infer the delivery from merged_ref: a cherry-pick has a
                // different SHA and is the subject of verification.
                let observed_tip = if delivery_undeclared { cleanup_tip.clone() } else { None };
                let provenance_ref = match observed_tip.or_else(|| crate::worktree::resolve_worktree_head_sha(&worktree)) {
                    Some(live) => live,
                    None => {
                        let recorded_sha = cleanup_tip.or_else(|| recorded
                            .get("sha")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|sha| !sha.is_empty())
                            .map(str::to_string));
                        let zero_change = recorded
                            .get("changedFileCount")
                            .and_then(Value::as_i64)
                            .is_some_and(|count| count == 0);
                        match recorded_sha {
                            Some(sha) => sha,
                            None if zero_change && !worktree.base_sha.is_empty() => {
                                worktree.base_sha.clone()
                            }
                            None => {
                                return Err(ManagerOpError::invalid(
                                    "execution branch tip is genuinely unknown: the branch was reaped without a recorded tip (legacy cleanup record) and the current-run delivery carries no commit sha. unintegrated=true also requires the original delivery tip and cannot bypass provenance. Recover the original commit and restore the recorded task branch in the execution repository, then retry settle with merged_ref; if the tip cannot be recovered, use work(action=\"discard\", id=..., notes=...)",
                                ))
                            }
                        }
                    }
                };
                if !path_history.is_empty() {
                    if let Ok((base, _, _)) = crate::delivery_review::delivery_review_base(
                        &context.repo_path, &worktree, &provenance_ref,
                    ) {
                        path_history.extend_paths(&mut declared_delivery_paths, &context.repo_path, &base, &provenance_ref);
                    }
                }
                if let Some(paths) = declared_delivery_paths.as_mut() {
                    paths.retain(|path| !crate::internal_docs::is_carried_path(path));
                }
                if owner_attested && provenance_ref == worktree.base_sha {
                    return Err(ManagerOpError {
                        code: "owner_attestation_no_commits",
                        message: format!(
                            "Execution {task_id} recorded no delivery declaration and its branch has no commits beyond its base {}; there is nothing to attest. Use work(action=\"discard\", id=\"{work_id}\", notes=...) instead.",
                            worktree.base_sha
                        ),
                    });
                }
                if (context.status == WorkItemStatus::Cancelled || task_cancelled)
                    && provenance_ref == worktree.base_sha
                {
                    return Err(ManagerOpError::invalid(
                        "cancelled execution has no commits beyond its base; there is nothing to settle, use work(discard) with notes",
                    ));
                }
                if (accept_unintegrated || (partial && context.campaign_id.is_none()))
                    && (context.integration_ref.is_some() || context.stamp_item_id.is_some() || context.campaign_id.is_some())
                {
                    // Campaign slices still require a merged_ref on the campaign's
                    // integration branch when the owner leaves out every delivered path.
                    let message = if let Some(branch) = campaign_branch.as_deref() {
                        let diff_paths = crate::worktree::changed_paths_between(
                            &context.repo_path, &worktree.base_sha, &provenance_ref,
                        ).map_err(|error| ManagerOpError::invalid(error.to_string()))?
                            .into_iter().collect::<Vec<_>>();
                        let delivery_paths = crate::worktree::settlement_delivery_paths(
                            declared_delivery_paths.as_deref(), &diff_paths,
                        ).delivery;
                        format!(
                            "accept_unintegrated is only for standalone work items. If this campaign slice's whole delivery is deliberately left out, use work(action=\"settle\", id={}, merged_ref={}, left_out={}, notes={}, score={}). left_out must list every delivered path; keep notes explaining the omission and a merged_ref on the campaign's integration branch.",
                            json!(work_id), json!(branch), json!(delivery_paths),
                            notes_json, work_quality_json,
                        )
                    } else {
                        "accept_unintegrated is only for standalone work items, and non-campaign merge-stamped items require the whole delivery. Merge the delivery and settle with verify_only.".into()
                    };
                    return Err(ManagerOpError {
                        code: if partial { "partial_unavailable" } else { "accept_unintegrated_unavailable" },
                        message,
                    });
                }
                let requested_merged_ref = match merged_ref_param {
                    Some(explicit) => explicit,
                    // Accepting a delivery without integration records its own tip.
                    None if accept_unintegrated => provenance_ref.clone(),
                    None if provenance_ref == worktree.base_sha => worktree.base_sha.clone(),
                    None => {
                        return Err(ManagerOpError::invalid(
                            "missing string param 'merged_ref' (the execution produced commits; only a zero-change delivery may settle without one)",
                        ))
                    }
                };
                // A campaign slice is integrated when its content is contained at the
                // merged ref and that ref is on the campaign's integration branch. Later
                // commits that edit the same lines do not undo that, so when the merged
                // ref is the branch tip the delivery is checked where it landed.
                let mut merged_ref = requested_merged_ref.clone();
                let mut accepted_lists = None;
                if let Some(id) = comparison {
                    let accepted = crate::worktree::accept_comparison(&crate::worktree::ComparisonClaim {
                        id: &id,
                        item_id: &work_id,
                        repo_path: &context.repo_path,
                        merged_ref: &requested_merged_ref,
                        campaign_branch: campaign_branch.as_deref(),
                        delivery_tip: &provenance_ref,
                        delivery_base: &worktree.base_sha,
                        declared_delivery_paths: declared_delivery_paths.as_deref(),
                        records_later_edits,
                        restamp: false,
                    }).map_err(|refusal| ManagerOpError { code: refusal.code, message: refusal.message_for_item(&work_id) })?;
                    // From here on settle uses the compared commit, not the branch name:
                    // a branch that moves now can't bring in files nobody accepted.
                    merged_ref = accepted.merged_commit;
                    left_out = accepted.left_out;
                    merged_with_changes = accepted.merged_with_changes;
                    accepted_lists = Some((left_out.clone(), merged_with_changes.clone()));
                }
                let mut merged_ref_read = None;
                let mut campaign_tip = None;
                let mut landing_found = false;
                let mut landing_gap = None;
                let mut landing_note = None;
                if let Some(branch) = campaign_branch.as_deref() {
                    let check = crate::worktree::check_campaign_settlement(crate::worktree::CampaignSettlementInput {
                        repo_path: &context.repo_path,
                        slice: &work_id,
                        delivery_tip: &provenance_ref,
                        delivery_base: &worktree.base_sha,
                        merged_ref: &merged_ref,
                        branch,
                        check_requested_ancestry: !owner_attested,
                        partial_paths: partial.then_some(crate::worktree::PartialIntegrationPaths {
                            left_out: &left_out,
                            merged_with_changes: &merged_with_changes,
                            declared_delivery_paths: declared_delivery_paths.as_deref(),
                        }),
                    }).map_err(|error| ManagerOpError { code: error.code, message: error.message })?;
                    let tip = check.branch_tip;
                    merged_ref = check.merged_commit;
                    merged_ref_read = Some(check.merged_ref_read);
                    match check.landing {
                        crate::worktree::CampaignLanding::AtMergedRef => landing_found = true,
                        crate::worktree::CampaignLanding::Earlier(commit) => {
                            landing_note = Some(format!(
                                "delivery landed at {commit}; later commits on {branch} up to {tip} edit its files again"
                            ));
                            merged_ref = commit;
                            landing_found = true;
                        }
                        crate::worktree::CampaignLanding::NotFound(gap) => landing_gap = Some(gap),
                    }
                    campaign_tip = Some(tip);
                }
                let expected_integration_head = match expected_integration_head_param.or(campaign_tip) {
                    // Unintegrated acceptance makes no integration claim or expected-head check.
                    _ if accept_unintegrated => String::new(),
                    Some(head) => head,
                    None => match effective_integration_ref {
                        Some(reference) => crate::worktree::repository_ref_sha(&context.repo_path, reference)
                            .map_err(|error| ManagerOpError::invalid(format!(
                                "campaign integration ref {reference} does not resolve: {error}"
                            )))?,
                        None => crate::worktree::current_repo_head(&context.repo_path).map_err(|refusal| {
                            ManagerOpError {
                                code: refusal.code,
                                message: refusal.message,
                            }
                        })?,
                    },
                };
                let integration_head_at = std::time::Instant::now();
                Ok::<_, ManagerOpError>(SettlementGitPlan {
                    campaign_branch_ref,
                    expected_integration_head,
                    integration_head_at,
                    provenance_ref,
                    requested_merged_ref,
                    merged_ref,
                    merged_ref_read,
                    landing_found,
                    landing_gap,
                    landing_note,
                    declared_delivery_paths,
                    accepted_lists,
                })
            })
            .await??
        };
        let SettlementGitPlan {
            campaign_branch_ref,
            expected_integration_head,
            integration_head_at,
            provenance_ref,
            requested_merged_ref,
            merged_ref,
            merged_ref_read,
            landing_found,
            landing_gap,
            landing_note,
            declared_delivery_paths,
            accepted_lists,
        } = plan;
        let (left_out, merged_with_changes) =
            accepted_lists.unwrap_or((left_out, merged_with_changes));
        timing.phase_at("integration_head", integration_head_at);
        let effective_integration_ref = campaign_branch_ref
            .as_deref()
            .or(context.integration_ref.as_deref());
        timing.phase("delivery_provenance");
        let mut git = SettlementGitInput {
            repo_path: context.repo_path.clone(),
            merged_ref: merged_ref.clone(),
            expected_integration_head: expected_integration_head.clone(),
            git_effect_policy: policy,
            left_out: left_out.clone(),
            merged_with_changes: merged_with_changes.clone(),
            superseded_branch: superseded_branch.clone(),
            idempotency_key: idempotency_key.clone(),
            integration_ref: effective_integration_ref.map(str::to_owned),
            delivery_tip: provenance_ref.clone(),
            delivery_base: worktree.base_sha.clone(),
        };
        // Preparing internal docs, verifying the Git effect and reading both
        // commit trees run on the blocking pool, not an async worker.
        let comparison_note = Arc::new(std::sync::OnceLock::new());
        let preparation = {
            let comparison_note = Arc::clone(&comparison_note);
            let runtime = self.clone();
            let git = git.clone();
            let task_id = task_id.to_owned();
            let work_id = work_id.clone();
            let worktree = worktree.clone();
            let internal_doc_left_out = internal_doc_left_out.clone();
            let declared_delivery_paths = declared_delivery_paths.clone();
            let owner_attested = owner_attestation.is_some();
            let landing_gap = landing_gap.clone();
            let provenance_ref = provenance_ref.clone();
            let merged_ref = merged_ref.clone();
            let task_prompt = task.prompt.clone().unwrap_or_default();
            settlement_off_runtime(timing.writer_wait.clone(), SettlementPhase::Preparing, move || {
                #[cfg(any(test, feature = "test-support"))]
                settlement_threads::record(&task_id, "verify");
                let mut marks = Vec::new();
                crate::execution_binding::recheck_local(&worktree)?;
                let internal_docs = runtime.prepare_accepted_delivery_internal_docs(
                    Some(task_id.as_str()),
                    &work_id,
                    &git.repo_path,
                    Some(&worktree.path),
                    &internal_doc_left_out,
                )?;
                marks.push(("internal_docs_prepare", std::time::Instant::now()));
                let verified = crate::worktree::prepare_settlement_git_effect(
                    git.input(),
                    declared_delivery_paths.as_deref(),
                    derive_partial_with_notes,
                )
                .map_err(|refusal| {
                    let item_message = refusal.message_for_item(&work_id);
                    let note = refusal.comparison_for_item(&work_id);
                    let message = if refusal.code == "not_integrated" {
                        // The landing diagnostic already includes the ref read, the closest
                        // campaign commit and a bounded comparison. Don't repeat them here.
                        match (landing_gap.as_deref(), merged_ref_read.as_deref()) {
                            (Some(gap), _) => {
                                format!("{gap}{}", note.as_deref().unwrap_or_default())
                            }
                            (None, Some(read)) => format!("{read}. {item_message}"),
                            (None, None) => item_message,
                        }
                    } else {
                        item_message
                    };
                    if let Some(note) = note {
                        let _ = comparison_note.set(note);
                    }
                    if owner_attested && refusal.code == "not_integrated" {
                        // An attestation is only as good as the containment check. Containment
                        // is judged by content, so a rebased or squashed merge can still fail
                        // here when its owner changed some delivered paths; the appended
                        // comparison names them, and naming each in merged_with_changes or
                        // left_out settles the delivery as a partial attestation.
                        return ManagerOpError {
                            code: "owner_attestation_not_integrated",
                            message: format!(
                                "merged_ref {} does not hold execution {task_id}'s delivery (branch tip {provenance_ref}). {} If the delivery is not merged yet, merge it and settle with that commit. If it was merged with changes (a rebase, a conflict fix or hand edits), settle again with the same merged_ref and notes, and name each differing path in merged_with_changes or left_out.",
                                merged_ref, message
                            ),
                        };
                    }
                    ManagerOpError {
                        code: refusal.code,
                        message,
                    }
                })?;
                marks.push(("verify_git_effect", std::time::Instant::now()));
                let item = runtime
                    .ctx.store
                    .get_item(&work_id)
                    .map_err(ManagerOpError::store)?
                    .ok_or_else(|| ManagerOpError::invalid("unknown work item"))?;
                let source_tree = crate::worktree::commit_tree(&git.repo_path, &worktree.base_sha)
                    .map_err(|refusal| ManagerOpError {
                        code: refusal.code,
                        message: refusal.message,
                    })?;
                let head_tree =
                    crate::worktree::commit_tree(&git.repo_path, &verified.resolved_merged_ref)
                        .map_err(|refusal| ManagerOpError {
                            code: refusal.code,
                            message: refusal.message,
                        })?;
                let digest = |value: &str| format!("{:x}", Sha256::digest(value.as_bytes()));
                let candidate_identity =
                    prefrontal_core::work_graph::types::CandidateIdentityV1::from_identity_fields(
                        crate::worktree::repository_root(&git.repo_path)
                            .map_err(|error| ManagerOpError::invalid(error.to_string()))?,
                        worktree.base_sha.clone(),
                        source_tree.clone(),
                        worktree.base_sha.clone(),
                        source_tree,
                        // Standalone items have no dispatch ordinal; their single execution is
                        // generation 1 for the immutable candidate identity.
                        generation.unwrap_or(1),
                        verified.resolved_merged_ref.clone(),
                        head_tree,
                        digest(&task_prompt),
                        digest(item.acceptance_criteria.as_deref().unwrap_or_default()),
                        digest(item.description.as_deref().unwrap_or_default()),
                    )
                    .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
                marks.push(("candidate_identity", std::time::Instant::now()));
                Ok::<_, ManagerOpError>((internal_docs, verified, candidate_identity, marks))
            })
            .await?
        };
        if let Some(integration_ref) = context.integration_ref.as_deref().filter(|_| {
            !landing_found
                && !partial
                && preparation.as_ref().is_err_and(|error| {
                    matches!(
                        error.code,
                        "not_integrated" | "line_equivalence_search_cut_off"
                    )
                })
        }) {
            let conflict_paths = Self::campaign_integration_conflict_paths_off_runtime(
                context.repo_path.clone(),
                expected_integration_head.clone(),
                provenance_ref.clone(),
            )
            .await
            .map_err(|detail| ManagerOpError {
                code: "integration_verification_failed",
                message: detail,
            })?;
            if !conflict_paths.is_empty() {
                // The landing comparison already lists uncontained delivery paths
                // and explains partial settlement; do not repeat either section.
                let detail = landing_gap.unwrap_or_else(|| format!(
                    "Conflicting files: {}\nA hand-resolved partial settlement may list exactly these paths in merged_with_changes or left_out. Resolve the conflict in a review worktree before settling.",
                    crate::worktree::comparison_path_summary(conflict_paths.iter().map(String::as_str)),
                ));
                return Err(ManagerOpError {
                    code: "integration_conflict",
                    message: format!(
                        "delivery {provenance_ref} conflicts with integration ref {integration_ref}. {detail}{}",
                        comparison_note.get().map_or("", String::as_str),
                    ),
                });
            }
        }
        let (internal_docs, verified, candidate_identity, marks) = preparation?;
        let mut merged_with_changes = merged_with_changes;
        let mut recheck_preparation = false;
        let automatic = match verified.derived_merged_with_changes {
            DerivedMergedChanges::None => None,
            DerivedMergedChanges::HandMerged(paths) => {
                partial = true;
                merged_with_changes = paths;
                git.merged_with_changes = merged_with_changes.clone();
                git.git_effect_policy = crate::worktree::GitEffectPolicy::Partial;
                None
            }
            DerivedMergedChanges::Ancestral(paths) => {
                partial = true;
                merged_with_changes = paths.clone();
                recheck_preparation = true;
                Some(paths)
            }
            DerivedMergedChanges::Explicit { paths, automatic } => {
                merged_with_changes = paths;
                partial = !left_out.is_empty() || !merged_with_changes.is_empty();
                recheck_preparation = true;
                (!automatic.is_empty()).then_some(automatic)
            }
        };
        let automatic_integration_note = automatic.as_deref().map(automatic_changes_note);
        let has_automatic_changes = automatic_integration_note.is_some();
        if recheck_preparation {
            git.merged_ref.clone_from(&verified.resolved_merged_ref);
        }
        let accepted_ref = (accept_unintegrated || partial)
            .then(|| crate::worktree::accepted_delivery_ref(task_id));
        for (name, at) in marks {
            timing.phase_at(name, at);
        }
        let absent_manifest_noise = verified.absent_manifest_noise.clone();
        let mut settlement_notes = opt_str(&params, "notes");
        let integration_notes = [
            landing_note,
            verified.integration_note,
            automatic_integration_note,
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
        let integration_note =
            (!integration_notes.is_empty()).then(|| integration_notes.join("; "));
        if let Some(note) = integration_note.as_deref() {
            settlement_notes = Some(match settlement_notes {
                Some(notes) => format!("{notes}\nIntegration: {note}"),
                None => format!("Integration: {note}"),
            });
        }
        if !absent_manifest_noise.is_empty() {
            let evidence = format!(
                "Absent manifest noise at integration:\n{}",
                absent_manifest_noise.join("\n")
            );
            settlement_notes = Some(match settlement_notes {
                Some(notes) => format!("{notes}\n{evidence}"),
                None => evidence,
            });
        }
        if let Some(attestation) = owner_attestation.as_ref() {
            let containment = if partial {
                format!(
                    "merged_ref {} holds the changes of its branch tip {provenance_ref} on every delivered path except those the owner named in merged_with_changes or left_out",
                    verified.resolved_merged_ref
                )
            } else {
                format!("merged_ref {} holds the changes of its branch tip {provenance_ref} on every delivered path", verified.resolved_merged_ref)
            };
            let evidence = format!(
                "Owner attested: no delivery declaration was recorded for execution {task_id}; {}. {containment}.",
                attestation.run_ended
            );
            settlement_notes = Some(match settlement_notes {
                Some(notes) => format!("{notes}\n{evidence}"),
                None => evidence,
            });
        }
        let settlement_input = SettleWorkItemInput {
            scorer_agent_id,
            // Pin the verified execution across the store transaction, rather
            // than letting a newly linked retry silently take its score.
            item_id: task_id.to_string(),
            execution_generation: generation,
            idempotency_key: idempotency_key.clone(),
            expected_state_version,
            merged_ref: verified.resolved_merged_ref,
            provenance_ref: provenance_ref.clone(),
            outside_graph: false,
            replaced_by: None,
            git_receipt: verified.git_receipt,
            integrated: !accept_unintegrated,
            accepted_ref: accepted_ref.clone(),
            left_out: left_out.clone(),
            merged_with_changes: merged_with_changes.clone(),
            candidate_identity,
            work_quality,
            unscored,
            notes: settlement_notes,
            evaluator_session_id: opt_str(&params, "callerSessionID")
                .or_else(|| opt_str(&params, "callerSession"))
                .or_else(|| opt_str(&params, "evaluator_session_id"))
                .or_else(|| opt_str(&params, "evaluatorSessionId")),
            attested_without_declaration: owner_attestation.is_some(),
        };
        let recovery = json!({
            "ownerPid": std::process::id(),
            "ownerIncarnation": self.ctx.store.change_feed().incarnation(),
            "repo": context.repo_path,
            "integrationRef": effective_integration_ref.unwrap_or("HEAD"),
            "expectedIntegrationHead": expected_integration_head,
            "acceptedRef": accepted_ref, "provenanceRef": provenance_ref,
            "idempotencyKey": idempotency_key,
        });
        // Preserve omitted files while the item is open, including after a failed
        // settlement. A successful settlement closes the item and releases the hold.
        if let Some(docs) = &internal_docs {
            let files = docs.reclaim_holds();
            if !files.is_empty() {
                let fresh = self
                    .ctx
                    .store
                    .get_task(task_id)
                    .map_err(ManagerOpError::store)?
                    .ok_or_else(|| {
                        ManagerOpError::invalid("execution disappeared before reclaim hold")
                    })?;
                let mut record: Value =
                    serde_json::from_str(fresh.worktree_json.as_deref().unwrap_or("null"))
                        .map_err(ManagerOpError::store)?;
                if record["path"] != worktree.path
                    || record["branch"] != worktree.branch
                    || record["repoRoot"] != worktree.repo_root
                    || record["baseSha"] != worktree.base_sha
                {
                    return Err(ManagerOpError::invalid(
                        "execution worktree changed before reclaim hold; retry settle",
                    ));
                }
                record["uncarriedReclaimHold"] = json!({
                    "outcome": "held", "worktreePath": worktree.path, "files": files,
                    "release": format!("work(action=\"discard\", id=\"{task_id}\", notes=\"Uncarried files copied or no longer needed; release worktree\")"),
                });
                if !matches!(
                    self.ctx
                        .store
                        .set_worktree(
                            task_id,
                            &record.to_string(),
                            fresh.worktree_version,
                            now_ms()
                        )
                        .map_err(ManagerOpError::store)?,
                    WorktreeCasOutcome::Applied { .. }
                ) {
                    return Err(ManagerOpError::invalid(
                        "execution worktree changed before reclaim hold; retry settle",
                    ));
                }
            }
        }
        // Finish fallback writes before claiming, but keep them private until the
        // claim fences competing settlements. A losing claimant only removes its temps.
        let worktree_staging = internal_docs
            .as_ref()
            .map(|docs| docs.stage_worktree_fallback())
            .transpose()
            .map_err(|refusal| ManagerOpError {
                code: refusal.code,
                message: refusal.message(&context.repo_path),
            })?;
        #[cfg(any(test, feature = "test-support"))]
        {
            ports.run_settlement_before_claim_hook(&work_id);
        }
        let claim = self
            .ctx
            .store
            .claim_work_settlement(&settlement_input, &recovery.to_string())
            .map_err(settlement_store_refusal)?;
        timing.phase("store_claim");
        // A completed concurrent settlement may be replayed by the store. Never
        // apply another Git effect after receiving its durable success record.
        if claim.outcome == "settled" {
            let mut value = serde_json::to_value(claim).map_err(ManagerOpError::store)?;
            if let Some(docs) = &internal_docs {
                value["internalDocsRollup"] = docs.settlement_display_rollup(&work_id);
            }
            value["alreadySettled"] = json!(true);
            if let Some(hold) = self
                .ctx
                .store
                .get_task(task_id)
                .map_err(ManagerOpError::store)?
                .and_then(|task| uncarried_files_reclaim_hold(self.ctx.store.as_ref(), &task))
            {
                value["worktreeReclaim"] = hold;
            }
            self.attach_settlement_next_action(&work_id, &mut value)?;
            timing.succeed();
            return Ok(crate::delivery_review::cap_settlement_reply(value));
        }
        let claim_guard = WorkSettlementClaimGuard {
            store: Arc::clone(&self.ctx.store),
            token: claim.operation_id.clone(),
            recovery,
            armed: true,
        };
        #[cfg(any(test, feature = "test-support"))]
        ports.run_settlement_after_claim_hook(&work_id);
        // The Git effect, the internal-docs copy and the success record run on
        // the blocking pool. The claim guard travels with that work, so a settle
        // future dropped while it runs cannot release the claim mid-apply.
        let (applied, mut claim_guard, internal_docs, marks) = {
            let store = Arc::clone(&self.ctx.store);
            let diagnostics = Arc::clone(&self.unshipped_settled_work);
            let mut git = git.clone();
            // Apply the exact merge commit admitted by the claim, not a branch
            // name that another Git writer may have moved since preparation.
            git.merged_ref = settlement_input.merged_ref.clone();
            let declared_delivery_paths = declared_delivery_paths.clone();
            let keep_accepted = accepted_ref.is_some();
            let task_id = task_id.to_owned();
            let provenance_ref = provenance_ref.clone();
            let worktree = worktree.clone();
            let operation_id = claim.operation_id.clone();
            let mut settlement_input = settlement_input;
            let mut claim_guard = claim_guard;
            settlement_off_runtime(
                timing.writer_wait.clone(),
                SettlementPhase::Claimed,
                move || {
                    #[cfg(any(test, feature = "test-support"))]
                    settlement_threads::record(&task_id, "apply");
                    let mut marks = Vec::new();
                    let applied = (|| {
                        let worktree_docs = internal_docs
                            .as_ref()
                            .zip(worktree_staging)
                            .map(|(docs, staged)| docs.publish_worktree_fallback(staged))
                            .transpose()
                            .map_err(|refusal| ManagerOpError {
                                code: refusal.code,
                                message: refusal.message(&git.repo_path),
                            })?;
                        let effect = if recheck_preparation {
                            // Recheck the same automatic inference and explicit listing
                            // against the integration branch head before recording them.
                            crate::worktree::prepare_settlement_git_effect(
                                git.input(),
                                declared_delivery_paths.as_deref(),
                                derive_partial_with_notes,
                            )
                        } else {
                            crate::worktree::verify_and_apply_git_effect_with_delivery_paths(
                                git.input(),
                                declared_delivery_paths.as_deref(),
                            )
                        }
                        .map_err(|refusal| ManagerOpError {
                            code: refusal.code,
                            message: refusal.message,
                        })?;
                        if keep_accepted {
                            crate::worktree::preserve_accepted_delivery(
                                &git.repo_path,
                                &task_id,
                                &provenance_ref,
                            )
                            .map_err(|refusal| ManagerOpError {
                                code: refusal.code,
                                message: refusal.message,
                            })?;
                        }
                        marks.push(("apply_git_effect", std::time::Instant::now()));
                        let copied_docs = internal_docs
                            .as_ref()
                            .map(|docs| docs.copy())
                            .transpose()
                            .map_err(|refusal| ManagerOpError {
                                code: refusal.code,
                                message: refusal.message(&git.repo_path),
                            })?;
                        marks.push(("internal_docs_copy", std::time::Instant::now()));
                        if let Some(docs) = &internal_docs {
                            settlement_input.notes =
                                docs.settlement_notes(settlement_input.notes.take());
                        }
                        if let Some(copied) = copied_docs.as_ref() {
                            settlement_input.notes =
                                copied.settlement_notes(settlement_input.notes.take());
                        }
                        if let Some(copied) = worktree_docs.as_ref() {
                            settlement_input.notes =
                                copied.settlement_notes(settlement_input.notes.take());
                        }
                        // List files that remain only in the worker's checkout before
                        // scheduling its deletion.
                        if let Some(docs) = &internal_docs {
                            settlement_input.notes = settlement_uncarried_deletion_notes(
                                &worktree,
                                &docs.reclaim_holds(),
                                settlement_input.notes.take(),
                            );
                        }
                        settlement_input.git_receipt = effect.git_receipt;
                        marks.push(("uncarried_files_listing", std::time::Instant::now()));
                        let settled = store
                            .complete_work_settlement(&settlement_input, &operation_id)
                            .map_err(ManagerOpError::store)?;
                        diagnostics.request_if_settlement_in_window(
                            &store,
                            &settlement_input.item_id,
                            Some(&settled.operation_id),
                        );
                        if let Some(copied) = copied_docs {
                            copied.commit();
                        }
                        if let Some(copied) = worktree_docs {
                            copied.commit();
                        }
                        Ok::<_, ManagerOpError>(settled)
                    })();
                    // Disarm beside the success record: if the settle future was
                    // dropped meanwhile, this guard is dropped with the result.
                    if applied.is_ok() {
                        claim_guard.armed = false;
                    }
                    (applied, claim_guard, internal_docs, marks)
                },
            )
            .await?
        };
        for (name, at) in marks {
            timing.phase_at(name, at);
        }
        let settled = match applied {
            Ok(settled) => settled,
            Err(error) => {
                let evidence = settlement_effect_evidence(
                    &claim_guard.recovery,
                    &format!("{}: {}", error.code, error.message),
                );
                self.ctx
                    .store
                    .fail_work_settlement(&claim.operation_id, &evidence.to_string())
                    .map_err(ManagerOpError::store)?;
                claim_guard.armed = false;
                let carry_failure = if error.code == "internal_doc_exists" {
                    format!(" Internal docs were not carried: {}.", error.message)
                } else {
                    String::new()
                };
                return Err(ManagerOpError { code: "settlement_partial_git_effect", message: format!("settlement did not record success; any moved refs are retained, not rolled back, and recorded for idempotent retry: {evidence}.{carry_failure} Re-read the item and retry settle") });
            }
        };
        timing.phase("store_transaction");
        self.ctx.activity.record_for_session(
            crate::activity_ledger::Activity::worker_settled(
                task_id,
                Some(&work_id),
                task.description.as_deref().unwrap_or(task_id),
                &settled.outcome,
                work_quality,
                Some(&settled.resolved_merged_ref),
                !settled.integrated
                    || !settled.left_out.is_empty()
                    || !settled.merged_with_changes.is_empty(),
            ),
            Arc::clone(&self.ctx.store),
            task.parent_session_id.as_deref(),
        );
        // Publish the worker scopes the settlement closed in its commit.
        crate::scope_owner::scope_set_changed();
        // Re-read the execution before scheduling cleanup. The settlement leaves
        // it unfinalized if another item still needs it.
        let finalized_task = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| {
                ManagerOpError::invalid("linked execution is missing after settlement")
            })?;
        let close_execution = finalized_task.finalized_at.is_some()
            && !self
                .ctx
                .store
                .execution_has_open_work_item(task_id)
                .map_err(ManagerOpError::store)?;
        if let Some(session_id) = finalized_task
            .session_id
            .as_deref()
            .filter(|_| close_execution)
        {
            crate::persona::role::pin::store::release_spawn_session(session_id);
        }
        // The finalized-worker reconciler also resumes session closure after a crash.
        // Opening a host channel or waiting for its abort acknowledgement is cleanup,
        // not a condition of the already-committed settlement.
        let close_work = self.clone();
        let close_task = finalized_task.clone();
        let close_effect =
            settlement_worker_session_close_effect_id(&work_id, &settled.operation_id);
        timing.phase("store_activity");
        let mut value = serde_json::to_value(settled)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        if let Some(docs) = &internal_docs {
            value["internalDocsRollup"] = docs.settlement_display_rollup(&work_id);
        }
        // Name the ref the caller passed and the commit it was recorded as, so a
        // branch name that resolved somewhere unexpected is visible right away.
        if !absent_manifest_noise.is_empty() {
            value["absentManifestNoise"] = json!(absent_manifest_noise);
        }
        if let Some(note) = integration_note.as_deref() {
            value["integration"] = json!(note);
        }
        value["recordedMergedRef"] = json!({
            "requested": requested_merged_ref,
            "sha": value["resolvedMergedRef"].clone(),
        });
        if close_execution {
            value["worktreeReclaim"] = json!({ "outcome": "scheduled" });
            if let Some(hold) =
                uncarried_files_reclaim_hold(self.ctx.store.as_ref(), &finalized_task)
            {
                value["worktreeReclaim"] = hold;
            }
        }
        if let Some(attestation) = owner_attestation.as_ref() {
            value["declaration"] = json!(format!(
                "none recorded: execution {task_id} never delivered a declaration to core, so this settlement rests on the owner's attestation and the merged_ref containment check; {}",
                attestation.run_ended
            ));
            value["withdrawnAsks"] = json!(attestation.stall_asks);
        }
        if let Some(reference) = accepted_ref.as_deref() {
            if close_execution {
                value["worktreeReclaim"]["deliveryKeptAt"] = json!(reference);
            }
            let tip = value["resolvedMergedRef"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            if partial && !has_automatic_changes {
                value["integration"] =
                    json!(crate::delivery_review::partial_integration_description(
                        &tip,
                        &merged_with_changes,
                        &left_out
                    ));
            } else if !partial {
                value["integration"] = json!(format!("not integrated: the delivery {tip} was accepted without a merge and stays reachable at {reference} after its task branch is reclaimed"));
            }
        }
        self.attach_settlement_next_action(&work_id, &mut value)?;
        let value = crate::delivery_review::cap_settlement_reply(value);
        timing.phase("build_reply");
        #[cfg(any(test, feature = "test-support"))]
        crate::task_lifecycle::closeout_ordering::reply_built(task_id, &value);
        // Start cleanup only after the reply is built, so its disk and store work
        // cannot compete with assembling the durable settlement receipt. The
        // finalized row remains the reclaim queue if core exits before scheduling.
        if close_execution {
            tokio::spawn(async move {
                if let Err(error) = Box::pin(
                    close_work.emit_finalized_worker_session_close(&close_task, close_effect),
                )
                .await
                {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: settled worker close deferred to recovery: {error:?}");
                }
            });
        }
        timing.phase("schedule_worker_session_close");
        if let Some(worktree) = parse_worktree(&finalized_task).filter(|_| close_execution) {
            if !uncarried_files_retain_checkout(self.ctx.store.as_ref(), &finalized_task) {
                ports.schedule_worktree_removal(
                    task_id,
                    worktree,
                    finalized_task.worktree_version,
                    true,
                    "finalized-settlement",
                );
            }
        }
        timing.phase("schedule_reclaim");
        self.close_older_executions(ports, task_id).await;
        timing.succeed();
        Ok(value)
    }

    /// Older failures named their commits without retaining the observation on
    /// the task row. Resolve surviving Git refs before opening a database write
    /// transaction, then persist the observation before selecting a delivery.
    pub async fn recover_undeclared_delivery_tips(
        &self,
        ports: &dyn WorkPorts,
        id: &str,
    ) -> Result<(), ManagerOpError> {
        let item = if id.starts_with("bg_") {
            self.ctx
                .store
                .work_item_for_execution(id)
                .map_err(ManagerOpError::store)?
        } else {
            Some(id.to_string())
        };
        let Some(item) = item else {
            return Ok(());
        };
        if self
            .ctx
            .store
            .delivery_execution_cursor(&item)
            .map_err(ManagerOpError::store)?
            .is_some()
        {
            return Ok(());
        }
        let executions = if id.starts_with("bg_") {
            vec![id.to_string()]
        } else {
            self.ctx
                .store
                .executions(&item)
                .map_err(ManagerOpError::store)?
        };
        for execution in executions {
            let Some(task) = self
                .ctx
                .store
                .get_task(&execution)
                .map_err(ManagerOpError::store)?
            else {
                continue;
            };
            if !is_terminal_state_token(task.task_state.as_deref().unwrap_or(&task.status_snapshot))
            {
                continue;
            }
            let run_started_at = task.started_at.unwrap_or(task.time_created);
            let metadata = task
                .worktree_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
            // A ref alone cannot rebind a previous run's observation. A
            // current-run tip is already durable and needs no Git recovery.
            if metadata.as_ref().is_none_or(|value| {
                value["tipRunStartedAt"]
                    .as_i64()
                    .is_some_and(|started| started != run_started_at)
                    || (value["tipRunStartedAt"].as_i64() == Some(run_started_at)
                        && value["tipRecordedAt"]
                            .as_i64()
                            .is_some_and(|at| at >= run_started_at)
                        && value["tipSha"]
                            .as_str()
                            .is_some_and(|tip| !tip.trim().is_empty()))
            }) {
                continue;
            }
            if self
                .ctx
                .store
                .get_result(&execution)
                .map_err(ManagerOpError::store)?
                .as_ref()
                .is_some_and(|result| crate::delivery::current_run_delivery(result, run_started_at))
            {
                continue;
            }
            let Some(worktree) = parse_worktree(&task) else {
                continue;
            };
            // Recovery is best effort: when the recorded repository can't be
            // verified, run no Git there. Settle's own repository check then
            // refuses with the reason (repository unavailable or mismatched).
            if crate::execution_binding::verify(
                ports.projects_consumer().as_ref(),
                self.ctx.store.as_ref(),
                &worktree,
                true,
            )
            .await
            .is_err()
            {
                continue;
            }
            let probe = task.clone();
            if let Some(commits) = git_probe_off_runtime(move || {
                crate::delivery_review::task_record_branch_commits(&probe)
            })
            .await
            .flatten()
            {
                self.record_execution_tip(&task, &commits.tip)?;
            }
        }
        Ok(())
    }

    /// Decide whether a settle may proceed for an execution that core still counts
    /// as live and whose current run delivered no declaration. Returns `None` when
    /// the ordinary settle rules apply (a declaration was captured, or core already
    /// recorded the run's end). Otherwise the run must be over and the caller must
    /// settle as an owner attestation: merged_ref and notes, plus a score unless the
    /// owner explicitly accepts without judgment.
    #[allow(clippy::too_many_arguments)]
    pub async fn undeclared_execution_attestation(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        work_id: &str,
        declared: bool,
        policy: crate::worktree::GitEffectPolicy,
        merged_ref: Option<&str>,
        has_notes: bool,
        work_quality: Option<i64>,
        unscored: bool,
    ) -> Result<Option<UndeclaredExecutionAttestation>, ManagerOpError> {
        let terminal = |state: Option<&str>| state.is_some_and(is_terminal_state_token);
        let task_state = task.task_state.as_deref();
        if declared || (terminal(task_state) && terminal(Some(task.status_snapshot.as_str()))) {
            return Ok(None);
        }
        let task_id = task.background_task_id.as_str();
        let state = task_state
            .unwrap_or(task.status_snapshot.as_str())
            .to_string();
        let stall_asks: Vec<String> =
            AskStore::list_pending_parent_asks_for_task(self.ctx.store.as_ref(), task_id)
                .map_err(ManagerOpError::store)?
                .into_iter()
                .map(|ask| ask.request_id)
                .filter(|id| id.starts_with("contract-stall-"))
                .collect();
        let mut probe_failure = None;
        let run_ended = if terminal(task_state) || terminal(Some(task.status_snapshot.as_str())) {
            Some(format!("core recorded its run as {state}"))
        } else if let Some(ask) = stall_asks.first() {
            // Core records this ask only after the worker went idle and ignored
            // repeated finalization reminders, so the run is not progressing.
            Some(format!(
                "its completion stalled and contract-stall ask {ask} was waiting on the parent"
            ))
        } else if let (WorkerSubstrate::Broca | WorkerSubstrate::ThalamusOpencode, Some(session)) = (
            worker_substrate(task),
            task.session_id
                .as_deref()
                .filter(|session| !session.is_empty()),
        ) {
            // The same run.status probe that owner pause uses to report a run that
            // already finished while core is still reconciling it.
            match Box::pin(self.llm_runner_probe_missed_terminal(
                ports,
                task,
                session,
                now_ms(),
                true,
            ))
            .await
            {
                Ok(Some((_, snapshot))) => Some(format!(
                    "Broca reports its run {} ended ({})",
                    snapshot.run_id.as_deref().unwrap_or("unknown"),
                    snapshot
                        .state
                        .map(|state| format!("{state:?}").to_lowercase())
                        .unwrap_or_else(|| "terminal".into()),
                )),
                Ok(None) => None,
                Err(error) => {
                    probe_failure = Some(error.message);
                    None
                }
            }
        } else {
            None
        };
        let Some(run_ended) = run_ended else {
            return Err(ManagerOpError {
                code: "settle_execution_running",
                message: format!(
                    "Execution {task_id} is still {state} and has recorded no delivery declaration, so it cannot be settled. Steer it to finish and declare its delivery, or stop it with work(action=\"cancel\", id=\"{work_id}\") first.{}",
                    probe_failure
                        .map(|error| format!(" Its runner could not confirm the run ended: {error}"))
                        .unwrap_or_default()
                ),
            });
        };
        // The attestation rests on a nonempty merged_ref the delivery's content is
        // checked against. A partial settle is such a check too: every delivered
        // path that still differs at merged_ref must be named in merged_with_changes
        // or left_out. Acceptance without integration, a provenance merge, or a
        // missing merged_ref leaves nothing to check, so those still need a
        // declaration.
        let unmerged = !matches!(
            policy,
            crate::worktree::GitEffectPolicy::VerifyOnly
                | crate::worktree::GitEffectPolicy::Partial
        ) || merged_ref.is_none_or(|reference| reference.trim().is_empty());
        if unmerged {
            return Err(ManagerOpError {
                code: "owner_attestation_requires_merged_ref",
                message: format!(
                    "Execution {task_id} is {state}, its run is over ({run_ended}), and it recorded no delivery declaration. Settle it as an owner attestation: pass merged_ref (a commit that holds the delivery, by ancestry or identical content) and notes, and name in merged_with_changes or left_out each delivered path that differs there. Without a declaration it cannot be settled unintegrated."
                ),
            });
        }
        if !has_notes {
            return Err(ManagerOpError {
                code: "owner_attestation_requires_notes",
                message: format!(
                    "Execution {task_id} recorded no delivery declaration; an owner-attested settle requires notes saying why its merged commits are accepted without one."
                ),
            });
        }
        if work_quality.is_none() && !unscored {
            return Err(ManagerOpError::invalid(format!(
                "Execution {task_id} recorded no delivery declaration; an owner-attested settle still requires a score (work_quality), unless accepted with unscored=true."
            )));
        }
        Ok(Some(UndeclaredExecutionAttestation {
            run_ended,
            stall_asks,
        }))
    }

    pub fn attach_settlement_next_action(
        &self,
        item_id: &str,
        value: &mut Value,
    ) -> Result<(), ManagerOpError> {
        let context = self
            .ctx
            .store
            .settlement_context(item_id)
            .map_err(ManagerOpError::store)?;
        value["nextAction"] = if let Some(stamp_id) =
            context.stamp_item_id.filter(|id| id != item_id)
        {
            let stamp = self
                .ctx
                .store
                .settlement_context(&stamp_id)
                .map_err(ManagerOpError::store)?;
            if stamp.status != WorkItemStatus::Done && stamp.status != WorkItemStatus::Cancelled {
                json!(prefrontal_core_store::SpecVerificationLeaf {
                    id: stamp_id,
                    merged_ref: stamp.existing_merged_ref,
                }
                .waiting_message())
            } else {
                json!("verification is met; core closes the campaign automatically when all leaves are done")
            }
        } else if context.campaign_id.is_some() {
            json!("core closes the campaign automatically when all slices and verification leaves are done")
        } else {
            json!(format!("review the settlement state with work(action=\"show\", id=\"{item_id}\") before dispatching a follower"))
        };
        Ok(())
    }

    pub async fn task_lifecycle_work_restamp_op(
        &self,
        ports: &dyn WorkPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        if params.get("commit_map").is_some() || params.get("root").is_some() {
            return self.restamp_commit_map(ports, &params).await;
        }
        let work_id = string_param(&params, &["work_id", "workID", "workId", "id"])?;
        let raw_idempotency_key = string_param(&params, &["idempotency_key", "idempotencyKey"])?;
        let idempotency_key =
            prefrontal_core::work_graph::types::trailer_safe_idempotency_key(&raw_idempotency_key)
                .ok_or_else(|| ManagerOpError::invalid("idempotency_key is required"))?;
        // The fences are optional, exactly as for settle: absent, each is read
        // from the live row. The stamp being corrected is not named by the caller:
        // the store reads it inside its transaction and audits what it read. A
        // restamp touches no execution, so a supplied generation is validated as an
        // integer and otherwise unused.
        let expected_state_version_param =
            opt_i64_fence(&params, &["expected_state_version", "expectedStateVersion"])?;
        let _generation = opt_i64_fence(&params, &["generation", "executionGeneration"])?;
        let unintegrated = match params.get("unintegrated") {
            None => false,
            Some(Value::Bool(value)) => *value,
            Some(_) => {
                return Err(ManagerOpError::invalid(
                    "unintegrated must be true or false.",
                ))
            }
        };
        let changed_paths: Option<Vec<String>> = params
            .get("merged_with_changes")
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|_| {
                ManagerOpError::invalid("merged_with_changes must be a list of repository paths.")
            })?;
        let omitted_paths: Option<Vec<String>> = params
            .get("left_out")
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|_| ManagerOpError::invalid("left_out must be a list of repository paths."))?;
        let comparison =
            comparison_argument::parse(&params, true).map_err(ManagerOpError::invalid)?;
        let (mut changed_paths, mut omitted_paths) = match comparison {
            Some(_) => (None, None),
            None => (changed_paths, omitted_paths),
        };
        if unintegrated
            && (params.get("merged_ref").is_some()
                || changed_paths.is_some()
                || omitted_paths.is_some())
        {
            return Err(ManagerOpError::invalid("A restamp with unintegrated=true takes no merged_ref, merged_with_changes or left_out; it records the delivery as accepted without integration."));
        }
        let merged_ref = if unintegrated {
            String::new()
        } else {
            string_param(&params, &["merged_ref"])?
        };
        let expected_integration_head_param = opt_str(&params, "expected_integration_head")
            .or_else(|| opt_str(&params, "expectedIntegrationHead"));
        let reason = opt_str(&params, "reason")
            .or_else(|| opt_str(&params, "notes"))
            .filter(|reason| !reason.trim().is_empty())
            .ok_or_else(|| {
                ManagerOpError::invalid(
                    "work restamp requires notes saying why the settlement record changes.",
                )
            })?;
        let acceptance_correction = unintegrated
            || changed_paths.is_some()
            || omitted_paths.is_some()
            || comparison.is_some();
        let caller =
            opt_str(&params, "callerSessionID").or_else(|| opt_str(&params, "callerSession"));
        if self
            .ctx
            .store
            .get_campaign(&work_id)
            .map_err(ManagerOpError::store)?
            .is_some()
        {
            if unintegrated {
                return Err(ManagerOpError::invalid("A campaign-wide restamp requires merged_ref; restamp each slice by its own id to record it as unintegrated."));
            }
            let comparison = comparison.map(str::to_owned);
            let input = prefrontal_core_store::CampaignRestampInput {
                campaign_id: work_id,
                caller_session_id: caller.unwrap_or_default(),
                idempotency_key,
                merged_ref: merged_ref.clone(),
                notes: reason,
                paths: prefrontal_core_store::CampaignRestampPaths {
                    merged_with_changes: changed_paths,
                    left_out: omitted_paths,
                },
            };
            let store = Arc::clone(&self.ctx.store);
            let diagnostics = Arc::clone(&self.unshipped_settled_work);
            let (resolved, corrections) = crate::call_keepalive::blocking::run_until_cancel(
                crate::call_keepalive::work_sender(),
                move || {
                    let result = store.restamp_campaign(&input, |context| {
                        crate::worktree::verify_campaign_restamp(
                            context,
                            &input.campaign_id,
                            &input.merged_ref,
                            &input.paths,
                            comparison.as_deref(),
                        )
                    });
                    if let Ok((_, corrections)) = &result {
                        for correction in corrections {
                            diagnostics.request_if_settlement_in_window(
                                &store,
                                &correction.item_id,
                                None,
                            );
                        }
                    }
                    result
                },
            )
            .await
            .map_err(ManagerOpError::store)?
            .map_err(|error| ManagerOpError {
                code: "restamp_refused",
                message: error.to_string(),
            })?;
            return Ok(json!({
                "outcome": "restamped", "phase": "store_completed",
                "resolvedMergedRef": resolved,
                "recordedMergedRef": { "requested": merged_ref, "sha": resolved },
                "affectedItemIds": corrections.iter().map(|correction| &correction.item_id).collect::<Vec<_>>(),
                "corrections": corrections,
                "nextAction": "Every settled slice now records this commit as where it shipped; corrections lists each slice's old and new commit.",
            }));
        }
        let context = self
            .ctx
            .store
            .settlement_context(&work_id)
            .map_err(ManagerOpError::store)?;
        let recorded = self
            .ctx
            .store
            .completed_settlement(&work_id, context.execution_generation)
            .map_err(ManagerOpError::store)?;
        let acceptance_correction =
            acceptance_correction || recorded.as_ref().is_some_and(|record| !record.integrated);
        if acceptance_correction {
            if context.status != WorkItemStatus::Done {
                return Err(ManagerOpError::invalid(
                    "Only a settled item can have its integration record corrected.",
                ));
            }
            self.ctx
                .store
                .require_restamp_owner(&work_id, caller.as_deref().unwrap_or_default())
                .map_err(|error| ManagerOpError {
                    code: "permission_denied",
                    message: error.to_string(),
                })?;
        }
        let worktree: crate::worktree::TaskWorktree = context
            .execution_worktree_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .ok_or_else(|| ManagerOpError {
                code: "execution_binding_missing",
                message: "restamp requires captured execution provenance".into(),
            })?;
        if context.repo_path != worktree.repo_root {
            return Err(ManagerOpError::invalid("settlement_repository_mismatch"));
        }
        crate::execution_binding::verify(
            ports.projects_consumer().as_ref(),
            self.ctx.store.as_ref(),
            &worktree,
            true,
        )
        .await?;
        let expected_integration_head =
            match expected_integration_head_param {
                _ if unintegrated => String::new(),
                Some(head) => head,
                None => match context.integration_ref.as_deref() {
                    Some(reference) => {
                        crate::worktree::repository_ref_sha(&context.repo_path, reference).map_err(
                            |error| {
                                ManagerOpError::invalid(format!(
                        "campaign integration ref {reference} does not resolve: {error}"
                    ))
                            },
                        )?
                    }
                    None => crate::worktree::current_repo_head(&context.repo_path).map_err(
                        |refusal| ManagerOpError {
                            code: refusal.code,
                            message: refusal.message,
                        },
                    )?,
                },
            };
        crate::execution_binding::recheck_local(&worktree)?;
        if acceptance_correction && recorded.is_none() {
            return Err(ManagerOpError::invalid(
                "This item has no completed settlement to correct.",
            ));
        }
        let declared_delivery_paths = context
            .execution_task_id
            .as_deref()
            .map(|task| self.ctx.store.get_current_run_result(task))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten()
            .and_then(|result| result.result_text)
            .map(|text| crate::delivery::work_surface_delivery_value(Some(&text)))
            .and_then(|value| {
                value
                    .get("changed_files")
                    .or_else(|| value.get("changedFiles"))
                    .and_then(Value::as_array)
                    .cloned()
            })
            .map(|paths| {
                paths
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|path| !crate::internal_docs::is_carried_path(path))
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            });
        let delivery_tip = recorded
            .as_ref()
            .map(|record| record.provenance_ref.as_str())
            .or(context.existing_provenance_ref.as_deref());
        let mut checked_ref = merged_ref.clone();
        if let Some(id) = comparison {
            let delivery_tip = delivery_tip.ok_or_else(|| {
                ManagerOpError::invalid("This item has no delivery to restamp against.")
            })?;
            let accepted = crate::worktree::accept_comparison(&crate::worktree::ComparisonClaim {
                id,
                item_id: &work_id,
                repo_path: &context.repo_path,
                merged_ref: &merged_ref,
                campaign_branch: None,
                delivery_tip,
                delivery_base: &worktree.base_sha,
                declared_delivery_paths: declared_delivery_paths.as_deref(),
                records_later_edits: false,
                restamp: true,
            })
            .map_err(|refusal| ManagerOpError {
                code: refusal.code,
                message: refusal.message_for_item(&work_id),
            })?;
            // Verify the compared commit itself, even if the branch moves meanwhile.
            checked_ref = accepted.merged_commit;
            changed_paths = Some(accepted.merged_with_changes);
            omitted_paths = Some(accepted.left_out);
        }
        let left_out = omitted_paths.as_deref().unwrap_or_else(|| {
            recorded
                .as_ref()
                .map(|record| record.left_out.as_slice())
                .unwrap_or_default()
        });
        let merged_with_changes = changed_paths.as_deref().unwrap_or_else(|| {
            recorded
                .as_ref()
                .map(|record| record.merged_with_changes.as_slice())
                .unwrap_or_default()
        });
        // Advancing an integration anchor preserves the reviewer's accepted partial
        // delivery. It must not demand identical content for hand-merged paths.
        // Use the verified acceptance receipt, not a possibly incorrect stamp.
        // Correcting an unintegrated acceptance or its partial paths establishes
        // a new reviewed anchor; other ref-only corrections preserve that proof.
        let corrections = self
            .ctx
            .store
            .list_work_stamp_corrections(&work_id)
            .map_err(ManagerOpError::store)?;
        let accepted_anchor = recorded
            .as_ref()
            .filter(|record| record.integrated)
            .map(|record| {
                corrections
                    .iter()
                    .rev()
                    .find(|correction| {
                        correction.merged_with_changes.is_some()
                            || correction.left_out.is_some()
                            || correction.old_integrated == Some(false)
                    })
                    .and_then(|correction| correction.new_ref.as_deref())
                    .unwrap_or(record.resolved_merged_ref.as_str())
            });
        let preserves_anchor = changed_paths.is_none()
            && omitted_paths.is_none()
            && accepted_anchor.is_some_and(|old| {
                crate::worktree::ref_contains_commit(&context.repo_path, old, &merged_ref)
            });
        let partial = !left_out.is_empty() || !merged_with_changes.is_empty();
        let verified = if unintegrated {
            None
        } else {
            Some(
                crate::worktree::prepare_restamp_git_effect(
                    crate::worktree::VerifyAndApplyGitEffectInput {
                        repo_path: &context.repo_path,
                        merged_ref: &checked_ref,
                        expected_integration_head: &expected_integration_head,
                        git_effect_policy: if partial && !preserves_anchor {
                            crate::worktree::GitEffectPolicy::Partial
                        } else {
                            crate::worktree::GitEffectPolicy::VerifyOnly
                        },
                        left_out,
                        merged_with_changes,
                        superseded_branch: None,
                        idempotency_key: &idempotency_key,
                        integration_ref: context.integration_ref.as_deref(),
                        // An anchor's descendant carries the accepted integration as-is.
                        // Otherwise re-verify the original delivery and its partial lists.
                        delivery_tip: if preserves_anchor {
                            accepted_anchor
                        } else {
                            delivery_tip
                        },
                        delivery_base: Some(worktree.base_sha.as_str()),
                    },
                    declared_delivery_paths.as_deref(),
                    preserves_anchor,
                )
                .map_err(|refusal| ManagerOpError {
                    code: refusal.code,
                    message: refusal.message_for_item(&work_id),
                })?,
            )
        };
        let accepted_ref = if acceptance_correction {
            let record = recorded.as_ref().expect("settled acceptance checked above");
            let task = context.execution_task_id.as_deref().ok_or_else(|| {
                ManagerOpError::invalid("This item has no delivery to restamp against.")
            })?;
            Some(
                crate::worktree::preserve_accepted_delivery(
                    &context.repo_path,
                    task,
                    &record.provenance_ref,
                )
                .map_err(|refusal| ManagerOpError {
                    code: refusal.code,
                    message: refusal.message,
                })?,
            )
        } else {
            None
        };
        // Two restamps of one item serialize here: the state version the store write
        // fences on is read under this lock, right before the write, so a second
        // restamp that verified its ref while the first was writing reads the first's
        // version and audits the first's ref instead of losing a compare-and-set to it.
        // The lock covers only these two store calls, never the git verification above.
        let outcome = {
            let _serialized = RESTAMP_WRITE_LOCK
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let expected_state_version = match expected_state_version_param {
                Some(version) => version,
                None if acceptance_correction => context.state_version,
                None => {
                    self.ctx
                        .store
                        .settlement_context(&work_id)
                        .map_err(ManagerOpError::store)?
                        .state_version
                }
            };
            self.ctx.store.restamp_work_item(&RestampWorkItemInput {
                item_id: work_id,
                commit_map_sha256: None,
                idempotency_key,
                expected_state_version,
                new_ref: verified.map(|verified| verified.resolved_merged_ref),
                reason,
                caller_session_id: caller,
                merged_with_changes: changed_paths,
                left_out: omitted_paths,
                accepted_ref,
            })
        }
        .map_err(|error| {
            // A refusal the store names (stale version, downstream effects)
            // is the caller's to act on, not a storage failure.
            let message = error.to_string();
            ManagerOpError {
                code: if message.contains("restamp refused:") {
                    "restamp_refused"
                } else {
                    "store_error"
                },
                message,
            }
        })?;
        self.unshipped_settled_work.request_if_settlement_in_window(
            &self.ctx.store,
            &outcome.correction.item_id,
            None,
        );
        let mut value = serde_json::to_value(outcome)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        value["recordedMergedRef"] = json!({
            "requested": merged_ref,
            "sha": value["resolvedMergedRef"].clone(),
        });
        value["nextAction"] = if acceptance_correction {
            json!("Correction recorded. The settlement and its score are unchanged, and the change shows in the item's history.")
        } else {
            json!("review affected work state before any downstream dispatch")
        };
        Ok(value)
    }

    pub async fn task_lifecycle_finalize_op(
        &self,
        ports: &dyn WorkPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.task_lifecycle_finalize_as(ports, params, None).await
    }

    pub async fn task_lifecycle_finalize_as(
        &self,
        ports: &dyn WorkPorts,
        params: Value,
        scorer_agent_id: Option<String>,
    ) -> Result<Value, ManagerOpError> {
        let task_id = req_str(&params, "backgroundTaskId")?;
        let task = self
            .ctx
            .store
            .get_task(&task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .ok_or_else(|| ManagerOpError {
                code: "not_found",
                message: format!("Background task not found: {task_id}"),
            })?;

        if let Some(check) = finalize_precondition(&task) {
            return Ok(check);
        }

        let mut worktree_removal_scheduled = false;
        if let Some(wt) = parse_worktree(&task) {
            crate::execution_binding::verify(
                ports.projects_consumer().as_ref(),
                self.ctx.store.as_ref(),
                &wt,
                true,
            )
            .await?;
            // Validation gate (cheap git metadata reads) on the blocking pool: resolve HEAD, refuse
            // on uninspectable / uncommitted / unintegrated. Heavy REMOVAL is deferred to the
            // background after the latch is set.
            let wt_v = wt.clone();
            let verdict = crate::call_keepalive::blocking::run_until_cancel(
                crate::call_keepalive::work_sender(),
                move || finalize_validate_worktree(&wt_v),
            )
            .await
            .map_err(|e| ManagerOpError::store(format!("worktree validate join: {e}")))?;
            if let FinalizeVerdict::Reject { code, error } = verdict {
                return Ok(json!({ "ok": false, "code": code, "error": error }));
            }

            // Re-check after the validation awaits: a concurrent prompt could have revived the task,
            // or another finalize/discard could have finalized it.
            let recheck = self
                .ctx
                .store
                .get_task(&task_id)
                .map_err(|e| ManagerOpError::store(e.to_string()))?
                .unwrap_or(task.clone());
            if let Some(check) = finalize_precondition(&recheck) {
                return Ok(check);
            }
            worktree_removal_scheduled = true;
        }

        // Latch finalized_at FIRST (unpromptable) before scheduling removal, so no prompt path can
        // start a worker in a worktree about to be torn down. TERMINAL-GUARDED first-writer-wins:
        // a concurrent follow-up (claim_follow_up flips terminal → running) must make this latch
        // LOSE: the plain finalized_at-IS-NULL latch would stamp a running task and tear down its
        // live worktree.
        let now = now_ms();
        match self
            .ctx
            .store
            .mark_finalized_if_terminal(&task_id, FinalizeDisposition::Accept, now)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .outcome
        {
            prefrontal_core::manager::store::FinalizeLatchOutcome::Latched => {}
            prefrontal_core::manager::store::FinalizeLatchOutcome::AlreadyFinalized => {
                return Ok(already_finalized_reply(
                    &task,
                    format!("Task already finalized: {task_id}"),
                ));
            }
            prefrontal_core::manager::store::FinalizeLatchOutcome::RunChanged => {
                return Ok(reviewed_run_changed());
            }
            prefrontal_core::manager::store::FinalizeLatchOutcome::TaskActive => {
                return Ok(
                    json!({ "ok": false, "code": "task_active", "error": format!("Task is no longer terminal (a follow-up revived it): {task_id}") }),
                );
            }
        }
        if let Some(session_id) = task.session_id.as_deref() {
            crate::persona::role::pin::store::release_spawn_session(session_id);
        }
        // Older dispatch rows may not have been settled by the finalize transaction. This
        // idempotent call repairs them and is also safe for rows settled by the transaction.
        if let Some(campaign_id) = self
            .ctx
            .store
            .settle_dispatch_accept(&task_id)
            .map_err(|error| ManagerOpError::store(error))?
        {
            // Settlement can make blocked dependents ready. Kick their campaign now;
            // the cadence recovery loop remains the crash backstop for this wake.
            ports.kick_consult(campaign_id);
        }
        // Cancel any outstanding asks for the now-finalized task (it can no longer answer).
        let _ = AskStore::mark_canceled_for_task(self.ctx.store.as_ref(), &task_id, now);

        if let Some(wt) = parse_worktree(&task) {
            ports.schedule_worktree_removal(&task_id, wt, task.worktree_version, true, "finalized");
        }
        let mut evaluation = Self::finalize_eval_input(&task, &params, "finalized", now);
        evaluation.scorer_agent_id = scorer_agent_id;
        self.record_task_evaluation(&evaluation);

        Ok(json!({
            "ok": true,
            "backgroundTaskId": task_id,
            "worktreeRemovalScheduled": worktree_removal_scheduled
        }))
    }

    /// DISCARD a terminal task the primary does not want to keep (`background_finalize(reject)`,
    /// and the clean exit when finalize refuses on unintegrated commits): force-remove the worktree
    /// AND branch (including unmerged commits: intentional data loss), stamp `finalized_at`
    /// (unpromptable), and record a negative eval. The result snapshot is preserved
    /// (`background_output` still works). Mirrors TS `discardTask`.
    pub async fn task_lifecycle_discard_op(
        &self,
        ports: &dyn WorkPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.task_lifecycle_discard_as(ports, params, None).await
    }

    pub async fn task_lifecycle_discard_as(
        &self,
        ports: &dyn WorkPorts,
        params: Value,
        scorer_agent_id: Option<String>,
    ) -> Result<Value, ManagerOpError> {
        let id = opt_str(&params, "backgroundTaskId").unwrap_or_default();
        let mut timing =
            crate::task_lifecycle::settlement_timing::SettlementTiming::for_action("discard", &id);
        let writer_wait = timing.writer_wait.clone();
        let result = writer_wait
            .scope(self.task_lifecycle_discard_timed_op(
                ports,
                params,
                scorer_agent_id,
                &mut timing,
            ))
            .await;
        timing.complete(match &result {
            Ok(value) if value["ok"] == false => "refused",
            Ok(_) => "success",
            Err(_) => "error",
        });
        result
    }

    pub async fn task_lifecycle_discard_timed_op(
        &self,
        ports: &dyn WorkPorts,
        params: Value,
        scorer_agent_id: Option<String>,
        timing: &mut crate::task_lifecycle::settlement_timing::SettlementTiming,
    ) -> Result<Value, ManagerOpError> {
        let task_id = req_str(&params, "backgroundTaskId")?;
        let mut task = self
            .ctx
            .store
            .get_task(&task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .ok_or_else(|| ManagerOpError {
                code: "not_found",
                message: format!("Background task not found: {task_id}"),
            })?;
        if let Some(item_id) = self
            .ctx
            .store
            .work_item_for_execution(&task_id)
            .map_err(ManagerOpError::store)?
        {
            timing.item_id(&item_id);
        }
        timing.phase("store_context");
        let slice_demand = self.rejected_slice_demand(&task_id, &params)?;

        if self
            .ctx
            .store
            .is_closed_older_execution(&task_id)
            .map_err(ManagerOpError::store)?
        {
            return Arc::new(self.clone())
                .task_lifecycle_cancel_op(ports.clone_work_ports(), params)
                .await;
        }

        if self.worker_is_paused(&task_id) && task.task_state.as_deref() == Some("running") {
            if let Some(tail) = self
                .finalize_terminal_durable(
                    ports,
                    &task,
                    TaskTransitionEvent::CancelTask,
                    "cancelled",
                    None,
                    false,
                    true,
                    true,
                )
                .await?
            {
                self.run_terminal_tail(ports, tail).await;
            }
            task = self
                .ctx
                .store
                .get_task(&task_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .unwrap_or(task);
        }

        // outcome: "rejected" = primary inspected the finished work and threw it away (negative
        // quality signal); "cancelled" = stopped without a quality judgement (default).
        let outcome = opt_str(&params, "outcome").unwrap_or_else(|| "cancelled".to_string());
        if task.finalized_at.is_some() {
            // A task close-out and an item close-out are separate decisions. Older discard
            // calls latched the failed task but left its standalone item open forever.
            let mut evaluation =
                WorkService::finalize_eval_input(&task, &params, &outcome, now_ms());
            evaluation.scorer_agent_id = scorer_agent_id.clone();
            match self
                .ctx
                .store
                .close_terminal_work_item(&evaluation, task.started_at)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            {
                prefrontal_core_store::TerminalWorkItemCloseOutcome::Closed => {
                    crate::scope_owner::scope_set_changed();
                    let title = task.description.as_deref().unwrap_or(&task_id);
                    let item_id = self
                        .ctx
                        .store
                        .work_item_for_execution(&task_id)
                        .ok()
                        .flatten();
                    let activity = match outcome.as_str() {
                        "rejected" => crate::activity_ledger::Activity::worker_rejected(
                            &task_id,
                            item_id.as_deref(),
                            title,
                            evaluation.work_quality,
                        ),
                        "cancelled" => crate::activity_ledger::Activity::worker_cancelled(
                            &task_id,
                            item_id.as_deref(),
                            title,
                        ),
                        _ => crate::activity_ledger::Activity::worker_discarded(
                            &task_id,
                            item_id.as_deref(),
                            title,
                        ),
                    };
                    self.ctx.activity.record_for_session(
                        activity,
                        Arc::clone(&self.ctx.store),
                        task.parent_session_id.as_deref(),
                    );
                    let still_needed = self
                        .ctx
                        .store
                        .execution_has_open_work_item(&task_id)
                        .map_err(ManagerOpError::store)?;
                    let reply = (!still_needed)
                        .then(|| self.release_retained_worktree(ports, &task, timing))
                        .flatten()
                        .unwrap_or_else(|| {
                            json!({
                                "ok": true,
                                "backgroundTaskId": task_id,
                                "worktreeRemovalScheduled": false,
                                "orphanedCommit": Value::Null,
                            })
                        });
                    self.close_older_executions(ports, &task_id).await;
                    return Ok(reply);
                }
                prefrontal_core_store::TerminalWorkItemCloseOutcome::TaskActive => {
                    return Ok(
                        json!({"ok": false, "code": "task_active", "error": "Work item has an active execution"}),
                    );
                }
                prefrontal_core_store::TerminalWorkItemCloseOutcome::RunChanged => {
                    return Ok(reviewed_run_changed());
                }
                prefrontal_core_store::TerminalWorkItemCloseOutcome::AlreadyClosed
                | prefrontal_core_store::TerminalWorkItemCloseOutcome::NotStandalone => {}
            }
        }
        if task.finalized_at.is_some() && outcome == "rejected" {
            let (recovery, next_slice_iq) = self
                .ctx
                .store
                .reject_campaign_delivery(
                    &task_id,
                    opt_str(&params, "notes").as_deref().unwrap_or_default(),
                    &slice_demand,
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?;
            if let Some(carrier) = campaign_recovery_carrier(recovery) {
                let mut reply = json!({
                    "ok": true,
                    "backgroundTaskId": task_id,
                    "worktreeRemovalScheduled": false,
                    "orphanedCommit": Value::Null,
                    "campaignRecovery": carrier,
                });
                if let Some(iq) = next_slice_iq {
                    reply["next"] = json!(slice_runs_again(iq));
                }
                return Ok(reply);
            }
        }
        if task.finalized_at.is_some() {
            if let Some(reply) = self.release_retained_worktree(ports, &task, timing) {
                return Ok(reply);
            }
        }
        if let Some(check) = finalize_precondition(&task) {
            return Ok(check);
        }
        let disposition = if outcome == "rejected" {
            FinalizeDisposition::Reject {
                notes: opt_str(&params, "notes").unwrap_or_default(),
                demand: Some(slice_demand),
            }
        } else {
            FinalizeDisposition::Discard
        };
        let reply = self.discard_inner_timed(
            ports,
            &task,
            &params,
            &outcome,
            disposition,
            scorer_agent_id,
            timing,
        )?;
        if reply["ok"] == true {
            self.close_older_executions(ports, &task_id).await;
        }
        Ok(reply)
    }

    /// The demand (`iq` and `eq`) an owner names while rejecting a campaign slice's delivery.
    /// Work that isn't a slice has no next run to ask them for, so there they are
    /// refused before anything is recorded.
    fn rejected_slice_demand(
        &self,
        task_id: &str,
        params: &Value,
    ) -> Result<SliceWorkerDemand, ManagerOpError> {
        let mut demand = SliceWorkerDemand::default();
        if params["outcome"] != "rejected" {
            return Ok(demand);
        }
        for (name, slot) in [("iq", &mut demand.iq), ("eq", &mut demand.eq)] {
            let value = &params[name];
            if value.is_null() {
                continue;
            }
            if !self
                .ctx
                .store
                .is_campaign_slice_task(task_id)
                .map_err(ManagerOpError::store)?
            {
                return Err(ManagerOpError::invalid(format!(
                    "work reject does not accept {name}."
                )));
            }
            let score = value
                .as_i64()
                .filter(|score| (0..=100).contains(score))
                .ok_or_else(|| {
                    ManagerOpError::invalid(format!("{name} must be an integer 0-100"))
                })?;
            *slot = Some(score);
        }
        Ok(demand)
    }

    pub fn broken_checkout_release_files(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        wt: &TaskWorktree,
    ) -> Result<Option<Vec<String>>, crate::execution_binding::BindingRefusal> {
        if !crate::worktree_reclaim::git_link_is_broken(Path::new(&wt.path)) {
            return Ok(None);
        }
        if !parse_worktree(task).is_some_and(|recorded| recorded.path == wt.path) {
            return Err(crate::execution_binding::BindingRefusal {
                code: "broken_checkout_recorded_path_mismatch",
                message: crate::worktree_reclaim::broken_checkout_refusal_message(
                    "broken_checkout_recorded_path_mismatch",
                )
                .into(),
            });
        }
        let config = self
            .ctx
            .worktrees
            .lock()
            .expect("worktrees poisoned")
            .clone();
        let candidate = crate::worktree_reclaim::admit_broken_checkout(
            &config,
            &task.background_task_id,
            wt,
            Path::new(&wt.path),
        )?;
        let mut main = wt.clone();
        main.path = wt.repo_root.clone();
        crate::execution_binding::verify_sync(
            ports.projects_consumer(),
            Arc::clone(&self.ctx.store),
            &main,
            true,
        )?;
        let record: Value = serde_json::from_str(task.worktree_json.as_deref().unwrap_or("null"))
            .unwrap_or(Value::Null);
        crate::worktree::unregistered_checkout_files(
            &candidate,
            wt,
            record["tipSha"].as_str(),
            &leftovers_output_dir(Some(task), wt),
            crate::worktree::UnregisteredCheckoutAction::Inspect,
        )
        .map(Some)
        .map_err(|_| crate::execution_binding::BindingRefusal {
            code: "broken_checkout_preservation_unavailable",
            message: crate::worktree_reclaim::broken_checkout_refusal_message(
                "broken_checkout_preservation_unavailable",
            )
            .into(),
        })
    }

    /// Explicitly release a checkout left behind after task finalization, without
    /// changing the recorded evaluation. Preservation precedes scheduled removal;
    /// the reply lists uncommitted files that will leave with a broken checkout.
    pub fn release_retained_worktree(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        timing: &mut crate::task_lifecycle::settlement_timing::SettlementTiming,
    ) -> Option<Value> {
        let wt = parse_worktree(task)?;
        if worktree_cleanup_completed(task) || !matches!(Path::new(&wt.path).try_exists(), Ok(true))
        {
            return None;
        }
        let broken_files = match self.broken_checkout_release_files(ports, task, &wt) {
            Ok(files) => files,
            Err(refusal) => {
                return Some(json!({"ok": false, "code": refusal.code, "error": refusal.message}))
            }
        };
        timing.phase("broken_checkout_inventory");
        let task_id = task.background_task_id.clone();
        if broken_files.is_none() {
            if let Err(refusal) = crate::execution_binding::verify_sync(
                ports.projects_consumer(),
                Arc::clone(&self.ctx.store),
                &wt,
                true,
            ) {
                return Some(json!({"ok": false, "code": refusal.code, "error": refusal.message}));
            }
            if let Err(refusal) = crate::worktree::require_worktree_branch_ready(
                &wt,
                "release the kept task worktree and delete its branch",
            ) {
                return Some(
                    json!({ "ok": false, "code": refusal.code, "error": refusal.message }),
                );
            }
        }
        timing.phase("checkout_verification");
        let docs = self.prepare_discard_internal_docs(task, &wt);
        timing.phase("internal_docs_copy");
        let rollup = docs.settlement_display_rollup(&task_id);
        let notes = docs.settlement_notes(None);
        let orphaned_commit =
            crate::worktree::branch_orphan_info(&wt.repo_root, &wt.branch, &wt.base_sha).map(
                |info| {
                    json!({
                        "sha": info.sha,
                        "branch": wt.branch,
                        "mergedIntoHead": info.merged_into_head,
                        "contentIntegrated": info.content_integrated,
                        "reachableElsewhere": info.reachable_elsewhere,
                    })
                },
            );
        timing.phase("orphaned_commit_git");
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] INFO: releasing kept worktree {} of finalized task {task_id} on the head's request",
            wt.path
        );
        let mut version = task.worktree_version;
        if crate::internal_docs::reclaim_hold(task.worktree_json.as_deref()).is_some() {
            let mut record: Value = serde_json::from_str(task.worktree_json.as_deref()?).ok()?;
            record.as_object_mut()?.remove("uncarriedReclaimHold");
            match self
                .ctx
                .store
                .set_worktree(&task_id, &record.to_string(), version, now_ms())
            {
                Ok(WorktreeCasOutcome::Applied { new_version }) => version = new_version,
                _ => {
                    return Some(
                        json!({"ok": false, "error": "worktree changed before release; re-read and retry discard"}),
                    )
                }
            }
        }
        docs.commit();
        timing.phase("store_release");
        let state = task
            .task_state
            .clone()
            .unwrap_or_else(|| task.status_snapshot.clone());
        let mut response = json!({
            "ok": true,
            "backgroundTaskId": task_id,
            "worktreeRemovalScheduled": true,
            "orphanedCommit": orphaned_commit,
            "transition": "worktree_released",
            "state": state,
            "internalDocsRollup": rollup,
            "notes": notes,
        });
        if let Some(files) = broken_files {
            append_removed_checkout_files(&mut response, files);
        }
        let response = crate::delivery_review::cap_settlement_reply(response);
        timing.phase("build_reply");
        #[cfg(any(test, feature = "test-support"))]
        crate::task_lifecycle::closeout_ordering::reply_built(&task_id, &response);
        // Start cleanup only after the reply is built, so its disk and store work
        // cannot compete with assembling the durable disposal receipt.
        ports.schedule_worktree_removal(&task_id, wt, version, true, "discarded");
        timing.phase("schedule_reclaim");
        Some(response)
    }

    /// The shared discard teardown (force-remove the worktree+branch, latch finalized, cancel asks,
    /// record an eval) behind both `discard_op` and the cancel-of-a-terminal-task path. The caller
    /// must have already checked the finalize precondition. First-writer-wins on `mark_finalized`.
    pub fn discard_inner(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        params: &Value,
        outcome: &str,
        disposition: FinalizeDisposition,
    ) -> Result<Value, ManagerOpError> {
        self.discard_inner_timed(
            ports,
            task,
            params,
            outcome,
            disposition,
            None,
            &mut crate::task_lifecycle::settlement_timing::SettlementTiming::silent(),
        )
    }

    pub fn discard_inner_timed(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        params: &Value,
        outcome: &str,
        disposition: FinalizeDisposition,
        scorer_agent_id: Option<String>,
        timing: &mut crate::task_lifecycle::settlement_timing::SettlementTiming,
    ) -> Result<Value, ManagerOpError> {
        let task_id = task.background_task_id.clone();
        // A task that never started has no worker delivery to observe and its branch holds no
        // work of its own: no tip is captured and the branch is kept when the worktree goes.
        let never_started = task.started_at.is_none();
        let worktree_for_removal = parse_worktree(task);
        let mut broken_files = None;
        if let Some(wt) = &worktree_for_removal {
            broken_files = self.broken_checkout_release_files(ports, task, wt)?;
            timing.phase("broken_checkout_inventory");
            if broken_files.is_none() {
                crate::execution_binding::verify_sync(
                    ports.projects_consumer(),
                    Arc::clone(&self.ctx.store),
                    wt,
                    true,
                )?;
                if outcome == "cancelled" && !never_started {
                    self.capture_cancelled_delivery_branch_tip(ports, task, wt)?;
                }
                if let Err(refusal) = crate::worktree::require_worktree_branch_ready(
                    wt,
                    "discard the task worktree and delete its branch",
                ) {
                    return Ok(
                        json!({ "ok": false, "code": refusal.code, "error": refusal.message }),
                    );
                }
            }
        }
        timing.phase("checkout_verification");
        let internal_docs = worktree_for_removal
            .as_ref()
            .map(|wt| self.prepare_discard_internal_docs(task, wt));
        timing.phase("internal_docs_copy");
        let now = now_ms();
        // Both writes below are fenced to the reviewed run (`task.started_at`): if a
        // follow-up run began while the checkout was being verified, even one that has
        // already finished, they refuse instead of finalizing that newer run.
        let mut evaluation = WorkService::finalize_eval_input(task, params, outcome, now);
        evaluation.scorer_agent_id = scorer_agent_id;
        let item_close = if matches!(
            &disposition,
            FinalizeDisposition::Reject { .. } | FinalizeDisposition::Discard
        ) {
            self.ctx
                .store
                .close_terminal_work_item(&evaluation, task.started_at)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
        } else {
            prefrontal_core_store::TerminalWorkItemCloseOutcome::NotStandalone
        };
        let latch = match item_close {
            prefrontal_core_store::TerminalWorkItemCloseOutcome::NotStandalone => self
                .ctx
                .store
                .mark_reviewed_run_finalized(&task_id, disposition, now, task.started_at)
                .map_err(|e| ManagerOpError::store(e.to_string()))?,
            prefrontal_core_store::TerminalWorkItemCloseOutcome::Closed => {
                prefrontal_core::manager::store::FinalizeLatchResult::new(
                    prefrontal_core::manager::store::FinalizeLatchOutcome::Latched,
                )
            }
            prefrontal_core_store::TerminalWorkItemCloseOutcome::AlreadyClosed => {
                return Ok(already_finalized_reply(
                    task,
                    format!("Work item already closed: {task_id}"),
                ));
            }
            prefrontal_core_store::TerminalWorkItemCloseOutcome::TaskActive => {
                return Ok(
                    json!({"ok": false, "code": "task_active", "error": "Work item has an active execution"}),
                );
            }
            prefrontal_core_store::TerminalWorkItemCloseOutcome::RunChanged => {
                return Ok(reviewed_run_changed());
            }
        };
        match latch.outcome {
            prefrontal_core::manager::store::FinalizeLatchOutcome::Latched => {}
            prefrontal_core::manager::store::FinalizeLatchOutcome::AlreadyFinalized => {
                return Ok(already_finalized_reply(
                    &task,
                    format!("Task already finalized/discarded: {task_id}"),
                ));
            }
            prefrontal_core::manager::store::FinalizeLatchOutcome::RunChanged => {
                return Ok(reviewed_run_changed());
            }
            prefrontal_core::manager::store::FinalizeLatchOutcome::TaskActive => {
                return Ok(
                    json!({ "ok": false, "code": "task_active", "error": format!("Task is no longer terminal (a follow-up revived it): {task_id}") }),
                );
            }
        }
        if item_close == prefrontal_core_store::TerminalWorkItemCloseOutcome::Closed
            && self
                .ctx
                .store
                .execution_has_open_work_item(&task_id)
                .map_err(ManagerOpError::store)?
        {
            return Ok(json!({
                "ok": true,
                "backgroundTaskId": task_id,
                "worktreeRemovalScheduled": false,
                "orphanedCommit": Value::Null,
            }));
        }
        let internal_docs_rollup = internal_docs
            .as_ref()
            .filter(|docs| docs.has_documents())
            .map(|docs| docs.settlement_display_rollup(&task_id));
        let internal_docs_notes = internal_docs
            .as_ref()
            .and_then(|docs| docs.settlement_notes(opt_str(params, "notes")));
        // Explicit disposal also releases a hold left by an earlier carry attempt.
        // Clear it only after the terminal latch wins, so a revived task keeps its hold.
        let mut removal_version = task.worktree_version;
        if crate::internal_docs::reclaim_hold(task.worktree_json.as_deref()).is_some() {
            let mut record: Value =
                serde_json::from_str(task.worktree_json.as_deref().unwrap_or("null"))
                    .map_err(ManagerOpError::store)?;
            record
                .as_object_mut()
                .ok_or_else(|| ManagerOpError::invalid("invalid worktree record"))?
                .remove("uncarriedReclaimHold");
            match self
                .ctx
                .store
                .set_worktree(&task_id, &record.to_string(), removal_version, now_ms())
                .map_err(ManagerOpError::store)?
            {
                WorktreeCasOutcome::Applied { new_version } => removal_version = new_version,
                _ => {
                    return Err(ManagerOpError::invalid(
                        "worktree changed before release; re-read and retry discard",
                    ))
                }
            }
        }
        if let Some(docs) = internal_docs {
            docs.commit();
        }
        if let Some(session_id) = task.session_id.as_deref() {
            crate::persona::role::pin::store::release_spawn_session(session_id);
        }
        // Latching the task finalized (reject, discard or cancel of a finished
        // task) removed the worker's scope in the same commit; sync it now.
        crate::scope_owner::scope_set_changed();
        let _ = AskStore::mark_canceled_for_task(self.ctx.store.as_ref(), &task_id, now);
        timing.phase("store_close");

        let worktree_removal_scheduled = worktree_for_removal.is_some();
        let mut orphaned_commit: Option<Value> = None;
        if let Some(wt) = worktree_for_removal.as_ref().filter(|_| !never_started) {
            // Name what the branch deletion is about to strand BEFORE scheduling it, so the
            // confirmation carries the recovery handle (git branch <name> <sha> within the
            // gc window) instead of a mute "cleanup scheduled".
            if let Some(info) =
                crate::worktree::branch_orphan_info(&wt.repo_root, &wt.branch, &wt.base_sha)
            {
                if !info.merged_into_head && !info.reachable_elsewhere {
                    let integration = if info.content_integrated {
                        "commit unreachable but content integrated (squash/rebase)"
                    } else {
                        "content NOT integrated"
                    };
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN discard {task_id} deletes branch {} at {}: {integration}; recovery: git branch {} {}",
                        wt.branch, info.sha, wt.branch, info.sha
                    );
                }
                orphaned_commit = Some(json!({
                    "sha": info.sha,
                    "branch": wt.branch,
                    "mergedIntoHead": info.merged_into_head,
                    "contentIntegrated": info.content_integrated,
                    "reachableElsewhere": info.reachable_elsewhere,
                }));
            }
        }
        timing.phase("orphaned_commit_git");
        if item_close == prefrontal_core_store::TerminalWorkItemCloseOutcome::NotStandalone {
            self.record_task_evaluation(&evaluation);
        }
        let title = task.description.as_deref().unwrap_or(&task_id);
        let item_id = self
            .ctx
            .store
            .work_item_for_execution(&task_id)
            .ok()
            .flatten();
        let activity = match outcome {
            "rejected" => crate::activity_ledger::Activity::worker_rejected(
                &task_id,
                item_id.as_deref(),
                title,
                evaluation.work_quality,
            ),
            "cancelled" => crate::activity_ledger::Activity::worker_cancelled(
                &task_id,
                item_id.as_deref(),
                title,
            ),
            _ => crate::activity_ledger::Activity::worker_discarded(
                &task_id,
                item_id.as_deref(),
                title,
            ),
        };
        self.ctx.activity.record_for_session(
            activity,
            Arc::clone(&self.ctx.store),
            task.parent_session_id.as_deref(),
        );
        let campaign_recovery = latch.rejection.and_then(campaign_recovery_carrier);
        timing.phase("store_evaluation_activity");

        let mut response = json!({
            "ok": true,
            "backgroundTaskId": task_id,
            "worktreeRemovalScheduled": worktree_removal_scheduled,
            "orphanedCommit": orphaned_commit
        });
        if let Some(carrier) = campaign_recovery {
            response["campaignRecovery"] = carrier;
        }
        if let Some(iq) = latch.next_slice_iq {
            response["next"] = json!(slice_runs_again(iq));
        }
        if latch.slice_reopened {
            response["sliceReopened"] = json!(true);
            response["next"] = json!("This campaign slice reopens: its campaign dispatches a fresh attempt. To drop the slice instead, cancel it.");
        }
        if let Some(rollup) = internal_docs_rollup {
            response["internalDocsRollup"] = rollup;
        }
        if internal_docs_notes.is_some() {
            response["notes"] = json!(internal_docs_notes);
        }
        if let Some(files) = broken_files {
            append_removed_checkout_files(&mut response, files);
        }
        let response = crate::delivery_review::cap_settlement_reply(response);
        timing.phase("build_reply");
        #[cfg(any(test, feature = "test-support"))]
        crate::task_lifecycle::closeout_ordering::reply_built(&task_id, &response);
        // Start cleanup only after the reply is built, so its disk and store work
        // cannot compete with assembling the durable disposal receipt.
        if let Some(wt) = worktree_for_removal {
            ports.schedule_worktree_removal(
                &task_id,
                wt,
                removal_version,
                !never_started,
                "discarded",
            );
        }
        timing.phase("schedule_reclaim");
        Ok(response)
    }
}
