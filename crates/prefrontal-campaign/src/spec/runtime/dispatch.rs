//! Spec dispatch.

use super::merge::publish_folded_spec_document;
use super::*;
use crate::spec::state::SliceFenceRepairSource;
use prefrontal_base::task_lifecycle::coding_worker_admission::WORKSPACE_HEAD_NO_CODING_WORKERS;
use prefrontal_base::worktree::{new_project, HYDRATION_FROZEN_INPUTS};
use prefrontal_core_store::inbox::CoreNoticeOutcome;
use prefrontal_core_store::{DispatchReconcileIntent, DispatchTaskStatus};
use std::borrow::Cow;

/// Fence repair reads the policy, not the prose that a launch brief uses.
#[derive(serde::Deserialize)]
struct DispatchFenceInputs {
    #[serde(default)]
    append_only_files: Vec<String>,
    fence_units: Option<usize>,
}

impl DispatchFenceInputs {
    fn decode(raw: &str) -> Result<(Vec<String>, SpecPlanCaps), ManagerOpError> {
        let inputs: Self = serde_json::from_str(raw)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let append_only_files =
            prefrontal_core::campaign::spec::validated_append_only_files(&inputs.append_only_files)
                .map_err(ManagerOpError::invalid)?;
        let caps = SpecDocument {
            fence_units: inputs.fence_units,
            ..Default::default()
        }
        .plan_caps();
        Ok((append_only_files, caps))
    }
}

/// The options of the owner ask that holds a slice whose settled predecessor's
/// merge is missing from the campaign integration branch.
const MISSING_PREDECESSOR_RETRY: &str = "Retry after the merge is on the branch";
const MISSING_PREDECESSOR_CANCEL: &str = "Cancel the slice";

/// The option that checks a slice again when it had no commit to start from.
const NO_BASE_RETRY: &str = "Try again";

/// What kept a slice's check from finding the commit the slice starts from. The
/// check has no base then, so no answer can launch the slice; only a new check can.
enum MissingBase {
    /// The campaign's branch doesn't exist.
    Branch(String),
    /// Git failed, or the check ran out of time.
    Unchecked(String),
}

impl MissingBase {
    fn check(&self, rearm_at: Option<i64>, prompt: &str) -> Value {
        let offending = match self {
            Self::Branch(branch) => json!({"refs": [branch], "paths": [], "gates": []}),
            Self::Unchecked(reason) => {
                json!({"checks": [reason], "refs": [], "paths": [], "gates": []})
            }
        };
        json!({"rearm_at": rearm_at, "base": null, "prompt": prompt, "offending": offending})
    }

    fn of(check: &Value) -> Option<Self> {
        if check["base"].is_string() {
            return None;
        }
        let offending = &check["offending"];
        Some(match offending["refs"][0].as_str() {
            Some(branch) => Self::Branch(branch.to_owned()),
            None => Self::Unchecked(
                offending["checks"][0]
                    .as_str()
                    .unwrap_or("no commit was found")
                    .to_owned(),
            ),
        })
    }

    fn question(&self, campaign_id: &str, slice_id: &str) -> String {
        match self {
            Self::Branch(branch) => format!("{slice_id} can't start: the branch `{branch}` doesn't exist any more. Create it again, or name another one with work(action=\"integrate\", id=\"{campaign_id}\", integration_ref=\"<branch>\"). Then choose \"{NO_BASE_RETRY}\"."),
            Self::Unchecked(reason) => format!("{slice_id} can't start: its brief couldn't be checked ({reason}). Choose \"{NO_BASE_RETRY}\" to check it again."),
        }
    }
}

/// The branch a campaign's slices start from and the commit it is at now.
fn dispatch_base(root: &str, reference: Option<&str>) -> Result<(String, String), MissingBase> {
    use prefrontal_base::worktree::{campaign_branch, campaign_branch_name, campaign_branch_tip};
    let unchecked =
        |error: prefrontal_base::worktree::Refusal| MissingBase::Unchecked(error.message);
    let name = campaign_branch_name(root, reference).map_err(unchecked)?;
    let branch = campaign_branch(root, Some(&name)).map_err(|error| {
        if error.code == "integration_ref_not_found" {
            MissingBase::Branch(name.clone())
        } else {
            unchecked(error)
        }
    })?;
    let tip = campaign_branch_tip(root, &branch).map_err(unchecked)?;
    Ok((branch, tip))
}

impl CampaignService {
    /// The request id of the owner ask that holds a slice because a settled
    /// predecessor's merge is missing from the integration branch, or None for
    /// any other check. It names the predecessor and its merged ref, so a
    /// different missing merge opens a new ask and the same one keeps its ask
    /// across drive passes.
    pub fn spec_dispatch_missing_predecessor_request_id(
        item: &prefrontal_core::work_graph::types::WorkItemRecord,
        check: &Value,
    ) -> Option<String> {
        let predecessor = check["integration_missing_predecessor"].as_str()?;
        Some(format!(
            "spec-dispatch-check-{}-{}-missing-{predecessor}-{}",
            item.id,
            item.rearm_at.unwrap_or(0),
            check["merged_ref"].as_str().unwrap_or("none")
        ))
    }

    /// Give a missing-predecessor check its own request id before it is pinned.
    /// The re-ask bookkeeping belongs to a drift ask, so it is not carried over.
    fn spec_dispatch_name_missing_predecessor_hold(
        item: &prefrontal_core::work_graph::types::WorkItemRecord,
        check: &mut Value,
    ) {
        let Some(request_id) = Self::spec_dispatch_missing_predecessor_request_id(item, check)
        else {
            return;
        };
        check["request_id"] = json!(request_id);
        if let Some(fields) = check.as_object_mut() {
            for key in [
                "answer_reask_root",
                "answer_reask_count",
                "unmatched_answer",
            ] {
                fields.remove(key);
            }
        }
    }

    /// True when an answer cancels a held slice, whichever hold asked.
    pub fn spec_dispatch_answer_cancels(answer: &str) -> bool {
        Self::spec_dispatch_option_matches(answer, "Cancel the slice")
            || Self::spec_dispatch_option_matches(answer, MISSING_PREDECESSOR_CANCEL)
    }

    pub fn spec_dispatch_check_request_id(
        item: &prefrontal_core::work_graph::types::WorkItemRecord,
        check: &Value,
    ) -> String {
        check["request_id"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| {
                format!(
                    "spec-dispatch-check-{}-{}",
                    item.id,
                    item.rearm_at.unwrap_or(0)
                )
            })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn spec_slice_fences_intersect_excluding_append_only(
        left: &[String],
        right: &[String],
        append_only_files: &[String],
    ) -> bool {
        !Self::spec_slice_fence_shared_paths(left, right, append_only_files).is_empty()
    }

    /// The paths two slice fences share, in the left fence's order, excluding an
    /// exact match on a declared append-only file and any overlap on a lockfile
    /// (a pair where either entry names one). Each overlapping pair is named
    /// by its narrower spelling: the identical path, else the literal path inside
    /// the other's pattern, else the longer pattern.
    pub fn spec_slice_fence_shared_paths(
        left: &[String],
        right: &[String],
        append_only_files: &[String],
    ) -> Vec<String> {
        use prefrontal_core::campaign::spec::normalize_fence;

        let literal = |fence: &str| !fence.ends_with('/') && !fence.contains(['*', '?', '[']);
        let right = right
            .iter()
            .map(|fence| normalize_fence(fence))
            .collect::<Vec<_>>();
        let append_only_files = append_only_files
            .iter()
            .map(|path| normalize_fence(path))
            .collect::<HashSet<_>>();
        let mut shared: Vec<String> = Vec::new();
        for left in left {
            let left = normalize_fence(left);
            let left = left.as_str();
            if left.is_empty() {
                continue;
            }
            for right in &right {
                let right = right.as_str();
                if right.is_empty() {
                    continue;
                }
                let append_only_exact_match = left == right && append_only_files.contains(left);
                if append_only_exact_match
                    || crate::spec::slice_fence_is_lockfile(left)
                    || crate::spec::slice_fence_is_lockfile(right)
                    || !crate::spec::slice_fences_intersect(left, right)
                {
                    continue;
                }
                let name = if left == right || (literal(left) && !literal(right)) {
                    left
                } else if literal(right) && !literal(left) {
                    right
                } else if right.len() > left.len() {
                    right
                } else {
                    left
                };
                if !shared.iter().any(|path| path == name) {
                    shared.push(name.to_string());
                }
            }
        }
        shared
    }

    /// Repair graphs minted when shared registration files were exempted from
    /// launch ordering. Integration serializes merges, not running workers:
    /// each overlapping successor needs its predecessor's settled commit.
    ///
    /// An overlap between slices the plan does not order is recorded as a wait
    /// added at mint, including edges an older core minted without that record,
    /// so the owner can see and drop it. A wait the owner already dropped is
    /// never added back. `plan_dependencies` yields the plan's own (earlier,
    /// later) slice ordinals; when it yields None, existing edges are left
    /// unrecorded because they cannot be told apart from plan edges.
    ///
    /// A recorded wait whose shared paths are all lockfiles is dropped for a
    /// slice that has not started: older cores ordered slices on a shared
    /// lockfile, and a lockfile conflict is resolved at merge instead.
    pub fn spec_repair_slice_fence_dependencies(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        revision: i64,
        items: &[prefrontal_core::work_graph::types::CampaignWorkItem],
        append_only_files: &[String],
        plan_dependencies: impl FnOnce() -> Option<HashSet<(usize, usize)>>,
    ) -> Result<(), ManagerOpError> {
        self.spec_repair_slice_fence_dependencies_once(
            ports,
            campaign_id,
            revision,
            items
                .iter()
                .map(|entry| (entry.item.id.as_str(), entry.campaign_role.as_deref())),
            SliceFenceRepairSource::AppendOnlyFiles(append_only_files.to_vec()),
            || Ok((Cow::Borrowed(append_only_files), plan_dependencies())),
        )
    }

    fn spec_repair_slice_fence_dependencies_once<'a>(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        revision: i64,
        items: impl IntoIterator<Item = (&'a str, Option<&'a str>)>,
        source: SliceFenceRepairSource,
        fence_inputs: impl FnOnce() -> Result<
            (Cow<'a, [String]>, Option<HashSet<(usize, usize)>>),
            ManagerOpError,
        >,
    ) -> Result<(), ManagerOpError> {
        let mut slices = items
            .into_iter()
            .filter_map(|(id, role)| {
                let ordinal = crate::spec::slice_reports::slice_number(role)?;
                Some((ordinal, id))
            })
            .collect::<Vec<_>>();
        slices.sort_by_key(|(ordinal, _)| *ordinal);
        let slice_ids = slices
            .iter()
            .map(|(ordinal, id)| (*ordinal, (*id).to_owned()))
            .collect();
        self.spec
            .repair_slice_fences_once(campaign_id, revision, slice_ids, source, || {
                let (append_only_files, plan_dependencies) = fence_inputs()?;
                let plan_order =
                    PlanSliceOrder::from_edges(plan_dependencies.iter().flatten().copied());
                let fences = slices
                    .iter()
                    .map(|(_, id)| ports.store().work_item_file_fence(id))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(ManagerOpError::store)?;
                for (index, &(ordinal, slice)) in slices.iter().enumerate() {
                    let deps = ports.store().deps(slice).map_err(ManagerOpError::store)?;
                    // Earlier slices that still block this slice by an edge outside the
                    // plan although their current fences share no path that should
                    // order them, so the repair below can drop a recorded wait that
                    // shared only a lockfile.
                    let mut no_longer_overlapping = HashSet::new();
                    for (earlier_index, &(earlier_ordinal, earlier)) in
                        slices[..index].iter().enumerate()
                    {
                        let shared_paths = Self::spec_slice_fence_shared_paths(
                            &fences[earlier_index],
                            &fences[index],
                            &append_only_files,
                        );
                        let edge_exists = deps.iter().any(|dep| {
                            dep.from_id == earlier
                                && dep.dep_type
                                    == prefrontal_core::work_graph::types::WorkItemDepType::Blocks
                        });
                        let in_plan = plan_dependencies
                            .as_ref()
                            .map(|pairs| pairs.contains(&(earlier_ordinal, ordinal)));
                        if shared_paths.is_empty() {
                            if edge_exists && in_plan != Some(true) {
                                no_longer_overlapping.insert(earlier);
                            }
                            continue;
                        }
                        match (edge_exists, in_plan) {
                            (true, Some(false)) | (false, None | Some(false))
                                if !plan_order.orders(earlier_ordinal, ordinal) =>
                            {
                                ports
                                    .store()
                                    .ensure_fence_wait(earlier, slice, &shared_paths, now_ms())
                                    .map_err(ManagerOpError::store)?;
                            }
                            (false, Some(true)) => {
                                ports
                                    .store()
                                    .add_dep(
                                        earlier,
                                        slice,
                                        prefrontal_core::work_graph::types::WorkItemDepType::Blocks,
                                    )
                                    .map_err(ManagerOpError::store)?;
                            }
                            _ => {}
                        }
                    }
                    // Drop the waits mint recorded only because both fences include a
                    // lockfile. Only a recorded wait can go, so the plan's own edges
                    // stay; a slice that has started keeps its waits, as with the
                    // owner's unblock; and the drop is recorded, so this pass never
                    // adds the wait back.
                    if !no_longer_overlapping.is_empty() {
                        ports
                            .store()
                            .drop_fence_waits_matching(
                                slice,
                                "fence repair: lockfiles only",
                                now_ms(),
                                |wait| {
                                    no_longer_overlapping.contains(wait.from_id.as_str())
                                        && !wait.shared_paths.is_empty()
                                        && wait
                                            .shared_paths
                                            .iter()
                                            .all(|path| crate::spec::slice_fence_is_lockfile(path))
                                },
                            )
                            .map_err(ManagerOpError::store)?;
                    }
                }
                Ok(())
            })
    }

    /// The plan's own dependencies as (earlier, later) slice ordinals, read the
    /// same way mint reads the plan. None when the stored plan no longer parses.
    pub fn spec_plan_dependency_pairs(
        campaign: &CampaignRecord,
        caps: SpecPlanCaps,
        append_only_files: &[String],
    ) -> Option<HashSet<(usize, usize)>> {
        let parsed: Value = serde_json::from_str(campaign.slice_plan_json.as_deref()?).ok()?;
        let MintSlicePlanOutcome::Present(plan) =
            mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
                &json!({ "slice_plan": parsed }),
                "mint",
                1,
                caps,
                spec_slice_plan_execution(campaign),
                append_only_files,
            )
        else {
            return None;
        };
        let ordinals = plan
            .slices
            .iter()
            .enumerate()
            .map(|(index, slice)| (slice.id.as_str(), index + 1))
            .collect::<HashMap<_, _>>();
        Some(
            plan.slices
                .iter()
                .enumerate()
                .flat_map(|(index, slice)| {
                    slice
                        .dependencies
                        .iter()
                        .filter_map(|dependency| {
                            ordinals
                                .get(dependency.as_str())
                                .map(|earlier| (*earlier, index + 1))
                        })
                        .collect::<Vec<_>>()
                })
                .collect(),
        )
    }

    /// Drop the waits mint added to hold one campaign slice because its fence
    /// overlaps earlier slices' fences, keeping the plan's own dependencies, then
    /// wake the campaign so the slice dispatches if nothing else holds it. Only
    /// the campaign owner may do this, and only before the slice has started.
    /// Every outcome is a reply with `outcome` and `rendered_text`; the refusals
    /// are owner decisions, not failures of the operation.
    pub fn work_unblock_op(
        &self,
        ports: Arc<dyn CampaignPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        use prefrontal_core::work_graph::types::{WorkItemDepType, WorkItemStatus};
        let requested = opt_str(&params, "id")
            .ok_or_else(|| ManagerOpError::invalid("unblock requires a campaign slice id"))?;
        let item = ports
            .store()
            .get_item(&requested)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid(format!("unknown work item {requested}")))?;
        let slice_role =
            |item_id: &str| -> Result<Option<(String, usize, String)>, ManagerOpError> {
                Ok(ports
                    .store()
                    .work_item_campaign(item_id)
                    .map_err(ManagerOpError::store)?
                    .and_then(|(campaign_id, _, role)| {
                        let role = role?;
                        let ordinal = crate::spec::slice_reports::slice_number(Some(&role))?;
                        Some((campaign_id, ordinal, role))
                    }))
            };
        let (campaign_id, _, slice) = slice_role(&item.id)?.ok_or_else(|| {
            ManagerOpError::invalid(format!(
                "unblock refused: {requested} is not a campaign slice."
            ))
        })?;
        let reply = |outcome: &str, text: String| {
            json!({
                "outcome": outcome, "campaign_id": campaign_id, "slice": slice, "rendered_text": text,
            })
        };
        let snapshot = ports
            .store()
            .get_consult_snapshot(&campaign_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("campaign owner is unavailable"))?;
        let caller =
            opt_str(&params, "callerSessionID").or_else(|| opt_str(&params, "callerSession"));
        let Some(caller) = caller
            .filter(|caller| snapshot.consult.caller_session.as_deref() == Some(caller.as_str()))
        else {
            return Ok(reply(
                "not_owner",
                "unblock refused: only the campaign owner can change its dependencies.".into(),
            ));
        };
        let dropped = match ports
            .store()
            .drop_fence_waits(&item.id, &caller, now_ms())
            .map_err(ManagerOpError::store)?
        {
            prefrontal_core_store::DropFenceWaitsOutcome::Started => {
                return Ok(reply("started", format!("unblock refused: {slice} has started; it already runs on its predecessors' work.")));
            }
            prefrontal_core_store::DropFenceWaitsOutcome::NothingToDrop => {
                return Ok(reply(
                    "nothing_to_drop",
                    format!("unblock: {slice} has no waits added at mint."),
                ));
            }
            prefrontal_core_store::DropFenceWaitsOutcome::Dropped(dropped) => dropped,
        };
        let mut waits_for = Vec::with_capacity(dropped.len());
        for wait in &dropped {
            let (ordinal, role) = slice_role(&wait.from_id)?.map_or_else(
                || (usize::MAX, wait.from_id.clone()),
                |(_, ordinal, role)| (ordinal, role),
            );
            waits_for.push((ordinal, role, &wait.shared_paths));
        }
        waits_for.sort_by_key(|(ordinal, _, _)| *ordinal);
        let mut shared_paths: Vec<String> = Vec::new();
        for path in waits_for.iter().flat_map(|(_, _, paths)| paths.iter()) {
            if !shared_paths.contains(path) {
                shared_paths.push(path.clone());
            }
        }
        let predecessors = waits_for
            .iter()
            .map(|(_, role, _)| role.clone())
            .collect::<Vec<_>>();
        self.ctx.activity.record_for_session(
            prefrontal_base::activity_ledger::Activity::campaign_slice_unblocked(
                &campaign_id,
                &slice,
                &predecessors,
            ),
            Arc::clone(ports.store()),
            Some(&caller),
        );
        let current = ports
            .store()
            .get_item(&item.id)
            .map_err(ManagerOpError::store)?
            .unwrap_or(item);
        let mut blocked_on = Vec::new();
        for dep in ports
            .store()
            .deps(&current.id)
            .map_err(ManagerOpError::store)?
            .into_iter()
            .filter(|dep| dep.dep_type == WorkItemDepType::Blocks)
        {
            let source_done = ports
                .store()
                .get_item(&dep.from_id)
                .map_err(ManagerOpError::store)?
                .is_some_and(|source| source.status == WorkItemStatus::Done);
            if !source_done {
                blocked_on.push(dep.from_id);
            }
        }
        // The same row fields work(show) reads; a slice that has not started has
        // no execution, so its readiness comes from status and blockers alone.
        let row = json!({
            "id": current.id,
            "title": current.title,
            "status": current.status.as_str(),
            "strikeCancelled": ports.store().work_item_strike_cancelled(&current.id).map_err(ManagerOpError::store)?,
            "infrastructureFailed": ports.store().work_item_infrastructure_failed(&current.id).map_err(ManagerOpError::store)?,
            "failedExecutionRearmable": ports.store().work_item_failed_execution_rearmable(&current.id).map_err(ManagerOpError::store)?,
            "blockedOn": blocked_on,
            "newestExecution": Value::Null,
        });
        let text = format!(
            "unblock: {slice} no longer waits for {}. Its fence overlaps theirs, so expect merge conflicts on {}.\n{}",
            predecessors.join(", "),
            prefrontal_base::work_view_render::shared_fence_paths_phrase(&shared_paths),
            prefrontal_base::work_view_render::campaign_row_line(&row),
        );
        let mut value = reply("unblocked", text);
        value["no_longer_waits_for"] = json!(predecessors);
        value["shared_paths"] = json!(shared_paths);
        // Readiness is computed from the live graph, so dropping the edges is the
        // whole re-evaluation; the kick makes the campaign driver claim the
        // slice now instead of on its next cadence pass. It runs after the reply
        // reads readiness so a fast claim cannot change what the reply reports.
        self.kick_consult(ports.as_ref(), campaign_id.clone());
        Ok(value)
    }

    pub fn spec_dispatch_option_matches(answer: &str, label: &str) -> bool {
        answer.trim().eq_ignore_ascii_case(label)
    }

    pub fn spec_dispatch_pending_drift(check: &Value) -> Option<&Value> {
        check
            .get("pending_drift")
            .or_else(|| check.get("offending"))
            .filter(|value| !value.is_null())
    }

    pub fn spec_dispatch_drift_identity(check: &Value) -> Value {
        // Git's words differ from pass to pass; the question they lead to doesn't.
        if check.get("base").is_some_and(Value::is_null)
            && matches!(MissingBase::of(check), Some(MissingBase::Unchecked(_)))
        {
            return json!("unchecked");
        }
        let mut offending = Self::spec_dispatch_pending_drift(check)
            .cloned()
            .unwrap_or(Value::Null);
        // Acceptance names unavailable references, not the search diagnostics.
        // Planned files landing or a changed repository search can alter those
        // diagnostics without changing the drift the caller already accepted.
        let named = ["paths", "gates", "refs", "symbols", "wire_ops"]
            .iter()
            .any(|key| {
                offending[*key]
                    .as_array()
                    .is_some_and(|values| !values.is_empty())
            });
        if named {
            if let Some(fields) = offending.as_object_mut() {
                fields.remove("checks");
                fields.remove("suggestion");
            }
        }
        offending
    }

    pub fn spec_dispatch_named_references(check: &Value) -> Vec<String> {
        ["paths", "gates", "refs", "symbols", "wire_ops"]
            .into_iter()
            .flat_map(|key| {
                Self::spec_dispatch_pending_drift(check)
                    .and_then(|offending| offending[key].as_array())
                    .into_iter()
                    .flatten()
            })
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    }

    pub fn spec_dispatch_answer_accepts(
        check: &Value,
        ask: &prefrontal_core::ask::AskRequest,
    ) -> bool {
        let legacy_accept = format!(
            "Dispatch anyway accepting drift: {}",
            Self::spec_dispatch_pending_drift(check).unwrap_or(&Value::Null)
        );
        let named_drift = ask
            .context
            .as_deref()
            .and_then(|context| serde_json::from_str::<Value>(context).ok());
        check["base"].is_string()
            && check.get("integration_missing_predecessor").is_none()
            && ask.canceled_at.is_none()
            && ask.auto_proceeded_at.is_none()
            && named_drift.as_ref().is_none_or(|context| {
                Self::spec_dispatch_drift_identity(context)
                    == Self::spec_dispatch_drift_identity(check)
            })
            && matches!(ask.answer.as_deref(), Some(answer) if Self::spec_dispatch_option_matches(answer, "Dispatch anyway accepting the named drift") || answer.trim() == legacy_accept)
    }

    pub fn spec_dispatch_record_acceptance(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        check: &Value,
        ask: &prefrontal_core::ask::AskRequest,
    ) -> Result<(), ManagerOpError> {
        if Self::spec_dispatch_answer_accepts(check, ask) {
            ports
                .store()
                .accept_spec_dispatch_drift(
                    &snapshot.consult.consult_id,
                    ask,
                    &Self::spec_dispatch_named_references(check),
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?;
        }
        Ok(())
    }

    pub fn spec_dispatch_apply_accepted_references(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        check: &mut Value,
    ) -> Result<(), ManagerOpError> {
        // Accepting missing brief references cannot waive a missing base or predecessor.
        if !check["base"].is_string() || check.get("integration_missing_predecessor").is_some() {
            return Ok(());
        }
        let accepted = ports
            .store()
            .accepted_spec_dispatch_references(campaign_id)
            .map_err(ManagerOpError::store)?;
        let mut remaining = check.get("offending").cloned().unwrap_or(Value::Null);
        let mut removed = false;
        for key in ["paths", "gates", "refs", "symbols", "wire_ops"] {
            if let Some(values) = remaining.get_mut(key).and_then(Value::as_array_mut) {
                values.retain(|value| {
                    let keep = value.as_str().is_none_or(|reference| {
                        !accepted.iter().any(|accepted| accepted == reference)
                    });
                    removed |= !keep;
                    keep
                });
            }
        }
        if removed {
            // Keep the full drift for the worker brief, while the ask names only
            // references the campaign owner has not already accepted.
            check["pending_drift"] = remaining;
            if Self::spec_dispatch_named_references(check).is_empty() {
                check["pending_drift"] = Value::Null;
            }
        }
        Ok(())
    }

    /// A slice-local ask leaves the campaign and its other ready slices running.
    /// Only explicit acceptance of the named drift grants an override; silence,
    /// cancellation of the ask, and unrelated prose never grant launch authority.
    pub fn spec_dispatch_check_allowed(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        item: &prefrontal_core::work_graph::types::WorkItemRecord,
        check: &Value,
    ) -> Result<bool, ManagerOpError> {
        let request_id = Self::spec_dispatch_check_request_id(item, check);
        let accept = "Dispatch anyway accepting the named drift";
        let cancel = "Cancel the slice";
        let current = ports
            .store()
            .get_item(&item.id)
            .map_err(ManagerOpError::store)?
            .and_then(|item| {
                item.description
                    .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
            });
        if current
            .as_ref()
            .and_then(|metadata| metadata.get("dispatch_check"))
            .is_some_and(|stored| stored != check)
        {
            return Ok(false);
        }
        #[cfg(any(test, feature = "test-support"))]
        if prefrontal_base::test_mode::active() {
            spec_dispatch_check_after_current_read_for_test();
        }
        // A crash after replacing the check but before retiring its old ask is
        // repaired here, so an obsolete hold cannot intercept the next answer.
        for pending in AskStore::list_pending_parent_asks_for_task(ports.store().as_ref(), &item.id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
        {
            if pending.request_id != request_id
                && pending.request_id.starts_with("spec-dispatch-check-")
            {
                // A simultaneous re-ask may already have advanced this same
                // check. An older pass must not cancel the newer question.
                let root = check["answer_reask_root"].as_str().unwrap_or(&request_id);
                if pending
                    .request_id
                    .strip_prefix(&format!("{root}-reask-"))
                    .and_then(|suffix| suffix.parse::<u64>().ok())
                    .is_some_and(|ordinal| {
                        ordinal > check["answer_reask_count"].as_u64().unwrap_or(0)
                    })
                {
                    return Ok(false);
                }
                AskStore::mark_pending_canceled_by_request_id(
                    ports.store().as_ref(),
                    &pending.request_id,
                    now_ms(),
                )
                .map_err(|e| ManagerOpError::store(e.to_string()))?;
            }
        }
        let existing = AskStore::get(ports.store().as_ref(), &request_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        if existing.as_ref().is_some_and(|ask| {
            ask.answer
                .as_deref()
                .is_some_and(Self::spec_dispatch_answer_cancels)
        }) {
            ports
                .store()
                .cancel_campaign_item(&item.id)
                .map_err(ManagerOpError::store)?;
            AskStore::mark_consumed(ports.store().as_ref(), &request_id, now_ms())
                .map_err(|e| ManagerOpError::store(e.to_string()))?;
            return Ok(false);
        }
        if check.get("integration_missing_predecessor").is_some() {
            // The slice waits until the integration branch contains the
            // predecessor's merge. Each drive pass checks again, and a clean
            // check dispatches through the path below. Only a cancel answer ends
            // the hold early, so an answered or withdrawn ask keeps the slice
            // waiting without asking again for the same missing merge.
            let ask = match existing {
                Some(ask)
                    if ask.answer.is_some()
                        || ask.canceled_at.is_some()
                        || ask.auto_proceeded_at.is_some() =>
                {
                    return Ok(false);
                }
                Some(ask) => ask,
                None => AskStore::record(
                    ports.store().as_ref(),
                    &Self::spec_dispatch_check_ask_input(snapshot, item, check)?,
                )
                .map_err(|e| ManagerOpError::store(e.to_string()))?,
            };
            ports
                .store()
                .ensure_campaign_ask_wake(&ask)
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            return Ok(false);
        }
        if MissingBase::of(check).is_some() {
            // Every pass checks again, so the slice starts by itself once there is a
            // commit. An answer that didn't bring one is asked again: a held slice
            // never waits without an open question.
            let ask = match existing {
                Some(ask) if ask.canceled_at.is_some() || ask.auto_proceeded_at.is_some() => {
                    return Ok(false);
                }
                Some(ask) if ask.answer.is_some() => {
                    let (replacement, input) =
                        Self::spec_dispatch_reask(snapshot, item, check, &request_id)?;
                    ports
                        .store()
                        .reask_spec_dispatch_check(
                            item,
                            check,
                            &replacement,
                            &ask,
                            &input,
                            now_ms(),
                        )
                        .map_err(ManagerOpError::store)?;
                    return Ok(false);
                }
                Some(ask) => ask,
                None => AskStore::record(
                    ports.store().as_ref(),
                    &Self::spec_dispatch_check_ask_input(snapshot, item, check)?,
                )
                .map_err(|e| ManagerOpError::store(e.to_string()))?,
            };
            ports
                .store()
                .ensure_campaign_ask_wake(&ask)
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            return Ok(false);
        }
        let Some(offending) = Self::spec_dispatch_pending_drift(check) else {
            // A clean refresh no longer needs the former hold's permission.
            AskStore::mark_pending_canceled_by_request_id(
                ports.store().as_ref(),
                &request_id,
                now_ms(),
            )
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
            AskStore::mark_consumed(ports.store().as_ref(), &request_id, now_ms())
                .map_err(|e| ManagerOpError::store(e.to_string()))?;
            return Ok(check["base"].is_string());
        };
        let ask = if let Some(ask) = existing {
            if ask.answer.is_some() || ask.canceled_at.is_some() || ask.auto_proceeded_at.is_some()
            {
                // Persisted asks from before the short label still require their
                // full option, including the drift recorded at the checked base.
                let legacy_accept = format!("Dispatch anyway accepting drift: {offending}");
                if ask.canceled_at.is_none() && ask.auto_proceeded_at.is_none() {
                    if let Some(answer) = ask.answer.as_deref().filter(|answer| {
                        !Self::spec_dispatch_option_matches(answer, accept)
                            && answer.trim() != legacy_accept
                            && !Self::spec_dispatch_option_matches(answer, cancel)
                    }) {
                        let mut unmatched = check.clone();
                        unmatched["unmatched_answer"] = json!(answer);
                        let (replacement, input) =
                            Self::spec_dispatch_reask(snapshot, item, &unmatched, &request_id)?;
                        ports
                            .store()
                            .reask_spec_dispatch_check(
                                item,
                                check,
                                &replacement,
                                &ask,
                                &input,
                                now_ms(),
                            )
                            .map_err(ManagerOpError::store)?;
                        return Ok(false);
                    }
                }
                // Older ask rows normalized the JSON prompt's escaped newlines
                // as prose, making their context unparsable. The durable check's
                // request identity still binds those answers to the same drift;
                // every changed drift receives a new request identity below.
                let allowed = Self::spec_dispatch_answer_accepts(check, &ask);
                if allowed {
                    self.spec_dispatch_record_acceptance(ports, snapshot, check, &ask)?;
                    AskStore::mark_consumed(ports.store().as_ref(), &request_id, now_ms())
                        .map_err(|e| ManagerOpError::store(e.to_string()))?;
                }
                return Ok(allowed);
            }
            ask
        } else {
            AskStore::record(
                ports.store().as_ref(),
                &Self::spec_dispatch_check_ask_input(snapshot, item, check)?,
            )
            .map_err(|e| ManagerOpError::store(e.to_string()))?
        };
        // New asks already carry an atomic initial reminder. Repair legacy asks
        // through the same identity instead of creating a second notification.
        ports
            .store()
            .ensure_campaign_ask_wake(&ask)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(false)
    }

    /// The check and the question that replace an answered one that still holds.
    fn spec_dispatch_reask(
        snapshot: &ConsultSnapshot,
        item: &prefrontal_core::work_graph::types::WorkItemRecord,
        check: &Value,
        request_id: &str,
    ) -> Result<(Value, RecordAskInput), ManagerOpError> {
        let ordinal = check["answer_reask_count"]
            .as_u64()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| ManagerOpError::corrupt("dispatch check reask count overflow"))?;
        let root = check["answer_reask_root"].as_str().unwrap_or(request_id);
        let mut replacement = check.clone();
        replacement["request_id"] = json!(format!("{root}-reask-{ordinal}"));
        replacement["answer_reask_root"] = json!(root);
        replacement["answer_reask_count"] = json!(ordinal);
        let input = Self::spec_dispatch_check_ask_input(snapshot, item, &replacement)?;
        Ok((replacement, input))
    }

    pub fn spec_dispatch_check_ask_input(
        snapshot: &ConsultSnapshot,
        item: &prefrontal_core::work_graph::types::WorkItemRecord,
        check: &Value,
    ) -> Result<RecordAskInput, ManagerOpError> {
        let request_id = Self::spec_dispatch_check_request_id(item, check);
        if let Some(predecessor) = check["integration_missing_predecessor"].as_str() {
            let slice_id = &item.id;
            return Ok(RecordAskInput {
                request_id: Some(request_id), recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: snapshot.consult.consult_id.clone(), task_id: Some(item.id.clone()),
                parent_session_id: snapshot.consult.caller_session.clone(), owner_instance_id: Some("broca".into()),
                question: format!(
                    "Slice {slice_id} is held: its settled predecessor {predecessor} was merged at {}, but that commit is not on the integration branch {} (tip {}). Merge it onto the branch, or move the campaign to a branch that has it with work(action=\"integrate\"). Other slices continue.\nAnswer with work(action=\"prompt\", id=\"{slice_id}\", prompt=\"<option>\"), where the option is \"{MISSING_PREDECESSOR_RETRY}\" or \"{MISSING_PREDECESSOR_CANCEL}\".",
                    check["merged_ref"], check["integration_ref"], check["base"]
                ),
                context: Some(serde_json::to_string_pretty(check).map_err(|e| ManagerOpError::store(e.to_string()))?),
                why_it_matters: Some("A worker cut from this branch would start without the predecessor's work.".into()),
                reversibility: Some(0.8), scope: Some("campaign slice dispatch".into()), material_damage: Some(false),
                refs: Some(vec![item.id.clone(), predecessor.to_owned()]), default_decision: Some("hold".into()),
                silence_policy: Some(AskSilencePolicy { mode: SilencePolicyMode::Block, wait_until: None, effective_autonomy: 0.0 }),
                options: Some(vec![
                    AskOption { label: MISSING_PREDECESSOR_RETRY.into(), description: None, tradeoff: None, recommended: Some(true) },
                    AskOption { label: MISSING_PREDECESSOR_CANCEL.into(), description: None, tradeoff: None, recommended: Some(false) },
                ]),
                answer_kind: Some(AskAnswerKind::Single), urgency: Some(AskUrgency::High), blocking: Some(true), asked_at: Some(now_ms()),
            });
        }
        if let Some(missing) = MissingBase::of(check) {
            let slice_id = &item.id;
            let option = |label: &str, recommended| AskOption {
                label: label.into(),
                description: None,
                tradeoff: None,
                recommended: Some(recommended),
            };
            return Ok(RecordAskInput {
                request_id: Some(request_id),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: snapshot.consult.consult_id.clone(),
                task_id: Some(slice_id.clone()),
                parent_session_id: snapshot.consult.caller_session.clone(),
                owner_instance_id: Some("broca".into()),
                question: missing.question(&snapshot.consult.consult_id, slice_id),
                context: Some(
                    serde_json::to_string_pretty(check)
                        .map_err(|e| ManagerOpError::store(e.to_string()))?,
                ),
                why_it_matters: Some(
                    "The slice's worker starts from this branch's newest commit.".into(),
                ),
                reversibility: Some(0.8),
                scope: Some("campaign slice dispatch".into()),
                material_damage: Some(false),
                refs: Some(vec![slice_id.clone()]),
                default_decision: Some("hold".into()),
                silence_policy: Some(AskSilencePolicy {
                    mode: SilencePolicyMode::Block,
                    wait_until: None,
                    effective_autonomy: 0.0,
                }),
                options: Some(vec![
                    option(NO_BASE_RETRY, true),
                    option("Cancel the slice", false),
                ]),
                answer_kind: Some(AskAnswerKind::Single),
                urgency: Some(AskUrgency::High),
                blocking: Some(true),
                asked_at: Some(now_ms()),
            });
        }
        let mut decision = check.clone();
        if let Some(pending) = decision
            .as_object_mut()
            .and_then(|fields| fields.remove("pending_drift"))
        {
            decision["offending"] = pending;
        }
        let check = &decision;
        let accept = "Dispatch anyway accepting the named drift";
        let cancel = "Cancel the slice";
        let slice_id = &item.id;
        let offending = &check["offending"];
        let excerpt = |text: &str, limit: usize| {
            if text.chars().count() > limit {
                format!("{}…", text.chars().take(limit - 1).collect::<String>())
            } else {
                text.to_owned()
            }
        };
        let (kind, name) = [
            ("refs", "ref"),
            ("paths", "path"),
            ("gates", "gate"),
            ("symbols", "symbol"),
            ("wire_ops", "wire op"),
        ]
        .into_iter()
        .find_map(|(field, kind)| {
            offending[field]
                .as_array()?
                .first()?
                .as_str()
                .map(|name| (kind, name))
        })
        .unwrap_or((
            "check",
            offending["code"].as_str().unwrap_or("brief validation"),
        ));
        let name = excerpt(name, 160);
        // Repository paths are evidence for the context, not part of the decision
        // preview. Keep the recorded count even when paths contain commas or brackets.
        let compact_checks = offending["checks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(|detail| {
                detail
                    .split_once(" repositories [")
                    .and_then(|(prefix, paths)| {
                        paths
                            .rsplit_once("]; ")
                            .map(|(_, suffix)| format!("{prefix} repositories; {suffix}"))
                    })
                    .unwrap_or_else(|| detail.to_owned())
            })
            .collect::<Vec<_>>()
            .join("; ");
        let compact_checks = excerpt(&compact_checks, 800);
        let clarification = check["unmatched_answer"].as_str().map(|answer| {
            let quoted = json!(excerpt(answer, 160));
            format!("Previous answer {quoted} did not match an option. Free text does not authorize dispatch. Choose \"{accept}\" or \"{cancel}\"; letter case and spaces around the answer don't matter.\n")
        }).unwrap_or_default();
        Ok(RecordAskInput {
            request_id: Some(request_id.clone()), recipient_kind: AskRecipientKind::ParentSession,
            asker_session_id: snapshot.consult.consult_id.clone(), task_id: Some(item.id.clone()),
            parent_session_id: snapshot.consult.caller_session.clone(), owner_instance_id: Some("broca".into()),
            // Name one answer call, on the slice: the campaign id is ambiguous
            // once several slices hold, and the reminder adds no second call when
            // the question already names this one.
            question: excerpt(&format!("Unresolved {kind} {name} in slice {slice_id}.\nAnswer with work(action=\"prompt\", id=\"{slice_id}\", prompt=\"<option>\"), where the option is \"{accept}\" or \"{cancel}\".\n{clarification}Checked base: {}. Brief drift: {compact_checks}. Other slices continue.", check["base"]), 1800),
            context: Some(serde_json::to_string_pretty(check).map_err(|e| ManagerOpError::store(e.to_string()))?), why_it_matters: Some("The worker must start from the commit whose brief was checked.".into()),
            reversibility: Some(0.8), scope: Some("campaign slice dispatch".into()), material_damage: Some(false),
            refs: Some(vec![item.id.clone()]), default_decision: Some("hold".into()),
            silence_policy: Some(AskSilencePolicy { mode: SilencePolicyMode::Block, wait_until: None, effective_autonomy: 0.0 }),
            options: Some(vec![AskOption { label: accept.into(), description: None, tradeoff: Some("Launch with the named missing references.".into()), recommended: Some(false) }, AskOption { label: cancel.into(), description: None, tradeoff: None, recommended: Some(true) }]),
            answer_kind: Some(AskAnswerKind::Single), urgency: Some(AskUrgency::High), blocking: Some(true), asked_at: Some(now_ms()),
        })
    }

    /// Repair a missing caller wake for an exhausted slice. The failure row
    /// remembers what was filed, even after the inbox forgets its receipt.
    pub async fn ensure_spec_dispatch_failure_wake(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        failure: &WorkEpicFailure,
    ) {
        let rendered_failure_reason = render_failure_detail(&failure.failure_reason);
        let text = if failure.attempt_ordinal < MAX_DISPATCH_ATTEMPTS {
            let (id, attempt) = (&failure.item_id, failure.attempt_ordinal);
            format!("Spec slice {id} failed after dispatch attempt {attempt} and waits for you: {rendered_failure_reason}. The campaign doesn't start it again by itself, because the same input would fail or be refused again. Inspect with work show; work(action=\"run\", id=\"{id}\") starts it again.")
        } else {
            format!(
                "Spec slice {} failed after {} dispatch attempts: {}. Inspect with work show.",
                failure.item_id, MAX_DISPATCH_ATTEMPTS, rendered_failure_reason
            )
        };
        let mut payload = match campaign_notify_payload(
            ports.store(),
            &snapshot.consult,
            &failure.campaign_id,
            "failed",
            "failed",
            None,
            Some(&rendered_failure_reason),
            &text,
        ) {
            Ok(payload) => payload,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: exhausted slice wake scope read failed for {}: {}",
                    failure.item_id, error.message
                );
                return;
            }
        };
        payload["slice_id"] = json!(failure.item_id);
        payload["work_item_id"] = json!(failure.item_id);
        payload["epic_id"] = json!(failure.epic_id);
        payload["failure_reason"] = json!(rendered_failure_reason);
        match ports.store().file_epic_failure_notice(
            failure,
            snapshot.consult.caller_session.as_deref().unwrap_or(""),
            &payload,
            now_ms(),
        ) {
            Ok(None | Some(CoreNoticeOutcome::Inserted { .. })) => {}
            Ok(Some(CoreNoticeOutcome::Refused { code })) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: the inbox refused the exhausted slice wake for {} ({code})",
                failure.item_id
            ),
            Ok(Some(CoreNoticeOutcome::Unresolved { reason })) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: exhausted slice wake for {} has no head to reach ({reason})",
                failure.item_id
            ),
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: exhausted slice wake intent failed for {}: {}",
                failure.item_id, error
            ),
        }
    }

    /// File a caller notice for a launch refusal or dispatch update. Its
    /// stable source key deduplicates reconciliation; the inbox owns delivery.
    /// Returns the inbox's answer, or `None` when the notice is a resume
    /// reminder whose source campaign is no longer parked, so nothing was filed.
    pub fn record_spec_dispatch_caller_wake(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        effect_id: String,
        payload: Value,
    ) -> Result<Option<CoreNoticeOutcome>, ManagerOpError> {
        let payload_json = payload.to_string();
        if let Some(source_id) = spec_resume_reminder_source_from_payload(&payload_json) {
            if !ports
                .store()
                .spec_resume_reminder_source_is_parked(&source_id)
                .map_err(ManagerOpError::store)?
            {
                return Ok(None);
            }
        }
        ports
            .store()
            .inbox_group_f_notice(
                "spec_caller_notice",
                &effect_id,
                None,
                snapshot.consult.caller_session.as_deref().unwrap_or(""),
                &payload,
                now_ms(),
            )
            .map(Some)
            .map_err(ManagerOpError::store)
    }

    pub fn ensure_spec_dispatch_refusal_wake(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        intent: &WorkDispatchIntent,
        code: &str,
        error: &str,
        repository_path: &str,
    ) {
        let rendered_error = render_failure_detail(error);
        let (effect_id, text, slice_scoped) = spec_dispatch_refusal_wake_identity(
            intent,
            code,
            &rendered_error,
            repository_path,
            now_ms(),
        );
        let mut payload = match campaign_notify_payload(
            ports.store(),
            &snapshot.consult,
            &intent.campaign_id,
            "dispatch_blocked",
            "dispatch_blocked",
            None,
            Some(&rendered_error),
            &text,
        ) {
            Ok(payload) => payload,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: dispatch refusal wake scope read failed for {}: {}",
                    intent.intent_id, error.message
                );
                return;
            }
        };
        // A repository-scoped wake shares its effect id across every slice the
        // condition holds, so its payload must be byte-identical across them: no
        // slice or intent field (a reused effect id with changed bytes parks the
        // intent forever).
        if slice_scoped {
            payload["slice_id"] = json!(intent.item_id);
            payload["work_item_id"] = json!(intent.item_id);
            payload["dispatch_intent_id"] = json!(intent.intent_id);
        }
        payload["dispatch_refusal_code"] = json!(code);
        payload["repository_path"] = json!(repository_path);
        if let Err(record_error) =
            self.record_spec_dispatch_caller_wake(ports, snapshot, effect_id, payload)
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: dispatch refusal wake intent failed for {}: {}",
                intent.intent_id, record_error.message
            );
        }
    }

    fn spec_reconcile_routing_refusal(
        &self,
        ports: &dyn CampaignPorts,
        intent: &DispatchReconcileIntent,
        task: Option<&DispatchTaskStatus>,
    ) -> Result<Option<bool>, ManagerOpError> {
        let Some(task) = task.filter(|task| task.session_id.is_none()
                && task.task_state.as_deref() == Some("error")
                && (matches!(task.terminal_reason.as_deref(), Some("routing_launch_refused" | "launch_scope_sync_pending" | "project_identity_unavailable"))
                    || (task.terminal_reason.as_deref() == Some("executor_error")
                        && task.last_error.as_deref().is_some_and(|error| error.starts_with("Core couldn't register this worker's scope before choosing its model (")))))
        else { return Ok(None); };
        if ports
            .store()
            .get_result(&intent.bg_task_id)
            .map_err(ManagerOpError::store)?
            .is_some()
        {
            return Ok(None);
        }
        // Recovery can observe an error before finalize_unlaunched ran. End
        // the unlaunched worker's scope before counting the refused attempt.
        if task.finalized_at.is_none()
            && !ports
                .store()
                .finalize_unlaunched(
                    &intent.bg_task_id,
                    task.terminal_reason
                        .as_deref()
                        .expect("pre-selection failure reason"),
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?
        {
            return Ok(Some(false));
        }
        prefrontal_base::scope_owner::scope_set_changed();
        // The worker row supplied routing's project scope; it is not proof
        // that a runner started. Keep the row as evidence, then retry against
        // the current integration tip without manufacturing a delivery result.
        let evidence = task
            .last_error
            .as_deref()
            .unwrap_or("routing launch refused");
        let routing = prefrontal_base::routing_cooldown::v1_select_refusal(evidence);
        let refusal = json!({"kind":"routing_launch_refused",
            "code":routing.as_ref().map(|refusal| json!(refusal.code)),
            "routing":routing,"message":evidence})
        .to_string();
        let outcome = ports
            .store()
            .reconcile_dispatch_failure(&intent.intent_id, &intent.bg_task_id, &refusal)
            .map_err(ManagerOpError::store)?;
        let advanced = match outcome {
            DispatchFailureOutcome::Rearmed { .. } => {
                self.spec.arm_spec_dispatch_reprobe(
                    self,
                    &intent.intent_id,
                    &intent.campaign_id,
                    &intent.item_id,
                    now_ms(),
                );
                true
            }
            DispatchFailureOutcome::Exhausted(_) => true,
            DispatchFailureOutcome::Lost | DispatchFailureOutcome::Ignored => false,
        };
        Ok(Some(advanced))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn spec_reconcile_dispatch_intent_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        intent: &WorkDispatchIntent,
    ) -> Result<bool, ManagerOpError> {
        if intent.state == DispatchIntentState::Pending {
            // Exercise the pending-intent check before launch even when the test
            // passes a claim that has since been cancelled.
            let pending = DispatchReconcileIntent {
                intent_id: intent.intent_id.clone(),
                item_id: intent.item_id.clone(),
                campaign_id: intent.campaign_id.clone(),
                bg_task_id: intent.bg_task_id.clone(),
                state: DispatchIntentState::Pending,
                task: None,
                acceptance_candidate: false,
                rejection_reason: None,
            };
            return self
                .spec_reconcile_dispatch_intent(ports, snapshot, &pending)
                .await;
        }
        let Some(projected) = ports
            .store()
            .list_dispatch_reconciliation(&intent.campaign_id)
            .map_err(ManagerOpError::store)?
            .into_iter()
            .find(|current| current.intent_id == intent.intent_id)
        else {
            return Ok(false);
        };
        self.spec_reconcile_dispatch_intent(ports, snapshot, &projected)
            .await
    }

    async fn spec_reconcile_dispatch_intent(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        intent: &DispatchReconcileIntent,
    ) -> Result<bool, ManagerOpError> {
        if self.consult_is_paused(ports.as_ref(), &snapshot.consult.consult_id) {
            return Ok(false);
        }
        // Quota depletion replaces the slice's dispatch attempts through the
        // owner's continue-from re-arm operation. Until that operation commits,
        // do not count the exhausted execution against the worker's attempt budget.
        if self.work.quota_model_move_pending(&intent.bg_task_id) {
            return Ok(false);
        }
        if intent.state == DispatchIntentState::Pending {
            let task = ports
                .store()
                .dispatch_task_status(&intent.bg_task_id)
                .map_err(ManagerOpError::store)?;
            if let Some(advanced) =
                self.spec_reconcile_routing_refusal(ports.as_ref(), intent, task.as_ref())?
            {
                return Ok(advanced);
            }
            // A launch that explicitly deferred owns the shared environment-fault
            // re-probe cadence until it is due. Recovery can still inspect the
            // campaign, but it must not turn each 30-second pass into another
            // launch refusal that exhausts the three-refusal escalation threshold.
            if self
                .spec
                .spec_dispatch_reprobe_waiting(&intent.intent_id, now_ms())
            {
                return Ok(false);
            }
            if task.is_none() {
                // Cancellation can retire a claim before launch. Task recording
                // also checks this fence transactionally before creating a worker.
                let Some(pending) = ports
                    .store()
                    .get_dispatch_intent(&intent.intent_id)
                    .map_err(ManagerOpError::store)?
                    .filter(|current| {
                        current.state == DispatchIntentState::Pending
                            && current.superseded_at.is_none()
                    })
                else {
                    return Ok(false);
                };
                let mut launch_payload: Value = serde_json::from_str(&pending.launch_payload_json)
                    .map_err(|error| {
                        ManagerOpError::corrupt(format!("dispatch payload: {error}"))
                    })?;
                if launch_payload
                    .get("backgroundTaskId")
                    .and_then(Value::as_str)
                    != Some(intent.bg_task_id.as_str())
                {
                    return Err(ManagerOpError::corrupt(format!(
                        "dispatch payload task id differs from {}",
                        intent.bg_task_id
                    )));
                }
                // Refusals name the campaign repository, falling back to the caller's directory.
                let repository_path = launch_payload
                    .get("targetRoot")
                    .or_else(|| launch_payload.get("directory"))
                    .and_then(Value::as_str)
                    .unwrap_or("unknown repository")
                    .to_owned();
                #[cfg(any(test, feature = "test-support"))]
                let dispatch_launch_reply_override = if prefrontal_base::test_mode::active() {
                    self.dispatch_launch_reply_override
                        .lock()
                        .expect("dispatch launch reply override poisoned")
                        .clone()
                } else {
                    None
                };
                #[cfg(not(any(test, feature = "test-support")))]
                let dispatch_launch_reply_override = None;
                let launch_reply = match dispatch_launch_reply_override {
                    Some(reply) => Ok(reply),
                    None => {
                        if let Some(body) = launch_payload
                            .get_mut("initialPrompt")
                            .and_then(Value::as_object_mut)
                        {
                            // Pending dispatches can predate the separate hydration inputs.
                            if !body.contains_key(HYDRATION_FROZEN_INPUTS) {
                                if let Some(evidence) = crate::spec::slice_evidence::gather(
                                    ports.store(),
                                    &self.ctx.projects_consumer,
                                    &intent.item_id,
                                )
                                .await
                                .map_err(ManagerOpError::store)?
                                {
                                    body.insert(
                                        HYDRATION_FROZEN_INPUTS.into(),
                                        json!(evidence.frozen_inputs()),
                                    );
                                }
                            }
                        }
                        ports.clone().launch(launch_payload).await
                    }
                };
                let task = ports
                    .store()
                    .dispatch_task_status(&intent.bg_task_id)
                    .map_err(ManagerOpError::store)?;
                if let Some(advanced) =
                    self.spec_reconcile_routing_refusal(ports.as_ref(), intent, task.as_ref())?
                {
                    return Ok(advanced);
                }
                let deferral = match launch_reply {
                    Ok(reply) => launch_deferral_from_reply(&reply).unwrap_or(LaunchDeferral {
                        code: None,
                        error: None,
                        detail: "launch returned without a durable task".to_string(),
                    }),
                    Err(error) => LaunchDeferral {
                        code: (error.code == WORKSPACE_HEAD_NO_CODING_WORKERS)
                            .then(|| error.code.into()),
                        error: Some(error.message.clone()),
                        detail: error.message,
                    },
                };
                if task.is_none() {
                    if !ports
                        .store()
                        .dispatch_intent_is_pending(&intent.intent_id)
                        .map_err(ManagerOpError::store)?
                    {
                        return Ok(true);
                    }
                    // A pending intent has no host effect that can wake the campaign
                    // after a launch refusal. Reuse the environment-fault re-probe
                    // cadence so every deferral gets one autonomous retry instead of
                    // waiting for an unrelated event to drive this campaign again.
                    self.spec.arm_spec_dispatch_reprobe(
                        self,
                        &intent.intent_id,
                        &intent.campaign_id,
                        &intent.item_id,
                        now_ms(),
                    );
                    if let Some(code) = deferral.code.as_deref().filter(|code| {
                        *code == WORKSPACE_HEAD_NO_CODING_WORKERS
                            || is_deterministic_dispatch_refusal(code)
                    }) {
                        let strikes = ports
                            .store()
                            .record_dispatch_launch_refusal(&intent.intent_id, code)
                            .map_err(|error| ManagerOpError::store(error))?;
                        if strikes >= DISPATCH_DETERMINISTIC_REFUSAL_STRIKE_CAP {
                            self.ensure_spec_dispatch_refusal_wake(
                                ports.as_ref(),
                                snapshot,
                                &pending,
                                code,
                                deferral.error.as_deref().unwrap_or(&deferral.detail),
                                &repository_path,
                            );
                        }
                    } else {
                        ports
                            .store()
                            .clear_dispatch_launch_refusal(&intent.intent_id)
                            .map_err(|error| ManagerOpError::store(error))?;
                    }
                    eprintln!(
                        "{}",
                        campaign_dispatch_deferred_log(&intent.intent_id, &deferral.detail)
                    );
                    return Ok(false);
                }
            } else if !ports
                .store()
                .dispatch_intent_is_pending(&intent.intent_id)
                .map_err(ManagerOpError::store)?
            {
                return Ok(false);
            }
            ports
                .store()
                .clear_dispatch_launch_refusal(&intent.intent_id)
                .map_err(|error| ManagerOpError::store(error))?;
            // Success is the acknowledgement for the in-memory cadence entry. It
            // also clears an environment-fault predecessor for this item, whose
            // retry created this pending intent.
            self.spec
                .clear_spec_dispatch_reprobes_for_item(&intent.campaign_id, &intent.item_id);
            ports
                .store()
                .link_execution(&intent.item_id, &intent.bg_task_id)
                .map_err(|error| ManagerOpError::store(error))?;
            ports
                .store()
                .mark_dispatch_launched(&intent.intent_id)
                .map_err(|error| ManagerOpError::store(error))?;
            return Ok(true);
        }
        if intent.state != DispatchIntentState::Launched {
            return Ok(false);
        }
        self.spec_reconcile_launched_dispatch(ports.as_ref(), intent)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn reconcile_launched_dispatch_snapshot_for_test(
        &self,
        ports: &dyn CampaignPorts,
        intent: &DispatchReconcileIntent,
    ) -> Result<bool, ManagerOpError> {
        self.spec_reconcile_launched_dispatch(ports, intent)
    }

    fn spec_reconcile_launched_dispatch(
        &self,
        ports: &dyn CampaignPorts,
        intent: &DispatchReconcileIntent,
    ) -> Result<bool, ManagerOpError> {
        if let Some(advanced) =
            self.spec_reconcile_routing_refusal(ports, intent, intent.task.as_ref())?
        {
            return Ok(advanced);
        }

        // A rejected finalize may have committed immediately before the process
        // crashed. Reopen that accepted slice before the ordinary completed-task
        // settle path can mistake the rejection for success.
        if let Some(notes) = &intent.rejection_reason {
            let recovery = ports
                .store()
                .record_campaign_delivery_rejection(&intent.bg_task_id, notes, now_ms())
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            if !matches!(
                recovery,
                CampaignDeliveryRejectionOutcome::NotCampaignDelivery
            ) {
                return Ok(true);
            }
        }
        // The writer rechecks acceptance. If a running worker finalized since
        // the read, finalize settles the intent or wakes another dispatch pass.
        if intent.acceptance_candidate
            && ports
                .store()
                .settle_dispatch_accept(&intent.bg_task_id)
                .map_err(|error| ManagerOpError::store(error))?
                .is_some()
        {
            return Ok(true);
        }
        let Some(task) = intent.task.as_ref() else {
            return Ok(false);
        };
        if !task_states_terminal_bad(task.task_state.as_deref(), &task.status_snapshot) {
            return Ok(false);
        }
        // A terminal task that produced a result still belongs to the existing
        // delivery/evaluation settlement path. Only a resultless terminal error
        // proves that launch died before there was anything to review.
        if ports
            .store()
            .get_result(&intent.bg_task_id)
            .map_err(|error| ManagerOpError::store(error))?
            .is_some()
        {
            return Ok(false);
        }
        let reason = task
            .last_error
            .as_deref()
            .or(task.terminal_reason.as_deref())
            .unwrap_or("terminal task")
            .to_string();
        match ports
            .store()
            .reconcile_dispatch_failure(&intent.intent_id, &intent.bg_task_id, &reason)
            .map_err(|error| ManagerOpError::store(error))?
        {
            DispatchFailureOutcome::Rearmed { .. } => {
                if environment_fault_reason(Some(&reason)).is_some() {
                    self.spec.arm_spec_dispatch_reprobe(
                        self,
                        &intent.intent_id,
                        &intent.campaign_id,
                        &intent.item_id,
                        now_ms(),
                    );
                }
                Ok(true)
            }
            DispatchFailureOutcome::Exhausted(_) => Ok(true),
            DispatchFailureOutcome::Lost | DispatchFailureOutcome::Ignored => Ok(false),
        }
    }

    /// Zombie reap: a spec consult parked in `phase='dispatch'` whose minted work graph is
    /// fully terminal (every item done/cancelled) can never dispatch anything again, yet each
    /// recovery pass re-mints the `notify-spec-dispatch-pending` wake and the caller is renudged
    /// forever (wakes delivered to a dead graph spend the caller's attention and each one looks
    /// individually legitimate). Terminalize those consults. ADJUDICATE-FIRST: the predicate is
    /// graph-state-driven, not age-driven — a consult whose graph still has ANY live item
    /// (mint-grace waits, worker-slot waits, in-flight slices) is legitimately pending and is
    /// never touched.
    pub async fn reap_dead_spec_dispatch_rows(
        &self,
        ports: &dyn CampaignPorts,
        work_item_limit: usize,
    ) -> usize {
        if work_item_limit == 0 {
            return 0;
        }
        // Bounded scan, as in `settle_closable_spec_graph_rows`: only applied
        // reaps spend the budget, so skipped or failing candidates cannot
        // starve later dead graphs.
        let candidates = match ports.store().list_dead_graph_dispatch_consults() {
            Ok(candidates) => candidates,
            Err(error) => {
                eprintln!("[alfonso-core] WARN: dead-graph dispatch reap list failed: {error}");
                return 0;
            }
        };
        let mut reaped = 0;
        for (consult_id, revision) in candidates {
            if reaped >= work_item_limit {
                break;
            }
            let Some(_guard) = self.consult.claim_drive(&consult_id) else {
                continue;
            };
            // Adjudicate again under a fresh snapshot: phase and revision may have moved
            // between the listing and this claim.
            let Some(snapshot) = ports
                .store()
                .get_consult_snapshot(&consult_id)
                .ok()
                .flatten()
            else {
                continue;
            };
            if snapshot.consult.kind != ConsultKind::Spec
                || snapshot.consult.phase != LifecyclePhase::Dispatch
            {
                continue;
            }
            let Ok(Some(campaign)) = ports.store().get_campaign(&consult_id) else {
                continue;
            };
            if campaign.phase != CampaignPhase::Dispatch || campaign.spec_rounds_used != revision {
                continue;
            }
            match ports
                .store()
                .spec_graph_has_live_items(&consult_id, revision)
            {
                // Legitimately pending (mint-grace, worker-slot waits, in-flight slice).
                Ok(true) => continue,
                Ok(false) => {}
                Err(error) => {
                    eprintln!(
                        "[alfonso-core] WARN: dead-graph dispatch reap adjudication failed for {consult_id}: {error}"
                    );
                    continue;
                }
            }
            match self
                .cancel_spec_and_publish_failure(
                    ports,
                    &snapshot,
                    CampaignPhase::Dispatch,
                    "dispatch_graph_terminal",
                )
                .await
            {
                Ok(MutationOutcome::Applied) => {
                    eprintln!(
                        "[alfonso-core] reap: dispatch consult {consult_id} terminalized (dispatch_graph_terminal; revision {revision} fully settled)"
                    );
                    reaped += 1;
                }
                Ok(_) => {}
                Err(error) => eprintln!(
                    "[alfonso-core] WARN: dead-graph dispatch reap terminalize failed for {consult_id}: {}",
                    error.message
                ),
            }
        }
        reaped
    }

    /// Close or hold dispatch campaigns whose every leaf is done or cancelled.
    /// Nothing in them can run, and no event will drive them again: before this
    /// sweep a campaign with one cancelled slice stayed in dispatch forever.
    /// Only closes count against the budget; a campaign held for its owner's
    /// re-arm or for the cancel grace period is re-read on later passes.
    pub fn settle_closable_spec_graph_rows(
        &self,
        ports: &dyn CampaignPorts,
        work_item_limit: usize,
    ) -> usize {
        if work_item_limit == 0 {
            return 0;
        }
        let candidates = match ports.store().list_closable_spec_graph_campaigns(256) {
            Ok(candidates) => candidates,
            Err(error) => {
                eprintln!("[alfonso-core] WARN: closable spec graph list failed: {error}");
                return 0;
            }
        };
        let mut closed = 0;
        for (consult_id, revision) in candidates {
            if closed >= work_item_limit {
                break;
            }
            let Some(_guard) = self.consult.claim_drive(&consult_id) else {
                continue;
            };
            let now = now_ms();
            let plan = match ports
                .store()
                .plan_spec_partial_close(&consult_id, revision, now)
            {
                Ok(plan) => plan,
                Err(error) => {
                    eprintln!("[alfonso-core] WARN: closable spec graph plan failed for {consult_id}: {error}");
                    continue;
                }
            };
            let saved_work_refs = plan.as_ref().map(|_| {
                prefrontal_base::delivery_review::saved_campaign_work_refs(
                    ports.store(),
                    &consult_id,
                    revision,
                    |id| ports.checkout_slots().claim(id, "preserve cancelled slice"),
                )
            });
            match ports.store().settle_closable_spec_graph_with_saved_work(
                &consult_id, revision, now, plan.as_ref().zip(saved_work_refs.as_deref()),
            ) {
                Ok(Some(prefrontal_core_store::SettledSpecGraph::Completed)) => {
                    self.spec.evict_slice_fence_repair(&consult_id);
                    eprintln!("[alfonso-core] spec {consult_id}: every leaf done; campaign closed as completed");
                    closed += 1;
                }
                Ok(Some(prefrontal_core_store::SettledSpecGraph::ClosedPartial { cancelled })) => {
                    self.spec.evict_slice_fence_repair(&consult_id);
                    eprintln!(
                        "[alfonso-core] spec {consult_id}: closed as partial; cancelled leaves {}",
                        cancelled.join(",")
                    );
                    closed += 1;
                }
                Ok(_) => {}
                Err(error) => eprintln!(
                    "[alfonso-core] WARN: closable spec graph settle failed for {consult_id}: {error}"
                ),
            }
        }
        closed
    }

    /// Render the settle or reject verdicts of every earlier execution of a work item
    /// as a brief section, oldest first, so a relaunched worker knows what the chair
    /// rejected and why. Empty when no earlier attempt was evaluated; a store read
    /// error drops the section (a brief without history beats no dispatch).
    pub fn prior_attempt_verdicts_for_brief(
        &self,
        ports: &dyn CampaignPorts,
        item_id: &str,
    ) -> String {
        let Ok(task_ids) = ports.store().executions(item_id) else {
            return String::new();
        };
        let mut entries = Vec::new();
        for (index, task_id) in task_ids.iter().enumerate() {
            let Ok(Some(evaluation)) = ports.store().get_evaluation(task_id) else {
                continue;
            };
            if evaluation.outcome == "discarded" {
                continue;
            }
            let notes = evaluation
                .notes
                .as_deref()
                .map(str::trim)
                .filter(|notes| !notes.is_empty())
                .unwrap_or("(no notes recorded)");
            let score = evaluation
                .work_quality
                .map(|score| format!(", scored {score}"))
                .unwrap_or_default();
            entries.push(format!(
                "- attempt {} ({}{}): {}",
                index + 1,
                evaluation.outcome,
                score,
                notes
            ));
        }
        if entries.is_empty() {
            return String::new();
        }
        format!(
            "\n\nPrior attempts on this slice (what the chair rejected and why; the kept commits are on the earlier task branches):\n{}",
            entries.join("\n")
        )
    }

    pub async fn preserve_campaign_slice_retry(
        &self,
        ports: &dyn CampaignPorts,
        task_id: &str,
        repo_root: &str,
        base_sha: &str,
    ) -> Result<CampaignRetryPreservation, ManagerOpError> {
        let reference = prefrontal_base::worktree::reclaimed_delivery_ref(task_id);
        let Some(guard) = ports
            .checkout_slots()
            .claim(task_id, "preserve campaign slice retry")
        else {
            return Ok(CampaignRetryPreservation::Busy);
        };
        let control = prefrontal_base::worktree::RetryPreservationControl::new();
        guard.set_retry_preservation(Arc::clone(&control));
        let previous = ports
            .store()
            .get_task(task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let Some(previous) = previous else {
            return Ok(CampaignRetryPreservation::Fresh {
                reason: format!("previous execution {task_id} is missing"),
            });
        };
        let Some(worktree) = parse_worktree(&previous) else {
            return Ok(CampaignRetryPreservation::Fresh {
                reason: "previous attempt has no recorded worktree".to_string(),
            });
        };
        let task_id_owned = task_id.to_string();
        let repo_root_for_thread = repo_root.to_string();
        let original_base = worktree.base_sha.clone();
        let new_base = base_sha.to_string();
        let base_moved = original_base != new_base;
        let store = Arc::clone(ports.store());
        let reviewed_attempt = previous.clone();
        let tip_result = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            if !prefrontal_base::worktree::retry_has_saved_work(&worktree, &task_id_owned)? {
                return Ok(None);
            }
            let saved = prefrontal_base::worktree::preserve_retry_tip(
                &worktree,
                &task_id_owned,
                &repo_root_for_thread,
                &control,
            )?;
            prefrontal_base::worktree_runtime::record_interrupted_retry_preservation(
                store.as_ref(),
                &reviewed_attempt,
                &saved.tip,
                now_ms(),
            );
            let mut carried = prefrontal_base::worktree::carry_retry_to_base(
                &repo_root_for_thread,
                &original_base,
                &saved.tip,
                &new_base,
                &control,
            )?;
            carried.skipped_report =
                format!("{}\n{}", saved.skipped_report, carried.skipped_report)
                    .trim()
                    .to_string();
            carried.skipped_paths = saved.skipped_paths;
            Ok::<_, String>(Some(carried))
        })
        .await
        .map_err(|error| ManagerOpError::store(error.to_string()))?;

        let tip = match tip_result {
            Ok(Some(tip)) => tip,
            Ok(None) => {
                return Ok(CampaignRetryPreservation::Fresh {
                    reason: "the previous attempt saved no commits or edits".into(),
                })
            }
            // A ref can disappear between inspection and preservation. Repeating
            // the same missing-ref lookup later cannot recover work.
            Err(error) if error.starts_with("previous attempt does not resolve to a commit:") => {
                return Ok(CampaignRetryPreservation::Fresh { reason: error });
            }
            Err(error) => {
                let reference = parse_worktree(&previous)
                    .and_then(|worktree| {
                        prefrontal_base::worktree::confirmed_reclaimed_delivery_ref(
                            &worktree, task_id,
                        )
                    })
                    .unwrap_or_else(|| "none".into());
                return Err(ManagerOpError::invalid(format!("retry preservation failed: {error}; previous attempt retained. Recovery: {reference}")));
            }
        };

        Ok(CampaignRetryPreservation::Carried {
            tip: tip.tip,
            dispatch_base: tip.dispatch_base,
            base_moved,
            recovery_ref: reference,
            skipped_report: tip.skipped_report,
        })
    }

    /// Each sibling slice's planned paths, by slice id: its minted fence plus the
    /// outputs its own acceptance criteria and plan metadata declare. `prefix`
    /// names the current plan, so slices from older plans are left out.
    fn spec_sibling_planned_paths(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        prefix: &str,
    ) -> Result<std::collections::BTreeMap<String, Vec<String>>, ManagerOpError> {
        let mut campaign_paths = std::collections::BTreeMap::new();
        for sibling in ports
            .store()
            .campaign_sibling_declarations(campaign_id, prefix)
            .map_err(ManagerOpError::store)?
        {
            let mut metadata: Value =
                serde_json::from_str(sibling.description.as_deref().unwrap_or("{}"))
                    .unwrap_or(Value::Null);
            if let Some(fields) = metadata.as_object_mut() {
                fields.remove("dispatch_check");
            }
            let declarations = format!(
                "{}\n{}",
                sibling.acceptance_criteria.as_deref().unwrap_or_default(),
                metadata
            );
            campaign_paths.insert(
                sibling.item_id,
                prefrontal_base::task_lifecycle::brief_validation::planned_paths(
                    &sibling.file_fence,
                    &declarations,
                ),
            );
        }
        Ok(campaign_paths)
    }

    pub async fn repair_spec_dispatch_deliveries(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
    ) -> Result<bool, ManagerOpError> {
        let (recover_discarded, repairs) = ports
            .store()
            .campaign_dispatch_delivery_repairs(campaign_id)
            .map_err(ManagerOpError::store)?;
        let mut repaired_items = HashSet::new();
        if recover_discarded {
            // Recheck discard eligibility in the write transaction, then skip
            // accept or reject repairs for slices that transaction reopened.
            repaired_items.extend(
                ports
                    .store()
                    .recover_discarded_spec_slices(campaign_id, now_ms())
                    .map_err(ManagerOpError::store)?,
            );
        }
        let mut advanced = !repaired_items.is_empty();
        for repair in repairs {
            if repaired_items.contains(&repair.work_item_id) {
                continue;
            }
            let task_id = &repair.background_task_id;
            if repair.rejected {
                let recovery = ports
                    .store()
                    .record_campaign_delivery_rejection(
                        task_id,
                        repair
                            .notes
                            .as_deref()
                            .unwrap_or("recovered rejected dispatch delivery"),
                        now_ms(),
                    )
                    .map_err(|error| ManagerOpError::store(error.to_string()))?;
                // An already-reopened rejection is not progress. Counting it
                // again would spin the phase driver to its iteration cap.
                if rejection_recovery_is_progress(&recovery) {
                    advanced = true;
                    repaired_items.insert(repair.work_item_id);
                }
            } else {
                match ports.store().settle_dispatch_accept(task_id) {
                    Ok(Some(_)) => {
                        advanced = true;
                        repaired_items.insert(repair.work_item_id.clone());
                    }
                    Ok(None) => {}
                    Err(error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: settle repair for {} via {task_id} failed: {error}", repair.work_item_id
                    ),
                }
            }
        }
        Ok(advanced)
    }

    pub async fn spec_runtime_spec_drive_dispatch_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        if self.consult_is_paused(ports.as_ref(), &snapshot.consult.consult_id) {
            return Ok(false);
        }
        let campaign =
            self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
        if campaign.holding_reason == Some(SpecHoldingReason::EscalationParked) {
            return Ok(false);
        }
        let now = now_ms();
        let revision = campaign.spec_rounds_used;
        let graph_state = ports
            .store()
            .spec_graph_state(&campaign.campaign_id, revision)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        use prefrontal_core_store::SpecGraphState;
        // Check saved work off the async workers only for a partial close due now.
        let plan = if graph_state == Some(SpecGraphState::Closable) {
            ports
                .store()
                .plan_spec_partial_close(&campaign.campaign_id, revision, now)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
        } else {
            None
        };
        let saved_work_refs = if plan.is_some() {
            let store = Arc::clone(ports.store());
            let checkout_slots = ports.checkout_slots().clone();
            let campaign_id = campaign.campaign_id.clone();
            Some(
                tokio::task::spawn_blocking(move || {
                    prefrontal_base::delivery_review::saved_campaign_work_refs(
                        &store,
                        &campaign_id,
                        revision,
                        |id| checkout_slots.claim(id, "preserve cancelled slice"),
                    )
                })
                .await
                .map_err(|error| ManagerOpError::store(error.to_string()))?,
            )
        } else {
            None
        };
        let recovered = ports
            .store()
            .recover_spec_graph_wake_with_saved_work(
                &campaign.campaign_id,
                revision,
                now,
                graph_state,
                plan.as_ref().zip(saved_work_refs.as_deref()),
            )
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        // Verification leaves require a human stamp. After all implementation
        // leaves complete, graph recovery recreates only the wake that asks for
        // that stamp and never schedules another implementation attempt. A
        // successful closable graph is completed in the recovery transaction.
        if matches!(
            graph_state,
            Some(
                SpecGraphState::AwaitingVerification
                    | SpecGraphState::AwaitingOwnerRearm
                    | SpecGraphState::Closable
            )
        ) {
            return Ok(recovered);
        }
        let mut advanced = false;
        let prefix = format!(
            "wi:{}:{}:s",
            campaign.campaign_id, campaign.spec_rounds_used
        );
        let unsettled = ports
            .store()
            .list_dispatch_reconciliation(&campaign.campaign_id)
            .map_err(|error| ManagerOpError::store(error))?;
        // The slice that is running, or that this pass starts. In a project without
        // source files it lays the project out, and the others wait for it.
        let mut running_slice = unsettled
            .iter()
            .find(|intent| intent.item_id.starts_with(&prefix) && !intent.item_id.ends_with('v'))
            .map(|intent| intent.item_id.clone());
        for intent in unsettled {
            advanced |= self
                .spec_reconcile_dispatch_intent(ports.clone(), snapshot, &intent)
                .await?;
        }
        // A crash between recording the exhaustion and filing its notice leaves
        // the failure eligible. Already-filed notices do not need a payload.
        let failures = ports
            .store()
            .list_epic_failures_needing_notice(&campaign.campaign_id)
            .map_err(|error| ManagerOpError::store(error))?;
        for failure in failures {
            self.ensure_spec_dispatch_failure_wake(ports.as_ref(), snapshot, &failure)
                .await;
        }

        // Self-heal accepted-but-unsettled slices: a relaunched slice's accept
        // runs before its execution link exists in the finalize transaction's
        // view (or predates the execution-link settle fallback), leaving the
        // item in_progress with a finalized task and the graph stalled. The
        // settle is idempotent and only fires for finalize-accepted tasks.
        advanced |= self
            .repair_spec_dispatch_deliveries(ports.as_ref(), &campaign.campaign_id)
            .await?;
        let slice_identities = ports
            .store()
            .campaign_slice_identities(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?;
        // Repair can add or drop a blocker, so readiness must see the repaired
        // graph. Key the repair by the frozen bytes, not lease timestamps.
        self.spec_repair_slice_fence_dependencies_once(
            ports.as_ref(),
            &campaign.campaign_id,
            campaign.spec_rounds_used,
            slice_identities
                .iter()
                .map(|(id, role)| (id.as_str(), Some(role.as_str()))),
            SliceFenceRepairSource::Document(blake3::hash(campaign.spec_document_json.as_bytes())),
            || {
                let (append_only_files, caps) =
                    DispatchFenceInputs::decode(&campaign.spec_document_json)?;
                let dependencies =
                    Self::spec_plan_dependency_pairs(&campaign, caps, &append_only_files);
                Ok((Cow::Owned(append_only_files), dependencies))
            },
        )?;
        let ready = ports
            .store()
            .list_ready_spec_slices(&campaign.campaign_id, campaign.spec_rounds_used, &prefix)
            .map_err(|error| ManagerOpError::store(error))?;
        let parent_session = snapshot
            .consult
            .caller_session
            .as_deref()
            .ok_or_else(|| ManagerOpError::corrupt("spec dispatcher has no caller session"))?;
        let mut runs_alone = None;
        let mut waits_for = None;
        // Published once per pass, on the first slice that reaches its brief.
        let mut published_spec: Option<(String, SpecDocument)> = None;
        let mut draft_intent = None;
        let mut campaign_output_fences = None;
        // Only a brief check uses sibling paths. Read and build them once, when
        // the first slice reaches that check.
        let mut campaign_paths: Option<std::collections::BTreeMap<String, Vec<String>>> = None;
        let mut dispatch_evidence = None;
        // Fences and briefs name files from the top of the checkout, and a slice's own
        // checkout is cut and hydrated from there. Launches keep the project's folder.
        let campaign_root = snapshot.consult.repository_root();
        let checkout_top = prefrontal_base::worktree::checkout_top(&campaign_root);
        for item in ready {
            // Decided before anything is checked, so a waiting slice costs nothing.
            if let Some(running) = &running_slice {
                let alone = match runs_alone {
                    Some(alone) => alone,
                    None => *runs_alone.insert(
                        self.first_slice_runs_alone(ports.as_ref(), snapshot, &campaign)
                            .await?,
                    ),
                };
                if alone {
                    waits_for = running.rsplit(':').next().map(str::to_owned);
                    new_project::set_first_slice_wait(&campaign.campaign_id, waits_for.as_deref());
                    continue;
                }
            }
            // Both an environment-fault retry and a launch deferral use one
            // cadence registry. Do not let ordinary recovery scanning claim a
            // successor while a previous attempt is still waiting for its turn.
            if self
                .spec
                .spec_dispatch_item_reprobe_waiting(&campaign.campaign_id, &item.id, now)
            {
                continue;
            }
            let attempts = ports
                .store()
                .list_spec_dispatch_series(&item.id, campaign.spec_rounds_used)
                .map_err(|error| ManagerOpError::store(error))?;
            let ordinal = match attempts.last() {
                None => 1,
                Some(previous) if previous.state == DispatchIntentState::Failed => {
                    previous.ordinal.saturating_add(1)
                }
                Some(_) => continue,
            };
            let quota_move = item
                .rearm_at
                .filter(|_| ordinal == 1)
                .map(|at| ports.store().rearm_model_move_launch(&item.id, at))
                .transpose()
                .map_err(ManagerOpError::store)?
                .flatten();
            let spend_failure_source = item
                .rearm_at
                .filter(|_| ordinal == 1 && quota_move.is_none())
                .map(|at| {
                    ports.store().rearm_spend_failure_source(
                        &item.id,
                        campaign.spec_rounds_used,
                        at,
                    )
                })
                .transpose()
                .map_err(ManagerOpError::store)?
                .flatten();
            let owner_continuation = item
                .rearm_at
                .map(|rearm_at| {
                    ports
                        .store()
                        .rearm_continuation(&item.id, rearm_at)
                        .map_err(ManagerOpError::store)
                })
                .transpose()?
                .flatten();
            let mut continue_from = item
                .rearm_at
                .zip(
                    owner_continuation
                        .as_ref()
                        .and_then(|continuation| continuation.continue_from.as_deref()),
                )
                .filter(|_| ordinal == 1);
            let drop_missing_continuation = |rearm_at, previous: &str| {
                ports.store().drop_rearm_continuation(&item.id, rearm_at, previous, &format!(
                    "The re-arm asked to continue from {previous}, but it has no saved work, so this slice started fresh."
                )).map_err(ManagerOpError::store)
            };
            if let Some((rearm_at, previous)) = continue_from {
                let saved = match prefrontal_base::continue_from::validate_slice(
                    ports.store().as_ref(),
                    &item.id,
                    &json!(previous),
                    false,
                    |id| {
                        ports
                            .checkout_slots()
                            .claim(id, "inspect campaign slice continuation")
                    },
                ) {
                    Ok(saved) => saved.is_some(),
                    Err(error) if error.code == prefrontal_base::continue_from::WORKTREE_BUSY => {
                        continue
                    }
                    Err(error) => return Err(error),
                };
                if !saved {
                    if !drop_missing_continuation(rearm_at, previous)? {
                        continue;
                    }
                    continue_from = None;
                }
            }
            // A poisoned-session re-arm retires its failed era before dispatch,
            // so the successor starts at ordinal 1 with no live attempt to
            // preserve from. The re-arm saga names the failed execution to
            // continue; reuse the ordinary retry preservation for it instead
            // of starting fresh. Owner-cancelled and strike re-arms name none.
            let rearm_continuation = if attempts.iter().all(|attempt| {
                prefrontal_core_store::dispatch_refused_before_admission(
                    attempt.failure_reason.as_deref(),
                )
            }) {
                ports
                    .store()
                    .rearm_continuation_task(&item.id, campaign.spec_rounds_used)
                    .map_err(|error| ManagerOpError::store(error))?
            } else {
                None
            };
            // Infrastructure did not invalidate the worker's conversation or
            // checkout. Reopen the admitted attempt before considering a fresh
            // successor; model failures still use ordinary retry preservation.
            let infrastructure_previous = attempts
                .iter()
                .rev()
                .take_while(|attempt| {
                    !prefrontal_core_store::dispatch_delivery_discarded(
                        attempt.failure_reason.as_deref(),
                    )
                })
                .find(|attempt| {
                    !prefrontal_core_store::dispatch_refused_before_admission(
                        attempt.failure_reason.as_deref(),
                    )
                })
                .filter(|attempt| attempt.state == DispatchIntentState::Failed)
                .map(|attempt| (attempt.bg_task_id.clone(), attempt.intent_id.clone()));
            let infrastructure_previous =
                match (infrastructure_previous, rearm_continuation.as_ref()) {
                    (None, Some(task)) => ports
                        .store()
                        .campaign_dispatch_for_task(task)
                        .map_err(ManagerOpError::store)?
                        .map(|dispatch| (task.clone(), dispatch)),
                    (previous, _) => previous,
                };
            if let Some((previous_task, previous_dispatch)) = infrastructure_previous {
                if let Some(task) = ports
                    .store()
                    .get_task(&previous_task)
                    .map_err(ManagerOpError::store)?
                {
                    if prefrontal_core_store::AlfonsoCoreStore::campaign_infrastructure_failure(
                        &task,
                    ) && parse_worktree(&task).is_some_and(|wt| Path::new(&wt.path).is_dir())
                        && task.session_id.is_some()
                    {
                        let status = self
                            .work
                            .prompt_follow_up_status(ports.work_context().ports, &task)
                            .await;
                        match status.probe {
                            HostStatusProbe::Idle => {
                                if !self
                                    .work
                                    .prompts_in_flight
                                    .lock()
                                    .expect("prompts_in_flight poisoned")
                                    .insert(task.background_task_id.clone())
                                {
                                    continue;
                                }
                                let _prompt_guard = PromptGuard {
                                    set: Arc::clone(&self.work.prompts_in_flight),
                                    task_id: task.background_task_id.clone(),
                                };
                                let Some(guard) = ports.checkout_slots().claim(
                                    &task.background_task_id,
                                    "campaign infrastructure resume",
                                ) else {
                                    continue;
                                };
                                let key = format!(
                                    "campaign-infrastructure-resume-{previous_dispatch}@{}",
                                    task.started_at.unwrap_or(task.time_created)
                                );
                                let reply = self.work.run_prompt_follow_up(ports.clone().owned_work_ports(), task,
                                        "Your run stopped because of an outage outside your work, and the outage is over. Continue the slice from where you stopped: your session and checkout are unchanged, so don't start over or redo finished steps.".into(),
                                        Some(key), guard, false).await?;
                                if reply["ok"] == true {
                                    advanced = true;
                                }
                                continue;
                            }
                            HostStatusProbe::Gone => {}
                            // An unreadable runner is not proof the session
                            // disappeared. Keep its context until confirmed.
                            HostStatusProbe::Unconfirmed | HostStatusProbe::Active => continue,
                        }
                    }
                }
            }
            // An exhausted slice must not arm or keep a re-probe: there is no
            // successor to claim, so the entry would come due on every recovery
            // pass and re-drive this campaign forever. Its named end state is the
            // epic failure recorded with the last attempt.
            let budget_offsets = attempts
                .iter()
                .filter(|attempt| {
                    prefrontal_core_store::dispatch_attempt_is_uncharged(
                        attempt.failure_reason.as_deref(),
                    )
                })
                .count() as i64;
            if ordinal.saturating_sub(budget_offsets) > MAX_DISPATCH_ATTEMPTS {
                self.spec
                    .clear_spec_dispatch_reprobes_for_item(&campaign.campaign_id, &item.id);
                continue;
            }
            // An environment fault kills the worker before it reads a single
            // instruction, so retrying it immediately only relearns the same
            // host condition. Arm the shared expiring cadence instead; after a
            // restart, the failed attempt's settled time recreates the same due
            // point without any persisted process-local scheduler state.
            let mut environment_fault_reprobe_intent = None;
            if let Some(previous) = attempts.last() {
                if let Some(fault) = environment_fault_reason(previous.failure_reason.as_deref())
                    .or_else(|| {
                        prefrontal_core_store::dispatch_refused_before_admission(
                            previous.failure_reason.as_deref(),
                        )
                        .then_some("routing admission refused")
                    })
                {
                    let settled_at = previous.settled_at.unwrap_or(previous.created_at);
                    let due_at = settled_at.saturating_add(ENVIRONMENT_FAULT_REPROBE_MS);
                    self.spec.arm_spec_dispatch_reprobe(
                        self,
                        &previous.intent_id,
                        &campaign.campaign_id,
                        &item.id,
                        settled_at,
                    );
                    if self
                        .spec
                        .spec_dispatch_reprobe_waiting(&previous.intent_id, now)
                    {
                        eprintln!(
                            "[spec-dispatch] {} halted: environment fault ({fault}); not consuming an attempt, re-probing in {}s",
                            item.id,
                            due_at.saturating_sub(now) / 1000
                        );
                        continue;
                    }
                    environment_fault_reprobe_intent = Some(previous.intent_id.clone());
                    eprintln!(
                        "[spec-dispatch] {} re-probing after environment fault ({fault}) held for {}s",
                        item.id,
                        now.saturating_sub(settled_at) / 1000
                    );
                }
            }
            // The gate reminder exists because workers tend to run scoped tests only
            // and skip the repo gate, whose first phase is the format check, and then
            // commit unformatted code.
            //
            // The spec path is rendered WORKTREE-RELATIVE, never as the parent
            // repo's absolute path: an absolute parent path as the worker's first
            // anchor leads it to change into the caller's checkout and commit there,
            // onto the caller's own branch. The published spec lives under
            // .cortexkit/prefrontal, which is hydrated into every worktree, so the
            // relative form always resolves.
            //
            // The brief names the FOLDED spec the slice plan was cut from, never
            // the owner's draft: the review rounds do not rewrite the draft file,
            // so it can lack ids and text that the slice plan refers to. Publishing happens here, before the claim and therefore
            // before any slice worktree exists; a publish failure refuses the
            // dispatch by name instead of falling back to the draft.
            let (folded_spec, document) = match &mut published_spec {
                Some(published) => published,
                slot => {
                    let document = serde_json::from_str(&campaign.spec_document_json)
                        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
                    let relative =
                        publish_folded_spec_document(&checkout_top, &campaign, Some(&document))
                            .inspect_err(|error| {
                                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: {}", error.message);
                            })?;
                    slot.insert((relative, document))
                }
            };
            let spec_line = format!(
                "{folded_spec} (relative to your worktree root; it is hydrated there). This is the reviewed spec the slice plan was cut from; the original draft is superseded, so do not work from it."
            );
            // A relaunched slice starts blind without this: the chair's reject notes
            // live on the prior attempt's evaluation row, which the new worker cannot
            // read (it has no work(show) on the item and no git notes on the kept
            // commit). Every earlier
            // generation's verdict rides in the brief, oldest first.
            let prior_attempts = self.prior_attempt_verdicts_for_brief(ports.as_ref(), &item.id);
            // The brief names only where the reports came from; the reports
            // themselves are written into the worktree when it is prepared.
            let report_source =
                crate::spec::slice_reports::source(ports.store().as_ref(), &item.id)
                    .map_err(ManagerOpError::store)?;
            let reports_line = format!("Dependency delivery reports: .cortexkit/prefrontal/reports/slices/ (relative to your worktree; selected from {report_source}).");
            let mut metadata: Value =
                serde_json::from_str(item.description.as_deref().unwrap_or("{}"))
                    .ok()
                    .filter(Value::is_object)
                    .unwrap_or_else(|| json!({"description": item.description}));
            let cached = metadata
                .as_object_mut()
                .and_then(|m| m.remove("dispatch_check"))
                .filter(|check| check["rearm_at"] == json!(item.rearm_at));
            let criteria = item.acceptance_criteria.as_deref().unwrap_or("missing");
            let slice_text = format!(
                "Implement campaign slice `{}`.\n\n{criteria}\nSlice plan metadata: {metadata}",
                item.title
            );
            let header = format!(
                "Implement campaign slice `{}`.\n\nSpec: {}\nWork item: {}\n{reports_line}\n{}",
                item.title,
                spec_line,
                item.id,
                crate::spec::slice_evidence::BRIEF_NOTICE,
            );
            let header_end = header.len();
            let brief = format!(
                "{header}\nAcceptance criteria:\n{criteria}\nSlice plan metadata: {metadata}\n\nWorktree fence (non-negotiable): ALL edits, builds, and git commands happen inside YOUR WORKTREE (your working directory), and you read repository files from your worktree's copy. Never cd into, read from, write to, or run git against the parent repository checkout; the parent's master and working tree belong to the operator, and your work reaches them only through the reviewed merge of your task branch. Read-only files outside any repository checkout that this brief or the repository's gates name, such as prebuilt test binaries or build caches, you may read or run where they are.",
            );
            let file_fence = ports
                .store()
                .work_item_file_fence(&item.id)
                .map_err(ManagerOpError::store)?;
            let check = {
                let root = prefrontal_core::stored_path::resolve_stored_path(&checkout_top);
                let evidence = Arc::clone(dispatch_evidence.get_or_insert_with(|| {
                    Arc::new(crate::spec::slice_evidence::dispatch_read_paths(
                        &snapshot.consult,
                        &campaign,
                        &root,
                    ))
                }));
                let integration_ref = campaign.integration_ref.clone();
                let predecessors = self.campaign_predecessor_refs(ports.as_ref(), &item.id)?;
                let rearm_at = item.rearm_at;
                let file_fence = file_fence.clone();
                let mut reference_context = match tokio::time::timeout(Duration::from_secs(2), self.ctx.projects_consumer.enumerate()).await {
                         Ok(Ok(registry)) => prefrontal_base::task_lifecycle::brief_validation::DispatchReferenceContext::from_registry(&root, &slice_text, &registry),
                        _ => prefrontal_base::task_lifecycle::brief_validation::DispatchReferenceContext::default(),
                    };
                if campaign_paths.is_none() {
                    campaign_paths = Some(self.spec_sibling_planned_paths(
                        ports.as_ref(),
                        &campaign.campaign_id,
                        &prefix,
                    )?);
                }
                reference_context.campaign_paths = campaign_paths.clone().unwrap_or_default();
                // All Git reads, including gate discovery, run off the async request
                // thread. Each child has a kill deadline and the whole check is bounded.
                let work = tokio::task::spawn_blocking(move || {
                    use prefrontal_base::task_lifecycle::brief_validation as validation;
                    let (reference, base) = match dispatch_base(
                        root.to_str().unwrap_or_default(),
                        integration_ref.as_deref(),
                    ) {
                        Ok(found) => found,
                        Err(missing) => return missing.check(rearm_at, &brief),
                    };
                    // Check predecessors even when the brief check is cached:
                    // a restamp or branch rewrite can invalidate a formerly safe base.
                    for (predecessor, merged) in predecessors {
                        if merged.as_deref().is_none_or(|merged| {
                            !prefrontal_base::worktree::ref_contains_commit(
                                root.to_str().unwrap_or_default(),
                                merged,
                                &base,
                            )
                        }) {
                            return json!({"rearm_at": rearm_at, "base": base, "prompt": brief,
                                      "integration_missing_predecessor": predecessor,
                                      "integration_ref": reference, "merged_ref": merged});
                        }
                    }
                    // External repositories can acquire a pinned commit without
                    // changing the integration tip. Recheck resolution before
                    // reusing the durable drift acceptance below.
                    let gate = validation::documented_gate(&root, &base);
                    let verification = validation::slice_verification(&root, &base, &gate);
                    let mut prompt = format!("{brief}\n\n{verification}");
                    let mut check = json!({"rearm_at": rearm_at, "base": base});
                    let (validated, mut context_paths) = validation::validate_spec_dispatch(
                        &root,
                        &base,
                        &format!("{slice_text}\n\n{gate}"),
                        &file_fence,
                        &evidence.local_reads,
                        &reference_context,
                    );
                    context_paths.extend(evidence.context.iter().cloned());
                    if !context_paths.is_empty() {
                        check["context_paths"] = json!(context_paths);
                        let notes = context_paths
                            .iter()
                            .map(|path| {
                                format!("- {path}: cited for context only; not checked, and it may not exist in this checkout\n")
                            })
                            .collect::<String>();
                        prompt.insert_str(header_end, &format!("\n{notes}"));
                    }
                    match validated {
                        Ok(notes) => {
                            check["evidence"] = json!(notes);
                            prompt.push_str(&validation::warning(&notes));
                        }
                        Err(refusal) => check["offending"] = refusal.value()["offending"].clone(),
                    }
                    check["prompt"] = json!(prompt);
                    check
                });
                let mut checked = match tokio::time::timeout(Duration::from_secs(30), work).await {
                    Ok(result) => result.map_err(|e| ManagerOpError::store(e.to_string()))?,
                    Err(_) => {
                        MissingBase::Unchecked("the check took longer than 30 seconds".into())
                            .check(item.rearm_at, "")
                    }
                };
                if let Some(previous) = cached.as_ref() {
                    let request_id = Self::spec_dispatch_check_request_id(&item, previous);
                    let old_ask = AskStore::get(ports.store().as_ref(), &request_id)
                        .map_err(|e| ManagerOpError::store(e.to_string()))?;
                    // Cancellation is about the slice, even if the tip has
                    // since removed or changed the drift it was held for.
                    if old_ask.as_ref().is_some_and(|ask| {
                        ask.answer
                            .as_deref()
                            .is_some_and(Self::spec_dispatch_answer_cancels)
                    }) {
                        self.spec_dispatch_check_allowed(
                            ports.as_ref(),
                            snapshot,
                            &item,
                            previous,
                        )?;
                        continue;
                    }
                    if let Some(ask) = old_ask.as_ref() {
                        self.spec_dispatch_record_acceptance(
                            ports.as_ref(),
                            snapshot,
                            previous,
                            ask,
                        )?;
                    }
                }
                self.spec_dispatch_apply_accepted_references(
                    ports.as_ref(),
                    &campaign.campaign_id,
                    &mut checked,
                )?;
                let pinned = if let Some(previous) = cached.as_ref() {
                    let request_id = Self::spec_dispatch_check_request_id(&item, previous);
                    if Self::spec_dispatch_drift_identity(previous)
                        == Self::spec_dispatch_drift_identity(&checked)
                        || Self::spec_dispatch_pending_drift(&checked).is_none()
                    {
                        if previous.get("request_id").is_some() {
                            checked["request_id"] = json!(request_id);
                        }
                        for key in [
                            "answer_reask_root",
                            "answer_reask_count",
                            "unmatched_answer",
                        ] {
                            if let Some(value) = previous.get(key) {
                                checked[key] = value.clone();
                            }
                        }
                    } else {
                        // An answer authorizes only the drift in that ask's
                        // context. New drift gets a distinct durable ask and
                        // caller wake; never recycle the short accept label.
                        let digest = blake3::hash(checked.to_string().as_bytes());
                        checked["request_id"] = json!(format!(
                            "spec-dispatch-check-{}-{}-{digest}",
                            item.id,
                            item.rearm_at.unwrap_or(0)
                        ));
                    }
                    Self::spec_dispatch_name_missing_predecessor_hold(&item, &mut checked);
                    ports
                        .store()
                        .refresh_spec_dispatch_check(&item.id, item.rearm_at, previous, &checked)
                        .map_err(ManagerOpError::store)?
                } else {
                    Self::spec_dispatch_name_missing_predecessor_hold(&item, &mut checked);
                    ports
                        .store()
                        .pin_spec_dispatch_check(&item.id, item.rearm_at, &checked)
                        .map_err(ManagerOpError::store)?
                };
                // A competing refresh wins its own durable check. Do not
                // launch it without verifying its tip on the next pass.
                if pinned != checked {
                    continue;
                }
                if let Some(previous) = cached.as_ref() {
                    let old_request = Self::spec_dispatch_check_request_id(&item, previous);
                    if old_request != Self::spec_dispatch_check_request_id(&item, &pinned) {
                        AskStore::mark_pending_canceled_by_request_id(
                            ports.store().as_ref(),
                            &old_request,
                            now_ms(),
                        )
                        .map_err(|e| ManagerOpError::store(e.to_string()))?;
                        AskStore::mark_consumed(ports.store().as_ref(), &old_request, now_ms())
                            .map_err(|e| ManagerOpError::store(e.to_string()))?;
                    }
                }
                pinned
            };
            // A settled predecessor's merge missing from the integration branch
            // holds only this slice, behind an owner ask, while later ready slices
            // still dispatch in this pass. Failing the pass instead would count a
            // drive strike each time and end the whole campaign at the strike cap.
            if let Some(predecessor) = check["integration_missing_predecessor"].as_str() {
                eprintln!("[spec-dispatch] slice {} cannot dispatch from {} at {}: missing predecessor {predecessor} (merged_ref={}); merge that predecessor into the campaign integration branch or use work(action=\"integrate\", id=\"{}\", integration_ref=\"<branch containing every settled slice>\")", item.id, check["integration_ref"], check["base"], check["merged_ref"], campaign.campaign_id);
            }
            if !self.spec_dispatch_check_allowed(ports.as_ref(), snapshot, &item, &check)? {
                continue;
            }
            let base_sha = check["base"]
                .as_str()
                .ok_or_else(|| ManagerOpError::corrupt("dispatch check has no commit"))?;
            let mut prompt = check["prompt"].as_str().unwrap_or_default().to_string();
            // Durable checks from older dispatchers may predate the evidence
            // notice. Their frozen contract stays intact; add its local location.
            if !prompt.contains(crate::spec::slice_evidence::BRIEF_NOTICE) {
                prompt.push_str(&format!(
                    "\n\n{}",
                    crate::spec::slice_evidence::BRIEF_NOTICE
                ));
            }
            // Name the evidence core cannot hydrate (an unknown root, a missing
            // revision or path) up front, so the worker asks about those gaps
            // only instead of parking to ask for evidence it already has.
            let (frozen_include_notice, frozen_inputs) = match crate::spec::slice_evidence::gather(
                ports.store(),
                &self.ctx.projects_consumer,
                &item.id,
            )
            .await
            {
                Ok(Some(evidence)) => {
                    prompt.push_str(&evidence.brief_internal_docs());
                    prompt.push_str(&evidence.brief_gaps());
                    (
                        evidence.brief_frozen_includes(),
                        Some(evidence.frozen_inputs()),
                    )
                }
                Ok(None) => (String::new(), None),
                Err(error) => {
                    prompt.push_str(&format!("\n\nFrozen evidence could not be prepared at dispatch ({error}); worktree readiness retries it before the worker starts.\n"));
                    (String::new(), None)
                }
            };
            // Retry feedback is execution context, not a revision to the frozen slice contract.
            prompt.push_str(&prior_attempts);
            if let Some(offending) = check.get("offending") {
                prompt.push_str(&format!(
                    "\nHead accepted dispatch drift at {base_sha}: {offending}\n"
                ));
            }
            let mut target_base = base_sha.to_string();
            let mut retry_dispatch_base = None;
            let mut retry_preserved_checkout = false;
            let mut retry_continuity_notice: Option<String> = None;
            if let Some(launch) = &quota_move {
                prompt = launch["prompt"].as_str().unwrap_or_default().to_owned();
            }
            // The successor of a poisoned-session re-arm preserves from the
            // saga-named execution exactly like an ordinary retry preserves
            // from its live failed attempt. A refused selection created no
            // worktree, so preserve from the last admitted predecessor instead.
            let previous_failed_bg: Option<String> = attempts
                .iter()
                .rev()
                .take_while(|attempt| {
                    !prefrontal_core_store::dispatch_delivery_discarded(
                        attempt.failure_reason.as_deref(),
                    )
                })
                .find(|attempt| {
                    !prefrontal_core_store::dispatch_refused_before_admission(
                        attempt.failure_reason.as_deref(),
                    )
                })
                .map(|previous| previous.bg_task_id.clone())
                .or(rearm_continuation);
            let previous_failed_bg = match (continue_from, previous_failed_bg) {
                (Some((_, previous)), _) => Some(previous.to_owned()),
                (None, Some(anchor)) => {
                    match prefrontal_base::continue_from::campaign_retry_source(
                        ports.store(),
                        &anchor,
                        |id| {
                            ports
                                .checkout_slots()
                                .claim(id, "inspect campaign slice retry")
                        },
                    ) {
                        Ok(source) => Some(source.unwrap_or(anchor)),
                        Err(error)
                            if error.code == prefrontal_base::continue_from::WORKTREE_BUSY =>
                        {
                            continue
                        }
                        Err(error) => return Err(error),
                    }
                }
                (None, None) => None,
            };
            if let Some(previous_bg) = previous_failed_bg.as_deref() {
                let preservation = self
                    .preserve_campaign_slice_retry(
                        ports.as_ref(),
                        previous_bg,
                        &checkout_top,
                        base_sha,
                    )
                    .await?;
                match preservation {
                    CampaignRetryPreservation::Busy => {
                        eprintln!(
                            "[spec-dispatch] {} deferred: worktree operation in flight for {}",
                            item.id, previous_bg
                        );
                        continue;
                    }
                    CampaignRetryPreservation::Carried {
                        tip,
                        dispatch_base,
                        base_moved,
                        recovery_ref,
                        skipped_report,
                    } => {
                        target_base = tip.clone();
                        retry_preserved_checkout = true;
                        // Explicit continuation includes carried work in review even when
                        // the integration base has not moved. Ordinary retries keep their anchor.
                        retry_dispatch_base = (continue_from.is_some()
                            || spend_failure_source.is_some()
                            || base_moved)
                            .then_some(dispatch_base);
                        prompt.push_str(&format!(
                            "\n\nRetry continues from preserved previous attempt at {tip}; previous attempt's work is included.\n{skipped_report}\n"
                        ));
                        retry_continuity_notice = Some(format!(
                            "Retry starts from preserved previous attempt at base {tip}, including its preservable uncommitted changes. Recovery: {recovery_ref}.\n{skipped_report}"
                        ));
                    }
                    // Work can disappear after the eligibility check, before preservation.
                    CampaignRetryPreservation::Fresh { .. } if continue_from.is_some() => {
                        let (rearm_at, previous) = continue_from.expect("explicit continuation");
                        if !drop_missing_continuation(rearm_at, previous)? {
                            continue;
                        }
                    }
                    CampaignRetryPreservation::Fresh { reason } => {
                        prompt.push_str(&format!(
                            "\n\nThis is a retry that starts fresh from {base_sha}: {reason}. Nothing from the earlier attempt is carried over.\n"
                        ));
                        let fail_notice = format!("Retry starts fresh from {base_sha}: {reason}.");
                        retry_continuity_notice = Some(fail_notice);
                        let wake_text = format!(
                            "Campaign {} slice \"{}\" ({}) restarts fresh from {base_sha}: {reason}. Nothing from its earlier attempt is carried over.",
                            campaign.campaign_id, item.title, item.id
                        );
                        if let Ok(payload) = campaign_notify_payload(
                            ports.store(),
                            &snapshot.consult,
                            &campaign.campaign_id,
                            "dispatch_preservation_failed",
                            "not_created",
                            None,
                            None,
                            &wake_text,
                        ) {
                            let _ = self.record_spec_dispatch_caller_wake(
                                ports.as_ref(),
                                snapshot,
                                format!(
                                    "notify-preservation-failed-{item_id}-{ordinal}",
                                    item_id = item.id
                                ),
                                payload,
                            );
                        }
                    }
                }
            }
            if let Some(previous) = &spend_failure_source {
                if let Some(messages) =
                    prefrontal_base::task_lifecycle::retry_messages::earlier_answers(
                        ports.store().as_ref(),
                        previous,
                    )
                    .map_err(ManagerOpError::store)?
                {
                    prompt.push_str("\n\n");
                    prompt.push_str(&messages);
                }
            }
            let owner_addenda = ports
                .store()
                .slice_owner_addenda(&item.id)
                .map_err(ManagerOpError::store)?;
            let owner_demand = ports
                .store()
                .slice_owner_demand(&item.id)
                .map_err(ManagerOpError::store)?;
            if quota_move.is_none() && !owner_addenda.is_empty() {
                prompt.push_str("\n\n## Owner amendments\nApply these amendments in order after the minted brief above. They override any earlier brief or referenced spec lines they contradict; a later amendment takes precedence over an earlier one.\n");
                for addendum in &owner_addenda {
                    prompt.push_str(&format!(
                        "\n### Owner amendment {}\n{}\n",
                        addendum.ordinal, addendum.text
                    ));
                }
            }
            if let Some(addendum) = owner_continuation
                .as_ref()
                .and_then(|continuation| continuation.addendum.as_deref())
            {
                prompt.push_str(&format!("\n\n## Retry addendum\n\n{addendum}"));
            }
            let intent_id = dispatch_intent_id_for_rearm(
                &item.id,
                campaign.spec_rounds_used,
                ordinal,
                item.rearm_at,
            );
            let background_task_id = dispatch_task_id(&intent_id);
            // Internal docs and scripts cited by the spec come from the bound
            // checkout, not the slice's base commit. Add their hydration notice
            // after validating the brief against the base and choosing the retry prompt.
            if draft_intent.is_none() {
                draft_intent = Some(
                    ports
                        .store()
                        .get_spec_draft_snapshot(&campaign.campaign_id)
                        .map_err(ManagerOpError::store)?
                        .map(|draft| spec_draft_intent_context(&draft.draft_bytes))
                        .unwrap_or_default(),
                );
            }
            if campaign_output_fences.is_none() {
                let plan = campaign
                    .slice_plan_json
                    .as_deref()
                    .map(serde_json::from_str::<SpecSlicePlan>)
                    .transpose()
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
                campaign_output_fences = Some(
                    plan.into_iter()
                        .flat_map(|plan| plan.slices)
                        .flat_map(|slice| slice.file_fence)
                        .collect::<Vec<_>>(),
                );
            }
            let spec_context = draft_intent.iter().flatten().map(String::as_str).chain(
                // The plan does not map slices to specific reviewed sections.
                document
                    .sections
                    .iter()
                    .filter(|(section, _)| !is_ruling_section(section))
                    .map(|(_, text)| text.as_str()),
            );
            let output_fences = file_fence
                .iter()
                .chain(campaign_output_fences.iter().flatten())
                .map(String::as_str);
            prompt.push_str(&crate::spec::slice_evidence::dispatch_context_notice(
                &prefrontal_core::stored_path::resolve_stored_path(&checkout_top),
                &prompt,
                spec_context,
                output_fences,
            ));
            // Moving to another quota can reuse a launch prompt that already lists these files.
            if !frozen_include_notice.is_empty() && !prompt.contains(&frozen_include_notice) {
                prompt.push_str(&frozen_include_notice);
            }
            // Preserve demand until manager.launch creates the spending worker
            // scope. A missing model here cannot become a host-default launch:
            // core selects and persists it before any runner admission.
            let available_models: Vec<String> =
                serde_json::from_str(&snapshot.consult.available_models_json).map_err(|error| {
                    ManagerOpError::corrupt(format!("available models: {error}"))
                })?;
            let subscription_keys: Vec<String> = serde_json::from_str(
                &snapshot.consult.subscription_keys_json,
            )
            .map_err(|error| ManagerOpError::corrupt(format!("subscription keys: {error}")))?;
            let exclude_route_keys: Vec<String> = serde_json::from_str(
                &snapshot.consult.exclude_route_keys_json,
            )
            .map_err(|error| ManagerOpError::corrupt(format!("excluded routes: {error}")))?;
            let route = if let Some(launch) = &quota_move {
                SliceWorkerRoute {
                    model: Value::Null,
                    routing: launch["routing"].clone(),
                    initial_prompt: json!({"agent":"mason","parts":[{"type":"text","text":prompt}]}),
                }
            } else {
                match self
                    .route_spec_slice_worker(SliceWorkerRouteInput {
                        project_root: Some(&snapshot.consult.caller_directory),

                        prompt: &prompt,
                        available_models,
                        subscription_keys,
                        exclude_route_keys,

                        owner_demand: owner_demand.as_ref(),
                    })
                    .await?
                {
                    SliceWorkerRouting::Routed(route) => route,
                }
            };
            let mut launch_payload = json!({
                "backgroundTaskId": background_task_id,
                "providerId": snapshot.consult.caller_provider_id,
                "parentSessionId": parent_session,
                "agent": "mason",
                "directory": snapshot.consult.caller_directory,
                "description": item.title,
                "prompt": prompt,
                "model": route.model,
                "initialPrompt": route.initial_prompt,
                "routing": route.routing,
                "workItemID": item.id,
            });
            if let Some(frozen_inputs) = frozen_inputs {
                launch_payload["initialPrompt"][HYDRATION_FROZEN_INPUTS] = json!(frozen_inputs);
            }
            if let Some(launch) = &quota_move {
                launch_payload["_quotaMoveRetryAt"] = launch["_quotaMoveRetryAt"].clone();
            }
            // The SHA was fixed before the claim. A retry or delayed launch must
            // never resolve the integration branch again after the check passed.
            launch_payload["base"] = json!(target_base);
            if let Some(base) = retry_dispatch_base {
                launch_payload["retryDispatchBase"] = json!(base);
            }
            if let Some(notice) = &retry_continuity_notice {
                launch_payload["retryPreservedCheckout"] = json!(retry_preserved_checkout);
                launch_payload["retryContinuityNotice"] = json!(notice);
            }
            // A campaign whose draft named another root of the caller's project
            // cuts its slices from that root. `directory` stays the caller's
            // directory because rehoming finds a live provider by it. The launch
            // admits the target root again, so each slice carries that root's
            // execution binding and settles against it.
            if prefrontal_core::directory_key(&campaign_root) != snapshot.consult.caller_directory {
                launch_payload["targetRoot"] = json!(campaign_root);
            }
            let launch_payload_json = launch_payload.to_string();
            if ports
                .store()
                .claim_dispatch_with_owner_addenda(
                    &ClaimDispatchSuccessorInput {
                        item_id: item.id.clone(),
                        revision: campaign.spec_rounds_used,
                        ordinal,
                        launch_payload_json,
                    },
                    owner_addenda.len(),
                    owner_demand.as_ref(),
                    campaign.integration_ref.as_deref(),
                )
                .map_err(ManagerOpError::store)?
                .is_none()
            {
                continue;
            }
            if environment_fault_reprobe_intent.is_some() {
                self.spec
                    .clear_spec_dispatch_reprobes_for_item(&campaign.campaign_id, &item.id);
            }
            running_slice = Some(item.id.clone());
            advanced = true;
        }
        if waits_for.is_none() {
            new_project::set_first_slice_wait(&campaign.campaign_id, None);
        }
        Ok(advanced)
    }

    /// Whether the campaign's other slices wait for the running one: nothing has
    /// settled yet, and the commit they start from has no source file and no build
    /// file. What lies uncommitted in the project's folder doesn't count, because no
    /// slice would see it.
    async fn first_slice_runs_alone(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        campaign: &CampaignRecord,
    ) -> Result<bool, ManagerOpError> {
        if !ports
            .store()
            .settled_campaign_slice_refs(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?
            .is_empty()
        {
            return Ok(false);
        }
        let root = snapshot.consult.repository_root();
        let reference = campaign.integration_ref.clone();
        // A commit that can't be read keeps no slice waiting: the slice's own check
        // reads it again and asks.
        tokio::task::spawn_blocking(move || {
            dispatch_base(&root, reference.as_deref())
                .ok()
                .and_then(|(_, commit)| new_project::is_new_project(&root, &commit).ok())
                .unwrap_or(false)
        })
        .await
        .map_err(|error| ManagerOpError::store(error.to_string()))
    }

    /// Prepare routing demand for dispatch, without selecting under the
    /// campaign's identity. Manager launch first creates/syncs the spending
    /// worker scope, selects there, and patches the queued prompt atomically.
    pub async fn route_spec_slice_worker(
        &self,
        input: SliceWorkerRouteInput<'_>,
    ) -> Result<SliceWorkerRouting, ManagerOpError> {
        let requirements = json!({
            "iq": input.owner_demand.and_then(|demand| demand.iq).unwrap_or(SPEC_SLICE_WORKER_IQ),
            "eq": input.owner_demand.and_then(|demand| demand.eq).unwrap_or(0),
        });
        let mut routing = json!({
            "project_root":input.project_root,"requirements":requirements,
            "targetAgent":"mason","consumer":prefrontal_core::module_name!(".mason"),"availableModels":input.available_models,
            "subscriptionKeys":input.subscription_keys,"excludedRouteKeys":input.exclude_route_keys,
        });
        if let Some(pin) = input
            .owner_demand
            .and_then(|demand| demand.model.as_deref())
        {
            routing["modelPin"] = json!(pin);
        }
        Ok(SliceWorkerRouting::Routed(SliceWorkerRoute {
            model: Value::Null,
            initial_prompt: json!({"agent":"mason","parts":[{"type":"text","text":input.prompt}]}),
            routing,
        }))
    }

    /// Rebuild the process-local dispatch cadence from durable retry authority.
    /// Campaign phase checks stay outside the registry so process state remains a
    /// cache and cannot keep terminal or superseded work alive. A paused or
    /// escalation-parked campaign gets no re-probe until it resumes.
    pub fn reseed_spec_dispatch_reprobes(
        &self,
        ports: &dyn CampaignPorts,
        now: i64,
    ) -> Result<usize, ManagerOpError> {
        self.reseed_spec_dispatch_reprobes_for(ports, None, now)
    }

    /// Arm the re-probes of one campaign that resumed after a pause or an
    /// answered escalation, from its durable intents, due after the same short
    /// spread a boot reseed uses.
    pub fn rearm_spec_dispatch_reprobes_for_campaign(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        now: i64,
    ) {
        if let Err(error) = self.reseed_spec_dispatch_reprobes_for(ports, Some(campaign_id), now) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: spec dispatch re-probes for resumed campaign {campaign_id} were not re-armed: {}",
                error.message
            );
        }
    }

    fn reseed_spec_dispatch_reprobes_for(
        &self,
        ports: &dyn CampaignPorts,
        only_campaign: Option<&str>,
        now: i64,
    ) -> Result<usize, ManagerOpError> {
        let candidates = ports
            .store()
            .list_dispatch_reprobe_candidates(only_campaign)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let mut seeded = 0;
        for intent in candidates {
            let Some(consult) = ports
                .store()
                .get_consult(&intent.campaign_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            else {
                continue;
            };
            if consult.kind != ConsultKind::Spec || consult.phase.is_terminal() {
                continue;
            }
            let Some(campaign) = ports
                .store()
                .get_campaign(&intent.campaign_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            else {
                continue;
            };
            if campaign.phase.is_terminal()
                || campaign.holding_reason == Some(SpecHoldingReason::EscalationParked)
                || ports
                    .store()
                    .is_consult_paused(&intent.campaign_id)
                    .map_err(|error| ManagerOpError::store(error.to_string()))?
                || !dispatch_retry_header_has_retry(ports.store().as_ref(), intent.retry_header())
            {
                continue;
            }
            seeded += usize::from(self.spec.reseed_spec_dispatch_reprobe(
                &intent.intent_id,
                &intent.campaign_id,
                &intent.item_id,
                now,
            ));
        }
        Ok(seeded)
    }

    /// Re-drive campaigns whose deferred launch or failed environment attempt
    /// reached the shared re-probe cadence. The state remains in the registry
    /// until the intent launches or has no retry left, so a contended drive is
    /// queued again and a missed retry self-heals on the next recovery pass.
    pub async fn run_due_spec_dispatch_reprobe_rows(
        &self,
        ports: Arc<dyn CampaignPorts>,
        now: i64,
        work_item_limit: usize,
    ) -> usize {
        if work_item_limit == 0 {
            return 0;
        }
        let mut campaigns = BTreeSet::new();
        for intent_id in self
            .spec
            .due_spec_dispatch_reprobe_intents(now, work_item_limit)
        {
            let reprobable = match ports.store().get_dispatch_reprobe_candidate(&intent_id) {
                // A launch deferral stays pending. An environment-fault halt has
                // already failed its attempt and needs this same wake to claim
                // the successor after its interval expires, unless that attempt
                // was the last one allowed.
                Ok(Some(intent)) => {
                    dispatch_retry_header_has_retry(ports.store().as_ref(), intent.retry_header())
                }
                Ok(None) => false,
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: spec dispatch re-probe read failed for {intent_id}: {error}"
                    );
                    continue;
                }
            };
            if !reprobable {
                self.spec.clear_spec_dispatch_reprobe(&intent_id);
                continue;
            }
            let Some(campaign_id) = self.spec.spec_dispatch_reprobe_campaign(&intent_id) else {
                continue;
            };
            match ports.store().get_consult(&campaign_id) {
                Ok(Some(consult))
                    if consult.kind == ConsultKind::Spec && !consult.phase.is_terminal() =>
                {
                    match spec_campaign_holds_launches(ports.as_ref(), &campaign_id) {
                        // Nothing would launch: drop the campaign's re-probes rather
                        // than drive it for nothing on every pass. Resume re-arms them.
                        Ok(true) => {
                            self.spec
                                .clear_spec_dispatch_reprobes_for_campaign(&campaign_id);
                        }
                        Ok(false) => {
                            campaigns.insert(campaign_id);
                        }
                        Err(error) => eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: spec dispatch re-probe hold read failed for {intent_id}: {error}"
                        ),
                    }
                }
                Ok(_) => self.spec.clear_spec_dispatch_reprobe(&intent_id),
                Err(error) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: spec dispatch re-probe campaign read failed for {intent_id}: {error}"
                ),
            }
        }
        for campaign_id in &campaigns {
            // A campaign drive can run long (worktree preparation, launches). Wait
            // for it only as long as consult recovery waits for its own drives;
            // past that it continues on its own task and keeps the claim, so this
            // pass can return and the other recovery owners keep their cadence.
            if let Some(guard) = self.consult.claim_reprobe_drive(campaign_id) {
                self.consult
                    .drive_claimed_for_recovery(
                        Arc::new(OwnedCampaignCx::new(self, ports.clone())),
                        campaign_id.clone(),
                        guard,
                        self.consult_recovery_inline_drive_wait(),
                    )
                    .await;
            } else {
                self.kick_consult(ports.as_ref(), campaign_id.clone());
            }
        }
        campaigns.len()
    }

    /// Process only spec-owned deferred dispatch and dead-graph rows. The two
    /// bounded subpasses share one work-item budget, so one cannot hide an
    /// unbounded inner loop behind the other.
    pub async fn spec_runtime_run_spec_recovery_rows(
        &self,
        ports: Arc<dyn CampaignPorts>,
        budget: schedule_driver_contract::RecoveryBudget,
    ) -> usize {
        let work_item_limit = budget.work_item_limit().get().min(8);
        let reprobed = self
            .run_due_spec_dispatch_reprobe_rows(ports.clone(), now_ms(), work_item_limit)
            .await;
        let remaining = work_item_limit.saturating_sub(reprobed);
        let reaped = self
            .reap_dead_spec_dispatch_rows(ports.as_ref(), remaining)
            .await;
        let settled =
            self.settle_closable_spec_graph_rows(ports.as_ref(), remaining.saturating_sub(reaped));
        reprobed + reaped + settled
    }
}

/// Refusal codes that describe the parent repository rather than one slice: every ready
/// slice of every campaign in that repository is held by the same condition, so the
/// operator gets one wake per repository per hour instead of one per slice;
/// slices held by the same condition must not duplicate that wake.
pub fn is_repository_scoped_dispatch_refusal(code: &str) -> bool {
    matches!(code, "parent_dirty")
}

/// Whether a spec campaign launches nothing until its owner acts: it is paused,
/// or parked on an escalation waiting for the owner's answer.
fn spec_campaign_holds_launches(
    ports: &dyn CampaignPorts,
    campaign_id: &str,
) -> Result<bool, String> {
    if ports
        .store()
        .is_consult_paused(campaign_id)
        .map_err(|error| error.to_string())?
    {
        return Ok(true);
    }
    Ok(ports
        .store()
        .get_campaign(campaign_id)
        .map_err(|error| error.to_string())?
        .is_some_and(|campaign| {
            campaign.holding_reason == Some(SpecHoldingReason::EscalationParked)
        }))
}

/// Whether a dispatch intent can still be advanced by a re-probe. A pending intent
/// waits for its launch to be retried. Only the latest failed attempt can claim
/// a successor, and routing refusals do not spend its worker-failure budget.
/// Failed intents for done or cancelled work items are not eligible for a retry.
pub fn spec_dispatch_intent_has_retry(
    store: &AlfonsoCoreStore,
    intent: &WorkDispatchIntent,
) -> bool {
    dispatch_retry_header_has_retry(store, intent.into())
}

fn dispatch_retry_header_has_retry(
    store: &AlfonsoCoreStore,
    intent: prefrontal_core_store::DispatchRetryHeader<'_>,
) -> bool {
    match intent.state {
        DispatchIntentState::Pending => true,
        DispatchIntentState::Failed
            if !prefrontal_core_store::dispatch_delivery_discarded(intent.failure_reason) =>
        {
            store
                .spec_dispatch_retry_series(intent.item_id, intent.campaign_revision)
                .ok()
                .flatten()
                .is_some_and(|(latest, uncharged)| {
                    latest == intent.intent_id
                        && intent.ordinal.saturating_sub(uncharged) < MAX_DISPATCH_ATTEMPTS
                })
        }
        _ => false,
    }
}

/// The effect id and wake text for a dispatch refusal. Repository-scoped codes key on
/// the repository and the hour so the dedup store folds the slices; other codes stay
/// per intent and name the slice in the text.
pub fn spec_dispatch_refusal_wake_identity(
    intent: &WorkDispatchIntent,
    code: &str,
    rendered_error: &str,
    repository_path: &str,
    now: i64,
) -> (String, String, bool) {
    if is_repository_scoped_dispatch_refusal(code) {
        let hour_bucket = now.max(0) / 3_600_000;
        let repo_digest = {
            use sha2::Digest;
            format!("{:x}", sha2::Sha256::digest(repository_path.as_bytes()))
        };
        let effect_id = format!(
            "notify-dispatch-refusal-{code}-{}-{hour_bucket}",
            &repo_digest[..16]
        );
        let text = format!(
            "Spec slice dispatch in {repository_path} is blocked by {code}: {rendered_error}. Every ready slice of every campaign in this repository waits on the same condition and resumes automatically once the tree is clean; this reminder repeats at most hourly while it holds."
        );
        (effect_id, text, false)
    } else {
        let effect_id = format!("notify-dispatch-refusal-{}-{code}", intent.intent_id);
        let text = format!(
            "Spec slice `{}` (campaign {}) dispatch is blocked by {code}: {rendered_error}. Parent repository: {repository_path}.",
            intent.item_id, intent.campaign_id
        );
        (effect_id, text, true)
    }
}

#[derive(Debug)]
pub enum CampaignRetryPreservation {
    Busy,
    Carried {
        tip: String,
        dispatch_base: String,
        base_moved: bool,
        recovery_ref: String,
        skipped_report: String,
    },
    /// Nothing was preserved, so no recovery ref was written.
    Fresh {
        reason: String,
    },
}

/// The model demand and available catalog captured for a slice worker's launch.
pub struct SliceWorkerRouteInput<'a> {
    pub project_root: Option<&'a str>,

    pub prompt: &'a str,
    pub available_models: Vec<String>,
    pub subscription_keys: Vec<String>,
    pub exclude_route_keys: Vec<String>,

    pub owner_demand: Option<&'a prefrontal_core_store::SliceOwnerDemand>,
}

/// The launch fields a selected slice-worker route supplies: the model, the
/// first prompt carrying that model (and its variant), and the routing record
/// the worker's later sends and reselection read.
pub struct SliceWorkerRoute {
    model: Value,
    initial_prompt: Value,
    pub routing: Value,
}

pub enum SliceWorkerRouting {
    Routed(SliceWorkerRoute),
}
