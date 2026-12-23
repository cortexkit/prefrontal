//! One moving integration branch for settlement and dependent slice dispatch.

use prefrontal_base::op_error::ManagerOpError;
use prefrontal_core::campaign::CampaignStore;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::ConsultKind;
use prefrontal_core::work_graph::{store::WorkGraphStore, types::WorkItemDepType};
use serde_json::{json, Value};

impl CampaignService {
    pub fn work_integrate_op(
        &self,
        ports: &dyn CampaignPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let id = params["id"]
            .as_str()
            .ok_or_else(|| ManagerOpError::invalid("integrate requires a campaign id"))?;
        let requested = params["integration_ref"].as_str().ok_or_else(|| {
            ManagerOpError::invalid("integrate requires integration_ref, a branch name")
        })?;
        let snapshot = ports
            .store()
            .get_consult_snapshot(id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid(format!("campaign {id} not found")))?;
        let campaign = ports
            .store()
            .get_campaign(id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("integrate requires a spec campaign"))?;
        if snapshot.consult.kind != ConsultKind::Spec {
            return Err(ManagerOpError::invalid(
                "integrate requires a spec campaign",
            ));
        }
        let caller = params["callerDirectory"]
            .as_str()
            .ok_or_else(|| ManagerOpError::invalid("integrate requires callerDirectory"))?;
        if snapshot.consult.caller_directory != prefrontal_core::directory_key(caller) {
            return Err(ManagerOpError::invalid(
                "campaign is not visible in the caller directory",
            ));
        }
        let root = snapshot.consult.repository_root();
        let resolved =
            prefrontal_base::worktree::validate_campaign_integration_branch(&root, requested)
                .map_err(git_error)?;
        let branch = resolved.branch;
        let tip = resolved.sha;
        let slices = ports
            .store()
            .settled_campaign_slice_refs(id)
            .map_err(ManagerOpError::store)?;
        let missing = slices
            .iter()
            .filter(|(_, merged)| {
                merged.as_deref().is_none_or(|merged| {
                    !prefrontal_base::worktree::ref_contains_commit(&root, merged, &tip)
                })
            })
            .map(|(slice, merged)| {
                format!(
                    "{slice} (merged_ref={})",
                    merged.as_deref().unwrap_or("missing")
                )
            })
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(ManagerOpError { code: "campaign_integration_missing_slices", message: format!("campaign {id} cannot integrate on {branch}: missing settled slices {}; merge their recorded merged refs into {branch}, then retry", missing.join(", ")) });
        }
        prefrontal_base::call_keepalive::blocking::check().map_err(ManagerOpError::store)?;
        ports
            .store()
            .set_campaign_integration_ref(
                id,
                campaign.integration_ref.as_deref(),
                &branch,
                &slices,
                prefrontal_base::clock::now_ms(),
            )
            .map_err(ManagerOpError::store)?;
        Ok(json!({"campaign_id": id, "integration_ref": branch, "tip": tip}))
    }

    pub fn campaign_predecessor_refs(
        &self,
        ports: &dyn CampaignPorts,
        item: &str,
    ) -> Result<Vec<(String, Option<String>)>, ManagerOpError> {
        let settled = ports
            .store()
            .work_item_campaign(item)
            .map_err(ManagerOpError::store)?
            .map(|(campaign, _, _)| {
                ports
                    .store()
                    .settled_campaign_slice_refs(&campaign)
                    .map_err(ManagerOpError::store)
            })
            .transpose()?
            .unwrap_or_default();
        ports
            .store()
            .deps(item)
            .map_err(ManagerOpError::store)?
            .into_iter()
            .filter(|edge| edge.to_id == item && edge.dep_type == WorkItemDepType::Blocks)
            .map(|edge| {
                let context = ports
                    .store()
                    .settlement_context(&edge.from_id)
                    .map_err(ManagerOpError::store)?;
                let merged = context.existing_merged_ref.or_else(|| {
                    settled
                        .iter()
                        .find(|(id, _)| *id == edge.from_id)
                        .and_then(|(_, merged)| merged.clone())
                });
                Ok((edge.from_id, merged))
            })
            .collect()
    }
}

fn git_error(error: prefrontal_base::worktree::Refusal) -> ManagerOpError {
    ManagerOpError {
        code: error.code,
        message: error.message,
    }
}

use crate::campaign::{CampaignPorts, CampaignService};
