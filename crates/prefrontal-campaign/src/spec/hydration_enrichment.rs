use std::{collections::BTreeSet, path::Path, sync::Arc};

use prefrontal_core::{campaign::store::CampaignStore, work_graph::store::WorkGraphStore};
use prefrontal_core_store::AlfonsoCoreStore;

use prefrontal_base::projects_consumer::SharedProjectsConsumer;
use prefrontal_base::worktree_runtime::{HydrationEnrichment, HydrationEnrichmentRun};

use super::{slice_evidence, slice_reports};

pub struct SliceHydrationEnrichment;

struct SliceHydrationRun {
    work_item: String,
    reports: Option<Vec<(String, String)>>,
    evidence: Option<slice_evidence::SliceEvidence>,
}

impl HydrationEnrichment for SliceHydrationEnrichment {
    fn campaign_constraints(
        &self,
        store: &AlfonsoCoreStore,
        task_id: &str,
    ) -> Result<Option<String>, String> {
        let Some(item) = store
            .work_item_for_execution(task_id)
            .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        let Some((campaign_id, _, role)) = store
            .work_item_campaign(&item)
            .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        if slice_reports::slice_number(role.as_deref()).is_none() {
            return Ok(None);
        }
        let campaign = store
            .get_campaign(&campaign_id)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("slice campaign {campaign_id} missing"))?;
        let mut document = super::runtime::stored_spec_document(&campaign)
            .map_err(|error| format!("campaign {campaign_id}: {}", error.message))?;
        Ok(document.sections.remove("constraints"))
    }

    fn begin(
        &self,
        store: &AlfonsoCoreStore,
        task_id: &str,
    ) -> Result<Option<Box<dyn HydrationEnrichmentRun>>, String> {
        // One work item lookup serves both the slice reports and the evidence.
        let Some(work_item) = store
            .work_item_for_execution(task_id)
            .map_err(|error| format!("resolve slice reports: {error}"))?
        else {
            return Ok(None);
        };
        let (source, reports) = slice_reports::collect(store, &work_item)
            .map_err(|error| format!("collect slice reports: {error}"))?;
        Ok(Some(Box::new(SliceHydrationRun {
            work_item,
            reports: (source != "not a campaign slice").then_some(reports),
            evidence: None,
        })))
    }
}

#[async_trait::async_trait]
impl HydrationEnrichmentRun for SliceHydrationRun {
    async fn gather(
        &mut self,
        store: &Arc<AlfonsoCoreStore>,
        projects: &SharedProjectsConsumer,
    ) -> Result<(), String> {
        self.evidence = slice_evidence::gather(store, projects, &self.work_item)
            .await
            .map_err(|error| format!("collect slice evidence: {error}"))?;
        Ok(())
    }

    fn frozen_inputs(&self) -> BTreeSet<String> {
        self.evidence
            .as_ref()
            .map(slice_evidence::SliceEvidence::frozen_inputs)
            .unwrap_or_default()
    }

    fn write(self: Box<Self>, checkout: &Path) -> Result<(), String> {
        if let Some(reports) = self.reports {
            slice_reports::write_reports(checkout, &reports)?;
        }
        if let Some(evidence) = self.evidence {
            slice_evidence::write(checkout, &evidence)?;
        }
        Ok(())
    }
}
