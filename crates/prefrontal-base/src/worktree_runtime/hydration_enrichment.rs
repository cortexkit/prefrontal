use std::{collections::BTreeSet, path::Path, sync::Arc};

use prefrontal_core_store::AlfonsoCoreStore;

use crate::projects_consumer::SharedProjectsConsumer;

/// Adds spec-campaign material to a worker's checkout while it is hydrated: the
/// reports of the campaign's earlier work items and the evidence pack for this one.
/// Campaign code implements it, and `prefrontal-core-module` installs it on the
/// worktree runtime. Without it, hydration skips these steps.
pub trait HydrationEnrichment: Send + Sync {
    /// Constraints stored by the specification campaign that minted this worker's work item.
    fn campaign_constraints(
        &self,
        store: &AlfonsoCoreStore,
        task_id: &str,
    ) -> Result<Option<String>, String>;

    /// Called before hydration reads the declared artifacts. Resolves the task's work
    /// item and collects the earlier work items' reports. `None` means the task has nothing
    /// to add; an error stops hydration with that message.
    fn begin(
        &self,
        store: &AlfonsoCoreStore,
        task_id: &str,
    ) -> Result<Option<Box<dyn HydrationEnrichmentRun>>, String>;
}

/// One task's enrichment, carried between the hydration steps so each part runs at
/// its own point in the flow.
#[async_trait::async_trait]
pub trait HydrationEnrichmentRun: Send {
    /// Called after the declared artifacts are read and before the checkout is
    /// rebuilt. Gathers the work item's evidence pack.
    async fn gather(
        &mut self,
        store: &Arc<AlfonsoCoreStore>,
        projects: &SharedProjectsConsumer,
    ) -> Result<(), String>;

    /// Paths from the gathered evidence that launch hydration must not copy from the live checkout.
    fn frozen_inputs(&self) -> BTreeSet<String>;

    /// Called once the checkout is hydrated, before excludes and the build budget
    /// apply. Writes the reports and the evidence pack into `checkout`.
    fn write(self: Box<Self>, checkout: &Path) -> Result<(), String>;
}

/// The paths a task's spec slice receives as frozen evidence, for launch
/// hydration to leave alone. A dispatch records them in the launch prompt, and
/// hydration reads them from there; this gathers the evidence only for a task
/// launched before dispatches recorded them. With no hook installed, or a task
/// with nothing to add, the set is empty.
pub async fn unrecorded_frozen_inputs(
    hook: Option<&dyn HydrationEnrichment>,
    store: &Arc<AlfonsoCoreStore>,
    projects: &SharedProjectsConsumer,
    task_id: &str,
    launch_prompt: Option<&str>,
) -> Result<BTreeSet<String>, String> {
    if crate::worktree::recorded_frozen_inputs(launch_prompt).is_some() {
        return Ok(BTreeSet::new());
    }
    let Some(mut run) = hook
        .map(|hook| hook.begin(store.as_ref(), task_id))
        .transpose()?
        .flatten()
    else {
        return Ok(BTreeSet::new());
    };
    run.gather(store, projects).await?;
    Ok(run.frozen_inputs())
}
