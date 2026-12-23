use super::*;
use crate::catalog_flow::builtin_templates::mapping;
use prefrontal_core_store::flow_templates::TemplateRetirementCandidate;
use std::collections::HashSet;

// Opt in only when the catalog flow handles the same events for the agent.
const RETIRABLE_BUILTINS: &[&str] = &["docs-proposals"];
const WAIT_FOR_LIFECYCLE_MS: i64 = 60 * 60 * 1000;

/// The replacement's catalog package name and the name of its installed copy.
fn catalog_names(template: &str) -> Result<(String, &'static str), ErrorBody> {
    mapping(template)
        .and_then(|(_, copy)| {
            let (scope, name) = copy.split_once("--")?;
            Some((format!("@{scope}/{name}"), copy))
        })
        .ok_or_else(|| error(format!("no catalog package mapping for {template}")))
}

impl FlowReconciler {
    pub(super) fn note_superseded_template_end(&self, template: &str, flow_id: &str, now: i64) {
        if RETIRABLE_BUILTINS.contains(&template) {
            // Let lifecycle events or snapshots settle the local flow-template
            // row. Retry an acknowledged end if the row is still live in an hour.
            self.template_retirement_retries.lock().unwrap().insert(
                flow_id.into(),
                AgentWork {
                    retry_at: now.saturating_add(WAIT_FOR_LIFECYCLE_MS),
                    ..AgentWork::default()
                },
            );
        }
    }

    fn superseded_template_candidates(
        &self,
        now: i64,
    ) -> Result<Vec<(&'static str, TemplateRetirementCandidate)>, ErrorBody> {
        let mut candidates = Vec::new();
        for &template in RETIRABLE_BUILTINS {
            let (package, copy) = catalog_names(template)?;
            let rows = self
                .store
                .flow_template_retirement_candidates(template, &package, copy, None)
                .map_err(error)?;
            candidates.extend(rows.into_iter().map(|row| (template, row)));
        }
        let mut retries = self.template_retirement_retries.lock().unwrap();
        if !retries.is_empty() {
            let candidates: HashSet<_> = candidates
                .iter()
                .map(|(_, row)| row.flow_id.as_str())
                .collect();
            retries.retain(|flow_id, work| {
                // Keep acknowledgments through changes to catalog intent. Drop
                // retry state once the flow is no longer a candidate.
                (work.failures == 0 && work.retry_at > now) || candidates.contains(flow_id.as_str())
            });
        }
        candidates.retain(|(_, row)| {
            retries
                .get(&row.flow_id)
                .is_none_or(|work| work.retry_at <= now)
        });
        Ok(candidates)
    }

    fn can_retire_template(
        &self,
        template: &str,
        row: &TemplateRetirementCandidate,
    ) -> Result<bool, ErrorBody> {
        if !self.store.agent_held_here(&row.agent_id).map_err(error)? {
            return Ok(false);
        }
        Ok(row.agent_deleted
            || !self
                .references(&format!("agent:{}", row.agent_id))?
                .iter()
                .any(|reference| reference.package == template && reference.instance.is_some()))
    }

    pub(super) fn superseded_template_work_due(&self, now: i64) -> Result<bool, ErrorBody> {
        for (template, row) in self.superseded_template_candidates(now)? {
            if self.can_retire_template(template, &row)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) async fn reconcile_superseded_templates(&self, now: i64) -> Result<(), ErrorBody> {
        let candidates = self.superseded_template_candidates(now)?;
        if candidates.is_empty() || self.flow_provider_absent().await {
            return Ok(());
        }
        let mut failure = None;
        for (template, row) in candidates {
            let lock = self.agent_lock(&row.agent_id);
            let _guard = lock.lock().await;
            if let Err(failed) = self.try_retire_template(template, &row.flow_id, now).await {
                Self::backoff(
                    self.template_retirement_retries
                        .lock()
                        .unwrap()
                        .entry(row.flow_id.clone())
                        .or_default(),
                    now,
                );
                tracing::warn!(agent_id = %row.agent_id, flow_id = %row.flow_id,
                    message = %failed.message, "could not retire a superseded template instance");
                failure.get_or_insert(failed);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn try_retire_template(
        &self,
        template: &str,
        flow_id: &str,
        now: i64,
    ) -> Result<(), ErrorBody> {
        if self
            .template_retirement_retries
            .lock()
            .unwrap()
            .get(flow_id)
            .is_some_and(|work| work.retry_at > now)
        {
            return Ok(());
        }
        // A binding, catalog choice, or persona may have changed while waiting
        // for the agent lock. Check again before sending anything.
        let (package, copy) = catalog_names(template)?;
        let Some(row) = self
            .store
            .flow_template_retirement_candidates(template, &package, copy, Some(flow_id))
            .map_err(error)?
            .pop()
        else {
            return Ok(());
        };
        if self.can_retire_template(template, &row)? {
            self.end_template_flow(flow_id).await?;
            self.note_superseded_template_end(template, flow_id, now);
        }
        Ok(())
    }
}
