//! Revision-checked registry snapshots for periodic reconciliation passes.

use std::sync::Arc;

use crate::agent_registry::{
    row_to_agent, storage_error, AgentRegistryError, AgentRow, SELECT_AGENT,
};
use crate::read_input_revisions::{self, Revisions};
use crate::AlfonsoCoreStore;

// The historical agent table or the three inputs to the production agent view.
const AGENT_ROWS: &[&str] = &[
    "agent",
    "agent_identity_replica_agent",
    "agent_residence",
    "agent_runtime",
];

#[derive(Default)]
pub(crate) struct Snapshots {
    revision: Revisions,
    lists: [Option<Arc<[AgentRow]>>; 2],
    session_discovery_after: Option<String>,
}
impl prefrontal_core::held_memory::Collection for Snapshots {
    fn entries(&self) -> usize {
        self.lists.iter().flatten().map(|list| list.len()).sum()
    }
}
prefrontal_core::held_bytes!(Snapshots {
    revision,
    lists,
    session_discovery_after
});

impl AlfonsoCoreStore {
    /// Reuse a registry listing between reconciliation passes if the rows
    /// have not changed. Keep live-only and inclusive snapshots separate so
    /// the routine live pass does not have to read retired agents.
    pub fn reconciliation_agent_rows(
        &self,
        include_gone: bool,
    ) -> Result<Arc<[AgentRow]>, AgentRegistryError> {
        self.with_read(|conn| {
            // Read the revisions and the rows in one SQLite snapshot, so a
            // racing registry write cannot mark an old list as current.
            let revision = read_input_revisions::read(conn)?;
            let mut cached = self.reconciliation_agents.lock().unwrap();
            if !cached.revision.same(&revision, AGENT_ROWS) {
                cached.revision = revision;
                cached.lists = [None, None];
            }
            let list = &mut cached.lists[usize::from(include_gone)];
            if let Some(rows) = list {
                return Ok(Ok(Arc::clone(rows)));
            }
            let filter = if include_gone {
                ""
            } else {
                " WHERE terminal_reason IS NULL"
            };
            let rows = conn
                .prepare_cached(&format!("{SELECT_AGENT}{filter} ORDER BY agent_id"))?
                .query_map([], row_to_agent)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(
                crate::residence_session::readable_agents(conn, rows).map(|rows| {
                    let rows = Arc::from(rows);
                    *list = Some(Arc::clone(&rows));
                    rows
                }),
            )
        })
        .map_err(storage_error)?
    }

    /// Walk the inclusive local roster in agent ID order. Keep the position
    /// across registry changes and advance even if a selected agent is offline.
    pub fn session_discovery_agents(
        &self,
        machine_id: &str,
        limit: Option<usize>,
    ) -> Result<Vec<String>, AgentRegistryError> {
        let rows = self.reconciliation_agent_rows(true)?;
        let local: Vec<_> = rows
            .iter()
            .filter(|agent| {
                agent
                    .residence
                    .as_ref()
                    .is_some_and(|r| r.machine_id == machine_id)
            })
            .map(|agent| &agent.agent_id)
            .collect();
        let Some(limit) = limit else {
            return Ok(local.into_iter().cloned().collect());
        };
        let mut cached = self.reconciliation_agents.lock().unwrap();
        let start = cached
            .session_discovery_after
            .as_ref()
            .map_or(0, |after| local.partition_point(|id| *id <= after));
        let selected: Vec<_> = local[start..]
            .iter()
            .chain(&local[..start])
            .take(limit)
            .map(|id| (*id).clone())
            .collect();
        if let Some(last) = selected.last() {
            cached.session_discovery_after = Some(last.clone());
        }
        Ok(selected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };

    #[test]
    fn unchanged_snapshots_are_reused_and_retirement_only_removes_the_live_row() {
        let scratch = crate::ScratchDir::new("reconciliation-agent-rows");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "reconciliation-agent-rows",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let rows = |include_gone| store.reconciliation_agent_rows(include_gone).unwrap();
        let empty = rows(false);
        assert!(empty.is_empty());
        assert!(Arc::ptr_eq(&empty, &rows(false)));

        let agent = store
            .claim_for_create(
                &CreateAgentRow {
                    name: "Reconcile Head".into(),
                    tag: "reconcile".into(),
                    role: AgentRole::Assistant,
                    project_id: None,
                    workspace_id: None,
                    persona_ref: None,
                    residence: AgentResidence {
                        machine_id: store.ensure_local_machine_binding().unwrap().machine_id,
                        harness: ResidenceHarness::OpenCode,
                        address_json: r#"{"server":"local","session":"ses_reconcile","version":1}"#
                            .into(),
                        epoch: 1,
                        state: ResidenceState::Live,
                    },
                    created_at_ms: 1,
                },
                None,
            )
            .unwrap();
        let live = rows(false);
        let inclusive = rows(true);
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].agent_id, agent.agent_id);
        assert!(inclusive[0].terminal.is_none());
        store.mark_entorhinal_reconciled(2).unwrap();
        assert!(
            Arc::ptr_eq(&live, &rows(false)),
            "unrelated writes stay quiet"
        );
        assert!(
            Arc::ptr_eq(&inclusive, &rows(true)),
            "the two modes do not displace one another"
        );

        store.dispose_agent(&agent.agent_id, 3).unwrap();
        assert!(rows(false).is_empty());
        let gone = rows(true);
        assert_eq!(gone.len(), 1);
        assert_eq!(gone[0].agent_id, agent.agent_id);
        assert!(gone[0].terminal.is_some());
        assert_eq!(gone[0].residence, live[0].residence);
        assert!(Arc::ptr_eq(&gone, &rows(true)));
    }
}
