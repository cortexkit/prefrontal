use super::{now_ms, ManagerRuntime, PREFRONTAL_MODULE_ID};
use crate::agent_registry_ops::{RegistryCaller, RegistryOpError, OP_CREATE, OP_DISPOSE, OP_MERGE};
use serde_json::Value;
use std::sync::Arc;

impl ManagerRuntime {
    pub async fn dispatch_agent_identity_relay_at_root(
        self: &Arc<Self>,
        method: &str,
        params: Value,
        registration_root: Option<&str>,
        caller: &RegistryCaller,
    ) -> Result<Value, RegistryOpError> {
        let relay = Arc::clone(&self.identity_relay.read().expect("identity relay poisoned"));
        let result = crate::agent_identity_relay::dispatch_completing_create_as(
            self.store.as_ref(),
            relay.as_ref(),
            method,
            params.clone(),
            &Ok,
            registration_root,
            caller,
        )
        .await?;
        if matches!(method, OP_DISPOSE | OP_MERGE) {
            // The relay waits until the local replica reflects the agent's final
            // state. Never queue against a stale row.
            if let Some(agent) = params.get("agent_id").and_then(Value::as_str) {
                self.reconcile_terminal_identity(agent);
            }
        }
        if method == OP_CREATE {
            if let (Some(project), Some(session)) = (
                result.pointer("/agent/project_id").and_then(Value::as_str),
                result
                    .pointer("/agent/residence/address_json/session")
                    .and_then(Value::as_str),
            ) {
                if let Some(placement) = self
                    .store
                    .agent_placement_snapshot()
                    .map_err(|e| RegistryOpError::storage(e.to_string()))?
                {
                    if let Some(root) = placement
                        .projects
                        .iter()
                        .find(|p| p.project_id == project)
                        .and_then(|p| p.roots.first())
                    {
                        self.work
                            .note_primary_session_evidence(session, root, now_ms());
                    }
                }
            }
        }
        Ok(result)
    }

    pub(crate) fn reconcile_terminal_identity(self: &Arc<Self>, agent: &str) {
        self.launch_head_registration(Some(agent.to_owned()));
        if let Ok(reconciler) = self.flows.require_flow_reconciler() {
            if let Err(error) = crate::flow_reconcile::terminal_agent(reconciler, agent) {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] terminal flow queue for {agent} failed: {error:?}"
                );
            }
        }
    }

    pub fn kick_hire_outcome(&self, proposer: &str) {
        self.inbox.kick_runner_head_inbox(proposer);
    }
}
