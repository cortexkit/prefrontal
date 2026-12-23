use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use subc_protocol::ErrorBody;

use super::{refuse, ManagerRuntime};

pub(super) fn is_runner_head_role(role: AgentRole) -> bool {
    matches!(
        role,
        AgentRole::Head | AgentRole::Hiree | AgentRole::WorkspaceHead
    )
}

pub(super) enum PlanControl {
    InspectOrFlush,
    SetModel,
}

impl ManagerRuntime {
    /// Only started heads have plan state on a runner; a live role alone is not enough.
    pub(super) fn plan_control_binding(
        &self,
        agent_id: &str,
        control: PlanControl,
    ) -> Result<RunnerHeadBinding, ErrorBody> {
        let (agent_read_error, binding_read_error, not_head, not_adopted) = match control {
            PlanControl::InspectOrFlush => (
                "Core couldn't read the head's record.",
                "Core couldn't read the head's runner record.",
                "agent_id must name a live agent on a runner.",
                "This agent isn't running on a runner.",
            ),
            PlanControl::SetModel => (
                "Core couldn't read this head's record. Try again.",
                "Core couldn't read this head's runner record. Try again.",
                "agent_id doesn't name a live head.",
                "This head isn't running on a runner yet, so its model can't be changed here.",
            ),
        };
        let agent = self
            .store
            .get_agent_row(agent_id)
            .map_err(|_| refuse("runner_head_store", agent_read_error))?;
        if !agent.is_some_and(|agent| is_runner_head_role(agent.role) && agent.terminal.is_none()) {
            return Err(refuse("runner_head_not_runner_head", not_head));
        }
        self.store
            .runner_head_binding(agent_id)
            .map_err(|_| refuse("runner_head_store", binding_read_error))?
            .filter(|binding| binding.adopted_at_ms.is_some())
            .ok_or_else(|| refuse("runner_head_not_runner_head", not_adopted))
    }
}
