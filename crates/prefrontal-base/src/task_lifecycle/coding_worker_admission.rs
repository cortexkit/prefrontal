use crate::carrier_ops::HEAD_NOT_REGISTERED;
use crate::op_error::ManagerOpError;
use prefrontal_core_store::agent_registry::{AgentRole, ResolveSessionAgent};
use prefrontal_core_store::AlfonsoCoreStore;

pub const WORKSPACE_HEAD_NO_CODING_WORKERS: &str = "workspace_head_no_coding_workers";

/// Use the verified launching session (or the stored campaign caller session),
/// not a caller-supplied agent name, to check the launching agent's seat.
pub fn require_coding_worker_admission(
    store: &AlfonsoCoreStore,
    parent_session: &str,
) -> Result<(), ManagerOpError> {
    let agent_id = match store
        .resolve_live_agent_id_by_session_id(parent_session)
        .map_err(ManagerOpError::store)?
    {
        ResolveSessionAgent::Live(agent_id) => agent_id,
        // Existing callers without a registered head, including internal worker
        // sessions, do not occupy a workspace head seat.
        ResolveSessionAgent::NotFound => return Ok(()),
        ResolveSessionAgent::Ambiguous => {
            return Err(ManagerOpError {
                code: HEAD_NOT_REGISTERED,
                message: "More than one live Fonso claims this chat, so prefrontal can't tell who is launching the worker. Ask the person to check the Fonsos' chats in the app.".into(),
            });
        }
    };
    if store
        .get_agent_row(&agent_id)
        .map_err(ManagerOpError::store)?
        .is_some_and(|agent| agent.role == AgentRole::WorkspaceHead)
    {
        return Err(ManagerOpError {
            code: WORKSPACE_HEAD_NO_CODING_WORKERS,
            message: "A workspace head doesn't launch coding workers or spec campaigns. Ask the head of the project that owns the code; sidekick and Athena stay open to you."
                .into(),
        });
    }
    Ok(())
}
