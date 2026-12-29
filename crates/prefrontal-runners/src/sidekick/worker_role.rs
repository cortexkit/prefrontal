use std::sync::Arc;

use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::WorkGraphStore;
use tokio::time::{timeout_at, Instant};

use super::task_role_pin::{check_call_worker_role, CallPinGuard};
use crate::catalog_consumer::install_roles_unread;
use crate::persona::role::contract::workers::{worker_contract, WorkerContract};
use crate::persona::role::launch::{CatalogRoleLaunch, WorkerRoleSource};
use crate::persona::wire::WireError;
use crate::persona_service::PersonaService;

fn reader_contract() -> &'static WorkerContract {
    worker_contract("prefrontal/reader@1").expect("reader is a registered worker contract")
}

/// A sidekick call uses the owner of the campaign that launched its caller,
/// even if the caller's parent session does not identify that owner.
pub fn reader_agent(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    session: &str,
) -> Option<String> {
    reader_agent_checked(store, session)
        .unwrap_or_else(|_| crate::entorhinal_sessions::initiating_agent(store, session))
}

/// A request waiting to resume must not mistake a failed read for an absent owner.
pub fn reader_agent_checked(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    session: &str,
) -> Result<Option<String>, String> {
    let task = match store
        .get_task_by_session(session)
        .map_err(|error| error.to_string())?
    {
        Some(task) => Some(task),
        None => store
            .get_task(session.strip_prefix("alfonso:").unwrap_or(session))
            .map_err(|error| error.to_string())?,
    };
    if let Some(task) = task {
        if let Some(item) = store
            .work_item_for_execution(&task.background_task_id)
            .map_err(|error| error.to_string())?
        {
            if let Some((campaign, _, _)) = store
                .work_item_campaign(&item)
                .map_err(|error| error.to_string())?
            {
                if let Some(agent) = store
                    .work_owner_agent("consult", &campaign)
                    .map_err(|error| error.to_string())?
                {
                    return Ok(Some(agent));
                }
            }
        }
    }
    crate::entorhinal_sessions::initiating_agent_checked(store, session)
}

pub async fn admit(
    persona: &PersonaService,
    _store: &Arc<prefrontal_core_store::AlfonsoCoreStore>,
    agent: Option<&str>,
    guard: &CallPinGuard,
    budget: std::time::Duration,
) -> Result<(), WireError> {
    let contract = reader_contract();
    // Isolated runtime tests that do not exercise catalog reads have no consumer.
    #[cfg(any(test, feature = "test-support"))]
    if crate::test_mode::active() && persona.catalog_consumer().is_none() {
        return guard.admit_worker_role(crate::persona::role::launch::WorkerRoleChoice {
            id: contract.builtin_choice_id.into(),
            digest: None,
            source: WorkerRoleSource::Builtin,
            agent_id: None,
        });
    }

    let deadline = Instant::now() + budget;
    let catalog = timeout_at(deadline, persona.wait_for_catalog_consumer())
        .await
        .map_err(|_| install_roles_unread())?;
    let installed = catalog
        .wait_for_worker_roles_until(contract, agent, None, deadline)
        .await?;
    let selection = catalog.select_worker_role(contract, &installed, agent, None)?;
    guard.admit_worker_role(selection.choice)
}

pub fn launch_for_call(
    persona: &PersonaService,
    agent: Option<&str>,
    call_id: &str,
) -> Result<Option<CatalogRoleLaunch>, WireError> {
    #[cfg(any(test, feature = "test-support"))]
    if crate::test_mode::active() && persona.catalog_consumer().is_none() {
        return Ok(None);
    }
    let catalog = persona
        .catalog_consumer()
        .ok_or_else(install_roles_unread)?;
    let selection = check_call_worker_role(call_id, |frozen| {
        let contract = reader_contract();
        let installed = catalog.installed_roles();
        if frozen.source != WorkerRoleSource::Persona {
            // An eligible computer-wide or built-in pin survives a later
            // persona read failure. Only a new choice needs the persona again.
            let retained = catalog.select_worker_role(contract, &installed, None, Some(frozen))?;
            if !retained.reselected {
                return Ok(retained);
            }
        }
        catalog.select_worker_role(contract, &installed, agent, Some(frozen))
    })?;
    catalog.catalog_role_launch(&selection)
}
