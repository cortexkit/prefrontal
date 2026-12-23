//! Read the worker roles that a new launch would use without waiting for catalog refreshes.

use prefrontal_base::catalog_consumer::{CatalogConsumer, CATALOG_ROLE_INVALID};
use prefrontal_base::catalog_generation::CatalogPin;
use prefrontal_base::catalog_install::InstallRoleReadState;
use prefrontal_base::persona::role::contract::workers::WORKER_CONTRACTS;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::op_error::ManagerOpError;

#[cfg(test)]
mod tests;

pub const OP: &str = "worker.roles";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    agent_id: Option<String>,
}

pub(crate) fn read(
    store: &AlfonsoCoreStore,
    catalog: Option<&CatalogConsumer>,
    params: Value,
) -> Result<Value, ManagerOpError> {
    let request: Request = serde_json::from_value(params)
        .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
    let agent = request.agent_id.as_deref();
    if let Some(agent) = agent {
        let row = store.get_agent_row(agent).map_err(ManagerOpError::store)?;
        let local = store
            .get_local_machine_binding()
            .map_err(ManagerOpError::store)?;
        let residence = row.as_ref().and_then(|row| row.residence.as_ref());
        // The registry can know an agent's identity without hosting its persona.
        if !residence
            .zip(local.as_ref())
            .is_some_and(|(residence, local)| residence.machine_id == local.machine_id)
        {
            return Err(ManagerOpError {
                code: "agent_not_found",
                message: "No agent has this id on this computer.".into(),
            });
        }
    }

    let ready = catalog.and_then(|catalog| {
        let InstallRoleReadState::Ready(installed) = catalog.install_role_read_state() else {
            return None;
        };
        // Any supported contract can have a delegate. Until the persona read
        // succeeds, none can safely be reported as falling back to the computer.
        let delegates = match agent {
            Some(agent) => Some(catalog.persona_effective_role_delegates(agent)?),
            None => None,
        };
        Some((installed, delegates))
    });
    let contracts: Vec<_> = WORKER_CONTRACTS
        .iter()
        .map(|contract| {
            let id = contract.id;
            let Some((installed, delegates)) = &ready else {
                return json!({"contract": id, "role": null, "source": null, "state": "unknown"});
            };
            // Launch admission refuses an invalid installed pin even when a
            // persona names another role for the same contract.
            if let Some((pin, _)) = installed.invalid_role(id) {
                return json!({
                    "contract": id, "role": role(pin), "source": "computer",
                    "state": "invalid", "reason": CATALOG_ROLE_INVALID,
                });
            }
            if let Some(pin) = delegates.as_ref().and_then(|pins| pins.get(id)) {
                return json!({"contract": id, "role": role(pin), "source": "persona", "state": "ok"});
            }
            if let Some(pin) = installed.role(id) {
                return json!({"contract": id, "role": role(pin), "source": "computer", "state": "ok"});
            }
            json!({"contract": id, "role": "builtin", "source": "builtin", "state": "ok"})
        })
        .collect();
    Ok(json!({"contracts": contracts}))
}

fn role(pin: &CatalogPin) -> Value {
    json!({"package": pin.name, "version": pin.version})
}
