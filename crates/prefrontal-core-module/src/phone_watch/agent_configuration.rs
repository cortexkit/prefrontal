use std::collections::BTreeMap;

use prefrontal_base::catalog_install::InstallRoleReadState;
use prefrontal_base::fetch_plan::head_selection::HeadSelection;
use prefrontal_core_module::agent_configuration::{
    plugin_access_wake, refusal, skill_watch_counters, target, ReadRequest,
};
use prefrontal_core_store::agent_registry::{AgentResidence, AgentRole};
use prefrontal_core_store::catalog_plan::{ConfigurationPlanRef, ConfigurationWatchInputs};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{blocking, encode, FeedWake, HandlerOutcome, Watch};

pub(super) const INPUTS: &[&str] = &[
    "agent_configuration",
    "agent",
    "agent_identity_replica_agent",
    "agent_residence",
    "entorhinal_residence",
    "runner_head_binding",
    "runner_head_state",
    "runner_head_plan_persona",
    "catalog_plan_applied",
    "private_persona_pin",
    "persona_active_revision",
];

#[derive(Debug, PartialEq)]
struct HintState {
    revision: Value,
    persona_in_effect: Value,
    inventory_revision: Value,
    pin_states: BTreeMap<String, Value>,
    access_generation: u64,
}

impl HintState {
    fn new(read: &Value, access_generation: u64) -> Self {
        let inventory = &read["skillInventory"];
        Self {
            revision: read["revision"].clone(),
            persona_in_effect: read["persona_in_effect"].clone(),
            inventory_revision: inventory["revision"].clone(),
            pin_states: inventory["items"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|row| Some((row["id"].as_str()?.to_owned(), row["pinState"].clone())))
                .collect(),
            access_generation,
        }
    }
}

// Compare the applied references too: a newly applied key can still resolve
// to the same row and leave that row's pin state unchanged.
#[derive(Clone, Default, PartialEq)]
struct AppliedPins {
    skills: BTreeMap<String, String>,
    plugins: BTreeMap<String, String>,
}

#[derive(PartialEq)]
struct StoreState {
    inputs: ConfigurationWatchInputs,
    role: AgentRole,
    project: Option<String>,
    workspace: Option<String>,
    residence: Option<AgentResidence>,
    pins: AppliedPins,
}

fn store_state(
    store: &AlfonsoCoreStore,
    id: &str,
    prior: Option<&(StoreState, Option<ConfigurationPlanRef>)>,
) -> Result<(StoreState, Option<ConfigurationPlanRef>), ErrorBody> {
    let agent = target(store, id)?;
    let (inputs, plan_ref, plan) = store
        .configuration_watch_inputs(id, prior.and_then(|(_, key)| key.as_ref()))
        .map_err(|_| refusal("store_error"))?;
    let pins = if let Some((state, _)) = prior.filter(|(_, key)| *key == plan_ref) {
        state.pins.clone()
    } else {
        plan.as_ref()
            .and_then(|plan| HeadSelection::from_plan(plan).ok().flatten())
            .map_or_else(AppliedPins::default, |selection| AppliedPins {
                skills: selection.pinned_skills,
                plugins: selection.pinned_plugins,
            })
    };
    Ok((
        StoreState {
            inputs,
            role: agent.role,
            project: agent.project_id,
            workspace: agent.workspace_id,
            residence: agent.residence,
            pins,
        },
        plan_ref,
    ))
}

pub(super) async fn run(watch: Watch) -> HandlerOutcome {
    let Ok(ReadRequest { agent_id }) = serde_json::from_value(watch.params.clone()) else {
        return crate::error_body_outcome(refusal("invalid_params"));
    };
    let mut feed = FeedWake::new(&watch.state.store, INPUTS);
    let mut wake = plugin_access_wake();
    let mut counters = skill_watch_counters(&agent_id);
    let catalog = watch.state.manager.persona.catalog_consumer();
    let mut publications = catalog
        .as_ref()
        .map(|catalog| catalog.install_publications());
    let mut installed_flows = catalog
        .as_ref()
        .map(|catalog| catalog.installed_flow_changes());
    let mut sent = None;
    let mut stored = None;
    let mut install_changed = false;
    loop {
        // Sample before discovery so an event racing the read is not lost.
        let observed = skill_watch_counters(&agent_id);
        let mut recheck = sent.is_none() || observed != counters || install_changed;
        let tables_changed = !feed.take_tables().is_empty();
        if recheck || tables_changed {
            let params = match watch.readmit() {
                Ok(params) => params,
                Err(outcome) => return outcome,
            };
            let Ok(request) = serde_json::from_value(params) else {
                return crate::error_body_outcome(refusal("invalid_params"));
            };
            if stored.is_none() || tables_changed {
                // Table notifications name no agent. Compare this agent's
                // store inputs before doing discovery or contacting Plexus.
                let store = watch.state.store.clone();
                let owner = agent_id.clone();
                let prior = stored.take();
                let current = tokio::select! {
                    biased;
                    _ = watch.stopped() => return HandlerOutcome::Streamed,
                    result = blocking(move || store_state(&store, &owner, prior.as_ref()).map(|current| (prior, current))) => match result {
                        Some(Ok(state)) => state,
                        Some(Err(error)) => return crate::error_body_outcome(error),
                        None => return crate::error_body_outcome(refusal("store_error")),
                    },
                };
                let (prior, current) = current;
                install_changed |= prior
                    .as_ref()
                    .is_some_and(|(prior, _)| prior.pins != current.0.pins);
                recheck |= prior.as_ref().map(|(state, _)| state) != Some(&current.0);
                stored = Some(current);
            }
            if !recheck {
                continue;
            }
            counters = observed;
            let payload = tokio::select! {
                biased;
                _ = watch.stopped() => return HandlerOutcome::Streamed,
                result = watch.state.manager.read_agent_configuration(request) => match result {
                    Ok(payload) => payload,
                    Err(error) => return crate::error_body_outcome(error),
                },
            };
            let (_, _, access_generation) = counters;
            let payload = HintState::new(&payload, access_generation);
            // Installed flows and applied pins can change without a saved revision.
            if std::mem::take(&mut install_changed) || sent.as_ref() != Some(&payload) {
                let kind = if sent.is_none() { "resync" } else { "changed" };
                if watch
                    .emit(encode(
                        &json!({"kind": kind, "agentId": agent_id, "revision": payload.revision}),
                    ))
                    .await
                    .is_err()
                {
                    return HandlerOutcome::Streamed;
                }
                sent = Some(payload);
            }
            continue;
        }
        tokio::select! {
            biased;
            _ = watch.stopped() => return HandlerOutcome::Streamed,
            _ = feed.notify.notified() => {}
            Ok(()) = wake.changed() => {}
            change = async {
                match &mut publications {
                    Some(updates) => updates.changed().await.map(|()| {
                        matches!(&*updates.borrow_and_update(), InstallRoleReadState::Ready(_))
                    }),
                    None => std::future::pending().await,
                }
            } => match change {
                Ok(published) => install_changed = published,
                Err(_) => publications = None,
            },
            change = async {
                match &mut installed_flows {
                    Some(updates) => updates.changed().await,
                    None => std::future::pending().await,
                }
            } => match change {
                Ok(()) => install_changed = true,
                Err(_) => installed_flows = None,
            },
        }
    }
}

#[cfg(test)]
#[path = "../plugin_access/configuration_watch_tests.rs"]
mod tests;
