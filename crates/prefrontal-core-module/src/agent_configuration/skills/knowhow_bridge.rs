use std::path::Path;

use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::skill_inventory::{Inventory, Location, Lookup};
use subc_protocol::ErrorBody;

use super::{choices, knowhow_persona, refusal, store_refusal, ManagerRuntime};
use crate::{plugin_access, plugin_skills};

/// Refusals of a skill search or read. The caller is a Fonso, not the person at
/// the configuration page, so the texts differ from [`refusal`]'s for one code.
pub fn knowhow_refusal(code: &str) -> ErrorBody {
    let message = match code {
        "agent_held_elsewhere" => {
            "This Fonso runs on another computer now, so its skills can only be read there."
        }
        "skill_inventory_stale" => {
            "This Fonso's skills changed while they were being read. Make the same call again."
        }
        "skill_source_unavailable" => {
            "This skill can't be read right now, so nothing was opened, and no other skill with a similar name was used instead. Try again later, or search for another skill."
        }
        "skill_not_available" => {
            "This skill isn't available to this Fonso: it's turned off in the Fonso's configuration, or its plugin isn't turned on for it. Only the person can change that."
        }
        _ => return refusal(code),
    };
    ErrorBody::new(code, message)
}

/// A request's resolved skills and the authorized plugin listing used to resolve them.
pub struct KnowhowInventory {
    inventory: Inventory,
    snapshot: plugin_skills::Snapshot,
    agent: String,
    generation: u64,
}

impl KnowhowInventory {
    /// Take `agent` and `root` from the daemon's caller binding, not from request parameters.
    pub async fn load(
        manager: &ManagerRuntime,
        agent: &str,
        root: Option<&Path>,
        installed: &InstalledPackages,
    ) -> Result<Self, ErrorBody> {
        let generation = plugin_access::generation(agent);
        let (inventory, snapshot) = resolve(manager, agent, root, installed, None).await?;
        Ok(Self {
            inventory,
            snapshot,
            agent: agent.into(),
            generation,
        })
    }

    pub fn inventory(&self) -> &Inventory {
        &self.inventory
    }

    pub fn ensure_current(&self, manager: &ManagerRuntime) -> Result<(), ErrorBody> {
        self.snapshot.ensure_current()?;
        if self.generation != plugin_access::generation(&self.agent) {
            return Err(knowhow_refusal("skill_inventory_stale"));
        }
        check_residence(manager, &self.agent)
    }

    pub async fn read_plugin(
        &self,
        manager: &ManagerRuntime,
        installed: &InstalledPackages,
        root: Option<&Path>,
        row_id: &str,
        path: Option<&str>,
    ) -> Result<String, ErrorBody> {
        self.ensure_current(manager)?;
        let Lookup::Visible(row) = self.inventory.lookup(row_id) else {
            return Err(knowhow_refusal("skill_source_unavailable"));
        };
        let Some(Location::Plugin { producer_id, .. }) = &row.location else {
            return Err(knowhow_refusal("skill_source_unavailable"));
        };
        let file = manager
            .plugin_skills()
            .read_visible(&self.snapshot, producer_id, path, |fresh| async move {
                let Ok((inventory, _)) =
                    resolve(manager, &self.agent, root, installed, Some(fresh)).await
                else {
                    return false;
                };
                matches!(inventory.lookup(row_id), Lookup::Visible(row)
                    if matches!(row.location, Some(Location::Plugin { .. })))
            })
            .await?;
        self.ensure_current(manager)?;
        Ok(file.text)
    }
}

fn check_residence(manager: &ManagerRuntime, agent: &str) -> Result<(), ErrorBody> {
    if !manager
        .store
        .agent_held_here(agent)
        .map_err(store_refusal)?
    {
        return Err(knowhow_refusal("agent_held_elsewhere"));
    }
    Ok(())
}

async fn resolve(
    manager: &ManagerRuntime,
    id: &str,
    root: Option<&Path>,
    installed: &InstalledPackages,
    snapshot: Option<plugin_skills::Snapshot>,
) -> Result<(Inventory, plugin_skills::Snapshot), ErrorBody> {
    check_residence(manager, id)?;
    let stored = manager
        .store
        .agent_configuration(id)
        .map_err(store_refusal)?;
    let (agent, configured) = knowhow_persona(&manager.store, id, installed, stored.as_ref())?
        .ok_or_else(|| refusal("agent_not_found"))?;
    let fallback;
    let root = match root {
        Some(root) => Some(root),
        None => {
            let binding = manager
                .store
                .runner_head_binding(id)
                .map_err(store_refusal)?;
            fallback = manager.skill_project_folder(&agent, binding.as_ref()).await;
            fallback.as_deref()
        }
    };
    let (resolved, snapshot) = manager
        .resolved_skills_with_snapshot(
            &agent,
            root,
            installed,
            &configured.lists,
            choices(&configured.persona, &stored),
            snapshot,
        )
        .await;
    Ok((resolved.inventory, snapshot))
}
