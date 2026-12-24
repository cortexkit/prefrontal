//! The mandatory capabilities a worker inherits from the Fonso that launches
//! it. A module that checks a Fonso's tool calls has to check those of its
//! workers too, or a Fonso could get around the checks by delegating.

use prefrontal_core::manager::{task_record::ManagerTaskRecord, ManagerTaskStore};
use prefrontal_core_store::{agent_registry::ResolveSessionAgent, AlfonsoCoreStore};
use serde_json::Value;

use super::worker_plan_admission::MasonPlanUnavailable;
use crate::{
    catalog_install::revision_capabilities,
    fetch_plan::{
        head_tool_groups::is_prefrontal_tag,
        required::{met_by_planned_tools, RequiredCapabilities},
    },
    persona::{
        catalog::loader::head_persona_package, manifest::PersonaNeed, private,
        revision::SourceRevisionPayload,
    },
    persona_service::PersonaService,
};

/// How far up a chain of workers their Fonso is looked for.
const MAX_PARENTS: usize = 8;

/// What the launching Fonso's persona requires, and the plan it runs on.
#[derive(Debug, Default)]
pub struct Inherited {
    required: RequiredCapabilities,
    head_plan: Option<Value>,
}

impl Inherited {
    /// Read them for a worker of `head_session`. A launch waits for a module
    /// that has to answer; a refresh of the `accepted` plan keeps that plan.
    pub(crate) fn read(
        store: &AlfonsoCoreStore,
        persona: &PersonaService,
        task: Option<&ManagerTaskRecord>,
        head_session: &str,
        accepted: Option<&Value>,
    ) -> Result<Self, MasonPlanUnavailable> {
        let unread = |cause: String| MasonPlanUnavailable::Transient {
            cause: format!("persona_capabilities_unavailable: {cause}"),
        };
        let Some(agent) = launching_agent(store, task, head_session).map_err(unread)? else {
            return Ok(Self::default());
        };
        let tags = mandatory_tags(store, persona, &agent).map_err(unread)?;
        if tags.is_empty() {
            return Ok(Self::default());
        }
        let binding = store
            .runner_head_binding(&agent)
            .map_err(|error| unread(error.to_string()))?;
        Ok(Self {
            required: RequiredCapabilities {
                tags,
                wait: accepted.is_none(),
                accepted_hooks: accepted.map(step_items).unwrap_or_default(),
                hooked: binding
                    .iter()
                    .flat_map(|binding| step_items(&binding.plan))
                    .filter_map(|item| item["provider"].as_str().map(str::to_owned))
                    .collect(),
            },
            head_plan: binding.map(|binding| binding.plan),
        })
    }

    /// The capabilities a launch waits for while the module that they name is
    /// starting: those of a module whose hooks the Fonso's plan has.
    pub(crate) fn awaited(&self) -> Vec<String> {
        let hooked = |tag: &&String| {
            tag.split_once(':')
                .is_some_and(|(module, _)| self.required.hooked.contains(module))
        };
        let tags = self.required.tags.iter().filter(|_| self.required.wait);
        tags.filter(hooked).cloned().collect()
    }

    /// Leave out what the Fonso's own plan meets with tools: those belong to
    /// the Fonso, and a worker has the tools of its role.
    pub(crate) fn without_tools(self, modules: &[Value]) -> RequiredCapabilities {
        let Self {
            mut required,
            head_plan,
        } = self;
        if let Some(plan) = &head_plan {
            required
                .tags
                .retain(|tag| !met_by_planned_tools(plan, modules, tag));
        }
        required
    }
}

fn step_items(plan: &Value) -> Vec<Value> {
    plan["step_transform_items"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn launching_agent(
    store: &AlfonsoCoreStore,
    task: Option<&ManagerTaskRecord>,
    head_session: &str,
) -> Result<Option<String>, String> {
    let of_task = |task_id: &str| -> Result<Option<String>, String> {
        let row = store
            .session_scope_for_task(task_id)
            .map_err(|error| error.to_string())?;
        let Some(parent) = row.and_then(|row| row.parent) else {
            return Ok(None);
        };
        let head = store
            .session_scope_for_ref(&parent.scope_ref)
            .map_err(|error| error.to_string())?;
        Ok(head.and_then(|head| head.agent_id))
    };
    if let Some(task) = task {
        if let Some(agent) = of_task(&task.background_task_id)? {
            return Ok(Some(agent));
        }
    }
    let mut session = head_session.to_owned();
    for _ in 0..MAX_PARENTS {
        match store
            .resolve_live_agent_id_by_session_id(&session)
            .map_err(|error| error.to_string())?
        {
            ResolveSessionAgent::Live(agent) => return Ok(Some(agent)),
            ResolveSessionAgent::Ambiguous => {
                return Err(format!("several Fonsos claim session {session}"))
            }
            ResolveSessionAgent::NotFound => {}
        }
        let Some(parent) = store
            .get_task_by_session(&session)
            .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        if let Some(agent) = of_task(&parent.background_task_id)? {
            return Ok(Some(agent));
        }
        match parent.parent_session_id {
            Some(next) if next != session => session = next,
            _ => return Ok(None),
        }
    }
    Ok(None)
}

/// The mandatory capabilities of the persona an agent is set to, whether or not
/// its running plan was already composed with it. Prefrontal serves its own
/// tool groups itself, and a worker has the tools of its role, so they are left
/// out.
fn mandatory_tags(
    store: &AlfonsoCoreStore,
    persona: &PersonaService,
    agent: &str,
) -> Result<Vec<String>, String> {
    mandatory(persona_revision(store, persona, agent)?)
}

/// The mandatory capabilities of the persona that an agent's running plan was
/// composed with, as the store has it. The installed catalog isn't asked.
pub(crate) fn running_mandatory_tags(
    store: &AlfonsoCoreStore,
    agent: &str,
) -> Result<Vec<String>, String> {
    mandatory(applied_revision(store, agent)?)
}

fn mandatory(payload: Option<SourceRevisionPayload>) -> Result<Vec<String>, String> {
    let Some(payload) = payload else {
        return Ok(Vec::new());
    };
    let capabilities = revision_capabilities(&payload).map_err(|error| error.to_string())?;
    Ok(capabilities
        .into_iter()
        .filter(|item| item.need == PersonaNeed::Mandatory)
        .map(|item| item.capability)
        .filter(|tag| !is_prefrontal_tag(tag))
        .collect())
}

fn persona_revision(
    store: &AlfonsoCoreStore,
    persona: &PersonaService,
    agent: &str,
) -> Result<Option<SourceRevisionPayload>, String> {
    let local = store
        .agent_local_persona(agent)
        .map_err(|error| error.to_string())?;
    if let Some(local) = local {
        let Some(package) = local.checked_package() else {
            return applied_revision(store, agent);
        };
        return private::revision(&package)
            .map(|revision| Some(revision.payload))
            .map_err(|error| error.message);
    }
    let row = store
        .agent_configuration(agent)
        .map_err(|error| error.to_string())?
        .filter(|row| !row.autonomy_only);
    let registered = store
        .get_agent_row(agent)
        .map_err(|error| error.to_string())?
        .and_then(|row| row.persona_ref);
    let package = head_persona_package(
        row.as_ref()
            .map(|row| row.persona_id.as_str())
            .or(registered.as_deref()),
    );
    let installed = persona
        .catalog_consumer()
        .map(|catalog| catalog.installed_packages());
    if let Some(material) = installed
        .as_ref()
        .and_then(|installed| installed.persona(package))
    {
        return Ok(Some(material.revision().payload.clone()));
    }
    // The install isn't read yet, for example just after a start.
    applied_revision(store, agent)
}

/// The persona the Fonso's running plan was composed with.
fn applied_revision(
    store: &AlfonsoCoreStore,
    agent: &str,
) -> Result<Option<SourceRevisionPayload>, String> {
    store
        .active_persona_metadata(&format!("agent:{agent}"))
        .map_err(|error| error.to_string())?
        .map(|(_, raw)| serde_json::from_str(&raw).map_err(|error| error.to_string()))
        .transpose()
}
