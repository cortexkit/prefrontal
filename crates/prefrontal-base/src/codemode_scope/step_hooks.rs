//! Which of a session's tools a program doesn't get because the session's plan
//! lets modules check them, and the hooks its executor has to ask for the rest.

use std::collections::BTreeMap;

use prefrontal_core_store::{
    run_scope::OwnedRunScope, session_scope::SessionScopeKind, session_scope::SessionScopeRow,
    AlfonsoCoreStore,
};
use prefrontal_ground::program_step_hooks::{Gap, Otherwise, ProgramStepHooks, CAPABILITY};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::CatalogTool;
use crate::{
    fetch_plan::{plan::composed_tool_names, required},
    persona::{role::contract::workers::READ_ONLY_DENYLIST, tool_gate::CODEMODE_CAPABILITY},
    task_lifecycle::inherited_capabilities::running_mandatory_tags,
};

/// The plan a session's programs follow.
#[derive(Clone, Copy)]
pub(super) struct FollowedPlan<'a> {
    pub plan: &'a Value,
    /// The identity of the plan as the runner received it.
    pub identity: &'a str,
}

/// The members of the open answer that the plan's step hooks decide. They stay
/// with the run: a repeated open must not offer the same tools without them.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct FrozenHooks {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    step_hooks: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    omitted_tools: Vec<OmittedTool>,
}

#[derive(Debug, Serialize, Deserialize)]
struct OmittedTool {
    tool: String,
    module: String,
    code: String,
    message: String,
}

impl FrozenHooks {
    pub(super) fn json(&self) -> serde_json::Result<Option<String>> {
        if self.step_hooks.is_none() && self.omitted_tools.is_empty() {
            return Ok(None);
        }
        serde_json::to_string(self).map(Some)
    }

    /// Add the members to the open answer. A run without them keeps the bytes
    /// its answer had before they existed.
    pub(super) fn add(row: &OwnedRunScope, reply: &mut Value) -> serde_json::Result<()> {
        let Some(json) = &row.program_hooks_json else {
            return Ok(());
        };
        if let Value::Object(members) = serde_json::to_value(serde_json::from_str::<Self>(json)?)? {
            for (name, member) in members {
                reply[name] = member;
            }
        }
        Ok(())
    }
}

/// Whether the module that runs programs asks the hooks itself. It is the one
/// whose catalog offers the tool that starts programs. While its catalog can't
/// be read, nothing shows that it does.
fn executor_asks(modules: &[Value]) -> bool {
    let starts_programs = |module: &&Value| {
        module["roles"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|role| role["tools"].as_array())
            .flatten()
            .filter_map(|tool| tool["capabilities"].as_array())
            .flatten()
            .any(|tag| tag == CODEMODE_CAPABILITY)
    };
    let mut executors = modules.iter().filter(starts_programs).peekable();
    executors.peek().is_some()
        && executors.all(|module| {
            module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provides| provides.iter().any(|entry| entry == CAPABILITY))
        })
}

/// Why the programs of one session don't get some tools.
pub(super) enum Gate {
    Hooks {
        hooks: ProgramStepHooks,
        executor_asks: bool,
    },
    /// The session needs a module's checks, and which ones can't be read.
    Unknown,
}

impl Gate {
    /// Decide from the plan and from the module list that the program's catalog
    /// was just made from. Only a session whose plan can't be read costs more:
    /// a few store lookups by id that show whether its persona requires such checks.
    pub(super) fn of(
        store: &AlfonsoCoreStore,
        scope: &SessionScopeRow,
        plan: Option<&Value>,
        modules: &[Value],
    ) -> Self {
        let cause = match plan.map(ProgramStepHooks::read) {
            Some(Ok(hooks)) => {
                return Self::Hooks {
                    hooks,
                    executor_asks: executor_asks(modules),
                }
            }
            Some(Err(cause)) => cause,
            None => "no plan is recorded for the session".to_owned(),
        };
        let required = match requires_step_transforms(store, scope, modules) {
            Ok(required) => required,
            Err(error) => {
                tracing::warn!(session = ?scope.bound_session, scope_ref = %scope.scope_ref,
                    cause = %cause, error = %error,
                    "codemode_step_hooks_unknown: programs of this session get no tool that runs commands or changes files, because neither its plan nor what its persona requires can be read");
                return Self::Unknown;
            }
        };
        if required {
            tracing::warn!(session = ?scope.bound_session, scope_ref = %scope.scope_ref,
                cause = %cause,
                "codemode_step_hooks_unknown: programs of this session get no tool that runs commands or changes files, because its persona requires a module's checks and its plan can't be read");
            return Self::Unknown;
        }
        Self::Hooks {
            hooks: ProgramStepHooks::default(),
            executor_asks: false,
        }
    }

    pub(super) fn gap(&self, tool: &CatalogTool) -> Option<Gap> {
        match self {
            // A subscription names a tool as the module's own catalog does.
            Self::Hooks {
                hooks,
                executor_asks,
            } => hooks.gap(&tool.op, *executor_asks),
            Self::Unknown => tool
                .capabilities
                .iter()
                .any(|tag| READ_ONLY_DENYLIST.contains(&tag.as_str()))
                .then_some(Gap::Uncheckable),
        }
    }

    /// Take the tools out that the program doesn't get, and say what its
    /// executor has to know about the hooks.
    pub(super) fn apply(
        &self,
        kind: SessionScopeKind,
        followed: Option<FollowedPlan<'_>>,
        tools: Vec<CatalogTool>,
    ) -> (Vec<CatalogTool>, FrozenHooks) {
        let mut frozen = FrozenHooks {
            step_hooks: match (self, followed) {
                (
                    Self::Hooks {
                        hooks,
                        executor_asks: true,
                    },
                    Some(followed),
                ) => hooks.member(followed.identity),
                _ => None,
            },
            omitted_tools: Vec::new(),
        };
        let mut kept = Vec::with_capacity(tools.len());
        for tool in tools {
            let Some(gap) = self.gap(&tool) else {
                kept.push(tool);
                continue;
            };
            let direct = followed.is_some_and(|followed| {
                composed_tool_names(followed.plan, &tool.module).any(|name| name == tool.op)
            });
            let otherwise = match kind {
                _ if direct => Otherwise::Direct,
                SessionScopeKind::Head => Otherwise::UnusableForFonso,
                SessionScopeKind::Worker => Otherwise::UnusableForWorker,
            };
            frozen.omitted_tools.push(OmittedTool {
                message: gap.program_message(&tool.op, otherwise),
                code: gap.code().into(),
                tool: tool.op,
                module: tool.module,
            });
        }
        (kept, frozen)
    }

    /// The tools of `tools` that programs don't get, by name.
    pub(super) fn left_out(&self, tools: &[CatalogTool]) -> BTreeMap<String, Gap> {
        tools
            .iter()
            .filter_map(|tool| Some((tool.tool.clone(), self.gap(tool)?)))
            .collect()
    }
}

/// Whether the persona of the session, or for a worker the persona of the Fonso
/// that launched it, requires something that a step-transform module offers.
fn requires_step_transforms(
    store: &AlfonsoCoreStore,
    scope: &SessionScopeRow,
    modules: &[Value],
) -> Result<bool, String> {
    let agent = match (&scope.agent_id, &scope.parent) {
        (Some(agent), _) => Some(agent.clone()),
        (None, Some(parent)) => store
            .session_scope_for_ref(&parent.scope_ref)
            .map_err(|error| error.to_string())?
            .and_then(|parent| parent.agent_id),
        (None, None) => None,
    };
    let Some(agent) = agent else {
        return Ok(false);
    };
    Ok(required::needs_step_transform(
        modules,
        &running_mandatory_tags(store, &agent)?,
    ))
}
