//! What a live session is and what its plan says about it, for a module that
//! serves the session and has to choose a rule for it.
//!
//! The plan's part is written down before the plan is sent, because the plan's
//! body is replaced while a run or a program still goes by it.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use cortexkit_session_description::{self as shared, role_kind};
use prefrontal_core_store::session_description::{
    package_of, DescribedSession, DescribedSubject, PlanDescription, StoredPlan,
};
use prefrontal_core_store::session_scope::SessionScopeKind;
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde_json::{json, Value};

use crate::fetch_plan::plan::plan_identity;
use crate::persona::role::contract::workers::WORKER_CONTRACTS;

pub mod contract;
#[cfg(test)]
mod tests;

pub use contract::{
    error_body, read_request, DescribeRequest, Refusal, SessionDescription, OP, PROVIDES,
};

/// The kind of work of every Fonso and quick session.
pub const PERSONA_CONTRACT: &str = "prefrontal/persona@1";
const PANELIST_CONTRACT: &str = "prefrontal/panelist@1";
/// The phase in which a consult's seats answer as panelists. The seats of the
/// other phases gather files or merge answers.
const PANEL_PHASE: &str = "fanout";
/// The installed packages are read within moments of the start.
const RETRY_AFTER_MS: u64 = 1_000;

/// The package that serves a role, and its version.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RolePackage {
    pub name: Option<String>,
    pub version: Option<String>,
}

impl From<Option<(String, Option<String>)>> for RolePackage {
    fn from(package: Option<(String, Option<String>)>) -> Self {
        package.map_or_else(Self::default, |(name, version)| Self {
            name: Some(name),
            version,
        })
    }
}

/// The persona package of a Fonso, as far as it is known now.
pub enum HeadPackage {
    Known(RolePackage),
    /// Prefrontal hasn't read the installed packages yet, but will soon. The
    /// package's version may be missing.
    NotReady(RolePackage),
}

impl HeadPackage {
    /// What is known now, for a record that can't wait.
    pub fn known_now(self) -> RolePackage {
        match self {
            Self::Known(package) | Self::NotReady(package) => package,
        }
    }
}

#[derive(Debug)]
pub enum DescribeError {
    Refused(Refusal),
    Store(CoreStoreError),
}

impl From<Refusal> for DescribeError {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

impl From<CoreStoreError> for DescribeError {
    fn from(error: CoreStoreError) -> Self {
        Self::Store(error)
    }
}

/// An answer, and the record to write when the plan was sent before
/// descriptions were kept.
#[derive(Debug)]
pub struct Described {
    pub answer: SessionDescription,
    pub keep: Option<Keep>,
}

#[derive(Debug)]
pub struct Keep {
    scope_ref: String,
    scope_epoch: u64,
    description: PlanDescription,
    applied: bool,
}

impl Keep {
    pub fn write(&self, store: &AlfonsoCoreStore, now: i64) -> Result<(), CoreStoreError> {
        store.keep_session_description(
            &self.scope_ref,
            self.scope_epoch,
            &self.description,
            self.applied,
            now,
        )
    }
}

/// The step-transform providers of a plan and their subscriptions, in plan
/// order. Presets and params stay between the plan and the provider.
fn step_transforms(plan: &Value) -> Vec<shared::StepTransform> {
    let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
    let list = |value: &Value| value.as_array().cloned().unwrap_or_default();
    let subscription = |item: &Value| {
        let mut read =
            shared::Subscription::new(text(&item["hook"]), text(&item["on_unavailable"]));
        read.phase = item["phase"].as_str().map(str::to_owned);
        read.tools = item["tools"].as_array().map(|tools| {
            tools
                .iter()
                .filter_map(|tool| tool.as_str().map(str::to_owned))
                .collect()
        });
        read
    };
    list(&plan["step_transform_items"])
        .iter()
        .map(|item| {
            let subscriptions = list(&item["subscriptions"]);
            shared::StepTransform::new(
                text(&item["provider"]),
                subscriptions.iter().map(subscription).collect(),
            )
        })
        .collect()
}

/// The contract of the worker role that the plan's own text item names. A
/// package that replaces a built-in role keeps that role's name here.
fn role_contract(plan: &Value) -> Option<&'static str> {
    let role = plan["system_text_items"].as_array()?.iter().find(|item| {
        item["provider"]
            .as_str()
            .is_some_and(prefrontal_core::is_self)
    })?["params"]["role"]
        .as_str()?;
    WORKER_CONTRACTS
        .iter()
        .find(|contract| {
            contract
                .builtin_roles
                .iter()
                .any(|builtin| builtin.id == role)
        })
        .map(|contract| contract.id)
}

/// The packages of sidekick roles, by the ref of the session's scope. A
/// sidekick call keeps its role choice only in memory, so it is noted here
/// until the session's first plan is recorded.
static SIDEKICK_PACKAGES: LazyLock<Mutex<HashMap<String, RolePackage>>> =
    LazyLock::new(Mutex::default);

fn sidekick_packages() -> std::sync::MutexGuard<'static, HashMap<String, RolePackage>> {
    SIDEKICK_PACKAGES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Note which package serves a sidekick session, before its plan is sent.
pub fn note_sidekick_role(scope_ref: &str, name: &str, version: &str) {
    let package = RolePackage {
        name: Some(name.to_owned()),
        version: Some(version.to_owned()),
    };
    sidekick_packages().insert(scope_ref.to_owned(), package);
}

/// Forget a sidekick session that ended, whether or not it sent a plan.
pub fn forget_sidekick_role(scope_ref: &str) {
    sidekick_packages().remove(scope_ref);
}

/// The contract and package of a worker session under `plan`.
fn worker_role(
    store: &AlfonsoCoreStore,
    session: &DescribedSession,
    plan: Option<&Value>,
) -> Result<(Option<String>, RolePackage), CoreStoreError> {
    let named = plan.and_then(role_contract);
    let (contract, package) = match &session.subject {
        DescribedSubject::Task { task_id } => (
            named,
            store
                .task_role_choice(task_id)?
                .as_ref()
                .and_then(package_of)
                .into(),
        ),
        DescribedSubject::Seat { session } => {
            let panelist = store
                .seat_plan(session)?
                .is_some_and(|(phase, _)| phase == PANEL_PHASE);
            if panelist {
                let choice = store.seat_role_choice(session)?;
                (
                    Some(PANELIST_CONTRACT),
                    choice.as_ref().and_then(package_of).into(),
                )
            } else {
                (None, RolePackage::default())
            }
        }
        DescribedSubject::Sidekick => {
            let noted = sidekick_packages().get(&session.scope_ref).cloned();
            let package = match noted {
                Some(package) => package,
                // A later plan of the same session keeps the first one's role.
                None => store
                    .applied_session_description(&session.scope_ref)?
                    .map_or_else(RolePackage::default, |first| RolePackage {
                        name: first.role_package,
                        version: first.role_package_version,
                    }),
            };
            (named, package)
        }
        _ => (named, RolePackage::default()),
    };
    Ok(match contract {
        Some(contract) => (Some(contract.to_owned()), package),
        // Work without a role contract has no package that could serve it.
        None => (None, RolePackage::default()),
    })
}

fn quick_package(persona: &str, version: &str) -> RolePackage {
    let name = prefrontal_core_store::quick_sessions::private_slot(persona)
        .map_or(persona, |(name, _)| name);
    RolePackage {
        name: Some(name.to_owned()),
        version: (!version.is_empty()).then(|| version.to_owned()),
    }
}

fn describe_plan(
    store: &AlfonsoCoreStore,
    session: &DescribedSession,
    plan_id: String,
    plan: &Value,
    role_contract: Option<String>,
    package: RolePackage,
) -> Result<PlanDescription, CoreStoreError> {
    let (agent_id, project_id) = store.described_ownership(session)?;
    Ok(PlanDescription {
        plan_id,
        agent_id,
        project_id,
        role_contract,
        role_package: package.name,
        role_package_version: package.version,
        read_only: !crate::fetch_plan::required::plan_acts_on_files(plan),
        step_transforms: json!(step_transforms(plan)),
    })
}

/// Write down what `plan` says about the session of `scope_ref`, before the
/// plan is sent. `plan` is the one in the request as it goes out, so its
/// identity is the one the runner computes. Answers that identity, or `None`
/// for a scope that is no session of ours. `head_package` is asked only when
/// the plan is new.
pub fn record_plan(
    store: &AlfonsoCoreStore,
    scope_ref: &str,
    scope_epoch: Option<u64>,
    plan: &Value,
    now: i64,
    head_package: impl FnOnce(&str) -> Result<RolePackage, CoreStoreError>,
) -> Result<Option<String>, CoreStoreError> {
    let Some(scope) = store.described_scope(scope_ref, now)? else {
        return Ok(None);
    };
    let session = scope.session;
    let epoch = scope_epoch.unwrap_or(session.epoch);
    let plan_id = plan_identity(plan).map_err(|error| CoreStoreError::new(error.to_string()))?;
    if !store.session_description_is_newest(scope_ref, epoch, &plan_id)? {
        let (contract, package) = match &session.subject {
            DescribedSubject::Head { agent_id } => {
                (Some(PERSONA_CONTRACT.into()), head_package(agent_id)?)
            }
            DescribedSubject::Quick { persona, version } => (
                Some(PERSONA_CONTRACT.into()),
                quick_package(persona, version),
            ),
            _ => worker_role(store, &session, Some(plan))?,
        };
        let description = describe_plan(store, &session, plan_id.clone(), plan, contract, package)?;
        store.record_session_description(scope_ref, epoch, &description, now)?;
        forget_sidekick_role(scope_ref);
    }
    Ok(Some(plan_id))
}

/// The plan a session runs under that Prefrontal still stores, or the one with
/// the identity `wanted`.
fn stored_plan(
    store: &AlfonsoCoreStore,
    session: &DescribedSession,
    wanted: Option<&str>,
) -> Result<Option<StoredPlan>, CoreStoreError> {
    let identified = |plan: &Value| {
        let identity = plan_identity(plan).ok()?;
        wanted
            .is_none_or(|wanted| wanted == identity)
            .then(|| StoredPlan {
                identity,
                plan: plan.clone(),
            })
    };
    match &session.subject {
        DescribedSubject::Head { agent_id } => {
            let identity = match wanted {
                Some(wanted) => Some(wanted.to_owned()),
                None => store.head_applied_plan_identity(
                    agent_id,
                    &session.harness,
                    session.session.as_deref(),
                )?,
            };
            identity
                .map(|identity| store.stored_head_plan(agent_id, &identity))
                .transpose()
                .map(Option::flatten)
        }
        DescribedSubject::Task { task_id } => {
            use prefrontal_core::manager::store::ManagerTaskStore;
            let task = store
                .get_task(task_id)
                .map_err(|error| CoreStoreError::new(error.to_string()))?;
            let Some(task) = task else { return Ok(None) };
            let state = crate::work_run_state::parse_llm_runner_run_state(&task);
            let sent = state
                .plan
                .as_ref()
                .and_then(|record| crate::fetch_plan::admission::recorded_plan(&state, record));
            Ok(sent.and_then(identified).or_else(|| {
                // The plan a refresh replaced is still in the session's first send.
                wanted?;
                state
                    .send_requests
                    .values()
                    .filter_map(|send| send.request.get("plan"))
                    .find_map(identified)
            }))
        }
        DescribedSubject::Seat { session } => Ok(store
            .seat_plan(session)?
            .and_then(|(_, plan)| plan)
            .and_then(|plan| identified(&plan))),
        DescribedSubject::Quick { .. } | DescribedSubject::Sidekick | DescribedSubject::Other => {
            Ok(None)
        }
    }
}

/// Answer one request. Reads only: the caller writes [`Described::keep`].
pub fn describe(
    store: &AlfonsoCoreStore,
    request: &DescribeRequest,
    now: i64,
    head_package: impl Fn(&str) -> Result<HeadPackage, CoreStoreError>,
) -> Result<Described, DescribeError> {
    let scope = store
        .described_scope(&request.scope.scope_ref, now)?
        .ok_or_else(Refusal::scope_unknown)?;
    if scope.epoch != request.scope.epoch {
        return Err(Refusal::scope_epoch_stale().into());
    }
    let session = scope.session;
    let wanted = request.plan_id.as_deref();
    let recorded = match (wanted, &session.subject) {
        (Some(plan_id), _) => store.session_description(&session.scope_ref, plan_id)?,
        (None, DescribedSubject::Head { agent_id }) => store
            .head_applied_plan_identity(agent_id, &session.harness, session.session.as_deref())?
            .map(|plan_id| store.session_description(&session.scope_ref, &plan_id))
            .transpose()?
            .flatten(),
        (None, _) => store.applied_session_description(&session.scope_ref)?,
    };
    if let Some(description) = recorded {
        return Ok(Described {
            answer: answer(store, &session, scope.run_id, Some(description), None)?,
            keep: None,
        });
    }
    let stored = stored_plan(store, &session, wanted)?;
    if stored.is_none() && wanted.is_some() {
        return Err(Refusal::plan_unknown().into());
    }
    let (contract, package) = match &session.subject {
        DescribedSubject::Head { agent_id } => match head_package(agent_id)? {
            HeadPackage::Known(package) => (Some(PERSONA_CONTRACT.into()), package),
            // A reader keeps the answer, so it must not get a null now that
            // becomes a value in a moment.
            HeadPackage::NotReady(_) => return Err(Refusal::not_ready(RETRY_AFTER_MS).into()),
        },
        DescribedSubject::Quick { persona, version } => (
            Some(PERSONA_CONTRACT.into()),
            quick_package(persona, version),
        ),
        _ => worker_role(store, &session, stored.as_ref().map(|stored| &stored.plan))?,
    };
    let Some(stored) = stored else {
        return Ok(Described {
            answer: answer(
                store,
                &session,
                scope.run_id,
                None,
                Some((contract, package)),
            )?,
            keep: None,
        });
    };
    let description = describe_plan(
        store,
        &session,
        stored.identity,
        &stored.plan,
        contract,
        package,
    )?;
    Ok(Described {
        answer: answer(
            store,
            &session,
            scope.run_id,
            Some(description.clone()),
            None,
        )?,
        keep: Some(Keep {
            scope_ref: session.scope_ref.clone(),
            scope_epoch: session.epoch,
            applied: !matches!(session.subject, DescribedSubject::Head { .. }),
            description,
        }),
    })
}

/// Put an answer together. Without a description of its plan, the session is
/// described by `role` and by what its scope says.
fn answer(
    store: &AlfonsoCoreStore,
    session: &DescribedSession,
    run_id: Option<String>,
    description: Option<PlanDescription>,
    role: Option<(Option<String>, RolePackage)>,
) -> Result<SessionDescription, CoreStoreError> {
    let (agent_id, project_id) = match &description {
        Some(description) => (description.agent_id.clone(), description.project_id.clone()),
        None => store.described_ownership(session)?,
    };
    let (agent_name, project_name) =
        store.described_names(agent_id.as_deref(), project_id.as_deref())?;
    let mut answer = SessionDescription::new();
    let mut shown = shared::Role::new().with_kind(match session.kind {
        SessionScopeKind::Head => role_kind::HEAD,
        SessionScopeKind::Worker => role_kind::WORKER,
    });
    if let Some(description) = description {
        answer.plan_id = Some(description.plan_id);
        answer.step_transforms = serde_json::from_value(description.step_transforms).ok();
        shown.contract = description.role_contract;
        shown.package = description.role_package;
        shown.package_version = description.role_package_version;
        shown.read_only = Some(description.read_only);
    } else if let Some((contract, package)) = role {
        shown.contract = contract;
        shown.package = package.name;
        shown.package_version = package.version;
    }
    answer.role = Some(shown);
    answer.agent = agent_id.map(|agent_id| {
        let mut agent = shared::Agent::new().with_agent_id(agent_id);
        agent.name = agent_name;
        agent
    });
    answer.project = project_id.map(|project_id| {
        let mut project = shared::Project::new().with_project_id(project_id);
        project.name = project_name;
        project
    });
    let mut place = shared::Session::new().with_harness(session.harness.clone());
    place.runner = session.runner.clone();
    place.session = session.session.clone();
    answer.session = Some(place);
    answer.program = run_id.map(shared::Program::new);
    Ok(answer)
}
