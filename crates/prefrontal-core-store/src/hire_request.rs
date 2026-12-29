//! Durable request parameters, placement claims and checkpoints for agent.hire.

use crate::agent_configuration::{
    apply_in_transaction, AgentConfigurationError, ApplyAgentConfiguration, ConfigurationActor,
    InitialAgentConfiguration,
};
use crate::ask::hire_decision::{accept_edited_hire_ask_conn, hire_action_placement_allowed_conn};
pub use crate::ask::hire_decision::{
    validate_catalog_hire_selections, CatalogHireSelections, HireAskWords, HireDecision,
    HireDecisionAction, HIRE_DECISION_MAX_ATTEMPTS,
};
use crate::import_run::FrozenAvatar;
use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{AlfonsoCoreStore, CoreStoreError};

pub const HIRE_APPROVAL_INPUTS: &[&str] = &["hire_decisions", "ask_requests", "hire_requests"];

mod catalog;
pub(crate) use catalog::freeze_marker;
pub use catalog::{CatalogHireMarker, DeferredCatalogHire};
pub(crate) mod given_up;
mod start_status;
pub(crate) use start_status::fleet_start_statuses;
pub use start_status::{AppStartStatus, CatalogHireStartStatus};

pub(crate) const RETIRED_HIRE_REQUESTS: &str = include_str!("hire_request/retired_requests.sql");

pub(crate) fn has_retired_hire_request(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(&format!("SELECT EXISTS({RETIRED_HIRE_REQUESTS})"))?
        .query_row([agent], |row| row.get(0))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HirePlacement {
    Head(String),
    Hiree(String),
    WorkspaceHead(String),
}

impl HirePlacement {
    pub fn project_id(&self) -> Option<&str> {
        match self {
            Self::Head(id) | Self::Hiree(id) => Some(id),
            Self::WorkspaceHead(_) => None,
        }
    }

    pub fn workspace_id(&self) -> Option<&str> {
        match self {
            Self::Head(_) | Self::Hiree(_) => None,
            Self::WorkspaceHead(id) => Some(id),
        }
    }

    pub fn role(&self) -> &'static str {
        match self {
            Self::Head(_) => "head",
            Self::Hiree(_) => "hiree",
            Self::WorkspaceHead(_) => "workspace_head",
        }
    }
}

pub const ROOTLESS_WORKSPACE_UNAVAILABLE: &str = "rootless_workspace_unavailable";
pub const INVALID_START_FOLDER: &str = "invalid_start_folder";
pub const FOLDER_NOT_ON_THIS_COMPUTER: &str = "folder_not_on_this_computer";
/// The approved install review changed, so a new card has to be approved.
pub const REVIEW_CHANGED: &str = "hire_review_changed";
pub const PLACEMENT_ROOT_CHANGED: &str = "placement_root_changed";
pub(crate) const COMPUTER_REPLACED: &str = "computer_replaced";
pub const START_FOLDER_MESSAGE: &str = "The start folder must be one of the project's folders, given as an absolute path. A project with no folders takes none. Leave it out to use the default folder.";
pub const START_FOLDER_REMOVED_MESSAGE: &str = "The hire's start folder is no longer one of its project's folders, so the Fonso wasn't started. Propose the hire again.";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HireDependency {
    pub package: String,
    pub version: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HirePrivatePersona {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub package: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digests: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum HireReply {
    Started {
        agent_id: String,
    },
    Refused {
        code: String,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        detail: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        dependency: Option<HireDependency>,
        #[serde(flatten)]
        private_persona: HirePrivatePersona,
        #[serde(default, skip_serializing)]
        placement_holder: Option<PlacementHolder>,
    },
    Failed {
        step: HireStep,
        code: String,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        detail: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        agent_id: Option<String>,
    },
    Abandoned {
        code: String,
        agent_id: String,
    },
}

/// Why a hire stopped at a step: the code the apps know and, when the reason is
/// known, text a person reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HireFailure {
    pub code: String,
    pub detail: Option<String>,
}

/// A replay of a refused hire must still name the Fonso that held the project's
/// first seat when the request was refused, even if that seat later changes hands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementHolder {
    pub agent_id: Option<String>,
    pub name: String,
    pub unfinished: bool,
}

impl From<&str> for HireFailure {
    fn from(code: &str) -> Self {
        Self {
            code: code.into(),
            detail: None,
        }
    }
}

impl HireReply {
    pub fn refused(code: &str) -> Self {
        Self::Refused {
            code: code.into(),
            detail: match code {
                INVALID_START_FOLDER => Some(START_FOLDER_MESSAGE.into()),
                PLACEMENT_ROOT_CHANGED => Some(START_FOLDER_REMOVED_MESSAGE.into()),
                "project_folder_changing" => Some(
                    prefrontal_core::causes::refusals::projects::PROJECT_FOLDER_CHANGING_TEXT
                        .into(),
                ),
                crate::restored::accepted_before::CODE => {
                    Some(crate::restored::accepted_before::MESSAGE.into())
                }
                _ => None,
            },
            dependency: None,
            private_persona: Default::default(),
            placement_holder: None,
        }
    }

    fn placement_taken(holder: PlaceHolder) -> Self {
        let detail = holder.advice();
        let placement_holder = match holder {
            PlaceHolder::Unfinished(agent_id, name) => Some(PlacementHolder {
                agent_id,
                name,
                unfinished: true,
            }),
            PlaceHolder::Running(agent_id, name) => Some(PlacementHolder {
                agent_id: Some(agent_id),
                name,
                unfinished: false,
            }),
            PlaceHolder::Unnamed => None,
        };
        Self::Refused {
            code: "placement_taken".into(),
            detail,
            dependency: None,
            private_persona: Default::default(),
            placement_holder,
        }
    }

    pub fn failed(
        step: HireStep,
        failure: impl Into<HireFailure>,
        agent_id: Option<String>,
    ) -> Self {
        let HireFailure { code, detail } = failure.into();
        Self::Failed {
            step,
            code,
            detail,
            agent_id,
        }
    }

    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Failed { code, .. } => {
                matches!(
                    code.as_str(),
                    "identity_pending"
                        | "hire_catalog_identity_pending"
                        | "hire_catalog_activation_pending"
                        | "persona_failed"
                        | "start_failed"
                        | ROOTLESS_WORKSPACE_UNAVAILABLE
                        | "persona_not_ready"
                        | "runner_unavailable"
                        | "runner_busy"
                        | "note_failed"
                        | "notice_failed"
                        | "folder_missing"
                        | "folder_not_approved"
                        | "model_not_offered"
                        | "placement_root_changed"
                ) || code.starts_with("workspace_root_")
            }
            Self::Refused { code, .. } => code == "store_error",
            _ => false,
        }
    }

    fn state(&self) -> &'static str {
        match self {
            Self::Started { .. } => "started",
            Self::Refused { .. } => "refused",
            Self::Failed { .. } => "failed",
            Self::Abandoned { .. } => "abandoned",
        }
    }

    fn agent_id(&self) -> Option<&str> {
        match self {
            Self::Started { agent_id } | Self::Abandoned { agent_id, .. } => Some(agent_id),
            Self::Failed { agent_id, .. } => agent_id.as_deref(),
            Self::Refused { .. } => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HireStep {
    A,
    B,
    C,
    D,
    E,
    F,
}

impl HireStep {
    fn as_str(self) -> &'static str {
        match self {
            Self::A => "a",
            Self::B => "b",
            Self::C => "c",
            Self::D => "d",
            Self::E => "e",
            Self::F => "f",
        }
    }

    fn predecessor(self) -> Option<Self> {
        match self {
            Self::A => None,
            Self::B => Some(Self::A),
            Self::C => Some(Self::B),
            Self::D => Some(Self::C),
            Self::E => Some(Self::D),
            Self::F => Some(Self::E),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HireLaunch {
    pub runner_module: String,
    pub harness: String,
    pub model: Value,
    pub bound_folder: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HireRequest {
    pub request_key: String,
    pub params: Value,
    pub avatar: Option<FrozenAvatar>,
    pub placement: HirePlacement,
    pub supervisor_agent_id: Option<String>,
    pub supervisor_linked: bool,
    pub launch: Option<HireLaunch>,
    pub agent_id: Option<String>,
    pub last_completed_step: Option<HireStep>,
    pub reply: Option<HireReply>,
    pub deferred_start_failed: bool,
}

/// The unfinished hires that `recover_catalog_hires` goes on with. A hire can name its
/// installed persona by a string, or not at all for the default. An approval may own
/// such a hire, by its `hire-ask:` key or by the `proposal` that the person edited. The
/// approval runner then retries it on its own schedule, so it isn't one of these.
///
/// Until such a hire has created its agent, the apps show the person nothing of it. If
/// nothing happened to it for a day, the person has given it up, and its agent must not
/// appear by itself.
pub(crate) const CATALOG_HIRE_RECOVERY_PENDING: &str = "h.state IN ('pending','failed')
    AND json_extract(h.reply_json,'$.code') IS NOT 'computer_replaced'
    AND NOT EXISTS (SELECT 1 FROM catalog_hire_deferred_start s WHERE s.request_key=h.request_key AND s.state='failed')
    AND ((json_type(h.params_json,'$.persona.package')='text'
    AND json_extract(h.params_json,'$.persona.package') NOT LIKE 'local:%')
    OR (coalesce(json_type(h.params_json,'$.persona'),'null') IN ('text','null')
        AND h.request_key NOT GLOB 'hire-ask:*'
        AND json_type(h.params_json,'$.proposal') IS NOT 'text'
        AND (h.agent_id IS NOT NULL OR h.updated_at_ms>(unixepoch()-86400)*1000))
    OR EXISTS (SELECT 1 FROM catalog_cutover_pending_local_hire l WHERE l.request_key=h.request_key))";

impl HireRequest {
    pub fn terminal_reply(&self) -> Option<&HireReply> {
        self.reply.as_ref().filter(|reply| {
            self.deferred_start_failed
                || !matches!(reply, HireReply::Failed { code, .. } if code != COMPUTER_REPLACED)
        })
    }
}

#[derive(Debug)]
pub enum RegisterHireRequest {
    Present(HireRequest),
    AcceptedBefore(HireReply),
    Conflict,
    ProposalNotOpen,
    PlacementNotAllowed,
}

pub fn hire_create_relay_key(request_key: &str) -> String {
    format!("hire:{request_key}")
}

fn decode<T: serde::de::DeserializeOwned>(row: &Row<'_>, index: usize) -> rusqlite::Result<T> {
    let json: String = row.get(index)?;
    serde_json::from_str(&json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            index,
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })
}

fn checkpoint(
    conn: &Connection,
    key: &str,
    step: HireStep,
    agent_id: &str,
    now: i64,
) -> rusqlite::Result<HireRequest> {
    let changed = conn.execute(
        "UPDATE hire_requests SET agent_id = ?3, state = 'pending', last_completed_step = ?2,
           reply_json = NULL, updated_at_ms = ?4
         WHERE request_key = ?1 AND state IN ('pending', 'failed')
           AND last_completed_step = ?5 AND (agent_id IS NULL OR agent_id = ?3)",
        params![
            key,
            step.as_str(),
            agent_id,
            now,
            step.predecessor().map(HireStep::as_str)
        ],
    )?;
    if changed != 1 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    load(conn, key)?.ok_or(rusqlite::Error::QueryReturnedNoRows)
}

fn load(conn: &Connection, key: &str) -> rusqlite::Result<Option<HireRequest>> {
    conn.query_row(
        "SELECT params_json, placement, project_id, workspace_id, supervisor_agent_id,
                runner_module, harness, model_json, bound_folder, agent_id,
                last_completed_step, reply_json, supervisor_linked, frozen_avatar_json,
                EXISTS (SELECT 1 FROM catalog_hire_deferred_start WHERE request_key=?1 AND state='failed')
         FROM hire_requests WHERE request_key = ?1",
        [key],
        |row| {
            let placement = match row.get::<_, String>(1)?.as_str() {
                "head" => HirePlacement::Head(row.get(2)?),
                "hiree" => HirePlacement::Hiree(row.get(2)?),
                "workspace_head" => HirePlacement::WorkspaceHead(row.get(3)?),
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            let launch = row
                .get::<_, Option<String>>(5)?
                .map(|runner_module| {
                    Ok::<_, rusqlite::Error>(HireLaunch {
                        runner_module,
                        harness: row.get(6)?,
                        model: decode(row, 7)?,
                        bound_folder: row.get(8)?,
                    })
                })
                .transpose()?;
            let last_completed_step = match row.get::<_, Option<String>>(10)?.as_deref() {
                None => None,
                Some("a") => Some(HireStep::A),
                Some("b") => Some(HireStep::B),
                Some("c") => Some(HireStep::C),
                Some("d") => Some(HireStep::D),
                Some("e") => Some(HireStep::E),
                Some("f") => Some(HireStep::F),
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            let reply = if matches!(row.get_ref(11)?, rusqlite::types::ValueRef::Null) {
                None
            } else {
                Some(decode(row, 11)?)
            };
            Ok(HireRequest {
                request_key: key.to_owned(),
                params: decode(row, 0)?,
                avatar: if matches!(row.get_ref(13)?, rusqlite::types::ValueRef::Null) {
                    None
                } else {
                    Some(decode(row, 13)?)
                },
                placement,
                supervisor_agent_id: row.get(4)?,
                supervisor_linked: row.get(12)?,
                launch,
                agent_id: row.get(9)?,
                last_completed_step,
                reply,
                deferred_start_failed: row.get(14)?,
            })
        },
    )
    .optional()
}

impl AlfonsoCoreStore {
    pub fn hire_request(&self, key: &str) -> Result<Option<HireRequest>, CoreStoreError> {
        self.with_read(|conn| load(conn, key))
    }

    pub fn agent_hire_start_folder(&self, agent: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            // Read-only startup skips migrations, so an older store can lack this table.
            if self.is_read_only() && !conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='hire_requests' AND type='table')",
                [], |row| row.get::<_, bool>(0),
            )? {
                return Ok(None);
            }
            conn.query_row(
                "SELECT nullif(bound_folder,'') FROM hire_requests WHERE agent_id=?1 AND project_id IS NOT NULL
                 ORDER BY created_at_ms DESC, request_key DESC LIMIT 1",
                [agent], |row| row.get(0),
            ).optional().map(Option::flatten)
        })
    }

    /// Record the validation result, placement and supervisor under the same writer
    /// transaction that checks placement occupancy and pre-existing relay keys.
    pub fn register_hire_request(
        &self,
        key: &str,
        frozen_params: &Value,
        placement: &HirePlacement,
        validation: Result<&HireLaunch, &str>,
        now: i64,
    ) -> Result<RegisterHireRequest, CoreStoreError> {
        self.register_hire_request_for(
            key,
            frozen_params,
            placement,
            validation,
            now,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_hire_request_for(
        &self,
        key: &str,
        frozen_params: &Value,
        placement: &HirePlacement,
        validation: Result<&HireLaunch, &str>,
        now: i64,
        proposer: Option<&str>,
        edited_proposal: Option<(&str, &str)>,
        frozen_avatar: Option<&FrozenAvatar>,
    ) -> Result<RegisterHireRequest, CoreStoreError> {
        self.register_hire_with_configuration(
            key,
            frozen_params,
            placement,
            validation,
            now,
            proposer,
            edited_proposal,
            frozen_avatar,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_hire_with_configuration(
        &self,
        key: &str,
        frozen_params: &Value,
        placement: &HirePlacement,
        validation: Result<&HireLaunch, &str>,
        now: i64,
        proposer: Option<&str>,
        edited_proposal: Option<(&str, &str)>,
        frozen_avatar: Option<&FrozenAvatar>,
        initial: Option<&InitialAgentConfiguration>,
    ) -> Result<RegisterHireRequest, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
            if let Some(request) = load(&tx, key)? {
                return Ok(if request.params == *frozen_params {
                    RegisterHireRequest::Present(request)
                } else {
                    RegisterHireRequest::Conflict
                });
            }
            if let Some(reply) = crate::restored::accepted_before::hire_reply(&tx, key)? {
                return Ok(RegisterHireRequest::AcceptedBefore(reply));
            }
            let relay_key = hire_create_relay_key(key);
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_identity_relay WHERE request_key = ?1)",
                [&relay_key],
                |row| row.get::<_, bool>(0),
            )? {
                return Ok(RegisterHireRequest::Conflict);
            }
            if let Some(proposer) = proposer {
                if !hire_action_placement_allowed_conn(&tx, proposer, frozen_params)? {
                    return Ok(RegisterHireRequest::PlacementNotAllowed);
                }
            }
            if let Some((ask_id, operator)) = edited_proposal {
                if !accept_edited_hire_ask_conn(&tx, ask_id, now, operator, key)? {
                    return Ok(RegisterHireRequest::ProposalNotOpen);
                }
            }

            let (mut launch, mut refusal) = match validation {
                Ok(launch) => (Some(launch), None),
                Err(code) => (None, Some(HireReply::refused(code))),
            };
            if let Some(launch) = launch {
                crate::folder_change::admit_folder(&tx, placement.project_id(), &launch.bound_folder)?;
            }
            let mut supervisor = None;
            if launch.is_some() {
                supervisor = match placement {
                    HirePlacement::Hiree(project_id) => match live_project_head(&tx, project_id)? {
                        Some(id) => Some(id),
                        None => {
                            refusal = Some(HireReply::refused("project_has_no_head"));
                            None
                        }
                    },
                    HirePlacement::Head(project_id) => {
                        if let Some(holder) = project_head_holder(&tx, project_id, now)? {
                            refusal = Some(HireReply::placement_taken(holder));
                        }
                        None
                    }
                    HirePlacement::WorkspaceHead(_) => None,
                };
            }
            if refusal.is_some() {
                launch = None;
            }
            tx.execute(
                "INSERT INTO hire_requests(request_key, params_json, placement, project_id,
                    workspace_id, supervisor_agent_id, runner_module, harness, model_json,
                    bound_folder, state, last_completed_step, reply_json, created_at_ms, updated_at_ms,
                    frozen_avatar_json, initial_configuration_json)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?14, ?15, ?16)",
                params![key, frozen_params.to_string(), placement.role(), placement.project_id(),
                    placement.workspace_id(), supervisor, launch.map(|l| &l.runner_module),
                    launch.map(|l| &l.harness), launch.map(|l| l.model.to_string()),
                    launch.map(|l| &l.bound_folder), refusal.as_ref().map_or("pending", HireReply::state),
                    launch.map(|_| "a"), refusal.as_ref().map(reply_json).transpose()?, now,
                    launch.and(frozen_avatar).map(|avatar| serde_json::json!(avatar).to_string()),
                    initial.map(catalog::encode).transpose()?],
            )?;
            let request = load(&tx, key)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            tx.commit_input()?;
            Ok(RegisterHireRequest::Present(request))
        })
    }

    pub fn checkpoint_hire_step(
        &self,
        key: &str,
        step: HireStep,
        agent_id: &str,
        now: i64,
    ) -> Result<HireRequest, CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            let request = checkpoint(&tx, key, step, agent_id, now)?;
            tx.commit()?;
            Ok(request)
        })
    }

    pub fn checkpoint_hire_supervisor(
        &self,
        key: &str,
        now: i64,
    ) -> Result<HireRequest, CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            let changed = tx.execute(
                "UPDATE hire_requests SET supervisor_linked=1, state='pending',
                   reply_json=NULL, updated_at_ms=?2
                 WHERE request_key=?1 AND placement='workspace_head' AND last_completed_step='b'
                   AND state IN ('pending', 'failed') AND supervisor_linked=0",
                params![key, now],
            )?;
            if changed != 1 {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            }
            let request = load(&tx, key)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            tx.commit()?;
            Ok(request)
        })
    }

    pub fn checkpoint_hire_configuration(
        &self,
        key: &str,
        agent_id: &str,
        now: i64,
        initial: &InitialAgentConfiguration,
    ) -> Result<HireRequest, AgentConfigurationError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let selection = self
                .catalog_selection
                .lock()
                .expect("catalog selection lock");
            // A plain workspace create doesn't bind an install. Make sure the
            // same persona version and incarnation are still eligible.
            if let Some(version) = &initial.persona_version {
                let id = &initial.persona_id;
                let Some(pins) = selection.as_ref() else {
                    return Ok(Err(AgentConfigurationError::Refused(
                        "catalog_read_pending",
                    )));
                };
                if pins.persona_versions.get(id) != Some(version)
                    || pins.locked.get(id) != initial.persona_incarnation.as_ref()
                    || pins.detach_personas.contains(id)
                    || pins.dependency_personas.contains(id)
                {
                    return Ok(Err(AgentConfigurationError::Refused(
                        "hire_persona_changed",
                    )));
                }
            }
            let request = checkpoint(&tx, key, HireStep::C, agent_id, now)?;
            let outcome = apply_in_transaction(
                &tx,
                ApplyAgentConfiguration {
                    agent_id,
                    persona_id: &initial.persona_id,
                    persona_incarnation: initial.persona_incarnation.as_deref(),
                    expected_revision: 0,
                    updated_at_ms: now,
                    updated_by: ConfigurationActor::Person,
                    request_key: &format!("hire:{key}"),
                    changes: &initial.changes,
                },
            )?;
            match outcome {
                Ok(_) => {
                    if let Some(selection) = selection.as_ref() {
                        crate::catalog_reconcile::reconcile(&tx, selection, agent_id, now)?;
                    }
                    tx.commit()?;
                    Ok(Ok(request))
                }
                Err(error) => Ok(Err(error)),
            }
        })
        .map_err(AgentConfigurationError::Store)?
    }

    pub fn record_hire_reply(
        &self,
        key: &str,
        reply: &HireReply,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            update_reply(&tx, key, reply, now)?;
            if matches!(
                reply,
                HireReply::Refused { .. } | HireReply::Abandoned { .. }
            ) {
                catalog::cancel(&tx, key)?;
            }
            if matches!(reply, HireReply::Refused { code, .. } if code == REVIEW_CHANGED) {
                if let Some(ask) = key.strip_prefix("hire-ask:") {
                    tx.execute("INSERT OR IGNORE INTO catalog_hire_replacement (original_ask_id) VALUES (?1)", [ask])?;
                }
            }
            tx.commit()
        })
    }

    /// End pending work without removing the Fonso or changing a receipt
    /// that has already been published.
    pub fn fail_hire_on_replaced_computer(
        &self,
        key: &str,
        now: i64,
    ) -> Result<&'static str, CoreStoreError> {
        use crate::replaced_computer::CODE;
        self.with_conn_mut(|c| {
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let Some(request) = load(&tx, key)? else { return Ok("not_found"); };
            let deferred = tx.execute(
                "UPDATE catalog_hire_deferred_start SET state='failed',last_error=?2,last_error_detail=NULL
                 WHERE request_key=?1 AND state IN ('waiting','notifying')",
                params![key, CODE],
            )? != 0;
            if request.terminal_reply().is_some() {
                tx.commit()?;
                return Ok(if deferred || matches!(request.terminal_reply(), Some(HireReply::Failed { code, .. }) if code == CODE) {
                    "cancelled"
                } else { "ended" });
            }
            let step = match request.last_completed_step {
                None => HireStep::A,
                Some(HireStep::A) => HireStep::B,
                Some(HireStep::B) => HireStep::C,
                Some(HireStep::C) => HireStep::D,
                Some(HireStep::D) => HireStep::E,
                Some(HireStep::E) => HireStep::F,
                Some(HireStep::F) => {
                    tx.commit()?;
                    return Ok(if deferred { "cancelled" } else { "ready to finish" });
                }
            };
            let reply = HireReply::failed(step, CODE, request.agent_id);
            update_reply(&tx, key, &reply, now)?;
            tx.commit()?;
            Ok("cancelled")
        })
    }

    pub fn record_hire_post_create_refusal(
        &self,
        key: &str,
        code: String,
        detail: String,
        now: i64,
    ) -> Result<HireReply, CoreStoreError> {
        let reply = HireReply::Refused {
            code,
            detail: Some(detail),
            dependency: None,
            private_persona: Default::default(),
            placement_holder: None,
        };
        self.with_conn(|conn| update_reply_at(conn, key, &reply, now, Some(HireStep::B)))?;
        Ok(reply)
    }

    /// An identity may retire after the relay commits but before the request records its id.
    /// Check the relay receipt as well as the request's checkpoint on resume.
    pub fn abandon_retired_hire_request(
        &self,
        key: &str,
        now: i64,
    ) -> Result<Option<HireReply>, CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let retired = tx
                .query_row(
                    "SELECT a.agent_id FROM hire_requests h
                 LEFT JOIN agent_identity_relay r ON r.request_key = ?2 AND r.op = 'agent.create'
                 JOIN agent a ON a.agent_id = coalesce(h.agent_id, r.agent_id)
                 WHERE h.request_key = ?1 AND h.state IN ('pending', 'failed')
                   AND a.terminal_reason IN ('retired', 'deleted')",
                    params![key, hire_create_relay_key(key)],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            let Some(agent_id) = retired else {
                return Ok(None);
            };
            let reply = HireReply::Abandoned {
                code: "hire_abandoned".into(),
                agent_id,
            };
            update_reply(&tx, key, &reply, now)?;
            catalog::cancel(&tx, key)?;
            tx.commit()?;
            Ok(Some(reply))
        })
    }

    pub fn settle_retired_hire_requests(
        &self,
        agent: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        if !self.with_read(|conn| has_retired_hire_request(conn, agent))? {
            return Ok(());
        }
        self.with_conn(|conn| {
            let reply = HireReply::Abandoned { code: "hire_abandoned".into(), agent_id: agent.into() };
            conn.execute(
                &format!("UPDATE hire_requests SET
                    state=CASE WHEN state IN ('pending','failed') THEN 'abandoned' ELSE state END,
                    reply_json=CASE WHEN state IN ('pending','failed') THEN ?3 ELSE reply_json END,
                    claim_released_at_ms=CASE WHEN claim_key IS NOT NULL THEN coalesce(claim_released_at_ms,?2) END,
                    updated_at_ms=?2
                 WHERE request_key IN ({RETIRED_HIRE_REQUESTS})"),
                params![agent, now, reply_json(&reply)?],
            )?;
            Ok(())
        })
    }
}

fn reply_json(reply: &HireReply) -> rusqlite::Result<String> {
    let encoded = if let HireReply::Refused {
        placement_holder: Some(holder),
        ..
    } = reply
    {
        serde_json::to_value(reply).and_then(|mut value| {
            value["placement_holder"] = serde_json::to_value(holder)?;
            serde_json::to_string(&value)
        })
    } else {
        serde_json::to_string(reply)
    };
    encoded.map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn update_reply(conn: &Connection, key: &str, reply: &HireReply, now: i64) -> rusqlite::Result<()> {
    let expected_step = match reply {
        HireReply::Started { .. } => Some(HireStep::F),
        HireReply::Failed { step, .. } => step.predecessor(),
        HireReply::Refused { .. } => Some(HireStep::A),
        HireReply::Abandoned { .. } => None,
    };
    update_reply_at(conn, key, reply, now, expected_step)
}

fn update_reply_at(
    conn: &Connection,
    key: &str,
    reply: &HireReply,
    now: i64,
    expected_step: Option<HireStep>,
) -> rusqlite::Result<()> {
    let changed = conn.execute(
        "UPDATE hire_requests SET state = ?2, reply_json = ?3, updated_at_ms = ?4,
             agent_id = coalesce(agent_id, ?5),
             claim_released_at_ms = CASE WHEN ?2 IN ('refused', 'abandoned')
                   THEN coalesce(claim_released_at_ms, ?4) ELSE claim_released_at_ms END
         WHERE request_key = ?1 AND state IN ('pending', 'failed')
           AND (?2 = 'abandoned' OR last_completed_step IS ?6)",
        params![
            key,
            reply.state(),
            reply_json(reply)?,
            now,
            reply.agent_id(),
            expected_step.map(HireStep::as_str)
        ],
    )?;
    if changed != 1 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    Ok(())
}

fn live_project_head(conn: &Connection, project: &str) -> rusqlite::Result<Option<String>> {
    live_project_head_named(conn, project).map(|head| head.map(|(id, _)| id))
}

fn live_project_head_named(
    conn: &Connection,
    project: &str,
) -> rusqlite::Result<Option<(String, String)>> {
    conn.query_row(
        "SELECT agent_id, name FROM agent WHERE project_id = ?1 AND role = 'head' AND terminal_reason IS NULL LIMIT 1",
        [project],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()
}

/// Who holds a project's place for a head. A hire that is refused because of it
/// names that agent and says what the person can do instead.
enum PlaceHolder {
    /// Its own hire failed, or still waits for its start.
    Unfinished(Option<String>, String),
    Running(String, String),
    /// The place is claimed, but no live agent holds it.
    Unnamed,
}

impl PlaceHolder {
    fn advice(&self) -> Option<String> {
        match self {
            Self::Unfinished(_, name) => Some(format!("The project already has a Fonso, {name}, whose hire didn't finish. Try that hire again, or retire {name} first.")),
            Self::Running(_, name) => Some(format!("The project already has its first Fonso, {name}. Hire this one as a Fonso that reports to {name}.")),
            Self::Unnamed => None,
        }
    }
}

fn project_head_holder(
    conn: &Connection,
    project: &str,
    now: i64,
) -> rusqlite::Result<Option<PlaceHolder>> {
    let claim_key = format!("head:{project}");
    given_up::end_unsent(conn, &claim_key, now)?;
    // Retired agents no longer occupy the seat, including when a committed create
    // was retired before the hire had a chance to record the relay's agent id.
    conn.execute(
        "UPDATE hire_requests AS h SET claim_released_at_ms = ?2
         WHERE h.claim_key = ?1 AND h.claim_released_at_ms IS NULL AND EXISTS (
           SELECT 1 FROM agent a WHERE a.terminal_reason IN ('retired', 'deleted')
             AND a.agent_id = coalesce(h.agent_id, (
                  SELECT r.agent_id FROM agent_identity_relay r
                  WHERE r.request_key = 'hire:' || h.request_key AND r.op = 'agent.create')))",
        params![claim_key, now],
    )?;
    // A deferred start answers `started` before the chat runs. Until then its
    // hire isn't finished.
    let claim = conn
        .query_row(
            "SELECT a.agent_id, coalesce(a.name, json_extract(h.params_json, '$.name')),
                h.state IN ('pending', 'failed') OR EXISTS (
                    SELECT 1 FROM catalog_hire_deferred_start d
                    WHERE d.request_key = h.request_key AND d.state = 'waiting')
             FROM hire_requests h LEFT JOIN agent a ON a.agent_id = coalesce(h.agent_id, (
                  SELECT r.agent_id FROM agent_identity_relay r
                  WHERE r.request_key = 'hire:' || h.request_key AND r.op = 'agent.create'))
             WHERE h.claim_key = ?1 AND h.claim_released_at_ms IS NULL
               AND h.state NOT IN ('refused', 'abandoned') LIMIT 1",
            [&claim_key],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, bool>(2)?,
                ))
            },
        )
        .optional()?;
    let live = live_project_head_named(conn, project)?;
    Ok(match (claim, live) {
        (Some((agent, Some(name), true)), live)
            // The hire doesn't know its agent while the reply that names it is
            // lost. A live head is then the one it created.
            if agent.is_none()
                || live.as_ref().is_none_or(|(id, _)| agent.as_ref() == Some(id)) =>
        {
            Some(PlaceHolder::Unfinished(agent.or_else(|| live.map(|(id, _)| id)), name))
        }
        (_, Some((id, name))) => Some(PlaceHolder::Running(id, name)),
        (Some(_), None) => Some(PlaceHolder::Unnamed),
        (None, None) => None,
    })
}
