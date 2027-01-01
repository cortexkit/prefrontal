//! Revisioned configuration keyed by the stable agent identity.

use std::collections::BTreeMap;

use rusqlite::{params, types::Type, Connection, OptionalExtension, Row, TransactionBehavior};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub(crate) mod replay;
use replay::ReplayWrite;
mod tool_choice;
pub use replay::{ConfigurationFingerprint, ConfigurationReplayOutcome, ConfigurationSkillReplay};
pub use tool_choice::{head_persona_package, BASE_HEAD_PERSONA, SKILL_ROW_ID_PREFIX};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigurationActor {
    Person,
    System,
}

impl ConfigurationActor {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Person => "person",
            Self::System => "system",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigurationItemKind {
    Capability,
    Flow,
    Skill,
    Plugin,
}

impl ConfigurationItemKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Capability => "capability",
            Self::Flow => "flow",
            Self::Skill => "skill",
            Self::Plugin => "plugin",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigurationDelivery {
    Direct,
    Pinned,
    Search,
}

impl ConfigurationDelivery {
    fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Pinned => "pinned",
            Self::Search => "search",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentConfigurationItem {
    pub kind: ConfigurationItemKind,
    pub item_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<String>,
    pub checked: bool,
    pub delivery: Option<ConfigurationDelivery>,
    pub served_by: Option<String>,
    pub unticked_tools: Option<Vec<String>>,
    pub settings: Option<Map<String, Value>>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigurationChange {
    pub kind: ConfigurationItemKind,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checked: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery: Option<ConfigurationDelivery>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub served_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unticked_tools: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub settings: Option<Map<String, Value>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AgentConfiguration {
    pub persona_id: String,
    pub persona_incarnation: Option<String>,
    pub autonomy_level: Option<f64>,
    pub autonomy_only: bool,
    pub revision: i64,
    pub updated_at_ms: i64,
    pub updated_by: ConfigurationActor,
    /// NULL on older rows, where the choice is inferred from the configuration.
    pub tools_chosen: Option<bool>,
    pub items: Vec<AgentConfigurationItem>,
}

pub type PersonaOptionValues = BTreeMap<String, String>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfigurationItemChange {
    Set(AgentConfigurationItem),
    Remove {
        kind: ConfigurationItemKind,
        item_id: String,
    },
}

impl ConfigurationItemChange {
    pub fn kind(&self) -> ConfigurationItemKind {
        match self {
            Self::Set(item) => item.kind,
            Self::Remove { kind, .. } => *kind,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ApplyAgentConfiguration<'a> {
    pub agent_id: &'a str,
    pub persona_id: &'a str,
    pub persona_incarnation: Option<&'a str>,
    /// Zero means no configuration has been saved yet.
    pub expected_revision: i64,
    pub updated_at_ms: i64,
    pub updated_by: ConfigurationActor,
    pub request_key: &'a str,
    pub changes: &'a [ConfigurationItemChange],
}

// Old test-only rows may carry an `applies` member in `outcome_json`; serde
// ignores unknown fields, so removing the field stays able to decode them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigurationOutcome {
    pub revision: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InitialAgentConfiguration {
    pub persona_id: String,
    pub persona_incarnation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persona_version: Option<String>,
    pub changes: Vec<ConfigurationItemChange>,
}

#[derive(Debug)]
pub enum AgentConfigurationError {
    StaleRevision {
        current_revision: i64,
    },
    BlankToolName,
    /// The caller's recheck refused the write with this refusal code.
    Refused(&'static str),
    Store(CoreStoreError),
}

impl std::fmt::Display for AgentConfigurationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StaleRevision { current_revision } => write!(
                f,
                "The configuration changed since it was read (now revision {current_revision}). Read it again and resend the changes."
            ),
            Self::BlankToolName => f.write_str("An unticked tool name is empty."),
            Self::Refused(code) => write!(f, "The configuration write was refused ({code})."),
            Self::Store(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for AgentConfigurationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Store(error) => Some(error),
            _ => None,
        }
    }
}

impl AgentConfigurationError {
    pub fn configuration_code(&self) -> &'static str {
        match self {
            Self::StaleRevision { .. } => "configuration_changed",
            Self::BlankToolName => "invalid_params",
            Self::Refused(code) => code,
            Self::Store(error) => match error.refusal() {
                Some(
                    crate::StoreRefusal::AgentMoveFrozen | crate::StoreRefusal::AgentMoveReleased,
                ) => "agent_moving",
                _ => "store_error",
            },
        }
    }
}

impl AlfonsoCoreStore {
    pub fn agent_configuration(
        &self,
        agent_id: &str,
    ) -> Result<Option<AgentConfiguration>, CoreStoreError> {
        self.agent_configuration_with_options(agent_id)
            .map(|(configuration, _)| configuration)
    }

    fn tracks_persona_options(&self, conn: &Connection) -> rusqlite::Result<bool> {
        Ok(!self.is_read_only()
            || conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('agent_configuration') WHERE name = 'options_json')",
                [],
                |row| row.get::<_, bool>(0),
            )?)
    }

    fn tracks_autonomy(&self, conn: &Connection) -> rusqlite::Result<bool> {
        Ok(!self.is_read_only()
            || conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('agent_configuration') WHERE name = 'autonomy_level')",
                [],
                |row| row.get::<_, bool>(0),
            )?)
    }

    pub fn agent_autonomy_level(&self, agent_id: &str) -> Result<Option<f64>, CoreStoreError> {
        self.with_read(|conn| autonomy_level_in(conn, agent_id))
    }

    pub fn agent_has_catalog_configuration(&self, agent_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            if !self.has_agent_configuration_table(conn)? {
                return Ok(false);
            }
            conn.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM agent_configuration WHERE agent_id = ?1 AND persona_id LIKE '@%' {})",
                    if self.tracks_autonomy(conn)? { "AND autonomy_only = 0" } else { "" }),
                [agent_id],
                |row| row.get(0),
            )
        })
    }

    fn has_agent_configuration_table(&self, conn: &Connection) -> rusqlite::Result<bool> {
        Ok(!self.is_read_only()
            || conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'agent_configuration' AND type = 'table')",
                [],
                |row| row.get::<_, bool>(0),
            )?)
    }

    /// Reads only the saved options, without loading the configuration or its items.
    pub fn agent_persona_options(
        &self,
        agent_id: &str,
    ) -> Result<PersonaOptionValues, CoreStoreError> {
        self.with_read(|conn| {
            if !self.tracks_persona_options(conn)? {
                return Ok(PersonaOptionValues::new());
            }
            Ok(conn
                .prepare_cached("SELECT options_json FROM agent_configuration WHERE agent_id = ?1")?
                .query_row([agent_id], |row| {
                    json_column::<Option<PersonaOptionValues>>(row, 0)
                })
                .optional()?
                .flatten()
                .unwrap_or_default())
        })
    }

    /// Reads the configuration revision, items and saved options from one committed
    /// snapshot. No row, a NULL column, or a read-only predecessor without the column
    /// all mean no saved options. Callers resolve defaults against the persona.
    pub fn agent_configuration_with_options(
        &self,
        agent_id: &str,
    ) -> Result<(Option<AgentConfiguration>, PersonaOptionValues), CoreStoreError> {
        self.with_read(|conn| {
            // Read-only opens do not run migrations.
            if !self.has_agent_configuration_table(conn)? {
                return Ok((None, PersonaOptionValues::new()));
            }
            let tracks_incarnations = !self.is_read_only()
                || conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('agent_configuration') WHERE name = 'persona_incarnation')",
                    [],
                    |row| row.get::<_, bool>(0),
                )?;
            let (persona_incarnation, item_incarnation) = if tracks_incarnations {
                ("persona_incarnation", "incarnation")
            } else {
                ("NULL", "NULL")
            };
            let tracks_options = self.tracks_persona_options(conn)?;
            let options_column = if tracks_options { "options_json" } else { "NULL" };
            let autonomy_column = if self.tracks_autonomy(conn)? { "autonomy_level" } else { "NULL" };
            let autonomy_only_column = if autonomy_column == "NULL" { "0" } else { "autonomy_only" };
            let tracks_tool_choice = !self.is_read_only()
                || conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('agent_configuration') WHERE name = 'tools_chosen')",
                    [],
                    |row| row.get::<_, bool>(0),
                )?;
            let tool_choice_column = if tracks_tool_choice { "tools_chosen" } else { "NULL" };
            let Some((mut configuration, options)) = conn
                .prepare_cached(&format!(
                    "SELECT persona_id, {persona_incarnation}, revision, updated_at_ms, updated_by, {options_column}, {autonomy_column}, {autonomy_only_column}, {tool_choice_column}
                     FROM agent_configuration WHERE agent_id = ?1"
                ))?
                .query_row(
                    [agent_id],
                    |row| {
                        Ok((
                            AgentConfiguration {
                                persona_id: row.get(0)?,
                                persona_incarnation: row.get(1)?,
                                autonomy_level: autonomy_level_column(row, 6)?,
                                autonomy_only: row.get(7)?,
                                revision: row.get(2)?,
                                updated_at_ms: row.get(3)?,
                                updated_by: enum_column(row, 4)?,
                                tools_chosen: row.get(8)?,
                                items: Vec::new(),
                            },
                            json_column::<Option<PersonaOptionValues>>(row, 5)?.unwrap_or_default(),
                        ))
                    },
                )
                .optional()?
            else {
                return Ok((None, PersonaOptionValues::new()));
            };
            let mut statement = conn.prepare_cached(&format!(
                "SELECT kind, item_id, checked, delivery, served_by, unticked_tools_json, settings_json, {item_incarnation}
                 FROM agent_configuration_item WHERE agent_id = ?1 ORDER BY kind, item_id"
            ))?;
            configuration.items = statement
                .query_map([agent_id], |row| {
                    Ok(AgentConfigurationItem {
                        kind: enum_column(row, 0)?,
                        item_id: row.get(1)?,
                        checked: row.get(2)?,
                        delivery: enum_column(row, 3)?,
                        served_by: row.get(4)?,
                        unticked_tools: json_column::<Option<Vec<String>>>(row, 5)?,
                        settings: json_column::<Option<Map<String, Value>>>(row, 6)?,
                        incarnation: row.get(7)?,
                    })
                })?
                .collect::<Result<_, _>>()?;
            Ok((Some(configuration), options))
        })
    }

    pub fn apply_agent_configuration(
        &self,
        change: ApplyAgentConfiguration<'_>,
    ) -> Result<ConfigurationOutcome, AgentConfigurationError> {
        self.apply_configuration(
            change,
            &PersonaOptionValues::new(),
            false,
            &|| Ok(()),
            None,
            None,
            ReplayWrite::Unbound,
        )
    }

    /// Applies `change` like `apply_agent_configuration`, and runs `recheck`
    /// inside the writer's transaction, after the revision check and before any
    /// row is written. An `Err(code)` from it commits nothing and returns
    /// `AgentConfigurationError::Refused(code)`. A replayed request key returns
    /// its recorded outcome without calling it.
    ///
    /// `recheck` runs while this store's write lock is held, so it may only read
    /// in-memory state, such as the published catalog projection: no store reads,
    /// no I/O, and no lock that another task could hold while it waits for this
    /// store's writer.
    pub fn apply_agent_configuration_rechecked(
        &self,
        change: ApplyAgentConfiguration<'_>,
        recheck: &dyn Fn() -> Result<(), &'static str>,
    ) -> Result<ConfigurationOutcome, AgentConfigurationError> {
        self.apply_agent_configuration_with_options(change, &PersonaOptionValues::new(), recheck)
    }

    /// Applies option values and item changes in one revision, subject to the same
    /// recheck, request-key replay, and expected revision as item-only writes.
    /// Callers validate option ids and values against the persona. Only supplied
    /// keys are replaced; an empty map leaves the saved options unchanged.
    pub fn apply_agent_configuration_with_options(
        &self,
        change: ApplyAgentConfiguration<'_>,
        option_changes: &PersonaOptionValues,
        recheck: &dyn Fn() -> Result<(), &'static str>,
    ) -> Result<ConfigurationOutcome, AgentConfigurationError> {
        self.apply_configuration(
            change,
            option_changes,
            true,
            recheck,
            None,
            None,
            ReplayWrite::Unbound,
        )
    }

    pub fn apply_agent_autonomy(
        &self,
        change: ApplyAgentConfiguration<'_>,
        level: Option<f64>,
        recheck: &dyn Fn() -> Result<(), &'static str>,
    ) -> Result<ConfigurationOutcome, AgentConfigurationError> {
        self.apply_configuration(
            change,
            &PersonaOptionValues::new(),
            true,
            recheck,
            None,
            Some(level),
            ReplayWrite::Unbound,
        )
    }

    /// Like `apply_agent_configuration_with_options`, but also checks the catalog
    /// projection and reconciles listed flows in the same transaction.
    pub fn apply_agent_configuration_with_flows_and_options(
        &self,
        change: ApplyAgentConfiguration<'_>,
        option_changes: &PersonaOptionValues,
        recheck: &dyn Fn() -> Result<(), &'static str>,
        flows: &[crate::catalog_flow::ListedFlow],
        projection: u64,
        clear_disabled_flows: &[String],
        autonomy: Option<Option<f64>>,
    ) -> Result<ConfigurationOutcome, AgentConfigurationError> {
        self.apply_configuration(
            change,
            option_changes,
            true,
            recheck,
            Some((flows, projection, clear_disabled_flows)),
            autonomy,
            ReplayWrite::Unbound,
        )
    }

    fn apply_configuration(
        &self,
        change: ApplyAgentConfiguration<'_>,
        option_changes: &PersonaOptionValues,
        refuse_during_hire: bool,
        recheck: &dyn Fn() -> Result<(), &'static str>,
        flows: Option<(&[crate::catalog_flow::ListedFlow], u64, &[String])>,
        autonomy: Option<Option<f64>>,
        replay: ReplayWrite<'_>,
    ) -> Result<ConfigurationOutcome, AgentConfigurationError> {
        if autonomy
            .flatten()
            .is_some_and(|level| !(0.0..=1.0).contains(&level))
        {
            return Err(AgentConfigurationError::Refused("invalid_params"));
        }
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if refuse_during_hire
                && crate::catalog_reconcile::hire_in_progress(&tx, change.agent_id)?
            {
                return Ok(Err(AgentConfigurationError::Refused("hire_in_progress")));
            }
            crate::agent_move::agent_write(&tx, change.agent_id)?;
            match replay::for_apply(&tx, change, replay)? {
                Ok(Some(outcome)) => return Ok(Ok(outcome)),
                Err(error) => return Ok(Err(error)),
                Ok(None) => {}
            }
            let projection = flows.map(|_| self.read_catalog_projection());
            if let (Some((_, expected, _)), Some(guard)) = (flows, &projection) {
                if **guard != expected || **guard & 1 != 0 {
                    return Ok(Err(AgentConfigurationError::Refused(
                        "configuration_changed",
                    )));
                }
            }
            let outcome = apply_rechecked(&tx, change, option_changes, recheck, autonomy, flows.is_none() && autonomy.is_some(), replay)?;
            if outcome.is_ok() {
                if let Some((flows, _, clear_disabled_flows)) = flows.filter(|_| !replay.record_only()) {
                    for flow_id in clear_disabled_flows {
                        if tx.execute(
                            "UPDATE flow_instance SET disabled=0, pin_version=NULL, updated_at_ms=?3 WHERE flow_id=?1 AND agent_id=?2 AND disabled=1",
                            params![flow_id, change.agent_id, change.updated_at_ms],
                        )? > 0 {
                            crate::flow_instance::refresh_scope_in_connection(&tx, flow_id, change.updated_at_ms)?;
                        }
                    }
                    crate::catalog_flow::reconcile(&tx, change.agent_id, flows, false)?;
                }
                tx.commit()?;
            }
            Ok(outcome)
        })
        .map_err(AgentConfigurationError::Store)?
    }

    pub fn agent_configuration_outcome(
        &self,
        agent_id: &str,
        request_key: &str,
    ) -> Result<Option<ConfigurationOutcome>, AgentConfigurationError> {
        self.with_read(|conn| replay::configuration_outcome(conn, agent_id, request_key, None))
            .map_err(AgentConfigurationError::Store)?
    }

    pub fn check_agent_configuration_movable(
        &self,
        agent_id: &str,
    ) -> Result<(), AgentConfigurationError> {
        self.with_read(|conn| crate::agent_move::agent_write(conn, agent_id))
            .map_err(AgentConfigurationError::Store)
    }
}

pub(crate) fn apply_in_transaction(
    tx: &rusqlite::Transaction<'_>,
    change: ApplyAgentConfiguration<'_>,
) -> rusqlite::Result<Result<ConfigurationOutcome, AgentConfigurationError>> {
    crate::agent_move::agent_write(tx, change.agent_id)?;
    match replay::for_apply(tx, change, ReplayWrite::Unbound)? {
        Ok(Some(outcome)) => return Ok(Ok(outcome)),
        Err(error) => return Ok(Err(error)),
        Ok(None) => {}
    }
    apply_rechecked(
        tx,
        change,
        &PersonaOptionValues::new(),
        &|| Ok(()),
        None,
        false,
        ReplayWrite::Unbound,
    )
}

// Both writer entry points check the receipt before reaching this function in
// the same transaction. Replays bypass revision and policy checks and all writes.
fn apply_rechecked(
    tx: &rusqlite::Transaction<'_>,
    change: ApplyAgentConfiguration<'_>,
    option_changes: &PersonaOptionValues,
    recheck: &dyn Fn() -> Result<(), &'static str>,
    autonomy: Option<Option<f64>>,
    autonomy_only: bool,
    replay: ReplayWrite<'_>,
) -> rusqlite::Result<Result<ConfigurationOutcome, AgentConfigurationError>> {
    for (kind, id) in change.changes.iter().map(|change| match change {
        ConfigurationItemChange::Set(item) => (item.kind, item.item_id.as_str()),
        ConfigurationItemChange::Remove { kind, item_id } => (*kind, item_id.as_str()),
    }) {
        if kind == ConfigurationItemKind::Flow
            && crate::catalog_flow::change_pending(tx, change.agent_id, id)?
        {
            return Ok(Err(AgentConfigurationError::Refused("flow_change_pending")));
        }
    }
    let current_revision = tx
        .query_row(
            "SELECT revision FROM agent_configuration WHERE agent_id = ?1",
            [change.agent_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .unwrap_or(0);
    if current_revision != change.expected_revision {
        return Ok(Err(AgentConfigurationError::StaleRevision {
            current_revision,
        }));
    }
    if replay.record_only() && (current_revision == 0 || !change.changes.is_empty()) {
        // A receipt references an existing configuration; a reset with none
        // cannot create one without advancing the revision.
        return Ok(Err(AgentConfigurationError::Refused("invalid_params")));
    }
    if change.changes.iter().any(|change| {
        matches!(change, ConfigurationItemChange::Set(item) if item.unticked_tools.as_deref()
                    .is_some_and(|tools| !valid_tool_names(tools)))
    }) {
        return Ok(Err(AgentConfigurationError::BlankToolName));
    }
    if let Err(code) = recheck() {
        return Ok(Err(AgentConfigurationError::Refused(code)));
    }

    if replay.record_only() {
        let outcome = ConfigurationOutcome {
            revision: current_revision,
        };
        return replay::record(tx, change, outcome, replay).map(Ok);
    }

    let revision = current_revision
        .checked_add(1)
        .ok_or_else(|| rusqlite::Error::IntegralValueOutOfRange(0, current_revision))?;
    if autonomy_only {
        // A policy-only save is not evidence that the person saved persona choices.
        tx.execute(
            "INSERT INTO agent_configuration
                 (agent_id, persona_id, revision, updated_at_ms, updated_by, autonomy_only)
             VALUES (?1, '', ?2, ?3, 'person', 1)
             ON CONFLICT (agent_id) DO UPDATE SET
                 revision = excluded.revision, updated_at_ms = excluded.updated_at_ms",
            params![change.agent_id, revision, change.updated_at_ms],
        )?;
    } else {
        let skills_only = !change.changes.is_empty()
            && option_changes.is_empty()
            && change.changes.iter().all(|change| {
                matches!(
                    change.kind(),
                    ConfigurationItemKind::Skill | ConfigurationItemKind::Plugin
                )
            });
        let tools_chosen = if skills_only {
            Some(tool_choice::before_skill_edit(tx, change.agent_id)?)
        } else {
            (change.updated_by == ConfigurationActor::Person).then_some(true)
        };
        tx.execute(
        "INSERT INTO agent_configuration
                    (agent_id, persona_id, persona_incarnation, revision, updated_at_ms, updated_by, tools_chosen)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT (agent_id) DO UPDATE SET
                    persona_id = excluded.persona_id, persona_incarnation = excluded.persona_incarnation,
                    revision = excluded.revision, updated_at_ms = excluded.updated_at_ms,
                    updated_by = excluded.updated_by, autonomy_only = 0, tools_chosen = excluded.tools_chosen",
        params![
            change.agent_id,
            change.persona_id,
            change.persona_incarnation,
            revision,
            change.updated_at_ms,
            change.updated_by.as_str(),
            tools_chosen,
        ],
        )?;
    }
    if let Some(level) = autonomy {
        tx.execute(
            "UPDATE agent_configuration SET autonomy_level = ?2 WHERE agent_id = ?1",
            params![change.agent_id, level],
        )?;
    }
    for item_change in change.changes {
        apply_item_change(tx, change.agent_id, item_change)?;
    }
    if !option_changes.is_empty() {
        tx.execute(
            "UPDATE agent_configuration SET options_json = json_patch(coalesce(options_json, '{}'), ?2)
             WHERE agent_id = ?1",
            params![change.agent_id, to_json(option_changes)?],
        )?;
    }
    replay::record(tx, change, ConfigurationOutcome { revision }, replay).map(Ok)
}

fn apply_item_change(
    conn: &Connection,
    agent_id: &str,
    change: &ConfigurationItemChange,
) -> rusqlite::Result<()> {
    match change {
        ConfigurationItemChange::Set(item) => {
            conn.execute(
                "INSERT INTO agent_configuration_item
                    (agent_id, kind, item_id, checked, delivery, served_by, unticked_tools_json, settings_json, incarnation)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT (agent_id, kind, item_id) DO UPDATE SET
                    checked = excluded.checked, delivery = excluded.delivery,
                    served_by = excluded.served_by, unticked_tools_json = excluded.unticked_tools_json,
                    settings_json = excluded.settings_json, incarnation = excluded.incarnation",
                params![agent_id, item.kind.as_str(), item.item_id, item.checked,
                    item.delivery.map(ConfigurationDelivery::as_str), item.served_by,
                    item.unticked_tools.as_ref().map(to_json).transpose()?,
                     item.settings.as_ref().map(to_json).transpose()?, item.incarnation],
            )?;
        }
        ConfigurationItemChange::Remove { kind, item_id } => {
            conn.execute(
                "DELETE FROM agent_configuration_item WHERE agent_id = ?1 AND kind = ?2 AND item_id = ?3",
                params![agent_id, kind.as_str(), item_id],
            )?;
        }
    }
    Ok(())
}

pub(crate) fn delete(conn: &Connection, agent_id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM agent_catalog_flow_copy WHERE agent_id = ?1",
        [agent_id],
    )?;
    conn.execute(
        "DELETE FROM agent_ability_flow WHERE agent_id = ?1",
        [agent_id],
    )?;
    conn.execute(
        "DELETE FROM plugin_access_notice WHERE agent_id = ?1",
        [agent_id],
    )?;
    conn.execute(
        "DELETE FROM agent_catalog_flow_desired WHERE agent_id = ?1",
        [agent_id],
    )?;
    conn.execute(
        "DELETE FROM agent_catalog_flow_outcome WHERE agent_id = ?1",
        [agent_id],
    )?;
    conn.execute(
        "DELETE FROM agent_legacy_flow_rewrite WHERE agent_id = ?1",
        [agent_id],
    )?;
    conn.execute(
        "DELETE FROM agent_catalog_hire_fence WHERE agent_id = ?1",
        [agent_id],
    )?;
    conn.execute(
        "DELETE FROM agent_configuration WHERE agent_id = ?1",
        [agent_id],
    )?;
    Ok(())
}

pub(crate) fn valid_tool_names(tools: &[String]) -> bool {
    tools.iter().all(|name| !name.trim().is_empty())
}

pub(crate) fn autonomy_level_in(
    conn: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<f64>> {
    Ok(conn
        .prepare_cached("SELECT autonomy_level FROM agent_configuration WHERE agent_id = ?1")?
        .query_row([agent_id], |row| autonomy_level_column(row, 0))
        .optional()?
        .flatten())
}

fn autonomy_level_column(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<f64>> {
    let level = row.get::<_, Option<f64>>(index)?;
    if level.is_some_and(|level| !(0.0..=1.0).contains(&level)) {
        return Err(rusqlite::Error::FromSqlConversionFailure(
            index,
            Type::Real,
            "autonomy level outside [0, 1]".into(),
        ));
    }
    Ok(level)
}

fn enum_column<T: DeserializeOwned>(row: &Row<'_>, index: usize) -> rusqlite::Result<T> {
    let value = row
        .get::<_, Option<String>>(index)?
        .map_or(Value::Null, Value::String);
    serde_json::from_value(value).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(index, Type::Text, Box::new(error))
    })
}

fn json_column<T: DeserializeOwned>(row: &Row<'_>, index: usize) -> rusqlite::Result<T> {
    let value = row.get::<_, Option<String>>(index)?;
    serde_json::from_str(value.as_deref().unwrap_or("null")).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(index, Type::Text, Box::new(error))
    })
}

fn to_json(value: &impl Serialize) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}
