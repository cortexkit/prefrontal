use super::*;
use crate::agent_configuration::{replay, ConfigurationReplayOutcome};

pub struct TurnOn<'a> {
    pub selection: FlowSelection<'a>,
    pub package: &'a str,
    pub request_key: &'a str,
    pub expected_revision: i64,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum TurnOnOutcome {
    Pending,
    Applied(ConfigurationOutcome),
    NotInstalled,
    Superseded,
    Refused {
        code: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        causes: Option<serde_json::Value>,
    },
}

impl AlfonsoCoreStore {
    pub(crate) fn catalog_flow_outcome_in(
        c: &Connection,
        agent: &str,
        key: &str,
    ) -> rusqlite::Result<Option<TurnOnOutcome>> {
        // Read both in one snapshot: settlement replaces the pending intent with
        // the replay outcome, so a replay racing settlement must always see one.
        let (json, pending): (Option<String>, bool) = c.query_row(
            "SELECT (SELECT outcome_json FROM agent_catalog_flow_outcome
                     WHERE agent_id=?1 AND request_key=?2),
                    EXISTS(SELECT 1 FROM agent_catalog_flow_desired
                           WHERE agent_id=?1 AND pending_request_key=?2)",
            params![agent, key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if let Some(json) = json {
            return serde_json::from_str(&json).map(Some).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            });
        }
        Ok(pending.then_some(TurnOnOutcome::Pending))
    }

    pub fn catalog_flow_change_pending(
        &self,
        agent: &str,
        package: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| change_pending(c, agent, package))
    }

    pub fn catalog_flow_outcome(
        &self,
        agent: &str,
        key: &str,
    ) -> Result<Option<TurnOnOutcome>, CoreStoreError> {
        self.with_read(|c| Self::catalog_flow_outcome_in(c, agent, key))
    }

    /// Commits the generation to replay before any versionless ensure can be sent.
    pub fn begin_catalog_flow_turn_on(
        &self,
        input: TurnOn<'_>,
    ) -> Result<TurnOnOutcome, AgentConfigurationError> {
        use AgentConfigurationError::Refused;
        self.with_conn_mut(|c| {
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let agent = input.selection.agent;
            if catalog_reconcile::hire_in_progress(&tx, agent)? {
                return Ok(Err(Refused("hire_in_progress")));
            }
            crate::agent_move::agent_write(&tx, agent)?;
            match replay::lookup(&tx, agent, input.request_key, None)? {
                Ok(Some(ConfigurationReplayOutcome::CatalogFlow(outcome))) => return Ok(Ok(outcome)),
                Ok(Some(ConfigurationReplayOutcome::Configuration(outcome))) => {
                    return Ok(Ok(TurnOnOutcome::Applied(outcome)));
                }
                Err(error) => return Ok(Err(error)),
                Ok(None) => {}
            }
            let projection = self.read_catalog_projection();
            let current = catalog_plan::inputs(&tx, agent)?;
            if current != *input.selection.inputs || *projection != input.selection.projection
                || *projection & 1 != 0 || current.revision.unwrap_or(0) != input.expected_revision
            {
                return Ok(Err(AgentConfigurationError::StaleRevision {
                    current_revision: current.revision.unwrap_or(0),
                }));
            }
            if input.selection.listed.is_none_or(|flows| flows.iter().any(|f| f.package == input.package))
                || mapped_id(input.package).is_none()
            {
                return Ok(Err(Refused("invalid_params")));
            }
            if desired(&tx, agent)?.get(input.package).is_some_and(|row| row.pending.is_some()) {
                return Ok(Err(Refused("flow_change_pending")));
            }
            transition(&tx, agent, input.package, "on")?;
            tx.execute(
                "UPDATE agent_catalog_flow_desired SET pending_request_key=?3,pending_expected_revision=?4
                 WHERE agent_id=?1 AND package=?2",
                params![agent, input.package, input.request_key, input.expected_revision],
            )?;
            tx.commit()?;
            Ok(Ok(TurnOnOutcome::Pending))
        }).map_err(AgentConfigurationError::Store)?
    }
}

pub(super) fn settle(
    c: &Connection,
    send: &Send,
    key: &str,
    answer: &Answer,
    now: i64,
) -> rusqlite::Result<()> {
    let agent = &send.agent_id;
    let package = &send.package;
    let outcome = match answer {
        Answer::State(State::NotInstalled, _, _) => TurnOnOutcome::NotInstalled,
        Answer::State(_, _, _) => {
            c.execute(
                "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,tools_chosen)
                 VALUES (?1,?2,1,?3,'person',1) ON CONFLICT(agent_id) DO UPDATE
                 SET revision=revision+1,updated_at_ms=?3,updated_by='person',tools_chosen=1,
                     persona_id=CASE WHEN autonomy_only=1 THEN excluded.persona_id ELSE persona_id END,
                     autonomy_only=0",
                params![agent, send.fallback_persona, now],
            )?;
            c.execute(
                "INSERT INTO agent_configuration_item(agent_id,kind,item_id,checked)
                 VALUES (?1,'flow',?2,1) ON CONFLICT(agent_id,kind,item_id) DO UPDATE SET checked=1",
                params![agent, package],
            )?;
            let revision = c.query_row(
                "SELECT revision FROM agent_configuration WHERE agent_id=?1",
                [agent],
                |r| r.get(0),
            )?;
            TurnOnOutcome::Applied(ConfigurationOutcome { revision })
        }
        Answer::Refused { code, causes } => {
            transition(c, agent, package, "off")?;
            TurnOnOutcome::Refused {
                code: code.clone(),
                causes: causes.clone(),
            }
        }
        Answer::Superseded { .. } => TurnOnOutcome::Superseded,
        Answer::Removed(_) => return Err(rusqlite::Error::InvalidQuery),
    };
    c.execute(
        "UPDATE agent_catalog_flow_desired SET pending_request_key=NULL,pending_expected_revision=NULL
         WHERE agent_id=?1 AND package=?2", params![agent, package],
    )?;
    let json = serde_json::to_string(&outcome)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    c.execute(
        "INSERT INTO agent_catalog_flow_outcome VALUES (?1,?2,?3)",
        params![agent, key, json],
    )?;
    Ok(())
}

pub(crate) fn change_pending(c: &Connection, agent: &str, package: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_catalog_flow_desired WHERE agent_id=?1 AND package=?2
         AND pending_request_key IS NOT NULL)",
        params![agent, package],
        |r| r.get(0),
    )
}
