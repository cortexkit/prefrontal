use rusqlite::{params, types::Type, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{
    to_json, AgentConfigurationError, ApplyAgentConfiguration, ConfigurationOutcome,
    PersonaOptionValues,
};
use crate::catalog_flow::{ListedFlow, TurnOnOutcome};
use crate::AlfonsoCoreStore;

const REUSED: AgentConfigurationError = AgentConfigurationError::Refused("request_key_reused");

#[derive(Clone, PartialEq, Eq)]
pub struct ConfigurationFingerprint(String);

impl ConfigurationFingerprint {
    /// Use the admitted target and the complete request before filtering no-ops
    /// or translating changes to storage keys. Object order is immaterial;
    /// array order, including the order of changes, is part of the request.
    pub fn new<T: Serialize>(
        target: &str,
        expected_revision: i64,
        inventory_revision: Option<&str>,
        changes: &[T],
    ) -> Result<Self, serde_json::Error> {
        let mut input =
            serde_json::to_value((target, expected_revision, inventory_revision, changes))?;
        input.sort_all_objects();
        let mut hasher = Sha256::new();
        hasher.update(b"agent_configuration_request:v1\0");
        hasher.update(serde_json::to_vec(&input)?);
        Ok(Self(format!("{:x}", hasher.finalize())))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ConfigurationReplayOutcome {
    CatalogFlow(TurnOnOutcome),
    Configuration(ConfigurationOutcome),
}

#[derive(Clone, Copy)]
pub enum ConfigurationSkillReplay<'a> {
    /// Old-format skill edits may replay a historical, unbound receipt.
    Legacy(&'a ConfigurationFingerprint),
    /// New-format edits require a bound receipt on replay.
    Canonical(&'a ConfigurationFingerprint),
}

impl<'a> ConfigurationSkillReplay<'a> {
    fn parts(self) -> (SkillFormat, &'a ConfigurationFingerprint) {
        match self {
            Self::Legacy(fingerprint) => (SkillFormat::Legacy, fingerprint),
            Self::Canonical(fingerprint) => (SkillFormat::Canonical, fingerprint),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum ReplayWrite<'a> {
    Unbound,
    Bound(ConfigurationSkillReplay<'a>),
    RecordOnly(ConfigurationSkillReplay<'a>),
}

impl<'a> ReplayWrite<'a> {
    fn binding(self) -> Option<ConfigurationSkillReplay<'a>> {
        match self {
            Self::Unbound => None,
            Self::Bound(binding) | Self::RecordOnly(binding) => Some(binding),
        }
    }

    pub(super) fn record_only(self) -> bool {
        matches!(self, Self::RecordOnly(_))
    }
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum SkillFormat {
    Legacy,
    Canonical,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "version", deny_unknown_fields)]
enum BoundOutcome {
    #[serde(rename = "1")]
    V1 {
        format: SkillFormat,
        fingerprint: String,
        outcome: ConfigurationOutcome,
    },
}

pub(crate) struct StoredConfigurationReceipt {
    outcome: ConfigurationOutcome,
    binding: Option<(SkillFormat, String)>,
}

impl StoredConfigurationReceipt {
    pub(crate) fn decode(raw: &str) -> serde_json::Result<Self> {
        use serde::de::Error;

        let json: Value = serde_json::from_str(raw)?;
        // A versioned receipt must never fall back to the historical decoder.
        let receipt = if json.get("version").is_some() {
            let BoundOutcome::V1 {
                format,
                fingerprint,
                outcome,
            } = serde_json::from_str(raw)?;
            if fingerprint.len() != 64
                || !fingerprint
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            {
                return Err(serde_json::Error::custom(
                    "invalid configuration receipt fingerprint",
                ));
            }
            Self {
                outcome,
                binding: Some((format, fingerprint)),
            }
        } else {
            Self {
                outcome: serde_json::from_str(raw)?,
                binding: None,
            }
        };
        if receipt.revision() < 1 {
            return Err(serde_json::Error::custom(
                "A saved configuration request names a revision below 1.",
            ));
        }
        Ok(receipt)
    }

    pub(crate) fn revision(&self) -> i64 {
        self.outcome.revision
    }

    fn replay(
        self,
        binding: Option<ConfigurationSkillReplay<'_>>,
    ) -> Result<ConfigurationOutcome, AgentConfigurationError> {
        match (self.binding, binding) {
            (Some((format, stored)), Some(binding)) => {
                let (requested_format, fingerprint) = binding.parts();
                if requested_format == format && fingerprint.0 == stored {
                    return Ok(self.outcome);
                }
                Err(REUSED)
            }
            (Some(_), None) | (None, Some(ConfigurationSkillReplay::Canonical(_))) => Err(REUSED),
            (None, _) => Ok(self.outcome),
        }
    }
}

type Replay<T> = rusqlite::Result<Result<Option<T>, AgentConfigurationError>>;

pub(crate) fn lookup(
    conn: &Connection,
    agent: &str,
    key: &str,
    binding: Option<ConfigurationSkillReplay<'_>>,
) -> Replay<ConfigurationReplayOutcome> {
    // Both lookups use the caller's snapshot. A pending catalog intent owns
    // the key just as its eventual settlement does.
    if let Some(outcome) = AlfonsoCoreStore::catalog_flow_outcome_in(conn, agent, key)? {
        return Ok(match binding {
            Some(ConfigurationSkillReplay::Canonical(_)) => Err(REUSED),
            _ => Ok(Some(ConfigurationReplayOutcome::CatalogFlow(outcome))),
        });
    }
    Ok(configuration_outcome(conn, agent, key, binding)?
        .map(|outcome| outcome.map(ConfigurationReplayOutcome::Configuration)))
}

pub(super) fn configuration_outcome(
    conn: &Connection,
    agent: &str,
    key: &str,
    binding: Option<ConfigurationSkillReplay<'_>>,
) -> Replay<ConfigurationOutcome> {
    let json: Option<String> = conn
        .query_row(
            "SELECT outcome_json FROM agent_configuration_request
             WHERE agent_id = ?1 AND request_key = ?2",
            params![agent, key],
            |row| row.get(0),
        )
        .optional()?;
    let Some(json) = json else {
        return Ok(Ok(None));
    };
    let receipt = StoredConfigurationReceipt::decode(&json).map_err(invalid_outcome)?;
    Ok(receipt.replay(binding).map(Some))
}

fn invalid_outcome(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, Type::Text, Box::new(error))
}

pub(super) fn for_apply(
    conn: &Connection,
    change: ApplyAgentConfiguration<'_>,
    replay: ReplayWrite<'_>,
) -> Replay<ConfigurationOutcome> {
    Ok(
        match lookup(conn, change.agent_id, change.request_key, replay.binding())? {
            Ok(Some(
                ConfigurationReplayOutcome::Configuration(outcome)
                | ConfigurationReplayOutcome::CatalogFlow(TurnOnOutcome::Applied(outcome)),
            )) => Ok(Some(outcome)),
            // A non-applied flow outcome belongs to the flow path, which can return
            // it to callers without treating it as a successful configuration save.
            Ok(Some(ConfigurationReplayOutcome::CatalogFlow(_))) => Err(REUSED),
            Ok(None) => Ok(None),
            Err(error) => Err(error),
        },
    )
}

pub(super) fn record(
    conn: &Connection,
    change: ApplyAgentConfiguration<'_>,
    outcome: ConfigurationOutcome,
    replay: ReplayWrite<'_>,
) -> rusqlite::Result<ConfigurationOutcome> {
    let json = match replay.binding().map(ConfigurationSkillReplay::parts) {
        Some((format, fingerprint)) => to_json(&BoundOutcome::V1 {
            format,
            fingerprint: fingerprint.0.clone(),
            outcome: outcome.clone(),
        })?,
        None => to_json(&outcome)?,
    };
    conn.execute(
        "INSERT INTO agent_configuration_request (agent_id, request_key, outcome_json, created_at_ms)
         VALUES (?1, ?2, ?3, ?4)",
        params![change.agent_id, change.request_key, json, change.updated_at_ms],
    )?;
    Ok(outcome)
}

impl AlfonsoCoreStore {
    /// Checks both receipt sources after the caller has admitted the target.
    /// Pass `None` for a request without skill changes; it cannot replay a bound key.
    pub fn agent_configuration_replay(
        &self,
        agent: &str,
        key: &str,
        binding: Option<ConfigurationSkillReplay<'_>>,
    ) -> Result<Option<ConfigurationReplayOutcome>, AgentConfigurationError> {
        self.with_read(|conn| lookup(conn, agent, key, binding))
            .map_err(AgentConfigurationError::Store)?
    }

    /// Applies a skill-containing batch and binds its full request to the
    /// resulting revision, in the same transaction as the changes.
    pub fn apply_agent_configuration_with_flows_and_options_bound(
        &self,
        change: ApplyAgentConfiguration<'_>,
        option_changes: &PersonaOptionValues,
        recheck: &dyn Fn() -> Result<(), &'static str>,
        flows: &[ListedFlow],
        projection: u64,
        clear_disabled_flows: &[String],
        autonomy: Option<Option<f64>>,
        binding: ConfigurationSkillReplay<'_>,
    ) -> Result<ConfigurationOutcome, AgentConfigurationError> {
        self.apply_configuration(
            change,
            option_changes,
            true,
            recheck,
            Some((flows, projection, clear_disabled_flows)),
            autonomy,
            ReplayWrite::Bound(binding),
        )
    }

    /// Records a validated batch with no item, option, flow or autonomy writes.
    /// Requires an existing configuration; `change.changes` must be empty.
    /// The writer checks the expected configuration revision and the published
    /// catalog version against which the caller validated the edits.
    pub fn record_agent_configuration_noop(
        &self,
        change: ApplyAgentConfiguration<'_>,
        recheck: &dyn Fn() -> Result<(), &'static str>,
        projection: u64,
        binding: ConfigurationSkillReplay<'_>,
    ) -> Result<ConfigurationOutcome, AgentConfigurationError> {
        self.apply_configuration(
            change,
            &PersonaOptionValues::new(),
            true,
            recheck,
            Some((&[], projection, &[])),
            None,
            ReplayWrite::RecordOnly(binding),
        )
    }
}
