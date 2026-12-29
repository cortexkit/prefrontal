//! Durable ingress ledger for specification merge section bodies.

use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use sha2::{Digest, Sha256};

use crate::AlfonsoCoreStore;

fn body_sha256(body: &[u8]) -> [u8; 32] {
    Sha256::digest(body).into()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecMergeEmissionRecord {
    pub attempt_id: String,
    pub tool_call_id: String,
    pub section_name: String,
    pub body: String,
    pub seq: i64,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpecMergeEmissionError {
    Invalid(String),
    AttemptNotFound {
        attempt_id: String,
    },
    AttemptNotActive {
        attempt_id: String,
        state: String,
    },
    AttemptNotMerge {
        attempt_id: String,
    },
    AuthorizationMissing {
        attempt_id: String,
    },
    UnauthorizedSection {
        attempt_id: String,
        section_name: String,
    },
    DuplicateMismatch {
        attempt_id: String,
        tool_call_id: String,
    },
    BudgetExceeded {
        attempted: usize,
        budget: usize,
    },
    Store(String),
}

impl std::fmt::Display for SpecMergeEmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) | Self::Store(message) => f.write_str(message),
            Self::AttemptNotFound { attempt_id } => {
                write!(f, "emit_section attempt {attempt_id} was not found")
            }
            Self::AttemptNotActive { attempt_id, state } => write!(
                f,
                "emit_section attempt {attempt_id} is in state {state}; expected sent"
            ),
            Self::AttemptNotMerge { attempt_id } => write!(
                f,
                "emit_section attempt {attempt_id} is not a spec aggregator merge attempt"
            ),
            Self::AuthorizationMissing { attempt_id } => write!(
                f,
                "emit_section attempt {attempt_id} has no durable section authorization"
            ),
            Self::UnauthorizedSection {
                attempt_id,
                section_name,
            } => write!(
                f,
                "emit_section section {section_name:?} is not authorized for attempt {attempt_id}"
            ),
            Self::DuplicateMismatch {
                attempt_id,
                tool_call_id,
            } => write!(
                f,
                "emit_section tool call {tool_call_id} for attempt {attempt_id} was replayed with different section or body"
            ),
            Self::BudgetExceeded { attempted, budget } => write!(
                f,
                "spec aggregator emit_section tool budget exceeded: attempted {attempted} calls, budget is {budget}; partial fold is preserved"
            ),
        }
    }
}

impl std::error::Error for SpecMergeEmissionError {}

/// Subject key of the aggregator pass that applies a refire's chair rulings to the
/// assembled draft before round 0's panel reads it. The pass can emit sections,
/// but it never records a spec round. Mint-only refires run it in merge instead
/// of fanout because they have no panel yet.
pub const SPEC_RULING_APPLICATION_SUBJECT: &str = "spec-aggregator-ruling-application";

/// Durable outcome of the ruling application pass for one campaign.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecRulingApplicationRecord {
    pub campaign_id: String,
    pub attempt_id: Option<String>,
    /// `applied` or `fallback`.
    pub outcome: String,
    pub applied_sections: Vec<String>,
    /// Why the pass failed, or, on a legacy applied row, which
    /// rulings the pass did not apply and why; absent when every ruling applied.
    pub reason: Option<String>,
    /// Per-ruling dispositions and source-section hashes committed with the fold.
    pub ledger: serde_json::Value,
    pub created_at_ms: i64,
}

/// Result of trying to store an applied ruling pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpecRulingApplicationSettle {
    /// The rewritten document and the outcome row were committed together.
    Applied,
    /// An outcome was already recorded; nothing changed, so rulings are never
    /// applied twice.
    AlreadyRecorded,
    /// The campaign moved on (phase, epoch, a member attempt, or a round record)
    /// or the attempt is no longer live; nothing changed.
    Lost,
}

/// Registry-context key holding one merge attempt's over-budget refusal counts
/// per section key.
pub const SPEC_SECTION_BUDGET_REFUSALS_KEY: &str = "specSectionBudgetRefusals";

type AttemptAuthorization = (String, String, String, Option<String>, Option<i64>);

fn get_ruling_application(
    connection: &Connection,
    campaign_id: &str,
) -> rusqlite::Result<Option<SpecRulingApplicationRecord>> {
    connection
        .query_row(
            "SELECT campaign_id,attempt_id,outcome,applied_sections_json,reason,created_at_ms,ledger_json
             FROM spec_ruling_application WHERE campaign_id=?1",
            params![campaign_id],
            |row| {
                let sections: String = row.get(3)?;
                Ok(SpecRulingApplicationRecord {
                    campaign_id: row.get(0)?,
                    attempt_id: row.get(1)?,
                    outcome: row.get(2)?,
                    applied_sections: serde_json::from_str(&sections).unwrap_or_default(),
                    reason: row.get(4)?,
                    created_at_ms: row.get(5)?,
                    ledger: serde_json::from_str(&row.get::<_, String>(6)?).map_err(|error| rusqlite::Error::FromSqlConversionFailure(6, rusqlite::types::Type::Text, Box::new(error)))?,
                })
            },
        )
        .optional()
}

fn attempt_authorization(
    connection: &Connection,
    attempt_id: &str,
) -> rusqlite::Result<Option<AttemptAuthorization>> {
    connection
        .query_row(
            "SELECT phase,subject_key,state,spec_merge_authorized_sections_json,spec_merge_tool_budget
             FROM llm_attempt WHERE attempt_id=?1",
            params![attempt_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()
}

fn validate_merge_leg(
    attempt_id: &str,
    phase: &str,
    subject_key: &str,
) -> Result<(), SpecMergeEmissionError> {
    // The ruling application pass runs while the campaign is still in fanout (an
    // attempt is only dispatched when its phase matches the consult's), so it is
    // the one aggregator leg admitted outside the merge phase. A mint-only refire
    // runs the same pass in merge, before its generation leg.
    let round_merge =
        phase == "merge" && subject_key == prefrontal_core::consult::SPEC_AGGREGATOR_SUBJECT;
    let ruling_application =
        matches!(phase, "fanout" | "merge") && subject_key == SPEC_RULING_APPLICATION_SUBJECT;
    if !round_merge && !ruling_application {
        return Err(SpecMergeEmissionError::AttemptNotMerge {
            attempt_id: attempt_id.to_string(),
        });
    }
    Ok(())
}

fn canonical_sections(sections: &[String]) -> Result<Vec<String>, SpecMergeEmissionError> {
    let mut seen = BTreeSet::new();
    let mut canonical = Vec::new();
    for section in sections {
        let section = section.trim();
        if section.is_empty() {
            return Err(SpecMergeEmissionError::Invalid(
                "spec merge section authorization contains an empty section name".to_string(),
            ));
        }
        if seen.insert(section.to_ascii_lowercase()) {
            canonical.push(section.to_string());
        }
    }
    if canonical.is_empty() {
        return Err(SpecMergeEmissionError::Invalid(
            "spec merge section authorization must not be empty".to_string(),
        ));
    }
    canonical.sort_by_key(|section| section.to_ascii_lowercase());
    Ok(canonical)
}

#[cfg(test)]
std::thread_local! {
    static MATERIALIZED_BODY_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn emission_body(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<String> {
    let body: String = row.get(index)?;
    #[cfg(test)]
    MATERIALIZED_BODY_BYTES.with(|bytes| bytes.set(bytes.get() + body.len()));
    Ok(body)
}

fn row_to_emission(row: &rusqlite::Row<'_>) -> rusqlite::Result<SpecMergeEmissionRecord> {
    Ok(SpecMergeEmissionRecord {
        attempt_id: row.get(0)?,
        tool_call_id: row.get(1)?,
        section_name: row.get(2)?,
        body: emission_body(row, 3)?,
        seq: row.get(4)?,
        created_at_ms: row.get(5)?,
    })
}

fn list_emissions(
    connection: &Connection,
    attempt_id: &str,
) -> rusqlite::Result<Vec<SpecMergeEmissionRecord>> {
    let mut statement = connection.prepare(
        "SELECT attempt_id,tool_call_id,section_name,body,seq,created_at_ms
         FROM spec_merge_emission WHERE attempt_id=?1 ORDER BY seq ASC",
    )?;
    let rows = statement.query_map(params![attempt_id], row_to_emission)?;
    rows.collect()
}

fn logical_emission_count(connection: &Connection, attempt_id: &str) -> rusqlite::Result<usize> {
    connection.query_row(
        "SELECT COUNT(*) FROM spec_merge_content_identity WHERE attempt_id=?1",
        [attempt_id],
        |row| crate::sql_int::get(row, 0),
    )
}

fn has_exact_content(
    connection: &Connection,
    attempt_id: &str,
    section_name: &str,
    digest: &[u8],
    body: &str,
) -> rusqlite::Result<bool> {
    // Visit only representatives in the digest bucket. A digest hit is not an
    // exact match until its body compares equal.
    let mut statement = connection.prepare_cached(
        "SELECT e.body FROM spec_merge_content_identity c CROSS JOIN spec_merge_emission e
         WHERE c.attempt_id=?1 AND c.section_name=?2 AND c.body_sha256=?3
           AND e.attempt_id=c.attempt_id AND e.seq=c.seq",
    )?;
    let mut rows = statement.query(params![attempt_id, section_name, digest])?;
    while let Some(row) = rows.next()? {
        if emission_body(row, 0)? == body {
            return Ok(true);
        }
    }
    Ok(false)
}

fn record_emission_tx(
    transaction: &Transaction<'_>,
    attempt_id: &str,
    tool_call_id: &str,
    section_name: &str,
    body: &str,
    created_at_ms: i64,
) -> Result<usize, SpecMergeEmissionError> {
    let Some((phase, subject_key, state, authorized_json, budget)) =
        attempt_authorization(transaction, attempt_id)
            .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?
    else {
        return Err(SpecMergeEmissionError::AttemptNotFound {
            attempt_id: attempt_id.to_string(),
        });
    };
    validate_merge_leg(attempt_id, &phase, &subject_key)?;
    if state != "sent" {
        return Err(SpecMergeEmissionError::AttemptNotActive {
            attempt_id: attempt_id.to_string(),
            state,
        });
    }
    let authorized_json =
        authorized_json.ok_or_else(|| SpecMergeEmissionError::AuthorizationMissing {
            attempt_id: attempt_id.to_string(),
        })?;
    let authorized: Vec<String> = serde_json::from_str(&authorized_json).map_err(|error| {
        SpecMergeEmissionError::Store(format!(
            "spec merge attempt {attempt_id} has invalid section authorization: {error}"
        ))
    })?;
    if !authorized
        .iter()
        .any(|authorized| authorized.eq_ignore_ascii_case(section_name))
    {
        return Err(SpecMergeEmissionError::UnauthorizedSection {
            attempt_id: attempt_id.to_string(),
            section_name: section_name.to_string(),
        });
    }
    let budget = budget
        .and_then(|budget| usize::try_from(budget).ok())
        .ok_or_else(|| SpecMergeEmissionError::AuthorizationMissing {
            attempt_id: attempt_id.to_string(),
        })?;
    let existing: Option<(String, String)> = transaction
        .query_row(
            "SELECT section_name,body FROM spec_merge_emission WHERE attempt_id=?1 AND tool_call_id=?2",
            params![attempt_id, tool_call_id],
            |row| Ok((row.get(0)?, emission_body(row, 1)?)),
        )
        .optional()
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?;
    if let Some((existing_section, existing_body)) = existing {
        if existing_section == section_name && existing_body == body {
            return logical_emission_count(transaction, attempt_id)
                .map_err(|error| SpecMergeEmissionError::Store(error.to_string()));
        }
        return Err(SpecMergeEmissionError::DuplicateMismatch {
            attempt_id: attempt_id.to_string(),
            tool_call_id: tool_call_id.to_string(),
        });
    }

    let digest = body_sha256(body.as_bytes());
    let duplicate_body = has_exact_content(transaction, attempt_id, section_name, &digest, body)
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?;
    let current_count = logical_emission_count(transaction, attempt_id)
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?;
    let attempted = current_count.saturating_add(usize::from(!duplicate_body));
    if attempted > budget {
        return Err(SpecMergeEmissionError::BudgetExceeded { attempted, budget });
    }
    let seq = transaction
        .query_row(
            "SELECT seq FROM spec_merge_emission WHERE attempt_id=?1 ORDER BY seq DESC LIMIT 1",
            [attempt_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?
        .map_or(0, |seq| seq.saturating_add(1));
    transaction
        .execute(
            "INSERT INTO spec_merge_emission
             (attempt_id,tool_call_id,section_name,body,seq,created_at_ms)
             VALUES (?1,?2,?3,?4,?5,?6)",
            params![
                attempt_id,
                tool_call_id,
                section_name,
                body,
                seq,
                created_at_ms
            ],
        )
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?;
    if !duplicate_body {
        transaction
            .execute(
                "INSERT INTO spec_merge_content_identity (attempt_id,section_name,body_sha256,seq)
                 VALUES (?1,?2,?3,?4)",
                params![attempt_id, section_name, digest.as_slice(), seq],
            )
            .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?;
    }
    Ok(attempted)
}

impl AlfonsoCoreStore {
    /// Persist the exact section-name authority before a merge attempt is sent.
    /// Keeping it beside the attempt means a replacement runtime applies the same
    /// authorization without rebuilding any process-local accumulator.
    pub fn authorize_spec_merge_attempt(
        &self,
        attempt_id: &str,
        sections: &[String],
        tool_budget: usize,
    ) -> Result<(), SpecMergeEmissionError> {
        if attempt_id.trim().is_empty() || tool_budget == 0 {
            return Err(SpecMergeEmissionError::Invalid(
                "spec merge authorization requires an attempt id and positive tool budget"
                    .to_string(),
            ));
        }
        let sections = canonical_sections(sections)?;
        let sections_json = serde_json::to_string(&sections)
            .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?;
        let tool_budget = i64::try_from(tool_budget).map_err(|_| {
            SpecMergeEmissionError::Invalid("spec merge tool budget is too large".to_string())
        })?;
        self.with_conn(|connection| {
            let result = (|| {
                let Some((phase, subject_key, state, existing_sections, existing_budget)) =
                    attempt_authorization(connection, attempt_id)
                        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?
                else {
                    return Err(SpecMergeEmissionError::AttemptNotFound {
                        attempt_id: attempt_id.to_string(),
                    });
                };
                validate_merge_leg(attempt_id, &phase, &subject_key)?;
                if !matches!(state.as_str(), "prepared" | "sent") {
                    return Err(SpecMergeEmissionError::AttemptNotActive {
                        attempt_id: attempt_id.to_string(),
                        state,
                    });
                }
                if let (Some(existing_sections), Some(existing_budget)) =
                    (existing_sections, existing_budget)
                {
                    if existing_sections == sections_json && existing_budget == tool_budget {
                        return Ok(());
                    }
                    return Err(SpecMergeEmissionError::Invalid(format!(
                        "spec merge attempt {attempt_id} already has different section authorization"
                    )));
                }
                let changed = connection
                    .execute(
                        "UPDATE llm_attempt
                         SET spec_merge_authorized_sections_json=?2,spec_merge_tool_budget=?3
                         WHERE attempt_id=?1
                           AND spec_merge_authorized_sections_json IS NULL
                           AND spec_merge_tool_budget IS NULL",
                        params![attempt_id, sections_json, tool_budget],
                    )
                    .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?;
                if changed != 1 {
                    return Err(SpecMergeEmissionError::Store(format!(
                        "spec merge attempt {attempt_id} authorization lost its write fence"
                    )));
                }
                Ok(())
            })();
            Ok(result)
        })
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?
    }

    /// Append one tool emission after validating the durable attempt state and
    /// section authority in the same transaction as the replay/budget checks.
    pub fn record_spec_merge_emission(
        &self,
        attempt_id: &str,
        tool_call_id: &str,
        section_name: &str,
        body: &str,
        created_at_ms: i64,
    ) -> Result<usize, SpecMergeEmissionError> {
        let tool_call_id = tool_call_id.trim();
        let section_name = section_name.trim();
        if attempt_id.trim().is_empty()
            || tool_call_id.is_empty()
            || section_name.is_empty()
            || body.trim().is_empty()
            || created_at_ms < 0
        {
            return Err(SpecMergeEmissionError::Invalid(
                "emit_section requires non-empty attempt, tool-call, section, and body values"
                    .to_string(),
            ));
        }
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let result = record_emission_tx(
                &transaction,
                attempt_id,
                tool_call_id,
                section_name,
                body,
                created_at_ms,
            );
            match result {
                Ok(count) => {
                    transaction.commit()?;
                    Ok(Ok(count))
                }
                Err(error) => Ok(Err(error)),
            }
        })
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?
    }

    pub fn has_spec_merge_emissions(
        &self,
        attempt_id: &str,
    ) -> Result<bool, SpecMergeEmissionError> {
        self.with_read(|connection| {
            connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM spec_merge_emission WHERE attempt_id=?1)",
                [attempt_id],
                |row| row.get(0),
            )
        })
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))
    }

    pub fn list_spec_merge_emissions(
        &self,
        attempt_id: &str,
    ) -> Result<Vec<SpecMergeEmissionRecord>, SpecMergeEmissionError> {
        self.with_conn(|connection| list_emissions(connection, attempt_id))
            .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))
    }

    /// Read the ordered emission ledger with the budget used to admit its rows.
    pub fn load_spec_merge_emission_ledger(
        &self,
        attempt_id: &str,
    ) -> Result<(Vec<SpecMergeEmissionRecord>, usize), SpecMergeEmissionError> {
        self.with_conn(|connection| {
            let budget = connection
                .query_row(
                    "SELECT spec_merge_tool_budget FROM llm_attempt WHERE attempt_id=?1",
                    [attempt_id],
                    |row| crate::sql_int::get_optional::<usize>(row, 0),
                )
                .optional()?;
            // An attempt without authorization could not have admitted any rows.
            Ok((
                list_emissions(connection, attempt_id)?,
                budget.flatten().unwrap_or(0),
            ))
        })
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))
    }

    /// Count one more over-budget refusal of `section_key` in this merge attempt
    /// and return the new count. The count lives in the attempt's registry context
    /// beside the emission ledger's attempt row, so a restarted runtime keeps
    /// refusing where the last one stopped. A successor attempt copies its
    /// predecessor's context, so the counts name the attempt they belong to and
    /// start over for any other attempt.
    pub fn record_spec_merge_section_refusal(
        &self,
        attempt_id: &str,
        section_key: &str,
    ) -> Result<u32, SpecMergeEmissionError> {
        if attempt_id.trim().is_empty() || section_key.trim().is_empty() {
            return Err(SpecMergeEmissionError::Invalid(
                "section refusal requires an attempt id and a section key".to_string(),
            ));
        }
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let Some(raw) = transaction
                .query_row(
                    "SELECT COALESCE(registry_context_json,'{}') FROM llm_attempt WHERE attempt_id=?1",
                    params![attempt_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()?
            else {
                return Ok(Err(SpecMergeEmissionError::AttemptNotFound {
                    attempt_id: attempt_id.to_string(),
                }));
            };
            let mut context = match serde_json::from_str::<serde_json::Value>(&raw) {
                Ok(serde_json::Value::Object(context)) => context,
                _ => {
                    return Ok(Err(SpecMergeEmissionError::Store(format!(
                        "spec merge attempt {attempt_id} has a registry context that is not a JSON object"
                    ))))
                }
            };
            let entry = context
                .entry(SPEC_SECTION_BUDGET_REFUSALS_KEY)
                .or_insert_with(|| serde_json::json!({}));
            if entry.get("attemptId").and_then(serde_json::Value::as_str) != Some(attempt_id)
                || !entry.get("sections").is_some_and(serde_json::Value::is_object)
            {
                *entry = serde_json::json!({ "attemptId": attempt_id, "sections": {} });
            }
            let sections = entry["sections"]
                .as_object_mut()
                .expect("refusal sections were just made an object");
            let count = sections
                .get(section_key)
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0)
                .saturating_add(1);
            sections.insert(section_key.to_string(), serde_json::json!(count));
            let updated = serde_json::Value::Object(context).to_string();
            transaction.execute(
                "UPDATE llm_attempt SET registry_context_json=?2 WHERE attempt_id=?1",
                params![attempt_id, updated],
            )?;
            transaction.commit()?;
            Ok(Ok(u32::try_from(count).unwrap_or(u32::MAX)))
        })
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?
    }

    /// Journal the single repair turn and schedule its next probe before sending.
    /// The marker names the attempt so a successor does not inherit the claim.
    pub fn claim_spec_merge_reply_continuation(
        &self,
        attempt_id: &str,
        key: &str,
        marker_json: &str,
        next_action_at: i64,
    ) -> Result<bool, SpecMergeEmissionError> {
        if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(SpecMergeEmissionError::Invalid(
                "reply continuation key must be a plain identifier".to_string(),
            ));
        }
        let path = format!("$.{key}");
        self.with_conn(|connection| {
            connection.execute(
                 "UPDATE llm_attempt
                  SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),?2,json(?3)),
                      next_action_at=?4,probe_attempts=0
                  WHERE attempt_id=?1 AND state='sent'
                    AND json_extract(COALESCE(registry_context_json,'{}'),?2 || '.attemptId') IS NOT ?1",
                 params![attempt_id, path, marker_json, next_action_at],
            )
        })
        .map(|changed| changed == 1)
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))
    }

    /// Save a continuation's delivery outcome under its existing claim. If
    /// Broca cannot confirm delivery, the saved receipt prevents another send
    /// after core reconnects or restarts, until Broca says that it has no record
    /// of the send.
    pub fn record_spec_merge_continuation_receipt(
        &self,
        attempt_id: &str,
        key: &str,
        send_id: &str,
        receipt_json: &str,
    ) -> Result<bool, SpecMergeEmissionError> {
        if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(SpecMergeEmissionError::Invalid(
                "reply continuation key must be a plain identifier".into(),
            ));
        }
        let path = format!("$.{key}");
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE llm_attempt SET registry_context_json=json_set(registry_context_json,?2 || '.receipt',json(?4)) \
                 WHERE attempt_id=?1 AND json_extract(registry_context_json,?2 || '.sendId')=?3 \
                  AND json_extract(registry_context_json,?2 || '.attemptId')=?1",
                params![attempt_id, path, send_id, receipt_json],
            )?;
            if changed == 1 && key == "pauseResume" {
                let receipt: serde_json::Value = serde_json::from_str(receipt_json)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                if matches!(receipt["state"].as_str(), Some("active" | "pending" | "paused" | "finished" | "delivered_step_without_run")) {
                    let now = crate::now_ms();
                    if tx.prepare("SELECT 1 FROM llm_attempt WHERE attempt_id=?1 AND state IN ('prepared','sent','canceling')")?.exists([attempt_id])? {
                        crate::attribution::jobs::owner_resume(&tx, crate::attribution::JobKind::Seat, attempt_id, now)?;
                    }
                    if let (Some(run), Some(fact)) = (
                        receipt["run_id"].as_str(), crate::attribution::attempt_fact(&tx, attempt_id, now)?,
                    ) {
                        crate::attribution::record_run(&tx, fact, run, now)?;
                    }
                }
            }
            tx.commit()?;
            Ok(changed == 1)
        }).map_err(|error| SpecMergeEmissionError::Store(error.to_string()))
    }

    pub fn get_spec_ruling_application(
        &self,
        campaign_id: &str,
    ) -> Result<Option<SpecRulingApplicationRecord>, SpecMergeEmissionError> {
        self.with_conn(|connection| get_ruling_application(connection, campaign_id))
            .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))
    }

    /// Store an applied ruling pass: settle the pass attempt, replace the campaign
    /// document, and write the outcome row in one transaction. It only commits
    /// while the campaign is still in the pass's own round 0 phase (fanout before a
    /// panel, or merge before a mint-only generation leg) with no other round 0
    /// attempt and no round record, so the next reader sees either the whole
    /// rewritten document or the unapplied one, never a document that changed
    /// underneath it.
    pub fn settle_spec_ruling_application(
        &self,
        campaign_id: &str,
        attempt_id: &str,
        expected_phase_epoch: i64,
        document_json: &str,
        applied_sections: &[String],
        now: i64,
    ) -> Result<SpecRulingApplicationSettle, SpecMergeEmissionError> {
        self.settle_spec_ruling_application_with_reason(
            campaign_id,
            attempt_id,
            expected_phase_epoch,
            document_json,
            applied_sections,
            None,
            now,
        )
    }

    /// Settle the pass atomically. Any unapplied ruling refuses the entire new
    /// document. `fallback` is the historical storage token for failure; callers
    /// must park, never fan out or generate from the old document.
    #[allow(clippy::too_many_arguments)]
    pub fn settle_spec_ruling_application_with_reason(
        &self,
        campaign_id: &str,
        attempt_id: &str,
        expected_phase_epoch: i64,
        document_json: &str,
        applied_sections: &[String],
        not_applied: Option<&str>,
        now: i64,
    ) -> Result<SpecRulingApplicationSettle, SpecMergeEmissionError> {
        self.settle_spec_ruling_application_with_ledger(
            campaign_id,
            attempt_id,
            expected_phase_epoch,
            document_json,
            applied_sections,
            not_applied,
            "{}",
            now,
        )
    }

    /// Commit the application ledger in the same transaction as its document.
    #[allow(clippy::too_many_arguments)]
    pub fn settle_spec_ruling_application_with_ledger(
        &self,
        campaign_id: &str,
        attempt_id: &str,
        expected_phase_epoch: i64,
        document_json: &str,
        applied_sections: &[String],
        not_applied: Option<&str>,
        ledger_json: &str,
        now: i64,
    ) -> Result<SpecRulingApplicationSettle, SpecMergeEmissionError> {
        let not_applied = not_applied
            .map(str::trim)
            .filter(|reason| !reason.is_empty());
        let outcome = if not_applied.is_some() {
            "fallback"
        } else {
            "applied"
        };
        if campaign_id.trim().is_empty() || attempt_id.trim().is_empty() || now < 0 {
            return Err(SpecMergeEmissionError::Invalid(
                "ruling application settle requires a campaign, an attempt, and a timestamp"
                    .to_string(),
            ));
        }
        let sections_json = serde_json::to_string(if not_applied.is_some() {
            &[] as &[String]
        } else {
            applied_sections
        })
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?;
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            if get_ruling_application(&tx, campaign_id)?.is_some() {
                return Ok(SpecRulingApplicationSettle::AlreadyRecorded);
            }
            // The pass runs in round 0 fanout before a refire's first panel, or in
            // round 0 merge before a mint-only refire's single generation leg. Either
            // way the campaign must still be in the attempt's own phase with no other
            // round 0 leg started, so nothing has read the unapplied document yet.
            let still_before_round_zero: bool = tx.query_row(
                "SELECT EXISTS(
                   SELECT 1 FROM campaign c JOIN llm_attempt a ON a.consult_id=c.campaign_id
                   WHERE c.campaign_id=?1 AND a.attempt_id=?4 AND c.phase=a.phase
                     AND c.phase IN ('fanout','merge') AND c.round_cursor=0
                     AND c.phase_epoch=?2
                 )
                 AND NOT EXISTS(SELECT 1 FROM spec_round WHERE campaign_id=?1)
                 AND NOT EXISTS(
                   SELECT 1 FROM llm_attempt
                   WHERE consult_id=?1 AND phase IN ('fanout','merge') AND round=0
                     AND subject_key<>?3
                 )",
                params![
                    campaign_id,
                    expected_phase_epoch,
                    SPEC_RULING_APPLICATION_SUBJECT,
                    attempt_id
                ],
                |row| row.get(0),
            )?;
            if !still_before_round_zero {
                return Ok(SpecRulingApplicationSettle::Lost);
            }
            let settled = tx.execute(
                "UPDATE llm_attempt
                 SET state='replied',result_ref='spec_ruling_application',settled_at=?1,next_action_at=?1
                 WHERE attempt_id=?2 AND consult_id=?3 AND phase IN ('fanout','merge') AND round=0
                   AND subject_key=?4 AND phase_epoch=?5 AND state IN ('sent','canceling')",
                params![
                    now,
                    attempt_id,
                    campaign_id,
                    SPEC_RULING_APPLICATION_SUBJECT,
                    expected_phase_epoch
                ],
            )?;
            if settled != 1 {
                return Ok(SpecRulingApplicationSettle::Lost);
            }
            if not_applied.is_none() {
            tx.execute(
                "UPDATE campaign SET spec_document_json=?1,updated_at=?2
                 WHERE campaign_id=?3 AND phase IN ('fanout','merge') AND round_cursor=0
                   AND phase_epoch=?4",
                params![document_json, now, campaign_id, expected_phase_epoch],
            )?;
            }
            tx.execute(
                "INSERT INTO spec_ruling_application
                  (campaign_id,attempt_id,outcome,applied_sections_json,reason,created_at_ms,ledger_json)
                  VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![campaign_id, attempt_id, outcome, sections_json, not_applied, now, ledger_json],
            )?;
            tx.commit_input()?;
            Ok(SpecRulingApplicationSettle::Applied)
        })
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))
    }

    /// Record a failed application with its reason. Callers hold all later legs. An
    /// existing outcome wins; returns whether this call wrote the row.
    pub fn record_spec_ruling_application_fallback(
        &self,
        campaign_id: &str,
        attempt_id: Option<&str>,
        reason: &str,
        now: i64,
    ) -> Result<bool, SpecMergeEmissionError> {
        if campaign_id.trim().is_empty() || reason.trim().is_empty() || now < 0 {
            return Err(SpecMergeEmissionError::Invalid(
                "ruling application fallback requires a campaign, a reason, and a timestamp"
                    .to_string(),
            ));
        }
        self.with_conn(|connection| {
            connection.execute(
                "INSERT OR IGNORE INTO spec_ruling_application
                 (campaign_id,attempt_id,outcome,applied_sections_json,reason,created_at_ms)
                 VALUES (?1,?2,'fallback','[]',?3,?4)",
                params![campaign_id, attempt_id, reason, now],
            )
        })
        .map(|inserted| inserted == 1)
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))
    }

    /// Store the candidate of a failed ruling application pass because its owner
    /// accepted it as written. The failed outcome row becomes `applied` with the
    /// candidate's ledger, the campaign document becomes the candidate, and the
    /// answered park ask is retired, all in one transaction, so the campaign is
    /// never seen as both applied and still parked. The same round 0 fence as an
    /// aggregator pass applies: the campaign is still in round 0 fanout or merge
    /// at the expected epoch, with no spec round and no round 0 attempt other
    /// than the ruling application pass, so no panel or generation leg has read
    /// the stored document.
    /// Only a recorded failure can be accepted; an applied row reports
    /// `AlreadyRecorded` and a missing row or a moved campaign reports `Lost`.
    #[allow(clippy::too_many_arguments)]
    pub fn accept_spec_ruling_application_candidate(
        &self,
        campaign_id: &str,
        park_ask_id: &str,
        expected_phase_epoch: i64,
        document_json: &str,
        applied_sections: &[String],
        ledger_json: &str,
        now: i64,
    ) -> Result<SpecRulingApplicationSettle, SpecMergeEmissionError> {
        if campaign_id.trim().is_empty() || park_ask_id.trim().is_empty() || now < 0 {
            return Err(SpecMergeEmissionError::Invalid(
                "accepting a ruling application candidate requires a campaign, its park ask, and a timestamp"
                    .to_string(),
            ));
        }
        let sections_json = serde_json::to_string(applied_sections)
            .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?;
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            match get_ruling_application(&tx, campaign_id)? {
                None => return Ok(SpecRulingApplicationSettle::Lost),
                Some(record) if record.outcome != "fallback" => {
                    return Ok(SpecRulingApplicationSettle::AlreadyRecorded);
                }
                Some(_) => {}
            }
            let still_before_round_zero: bool = tx.query_row(
                "SELECT EXISTS(
                   SELECT 1 FROM campaign c JOIN consult q ON q.consult_id=c.campaign_id
                   WHERE c.campaign_id=?1 AND c.phase=q.phase AND c.phase IN ('fanout','merge')
                     AND q.round=0 AND c.round_cursor=0 AND c.phase_epoch=?2 AND q.phase_epoch=?2
                 )
                 AND NOT EXISTS(SELECT 1 FROM spec_round WHERE campaign_id=?1)
                 AND NOT EXISTS(
                   SELECT 1 FROM llm_attempt
                   WHERE consult_id=?1 AND phase IN ('fanout','merge') AND round=0
                     AND subject_key<>?3
                 )",
                params![
                    campaign_id,
                    expected_phase_epoch,
                    SPEC_RULING_APPLICATION_SUBJECT
                ],
                |row| row.get(0),
            )?;
            if !still_before_round_zero {
                return Ok(SpecRulingApplicationSettle::Lost);
            }
            tx.execute(
                "UPDATE campaign SET spec_document_json=?2,updated_at=?3 WHERE campaign_id=?1",
                params![campaign_id, document_json, now],
            )?;
            tx.execute(
                "UPDATE spec_ruling_application
                 SET outcome='applied',applied_sections_json=?2,reason=NULL,ledger_json=?3
                 WHERE campaign_id=?1 AND outcome='fallback'",
                params![campaign_id, sections_json, ledger_json],
            )?;
            // An open ruling-application park ask marks the campaign owner-parked
            // for as long as it is in fanout or merge, which it still is here.
            tx.execute(
                "UPDATE ask_requests SET canceled_at=?1,
                    resolution_at=MAX(?1, COALESCE(answered_at, 0), COALESCE(auto_proceeded_at, 0))
                 WHERE request_id=?2 AND canceled_at IS NULL",
                params![now, park_ask_id],
            )?;
            tx.commit_input()?;
            Ok(SpecRulingApplicationSettle::Applied)
        })
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))
    }

    pub fn settle_spec_mechanical_ruling_application_with_ledger(
        &self,
        campaign_id: &str,
        expected_phase_epoch: i64,
        document_json: &str,
        applied_sections: &[String],
        ledger_json: &str,
        now: i64,
    ) -> Result<SpecRulingApplicationSettle, SpecMergeEmissionError> {
        if campaign_id.trim().is_empty() || now < 0 {
            return Err(SpecMergeEmissionError::Invalid(
                "mechanical ruling application requires a campaign and a timestamp".to_string(),
            ));
        }
        let sections_json = serde_json::to_string(applied_sections)
            .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))?;
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            if get_ruling_application(&tx, campaign_id)?.is_some() {
                return Ok(SpecRulingApplicationSettle::AlreadyRecorded);
            }
            let eligible: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM campaign c JOIN consult q ON q.consult_id=c.campaign_id
                  WHERE c.campaign_id=?1 AND c.phase=q.phase AND c.phase IN ('fanout','merge')
                    AND q.round=0 AND c.round_cursor=0 AND c.phase_epoch=?2 AND q.phase_epoch=?2)
                 AND NOT EXISTS(SELECT 1 FROM spec_round WHERE campaign_id=?1)
                 AND NOT EXISTS(SELECT 1 FROM llm_attempt WHERE consult_id=?1
                   AND phase IN ('fanout','merge') AND round=0)",
                params![campaign_id, expected_phase_epoch], |row| row.get(0),
            )?;
            if !eligible {
                return Ok(SpecRulingApplicationSettle::Lost);
            }
            tx.execute(
                "UPDATE campaign SET spec_document_json=?2,updated_at=?3 WHERE campaign_id=?1",
                params![campaign_id, document_json, now],
            )?;
            tx.execute(
                "INSERT INTO spec_ruling_application
                 (campaign_id,attempt_id,outcome,applied_sections_json,reason,created_at_ms,ledger_json)
                 VALUES (?1,NULL,'applied',?2,NULL,?3,?4)",
                params![campaign_id, sections_json, now, ledger_json],
            )?;
            tx.commit_input()?;
            Ok(SpecRulingApplicationSettle::Applied)
        })
        .map_err(|error| SpecMergeEmissionError::Store(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use prefrontal_core::consult::evidence::payload_digest;
    use prefrontal_core::consult::store::ConsultStore;
    use prefrontal_core::consult::transitions::AttemptTrigger;
    use prefrontal_core::consult::types::{
        ConsultPhase, CreateConsultInput, FenceOutcome, PrepareLlmAttemptInput,
    };

    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    fn path(name: &str) -> PathBuf {
        crate::scratch_root().join(format!(
            "prefrontal-spec-merge-emission-{name}-{}-{:?}.db",
            std::process::id(),
            std::thread::current().id()
        ))
    }

    fn seed_sent_merge(store: &AlfonsoCoreStore, attempt_id: &str, budget: usize) {
        let consult_id = format!("ct-{attempt_id}");
        {
            let input = &CreateConsultInput {
                consult_id: consult_id.clone(),
                caller_kind: "primary".to_string(),
                caller_session: Some("owner".to_string()),
                caller_directory: "/project".to_string(),
                prompt_json: "{}".to_string(),
                panel_context: None,
                resolved_scope_json: "{}".to_string(),
                roster_json: "[]".to_string(),
                selection_mode: "roster".to_string(),
                effective_config_json: None,
                available_models_json: "[]".to_string(),
                exclude_route_keys_json: "[]".to_string(),
                subscription_keys_json: "[]".to_string(),
                caller_provider_id: "provider".to_string(),
                evidence_head_sha: String::new(),
                evidence_ref: None,
                evidence_includes_json: "[]".into(),
                spec_draft_snapshot: None,
            };
            store.create_consult_with_project_identity(
                input,
                &crate::ProjectIdentitySnapshot::new(
                    input.caller_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                1,
            )
        }
        .unwrap();
        store
            .with_conn(|connection| {
                connection.execute(
                    "UPDATE consult
                     SET consult_kind='spec',phase='merge',round=0
                     WHERE consult_id=?1",
                    params![consult_id],
                )?;
                Ok(())
            })
            .unwrap();
        let payload = "{}".to_string();
        store
            .prepare_llm_attempt(
                &PrepareLlmAttemptInput {
                    attempt_id: attempt_id.to_string(),
                    consult_id,
                    phase: ConsultPhase::Merge,
                    round: 0,
                    subject_key: "spec-aggregator".to_string(),
                    attempt_n: 1,
                    input_evidence_watermark: 0,
                    send_payload_json: payload.clone(),
                    payload_digest: payload_digest(&payload).unwrap(),
                    registry_context_json: None,
                    session_id: format!("session-{attempt_id}"),
                    send_id: format!("send-{attempt_id}"),
                    next_action_at: 10,
                },
                2,
            )
            .unwrap();
        store
            .authorize_spec_merge_attempt(
                attempt_id,
                &["design".to_string(), "interfaces".to_string()],
                budget,
            )
            .unwrap();
        assert!(matches!(
            store
                .transition_llm_attempt(attempt_id, AttemptTrigger::SendAcknowledged, 3)
                .unwrap(),
            FenceOutcome::Applied(_)
        ));
    }

    #[test]
    fn durable_emissions_reopen_replay_and_name_terminal_attempt_state() {
        let database = path("restart");
        let _ = std::fs::remove_file(&database);
        let descriptor = dev_descriptor("spec-merge-emission-test", database.to_string_lossy());
        let store = open_migrated_for_tests(&descriptor).unwrap();
        seed_sent_merge(&store, "attempt-restart", 8);
        assert_eq!(
            store
                .record_spec_merge_emission(
                    "attempt-restart",
                    "tool-1",
                    "design",
                    "durable design",
                    4,
                )
                .unwrap(),
            1
        );
        drop(store);

        let store = AlfonsoCoreStore::open(&descriptor).unwrap();
        assert_eq!(
            store
                .record_spec_merge_emission(
                    "attempt-restart",
                    "tool-1",
                    "design",
                    "durable design",
                    5,
                )
                .unwrap(),
            1
        );
        assert_eq!(
            store
                .record_spec_merge_emission(
                    "attempt-restart",
                    "tool-2",
                    "interfaces",
                    "durable interfaces",
                    6,
                )
                .unwrap(),
            2
        );
        let emissions = store.list_spec_merge_emissions("attempt-restart").unwrap();
        assert_eq!(emissions.len(), 2, "the replay must not append another row");
        assert_eq!(emissions[0].body, "durable design");
        assert_eq!(emissions[1].body, "durable interfaces");
        for (section, body) in [("design", "different body"), ("Design", "durable design")] {
            assert_eq!(
                store.record_spec_merge_emission("attempt-restart", "tool-1", section, body, 6),
                Err(SpecMergeEmissionError::DuplicateMismatch {
                    attempt_id: "attempt-restart".into(),
                    tool_call_id: "tool-1".into(),
                })
            );
        }

        store
            .with_conn(|connection| {
                connection.execute(
                    "UPDATE llm_attempt SET state='failed',settled_at=7 WHERE attempt_id=?1",
                    params!["attempt-restart"],
                )?;
                Ok(())
            })
            .unwrap();
        let error = store
            .record_spec_merge_emission("attempt-restart", "tool-3", "design", "too late", 8)
            .unwrap_err();
        assert_eq!(
            error,
            SpecMergeEmissionError::AttemptNotActive {
                attempt_id: "attempt-restart".to_string(),
                state: "failed".to_string(),
            }
        );
        let _ = std::fs::remove_file(database);
    }

    #[test]
    fn repeating_an_earlier_body_at_the_budget_still_appends_after_reopen() {
        let scratch = ScratchDir::new("spec-emission-duplicates");
        let descriptor = dev_descriptor("duplicates", scratch.join("store.db").to_string_lossy());
        let store = open_migrated_for_tests(&descriptor).unwrap();
        seed_sent_merge(&store, "attempt", 2);
        let emit = |store: &AlfonsoCoreStore, call, section, body| {
            store.record_spec_merge_emission("attempt", call, section, body, 4)
        };
        assert_eq!(emit(&store, "one", "design", "A").unwrap(), 1);
        assert_eq!(emit(&store, "two", "design", "B").unwrap(), 2);
        drop(store);

        let store = AlfonsoCoreStore::open(&descriptor).unwrap();
        assert_eq!(emit(&store, "three", " design ", "A").unwrap(), 2);
        assert_eq!(emit(&store, "one", "design", "A").unwrap(), 2);
        for (section, body) in [("Design", "A"), ("interfaces", "A"), ("design", "A ")] {
            assert_eq!(
                emit(&store, "four", section, body),
                Err(SpecMergeEmissionError::BudgetExceeded {
                    attempted: 3,
                    budget: 2
                })
            );
        }
        assert_eq!(emit(&store, "four", "design", "A").unwrap(), 2);
        let emissions = store.list_spec_merge_emissions("attempt").unwrap();
        assert_eq!(
            emissions
                .iter()
                .map(|row| (row.seq, row.tool_call_id.as_str(), row.body.as_str()))
                .collect::<Vec<_>>(),
            [
                (0, "one", "A"),
                (1, "two", "B"),
                (2, "three", "A"),
                (3, "four", "A")
            ],
        );
    }

    #[test]
    fn append_and_exists_do_not_materialize_previous_bodies() {
        let scratch = ScratchDir::new("spec-emission-body-reads");
        let descriptor = dev_descriptor("body-reads", scratch.join("store.db").to_string_lossy());
        let store = open_migrated_for_tests(&descriptor).unwrap();
        seed_sent_merge(&store, "attempt", 8);
        assert!(!store.has_spec_merge_emissions("attempt").unwrap());
        let record = |id, section, body| {
            store
                .record_spec_merge_emission("attempt", id, section, body, 4)
                .unwrap()
        };
        assert_eq!(record("one", "design", "old design"), 1);
        assert_eq!(record("two", "interfaces", "unrelated"), 2);
        MATERIALIZED_BODY_BYTES.set(0);
        assert_eq!(record("one", "design", "old design"), 2);
        assert_eq!(MATERIALIZED_BODY_BYTES.replace(0), "old design".len());
        assert_eq!(record("three", "design", "new design"), 3);
        assert_eq!(MATERIALIZED_BODY_BYTES.get(), 0);

        let writers = store.writer_access_call_count();
        assert!(store.has_spec_merge_emissions("attempt").unwrap());
        assert!(!store.has_spec_merge_emissions("another-attempt").unwrap());
        assert_eq!(MATERIALIZED_BODY_BYTES.get(), 0);
        assert_eq!(store.writer_access_call_count(), writers);

        assert_eq!(store.list_spec_merge_emissions("attempt").unwrap().len(), 3);
        assert_eq!(
            MATERIALIZED_BODY_BYTES.get(),
            "old designunrelatednew design".len()
        );
    }

    #[test]
    fn a_digest_hit_does_not_make_unequal_bodies_duplicates() {
        let scratch = ScratchDir::new("spec-emission-digest-hit");
        let descriptor = dev_descriptor("digest-hit", scratch.join("store.db").to_string_lossy());
        let store = open_migrated_for_tests(&descriptor).unwrap();
        seed_sent_merge(&store, "attempt", 1);
        store
            .record_spec_merge_emission("attempt", "one", "design", "first", 4)
            .unwrap();
        store
            .with_conn(|conn| {
                // Put unequal content in the same digest bucket without relying on
                // finding a real SHA-256 collision.
                conn.execute(
                    "UPDATE spec_merge_content_identity SET body_sha256=?1",
                    [body_sha256(b"different").as_slice()],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            store.record_spec_merge_emission("attempt", "two", "design", "different", 5),
            Err(SpecMergeEmissionError::BudgetExceeded {
                attempted: 2,
                budget: 1
            })
        );
    }
}
