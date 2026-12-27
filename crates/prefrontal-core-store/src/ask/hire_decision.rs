use prefrontal_core::causes::phrases::Text;
use serde_json::Value;

use crate::hire_request::{HireReply, CATALOG_HIRE_RECOVERY_PENDING, REVIEW_CHANGED};

use super::answer::persist_answer_conn;
use super::*;

mod catalog;
pub(super) use catalog::{catalog_answer_conn, catalog_answer_matches};
pub use catalog::{validate_catalog_hire_selections, CatalogHireSelections};

pub(crate) const PENDING_HIRE_RETIRE_CLEANUP: &str = "SELECT ask_id FROM hire_decisions
    INDEXED BY hire_decisions_cleanup WHERE retire_cleanup_pending=1 AND agent_id=?1";

pub(crate) fn has_hire_retire_cleanup(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(&format!("SELECT EXISTS({PENDING_HIRE_RETIRE_CLEANUP})"))?
        .query_row([agent], |row| row.get(0))
}

pub(super) fn validate_answer(
    answer: &str,
    edited_request_key: Option<&str>,
) -> rusqlite::Result<()> {
    let valid = match edited_request_key {
        None => matches!(answer, "Approve" | "Decline"),
        Some(_) => answer == "approved_with_changes",
    };
    if !valid {
        return Err(refuse(AskRefusal::new(
            "invalid_hire_decision_answer",
            "A hire decision is answered Approve or Decline. approved_with_changes comes only from the person's edited hire.",
        )));
    }
    Ok(())
}

pub(super) fn record_answer_conn(
    connection: &Connection,
    id: &str,
    answer: &str,
    answered_at: i64,
    edited_request_key: Option<&str>,
    reply: Option<&str>,
) -> rusqlite::Result<()> {
    let changed = connection.execute(
        "UPDATE hire_decisions SET decision=?2, next_at=?3, edited_request_key=?4, reply=?5
         WHERE ask_id=?1 AND decision IS NULL",
        params![id, answer, answered_at, edited_request_key, reply],
    )?;
    if changed != 1 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    Ok(())
}

/// Why a reply on an answer was refused; the app shows it beside the reply box.
pub const DECLINE_REPLY_REFUSAL: &str = "A reply goes only with answer \"Decline\" on a hire proposal, as plain text of up to 2,000 characters, without photos, form answers or a review round.";

pub(super) fn validate_reply<'a>(
    conn: &Connection,
    id: &str,
    answer: &str,
    reply: &'a str,
) -> rusqlite::Result<Option<&'a str>> {
    let is_hire_decision = conn
        .query_row(
            "SELECT purpose='hire_decision' FROM ask_requests WHERE request_id=?1",
            [id],
            |row| row.get::<_, bool>(0),
        )
        .optional()?;
    let reply = reply.trim();
    if answer != "Decline" || is_hire_decision == Some(false) || reply.chars().count() > 2_000 {
        return Err(refuse(AskRefusal::new(
            "invalid_params",
            DECLINE_REPLY_REFUSAL,
        )));
    }
    Ok((!reply.is_empty()).then_some(reply))
}

pub(super) fn reply_conn(conn: &Connection, id: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT reply FROM hire_decisions WHERE ask_id=?1",
        [id],
        |row| row.get(0),
    )
}

pub(crate) fn accept_edited_hire_ask_conn(
    conn: &Connection,
    id: &str,
    answered_at: i64,
    operator: &str,
    key: &str,
) -> rusqlite::Result<bool> {
    if !edited_hire_proposal_open_conn(conn, id)? {
        return Ok(false);
    }
    Ok(matches!(
        persist_answer_conn(
            conn,
            id,
            "approved_with_changes",
            answered_at,
            Some(operator),
            Some(key),
            None,
        )?,
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ))
}

fn edited_hire_proposal_open_conn(conn: &Connection, id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM hire_decisions d JOIN ask_requests a
           ON a.request_id=d.ask_id WHERE d.ask_id=?1 AND d.decision IS NULL
             AND json_extract(d.action_json, '$.action')='hire'
             AND a.purpose='hire_decision' AND a.answered_at IS NULL
             AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL AND a.resolution IS NULL)",
        [id],
        |r| r.get::<_, bool>(0),
    )
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum HireDecisionAction {
    Hire { params: serde_json::Value },
    Retire { agent_id: String },
}

#[derive(serde::Serialize, serde::Deserialize)]
struct FrozenAction {
    #[serde(flatten)]
    action: HireDecisionAction,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    /// Display names for `params.configuration`, by entry index. Kept outside
    /// `params` so approval and `agent.hire` never compare or run them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    configuration_titles: Option<Vec<Option<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    words: Option<HireAskWords>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct HireAskWords {
    pub question: Text,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<Text>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub why_it_matters: Option<Text>,
}

impl HireAskWords {
    fn checked(mut self) -> Option<Self> {
        self.question.check().ok()?;
        self.context = self.context.filter(|text| text.check().is_ok());
        self.why_it_matters = self.why_it_matters.filter(|text| text.check().is_ok());
        Some(self)
    }
}

pub(super) struct WireProposal {
    pub decision: Value,
    pub words: Option<HireAskWords>,
}

pub(super) fn wire_proposals(
    conn: &Connection,
    requests: &[AskRequest],
    include_titles: bool,
) -> rusqlite::Result<std::collections::HashMap<String, WireProposal>> {
    let ids: Vec<_> = requests
        .iter()
        .filter(|ask| ask.purpose == AskPurpose::HireDecision)
        .map(|ask| &ask.request_id)
        .collect();
    if ids.is_empty() {
        return Ok(Default::default());
    }
    let ids = serde_json::to_string(&ids).map_err(json_err)?;
    let mut statement = conn.prepare(
        "SELECT ask_id, action_json, agent_id, reply FROM hire_decisions
         WHERE ask_id IN (SELECT value FROM json_each(?1))",
    )?;
    let rows = statement.query_map([ids], |row| {
        let raw: String = row.get(1)?;
        let FrozenAction {
            action,
            name,
            configuration_titles,
            words,
        } = serde_json::from_str(&raw).map_err(json_err)?;
        let mut projection = match action {
            HireDecisionAction::Hire { params } => {
                let mut proposal = serde_json::Map::new();
                proposal.insert("action".into(), "hire".into());
                for key in [
                    "name",
                    "tag",
                    "placement",
                    "persona",
                    "purpose",
                    "harness",
                    "model",
                ] {
                    proposal.insert(key.into(), params[key].clone());
                }
                for key in ["configuration", "persona_digest", "start_folder"] {
                    if let Some(value) = params.get(key) {
                        proposal.insert(key.into(), value.clone());
                    }
                }
                if include_titles {
                    if let (Some(titles), Some(changes)) = (
                        configuration_titles.as_ref(),
                        proposal
                            .get_mut("configuration")
                            .and_then(Value::as_array_mut),
                    ) {
                        for (change, title) in changes.iter_mut().zip(titles.iter()) {
                            let Some(title) = title.as_deref().filter(|title| !title.is_empty())
                            else {
                                continue;
                            };
                            if let Some(object) = change.as_object_mut() {
                                object.insert("title".into(), title.into());
                            }
                        }
                    }
                }
                if let Some(picks) = params.pointer("/catalog_review/picks") {
                    proposal.insert("picks".into(), picks.clone());
                }
                if let Some(agent) = row.get::<_, Option<String>>(2)? {
                    proposal.insert("resultAgentId".into(), agent.into());
                }
                serde_json::Value::Object(proposal)
            }
            HireDecisionAction::Retire { agent_id } => {
                let mut proposal = serde_json::json!({"action":"retire", "agentId":agent_id});
                if let Some(name) = name {
                    proposal["name"] = name.into();
                }
                proposal
            }
        };
        if let Some(reply) = row.get::<_, Option<String>>(3)? {
            projection["reply"] = reply.into();
        }
        Ok((
            row.get(0)?,
            WireProposal {
                decision: projection,
                words,
            },
        ))
    })?;
    rows.collect()
}

#[derive(Debug, Clone)]
pub struct HireDecision {
    pub ask_id: String,
    pub proposer: String,
    pub action: HireDecisionAction,
    pub decision: String,
    pub edited_request_key: Option<String>,
    pub attempts: u32,
    pub last_code: Option<String>,
    pub agent_id: Option<String>,
    pub retire_read_only: bool,
    reply: Option<String>,
}

impl HireDecision {
    pub fn request_key(&self) -> String {
        format!("hire-ask:{}", self.ask_id)
    }
}

const HIRE_DECISION_FIELDS: &str = "d.ask_id,d.proposer,d.action_json,d.decision,
    d.edited_request_key,d.attempts,d.last_code,d.agent_id,d.retire_read_only,d.reply";
const DRIVABLE_HIRE_DECISIONS: &str =
    "FROM hire_decisions d JOIN ask_requests a ON a.request_id=d.ask_id
    WHERE d.outcome IS NULL AND d.decision IN ('Approve','Decline')
      AND a.purpose='hire_decision' AND a.answer=d.decision
      AND a.answered_at IS NOT NULL AND a.canceled_at IS NULL";
const RECORDED_EDIT: &str = "d.edited_request_key IS NOT NULL
    AND d.decision='approved_with_changes' AND a.purpose='hire_decision'
    AND a.answer=d.decision AND a.answered_at IS NOT NULL AND a.canceled_at IS NULL";

fn drivable_edited_local_hires() -> String {
    format!(
        "FROM hire_decisions d JOIN ask_requests a ON a.request_id=d.ask_id
         JOIN hire_requests h ON h.request_key=d.edited_request_key
         WHERE d.outcome IS NULL AND {RECORDED_EDIT}
           AND h.state IN ('pending','failed')
           AND NOT EXISTS (SELECT 1 WHERE {CATALOG_HIRE_RECOVERY_PENDING})"
    )
}

fn not_owned_by_catalog_recovery() -> String {
    // The catalog recovery loop owns these retries. Don't schedule them as
    // approval decisions or let them fill the approval query's limited batch.
    format!(
        "AND NOT EXISTS (SELECT 1 FROM hire_requests h
             WHERE d.decision='Approve' AND h.request_key='hire-ask:'||d.ask_id
               AND {CATALOG_HIRE_RECOVERY_PENDING})"
    )
}

const RECORDED_APPROVE: &str = "d.decision='Approve' AND a.purpose='hire_decision'
    AND a.answer='Approve' AND a.answered_at IS NOT NULL AND a.canceled_at IS NULL";
pub const HIRE_DECISION_MAX_ATTEMPTS: u32 = 10;
const HIRE_DECISION_INITIAL_RETRY_MS: i64 = 30_000;
const HIRE_DECISION_MAX_RETRY_MS: i64 = 3_600_000;

fn hire_decision_row(r: &Row<'_>) -> rusqlite::Result<HireDecision> {
    let action: String = r.get(2)?;
    Ok(HireDecision {
        ask_id: r.get(0)?,
        proposer: r.get(1)?,
        action: serde_json::from_str(&action).map_err(json_err)?,
        decision: r.get(3)?,
        edited_request_key: r.get(4)?,
        attempts: r.get(5)?,
        last_code: r.get(6)?,
        agent_id: r.get(7)?,
        retire_read_only: r.get(8)?,
        reply: r.get(9)?,
    })
}

pub(crate) fn active_approved_hire_in(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Option<HireDecision>> {
    conn.query_row(
        &format!(
            "SELECT {HIRE_DECISION_FIELDS} FROM hire_decisions d JOIN ask_requests a
             ON a.request_id=d.ask_id WHERE d.ask_id=?1 AND {RECORDED_APPROVE}
             AND (d.outcome IS NULL OR EXISTS (SELECT 1 FROM hire_requests h
                 WHERE h.request_key='hire-ask:'||d.ask_id AND {CATALOG_HIRE_RECOVERY_PENDING}))"
        ),
        [id],
        hire_decision_row,
    )
    .optional()
}

pub(crate) fn active_edited_hire_in(
    conn: &Connection,
    key: &str,
) -> rusqlite::Result<Option<HireDecision>> {
    conn.query_row(
        &format!(
            "SELECT {HIRE_DECISION_FIELDS} FROM hire_decisions d JOIN ask_requests a
             ON a.request_id=d.ask_id WHERE d.edited_request_key=?1
             AND d.outcome IS NULL AND {RECORDED_EDIT}"
        ),
        [key],
        hire_decision_row,
    )
    .optional()
}

pub(crate) fn approval_runner_goes_on_sql() -> String {
    format!(
        "SELECT EXISTS(SELECT 1 {DRIVABLE_HIRE_DECISIONS} {} AND d.ask_id=?2 AND d.attempts<?3)
             OR EXISTS(SELECT 1 {} AND d.edited_request_key=?1 AND d.attempts<?3)",
        not_owned_by_catalog_recovery(),
        drivable_edited_local_hires(),
    )
}

/// Whether the approval runner still selects the decision behind the hire
/// `key`, and the decision has an attempt left.
pub(crate) fn approval_runner_goes_on(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(&approval_runner_goes_on_sql())?
        .query_row(
            params![
                key,
                key.strip_prefix("hire-ask:"),
                HIRE_DECISION_MAX_ATTEMPTS
            ],
            |row| row.get(0),
        )
}

pub(crate) fn hire_proposal_placement_allowed_conn(
    conn: &Connection,
    proposer: &str,
    project: &str,
) -> rusqlite::Result<bool> {
    let workspace = crate::agent_identity_replica::placement_workspace_sql("head");
    conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM agent p JOIN agent head ON head.project_id=?2
           WHERE p.agent_id=?1 AND p.terminal_reason IS NULL
             AND head.role='head' AND head.terminal_reason IS NULL
             AND (p.agent_id=head.agent_id OR (p.role='workspace_head' AND p.project_id IS NULL
                AND p.workspace_id=({workspace}))))"
        ),
        params![proposer, project],
        |r| r.get(0),
    )
}

pub(crate) fn hire_action_placement_allowed_conn(
    conn: &Connection,
    proposer: &str,
    params: &Value,
) -> rusqlite::Result<bool> {
    let placement = &params["placement"];
    let Some(fields) = placement.as_object() else {
        return Ok(false);
    };
    if let Some(project) = placement["project_id"]
        .as_str()
        .filter(|_| fields.len() == 2 && placement["hire"] == true)
    {
        return hire_proposal_placement_allowed_conn(conn, proposer, project);
    }
    if fields.len() == 3
        && placement["role"] == "workspace_head"
        && placement["reports_to"] == proposer
    {
        if let Some(workspace) = placement["workspace_id"].as_str() {
            return Ok(
                crate::workspace_read::workspace_head_workspace_in(conn, proposer)?.as_deref()
                    == Some(workspace),
            );
        }
    }
    Ok(false)
}

impl AlfonsoCoreStore {
    pub fn open_edited_hire_params(
        &self,
        id: &str,
    ) -> Result<Option<serde_json::Value>, crate::CoreStoreError> {
        self.with_read(|conn| {
            if !edited_hire_proposal_open_conn(conn, id)? {
                return Ok(None);
            }
            conn.query_row(
                "SELECT json_extract(action_json,'$.params') FROM hire_decisions WHERE ask_id=?1",
                [id],
                |row| serde_json::from_str(&row.get::<_, String>(0)?).map_err(json_err),
            )
            .optional()
        })
    }

    pub fn hire_tool_allowed(&self, agent: &str) -> Result<bool, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=?1 AND a.terminal_reason IS NULL
                 AND a.role IN ('head', 'workspace_head'))",
                [agent],
                |r| r.get(0),
            )
        })
    }

    pub fn hire_proposal_placement_allowed(
        &self,
        proposer: &str,
        project: &str,
    ) -> Result<bool, crate::CoreStoreError> {
        self.with_read(|conn| hire_proposal_placement_allowed_conn(conn, proposer, project))
    }

    pub fn hire_action_placement_allowed(
        &self,
        proposer: &str,
        params: &Value,
    ) -> Result<bool, crate::CoreStoreError> {
        self.with_read(|conn| hire_action_placement_allowed_conn(conn, proposer, params))
    }

    pub fn record_hire_decision(
        &self,
        proposer: &str,
        input: &RecordAskInput,
        action: &HireDecisionAction,
    ) -> Result<Result<AskRequest, &'static str>, AskStoreError> {
        self.record_hire_decision_with_artifact(proposer, input, action, None, None, None)
    }

    pub fn record_hire_decision_with_artifact(
        &self,
        proposer: &str,
        input: &RecordAskInput,
        action: &HireDecisionAction,
        artifact: Option<(&str, &str)>,
        configuration_titles: Option<Vec<Option<String>>>,
        words: Option<HireAskWords>,
    ) -> Result<Result<AskRequest, &'static str>, AskStoreError> {
        let configuration_titles =
            configuration_titles.filter(|titles| titles.iter().any(Option::is_some));
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let name = match action {
                HireDecisionAction::Hire { params } => {
                    if !hire_action_placement_allowed_conn(&tx, proposer, params)? {
                        return Ok(Err("placement_not_allowed"));
                    }
                    None
                }
                HireDecisionAction::Retire { agent_id } => {
                    if !self.is_agent_identity_cut() {
                        return Ok(Err("not_supervisor"));
                    }
                    let name = tx.query_row(
                        "SELECT name FROM agent_identity_replica_agent WHERE agent_id=?1 AND supervisor_agent_id=?2
                         AND role='hiree' AND terminal_reason IS NULL",
                        params![agent_id, proposer], |r| r.get(0),
                    ).optional()?;
                    let Some(name) = name else {
                        return Ok(Err("not_supervisor"));
                    };
                    Some(name)
                }
            };
            let ask = record_ask_conn_with_purpose_and_attachments(&tx, AskPurpose::HireDecision, input, &[])?;
            if let Some((id, sha256)) = artifact {
                let matches: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM artifact f JOIN artifact_blob b USING (digest)
                     WHERE f.artifact_id=?1 AND b.sha256=?2 AND f.sealed=1 AND f.mime='text/markdown')",
                    params![id, sha256], |r| r.get(0),
                )?;
                if !matches {
                    return Ok(Err("hire_persona_attachment_mismatch"));
                }
                super::insert_ask_artifacts_conn(&tx, &ask.request_id, &[id.into()])?;
            }
            tx.execute("UPDATE ask_requests SET head_agent_id=?2, asker_agent_id=?2 WHERE request_id=?1",
                params![ask.request_id, proposer])?;
            let frozen = FrozenAction {
                action: action.clone(),
                name,
                configuration_titles,
                words: words.and_then(HireAskWords::checked),
            };
            tx.execute("INSERT INTO hire_decisions(ask_id,proposer,action_json) VALUES(?1,?2,?3)",
                 params![ask.request_id, proposer, serde_json::to_string(&frozen).map_err(json_err)?])?;
            tx.commit()?;
            Ok(Ok(ask))
        }).map_err(err)
    }

    pub fn hire_persona_attachment_matches(
        &self,
        ask: &str,
        sha256: &str,
    ) -> Result<bool, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_artifact a JOIN artifact f USING (artifact_id)
             JOIN artifact_blob b USING (digest)
             WHERE a.request_id=?1 AND b.sha256=?2 AND f.sealed=1 AND f.mime='text/markdown')",
                params![ask, sha256],
                |r| r.get(0),
            )
        })
    }

    pub fn hire_ask_proposer(&self, ask: &str) -> Result<Option<String>, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT proposer FROM hire_decisions WHERE ask_id=?1 AND json_extract(action_json,'$.action')='hire'",
                [ask],
                |row| row.get(0),
            ).optional()
        })
    }

    pub fn active_approved_hire(
        &self,
        id: &str,
    ) -> Result<Option<HireDecision>, crate::CoreStoreError> {
        self.with_read(|conn| active_approved_hire_in(conn, id))
    }

    pub fn active_edited_hire(
        &self,
        key: &str,
    ) -> Result<Option<HireDecision>, crate::CoreStoreError> {
        self.with_read(|conn| active_edited_hire_in(conn, key))
    }

    pub fn pending_hire_replacements(
        &self,
    ) -> Result<Vec<(HireDecision, String)>, crate::CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare(&format!(
                "SELECT {HIRE_DECISION_FIELDS}
                FROM hire_decisions d JOIN ask_requests a ON a.request_id=d.ask_id
                JOIN catalog_hire_replacement r ON r.original_ask_id=d.ask_id
                WHERE r.replacement_ask_id IS NULL ORDER BY d.ask_id"
            ))?;
            let decisions = query
                .query_map([], hire_decision_row)?
                .collect::<Result<Vec<_>, _>>()?;
            decisions
                .into_iter()
                .map(|decision| {
                    let session = conn.query_row(
                        "SELECT asker_session_id FROM ask_requests WHERE request_id=?1",
                        [&decision.ask_id],
                        |r| r.get(0),
                    )?;
                    Ok((decision, session))
                })
                .collect()
        })
    }

    pub fn file_hire_replacement(
        &self,
        decision: &HireDecision,
        input: &RecordAskInput,
        params: Value,
        words: HireAskWords,
    ) -> Result<(), AskStoreError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let due: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM catalog_hire_replacement WHERE original_ask_id=?1 AND replacement_ask_id IS NULL)", [&decision.ask_id], |r| r.get(0))?;
            if !due { return Ok(()); }
            if !hire_action_placement_allowed_conn(&tx, &decision.proposer, &params)? {
                tx.execute("DELETE FROM catalog_hire_replacement WHERE original_ask_id=?1", [&decision.ask_id])?;
                return Ok(tx.commit()?);
            }
            let ask = record_ask_conn_with_purpose_and_attachments(&tx, AskPurpose::HireDecision, input, &[])?;
            tx.execute("UPDATE ask_requests SET head_agent_id=?2, asker_agent_id=?2 WHERE request_id=?1",
                params![ask.request_id, decision.proposer])?;
            let frozen = FrozenAction {
                action: HireDecisionAction::Hire { params },
                name: None,
                configuration_titles: None,
                words: words.checked(),
            };
            tx.execute("INSERT INTO hire_decisions(ask_id,proposer,action_json) VALUES(?1,?2,?3)",
                params![ask.request_id, decision.proposer, serde_json::to_string(&frozen).map_err(json_err)?])?;
            tx.execute("UPDATE catalog_hire_replacement SET replacement_ask_id=?2 WHERE original_ask_id=?1",
                params![decision.ask_id, ask.request_id])?;
            Ok(tx.commit()?)
        }).map_err(err)
    }

    pub fn discard_hire_replacement(&self, ask_id: &str) -> Result<(), crate::CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM catalog_hire_replacement WHERE original_ask_id=?1 AND replacement_ask_id IS NULL",
                [ask_id],
            )?;
            Ok(())
        })
    }

    pub fn due_hire_decisions(&self, now: i64) -> Result<Vec<HireDecision>, crate::CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(&format!(
                "SELECT {HIRE_DECISION_FIELDS},d.next_at {DRIVABLE_HIRE_DECISIONS} {} AND d.next_at <= ?1
                 UNION ALL
                 SELECT {HIRE_DECISION_FIELDS},d.next_at {} AND d.next_at <= ?1
                 ORDER BY next_at,ask_id LIMIT 32",
                not_owned_by_catalog_recovery(),
                drivable_edited_local_hires(),
            ))?;
            let rows = query.query_map([now], hire_decision_row)?;
            rows.collect()
        })
    }

    /// Next eligible deadline strictly after the last drain's cutoff. Work
    /// that was already due is retried on a commit or the runner's safety pass.
    pub fn next_hire_decision_at(&self, cutoff: i64) -> Result<Option<i64>, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT d.next_at {DRIVABLE_HIRE_DECISIONS} {} AND d.next_at > ?1
                 UNION ALL
                 SELECT d.next_at {} AND d.next_at > ?1
                 ORDER BY next_at LIMIT 1",
                not_owned_by_catalog_recovery(),
                drivable_edited_local_hires(),
            ))?
            .query_row([cutoff], |row| row.get(0))
            .optional()
        })
    }

    pub fn count_initial_edited_hire_attempt(&self, id: &str) -> Result<(), crate::CoreStoreError> {
        self.with_conn(|conn| {
            // The app performed the first attempt; its recorded failure starts the retry clock.
            conn.execute(
                "UPDATE hire_decisions AS d SET attempts=1, next_at=h.updated_at_ms+?2,
                   last_code=json_extract(h.reply_json,'$.code'), agent_id=h.agent_id
                 FROM hire_requests h WHERE d.ask_id=?1 AND d.attempts=0 AND d.outcome IS NULL
                   AND d.edited_request_key=h.request_key AND h.state='failed'",
                params![id, HIRE_DECISION_INITIAL_RETRY_MS],
            )?;
            Ok(())
        })
    }

    pub fn begin_hire_decision_attempt(
        &self,
        id: &str,
        attempts: u32,
        now: i64,
    ) -> Result<bool, crate::CoreStoreError> {
        if attempts >= HIRE_DECISION_MAX_ATTEMPTS {
            return Ok(false);
        }
        let next_at = now.saturating_add(
            (HIRE_DECISION_INITIAL_RETRY_MS << attempts).min(HIRE_DECISION_MAX_RETRY_MS),
        );
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE hire_decisions SET attempts=attempts+1,next_at=?3
              WHERE ask_id=?1 AND attempts=?2 AND outcome IS NULL AND next_at<=?4
                AND (decision='Approve' OR (edited_request_key IS NOT NULL AND (attempts>0 OR EXISTS (
                    SELECT 1 FROM hire_requests h WHERE h.request_key=edited_request_key AND h.state='pending'))))",
                params![id, attempts, next_at, now],
            )? == 1)
        })
    }

    pub fn begin_hire_retire_attempt(
        &self,
        decision: &HireDecision,
        now: i64,
    ) -> Result<Result<bool, &'static str>, crate::CoreStoreError> {
        let attempts = decision.attempts;
        if attempts >= HIRE_DECISION_MAX_ATTEMPTS {
            return Ok(Ok(false));
        }
        let next_at = now.saturating_add(
            (HIRE_DECISION_INITIAL_RETRY_MS << attempts).min(HIRE_DECISION_MAX_RETRY_MS),
        );
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            // Clearing last_code marks this attempt as needing reconciliation until
            // it records an outcome or schedules another attempt.
            if tx.execute(
                "UPDATE hire_decisions SET attempts=attempts+1,next_at=?3,last_code=NULL
                 WHERE ask_id=?1 AND attempts=?2 AND outcome IS NULL AND decision='Approve'
                   AND next_at<=?4 AND json_extract(action_json,'$.action')='retire'",
                params![decision.ask_id, attempts, next_at, now],
            )? == 0
            {
                return Ok(Ok(false));
            }
            if attempts == 0
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM agent_identity_relay WHERE request_key=?1)",
                    [decision.request_key()],
                    |row| row.get::<_, bool>(0),
                )?
            {
                tx.rollback()?;
                return Ok(Err("request_key_conflict"));
            }
            tx.commit()?;
            Ok(Ok(true))
        })
    }

    pub fn record_hire_decision_retry(
        &self,
        id: &str,
        code: &str,
        agent_id: Option<&str>,
        read_only: bool,
        now: i64,
    ) -> Result<(), crate::CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute("UPDATE hire_decisions SET last_code=?2,agent_id=coalesce(?3,agent_id),retire_read_only=?4,
                  next_at=max(next_at, ?5+min(?6 << (attempts-1),?7))
                WHERE ask_id=?1 AND outcome IS NULL AND attempts>0", params![id, code, agent_id, read_only, now, HIRE_DECISION_INITIAL_RETRY_MS, HIRE_DECISION_MAX_RETRY_MS])?;
            Ok(())
        })
    }

    pub fn finish_hire_decision(
        &self,
        decision: &HireDecision,
        code: &str,
        agent_id: Option<&str>,
        cleanup_pending: bool,
        now: i64,
    ) -> Result<bool, crate::CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let hire_key = decision.request_key();
            let outcome_key = decision.edited_request_key.as_deref().unwrap_or(&hire_key);
            // The deferred starter can fail between returning Started and closing the approval.
            let deferred_failure: Option<String> = if code == "started" {
                tx.query_row(
                    "SELECT json_extract(h.reply_json,'$.code') FROM hire_requests h
                     JOIN catalog_hire_deferred_start d USING (request_key)
                     WHERE h.request_key=?1 AND d.state='failed'",
                    [outcome_key],
                    |row| row.get(0),
                ).optional()?
            } else {
                None
            };
            let code = deferred_failure.as_deref().unwrap_or(code);
            // A card keeps its first resolution for good. A hire whose install review
            // changed is therefore still open while its new card is owed: it ends when
            // that card is filed, or with the code that refuses the card for good.
            if code == REVIEW_CHANGED && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM catalog_hire_replacement
                 WHERE original_ask_id=?1 AND replacement_ask_id IS NULL)",
                [&decision.ask_id], |r| r.get(0),
            )? {
                return Ok(false);
            }
            if tx.execute(
                "UPDATE hire_decisions SET outcome=?2,agent_id=coalesce(?3,agent_id),retire_cleanup_pending=?4
                 WHERE ask_id=?1 AND outcome IS NULL AND decision=?5",
                params![decision.ask_id, code, agent_id, cleanup_pending, decision.decision],
            )? == 0 {
                return Ok(false);
            }
            if tx.execute("UPDATE ask_requests SET resolution=?2,resolution_at=?3
                        WHERE request_id=?1 AND purpose='hire_decision' AND resolution IS NULL",
                params![decision.ask_id, code, now])? != 1 {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            }
            let live = tx.query_row("SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
                [&decision.proposer], |r| r.get::<_, bool>(0))?;
            if live {
                let edited = if let (Some(key), HireDecisionAction::Hire { params: proposed }) =
                    (&decision.edited_request_key, &decision.action)
                {
                    let recorded: String = tx.query_row("SELECT params_json FROM hire_requests WHERE request_key=?1",
                        [key], |r| r.get(0))?;
                    let recorded: serde_json::Value = serde_json::from_str(&recorded).map_err(json_err)?;
                    Some(["name", "persona", "harness", "model", "purpose"].into_iter()
                        .filter(|field| proposed.get(field) != recorded.get(field)).collect::<Vec<_>>())
                } else {
                    None
                };
                let detail: Option<String> = tx.query_row(
                    "SELECT json_extract(reply_json,'$.detail') FROM hire_requests
                     WHERE request_key=?1 AND state='failed' AND json_extract(reply_json,'$.code')=?2",
                    params![outcome_key, code], |r| r.get(0),
                ).optional()?.flatten();
                let id = agent_id.or(decision.agent_id.as_deref());
                let retire = matches!(decision.action, HireDecisionAction::Retire { .. });
                let (selection_lost, deferred): (bool, bool) = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM catalog_hire_selection_lost WHERE request_key=?1),
                            EXISTS(SELECT 1 FROM catalog_hire_deferred_start WHERE request_key=?1)",
                    [outcome_key], |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                let dropped = tx.query_row("SELECT items_json FROM hire_configuration_dropped WHERE request_key=?1",
                    [outcome_key], |r| r.get::<_, String>(0)).optional()?
                    .map(|raw| serde_json::from_str::<Vec<String>>(&raw).map_err(json_err)).transpose()?;
                let text = match &decision.action {
                    HireDecisionAction::Hire { .. } if code == "started" && selection_lost =>
                        "The person approved your hire proposal. The persona you chose was not available, so the Fonso started on the default persona.".into(),
                    HireDecisionAction::Hire { .. } if code == "started" && deferred =>
                        "The person approved your hire proposal. The Fonso is hired and waits for its persona to arrive from the catalog; it starts then.".into(),
                    HireDecisionAction::Hire { .. } if code == "started" && dropped.is_some() =>
                        format!("The person approved your hire proposal. The Fonso started, but these configuration changes were not available and were left out: {}.", dropped.unwrap_or_default().join(", ")),
                    HireDecisionAction::Hire { params }
                        if code == "started" && params["placement"]["role"] == "workspace_head" => format!(
                            "The person approved your hire proposal. {} has started as a workspace head and reports to you.",
                            id.unwrap_or("The new workspace head")
                        ),
                    _ => outcome_text(code, detail.as_deref(), id, edited.as_deref(), retire),
                };
                let text = match (code, decision.reply.as_deref()) {
                    ("declined", Some(reply)) => {
                        use prefrontal_core::wakes::render::sanitize_wake_value;
                        format!("{text} Their reply: \"{}\"", sanitize_wake_value(reply))
                    }
                    _ => text,
                };
                let notice = crate::inbox::CoreNotice {
                    family: "hire_outcome",
                    idempotency_key: format!("hire-outcome:{}", decision.ask_id),
                    text,
                    read_more: "ask".into(),
                    source: serde_json::json!({"ask_id": decision.ask_id, "outcome": code,
                        "agent_id": id, "decision": decision.decision, "changed_fields": edited}),
                    template: None,
                    slots: Default::default(),
                    replace_key: None,
                    attention: cortexkit_role_agent_inbox::post::Attention::Wake,
                };
                let target = crate::inbox::InboxTarget::Head(decision.proposer.clone());
                let outcome = crate::inbox::insert_core_notice_tx(&tx, &target, &notice, now)?;
                if !matches!(outcome, crate::inbox::CoreNoticeOutcome::Inserted { .. }) {
                    tracing::warn!(?outcome, ask_id = %decision.ask_id, "could not enqueue hire outcome");
                    return Err(rusqlite::Error::QueryReturnedNoRows);
                }
            }
            tx.commit()?;
            Ok(live)
        })
    }

    pub fn ended_edited_hires(
        &self,
        key: Option<&str>,
    ) -> Result<Vec<HireDecision>, crate::CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(&format!(
                "SELECT {HIRE_DECISION_FIELDS},
                CASE WHEN h.state='failed' AND NOT EXISTS (
                     SELECT 1 FROM catalog_hire_deferred_start s WHERE s.request_key=h.request_key AND s.state='failed'
                ) THEN h.reply_json END
                FROM hire_decisions d JOIN hire_requests h ON h.request_key=d.edited_request_key
                WHERE d.outcome IS NULL AND d.edited_request_key IS NOT NULL
                  AND (?1 IS NULL OR d.edited_request_key=?1)
                  AND h.state IN ('refused','abandoned','started','failed')
                ORDER BY d.ask_id"
            ))?;
            let mut rows = query.query([key])?;
            let mut decisions = Vec::new();
            // Retryable failures stay open without taking slots from ended hires.
            while decisions.len() < 32 {
                let Some(row) = rows.next()? else { break };
                if let Some(raw) = row.get::<_, Option<String>>(10)? {
                    let reply: HireReply = serde_json::from_str(&raw).map_err(json_err)?;
                    if reply.is_retryable() {
                        continue;
                    }
                }
                decisions.push(hire_decision_row(row)?);
            }
            Ok(decisions)
        })
    }

    pub fn edited_hire_proposer(&self, key: &str) -> Result<Option<String>, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT proposer FROM hire_decisions WHERE edited_request_key=?1",
                [key],
                |r| r.get(0),
            )
            .optional()
        })
    }

    pub fn locally_retired_hire_targets(&self) -> Result<Vec<String>, crate::CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare("SELECT DISTINCT d.agent_id FROM hire_decisions d JOIN agent a
                ON a.agent_id=d.agent_id WHERE d.retire_cleanup_pending=1 AND a.terminal_reason IN ('retired','deleted')")?;
            let rows = query.query_map([], |r| r.get(0))?;
            rows.collect()
        })
    }

    pub fn complete_hire_retire_cleanup(&self, agent: &str) -> Result<(), crate::CoreStoreError> {
        if !self.with_read(|conn| has_hire_retire_cleanup(conn, agent))? {
            return Ok(());
        }
        self.with_conn(|conn| {
            conn.execute(
                &format!(
                    "UPDATE hire_decisions SET retire_cleanup_pending=0
                 WHERE ask_id IN ({PENDING_HIRE_RETIRE_CLEANUP})"
                ),
                [agent],
            )?;
            Ok(())
        })
    }

    pub fn hire_decision_list(
        &self,
        proposer: &str,
    ) -> Result<Vec<serde_json::Value>, crate::CoreStoreError> {
        if !self.is_agent_identity_cut() {
            return Ok(Vec::new());
        }
        self.with_read(|conn| {
            let mut query = conn.prepare(
                "WITH hires AS (
                    SELECT h.agent_id,h.state,h.reply_json,d.ask_id FROM hire_decisions d
                    JOIN hire_requests h ON h.request_key=coalesce(d.edited_request_key,'hire-ask:'||d.ask_id)
                    WHERE d.proposer=?1 AND json_extract(d.action_json,'$.action')='hire'
                ), agents AS (
                    SELECT agent_id FROM hires WHERE agent_id IS NOT NULL
                    UNION SELECT agent_id FROM agent_identity_replica_agent WHERE supervisor_agent_id=?1 AND role='hiree'
                )
                SELECT a.agent_id,a.name,a.supervisor_agent_id,
                  CASE WHEN a.terminal_reason IN ('retired','deleted') THEN 'retired'
                       WHEN a.terminal_reason IS NOT NULL THEN a.terminal_reason
                       WHEN r.outcome='retired' THEN 'retired'
                       WHEN r.decision='Approve' AND r.outcome IS NULL THEN 'retire_pending'
                       ELSE coalesce(h.state, 'live') END,
                  coalesce(r.outcome,json_extract(h.reply_json,'$.code')),
                   coalesce(r.ask_id,(SELECT q.ask_id FROM hires q WHERE q.agent_id=a.agent_id LIMIT 1)),
                   CASE WHEN h.project_id IS NOT NULL THEN nullif(h.bound_folder,'') END
                FROM agents ids JOIN agent_identity_replica_agent a ON a.agent_id=ids.agent_id
                LEFT JOIN hire_requests h ON h.request_key=(SELECT request_key FROM hire_requests
                    WHERE agent_id=a.agent_id ORDER BY created_at_ms DESC LIMIT 1)
                LEFT JOIN hire_decisions r ON r.ask_id=(SELECT d.ask_id FROM hire_decisions d
                    WHERE d.proposer=?1 AND json_extract(d.action_json,'$.agent_id')=a.agent_id
                      AND d.decision IN ('Approve','Decline') ORDER BY d.next_at DESC,d.ask_id DESC LIMIT 1)
                UNION ALL SELECT NULL,json_extract(h.params_json,'$.name'),h.supervisor_agent_id,h.state,
                   json_extract(h.reply_json,'$.code'),d.ask_id,
                   CASE WHEN h.project_id IS NOT NULL THEN nullif(h.bound_folder,'') END FROM hire_decisions d
                  JOIN hire_requests h ON h.request_key=d.edited_request_key
                  WHERE d.proposer=?1 AND d.outcome IS NULL AND h.agent_id IS NULL
                ORDER BY 2,1"
            )?;
            let rows = query.query_map([proposer], |r| {
                let mut row = serde_json::json!({
                    "agent_id": r.get::<_, Option<String>>(0)?, "name": r.get::<_, String>(1)?,
                    "supervisor_agent_id": r.get::<_, Option<String>>(2)?, "state": r.get::<_, String>(3)?,
                    "code": r.get::<_, Option<String>>(4)?, "ask_id": r.get::<_, Option<String>>(5)?,
                });
                if let Some(folder) = r.get::<_, Option<String>>(6)? {
                    row["start_folder"] = folder.into();
                }
                Ok(row)
            })?;
            rows.collect()
        })
    }
}

/// Send a follow-up when the approval already closed before the deferred start failed.
pub(crate) fn notify_deferred_hire_failure(
    tx: &rusqlite::Transaction<'_>,
    key: &str,
    agent: &str,
    failure: &crate::hire_request::HireFailure,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    use crate::inbox::{insert_core_notice_tx, CoreNotice, CoreNoticeOutcome, InboxTarget};

    let decision: Option<(String, String)> = tx
        .query_row(
            "SELECT d.ask_id,d.proposer FROM hire_decisions d JOIN agent a ON a.agent_id=d.proposer
         WHERE d.outcome='started' AND a.terminal_reason IS NULL
           AND (d.edited_request_key=?1 OR (d.edited_request_key IS NULL AND d.ask_id=?2))",
            params![key, key.strip_prefix("hire-ask:")],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((ask_id, proposer)) = decision else {
        return Ok(None);
    };
    let notice = CoreNotice {
        family: "hire_outcome",
        idempotency_key: format!("hire-deferred-failure:{ask_id}"),
        text: outcome_text(
            &failure.code,
            failure.detail.as_deref(),
            Some(agent),
            None,
            false,
        ),
        read_more: "ask".into(),
        source: serde_json::json!({"ask_id": ask_id, "outcome": failure.code, "agent_id": agent}),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: cortexkit_role_agent_inbox::post::Attention::Wake,
    };
    let outcome = insert_core_notice_tx(tx, &InboxTarget::Head(proposer.clone()), &notice, now)?;
    if !matches!(outcome, CoreNoticeOutcome::Inserted { .. }) {
        tracing::warn!(?outcome, %ask_id, "could not enqueue deferred hire failure");
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    Ok(Some(proposer))
}

/// Render the outcome notice sent to the proposer when a hire or retire ends.
fn outcome_text(
    code: &str,
    detail: Option<&str>,
    agent_id: Option<&str>,
    changed: Option<&[&str]>,
    retire: bool,
) -> String {
    let agent = agent_id.unwrap_or("the new Fonso");
    let reason = detail
        .map(|detail| format!(" {detail}"))
        .unwrap_or_default();
    match (code, retire) {
        ("declined", false) => "The person declined your hire proposal. No Fonso was created.".to_owned(),
        ("declined", true) => "The person declined your proposal to retire this Fonso.".to_owned(),
        ("retired", _) => format!("The person approved your retire proposal. {agent} is retired."),
        ("retire_target_merged", _) => format!("The person approved retiring {agent}, but it had already been merged into another Fonso. Prefrontal didn't retire the Fonso it was merged into."),
        ("retire_needs_app", _) => format!("The person approved retiring {agent}, but Entorhinal refused the retire. Ask the person to retire it from the app."),
        ("retire_incomplete", _) => format!("The person approved retiring {agent}, but it is still live after every retry. Ask the person to retire it from the app."),
        ("retire_outcome_unknown", _) => format!("The person approved retiring {agent}, but prefrontal couldn't confirm the retire. hire(action=\"list\") shows its state; if it is still live, ask the person to retire it from the app."),
        ("started", _) => match changed {
            Some([]) | None => format!("The person approved your hire proposal. {agent} has started and reports to its project's head."),
            Some(fields) => format!(
                "The person hired your proposed Fonso with changes to: {}. {agent} has started and reports to its project's head.",
                fields.join(", ")
            ),
        },
        ("agent_id_taken", false) => "The agent id for this catalog hire was already in use, so no Fonso was hired.".into(),
        ("review_changed", false) => "The install review changed after approval, so no Fonso was hired. Propose the hire again for a new approval.".into(),
        ("review_expired", false) => "The install review expired before the hire ran, so no Fonso was hired.".into(),
        ("hire_review_content_changed", false) => "The persona's install review changed after the person approved it, so no Fonso was hired. Propose the hire again for a new approval.".into(),
        ("review_incomplete", false) => "The install review didn't cover every package the persona needs, so no Fonso was hired. Propose the hire again.".into(),
        ("review_replaced", false) => "A newer install review replaced the approved one, so no Fonso was hired. Propose the hire again for a new approval.".into(),
        ("review_too_large", false) => "The persona's install review is too large to show, so it couldn't be approved and no Fonso was hired. Proposing again won't help.".into(),
        ("publisher_not_trusted", false) => "This catalog publisher isn't trusted for hires, so no Fonso was hired.".into(),
        ("pick_invalid", false) => "The approved install choices didn't match the review, so no Fonso was hired.".into(),
        ("consumer_refused", false) => "A module refused to install the persona's packages, so no Fonso was hired.".into(),
        ("hire_catalog_identity_pending", false) => "The catalog hire kept failing to finish and stopped retrying. The Fonso may already exist without its approved persona; check it before proposing another hire.".into(),
        ("hire_catalog_activation_pending", false) => format!("{agent} was created, but its approved catalog persona didn't activate, so it hasn't started."),
        ("kind_not_allowed", false) => "That catalog package isn't a persona, so no Fonso was hired.".into(),
        (crate::hire_request::PLACEMENT_ROOT_CHANGED, false) => crate::hire_request::START_FOLDER_REMOVED_MESSAGE.into(),
        (code, true) => format!("The person approved retiring {agent}, but the retire didn't finish ({code})."),
        (code, false) => match agent_id {
            Some(id) => format!("Your proposal was approved but didn't finish ({code}).{reason} {id} exists without a finished start; it shows as failed in hire(action=\"list\"), and you can propose retiring it."),
            None => format!("Your proposal was approved but didn't finish ({code}).{reason} Propose again if the work still needs it."),
        },
    }
}
