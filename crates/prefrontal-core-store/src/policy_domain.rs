//! Durable, domain-neutral policy rules for the fleet configuration cascade.
//!
//! A rule covers one gate at one scope. Resolution walks the fixed agent →
//! project → workspace → global ladder and returns the first matching rule.
//! Unlike wake policy, a domain rule is one complete verdict, not a collection
//! of independently inheriting fields.

use std::fmt;

use prefrontal_core::ask::types::{
    AskAnswerKind, AskOption, AskRecipientKind, AskRequest, AskSilencePolicy, AskUrgency,
    PersistAnswerResult, RecordAskInput, SilencePolicyMode,
};
use rusqlite::{params, Connection, OptionalExtension};

use crate::ask::{
    answer_revision_conflict_conn, get_ask_conn, persist_answer_by_conn, record_ask_conn,
    row_to_ask,
};
use crate::AlfonsoCoreStore;

/// The resolver has an explicit default for every declared domain. New
/// consumers must add an arm before they can receive an allow-capable domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeclaredPolicyDomain {
    Approval,
}

impl DeclaredPolicyDomain {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "approval" => Some(Self::Approval),
            _ => None,
        }
    }

    pub const fn default_verdict(self) -> &'static str {
        match self {
            Self::Approval => "deny",
        }
    }

    /// The CLOSED verdict vocabulary a rule in this domain may carry. Authoring
    /// validates against it, so consumers can treat the union of these lists
    /// (plus `deny_unknown_domain`, reply-only) as the complete wire vocabulary.
    ///
    /// A free-string verdict would land every consumer in an Unknown fallback arm
    /// and make the list unprovable by probing. `ask` is the attended-parking
    /// verdict: resolve serves it verbatim; acting on it is the caller's arm split
    /// (park attended, transient-fault unattended).
    pub const fn allowed_verdicts(self) -> &'static [&'static str] {
        match self {
            Self::Approval => &["allow", "deny", "ask"],
        }
    }
}

/// A domain unknown to this build must not quietly look like the normal
/// approval default. The marker stays in `verdict` because policy.resolve has a
/// deliberately three-field reply contract.
pub const UNKNOWN_DOMAIN_CLOSED_VERDICT: &str = "deny_unknown_domain";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyScopeKind {
    Agent,
    Project,
    Workspace,
    Global,
}

impl PolicyScopeKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Project => "project",
            Self::Workspace => "workspace",
            Self::Global => "global",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "agent" => Some(Self::Agent),
            "project" => Some(Self::Project),
            "workspace" => Some(Self::Workspace),
            "global" => Some(Self::Global),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyScope {
    pub kind: PolicyScopeKind,
    pub id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyDomainRule {
    pub domain: String,
    pub gate_id: String,
    pub scope: PolicyScope,
    pub verdict: String,
    pub authored_by: String,
    pub provenance_json: Option<String>,
    pub created_at_ms: i64,
    pub revision_at_write: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpsertPolicyDomainRuleInput {
    pub domain: String,
    pub gate_id: String,
    pub scope: PolicyScope,
    pub verdict: String,
    pub authored_by: String,
    pub provenance_json: Option<String>,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyResolutionContext {
    pub subject_agent_id: String,
    pub project_id: String,
    pub workspace_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyDomainResolution {
    pub verdict: String,
    pub revision: i64,
}

/// The immutable coordinates needed to create the single user-facing ask that
/// records a policy gate requiring an attended decision.
#[derive(Debug, Clone, PartialEq)]
pub struct ParkPolicyAskInput {
    pub domain: String,
    pub gate_id: String,
    pub subject_agent_id: String,
    pub subject_session_id: String,
    pub project_root: String,
    pub action_summary: String,
    pub asked_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ParkPolicyAskResult {
    Open(AskRequest),
    Existing(AskRequest),
}

/// The special policy-answer path is deliberately separate from a normal ask
/// answer: it authors the scoped rule in the same transaction as the answer.
#[derive(Debug, Clone, PartialEq)]
pub enum PolicyParkAnswerResult {
    Authored {
        request: AskRequest,
        rule: PolicyDomainRule,
        already_answered: bool,
    },
    Renudged(AskRequest),
    Other(PersistAnswerResult),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyDomainStoreError {
    InvalidDomain,
    InvalidGateId,
    InvalidScope,
    InvalidVerdict,
    InvalidAuthor,
    InvalidCreatedAt,
    Storage(String),
}

impl fmt::Display for PolicyDomainStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDomain => write!(f, "domain is required"),
            Self::InvalidGateId => write!(f, "gate_id is required"),
            Self::InvalidScope => write!(
                f,
                "global scope must omit scope_id; other scopes require it"
            ),
            Self::InvalidVerdict => write!(f, "verdict is required"),
            Self::InvalidAuthor => write!(f, "authored_by is required"),
            Self::InvalidCreatedAt => write!(f, "created_at_ms must be non-negative"),
            Self::Storage(message) => write!(f, "storage: {message}"),
        }
    }
}

impl std::error::Error for PolicyDomainStoreError {}

fn storage_error(error: impl fmt::Display) -> PolicyDomainStoreError {
    PolicyDomainStoreError::Storage(error.to_string())
}

fn validate_scope(scope: &PolicyScope) -> Result<(), PolicyDomainStoreError> {
    let valid = match scope.kind {
        PolicyScopeKind::Global => scope.id.is_none(),
        PolicyScopeKind::Agent | PolicyScopeKind::Project | PolicyScopeKind::Workspace => {
            scope.id.as_deref().is_some_and(|id| !id.is_empty())
        }
    };
    valid
        .then_some(())
        .ok_or(PolicyDomainStoreError::InvalidScope)
}

fn validate_input(input: &UpsertPolicyDomainRuleInput) -> Result<(), PolicyDomainStoreError> {
    if input.domain.is_empty() {
        return Err(PolicyDomainStoreError::InvalidDomain);
    }
    if input.gate_id.is_empty() {
        return Err(PolicyDomainStoreError::InvalidGateId);
    }
    validate_scope(&input.scope)?;
    if input.verdict.is_empty() {
        return Err(PolicyDomainStoreError::InvalidVerdict);
    }
    // A declared domain's vocabulary is closed at authoring time; an undeclared
    // domain cannot be authored at all (resolve already answers it with the
    // deny_unknown_domain marker, and letting rules exist for a domain no
    // build declares would make them unreachable dead policy).
    match DeclaredPolicyDomain::parse(&input.domain) {
        Some(domain) if domain.allowed_verdicts().contains(&input.verdict.as_str()) => {}
        Some(_) => return Err(PolicyDomainStoreError::InvalidVerdict),
        None => return Err(PolicyDomainStoreError::InvalidDomain),
    }
    if input.authored_by.is_empty() {
        return Err(PolicyDomainStoreError::InvalidAuthor);
    }
    if input.created_at_ms < 0 {
        return Err(PolicyDomainStoreError::InvalidCreatedAt);
    }
    Ok(())
}

fn validate_park_input(input: &ParkPolicyAskInput) -> Result<(), PolicyDomainStoreError> {
    if DeclaredPolicyDomain::parse(&input.domain).is_none() {
        return Err(PolicyDomainStoreError::InvalidDomain);
    }
    if input.gate_id.is_empty() {
        return Err(PolicyDomainStoreError::InvalidGateId);
    }
    if input.subject_agent_id.is_empty()
        || input.subject_session_id.is_empty()
        || input.project_root.is_empty()
        || input.action_summary.trim().is_empty()
    {
        return Err(PolicyDomainStoreError::InvalidScope);
    }
    if input.asked_at_ms < 0 {
        return Err(PolicyDomainStoreError::InvalidCreatedAt);
    }
    Ok(())
}

const POLICY_ASK_OPTIONS: [(&str, &str); 2] = [
    ("allow", "Allow this action at the policy gate."),
    ("deny", "Deny this action at the policy gate."),
];

/// An exact offered label wins. For free text, accept only complete, direct
/// answers, since a verdict mentioned in a question or condition is not a choice.
pub fn parse_policy_ask_verdict(answer: &str) -> Option<&'static str> {
    let answer = answer.trim();
    if let Some((label, _)) = POLICY_ASK_OPTIONS
        .into_iter()
        .find(|(label, _)| answer.eq_ignore_ascii_case(label))
    {
        return Some(label);
    }

    let answer = answer
        .strip_suffix(['.', '!'])
        .unwrap_or(answer)
        .to_ascii_lowercase();
    let words: Vec<_> = answer.split_whitespace().collect();
    let words = match words.as_slice() {
        ["please" | "please,", rest @ ..] => rest,
        words => words,
    };
    let words = match words {
        [rest @ .., "it" | "this" | "that"] => rest,
        words => words,
    };
    match words {
        ["allow"] => Some("allow"),
        ["deny"] => Some("deny"),
        _ => {
            let words = words.strip_prefix(&["no,"]).unwrap_or(words);
            let words = words.strip_prefix(&["i"]).unwrap_or(words);
            match words {
                ["do", "not", "allow"] | ["don't" | "don’t" | "never" | "not", "allow"] => {
                    Some("deny")
                }
                // Refusing a denial is not affirmative permission.
                _ => None,
            }
        }
    }
}

const RULE_COLUMNS: &str = "domain, gate_id, scope_kind, scope_id, verdict, authored_by,
    provenance_json, created_at_ms, revision_at_write";

fn read_rule(row: &rusqlite::Row<'_>) -> rusqlite::Result<PolicyDomainRule> {
    let scope_kind_raw: String = row.get("scope_kind")?;
    let scope_kind = PolicyScopeKind::parse(&scope_kind_raw).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            2,
            rusqlite::types::Type::Text,
            format!("invalid policy scope kind '{scope_kind_raw}'").into(),
        )
    })?;
    Ok(PolicyDomainRule {
        domain: row.get("domain")?,
        gate_id: row.get("gate_id")?,
        scope: PolicyScope {
            kind: scope_kind,
            id: row.get("scope_id")?,
        },
        verdict: row.get("verdict")?,
        authored_by: row.get("authored_by")?,
        provenance_json: row.get("provenance_json")?,
        created_at_ms: row.get("created_at_ms")?,
        revision_at_write: row.get("revision_at_write")?,
    })
}

/// Increment the one global policy watermark. Callers that change any policy
/// row invoke this inside their write transaction, never as a follow-up write.
pub(crate) fn bump_policy_revision_conn(conn: &Connection) -> rusqlite::Result<i64> {
    conn.execute(
        "UPDATE policy_revision SET revision = revision + 1 WHERE singleton = 1",
        [],
    )?;
    conn.query_row(
        "SELECT revision FROM policy_revision WHERE singleton = 1",
        [],
        |row| row.get(0),
    )
}

fn current_policy_revision_conn(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT revision FROM policy_revision WHERE singleton = 1",
        [],
        |row| row.get(0),
    )
}

fn upsert_rule_conn(
    conn: &Connection,
    input: &UpsertPolicyDomainRuleInput,
) -> rusqlite::Result<PolicyDomainRule> {
    let revision = bump_policy_revision_conn(conn)?;
    conn.execute(
        "INSERT INTO policy_domain_rule (
            domain, gate_id, scope_kind, scope_id, verdict, authored_by,
            provenance_json, created_at_ms, revision_at_write
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT DO UPDATE SET
            verdict = excluded.verdict,
            authored_by = excluded.authored_by,
            provenance_json = excluded.provenance_json,
            created_at_ms = excluded.created_at_ms,
            revision_at_write = excluded.revision_at_write",
        params![
            input.domain,
            input.gate_id,
            input.scope.kind.as_str(),
            input.scope.id,
            input.verdict,
            input.authored_by,
            input.provenance_json,
            input.created_at_ms,
            revision,
        ],
    )?;
    conn.query_row(
        &format!(
            "SELECT {RULE_COLUMNS} FROM policy_domain_rule
             WHERE domain = ?1 AND gate_id = ?2 AND scope_kind = ?3
               AND ((scope_id IS NULL AND ?4 IS NULL) OR scope_id = ?4)"
        ),
        params![
            input.domain,
            input.gate_id,
            input.scope.kind.as_str(),
            input.scope.id,
        ],
        read_rule,
    )
}

fn delete_rule_conn(
    conn: &Connection,
    domain: &str,
    gate_id: &str,
    scope: &PolicyScope,
) -> rusqlite::Result<Option<i64>> {
    let changed = conn.execute(
        "DELETE FROM policy_domain_rule
         WHERE domain = ?1 AND gate_id = ?2 AND scope_kind = ?3
           AND ((scope_id IS NULL AND ?4 IS NULL) OR scope_id = ?4)",
        params![domain, gate_id, scope.kind.as_str(), scope.id],
    )?;
    if changed == 1 {
        Ok(Some(bump_policy_revision_conn(conn)?))
    } else {
        Ok(None)
    }
}

#[derive(Debug, Clone)]
struct ParkedPolicyAsk {
    domain: String,
    gate_id: String,
    subject_agent_id: String,
}

fn open_parked_policy_ask(
    conn: &Connection,
    gate_id: &str,
    subject_agent_id: &str,
) -> rusqlite::Result<Option<AskRequest>> {
    conn.query_row(
        "SELECT ask_requests.* FROM policy_parked_ask
         JOIN ask_requests ON ask_requests.request_id = policy_parked_ask.ask_id
         WHERE policy_parked_ask.gate_id = ?1
           AND policy_parked_ask.subject_agent_id = ?2
           AND ask_requests.answered_at IS NULL
           AND ask_requests.canceled_at IS NULL
           AND ask_requests.auto_proceeded_at IS NULL",
        params![gate_id, subject_agent_id],
        row_to_ask,
    )
    .optional()
}

fn parked_policy_ask(conn: &Connection, ask_id: &str) -> rusqlite::Result<Option<ParkedPolicyAsk>> {
    conn.query_row(
        "SELECT domain, gate_id, subject_agent_id FROM policy_parked_ask WHERE ask_id = ?1",
        params![ask_id],
        |row| {
            Ok(ParkedPolicyAsk {
                domain: row.get("domain")?,
                gate_id: row.get("gate_id")?,
                subject_agent_id: row.get("subject_agent_id")?,
            })
        },
    )
    .optional()
}

/// Drop the parked-policy mapping of an ask that closed without a policy
/// answer: withdrawn, dismissed (agent retirement withdraws a retired agent's
/// asks this way), canceled or auto-proceeded. Only the policy answer path
/// authors a rule, and it removes the mapping itself. After any other close
/// the mapping records nothing, and its foreign key to `ask_requests` (no ON
/// DELETE action) would keep retention from deleting the closed ask. Callers
/// run this in the transaction that closes the ask; an ask that is still open
/// keeps its mapping.
pub(crate) fn forget_closed_policy_park_conn(
    conn: &Connection,
    request_id: &str,
) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "DELETE FROM policy_parked_ask WHERE ask_id = ?1 AND EXISTS (
             SELECT 1 FROM ask_requests
              WHERE request_id = ?1
                AND (canceled_at IS NOT NULL OR auto_proceeded_at IS NOT NULL))",
    )?
    .execute([request_id])?;
    Ok(())
}

fn retire_stale_parked_policy_ask(
    conn: &Connection,
    gate_id: &str,
    subject_agent_id: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM policy_parked_ask
         WHERE gate_id = ?1 AND subject_agent_id = ?2
           AND NOT EXISTS (
               SELECT 1 FROM ask_requests
               WHERE ask_requests.request_id = policy_parked_ask.ask_id
                 AND ask_requests.answered_at IS NULL
                 AND ask_requests.canceled_at IS NULL
                 AND ask_requests.auto_proceeded_at IS NULL
           )",
        params![gate_id, subject_agent_id],
    )?;
    Ok(())
}

fn find_rule(
    conn: &Connection,
    domain: &str,
    gate_id: &str,
    scope: &PolicyScope,
) -> rusqlite::Result<Option<PolicyDomainRule>> {
    conn.query_row(
        &format!(
            "SELECT {RULE_COLUMNS} FROM policy_domain_rule
             WHERE domain = ?1 AND gate_id = ?2 AND scope_kind = ?3
               AND ((scope_id IS NULL AND ?4 IS NULL) OR scope_id = ?4)"
        ),
        params![domain, gate_id, scope.kind.as_str(), scope.id],
        read_rule,
    )
    .optional()
}

fn resolution_ladder(context: &PolicyResolutionContext) -> Vec<PolicyScope> {
    let mut scopes = vec![PolicyScope {
        kind: PolicyScopeKind::Agent,
        id: Some(context.subject_agent_id.clone()),
    }];
    scopes.push(PolicyScope {
        kind: PolicyScopeKind::Project,
        id: Some(context.project_id.clone()),
    });
    if let Some(workspace_id) = &context.workspace_id {
        scopes.push(PolicyScope {
            kind: PolicyScopeKind::Workspace,
            id: Some(workspace_id.clone()),
        });
    }
    scopes.push(PolicyScope {
        kind: PolicyScopeKind::Global,
        id: None,
    });
    scopes
}

impl AlfonsoCoreStore {
    pub fn upsert_policy_domain_rule(
        &self,
        input: &UpsertPolicyDomainRuleInput,
    ) -> Result<PolicyDomainRule, PolicyDomainStoreError> {
        validate_input(input)?;
        self.with_conn(|conn| {
            let transaction = conn.unchecked_transaction()?;
            let rule = upsert_rule_conn(&transaction, input)?;
            transaction.commit()?;
            Ok(rule)
        })
        .map_err(storage_error)
    }

    /// Create a user-facing ask for a policy decision. The unique mapping is the
    /// durable deduplication key: callers may keep their actions blocked, but the
    /// policy store maintains one unanswered request for each policy gate and agent.
    pub fn park_policy_ask(
        &self,
        input: &ParkPolicyAskInput,
    ) -> Result<ParkPolicyAskResult, PolicyDomainStoreError> {
        validate_park_input(input)?;
        self.with_conn(|conn| {
            let transaction = crate::board_generations::transaction(conn)?;
            if let Some(existing) = open_parked_policy_ask(
                &transaction,
                &input.gate_id,
                &input.subject_agent_id,
            )? {
                return Ok(ParkPolicyAskResult::Existing(existing));
            }
            retire_stale_parked_policy_ask(
                &transaction,
                &input.gate_id,
                &input.subject_agent_id,
            )?;
            let request = record_ask_conn(
                &transaction,
                &RecordAskInput {
                    request_id: None,
                    recipient_kind: AskRecipientKind::User,
                    asker_session_id: input.subject_session_id.clone(),
                    task_id: None,
                    parent_session_id: None,
                    owner_instance_id: None,
                    question: input.action_summary.clone(),
                    context: Some(format!(
                        "An attended action in policy domain '{}' is waiting at gate '{}' for subject agent '{}'. Reply with allow or deny. Your answer will become the agent-scoped policy decision for this gate.",
                        input.domain, input.gate_id, input.subject_agent_id
                    )),
                    why_it_matters: Some(
                        "This answer controls the parked action. It remains open until an unambiguous decision is supplied."
                            .to_owned(),
                    ),
                    reversibility: None,
                    scope: Some(format!("policy gate {}", input.gate_id)),
                    material_damage: None,
                    refs: Some(vec![
                        format!("policy-domain:{}", input.domain),
                        format!("policy-gate:{}", input.gate_id),
                        format!("policy-subject:{}", input.subject_agent_id),
                        input.project_root.clone(),
                    ]),
                    default_decision: None,
                    silence_policy: Some(AskSilencePolicy {
                        mode: SilencePolicyMode::Block,
                        wait_until: None,
                        effective_autonomy: 0.0,
                    }),
                    options: Some(
                        POLICY_ASK_OPTIONS
                            .into_iter()
                            .map(|(label, description)| AskOption {
                                label: label.to_owned(),
                                description: Some(description.to_owned()),
                                tradeoff: None,
                                recommended: None,
                            })
                            .collect(),
                    ),
                    answer_kind: Some(AskAnswerKind::Single),
                    urgency: Some(AskUrgency::Normal),
                    blocking: Some(false),
                    asked_at: Some(input.asked_at_ms),
                },
            )?;
            transaction.execute(
                "INSERT INTO policy_parked_ask (
                    ask_id, domain, gate_id, subject_agent_id, project_root, created_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    request.request_id,
                    input.domain,
                    input.gate_id,
                    input.subject_agent_id,
                    input.project_root,
                    input.asked_at_ms,
                ],
            )?;
            transaction.commit_input()?;
            Ok(ParkPolicyAskResult::Open(request))
        })
        .map_err(storage_error)
    }

    /// Apply a parked answer atomically with its policy rule. `None` means the
    /// ask is ordinary and the caller must use the normal AskStore answer path.
    pub fn answer_parked_policy_ask(
        &self,
        ask_id: &str,
        answer: &str,
        answered_at_ms: i64,
        answered_by: Option<&str>,
    ) -> Result<Option<PolicyParkAnswerResult>, PolicyDomainStoreError> {
        self.answer_parked_policy_ask_at_revision(ask_id, answer, answered_at_ms, answered_by, None)
    }

    /// Check the caller's question revision in the same transaction as policy authorship.
    pub fn answer_parked_policy_ask_at_revision(
        &self,
        ask_id: &str,
        answer: &str,
        answered_at_ms: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
    ) -> Result<Option<PolicyParkAnswerResult>, PolicyDomainStoreError> {
        self.answer_parked_policy_ask_at_revision_with_channel(
            ask_id,
            answer,
            answered_at_ms,
            answered_by,
            expected_revision,
            None,
        )
    }

    pub fn answer_parked_policy_ask_at_revision_with_channel(
        &self,
        ask_id: &str,
        answer: &str,
        answered_at_ms: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
        channel: Option<prefrontal_core::attestation::AnswerChannel>,
    ) -> Result<Option<PolicyParkAnswerResult>, PolicyDomainStoreError> {
        self.with_conn(|conn| {
            let transaction = crate::board_generations::transaction(conn)?;
            let Some(parked) = parked_policy_ask(&transaction, ask_id)? else {
                return Ok(None);
            };
            if let Some(conflict) =
                answer_revision_conflict_conn(&transaction, ask_id, expected_revision)?
            {
                return Ok(Some(PolicyParkAnswerResult::Other(conflict)));
            }
            let Some(existing) = get_ask_conn(&transaction, ask_id)? else {
                transaction.execute(
                    "DELETE FROM policy_parked_ask WHERE ask_id = ?1",
                    params![ask_id],
                )?;
                transaction.commit_input()?;
                return Ok(None);
            };
            if existing.answered_at.is_none()
                && existing.canceled_at.is_none()
                && existing.auto_proceeded_at.is_none()
                && parse_policy_ask_verdict(answer).is_none()
            {
                // Preserve the ask as answerable and advance the established
                // renudge watermark; a malformed decision must never become a
                // durable policy rule.
                transaction.execute(
                    "UPDATE ask_requests SET last_renudged_at = ?1,
                         renudge_attempts = COALESCE(renudge_attempts, 0) + 1
                     WHERE request_id = ?2 AND answered_at IS NULL
                       AND canceled_at IS NULL AND auto_proceeded_at IS NULL",
                    params![answered_at_ms, ask_id],
                )?;
                let request = get_ask_conn(&transaction, ask_id)?
                    .expect("policy parked ask exists while its renudge transaction is open");
                transaction.commit_input()?;
                return Ok(Some(PolicyParkAnswerResult::Renudged(request)));
            }

            let persisted = persist_answer_by_conn(
                &transaction,
                ask_id,
                answer,
                answered_at_ms,
                answered_by.filter(|identity| !identity.trim().is_empty()),
            )?;
            crate::ask::record_answer_channel_conn(&transaction, &persisted, channel)?;
            let PersistAnswerResult::Ok {
                request,
                already_answered,
            } = persisted
            else {
                transaction.commit_input()?;
                return Ok(Some(PolicyParkAnswerResult::Other(persisted)));
            };
            let verdict = parse_policy_ask_verdict(request.answer.as_deref().unwrap_or(""))
                .ok_or_else(|| {
                    rusqlite::Error::InvalidParameterName(
                        "policy parked ask retained an unparseable answer".to_owned(),
                    )
                })?;
            let author = request
                .answered_by
                .as_deref()
                .filter(|identity| !identity.trim().is_empty())
                .unwrap_or(&parked.subject_agent_id);
            let rule = upsert_rule_conn(
                &transaction,
                &UpsertPolicyDomainRuleInput {
                    domain: parked.domain,
                    gate_id: parked.gate_id,
                    scope: PolicyScope {
                        kind: PolicyScopeKind::Agent,
                        id: Some(parked.subject_agent_id.clone()),
                    },
                    verdict: verdict.to_owned(),
                    authored_by: author.to_owned(),
                    provenance_json: Some(
                        serde_json::json!({ "source": "ask_answer", "ask_id": ask_id }).to_string(),
                    ),
                    created_at_ms: answered_at_ms,
                },
            )?;
            transaction.execute(
                "DELETE FROM policy_parked_ask WHERE ask_id = ?1",
                params![ask_id],
            )?;
            transaction.commit_input()?;
            Ok(Some(PolicyParkAnswerResult::Authored {
                request,
                rule,
                already_answered,
            }))
        })
        .map_err(storage_error)
    }

    /// Delete one exact policy coordinate. A missing row is not a write and
    /// therefore does not advance the global cache watermark.
    pub fn delete_policy_domain_rule(
        &self,
        domain: &str,
        gate_id: &str,
        scope: &PolicyScope,
    ) -> Result<Option<i64>, PolicyDomainStoreError> {
        if domain.is_empty() {
            return Err(PolicyDomainStoreError::InvalidDomain);
        }
        if gate_id.is_empty() {
            return Err(PolicyDomainStoreError::InvalidGateId);
        }
        validate_scope(scope)?;
        self.with_conn(|conn| {
            let transaction = conn.unchecked_transaction()?;
            let revision = delete_rule_conn(&transaction, domain, gate_id, scope)?;
            transaction.commit()?;
            Ok(revision)
        })
        .map_err(storage_error)
    }

    pub fn list_policy_domain_rules(
        &self,
        domain: &str,
    ) -> Result<Vec<PolicyDomainRule>, PolicyDomainStoreError> {
        if domain.is_empty() {
            return Err(PolicyDomainStoreError::InvalidDomain);
        }
        self.with_conn(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT {RULE_COLUMNS} FROM policy_domain_rule
                 WHERE domain = ?1
                 ORDER BY gate_id, scope_kind, scope_id"
            ))?;
            let rows = statement
                .query_map(params![domain], read_rule)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(storage_error)
    }

    pub fn policy_revision(&self) -> Result<i64, PolicyDomainStoreError> {
        self.with_conn(current_policy_revision_conn)
            .map_err(storage_error)
    }

    /// Resolve the declared domain default when no scope contributes a rule.
    /// Unknown domains return a distinct closed verdict so callers can observe
    /// a producer/domain mismatch without treating it as a normal deny.
    pub fn resolve_policy_domain(
        &self,
        domain: &str,
        gate_id: &str,
        context: &PolicyResolutionContext,
    ) -> Result<PolicyDomainResolution, PolicyDomainStoreError> {
        if domain.is_empty() {
            return Err(PolicyDomainStoreError::InvalidDomain);
        }
        if gate_id.is_empty() {
            return Err(PolicyDomainStoreError::InvalidGateId);
        }
        if context.subject_agent_id.is_empty() || context.project_id.is_empty() {
            return Err(PolicyDomainStoreError::InvalidScope);
        }
        self.with_conn(|conn| {
            let revision = current_policy_revision_conn(conn)?;
            let Some(declared) = DeclaredPolicyDomain::parse(domain) else {
                return Ok(PolicyDomainResolution {
                    verdict: UNKNOWN_DOMAIN_CLOSED_VERDICT.to_owned(),
                    revision,
                });
            };
            for scope in resolution_ladder(context) {
                if let Some(rule) = find_rule(conn, domain, gate_id, &scope)? {
                    return Ok(PolicyDomainResolution {
                        verdict: rule.verdict,
                        revision,
                    });
                }
            }
            Ok(PolicyDomainResolution {
                verdict: declared.default_verdict().to_owned(),
                revision,
            })
        })
        .map_err(storage_error)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::dev_descriptor;
    use crate::wake_policy::{UpsertWakePolicyInput, WakeScopeKind, WakeSourceKind};

    static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

    fn fresh_store() -> AlfonsoCoreStore {
        let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let path = crate::scratch_root().join(format!(
            "prefrontal-policy-domain-{}-{nanos}-{serial}.sqlite",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        AlfonsoCoreStore::open(&dev_descriptor(
            &format!("policy-domain-test-{}-{serial}", std::process::id()),
            path.to_string_lossy(),
        ))
        .unwrap()
    }

    fn scope(kind: PolicyScopeKind, id: Option<&str>) -> PolicyScope {
        PolicyScope {
            kind,
            id: id.map(str::to_owned),
        }
    }

    fn rule(scope: PolicyScope, verdict: &str) -> UpsertPolicyDomainRuleInput {
        UpsertPolicyDomainRuleInput {
            domain: "approval".to_owned(),
            gate_id: "plexus.github_write".to_owned(),
            scope,
            verdict: verdict.to_owned(),
            authored_by: "user:chair".to_owned(),
            provenance_json: None,
            created_at_ms: 1,
        }
    }

    fn context() -> PolicyResolutionContext {
        PolicyResolutionContext {
            subject_agent_id: "agent_1".to_owned(),
            project_id: "project_1".to_owned(),
            workspace_id: Some("workspace_1".to_owned()),
        }
    }

    #[test]
    fn authoring_rejects_verdicts_outside_the_domain_vocabulary() {
        // The vocabulary is closed at authoring so the wire list is provably
        // complete; a free-string verdict would land consumers in Unknown arms.
        let store = fresh_store();
        let mut input = rule(scope(PolicyScopeKind::Global, None), "granted");
        assert!(matches!(
            store.upsert_policy_domain_rule(&input),
            Err(PolicyDomainStoreError::InvalidVerdict)
        ));
        input.verdict = "ask".into();
        store
            .upsert_policy_domain_rule(&input)
            .expect("ask is in the approval vocabulary");
        input.domain = "undeclared".into();
        assert!(matches!(
            store.upsert_policy_domain_rule(&input),
            Err(PolicyDomainStoreError::InvalidDomain)
        ));
    }

    #[test]
    fn ladder_most_specific_wins_per_gate() {
        let store = fresh_store();
        let global = scope(PolicyScopeKind::Global, None);
        let workspace = scope(PolicyScopeKind::Workspace, Some("workspace_1"));
        let project = scope(PolicyScopeKind::Project, Some("project_1"));
        let agent = scope(PolicyScopeKind::Agent, Some("agent_1"));
        store
            .upsert_policy_domain_rule(&rule(global.clone(), "deny"))
            .unwrap();
        store
            .upsert_policy_domain_rule(&rule(workspace.clone(), "allow"))
            .unwrap();
        store
            .upsert_policy_domain_rule(&rule(project.clone(), "deny"))
            .unwrap();
        store
            .upsert_policy_domain_rule(&rule(agent.clone(), "allow"))
            .unwrap();

        assert_eq!(
            store
                .resolve_policy_domain("approval", "plexus.github_write", &context())
                .unwrap()
                .verdict,
            "allow",
            "agent scope must beat every broader scope"
        );
        store
            .delete_policy_domain_rule("approval", "plexus.github_write", &agent)
            .unwrap();
        assert_eq!(
            store
                .resolve_policy_domain("approval", "plexus.github_write", &context())
                .unwrap()
                .verdict,
            "deny",
            "project scope must beat workspace and global"
        );
        store
            .delete_policy_domain_rule("approval", "plexus.github_write", &project)
            .unwrap();
        assert_eq!(
            store
                .resolve_policy_domain("approval", "plexus.github_write", &context())
                .unwrap()
                .verdict,
            "allow",
            "workspace scope must beat global"
        );
    }

    #[test]
    fn no_rule_resolves_domain_default_closed_and_unknown_domain_resolves_closed_with_marker() {
        let store = fresh_store();
        let approval = store
            .resolve_policy_domain("approval", "plexus.github_write", &context())
            .unwrap();
        assert_eq!(approval.verdict, "deny");
        let unknown = store
            .resolve_policy_domain("not_declared", "plexus.github_write", &context())
            .unwrap();
        assert_eq!(unknown.verdict, UNKNOWN_DOMAIN_CLOSED_VERDICT);
        assert_eq!(unknown.revision, approval.revision);
    }

    #[test]
    fn every_policy_write_bumps_the_single_revision() {
        let store = fresh_store();
        assert_eq!(store.policy_revision().unwrap(), 0);
        let approval = store
            .upsert_policy_domain_rule(&rule(scope(PolicyScopeKind::Global, None), "allow"))
            .unwrap();
        assert_eq!(approval.revision_at_write, 1);
        assert_eq!(store.policy_revision().unwrap(), 1);

        store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Global,
                scope_key: String::new(),
                source_kind: WakeSourceKind::Schedule,
                source_key: String::new(),
                urgency_action: None,
                min_interval_ms: None,
                coalesce_window_ms: None,
                debounce_ms: None,
                debounce_cap_ms: None,
                quiet_start_local: None,
                quiet_end_local: None,
                quiet_zone: None,
                break_through: None,
                created_by: "user:chair".to_owned(),
                now: 1,
            })
            .unwrap();
        assert_eq!(store.policy_revision().unwrap(), 2);
        let resolved = store
            .resolve_policy_domain("approval", "plexus.github_write", &context())
            .unwrap();
        assert_eq!(resolved.revision, 2);
        assert_eq!(resolved.verdict, "allow");
    }

    fn park_github_write(store: &AlfonsoCoreStore) -> AskRequest {
        let ParkPolicyAskResult::Open(ask) = store
            .park_policy_ask(&ParkPolicyAskInput {
                domain: "approval".to_owned(),
                gate_id: "plexus.github_write".to_owned(),
                subject_agent_id: "agent_1".to_owned(),
                subject_session_id: "ses_subject".to_owned(),
                project_root: "/tmp/project".to_owned(),
                action_summary: "Push to main".to_owned(),
                asked_at_ms: 1,
            })
            .unwrap()
        else {
            panic!("expected a new parked ask");
        };
        ask
    }

    #[test]
    fn policy_answer_parser_accepts_only_direct_choices() {
        for (answer, verdict) in [
            ("allow", Some("allow")),
            (" deny ", Some("deny")),
            ("Allow.", Some("allow")),
            ("Please ALLOW this.", Some("allow")),
            ("please allow", Some("allow")),
            ("do not allow", Some("deny")),
            ("Don't allow this.", Some("deny")),
            ("never allow it", Some("deny")),
            ("No, don’t allow this.", Some("deny")),
            ("no, don't deny", None),
            ("allow or deny", None),
            ("Allow: do not deny.", None),
            ("Should we allow this?", None),
            ("Allow if the owner approves.", None),
            ("allowed", None),
        ] {
            assert_eq!(parse_policy_ask_verdict(answer), verdict, "{answer}");
        }
    }

    #[test]
    fn negated_policy_allow_authors_a_standing_deny() {
        let store = fresh_store();
        let ask = park_github_write(&store);
        let outcome = store
            .answer_parked_policy_ask(&ask.request_id, "Don't allow this.", 2, Some("user"))
            .unwrap();
        let Some(PolicyParkAnswerResult::Authored { rule, .. }) = outcome else {
            panic!("expected an authored rule, got {outcome:?}");
        };
        assert_eq!(rule.verdict, "deny");
        assert_eq!(
            store
                .resolve_policy_domain("approval", "plexus.github_write", &context())
                .unwrap()
                .verdict,
            "deny"
        );
    }

    #[test]
    fn ambiguous_policy_answer_keeps_the_ask_open_without_a_rule() {
        let store = fresh_store();
        let ask = park_github_write(&store);
        for (at, answer) in [(2, "Should we allow this?"), (3, "Allow or deny?")] {
            let outcome = store
                .answer_parked_policy_ask(&ask.request_id, answer, at, Some("user"))
                .unwrap();
            let Some(PolicyParkAnswerResult::Renudged(request)) = outcome else {
                panic!("expected the ask to stay open, got {outcome:?}");
            };
            assert!(request.answer.is_none());
            assert!(request.answered_at.is_none());
            assert_eq!(request.last_renudged_at, Some(at));
            assert_eq!(request.context, ask.context);
            assert_eq!(request.options, ask.options);
            assert!(store
                .list_policy_domain_rules("approval")
                .unwrap()
                .is_empty());
            assert_eq!(store.policy_revision().unwrap(), 0);
        }
        let outcome = store
            .answer_parked_policy_ask(&ask.request_id, "allow", 4, Some("user"))
            .unwrap();
        assert!(
            matches!(outcome, Some(PolicyParkAnswerResult::Authored { rule, .. }) if rule.verdict == "allow")
        );
    }
}
