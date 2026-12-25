//! Parks a policy ask for tests. No operation parks one any more, but a person
//! can still answer the ones parked earlier.

use prefrontal_core::ask::types::{
    AskAnswerKind, AskOption, AskRecipientKind, AskSilencePolicy, AskUrgency, RecordAskInput,
    SilencePolicyMode,
};

use super::*;
use crate::ask::record_ask_conn;

pub struct ParkPolicyAskInput {
    pub domain: String,
    pub gate_id: String,
    pub subject_agent_id: String,
    pub subject_session_id: String,
    pub project_root: String,
    pub action_summary: String,
    pub asked_at_ms: i64,
}

impl AlfonsoCoreStore {
    pub fn park_policy_ask(
        &self,
        input: &ParkPolicyAskInput,
    ) -> Result<AskRequest, PolicyDomainStoreError> {
        self.with_conn(|conn| {
            let transaction = crate::board_generations::transaction(conn)?;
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
                        [
                            ("allow", "Allow this action at the policy gate."),
                            ("deny", "Deny this action at the policy gate."),
                        ]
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
            Ok(request)
        })
        .map_err(storage_error)
    }
}
