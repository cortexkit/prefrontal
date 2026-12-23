use prefrontal_base::{clock::now_ms, op_error::ManagerOpError};
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::{
    process_verdicts, BasedOnToken, ConsultKind, ConsultPhase, ConsultSnapshot, LlmAttemptRecord,
    LlmAttemptState, MemberVerdict, MemberVerdictRecord, PanelRoundRecord, VerdictClaim,
    VerdictStatus,
};
use prefrontal_core_store::PartialMemberVerdictOutcome;
use serde_json::Value;

use crate::campaign::CampaignPorts;
use crate::consult::query_items::attempt_error_code;
use crate::spec::runtime::evidence_statuses;

fn failed_or_dead(attempt: &LlmAttemptRecord) -> bool {
    matches!(
        attempt.state,
        LlmAttemptState::Failed | LlmAttemptState::Dead
    )
}

fn is_partial(row: &MemberVerdictRecord) -> bool {
    serde_json::from_str::<Value>(&row.verdict_json)
        .is_ok_and(|value| value["verdict_status"] == "partial")
}

pub(super) fn owns_partial(attempt: &LlmAttemptRecord, verdicts: &[MemberVerdictRecord]) -> bool {
    failed_or_dead(attempt)
        && verdicts.iter().any(|row| {
            row.attempt_id == attempt.attempt_id
                && row.round == attempt.round
                && row.member_key == attempt.subject_key
                && is_partial(row)
        })
}

pub(in crate::consult::runtime) fn partial_attempts(
    snapshot: &ConsultSnapshot,
) -> impl Iterator<Item = &LlmAttemptRecord> {
    snapshot.attempts.iter().filter(|attempt| {
        snapshot.consult.kind == ConsultKind::Verdict
            && attempt.phase == ConsultPhase::Fanout
            && owns_partial(attempt, &snapshot.member_verdicts)
    })
}

pub(super) fn record_dropped_partials<'a>(
    ports: &dyn CampaignPorts,
    panel: &PanelRoundRecord,
    dropped: Vec<(usize, &'a LlmAttemptRecord)>,
    canonical: &mut [Option<&'a LlmAttemptRecord>],
) -> Result<bool, ManagerOpError> {
    let store = ports.store();
    let mut evidence = None;
    for (slot, leaf) in dropped.into_iter().filter(|(_, leaf)| failed_or_dead(leaf)) {
        let claims = store
            .list_seat_record_items(&leaf.attempt_id)
            .map_err(ManagerOpError::store)?
            .into_iter()
            .filter(|item| !item.withdrawn)
            .map(|item| serde_json::from_str::<VerdictClaim>(&item.body_json))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| ManagerOpError::corrupt(format!("recorded claim: {error}")))?;
        if claims.is_empty() {
            continue;
        }
        if evidence.is_none() {
            let records = store
                .list_consult_evidence(&leaf.consult_id, None)
                .map_err(ManagerOpError::store)?;
            evidence = Some(evidence_statuses(&records));
        }
        let round = u32::try_from(leaf.round)
            .map_err(|_| ManagerOpError::corrupt("partial verdict has an invalid panel round"))?;
        let reason = attempt_error_code(leaf).unwrap_or_else(|| leaf.state.token().to_string());
        let verdict = MemberVerdict {
            member_id: leaf.subject_key.clone(),
            round,
            verdict_status: VerdictStatus::Partial,
            based_on: BasedOnToken::PackageRound(round),
            basis_watermark: panel.evidence_watermark,
            claims,
            residual_gaps: vec![format!(
                "The seat stopped before it submitted ({reason}). Only the claims it recorded are here; it may have checked more than it recorded."
            )],
            narrative: String::new(),
        };
        let processed = process_verdicts(
            std::slice::from_ref(&verdict),
            evidence.as_deref().unwrap_or_default(),
        );
        let body = serde_json::to_string(&verdict)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let flags = serde_json::to_string(&processed[0].ingest_flags)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        match store
            .record_partial_member_verdict(
                &leaf.attempt_id,
                &leaf.subject_key,
                &body,
                &flags,
                now_ms(),
            )
            .map_err(ManagerOpError::store)?
        {
            PartialMemberVerdictOutcome::Recorded => canonical[slot] = Some(leaf),
            PartialMemberVerdictOutcome::PanelNotSettled => return Ok(false),
        }
    }
    Ok(true)
}
