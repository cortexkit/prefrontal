// Frozen cap-selection oracle: keep the pre-accounting algorithm for byte-for-byte tests.
use super::*;

pub(super) fn build_with_caps(
    mut input: PartitionAssessmentInput,
    caps: AssessmentCaps,
) -> Result<BuiltPartitionAssessment, String> {
    validate_identifier("fence_digest", &input.fence_digest)?;
    if !input.synthesis.disagreement_ratio.is_finite() {
        return Err("non-finite disagreement ratio".into());
    }
    input
        .verdicts
        .sort_by(|left, right| (left.round, &left.member_id).cmp(&(right.round, &right.member_id)));
    input.sentinels.sort();
    input.sentinels.dedup();
    stable_dedup(&mut input.residual_gaps);

    let mut truncation = TruncationRecordV1::default();
    let verdict_excess = input.verdicts.len().saturating_sub(caps.verdicts);
    if verdict_excess > 0 {
        input.verdicts.drain(0..verdict_excess);
        truncation.verdicts_dropped = verdict_excess as u32;
    }
    let mut verdicts = input
        .verdicts
        .into_iter()
        .map(|verdict| project_verdict(verdict, caps, &mut truncation))
        .collect::<Result<Vec<_>, _>>()?;

    let gap_excess = input.residual_gaps.len().saturating_sub(caps.residual_gaps);
    if gap_excess > 0 {
        input.residual_gaps.drain(0..gap_excess);
        truncation.residual_gaps_dropped += gap_excess as u32;
    }
    for gap in &mut input.residual_gaps {
        truncation.text_bytes_dropped += truncate_utf8_prefix(gap, caps.text_field_bytes) as u64;
    }
    input.residual_gaps.sort();

    let mut matrix = matrix_projection(input.synthesis)?;
    let mut assessment = PartitionAssessmentV1 {
        schema_version: 1,
        partition_id: input.partition_id,
        generation: input.generation,
        fence_digest: input.fence_digest,
        verdicts: std::mem::take(&mut verdicts),
        matrix: matrix.clone(),
        sentinels: input.sentinels,
        residual_gaps: input.residual_gaps,
        truncation,
    };

    while serialized_len(&assessment)? > caps.total_bytes {
        if !assessment.residual_gaps.is_empty() {
            assessment.residual_gaps.remove(0);
            assessment.truncation.residual_gaps_dropped += 1;
            continue;
        }
        if let Some(verdict) = assessment
            .verdicts
            .iter_mut()
            .find(|verdict| !verdict.claims.is_empty())
        {
            verdict.claims.remove(0);
            verdict.stance_summary = stance_summary(&verdict.claims);
            assessment.truncation.claims_dropped += 1;
            continue;
        }
        if !assessment.verdicts.is_empty() {
            assessment.verdicts.remove(0);
            assessment.truncation.verdicts_dropped += 1;
            continue;
        }
        if drop_oldest_matrix_entry(&mut matrix) {
            assessment.truncation.matrix_entries_dropped += 1;
            assessment.matrix = matrix.clone();
            continue;
        }
        return Err("assessment metadata exceeds the total byte cap".into());
    }
    finish(assessment)
}

fn project_verdict(
    verdict: ProcessedVerdict,
    caps: AssessmentCaps,
    truncation: &mut TruncationRecordV1,
) -> Result<VerdictProjectionV1, String> {
    validate_identifier("member_id", &verdict.member_id)?;
    let mut claims = verdict
        .claims
        .into_iter()
        .map(|claim| {
            validate_identifier("claim_id", &claim.claim.id)?;
            if let Some(target) = claim.claim.target_claim_id.as_deref() {
                validate_identifier("target_claim_id", target)?;
            }
            if !claim.claim.confidence.is_finite() {
                return Err("non-finite claim confidence".into());
            }
            let mut statement = claim.claim.statement;
            truncation.text_bytes_dropped +=
                truncate_utf8_prefix(&mut statement, caps.text_field_bytes) as u64;
            Ok(ClaimProjectionV1 {
                claim_id: claim.claim.id,
                statement,
                stance: claim.claim.stance,
                target_claim_id: claim.claim.target_claim_id,
                confidence: CanonicalFloatV1::from_f64(claim.claim.confidence),
                basis_weight: claim.basis_weight,
                stale_basis: claim.stale_basis,
                ingest_rejected: claim.ingest_rejected,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    claims.sort_by(|left, right| left.claim_id.cmp(&right.claim_id));
    let claim_excess = claims.len().saturating_sub(caps.claims_per_verdict);
    if claim_excess > 0 {
        claims.drain(0..claim_excess);
        truncation.claims_dropped += claim_excess as u32;
    }

    let mut residual_gaps = verdict.residual_gaps;
    stable_dedup(&mut residual_gaps);
    let gap_excess = residual_gaps.len().saturating_sub(caps.residual_gaps);
    if gap_excess > 0 {
        residual_gaps.drain(0..gap_excess);
        truncation.residual_gaps_dropped += gap_excess as u32;
    }
    for gap in &mut residual_gaps {
        truncation.text_bytes_dropped += truncate_utf8_prefix(gap, caps.text_field_bytes) as u64;
    }
    residual_gaps.sort();
    let mut narrative = verdict.narrative;
    truncation.text_bytes_dropped +=
        truncate_utf8_prefix(&mut narrative, caps.text_field_bytes) as u64;

    let mut projection = VerdictProjectionV1 {
        member_id: verdict.member_id,
        round: verdict.round,
        verdict_status: verdict.verdict_status,
        stance_summary: stance_summary(&claims),
        claims,
        residual_gaps,
        narrative,
    };
    while serialized_len(&projection)? > caps.verdict_bytes {
        if !projection.residual_gaps.is_empty() {
            projection.residual_gaps.remove(0);
            truncation.residual_gaps_dropped += 1;
        } else if !projection.claims.is_empty() {
            projection.claims.remove(0);
            projection.stance_summary = stance_summary(&projection.claims);
            truncation.claims_dropped += 1;
        } else if !projection.narrative.is_empty() {
            let old_len = projection.narrative.len();
            let new_limit = old_len.saturating_sub(512);
            truncate_utf8_prefix(&mut projection.narrative, new_limit);
            truncation.text_bytes_dropped += (old_len - projection.narrative.len()) as u64;
        } else {
            return Err("verdict identity exceeds the per-verdict byte cap".into());
        }
    }
    Ok(projection)
}

fn drop_oldest_matrix_entry(matrix: &mut MatrixProjectionV1) -> bool {
    if !matrix.stance_edges.is_empty() {
        matrix.stance_edges.remove(0);
    } else if !matrix.claim_overlap.is_empty() {
        matrix.claim_overlap.remove(0);
    } else if !matrix.citation_health.is_empty() {
        matrix.citation_health.remove(0);
    } else if !matrix.unresolved_targets.is_empty() {
        matrix.unresolved_targets.remove(0);
    } else if !matrix.synthesis_sentinels.is_empty() {
        matrix.synthesis_sentinels.remove(0);
    } else {
        return false;
    }
    true
}
