use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use super::evidence::canonical_json_bytes;
use super::matrix::{assess_synthesis, process_verdicts};
use super::types::{
    CitationHealth, ClaimBasisWeight, ClaimStance, ConsultClass, EvidenceStatus, MemberVerdict,
    MemberVerdictRecord, ProcessedVerdict, StanceEdge, SynthesisAssessment, SynthesisSentinel,
    UnresolvedTarget, VerdictStatus,
};

mod sizes;
use sizes::{assessment_size, ArraySize, MatrixSize, SizedVerdict};

#[cfg(test)]
#[path = "assessment_legacy.rs"]
mod legacy;

pub const MAX_ASSESSMENT_VERDICTS: usize = 32;
pub const MAX_CLAIMS_PER_VERDICT: usize = 32;
pub const MAX_VERDICT_BYTES: usize = 16 * 1024;
pub const MAX_ASSESSMENT_BYTES: usize = 128 * 1024;
pub const MAX_RESIDUAL_GAPS: usize = 128;
pub const MAX_ASSESSMENT_IDENTIFIER_BYTES: usize = 256;
pub const MAX_ASSESSMENT_TEXT_FIELD_BYTES: usize = 8 * 1024;

/// A float that keeps its JSON numeric form only when serde_json can parse it back exactly.
/// Values whose parser and serializer disagree are encoded as decimal strings instead.
#[derive(Debug, Clone, PartialEq)]
pub enum CanonicalFloatV1 {
    Number(f64),
    Text(String),
}

impl CanonicalFloatV1 {
    fn from_f64(value: f64) -> Self {
        let typed = serde_json::to_value(value).expect("finite f64 serializes");
        let canonical = canonical_json_bytes(&typed);
        let reparsed: serde_json::Value =
            serde_json::from_slice(&canonical).expect("canonical number parses");
        if reparsed == typed {
            Self::Number(value)
        } else {
            Self::Text(String::from_utf8(canonical).expect("canonical JSON is UTF-8"))
        }
    }
}

impl Serialize for CanonicalFloatV1 {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Number(value) => serializer.serialize_f64(*value),
            Self::Text(value) => serializer.serialize_str(value),
        }
    }
}

impl<'de> Deserialize<'de> for CanonicalFloatV1 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct CanonicalFloatVisitor;

        impl<'de> serde::de::Visitor<'de> for CanonicalFloatVisitor {
            type Value = CanonicalFloatV1;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a finite JSON number or canonical decimal string")
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                if value.is_finite() {
                    Ok(CanonicalFloatV1::Number(value))
                } else {
                    Err(E::custom("non-finite float"))
                }
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                self.visit_f64(value as f64)
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                self.visit_f64(value as f64)
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(CanonicalFloatV1::Text(value.to_owned()))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(CanonicalFloatV1::Text(value))
            }
        }

        deserializer.deserialize_any(CanonicalFloatVisitor)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChildFailureReasonV1 {
    MemberDied,
    PanelExhausted,
    PhaseStateLost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionDegradedReasonV1 {
    PackageBudget,
    MergePressure,
    MaxSplitDepth,
    ContextFit,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "sentinel", content = "reason", rename_all = "snake_case")]
pub enum AssessmentSentinelV1 {
    ChildFailed(ChildFailureReasonV1),
    PartitionDegraded(PartitionDegradedReasonV1),
    PartitionFallbackSplit,
    ScopeDriftQualified,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StanceSummaryV1 {
    pub support: u32,
    pub refine: u32,
    pub reject: u32,
    pub uncertain: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClaimProjectionV1 {
    pub claim_id: String,
    pub statement: String,
    pub stance: ClaimStance,
    pub target_claim_id: Option<String>,
    pub confidence: CanonicalFloatV1,
    pub basis_weight: ClaimBasisWeight,
    pub stale_basis: bool,
    pub ingest_rejected: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VerdictProjectionV1 {
    #[cfg_attr(test, serde(serialize_with = "count_verdict_serialization"))]
    pub member_id: String,
    pub round: u32,
    pub verdict_status: VerdictStatus,
    pub stance_summary: StanceSummaryV1,
    pub claims: Vec<ClaimProjectionV1>,
    pub residual_gaps: Vec<String>,
    pub narrative: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClaimOverlapProjectionV1 {
    pub left_claim_id: String,
    pub left_member_id: String,
    pub right_claim_id: String,
    pub right_member_id: String,
    pub jaccard: CanonicalFloatV1,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MatrixProjectionV1 {
    pub stance_edges: Vec<StanceEdge>,
    pub claim_overlap: Vec<ClaimOverlapProjectionV1>,
    pub citation_health: Vec<CitationHealth>,
    pub unresolved_targets: Vec<UnresolvedTarget>,
    pub synthesis_sentinels: Vec<SynthesisSentinel>,
    pub disagreement_ratio: CanonicalFloatV1,
}

impl MatrixProjectionV1 {
    fn empty() -> Self {
        Self {
            stance_edges: Vec::new(),
            claim_overlap: Vec::new(),
            citation_health: Vec::new(),
            unresolved_targets: Vec::new(),
            synthesis_sentinels: Vec::new(),
            disagreement_ratio: CanonicalFloatV1::from_f64(0.0),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TruncationRecordV1 {
    pub verdicts_dropped: u32,
    pub claims_dropped: u32,
    pub residual_gaps_dropped: u32,
    pub matrix_entries_dropped: u32,
    pub text_bytes_dropped: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitionAssessmentV1 {
    #[cfg_attr(test, serde(serialize_with = "count_assessment_serialization"))]
    pub schema_version: u16,
    pub partition_id: u32,
    pub generation: u32,
    pub fence_digest: String,
    pub verdicts: Vec<VerdictProjectionV1>,
    pub matrix: MatrixProjectionV1,
    pub sentinels: Vec<AssessmentSentinelV1>,
    pub residual_gaps: Vec<String>,
    pub truncation: TruncationRecordV1,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BuiltPartitionAssessment {
    pub assessment: PartitionAssessmentV1,
    pub canonical_json: String,
    pub digest: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionAssessmentInput {
    pub partition_id: u32,
    pub generation: u32,
    pub fence_digest: String,
    pub verdicts: Vec<ProcessedVerdict>,
    pub synthesis: SynthesisAssessment,
    pub sentinels: Vec<AssessmentSentinelV1>,
    pub residual_gaps: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionAssessmentRowsInput {
    pub partition_id: u32,
    pub generation: u32,
    pub fence_digest: String,
    pub verdict_rows: Vec<MemberVerdictRecord>,
    pub evidence_statuses: Vec<EvidenceStatus>,
    pub consult_class: ConsultClass,
    pub gatherer_failed: bool,
    pub surviving_members: usize,
    pub panel_of_one: bool,
    pub sentinels: Vec<AssessmentSentinelV1>,
    pub residual_gaps: Vec<String>,
}

#[derive(Debug, Clone, Copy)]
struct AssessmentCaps {
    verdicts: usize,
    claims_per_verdict: usize,
    verdict_bytes: usize,
    total_bytes: usize,
    residual_gaps: usize,
    text_field_bytes: usize,
}

impl Default for AssessmentCaps {
    fn default() -> Self {
        Self {
            verdicts: MAX_ASSESSMENT_VERDICTS,
            claims_per_verdict: MAX_CLAIMS_PER_VERDICT,
            verdict_bytes: MAX_VERDICT_BYTES,
            total_bytes: MAX_ASSESSMENT_BYTES,
            residual_gaps: MAX_RESIDUAL_GAPS,
            text_field_bytes: MAX_ASSESSMENT_TEXT_FIELD_BYTES,
        }
    }
}

pub fn build_partition_assessment(
    input: PartitionAssessmentInput,
) -> Result<BuiltPartitionAssessment, String> {
    build_with_caps(input, AssessmentCaps::default())
}

pub fn build_partition_assessment_from_rows(
    input: PartitionAssessmentRowsInput,
) -> Result<BuiltPartitionAssessment, String> {
    let mut verdicts = input
        .verdict_rows
        .iter()
        .map(|row| {
            let verdict: MemberVerdict = serde_json::from_str(&row.verdict_json)
                .map_err(|error| format!("member verdict {}: {error}", row.attempt_id))?;
            if i64::from(verdict.round) != row.round {
                return Err(format!(
                    "member verdict {} round does not match its canonical row",
                    row.attempt_id
                ));
            }
            Ok(verdict)
        })
        .collect::<Result<Vec<_>, String>>()?;
    verdicts
        .sort_by(|left, right| (left.round, &left.member_id).cmp(&(right.round, &right.member_id)));
    let processed = process_verdicts(&verdicts, &input.evidence_statuses);
    let synthesis = assess_synthesis(
        input.consult_class,
        &processed,
        input.gatherer_failed,
        input.surviving_members,
        input.panel_of_one,
    );
    let mut residual_gaps = input.residual_gaps;
    residual_gaps.extend(
        processed
            .iter()
            .flat_map(|verdict| verdict.residual_gaps.iter().cloned()),
    );
    build_partition_assessment(PartitionAssessmentInput {
        partition_id: input.partition_id,
        generation: input.generation,
        fence_digest: input.fence_digest,
        verdicts: processed,
        synthesis,
        sentinels: input.sentinels,
        residual_gaps,
    })
}

pub fn build_failed_partition_assessment(
    partition_id: u32,
    generation: u32,
    fence_digest: String,
    reason: ChildFailureReasonV1,
) -> Result<BuiltPartitionAssessment, String> {
    validate_identifier("fence_digest", &fence_digest)?;
    finish(PartitionAssessmentV1 {
        schema_version: 1,
        partition_id,
        generation,
        fence_digest,
        verdicts: Vec::new(),
        matrix: MatrixProjectionV1::empty(),
        sentinels: vec![AssessmentSentinelV1::ChildFailed(reason)],
        residual_gaps: Vec::new(),
        truncation: TruncationRecordV1::default(),
    })
}

fn build_with_caps(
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
    let mut matrix_size = MatrixSize::new(&matrix)?;
    let mut gaps_size = ArraySize::new(&input.residual_gaps)?;
    let mut verdict_bytes = verdicts.iter().map(SizedVerdict::len).sum::<usize>();
    let mut verdict_start = 0;
    let fixed_bytes = assessment_size(
        input.partition_id,
        input.generation,
        &input.fence_digest,
        &input.sentinels,
    )?;

    while fixed_bytes
        + sizes::array_size(verdict_bytes, verdicts.len() - verdict_start)
        + matrix_size.len()
        + gaps_size.len()
        + sizes::truncation_size(&truncation)
        > caps.total_bytes
    {
        if gaps_size.drop_first() {
            truncation.residual_gaps_dropped += 1;
            continue;
        }
        if let Some(verdict) = verdicts[verdict_start..]
            .iter_mut()
            .find(|verdict| verdict.has_claims())
        {
            let before = verdict.len();
            verdict.drop_claim();
            verdict_bytes -= before - verdict.len();
            truncation.claims_dropped += 1;
            continue;
        }
        if let Some(verdict) = verdicts.get(verdict_start) {
            verdict_bytes -= verdict.len();
            verdict_start += 1;
            truncation.verdicts_dropped += 1;
            continue;
        }
        if matrix_size.drop_first() {
            truncation.matrix_entries_dropped += 1;
            continue;
        }
        return Err("assessment metadata exceeds the total byte cap".into());
    }
    matrix_size.retain(&mut matrix);
    gaps_size.retain(&mut input.residual_gaps);
    let assessment = PartitionAssessmentV1 {
        schema_version: 1,
        partition_id: input.partition_id,
        generation: input.generation,
        fence_digest: input.fence_digest,
        verdicts: verdicts
            .into_iter()
            .skip(verdict_start)
            .map(SizedVerdict::finish)
            .collect(),
        matrix,
        sentinels: input.sentinels,
        residual_gaps: input.residual_gaps,
        truncation,
    };

    finish(assessment)
}

fn project_verdict(
    verdict: ProcessedVerdict,
    caps: AssessmentCaps,
    truncation: &mut TruncationRecordV1,
) -> Result<SizedVerdict, String> {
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

    let projection = VerdictProjectionV1 {
        member_id: verdict.member_id,
        round: verdict.round,
        verdict_status: verdict.verdict_status,
        stance_summary: stance_summary(&claims),
        claims,
        residual_gaps,
        narrative,
    };
    let mut projection = SizedVerdict::new(projection)?;
    while projection.len() > caps.verdict_bytes {
        if projection.drop_gap() {
            truncation.residual_gaps_dropped += 1;
        } else if projection.has_claims() {
            projection.drop_claim();
            truncation.claims_dropped += 1;
        } else if let Some(dropped) = projection.trim_narrative() {
            truncation.text_bytes_dropped += dropped as u64;
        } else {
            return Err("verdict identity exceeds the per-verdict byte cap".into());
        }
    }
    Ok(projection)
}

fn matrix_projection(synthesis: SynthesisAssessment) -> Result<MatrixProjectionV1, String> {
    let mut stance_edges = synthesis.matrix.stance_edges;
    stance_edges.sort_by(|left, right| {
        (
            &left.source_member_id,
            &left.source_claim_id,
            &left.target_claim_id,
        )
            .cmp(&(
                &right.source_member_id,
                &right.source_claim_id,
                &right.target_claim_id,
            ))
    });
    let mut claim_overlap = synthesis
        .matrix
        .evidence_overlap
        .into_iter()
        .map(|cell| {
            if !cell.jaccard.is_finite() {
                return Err("non-finite claim overlap".into());
            }
            Ok(ClaimOverlapProjectionV1 {
                left_claim_id: cell.left_claim_id,
                left_member_id: cell.left_member_id,
                right_claim_id: cell.right_claim_id,
                right_member_id: cell.right_member_id,
                jaccard: CanonicalFloatV1::from_f64(cell.jaccard),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    claim_overlap.sort_by(|left, right| {
        (
            &left.left_member_id,
            &left.left_claim_id,
            &left.right_member_id,
            &left.right_claim_id,
        )
            .cmp(&(
                &right.left_member_id,
                &right.left_claim_id,
                &right.right_member_id,
                &right.right_claim_id,
            ))
    });
    let mut citation_health = synthesis.matrix.citation_health;
    citation_health.sort_by(|left, right| {
        (&left.member_id, &left.claim_id).cmp(&(&right.member_id, &right.claim_id))
    });
    let mut unresolved_targets = synthesis.matrix.unresolved_targets;
    unresolved_targets.sort_by(|left, right| {
        (
            &left.source_member_id,
            &left.source_claim_id,
            &left.target_claim_id,
        )
            .cmp(&(
                &right.source_member_id,
                &right.source_claim_id,
                &right.target_claim_id,
            ))
    });
    for target in &mut unresolved_targets {
        target.candidate_member_ids.sort();
        target.candidate_member_ids.dedup();
    }
    let mut synthesis_sentinels = synthesis.sentinels;
    synthesis_sentinels.sort();
    synthesis_sentinels.dedup();
    Ok(MatrixProjectionV1 {
        stance_edges,
        claim_overlap,
        citation_health,
        unresolved_targets,
        synthesis_sentinels,
        disagreement_ratio: CanonicalFloatV1::from_f64(synthesis.disagreement_ratio),
    })
}

fn stance_summary(claims: &[ClaimProjectionV1]) -> StanceSummaryV1 {
    let mut summary = StanceSummaryV1 {
        support: 0,
        refine: 0,
        reject: 0,
        uncertain: 0,
    };
    for claim in claims {
        match claim.stance {
            ClaimStance::Support => summary.support += 1,
            ClaimStance::Refine => summary.refine += 1,
            ClaimStance::Reject => summary.reject += 1,
            ClaimStance::Uncertain => summary.uncertain += 1,
        }
    }
    summary
}

fn stable_dedup(values: &mut Vec<String>) {
    let mut seen = std::collections::BTreeSet::new();
    values.retain(|value| seen.insert(value.clone()));
}

fn validate_identifier(label: &str, value: &str) -> Result<(), String> {
    if value.is_empty() || value.len() > MAX_ASSESSMENT_IDENTIFIER_BYTES {
        return Err(format!("{label} is empty or exceeds its byte cap"));
    }
    Ok(())
}

fn truncate_utf8_prefix(value: &mut String, max_bytes: usize) -> usize {
    if value.len() <= max_bytes {
        return 0;
    }
    let old_len = value.len();
    let mut boundary = max_bytes;
    while boundary > 0 && !value.is_char_boundary(boundary) {
        boundary -= 1;
    }
    value.truncate(boundary);
    old_len - value.len()
}

fn serialized_len(value: &impl Serialize) -> Result<usize, String> {
    let mut writer = sizes::ByteCounter::default();
    serde_json::to_writer(&mut writer, value).map_err(|error| error.to_string())?;
    Ok(writer.0)
}

#[cfg(test)]
thread_local! {
    static FULL_SERIALIZATIONS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(test)]
fn count_assessment_serialization<S: Serializer>(
    value: &u16,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    FULL_SERIALIZATIONS.with(|count| {
        let (assessments, verdicts) = count.get();
        count.set((assessments + 1, verdicts));
    });
    value.serialize(serializer)
}

#[cfg(test)]
fn count_verdict_serialization<S: Serializer>(
    value: &str,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    FULL_SERIALIZATIONS.with(|count| {
        let (assessments, verdicts) = count.get();
        count.set((assessments, verdicts + 1));
    });
    value.serialize(serializer)
}

fn finish(assessment: PartitionAssessmentV1) -> Result<BuiltPartitionAssessment, String> {
    let value = serde_json::to_value(&assessment).map_err(|error| error.to_string())?;
    let bytes = canonical_json_bytes(&value);
    let canonical_json = String::from_utf8(bytes.clone()).expect("canonical JSON is UTF-8");
    // Keep the typed assessment aligned with canonical number parsing so the store can verify
    // that its JSON payload and typed representation describe the same value.
    let assessment = serde_json::from_str(&canonical_json).map_err(|error| error.to_string())?;
    let digest = Sha256::digest(&bytes);
    Ok(BuiltPartitionAssessment {
        assessment,
        canonical_json,
        digest: format!("{digest:x}"),
    })
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::Value;

    use super::*;
    use crate::consult::{
        AgreementMatrix, ClaimBasisWeight, EvidenceOverlapCell, ProcessedClaim, VerdictClaim,
        VerdictIngestFlags,
    };

    fn processed_verdict(member_id: String, round: u32, claim_count: usize) -> ProcessedVerdict {
        ProcessedVerdict {
            member_id: member_id.clone(),
            round,
            verdict_status: VerdictStatus::Final,
            basis_watermark: 1,
            claims: (0..claim_count)
                .map(|index| ProcessedClaim {
                    member_id: member_id.clone(),
                    round,
                    claim: VerdictClaim {
                        id: format!("claim-{index:03}"),
                        statement: format!("statement {index}"),
                        stance: if index % 2 == 0 {
                            ClaimStance::Support
                        } else {
                            ClaimStance::Reject
                        },
                        target_claim_id: None,
                        confidence: 0.8,
                        evidence_refs: vec![format!("secret-evidence-{index}")],
                        contra_evidence_refs: Vec::new(),
                    },
                    ingest_rejected: false,
                    rejected_evidence_refs: vec![format!("rejected-{index}")],
                    stale_basis: false,
                    stale_evidence_refs: Vec::new(),
                    basis_weight: ClaimBasisWeight::Full,
                })
                .collect(),
            ingest_flags: vec![VerdictIngestFlags {
                claim_id: "claim-000".into(),
                rejected_evidence_refs: vec!["secret-evidence".into()],
            }],
            residual_gaps: vec!["gap".into()],
            narrative: "member testimony may quote package text".into(),
        }
    }

    fn synthesis() -> SynthesisAssessment {
        SynthesisAssessment {
            matrix: AgreementMatrix {
                stance_edges: Vec::new(),
                evidence_overlap: vec![EvidenceOverlapCell {
                    left_claim_id: "left".into(),
                    left_member_id: "a".into(),
                    right_claim_id: "right".into(),
                    right_member_id: "b".into(),
                    jaccard: 0.5,
                }],
                citation_health: Vec::new(),
                unresolved_targets: Vec::new(),
            },
            sentinels: vec![SynthesisSentinel::EvidenceInsufficient],
            disagreement_ratio: 0.25,
        }
    }

    fn input(verdicts: Vec<ProcessedVerdict>) -> PartitionAssessmentInput {
        PartitionAssessmentInput {
            partition_id: 1,
            generation: 0,
            fence_digest: "f".repeat(64),
            verdicts,
            synthesis: synthesis(),
            sentinels: vec![AssessmentSentinelV1::PartitionFallbackSplit],
            residual_gaps: vec!["global gap".into()],
        }
    }

    proptest! {
        #[test]
        fn assessment_digest_is_byte_reproducible(
            rounds in prop::collection::vec(0_u32..4, 1..12),
            claims in 0_usize..12,
        ) {
            let verdicts = rounds.into_iter().enumerate().map(|(index, round)| {
                processed_verdict(format!("member-{index:02}"), round, claims)
            }).collect::<Vec<_>>();
            let first = build_partition_assessment(input(verdicts.clone())).unwrap();
            let second = build_partition_assessment(input(verdicts)).unwrap();
            prop_assert_eq!(first.digest, second.digest);
            prop_assert_eq!(first.canonical_json, second.canonical_json);
        }
    }

    proptest! {
        #[test]
        fn generated_partition_assessments_have_idempotent_canonical_bytes(
            disagreement_ratio in any::<f64>().prop_filter("finite disagreement ratio", |value| value.is_finite()),
            claim_overlap in any::<f64>().prop_filter("finite claim overlap", |value| value.is_finite()),
            text_bytes_dropped in any::<u64>(),
        ) {
            let numeric_value = serde_json::json!({
                "disagreement_ratio": disagreement_ratio,
                "claim_overlap": claim_overlap,
                "text_bytes_dropped": text_bytes_dropped,
            });
            let canonical = canonical_json_bytes(&numeric_value);
            let reparsed: Value = serde_json::from_slice(&canonical).unwrap();
            prop_assert_eq!(&canonical_json_bytes(&reparsed), &canonical);

            let mut assessment_input = input(Vec::new());
            assessment_input.synthesis.disagreement_ratio = disagreement_ratio;
            assessment_input.synthesis.matrix.evidence_overlap[0].jaccard = claim_overlap;
            let mut assessment = build_partition_assessment(assessment_input).unwrap().assessment;
            assessment.truncation.text_bytes_dropped = text_bytes_dropped;
            let built = finish(assessment).unwrap();
            let reparsed: Value = serde_json::from_str(&built.canonical_json).unwrap();
            prop_assert_eq!(reparsed, serde_json::to_value(&built.assessment).unwrap());
            let reparsed: Value = serde_json::from_str(&built.canonical_json).unwrap();
            let round_tripped = String::from_utf8(canonical_json_bytes(&reparsed)).unwrap();

            prop_assert_eq!(&round_tripped, &built.canonical_json);
            prop_assert_eq!(
                super::super::evidence::payload_digest(&built.canonical_json).unwrap(),
                built.digest
            );
        }
    }

    #[test]
    fn partition_assessment_build_outputs_round_trip_through_their_digests() {
        let mut outputs = [
            ChildFailureReasonV1::MemberDied,
            ChildFailureReasonV1::PanelExhausted,
            ChildFailureReasonV1::PhaseStateLost,
        ]
        .into_iter()
        .map(|reason| {
            (
                format!("failed child: {reason:?}"),
                build_failed_partition_assessment(1, 0, "f".repeat(64), reason).unwrap(),
            )
        })
        .collect::<Vec<_>>();
        for panel_of_one in [false, true] {
            outputs.push((
                format!("empty rows with panel_of_one={panel_of_one}"),
                build_partition_assessment_from_rows(PartitionAssessmentRowsInput {
                    partition_id: 1,
                    generation: 0,
                    fence_digest: "f".repeat(64),
                    verdict_rows: Vec::new(),
                    evidence_statuses: Vec::new(),
                    consult_class: ConsultClass::Audit,
                    gatherer_failed: false,
                    surviving_members: 1,
                    panel_of_one,
                    sentinels: Vec::new(),
                    residual_gaps: Vec::new(),
                })
                .unwrap(),
            ));
        }
        for ratio in [0.0, 1.0, 1.0 / 3.0] {
            let mut ratio_input = input(Vec::new());
            ratio_input.synthesis.disagreement_ratio = ratio;
            outputs.push((
                format!("explicit disagreement ratio {ratio:?}"),
                build_partition_assessment(ratio_input).unwrap(),
            ));
        }

        for (shape, built) in outputs {
            let reparsed: Value = serde_json::from_str(&built.canonical_json).unwrap();
            let round_tripped = String::from_utf8(canonical_json_bytes(&reparsed)).unwrap();
            assert_eq!(
                round_tripped, built.canonical_json,
                "canonical bytes diverged for {shape}"
            );
            assert_eq!(
                super::super::evidence::payload_digest(&built.canonical_json).unwrap(),
                built.digest,
                "digest diverged for {shape}"
            );
        }
    }

    #[test]
    fn row_builder_runs_the_canonical_verdict_and_matrix_pipeline() {
        let verdict = MemberVerdict {
            member_id: "member-a".into(),
            round: 0,
            verdict_status: VerdictStatus::Final,
            based_on: crate::consult::BasedOnToken::Watermark(0),
            basis_watermark: 0,
            claims: vec![VerdictClaim {
                id: "claim-a".into(),
                statement: "finding".into(),
                stance: ClaimStance::Support,
                target_claim_id: None,
                confidence: 0.9,
                evidence_refs: Vec::new(),
                contra_evidence_refs: Vec::new(),
            }],
            residual_gaps: vec!["row gap".into()],
            narrative: "canonical testimony".into(),
        };
        let built = build_partition_assessment_from_rows(PartitionAssessmentRowsInput {
            partition_id: 1,
            generation: 0,
            fence_digest: "f".repeat(64),
            verdict_rows: vec![MemberVerdictRecord {
                round: 0,
                member_key: "slot0:member-a".into(),
                attempt_id: "attempt-a".into(),
                verdict_json: serde_json::to_string(&verdict).unwrap(),
                based_on: 0,
                ingest_flags_json: "[]".into(),
            }],
            evidence_statuses: Vec::new(),
            consult_class: ConsultClass::Audit,
            gatherer_failed: false,
            surviving_members: 1,
            panel_of_one: true,
            sentinels: Vec::new(),
            residual_gaps: Vec::new(),
        })
        .unwrap();
        assert_eq!(built.assessment.verdicts.len(), 1);
        assert_eq!(built.assessment.verdicts[0].member_id, "member-a");
        assert_eq!(built.assessment.residual_gaps, ["row gap"]);
        assert!(built.assessment.matrix.citation_health[0].cites_nothing);
    }

    #[test]
    fn truncation_drops_canonical_oldest_entries_deterministically() {
        let caps = AssessmentCaps {
            verdicts: 2,
            claims_per_verdict: 2,
            verdict_bytes: 2_048,
            total_bytes: 8_192,
            residual_gaps: 2,
            text_field_bytes: 128,
        };
        let verdicts = vec![
            processed_verdict("oldest".into(), 0, 4),
            processed_verdict("middle".into(), 1, 4),
            processed_verdict("newest".into(), 2, 4),
        ];
        let first = build_with_caps(input(verdicts.clone()), caps).unwrap();
        let second = build_with_caps(input(verdicts), caps).unwrap();
        assert_eq!(first, second);
        assert_eq!(
            first
                .assessment
                .verdicts
                .iter()
                .map(|verdict| verdict.member_id.as_str())
                .collect::<Vec<_>>(),
            ["middle", "newest"]
        );
        assert_eq!(first.assessment.truncation.verdicts_dropped, 1);
        assert_eq!(first.assessment.truncation.claims_dropped, 4);
    }

    fn matrix_input(entries: usize) -> PartitionAssessmentInput {
        let mut value = input(vec![processed_verdict("member".into(), 1, 24)]);
        value.synthesis.matrix.evidence_overlap = (0..entries)
            .rev()
            .map(|index| EvidenceOverlapCell {
                left_claim_id: format!("left-{index:04}"),
                left_member_id: "a".into(),
                right_claim_id: "right\"\\\n界".into(),
                right_member_id: "b".into(),
                jaccard: if index % 2 == 0 { 1.0 / 3.0 } else { 0.5 },
            })
            .collect();
        value
    }

    fn counted_build(
        value: PartitionAssessmentInput,
        caps: AssessmentCaps,
        old: bool,
    ) -> (BuiltPartitionAssessment, (usize, usize)) {
        FULL_SERIALIZATIONS.with(|count| count.set((0, 0)));
        let built = if old {
            legacy::build_with_caps(value, caps)
        } else {
            build_with_caps(value, caps)
        }
        .unwrap();
        (built, FULL_SERIALIZATIONS.with(std::cell::Cell::get))
    }

    #[test]
    fn full_serializations_are_constant_while_dropped_items_grow() {
        let caps = AssessmentCaps {
            total_bytes: 2_048,
            verdict_bytes: 1_024,
            ..AssessmentCaps::default()
        };
        let mut previous_old = 0;
        for entries in [16, 128, 512] {
            let value = matrix_input(entries);
            let (old, before) = counted_build(value.clone(), caps, true);
            let (new, after) = counted_build(value, caps, false);
            assert_eq!(old, new);
            assert!(before.0 > previous_old);
            assert_eq!(
                after.0, 1,
                "one final full assessment serialization, independent of drops"
            );
            assert_eq!(
                after.1,
                new.assessment.verdicts.len(),
                "verdicts are visited only in the final serialization"
            );
            assert!(new.assessment.truncation.claims_dropped > 0);
            assert!(new.assessment.truncation.matrix_entries_dropped > 0);
            println!("entries={entries}: full assessment/verdict visits before={before:?}, after={after:?}");
            previous_old = before.0;
        }
    }

    #[test]
    fn cap_accounting_matches_legacy_canonical_bytes_and_digests() {
        let mut value = input(vec![
            processed_verdict("newest\"\\".into(), 2, 14),
            processed_verdict("oldest界".into(), 0, 14),
            processed_verdict("middle".into(), 1, 14),
        ]);
        value.partition_id = u32::MAX;
        value.generation = 100;
        value.residual_gaps = (0..12)
            .rev()
            .map(|i| format!("global {i:02}\u{0000}界"))
            .collect();
        value.residual_gaps.push(value.residual_gaps[0].clone());
        for verdict in &mut value.verdicts {
            verdict.narrative = "\"\\\n\r\t\u{0001}界🦀".repeat(90);
            verdict.residual_gaps = (0..12).rev().map(|i| format!("gap {i:02}\"\\界")).collect();
            for (i, claim) in verdict.claims.iter_mut().enumerate() {
                claim.claim.statement = "claim\"\\\n界🦀".repeat(4);
                claim.claim.confidence = if i % 2 == 0 {
                    0.09996896003051078
                } else {
                    -0.0
                };
                claim.claim.stance = match i % 4 {
                    0 => ClaimStance::Support,
                    1 => ClaimStance::Refine,
                    2 => ClaimStance::Reject,
                    _ => ClaimStance::Uncertain,
                };
                claim.claim.target_claim_id = Some("target\"\\界".into());
            }
        }
        value.synthesis.matrix.stance_edges = (0..12)
            .rev()
            .map(|i| StanceEdge {
                source_claim_id: format!("source-{i:02}"),
                source_member_id: "a\"\\".into(),
                target_claim_id: "target界".into(),
                target_member_id: Some("b".into()),
                stance: ClaimStance::Refine,
                cross_member: true,
                same_round_cross_member: false,
                source_rejected: false,
                source_basis_weight: ClaimBasisWeight::DownWeighted,
                validity: crate::consult::StanceEdgeValidity::Valid,
            })
            .collect();
        value.synthesis.matrix.citation_health = (0..12)
            .rev()
            .map(|i| CitationHealth {
                claim_id: format!("claim-{i:02}"),
                member_id: "member".into(),
                cites_nothing: true,
                cites_rejected: false,
                stale_basis: true,
                only_rejected_or_stale: true,
            })
            .collect();
        value.synthesis.matrix.unresolved_targets = (0..12)
            .rev()
            .map(|i| UnresolvedTarget {
                source_claim_id: format!("source-{i:02}"),
                source_member_id: "member".into(),
                target_claim_id: "unknown".into(),
                candidate_member_ids: vec!["z".into(), "a\"\\界".into(), "z".into()],
            })
            .collect();
        value.synthesis.sentinels = vec![
            SynthesisSentinel::PanelDisagreementTooHigh,
            SynthesisSentinel::EvidenceInsufficient,
            SynthesisSentinel::AgreementUnmeasurable,
            SynthesisSentinel::GathererFailed,
            SynthesisSentinel::PanelBelowBreadth,
            SynthesisSentinel::EvidenceInsufficient,
        ];
        let roomy = AssessmentCaps {
            total_bytes: usize::MAX,
            verdict_bytes: usize::MAX,
            ..AssessmentCaps::default()
        };
        let untrimmed = legacy::build_with_caps(value.clone(), roomy).unwrap();
        assert_eq!(
            untrimmed.assessment.truncation,
            TruncationRecordV1::default()
        );
        assert_eq!(build_with_caps(value.clone(), roomy).unwrap(), untrimmed);

        // Vary both caps to exercise each drop order and changes in decimal counter widths.
        let mut saw_global_gap = false;
        let mut saw_claim = false;
        let mut saw_verdict = false;
        let mut saw_matrix = false;
        let mut saw_narrative = false;
        let mut saw_error = false;
        for verdict_bytes in [usize::MAX, 5_000, 1_000, 300, 0] {
            // Many grid points trim to the same shape. An exact boundary with
            // identical caps and input produces the same pair of results.
            let mut tight_results = std::collections::BTreeMap::new();
            for total_bytes in (0..=12_000).step_by(389) {
                let caps = AssessmentCaps {
                    verdict_bytes,
                    total_bytes,
                    ..roomy
                };
                let old = legacy::build_with_caps(value.clone(), caps);
                let new = build_with_caps(value.clone(), caps);
                assert_eq!(
                    new, old,
                    "verdict_bytes={verdict_bytes}, total_bytes={total_bytes}"
                );
                if let Ok(built) = old {
                    // Cap lengths use serde_json, before canonical_json_bytes normalizes numbers.
                    let boundary = serde_json::to_vec(&built.assessment).unwrap().len();
                    for total_bytes in [boundary.saturating_sub(1), boundary, boundary + 1] {
                        let tight = AssessmentCaps {
                            total_bytes,
                            ..caps
                        };
                        let (new, old) = tight_results.entry(total_bytes).or_insert_with(|| {
                            (
                                build_with_caps(value.clone(), tight),
                                legacy::build_with_caps(value.clone(), tight),
                            )
                        });
                        assert_eq!(
                            new, old,
                            "exact boundary: verdict_bytes={verdict_bytes}, total_bytes={total_bytes}"
                        );
                    }
                    let truncation = built.assessment.truncation;
                    saw_global_gap |= built.assessment.residual_gaps.len() < 12;
                    saw_claim |= truncation.claims_dropped > 0;
                    saw_verdict |= truncation.verdicts_dropped > 0;
                    saw_matrix |= truncation.matrix_entries_dropped > 0;
                    saw_narrative |= truncation.text_bytes_dropped > 0;
                } else {
                    saw_error = true;
                }
            }
        }
        assert!(
            saw_global_gap && saw_claim && saw_verdict && saw_matrix && saw_narrative && saw_error
        );

        let large = matrix_input(1_024);
        let caps = AssessmentCaps {
            total_bytes: 4_096,
            ..roomy
        };
        let old = legacy::build_with_caps(large.clone(), caps).unwrap();
        assert!(old.assessment.truncation.matrix_entries_dropped > 900);
        assert_eq!(build_with_caps(large, caps).unwrap(), old);
    }

    #[test]
    fn failed_child_is_an_empty_assessment_with_a_typed_sentinel() {
        let built = build_failed_partition_assessment(
            2,
            1,
            "d".repeat(64),
            ChildFailureReasonV1::PanelExhausted,
        )
        .unwrap();
        assert!(built.assessment.verdicts.is_empty());
        assert!(built.assessment.matrix.stance_edges.is_empty());
        assert!(built.assessment.matrix.claim_overlap.is_empty());
        assert!(built.assessment.residual_gaps.is_empty());
        assert_eq!(
            built.assessment.sentinels,
            [AssessmentSentinelV1::ChildFailed(
                ChildFailureReasonV1::PanelExhausted
            )]
        );
    }

    #[test]
    fn wire_schema_has_no_raw_package_or_evidence_structure_fields() {
        let built =
            build_partition_assessment(input(vec![processed_verdict("member".into(), 0, 2)]))
                .unwrap();
        let value: Value = serde_json::from_str(&built.canonical_json).unwrap();
        let forbidden = [
            "package",
            "packages",
            "raw_package",
            "evidence",
            "evidence_refs",
            "contra_evidence_refs",
            "rejected_evidence_refs",
            "stale_evidence_refs",
            "evidence_units",
        ];
        fn assert_absent(value: &Value, forbidden: &[&str]) {
            match value {
                Value::Object(object) => {
                    for (key, value) in object {
                        assert!(!forbidden.contains(&key.as_str()), "forbidden key {key}");
                        assert_absent(value, forbidden);
                    }
                }
                Value::Array(items) => {
                    for item in items {
                        assert_absent(item, forbidden);
                    }
                }
                _ => {}
            }
        }
        assert_absent(&value, &forbidden);
        assert!(built.canonical_json.contains("package text"));
        assert!(!built.canonical_json.contains("secret-evidence"));
    }
}
