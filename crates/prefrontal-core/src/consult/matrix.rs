use std::collections::{BTreeMap, BTreeSet};

use super::types::{
    AgreementMatrix, CitationHealth, ClaimBasisWeight, ClaimStance, ConsultClass, ConsultFailure,
    EvidenceOverlapCell, EvidenceStatus, MemberVerdict, PanelOfOneDecision, ProcessedClaim,
    ProcessedVerdict, StanceEdge, StanceEdgeValidity, SynthesisAssessment, SynthesisSentinel,
    UnresolvedTarget, VerdictIngestFlags,
};

pub fn process_verdicts(
    verdicts: &[MemberVerdict],
    evidence: &[EvidenceStatus],
) -> Vec<ProcessedVerdict> {
    let mut processed = ingest_verdicts(verdicts, evidence);
    flag_stale_basis(&mut processed, evidence);
    processed
}

pub fn ingest_verdicts(
    verdicts: &[MemberVerdict],
    evidence_at_ingest: &[EvidenceStatus],
) -> Vec<ProcessedVerdict> {
    let evidence = evidence_at_ingest
        .iter()
        .map(|status| (status.evidence_id.as_str(), status))
        .collect::<BTreeMap<_, _>>();
    verdicts
        .iter()
        .map(|verdict| {
            let mut ingest_flags = Vec::new();
            let claims = verdict
                .claims
                .iter()
                .map(|claim| {
                    let rejected_evidence_refs = claim
                        .evidence_refs
                        .iter()
                        .filter(|evidence_id| {
                            evidence.get(evidence_id.as_str()).is_none_or(|status| {
                                status.unit_seq > verdict.basis_watermark
                                    || status.superseded_at.is_some_and(|watermark| {
                                        watermark <= verdict.basis_watermark
                                    })
                            })
                        })
                        .cloned()
                        .collect::<Vec<_>>();
                    if !rejected_evidence_refs.is_empty() {
                        ingest_flags.push(VerdictIngestFlags {
                            claim_id: claim.id.clone(),
                            rejected_evidence_refs: rejected_evidence_refs.clone(),
                        });
                    }
                    ProcessedClaim {
                        member_id: verdict.member_id.clone(),
                        round: verdict.round,
                        claim: claim.clone(),
                        ingest_rejected: !rejected_evidence_refs.is_empty(),
                        rejected_evidence_refs,
                        stale_basis: false,
                        stale_evidence_refs: Vec::new(),
                        basis_weight: ClaimBasisWeight::Full,
                    }
                })
                .collect();
            ProcessedVerdict {
                member_id: verdict.member_id.clone(),
                round: verdict.round,
                verdict_status: verdict.verdict_status,
                basis_watermark: verdict.basis_watermark,
                claims,
                ingest_flags,
                residual_gaps: verdict.residual_gaps.clone(),
                narrative: verdict.narrative.clone(),
            }
        })
        .collect()
}

pub fn flag_stale_basis(
    verdicts: &mut [ProcessedVerdict],
    evidence_at_synthesis: &[EvidenceStatus],
) {
    let evidence = evidence_at_synthesis
        .iter()
        .map(|status| (status.evidence_id.as_str(), status.superseded_at))
        .collect::<BTreeMap<_, _>>();
    for verdict in verdicts {
        for claim in &mut verdict.claims {
            claim.stale_evidence_refs = claim
                .claim
                .evidence_refs
                .iter()
                .filter(|evidence_id| !claim.rejected_evidence_refs.contains(evidence_id))
                .filter(|evidence_id| {
                    evidence
                        .get(evidence_id.as_str())
                        .copied()
                        .flatten()
                        .is_some_and(|watermark| watermark > verdict.basis_watermark)
                })
                .cloned()
                .collect();
            claim.stale_basis = !claim.stale_evidence_refs.is_empty();
            claim.basis_weight = if claim.stale_basis {
                ClaimBasisWeight::DownWeighted
            } else {
                ClaimBasisWeight::Full
            };
        }
    }
}

pub fn agreement_matrix(verdicts: &[ProcessedVerdict]) -> AgreementMatrix {
    let claims = verdicts
        .iter()
        .flat_map(|verdict| verdict.claims.iter())
        .collect::<Vec<_>>();
    let claims_by_key = claims
        .iter()
        .map(|claim| (namespaced_claim_id(claim), *claim))
        .collect::<BTreeMap<_, _>>();
    let mut claims_by_bare_id = BTreeMap::<&str, Vec<&ProcessedClaim>>::new();
    for claim in &claims {
        claims_by_bare_id
            .entry(claim.claim.id.as_str())
            .or_default()
            .push(claim);
    }

    let mut stance_edges = Vec::new();
    let mut unresolved_targets = Vec::new();
    for source in &claims {
        let Some(target_id) = source.claim.target_claim_id.as_deref() else {
            continue;
        };
        let target = if target_id.contains("::") {
            claims_by_key.get(target_id).copied()
        } else {
            let candidates = claims_by_bare_id
                .get(target_id)
                .map(Vec::as_slice)
                .unwrap_or_default();
            candidates
                .iter()
                .copied()
                .find(|claim| claim.member_id == source.member_id)
                .or_else(|| {
                    let foreign_members = candidates
                        .iter()
                        .filter(|claim| claim.member_id != source.member_id)
                        .map(|claim| claim.member_id.as_str())
                        .collect::<BTreeSet<_>>();
                    (foreign_members.len() == 1).then(|| {
                        candidates
                            .iter()
                            .copied()
                            .find(|claim| claim.member_id != source.member_id)
                            .expect("one foreign member has a matching claim")
                    })
                })
        };
        if target.is_none() && !target_id.contains("::") {
            let candidate_member_ids = claims_by_bare_id
                .get(target_id)
                .into_iter()
                .flatten()
                .filter(|claim| claim.member_id != source.member_id)
                .map(|claim| claim.member_id.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            if candidate_member_ids.len() > 1 {
                unresolved_targets.push(UnresolvedTarget {
                    source_claim_id: namespaced_claim_id(source),
                    source_member_id: source.member_id.clone(),
                    target_claim_id: target_id.to_string(),
                    candidate_member_ids,
                });
            }
        }
        let target_member_id = target.map(|claim| claim.member_id.clone());
        let cross_member = target.is_some_and(|claim| claim.member_id != source.member_id);
        let same_round_cross_member = target.is_some_and(|claim| {
            claim.round == source.round && claim.member_id != source.member_id
        });
        let validity = if same_round_cross_member {
            StanceEdgeValidity::SameRoundCrossMember
        } else if target.is_none() {
            StanceEdgeValidity::UnknownTarget
        } else if source.ingest_rejected {
            StanceEdgeValidity::RejectedSource
        } else {
            StanceEdgeValidity::Valid
        };
        stance_edges.push(StanceEdge {
            source_claim_id: namespaced_claim_id(source),
            source_member_id: source.member_id.clone(),
            target_claim_id: target
                .map(namespaced_claim_id)
                .unwrap_or_else(|| target_id.to_string()),
            target_member_id,
            stance: source.claim.stance,
            cross_member,
            same_round_cross_member,
            source_rejected: source.ingest_rejected,
            source_basis_weight: source.basis_weight,
            validity,
        });
    }

    let mut evidence_overlap = Vec::new();
    for (left_index, left) in claims.iter().enumerate() {
        for right in claims.iter().skip(left_index + 1) {
            if left.member_id == right.member_id {
                continue;
            }
            evidence_overlap.push(EvidenceOverlapCell {
                left_claim_id: namespaced_claim_id(left),
                left_member_id: left.member_id.clone(),
                right_claim_id: namespaced_claim_id(right),
                right_member_id: right.member_id.clone(),
                jaccard: jaccard(&left.claim.evidence_refs, &right.claim.evidence_refs),
            });
        }
    }

    let citation_health = claims
        .into_iter()
        .map(|claim| {
            let rejected = claim
                .rejected_evidence_refs
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            let stale = claim
                .stale_evidence_refs
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            let cites_nothing = claim.claim.evidence_refs.is_empty();
            let only_rejected_or_stale = !cites_nothing
                && claim.claim.evidence_refs.iter().all(|reference| {
                    rejected.contains(reference.as_str()) || stale.contains(reference.as_str())
                });
            CitationHealth {
                claim_id: namespaced_claim_id(claim),
                member_id: claim.member_id.clone(),
                cites_nothing,
                cites_rejected: !rejected.is_empty(),
                stale_basis: claim.stale_basis,
                only_rejected_or_stale,
            }
        })
        .collect();

    AgreementMatrix {
        stance_edges,
        evidence_overlap,
        citation_health,
        unresolved_targets,
    }
}

fn namespaced_claim_id(claim: &ProcessedClaim) -> String {
    format!("{}::{}", claim.member_id, claim.claim.id)
}

fn jaccard(left: &[String], right: &[String]) -> f64 {
    let left = left.iter().map(String::as_str).collect::<BTreeSet<_>>();
    let right = right.iter().map(String::as_str).collect::<BTreeSet<_>>();
    let union = left.union(&right).count();
    if union == 0 {
        0.0
    } else {
        left.intersection(&right).count() as f64 / union as f64
    }
}

pub fn assess_synthesis(
    class: ConsultClass,
    verdicts: &[ProcessedVerdict],
    gatherer_failed: bool,
    surviving_members: usize,
    panel_of_one: bool,
) -> SynthesisAssessment {
    let matrix = agreement_matrix(verdicts);
    let disagreement_ratio = disagreement_ratio(&matrix);
    let unhealthy_claims = matrix
        .citation_health
        .iter()
        .filter(|health| health.cites_nothing || health.only_rejected_or_stale)
        .count();
    let total_claims = matrix.citation_health.len();
    let mut sentinels = Vec::new();
    if total_claims > 0 && unhealthy_claims * 2 > total_claims {
        sentinels.push(SynthesisSentinel::EvidenceInsufficient);
    }
    if gatherer_failed {
        sentinels.push(SynthesisSentinel::GathererFailed);
    }
    if !panel_of_one {
        let member_count = verdicts
            .iter()
            .filter(|verdict| !verdict.claims.is_empty())
            .map(|verdict| verdict.member_id.as_str())
            .collect::<BTreeSet<_>>()
            .len();
        let comparable_edges = matrix.stance_edges.iter().any(|edge| {
            edge.cross_member
                && edge.validity == StanceEdgeValidity::Valid
                && edge.source_basis_weight == ClaimBasisWeight::Full
        });
        if member_count > 1 && !comparable_edges {
            sentinels.push(SynthesisSentinel::AgreementUnmeasurable);
        }
        if disagreement_ratio > class.disagreement_threshold() {
            sentinels.push(SynthesisSentinel::PanelDisagreementTooHigh);
        }
        if surviving_members < class.breadth_floor() {
            sentinels.push(SynthesisSentinel::PanelBelowBreadth);
        }
    }
    sentinels.sort();

    SynthesisAssessment {
        matrix,
        sentinels,
        disagreement_ratio,
    }
}

pub fn disagreement_ratio(matrix: &AgreementMatrix) -> f64 {
    let cross_member = matrix
        .stance_edges
        .iter()
        .filter(|edge| {
            edge.cross_member
                && edge.validity == StanceEdgeValidity::Valid
                && edge.source_basis_weight == ClaimBasisWeight::Full
        })
        .collect::<Vec<_>>();
    if cross_member.is_empty() {
        0.0
    } else {
        cross_member
            .iter()
            .filter(|edge| edge.stance == ClaimStance::Reject)
            .count() as f64
            / cross_member.len() as f64
    }
}

pub fn panel_of_one_decision(
    verdict: Option<&ProcessedVerdict>,
    member_alive: bool,
    runner_up_repick_attempted: bool,
    gatherer_failed: bool,
) -> PanelOfOneDecision {
    if !member_alive || verdict.is_none() {
        return if runner_up_repick_attempted {
            PanelOfOneDecision::Failed {
                failure: ConsultFailure::MemberDied,
            }
        } else {
            PanelOfOneDecision::RePickRunnerUp
        };
    }
    let assessment = assess_synthesis(
        ConsultClass::Explain,
        std::slice::from_ref(verdict.expect("checked above")),
        gatherer_failed,
        1,
        true,
    );
    PanelOfOneDecision::Ready {
        label: "panel_of_1".to_string(),
        assessment,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consult::{
        BasedOnToken, ClaimStance, MemberVerdict, SynthesisSentinel, VerdictClaim, VerdictStatus,
    };

    fn claim(
        id: &str,
        stance: ClaimStance,
        target: Option<&str>,
        evidence_refs: &[&str],
    ) -> VerdictClaim {
        VerdictClaim {
            id: id.into(),
            statement: format!("statement {id}"),
            stance,
            target_claim_id: target.map(str::to_string),
            confidence: 0.8,
            evidence_refs: evidence_refs.iter().map(|item| (*item).into()).collect(),
            contra_evidence_refs: vec![],
        }
    }

    fn verdict(member: &str, round: u32, basis: i64, claims: Vec<VerdictClaim>) -> MemberVerdict {
        MemberVerdict {
            member_id: member.into(),
            round,
            verdict_status: VerdictStatus::Final,
            based_on: BasedOnToken::PackageRound(round),
            basis_watermark: basis,
            claims,
            residual_gaps: vec![],
            narrative: format!("narrative {member}"),
        }
    }

    fn evidence(id: &str, introduced_at: i64, superseded_at: Option<i64>) -> EvidenceStatus {
        EvidenceStatus {
            evidence_id: id.into(),
            unit_seq: introduced_at,
            superseded_at,
        }
    }

    #[test]
    fn nonexistent_and_future_citations_are_rejected_at_the_declared_basis() {
        let verdicts = vec![verdict(
            "a",
            0,
            1,
            vec![claim(
                "c1",
                ClaimStance::Support,
                None,
                &["ev-1", "ev-2", "ev-999"],
            )],
        )];
        let processed = process_verdicts(
            &verdicts,
            &[evidence("ev-1", 1, None), evidence("ev-2", 2, None)],
        );
        assert_eq!(
            processed[0].claims[0].rejected_evidence_refs,
            vec!["ev-2", "ev-999"]
        );
        let health = agreement_matrix(&processed).citation_health;
        assert!(health[0].cites_rejected);
    }

    #[test]
    fn two_stage_citation_boundary_rejects_equal_basis_but_flags_later_supersession() {
        let verdicts = vec![verdict(
            "a",
            1,
            10,
            vec![claim("c1", ClaimStance::Support, None, &["equal", "later"])],
        )];
        let evidence = [
            evidence("equal", 1, Some(10)),
            evidence("later", 2, Some(11)),
        ];
        let mut processed = ingest_verdicts(&verdicts, &evidence);
        let claim = &processed[0].claims[0];
        assert!(claim.ingest_rejected);
        assert_eq!(claim.rejected_evidence_refs, vec!["equal"]);
        assert!(!claim.stale_basis);
        assert_eq!(claim.basis_weight, ClaimBasisWeight::Full);
        assert_eq!(processed[0].ingest_flags[0].claim_id, "c1");

        flag_stale_basis(&mut processed, &evidence);
        let claim = &processed[0].claims[0];
        assert!(claim.stale_basis);
        assert_eq!(claim.stale_evidence_refs, vec!["later"]);
        assert_eq!(claim.basis_weight, ClaimBasisWeight::DownWeighted);
    }

    #[test]
    fn matrix_flags_same_round_cross_member_refs_without_dropping_them() {
        let verdicts = vec![
            verdict(
                "a",
                1,
                10,
                vec![claim("a1", ClaimStance::Support, None, &["e1", "e2"])],
            ),
            verdict(
                "b",
                1,
                10,
                vec![claim("b1", ClaimStance::Reject, Some("a1"), &["e2", "e3"])],
            ),
        ];
        let processed = process_verdicts(&verdicts, &[]);
        let matrix = agreement_matrix(&processed);
        assert_eq!(matrix.stance_edges.len(), 1);
        assert_eq!(
            matrix.stance_edges[0].validity,
            StanceEdgeValidity::SameRoundCrossMember
        );
        assert_eq!(matrix.evidence_overlap.len(), 1);
        assert!((matrix.evidence_overlap[0].jaccard - 1.0 / 3.0).abs() < f64::EPSILON);
        assert_eq!(disagreement_ratio(&matrix), 0.0);
    }

    #[test]
    fn stance_edges_allow_prior_round_or_own_claims_only() {
        let verdicts = vec![
            verdict(
                "a",
                0,
                5,
                vec![claim("a0", ClaimStance::Support, None, &["e1"])],
            ),
            verdict(
                "a",
                1,
                10,
                vec![
                    claim("a1", ClaimStance::Refine, Some("a0"), &["e1"]),
                    claim("a2", ClaimStance::Support, Some("a1"), &["e1"]),
                ],
            ),
            verdict(
                "b",
                1,
                10,
                vec![claim("b1", ClaimStance::Reject, Some("a0"), &["e2"])],
            ),
        ];
        let matrix = agreement_matrix(&process_verdicts(
            &verdicts,
            &[evidence("e1", 1, None), evidence("e2", 1, None)],
        ));
        assert!(matrix
            .stance_edges
            .iter()
            .all(|edge| edge.validity == StanceEdgeValidity::Valid));
        assert_eq!(disagreement_ratio(&matrix), 1.0);
    }

    #[test]
    fn duplicate_bare_claim_targets_are_reported_instead_of_arbitrarily_resolved() {
        let verdicts = vec![
            verdict(
                "a",
                0,
                5,
                vec![claim("c1", ClaimStance::Support, None, &["e1"])],
            ),
            verdict(
                "b",
                0,
                5,
                vec![claim("c1", ClaimStance::Support, None, &["e2"])],
            ),
            verdict(
                "c",
                1,
                10,
                vec![claim("c2", ClaimStance::Reject, Some("c1"), &["e3"])],
            ),
        ];

        let matrix = agreement_matrix(&process_verdicts(&verdicts, &[]));
        assert_eq!(matrix.stance_edges[0].source_claim_id, "c::c2");
        assert_eq!(matrix.stance_edges[0].target_claim_id, "c1");
        assert_eq!(matrix.stance_edges[0].target_member_id, None);
        assert_eq!(
            matrix.stance_edges[0].validity,
            StanceEdgeValidity::UnknownTarget
        );
        assert_eq!(matrix.unresolved_targets.len(), 1);
        assert_eq!(
            matrix.unresolved_targets[0].candidate_member_ids,
            vec!["a", "b"]
        );
    }

    #[test]
    fn bare_claim_targets_prefer_the_source_members_namespace() {
        let verdicts = vec![
            verdict(
                "a",
                0,
                5,
                vec![claim("c1", ClaimStance::Support, None, &["e1"])],
            ),
            verdict(
                "b",
                0,
                5,
                vec![claim("c1", ClaimStance::Support, None, &["e2"])],
            ),
            verdict(
                "a",
                1,
                10,
                vec![claim("c2", ClaimStance::Refine, Some("c1"), &["e3"])],
            ),
        ];

        let matrix = agreement_matrix(&process_verdicts(&verdicts, &[]));
        assert_eq!(matrix.stance_edges[0].target_claim_id, "a::c1");
        assert_eq!(
            matrix.stance_edges[0].target_member_id.as_deref(),
            Some("a")
        );
        assert!(matrix.unresolved_targets.is_empty());
    }

    #[test]
    fn citation_health_tracks_empty_rejected_and_stale_columns() {
        let verdicts = vec![verdict(
            "a",
            0,
            5,
            vec![
                claim("empty", ClaimStance::Support, None, &[]),
                claim("rejected", ClaimStance::Support, None, &["old"]),
                claim("stale", ClaimStance::Support, None, &["future"]),
            ],
        )];
        let processed = process_verdicts(
            &verdicts,
            &[evidence("old", 1, Some(5)), evidence("future", 2, Some(6))],
        );
        let health = agreement_matrix(&processed).citation_health;
        assert!(health[0].cites_nothing);
        assert!(health[1].cites_rejected && health[1].only_rejected_or_stale);
        assert!(health[2].stale_basis && health[2].only_rejected_or_stale);
    }

    #[test]
    fn evidence_insufficient_requires_strictly_more_than_half() {
        for (empty, fires) in [(1, false), (2, true)] {
            let claims = (0..3)
                .map(|index| {
                    let refs: &[&str] = if index < empty { &[] } else { &["valid"] };
                    claim(&format!("c{index}"), ClaimStance::Support, None, refs)
                })
                .collect();
            let processed =
                process_verdicts(&[verdict("a", 0, 1, claims)], &[evidence("valid", 1, None)]);
            let assessment = assess_synthesis(ConsultClass::Audit, &processed, false, 3, false);
            assert_eq!(
                assessment
                    .sentinels
                    .contains(&SynthesisSentinel::EvidenceInsufficient),
                fires
            );
        }
    }

    fn matrix_for_ratio(rejects: usize, total: usize) -> Vec<ProcessedVerdict> {
        let mut verdicts = vec![verdict(
            "a",
            0,
            1,
            (0..total)
                .map(|index| claim(&format!("a{index}"), ClaimStance::Support, None, &["e"]))
                .collect(),
        )];
        verdicts.push(verdict(
            "b",
            1,
            2,
            (0..total)
                .map(|index| {
                    claim(
                        &format!("b{index}"),
                        if index < rejects {
                            ClaimStance::Reject
                        } else {
                            ClaimStance::Refine
                        },
                        Some(&format!("a{index}")),
                        &["e"],
                    )
                })
                .collect(),
        ));
        process_verdicts(&verdicts, &[evidence("e", 1, None)])
    }

    #[test]
    fn disagreement_threshold_boundaries_are_class_specific_and_strict() {
        for (class, at_rejects, above_rejects, total) in [
            (ConsultClass::Audit, 1, 2, 4),
            (ConsultClass::Diagnose, 1, 2, 4),
            (ConsultClass::DesignReview, 7, 8, 20),
            (ConsultClass::Evaluate, 1, 2, 2),
            (ConsultClass::Explain, 1, 2, 2),
        ] {
            let at = assess_synthesis(
                class,
                &matrix_for_ratio(at_rejects, total),
                false,
                class.breadth_floor(),
                false,
            );
            assert!(!at
                .sentinels
                .contains(&SynthesisSentinel::PanelDisagreementTooHigh));
            let above = assess_synthesis(
                class,
                &matrix_for_ratio(above_rejects, total),
                false,
                class.breadth_floor(),
                false,
            );
            assert!(above
                .sentinels
                .contains(&SynthesisSentinel::PanelDisagreementTooHigh));
        }
    }

    #[test]
    fn independent_multi_member_claims_emit_agreement_unmeasurable() {
        let processed = process_verdicts(
            &[
                verdict(
                    "a",
                    0,
                    1,
                    vec![claim("a", ClaimStance::Support, None, &["e"])],
                ),
                verdict(
                    "b",
                    0,
                    1,
                    vec![claim("b", ClaimStance::Reject, None, &["e"])],
                ),
            ],
            &[evidence("e", 1, None)],
        );
        let assessment = assess_synthesis(ConsultClass::Evaluate, &processed, false, 2, false);
        assert_eq!(assessment.disagreement_ratio, 0.0);
        assert!(assessment
            .sentinels
            .contains(&SynthesisSentinel::AgreementUnmeasurable));
    }

    #[test]
    fn measurable_low_disagreement_does_not_emit_unmeasurable() {
        let processed = process_verdicts(
            &[
                verdict(
                    "a",
                    0,
                    1,
                    vec![claim("a", ClaimStance::Support, None, &["e"])],
                ),
                verdict(
                    "b",
                    1,
                    1,
                    vec![claim("b", ClaimStance::Refine, Some("a::a"), &["e"])],
                ),
            ],
            &[evidence("e", 1, None)],
        );
        let assessment = assess_synthesis(ConsultClass::Evaluate, &processed, false, 2, false);
        assert_eq!(assessment.disagreement_ratio, 0.0);
        assert!(!assessment
            .sentinels
            .contains(&SynthesisSentinel::AgreementUnmeasurable));
    }

    #[test]
    fn stale_source_edges_do_not_count_at_full_weight() {
        let processed = process_verdicts(
            &[
                verdict(
                    "a",
                    0,
                    1,
                    vec![claim("a", ClaimStance::Support, None, &["live"])],
                ),
                verdict(
                    "b",
                    1,
                    1,
                    vec![claim("b", ClaimStance::Reject, Some("a::a"), &["stale"])],
                ),
            ],
            &[evidence("live", 1, None), evidence("stale", 1, Some(2))],
        );
        let matrix = agreement_matrix(&processed);
        assert_eq!(
            matrix.stance_edges[0].source_basis_weight,
            ClaimBasisWeight::DownWeighted
        );
        assert_eq!(disagreement_ratio(&matrix), 0.0);
    }

    #[test]
    fn breadth_floors_and_gatherer_failure_emit_pinned_sentinels() {
        for (class, floor) in [
            (ConsultClass::Audit, 3),
            (ConsultClass::DesignReview, 2),
            (ConsultClass::Evaluate, 2),
            (ConsultClass::Diagnose, 1),
            (ConsultClass::Explain, 1),
        ] {
            assert_eq!(class.breadth_floor(), floor);
            let assessment = assess_synthesis(class, &[], true, floor - 1, false);
            assert!(assessment
                .sentinels
                .contains(&SynthesisSentinel::GathererFailed));
            assert!(assessment
                .sentinels
                .contains(&SynthesisSentinel::PanelBelowBreadth));
        }
    }

    #[test]
    fn class_alias_table_maps_plan_and_preserves_canonical_design_review() {
        assert_eq!(
            ConsultClass::parse_alias("PLAN"),
            Some(ConsultClass::Evaluate)
        );
        assert_eq!(
            ConsultClass::parse_alias("DESIGN_REVIEW")
                .unwrap()
                .canonical_name(),
            "DESIGN_REVIEW"
        );
        assert_eq!(ConsultClass::parse_alias("DESIGN-REVIEW"), None);
        assert_eq!(ConsultClass::parse_alias("CREATE"), None);
    }

    #[test]
    fn based_on_accepts_package_token_or_integer_watermark_only() {
        assert_eq!(
            serde_json::from_str::<BasedOnToken>("\"P3\"").unwrap(),
            BasedOnToken::PackageRound(3)
        );
        assert_eq!(
            serde_json::from_str::<BasedOnToken>("42").unwrap(),
            BasedOnToken::Watermark(42)
        );
        assert!(serde_json::from_str::<BasedOnToken>("\"3\"").is_err());
        assert_eq!(
            serde_json::to_string(&BasedOnToken::PackageRound(2)).unwrap(),
            "\"P2\""
        );
    }

    #[test]
    fn panel_of_one_keeps_citation_health_and_restricts_sentinels() {
        let processed = process_verdicts(
            &[verdict(
                "solo",
                0,
                1,
                vec![claim("c", ClaimStance::Reject, None, &[])],
            )],
            &[],
        );
        let decision = panel_of_one_decision(Some(&processed[0]), true, false, true);
        let PanelOfOneDecision::Ready { label, assessment } = decision else {
            panic!("expected ready panel")
        };
        assert_eq!(label, "panel_of_1");
        assert_eq!(assessment.matrix.citation_health.len(), 1);
        assert!(assessment.matrix.stance_edges.is_empty());
        assert!(assessment.matrix.evidence_overlap.is_empty());
        assert_eq!(
            assessment.sentinels,
            vec![
                SynthesisSentinel::EvidenceInsufficient,
                SynthesisSentinel::GathererFailed
            ]
        );
    }

    #[test]
    fn panel_of_one_total_death_retries_once_then_returns_member_died() {
        assert_eq!(
            panel_of_one_decision(None, false, false, false),
            PanelOfOneDecision::RePickRunnerUp
        );
        assert_eq!(
            panel_of_one_decision(None, false, true, false),
            PanelOfOneDecision::Failed {
                failure: ConsultFailure::MemberDied
            }
        );
    }
}
