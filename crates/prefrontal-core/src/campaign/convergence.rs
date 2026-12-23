use std::collections::{BTreeMap, BTreeSet};

use serde::{de::Error as _, Deserialize, Deserializer, Serialize};

pub const ASSESSMENT_VERDICT_TRIGGER: &str = "assessment_verdict";
pub const CHAIR_SUPPLY_MAJORITY_TRIGGER: &str = "chair_supply_majority";
pub const RISING_TRAJECTORY_TRIGGER: &str = "rising_trajectory";

pub const CONTINUE_ROUNDS_REASON: &str = "CONTINUE requires continue_rounds of at least 1";
pub const ZERO_NOVELTY_FLAT_REASON: &str =
    "CONTINUE is inconsistent with zero novelty and a flat trajectory";

pub const EMPTY_TRAJECTORY_REASON: &str =
    "trajectory must copy the supplied prefix, which is non-empty for this round";
pub const NOVELTY_RATE_RANGE_REASON: &str =
    "novelty_rate must be a finite number between 0.0 and 1.0";

/// Reask reason for a chair-supply citation of an id absent from the round's
/// findings. Names the id so the model can correct the specific citation.
pub fn unknown_chair_supply_reason(id: &str) -> String {
    format!("chair_supply cites a finding id that is not present in this round's ledger: {id}")
}

/// Reask reason for a chair-supply citation of a finding that EXISTS but is not
/// marked chair-supplied in the round ledger - the ledger's per-finding marks are
/// the authority on provenance, not the citation itself. Names the id.
pub fn not_chair_supplied_in_ledger_reason(id: &str) -> String {
    format!("chair_supply cites a finding the round ledger does not mark chair-supplied: {id}")
}

/// Reask reason for a model trajectory that diverges from the ledger's canonical
/// trajectory. Names the first divergent index; the model copies history, never
/// authors it.
pub fn trajectory_divergence_reason(index: usize, claimed: u32, canonical: u32) -> String {
    format!(
        "trajectory entry {index} disagrees with the round ledger: assessment says {claimed}, ledger says {canonical}; copy the supplied history, never author it"
    )
}

/// Reask reason for a model trajectory whose length disagrees with the supplied
/// prefix. Omitted trailing entries are a claim mismatch exactly like divergence.
pub fn trajectory_length_reason(claimed: usize, canonical: usize) -> String {
    format!(
        "trajectory carries {claimed} entries but the supplied prefix has {canonical}: copy the prefix verbatim and nothing more"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Verdict {
    Continue,
    FoldAndMint,
    Escalate,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ConvergenceAssessment {
    /// The distinct-blocking-cluster trajectory as the model emitted it. The model
    /// COPIES history, never authors it: the round ledger supplied to validation
    /// carries the canonical trajectory, and validation cross-checks this claim
    /// against it entry by entry, reasking at the first divergent index.
    #[serde(deserialize_with = "deserialize_u32_or_seq")]
    pub trajectory: Vec<u32>,
    pub novelty_rate: f64,
    /// Finding ids the model says are chair-supplied. `None` means the payload
    /// OMITTED the field entirely. Serde would otherwise default a missing list to
    /// an empty one, and validation must treat a defaulted list as ABSENT (no claim
    /// made), not as a valid empty claim: parse answers "what did the model say",
    /// validation answers "is what it said usable", and the first must never
    /// silently answer the second.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_or_seq"
    )]
    pub chair_supply: Option<Vec<String>>,
    pub verdict: Verdict,
    #[serde(default)]
    pub continue_rounds: Option<u32>,
    pub read: String,
    /// Extra model-authored fields are retained for inspection but ignored by validation.
    #[serde(flatten, skip_serializing_if = "BTreeMap::is_empty", default)]
    pub unknown_fields: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoundFinding {
    pub id: String,
    /// `None` denotes a finding that is not in a blocking cluster.
    pub blocking_cluster_id: Option<String>,
    pub chair_supply: bool,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct RoundLedger {
    /// Canonical count of distinct blocking clusters per round, ordered oldest to newest.
    pub distinct_blocking_cluster_counts: Vec<u32>,
    pub findings: Vec<RoundFinding>,
}

impl RoundLedger {
    pub fn blocking_cluster_count(&self) -> usize {
        blocking_cluster_ids(&self.findings).len()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MechanicalTrigger {
    AssessmentVerdict,
    ChairSupplyMajority,
    RisingTrajectory,
}

impl MechanicalTrigger {
    pub const fn name(self) -> &'static str {
        match self {
            Self::AssessmentVerdict => ASSESSMENT_VERDICT_TRIGGER,
            Self::ChairSupplyMajority => CHAIR_SUPPLY_MAJORITY_TRIGGER,
            Self::RisingTrajectory => RISING_TRAJECTORY_TRIGGER,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssessmentValidation {
    Accept,
    Reask(String),
    Override(String),
    /// The reply is usable but its verdict is contradicted by the ledger: the
    /// caller keeps the emitted sections and applies the named downgrade instead
    /// of paying a full merge leg to hear the same fold again.
    Downgrade(String),
}

/// A FoldAndMint verdict while a non-chair-supply blocker is still open is not a
/// reask: the fold text in such a reply is usable, and asking again would pay for
/// a whole merge reply to change only the verdict word. The ledger already knows the blocker remains, so the module continues
/// one more round with the emitted sections and lets the next round carry it.
pub const FOLD_WITH_OPEN_BLOCKER_DOWNGRADE: &str = "fold_with_open_blocker";

/// Detects zero novelty plus a flat trajectory, excluding rounds with no blockers.
pub fn zero_novelty_on_flat_trajectory(
    novelty_rate: f64,
    trajectory: &[u32],
    blocking_clusters: usize,
) -> bool {
    blocking_clusters > 0 && novelty_rate == 0.0 && is_flat_trajectory(trajectory)
}

/// Flat means every count is less than or equal to its predecessor.
pub fn is_flat_trajectory(trajectory: &[u32]) -> bool {
    trajectory.windows(2).all(|pair| pair[1] <= pair[0])
}

/// Two consecutive rises require three adjacent trajectory points.
pub fn has_two_consecutive_rises(trajectory: &[u32]) -> bool {
    trajectory
        .windows(3)
        .any(|triple| triple[0] < triple[1] && triple[1] < triple[2])
}

/// Returns true when most distinct blocking clusters have a chair-supplied member.
pub fn chair_supply_is_majority(findings: &[RoundFinding]) -> bool {
    let mut clusters = BTreeMap::<&str, bool>::new();
    for finding in findings {
        let Some(cluster_id) = finding.blocking_cluster_id.as_deref() else {
            continue;
        };
        clusters
            .entry(cluster_id)
            .and_modify(|marked| *marked |= finding.chair_supply)
            .or_insert(finding.chair_supply);
    }

    !clusters.is_empty()
        && clusters
            .values()
            .filter(|chair_supply| **chair_supply)
            .count()
            * 2
            > clusters.len()
}

/// Returns the first trigger in priority order: verdict, chair supply, trajectory.
pub fn mechanical_trigger(
    assessment: &ConvergenceAssessment,
    round_ledger: &RoundLedger,
) -> Option<MechanicalTrigger> {
    if assessment.verdict == Verdict::Escalate {
        Some(MechanicalTrigger::AssessmentVerdict)
    } else if chair_supply_is_majority(&round_ledger.findings) {
        Some(MechanicalTrigger::ChairSupplyMajority)
    } else if has_two_consecutive_rises(&round_ledger.distinct_blocking_cluster_counts) {
        Some(MechanicalTrigger::RisingTrajectory)
    } else {
        None
    }
}

pub fn validate_assessment(
    assessment: &ConvergenceAssessment,
    round_ledger: &RoundLedger,
) -> AssessmentValidation {
    // Input-usability arms. Parsing leniently accepts whatever shape the model
    // emitted; these checks decide whether what it said is usable. The round
    // ledger's trajectory is the AUTHORITY - the assessment's trajectory is a
    // cross-checked claim, never a source of truth. The claim covers ONLY the
    // history prefix: the current round's entry is the post-dedup distinct
    // count, which exists only after the reply being validated (the module
    // dedups the findings this same reply carries), so a model CANNOT know it
    // and must not be asked to author it. Two production rounds proved the
    // failure mode: the model counts its raw findings (37, 34) where the
    // ledger counts deduped clusters (34, 32), and re-asking cannot converge.
    let canonical_prefix = round_ledger
        .distinct_blocking_cluster_counts
        .split_last()
        .map(|(_current, prefix)| prefix)
        .unwrap_or_default();
    if assessment.trajectory.is_empty() && !canonical_prefix.is_empty() {
        return AssessmentValidation::Reask(EMPTY_TRAJECTORY_REASON.to_owned());
    }
    // One trailing EXTRA entry is tolerated and ignored: it is the model's
    // guess at the current round's count (an earlier contract asked for it, so
    // sessions with prior-round history keep emitting it), and the module's own
    // count is authoritative regardless, so the guess carries no information
    // worth a reask. Anything shorter, longer by two, or divergent within the
    // history is a real claim mismatch.
    let claimed_prefix = if assessment.trajectory.len() == canonical_prefix.len() + 1 {
        &assessment.trajectory[..canonical_prefix.len()]
    } else {
        assessment.trajectory.as_slice()
    };
    // A zip stops at the shorter sequence, so without this length check a model
    // trajectory that omits trailing entries would never reask: omission is a
    // claim mismatch exactly like divergence.
    if claimed_prefix.len() != canonical_prefix.len() {
        return AssessmentValidation::Reask(trajectory_length_reason(
            assessment.trajectory.len(),
            canonical_prefix.len(),
        ));
    }
    for (index, (claimed, canonical)) in claimed_prefix
        .iter()
        .zip(canonical_prefix.iter())
        .enumerate()
    {
        if claimed != canonical {
            return AssessmentValidation::Reask(trajectory_divergence_reason(
                index, *claimed, *canonical,
            ));
        }
    }
    if !assessment.novelty_rate.is_finite() || !(0.0..=1.0).contains(&assessment.novelty_rate) {
        return AssessmentValidation::Reask(NOVELTY_RATE_RANGE_REASON.to_owned());
    }

    // Chair-supply provenance: the ledger's per-finding marks are the authority.
    // Every cited id must exist AND be marked chair-supplied in the ledger; a
    // merely-existing finding cited as chair supply reasks naming the id. A
    // defaulted (absent) list carries no claim, so there is nothing to validate.
    if let Some(claimed_ids) = assessment.chair_supply.as_deref() {
        for id in claimed_ids {
            match round_ledger
                .findings
                .iter()
                .find(|finding| finding.id == *id)
            {
                None => return AssessmentValidation::Reask(unknown_chair_supply_reason(id)),
                Some(finding) if !finding.chair_supply => {
                    return AssessmentValidation::Reask(not_chair_supplied_in_ledger_reason(id))
                }
                Some(_) => {}
            }
        }
    }

    if assessment.verdict == Verdict::Continue
        && assessment.continue_rounds.is_none_or(|rounds| rounds < 1)
    {
        return AssessmentValidation::Reask(CONTINUE_ROUNDS_REASON.to_owned());
    }

    if assessment.verdict == Verdict::Continue
        && zero_novelty_on_flat_trajectory(
            assessment.novelty_rate,
            &round_ledger.distinct_blocking_cluster_counts,
            round_ledger.blocking_cluster_count(),
        )
    {
        return AssessmentValidation::Reask(ZERO_NOVELTY_FLAT_REASON.to_owned());
    }

    if assessment.verdict == Verdict::FoldAndMint
        && has_non_chair_supply_blocking_cluster(&round_ledger.findings)
    {
        return AssessmentValidation::Downgrade(FOLD_WITH_OPEN_BLOCKER_DOWNGRADE.to_owned());
    }

    if assessment.verdict == Verdict::Continue {
        if let Some(trigger) = mechanical_trigger(assessment, round_ledger) {
            return AssessmentValidation::Override(trigger.name().to_owned());
        }
    }

    AssessmentValidation::Accept
}

fn blocking_cluster_ids(findings: &[RoundFinding]) -> BTreeSet<&str> {
    findings
        .iter()
        .filter_map(|finding| finding.blocking_cluster_id.as_deref())
        .collect()
}

fn has_non_chair_supply_blocking_cluster(findings: &[RoundFinding]) -> bool {
    let mut clusters = BTreeMap::<&str, bool>::new();
    for finding in findings {
        let Some(cluster_id) = finding.blocking_cluster_id.as_deref() else {
            continue;
        };
        clusters
            .entry(cluster_id)
            .and_modify(|marked| *marked |= finding.chair_supply)
            .or_insert(finding.chair_supply);
    }
    clusters.values().any(|chair_supply| !chair_supply)
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StringOrSeq {
    String(String),
    Seq(Vec<String>),
    Null,
}

/// Lenient parse for an optional string-list field: a prose string coerces to a
/// one-element list, a sequence passes through, and an explicit null reads as
/// ABSENT (`None`) - the same representation a missing field gets. Keeping the
/// absent/present distinction is what lets validation treat a defaulted list as
/// no claim instead of a valid empty claim.
fn deserialize_opt_string_or_seq<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    match StringOrSeq::deserialize(deserializer)? {
        StringOrSeq::String(value) => Ok(Some(vec![value])),
        StringOrSeq::Seq(values) => Ok(Some(values)),
        StringOrSeq::Null => Ok(None),
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum U32OrSeq {
    Number(u32),
    String(String),
    Seq(Vec<u32>),
}

fn deserialize_u32_or_seq<'de, D>(deserializer: D) -> Result<Vec<u32>, D::Error>
where
    D: Deserializer<'de>,
{
    match U32OrSeq::deserialize(deserializer)? {
        U32OrSeq::Number(value) => Ok(vec![value]),
        U32OrSeq::String(value) => value
            .trim()
            .parse::<u32>()
            .map(|value| vec![value])
            .map_err(D::Error::custom),
        U32OrSeq::Seq(values) => Ok(values),
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn truncated_trajectory_reasks_with_the_length_mismatch() {
        // Ledger [3,2,5]: history prefix is [3,2]. A one-entry claim omits a
        // real history entry - a zip alone would pass the overlap, and the
        // trailing-guess tolerance must not absorb a genuine truncation.
        let round_ledger = RoundLedger {
            distinct_blocking_cluster_counts: vec![3, 2, 5],
            findings: Vec::new(),
        };
        let mut candidate = assessment(Verdict::FoldAndMint);
        candidate.trajectory = vec![3];
        match validate_assessment(&candidate, &round_ledger) {
            AssessmentValidation::Reask(reason) => {
                assert!(reason.contains("1 entries"), "reason: {reason}");
                assert!(reason.contains("prefix has 2"), "reason: {reason}");
            }
            other => panic!("expected Reask, got {other:?}"),
        }
    }

    #[test]
    fn explicit_empty_chair_supply_is_an_explicit_claim_and_scalar_coercion_is_never_empty() {
        // Explicit [] parses as Some(empty): an explicit no-supply claim, valid.
        let explicit: ConvergenceAssessment = serde_json::from_value(serde_json::json!({
            "trajectory": [3, 2], "novelty_rate": 0.5, "chair_supply": [],
            "verdict": "ESCALATE", "continue_rounds": null, "read": "r"
        }))
        .unwrap();
        assert_eq!(explicit.chair_supply, Some(vec![]));
        // A scalar coerces to exactly one element - no coercion path yields Some(empty).
        let scalar: ConvergenceAssessment = serde_json::from_value(serde_json::json!({
            "trajectory": [3, 2], "novelty_rate": 0.5, "chair_supply": "finding-1",
            "verdict": "ESCALATE", "continue_rounds": null, "read": "r"
        }))
        .unwrap();
        assert_eq!(scalar.chair_supply.as_ref().map(Vec::len), Some(1));
        // Omitted and explicit-null both parse as None: no claim made.
        let omitted: ConvergenceAssessment = serde_json::from_value(serde_json::json!({
            "trajectory": [3, 2], "novelty_rate": 0.5,
            "verdict": "ESCALATE", "continue_rounds": null, "read": "r"
        }))
        .unwrap();
        assert_eq!(omitted.chair_supply, None);
    }

    use super::*;
    use serde_json::json;

    fn assessment(verdict: Verdict) -> ConvergenceAssessment {
        ConvergenceAssessment {
            // The claim covers only the HISTORY prefix of the ledger's [3, 2]:
            // the current entry (2) is post-dedup and module-authored.
            trajectory: vec![3],
            novelty_rate: 0.5,
            chair_supply: None,
            verdict,
            continue_rounds: (verdict == Verdict::Continue).then_some(1),
            read: "The panel can continue.".to_owned(),
            unknown_fields: BTreeMap::new(),
        }
    }

    fn finding(id: &str, cluster_id: Option<&str>, chair_supply: bool) -> RoundFinding {
        RoundFinding {
            id: id.to_owned(),
            blocking_cluster_id: cluster_id.map(str::to_owned),
            chair_supply,
        }
    }

    fn ledger(findings: Vec<RoundFinding>) -> RoundLedger {
        RoundLedger {
            distinct_blocking_cluster_counts: vec![3, 2],
            findings,
        }
    }

    #[test]
    fn continue_with_zero_novelty_and_flat_trajectory_is_refused() {
        let round_ledger = ledger(vec![finding("finding-1", Some("cluster-1"), false)]);
        // The flat-trajectory arm consumes the LEDGER's trajectory (authority),
        // so the claim copies it: [3, 2] is flat with one blocking cluster.
        let mut candidate = assessment(Verdict::Continue);
        candidate.novelty_rate = 0.0;
        assert!(matches!(
            validate_assessment(&candidate, &round_ledger),
            AssessmentValidation::Reask(reason) if reason == ZERO_NOVELTY_FLAT_REASON
        ));

        candidate.novelty_rate = f64::EPSILON;
        assert_eq!(
            validate_assessment(&candidate, &round_ledger),
            AssessmentValidation::Accept
        );
    }

    #[test]
    fn fold_and_mint_with_non_chair_supply_blocker_is_downgraded_not_reasked() {
        let mut candidate = assessment(Verdict::FoldAndMint);
        let blocking = finding("finding-1", Some("cluster-1"), false);
        assert!(matches!(
            validate_assessment(&candidate, &ledger(vec![blocking.clone()])),
            AssessmentValidation::Downgrade(reason) if reason == FOLD_WITH_OPEN_BLOCKER_DOWNGRADE
        ));

        candidate.chair_supply = Some(vec![blocking.id.clone()]);
        let chair_supplied = RoundFinding {
            chair_supply: true,
            ..blocking
        };
        assert_eq!(
            validate_assessment(&candidate, &ledger(vec![chair_supplied])),
            AssessmentValidation::Accept
        );
    }

    #[test]
    fn continue_without_positive_continue_rounds_is_refused() {
        let round_ledger = ledger(Vec::new());
        let mut candidate = assessment(Verdict::Continue);
        candidate.continue_rounds = None;
        assert!(matches!(
            validate_assessment(&candidate, &round_ledger),
            AssessmentValidation::Reask(reason) if reason == CONTINUE_ROUNDS_REASON
        ));
        candidate.continue_rounds = Some(0);
        assert!(matches!(
            validate_assessment(&candidate, &round_ledger),
            AssessmentValidation::Reask(reason) if reason == CONTINUE_ROUNDS_REASON
        ));

        candidate.continue_rounds = Some(1);
        assert_eq!(
            validate_assessment(&candidate, &round_ledger),
            AssessmentValidation::Accept
        );
    }

    /// The round ledger's per-finding
    /// chair-supply marks are the AUTHORITY for provenance. A cited id that is
    /// absent Reasks naming the id; a cited id that merely EXISTS but is not
    /// marked chair-supplied in the ledger Reasks naming the id too. Mutation:
    /// dropping the provenance check reddens the second arm.
    #[test]
    fn chair_supply_citation_must_be_chair_supplied_in_the_ledger() {
        let round_ledger = ledger(vec![finding("finding-1", None, false)]);
        let mut candidate = assessment(Verdict::FoldAndMint);

        candidate.chair_supply = Some(vec!["absent-finding".to_owned()]);
        assert!(matches!(
            validate_assessment(&candidate, &round_ledger),
            AssessmentValidation::Reask(reason)
                if reason.contains("absent-finding") && reason.contains("not present")
        ));

        candidate.chair_supply = Some(vec!["finding-1".to_owned()]);
        assert!(matches!(
            validate_assessment(&candidate, &round_ledger),
            AssessmentValidation::Reask(reason)
                if reason.contains("finding-1")
                    && reason.contains("does not mark chair-supplied")
        ));

        let chair_supplied_ledger = ledger(vec![finding("finding-1", None, true)]);
        assert_eq!(
            validate_assessment(&candidate, &chair_supplied_ledger),
            AssessmentValidation::Accept
        );
    }

    /// Post-parse
    /// validation refuses an empty trajectory and a novelty_rate outside
    /// [0.0, 1.0] or non-finite. Mutation: restoring acceptance of either arm
    /// reddens the matching asserts.
    #[test]
    fn empty_trajectory_and_out_of_range_novelty_each_reask() {
        let round_ledger = ledger(vec![finding("finding-1", Some("cluster-1"), false)]);
        let mut candidate = assessment(Verdict::Continue);

        candidate.trajectory = Vec::new();
        assert!(matches!(
            validate_assessment(&candidate, &round_ledger),
            AssessmentValidation::Reask(reason) if reason == EMPTY_TRAJECTORY_REASON
        ));
        candidate.trajectory = vec![3];

        for bad_rate in [1.5_f64, -0.1, f64::NAN, f64::INFINITY] {
            candidate.novelty_rate = bad_rate;
            assert!(
                matches!(
                    validate_assessment(&candidate, &round_ledger),
                    AssessmentValidation::Reask(reason) if reason == NOVELTY_RATE_RANGE_REASON
                ),
                "novelty_rate {bad_rate} must Reask"
            );
        }

        candidate.novelty_rate = 0.5;
        assert_eq!(
            validate_assessment(&candidate, &round_ledger),
            AssessmentValidation::Accept
        );
    }

    /// The ledger trajectory is the
    /// authority and the model-emitted trajectory is a claim cross-checked entry
    /// by entry; the first divergent index is named. Mutation: dropping the
    /// cross-check reddens this.
    #[test]
    fn model_trajectory_diverging_from_the_ledger_reasks_naming_the_index() {
        let round_ledger = ledger(Vec::new()); // canonical counts: [3, 2]
        let mut candidate = assessment(Verdict::FoldAndMint);

        candidate.trajectory = vec![5];
        match validate_assessment(&candidate, &round_ledger) {
            AssessmentValidation::Reask(reason) => {
                assert!(
                    reason.contains("entry 0"),
                    "must name the first divergent index: {reason}"
                );
            }
            other => panic!("divergent trajectory must Reask, got {other:?}"),
        }

        candidate.trajectory = vec![9];
        match validate_assessment(&candidate, &round_ledger) {
            AssessmentValidation::Reask(reason) => {
                assert!(
                    reason.contains("entry 0"),
                    "must name the first divergent index: {reason}"
                );
            }
            other => panic!("divergent trajectory must Reask, got {other:?}"),
        }

        // A faithful copy of the supplied prefix passes the cross-check.
        candidate.trajectory = vec![3];
        assert_eq!(
            validate_assessment(&candidate, &round_ledger),
            AssessmentValidation::Accept
        );
    }

    #[test]
    fn zero_denominator_novelty_is_zero_and_inert() {
        assert!(!zero_novelty_on_flat_trajectory(0.0, &[0, 0], 0));

        // Non-blocking findings: zero novelty on the ledger's [3, 2] trajectory
        // is inert because there are no blocking clusters. The claim copies the
        // ledger so the cross-check passes.
        let mut candidate = assessment(Verdict::Continue);
        candidate.novelty_rate = 0.0;
        let non_blocking_findings = vec![finding("advisory-1", None, false)];
        assert_eq!(
            validate_assessment(&candidate, &ledger(non_blocking_findings)),
            AssessmentValidation::Accept
        );
    }

    #[test]
    fn two_points_of_rise_do_not_trip_the_three_point_rule() {
        assert!(!has_two_consecutive_rises(&[1, 2]));
        assert!(has_two_consecutive_rises(&[1, 2, 3]));
    }

    #[test]
    fn equal_counts_read_as_flat() {
        assert!(is_flat_trajectory(&[4, 4]));
        assert!(!is_flat_trajectory(&[4, 5]));
    }

    #[test]
    fn a_cluster_is_chair_supply_when_any_member_finding_is() {
        let findings = vec![
            finding("finding-1", Some("cluster-1"), false),
            finding("finding-2", Some("cluster-1"), true),
            finding("finding-3", Some("cluster-2"), false),
            finding("finding-4", Some("cluster-3"), true),
        ];
        assert!(chair_supply_is_majority(&findings));

        let no_blockers = vec![finding("finding-5", None, true)];
        assert!(!chair_supply_is_majority(&no_blockers));
    }

    #[test]
    fn mechanical_triggers_override_continue_in_declaration_order() {
        let escalated = assessment(Verdict::Escalate);
        assert_eq!(
            mechanical_trigger(&escalated, &ledger(Vec::new())),
            Some(MechanicalTrigger::AssessmentVerdict)
        );

        let majority = ledger(vec![finding("finding-1", Some("cluster-1"), true)]);
        let mut candidate = assessment(Verdict::Continue);
        candidate.trajectory = vec![3];
        assert_eq!(
            validate_assessment(&candidate, &majority),
            AssessmentValidation::Override(CHAIR_SUPPLY_MAJORITY_TRIGGER.to_owned())
        );

        let rising = RoundLedger {
            distinct_blocking_cluster_counts: vec![1, 2, 3],
            findings: Vec::new(),
        };
        let mut candidate = assessment(Verdict::Continue);
        candidate.trajectory = vec![1, 2];
        assert_eq!(
            validate_assessment(&candidate, &rising),
            AssessmentValidation::Override(RISING_TRAJECTORY_TRIGGER.to_owned())
        );
    }

    /// Serde lenience
    /// SURVIVES the validation tightening - a prose string in a list field still
    /// parses, an omitted list field parses as absent, and an explicit null reads
    /// as absent too. Parse answers "what did the model say"; a separate
    /// validation pass decides usability.
    #[test]
    fn prose_shaped_list_fields_coerce() {
        let parsed: ConvergenceAssessment = serde_json::from_value(json!({
            "trajectory": "3",
            "novelty_rate": 0.5,
            "chair_supply": "finding-1",
            "verdict": "CONTINUE",
            "continue_rounds": 1,
            "read": "One more round should resolve the remaining blocker."
        }))
        .expect("single values should coerce to one-element lists");

        assert_eq!(parsed.trajectory, vec![3]);
        assert_eq!(parsed.chair_supply, Some(vec!["finding-1".to_owned()]));

        let omitted: ConvergenceAssessment = serde_json::from_value(json!({
            "trajectory": [3],
            "novelty_rate": 0.5,
            "verdict": "CONTINUE",
            "continue_rounds": 1,
            "read": "One more round should resolve the remaining blocker."
        }))
        .expect("an omitted chair_supply must still parse");
        assert_eq!(omitted.chair_supply, None);

        let nulled: ConvergenceAssessment = serde_json::from_value(json!({
            "trajectory": [3],
            "novelty_rate": 0.5,
            "chair_supply": null,
            "verdict": "CONTINUE",
            "continue_rounds": 1,
            "read": "One more round should resolve the remaining blocker."
        }))
        .expect("an explicit null chair_supply must still parse");
        assert_eq!(nulled.chair_supply, None);
    }

    #[test]
    fn unknown_fields_survive_round_trip_in_the_flattened_map() {
        let parsed: ConvergenceAssessment = serde_json::from_value(json!({
            "trajectory": [3, 2],
            "novelty_rate": 0.5,
            "chair_supply": [],
            "verdict": "FOLD_AND_MINT",
            "continue_rounds": null,
            "read": "The draft is ready.",
            "round": 2,
            "model_note": {"source": "prompt echo"}
        }))
        .expect("unknown fields should not reject the assessment");

        assert_eq!(parsed.unknown_fields["round"], json!(2));
        assert_eq!(
            parsed.unknown_fields["model_note"],
            json!({"source": "prompt echo"})
        );
        let round_trip = serde_json::to_value(&parsed).expect("assessment should serialize");
        assert_eq!(round_trip["round"], json!(2));
        assert_eq!(round_trip["model_note"], json!({"source": "prompt echo"}));
    }
}

#[cfg(test)]
mod dedup_unknowability_tests {
    use super::*;
    use std::collections::BTreeMap;

    /// Two production rounds proved the model counts its RAW findings where the
    /// ledger counts deduped clusters (37 vs 34, then 34 vs 32): the current
    /// round's entry exists only after the reply being validated, so the claim
    /// covers the history prefix ONLY and a raw-count-flavored current entry
    /// must not be reaskable.
    #[test]
    fn current_round_count_is_module_authored_not_model_claimed() {
        let round_ledger = RoundLedger {
            // History: 34; current deduped count: 32 (the model saw 34 raw).
            distinct_blocking_cluster_counts: vec![34, 32],
            findings: Vec::new(),
        };
        let candidate = ConvergenceAssessment {
            trajectory: vec![34],
            novelty_rate: 0.5,
            chair_supply: None,
            verdict: Verdict::FoldAndMint,
            continue_rounds: None,
            read: "Prefix copied; current entry is the module's.".to_owned(),
            unknown_fields: BTreeMap::new(),
        };
        assert_eq!(
            validate_assessment(&candidate, &round_ledger),
            AssessmentValidation::Accept,
            "a faithful prefix copy must accept without the model guessing the deduped count"
        );
    }
}

#[cfg(test)]
mod trailing_guess_tolerance_tests {
    use super::*;
    use std::collections::BTreeMap;

    fn claim(trajectory: Vec<u32>) -> ConvergenceAssessment {
        ConvergenceAssessment {
            trajectory,
            novelty_rate: 0.5,
            chair_supply: None,
            verdict: Verdict::FoldAndMint,
            continue_rounds: None,
            read: "Tolerance arm exercise.".to_owned(),
            unknown_fields: BTreeMap::new(),
        }
    }

    /// A session whose history taught append-the-count sends one trailing extra entry: a
    /// harmless guess at a module-authored number that must not reask.
    #[test]
    fn one_trailing_extra_entry_is_ignored_not_reasked() {
        let ledger = RoundLedger {
            distinct_blocking_cluster_counts: vec![9, 8, 6, 5, 7, 4],
            findings: Vec::new(),
        };
        // Prefix is [9,8,6,5,7]; the sixth entry is the model's guess.
        assert_eq!(
            validate_assessment(&claim(vec![9, 8, 6, 5, 7, 3]), &ledger),
            AssessmentValidation::Accept,
            "prefix + one trailing guess accepts; the guess is ignored"
        );
        // Divergence INSIDE the history still reasks even with the guess.
        assert!(matches!(
            validate_assessment(&claim(vec![9, 8, 99, 5, 7, 3]), &ledger),
            AssessmentValidation::Reask(_)
        ));
        // Two extra entries is not a guess shape: real mismatch.
        assert!(matches!(
            validate_assessment(&claim(vec![9, 8, 6, 5, 7, 3, 2]), &ledger),
            AssessmentValidation::Reask(_)
        ));
    }
}
