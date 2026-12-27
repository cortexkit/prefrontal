use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Deserializer, Serialize};

mod plan_caps;
pub use plan_caps::{parse_spec_fence_units, SpecPlanCaps, MAX_SLICE_ACCEPTANCE_LINES};

/// Versioned contract sent to spec-round panel members.  The string is persisted
/// in the prompt and makes a reply format change an explicit protocol change.
pub const SPEC_MEMBER_REPLY_SCHEMA_V1: &str = "spec-member-reply-v1";
pub const SPEC_AGGREGATOR_REPLY_SCHEMA_V1: &str = "spec-aggregator-reply-v1";

pub const SPEC_DOCUMENT_SCHEMA_V1: u32 = 1;

/// Sections a draft must contain before the panel can spend a round on it.
/// `acceptance_criteria` is accepted as an alias for `acceptance_sketch` by
/// `missing_spec_draft_sections`; the canonical name keeps refusal messages
/// stable while allowing the two established spellings.
pub const SPEC_DRAFT_REQUIRED_SECTIONS_V1: &[&str] = &[
    "intent",
    "constraints",
    "acceptance_sketch",
    "non_goals",
    "open_questions",
];
pub const SPEC_DRAFT_REQUIRED_SECTIONS: &[&str] = SPEC_DRAFT_REQUIRED_SECTIONS_V1;

/// Sections that improve a spec but are deliberately advisory. Small specs can
/// omit these without paying for a refusal-and-refire loop.
pub const SPEC_DRAFT_RECOMMENDED_SECTIONS_V1: &[&str] =
    &["glossary", "design", "interfaces", "open_assumptions"];
pub const SPEC_DRAFT_RECOMMENDED_SECTIONS: &[&str] = SPEC_DRAFT_RECOMMENDED_SECTIONS_V1;

/// Normalize a section heading using the same spelling equivalence as draft
/// validation: case, spaces, hyphens, and underscores do not identify distinct
/// sections.
pub fn normalize_spec_section_name(section: &str) -> String {
    let mut normalized = String::new();
    for character in section.trim().chars() {
        if character.is_ascii_alphanumeric() {
            normalized.push(character.to_ascii_lowercase());
        } else if (character == '_' || character == '-' || character.is_ascii_whitespace())
            && !normalized.ends_with('_')
        {
            normalized.push('_');
        }
    }
    normalized.trim_matches('_').to_string()
}

/// Return the missing required and recommended draft sections, respectively.
/// The input is the section map produced by the draft splitter; this function
/// only reads its names and never changes splitting or folding behavior.
pub fn missing_spec_draft_sections<I, S>(section_names: I) -> (Vec<String>, Vec<String>)
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let present = section_names
        .into_iter()
        .map(|name| normalize_spec_section_name(name.as_ref()))
        .collect::<std::collections::BTreeSet<_>>();
    let required = SPEC_DRAFT_REQUIRED_SECTIONS
        .iter()
        .filter(|section| {
            if **section == "acceptance_sketch" {
                !present.contains("acceptance_sketch") && !present.contains("acceptance_criteria")
            } else {
                !present.contains(**section)
            }
        })
        .map(|section| (*section).to_string())
        .collect();
    let recommended = SPEC_DRAFT_RECOMMENDED_SECTIONS
        .iter()
        .filter(|section| !present.contains(**section))
        .map(|section| (*section).to_string())
        .collect();
    (required, recommended)
}

/// The literal heading grammar accepted by the draft scaffolder and shape gate.
pub const SPEC_DRAFT_SECTION_GRAMMAR: &str =
    "## intent, ## constraints, ## acceptance sketch, ## non-goals, ## open_questions";
pub const SPEC_DRAFT_ROUNDS_CAP_MIN: i64 = 1;
pub const SPEC_DRAFT_ROUNDS_CAP_MAX: i64 = 8;

fn display_spec_draft_section(section: &str) -> String {
    match section {
        "acceptance_sketch" => "## acceptance sketch".to_string(),
        "non_goals" => "## non-goals".to_string(),
        "open_questions" => "## open_questions".to_string(),
        other => format!("## {other}"),
    }
}

/// Collect the shape checks that span otherwise independent draft phases.
///
/// Parsing-specific violations can be appended by the caller. Keeping these checks in
/// one collector prevents front matter, intent, or section completeness from hiding
/// failures in the later phases.
pub fn spec_draft_shape_violations<I, S>(
    front_matter_present: bool,
    intent: &str,
    section_names: I,
    rounds_cap: Option<&str>,
) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut violations = Vec::new();
    if !front_matter_present {
        violations.push("draft front matter must start with --- (front matter is required)".into());
    }
    if intent.trim().is_empty() {
        violations.push("intent must be non-empty".into());
    }

    let (missing_required, _) = missing_spec_draft_sections(section_names);
    if !missing_required.is_empty() {
        violations.push(format!(
            "required sections missing: {}",
            missing_required
                .iter()
                .map(|section| display_spec_draft_section(section))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }

    if let Some(raw) = rounds_cap {
        match raw.trim().parse::<i64>() {
            Ok(rounds)
                if !(SPEC_DRAFT_ROUNDS_CAP_MIN..=SPEC_DRAFT_ROUNDS_CAP_MAX).contains(&rounds) =>
            {
                violations.push(format!(
                    "front matter rounds_cap must be between {SPEC_DRAFT_ROUNDS_CAP_MIN} and {SPEC_DRAFT_ROUNDS_CAP_MAX}, got {rounds}"
                ));
            }
            Ok(_) => {}
            Err(_) => violations.push(format!("front matter rounds_cap is not an integer: {raw}")),
        }
    }
    violations
}

/// Render one actionable refusal for every violation collected from the draft.
pub fn format_spec_draft_shape_refusal(violations: &[String]) -> String {
    let details = violations
        .iter()
        .map(|violation| format!("- {violation}"))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "spec draft shape validation failed:\n{details}\n\
         Front matter is required and must be delimited by opening and closing --- lines.\n\
         Expected section grammar: {SPEC_DRAFT_SECTION_GRAMMAR}.\n\
         Write the draft Markdown with the required front matter and sections, then run work(action=\"spec\", draft=\"<absolute path>\")."
    )
}
pub const SPEC_FINDING_CATEGORIES: &[SpecFindingCategory] = &[
    SpecFindingCategory::SubstanceTheater,
    SpecFindingCategory::Doneness,
    SpecFindingCategory::ScopeHonesty,
    SpecFindingCategory::Coherence,
    SpecFindingCategory::DownstreamUsability,
    SpecFindingCategory::NeedsEvidence,
];

// Additions are expected as panels invent new phrasings for retaining text by reference.
const SPEC_BY_REFERENCE_MARKERS: &[&str] = &[
    "retained verbatim",
    "retained from round",
    "as accepted in round",
    "incorporated by reference",
    "unchanged from round",
    "per round-",
];

/// A no-change explanation is metadata, not a replacement section body. The
/// ruling pass checks this even for open questions, whose real text may shrink.
/// Match the opening statement rather than mentions inside a substantive spec.
pub fn spec_section_is_unchanged_commentary(body: &str) -> bool {
    let normalized = body.trim_start().to_ascii_lowercase();
    let opening = normalized
        .split_once(':')
        .filter(|(label, _)| {
            label
                .strip_prefix('r')
                .is_some_and(|id| !id.is_empty() && id.chars().all(|ch| ch.is_ascii_digit()))
        })
        .map_or(normalized.as_str(), |(_, text)| text.trim_start());
    [
        "the rulings call for no change",
        "no change is needed",
        "no revision is needed",
        "no change needed",
        "no revision needed",
        "this section needs no revision",
        "this section is unchanged",
        "keep the current text",
        "keep its current text",
        "keep their current text",
        "the current text stays exactly",
    ]
    .iter()
    .any(|marker| opening.starts_with(marker))
}

fn normative_spec_section(section: &str) -> bool {
    let normalized = section.trim().to_ascii_lowercase();
    !normalized.starts_with("open_")
        && normalized != "open questions"
        && normalized != "open assumptions"
}

fn suspect_replacement_reason(old_text: &str, new_text: &str) -> Option<&'static str> {
    let normalized = new_text.to_ascii_lowercase();
    if SPEC_BY_REFERENCE_MARKERS
        .iter()
        .any(|marker| normalized.contains(marker))
    {
        return Some("reference_marker");
    }
    ((new_text.len() as u128) * 2 < old_text.len() as u128).then_some("shrink")
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum SpecFindingCategory {
    SubstanceTheater,
    Doneness,
    ScopeHonesty,
    Coherence,
    DownstreamUsability,
    /// A repository fact the reviewer needs in order to judge the spec and could
    /// not check from the evidence package. It is a question for the next targeted
    /// gather, never a blocker: the decoder clears `blocking` on it.
    NeedsEvidence,
}

impl SpecFindingCategory {
    pub const fn token(self) -> &'static str {
        match self {
            Self::SubstanceTheater => "substance_theater",
            Self::Doneness => "doneness",
            Self::ScopeHonesty => "scope_honesty",
            Self::Coherence => "coherence",
            Self::DownstreamUsability => "downstream_usability",
            Self::NeedsEvidence => "needs_evidence",
        }
    }

    pub const fn definition(self) -> &'static str {
        match self {
            Self::SubstanceTheater => {
                "persona, NFR, or vision theater: an assertion with no testable content"
            }
            Self::Doneness => "adjectives stand in for the testable consequences that define done",
            Self::ScopeHonesty => {
                "missing omissions, constraints, or assumptions leave scope implicit"
            }
            Self::Coherence => "sections contradict each other or the draft's stated intent",
            Self::DownstreamUsability => {
                "vocabulary drifts or IDs and references are discontinuous for downstream users"
            }
            Self::NeedsEvidence => {
                "judging the spec needs a repository fact the evidence package does not contain; put the fact to check in question and the paths or symbols to read in where, instead of filing a blocking finding about an unchecked fact; never blocking"
            }
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "substance_theater" => Self::SubstanceTheater,
            "doneness" => Self::Doneness,
            "scope_honesty" => Self::ScopeHonesty,
            "coherence" => Self::Coherence,
            "downstream_usability" => Self::DownstreamUsability,
            "needs_evidence" => Self::NeedsEvidence,
            _ => return None,
        })
    }
}

pub const SPEC_FINDING_DETAIL_ABSENT_MARKER: &str = "[spec finding detail omitted by producer]";
const SPEC_FINDING_DETAIL_MISSING_PREFIX: &str = "[detail missing from ";
pub const SPEC_AGGREGATOR_SCHEMA_ABSENT_MARKER: &str =
    "[spec aggregator schema omitted by producer]";
pub const SPEC_AGGREGATOR_SUMMARY_ABSENT_MARKER: &str =
    "[spec aggregator summary omitted by producer]";
/// A member's summary is narration: nothing in the fold reads it. A reply that
/// omits it still carries usable findings, so it keeps them and records this
/// marker instead of being refused whole.
pub const SPEC_MEMBER_SUMMARY_ABSENT_MARKER: &str = "[spec member summary omitted by producer]";

fn default_spec_finding_detail() -> String {
    SPEC_FINDING_DETAIL_ABSENT_MARKER.to_string()
}

fn default_spec_member_schema() -> String {
    SPEC_MEMBER_REPLY_SCHEMA_V1.to_string()
}

fn default_spec_aggregator_schema() -> String {
    SPEC_AGGREGATOR_SCHEMA_ABSENT_MARKER.to_string()
}

fn default_spec_aggregator_summary() -> String {
    SPEC_AGGREGATOR_SUMMARY_ABSENT_MARKER.to_string()
}

fn default_spec_member_summary() -> String {
    SPEC_MEMBER_SUMMARY_ABSENT_MARKER.to_string()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(from = "SpecFindingWire")]
pub struct SpecFinding {
    /// The id the model gave its own finding. Aggregators cite these in
    /// chair_supply (F1, f2, OWNER-1); the ledger keys findings by position, so
    /// the id is kept to translate citations rather than refuse them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub category: SpecFindingCategory,
    /// Keep an omitted detail visible rather than refusing the whole reply. The
    /// ingress stamps its producer, and mint refuses incomplete blocking findings.
    /// Non-blocking omissions remain visible in the owner's report.
    #[serde(default = "default_spec_finding_detail")]
    pub detail: String,
    #[serde(default = "default_blocking")]
    pub blocking: bool,
    #[serde(default)]
    pub section: Option<String>,
    /// What a `needs_evidence` finding asks the targeted gather to find out. On
    /// the wire the two fields sit beside the others (`question`, `where`).
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub evidence_need: Option<SpecEvidenceNeed>,
}

/// The repository fact a `needs_evidence` finding asks for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SpecEvidenceNeed {
    /// The fact to check, phrased as a question the gather can answer.
    pub question: String,
    /// Paths, symbols or documents to read first; empty when the member could
    /// not name any.
    #[serde(rename = "where", default, skip_serializing_if = "String::is_empty")]
    pub where_to_look: String,
}

impl SpecFinding {
    pub fn detail_is_missing(&self) -> bool {
        let detail = self.detail.trim();
        detail.is_empty()
            || detail == SPEC_FINDING_DETAIL_ABSENT_MARKER
            || detail.starts_with(SPEC_FINDING_DETAIL_MISSING_PREFIX)
    }

    /// Name the reply that omitted the text without treating its question as a
    /// substitute for detail. Existing stamped provenance survives re-decoding.
    pub fn stamp_missing_detail(&mut self, producer: &str) {
        if self.detail_is_missing()
            && !self
                .detail
                .trim()
                .starts_with(SPEC_FINDING_DETAIL_MISSING_PREFIX)
        {
            self.detail = format!("{SPEC_FINDING_DETAIL_MISSING_PREFIX}{producer} reply]");
        }
    }

    pub fn missing_detail_prevents_mint(&self) -> bool {
        self.detail_is_missing() && self.blocking
    }

    /// The question the targeted gather is asked for this finding: the stated
    /// question, or the detail when a `needs_evidence` finding omitted one.
    pub fn evidence_question(&self) -> Option<(&str, &str)> {
        if self.category != SpecFindingCategory::NeedsEvidence {
            return None;
        }
        Some(match self.evidence_need.as_ref() {
            Some(need) if !need.question.trim().is_empty() => {
                (need.question.as_str(), need.where_to_look.as_str())
            }
            Some(need) => (self.detail.as_str(), need.where_to_look.as_str()),
            None => (self.detail.as_str(), ""),
        })
    }
}

/// The decoded shape of one finding. Decoding goes through this struct so every
/// reader applies one rule: a `needs_evidence` finding is never blocking, whatever
/// the model wrote, because it names a fact to gather rather than a defect, and it
/// must not count toward the blocking trajectory.
#[derive(Deserialize, schemars::JsonSchema)]
struct SpecFindingWire {
    #[serde(default)]
    id: Option<String>,
    category: SpecFindingCategory,
    #[serde(default = "default_spec_finding_detail")]
    detail: String,
    #[serde(default = "default_blocking")]
    blocking: bool,
    #[serde(default)]
    section: Option<String>,
    #[serde(default)]
    question: Option<String>,
    /// Models list several places as often as one, so a list of strings is
    /// accepted and joined; refusing it would throw away the whole reply.
    #[serde(rename = "where", default)]
    where_to_look: Option<WhereToLook>,
}

/// `where` as a model writes it: one string, or a list of places.
#[derive(Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
enum WhereToLook {
    One(String),
    Many(Vec<String>),
}

impl WhereToLook {
    fn joined(self) -> String {
        match self {
            Self::One(place) => place,
            Self::Many(places) => places
                .into_iter()
                .map(|place| place.trim().to_string())
                .filter(|place| !place.is_empty())
                .collect::<Vec<_>>()
                .join("; "),
        }
    }
}

impl From<SpecFindingWire> for SpecFinding {
    fn from(wire: SpecFindingWire) -> Self {
        let needs_evidence = wire.category == SpecFindingCategory::NeedsEvidence;
        let question = wire.question.filter(|text| !text.trim().is_empty());
        let where_to_look = wire
            .where_to_look
            .map(WhereToLook::joined)
            .unwrap_or_default();
        let evidence_need = needs_evidence.then(|| SpecEvidenceNeed {
            question: question.unwrap_or_else(|| wire.detail.clone()),
            where_to_look,
        });
        Self {
            id: wire.id,
            category: wire.category,
            detail: wire.detail,
            blocking: wire.blocking && !needs_evidence,
            section: wire.section,
            evidence_need,
        }
    }
}

/// A clarification or owner answer that governs the folded specification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecNormativeRuling {
    pub id: String,
    pub question: String,
    pub answer: String,
    /// The decision round for a durable owner ruling; draft clarifications have no round.
    pub round_index: Option<i64>,
    /// Persisted decision time separates revisions folded before and after the ruling.
    pub recorded_at_ms: Option<i64>,
    /// Durable owner-answer citations are authoritative. `None` asks the fold to resolve
    /// legacy clarification prose with the same citation scanner used for findings.
    pub cited_sections: Option<BTreeSet<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SpecRulingSectionCitation {
    pub ruling_id: String,
    pub round_index: Option<i64>,
    pub section: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpecRulingCitationAssessment {
    pub ticketed_sections: BTreeSet<String>,
    pub actionable: Vec<SpecRulingSectionCitation>,
    pub suspect: Vec<SpecRulingSectionCitation>,
}

fn default_blocking() -> bool {
    true
}

/// A presentation-only group of convergent blocking findings. The members remain
/// indexes into the original finding list so callers cannot accidentally replace
/// the raw findings consumed by the fold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecFindingCluster {
    /// Normalized document sections cited by the cluster's members.
    pub sections: BTreeSet<String>,
    /// Indexes into the original finding list, in arrival order.
    pub member_indexes: Vec<usize>,
}

/// Cluster only blocking findings that cite a common normalized section and
/// describe substantially the same defect. This is for presentation only; the
/// returned indexes deliberately leave the raw findings available to the fold.
pub fn cluster_blocking_findings<'a>(
    findings: &[SpecFinding],
    known: impl IntoIterator<Item = &'a str>,
) -> Vec<SpecFindingCluster> {
    let known = known
        .into_iter()
        .map(|name| name.trim().to_ascii_lowercase())
        .filter(|name| !name.is_empty())
        .collect::<Vec<_>>();
    let cited_sections = findings
        .iter()
        .map(|finding| resolved_finding_sections(finding, &known))
        .collect::<Vec<_>>();
    let mut assigned = vec![false; findings.len()];
    let mut clusters = Vec::new();

    for index in 0..findings.len() {
        if !findings[index].blocking || assigned[index] {
            continue;
        }
        assigned[index] = true;
        let mut member_indexes = vec![index];
        let mut cursor = 0;
        while cursor < member_indexes.len() {
            let member = member_indexes[cursor];
            for candidate in 0..findings.len() {
                if assigned[candidate]
                    || !findings[candidate].blocking
                    || cited_sections[member].is_empty()
                    || cited_sections[candidate].is_empty()
                    || cited_sections[member].is_disjoint(&cited_sections[candidate])
                    || !details_are_lexically_similar(
                        &findings[member].detail,
                        &findings[candidate].detail,
                    )
                {
                    continue;
                }
                assigned[candidate] = true;
                member_indexes.push(candidate);
            }
            cursor += 1;
        }
        let sections = member_indexes
            .iter()
            .flat_map(|index| cited_sections[*index].iter().cloned())
            .collect();
        clusters.push(SpecFindingCluster {
            sections,
            member_indexes,
        });
    }

    clusters
}

fn resolved_finding_sections(finding: &SpecFinding, known: &[String]) -> BTreeSet<String> {
    finding
        .section
        .as_deref()
        .map_or_else(BTreeSet::new, |section| {
            resolved_citation_sections(section, known)
        })
}

/// Resolve a free-prose citation against the document's section keys. Findings and
/// clarification rulings share this scan so a section named in either authority is
/// ticketed by the same spelling rules.
fn resolved_citation_sections(citation: &str, known: &[String]) -> BTreeSet<String> {
    let cited = citation.to_ascii_lowercase();
    known
        .iter()
        .filter(|name| {
            // Word-ish containment: a citation mentions the section key verbatim.
            // Longer keys are matched on their own terms, so
            // "design_record_resolutions" does not also resolve "design" unless
            // "design" appears separately.
            cited.contains(name.as_str())
                && !known.iter().any(|other| {
                    other.len() > name.len()
                        && other.contains(name.as_str())
                        && cited.contains(other.as_str())
                        && !cited
                            .split(|character: char| {
                                !character.is_ascii_alphanumeric() && character != '_'
                            })
                            .any(|token| token == name.as_str())
                })
        })
        .cloned()
        .collect()
}

fn details_are_lexically_similar(left: &str, right: &str) -> bool {
    let tokens = |detail: &str| {
        detail
            .split(|character: char| !character.is_alphanumeric())
            .filter(|token| !token.is_empty())
            .map(|token| token.to_lowercase())
            .collect::<BTreeSet<_>>()
    };
    let left = tokens(left);
    let right = tokens(right);
    let union = left.union(&right).count();
    union > 0 && left.intersection(&right).count() * 100 >= union * 35
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SpecMemberReply {
    /// Extra model-authored fields remain visible without making an otherwise useful reply fatal.
    /// The fold ignores these values, while the attempt record preserves their names as evidence.
    #[serde(flatten, skip_serializing_if = "BTreeMap::is_empty", default)]
    pub unknown_fields: BTreeMap<String, serde_json::Value>,
    #[serde(default = "default_spec_member_schema")]
    pub schema: String,
    pub findings: Vec<SpecFinding>,
    /// Section text is keyed by section name.  A value supersedes only that
    /// section; it never authorizes replacing unrelated document sections.
    /// The reply schema asks for a list of `{section, body}` entries, because a
    /// strict structured-output provider cannot enforce an open map; the decoder
    /// reads that list or the map an earlier reply sent.
    #[serde(default, deserialize_with = "proposed_sections_map_or_entries")]
    #[schemars(with = "Vec<ProposedSectionEntry>")]
    pub proposed_sections: BTreeMap<String, String>,
    #[serde(default = "default_spec_member_summary")]
    pub summary: String,
}

/// One proposed section in the list form of [`SpecMemberReply::proposed_sections`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProposedSectionEntry {
    pub section: String,
    /// The complete replacement Markdown body of that section.
    pub body: String,
}

/// Read `proposed_sections` as either a list of [`ProposedSectionEntry`] or a map of
/// section name to body. A section named twice in the list is refused rather than
/// letting the later body silently win.
fn proposed_sections_map_or_entries<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Wire {
        Map(BTreeMap<String, String>),
        Entries(Vec<ProposedSectionEntry>),
    }
    match Wire::deserialize(deserializer)? {
        Wire::Map(map) => Ok(map),
        Wire::Entries(entries) => {
            let mut map = BTreeMap::new();
            for entry in entries {
                if map.contains_key(&entry.section) {
                    return Err(serde::de::Error::custom(format!(
                        "proposed_sections names section {:?} twice",
                        entry.section
                    )));
                }
                map.insert(entry.section, entry.body);
            }
            Ok(map)
        }
    }
}

impl SpecMemberReply {
    pub fn unknown_field_names(&self) -> Vec<String> {
        self.unknown_fields.keys().cloned().collect()
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.schema != SPEC_MEMBER_REPLY_SCHEMA_V1 {
            return Err(format!(
                "spec member schema must be {SPEC_MEMBER_REPLY_SCHEMA_V1}"
            ));
        }
        if self.summary.trim().is_empty() {
            return Err("spec member summary must not be empty".to_string());
        }
        for finding in &self.findings {
            if finding.detail.trim().is_empty() {
                return Err("spec finding detail must not be empty".to_string());
            }
        }
        for (section, text) in &self.proposed_sections {
            if section.trim().is_empty() || text.trim().is_empty() {
                return Err("spec proposed section names and text must not be empty".to_string());
            }
        }
        Ok(())
    }

    pub fn counts(&self) -> SpecFindingCounts {
        let mut counts = SpecFindingCounts::default();
        for finding in &self.findings {
            counts.increment(finding.category, finding.blocking);
        }
        counts
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
// Unknown fields are tolerated AND recorded, never refused: aggregator replies are
// model-authored, and models echo prompt scaffolding as extra fields (for
// example a top-level "round" from the prompt's trailing ROUND block), which must not
// end a whole campaign. Completeness
// is enforced semantically by the fold, so an extra field carries no authority - but
// an unknown field NAME is evidence: a near-miss spelling of a real field means the
// model is emitting a shape we do not decode, and that must be greppable from the
// attempt record rather than surfaced by a starved fold. unknown_fields preserves
// what deny_unknown_fields was actually buying (visibility), without the fatality.
pub struct SpecAggregatorReply {
    /// Fields the reply carried that the schema does not model. Serialized back out
    /// so round records keep the evidence; never authoritative for the fold.
    #[serde(flatten, skip_serializing_if = "BTreeMap::is_empty", default)]
    pub unknown_fields: BTreeMap<String, serde_json::Value>,
    /// The aggregator may omit the schema marker only for compatibility with an
    /// older reply, which is recorded as an explicit marker.
    #[serde(
        default = "default_spec_aggregator_schema",
        deserialize_with = "aggregator_schema_or_default"
    )]
    #[schemars(with = "Option<String>")]
    pub schema: String,
    #[serde(default, deserialize_with = "null_or_default")]
    #[schemars(with = "Vec<SpecFinding>")]
    pub findings: Vec<SpecFinding>,
    /// Section names selected by the skeleton. Complete bodies arrive through
    /// the emit_section tool, never through this reply.
    #[serde(
        default,
        deserialize_with = "null_or_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    #[schemars(with = "Vec<String>")]
    pub revised_sections: Vec<String>,
    #[serde(default)]
    pub slice_plan: Option<SpecSlicePlan>,
    /// A selected review section may carry forward unchanged with this named
    /// suppression and a non-empty reason. In a ruling application this is also
    /// an explicit no-change marker; unselected sections carry forward by default.
    /// Reasons are metadata and never replace the stored section body.
    #[serde(default, deserialize_with = "unrevised_sections_map_or_entries")]
    #[schemars(with = "Vec<UnrevisedSectionEntry>")]
    pub unrevised_sections: BTreeMap<String, String>,
    /// What the merge did with each owner-guidance ruling it was handed, keyed by
    /// ruling id. Supersession names the ruling that replaced earlier guidance,
    /// rather than claiming that contradictory instructions were both applied.
    #[serde(
        default,
        deserialize_with = "ruling_dispositions_map_or_entries",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    #[schemars(with = "Vec<RulingDispositionEntry>")]
    pub ruling_dispositions: BTreeMap<String, SpecRulingDisposition>,
    /// The schema asks for a typed convergence assessment. Decoding retains raw JSON
    /// so the campaign can request one corrected assessment without losing the merged draft.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<super::convergence::ConvergenceAssessment>")]
    pub convergence_assessment: Option<serde_json::Value>,
    /// A missing producer summary is retained as evidence rather than turning an
    /// otherwise usable body-carriage reply into a serde terminal.
    #[serde(
        default = "default_spec_aggregator_summary",
        deserialize_with = "aggregator_summary_or_default"
    )]
    #[schemars(with = "Option<String>")]
    pub summary: String,
    /// Corrected finding ids for an otherwise retained merge. Ordinary merges send an empty
    /// list here; a correction sends ids here, empty lists and null scalar metadata.
    #[serde(
        default,
        deserialize_with = "aggregator_chair_supply",
        skip_serializing_if = "Vec::is_empty"
    )]
    #[schemars(with = "Vec<String>")]
    pub chair_supply: Vec<String>,
}

fn aggregator_chair_supply<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<String>, D::Error> {
    // Older aggregator prompts asked for null here, and best-effort submissions
    // sometimes quoted that sentinel. It means no correction, never finding ids.
    // The authoritative chair-supply claim remains inside convergence_assessment.
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    match value {
        None => Ok(Vec::new()),
        Some(serde_json::Value::String(text)) if text == "null" => Ok(Vec::new()),
        Some(value) => serde_json::from_value(value).map_err(serde::de::Error::custom),
    }
}

fn null_or_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

fn aggregator_schema_or_default<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<String, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_else(default_spec_aggregator_schema))
}

fn aggregator_summary_or_default<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<String, D::Error> {
    Ok(
        Option::<String>::deserialize(deserializer)?
            .unwrap_or_else(default_spec_aggregator_summary),
    )
}

/// The closed wire form of a carry-forward reason; old replies may still use a map.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UnrevisedSectionEntry {
    pub section: String,
    pub reason: String,
}

fn unrevised_sections_map_or_entries<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Wire {
        Map(BTreeMap<String, String>),
        Entries(Vec<UnrevisedSectionEntry>),
    }
    match Option::<Wire>::deserialize(deserializer)? {
        None => Ok(BTreeMap::new()),
        Some(Wire::Map(map)) => Ok(map),
        Some(Wire::Entries(entries)) => {
            let mut map = BTreeMap::new();
            for entry in entries {
                if map.insert(entry.section.clone(), entry.reason).is_some() {
                    return Err(serde::de::Error::custom(format!(
                        "unrevised_sections names section {:?} twice",
                        entry.section
                    )));
                }
            }
            Ok(map)
        }
    }
}

/// The closed wire form of a ruling disposition; old replies may still use a map.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RulingDispositionEntry {
    pub ruling: String,
    pub disposition: SpecRulingDisposition,
}

fn ruling_dispositions_map_or_entries<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, SpecRulingDisposition>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Wire {
        Map(BTreeMap<String, SpecRulingDisposition>),
        Entries(Vec<RulingDispositionEntry>),
    }
    match Option::<Wire>::deserialize(deserializer)? {
        None => Ok(BTreeMap::new()),
        Some(Wire::Map(map)) => Ok(map),
        Some(Wire::Entries(entries)) => {
            let mut map = BTreeMap::new();
            for entry in entries {
                if map
                    .insert(entry.ruling.clone(), entry.disposition)
                    .is_some()
                {
                    return Err(serde::de::Error::custom(format!(
                        "ruling_dispositions names ruling {:?} twice",
                        entry.ruling
                    )));
                }
            }
            Ok(map)
        }
    }
}

/// Existing textual dispositions remain readable in stored replies. A structured
/// outcome makes supersession explicit without interpreting free-form reasons.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum SpecRulingDisposition {
    Text(String),
    Outcome(SpecRulingOutcome),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum SpecRulingOutcome {
    Superseded { by: String },
}

impl From<String> for SpecRulingDisposition {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

impl From<&str> for SpecRulingDisposition {
    fn from(text: &str) -> Self {
        Self::Text(text.to_string())
    }
}

impl SpecRulingDisposition {
    pub fn superseded_by(&self) -> Option<&str> {
        match self {
            Self::Outcome(SpecRulingOutcome::Superseded { by }) => Some(by),
            Self::Text(_) => None,
        }
    }

    pub fn not_applied_reason(&self) -> Option<&str> {
        match self {
            Self::Text(text) => text.trim().strip_prefix("not applied:").map(str::trim),
            Self::Outcome(_) => None,
        }
    }

    pub fn is_applied(&self) -> bool {
        matches!(self, Self::Text(text) if text.trim().strip_prefix("applied:").is_some_and(|detail| !detail.trim().is_empty()))
    }
}

impl std::fmt::Display for SpecRulingDisposition {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Text(text) => formatter.write_str(text.trim()),
            Self::Outcome(SpecRulingOutcome::Superseded { by }) => {
                write!(formatter, "superseded by {by}")
            }
        }
    }
}

impl SpecAggregatorReply {
    /// Unknown-field names the reply carried, for the attempt record. A name within
    /// edit distance of a real schema field is the drift signal the record exists for.
    pub fn unknown_field_names(&self) -> Vec<String> {
        self.unknown_fields.keys().cloned().collect()
    }
}

impl SpecAggregatorReply {
    /// Guidance dispositions are conditionally required by the pass's input,
    /// so serde alone cannot validate their presence or semantic shape.
    pub fn validate_ruling_dispositions(&self, required_ids: &[String]) -> Result<(), String> {
        for id in required_ids {
            let disposition = self
                .ruling_dispositions
                .get(id)
                .ok_or_else(|| format!("ruling_dispositions is missing required ruling `{id}`"))?;
            let valid = disposition.is_applied()
                || disposition
                    .not_applied_reason()
                    .is_some_and(|reason| !reason.is_empty())
                || disposition
                    .superseded_by()
                    .is_some_and(|by| !by.trim().is_empty());
            if !valid {
                return Err(format!(
                    "ruling_dispositions[{id}] must be applied: <detail>, not applied: <reason>, or {{\"status\":\"superseded\",\"by\":\"<ruling id>\"}}"
                ));
            }
        }
        Ok(())
    }

    /// Only a ruling actually applied in this pass can resolve another ruling.
    /// Historical, failed, and chained superseders cannot justify dropping it.
    pub fn ruling_supersession_refusals(&self, current_ids: &[String]) -> Vec<String> {
        current_ids
            .iter()
            .filter_map(|id| {
                let by = self.ruling_dispositions.get(id)?.superseded_by()?;
                if !current_ids.iter().any(|current| current == by) {
                    Some(format!(
                        "{id}: superseded by {by}: superseding ruling is unknown in this pass"
                    ))
                } else if !self
                    .ruling_dispositions
                    .get(by)
                    .is_some_and(SpecRulingDisposition::is_applied)
                {
                    Some(format!(
                        "{id}: superseded by {by}: superseding ruling was not applied in this pass"
                    ))
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.schema != SPEC_AGGREGATOR_REPLY_SCHEMA_V1
            && self.schema != SPEC_AGGREGATOR_SCHEMA_ABSENT_MARKER
        {
            return Err(format!(
                "spec aggregator schema must be {SPEC_AGGREGATOR_REPLY_SCHEMA_V1} when supplied"
            ));
        }
        if self.summary.trim().is_empty() {
            return Err("spec aggregator summary must not be empty".to_string());
        }
        for finding in &self.findings {
            if finding.detail.trim().is_empty() {
                return Err("spec aggregator finding detail must not be empty".to_string());
            }
        }
        if self
            .revised_sections
            .iter()
            .any(|section| section.trim().is_empty())
        {
            return Err("spec aggregator revised section names must not be empty".to_string());
        }
        if self
            .unrevised_sections
            .iter()
            .any(|(section, reason)| section.trim().is_empty() || reason.trim().is_empty())
        {
            return Err(
                "spec aggregator named suppression requires a non-empty section and reason"
                    .to_string(),
            );
        }
        // Body fields are captured by serde's unknown-field ledger. They are
        // rejected here so the final reply cannot bypass tool-call accounting.
        if self
            .unknown_fields
            .keys()
            .any(|key| key == "accepted_sections" || key == "section_bodies" || key == "bodies")
        {
            return Err(
                "spec aggregator reply contains section body text; emit bodies through emit_section"
                    .to_string(),
            );
        }
        Ok(())
    }

    pub fn counts(&self) -> SpecFindingCounts {
        let mut counts = SpecFindingCounts::default();
        for finding in &self.findings {
            counts.increment(finding.category, finding.blocking);
        }
        counts
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpecFindingCounts {
    pub substance_theater: u32,
    pub doneness: u32,
    pub scope_honesty: u32,
    pub coherence: u32,
    pub downstream_usability: u32,
    /// Questions for the targeted gather. Omitted from the serialized record
    /// while zero, so counter records written before the class existed keep their
    /// bytes.
    #[serde(default, skip_serializing_if = "is_zero_count")]
    pub needs_evidence: u32,
    pub blocking: u32,
    pub total: u32,
}

fn is_zero_count(count: &u32) -> bool {
    *count == 0
}

impl SpecFindingCounts {
    pub fn increment(&mut self, category: SpecFindingCategory, blocking: bool) {
        match category {
            SpecFindingCategory::SubstanceTheater => self.substance_theater += 1,
            SpecFindingCategory::Doneness => self.doneness += 1,
            SpecFindingCategory::ScopeHonesty => self.scope_honesty += 1,
            SpecFindingCategory::Coherence => self.coherence += 1,
            SpecFindingCategory::DownstreamUsability => self.downstream_usability += 1,
            SpecFindingCategory::NeedsEvidence => self.needs_evidence += 1,
        }
        self.total += 1;
        // A needs_evidence finding asks for a fact; it never counts as a blocker,
        // even when a caller built it by hand with blocking set.
        if blocking && category != SpecFindingCategory::NeedsEvidence {
            self.blocking += 1;
        }
    }

    pub fn is_converged(&self) -> bool {
        self.blocking == 0
    }
}

/// Who authorizes a converged review to proceed to slice minting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpecMintPolicy {
    #[default]
    Auto,
    Owner,
}

impl SpecMintPolicy {
    fn is_auto(&self) -> bool {
        *self == Self::Auto
    }

    pub fn token(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Owner => "owner",
        }
    }

    pub fn display_line(self) -> &'static str {
        match self {
            Self::Auto => "mint: auto",
            Self::Owner => "mint: owner decides",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpecDocument {
    pub schema: u32,
    pub sections: BTreeMap<String, String>,
    /// Repository-relative files that every slice may append to without reordering.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub append_only_files: Vec<String>,
    /// Repository-relative files and directories (`dir/`) the spec cites only as
    /// context: mint sets citations under them aside instead of counting them as
    /// fence claims, and refuses any slice whose fence would let it edit them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub read_only: Vec<String>,
    /// Maximum fence units per slice set by the admitted draft, not by a panel reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence_units: Option<usize>,
    /// Non-blocking observations made before the first panel round. These are
    /// stored with the campaign document so a caller can see advisory omissions
    /// without turning them into findings that consume every round.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub validation_notes: Vec<String>,
    /// Draft-authorized policy persisted with the campaign fold, not supplied by
    /// an aggregator. Missing metadata on older campaigns retains automatic mint.
    #[serde(default, skip_serializing_if = "SpecMintPolicy::is_auto")]
    pub mint: SpecMintPolicy,
}

impl SpecDocument {
    pub fn new() -> Self {
        Self {
            schema: SPEC_DOCUMENT_SCHEMA_V1,
            sections: BTreeMap::new(),
            append_only_files: Vec::new(),
            read_only: Vec::new(),
            fence_units: None,
            validation_notes: Vec::new(),
            mint: SpecMintPolicy::Auto,
        }
    }

    pub fn accrete(&self, accepted_sections: &BTreeMap<String, String>) -> Self {
        let mut next = self.clone();
        for (section, text) in accepted_sections {
            if !section.trim().is_empty() && !text.trim().is_empty() {
                next.sections.insert(section.clone(), text.clone());
            }
        }
        next
    }

    /// Fold persisted round maps in ascending round order. A later map may revise
    /// only one section, so absent keys carry forward from the previous round.
    pub fn from_accepted_section_rounds<'a>(
        rounds: impl IntoIterator<Item = &'a BTreeMap<String, String>>,
    ) -> Self {
        let mut document = Self::new();
        for accepted_sections in rounds {
            document = document.accrete(accepted_sections);
        }
        document
    }

    /// Test shorthand for [`Self::accrete_guarded_ticketed`] that passes no extra
    /// section tickets from durable normative rulings.
    #[cfg(test)]
    pub fn accrete_guarded(
        &self,
        accepted_sections: &BTreeMap<String, String>,
        current_findings: &[SpecFinding],
        previous_findings: Option<&[SpecFinding]>,
    ) -> SpecFold {
        self.accrete_guarded_ticketed(
            accepted_sections,
            current_findings,
            previous_findings,
            &BTreeSet::new(),
        )
    }

    /// Append-guarded round fold. A section that already exists in the document is
    /// SETTLED unless the previous round raised a blocking finding naming it; a
    /// settled section may only be replaced when the CURRENT round raises a blocking
    /// finding naming it (the finding is the reopen ticket). Without this guard a
    /// single aggregator reply could silently rewrite already-settled text into
    /// something that contradicts the rest of the document, and the next round would
    /// dutifully report the fresh contradictions, so blocking counts oscillate
    /// instead of converging. Independently, a normative section cannot be replaced
    /// by a drastic shrink or by prose that retains its real content by reference.
    ///
    /// `previous_findings` is `None` for the first round, which has no previous
    /// round: nothing is settled and every non-destructive write is allowed (the
    /// draft's own sections are contested by definition). For a later round pass
    /// `Some`, even when that round raised no findings.
    ///
    /// Returns the next document plus details for replacements refused by either
    /// guard. Section identity uses the document's exact map key.
    ///
    /// `additional_current_tickets` carries section tickets from durable normative
    /// rulings. Callers must derive tickets from known section citations rather than
    /// passing a global authority, so a ruling never opens unrelated sections.
    pub fn accrete_guarded_ticketed(
        &self,
        accepted_sections: &BTreeMap<String, String>,
        current_findings: &[SpecFinding],
        previous_findings: Option<&[SpecFinding]>,
        additional_current_tickets: &BTreeSet<String>,
    ) -> SpecFold {
        // The document's own section names are the authority on what a section name
        // is, so citation scanning resolves against THIS document, including any
        // section the aggregator is adding in this very reply (a new section has no
        // settled text to protect, but it must still resolve as a ticket target).
        let known: Vec<String> = self
            .sections
            .keys()
            .chain(accepted_sections.keys())
            .map(|name| name.trim().to_ascii_lowercase())
            .collect();
        let known_refs: Vec<&str> = known.iter().map(String::as_str).collect();
        let has_previous = previous_findings.is_some();
        let previous_tickets = previous_findings
            .map(|findings| blocking_ticketed_sections(findings, known_refs.iter().copied()))
            .unwrap_or_default();
        let mut current_tickets =
            blocking_ticketed_sections(current_findings, known_refs.iter().copied());
        current_tickets.extend(
            additional_current_tickets
                .iter()
                .map(|section| section.trim().to_ascii_lowercase())
                .filter(|section| known.iter().any(|known_section| known_section == section)),
        );
        let mut document = self.clone();
        let mut suppressed = Vec::new();
        let mut shrink_suppressed = Vec::new();
        for (section, text) in accepted_sections {
            if section.trim().is_empty() || text.trim().is_empty() {
                continue;
            }
            let key = section.trim().to_ascii_lowercase();
            // An open question asked in this round contradicts nothing, and the owner
            // must see it, so the open sections never settle.
            let settled = has_previous
                && normative_spec_section(section)
                && self.sections.contains_key(section)
                && !previous_tickets.contains(&key);
            let shrink_refusal = self.sections.get(section).and_then(|old_text| {
                normative_spec_section(section)
                    .then(|| suspect_replacement_reason(old_text, text))
                    .flatten()
                    .map(|reason| SpecShrinkSuppression {
                        section: section.clone(),
                        old_len: old_text.len(),
                        new_len: text.len(),
                        reason: reason.to_string(),
                    })
            });
            if settled && !current_tickets.contains(&key) {
                suppressed.push(section.clone());
                if let Some(refusal) = shrink_refusal {
                    shrink_suppressed.push(refusal);
                }
                continue;
            }
            if let Some(refusal) = shrink_refusal {
                shrink_suppressed.push(refusal);
                continue;
            }
            document.sections.insert(section.clone(), text.clone());
        }
        SpecFold {
            document,
            suppressed,
            shrink_suppressed,
            unrevised_without_prior_body: Vec::new(),
        }
    }

    /// Fold a delta reply without treating carried-forward sections as proposed
    /// replacements. The prior round's accepted map is authoritative for bytes
    /// named in `unrevised_sections`; inserting those bytes before applying the
    /// revised map keeps the shrink and settled-section checks focused on actual
    /// revisions. A section absent from both reply maps is deliberately neither
    /// carried nor checked here, so the aggregator can record it as an unresolved
    /// finding.
    #[cfg(test)]
    pub fn accrete_guarded_delta(
        &self,
        revised_sections: &BTreeMap<String, String>,
        unrevised_sections: &BTreeMap<String, String>,
        previous_accepted_sections: &BTreeMap<String, String>,
        current_findings: &[SpecFinding],
        previous_findings: Option<&[SpecFinding]>,
    ) -> SpecFold {
        self.accrete_guarded_delta_ticketed(
            revised_sections,
            unrevised_sections,
            previous_accepted_sections,
            current_findings,
            previous_findings,
            &BTreeSet::new(),
        )
    }

    /// Fold a delta reply while allowing durable normative-ruling tickets to reopen
    /// the cited sections. The ticket set applies only to the current revision; an
    /// unrevised section still carries its prior accepted bytes unchanged.
    pub fn accrete_guarded_delta_ticketed(
        &self,
        revised_sections: &BTreeMap<String, String>,
        unrevised_sections: &BTreeMap<String, String>,
        previous_accepted_sections: &BTreeMap<String, String>,
        current_findings: &[SpecFinding],
        previous_findings: Option<&[SpecFinding]>,
        additional_current_tickets: &BTreeSet<String>,
    ) -> SpecFold {
        let mut carried = self.clone();
        let mut unrevised_without_prior_body = Vec::new();
        for (section, reason) in unrevised_sections {
            let previous = previous_accepted_sections
                .iter()
                .find(|(previous_name, text)| {
                    previous_name.eq_ignore_ascii_case(section) && !text.trim().is_empty()
                });
            if let Some((previous_name, text)) = previous {
                if !previous_name.trim().is_empty() {
                    carried.sections.insert(previous_name.clone(), text.clone());
                    continue;
                }
            }
            unrevised_without_prior_body.push(SpecUnrevisedCarrySuppression {
                section: section.clone(),
                reason: reason.clone(),
            });
        }
        let mut fold = carried.accrete_guarded_ticketed(
            revised_sections,
            current_findings,
            previous_findings,
            additional_current_tickets,
        );
        fold.unrevised_without_prior_body = unrevised_without_prior_body;
        fold
    }

    pub fn text(&self) -> String {
        self.sections
            .iter()
            .map(|(section, text)| format!("## {section}\n{text}"))
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    pub fn has_required_sections(&self) -> bool {
        missing_spec_draft_sections(self.sections.keys())
            .0
            .is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpecShrinkSuppression {
    pub section: String,
    pub old_len: usize,
    pub new_len: usize,
    pub reason: String,
}

/// An unrevised disposition whose prior-round body is absent or blank. The
/// model's reason is retained so the merge leg can publish the failed carry as
/// a named suppression instead of silently producing no section bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpecUnrevisedCarrySuppression {
    pub section: String,
    pub reason: String,
}

/// Result of one append-guarded fold: the next document plus replacements refused
/// by the settled-section guard, destructive-shrink guard, or an impossible carry.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpecFold {
    pub document: SpecDocument,
    pub suppressed: Vec<String>,
    pub shrink_suppressed: Vec<SpecShrinkSuppression>,
    pub unrevised_without_prior_body: Vec<SpecUnrevisedCarrySuppression>,
}

/// Collect the section names a set of findings opens for rewrite. Only blocking
/// Sections that this round's blocking findings name, lowercased. Used in BOTH
/// directions: the append guard refuses to rewrite a section absent from this
/// set, and the aggregator prompt requires a revision-or-stated-refusal for
/// every section present in it.
///
/// A finding's `section` is FREE PROSE, not a delimited list, and panels write it
/// as a citation rather than a key: production values include "design; interfaces",
/// "chair_rulings_v3 / cr-2, cr-4, and cr-10", "interfaces / i-07 and i-12", and
/// "intent and design / d-07". Splitting on ';' alone therefore yielded whole
/// citations as pseudo-section-names, which broke both directions at once: the
/// guard refused legitimate revisions because "chair_rulings_v3 / cr-2" did not
/// equal "chair_rulings_v3", and the prompt demanded revisions to sections that do
/// not exist. So match by SCANNING the citation for known section keys instead of
/// parsing it: `known` is the document's own section set, which is the only
/// authority on what a section name is. Item ids (cr-2, i-07) are deliberately
/// ignored, since the unit of revision is the section.
///
/// A finding with `section: None`, or one naming nothing recognizable, tickets
/// nothing: a global finding must never license rewriting every section.
pub fn blocking_ticketed_sections<'a>(
    findings: &[SpecFinding],
    known: impl IntoIterator<Item = &'a str>,
) -> BTreeSet<String> {
    let known = known
        .into_iter()
        .map(|name| name.trim().to_ascii_lowercase())
        .filter(|name| !name.is_empty())
        .collect::<Vec<_>>();
    findings
        .iter()
        .filter(|finding| finding.blocking)
        .flat_map(|finding| resolved_finding_sections(finding, &known))
        .collect()
}

fn ruling_content_words(text: &str) -> BTreeSet<String> {
    const STOP_WORDS: &[&str] = &[
        "about",
        "after",
        "again",
        "also",
        "because",
        "before",
        "being",
        "below",
        "between",
        "chair",
        "could",
        "draft",
        "each",
        "every",
        "from",
        "have",
        "into",
        "must",
        "only",
        "other",
        "requirement",
        "rewrite",
        "ruling",
        "section",
        "should",
        "spec",
        "specification",
        "that",
        "their",
        "then",
        "there",
        "these",
        "they",
        "this",
        "those",
        "through",
        "under",
        "using",
        "what",
        "when",
        "where",
        "which",
        "while",
        "with",
        "would",
    ];
    text.split(|character: char| !character.is_alphanumeric())
        .map(str::to_lowercase)
        .filter(|word| word.len() >= 3 && word.chars().any(char::is_alphabetic))
        .filter(|word| !STOP_WORDS.contains(&word.as_str()))
        .collect()
}

/// Resolve the section names a ruling explicitly cites without deciding whether the
/// cited prose shares the ruling's subject. Persist this result before later folds.
pub fn normative_ruling_cited_sections<'a>(
    ruling: &SpecNormativeRuling,
    known: impl IntoIterator<Item = &'a str>,
) -> BTreeSet<String> {
    let known = known
        .into_iter()
        .map(|name| name.trim().to_ascii_lowercase())
        .filter(|name| !name.is_empty())
        .collect::<Vec<_>>();
    ruling.cited_sections.clone().unwrap_or_else(|| {
        resolved_citation_sections(&format!("{}\n{}", ruling.question, ruling.answer), &known)
    })
}

/// Classify explicit ruling citations before they become rewrite authority. A wrong
/// citation is more dangerous than an absent one because it looks valid while aiming
/// at unrelated prose, so citation existence alone never opens a section for editing.
pub fn assess_normative_ruling_citations(
    rulings: &[SpecNormativeRuling],
    sections: &BTreeMap<String, String>,
) -> SpecRulingCitationAssessment {
    let normalized_sections = sections
        .iter()
        .map(|(name, text)| (name.trim().to_ascii_lowercase(), text))
        .collect::<BTreeMap<_, _>>();
    let known = normalized_sections.keys().cloned().collect::<Vec<_>>();
    let mut assessment = SpecRulingCitationAssessment::default();
    for ruling in rulings {
        let ruling_text = format!("{}\n{}", ruling.question, ruling.answer);
        let citations = normative_ruling_cited_sections(ruling, known.iter().map(String::as_str));
        let ruling_words = ruling_content_words(&ruling_text);
        for section in citations {
            let normalized = section.trim().to_ascii_lowercase();
            let Some(section_text) = normalized_sections.get(&normalized) else {
                continue;
            };
            let citation = SpecRulingSectionCitation {
                ruling_id: ruling.id.clone(),
                round_index: ruling.round_index,
                section: normalized.clone(),
            };
            let section_name_words = ruling_content_words(&normalized.replace('_', " "));
            let ruling_subject = ruling_words
                .difference(&section_name_words)
                .cloned()
                .collect::<BTreeSet<_>>();
            if !ruling_subject.is_disjoint(&ruling_content_words(section_text)) {
                assessment.ticketed_sections.insert(normalized);
                assessment.actionable.push(citation);
            } else {
                assessment.suspect.push(citation);
            }
        }
    }
    assessment
}

/// Collect sections whose names a ruling cites and whose current text shares its
/// subject vocabulary; only these sections gain authority for reconsideration.
pub fn normative_ruling_ticketed_sections(
    rulings: &[SpecNormativeRuling],
    sections: &BTreeMap<String, String>,
) -> BTreeSet<String> {
    assess_normative_ruling_citations(rulings, sections).ticketed_sections
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SpecSlice {
    pub id: String,
    // Every list-typed field tolerates a bare prose string (coerced to a
    // one-element list): aggregator models routinely narrate a single value
    // where the contract says sequence; rejecting that shape would wedge the
    // whole merge round instead of recording one criterion.
    #[serde(deserialize_with = "deserialize_string_or_seq")]
    pub acceptance_criteria: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_string_or_seq")]
    pub dependencies: Vec<String>,
    #[serde(
        default,
        alias = "file_fences",
        deserialize_with = "deserialize_string_or_seq"
    )]
    pub file_fence: Vec<String>,
}

impl SpecSlice {
    /// Count physical non-empty lines, including newlines within a criterion.
    pub fn acceptance_line_count(&self) -> usize {
        self.acceptance_criteria
            .iter()
            .flat_map(|criterion| criterion.lines())
            .filter(|line| !line.trim().is_empty())
            .count()
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StringOrSeq {
    String(String),
    Seq(Vec<String>),
}

fn deserialize_string_or_seq<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    match StringOrSeq::deserialize(deserializer)? {
        StringOrSeq::String(value) => Ok(vec![value]),
        StringOrSeq::Seq(values) => Ok(values),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SpecSlicePlan {
    pub schema: u32,
    pub slices: Vec<SpecSlice>,
    /// How many slices the aggregator BELIEVES it emitted, stated separately from
    /// the array so the two can be compared.
    ///
    /// An aggregator can narrate six slices in prose and emit one in the machine
    /// plan. Minting faithfully produces that one, and nothing else would reject
    /// it, because a one-slice plan is valid on its own terms.
    ///
    /// The count is a claim the model writes while looking at its own prose, so
    /// comparing it against the array turns "the plan silently under-covers the
    /// spec" into a pure arity check that needs no prose parsing and no judgment.
    /// Absent means the reply predates the field, which is not an error.
    #[serde(default, alias = "slice_count")]
    pub declared_slice_count: Option<usize>,
    /// Campaign-level paths intentionally shared by serialized slices. The field
    /// stays absent for ordinary plans so their persisted wire shape is unchanged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shared_serialized_paths: Vec<String>,
}

/// Normalize explicitly declared append-only files and reject paths that can escape
/// the repository or expand a slice fence through a glob.
pub fn validated_append_only_files(paths: &[String]) -> Result<Vec<String>, String> {
    let mut normalized = Vec::new();
    let mut seen = BTreeSet::new();
    for raw_path in paths {
        let path = raw_path.trim();
        let normalized_path = path.trim_start_matches("./");
        let windows_absolute = path.as_bytes().get(1) == Some(&b':')
            && path.as_bytes().first().is_some_and(u8::is_ascii_alphabetic);
        let invalid_component = normalized_path
            .split('/')
            .any(|component| component.is_empty() || matches!(component, "." | ".."));
        if normalized_path.is_empty()
            || path.starts_with('/')
            || path.starts_with('\\')
            || path.contains('\\')
            || windows_absolute
            || path
                .chars()
                .any(|character| matches!(character, '*' | '?' | '[' | ']'))
            || invalid_component
        {
            return Err(format!(
                "append_only_files path {raw_path:?} must be a repository-relative file path without absolute prefixes, '..' components, or glob characters"
            ));
        }
        if seen.insert(normalized_path) {
            normalized.push(normalized_path.to_owned());
        }
    }
    Ok(normalized)
}

/// Normalize the front-matter `read_only` paths. Each is a repository-relative
/// file, or a directory written with a trailing `/`; absolute paths, `.`/`..`
/// components, backslashes and glob characters are refused because a read-only
/// path must name exactly the code no slice may edit. Whether each path exists
/// is checked separately at fire: at the integration ref when the draft names
/// one, otherwise in the campaign root's working tree.
pub fn validated_read_only_paths(paths: &[String]) -> Result<Vec<String>, String> {
    let mut normalized = Vec::new();
    let mut seen = BTreeSet::new();
    for raw_path in paths {
        let path = raw_path.trim();
        let normalized_path = path.trim_start_matches("./");
        let windows_absolute = path.as_bytes().get(1) == Some(&b':')
            && path.as_bytes().first().is_some_and(u8::is_ascii_alphabetic);
        // One trailing slash marks a directory; every other component must be a
        // plain name.
        let invalid_component = normalized_path
            .strip_suffix('/')
            .unwrap_or(normalized_path)
            .split('/')
            .any(|component| component.is_empty() || matches!(component, "." | ".."));
        if normalized_path.is_empty()
            || path.starts_with('/')
            || path.contains('\\')
            || windows_absolute
            || path
                .chars()
                .any(|character| matches!(character, '*' | '?' | '[' | ']' | '{' | '}' | '"'))
            || invalid_component
        {
            return Err(format!(
                "read_only path {raw_path:?} must be a repository-relative file or directory (dir/) without absolute prefixes, '..' components, or glob characters"
            ));
        }
        if seen.insert(normalized_path) {
            normalized.push(normalized_path.to_owned());
        }
    }
    Ok(normalized)
}

/// Add the front-matter append-only files to every slice fence. The paths remain
/// ordinary overlaps: workers may append independently, without shared-path chains.
pub fn include_append_only_file_fences(
    plan: &mut SpecSlicePlan,
    append_only_files: &[String],
) -> Result<Vec<String>, String> {
    let paths = validated_append_only_files(append_only_files)?;
    for path in &paths {
        for slice in &mut plan.slices {
            if !slice
                .file_fence
                .iter()
                .any(|fence| normalize_fence(fence) == *path)
            {
                slice.file_fence.push(path.clone());
            }
        }
    }
    Ok(paths)
}

/// Named phase failure when mint requires a slice plan and the fold output has
/// null or no `slice_plan`. A raw serde error here used to terminalize the
/// campaign after the owner had already approved minting.
pub const SLICE_PLAN_ABSENT: &str = "slice_plan_absent";

// Persisted attempt codes from the spec merge and ruling-application fold guards.
/// A fold exceeded the spec draft byte ceiling. The 100 KB ceiling leaves room
/// below the size of drafts known to exhaust a merge attempt's output budget.
pub const FOLD_OVER_BUDGET: &str = "fold_over_budget";
pub const OWNER_REPLACEMENT_PROTECTED: &str = "owner_replacement_protected";
pub const RULING_UNREVISED_SECTIONS: &str = "ruling_unrevised_sections";
pub const RULING_FOLD_GUARD: &str = "ruling_fold_guard";
pub const RULING_MOVE_GUARD: &str = "ruling_move_guard";

pub const SLICE_PLAN_CAP_REGRESSED: &str = "slice_plan_cap_regressed";
/// A merge reply whose citations name no blocking finding of the round. Only that
/// list is asked for again; the rest of the reply stands.
pub const CHAIR_SUPPLY_REASK: &str = "aggregator_chair_supply_reask";

const SLICE_PLAN_GUARD_REFUSAL_KEY: &str = "slice_plan_guard_refusal";

/// Which aggregator/fold reply produced a missing required slice plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlicePlanAbsent {
    pub code: &'static str,
    pub reply_id: String,
    pub detail: String,
}

/// Bounded recovery for a missing required slice plan: one aggregator re-ask,
/// then park with the fold intact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlicePlanAbsentRecovery {
    Reask,
    Park,
}

/// Stable rejection vocabulary emitted by the mint classifier. Parked asks use
/// these exact tokens so an operator can distinguish a generated-plan rejection
/// from a genuinely absent plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlicePlanRejectionClass {
    FenceOverlapRejected,
    FileChurnRejected,
    SharedSerializedPathsRequireIntegrationRef,
    ArityMismatch,
    MechanicalValidationRejected,
    /// Mint refused the plan because the folded spec's citations and the slice
    /// fences do not meet (fence-citation overlap), or because a citation names a
    /// directory. Like every other rejection, this parks with the fold intact.
    FenceCitationRefused,
}

/// Execution safety available to a slice plan at the mint boundary. Shared paths
/// are safe only when each slice is cut from the campaign integration ref after
/// its predecessor has landed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpecSlicePlanExecution {
    Unserialized,
    SerializedOnIntegrationRef,
}

impl SlicePlanRejectionClass {
    const ALL: [Self; 6] = [
        Self::FenceOverlapRejected,
        Self::FileChurnRejected,
        Self::SharedSerializedPathsRequireIntegrationRef,
        Self::ArityMismatch,
        Self::MechanicalValidationRejected,
        Self::FenceCitationRefused,
    ];

    pub const fn token(self) -> &'static str {
        match self {
            Self::FenceOverlapRejected => "fence_overlap_rejected",
            Self::FileChurnRejected => "file_churn_rejected",
            Self::SharedSerializedPathsRequireIntegrationRef => {
                "shared_serialized_paths_require_integration_ref"
            }
            Self::ArityMismatch => "arity_mismatch",
            Self::MechanicalValidationRejected => "mechanical_validation_rejected",
            Self::FenceCitationRefused => "fence_citation_refused",
        }
    }

    pub const fn needs_scope_ruling(self) -> bool {
        matches!(
            self,
            Self::FenceOverlapRejected | Self::FileChurnRejected | Self::FenceCitationRefused
        )
    }
}

/// Whether the attempt's own error records a spec guard refusing a reply.
/// Provider codes and messages nested in the error are not guard provenance.
pub fn is_spec_attempt_guard_refusal(error: &serde_json::Value) -> bool {
    let Some(code) = error.get("code").and_then(serde_json::Value::as_str) else {
        return false;
    };
    if matches!(
        code,
        FOLD_OVER_BUDGET
            | OWNER_REPLACEMENT_PROTECTED
            | RULING_UNREVISED_SECTIONS
            | RULING_FOLD_GUARD
            | RULING_MOVE_GUARD
            | SLICE_PLAN_CAP_REGRESSED
            | CHAIR_SUPPLY_REASK
    ) {
        return true;
    }
    // The re-ask records all rejected plan classes as one comma-separated code.
    // Without a marker or another class, mechanical_validation_rejected can also
    // mean the campaign failed to load, before any plan could be validated.
    let classes = code.split(',');
    let mechanical = SlicePlanRejectionClass::MechanicalValidationRejected.token();
    (error
        .get(SLICE_PLAN_GUARD_REFUSAL_KEY)
        .and_then(serde_json::Value::as_bool)
        == Some(true)
        || classes.clone().any(|class| class != mechanical))
        && classes.into_iter().all(|token| {
            SlicePlanRejectionClass::ALL
                .iter()
                .any(|class| class.token() == token)
        })
}

/// A decoded, generated slice plan that failed mechanical mint validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlicePlanRejected {
    pub classes: Vec<SlicePlanRejectionClass>,
    pub detail: String,
}

impl SlicePlanRejected {
    pub fn attempt_error_json(&self) -> String {
        serde_json::json!({
            "code": self.class_tokens(),
            "detail": self.detail,
            SLICE_PLAN_GUARD_REFUSAL_KEY: true,
        })
        .to_string()
    }

    pub fn class_tokens(&self) -> String {
        self.classes
            .iter()
            .map(|class| class.token())
            .collect::<Vec<_>>()
            .join(",")
    }

    pub fn needs_scope_ruling(&self) -> bool {
        self.classes.iter().any(|class| class.needs_scope_ruling())
    }
}

/// Mint-time classification of a fold/aggregator object that must carry a slice plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MintSlicePlanOutcome {
    Present(SpecSlicePlan),
    Rejected {
        plan: SpecSlicePlan,
        rejection: SlicePlanRejected,
    },
    Reask(SlicePlanAbsent),
    Park(SlicePlanAbsent),
}

/// Classify a required `slice_plan` before deserialization.
///
/// If the field is missing or null, return `slice_plan_absent` and include the
/// reply ID. Deserialize only non-null values so a missing plan is a named
/// phase outcome instead of a serde error such as `invalid type: null, expected
/// struct SpecSlicePlan`.
fn required_slice_plan_from_fold_output(
    fold_output: &serde_json::Value,
    reply_id: &str,
) -> Result<SpecSlicePlan, SlicePlanAbsent> {
    let absent = |detail: String| SlicePlanAbsent {
        code: SLICE_PLAN_ABSENT,
        reply_id: reply_id.to_string(),
        detail,
    };
    let plan_value = match fold_output.get("slice_plan") {
        None => return Err(absent(format!("reply {reply_id} omitted slice_plan"))),
        Some(serde_json::Value::Null) => {
            return Err(absent(format!("reply {reply_id} carried null slice_plan")))
        }
        Some(plan) => plan,
    };
    serde_json::from_value(plan_value.clone()).map_err(|error| {
        absent(format!(
            "reply {reply_id} carried an unusable slice_plan: {error}"
        ))
    })
}

/// First absence re-asks the aggregator for the machine plan; a second absence
/// parks. The fold is already durable and must not be discarded.
pub fn slice_plan_absent_recovery(prior_absent_retries: u32) -> SlicePlanAbsentRecovery {
    if prior_absent_retries == 0 {
        SlicePlanAbsentRecovery::Reask
    } else {
        SlicePlanAbsentRecovery::Park
    }
}

/// Classify every mint candidate through one presence, decode, mechanical-validation,
/// and missing-plan recovery path. Callers that cannot prove serialized integration
/// receive the safe default, which refuses shared path declarations.
#[cfg(test)]
pub fn mint_slice_plan_from_fold_output(
    fold_output: &serde_json::Value,
    reply_id: &str,
    prior_absent_retries: u32,
) -> MintSlicePlanOutcome {
    mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
        fold_output,
        reply_id,
        prior_absent_retries,
        SpecPlanCaps::default(),
        SpecSlicePlanExecution::Unserialized,
        &[],
    )
}

/// Classify a mint candidate with the campaign's caps, execution guarantee and append-only files.
pub fn mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
    fold_output: &serde_json::Value,
    reply_id: &str,
    prior_absent_retries: u32,
    caps: SpecPlanCaps,
    execution: SpecSlicePlanExecution,
    append_only_files: &[String],
) -> MintSlicePlanOutcome {
    match required_slice_plan_from_fold_output(fold_output, reply_id) {
        Ok(plan) => {
            let validation = validate_slice_plan_with_execution_and_append_only_files(
                &plan,
                caps,
                execution,
                append_only_files,
            );
            if validation.valid {
                MintSlicePlanOutcome::Present(plan)
            } else {
                let rejection = SlicePlanRejected {
                    classes: validation.rejection_classes(),
                    detail: validation.rejection_finding(),
                };
                MintSlicePlanOutcome::Rejected { plan, rejection }
            }
        }
        Err(absent) => match slice_plan_absent_recovery(prior_absent_retries) {
            SlicePlanAbsentRecovery::Reask => MintSlicePlanOutcome::Reask(absent),
            SlicePlanAbsentRecovery::Park => MintSlicePlanOutcome::Park(absent),
        },
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpecSliceInteraction {
    pub left_slice: String,
    pub right_slice: String,
    pub shared_files: Vec<String>,
    pub dependency: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FenceSpecMismatch {
    pub slice_id: String,
    pub fence: String,
    pub checkable_prefix: String,
    pub nearest_spec_paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpecPathWarning {
    pub slice_id: String,
    pub spec_path: String,
}

impl SpecPathWarning {
    pub fn detail(&self) -> String {
        format!(
            "slice {} mentions spec path {} outside its file fence; the mention may be read-only evidence or work owned by another slice",
            self.slice_id, self.spec_path
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpecPlanValidation {
    pub valid: bool,
    pub interactions: Vec<SpecSliceInteraction>,
    pub fence_overlap_files: Vec<String>,
    pub file_churn_files: Vec<String>,
    /// Declared or dependency-ordered shared paths that could not be admitted
    /// because this mint lacks the integration-ref serialization guarantee.
    pub shared_serialized_paths_without_integration_ref: Vec<String>,
    pub arity_mismatch: Option<SlicePlanArityMismatch>,
    pub fence_spec_mismatches: Vec<FenceSpecMismatch>,
    /// Prose can name read-only evidence or another slice's files. These notices
    /// never affect plan validity or become mechanical rejection reasons.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spec_path_warnings: Vec<SpecPathWarning>,
    pub rejection_reasons: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlicePlanArityMismatch {
    pub declared: usize,
    pub carried: usize,
}

impl SpecPlanValidation {
    pub fn rejection_classes(&self) -> Vec<SlicePlanRejectionClass> {
        let mut classes = Vec::new();
        if !self.fence_overlap_files.is_empty() {
            classes.push(SlicePlanRejectionClass::FenceOverlapRejected);
        }
        if !self.file_churn_files.is_empty() {
            classes.push(SlicePlanRejectionClass::FileChurnRejected);
        }
        if !self
            .shared_serialized_paths_without_integration_ref
            .is_empty()
        {
            classes.push(SlicePlanRejectionClass::SharedSerializedPathsRequireIntegrationRef);
        }
        if self.arity_mismatch.is_some() {
            classes.push(SlicePlanRejectionClass::ArityMismatch);
        }
        let arity_reason = self.arity_mismatch.as_ref().map(|mismatch| {
            format!(
                "slice plan declares {} slices but carries {}; the machine plan must cover every slice the plan describes",
                mismatch.declared, mismatch.carried
            )
        });
        if self
            .rejection_reasons
            .iter()
            .any(|reason| Some(reason) != arity_reason.as_ref())
        {
            classes.push(SlicePlanRejectionClass::MechanicalValidationRejected);
        }
        if classes.is_empty() && !self.valid {
            classes.push(SlicePlanRejectionClass::MechanicalValidationRejected);
        }
        classes
    }

    pub fn rejection_finding(&self) -> String {
        let mut parts = self.rejection_reasons.clone();
        if !self.fence_overlap_files.is_empty() {
            parts.push(format!(
                "fence overlap: {}",
                self.fence_overlap_files.join(", ")
            ));
        }
        if !self.file_churn_files.is_empty() {
            parts.push(format!(
                "file churn across {} path(s): {}",
                self.file_churn_files.len(),
                self.file_churn_files.join(", ")
            ));
        }
        if !self
            .shared_serialized_paths_without_integration_ref
            .is_empty()
        {
            parts.push(shared_serialized_paths_refusal_detail(
                &self.shared_serialized_paths_without_integration_ref,
            ));
        }
        if parts.is_empty() {
            "slice plan passed mechanical validation".to_string()
        } else {
            parts.join("; ")
        }
    }
}

/// Enumerate interactions before rejecting a plan.  The result is intentionally
/// data-only so the caller can render it and the validator stays deterministic.
pub fn enumerate_cross_slice_interactions(plan: &SpecSlicePlan) -> Vec<SpecSliceInteraction> {
    let mut interactions = Vec::new();
    for (left_index, left) in plan.slices.iter().enumerate() {
        let left_files = left
            .file_fence
            .iter()
            .map(|file| normalize_fence(file))
            .collect::<BTreeSet<_>>();
        for right in plan.slices.iter().skip(left_index + 1) {
            let right_files = right
                .file_fence
                .iter()
                .map(|file| normalize_fence(file))
                .collect::<BTreeSet<_>>();
            let shared_files = left_files
                .intersection(&right_files)
                .cloned()
                .collect::<Vec<_>>();
            let dependency = left.dependencies.iter().any(|dep| dep == &right.id)
                || right.dependencies.iter().any(|dep| dep == &left.id);
            if !shared_files.is_empty() || dependency {
                interactions.push(SpecSliceInteraction {
                    left_slice: left.id.clone(),
                    right_slice: right.id.clone(),
                    shared_files,
                    dependency,
                });
            }
        }
    }
    interactions
}

/// Top-level directories that hold a whole tree of crates, packages, tests,
/// docs or scripts. A fence of `<one of these>/**` covers all of them at once.
const WHOLE_TREE_ROOTS: &[&str] = &[
    "crates", "packages", "modules", "apps", "libs", "services", "plugins", "tests", "test",
    "docs", "doc", "scripts", "script",
];

/// Directories whose children are separate crates or packages, so a span is
/// counted per child (`crates/a` and `crates/b` are two).
const MEMBER_CONTAINERS: &[&str] = &[
    "crates", "packages", "modules", "apps", "libs", "services", "plugins",
];

fn fence_segment_has_glob(segment: &str) -> bool {
    segment
        .chars()
        .any(|character| matches!(character, '*' | '?' | '[' | ']' | '{' | '}'))
}

/// A segment that matches any name in its directory: `**`, `*`, or `*.ext`.
fn fence_segment_is_tree_wide(segment: &str) -> bool {
    segment == "**"
        || segment == "*"
        || segment
            .strip_prefix("*.")
            .is_some_and(|extension| !extension.is_empty() && !fence_segment_has_glob(extension))
}

/// True when a fence covers the whole repository or a whole top-level tree
/// (`**`, `crates/**`, `tests/**/*.rs`). A pattern that names a file anywhere
/// (`**/model_router.rs`) is not a whole tree.
fn fence_covers_whole_tree(fence: &str) -> bool {
    let normalized = normalize_fence(fence);
    let segments = normalized
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>();
    let rest = match segments.first() {
        Some(first) if WHOLE_TREE_ROOTS.contains(first) => &segments[1..],
        _ => &segments[..],
    };
    !rest.is_empty()
        && rest
            .iter()
            .all(|segment| fence_segment_is_tree_wide(segment))
}

/// The crates, packages and top-level trees a fence list touches. A file at the
/// repository root is not a tree of its own.
fn fence_units(fences: &[String]) -> BTreeSet<String> {
    let mut units = BTreeSet::new();
    for fence in fences {
        let normalized = normalize_fence(fence);
        let segments = normalized
            .split('/')
            .filter(|segment| !segment.is_empty())
            .collect::<Vec<_>>();
        let literal = segments
            .iter()
            .take_while(|segment| !fence_segment_has_glob(segment))
            .copied()
            .collect::<Vec<_>>();
        match literal.as_slice() {
            [] => {
                units.insert("<repository root>".to_string());
            }
            [container, member, ..] if MEMBER_CONTAINERS.contains(container) => {
                units.insert(format!("{container}/{member}"));
            }
            [container] if MEMBER_CONTAINERS.contains(container) => {
                units.insert(format!("{container}/*"));
            }
            [_file] if segments.len() == 1 => {}
            [top, ..] => {
                units.insert((*top).to_string());
            }
        }
    }
    units
}

/// Validate a slice plan without an execution-order guarantee. This preserves the
/// legacy entry point while refusing shared declarations unless the caller opts
/// into the explicit integration-ref execution contract below.
#[cfg(test)]
pub fn validate_slice_plan(plan: &SpecSlicePlan, caps: SpecPlanCaps) -> SpecPlanValidation {
    validate_slice_plan_with_execution(plan, caps, SpecSlicePlanExecution::Unserialized)
}

/// Transitive predecessors using only dependencies on earlier slices. Invalid
/// forward/unknown edges are rejected separately and cannot establish ordering.
fn slice_dependency_ancestors(plan: &SpecSlicePlan) -> Vec<BTreeSet<usize>> {
    let mut ancestors: Vec<BTreeSet<usize>> = Vec::with_capacity(plan.slices.len());
    for (index, slice) in plan.slices.iter().enumerate() {
        let mut predecessors = BTreeSet::new();
        for dependency in &slice.dependencies {
            if let Some(earlier) = plan.slices.iter().position(|slice| slice.id == *dependency) {
                if earlier < index {
                    predecessors.insert(earlier);
                    predecessors.extend(ancestors[earlier].iter().copied());
                }
            }
        }
        ancestors.push(predecessors);
    }
    ancestors
}

/// Validate a slice plan with the execution guarantee available at the mint
/// boundary. A repeated fence is safe on an integration ref when it is declared
/// shared or every owner is ordered by explicit, possibly transitive dependencies.
/// Integration alone does not order workers; unordered, undeclared owners refuse.
pub fn validate_slice_plan_with_execution(
    plan: &SpecSlicePlan,
    caps: SpecPlanCaps,
    execution: SpecSlicePlanExecution,
) -> SpecPlanValidation {
    validate_slice_plan_with_execution_and_append_only_files(plan, caps, execution, &[])
}

/// Validate a slice plan while allowing declared append-only files to overlap
/// without shared-path declarations or dependency ordering.
pub fn validate_slice_plan_with_execution_and_append_only_files(
    plan: &SpecSlicePlan,
    caps: SpecPlanCaps,
    execution: SpecSlicePlanExecution,
    append_only_files: &[String],
) -> SpecPlanValidation {
    let interactions = enumerate_cross_slice_interactions(plan);
    let ancestors = slice_dependency_ancestors(plan);
    let shared_serialized_paths = plan
        .shared_serialized_paths
        .iter()
        .map(|path| normalize_fence(path))
        .filter(|path| !path.is_empty())
        .collect::<BTreeSet<_>>();
    let mut rejection_reasons = Vec::new();
    let append_only_paths = match validated_append_only_files(append_only_files) {
        Ok(paths) => paths.into_iter().collect::<BTreeSet<_>>(),
        Err(error) => {
            rejection_reasons.push(error);
            BTreeSet::new()
        }
    };
    if plan.schema != 1 {
        rejection_reasons.push("slice plan schema must be 1".to_string());
    }
    if plan.slices.is_empty() {
        rejection_reasons.push("slice plan must contain at least one slice".to_string());
    }
    if plan.slices.len() > caps.max_slices {
        rejection_reasons.push(format!(
            "slice count {} exceeds cap {}",
            plan.slices.len(),
            caps.max_slices
        ));
    }
    // Arity check against the aggregator's own stated count. A plan that carries
    // fewer slices than its author counted is under-covering the spec, and the
    // missing slices are invisible downstream: minting is faithful, so the work
    // simply never exists. Rejecting here costs one retry; not rejecting
    // loses those slices.
    let arity_mismatch = plan.declared_slice_count.and_then(|declared| {
        (declared != plan.slices.len()).then_some(SlicePlanArityMismatch {
            declared,
            carried: plan.slices.len(),
        })
    });
    if let Some(mismatch) = &arity_mismatch {
        rejection_reasons.push(format!(
            "slice plan declares {} slices but carries {}; the machine plan must \
             cover every slice the plan describes",
            mismatch.declared, mismatch.carried
        ));
    }

    let mut ids = BTreeSet::new();
    let mut file_owners = HashMap::<String, Vec<usize>>::new();
    for (index, slice) in plan.slices.iter().enumerate() {
        if slice.id.trim().is_empty() || !ids.insert(slice.id.clone()) {
            rejection_reasons.push(format!("slice id is empty or duplicated: {}", slice.id));
        }
        if slice.acceptance_criteria.is_empty()
            || slice
                .acceptance_criteria
                .iter()
                .any(|criterion| criterion.trim().is_empty())
        {
            rejection_reasons.push(format!(
                "slice {} has no usable acceptance criteria",
                slice.id
            ));
        }
        if slice.acceptance_criteria.len() > caps.max_acceptance_criteria {
            rejection_reasons.push(format!(
                "slice {} has {} acceptance criteria, cap is {}",
                slice.id,
                slice.acceptance_criteria.len(),
                caps.max_acceptance_criteria
            ));
        }
        // A slice with no fence runs unfenced, and it also passes the overlap and
        // citation gates trivially because it has nothing to compare. Every slice
        // writes something; a slice whose only output is a report or inventory
        // fences the report file it writes.
        if slice.file_fence.is_empty() {
            rejection_reasons.push(format!(
                "slice {} has no file fence; every slice must fence the files it may change \
                 (a report-only slice fences the report file it writes)",
                slice.id
            ));
        }
        for fence in &slice.file_fence {
            if fence_covers_whole_tree(fence) {
                rejection_reasons.push(format!(
                    "slice {} fence {fence:?} covers a whole top-level tree; a fence names files, \
                     or at most one crate's or package's subtree",
                    slice.id
                ));
            }
        }
        let units = fence_units(&slice.file_fence);
        if units.len() > caps.max_fence_units {
            rejection_reasons.push(format!(
                "slice {} fence spans {} crates, packages or top-level trees ({}), cap is {}. \
                 Split it into slices that each own fewer. When one slice must span more, \
                 such as a module move that repoints imports in many crates, the owner refires \
                 with `fence_units: <n>` (at most 32) in the rulings front matter; a ruling \
                 in the text does not raise the cap",
                slice.id,
                units.len(),
                units.into_iter().collect::<Vec<_>>().join(", "),
                caps.max_fence_units
            ));
        }
        let acceptance_lines = slice.acceptance_line_count();
        if acceptance_lines > MAX_SLICE_ACCEPTANCE_LINES {
            rejection_reasons.push(format!(
                "slice {} has {acceptance_lines} acceptance-criteria lines, cap is {}; \
                 split it into smaller slices or merge duplicate criteria without dropping requirements",
                slice.id, MAX_SLICE_ACCEPTANCE_LINES
            ));
        }
        if slice.file_fence.len() > caps.max_fence_entries {
            rejection_reasons.push(format!(
                "slice {} has {} fence entries, cap is {}",
                slice.id,
                slice.file_fence.len(),
                caps.max_fence_entries
            ));
        }
        let token_count = std::iter::once(slice.id.as_str())
            .chain(slice.acceptance_criteria.iter().map(String::as_str))
            .chain(slice.dependencies.iter().map(String::as_str))
            .chain(slice.file_fence.iter().map(String::as_str))
            .flat_map(str::split_whitespace)
            .count();
        if token_count > caps.max_tokens_per_slice {
            rejection_reasons.push(format!(
                "slice {} has {token_count} tokens, cap is {}",
                slice.id, caps.max_tokens_per_slice
            ));
        }
        for fence in &slice.file_fence {
            let normalized = normalize_fence(fence);
            if normalized.is_empty() {
                rejection_reasons.push(format!("slice {} has an empty file fence", slice.id));
            } else if normalized.split('/').any(|part| part == "..") {
                rejection_reasons.push(format!(
                    "slice {} file fence {fence:?} contains a '..' component",
                    slice.id
                ));
            } else {
                let owners = file_owners.entry(normalized).or_default();
                if owners.last() != Some(&index) {
                    owners.push(index);
                }
            }
        }
    }

    let mut fence_overlap_files = Vec::new();
    let mut file_churn_files = Vec::new();
    let mut paths_requiring_integration_ref = shared_serialized_paths.clone();
    for (file, owners) in file_owners {
        let dependency_ordered = owners.len() > 1
            && owners
                .windows(2)
                .all(|pair| ancestors[pair[1]].contains(&pair[0]));
        let append_only = append_only_paths.contains(&file);
        if dependency_ordered && !append_only {
            paths_requiring_integration_ref.insert(file.clone());
        }
        let admitted_by_dependencies = dependency_ordered
            && matches!(
                execution,
                SpecSlicePlanExecution::SerializedOnIntegrationRef
            );
        if owners.len() > 1
            && !append_only
            && !shared_serialized_paths.contains(&file)
            && !admitted_by_dependencies
        {
            fence_overlap_files.push(file.clone());
            file_churn_files.push(file);
        }
    }
    fence_overlap_files.sort();
    file_churn_files.sort();
    let shared_serialized_paths_without_integration_ref: Vec<String> =
        matches!(execution, SpecSlicePlanExecution::Unserialized)
            .then(|| paths_requiring_integration_ref.into_iter().collect())
            .unwrap_or_default();

    for (index, slice) in plan.slices.iter().enumerate() {
        for dependency in &slice.dependencies {
            match plan
                .slices
                .iter()
                .position(|candidate| candidate.id == *dependency)
            {
                // Name the likely cause, not just the violated rule. Authors keep
                // writing CROSS-SPEC preconditions here ("depends on B2A S10"),
                // which is a real dependency expressed in the wrong place: a slice
                // plan can only order slices within its own plan, and anything
                // outside it belongs in the graph's acceptance criteria. The bare form of this
                // message told the author their dependency was unknown, which
                // reads as "you named it wrong" and sends them to fix the spelling.
                None => rejection_reasons.push(format!(
                    "slice {} depends on {}, which is not a slice in this plan. \
                     Dependencies here order slices WITHIN one plan; a precondition \
                     from another spec or an already-merged slice belongs in the \
                     acceptance criteria instead.",
                    slice.id, dependency
                )),
                Some(dependency_index) if dependency_index >= index => rejection_reasons.push(
                    format!("slice {} depends on later slice {}", slice.id, dependency),
                ),
                Some(_) => {}
            }
        }
    }

    let valid = rejection_reasons.is_empty()
        && fence_overlap_files.is_empty()
        && file_churn_files.is_empty()
        && shared_serialized_paths_without_integration_ref.is_empty();
    SpecPlanValidation {
        valid,
        interactions,
        fence_overlap_files,
        file_churn_files,
        shared_serialized_paths_without_integration_ref,
        arity_mismatch,
        fence_spec_mismatches: Vec::new(),
        spec_path_warnings: Vec::new(),
        rejection_reasons,
    }
}

/// Validate the plan against the frozen document without turning prose/path spelling
/// differences into a rejection. Callers can surface every mismatch to reviewers.
#[cfg(test)]
pub fn validate_slice_plan_against_spec(
    plan: &SpecSlicePlan,
    caps: SpecPlanCaps,
    spec_text: &str,
) -> SpecPlanValidation {
    validate_slice_plan_against_spec_with_execution_and_append_only_files(
        plan,
        caps,
        spec_text,
        SpecSlicePlanExecution::Unserialized,
        &[],
    )
}

/// Validate a plan against the folded document with the campaign's execution
/// guarantee and declared append-only files.
pub fn validate_slice_plan_against_spec_with_execution_and_append_only_files(
    plan: &SpecSlicePlan,
    caps: SpecPlanCaps,
    spec_text: &str,
    execution: SpecSlicePlanExecution,
    append_only_files: &[String],
) -> SpecPlanValidation {
    let mut validation = validate_slice_plan_with_execution_and_append_only_files(
        plan,
        caps,
        execution,
        append_only_files,
    );
    validation.fence_spec_mismatches = fence_spec_mismatches(plan, spec_text);
    for slice in &plan.slices {
        for path in slice_spec_path_mentions(plan, slice, spec_text).keys() {
            if !slice
                .file_fence
                .iter()
                .any(|fence| spec_path_inside_fence(path, fence))
            {
                validation.spec_path_warnings.push(SpecPathWarning {
                    slice_id: slice.id.clone(),
                    spec_path: path.clone(),
                });
            }
        }
    }
    validation
}

pub fn fence_spec_mismatches(plan: &SpecSlicePlan, spec_text: &str) -> Vec<FenceSpecMismatch> {
    plan.slices
        .iter()
        .flat_map(|slice| {
            slice.file_fence.iter().filter_map(|fence| {
                let checkable_prefix = fence_checkable_prefix(fence)?;
                (!spec_text.contains(&checkable_prefix)).then(|| FenceSpecMismatch {
                    slice_id: slice.id.clone(),
                    fence: fence.clone(),
                    nearest_spec_paths: spec_path_like_tokens(
                        spec_text,
                        checkable_prefix.split('/').next().unwrap_or_default(),
                    )
                    .into_iter()
                    .take(3)
                    .collect(),
                    checkable_prefix,
                })
            })
        })
        .collect()
}

#[cfg(test)]
pub fn validate_slice_plan_against_spec_and_crates(
    plan: &SpecSlicePlan,
    caps: SpecPlanCaps,
    spec_text: &str,
    existing_crates: &BTreeSet<String>,
) -> SpecPlanValidation {
    validate_slice_plan_against_spec_and_crates_with_execution_and_append_only_files(
        plan,
        caps,
        spec_text,
        existing_crates,
        SpecSlicePlanExecution::Unserialized,
        &[],
    )
}

/// Validate a plan against folded-document and crate constraints with the
/// campaign's execution guarantee and declared append-only files.
pub fn validate_slice_plan_against_spec_and_crates_with_execution_and_append_only_files(
    plan: &SpecSlicePlan,
    caps: SpecPlanCaps,
    spec_text: &str,
    existing_crates: &BTreeSet<String>,
    execution: SpecSlicePlanExecution,
    append_only_files: &[String],
) -> SpecPlanValidation {
    let mut validation = validate_slice_plan_against_spec_with_execution_and_append_only_files(
        plan,
        caps,
        spec_text,
        execution,
        append_only_files,
    );
    let substitutions = fence_crate_substitution_rejections(plan, spec_text, existing_crates);
    if !substitutions.is_empty() {
        validation.valid = false;
        validation.rejection_reasons.extend(substitutions);
    }
    validation
}

fn fence_crate_substitution_rejections(
    plan: &SpecSlicePlan,
    spec_text: &str,
    existing_crates: &BTreeSet<String>,
) -> Vec<String> {
    let spec_paths = spec_path_like_tokens(spec_text, "crates");
    let mut reasons = BTreeSet::new();
    for slice in &plan.slices {
        let slice_paths = slice_spec_path_mentions(plan, slice, spec_text);
        for fence in &slice.file_fence {
            let Some((fence_crate, fence_suffix)) = crate_fence_parts(fence) else {
                continue;
            };
            if !existing_crates.contains(&fence_crate) {
                continue;
            }
            // A fence already named by the spec cannot stand in for a sibling
            // file, even when both crates happen to use the same filename.
            if spec_paths
                .iter()
                .any(|path| spec_path_inside_fence(path, fence))
            {
                continue;
            }
            for (spec_path, same_slice_work) in &slice_paths {
                // Mentions of other slices are context, not a claim that this
                // slice changes their files. Missing mentions remain warnings.
                if !same_slice_work
                    || slice
                        .file_fence
                        .iter()
                        .any(|fence| spec_path_inside_fence(spec_path, fence))
                {
                    continue;
                }
                let Some((spec_crate, spec_suffix)) = crate_fence_parts(spec_path) else {
                    continue;
                };
                if spec_crate == fence_crate || !existing_crates.contains(&spec_crate) {
                    continue;
                }
                let same_suffix = fence_suffix == spec_suffix && !fence_suffix.is_empty();
                let relocated_crate_name = spec_suffix.is_empty()
                    && fence_suffix.last().is_some_and(|segment| {
                        spec_crate
                            .strip_prefix(&format!("{fence_crate}-"))
                            .is_some_and(|suffix| suffix == segment)
                    });
                if same_suffix || relocated_crate_name {
                    reasons.insert(format!(
                        "slice {} fence {} substitutes existing crate crates/{} for spec path {}; crate substitution must be resolved before minting",
                        slice.id, fence, spec_crate, spec_path
                    ));
                }
            }
        }
    }
    reasons.into_iter().collect()
}

fn spec_path_inside_fence(path: &str, fence: &str) -> bool {
    let Some(prefix) = wildcard_free_path_prefix(fence) else {
        return false;
    };
    let path = normalize_fence(path);
    path.trim_end_matches('/') == prefix
        || path
            .strip_prefix(&prefix)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

/// Attribute only recognizable slice statements and blocks. Unattributed prose
/// in a multi-slice spec is not enough evidence for a blocking substitution.
/// A statement naming another slice remains a mention, even inside this slice's
/// block: descriptions commonly explain where the remaining wiring belongs.
fn slice_spec_path_mentions(
    plan: &SpecSlicePlan,
    slice: &SpecSlice,
    spec_text: &str,
) -> BTreeMap<String, bool> {
    let mut paths = BTreeMap::new();
    let mut block_owner = None;
    for line in spec_text.lines() {
        let leading = line
            .trim_start_matches(|c: char| c.is_whitespace() || matches!(c, '#' | '-' | '*' | '`'));
        let leading = leading
            .strip_prefix("Slice ")
            .or_else(|| leading.strip_prefix("slice "))
            .unwrap_or(leading);
        let marker = leading
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
            .next()
            .unwrap_or_default();
        if let Some(owner) = plan.slices.iter().find(|candidate| candidate.id == marker) {
            block_owner = Some(owner.id.as_str());
        } else if line.trim_start().starts_with('#') {
            block_owner = None;
        }
        for statement in line.split(". ") {
            let ids = plan
                .slices
                .iter()
                .filter(|candidate| {
                    statement
                        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
                        .any(|word| word == candidate.id)
                })
                .map(|candidate| candidate.id.as_str())
                .collect::<BTreeSet<_>>();
            let in_slice = ids.contains(slice.id.as_str())
                || block_owner == Some(slice.id.as_str())
                || (plan.slices.len() == 1 && ids.is_empty());
            if !in_slice {
                continue;
            }
            let lower = statement.to_ascii_lowercase();
            let work_claim = lower.contains("belongs in")
                || lower.split_whitespace().any(|word| {
                    matches!(
                        word,
                        "change"
                            | "changes"
                            | "edit"
                            | "edits"
                            | "update"
                            | "updates"
                            | "modify"
                            | "modifies"
                            | "implement"
                            | "implementation"
                            | "owns"
                    )
                });
            let same_slice_work = ids.iter().all(|id| *id == slice.id) && work_claim;
            for path in spec_path_like_tokens(statement, "crates") {
                paths
                    .entry(path)
                    .and_modify(|owned| *owned |= same_slice_work)
                    .or_insert(same_slice_work);
            }
        }
    }
    // Acceptance criteria are slice-local text, but cannot create a spec-side
    // ownership claim: they were generated alongside the fence being checked.
    for criterion in &slice.acceptance_criteria {
        for path in spec_path_like_tokens(criterion, "crates") {
            paths.entry(path).or_insert(false);
        }
    }
    paths
}

fn crate_fence_parts(path: &str) -> Option<(String, Vec<String>)> {
    let normalized = normalize_fence(path);
    let mut components = Vec::new();
    for component in normalized.split('/') {
        if component.is_empty() {
            continue;
        }
        if component
            .chars()
            .any(|character| matches!(character, '*' | '?' | '[' | ']' | '{' | '}'))
        {
            break;
        }
        components.push(component.to_string());
    }
    (components.first().map(String::as_str) == Some("crates") && components.len() >= 2)
        .then(|| (components[1].clone(), components[2..].to_vec()))
}

fn fence_checkable_prefix(fence: &str) -> Option<String> {
    let normalized = normalize_fence(fence);
    let mut components = Vec::new();
    for component in normalized.split('/') {
        if component.is_empty() {
            continue;
        }
        if component
            .chars()
            .any(|character| matches!(character, '*' | '?' | '[' | ']' | '{' | '}'))
        {
            break;
        }
        components.push(component);
    }
    if components.len() < 2 {
        return None;
    }
    // The final path component may be an existing file or a directory created by the
    // slice, so the prose need not name it. Retain the parent directory as the stable claim.
    if components.len() > 2 {
        components.pop();
    }
    Some(components.join("/"))
}

fn spec_path_like_tokens(spec_text: &str, first_component: &str) -> Vec<String> {
    let mut paths = Vec::new();
    let mut token = String::new();
    let mut finish = |token: &mut String| {
        let candidate = token
            .trim_start_matches("./")
            .trim_end_matches(|character: char| matches!(character, '.' | ',' | ';' | ':'));
        if candidate.contains('/')
            && candidate.split('/').next() == Some(first_component)
            && !paths.iter().any(|path| path == candidate)
        {
            paths.push(candidate.to_string());
        }
        token.clear();
    };
    for character in spec_text.chars().chain(std::iter::once(' ')) {
        if character.is_ascii_alphanumeric() || matches!(character, '/' | '_' | '-' | '.') {
            token.push(character);
        } else if !token.is_empty() {
            finish(&mut token);
        }
    }
    paths
}

/// Compare fence paths without redundant separators or `.` segments. Keep the
/// trailing subtree slash, and leave absolute prefixes and `..` visible so
/// containment checks can refuse them.
pub fn normalize_fence(value: &str) -> String {
    let value = value.trim();
    let mut normalized = String::with_capacity(value.len());
    if value.starts_with('/') {
        normalized.push('/');
    }
    for part in value.split('/').filter(|part| !matches!(*part, "" | ".")) {
        if !normalized.is_empty() && !normalized.ends_with('/') {
            normalized.push('/');
        }
        normalized.push_str(part);
    }
    if value.ends_with('/') && !normalized.is_empty() && !normalized.ends_with('/') {
        normalized.push('/');
    }
    normalized
}

/// The leading path of a fence or declared path, stopping at the first segment
/// that carries a glob character. `crates/a/*.rs` yields `crates/a`; a value
/// whose very first segment globs yields None.
fn wildcard_free_path_prefix(value: &str) -> Option<String> {
    let mut components = Vec::new();
    let normalized = normalize_fence(value);
    for component in normalized.split('/') {
        if component.is_empty() {
            continue;
        }
        if component
            .chars()
            .any(|character| matches!(character, '*' | '?' | '[' | ']' | '{' | '}'))
        {
            break;
        }
        components.push(component);
    }
    (!components.is_empty()).then(|| components.join("/"))
}

/// Describe the declared or dependency-ordered shared paths a mint could not admit.
///
/// The paths are listed one per line with glob segments dropped, because this
/// refusal is read by an owner who then writes a ruling. Glob segments are
/// dropped so the owner cannot mistake them for concrete paths to paste into
/// that ruling; the citation extractor would otherwise read a glob as a bare
/// directory and make the next mint refuse on pipeline-generated text. The
/// closing line says the list is a description so the loop cannot start again.
pub fn shared_serialized_paths_refusal_detail(paths: &[String]) -> String {
    let lines = paths
        .iter()
        .map(|path| match wildcard_free_path_prefix(path) {
            Some(concrete) => format!("  - {concrete}"),
            None => "  - (a declared glob with no concrete leading path)".to_string(),
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "shared_serialized_paths and dependency-ordered shared fences require serialized campaign integration_ref execution, and this campaign carries no integration_ref. Shared paths, one per line with glob segments dropped:\n{lines}\nThat list describes the plan's shared fences; it is not text to paste into a ruling."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ruling_dispositions_are_required_only_for_current_guidance() {
        let mut reply: SpecAggregatorReply = serde_json::from_value(serde_json::json!({})).unwrap();
        assert!(reply.validate_ruling_dispositions(&[]).is_ok());
        assert!(reply
            .validate_ruling_dispositions(&["R27".into()])
            .unwrap_err()
            .contains("missing required ruling `R27`"));
        reply
            .ruling_dispositions
            .insert("R27".into(), "applied:".into());
        assert!(reply.validate_ruling_dispositions(&["R27".into()]).is_err());
        reply
            .ruling_dispositions
            .insert("R27".into(), "not applied: cannot reconcile.".into());
        assert!(reply.validate_ruling_dispositions(&["R27".into()]).is_ok());
    }

    #[test]
    fn ruling_supersession_requires_a_direct_current_applied_superseder() {
        let current = vec!["R4".into(), "R5".into()];
        let reply: SpecAggregatorReply = serde_json::from_value(serde_json::json!({
            "ruling_dispositions": {"R4": {"status": "superseded", "by": "R5"}, "R5": "applied: golden anchors."}
        })).unwrap();
        assert!(reply.validate_ruling_dispositions(&current).is_ok());
        assert!(reply.ruling_supersession_refusals(&current).is_empty());
        assert_eq!(
            serde_json::to_value(&reply).unwrap()["ruling_dispositions"]["R4"],
            serde_json::json!({"status": "superseded", "by": "R5"})
        );
        for (by, superseder) in [
            ("R4", serde_json::json!("applied: unused.")),
            (
                "R99",
                serde_json::json!("applied: unrelated extra key is not current guidance."),
            ),
            (
                "R5",
                serde_json::json!("not applied: cannot establish the anchors."),
            ),
            (
                "R5",
                serde_json::json!({"status": "superseded", "by": "R4"}),
            ),
        ] {
            let mut invalid = reply.clone();
            invalid.ruling_dispositions.insert(
                "R4".into(),
                serde_json::from_value(serde_json::json!({"status": "superseded", "by": by}))
                    .unwrap(),
            );
            if by != "R4" {
                invalid
                    .ruling_dispositions
                    .insert(by.into(), serde_json::from_value(superseder).unwrap());
            }
            let refusal = invalid.ruling_supersession_refusals(&current).join("; ");
            assert!(refusal.contains("R4") && refusal.contains(by), "{refusal}");
        }
    }

    #[test]
    fn ruling_supersession_rejects_malformed_structured_outcomes() {
        for outcome in [
            serde_json::json!({"status": "superseded"}),
            serde_json::json!({"status": "superseded", "by": 5}),
            serde_json::json!({"status": "withdrawn", "by": "R5"}),
            serde_json::json!({"status": "superseded", "by": "R5", "extra": true}),
        ] {
            assert!(serde_json::from_value::<SpecRulingDisposition>(outcome).is_err());
        }
        let empty: SpecAggregatorReply = serde_json::from_value(serde_json::json!({
            "ruling_dispositions": {"R4": {"status": "superseded", "by": " "}}
        }))
        .unwrap();
        assert!(empty.validate_ruling_dispositions(&["R4".into()]).is_err());
    }

    fn slice(id: &str, files: &[&str], dependencies: &[&str]) -> SpecSlice {
        SpecSlice {
            id: id.to_string(),
            acceptance_criteria: vec![format!("{id} is testable")],
            dependencies: dependencies
                .iter()
                .map(|value| (*value).to_string())
                .collect(),
            file_fence: files.iter().map(|value| (*value).to_string()).collect(),
        }
    }

    #[test]
    fn gemini_member_reply_without_schema_decodes_and_validates() {
        // A reply can omit its schema and still be a valid v1 review.
        let raw = include_str!("../../tests/fixtures/spec/gemini-fanout-without-schema.json");
        let reply: SpecMemberReply = serde_json::from_str(raw).expect("Gemini reply must decode");

        assert_eq!(reply.schema, SPEC_MEMBER_REPLY_SCHEMA_V1);
        assert_eq!(reply.findings.len(), 4);
        reply.validate().expect("Gemini reply must validate");
    }

    #[test]
    fn member_reply_retains_unknown_fields_as_evidence() {
        let reply: SpecMemberReply = serde_json::from_value(serde_json::json!({
            "findings": [],
            "proposed_sections": {},
            "summary": "The review completed.",
            "producer_note": {"source": "model"}
        }))
        .expect("an extra model-authored field must not reject the reply");

        assert_eq!(reply.unknown_field_names(), vec!["producer_note"]);
        assert_eq!(reply.unknown_fields["producer_note"]["source"], "model");
    }

    #[test]
    fn aggregator_reply_absent_finding_detail_uses_explicit_marker() {
        let reply: SpecAggregatorReply = serde_json::from_value(serde_json::json!({
            "schema": SPEC_AGGREGATOR_REPLY_SCHEMA_V1,
            "findings": [{
                "category": "coherence",
                "blocking": true,
                "section": "design"
            }],
            "summary": "The categorized finding remains actionable without producer prose."
        }))
        .expect("an absent semantically-optional detail must decode");

        assert_eq!(reply.findings[0].detail, SPEC_FINDING_DETAIL_ABSENT_MARKER);
        reply
            .validate()
            .expect("the explicit absence marker must remain a valid finding detail");
    }

    #[test]
    fn member_reply_without_summary_keeps_its_findings_with_a_greppable_marker() {
        // A member reply with valid findings and no summary is accepted: the
        // summary becomes the omission marker and the findings are kept.
        let reply: SpecMemberReply = serde_json::from_value(serde_json::json!({
            "schema": SPEC_MEMBER_REPLY_SCHEMA_V1,
            "findings": [{
                "category": "coherence",
                "blocking": true,
                "section": "constraints",
                "detail": "The ordering rule contradicts the acceptance sketch."
            }]
        }))
        .expect("a member reply without summary must decode");
        assert_eq!(reply.summary, SPEC_MEMBER_SUMMARY_ABSENT_MARKER);
        assert_eq!(reply.findings.len(), 1);
        reply
            .validate()
            .expect("the omission marker must survive semantic validation");
    }

    #[test]
    fn aggregator_reply_without_schema_decodes_with_greppable_omitted_markers() {
        // A compatibility reply may omit optional metadata and receives explicit
        // omission markers for the attempt record.
        let reply: SpecAggregatorReply = serde_json::from_str(
            r#"{
                "findings": []
            }"#,
        )
        .expect("a reply lacking schema and summary must decode");

        assert_eq!(reply.schema, SPEC_AGGREGATOR_SCHEMA_ABSENT_MARKER);
        assert_eq!(reply.summary, SPEC_AGGREGATOR_SUMMARY_ABSENT_MARKER);
        reply
            .validate()
            .expect("explicit omission markers must survive semantic validation");

        let rendered = serde_json::to_string(&reply).expect("reply should serialize");
        assert!(rendered.contains(SPEC_AGGREGATOR_SCHEMA_ABSENT_MARKER));
        assert!(rendered.contains(SPEC_AGGREGATOR_SUMMARY_ABSENT_MARKER));
    }

    #[test]
    fn aggregator_reply_coerces_prose_acceptance_criteria_and_dependencies() {
        // The model may narrate acceptance_criteria as one prose sentence where the contract
        // says sequence; a serde rejection there would wedge the merge round.
        let reply: SpecAggregatorReply = serde_json::from_str(
            r#"{
                "schema": "spec-aggregator-reply-v1",
                "findings": [],
                    "slice_plan": {
                    "schema": 1,
                    "slices": [{
                        "id": "s1-type-revalidation",
                        "acceptance_criteria": "Validate seed labels, watering-record, bed-map allowlist entries; enforce exact name matching at startup.",
                        "dependencies": "s0-baseline",
                        "file_fence": ["src/types.ts"]
                    }]
                },
                "summary": "Slice plan returned."
            }"#,
        )
        .expect("prose acceptance_criteria and dependencies should coerce to one-element lists");

        let slices = reply.slice_plan.unwrap().slices;
        assert_eq!(slices[0].acceptance_criteria.len(), 1);
        assert!(slices[0].acceptance_criteria[0].starts_with("Validate seed labels"));
        assert_eq!(slices[0].dependencies, vec!["s0-baseline"]);
    }

    #[test]
    fn aggregator_reply_coerces_prose_file_fence_to_single_entry() {
        let reply: SpecAggregatorReply = serde_json::from_str(
            r#"{
                "schema": "spec-aggregator-reply-v1",
                "findings": [],
                    "slice_plan": {
                    "schema": 1,
                    "slices": [{
                        "id": "garden-client",
                        "acceptance_criteria": ["Garden package builds and tests pass"],
                        "dependencies": [],
                        "file_fence": "Package declarations, the new `SeedList` target, ... tests under `clients/garden-planner`; no Rust, watering-worker..."
                    }]
                },
                "summary": "Slice plan returned."
            }"#,
        )
        .expect("prose file fence should parse for mechanical validation");

        assert_eq!(
            reply.slice_plan.unwrap().slices[0].file_fence,
            vec!["Package declarations, the new `SeedList` target, ... tests under `clients/garden-planner`; no Rust, watering-worker..."],
        );
    }

    #[test]
    fn aggregator_reply_preserves_array_file_fence() {
        let reply: SpecAggregatorReply = serde_json::from_str(
            r#"{
                "schema": "spec-aggregator-reply-v1",
                "slice_plan": {
                    "schema": 1,
                    "slices": [{
                        "id": "garden-client",
                        "acceptance_criteria": ["Garden package builds and tests pass"],
                        "file_fence": ["clients/garden-planner/**"]
                    }]
                },
                "summary": "Slice plan returned."
            }"#,
        )
        .expect("array file fence should parse");

        assert_eq!(
            reply.slice_plan.unwrap().slices[0].file_fence,
            vec!["clients/garden-planner/**"],
        );
    }

    #[test]
    fn aggregator_reply_closed_correction_defaults_null_metadata() {
        let reply: SpecAggregatorReply = serde_json::from_value(serde_json::json!({
            "schema": null, "findings": null, "revised_sections": null,
            "slice_plan": null, "unrevised_sections": null, "ruling_dispositions": null,
            "convergence_assessment": null, "summary": null, "chair_supply": ["slot0#1"]
        }))
        .unwrap();
        let legacy: SpecAggregatorReply =
            serde_json::from_str(r#"{"chair_supply":["slot0#1"]}"#).unwrap();
        assert_eq!(reply, legacy);
        assert_eq!(reply.schema, default_spec_aggregator_schema());
        assert_eq!(reply.summary, default_spec_aggregator_summary());
        assert_eq!(reply.chair_supply, ["slot0#1"]);
        assert!(reply.unknown_fields.is_empty());
        reply.validate().unwrap();
    }

    #[test]
    fn aggregator_reply_section_and_ruling_entries_match_legacy_maps() {
        let entries: SpecAggregatorReply = serde_json::from_value(serde_json::json!({
            "unrevised_sections": [{"section": "intent", "reason": " Keep exactly.\n"}],
            "ruling_dispositions": [
                {"ruling": "R1", "disposition": {"status": "superseded", "by": "R2"}},
                {"ruling": "R2", "disposition": "applied: intent"}
            ],
            "chair_supply": null
        }))
        .unwrap();
        let map: SpecAggregatorReply = serde_json::from_value(serde_json::json!({
            "unrevised_sections": {"intent": " Keep exactly.\n"},
            "ruling_dispositions": {
                "R1": {"status": "superseded", "by": "R2"}, "R2": "applied: intent"
            }
        }))
        .unwrap();
        assert_eq!(entries, map);
        assert_eq!(entries.unrevised_sections["intent"], " Keep exactly.\n");
        assert_eq!(
            entries.ruling_dispositions["R1"].superseded_by(),
            Some("R2")
        );
        entries
            .validate_ruling_dispositions(&["R1".into(), "R2".into()])
            .unwrap();
        assert!(entries
            .ruling_supersession_refusals(&["R1".into(), "R2".into()])
            .is_empty());
    }

    #[test]
    fn aggregator_reply_entry_lists_refuse_duplicate_names() {
        for value in [
            serde_json::json!({"unrevised_sections": [
                {"section": "intent", "reason": "first"},
                {"section": "intent", "reason": "second"}
            ]}),
            serde_json::json!({"ruling_dispositions": [
                {"ruling": "R1", "disposition": "applied: intent"},
                {"ruling": "R1", "disposition": "not applied: superseded"}
            ]}),
        ] {
            let error = serde_json::from_value::<SpecAggregatorReply>(value).unwrap_err();
            assert!(error.to_string().contains("twice"), "{error}");
        }
    }

    #[test]
    fn aggregator_reply_preserves_map_shaped_unrevised_section_reasons_byte_exactly() {
        let reason = "The frozen contract remains authoritative.\nDo not replace these bytes.";
        let reply: SpecAggregatorReply = serde_json::from_str(&format!(
            r#"{{
                "schema":"spec-aggregator-reply-v1",
                "unrevised_sections":{{"interfaces":{}}},
                "summary":"Round-zero map shape."
            }}"#,
            serde_json::to_string(reason).unwrap()
        ))
        .expect("map-shaped unrevised_sections should remain accepted");

        assert_eq!(
            reply.unrevised_sections["interfaces"].as_bytes(),
            reason.as_bytes(),
            "map-shaped reasons must not be replaced by the name-only telemetry reason"
        );
    }

    #[test]
    fn aggregator_reply_body_text_is_rejected_from_the_metadata_reply() {
        let reply: SpecAggregatorReply = serde_json::from_value(serde_json::json!({
            "schema": SPEC_AGGREGATOR_REPLY_SCHEMA_V1,
            "accepted_sections": {"design": "body must use the tool"},
            "summary": "Metadata only.",
        }))
        .expect("body-shaped fields remain observable as unknown input");
        let error = reply
            .validate()
            .expect_err("reply bodies must not bypass tool accounting");
        assert!(error.contains("emit_section"));
    }

    #[test]
    fn aggregator_reply_decodes_skeleton_revised_section_names() {
        let reply: SpecAggregatorReply = serde_json::from_str(
            r#"{
                "schema": "spec-aggregator-reply-v1",
                "revised_sections": ["design", "interfaces"],
                "summary": "Body names selected."
            }"#,
        )
        .expect("skeleton section names should decode");

        assert_eq!(reply.revised_sections, vec!["design", "interfaces"]);
        assert!(reply.validate().is_ok());

        let mut invalid = reply;
        invalid.revised_sections.push("  ".to_string());
        assert_eq!(
            invalid.validate().unwrap_err(),
            "spec aggregator revised section names must not be empty"
        );
    }

    #[test]
    fn aggregator_reply_retains_malformed_assessment_for_the_runtime_reask_ladder() {
        let reply: SpecAggregatorReply = serde_json::from_str(
            r#"{
                "schema": "spec-aggregator-reply-v1",
                "convergence_assessment": {"trajectory": "not-a-count"},
                "summary": "Fold remains parseable."
            }"#,
        )
        .unwrap();

        assert_eq!(
            reply.convergence_assessment,
            Some(serde_json::json!({"trajectory": "not-a-count"}))
        );
    }

    #[test]
    fn aggregator_reply_rejects_non_slice_plan_value() {
        let error = serde_json::from_str::<SpecAggregatorReply>(
            r#"{
                "schema": "spec-aggregator-reply-v1",
                "slice_plan": 1,
                "summary": "Slice plan returned."
            }"#,
        )
        .expect_err("a number is not a slice plan object");

        let detail = error.to_string();
        assert!(detail.contains("invalid type: integer `1`"));
        assert!(detail.contains("expected struct SpecSlicePlan"));
    }

    #[test]
    fn null_slice_plan_is_a_named_phase_failure_not_a_serde_terminal() {
        let fold = serde_json::json!({
            "schema": "spec-aggregator-reply-v1",
            "slice_plan": null,
            "summary": "Folded without a machine plan."
        });
        let outcome = mint_slice_plan_from_fold_output(&fold, "agg-reply-7", 0);
        match &outcome {
            MintSlicePlanOutcome::Reask(absent) => {
                assert_eq!(absent.code, SLICE_PLAN_ABSENT);
                assert_eq!(absent.reply_id, "agg-reply-7");
                assert!(
                    absent.detail.contains("agg-reply-7"),
                    "the named failure must say which reply produced the null: {}",
                    absent.detail
                );
                assert!(
                    !absent
                        .detail
                        .contains("invalid type: null, expected struct SpecSlicePlan"),
                    "null must be classified before serde hits SpecSlicePlan; got {}",
                    absent.detail
                );
            }
            other => panic!("null slice_plan must take the re-ask arm, got {other:?}"),
        }

        let omitted = mint_slice_plan_from_fold_output(
            &serde_json::json!({"summary": "no slice_plan field"}),
            "agg-reply-omitted",
            0,
        );
        assert!(
            matches!(omitted, MintSlicePlanOutcome::Reask(_)),
            "an omitted slice_plan must also re-ask, got {omitted:?}"
        );
    }

    #[test]
    fn invalid_mint_plan_is_classified_before_it_can_reach_the_present_arm() {
        let fold = serde_json::json!({
            "slice_plan": {
                "schema": 1,
                "declared_slice_count": 2,
                "slices": [{
                    "id": "only-slice",
                    "acceptance_criteria": ["One slice is present."],
                    "dependencies": [],
                    "file_fence": ["src/**"]
                }]
            }
        });

        match mint_slice_plan_from_fold_output(&fold, "aggregate", 0) {
            MintSlicePlanOutcome::Rejected { plan, rejection } => {
                assert_eq!(plan.slices.len(), 1);
                assert_eq!(
                    rejection.classes,
                    vec![SlicePlanRejectionClass::ArityMismatch]
                );
                assert!(rejection.detail.contains("declares 2 slices"));
                assert_ne!(rejection.class_tokens(), SLICE_PLAN_ABSENT);
            }
            other => panic!("an invalid plan must not reach the mint-present arm: {other:?}"),
        }
    }

    #[test]
    fn overlapping_generated_fences_keep_the_classifier_class_and_paths() {
        let fold = serde_json::json!({
            "slice_plan": {
                "schema": 1,
                "declared_slice_count": 2,
                "slices": [
                    {
                        "id": "left",
                        "acceptance_criteria": ["Left passes."],
                        "dependencies": [],
                        "file_fence": ["crates/prefrontal-core/src/campaign/spec.rs"]
                    },
                    {
                        "id": "right",
                        "acceptance_criteria": ["Right passes."],
                        "dependencies": [],
                        "file_fence": ["crates/prefrontal-core/src/campaign/spec.rs"]
                    }
                ]
            }
        });

        let MintSlicePlanOutcome::Rejected { rejection, .. } =
            mint_slice_plan_from_fold_output(&fold, "aggregate-overlap", 0)
        else {
            panic!("an overlapping generated plan must be rejected");
        };
        assert_eq!(
            rejection.classes,
            vec![
                SlicePlanRejectionClass::FenceOverlapRejected,
                SlicePlanRejectionClass::FileChurnRejected,
            ],
            "collapsing a generated-plan rejection back to slice_plan_absent loses the remedy class"
        );
        assert!(rejection
            .detail
            .contains("crates/prefrontal-core/src/campaign/spec.rs"));
        assert!(rejection.detail.contains("file churn across 1 path(s)"));
    }

    /// A needs_evidence finding decodes as a question with where to look, is never
    /// blocking even when the model marks it so, counts under its own counter, and
    /// round-trips through the stored ledger shape.
    #[test]
    fn needs_evidence_finding_decodes_as_a_non_blocking_question() {
        let reply: SpecMemberReply = serde_json::from_value(serde_json::json!({
            "schema": SPEC_MEMBER_REPLY_SCHEMA_V1,
            "findings": [
                {
                    "category": "needs_evidence",
                    "section": "design",
                    "blocking": true,
                    "detail": "Cannot judge the retry ceiling.",
                    "question": "What does RETRIES equal in src/fact.rs?",
                    "where": "src/fact.rs"
                },
                {"category": "needs_evidence", "detail": "Is the loader async?"},
                {"category": "coherence", "detail": "Design contradicts intent.", "question": "ignored"}
            ],
            "summary": "s"
        }))
        .unwrap();
        let asked = &reply.findings[0];
        assert!(!asked.blocking, "needs_evidence must never be blocking");
        assert_eq!(
            asked.evidence_question(),
            Some(("What does RETRIES equal in src/fact.rs?", "src/fact.rs"))
        );
        assert_eq!(
            reply.findings[1].evidence_question(),
            Some(("Is the loader async?", "")),
            "a missing question falls back to the detail"
        );
        assert!(reply.findings[2].blocking);
        assert_eq!(reply.findings[2].evidence_need, None);
        assert_eq!(reply.findings[2].evidence_question(), None);
        let counts = reply.counts();
        assert_eq!(counts.needs_evidence, 2);
        assert_eq!(counts.blocking, 1);
        assert_eq!(counts.total, 3);

        let stored = serde_json::to_value(&reply.findings).unwrap();
        assert_eq!(
            stored[0]["question"],
            "What does RETRIES equal in src/fact.rs?"
        );
        assert_eq!(stored[0]["where"], "src/fact.rs");
        assert!(stored[2].get("question").is_none());
        let reread: Vec<SpecFinding> = serde_json::from_value(stored).unwrap();
        assert_eq!(reread, reply.findings);
        // Counter records without the class keep their bytes.
        let plain = serde_json::to_string(&SpecFindingCounts::default()).unwrap();
        assert!(!plain.contains("needs_evidence"), "{plain}");
    }

    /// Decode multiple evidence locations instead of discarding the reply.
    #[test]
    fn needs_evidence_where_accepts_a_list_of_places() {
        let reply: SpecMemberReply = serde_json::from_value(serde_json::json!({
            "schema": SPEC_MEMBER_REPLY_SCHEMA_V1,
            "findings": [{
                "category": "needs_evidence",
                "detail": "Cannot judge ordering.",
                "question": "How are messages ordered?",
                "where": ["docs/specs/example-queue.md, Ordering", " crates/prefrontal-core/src/manager/canonical.rs ", ""]
            }],
            "summary": "s"
        }))
        .unwrap();
        assert_eq!(
            reply.findings[0].evidence_question(),
            Some((
                "How are messages ordered?",
                "docs/specs/example-queue.md, Ordering; crates/prefrontal-core/src/manager/canonical.rs"
            ))
        );
    }
    #[test]
    fn finding_counts_are_named_and_convergence_uses_blocking_findings() {
        let reply = SpecMemberReply {
            unknown_fields: BTreeMap::new(),
            schema: SPEC_MEMBER_REPLY_SCHEMA_V1.to_string(),
            findings: vec![SpecFinding {
                id: None,
                category: SpecFindingCategory::Doneness,
                detail: "replace adjective with observable consequence".to_string(),
                blocking: true,
                section: Some("acceptance_criteria".to_string()),
                evidence_need: None,
            }],
            proposed_sections: BTreeMap::new(),
            summary: "one issue remains".to_string(),
        };
        let counts = reply.counts();
        assert_eq!(counts.doneness, 1);
        assert_eq!(counts.blocking, 1);
        assert!(!counts.is_converged());
    }

    #[test]
    fn accretion_supersedes_one_section_without_rewriting_the_document() {
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("intent".to_string(), "unchanged".to_string());
        document
            .sections
            .insert("design".to_string(), "old".to_string());
        let mut update = BTreeMap::new();
        update.insert("design".to_string(), "new".to_string());
        let next = document.accrete(&update);
        assert_eq!(next.sections["intent"], "unchanged");
        assert_eq!(next.sections["design"], "new");
    }

    #[test]
    fn delta_fold_carries_forward_only_named_sections_byte_identically() {
        let previous = BTreeMap::from([
            ("a".to_string(), "prior a".to_string()),
            ("b".to_string(), "prior b".to_string()),
            ("c".to_string(), "prior c".to_string()),
        ]);
        let mut document = SpecDocument::new();
        document.sections = previous.clone();
        let revised = BTreeMap::from([("b".to_string(), "revised b".to_string())]);
        let unrevised = BTreeMap::from([
            ("a".to_string(), "unchanged by design".to_string()),
            ("c".to_string(), "unchanged by design".to_string()),
        ]);
        let current = vec![finding(Some("b"), true)];
        let fold = document.accrete_guarded_delta(
            &revised,
            &unrevised,
            &previous,
            &current,
            Some(NO_FINDINGS),
        );

        assert_eq!(fold.document.sections["a"], "prior a");
        assert_eq!(fold.document.sections["b"], "revised b");
        assert_eq!(fold.document.sections["c"], "prior c");
        assert!(fold.suppressed.is_empty());
        assert!(fold.shrink_suppressed.is_empty());
    }

    #[test]
    fn delta_fold_names_unrevised_carry_without_prior_body() {
        let document = SpecDocument::new();
        let reason = "the body model declined the skeleton-selected section";
        let fold = document.accrete_guarded_delta(
            &BTreeMap::new(),
            &BTreeMap::from([("constraints".to_string(), reason.to_string())]),
            &BTreeMap::new(),
            &[finding(Some("constraints"), true)],
            None,
        );

        assert_eq!(
            fold.unrevised_without_prior_body,
            vec![SpecUnrevisedCarrySuppression {
                section: "constraints".to_string(),
                reason: reason.to_string(),
            }],
            "an impossible carry must be a named suppression, never silent zero-byte output"
        );
        assert!(!fold.document.sections.contains_key("constraints"));
    }

    #[test]
    fn delta_fold_does_not_carry_a_section_absent_from_both_maps() {
        let previous = BTreeMap::from([("a".to_string(), "prior a".to_string())]);
        let mut document = SpecDocument::new();
        document.sections = previous.clone();
        let revised = BTreeMap::new();
        let unrevised = BTreeMap::new();
        let fold = document.accrete_guarded_delta(
            &revised,
            &unrevised,
            &previous,
            &[finding(Some("a"), true)],
            Some(NO_FINDINGS),
        );

        assert_eq!(fold.document.sections["a"], "prior a");
        assert!(fold.suppressed.is_empty());
        assert!(fold.shrink_suppressed.is_empty());
    }

    const NO_FINDINGS: &[SpecFinding] = &[];

    fn finding(section: Option<&str>, blocking: bool) -> SpecFinding {
        SpecFinding {
            id: None,
            category: SpecFindingCategory::Coherence,
            detail: "test finding".to_string(),
            blocking,
            section: section.map(str::to_string),
            evidence_need: None,
        }
    }

    fn finding_with_detail(section: &str, detail: &str) -> SpecFinding {
        SpecFinding {
            id: None,
            category: SpecFindingCategory::Coherence,
            detail: detail.to_string(),
            blocking: true,
            section: Some(section.to_string()),
            evidence_need: None,
        }
    }

    #[test]
    fn convergent_retry_state_pair_clusters_on_a_normalized_section_citation() {
        let findings = vec![
        finding_with_detail(
            "design / d-07",
            "A failed dispatch has no explicit retry state transition, so recovery cannot distinguish retry from completion.",
        ),
        finding_with_detail(
            "DESIGN; failure handling",
            "Recovery cannot distinguish retry from completion because a failed dispatch lacks an explicit retry state transition.",
        ),
    ];

        let clusters = cluster_blocking_findings(&findings, ["design"]);

        assert_eq!(
            clusters.len(),
            1,
            "the convergent retry-state pair must cluster"
        );
        assert_eq!(clusters[0].member_indexes, vec![0, 1]);
        assert_eq!(clusters[0].sections, BTreeSet::from(["design".to_string()]));
    }

    #[test]
    fn convergent_observable_bound_pair_clusters_on_a_normalized_section_citation() {
        let findings = vec![
        finding_with_detail(
            "acceptance_criteria / ac-11",
            "The retry queue has no observable saturation bound, so its reliability claim cannot be tested.",
        ),
        finding_with_detail(
            "ACCEPTANCE_CRITERIA",
            "The reliability claim cannot be tested because the retry queue has no observable saturation bound.",
        ),
    ];

        let clusters = cluster_blocking_findings(&findings, ["acceptance_criteria"]);

        assert_eq!(
            clusters.len(),
            1,
            "the convergent observable-bound pair must cluster"
        );
        assert_eq!(clusters[0].member_indexes, vec![0, 1]);
    }

    #[test]
    fn distinct_same_section_rollback_and_artifact_pairs_do_not_cluster() {
        let findings = vec![
            finding_with_detail(
                "design / d-02",
                "The design section lacks a rollback policy for exhausted worker slots.",
            ),
            finding_with_detail(
                "design / d-09",
                "The design section omits the owner for persisted review artifacts.",
            ),
        ];

        let clusters = cluster_blocking_findings(&findings, ["design"]);

        assert_eq!(
            clusters.len(),
            2,
            "the distinct rollback and artifact pair must not cluster"
        );
        assert_eq!(clusters[0].member_indexes, vec![0]);
        assert_eq!(clusters[1].member_indexes, vec![1]);
    }

    #[test]
    fn distinct_same_section_retry_limit_and_compatibility_pairs_do_not_cluster() {
        let findings = vec![
            finding_with_detail(
                "acceptance_criteria / ac-05",
                "Acceptance criteria does not define the observable retry limit.",
            ),
            finding_with_detail(
                "acceptance_criteria / ac-14",
                "Acceptance criteria leaves import compatibility unspecified.",
            ),
        ];

        let clusters = cluster_blocking_findings(&findings, ["acceptance_criteria"]);

        assert_eq!(
            clusters.len(),
            2,
            "the distinct retry-limit and compatibility pair must not cluster"
        );
        assert_eq!(clusters[0].member_indexes, vec![0]);
        assert_eq!(clusters[1].member_indexes, vec![1]);
    }

    #[test]
    fn clustered_display_members_must_not_replace_raw_findings_for_the_fold() {
        let raw_findings = vec![
        finding_with_detail(
            "design",
            "The design omits an explicit retry state transition, so recovery cannot distinguish retry from completion in the worker protocol.",
        ),
        finding_with_detail(
            "design; interfaces",
            "The design and interfaces omit the retry state transition, so recovery cannot distinguish retry from completion.",
        ),
    ];
        let clusters = cluster_blocking_findings(&raw_findings, ["design", "interfaces"]);
        assert_eq!(
            clusters.len(),
            1,
            "the rendered display has one convergent cluster"
        );

        let mut document = SpecDocument::new();
        document
            .sections
            .insert("design".to_string(), "old design".to_string());
        document
            .sections
            .insert("interfaces".to_string(), "old interfaces".to_string());
        let updates = BTreeMap::from([
            ("design".to_string(), "new design".to_string()),
            ("interfaces".to_string(), "new interfaces".to_string()),
        ]);

        let raw_fold = document.accrete_guarded(&updates, &raw_findings, Some(NO_FINDINGS));
        assert_eq!(raw_fold.document.sections["interfaces"], "new interfaces");

        let longest_member = clusters[0]
            .member_indexes
            .iter()
            .copied()
            .max_by_key(|index| raw_findings[*index].detail.len())
            .expect("a cluster has a display member");
        let display_only = vec![raw_findings[longest_member].clone()];
        let display_fold = document.accrete_guarded(&updates, &display_only, Some(NO_FINDINGS));
        assert_eq!(
            display_fold.document.sections["interfaces"],
            "old interfaces"
        );
        assert_eq!(display_fold.suppressed, vec!["interfaces".to_string()]);
    }

    #[test]
    fn a_plan_carrying_fewer_slices_than_it_declares_is_rejected() {
        // The failure this closes was silent and expensive: an aggregator narrated
        // six slices and emitted one, minting faithfully produced one, and five
        // slices of real work never existed. A one-slice plan is valid on its own
        // terms, so only the author's own count can expose the shortfall.
        let slice = |id: &str| SpecSlice {
            id: id.to_string(),
            acceptance_criteria: vec!["observable".to_string()],
            dependencies: Vec::new(),
            file_fence: vec![format!("crates/{id}/**")],
        };

        let under_covering = SpecSlicePlan {
            schema: 1,
            declared_slice_count: Some(6),
            shared_serialized_paths: Vec::new(),
            slices: vec![slice("s1")],
        };
        let validation = validate_slice_plan(&under_covering, SpecPlanCaps::default());
        assert!(
            !validation.valid,
            "an under-covering plan must not validate"
        );
        assert!(
            validation
                .rejection_reasons
                .iter()
                .any(|reason| reason.contains("declares 6 slices but carries 1")),
            "the rejection must name both counts: {:?}",
            validation.rejection_reasons
        );

        let matching = SpecSlicePlan {
            schema: 1,
            declared_slice_count: Some(2),
            shared_serialized_paths: Vec::new(),
            slices: vec![slice("s1"), slice("s2")],
        };
        assert!(
            validate_slice_plan(&matching, SpecPlanCaps::default()).valid,
            "a plan whose count matches its array must validate"
        );
        let legacy = SpecSlicePlan {
            schema: 1,
            declared_slice_count: None,
            shared_serialized_paths: Vec::new(),
            slices: vec![slice("s1")],
        };
        assert!(
            validate_slice_plan(&legacy, SpecPlanCaps::default()).valid,
            "an absent count is not an error: older replies do not carry the field"
        );
    }

    #[test]
    fn a_slice_with_no_file_fence_is_rejected_by_name() {
        // An empty fence list minted slices that ran unfenced, and passed the
        // overlap and citation gates trivially because there was nothing to compare.
        let slice = |id: &str, fence: Vec<String>| SpecSlice {
            id: id.to_string(),
            acceptance_criteria: vec!["observable".to_string()],
            dependencies: Vec::new(),
            file_fence: fence,
        };
        let plan = SpecSlicePlan {
            schema: 1,
            declared_slice_count: Some(2),
            shared_serialized_paths: Vec::new(),
            slices: vec![
                slice("fenced", vec!["crates/a/src/lib.rs".to_string()]),
                slice("unfenced", Vec::new()),
            ],
        };
        let validation = validate_slice_plan(&plan, SpecPlanCaps::default());
        assert!(!validation.valid, "a slice with no fence must not validate");
        assert!(
            validation
                .rejection_reasons
                .iter()
                .any(|reason| reason.starts_with("slice unfenced has no file fence")),
            "the rejection must name the unfenced slice: {:?}",
            validation.rejection_reasons
        );
        assert!(
            !validation
                .rejection_reasons
                .iter()
                .any(|reason| reason.contains("slice fenced ")),
            "the fenced slice must not be named: {:?}",
            validation.rejection_reasons
        );
        let outcome = mint_slice_plan_from_fold_output(
            &serde_json::json!({ "slice_plan": plan }),
            "reply-1",
            0,
        );
        assert!(
            matches!(outcome, MintSlicePlanOutcome::Rejected { .. }),
            "mint must classify an unfenced slice as a rejected plan"
        );
    }

    fn sized_slice(id: &str, fence: &[&str], criteria: usize) -> SpecSlice {
        SpecSlice {
            id: id.to_string(),
            acceptance_criteria: (1..=criteria).map(|n| format!("criterion {n}")).collect(),
            dependencies: Vec::new(),
            file_fence: fence.iter().map(|fence| fence.to_string()).collect(),
        }
    }

    fn one_slice_plan(slice: SpecSlice) -> SpecSlicePlan {
        SpecSlicePlan {
            schema: 1,
            declared_slice_count: Some(1),
            shared_serialized_paths: Vec::new(),
            slices: vec![slice],
        }
    }

    #[test]
    fn a_fence_covering_a_whole_top_level_tree_is_refused() {
        // A fence that covers a whole top-level tree has no independently bounded
        // unit of work and must be refused rather than delegated as one slice.
        for fence in [
            "crates/**",
            "packages/**",
            "tests/**",
            "docs/**",
            "**",
            "tests/**/*.rs",
        ] {
            let validation = validate_slice_plan(
                &one_slice_plan(sized_slice("wide", &[fence], 3)),
                SpecPlanCaps::default(),
            );
            assert!(
                validation
                    .rejection_reasons
                    .iter()
                    .any(|reason| reason.contains("covers a whole top-level tree")),
                "{fence} must be refused: {:?}",
                validation.rejection_reasons
            );
            assert!(!validation.valid);
        }
        // Files, one crate's subtree, and a pattern that names a file anywhere stay.
        for fence in [
            "crates/aft/**",
            "packages/core/src/**",
            "docs/wire-contract-v1.md",
            "src/**",
            "**/model_router.rs",
        ] {
            let validation = validate_slice_plan(
                &one_slice_plan(sized_slice("narrow", &[fence], 3)),
                SpecPlanCaps::default(),
            );
            assert!(
                validation.valid,
                "{fence} must stay admitted: {:?}",
                validation.rejection_reasons
            );
        }
    }

    #[test]
    fn a_slice_spanning_too_many_crates_or_carrying_too_many_criteria_is_refused() {
        let at_span_cap = [
            "crates/a/src/lib.rs",
            "crates/b/src/lib.rs",
            "packages/c/src/index.ts",
            "scripts/gate.sh",
            "Cargo.toml",
        ];
        assert!(
            validate_slice_plan(
                &one_slice_plan(sized_slice(
                    "four",
                    &at_span_cap,
                    MAX_SLICE_ACCEPTANCE_LINES
                )),
                SpecPlanCaps::default()
            )
            .valid,
            "four trees and twelve criteria are within the bounds"
        );
        let mut over_span = at_span_cap.to_vec();
        over_span.push("docs/runbook.md");
        let validation = validate_slice_plan(
            &one_slice_plan(sized_slice("five", &over_span, 3)),
            SpecPlanCaps::default(),
        );
        assert!(
            validation
                .rejection_reasons
                .iter()
                .any(|reason| reason.starts_with("slice five fence spans 5 crates")),
            "{:?}",
            validation.rejection_reasons
        );
        let validation = validate_slice_plan(
            &one_slice_plan(sized_slice(
                "long",
                &["crates/a/src/lib.rs"],
                MAX_SLICE_ACCEPTANCE_LINES + 1,
            )),
            SpecPlanCaps::default(),
        );
        assert!(
            validation
                .rejection_reasons
                .iter()
                .any(|reason| reason.starts_with("slice long has 13 acceptance-criteria lines")),
            "{:?}",
            validation.rejection_reasons
        );
        assert!(
            validation
                .rejection_classes()
                .contains(&SlicePlanRejectionClass::MechanicalValidationRejected),
            "a size refusal is a mechanical rejection, so it takes the one planner re-ask"
        );
    }

    #[test]
    fn guarded_fold_reopens_a_section_cited_as_prose() {
        // The guard's value depends entirely on recognizing a ticket, and panels cite
        // sections as prose ("chair_rulings_v3 / cr-2 and design / d-06"), never as a
        // delimited list. Key-equality matching therefore refused revisions to exactly
        // the sections under the most pressure, and the failure was invisible: it
        // looked like the guard working.
        let mut document = SpecDocument::new();
        for section in ["chair_rulings_v3", "design", "glossary"] {
            document
                .sections
                .insert(section.to_string(), "settled text".to_string());
        }
        let mut update = BTreeMap::new();
        update.insert("chair_rulings_v3".to_string(), "revised".to_string());
        update.insert("design".to_string(), "revised".to_string());
        update.insert("glossary".to_string(), "uncited rewrite".to_string());

        let fold = document.accrete_guarded(
            &update,
            &[finding(
                Some("chair_rulings_v3 / cr-2 and design / d-06"),
                true,
            )],
            Some(&[finding(Some("intent"), true)]),
        );
        assert_eq!(
            fold.document.sections["chair_rulings_v3"], "revised",
            "a prose citation must reopen the section it names"
        );
        assert_eq!(
            fold.document.sections["design"], "revised",
            "a citation naming two sections reopens both"
        );
        assert_eq!(
            fold.suppressed,
            vec!["glossary".to_string()],
            "the guard still refuses a section no finding cites"
        );
    }

    #[test]
    fn guarded_fold_suppresses_settled_section_with_no_finding() {
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("design".to_string(), "settled text".to_string());
        let mut update = BTreeMap::new();
        update.insert("design".to_string(), "contradictory rewrite".to_string());
        // The previous round raised no finding naming design, so design is settled
        // and a rewrite with no current finding against it is refused.
        let fold = document.accrete_guarded(&update, NO_FINDINGS, Some(NO_FINDINGS));
        assert_eq!(fold.document.sections["design"], "settled text");
        assert_eq!(fold.suppressed, vec!["design".to_string()]);
    }

    #[test]
    fn guarded_fold_applies_settled_section_with_blocking_finding() {
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("design".to_string(), "settled text".to_string());
        let mut update = BTreeMap::new();
        update.insert("design".to_string(), "reopen rewrite".to_string());
        // A current blocking finding naming design is the reopen ticket.
        let current = vec![finding(Some("design"), true)];
        let fold = document.accrete_guarded(&update, &current, Some(NO_FINDINGS));
        assert_eq!(fold.document.sections["design"], "reopen rewrite");
        assert!(fold.suppressed.is_empty());
    }

    #[test]
    fn guarded_fold_multi_section_finding_tickets_both_sections() {
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("design".to_string(), "old design".to_string());
        document
            .sections
            .insert("interfaces".to_string(), "old interfaces".to_string());
        let mut update = BTreeMap::new();
        update.insert("design".to_string(), "new design".to_string());
        update.insert("interfaces".to_string(), "new interfaces".to_string());
        // One finding naming both sections reopens both.
        let current = vec![finding(Some("design; interfaces"), true)];
        let fold = document.accrete_guarded(&update, &current, Some(NO_FINDINGS));
        assert_eq!(fold.document.sections["design"], "new design");
        assert_eq!(fold.document.sections["interfaces"], "new interfaces");
        assert!(fold.suppressed.is_empty());
    }

    #[test]
    fn guarded_fold_finding_with_no_section_tickets_nothing() {
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("design".to_string(), "settled text".to_string());
        let mut update = BTreeMap::new();
        update.insert("design".to_string(), "rewrite".to_string());
        // A blocking finding with no section is global and tickets no section, so
        // the settled rewrite alongside it is still suppressed.
        let current = vec![finding(None, true)];
        let fold = document.accrete_guarded(&update, &current, Some(NO_FINDINGS));
        assert_eq!(fold.document.sections["design"], "settled text");
        assert_eq!(fold.suppressed, vec!["design".to_string()]);
    }

    #[test]
    fn guarded_fold_non_blocking_finding_does_not_ticket_reopen() {
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("design".to_string(), "settled text".to_string());
        let mut update = BTreeMap::new();
        update.insert("design".to_string(), "rewrite".to_string());
        // Only blocking findings reopen a settled section.
        let current = vec![finding(Some("design"), false)];
        let fold = document.accrete_guarded(&update, &current, Some(NO_FINDINGS));
        assert_eq!(fold.document.sections["design"], "settled text");
        assert_eq!(fold.suppressed, vec!["design".to_string()]);
    }

    #[test]
    fn guarded_fold_round_zero_applies_every_section() {
        // Round 0 has no previous round, so even sections seeded by the draft are
        // contested and every accepted write applies.
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("intent".to_string(), "draft intent".to_string());
        let mut update = BTreeMap::new();
        update.insert("intent".to_string(), "rewritten intent".to_string());
        update.insert("design".to_string(), "new design".to_string());
        let fold = document.accrete_guarded(&update, NO_FINDINGS, None);
        assert_eq!(fold.document.sections["intent"], "rewritten intent");
        assert_eq!(fold.document.sections["design"], "new design");
        assert!(fold.suppressed.is_empty());
    }

    #[test]
    fn guarded_fold_brand_new_section_always_applies() {
        // A section not yet in the document has no base text to destroy, so even
        // by-reference prose applies without a finding naming it.
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("intent".to_string(), "settled intent".to_string());
        let mut update = BTreeMap::new();
        update.insert(
            "non_goals".to_string(),
            "As Accepted In Round 6".to_string(),
        );
        let fold = document.accrete_guarded(&update, NO_FINDINGS, Some(NO_FINDINGS));
        assert_eq!(
            fold.document.sections["non_goals"],
            "As Accepted In Round 6"
        );
        assert!(fold.suppressed.is_empty());
        assert!(fold.shrink_suppressed.is_empty());
    }

    #[test]
    fn unchanged_commentary_is_not_a_section_body_but_substantive_mentions_are() {
        for body in [
            "The rulings call for no change here. It already states the outcome.",
            "  R17: No change is needed; the current text stays exactly as it is.",
            "This section needs no revision for R15 to R17.",
            "Keep their current text exactly.",
        ] {
            assert!(spec_section_is_unchanged_commentary(body), "{body}");
        }
        for body in [
            "Identity moves to entorhinal. No change is needed to other providers' grants.",
            "A refused mutation writes no row.\nThe current text stays exactly as it was stored.",
            "No open question remains.",
        ] {
            assert!(!spec_section_is_unchanged_commentary(body), "{body}");
        }
    }

    #[test]
    fn guarded_fold_refuses_normative_section_below_half_and_records_shrink() {
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("design".to_string(), "0123456789".to_string());
        let mut update = BTreeMap::new();
        update.insert("design".to_string(), "abc".to_string());

        let fold = document.accrete_guarded(&update, NO_FINDINGS, None);

        assert_eq!(fold.document.sections["design"], "0123456789");
        assert_eq!(
            fold.shrink_suppressed,
            vec![SpecShrinkSuppression {
                section: "design".to_string(),
                old_len: 10,
                new_len: 3,
                reason: "shrink".to_string(),
            }]
        );
    }

    #[test]
    fn guarded_fold_refuses_case_insensitive_reference_marker_at_ninety_percent() {
        let original = "o".repeat(100);
        let marker = "AS ACCEPTED IN ROUND 6";
        let replacement = format!("{marker}{}", "x".repeat(90 - marker.len()));
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("interfaces".to_string(), original.clone());
        let mut update = BTreeMap::new();
        update.insert("interfaces".to_string(), replacement);

        let fold = document.accrete_guarded(&update, NO_FINDINGS, None);

        assert_eq!(fold.document.sections["interfaces"], original);
        assert_eq!(
            fold.shrink_suppressed,
            vec![SpecShrinkSuppression {
                section: "interfaces".to_string(),
                old_len: 100,
                new_len: 90,
                reason: "reference_marker".to_string(),
            }]
        );
    }

    #[test]
    fn guarded_fold_accepts_open_sections_collapse_as_healthy_convergence() {
        let mut document = SpecDocument::new();
        for section in ["open_questions", " Open Questions ", "OPEN ASSUMPTIONS"] {
            document
                .sections
                .insert(section.to_string(), "q".repeat(2_493));
        }
        let mut update = BTreeMap::new();
        for section in ["open_questions", " Open Questions ", "OPEN ASSUMPTIONS"] {
            update.insert(section.to_string(), "clear".to_string());
        }

        let fold = document.accrete_guarded(&update, NO_FINDINGS, None);

        assert_eq!(fold.document.sections["open_questions"], "clear");
        assert_eq!(fold.document.sections[" Open Questions "], "clear");
        assert_eq!(fold.document.sections["OPEN ASSUMPTIONS"], "clear");
        assert!(fold.shrink_suppressed.is_empty());
    }

    #[test]
    fn a_question_of_the_current_round_replaces_the_settled_open_questions() {
        let mut document = SpecDocument::new();
        for section in ["open_questions", "constraints"] {
            document
                .sections
                .insert(section.to_string(), "None.".to_string());
        }
        let update = BTreeMap::from([
            ("open_questions".to_string(), "Option A or B?".to_string()),
            ("constraints".to_string(), "Rewritten.".to_string()),
        ]);
        let fold = document.accrete_guarded(&update, NO_FINDINGS, Some(NO_FINDINGS));
        assert_eq!(fold.document.sections["open_questions"], "Option A or B?");
        assert_eq!(fold.document.sections["constraints"], "None.");
        assert_eq!(fold.suppressed, vec!["constraints".to_string()]);
    }

    #[test]
    fn guarded_fold_recognizes_every_reference_marker_phrasing() {
        let markers = [
            "retained verbatim",
            "retained from round 4",
            "AS ACCEPTED IN ROUND 6",
            "incorporated by reference",
            "unchanged from round 3",
            "per round-2",
        ];
        let mut document = SpecDocument::new();
        let mut update = BTreeMap::new();
        for (index, marker) in markers.iter().enumerate() {
            let section = format!("normative_{index}");
            document.sections.insert(section.clone(), "o".repeat(100));
            update.insert(
                section,
                format!("{marker}{}", "x".repeat(100 - marker.len())),
            );
        }

        let fold = document.accrete_guarded(&update, NO_FINDINGS, None);

        assert_eq!(fold.shrink_suppressed.len(), markers.len());
        assert!(fold
            .shrink_suppressed
            .iter()
            .all(|refusal| refusal.reason == "reference_marker" && refusal.new_len == 100));
    }

    #[test]
    fn guarded_fold_accepts_normative_growth_and_replacements_retaining_at_least_half() {
        let mut document = SpecDocument::new();
        for section in ["growth", "half", "modest"] {
            document
                .sections
                .insert(section.to_string(), "0123456789".to_string());
        }
        let mut update = BTreeMap::new();
        update.insert("growth".to_string(), "01234567890".to_string());
        update.insert("half".to_string(), "01234".to_string());
        update.insert("modest".to_string(), "012345".to_string());

        let fold = document.accrete_guarded(&update, NO_FINDINGS, None);

        assert_eq!(fold.document.sections["growth"], "01234567890");
        assert_eq!(fold.document.sections["half"], "01234");
        assert_eq!(fold.document.sections["modest"], "012345");
        assert!(fold.shrink_suppressed.is_empty());
    }

    #[test]
    fn guarded_fold_retains_astro_acceptance_criteria_fixture() {
        let original = "A".repeat(23_989);
        let replacement = "B".repeat(5_067);
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("acceptance_criteria".to_string(), original.clone());
        let mut update = BTreeMap::new();
        update.insert("acceptance_criteria".to_string(), replacement);

        let fold = document.accrete_guarded(&update, NO_FINDINGS, None);

        assert_eq!(fold.document.sections["acceptance_criteria"], original);
        assert_eq!(fold.shrink_suppressed[0].old_len, 23_989);
        assert_eq!(fold.shrink_suppressed[0].new_len, 5_067);
        assert_eq!(fold.shrink_suppressed[0].reason, "shrink");
    }

    #[test]
    fn guarded_fold_previous_blocking_finding_unsettles_section() {
        // A blocking finding in the previous round means the section is NOT settled
        // going into this round, so a rewrite applies even with no current finding.
        let mut document = SpecDocument::new();
        document
            .sections
            .insert("design".to_string(), "old design".to_string());
        let mut update = BTreeMap::new();
        update.insert("design".to_string(), "reworked design".to_string());
        let previous = vec![finding(Some("design"), true)];
        let fold = document.accrete_guarded(&update, NO_FINDINGS, Some(&previous));
        assert_eq!(fold.document.sections["design"], "reworked design");
        assert!(fold.suppressed.is_empty());
    }

    #[test]
    fn fence_overlap_and_file_churn_are_both_reported() {
        let plan = SpecSlicePlan {
            schema: 1,
            declared_slice_count: None,
            shared_serialized_paths: Vec::new(),
            slices: vec![
                slice("first", &["src/shared.rs"], &[]),
                slice("second", &["src/shared.rs"], &["first"]),
            ],
        };
        let validation = validate_slice_plan(&plan, SpecPlanCaps::default());
        assert!(!validation.valid);
        assert_eq!(validation.fence_overlap_files, vec!["src/shared.rs"]);
        assert_eq!(validation.file_churn_files, vec!["src/shared.rs"]);
        assert_eq!(validation.interactions.len(), 1);
    }

    #[test]
    fn shared_serialized_manager_runtime_split_is_admitted_on_integration_ref() {
        let shared = "crates/prefrontal-core-module/src/manager_runtime.rs";
        let plan = SpecSlicePlan {
            schema: 1,
            declared_slice_count: Some(16),
            shared_serialized_paths: vec![shared.to_string()],
            slices: (1..=16)
                .map(|ordinal| SpecSlice {
                    id: format!("runtime-slice-{ordinal}"),
                    acceptance_criteria: vec![format!("Slice {ordinal} is testable.")],
                    dependencies: Vec::new(),
                    file_fence: vec![
                        shared.to_string(),
                        format!(
                            "crates/prefrontal-core-module/src/manager_runtime/slice_{ordinal}.rs"
                        ),
                    ],
                })
                .collect(),
        };

        let validation = validate_slice_plan_with_execution(
            &plan,
            SpecPlanCaps::default(),
            SpecSlicePlanExecution::SerializedOnIntegrationRef,
        );

        assert!(validation.valid, "{}", validation.rejection_finding());
        assert!(validation.fence_overlap_files.is_empty());
        assert!(validation.file_churn_files.is_empty());
    }

    #[test]
    fn shared_serialized_paths_do_not_exempt_unordered_destination_overlap_or_churn() {
        let shared = "crates/prefrontal-core-module/src/manager_runtime.rs";
        let destination = "crates/prefrontal-core-module/src/manager_runtime/duplicate.rs";
        let plan = SpecSlicePlan {
            schema: 1,
            declared_slice_count: Some(2),
            shared_serialized_paths: vec![shared.to_string()],
            slices: vec![
                slice("first", &[shared, destination], &[]),
                slice("second", &[shared, destination], &[]),
            ],
        };

        let validation = validate_slice_plan_with_execution(
            &plan,
            SpecPlanCaps::default(),
            SpecSlicePlanExecution::SerializedOnIntegrationRef,
        );

        assert!(!validation.valid);
        assert_eq!(validation.fence_overlap_files, vec![destination]);
        assert_eq!(validation.file_churn_files, vec![destination]);
    }

    #[test]
    fn shared_serialized_paths_without_integration_ref_are_typed_refusal() {
        let fold = serde_json::json!({
            "slice_plan": {
                "schema": 1,
                "shared_serialized_paths": ["src/shared.rs"],
                "slices": [
                    {
                        "id": "first",
                        "acceptance_criteria": ["First passes."],
                        "dependencies": [],
                        "file_fence": ["src/shared.rs", "src/first.rs"]
                    },
                    {
                        "id": "second",
                        "acceptance_criteria": ["Second passes."],
                        "dependencies": [],
                        "file_fence": ["src/shared.rs", "src/second.rs"]
                    }
                ]
            }
        });

        let MintSlicePlanOutcome::Rejected { rejection, .. } =
            mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
                &fold,
                "aggregate-without-integration-ref",
                0,
                SpecPlanCaps::default(),
                SpecSlicePlanExecution::Unserialized,
                &[],
            )
        else {
            panic!("shared paths without serialized integration must be refused");
        };

        assert_eq!(
            rejection.classes,
            vec![SlicePlanRejectionClass::SharedSerializedPathsRequireIntegrationRef]
        );
        assert!(rejection
            .detail
            .contains("serialized campaign integration_ref execution"));
    }

    fn serialized_fix_chain(count: usize) -> SpecSlicePlan {
        SpecSlicePlan {
            schema: 1,
            declared_slice_count: Some(count),
            shared_serialized_paths: Vec::new(),
            slices: (1..=count)
                .map(|ordinal| SpecSlice {
                    id: format!("fix-{ordinal}"),
                    acceptance_criteria: vec![format!("Fix {ordinal} passes its regression test.")],
                    dependencies: if ordinal == 1 {
                        Vec::new()
                    } else {
                        vec![format!("fix-{}", ordinal - 1)]
                    },
                    file_fence: vec![
                        "workers/rendezvous/src/account-do.ts".to_string(),
                        "workers/rendezvous/test/**".to_string(),
                    ],
                })
                .collect(),
        }
    }

    #[test]
    fn twenty_step_overlap_chain_is_admitted_on_integration_ref_without_shared_declaration() {
        let plan = serialized_fix_chain(20);
        let fold = serde_json::json!({"slice_plan": plan});
        let outcome = mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
            &fold,
            "serialized-fixes",
            0,
            SpecPlanCaps::default(),
            SpecSlicePlanExecution::SerializedOnIntegrationRef,
            &[],
        );
        assert_eq!(
            outcome,
            MintSlicePlanOutcome::Present(plan),
            "the plan must be admitted unchanged"
        );
    }

    #[test]
    fn dependency_ordered_shared_fences_without_pin_are_rejected_by_name() {
        let fold = serde_json::json!({"slice_plan": serialized_fix_chain(20)});
        let MintSlicePlanOutcome::Rejected { rejection, .. } =
            mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
                &fold,
                "missing-pin",
                0,
                SpecPlanCaps::default(),
                SpecSlicePlanExecution::Unserialized,
                &[],
            )
        else {
            panic!("a dependency chain cannot replace the integration pin")
        };
        assert!(rejection
            .classes
            .contains(&SlicePlanRejectionClass::SharedSerializedPathsRequireIntegrationRef));
        assert!(rejection
            .detail
            .contains("workers/rendezvous/src/account-do.ts"));
    }

    #[test]
    fn unordered_shared_fence_siblings_are_rejected_on_integration_ref() {
        let mut plan = serialized_fix_chain(3);
        // Two siblings both depend on the root, not on one another.
        plan.slices[2].dependencies = vec!["fix-1".to_string()];
        let validation = validate_slice_plan_with_execution(
            &plan,
            SpecPlanCaps::default(),
            SpecSlicePlanExecution::SerializedOnIntegrationRef,
        );
        assert!(
            !validation.valid,
            "an integration pin alone cannot order siblings"
        );
        assert_eq!(
            validation.rejection_classes(),
            vec![
                SlicePlanRejectionClass::FenceOverlapRejected,
                SlicePlanRejectionClass::FileChurnRejected
            ]
        );
    }

    #[test]
    fn shared_fence_owners_are_ordered_through_a_disjoint_intermediate_slice() {
        let mut plan = serialized_fix_chain(3);
        plan.slices[1].file_fence = vec!["scripts/check-remediation.sh".to_string()];
        let validation = validate_slice_plan_with_execution(
            &plan,
            SpecPlanCaps::default(),
            SpecSlicePlanExecution::SerializedOnIntegrationRef,
        );
        assert!(validation.valid, "{}", validation.rejection_finding());
    }

    /// The refusal is read by an owner who then writes a ruling, so it must not
    /// hand back a glob that the citation extractor cannot resolve to a file.
    #[test]
    fn shared_serialized_path_refusal_lists_wildcard_free_paths_one_per_line() {
        let detail = shared_serialized_paths_refusal_detail(&[
            "crates/**".to_string(),
            "crates/prefrontal-core/src/campaign/spec.rs".to_string(),
            "**/generated.rs".to_string(),
        ]);

        assert!(
            !detail.contains('*'),
            "a wildcard echoed here is pasted into the next ruling: {detail}"
        );
        assert!(detail.contains("\n  - crates\n"), "{detail}");
        assert!(
            detail.contains("\n  - crates/prefrontal-core/src/campaign/spec.rs\n"),
            "{detail}"
        );
        assert!(
            detail.contains("  - (a declared glob with no concrete leading path)"),
            "{detail}"
        );
        assert!(
            detail.contains("not text to paste into a ruling"),
            "{detail}"
        );
    }

    #[test]
    fn absent_shared_declaration_preserves_overlap_rejection() {
        let fold = serde_json::json!({
            "slice_plan": {
                "schema": 1,
                "slices": [
                    {
                        "id": "first",
                        "acceptance_criteria": ["First passes."],
                        "dependencies": [],
                        "file_fence": ["src/shared.rs"]
                    },
                    {
                        "id": "second",
                        "acceptance_criteria": ["Second passes."],
                        "dependencies": [],
                        "file_fence": ["src/shared.rs"]
                    }
                ]
            }
        });

        let plan: SpecSlicePlan = serde_json::from_value(fold["slice_plan"].clone()).unwrap();
        assert!(
            serde_json::to_value(&plan)
                .unwrap()
                .get("shared_serialized_paths")
                .is_none(),
            "an absent declaration must preserve the legacy serialized shape"
        );

        let MintSlicePlanOutcome::Rejected { rejection, .. } =
            mint_slice_plan_from_fold_output(&fold, "aggregate-without-declaration", 0)
        else {
            panic!("an undeclared shared path must retain the legacy rejection");
        };

        assert_eq!(
            rejection.classes,
            vec![
                SlicePlanRejectionClass::FenceOverlapRejected,
                SlicePlanRejectionClass::FileChurnRejected,
            ]
        );
    }

    #[test]
    fn incremental_delivery_rejects_a_later_dependency() {
        let plan = SpecSlicePlan {
            schema: 1,
            declared_slice_count: None,
            shared_serialized_paths: Vec::new(),
            slices: vec![
                slice("first", &["a"], &["second"]),
                slice("second", &["b"], &[]),
            ],
        };
        let validation = validate_slice_plan(&plan, SpecPlanCaps::default());
        assert!(!validation.valid);
        assert!(validation
            .rejection_reasons
            .iter()
            .any(|reason| reason.contains("later slice")));
    }

    #[test]
    fn fence_absent_from_spec_is_surfaced_without_rejecting_the_plan() {
        let plan = SpecSlicePlan {
            schema: 1,
            declared_slice_count: None,
            shared_serialized_paths: Vec::new(),
            slices: vec![slice("new-module", &["crates/foo/src/new_module/**"], &[])],
        };

        let validation = validate_slice_plan_against_spec(
            &plan,
            SpecPlanCaps::default(),
            "Add a new module under crates/foo.",
        );

        assert!(validation.valid, "{:?}", validation.rejection_reasons);
        assert_eq!(validation.fence_spec_mismatches.len(), 1);
        assert_eq!(
            validation.fence_spec_mismatches[0].checkable_prefix,
            "crates/foo/src"
        );
        assert_eq!(
            validation.fence_spec_mismatches[0].nearest_spec_paths,
            vec!["crates/foo"]
        );
    }

    #[test]
    fn single_component_fence_prefix_is_exempt_from_spec_matching() {
        let plan = SpecSlicePlan {
            schema: 1,
            declared_slice_count: None,
            shared_serialized_paths: Vec::new(),
            slices: vec![slice("local", &["src/**"], &[])],
        };

        let validation =
            validate_slice_plan_against_spec(&plan, SpecPlanCaps::default(), "No paths needed.");

        assert!(validation.valid, "{:?}", validation.rejection_reasons);
        assert!(validation.fence_spec_mismatches.is_empty());
    }

    #[test]
    fn sibling_crate_substitution_is_rejected_before_minting() {
        let plan = SpecSlicePlan {
            schema: 1,
            declared_slice_count: None,
            shared_serialized_paths: Vec::new(),
            slices: vec![slice(
                "computer",
                &["crates/cerebellum/src/computer/**"],
                &[],
            )],
        };
        let existing_crates = ["cerebellum", "cerebellum-computer"]
            .into_iter()
            .map(str::to_string)
            .collect();

        let validation = validate_slice_plan_against_spec_and_crates(
            &plan,
            SpecPlanCaps::default(),
            "The computer implementation belongs in crates/cerebellum-computer/.",
            &existing_crates,
        );

        assert!(!validation.valid, "{:?}", validation.rejection_reasons);
        assert!(validation.rejection_reasons.iter().any(|reason| {
            reason.contains("crate substitution")
                && reason.contains("crates/cerebellum-computer")
                && reason.contains("crates/cerebellum/src/computer/**")
        }));
    }

    #[test]
    fn same_slice_file_substitution_still_refuses_a_spec_named_crate() {
        let plan = SpecSlicePlan {
            schema: 1,
            declared_slice_count: None,
            shared_serialized_paths: Vec::new(),
            slices: vec![slice("M1", &["crates/b/src/x.rs"], &[])],
        };
        let mut another_owner = plan.clone();
        another_owner
            .slices
            .push(slice("M3", &["crates/a/src/x.rs"], &[]));
        for candidate in [plan, another_owner] {
            let validation = validate_slice_plan_against_spec_and_crates(
                &candidate,
                SpecPlanCaps::default(),
                "M1 changes crates/a/src/x.rs. Read crates/b/src/helper.rs for context.",
                &["a", "b"].into_iter().map(str::to_string).collect(),
            );
            assert!(!validation.valid);
            assert_eq!(validation.rejection_reasons.len(), 1);
            assert!(validation.rejection_reasons[0].contains("crates/a/src/x.rs"));
            assert!(validation.rejection_reasons[0].contains("crates/b/src/x.rs"));
        }
    }

    #[test]
    fn cross_slice_and_read_only_paths_are_warnings_not_substitutions() {
        let plan = SpecSlicePlan {
            schema: 1,
            declared_slice_count: None,
            shared_serialized_paths: Vec::new(),
            slices: vec![
                slice("M1", &["crates/b/src/x.rs"], &[]),
                slice("M3", &["crates/a/src/x.rs"], &[]),
            ],
        };
        let existing = ["a", "b"].into_iter().map(str::to_string).collect();
        for text in [
            "### M1\nModule-side wiring in crates/a/src/x.rs belongs to M3.\n### M3\nM3 changes crates/a/src/x.rs.",
            "### M1\nRead crates/a/src/x.rs for context.",
        ] {
            let validation = validate_slice_plan_against_spec_and_crates(&plan, SpecPlanCaps::default(), text, &existing);
            assert!(validation.valid, "{:?}", validation.rejection_reasons);
            assert!(validation.rejection_reasons.is_empty());
            assert!(validation.spec_path_warnings.iter().any(|warning| warning.slice_id == "M1" && warning.spec_path == "crates/a/src/x.rs"));
        }
        // The absence of a named owner does not promote a read-only mention.
        let validation = validate_slice_plan_against_spec_and_crates(
            &one_slice_plan(slice("M1", &["crates/b/src/x.rs"], &[])),
            SpecPlanCaps::default(),
            "M1 reads crates/a/src/x.rs for context.",
            &existing,
        );
        assert!(validation.valid);
        assert_eq!(validation.spec_path_warnings.len(), 1);
    }

    #[test]
    fn explicitly_named_fence_path_after_three_citations_is_not_a_substitution() {
        let plan = one_slice_plan(slice("M1", &["crates/mc-store/src/lib.rs"], &[]));
        let validation = validate_slice_plan_against_spec_and_crates(
            &plan,
            SpecPlanCaps::default(),
            "Read crates/mc-module/src/lib.rs, crates/mc-module/src/first.rs, and crates/mc-module/src/second.rs.\nM1 changes crates/mc-store/src/lib.rs; module-side wiring in crates/mc-module/src/lib.rs belongs to M3.",
            &["mc-store", "mc-module"].into_iter().map(str::to_string).collect(),
        );
        assert!(validation.valid, "{:?}", validation.rejection_reasons);
        assert_eq!(validation.spec_path_warnings.len(), 3);
    }

    #[test]
    fn fences_on_spec_named_crates_are_not_substitutions() {
        // A multi-crate spec names every crate it touches; each slice's fence on one of
        // those crates must not read as substituting the others, even though all of them
        // share the src/ suffix.
        let plan = SpecSlicePlan {
            schema: 1,
            declared_slice_count: None,
            shared_serialized_paths: Vec::new(),
            slices: vec![slice(
                "census",
                &[
                    "crates/prefrontal-core-module/src/**",
                    "crates/prefrontal-core-store/src/**",
                ],
                &[],
            )],
        };
        let existing_crates = [
            "prefrontal-core",
            "prefrontal-core-module",
            "prefrontal-core-store",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();

        let validation = validate_slice_plan_against_spec_and_crates(
            &plan,
            SpecPlanCaps::default(),
            "Work spans crates/prefrontal-core/src/, crates/prefrontal-core-module/src/, and crates/prefrontal-core-store/src/.",
            &existing_crates,
        );

        assert!(
            validation.valid,
            "fences on crates the spec itself names must mint: {:?}",
            validation.rejection_reasons
        );

        // The relocation shape still rejects: a fence on a crate the spec never
        // mentions, standing in for a spec-named sibling.
        let relocated = SpecSlicePlan {
            schema: 1,
            declared_slice_count: None,
            shared_serialized_paths: Vec::new(),
            slices: vec![slice("census", &["crates/prefrontal-core/src/**"], &[])],
        };
        let narrow_spec = "Work belongs in crates/prefrontal-core-module/src/.";
        let validation = validate_slice_plan_against_spec_and_crates(
            &relocated,
            SpecPlanCaps::default(),
            narrow_spec,
            &["prefrontal-core", "prefrontal-core-module"]
                .into_iter()
                .map(str::to_string)
                .collect(),
        );
        assert!(
            !validation.valid,
            "a fence on a crate the spec never names must still reject"
        );
    }
}

#[cfg(test)]
mod s2_tests;
