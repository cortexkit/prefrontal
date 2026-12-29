use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::evidence::canonical_json_bytes;

const POOR_GRAPH_COVERAGE_BASIS_POINTS: u16 = 5_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PartitionScope {
    GitRange { base_sha: String, head_sha: String },
    FileList { paths: Vec<String> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionFileStatus {
    Added,
    Modified,
    Deleted,
    Renamed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionFileInput {
    pub path: String,
    pub status: PartitionFileStatus,
    pub estimated_input_tokens: u64,
    pub content_identity: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ChangedFileEdge {
    pub left: String,
    pub right: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathFamily {
    pub family: String,
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MustLinkReason {
    ManifestLockfile,
    Explicit,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct MustLink {
    pub left: String,
    pub right: String,
    pub reason: MustLinkReason,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitionTunables {
    pub partition_threshold: f64,
    pub max_partitions: usize,
    pub max_files_per_partition: usize,
    pub max_estimated_input_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SplitterInput {
    pub scope: PartitionScope,
    pub files: Vec<PartitionFileInput>,
    pub changed_file_edges: Vec<ChangedFileEdge>,
    pub path_families: Vec<PathFamily>,
    pub must_links: Vec<MustLink>,
    pub smallest_usable_capacity_tokens: u64,
    pub tunables: PartitionTunables,
}

#[derive(Debug, Default)]
pub struct PartitionBackground {
    pub files: Vec<String>,
    pub estimated_input_tokens: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SplitterBasis {
    ChangedFileGraph,
    PathFamilyFallback,
}

impl SplitterBasis {
    pub fn token(self) -> &'static str {
        match self {
            Self::ChangedFileGraph => "changed_file_graph",
            Self::PathFamilyFallback => "path_family_fallback",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionSentinelV1 {
    PartitionFallbackSplit,
    /// The soft merge left more groups than max_partitions, so a force-merge
    /// collapsed them to the configured cap.
    PartitionCapped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphCoverageV1 {
    pub covered_files: usize,
    pub total_files: usize,
    pub basis_points: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileChangeSummaryV1 {
    pub path: String,
    pub status: PartitionFileStatus,
    pub estimated_input_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionSpecV1 {
    pub partition_id: u32,
    pub generation: u32,
    pub file_fence: Vec<String>,
    pub fence_digest: String,
    pub estimated_input_tokens: u64,
    pub what_changed: Vec<FileChangeSummaryV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionInteractionV1 {
    pub left_partition_id: u32,
    pub right_partition_id: u32,
    pub left_path: String,
    pub right_path: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitionPlanV1 {
    pub schema_version: u16,
    pub scope: PartitionScope,
    pub splitter_basis: SplitterBasis,
    pub graph_coverage: GraphCoverageV1,
    pub sentinels: Vec<PartitionSentinelV1>,
    pub partitions: Vec<PartitionSpecV1>,
    pub interactions: Vec<PartitionInteractionV1>,
    /// Frozen attachments shared by all parts. Absent on plans whose children
    /// inherit the entire manifest, including plans written before this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_files: Option<Vec<String>>,
    pub plan_digest: String,
}

impl PartitionPlanV1 {
    pub fn canonical_digest(&self) -> String {
        #[derive(Serialize)]
        struct DigestView<'a> {
            schema_version: u16,
            scope: &'a PartitionScope,
            splitter_basis: SplitterBasis,
            graph_coverage: &'a GraphCoverageV1,
            sentinels: &'a [PartitionSentinelV1],
            partitions: &'a [PartitionSpecV1],
            interactions: &'a [PartitionInteractionV1],
            #[serde(skip_serializing_if = "Option::is_none")]
            background_files: &'a Option<Vec<String>>,
        }
        let value = serde_json::to_value(DigestView {
            schema_version: self.schema_version,
            scope: &self.scope,
            splitter_basis: self.splitter_basis,
            graph_coverage: &self.graph_coverage,
            sentinels: &self.sentinels,
            partitions: &self.partitions,
            interactions: &self.interactions,
            background_files: &self.background_files,
        })
        .expect("partition plan serialization cannot fail");
        digest_value(&value)
    }

    pub fn has_valid_digest(&self) -> bool {
        self.plan_digest == self.canonical_digest()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MonolithicReasonV1 {
    BelowThreshold,
    EmptyScope,
    MustLinkClosure,
    /// The consult named neither a commit range nor files, so there was nothing
    /// to size: the gatherer chooses evidence within the package ceiling instead
    /// of the partitioner splitting on the size of the whole repository.
    NoScopeNamed,
}

impl MonolithicReasonV1 {
    pub fn token(self) -> &'static str {
        match self {
            Self::BelowThreshold => "below_threshold",
            Self::EmptyScope => "empty_scope",
            Self::MustLinkClosure => "must_link_closure",
            Self::NoScopeNamed => "no_scope_named",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MonolithicAssessmentV1 {
    pub schema_version: u16,
    pub reason: MonolithicReasonV1,
    pub estimated_input_tokens: u64,
    pub threshold_input_tokens: u64,
    pub graph_coverage: GraphCoverageV1,
    /// The scope that was sized. Absent when no scope was named, and on
    /// decisions recorded before the scope was stored; skipped when absent so
    /// those older records keep their canonical JSON and digest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<PartitionScope>,
    /// How many files the sized scope held. A commit range does not list its
    /// files, so the count is stored beside it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_file_count: Option<u64>,
}

impl MonolithicAssessmentV1 {
    /// The decision for a consult that named no range and no files. Nothing is
    /// sized; the threshold is recorded so the caller can see the budget the
    /// gatherer works within.
    pub fn no_scope_named(threshold_input_tokens: u64) -> Self {
        Self {
            schema_version: 1,
            reason: MonolithicReasonV1::NoScopeNamed,
            estimated_input_tokens: 0,
            threshold_input_tokens,
            graph_coverage: GraphCoverageV1 {
                covered_files: 0,
                total_files: 0,
                basis_points: 0,
            },
            scope: None,
            scope_file_count: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PartitionPlanningDecision {
    Promoted { plan: PartitionPlanV1 },
    Monolithic { assessment: MonolithicAssessmentV1 },
}

impl PartitionPlanningDecision {
    pub fn canonical_json(&self) -> String {
        let value =
            serde_json::to_value(self).expect("planning decision serialization cannot fail");
        String::from_utf8(canonical_json_bytes(&value)).expect("canonical JSON is UTF-8")
    }

    pub fn canonical_digest(&self) -> String {
        let value =
            serde_json::to_value(self).expect("planning decision serialization cannot fail");
        digest_value(&value)
    }

    /// One line for the consult detail saying what the partitioner sized and what it
    /// decided, such as "partitioned over e6837be..27ba584, 5 files, into 2
    /// partitions" or "not partitioned: no scope named; the gatherer selects
    /// evidence".
    pub fn scope_summary(&self) -> String {
        match self {
            Self::Promoted { plan } => {
                let files = plan
                    .partitions
                    .iter()
                    .map(|partition| partition.file_fence.len() as u64)
                    .sum::<u64>();
                format!(
                    "partitioned over {}, into {} partitions",
                    describe_scope(&plan.scope, files),
                    plan.partitions.len()
                )
            }
            Self::Monolithic { assessment } => {
                if assessment.reason == MonolithicReasonV1::NoScopeNamed {
                    return "not partitioned: no scope named; the gatherer selects evidence"
                        .to_string();
                }
                let scope = match (&assessment.scope, assessment.scope_file_count) {
                    (Some(scope), Some(files)) => describe_scope(scope, files),
                    _ => "the sized scope".to_string(),
                };
                match assessment.reason {
                    MonolithicReasonV1::BelowThreshold => format!(
                        "not partitioned: {scope} fits one panel package ({} of {} tokens)",
                        assessment.estimated_input_tokens, assessment.threshold_input_tokens
                    ),
                    MonolithicReasonV1::EmptyScope => {
                        format!("not partitioned: {scope} is empty")
                    }
                    MonolithicReasonV1::MustLinkClosure => {
                        format!("not partitioned: {scope} is one linked group that cannot be split")
                    }
                    MonolithicReasonV1::NoScopeNamed => unreachable!("handled above"),
                }
            }
        }
    }
}

/// "e6837be..27ba584, 5 files" for a commit range, "3 named files" for a file list.
fn describe_scope(scope: &PartitionScope, files: u64) -> String {
    let plural = if files == 1 { "" } else { "s" };
    match scope {
        PartitionScope::GitRange { base_sha, head_sha } => format!(
            "{}..{}, {files} file{plural}",
            short_sha(base_sha),
            short_sha(head_sha)
        ),
        PartitionScope::FileList { .. } => format!("{files} listed file{plural}"),
    }
}

fn short_sha(sha: &str) -> &str {
    sha.get(..7).unwrap_or(sha)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SplitterDecision {
    Promoted(PartitionPlanV1),
    Monolithic(MonolithicAssessmentV1),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Group {
    paths: BTreeSet<String>,
    estimated_input_tokens: u64,
}

impl Group {
    fn key(&self) -> &str {
        self.paths
            .first()
            .map(String::as_str)
            .expect("partition groups are nonempty")
    }

    fn merged(&self, other: &Self) -> Self {
        Self {
            paths: self.paths.union(&other.paths).cloned().collect(),
            estimated_input_tokens: self
                .estimated_input_tokens
                .saturating_add(other.estimated_input_tokens),
        }
    }
}

const NO_FIT: &str = "scope cannot fit within max_partitions without violating a cap";

#[derive(Debug)]
struct DisjointSet {
    parent: Vec<usize>,
}

impl DisjointSet {
    fn new(len: usize) -> Self {
        Self {
            parent: (0..len).collect(),
        }
    }

    fn root(&mut self, value: usize) -> usize {
        if self.parent[value] != value {
            self.parent[value] = self.root(self.parent[value]);
        }
        self.parent[value]
    }

    fn union(&mut self, left: usize, right: usize) {
        let left = self.root(left);
        let right = self.root(right);
        if left == right {
            return;
        }
        let (keep, replace) = if left < right {
            (left, right)
        } else {
            (right, left)
        };
        self.parent[replace] = keep;
    }
}

pub fn split_partition_scope(input: &SplitterInput) -> Result<SplitterDecision, String> {
    split_partition_scope_with_background(input, None)
}

pub fn split_partition_scope_with_background(
    input: &SplitterInput,
    background: Option<PartitionBackground>,
) -> Result<SplitterDecision, String> {
    validate_input(input)?;
    let background_tokens = background.as_ref().map_or(0, |b| b.estimated_input_tokens);
    let hard_token_limit = input
        .tunables
        .max_estimated_input_tokens
        .saturating_sub(background_tokens);
    if hard_token_limit == 0 {
        return Err("shared background leaves no room for a partition".into());
    }
    let files = input
        .files
        .iter()
        .map(|file| (file.path.clone(), file.clone()))
        .collect::<BTreeMap<_, _>>();
    let total_tokens = files
        .values()
        .map(|file| file.estimated_input_tokens)
        .sum::<u64>();
    let coverage = graph_coverage(&files, &input.changed_file_edges);
    let threshold_tokens = ((input.smallest_usable_capacity_tokens as f64)
        * input.tunables.partition_threshold)
        .floor() as u64;
    let monolithic = |reason, estimated_input_tokens, graph_coverage| {
        SplitterDecision::Monolithic(MonolithicAssessmentV1 {
            schema_version: 1,
            reason,
            estimated_input_tokens: estimated_input_tokens + background_tokens,
            threshold_input_tokens: threshold_tokens,
            graph_coverage,
            scope: Some(canonical_scope(&input.scope)),
            scope_file_count: Some(files.len() as u64),
        })
    };

    if files.is_empty() {
        return Ok(monolithic(MonolithicReasonV1::EmptyScope, 0, coverage));
    }

    let exceeds_hard_cap =
        files.len() > input.tunables.max_files_per_partition || total_tokens > hard_token_limit;
    if total_tokens.saturating_add(background_tokens) <= threshold_tokens && !exceeds_hard_cap {
        return Ok(monolithic(
            MonolithicReasonV1::BelowThreshold,
            total_tokens,
            coverage,
        ));
    }

    let paths = files.keys().cloned().collect::<Vec<_>>();
    let path_index = paths
        .iter()
        .enumerate()
        .map(|(index, path)| (path.clone(), index))
        .collect::<BTreeMap<_, _>>();
    let mut links = input.must_links.clone();
    links.sort();
    links.dedup();
    let mut sets = DisjointSet::new(paths.len());
    for link in &links {
        sets.union(path_index[&link.left], path_index[&link.right]);
    }

    let mut atoms = BTreeMap::<usize, BTreeSet<String>>::new();
    for (index, path) in paths.iter().enumerate() {
        atoms
            .entry(sets.root(index))
            .or_default()
            .insert(path.clone());
    }
    let mut groups = atoms
        .into_values()
        .map(|paths| Group {
            estimated_input_tokens: paths
                .iter()
                .map(|path| files[path].estimated_input_tokens)
                .sum(),
            paths,
        })
        .collect::<Vec<_>>();
    groups.sort_by(|left, right| left.key().cmp(right.key()));

    for group in &groups {
        if group.paths.len() > input.tunables.max_files_per_partition
            || group.estimated_input_tokens > hard_token_limit
        {
            return Err(format!(
                "must-link closure rooted at {} exceeds a partition cap",
                group.key()
            ));
        }
    }

    if groups.len() == 1 {
        return Ok(monolithic(
            MonolithicReasonV1::MustLinkClosure,
            total_tokens,
            coverage,
        ));
    }

    // No grouping can fit more than all partitions hold together.
    let partitions = input.tunables.max_partitions;
    if files.len().div_ceil(input.tunables.max_files_per_partition) > partitions
        || total_tokens.div_ceil(hard_token_limit) > partitions as u64
    {
        return Err(NO_FIT.into());
    }

    let basis = if coverage.basis_points < POOR_GRAPH_COVERAGE_BASIS_POINTS {
        SplitterBasis::PathFamilyFallback
    } else {
        SplitterBasis::ChangedFileGraph
    };
    let edge_weights = edge_weights(input, &files, basis);
    let soft_token_limit = threshold_tokens
        .saturating_sub(background_tokens)
        .max(1)
        .min(hard_token_limit);

    let mut merger = Merger::new(groups, &edge_weights);
    merger.merge(
        input.tunables.max_files_per_partition,
        soft_token_limit,
        false,
        1,
    );
    let partition_capped = merger.groups.len() > input.tunables.max_partitions;
    if partition_capped {
        merger.merge(
            input.tunables.max_files_per_partition,
            hard_token_limit,
            true,
            input.tunables.max_partitions,
        );
    }
    let mut groups = merger.groups;
    if groups.len() > input.tunables.max_partitions {
        return Err(NO_FIT.into());
    }
    if groups.len() == 1 {
        return Ok(monolithic(
            MonolithicReasonV1::MustLinkClosure,
            total_tokens,
            coverage,
        ));
    }

    groups.sort_by(|left, right| left.key().cmp(right.key()));
    let mut path_to_partition = BTreeMap::new();
    let mut partitions = Vec::with_capacity(groups.len());
    for (index, group) in groups.iter().enumerate() {
        let partition_id = (index + 1) as u32;
        let file_fence = group.paths.iter().cloned().collect::<Vec<_>>();
        for path in &file_fence {
            path_to_partition.insert(path.clone(), partition_id);
        }
        let fence_value = serde_json::to_value(&file_fence)
            .expect("a string file fence always serializes to JSON");
        partitions.push(PartitionSpecV1 {
            partition_id,
            generation: 0,
            fence_digest: digest_value(&fence_value),
            estimated_input_tokens: group.estimated_input_tokens + background_tokens,
            what_changed: file_fence
                .iter()
                .map(|path| FileChangeSummaryV1 {
                    path: path.clone(),
                    status: files[path].status,
                    estimated_input_tokens: files[path].estimated_input_tokens,
                })
                .collect(),
            file_fence,
        });
    }

    let mut interactions = input
        .changed_file_edges
        .iter()
        .filter_map(|edge| {
            let (left_path, right_path) = ordered_pair(&edge.left, &edge.right);
            let left_partition_id = path_to_partition[&left_path];
            let right_partition_id = path_to_partition[&right_path];
            (left_partition_id != right_partition_id).then(|| PartitionInteractionV1 {
                left_partition_id: left_partition_id.min(right_partition_id),
                right_partition_id: left_partition_id.max(right_partition_id),
                left_path,
                right_path,
            })
        })
        .collect::<Vec<_>>();
    interactions.sort_by(|left, right| {
        (
            left.left_partition_id,
            left.right_partition_id,
            &left.left_path,
            &left.right_path,
        )
            .cmp(&(
                right.left_partition_id,
                right.right_partition_id,
                &right.left_path,
                &right.right_path,
            ))
    });
    interactions.dedup();

    let mut sentinels = Vec::new();
    if basis == SplitterBasis::PathFamilyFallback {
        sentinels.push(PartitionSentinelV1::PartitionFallbackSplit);
    }
    if partition_capped {
        sentinels.push(PartitionSentinelV1::PartitionCapped);
    }
    let mut plan = PartitionPlanV1 {
        schema_version: 1,
        scope: canonical_scope(&input.scope),
        splitter_basis: basis,
        graph_coverage: coverage,
        sentinels,
        partitions,
        interactions,
        background_files: background.map(|mut background| {
            background.files.sort();
            background.files.dedup();
            background.files
        }),
        plan_digest: String::new(),
    };
    plan.plan_digest = plan.canonical_digest();
    Ok(SplitterDecision::Promoted(plan))
}

fn validate_input(input: &SplitterInput) -> Result<(), String> {
    let tuning = &input.tunables;
    if !tuning.partition_threshold.is_finite()
        || !(0.0..=1.0).contains(&tuning.partition_threshold)
        || tuning.max_partitions < 2
        || tuning.max_files_per_partition == 0
        || tuning.max_estimated_input_tokens == 0
        || input.smallest_usable_capacity_tokens == 0
    {
        return Err("invalid partition tunables".into());
    }
    let mut paths = BTreeSet::new();
    for file in &input.files {
        if file.path.is_empty() || !paths.insert(file.path.as_str()) {
            return Err(format!("duplicate or empty changed path {}", file.path));
        }
    }
    if let PartitionScope::FileList { paths: scoped } = &input.scope {
        let scoped = scoped.iter().cloned().collect::<BTreeSet<_>>();
        let changed = paths
            .iter()
            .map(|path| (*path).to_string())
            .collect::<BTreeSet<_>>();
        if scoped != changed {
            return Err("explicit scope and changed-file metadata disagree".into());
        }
    }
    for edge in &input.changed_file_edges {
        if edge.left == edge.right
            || !paths.contains(edge.left.as_str())
            || !paths.contains(edge.right.as_str())
        {
            return Err("changed-file edge references an unknown or identical endpoint".into());
        }
    }
    for link in &input.must_links {
        if link.left == link.right
            || !paths.contains(link.left.as_str())
            || !paths.contains(link.right.as_str())
        {
            return Err("must-link references an unknown or identical endpoint".into());
        }
    }
    for family in &input.path_families {
        if family.family.is_empty()
            || family
                .paths
                .iter()
                .any(|path| !paths.contains(path.as_str()))
        {
            return Err("path family references an unknown path".into());
        }
    }
    Ok(())
}

fn canonical_scope(scope: &PartitionScope) -> PartitionScope {
    match scope {
        PartitionScope::GitRange { base_sha, head_sha } => PartitionScope::GitRange {
            base_sha: base_sha.clone(),
            head_sha: head_sha.clone(),
        },
        PartitionScope::FileList { paths } => {
            let mut paths = paths.clone();
            paths.sort();
            paths.dedup();
            PartitionScope::FileList { paths }
        }
    }
}

fn graph_coverage(
    files: &BTreeMap<String, PartitionFileInput>,
    edges: &[ChangedFileEdge],
) -> GraphCoverageV1 {
    let covered = edges
        .iter()
        .flat_map(|edge| [&edge.left, &edge.right])
        .collect::<BTreeSet<_>>()
        .len();
    let basis_points = if files.is_empty() {
        0
    } else {
        ((covered * 10_000) / files.len()).min(10_000) as u16
    };
    GraphCoverageV1 {
        covered_files: covered,
        total_files: files.len(),
        basis_points,
    }
}

fn edge_weights(
    input: &SplitterInput,
    files: &BTreeMap<String, PartitionFileInput>,
    basis: SplitterBasis,
) -> BTreeMap<(String, String), u64> {
    let mut weights = BTreeMap::new();
    for edge in &input.changed_file_edges {
        let key = ordered_pair(&edge.left, &edge.right);
        *weights.entry(key).or_insert(0) += 10;
    }
    if basis == SplitterBasis::PathFamilyFallback {
        let mut families = input.path_families.clone();
        families.sort_by(|left, right| left.family.cmp(&right.family));
        for family in families {
            let mut paths = family.paths;
            paths.sort();
            paths.dedup();
            for pair in paths.windows(2) {
                *weights.entry(ordered_pair(&pair[0], &pair[1])).or_insert(0) += 2;
            }
        }
        let mut by_parent = BTreeMap::<String, Vec<String>>::new();
        for path in files.keys() {
            let parent = path.rsplit_once('/').map_or("", |(parent, _)| parent);
            by_parent
                .entry(parent.to_string())
                .or_default()
                .push(path.clone());
        }
        for paths in by_parent.values_mut() {
            paths.sort();
            for pair in paths.windows(2) {
                *weights.entry(ordered_pair(&pair[0], &pair[1])).or_insert(0) += 1;
            }
        }
    }
    weights
}

/// Groups in key order with the edge weight between every two of them. A merge adds
/// the two rows up, so choosing the next pair never looks at the paths again.
struct Merger {
    groups: Vec<Group>,
    weights: Vec<Vec<u64>>,
}

impl Merger {
    fn new(groups: Vec<Group>, edge_weights: &BTreeMap<(String, String), u64>) -> Self {
        let group_of = groups
            .iter()
            .enumerate()
            .flat_map(|(index, group)| group.paths.iter().map(move |path| (path.as_str(), index)))
            .collect::<BTreeMap<_, _>>();
        let mut weights = vec![vec![0; groups.len()]; groups.len()];
        for ((left, right), weight) in edge_weights {
            let (left, right) = (group_of[left.as_str()], group_of[right.as_str()]);
            if left != right {
                weights[left][right] += weight;
                weights[right][left] += weight;
            }
        }
        Self { groups, weights }
    }

    /// Merge the heaviest pair within the limits until none is left. Of equally
    /// heavy pairs the first in key order goes first.
    fn merge(
        &mut self,
        max_files: usize,
        max_tokens: u64,
        allow_zero_weight: bool,
        target_count: usize,
    ) {
        while let Some((left, right)) = self.heaviest(max_files, max_tokens, allow_zero_weight) {
            let merged = self.groups[left].merged(&self.groups[right]);
            // Its first path is still the left group's, so the order stays.
            self.groups[left] = merged;
            self.groups.remove(right);
            let mut row = self.weights.remove(right);
            row.remove(right);
            for (index, weights) in self.weights.iter_mut().enumerate() {
                weights.remove(right);
                if index != left {
                    weights[left] += row[index];
                }
            }
            for (index, weight) in row.into_iter().enumerate() {
                if index != left {
                    self.weights[left][index] += weight;
                }
            }
            if allow_zero_weight && self.groups.len() <= target_count {
                break;
            }
        }
    }

    fn heaviest(
        &self,
        max_files: usize,
        max_tokens: u64,
        allow_zero_weight: bool,
    ) -> Option<(usize, usize)> {
        let mut best: Option<(u64, usize, usize)> = None;
        for (left, group) in self.groups.iter().enumerate() {
            for (right, other) in self.groups.iter().enumerate().skip(left + 1) {
                let weight = self.weights[left][right];
                if (weight == 0 && !allow_zero_weight)
                    || best.is_some_and(|(heaviest, ..)| weight <= heaviest)
                    || group.paths.len() + other.paths.len() > max_files
                    || group
                        .estimated_input_tokens
                        .saturating_add(other.estimated_input_tokens)
                        > max_tokens
                {
                    continue;
                }
                best = Some((weight, left, right));
            }
        }
        best.map(|(_, left, right)| (left, right))
    }
}

fn ordered_pair(left: &str, right: &str) -> (String, String) {
    if left <= right {
        (left.to_string(), right.to_string())
    } else {
        (right.to_string(), left.to_string())
    }
}

fn digest_value(value: &Value) -> String {
    let digest = Sha256::digest(canonical_json_bytes(value));
    format!("{digest:x}")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use proptest::prelude::*;

    use super::*;

    fn file(path: String, tokens: u64) -> PartitionFileInput {
        PartitionFileInput {
            content_identity: format!("blob:{path}"),
            path,
            status: PartitionFileStatus::Modified,
            estimated_input_tokens: tokens,
        }
    }

    fn input_for(files: Vec<PartitionFileInput>) -> SplitterInput {
        SplitterInput {
            scope: PartitionScope::FileList {
                paths: files.iter().map(|file| file.path.clone()).collect(),
            },
            files,
            changed_file_edges: Vec::new(),
            path_families: Vec::new(),
            must_links: Vec::new(),
            smallest_usable_capacity_tokens: 100,
            tunables: PartitionTunables {
                partition_threshold: 0.5,
                max_partitions: 6,
                max_files_per_partition: 12,
                max_estimated_input_tokens: 80,
            },
        }
    }

    /// The rule written down plainly: compare every two groups by their paths.
    fn merge_by_paths(
        groups: &mut Vec<Group>,
        edge_weights: &BTreeMap<(String, String), u64>,
        max_files: usize,
        max_tokens: u64,
        allow_zero_weight: bool,
        target_count: usize,
    ) {
        loop {
            let mut best: Option<(u64, String, String, usize, usize)> = None;
            for left in 0..groups.len() {
                for right in (left + 1)..groups.len() {
                    let merged = groups[left].merged(&groups[right]);
                    if merged.paths.len() > max_files || merged.estimated_input_tokens > max_tokens
                    {
                        continue;
                    }
                    let weight = group_edge_weight(&groups[left], &groups[right], edge_weights);
                    if weight == 0 && !allow_zero_weight {
                        continue;
                    }
                    let candidate = (
                        weight,
                        groups[left].key().to_string(),
                        groups[right].key().to_string(),
                        left,
                        right,
                    );
                    let replace = best.as_ref().is_none_or(|current| {
                        candidate.0 > current.0
                            || (candidate.0 == current.0
                                && (&candidate.1, &candidate.2) < (&current.1, &current.2))
                    });
                    if replace {
                        best = Some(candidate);
                    }
                }
            }
            let Some((_, _, _, left, right)) = best else {
                break;
            };
            let merged = groups[left].merged(&groups[right]);
            groups.remove(right);
            groups[left] = merged;
            groups.sort_by(|left, right| left.key().cmp(right.key()));
            if allow_zero_weight && groups.len() <= target_count {
                break;
            }
        }
    }

    fn group_edge_weight(
        left: &Group,
        right: &Group,
        weights: &BTreeMap<(String, String), u64>,
    ) -> u64 {
        left.paths
            .iter()
            .flat_map(|left| right.paths.iter().map(move |right| (left, right)))
            .map(|(left, right)| {
                weights
                    .get(&ordered_pair(left, right))
                    .copied()
                    .unwrap_or(0)
            })
            .sum()
    }

    proptest! {
        #[test]
        fn merging_by_weights_chooses_the_same_pairs_as_merging_by_paths(
            tokens in prop::collection::vec(1_u64..25, 2..26),
            edges in prop::collection::vec((0_usize..26, 0_usize..26, 1_u64..4), 0..60),
            (max_files, soft, hard, target) in (1_usize..8, 10_u64..60, 40_u64..120, 1_usize..6)
        ) {
            let groups = tokens
                .iter()
                .enumerate()
                .map(|(index, tokens)| Group {
                    paths: BTreeSet::from([format!("src/f{index:02}.rs")]),
                    estimated_input_tokens: *tokens,
                })
                .collect::<Vec<_>>();
            let mut weights = BTreeMap::new();
            for (left, right, weight) in edges {
                let (left, right) = (left % tokens.len(), right % tokens.len());
                if left != right {
                    *weights
                        .entry(ordered_pair(groups[left].key(), groups[right].key()))
                        .or_insert(0) += weight;
                }
            }
            let mut merger = Merger::new(groups.clone(), &weights);
            let mut expected = groups;
            for (limit, allow_zero_weight) in [(soft, false), (hard, true)] {
                merger.merge(max_files, limit, allow_zero_weight, target);
                merge_by_paths(&mut expected, &weights, max_files, limit, allow_zero_weight, target);
                prop_assert_eq!(&merger.groups, &expected);
            }
        }

        #[test]
        fn splitter_is_byte_identical_for_identical_input(
            token_counts in prop::collection::vec(1_u64..25, 2..20)
        ) {
            let files = token_counts
                .iter()
                .enumerate()
                .map(|(index, tokens)| file(format!("src/f{index:02}.rs"), *tokens))
                .collect::<Vec<_>>();
            let input = input_for(files);
            let first = split_partition_scope(&input);
            let second = split_partition_scope(&input);
            prop_assert_eq!(
                serde_json::to_vec(&first).unwrap(),
                serde_json::to_vec(&second).unwrap()
            );
        }

        #[test]
        fn must_links_that_fit_are_never_cut(extra_count in 0_usize..12) {
            let mut files = vec![file("Cargo.toml".into(), 10), file("Cargo.lock".into(), 10)];
            files.extend((0..extra_count).map(|index| file(format!("src/m{index}.rs"), 10)));
            let mut input = input_for(files);
            input.must_links.push(MustLink {
                left: "Cargo.toml".into(),
                right: "Cargo.lock".into(),
                reason: MustLinkReason::ManifestLockfile,
            });
            if let SplitterDecision::Promoted(plan) = split_partition_scope(&input).unwrap() {
                let manifest_partition = plan.partitions.iter().find(|partition| {
                    partition.file_fence.iter().any(|path| path == "Cargo.toml")
                }).unwrap();
                prop_assert!(manifest_partition.file_fence.iter().any(|path| path == "Cargo.lock"));
            }
        }

        #[test]
        fn every_partition_honors_file_and_token_caps(
            token_counts in prop::collection::vec(1_u64..20, 2..30)
        ) {
            let files = token_counts
                .iter()
                .enumerate()
                .map(|(index, tokens)| file(format!("crate_{:02}/src/f.rs", index % 10), *tokens))
                .enumerate()
                .map(|(index, mut file)| { file.path = format!("{}-{index}", file.path); file })
                .collect::<Vec<_>>();
            let mut input = input_for(files);
            input.tunables.max_partitions = 20;
            if let Ok(SplitterDecision::Promoted(plan)) = split_partition_scope(&input) {
                let caps_honored = plan.partitions.iter().all(|partition| {
                    partition.file_fence.len() <= input.tunables.max_files_per_partition
                        && partition.estimated_input_tokens <= input.tunables.max_estimated_input_tokens
                });
                prop_assert!(caps_honored);
            }
        }
    }

    #[test]
    fn realistic_fifty_file_fixture_is_stable_and_qualified_on_sparse_graphs() {
        let mut files = Vec::new();
        let mut families = BTreeMap::<String, Vec<String>>::new();
        for crate_index in 0..4 {
            for file_index in 0..12 {
                let path = format!("crates/c{crate_index}/src/f{file_index}.rs");
                families
                    .entry(format!("crate-{crate_index}"))
                    .or_default()
                    .push(path.clone());
                files.push(file(path, 12));
            }
        }
        files.push(file("Cargo.toml".into(), 8));
        files.push(file("Cargo.lock".into(), 18));
        let mut input = input_for(files);
        input.tunables.max_files_per_partition = 15;
        input.tunables.max_estimated_input_tokens = 200;
        input.smallest_usable_capacity_tokens = 300;
        input.path_families = families
            .into_iter()
            .map(|(family, paths)| PathFamily { family, paths })
            .collect();
        input.must_links = vec![MustLink {
            left: "Cargo.toml".into(),
            right: "Cargo.lock".into(),
            reason: MustLinkReason::ManifestLockfile,
        }];
        input.changed_file_edges = vec![ChangedFileEdge {
            left: "crates/c1/src/f0.rs".into(),
            right: "crates/c1/src/f1.rs".into(),
        }];

        let SplitterDecision::Promoted(plan) = split_partition_scope(&input).unwrap() else {
            panic!("fifty-file fixture must partition");
        };
        assert!(plan.has_valid_digest());
        assert_eq!(plan.splitter_basis, SplitterBasis::PathFamilyFallback);
        assert_eq!(
            plan.sentinels,
            [PartitionSentinelV1::PartitionFallbackSplit]
        );
        let manifest = plan
            .partitions
            .iter()
            .find(|partition| partition.file_fence.iter().any(|path| path == "Cargo.toml"))
            .unwrap();
        assert!(manifest.file_fence.iter().any(|path| path == "Cargo.lock"));
        assert_eq!(
            serde_json::to_vec(&plan).unwrap(),
            serde_json::to_vec(&match split_partition_scope(&input).unwrap() {
                SplitterDecision::Promoted(plan) => plan,
                SplitterDecision::Monolithic(_) => unreachable!(),
            })
            .unwrap()
        );
    }
}
