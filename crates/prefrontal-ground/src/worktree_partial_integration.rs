use super::integration_comparison::bounded_comparison_path;
use super::*;

#[path = "worktree/settlement_comparison.rs"]
mod settlement_comparison;
#[path = "worktree/settlement_renames.rs"]
mod settlement_renames;
pub(crate) use settlement_comparison::ComparedDelivery;
pub use settlement_comparison::{accept_comparison, ComparisonClaim};
pub(super) use settlement_comparison::{changed_comparison, LISTS_MISMATCH};

pub(super) const LINE_SEARCH_CUT_OFF: &str = "line_equivalence_search_cut_off";
pub(super) const NO_RESTAMP_LISTS: &str = "\nCould not determine both path lists. Check the original delivery against the replacement commit before restamping.";

pub(super) struct DeliveryPathFacts {
    pub(super) base: String,
    pub(super) paths: SettlementDeliveryPaths,
    pub(super) branch_paths: Vec<String>,
    renames: BTreeMap<String, settlement_renames::Rename>,
}

impl DeliveryPathFacts {
    pub(super) fn read(
        repo_path: &str,
        tip: &str,
        merged: &str,
        delivery_base: Option<&str>,
        declared_paths: Option<&[String]>,
    ) -> Result<Self, Refusal> {
        let base = recorded_delivery_base(repo_path, tip, delivery_base)?
            .map(Ok)
            .unwrap_or_else(|| git(repo_path, &["merge-base", tip, merged]))
            .map_err(|error| Refusal::new("containment_check_failed", error))?;
        let branch_paths = changed_paths(repo_path, &base, tip)?;
        let paths = settlement_delivery_paths(declared_paths, &branch_paths);
        let renames =
            settlement_renames::read(repo_path, &base, tip, merged, &paths, &branch_paths)?;
        Ok(Self {
            base,
            paths,
            branch_paths,
            renames,
        })
    }

    fn renamed_unchanged(&self, path: &str) -> bool {
        self.renames
            .get(path)
            .is_some_and(|rename| rename.unchanged)
    }

    pub(super) fn merge_path<'a>(&'a self, path: &'a str) -> &'a str {
        self.renames.get(path).map_or(path, |rename| &rename.to)
    }

    fn remaining(&self, comparison: &DeliveryTreeComparison) -> BTreeSet<String> {
        comparison
            .remaining
            .iter()
            .filter(|path| self.paths.delivery.contains(*path) && !self.renamed_unchanged(path))
            .chain(
                self.renames
                    .iter()
                    .filter(|(_, rename)| !rename.unchanged)
                    .map(|(from, _)| from),
            )
            .cloned()
            .collect()
    }

    fn differing_delivery_paths(
        &self,
        repo_path: &str,
        tip: &str,
        merged: &str,
    ) -> Result<Vec<String>, Refusal> {
        let differing = differing_path_set(repo_path, tip, merged)?;
        Ok(self
            .branch_paths
            .iter()
            .filter(|path| {
                self.paths.delivery.contains(*path)
                    && differing.contains(path.as_bytes())
                    && !self.renamed_unchanged(path)
            })
            .cloned()
            .collect())
    }

    /// Whether a clean merge would still bring one of the `remaining` paths a delivered change.
    /// A package's own version number and a lockfile don't count: a settlement reports those as
    /// left behind and accepts the delivery without them.
    fn still_missing(
        &self,
        repo_path: &str,
        tip: &str,
        merged: &str,
        remaining: &BTreeSet<String>,
    ) -> Result<bool, Refusal> {
        let missing = paths_a_clean_merge_changes(repo_path, &self.base, tip, merged, remaining)?;
        if missing.is_empty() {
            return Ok(false);
        }
        let delivery = changed_lines(repo_path, &self.base, tip)?;
        Ok(missing.iter().any(|path| {
            delivery.substantive_manifests.contains(path)
                || !delivery
                    .noise
                    .iter()
                    .any(|noise| noise.path.as_ref() == Some(path))
        }))
    }

    pub(super) fn partial_paths(&self, paths: &BTreeSet<String>) -> BTreeSet<String> {
        paths
            .iter()
            .map(|path| {
                if self.renamed_unchanged(path) {
                    path.clone()
                } else {
                    self.merge_path(path).to_owned()
                }
            })
            .collect()
    }

    pub(super) fn remaining_at_merge(
        &self,
        repo_path: &str,
        tip: &str,
        merged: &str,
        base: Option<&str>,
    ) -> Result<BTreeSet<String>, Refusal> {
        let comparison =
            compare_delivery_tree_with_paths(repo_path, tip, merged, base, Some(self))?;
        Ok(self.partial_paths(&self.remaining(&comparison)))
    }

    /// The comparison a refusal about these uncontained paths can offer to accept.
    pub(super) fn compared(
        &self,
        repo_path: &str,
        tip: &str,
        merged: &str,
        remaining: &BTreeSet<String>,
        guidance: GitEffectGuidance,
    ) -> Option<Box<ComparedDelivery>> {
        // Path lists are verified against the original delivery, not against the
        // accepted commit that a ref-only restamp compares.
        let anchored = GitEffectGuidance::Restamp {
            preserves_anchor: true,
        };
        if guidance == anchored {
            return None;
        }
        ComparedDelivery::read(
            repo_path,
            self,
            tip,
            merged,
            remaining,
            guidance != GitEffectGuidance::Settle,
        )
        .ok()
        .map(Box::new)
    }

    pub(super) fn integration_note(
        &self,
        repo_path: &str,
        tip: &str,
        merged: &str,
        allow_content_equivalence: bool,
    ) -> Result<Option<String>, Refusal> {
        let mut notes = Vec::new();
        if allow_content_equivalence && !is_ancestor(repo_path, tip, merged)? {
            notes.push("content-equivalent (squash/rewrite)".to_string());
        }
        let moved: Vec<_> = self
            .renames
            .iter()
            .filter(|(_, rename)| rename.unchanged)
            .map(|(from, rename)| format!("{from} → {}", rename.to))
            .collect();
        if !moved.is_empty() {
            notes.push(format!(
                "renamed on the merged branch, contents unchanged: {}",
                partial_path_preview(moved.iter(), 10)
            ));
        }
        Ok((!notes.is_empty()).then(|| notes.join("; ")))
    }
}

#[derive(Clone, Copy)]
pub struct PartialIntegrationPaths<'a> {
    pub left_out: &'a [String],
    pub merged_with_changes: &'a [String],
    pub declared_delivery_paths: Option<&'a [String]>,
}

pub(super) fn refuse_ignored_cortexkit_delivery_paths(
    repo_path: &str,
    tip: &str,
    merged: &str,
    merged_ref: &str,
    facts: &DeliveryPathFacts,
) -> Result<(), Refusal> {
    let candidates: Vec<_> = added_or_modified_paths(repo_path, &facts.base, tip)?
        .into_iter()
        .filter(|path| path.starts_with(".cortexkit/") && facts.paths.delivery.contains(path))
        .collect();
    let ignored = ignored_paths_no_index(repo_path, merged, &candidates)?;
    if ignored.is_empty() {
        return Ok(());
    }

    let names = ignored
        .iter()
        .take(20)
        .map(|path| format!("{path:?}"))
        .collect::<Vec<_>>()
        .join(", ");
    let omitted = ignored.len().saturating_sub(20);
    let additional = if omitted == 0 {
        String::new()
    } else {
        format!("; and {omitted} more")
    };
    Err(Refusal::new(
        "ignored_cortexkit_path",
        format!(
            "delivery adds or modifies Git-ignored .cortexkit path(s) (ignore rules at {merged_ref:?}, {merged}): {names}{additional}. Move them under .cortexkit/internal-docs/ (ignored), or add an explicit ! exception to this repo's .gitignore if they belong in git"
        ),
    ))
}

/// A trailing slash names a literal directory prefix, not a Git pathspec or glob.
pub(super) fn partial_entry_matches(entry: &str, path: &str) -> bool {
    entry == path || (entry.ends_with('/') && path.starts_with(entry))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum DerivedMergedChanges {
    #[default]
    None,
    HandMerged(Vec<String>),
    Ancestral(Vec<String>),
    Explicit {
        paths: Vec<String>,
        automatic: Vec<String>,
    },
}

pub(super) enum DeliveryContainment {
    Contained(Vec<String>),
    Derived(DerivedMergedChanges),
    NotContained(BTreeSet<String>),
}

pub(super) fn verify_delivery_containment(
    repo_path: &str,
    tip: &str,
    merged: &str,
    delivery_base: Option<&str>,
    facts: &DeliveryPathFacts,
    derive_partial_with_notes: Option<bool>,
    guidance: GitEffectGuidance,
) -> Result<DeliveryContainment, Refusal> {
    // An old dispatch base can include inherited branch changes that main later
    // replaced; those paths must not veto an otherwise contained delivery.
    let delivery_paths = &facts.paths;
    let comparison =
        compare_delivery_tree_with_paths(repo_path, tip, merged, delivery_base, Some(facts))?;
    let remaining = facts.remaining(&comparison);
    if derive_partial_with_notes.is_some() && tip != merged && is_ancestor(repo_path, tip, merged)?
    {
        let (later, rejected) = ancestral_delivery_edits(repo_path, tip, merged, facts)?;
        if !rejected.is_empty() || !remaining.is_subset(&later) {
            // A path not proven to have integrated still needs an explicit list. The
            // partial check asks for the rejected ones too, also when the comparison
            // finds their content, so the refusal must offer them all.
            return Ok(DeliveryContainment::NotContained(
                remaining.into_iter().chain(rejected).collect(),
            ));
        }
        if later.is_empty() {
            return Ok(DeliveryContainment::Contained(Vec::new()));
        }
        return Ok(DeliveryContainment::Derived(
            DerivedMergedChanges::Ancestral(
                later
                    .iter()
                    .map(|path| facts.merge_path(path).to_owned())
                    .collect(),
            ),
        ));
    }
    if remaining.is_empty() {
        return Ok(DeliveryContainment::Contained(Vec::new()));
    }
    let conflicts: Vec<_> = comparison
        .conflicts
        .iter()
        .filter(|(path, _)| {
            delivery_paths.delivery.contains(*path) && !facts.renames.contains_key(*path)
        })
        .collect();
    let has_edited_rename = facts.renames.values().any(|rename| !rename.unchanged);
    let evidence = if has_edited_rename {
        // A detected move with changed contents needs the same review as a hand merge.
        Ok(None)
    } else if conflicts.is_empty() {
        integration_evidence(repo_path, tip, merged, delivery_base)
    } else if manifest_version_only_conflicts(repo_path, &facts.base, tip, merged, &conflicts)? {
        // A superseded package version is the only conflict that can be ignored,
        // and it still needs proof independent of the virtual merge.
        patch_integration_evidence(repo_path, tip, merged, delivery_base)
    } else {
        Ok(None)
    };
    // The same edit in the history doesn't show that this delivery landed. It can be another
    // worker's edit at another place in the file, or one that was reverted since.
    let evidence = match evidence {
        Ok(Some(_))
            if !is_ancestor(repo_path, tip, merged)?
                && facts.still_missing(repo_path, tip, merged, &remaining)? =>
        {
            Ok(None)
        }
        evidence => evidence,
    };
    // A normal containment proof wins over a partial claim. The line search can
    // stop early, but the per-path partial check needs only the two trees.
    let can_derive = match &evidence {
        Ok(found) => found.is_none(),
        Err(error) => error.code == LINE_SEARCH_CUT_OFF,
    } && conflicts
        .iter()
        .all(|(_, kind)| **kind == DeliveryConflict::Contents);
    let remaining_at_merge: BTreeSet<_> = remaining
        .iter()
        .map(|path| facts.merge_path(path).to_owned())
        .collect();
    if let Some(has_notes) = derive_partial_with_notes.filter(|_| can_derive) {
        let changed = derive_merged_with_changes(
            repo_path,
            facts,
            tip,
            merged,
            delivery_paths.delivery.is_subset(&remaining),
            &remaining_at_merge,
        )?;
        if has_notes && !changed.is_empty() {
            return Ok(DeliveryContainment::Derived(
                DerivedMergedChanges::HandMerged(changed),
            ));
        }
    }
    let evidence = evidence.map_err(|mut error| {
        if error.code != LINE_SEARCH_CUT_OFF {
            return error;
        }
        error.comparison = facts.compared(repo_path, tip, merged, &remaining_at_merge, guidance);
        if guidance == GitEffectGuidance::Settle {
            return with_cutoff_path_listing(error, &remaining_at_merge);
        }
        if error.comparison.is_none() {
            error.message.push_str(NO_RESTAMP_LISTS);
        }
        error
    })?;
    match evidence {
        Some(evidence) => Ok(DeliveryContainment::Contained(evidence)),
        None => Ok(DeliveryContainment::NotContained(remaining)),
    }
}

/// A missing or reverted delivered path defeats automatic later-edit settlement.
fn ancestral_delivery_edits(
    repo_path: &str,
    tip: &str,
    merged: &str,
    facts: &DeliveryPathFacts,
) -> Result<(BTreeSet<String>, BTreeSet<String>), Refusal> {
    let paths = facts.differing_delivery_paths(repo_path, tip, merged)?;
    if paths.is_empty() {
        return Ok((BTreeSet::new(), BTreeSet::new()));
    }
    let current_paths: Vec<_> = paths
        .iter()
        .map(|path| facts.merge_path(path).to_owned())
        .collect();
    let entries = tree_entries_for_paths(repo_path, merged, &current_paths)?;
    let base_entries = tree_entries_for_paths(repo_path, &facts.base, &current_paths)?;
    let mut rejected: BTreeSet<_> = paths
        .iter()
        .zip(&current_paths)
        .filter(|(_, path)| {
            !entries.contains_key(*path)
                || entries.get(*path).map(|entry| &entry.object)
                    == base_entries.get(*path).map(|entry| &entry.object)
        })
        .map(|(path, _)| path.clone())
        .collect();

    let landing = first_parent_landing(repo_path, tip, merged)?;
    let changed_at_landing = differing_path_set(repo_path, tip, &landing)?;
    if paths
        .iter()
        .any(|path| changed_at_landing.contains(path.as_bytes()))
    {
        let parents = git(repo_path, &["rev-list", "--parents", "-n", "1", &landing])
            .map_err(|error| Refusal::new("containment_check_failed", error))?;
        // Ancestry alone also holds after an ours merge; a path must have changed
        // from the integration side if its delivered bytes were not used.
        let landed = tree_entries_for_paths(repo_path, &landing, &paths)?;
        let ours = parents
            .split_whitespace()
            .nth(1)
            .map(|parent| tree_entries_for_paths(repo_path, parent, &paths))
            .transpose()?;
        let octopus = parents.split_whitespace().count() > 3;
        rejected.extend(
            paths
                .iter()
                .filter(|path| {
                    changed_at_landing.contains(path.as_bytes())
                        && ours.as_ref().is_none_or(|ours| {
                            let ours = ours.get(*path).map(|entry| &entry.object);
                            landed.get(*path).map(|entry| &entry.object) == ours
                                || (octopus
                                    && entries
                                        .get(facts.merge_path(path))
                                        .map(|entry| &entry.object)
                                        == ours)
                        })
                })
                .cloned(),
        );
    }
    Ok((
        paths
            .into_iter()
            .filter(|path| !rejected.contains(path))
            .collect(),
        rejected,
    ))
}

/// Find the first commit on the target's first-parent chain that contains the delivery tip.
fn first_parent_landing(repo_path: &str, tip: &str, merged: &str) -> Result<String, Refusal> {
    let range = format!("{tip}..{merged}");
    let history = git(
        repo_path,
        &[
            "rev-list",
            "--first-parent",
            "--reverse",
            "--parents",
            &range,
        ],
    )
    .map_err(|error| Refusal::new("containment_check_failed", error))?;
    let commits: Vec<_> = history
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            fields.next().map(|commit| (commit, fields.next()))
        })
        .collect();
    let &(_, first_parent) = commits.first().ok_or_else(|| {
        Refusal::new(
            "containment_check_failed",
            "Git found no commit on the merged branch's first-parent line that contains the delivery tip, so prefrontal can't tell which edits came later",
        )
    })?;
    // The range excludes the delivery tip itself. If the oldest result has it as
    // first parent, the tip was already on the branch's first-parent line.
    if first_parent == Some(tip) {
        return Ok(tip.to_owned());
    }

    // An ancestry-path filter on the first-parent walk can miss the side branch
    // that connects the tip to a merge. Check full ancestry instead. Once the
    // tip is reachable from a commit on this line, it is reachable from all later commits.
    let (mut lo, mut hi) = (0, commits.len() - 1);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if is_ancestor(repo_path, tip, commits[mid].0)
            .map_err(|error| Refusal::new("containment_check_failed", error.message))?
        {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    Ok(commits[lo].0.to_owned())
}

#[derive(Default)]
pub(super) struct AncestorPathChanges {
    pub(super) missing_at_merged_ref: Vec<String>,
    pub(super) changed_at_landing: Vec<String>,
    pub(super) changed_later: Vec<String>,
    pub(super) reverted_to_base: Vec<String>,
}

impl AncestorPathChanges {
    pub(super) fn read(
        repo_path: &str,
        tip: &str,
        merged: &str,
        facts: &DeliveryPathFacts,
    ) -> Result<Self, Refusal> {
        let mut changes = Self::default();
        let paths = facts.differing_delivery_paths(repo_path, tip, merged)?;
        if !paths.is_empty() {
            let current_paths: Vec<_> = paths
                .iter()
                .map(|path| facts.merge_path(path).to_owned())
                .collect();
            let entries = tree_entries_for_paths(repo_path, merged, &current_paths)?;
            let touched = differing_path_set(repo_path, &facts.base, merged)?;
            let landing = first_parent_landing(repo_path, tip, merged)?;
            let changed_at_landing = differing_path_set(repo_path, tip, &landing)?;
            for (path, current) in paths.into_iter().zip(current_paths) {
                if !entries.contains_key(&current) {
                    changes.missing_at_merged_ref.push(path);
                } else if !touched.contains(current.as_bytes()) {
                    changes.reverted_to_base.push(path);
                } else if changed_at_landing.contains(path.as_bytes()) {
                    changes.changed_at_landing.push(path);
                } else {
                    changes.changed_later.push(path);
                }
            }
        }
        Ok(changes)
    }
}

fn manifest_version_only_conflicts(
    repo_path: &str,
    base: &str,
    tip: &str,
    merged: &str,
    conflicts: &[(&String, &DeliveryConflict)],
) -> Result<bool, Refusal> {
    if conflicts.iter().any(|(path, kind)| {
        **kind != DeliveryConflict::Contents
            || !matches!(path.rsplit('/').next(), Some("Cargo.toml" | "package.json"))
    }) {
        return Ok(false);
    }
    let delivery = changed_lines(repo_path, base, tip)?;
    let target = changed_lines(repo_path, base, merged)?;
    Ok(conflicts.iter().all(|(path, _)| {
        let version_changed = |diff: &ChangedLines| {
            diff.noise
                .iter()
                .any(|noise| noise.path.as_ref() == Some(path))
        };
        version_changed(&delivery)
            && version_changed(&target)
            && !delivery.substantive_manifests.contains(*path)
    }))
}

/// The lists accounting for every delivered path merged_ref does not contain.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct PartialPathClassification {
    /// Missing at merged_ref, or still at the delivery's base version there.
    left_out: Vec<String>,
    /// Present at merged_ref with content integration changed.
    merged_with_changes: Vec<String>,
}

impl PartialPathClassification {
    fn read(
        repo_path: &str,
        base: &str,
        merged: &str,
        remaining: &BTreeSet<String>,
    ) -> Result<Self, Refusal> {
        let paths: Vec<_> = remaining.iter().cloned().collect();
        let merged_tree = tree_entries_for_paths(repo_path, merged, &paths)?;
        let touched = differing_path_set(repo_path, base, merged)?;
        // A surviving file at its dispatch-base version is an omission, not a hand merge.
        let (merged_with_changes, left_out) = paths
            .into_iter()
            .partition(|path| merged_tree.contains_key(path) && touched.contains(path.as_bytes()));
        Ok(Self {
            left_out,
            merged_with_changes,
        })
    }

    fn path_fields(&self, include_empty: bool) -> serde_json::Map<String, serde_json::Value> {
        let mut fields = serde_json::Map::new();
        for (name, paths) in [
            ("left_out", &self.left_out),
            ("merged_with_changes", &self.merged_with_changes),
        ] {
            if include_empty || !paths.is_empty() {
                fields.insert(name.into(), paths.clone().into());
            }
        }
        fields
    }

    /// Name both complete lists as JSON the caller can paste into the retry, so
    /// one refusal is enough to correct every path at once.
    /// Only fields that the agent's settle tool has belong here: an agent pastes them as
    /// they are, and either list already selects a partial settle.
    fn settle_retry_hint(&self) -> String {
        let fields = self.path_fields(false);
        format!(
            "\nComplete lists for all {} delivered files whose delivered change isn't fully at merged_ref ({} in left_out: missing there or still at the delivery's base version; {} in merged_with_changes: changed there). A file that holds the whole delivered change and differs only by other edits counts as merged and needs no entry. To keep these as they are, settle again with notes and these fields: {}",
            self.left_out.len() + self.merged_with_changes.len(),
            self.left_out.len(),
            self.merged_with_changes.len(),
            serde_json::Value::Object(fields),
        )
    }

    fn restamp_retry_hint(&self) -> String {
        let fields = serde_json::Value::Object(self.path_fields(true));
        format!("\nIf these differences are intentional, restamp with the same merged_ref, explanatory notes and both lists below. An empty list clears the previous one; omitting it keeps the previous one.\n{fields}")
    }
}

fn derive_merged_with_changes(
    repo_path: &str,
    facts: &DeliveryPathFacts,
    tip: &str,
    merged: &str,
    all_differ: bool,
    remaining: &BTreeSet<String>,
) -> Result<Vec<String>, Refusal> {
    let compared = ComparedDelivery::read(repo_path, facts, tip, merged, remaining, false)?;
    if all_differ {
        // Nothing delivered is at merged_ref unchanged, so there is no evidence the
        // delivery was merged at all: files that differ there may only have moved on
        // the integration branch. Keep refusing the settle as not merged; an owner who
        // hand-merged every file names them explicitly.
        return Ok(Vec::new());
    }
    let omitted = compared.left_out();
    if !omitted.is_empty() {
        let message = if compared.lists_fit_inline() {
            format!(
                "left_out must name these delivered files, because merged_ref lacks them or keeps them at the delivery's base version: {}.",
                partial_path_preview(omitted.iter(), 6),
            )
        } else {
            LISTS_MISMATCH.to_owned()
        };
        let mut refusal = Refusal::new("partial_left_out_mismatch", message);
        refusal.comparison = Some(Box::new(compared));
        return Err(refusal);
    }
    Ok(compared.into_lists().1)
}

fn with_cutoff_path_listing(mut error: Refusal, remaining: &BTreeSet<String>) -> Refusal {
    let mut listing = comparison_path_summary(remaining.iter().map(String::as_str));
    if remaining.len() > COMPARISON_PATH_PREVIEW_LIMIT {
        listing.push_str(&format!(
            " ({COMPARISON_PATH_PREVIEW_LIMIT} of {} delivered paths listed)",
            remaining.len()
        ));
    }
    error.message.push_str(&format!("; files that still differ: {listing}\nIf those were hand-merged or dropped, settle listing them in merged_with_changes or left_out, with merged_ref and notes. {NOT_MERGED_HINT}"));
    error
}

pub(super) fn verify_partial_containment(
    repo_path: &str,
    tip: &str,
    merged: &str,
    delivery_base: Option<&str>,
    paths: PartialIntegrationPaths<'_>,
) -> Result<(), Refusal> {
    let facts = DeliveryPathFacts::read(
        repo_path,
        tip,
        merged,
        delivery_base,
        paths.declared_delivery_paths,
    )?;
    verify_partial_containment_with_paths(
        repo_path,
        tip,
        merged,
        delivery_base,
        &facts,
        paths,
        GitEffectGuidance::Settle,
        false,
    )
    .map(drop)
}

pub(super) fn verify_partial_containment_with_paths(
    repo_path: &str,
    tip: &str,
    merged: &str,
    delivery_base: Option<&str>,
    facts: &DeliveryPathFacts,
    paths: PartialIntegrationPaths<'_>,
    guidance: GitEffectGuidance,
    auto_derive: bool,
) -> Result<DerivedMergedChanges, Refusal> {
    let mut remaining = facts.remaining_at_merge(repo_path, tip, merged, delivery_base)?;
    // Paths a retry must account for. Later edits that settle records on its own are
    // added to `remaining` below, but never need the caller's acceptance.
    let mut to_accept = remaining.clone();
    let delivered = facts.partial_paths(&facts.paths.delivery);
    let accepted = facts.partial_paths(&facts.paths.accepted);
    let mut automatic = Vec::new();
    let ancestral = auto_derive && tip != merged && is_ancestor(repo_path, tip, merged)?;
    if ancestral {
        let (eligible, rejected) = ancestral_delivery_edits(repo_path, tip, merged, facts)?;
        let automatic_eligible = facts.partial_paths(&eligible);
        let omitted = |path: &String| {
            paths
                .left_out
                .iter()
                .any(|entry| partial_entry_matches(entry, path))
        };
        remaining.extend(
            automatic_eligible
                .iter()
                .filter(|path| !omitted(path))
                .cloned(),
        );
        let rejected = facts.partial_paths(&rejected);
        to_accept.extend(rejected.iter().cloned());
        remaining.extend(rejected);
        automatic.extend(
            automatic_eligible
                .iter()
                .filter(|path| !paths.merged_with_changes.contains(path) && !omitted(path))
                .cloned(),
        );
    }
    let mut combined = automatic.clone();
    combined.extend_from_slice(paths.merged_with_changes);
    let normalized = PartialIntegrationPaths {
        merged_with_changes: &combined,
        ..paths
    };
    let ignore_redundant = guidance == GitEffectGuidance::Settle;
    let result = normalized.verify_listing(
        &delivered,
        &accepted,
        &remaining,
        |eligible| {
            // A path that still matches the version the worker started from was not hand-merged.
            let touched = differing_path_set(repo_path, &facts.base, merged)?;
            let present = if ancestral {
                let paths: Vec<_> = eligible.iter().map(|path| (**path).clone()).collect();
                Some(tree_entries_for_paths(repo_path, merged, &paths)?)
            } else {
                None
            };
            Ok(eligible
                .iter()
                .filter(|path| {
                    !touched.contains(path.as_bytes())
                        || present.as_ref().is_some_and(|present| !present.contains_key(**path))
                })
                .map(|path| (**path).clone())
                .collect())
        },
        if ancestral {
            "merged_with_changes names paths that are missing at merged_ref or unchanged since the worker started; list them in left_out instead"
        } else {
            "merged_with_changes paths never changed by integration (merged_ref still has the dispatch-base version)"
        },
        PartialListingPreview::PerList,
        ignore_redundant,
    );
    match result {
        Err(mut refusal)
            if guidance != GitEffectGuidance::Settle
                && matches!(
                    refusal.code,
                    "partial_requires_left_out"
                        | "partial_nothing_integrated"
                        | "partial_left_out_mismatch"
                        | "partial_path_not_in_delivery"
                        | "partial_path_untouched"
                ) =>
        {
            // Omission means inheritance in restamp, so even a fully contained
            // delivery needs both fields in the retry to clear the old lists.
            let compared = ComparedDelivery::read(repo_path, facts, tip, merged, &to_accept, true)?;
            refusal.comparison = Some(Box::new(compared));
            Err(refusal)
        }
        // These refusals are corrected by listing exactly the uncontained paths,
        // so give the caller both complete lists instead of one group at a time.
        Err(mut refusal)
            if !to_accept.is_empty()
                && matches!(
                    refusal.code,
                    "partial_left_out_mismatch"
                        | "partial_path_not_in_delivery"
                        | "partial_path_untouched"
                ) =>
        {
            let compared =
                ComparedDelivery::read(repo_path, facts, tip, merged, &to_accept, false)?;
            refusal.comparison = Some(Box::new(compared));
            Err(refusal)
        }
        Err(refusal) => Err(refusal),
        Ok(()) if ignore_redundant => {
            let differs = differing_path_set(repo_path, tip, merged)?;
            combined.retain(|path| {
                remaining.contains(path)
                    || (!delivered.contains(path) && differs.contains(path.as_bytes()))
            });
            Ok(DerivedMergedChanges::Explicit {
                paths: combined,
                automatic,
            })
        }
        Ok(()) => Ok(DerivedMergedChanges::None),
    }
}

pub(super) enum PartialListingPreview {
    PerList,
    Shared,
}

impl PartialIntegrationPaths<'_> {
    pub(super) fn verify_listing(
        self,
        delivery: &BTreeSet<String>,
        accepted: &BTreeSet<String>,
        remaining: &BTreeSet<String>,
        invalid_hand_merges: impl FnOnce(&[&String]) -> Result<Vec<String>, Refusal>,
        untouched_summary: &str,
        preview: PartialListingPreview,
        ignore_redundant_changes: bool,
    ) -> Result<(), Refusal> {
        let left_out_entries: BTreeSet<_> = self.left_out.iter().collect();
        // Expand against accepted paths so a diff-only path can be listed without
        // requiring every undeclared path to be recorded as an omission.
        let left_out: BTreeSet<_> = left_out_entries
            .iter()
            .flat_map(|entry| {
                let paths: Vec<_> = if entry.ends_with('/') {
                    accepted
                        .iter()
                        .filter(|path| partial_entry_matches(entry, path))
                        .cloned()
                        .collect()
                } else {
                    vec![(*entry).clone()]
                };
                if paths.is_empty() {
                    vec![(*entry).clone()]
                } else {
                    paths
                }
            })
            .collect();
        let changed: BTreeSet<_> = self.merged_with_changes.iter().cloned().collect();
        if (left_out.is_empty() && changed.is_empty())
            || left_out_entries.len() != self.left_out.len()
            || changed.len() != self.merged_with_changes.len()
            || !left_out.is_disjoint(&changed)
        {
            return Err(Refusal::new(
                "partial_requires_left_out",
                "partial requires unique, disjoint left_out and merged_with_changes paths, with at least one list non-empty",
            ));
        }
        // Validate the entire listing at once so a caller can fix every group in
        // one retry rather than discovering one invalid path at a time.
        let not_in_delivery: Vec<_> = self
            .left_out
            .iter()
            .chain(self.merged_with_changes)
            .filter(|entry| {
                if entry.ends_with('/') {
                    !accepted
                        .iter()
                        .any(|path| partial_entry_matches(entry, path))
                } else {
                    !accepted.contains(entry.as_str())
                }
            })
            .collect();
        let listed: BTreeSet<_> = left_out.union(&changed).cloned().collect();
        let listed_delivery: BTreeSet<_> = listed.intersection(delivery).cloned().collect();
        let unlisted: Vec<_> = remaining.difference(&listed_delivery).cloned().collect();
        let contained: Vec<_> = listed_delivery
            .difference(remaining)
            .filter(|path| !ignore_redundant_changes || !changed.contains(*path))
            .cloned()
            .collect();
        let eligible: Vec<_> = changed
            .iter()
            .filter(|path| !not_in_delivery.contains(path))
            .filter(|path| {
                !ignore_redundant_changes || !delivery.contains(*path) || remaining.contains(*path)
            })
            .collect();
        let untouched = if eligible.is_empty() {
            Vec::new()
        } else {
            invalid_hand_merges(&eligible)?
        };
        // Leaving out the whole delivery is valid when every path is accounted for.
        // Reserve the no-integration refusal for an incomplete omission listing.
        let code = if !unlisted.is_empty() && changed.is_empty() && delivery.is_subset(remaining) {
            "partial_nothing_integrated"
        } else if !unlisted.is_empty() || !contained.is_empty() {
            "partial_left_out_mismatch"
        } else if !not_in_delivery.is_empty() {
            "partial_path_not_in_delivery"
        } else if !untouched.is_empty() {
            "partial_path_untouched"
        } else {
            return Ok(());
        };
        Err(Refusal::new(
            code,
            partial_listing_refusal_message(
                &unlisted,
                &not_in_delivery,
                &contained,
                &untouched,
                untouched_summary,
                preview,
            ),
        ))
    }
}

fn partial_path_preview<'a>(
    paths: impl ExactSizeIterator<Item = &'a String>,
    limit: usize,
) -> String {
    let omitted = paths.len().saturating_sub(limit);
    let mut preview = paths
        .take(limit)
        .map(|path| bounded_comparison_path(path))
        .collect::<Vec<_>>()
        .join(", ");
    if omitted != 0 {
        preview.push_str(&format!(" and {omitted} more"));
    }
    preview
}

fn partial_listing_refusal_message(
    unlisted: &[String],
    not_in_delivery: &[&String],
    contained: &[String],
    untouched: &[String],
    untouched_summary: &str,
    preview: PartialListingPreview,
) -> String {
    const PATH_LIMIT: usize = 6;
    // With many files unaccounted for, the reply's space goes to the counts and to the
    // name of the file that holds every path.
    let max_bytes = if unlisted.len() > 20 { 500 } else { 1_500 };
    let mut limit = match preview {
        PartialListingPreview::PerList => 20,
        PartialListingPreview::Shared => {
            let groups = [
                unlisted.len(),
                not_in_delivery.len(),
                contained.len(),
                untouched.len(),
            ];
            PATH_LIMIT / groups.into_iter().filter(|count| *count != 0).count()
        }
    };
    loop {
        let message = partial_listing_groups(
            unlisted,
            not_in_delivery,
            contained,
            untouched,
            untouched_summary,
            limit,
        );
        if message.len() <= max_bytes || limit <= 1 {
            return message;
        }
        limit /= 2;
    }
}

fn partial_listing_groups(
    unlisted: &[String],
    not_in_delivery: &[&String],
    contained: &[String],
    untouched: &[String],
    untouched_summary: &str,
    limit: usize,
) -> String {
    let mut message = String::from(LISTS_MISMATCH);
    if !unlisted.is_empty() {
        message.push_str(&format!(
            " Unlisted files: {} (they differ at merged_ref; add each to merged_with_changes or left_out).",
            partial_path_preview(unlisted.iter(), limit)
        ));
    }
    if !not_in_delivery.is_empty() {
        message.push_str(&format!(
            " Listed paths this delivery never changed (neither declared for it nor changed between its recorded dispatch base and delivery tip): {}; hand edits need no listing, so drop them.",
            partial_path_preview(not_in_delivery.iter().copied(), limit)
        ));
    }
    if !contained.is_empty() {
        message.push_str(&format!(
            " Listed paths whose delivered change merged_ref already contains: {}; drop them. A later edit can leave the delivered change intact. List only changes that the comparison still marks as missing or different.",
            partial_path_preview(contained.iter(), limit)
        ));
    }
    if !untouched.is_empty() {
        message.push_str(&format!(
            " {untouched_summary}: {}; use left_out for them.",
            partial_path_preview(untouched.iter(), limit)
        ));
    }
    message
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settle_partial_refusal_lists_each_path_under_twenty() {
        let paths = |prefix| {
            (0..8)
                .map(|index| format!("{prefix}-{index}.txt"))
                .collect::<Vec<_>>()
        };
        let unlisted = paths("add");
        let not_in_delivery = paths("unrelated");
        let contained = paths("contained");
        let untouched = paths("untouched");
        let message = partial_listing_refusal_message(
            &unlisted,
            &not_in_delivery.iter().collect::<Vec<_>>(),
            &contained,
            &untouched,
            "untouched paths",
            PartialListingPreview::PerList,
        );
        assert_eq!(message.matches(".txt").count(), 32, "{message}");
        for prefix in ["add", "unrelated", "contained", "untouched"] {
            assert!(message.contains(&format!("{prefix}-7.txt")), "{message}");
        }
    }
}
