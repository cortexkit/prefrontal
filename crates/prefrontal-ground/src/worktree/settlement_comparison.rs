//! Accepting a large settlement comparison by a short id instead of its two path lists.
//!
//! The id is a digest of the item, the compared commits and both complete lists.
//! Nothing is stored: a retry recomputes the comparison, so the id stops matching as
//! soon as the item, the commit behind merged_ref or a compared file differs.

use sha2::{Digest, Sha256};

use super::*;
use crate::worktree::integration_comparison::{
    bounded_comparison_path, integration_comparison_report,
};
use crate::worktree::settlement_ref::resolve_merged_ref;

/// A refusal repeats its text for programs, so half of the reply's 4 KB is text.
const REFUSAL_TEXT_BYTES: usize = 1_900;
/// Longer lists are written only to the comparison file.
const INLINE_LISTS_BYTES: usize = 1_600;

pub(in crate::worktree) const LISTS_MISMATCH: &str =
    "left_out and merged_with_changes don't match merged_ref.";

/// The complete difference between a delivery and the commit behind merged_ref.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComparedDelivery {
    delivery_tip: String,
    delivery_base: String,
    merged_commit: String,
    lists: PartialPathClassification,
    restamp: bool,
    /// False when settle finds no delivered file unchanged at merged_ref. Nothing then
    /// shows that the delivery was merged, so accepting it must stay a deliberate list.
    offers_id: bool,
}

impl ComparedDelivery {
    /// `remaining` holds the uncontained paths under their names at the merged commit.
    pub(in crate::worktree) fn read(
        repo_path: &str,
        facts: &DeliveryPathFacts,
        tip: &str,
        merged: &str,
        remaining: &BTreeSet<String>,
        restamp: bool,
    ) -> Result<Self, Refusal> {
        let lists = if remaining.is_empty() {
            PartialPathClassification::default()
        } else {
            PartialPathClassification::read(repo_path, &facts.base, merged, remaining)?
        };
        let some_unchanged = !facts
            .partial_paths(&facts.paths.delivery)
            .is_subset(remaining);
        Ok(Self {
            delivery_tip: tip.to_owned(),
            delivery_base: facts.base.clone(),
            merged_commit: merged.to_owned(),
            lists,
            restamp,
            offers_id: restamp || some_unchanged,
        })
    }

    /// The comparison a campaign-wide restamp makes between two commits.
    pub(in crate::worktree) fn campaign(
        integration_tip: &str,
        merged: &str,
        left_out: Vec<String>,
        merged_with_changes: Vec<String>,
    ) -> Self {
        Self {
            delivery_tip: integration_tip.to_owned(),
            delivery_base: String::new(),
            merged_commit: merged.to_owned(),
            lists: PartialPathClassification {
                left_out,
                merged_with_changes,
            },
            restamp: true,
            offers_id: true,
        }
    }

    pub(in crate::worktree) fn id(&self, item_id: &str) -> String {
        let mut digest = Sha256::new();
        let mut field = |value: &str| {
            digest.update((value.len() as u64).to_be_bytes());
            digest.update(value.as_bytes());
        };
        for value in [
            item_id,
            &self.delivery_tip,
            &self.delivery_base,
            &self.merged_commit,
        ] {
            field(value);
        }
        for paths in [&self.lists.left_out, &self.lists.merged_with_changes] {
            field(&paths.len().to_string());
            for path in paths {
                field(path);
            }
        }
        let digest = format!("{:x}", digest.finalize());
        format!("cmp_{}", &digest[..16])
    }

    pub(in crate::worktree) fn left_out(&self) -> &[String] {
        &self.lists.left_out
    }

    pub(in crate::worktree) fn into_lists(self) -> (Vec<String>, Vec<String>) {
        (self.lists.left_out, self.lists.merged_with_changes)
    }

    pub(in crate::worktree) fn len(&self) -> usize {
        self.lists.left_out.len() + self.lists.merged_with_changes.len()
    }

    pub(in crate::worktree) fn remaining(&self) -> BTreeSet<String> {
        self.lists
            .left_out
            .iter()
            .chain(&self.lists.merged_with_changes)
            .cloned()
            .collect()
    }

    pub(in crate::worktree) fn offers_id(&self) -> bool {
        self.offers_id
    }

    pub(in crate::worktree) fn fields(&self) -> serde_json::Value {
        self.lists.path_fields(self.restamp).into()
    }

    /// Stored in the comparison file, where both lists are always complete.
    pub(in crate::worktree) fn detail(&self) -> serde_json::Value {
        serde_json::json!({ "retry": self.fields() })
    }

    pub(in crate::worktree) fn lists_fit_inline(&self) -> bool {
        self.fields().to_string().len() <= INLINE_LISTS_BYTES
    }

    /// Both complete lists as fields the caller can paste into the retry.
    pub(in crate::worktree) fn inline_lists(&self) -> String {
        if self.restamp {
            self.lists.restamp_retry_hint()
        } else {
            self.lists.settle_retry_hint()
        }
    }

    pub(in crate::worktree) fn counts(&self, place: &str) -> String {
        let count = |count: usize, one: &str, many: &str| {
            format!("{count} {}", if count == 1 { one } else { many })
        };
        format!(
            "{} {place}: {} (merged_with_changes) and {} (left_out).",
            count(
                self.len(),
                "delivered file differs",
                "delivered files differ"
            ),
            count(
                self.lists.merged_with_changes.len(),
                "is changed",
                "are changed"
            ),
            count(
                self.lists.left_out.len(),
                "is missing or still at the delivery's base version",
                "are missing or still at the delivery's base version"
            ),
        )
    }

    /// The folders that hold the most differing files and a few of the files, in at most
    /// `budget` bytes. One of each is always named.
    pub(in crate::worktree) fn overview(&self, budget: usize) -> String {
        const FOLDERS: usize = 5;
        const EXAMPLES: usize = 5;
        // Omissions are fewer and matter more, so the examples start with them.
        let paths = || {
            self.lists
                .left_out
                .iter()
                .chain(&self.lists.merged_with_changes)
        };
        let mut folders = BTreeMap::<&str, usize>::new();
        for path in paths() {
            let folder = path
                .rfind('/')
                .map_or("(top level)", |slash| &path[..=slash]);
            *folders.entry(folder).or_default() += 1;
        }
        let mut folders: Vec<_> = folders.into_iter().collect();
        folders.sort_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(right.0)));
        let line = |label: &str, entries: Vec<String>, total: usize, budget: usize| {
            let mut line = format!("{label}: ");
            let mut shown = 0;
            for entry in entries {
                if shown > 0 {
                    if line.len() + entry.len() + 2 > budget {
                        break;
                    }
                    line.push_str(", ");
                }
                line.push_str(&entry);
                shown += 1;
            }
            if shown < total {
                line.push_str(", …");
            }
            line
        };
        let total = folders.len();
        let folder_line = line(
            "Most are in",
            folders
                .into_iter()
                .take(FOLDERS)
                .map(|(folder, count)| format!("{} ({count})", bounded_comparison_path(folder)))
                .collect(),
            total,
            budget * 2 / 3,
        );
        let example_line = line(
            "For example",
            paths()
                .take(EXAMPLES)
                .map(|path| bounded_comparison_path(path))
                .collect(),
            self.len(),
            budget.saturating_sub(folder_line.len() + 1),
        );
        format!("{folder_line}\n{example_line}")
    }

    /// Everything a reader needs after `message` when the lists are too long to show.
    pub(in crate::worktree) fn bounded_summary(
        &self,
        message: &str,
        place: &str,
        read: Option<&str>,
        report_path: &Path,
    ) -> String {
        // The closing sentence with the id is added later and takes about 170 bytes.
        const CLOSING_BYTES: usize = 180;
        let counts = self.counts(place);
        let read = read.map_or_else(String::new, |read| format!("\n{read}"));
        let file = format!(
            "\nBoth full lists are under detail.retry in {}.",
            report_path.display()
        );
        let used = message.len() + counts.len() + read.len() + file.len() + CLOSING_BYTES;
        let overview = self.overview(REFUSAL_TEXT_BYTES.saturating_sub(used).max(240));
        format!("{counts}\n{overview}{read}{file}")
    }

    /// What to add to a refusal that already describes the comparison. `report_path` is
    /// given when that description did not name the file.
    pub(in crate::worktree) fn after_comparison(&self, report_path: Option<&Path>) -> String {
        if self.restamp && self.lists_fit_inline() {
            return self.inline_lists();
        }
        let overview = if self.lists_fit_inline() {
            String::new()
        } else {
            format!("\n{}", self.overview(600))
        };
        let file = report_path.map_or_else(
            || "that comparison file".to_owned(),
            |path| path.display().to_string(),
        );
        format!(
            "\n{}{overview}\nBoth full lists are under detail.retry in {file}.",
            self.counts("at merged_ref")
        )
    }

    pub(in crate::worktree) fn closing_line(&self, item_id: &str) -> String {
        let verb = if self.restamp { "restamp" } else { "settle" };
        if self.offers_id {
            format!(
                "\nTo accept exactly these differences, {verb} again with the same merged_ref, comparison=\"{}\", and notes that say why they're all right.",
                self.id(item_id)
            )
        } else {
            "\nNot one delivered file is unchanged at merged_ref, so there is no comparison id to accept. If the delivery was merged by hand, settle again with both lists and notes.".into()
        }
    }
}

impl Refusal {
    /// The message for the caller who works on `item_id`, with the comparison id that
    /// accepts the differences when this refusal has one.
    pub fn message_for_item(&self, item_id: &str) -> String {
        let closing = self
            .comparison
            .as_deref()
            .map(|compared| compared.closing_line(item_id))
            .unwrap_or_default();
        format!("{}{closing}", self.message)
    }

    /// The counts and the closing sentence, for a caller that replaces the message.
    pub fn comparison_for_item(&self, item_id: &str) -> Option<String> {
        let compared = self.comparison.as_deref()?;
        Some(format!(
            "\n{}{}",
            compared.counts("at merged_ref"),
            compared.closing_line(item_id)
        ))
    }
}

/// A caller's request to accept the comparison that `id` stands for.
pub struct ComparisonClaim<'a> {
    pub id: &'a str,
    pub item_id: &'a str,
    pub repo_path: &'a str,
    pub merged_ref: &'a str,
    pub campaign_branch: Option<&'a str>,
    pub delivery_tip: &'a str,
    pub delivery_base: &'a str,
    pub declared_delivery_paths: Option<&'a [String]>,
    /// Whether the settlement that follows records later edits on its own.
    pub records_later_edits: bool,
    pub restamp: bool,
}

pub struct AcceptedComparison {
    pub merged_commit: String,
    pub left_out: Vec<String>,
    pub merged_with_changes: Vec<String>,
}

/// Recompute the comparison and hand out its lists only if `claim.id` still names it.
pub fn accept_comparison(claim: &ComparisonClaim<'_>) -> Result<AcceptedComparison, Refusal> {
    let repo_path = claim.repo_path;
    let (tip, _) = delivery_containment_tip(repo_path, claim.delivery_tip)?;
    let tip = resolve_commit_ref(repo_path, &tip, "delivery tip")?;
    let base = match claim.delivery_base.trim() {
        "" => None,
        base if is_full_sha(base) => Some(base.to_owned()),
        base => optional_commit(repo_path, base)?,
    };
    let base = base.as_deref();
    let guidance = if claim.restamp {
        GitEffectGuidance::Restamp {
            preserves_anchor: false,
        }
    } else {
        GitEffectGuidance::Settle
    };
    let resolved = resolve_merged_ref(
        repo_path,
        claim.merged_ref,
        Some(&tip),
        base,
        claim.campaign_branch,
        guidance,
    )?;
    let merged = resolved.commit.clone();
    let declared = claim.declared_delivery_paths;
    let facts = DeliveryPathFacts::read(repo_path, &tip, &merged, base, declared)?;
    let comparison =
        compare_delivery_tree_with_paths(repo_path, &tip, &merged, base, Some(&facts))?;
    let mut remaining = facts.remaining(&comparison);
    if claim.records_later_edits && tip != merged && is_ancestor(repo_path, &tip, &merged)? {
        remaining.extend(ancestral_delivery_edits(repo_path, &tip, &merged, &facts)?.1);
    }
    let remaining = facts.partial_paths(&remaining);
    let compared =
        ComparedDelivery::read(repo_path, &facts, &tip, &merged, &remaining, claim.restamp)?;
    if compared.offers_id && compared.id(claim.item_id) == claim.id {
        let (left_out, merged_with_changes) = compared.into_lists();
        return Ok(AcceptedComparison {
            merged_commit: merged,
            left_out,
            merged_with_changes,
        });
    }
    let read = format!("{}.", resolved.describe(repo_path, claim.merged_ref));
    let changed = changed_comparison_message(claim.id);
    if compared.len() == 0 {
        let retry = if claim.restamp {
            "restamp again without comparison and with empty left_out and merged_with_changes"
        } else {
            "settle again without comparison"
        };
        return Err(Refusal::new(
            COMPARISON_CHANGED,
            format!("{changed} merged_ref holds every delivered file, so {retry}.\n{read}"),
        ));
    }
    let (_, report_path) = integration_comparison_report(
        repo_path,
        &tip,
        &merged,
        &merged,
        &facts,
        &remaining,
        Some(&compared.detail()),
    )?;
    Err(changed_comparison(
        claim.id,
        compared,
        Some(&read),
        &report_path,
    ))
}

const COMPARISON_CHANGED: &str = "comparison_changed";

fn changed_comparison_message(id: &str) -> String {
    format!("comparison {id} doesn't match this item and merged_ref now, so nothing was recorded. This is the comparison as it stands:")
}

pub(in crate::worktree) fn changed_comparison(
    id: &str,
    compared: ComparedDelivery,
    read: Option<&str>,
    report_path: &Path,
) -> Refusal {
    const PLACE: &str = "at merged_ref";
    let mut message = changed_comparison_message(id);
    if compared.lists_fit_inline() {
        message.push_str(&format!(
            "\n{}{}",
            compared.counts(PLACE),
            compared.inline_lists()
        ));
        if let Some(read) = read {
            message.push_str(&format!("\n{read}"));
        }
        message.push_str(&format!(
            "\nFull per-path comparison: {}.",
            report_path.display()
        ));
    } else {
        let summary = compared.bounded_summary(&message, PLACE, read, report_path);
        message.push_str(&format!("\n{summary}"));
    }
    let mut refusal = Refusal::new(COMPARISON_CHANGED, message);
    refusal.comparison = Some(Box::new(compared));
    refusal
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comparison_id_names_one_item_two_commits_and_both_lists() {
        let compared = |tip: &str, merged: &str, left_out: &[&str], changed: &[&str]| {
            let paths = |paths: &[&str]| paths.iter().map(|path| path.to_string()).collect();
            ComparedDelivery::campaign(tip, merged, paths(left_out), paths(changed))
        };
        let original = compared("tip", "merged", &["a", "b"], &["c"]);
        let id = original.id("wi_one");
        assert_eq!(id, original.clone().id("wi_one"));
        let mut ids = BTreeSet::from([id, original.id("wi_two")]);
        for other in [
            compared("other tip", "merged", &["a", "b"], &["c"]),
            compared("tip", "other commit", &["a", "b"], &["c"]),
            compared("tip", "merged", &["a"], &["b", "c"]),
            compared("tip", "merged", &["ab"], &["c"]),
        ] {
            ids.insert(other.id("wi_one"));
        }
        assert_eq!(ids.len(), 6, "{ids:?}");
    }
}
