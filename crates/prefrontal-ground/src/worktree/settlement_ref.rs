use std::collections::BTreeSet;

use super::integration_comparison::{
    comparison_path_preview, integration_comparison_report, integration_comparison_summary,
    not_merged_message, ComparisonPreview,
};
use super::partial_integration::{AncestorPathChanges, LINE_SEARCH_CUT_OFF, NO_RESTAMP_LISTS};
use super::{
    comparison_path_summary, delivery_integrated_in, delivery_tree_remaining, git_raw, is_ancestor,
    is_full_sha, optional_commit, quote_shell_argument, resolve_commit_ref, DeliveryPathFacts,
    GitEffectGuidance, GitEffectPolicy, Refusal, VerifyAndApplyGitEffectInput,
    COMPARISON_PATH_PREVIEW_LIMIT,
};

pub(super) struct MergedRefRead {
    pub(super) commit: String,
    pub(super) full_ref: Option<String>,
}

impl MergedRefRead {
    /// Distinguish a missing delivery tip from a landed delivery whose paths need review.
    pub(super) fn content_not_integrated(
        &self,
        input: &VerifyAndApplyGitEffectInput<'_>,
        tip_sha: &str,
        facts: &DeliveryPathFacts,
        remaining: &BTreeSet<String>,
        guidance: GitEffectGuidance,
    ) -> Result<Refusal, Refusal> {
        let repo_path = input.repo_path;
        let requested = input.merged_ref;
        let restamp = guidance != GitEffectGuidance::Settle;
        let remaining = facts.partial_paths(remaining);
        let compared = facts.compared(repo_path, tip_sha, &self.commit, &remaining, guidance);
        if !is_ancestor(repo_path, tip_sha, &self.commit)? {
            // A settle that finds nothing merged keeps asking for the merge.
            let compared = compared.filter(|compared| compared.offers_id());
            let long = compared
                .as_ref()
                .is_some_and(|compared| !compared.lists_fit_inline());
            let detail = compared.as_ref().map(|compared| compared.detail());
            let reason = self.describe_missing_delivery_tip(repo_path, requested, tip_sha);
            let (report, report_path) = integration_comparison_report(
                repo_path,
                tip_sha,
                &self.commit,
                &self.commit,
                facts,
                &remaining,
                detail.as_ref(),
            )?;
            let preview = if long {
                ComparisonPreview::Counts
            } else {
                ComparisonPreview::Paths
            };
            let comparison = integration_comparison_summary(&report, &report_path, preview);
            let mut message = if restamp {
                format!("{reason} {comparison}")
            } else {
                not_merged_message(&reason, &comparison)
            };
            match &compared {
                Some(compared) => message.push_str(&compared.after_comparison(None)),
                None if restamp => message.push_str(NO_RESTAMP_LISTS),
                None => {}
            }
            let mut refusal = Refusal::new("not_integrated", message);
            refusal.comparison = compared;
            return Ok(refusal);
        }

        let changes = AncestorPathChanges::read(repo_path, tip_sha, &self.commit, facts)?;
        let detail = serde_json::json!({
            "missing_at_merged_ref": changes.missing_at_merged_ref,
            "changed_at_landing": changes.changed_at_landing,
            "changed_later": changes.changed_later,
            "reverted_to_base": changes.reverted_to_base,
            "retry": compared.as_ref().map(|compared| compared.fields()),
        });
        let (report, report_path) = integration_comparison_report(
            repo_path,
            tip_sha,
            &self.commit,
            &self.commit,
            facts,
            &remaining,
            Some(&detail),
        )?;
        let comparison =
            integration_comparison_summary(&report, &report_path, ComparisonPreview::Counts);
        let read = self.describe(repo_path, requested);
        let mut message = format!(
            "{read}. It holds the delivery tip, but the files below need review.\n{comparison}"
        );
        let long = compared
            .as_ref()
            .is_some_and(|compared| !compared.lists_fit_inline());
        for (paths, label) in [
            (
                &changes.missing_at_merged_ref,
                "Missing at the original path",
            ),
            (&changes.changed_at_landing, "Changed during the merge"),
            (&changes.changed_later, "Edited after the merge"),
            (
                &changes.reverted_to_base,
                "Reverted to the starting version",
            ),
        ] {
            if long && !paths.is_empty() {
                message.push_str(&format!("\n{label}: {}", paths.len()));
            } else if !paths.is_empty() {
                let preview = comparison_path_preview(paths.iter().map(|original| {
                    let current = facts.merge_path(original);
                    (current, (current != original).then_some(original.as_str()))
                }));
                message.push_str(&format!("\n{label}: {preview}"));
            }
        }
        match &compared {
            None if restamp => message.push_str("\nRestamp with the full commit hash that contains the accepted result. To change the accepted paths, compare the original delivery instead."),
            None => {}
            Some(compared) if restamp || long => {
                message.push_str(&compared.after_comparison(None));
            }
            Some(compared) => {
                let count = compared.len();
                if count <= COMPARISON_PATH_PREVIEW_LIMIT {
                    message.push_str(&format!("\nTo accept this result, retry with the same merged_ref, notes explaining the differences and these fields: {}", compared.fields()));
                } else {
                    message.push_str(&format!("\nTo accept this result, copy the fields from detail.retry ({count}) in the comparison file above. Keep merged_ref and add notes explaining the differences."));
                }
            }
        }
        let mut refusal = Refusal::new("not_integrated", message);
        refusal.detail = Some(detail);
        refusal.comparison = compared;
        Ok(refusal)
    }

    pub(super) fn describe(&self, repo_path: &str, requested: &str) -> String {
        let repository = prefrontal_core::stored_path::resolve_stored_path(repo_path);
        let commit = &self.commit;
        // Name exactly what was read, so a caller who just moved the branch can
        // see at once whether settle saw the old or the new tip.
        match &self.full_ref {
            Some(reference) => format!(
                "merged_ref `{requested}` resolved to `{reference}` at {commit} in repository {}",
                repository.display(),
            ),
            None => format!(
                "merged_ref `{requested}` resolved directly to commit {commit} in repository {}",
                repository.display(),
            ),
        }
    }

    /// Complete a refusal about the delivery's paths: name the commit that was compared,
    /// so the caller can tell a branch read at an older tip from work that really is not
    /// on the branch, and the file that holds the whole comparison.
    pub(super) fn explain_path_refusal(
        &self,
        input: &VerifyAndApplyGitEffectInput<'_>,
        tip_sha: &str,
        facts: &DeliveryPathFacts,
        mut refusal: Refusal,
    ) -> Result<Refusal, Refusal> {
        let save_report = |compared: Option<&super::ComparedDelivery>| {
            let (remaining, detail) = match compared {
                Some(compared) => (compared.remaining(), Some(compared.detail())),
                None => (
                    facts.remaining_at_merge(
                        input.repo_path,
                        tip_sha,
                        &self.commit,
                        input.delivery_base,
                    )?,
                    None,
                ),
            };
            integration_comparison_report(
                input.repo_path,
                tip_sha,
                &self.commit,
                &self.commit,
                facts,
                &remaining,
                detail.as_ref(),
            )
            .map(|(_, path)| path)
        };
        if refusal.code == LINE_SEARCH_CUT_OFF {
            refusal.comparison = refusal.comparison.filter(|compared| compared.offers_id());
            if let Some(compared) = &refusal.comparison {
                let path = save_report(Some(compared))?;
                refusal
                    .message
                    .push_str(&compared.after_comparison(Some(&path)));
            }
            return Ok(refusal);
        }
        if !refusal.code.starts_with("partial_") {
            return Ok(refusal);
        }
        let read = self.describe_partial_read(input, tip_sha, refusal.code);
        let Some(compared) = &refusal.comparison else {
            refusal.message.push_str(&format!("\n{read}"));
            if refusal.code == "partial_left_out_mismatch" {
                let path = save_report(None)?;
                refusal
                    .message
                    .push_str(&format!("\nFull per-path comparison: {}.", path.display()));
            }
            return Ok(refusal);
        };
        let path = save_report(Some(compared))?;
        let rest = if compared.lists_fit_inline() {
            format!(
                "{}\n{read}\nFull per-path comparison: {}.",
                compared.inline_lists(),
                path.display()
            )
        } else {
            let summary = compared.bounded_summary(&refusal.message, "there", Some(&read), &path);
            format!(" {summary}")
        };
        refusal.message.push_str(&rest);
        Ok(refusal)
    }

    fn describe_partial_read(
        &self,
        input: &VerifyAndApplyGitEffectInput<'_>,
        tip_sha: &str,
        code: &str,
    ) -> String {
        let repo_path = input.repo_path;
        let requested = input.merged_ref;
        // Ancestry explains the ref read; it is not required for partial settlement.
        // Keep the path corrections even if Git cannot answer the ancestry query.
        if input.git_effect_policy == GitEffectPolicy::Partial
            && matches!(
                code,
                "partial_left_out_mismatch"
                    | "partial_nothing_integrated"
                    | "partial_path_not_in_delivery"
                    | "partial_path_untouched"
            )
            && matches!(is_ancestor(repo_path, tip_sha, &self.commit), Ok(false))
        {
            self.describe_missing_delivery_tip(repo_path, requested, tip_sha)
        } else {
            format!("{}.", self.describe(repo_path, requested))
        }
    }

    fn describe_missing_delivery_tip(
        &self,
        repo_path: &str,
        requested: &str,
        tip_sha: &str,
    ) -> String {
        let read = self.describe(repo_path, requested);
        format!("{read} and does not contain the delivery tip {tip_sha}.")
    }
}

/// A short branch name selects the local branch even when Git's usual ref lookup
/// would pick a same-name tag first. Read the exact branch and its SHA together.
/// Origin is never used in its place: a divergent tracking ref can only diagnose
/// why the local branch does not contain the delivery. Nothing is fetched.
pub(super) fn resolve_merged_ref(
    repo_path: &str,
    reference: &str,
    delivery_tip: Option<&str>,
    delivery_base: Option<&str>,
    campaign_branch: Option<&str>,
    guidance: GitEffectGuidance,
) -> Result<MergedRefRead, Refusal> {
    crate::git_input::refuse_option(reference, "merged ref")
        .map_err(|error| Refusal::new("option_ref_refused", error))?;
    let branch_ref = if reference.starts_with("refs/heads/") {
        Some(reference.to_owned())
    } else if reference.starts_with("refs/") || reference == "HEAD" || is_full_sha(reference) {
        None
    } else {
        Some(format!("refs/heads/{reference}"))
    };
    if let Some(full_ref) = branch_ref {
        let output = git_raw(
            repo_path,
            &["show-ref", "--verify", "--hash", "--", &full_ref],
        )?;
        let local = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        if output.status.success() && is_full_sha(&local) {
            let name = full_ref.strip_prefix("refs/heads/").unwrap_or(&full_ref);
            check_origin_tracking_ref(
                repo_path,
                name,
                &local,
                delivery_tip,
                delivery_base,
                campaign_branch,
                guidance,
            )?;
            return Ok(MergedRefRead {
                commit: local,
                full_ref: Some(full_ref),
            });
        }
    }
    let full_ref = if is_full_sha(reference) {
        None
    } else {
        let output = git_raw(
            repo_path,
            &[
                "rev-parse",
                "--verify",
                "--quiet",
                "--symbolic-full-name",
                "--end-of-options",
                reference,
            ],
        )?;
        let name = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        (output.status.success() && !name.is_empty()).then_some(name)
    };
    let commit = resolve_commit_ref(
        repo_path,
        full_ref.as_deref().unwrap_or(reference),
        "merged ref",
    )?;
    Ok(MergedRefRead { commit, full_ref })
}

fn check_origin_tracking_ref(
    repo_path: &str,
    name: &str,
    local: &str,
    delivery_tip: Option<&str>,
    delivery_base: Option<&str>,
    campaign_branch: Option<&str>,
    guidance: GitEffectGuidance,
) -> Result<(), Refusal> {
    let Some(remote) = optional_commit(repo_path, &format!("refs/remotes/origin/{name}"))? else {
        return Ok(());
    };
    if remote == local {
        return Ok(());
    }
    if let Some(tip) = delivery_tip {
        if is_ancestor(repo_path, tip, local)? {
            return Ok(());
        }
    }
    let mut differing_paths = BTreeSet::new();
    let (local_containment, remote_containment) = match delivery_tip {
        Some(tip) => {
            let mut describe = |candidate: &str| {
                let containment = delivery_integrated_in(repo_path, tip, candidate, delivery_base);
                if !matches!(containment, Ok(true)) {
                    if let Ok((_, paths)) =
                        delivery_tree_remaining(repo_path, tip, candidate, delivery_base)
                    {
                        differing_paths.extend(paths);
                    }
                }
                // Nested refusals can repeat path lists and remedies for each ref.
                // Keep only their codes here and share one delivery-path preview.
                match containment {
                    Ok(true) => "contains the delivery".to_string(),
                    Ok(false) => "does not contain the delivery".to_string(),
                    Err(refusal) => format!("containment unproven ({})", refusal.code),
                }
            };
            (describe(local), describe(&remote))
        }
        None => (
            "delivery tip unknown".to_string(),
            "delivery tip unknown".to_string(),
        ),
    };
    let differing = if differing_paths.is_empty() {
        "No differing delivery paths determined.".to_string()
    } else {
        format!(
            "Known delivery files still differing at either ref: {}",
            comparison_path_summary(differing_paths.iter().map(String::as_str))
        )
    };
    let repository = prefrontal_core::stored_path::resolve_stored_path(repo_path);
    let repository = repository.to_string_lossy();
    let remedy = if let Some(branch) = campaign_branch {
        let git_repository = prefrontal_process::git_path_str(&repository);
        let update = if remote_containment == "contains the delivery"
            && is_ancestor(repo_path, local, &remote)?
        {
            format!(
                "with `git -C {} branch -f {} {}`",
                quote_shell_argument(&git_repository),
                quote_shell_argument(name),
                quote_shell_argument(&format!("origin/{name}")),
            )
        } else {
            format!(
                "by fetching origin/{name} (`git -C {} fetch origin {}`) and merging it into {name}, ensuring the branch contains the delivery",
                quote_shell_argument(&git_repository),
                quote_shell_argument(name),
            )
        };
        format!(
            "Bring the local branch level with origin/{name} {update}, then settle again with merged_ref=\"{branch}\"."
        )
    } else if guidance != GitEffectGuidance::Settle {
        "Restamp with the full commit hash that carries the delivery, not the ambiguous branch name.".into()
    } else {
        format!("Pass the full SHA of the commit that carries the delivery, or bring the local branch level with origin/{name}, then settle again.")
    };
    Err(Refusal::new(
        "merged_ref_local_remote_differ",
        format!(
            "merged_ref `{name}` is ambiguous in repository {repository}: local {name} {} ({local_containment}); origin/{name} {} ({remote_containment}). Nothing was fetched or recorded.\n{differing}\n{remedy}",
            &local[..12],
            &remote[..12],
        ),
    ))
}

/// Why a settle or restamp refused a merged ref that its expected branch doesn't
/// contain. A campaign slice is held to its campaign's integration branch, so its
/// message points a squash onto another branch at the campaign-wide restamp.
pub(super) fn not_integrated_message(
    repo_path: &str,
    integration_ref: Option<&str>,
    merged_ref: &str,
    merged: &str,
    guidance: GitEffectGuidance,
) -> Result<String, super::Refusal> {
    Ok(if let Some(branch) = integration_ref {
        format!("merged_ref is not on this campaign's integration branch `{branch}`, and a campaign slice settles or restamps only to a commit on that branch. If the campaign shipped as one squashed commit on another branch, restamp the whole campaign instead: work(action=\"restamp\", id=<campaign id>, merged_ref=<that commit>, notes=...), naming paths changed while landing in merged_with_changes and paths that did not ship in left_out. If a settled slice was ported by hand onto another branch, restamp that slice alone with unintegrated=true and name the commit that holds the port in notes.")
    } else {
        let on_non_worker_branch = super::on_non_worker_branch(repo_path, merged)?;
        if guidance != GitEffectGuidance::Settle {
            "Restamp with a commit on the branch that received the delivery. If it was pushed elsewhere, fetch that branch first.".into()
        } else if on_non_worker_branch {
            format!("merged_ref is not integrated. Merge the delivery, then settle with that merge's commit or the branch that holds it. {}", super::NOT_MERGED_HINT)
        } else {
            // A commit that only a worker's task branch holds is usually a push the
            // checkout has not fetched yet, not an unmerged delivery.
            format!(
            "merged_ref `{}` is on no branch this checkout knows except worker task branches. If you pushed it, fetch the branch it landed on (`git fetch origin <branch>`) and settle with `origin/<branch>`. If it is not merged yet, merge the delivery and settle with that merge's commit or the branch that holds it. {}",
            merged_ref.trim(),
            super::NOT_MERGED_HINT
        )
        }
    })
}
