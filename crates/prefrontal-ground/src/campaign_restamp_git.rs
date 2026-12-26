use super::partial_integration::{
    changed_comparison, partial_entry_matches, PartialListingPreview,
};
use super::*;
use prefrontal_core::work_graph::store::WorkGraphStoreError;
use prefrontal_core_store::{
    CampaignRestampDelivery, CampaignRestampPaths, CampaignRestampVerification,
    CampaignRestampVerified,
};

fn refused(condition: impl std::fmt::Display) -> WorkGraphStoreError {
    WorkGraphStoreError(format!("Campaign restamp refused: {condition}"))
}

pub fn verify_campaign_restamp(
    context: &CampaignRestampVerification,
    campaign_id: &str,
    merged_ref: &str,
    paths_to_record: &CampaignRestampPaths,
    comparison: Option<&str>,
) -> Result<CampaignRestampVerified, WorkGraphStoreError> {
    let repo = &context.repo_path;
    let integration = campaign_branch(repo, context.integration_ref.as_deref())
        .and_then(|branch| resolve_campaign_integration_branch(repo, &branch));
    let (source_tip, upstream) = match integration {
        Ok(branch) => (Some(branch.sha), branch.upstream),
        Err(error)
            if error.code == "integration_ref_not_found" && context.integration_ref.is_some() =>
        {
            (
                last_settled_tip(repo, &context.deliveries),
                CampaignUpstreamStatus::NoUpstream,
            )
        }
        Err(error) => {
            return Err(refused(format!(
                "integration branch unavailable: {}",
                error.message
            )))
        }
    };
    let resolved = repository_ref_sha(repo, merged_ref)
        .map_err(|error| refused(format!("merged_ref does not resolve to a commit: {error}")))?;
    let (target, target_tip) = match upstream {
        CampaignUpstreamStatus::Tracked(upstream) => (upstream.reference, upstream.sha),
        CampaignUpstreamStatus::MissingLocally { reference } => {
            return Err(refused(format!(
                "integration target {reference} is missing locally"
            )));
        }
        CampaignUpstreamStatus::NoUpstream => {
            let target = campaign_branch(repo, None).map_err(|error| refused(error.message))?;
            let tip = campaign_branch_tip(repo, &target).map_err(|error| refused(error.message))?;
            (target, tip)
        }
    };
    if !is_ancestor(repo, &resolved, &target_tip).map_err(|error| refused(error.message))? {
        return Err(refused(format!(
            "merged_ref {resolved} is not on integration target {target}"
        )));
    }
    let CampaignComparison {
        deliveries,
        differences: ContentDifferences { differing, missing },
        source_key,
    } = match &source_tip {
        Some(tip) => compare_campaign_tip(repo, tip, &resolved, &context.deliveries)?,
        None => compare_slice_tips(
            repo,
            &resolved,
            &context.deliveries,
            context
                .integration_ref
                .as_deref()
                .expect("missing recorded branch"),
        )?,
    };
    let compared = ComparedDelivery::campaign(
        &source_key,
        &resolved,
        missing.iter().cloned().collect(),
        differing.difference(&missing).cloned().collect(),
    );
    let accepted;
    let paths_to_record = match comparison {
        None => paths_to_record,
        Some(id) if compared.id(campaign_id) == id => {
            let (left_out, merged_with_changes) = compared.clone().into_lists();
            accepted = CampaignRestampPaths {
                merged_with_changes: Some(merged_with_changes),
                left_out: Some(left_out),
            };
            &accepted
        }
        Some(id) => {
            let report = save_comparison(campaign_id, &compared)?;
            let refusal = changed_comparison(id, compared, None, &report);
            return Err(refused(refusal.message_for_item(campaign_id)));
        }
    };
    let listing = PartialIntegrationPaths {
        left_out: paths_to_record.left_out.as_deref().unwrap_or_default(),
        merged_with_changes: paths_to_record
            .merged_with_changes
            .as_deref()
            .unwrap_or_default(),
        declared_delivery_paths: None,
    };
    if listing.left_out.is_empty()
        && listing.merged_with_changes.is_empty()
        && !differing.is_empty()
    {
        let source = source_tip.as_ref().map_or_else(
            || "the recorded slice deliveries".to_owned(),
            |tip| format!("integration tip {tip}"),
        );
        let condition = format!("content differs between {source} and merged_ref {resolved}");
        if compared.lists_fit_inline() {
            return Err(refused(format!(
                "{condition} {} If the campaign landed with changes, restamp again with these paths and notes.{}",
                differing_summary(&differing, &missing),
                compared.closing_line(campaign_id),
            )));
        }
        return Err(refused(long_refusal(
            &format!("{condition}."),
            campaign_id,
            &compared,
        )?));
    }

    let mut slice_paths = BTreeMap::new();
    if paths_to_record.left_out.is_some() || paths_to_record.merged_with_changes.is_some() {
        let mut delivered = BTreeSet::new();
        for (id, effective) in deliveries {
            let share = |entries: &Option<Vec<String>>| {
                entries.as_ref().map(|entries| {
                    entries
                        .iter()
                        .filter(|entry| {
                            effective
                                .iter()
                                .any(|path| partial_entry_matches(entry, path))
                        })
                        .cloned()
                        .collect()
                })
            };
            slice_paths.insert(
                id,
                CampaignRestampPaths {
                    merged_with_changes: share(&paths_to_record.merged_with_changes),
                    left_out: share(&paths_to_record.left_out),
                },
            );
            delivered.extend(effective);
        }
        if !listing.left_out.is_empty() || !listing.merged_with_changes.is_empty() {
            listing
                .verify_listing(
                    &delivered,
                    &delivered,
                    &differing,
                    |eligible| {
                        // A file missing at the shipping commit can only have been left out.
                        let paths = eligible
                            .iter()
                            .map(|path| (**path).clone())
                            .collect::<Vec<_>>();
                        let merged_tree = tree_entries_for_paths(repo, &resolved, &paths)?;
                        Ok(paths
                            .into_iter()
                            .filter(|path| !merged_tree.contains_key(path))
                            .collect())
                    },
                    "merged_with_changes paths are missing at merged_ref",
                    PartialListingPreview::Shared,
                    false,
                )
                .map_err(|error| {
                    if !compared.lists_fit_inline() {
                        return match long_refusal(&error.message, campaign_id, &compared) {
                            Ok(message) => refused(message),
                            Err(error) => error,
                        };
                    }
                    let unlisted: BTreeSet<_> = differing
                        .iter()
                        .filter(|path| {
                            !listing
                                .left_out
                                .iter()
                                .any(|entry| partial_entry_matches(entry, path))
                                && !listing.merged_with_changes.contains(path)
                        })
                        .cloned()
                        .collect();
                    if unlisted.is_empty() {
                        refused(error.message)
                    } else {
                        refused(format!(
                            "{} Remaining content differs {}{}",
                            error.message,
                            differing_summary(&unlisted, &missing),
                            compared.closing_line(campaign_id),
                        ))
                    }
                })?;
        }
    }
    Ok(CampaignRestampVerified {
        merged_ref: resolved,
        slice_paths,
    })
}

fn last_settled_tip(repo: &str, deliveries: &[CampaignRestampDelivery]) -> Option<String> {
    // Use the original merge commits, not the corrected refs from a previous restamp.
    let commits: BTreeSet<_> = deliveries
        .iter()
        .map(|delivery| delivery.settled_ref.as_str())
        .collect();
    if commits.is_empty() || !commits.iter().all(|commit| is_full_sha(commit)) {
        return None;
    }
    // Git removes every commit that is an ancestor of another input. One result
    // means that commit contains all of the other slices' recorded landings.
    let mut args = vec!["merge-base", "--independent"];
    args.extend(commits);
    let output = git_raw(repo, &args).ok()?;
    let tip = std::str::from_utf8(&output.stdout).ok()?.trim();
    (output.status.success() && is_full_sha(tip)).then(|| tip.to_owned())
}

fn delivered_paths(
    repo: &str,
    delivery: &CampaignRestampDelivery,
) -> Result<Vec<String>, WorkGraphStoreError> {
    // A frozen declaration survives squashing and object pruning. Older
    // deliveries without a declaration need their Git diff.
    match &delivery.declared_paths {
        Some(paths) => Ok(paths.clone()),
        None => match (&delivery.base, &delivery.tip) {
            (Some(base), Some(tip)) => changed_paths(repo, base, tip).map_err(|error| {
                refused(format!(
                    "delivered paths unavailable for {}: {}",
                    delivery.item_id, error.message
                ))
            }),
            _ => Err(refused(format!(
                "delivered paths unavailable for {}",
                delivery.item_id
            ))),
        },
    }
}

fn safe_paths(mut paths: Vec<String>) -> Result<Vec<String>, WorkGraphStoreError> {
    paths.retain(|path| !crate::internal_docs::is_carried_path(path));
    if let Some(path) = paths.iter().find(|path| !is_safe_relative_path(path)) {
        return Err(refused(format!("invalid delivered path {path:?}")));
    }
    Ok(paths)
}

struct CampaignComparison {
    deliveries: Vec<(String, BTreeSet<String>)>,
    differences: ContentDifferences,
    source_key: String,
}

fn compare_campaign_tip(
    repo: &str,
    tip: &str,
    merged: &str,
    deliveries: &[CampaignRestampDelivery],
) -> Result<CampaignComparison, WorkGraphStoreError> {
    let mut paths = BTreeSet::new();
    let mut slices = Vec::new();
    for delivery in deliveries {
        let delivered = safe_paths(delivered_paths(repo, delivery)?)?;
        paths.extend(delivered.iter().cloned());
        slices.push((delivery.item_id.clone(), delivered));
    }
    let paths = paths.into_iter().collect::<Vec<_>>();
    let differences = compare_content(repo, tip, merged, &paths)?;
    Ok(CampaignComparison {
        deliveries: slices
            .into_iter()
            .map(|(id, paths)| (id, compared_slice_paths(paths, &differences.differing)))
            .collect(),
        differences,
        source_key: tip.to_owned(),
    })
}

fn compare_slice_tips(
    repo: &str,
    merged: &str,
    deliveries: &[CampaignRestampDelivery],
    reference: &str,
) -> Result<CampaignComparison, WorkGraphStoreError> {
    let mut differences = ContentDifferences::default();
    let mut unreadable = Vec::new();
    let mut slices = Vec::new();
    let mut sources = BTreeMap::new();
    for delivery in deliveries {
        let tip = delivery
            .tip
            .as_deref()
            .and_then(|tip| resolve_commit_ref(repo, tip, "delivery tip").ok());
        let (Some(tip), Ok(paths)) = (tip, delivered_paths(repo, delivery)) else {
            unreadable.push(delivery.item_id.as_str());
            continue;
        };
        let paths = safe_paths(paths)?;
        let Ok(slice) = compare_content(repo, &tip, merged, &paths) else {
            unreadable.push(delivery.item_id.as_str());
            continue;
        };
        sources.insert(&delivery.item_id, tip);
        differences
            .differing
            .extend(slice.differing.iter().cloned());
        differences.missing.extend(slice.missing);
        slices.push((delivery.item_id.clone(), paths, slice.differing));
    }
    if !unreadable.is_empty() {
        let ids = unreadable.join(", ");
        return Err(refused(format!("the integration branch {reference} no longer exists, and the deliveries of {ids} can't be read any more. Restamp these slices one by one, with notes and left_out or unintegrated: true.")));
    }
    Ok(CampaignComparison {
        deliveries: slices
            .into_iter()
            .map(|(id, paths, local_differences)| {
                let mut effective = compared_slice_paths(paths, &local_differences);
                // A shared path can differ from one delivery but match another.
                effective.retain(|path| {
                    !differences.differing.contains(path) || local_differences.contains(path)
                });
                (id, effective)
            })
            .collect(),
        differences,
        source_key: serde_json::to_string(&sources).expect("slice ids and tips serialize as JSON"),
    })
}

#[derive(Default)]
struct ContentDifferences {
    differing: BTreeSet<String>,
    missing: BTreeSet<String>,
}

fn compare_content(
    repo: &str,
    tip: &str,
    merged: &str,
    paths: &[String],
) -> Result<ContentDifferences, WorkGraphStoreError> {
    let mut differences = ContentDifferences::default();
    // Literal pathspecs compare the exact delivered names, including deletions,
    // mode changes and names containing Git pathspec metacharacters.
    for batch in git_argument_batches(paths) {
        let mut args = vec![
            "--literal-pathspecs",
            "diff",
            "--name-status",
            "--no-renames",
            "-z",
            tip,
            merged,
            "--",
        ];
        args.extend(batch.iter().map(String::as_str));
        let output = git_raw(repo, &args).map_err(|error| refused(error.message))?;
        if !output.status.success() {
            return Err(refused(format!(
                "content comparison failed: {}",
                git_failure(&output)
            )));
        }
        let mut fields = output.stdout.split(|byte| *byte == 0);
        while let Some(status) = fields.next().filter(|field| !field.is_empty()) {
            let path = fields
                .next()
                .ok_or_else(|| refused("invalid content comparison output"))?;
            let path = String::from_utf8_lossy(path).into_owned();
            if status == b"D" {
                differences.missing.insert(path.clone());
            }
            differences.differing.insert(path);
        }
    }
    Ok(differences)
}

/// Write both complete lists where a refusal can point to them.
fn save_comparison(
    campaign_id: &str,
    compared: &ComparedDelivery,
) -> Result<PathBuf, WorkGraphStoreError> {
    integration_comparison::save_comparison_file(
        &format!("{campaign_id}-{}", compared.id(campaign_id)),
        &serde_json::json!({ "campaign": campaign_id, "detail": compared.detail() }),
    )
    .map_err(|error| refused(error.message))
}

fn long_refusal(
    message: &str,
    campaign_id: &str,
    compared: &ComparedDelivery,
) -> Result<String, WorkGraphStoreError> {
    let report = save_comparison(campaign_id, compared)?;
    let summary = compared.bounded_summary(message, "at merged_ref", None, &report);
    Ok(format!(
        "{message} {summary}{}",
        compared.closing_line(campaign_id)
    ))
}

fn differing_summary(differing: &BTreeSet<String>, missing: &BTreeSet<String>) -> String {
    let (left_out, changed): (Vec<_>, Vec<_>) =
        differing.iter().partition(|path| missing.contains(*path));
    let changed = serde_json::to_string(&changed).expect("paths serialize as JSON");
    let left_out = serde_json::to_string(&left_out).expect("paths serialize as JSON");
    format!(
        "in {} paths. Changed at the merged ref (merged_with_changes): {changed}. Missing at the merged ref (left_out): {left_out}.",
        differing.len()
    )
}

fn compared_slice_paths(paths: Vec<String>, differing: &BTreeSet<String>) -> BTreeSet<String> {
    let mut effective = BTreeSet::new();
    for path in paths {
        // The literal Git comparison can report descendants of a declared directory.
        let prefix = format!("{}/", path.trim_end_matches('/'));
        let descendants: Vec<_> = differing
            .range(prefix.clone()..)
            .take_while(|candidate| candidate.starts_with(&prefix))
            .cloned()
            .collect();
        if descendants.is_empty() || differing.contains(&path) {
            effective.insert(path);
        }
        effective.extend(descendants);
    }
    effective
}
