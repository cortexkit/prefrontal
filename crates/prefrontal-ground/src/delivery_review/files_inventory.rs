//! Files mode reads names and counts, never patches, source blobs, or file contents.
//! Keep the committed and dirty inventories separate so one unavailable probe does
//! not erase the other, or the checkout coordinates needed to recover it manually.

use super::*;
use std::time::{Duration, Instant};

/// The files view for a rebased delivery leaves out its many branch-only paths.
const REBASED_DIFF_ONLY_HINT: &str =
    "The branch-diff-only paths aren't listed. List them with paths: [\"dir/\"] or paths: [\"path/to/file\"].";

pub fn committed(range: &ReviewRange) -> Result<Vec<FileStat>, String> {
    parse_numstat(&inventory_git(
        &range.repo,
        &[
            "diff",
            "--no-ext-diff",
            "--find-renames",
            "--numstat",
            "-z",
            "--end-of-options",
            &range.range,
            "--",
        ],
    )?)
}

pub fn uncommitted(range: &ReviewRange) -> Result<Vec<(String, String)>, String> {
    if !range.live_worktree {
        return Ok(Vec::new());
    }
    parse_status(&inventory_git(
        &range.repo,
        &["status", "--porcelain=v2", "-z", "--untracked-files=all"],
    )?)
}

fn inventory_git(repo: &str, args: &[&str]) -> Result<Vec<u8>, String> {
    let mut command = Command::git();
    command
        .args(args)
        .current_dir(repo)
        .env("GIT_OPTIONAL_LOCKS", "0");
    match crate::bounded_process::run_bounded(
        command,
        Instant::now() + Duration::from_secs(2),
        8 * 1024 * 1024,
    ) {
        crate::bounded_process::BoundedOutput::Exited {
            stdout,
            success: true,
            truncated: false,
        } => Ok(stdout),
        crate::bounded_process::BoundedOutput::TimedOut => {
            Err("inventory git command exceeded 2s".into())
        }
        other => Err(format!("inventory git command unavailable: {other:?}")),
    }
}

fn parse_status(bytes: &[u8]) -> Result<Vec<(String, String)>, String> {
    let mut fields = bytes.split(|byte| *byte == 0);
    let mut entries = Vec::new();
    while let Some(field) = fields.next().filter(|field| !field.is_empty()) {
        let columns = match field[0] {
            b'1' => 9,
            b'2' => 10,
            b'u' => 11,
            b'?' => 2,
            b'!' | b'#' => continue,
            _ => return Err("unrecognized porcelain v2 inventory record".into()),
        };
        let parts = field
            .splitn(columns, |byte| *byte == b' ')
            .collect::<Vec<_>>();
        if parts.len() != columns {
            return Err("incomplete porcelain v2 inventory record".into());
        }
        let status = if field[0] == b'?' {
            "??".into()
        } else {
            String::from_utf8_lossy(parts[1]).into_owned()
        };
        let mut path = String::from_utf8_lossy(parts[columns - 1]).into_owned();
        if field[0] == b'2' {
            let from = fields.next().ok_or("missing porcelain v2 rename source")?;
            path = format!("{} => {path}", String::from_utf8_lossy(from));
        }
        entries.push((status, path));
    }
    Ok(entries)
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

pub fn recovery_commands(worktree: &TaskWorktree, range: Option<&ReviewRange>) -> (String, String) {
    let repo = range.map_or(worktree.path.as_str(), |range| range.repo.as_str());
    let revisions = range
        .map(|range| range.range.clone())
        .unwrap_or_else(|| format!("{}..HEAD", worktree.base_sha));
    (
        format!(
            "git -C {} diff --no-ext-diff --find-renames --numstat -z --end-of-options {} --",
            quote(repo),
            quote(&revisions)
        ),
        format!(
            "git -C {} status --porcelain=v2 -z --untracked-files=all",
            quote(&worktree.path)
        ),
    )
}

pub fn location(worktree: &TaskWorktree, range: Option<&ReviewRange>) -> String {
    location_for_target(worktree, range, false)
}

pub fn location_for_target(
    worktree: &TaskWorktree,
    range: Option<&ReviewRange>,
    repository_only: bool,
) -> String {
    let tip = range
        .map(|range| range.candidate.clone())
        .unwrap_or_else(|| {
            if !repository_only && Path::new(&worktree.path).exists() {
                format!(
                    "unavailable; run git -C {} rev-parse HEAD",
                    quote(&worktree.path)
                )
            } else {
                format!("unavailable ({})", super::RECLAIMED_WORKTREE)
            }
        });
    format!(
        "worktree: {}\nbranch: {}\nbase SHA: {}\ntip SHA: {tip}",
        worktree.path,
        worktree.branch,
        range.map_or(worktree.base_sha.as_str(), |range| range.base.as_str()),
    )
}

pub fn render(
    item_id: &str,
    claims: &Value,
    worktree: Option<&TaskWorktree>,
    params: &Value,
    settled: bool,
    checkout: Option<CheckoutMetadata<'_>>,
    range: Result<&ReviewRange, &str>,
    committed: Result<Vec<FileStat>, String>,
    uncommitted: Result<Vec<(String, String)>, String>,
    internal_docs_json: Option<&str>,
) -> String {
    let Some(worktree) = worktree else {
        return render_claims_only(item_id, claims, "execution has no recorded git worktree");
    };
    let repository_only = checkout.is_some_and(|checkout| checkout.repository_range.is_some());
    let mut sections = vec![location_for_target(
        worktree,
        range.as_ref().ok().copied(),
        repository_only,
    )];
    let (diff_command, status_command) = recovery_commands(worktree, range.as_ref().ok().copied());
    // A recovery command is only suggested when its repository still exists.
    // The worktree directory is gone once reclaimed, so a command inside it
    // cannot succeed; an accepted delivery ref in the repository root still can.
    let diff_alive = range
        .as_ref()
        .ok()
        .map(|range| Path::new(&range.repo).is_dir())
        .unwrap_or_else(|| !repository_only && Path::new(&worktree.path).is_dir());
    let status_alive = !repository_only && Path::new(&worktree.path).is_dir();
    let accepted = checkout.and_then(|checkout| {
        super::accepted_delivery_ref_if_present(&worktree.repo_root, checkout.background_task_id)
    });
    let accepted_command = accepted.as_deref().map(|reference| {
        format!(
            "git -C {} show --stat --end-of-options {} --",
            quote(&worktree.repo_root),
            quote(reference)
        )
    });
    let accepted_sentence = || {
        super::accepted_delivery_sentence(
            &worktree.repo_root,
            checkout.map(|checkout| checkout.background_task_id),
        )
    };
    if let Err(reason) = range {
        let mut line = format!("show partial: delivery range unavailable: {reason}");
        if super::is_reclaimed_branch_error(reason) {
            line.push_str(&format!("\n{}", accepted_sentence()));
        }
        sections.push(line);
    }
    match committed {
        Ok(stats) => {
            let range = range.expect("committed inventory requires a resolved range");
            let mut review = GitReview {
                repo: range.repo.clone(),
                base: range.base.clone(),
                candidate: range.candidate.clone(),
                base_source: range.base_source.clone(),
                tree_state: match &uncommitted {
                    Ok(paths) if paths.is_empty() => "clean".into(),
                    Ok(paths) => format!("dirty:{}", paths.len()),
                    Err(_) => "unknown (worktree inventory unavailable)".into(),
                },
                uncommitted_work: None,
                insertions: stats.iter().map(|stat| stat.insertions).sum(),
                deletions: stats.iter().map(|stat| stat.deletions).sum(),
                diff_bytes: 0,
                files: stats
                    .into_iter()
                    .map(|stat| DiffFile {
                        path: stat.path,
                        rename_from: stat.rename_from,
                        insertions: stat.insertions,
                        deletions: stat.deletions,
                        hunks: String::new(),
                        cfg_test_regions: Vec::new(),
                    })
                    .collect(),
            };
            if settled {
                settled_worktree_state(&mut review);
            }
            apply_checkout_state(&mut review, Some(worktree), checkout);
            let files = params
                .get("files")
                .and_then(Value::as_array)
                .filter(|files| !files.is_empty());
            let notices =
                select_review_files(&mut review, files, Some(worktree), internal_docs_json);
            if !notices.is_empty() {
                sections.push(format!("FILE SELECTION: {}", notices.join("; ")));
            }
            sections.push(render_files_mode(
                item_id,
                claims,
                &review,
                params.get("range").is_none() && files.is_none(),
                range.dispatch_base_is_not_ancestor,
                // A full tool reply already serves the worker's summary with its claims.
                params["delivery"] != "full" || params[TOOL_REVIEW_FALLBACK_FIELD] != true,
            ));
        }
        Err(reason) => {
            if diff_alive {
                sections.push(format!(
                    "show partial: committed files inventory unavailable: {reason}\nRun: {diff_command}"
                ));
            } else {
                let mut line =
                    format!("show partial: committed files inventory unavailable: {reason}");
                if super::is_reclaimed_branch_error(&reason) {
                    line.push_str(&format!("\n{}", accepted_sentence()));
                }
                if let Some(command) = &accepted_command {
                    line.push_str(&format!("\nRun: {command}"));
                }
                sections.push(line);
            }
        }
    }
    match uncommitted {
        Ok(paths) => {
            if !paths.is_empty() {
                sections.push(format!("UNCOMMITTED WORK IN WORKTREE: {} paths not in candidate; status only (no content read)", paths.len()));
                let rows = paths
                    .into_iter()
                    .map(|(status, path)| format!("  {status} {}", path.escape_debug()))
                    .collect::<Vec<_>>()
                    .join("\n");
                let mut bounded = String::new();
                let cut = append_bounded_lines(&mut bounded, &rows, NAMED_FILE_HEADROOM_BYTES);
                sections.push(bounded);
                if cut > 0 {
                    if status_alive {
                        sections.push(format!("show partial: {cut} uncommitted paths cut by emission budget\nRun: {status_command}"));
                    } else if let Some(command) = &accepted_command {
                        sections.push(format!("show partial: {cut} uncommitted paths cut by emission budget\nRun: {command}"));
                    } else {
                        sections.push(format!(
                            "show partial: {cut} uncommitted paths cut by emission budget"
                        ));
                    }
                }
            }
        }
        Err(reason) => {
            if status_alive {
                sections.push(format!(
                    "show partial: worktree files inventory unavailable: {reason}\nRun: {status_command}"
                ));
            } else {
                let mut line =
                    format!("show partial: worktree files inventory unavailable: {reason}");
                if super::is_reclaimed_branch_error(&reason) {
                    line.push_str(&format!("\n{}", accepted_sentence()));
                }
                if let Some(command) = &accepted_command {
                    line.push_str(&format!("\nRun: {command}"));
                }
                sections.push(line);
            }
        }
    }
    let package = sections.join("\n\n");
    // Location and the dirty rows share the transport ceiling with the committed
    // tier list. Cut whole lines and keep only the recovery commands that can
    // still succeed outside the cut: commands inside a reclaimed worktree are
    // omitted, while a surviving accepted delivery ref stays suggested.
    let mut trailer_runs: Vec<String> = Vec::new();
    if diff_alive {
        trailer_runs.push(diff_command.clone());
    }
    if status_alive {
        trailer_runs.push(status_command.clone());
    }
    if !diff_alive && !status_alive {
        if let Some(command) = &accepted_command {
            trailer_runs.push(command.clone());
        }
    }
    let trailer = if trailer_runs.is_empty() {
        "\n\nshow partial: inventory rows cut by the reply budget".to_string()
    } else {
        format!(
            "\n\nshow partial: inventory rows cut by the reply budget\n{}",
            trailer_runs
                .iter()
                .map(|command| format!("Run: {command}"))
                .collect::<Vec<_>>()
                .join("\n")
        )
    };
    let mut bounded = String::new();
    let cut = append_bounded_lines(
        &mut bounded,
        &package,
        DELIVERY_REVIEW_BYTE_BUDGET.saturating_sub(trailer.len()),
    );
    if cut > 0 {
        bounded.push_str(&trailer);
    }
    bounded
}

pub(super) fn render_files_mode(
    item_id: &str,
    claims: &Value,
    review: &GitReview,
    whole_delivery: bool,
    dispatch_base_is_not_ancestor: bool,
    include_claims_summary: bool,
) -> String {
    let diff_paths = review
        .files
        .iter()
        .map(|file| file.path.clone())
        .collect::<Vec<_>>();
    let declared_paths = crate::delivery_review::path_history::declared_paths(claims)
        .map(|declared| declared_as_in_diff(declared, &review.files));
    let path_sets =
        crate::worktree::settlement_delivery_paths(declared_paths.as_deref(), &diff_paths);
    let visible_diff: std::collections::BTreeSet<_> = diff_paths.iter().cloned().collect();
    let delivery_paths = if whole_delivery {
        path_sets.delivery.clone()
    } else {
        path_sets
            .delivery
            .intersection(&visible_diff)
            .cloned()
            .collect()
    };
    let delivery_files = review
        .files
        .iter()
        .filter(|file| delivery_paths.contains(&file.path))
        .collect::<Vec<_>>();
    let diff_only_count = path_sets.diff_only.len();
    let compact_diff_only = whole_delivery && dispatch_base_is_not_ancestor && diff_only_count > 20;
    let declaration_only = if whole_delivery {
        path_sets
            .delivery
            .difference(&visible_diff)
            .map(|path| format!("  {path}  +0/-0 (declared; not in branch diff)"))
            .collect::<Vec<_>>()
            .join("\n")
    } else {
        String::new()
    };

    let mut header = format!(
        "DELIVERY {item_id} · candidate {} · base {} ({}) · tree {}",
        short_sha(&review.candidate),
        short_sha(&review.base),
        review.base_source,
        review.tree_state,
    );
    if let Some(work) = review.uncommitted_work {
        header.push_str(&format!(
            "\nUNCOMMITTED WORK IN WORKTREE: {} files (+{}/-{}) not in candidate {} - prompt the worker to commit before judging the diff",
            work.files,
            work.insertions,
            work.deletions,
            short_sha(&review.candidate),
        ));
    }
    if let Some(stray) = stray_dirty_paths_claim(claims) {
        header.push_str(&format!(
            "\nSTRAY DIRTY PATHS: {stray} - not in declared changed_files; harvest proceeded with this caveat",
        ));
    }
    if whole_delivery {
        let declaration_only_count = path_sets.delivery.difference(&visible_diff).count();
        if diff_only_count > 0 || declaration_only_count > 0 {
            header.push_str(&format!(
                "\nDIFF/DECLARATION COVERAGE DIFFERS: {diff_only_count} branch-diff-only paths are not settled; {declaration_only_count} declared paths are not in the branch diff."
            ));
        }
    }
    if include_claims_summary {
        let summary = worker_summary(claims).unwrap_or_else(|| "absent".to_string());
        header.push_str(&format!("\nsummary: {summary}"));
    }
    let insertions: u64 = delivery_files.iter().map(|file| file.insertions).sum();
    let deletions: u64 = delivery_files.iter().map(|file| file.deletions).sum();
    header.push_str(&format!(
        "\n{} files · +{insertions}/-{deletions} · file list only (no patch read)",
        delivery_paths.len(),
    ));

    let verification = render_files_mode_tier(&delivery_files, ReviewTier::Verification);
    let boundary = render_files_mode_tier(&delivery_files, ReviewTier::TrustBoundary);
    let logic = render_files_mode_tier(&delivery_files, ReviewTier::ChangedLogic);
    let diff_only_section = (!compact_diff_only).then(|| {
        let files = review
            .files
            .iter()
            .filter(|file| path_sets.diff_only.contains(&file.path))
            .collect::<Vec<_>>();
        render_diff_only(&files, whole_delivery)
    });
    let mut sections = vec![
        ("[DELIVERY FILES]", ""),
        ("[1 VERIFICATION CODE]", verification.as_str()),
        ("[2 TRUST BOUNDARY]", boundary.as_str()),
        ("[3 CHANGED LOGIC]", logic.as_str()),
    ];
    if !declaration_only.is_empty() {
        sections.push((
            "[DECLARED DELIVERY PATHS NOT IN BRANCH DIFF]",
            declaration_only.as_str(),
        ));
    }
    if let Some(rows) = diff_only_section.as_deref() {
        sections.push((
            "[IN THE BRANCH DIFF BUT NOT IN THIS DELIVERY (not settled; no left_out needed)]",
            "",
        ));
        sections.push(("[DIFF-ONLY PATHS]", rows));
    }
    let hint = if compact_diff_only {
        REBASED_DIFF_ONLY_HINT
    } else {
        FILE_LIST_NARROW_HINT
    };
    let mut package = header.clone();
    for (label, rows) in &sections {
        package.push_str(&format!("\n\n{label}\n{rows}"));
    }
    package.push_str(&format!("\n\n{hint}"));
    if package.len() <= DELIVERY_REVIEW_BYTE_BUDGET {
        return package;
    }

    // Keep both inventory groups and append only whole rows within the reply budget.
    let ceiling_bytes = DELIVERY_REVIEW_BYTE_BUDGET;
    let trailer_reserve = 1024;
    let mut bounded = String::new();
    let mut cut = Vec::new();
    let omitted = append_bounded_lines(&mut bounded, &header, NAMED_FILE_HEADROOM_BYTES);
    if omitted > 0 {
        cut.push(format!(
            "delivery header (summary/coverage/dirty paths): {omitted} lines"
        ));
    }
    for (label, rows) in &sections {
        bounded.push_str(&format!("\n\n{label}\n"));
        let remaining = ceiling_bytes.saturating_sub(bounded.len() + trailer_reserve);
        let limit = if *label == "[1 VERIFICATION CODE]" || *label == "[2 TRUST BOUNDARY]" {
            remaining.min(ceiling_bytes / 3)
        } else {
            remaining
        };
        let omitted = append_bounded_lines(&mut bounded, rows, limit);
        if omitted > 0 {
            cut.push(format!("{label}: {omitted} file/directory rows"));
        }
    }
    bounded.push_str(&format!(
        "\n\nFILES MODE CUT: {} omitted to respect the 64 KiB reply budget.\n{hint}",
        cut.join("; "),
    ));
    bounded
}

fn render_files_mode_tier(files: &[&DiffFile], tier: ReviewTier) -> String {
    let tier_files = files
        .iter()
        .copied()
        .filter(|file| file.tier() == tier)
        .collect::<Vec<_>>();
    if tier_files.is_empty() {
        return "  none matched".to_string();
    }
    if files.len() <= FILE_LIST_COMPACT_THRESHOLD {
        return tier_files
            .into_iter()
            .map(DiffFile::stat_row)
            .collect::<Vec<_>>()
            .join("\n");
    }
    if tier != ReviewTier::ChangedLogic {
        // Do not hide review-sensitive files inside a directory summary. Each
        // priority tier has its own allowance, in Git's stable path order.
        let mut rows = tier_files
            .iter()
            .take(FILE_LIST_PRIORITY_TIER_LIMIT)
            .map(|file| file.stat_row())
            .collect::<Vec<_>>();
        let rest = &tier_files[tier_files.len().min(FILE_LIST_PRIORITY_TIER_LIMIT)..];
        if !rest.is_empty() {
            let insertions: u64 = rest.iter().map(|file| file.insertions).sum();
            let deletions: u64 = rest.iter().map(|file| file.deletions).sum();
            rows.push(format!(
                "  {} more files not listed ({}-file tier limit)  +{insertions}/-{deletions}",
                rest.len(),
                FILE_LIST_PRIORITY_TIER_LIMIT,
            ));
        }
        return rows.join("\n");
    }

    let mut rows = Vec::new();
    render_file_directory_rows(&tier_files, "", &mut rows, None);
    rows.join("\n")
}

/// Paths outside the delivery need no review, so a long list of them becomes
/// one row per top folder. A reader who selected paths still gets every row.
fn render_diff_only(files: &[&DiffFile], whole_delivery: bool) -> String {
    const ROW_LIMIT: usize = 100;
    let rows = render_diff_only_rows(files);
    if !whole_delivery || rows.lines().count() <= ROW_LIMIT {
        return rows;
    }
    let mut folders = std::collections::BTreeMap::<&str, (usize, u64, u64)>::new();
    for file in files {
        let folder = file
            .path
            .find('/')
            .map_or("(top level)", |slash| &file.path[..=slash]);
        let (count, insertions, deletions) = folders.entry(folder).or_default();
        *count += 1;
        *insertions += file.insertions;
        *deletions += file.deletions;
    }
    folders
        .into_iter()
        .map(|(folder, (count, insertions, deletions))| {
            format!("  {folder}  {count} files  +{insertions}/-{deletions}")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn render_diff_only_rows(files: &[&DiffFile]) -> String {
    const RENAME_ROLLUP_MIN: usize = 5;
    let mut ordinary = Vec::new();
    let mut renames = std::collections::BTreeMap::<_, Vec<_>>::new();
    // Keep the slash in the directory label; root-to-directory moves need a label too.
    fn directory(path: &str) -> &str {
        path.rfind('/').map_or("./", |slash| &path[..=slash])
    }
    for &file in files {
        if let Some(from) = &file.rename_from {
            renames
                .entry((directory(from), directory(&file.path)))
                .or_default()
                .push(file);
        } else {
            ordinary.push(file);
        }
    }

    let mut rows = Vec::new();
    if !ordinary.is_empty() {
        rows.extend(
            [
                ReviewTier::Verification,
                ReviewTier::TrustBoundary,
                ReviewTier::ChangedLogic,
            ]
            .map(|tier| render_files_mode_tier(&ordinary, tier)),
        );
    }
    for ((from, to), group) in renames {
        if group.len() < RENAME_ROLLUP_MIN {
            rows.extend(group.into_iter().map(DiffFile::stat_row));
        } else {
            let count = group.len();
            let changed_lines: u64 = group
                .iter()
                .map(|file| file.insertions + file.deletions)
                .sum();
            rows.push(format!(
                "  {from} -> {to} · {count} files renamed, {changed_lines} lines changed"
            ));
        }
    }
    if rows.is_empty() {
        "  none".into()
    } else {
        rows.join("\n")
    }
}

pub(super) fn render_selected(
    item_id: &str,
    result_text: Option<&str>,
    worktree: Option<&TaskWorktree>,
    params: &Value,
    settled: bool,
    checkout: Option<CheckoutMetadata<'_>>,
    path_history: Option<&DeliveryPathHistory>,
    internal_docs_json: Option<&str>,
) -> String {
    let range = match checkout.and_then(|checkout| checkout.repository_range) {
        Some(range) => range.clone(),
        None => resolve_review_range(worktree, params.get("range").and_then(Value::as_str)),
    };
    let stats = range.as_ref().map_err(Clone::clone).and_then(committed);
    let paths = range.as_ref().map_err(Clone::clone).and_then(uncommitted);
    let mut claims = delivery_claims(result_text);
    if let (Ok(range), Some(history)) = (&range, path_history) {
        range.extend_claims(&mut claims, history);
    }
    render(
        item_id,
        &claims,
        worktree,
        params,
        settled,
        checkout,
        range.as_ref().map_err(String::as_str),
        stats,
        paths,
        internal_docs_json,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn porcelain_v2_inventory_keeps_spaces_renames_conflicts_and_untracked_paths() {
        let paths = parse_status(
            b"1 M. N... 100644 100644 100644 a b staged file.rs\0\
            1 .M N... 100644 100644 100644 a b unstaged.rs\0\
            2 R. N... 100644 100644 100644 a b R100 new name.rs\0old name.rs\0\
            u UU N... 100644 100644 100644 100644 a b c conflict.rs\0\
            ? untracked file.rs\0",
        )
        .unwrap();
        assert_eq!(
            paths,
            vec![
                ("M.".into(), "staged file.rs".into()),
                (".M".into(), "unstaged.rs".into()),
                ("R.".into(), "old name.rs => new name.rs".into()),
                ("UU".into(), "conflict.rs".into()),
                ("??".into(), "untracked file.rs".into())
            ]
        );
    }
}
