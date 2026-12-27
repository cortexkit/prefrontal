use std::fmt::Write;

use super::{
    append_bounded_lines, encoded_text_bytes, has_extension, is_generated_data,
    render_file_directory_rows, short_sha, tool_review_budget, DiffFile, GitReview, ReviewTier,
    ARTIFACT_DIRECTORY_KINDS, DELIVERY_REVIEW_BYTE_BUDGET, GENERATED_DATA_EXTENSIONS,
    OVER_CEILING_FALLBACK_BYTES, OVER_CEILING_FILE_LIMIT, SOURCE_EXTENSIONS,
};

pub(super) enum ReviewOverflow {
    Rendered(usize),
    Encoded { bytes: usize, limit: usize },
    Envelope,
    WholeFile,
}

impl ReviewOverflow {
    pub(super) fn measure(package: &str, tool_reply: bool, files_named: bool) -> Option<Self> {
        if package.len() > DELIVERY_REVIEW_BYTE_BUDGET {
            return Some(Self::Rendered(package.len()));
        }
        if tool_reply {
            let bytes = encoded_text_bytes(package);
            let limit = tool_review_budget(files_named);
            if bytes > limit {
                return Some(Self::Encoded { bytes, limit });
            }
        }
        None
    }
}

/// The package is too large to deliver intact. Name what it holds and how to
/// read it in pieces; never emit a body that will be truncated in transit.
pub(super) fn render_over_ceiling(
    item_id: &str,
    review: &GitReview,
    claims_section: &str,
    overflow: ReviewOverflow,
) -> String {
    let mut artifacts = std::collections::BTreeMap::<&str, Vec<&DiffFile>>::new();
    let mut ordered_files = Vec::new();
    for file in &review.files {
        if let Some(kind) = fallback_artifact_kind(file) {
            artifacts.entry(kind).or_default().push(file);
        } else {
            ordered_files.push(file);
        }
    }
    ordered_files.sort_by_key(|file| file.tier() as u8);
    let call = serde_json::json!({
        "action": "show", "id": item_id, "delivery": "full",
        "range": format!("{}..{}", review.base, review.candidate),
        "paths": [match ordered_files.as_slice() {
            [only] => only.path.as_str(),
            _ => "<path>",
        }],
    });
    let sizes = ordered_files
        .iter()
        .take(OVER_CEILING_FILE_LIMIT)
        .map(|file| format!("  {}  {} bytes of diff", file.path, file.hunks.len()))
        .collect::<Vec<_>>()
        .join("\n");
    let notice = match overflow {
        ReviewOverflow::Rendered(bytes) => format!(
            "PACKAGE NOT RENDERED: ~{} KiB exceeds the 64 KiB reply budget even with files \
         shortened to their first hunk and the per-file limit applied.\n\
         A base carrying parent commits is the usual cause: if these files are not all this \
         worker's, the diff range is wrong, not merely large.",
            bytes / 1024,
        ),
        ReviewOverflow::Encoded { bytes, limit } => format!(
            "PACKAGE NOT RENDERED: the encoded review is {bytes} bytes, over its {limit}-byte limit. Pass paths to show fewer files."
        ),
        ReviewOverflow::Envelope =>
            "PACKAGE NOT RENDERED: the reply with the worker's claims is over the reply size limit. Pass paths to show fewer files, or offset to page the claims.".into(),
        ReviewOverflow::WholeFile =>
            "PACKAGE NOT RENDERED: not even one whole file fits in the reply beside the review's fixed sections. Each of them has pages of its own.".into(),
    };
    let header = format!(
        "DELIVERY {item_id} · candidate {} · base {} ({}) · tree {}\n\
         {notice}\n\
         {} files · +{}/-{}",
        short_sha(&review.candidate),
        short_sha(&review.base),
        review.base_source,
        review.tree_state,
        review.files.len(),
        review.insertions,
        review.deletions,
    );
    // The fallback is a navigation aid, not a second package. Bound whole lines
    // in every section, including long paths and worker prose, and keep room for
    // the counts and the complete-inventory pointer instead of truncating JSON.
    let ceiling_bytes = OVER_CEILING_FALLBACK_BYTES - 1;
    let mut output = String::new();
    if append_bounded_lines(&mut output, &header, 1_200) > 0 {
        output.push_str("Some delivery metadata omitted from this compact fallback.\n");
    }
    let _ = writeln!(
        output,
        "Read these files with this call, one or more at a time, with their paths in `paths`. They stand in review order: verification, trust boundary, then source.\n{call}"
    );
    let omitted_files = append_bounded_lines(&mut output, &sizes, 4_000);
    let listed = ordered_files.len().min(OVER_CEILING_FILE_LIMIT) - omitted_files;
    let rest = ordered_files.len() - listed;
    if rest > 0 {
        output.push_str(&format!("and {rest} more files\n"));
    }
    output.push_str("If one file still exceeds the budget, split its range at intermediate commits or read its diff locally.\n");
    let mut rows = Vec::new();
    for (kind, files) in artifacts {
        render_file_directory_rows(&files, "", &mut rows, Some(kind));
    }
    if !rows.is_empty() {
        output.push_str("Artifact/directory rollups (opt-in):\n");
        let omitted = append_bounded_lines(&mut output, &rows.join("\n"), 1_400);
        if omitted > 0 {
            output.push_str(&format!(
                "{omitted} more artifact/directory rows in the inventory\n"
            ));
        }
    }
    output.push('\n');
    let remaining = ceiling_bytes.saturating_sub(output.len() + 512);
    let omitted = append_bounded_lines(&mut output, claims_section, remaining);
    if omitted > 0 {
        output.push_str(&format!(
            "{omitted} worker-claim lines omitted from this compact fallback.\n"
        ));
    }
    output.push_str("Complete inventory (opt-in): work show with delivery: \"files\".\n");
    output
}

/// Reuse review tiers and source/data extension rules for call eligibility;
/// artifacts never become suggested calls just because they live under tests/.
fn fallback_artifact_kind(file: &DiffFile) -> Option<&'static str> {
    let path = file.path.as_str();
    let name = path.rsplit('/').next().unwrap_or(path);
    if name.ends_with(".lock")
        || name.ends_with("-lock.json")
        || matches!(name, "npm-shrinkwrap.json" | "bun.lockb")
    {
        return Some("lockfile");
    }
    let source = has_extension(path, SOURCE_EXTENSIONS);
    for segment in path.split('/').rev().skip(1) {
        if let Some((_, kind)) = ARTIFACT_DIRECTORY_KINDS
            .iter()
            .find(|(dir, _)| *dir == segment)
        {
            if matches!(*kind, "vendored" | "generated") || !source {
                return Some(kind);
            }
        }
    }
    if has_extension(
        path,
        &["zip", "tar", "tgz", "gz", "bz2", "xz", "7z", "rar", "zst"],
    ) {
        return Some("archive");
    }
    if has_extension(path, &["log"]) {
        return Some("log");
    }
    if !path.ends_with(".schema.json")
        && (is_generated_data(file) || has_extension(path, GENERATED_DATA_EXTENSIONS))
    {
        return Some("data");
    }
    if file.tier() == ReviewTier::ChangedLogic && !source {
        return Some("other");
    }
    None
}
