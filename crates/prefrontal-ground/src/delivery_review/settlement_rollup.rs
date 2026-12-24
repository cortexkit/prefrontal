use super::{internal_doc_size, is_authored_report_or_script, is_markdown_internal_doc};
use serde_json::Value;

/// Reduce skipped paths to bounded file rows for cap omissions and directory rows for scratch.
/// The stored delivery snapshot remains complete so `paths=["<dir>/"]` can drill down.
pub fn settlement_file_rollup(entries: &[(&str, u64, &str)]) -> Value {
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct Directory {
        count: usize,
        bytes: u128,
        reasons: BTreeMap<String, (usize, u128)>,
    }

    let mut directories = BTreeMap::<String, Directory>::new();
    let mut authored = Vec::new();
    let mut cap_files = Vec::new();
    let mut total_bytes = 0_u128;
    let mut reasons = BTreeMap::<String, (usize, u128)>::new();
    for (path, size, reason) in entries {
        let total_reason = reasons.entry((*reason).to_string()).or_default();
        total_reason.0 += 1;
        total_reason.1 += u128::from(*size);
        total_bytes += u128::from(*size);
        if crate::internal_docs::settles_from_worktree(path, reason, *size) {
            cap_files.push((*path, *size, *reason));
            continue;
        }
        let directory = if *reason == "scratch" {
            crate::internal_docs::scratch_directory(path)
        } else {
            top_inventory_directory(path)
        };
        let group = directories.entry(directory).or_default();
        group.count += 1;
        group.bytes += u128::from(*size);
        let reason_group = group.reasons.entry((*reason).to_string()).or_default();
        reason_group.0 += 1;
        reason_group.1 += u128::from(*size);
        // Files the head deleted or left out are listed by name, so the reply
        // shows each one the head's choice kept out of the main checkout.
        if *reason != "scratch"
            && (is_authored_report_or_script(path)
                || is_markdown_internal_doc(path)
                || crate::internal_docs::is_settle_choice_reason(reason))
        {
            authored.push((*path, *size, *reason));
        }
    }

    authored.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(right.0)));
    cap_files.sort_by(|left, right| left.0.cmp(right.0));
    let cap_file_count = cap_files.len();
    let cap_files = cap_files
        .iter()
        .take(crate::internal_docs::DISPLAY_ROW_CAP)
        .map(|(path, size, reason)| {
            serde_json::json!({
                "path": path, "bytes": size, "reason": crate::internal_docs::reason_label(reason),
            })
        })
        .collect::<Vec<_>>();
    let authored_count = authored.len();
    let authored_files = authored
        .iter()
        .take(5)
        .map(|(path, size, reason)| {
            serde_json::json!({
                "path": path,
                "bytes": size,
                "reason": crate::internal_docs::reason_label(reason),
            })
        })
        .collect::<Vec<_>>();

    let all_directories = directories.into_iter().collect::<Vec<_>>();
    let drill_down = all_directories
        .iter()
        .max_by(|(left_path, left), (right_path, right)| {
            left.count
                .cmp(&right.count)
                .then_with(|| right_path.cmp(left_path))
        })
        .map(|(path, _)| path.as_str())
        .unwrap_or(".cortexkit/internal-docs/");
    let mut directory_rows = all_directories
        .iter()
        .take(20)
        .map(|(path, group)| {
            serde_json::json!({
                "path": path,
                "fileCount": group.count,
                "bytes": group.bytes,
                "reason": render_rollup_reasons(&group.reasons),
            })
        })
        .collect::<Vec<_>>();
    let overflow = all_directories.iter().skip(20).fold(
        (0_usize, 0_usize, 0_u128),
        |(count, files, bytes), (_, group)| (count + 1, files + group.count, bytes + group.bytes),
    );
    if overflow.0 > 0 {
        directory_rows.push(serde_json::json!({
            "path": format!("+{} more directories, {} files, {} bytes", overflow.0, overflow.1, overflow.2),
            "directoryCount": overflow.0,
            "fileCount": overflow.1,
            "bytes": overflow.2,
            "reason": "additional directories omitted",
            "overflow": true,
        }));
    }
    serde_json::json!({
        "fileCount": entries.len(),
        "bytes": total_bytes,
        "reason": render_rollup_reasons(&reasons),
        "directories": directory_rows,
        "omittedDirectoryCount": overflow.0,
        "omittedFileCount": overflow.1,
        "omittedBytes": overflow.2,
        "authoredFiles": authored_files,
        "capFiles": cap_files,
        "omittedCapFileCount": cap_file_count.saturating_sub(crate::internal_docs::DISPLAY_ROW_CAP),
        "omittedAuthoredFileCount": authored_count.saturating_sub(5),
        "drillDownPath": drill_down,
    })
}

pub fn settlement_reply_file_rollup(entries: &[(&str, u64, &str)]) -> Value {
    let mut full = settlement_file_rollup(entries);
    let visible = entries
        .iter()
        .copied()
        .filter(|(_, _, reason)| *reason != "ignored file outside carried roots")
        .collect::<Vec<_>>();
    let details = settlement_file_rollup(&visible);
    for key in [
        "directories",
        "omittedDirectoryCount",
        "omittedFileCount",
        "omittedBytes",
        "authoredFiles",
        "capFiles",
        "omittedCapFileCount",
        "omittedAuthoredFileCount",
    ] {
        full[key] = details[key].clone();
    }
    full
}

fn top_inventory_directory(path: &str) -> String {
    path.rsplit_once('/')
        .map_or_else(|| "./".into(), |(directory, _)| format!("{directory}/"))
}

fn render_rollup_reasons(reasons: &std::collections::BTreeMap<String, (usize, u128)>) -> String {
    reasons
        .iter()
        .map(|(reason, (count, bytes))| {
            if reasons.len() == 1 {
                crate::internal_docs::reason_label(reason).to_string()
            } else {
                format!(
                    "{}: {count} {} · {}",
                    crate::internal_docs::reason_label(reason),
                    if *count == 1 { "file" } else { "files" },
                    internal_doc_size(*bytes),
                )
            }
        })
        .collect::<Vec<_>>()
        .join("; ")
}
