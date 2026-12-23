//! Bounded delivery evidence carried into campaign workers' own worktrees.

use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core_store::{AlfonsoCoreStore, CampaignReportMember};
use serde_json::Value;
use std::{collections::HashSet, path::Path};

pub const REPORT_FOLDER: &str = ".cortexkit/prefrontal/reports/slices";
pub const REPORT_LIMIT: usize = 16 * 1024;
const TRUNCATED: &str = "\n\n[truncated: slice delivery report exceeds 16 KB]\n";

/// A campaign slice role is `s` followed by its numeric ordinal. Roles such as
/// `epic` and `verify` have no slice number.
pub fn slice_number(role: Option<&str>) -> Option<usize> {
    role?.strip_prefix('s')?.parse().ok()
}

const NOT_A_SLICE: &str = "not a campaign slice";
const EARLIER_SLICES: &str = "all settled earlier slices (no slice blocks edges)";
const BLOCKS_EDGES: &str = "slice blocks edges";

fn select_predecessors(
    store: &AlfonsoCoreStore,
    item_id: &str,
) -> Result<(&'static str, Vec<CampaignReportMember>), String> {
    let graph = store
        .campaign_report_graph(item_id)
        .map_err(|e| e.to_string())?;
    let Some(number) = slice_number(graph.owner_role.as_deref()) else {
        return Ok((NOT_A_SLICE, Vec::new()));
    };
    let slices: Vec<_> = graph
        .members
        .into_iter()
        .filter_map(|member| slice_number(Some(&member.role)).map(|ordinal| (ordinal, member)))
        .collect();
    let slice_ids: HashSet<_> = slices.iter().map(|(_, slice)| slice.id.as_str()).collect();
    let mut edges = graph
        .blocks
        .iter()
        .filter(|(from, to)| slice_ids.contains(from.as_str()) && slice_ids.contains(to.as_str()))
        .peekable();
    // One edge anywhere in the newest revision disables ordinal fallback.
    let use_edges = edges.peek().is_some();
    let blockers: HashSet<_> = edges
        .filter(|(_, to)| to == item_id)
        .map(|(from, _)| from.as_str())
        .collect();
    let selected = slices
        .into_iter()
        .filter_map(|(ordinal, slice)| {
            let selected = if use_edges {
                blockers.contains(slice.id.as_str())
            } else {
                ordinal < number
            };
            (selected && slice.done).then_some(slice)
        })
        .collect();
    Ok((
        if use_edges {
            BLOCKS_EDGES
        } else {
            EARLIER_SLICES
        },
        selected,
    ))
}

/// The selection label `collect` would report for this item, without reading
/// settlements or delivery declarations and without rendering any report.
pub fn source(store: &AlfonsoCoreStore, item_id: &str) -> Result<&'static str, String> {
    select_predecessors(store, item_id).map(|(source, _)| source)
}

pub fn collect(
    store: &AlfonsoCoreStore,
    item_id: &str,
) -> Result<(&'static str, Vec<(String, String)>), String> {
    let (source, slices) = select_predecessors(store, item_id)?;
    let mut reports = Vec::new();
    for slice in slices {
        let context = store
            .settlement_context(&slice.id)
            .map_err(|e| e.to_string())?;
        let merged = context.existing_merged_ref.or(store
            .latest_settlement(&slice.id)
            .map_err(|e| e.to_string())?
            .map(|settlement| settlement.resolved_merged_ref));
        let Some(merged) = merged else {
            continue;
        };
        let execution = store
            .delivery_execution_cursor(&slice.id)
            .map_err(|e| e.to_string())?
            .or(context.execution_task_id);
        let declarations = match execution {
            Some(id) => store
                .list_task_result_declarations(&id)
                .map_err(|e| e.to_string())?,
            None => Vec::new(),
        };
        let delivery = prefrontal_base::delivery::work_surface_delivery_projection(&declarations);
        let changed = declarations
            .last()
            .and_then(|d| d.result_text.as_deref())
            .map(|text| prefrontal_base::delivery::work_surface_delivery_value(Some(text)))
            .unwrap_or(Value::Null);
        let report = render(
            &slice.title,
            &slice.id,
            &merged,
            source,
            &delivery,
            &changed["changed_files"],
        );
        reports.push((slice.id, report));
    }
    reports.sort_by(|a, b| a.0.cmp(&b.0));
    Ok((source, reports))
}

fn render(
    title: &str,
    id: &str,
    merged: &str,
    source: &str,
    delivery: &Value,
    changed: &Value,
) -> String {
    let mut text =
        format!("# {title}\n\nSlice: {id}\nMerged commit: {merged}\nSelection: {source}\n");
    for (heading, value) in [
        ("Verified gates", &delivery["verified"]),
        ("Least-confident entries", &delivery["leastConfident"]),
        ("Changed files", changed),
        ("Acceptance summary", &delivery["acceptanceSummary"]),
    ] {
        text.push_str(&format!(
            "\n## {heading}\n{}\n",
            serde_json::to_string_pretty(value).unwrap_or_default()
        ));
    }
    if text.len() > REPORT_LIMIT {
        let mut end = REPORT_LIMIT - TRUNCATED.len();
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        text.push_str(TRUNCATED);
    }
    text
}

/// Use the same name on all filesystems. Percent is not allowed in an ID,
/// so `%3A` unambiguously represents a colon.
pub fn report_filename(id: &str) -> Result<String, String> {
    if id.is_empty()
        || !id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-' || c == b':')
    {
        return Err(format!("unsafe slice report id: {id}"));
    }
    Ok(format!("{}.md", id.replace(':', "%3A")))
}

pub fn write_reports(worktree: &Path, reports: &[(String, String)]) -> Result<(), String> {
    let folder = worktree.join(REPORT_FOLDER);
    std::fs::create_dir_all(&folder).map_err(|e| format!("create slice reports: {e}"))?;
    // Hydration may have copied reports from the parent or a previous attempt.
    // Only the selected, settled predecessors belong in this worker's inventory.
    for entry in std::fs::read_dir(&folder).map_err(|e| format!("read slice reports: {e}"))? {
        let path = entry
            .map_err(|e| format!("read slice report entry: {e}"))?
            .path();
        if path.extension().is_some_and(|ext| ext == "md") {
            std::fs::remove_file(path).map_err(|e| format!("remove stale slice report: {e}"))?;
        }
    }
    let mut paths = Vec::new();
    for (id, text) in reports {
        let filename = report_filename(id)?;
        std::fs::write(folder.join(&filename), text)
            .map_err(|e| format!("write slice report {id}: {e}"))?;
        paths.push(format!("{REPORT_FOLDER}/{filename}"));
    }
    prefrontal_base::worktree::record_hydrated_files(&worktree.to_string_lossy(), &paths)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slice_report_filename_round_trips_minted_id() {
        let id = "wi:ct_reports:0:slice-1";
        let filename = report_filename(id).unwrap();
        assert_eq!(filename, "wi%3Act_reports%3A0%3Aslice-1.md");
        assert_eq!(
            filename.strip_suffix(".md").unwrap().replace("%3A", ":"),
            id
        );
        assert!(report_filename("wi%3Act_reports%3A0%3Aslice-1").is_err());
        assert_eq!(report_filename("legacy_id").unwrap(), "legacy_id.md");
    }

    #[test]
    fn oversized_slice_acceptance_summary_is_bounded_with_marker() {
        let delivery = serde_json::json!({"acceptanceSummary": ["é".repeat(REPORT_LIMIT)], "verified": ["cargo test - passed"]});
        let text = render(
            "title",
            "s1",
            "abc",
            "slice blocks edges",
            &delivery,
            &serde_json::json!(["src/a.rs"]),
        );
        assert!(text.len() <= REPORT_LIMIT);
        assert!(text.ends_with(TRUNCATED));
        assert!(text.contains("cargo test - passed"));
        assert!(text.contains("src/a.rs"));
    }
}
