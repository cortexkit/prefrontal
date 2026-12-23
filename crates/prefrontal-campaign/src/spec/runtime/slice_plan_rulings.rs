//! Recognize instructions that the slice planner, not the spec writer, can carry out.

use super::*;
use regex::Regex;
use std::sync::LazyLock;

pub(super) fn targets_only_slice_plan(text: &str, document: &SpecDocument) -> bool {
    let items = numbered_guidance(text);
    items.iter().all(|item| {
        !spec_ruling_names_fold_section(item, document) && all_clauses_order_slices(item)
    })
}

fn all_clauses_order_slices(text: &str) -> bool {
    static ORDER: LazyLock<Regex> =
        LazyLock::new(|| {
            let id = r"(?:s[0-9]+|`s[0-9]+`)";
            let ids = format!(r"{id}(?:(?:, (?:and )?| and ){id})*");
            let slice = format!(r"(?:slice )?{id}");
            let relation = r"runs?|lands?|go(?:es)?|starts?";
            Regex::new(&format!(
            concat!(
                r"(?i)^(?:in the slice[_ ]plan, )?(?:",
                r"(?:order the slices so )?{slice}(?: (?:{relation}))? (?:before|after) {slice}|",
                r"{slice} (?:depends on|must follow) (?:slices? )?{ids}|",
                r"(?:run|land|start) {slice} (?:before|after) {slice}|",
                r"merge slices {id} and {id})$"
            ),
            slice = slice, relation = relation, ids = ids, id = id,
        ))
        .expect("slice ordering grammar")
        });
    let text = super::refire_ruling_ids::projected_ruling_label(text.trim())
        .map_or(text.trim(), |(_, original)| original);
    let text = if let Some(id) = ruling_paragraph_id(text) {
        text.trim_start_matches('#')
            .trim_start()
            .strip_prefix(&format!("{id}."))
            .unwrap_or(text)
    } else {
        text
    };
    let text = super::refire::markdown_ruling_number(text)
        .map_or(text, |number| &text[number.len() + 1..]);
    let text = text.trim().trim_end_matches('.');
    !text.is_empty()
        && text.split(['.', ';']).all(|clause| {
            let clause = clause.split_whitespace().collect::<Vec<_>>().join(" ");
            ORDER.is_match(&clause)
        })
}

/// A separate top-level number is evidence of a separate ruling. A blank line
/// alone is not: the next paragraph could qualify what precedes it.
fn numbered_guidance(text: &str) -> Vec<&str> {
    let mut starts = vec![0];
    let mut offset = 0;
    if !text.contains("```") && !text.contains("~~~") {
        for line in text.split_inclusive('\n') {
            if offset > 0 && super::refire::markdown_ruling_number(line).is_some() {
                starts.push(offset);
            }
            offset += line.len();
        }
    }
    starts.push(text.len());
    starts
        .windows(2)
        .map(|pair| &text[pair[0]..pair[1]])
        .collect()
}

pub(super) fn partition_numbered_guidance(
    text: &str,
    document: &SpecDocument,
) -> (String, Vec<usize>) {
    let mut fold = String::new();
    let mut plan_only = Vec::new();
    for (index, item) in numbered_guidance(text).into_iter().enumerate() {
        if targets_only_slice_plan(item, document) {
            plan_only.push(index + 1);
        } else {
            fold.push_str(item);
        }
    }
    (fold, plan_only)
}
