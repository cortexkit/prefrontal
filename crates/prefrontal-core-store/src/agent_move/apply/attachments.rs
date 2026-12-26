//! The files of a carried question.
//!
//! A file's `source_path` says where it lay on the computer it was attached on. An
//! update of the question reads that place again and attaches what it finds. Here
//! the same path can name an unrelated file, so an imported file has no path: the
//! person keeps seeing the copy that was attached.
//!
//! The path also decides which copy a question shows when it has several of one
//! file: only the newest. The import settles that while the paths are still known.

use std::collections::BTreeMap;

use serde_json::Value;

use super::{CarriedRow, Row};

#[cfg(test)]
mod tests;

fn text<'a>(row: &'a CarriedRow, column: &str) -> Option<&'a str> {
    row.values.get(column).and_then(Value::as_str)
}

fn number(row: &CarriedRow, column: &str) -> Option<i64> {
    row.values.get(column).and_then(Value::as_i64)
}

/// The artifact row as this computer stores it.
pub(super) fn without_source(row: &CarriedRow) -> Row {
    let mut values = row.values.clone();
    values.insert("source_path".into(), Value::Null);
    values
}

/// The one column that changes in some carried `ask_artifact` rows, by row key. Of
/// several copies of one file only the newest stays an attachment. It takes the
/// first place that any of them had, because the first attachment of a question can
/// be the subject of its review, and the review's next round replaces that place.
pub(super) fn settle_copies(rows: &[CarriedRow]) -> BTreeMap<&str, (&'static str, Value)> {
    let paths: BTreeMap<&str, &str> = rows
        .iter()
        .filter(|row| row.table.name == "artifact")
        .filter_map(|row| Some((text(row, "artifact_id")?, text(row, "source_path")?)))
        .collect();
    let attached = rows
        .iter()
        .filter(|row| row.table.name == "ask_artifact" && number(row, "is_current") == Some(1))
        .filter_map(|row| {
            let path = *paths.get(text(row, "artifact_id")?)?;
            let ordinal = number(row, "ordinal")?;
            let place = number(row, "current_ordinal").unwrap_or(ordinal);
            Some((
                (text(row, "request_id")?, path),
                (ordinal, place, row.key.as_str()),
            ))
        });
    let mut copies: BTreeMap<(&str, &str), Vec<(i64, i64, &str)>> = BTreeMap::new();
    for (file, copy) in attached {
        copies.entry(file).or_default().push(copy);
    }
    let mut changes = BTreeMap::new();
    for mut copies in copies.into_values().filter(|copies| copies.len() > 1) {
        copies.sort_unstable();
        let first_place = copies.iter().map(|(_, place, _)| *place).min();
        if let (Some((_, _, newest)), Some(place)) = (copies.pop(), first_place) {
            changes.insert(newest, ("current_ordinal", Value::from(place)));
        }
        for (_, _, older) in copies {
            changes.insert(older, ("is_current", Value::from(0)));
        }
    }
    changes
}
