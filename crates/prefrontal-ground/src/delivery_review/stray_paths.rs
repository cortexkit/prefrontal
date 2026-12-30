//! The files a worker left in its checkout without declaring them.

use serde_json::Value;
use std::collections::BTreeMap;

/// Above this many, files in one top folder are counted together. A worker's
/// scratch folder can hold hundreds, and their names would push the delivered
/// files off the page.
const NAMED: usize = 12;
/// More folders or single files than this are only counted.
const LISTED: usize = 40;

pub(super) fn stray_dirty_paths_claim(claims: &Value) -> Option<String> {
    let entries = claims
        .get("stray_dirty_paths")
        .or_else(|| claims.get("strayDirtyPaths"))
        .and_then(Value::as_array)?;
    let paths: Vec<&str> = entries
        .iter()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .collect();
    if paths.is_empty() {
        return None;
    }
    if paths.len() <= NAMED {
        return Some(paths.join(", "));
    }
    let mut folders = BTreeMap::<&str, usize>::new();
    let mut listed = Vec::new();
    for path in &paths {
        match path.split_once('/') {
            Some((folder, _)) => *folders.entry(folder).or_default() += 1,
            None => listed.push((*path).to_owned()),
        }
    }
    listed.extend(folders.into_iter().map(|(folder, files)| {
        let noun = if files == 1 { "file" } else { "files" };
        format!("{folder}/ ({files} {noun})")
    }));
    let more = listed.len().saturating_sub(LISTED);
    listed.truncate(LISTED);
    let mut text = listed.join(", ");
    if more > 0 {
        text.push_str(&format!(", and {more} more"));
    }
    Some(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn listed(paths: Vec<String>) -> String {
        stray_dirty_paths_claim(&json!({ "stray_dirty_paths": paths })).unwrap()
    }

    #[test]
    fn many_stray_files_are_counted_by_folder() {
        let mut paths: Vec<_> = (0..724).map(|n| format!("scratch/lib/{n}.rs")).collect();
        paths.extend(["notes.md".to_owned(), "docs/a.md".to_owned()]);
        assert_eq!(
            listed(paths),
            "notes.md, docs/ (1 file), scratch/ (724 files)"
        );
        assert_eq!(
            listed(vec!["scratch/a.rs".into(), "b".into()]),
            "scratch/a.rs, b"
        );
        let single = listed((0..100).map(|n| format!("{n:03}.txt")).collect());
        assert!(single.ends_with("039.txt, and 60 more"), "{single}");
    }
}
