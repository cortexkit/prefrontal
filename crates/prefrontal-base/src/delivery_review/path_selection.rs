use super::{path_glob_matches, GitReview, TaskWorktree};
use serde_json::Value;
use std::cell::OnceCell;

pub(super) fn internal_doc_path_selected(pattern: &str, path: &str) -> bool {
    let pattern = pattern.replace('\\', "/");
    let pattern = pattern.trim_start_matches("./");
    if pattern.ends_with('/') {
        path.starts_with(pattern)
    } else {
        path_glob_matches(pattern, path)
    }
}

pub(super) fn select_review_files(
    review: &mut GitReview,
    requested: Option<&Vec<Value>>,
    worktree: Option<&TaskWorktree>,
    internal_docs_json: Option<&str>,
) -> Vec<String> {
    let Some(requested) = requested else {
        return Vec::new();
    };
    // The internal-doc section renders these matches, so do not add them to the Git inventory.
    let docs = OnceCell::new();
    let carried_matches = |raw: &str| {
        let docs = docs.get_or_init(|| {
            internal_docs_json
                .and_then(|frozen| crate::internal_docs::parse(frozen).ok())
                .unwrap_or_default()
        });
        docs.iter().any(|doc| {
            !doc.uncarried
                && doc.content_base64.is_some()
                && doc.skip_reason().is_none()
                && internal_doc_path_selected(raw, &doc.path)
        })
    };
    let mut selected = Vec::new();
    let mut notices = Vec::new();
    for value in requested {
        let Some(raw) = value.as_str() else {
            notices.push(format!("invalid file name: {value}"));
            continue;
        };
        let normalized = raw.replace('\\', "/");
        let mut name = normalized.trim_start_matches("./");
        for root in [
            worktree.map(|w| w.path.as_str()),
            Some(review.repo.as_str()),
        ]
        .into_iter()
        .flatten()
        {
            let root = prefrontal_process::git_relative_key(root);
            if let Some(relative) = name
                .strip_prefix(root.as_ref())
                .and_then(|rest| rest.strip_prefix('/'))
            {
                name = relative;
                break;
            }
        }
        if name.ends_with('/') {
            let mut found = false;
            for (index, file) in review.files.iter().enumerate() {
                if file.path.starts_with(name) {
                    found = true;
                    if !selected.contains(&index) {
                        selected.push(index);
                    }
                }
            }
            if !found && !carried_matches(raw) {
                notices.push(format!("missing: {raw}"));
            }
            continue;
        }
        let exact = review
            .files
            .iter()
            .position(|file| file.path == name)
            .or_else(|| {
                review
                    .files
                    .iter()
                    .position(|file| file.display_path() == name)
            });
        let matches = if let Some(index) = exact {
            vec![index]
        } else {
            review
                .files
                .iter()
                .enumerate()
                .filter_map(|(index, file)| {
                    let path = &file.path;
                    (path == name || path.ends_with(&format!("/{name}"))).then_some(index)
                })
                .collect::<Vec<_>>()
        };
        match matches.as_slice() {
            [index] => {
                if !selected.contains(index) {
                    selected.push(*index);
                }
            }
            [] if !carried_matches(raw) => notices.push(format!("missing: {raw}")),
            [] => {}
            _ => notices.push(format!(
                "ambiguous: {raw} ({})",
                matches
                    .iter()
                    .map(|index| review.files[*index].display_path())
                    .collect::<Vec<_>>()
                    .join(", ")
            )),
        }
    }
    // Keep Git's stable ordering within each review tier, not caller argument order.
    review.files = review
        .files
        .iter()
        .enumerate()
        .filter(|(index, _)| selected.contains(index))
        .map(|(_, file)| file.clone())
        .collect();
    review.insertions = review.files.iter().map(|file| file.insertions).sum();
    review.deletions = review.files.iter().map(|file| file.deletions).sum();
    review.diff_bytes = review.files.iter().map(|file| file.hunks.len()).sum();
    notices
}
