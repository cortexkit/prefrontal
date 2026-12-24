//! Index Git patch hunks by the file paths in the patch headers.

use std::collections::HashMap;

type FileHunks = HashMap<(String, Option<String>), String>;

pub(super) fn hunks_by_path(diff: &str) -> Result<FileHunks, String> {
    let starts = diff.match_indices("diff --git ").filter_map(|(start, _)| {
        (start == 0 || diff.as_bytes()[start - 1] == b'\n').then_some(start)
    });
    let mut starts = starts.peekable();
    let mut files = FileHunks::new();
    while let Some(start) = starts.next() {
        let patch = &diff[start..starts.peek().copied().unwrap_or(diff.len())];
        let (header, body) = patch.split_once('\n').unwrap_or((patch, ""));
        let hunk_start = body
            .starts_with("@@")
            .then_some(0)
            .or_else(|| body.find("\n@@").map(|offset| offset + 1));
        let (metadata, hunks) = body.split_at(hunk_start.unwrap_or(body.len()));
        let paths = patch_paths(header, metadata)
            .ok_or_else(|| format!("could not read git diff paths from {header:?}"))?;
        let file = files.entry(paths).or_default();
        // Git emits a type change as two patches for the same path. Join only
        // their hunks, not the headers of the second patch.
        if !hunks.is_empty() {
            if !file.is_empty() {
                file.push('\n');
            }
            file.push_str(hunks.trim_end_matches('\n'));
        }
    }
    Ok(files)
}

pub(super) fn take_hunks(
    files: &mut FileHunks,
    path: &str,
    old_path: Option<&str>,
) -> Result<String, String> {
    files
        .remove(&(path.to_owned(), old_path.map(str::to_owned)))
        .ok_or_else(|| format!("git diff has no patch for {path:?}"))
}

fn patch_paths(header: &str, metadata: &str) -> Option<(String, Option<String>)> {
    // Names containing spaces need not be quoted. The extended rename and
    // copy headers put each name on its own line, so the boundary is explicit.
    for (from, to) in [("rename from ", "rename to "), ("copy from ", "copy to ")] {
        let mut lines = metadata.split('\n');
        if let Some(old) = lines.find_map(|line| line.strip_prefix(from)) {
            let new = lines.next()?.strip_prefix(to)?;
            return Some((unquote_path(new), Some(unquote_path(old))));
        }
    }
    // All other files have the same path (and quoting) on each side, even
    // for adds and deletes. The a/ and b/ prefixes are fixed by the caller.
    let pair = header.strip_prefix("diff --git ")?;
    let (left, right) = pair.split_at_checked(pair.len() / 2)?;
    let left = unquote_path(left);
    let right = unquote_path(right.strip_prefix(' ')?);
    let old = left.strip_prefix("a/")?;
    let path = right.strip_prefix("b/")?;
    (old == path).then(|| (path.to_owned(), None))
}

fn unquote_path(path: &str) -> String {
    if path.starts_with('"') {
        crate::git_policy::quoted_path::unquote_porcelain_path(path)
    } else {
        path.to_owned()
    }
}
