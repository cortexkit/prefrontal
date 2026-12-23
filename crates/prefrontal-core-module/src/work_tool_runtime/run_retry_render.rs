use std::collections::BTreeMap;

fn noun(count: usize, singular: &str, plural: &str) -> String {
    format!("{count} {}", if count == 1 { singular } else { plural })
}

pub(super) fn carried_paths(paths: &[&str]) -> String {
    let prefix = "Carried from the earlier execution: ";
    if paths.len() <= 5 {
        return format!("{prefix}{}", paths.join(", "));
    }

    let mut folders = BTreeMap::<&str, usize>::new();
    for path in paths {
        let depth = if path.starts_with(".cortexkit/internal-docs/") {
            4
        } else if path.starts_with(".cortexkit/scripts/") {
            3
        } else {
            path.split('/').count().saturating_sub(1).max(1)
        };
        let end = path
            .match_indices('/')
            .nth(depth - 1)
            .map_or(path.len(), |(i, _)| i);
        *folders.entry(&path[..end]).or_default() += 1;
    }
    let mut folders: Vec<_> = folders.into_iter().collect();
    folders.sort_by(|(a, ac), (b, bc)| bc.cmp(ac).then_with(|| a.cmp(b)));
    let shown = folders
        .iter()
        .take(5)
        .map(|(folder, count)| format!("{folder} ({count})"))
        .collect::<Vec<_>>()
        .join(", ");
    let remainder = if folders.len() > 5 {
        let count = folders.len() - 5;
        format!(
            ", and {count} more {}",
            if count == 1 { "folder" } else { "folders" }
        )
    } else {
        String::new()
    };
    format!(
        "{prefix}{} in {}: {shown}{remainder}",
        noun(paths.len(), "file", "files"),
        noun(folders.len(), "folder", "folders")
    )
}

pub(super) fn append_notices(lines: &mut Vec<String>, notices: &[&str]) {
    let mut other = Vec::new();
    for notice in notices {
        if !notice
            .lines()
            .any(|line| line.starts_with("Skipped files (left on disk in "))
        {
            other.push((*notice).to_owned());
            continue;
        }
        let mut rest = Vec::new();
        let mut skipped = Vec::new();
        let mut in_skipped = false;
        for line in notice.lines() {
            if line.starts_with("Skipped files (left on disk in ") {
                in_skipped = true;
            } else if line.starts_with("Branch tip moved since previous attempt ") {
                // The branch-tip warning follows the skipped-file report, but is not part of it.
                in_skipped = false;
            }
            if in_skipped {
                skipped.push(line);
            } else {
                rest.push(line);
            }
        }
        if !skipped.is_empty() {
            lines.push(skipped.join("\n"));
        }
        if !rest.is_empty() {
            other.push(rest.join("\n"));
        }
    }
    lines.extend(other);
}
