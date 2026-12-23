use super::*;

pub(super) struct Rename {
    pub(super) to: String,
    pub(super) unchanged: bool,
}

pub(super) fn read(
    repo_path: &str,
    base: &str,
    tip: &str,
    merged: &str,
    paths: &SettlementDeliveryPaths,
    branch_paths: &[String],
) -> Result<BTreeMap<String, Rename>, Refusal> {
    if tip == merged || paths.delivery.is_empty() {
        return Ok(BTreeMap::new());
    }
    let output = git_raw(
        repo_path,
        &[
            "diff-tree",
            "-r",
            "--no-commit-id",
            "--raw",
            "--no-abbrev",
            "--no-relative",
            "--no-ext-diff",
            "--find-renames=50%",
            "--diff-filter=R",
            "-z",
            tip,
            merged,
            "--",
        ],
    )?;
    if !output.status.success() {
        return Err(Refusal::new(
            "containment_check_failed",
            git_failure(&output),
        ));
    }
    let mut renames = BTreeMap::new();
    let mut edited = Vec::new();
    let mut fields = output.stdout.split(|byte| *byte == 0);
    while let (Some(info), Some(from), Some(to)) = (fields.next(), fields.next(), fields.next()) {
        let (Ok(info), Ok(from), Ok(to)) = (
            std::str::from_utf8(info),
            std::str::from_utf8(from),
            std::str::from_utf8(to),
        ) else {
            continue;
        };
        // The destination may itself be a delivered deletion. Do not treat the
        // move as proof of that independent change.
        if !paths.delivery.contains(from)
            || !branch_paths.iter().any(|path| path == from)
            || paths.accepted.contains(to)
        {
            continue;
        }
        let metadata: Vec<_> = info
            .trim_start_matches(':')
            .split_ascii_whitespace()
            .collect();
        let [old_mode, new_mode, old_blob, new_blob, status] = metadata.as_slice() else {
            continue;
        };
        if !status.starts_with('R') || *new_mode == "160000" {
            continue;
        }
        // Git's similarity score can be 100 even for different blobs.
        let unchanged = old_blob == new_blob && old_mode == new_mode;
        if !unchanged {
            edited.push((from.to_string(), *new_mode, *new_blob));
        }
        renames.insert(
            from.to_string(),
            Rename {
                to: to.to_string(),
                unchanged,
            },
        );
    }
    if !edited.is_empty() {
        let paths: Vec<_> = edited.iter().map(|(from, ..)| from.clone()).collect();
        let base_tree = tree_entries_for_paths(repo_path, base, &paths)?;
        for (from, mode, blob) in edited {
            // Renaming a file back at its pre-delivery version is still an omission.
            if base_tree
                .get(&from)
                .is_some_and(|entry| entry.mode == mode && entry.object == blob)
            {
                renames.remove(&from);
            }
        }
    }
    Ok(renames)
}
