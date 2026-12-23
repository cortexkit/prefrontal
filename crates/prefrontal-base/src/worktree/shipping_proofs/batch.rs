use crate::worktree::{git_failure, git_raw_until, is_full_sha, CORE_GIT_TIMEOUT};
use std::collections::{BTreeSet, HashMap};
use std::time::Instant;

pub(super) type Range = (String, String); // (tip, base)

pub(super) struct DispatchBatch {
    pub(super) ranges: Vec<(usize, Range)>,
    pub(super) tips: Vec<String>,
    pub(super) cutoff: i64,
}

impl DispatchBatch {
    pub(super) fn load(
        repo: &str,
        deliveries: &[(&str, &str)],
        tips: &[(String, String)],
        base_times: &mut HashMap<String, i64>,
    ) -> Result<Option<Self>, String> {
        let ranges: Vec<_> = deliveries
            .iter()
            .enumerate()
            .filter(|(_, (tip, base))| {
                is_full_sha(tip) && is_full_sha(base) && !tip.eq_ignore_ascii_case(base)
            })
            .map(|(index, (tip, base))| {
                (index, (tip.to_ascii_lowercase(), base.to_ascii_lowercase()))
            })
            .collect();
        if ranges.is_empty() || tips.is_empty() || tips.iter().any(|(_, tip)| !is_full_sha(tip)) {
            return Ok(None);
        }
        let new_bases: BTreeSet<_> = ranges
            .iter()
            .map(|(_, (_, base))| base.as_str())
            .filter(|base| !base_times.contains_key(*base))
            .collect();
        if !new_bases.is_empty() {
            // Unlike show, log can read commit metadata without opening the trees.
            let mut args = vec![
                "log",
                "--no-walk",
                "--no-patch",
                "--no-decorate",
                "--no-notes",
                "--no-show-signature",
                "--format=%H %ct",
                "--end-of-options",
            ];
            args.extend(new_bases);
            args.push("--");
            let output = git(repo, &args, Instant::now() + CORE_GIT_TIMEOUT)?;
            for line in text(&output)?.lines() {
                let (head, time) = line
                    .split_once(' ')
                    .ok_or("invalid dispatch base metadata")?;
                if !is_full_sha(head) {
                    return Err("invalid dispatch base commit".into());
                }
                base_times.insert(
                    head.to_owned(),
                    time.parse()
                        .map_err(|_| "invalid dispatch base timestamp")?,
                );
            }
        }

        // Keep equal timestamps (Git records seconds); each proof checks ancestry
        // so older work already in the dispatch base cannot count as a landing.
        let cutoff = ranges.iter().try_fold(i64::MAX, |oldest, (_, (_, base))| {
            base_times
                .get(base)
                .map(|&time| oldest.min(time))
                .ok_or("missing dispatch base timestamp")
        })?;
        let tips = tips
            .iter()
            .map(|(_, tip)| tip.to_ascii_lowercase())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        Ok(Some(Self {
            ranges,
            tips,
            cutoff,
        }))
    }
}

pub(super) fn text(output: &[u8]) -> Result<&str, String> {
    std::str::from_utf8(output).map_err(|error| format!("invalid shipping proof metadata: {error}"))
}

pub(super) fn git(repo: &str, args: &[&str], deadline: Instant) -> Result<Vec<u8>, String> {
    let output = git_raw_until(repo, args, deadline).map_err(|error| error.message)?;
    if !output.status.success() {
        return Err(format!(
            "git {} could not read shipping proof evidence: {}",
            args[0],
            git_failure(&output)
        ));
    }
    Ok(output.stdout)
}
