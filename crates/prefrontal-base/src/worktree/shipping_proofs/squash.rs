use super::batch::{git as read_git, text, DispatchBatch, Range};
use super::LandingProof;
use crate::worktree::{
    git_commands::git_raw_with_input_until, git_failure, is_ancestor, is_full_sha, CORE_GIT_TIMEOUT,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Write;
use std::time::Instant;

struct Change {
    range: Range,
    time: i64,
}

struct History {
    tips: Vec<String>,
    cutoff: i64,
    changes: Vec<Change>,
}

#[derive(Default)]
pub(super) struct SquashProofs {
    history: Option<History>,
    main_ids: HashMap<String, (i64, Option<String>)>,
    delivery_ids: HashMap<Range, Option<String>>,
    post_base: HashMap<Range, bool>,
}

impl SquashProofs {
    pub(super) fn retain(
        &mut self,
        deliveries: &HashSet<Range>,
        bases: &HashSet<&str>,
        oldest: Option<i64>,
    ) {
        self.delivery_ids
            .retain(|range, _| deliveries.contains(range));
        self.post_base
            .retain(|(_, base), _| bases.contains(base.as_str()));
        if let Some(oldest) = oldest {
            self.main_ids.retain(|_, (time, _)| *time >= oldest);
        } else {
            self.main_ids.clear();
            self.history = None;
        }
    }

    pub(super) fn witnesses(
        &mut self,
        repo: &str,
        batch: &DispatchBatch,
        base_times: &HashMap<String, i64>,
        proofs: &mut [Option<LandingProof>],
    ) -> Result<(), String> {
        let DispatchBatch {
            ranges,
            tips,
            cutoff,
        } = batch;
        let cutoff = *cutoff;
        let deadline = Instant::now() + CORE_GIT_TIMEOUT;
        if self
            .history
            .as_ref()
            .is_none_or(|old| old.tips != *tips || old.cutoff > cutoff)
        {
            let since = format!("--since=@{cutoff}");
            let mut args = vec![
                "log",
                "--first-parent",
                &since,
                "--no-decorate",
                "--no-notes",
                "--no-show-signature",
                "--format=%H %P %ct",
                "--end-of-options",
            ];
            args.extend(tips.iter().map(String::as_str));
            args.push("--");
            let output = read_git(repo, &args, deadline)?;
            let mut changes = Vec::new();
            for line in text(&output)?.lines() {
                let (head, parent, time) = metadata(line)?;
                if let Some(parent) = parent {
                    changes.push(Change {
                        range: (head.to_owned(), parent.to_owned()),
                        time,
                    });
                }
            }
            self.history = Some(History {
                tips: tips.clone(),
                cutoff,
                changes,
            });
        }
        let changes = &self
            .history
            .as_ref()
            .expect("loaded squash history")
            .changes;
        // Do not read diffs for deliveries for which there is no candidate commit.
        let ranges: Vec<_> = ranges
            .iter()
            .filter(|(_, (_, base))| {
                changes
                    .iter()
                    .any(|change| change.time >= base_times[base] && change.range.0 != *base)
            })
            .collect();
        if ranges.is_empty() {
            return Ok(());
        }
        let candidates: Vec<_> = changes
            .iter()
            .filter(|change| change.time >= cutoff)
            .collect();
        let new_main: Vec<_> = candidates
            .iter()
            .copied()
            .filter(|change| !self.main_ids.contains_key(&change.range.0))
            .collect();
        let new_deliveries: Vec<_> = ranges
            .iter()
            .map(|(_, range)| range)
            .filter(|range| !self.delivery_ids.contains_key(*range))
            .collect();
        let pairs = new_main
            .iter()
            .map(|change| &change.range)
            .chain(new_deliveries.iter().copied())
            .collect();
        let mut ids = patch_ids(repo, pairs, deadline)?;
        for change in new_main {
            let id = ids.get(&change.range).cloned().flatten();
            self.main_ids
                .insert(change.range.0.clone(), (change.time, id));
        }
        for range in new_deliveries {
            self.delivery_ids
                .insert(range.clone(), ids.remove(range).flatten());
        }

        let mut by_patch: HashMap<_, Vec<_>> = HashMap::new();
        for change in candidates {
            if let Some((_, Some(id))) = self.main_ids.get(&change.range.0) {
                by_patch.entry(id).or_default().push(change);
            }
        }
        // A PR that squashes several deliveries into one patch won't match an
        // individual delivery. Leave it flagged until the owner updates the
        // settlement to name the combined landing commit.
        for (index, range) in ranges {
            let Some(matches) = self.delivery_ids[range]
                .as_ref()
                .and_then(|id| by_patch.get(id))
            else {
                continue;
            };
            let base = &range.1;
            for change in matches {
                let head = &change.range.0;
                if change.time < base_times[base] || head == base {
                    continue;
                }
                let key = (head.clone(), base.clone());
                let post_base = match self.post_base.get(&key) {
                    Some(&ok) => ok,
                    None => {
                        let ok = !is_ancestor(repo, head, base).map_err(|error| error.message)?;
                        self.post_base.insert(key, ok);
                        ok
                    }
                };
                if post_base {
                    proofs[*index] = Some(LandingProof::Squash(head.clone()));
                    break;
                }
            }
        }
        Ok(())
    }
}

fn patch_ids(
    repo: &str,
    ranges: BTreeSet<&Range>,
    deadline: Instant,
) -> Result<HashMap<Range, Option<String>>, String> {
    if ranges.is_empty() {
        return Ok(HashMap::new());
    }
    let mut input = String::new();
    let indices: HashMap<_, _> = ranges
        .iter()
        .enumerate()
        .map(|(index, (head, base))| {
            writeln!(input, "{head} {base}").expect("writing to a String");
            ((head.as_str(), base.as_str()), index)
        })
        .collect();
    // With --stdin each line supplies the parent Git should diff against. This
    // is the net delivery diff for arbitrary bases and the first-parent diff
    // for shipping commits, including merges. %P reports that supplied parent.
    let output = git(
        repo,
        &[
            "diff-tree",
            "--stdin",
            "-r",
            "-p",
            "--binary",
            "--full-index",
            "--always",
            "--no-notes",
            "--no-show-signature",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "--no-relative",
            "--ignore-submodules=none",
            "--submodule=short",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            "--format=commit %H %P",
        ],
        input.as_bytes(),
        deadline,
    )?;

    // Patch-id only returns one object ID per patch. Label each pair, rather
    // than just its tip, because a corrected base can change the delivery diff.
    let mut patch_input = Vec::with_capacity(output.len());
    let mut seen = HashSet::new();
    for line in output.split_inclusive(|&byte| byte == b'\n') {
        if let Some(header) = line.strip_prefix(b"commit ") {
            let pair = text(header)?
                .trim_end()
                .split_once(' ')
                .ok_or("invalid squash diff header")?;
            let &index = indices.get(&pair).ok_or("unexpected squash diff pair")?;
            if !seen.insert(index) {
                return Err("repeated squash diff pair".into());
            }
            patch_input.extend(format!("commit {:040x}\n", index + 1).bytes());
        } else {
            patch_input.extend_from_slice(line);
        }
    }
    if seen.len() != ranges.len() {
        return Err("missing squash diff pairs".into());
    }

    let output = git(repo, &["patch-id", "--stable"], &patch_input, deadline)?;
    let mut ids = vec![None; ranges.len()];
    for line in text(&output)?.lines() {
        let (id, label) = line.split_once(' ').ok_or("invalid squash patch ID line")?;
        let index = usize::from_str_radix(label, 16)
            .ok()
            .and_then(|label| label.checked_sub(1))
            .filter(|&index| index < ids.len())
            .ok_or("invalid squash patch label")?;
        if !is_full_sha(id) || ids[index].replace(id.to_owned()).is_some() {
            return Err("invalid or repeated squash patch ID".into());
        }
    }
    Ok(ranges.into_iter().cloned().zip(ids).collect())
}

fn metadata(line: &str) -> Result<(&str, Option<&str>, i64), String> {
    let mut fields = line.split_whitespace();
    let head = fields
        .next()
        .filter(|head| is_full_sha(head))
        .ok_or("invalid squash history commit")?;
    let time = fields
        .next_back()
        .and_then(|time| time.parse().ok())
        .ok_or("invalid squash commit timestamp")?;
    let parent = fields.next();
    if parent.is_some_and(|parent| !is_full_sha(parent)) {
        return Err("invalid squash history parent".into());
    }
    Ok((head, parent, time))
}

fn git(repo: &str, args: &[&str], input: &[u8], deadline: Instant) -> Result<Vec<u8>, String> {
    let output =
        git_raw_with_input_until(repo, args, input, deadline).map_err(|error| error.message)?;
    if !output.status.success() {
        return Err(format!(
            "git {} could not compare squash patches: {}",
            args[0],
            git_failure(&output)
        ));
    }
    Ok(output.stdout)
}
