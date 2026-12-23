use super::batch::{git, text, DispatchBatch, Range};
use super::{Delivery, LandingProof};
use crate::worktree::{is_full_sha, CORE_GIT_TIMEOUT};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;

#[derive(PartialEq, Eq, Hash)]
struct Identity {
    email: Vec<u8>,
    subject: Vec<u8>,
}

pub(super) struct Change {
    identity: Identity,
    paths: Vec<Vec<u8>>,
}

impl Change {
    pub(super) fn new(email: &[u8], subject: &[u8]) -> Self {
        Self {
            identity: Identity {
                email: email.to_vec(),
                subject: subject.to_vec(),
            },
            paths: Vec::new(),
        }
    }

    pub(super) fn add_path(&mut self, path: &[u8]) {
        self.paths.push(path.to_vec());
    }

    fn branch_only(&self) -> bool {
        let marker = b"(branch-only)";
        self.identity
            .subject
            .windows(marker.len())
            .any(|part| part == marker)
    }
}

struct Commit {
    sha: String,
    time: i64,
    paths: Vec<Vec<u8>>,
}

type HistoryIndex = HashMap<Identity, Vec<Commit>>;

struct History {
    tips: Vec<String>,
    cutoff: i64,
    by_identity: HistoryIndex,
}

#[derive(Default)]
pub(super) struct SubjectProofs {
    history: Option<History>,
    post_base: HashMap<String, HashMap<String, bool>>, // base -> witness -> not an ancestor
}

impl SubjectProofs {
    pub(super) fn retain(&mut self, bases: &HashSet<&str>, oldest: Option<i64>) {
        self.post_base
            .retain(|base, _| bases.contains(base.as_str()));
        if oldest.is_none() {
            self.history = None;
        }
    }

    pub(super) fn witnesses(
        &mut self,
        repo: &str,
        batch: &DispatchBatch,
        base_times: &HashMap<String, i64>,
        deliveries: &HashMap<Range, Delivery>,
        proofs: &mut [Option<LandingProof>],
    ) -> Result<(), String> {
        let ranges = batch.ranges.iter().filter_map(|(index, range)| {
            let delivery = deliveries.get(range)?;
            (proofs[*index].is_none() && !delivery.changes.is_empty()).then_some((
                *index,
                &range.1,
                &delivery.changes,
            ))
        });
        let ranges: Vec<_> = ranges.collect();
        if ranges.is_empty() {
            return Ok(());
        }
        let deadline = Instant::now() + CORE_GIT_TIMEOUT;
        if self
            .history
            .as_ref()
            .is_none_or(|old| old.tips != batch.tips || old.cutoff > batch.cutoff)
        {
            self.history = Some(History {
                tips: batch.tips.clone(),
                cutoff: batch.cutoff,
                by_identity: read_history(repo, batch, deadline)?,
            });
        }
        let history = &self
            .history
            .as_ref()
            .expect("loaded subject history")
            .by_identity;
        let mut pending = BTreeMap::<&str, HashMap<&str, bool>>::new();
        let mut candidates = Vec::new();
        for (index, base, changes) in ranges {
            let mut matches = Vec::new();
            for change in changes {
                let optional = change.branch_only();
                let witnesses: Vec<_> = history
                    .get(&change.identity)
                    .into_iter()
                    .flatten()
                    .filter(|commit| commit.time >= base_times[base] && commit.sha != *base)
                    .filter(|commit| touches_same_file(&commit.paths, &change.paths))
                    .map(|commit| commit.sha.as_str())
                    .collect();
                if witnesses.is_empty() && !optional {
                    break;
                }
                matches.push((optional, witnesses));
            }
            if matches.len() != changes.len() {
                continue;
            }
            for witness in matches.iter().flat_map(|(_, witnesses)| witnesses) {
                if !self
                    .post_base
                    .get(base)
                    .is_some_and(|known| known.contains_key(*witness))
                {
                    pending
                        .entry(base.as_str())
                        .or_default()
                        .insert(witness, true);
                }
            }
            candidates.push((index, base, matches));
        }
        let ancestry = check_ancestry(repo, &mut pending, deadline);
        if ancestry.is_ok() {
            for (base, witnesses) in pending {
                self.post_base.entry(base.to_owned()).or_default().extend(
                    witnesses
                        .into_iter()
                        .map(|(sha, post_base)| (sha.to_owned(), post_base)),
                );
            }
        }
        for (index, base, matches) in candidates {
            let known = self.post_base.get(base);
            let mut commits = Vec::new();
            let all = matches.into_iter().all(|(optional, witnesses)| {
                if let Some(sha) = witnesses
                    .into_iter()
                    .find(|sha| known.and_then(|known| known.get(*sha)) == Some(&true))
                {
                    commits.push(sha.to_owned());
                    true
                } else {
                    optional
                }
            });
            // Require at least one post-base witness; a delivery cannot ship
            // solely because all its commits allow omission.
            if all && !commits.is_empty() {
                proofs[index] = Some(LandingProof::Subject(commits));
            }
        }
        ancestry
    }
}

fn touches_same_file(left: &[Vec<u8>], right: &[Vec<u8>]) -> bool {
    fn filename(path: &[u8]) -> &[u8] {
        path.rsplit(|&byte| byte == b'/').next().expect("filename")
    }

    left.iter()
        .any(|a| right.iter().any(|b| filename(a) == filename(b)))
}

fn read_history(
    repo: &str,
    batch: &DispatchBatch,
    deadline: Instant,
) -> Result<HistoryIndex, String> {
    // Filter by time without pruning traversal at an older child: a recent
    // commit can be on the second parent of a merge or behind a skewed clock.
    let since = format!("--since-as-filter=@{}", batch.cutoff);
    let mut args = vec![
        "log",
        &since,
        "--root",
        "--diff-merges=first-parent",
        "--no-relative",
        "--no-decorate",
        "--no-notes",
        "--no-show-signature",
        "--no-mailmap",
        "--encoding=UTF-8",
        "--no-color",
        "--no-ext-diff",
        "--ignore-submodules=none",
        "--find-renames",
        "--name-status",
        "-z",
        "--format=%x00%H%x00%ct%x00%ae%x00%s",
        "--end-of-options",
    ];
    args.extend(batch.tips.iter().map(String::as_str));
    args.push("--");
    let output = git(repo, &args, deadline)?;
    parse_history(&output).ok_or_else(|| "invalid subject proof Git log".into())
}

fn parse_history(output: &[u8]) -> Option<HistoryIndex> {
    if !output.is_empty() && !output.ends_with(b"\0") {
        return None;
    }
    let mut result = HistoryIndex::new();
    let mut current: Option<(Identity, Commit)> = None;
    let mut tokens = output.split(|&byte| byte == 0);
    while let Some(token) = tokens.next() {
        // Git inserts a newline before the first status, but paths and subjects
        // are separate NUL-delimited fields and must be kept verbatim.
        let token = token.strip_prefix(b"\n").unwrap_or(token);
        if token.is_empty() {
            continue;
        }
        if let Some(sha) = std::str::from_utf8(token)
            .ok()
            .filter(|sha| is_full_sha(sha))
        {
            let time = std::str::from_utf8(tokens.next()?).ok()?.parse().ok()?;
            let identity = Identity {
                email: tokens.next()?.to_vec(),
                subject: tokens.next()?.to_vec(),
            };
            let commit = Commit {
                sha: sha.to_owned(),
                time,
                paths: Vec::new(),
            };
            if let Some((key, commit)) = current.replace((identity, commit)) {
                result.entry(key).or_default().push(commit);
            }
        } else {
            let paths = &mut current.as_mut()?.1.paths;
            let count = match token {
                [b'A' | b'D' | b'M' | b'T' | b'U' | b'X' | b'B'] => 1,
                [b'R' | b'C', score @ ..]
                    if !score.is_empty() && score.iter().all(u8::is_ascii_digit) =>
                {
                    2
                }
                _ => return None,
            };
            for _ in 0..count {
                paths.push(tokens.next().filter(|path| !path.is_empty())?.to_vec());
            }
        }
    }
    if let Some((key, commit)) = current {
        result.entry(key).or_default().push(commit);
    }
    Some(result)
}

fn check_ancestry(
    repo: &str,
    pending: &mut BTreeMap<&str, HashMap<&str, bool>>,
    deadline: Instant,
) -> Result<(), String> {
    if pending.is_empty() {
        return Ok(());
    }
    let mut args = vec![
        "rev-list",
        "--parents",
        "--topo-order",
        "--no-abbrev-commit",
        "--end-of-options",
    ];
    args.extend(pending.keys().copied());
    args.push("--");
    let output = git(repo, &args, deadline)?;

    // Visit children before parents. Carry one bit per dispatch base so a
    // shared ancestor's parents only need to be traversed once for the batch.
    // The ancestry walk has no date filter: an old commit can hide a newer
    // ancestor when a repository's committer clocks went backwards.
    let words = pending.len().div_ceil(u64::BITS as usize);
    let bit = |index: usize| {
        (
            index / u64::BITS as usize,
            1 << (index % u64::BITS as usize),
        )
    };
    let mut frontier = HashMap::new();
    let mut witnesses: HashMap<_, Vec<_>> = HashMap::new();
    for (index, (&base, pairs)) in pending.iter_mut().enumerate() {
        let (word, mask) = bit(index);
        let mut bases = vec![0_u64; words];
        bases[word] = mask;
        frontier.insert(base, bases);
        for (&witness, post_base) in pairs {
            witnesses
                .entry(witness)
                .or_default()
                .push((word, mask, post_base));
        }
    }
    for line in text(&output)?.lines() {
        let mut commits = line.split(' ').peekable();
        let commit = commits.next().ok_or("missing subject ancestry commit")?;
        let Some(bases) = frontier.remove(commit) else {
            return Err("unexpected subject ancestry commit order".into());
        };
        if let Some(pairs) = witnesses.remove(commit) {
            for (word, mask, post_base) in pairs {
                *post_base = bases[word] & mask == 0;
            }
        }
        while let Some(parent) = commits.next() {
            match frontier.entry(parent) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    for (passed, &incoming) in entry.get_mut().iter_mut().zip(&bases) {
                        *passed |= incoming;
                    }
                }
                std::collections::hash_map::Entry::Vacant(entry) if commits.peek().is_none() => {
                    entry.insert(bases);
                    break;
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(bases.clone());
                }
            }
        }
    }
    if !frontier.is_empty() {
        return Err("incomplete subject ancestry walk".into());
    }
    Ok(())
}
