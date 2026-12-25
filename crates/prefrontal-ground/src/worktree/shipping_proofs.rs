//! Cached ancestry, cherry-pick, squash, and subject proofs for unshipped work.

use super::{
    git_failure, git_raw_until, is_ancestor_of_any, is_full_sha, resolve_commit_ref,
    CommitKeyedCache, Refusal, CORE_GIT_TIMEOUT,
};
use prefrontal_core::held_bytes;
use prefrontal_core::held_memory::{HeldBytes, Meter};
use std::collections::{hash_map::DefaultHasher, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

mod batch;
mod squash;
mod subject;
#[cfg(test)]
mod tests;

use batch::{DispatchBatch, Range};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LandingProof {
    Squash(String),
    Subject(Vec<String>),
}

impl LandingProof {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Squash(_) => "squash",
            Self::Subject(_) => "subject",
        }
    }

    pub fn witnesses(&self) -> &[String] {
        match self {
            Self::Squash(commit) => std::slice::from_ref(commit),
            Self::Subject(commits) => commits,
        }
    }
}

#[derive(Default)]
struct Headers {
    exact: HashSet<u64>,
    uncertain: HashSet<Option<u64>>,
}

impl Headers {
    fn insert(&mut self, patch: PatchPaths) {
        if patch.unknown.is_empty() {
            self.exact.insert(path_signature(patch.known));
        } else if let Some(path) = patch.known.first() {
            // A matching patch must touch this ordinary path whether or not Git
            // includes any of the uncertain records in its patch ID.
            self.uncertain.insert(Some(hash(path)));
        } else {
            // With no ordinary paths, Git can omit every uncertain record.
            self.uncertain.insert(None);
            self.uncertain
                .extend(patch.unknown.iter().map(|path| Some(hash(path))));
        }
    }

    fn may_match(&self, patch: &Header) -> bool {
        patch.may_match(
            |signature| self.exact.contains(&signature),
            |path| self.uncertain.contains(&path),
        )
    }
}

/// Numbers the headers that some tip has beyond the seed. Branches of one
/// repository mostly share the commits that the seed lacks, so a header is kept
/// here once and each tip keeps only which numbers it has.
#[derive(Default)]
struct HeaderNumbers {
    exact: HashMap<u64, u32>,
    uncertain: HashMap<Option<u64>, u32>,
}

#[derive(Default)]
struct TipHeaders {
    exact: NumberSet,
    uncertain: NumberSet,
}

impl HeaderNumbers {
    /// A tip is only asked about patches the seed can't match, so a header that
    /// the seed has too can never decide such a question and isn't kept.
    fn add(&mut self, tip: &mut TipHeaders, delta: Headers, seed: &Headers) {
        tip.exact.extend(numbers(
            &mut self.exact,
            delta.exact.difference(&seed.exact).copied(),
        ));
        tip.uncertain.extend(numbers(
            &mut self.uncertain,
            delta.uncertain.difference(&seed.uncertain).copied(),
        ));
    }

    fn may_match(&self, tip: &TipHeaders, patch: &Header) -> bool {
        patch.may_match(
            |signature| {
                self.exact
                    .get(&signature)
                    .is_some_and(|number| tip.exact.contains(*number))
            },
            |path| {
                self.uncertain
                    .get(&path)
                    .is_some_and(|number| tip.uncertain.contains(*number))
            },
        )
    }
}

fn numbers<K: Eq + Hash>(
    known: &mut HashMap<K, u32>,
    headers: impl Iterator<Item = K>,
) -> Vec<u32> {
    headers
        .map(|header| {
            let next = known.len() as u32;
            *known.entry(header).or_insert(next)
        })
        .collect()
}

/// A set of numbers as sorted 64-bit blocks, without the empty ones. Numbers are
/// given out in order, so the headers of one history lie next to each other: a
/// long shared history takes a few blocks, and a branch's own commits one or two.
#[derive(Default)]
struct NumberSet(Vec<(u32, u64)>);

impl NumberSet {
    fn extend(&mut self, mut numbers: Vec<u32>) {
        numbers.sort_unstable();
        for number in numbers {
            let (block, bit) = (number / 64, 1 << (number % 64));
            match self.0.binary_search_by_key(&block, |(block, _)| *block) {
                Ok(at) => self.0[at].1 |= bit,
                Err(at) => self.0.insert(at, (block, bit)),
            }
        }
        self.0.shrink_to_fit();
    }

    fn contains(&self, number: u32) -> bool {
        self.0
            .binary_search_by_key(&(number / 64), |(block, _)| *block)
            .is_ok_and(|at| self.0[at].1 & (1 << (number % 64)) != 0)
    }
}

struct Header {
    signature: u64,
    paths: Vec<u64>,
}

impl Header {
    fn may_match(
        &self,
        exact: impl Fn(u64) -> bool,
        uncertain: impl Fn(Option<u64>) -> bool,
    ) -> bool {
        exact(self.signature)
            || if self.paths.is_empty() {
                uncertain(None)
            } else {
                self.paths.iter().any(|path| uncertain(Some(*path)))
            }
    }
}

#[derive(Default)]
struct PatchPaths {
    known: Vec<Vec<u8>>,
    unknown: Vec<Vec<u8>>,
    subject: Option<subject::Change>,
}

#[derive(Default)]
struct Delivery {
    headers: Vec<Option<Header>>,
    changes: Vec<subject::Change>,
}

impl PatchPaths {
    fn delivery_header(self) -> Option<Header> {
        self.unknown.is_empty().then(|| Header {
            paths: self.known.iter().map(hash).collect(),
            signature: path_signature(self.known),
        })
    }
}

struct IndexedTip {
    commit: String,
    headers: Option<TipHeaders>,
}

#[derive(Default)]
enum Seed {
    #[default]
    Unread,
    Backoff {
        retry_at: Instant,
        delay: Duration,
    },
    Unsupported,
    Ready {
        commit: String,
        headers: Headers,
    },
}

impl Seed {
    fn load(&mut self, repo: &str, tip: &str) -> Option<(&str, &Headers)> {
        let next_delay = match self {
            Self::Unread => Some(Duration::from_secs(60)),
            Self::Backoff { retry_at, delay } if Instant::now() >= *retry_at => {
                Some((*delay * 2).min(Duration::from_secs(30 * 60)))
            }
            _ => None,
        };
        if let Some(delay) = next_delay {
            *self = match index_headers(repo, tip, &[]) {
                Ok(headers) => Self::Ready {
                    commit: tip.to_owned(),
                    headers,
                },
                // Many deliveries share a seed, so retry a failed read at most
                // once per backoff window across all of them.
                Err(HeaderError::Read) => Self::Backoff {
                    retry_at: Instant::now() + delay,
                    delay,
                },
                Err(HeaderError::Format) => Self::Unsupported,
            };
        }
        match self {
            Self::Ready { commit, headers } => Some((commit, headers)),
            _ => None,
        }
    }
}

#[derive(Default)]
pub struct ShippingProofs {
    remapped_graph: bool,
    seed: Seed,
    tips: HashMap<String, IndexedTip>,
    numbers: HeaderNumbers,
    deliveries: HashMap<Range, Delivery>,
    base_times: HashMap<String, i64>,
    squash: squash::SquashProofs,
    subject: subject::SubjectProofs,
}

held_bytes!(Headers { exact, uncertain });
held_bytes!(HeaderNumbers { exact, uncertain });
held_bytes!(TipHeaders { exact, uncertain });
held_bytes!(NumberSet { 0 });
held_bytes!(IndexedTip { commit, headers });
held_bytes!(Header { paths });
held_bytes!(Delivery { headers });
held_bytes!(ShippingProofs {
    seed,
    tips,
    numbers,
    deliveries,
    base_times
});

impl HeldBytes for Seed {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        match self {
            Self::Ready { commit, headers } => commit.held_bytes(meter) + headers.held_bytes(meter),
            _ => 0,
        }
    }
}

impl ShippingProofs {
    pub fn set_remapped_graph(&mut self, remapped_graph: bool) {
        if remapped_graph {
            *self = Self {
                remapped_graph,
                ..Self::default()
            };
        } else {
            self.remapped_graph = false;
        }
    }

    pub fn retain(&mut self, deliveries: &HashSet<(String, String)>, refs: &HashSet<String>) {
        self.deliveries.retain(|key, _| deliveries.contains(key));
        self.tips.retain(|name, _| refs.contains(name));
        let bases: HashSet<_> = deliveries.iter().map(|(_, base)| base.as_str()).collect();
        self.base_times
            .retain(|base, _| bases.contains(base.as_str()));
        let oldest = self.base_times.values().min().copied();
        self.squash.retain(deliveries, &bases, oldest);
        self.subject.retain(&bases, oldest);
    }

    pub fn landing_witnesses(
        &mut self,
        repo: &str,
        deliveries: &[(&str, &str)],
        tips: &[(String, String)],
    ) -> Result<Vec<Option<LandingProof>>, String> {
        let mut proofs = vec![None; deliveries.len()];
        if self.remapped_graph {
            return Ok(proofs);
        }
        let Some(batch) = DispatchBatch::load(repo, deliveries, tips, &mut self.base_times)? else {
            return Ok(proofs);
        };
        match self
            .squash
            .witnesses(repo, &batch, &self.base_times, &mut proofs)
        {
            Ok(()) => {}
            Err(error) => tracing::warn!(repo, %error, "unshipped work squash proof failed"),
        }
        if let Err(error) = self.subject.witnesses(
            repo,
            &batch,
            &self.base_times,
            &self.deliveries,
            &mut proofs,
        ) {
            tracing::warn!(repo, %error, "unshipped work subject proof failed");
        }
        Ok(proofs)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn expire_seed_backoff_for_test(&mut self) {
        let Seed::Backoff { retry_at, .. } = &mut self.seed else {
            panic!("expected a shipping seed read to be in backoff");
        };
        *retry_at = Instant::now();
    }

    pub fn contains(
        &mut self,
        repo: &str,
        recorded: &str,
        tips: &[(String, String)],
        base: Option<&str>,
    ) -> Result<bool, String> {
        let ancestry =
            |tips| is_ancestor_of_any(repo, recorded, tips).map_err(|error| error.message);
        let exact_patches = |tips| {
            is_patch_equivalent_to_any(repo, recorded, base, tips).map_err(|error| error.message)
        };
        if self.remapped_graph {
            return Ok(ancestry(tips)? || exact_patches(tips)?);
        }
        let Some(base) = base.filter(|base| is_full_sha(base) && is_full_sha(recorded)) else {
            return Ok(ancestry(tips)? || exact_patches(tips)?);
        };
        let key = (recorded.to_ascii_lowercase(), base.to_ascii_lowercase());
        let checked_ancestry = !self.deliveries.contains_key(&key);
        if checked_ancestry && ancestry(tips)? {
            return Ok(true);
        }
        if checked_ancestry {
            let mut delivery = Delivery::default();
            if read_headers(repo, &key.0, &[&key.1], true, |mut patch| {
                delivery.changes.extend(patch.subject.take());
                delivery.headers.push(patch.delivery_header());
            })
            .is_err()
            {
                return exact_patches(tips);
            }
            self.deliveries.insert(key.clone(), delivery);
        }
        let headers = &self.deliveries[&key].headers;
        if headers.is_empty() {
            // A merge-only or empty revision range cannot prove anything about ancestry.
            return if checked_ancestry {
                Ok(false)
            } else {
                ancestry(tips)
            };
        }

        let Some((_, first_tip)) = tips.first() else {
            return Ok(false);
        };
        let Some((seed_commit, common)) = self.seed.load(repo, first_tip) else {
            return Ok((!checked_ancestry && ancestry(tips)?) || exact_patches(tips)?);
        };
        let missing: Vec<_> = headers
            .iter()
            .flatten()
            .filter(|header| !common.may_match(header))
            .collect();
        let possible: Vec<_> = tips
            .iter()
            .filter(|(name, tip)| {
                if missing.is_empty() {
                    return true;
                }
                let indexed = self.tips.entry(name.clone()).or_insert_with(|| IndexedTip {
                    commit: seed_commit.to_owned(),
                    headers: Some(TipHeaders::default()),
                });
                if indexed.commit != *tip {
                    let mut exclude = vec![seed_commit];
                    if indexed.headers.is_some() && indexed.commit != seed_commit {
                        exclude.push(&indexed.commit);
                    }
                    indexed.headers = index_headers(repo, tip, &exclude).ok().map(|delta| {
                        let mut accumulated = indexed.headers.take().unwrap_or_default();
                        self.numbers.add(&mut accumulated, delta, common);
                        accumulated
                    });
                    indexed.commit.clone_from(tip);
                }
                indexed.headers.as_ref().is_none_or(|delta| {
                    missing
                        .iter()
                        .all(|header| self.numbers.may_match(delta, header))
                })
            })
            .cloned()
            .collect();
        if possible.is_empty() {
            // A missing header also rules out ancestry: an ancestor's non-merge
            // commits are all in the tip's history, whatever their patch IDs.
            return Ok(false);
        }
        Ok((!checked_ancestry && ancestry(&possible)?) || exact_patches(&possible)?)
    }
}

// Every tip index covers its entire reachable history: reuse a shared seed and
// add only commits not previously seen. After a force push, retaining old
// headers can cause extra exact checks, never a false proof of shipping.
fn index_headers(repo: &str, include: &str, exclude: &[&str]) -> Result<Headers, HeaderError> {
    let mut headers = Headers::default();
    read_headers(repo, include, exclude, false, |patch| headers.insert(patch))?;
    Ok(headers)
}

enum HeaderError {
    Read,
    Format,
}

fn read_headers(
    repo: &str,
    include: &str,
    exclude: &[&str],
    with_subject: bool,
    emit: impl FnMut(PatchPaths),
) -> Result<(), HeaderError> {
    if !is_full_sha(include) || !exclude.iter().all(|id| is_full_sha(id)) {
        return Err(HeaderError::Format);
    }
    let excluded: Vec<_> = exclude.iter().map(|id| format!("^{id}")).collect();
    let mut args = vec![
        "log",
        "--root",
        "--no-merges",
        "--no-renames",
        "--no-relative",
        "--no-decorate",
        "--no-notes",
        "--no-show-signature",
        "--no-mailmap",
        "--encoding=UTF-8",
        "--ignore-submodules=none",
        if with_subject {
            "--format=%x00%H%x00%ae%x00%s"
        } else {
            "--format=%x00%H%x00"
        },
        "--raw",
        "-z",
        "--end-of-options",
        include,
    ];
    args.extend(excluded.iter().map(String::as_str));
    args.push("--");
    let output = git_raw_until(repo, &args, Instant::now() + Duration::from_secs(10))
        .map_err(|_| HeaderError::Read)?;
    if !output.status.success() {
        return Err(HeaderError::Read);
    }
    parse_headers(&output.stdout, with_subject, emit).ok_or(HeaderError::Format)
}

fn parse_headers(
    output: &[u8],
    with_subject: bool,
    mut emit: impl FnMut(PatchPaths),
) -> Option<()> {
    if !output.is_empty() && !output.ends_with(b"\0") {
        return None;
    }
    let mut patch: Option<PatchPaths> = None;
    let mut tokens = output.split(|byte| *byte == 0);
    while let Some(token) = tokens.next() {
        let token = token.strip_prefix(b"\n").unwrap_or(token);
        if token.is_empty() {
            continue;
        }
        if token.starts_with(b":") {
            let mut fields = token[1..].split(|byte| *byte == b' ');
            let (old, new, status) = (fields.next()?, fields.next()?, fields.nth(2)?);
            if fields.next().is_some() {
                return None;
            }
            let [kind, score @ ..] = status else {
                return None;
            };
            // Only consume records whose path count we can determine. Git
            // cannot normally emit rename/copy records with --no-renames.
            let count = match kind {
                b'A' | b'D' | b'M' | b'T' | b'U' | b'X' | b'B' if score.is_empty() => 1,
                b'C' | b'R' if !score.is_empty() && score.iter().all(u8::is_ascii_digit) => 2,
                _ => return None,
            };
            let ordinary_mode =
                |mode: &[u8]| matches!(mode, b"000000" | b"100644" | b"100755" | b"120000");
            let patch = patch.as_mut()?;
            let paths = if matches!(kind, b'A' | b'D' | b'M' | b'T')
                && ordinary_mode(old)
                && ordinary_mode(new)
            {
                &mut patch.known
            } else {
                // In particular, submodule diff config can hide a gitlink
                // from Git's patch ID even though --raw lists its path.
                &mut patch.unknown
            };
            for _ in 0..count {
                let path = tokens.next().filter(|path| !path.is_empty())?;
                if let Some(subject) = &mut patch.subject {
                    // Raw delivery diffs list both sides of a rename as an
                    // added and a deleted path, without changing patch checks.
                    subject.add_path(path);
                }
                // Git's internal patch ID removes whitespace from paths too.
                paths.push(
                    path.iter()
                        .copied()
                        .filter(|byte| !matches!(byte, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c))
                        .collect(),
                );
            }
        } else if std::str::from_utf8(token).is_ok_and(is_full_sha) {
            let next = PatchPaths {
                subject: if with_subject {
                    Some(subject::Change::new(tokens.next()?, tokens.next()?))
                } else {
                    None
                },
                ..PatchPaths::default()
            };
            if let Some(patch) = patch.replace(next) {
                emit(patch);
            }
        } else {
            return None;
        }
    }
    if let Some(patch) = patch {
        emit(patch);
    }
    Some(())
}

fn path_signature(mut paths: Vec<Vec<u8>>) -> u64 {
    paths.sort_unstable();
    hash(&paths)
}

fn hash(value: &impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

/// Check a delivery's non-merge patches against each shipping tip independently.
/// Call only after ancestry fails: cherry-picking preserves patches, not commit IDs.
pub fn is_patch_equivalent_to_any(
    repo_path: &str,
    recorded: &str,
    dispatch_base: Option<&str>,
    tips: &[(String, String)],
) -> Result<bool, Refusal> {
    static CACHE: OnceLock<Mutex<CommitKeyedCache<bool>>> = OnceLock::new();
    let deadline = Instant::now() + CORE_GIT_TIMEOUT;
    let freeze = |reference: &str, role| {
        if is_full_sha(reference) {
            Ok(reference.to_owned())
        } else {
            resolve_commit_ref(repo_path, reference, role)
        }
    };
    let recorded = freeze(recorded, "delivery ref")?;
    let dispatch_base = dispatch_base
        .map(|base| freeze(base, "dispatch base"))
        .transpose()?;
    let run = |args: &[&str]| {
        let output = git_raw_until(repo_path, args, deadline)?;
        if !output.status.success() {
            return Err(Refusal::new(
                "patch_check_failed",
                format!(
                    "git could not compare delivery patches: {}",
                    git_failure(&output)
                ),
            ));
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    };
    let descendants: BTreeSet<&str> = tips.iter().map(|(_, tip)| tip.as_str()).collect();
    if descendants.is_empty() {
        resolve_commit_ref(repo_path, &recorded, "delivery ref")?;
        if let Some(base) = &dispatch_base {
            resolve_commit_ref(repo_path, base, "dispatch base")?;
        }
    }
    let mut nonempty_ranges = HashMap::new();
    for tip in descendants {
        let tip = freeze(tip, "shipping ref")?;
        // Shipping refs change independently. Retain each exact comparison even
        // when another branch moves or the same tip acquires a different name.
        let key = vec![
            repo_path.to_owned(),
            recorded.clone(),
            dispatch_base.clone().unwrap_or_default(),
            tip.clone(),
        ];
        if let Some(shipped) = CommitKeyedCache::get(&CACHE, &key) {
            if shipped {
                return Ok(true);
            }
            continue;
        }
        let base = match &dispatch_base {
            Some(base) => base.clone(),
            None => run(&["merge-base", &recorded, &tip])?.trim().to_owned(),
        };
        let nonempty = match nonempty_ranges.get(&base) {
            Some(&nonempty) => nonempty,
            None => {
                // An empty or merge-only range cannot establish shipping even
                // when cherry prints nothing. Tips with the same base share it.
                let nonempty = !run(&[
                    "rev-list",
                    "--no-merges",
                    "--max-count=1",
                    &recorded,
                    &format!("^{base}"),
                    "--",
                ])?
                .trim()
                .is_empty();
                nonempty_ranges.insert(base.clone(), nonempty);
                nonempty
            }
        };
        if !nonempty {
            CommitKeyedCache::put(&CACHE, key, false, 1);
            continue;
        }
        let cherry = run(&["cherry", &tip, &recorded, &base])?;
        let shipped = !cherry.lines().any(|line| line.starts_with('+'));
        CommitKeyedCache::put(&CACHE, key, shipped, 1);
        if shipped {
            return Ok(true);
        }
    }
    Ok(false)
}
