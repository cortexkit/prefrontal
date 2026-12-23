//! Bounded idle and byte-budget cleanup for legacy and current Rust seed stores,
//! including folders an interrupted promotion left beside a seed.

use super::SeedStore;
use crate::disk_truth::{file_identity, FileIdentity};
use std::collections::{HashMap, HashSet};
use std::fs::{self, ReadDir};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

const IDLE_MS: i64 = 14 * 24 * 60 * 60 * 1000;
const GLOBAL_BYTES: u64 = 32 * 1024 * 1024 * 1024;
const STAT_BUDGET: usize = 65_536;
const EVICTION_BUDGET: usize = 4;

fn is_seed_key(name: &str) -> bool {
    name.len() == 16 && name.bytes().all(|ch| ch.is_ascii_hexdigit())
}

/// The seed key of a folder a promotion stages or retires beside that seed:
/// `<key>.incoming-N` or `<key>.retired-N` (see `promote_inner`).
fn promotion_folder_key(name: &str) -> Option<&str> {
    let (key, suffix) = name.split_once('.')?;
    let nonce = suffix
        .strip_prefix("incoming-")
        .or_else(|| suffix.strip_prefix("retired-"))?;
    (is_seed_key(key) && !nonce.is_empty() && nonce.bytes().all(|ch| ch.is_ascii_digit()))
        .then_some(key)
}

#[derive(PartialEq, Eq)]
struct Seed {
    path: PathBuf,
    identity: FileIdentity,
    used_at: i64,
}

impl Seed {
    fn read(path: PathBuf) -> Option<Self> {
        if !fs::symlink_metadata(&path).ok()?.is_dir() {
            return None;
        }
        let identity = file_identity(&path).ok()?;
        let receipt = SeedStore::read_receipt(&path).ok()??;
        let used_at = match fs::read_to_string(path.join(".last-used")) {
            Ok(body) => body.parse::<i64>().ok()?.max(receipt.finished_at),
            Err(error) if error.kind() == io::ErrorKind::NotFound => receipt.finished_at,
            Err(_) => return None,
        };
        Some(Self {
            path,
            identity,
            used_at,
        })
    }

    fn evict(&self) -> bool {
        let Some(directory) = self.path.parent() else {
            return false;
        };
        let Some(key) = self.path.file_name().and_then(|name| name.to_str()) else {
            return false;
        };
        if directory.canonicalize().ok().as_deref() != Some(directory) {
            return false;
        }
        let Ok(_lock) = SeedStore::lock_key(directory, key) else {
            return false;
        };
        if Self::read(self.path.clone()).as_ref() != Some(self) {
            return false;
        }
        match fs::remove_dir_all(&self.path) {
            Ok(()) => true,
            Err(error) => {
                eprintln!(
                    "[{}] a Rust build cache couldn't be removed, so it stays in place path={}: {error}",
                    prefrontal_core::MODULE_ID,
                    self.path.display()
                );
                false
            }
        }
    }
}

/// A promotion folder that no promotion in this process claims. A promotion
/// claims `incoming` and `retired` by name before creating them and releases
/// each claim only after the folder has been renamed into place or deleted
/// (`super::promotion_in_flight`). It also holds the seed lock for its key
/// while it fills `incoming`, which keeps this sweep off a folder another
/// process is filling. An unclaimed folder whose key lock this sweep holds is
/// therefore left over from an interrupted promotion: it is no seed and nothing
/// reads it.
#[derive(PartialEq, Eq)]
struct Leftover {
    path: PathBuf,
    identity: FileIdentity,
}

impl Leftover {
    fn read(path: PathBuf) -> Option<Self> {
        let name = path.file_name()?;
        promotion_folder_key(name.to_str()?)?;
        if super::promotion_in_flight(name) {
            return None;
        }
        if !fs::symlink_metadata(&path).ok()?.is_dir() {
            return None;
        }
        let identity = file_identity(&path).ok()?;
        Some(Self { path, identity })
    }

    fn remove(&self) -> bool {
        let Some(directory) = self.path.parent() else {
            return false;
        };
        let Some(key) = self
            .path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(promotion_folder_key)
        else {
            return false;
        };
        if directory.canonicalize().ok().as_deref() != Some(directory) {
            return false;
        }
        let Ok(_lock) = SeedStore::lock_key(directory, key) else {
            return false;
        };
        // Read again under the lock, so a claim taken since the listing is seen.
        if Self::read(self.path.clone()).as_ref() != Some(self) {
            return false;
        }
        match fs::remove_dir_all(&self.path) {
            Ok(()) => true,
            Err(error) => {
                eprintln!(
                    "[{}] a folder left by an interrupted Rust build cache update couldn't be removed, so it stays in place and counts against the cache's size limit path={}: {error}",
                    prefrontal_core::MODULE_ID,
                    self.path.display()
                );
                false
            }
        }
    }
}

struct SizeScan {
    identity: FileIdentity,
    bytes: u64,
    pending: Vec<ReadDir>,
}

impl SizeScan {
    fn start(path: &Path, identity: FileIdentity) -> io::Result<Self> {
        Ok(Self {
            identity,
            bytes: 0,
            pending: vec![fs::read_dir(path)?],
        })
    }

    fn measure(&mut self, budget: &mut usize) -> io::Result<Option<u64>> {
        while let Some(directory) = self.pending.last_mut() {
            if *budget == 0 {
                return Ok(None);
            }
            *budget -= 1;
            match directory.next().transpose()? {
                Some(entry) => {
                    let meta = fs::symlink_metadata(entry.path())?;
                    if meta.is_dir() {
                        self.pending.push(fs::read_dir(entry.path())?);
                    } else if meta.is_file() {
                        // Logical bytes count sparse files and copy-on-write clones rather than
                        // guessing how many physical blocks are exclusively owned by a seed.
                        self.bytes = self.bytes.saturating_add(meta.len());
                    }
                }
                None => {
                    self.pending.pop();
                }
            }
        }
        Ok(Some(self.bytes))
    }
}

type Census = HashMap<PathBuf, SizeScan>;

pub fn sweep(root: &Path, containers: &[(PathBuf, PathBuf)], now: i64) {
    sweep_with_budget(root, containers, now, GLOBAL_BYTES);
}

pub(super) fn sweep_with_budget(
    root: &Path,
    containers: &[(PathBuf, PathBuf)],
    now: i64,
    global_bytes: u64,
) {
    let Ok(root) = root.canonicalize() else {
        return;
    };
    let directories = containers
        .iter()
        .map(|(_, physical)| physical.join(".rust-build-seeds"))
        .collect::<HashSet<_>>();
    let mut seeds = Vec::new();
    let mut leftovers = Vec::new();
    for entry in directories
        .into_iter()
        .filter(|directory| directory.canonicalize().ok().as_deref() == Some(directory))
        .filter_map(|directory| fs::read_dir(directory).ok())
        .flatten()
        .filter_map(Result::ok)
    {
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if is_seed_key(&name) {
            seeds.extend(Seed::read(entry.path()));
        } else if promotion_folder_key(&name).is_some() {
            leftovers.extend(Leftover::read(entry.path()));
        }
    }
    seeds.sort_unstable_by(|a, b| (a.used_at, &a.path).cmp(&(b.used_at, &b.path)));
    leftovers.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    let mut evictions = EVICTION_BUDGET;
    // A leftover is never a seed anyone can clone, so it goes before any seed.
    // One that stays (its key is busy, the budget ran out, or removal failed)
    // is measured below and counts against the byte budget until it is gone.
    leftovers.retain(|leftover| {
        if evictions == 0 || !leftover.remove() {
            return true;
        }
        evictions -= 1;
        false
    });
    let mut already_tried = HashSet::new();
    seeds.retain(|seed| {
        if evictions == 0 || now.saturating_sub(seed.used_at) < IDLE_MS {
            return true;
        }
        already_tried.insert(seed.path.clone());
        if !seed.evict() {
            return true;
        }
        evictions -= 1;
        false
    });
    static CENSUSES: OnceLock<Mutex<HashMap<PathBuf, Census>>> = OnceLock::new();
    let mut censuses = CENSUSES.get_or_init(Default::default).lock().unwrap();
    if censuses.len() >= 16 && !censuses.contains_key(&root) {
        censuses.clear();
    }
    let scans = censuses.entry(root).or_default();
    let paths = seeds
        .iter()
        .map(|seed| &seed.path)
        .chain(leftovers.iter().map(|leftover| &leftover.path))
        .collect::<HashSet<_>>();
    scans.retain(|path, _| paths.contains(path));
    if evictions == 0 {
        return;
    }
    let mut stat_budget = STAT_BUDGET;
    let mut sized = Vec::new();
    let mut leftover_bytes = 0u64;
    let mut sized_leftovers = 0;
    let entries = seeds
        .iter()
        .map(|seed| (&seed.path, seed.identity, Some(seed)))
        .chain(
            leftovers
                .iter()
                .map(|leftover| (&leftover.path, leftover.identity, None)),
        );
    for (path, identity, seed) in entries {
        if scans
            .get(path)
            .is_some_and(|scan| scan.identity != identity)
        {
            scans.remove(path);
        }
        if !scans.contains_key(path) {
            if stat_budget == 0 {
                break;
            }
            let Ok(scan) = SizeScan::start(path, identity) else {
                continue;
            };
            scans.insert(path.clone(), scan);
        }
        match scans.get_mut(path).unwrap().measure(&mut stat_budget) {
            Ok(Some(bytes)) => match seed {
                Some(seed) => sized.push((seed, bytes)),
                None => {
                    leftover_bytes = leftover_bytes.saturating_add(bytes);
                    sized_leftovers += 1;
                }
            },
            Ok(None) => break,
            Err(_) => {
                scans.remove(path);
            }
        }
    }
    // Wait for a full inventory before choosing a least-recently-used victim. An incomplete
    // traversal resumes next pass. Installing a new finished target replaces the seed directory,
    // so its filesystem identity changes and the next pass measures it again.
    if sized.len() != seeds.len() || sized_leftovers != leftovers.len() {
        return;
    }
    let mut total = sized.iter().fold(leftover_bytes, |total, (_, bytes)| {
        total.saturating_add(*bytes)
    });
    for (seed, bytes) in sized {
        if total <= global_bytes || evictions == 0 {
            break;
        }
        if !already_tried.contains(&seed.path) && seed.evict() {
            total = total.saturating_sub(bytes);
            scans.remove(&seed.path);
            evictions -= 1;
        }
    }
}

#[cfg(test)]
mod leftover_tests {
    use super::*;

    fn write_seed(dir: &Path, finished_at: i64) {
        fs::create_dir_all(dir.join("target/debug/deps")).unwrap();
        fs::write(
            dir.join("target/debug/deps/libfixture.rlib"),
            vec![0_u8; 4096],
        )
        .unwrap();
        fs::write(
            dir.join("receipt.json"),
            serde_json::to_vec(&serde_json::json!({
                "sourceTask": "task", "baseCommit": "base", "lockDigest": null,
                "finishedAt": finished_at, "sourcePath": "/worker/target",
            }))
            .unwrap(),
        )
        .unwrap();
    }

    /// `promote` renames the old seed to `<key>.retired-N` and deletes it on a
    /// detached thread, and stages the new one in `<key>.incoming-N`. A process
    /// that stops before either finishes leaves that directory behind. The
    /// janitor's sweep is the only cleanup of `.rust-build-seeds`, so it must
    /// remove those leftovers once they are idle, as it does for a seed.
    #[test]
    fn seed_directories_left_by_an_interrupted_promotion_are_swept() {
        let scratch = prefrontal_test_support::ScratchDir::new("rust-seed-leftovers");
        let root = scratch.path().canonicalize().unwrap();
        let container = root.join("repository");
        let seeds = container.join(".rust-build-seeds");
        let key = "0123456789abcdef";
        write_seed(&seeds.join(key), 1);
        write_seed(&seeds.join(format!("{key}.retired-7")), 1);
        write_seed(&seeds.join(format!("{key}.incoming-8")), 2);

        let now = 2 + 2 * IDLE_MS;
        sweep(&root, &[(container.clone(), container.clone())], now);

        assert!(
            !seeds.join(key).exists(),
            "an idle seed is evicted by the same sweep"
        );
        let mut left: Vec<_> = fs::read_dir(&seeds)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| !name.ends_with(".lock"))
            .collect();
        left.sort();
        assert!(
            left.is_empty(),
            "seed directories left by an interrupted promotion are never removed: {left:?}"
        );
    }

    /// A leftover the sweep cannot remove yet (here its key's seed lock is
    /// busy) still occupies disk, so its bytes count against the seed budget
    /// and push the least recently used seed out.
    #[test]
    fn a_leftover_that_cannot_be_removed_counts_against_the_seed_budget() {
        let scratch = prefrontal_test_support::ScratchDir::new("rust-seed-leftover-budget");
        let root = scratch.path().canonicalize().unwrap();
        let container = root.join("repository");
        let seeds = container.join(".rust-build-seeds");
        let containers = [(container.clone(), container.clone())];
        let (busy, kept) = ("aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb");
        let now = 1_000;
        write_seed(&seeds.join(kept), now);
        let budget = 512 * 1024;

        sweep_with_budget(&root, &containers, now, budget);
        assert!(seeds.join(kept).exists(), "the seed alone fits the budget");

        let leftover = seeds.join(format!("{busy}.retired-3"));
        write_seed(&leftover, now);
        fs::write(
            leftover.join("target/debug/deps/big.rlib"),
            vec![0_u8; 1024 * 1024],
        )
        .unwrap();
        let _busy = SeedStore::lock_key(&seeds, busy).unwrap();
        sweep_with_budget(&root, &containers, now, budget);
        assert!(
            leftover.exists(),
            "a busy key's leftover waits for a later pass"
        );
        assert!(
            !seeds.join(kept).exists(),
            "the leftover's bytes count against the budget"
        );
    }
}
