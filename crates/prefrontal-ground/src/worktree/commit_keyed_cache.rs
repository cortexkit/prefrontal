use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

/// Results of reading immutable commits, shared by reclaim and interactive callers.
/// Both parsed diffs and complete verdicts are cached: caching only individual
/// diffs still repeats the search and can churn the size-bounded diff cache.
/// Entries are bounded by total size; the whole map is dropped when full.
pub(super) struct CommitKeyedCache<T> {
    pub(super) entries: HashMap<Vec<String>, (T, usize)>,
    pub(super) bytes: usize,
}

const COMMIT_KEYED_CACHE_BYTES: usize = 32 * 1024 * 1024;

impl<T: Clone + prefrontal_core::held_memory::HeldBytes + Send + 'static> CommitKeyedCache<T> {
    pub(super) fn get(cell: &OnceLock<Mutex<Self>>, key: &[String]) -> Option<T> {
        let cache = cell
            .get()?
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        cache.entries.get(key).map(|(value, _)| value.clone())
    }

    pub(super) fn put(
        cell: &'static OnceLock<Mutex<Self>>,
        key: Vec<String>,
        value: T,
        value_bytes: usize,
    ) {
        let size = value_bytes + key.iter().map(String::len).sum::<usize>();
        if size > COMMIT_KEYED_CACHE_BYTES / 8 {
            return;
        }
        let mut cache = prefrontal_core::held_memory::once("git.commit_facts", cell)
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if cache.bytes + size > COMMIT_KEYED_CACHE_BYTES {
            cache.entries.clear();
            cache.bytes = 0;
        }
        if let Some((_, previous)) = cache.entries.insert(key, (value, size)) {
            cache.bytes -= previous;
        }
        cache.bytes += size;
    }
}
