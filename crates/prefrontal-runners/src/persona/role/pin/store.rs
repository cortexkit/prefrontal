//! Pin registry, short-circuit caching, and good-history retention.
//!
//! Caller-held call and lane pins stay in-memory only and never touch the store.
//! OpenCode spawn pins are cached in-memory per session_id (turn_id excluded).
//! Good-history retention is bounded; eviction of good history never touches
//! material held by a live pin.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};

use super::material::PinnedRoleMaterial;
use crate::persona::context::PersonaContext;

/// Default retention cap for good revisions per (role, scope).
pub const DEFAULT_GOOD_HISTORY_RETENTION_CAP: usize = 3;

/// Record of a good revision in history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoodRevisionRecord {
    pub role_id: String,
    pub resolution_scope: String,
    pub source_revision_hash: String,
    pub top_tier: String,
    pub context_hash: String,
    pub contract_hash: String,
    pub rendered_digest: String,
    pub bytes_utf8: String,
    pub served_at: i64,
}
prefrontal_core::held_bytes!(GoodRevisionRecord {
    role_id,
    resolution_scope,
    source_revision_hash,
    top_tier,
    context_hash,
    contract_hash,
    rendered_digest,
    bytes_utf8
});

static SPAWN_PIN_CACHE: OnceLock<Mutex<HashMap<(String, String), PinnedRoleMaterial>>> =
    OnceLock::new();
static SPAWN_CONTEXT_CACHE: OnceLock<Mutex<HashMap<String, PersonaContext>>> = OnceLock::new();
static GOOD_HISTORY: OnceLock<Mutex<HashMap<(String, String), VecDeque<GoodRevisionRecord>>>> =
    OnceLock::new();

/// Lock one of this file's maps, recovering it if an earlier holder panicked.
///
/// Poison policy for every lock in this file: recover with `into_inner`. Each
/// critical section is a single insert, lookup, retain, clear or queue trim, so
/// a panic while a guard is held cannot leave a half-written entry behind, and
/// the worst case is a good-history queue briefly one record over its cap,
/// which the next insert trims. Recovering keeps a live spawn serving its
/// pinned bytes after an unrelated panic; skipping the read or write instead
/// would make the next turn re-render and could hand a retry different bytes.
fn lock_recovering<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn spawn_pins() -> MutexGuard<'static, HashMap<(String, String), PinnedRoleMaterial>> {
    lock_recovering(prefrontal_core::held_memory::once(
        "persona.spawn_pins",
        &SPAWN_PIN_CACHE,
    ))
}

fn spawn_contexts() -> MutexGuard<'static, HashMap<String, PersonaContext>> {
    lock_recovering(prefrontal_core::held_memory::once(
        "persona.spawn_contexts",
        &SPAWN_CONTEXT_CACHE,
    ))
}

fn good_history() -> MutexGuard<'static, HashMap<(String, String), VecDeque<GoodRevisionRecord>>> {
    lock_recovering(prefrontal_core::held_memory::once(
        "persona.pin_history",
        &GOOD_HISTORY,
    ))
}

/// Serialize resolution and retirement for one unit. Weak entries avoid retaining
/// a lock for every completed call while unrelated units can render concurrently.
pub fn dispatch_unit_lock(unit: &str) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<Mutex<HashMap<String, Weak<Mutex<()>>>>> = OnceLock::new();
    let mut locks = lock_recovering(LOCKS.get_or_init(Default::default));
    locks.retain(|_, lock| lock.strong_count() > 0);
    if let Some(lock) = locks.get(unit).and_then(Weak::upgrade) {
        return lock;
    }
    let lock = Arc::new(Mutex::new(()));
    locks.insert(unit.to_string(), Arc::downgrade(&lock));
    lock
}

/// Reset memory caches (for test isolation / process restart simulation).
pub fn clear_in_memory_pins() {
    spawn_pins().clear();
    spawn_contexts().clear();
}

/// Reset good history memory (for test isolation).
pub fn clear_good_history() {
    good_history().clear();
}

/// Look up in-memory pinned material for an OpenCode spawn (session_id, role_id).
pub fn get_spawn_pin(session_id: &str, role_id: &str) -> Option<PinnedRoleMaterial> {
    spawn_pins()
        .get(&(session_id.to_string(), role_id.to_string()))
        .cloned()
}

/// Record in-memory pinned material for an OpenCode spawn (session_id, role_id).
pub fn record_spawn_pin(
    session_id: &str,
    role_id: &str,
    pinned: PinnedRoleMaterial,
) -> PinnedRoleMaterial {
    spawn_pins()
        .entry((session_id.to_string(), role_id.to_string()))
        .or_insert(pinned)
        .clone()
}

/// Keep the immutable context that produced an OpenCode spawn's material.
pub fn record_spawn_context(session_id: &str, context: PersonaContext) {
    spawn_contexts()
        .entry(session_id.to_string())
        .or_insert(context);
}

/// Look up the context captured when an OpenCode spawn was first served.
pub fn get_spawn_context(session_id: &str) -> Option<PersonaContext> {
    spawn_contexts().get(session_id).cloned()
}

/// Record a good revision into history for (role, scope) with retention cap.
pub fn record_good_revision(
    record: GoodRevisionRecord,
    retention_cap: usize,
) -> Option<GoodRevisionRecord> {
    let mut history = good_history();
    let queue = history
        .entry((record.role_id.clone(), record.resolution_scope.clone()))
        .or_default();

    // Check if this source hash is already present: if so, update served_at
    if let Some(pos) = queue
        .iter()
        .position(|r| r.source_revision_hash == record.source_revision_hash)
    {
        queue.remove(pos);
    }

    queue.push_back(record);

    // Evict oldest-serve-first if exceeding retention cap
    let mut evicted = None;
    while queue.len() > retention_cap {
        evicted = queue.pop_front();
    }
    evicted
}

/// Check if a source revision hash is in the good history.
pub fn is_revision_in_good_history(
    role_id: &str,
    resolution_scope: &str,
    source_revision_hash: &str,
) -> bool {
    good_history()
        .get(&(role_id.to_string(), resolution_scope.to_string()))
        .is_some_and(|q| {
            q.iter()
                .any(|r| r.source_revision_hash == source_revision_hash)
        })
}

/// Release every role held by a retired spawn session, including served replies
/// and the captured context.
pub fn release_spawn_session(session_id: &str) {
    let lock = dispatch_unit_lock(&format!("session:{session_id}"));
    let _guard = lock_recovering(&lock);
    spawn_pins().retain(|(session, _), _| session != session_id);
    spawn_contexts().remove(session_id);
    crate::persona::role::forget_served_dispatch_unit(&format!("session:{session_id}"));
}

/// Session ids that currently hold a spawn pin or a captured spawn context.
pub fn spawn_pinned_session_ids() -> Vec<String> {
    let mut sessions: BTreeSet<String> = spawn_pins()
        .keys()
        .map(|(session, _)| session.clone())
        .collect();
    sessions.extend(spawn_contexts().keys().cloned());
    sessions.into_iter().collect()
}

/// Backstop for sessions that ended without reaching `release_spawn_session`
/// (a dropped or panicked terminal path, for example). Releases every pinned
/// session for which `has_ended` answers true and returns how many it
/// released. `has_ended` must answer true only when core knows the session can
/// never be served again: a session core cannot confirm has ended must be kept, because a
/// retry in a live session has to receive the same bytes it was first served.
pub fn sweep_ended_spawn_sessions(mut has_ended: impl FnMut(&str) -> bool) -> usize {
    let mut released = 0;
    for session_id in spawn_pinned_session_ids() {
        if has_ended(&session_id) {
            release_spawn_session(&session_id);
            released += 1;
        }
    }
    released
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A panic while another caller held the spawn pin map must not cost a live
    /// session its pinned bytes: reads, writes and releases all recover the map.
    #[test]
    fn poisoned_spawn_pin_lock_is_recovered_without_panicking() {
        let pinned = PinnedRoleMaterial::new(
            "mason",
            "rev",
            "tier",
            "ctx",
            "contract",
            "digest",
            "first bytes",
            1,
        );
        record_spawn_pin("ses_poisoned_pin", "mason", pinned.clone());
        let poisoner = std::thread::spawn(|| {
            let _held = spawn_pins();
            panic!("poison the spawn pin map");
        });
        assert!(poisoner.join().is_err());
        assert!(SPAWN_PIN_CACHE.get().unwrap().is_poisoned());

        assert_eq!(get_spawn_pin("ses_poisoned_pin", "mason"), Some(pinned));
        let later = PinnedRoleMaterial::new(
            "reviewer", "rev", "tier", "ctx", "contract", "digest", "later", 2,
        );
        record_spawn_pin("ses_poisoned_pin", "reviewer", later.clone());
        assert_eq!(get_spawn_pin("ses_poisoned_pin", "reviewer"), Some(later));
        release_spawn_session("ses_poisoned_pin");
        assert!(get_spawn_pin("ses_poisoned_pin", "mason").is_none());
    }
}
