use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

type UploadLockMap = Mutex<HashMap<String, Arc<Mutex<()>>>>;

/// Attachments-owned process-local synchronization state.
///
/// Each upload identity has one lock shared by staging, delivery pinning, and
/// garbage collection. The lock map remains private so callers cannot retain a
/// mutex or choose a different locking order. An entry lives only while some
/// caller holds or waits for that upload's lock, so the map is bounded by the
/// number of in-flight mutations rather than by every id ever named.
#[derive(Clone, Default)]
pub struct Attachments {
    upload_locks: Arc<UploadLockMap>,
    pub(super) pin_sweep: Arc<Mutex<super::recovery::PinSweep>>,
}

/// One caller's share of an upload lock. Dropping it removes the map entry when
/// no other caller holds or waits for the same lock.
struct UploadLockLease<'a> {
    locks: &'a UploadLockMap,
    attachment_id: &'a str,
    lock: Arc<Mutex<()>>,
}

impl Drop for UploadLockLease<'_> {
    fn drop(&mut self) {
        // Every clone of an entry's Arc is taken while the map lock is held, so
        // under that same lock a count of two (the map's copy and this lease's)
        // means nobody else holds or is queued on this upload: removing the
        // entry cannot split callers across two different locks. A poisoned map
        // is still cleaned up rather than panicking again inside a drop.
        let mut locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
        let idle = Arc::strong_count(&self.lock) == 2
            && locks
                .get(self.attachment_id)
                .is_some_and(|entry| Arc::ptr_eq(entry, &self.lock));
        if idle {
            locks.remove(self.attachment_id);
        }
    }
}

impl Attachments {
    /// Run one named attachment mutation while holding that upload's private
    /// serialization lock. This operation is visible only inside the
    /// attachments domain and never returns a lock or mutex to a caller.
    ///
    /// The upload lock is held for the whole callback, so no other mutation of
    /// the same upload can interleave with its spool or store access; that
    /// serialization is the lock's purpose. The map lock is held only to look
    /// up or retire an entry, never while the callback runs.
    pub fn with_upload_mutation<T>(&self, attachment_id: &str, operation: impl FnOnce() -> T) -> T {
        let lease = self.upload_lock_lease(attachment_id);
        // Declared after the lease so it is released before the lease retires
        // the entry.
        let _guard = lease.lock.lock().expect("attachment upload lock poisoned");
        operation()
    }

    /// GC holds all candidate locks from its fresh reference check through unlink.
    /// Other mutations take only one upload lock; concurrent sweeps take them in
    /// the same order, without holding the map lock while waiting.
    pub(super) fn with_upload_mutations<T>(
        &self,
        attachment_ids: &[String],
        operation: impl FnOnce() -> T,
    ) -> T {
        let mut ids: Vec<_> = attachment_ids.iter().map(String::as_str).collect();
        ids.sort_unstable();
        ids.dedup();
        let leases: Vec<_> = ids
            .into_iter()
            .map(|id| self.upload_lock_lease(id))
            .collect();
        let _guards: Vec<_> = leases
            .iter()
            .map(|lease| lease.lock.lock().expect("attachment upload lock poisoned"))
            .collect();
        operation()
    }

    fn upload_lock_lease<'a>(&'a self, attachment_id: &'a str) -> UploadLockLease<'a> {
        UploadLockLease {
            locks: &self.upload_locks,
            attachment_id,
            lock: self
                .upload_locks
                .lock()
                .expect("attachment lock map poisoned")
                .entry(attachment_id.to_owned())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone(),
        }
    }

    #[cfg(test)]
    pub(super) fn upload_lock_count(&self) -> usize {
        self.upload_locks
            .lock()
            .expect("attachment lock map poisoned")
            .len()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn has_upload_lock(&self, attachment_id: &str) -> bool {
        self.upload_locks
            .lock()
            .expect("attachment lock map poisoned")
            .contains_key(attachment_id)
    }

    /// How many callers share the map entry for this upload, counting the
    /// map's own reference; 0 when there is no entry.
    #[cfg(test)]
    fn upload_lock_holders(&self, attachment_id: &str) -> usize {
        self.upload_locks
            .lock()
            .expect("attachment lock map poisoned")
            .get(attachment_id)
            .map_or(0, Arc::strong_count)
    }
}

/// Return the process-wide component shared by the management dispatcher and
/// every manager runtime in this module process. This preserves the former
/// global per-upload serialization without exposing its lock map.
pub fn shared_attachments() -> Attachments {
    static ATTACHMENTS: OnceLock<Attachments> = OnceLock::new();
    ATTACHMENTS.get_or_init(Attachments::default).clone()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::Attachments;

    #[test]
    fn attachment_locks_stay_private_to_the_attachments_component() {
        let attachments = Attachments::default();
        let value = attachments.with_upload_mutation("att_private", || {
            assert_eq!(attachments.upload_lock_count(), 1);
            7
        });

        assert_eq!(value, 7);
        // The entry exists only while a mutation holds it; a finished mutation
        // leaves nothing behind, so caller-named ids cannot grow the map.
        assert_eq!(attachments.upload_lock_count(), 0);
    }

    /// Poll until `done` holds or five seconds pass; returns whether it held.
    fn wait_until(done: impl Fn() -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if done() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        done()
    }

    /// Retiring idle entries must never split callers of one upload across two
    /// locks. Mutation A finishes while B is queued on the lock, then B starts C
    /// after A has fully returned: C must find the same lock B holds and wait,
    /// not mint a fresh entry and run beside B.
    #[test]
    fn overlapping_mutations_of_one_upload_still_serialize_across_lock_retirement() {
        let attachments = Attachments::default();
        let attachment_id = "att_0011";
        let inside = Arc::new(AtomicUsize::new(0));
        let overlapped = Arc::new(AtomicBool::new(false));
        let a_returned = Arc::new(AtomicBool::new(false));
        let c_entered = Arc::new(AtomicBool::new(false));
        let enter = {
            let inside = inside.clone();
            let overlapped = overlapped.clone();
            move || {
                if inside.fetch_add(1, Ordering::SeqCst) != 0 {
                    overlapped.store(true, Ordering::SeqCst);
                }
            }
        };
        let leave = {
            let inside = inside.clone();
            move || {
                inside.fetch_sub(1, Ordering::SeqCst);
            }
        };

        let (a_entered_tx, a_entered_rx) = std::sync::mpsc::channel();
        let a = {
            let attachments = attachments.clone();
            let (enter, leave) = (enter.clone(), leave.clone());
            let a_returned = a_returned.clone();
            std::thread::spawn(move || {
                attachments.with_upload_mutation(attachment_id, || {
                    enter();
                    a_entered_tx.send(()).unwrap();
                    // The map, A, and B queued behind A.
                    assert!(wait_until(|| attachments
                        .upload_lock_holders(attachment_id)
                        >= 3));
                    leave();
                });
                a_returned.store(true, Ordering::SeqCst);
            })
        };
        a_entered_rx.recv().unwrap();

        let b = {
            let attachments = attachments.clone();
            let (enter, leave) = (enter.clone(), leave.clone());
            let a_returned = a_returned.clone();
            let c_entered = c_entered.clone();
            std::thread::spawn(move || {
                attachments.with_upload_mutation(attachment_id, || {
                    enter();
                    assert!(wait_until(|| a_returned.load(Ordering::SeqCst)));
                    let c = {
                        let attachments = attachments.clone();
                        let (enter, leave) = (enter.clone(), leave.clone());
                        let c_entered = c_entered.clone();
                        std::thread::spawn(move || {
                            attachments.with_upload_mutation(attachment_id, || {
                                enter();
                                c_entered.store(true, Ordering::SeqCst);
                                leave();
                            });
                        })
                    };
                    // Either C queues behind B (the map, B and C share one
                    // lock) or it got a lock of its own and already ran.
                    assert!(wait_until(|| {
                        c_entered.load(Ordering::SeqCst)
                            || attachments.upload_lock_holders(attachment_id) >= 3
                    }));
                    leave();
                    c
                })
            })
        };

        a.join().unwrap();
        b.join().unwrap().join().unwrap();
        assert!(c_entered.load(Ordering::SeqCst));
        assert!(
            !overlapped.load(Ordering::SeqCst),
            "two mutations of one upload ran at the same time"
        );
        assert_eq!(attachments.upload_lock_count(), 0);
    }
}
