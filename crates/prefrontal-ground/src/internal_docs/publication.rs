//! Let one settlement at a time publish documents into a checkout. A file that is published but
//! not yet accepted can still be taken back, so nobody else may find the same bytes there and
//! rely on them.

use super::file_identity;
use crate::worktree::platform::FileIdentity;
use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use tokio::sync::watch;

/// The checkouts somebody is publishing into, by the identity of their root folder.
static BUSY: Mutex<Vec<FileIdentity>> = Mutex::new(Vec::new());
static FREED: Condvar = Condvar::new();

fn busy() -> MutexGuard<'static, Vec<FileIdentity>> {
    BUSY.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Held from before the destinations are compared until the files are accepted or taken back.
/// Declare it before the `CopiedDocs` it covers, so a panic takes those back first. A thread
/// that holds one must not claim the same checkout again.
pub struct PublicationGuard(FileIdentity);

impl PublicationGuard {
    /// Waits until nobody else publishes into the checkout at `root`.
    pub(super) fn claim(root: &File) -> std::io::Result<Self> {
        let checkout = file_identity(root)?;
        {
            let mut busy = busy();
            if !busy.contains(&checkout) {
                busy.push(checkout);
                return Ok(Self(checkout));
            }
        }
        let wait = || {
            #[cfg(any(test, feature = "test-support"))]
            WAITING_FOR_TEST.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut busy = FREED
                .wait_while(busy(), |busy| busy.contains(&checkout))
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            busy.push(checkout);
            #[cfg(any(test, feature = "test-support"))]
            WAITING_FOR_TEST.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        };
        // Some callers dispose of a worker's files on an async worker thread. The runtime moves
        // that thread's other tasks elsewhere before it blocks.
        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(wait)
            }
            _ => wait(),
        }
        Ok(Self(checkout))
    }
}

impl Drop for PublicationGuard {
    fn drop(&mut self) {
        busy().retain(|checkout| *checkout != self.0);
        FREED.notify_all();
    }
}

struct PendingPaths {
    id: u64,
    checkout: FileIdentity,
    paths: BTreeMap<String, PathBuf>,
    complete: watch::Sender<()>,
}

static PENDING: Mutex<Vec<PendingPaths>> = Mutex::new(Vec::new());

/// Announces which paths a settlement is preparing to publish, without locking the checkout.
/// Dropping the announcement wakes readers on both success and failure.
pub struct PendingPublication(u64);

impl PendingPublication {
    pub(super) fn register(root: &File, paths: BTreeMap<String, PathBuf>) -> Option<Self> {
        if paths.is_empty() {
            return None;
        }
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let checkout = file_identity(root).ok()?;
        PENDING.lock().unwrap().push(PendingPaths {
            id,
            checkout,
            paths,
            complete: watch::channel(()).0,
        });
        Some(Self(id))
    }

    pub(super) fn set_destination(&self, source: &str, destination: &str) {
        let mut pending = PENDING.lock().unwrap();
        if let Some(paths) = pending.iter_mut().find(|pending| pending.id == self.0) {
            paths.paths.insert(source.into(), destination.into());
        }
    }
}

impl Drop for PendingPublication {
    fn drop(&mut self) {
        PENDING
            .lock()
            .unwrap()
            .retain(|pending| pending.id != self.0);
    }
}

pub fn pending_publication(root: &File, path: &Path) -> Option<watch::Receiver<()>> {
    let checkout = file_identity(root).ok()?;
    PENDING
        .lock()
        .unwrap()
        .iter()
        .find(|pending| {
            pending.checkout == checkout && pending.paths.values().any(|dest| dest == path)
        })
        .map(|pending| pending.complete.subscribe())
}

#[cfg(any(test, feature = "test-support"))]
pub fn publication_has_waiter_for_test(root: &Path, path: &Path) -> bool {
    let checkout = super::open_root(root)
        .and_then(|root| file_identity(&root))
        .unwrap();
    PENDING.lock().unwrap().iter().any(|pending| {
        pending.checkout == checkout
            && pending.paths.values().any(|dest| dest == path)
            && pending.complete.receiver_count() > 0
    })
}

/// How many settlements wait for a checkout right now.
#[cfg(any(test, feature = "test-support"))]
pub static WAITING_FOR_TEST: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Claim a checkout as a settlement that has published but isn't finished does.
#[cfg(any(test, feature = "test-support"))]
pub fn claim_checkout_for_test(root: &std::path::Path) -> PublicationGuard {
    PublicationGuard::claim(&super::open_root(root).unwrap()).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::internal_docs::{capture, carry_snapshot_documents};
    use prefrontal_test_support::ScratchDir;
    use std::sync::atomic::Ordering;

    #[test]
    fn a_retry_copy_waits_for_the_claim_on_its_own_checkout_only() {
        let report = ".cortexkit/internal-docs/report.md";
        let worker = ScratchDir::new("publication-worker");
        std::fs::create_dir_all(worker.join(report).parent().unwrap()).unwrap();
        std::fs::write(worker.join(report), "worker").unwrap();
        let snapshot = capture(worker.path().to_str().unwrap(), None).unwrap();
        let snapshot = serde_json::to_string(&snapshot).unwrap();
        let claimed = ScratchDir::new("publication-claimed");
        let free = ScratchDir::new("publication-free");
        let guard = claim_checkout_for_test(claimed.path());

        carry_snapshot_documents(snapshot.clone(), free.path().to_str().unwrap(), "wi_a").unwrap();
        assert!(free.join(report).exists());

        std::thread::scope(|scope| {
            let destination = claimed.path().to_str().unwrap();
            let copy = scope.spawn(move || carry_snapshot_documents(snapshot, destination, "wi_a"));
            while WAITING_FOR_TEST.load(Ordering::SeqCst) == 0 {
                assert!(!copy.is_finished(), "the copy ignored the claim");
                std::thread::yield_now();
            }
            assert!(!claimed.join(report).exists());
            drop(guard);
            copy.join().unwrap().unwrap();
        });
        assert!(claimed.join(report).exists());
    }
}
