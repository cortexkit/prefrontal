use std::collections::BTreeSet;
use std::sync::Mutex;

type CheckoutId = (u64, u64);

#[derive(Default)]
struct InFlight(Mutex<BTreeSet<CheckoutId>>);

impl InFlight {
    fn claim(&self, id: CheckoutId, excluded: impl FnOnce() -> bool) -> Option<Claim<'_>> {
        let mut pending = self.0.lock().unwrap();
        if pending.contains(&id) || excluded() {
            return None;
        }
        pending.insert(id);
        Some(Claim { pending: self, id })
    }
}

struct Claim<'a> {
    pending: &'a InFlight,
    id: CheckoutId,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.pending.0.lock().unwrap().remove(&self.id);
    }
}

#[cfg(target_os = "macos")]
pub(super) fn request_exclusion(path: &str) {
    use std::fs::{File, Metadata};
    use std::os::{fd::AsRawFd, unix::fs::MetadataExt};
    use std::sync::LazyLock;

    static PENDING: LazyLock<InFlight> = LazyLock::new(InFlight::default);
    let checkout_id = |meta: &Metadata| (meta.dev(), meta.ino());
    let Ok(checkout) = File::open(path) else {
        return;
    };
    let Ok(meta) = checkout.metadata() else {
        return;
    };
    let id = checkout_id(&meta);
    let Some(claim) = PENDING.claim(id, || {
        // The item's sticky backup exclusion lives on the directory. Query
        // the size of that attribute without copying it or starting a child.
        // SAFETY: the C string is terminated and the open fd is kept alive.
        unsafe {
            libc::fgetxattr(
                checkout.as_raw_fd(),
                c"com.apple.metadata:com_apple_backup_excludeItem".as_ptr(),
                std::ptr::null_mut(),
                0,
                0,
                0,
            ) >= 0
        }
    }) else {
        return;
    };

    let path = path.to_owned();
    // tmutil can block for seconds. Keep the directory open until the child
    // finishes so a newly created checkout cannot reuse its inode meanwhile.
    let _ = std::thread::Builder::new().spawn(move || {
        let _checkout = checkout;
        let _claim = claim;
        if std::fs::metadata(&path).is_ok_and(|meta| checkout_id(&meta) == id) {
            let _ = prefrontal_process::Command::new("/usr/bin/tmutil")
                .args(["addexclusion", &path])
                .output();
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn evidence_backup_skips_applied_and_pending_exclusions_but_retries_after_failure() {
        let in_flight = InFlight::default();
        let applied = Cell::new(None);
        let requests = Cell::new(0);
        let request = |id| {
            in_flight
                .claim(id, || applied.get() == Some(id))
                .inspect(|_| {
                    requests.set(requests.get() + 1);
                })
        };
        let initial = (1, 2);
        let first = request(initial).unwrap();
        assert!(request(initial).is_none());
        assert_eq!(requests.get(), 1, "only one application can be in flight");
        drop(first);

        let retry = request(initial).unwrap();
        assert_eq!(requests.get(), 2, "failure leaves the checkout unexcluded");
        applied.set(Some(initial));
        drop(retry);
        assert!(request(initial).is_none());
        assert_eq!(requests.get(), 2, "the sticky exclusion needs no new child");

        let _recreated = request((1, 3)).unwrap();
        assert_eq!(
            requests.get(),
            3,
            "a recreated checkout needs its own exclusion"
        );
    }
}
