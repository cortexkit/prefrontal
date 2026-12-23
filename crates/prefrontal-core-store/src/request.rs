//! Conservative retry safety for one serving request, independent of other requests.

use std::{
    cell::RefCell,
    future::{poll_fn, Future},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

#[derive(Default)]
struct State {
    writer_access: AtomicBool,
    commit_requested: AtomicBool,
}

thread_local! {
    static REQUEST: RefCell<Option<Arc<State>>> = const { RefCell::new(None) };
}

struct Restore(Option<Arc<State>>);

impl Drop for Restore {
    fn drop(&mut self) {
        REQUEST.with(|slot| *slot.borrow_mut() = self.0.take());
    }
}

pub(crate) fn without_tracking<T>(f: impl FnOnce() -> T) -> T {
    let _restore = Restore(REQUEST.with(|slot| slot.take()));
    f()
}

/// Poll a request with its own writer-access flag, even when the executor moves
/// the future between threads. Unscoped store callers cannot opt into retries.
/// A suspension also closes the retry window: spawned work does not inherit
/// this scope, so its possible writes cannot be proved absent after an await.
pub async fn scope<T>(future: impl Future<Output = T>) -> T {
    let state = Arc::new(State::default());
    let mut future = Box::pin(future);
    poll_fn(move |cx| {
        let _restore = Restore(REQUEST.with(|slot| slot.replace(Some(Arc::clone(&state)))));
        let result = future.as_mut().poll(cx);
        if result.is_pending() {
            state.writer_access.store(true, Ordering::Relaxed);
        }
        result
    })
    .await
}

/// Whether the current request still has proof that no earlier writer committed.
pub fn can_retry() -> bool {
    REQUEST.with(|slot| {
        slot.borrow().as_ref().is_some_and(|state| {
            !state.writer_access.load(Ordering::Relaxed)
                && !state.commit_requested.load(Ordering::Relaxed)
        })
    })
}

pub(crate) fn writer_entered() -> bool {
    REQUEST.with(|slot| {
        slot.borrow().as_ref().is_some_and(|state| {
            !state.writer_access.swap(true, Ordering::Relaxed)
                && !state.commit_requested.load(Ordering::Relaxed)
        })
    })
}

pub(crate) fn first_writer_did_not_commit() {
    REQUEST.with(|slot| {
        if let Some(state) = slot.borrow().as_ref() {
            state.writer_access.store(false, Ordering::Relaxed);
        }
    });
}

pub(crate) fn commit_requested() {
    REQUEST.with(|slot| {
        if let Some(state) = slot.borrow().as_ref() {
            // The hook runs before SQLite finishes COMMIT. Counting even a
            // failed commit request is conservative; it never licenses a retry.
            state.commit_requested.store(true, Ordering::Relaxed);
        }
    });
}

pub(crate) fn no_commit_requested() -> bool {
    REQUEST.with(|slot| {
        slot.borrow()
            .as_ref()
            .is_some_and(|state| !state.commit_requested.load(Ordering::Relaxed))
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::{
        pin::pin,
        task::{Context, Poll, Waker},
    };

    pub(crate) fn ready<T>(future: impl Future<Output = T>) -> T {
        let mut future = pin!(future);
        match future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("expected a synchronous store request"),
        }
    }

    #[test]
    fn request_writer_flags_are_isolated_and_restored() {
        assert!(!can_retry());
        ready(scope(async {
            assert!(can_retry());
            assert!(writer_entered());
            assert!(!can_retry());
            ready(scope(async {
                assert!(can_retry());
            }));
            assert!(!can_retry());
        }));
        ready(scope(async {
            assert!(can_retry());
        }));
        ready(scope(async {
            ready(scope(async {
                writer_entered();
                commit_requested();
            }));
            assert!(
                can_retry(),
                "another request's commit must not close this retry window"
            );
        }));
        assert!(!can_retry());
    }

    #[test]
    fn suspension_closes_the_untracked_work_retry_window() {
        let mut suspended = false;
        ready(scope(async {
            assert!(can_retry());
            writer_entered();
        }));
        let mut request = pin!(scope(poll_fn(|_| {
            if suspended {
                assert!(!can_retry());
                Poll::Ready(())
            } else {
                assert!(can_retry());
                suspended = true;
                Poll::Pending
            }
        })));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(request.as_mut().poll(&mut cx).is_pending());
        assert!(!can_retry());
        assert!(request.as_mut().poll(&mut cx).is_ready());
    }
}
