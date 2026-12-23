use std::{
    future::Future,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;

#[derive(Clone, Copy, Eq, PartialEq)]
enum State {
    Pending,
    Cancelled,
    Committed,
}

pub(crate) struct CommitFence {
    effect_id: String,
    state: Mutex<State>,
    cancelled: Notify,
}

pub(crate) struct CancelOnDrop(Option<Arc<CommitFence>>);

#[derive(Debug)]
pub(crate) struct BeforeCommit;

tokio::task_local! { static ACTIVE: Arc<CommitFence>; }

impl CommitFence {
    pub(crate) fn new(effect_id: String) -> (Arc<Self>, CancelOnDrop) {
        let fence = Arc::new(Self {
            effect_id,
            state: Mutex::new(State::Pending),
            cancelled: Notify::new(),
        });
        (fence.clone(), CancelOnDrop(Some(fence)))
    }

    pub(crate) async fn dispatch<T>(
        self: Arc<Self>,
        work: impl Future<Output = T>,
    ) -> Result<T, BeforeCommit> {
        let stop = async {
            let notified = self.cancelled.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let cancelled =
                *self.state.lock().expect("prompt commit fence poisoned") == State::Cancelled;
            if !cancelled {
                notified.await;
            }
        };
        ACTIVE
            .scope(self.clone(), async {
                tokio::select! {
                    biased;
                    () = stop => Err(BeforeCommit),
                    result = work => Ok(result),
                }
            })
            .await
    }
}

impl CancelOnDrop {
    pub(crate) fn hand_off(&mut self) {
        self.0 = None;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(fence) = &self.0 {
            let mut state = fence.state.lock().expect("prompt commit fence poisoned");
            if *state == State::Pending {
                *state = State::Cancelled;
                fence.cancelled.notify_waiters();
            }
        }
    }
}

/// Serialize upstream cancellation against the actual store write. After the
/// write succeeds, cancellation cannot discard an effect that now owns delivery.
pub(crate) fn record<T, E>(
    effect_id: &str,
    write: impl FnOnce() -> Result<T, E>,
) -> Result<Result<T, E>, BeforeCommit> {
    let fence = ACTIVE
        .try_with(Arc::clone)
        .ok()
        .filter(|fence| fence.effect_id == effect_id);
    let Some(fence) = fence else {
        return Ok(write());
    };
    let mut state = fence.state.lock().expect("prompt commit fence poisoned");
    if *state == State::Cancelled {
        return Err(BeforeCommit);
    }
    let result = write();
    if result.is_ok() {
        *state = State::Committed;
    }
    Ok(result)
}
