//! Provider-side tools can send a pulse after checking their own work.

use async_trait::async_trait;
use std::{future::Future, sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio::{runtime::Handle, sync::watch};

pub const CAPABILITY: &str = "call-keepalive/v1";
pub const INTERVAL: Duration = Duration::from_secs(30);

fn keepalive_body() -> &'static [u8] {
    br#"{"kind":"keepalive"}"#
}

/// The wire adapter sends a PUSH on the request's own correlation.
#[async_trait]
pub trait Keepalive: Send + Sync {
    async fn push(&self, body: &[u8]) -> Result<(), RequestEnded>;

    /// Share the pulse schedule when one request passes through several phases.
    fn next_due(&self) -> Option<Instant> {
        None
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RequestEnded;

tokio::task_local! {
    static WORK_SENDER: Option<Arc<dyn Keepalive>>;
}

/// This scope is only for a tool's inline manager dispatch; spawned work does
/// not inherit the sender and cannot pulse on the finished call.
pub async fn with_work_sender<T>(
    sender: Option<Arc<dyn Keepalive>>,
    work: impl Future<Output = T>,
) -> T {
    WORK_SENDER.scope(sender, work).await
}

pub fn work_sender() -> Option<Arc<dyn Keepalive>> {
    WORK_SENDER.try_with(Clone::clone).ok().flatten()
}

pub fn is_tool_work() -> bool {
    WORK_SENDER.try_with(|_| ()).is_ok()
}

/// Kept on the stack of the work loop, so a stalled iteration cannot pulse.
pub struct Checkpoints<'a> {
    sender: Option<&'a dyn Keepalive>,
    next: Instant,
}

impl<'a> Checkpoints<'a> {
    pub fn new(sender: Option<&'a dyn Keepalive>) -> Self {
        Self {
            sender,
            next: Instant::now() + INTERVAL,
        }
    }

    /// Wake in time to check work before another pulse is due.
    pub fn wake_by(&self, deadline: Instant) -> Instant {
        self.sender
            .map_or(deadline, |_| deadline.min(self.next_due()))
    }

    pub fn due(&self) -> bool {
        self.sender.is_some() && Instant::now() >= self.next_due()
    }

    fn next_due(&self) -> Instant {
        self.sender
            .and_then(Keepalive::next_due)
            .unwrap_or(self.next)
    }

    pub async fn checked(&mut self) -> Result<(), RequestEnded> {
        let now = Instant::now();
        if let Some(sender) = self.sender.filter(|_| now >= self.next_due()) {
            sender.push(keepalive_body()).await?;
            self.next = now + INTERVAL;
        }
        Ok(())
    }

    /// Wait for a supervised operation: the operation's result (and any
    /// cancellation branch) is checked before each pulse. Do not wrap work
    /// that must itself reach checkpoints, such as local store operations.
    pub async fn supervise<T>(
        &mut self,
        operation: impl Future<Output = T>,
    ) -> Result<T, RequestEnded> {
        if self.sender.is_none() {
            return Ok(operation.await);
        }
        tokio::pin!(operation);
        loop {
            tokio::select! {
                biased;
                output = &mut operation => return Ok(output),
                () = tokio::time::sleep_until(self.next_due()) => {},
            }
            tokio::select! {
                biased;
                output = &mut operation => return Ok(output),
                result = self.checked() => result?,
            }
        }
    }
}

/// Bridge for a blocking work loop. Dropping `stop` cancels queued and running
/// work; a pulse is attempted only on a checkpoint reached by that work.
pub fn blocking_checkpoints(
    mut stop: watch::Receiver<()>,
    runtime: Handle,
    sender: Option<Arc<dyn Keepalive>>,
) -> impl FnMut() -> bool {
    let mut next = Instant::now() + INTERVAL;
    move || {
        if stop.has_changed().is_err() {
            return false;
        }
        let mut pulse = Checkpoints {
            sender: sender.as_deref(),
            next,
        };
        let proceed = !pulse.due()
            || runtime.block_on(async {
                tokio::select! {
                    biased;
                    _ = stop.changed() => false,
                    sent = pulse.checked() => sent.is_ok(),
                }
            });
        next = pulse.next;
        proceed
    }
}

pub mod blocking;
#[cfg(test)]
mod tests;

#[cfg(any(test, feature = "test-support"))]
pub mod testing {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    pub struct Recording(pub Mutex<Vec<(Instant, Vec<u8>)>>);

    #[async_trait]
    impl Keepalive for Recording {
        async fn push(&self, body: &[u8]) -> Result<(), RequestEnded> {
            self.0.lock().unwrap().push((Instant::now(), body.to_vec()));
            Ok(())
        }
    }
}
