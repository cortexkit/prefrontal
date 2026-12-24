//! Admission and handshake retry boundaries shared by catalog and preflight reads.

use std::{
    future::Future,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    time::Instant,
};

// Four active reads bound socket/auth pressure independently of launch count.
// A provider read has an 11 s watchdog; daemon catalog discovery allows up to 9 s
// (two 3 s connect/auth attempts plus a 3 s response). A 22-read burst needs
// six waves, so the last wave waits behind five: at most 5 * 11 s = 55 s, below
// the separate 60 s queue budget. Waiting for a slot does not spend a call budget.
pub const PREFLIGHT_CONCURRENCY: usize = 4;
const QUEUE_DEADLINE: Duration = Duration::from_secs(60);

pub struct PreflightGate {
    slots: Semaphore,
    queue_deadline: Duration,
}

impl PreflightGate {
    pub fn new(slots: usize, queue_deadline: Duration) -> Self {
        Self {
            slots: Semaphore::new(slots),
            queue_deadline,
        }
    }

    pub async fn acquire(&self) -> Result<SemaphorePermit<'_>, String> {
        let queued = Instant::now();
        tokio::time::timeout(self.queue_deadline, self.slots.acquire())
            .await
            .map_err(|_| format!(
                "request not sent: core's preflight queue deadline elapsed before acquiring a slot (queued {} ms)",
                queued.elapsed().as_millis()
            ))?
            .map_err(|_| "request not sent: core's preflight queue is closed".to_owned())
    }
}

pub fn shared_gate() -> Arc<PreflightGate> {
    static GATE: OnceLock<Arc<PreflightGate>> = OnceLock::new();
    Arc::clone(
        GATE.get_or_init(|| Arc::new(PreflightGate::new(PREFLIGHT_CONCURRENCY, QUEUE_DEADLINE))),
    )
}

pub fn eof_before_server_proof(error: &subc_transport::AuthError) -> bool {
    matches!(
        error,
        subc_transport::AuthError::UnexpectedEof {
            stage: subc_transport::AuthStage::ServerProof,
            ..
        }
    )
}

pub async fn retry_handshake<T, E, F, Fut>(
    mut connect: F,
    retryable: impl Fn(&E) -> bool,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    match connect().await {
        Err(error) if retryable(&error) => connect().await,
        result => result,
    }
}

#[cfg(test)]
#[path = "transport_tests.rs"]
mod tests;
