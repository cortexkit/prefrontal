//! One scheduled cleanup per task. A later caller can wait on the same cleanup.

use futures_util::future::Shared;
use futures_util::FutureExt;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::task::{AbortHandle, JoinError, JoinHandle};

type Timers = Arc<Mutex<HashMap<String, (i64, TerminalCacheTimer)>>>;

#[derive(Clone, Default)]
pub struct TerminalCacheState {
    timers: Timers,
    pub row_cursor: Arc<Mutex<String>>,
    pub disk_cursor: Arc<Mutex<usize>>,
}

type TimerResult = Result<(), Arc<JoinError>>;
type TimerCompletion = Shared<futures_util::future::BoxFuture<'static, TimerResult>>;

#[derive(Clone)]
pub struct TerminalCacheTimer {
    completion: TimerCompletion,
    task: AbortHandle,
}

impl TerminalCacheTimer {
    fn new(task: JoinHandle<()>) -> Self {
        Self {
            task: task.abort_handle(),
            completion: task.map(|result| result.map_err(Arc::new)).boxed().shared(),
        }
    }

    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }

    pub fn abort(&self) {
        self.task.abort();
    }
}

impl Future for TerminalCacheTimer {
    type Output = TimerResult;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.completion).poll(cx)
    }
}

impl TerminalCacheState {
    pub fn start_or_join(
        &self,
        task_id: &str,
        run_anchor: i64,
        run: impl Future<Output = ()> + Send + 'static,
    ) -> TerminalCacheTimer {
        let mut timers = self.timers.lock().expect("terminal cache timers poisoned");
        if let Some((existing_anchor, timer)) = timers.get(task_id) {
            if *existing_anchor >= run_anchor && !timer.is_finished() {
                return timer.clone();
            }
            // A revived run gets its own grace and cannot inherit an old run's deferral.
            timer.abort();
        }
        let claims = Arc::clone(&self.timers);
        let owned_id = task_id.to_owned();
        let timer = TerminalCacheTimer::new(tokio::spawn(async move {
            let _claim = TimerClaim {
                timers: claims,
                task_id: owned_id,
                run_anchor,
            };
            run.await;
        }));
        timers.insert(task_id.to_owned(), (run_anchor, timer.clone()));
        timer
    }
}

struct TimerClaim {
    timers: Timers,
    task_id: String,
    run_anchor: i64,
}

impl Drop for TimerClaim {
    fn drop(&mut self) {
        let mut timers = self.timers.lock().expect("terminal cache timers poisoned");
        if timers
            .get(&self.task_id)
            .is_some_and(|(anchor, _)| *anchor == self.run_anchor)
        {
            timers.remove(&self.task_id);
        }
    }
}

#[derive(Clone, Copy)]
pub enum CachePurgeRetry {
    Backoff,
    At(i64),
}

pub enum TimerRetry {
    OperationBusy,
    Activity(CachePurgeRetry),
}

pub async fn retry_until_idle<F, Fut>(
    delay_ms: u64,
    mut backoff_ms: u64,
    busy_window_ms: i64,
    mut attempt: F,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<TimerRetry>>,
{
    use crate::clock::now_ms;

    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    let mut deadline = now_ms().saturating_add(busy_window_ms);
    while let Some(retry) = attempt().await {
        let now = now_ms();
        let sleep_ms = match retry {
            TimerRetry::OperationBusy if now >= deadline => return,
            TimerRetry::OperationBusy => backoff_ms,
            TimerRetry::Activity(retry) => {
                deadline = now.saturating_add(busy_window_ms);
                match retry {
                    CachePurgeRetry::Backoff => {
                        backoff_ms = backoff_ms.saturating_mul(2).min(60_000);
                        backoff_ms
                    }
                    CachePurgeRetry::At(expiry) => {
                        // Keep the full slot-contention window after the known expiry.
                        deadline = deadline.max(expiry.saturating_add(busy_window_ms));
                        expiry.saturating_sub(now).max(0) as u64
                    }
                }
            }
        };
        tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
    }
}
