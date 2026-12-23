use std::{future::Future, ops::ControlFlow, sync::Arc, time::Duration};

use prefrontal_core_store::CoreStoreError;

use super::{now_ms, ManagerRuntime};

impl ManagerRuntime {
    /// Retry a startup pass until it reports completion. A panic retries on the
    /// next tick; a completed pass clears its panic streak before the task exits.
    pub fn spawn_startup_cadence<F, Fut>(
        &self,
        pass: &'static str,
        mut run: F,
    ) -> tokio::task::JoinHandle<()>
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: Future<Output = ControlFlow<()>> + Send,
    {
        let ledger = Arc::clone(&self.cadence_panics);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                let result = ledger
                    .run_pass(
                        pass,
                        prefrontal_core::write_ledger::store_labelled(pass, async { run().await }),
                        now_ms,
                    )
                    .await;
                if result == Some(ControlFlow::Break(())) {
                    break;
                }
            }
        })
    }

    /// An already-prepared index is a successful startup pass too.
    pub fn spawn_startup_index_builder<T: Send + 'static>(
        &self,
        pass: &'static str,
        prepare: impl Fn() -> Result<T, CoreStoreError> + Clone + Send + 'static,
    ) -> tokio::task::JoinHandle<()> {
        self.spawn_startup_store_worker(pass, move || prepare().map(|_| true))
    }

    /// Run one blocking unit per startup tick, stopping when it reports completion.
    pub fn spawn_startup_store_worker(
        &self,
        pass: &'static str,
        run: impl Fn() -> Result<bool, CoreStoreError> + Clone + Send + 'static,
    ) -> tokio::task::JoinHandle<()> {
        self.spawn_startup_cadence(pass, move || {
            let run = run.clone();
            async move {
                match tokio::task::spawn_blocking(run).await {
                    Ok(Ok(true)) => return ControlFlow::Break(()),
                    Ok(Ok(false)) => {}
                    Ok(Err(error)) => {
                        tracing::error!(pass, %error, "startup store worker failed")
                    }
                    Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                    Err(error) => {
                        tracing::error!(pass, %error, "startup store worker join failed")
                    }
                }
                ControlFlow::Continue(())
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    #[tokio::test(start_paused = true)]
    async fn startup_builder_retries_failure_and_panic_then_stops() {
        let runtime = super::super::tests::runtime();
        let attempts = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&attempts);
        let handle = runtime.spawn_startup_index_builder("startup_retry_probe", move || {
            match counter.fetch_add(1, Relaxed) {
                0 => Err(CoreStoreError::new("injected preparation failure".into())),
                1 => panic!("injected preparation panic"),
                _ => Ok(()),
            }
        });
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("builder must exit on a successful pass")
            .unwrap();
        tokio::time::advance(Duration::from_secs(60)).await;
        tokio::task::yield_now().await;
        assert_eq!(attempts.load(Relaxed), 3);
        let panics = &runtime.cadence_panics.snapshot()["startup_retry_probe"];
        assert_eq!((panics.total, panics.consecutive), (1, 0));
        assert_eq!(panics.last_message, "injected preparation panic");
    }

    #[tokio::test(start_paused = true)]
    async fn startup_builder_stops_after_one_attempt_when_index_is_ready() {
        let runtime = super::super::tests::runtime();
        let store = Arc::clone(&runtime.store);
        store.prepare_sidekick_journal_retention_indexes().unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&attempts);
        let async_worker = std::thread::current().id();
        let handle = runtime.spawn_startup_index_builder("ready_index_probe", move || {
            assert_ne!(
                std::thread::current().id(),
                async_worker,
                "index work must not occupy the async thread"
            );
            counter.fetch_add(1, Relaxed);
            store.prepare_sidekick_journal_retention_indexes()
        });
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("already-ready builder must finish on its first pass")
            .unwrap();
        tokio::time::advance(Duration::from_secs(60)).await;
        tokio::task::yield_now().await;
        assert_eq!(attempts.load(Relaxed), 1);
        assert!(runtime.cadence_panics.snapshot().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn startup_store_worker_keeps_ticking_until_complete() {
        let runtime = super::super::tests::runtime();
        let attempts = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&attempts);
        let handle = runtime.spawn_startup_store_worker("chunk_probe", move || {
            Ok(counter.fetch_add(1, Relaxed) == 2)
        });
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("the worker must stop after the final chunk")
            .unwrap();
        tokio::time::advance(Duration::from_secs(60)).await;
        tokio::task::yield_now().await;
        assert_eq!(attempts.load(Relaxed), 3);
    }
}
