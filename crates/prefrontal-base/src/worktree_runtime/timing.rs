//! Inclusive maintenance substeps, collected only while the recovery loop runs them.

use std::cell::RefCell;
use std::future::Future;
use std::time::{Duration, Instant};

tokio::task_local! {
    static STEPS: RefCell<Vec<StepTiming>>;
}

pub struct StepTiming {
    pub name: &'static str,
    pub duration: Duration,
    pub calls: u64,
}

pub async fn collect<F: Future>(work: F) -> (F::Output, Vec<StepTiming>) {
    STEPS
        .scope(RefCell::default(), async {
            let result = work.await;
            (result, STEPS.with(|steps| steps.take()))
        })
        .await
}

pub async fn collect_off_runtime<F>(work: F) -> (F::Output, Vec<StepTiming>)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    off_runtime(collect(work)).await
}

/// Poll maintenance on the blocking pool: its filesystem and database calls
/// can wait, while its async registry calls still use the owning runtime.
pub fn off_runtime<F>(work: F) -> impl Future<Output = F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let work = inherit_label(work);
    async move {
        let runtime = tokio::runtime::Handle::current();
        // A dropped JoinHandle does not cancel spawn_blocking. Closing this
        // channel drops the pass at its next yield, just like an aborted task.
        let (owner, mut cancelled) = tokio::sync::oneshot::channel::<()>();
        let joined = tokio::task::spawn_blocking(move || {
            runtime.block_on(async move {
                tokio::select! {
                    biased;
                    _ = &mut cancelled => None,
                    result = work => Some(result),
                }
            })
        })
        .await;
        drop(owner);
        match joined {
            Ok(result) => result.expect("the maintenance owner is still awaiting the pass"),
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => panic!("worktree maintenance worker failed: {error}"),
        }
    }
}

pub struct Step {
    name: &'static str,
    started: Instant,
    previous_label: Option<String>,
}

impl Step {
    pub fn enter(name: &'static str) -> Self {
        Self {
            name,
            started: Instant::now(),
            previous_label: STEPS
                .try_with(|_| ())
                .ok()
                .and_then(|()| prefrontal_core::write_ledger::replace_store_label(label(name))),
        }
    }
}

fn label(name: &str) -> String {
    format!("recovery_loop:worktree_maintenance:{name}")
}

impl Drop for Step {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed();
        let _ = STEPS.try_with(|steps| {
            let mut steps = steps.borrow_mut();
            if let Some(step) = steps.iter_mut().find(|step| step.name == self.name) {
                step.duration += elapsed;
                step.calls += 1;
            } else {
                steps.push(StepTiming {
                    name: self.name,
                    duration: elapsed,
                    calls: 1,
                });
            }
        });
        if let Some(previous) = self.previous_label.take() {
            prefrontal_core::write_ledger::replace_store_label(previous);
        }
    }
}

pub fn measure<T>(name: &'static str, work: impl FnOnce() -> T) -> T {
    let _step = Step::enter(name);
    work()
}

pub async fn measure_async<F: Future>(name: &'static str, work: F) -> F::Output {
    let _step = Step::enter(name);
    work.await
}

/// Blocking workers do not inherit the caller's task-local store label.
pub fn blocking<T>(name: &'static str, work: impl FnOnce() -> T) -> T {
    prefrontal_core::write_ledger::with_store_label(label(name), work)
}

/// Carry the current store label into a spawned audit; task locals are not inherited.
pub fn inherit_label<F: Future>(work: F) -> impl Future<Output = F::Output> {
    let label = prefrontal_core::write_ledger::current_store_label();
    async move {
        match label {
            Some(label) => prefrontal_core::write_ledger::store_labelled(label, work).await,
            None => work.await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::write_ledger::{current_store_label, store_labelled};

    #[tokio::test]
    async fn off_runtime_maintenance_stops_when_its_owner_is_aborted() {
        use tokio::sync::oneshot;

        struct OnDrop(Option<oneshot::Sender<()>>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                let _ = self.0.take().unwrap().send(());
            }
        }

        let (entered, entered_rx) = oneshot::channel();
        let (stopped, stopped_rx) = oneshot::channel();
        let pass = tokio::spawn(off_runtime(async move {
            let _guard = OnDrop(Some(stopped));
            entered.send(()).unwrap();
            std::future::pending::<()>().await;
        }));
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .unwrap()
            .unwrap();
        pass.abort();
        assert!(pass.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(5), stopped_rx)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn maintenance_steps_accumulate_and_restore_nested_store_labels() {
        store_labelled("outer", async {
            let (_, steps) = collect(async {
                for _ in 0..2 {
                    let _step = Step::enter("worktree_pool_roots");
                    tokio::task::yield_now().await;
                    assert_eq!(current_store_label(), Some(label("worktree_pool_roots")));
                    measure("worktree_root_policy", || {
                        assert_eq!(current_store_label(), Some(label("worktree_root_policy")));
                    });
                    assert_eq!(current_store_label(), Some(label("worktree_pool_roots")));
                }
            })
            .await;
            assert_eq!(current_store_label().as_deref(), Some("outer"));
            assert_eq!(steps.len(), 2);
            assert!(steps.iter().all(|step| step.calls == 2));
            assert!(steps.iter().all(|step| step.duration > Duration::ZERO));
        })
        .await;
    }

    #[tokio::test]
    async fn maintenance_blocking_worker_store_label_names_its_step() {
        let label =
            tokio::task::spawn_blocking(|| blocking("worktree_prune_outputs", current_store_label))
                .await
                .unwrap();
        assert_eq!(label, Some(super::label("worktree_prune_outputs")));
    }

    #[tokio::test]
    async fn maintenance_steps_outside_recovery_keep_the_request_store_label() {
        store_labelled("launch", async {
            measure("worktree_pool_roots", || {
                assert_eq!(current_store_label().as_deref(), Some("launch"));
            });
        })
        .await;
    }

    #[tokio::test]
    async fn maintenance_spawned_audit_inherits_its_store_label() {
        store_labelled("audit", async {
            let label = tokio::spawn(inherit_label(async {
                tokio::task::yield_now().await;
                current_store_label()
            }))
            .await
            .unwrap();
            assert_eq!(label.as_deref(), Some("audit"));
        })
        .await;
    }
}
