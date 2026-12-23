use std::sync::Arc;

use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core::write_ledger::store_labelled;

use super::ManagerRuntime;

impl ManagerRuntime {
    pub(super) async fn prepare_inbox_worker(
        &self,
        placement: &WorkerPlacement,
        label: String,
    ) -> bool {
        let prepare = async {
            let consumer = match self.work.llm_runner_consumer_for_placement(placement).await {
                Ok(consumer) => consumer,
                Err(error) => {
                    eprintln!("[inbox] worker delivery waits for Broca: {}", error.message);
                    return false;
                }
            };
            let ready = match consumer.prepare_inbox_capabilities().await {
                Ok(()) => true,
                Err(error) => {
                    eprintln!("[inbox] worker delivery waits for runner capabilities: {error}");
                    false
                }
            };
            self.inbox
                .set_broca_executor(Arc::new(self.work.llm_runner_effect_executor(consumer)));
            ready
        };
        match tokio::time::timeout(
            crate::llm_runner_consumer::CALL_TIMEOUT,
            store_labelled(label, prepare),
        )
        .await
        {
            Ok(ready) => ready,
            Err(error) => {
                tracing::warn!(?placement, %error, "Preparing worker delivery on this runner timed out; skipping it this pass and checking the other runners");
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::{task_record::RecordTaskInput, ManagerTaskStore};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn worker_prepare_does_not_read_task_history() {
        let runtime = crate::manager_runtime::tests::runtime();
        for n in 0..512 {
            runtime
                .store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: format!("worker-prepare-history-{n}"),
                        status_snapshot: "completed".into(),
                        task_state: Some("completed".into()),
                        routing_json: Some(
                            serde_json::json!({"project_id":"stored-project", "decisionID":n.to_string()})
                                .to_string(),
                        ),
                        ..Default::default()
                    },
                    n,
                )
                .unwrap();
        }
        let consumer = Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::plan_consumer_for_test(true),
        );
        let placement = consumer.worker_placement();
        runtime.work.set_llm_runner_consumer_for_test(consumer);

        // The former restore swallowed a read error and still prepared the worker.
        // Check the counter as well as readiness so a swallowed scan cannot pass.
        static DENIED: AtomicUsize = AtomicUsize::new(0);
        runtime.store.deny_sql_table_read("manager_task", &DENIED);
        let ready = runtime
            .prepare_inbox_worker(&placement, "inbox_scheduler:worker_prepare".into())
            .await;
        runtime.store.clear_sql_fault();
        assert!(ready);
        assert_eq!(
            DENIED.load(Ordering::SeqCst),
            0,
            "worker prepare read manager_task"
        );
    }
}
