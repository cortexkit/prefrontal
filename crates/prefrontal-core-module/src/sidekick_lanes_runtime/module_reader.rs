use super::*;
use crate::llm_runner_consumer::LlmRunnerReadSnapshot;
use crate::sidekick::inflight::module_requests::ModuleRequest;
use crate::sidekick_module_stop::{STOPPED_ERROR, STOPPED_SECTION};
use prefrontal_core_store::sidekick_progress::SidekickReroute;

impl Shared {
    pub(super) fn module_request(&self) -> Option<&ModuleRequest> {
        self.module.as_ref()?.request.as_deref()
    }
}

impl BrocaLanesBackend {
    pub(super) async fn run_reader(&self, context: TaskContext) -> TaskResult {
        let position = context.position;
        let (result, save) = match self.shared.module_request() {
            Some(request) => tokio::select! {
                biased;
                // Dropping the reader drops its send gate pass and its armed
                // send guard, which cancels only this reader's run.
                () = request.until_stopped(position) => return stopped(),
                result = self.read_task(context) => result,
            },
            None => match self.read_task_unless_held(context).await {
                Some(result) => result,
                None => return catalog_hold::held_result(),
            },
        };
        publish_result(self.shared.module_request(), position, result, |result| {
            if save && !self.shared.suspension.load(Ordering::SeqCst) {
                self.shared.manager.store.record_sidekick_lane_answer(
                    &self.shared.request_id,
                    position as u32,
                    &lane_resume::encode_answer(result),
                )?;
            }
            Ok::<_, prefrontal_core_store::CoreStoreError>(())
        })
    }

    pub(super) async fn read_task(&self, mut context: TaskContext) -> (TaskResult, bool) {
        let store = &self.shared.manager.store;
        let request_id = &self.shared.request_id;
        match store.sidekick_lane_answer(request_id, context.position as u32) {
            Ok(Some(raw)) => {
                return (
                    lane_resume::decode_answer(&raw)
                        .unwrap_or_else(|e| TaskResult::failed("lane_receipt_failed", e)),
                    false,
                )
            }
            Ok(None) => {}
            Err(error) => return (TaskResult::failed("lane_receipt_failed", error), false),
        }
        if let Err(refusal) = self.admit_task(&mut context).await {
            return (refusal, false);
        }
        let position = context.position;
        let binding = context.binding.clone();
        let rootless = context.task.root().is_none() && context.task.lane() != Lane::Review;
        let revision = self
            .shared
            .review_inputs
            .get(&position)
            .map(|input| input.revision(&binding))
            .transpose();
        let mut result = match revision {
            Ok(revision) => {
                let backend = Self {
                    shared: self.shared.clone(),
                    routing_root: context.task.root().map(|_| binding.clone()),
                };
                crate::sidekick::lanes::execute_task_with_revision(&backend, context, revision)
                    .await
            }
            Err(refusal) => refusal,
        };
        if rootless {
            if let Some(note) = self.sibling_root_hint(position, &binding).await {
                result.text = format!("{}\n\n{note}", result.text);
            }
        }
        (result, true)
    }
}

fn publish_result<E: std::fmt::Display>(
    request: Option<&ModuleRequest>,
    position: usize,
    result: TaskResult,
    save: impl FnOnce(&TaskResult) -> Result<(), E>,
) -> TaskResult {
    if request.is_some_and(|request| !request.complete(position, result.answered)) {
        return stopped();
    }
    if let Err(error) = save(&result) {
        if let Some(request) = request {
            request.receipt_failed(position);
        }
        return TaskResult::failed("lane_receipt_failed", error);
    }
    result
}

fn stopped() -> TaskResult {
    TaskResult {
        text: STOPPED_SECTION.into(),
        answered: false,
        timed_out: false,
        report: Default::default(),
    }
}

pub(super) fn stopped_outcome() -> LeadOutcome {
    LeadOutcome::Error {
        cause: STOPPED_ERROR.into(),
        report: Default::default(),
    }
}

impl BrocaSession {
    pub(super) fn note_module_running(&self) {
        if let Some(request) = self.shared.module_request() {
            request.model(
                self.slot.task,
                format!("{}/{}", self.model.provider, self.model.model),
                true,
            );
        }
    }

    pub(super) fn record_progress(
        &self,
        messages: &[CanonicalMessage],
        complete: bool,
        status: &LlmRunnerStatusSnapshot,
        reroute: Option<SidekickReroute>,
    ) {
        let (steps, at_ms) = super::super::sidekick_task_progress::record(
            &self.shared.manager,
            &self.shared.request_id,
            &self.session_id,
            messages,
            complete,
            status,
            reroute,
        );
        if let Some(request) = self.shared.module_request() {
            request.progress(self.slot.task, &self.session_id, steps, at_ms);
        }
    }

    pub(super) fn observe_module_usage(&self, run: &str, raw: Option<&Value>) {
        if let Some(module) = &self.shared.module {
            let tokens = module.usage.observe(
                self.slot.task,
                (&self.session_id, run),
                &self.model.provider,
                &self.model.model,
                raw,
            );
            if let Some(request) = &module.request {
                request.tokens(self.slot.task, tokens);
            }
        }
    }

    pub(super) fn note_module_usage(
        &self,
        run: Option<&str>,
        read: &LlmRunnerReadSnapshot,
        status: &LlmRunnerStatusSnapshot,
    ) {
        if let Some(run) = run.filter(|_| self.shared.module.is_some()) {
            let lineage = &read.lineage_state;
            if lineage.last_run_id.as_deref() == Some(run) {
                self.observe_module_usage(run, lineage.usage.as_ref());
            }
            if status
                .run_id
                .as_deref()
                .is_none_or(|reported| reported == run)
            {
                self.observe_module_usage(run, status.usage.as_ref());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sidekick_module_stop::{dispatch, ManagementCarrier};
    use std::{sync::mpsc, thread};
    use subc_protocol::Principal;

    #[test]
    fn sidekick_list_and_stop_answer_while_reader_receipt_write_is_blocked() {
        let manager = crate::manager_runtime::tests::runtime();
        let request = manager.sidekick_inflight.module_requests.begin(
            "sk_receipt".into(),
            "fixture-module".into(),
            "fixture-session".into(),
            "Receipt writer test".into(),
            1,
            ["explore", "map"].into_iter(),
        );
        let reader = request.request.as_ref();
        let dispatch = |method, params| {
            let principal = Principal::Reserved {
                module_id: "fixture-module".into(),
            };
            dispatch(
                &manager,
                Some(ManagementCarrier {
                    principal: Some(&principal),
                    scope: None,
                }),
                method,
                params,
            )
            .unwrap()
        };
        let (entered, writing) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let (responded, responses) = mpsc::channel();
        let (listed, stopped) = thread::scope(|scope| {
            let release = release;
            let writer = scope.spawn(move || {
                publish_result(Some(reader), 1, TaskResult::answered("answer"), |_| {
                    entered.send(()).unwrap();
                    released.recv().unwrap();
                    Err("receipt write failed")
                })
            });
            writing.recv_timeout(Duration::from_secs(5)).unwrap();
            let dispatch = &dispatch;
            scope.spawn(move || {
                let listed = dispatch("sidekick.module_requests", json!({}));
                let stopped = dispatch("sidekick.module_stop", json!({"request_id":"sk_receipt"}));
                responded.send((listed, stopped)).unwrap();
            });
            let answers = responses.recv_timeout(Duration::from_secs(5));
            release.send(()).unwrap();
            let outcome = writer.join().unwrap();
            assert!(!outcome.answered);
            assert!(outcome.text.starts_with("Failed (lane_receipt_failed): "));
            answers.expect("list and stop must answer before the receipt writer is released")
        });
        assert_eq!(listed["requests"][0]["tasks"][0]["state"], "answered");
        assert_eq!(stopped["tasks"][0]["state"], "answered");
        assert_eq!(stopped["tasks"][1]["state"], "stopped");
        let failed = dispatch("sidekick.module_stop", json!({"request_id":"sk_receipt"}));
        assert_eq!(failed["tasks"][0]["state"], "failed");
        let late = publish_result(
            Some(reader),
            2,
            TaskResult::answered("late"),
            |_| -> Result<(), &str> { panic!("a stopped reader must not write a receipt") },
        );
        assert_eq!(late.text, STOPPED_SECTION);
    }
}
