//! Checks trust for the worker prompts and stopped turns a catalog withdrawal holds, and
//! starts the released ones.
//!
//! One pass covers every worker that is due, with one shared trust read. A stopped turn's
//! continuation goes out alone; the prompts behind it follow in their queued order once
//! the runner delivered it or its place ended.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use prefrontal_core::effects::types::{EffectStatus, IntentOutcome};
use prefrontal_core::effects::{EffectStore, ReconcileBackoff};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::ManagerTaskStore;

use super::work_ports::WorkPorts;
use super::work_service::WorkService;
use super::worker_catalog_stop::RunOrigin;
use crate::clock::now_ms;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::catalog_policy::{
    CatalogHint, CatalogHold, CatalogHoldState, CatalogPolicy, CatalogSurface,
};
use crate::llm_runner_consumer::refused_send::refused_send_is_live;
use crate::llm_runner_consumer::worker_catalog::{
    continuation_effect, edit_records, held_inputs, initial_prompt_is_held, read_turn,
    runs_after_stop, turn_blocks, CatalogTurn, CatalogWaits, WorkerCatalog, CATALOG_REREAD_MS,
};
use crate::work_run_state::parse_llm_runner_run_state;

#[derive(Default)]
pub(crate) struct CatalogDriver {
    waits: CatalogWaits,
    /// Set once the workers held before this process started are in `waits`.
    seeded: AtomicBool,
    hint: Mutex<Option<CatalogHint>>,
    running: tokio::sync::Mutex<()>,
}

/// One waiting hold, as the pass read it.
struct Waiting {
    task_id: String,
    effect_id: String,
    hold: CatalogHold,
}

impl WorkService {
    pub(crate) fn worker_catalog(&self) -> Option<WorkerCatalog> {
        self.catalog_policy.get().map(|policy| WorkerCatalog {
            policy: Arc::clone(policy),
            waits: Arc::clone(&self.catalog_driver.waits),
        })
    }

    /// Whether the launch brief is held. It has not failed, so no launch deadline runs.
    pub(super) fn launch_waits_for_catalog(&self, task_id: &str) -> bool {
        self.ctx
            .store
            .get_task(task_id)
            .ok()
            .flatten()
            .is_some_and(|task| initial_prompt_is_held(&task))
    }

    pub(super) fn watch_worker_catalog(&self, task_id: &str, at: i64) {
        let mut waits = self
            .catalog_driver
            .waits
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let due = waits.entry(task_id.to_owned()).or_insert(at);
        *due = at.min(*due);
    }

    fn worker_catalog_due(&self, policy: &CatalogPolicy) -> bool {
        let driver = &self.catalog_driver;
        if !driver.seeded.load(Ordering::Acquire) {
            return true;
        }
        let now = policy.now_ms();
        let hinted = *policy.subscribe_hints().borrow() != *driver.hint.lock().unwrap();
        let waits = driver.waits.lock().unwrap_or_else(|e| e.into_inner());
        waits.values().any(|due| hinted || *due <= now)
    }

    /// Start a pass on its own task when one is due, so its runner calls never delay the
    /// caller's tick.
    pub(super) fn spawn_worker_catalog_pass(self: &Arc<Self>, ports: &Arc<dyn WorkPorts>) {
        let due = self
            .catalog_policy
            .get()
            .is_some_and(|policy| self.worker_catalog_due(policy));
        if due && self.catalog_driver.running.try_lock().is_ok() {
            let work = Arc::clone(self);
            let ports = Arc::clone(ports);
            tokio::spawn(async move { work.drive_worker_catalog(ports.as_ref()).await });
        }
    }

    pub async fn drive_worker_catalog(&self, ports: &dyn WorkPorts) {
        let Some(policy) = self.catalog_policy.get().cloned() else {
            return;
        };
        let driver = Arc::clone(&self.catalog_driver);
        let Ok(_running) = driver.running.try_lock() else {
            return;
        };
        if !driver.seeded.load(Ordering::Acquire) {
            let Ok(tasks) =
                Box::pin(self.non_terminal_tasks_off_runtime("task_lifecycle.catalog_holds")).await
            else {
                return;
            };
            for task in &tasks {
                if read_turn(task).is_some() || !held_inputs(task).is_empty() {
                    self.watch_worker_catalog(&task.background_task_id, 0);
                }
            }
            driver.seeded.store(true, Ordering::Release);
        }
        let now = policy.now_ms();
        let hint = *policy.subscribe_hints().borrow();
        let hinted = std::mem::replace(&mut *driver.hint.lock().unwrap(), hint) != hint;
        let due: Vec<String> = {
            let mut waits = driver.waits.lock().unwrap_or_else(|e| e.into_inner());
            let due = waits
                .iter()
                .filter(|(_, at)| hinted || **at <= now)
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>();
            waits.retain(|id, _| !due.contains(id));
            due
        };
        let mut live = Vec::new();
        for id in due {
            let Ok(Some(task)) = self.ctx.store.get_task(&id) else {
                continue;
            };
            if !refused_send_is_live(&task) {
                self.retire_worker_catalog_turn(&task);
                continue;
            }
            if self.worker_is_paused(&id) {
                // A pause keeps the hold as it is, without trust checks.
                self.watch_worker_catalog(&id, now.saturating_add(CATALOG_REREAD_MS));
                continue;
            }
            heap_future(|| self.reread_unverified_stop(ports, &task)).await;
            heap_future(|| self.retire_superseded_continuation(&policy, &id)).await;
            live.push(id);
        }
        let waiting = live
            .iter()
            .flat_map(|id| self.waiting_holds(id))
            .collect::<Vec<_>>();
        let holds = waiting.iter().map(|wait| &wait.hold).collect::<Vec<_>>();
        if let Some(check) = policy.check_batch(&holds, hint).await {
            for wait in &waiting {
                let mut next = wait.hold.clone();
                if !policy.apply_check(&mut next, &check, CatalogSurface::Worker) {
                    continue;
                }
                let at = next.next_check_at_ms().unwrap_or(now);
                let saved = edit_records(&self.ctx.store, &wait.task_id, now_ms(), |_, records| {
                    let held = records.held_mut(&wait.task_id, &wait.effect_id)?;
                    if held.hold != wait.hold {
                        return None;
                    }
                    held.hold = next.clone();
                    records.set_retry_at(&wait.effect_id, at);
                    Some(())
                });
                if let Err(error) = saved {
                    tracing::warn!(task_id = %wait.task_id, %error,
                        "a worker's catalog check was not recorded; the next pass repeats it");
                }
            }
        }
        for id in live {
            heap_future(|| self.send_released_prompts(ports, &policy, &id)).await;
            if let Some(at) = self.next_catalog_look(&id, policy.now_ms()) {
                self.watch_worker_catalog(&id, at);
            }
        }
    }

    fn waiting_holds(&self, task_id: &str) -> Vec<Waiting> {
        let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
            return vec![];
        };
        let turn = read_turn(&task).and_then(|turn| {
            let effect_id = continuation_effect(task_id, turn.stopped_run()?);
            Some((effect_id, turn.held?.hold))
        });
        let inputs = held_inputs(&task)
            .into_iter()
            .filter_map(|send| Some((send.effect_id, send.catalog?.hold)));
        turn.into_iter()
            .chain(inputs)
            .filter(|(_, hold)| hold.state() == CatalogHoldState::Waiting)
            .map(|(effect_id, hold)| Waiting {
                task_id: task_id.to_owned(),
                effect_id,
                hold,
            })
            .collect()
    }

    fn next_catalog_look(&self, task_id: &str, now: i64) -> Option<i64> {
        let task = self.ctx.store.get_task(task_id).ok().flatten()?;
        if !refused_send_is_live(&task) {
            return None;
        }
        let reread = now.saturating_add(CATALOG_REREAD_MS);
        let turn = read_turn(&task).filter(CatalogTurn::blocks).map(|turn| {
            turn.held
                .filter(|held| held.hold.state() == CatalogHoldState::Waiting)
                .and_then(|held| held.hold.next_check_at_ms())
                .unwrap_or(reread)
        });
        let inputs = held_inputs(&task).into_iter().map(|send| {
            send.catalog
                .and_then(|held| held.hold.next_check_at_ms())
                .unwrap_or_else(|| send.retry_at.clamp(now.saturating_add(1_000), reread))
        });
        turn.into_iter().chain(inputs).min()
    }

    /// Send what a verified answer released: a continuation first, then each prompt after
    /// the one before it reached the runner.
    async fn send_released_prompts(
        &self,
        ports: &dyn WorkPorts,
        policy: &CatalogPolicy,
        task_id: &str,
    ) {
        let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
            return;
        };
        if self.worker_is_paused(task_id) {
            return;
        }
        if turn_blocks(&task) {
            heap_future(|| self.send_continuation(ports, policy, &task)).await;
            let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
                return;
            };
            if turn_blocks(&task) {
                return;
            }
        }
        let effects = held_inputs(&task)
            .into_iter()
            .map(|send| send.effect_id)
            .collect::<Vec<_>>();
        for effect_id in effects {
            let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
                return;
            };
            let Some(send) = held_inputs(&task)
                .into_iter()
                .find(|send| send.effect_id == effect_id)
            else {
                continue;
            };
            let Some(held) = send.catalog else { continue };
            if held.hold.state() != CatalogHoldState::Released {
                return;
            }
            let expired = send.recorded.request["expires_at_ms"]
                .as_i64()
                .is_some_and(|at| at <= policy.now_ms());
            if expired && held.hold.active_send().is_none() {
                self.expire_held_prompt(task_id, &effect_id);
                continue;
            }
            if send.retry_at <= policy.now_ms() {
                self.redrive_held_effect(ports, &effect_id).await;
            }
            let unsent = self
                .ctx
                .store
                .get_task(task_id)
                .ok()
                .flatten()
                .is_none_or(|task| {
                    held_inputs(&task)
                        .iter()
                        .filter(|send| send.effect_id == effect_id)
                        .filter_map(|send| send.catalog.as_ref())
                        .any(|held| held.hold.active_send().is_none())
                });
            if unsent {
                return;
            }
        }
    }

    async fn redrive_held_effect(&self, ports: &dyn WorkPorts, effect_id: &str) {
        if let Ok(Some(intent)) = self.ctx.store.get_intent(effect_id) {
            ports
                .reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
                .await;
        }
    }

    async fn send_continuation(
        &self,
        ports: &dyn WorkPorts,
        policy: &CatalogPolicy,
        task: &ManagerTaskRecord,
    ) {
        let task_id = &task.background_task_id;
        let Some(turn) = read_turn(task) else { return };
        let (Some(run), Some(held)) = (turn.stopped_run(), turn.held.as_ref()) else {
            return;
        };
        if held.hold.state() != CatalogHoldState::Released
            || !policy.can_dispatch(&held.hold, CatalogSurface::Worker)
            || turn
                .kept
                .as_ref()
                .is_some_and(|kept| kept.retry_at > policy.now_ms())
        {
            return;
        }
        let (Some(session), Some(provider), Some(text)) = (
            task.session_id.as_deref(),
            task.owner_provider_id.as_deref(),
            policy.continuation_text(CatalogSurface::Worker),
        ) else {
            return;
        };
        let effect_id = continuation_effect(task_id, run);
        let intent = match self.ctx.store.get_intent(&effect_id) {
            Ok(intent) => intent,
            Err(_) => return,
        };
        match intent.map(|intent| intent.status) {
            // The prompt goes out as every continuation of this worker does, with the
            // session's recorded settings.
            None => {
                heap_future(|| {
                    self.send_worker_prompt_with_effect_id(
                        ports,
                        session,
                        provider,
                        text,
                        effect_id.clone(),
                    )
                })
                .await;
            }
            Some(EffectStatus::Terminal | EffectStatus::Superseded) => {}
            Some(EffectStatus::Completed) => {
                // The runner took it without saying how it was delivered.
                if let Some(send) = held.hold.active_send() {
                    self.read_recorded_send(task, session, &send.send_id).await;
                }
            }
            Some(_) => self.redrive_held_effect(ports, &effect_id).await,
        }
        let refused = self
            .ctx
            .store
            .get_intent(&effect_id)
            .ok()
            .flatten()
            .is_some_and(|intent| {
                matches!(
                    intent.status,
                    EffectStatus::Terminal | EffectStatus::Superseded
                )
            });
        if refused {
            // Another final refusal ended it. It is not sent again.
            self.end_continuation(task_id, run);
        }
    }

    pub(super) fn end_continuation(&self, task_id: &str, run: &str) {
        let ended = edit_records(&self.ctx.store, task_id, now_ms(), |_, records| {
            (records.turn.stopped_run() == Some(run)).then(|| records.turn.end_continuation())
        });
        if let Err(error) = ended {
            tracing::warn!(task_id, run, %error, "a worker's catalog continuation was not retired");
        }
    }

    /// The prompt's own expiry passed while it was held, so it is never sent.
    fn expire_held_prompt(&self, task_id: &str, effect_id: &str) {
        let dropped = edit_records(&self.ctx.store, task_id, now_ms(), |_, records| {
            records.input_mut(effect_id)?;
            records.drop_input(effect_id);
            Some(())
        });
        if matches!(dropped, Ok(Some(()))) {
            let outcome = IntentOutcome::Terminal {
                error_code: Some(cortexkit_role_llm_runner::errors::EXPIRED.into()),
                error_json: None,
            };
            let _ = crate::reconcile_driver::settle_open_intent(
                self.ctx.store.as_ref(),
                effect_id,
                outcome,
                now_ms(),
            );
        }
    }

    fn retire_worker_catalog_turn(&self, task: &ManagerTaskRecord) {
        if task.finalized_at.is_some() || read_turn(task).is_none() {
            return;
        }
        let retired = edit_records(
            &self.ctx.store,
            &task.background_task_id,
            now_ms(),
            |task, records| {
                (!refused_send_is_live(task)).then(|| records.turn = CatalogTurn::default())
            },
        );
        if let Err(error) = retired {
            tracing::warn!(task_id = %task.background_task_id, %error,
                "a stopped worker's catalog hold was not removed");
        }
    }

    /// Read a stop again whose receipt or full error could not be read before.
    async fn reread_unverified_stop(&self, ports: &dyn WorkPorts, task: &ManagerTaskRecord) {
        let Some(stop) = read_turn(task).and_then(|turn| turn.unverified) else {
            return;
        };
        let Some(session) = task.session_id.as_deref() else {
            return;
        };
        let Ok(Some((_, snapshot))) = self
            .llm_runner_status_snapshot_for_task_as(ports, task, session, "catalog_stop")
            .await
        else {
            return;
        };
        let Ok(Some(task)) = self.ctx.store.get_task(&task.background_task_id) else {
            return;
        };
        if parse_llm_runner_run_state(&task).status_run_id() == Some(stop.run_id.as_str()) {
            heap_future(|| self.settle_catalog_stop(ports, &task, session, &snapshot)).await;
        } else {
            // A later turn took over before this stop was ever proven.
            let _ = edit_records(
                &self.ctx.store,
                &task.background_task_id,
                now_ms(),
                |_, records| {
                    (records.turn.unverified.as_ref() == Some(&stop)).then(|| {
                        records.turn.unverified = None;
                    })
                },
            );
        }
    }

    /// A later turn makes a continuation obsolete, never a held prompt. A run whose own
    /// send was refused executed nothing, and one whose send cannot be read yet waits.
    async fn retire_superseded_continuation(&self, policy: &CatalogPolicy, task_id: &str) {
        let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
            return;
        };
        let state = parse_llm_runner_run_state(&task);
        let (Some(run), Some(session)) = (
            read_turn(&task).and_then(|turn| turn.stopped_run().map(str::to_owned)),
            task.session_id.as_deref(),
        ) else {
            return;
        };
        for later in runs_after_stop(&task, &state) {
            let origin = self
                .run_origin(policy, &task, session, &state, &later)
                .await;
            if matches!(origin, Ok(RunOrigin::Refused)) {
                self.note_refused_run(task_id, &later);
            }
            if matches!(
                origin,
                Ok(RunOrigin::Turn(..) | RunOrigin::Unknown | RunOrigin::NotOurs)
            ) {
                // A continuation that landed already moved its hold to that run.
                self.end_continuation(task_id, &run);
                return;
            }
        }
    }
}
