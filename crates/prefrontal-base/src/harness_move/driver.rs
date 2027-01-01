use std::{collections::BTreeMap, future::Future, sync::Mutex, time::Duration};

use prefrontal_core_store::{
    runner_head::switch_harness::{app::*, HarnessSwitch, SwitchPhase},
    AlfonsoCoreStore, CoreStoreError,
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use tokio::{
    sync::{watch, Notify},
    time::Instant,
};

use super::{registry::Shared, start::runner_module};

mod abort;
mod forward;
mod hold;
mod notices;
pub use notices::stopped_cause;
mod owner;
pub use owner::module_title;
mod postpoint;
mod sealed;
mod wrap_up;

use owner::Owner;
use sealed::is_sealed;

pub(super) const STOP_MESSAGE: &str = "The move to another harness stopped before it finished.";
/// The check named what it can't move. The obstacles stay in the stop's detail.
const CHECK_REFUSED_MESSAGE: &str =
    "Magic Context checked this chat's memory and found something it can't move. Nothing moved.";
/// The last sentence of the stop message when a module ended a switch before
/// anything moved.
const GOES_ON: &str = "The Fonso goes on where it was.";

#[derive(Clone, Copy)]
enum Path {
    Forward,
    Abort,
    Postpoint,
}

pub struct Driver<'a> {
    shared: &'a Shared,
    id: &'a str,
    pub wake: watch::Receiver<()>,
    notice_due: Notify,
    owner_calls: Mutex<BTreeMap<SwitchCall, owner::CallHealth>>,
}

impl<'a> Driver<'a> {
    pub fn new(shared: &'a Shared, id: &'a str, wake: watch::Receiver<()>) -> Self {
        Self {
            shared,
            id,
            wake,
            notice_due: Notify::new(),
            owner_calls: Mutex::default(),
        }
    }

    pub async fn drive(&mut self) {
        self.wake.borrow_and_update();
        let notice_saved = Notify::new();
        // Notice delivery and cutover share a lease but neither waits for the
        // other's RPCs. The lease retires only when both kinds of work are clear.
        tokio::select! {
            _ = self.drive_steps(&notice_saved) => {},
            _ = self.deliver_notices(&notice_saved) => {},
        }
    }

    async fn drive_steps(&self, notice_saved: &Notify) {
        let mut wake = self.wake.clone();
        loop {
            wake.borrow_and_update();
            match self.tick().await {
                Ok(Tick::Progress) => {}
                Ok(Tick::Idle) => return,
                Ok(Tick::NoticesPending) => {
                    self.notice_due.notify_one();
                    tokio::select! {
                        _ = wake.changed() => {},
                        _ = notice_saved.notified() => {},
                    }
                }
                Err(error) => {
                    tracing::warn!(switch_id = self.id, %error, "harness switch store failure");
                    tokio::select! {
                        _ = wake.changed() => {},
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {},
                    }
                }
            }
        }
    }

    async fn tick(&self) -> Result<Tick, CoreStoreError> {
        let Some(row) = self.row()? else {
            return Ok(Tick::Idle);
        };
        if row.is_legacy_copy() && row.phase == SwitchPhase::Open && !row.cancelled_by_restore() {
            let app = progress(&row);
            if app.point_of_no_return_at_ms.is_some() && !app.legacy_copy_finishing {
                return Ok(
                    if self
                        .store()
                        .prepare_legacy_copy_finish(self.id, self.now())?
                    {
                        Tick::Progress
                    } else {
                        Tick::Idle
                    },
                );
            }
            if app.point_of_no_return_at_ms.is_none()
                && (app.abort.is_none() || row.state == SwitchState::Stuck)
            {
                return Ok(
                    if self
                        .store()
                        .prepare_legacy_copy_abort(self.id, self.now())?
                    {
                        Tick::Progress
                    } else {
                        Tick::Idle
                    },
                );
            }
        }
        if row.state != SwitchState::Running {
            return Ok(if notices::next_notice(&row).is_some() {
                Tick::NoticesPending
            } else {
                Tick::Idle
            });
        }
        let app = progress(&row);
        if row.cancelled_by_restore() {
            use prefrontal_core_store::restored::RestoreStep;
            if !self.store().restored_marker()?.is_some_and(|marker| {
                marker.is_done(RestoreStep::Machine) && marker.is_done(RestoreStep::Residence)
            }) {
                self.pause(Path::Abort, Duration::from_secs(5)).await?;
                return Ok(Tick::Progress);
            }
            if self
                .store()
                .restored_chat_agent(&row.source.agent_id)?
                .is_none()
            {
                return Ok(Tick::Idle);
            }
            let runner = super::start::runner_module(&row.target_harness);
            let (source, destination) = tokio::join!(
                self.source_runner(&row)
                    .sealed_stores(&row.source.runner_module, &row.source.harness),
                self.destination_runner(&row)
                    .sealed_stores(runner, &row.target_harness),
            );
            if source.is_err() || destination.is_err() {
                self.pause(Path::Abort, Duration::from_secs(5)).await?;
                return Ok(Tick::Progress);
            }
        }
        if app.abort.is_some() && is_sealed(&row) {
            self.abort_sealed(&row).await?;
        } else if app.abort.is_some() {
            self.abort(&row).await?;
        } else if app.point_of_no_return_at_ms.is_some() {
            self.after_point_of_no_return(&row).await?;
        } else if row.source_received {
            self.begin_abort(app.step, SwitchStopCode::SourceReceived)?;
        } else {
            match app.step {
                SwitchStep::Seal => self.seal(&row).await?,
                SwitchStep::Hold => self.hold(&row).await?,
                SwitchStep::WrapUp => self.wrap_up(&row).await?,
                SwitchStep::Export => self.export(&row).await?,
                SwitchStep::Import => self.import_sealed(&row).await?,
                SwitchStep::Check => self.check(&row).await?,
                _ => return Err(inconsistent("unentered point of no return")),
            }
        }
        Ok(Tick::Progress)
    }

    fn store(&self) -> &AlfonsoCoreStore {
        &self.shared.store
    }

    fn now(&self) -> i64 {
        self.shared.now()
    }

    fn row(&self) -> Result<Option<HarnessSwitch>, CoreStoreError> {
        self.store().app_runner_head_switch(self.id)
    }

    fn begin_abort(&self, step: SwitchStep, code: SwitchStopCode) -> Result<(), CoreStoreError> {
        self.store().begin_app_runner_head_switch_abort(
            self.id,
            step,
            code,
            STOP_MESSAGE,
            self.now(),
        )?;
        Ok(())
    }

    fn set_step(
        &self,
        expected: SwitchStep,
        step: SwitchStep,
        state: SwitchStepState,
        until_ms: Option<i64>,
    ) -> Result<(), CoreStoreError> {
        self.store().set_app_runner_head_switch_step(
            self.id,
            expected,
            step,
            state,
            until_ms,
            self.now(),
        )?;
        Ok(())
    }

    fn advance(&self, from: SwitchStep, to: SwitchStep) -> Result<(), CoreStoreError> {
        self.set_step(from, to, SwitchStepState::Running, None)
    }

    fn active(&self, path: Path) -> Result<bool, CoreStoreError> {
        let Some(row) = self.row()? else {
            return Ok(false);
        };
        if row.state != SwitchState::Running {
            return Ok(false);
        }
        if row.cancelled_by_restore() {
            return Ok(matches!(path, Path::Abort));
        }
        if progress(&row).point_of_no_return_at_ms.is_some() {
            return Ok(matches!(path, Path::Postpoint) && row.state == SwitchState::Running);
        }
        let app = progress(&row);
        match path {
            Path::Forward => Ok(app.abort.is_none() && !row.source_received),
            Path::Postpoint => Ok(false),
            Path::Abort => {
                if app.abort.is_none() {
                    return Ok(false);
                }
                if !row.is_legacy_copy()
                    && app
                        .retry_deadline_ms
                        .is_some_and(|deadline| deadline <= self.now())
                {
                    self.expire_abort()?;
                    return Ok(false);
                }
                Ok(true)
            }
        }
    }

    fn prepare(&self, path: Path, call: SwitchCall) -> Result<bool, CoreStoreError> {
        if !self.active(path)? || !self.prepare_owner(call)? {
            return Ok(false);
        }
        if matches!((path, call), (Path::Forward, SwitchCall::Freeze)) {
            // An earlier build saved a busy answer. Without one, a cleanup asks
            // the source again, also when the reply to this poll gets lost.
            let answered = self.row()?.is_some_and(|row| {
                progress(&row).attempted_calls.contains(&call) && !unsettled(&row, call)
            });
            if answered {
                self.save(call, &Value::Null)?;
            }
        }
        self.active(path)
    }

    fn save(&self, call: SwitchCall, answer: &impl Serialize) -> Result<(), CoreStoreError> {
        let reply =
            serde_json::to_value(answer).map_err(|error| CoreStoreError::new(error.to_string()))?;
        self.store()
            .record_app_runner_head_switch_call_reply(self.id, call, &reply, self.now())?;
        Ok(())
    }

    async fn pause(&self, path: Path, duration: Duration) -> Result<bool, CoreStoreError> {
        let mut wake = self.wake.clone();
        let mut until = Instant::now() + duration;
        loop {
            if !self.active(path)? {
                return Ok(false);
            }
            if let Path::Abort = path {
                if let Some(deadline) = self.abort_deadline() {
                    until = until.min(deadline);
                }
            }
            tokio::select! {
                _ = tokio::time::sleep_until(until) => return self.active(path),
                _ = wake.changed() => {},
            }
        }
    }

    async fn await_rpc<T>(&self, future: impl Future<Output = T>) -> T {
        // On a wake, reread the row without dropping the pending owner call.
        // In particular a cancel cannot let cleanup overtake its reply.
        let mut wake = self.wake.clone();
        let mut deadline = self.abort_deadline();
        tokio::pin!(future);
        loop {
            tokio::select! {
                reply = &mut future => return reply,
                _ = wake.changed() => deadline = self.abort_deadline(),
                _ = sleep_optional(deadline) => {
                    if let Err(error) = self.expire_abort() {
                        tracing::warn!(switch_id = self.id, %error, "could not expire harness switch abort");
                    }
                    deadline = None;
                }
            }
        }
    }

    fn abort_deadline(&self) -> Option<Instant> {
        let row = self.row().ok()??;
        let app = progress(&row);
        if row.state == SwitchState::Running
            && app.abort.is_some()
            && !row.cancelled_by_restore()
            && !row.is_legacy_copy()
        {
            let remaining = app.retry_deadline_ms?.saturating_sub(self.now()).max(0);
            Some(Instant::now() + Duration::from_millis(remaining as u64))
        } else {
            None
        }
    }

    fn expire_abort(&self) -> Result<(), CoreStoreError> {
        self.mark_stuck(SwitchStopCode::AbortUnconfirmed)
    }

    fn mark_stuck(&self, code: SwitchStopCode) -> Result<(), CoreStoreError> {
        if self.store().mark_app_runner_head_switch_stuck(
            self.id,
            code,
            STOP_MESSAGE,
            self.now(),
        )? {
            self.stopped_halfway();
        }
        Ok(())
    }

    fn stopped_halfway(&self) {
        self.notice_due.notify_one();
        // The clean-up of a retired Fonso resumes a move that is being undone. Waking
        // it for a stop of that move would try a refusing owner again without a pause.
        let undoing = self.row().is_ok_and(|row| {
            row.is_some_and(|row| progress(&row).point_of_no_return_at_ms.is_none())
        });
        if !undoing {
            self.shared.switch_stopped.notify_one();
        }
    }
}

enum Tick {
    Progress,
    NoticesPending,
    Idle,
}

async fn sleep_optional(until: Option<Instant>) {
    if let Some(until) = until {
        tokio::time::sleep_until(until).await;
    } else {
        std::future::pending::<()>().await;
    }
}

fn remaining(deadline: i64, now: i64) -> Duration {
    Duration::from_millis(deadline.saturating_sub(now).max(0) as u64)
}

fn progress(row: &HarnessSwitch) -> &AppSwitchProgress {
    row.app.as_ref().expect("an app switch has progress")
}

fn reply<T: DeserializeOwned>(
    row: &HarnessSwitch,
    call: SwitchCall,
) -> Result<Option<T>, CoreStoreError> {
    progress(row)
        .call_replies
        .get(&call)
        .filter(|reply| !reply.is_null())
        .map(|reply| {
            serde_json::from_value(reply.clone())
                .map_err(|error| CoreStoreError::new(error.to_string()))
        })
        .transpose()
}

fn unsettled(row: &HarnessSwitch, call: SwitchCall) -> bool {
    let app = progress(row);
    app.attempted_calls.contains(&call) && app.call_replies.get(&call).is_none_or(Value::is_null)
}

fn inconsistent(field: &str) -> CoreStoreError {
    CoreStoreError::new(format!("harness switch missing {field}"))
}

struct Backoff {
    next: Duration,
    max: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self::between(Self::MIN, Self::MAX)
    }
}

impl Backoff {
    const MIN: Duration = Duration::from_secs(5);
    const MAX: Duration = Duration::from_secs(300);

    fn between(first: Duration, max: Duration) -> Self {
        Self { next: first, max }
    }

    fn next(&mut self) -> Duration {
        let duration = self.next;
        self.next = (duration * 2).min(self.max);
        duration
    }
}
