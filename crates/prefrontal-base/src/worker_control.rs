use std::sync::Arc;

use prefrontal_core::manager::{task_record::ManagerTaskRecord, ManagerTaskStore};
use prefrontal_core_store::TaskHold;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::op_error::ManagerOpError;
use crate::task_lifecycle::work_delivery_items::PromptGuard;
use crate::task_lifecycle::work_ports::{OwnedWorkCx, WorkCx};
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_service::WorkService;
use crate::work_run_state::{parse_llm_runner_run_state, runs_on_llm_runner};

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Pause,
    Resume,
    Cancel,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Running,
    Paused,
    Resuming,
    Cancelled,
    Finished,
}

/// Who holds a paused worker.
#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PausedBy {
    Person,
    Fonso,
    /// Core itself, until a model account is free.
    Account,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    NotFound,
    Finished,
    Unsupported,
    Busy,
    /// Core left the worker detached, for example after a crash of its host. Only its
    /// Fonso can continue it, so trying again doesn't help.
    Parked,
    InvalidParams,
    CampaignHeld,
    CampaignWorker,
}

impl From<ManagerOpError> for Refusal {
    fn from(error: ManagerOpError) -> Self {
        match error.code {
            "not_found" => Self::NotFound,
            "finalized" | "pause_task_not_live" | "pause_run_already_finished" => Self::Finished,
            "pause_unsupported_harness" | "not_owner" => Self::Unsupported,
            "invalid_params" => Self::InvalidParams,
            "campaign_worker" => Self::CampaignHeld,
            // Runner, checkout and storage errors are not app-facing text. Retrying
            // reloads the durable state and follows the original operation's guards.
            _ => Self::Busy,
        }
    }
}

pub struct ControlState {
    pub task: ManagerTaskRecord,
    pub state: State,
    pub paused_by: Option<PausedBy>,
    campaign: Option<String>,
    campaign_held: bool,
    /// Core holds the worker until a model account is free, and then continues it. A
    /// pause makes that hold the user's own, so it isn't a repeat of an earlier pause.
    automatic_hold: bool,
    /// Core left the worker detached and nobody paused it.
    parked: bool,
    busy: bool,
    runnable: bool,
    can_pause: bool,
    has_run: bool,
}

/// A state-changing action or the state to return without doing any work.
enum Admission {
    Change,
    Repeat(State),
}

impl ControlState {
    fn admit(&self, action: Action) -> Result<Admission, Refusal> {
        use Action::*;
        match (self.state, action) {
            (State::Cancelled, Cancel) => return Ok(Admission::Repeat(State::Cancelled)),
            (State::Cancelled | State::Finished, _) => return Err(Refusal::Finished),
            (State::Paused, Pause) if !self.automatic_hold => {
                return Ok(Admission::Repeat(State::Paused))
            }
            (State::Resuming, Resume) => return Ok(Admission::Repeat(State::Resuming)),
            (State::Running, Resume) if self.runnable => {
                return Ok(Admission::Repeat(State::Running))
            }
            _ => {}
        }
        if self.campaign.is_some() && matches!(action, Pause | Cancel) {
            return Err(Refusal::CampaignWorker);
        }
        if self.busy {
            return Err(Refusal::Busy);
        }
        match action {
            Pause if !self.can_pause => Err(Refusal::Unsupported),
            Pause if !self.runnable || !self.has_run || self.state == State::Resuming => {
                Err(Refusal::Busy)
            }
            Resume if self.campaign_held => Err(Refusal::CampaignHeld),
            Resume if self.parked => Err(Refusal::Parked),
            Resume if self.state != State::Paused => Err(Refusal::Busy),
            _ => Ok(Admission::Change),
        }
    }

    pub fn actions(&self) -> Vec<Action> {
        [Action::Pause, Action::Resume, Action::Cancel]
            .into_iter()
            .filter(|&action| matches!(self.admit(action), Ok(Admission::Change)))
            .collect()
    }

    /// Why a live worker takes no action now.
    pub fn refusal(&self) -> Option<Refusal> {
        if matches!(self.state, State::Cancelled | State::Finished) || !self.actions().is_empty() {
            return None;
        }
        self.admit(Action::Cancel).err()
    }
}

impl WorkService {
    pub fn operator_control_state(
        &self,
        id: &str,
        checkout_busy: bool,
    ) -> Result<ControlState, Refusal> {
        let store = &self.ctx.store;
        let task = store
            .get_task(id)
            .map_err(|_| Refusal::Busy)?
            .ok_or(Refusal::NotFound)?;
        let task_state = task.task_state.as_deref().unwrap_or(&task.status_snapshot);
        let runnable = task_state == "running";
        let mut parked = false;
        let state = if task_state == "cancelled" {
            State::Cancelled
        } else if task.finalized_at.is_some()
            || is_terminal_state_token(task_state)
            || task_state == "completing"
        {
            State::Finished
        } else if store.is_task_paused(id).map_err(|_| Refusal::Busy)? {
            if self.queued_owner_resume(&task).is_some() {
                State::Resuming
            } else {
                State::Paused
            }
        } else if matches!(task_state, "detached_running" | "detached_pending") {
            parked = true;
            State::Paused
        } else {
            State::Running
        };
        let campaign = store
            .worker_control_campaign(id)
            .map_err(|_| Refusal::Busy)?;
        let campaign_held = campaign
            .as_deref()
            .map(|id| store.is_consult_paused(id))
            .transpose()
            .map_err(|_| Refusal::Busy)?
            .unwrap_or(false);
        let automatic_hold = matches!(
            store.task_hold(id).map_err(|_| Refusal::Busy)?,
            Some(TaskHold::Automatic { .. })
        );
        let paused_by = if parked || state != State::Paused {
            None
        } else if automatic_hold {
            Some(PausedBy::Account)
        } else {
            store
                .get_task_pause(id)
                .map_err(|_| Refusal::Busy)?
                .map(|pause| match pause.operator_paused {
                    true => PausedBy::Person,
                    false => PausedBy::Fonso,
                })
        };
        let busy = checkout_busy || self.prompts_in_flight.lock().unwrap().contains(id);
        let can_pause = task
            .parent_session_id
            .as_deref()
            .is_some_and(|id| !id.is_empty())
            && runs_on_llm_runner(&task)
            && task.agent.as_deref() == Some("mason");
        let has_run = parse_llm_runner_run_state(&task).status_run_id().is_some();
        Ok(ControlState {
            task,
            state,
            paused_by,
            campaign,
            campaign_held,
            automatic_hold,
            parked,
            busy,
            runnable,
            can_pause,
            has_run,
        })
    }

    pub async fn operator_control(
        self: &Arc<Self>,
        cx: WorkCx<'_>,
        owned: OwnedWorkCx,
        state: ControlState,
        action: Action,
    ) -> Result<State, Refusal> {
        if let Admission::Repeat(state) = state.admit(action)? {
            return Ok(state);
        }
        let id = &state.task.background_task_id;
        let result = match action {
            Action::Pause => {
                self.pause_worker_operator(
                    cx,
                    json!({
                        "backgroundTaskId":id,"reason":"The user paused this worker."
                    }),
                )
                .await
            }
            Action::Resume => {
                self.resume_worker_operator(owned, json!({"backgroundTaskId":id}))
                    .await
            }
            Action::Cancel => {
                let _checkout = cx
                    .ports
                    .claim_named_worktree_op_slot(id, "operator cancel")
                    .ok_or(Refusal::Busy)?;
                if !self.prompts_in_flight.lock().unwrap().insert(id.clone()) {
                    return Err(Refusal::Busy);
                }
                let _prompt = PromptGuard {
                    set: self.prompts_in_flight.clone(),
                    task_id: id.clone(),
                };
                self.operator_cancel_op(owned.ports, id).await
            }
        };
        let after = self.operator_control_state(id, false)?;
        match (action, after.state) {
            (Action::Cancel, State::Cancelled) => Ok(State::Cancelled),
            (Action::Pause, State::Paused) if result.is_ok() => Ok(State::Paused),
            (Action::Resume, State::Running) if result.is_ok() => Ok(State::Running),
            (Action::Resume, State::Resuming) => Ok(State::Resuming),
            (_, State::Finished | State::Cancelled) => Err(Refusal::Finished),
            _ => result.map_err(Refusal::from).and(Err(Refusal::Busy)),
        }
    }
}
