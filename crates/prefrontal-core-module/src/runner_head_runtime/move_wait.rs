use super::{observation_port::HeadReading, refuse, ManagerRuntime, RunnerHeadPort};
use crate::llm_runner_consumer::{parse_cancel_reply, CancelReply, OP_RUN_CANCEL, OP_RUN_STATUS};
use cortexkit_role_llm_runner::{ops::SESSION_HEAD, read::HeadMeta, run::RunState};
use prefrontal_core_store::runner_head::{
    move_wait::MoveWaitEnd, switch_harness::SwitchPhase, RunnerHeadBinding,
};
use serde_json::json;
use std::{path::Path, time::Duration};
use subc_protocol::ErrorBody;

mod operation;
#[cfg(test)]
mod tests;

const POLL: Duration = Duration::from_millis(250);

fn paused(head: &HeadMeta) -> Option<&str> {
    let run = head.last_run_state.as_ref()?;
    let awaits = run
        .awaits
        .as_ref()
        .and_then(|wait| wait.reason.clone())
        .map(String::from);
    (RunState::parse(&run.state) == RunState::Paused
        && run.reason.as_deref().or(awaits.as_deref()) == Some("account_limit")
        && !run.run_id.is_empty())
    .then_some(run.run_id.as_str())
}

async fn read_head(port: &dyn RunnerHeadPort) -> Result<HeadMeta, ErrorBody> {
    HeadReading::decode(port.call(SESSION_HEAD, json!({})).await?)
        .map(|reading| reading.meta)
        .map_err(|error| refuse("runner_reply_invalid", error))
}

async fn terminal(
    port: &dyn RunnerHeadPort,
    head: &HeadMeta,
    run: &str,
) -> Result<Option<bool>, ErrorBody> {
    let classify = |state: &str| {
        RunState::parse(state)
            .is_terminal()
            .then_some(state == "cancelled")
    };
    match head
        .last_run_state
        .as_ref()
        .filter(|last| last.run_id == run)
    {
        Some(last) => Ok(classify(&last.state)),
        None => {
            let status = port.call(OP_RUN_STATUS, json!({"run_id": run})).await?;
            if status["run_id"].as_str() != Some(run) {
                return Err(refuse(
                    "runner_reply_invalid",
                    "run.status did not name the run",
                ));
            }
            Ok(status["state"].as_str().and_then(classify))
        }
    }
}

impl ManagerRuntime {
    /// Cancel only a head that still reports the account pause. After dispatch,
    /// a cancelled terminal result owes a continuation even if the run resumed
    /// just before the runner handled the cancel; a natural terminal result does not.
    pub(crate) async fn end_account_wait(
        &self,
        agent: &str,
        switch: Option<(&str, &RunnerHeadBinding)>,
        recovery: bool,
    ) -> Result<bool, ErrorBody> {
        let _lock = crate::runner_head_refresh::head_lock(agent).await;
        let binding = self.store.runner_head_binding(agent).map_err(store_error)?;
        let Some(binding) = binding.filter(|binding| {
            switch.is_none_or(|(_, source)| {
                binding.native_session == source.native_session
                    && binding.runner_module == source.runner_module
            })
        }) else {
            return Ok(false);
        };
        let record = self
            .store
            .runner_head_move_wait(agent)
            .map_err(store_error)?;
        let pending = record.filter(|record| record.finished.is_none());
        if pending
            .as_ref()
            .is_some_and(|record| record.native_session != binding.native_session)
        {
            return self.finish_move_wait(agent, &pending.unwrap(), false);
        }
        if recovery && pending.is_none() {
            return Ok(false);
        }
        let (port, _) = self
            .runner_head_port(
                agent,
                &binding.harness,
                &binding.native_session,
                Path::new(&binding.project_root),
                &binding.runner_module,
            )
            .await?;
        self.end_account_wait_using(&binding, &port, switch.map(|(id, _)| id), pending, recovery)
            .await
    }

    async fn end_account_wait_using(
        &self,
        binding: &RunnerHeadBinding,
        port: &dyn RunnerHeadPort,
        switch_id: Option<&str>,
        pending: Option<MoveWaitEnd>,
        recovery: bool,
    ) -> Result<bool, ErrorBody> {
        let agent = &binding.agent_id;
        let head = read_head(port).await?;
        let record = match pending {
            Some(record) => record,
            None => {
                let Some(run) = paused(&head) else {
                    return Ok(false);
                };
                let Some(record) = self
                    .store
                    .reserve_runner_head_move_wait(binding, run, switch_id, crate::clock::now_ms())
                    .map_err(store_error)?
                else {
                    return Ok(false);
                };
                if record.finished.is_some() {
                    return Ok(false);
                }
                record
            }
        };
        let run = record.run_id.as_str();
        let head = read_head(port).await?;
        if let Some(cancelled) = terminal(port, &head, run).await? {
            return self.finish_move_wait(agent, &record, cancelled);
        }
        if paused(&head) != Some(run) {
            return self.finish_move_wait(agent, &record, false);
        }
        if recovery && record.switch_id.is_some() {
            // The recovered switch owns its deadline. This pass only files a
            // cancel the runner already handled, even if the switch gave up.
            return Ok(false);
        }
        if let Some(id) = switch_id {
            if !self
                .store
                .runner_head_switch(id)
                .map_err(store_error)?
                .is_some_and(|row| {
                    row.phase == SwitchPhase::Open && row.app.is_some_and(|app| app.abort.is_none())
                })
            {
                return Ok(false);
            }
        }
        if !self
            .store
            .mark_runner_head_move_wait_dispatching(agent, &record)
            .map_err(store_error)?
        {
            return Ok(false);
        }
        let reply = port.call(OP_RUN_CANCEL, json!({"run_id": run})).await?;
        let ack = parse_cancel_reply(&reply)
            .map_err(|error| refuse("runner_reply_invalid", error.to_string()))?
            == CancelReply::Ack;
        loop {
            let head = read_head(port).await?;
            if let Some(cancelled) = terminal(port, &head, run).await? {
                return self.finish_move_wait(agent, &record, cancelled);
            }
            if !ack {
                return Err(refuse("busy", "the runner did not accept the cancel"));
            }
            tokio::time::sleep(POLL).await;
        }
    }

    fn finish_move_wait(
        &self,
        agent: &str,
        record: &MoveWaitEnd,
        cancelled: bool,
    ) -> Result<bool, ErrorBody> {
        self.store
            .finish_runner_head_move_wait(agent, record, cancelled, crate::clock::now_ms())
            .map_err(store_error)
    }

    pub fn resume_runner_head_move_waits(&self) {
        let runtime = self.clone();
        tokio::spawn(async move {
            let agents = match runtime.store.pending_runner_head_move_waits() {
                Ok(agents) => agents,
                Err(error) => {
                    tracing::warn!(%error, "could not read pending move cancellations");
                    return;
                }
            };
            for agent in agents {
                let runtime = runtime.clone();
                tokio::spawn(async move {
                    // The runner may start after us, or be gone for good.
                    let mut pause = Duration::from_secs(5);
                    loop {
                        if let Ok(Ok(_)) = tokio::time::timeout(
                            Duration::from_secs(20),
                            runtime.end_account_wait(&agent, None, true),
                        )
                        .await
                        {
                            break;
                        }
                        tokio::time::sleep(pause).await;
                        pause = (pause * 2).min(Duration::from_secs(300));
                    }
                });
            }
        });
    }
}

fn store_error(error: prefrontal_core_store::CoreStoreError) -> ErrorBody {
    refuse("unavailable", error.to_string())
}
