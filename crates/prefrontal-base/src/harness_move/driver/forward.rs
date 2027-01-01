use prefrontal_core_store::{
    agent_registry::{validate_residence_address, ResidenceHarness},
    runner_head::{switch_harness::switched_address, RunnerHeadBinding},
};
use serde_json::json;

use super::{super::ports::*, *};

impl Driver<'_> {
    pub(super) async fn check(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        if !row.scope_staged && !self.stage_destination(row, SwitchStep::Check)? {
            return Ok(());
        }
        if row.imported_without_list() {
            if !self.check_without_list(row).await? {
                return Ok(());
            }
            return self.enter_postpoint();
        }
        let answer = match reply(row, SwitchCall::Check)? {
            Some(
                answer @ (MoveCheck::Ok
                | MoveCheck::OkWithPromptTokens { .. }
                | MoveCheck::Refused(_)
                | MoveCheck::LegacyRefused
                | MoveCheck::OwnerRefused(_)),
            ) => answer,
            _ => {
                let deadline = match progress(row).retry_deadline_ms {
                    Some(deadline) => deadline,
                    None => match self
                        .store()
                        .ensure_app_runner_head_switch_check_deadline(self.id, self.now())?
                    {
                        Some(deadline) => deadline,
                        None => return Ok(()),
                    },
                };
                let time_left = remaining(deadline, self.now());
                if time_left.is_zero() {
                    return self.stop_stalled_check();
                }
                // Check does not move memory, so a pending reply need not hold up cleanup.
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep(time_left) => return self.stop_stalled_check(),
                    result = self.poll_move_check(row) => match result? {
                        Some(answer) => answer,
                        None => return Ok(()),
                    },
                }
            }
        };
        // A passed provider check omits the new runner's own prompt and tools.
        let answer = match answer {
            MoveCheck::OkWithPromptTokens { prompt_tokens }
                if is_sealed(row) && Self::exceeds_first_request_limit(row, prompt_tokens)? =>
            {
                MoveCheck::Refused(MoveCheckRefusal {
                    obstacles: vec![json!({"code": "first_request_too_large"})],
                    truncated: false,
                })
            }
            answer => answer,
        };
        match answer {
            MoveCheck::Refused(_) | MoveCheck::OwnerRefused(_)
                if is_sealed(row)
                    && !progress(row).steps.contains_key(&SwitchStep::WrapUp)
                    && first_request_too_large(&answer) =>
            {
                return self.retry_with_summary(row).await;
            }
            MoveCheck::Refused(refusal) => {
                let detail = json!(refusal);
                if self.store().begin_app_runner_head_switch_check_abort(
                    self.id,
                    CHECK_REFUSED_MESSAGE,
                    &detail,
                    self.now(),
                )? {
                    tracing::warn!(
                        switch_id = self.id,
                        agent_id = row.source.agent_id,
                        obstacles = %detail["obstacles"],
                        truncated = refusal.truncated,
                        "Magic Context refused the memory move check"
                    );
                }
                return Ok(());
            }
            MoveCheck::OwnerRefused(refusal) if is_sealed(row) => {
                self.store().begin_app_runner_head_switch_check_abort(
                    self.id,
                    STOP_MESSAGE,
                    &owner::refusal_detail(row, SwitchCall::Check, &refusal),
                    self.now(),
                )?;
                return Ok(());
            }
            MoveCheck::LegacyRefused | MoveCheck::OwnerRefused(_) => {
                self.store().begin_app_runner_head_switch_check_abort(
                    self.id,
                    STOP_MESSAGE,
                    &json!({"module": "magic-context"}),
                    self.now(),
                )?;
                return Ok(());
            }
            _ => {}
        }
        self.enter_postpoint()
    }

    fn enter_postpoint(&self) -> Result<(), CoreStoreError> {
        if self
            .store()
            .enter_app_runner_head_switch_postpoint(self.id, self.now())?
            == AppSwitchPostpoint::SourceReceived
        {
            self.begin_abort(SwitchStep::Check, SwitchStopCode::SourceReceived)?;
        }
        Ok(())
    }

    async fn poll_move_check(
        &self,
        row: &HarnessSwitch,
    ) -> Result<Option<MoveCheck>, CoreStoreError> {
        let request = move_request(row)?;
        let mut backoff = Backoff::default();
        let call = SwitchCall::Check;
        while self.prepare(Path::Forward, call)? {
            let asked = Instant::now();
            let result = self.await_rpc(self.shared.mc.move_check(&request)).await;
            let delay = match self.owner_answer(Path::Forward, call, result)? {
                Owner::Answer(MoveCheck::Running { retry_after_ms }) => {
                    backoff = Backoff::default();
                    super::postpoint::running_delay(retry_after_ms, asked)
                }
                Owner::Answer(MoveCheck::Busy) | Owner::Retry => backoff.next(),
                Owner::Answer(
                    answer @ (MoveCheck::Ok
                    | MoveCheck::OkWithPromptTokens { .. }
                    | MoveCheck::Refused(_)
                    | MoveCheck::LegacyRefused
                    | MoveCheck::OwnerRefused(_)),
                ) => {
                    self.save(call, &answer)?;
                    return Ok(Some(answer));
                }
                Owner::Stop => break,
            };
            if !self.owner_pause(call, delay).await? {
                break;
            }
        }
        Ok(None)
    }

    fn stop_stalled_check(&self) -> Result<(), CoreStoreError> {
        if self.active(Path::Forward)? {
            self.store().begin_app_runner_head_switch_check_stalled(
                self.id,
                "Magic Context didn't finish checking this chat's memory move within an hour. Nothing moved; try again later.",
                self.now(),
            )?;
        }
        Ok(())
    }

    pub(super) fn stage_destination(
        &self,
        row: &HarnessSwitch,
        step: SwitchStep,
    ) -> Result<bool, CoreStoreError> {
        let destination = destination_chat(row)?;
        let harness = ResidenceHarness::parse(&destination.harness)
            .ok_or_else(|| inconsistent("target harness"))?;
        let binding = RunnerHeadBinding {
            agent_id: row.source.agent_id.clone(),
            runner_module: destination.runner,
            harness: destination.harness,
            native_session: destination.session,
            project_root: row.source.project_root.clone(),
            model: row.target_model.clone(),
            plan: Value::Null,
            plan_identity: String::new(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        let address = switched_address(json!({}), &binding).to_string();
        if validate_residence_address(harness, &address).is_err() {
            self.begin_abort(step, SwitchStopCode::DestinationConflict)?;
            return Ok(false);
        }
        if self
            .store()
            .stage_runner_head_switch(self.id, &binding, self.now())?
        {
            return Ok(true);
        }
        // The stage transaction can also refuse an intervening residence epoch.
        // In that case the source, not the destination address, prevented staging.
        let agent = self
            .store()
            .get_agent_row(&row.source.agent_id)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        let code = if agent
            .and_then(|agent| agent.residence)
            .is_none_or(|residence| residence.epoch != row.source_epoch)
        {
            SwitchStopCode::SourceReceived
        } else {
            SwitchStopCode::DestinationConflict
        };
        self.begin_abort(step, code)?;
        Ok(false)
    }
}

fn first_request_too_large(answer: &MoveCheck) -> bool {
    let code = "first_request_too_large";
    match answer {
        MoveCheck::Refused(refusal) => refusal
            .obstacles
            .iter()
            .any(|obstacle| obstacle["code"] == code),
        MoveCheck::OwnerRefused(refusal) => refusal.code == code,
        _ => false,
    }
}

pub(super) fn destination_name(row: &HarnessSwitch) -> Result<&str, CoreStoreError> {
    progress(row)
        .destination_name
        .as_deref()
        .ok_or_else(|| inconsistent("destination name"))
}

pub(super) fn destination_chat(row: &HarnessSwitch) -> Result<Chat, CoreStoreError> {
    Ok(Chat {
        harness: row.target_harness.clone(),
        session: destination_name(row)?.to_owned(),
        runner: runner_module(&row.target_harness).into(),
    })
}

pub(super) fn move_request(row: &HarnessSwitch) -> Result<MoveRequest, CoreStoreError> {
    Driver::sealed_move_request(row)
}
